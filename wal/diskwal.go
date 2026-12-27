// Package wal stores DeltaDB wire frames and atomic recovery checkpoints.
package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	MagicWAL       uint16 = 0x4357
	WireSchemaV    uint8  = 1
	HeaderBytes           = 80
	KindPut        uint8  = 1
	KindDelete     uint8  = 2
	KindRaftEntry  uint8  = 3
	KindCheckpoint uint8  = 4
	KindKVSet      uint8  = 5
	KindKVDel      uint8  = 6
)

type Record struct {
	Kind                                            uint8
	Flags                                           uint16
	LSN, PrevLSN, TxID, PageID, Epoch, HLC, ActorID uint64
	Payload                                         []byte
}

type Checkpoint struct {
	SchemaV        uint8
	LSN, HLC, Term uint64
	State          map[string][]byte
}

var (
	le         = binary.LittleEndian
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
	errFrame   = errors.New("wal: invalid frame")
)

func crc(p []byte) uint32 { return crc32.Checksum(p, castagnoli) }

func (r Record) frame() []byte {
	b := make([]byte, HeaderBytes+len(r.Payload))
	le.PutUint16(b, MagicWAL)
	b[2], b[3] = WireSchemaV, r.Kind
	le.PutUint16(b[4:], r.Flags)
	le.PutUint16(b[6:], HeaderBytes)
	le.PutUint32(b[8:], uint32(len(b)))
	le.PutUint32(b[12:], uint32(len(r.Payload)))
	for i, v := range [...]uint64{r.LSN, r.PrevLSN, r.TxID, r.PageID, r.Epoch, r.HLC, r.ActorID} {
		le.PutUint64(b[16+8*i:], v)
	}
	le.PutUint32(b[72:], crc(r.Payload))
	le.PutUint32(b[76:], crc(b[:76]))
	copy(b[80:], r.Payload)
	return b
}

type WALStats struct {
	AppendLSN, DurableLSN, SnapshotLSN, BaseLSN, FsyncCount, GroupCommitBatches uint64
	WALBytes                                                                    int64
}

func (w *DiskWAL) Stats() WALStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WALStats{w.appendLSN, w.durableLSN, w.snapLSN, w.baseLSN, w.fsyncCount, w.groupCommitBatches, w.walBytes}
}

// end[i-baseLSN] is the offset after LSN i, with end[0] = 0.
type DiskWAL struct {
	mu                                                sync.Mutex
	syncCond                                          *sync.Cond
	syncing                                           bool
	syncErr                                           error
	baseLSN, fsyncCount, groupCommitBatches           uint64
	walBytes                                          int64
	waiters                                           map[uint64]*ticket
	dir                                               string
	file                                              *os.File
	end                                               []int64
	appendLSN, durableLSN, lastHLC, lastTerm, snapLSN uint64
	truncatedBytes                                    int64
}

func (w *DiskWAL) read(i uint64, limit int64) (Record, error) {
	off := w.end[i-w.baseLSN-1]
	var h [HeaderBytes]byte
	if limit-off < HeaderBytes {
		return Record{}, errFrame
	}
	if _, err := w.file.ReadAt(h[:], off); err != nil {
		return Record{}, err
	}
	size := int64(le.Uint32(h[12:])) + HeaderBytes
	if le.Uint16(h[:]) != MagicWAL || h[2] != WireSchemaV || le.Uint16(h[6:]) != HeaderBytes ||
		size != int64(le.Uint32(h[8:])) || size > limit-off || le.Uint32(h[76:]) != crc(h[:76]) ||
		le.Uint64(h[16:]) != i || le.Uint64(h[24:]) != i-1 {
		return Record{}, errFrame
	}
	r := Record{
		Kind: h[3], Flags: le.Uint16(h[4:]), LSN: i, PrevLSN: i - 1,
		TxID: le.Uint64(h[32:]), PageID: le.Uint64(h[40:]),
		Epoch: le.Uint64(h[48:]), HLC: le.Uint64(h[56:]),
		ActorID: le.Uint64(h[64:]),
	}
	if size > HeaderBytes {
		r.Payload = make([]byte, size-HeaderBytes)
		if _, err := w.file.ReadAt(r.Payload, off+HeaderBytes); err != nil {
			return Record{}, err
		}
	}
	if crc(r.Payload) != le.Uint32(h[72:]) {
		return Record{}, errFrame
	}
	return r, nil
}

// Open requires exclusive ownership of dir. Only malformed frames permit
// discarding a suffix. An I/O error leaves the log intact.
func Open(dir string) (*DiskWAL, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	w := &DiskWAL{dir: dir, end: []int64{0}}
	w.syncCond = sync.NewCond(&w.mu)
	w.waiters = make(map[uint64]*ticket)
	snap, ok, err := w.LoadCheckpoint()
	if err != nil {
		return nil, err
	}
	if ok {
		w.snapLSN, w.lastHLC, w.lastTerm = snap.LSN, snap.HLC, snap.Term
	}
	f, err := os.OpenFile(filepath.Join(dir, "active.wal"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	w.file = f
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	// A crash between the two renames can leave an older compacted
	// prefix (or the original full WAL) alongside the new snapshot.
	w.baseLSN = w.snapLSN
	if w.snapLSN > 0 && info.Size() >= HeaderBytes {
		var h [HeaderBytes]byte
		if _, err = f.ReadAt(h[:], 0); err != nil {
			return nil, err
		}
		if le.Uint32(h[76:]) == crc(h[:76]) {
			first := le.Uint64(h[16:])
			if first == 0 || first-1 > w.snapLSN {
				err = errors.New("wal: gap after checkpoint")
				return nil, err
			}
			w.baseLSN = first - 1
		}
	}
	w.appendLSN = w.baseLSN
	for w.walBytes < info.Size() {
		var r Record
		r, err = w.read(w.appendLSN+1, info.Size())
		if errors.Is(err, errFrame) {
			off := w.walBytes
			w.truncatedBytes = info.Size() - off
			if err = f.Truncate(off); err != nil {
				return nil, err
			}
			break
		}
		if err != nil {
			return nil, err
		}
		w.advance(r)
	}
	if w.appendLSN < w.snapLSN {
		// The snapshot covers the entire surviving prefix.
		if err = f.Truncate(0); err != nil {
			return nil, err
		}
		w.baseLSN, w.appendLSN, w.walBytes, w.end = w.snapLSN, w.snapLSN, 0, []int64{0}
	}
	if _, err = w.Sync(); err != nil {
		return nil, err
	}
	if err = syncDir(dir); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *DiskWAL) advance(r Record) {
	w.walBytes += HeaderBytes + int64(len(r.Payload))
	w.end = append(w.end, w.walBytes)
	w.appendLSN = r.LSN
	w.lastHLC = max(w.lastHLC, r.HLC)
	if r.Kind == KindRaftEntry {
		w.lastTerm = max(w.lastTerm, r.TxID)
	}
}

func (w *DiskWAL) appendRecord(r Record) (uint64, error) {
	if w.file == nil {
		return 0, os.ErrClosed
	}
	if w.syncErr != nil {
		return 0, w.syncErr
	}
	if w.appendLSN == math.MaxUint64 {
		return 0, errors.New("wal: LSN exhausted")
	}
	if uint64(len(r.Payload)) > math.MaxUint32-HeaderBytes {
		return 0, errors.New("wal: frame too large")
	}
	r.LSN, r.PrevLSN = w.appendLSN+1, w.appendLSN
	if r.HLC == 0 {
		if w.lastHLC == math.MaxUint64 {
			return 0, errors.New("wal: HLC exhausted")
		}
		r.HLC = max(uint64(time.Now().UnixMilli())<<20, w.lastHLC+1)
	}
	off := w.walBytes
	if _, err := w.file.WriteAt(r.frame(), off); err != nil {
		w.syncErr = err
		w.waitIdle()
		if w.file == nil {
			return 0, err
		}
		if rollback := w.file.Truncate(off); rollback != nil {
			w.file.Close()
			w.file = nil
			return 0, errors.Join(err, rollback)
		}
		return 0, err
	}
	w.advance(r)
	return r.LSN, nil
}

func (w *DiskWAL) Append(r Record) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.appendRecord(r)
}

func (w *DiskWAL) waitIdle() {
	for w.syncing {
		w.syncCond.Wait()
	}
}

// Explicit syncs also serialize recovery and truncation with appends.
func (w *DiskWAL) syncFile() (uint64, error) {
	w.waitIdle()
	if w.file == nil {
		return w.durableLSN, os.ErrClosed
	}
	if w.syncErr != nil {
		return w.durableLSN, w.syncErr
	}
	w.fsyncCount++
	w.syncErr = w.file.Sync()
	if w.syncErr == nil {
		w.durableLSN = w.appendLSN
	}
	return w.durableLSN, w.syncErr
}

func (w *DiskWAL) Sync() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncFile()
}

func (w *DiskWAL) AppendDurable(r Record) (uint64, error) { return w.AppendDurableGrouped(r) }

func (w *DiskWAL) AppendDurableGrouped(r Record) (uint64, error) {
	i, wait, err := w.EnqueueDurable(r)
	if err != nil {
		return 0, err
	}
	return i, wait()
}

type ticket struct{ truncated bool }

// EnqueueDurable writes a frame. Call wait after releasing caller locks.
func (w *DiskWAL) EnqueueDurable(r Record) (lsn uint64, wait func() error, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	lsn, err = w.appendRecord(r)
	if err != nil {
		return 0, nil, err
	}
	t := new(ticket)
	w.waiters[lsn] = t
	return lsn, func() error {
		w.mu.Lock()
		defer w.mu.Unlock()
		defer func() {
			if w.waiters[lsn] == t {
				delete(w.waiters, lsn)
			}
		}()
		for {
			if t.truncated {
				return errors.New("wal: enqueued record truncated")
			}
			if w.durableLSN >= lsn {
				return nil
			}
			if w.syncErr != nil {
				return w.syncErr
			}
			if w.file == nil {
				return os.ErrClosed
			}
			if w.syncing {
				w.syncCond.Wait()
				continue
			}
			// Only frames complete before Sync started are covered by this batch.
			w.syncing = true
			target, f := w.appendLSN, w.file
			w.mu.Unlock()
			syncErr := f.Sync()
			w.mu.Lock()
			w.syncing = false
			w.fsyncCount++
			w.groupCommitBatches++
			if syncErr == nil {
				w.durableLSN = target
			} else {
				w.syncErr = syncErr
			}
			w.syncCond.Broadcast()
		}
	}, nil
}

func (w *DiskWAL) TruncateFrom(i uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.truncateFrom(i)
}

func (w *DiskWAL) truncateFrom(i uint64) error {
	w.waitIdle()
	if w.file == nil {
		return os.ErrClosed
	}
	if w.syncErr != nil {
		return w.syncErr
	}
	if i <= w.snapLSN || i > w.appendLSN+1 {
		return errors.New("wal: invalid truncation or checkpoint overlap")
	}
	if err := w.file.Truncate(w.end[i-w.baseLSN-1]); err != nil {
		return err
	}
	for n, t := range w.waiters {
		if n >= i {
			t.truncated = true
			delete(w.waiters, n)
		}
	}
	w.end = w.end[:i-w.baseLSN]
	w.walBytes = w.end[len(w.end)-1]
	w.appendLSN = i - 1
	w.durableLSN = min(w.durableLSN, i-1)
	_, err := w.syncFile()
	return err
}

func (w *DiskWAL) ReadAll() ([]Record, error) { return w.ReadFrom(1) }

func (w *DiskWAL) ReadFrom(start uint64) ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil, os.ErrClosed
	}
	var out []Record
	for i := max(start, w.baseLSN+1); i <= w.appendLSN; i++ {
		r, err := w.read(i, w.end[i-w.baseLSN])
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (w *DiskWAL) RecordAt(i uint64) (Record, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil || i <= w.baseLSN || i > w.appendLSN {
		return Record{}, false
	}
	r, err := w.read(i, w.end[i-w.baseLSN])
	return r, err == nil
}

func (w *DiskWAL) AppendLSN() uint64 { w.mu.Lock(); defer w.mu.Unlock(); return w.appendLSN }

func (w *DiskWAL) DurableLSN() uint64 { w.mu.Lock(); defer w.mu.Unlock(); return w.durableLSN }

func (w *DiskWAL) TruncatedBytes() int64 { w.mu.Lock(); defer w.mu.Unlock(); return w.truncatedBytes }

func (w *DiskWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.waitIdle()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

const snapMagic = "DDS1"

func (w *DiskWAL) WriteCheckpoint(s Checkpoint) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeCheckpoint(s, false)
}

func (w *DiskWAL) CompactCheckpoint(s Checkpoint) error {
	return w.compact(s, false)
}

// InstallSnapshot replaces the entire log with a newer committed snapshot.
// Only use it when no local suffix can be retained.
func (w *DiskWAL) InstallSnapshot(s Checkpoint) error {
	return w.compact(s, true)
}

func (w *DiskWAL) compact(s Checkpoint, install bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.waitIdle()
	if w.syncErr != nil {
		return w.syncErr
	}
	if install {
		if s.LSN <= w.snapLSN || (s.SchemaV != 0 && s.SchemaV != WireSchemaV) {
			return errors.New("wal: invalid snapshot")
		}
		// If we crash between renames, Open must never retain a divergent
		// suffix. Only discard entries beyond the old commit point.
		if s.LSN <= w.appendLSN {
			if err := w.truncateFrom(s.LSN); err != nil {
				return err
			}
		}
		s.HLC = max(s.HLC, w.lastHLC)
	}
	// Preserve the clock across repeated checkpoints of an empty tail.
	if s.HLC == 0 && s.LSN == w.appendLSN {
		s.HLC = w.lastHLC
	}
	if err := w.writeCheckpoint(s, install); err != nil {
		return err
	}
	cut := min(s.LSN, w.appendLSN) - w.baseLSN
	offset := w.end[cut]
	f, err := os.CreateTemp(w.dir, "active-*.wal.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = io.CopyN(f, io.NewSectionReader(w.file, offset, w.walBytes-offset), w.walBytes-offset)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	// Open before rename so a failed open can never strand future appends
	// on the unlinked old inode.
	next, err := os.OpenFile(f.Name(), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(w.dir, "active.wal")); err != nil {
		next.Close()
		return err
	}
	dirErr := syncDir(w.dir)
	closeErr := w.file.Close()
	w.file = next
	end := make([]int64, uint64(len(w.end))-cut)
	for j, v := range w.end[cut:] {
		end[j] = v - offset
	}
	w.end = end
	w.baseLSN = s.LSN
	if install {
		w.appendLSN, w.durableLSN = s.LSN, s.LSN
	}
	w.walBytes -= offset
	w.syncErr = dirErr
	return errors.Join(dirErr, closeErr)
}

func (w *DiskWAL) writeCheckpoint(s Checkpoint, install bool) error {
	if w.file == nil {
		return os.ErrClosed
	}
	if s.SchemaV == 0 {
		s.SchemaV = WireSchemaV
	}
	if s.SchemaV != WireSchemaV || (!install && s.LSN > w.durableLSN) || s.LSN < w.baseLSN {
		return errors.New("wal: invalid checkpoint version or undurable LSN")
	}
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(s); err != nil {
		return err
	}
	b.WriteString(snapMagic)
	sum := crc(b.Bytes())
	b.Write(le.AppendUint32(nil, sum))
	f, err := os.CreateTemp(w.dir, "checkpoint-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b.Bytes())
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(w.dir, "checkpoint.snap")); err != nil {
		return err
	}
	w.snapLSN = s.LSN
	w.lastHLC = max(w.lastHLC, s.HLC)
	w.lastTerm = max(w.lastTerm, s.Term)
	return syncDir(w.dir)
}

func (w *DiskWAL) LoadCheckpoint() (*Checkpoint, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.loadCheckpoint()
}

func (w *DiskWAL) loadCheckpoint() (*Checkpoint, bool, error) {
	b, err := os.ReadFile(filepath.Join(w.dir, "checkpoint.snap"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	n := len(b)
	if n < 8 || string(b[n-8:n-4]) != snapMagic || crc(b[:n-4]) != le.Uint32(b[n-4:]) {
		return nil, false, errors.New("wal: corrupt checkpoint")
	}
	var s Checkpoint
	if err = gob.NewDecoder(bytes.NewReader(b[:n-8])).Decode(&s); err != nil {
		return nil, false, err
	}
	if s.SchemaV != WireSchemaV {
		return nil, false, errors.New("wal: unsupported checkpoint schema")
	}
	return &s, true, nil
}

func EncodeKVPayload(key string, val []byte) []byte {
	p := make([]byte, 8+len(key)+len(val))
	le.PutUint32(p, uint32(len(key)))
	le.PutUint32(p[4:], uint32(len(val)))
	copy(p[8:], key)
	copy(p[8+len(key):], val)
	return p
}

func DecodeKVPayload(p []byte) (string, []byte, error) {
	if len(p) < 8 {
		return "", nil, errFrame
	}
	k, v := uint64(le.Uint32(p)), uint64(le.Uint32(p[4:]))
	if k+v != uint64(len(p)-8) {
		return "", nil, errFrame
	}
	return string(p[8 : 8+k]), p[8+k:], nil
}

func (w *DiskWAL) ReplayPITR(hlc, lsn uint64) (map[string][]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil, os.ErrClosed
	}
	s, ok, err := w.loadCheckpoint()
	if err != nil {
		return nil, err
	}
	state := make(map[string][]byte)
	start := uint64(1)
	if ok && (hlc == 0 || s.HLC <= hlc) && (lsn == 0 || s.LSN <= lsn) {
		if s.State != nil {
			state = s.State
		}
		start = s.LSN + 1
	}
	if start <= w.baseLSN {
		return nil, errors.New("wal: requested history was compacted")
	}
	for i := start; i <= w.appendLSN && (lsn == 0 || i <= lsn); i++ {
		r, err := w.read(i, w.end[i-w.baseLSN])
		if err != nil {
			return nil, err
		}
		if hlc > 0 && r.HLC > hlc {
			break
		}
		switch r.Kind {
		case KindPut, KindKVSet, KindDelete, KindKVDel:
			k, v, err := DecodeKVPayload(r.Payload)
			if err != nil {
				return nil, err
			}
			if r.Kind == KindDelete || r.Kind == KindKVDel {
				delete(state, k)
			} else {
				state[k] = v
			}
		}
	}
	return state, nil
}
