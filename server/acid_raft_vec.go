package server

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/odvcencio/deltadb/internal/engine"
	"github.com/odvcencio/deltadb/raft"
	"github.com/odvcencio/deltadb/wal"
)

type kvVersion struct {
	seq     uint64
	deleted bool
	entry   entry
}
type txWrite struct {
	deleted bool
	entry   entry
}
type pgTx struct {
	snapSeq  uint64
	snapTime int64
	readSet  map[string]uint64
	writeSet map[string]txWrite
}
type vecEntry struct {
	id    uint32
	codes []byte
	norm  float32
	meta  uint64
}

const (
	batchPrefix = "__txbatch__:"
	vecPrefix   = "__vec__:"
	delPrefix   = "__del__:"
)

var le = binary.LittleEndian
var errRecord = errors.New("invalid state machine record")

// Local writers serialize validation through enqueue. Apply never needs commitMu.
// Always acquire acidMu before the shared assembly scratch lock.
func (s *Server) lockState()   { s.acidMu.Lock(); s.mu.Lock() }
func (s *Server) unlockState() { s.mu.Unlock(); s.acidMu.Unlock() }

func encodeBatch(writes map[string]txWrite) []byte {
	b := le.AppendUint32(nil, uint32(len(writes)))
	for k, w := range writes {
		op := byte(1)
		if w.deleted {
			op = 2
		}
		b = append(b, op)
		b = le.AppendUint32(b, uint32(len(k)))
		b = le.AppendUint32(b, uint32(len(w.entry.value)))
		b = le.AppendUint64(b, uint64(w.entry.expires))
		b = append(b, k...)
		b = append(b, w.entry.value...)
	}
	return b
}

func decodeBatch(b []byte) (map[string]txWrite, error) {
	if len(b) < 4 {
		return nil, errRecord
	}
	count := le.Uint32(b)
	b = b[4:]
	writes := make(map[string]txWrite)
	for range count {
		if len(b) < 17 {
			return nil, errRecord
		}
		op := b[0]
		kl, vl := uint64(le.Uint32(b[1:])), uint64(le.Uint32(b[5:]))
		expires := int64(le.Uint64(b[9:]))
		b = b[17:]
		if (op != 1 && op != 2) || kl+vl > uint64(len(b)) {
			return nil, errRecord
		}
		k := string(b[:kl])
		writes[k] = txWrite{deleted: op == 2, entry: entry{string(b[kl : kl+vl]), expires}}
		b = b[kl+vl:]
	}
	if len(b) != 0 {
		return nil, errRecord
	}
	return writes, nil
}

func (v vecEntry) encode() []byte {
	b := le.AppendUint32(nil, v.id)
	b = le.AppendUint32(b, math.Float32bits(v.norm))
	b = le.AppendUint64(b, v.meta)
	b = le.AppendUint32(b, uint32(len(v.codes)))
	return append(b, v.codes...)
}

func decodeVector(k string, b []byte) (vecEntry, error) {
	if len(b) < 20 || len(b) > 52 || int(le.Uint32(b[16:])) != len(b)-20 {
		return vecEntry{}, errRecord
	}
	v := vecEntry{id: le.Uint32(b), norm: math.Float32frombits(le.Uint32(b[4:])), meta: le.Uint64(b[8:]), codes: make([]byte, 32)}
	if k != vecPrefix+fmt.Sprint(v.id) || v.norm < 0 || !finite(v.norm) {
		return vecEntry{}, errRecord
	}
	for i, c := range b[20:] {
		if c > 15 {
			return vecEntry{}, errRecord
		}
		v.codes[i] = c
	}
	return v, nil
}

func (s *Server) replay() error {
	snap, ok, err := s.log.LoadCheckpoint()
	if err != nil {
		return err
	}
	start := uint64(1)
	if ok {
		start = snap.LSN + 1
	}
	records, err := s.log.ReadFrom(start)
	if err != nil {
		return err
	}
	s.lockState()
	defer s.unlockState()
	if ok && snap.LSN > 0 {
		b, encoded := snap.State[snapshotKey]
		if !encoded {
			writes := make(map[string]txWrite, len(snap.State))
			for k, v := range snap.State {
				writes[k] = txWrite{entry: entry{value: string(v)}}
			}
			b = encodeBatch(writes)
		}
		s.commitSeq = snap.LSN - 1
		if err := s.applyRecord(batchPrefix+"0", b, snap.LSN, 0); err != nil {
			return err
		}
	}
	for _, r := range records {
		switch r.Kind {
		case wal.KindKVSet, wal.KindKVDel, wal.KindPut, wal.KindDelete:
			k, v, err := wal.DecodeKVPayload(r.Payload)
			if err == nil {
				var expires int64
				if r.Kind == wal.KindKVSet && r.Flags&hasTTL != 0 {
					expires = int64(r.PageID)
				}
				if r.Kind == wal.KindKVDel || r.Kind == wal.KindDelete {
					k = delPrefix + k
				}
				err = s.applyRecord(k, v, r.LSN, expires)
			}
			if err != nil {
				return fmt.Errorf("KV record %d: %w", r.LSN, err)
			}
		default:
			s.applied = r.LSN
		}
	}
	return nil
}

func (s *Server) applyRaftSnapshot(appState []byte, index uint64) error {
	s.lockState()
	defer s.unlockState()
	if index <= s.applied {
		return nil
	}
	// Decode and build secondary indexes in isolation before publishing.
	next := Server{commitSeq: index - 1, kv: make(map[string]entry), keyVer: make(map[string]uint64),
		history: make(map[string][]kvVersion), vectors: make(map[uint32]vecEntry)}
	next.initTables()
	s.applyErr = next.applyRecord(batchPrefix+"0", appState, index, 0)
	if s.applyErr != nil {
		return s.applyErr
	}
	s.kv, s.keyVer, s.history = next.kv, next.keyVer, next.history
	s.vectors, s.tableState = next.vectors, next.tableState
	s.applied, s.commitSeq = index, max(s.commitSeq, index)
	return nil
}

func (s *Server) applyRaftEntry(k string, v []byte, lsn uint64) {
	s.lockState()
	defer s.unlockState()
	if s.applyErr == nil {
		s.applyErr = s.applyRecord(k, v, lsn, 0)
	}
}

// Decode a whole record before publishing any part of it. The leader may
// observe the proposal result before the callback, or vice versa.
func (s *Server) applyRecord(k string, b []byte, lsn uint64, expires int64) error {
	if lsn <= s.applied {
		return nil
	}
	var writes map[string]txWrite
	switch {
	case strings.HasPrefix(k, batchPrefix):
		if _, err := strconv.ParseUint(k[len(batchPrefix):], 10, 64); err != nil {
			return errRecord
		}
		var err error
		writes, err = decodeBatch(b)
		if err != nil {
			return err
		}
	case strings.HasPrefix(k, delPrefix):
		writes = map[string]txWrite{k[len(delPrefix):]: {deleted: true}}
	default:
		writes = map[string]txWrite{k: {entry: entry{string(b), expires}}}
	}
	if err := s.applyTables(writes); err != nil {
		return err
	}
	s.commitSeq++
	s.applied = lsn
	engine.CacheInvalidateTable(kvTable, lsn)
	for key, w := range writes {
		s.keyVer[key] = s.commitSeq
		s.history[key] = append(s.history[key], kvVersion{s.commitSeq, w.deleted, w.entry})
		if storageKey(key) {
			continue
		}
		if w.deleted {
			delete(s.kv, key)
		} else {
			s.kv[key] = w.entry
		}
	}
	return nil
}

// Wait with acidMu as the condition lock. Never sleep holding engineMu.
func (s *Server) waitApply() {
	s.mu.Unlock()
	s.applyCond.Wait()
	s.mu.Lock()
}

// Include the predicate versions changed by applyTables in SSI validation.
func predicateKey(k string) string {
	switch {
	case strings.HasPrefix(k, rowPrefix):
		table, _, _ := strings.Cut(k[len(rowPrefix):], ":")
		return scanPrefix + table
	case strings.HasPrefix(k, vecPrefix):
		return vecPrefix
	case strings.HasPrefix(k, indexPrefix):
		return indexPrefix
	case strings.HasPrefix(k, tablePrefix):
		return tablePrefix
	}
	return ""
}

// Caller holds commitMu and both state locks. Publication needs only state
// locks, so a checkpoint can stop new enqueues and drain outstanding writes.
func (s *Server) persist(k string, b []byte, writes map[string]txWrite) error {
	if s.applyErr != nil {
		return s.applyErr
	}
	if s.raft != nil {
		applied := s.applied
		s.unlockState()
		lsn, _, err := s.raft.ProposeAt(k, b, applied)
		s.lockState()
		if err != nil {
			return err
		}
		if s.applyErr != nil {
			return s.applyErr
		}
		return s.applyRecord(k, b, lsn, 0)
	}
	lsn, wait, err := s.log.EnqueueDurable(wal.Record{Kind: wal.KindKVSet, Payload: wal.EncodeKVPayload(k, b)})
	if err != nil {
		return err
	}
	s.pendingWrites++
	for key := range writes {
		s.pendingKeys[key] = lsn
		if pred := predicateKey(key); pred != "" {
			s.pendingKeys[pred] = lsn
		}
	}
	s.unlockState()
	s.commitMu.Unlock()
	err = wait()
	s.lockState()
	if err != nil && s.applyErr == nil {
		s.applyErr = err
	}
	for s.applied < lsn-1 && s.applyErr == nil {
		s.waitApply()
	}
	if s.applyErr == nil {
		s.applyErr = s.applyRecord(k, b, lsn, 0)
	}
	err = s.applyErr
	for key := range writes {
		if s.pendingKeys[key] == lsn {
			delete(s.pendingKeys, key)
		}
		if pred := predicateKey(key); pred != "" && s.pendingKeys[pred] == lsn {
			delete(s.pendingKeys, pred)
		}
	}
	s.pendingWrites--
	s.applyCond.Broadcast()
	// Restore the caller's lock order after publication.
	s.unlockState()
	s.commitMu.Lock()
	s.lockState()
	return err
}

func (s *Server) store(k string, e entry, del bool) error {
	return s.saveWrites(map[string]txWrite{k: {entry: e, deleted: del}}, false)
}

func (s *Server) saveWrites(writes map[string]txWrite, batch bool) error {
	if len(writes) == 0 {
		return nil
	}
	if !batch && len(writes) == 1 {
		for k, w := range writes {
			if w.deleted {
				return s.persist(delPrefix+k, nil, writes)
			}
			// Escape reserved user keys and preserve absolute deadlines in a batch.
			if w.entry.expires == 0 && !strings.HasPrefix(k, batchPrefix) && !strings.HasPrefix(k, delPrefix) {
				return s.persist(k, []byte(w.entry.value), writes)
			}
		}
	}
	return s.persist(batchPrefix+fmt.Sprint(s.commitSeq+1), encodeBatch(writes), writes)
}

func (s *Server) leaderHint() (uint64, string) {
	id := s.raft.LeaderID()
	addr := s.cfg.LeaderHints[id]
	if addr == "" {
		addr = s.raft.PeerAddr(id)
	}
	return id, addr
}
func (s *Server) respError(err error) string {
	if errors.Is(err, raft.ErrNotLeader) {
		id, addr := s.leaderHint()
		return fmt.Sprintf("-READONLY leader=%d addr=%s\r\n", id, addr)
	}
	if errors.Is(err, raft.ErrStale) {
		return "-TRYAGAIN state changed\r\n"
	}
	return "-ERR durable write failed\r\n"
}
func (s *Server) pgError(err error) result {
	if errors.Is(err, raft.ErrNotLeader) {
		id, addr := s.leaderHint()
		r := failure("25006", "read-only follower")
		r.hint = fmt.Sprintf("leader_id=%d addr=%s", id, addr)
		return r
	}
	if errors.Is(err, raft.ErrStale) {
		return failure("40001", "serialization failure")
	}
	return failure("58030", "durable write failed")
}

func (s *Server) readKV(tx *pgTx, k string) (entry, bool) {
	s.lockState()
	defer s.unlockState()
	if tx == nil {
		return s.get(k, time.Now().UnixMilli())
	}
	return s.snapshot(tx, k)
}

func (s *Server) snapshot(tx *pgTx, k string) (entry, bool) {
	if w, ok := tx.writeSet[k]; ok {
		return w.entry, !w.deleted
	}
	h := s.history[k]
	i := sort.Search(len(h), func(i int) bool { return h[i].seq > tx.snapSeq })
	if i == 0 {
		tx.readSet[k] = 0
		return entry{}, false
	}
	v := h[i-1]
	tx.readSet[k] = v.seq
	return v.entry, !v.deleted && (v.entry.expires == 0 || v.entry.expires > tx.snapTime)
}

func (s *Server) commit(tx *pgTx) error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	s.lockState()
	defer s.unlockState()
	if s.raft != nil && !s.raft.IsLeader() {
		return raft.ErrNotLeader
	}
	for k := range tx.readSet {
		if s.keyVer[k] > tx.snapSeq || s.pendingKeys[k] != 0 {
			return raft.ErrStale
		}
	}
	for k := range tx.writeSet {
		if s.keyVer[k] > tx.snapSeq || s.pendingKeys[k] != 0 {
			return raft.ErrStale
		}
	}
	return s.saveWrites(tx.writeSet, true)
}

var (
	updateKV = regexp.MustCompile(`(?is)^update\s+kv\s+set\s+v\s*=\s*'((?:[^']|'')*)'\s+where\s+k\s*=\s*'((?:[^']|'')*)'$`)
	deleteKV = regexp.MustCompile(`(?is)^delete\s+from\s+kv\s+where\s+k\s*=\s*'((?:[^']|'')*)'$`)
)

func (p *session) transactionQuery(sql, lower string, describe bool) (result, bool) {
	s := p.s
	if lower == "rollback" {
		if !describe {
			p.tx, p.active = 'I', nil
		}
		return result{tag: "ROLLBACK"}, true
	}
	if p.tx == 'E' {
		return failure("25P02", "transaction is aborted"), true
	}
	switch lower {
	case "begin":
		if !describe && p.active == nil {
			s.acidMu.Lock()
			p.active = &pgTx{snapSeq: s.commitSeq, snapTime: time.Now().UnixMilli(), readSet: make(map[string]uint64), writeSet: make(map[string]txWrite)}
			s.acidMu.Unlock()
			p.tx = 'T'
		}
		return result{tag: "BEGIN"}, true
	case "commit":
		if !describe {
			if p.active != nil {
				if err := s.commit(p.active); err != nil {
					p.active = nil
					p.tx = 'E'
					return s.pgError(err), true
				}
			} else if s.raft != nil && !s.raft.IsLeader() {
				return s.pgError(raft.ErrNotLeader), true
			}
			p.tx, p.active = 'I', nil
		}
		return result{tag: "COMMIT"}, true
	}
	if m := selectKV.FindStringSubmatch(sql); m != nil {
		r := result{cols: []string{"v"}}
		if !describe {
			if e, ok := s.readKV(p.active, clientKey(unquote(m[1]))); ok {
				r.rows = [][]string{{e.value}}
			}
		}
		return r, true
	}
	var key, value, tag string
	if m := setKV.FindStringSubmatch(sql); m != nil {
		key, value, tag = m[1], m[2], "SET"
	} else if m := insertKV.FindStringSubmatch(sql); m != nil {
		key, value, tag = m[1], m[2], "INSERT 0 1"
	} else if m := updateKV.FindStringSubmatch(sql); m != nil {
		key, value, tag = m[2], m[1], "UPDATE 1"
	} else if m := deleteKV.FindStringSubmatch(sql); m != nil {
		key, tag = m[1], "DELETE 1"
	} else {
		return p.vectorQuery(sql, describe)
	}
	if !describe {
		key = clientKey(unquote(key))
		w := txWrite{deleted: tag == "DELETE 1", entry: entry{value: unquote(value)}}
		if p.active != nil {
			p.active.writeSet[key] = w
		} else {
			s.commitMu.Lock()
			defer s.commitMu.Unlock()
			s.lockState()
			defer s.unlockState()
			if err := s.store(key, w.entry, w.deleted); err != nil {
				return s.pgError(err), true
			}
		}
	}
	return result{tag: tag}, true
}

const (
	scalar = `('[^']*'|[^\s,()']+)`
	array  = `(\[[^\]]*\]|'[^']*')`
)

var (
	vecUpsert = regexp.MustCompile(`(?i)^vec_upsert\s*\(\s*` + scalar + `\s*,\s*` + scalar + `\s*,\s*` + scalar + `\s*,\s*` + array + `\s*\)$`)
	vecSearch = regexp.MustCompile(`(?i)^vec_search\s*\(\s*` + scalar + `\s*,\s*` + scalar + `\s*,\s*` + array + `\s*\)$`)
	vecSelect = regexp.MustCompile(`(?i)^select\s+id\s*,\s*score\s+from\s+vectors(?:\s+where\s+meta\s*&\s*` + scalar + `\s*=\s*` + scalar + `)?\s+order\s+by\s+vec\s*<=>\s*` + array + `\s+limit\s+` + scalar + `$`)
)

func finite(f float32) bool { return !math.IsNaN(float64(f)) && !math.IsInf(float64(f), 0) }
func vecUint(s string, bits int) (uint64, error) {
	s = strings.Trim(s, "'")
	if strings.HasPrefix(strings.ToLower(s), "0x") {
		return strconv.ParseUint(s[2:], 16, bits)
	}
	return strconv.ParseUint(s, 10, bits)
}
func components(s string) ([]string, error) {
	s = strings.TrimSpace(strings.Trim(s, "'"))
	if len(s) < 2 || s[0] != '[' || s[len(s)-1] != ']' {
		return nil, errRecord
	}
	s = strings.TrimSpace(s[1 : len(s)-1])
	if s == "" {
		return nil, nil
	}
	parts := strings.SplitN(s, ",", 33)
	if len(parts) > 32 {
		return nil, errRecord
	}
	for i, v := range parts {
		parts[i] = strings.Trim(strings.TrimSpace(v), "'")
	}
	return parts, nil
}

func (p *session) vectorQuery(sql string, describe bool) (result, bool) {
	s := p.s
	invalid := failure("22023", "invalid vector arguments")
	if m := vecUpsert.FindStringSubmatch(sql); m != nil {
		r := result{tag: "VEC_UPSERT 1"}
		if describe {
			return r, true
		}
		id, e1 := vecUint(m[1], 32)
		norm, e2 := strconv.ParseFloat(strings.Trim(m[2], "'"), 32)
		meta, e3 := vecUint(m[3], 64)
		parts, e4 := components(m[4])
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || norm < 0 || !finite(float32(norm)) {
			return invalid, true
		}
		v := vecEntry{uint32(id), make([]byte, 32), float32(norm), meta}
		for i, c := range parts {
			n, err := strconv.ParseInt(c, 10, 64)
			if err != nil {
				return invalid, true
			}
			v.codes[i] = byte(max(0, min(15, n)))
		}
		if p.active != nil {
			p.active.writeSet[vecPrefix+fmt.Sprint(id)] = txWrite{entry: entry{value: string(v.encode())}}
			return r, true
		}
		s.commitMu.Lock()
		defer s.commitMu.Unlock()
		s.lockState()
		defer s.unlockState()
		if err := s.store(vecPrefix+fmt.Sprint(id), entry{value: string(v.encode())}, false); err != nil {
			return s.pgError(err), true
		}
		return r, true
	}
	var filter, required, limit, query string
	if m := vecSearch.FindStringSubmatch(sql); m != nil {
		filter, required, limit, query = m[1], m[1], m[2], m[3]
	} else if m := vecSelect.FindStringSubmatch(sql); m != nil {
		filter, required, query, limit = m[1], m[2], m[3], m[4]
		if filter == "" {
			filter, required = "0", "0"
		}
	} else {
		return result{}, false
	}
	r := result{cols: []string{"id", "score"}}
	if describe {
		return r, true
	}
	mask, e1 := vecUint(filter, 64)
	want, e2 := vecUint(required, 64)
	k, e3 := vecUint(limit, 31)
	parts, e4 := components(query)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || mask != want {
		return invalid, true
	}
	var lut [32 * 16]float32
	for d, x := range parts {
		q, err := strconv.ParseFloat(x, 32)
		if err != nil || !finite(float32(q)) {
			return invalid, true
		}
		for c := range 16 {
			lut[d*16+c] = float32(q) * float32(c-8)
		}
	}
	hits := s.score(lut[:], mask, p.active)
	slices.SortFunc(hits, func(a, b vecHit) int {
		if c := cmp.Compare(b.score, a.score); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
	for _, h := range hits[:min(int(k), len(hits))] {
		r.rows = append(r.rows, []string{strconv.FormatUint(uint64(h.id), 10), strconv.FormatFloat(float64(h.score), 'g', -1, 32)})
	}
	return r, true
}

type vecHit struct {
	id    uint32
	score float32
}

// The kernel indexes 64 physical slots. Map arbitrary logical IDs back
// after each batch.
func (s *Server) score(lut []float32, mask uint64, tx *pgTx) []vecHit {
	s.lockState()
	defer s.unlockState()
	var hits []vecHit
	var ids, logical [64]uint32
	var scores [64]float32
	flush := func() {
		n := engine.VecScoreMipsFiltered(lut, mask, ids[:], scores[:])
		for i := range n {
			hits = append(hits, vecHit{logical[ids[i]], scores[i]})
		}
	}
	engine.VecReset()
	count := 0
	for _, v := range s.vectorView(tx) {
		if count == 64 {
			flush()
			engine.VecReset()
			count = 0
		}
		logical[count] = v.id
		engine.VecPut(uint32(count), v.codes, v.norm, v.meta)
		count++
	}
	if count > 0 {
		flush()
	}
	return hits
}

const snapshotKey = "__snap_v1__"

// Checkpoint freezes write admission while copying the published state.
// Readers and Raft callbacks can continue during filesystem operations.
func (s *Server) Checkpoint() error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	lsn, payload, err := s.snapshotPayload()
	if err != nil {
		return err
	}
	if s.raft != nil {
		return s.raft.CompactSnapshot(lsn, payload)
	}
	return s.log.CompactCheckpoint(wal.Checkpoint{LSN: lsn, State: map[string][]byte{snapshotKey: payload}})
}

func (s *Server) snapshotPayload() (uint64, []byte, error) {
	s.acidMu.Lock()
	for s.pendingWrites > 0 {
		s.applyCond.Wait()
	}
	if s.applyErr != nil {
		err := s.applyErr
		s.acidMu.Unlock()
		return 0, nil, err
	}
	lsn := s.applied
	tx := pgTx{writeSet: make(map[string]txWrite, len(s.kv))}
	now := time.Now().UnixMilli()
	for k, e := range s.kv {
		if e.expires == 0 || e.expires > now {
			tx.writeSet[k] = txWrite{entry: e}
		}
	}
	for name, t := range s.tables {
		tx.putJSON(tablePrefix+name, t)
	}
	for k, d := range s.indexes {
		tx.putJSON(k, d)
	}
	for table, rows := range s.rows {
		for pk, r := range rows {
			tx.putJSON(rowPrefix+table+":"+pk, r)
		}
	}
	for id, v := range s.vectors {
		tx.writeSet[vecPrefix+fmt.Sprint(id)] = txWrite{entry: entry{value: string(v.encode())}}
	}
	s.acidMu.Unlock()
	return lsn, encodeBatch(tx.writeSet), nil
}
