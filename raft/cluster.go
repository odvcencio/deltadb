// Package raft implements fixed-membership Raft over localhost TCP.
package raft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/odvcencio/deltadb/wal"
)

var ErrNotLeader = errors.New("raft: not leader")

type NodeConfig struct {
	ID                                                        uint64
	Addr                                                      string
	Peers                                                     map[uint64]string
	DataDir                                                   string
	ElectionTimeoutMin, ElectionTimeoutMax, HeartbeatInterval time.Duration
}

type LSNState struct{ Term, AppendLSN, DurableLSN, ReplicatedLSN, PublishedLSN uint64 }

func (s LSNState) valid() bool {
	return s.PublishedLSN <= s.ReplicatedLSN && s.ReplicatedLSN <= s.DurableLSN && s.DurableLSN <= s.AppendLSN
}

type peer struct {
	addr        string
	wake        chan struct{}
	next, match uint64
	voted       bool
}

// Node owns one listener and one WAL. mu serializes transitions and disk
// writes. Network calls run outside mu, with one outbound worker per peer.
type Node struct {
	mu                  sync.Mutex
	cfg                 NodeConfig
	listener            net.Listener
	dial                func(context.Context, string, string) (net.Conn, error)
	ctx                 context.Context
	cancel              context.CancelFunc
	wg                  sync.WaitGroup
	started             bool
	stopOnce            sync.Once
	stopErr, failure    error
	disk                *wal.DiskWAL
	log                 []wal.Record // log[0] is the snapshot boundary
	snapIndex, snapTerm uint64
	appState            []byte
	onSnapshot          func([]byte, uint64) error
	state               LSNState
	kv                  map[string][]byte
	role                string
	leader, vote        uint64
	deadline, heartbeat time.Time
	peers               map[uint64]*peer
	changed             chan struct{}
	onApply             func(string, []byte, uint64)
	pending             []func()
	dispatching         bool
	lastData            uint64
}

// NewNode binds Addr immediately so callers can populate Peers with ephemeral
// addresses before Start. Membership is fixed at Start. IDs must be nonzero.
func NewNode(cfg NodeConfig) (*Node, error) {
	return newNode(cfg, net.Listen, (&net.Dialer{}).DialContext)
}

func newNode(cfg NodeConfig, listen func(string, string) (net.Listener, error), dial func(context.Context, string, string) (net.Conn, error)) (*Node, error) {
	if cfg.ID == 0 {
		return nil, errors.New("raft: zero ID")
	}
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:0"
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 40 * time.Millisecond
	}
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 5 * cfg.HeartbeatInterval
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 2 * cfg.ElectionTimeoutMin
	}
	if cfg.HeartbeatInterval <= 0 || cfg.ElectionTimeoutMin <= cfg.HeartbeatInterval || cfg.ElectionTimeoutMax < cfg.ElectionTimeoutMin {
		return nil, errors.New("raft: invalid timers")
	}
	l, err := listen("tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	d, err := wal.Open(cfg.DataDir)
	if err != nil {
		l.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg: cfg, listener: l, dial: dial,
		ctx: ctx, cancel: cancel, disk: d, role: "follower",
		kv: make(map[string][]byte), peers: make(map[uint64]*peer), changed: make(chan struct{}),
	}
	if err = n.restore(); err != nil {
		n.Stop()
		return nil, err
	}
	return n, nil
}

func (n *Node) entryAt(i uint64) (wal.Record, bool) {
	if i < n.snapIndex || i-n.snapIndex >= uint64(len(n.log)) {
		return wal.Record{}, false
	}
	return n.log[i-n.snapIndex], true
}

func (n *Node) termAt(i uint64) (uint64, bool) {
	r, ok := n.entryAt(i)
	return r.TxID, ok
}

func (n *Node) restore() error {
	s, ok, err := n.disk.LoadCheckpoint()
	if err != nil {
		return err
	}
	n.state.AppendLSN = n.disk.AppendLSN()
	n.state.DurableLSN = n.disk.DurableLSN()
	if ok {
		vote := s.State["vote"]
		if len(vote) != 8 {
			return errors.New("raft: invalid persistent vote")
		}
		n.vote = binary.LittleEndian.Uint64(vote)
		n.state.Term = s.Term
		n.state.ReplicatedLSN = s.LSN
		if idx, found := s.State["snap_index"]; found {
			term := s.State["snap_term"]
			if len(idx) != 8 || len(term) != 8 {
				return errors.New("raft: invalid snapshot metadata")
			}
			n.snapIndex = binary.LittleEndian.Uint64(idx)
			n.snapTerm = binary.LittleEndian.Uint64(term)
			n.appState = bytes.Clone(s.State["app_state"])
			if n.snapIndex > s.LSN || n.snapTerm > s.Term || (n.snapIndex == 0) != (n.snapTerm == 0) {
				return errors.New("raft: invalid snapshot boundary")
			}
			n.state.PublishedLSN = n.snapIndex
			n.lastData = n.snapIndex
		}
		if commit, found := s.State["commit_lsn"]; found {
			if len(commit) != 8 || binary.LittleEndian.Uint64(commit) < s.LSN {
				return errors.New("raft: invalid commit index")
			}
			n.state.ReplicatedLSN = binary.LittleEndian.Uint64(commit)
		}
	}
	if !n.state.valid() || n.disk.Stats().BaseLSN > n.snapIndex {
		return errors.New("raft: missing committed entries")
	}
	n.log = []wal.Record{{LSN: n.snapIndex, TxID: n.snapTerm}}
	records, err := n.disk.ReadFrom(n.snapIndex + 1)
	if err != nil {
		return err
	}
	for i, r := range records {
		if !validEntry(r, n.snapIndex+uint64(i)+1, n.log[i].TxID, n.state.Term) {
			return errors.New("raft: invalid persisted entry")
		}
		n.log = append(n.log, r)
	}
	n.apply()
	return nil
}

// CompactCheckpoint cuts at LSN, which may trail the commit index when
// the consumer lags or the log ends in a no-op. Persist both across restart.
func (n *Node) checkpoint(index, term, commit uint64, data []byte) wal.Checkpoint {
	encode := func(v uint64) []byte { return binary.LittleEndian.AppendUint64(nil, v) }
	return wal.Checkpoint{Term: max(n.state.Term, term), LSN: index, State: map[string][]byte{
		"vote": encode(n.vote), "snap_index": encode(index), "snap_term": encode(term),
		"app_state": data, "commit_lsn": encode(commit),
	}}
}

func (n *Node) persist() bool {
	s := n.checkpoint(n.snapIndex, n.snapTerm, n.state.ReplicatedLSN, n.appState)
	s.LSN = n.state.ReplicatedLSN
	return n.healthy(n.disk.WriteCheckpoint(s))
}

// CompactSnapshot retains any entries published after the application copy.
func (n *Node) CompactSnapshot(index uint64, appState []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index == n.snapIndex {
		return nil
	}
	term, ok := n.termAt(index)
	if !ok || index > n.state.PublishedLSN {
		return errors.New("raft: snapshot outside published log")
	}
	if len(appState) > maxPayload {
		return errors.New("raft: snapshot too large")
	}
	if n.ctx.Err() != nil {
		return n.ctx.Err()
	}
	data := bytes.Clone(appState)
	s := n.checkpoint(index, term, n.state.ReplicatedLSN, data)
	if err := n.disk.CompactCheckpoint(s); !n.healthy(err) {
		return err
	}
	n.setSnapshot(index, term, data, true)
	return nil
}

func (n *Node) setSnapshot(index, term uint64, data []byte, keep bool) {
	log := []wal.Record{{LSN: index, TxID: term}}
	if keep {
		log = append(log, n.log[index-n.snapIndex+1:]...)
	}
	n.log, n.snapIndex, n.snapTerm, n.appState = log, index, term, data
}

func (n *Node) WALStats() wal.WALStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.disk.Stats()
}

func (n *Node) healthy(err error) bool {
	if err != nil {
		n.failure = err
		n.role = "follower"
		n.cancel()
		n.listener.Close()
		return false
	}
	return true
}

func (n *Node) check() {
	if !n.state.valid() || n.state.PublishedLSN < n.snapIndex {
		panic("raft: out-of-order LSN transition")
	}
}

func (n *Node) notify() { close(n.changed); n.changed = make(chan struct{}) }

func (n *Node) Addr() string { return n.listener.Addr().String() }

func (n *Node) ID() uint64 { return n.cfg.ID }

func (n *Node) State() (string, uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role, n.state.Term
}

func (n *Node) LeaderID() uint64 { n.mu.Lock(); defer n.mu.Unlock(); return n.leader }

func (n *Node) LSNs() LSNState { n.mu.Lock(); defer n.mu.Unlock(); return n.state }

func (n *Node) InvariantsOK() bool { return n.LSNs().valid() }

func (n *Node) LogLen() uint64 { return n.LSNs().AppendLSN }

func (n *Node) Get(key string) ([]byte, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	v, ok := n.kv[key]
	return bytes.Clone(v), ok
}

func (n *Node) SnapshotKeys() map[string][]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	m := make(map[string][]byte, len(n.kv))
	for k, v := range n.kv {
		m[k] = bytes.Clone(v)
	}
	return m
}

func (n *Node) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.started || n.ctx.Err() != nil {
		return errors.New("raft: already started or stopped")
	}
	for id, addr := range n.cfg.Peers {
		if id == n.ID() {
			continue
		}
		if id == 0 || addr == "" {
			return errors.New("raft: invalid peer")
		}
		n.peers[id] = &peer{addr: addr, wake: make(chan struct{}, 1)}
	}
	n.started = true
	n.reset()
	n.run(n.accept)
	n.run(n.tick)
	for _, p := range n.peers {
		n.run(func() { n.worker(p) })
	}
	return nil
}

func (n *Node) Stop() error {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.cancel()
		n.role = "follower"
		n.leader = 0
		n.listener.Close()
		n.mu.Unlock()
		n.wg.Wait()
		n.stopErr = errors.Join(n.failure, n.disk.Close())
	})
	return n.stopErr
}

func (n *Node) reset() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	n.deadline = time.Now().Add(n.cfg.ElectionTimeoutMin + rand.N(span+1))
}

func (n *Node) tick() {
	t := time.NewTicker(n.cfg.HeartbeatInterval/4 + 1)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case now := <-t.C:
			n.mu.Lock()
			if n.ctx.Err() == nil {
				if n.role == "leader" {
					if !now.Before(n.heartbeat) {
						n.broadcast()
					}
				} else if !now.Before(n.deadline) {
					n.elect()
				}
			}
			n.unlockWorker()
		}
	}
}

func (p *peer) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (n *Node) broadcast() {
	n.heartbeat = time.Now().Add(n.cfg.HeartbeatInterval)
	for _, p := range n.peers {
		p.signal()
	}
}

func (n *Node) quorum() int { return (len(n.peers)+1)/2 + 1 }

func (n *Node) elect() {
	n.state.Term++
	n.role, n.vote, n.leader = "candidate", n.ID(), 0
	n.reset()
	if !n.persist() {
		return
	}
	for _, p := range n.peers {
		p.voted = false
	}
	if n.quorum() == 1 {
		n.win()
	} else {
		n.broadcast()
	}
}

func (n *Node) win() {
	n.role, n.leader = "leader", n.ID()
	for _, p := range n.peers {
		p.next, p.match = n.state.AppendLSN+1, 0
	}
	// A new term can commit an inherited suffix only through a current-term entry.
	if n.state.AppendLSN > n.state.ReplicatedLSN {
		if !n.appendLocal(nil) {
			return
		}
		n.advance()
	}
	n.broadcast()
}

func (n *Node) stepDown(term uint64) bool {
	n.role, n.leader = "follower", 0
	n.notify()
	n.reset()
	if term > n.state.Term {
		n.state.Term, n.vote = term, 0
		return n.persist()
	}
	return true
}

func (n *Node) appendLocal(payload []byte) bool {
	i, t := n.state.AppendLSN+1, n.state.Term
	r := wal.Record{Kind: wal.KindRaftEntry, LSN: i, PrevLSN: i - 1, PageID: i, TxID: t, Epoch: t, ActorID: n.ID(), Payload: payload}
	if !n.appendEntry(r) {
		return false
	}
	return n.flush()
}

func (n *Node) appendEntry(r wal.Record) bool {
	i, err := n.disk.Append(r)
	if !n.healthy(err) {
		return false
	}
	n.state.AppendLSN = i
	n.check()
	if r.HLC == 0 {
		var ok bool
		r, ok = n.disk.RecordAt(i)
		if !ok {
			return n.healthy(errors.New("raft: WAL readback failed"))
		}
	}
	n.log = append(n.log, r)
	return true
}

func (n *Node) flush() bool {
	i, err := n.disk.Sync()
	if !n.healthy(err) {
		return false
	}
	n.state.DurableLSN = i
	n.check()
	return true
}

func (n *Node) advance() {
	matches := []uint64{n.state.DurableLSN}
	for _, p := range n.peers {
		matches = append(matches, p.match)
	}
	slices.Sort(matches)
	i := matches[len(matches)-n.quorum()]
	if t, ok := n.termAt(i); ok && i > n.state.ReplicatedLSN && t == n.state.Term {
		if n.commit(i) {
			n.broadcast()
		}
	}
}

func (n *Node) commit(i uint64) bool {
	if i <= n.state.ReplicatedLSN {
		return true
	}
	n.state.ReplicatedLSN = i
	n.check()
	if !n.persist() {
		return false
	}
	n.apply()
	n.notify()
	return true
}

func (n *Node) IsLeader() bool {
	role, _ := n.State()
	return role == "leader"
}

func (n *Node) PeerAddr(id uint64) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if id == n.ID() {
		return n.Addr()
	}
	if p := n.peers[id]; p != nil {
		return p.addr
	}
	return ""
}

// SetOnSnapshot registers the snapshot consumer before SetOnApply starts replay.
func (n *Node) SetOnSnapshot(fn func([]byte, uint64) error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onSnapshot = fn
}

func (n *Node) enqueueSnapshot() {
	if fn := n.onSnapshot; fn != nil {
		data, index := bytes.Clone(n.appState), n.snapIndex
		n.pending = append(n.pending, func() {
			if err := fn(data, index); err != nil {
				n.mu.Lock()
				if n.ctx.Err() == nil {
					n.healthy(err)
				}
				n.mu.Unlock()
			}
		})
	}
}

// SetOnApply replays the committed prefix to a new consumer, then delivers
// future publications in log order. Nil detaches the consumer.
func (n *Node) SetOnApply(fn func(key string, val []byte, lsn uint64)) {
	n.mu.Lock()
	defer n.unlockAndDispatch()
	n.onApply = fn
	if fn != nil {
		if n.snapIndex > 0 {
			n.enqueueSnapshot()
		}
		for i := n.snapIndex + 1; i <= n.state.PublishedLSN; i++ {
			r, _ := n.entryAt(i)
			if len(r.Payload) != 0 {
				k, v, _ := wal.DecodeKVPayload(r.Payload)
				n.enqueue(k, v, r.LSN)
			}
		}
	}
}

func (n *Node) enqueue(k string, v []byte, lsn uint64) {
	if fn := n.onApply; fn != nil {
		n.pending = append(n.pending, func() { fn(k, bytes.Clone(v), lsn) })
	}
}

// Callbacks from Raft workers must be able to call Stop (which waits
// for those workers) or Propose (which may need their next RPC).
func (n *Node) unlockWorker() {
	if len(n.pending) > 0 && !n.dispatching {
		n.dispatching = true
		go n.drain()
	}
	n.mu.Unlock()
}

func (n *Node) unlockAndDispatch() {
	if len(n.pending) == 0 || n.dispatching {
		n.mu.Unlock()
		return
	}
	n.dispatching = true
	n.mu.Unlock()
	n.drain()
}

// A callback may itself propose. Only the outer dispatcher drains the queue.
func (n *Node) drain() {
	n.mu.Lock()
	for len(n.pending) > 0 {
		batch := n.pending
		n.pending = nil
		n.mu.Unlock()
		for _, call := range batch {
			call()
		}
		n.mu.Lock()
	}
	n.dispatching = false
	n.mu.Unlock()
}

func (n *Node) apply() {
	for n.state.PublishedLSN < n.state.ReplicatedLSN {
		r, _ := n.entryAt(n.state.PublishedLSN + 1)
		if len(r.Payload) > 0 {
			k, v, _ := wal.DecodeKVPayload(r.Payload) // checked before insertion
			n.kv[k] = v
			n.lastData = r.LSN
			n.enqueue(k, v, r.LSN)
		}
		n.state.PublishedLSN++
		n.check()
	}
}

// Propose waits for publication. A timeout leaves the outcome uncertain.
func (n *Node) Propose(key string, val []byte) (uint64, uint64, error) {
	return n.propose(key, val, nil)
}

var ErrStale = errors.New("raft: state changed or proposal outstanding")

// ProposeAt fences read-modify-write operations against leadership changes
// and unresolved earlier proposals. No-op log entries need no callback.
func (n *Node) ProposeAt(key string, val []byte, applied uint64) (uint64, uint64, error) {
	return n.propose(key, val, &applied)
}

func (n *Node) propose(key string, val []byte, applied *uint64) (uint64, uint64, error) {
	n.mu.Lock()
	defer n.unlockAndDispatch()
	term := n.state.Term
	if n.role != "leader" {
		return 0, term, ErrNotLeader
	}
	if applied != nil && (n.lastData != *applied || n.state.AppendLSN != n.state.PublishedLSN) {
		return 0, term, ErrStale
	}
	if len(key)+len(val) > maxPayload {
		return 0, term, errors.New("raft: proposal too large")
	}
	if !n.appendLocal(wal.EncodeKVPayload(key, val)) {
		return 0, term, n.failure
	}
	i := n.state.AppendLSN
	n.advance()
	n.broadcast()
	timer := time.NewTimer(3 * n.cfg.ElectionTimeoutMax)
	defer timer.Stop()
	for {
		if n.failure != nil {
			return i, term, n.failure
		}
		if n.role != "leader" || term != n.state.Term {
			return i, term, ErrNotLeader
		}
		if n.state.PublishedLSN >= i {
			return i, term, nil
		}
		changed := n.changed
		n.mu.Unlock()
		var err error
		select {
		case <-changed:
		case <-n.ctx.Done():
			err = ErrNotLeader
		case <-timer.C:
			err = context.DeadlineExceeded
		}
		n.mu.Lock()
		if err != nil {
			return i, term, err
		}
	}
}

// Index and LogTerm name the candidate's last entry or the leader's
// preceding entry. An empty AppendEntries is a heartbeat.
type request struct {
	Method                             string
	From, Term, Index, LogTerm, Commit uint64
	Entry                              *wal.Record
	Snapshot                           []byte `json:",omitempty"`
}

type response struct {
	Term uint64
	OK   bool
}

func validEntry(r wal.Record, i, prev, term uint64) bool {
	if r.Kind != wal.KindRaftEntry || r.LSN != i || r.PrevLSN != i-1 || r.PageID != i ||
		r.TxID == 0 || r.TxID < prev || r.TxID > term || r.Epoch != r.TxID || r.HLC == 0 || len(r.Payload) > maxPayload+8 {
		return false
	}
	if len(r.Payload) == 0 {
		return true
	}
	_, _, err := wal.DecodeKVPayload(r.Payload)
	return err == nil
}

func (n *Node) installSnapshot(q request) bool {
	if q.Index <= n.state.ReplicatedLSN {
		return true
	}
	if q.LogTerm == 0 || q.LogTerm > q.Term || len(q.Snapshot) > maxPayload {
		return false
	}
	t, ok := n.termAt(q.Index)
	keep := ok && q.Index <= n.state.DurableLSN && t == q.LogTerm
	data := bytes.Clone(q.Snapshot)
	s := n.checkpoint(q.Index, q.LogTerm, q.Index, data)
	if keep {
		if !n.healthy(n.disk.CompactCheckpoint(s)) {
			return false
		}
	} else {
		if !n.healthy(n.disk.InstallSnapshot(s)) {
			return false
		}
		// A discarded conflicting suffix may have extended past the snapshot.
		n.state.AppendLSN, n.state.DurableLSN = q.Index, q.Index
	}
	n.setSnapshot(q.Index, q.LogTerm, data, keep)
	n.state.ReplicatedLSN, n.state.PublishedLSN, n.lastData = q.Index, q.Index, q.Index
	clear(n.kv)
	n.check()
	n.enqueueSnapshot()
	n.notify()
	return true
}

func (n *Node) handle(q request) (out response) {
	n.mu.Lock()
	defer n.unlockWorker()
	defer func() { out.Term = n.state.Term }()
	if n.ctx.Err() != nil || q.Term < n.state.Term || q.Term == 0 || n.peers[q.From] == nil {
		return
	}
	if q.Term > n.state.Term && !n.stepDown(q.Term) {
		return
	}
	last := n.state.DurableLSN
	switch q.Method {
	case "RequestVote":
		t, _ := n.termAt(last)
		if (n.vote == 0 || n.vote == q.From) && (q.LogTerm > t || q.LogTerm == t && q.Index >= last) {
			n.vote = q.From
			n.reset()
			out.OK = n.persist()
		}
	case "AppendEntries", "InstallSnapshot":
		if n.role != "follower" {
			n.stepDown(q.Term)
		}
		n.leader = q.From
		n.reset()
		if q.Method == "InstallSnapshot" {
			out.OK = n.installSnapshot(q)
			return
		}
		if t, ok := n.termAt(q.Index); !ok || q.Index > last || t != q.LogTerm {
			return
		}
		matched := q.Index
		if r := q.Entry; r != nil {
			matched++
			if !validEntry(*r, matched, q.LogTerm, q.Term) {
				return
			}
			if t, _ := n.termAt(matched); matched <= last && t != r.TxID {
				if matched <= n.state.ReplicatedLSN || !n.healthy(n.disk.TruncateFrom(matched)) {
					return
				}
				n.log = n.log[:matched-n.snapIndex]
				n.state.AppendLSN, n.state.DurableLSN = matched-1, matched-1
				n.check()
			}
			if matched > n.state.AppendLSN {
				if !n.appendEntry(*r) || !n.flush() {
					return
				}
			}
		}
		// A follower may still have a longer, divergent suffix.
		out.OK = n.commit(min(q.Commit, matched))
	}
	return
}

func (n *Node) worker(p *peer) {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-p.wake:
		}
		n.mu.Lock()
		if n.ctx.Err() != nil {
			n.mu.Unlock()
			return
		}
		q := request{From: n.ID(), Term: n.state.Term}
		switch n.role {
		case "candidate":
			q.Method = "RequestVote"
			q.Index = n.state.DurableLSN
		case "leader":
			if p.next <= n.snapIndex {
				q.Method = "InstallSnapshot"
				q.Index, q.Commit = n.snapIndex, n.state.ReplicatedLSN
				q.Snapshot = bytes.Clone(n.appState)
				break
			}
			q.Method = "AppendEntries"
			q.Index, q.Commit = p.next-1, n.state.ReplicatedLSN
			if p.next <= n.state.DurableLSN {
				entry, _ := n.entryAt(p.next)
				q.Entry = &entry
			}
		default:
			n.mu.Unlock()
			continue
		}
		q.LogTerm, _ = n.termAt(q.Index)
		n.mu.Unlock()
		res, err := n.call(p.addr, q)
		if err == nil {
			n.receive(p, q, res)
		}
	}
}

func (n *Node) receive(p *peer, q request, res response) {
	n.mu.Lock()
	defer n.unlockWorker()
	if n.ctx.Err() != nil {
		return
	}
	if res.Term > n.state.Term {
		n.stepDown(res.Term)
		return
	}
	if q.Term != n.state.Term || res.Term != q.Term {
		return
	}
	if q.Method == "RequestVote" {
		if n.role == "candidate" && res.OK {
			p.voted = true
			votes := 1
			for _, other := range n.peers {
				if other.voted {
					votes++
				}
			}
			if votes >= n.quorum() {
				n.win()
			}
		}
		return
	}
	if n.role != "leader" {
		return
	}
	if !res.OK {
		if q.Method == "AppendEntries" && p.next > 1 {
			p.next = max(n.snapIndex, p.next-1)
			p.signal()
		}
		return
	}
	matched := q.Index
	if q.Entry != nil {
		matched++
	}
	p.match = max(p.match, matched)
	p.next = max(p.next, p.match+1)
	n.advance()
	if p.next <= n.state.DurableLSN {
		p.signal()
	}
}

const (
	maxPayload = 16 << 20
	maxFrame   = 24 << 20
)

func send(c net.Conn, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > maxFrame {
		return errors.New("raft: oversized RPC")
	}
	frame := net.Buffers{binary.BigEndian.AppendUint32(nil, uint32(len(b))), b}
	_, err = frame.WriteTo(c)
	return err
}

func recv(c net.Conn, v any) error {
	var h [4]byte
	if _, err := io.ReadFull(c, h[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(h[:])
	if size > maxFrame {
		return errors.New("raft: oversized RPC")
	}
	b := make([]byte, size)
	if _, err := io.ReadFull(c, b); err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func (n *Node) call(addr string, q request) (response, error) {
	timeout := n.cfg.ElectionTimeoutMin
	ctx, cancel := context.WithTimeout(n.ctx, timeout)
	defer cancel()
	var res response
	c, err := n.dial(ctx, "tcp", addr)
	if err != nil {
		return res, err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	if err = c.SetDeadline(time.Now().Add(timeout)); err == nil {
		err = send(c, q)
	}
	if err == nil {
		err = recv(c, &res)
	}
	return res, err
}

func (n *Node) accept() {
	for {
		c, err := n.listener.Accept()
		if err != nil {
			return
		}
		n.run(func() {
			defer c.Close()
			stop := context.AfterFunc(n.ctx, func() { c.Close() })
			defer stop()
			var q request
			if c.SetDeadline(time.Now().Add(n.cfg.ElectionTimeoutMax)) == nil && recv(c, &q) == nil {
				_ = send(c, n.handle(q))
			}
		})
	}
}

func (n *Node) run(fn func()) {
	n.wg.Add(1)
	go func() { defer n.wg.Done(); fn() }()
}
