package raft

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"m31labs.dev/deltadb/wal"
)

func checkLSNs(t *testing.T, nodes []*Node) {
	t.Helper()
	for _, n := range nodes {
		s := n.LSNs()
		if s.PublishedLSN > s.ReplicatedLSN || s.ReplicatedLSN > s.DurableLSN || s.DurableLSN > s.AppendLSN || !n.InvariantsOK() {
			t.Fatalf("node %d invalid LSNs %+v", n.ID(), s)
		}
	}
}

func waitLeader(t *testing.T, nodes []*Node) *Node {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		var leader *Node
		count := 0
		for _, n := range nodes {
			if role, _ := n.State(); role == "leader" {
				leader = n
				count++
			}
		}
		if count == 1 {
			return leader
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no unique leader")
	return nil
}

func TestThreeNodeRaftFailoverZeroLoss(t *testing.T) {
	exerciseFailover(t, NewNode)
}

func exerciseFailover(t *testing.T, factory func(NodeConfig) (*Node, error)) {
	t.Helper()
	peers := make(map[uint64]string)
	nodes := make([]*Node, 3)
	create := func(c NodeConfig) *Node {
		n, err := factory(c)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := n.Stop(); err != nil {
				t.Error(err)
			}
		})
		return n
	}
	for i := range nodes {
		id := uint64(i + 1)
		n := create(NodeConfig{
			ID: id, Addr: "127.0.0.1:0", Peers: peers, DataDir: t.TempDir(),
			ElectionTimeoutMin: 120 * time.Millisecond, ElectionTimeoutMax: 240 * time.Millisecond,
			HeartbeatInterval: 40 * time.Millisecond,
		})
		peers[id] = n.Addr()
		nodes[i] = n
	}
	for _, n := range nodes {
		if err := n.Start(); err != nil {
			t.Fatal(err)
		}
	}
	leader := waitLeader(t, nodes)
	_, oldTerm := leader.State()
	expected := make(map[string][]byte)
	write := func(start int) {
		t.Helper()
		for i := start; i < start+15; i++ {
			key, val := fmt.Sprintf("k%d", i), []byte(fmt.Sprintf("value-%d", i))
			lsn, term, err := leader.Propose(key, val)
			if err != nil || lsn == 0 || term == 0 || leader.LSNs().PublishedLSN < lsn {
				t.Fatalf("%s LSN %d term %d: %v", key, lsn, term, err)
			}
			expected[key] = val
			checkLSNs(t, nodes)
		}
	}
	write(0)
	cfg := leader.cfg
	cfg.Addr = leader.Addr()
	if err := leader.Stop(); err != nil {
		t.Fatal(err)
	}
	var survivors []*Node
	for _, n := range nodes {
		if n != leader {
			survivors = append(survivors, n)
		}
	}
	leader = waitLeader(t, survivors)
	_, newTerm := leader.State()
	if newTerm <= oldTerm {
		t.Fatalf("term %d after %d", newTerm, oldTerm)
	}
	write(15)
	restarted := create(cfg)
	nodes[cfg.ID-1] = restarted
	if len(restarted.SnapshotKeys()) != 15 {
		t.Fatal("lost committed prefix on restart")
	}
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		checkLSNs(t, nodes)
		converged := true
		for _, n := range nodes {
			if !reflect.DeepEqual(n.SnapshotKeys(), expected) || n.LSNs().PublishedLSN != leader.LogLen() {
				converged = false
			}
		}
		if converged {
			break
		}
		if time.Now().After(deadline) {
			for _, n := range nodes {
				t.Log(n.ID(), n.LSNs(), len(n.SnapshotKeys()))
			}
			t.Fatal("cluster failed to converge")
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("terms %d to %d, 30/30 acknowledged values on all three nodes", oldTerm, newTerm)
	for _, n := range nodes {
		if err := n.Stop(); err != nil {
			t.Fatal(err)
		}
	}
}

// Drive the follower synchronously to test precise crash boundaries without
// elections or background heartbeats changing its term.
func testFollower(t *testing.T, dir string) *Node {
	t.Helper()
	d, err := wal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg: NodeConfig{ID: 1}, role: "follower", disk: d,
		ctx: ctx, cancel: cancel, changed: make(chan struct{}),
		kv: make(map[string][]byte), peers: map[uint64]*peer{2: {}, 3: {}},
	}
	t.Cleanup(func() {
		cancel()
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	if err = n.restore(); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRaftStaleTermRejection(t *testing.T) {
	dir := t.TempDir()
	n := testFollower(t, dir)
	if !n.handle(request{Method: "RequestVote", From: 2, Term: 5}).OK {
		t.Fatal("vote refused")
	}
	if err := n.disk.Close(); err != nil {
		t.Fatal(err)
	}
	n = testFollower(t, dir)
	for _, method := range []string{"RequestVote", "AppendEntries"} {
		res := n.handle(request{Method: method, From: 2, Term: 4})
		if res.OK || res.Term != 5 || n.LeaderID() != 0 {
			t.Fatal(method, res)
		}
	}
	if n.handle(request{Method: "RequestVote", From: 3, Term: 5}).OK {
		t.Fatal("double vote across restart")
	}
}

func TestRaftConflictRecovery(t *testing.T) {
	dir := t.TempDir()
	n := testFollower(t, dir)
	appendRPC := func(term, commit uint64, val string) bool {
		r := wal.Record{Kind: wal.KindRaftEntry, LSN: 1, PageID: 1, Epoch: term, TxID: term, HLC: term, Payload: wal.EncodeKVPayload("k", []byte(val))}
		return n.handle(request{Method: "AppendEntries", Term: term, From: 2, Entry: &r, Commit: commit}).OK
	}
	if !appendRPC(1, 0, "old") || n.LSNs().DurableLSN != 1 {
		t.Fatal(n.LSNs())
	}
	if err := n.disk.Close(); err != nil {
		t.Fatal(err)
	}
	n = testFollower(t, dir)
	if _, ok := n.Get("k"); ok {
		t.Fatal("published uncommitted suffix")
	}
	if !appendRPC(2, 1, "new") || appendRPC(3, 1, "bad") {
		t.Fatal(n.LSNs())
	}
	if err := n.disk.Close(); err != nil {
		t.Fatal(err)
	}
	n = testFollower(t, dir)
	if v, ok := n.Get("k"); !ok || string(v) != "new" || n.LSNs().PublishedLSN != 1 {
		t.Fatal(n.LSNs(), string(v))
	}
}

// Use the same RPC framing and deadlines over synchronous pipes. Unlike
// TCP, every write here must wait for the receiving goroutine to read it.
type pipeListener struct {
	addr     net.Addr
	incoming chan net.Conn
	done     chan struct{}
	once     sync.Once
}

func (l *pipeListener) Addr() net.Addr { return l.addr }

func (l *pipeListener) Close() error { l.once.Do(func() { close(l.done) }); return nil }

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.incoming:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func TestPipeRaftFailover(t *testing.T) {
	var listeners sync.Map
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		v, ok := listeners.Load(addr)
		if !ok {
			return nil, net.ErrClosed
		}
		l := v.(*pipeListener)
		a, b := net.Pipe()
		select {
		case l.incoming <- b:
			return a, nil
		case <-ctx.Done():
		case <-l.done:
		}
		a.Close()
		b.Close()
		return nil, net.ErrClosed
	}
	exerciseFailover(t, func(cfg NodeConfig) (*Node, error) {
		listen := func(network, addr string) (net.Listener, error) {
			l := &pipeListener{
				addr:     &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(cfg.ID)},
				incoming: make(chan net.Conn), done: make(chan struct{}),
			}
			listeners.Store(l.addr.String(), l)
			return l, nil
		}
		return newNode(cfg, listen, dial)
	})
}

func TestRaftNoQuorum(t *testing.T) {
	n := testFollower(t, t.TempDir())
	n.cfg.ElectionTimeoutMax = 10 * time.Millisecond
	n.state.Term = 1
	n.vote = n.ID()
	if !n.persist() {
		t.Fatal(n.failure)
	}
	n.win()
	i, _, err := n.Propose("minority", []byte("uncommitted"))
	if err != context.DeadlineExceeded || i != 1 {
		t.Fatal(i, err)
	}
	s := n.LSNs()
	if s.AppendLSN != 1 || s.DurableLSN != 1 || s.ReplicatedLSN != 0 || s.PublishedLSN != 0 {
		t.Fatal(s)
	}
	if _, ok := n.Get("minority"); ok {
		t.Fatal("published without a quorum")
	}
}
