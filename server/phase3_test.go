package server

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/odvcencio/deltadb/raft"
)

func dialTCPClient(t *testing.T, addr string) *client {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { conn.Close() })
	return newClient(t, conn)
}

func startLiveServer(t *testing.T, dir string, rn *raft.Node, hints map[uint64]string) *Server {
	t.Helper()
	s, err := Open(Config{
		DataDir:     dir,
		PGAddr:      "127.0.0.1:0",
		RESPAddr:    "127.0.0.1:0",
		Raft:        rn,
		LeaderHints: hints,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		s.Close()
		t.Fatal(err)
	}
	return s
}

func decodePGDataCols(raw string) []string {
	if len(raw) < 2 {
		return nil
	}
	n := int(raw[0])<<8 | int(raw[1])
	out := make([]string, 0, n)
	off := 2
	for i := 0; i < n && off+4 <= len(raw); i++ {
		l := int(int32(uint32(raw[off])<<24 | uint32(raw[off+1])<<16 | uint32(raw[off+2])<<8 | uint32(raw[off+3])))
		off += 4
		if l < 0 || off+l > len(raw) {
			out = append(out, "")
			continue
		}
		out = append(out, raw[off:off+l])
		off += l
	}
	return out
}

func pgExecSelectOne(t *testing.T, c *client, sql string, status byte) string {
	t.Helper()
	return c.query(sql, "TDC", status)
}

func TestLiveACIDRollbackAndSSIWriteSkew40001(t *testing.T) {
	dir := t.TempDir()
	s := startLiveServer(t, dir, nil, nil)

	// (a) ROLLBACK leaves zero durable effect across restart.
	c1 := dialTCPClient(t, s.PGAddr())
	c1.startup()
	c1.query("BEGIN", "C", 'T')
	c1.query("SET rolled = 'yes'", "C", 'T')
	c1.query("INSERT INTO kv (k, v) VALUES ('rolled2', 'yes')", "C", 'T')
	if got := pgExecSelectOne(t, c1, "SELECT v FROM kv WHERE k = 'rolled'", 'T'); !strings.Contains(got, "yes") {
		t.Fatalf("expected read-your-own-write inside tx, got %q", got)
	}
	c1.query("ROLLBACK", "C", 'I')
	if got := c1.query("SELECT v FROM kv WHERE k = 'rolled'", "TC", 'I'); strings.Contains(got, "yes") {
		t.Fatalf("rolled-back key leaked: %q", got)
	}

	// (b) Abrupt TCP disconnect mid-tx discards buffered writes cleanly.
	conn2, err := net.DialTimeout("tcp", s.PGAddr(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c2 := newClient(t, conn2)
	c2.startup()
	c2.query("BEGIN", "C", 'T')
	c2.query("SET dropped = 'yes'", "C", 'T')
	conn2.Close()
	time.Sleep(30 * time.Millisecond)

	// (c) Seed accounts a=100, b=100 then execute classic SSI write-skew across two live TCP connections.
	c1.query("SET a = '100'", "C", 'I')
	c1.query("SET b = '100'", "C", 'I')

	txA := dialTCPClient(t, s.PGAddr())
	txA.startup()
	txB := dialTCPClient(t, s.PGAddr())
	txB.startup()

	txA.query("BEGIN", "C", 'T')
	txB.query("BEGIN", "C", 'T')
	if !strings.Contains(pgExecSelectOne(t, txA, "SELECT v FROM kv WHERE k = 'a'", 'T'), "100") ||
		!strings.Contains(pgExecSelectOne(t, txA, "SELECT v FROM kv WHERE k = 'b'", 'T'), "100") {
		t.Fatal("txA snapshot read mismatch")
	}
	if !strings.Contains(pgExecSelectOne(t, txB, "SELECT v FROM kv WHERE k = 'a'", 'T'), "100") ||
		!strings.Contains(pgExecSelectOne(t, txB, "SELECT v FROM kv WHERE k = 'b'", 'T'), "100") {
		t.Fatal("txB snapshot read mismatch")
	}
	txA.query("UPDATE kv SET v = '0' WHERE k = 'a'", "C", 'T')
	txB.query("UPDATE kv SET v = '0' WHERE k = 'b'", "C", 'T')

	// First COMMIT succeeds; second MUST fail with SQLSTATE 40001 and status 'E'!
	txA.query("COMMIT", "C", 'I')
	errMsg := txB.query("COMMIT", "E", 'E')
	if !strings.Contains(errMsg, "40001") {
		t.Fatalf("expected SQLSTATE 40001 serialization_failure, got %q", errMsg)
	}
	txB.query("ROLLBACK", "C", 'I')

	// Close & reopen to prove durable state: neither rolled/dropped persisted, and a+b == 100!
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := startLiveServer(t, dir, nil, nil)
	defer s2.Close()

	cr := dialTCPClient(t, s2.PGAddr())
	cr.startup()
	if strings.Contains(cr.query("SELECT v FROM kv WHERE k = 'rolled'", "TC", 'I'), "yes") ||
		strings.Contains(cr.query("SELECT v FROM kv WHERE k = 'dropped'", "TC", 'I'), "yes") {
		t.Fatal("uncommitted tx survived server restart")
	}
	aVal := decodePGDataCols(pgExecSelectOne(t, cr, "SELECT v FROM kv WHERE k = 'a'", 'I'))
	bVal := decodePGDataCols(pgExecSelectOne(t, cr, "SELECT v FROM kv WHERE k = 'b'", 'I'))
	if len(aVal) != 1 || len(bVal) != 1 || aVal[0] == bVal[0] || (aVal[0] != "0" && bVal[0] != "0") || (aVal[0] != "100" && bVal[0] != "100") {
		t.Fatalf("SSI invariant violated after restart: a=%v b=%v", aVal, bVal)
	}
	t.Logf("ACID_SSI_LIVE_TCP_OK a=%s b=%s rolled=absent dropped=absent err=40001", aVal[0], bVal[0])
}

func TestLiveVectorSearchAndRestartPersistence(t *testing.T) {
	dir := t.TempDir()
	s := startLiveServer(t, dir, nil, nil)

	c := dialTCPClient(t, s.PGAddr())
	c.startup()
	c.query("VEC_UPSERT(101, 2, 3, [11, 9])", "C", 'I')
	c.query("VEC_UPSERT(202, 1, 1, [15, 15])", "C", 'I')
	c.query("VEC_UPSERT(303, 3, 3, [14, 12])", "C", 'I')

	verifyVec := func(cl *client) {
		raw1 := cl.query("VEC_SEARCH(3, 2, [2, 1])", "TDDC", 'I')
		if !strings.Contains(raw1, "303") || !strings.Contains(raw1, "101") || strings.Contains(raw1, "202") {
			t.Fatalf("VEC_SEARCH mismatch (expected 303,101 excl 202): %q", raw1)
		}
		if strings.Index(raw1, "303") > strings.Index(raw1, "101") {
			t.Fatalf("expected 303 ranked ahead of 101: %q", raw1)
		}
		raw2 := cl.query("SELECT id, score FROM vectors WHERE meta & 3 = 3 ORDER BY vec <=> [2, 1] LIMIT 2", "TDDC", 'I')
		if !strings.Contains(raw2, "303") || !strings.Contains(raw2, "101") || strings.Contains(raw2, "202") {
			t.Fatalf("SELECT vector <=> mismatch: %q", raw2)
		}
	}
	verifyVec(c)

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := startLiveServer(t, dir, nil, nil)
	defer s2.Close()

	c2 := dialTCPClient(t, s2.PGAddr())
	c2.startup()
	verifyVec(c2)
	t.Log("VECTOR_LIVE_TCP_PERSIST_OK top2=[303,101] filtered_out=202")
}

type clusterNode struct {
	id   uint64
	dir  string
	raft *raft.Node
	srv  *Server
}

func startClusterNode(t *testing.T, id uint64, dir, raftAddr string, peers map[uint64]string, hints map[uint64]string) *clusterNode {
	t.Helper()
	rn, err := raft.NewNode(raft.NodeConfig{
		ID:                 id,
		Addr:               raftAddr,
		Peers:              peers,
		DataDir:            dir + "/raft",
		HeartbeatInterval:  40 * time.Millisecond,
		ElectionTimeoutMin: 160 * time.Millisecond,
		ElectionTimeoutMax: 320 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := startLiveServer(t, dir+"/srv", rn, hints)
	if err := rn.Start(); err != nil {
		s.Close()
		rn.Stop()
		t.Fatal(err)
	}
	return &clusterNode{id: id, dir: dir, raft: rn, srv: s}
}

func waitLeader(t *testing.T, nodes []*clusterNode) *clusterNode {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []*clusterNode
		for _, n := range nodes {
			if n != nil && n.raft.IsLeader() {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("timed out waiting for Raft leader election")
	return nil
}

func TestLiveClusterPGWireAndRESP3Failover(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	// Pre-bind ephemeral Raft listeners to obtain addresses cleanly.
	addrs := make([]string, 3)
	tmpR := make([]*raft.Node, 3)
	for i := 0; i < 3; i++ {
		rn, err := raft.NewNode(raft.NodeConfig{
			ID:                 uint64(i + 1),
			Addr:               "127.0.0.1:0",
			DataDir:            dirs[i] + "/raft",
			HeartbeatInterval:  40 * time.Millisecond,
			ElectionTimeoutMin: 160 * time.Millisecond,
			ElectionTimeoutMax: 320 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		addrs[i] = rn.Addr()
		tmpR[i] = rn
		rn.Stop()
	}
	peers := map[uint64]string{1: addrs[0], 2: addrs[1], 3: addrs[2]}
	nodes := make([]*clusterNode, 3)
	hints := make(map[uint64]string, 3)
	for i := 0; i < 3; i++ {
		nodes[i] = startClusterNode(t, uint64(i+1), dirs[i], addrs[i], peers, hints)
		hints[uint64(i+1)] = nodes[i].srv.PGAddr()
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				n.srv.Close()
				n.raft.Stop()
			}
		}
	}()

	leader := waitLeader(t, nodes)
	var follower *clusterNode
	for _, n := range nodes {
		if n.id != leader.id {
			follower = n
			break
		}
	}

	// Follower MUST reject writes with SQLSTATE 25006 + leader hint / RESP -READONLY!
	fpg := dialTCPClient(t, follower.srv.PGAddr())
	fpg.startup()
	ferr := fpg.query("SET fw_blocked = 'no'", "E", 'I')
	if !strings.Contains(ferr, "25006") || !strings.Contains(ferr, fmt.Sprintf("leader_id=%d", leader.id)) {
		t.Fatalf("expected follower 25006 leader hint, got %q", ferr)
	}
	fresp := dialTCPClient(t, follower.srv.RESPAddr())
	fresp.write([]byte("*3\r\n$3\r\nSET\r\n$2\r\nfk\r\n$2\r\nfv\r\n"))
	line, err := fresp.r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "-READONLY leader=") {
		t.Fatalf("expected RESP -READONLY leader hint, got %q (err=%v)", line, err)
	}

	// Execute real PGWire BEGIN/COMMIT + VEC_UPSERT + RESP3 SET/GET on leader.
	lpg := dialTCPClient(t, leader.srv.PGAddr())
	lpg.startup()
	lpg.query("BEGIN", "C", 'T')
	lpg.query("INSERT INTO kv (k, v) VALUES ('sql_k1', 'v1')", "C", 'T')
	lpg.query("COMMIT", "C", 'I')
	lpg.query("VEC_UPSERT(77, 2, 3, [14, 10])", "C", 'I')

	lresp := dialTCPClient(t, leader.srv.RESPAddr())
	lresp.resp("+OK\r\n", "SET", "r_k1", "hello")
	lresp.resp("$5\r\nhello\r\n", "GET", "r_k1")

	// Kill leader node mid-flight!
	killedID := leader.id
	killedIdx := int(killedID - 1)
	oldTerm := leader.raft.LSNs().Term
	if !leader.raft.InvariantsOK() {
		t.Fatal("killed leader violated LSN invariants")
	}
	leader.srv.Close()
	leader.raft.Stop()
	nodes[killedIdx] = nil

	// Wait for surviving 2 nodes to elect a new leader.
	newLeader := waitLeader(t, nodes)
	if newLeader.id == killedID || newLeader.raft.LSNs().Term <= oldTerm {
		t.Fatalf("expected new leader != %d and term > %d, got id=%d term=%d",
			killedID, oldTerm, newLeader.id, newLeader.raft.LSNs().Term)
	}

	// Reconnect over live TCP to new leader & verify 100% survived + commit more writes!
	npg := dialTCPClient(t, newLeader.srv.PGAddr())
	npg.startup()
	if got := pgExecSelectOne(t, npg, "SELECT v FROM kv WHERE k = 'sql_k1'", 'I'); !strings.Contains(got, "v1") {
		t.Fatalf("sql_k1 lost across failover: %q", got)
	}
	if vraw := npg.query("VEC_SEARCH(3, 1, [2, 1])", "TDC", 'I'); !strings.Contains(vraw, "77") {
		t.Fatalf("vector 77 lost across failover: %q", vraw)
	}
	npg.query("BEGIN", "C", 'T')
	npg.query("INSERT INTO kv (k, v) VALUES ('sql_k2', 'v2')", "C", 'T')
	npg.query("COMMIT", "C", 'I')

	nresp := dialTCPClient(t, newLeader.srv.RESPAddr())
	nresp.resp("$5\r\nhello\r\n", "GET", "r_k1")
	nresp.resp("+OK\r\n", "SET", "r_k2", "world")

	// Restart old leader on its same DataDir and verify full 3-node convergence!
	nodes[killedIdx] = startClusterNode(t, killedID, dirs[killedIdx], addrs[killedIdx], peers, hints)
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, n := range nodes {
			if !n.raft.InvariantsOK() {
				t.Fatalf("node %d violated 4-stage LSN invariant: %+v", n.id, n.raft.LSNs())
			}
			rc := dialTCPClient(t, n.srv.RESPAddr())
			rc.write([]byte("*2\r\n$3\r\nGET\r\n$4\r\nr_k2\r\n"))
			ln, _ := rc.r.ReadString('\n')
			val, _ := rc.r.ReadString('\n')
			rc.Close()
			if ln != "$5\r\n" || val != "world\r\n" {
				ok = false
				break
			}
		}
		if ok {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}

	for _, n := range nodes {
		pg := dialTCPClient(t, n.srv.PGAddr())
		pg.startup()
		for _, kv := range [][2]string{{"sql_k1", "v1"}, {"sql_k2", "v2"}} {
			if got := pgExecSelectOne(t, pg, fmt.Sprintf("SELECT v FROM kv WHERE k = '%s'", kv[0]), 'I'); !strings.Contains(got, kv[1]) {
				t.Fatalf("node %d missing %s=%s: got %q", n.id, kv[0], kv[1], got)
			}
		}
		if vraw := pg.query("VEC_SEARCH(3, 1, [2, 1])", "TDC", 'I'); !strings.Contains(vraw, "77") {
			t.Fatalf("node %d missing vector 77: %q", n.id, vraw)
		}
		rc := dialTCPClient(t, n.srv.RESPAddr())
		rc.resp("$5\r\nhello\r\n", "GET", "r_k1")
		rc.resp("$5\r\nworld\r\n", "GET", "r_k2")
	}
	t.Logf("LIVE_CLUSTER_FAILOVER_OK old_leader=%d new_leader=%d old_term=%d new_term=%d converged_nodes=3",
		killedID, newLeader.id, oldTerm, newLeader.raft.LSNs().Term)
}
