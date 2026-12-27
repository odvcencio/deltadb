package server

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func writeSnapshotRecords(pg, rc *client, first, last int) {
	for i := first; i <= last; i++ {
		pg.query(fmt.Sprintf("insert into orders values(%d,'group%d',%d)", i, i%2, i*10), "C", 'I')
		rc.resp("+OK\r\n", "SET", fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i))
		pg.query(fmt.Sprintf("vec_upsert(%d,1,1,[10])", i), "C", 'I')
	}
}

func checkSnapshotRecords(pg, rc *client) {
	var rows, hits []string
	var groups [2][]string
	for i := 1; i <= 100; i++ {
		rows = append(rows, fmt.Sprintf("%d|group%d|%d", i, i%2, i*10))
		groups[i%2] = append(groups[i%2], fmt.Sprint(i))
		hits = append(hits, fmt.Sprintf("%d|2", i))
		v := fmt.Sprintf("value%d", i)
		rc.resp(fmt.Sprintf("$%d\r\n%s\r\n", len(v), v), "GET", fmt.Sprintf("key%d", i))
	}
	sqlRows(pg, "select * from orders order by id", 'I', rows...)
	for i, ids := range groups {
		query := fmt.Sprintf("select id from orders where grp='group%d' order by id", i)
		sqlRows(pg, "explain "+query, 'I', "IndexScan on orders(idx_orders_grp)", "Sort")
		sqlRows(pg, query, 'I', ids...)
	}
	sqlRows(pg, "vec_search(1,100,[1])", 'I', hits...)
}

func createOrders(pg *client) {
	pg.query("create table orders(id int primary key, grp text, amt int)", "C", 'I')
	pg.query("create index idx_orders_grp on orders(grp)", "C", 'I')
}

func TestRaftClusterSnapshotCompactionAndLaggingFollowerCatchup(t *testing.T) {
	peers := map[uint64]string{}
	var listeners [3]net.Listener
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		socketError(t, err)
		defer l.Close()
		listeners[i] = l
		peers[uint64(i+1)] = l.Addr().String()
	}
	nodes := make([]*clusterNode, 3)
	start := func(i int, dir string) {
		id := uint64(i + 1)
		listeners[i].Close()
		n := startClusterNode(t, id, dir, peers[id], peers, nil)
		nodes[i] = n
		t.Cleanup(func() { n.srv.Close(); n.raft.Stop() })
	}
	start(0, t.TempDir())
	start(1, t.TempDir())
	leader := waitLeader(t, nodes)
	dir := t.TempDir()
	start(2, dir)
	connect := func(n *clusterNode) (*client, *client) {
		pg := dialTCPClient(t, n.srv.PGAddr())
		pg.startup()
		rc := dialTCPClient(t, n.srv.RESPAddr())
		rc.hello()
		pg.SetDeadline(time.Now().Add(90 * time.Second))
		rc.SetDeadline(time.Now().Add(90 * time.Second))
		return pg, rc
	}
	wait := func(n *clusterNode, index uint64) {
		t.Helper()
		for until := time.Now().Add(10 * time.Second); time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
			n.srv.acidMu.Lock()
			applied, err := n.srv.applied, n.srv.applyErr
			n.srv.acidMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if applied >= index {
				return
			}
		}
		t.Fatalf("node %d did not reach %d, got %+v", n.id, index, n.raft.LSNs())
	}
	pg, rc := connect(leader)
	createOrders(pg)
	writeSnapshotRecords(pg, rc, 1, 50)
	wait(nodes[2], leader.raft.LSNs().PublishedLSN)
	if err := nodes[2].srv.Close(); err != nil {
		t.Fatal(err)
	}
	if err := nodes[2].raft.Stop(); err != nil {
		t.Fatal(err)
	}
	writeSnapshotRecords(pg, rc, 51, 100)
	before := checkpointStatus(t, pg, rc)
	pg.query("CHECKPOINT", "C", 'I')
	after := checkpointStatus(t, pg, rc)
	t.Logf("WAL bytes %d -> %d at LSN %d", before["wal_bytes"], after["wal_bytes"], after["snapshot_lsn"])
	if after["wal_bytes"] >= before["wal_bytes"]/2 || after["snapshot_lsn"] < 150 || after["base_lsn"] != after["applied_lsn"] || after["fsync_count"] == 0 {
		t.Fatal(after)
	}
	start(2, dir)
	for _, n := range nodes {
		wait(n, uint64(after["applied_lsn"]))
		pg, rc := connect(n)
		if n.id == 3 && checkpointStatus(t, pg, rc)["base_lsn"] == 0 {
			t.Fatal("missing installed snapshot")
		}
		checkSnapshotRecords(pg, rc)
		if n.id != leader.id {
			pg.query("CHECKPOINT", "C", 'I')
			if checkpointStatus(t, pg, rc)["base_lsn"] != after["base_lsn"] {
				t.Fatal("follower checkpoint failed")
			}
		}
	}
}

func TestRaftSnapshotAtomicRestore(t *testing.T) {
	src := openTest(t, Config{DataDir: t.TempDir()})
	pg := sqlPipe(t, src)
	rc := newClient(t, pipe(t, src.HandleRESPConn))
	createOrders(pg)
	writeSnapshotRecords(pg, rc, 1, 100)
	index, data, err := src.snapshotPayload()
	if err != nil {
		t.Fatal(err)
	}
	dst := openTest(t, Config{DataDir: t.TempDir()})
	dst.applyRaftEntry("obsolete", []byte("old"), 1)
	if err := dst.applyRaftSnapshot(data, index); err != nil {
		t.Fatal(err)
	}
	if _, ok := dst.kv["obsolete"]; ok {
		t.Fatal("stale key")
	}
	if err := dst.applyRaftSnapshot(nil, index); err != nil {
		t.Fatal(err)
	}
	checkSnapshotRecords(sqlPipe(t, dst), newClient(t, pipe(t, dst.HandleRESPConn)))
	bad := encodeBatch(map[string]txWrite{tablePrefix + "orders": {entry: entry{value: "invalid"}}})
	if err := dst.applyRaftSnapshot(bad, index+1); err == nil || dst.applyErr == nil || dst.applied != index || len(dst.rows["orders"]) != 100 {
		t.Fatal("corrupt snapshot changed state")
	}
}
