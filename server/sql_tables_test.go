package server

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/odvcencio/deltadb/wal"
)

func sqlPipe(t *testing.T, s *Server) *client {
	c := newClient(t, pipe(t, s.HandlePGConn))
	c.startup()
	return c
}
func sqlRows(c *client, sql string, status byte, want ...string) {
	c.t.Helper()
	c.write(packet('Q', sql+"\x00"))
	c.pgRead("T", status)
	for _, expected := range want {
		got := decodePGDataCols(c.pgRead("D", status))
		if strings.Join(got, "|") != expected {
			c.t.Fatalf("%s returned %q, want %q", sql, got, expected)
		}
	}
	c.pgRead("CZ", status)
}
func sqlError(c *client, sql, code string, status byte) {
	c.t.Helper()
	if got := c.query(sql, "E", status); !strings.Contains(got, "C"+code+"\x00") {
		c.t.Fatalf("%s returned %q, want %s", sql, got, code)
	}
}
func TestSQLTablesIndexesJoinsExplainAndCatalog(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	s := openTest(t, cfg)
	c := sqlPipe(t, s)
	for _, sql := range []string{
		"CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR, active BOOLEAN,)",
		"CREATE TABLE IF NOT EXISTS users (id int)",
		"CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id INT, amount DOUBLE)",
		"INSERT INTO users (name, active) VALUES ('Ada',true)",
		"INSERT INTO users VALUES (2,'Bob',false)",
		"INSERT INTO users (name,active) VALUES ('O''Neil',true)",
		"INSERT INTO orders VALUES (11,1,13.5)",
		"CREATE INDEX idx_orders_user ON orders (user_id)",
		"CREATE INDEX IF NOT EXISTS idx_orders_user ON orders (user_id)",
		"INSERT INTO orders VALUES (12,2,50)",
		"INSERT INTO orders VALUES (13,1,9)",
	} {
		c.query(sql, "C", 'I')
	}
	sqlError(c, "CREATE TABLE users (a int)", "42P07", 'I')
	sqlError(c, "INSERT INTO users VALUES (01,'bad',false)", "23505", 'I')
	sqlError(c, "CREATE INDEX bad ON orders (missing)", "42703", 'I')
	for _, table := range []string{"users", "orders"} {
		row := decodePGDataCols(c.query("SELECT oid,relname FROM pg_catalog.pg_class WHERE relname='"+table+"'", "TDC", 'I'))
		oid, err := strconv.Atoi(row[0])
		if err != nil || oid < 16384 || row[1] != table {
			t.Fatal(row)
		}
		attrs := []string{"id|20", "name|25", "active|16"}
		if table == "orders" {
			attrs = []string{"id|20", "user_id|20", "amount|700"}
		}
		sqlRows(c, "select attname,atttypid from pg_catalog.pg_attribute where attrelid="+row[0]+" order by attnum", 'I', attrs...)
	}
	sqlRows(c, "select indexname,columnname from pgw_catalog.pg_index where indexname='idx_orders_user'", 'I', "idx_orders_user|user_id")
	const indexed = "select id from orders where user_id=1 order by id"
	const plan = "IndexScan on orders(idx_orders_user)"
	sqlRows(c, "explain "+indexed, 'I', plan, "Sort")
	sqlRows(c, "explain select * from orders where amount>1", 'I', "SeqScan on orders")
	const join = "SELECT u.name, o.amount FROM users u INNER JOIN orders o ON u.id = o.user_id ORDER BY o.amount DESC LIMIT 2"
	sqlRows(c, "EXPLAIN "+join, 'I', "SeqScan on users", "SeqScan on orders", "HashJoin", "Sort", "Limit")
	sqlRows(c, join, 'I', "Bob|50", "Ada|13.5")
	sqlRows(c, "select u.name,o.amount from users u left join orders o on u.id=o.user_id where u.id>=3", 'I', "O'Neil|")
	sqlRows(c, "select u.name,b.id from users u join orders a on a.user_id=u.id join orders b on b.user_id=u.id where a.amount>10 and b.amount<=10", 'I', "Ada|13")
	sqlRows(c, indexed, 'I', "11", "13")
	c.query("update orders set user_id=2,amount=41 where user_id=1", "C", 'I')
	sqlRows(c, indexed, 'I')
	sqlRows(c, "select amount from orders where user_id=2 order by amount", 'I', "41", "41", "50")
	c.query("delete from orders where user_id=2 and amount!=50", "C", 'I')
	sqlRows(c, "select id from orders where user_id=2", 'I', "12")
	c.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	c = sqlPipe(t, openTest(t, cfg))
	sqlRows(c, "explain "+indexed, 'I', plan, "Sort")
	sqlRows(c, "select * from orders where user_id=2", 'I', "12|2|50")
	sqlRows(c, join, 'I', "Bob|50")
}

func TestSQLTablesExtendedDescribe(t *testing.T) {
	s := openTest(t, Config{DataDir: t.TempDir()})
	c := sqlPipe(t, s)
	c.query("create table metrics (id int primary key, label text, score real, ok bool)", "C", 'I')
	before := s.AppendLSN()
	c.write(bytes.Join([][]byte{
		packet('P', "s\x00insert into metrics values ($1,'a',1.5,true)\x00\x00\x00"),
		packet('B', "p\x00s\x00\x00\x00\x00\x01\x00\x00\x00\x011\x00\x00"),
		packet('D', "Pp\x00"), packet('H', "")}, nil))
	c.pgRead("12n", 'I')
	if s.AppendLSN() != before {
		t.Fatal("describe wrote to WAL")
	}
	c.write(append(packet('E', "p\x00\x00\x00\x00\x00"), packet('S', "")...))
	c.pgRead("CZ", 'I')
	c.write(bytes.Join([][]byte{
		packet('P', "q\x00select * from metrics where id=$1\x00\x00\x00"), packet('D', "Sq\x00"),
		packet('B', "r\x00q\x00\x00\x00\x00\x01\x00\x00\x00\x011\x00\x00"),
		packet('D', "Pr\x00"), packet('E', "r\x00\x00\x00\x00\x00"), packet('S', "")}, nil))
	for _, prefix := range []string{"1t", "2"} {
		c.pgRead(prefix, 'I')
		kind, err := c.r.ReadByte()
		if err != nil || kind != 'T' {
			t.Fatal(kind, err)
		}
		body, err := frame(c.r)
		if err != nil {
			t.Fatal(err)
		}
		d := cursor{b: body}
		if d.u16() != 4 {
			t.Fatal("column count")
		}
		for i, name := range []string{"id", "label", "score", "ok"} {
			if d.str() != name {
				t.Fatal(name)
			}
			d.take(6)
			if got := d.u32(); got != []int{20, 25, 700, 16}[i] {
				t.Fatal(name, got)
			}
			d.take(8)
		}
		if !d.done() {
			t.Fatal("invalid description")
		}
	}
	if got := decodePGDataCols(c.pgRead("DCZ", 'I')); !slices.Equal(got, []string{"1", "a", "1.5", "true"}) {
		t.Fatal(got)
	}
}

func TestSQLTablesACIDRollbackSSIAndTransactionalVec(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	s := openTest(t, cfg)
	a, b := sqlPipe(t, s), sqlPipe(t, s)
	a.query("create table items(id int primary key, qty int)", "C", 'I')
	a.query("insert into items values(1,7)", "C", 'I')
	a.query("create index qty_idx on items(qty)", "C", 'I')
	const search = "vec_search(1,10,[1])"
	const upsert = "vec_upsert(500,1,1,[10])"
	for _, sql := range []string{"begin", "insert into items values(2,7)", "update items set qty=9 where qty=7", upsert} {
		a.query(sql, "C", 'T')
	}
	sqlRows(a, "select id from items where qty=9 order by id", 'T', "1", "2")
	sqlRows(a, search, 'T', "500|2")
	sqlRows(b, search, 'I')
	sqlRows(b, "select * from items", 'I', "1|7")
	a.query("rollback", "C", 'I')
	sqlRows(a, search, 'I')
	sqlRows(a, "select * from items", 'I', "1|7")
	a.Close()
	b.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, cfg)
	a, b = sqlPipe(t, s), sqlPipe(t, s)
	sqlRows(a, search, 'I')
	sqlRows(a, "select * from items", 'I', "1|7")
	a.query("begin", "C", 'T')
	a.query(upsert, "C", 'T')
	sqlRows(a, "select id,score from vectors order by vec <=> [1] limit 1", 'T', "500|2")
	sqlRows(b, search, 'I')
	a.query("commit", "C", 'I')
	sqlRows(b, search, 'I', "500|2")
	for _, c := range []*client{a, b} {
		c.query("begin", "C", 'T')
		sqlRows(c, "select * from items where qty=7", 'T', "1|7")
		c.query("update items set qty=8 where id=1", "C", 'T')
	}
	a.query("commit", "C", 'I')
	sqlError(b, "commit", "40001", 'E')
	b.query("rollback", "C", 'I')
	a.query("begin", "C", 'T')
	b.query("insert into items values(3,8)", "C", 'I')
	sqlRows(a, "select id from items where qty=8", 'T', "1")
	a.query("insert into items values(4,10)", "C", 'T')
	sqlError(a, "commit", "40001", 'E')
	a.query("rollback", "C", 'I')
	for _, c := range []*client{a, b} {
		c.query("begin", "C", 'T')
		c.query(upsert, "C", 'T')
	}
	a.query("commit", "C", 'I')
	sqlError(b, "commit", "40001", 'E')
	b.query("rollback", "C", 'I')
	b.query("begin", "C", 'T')
	b.query("vec_upsert(501,1,1,[15])", "C", 'T')
	b.Close()
	a.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	a = sqlPipe(t, openTest(t, cfg))
	sqlRows(a, search, 'I', "500|2")
	sqlRows(a, "select * from items order by id", 'I', "1|8", "3|8")
}

func socketError(t testing.TB, err error) {
	t.Helper()
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
		t.Skipf("sandbox denied TCP: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
}
func TestSQLTablesLiveRaftCluster(t *testing.T) {
	peers := map[uint64]string{}
	var listeners []net.Listener
	for id := uint64(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		socketError(t, err)
		listeners = append(listeners, l)
		peers[id] = l.Addr().String()
	}
	nodes := make([]*clusterNode, 3)
	defer func() {
		for _, n := range nodes {
			if n != nil {
				n.srv.Close()
				n.raft.Stop()
			}
		}
	}()
	for i, l := range listeners {
		id := uint64(i + 1)
		l.Close()
		nodes[i] = startClusterNode(t, id, t.TempDir(), peers[id], peers, nil)
	}
	old := waitLeader(t, nodes)
	c := dialTCPClient(t, old.srv.PGAddr())
	c.startup()
	for _, sql := range []string{"begin", "create table things(id int primary key, label text)", "create index labels on things(label)", "insert into things values(1,'x')", "insert into things values(2,'y')", "vec_upsert(500,1,1,[10])", "vec_upsert(501,1,1,[11])"} {
		c.query(sql, "C", 'T')
	}
	c.query("commit", "C", 'I')
	c.Close()
	old.srv.Close()
	old.raft.Stop()
	nodes[old.id-1] = nil
	leader := waitLeader(t, nodes)
	check := func(n *clusterNode) {
		pg := dialTCPClient(t, n.srv.PGAddr())
		defer pg.Close()
		pg.startup()
		sqlRows(pg, "select * from things order by id", 'I', "1|x", "2|y")
		for i, label := range []string{"x", "y"} {
			query := fmt.Sprintf("select id from things where label='%s'", label)
			sqlRows(pg, "explain "+query, 'I', "IndexScan on things(labels)")
			sqlRows(pg, query, 'I', strconv.Itoa(i+1))
		}
		sqlRows(pg, "vec_search(1,5,[1])", 'I', "501|3", "500|2")
	}
	// Wait for the new leader's election entry and its apply callback.
	deadline := time.Now().Add(6 * time.Second)
	for {
		ls := leader.raft.LSNs()
		leader.srv.acidMu.Lock()
		ready := leader.srv.applied > 0 && ls.AppendLSN == ls.PublishedLSN
		leader.srv.acidMu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("new leader failed to publish: %+v", ls)
		}
		time.Sleep(20 * time.Millisecond)
	}
	check(leader)
	// Use a post-election write to verify that the restarted node catches up.
	pg := dialTCPClient(t, leader.srv.PGAddr())
	pg.startup()
	pg.query("set barrier='done'", "C", 'I')
	pg.Close()
	restarted := startClusterNode(t, old.id, old.dir, peers[old.id], peers, nil)
	nodes[old.id-1] = restarted
	deadline = time.Now().Add(6 * time.Second)
	for _, n := range nodes {
		for {
			if e, ok := n.srv.readKV(nil, "barrier"); ok && e.value == "done" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d failed to catch up", n.id)
			}
			time.Sleep(20 * time.Millisecond)
		}
		check(n)
	}
}

func TestSQLTablesAtomicBatchApply(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	s := openTest(t, cfg)
	c := sqlPipe(t, s)
	c.query("begin", "C", 'T')
	c.query("create table scratch (id int)", "C", 'T')
	sqlRows(c, "select relname from pg_class where relname='scratch'", 'T', "scratch")
	c.query("rollback", "C", 'I')
	sqlRows(c, "select relname from pg_class where relname='scratch'", 'I')
	before := s.AppendLSN()
	for _, sql := range []string{"begin", "create table notes (k text primary key, body text)", "create index by_body on notes(body)", "insert into notes values ('abc:1','hello')", "set __row__:notes:abc:1='client'", "vec_upsert(9,1,1,[12])"} {
		c.query(sql, "C", 'T')
	}
	if s.AppendLSN() != before {
		t.Fatal("uncommitted writes in WAL")
	}
	c.query("commit", "C", 'I')
	records, err := s.log.ReadAll()
	if err != nil || len(records) != 1 {
		t.Fatalf("expected one WAL record, got %d, %v", len(records), err)
	}
	k, b, err := wal.DecodeKVPayload(records[0].Payload)
	if err != nil || !strings.HasPrefix(k, batchPrefix) {
		t.Fatalf("expected batch, got %q %v", k, err)
	}
	replica := openTest(t, Config{DataDir: t.TempDir()})
	replica.applyRaftEntry(k, b, 1)
	replica.applyRaftEntry(k, b, 1)
	if replica.applyErr != nil || replica.commitSeq != 1 || replica.keyVer[vecPrefix+"9"] != 1 || !replica.secIdx[indexPrefix+"notes:by_body"]["hello"]["abc:1"] {
		t.Fatalf("batch publication failed: %v", replica.applyErr)
	}
	check := func(s *Server) {
		pg := sqlPipe(t, s)
		defer pg.Close()
		sqlRows(pg, "select k from notes where body='hello'", 'I', "abc:1")
		sqlRows(pg, "select v from kv where k='__row__:notes:abc:1'", 'I', "client")
		sqlRows(pg, "vec_search(1,1,[1])", 'I', "9|4")
	}
	check(replica)
	c.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	check(openTest(t, cfg))
	writes, err := decodeBatch(b)
	if err != nil {
		t.Fatal(err)
	}
	writes[vecPrefix+"9"] = txWrite{entry: entry{value: "invalid"}}
	bad := openTest(t, Config{DataDir: t.TempDir()})
	bad.applyRaftEntry(k, encodeBatch(writes), 1)
	if !errors.Is(bad.applyErr, errRecord) || bad.commitSeq != 0 || len(bad.tables)+len(bad.rows)+len(bad.indexes)+len(bad.vectors)+len(bad.history)+len(bad.kv) != 0 {
		t.Fatal("invalid batch was partially published")
	}
}
