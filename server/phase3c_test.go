package server

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func checkpointStatus(t *testing.T, pg, rc *client) map[string]int64 {
	t.Helper()
	rc.write([]byte("INFO persistence\r\n"))
	info := rc.readBulk()
	pg.write(benchQuery("SHOW deltadb.status"))
	pg.pgRead("T", 'I')
	fields := strings.Fields("append_lsn durable_lsn replicated_lsn published_lsn applied_lsn wal_bytes fsync_count group_commit_batches snapshot_lsn base_lsn tables indexes vectors")
	st := map[string]int64{}
	for range fields {
		row := decodePGDataCols(pg.pgRead("D", 'I'))
		if len(row) != 2 || !strings.Contains(info, "\r\n"+row[0]+":"+row[1]+"\r\n") {
			t.Fatalf("SHOW %v, INFO %q", row, info)
		}
		n, err := strconv.ParseInt(row[1], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		st[row[0]] = n
	}
	pg.pgRead("CZ", 'I')
	for _, k := range fields {
		if _, ok := st[k]; !ok {
			t.Fatal(k)
		}
	}
	return st
}

func TestOnlineWALCompactionAndRestartRecovery(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	s := openTest(t, cfg)
	pg := sqlPipe(t, s)
	rc := newClient(t, pipe(t, s.HandleRESPConn))
	rc.hello()
	for _, q := range []string{"create table items(id int primary key,v text)", "create index labels on items(v)", "insert into items(v) values('first')", "insert into items(v) values('second')", "vec_upsert(1,1,1,[10])"} {
		pg.query(q, "C", 'I')
	}
	set := func(i int) {
		args := []string{"SET", fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)}
		if i == 0 {
			args = append(args, "EX", "3600")
		}
		rc.resp("+OK\r\n", args...)
	}
	for i := range 500 {
		set(i)
	}
	ttl, _ := s.readKV(nil, "k0")
	before := checkpointStatus(t, pg, rc)
	pg.query("CHECKPOINT", "C", 'I')
	after := checkpointStatus(t, pg, rc)
	t.Logf("WAL bytes %d -> %d at LSN %d", before["wal_bytes"], after["wal_bytes"], after["snapshot_lsn"])
	if before["wal_bytes"] == 0 || after["wal_bytes"] != 0 || after["snapshot_lsn"] != 505 || after["base_lsn"] != 505 {
		t.Fatal(after)
	}
	for i := 500; i < 550; i++ {
		set(i)
	}
	pg.query("insert into items(v) values('third')", "C", 'I')
	pg.query("vec_upsert(2,1,1,[11])", "C", 'I')
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, cfg)
	pg = sqlPipe(t, s)
	rc = newClient(t, pipe(t, s.HandleRESPConn))
	rc.hello()
	for i := range 550 {
		rc.resp(bulk(fmt.Sprintf("v%d", i)), "GET", fmt.Sprintf("k%d", i))
	}
	if e, ok := s.readKV(nil, "k0"); !ok || e != ttl || e.expires == 0 {
		t.Fatal(e)
	}
	sqlRows(pg, "select id,v from items order by id", 'I', "1|first", "2|second", "3|third")
	sqlRows(pg, "explain select id from items where v='first'", 'I', "IndexScan on items(labels)")
	sqlRows(pg, "select id from items where v='first'", 'I', "1")
	sqlRows(pg, "vec_search(1,10,[1])", 'I', "2|3", "1|2")
	rc.resp("+OK\r\n", "SAVE")
	if st := checkpointStatus(t, pg, rc); st["base_lsn"] != 557 || st["tables"] != 1 || st["indexes"] != 1 || st["vectors"] != 2 {
		t.Fatal(st)
	}
	rc.resp("+OK\r\n", "SET", "late", "ok")
	rc.resp("+Background saving started\r\n", "BGSAVE")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, cfg)
	if st := s.log.Stats(); st.BaseLSN != 558 || st.WALBytes != 0 {
		t.Fatal(st)
	}
	if e, ok := s.readKV(nil, "late"); !ok || e.value != "ok" {
		t.Fatal(e)
	}
}

func TestGroupCommitParallelServerWrites(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	s := openTest(t, cfg)
	const clients, rounds = 16, 10
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range clients {
		c := newClient(t, pipe(t, s.HandleRESPConn))
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := range rounds {
				if _, err := fmt.Fprintf(c, "SET k%d v%d\r\n", i*rounds+j, j); err != nil {
					t.Error(err)
					return
				}
				if line, err := c.r.ReadString('\n'); err != nil || line != "+OK\r\n" {
					t.Errorf("%q %v", line, err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	st := s.log.Stats()
	t.Logf("%+v", st)
	if st.FsyncCount >= clients*rounds || st.DurableLSN != clients*rounds {
		t.Fatal(st)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, cfg)
	c := newClient(t, pipe(t, s.HandleRESPConn))
	for i := range clients * rounds {
		c.resp(bulk(fmt.Sprintf("v%d", i%rounds)), "GET", fmt.Sprintf("k%d", i))
	}
}

func TestParallelGeneratedPrimaryKeys(t *testing.T) {
	s := openTest(t, Config{DataDir: t.TempDir()})
	pg := sqlPipe(t, s)
	pg.query("create table bench_tx(id int primary key,v text)", "C", 'I')
	var clients [16]*client
	for i := range clients {
		c := sqlPipe(t, s)
		c.query("begin", "C", 'T')
		c.query("insert into bench_tx(v) values('x')", "C", 'T')
		clients[i] = c
	}
	for _, c := range clients {
		c.write(benchQuery("commit"))
	}
	for _, c := range clients {
		c.pgRead("CZ", 'I')
	}
	var ids []string
	for i := 1; i <= 16; i++ {
		ids = append(ids, strconv.Itoa(i))
	}
	sqlRows(pg, "select id from bench_tx order by id", 'I', ids...)
}

func TestConcurrentIncrementAndCheckpoint(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	s := openTest(t, cfg)
	var clients [16]*client
	for i := range clients {
		clients[i] = newClient(t, pipe(t, s.HandleRESPConn))
	}
	for _, c := range clients {
		c.write([]byte("INCR shared\r\n"))
	}
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for _, c := range clients {
		line, err := c.r.ReadString('\n')
		var n int
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Sscanf(line, ":%d", &n); err != nil || n < 1 || n > len(clients) || seen[n] {
			t.Fatalf("unexpected INCR response %q", line)
		}
		seen[n] = true
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, cfg)
	newClient(t, pipe(t, s.HandleRESPConn)).resp(bulk("16"), "GET", "shared")
}
