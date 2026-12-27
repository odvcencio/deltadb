package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"
)

// Each sample is one complete request/response on a persistent loopback
// connection (two round trips for BEGIN + COMMIT). Exclude setup and sorting.
func measureTCP(b *testing.B, op func()) {
	samples := make([]int64, b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range samples {
		start := time.Now()
		op()
		samples[i] = time.Since(start).Nanoseconds()
	}
	b.StopTimer()
	slices.Sort(samples)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	b.ReportMetric(float64(samples[(b.N*50-1)/100]), "p50_ns")
	b.ReportMetric(float64(samples[(b.N*99-1)/100]), "p99_ns")
}

type benchConn struct {
	net.Conn
	reader *bufio.Reader
	b      *testing.B
}

func benchDial(b *testing.B, pg bool) *benchConn {
	s, err := Open(Config{DataDir: b.TempDir(), PGAddr: "127.0.0.1:0", RESPAddr: "127.0.0.1:0"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	})
	socketError(b, s.Start())
	addr := s.RESPAddr()
	if pg {
		addr = s.PGAddr()
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	socketError(b, err)
	b.Cleanup(func() { conn.Close() })
	c := &benchConn{conn, bufio.NewReader(conn), b}
	if pg {
		c.pg(packet(0, "\x00\x03\x00\x00user\x00demo\x00database\x00test\x00\x00"), 0)
	}
	return c
}
func (c *benchConn) pg(request []byte, want int) {
	if _, err := c.Write(request); err != nil {
		c.b.Fatal(err)
	}
	rows := 0
	for {
		kind, err := c.reader.ReadByte()
		if err != nil {
			c.b.Fatal(err)
		}
		body, err := frame(c.reader)
		if err != nil {
			c.b.Fatal(err)
		}
		switch kind {
		case 'D':
			rows++
		case 'E':
			c.b.Fatalf("PG error %q", body)
		case 'Z':
			if rows != want {
				c.b.Fatalf("got %d rows, want %d", rows, want)
			}
			return
		}
	}
}
func benchQuery(sql string) []byte   { return packet('Q', sql+"\x00") }
func (c *benchConn) exec(sql string) { c.pg(benchQuery(sql), 0) }
func benchRESP(b *testing.B, get bool) {
	c := benchDial(b, false)
	request := []byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")
	want := "+OK\r\n"
	var buf [16]byte
	op := func() {
		if _, err := c.Write(request); err != nil {
			b.Fatal(err)
		}
		reply := buf[:len(want)]
		if _, err := io.ReadFull(c.reader, reply); err != nil || string(reply) != want {
			b.Fatalf("RESP %q, %v", reply, err)
		}
	}
	op()
	if get {
		request = []byte("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
		want = "$1\r\nv\r\n"
	}
	measureTCP(b, op)
}
func BenchmarkDeltaDB_RESP_GET(b *testing.B)         { benchRESP(b, true) }
func BenchmarkDeltaDB_RESP_SET_Durable(b *testing.B) { benchRESP(b, false) }
func benchSelect(b *testing.B, join bool) {
	c := benchDial(b, true)
	c.exec("begin")
	c.exec("create table accounts(id int primary key, label text)")
	c.exec("create table sales(id int primary key, owner int)")
	c.exec("create index by_owner on sales(owner)")
	for i := range 32 {
		c.exec(fmt.Sprintf("insert into accounts values(%d,'acct%d')", i, i))
	}
	for i := range 256 {
		c.exec(fmt.Sprintf("insert into sales values(%d,%d)", i, i%32))
	}
	c.exec("commit")
	sql := "select id from sales where owner=7"
	if join {
		sql = "select a.label,s.id from accounts a join sales s on a.id=s.owner where s.owner=7"
	}
	req := benchQuery(sql)
	measureTCP(b, func() { c.pg(req, 8) })
}
func BenchmarkDeltaDB_PG_SelectIndexed(b *testing.B) { benchSelect(b, false) }
func BenchmarkDeltaDB_PG_SelectJoin(b *testing.B)    { benchSelect(b, true) }
func BenchmarkDeltaDB_PG_TxBeginCommit(b *testing.B) {
	c := benchDial(b, true)
	begin, commit := benchQuery("begin"), benchQuery("commit")
	measureTCP(b, func() { c.pg(begin, 0); c.pg(commit, 0) })
}
func BenchmarkDeltaDB_PG_VecSearch(b *testing.B) {
	c := benchDial(b, true)
	c.exec("begin")
	for i := range 256 {
		c.exec(fmt.Sprintf("vec_upsert(%d,1,1,[%d,%d])", i, i%16, i/16))
	}
	c.exec("commit")
	req := benchQuery("vec_search(1,10,[1,2])")
	measureTCP(b, func() { c.pg(req, 10) })
}

func BenchmarkDeltaDB_RESP_SET_Durable_Parallel(b *testing.B)    { benchDurableParallel(b, false) }
func BenchmarkDeltaDB_PG_TxInsert_Durable_Parallel(b *testing.B) { benchDurableParallel(b, true) }

// Worker errors go back to the benchmark goroutine. Each PG operation
// uses three simple queries, each with its own ReadyForQuery response.
func (c *benchConn) parallelQuery(req []byte) error {
	if _, err := c.Write(req); err != nil {
		return err
	}
	for {
		kind, err := c.reader.ReadByte()
		if err != nil {
			return err
		}
		body, err := frame(c.reader)
		if err != nil {
			return err
		}
		switch kind {
		case 'E':
			return fmt.Errorf("PG error %q", body)
		case 'Z':
			return nil
		}
	}
}

func benchDurableParallel(b *testing.B, pg bool) {
	const workers = 16
	s, err := Open(Config{DataDir: b.TempDir(), PGAddr: "127.0.0.1:0", RESPAddr: "127.0.0.1:0"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	})
	socketError(b, s.Start())
	addr := s.RESPAddr()
	if pg {
		addr = s.PGAddr()
	}
	var ops [workers]func() error
	queries := [][]byte{benchQuery("BEGIN"), benchQuery("INSERT INTO bench_tx (v) VALUES ('x')"), benchQuery("COMMIT")}
	for i := range workers {
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		socketError(b, err)
		b.Cleanup(func() { conn.Close() })
		c := &benchConn{conn, bufio.NewReader(conn), b}
		if pg {
			c.pg(packet(0, "\x00\x03\x00\x00user\x00demo\x00database\x00test\x00\x00"), 0)
			if i == 0 {
				c.exec("CREATE TABLE bench_tx (id INT PRIMARY KEY, v TEXT)")
			}
			ops[i] = func() error {
				for _, q := range queries {
					if err := c.parallelQuery(q); err != nil {
						return err
					}
				}
				return nil
			}
		} else {
			req := []byte("*3\r\n" + bulk("SET") + bulk(fmt.Sprintf("k%d", i)) + bulk("v"))
			ops[i] = func() error {
				if _, err := c.Write(req); err != nil {
					return err
				}
				line, err := c.reader.ReadSlice('\n')
				if err != nil {
					return err
				}
				if string(line) != "+OK\r\n" {
					return fmt.Errorf("SET reply %q", line)
				}
				return nil
			}
		}
	}
	samples := make([]int64, b.N)
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	start := make(chan struct{})
	for i, op := range ops {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := i * b.N / workers; j < (i+1)*b.N/workers; j++ {
				t := time.Now()
				if err := op(); err != nil {
					errs <- err
					return
				}
				samples[j] = time.Since(t).Nanoseconds()
			}
		}()
	}
	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	wg.Wait()
	b.StopTimer()
	close(errs)
	for err := range errs {
		b.Fatal(err)
	}
	slices.Sort(samples)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	b.ReportMetric(float64(samples[(b.N*50-1)/100]), "p50_ns")
	b.ReportMetric(float64(samples[(b.N*99-1)/100]), "p99_ns")
}
