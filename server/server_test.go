package server

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/odvcencio/deltadb/wal"
)

func openTest(t *testing.T, cfg Config) *Server {
	t.Helper()
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}
func pipe(t *testing.T, handle func(net.Conn)) net.Conn {
	a, b := net.Pipe()
	go handle(b)
	a.SetDeadline(time.Now().Add(10 * time.Second))
	t.Cleanup(func() { a.Close() })
	return a
}

type client struct {
	t *testing.T
	net.Conn
	r *bufio.Reader
}

func newClient(t *testing.T, c net.Conn) *client {
	c.SetDeadline(time.Now().Add(10 * time.Second))
	return &client{t, c, bufio.NewReader(c)}
}
func (c *client) write(b []byte) {
	c.t.Helper()
	if _, err := c.Write(b); err != nil {
		c.t.Fatal(err)
	}
}
func (c *client) expect(want string) {
	c.t.Helper()
	b := make([]byte, len(want))
	if _, err := io.ReadFull(c.r, b); err != nil {
		c.t.Fatalf("reading %q: %q, %v", want, b, err)
	}
	if string(b) != want {
		c.t.Fatalf("got %q, want %q", b, want)
	}
}
func (c *client) resp(want string, args ...string) {
	c.t.Helper()
	var b bytes.Buffer
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	c.write(b.Bytes())
	c.expect(want)
}
func packet(kind byte, body string) []byte {
	var b []byte
	if kind != 0 {
		b = append(b, kind)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(body)+4))
	return append(b, body...)
}
func (c *client) pgRead(types string, status byte) string {
	c.t.Helper()
	var data strings.Builder
	for _, kind := range []byte(types) {
		got, err := c.r.ReadByte()
		if err != nil {
			c.t.Fatal(err)
		}
		b, err := frame(c.r)
		if err != nil {
			c.t.Fatal(err)
		}
		if got != kind {
			c.t.Fatalf("got %c %q, want %c in %s", got, b, kind, types)
		}
		switch kind {
		case 'R':
			if string(b) != "\x00\x00\x00\x00" {
				c.t.Fatal("authentication failed")
			}
		case 'K':
			if len(b) != 8 {
				c.t.Fatal("invalid key")
			}
		case 'Z':
			if string(b) != string(status) {
				c.t.Fatalf("status %q, want %c", b, status)
			}
		case 'D', 'E', 'S':
			data.Write(b)
		}
	}
	return data.String()
}
func (c *client) startup() {
	c.write(packet(0, string(binary.BigEndian.AppendUint32(nil, 80877103))))
	c.expect("N")
	c.write(packet(0, "\x00\x03\x00\x00user\x00demo\x00database\x00test\x00\x00"))
	if !strings.Contains(c.pgRead("RSSSKZ", 'I'), "17.0-deltadb") {
		c.t.Fatal("missing server version")
	}
}
func (c *client) query(sql, types string, status byte) string {
	c.t.Helper()
	c.write(packet('Q', sql+"\x00"))
	return c.pgRead(types+"Z", status)
}
func (c *client) extended(sql string) {
	var b []byte
	for _, p := range [][]byte{
		packet('P', "s\x00"+sql+"\x00\x00\x00"),
		packet('D', "Ss\x00"),
		packet('B', "p\x00s\x00\x00\x00\x00\x00\x00\x00"),
		packet('D', "Pp\x00"), packet('E', "p\x00\x00\x00\x00\x00"),
		packet('C', "Pp\x00"), packet('C', "Ss\x00"), packet('S', ""),
	} {
		b = append(b, p...)
	}
	c.write(b)
	if !strings.Contains(c.pgRead("1tT2TDC33Z", 'I'), "DeltaDB") {
		c.t.Fatal("extended version")
	}
}
func (c *client) hello() {
	c.write([]byte("HELLO 3\r\n"))
	c.expect("%3\r\n$6\r\nserver\r\n$7\r\ndeltadb\r\n$5\r\nproto\r\n:3\r\n$7\r\nbackend\r\n")
	if c.readBulk() == "" {
		c.t.Fatal("empty backend")
	}
}
func (c *client) readBulk() string {
	line, err := c.r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "$") {
		c.t.Fatalf("bulk header %q %v", line, err)
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || n < 0 || n > maxFrame {
		c.t.Fatal("bad length")
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(c.r, b); err != nil {
		c.t.Fatal(err)
	}
	c.expect("\r\n")
	return string(b)
}

func TestPGWireAndRESP3OverPipe(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	w, err := wal.Open(cfg.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []struct {
		kind uint8
		k    string
	}{{wal.KindPut, "old"}, {wal.KindPut, "gone"}, {wal.KindDelete, "gone"}} {
		if _, err = w.AppendDurable(wal.Record{Kind: v.kind, Payload: wal.EncodeKVPayload(v.k, []byte("ok"))}); err != nil {
			t.Fatal(err)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	s := openTest(t, cfg)
	pg := newClient(t, pipe(t, s.HandlePGConn))
	pg.startup()
	if !strings.Contains(pg.query("SELECT version()", "TDC", 'I'), version) {
		t.Fatal("version")
	}
	if !strings.Contains(pg.query("SELECT * FROM pg_catalog.pg_class", "T"+strings.Repeat("D", 11)+"C", 'I'), "orders") {
		t.Fatal("catalog")
	}
	types := "TDDDDC"
	a := pg.query("cache 30s | scan orders | where amount > 100 | group by region | top 10", types, 'I')
	b := pg.query("SELECT region_id, SUM(amount) FROM orders WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 10", types, 'I')
	if a == "" || a != b {
		t.Fatalf("pipeline %q != SQL %q", a, b)
	}
	if !strings.Contains(pg.query("SELECT id FROM orders; DROP TABLE orders", "E", 'I'), "42501") {
		t.Fatal("guardrail")
	}
	pg.query("BEGIN", "C", 'T')
	pg.query("PRAGMA synchronous = OFF", "E", 'E')
	pg.query("ROLLBACK", "C", 'I')
	pg.extended("SELECT version()")
	// Describe a bound write, flush, then execute. Only Execute may append.
	before := s.AppendLSN()
	pg.write(bytes.Join([][]byte{
		packet('P', "\x00SET bound = $1\x00\x00\x00"),
		packet('B', "\x00\x00\x00\x00\x00\x01\x00\x00\x00\x03a'b\x00\x00"),
		packet('D', "P\x00"), packet('H', "")}, nil))
	pg.pgRead("12n", 'I')
	if s.AppendLSN() != before {
		t.Fatal("Describe wrote to WAL")
	}
	pg.write(append(packet('E', "\x00\x00\x00\x00\x00"), packet('S', "")...))
	pg.pgRead("CZ", 'I')
	pg.query("SET foo = 'bar'", "C", 'I')
	pg.query("INSERT INTO kv (k, v) VALUES ('x','one')", "C", 'I')
	rc := newClient(t, pipe(t, s.HandleRESPConn))
	rc.write([]byte("PING\r\nGET gone\r\n"))
	rc.expect("+PONG\r\n$-1\r\n")
	rc.hello()
	rc.resp("$3\r\nbar\r\n", "GET", "foo")
	rc.resp("+OK\r\n", "SET", "n", "40")
	rc.resp(":41\r\n", "INCR", "n")
	rc.resp("*3\r\n$3\r\none\r\n$2\r\n41\r\n_\r\n", "MGET", "x", "n", "missing")
	if !strings.Contains(pg.query("SELECT v FROM kv WHERE k = 'n'", "TDC", 'I'), "41") {
		t.Fatal("RESP to PG")
	}
	rc.resp("+OK\r\n", "SET", "remove", "v")
	rc.resp(":1\r\n", "DEL", "remove", "remove")
	rc.resp("+OK\r\n", "SET", "raw", "a\x00\r\nb", "EX", "60")
	rc.resp("+OK\r\n", "SET", "short", "v", "PX", "20")
	rc.resp("+OK\r\n", "SET", "temp", "v")
	rc.resp(":1\r\n", "EXPIRE", "temp", "1")
	rc.write([]byte("INFO\r\n"))
	info := rc.readBulk()
	for _, field := range []string{"deltadb", "backend_mode:", "append_lsn:", "durable_lsn:", "cache_hits:", "cache_misses:", "cache_invalidations:"} {
		if !strings.Contains(info, field) {
			t.Fatalf("missing %s in %s", field, info)
		}
	}
	lsn := s.DurableLSN()
	if lsn == 0 || lsn != s.AppendLSN() {
		t.Fatal("writes not synced")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, cfg)
	if s.DurableLSN() != lsn {
		t.Fatal("restart LSN")
	}
	rc = newClient(t, pipe(t, s.HandleRESPConn))
	rc.hello()
	rc.resp("$3\r\na'b\r\n", "GET", "bound")
	rc.resp("*5\r\n$2\r\nok\r\n$3\r\nbar\r\n$3\r\none\r\n$2\r\n41\r\n$5\r\na\x00\r\nb\r\n", "MGET", "old", "foo", "x", "n", "raw")
	time.Sleep(1050 * time.Millisecond)
	rc.resp("*4\r\n_\r\n_\r\n_\r\n_\r\n", "MGET", "gone", "remove", "temp", "short")
	concurrentClients(t, func() (*client, *client) {
		return newClient(t, pipe(t, s.HandlePGConn)), newClient(t, pipe(t, s.HandleRESPConn))
	})
	verifyConcurrent(t, rc)
	rc.resp("+OK\r\n", "QUIT")
	if _, err = rc.r.ReadByte(); err != io.EOF {
		t.Fatalf("QUIT: %v", err)
	}
}

func concurrentClients(t *testing.T, pair func() (*client, *client)) {
	// Connect on the parent so permission failures skip the entire TCP test.
	var clients [4][2]*client
	for i := range clients {
		clients[i][0], clients[i][1] = pair()
	}
	t.Run("concurrent", func(t *testing.T) {
		for i, pair := range clients {
			t.Run(fmt.Sprintf("pg%d", i), func(t *testing.T) {
				t.Parallel()
				pg := pair[0]
				pg.t = t
				pg.startup()
				pg.extended("SELECT version()")
				pg.query(fmt.Sprintf("SET tcp%d = 'v'", i), "C", 'I')
				pg.write(packet('X', ""))
			})
			t.Run(fmt.Sprintf("resp%d", i), func(t *testing.T) {
				t.Parallel()
				rc := pair[1]
				rc.t = t
				rc.hello()
				for j := 0; j < 5; j++ {
					rc.write([]byte("INCR counter\r\n"))
					line, err := rc.r.ReadString('\n')
					if err != nil || !strings.HasPrefix(line, ":") {
						t.Fatalf("increment %q %v", line, err)
					}
				}
			})
		}
	})
}
func verifyConcurrent(t *testing.T, rc *client) {
	t.Helper()
	rc.resp("$2\r\n20\r\n", "GET", "counter")
	rc.resp("*4\r\n"+strings.Repeat("$1\r\nv\r\n", 4), "MGET", "tcp0", "tcp1", "tcp2", "tcp3")
}

func TestPGWireAndRESP3LiveTCP(t *testing.T) {
	s := openTest(t, Config{DataDir: t.TempDir(), PGAddr: "127.0.0.1:0", RESPAddr: "127.0.0.1:0"})
	check := func(err error) {
		if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
			t.Skip(err)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s.Start())
	dial := func(addr string) *client {
		c, err := net.DialTimeout("tcp", addr, 3*time.Second)
		check(err)
		t.Cleanup(func() { c.Close() })
		return newClient(t, c)
	}
	idle := dial(s.PGAddr())
	concurrentClients(t, func() (*client, *client) { return dial(s.PGAddr()), dial(s.RESPAddr()) })
	rc := dial(s.RESPAddr())
	verifyConcurrent(t, rc)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*client{idle, rc} {
		if _, err := c.r.ReadByte(); err != io.EOF {
			t.Fatalf("shutdown: %v", err)
		}
	}
}
