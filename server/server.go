// Package server exposes DeltaDB over PostgreSQL v3 and RESP.
package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"m31labs.dev/deltadb/internal/engine"
	"m31labs.dev/deltadb/raft"
	"m31labs.dev/deltadb/wal"
)

type Config struct {
	DataDir, PGAddr, RESPAddr string
	Raft                      *raft.Node
	LeaderHints               map[uint64]string
}

// All instances share the engine's assembly scratch space.
var engineMu sync.Mutex

type Server struct {
	mu                 *sync.Mutex
	cfg                Config
	log                *wal.DiskWAL
	kv                 map[string]entry
	backend            string
	commitMu, acidMu   sync.Mutex
	commitSeq, applied uint64
	keyVer             map[string]uint64
	history            map[string][]kvVersion
	tableState
	vectors       map[uint32]vecEntry
	raft          *raft.Node
	applyErr      error
	applyCond     *sync.Cond
	pendingKeys   map[string]uint64
	pendingWrites int

	life     sync.Mutex
	ctx      context.Context
	cancel   context.CancelFunc
	started  bool
	pg, resp net.Listener
	wg       sync.WaitGroup
	once     sync.Once
	closeErr error
}

type entry struct {
	value   string
	expires int64
}

const (
	// PageID carries the absolute Unix millisecond deadline only for flagged KV sets.
	hasTTL   = 1 << 15
	kvTable  = 15
	maxFrame = 16 << 20
)

func Open(cfg Config) (*Server, error) {
	s := &Server{cfg: cfg, raft: cfg.Raft, mu: &engineMu, kv: make(map[string]entry),
		keyVer: make(map[string]uint64), history: make(map[string][]kvVersion), vectors: make(map[uint32]vecEntry)}
	s.applyCond = sync.NewCond(&s.acidMu)
	s.pendingKeys = make(map[string]uint64)
	s.initTables()
	if s.raft == nil {
		w, err := wal.Open(cfg.DataDir)
		if err != nil {
			return nil, err
		}
		s.log = w
		if err = s.replay(); err != nil {
			w.Close()
			return nil, err
		}
	} else {
		s.raft.SetOnApply(s.applyRaftEntry)
		s.acidMu.Lock()
		err := s.applyErr
		s.acidMu.Unlock()
		if err != nil {
			s.raft.SetOnApply(nil)
			return nil, err
		}
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.backend = engine.BackendMode()
	engine.CacheReset()
	engine.WireWalReset()
	engine.MvccReset()
	engine.QirReset()
	engine.QirSeedDemo()
	now := time.Now().UnixMilli()
	for k := range s.kv {
		if e, ok := s.lookup(k, now); ok {
			s.mirror(k, e, now)
		}
	}
	return s, nil
}

func (s *Server) BackendMode() string { return s.backend }

func (s *Server) DurableLSN() uint64 {
	if s.raft != nil {
		return s.raft.LSNs().DurableLSN
	}
	return s.log.DurableLSN()
}

func (s *Server) AppendLSN() uint64 {
	if s.raft != nil {
		return s.raft.LSNs().AppendLSN
	}
	return s.log.AppendLSN()
}

func (s *Server) PGAddr() string {
	s.life.Lock()
	defer s.life.Unlock()
	if s.pg == nil {
		return ""
	}
	return s.pg.Addr().String()
}

func (s *Server) RESPAddr() string {
	s.life.Lock()
	defer s.life.Unlock()
	if s.resp == nil {
		return ""
	}
	return s.resp.Addr().String()
}

func (s *Server) Start() error {
	s.life.Lock()
	defer s.life.Unlock()
	if s.ctx.Err() != nil {
		return net.ErrClosed
	}
	if s.started {
		return errors.New("server already started")
	}
	var err error
	if s.cfg.PGAddr != "" {
		s.pg, err = net.Listen("tcp", s.cfg.PGAddr)
		if err != nil {
			return err
		}
	}
	if s.cfg.RESPAddr != "" {
		s.resp, err = net.Listen("tcp", s.cfg.RESPAddr)
		if err != nil {
			if s.pg != nil {
				s.pg.Close()
				s.pg = nil
			}
			return err
		}
	}
	s.started = true
	s.listen(s.pg, s.HandlePGConn)
	s.listen(s.resp, s.HandleRESPConn)
	return nil
}

func (s *Server) listen(l net.Listener, handle func(net.Conn)) {
	if l == nil {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := l.Accept()
			if err != nil {
				if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			s.wg.Add(1)
			go func() { defer s.wg.Done(); handle(c) }()
		}
	}()
}

// Register pipe and TCP sessions before Close can begin waiting.
func (s *Server) session(c net.Conn, run func(*bufio.Reader, *bufio.Writer)) {
	defer c.Close()
	s.life.Lock()
	if s.ctx.Err() != nil {
		s.life.Unlock()
		return
	}
	s.wg.Add(1)
	s.life.Unlock()
	defer s.wg.Done()
	stop := context.AfterFunc(s.ctx, func() { c.Close() })
	defer stop()
	run(bufio.NewReader(c), bufio.NewWriter(c))
}

func (s *Server) Close() error {
	s.once.Do(func() {
		s.life.Lock()
		s.cancel()
		for _, l := range []net.Listener{s.pg, s.resp} {
			if l != nil {
				s.closeErr = errors.Join(s.closeErr, l.Close())
			}
		}
		s.life.Unlock()
		s.wg.Wait()
		if s.raft != nil {
			s.raft.SetOnApply(nil)
		} else {
			s.closeErr = errors.Join(s.closeErr, s.log.Close())
		}
	})
	return s.closeErr
}

func hash(v string) uint64 { h := fnv.New64a(); h.Write([]byte(v)); return h.Sum64() }

// The map holds the original bytes even on cache collisions. Callers hold s.mu.
func (s *Server) mirror(k string, e entry, now int64) {
	engine.CachePut(kvTable, hash(k), hash(e.value), s.DurableLSN(), uint64(now), uint64(max(0, e.expires-now)))
}

func (s *Server) lookup(k string, now int64) (entry, bool) {
	e, ok := s.kv[k]
	if ok && e.expires != 0 && e.expires <= now {
		delete(s.kv, k)
		return entry{}, false
	}
	return e, ok
}

func (s *Server) get(k string, now int64) (entry, bool) {
	engine.CacheGetValid(kvTable, hash(k), 0, uint64(now))
	e, ok := s.lookup(k, now)
	if ok && !engine.CacheLastHit() {
		s.mirror(k, e, now)
	}
	return e, ok
}

var badFrame = errors.New("invalid frame")

func readRESP(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		return nil, err
	}
	if line[0] != '*' {
		return strings.Fields(string(line)), nil
	}
	size := func(b []byte, prefix byte) int {
		if len(b) < 4 || b[0] != prefix || b[len(b)-2] != '\r' {
			return -1
		}
		n, err := strconv.Atoi(string(b[1 : len(b)-2]))
		if err != nil {
			return -1
		}
		return n
	}
	n := size(line, '*')
	if n < 1 || n > 65535 {
		return nil, badFrame
	}
	args := make([]string, n)
	left := maxFrame
	for i := range args {
		line, err = r.ReadSlice('\n')
		if err != nil {
			return nil, err
		}
		l := size(line, '$')
		if l < 0 || l > left {
			return nil, badFrame
		}
		left -= l
		b := make([]byte, l+2)
		if _, err = io.ReadFull(r, b); err != nil {
			return nil, err
		}
		if b[l] != '\r' || b[l+1] != '\n' {
			return nil, badFrame
		}
		args[i] = string(b[:l])
	}
	return args, nil
}

func bulk(v string) string { return "$" + strconv.Itoa(len(v)) + "\r\n" + v + "\r\n" }

func integer(v int64) string { return ":" + strconv.FormatInt(v, 10) + "\r\n" }

func (s *Server) HandleRESPConn(c net.Conn) {
	s.session(c, func(r *bufio.Reader, w *bufio.Writer) {
		proto := 2
		for {
			a, err := readRESP(r)
			if err != nil {
				if errors.Is(err, badFrame) {
					w.WriteString("-ERR protocol error\r\n")
					w.Flush()
				}
				return
			}
			if len(a) == 0 {
				continue
			}
			reply, quit := s.command(a, &proto)
			w.WriteString(reply)
			if w.Flush() != nil || quit {
				return
			}
		}
	})
}

func (s *Server) command(a []string, proto *int) (string, bool) {
	const invalid = "-ERR invalid command or arguments\r\n"
	if len(a[0]) > 16 {
		return invalid, false
	}
	cmd := strings.ToUpper(a[0])
	if (cmd == "SAVE" || cmd == "BGSAVE") && len(a) == 1 {
		if s.raft != nil {
			return "-ERR checkpoint managed by Raft\r\n", false
		}
		if cmd == "SAVE" {
			if err := s.Checkpoint(); err != nil {
				return "-ERR checkpoint failed\r\n", false
			}
			return "+OK\r\n", false
		}
		s.life.Lock()
		defer s.life.Unlock()
		if s.ctx.Err() != nil {
			return "-ERR closing\r\n", false
		}
		s.wg.Add(1)
		go func() { defer s.wg.Done(); _ = s.Checkpoint() }()
		return "+Background saving started\r\n", false
	}
	s.mu.Lock()
	op := engine.RespParseCmd([]byte(cmd))
	s.mu.Unlock()
	// Keep SQL storage keys separate from identically named client keys.
	if op == 4 || cmd == "MGET" {
		for i := 1; i < len(a); i++ {
			a[i] = clientKey(a[i])
		}
	} else if len(a) > 1 && (op == 2 || op == 3 || op == 5 || cmd == "INCR") {
		a[1] = clientKey(a[1])
	}
	write := op == 3 || op == 4 || op == 5 || cmd == "INCR"
	if write {
		s.commitMu.Lock()
		defer s.commitMu.Unlock()
		if s.raft != nil && !s.raft.IsLeader() {
			return s.respError(raft.ErrNotLeader), false
		}
	}
	s.lockState()
	defer s.unlockState()

	if write && op != 3 {
		keys := a[1:]
		if op != 4 && len(keys) > 1 {
			keys = keys[:1]
		}
		for _, k := range keys {
			for s.pendingKeys[k] != 0 && s.applyErr == nil {
				s.waitApply()
			}
		}
		if s.applyErr != nil {
			return s.respError(s.applyErr), false
		}
	}
	const ok = "+OK\r\n"
	const number = "-ERR value is not an integer or out of range\r\n"
	now := time.Now().UnixMilli()
	fetch := func(k string) string {
		if e, found := s.get(k, now); found {
			return bulk(e.value)
		}
		if *proto == 3 {
			return "_\r\n"
		}
		return "$-1\r\n"
	}
	switch {
	case op == 1 && len(a) == 1:
		return "+PONG\r\n", false
	case op == 1 && len(a) == 2:
		return bulk(a[1]), false
	case op == 2 && len(a) == 2:
		return fetch(a[1]), false
	case op == 3 && (len(a) == 3 || len(a) == 5):
		e := entry{value: a[2]}
		if len(a) == 5 {
			scale := int64(1)
			switch strings.ToUpper(a[3]) {
			case "EX":
				scale = 1000
			case "PX":
			default:
				return invalid, false
			}
			n, err := strconv.ParseInt(a[4], 10, 64)
			if err != nil || n <= 0 || n > (math.MaxInt64-now)/scale {
				return invalid, false
			}
			e.expires = now + n*scale
		}
		if err := s.store(a[1], e, false); err != nil {
			return s.respError(err), false
		}
		return ok, false
	case op == 4 && len(a) > 1:
		writes := make(map[string]txWrite)
		for _, k := range a[1:] {
			if _, found := s.lookup(k, now); found {
				writes[k] = txWrite{deleted: true}
			}
		}
		if err := s.saveWrites(writes, false); err != nil {
			return s.respError(err), false
		}
		return integer(int64(len(writes))), false
	case op == 5 && len(a) == 3:
		n, err := strconv.ParseInt(a[2], 10, 64)
		if err != nil || n > (math.MaxInt64-now)/1000 {
			return number, false
		}
		e, found := s.lookup(a[1], now)
		if !found {
			return integer(0), false
		}
		if n <= 0 {
			e = entry{}
		} else {
			e.expires = now + n*1000
		}
		if err := s.store(a[1], e, n <= 0); err != nil {
			return s.respError(err), false
		}
		return integer(1), false
	case cmd == "INCR" && len(a) == 2:
		e, found := s.lookup(a[1], now)
		var n int64
		if found {
			v, err := strconv.ParseInt(e.value, 10, 64)
			if err != nil || v == math.MaxInt64 {
				return number, false
			}
			n = v
		}
		e.value = strconv.FormatInt(n+1, 10)
		if err := s.store(a[1], e, false); err != nil {
			return s.respError(err), false
		}
		return integer(n + 1), false
	case cmd == "MGET" && len(a) > 1:
		var b strings.Builder
		fmt.Fprintf(&b, "*%d\r\n", len(a)-1)
		for _, k := range a[1:] {
			v := fetch(k)
			if len(v)+b.Len() > maxFrame {
				return "-ERR response too large\r\n", false
			}
			b.WriteString(v)
		}
		return b.String(), false
	case cmd == "HELLO" && len(a) <= 2:
		if len(a) == 2 {
			switch a[1] {
			case "2":
				*proto = 2
			case "3":
				*proto = 3
			default:
				return "-NOPROTO unsupported protocol version\r\n", false
			}
		}
		head := "*6\r\n"
		if *proto == 3 {
			head = "%3\r\n"
		}
		return head + bulk("server") + bulk("deltadb") + bulk("proto") + integer(int64(*proto)) + bulk("backend") + bulk(s.backend), false
	case cmd == "INFO" && len(a) <= 2:
		var info strings.Builder
		fmt.Fprintf(&info, "# deltadb\r\nbackend_mode:%s\r\ncache_hits:%d\r\ncache_misses:%d\r\ncache_invalidations:%d\r\n", s.backend, engine.CacheHits(), engine.CacheMisses(), engine.CacheInvalidations())
		for _, row := range s.statusRows() {
			fmt.Fprintf(&info, "%s:%s\r\n", row[0], row[1])
		}
		return bulk(info.String()), false
	case cmd == "QUIT" && len(a) == 1:
		return ok, true
	}
	return invalid, false
}

// PostgreSQL v3. Results use text format.
const version = "DeltaDB 0.2.0 (Kuda v0.6.0, PostgreSQL 17 wire compat)"

var be = binary.BigEndian

func frame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := be.Uint32(header[:])
	if n < 4 || n > maxFrame {
		return nil, badFrame
	}
	b := make([]byte, n-4)
	_, err := io.ReadFull(r, b)
	return b, err
}

func send(w *bufio.Writer, t byte, b []byte) {
	w.WriteByte(t)
	w.Write(be.AppendUint32(nil, uint32(len(b)+4)))
	w.Write(b)
}

func cstr(v string) []byte { return append([]byte(v), 0) }

type result struct {
	oids            []uint32
	cols            []string
	rows            [][]string
	tag             string
	code, msg, hint string
}

func failure(code, msg string) result { return result{code: code, msg: msg} }

func (r result) describe(w *bufio.Writer) {
	if len(r.cols) == 0 {
		send(w, 'n', nil)
		return
	}
	b := be.AppendUint16(nil, uint16(len(r.cols)))
	for i, name := range r.cols {
		b = append(b, cstr(name)...)
		b = be.AppendUint32(b, 0) // table OID
		b = be.AppendUint16(b, 0) // attribute number
		oid, size := uint32(25), uint16(math.MaxUint16)
		if i < len(r.oids) {
			oid = r.oids[i]
			switch oid {
			case 20:
				size = 8
			case 700:
				size = 4
			case 16:
				size = 1
			}
		} else if len(r.cols) == 2 && r.cols[1] == "score" {
			if i == 0 {
				oid, size = 20, 8
			} else {
				oid, size = 700, 4
			}
		}
		b = be.AppendUint32(b, oid)
		b = be.AppendUint16(b, size)
		b = be.AppendUint32(b, math.MaxUint32) // no type modifier
		b = be.AppendUint16(b, 0)              // text format
	}
	send(w, 'T', b)
}

func (r result) write(w *bufio.Writer) {
	for _, row := range r.rows {
		writeRow(w, row)
	}
	if r.tag == "" {
		r.tag = fmt.Sprintf("SELECT %d", len(r.rows))
	}
	send(w, 'C', cstr(r.tag))
}

func writeRow(w *bufio.Writer, row []string) {
	b := be.AppendUint16(nil, uint16(len(row)))
	for _, v := range row {
		b = be.AppendUint32(b, uint32(len(v)))
		b = append(b, v...)
	}
	send(w, 'D', b)
}

var (
	setKV       = regexp.MustCompile(`(?is)^set\s+([\w.:-]+)\s*=\s*'((?:[^']|'')*)'$`)
	insertKV    = regexp.MustCompile(`(?is)^insert\s+into\s+kv\s*\(\s*k\s*,\s*v\s*\)\s*values\s*\(\s*'((?:[^']|'')*)'\s*,\s*'((?:[^']|'')*)'\s*\)$`)
	selectKV    = regexp.MustCompile(`(?is)^select\s+v\s+from\s+kv\s+where\s+k\s*=\s*'((?:[^']|'')*)'$`)
	catalogFrom = regexp.MustCompile(`(?i)\bfrom\s+(?:(?:pg_catalog|pgw_catalog)\.)?(pg_class|pg_attribute|pg_namespace|pg_type|pg_index)\b`)
	versionSQL  = regexp.MustCompile(`(?i)^select\s+(?:pg_catalog\.)?version\s*\(\s*\)$`)
)

func unquote(v string) string { return strings.ReplaceAll(v, "''", "'") }

func catalog(table string) result {
	names := []string{"pg_class", "pg_attribute", "pg_namespace", "pg_type", "pg_index", "orders", "customers", "regions", "products", "payments", "inventory"}
	var r result
	for _, name := range names[:min(int(engine.PgwCatalogCount()), len(names))] {
		oid := engine.PgwCatalogTableOid([]byte(name))
		if oid == 0 {
			continue
		}
		id := fmt.Sprint(oid)
		attrs := engine.PgwCatalogAttrCount(oid)
		indexed := engine.PgwCatalogHasIndex(oid)
		switch table {
		case "pg_class":
			r.cols = []string{"oid", "relname", "relnatts", "relhasindex"}
			r.rows = append(r.rows, []string{id, name, fmt.Sprint(attrs), fmt.Sprint(indexed)})
		case "pg_attribute":
			r.cols = []string{"attrelid", "attnum", "attname"}
			for i := uint32(1); i <= attrs; i++ {
				r.rows = append(r.rows, []string{id, fmt.Sprint(i), fmt.Sprintf("col%d", i)})
			}
		case "pg_type":
			r.cols = []string{"typrelid", "typname"}
			r.rows = append(r.rows, []string{id, name})
		case "pg_index":
			r.cols = []string{"indrelid", "relname"}
			if indexed {
				r.rows = append(r.rows, []string{id, name})
			}
		case "pg_namespace":
			if name == "pg_namespace" {
				return result{cols: []string{"oid", "nspname"}, rows: [][]string{{"11", "pg_catalog"}, {"2200", "public"}}}
			}
		}
	}
	return r
}

type statement struct {
	sql    string
	params int
	cols   []string
	oids   []uint32
}

type portal struct {
	sql     string
	pending *result
}

type session struct {
	s          *Server
	state      engine.PgWireState
	tx         byte
	active     *pgTx
	statements map[string]statement
	portals    map[string]*portal
}

func (p *session) step(t byte) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if next := engine.PgwStep(p.state, t); next >= 0 {
		p.state = engine.PgWireState(next)
	}
}

func (p *session) query(sql string, describe bool) result {
	s := p.s
	sql = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";"))
	lower := strings.ToLower(sql)
	if r, handled := p.transactionQuery(sql, lower, describe); handled {
		return r
	}
	switch lower {
	case "checkpoint":
		if s.raft != nil {
			return failure("0A000", errRaftCheckpoint.Error())
		}
		if !describe {
			if err := s.Checkpoint(); err != nil {
				return failure("58030", "checkpoint failed")
			}
		}
		return result{tag: "CHECKPOINT"}
	case "show deltadb.status":
		s.lockState()
		defer s.unlockState()
		return result{cols: []string{"name", "value"}, rows: s.statusRows(), tag: "SHOW"}
	}
	if r, ok := p.tableQuery(sql, describe); ok {
		return r
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	if versionSQL.MatchString(sql) {
		return result{cols: []string{"version"}, rows: [][]string{{version}}}
	}
	if !strings.Contains(sql, ";") && strings.HasPrefix(lower, "select") {
		if m := catalogFrom.FindStringSubmatch(lower); m != nil {
			return catalog(m[1])
		}
	}
	if sql == "" {
		return failure("42601", "empty query")
	}
	var q engine.QirQuery
	parse := engine.DsqlParse
	if strings.Contains(sql, "|") || strings.HasPrefix(lower, "cache ") || strings.HasPrefix(lower, "scan ") {
		if strings.Contains(sql, ";") {
			return failure("42501", "guardrail 4001: multiple statements")
		}
		parse = engine.DqlParse
	}
	if rc := parse([]byte(sql), &q); rc != 0 {
		code := "42601"
		if rc == 4001 || rc == 4004 {
			code = "42501"
		}
		return failure(code, fmt.Sprintf("query rejected (%d)", rc))
	}
	var r result
	if !q.IsWrite || q.Returning {
		r.cols = []string{"id", "value"}
	}
	if describe {
		return r
	}
	if q.IsWrite && p.active != nil {
		return failure("0A000", "unsupported transactional write")
	}
	if q.IsWrite && s.raft != nil {
		if !s.raft.IsLeader() {
			return s.pgError(raft.ErrNotLeader)
		}
		return failure("0A000", "unsupported replicated write")
	}
	n := engine.QirExec(&q, uint64(now))
	if n < 0 {
		return failure("42601", "query execution failed")
	}
	if q.IsWrite {
		op := strings.ToUpper(strings.Fields(sql)[0])
		if op == "INSERT" {
			op = "INSERT 0"
		}
		r.tag = fmt.Sprintf("%s %d", op, n)
	}
	if len(r.cols) > 0 {
		for i, count := uint32(0), engine.QirOutCount(); i < count; i++ {
			r.rows = append(r.rows, []string{fmt.Sprint(engine.QirOutID(i)), fmt.Sprint(engine.QirOutVal(i))})
		}
	}
	return r
}

// A cursor records malformed fields so no truncated message can reach execution.
type cursor struct {
	b   []byte
	bad bool
}

func (d *cursor) take(n int) []byte {
	if d.bad || n < 0 || n > len(d.b) {
		d.bad = true
		return nil
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return v
}

func (d *cursor) str() string {
	n := bytes.IndexByte(d.b, 0)
	if d.bad || n < 0 {
		d.bad = true
		return ""
	}
	return string(d.take(n + 1)[:n])
}

func (d *cursor) u16() int {
	if b := d.take(2); b != nil {
		return int(be.Uint16(b))
	}
	return 0
}

func (d *cursor) u32() int {
	if b := d.take(4); b != nil {
		return int(be.Uint32(b))
	}
	return 0
}

func (d *cursor) done() bool { return !d.bad && len(d.b) == 0 }

// Expand text parameters only outside quoted literals.
var paramToken = regexp.MustCompile(`'(?:[^']|'')*'|\$[1-9][0-9]*`)

func parameters(sql string, values []string) (string, int) {
	var out strings.Builder
	last, count := 0, 0
	for start := 0; start < len(sql); {
		pos := paramToken.FindStringIndex(sql[start:])
		if pos == nil {
			break
		}
		pos[0] += start
		pos[1] += start
		start = pos[1]
		if sql[pos[0]] != '$' {
			continue
		}
		n, err := strconv.Atoi(sql[pos[0]+1 : pos[1]])
		if err != nil || n > 65535 {
			return "", -1
		}
		count = max(n, count)
		if values == nil {
			continue
		}
		if n > len(values) || out.Len()+pos[0]-last+len(values[n-1]) > maxFrame {
			return "", -1
		}
		out.WriteString(sql[last:pos[0]])
		out.WriteString(values[n-1])
		last = pos[1]
	}
	if values == nil {
		return sql, count
	}
	if out.Len()+len(sql)-last > maxFrame {
		return "", -1
	}
	out.WriteString(sql[last:])
	return out.String(), count
}

func (p *session) extended(w *bufio.Writer, t byte, d *cursor) result {
	invalid := failure("08P01", "invalid frontend message")
	switch t {
	case 'P':
		name, sql := d.str(), d.str()
		n := d.u16()
		d.take(n * 4)
		if !d.done() {
			return invalid
		}
		_, count := parameters(sql, nil)
		if count < 0 {
			return invalid
		}
		if p.state != engine.PgWireState_Ready {
			p.step('S')
		}
		p.step('P')
		// Parse and Describe must never execute a write. Use sample text
		// literals to infer the shape of parameterized KV statements.
		sample := sql
		if count > 0 {
			vals := make([]string, count)
			for i := range vals {
				vals[i] = "'0'"
			}
			sample, _ = parameters(sql, vals)
		}
		shape := p.query(sample, true)
		if shape.code != "" {
			return shape
		}
		p.statements[name] = statement{sql, max(n, count), shape.cols, shape.oids}
		send(w, '1', nil)
	case 'B':
		name, stmt := d.str(), d.str()
		st, ok := p.statements[stmt]
		if !ok {
			return failure("26000", "unknown statement")
		}
		formats := d.u16()
		for i := 0; i < formats; i++ {
			if d.u16() != 0 {
				return failure("0A000", "only text parameters supported")
			}
		}
		n := d.u16()
		if n != st.params || formats > 1 && formats != n {
			return invalid
		}
		args := make([]string, n)
		for i := range args {
			size := d.u32()
			if size == math.MaxUint32 {
				args[i] = "NULL"
				continue
			}
			v := d.take(size)
			if d.bad || bytes.IndexByte(v, 0) >= 0 {
				return invalid
			}
			args[i] = "'" + strings.ReplaceAll(string(v), "'", "''") + "'"
		}
		for i := d.u16(); i > 0; i-- {
			if d.u16() != 0 {
				return failure("0A000", "only text results supported")
			}
		}
		if !d.done() {
			return invalid
		}
		sql, count := parameters(st.sql, args)
		if count < 0 {
			return invalid
		}
		if p.state != engine.PgWireState_Parsed {
			p.step('S')
			p.step('P')
		}
		p.step('B')
		p.portals[name] = &portal{sql: sql}
		send(w, '2', nil)
	case 'D', 'C':
		kind := d.take(1)
		name := d.str()
		if !d.done() {
			return invalid
		}
		var sql string
		switch kind[0] {
		case 'S':
			st, ok := p.statements[name]
			if !ok {
				return failure("26000", "unknown statement")
			}
			if t == 'C' {
				delete(p.statements, name)
				send(w, '3', nil)
				break
			}
			b := be.AppendUint16(nil, uint16(st.params))
			for i := 0; i < st.params; i++ {
				b = be.AppendUint32(b, 25)
			}
			send(w, 't', b)
			result{cols: st.cols, oids: st.oids}.describe(w)
			return result{}
		case 'P':
			po, ok := p.portals[name]
			if !ok {
				return failure("34000", "unknown portal")
			}
			if t == 'C' {
				delete(p.portals, name)
				send(w, '3', nil)
				break
			}
			sql = po.sql
		default:
			return invalid
		}
		if t == 'D' {
			r := p.query(sql, true)
			if r.code != "" {
				return r
			}
			r.describe(w)
		}
	case 'E':
		name, limit := d.str(), d.u32()
		if !d.done() {
			return invalid
		}
		po, ok := p.portals[name]
		if !ok {
			return failure("34000", "unknown portal")
		}
		p.step('E')
		if po.pending == nil {
			r := p.query(po.sql, false)
			if r.code != "" {
				return r
			}
			if r.tag == "" {
				r.tag = fmt.Sprintf("SELECT %d", len(r.rows))
			}
			po.pending = &r
		}
		r := po.pending
		if limit > 0 && limit < len(r.rows) {
			for _, row := range r.rows[:limit] {
				writeRow(w, row)
			}
			r.rows = r.rows[limit:]
			send(w, 's', nil)
		} else {
			r.write(w)
			po.pending = nil
		}
	default:
		return invalid
	}
	return result{}
}

func (s *Server) HandlePGConn(c net.Conn) {
	s.session(c, func(r *bufio.Reader, w *bufio.Writer) {
		b, err := frame(r)
		if err != nil {
			return
		}
		if len(b) == 4 && be.Uint32(b) == 80877103 {
			w.WriteByte('N')
			if w.Flush() != nil {
				return
			}
			b, err = frame(r)
			if err != nil {
				return
			}
		}
		d := cursor{b: b}
		if d.u32() != 196608 {
			return
		}
		for !d.bad && d.str() != "" {
			d.str()
		}
		if !d.done() {
			return
		}
		p := session{s: s, tx: 'I', statements: make(map[string]statement), portals: make(map[string]*portal)}
		p.step('S')
		send(w, 'R', make([]byte, 4))
		for _, v := range []string{"server_version\x0017.0-deltadb", "client_encoding\x00UTF8", "standard_conforming_strings\x00on"} {
			send(w, 'S', cstr(v))
		}
		key := make([]byte, 8)
		rand.Read(key)
		send(w, 'K', key)
		ready := func() error { send(w, 'Z', []byte{p.tx}); return w.Flush() }
		if ready() != nil {
			return
		}
		failed := false
		for {
			t, err := r.ReadByte()
			if err != nil {
				return
			}
			b, err := frame(r)
			if err != nil {
				return
			}
			if t == 'X' {
				p.step('X')
				return
			}
			if t == 'S' {
				failed = false
				p.step('S')
				if ready() != nil {
					return
				}
				continue
			}
			if t == 'H' {
				if w.Flush() != nil {
					return
				}
				continue
			}
			if failed {
				continue
			}
			d := cursor{b: b}
			var res result
			if t == 'Q' {
				p.step('E')
				sql := d.str()
				if !d.done() {
					res = failure("08P01", "invalid query")
				} else if strings.TrimSpace(sql) == "" {
					send(w, 'I', nil)
				} else {
					res = p.query(sql, false)
					if res.code == "" {
						if len(res.cols) > 0 {
							res.describe(w)
						}
						res.write(w)
					}
				}
			} else {
				res = p.extended(w, t, &d)
			}
			if res.code != "" {
				if p.tx == 'T' {
					p.tx = 'E'
				}
				p.active = nil
				msg := "SERROR\x00C" + res.code + "\x00M" + res.msg + "\x00"
				if res.hint != "" {
					msg += "H" + res.hint + "\x00"
				}
				send(w, 'E', cstr(msg))
				failed = t != 'Q'
			}
			if t == 'Q' {
				p.step('S')
				if ready() != nil {
					return
				}
			}
		}
	})
}

// statusRows is shared by INFO and SHOW. Caller holds the state locks.
func (s *Server) statusRows() [][]string {
	var st wal.WALStats
	var replicated, published uint64
	if s.raft != nil {
		r := s.raft.LSNs()
		st.AppendLSN, st.DurableLSN = r.AppendLSN, r.DurableLSN
		replicated, published = r.ReplicatedLSN, r.PublishedLSN
	} else {
		st = s.log.Stats()
		replicated, published = st.DurableLSN, s.applied
	}
	return [][]string{
		{"append_lsn", fmt.Sprint(st.AppendLSN)}, {"durable_lsn", fmt.Sprint(st.DurableLSN)},
		{"replicated_lsn", fmt.Sprint(replicated)}, {"published_lsn", fmt.Sprint(published)},
		{"applied_lsn", fmt.Sprint(s.applied)}, {"wal_bytes", fmt.Sprint(st.WALBytes)},
		{"fsync_count", fmt.Sprint(st.FsyncCount)}, {"group_commit_batches", fmt.Sprint(st.GroupCommitBatches)},
		{"snapshot_lsn", fmt.Sprint(st.SnapshotLSN)}, {"base_lsn", fmt.Sprint(st.BaseLSN)},
		{"tables", fmt.Sprint(len(s.tables))}, {"indexes", fmt.Sprint(len(s.indexes))}, {"vectors", fmt.Sprint(len(s.vectors))},
	}
}
