package server

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	tablePrefix = "__tbl__:"
	indexPrefix = "__idx__:"
	rowPrefix   = "__row__:"
	scanPrefix  = "__tblver__:"
)

type colDef struct {
	Name, Type string
	TypeOID    uint32
	PrimaryKey bool
}
type tableSchema struct {
	Name    string
	OID     uint32
	Columns []colDef
	PKCol   string
	NextPK  uint64
}
type indexDef struct{ Name, Table, Column string }
type sqlRow map[string]string
type tableState struct {
	reservedPK map[string]uint64
	tables     map[string]tableSchema
	indexes    map[string]indexDef
	secIdx     map[string]map[string]map[string]bool
	rows       map[string]map[string]sqlRow
}

func (s *Server) initTables() {
	s.reservedPK = make(map[string]uint64)
	s.tables = make(map[string]tableSchema)
	s.indexes = make(map[string]indexDef)
	s.secIdx = make(map[string]map[string]map[string]bool)
	s.rows = make(map[string]map[string]sqlRow)
}

func storageKey(k string) bool {
	return strings.HasPrefix(k, tablePrefix) || strings.HasPrefix(k, indexPrefix) || strings.HasPrefix(k, rowPrefix) || strings.HasPrefix(k, vecPrefix) || strings.HasPrefix(k, scanPrefix)
}

func clientKey(k string) string {
	if storageKey(k) || strings.HasPrefix(k, "__user__:") {
		return "__user__:" + k
	}
	return k
}

func (s *Server) indexRow(key, pk string, old, row sqlRow) {
	d := s.indexes[key]
	buckets := s.secIdx[key]
	if val, ok := old[d.Column]; ok {
		delete(buckets[val], pk)
		if len(buckets[val]) == 0 {
			delete(buckets, val)
		}
	}
	if val, ok := row[d.Column]; ok {
		if buckets[val] == nil {
			buckets[val] = map[string]bool{}
		}
		buckets[val][pk] = true
	}
}

// Called under both state locks for local commits, replay and Raft apply.
// Decode first, then publish rows before building any newly defined index.
// A batch has no ordering between its schema, row and index writes.
func (s *Server) applyTables(writes map[string]txWrite) error {
	var tables []tableSchema
	var indexes []indexDef
	var vectors []vecEntry
	type change struct {
		table, pk string
		row       sqlRow
	}
	var changes []change
	for k, w := range writes {
		switch {
		case strings.HasPrefix(k, vecPrefix):
			v, err := decodeVector(k, []byte(w.entry.value))
			if err != nil || w.deleted {
				return errRecord
			}
			vectors = append(vectors, v)
		case strings.HasPrefix(k, tablePrefix):
			var t tableSchema
			if w.deleted || json.Unmarshal([]byte(w.entry.value), &t) != nil || k != tablePrefix+t.Name || t.Name == "" {
				return errRecord
			}
			tables = append(tables, t)
		case strings.HasPrefix(k, indexPrefix):
			var d indexDef
			if w.deleted || json.Unmarshal([]byte(w.entry.value), &d) != nil || k != indexPrefix+d.Table+":"+d.Name {
				return errRecord
			}
			indexes = append(indexes, d)
		case strings.HasPrefix(k, rowPrefix):
			name, pk, ok := strings.Cut(k[len(rowPrefix):], ":")
			var row sqlRow
			if !ok || name == "" || (!w.deleted && (json.Unmarshal([]byte(w.entry.value), &row) != nil || row == nil)) {
				return errRecord
			}
			changes = append(changes, change{name, pk, row})
		}
	}
	for _, v := range vectors {
		s.vectors[v.id] = v
		s.keyVer[vecPrefix] = s.commitSeq + 1
	}
	for _, t := range tables {
		if _, exists := s.tables[t.Name]; !exists {
			s.keyVer[tablePrefix] = s.commitSeq + 1
		}
		s.tables[t.Name] = t
	}
	for _, c := range changes {
		rows := s.rows[c.table]
		if rows == nil {
			rows = map[string]sqlRow{}
			s.rows[c.table] = rows
		}
		for key, d := range s.indexes {
			if d.Table == c.table {
				s.indexRow(key, c.pk, rows[c.pk], c.row)
			}
		}
		if c.row == nil {
			delete(rows, c.pk)
		} else {
			rows[c.pk] = c.row
			// Recover the committed high-water mark from row records. Local
			// inserts need no shared schema write just to advance the sequence.
			if s.raft == nil {
				if t, ok := s.tables[c.table]; ok {
					if n, err := strconv.ParseUint(c.pk, 10, 63); err == nil && n >= t.NextPK {
						t.NextPK = n + 1
						s.tables[c.table] = t
					}
				}
			}
		}
		s.keyVer[scanPrefix+c.table] = s.commitSeq + 1
	}
	for _, d := range indexes {
		s.keyVer[indexPrefix] = s.commitSeq + 1
		key := indexPrefix + d.Table + ":" + d.Name
		s.indexes[key] = d
		s.secIdx[key] = map[string]map[string]bool{}
		for pk, row := range s.rows[d.Table] {
			s.indexRow(key, pk, nil, row)
		}
	}
	return nil
}

func (s *Server) vectorView(tx *pgTx) map[uint32]vecEntry {
	if tx == nil {
		return s.vectors
	}
	tx.readSet[vecPrefix] = tx.snapSeq
	view := make(map[uint32]vecEntry)
	for id := range s.vectors {
		key := vecPrefix + fmt.Sprint(id)
		if e, ok := s.snapshot(tx, key); ok {
			view[id], _ = decodeVector(key, []byte(e.value))
		}
	}
	for key, w := range tx.writeSet {
		if strings.HasPrefix(key, vecPrefix) {
			v, _ := decodeVector(key, []byte(w.entry.value))
			view[v.id] = v
		}
	}
	return view
}

func (tx *pgTx) putJSON(key string, v any) {
	b, _ := json.Marshal(v) // Only structs and maps of strings, integers and booleans.
	tx.writeSet[key] = txWrite{entry: entry{value: string(b)}}
}

var sqlToken = regexp.MustCompile(`'([^']|'')*'|[a-zA-Z_][a-zA-Z_0-9]*|[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|!=|<=|>=|<>|[^\s]`)
var identifier = regexp.MustCompile(`^[a-z_][a-z_0-9]*$`)

type tableStmt struct {
	s                 *Server
	tx                *pgTx
	describe, explain bool
	tokens            []string
	err               result
}

func (q *tableStmt) fail(code, msg string) {
	if q.err.code == "" {
		q.err = failure(code, msg)
	}
}

func (q *tableStmt) peek() string {
	if len(q.tokens) == 0 {
		return ""
	}
	return q.tokens[0]
}

func (q *tableStmt) take() string {
	if len(q.tokens) == 0 {
		q.fail("42601", "unexpected end of query")
		return ""
	}
	v := q.tokens[0]
	q.tokens = q.tokens[1:]
	return v
}

func (q *tableStmt) accept(v string) bool {
	if q.peek() != v {
		return false
	}
	q.take()
	return true
}

func (q *tableStmt) expect(v string) {
	if !q.accept(v) {
		q.fail("42601", "expected "+v)
	}
}

func (q *tableStmt) name() string {
	v := q.take()
	if !identifier.MatchString(v) {
		q.fail("42601", "expected identifier")
	}
	return v
}

func (q *tableStmt) ref() string {
	v := q.name()
	if q.accept(".") {
		v += "." + q.name()
	}
	return v
}

func (q *tableStmt) literal() string {
	v := q.take()
	if len(v) >= 2 && v[0] == '\'' {
		return unquote(v[1 : len(v)-1])
	}
	if v != "true" && v != "false" {
		if _, err := strconv.ParseFloat(v, 64); err != nil {
			q.fail("42601", "expected literal")
		}
	}
	return v
}

func (q *tableStmt) value(c colDef, v string) string {
	var err error
	switch c.TypeOID {
	case 20:
		var n int64
		n, err = strconv.ParseInt(v, 10, 64)
		v = strconv.FormatInt(n, 10)
	case 700:
		var n float64
		n, err = strconv.ParseFloat(v, 32)
		if math.IsInf(n, 0) || math.IsNaN(n) {
			err = errRecord
		}
		v = strconv.FormatFloat(n, 'g', -1, 32)
	case 16:
		var b bool
		b, err = strconv.ParseBool(v)
		v = strconv.FormatBool(b)
	}
	if err != nil {
		q.fail("22P02", "invalid value for "+c.Name)
	}
	return v
}

func (q *tableStmt) schema(name string) (tableSchema, bool) {
	key := tablePrefix + name
	if _, pending := q.tx.writeSet[key]; !pending && q.s.keyVer[key] <= q.tx.snapSeq {
		q.tx.readSet[key] = q.s.keyVer[key]
		t, ok := q.s.tables[name]
		return t, ok
	}
	var t tableSchema
	e, ok := q.s.snapshot(q.tx, key)
	if ok {
		_ = json.Unmarshal([]byte(e.value), &t)
	}
	return t, ok
}

func (q *tableStmt) column(t tableSchema, name string) colDef {
	for _, c := range t.Columns {
		if c.Name == name {
			return c
		}
	}
	q.fail("42703", "unknown column "+name)
	return colDef{}
}

func (q *tableStmt) create() result {
	kind := q.take()
	optional := q.accept("if")
	if optional {
		q.expect("not")
		q.expect("exists")
	}
	name := q.name()
	tag := result{tag: "CREATE " + strings.ToUpper(kind)}
	switch kind {
	case "table":
		switch name {
		case "kv", "vectors", "pg_class", "pg_attribute", "pg_type", "pg_namespace", "pg_index":
			return failure("42P07", "reserved table")
		}
		t := tableSchema{Name: name, OID: 16384 + uint32(hash(name)%2147467264), NextPK: 1}
		q.expect("(")
		seen := map[string]bool{}
		for q.err.code == "" {
			c := colDef{Name: q.name(), Type: strings.ToUpper(q.name())}
			if seen[c.Name] {
				q.fail("42701", "duplicate column")
			}
			seen[c.Name] = true
			switch c.Type {
			case "INT", "INTEGER", "BIGINT":
				c.TypeOID = 20
			case "VARCHAR", "TEXT":
				c.TypeOID = 25
			case "FLOAT", "DOUBLE", "REAL":
				c.TypeOID = 700
			case "BOOL", "BOOLEAN":
				c.TypeOID = 16
			default:
				q.fail("42704", "unsupported type")
			}
			if q.accept("primary") {
				q.expect("key")
				if t.PKCol != "" {
					q.fail("42P16", "multiple primary keys")
				}
				c.PrimaryKey = true
				t.PKCol = c.Name
			}
			t.Columns = append(t.Columns, c)
			if !q.accept(",") || q.peek() == ")" {
				break
			}
		}
		q.expect(")")
		if _, ok := q.schema(name); ok {
			if !optional {
				return failure("42P07", "table already exists")
			}
			return tag
		}
		q.tx.putJSON(tablePrefix+name, t)
	case "index":
		q.expect("on")
		table := q.name()
		q.expect("(")
		column := q.name()
		q.expect(")")
		t, ok := q.schema(table)
		if !ok {
			return failure("42P01", "unknown table")
		}
		q.column(t, column)
		key := indexPrefix + table + ":" + name
		if _, ok := q.s.snapshot(q.tx, key); ok {
			if !optional {
				return failure("42P07", "index already exists")
			}
			return tag
		}
		q.tx.putJSON(key, indexDef{name, table, column})
	default:
		q.fail("42601", "expected TABLE or INDEX")
	}
	return tag
}

func (q *tableStmt) insert(t tableSchema) result {
	cols := t.Columns
	if q.accept("(") {
		cols = nil
		for {
			cols = append(cols, q.column(t, q.name()))
			if !q.accept(",") {
				break
			}
		}
		q.expect(")")
	}
	q.expect("values")
	q.expect("(")
	row := sqlRow{}
	for i, c := range cols {
		if i > 0 {
			q.expect(",")
		}
		if _, ok := row[c.Name]; ok {
			q.fail("42701", "duplicate column")
		}
		row[c.Name] = q.value(c, q.literal())
	}
	q.expect(")")
	priorPK := t.NextPK
	pk, explicit := row[t.PKCol]
	if q.s.raft == nil {
		t.NextPK = max(t.NextPK, q.s.reservedPK[t.Name])
	}
	if !explicit {
		if t.PKCol != "" && q.column(t, t.PKCol).TypeOID != 20 {
			return failure("23502", "missing primary key")
		}
		if t.NextPK > math.MaxInt64 {
			return failure("22003", "primary key exhausted")
		}
		pk = strconv.FormatUint(t.NextPK, 10)
		if t.PKCol != "" {
			row[t.PKCol] = pk
		}
		t.NextPK++
	} else if q.column(t, t.PKCol).TypeOID == 20 {
		if n, err := strconv.ParseUint(pk, 10, 63); err == nil {
			t.NextPK = max(t.NextPK, n+1)
		}
	}
	if q.s.raft != nil {
		if t.NextPK > priorPK {
			q.tx.putJSON(tablePrefix+t.Name, t)
		}
	} else if !q.describe && q.err.code == "" {
		// Reservations can leave gaps after rollback, like a SQL sequence.
		q.s.reservedPK[t.Name] = t.NextPK
	}
	key := rowPrefix + t.Name + ":" + pk
	if _, ok := q.s.snapshot(q.tx, key); ok && !q.describe {
		return failure("23505", "duplicate primary key")
	}
	q.tx.putJSON(key, row)
	return result{tag: "INSERT 0 1"}
}

type source struct {
	tableSchema
	alias   string
	catalog []sqlRow
}
type field struct {
	intable int
	colDef
}
type predicate struct {
	field
	op, val string
}
type joinStep struct {
	left bool
	a, b field
}
type tuple []sqlRow

func (q *tableStmt) resolve(src []source, ref string) field {
	alias, name, qualified := strings.Cut(ref, ".")
	if !qualified {
		name = alias
	}
	found := field{intable: -1}
	for i, t := range src {
		if qualified && alias != t.alias {
			continue
		}
		for _, c := range t.Columns {
			if c.Name == name {
				if found.intable >= 0 {
					q.fail("42702", "ambiguous column "+ref)
				}
				found = field{i, c}
			}
		}
	}
	if found.intable < 0 {
		q.fail("42703", "unknown column "+ref)
	}
	return found
}

func (q *tableStmt) where(src []source) []predicate {
	var filters []predicate
	if q.accept("where") {
		for {
			f := q.resolve(src, q.ref())
			op := q.take()
			switch op {
			case "=", "!=", "<>", "<", "<=", ">", ">=":
			default:
				q.fail("42601", "invalid comparison")
			}
			filters = append(filters, predicate{f, op, q.value(f.colDef, q.literal())})
			if !q.accept("and") {
				break
			}
		}
	}
	return filters
}

func compare(c colDef, a, b string) int {
	switch c.TypeOID {
	case 20:
		x, _ := strconv.ParseInt(a, 10, 64)
		y, _ := strconv.ParseInt(b, 10, 64)
		return cmp.Compare(x, y)
	case 700:
		x, _ := strconv.ParseFloat(a, 32)
		y, _ := strconv.ParseFloat(b, 32)
		return cmp.Compare(x, y)
	}
	return cmp.Compare(a, b)
}

func matches(r tuple, filters []predicate) bool {
	for _, f := range filters {
		v, ok := r[f.intable][f.Name]
		if !ok {
			return false
		}
		d := compare(f.colDef, v, f.val)
		switch f.op {
		case "=":
			if d != 0 {
				return false
			}
		case "!=", "<>":
			if d == 0 {
				return false
			}
		case ">":
			if d <= 0 {
				return false
			}
		case "<":
			if d >= 0 {
				return false
			}
		case ">=":
			if d < 0 {
				return false
			}
		case "<=":
			if d > 0 {
				return false
			}
		}
	}
	return true
}

// The hash index describes the latest committed rows. Older snapshots
// reconstruct candidates from history when the table has changed.
func (q *tableStmt) scan(t source, i int, filters []predicate) (map[string]sqlRow, string) {
	s, tx := q.s, q.tx
	plan := "SeqScan on " + t.Name
	if t.catalog != nil {
		rows := map[string]sqlRow{}
		for j, r := range t.catalog {
			rows[strconv.Itoa(j)] = r
		}
		return rows, plan
	}
	sentinel := scanPrefix + t.Name
	tx.readSet[sentinel] = tx.snapSeq
	current := s.keyVer[sentinel] <= tx.snapSeq
	var index string
	var bucket map[string]bool
	if current {
		for _, f := range filters {
			if f.intable != i || f.op != "=" {
				continue
			}
			for key, d := range s.indexes {
				if d.Table == t.Name && d.Column == f.Name && s.keyVer[key] <= tx.snapSeq && (index == "" || d.Name < index) {
					index = d.Name
					bucket = s.secIdx[key][f.val]
				}
			}
		}
	}
	if index != "" {
		plan = "IndexScan on " + t.Name + "(" + index + ")"
	}
	if q.describe || q.explain {
		return nil, plan
	}
	prefix := rowPrefix + t.Name + ":"
	rows := map[string]sqlRow{}
	if !current {
		for k := range s.history {
			if strings.HasPrefix(k, prefix) {
				if e, ok := s.snapshot(tx, k); ok {
					var row sqlRow
					_ = json.Unmarshal([]byte(e.value), &row)
					rows[k[len(prefix):]] = row
				}
			}
		}
	} else if index != "" {
		for pk := range bucket {
			rows[pk] = s.rows[t.Name][pk]
		}
	} else {
		maps.Copy(rows, s.rows[t.Name])
	}
	for k, w := range tx.writeSet {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		pk := k[len(prefix):]
		if w.deleted {
			delete(rows, pk)
			continue
		}
		var row sqlRow
		_ = json.Unmarshal([]byte(w.entry.value), &row)
		rows[pk] = row
	}
	return rows, plan
}

func (q *tableStmt) modify(t source, op string) result {
	updates := sqlRow{}
	if op == "update" {
		q.expect("set")
		for {
			c := q.column(t.tableSchema, q.name())
			q.expect("=")
			updates[c.Name] = q.value(c, q.literal())
			if !q.accept(",") {
				break
			}
		}
	}
	filters := q.where([]source{t})
	if q.err.code != "" || q.describe {
		return result{}
	}
	rows, _ := q.scan(t, 0, filters)
	prefix := rowPrefix + t.Name + ":"
	n := 0
	for pk, row := range rows {
		if !matches(tuple{row}, filters) {
			continue
		}
		n++
		if op == "delete" {
			q.tx.writeSet[prefix+pk] = txWrite{deleted: true}
			continue
		}
		next := maps.Clone(row)
		maps.Copy(next, updates)
		if v, ok := updates[t.PKCol]; ok && v != pk {
			if _, exists := q.s.snapshot(q.tx, prefix+v); exists {
				return failure("23505", "duplicate primary key")
			}
			q.tx.writeSet[prefix+pk] = txWrite{deleted: true}
			pk = v
			if q.column(t.tableSchema, t.PKCol).TypeOID == 20 {
				if num, _ := strconv.ParseUint(pk, 10, 64); num >= t.NextPK {
					t.NextPK = num + 1
					q.tx.putJSON(tablePrefix+t.Name, t.tableSchema)
				}
			}
		}
		q.tx.putJSON(prefix+pk, next)
	}
	return result{tag: fmt.Sprintf("%s %d", strings.ToUpper(op), n)}
}

func (q *tableStmt) source() (source, bool) {
	name := q.name()
	if (name == "pg_catalog" || name == "pgw_catalog") && q.accept(".") {
		name = q.name()
	}
	var t source
	switch name {
	case "pg_class", "pg_attribute", "pg_index", "pg_namespace", "pg_type":
		t = q.catalog(name)
	default:
		schema, ok := q.schema(name)
		if !ok {
			return t, false
		}
		t.tableSchema = schema
	}
	t.alias = name
	if q.accept("as") {
		t.alias = q.name()
	} else {
		switch q.peek() {
		case "", "inner", "left", "join", "on", "where", "order", "limit", ";":
		default:
			t.alias = q.name()
		}
	}
	return t, true
}

func (q *tableStmt) selectRows() (result, bool) {
	var refs []string
	if !q.accept("*") {
		for {
			refs = append(refs, q.ref())
			if !q.accept(",") {
				break
			}
		}
	}
	if !q.accept("from") {
		return result{}, false
	}
	first, ok := q.source()
	if !ok {
		return result{}, false
	}
	src := []source{first}
	var joins []joinStep
	for q.peek() == "join" || q.peek() == "inner" || q.peek() == "left" {
		left := q.accept("left")
		if left {
			q.accept("outer")
		} else {
			q.accept("inner")
		}
		q.expect("join")
		t, ok := q.source()
		if !ok {
			return failure("42P01", "unknown table"), true
		}
		src = append(src, t)
		q.expect("on")
		a := q.resolve(src, q.ref())
		q.expect("=")
		b := q.resolve(src, q.ref())
		if a.intable == len(src)-1 {
			a, b = b, a
		}
		if b.intable != len(src)-1 || a.intable == b.intable {
			q.fail("42601", "join must reference both sides")
		}
		joins = append(joins, joinStep{left, a, b})
	}
	var fields []field
	for _, ref := range refs {
		fields = append(fields, q.resolve(src, ref))
	}
	if len(refs) == 0 {
		for i, t := range src {
			for _, c := range t.Columns {
				fields = append(fields, field{i, c})
			}
		}
	}
	filters := q.where(src)
	order := q.accept("order")
	var by field
	desc := false
	if order {
		q.expect("by")
		by = q.resolve(src, q.ref())
		desc = q.accept("desc")
		if !desc {
			q.accept("asc")
		}
	}
	limit := -1
	if q.accept("limit") {
		n, err := strconv.ParseUint(q.literal(), 10, 31)
		if err != nil {
			q.fail("22023", "invalid limit")
		}
		limit = int(n)
	}
	if q.err.code != "" {
		return q.err, true
	}
	var r result
	for _, f := range fields {
		r.cols = append(r.cols, f.Name)
		r.oids = append(r.oids, f.TypeOID)
	}
	if q.explain {
		r = result{cols: []string{"QUERY PLAN"}}
	}
	if q.describe {
		return r, true
	}
	inputs := make([][]sqlRow, len(src))
	for i, t := range src {
		rows, plan := q.scan(t, i, filters)
		if q.explain {
			r.rows = append(r.rows, []string{plan})
			if i > 0 {
				r.rows = append(r.rows, []string{"HashJoin"})
			}
			continue
		}
		for _, pk := range slices.Sorted(maps.Keys(rows)) {
			inputs[i] = append(inputs[i], rows[pk])
		}
	}
	if q.explain {
		if order {
			r.rows = append(r.rows, []string{"Sort"})
		}
		if limit >= 0 {
			r.rows = append(r.rows, []string{"Limit"})
		}
		return r, true
	}
	// Committed row maps are immutable. Release the state lock during joins and sort.
	q.s.acidMu.Unlock()
	defer q.s.acidMu.Lock()
	var data []tuple
	for _, row := range inputs[0] {
		data = append(data, tuple{row})
	}
	for i, j := range joins {
		buckets := map[string][]sqlRow{}
		for _, row := range inputs[i+1] {
			if v, ok := row[j.b.Name]; ok {
				buckets[v] = append(buckets[v], row)
			}
		}
		var next []tuple
		for _, r := range data {
			var right []sqlRow
			if v, ok := r[j.a.intable][j.a.Name]; ok {
				right = buckets[v]
			}
			if len(right) == 0 && j.left {
				right = []sqlRow{nil}
			}
			for _, row := range right {
				next = append(next, append(slices.Clip(r), row))
			}
		}
		data = next
	}
	data = slices.DeleteFunc(data, func(row tuple) bool { return !matches(row, filters) })
	if order {
		slices.SortStableFunc(data, func(a, b tuple) int {
			x, ok := a[by.intable][by.Name]
			y, other := b[by.intable][by.Name]
			d := compare(by.colDef, x, y)
			if ok != other {
				if ok {
					d = -1
				} else {
					d = 1
				}
			}
			if desc {
				return -d
			}
			return d
		})
	}
	if limit >= 0 {
		data = data[:min(limit, len(data))]
	}
	for _, row := range data {
		vals := make([]string, len(fields))
		for i, f := range fields {
			vals[i] = row[f.intable][f.Name]
		}
		r.rows = append(r.rows, vals)
	}
	return r, true
}

// Overlay user definitions on the engine catalog, hiding shadowed demo tables.
func (q *tableStmt) catalog(name string) source {
	s := q.s
	q.tx.readSet[tablePrefix] = q.tx.snapSeq
	q.tx.readSet[indexPrefix] = q.tx.snapSeq
	s.mu.Lock()
	base := catalog(name)
	classes := catalog("pg_class")
	s.mu.Unlock()
	tables := map[string]tableSchema{}
	indexes := map[string]indexDef{}
	collect := func(key string) {
		if strings.HasPrefix(key, tablePrefix) {
			n := key[len(tablePrefix):]
			if t, ok := q.schema(n); ok {
				tables[n] = t
			}
		} else if strings.HasPrefix(key, indexPrefix) {
			if e, ok := s.snapshot(q.tx, key); ok {
				var d indexDef
				_ = json.Unmarshal([]byte(e.value), &d)
				indexes[key] = d
			}
		}
	}
	for n := range s.tables {
		collect(tablePrefix + n)
	}
	for key := range s.indexes {
		collect(key)
	}
	for key := range q.tx.writeSet {
		collect(key)
	}
	hidden := map[string]bool{}
	for _, r := range classes.rows {
		if _, ok := tables[r[1]]; ok {
			hidden[r[0]] = true
		}
	}
	t := source{tableSchema: tableSchema{Name: name}, catalog: []sqlRow{}}
	if name == "pg_attribute" {
		base.cols = append(base.cols, "atttypid")
	}
	if name == "pg_index" {
		base.cols = append(base.cols, "indexname", "columnname", "indexrelid")
	}
	for _, n := range base.cols {
		oid := uint32(25)
		switch n {
		case "oid", "attrelid", "attnum", "atttypid", "indrelid", "indexrelid", "relnatts", "typrelid":
			oid = 20
		case "relhasindex":
			oid = 16
		}
		t.Columns = append(t.Columns, colDef{Name: n, TypeOID: oid})
	}
	add := func(vals ...string) {
		r := sqlRow{}
		for i, v := range vals {
			r[base.cols[i]] = v
		}
		t.catalog = append(t.catalog, r)
	}
	for _, r := range base.rows {
		if !hidden[r[0]] {
			add(r...)
		}
	}
	orderedIndexes := slices.Sorted(maps.Keys(indexes))
	for _, n := range slices.Sorted(maps.Keys(tables)) {
		schema := tables[n]
		id := fmt.Sprint(schema.OID)
		indexed := false
		for _, key := range orderedIndexes {
			d := indexes[key]
			if d.Table != n {
				continue
			}
			indexed = true
			if name == "pg_index" {
				add(id, n, d.Name, d.Column, fmt.Sprint(16384+uint32(hash(key)%2147467264)))
			}
		}
		switch name {
		case "pg_class":
			add(id, n, fmt.Sprint(len(schema.Columns)), strconv.FormatBool(indexed))
		case "pg_attribute":
			for i, c := range schema.Columns {
				add(id, fmt.Sprint(i+1), c.Name, fmt.Sprint(c.TypeOID))
			}
		case "pg_type":
			add(id, n)
		}
	}
	return t
}

func (p *session) tableQuery(sql string, describe bool) (result, bool) {
	tokens := sqlToken.FindAllString(sql, -1)
	for i, t := range tokens {
		if t == ";" {
			return failure("42501", "multiple statements"), true
		}
		if t[0] != '\'' {
			tokens[i] = strings.ToLower(t)
		}
	}
	s := p.s
	s.acidMu.Lock()
	tx := p.active
	if tx == nil {
		tx = &pgTx{snapSeq: s.commitSeq, snapTime: time.Now().UnixMilli(), readSet: map[string]uint64{}, writeSet: map[string]txWrite{}}
	} else if describe {
		copyTx := *tx
		copyTx.writeSet = maps.Clone(tx.writeSet)
		copyTx.readSet = maps.Clone(tx.readSet)
		tx = &copyTx
	}
	q := tableStmt{s: s, tx: tx, describe: describe, tokens: tokens}
	r, handled := q.run()
	s.acidMu.Unlock()
	if !handled {
		return result{}, false
	}
	if q.err.code != "" {
		return q.err, true
	}
	if len(q.tokens) != 0 {
		return failure("42601", "unexpected token "+q.peek()), true
	}
	if !describe && r.code == "" && p.active == nil && len(tx.writeSet) > 0 {
		if err := s.commit(tx); err != nil {
			return s.pgError(err), true
		}
	}
	return r, true
}

func (q *tableStmt) run() (result, bool) {
	q.explain = q.accept("explain")
	if q.explain && q.peek() != "select" {
		return result{}, false
	}
	op := q.take()
	switch op {
	case "create":
		return q.create(), true
	case "select":
		return q.selectRows()
	case "insert", "update", "delete":
		if op == "insert" {
			q.expect("into")
		} else if op == "delete" {
			q.expect("from")
		}
		name := q.name()
		t, ok := q.schema(name)
		if !ok {
			return result{}, false
		}
		if op == "insert" {
			return q.insert(t), true
		}
		return q.modify(source{tableSchema: t, alias: name}, op), true
	}
	return result{}, false
}
