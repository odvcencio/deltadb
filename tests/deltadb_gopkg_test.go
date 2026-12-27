//go:build deltadb_gopkg_external

package deltadb

import (
	"encoding/binary"
	"math"
	"testing"
)

func hashQirOut() uint64 {
	var h uint64 = 14695981039346656037
	n := QirOutCount()
	for i := uint32(0); i < n; i++ {
		h ^= QirOutID(i)
		h *= 1099511628211
		h ^= uint64(QirOutVal(i))
		h *= 1099511628211
	}
	return h
}

func TestDeltaDBThreeTargetParity(t *testing.T) {
	t.Logf("BackendMode=%s", BackendMode())

	// 1. @wire PageHeader CRC-32C, manifest lock, torn-write WAL recovery
	var pbuf [64]byte
	ph := PageHeader{
		Magic: 0x3142444b, WireSchemaV: 1, PageKind: 1,
		PageID: 42, PageLsn: 7, Generation: 3, SegmentID: 1,
		Lower: 64, Upper: 4096, SlotCount: 2, PayloadCRC32C: 0x12345678,
	}
	if !WireEncodePageHdr(pbuf[:], ph) || !WireVerifyPageHdr(pbuf[:]) {
		t.Fatal("page header encode/verify failed")
	}
	pbuf[12] ^= 0x01
	if WireVerifyPageHdr(pbuf[:]) {
		t.Fatal("corrupted page header passed CRC-32C")
	}
	WireManifestBind(0xfeedface)
	if WireManifestValidate(1, 32, 0xfeedface) != 0 ||
		WireManifestValidate(2, 32, 0xfeedface) == 0 ||
		WireManifestValidate(1, 64, 0xfeedface) == 0 ||
		WireManifestValidate(1, 32, 0xdeadbeef) == 0 {
		t.Fatal("manifest lock validation mismatch")
	}
	WireWalReset()
	for i := 0; i < 5; i++ {
		var pl [8]byte
		binary.LittleEndian.PutUint64(pl[:], 1000+uint64(i))
		if WireWalAppend(1, uint64(i+1), 10, 1, 500+uint64(i), 7, pl[:]) == 0 {
			t.Fatal("wal append failed")
		}
	}
	WireWalCorruptByte(3*88 + 82)
	if got := WireWalRecover(); got != 3 {
		t.Fatalf("torn-write recovered=%d want=3", got)
	}

	// 2. Coherent cache: hit, TTL, commit-LSN invalidation
	CacheReset()
	CachePut(1, 99, 777, 10, 1000, 500)
	if v := CacheGetValid(1, 99, 10, 1200); !CacheLastHit() || v != 777 {
		t.Fatalf("cache hit failed: hit=%v v=%d", CacheLastHit(), v)
	}
	CacheGetValid(1, 99, 10, 1600)
	if CacheLastHit() {
		t.Fatal("expired cache entry returned hit")
	}
	CachePut(1, 99, 888, 12, 2000, 5000)
	CacheInvalidateTable(1, 15)
	CacheGetValid(1, 99, 15, 2100)
	if CacheLastHit() {
		t.Fatal("stale cache entry survived commit-LSN invalidation")
	}

	// 3. MVCC + Cahill SSI write-skew + HLC AS OF + linear @fsm
	WireWalReset()
	CacheReset()
	MvccReset()
	if MvccDemoLinearFsm() != 0 {
		t.Fatal("linear @fsm demo failed")
	}
	t0 := MvccTxBegin(100)
	MvccTxPut(t0, 1, 1, 100, 100)
	MvccTxPut(t0, 1, 2, 100, 100)
	if MvccTxCommit(t0, 100) == 0 {
		t.Fatal("seed tx commit failed")
	}
	hlcSeed := uint64(100) << 20
	t1 := MvccTxBegin(105)
	t2 := MvccTxBegin(105)
	MvccTxGet(t1, 1, 1)
	MvccTxGet(t1, 1, 2)
	MvccTxGet(t2, 1, 1)
	MvccTxGet(t2, 1, 2)
	MvccTxPut(t1, 1, 1, 0, 106)
	MvccTxPut(t2, 1, 2, 0, 106)
	c1 := MvccTxCommit(t1, 107)
	c2 := MvccTxCommit(t2, 108)
	if (c1 == 0) == (c2 == 0) || MvccAborts() != 1 {
		t.Fatalf("SSI write-skew check failed: c1=%d c2=%d aborts=%d", c1, c2, MvccAborts())
	}
	if sum := MvccGetAsOf(1, 1, math.MaxUint64) + MvccGetAsOf(1, 2, math.MaxUint64); sum != 100 {
		t.Fatalf("write-skew invariant broken: sum=%d", sum)
	}
	if old := MvccGetAsOf(1, 1, hlcSeed+10); !MvccLastFound() || old != 100 {
		t.Fatalf("HLC AS OF mismatch: found=%v old=%d", MvccLastFound(), old)
	}

	// 4. Vector bitmap pre-filtered MIPS
	VecReset()
	var c0, c1b [32]byte
	for i := range c0 {
		c0[i] = 15
		c1b[i] = 10
	}
	VecPut(10, c0[:], 1.0, 0x1)
	VecPut(20, c1b[:], 2.0, 0x3)
	var lut [32 * 16]float32
	for i := range lut {
		lut[i] = float32(i&15) * 0.1
	}
	var ids [8]uint32
	var scs [8]float32
	if vn := VecScoreMipsFiltered(lut[:], 0x2, ids[:], scs[:]); vn != 1 || ids[0] != 20 {
		t.Fatalf("filtered MIPS mismatch: vn=%d id0=%d", vn, ids[0])
	}

	// 5. Replication 4-stage LSN + stale-term split-brain
	ReplReset(1, 5)
	if ReplAppend(100, 111) != 1 || ReplAppend(101, 222) != 2 {
		t.Fatal("repl append failed")
	}
	if ReplAckPeer(1, 4, 2) != -1 || ReplStaleRejects() != 1 {
		t.Fatal("stale term not rejected")
	}
	ReplFlushDurable(2)
	ReplSetPartition(2, true)
	if ReplAckPeer(2, 5, 2) != -2 {
		t.Fatal("partitioned peer ack not ignored")
	}
	ReplAckPeer(1, 5, 1)
	ReplAckPeer(3, 5, 2)
	if ReplReplicatedLsn() != 1 || ReplPublishedLsn() != 1 {
		t.Fatal("quorum median != 1")
	}
	ReplAckPeer(1, 5, 2)
	if ReplReplicatedLsn() != 2 || ReplPublishedLsn() != 2 || !ReplInvariantsOk() {
		t.Fatal("quorum advance failed")
	}
	ReplSetPartition(2, false)
	if ReplCatchupPeer(2, 5) != 2 || !ReplFrameCrcOk(0) {
		t.Fatal("catchup or crc failed")
	}

	// 6. Cost-based 3-6 table join planner + DeltaQL == DeltaSQL parity
	WireWalReset()
	CacheReset()
	MvccReset()
	QirReset()
	QirSeedDemo()
	if p := QirPlanJoins(3, 0, 0x7, 100, 1000); QirPlanOp(0) != 2 || p != 4 {
		t.Fatalf("covering+hash plan mismatch: op0=%d p=%d", QirPlanOp(0), p)
	}
	if QirPlanJoins(3, 0, 0, 8, 100) != 6 || QirPlanJoins(4, 0xf, 0, 500, 5000) != 5 || QirPlanJoins(6, 0, 0, 500, 50000) != 4 {
		t.Fatal("join planner mismatch")
	}

	run := func(parse func([]byte, *QirQuery) int32, q string) (uint64, uint32) {
		var qq QirQuery
		if rc := parse([]byte(q), &qq); rc != 0 {
			t.Fatalf("parse failed (%d): %s", rc, q)
		}
		QirExec(&qq, 5000)
		return hashQirOut(), qq.HintsMask
	}
	hDQL, _ := run(DqlParse, "cache 30s | scan orders | where amount > 100 | group by region | top 10")
	hPG, mPG := run(DsqlParse, `SELECT region_id, SUM(amount) FROM "orders" WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 10 OFFSET 0`)
	hMY, mMY := run(DsqlParse, "SELECT region_id, SUM(amount), FROM `orders` WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 0, 10")
	hSQ, mSQ := run(DsqlParse, "WITH r AS (SELECT region_id, SUM(amount) FROM [orders] WHERE amount > 100 GROUP BY region_id) SELECT region_id, SUM(amount) FROM r ORDER BY amount DESC LIMIT 10")
	const wantHash uint64 = 0x343ae976bc045e3
	if hDQL != wantHash || hPG != wantHash || hMY != wantHash || hSQ != wantHash {
		t.Fatalf("parity hash mismatch: want=0x%x dql=0x%x pg=0x%x my=0x%x sq=0x%x", wantHash, hDQL, hPG, hMY, hSQ)
	}
	if mPG&4 == 0 || mMY&(1|8|16) != (1|8|16) || mSQ&(2|256) != (2|256) {
		t.Fatalf("hints mismatch: pg=%#x my=%#x sq=%#x", mPG, mMY, mSQ)
	}
	for _, tc := range []struct {
		sql  string
		want int32
	}{
		{"SELECT id FROM orders; DROP TABLE orders", 4001},
		{"SELECT id FROM orders WHERE amount > 1.1234567", 4002},
		{"SELECT id FROM orders JOIN customers", 4003},
		{"PRAGMA synchronous = OFF", 4004},
	} {
		var qq QirQuery
		if got := DsqlParse([]byte(tc.sql), &qq); got != tc.want {
			t.Fatalf("guardrail %q got=%d want=%d", tc.sql, got, tc.want)
		}
	}

	// 7. pg_catalog + PGWire v3 @fsm + RESP3
	if PgwCatalogCount() != 11 || PgwCatalogTableOid([]byte("pg_class")) != 1259 ||
		PgwStep(0, 'S') != 1 || PgwStep(0, 'E') != -1 ||
		RespParseCmd([]byte("*2\r\n$3\r\nGET\r\n$2\r\n42\r\n")) != 2 {
		t.Fatal("pg_catalog / pgwire / resp3 check failed")
	}
	t.Logf("DELTADB_GOPKG_OK mode=%s parity_hash=0x%x", BackendMode(), hDQL)
}

func BenchmarkDeltaDBCacheGetGoPkg(b *testing.B) {
	CacheReset()
	CachePut(1, 7, 12345, 1, 1000, 999999999)
	b.ReportAllocs()
	b.ResetTimer()
	var sink uint64
	for i := 0; i < b.N; i++ {
		sink += CacheGetValid(1, 7, 1, 2000)
	}
	_ = sink
}

func BenchmarkDeltaDBWalAppendGoPkg(b *testing.B) {
	var pl [8]byte = [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i&63 == 0 {
			WireWalReset()
		}
		WireWalAppend(1, uint64(i), 1, 1, 1000+uint64(i), 1, pl[:])
	}
}

func BenchmarkDeltaDBQirDqlGoPkg(b *testing.B) {
	QirReset()
	QirSeedDemo()
	src := []byte("cache 30s | scan orders | where amount > 100 | group by region | top 10")
	var q QirQuery
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		DqlParse(src, &q)
		QirExec(&q, 5000)
	}
}
