#define _POSIX_C_SOURCE 200809L
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "/tmp/deltadb_mod.c"

static kd_slice_u8 sl_str(const char *s) {
    kd_slice_u8 r;
    r.ptr = (const uint8_t *)s;
    r.len = strlen(s);
    return r;
}

static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static uint64_t splitmix64(uint64_t *st) {
    *st += 0x9e3779b97f4a7c15ULL;
    uint64_t z = *st;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

static void fail(const char *msg) {
    fprintf(stderr, "FAIL: %s\n", msg);
    exit(1);
}

static uint64_t hash_qir_out(void) {
    uint64_t h = 14695981039346656037ULL;
    uint32_t n = deltadb_qir_out_count();
    for (uint32_t i = 0; i < n; i++) {
        h ^= deltadb_qir_out_id(i);
        h *= 1099511628211ULL;
        h ^= (uint64_t)deltadb_qir_out_val(i);
        h *= 1099511628211ULL;
    }
    return h;
}

int main(void) {
    /* 1. @wire headers, CRC-32C, manifest lock, and torn-write WAL recovery */
    uint8_t pbuf[64] = {0};
    kd_PageHeader ph = {0};
    ph.magic = 0x3142444bU; /* KDB1 */
    ph.wire_schema_v = 1;
    ph.page_kind = 1;
    ph.page_id = 42;
    ph.page_lsn = 7;
    ph.generation = 3;
    ph.segment_id = 1;
    ph.lower = 64;
    ph.upper = 4096;
    ph.slot_count = 2;
    ph.payload_crc32c = 0x12345678U;
    kd_slice_mut_u8 mpbuf = {pbuf, sizeof(pbuf)};
    kd_slice_u8 rpbuf = {pbuf, sizeof(pbuf)};
    if (!deltadb_wire_encode_page_hdr(mpbuf, ph)) fail("encode page header");
    if (!deltadb_wire_verify_page_hdr(rpbuf)) fail("verify clean page header");
    pbuf[12] ^= 0x01;
    if (deltadb_wire_verify_page_hdr(rpbuf)) fail("corrupted page header must fail CRC-32C");

    deltadb_wire_manifest_bind(0xfeedfaceULL);
    if (deltadb_wire_manifest_validate(1, 32, 0xfeedfaceULL) != 0) fail("valid manifest rejected");
    if (deltadb_wire_manifest_validate(2, 32, 0xfeedfaceULL) == 0) fail("schema mismatch accepted");
    if (deltadb_wire_manifest_validate(1, 64, 0xfeedfaceULL) == 0) fail("dim mismatch accepted");
    if (deltadb_wire_manifest_validate(1, 32, 0xdeadbeefULL) == 0) fail("provider mismatch accepted");

    deltadb_wire_wal_reset();
    uint64_t lsns[5];
    for (int i = 0; i < 5; i++) {
        uint8_t pl[8];
        uint64_t v = 1000ULL + (uint64_t)i;
        memcpy(pl, &v, 8);
        kd_slice_u8 spl = {pl, 8};
        lsns[i] = deltadb_wire_wal_append(1, (uint64_t)(i + 1), 10, 1, 500ULL + (uint64_t)i, 7, spl);
        if (lsns[i] == 0) fail("wal append failed");
    }
    /* Corrupt record index 3 (header=80 + payload=8 => stride=88, byte 3*88+82 inside payload) */
    deltadb_wire_wal_corrupt_byte(3 * 88 + 82);
    uint32_t rec = deltadb_wire_wal_recover();
    if (rec != 3) {
        fprintf(stderr, "recovered=%u want=3\n", rec);
        fail("torn-write WAL recovery did not stop at exact prefix 3");
    }

    /* 2. Coherent cache: hit, TTL expiration, and commit-LSN invalidation */
    deltadb_cache_reset();
    deltadb_cache_put(1, 99, 777, 10, 1000, 500);
    uint64_t cv = deltadb_cache_get_valid(1, 99, 10, 1200);
    if (!deltadb_cache_last_hit() || cv != 777) fail("cache hit failed");
    (void)deltadb_cache_get_valid(1, 99, 10, 1600);
    if (deltadb_cache_last_hit()) fail("expired cache entry returned hit");
    deltadb_cache_put(1, 99, 888, 12, 2000, 5000);
    deltadb_cache_invalidate_table(1, 15);
    (void)deltadb_cache_get_valid(1, 99, 15, 2100);
    if (deltadb_cache_last_hit()) fail("stale cache entry survived commit-LSN invalidation");

    /* 3. ACID MVCC + Cahill SSI write-skew rejection + HLC AS OF + linear @fsm */
    deltadb_wire_wal_reset();
    deltadb_cache_reset();
    deltadb_mvcc_reset();
    if (deltadb_mvcc_demo_linear_fsm() != 0) fail("linear @fsm demo failed");
    int32_t t0 = deltadb_mvcc_tx_begin(100);
    deltadb_mvcc_tx_put(t0, 1, 1, 100, 100);
    deltadb_mvcc_tx_put(t0, 1, 2, 100, 100);
    uint64_t c0 = deltadb_mvcc_tx_commit(t0, 100);
    if (c0 == 0) fail("seed tx commit failed");
    uint64_t hlc_seed = 100ULL << 20;

    /* Classic write-skew: t1 reads 1 & 2, writes 1; t2 reads 1 & 2, writes 2 */
    int32_t t1 = deltadb_mvcc_tx_begin(105);
    int32_t t2 = deltadb_mvcc_tx_begin(105);
    (void)deltadb_mvcc_tx_get(t1, 1, 1);
    (void)deltadb_mvcc_tx_get(t1, 1, 2);
    (void)deltadb_mvcc_tx_get(t2, 1, 1);
    (void)deltadb_mvcc_tx_get(t2, 1, 2);
    deltadb_mvcc_tx_put(t1, 1, 1, 0, 106);
    deltadb_mvcc_tx_put(t2, 1, 2, 0, 106);
    uint64_t c1 = deltadb_mvcc_tx_commit(t1, 107);
    uint64_t c2 = deltadb_mvcc_tx_commit(t2, 108);
    if (!((c1 == 0) != (c2 == 0)) || deltadb_mvcc_aborts() != 1) {
        fprintf(stderr, "c1=%llu c2=%llu aborts=%llu\n",
                (unsigned long long)c1, (unsigned long long)c2, (unsigned long long)deltadb_mvcc_aborts());
        fail("SSI failed to reject write-skew cycle");
    }
    uint64_t final_sum = deltadb_mvcc_get_as_of(1, 1, UINT64_MAX) + deltadb_mvcc_get_as_of(1, 2, UINT64_MAX);
    if (final_sum != 100) {
        fprintf(stderr, "write-skew violated invariant: final_sum=%llu\n", (unsigned long long)final_sum);
        fail("write-skew invariant broken");
    }
    uint64_t old_v = deltadb_mvcc_get_as_of(1, 1, hlc_seed + 10);
    if (!deltadb_mvcc_last_found() || old_v != 100) fail("HLC AS OF time-travel read mismatch");

    /* 4. Vector true-MIPS filtered scoring */
    deltadb_vec_reset();
    uint8_t codes0[32], codes1[32];
    for (int i = 0; i < 32; i++) { codes0[i] = 15; codes1[i] = 10; }
    kd_slice_u8 sc0 = {codes0, 32}, sc1 = {codes1, 32};
    deltadb_vec_put(10, sc0, 1.0f, 0x1ULL);
    deltadb_vec_put(20, sc1, 2.0f, 0x3ULL);
    float lut[32 * 16];
    for (int i = 0; i < 32 * 16; i++) lut[i] = (float)(i & 15) * 0.1f;
    uint32_t v_ids[8] = {0};
    float v_sc[8] = {0};
    kd_slice_f32 slut = {lut, 32 * 16};
    kd_slice_mut_u32 sids = {v_ids, 8};
    kd_slice_mut_f32 ssc = {v_sc, 8};
    uint32_t vn = deltadb_vec_score_mips_filtered(slut, 0x2ULL, sids, ssc);
    if (vn != 1 || v_ids[0] != 20) fail("bitmap pre-filtered MIPS vector search failed");

    /* 5. Replication: 4-stage WAL/Raft LSNs + split-brain fencing */
    deltadb_repl_reset(1, 5);
    uint64_t ra1 = deltadb_repl_append(100, 111);
    uint64_t ra2 = deltadb_repl_append(101, 222);
    if (ra1 != 1 || ra2 != 2) fail("repl append LSNs");
    if (deltadb_repl_durable_lsn() != 0 || !deltadb_repl_invariants_ok()) fail("repl pre-flush invariant");
    if (deltadb_repl_ack_peer(1, 4, 2) != -1 || deltadb_repl_stale_rejects() != 1) fail("stale term accepted");
    deltadb_repl_flush_durable(2);
    deltadb_repl_set_partition(2, true);
    if (deltadb_repl_ack_peer(2, 5, 2) != -2) fail("partitioned peer ack not ignored");
    /* Leader + peer1 + peer3 = quorum 3/5 */
    deltadb_repl_ack_peer(1, 5, 1);
    deltadb_repl_ack_peer(3, 5, 2);
    if (deltadb_repl_replicated_lsn() != 1 || deltadb_repl_published_lsn() != 1) fail("quorum median wrong");
    deltadb_repl_ack_peer(1, 5, 2);
    if (deltadb_repl_replicated_lsn() != 2 || deltadb_repl_published_lsn() != 2) fail("quorum advance failed");
    deltadb_repl_set_partition(2, false);
    if (deltadb_repl_catchup_peer(2, 5) != 2 || !deltadb_repl_frame_crc_ok(0) || !deltadb_repl_invariants_ok()) {
        fail("partition catchup or CRC check failed");
    }

    /* 6. Join Planner: Cost-based 3-6 table join planner + DeltaQL == DeltaSQL parity */
    deltadb_wire_wal_reset();
    deltadb_cache_reset();
    deltadb_mvcc_reset();
    deltadb_qir_reset();
    deltadb_qir_seed_demo();

    uint32_t p_cov = deltadb_qir_plan_joins(3, 0, 0x7U, 100, 1000);
    if (deltadb_qir_plan_op(0) != 2 || p_cov != 4) fail("covering scan + hash join plan mismatch");
    uint32_t p_nl = deltadb_qir_plan_joins(3, 0, 0, 8, 100);
    uint32_t p_mj = deltadb_qir_plan_joins(4, 0xFU, 0, 500, 5000);
    uint32_t p_hj = deltadb_qir_plan_joins(6, 0, 0, 500, 50000);
    if (p_nl != 6 || p_mj != 5 || p_hj != 4) {
        fprintf(stderr, "plans: cov=%u nl=%u mj=%u hj=%u\n", p_cov, p_nl, p_mj, p_hj);
        fail("cost-based join planner chose unexpected operator");
    }

    kd_QirQuery q_dql = {0}, q_pg = {0}, q_my = {0}, q_sq = {0};
    int32_t e_dql = deltadb_dql_parse(sl_str("cache 30s | scan orders | where amount > 100 | group by region | top 10"), &q_dql);
    int32_t e_pg  = deltadb_dsql_parse(sl_str("SELECT region_id, SUM(amount) FROM \"orders\" WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 10 OFFSET 0"), &q_pg);
    int32_t e_my  = deltadb_dsql_parse(sl_str("SELECT region_id, SUM(amount), FROM `orders` WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 0, 10"), &q_my);
    int32_t e_sq  = deltadb_dsql_parse(sl_str("WITH r AS (SELECT region_id, SUM(amount) FROM [orders] WHERE amount > 100 GROUP BY region_id) SELECT region_id, SUM(amount) FROM r ORDER BY amount DESC LIMIT 10"), &q_sq);
    if (e_dql || e_pg || e_my || e_sq) {
        fprintf(stderr, "parse errs: dql=%d pg=%d my=%d sq=%d\n", e_dql, e_pg, e_my, e_sq);
        fail("DeltaQL/DeltaSQL parse error");
    }
    int64_t r_dql = deltadb_qir_exec(&q_dql, 5000); uint64_t h_dql = hash_qir_out();
    int64_t r_pg  = deltadb_qir_exec(&q_pg,  5001); uint64_t h_pg  = hash_qir_out();
    int64_t r_my  = deltadb_qir_exec(&q_my,  5002); uint64_t h_my  = hash_qir_out();
    int64_t r_sq  = deltadb_qir_exec(&q_sq,  5003); uint64_t h_sq  = hash_qir_out();
    if (r_dql != r_pg || r_dql != r_my || r_dql != r_sq || h_dql != h_pg || h_dql != h_my || h_dql != h_sq) {
        fail("DeltaQL != DeltaSQL (PG/MySQL/SQLite) result parity mismatch");
    }
    /* Verify hints emitted */
    if ((q_pg.hints_mask & 4U) == 0) fail("missing HINT_DOUBLE_QUOTE");
    if ((q_my.hints_mask & (1U | 8U | 16U)) != (1U | 8U | 16U)) fail("missing MySQL hints");
    if ((q_sq.hints_mask & (2U | 256U)) != (2U | 256U)) fail("missing SQLite/CTE hints");

    /* Verify PG RETURNING, MySQL upsert, SQLite OR REPLACE, ILIKE */
    kd_QirQuery q_up = {0}, q_il = {0};
    if (deltadb_dsql_parse(sl_str("INSERT INTO orders (id, amount) VALUES (99, 250) ON DUPLICATE KEY UPDATE amount = VALUES(amount)"), &q_up) != 0 || (q_up.hints_mask & 32U) == 0)
        fail("MySQL ON DUPLICATE KEY UPDATE failed");
    if (deltadb_dsql_parse(sl_str("INSERT OR REPLACE INTO orders (id, amount) VALUES (99, 300) RETURNING id, amount"), &q_up) != 0 || (q_up.hints_mask & (64U | 512U)) != (64U | 512U))
        fail("SQLite INSERT OR REPLACE RETURNING failed");
    if (deltadb_dsql_parse(sl_str("SELECT id, amount FROM orders WHERE region ILIKE 'north%'"), &q_il) != 0 || (q_il.hints_mask & 128U) == 0)
        fail("ILIKE hint failed");

    /* Verify ALL 4 hard-fail guardrails */
    kd_QirQuery qb = {0};
    if (deltadb_dsql_parse(sl_str("SELECT id FROM orders; DROP TABLE orders"), &qb) != 4001) fail("ERR_SQLI_MULTISTMT missed");
    if (deltadb_dsql_parse(sl_str("SELECT id FROM orders WHERE amount > 1.1234567"), &qb) != 4002) fail("ERR_PRECISION_LOSS missed");
    if (deltadb_dsql_parse(sl_str("SELECT id FROM orders JOIN customers"), &qb) != 4003) fail("ERR_AMBIGUOUS_JOIN missed");
    if (deltadb_dsql_parse(sl_str("PRAGMA synchronous = OFF"), &qb) != 4004) fail("ERR_DURABILITY_DOWNGRADE missed");

    /* 7. Protocols: pg_catalog + PGWire v3 @fsm + RESP3 */
    if (deltadb_pgw_catalog_count() != 11) fail("pg_catalog count != 11");
    if (deltadb_pgw_catalog_table_oid(sl_str("pg_class")) != 1259) fail("pg_class oid mismatch");
    if (deltadb_pgw_catalog_table_oid(sl_str("pg_attribute")) != 1249) fail("pg_attribute oid mismatch");
    if (deltadb_pgw_catalog_table_oid(sl_str("pg_namespace")) != 2615) fail("pg_namespace oid mismatch");
    if (deltadb_pgw_catalog_table_oid(sl_str("pg_type")) != 1247) fail("pg_type oid mismatch");
    if (deltadb_pgw_catalog_table_oid(sl_str("pg_index")) != 2610) fail("pg_index oid mismatch");
    if (!deltadb_pgw_catalog_has_index(deltadb_pgw_catalog_table_oid(sl_str("orders")))) fail("orders index missing");

    if (deltadb_pgw_step(0, 'S') != 1) fail("Startup->Ready");
    if (deltadb_pgw_step(1, 'P') != 2) fail("Ready->Parsed");
    if (deltadb_pgw_step(2, 'B') != 3) fail("Parsed->Bound");
    if (deltadb_pgw_step(3, 'E') != 4) fail("Bound->Executing");
    if (deltadb_pgw_step(4, 'S') != 1) fail("Executing->Ready");
    if (deltadb_pgw_step(0, 'E') != -1) fail("illegal Startup->Executing allowed");
    uint8_t pgbuf[64];
    kd_slice_mut_u8 mpg = {pgbuf, sizeof(pgbuf)};
    if (deltadb_pgw_encode_ready('I', mpg) != 6 || pgbuf[0] != 'Z' || pgbuf[5] != 'I') fail("ReadyForQuery framing");
    if (deltadb_pgw_encode_cmd_complete(sl_str("SELECT 1"), mpg) != 14 || pgbuf[0] != 'C') fail("CommandComplete framing");
    if (deltadb_pgw_encode_row_desc_1col(sl_str("val"), 20, mpg) != 29 || pgbuf[0] != 'T') fail("RowDescription framing");
    if (deltadb_pgw_encode_data_row_u64(42, mpg) == 0 || pgbuf[0] != 'D') fail("DataRow framing");

    if (deltadb_resp_parse_cmd(sl_str("PING")) != 1) fail("RESP inline PING");
    if (deltadb_resp_parse_cmd(sl_str("GET 42")) != 2) fail("RESP inline GET");
    if (deltadb_resp_parse_cmd(sl_str("*2\r\n$3\r\nGET\r\n$2\r\n42\r\n")) != 2) fail("RESP array GET");
    if (deltadb_resp_parse_cmd(sl_str("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")) != 3) fail("RESP array SET");
    if (deltadb_resp_parse_cmd(sl_str("DEL 42")) != 4) fail("RESP inline DEL");
    if (deltadb_resp_parse_cmd(sl_str("EXPIRE 42 10")) != 5) fail("RESP inline EXPIRE");

    /* 8. 1,024 deterministic crash / torn-write / partition / split-brain / reorder DST seeds */
    uint64_t lost_commits = 0, inv_violations = 0;
    for (uint32_t seed = 1; seed <= 1024; seed++) {
        uint64_t rng = 0xd1b54a32d192ed03ULL ^ (uint64_t)seed;
        deltadb_wire_wal_reset();
        uint64_t nrec = 1 + (splitmix64(&rng) % 8);
        uint64_t committed = 0;
        for (uint64_t r = 0; r < nrec; r++) {
            uint8_t pl[8];
            uint64_t v = r + (uint64_t)seed * 100ULL;
            memcpy(pl, &v, 8);
            kd_slice_u8 spl = {pl, 8};
            if (deltadb_wire_wal_append(1, r + 1, 1, 1, 1000 + r, 1, spl) != 0) committed++;
        }
        /* Inject torn write strictly past committed prefix k */
        uint64_t k = splitmix64(&rng) % committed;
        if (k + 1 < committed) {
            deltadb_wire_wal_corrupt_byte((size_t)((k + 1) * 88 + (splitmix64(&rng) % 88)));
            uint32_t got = deltadb_wire_wal_recover();
            if (got != (uint32_t)(k + 1)) lost_commits++;
        } else {
            uint32_t got = deltadb_wire_wal_recover();
            if (got != (uint32_t)committed) lost_commits++;
        }
        /* Replication partition + stale term + reorder storm */
        uint64_t term = 1 + (splitmix64(&rng) % 5);
        deltadb_repl_reset(0, term);
        uint64_t ops = 1 + (splitmix64(&rng) % 10);
        for (uint64_t o = 0; o < ops; o++) {
            deltadb_repl_append(2000 + o, o ^ (uint64_t)seed);
            if ((splitmix64(&rng) & 1) == 0) deltadb_repl_flush_durable(o + 1);
            uint32_t peer = (uint32_t)(1 + (splitmix64(&rng) % 4));
            bool part = (splitmix64(&rng) % 5) == 0;
            deltadb_repl_set_partition(peer, part);
            uint64_t pterm = ((splitmix64(&rng) % 4) == 0 && term > 1) ? term - 1 : term;
            uint64_t ack_lsn = 1 + (splitmix64(&rng) % (o + 1));
            (void)deltadb_repl_ack_peer(peer, pterm, ack_lsn);
            if (!deltadb_repl_invariants_ok()) inv_violations++;
        }
    }
    if (lost_commits != 0 || inv_violations != 0) {
        fprintf(stderr, "DST FAIL: lost=%llu inv=%llu\n", (unsigned long long)lost_commits, (unsigned long long)inv_violations);
        fail("1024-seed DST failed");
    }

    /* 9. Microbenchmarks (GOMAXPROCS=1 single-core C23 -O3 -mavx2 -mfma) */
    deltadb_cache_reset();
    deltadb_cache_put(1, 7, 12345, 1, 1000, 999999999ULL);
    volatile uint64_t sink = 0;
    const uint32_t N_CACHE = 200000;
    uint64_t t_a = now_ns();
    for (uint32_t i = 0; i < N_CACHE; i++) sink += deltadb_cache_get_valid(1, 7, 1, 2000);
    double cache_get_ns = (double)(now_ns() - t_a) / (double)N_CACHE;

    const uint32_t N_CPUT = 100000;
    t_a = now_ns();
    for (uint32_t i = 0; i < N_CPUT; i++) deltadb_cache_put(1, i & 63, i, 1, 2000, 999999999ULL);
    double cache_put_ns = (double)(now_ns() - t_a) / (double)N_CPUT;

    const uint32_t N_WAL = 10000;
    uint8_t wpl[8] = {1,2,3,4,5,6,7,8};
    kd_slice_u8 swpl = {wpl, 8};
    t_a = now_ns();
    for (uint32_t i = 0; i < N_WAL; i++) {
        if ((i & 63) == 0) deltadb_wire_wal_reset();
        sink += deltadb_wire_wal_append(1, i, 1, 1, 1000 + i, 1, swpl);
    }
    double wal_ns = (double)(now_ns() - t_a) / (double)N_WAL;

    const uint32_t N_VEC = 20000;
    t_a = now_ns();
    for (uint32_t i = 0; i < N_VEC; i++) sink += deltadb_vec_score_mips_filtered(slut, 0x2ULL, sids, ssc);
    double vec_ns = (double)(now_ns() - t_a) / (double)N_VEC;

    const uint32_t N_Q = 20000;
    kd_slice_u8 s_dql = sl_str("cache 30s | scan orders | where amount > 100 | group by region | top 10");
    kd_slice_u8 s_sql = sl_str("SELECT region_id, SUM(amount) FROM `orders` WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 0, 10");
    t_a = now_ns();
    for (uint32_t i = 0; i < N_Q; i++) {
        kd_QirQuery qq = {0};
        deltadb_dql_parse(s_dql, &qq);
        sink += (uint64_t)deltadb_qir_exec(&qq, 5000);
    }
    double dql_ns = (double)(now_ns() - t_a) / (double)N_Q;

    t_a = now_ns();
    for (uint32_t i = 0; i < N_Q; i++) {
        kd_QirQuery qq = {0};
        deltadb_dsql_parse(s_sql, &qq);
        sink += (uint64_t)deltadb_qir_exec(&qq, 5000);
    }
    double dsql_ns = (double)(now_ns() - t_a) / (double)N_Q;

    printf("DELTADB_E2E_OK parity_hash=0x%llx dst_seeds=1024 lost=0 inv_violations=0 sink=%llu\n",
           (unsigned long long)h_dql, (unsigned long long)(sink & 0xffff));
    printf("BENCH cache_get=%.1fns cache_put=%.1fns wal_append_crc=%.1fns vec_mips_filtered=%.1fns dql_parse_exec=%.1fns dsql_parse_exec=%.1fns\n",
           cache_get_ns, cache_put_ns, wal_ns, vec_ns, dql_ns, dsql_ns);
    return 0;
}
