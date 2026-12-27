import fs from "node:fs";

const wasmPath = process.argv[2] || "/tmp/deltadb_w2.wasm";
const bytes = fs.readFileSync(wasmPath);
const mod = new WebAssembly.Module(bytes);
const imports = WebAssembly.Module.imports(mod);
if (imports.length !== 0) {
  throw new Error(`expected 0 imports, got ${imports.length}`);
}

const inst = new WebAssembly.Instance(mod, {});
const ex = inst.exports;
const curPages = ex.memory.buffer.byteLength / 65536;
if (curPages < 14) {
  ex.memory.grow(14 - curPages);
}
const mem = new Uint8Array(ex.memory.buffer);
const dv = new DataView(ex.memory.buffer);
let cursor = 13 * 65536; // scratch page above static .bss slabs

function allocBytes(n) {
  const ptr = cursor;
  cursor = (cursor + n + 15) & ~15;
  return ptr;
}
function sliceArg(ptr, len) {
  return (BigInt(len) << 32n) | BigInt(ptr >>> 0);
}
function strArg(s) {
  const enc = Buffer.from(s, "utf8");
  const ptr = allocBytes(enc.length + 1);
  mem.set(enc, ptr);
  return sliceArg(ptr, enc.length);
}
function assert(cond, msg) {
  if (!cond) throw new Error(`WASM FAIL: ${msg}`);
}
function hashQirOut() {
  let h = 14695981039346656037n;
  const mask = (1n << 64n) - 1n;
  const n = ex.qir_out_count() >>> 0;
  for (let i = 0; i < n; i++) {
    h = ((h ^ BigInt.asUintN(64, ex.qir_out_id(i))) * 1099511628211n) & mask;
    h = ((h ^ BigInt.asUintN(64, ex.qir_out_val(i))) * 1099511628211n) & mask;
  }
  return h;
}

// 1. Manifest + WAL torn-write recovery
ex.wire_manifest_bind(0xfeedfacen);
assert(ex.wire_manifest_validate(1, 32, 0xfeedfacen) === 0, "valid manifest");
assert(ex.wire_manifest_validate(2, 32, 0xfeedfacen) !== 0, "schema mismatch");

ex.wire_wal_reset();
const plPtr = allocBytes(8);
for (let i = 0; i < 5; i++) {
  dv.setBigUint64(plPtr, 1000n + BigInt(i), true);
  assert(ex.wire_wal_append(1, BigInt(i + 1), 10n, 1n, 500n + BigInt(i), 7n, sliceArg(plPtr, 8)) > 0n, "wal_append");
}
ex.wire_wal_corrupt_byte(3 * 88 + 82);
assert(ex.wire_wal_recover() === 3, "torn-write prefix must be 3");

// 2. Cache hit + TTL + commit-LSN invalidation
ex.cache_reset();
ex.cache_put(1, 99n, 777n, 10n, 1000n, 500n);
assert(ex.cache_get_valid(1, 99n, 10n, 1200n) === 777n && ex.cache_last_hit() === 1, "cache hit");
ex.cache_get_valid(1, 99n, 10n, 1600n);
assert(ex.cache_last_hit() === 0, "cache ttl expire");
ex.cache_put(1, 99n, 888n, 12n, 2000n, 5000n);
ex.cache_invalidate_table(1, 15n);
ex.cache_get_valid(1, 99n, 15n, 2100n);
assert(ex.cache_last_hit() === 0, "cache invalidation");

// 3. MVCC + SSI write-skew + @fsm
ex.wire_wal_reset();
ex.cache_reset();
ex.mvcc_reset();
assert(ex.mvcc_demo_linear_fsm() === 0, "linear fsm demo");
const t0 = ex.mvcc_tx_begin(100n);
ex.mvcc_tx_put(t0, 1, 1n, 100n, 100n);
ex.mvcc_tx_put(t0, 1, 2n, 100n, 100n);
assert(ex.mvcc_tx_commit(t0, 100n) > 0n, "seed commit");
const t1 = ex.mvcc_tx_begin(105n);
const t2 = ex.mvcc_tx_begin(105n);
ex.mvcc_tx_get(t1, 1, 1n); ex.mvcc_tx_get(t1, 1, 2n);
ex.mvcc_tx_get(t2, 1, 1n); ex.mvcc_tx_get(t2, 1, 2n);
ex.mvcc_tx_put(t1, 1, 1n, 0n, 106n);
ex.mvcc_tx_put(t2, 1, 2n, 0n, 106n);
const c1 = ex.mvcc_tx_commit(t1, 107n);
const c2 = ex.mvcc_tx_commit(t2, 108n);
assert(((c1 === 0n) !== (c2 === 0n)) && ex.mvcc_aborts() === 1n, "SSI write-skew abort");
const fsum = ex.mvcc_get_as_of(1, 1n, 0xffffffffffffffffn) + ex.mvcc_get_as_of(1, 2n, 0xffffffffffffffffn);
assert(fsum === 100n, "write-skew sum == 100");

// 4. Replication 4-stage LSN + stale-term split-brain
ex.repl_reset(1n, 5n);
ex.repl_append(100n, 111n);
ex.repl_append(101n, 222n);
assert(ex.repl_ack_peer(1, 4n, 2n) === -1 && ex.repl_stale_rejects() === 1n, "stale term reject");
ex.repl_flush_durable(2n);
ex.repl_set_partition(2, 1);
assert(ex.repl_ack_peer(2, 5n, 2n) === -2, "partitioned peer ignored");
ex.repl_ack_peer(1, 5n, 1n);
ex.repl_ack_peer(3, 5n, 2n);
assert(ex.repl_replicated_lsn() === 1n && ex.repl_published_lsn() === 1n, "quorum=1");
ex.repl_ack_peer(1, 5n, 2n);
assert(ex.repl_replicated_lsn() === 2n && ex.repl_published_lsn() === 2n && ex.repl_invariants_ok() === 1, "quorum=2");

// 5. Join planner + DeltaQL == DeltaSQL parity + guardrails
ex.wire_wal_reset();
ex.cache_reset();
ex.mvcc_reset();
ex.qir_reset();
ex.qir_seed_demo();
assert(ex.qir_plan_joins(3, 0, 7, 100n, 1000n) === 4 && ex.qir_plan_op(0) === 2, "covering + hash");
assert(ex.qir_plan_joins(3, 0, 0, 8n, 100n) === 6, "nested loop");
assert(ex.qir_plan_joins(4, 0xf, 0, 500n, 5000n) === 5, "merge join");

const qPtr = allocBytes(128);
function runQ(fn, src) {
  mem.fill(0, qPtr, qPtr + 112);
  const rc = fn(strArg(src), qPtr);
  assert(rc === 0, `parse failed (${rc}): ${src}`);
  const rv = ex.qir_exec(qPtr, 5000n);
  return { rv, hash: hashQirOut(), hints: dv.getUint32(qPtr + 76, true) };
}
const dql = runQ(ex.dql_parse, "cache 30s | scan orders | where amount > 100 | group by region | top 10");
const pg  = runQ(ex.dsql_parse, 'SELECT region_id, SUM(amount) FROM "orders" WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 10 OFFSET 0');
const my  = runQ(ex.dsql_parse, "SELECT region_id, SUM(amount), FROM `orders` WHERE amount > 100 GROUP BY region_id ORDER BY amount DESC LIMIT 0, 10");
const sq  = runQ(ex.dsql_parse, "WITH r AS (SELECT region_id, SUM(amount) FROM [orders] WHERE amount > 100 GROUP BY region_id) SELECT region_id, SUM(amount) FROM r ORDER BY amount DESC LIMIT 10");
assert(dql.hash === pg.hash && dql.hash === my.hash && dql.hash === sq.hash, "DeltaQL != DeltaSQL parity");

// Guardrails
for (const [sql, code] of [
  ["SELECT id FROM orders; DROP TABLE orders", 4001],
  ["SELECT id FROM orders WHERE amount > 1.1234567", 4002],
  ["SELECT id FROM orders JOIN customers", 4003],
  ["PRAGMA synchronous = OFF", 4004],
]) {
  mem.fill(0, qPtr, qPtr + 112);
  assert(ex.dsql_parse(strArg(sql), qPtr) === code, `guardrail ${code} failed`);
}

// 6. pg_catalog + PGWire v3 FSM + RESP3
assert(ex.pgw_catalog_count() === 11 && ex.pgw_catalog_table_oid(strArg("pg_class")) === 1259, "pg_catalog");
assert(ex.pgw_step(0, 83) === 1 && ex.pgw_step(0, 69) === -1, "pgwire fsm");
assert(ex.resp_parse_cmd(strArg("*2\r\n$3\r\nGET\r\n$2\r\n42\r\n")) === 2, "RESP3 GET");

console.log(`DELTADB_WASM_OK bytes=${bytes.length} imports=0 pages=14 parity_hash=0x${dql.hash.toString(16)}`);
