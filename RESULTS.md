# DeltaDB (`δDB`) MVP Verification Results

Verified independently against Kuda `0.6.0` (`ftlc 0.4.23`, `node v26.12.1`) with zero edits to the Kuda compiler checkout.

## Static Gates

- `kuda check`: `pkg=kudadb target=c23 pkgs=2 funcs=191 diags=0 merkle=sha256:3b2e559fe (19.69 ms)`
- `kuda lint --strict` (package): `files=10 errors=0 warnings=0 passed=true` (zero `KD7001`–`KD7004` Watch-Out violations, zero `memfs::` in `src/`)
- `kuda lint --strict tests/deltadb_verify.kd`: `files=1 errors=0 warnings=0 passed=true`
- `kuda build --target=wasm32`: **`36,647 B` raw / `15,359 B` gzip**, **`0` host imports** (`21.64 ms` compile)
- `kuda build --target=gopkg`: **`31` Plan 9 `.s` AVX2 kernels (`3,368 B` `.text`)**, `472,723 B` total (`182.86 ms` compile); passes `CGO_ENABLED=0 go vet .`, `go test` (`ftlc-amd64-plan9-asm`), and `go test -race -tags purego` (`mir-purego`)
- Native C23 E2E binary (`ftlc -std=gnu23 -O3 -mavx2 -mfma --facts`): **`88 KB` static ELF**, **`57/57` `kudadb_*` functions `allocates: null`** (`total_funcs=138`)
- Source hygiene scan across `src/`: **0 hits**

## Live 3-Target End-to-End Parity (`C23 == WASM32 == GoPkg == DeltaQL == DeltaSQL`)

All three targets — `tests/deltadb_e2e.c` (native C23), `tests/deltadb_wasm.mjs` (freestanding 0-import WASM32 in Node `v26.12.1`, 14 linear memory pages), and `tests/deltadb_gopkg_test.go` (`CGO_ENABLED=0` `ftlc-amd64-plan9-asm` AND `-race -tags purego` `mir-purego`) — passed with exact parity:

- **Parity digest (`DeltaQL` == PG `DeltaSQL` == MySQL `DeltaSQL` == SQLite CTE `DeltaSQL`):**
  - Native C23: **`0x343ae976bc045e3`**
  - Freestanding WASM32: **`0x343ae976bc045e3`** (exact match)
  - `CGO_ENABLED=0` GoPkg (`ftlc-amd64-plan9-asm`): **`0x343ae976bc045e3`** (exact match, `0.002s`)
  - `-race -tags purego` GoPkg (`mir-purego`): **`0x343ae976bc045e3`** (exact match, `1.010s`)
- **Wire & Durability:** `PageHeader` (64 B), `WalHeader` (80 B `0x4357`), `RpcFrame` (32 B), `ReplFrame` (80 B), `ManifestMeta` (48 B) `_Static_assert`-verified; CRC-32C corruption rejected; torn-write WAL recovery recovered exact prefix `3/5` records; manifest lock rejected schema/dim/provider mismatches.
- **Coherent Cache:** cache hit, TTL expiration, and commit-LSN invalidation (`0` stale reads after commit).
- **ACID MVCC + Cahill SSI:** classic write-skew anomaly (`T1` reads `{1,2}` writes `1`; `T2` reads `{1,2}` writes `2`) aborted one transaction (`c1=0 c2=2 aborts=1 final_sum=100`); HLC `AS OF` time-travel read returned prior value `100`; `mvcc_demo_linear_fsm()` passed.
- **Vector true-MIPS:** pushed-down bitmap metadata pre-filter (`required_mask=0x2`) matched exact ID `20` before scoring (`0` allocs).
- **Pre-v1 Primitive #1 — WAL/Raft 4-Stage LSNs (`src/repl.kd`):** verified `published_lsn <= replicated_lsn <= durable_lsn <= append_lsn`; stale term rejected (`-1`, `stale_rejects=1`); partitioned peer ignored (`-2`); 3/5 quorum median advanced `replicated`/`published` from `1 -> 2`; follower CRC-32C catch-up verified.
- **Pre-v1 Primitive #2 — Cost-Based 3–6 Table Join Planner (`src/qir.kd`):** `covering_mask=0x7` emitted `OP_COVERING_SCAN` (`2`) + `OP_HASH_JOIN` (`4`); `min_rows=8` chose `OP_NESTED_LOOP` (`6`); `sorted_mask=0xf` chose `OP_MERGE_JOIN` (`5`); 6-table unsorted chose `OP_HASH_JOIN` (`4`).
- **DeltaSQL Hints & Guardrails:** all 10 `HINT_*` flags verified (`BACKTICK_QUOTE`, `BRACKET_QUOTE`, `DOUBLE_QUOTE`, `TRAILING_COMMA`, `MYSQL_LIMIT`, `MYSQL_UPSERT`, `SQLITE_REPLACE`, `ILIKE_LOWER`, `CTE_INLINE`, `PG_RETURNING`); all 4 hard-fail guardrails rejected (`ERR_SQLI_MULTISTMT=4001`, `ERR_PRECISION_LOSS=4002`, `ERR_AMBIGUOUS_JOIN=4003`, `ERR_DURABILITY_DOWNGRADE=4004`).
- **Pre-v1 Primitive #3 — `pg_catalog` + PGWire v3 `@fsm` + RESP3:** 11 catalog entries (`pg_class=1259`, `pg_attribute=1249`, `pg_namespace=2615`, `pg_type=1247`, `pg_index=2610`, plus 6 user tables); legal/illegal `@fsm` transitions enforced; `Z`/`C`/`T`/`D` framing verified; RESP3 inline + array `PING`/`GET`/`SET`/`DEL`/`EXPIRE` verified.

## Formal Verification & 1,024-Seed DST

- `tests/deltadb_e2e.c` **1,024-seed crash/torn-write/partition/stale-term/reorder DST:** `lost=0`, `inv_violations=0`.
- `kuda verify --include-tests --emit-lean --emit-tla --mermaid-out tests/deltadb_verify.kd`:
  - `4 passed, 0 failed (12.92ms)`, `ledger: static_proven=9 unproven=4 states=0 lasso_violations=0`
  - `TxState`: `verified=true states=4 edges=4 unreachable=[] dead_ends=[] trap_sccs=[] liveness=proved`
  - `PgWireState`: `verified=true states=7 edges=18 unreachable=[] dead_ends=[] trap_sccs=[] liveness=proved`
  - Emitted TLC-ready `.tla`/`.cfg`, Lean 4 `.lean`, and Mermaid `.mmd` artifacts.
- `kuda test --sim --runs 1024 --seed 1 --faults crash,drop,reorder,latency,skew tests/deltadb_verify.kd`:
  - **`PASSED runs=1024 crashes=0 drops=0 reorders=0 dups=0 duration=64.802µs`**

## Single-Core Benchmarks (`Intel(R) Core(TM) Ultra 9 285`, `0` allocs)

| Operation | Native C23 (`ftlc -O3`) | `CGO_ENABLED=0` GoPkg (`.s` AVX2) |
| --- | ---: | ---: |
| `cache_get_valid` (hot hit) | `7.9 ns/op` | `13.41 ns/op` (`0 B/op`, `0 allocs/op`) |
| `cache_put` | `12.9 ns/op` | — |
| `vec_score_mips_filtered` (bitmap pre-filter) | `36.4 ns/op` | — |
| `dql_parse` + `qir_exec` (`DeltaQL`) | `151.4 ns/op` | `289.2 ns/op` (`0 B/op`, `0 allocs/op`) |
| `wire_wal_append` (80 B header + CRC-32C) | `305.3 ns/op` | `1,521.0 ns/op` (`0 B/op`, `0 allocs/op`) |
| `dsql_parse` + `qir_exec` (MySQL `DeltaSQL`) | `1,886.6 ns/op` | — |

## Phase 2 Live Disk WAL, TCP PGWire/RESP3 Server & 3-Node TCP Raft

Verified with `GOWORK=off CGO_ENABLED=0 go vet ./...` (exit `0`), `GOWORK=off CGO_ENABLED=0 go build -o deltadbd ./cmd/deltadbd` (**`4,670,048 B`**, zero external Go deps), and `GOWORK=off go test -race -v -count=1 -timeout 180s ./...`:

| Package | Result | Runtime | Verified Scenarios |
| --- | --- | ---: | --- |
| `m31labs.dev/deltadb/wal` | **5/5 PASS** | `1.161s` | `TestWALRoundTrip`, `TestAppendRequiresSync`, `TestWALTailRecovery` (torn/payload/header), `TestCheckpointPITR`, `TestTruncateFrom` |
| `m31labs.dev/deltadb/raft` | **5/5 PASS** | `3.774s` | **`TestThreeNodeRaftFailoverZeroLoss`** (`1.35s`, real localhost TCP, `terms 1 to 2, 30/30 acknowledged values on all three nodes`), `3/3` `-count=3 -race` (`4.783s`), `TestRaftStaleTermRejection`, `TestRaftConflictRecovery`, `TestPipeRaftFailover`, `TestRaftNoQuorum` |
| `m31labs.dev/deltadb/server` | **2/2 PASS** | `2.389s` | **`TestPGWireAndRESP3LiveTCP`** (`0.09s`, 8 concurrent live TCP PGWire v3 + RESP3 clients), `TestPGWireAndRESP3OverPipe` (`1.29s`: `SSLRequest`, `SimpleQuery`, `ExtendedQuery`, `pg_catalog`, `DeltaQL == DeltaSQL`, SQLi guardrail, TTL, `INCR`, WAL reopen survival) |

## Phase 3 Live ACID/SSI, 3-Node Raft-Backed PGWire/RESP3 & Vector Search

Verified with `GOWORK=off CGO_ENABLED=0 go vet ./...` (exit `0`), `GOWORK=off CGO_ENABLED=0 go build -o deltadbd ./cmd/deltadbd` (**`5,411,886 B` / `5.2 MiB`**, zero external Go deps), and `GOWORK=off go test -race -v -count=1 ./...`:

| Package | Result | Runtime | Key Verified Scenarios |
| --- | --- | ---: | --- |
| `m31labs.dev/deltadb/wal` | **5/5 PASS** | `1.312s` | Round-trip, `AppendRequiresSync`, `WALTailRecovery` (torn/payload/header), `CheckpointPITR`, `TruncateFrom` |
| `m31labs.dev/deltadb/raft` | **5/5 PASS** | `3.844s` | **`TestThreeNodeRaftFailoverZeroLoss`** (`1.43s`, real localhost TCP, `terms 1 to 2, 30/30`), `StaleTermRejection`, `ConflictRecovery`, `PipeRaftFailover`, `NoQuorum`, `SetOnApply`/`IsLeader`/`PeerAddr`/`ProposeAt` |
| `m31labs.dev/deltadb/server` | **5/5 PASS** | `13.069s` | **`TestLiveACIDRollbackAndSSIWriteSkew40001`** (`0.06s`, `a=0 b=100 rolled=absent dropped=absent err=40001`), **`TestLiveVectorSearchAndRestartPersistence`** (`0.02s`, `top2=[303,101] filtered_out=202`), **`TestLiveClusterPGWireAndRESP3Failover`** (`10.70s`, `old_leader=3 new_leader=2 old_term=1 new_term=2 converged_nodes=3`, follower `25006` + `-READONLY` leader hints, zero SQL/Redis/vector data loss), `TestPGWireAndRESP3OverPipe` (`1.19s`), `TestPGWireAndRESP3LiveTCP` (`0.08s`) |

## Phase 3B Transactional SQL Tables, Indexes, Joins, `EXPLAIN`, Transactional Vectors & TCP Benchmarks

Verified with `GOWORK=off CGO_ENABLED=0 go vet ./...` (exit `0`), `GOWORK=off CGO_ENABLED=0 go build -o deltadbd ./cmd/deltadbd` (**`5,600,353 B` / `5.34 MiB`**, zero external Go deps), and `GOWORK=off go test -race -v -count=1 -timeout 240s ./...` (**`20/20 PASS`**, zero races, zero skips):

| Package | Result | Runtime | Key Verified Scenarios |
| --- | --- | ---: | --- |
| `m31labs.dev/deltadb/wal` | **5/5 PASS** | `1.147s` | Round-trip, `AppendRequiresSync`, `WALTailRecovery` (torn/payload/header), `CheckpointPITR`, `TruncateFrom` |
| `m31labs.dev/deltadb/raft` | **5/5 PASS** | `3.858s` | **`TestThreeNodeRaftFailoverZeroLoss`** (`1.53s`, `terms 1 to 2, 30/30`), `StaleTermRejection`, `ConflictRecovery`, `PipeRaftFailover` (`1.21s`), `NoQuorum` |
| `m31labs.dev/deltadb/server` | **10/10 PASS** | `13.949s` | All Phase 2/3 tests plus **`TestSQLTablesIndexesJoinsExplainAndCatalog`** (`0.07s`), **`TestSQLTablesExtendedDescribe`** (`0.02s`, OIDs `20`/`25`/`700`/`16`, zero WAL write on `Describe`), **`TestSQLTablesACIDRollbackSSIAndTransactionalVec`** (`0.05s`, rollback/SSI `40001`/phantom/tx `VEC_UPSERT`/disconnect cleanup), **`TestSQLTablesLiveRaftCluster`** (`0.64s`, real TCP 3-node leader kill + new leader + restarted old leader catch-up with 100% tables/indexes/rows/tx vectors), **`TestSQLTablesAtomicBatchApply`** (`0.02s`, client key isolation, idempotent replay, atomic invalid-batch rejection) |

### Live Localhost TCP Benchmarks (`GOMAXPROCS=1`, `benchtime=250ms`, `Intel(R) Core(TM) Ultra 9 285`)

Measured with `GOMAXPROCS=1 GOWORK=off go test -v -run='^$' -bench=BenchmarkDeltaDB -benchmem -benchtime=250ms ./server` (`2.298s`, persistent loopback TCP, complete request/response round-trip; `PG_TxBeginCommit` measures two round-trips):

| Benchmark | Ops/sec | Avg (`ns/op`) | `p50_ns` | `p99_ns` | `B/op` | `allocs/op` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `BenchmarkDeltaDB_RESP_GET` | `175,299` | `5,705` | `5,255` | `12,592` | `53` | `5` |
| `BenchmarkDeltaDB_RESP_SET_Durable` (`fsync`) | `310.6` | `3,219,555` | `3,104,298` | `4,410,264` | `320` | `7` |
| `BenchmarkDeltaDB_PG_SelectIndexed` (8 rows) | `77,505` | `12,902` | `11,595` | `30,523` | `3,168` | `113` |
| `BenchmarkDeltaDB_PG_SelectJoin` (2-table, 8 rows) | `36,511` | `27,389` | `22,991` | `131,703` | `13,185` | `224` |
| `BenchmarkDeltaDB_PG_TxBeginCommit` (2 RTT) | `79,240` | `12,620` | `11,490` | `30,906` | `272` | `25` |
| `BenchmarkDeltaDB_PG_VecSearch` (256 vecs, top 10) | `17,942` | `55,734` | `51,311` | `170,575` | `6,280` | `117` |

## Phase 3C Group-Commit WAL Durability, Online WAL Compaction & Live LSN Observability

Verified with `GOWORK=off CGO_ENABLED=0 go vet ./...` (exit `0`), `GOWORK=off CGO_ENABLED=0 go build -o deltadbd ./cmd/deltadbd` (**`5,766,062 B` / `5.50 MiB`**, zero external Go deps), and `GOWORK=off go test -race -v -count=1 -timeout 240s ./...` (**`27/27 PASS`**, zero races, zero skips):

| Package | Result | Runtime | Key Verified Scenarios |
| --- | --- | ---: | --- |
| `m31labs.dev/deltadb/wal` | **8/8 PASS** | `3.049s` | All Phase 2 tests plus **`TestGroupCommitDurabilityAndConcurrency`** (`320` durable records in **`20` group-commit batches**, `21` fsyncs incl. Open, `320/320` recovered), **`TestOnlineWALCompactionAndRestartRecovery`** (`1.81s`), `TestEnqueuedTruncationAndSyncFailure` (`0.01s`) |
| `m31labs.dev/deltadb/raft` | **5/5 PASS** | `3.699s` | **`TestThreeNodeRaftFailoverZeroLoss`** (`1.32s`, `terms 1 to 2, 30/30`), `StaleTermRejection`, `ConflictRecovery`, `PipeRaftFailover` (`1.26s`), `NoQuorum` |
| `m31labs.dev/deltadb/server` | **14/14 PASS** | `15.992s` | All Phase 2/3/3B tests plus **`TestOnlineWALCompactionAndRestartRecovery`** (`1.97s`, **`48,790 -> 0 B`** WAL at LSN `505`, all 550 keys + TTL + SQL table + `IndexScan` + vectors intact after reopen, `SAVE`/`BGSAVE`/`INFO`/`SHOW deltadb.status`), **`TestGroupCommitParallelServerWrites`** (`0.07s`, `160` writes in **`20` batches**, `21` fsyncs incl. Open), `TestParallelGeneratedPrimaryKeys` (`0.02s`), `TestConcurrentIncrementAndCheckpoint` (`0.07s`) |

### Live Localhost TCP Benchmarks (`GOMAXPROCS=4`, `benchtime=500ms`, `Intel(R) Core(TM) Ultra 9 285`)

Measured with `GOWORK=off go test -v -run='^$' -bench=BenchmarkDeltaDB -benchmem -benchtime=500ms ./server` (`6.353s`, persistent loopback TCP, complete request/response round-trip; `PG_TxBeginCommit` measures 2 RTT; parallel benchmarks use 16 concurrent TCP clients sharing group-commit `fsync`):

| Benchmark | Ops/sec | Avg (`ns/op`) | `p50_ns` | `p99_ns` | `B/op` | `allocs/op` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `BenchmarkDeltaDB_RESP_GET` | `198,245` | `5,044` | `4,544` | `13,040` | `53` | `5` |
| `BenchmarkDeltaDB_RESP_SET_Durable` (1 client, `fsync`) | `307.4` | `3,253,393` | `3,422,985` | `4,328,425` | `372` | `10` |
| **`BenchmarkDeltaDB_RESP_SET_Durable_Parallel` (16 clients)** | **`2,849`** (**`9.3×`**) | `350,948` | `5,233,068` | `7,618,064` | `378` | `11` |
| `BenchmarkDeltaDB_PG_SelectIndexed` (8 rows) | `90,088` | `11,100` | `9,261` | `58,159` | `3,214` | `113` |
| `BenchmarkDeltaDB_PG_SelectJoin` (2-table, 8 rows) | `43,246` | `23,123` | `18,025` | `140,318` | `13,392` | `224` |
| `BenchmarkDeltaDB_PG_TxBeginCommit` (2 RTT) | `98,066` | `10,197` | `9,162` | `28,383` | `272` | `25` |
| **`BenchmarkDeltaDB_PG_TxInsert_Durable_Parallel` (16 clients)** | **`3,073`** (**`10.0×`**) | `325,383` | `4,967,272` | `7,144,231` | `4,240` | `96` |
| `BenchmarkDeltaDB_PG_VecSearch` (256 vecs, top 10) | `20,368` | `49,097` | `44,515` | `152,765` | `6,360` | `117` |

*(Note: under `GOMAXPROCS=1` `benchtime=250ms`, single-client latencies were consistent (`RESP_GET` `204,100 ops/s`, `PG_TxBeginCommit` `100,148 ops/s`, `RESP_SET_Durable` `315.8 ops/s`), while the 16-client parallel durable benches yielded `322.5` / `316.1 ops/s` because a single `P` does not immediately fan out across concurrent `fsync` syscalls.)*

## Wave 21-DB Swift/Go Kuda Migration (`kuda 0.7.0`, `emit/gopkg` + `mir_opt`)

All `9` `src/*.kd` modules and `tests/deltadb_verify.kd` migrated cleanly to Wave 21 Swift/Go Kuda (`func`, unified `.`, `var`/`let` auto-zero-init, semicolon-free statements; `0` legacy `\bfn\b`, `::`, `let mut`, `= null`, or `as_bytes` hits) and rebuilt with Kuda `0.7.0` (`main @ e63426b`):

- `kuda check .`: `pkg=kudadb target=c23 pkgs=2 funcs=191 diags=0 merkle=sha256:096babb2e (25.93 ms)`
- `kuda lint --strict .`: `files=10 errors=0 warnings=0 passed=true`
- `kuda lint --strict tests/deltadb_verify.kd`: `files=1 errors=0 warnings=0 passed=true`
- `kuda verify --include-tests tests/deltadb_verify.kd`: `4 passed, 0 failed (11.88ms)`, `TxState` & `PgWireState` `all_verified=true`
- `kuda test --sim --runs 1024 --seed 1 --faults crash,drop,reorder,latency,skew tests/deltadb_verify.kd`: `PASSED runs=1024 crashes=0 drops=0 reorders=0 dups=0 duration=59.364µs`
- `kuda build --target=wasm32`: **`43,500 B` raw / `17,722 B` gzip (`0` imports, `14` pages, `22.93 ms`)**, `DELTADB_WASM_OK parity_hash=0x343ae976bc045e3`
- `kuda build --target=gopkg -o internal/engine .`: `mir_opt=passes:2,folded:11`, **`31` Plan 9 `.s` AVX2 kernels (`3,368 B` `.text`)**, `473,153 B` total (`148.09 ms`; SipHash key XORs folded to immediates in `kudadb_mir_purego.go`; `VecScoreMipsFiltered` remains on the pure-Go Typed MIR path; restored `package engine` header after emission)
- `GOWORK=off CGO_ENABLED=0 go vet ./...`: exit `0`
- `GOWORK=off CGO_ENABLED=0 go build ./cmd/deltadbd`: **`5,766,068 B` (`5.50 MiB`)**, zero external Go deps
- `GOWORK=off go test -race -count=1 -timeout 240s ./...`: **`27/27 PASS`** (`raft` `3.681s`, `server` `16.829s`, `wal` `3.011s`)

## Honest Limits & Notes

- **All 3 targets verified live:** Native C23 (`ftlc -O3`), freestanding 0-import WASM32 (Node), and `CGO_ENABLED=0` GoPkg (`ftlc-amd64-plan9-asm` + `-race -tags purego` `mir-purego`). (Initial `emit/gopkg` codegen issues on void calls, `[N]T -> []T` coercion, `!T` `@fsm` results, and non-PIC switch jump tables were fixed in Kuda `emit/gopkg`.)
- **Vector kernel backend note:** `server/` invokes `internal/engine.VecPut` and `internal/engine.VecScoreMipsFiltered` (`0` heap allocs on scoring, WAL-persisted + Raft-replicated across restart, transactional under `BEGIN`/`COMMIT`/`ROLLBACK` and SSI `40001`); in the current `internal/engine` build, `VecScoreMipsFiltered` dispatches through the generated pure-Go Typed MIR path rather than Plan 9 AVX2 `.s`.
- **SQL persistence scope:** User tables (`__tbl__`), secondary indexes (`__idx__`), rows (`__row__`), and transactional vectors (`__vec__`) persist through the same atomic `__txbatch__` WAL/Raft pipeline with deterministic secondary-index rebuild on reopen. Client RESP/KV keys sharing storage prefixes are isolated via `__user__:`.
- **Checkpoint scope:** Online WAL compaction (`CHECKPOINT`, `SAVE`, `BGSAVE`) runs on local-WAL standalone mode (`raft == nil`); Raft-managed nodes return an explicit unsupported error rather than truncating Raft's internal log. Local generated primary keys reserve IDs ahead of commit, so rolled-back transactions can leave ID gaps.
- **WASM32 linear memory:** hosts must grow memory to `14` pages before initializing DeltaDB's static `.bss` slabs.
- **Future phases:** AEAD envelope encryption at rest and S3 cold-tier offload.
- **Directory path:** created at `kudadb/` (`pkg kudadb`) with `DeltaDB` (`δDB`), `DeltaSQL` (`δSQL`), and `DeltaQL` branding; safe to rename directory to `deltadb/` if desired.
