# DeltaDB (`δDB`) Verification Results (`v0.1.0`)

Verified against Kuda `0.8.0` (`node v26.12.1`) with zero external Go dependencies and zero `replace` directives in `go.mod`.

## Static Checks & Core Builds

- `kuda check .`: `pkg=deltadb target=c23 pkgs=2 funcs=191 diags=0 merkle=sha256:2d981e5ea`
- `kuda lint --strict .`: `files=11 errors=0 warnings=0 passed=true` (includes `deploy/deltadb_cell.kd`)
- `kuda lint --strict tests/deltadb_verify.kd`: `files=1 errors=0 warnings=0 passed=true`
- `kuda build --target=wasm32`: **`43,500 B` raw / `17,723 B` gzip**, **`0` host imports**, `14` linear memory pages (`41.26 ms` compile)
- `kuda build --target=gopkg -o internal/engine .`: `mir_opt=passes:2,folded:11`, **`31` Plan 9 `.s` AVX2 kernels (`3,368 B` `.text`)**, `472,150 B` total (`126.90 ms` compile)
- `CGO_ENABLED=0 go build ./cmd/deltadbd`: **`5,808,570 B` (`5.54 MiB`)** static binary, zero external Go deps
- `CGO_ENABLED=0 go vet ./...`: exit `0`

## Cross-Target Parity (`0x343ae976bc045e3`)

`DeltaQL`, PostgreSQL-style `DeltaSQL`, MySQL-style `DeltaSQL`, and SQLite CTE-style `DeltaSQL` produce the exact same digest across native C23, freestanding zero-import WASM32, and `CGO_ENABLED=0` GoPkg (`ftlc-amd64-plan9-asm` and `-race -tags purego`):

- Native C23: **`0x343ae976bc045e3`**
- Freestanding WASM32 (`tests/deltadb_wasm.mjs`, Node `v26.12.1`, 14 pages): **`0x343ae976bc045e3`** (`DELTADB_WASM_OK bytes=43500 imports=0`)
- `CGO_ENABLED=0` GoPkg (`ftlc-amd64-plan9-asm`): **`0x343ae976bc045e3`** (`0.002s`)
- `-race -tags purego` GoPkg (`mir-purego`): **`0x343ae976bc045e3`** (`1.010s`)

Verified core properties:

- **Wire & Durability:** `PageHeader` (64 B), `WalHeader` (80 B `0x4357`), `RpcFrame` (32 B), `ReplFrame` (80 B), `ManifestMeta` (48 B) verified; CRC-32C corruption rejected; torn-write WAL recovery recovered exact prefix `3/5` records; manifest lock rejected schema/dim/provider mismatches.
- **Coherent Cache:** cache hit, TTL expiration, and commit-LSN invalidation (`0` stale reads after commit).
- **ACID MVCC + Cahill SSI:** classic write-skew anomaly (`T1` reads `{1,2}` writes `1`; `T2` reads `{1,2}` writes `2`) aborted one transaction (`c1=0 c2=2 aborts=1 final_sum=100`); HLC `AS OF` time-travel read returned prior value `100`.
- **Vector true-MIPS:** pushed-down bitmap metadata pre-filter (`required_mask=0x2`) matched exact ID `20` before scoring.
- **Replication 4-Stage LSNs (`src/repl.kd`):** `published_lsn <= replicated_lsn <= durable_lsn <= append_lsn`; stale term rejected; partitioned peer ignored; quorum median advance and CRC-32C catch-up verified.
- **Cost-Based Join Planner (`src/qir.kd`):** covering index scan + `HashJoin`, `NestedLoop`, `MergeJoin`, and 6-table `HashJoin` verified.
- **DeltaSQL Hints & Guardrails:** all 10 `HINT_*` flags verified and all 4 hard-fail guardrails rejected (`ERR_SQLI_MULTISTMT=4001`, `ERR_PRECISION_LOSS=4002`, `ERR_AMBIGUOUS_JOIN=4003`, `ERR_DURABILITY_DOWNGRADE=4004`).
- **Protocols:** 11 virtual `pg_catalog` entries, legal/illegal PGWire v3 `@fsm` transitions, `Z`/`C`/`T`/`D` framing, and RESP3 inline/array command parsing verified.

## Formal Verification & Simulation

- `tests/deltadb_e2e.c` 1,024-seed crash/torn-write/partition/stale-term/reorder simulation: `lost=0`, `inv_violations=0`.
- `kuda verify --include-tests tests/deltadb_verify.kd`: `4 passed, 0 failed (12.54ms)`, `ledger: static_proven=9 unproven=4 states=0 lasso_violations=0`.
  - `TxState`: `verified=true states=4 edges=4 unreachable=[] dead_ends=[] trap_sccs=[] liveness=proved`
  - `PgWireState`: `verified=true states=7 edges=18 unreachable=[] dead_ends=[] trap_sccs=[] liveness=proved`
- `kuda test --sim --runs 1024 --seed 1 --faults crash,drop,reorder,latency,skew tests/deltadb_verify.kd`:
  - **`PASSED runs=1024 crashes=0 drops=0 reorders=0 dups=0 duration=95.915µs`**

## Go Runtime, Raft `InstallSnapshot`, SQL Engine & Deploy Suite (`-race`)

Verified with `GOWORK=off CGO_ENABLED=0 go vet ./...` (exit `0`) and `GOWORK=off go test -race -v -count=1 -timeout 240s ./...` (**`33/33 PASS`**, zero races, zero skips):

| Package | Result | Runtime | Key Verified Scenarios |
| --- | --- | ---: | --- |
| `github.com/odvcencio/deltadb/deploy` | **2/2 PASS** | `1.116s` | `TestDeltaDBK8sManifestLeastPrivilege` (`CellPool`, `runtimeClassName: cells`, `runAsNonRoot: true`, `capabilities.drop: ["ALL"]`, `NetworkPolicy`, `receipt-sha256`), `TestDeltaDBDLiveDeploySmoke` (`0.09s`, live TCP `PING`, `SELECT version()`, SQL DDL/DML, `VEC_UPSERT`/`VEC_SEARCH`, `CHECKPOINT`, `SHOW deltadb.status`) |
| `github.com/odvcencio/deltadb/wal` | **8/8 PASS** | `3.537s` | Round-trip, `AppendRequiresSync`, `WALTailRecovery` (torn/payload/header), `CheckpointPITR`, `TruncateFrom`, **`TestGroupCommitDurabilityAndConcurrency`** (`320` durable records in `20` group-commit batches, `21` fsyncs incl. Open), `TestOnlineWALCompactionAndRestartRecovery` (`1.89s`), `TestEnqueuedTruncationAndSyncFailure` (`0.01s`) |
| `github.com/odvcencio/deltadb/raft` | **7/7 PASS** | `7.850s` | **`TestThreeNodeRaftFailoverZeroLoss`** (`1.66s`, `terms 1 to 3, 30/30`), `StaleTermRejection`, `ConflictRecovery`, `PipeRaftFailover` (`1.40s`), `NoQuorum`, **`TestRaftPipeInstallSnapshotCatchup`** (`3.42s`, **`WAL bytes 11,784 -> 0, base 120`**), `TestRaftSnapshotSuffixRecovery/{matching,conflicting,published}` (`0.21s`) |
| `github.com/odvcencio/deltadb/server` | **16/16 PASS** | `24.399s` | Live ACID rollback + SSI `40001`, persistent transactional vector search, 3-node live TCP failover (`25006`/`-READONLY`), SQL tables/indexes/chained `INNER`/`LEFT JOIN`/`EXPLAIN`/Extended `Describe`/atomic batch apply, `TestOnlineWALCompactionAndRestartRecovery` (`2.02s`, `48,790 -> 0 B` at LSN `505`, 550 keys + TTL + SQL + `IndexScan` + vectors intact), `TestGroupCommitParallelServerWrites` (`160` writes in `20` batches), `TestParallelGeneratedPrimaryKeys`, `TestConcurrentIncrementAndCheckpoint`, **`TestRaftClusterSnapshotCompactionAndLaggingFollowerCatchup`** (`6.99s`, **`WAL bytes 71,503 -> 0` at LSN `302`**, stopped node 3 converged to 100% of 300 SQL/KV/vector records via `InstallSnapshot`), `TestRaftSnapshotAtomicRestore` (`1.16s`) |

## Benchmarks

### Single-Core Engine Microbenchmarks (`Intel(R) Core(TM) Ultra 9 285`, `0` allocs)

| Operation | Native C23 (`ftlc -O3`) | `CGO_ENABLED=0` GoPkg (`.s` AVX2) |
| --- | ---: | ---: |
| `cache_get_valid` (hot hit) | `7.9 ns/op` | `13.41 ns/op` (`0 B/op`, `0 allocs/op`) |
| `cache_put` | `12.9 ns/op` | — |
| `vec_score_mips_filtered` (bitmap pre-filter) | `36.4 ns/op` | — |
| `dql_parse` + `qir_exec` (`DeltaQL`) | `151.4 ns/op` | `289.2 ns/op` (`0 B/op`, `0 allocs/op`) |
| `wire_wal_append` (80 B header + CRC-32C) | `305.3 ns/op` | `1,521.0 ns/op` (`0 B/op`, `0 allocs/op`) |
| `dsql_parse` + `qir_exec` (MySQL `DeltaSQL`) | `1,886.6 ns/op` | — |

### Live Localhost TCP Server Benchmarks (`GOMAXPROCS=4`, `benchtime=500ms`, `Intel(R) Core(TM) Ultra 9 285`)

Measured with `GOWORK=off go test -v -run='^$' -bench=BenchmarkDeltaDB -benchmem -benchtime=500ms ./server` (persistent loopback TCP, full request/response round-trip; `PG_TxBeginCommit` measures 2 RTT; parallel benchmarks use 16 concurrent TCP clients sharing group-commit `fsync`):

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

*(Under `GOMAXPROCS=1` `benchtime=250ms`, single-client rates match closely while 16-client parallel durable benches report `322.5` / `316.1 ops/s` because one `P` does not immediately fan out across concurrent `fsync` syscalls.)*

## Scope & Implementation Notes

- **Vector kernel backend:** `server/` invokes `internal/engine.VecPut` and `internal/engine.VecScoreMipsFiltered` (WAL-persisted, Raft-replicated, and transactional under `BEGIN`/`COMMIT`/`ROLLBACK` and SSI `40001`); in the current `internal/engine` build, `VecScoreMipsFiltered` dispatches through the generated pure-Go Typed MIR path rather than Plan 9 AVX2 `.s`.
- **SQL & snapshot storage:** User tables (`__tbl__`), secondary indexes (`__idx__`), rows (`__row__`), and vectors (`__vec__`) persist through the atomic `__txbatch__` WAL/Raft pipeline with deterministic secondary-index rebuild on reopen and snapshot installation (`InstallSnapshot`). Client RESP/KV keys sharing internal storage prefixes are isolated via `__user__:`.
- **Generated primary keys:** Local generated integer primary keys reserve IDs ahead of commit, so rolled-back transactions may leave ID gaps.
- **WASM32 linear memory:** Hosts must grow memory to `14` pages before initializing DeltaDB's static `.bss` slabs.
- **Planned work:** AEAD envelope encryption at rest and S3 cold-tier offload.
