# DeltaDB (`δDB`) MVP Verification Results

Verified independently against Kuda `0.6.0` (`ftlc 0.4.23`, `node v26.12.1`) with zero edits to the Kuda compiler checkout.

## Static Gates

- `kuda check`: `pkg=kudadb target=c23 pkgs=2 funcs=191 diags=0 merkle=sha256:3b2e559fe (19.69 ms)`
- `kuda lint --strict` (package): `files=10 errors=0 warnings=0 passed=true` (zero `KD7001`–`KD7004` Watch-Out violations, zero `memfs::` in `src/`)
- `kuda lint --strict tests/deltadb_verify.kd`: `files=1 errors=0 warnings=0 passed=true`
- `kuda build --target=wasm32`: **`36,647 B` raw / `15,359 B` gzip**, **`0` host imports** (`21.64 ms` compile)
- Native C23 E2E binary (`ftlc -std=gnu23 -O3 -mavx2 -mfma --facts`): **`88 KB` static ELF**, **`57/57` `kudadb_*` functions `allocates: null`** (`total_funcs=138`)
- Source hygiene scan across `src/`: **0 hits**

## Live End-to-End Parity (`C23 == WASM32 == DeltaQL == DeltaSQL`)

Both `tests/deltadb_e2e.c` (native C23) and `tests/deltadb_wasm.mjs` (freestanding 0-import WASM32 in Node `v26.12.1`, 14 linear memory pages) passed with exact parity:

- **Parity digest (`DeltaQL` == PG `DeltaSQL` == MySQL `DeltaSQL` == SQLite CTE `DeltaSQL`):**
  - Native C23: **`0x343ae976bc045e3`**
  - Freestanding WASM32: **`0x343ae976bc045e3`** (exact match)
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

## Single-Core Native Microbenchmarks (`ftlc -O3 -mavx2 -mfma`, `0` allocs)

| Operation | Latency |
| --- | ---: |
| `cache_get_valid` (hot hit) | `7.9 ns/op` |
| `cache_put` | `12.9 ns/op` |
| `vec_score_mips_filtered` (bitmap pre-filter) | `36.4 ns/op` |
| `dql_parse` + `qir_exec` (`DeltaQL`) | `151.4 ns/op` |
| `wire_wal_append` (80 B header + CRC-32C) | `305.3 ns/op` |
| `dsql_parse` + `qir_exec` (MySQL `DeltaSQL`) | `1,886.6 ns/op` |

## Honest Limits & Compiler Findings (Kuda `v0.6.0`)

- **C23 and freestanding WASM32 are fully verified; `emit/gopkg` Go compilation is currently blocked** by Kuda `v0.6.0` codegen gaps on generated array-to-slice conversions, void calls, synthesized `@fsm` return types, and `std::crypto` Go-backend linker references (`gopkg` emission itself succeeds with `21` asm kernels / `2,398 B` `.text`).
- **WASM32 linear memory:** hosts must grow memory to `14` pages before initializing DeltaDB's static `.bss` slabs.
- **MVP scope:** query execution runs over fixed-capacity in-memory slabs with seeded relational tables (`orders`, `customers`, `regions`, `products`, `payments`, `inventory`); live disk `io_uring`/NVMe persistence, network TCP listeners, TLS/AEAD envelope encryption, and S3 cold offload are designed in the architecture blueprint for subsequent waves.
- **Directory path:** created at `kudadb/` (`pkg kudadb`) with `DeltaDB` (`δDB`), `DeltaSQL` (`δSQL`), and `DeltaQL` branding; safe to rename directory to `deltadb/` if desired.
