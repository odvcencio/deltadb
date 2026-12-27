# DeltaDB (`δDB`)

A zero-GC, zero-dependency hybrid caching, ACID SQL, quantized vector search, and Raft-ready database written **100% in pure Kuda (`δ&` v0.10.0)** — **zero Go code, zero `go.mod`, zero external dependencies**.

`cmd/deltadbd` compiles directly to a **`196,800 B` (`192.2 KiB`)** statically linked x86-64 ELF (`--runtime=pthread`) or **`215,360 B` (`210.3 KiB`)** on default M:N work-stealing fibers (`ZERO DT_NEEDED`, `allocates: null` across all functions in the compiler receipt).

## Package Layout (Flat Kuda Packages)

| Package | Files | Responsibility |
| --- | --- | --- |
| `wire/` | `wire.kd`, `pgwire.kd`, `resp3.kd` | `@wire` framing (`PageHeader`, `WalHeader`, `RpcFrame`, `ManifestMeta`), CRC-32C Castagnoli, PGWire v3 `@fsm` framing & virtual `pg_catalog`, RESP3/RESP2 parser & encoder |
| `storage/` | `cache.kd`, `mvcc.kd`, `tables.kd`, `tx.kd`, `diskwal.kd` | 4-shard CLOCK/S3-FIFO cache, MVCC + Cahill SSI (`40001`), multi-table SQL slabs with open-addressed FNV-1a secondary indexes, inner/left joins, `EXPLAIN`, CRC-32C `TBS1` snapshots, and durable native `fs.*` WAL with atomic checkpoint compaction and snapshot installation |
| `sql/` | `qir.kd`, `deltaql.kd`, `deltasql.kd` | Shared typed query IR, cost-based join planner, `DeltaQL` pipelines, forgiving multi-dialect `DeltaSQL` with safety guardrails (`4001`–`4004`) |
| `vector/` | `vector.kd` | Packed 4-bit quantized true-MIPS vector slab (`std.turboquant`) with bitmap metadata pre-filtering and QJL sign dot |
| `raft/` | `repl.kd`, `net.kd` | 4-stage LSN replication invariants (`published_lsn <= replicated_lsn <= durable_lsn <= append_lsn`), stale-term fencing, and binary TCP RPC codec/handler over native `net.*` (`RequestVote`, `AppendEntries`, `AppendWalEntry`, `InstallSnapshot`) |
| `cmd/deltadbd/` | `main.kd` | Concurrent dual-protocol PGWire v3 + RESP3/RESP2 + Raft leader election/replication TCP server with CLI flags (`--pg`, `--resp`, `--data`, `--raft`, `--peers`, `--raft-id`, `--self-check`) |
| `deploy/` | `deltadb_cell.kd`, `deltadb-k8s.yaml`, `README.md` | Least-privilege `cells` / Kubernetes `CellPool` manifest emitted with `kuda k8s emit` |
| `tests/` | `e2e_live_test.py`, `deltadb_verify.kd`, `pure_tables_tx_test.kd`, `deltadb_e2e.c`, `deltadb_wasm.mjs` | Zero-Go live TCP E2E/crash/3-node Raft/benchmark suite, formal state-machine verification, crash/partition simulation, table/tx tests, and WASM32/C23 parity checks |

## Build & Run

```sh
kuda check ./cmd/deltadbd
kuda lint --strict ./wire ./storage ./sql ./vector ./raft ./cmd/deltadbd
kuda build --target c23 -o deltadbd ./cmd/deltadbd
./deltadbd --self-check --data /tmp/deltadb-sc
python3 tests/e2e_live_test.py --binary ./deltadbd --label fibers
./deltadbd --pg 127.0.0.1:5432 --resp 127.0.0.1:6379 --data ./deltadb-data
```

See [`RESULTS.md`](RESULTS.md) for measured binary sizes, compiler receipt proofs, live TCP verification, and current runtime notes. For deployment manifests, see [`deploy/README.md`](deploy/README.md).

*(The prior Go-hosted `v0.1.0` release remains tagged at `v0.1.0`.)*

## License

MIT — see [`LICENSE`](LICENSE).
