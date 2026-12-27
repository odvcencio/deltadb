# DeltaDB (`δDB`)

A zero-GC, zero-dependency hybrid caching, ACID SQL, quantized vector search, and Raft-replicated database written **100% in pure Kuda (`δ&` v0.10.2)** — **zero Go code, zero `go.mod`, zero external dependencies**.

`cmd/deltadbd` compiles directly to a **`269,568 B` (`263.2 KiB`)** statically linked x86-64 ELF (`--runtime=pthread`, `588/588` `allocates: null`) or **`319,424 B` (`311.9 KiB`)** on default M:N work-stealing fibers with Linux `epoll` + `eventfd` (`614/614` `allocates: null`, `ZERO DT_NEEDED`).

## Highlights (`v0.3.0`)

- **Concurrency & Protocol Surface**: `36` simultaneous client workers (`16` RESP3 + `20` PGWire v3) backed by `40` SSI transaction slots; SQL `UPDATE`/`DELETE` with targeted undo and primary-key rekeying (`23505`), `LEFT JOIN` with SQL `NULL`, numeric/text `ORDER BY [ASC|DESC]`, and `LIMIT`; PGWire v3 extended-query prepared statements (`Parse`, `Bind`, `Describe`, `Execute` with `PortalSuspended`, `Close`, `Sync`) with `$1`..`$16` parameter substitution and bounded per-connection slots; persistent Redis key expiry (`SET ... EX|PX`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`) and `MGET` (up to `16` keys).

- **Consensus & Durability**: majority-quorum write confirmation (`>= N/2 + 1`), strict `(index, term)` conflict matching and uncommitted suffix truncation, atomic CRC-32C `raft_meta.dat` (`currentTerm`, `votedFor`), mid-log WAL corruption resync (`wal_corrupt_skipped` in standalone; fail-closed refusal in cluster mode), and fail-closed rejection of incompatible `v0.1.0` `checkpoint.snap` data directories.
- **Capacity & O(1) Writes**: open-addressing KV tombstone slot reclamation (`8,192` keys), `8,192` indexed SQL rows with free-list allocation and hashed primary-key lookup, and targeted undo replacing per-statement full-database snapshot copies.
- **Authentication**: optional `--password` / `DELTADB_PASSWORD` (`AUTH` / `-NOAUTH` / `-WRONGPASS` on RESP3, `AuthenticationCleartextPassword` / `28P01` on PGWire v3) and HMAC-SHA256 Raft RPC authentication (`--raft-secret`, falling back to `--password`) with constant-time comparison.

## Package Layout (Flat Kuda Packages)

| Package | Files | Responsibility |
| --- | --- | --- |
| `wire/` | `wire.kd`, `pgwire.kd`, `resp3.kd` | `@wire` framing (`PageHeader`, `WalHeader`, `RpcFrame`, `ManifestMeta`), CRC-32C Castagnoli, PGWire v3 `@fsm` framing & virtual `pg_catalog`, RESP3/RESP2 parser & encoder |
| `storage/` | `cache.kd`, `mvcc.kd`, `tables.kd`, `tx.kd`, `diskwal.kd` | 4-shard CLOCK/S3-FIFO cache, MVCC + Cahill SSI (`40001`), multi-table SQL slabs (`8,192` rows, open-addressed FNV-1a secondary indexes, inner/left joins, `EXPLAIN`, CRC-32C `TBS1` snapshots), and durable native `fs.*` WAL with mid-log resync, truncation, atomic checkpoint compaction, and snapshot installation |
| `sql/` | `qir.kd`, `deltaql.kd`, `deltasql.kd` | Shared typed query IR, cost-based join planner, `DeltaQL` pipelines, forgiving multi-dialect `DeltaSQL` with safety guardrails (`4001`–`4004`) |
| `vector/` | `vector.kd` | Packed 4-bit quantized true-MIPS vector slab (`std.turboquant`) with bitmap metadata pre-filtering and QJL sign dot |
| `raft/` | `repl.kd`, `net.kd` | 4-stage LSN replication invariants (`published_lsn <= replicated_lsn <= durable_lsn <= append_lsn`), stale-term fencing, and authenticated binary TCP RPC codec/handler over native `net.*` (`RequestVote`, `AppendEntries`, `AppendWalEntry`, `InstallSnapshot`) |
| `cmd/deltadbd/` | `main.kd`, `extended.kd` | Concurrent dual-protocol PGWire v3 (simple + extended prepared queries) + RESP3/RESP2 (incl. expiry & `MGET`) + Raft leader election/replication TCP server (`36` client workers: `16` RESP3 + `20` PGWire) with CLI flags (`--pg`, `--resp`, `--data`, `--raft`, `--peers`, `--raft-id`, `--password`, `--raft-secret`, `--self-check`) |
| `deploy/` | `deltadb_cell.kd`, `deltadb-k8s.yaml`, `README.md` | Hardened `cells` / Kubernetes `CellPool` manifest (`v0.3.0`, ports `5432`/`6379`/`7100`, `readOnlyRootFilesystem: true`, `/data` volume, probes) plus 3-node Raft `--peers` `StatefulSet` deployment guide |
| `tests/` | `e2e_live_test.py`, `deltadb_verify.kd`, `pure_tables_tx_test.kd`, `deltadb_e2e.c`, `deltadb_wasm.mjs` | Zero-Go live TCP E2E/crash/3-node Raft/benchmark suite, formal state-machine verification, crash/partition simulation, table/tx tests, and WASM32/C23 parity checks |

## Build & Run

```sh
kuda check ./cmd/deltadbd
kuda lint --strict ./wire ./storage ./sql ./vector ./raft ./cmd/deltadbd
kuda build --target c23 -o deltadbd ./cmd/deltadbd
./deltadbd --self-check --data /tmp/deltadb-sc
python3 tests/e2e_live_test.py --binary ./deltadbd --label fibers
./deltadbd --pg 127.0.0.1:5432 --resp 127.0.0.1:6379 --data ./deltadb-data --password "$DELTADB_PASSWORD"
```

See [`RESULTS.md`](RESULTS.md) for measured binary sizes, compiler receipt proofs, live TCP verification, and current runtime notes. For deployment manifests, see [`deploy/README.md`](deploy/README.md).

*(The prior Go-hosted `v0.1.0` release remains tagged at `v0.1.0`.)*

## License

MIT — see [`LICENSE`](LICENSE).
