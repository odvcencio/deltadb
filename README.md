# DeltaDB (`δDB`)

A zero-GC caching and ACID-compliant hybrid database written in pure **Kuda (`δ&` v0.8.0)**, featuring:

- **`DeltaQL`** — typed, composable pipeline query dialect (`cache 30s | scan orders | where amount > 100 | group by region | top 10`)
- **`DeltaSQL` (`δSQL`)** — forgiving multi-dialect SQL frontend accepting PostgreSQL, SQLite, and MySQL idioms with non-fatal `SQL_HINT_*` diagnostics and hard-fail safety guardrails
- **One shared Typed Query IR (`qir`)** with a cost-based 3–6 table join planner (`HashJoin`, `MergeJoin`, `NestedLoop`, `CoveringIndexScan`) and coherent cache/MVCC execution
- **WAL-streaming replication & Raft-ready 4-stage LSN separation** (`published_lsn <= replicated_lsn <= durable_lsn <= append_lsn`, stale-term fencing, partition handling, CRC-32C catch-up)
- **Minimal virtual `pg_catalog` + `@fsm`-verified PGWire v3 state machine** + lightweight **RESP3** cache command parser (`PING`, `GET`, `SET`, `DEL`, `EXPIRE`)
- **Minimal Plan 9 `cap DbTree at "/db/main"`** (`ctl`, `query`, `tx`, `stats`)

## Core Engine Layout (`src/`, `2,315` Pure-Kuda LOC)

| File | LOC | Responsibility |
| --- | ---: | --- |
| `src/wire.kd` | 325 | `@wire` `PageHeader` (64 B `KDB1`), `WalHeader` (80 B `0x4357`), `RpcFrame` (32 B), `ManifestMeta` (48 B), `cap DbTree`, CRC-32C WAL append & torn-write prefix recovery |
| `src/cache.kd` | 164 | 4-shard CLOCK/S3-FIFO hot cache (256 slots, zero allocs), SipHash keying, TTL expiration, per-table commit-LSN invalidation epochs |
| `src/mvcc.kd` | 316 | MVCC + Cahill SSI write-skew cycle abort, HLC `AS OF` time-travel, `@fsm` `TxState`, `linear struct TxHandle` with deterministic `drop()` |
| `src/vector.kd` | 82 | Packed 4-bit quantized true-MIPS vector slab (`std.turboquant` compatible) with pushed-down bitmap metadata pre-filtering & QJL sign dot |
| `src/repl.kd` | 176 | `@wire(size=80)` `ReplFrame`, 5-node quorum, `published <= replicated <= durable <= append` LSN invariants, stale-term split-brain rejection, CRC-32C follower catch-up |
| `src/pgwire.kd` | 182 | `@fsm` `PgWireState`, PGWire v3 framing (`Z`, `C`, `T`, `D`), minimal virtual `pg_catalog` (11 tables), RESP3 inline/array command parser |
| `src/qir.kd` | 533 | Unified Typed Query IR, `TableStats` selectivity histograms, cost-based 3–6 table join planner, zero-alloc executor over MVCC/cache/OLTP tables |
| `src/deltaql.kd` | 255 | Native `DeltaQL` pipeline parser lowering to `QirQuery` |
| `src/deltasql.kd` | 282 | Forgiving PG/SQLite/MySQL `DeltaSQL` parser lowering to `QirQuery` with `HINT_*` flags and `ERR_*` guardrails |

## Go Runtime, Server & Deployment (`github.com/odvcencio/deltadb`, zero external deps)

| Path | Responsibility |
| --- | --- |
| `internal/engine/` | Compiled `CGO_ENABLED=0` `emit/gopkg` package from `src/*.kd` (`31` Plan 9 `.s` AVX2 kernels, `3,368 B` `.text`, pure-Go `-race` twin) |
| `wal/diskwal.go` | Append-only disk WAL matching `src/wire.kd` 80-byte `WalHeader` (`0x4357`, CRC-32C Castagnoli), **group-commit `AppendDurableGrouped`/`EnqueueDurable`**, torn-tail truncation, **online `CompactCheckpoint` and `InstallSnapshot`**, `ReplayPITR` |
| `raft/cluster.go` | 3-node (general N-node) localhost TCP Raft cluster (`RequestVote`, `AppendEntries`, `InstallSnapshot`, snapshot compaction, catch-up, conflict truncation) enforcing `published <= replicated <= durable <= append` |
| `server/server.go`, `server/acid_raft_vec.go`, `server/sql_tables.go` | Concurrent dual-protocol TCP server: **PostgreSQL Wire Protocol v3** (transactional multi-table `CREATE TABLE`/`CREATE INDEX`/`INSERT`/`UPDATE`/`DELETE`/`SELECT` with chained `INNER`/`LEFT JOIN` + `EXPLAIN`, `CHECKPOINT`, `SHOW deltadb.status`, dynamic `pg_catalog`, true ACID `BEGIN`/`COMMIT`/`ROLLBACK` + MVCC/SSI `40001`, Raft leader hints `25006`, transactional `VEC_UPSERT` + `VEC_SEARCH`/`ORDER BY vec <=> [...]`, `DeltaQL`/`DeltaSQL`) + **Redis RESP3/RESP2** (`SAVE`, `BGSAVE`, `INFO`, `-READONLY` leader hints, cache + group-commit WAL/Raft) |
| `cmd/deltadbd/main.go` | Standalone `deltadbd` daemon (`--data-dir`, `--pg-addr`, `--resp-addr`, `--raft-id`, `--raft-addr`, `--peers`, `SIGINT`/`SIGTERM` graceful drain; `CGO_ENABLED=0` static binary) |
| `deploy/` | Least-privilege `cells` / Kubernetes `CellPool` manifest generated with `kuda k8s emit`, deployment guide, and live smoke test |

## Build & Verify

```sh
CGO_ENABLED=0 go build -o deltadbd ./cmd/deltadbd
CGO_ENABLED=0 go vet ./...
go test -race -count=1 ./...
go test -run='^$' -bench=BenchmarkDeltaDB -benchmem -benchtime=500ms ./server
```

See [`RESULTS.md`](RESULTS.md) for measured cross-target parity (`0x343ae976bc045e3`), formal state-machine verification, 1,024-seed simulation, Raft snapshot compaction, and live localhost TCP benchmark results. See [`deploy/README.md`](deploy/README.md) for standalone, 3-node Raft, and `cells`/`CellPool` deployment.

## License

MIT — see [`LICENSE`](LICENSE).
