# Changelog

All notable changes to DeltaDB are documented in this file.

## [0.1.0] - 2026-12-26

### Added

- Core DeltaDB engine (`src/*.kd`) written in pure Kuda (`δ&` v0.8.0 Swift/Go syntax), compiling with zero host imports to freestanding WASM32 (`43,500 B` raw / `17,722 B` gzip, `14` pages), native C23, and `CGO_ENABLED=0` Go package (`internal/engine`, `31` Plan 9 `.s` AVX2 kernels, `3,368 B` `.text`, zero external Go dependencies).
- Dual query dialects over one shared typed query IR (`qir`): `DeltaQL` pipelines and forgiving `DeltaSQL` (PostgreSQL, MySQL, and SQLite idioms with non-fatal hints and hard-fail guardrails for multi-statement injection, precision loss, ambiguous joins, and durability downgrades).
- Wire formats with CRC-32C Castagnoli validation (`PageHeader`, `WalHeader`, `RpcFrame`, `ReplFrame`, `ManifestMeta`), coherent 4-shard cache with TTL and commit-LSN invalidation, MVCC with Cahill SSI write-skew detection, HLC `AS OF` time-travel reads, and quantized true-MIPS vector scoring with bitmap metadata pre-filtering.
- Formal verification (`TxState` and `PgWireState` state machines, 1,024-seed crash/partition/reorder simulation) and cross-target parity checks (`0x343ae976bc045e3`).
- Group-commit append-only disk WAL (`wal`) with torn-tail recovery, atomic checkpoint compaction (`CompactCheckpoint`, `InstallSnapshot`), and live WAL statistics.
- Fixed-membership Raft cluster (`raft`) over localhost TCP with `RequestVote`, `AppendEntries`, `InstallSnapshot`, snapshot compaction, stale-term fencing, and leader failover maintaining `published_lsn <= replicated_lsn <= durable_lsn <= append_lsn`.
- Concurrent dual-protocol server (`server`, `cmd/deltadbd`) speaking PostgreSQL Wire Protocol v3 (`CREATE TABLE`, `CREATE INDEX`, `INSERT`, `UPDATE`, `DELETE`, chained `INNER`/`LEFT JOIN`, `EXPLAIN`, `BEGIN`/`COMMIT`/`ROLLBACK` with SSI `40001`, dynamic `pg_catalog`, `VEC_UPSERT`, `VEC_SEARCH`, `CHECKPOINT`, `SHOW deltadb.status`, Raft leader hints `25006`) and RESP3/RESP2 (`PING`, `GET`, `SET`, `DEL`, `EXPIRE`, `INCR`, `MGET`, `SAVE`, `BGSAVE`, `INFO`, `-READONLY` leader hints).
- Live localhost TCP benchmark suite (`server/bench_test.go`) including 16-client parallel group-commit durable write benchmarks.
- Least-privilege `cells` and Kubernetes `CellPool` deployment descriptors (`deploy/`).
