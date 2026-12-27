# Changelog

All notable changes to DeltaDB are documented in this file.

## [0.2.0] - 2026-12-26

### Changed

- Replaced the Go-hosted server, WAL, Raft, and generated engine layers with a **100% pure-Kuda (`δ&` v0.10.0)** codebase (zero `.go` files, zero `go.mod`, zero `go.sum`, zero `pub` keywords, pure Go capitalization visibility).
- Adopted Kuda's flat package layout: `wire/`, `storage/`, `sql/`, `vector/`, `raft/`, and `cmd/deltadbd/main.kd` (removed `src/`).

### Added

- Native durable disk WAL (`storage/diskwal.kd`) built directly on Kuda `fs.*` primitives with CRC-32C framing, crash tail trimming, and atomic `checkpoint.ref` snapshot compaction.
- Native RESP3/RESP2 parser and encoder (`wire/resp3.kd`) sharing live KV state with PGWire v3.
- Native Raft TCP binary RPC codec, leader election, replication, and snapshot installation (`raft/net.kd`, `cmd/deltadbd/main.kd`) over Kuda `net.*` primitives (`RequestVote`, `AppendEntries`, `AppendWalEntry`, `InstallSnapshot`).
- `INNER JOIN` + `EXPLAIN` join query support wired to `storage.TblSelectJoin` / `storage.TblExplainJoin`, plus `replicated_lsn`, `published_lsn`, `base_lsn`, `leader`, and `term` in `INFO` and `SHOW deltadb.status`.
- `storage.WalInstallSnapshot` and `storage.WalReadSeq` for atomic follower snapshot catch-up and sequential WAL replication.
- Zero-Go live E2E, crash-recovery, 3-node Raft cluster, and benchmark suite (`tests/e2e_live_test.py`).
- Standalone static `cmd/deltadbd/main.kd` (`197,568 B` `--runtime=pthread` / `344 KiB` peak RSS; `216,128 B` default M:N fibers / `192 KiB` peak RSS; `ZERO DT_NEEDED`, `allocates: null`) verified live against Kuda `fix/deltadb-v0101` (`7d4ed35`) across RESP3 (`25,773.4 ops/s` `GET`, `314.5 ops/s` durable `SET`), PGWire v3 (`27,965.9 ops/s` indexed `SELECT`, `INNER JOIN`, `EXPLAIN`, ACID SSI `40001`, oversized `JOIN` `53100` bounds guard), vector search (`NaN`/`+Inf` guard), `CHECKPOINT`/`SAVE` (`1,594 -> 0 B`), `SIGKILL` recovery (`LSN 182`, `4` tables, `1` vector), corrupt `InstallSnapshot` state-preservation guard, `.`/`..` WAL path rejection, and 3-node TCP Raft election + `InstallSnapshot` catch-up + leader failover.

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
