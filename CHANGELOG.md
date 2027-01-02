# Changelog

All notable changes to DeltaDB are documented in this file.

## v0.10.0 (2027-01-01)

### Added

- **Independent Embedded Contexts (`#39`)**: moved mutable storage, search, and vector state out of global singletons into handle-scoped embedded engines (`embed/instance.kd`, `storage/*`, `search/*`, `vector/vector.kd`), allowing parallel independent stores with lease/epoch ownership guards and stale-handle rejection.
- **Committed Change Streams & Materialized Queries (`#39`)**: added `Subscribe`/`ReadChanges`, `SubscribeCommitted`/`ReadCommitted`, `CheckpointSince`, and `CheckpointAt` in `embed/changes.kd`, plus coalescing `WatchKey`/`WatchRows`/`WatchIndex`/`ReadQueries`/`Unwatch` projections in `embed/queries.kd` (including `QueryOwnerMatches` verification).
- **WAL Observer Notifications (`#39`)**: added `cmd/deltadbd/watch.kd` durable WAL observer subscriptions with coalesced group notifications, slow-listener resync isolation, and updated `tests/server.protocol` (`main.notifyWal`, `storage.TblSnapshotEncodeIn`).

### Fixed

- **Complete `CheckpointAt` Mutation Tracking (`#39`)**: added `ChangeLog.extraSeq`/`extraCommitted` and `noteCheckpointMutation()` across `CreateTable`, `AddCol`, `IndexDoc`, `IndexDocChecked`, `DeleteDoc`, and `PutVector` so intervening non-KV/non-row mutations fail `CheckpointAt` with `EmbedErr.Lagged`.
- **Thread-Safe CRC-32C Initialization (`#39`)**: replaced unsynchronized lazy `g_crc_ready` flag in `wire/wire.kd` with atomic `g_crc_state` (`0 -> 1 -> 2` CAS one-time init) for concurrent persistent checkpoints.
- **Oversized Watched Keys & Search Segment Cleanup (`#39`)**: conservatively bump `QueryValue.revision` when a dirty watched key overflows the 128-byte inline buffer; increment `seg_count` per mapped segment and close partial state on failed `SearchOpen`; preserve accumulated `walInterest` mask on malformed trailing group members; document session-scoped `code_mode` (`DSM1` manifest format unchanged).

### Verification

- Verified on Kuda `0.25.0`: `92/92` tests passing (`73/73` root packages, `19/19` `cmd/deltadbd`), `74/74` verify blocks PROVED, and `tests/server.protocol` verified (`70` protocols, `586` transitions, `3709` reachable states; `49113` schedules, `380538` enabled transitions).

## [0.9.0] - 2026-12-30

### Fixed

- **Search Flush/Compact Recursion & Durability (`#37`)**: extracted `searchCompactDiskOnly()` so `SearchFlush()` never recurses into `SearchCompact()`, preserves disk versions superseded by unflushed active replacements (`doc_on_disk` + `doc_superseded_by_act`), stages `segMapFile()` + manifest publication before clearing active state, never unlinks published segments on post-rename `sync_dir` failures, excludes pending replacement tombstones in `SearchSaveManifest()`, clears `doc_superseded_by_act` in `SearchDeleteDoc()`, and prunes obsolete tombstones before flushing in `SearchCompact()`.
- **Fail-Closed Capacity-Checked Indexing (`#37`)**: added `NormalizeUtf8Checked()` (`norm_buf` 65536 B), tri-state `triSeenInsert()` with generation wraparound, full LIFO rollback across all active-index capacities (preserving prior docs on failed updates), single reactive retry after flush+compact, `pwriteAll()` short-write checks, deferred fd/temp cleanup, and `SearchIndexDocChecked()` / `embed.IndexDocChecked()` preserving `SearchErr`/`Errno`.

### Changed

- **Manifest Capability Isolation (`#37`)**: added `cmd/deltadbd/kuda.toml` isolating daemon permissions (`/env:ro`, `/net/tcp:rw`, `/fs:rw`, `/clock:ro`, `/io/stdout:wo`, `/io/stderr:wo`) and removed unrecognized `/db/main:rw` and daemon-only `/io/stderr:wo` from root `kuda.toml`.
- **Go-Style Colocated Testing (`#37`)**: migrated legacy `tests/native_*` assertion dispatchers and `func main()` test files to 26 real colocated `*_test.kd` files across 8 packages (`kuda test ./...`: 62/62, `cmd/deltadbd`: 17/17, `66/66` verify blocks PROVED on Kuda v0.24.1).

## [0.8.1] - 2026-12-30

### Fixed

- Re-linked primary key index entries in `TblSetCell` so in-place primary key updates stay consistent (`#33`).
- Added `/io/stderr:wo` to `checkWideText` and refreshed Kuda `0.21.0` docs (`#34`).
- Updated `deltadbd` runtime version string to `DeltaDB 0.8.1 (pure Kuda)`.

## [0.8.0] - 2026-12-30

### Added

- **Standalone Search & Embedded API (`#31`):** added `deltadb.search` (Unicode, trigrams, NFA regex, phrases, BM25, highlights, LSM `mmap_ro` segments, and hybrid RRF), `deltadb.embed` local API, and server SQL search predicates with pure-Kuda search/embed test suites.
- **Wave 2 Engine & PG Compatibility (`#28`):** composite `PK`/`UNIQUE`/`FK`/`CHECK`, `ALTER`/`DROP`/`TRUNCATE`, `ON CONFLICT`, `RETURNING`, multi-window functions, CTEs, subqueries, FTS BM25, temporal `AS OF LSN`, live `TableStats`/`ANALYZE`, vectorized hash join, `GROUP BY`/`HAVING`, order-64 B+ tree for `O(log N + K)` range & `ORDER BY LIMIT` scans, and 131K-vector TurboQuant store.
- **Paged Group Commit & High Concurrency (`#26`, `#27`):** paged checkpoint format, shared durable commits for concurrent writers, 192 MiB configurable pages, 96 B inline cells, 32 MiB reclaimable blob slab, 16 KiB tx staging, and 116 concurrent workers (16 RESP + 100 PG) inside the linuxrt fiber limit.

### Performance

- **Wave 3 (`#29`):** non-blocking seqlock reads across `fsync()`, zero follower `writeSeq` churn, cached-int `GROUP BY`, row-bounded hash join, lock-free range fastread, inline `INSERT`, bulk history skip, dense ADC, top-16 weighted SWAR QJL pre-screen, and buffered `PgConn`.
- **Wave 4 (`#30`):** slice-by-4 CRC-32C, 4-way parallel `GROUP BY` (1.66 ms/1M rows), parallel vector search + lock-free `VEC_SEARCH`, and fast arithmetic `UPDATE`.

### Fixed

- Unindex prior empty-cell secondary index entries (`tbl_reindex(r, -1, true)`) inside `TblSetRowInline` before applying new row nulls/values.
- Updated `vector/vector.kd` import from `x.turboquant` to `std.sci as turboquant` for Kuda `0.21.0` compatibility.
- Updated `deltadbd` runtime version string to `DeltaDB 0.8.0 (pure Kuda)`.

## [0.7.0] - 2026-12-29

### Breaking Changes

- Servers write WAL kind 13 for new table writes (including inside transactions and SQL dump imports) and TBS1 snapshot version 3 when a snapshot holds SQL `NULL` values or explicit required non-key columns (#21). Older servers cannot read the new records or images; upgrade all replicas together before accepting writes. Existing empty-text cells are not converted to `NULL`, and historical WAL kind 7 and snapshot formats 1 and 2 continue to replay/decode.

### Added

- SQL `NULL` handling distinct from empty text across table storage, `IS NULL` / `IS NOT NULL`, equality, joins, sorting, required-column `NOT NULL` checks (`23502`), and PGWire extended-query prepared parameters (#21).
- Vectorized covering aggregates (`SUM` and `COUNT`) over compact visible projections (#13).
- Bounded WAL batch replication (`--raft-batch 1..64`, default `16`) with per-peer prefix backtracking, rotating snapshot transfer turns, and live catch-up metrics in `INFO` and `SHOW deltadb.status` (#14, #15, #19).
- Joint-consensus voter changes within a fixed 2-to-5-node roster via `--raft-voters` and `RAFT.VOTERS` (#17).
- Formal verification suites: `storage/raft_safety.kd` (58 invariants), `storage/raft_refinement.kd` (39 invariants), `storage/raft_progress.kd` (24 invariants), `storage/values.kd` (41 invariants), `tests/deltadb_verify.kd` (19 invariants), `tests/server.protocol` (47 handler functions), and native safety/history/schedule/liveness/power-cut tests (#16, #18, #19, #20, #21).

### Fixed

- Hardened Raft vote, commit, ballot-term (`lastLogTerm < term`), stale-suffix fencing, snapshot replacement, and election progress guarantees (#16, #18, #19).
- Settle replicated writes before reporting client success, reject legacy checkpoints unless absent, and replay SQL dump statements with recovery semantics (#20, #21).
- Stricter 64-bit WAL frame and snapshot size bounds (#21).

## Unreleased

### Changed

- Errors inside DeltaDB have names. Each package declares its own error type: `wire.FrameErr`, `raft.RpcErr`, `storage.WalErr` and `client.ClientErr`, and in `cmd/deltadbd` `StmtErr`, `DbErr`, `StartErr`, `LinkErr`, `CheckErr` and `ExtErr`. They replace 447 places that failed with a number. `queryError` and `pgMessage` turn a named error into a SQLSTATE, and `respRefused` and `respUnconfirmed` turn it into a RESP error text. The build needs a Kuda compiler with typed error results (Kuda pull request 199).
- The Kuda client returns `client.ClientErr` or an error number of the socket. A caller that compares `.err` with a number such as `23505` must match the variant instead. The compiler does not report the old comparison: it compiles and is never true.
- A `Bind` that asks for a binary format gets SQLSTATE `0A000` with the text `binary format is not supported`. It was `08P01`.
- `deltadbd` names the reason when it does not start, for example `--peers needs up to 4 host:port pairs, separated by commas`. A number appears only for an error of the operating system. The exit status is still 1.

### Fixed

- After a failed write to the log, the server answered later valid statements with `42601 invalid or unsupported statement`. It now answers `58030 storage failure`.

## [0.3.0] - 2026-12-26

### Added

- Expanded concurrency to `36` simultaneous client workers (`16` RESP3 + `20` PGWire v3) and `40` SSI transaction slots (`cmd/deltadbd/main.kd`, `storage/tx.kd`).
- Added SQL `UPDATE <table> SET <col>=<val> [WHERE <col>=<val>]` and `DELETE FROM <table> [WHERE <col>=<val>]` with targeted row-level before-image undo (`RowUndo`), primary-key rekeying (`23505` duplicate check), `LEFT JOIN` emitting SQL `NULL`, numeric/text `ORDER BY <col> [ASC|DESC]`, and `LIMIT <n>` (`storage/tables.kd`, `cmd/deltadbd/main.kd`).
- Added PGWire v3 extended-query prepared statements (`cmd/deltadbd/extended.kd`, `wire/pgwire.kd`): `Parse`, `Bind`, `Describe`, `Execute` (with `PortalSuspended` pagination), `Close`, and `Sync`, with `$1`..`$16` parameter substitution, `22P02` integer validation, error-skip-until-`Sync`, and bounded per-connection slots (`4` statements + `4` portals).
- Added persistent Redis expiry and batching (`wire/resp3.kd`, `cmd/deltadbd/main.kd`): `SET key val [EX sec | PX ms]`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, deterministic capacity-eviction batching, and `MGET` (up to `16` keys), replicated and persisted via WAL record kinds `10`/`11` and snapshot format `0x33564444`.
- Extended `tests/e2e_live_test.py` with `36`-client concurrent R/W hammer, SQL DML/`LEFT JOIN`/`ORDER BY`/`LIMIT`, PGWire extended-query protocol checks, live Redis expiry/`MGET`, Raft DML/expiry replication, and `raft_meta.dat` restart double-vote prevention.

### Changed

- Rebuilt and verified on `kuda 0.10.2` (Linux `epoll` + `eventfd` M:N fibers: `319,424 B`, `614/614` `allocates: null`, `9,312 KiB` peak RSS, `9,763.2 ops/s` `GET`, `12,013.2 ops/s` 2-client indexed `SELECT`, `229.2 ops/s` durable `SET`; `--runtime=pthread`: `269,568 B`, `588/588` `allocates: null`, `8,988 KiB` peak RSS, `13,230.8 ops/s` `GET`, `18,051.0 ops/s` 2-client indexed `SELECT`, `267.4 ops/s` durable `SET`).
- Fixed `tests/e2e_live_test.py` to loop `recv` for the `89`-byte HMAC-authenticated Raft reply on timed sockets (avoiding partial `MSG_WAITALL` reads) and wait for follower `VEC_SEARCH` convergence in `test_raft_cluster`.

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
