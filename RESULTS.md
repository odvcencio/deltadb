# DeltaDB (`δDB`) Verification Results (`v0.3.0`)

Verified on Linux x86-64 with `kuda 0.10.2 (Kuda δ& — Delta Andromedae)` (Linux `epoll` + `eventfd` M:N fiber netpoller), zero `.go` files, zero `go.mod`, zero `pub` keywords, zero `src/` directory, and zero `memfs` references in engine packages (`wire/`, `storage/`, `sql/`, `vector/`, `raft/`, `cmd/`).

## Static & Compiler Receipt Checks

- `kuda check ./cmd/deltadbd`: `pkg=deltadb.cmd.deltadbd target=c23 pkgs=7 funcs=495 diags=0`
- `kuda lint --strict wire storage sql vector raft cmd/deltadbd`: `files=16 errors=0 warnings=0 passed=true`
- `kuda build --no-cache --target c23 ./cmd/deltadbd` (default M:N fibers, `epoll` + `eventfd`): **`319,424 B` (`311.9 KiB`)**, **`614/614` functions `allocates: null`**, `ZERO DT_NEEDED`
- `kuda build --no-cache --target c23 --runtime=pthread ./cmd/deltadbd`: **`269,568 B` (`263.2 KiB`)**, **`588/588` functions `allocates: null`**, `ZERO DT_NEEDED`
- `--self-check` (separate clean `--data` directories): **`DELTADB_SELF_CHECK_OK`** on both runtimes (covers `2,500`-key capacity certification, `8,192`-row table capacity, expired-key reclamation at capacity, SQL undo, DML/join/expiry/prepared-statement checks, and RFC 4231 HMAC-SHA256 vectors)
- Stack-array audit: largest function-local array across engine packages is **`1,024 B`** (`cmd/deltadbd/main.kd:697`, well under the `32,768 B` fiber stack budget)

## Zero-Go Live E2E, Adversarial, 3-Node Raft & Benchmark Suite (`tests/e2e_live_test.py`)

Both default M:N fibers (`epoll` + `eventfd`) and `--runtime=pthread` passed **100%** of:

- **Startup refusals & WAL resync**: incompatible `v0.1.0` `checkpoint.snap` and WAL record format refusal, cluster-mode refusal on damaged WAL, standalone mid-log WAL corruption skip (`wal_corrupt_skipped=1`).
- **Authentication & Raft RPC MAC**: RESP3 `AUTH`/`-NOAUTH`/`-WRONGPASS`, PGWire cleartext password/`28P01`, `--password`, `DELTADB_PASSWORD`, `--raft-secret` override (including `80`-byte key), rejection of unsigned/truncated/forged/tampered Raft frames, and verified HMAC-SHA256 replies.
- **Standalone & crash recovery**: RESP3/RESP2 (`PING`, `GET`, `SET`, `DEL`, `INCR`, `INFO`, `SAVE`), PGWire v3 (`INNER JOIN`, `EXPLAIN`, oversized `2×8-col×32-row` `JOIN` returning `53100`), vector search (`VEC_UPSERT`, `VEC_SEARCH`), 2-client ACID SSI `40001` write-skew detection + `ROLLBACK`, `CHECKPOINT`/`SAVE` compaction (`1,594 B -> 0 B`), and `SIGKILL` recovery (`LSN 182`, `4` tables, `1` vector).
- **SQL DML & queries**: `UPDATE`/`DELETE` with escaped quotes, secondary-index consistency, primary-key rekeying + duplicate PK rejection (`23505`), `BEGIN`/`ROLLBACK` undo, `LEFT JOIN` with SQL `NULL`, numeric/text `ORDER BY [ASC|DESC]`, `LIMIT`, and `SIGKILL` persistence.
- **PGWire v3 extended queries**: `Parse`, `Bind`, `Describe` (`t`/`n`/`T`), `Execute` (including `max_rows=1` `PortalSuspended` `'s'` resume), `Close` (`3`), `Sync` (`Z`), SQL-injection-like quoted parameter escaping, invalid INT4 `22P02` error-skip-until-`Sync` (`'I'` and `'E'` inside `BEGIN`), and bounded 4-slot per-connection statement limit (`53100`).
- **Redis expiry & batching**: `SET ... EX|PX` (case-insensitive), `EXPIRE`, `PEXPIRE`, `TTL`/`PTTL` (`-2`/`-1`/`>0`), live expiration (`PX 250` -> absent from RESP3 and SQL `kv`), `INCR` preserving TTL, plain `SET` clearing TTL, `MGET` (up to `16` keys), and `SAVE` + `SIGKILL` persistence.
- **`36` simultaneous live clients**: `16` RESP3 + `20` PGWire connections held open behind a `36`-way barrier hammering concurrent reads/writes/counters (`conc_counter=160`) with zero drops, crashes, or canary traps, persisted cleanly across `SIGKILL`.
- **Adversarial Raft & consensus**: `raft_meta.dat` restart double-vote prevention (same term + different candidate denied `0` after `SIGKILL`, same candidate allowed `1`), corrupt `InstallSnapshot` rejection preserving live state & `durable_lsn`, 3-node TCP cluster election + `READONLY` follower enforcement + KV/SQL (`UPDATE`/`DELETE`/`ORDER BY`/`LIMIT`)/vector/Redis expiry (`PTTL > 60000`) replication + follower `SIGKILL` snapshot catch-up (`InstallSnapshot`, `base_lsn=15`) + leader failover + dead-leader uncommitted suffix discard (`no quorum`, `discard_me` absent) and rejoined old-leader convergence.

| Metric | Default M:N Fibers (`epoll`) | `--runtime=pthread` |
| --- | ---: | ---: |
| Static ELF size (`ZERO DT_NEEDED`) | **`319,424 B`** (`311.9 KiB`) | **`269,568 B`** (`263.2 KiB`) |
| Compiler receipt `allocates: null` | **`614/614`** | **`588/588`** |
| Peak RSS (`/usr/bin/time -v --self-check`) | `9,312 KiB` | `8,988 KiB` |
| RESP3 `GET` (sync client, `2,000` ops) | `9,763.2 ops/s` | `13,230.8 ops/s` |
| RESP3 durable `SET` (`fsync`, `100` ops) | `229.2 ops/s` | `267.4 ops/s` |
| PGWire indexed `SELECT` (`2` concurrent clients, `1,000` ops) | `12,013.2 ops/s` | `18,051.0 ops/s` |
| Simultaneous live clients (`16` RESP3 + `20` PGWire) | **`36` (`conc_counter=160`)** | **`36` (`conc_counter=160`)** |
| `CHECKPOINT` compaction | `1,594 B -> 0 B` | `1,594 B -> 0 B` |
| `SIGKILL` restart recovery | `LSN 182`, `4` tables, `1` vector | `LSN 182`, `4` tables, `1` vector |
| 3-node TCP Raft (`election -> snap -> failover`) | L1 (`t1`) -> snap `15->15` -> L2 (`t2`) | L1 (`t1`) -> snap `15->15` -> L2 (`t2`) |

## Test Harness Notes

- `tests/e2e_live_test.py` replaced `socket.recv(89, MSG_WAITALL)` with an explicit `recv` loop in `test_auth`, because timed Python sockets set `O_NONBLOCK` on Linux and can return a partial `56`- or `57`-byte segment before the remaining HMAC-SHA256 bytes arrive.
- `tests/e2e_live_test.py` polls follower `VEC_SEARCH` until `deadline` in `test_raft_cluster` instead of assuming vector replication finished immediately after the preceding SQL row became visible.

## Prior Releases

- The Go-hosted `v0.1.0` release remains tagged at `v0.1.0`.
