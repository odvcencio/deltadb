# DeltaDB (`δDB`) Verification Results (`v0.2.0`)

Verified on Linux x86-64 with Kuda `0.10.0` + `fix/deltadb-v0101` (`7d4ed35`), `ftlc 0.4.23`, zero `.go` files, zero `go.mod`, zero `pub` keywords, and zero `src/` directory.

## Static & Compiler Receipt Checks

- `kuda check ./cmd/deltadbd`: `pkg=deltadb.cmd.deltadbd target=c23 pkgs=7 funcs=397 diags=0`
- `kuda lint --strict wire storage sql vector raft cmd/deltadbd`: `15` files, `0` errors, `0` warnings, `passed=true`
- `kuda build --target c23 --runtime=pthread ./cmd/deltadbd`: **`197,568 B` (`192.9 KiB`)**, **`allocates: null`**, `ZERO DT_NEEDED`
- `kuda build --target c23 ./cmd/deltadbd` (default M:N fibers, `32,768 B` default fiber stack for `fs.*`/`net.*`): **`216,128 B` (`211.1 KiB`)**, **`allocates: null`**, `ZERO DT_NEEDED`
- `--self-check`: **`DELTADB_SELF_CHECK_OK`** (exit `0`)

## Zero-Go Live E2E, Crash Recovery, 3-Node Raft & Benchmark Suite (`tests/e2e_live_test.py`)

Both `--runtime=pthread` and default M:N fibers passed **100%** of standalone RESP3/RESP2, PGWire v3 (`INNER JOIN`, `EXPLAIN` for index scan & nested-loop join, oversized `2×8-col×32-row` `JOIN` returning `53100` while keeping the server alive), vector search (`NaN`/`+Inf`/overflow guarded), concurrent 2-client ACID `BEGIN`/`COMMIT`/`ROLLBACK` + SSI `40001` write-skew detection, `CHECKPOINT` + `SAVE` compaction (`wal_bytes: 1,594 -> 0`), `SIGKILL` crash & restart recovery (`LSN 182`, `4` tables, `1` vector), corrupt `InstallSnapshot` rejection (valid CRC-32C framing, corrupt `TBS1` trailer returning `0` with live state & `durable_lsn` preserved), and live 3-node TCP Raft cluster consensus (`RequestVote` leader election, follower `READONLY` enforcement, `AppendWalEntry` replication for KV/SQL/vector, follower `SIGKILL` + offline writes + `CHECKPOINT` + restart **`InstallSnapshot`** convergence, leader `SIGKILL` failover + new-term election + post-failover replication):

| Metric | `--runtime=pthread` | Default M:N Fibers (`7d4ed35`) |
| --- | ---: | ---: |
| Static ELF size (`ZERO DT_NEEDED`, `allocates: null`) | **`197,568 B`** (`192.9 KiB`) | **`216,128 B`** (`211.1 KiB`) |
| Peak RSS (`/usr/bin/time -v --self-check`) | `344 KiB` | **`192 KiB`** |
| RESP3 `GET` (sync client, `2,000` ops) | **`25,773.4 ops/s`** | `3,145.0 ops/s` |
| RESP3 durable `SET` (`fsync`, `100` ops) | **`314.5 ops/s`** | `265.2 ops/s` |
| PGWire indexed `SELECT` (`2` concurrent clients, `1,000` ops) | **`27,965.9 ops/s`** | `6,116.8 ops/s` |
| `CHECKPOINT` compaction | `1,594 B -> 0 B` | `1,594 B -> 0 B` |
| `SIGKILL` restart recovery | `LSN 182`, `4` tables, `1` vector | `LSN 182`, `4` tables, `1` vector |
| 3-node TCP Raft (`election -> snap -> failover`) | L1 (t1) -> snap `9->10` -> L2 (t2) | L1 (t1) -> snap `9->10` -> L2 (t2) |

## Runtime & Compiler Notes

- **M:N fiber TCP poll latency**: `GET` (`3,145.0` vs `25,773.4 ops/s`) and `SELECT` (`6,116.8` vs `27,965.9 ops/s`) reflect Kuda's `250 µs` cooperative `kd_fiber_timeout` yield inside `kd_net_wait_fd`. Replacing timer-based polling with event-driven `epoll` / `io_uring` readiness closes that gap.
- **Workarounds retained in `v0.2.0`**: explicit `.err` checks in `raft/net.kd` (`RaftNetSendFrame`), explicit mutable pointer stores (`let p = x as *mut u64; p[0] = v`) in `storage/diskwal.kd`, and `str.as_bytes(dir).len` (all three root causes are fixed on `fix/deltadb-v0101` @ `7d4ed35`).
- **Prior Go-hosted `v0.1.0` results**: preserved in git tag `v0.1.0`.
