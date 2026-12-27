# DeltaDB (`δDB`) Verification Results (`v0.2.0`)

Verified on Linux x86-64 with Kuda `0.10.0` + `fix/deltadb-v0101` (`0608d67`), `ftlc 0.4.23`, zero `.go` files, zero `go.mod`, zero `pub` keywords, and zero `src/` directory.

## Static & Compiler Receipt Checks

- `kuda check ./cmd/deltadbd`: `pkg=deltadb.cmd.deltadbd target=c23 pkgs=7 funcs=397 diags=0`
- `kuda lint --strict ./wire ./storage ./sql ./vector ./raft ./cmd/deltadbd`: `15` files, `0` errors, `0` warnings, `passed=true`
- `kuda build --target c23 --runtime=pthread -o /tmp/deltadbd_pt ./cmd/deltadbd`: **`196,800 B` (`192.2 KiB`)**, `compile=193.71 ms`, **`allocates: null`** (`mir_opt=passes:2,folded:43`)
- `kuda build --target c23 -o /tmp/deltadbd_fib ./cmd/deltadbd` (default M:N fibers, `32,768 B` default fiber stack for `fs.*`/`net.*`): **`215,360 B` (`210.3 KiB`)**, `compile=236.93 ms`, **`allocates: null`** (`mir_opt=passes:2,folded:43`)
- `--self-check`: **`DELTADB_SELF_CHECK_OK`** (exit `0`)

## Zero-Go Live E2E, Crash Recovery, 3-Node Raft & Benchmark Suite (`tests/e2e_live_test.py`)

Both `--runtime=pthread` and default M:N fibers passed **100%** of standalone RESP3/RESP2, PGWire v3 (`INNER JOIN`, `EXPLAIN` for index scan & nested-loop join), vector search, concurrent 2-client ACID `BEGIN`/`COMMIT`/`ROLLBACK` + SSI `40001` write-skew detection, `CHECKPOINT` + `SAVE` compaction (`wal_bytes: 1,594 -> 0`), `SIGKILL` crash & restart recovery (`LSN 116`, `2` tables, `1` vector), and live 3-node TCP Raft cluster consensus (`RequestVote` leader election, follower `READONLY` enforcement, `AppendWalEntry` replication for KV/SQL/vector, follower `SIGKILL` + offline writes + `CHECKPOINT` + restart **`InstallSnapshot`** convergence, leader `SIGKILL` failover + new-term election + post-failover replication):

| Metric | `--runtime=pthread` | Default M:N Fibers (`0608d67`) |
| --- | ---: | ---: |
| Static ELF size (`ZERO DT_NEEDED`, `allocates: null`) | **`196,800 B`** (`192.2 KiB`) | **`215,360 B`** (`210.3 KiB`) |
| Compile time (`ftlc -O3`) | `193.71 ms` | `236.93 ms` |
| Peak RSS (`/usr/bin/time -v --self-check`) | **`192 KiB`** | **`520 KiB`** |
| RESP3 `GET` (sync client, `2,000` ops) | **`19,806.4 ops/s`** | `3,170.4 ops/s` |
| RESP3 durable `SET` (`fsync`, `100` ops) | **`297.9 ops/s`** | **`290.4 ops/s`** |
| PGWire indexed `SELECT` (`2` concurrent clients, `1,000` ops) | **`30,250.9 ops/s`** | `6,292.3 ops/s` |
| WAL compaction (`CHECKPOINT`) | `1,594 B -> 0 B` | `1,594 B -> 0 B` |
| `SIGKILL` restart recovery | `LSN 116`, `2` tables, `1` vector | `LSN 116`, `2` tables, `1` vector |
| 3-node TCP Raft (`election -> snap -> failover`) | L1 (t1) -> snap `9->10` -> L3 (t3) | L1 (t1) -> snap `9->10` -> L2 (t2) |

## Runtime & Compiler Notes

- **M:N fiber TCP poll latency**: `GET` (`3,170.4` vs `19,806.4 ops/s`) and `SELECT` (`6,292.3` vs `30,250.9 ops/s`) reflect Kuda's `250 µs` cooperative `kd_fiber_timeout` yield inside `kd_net_wait_fd`. Replacing timer-based polling with event-driven `epoll` / `io_uring` readiness closes that gap.
- **Tail `?` drop in `!void` functions (worked around in `raft/net.kd`)**: under Kuda `0.10.0` / `0608d67`, a final `callee()?` statement of type `!void` with no following statement is omitted in emitted C (`return (kd_res_void_i32){ .err = 0 }`). `raft/net.kd` checks explicit `.err` values in `RaftNetSendFrame`.
- **Prior `v0.10.0` workarounds retained**: explicit mutable pointer stores (`let p = x as *mut u64; p[0] = v`) in `storage/diskwal.kd` and `str.as_bytes(dir).len`.
- **Prior Go-hosted `v0.1.0` results**: preserved in git tag `v0.1.0`.
