# DeltaDB (`δDB`) Verification Results (`v0.2.0`)

Verified on Linux x86-64 with Kuda `0.10.0` (`b1f46c2`), `ftlc 0.4.23`, zero `.go` files, zero `go.mod`, zero `pub` keywords, and zero `src/` directory.

## Static & Compiler Receipt Checks

- `kuda check ./cmd/deltadbd`: `pkg=deltadb.cmd.deltadbd target=c23 pkgs=7 funcs=387 diags=0`
- `kuda lint --strict` (all 5 core packages): `14` files, `0` errors, `0` warnings
- `kuda build --target c23 --runtime=pthread -o /tmp/deltadbd_pt ./cmd/deltadbd`:
  - **`176,896 B` (`172.7 KiB`)** statically linked x86-64 ELF (`ZERO DT_NEEDED`), `compile=176.31 ms`, **`allocates: null`** (`mir_opt=passes:2,folded:43`)
- `kuda build --target c23 -o /tmp/deltadbd ./cmd/deltadbd` (default M:N fibers):
  - **`192,832 B` (`188.3 KiB`)** statically linked x86-64 ELF (`ZERO DT_NEEDED`), `compile=195.35 ms`, **`allocates: null`**
- `/tmp/deltadbd --self-check --data /tmp/ddb_sc`: **`DELTADB_SELF_CHECK_OK`** (exit `0`)

## Live Localhost TCP Verification (`--runtime=pthread`, `176,896 B`)

Verified live across two server processes sharing one data directory (crash/stop + restart recovery):

- **RESP3/RESP2**: `PING` -> `+PONG`, `SET foo bar` -> `+OK`, `GET foo` -> `bar`, `INCR cnt` -> `:1`, `:2`, `INFO` -> `append_lsn:3 | durable_lsn:3 | wal_bytes:257 | fsync_count:3 | tables:0 | vectors:0`
- **PGWire v3**: `SSLRequest` -> `'N'`, `StartupMessage` -> `'Z' 'I'`, `SELECT version()` -> `DeltaDB 0.2.0 (pure Kuda)`, `SELECT v FROM kv WHERE k = 'foo'` -> `bar` (shared KV state with RESP3)
- **SQL DDL/DML & Index**: `CREATE TABLE users (id INT PRIMARY KEY, name TEXT)`, `CREATE INDEX idx_users_name ON users (name)`, `INSERT INTO users VALUES (1, 'Ada')`, `SELECT name FROM users WHERE name = 'Ada'` -> `Ada`
- **Checkpoint Compaction**: `CHECKPOINT` -> `wal_bytes: 0`, `append_lsn: 6`, `durable_lsn: 6`, `fsync_count: 9`, `tables: 1`
- **Vector Search**: `VEC_UPSERT(5, 1.0, 3, [10,...])` -> `VEC_SEARCH(1, 5, [1,...])` -> `[['5', '80.000000']]`
- **Transaction Rollback**: `BEGIN; SET rolled = 'nope'; ROLLBACK;` -> `SELECT v FROM kv WHERE k = 'rolled'` returned `[]`
- **Restart Durability (`lsn=8`)**: after `SET post_ckpt yes` + terminate + restart on the same directory (`['active.wal', 'checkpoint.ref', 'state.snap']`), `GET foo == bar`, `GET cnt == 2`, `GET post_ckpt == yes`, `SELECT name FROM users WHERE name = 'Ada' == Ada`, `VEC_SEARCH == [['5', '80.000000']]`, `SHOW deltadb.status` -> `{'append_lsn': '8', 'durable_lsn': '8', 'wal_bytes': '293', 'fsync_count': '1', 'tables': '1', 'vectors': '1'}`

## Open Runtime Notes

- **Default M:N fibers `CHECKPOINT` stack limit**: Kuda `0.10.0` defaults `FiberStackBytes` to `4,096 B`, while `emit/c23/net_fs_runtime.go` allocates a `4,096 B` C stack buffer for POSIX paths. Calling `CHECKPOINT` on a `4,096 B` fiber triggers `KD_FIBER_STACK_CANARY` (`exit 75`, `EOVERFLOW`). `--runtime=pthread` passes every live TCP and `CHECKPOINT` check cleanly until Kuda bumps the default fiber stack when `needDurableFS || needNetIO` is enabled.
- **Kuda `0.10.0` workarounds applied in `storage/diskwal.kd`**: explicit mutable pointer stores (`let p = x as *mut u64; p[0] = v`) instead of `(*x) = v`, and `str.as_bytes(dir).len` instead of `str.len(dir)`.
- **Raft outbound replication**: `cmd/deltadbd/main.kd` handles inbound Raft RPC frames (`RequestVote`, `AppendEntries`, `InstallSnapshot`) with stale-term fencing; outbound peer replication is follow-up work.
- **Prior Go-hosted `v0.1.0` results**: preserved in git tag `v0.1.0`.
