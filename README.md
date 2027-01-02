# DeltaDB (`δDB` — `v0.10.0`)

DeltaDB combines a key-value cache, SQL transactions, quantized vector search, full-text / trigram search, and Raft replication in pure Kuda (`0.21.0`). The server uses Kuda's standard library and has no external package dependencies.

The native Linux server uses five OS threads for its connection handlers and background work. Kuda schedules the fibers with `ppoll` and `eventfd`.

> **New in `v0.8.0`:** standalone `deltadb.search` (Unicode, trigrams, NFA regex, phrases, BM25, highlights, LSM `mmap_ro` segments, hybrid RRF), `deltadb.embed` local API, paged group commit, order-64 B+ tree range scans, Wave 2 PG compatibility (CTEs, subqueries, window functions, `ON CONFLICT`, `RETURNING`, `ALTER`/`DROP`/`TRUNCATE`, `AS OF LSN`), non-blocking seqlock reads, slice-by-4 CRC-32C, and 4-way parallel `GROUP BY` (1.66 ms/1M rows).

## Highlights

- **Concurrency & Protocol Surface**: `116` simultaneous client workers (`16` RESP3 + `100` PGWire v3) backed by `160` SSI transaction slots; SQL `UPDATE`/`DELETE` with targeted undo and primary-key rekeying (`23505`), `LEFT JOIN` with SQL `NULL`, numeric/text `ORDER BY [ASC|DESC]`, and `LIMIT`; PGWire v3 extended-query prepared statements (`Parse`, `Bind`, `Describe`, `Execute` with `PortalSuspended`, `Close`, `Sync`) with `$1`..`$16` parameter substitution and bounded per-connection slots; persistent Redis key expiry (`SET ... EX|PX`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`) and `MGET` (up to `16` keys).

- **Consensus & Durability**: majority-quorum write confirmation (`>= N/2 + 1`), strict `(index, term)` conflict matching and uncommitted suffix truncation, atomic CRC-32C `raft_meta.dat` (`currentTerm`, `votedFor`), mid-log WAL corruption resync (`wal_corrupt_skipped` in standalone; fail-closed refusal in cluster mode), and fail-closed rejection of incompatible `v0.1.0` `checkpoint.snap` data directories.
- **Capacity and durability**. DeltaDB holds up to 1,048,576 SQL rows across all tables, subject to the [page and text limits](#table-storage-limits), and 8,192 separate key-value entries. Concurrent writers can share one durable log entry.
- **Authentication**: optional `--password` / `DELTADB_PASSWORD` (`AUTH` / `-NOAUTH` / `-WRONGPASS` on RESP3, `AuthenticationCleartextPassword` / `28P01` on PGWire v3) and HMAC-SHA256 Raft RPC authentication (`--raft-secret`, falling back to `--password`) with constant-time comparison.

## Package Layout (Flat Kuda Packages)

| Package | Files | Responsibility |
| --- | --- | --- |
| `wire/` | `wire.kd`, `pgwire.kd`, `resp3.kd` | `@wire` framing (`PageHeader`, `WalHeader`, `RpcFrame`, `ManifestMeta`), CRC-32C Castagnoli via `std.crypto`, PGWire v3 `@fsm` framing & virtual `pg_catalog`, RESP3/RESP2 parser & encoder |
| `storage/` | `cache.kd`, `mvcc.kd`, `tables.kd`, `pages.kd`, `wide_index.kd`, `tx.kd`, `diskwal.kd`, `checkpoint_pages.kd` | 4-shard CLOCK/S3-FIFO cache, MVCC + Cahill SSI (`40001`), 8 KiB row pages (adaptive hash indexes, inner/left joins, `EXPLAIN`, CRC-32C `TBS1` snapshots), and durable native `fs.*` WAL with mid-log resync, truncation, atomic checkpoint compaction, and snapshot installation |
| `sql/` | `qir.kd`, `deltaql.kd`, `deltasql.kd` | Shared typed query IR, cost-based join planner, `DeltaQL` pipelines, forgiving multi-dialect `DeltaSQL` with safety guardrails (`4001`–`4004`) |
| `vector/` | `vector.kd` | Packed 4-bit quantized true-MIPS vector slab (`std.sci as turboquant`, up to `131,072` vectors) with bitmap metadata pre-filtering and QJL sign dot |
| `raft/` | `repl.kd`, `net.kd` | 4-stage LSN replication invariants (`published_lsn <= replicated_lsn <= durable_lsn <= append_lsn`), stale-term fencing, and authenticated binary TCP RPC codec/handler over native `net.*` (`RequestVote`, `AppendEntries`, `AppendWalEntry`, `InstallSnapshot`) |
| `cmd/deltadbd/` | `main.kd`, `group.kd`, `membership.kd`, `extended.kd` | Concurrent dual-protocol PGWire v3 (simple + extended prepared queries) + RESP3/RESP2 (incl. expiry & `MGET`) + Raft leader election/replication TCP server (`116` client workers: `16` RESP3 + `100` PGWire) with CLI flags (`--pg`, `--resp`, `--data`, `--raft`, `--peers`, `--raft-id`, `--raft-voters`, `--raft-batch`, `--page-budget-mb`, `--client-timeout-ms`, `--password`, `--raft-secret`, `--self-check`) |
| `deploy/` | `deltadb_cell.kd`, `deltadb-k8s.yaml`, `README.md` | Hardened `cells` / Kubernetes `CellPool` manifest (ports `5432`/`6379`/`7100`, `readOnlyRootFilesystem: true`, `/data` volume, probes) plus 3-node Raft `--peers` `StatefulSet` deployment guide |
| `search/` | `index.kd`, `regex.kd`, `segment.kd`, `trigram.kd`, `unicode.kd` | Standalone scalable search engine (`deltadb.search`: Unicode, trigrams, NFA regex, phrases, BM25, highlights, LSM `mmap_ro` segments, hybrid RRF) |
| `embed/` | `embed.kd`, `instance.kd`, `changes.kd`, `queries.kd` | Local embedded DeltaDB API (`deltadb.embed`) with SQL, KV, vector, and search predicates (`code_mode` is session-scoped and not persisted in `DSM1` `manifest.dsm`) |
| `tests/` | `native_wave2`, `native_power_disk`, `deltadb_verify.kd`, `deltadb_e2e.c`, `deltadb_wasm.mjs` | Live TCP wave2 & QEMU power-cut tools, formal state-machine verification, and WASM32/C23 parity checks |
| `bench/` | `search`, `aggregate`, `client`, `million`, `pipeline` | Standalone search/aggregate/PGWire/pipeline benchmark programs |

### Errors

Each package names its errors with an enum: `wire.FrameErr`, `raft.RpcErr`,
`storage.WalErr`, `client.ClientErr`, and the types at the top of
`cmd/deltadbd/main.kd` and `extended.kd`. A function that also calls the
operating system has `Errno` in its error set. The code of a named error changes
from build to build, so the server never stores or sends it. `queryError` and
`pgMessage` choose the SQLSTATE of a reply; `respRefused` and `respUnconfirmed`
choose the RESP error text. The table and transaction engines still return
negative codes.

## Bounded replica catch-up

### Live servers

Use `--client-timeout-ms 5000` to give each incoming frame and each
outgoing response buffer five seconds. The default is 60000 ms. The
range is 1 to 3600000 ms. PostgreSQL negotiation and login share one
read deadline. Fragments of a PostgreSQL message or RESP command do
not restart the timer. Idle clients disconnect and open transactions
roll back. This setting does not limit query execution or Raft RPCs.

Start a leader candidate with `--raft-batch 16` to send at most 16
consecutive WAL entries to each peer per round. The default is 16.
Each server accepts a limit from 1 through 64 and uses it when leading.
Use 1 for single-entry replication. A round sends at most one RPC per
peer. Peers with retained log entries and short probes go first. The
leader sends at most one full snapshot per round and rotates that
turn among lagging peers, even after a failed transfer.

The leader sends retained WAL frames in log order. The follower checks
every length, sequence, predecessor, term and checksum before it changes
the log. It skips an already matched prefix, protects committed entries,
and syncs all new frames together before replying. A conflicting suffix
requires a separate synced truncation. Only an acknowledgment of the
round's target index and term can count toward quorum.

A peer that rejects the batch opcode at the same previous index gets
single entries for the rest of the term. A shorter prefix hint can move
the next probe back. If the follower ran `SAVE` after a lost reply,
it can return its committed index and term. The leader checks that
position against its retained log, then probes again. A hint never
counts toward quorum. A timeout leaves the cursor unchanged.

Connections and individual write waits have a 200 ms limit. The whole
request has a single deadline, starting at 200 ms with an additional
100 ms per MB beyond 64 KiB. The sender caps this allowance at
224 MiB (23.68 seconds). The receiving server allows five seconds to
receive a frame. A slow link can still time out. After a lost reply
the leader probes the checkpoint index and term before resending it.
A successful probe confirms the prefix without counting a second
snapshot installation.

A rejected ballot preserves the election deadline.
A new leader writes a current-term no-op after the first term, even
when its own log is fully committed. This resolves an unpublished
suffix on a returning replica without waiting for another client
write. A heartbeat alone preserves the suffix. Use the published log
position to wait for replication, since elections and voter changes
can advance it without adding a key.

Read `INFO` over RESP or run `SHOW deltadb.status` over PostgreSQL.
The Raft counters cover all peers since server startup. Group counters
are local to the serving process and reset on restart.

| Metric | Meaning |
|---|---|
| `group_commits` | Successful commits shared by at least two requests |
| `group_writes` | Successful requests in those groups, counting one transaction as one request |
| `group_peak` | Largest number of successful requests in one shared commit |
| `table_pages` | Active 8 KiB row pages across all tables |
| `table_bytes` | Rounded live record bytes in those pages |
| `raft_batch_limit` | Maximum entries per peer per round |
| `raft_batch_peak` | Largest acknowledged entry count in one RPC |
| `raft_batch_yields` | Acknowledged entry batches that ended before the round target |
| `raft_entry_acks` | Entries acknowledged, including single entries and retries |
| `raft_snapshot_acks` | Acknowledged snapshot installations |
| `raft_backtracks` | Rejected prefix probes that moved the cursor back |

Build `deltadbd` as shown below, then run the local tests. Each live
test starts separate server processes with private data directories and
loopback TCP ports. The WAL test takes the path of a new directory.

```sh
python3 tests/live_catchup_test.py ./deltadbd --nodes 5 --entries 512 --budget 32
python3 tests/live_catchup_test.py ./deltadbd --snapshot --entries 256 --budget 8
python3 tests/live_catchup_test.py ./deltadbd --partial-vote --entries 128 --budget 4
python3 tests/live_catchup_test.py ./deltadbd --election
kuda test ./storage
```

### In-memory model

Use `raft.ReplCatchupBatch(peer, term, max_frames)` in the in-memory
five-node replication model. For example, this call checks at most
32 consecutive frames for peer slot 2.

```kuda
let step = raft.ReplCatchupBatch(2, term, 32)
if step.status == raft.CatchupStatus.More {
    println("peer matched {} of {}", step.matched, step.durable)
}
```

`copied` counts frames accepted by this call. `matched` is the peer's
position after the call, or zero for an invalid slot. `durable` is the
local flush position. Pass zero for `max_frames` to check availability
without validating frames or casting a vote.

| Status | Meaning |
|---|---|
| `Current` | The peer has all durable frames. |
| `More` | Another batch can check the remaining frames. |
| `NeedSnapshot` | The next frame predates the installed snapshot or has left the 256-frame ring. An unflushed append can reuse a slot. |
| `InvalidFrame` | A sequence, link or checksum failed. Only the valid prefix counts toward quorum. |
| `StaleTerm`, `FutureTerm`, `InvalidPeer`, `Partitioned` | The request cannot advance this peer. |

`ReplCatchupPeer` still returns the number copied in a full pass. Neither
call sends data over the network or installs a snapshot. Run
`kuda test ./raft` for damaged frames and deterministic five-node quorum checks.

Use a Kuda build with symbolic byte verification for
`kuda verify --json tests/deltadb_verify.kd`. Expect eight entries
in `verify_blocks`. The batch model checks that a cursor no greater
than the durable position advances by at most the remaining log and the
budget. Both positions span the full unsigned 64-bit range. The budget
is an unsigned 32-bit value. These assertions cover the arithmetic.
The live tests cover packet exchange and recovery. Run
`kuda test tests/deltadb_verify.kd` separately for wire sizes.

## Change voters on a fixed roster

Start a new cluster with two to five servers. Assign IDs from 1 through
the number of servers. Give each server the same `--raft-voters` list
and its own `--raft-id`. In `--peers`, list all other Raft addresses in
ascending ID order, skipping that server. For example, server 2 on a
five-server roster starts with these options.

```sh
./deltadbd --data ./data2 --raft-id 2 --raft 127.0.0.1:7202 \
  --pg 127.0.0.1:5202 --resp 127.0.0.1:6202 --raft-voters 1,2,3 \
  --peers 127.0.0.1:7201,127.0.0.1:7203,127.0.0.1:7204,127.0.0.1:7205
```

Set the same `DELTADB_PASSWORD` on every server before starting them.
The password also protects Raft messages unless you set `--raft-secret`.
Nodes 4 and 5 replicate data as learners. They can vote once a change
includes them. Connect to the leader using RESP and authenticate. Read
`INFO` and use the current `raft_config_lsn` as the first argument.

```text
RAFT.VOTERS 0 2,4,5
```

The first configuration index is zero. A successful response means the
joint entry has committed with separate majorities of both the old and
new sets. The leader then commits a final entry with the new voters.
If the new set excludes the leader, it steps down. Writes can pause
during the change. A timeout or a quorum error can leave a durable
proposal that later succeeds. Check the status before retrying.

| INFO field | Meaning |
| --- | --- |
| `raft_voters` | Committed voters as a bit mask. ID 1 uses bit 0. IDs 2, 4 and 5 give 26. |
| `raft_next_voters` | Second required electorate during joint consensus, otherwise zero |
| `raft_config_lsn` | Latest committed configuration index |
| `raft_effective_lsn` | Latest local configuration index, including a pending entry |

Wait for the desired mask, a zero next mask and matching configuration
indices on every server before starting the next change. Keep the
original bootstrap flags across restarts. DeltaDB stores each server's
identity, roster size and initial voters in `raft_roster.dat`. The WAL
and snapshots carry the subsequent changes. Preserve the whole data
directory. Use new data directories for this mode. A cluster started
without `--raft-voters` keeps its existing wire and storage formats.
This command changes voting rights within the roster. It cannot add an
address or migrate an existing fixed-membership directory.

## Use two embedded stores

Use `embed.TryOpenMemory()` or `embed.Open(dir)` and keep each returned
handle with its own data. The native build reserves two independent engines
because the tables, indexes and search buffers have fixed capacities. An
operation holds a lease on its engine. Independent handles can run in parallel.
Closing a handle invalidates copies of that handle, including saved cursors.

```kuda
var a = embed.TryOpenMemory()?
defer embed.Close(&mut a)
var b = embed.TryOpenMemory()?
defer embed.Close(&mut b)
var cursor = a.Subscribe()?
embed.Put(&mut a, b"color", b"red")?
embed.Put(&mut b, b"color", b"blue")?
var batch: [8]embed.Change
let n = a.ReadChanges(&cursor, batch[..])?
// The batch contains one set for "color" with the value "red".
// Advance only after the consumer accepts that batch.
if n > 0 { cursor.seq = batch[n - 1].seq }
```

Use `db.Read`, `db.FindTable`, `db.GetCell`, `db.Search` and
`db.SearchVector` for reads. Handle-free embedded reads work only with
the default engine open by itself. Direct calls to standalone
`storage`, `search` and `vector` functions use the default engine.
Keep those calls out of an embedded process. `OpenMemory()` returns a
closed handle if both slots are busy. `TryOpenMemory()` reports
`EmbedErr.Busy`, as does a second open of the same normalized directory.
Use a single spelling for each directory, without symlinks or parent
traversal. The registry is local to the process.

`Subscribe()` starts at the current sequence for that handle. The feed
keeps the last 64 successful KV writes, row mutations and index creations.
Each event names its source. Row events carry row and column identifiers
for invalidation. KV events hold up to 96 key bytes and 128 value bytes.
If `oversized` is set, reload the source before advancing. On
`EmbedErr.Lagged`, subscribe again and rebuild from the current data.
The feed is in memory and records individual writes. A persistent consumer
that needs durability can call `db.CheckpointSince(&cursor, batch[..])`.
The call captures all pending events and writes the checkpoint under one
lease. If it fails, discard the output and keep the old cursor.

For multiple readers, call `db.SubscribeCommitted()` once per reader.
A writer calls `embed.Checkpoint(&mut db)` after each group of writes. A reader
calls `db.ReadCommitted(&cursor, batch[..])` to copy every change from
its cursor through the latest successful checkpoint. This read needs
no disk access. `EmbedErr.Full` means the output slice is too short.
Advance the cursor only after accepting the whole batch. Even an
in-memory store needs a checkpoint to publish this feed. Direct reads
can see writes before the checkpoint.

Pending writes count toward the 64-event capacity. To recover from
`EmbedErr.Lagged`, pause writes, checkpoint, take a fresh subscription
and rebuild the reader's snapshot. Both kinds of cursor are local to the
open handle. Neither follows a remote replica.

For latest-value subscriptions, register after a successful checkpoint.
Use `db.WatchKey(key)` for an exact key, `db.WatchRows(table)` for
a row count and `db.WatchIndex(table, column, equals)` for the number
of rows matching a primary or indexed column. The two counts are decimal
text. Pass the handles to `db.ReadQueries(handles[..], values[..])` with
one `embed.QueryValue` per handle. A single lease covers every result.
Read `data[0..len]` when `present` is true and `overflow` is false.
Use `revision` to skip unchanged results. A checkpoint refreshes only
affected projections. Repeated writes coalesce and a slow reader keeps
the latest committed result even after the raw ring wraps.

Each owner has 32 registrations. Keys can contain up to 96 bytes.
Equality filters and returned values can contain up to 128 bytes.
Cancel with `db.Unwatch(&handle)`. A canceled, reopened or foreign
handle rejects the whole read before any values are copied. Registration
while writes are pending returns `EmbedErr.Busy`.

A writer that validates events before committing can call
`db.CheckpointAt(&cursor, end)` with the last sequence it validated.
An intervening mutation returns `EmbedErr.Lagged`. A failed checkpoint
leaves the previous committed feed and projected values in effect.
Individual writes remain visible to direct reads. Applications must
restore pending writes themselves if they abandon a batch. Checkpoints
replace individual snapshot files and do not guarantee crash atomicity
across tables, vectors and search.

The server has a separate internal WAL observer in
`cmd/deltadbd/watch.kd`. Under the database lock, `watchWal` subscribes
to a key, a table or the vector index. `peekWal` returns the oldest
matching log sequence number (LSN), or zero if none is pending. Call
`acknowledgeWal` after processing that LSN and `unwatchWal` on close.
A group or a published Raft prefix queues one LSN per interested
listener. Appending bytes to the WAL alone does not notify listeners.
DDL and quoted table names can invalidate every table listener.

The server supports 16 listeners with 32 pending LSNs each. Rebuild from
a fresh snapshot and subscribe again on `WatchErr.Lagged` or
`WatchErr.Stale`. These observers carry no SQL text or values and have
no network endpoint.

## Verify replication safety and progress

Use the standalone compiler with [strong task fairness and byte verification](https://github.com/odvcencio/kuda/blob/main/kudac/standalone/README.md#check-handler-protocols).
From the project root, choose a fresh path for the test disk.

```sh
kuda verify --json storage/raft_safety.kd
kuda verify --json storage/raft_refinement.kd
kuda verify --json storage/raft_progress.kd
kuda verify --json storage/values.kd
kuda verify --json tests/deltadb_verify.kd
kuda test ./storage
kuda test ./raft
kuda test ./cmd/deltadbd
kuda test ./search
kuda test ./embed
kuda test ./client
kuda test ./wire
kuda test ./sql
kuda build -o deltadbd ./cmd/deltadbd
python3 tests/replication_safety_test.py ./deltadbd
python3 tests/joint_consensus_test.py ./deltadbd
python3 tests/progress_live_test.py ./deltadbd
```

The three replication files contain 121 invariants in 39 blocks.

| Kuda source | Invariants | What they check |
|---|---:|---|
| [raft_safety.kd](storage/raft_safety.kd) | 58 | Terms, votes, quorums, membership transitions and crash recovery |
| [raft_refinement.kd](storage/raft_refinement.kd) | 39 | Published state, replay, evidence for a commit and client confirmation |
| [raft_progress.kd](storage/raft_progress.kd) | 24 | Election deadlines, retry order, checkpoint hints and term barriers |

The [server](cmd/deltadbd/refinement.kd) checks the replicated state at
startup and database lock handoffs, including both sides of an outbound
request. The lock can pass to another handler while a peer replies.
A local commit must match the election and quorum for this term.
A follower can publish only through the smaller of the received
commit position and the prefix it matched. Recovery and live delivery
share an application cursor. A mismatch stops successful responses.
Both PostgreSQL and RESP check the proposal position before reporting
a confirmed write.

To check the paths through the server, use a standalone Kuda build
with [handler protocols](https://github.com/odvcencio/kuda/blob/main/kudac/standalone/README.md#check-handler-protocols).
The original 0.18.0 binary predates this option.

```sh
kuda verify --json --protocol tests/server.protocol cmd/deltadbd
kuda verify --json --protocol tests/io.protocol cmd/deltadbd
```

The [protocol file](tests/server.protocol) checks 70 functions against
the compiler's control flow. For a replicated write, PostgreSQL and
RESP take the proposal gate before the database lock. They sample the
durable position, run the command and settle the result before releasing
the permits. A new write needs a quorum for this term and a published
prefix covering the proposal. Grouped requests finish staging before
publication and copy the reply before releasing the permits. The
protocol checks control flow. The native self-check exercises the
mailbox contents and error replies. A failed confirmation takes the error
path. During peer I/O the caller releases the database lock and checks
the replica again on reacquisition.

The scheduler interleaves two clients of each protocol, one inbound
Raft request, a ticker and a worker. Each active instance must return
to state zero on every strongly fair run. This assumes a task runs
infinitely often if it is enabled infinitely often. The ticker finishes
a cycle when it releases its last permit. The model assumes distinct
single-permit channels, finite internal work and eventual completion
of I/O. It treats nested calls as separate checks. It gives no time
bound or admission guarantee for an idle task.

`liveness strong ranked` also checks for cycles in the active control
flow of each of the five roles. Under the same assumptions, with one
permit requested at a time in increasing order, the rank argument
applies to any finite number of those roles. Input before the first
permit stays outside this rank. Separate checks cover the deadline
arguments on the wire and the [expiry rule](cmd/deltadbd/deadlines.kd).

The [I/O protocol](tests/io.protocol) checks 16 functions, six shared
with the scheduler and replication checks. It follows PostgreSQL
startup, the login exchange, message headers and bodies, RESP read
batches, worker rollback and socket close. It also follows a peer
exchange from connect through reply. A partial transfer checks its
remaining time before retrying. Zero transferred bytes fail the
operation. The model assumes the operating system honors timed I/O.

A standalone read group admits up to 16 readers. In the
[reader model](tests/deltadb_verify.kd), the remaining number of
membership changes is bounded by 32 plus the active count minus twice
the total admissions. Both joining and leaving decrease that value.
After the first admission at most 31 changes remain. An executable
test checks the packed counter operations in all 152 group states.
Progress still requires admitted readers to run and release their
slots. The bound applies to one group and gives no time limit for
a client waiting for its first admission.

The [value predicates](storage/values.kd) check SQL equality, null
tests, outer joins, constraints, record kinds and frame lengths.
The protocol checks selected expressions in the server, including
the arguments to the WAL and table validators and the distinction
between a PostgreSQL null and a field with zero bytes. It compares
source expressions and cannot resolve arbitrary aliases. The encoder
check distinguishes writes of the table header, null marker, cell
length and checksum by the arguments at each call.

The [crash model](tests/deltadb_verify.kd) checks equal-length records
with different bytes. Before directory sync either complete record may
survive an atomic rename. After file and directory sync only the new
bytes may survive. The recovered-row check in `storage/values.kd`
reads two little-endian lengths, validates them and applies the SQL
filters. A null key selects both original bytes. An empty key selects
both replacement bytes. The four payload bytes are independent inputs.
A separate check writes four arbitrary bytes in two
chunks, syncs them and loses an unsynced suffix. These checks model a
file and one replacement. The live tests exercise real storage.

An election may finish one catch-up batch before the new term's log
entry reaches the returning voter. The election test waits for both
replicas to publish that entry, then requires the first write to succeed.

The [server package tests](cmd/deltadbd/refinement_test.kd) compare
the live quorum calculation with independent vote counts across all
30,752 voter and reply combinations. They also run SQL and RESP on
fresh disks, reopen a follower with a pending write and check that
a stale certificate, a short match or a wrong replay position stops
the server from confirming a result.

A candidate must report a last log term strictly below the election
term. A follower rejects an impossible ballot before it changes its
durable term or vote. The restriction applies to elections. An elected
leader can append entries in its own term.

The schedule model examines two competing certificates at one log
position. It explores each replica's requests, syncs, crashes, replies
and deliveries until no new state is reachable. A sent reply can be
delayed indefinitely or delivered repeatedly. The test combines those
states over five IDs, checks 984,064 pairs of signer masks and visits
all 31 stable and 930 joint electorates. Skipping joint consensus allows
4,280 conflicting pairs.

A second search tracks the replicas that have durably acknowledged a
chosen entry or a later configuration. It checks 211,591 combinations
of these replicas and possible election certificates across 7,266
states. Of those combinations, 115,125 use ballots from earlier views
only. It keeps each possible certificate intact when paths meet. The
separate three-node log model checks 353,148 histories of four terms.
After client traffic stops, it checks 793,074 eligible winners. In
192,450 of those elections a peer holds an unpublished suffix beyond
the winner’s fully committed log.

The single-position model has no bound on message deliveries or
successive voter changes. The term argument uses induction on earlier
leaders. It assumes unique IDs, crash-only failures, log matching,
retention of durable entries by matching appends and storage that
honors syncs and atomic rename.

### When progress is possible

The liveness tests in [raft/liveness_test.kd](raft/liveness_test.kd) check 535,788 completed
probe turns. Search moves toward a matching prefix, a batch can fall
back to single entries once per term, and a matched peer moves toward
a fixed target. Timeouts can leave a turn unchanged. If a checkpoint
probe misses, that peer becomes eligible for a full transfer again.

The model also checks all 30,752 combinations of voter sets and
available peers on a five-node roster. It works backward from a
confirmed write through the possible election and handoff paths.
Of those combinations, 7,266 have the required majorities, including
6,880 voter changes. Either the leader stays eligible or a replacement
must be able to win and publish an entry in its own term.

These results assume fair scheduling, a fresh candidate with time to
win, a stable target, working storage, room in the log and counters,
and eventually timely replies from each required quorum in the same
round. Alternating minorities, a permanent partition or repeated power
loss can prevent completion. The verifier proves the stated Kuda
predicates. The finite models and runtime checks leave the compiler,
scheduler, operating system, and the full SQL and RESP implementations
outside the formal proof.

### Cut power to a disposable three-node guest

On Linux, provide QEMU for x86-64, `mkfs.ext4`, static BusyBox with
init support, and a kernel with built-in virtio block, virtio network
and ext4 drivers. Set `KERNEL` to that kernel image.

```sh
kuda build -o power-disk tests/native_power_disk
python3 tests/power_cut_test.py ./deltadbd ./power-disk "$KERNEL" --cuts 14
```

The Kuda disk retains ordinary writes in memory. A flush syncs dirty
pages. Force-unit-access writes persist just their requested bytes. The
test alternates key writes and voter changes. A full cycle of 14 cuts
tests each operation after each of the first six volatile device writes
and immediately after the client receives OK. Each cut stops the disk
and the guest. After reboot, every acknowledged key must survive. If the
client missed a reply, all replicas must agree on the recovered outcome.
The test uses a private 64 MiB image with no host filesystem mounted in
the guest.

Set `DELTADB_TEST_TEAR=first`, `last` or `odd` before running the
same command to persist part of the last volatile write on each device
cut. The Kuda disk counts 512-byte sectors from zero within the write.
A one-sector write always disappears. The log reports how many bytes
were lost and persisted. The environment variable leaves cuts after
client acknowledgement unchanged. These tests simulate selected write
failures. Physical power-loss durability remains unverified.

## Recovery after a crash

Only the initial standalone scan may salvage a damaged region. If the
file length changes after the scan, the replay reader blocks the log.
On a clean scan it also rejects a displaced frame or a gap in the
sequence. Replay never trims the file. A successful end of replay must
reach the durable sequence number.

A follower that already has the snapshot's index and term commits that
prefix from its own log and keeps the suffix. For a conflicting log,
DeltaDB syncs a short record in `raft_install.dat` before publishing the
new snapshot. Restart keeps the old WAL if the snapshot is still pending.
Once the new checkpoint passes validation and matches the record, restart
finishes truncating the old WAL. DeltaDB clears the record before it
accepts new writes. A damaged record, a mismatched term at the target
index or a newer saved commit stops recovery and leaves the WAL intact.
Keep this file with the other state files when moving a data directory.

On startup, DeltaDB checks each write-ahead log (WAL) header and payload with CRC-32C. If a crash leaves the old WAL after a checkpoint was published, DeltaDB skips a contiguous, verified prefix only when it ends at the checkpoint's index and term. The server can then replay later writes without repeating an increment already in the snapshot.

In standalone mode, the server scans past damaged records in overlapping 4 KiB blocks, keeps later valid records, and trims an unrecoverable tail. Check `wal_corrupt_skipped` in `INFO` for skipped regions. In cluster mode, a damaged WAL stops startup and stays intact.

## Build & Run

Use the native Linux/amd64 Kuda `0.21.0` compiler with native sockets,
fibers, durable files, optional numeric parse results and typed error
results. Put its `bin` directory first on your path. The compiler
embeds its library and creates a new executable at the requested path.
Choose a new output name for each build. The Python client is optional
and runs the live tests. Set `DELTADB_PASSWORD` in the environment to
require authentication.

```sh
kuda build -o deltadbd ./cmd/deltadbd
./deltadbd --self-check --data "$(mktemp -d)"
python3 tests/e2e_live_test.py --binary ./deltadbd --label native
./deltadbd --pg 127.0.0.1:5432 --resp 127.0.0.1:6379 --data ./deltadb-data
```

On Linux, `@budget(threads = 5)` sets the worker count. A slow socket yields
to other fibers. Standalone RESP sessions share the database lock for PING,
GET and MGET. Each session processes up to 32 consecutive reads per batch.
After 16 batches join a group, new readers wait for the next lock acquisition.
The last reader releases the lock. Each reader leaves the group before sending
its replies. A long query or synchronous WAL write can still delay other
sessions that need that lock.

GET and MGET reuse the bulk frame stored with each value. SQL and snapshots
read the same payload without its framing. Integer columns keep a parsed
sort key for each nonempty cell. These changes reserve an extra 72 KiB for
framing and 512 KiB for sort keys. The range scan adds a 32 KiB validity bitmap.
The WAL and checkpoint formats are unchanged.

See [`RESULTS.md`](RESULTS.md) for measurements from the published release. For deployment manifests, see [`deploy/README.md`](deploy/README.md).

*(The prior Go-hosted `v0.1.0` release remains tagged at `v0.1.0`.)*

## Filter rows with SQL predicates

```sql
SELECT id FROM jobs
 WHERE (score BETWEEN 10 AND 20 OR score IS NULL)
   AND id NOT IN (2, 3)
 ORDER BY id;
UPDATE jobs SET score = 0 WHERE score IS DISTINCT FROM 0 AND id <= 5;
DELETE FROM jobs WHERE NOT (score > 0 OR score IS NULL);
```

Single-table SELECT, UPDATE and DELETE share a WHERE parser. It accepts
parentheses, NOT, AND, OR, comparisons, IN, BETWEEN, IS NULL and
IS DISTINCT FROM, including their negated forms. Column comparisons
require matching types. Use single quotes for text. Unquoted names
matching a column refer to its value. Integers compare as signed 64-bit
values, real numbers as 32-bit floats, booleans by value and text by byte.

Only TRUE selects a row. A comparison involving NULL yields UNKNOWN.
In particular, `x NOT IN (1, NULL)` selects no rows. A required equality
on indexed text or integers can narrow a conjunction. OR and NOT cannot
turn one branch into a required match. The server validates the filter
before editing rows, even for an empty table. Each program fits 256
instructions including comparisons and boolean operations. IN and
BETWEEN expand into comparisons. The [Kuda checks](storage/predicates.kd)
cover three-valued logic and distinctness. The server protocol follows
the actual truth stack and the final write of a matching row.

For a single signed integer bound, or a lower and upper bound on the
same integer column, `EXPLAIN` can report `Integer Range Scan`. This
still scans row slots. It compares integers decoded when cells change.
It skips nulls and falls back to the complete filter for a legacy empty
cell or an invalid number. For example, try
`EXPLAIN SELECT score FROM jobs WHERE score >= 5 AND score < 9`.
Building or restoring a secondary index checks that every live non-null
row has exactly one reachable entry, even across a wraparound.

### Check equivalent query plans

Use a standalone Kuda compiler with support for checked polynomial
identities. Run these commands from the repository root.

```sh
kuda verify storage/algebra.kd
kuda verify --protocol tests/server.protocol cmd/deltadbd
kuda verify --protocol tests/strategies.protocol sql
kuda test ./storage
kuda test ./cmd/deltadbd
kuda test ./sql
kuda run bench/aggregate
```

The [algebra checks](storage/algebra.kd) treat a result as a bag.
Each tuple has a count, so losing a duplicate changes the answer.
They cover partitioned joins, projection, selection, null extension,
counts and pagination at a given rank. The [query engine checks](tests/strategies.protocol)
follow the build, probe and batch loops of the separate query IR. Its
merge join requires sorted probes and its inner keys are unique within
a snapshot. The tests compare all three join strategies with direct
version reads. The PostgreSQL endpoint uses its own table executor.
Its tests compare row identities against a full predicate evaluation
and a partial sort against a full sort. These checks cover the stated
operator laws and tested executions. They leave arbitrary SQL rewrites
and the parser outside the proof.

### Sort and page results

Use up to 32 sort keys, each with ASC or DESC and optional NULLS FIRST
or NULLS LAST. By default, nulls come last for ASC and first for DESC.
OFFSET applies after sorting. With a small LIMIT the server retains
only the prefix needed for the requested page.

```sql
SELECT DISTINCT score FROM jobs ORDER BY score NULLS FIRST LIMIT 10 OFFSET 5;
SELECT COUNT(*) FROM jobs WHERE score IS NULL;
SELECT COUNT(DISTINCT score) FROM jobs;
```

Single-table DISTINCT groups nulls together. COUNT(*) counts rows,
COUNT(column) counts present values and COUNT(DISTINCT column) counts
different present values. These forms return one 64-bit count, including
zero for an empty input. The current aggregate form takes one expression
and has no GROUP BY.

## Select the columns of a join

```sql
SELECT jobs.id, owners.name
  FROM jobs LEFT JOIN owners ON owners.id = jobs.owner
 WHERE owners.name IS NULL OR jobs.score >= 10
 ORDER BY jobs.id;
SELECT COUNT(DISTINCT owners.id) FROM jobs JOIN owners ON jobs.owner = owners.id;
```

For one INNER or LEFT JOIN, give the two names in the equality in
either order. The keys must have the same type. Qualify a column
with the table name if both tables have that column. You can list
columns in any order, use `owners.*` for one side or use `*` for both.
An absent right row contributes NULL for each of its columns.
WHERE runs after that step. For example, `WHERE owners.id IS NULL`
keeps jobs without a match when owners.id is a primary key.
Use single quotes for text literals.

DISTINCT compares only projected values. COUNT(*) includes unmatched
left rows. COUNT(owners.id) skips nulls. Integer and text joins can
use an index on the right key. Boolean and real joins sort by value
so that 2.50 equals 2.5. The server rejects more than 8,192 pairs
before filtering or LIMIT. Table aliases, self joins and chained
joins are outside this syntax.

## SQL null values and upgrades

```sql
CREATE TABLE notes (id INT PRIMARY KEY, body TEXT, author TEXT NOT NULL);
INSERT INTO notes VALUES (1, NULL, 'Ada');
INSERT INTO notes VALUES (2, '', 'Ada');
INSERT INTO notes (id, author) VALUES (3, 'Lin');
SELECT id FROM notes WHERE body IS NULL ORDER BY id;
```

The last query returns 1 and 3. Equality with `''` finds only 2.
Equality with `NULL` returns no rows. Use `IS NULL` and `IS NOT NULL`
for reads, updates and deletes. Equality joins skip null keys. Ascending
sorts put nulls last and descending sorts put them first. Prepared
parameters preserve the distinction between NULL, empty text and the
literal text `'null'`. An omitted nullable column becomes null. An
omitted or null required column raises SQLSTATE `23502`. The server
supports a single primary column. It does not evaluate SQL defaults.

Upgrade all replicas together before accepting writes. UPDATE and DELETE
use WAL kind 14, including within transactions. Older kinds 7 and 13
keep their original filter and null semantics during replay. CREATE,
INSERT and the SQL dump importer still write kind 13. If an
import stops before the final checkpoint, reopening the directory
replays the completed statements with their original nulls and
constraints. The whole dump is not a single transaction.

An old snapshot cannot distinguish empty text
from a null it already stored as empty text. Recreate any previously
ignored constraints when migrating an old schema. Small table images use
TBS1 version 3 when they contain a null or an explicit required
non-key column. Other small images retain version 2. The reader also accepts
version 1. Older servers cannot read the new records and images.

Use `TblIsNull` before interpreting a zero-length result from
`TblGetCell`. In versions 3 and 4 the little-endian length `0xffffffff`
means null. A length of zero means a present empty value.

## Durable group commit

Simple PostgreSQL INSERT, UPDATE, DELETE and SET commands in autocommit
mode, pending COMMITs and RESP SET, DEL, INCR, EXPIRE and PEXPIRE can
share a sync. The first worker holding the writer and database permits
takes a bounded pass over the 116 worker slots. It never sleeps to fill
a group. A single request keeps its original log encoding. Extended
queries and schema changes keep their existing commit path.

A group fits one checksummed WAL frame with up to 65,400 payload bytes.
The server evaluates each request against the accepted prefix in order.
A rejected statement cannot leave a partial insert or change a later
increment. The server syncs the frame and publishes its effects before
returning success. Replicated writes also require a majority and a
published commit position. A failed sync returns errors to the group.
If a client loses the connection before receiving a reply, the request
may already have committed. Check the result before retrying an increment.

One log position can cover several client requests. A single INSERT
can also carry many rows. For example, this statement inserts three
rows atomically and returns `INSERT 0 3`.

```sql
CREATE TABLE readings (id INT PRIMARY KEY, value INT);
INSERT INTO readings VALUES (1,10),(2,20),(3,30);
```

## Table storage limits

The process holds up to 1,048,576 live row IDs, 16 tables and 16 secondary
indexes. Each row uses a slot of 8 to 2,048 bytes in an 8 KiB page.
The total live slot budget defaults to 192 MiB (configurable with
`--page-budget-mb`). Rows with no stored bytes can omit the slot.
Deleting a row can move one slot and recycle an empty page. The engine
keeps the active tables in memory and restores them from a checkpoint
and the WAL. There is no eviction of cold rows to disk. The page budget
excludes the row directory, indexes, undo records, long text, query
buffers and snapshot buffers. Each of the three snapshot and replication
buffers reserves 160 MiB of virtual memory.

When the row ID range exceeds 8,192, secondary indexes switch to linked
hash buckets. TBS1 version 4 stores a 32-bit count and two 16-bit words
per row ID, high word first. The reader accepts versions 1 through 4.
Checkpoint images of at least 1 MiB use SNP3 on disk. Each 8 KiB page
holds a 32-byte identity header, a 4-byte ordinal, up to 8,152 payload
bytes and a 4-byte CRC. Readers check page order, zero padding, page
checksums and the full image. They still read SNP1 and SNP2. Upgrade
all replicas together before using the new formats. Keep a backup of
the earlier data directory for rollback.

The table API stores up to 32,768 bytes per cell. Values up to 96 bytes
fit inline. Longer values use a reclaimable 32 MiB size-classed blob
slab (`storage/blob.kd`). Restoring a snapshot rebuilds the slab from
the live values.

`TblUpdateWhere` returns `-53100` if an update cannot fit. It rolls back
its own changes. If the caller owns a savepoint, the caller must undo it. `TblSnapshotDecode` rejects oversized snapshots
with `-58030` and keeps the current tables and indexes. These limits
apply to the storage API. Each transaction staging buffer reserves
16 KiB for staged values.

## Try the engine in pure Kuda

The server, storage engine, SQL parser, replication and both network protocols
are Kuda source. Try the following programs without a running server.

| Program | What to look for |
|---|---|
| [Frames](examples/frames/frames.kd) | Read a split RESP frame, echo a bulk value containing CRLF and advance to the next request. |
| [Transactions](examples/transactions/transactions.kd) | Observe a serialization conflict and retry the transaction from a new snapshot. |
| [Index churn](examples/churn/churn.kd) | Check 65,536 writes against an array, including rollbacks and 16 snapshot restores. |
| [Client frames](client/frames_test.kd) | Check truncated fields, exact fits and PostgreSQL null values without a server. |
| [Engine tests](storage/tables_test.kd) | Fill the text pool, reject partial updates, restore v1 and v2 snapshots, and check transactions and wire boundaries. |

Run from the project root. Each program exits with zero on success.

```sh
kuda build -o ./frames ./examples/frames && ./frames
kuda build -o ./transactions ./examples/transactions && ./transactions
kuda build -o ./churn ./examples/churn && ./churn
kuda test ./storage
kuda test ./wire
kuda test ./client
```

### Compare covering aggregates with an MVCC scan

In the query engine, `select sum(amount) from orders cover where amount >= 320`
reads the current amounts from the covering index. A compact column stores
up to 1,024 visible amounts and uses 8 KiB plus a length. A commit that
changes the table invalidates the projection. `SUM` and `COUNT` can scan eight
amounts at a time. Joins, historical reads, grouping and filters on other
columns still use the general query path.

Build the benchmark with a self-hosted Kuda compiler that supports native
vectors. It prints times and checksums for 10,000 queries at each of four
table sizes. Correctness comparison against the MVCC scan lives in
`sql/aggregate_test.kd`.

```sh
kuda build -o ./aggregate bench/aggregate && ./aggregate
```

## Try indexed SQL on a live server

Send each statement as a separate query through a PostgreSQL client. The
integer columns normalize leading zeros and negative zero. The label keeps
its spelling. The indexed lookup returns `1, 0, 001` and the rollback leaves
the score at zero.

```sql
CREATE TABLE jobs (id INT PRIMARY KEY, score INT, label TEXT);
CREATE INDEX by_score ON jobs (score);
INSERT INTO jobs VALUES (001, -0, '001');
SELECT * FROM jobs WHERE score = 0 ORDER BY id LIMIT 8;
BEGIN;
UPDATE jobs SET score = 12 WHERE id = 0001;
ROLLBACK;
SELECT * FROM jobs WHERE id = 1;
```

Inserting `1` again returns SQLSTATE `23505` for a duplicate key. Filling
all 1,048,576 row slots or exhausting the storage budget returns `53100`.

## Reproduce the stress tests

Run `kuda test ./storage` to check all row IDs, exhaust the
page budget, and test checkpoint framing and corruption in isolated temp directories.

For a live load, start a dedicated empty server on loopback. In another
terminal, run the Kuda client below. The client uses ten writers and
checks affected rows, counts, indexed values and order. It creates the
`ledger` table and leaves its data in place.

```sh
kuda run bench/million -- load 127.0.0.1:5432
# Restart the server on the same directory to exercise WAL recovery.
kuda run bench/million -- checkpoint 127.0.0.1:5432
# Restart once more to exercise checkpoint recovery.
kuda run bench/million -- check 127.0.0.1:5432
```

[The Python client](tests/stress_live_test.py) starts private servers on
loopback using temporary data directories. It kills only those servers.
The default run checks pipelined RESP replies, compares seeded SQL with SQLite,
and verifies every increment while a conflicting SQL transaction is open.
After each forced restart it checks the committed state again.

```sh
python3 tests/stress_live_test.py --binary ./deltadbd
python3 tests/stress_live_test.py --binary ./deltadbd --suite sql --seed 728 --rounds 4 --steps 127
python3 tests/stress_live_test.py --binary ./deltadbd --suite mixed --clients 15 --rounds 5 --steps 128
python3 tests/stress_live_test.py --binary ./deltadbd --suite capacity
python3 tests/stress_live_test.py --binary ./deltadbd --suite backpressure
python3 tests/stress_live_test.py --binary ./deltadbd --suite readers --clients 15 --steps 128
```

The opt-in capacity test fills every row slot and the 64 MiB page budget.
It checks both `53100` errors and reopens the checkpoint three times. It compares the first eight sorted rows with Python's
sort. Startup timing includes the client's 20 ms port polling interval.
Compare timings on the same host and storage. The checks use values and
error codes, with no timing threshold.

The backpressure test fills all 16 RESP slots. It verifies replies to
fragmented requests and checks that SQL and RESP operations keep working
while another client leaves more than 8 MiB of replies unread.

The readers test changes one key under concurrent 16-key MGET requests.
All copies in a reply must agree. Each reader must see nondecreasing values,
and the last acknowledged write must survive a forced restart.

### Measure with a Kuda client

The harness starts a private server and loads 16 distinct keys. The
[Kuda client](bench/pipeline/native_pipeline.kd) sends pipelined PING, GET and
16-key MGET requests with one connection and then four. It checks every
reply byte. Each line reports the median of five elapsed times in
nanoseconds, including client work and network I/O.

```sh
kuda build --target=native -o pipeline-client bench/pipeline
python3 tests/stress_live_test.py --binary ./deltadbd --suite native --pipeline-client ./pipeline-client
```

### Recover a checkpoint written by a native program

[The WAL example](examples/wal/wal.kd) writes 64 records, publishes a checkpoint,
adds one more record and leaves a partial frame on disk. It then reopens the
log and checks that recovery removed only the partial frame.

The client verifies the files before starting the server. It then checks
the recovered keys through RESP and SQL, writes a new value and checks it
again after a restart.

```sh
kuda build -o wal-native ./examples/wal
python3 tests/stress_live_test.py --binary ./deltadbd --suite wal --wal-example ./wal-native
```

For a manual run, pass `./wal-native` a new subdirectory inside a private
scratch directory. The example refuses an existing destination. Start
`deltadbd` with `--data` pointing to that new directory. `MGET k v` returns
`64` from the checkpoint and `new` from the log.

## License

MIT — see [`LICENSE`](LICENSE).
