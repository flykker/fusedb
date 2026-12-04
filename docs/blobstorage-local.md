# Local BlobStorage cluster

Run three instances of `fusedb serve` to develop on one Linux host. Each
process opens its own `raft.redb` and VDisk and replicates over gRPC. `init`
creates a private data directory with mode `0700` and saves distinct loopback
addresses for all members in `members.conf`.
[Three-host TCP setup](networking.md#2-blobstorage-on-three-hosts)

## Run

From the repository root:

```sh
cargo build --locked --bin fusedb
bin=target/debug/fusedb
parent="$(mktemp -d)"
root="$parent/group"
"$bin" init "$root"
"$bin" serve "$root" 1 --pg 127.0.0.1:5432 & p1=$!
"$bin" serve "$root" 2 & p2=$!
"$bin" serve "$root" 3 & p3=$!
```

The parent directory must already exist. `--pg` also starts DataShard on
member 1. Members elect a leader automatically. Run
`status` until the group reports `Some(One)`, `Some(Two)`, or `Some(Three)`, and
use the corresponding ID in the following commands:

```sh
"$bin" status "$root" 1
leader=2  # replace with the reported leader
"$bin" fence "$root" "$leader" 42 0 1   # tablet, expected epoch, request ID
"$bin" put "$root" "$leader" 42 1 1 'hello'  # tablet, key, epoch, text
"$bin" get "$root" "$leader" 42 1
```

`fusedb get` writes raw bytes without a trailing newline. The Rust
`blobstorage::local::call` API accepts binary payloads for both reads and writes.
`status` and `NotLeader` provide routing hints only. A successful read (including
a confirmed miss) requires `ReadIndex`; a new write requires two synced copies
and a committed publication. If a reply is lost, repeat a `put` with the same
key and bytes, or a `fence` with the same request ID and expected epoch.

## Failover and repair

Stop the leader process with `kill` using its PID (`p1`, `p2`, or `p3`) and query
one of the remaining members for the new leader. Repeat `get` against that
member. Restart the stopped member
using the same `serve` command and directory. It catches up automatically on
metadata using log entries or a Raft snapshot followed by newer entries.
To refill missing blob copies, request a repair page on the current leader:

```sh
"$bin" repair "$root" "$leader" 1  # target member
```

A page checks up to four publications and returns `next: Some(BlobKey { ... })`
if more were visible at its read barrier. Pass the returned tablet and key as
the final two arguments to scan the next page. Retry a failed page with the
same cursor; a partially copied page is safe to repeat. Pagination is not a
fixed snapshot. To include concurrent publications that sort before the cursor,
start a later pass at the beginning. Repair is invoked manually and fills
missing records; a corrupt immutable record is reported as unavailable.

New writes in this driver stage from the leader. Each member serves client
RPCs with a bounded pool (four workers by default; `serve ROOT MEMBER
--rpc-workers N` accepts 1 to 16). A slow request or replica write can occupy
one worker without blocking the others. Raft runs in one thread and tracks
outstanding proposals and read barriers separately. Each VDisk groups local
and peer appends behind a shared sync. Use `--no-replica-batch` to compare
single writes under the same transport limits. The peer endpoint has
separate admission. [Batch limits and measurements](blobstorage-grpc-bench.md)
The three processes share a host and its filesystem. This setup tests process
failover.

## Checkpoint the Raft log

Each member checkpoints automatically after applying 1,024 new Raft entries.
To force a checkpoint at the current applied index on any member, run:

```sh
"$bin" raft-checkpoint "$root" "$leader"  # or use a follower's member ID
```

The reply `RaftCheckpoint { index }` gives the local durable checkpoint index.
The operation can be repeated after a lost reply. Use `fusedb kv snapshot` for
a checkpoint of KV contents. [Raft snapshot contract](blobstorage-v1.md#raft-metadata-snapshots)

## Collect retired blobs

Each member collects retired blobs from its locally applied Raft metadata.
A separate worker processes up to eight IDs per page with at least 50 ms
between successful pages. It defers when the VDisk is busy. Offline members
catch up and collect independently when restarted. A worker starts a new pass
if the retired set grew during a pass, because new IDs can sort before its
cursor. On restart it repeats the pass, including IDs tombstoned before an
interrupted punch. Disable automatic collection on a member by adding
`--no-auto-gc` to `serve`.

DataShard submits `RetireTablet` after the catalog switches to the children.
The Raft command is idempotent and permanently retires a DataShard tablet ID.
It removes published journal and SST blobs and tracked reservations from
metadata and adds their physical IDs to the same GC set used by compaction.
Later recovery, fencing and publication requests for that tablet are rejected.
Repair pages started after retirement exclude the source. If a repair was
already in flight, the local tombstone prevents it from writing back a
collected blob. Physical collection on each VDisk follows the same restart
path as compaction. The command covers physical IDs known to the Raft state
machine.

Each member also scans its local inventory in bounded pages. The scan takes
a high-water mark for each allocator, waits a minute and submits pages below
those marks to the leader. The delay reduces interference with active writes.
Out-of-order arrivals make this a sequence-based grace period, so publication
and retirement still race in the Raft log. The first applied command wins.
Published blobs and tracked SST reservations are protected at apply time.
If retirement wins, a later `Put` or `PutSnapshot` retry uses a new physical
ID. `--no-auto-gc` also disables inventory scanning on that member.

To collect manually, send `gc` to the current leader for the target VDisk.
The final argument is an optional physical ID cursor.

```sh
"$bin" gc "$root" "$leader" 1  # repeat for target members 2 and 3
```

The command processes up to 64 retired IDs and returns `next` if more were
visible. Pass that value as the final argument for the next page. Retry failed
pages with the same cursor, including after a member restarts. Start each new
pass from the beginning so it includes newly retired IDs below the old cursor.
Payload reclamation requires Linux filesystem support for hole punching.

```sh
cargo test --locked --test blobstorage_local
```
