# BlobStorage v1 contract

## Group and failure model

One group contains three fixed members. Each runs one local VDisk and
participates in a Raft group for metadata. The target deployment uses separate
hosts; the [local cluster](blobstorage-local.md) runs three processes on one host.
The Raft implementation
must persist log entries before acknowledging replication and support a
linearizable read barrier. Assume crash/recovery and message loss, duplication,
and reordering. Members follow the protocol. Membership is fixed and physical
blob IDs are never recycled. Recovering a member
requires its intact journal; restoring an older copy or reusing the member ID
with a fresh journal is outside this failure model.

## Operations

- `Fence(tablet, expected_epoch, request_id)` commits an epoch increase with
   compare-and-set semantics. In the local prototype, callers with access to
   the cluster directory are trusted to coordinate fencing.
  An unseen tablet starts at epoch zero. A successful fence assigns the next
  epoch, beginning with one; epoch zero does not authorize writes. Retrying
  the same request returns its original result, and reusing a request ID with
  a different expected epoch returns `Conflict`. A fence prevents older epochs
  from publishing once it commits. Earlier publications remain visible.
- `Put(tablet, epoch, blob_key, bytes)` attempts to publish immutable bytes.
  `Stored` means publication committed and at least two distinct VDisks had
  synced the bytes. Retrying with the same logical key and bytes is safe even
  after a lost reply. A different payload for a published key returns `Conflict`.
   A stale epoch cannot make a new publication. The first committed valid
   publication wins if different payloads are staged for the same logical key.
   If the outcome is unknown after a timeout or a lost reply, the caller can
   retry or read the logical key.
- `Get(tablet, blob_key)` consults committed metadata at a linearizable read
  barrier. If no publication is visible, it returns `NotFound`. If there is a
  publication, it returns verified bytes from a replica or `Unavailable` if it
  cannot retrieve them. A failed read barrier returns `Unavailable`. A local
  VDisk miss cannot establish group-wide absence.
- `TabletHead(tablet)` uses one linearizable read barrier to return the
  current epoch and the journal head, if any. An unseen tablet has
  epoch zero. A tablet using sequential keys can use the pair to validate its
  epoch and replay a committed prefix. BlobStorage itself allows sparse keys.
- `TabletRecovery(tablet)` returns the epoch, highest published key, and
  latest committed snapshot key at the same read barrier. `PutSnapshot`
  appends at the next key after the current head, starting at one for an empty
  tablet. `PublishSnapshot` checks the current epoch and two matching durable
  receipts, then makes the blob and pointer visible together. In the current
  epoch, retrying the latest snapshot with the same key and content returns
  its original publication. Older snapshots are ordinary blobs until compacted.

### Block checkpoints for DataShard and KV

DataShard reserves the high bit of its row-table blob keys for SST blocks.
KV adopts the same key split on its existing tablet ID when staging its
first checkpoint. BlobStorage rejects adoption if a legacy publication,
reservation, or compaction boundary already uses the high half of that
tablet's key space.

The `StageSst` RPC commits `ReserveSst` before writing bytes to VDisk. The
reservation records the physical ID, content fingerprint, owner epoch, and
base manifest. After two durable receipts, `StageReservedSst` consumes the
matching reservation and registers a blob under the command's Raft index
with the high bit set. Only registered blobs are available for repair and
reads by ID. Stage keys do not advance the journal head.

`PublishSst` checks the epoch, base manifest, and referenced block IDs. One
commit installs the new block set and its `through` position, retires the old
blocks absent from that set and any unused staged blocks, and retires the
journal through that position inclusive. `RecoverSst` reads the epoch, journal
head, checkpoint, and staged block count at one read barrier. A successful
new `Fence` retires the previous owner's staged blocks and outstanding
reservation without changing the checkpoint or journal. Successful publication
also retires an unused reservation, and a new reservation can replace an
unfinished one for the same tablet. VDisk GC tombstones retired physical IDs
even when no local copy exists, so a late store cannot resurrect them.

## Write and recovery

1. A coordinator allocates a physical `u64` ID locally. The upper two bits
   select its member namespace (1, 2, or 3); the lower 62 bits hold a nonzero
   sequence. A member persists a high-water mark in `raft.redb` before handing
   out IDs from a range. After restart it skips the entire last range, since
   any ID in it may already be on another VDisk. Range allocation does not
   go through Raft. Prefix zero remains reserved for the original Raft-index
   IDs; existing `Reserve` and `Publish` commands remain readable on replay.
2. The coordinator sends bytes to two reachable VDisks in parallel and can
   try the third if one write fails. A receipt binds the member, logical key,
   tablet epoch, physical ID, byte length, and SHA-256 digest. It is issued
   only after verifying the bytes and completing a durable local write.
   The coordinator must associate replies with the intended replicas. Local
   RPC uses plaintext gRPC and relies on an isolated, trusted cluster network. An untrusted
   network deployment must authenticate peers. The in-process driver can stage
   writes from a member other than the Raft leader.
3. One Raft command (`PublishStaged`) publishes the blob. The state machine
   checks the epoch, two distinct matching receipts, and whether the key is
   already published. `Stored` is returned after commit and apply. An
   identical retry returns the original publication, including its physical
   ID; if the leader already knows it, a read barrier suffices. Retries of
   an unpublished write may stage data under a different physical ID.
4. A recovering replica enumerates committed publications and fetches missing
   bytes from other members, verifying the length and digest before storing
   them under the original physical IDs. Repair retries are idempotent. If a
   record is corrupt, treat it as a failed copy; replacing a damaged VDisk
   in place is outside this first repair path.

After any one member fails, every committed publication has at least one copy
on the remaining two members, assuming those members and disks remain healthy.
The surviving pair can serve after electing a leader and validating metadata.
If the only available byte copy is unreachable, there is no valid success
response for the read. A minority partition cannot publish, fence, or prove
absence. SST blocks staged in Raft are visible by ID as described above.
An inventory sweep submits unpublished allocator IDs for retirement through
Raft. Publication protects a live ID, and retirement prevents later
publication of the same ID. Legacy Raft-index IDs are excluded from the
sweep. See [automatic collection](blobstorage-local.md#collect-retired-blobs).

## Journal compaction and garbage collection

`CompactTablet(tablet, epoch, snapshot_key)` requires the current epoch and a
committed snapshot at the given key. Raft advances an exclusive cutoff to that
key, removes earlier publications and pending reservations for the tablet,
and records their physical IDs for GC. The snapshot and tail stay live. A
retry at or below the existing cutoff returns the current cutoff in the same
epoch. `Get` sees retired keys as absent. Writes below the cutoff are rejected
with `Compacted`. This applies only to tablets whose owner invokes compaction
with a snapshot covering the entire prefix.

`CollectGarbage(target, after)` reads a page of retired physical IDs at a
linearizable barrier and sends it to one VDisk. The VDisk records those IDs in
`gc.redb` before punching holes in their payloads. The same disk lock
serializes collection and stores. A repair page taken before compaction may
still try to copy an old blob. A copy that reaches the target before its GC is
collected on that pass. Stores that arrive after the target has recorded the
retirement are rejected, including IDs that never had a local copy. Repair
pages taken after compaction omit retired publications.

The local driver also schedules GC directly from each member's applied Raft
state. Entries and installed snapshots only contribute retired IDs after
their state is durable. Collection progresses per VDisk and needs no leader
RPC. [Local GC](blobstorage-local.md#collect-retired-blobs)

The GC database is durable state and must be kept with the segment files.
The rebuildable `blobs.redb` can be recreated with it present. Segment lengths,
headers, and offsets are preserved. Hole punching returns full filesystem
blocks covered by a retired payload, so small records may free no blocks.
Record headers and retirement entries accumulate in this version.
[Local GC command](blobstorage-local.md#collect-retired-blobs)

## Raft metadata snapshots

Each member attempts a local checkpoint after applying 1,024 new Raft entries.
The versioned snapshot stores the applied index and term, the fixed voter
configuration, tablet epochs and fence results, live publications, pending
reservations, KV snapshot pointers, compaction cutoffs, and retired IDs.
Version 2 also stores DataShard checkpoints and active and staged block IDs.
Version 3 adds outstanding SST reservations. Version 4 also stores the set
of permanently retired DataShard tablet IDs. Version 5 encodes consecutive
retired physical IDs as inclusive ranges. The ranges preserve exact membership
and GC still pages through individual IDs in ascending order. The reader
accepts versions 1–5. The first checkpoint after upgrade uses version 5.
Stop the group, replace the binary on all members, then restart the group.
An older release cannot read a version 5 snapshot from disk or install one
from a peer.
One `raft.redb` transaction saves the snapshot and deletes entries at or below
its index. The local checkpoint keeps the entire suffix, including any
uncommitted entries. On restart the member loads the snapshot and replays the
committed suffix. A journal created before snapshots still opens and replays
from index 1.

A leader whose log prefix is unavailable to a lagging follower sends its saved
snapshot. The local transport decodes and validates the snapshot before passing
it to Raft. It checks tablet epochs and fence results, SST references, and
disjoint live, reserved, and retired physical IDs. On restart the same checks
apply to the saved snapshot. The follower replaces its old log, persists the
snapshot and Raft hard state in one transaction, and then replies to Raft.
Transport delivery only resumes replication probing. The receiver keeps its
own member ID and physical ID allocation watermark. Blob payload repair and
VDisk tombstones remain separate from snapshot installation.

Snapshot creation runs synchronously in the Raft loop. The local transport
streams the snapshot in gRPC chunks and caps the serialized metadata at
128 MiB. If metadata exceeds that limit, the attempt keeps the current
checkpoint and log, so the log can grow. Deleting entries makes redb pages
available for reuse. The on-disk file can retain its previous size. Once a
group creates its first Raft snapshot, use a snapshot-capable binary on all
members. [Local checkpoint command](blobstorage-local.md#checkpoint-the-raft-log)

## Acceptance scenarios

- Two durable copies without a committed publication remain invisible.
- A committed write survives a lost reply and a leader change without
  publishing twice or allowing a different payload for the same key.
- A confirmed `Put` is readable with any one of the original three members down.
- `Fence` ordered before `Publish` stops an old owner even if staging succeeded;
  `Publish` ordered before `Fence` stays visible.
- A minority partition returns no confirmed absence or successful writes.
- An offline replica catches up from committed publications and can resume
  serving verified bytes. Staged but unpublished data is not copied by repair.

## In-process prototype

`blobstorage::group::Group` runs three `raft-rs` nodes and real VDisks under
`member-1` through `member-3`. Use `create` to bootstrap, `open` to replay an
existing group, and `elect` to trigger an election. Each member's `raft.redb`
transaction persists Ready entries and HardState before outgoing messages
are delivered. The node loads its checkpoint and replays committed entries
after it. `get` uses
Raft's quorum-based ReadIndex. `put_from` lets a different member coordinate
the data writes; it prefers the two other disks when the coordinator can stage
without the leader's disk. `put_batch_from` accepts up to 256 writes from one
coordinator with up to 128 MiB of combined payload. It sends the batch to two
replicas in parallel. Each uses `VDisk::put_batch`, syncing once per segment
receiving new records before acknowledging the batch. If a disk fails after
writing part of the batch, no receipts from that disk are used. The leader
proposes the resulting publications together but applies a separate log entry
for each staged write, so one rejection does not roll back the other writes.
The driver remains synchronous; the [group benchmark](blobstorage-bench.md)
queues concurrent clients and forms bounded batches before calling the driver.

`stop`, `restart`, and `set_link` model member loss and network partitions.
`heartbeat` drives Raft catch-up after reconnection, and `repair` copies blob
bytes separately. The in-process transport uses explicit elections and has
no RPC.

```sh
cargo test --locked --test blobstorage_group
```
