# YDB write path and the FuseDB design

YDB orders writes per tablet, not through one leader per BlobStorage group.
Each tablet has one active generation, but tablets on different nodes can
write concurrently into the same group. A DSProxy on the sender's node
coordinates each write by sending requests directly to the group's VDisks.

1. **Tablet.** The tablet chooses a blob ID that includes tablet ID, channel,
   generation, step, and cookie. The channel selects the storage group. The
   tablet sends the journal entry and any referenced blobs asynchronously and
   can keep multiple steps in flight. It confirms a step after the storage
   writes succeed and its dependencies are satisfied. See
   [`tablet_req_writelog.cpp`][writelog] and [`tablet_sys.cpp`][commit].
2. **BlobStorage.** DSProxy queues `VPut` or `VMultiPut` requests for multiple
   VDisks without waiting on each disk between sends. The group's redundancy
   scheme determines when there are enough successful writes. The local PDisk
   common log batches pending writes and flushes them together. See
   [`dsproxy_put.cpp`][put], [`dsproxy_put_impl.cpp`][strategy], and
   [`blobstorage_pdisk_impl_log.cpp`][flush].
3. **Fencing.** Before rebuilding its journal, a new tablet generation blocks
   the previous generation on the relevant storage groups. DSProxy gathers a
   quorum for `Block`; VDisks persist the block and reject blocked generations
   on the ordinary write path. See [`tablet_sys.cpp`][block-start],
   [`dsproxy_block.cpp`][block], [`blobstorage_skeleton.cpp`][block-log], and
   [`blobstorage_hull.cpp`][block-check].

## Write concurrency on one YDB disk

VDisk sends small `VPut` payloads to the recovery log. PDisk drains queued
records into a batch, appends them in log order, and associates one flush
completion with the batch. A batch can span several device writes. The
buffered writer submits writes asynchronously, and the device completion
loop releases the flush callback after the preceding operations have
completed. [VDisk dispatch][vdisk-put] · [Log batching][flush] ·
[Buffered writes][buffered-write] · [Flush completion][flush-completion]

For a huge blob, VDisk writes the payload to an allocated chunk offset first.
After the chunk write completes, VDisk logs a record pointing to that location.
PDisk supports multiple device operations in flight. The default device-wide
limit is 128 for NVMe, 4 for SSD, and 4 for HDD (32 with the high-in-flight HDD
flag). The limit covers reads and writes. [Huge blob writer][huge-write] ·
[Recovery record][huge-log] · [I/O submission][io-submit] · [Device defaults][io-depth]

## Baseline FuseDB write path

Keep Raft for tablet fencing and authoritative publication. Send immutable blob
bytes directly to the replica writers and wait for two durable copies before
proposing publication. Allocate the physical ID outside Raft so a new `Put`
needs one metadata commit. Keep confirmed absence behind a linearizable read
barrier and leave unpublished copies invisible. The details are in the
[BlobStorage contract](blobstorage-v1.md).

Keep a single append writer per VDisk and adopt PDisk's pattern of grouping
ordered appends behind one durable completion. The network replica writer
uses the same append and sync code as `VDisk::put_batch` with separate
results for independent RPCs. Large blobs use the same file format and can
go through the queue on their own. The in-process group also batches Raft
metadata entries. The network experiment changes replica batching with the
same Raft publication path in both modes. See the [gRPC benchmark](blobstorage-grpc-bench.md).
Measure throughput and tail latency on separate hosts before deciding
whether to shard metadata across more Raft groups. Multiple groups can
distribute leader work only if placement also balances the underlying disks
and network links.

## Direct quorum journal for KV tablets

The experimental `--kv-quorum-journal` mode uses a fresh replica database per
member. Each tablet owner allocates an ordered `(round, member)` generation and
durably blocks previous generations on two members. A recovery read uses those
same two members and returns the highest accepted generation for each step.
Recovery reads bounded pages and re-accepts the last step before serving. An
earlier step already has a quorum because its owner issued a successor only
after receiving two durable replies.

On a write, the owner submits the record to its local replica and a remote
replica concurrently. The replica commits the generation promise, record and
head together in redb. The owner applies the record and replies after two
different members confirm durable acceptance. An ambiguous write keeps its
slot and encoded record until the owner resolves it. Recovery can adopt that
record with its original request ID. A read checks for a newer generation on
two members and resolves keys and revisions from the owner's local state.
Values up to 1 KiB stay inline in that state. Larger values are references to
a step and mutation slot, with a byte count and content digest. The owner
reads the record from its local disk if present and falls back to peers if
needed. The digest prevents serving bytes from a replica with a losing
proposal in that slot. The reader can reuse a record for multiple values in
one request. The replica's redb cache is bounded at 64 MiB.

Owner placement is configured at startup. A populated journal can move to
the four-member map through an offline copy. With checkpointing enabled,
recovery loads the checkpoint and replays its tail. SQL uses the same direct
replica protocol for its catalog and SST journals, with a keep set for
immutable SST blocks.
[Offline KV migration](kv-grpc-load.md#offline-migration-to-four-members) ·
[Direct SQL publication](datashard.md#direct-sql-publication) ·
[Native gRPC comparison](kv-grpc-load.md#direct-quorum-tablet-journal)

### Checkpoint and repair invariants for the direct journal

- A checkpoint captures request IDs and fingerprints, versions and history,
  leases, and references through a specific committed step. A replica compares
  the full keep set against hashes persisted with its records before issuing
  a receipt. If records are missing, the owner copies them from another disk
  and retries the same checkpoint.
- A replica installs the checkpoint and its local retirement boundary in the
  same durable transaction. The owner does not request physical collection
  until two distinct replicas acknowledge installation with their keep sets.
  Any blocked quorum then intersects the installation quorum. A lone, fully
  valid checkpoint can be used for recovery, but must be installed on a second
  replica before collection. The accepted head and generation survive deletion.
- Repair is tied to the owner's generation and committed journal steps. The
  target checks generation, boundary and keep set in the same write
  transaction that would insert a record. A newer checkpoint cannot pin a
  step previously retired on the same replica. The audit reads and hashes
  each target's local bytes instead of using a routed KV read.
- Records and checkpoint states up to 8 KiB are inline in replica redb.
  Larger payloads are synced in a separate VDisk before the transaction
  publishes their references. This experimental format requires fresh disks.
- Collection removes obsolete record references and queues their physical IDs
  in the same durable transaction. A background worker uses the VDisk
  tombstone log to fence each ID before punching its payload. It clears the
  queue only after the punch is synced. Restart also queues orphan appends
  left above the last committed allocator frontier.

The overwrite test checks that collection removes an expired record
while preserving a record pinned by an unchanged key. It repairs
a member that missed the writes, then recovers with that member as owner.
It checks the current values, a retained historical revision, and replay of
the last transaction with its original request ID. A separate restart test
reopens after an orphan append, after logical retirement, and after a punch
whose queue entry was still present. It checks that allocated filesystem
blocks are freed and that the pinned record and checkpoint survive.
The single-receipt process test rejects a peer's checkpoint install, stops
the owner, and checks that the expired record is still present on both disks.
The replacement owner restores from the one installed checkpoint, replays
the acknowledged transaction by its original request ID, and collects the
expired record after installation on the second member.

[YDB's distributed storage guide][guide] describes the group layouts and
[the architecture guide][schema] explains tablet channels and their history.

## Tablet recovery snapshots in YDB

The tablet executor builds a `TLogSnapshot` with schema, compaction state,
references to table parts, redo that still needs replay, and GC state. The
snapshot writer serializes and slices it into blobs. These blobs are stored in
BlobStorage with the redundancy of their groups. The tablet log records the
snapshot and its blob references. The log writer waits for successful writes of
the entry and its referenced blobs. [Executor snapshot][make-snap] · [Blob slicing][slice-snap] · [Log writer][writelog]

On restart, the tablet finds the latest log entry and uses its snapshot and
confirmation positions to reconstruct the log dependencies. The flat executor
loads the snapshot and applies the required redo. Snapshot confirmation also
feeds into the GC barrier calculation. [Log recovery][rebuild] · [Snapshot loading][load-snap] · [GC barriers][snap-gc]

FuseDB uses the same recovery pattern with a full KV state in one blob.
One metadata entry publishes both the blob and its snapshot pointer after two
replicas have synced the bytes. The new owner reads the pointer and journal
head together, then loads the snapshot and replays the tail.
[KV snapshot contract](kv-tablet.md#snapshots)

## Garbage collection in YDB

The flat executor computes how far collection can advance from the earliest
uncommitted GC delta, the snapshot confirmation position, and any held
barriers. While a new snapshot awaits confirmation, the preceding snapshot
still limits collection. The executor sends `CollectGarbage` by tablet and
channel with a `(generation, step)` barrier and `Keep` and `DoNotKeep` lists.
[Executor GC logic][snap-gc] · [Collection request][collect-request]

VDisk uses the barrier and keep flags to decide which blobs to retain. A soft
barrier allows explicitly kept blobs to survive below it. A hard barrier
overrides keep flags. The replication planner checks the same retention rules
before scheduling missing parts. VDisk compaction defers releasing obsolete
chunks while an older local storage snapshot still needs them.
[Retention rules][barrier-essence] · [Replication planner][repl-plan] · [Chunk release][chunk-release]

FuseDB uses a monotonic boundary in the KV journal. A committed checkpoint
covers the entire preceding prefix, so the tablet needs no keep list. Raft
removes that prefix from the set visible to repair. Each VDisk persists the
retired physical IDs before freeing their payload blocks.
[FuseDB GC contract](blobstorage-v1.md#journal-compaction-and-garbage-collection)

## VDisk log truncation and catch-up in YDB

For local recovery, Hull serializes its level index and chunk changes into a
`THullDbEntryPoint` and commits it to PDisk as a starting point. The VDisk log
cutter takes the minimum LSN still needed by the recovery-log consumers,
including Hull, SyncLog, and Syncer. It writes `FirstLsnToKeep` to PDisk when
that bound permits a cut. [Hull entry point][hull-entry] · [Recovery log cutter][log-cutter]

VDisk-to-VDisk catch-up uses `SyncLog`. If a peer's `syncedLsn + 1` precedes
the available log, YDB switches to `FullSync`. This reads a Hull snapshot of
blob metadata, generation blocks, and GC barriers in batches. It applies GC
retention rules to the blob metadata it sends. [SyncLog decision][sync-decision] ·
[FullSync filtering][full-filter] · [Batch scan][full-batch] · [Index stages][full-stages]

FuseDB puts local recovery and peer catch-up on the same Raft snapshot. It
saves the applied metadata and drops the covered log prefix in one redb
transaction. A lagging peer installs that snapshot and replays newer entries.
The snapshot includes compaction and GC state, and VDisk `repair` copies live
blob payloads separately. [Raft snapshot contract](blobstorage-v1.md#raft-metadata-snapshots)

[writelog]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet/tablet_req_writelog.cpp#L143-L233
[commit]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet/tablet_sys.cpp#L1436-L1485
[put]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/dsproxy/dsproxy_put.cpp#L121-L169
[strategy]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/dsproxy/dsproxy_put_impl.cpp#L16-L49
[flush]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/pdisk/blobstorage_pdisk_impl_log.cpp#L901-L975
[vdisk-put]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeleton.cpp#L1159-L1172
[buffered-write]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/pdisk/blobstorage_pdisk_writer.cpp#L13-L31
[flush-completion]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/pdisk/blobstorage_pdisk_blockdevice_async.cpp#L576-L608
[huge-write]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhuge.cpp#L225-L260
[huge-log]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeleton.cpp#L1264-L1280
[io-submit]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/pdisk/blobstorage_pdisk_blockdevice_async.cpp#L311-L348
[io-depth]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/pdisk/blobstorage_pdisk_config.h#L236-L259
[block-start]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet/tablet_sys.cpp#L98-L112
[block]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/dsproxy/dsproxy_block.cpp#L64-L92
[block-log]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeleton.cpp#L1563-L1585
[block-check]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/hullop/blobstorage_hull.cpp#L172-L190
[guide]: https://ydb.tech/docs/en/contributor/distributed-storage
[schema]: https://ydb.tech/docs/en/contributor/general-schema
[make-snap]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_executor.cpp#L3310-L3415
[slice-snap]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/logic_snap_main.h#L63-L82
[rebuild]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet/tablet_req_rebuildhistory.cpp#L430-L476
[load-snap]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_boot_snap.h
[snap-gc]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_executor_gclogic.cpp#L256-L267
[collect-request]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_executor_gclogic.cpp#L410-L474
[barrier-essence]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_essence.cpp#L81-L110
[repl-plan]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/repl/blobstorage_hullrepljob.cpp#L189-L218
[chunk-release]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/hullop/hullcompdelete/blobstorage_hullcompdelete.cpp#L10-L31
[hull-entry]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcommit.h#L230-L247
[log-cutter]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.cpp#L122-L153
[sync-decision]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogreader.cpp#L34-L48
[full-filter]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/skeleton/blobstorage_syncfull.cpp#L22-L32
[full-batch]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/skeleton/blobstorage_syncfull.cpp#L112-L145
[full-stages]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/blobstorage/vdisk/skeleton/blobstorage_syncfull.cpp#L163-L201
