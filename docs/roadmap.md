# FuseDB roadmap

## Scope

Build an OLTP database inspired by YDB: tablets own logical state, BlobStorage
groups replicate immutable blobs, and VDisks store each replica using normal
files. The initial cluster uses three replicas on separate hosts. PDisk,
erasure coding, OLAP, Topics, and CDC are outside the initial scope.

## 0. Local VDisk

- [x] Append immutable records to bounded segment files, with checksums and a
  sync before acknowledging writes. Use an in-memory index for the prototype.
- [x] Test reopen, segment rotation, retry semantics, recovery of a partial
  last record, and rejection of corrupted data.
- [x] Add a seeded crash model that can interrupt writes and syncs. Compare
  recovery against a simple reference model, including ambiguous writes whose
  client did not receive a reply.
- [x] Record the last published segment in a checksummed, atomically replaced
  inventory. Detect the loss of a segment, including the latest one, as
  long as the inventory remains present. Open legacy directories without an
  inventory by scanning the existing files and then creating one.
- [x] Store the closed-segment index in redb with a 16 MiB page cache. Commit
  blob locations and the sealed segment's length in the same transaction. At
  startup, check indexed file lengths and scan unindexed files one segment at
  a time. The active segment uses an in-memory map.
- [x] Add a [reproducible VDisk benchmark](vdisk-bench.md) and record initial
  peak memory, reopen time, rebuild bandwidth, and Put latency at rotation.
- [x] Add explicit durable batches to VDisk and test recovery across a
  segment boundary.
- [ ] Repeat on target hardware and at terabyte scale before claiming support
  for large disks.

The crash tests exercise the same append and recovery code as the Linux VDisk.
The model distinguishes writes visible to the OS from synced data and
directory entries. It can retain a prefix of unsynced appends on simulated
power loss and model interruptions around atomic inventory replacement and an
index transaction. The simulator models an index commit as all-or-nothing. It
does not model arbitrary sector corruption, reordered bytes, or hardware that
reports successful syncs without making them durable.

## 1. Replicated BlobStorage

- [x] Define the [BlobStorage v1 contract](blobstorage-v1.md): publish only
  after two durable copies and a Raft metadata commit; fence tablets through
  the metadata log and use linearizable reads to establish absence.
- [x] Implement and test a deterministic metadata state machine for committed
  fences, reservations, publication, and replay.
- [x] Run three Raft nodes with persistent journals and local VDisks in one
  process. Test replica loss, restart, request retries, partitions, fencing,
  and repair over an in-process transport.
- [x] [Compare the YDB write path](ydb-write-path.md) and remove `Reserve`
  from new writes. Allocate IDs locally, stage copies in parallel, and commit
  a single Raft publication per new blob.
- [x] Stage and propose batches of independent writes in the in-process group.
  [Benchmark](blobstorage-bench.md) their throughput and latency with concurrent
  clients.
- [x] Group independent local and gRPC replica writes in a bounded writer.
  [Measure throughput, tail latency and syncs per write on loopback](blobstorage-grpc-bench.md).
- [x] Run a [local group](blobstorage-local.md) as three processes. Verify
  automatic elections, failover, and paginated repair after a process crash.
- [x] Run three BlobStorage processes over gRPC/Protobuf with static addresses
  and separate Raft and bulk connections. On loopback, verify leader failure
  during snapshot transfer, snapshot catch-up, repair, and minority behavior.
  [Transport setup](networking.md#2-blobstorage-on-three-hosts)
- [x] Repeat the [replica batching A/B, leader loss, snapshot catch-up, and repair tests](blobstorage-grpc-bench.md#yandex-cloud-configuration)
  on three spread VMs using an isolated network across three zones.
- [ ] Add mTLS peer authentication before exposing member RPC to untrusted
  networks.
- [x] Collect retired journal payloads on each local VDisk with persistent
  tombstones that prevent late repair from restoring retired IDs.
- [x] [Checkpoint Raft metadata](blobstorage-v1.md#raft-metadata-snapshots),
  truncate covered log entries, and let lagging members install the snapshot.
- [x] Run local VDisk GC automatically, including after Raft catch-up.
- [x] Run concurrent client RPCs with a bounded local worker pool.
- [x] Reserve a separate Raft control queue and apply operation deadlines from
  client enqueue time.
- [x] Validate Raft snapshot metadata on restart and before passing incoming
  snapshots to Raft.
- [x] Bound dead-connection detection with HTTP/2 keepalive and prefer
  responding peers during an outage. [Three-guest failover measurements](kv-grpc-load.md#raft-failover-on-three-firecracker-microvms).
- [x] Reclaim SST copies that reached disk before the stage commit once the
  reservation is retired.
- [x] Sweep unpublished physical IDs, including interrupted `Put` and
  `PutSnapshot`, through Raft before reclaiming their payloads.
- [x] Store consecutive retired physical IDs as exact ranges in Raft metadata
  and snapshots.
- [ ] Reclaim segment metadata and retired IDs.

## 2. Tablets and OLTP

- [x] Run an [etcd-style KV tablet](kv-tablet.md) in a separate local process
  with linearizable point and prefix reads, revision comparisons, and atomic
  multi-key mutations. Recover from the committed journal and test lost
  replies, owner fencing, and BlobStorage leader failover.
- [x] Publish [replicated KV snapshots](kv-tablet.md#snapshots) with a fenced
  pointer and recover from the latest checkpoint plus the journal tail.
- [x] [Compact the tablet journal](kv-tablet.md#compact-the-journal) after a
  committed checkpoint and verify recovery after collecting the retired blobs.
- [x] Run KV snapshots and compaction automatically and verify maintenance
  resumes after owner and leader loss. [Measure local tail latency](kv-maintenance-bench.md).
- [x] Route a logical KV namespace by [static key ranges](kv-tablet.md#route-by-key),
  page across shards, and recover an individual shard behind the same endpoint.
- [x] Serve KV from the unified node with a [versioned gRPC API and Rust client](kv-tablet.md#serve-kv-over-grpc).
  Verify routing, owner fencing, and duplicate request recovery across endpoints.
- [x] Exercise [KV over gRPC under mixed load](kv-grpc-load.md) with snapshots,
  journal compaction, Raft leader loss, and owner transfer across local processes.
- [x] Repeat the [KV gRPC load and failover drill](kv-grpc-load.md#yandex-cloud-results)
  on three spread VMs using an isolated network across three zones.
- [x] Add [revision history and resumable `Watch`](kv-tablet.md#historical-reads-and-watch)
  for one KV tablet. Preserve the window across snapshots and owner transfer.
- [x] Add [durable KV leases](kv-tablet.md#leases) with renewal, revocation,
  leased puts, and automatic expiration.
- [x] Store KV checkpoint values in replicated disk blocks and prepare
  checkpoints in the background. Verify journal-tail recovery, physical GC
  under overwrites and deletes, and owner transfer. [Local measurements](kv-grpc-load.md#disk-checkpoint-staging-and-mixed-load-latency).
- [x] Prototype a [direct per-tablet quorum journal](ydb-write-path.md#direct-quorum-journal-for-kv-tablets)
  for native KV. Verify generations, request replay and disk-backed large reads
  after owner transfer, and compare with the Raft baseline and etcd.
- [x] Add checkpoint recovery, durable GC barriers and epoch-aware repair to
  the direct journal. [Verify three local copies and byte-for-byte restart](kv-grpc-load.md#capacity-and-restart).
- [x] Return freed direct-journal payload blocks to the filesystem after a
  durable tombstone and resume interrupted punches on restart.
- [x] [Migrate a populated KV journal to a four-member placement](kv-grpc-load.md#offline-migration-to-four-members)
  and verify all copies after restart.
- [x] Exercise cross-tablet SQL publication on [direct tablet quorums](datashard.md#direct-sql-publication)
  with process faults, SST recovery and a local Raft A/B.
- [x] Use direct tablet quorums for SQL and remove the Raft-backed SQL path.
- [x] Measure SQL owner transfer during the mixed load phase.
- [ ] Evaluate etcd wire compatibility for the KV API.
- [x] Add [DataShard](datashard.md) with typed rows, point reads, range scans,
  and single-shard transactions that survive owner replacement.
- [x] Persist a versioned table catalog and static key-range routing for row
  tables. [YDB schema and DataShard comparison](ydb-datashard.md)
- [x] Store DataShard rows in [replicated SST blocks](datashard.md#sst-storage-and-recovery)
  with selective reads, fenced manifest publication, and background
  compaction and GC. [Measure memory, recovery, and tail latency](datashard-sst-bench.md).
- [x] Bound the point-read block cache, pace background I/O, and cap write
  admission by shard memtable size. Profile latency by lookup path and
  maintenance state under concurrent client load.
- [x] Run row-table shards in parallel with bounded queues and measure
  catalog and shard queue latency separately.
- [x] [Split a shard manually](datashard.md#shard-queues-and-manual-split)
  with durable child checkpoints and an atomic catalog switch. Verify
  recovery before and after that switch.
- [x] Collect storage from retired source tablets after split. Verify
  collection when a replica returns and after restart before physical punch.
- [x] Share the catalog read barrier among queued requests and measure catalog
  lock wait and read barrier time separately. [Local measurements](datashard-sst-bench.md#catalog-barrier-batching-before-the-single-process-node)
- Compare Blocked Bloom and Binary Fuse on the target workload.
- [x] Add opt-in size-based automatic splits using the durable split workflow.
- [x] Add opt-in [cross-shard writes](datashard.md#cross-shard-writes) in one
  BlobStorage group with explicit isolation and recovery semantics.

## 3. SQL

- [x] Expose the [initial SQL subset](datashard.md#run-with-psql) through the
  PostgreSQL simple-query protocol. Verify table creation, multi-row insert,
  owner restart, and reading committed rows through `psql`.
- [x] Add an opt-in PostgreSQL listener on loopback TCP and verify `psql`
  round trips and recovery after restart. [TCP setup](networking.md#1-postgresql-protocol-on-localhost)
- [x] Add PostgreSQL extended query for typed parameters and test with
  `psycopg` and `tokio-postgres`.
- [x] Compose BlobStorage, DataShard and PostgreSQL in one `fusedb` process
  per node. Route colocated requests in-process and remove Unix sockets.
  [Node design](node.md)
- [ ] Add SQL authentication and TLS for access from untrusted networks.
