# FuseDB networking

FuseDB supports a loopback PostgreSQL listener and a static TCP transport for
three BlobStorage members. PostgreSQL uses in-process DataShard calls. TLS
for SQL and mTLS for member RPC are deferred.
[SQL guide](datashard.md#run-with-psql) · [Local BlobStorage guide](blobstorage-local.md)

## Lessons from YDB

YDB clients use gRPC with a bootstrap endpoint and a database path. Discovery
returns serving endpoints and their locations and load. The SDK chooses an
endpoint when it creates a session and keeps that session on the chosen node.
YDB streams query results with bounded buffering for slow clients. The
experimental PostgreSQL wire interface has been removed in the revision
studied here. [Discovery API][ydb-discovery] · [Session balancing][ydb-balancing] · [Query flow control][ydb-flow] · [PostgreSQL status][ydb-pg]

YDB nodes exchange serialized actor messages through Interconnect over TCP,
using stable node IDs and separate logical channels with in-flight limits.
An interrupted connection can leave delivery ambiguous, so callers still
need deadlines and a way to recover or retry safely. FuseDB will adopt those
properties using explicit RPCs and bounded queues. [Interconnect delivery][ydb-interconnect] · [Interconnect configuration][ydb-interconnect-config]

## 1. PostgreSQL protocol on localhost

- Enable PostgreSQL and DataShard on a node with `--pg 127.0.0.1:5432`.
  The listener accepts only numeric loopback addresses and trusts local
  clients. The PostgreSQL frontend limits concurrent sessions and applies
  deadlines for startup and I/O.
- Verify that `psql` connecting to `127.0.0.1:5432` can create a table,
  insert and read rows, and read the same committed rows after restart.
- Add PostgreSQL extended query for typed parameters and verify it with
  `psycopg` and `tokio-postgres` against the supported SQL subset. Keep
  routing through the DataShard catalog. Add SQL user authentication and
  TLS before supporting SQL access from untrusted networks.

## 2. BlobStorage on three hosts

- Use long-lived gRPC connections over cleartext HTTP/2 and versioned
  Protobuf messages. Configure a static map from each member ID to its
  addresses. Bind internal RPCs to a dedicated, isolated cluster network
  and restrict reachability to the cluster hosts. The initial deployment
  trusts those hosts. The configured IDs are routing keys. Peer identity
  verification with mTLS belongs to a later stage. Revisit discovery when
  endpoints change dynamically or there are multiple SQL frontends.
- Carry Raft heartbeats, elections, log messages, and `ReadIndex` on
  connections separate from snapshot, SST, and repair transfers. Bound
  per-peer queued and in-flight bytes, stream large transfers in chunks,
  and give requests explicit deadlines. Measure queue wait and RPC latency
  under replication and repair load.
- Acknowledge Raft transport delivery when the message enters the receiver's
  queue. Preserve the write contract: wait for two durable VDisk copies
  before committing publication in Raft. After a lost reply, retry supported
  writes with the same operation ID and payload. SQL commands have no stable
  ID across submissions, so report an unknown outcome and leave replay to
  the caller.
- Verify that a snapshot transfer and repair leave Raft heartbeats and
  reads responsive on a healthy quorum. Stop the leader during a transfer,
  confirm the new leader can read acknowledged writes, and verify that the
  restarted member catches up. Also verify that an isolated minority cannot
  confirm writes or linearizable reads.

### Configure the cluster

On each host run `fusedb init ROOT MEMBER` once, with its own data
directory and a unique member ID from 1 to 3. Copy the same `members.conf` into
each `ROOT`. Each row lists the member ID followed by four numeric socket
addresses in the order Raft, snapshot, peer, client. Use the addresses of the
isolated cluster interfaces. Limit access to the four ports to the trusted
hosts. The listed addresses serve both as bind addresses on the numbered host
and as dial targets for the other hosts.

```text
# ID  RAFT            SNAPSHOT        PEER            CLIENT
1     10.42.0.11:7441 10.42.0.11:7442 10.42.0.11:7443 10.42.0.11:7444
2     10.42.0.12:7441 10.42.0.12:7442 10.42.0.12:7443 10.42.0.12:7444
3     10.42.0.13:7441 10.42.0.13:7442 10.42.0.13:7443 10.42.0.13:7444
```

Start `fusedb serve ROOT MEMBER` on each host. Add `--pg 127.0.0.1:5432` on
the node serving SQL. Use `fusedb status ROOT MEMBER` to identify the leader.
Install `members.conf` before serving or sending requests. To upgrade a group
from the Unix transport, stop the old processes, add `members.conf` to the
existing root, and start each member with `fusedb serve`. The disk layout and
Raft data format are compatible. Stale sockets in that directory can be
removed after the old processes stop.

The `fusedb.storage.v1` gRPC service wraps Raft protobuf and the existing
version-specific FuseDB peer and client payloads. Run the same FuseDB build on
all three hosts. Connections are reused per endpoint. Each Raft sender queues
up to 32 control messages per destination, with a 2 MiB cap per message and a
250 ms RPC deadline. Each destination has a separate snapshot sender queue
with one waiting message. Snapshot, peer and client payloads travel in chunks
of at most 64 KiB and are reassembled in memory, with a per-message cap of
128 MiB plus 64 KiB. The receiver admits one snapshot transfer, up to 16 peer
RPCs, and up to the configured client worker count at a time per member. It
bounds aggregate peer request bytes to the message cap plus 4 MiB. Snapshot
and peer RPCs have 10-second deadlines and client RPCs have 15-second deadlines.
Snapshot installation still runs on the Raft thread after admission and
includes writing the checkpoint to disk.

For up to 15 seconds after a peer transport failure, replica stores and
remote reads try that peer second. A normal response from that peer clears
the penalty if its request started at or after the latest failure. Both peers
remain eligible for fallback, and publication still requires two durable
copies.

### Run the local network tests

```sh
cargo test --locked --release --test blobstorage_local network:: -- --test-threads=1
```

The integration tests use three processes with separate VDisk directories and
loopback addresses. The failure test stalls the snapshot stream, issues
quorum-backed reads, then kills the leader. It checks the acknowledged blob
after election, the lagging member's checkpoint, orphan collection from the
installed snapshot, and repair on its VDisk. A retry of the unpublished write
gets a fresh physical ID. One remaining member cannot confirm reads or writes.
The SQL test checks `tokio-postgres` and, when installed, `psql` over loopback
TCP, including cross-shard inserts and restart of the SQL/DataShard node.

The local network test `grpc_failover_during_reads_and_writes_preserves_acknowledged_blobs`
kills the leader during a concurrent reader and writer run. It verifies all
24 values after election and retries each write with its original key, epoch
and payload to verify that its physical ID did not change.

The cross-shard failover test blocks publication of the catalog decision
after the participants durably prepare, then stops the Raft leader. With
the DataShard owner still running, recovery advances the catalog epoch and
the first range read after election sees neither row. Retrying the original
request ID and payload commits both rows. A further retry returns the stored
result. A separate test blocks one participant's finish after the catalog
decision commits and the other participant applies it. It restarts the
DataShard owner, verifies that range and split requests cannot bypass recovery,
then unblocks the finish and checks both rows and the original request result.

### Run on an isolated three-host test group

For the KV application path, see the [KV gRPC load and failover drill](kv-grpc-load.md#run-on-three-isolated-hosts).

Use the [BlobStorage gRPC load driver](blobstorage-grpc-bench.md#three-isolated-hosts)
for the paired write benchmark and leader-loss verification. Use fresh data
directories, one build, and a separate tablet for the following catch-up and
repair checks.
Capture `fusedb metrics ROOT MEMBER` for each member before and after each
phase. The counters and histograms reset when that member restarts. RPC
admission uses `try_acquire`, so saturation appears as a rejection count.
Raft inbox queue time, replica disk lock and `sync_data` time, peer store RPC
time, and proposal-to-apply time have separate histograms.

1. Start two members, fence the test tablet, and issue `put` requests to the
   leader. Save each confirmed key and value. Run `raft-checkpoint` on both
   members, then start the third and check its checkpoint boundary.
2. Continue writes and reads while stopping the leader. Record the election
   time, reissue writes with an ambiguous outcome using the same tablet, key,
   epoch and payload, and check every previously confirmed value through the
   new leader. Restart the stopped member and track its checkpoint and repair.
3. Run `repair ROOT LEADER TARGET` through every page while measuring read
   latency. Record `next` cursors and repaired counts. Stop both peers of the
   leader and verify that both a read and a new write fail to confirm. Restore
   quorum and verify the confirmed keys again.

[ydb-discovery]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/public/api/protos/ydb_discovery.proto#L11-L57
[ydb-balancing]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/docs/en/core/recipes/ydb-sdk/balancing.md#L1-L6
[ydb-flow]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/grpc_services/query/rpc_execute_query.cpp#L352-L414
[ydb-pg]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/docs/en/core/postgresql/intro.md
[ydb-interconnect]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/docs/en/core/contributor/actor-system/events-and-messaging.md#L176-L205
[ydb-interconnect-config]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/protos/config.proto#L495-L557
