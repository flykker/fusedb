# KVTablet

FuseDB exposes a flat, lexicographically ordered space of byte keys. A local
KV router maps non-overlapping key ranges to tablets backed by BlobStorage.
Each tablet owns its index, journal, snapshots, and revisions. Routing by key
range follows YDB's row-oriented tables. Revisions and compare-and-swap follow
the etcd API model. [YDB row-table partitioning](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/docs/ru/core/concepts/datamodel/_includes/table.md#L39-L54) · [etcd data model](https://etcd.io/docs/v3.6/learning/data_model/)

## Serve KV over gRPC

Start a [three-member group](blobstorage-local.md). On the KV owner, use
`--kv` on the same `fusedb serve` command that starts BlobStorage. For example,
tablet `100` serves keys below `m`, and tablet `101` serves `m` and all higher
keys. Omit `--kv-split` to serve all keys with tablet `100`.

```sh
fusedb serve "$root" 1 --kv 127.0.0.1:50051 100 --kv-split m 101
```

`--kv-split KEY TABLET` is repeatable in increasing byte order. The CLI takes
UTF-8 split keys. Rust callers of `node::serve` can configure byte boundaries
through `kv::grpc::Options`. Reserve unused tablet IDs in `1..2^63` for KV.
Start only one KV owner per configured namespace. Keep the tablet IDs and
boundaries when moving the endpoint to another group member. The old owner
returns `StaleEpoch` after the replacement fences its tablet. Each owner
replays its journal before the endpoint starts serving. Use a successful `Get`
to check readiness, since TCP can connect while replay is still in progress.

The endpoint can coexist with `--pg` on the same node. Specify a loopback
address or a concrete address on the isolated network of trusted hosts. The
service uses cleartext HTTP/2 without authentication. `SIGINT` and `SIGTERM`
stop the endpoint with the node.

The [Protobuf service](../proto/kv.proto) exposes `Get`, `Range`, `Put`,
`Delete`, `Txn`, `Watch`, and `Lease` with byte keys and values. Run these
commands from the repository root with `grpcurl` installed.

```sh
grpcurl -plaintext -import-path proto -proto kv.proto \
  -d '{"requestId":"1","key":"YQ==","value":"Yg=="}' \
  127.0.0.1:50051 fusedb.kv.v1.KeyValue/Put
grpcurl -plaintext -import-path proto -proto kv.proto \
  -d '{"key":"YQ=="}' 127.0.0.1:50051 fusedb.kv.v1.KeyValue/Get
```

Use `fusedb::kv::grpc::Client` with Tokio from Rust. The client can be cloned
to reuse its HTTP/2 channel from concurrent tasks.

```rust
use fusedb::kv::grpc::Client;

async fn write() -> Result<(), Box<dyn std::error::Error>> {
    let kv = Client::connect("127.0.0.1:50051".parse()?).await?;
    let result = kv.put(1, b"a".to_vec(), b"b".to_vec()).await?;
    assert_eq!(kv.get(b"a".to_vec()).await?.entry.unwrap().mod_revision, result.revision);
    Ok(())
}
```

Mutations require an explicit request ID. Clients supply IDs that are unique
within the target tablet. The same ID and transaction return the stored
result after a retry or owner change. A different transaction with the same ID
returns `RequestConflict`. On `OutcomeUnknown`, a deadline, or a lost
connection, retry the same ID and payload against the current owner. The Rust
client returns these errors to the caller. Other gRPC clients can decode
`ErrorDetail` from the `fusedb-kv-error-bin` response trailer. An admission
rejection returns `Overloaded` before adding work to the tablet queue.

The range cursor is an exclusive byte key. `Range` returns a revision when
the namespace has one tablet. A page from a sharded namespace has one read
barrier per visited tablet and no shared revision. `Txn` requires all keys in
its comparisons and both branches to route to the same tablet. The limits
below apply to gRPC too, with a 5 MiB cap per encoded request or response.
`--kv-snapshot-entries` sets the journal-entry threshold for disk
checkpoints, defaulting to 256. Set it to `0` to disable automatic checkpoints.

The [gRPC load driver](kv-grpc-load.md) measures latency under maintenance and
checks acknowledged writes across Raft leader loss and owner transfer.

### Historical reads and Watch

Set `revision` on `Get` or `Range`, or use Rust `get_at` and `range_at`. The
reply reports the requested revision. Revision `0` is the empty initial
state for a tablet that still retains it. To page through a consistent range,
pass the same revision and each returned `next` cursor. The full prefix must
fit on one tablet for `Range` at an explicit revision and for `Watch`.
`CrossShardRange` indicates a prefix that spans tablet boundaries.

Each tablet retains up to 256 change revisions in an 8 MiB history budget,
including previous values and deletes. `RevisionCompacted { oldest }`
reports the earliest usable revision and `FutureRevision { current }`
reports the head. A snapshot preserves the history window and journal
compaction preserves the window stored in the checkpoint. On upgrade from a
V1 snapshot, that snapshot's revision is the earliest recoverable revision.
The gRPC owner can restore V1 and V2 snapshots. Its first disk checkpoint
converts the restored state to the disk format. Upgrade all BlobStorage members
before starting a gRPC owner that can publish this format. After publication,
every owner of that tablet needs a binary that supports disk checkpoints.

Open `Watch` with a prefix and an exclusive `after_revision` cursor. Omit the
cursor to start at the current head. Each reply covers all matching changes
through its revision and carries all matching events from at most one
transaction. Empty replies convey the starting revision or progress through
revisions that did not match the prefix. Process the whole batch before
persisting its cursor. After a disconnect or owner transfer, reconnect to the
current owner and pass the last processed cursor. If it has been compacted,
get a fresh revision with `Get` on any key routed to that tablet. Rebuild with
`Range` at that revision, then resume from it.

The service admits up to 16 watch streams per node. Caught-up streams check
the tablet every 250 ms with the same read barrier and bounded mailbox as
unary calls. A slow reader can fall behind the retained window.

For example, a reader that has processed revision `42` can resume a watch on
the prefix `a` with the following command.

```sh
grpcurl -plaintext -import-path proto -proto kv.proto \
  -d '{"prefix":"YQ==","afterRevision":"42"}' \
  127.0.0.1:50051 fusedb.kv.v1.KeyValue/Watch
```

### Leases

Use `grant_lease`, `keep_alive`, `put_with_lease`, and `revoke_lease` from the
Rust client or the corresponding operations of the `Lease` RPC. Grant
accepts a TTL of 1 ms to 24 h and uses the request ID as the lease ID. Lease
IDs are local to a tablet. Use a routing key in that tablet for every
operation. For a leased put, the key being written is the routing key.
Each tablet allows up to 1,024 active leases and up to 32 attached keys per
lease. A plain put or delete detaches the key from its lease.

Lease operations share the same deduplication ID space as `Put`, `Delete`
and `Txn`. Use a new request ID for each renewal and repeat that ID for any
ambiguous retry. Renewal extends the deadline by the grant's TTL from the
current time without shortening the stored deadline. It fails once that
deadline has passed. Expiration and revocation delete all attached keys in
one revision and emit ordinary delete events to `Watch`. Reads see those
deletions after they commit, so expiration can be delayed by loss of quorum
or owner downtime. Keep owner clocks synchronized. Deadlines are Unix
milliseconds and the replacement owner resumes expiration even when
automatic snapshots are disabled.

```rust
let key = b"sessions/alice".to_vec();
let lease = kv.grant_lease(100, key.clone(), 30_000).await?;
kv.put_with_lease(101, key.clone(), b"online".to_vec(), lease.lease_id).await?;
kv.keep_alive(102, key, lease.lease_id).await?;
```

### YDB design reference

YDB's KeyValue frontend resolves a volume and partition through SchemeCache,
then sends the request to the resolved tablet through `NTabletPipe`. The
frontend maps a tablet's in-flight limit to `OVERLOADED` and reports a lost
pipe to the caller. FuseDB applies the same separation between routing,
admission, and execution. A static byte-range map selects a bounded in-process
mailbox, and a worker per tablet serializes mutations and checkpoint work.
The service preserves distinct `Overloaded`, `StaleEpoch`, and
`OutcomeUnknown` results so clients can handle retries with the original ID.
[YDB public service](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/public/api/grpc/ydb_keyvalue_v1.proto) · [SchemeCache lookup, tablet dispatch, and overload](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/grpc_services/rpc_keyvalue.cpp#L1125-L1189) · [Pipe failure handling](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/grpc_services/rpc_keyvalue.cpp#L1241-L1262)

YDB DataShard passes a fixed read version to its range iterator and persists
a low watermark as it removes old MVCC versions. FuseDB uses the same
principles for historical pagination and retains a bounded window of before
and after images. YDB also separates delivery of change records from table
reads and validates expiration settings at schema admission. FuseDB delivers
watch batches from the KV journal's retained revisions and schedules lease
deletions on the tablet that owns the keys.
[Read iterator](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard__read_iterator.cpp#L609) · [MVCC watermark](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard_snapshots.cpp#L368) · [Change exchange](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/change_exchange.h#L51) · [TTL validation](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/schemeshard/schemeshard_validate_ttl.cpp#L93)

## Route by key

Start a three-process BlobStorage group and wait for a Raft leader. The commands
below use the `root` shell variable from the [local BlobStorage guide](blobstorage-local.md).
Reserve two unused tablet IDs, `100` and `101`, for the KV journals.
These low-level KV diagnostics use separate test workers from the same binary.

```sh
"$bin" kv serve-shard "$root" 100 & left_pid=$!
"$bin" kv serve-shard "$root" 101 & right_pid=$!
"$bin" kv serve-router "$root" store 100 m 101 & router_pid=$!
```

Keys below `m` go to tablet `100`, and `m` and higher keys go to tablet `101`.
Wait for `get` against both ranges to succeed before writing. Clients use the
same instance name `store` for all keys.

```sh
"$bin" kv put "$root" store 1 alice left
"$bin" kv put "$root" store 2 m boundary
"$bin" kv put "$root" store 3 zoe right
"$bin" kv get "$root" store zoe
"$bin" kv range "$root" store '' 2
"$bin" kv range "$root" store '' 2 m
"$bin" kv txn "$root" store 4 put alice updated put bob left
```

`serve-router ROOT INSTANCE FIRST_TABLET [SPLIT_KEY TABLET]...` takes strictly
increasing split keys in byte order and distinct tablet IDs. Each split key is
inclusive for the tablet that follows it. The CLI takes UTF-8 arguments. Rust
callers can pass arbitrary byte keys via `kv::local::Split`. Reuse the same map
on router restart. Split keys and tablet IDs are static for a populated
namespace. Changing the map would require migrating the affected data and
request history. Reserve each tablet for its assigned range.

- `Get`, `Put`, and `Delete` go directly to the shard containing the key. A
  `Get` reply carries that shard's revision. Revisions and mutation request
  IDs are scoped to the shard. Retry a mutation with the same ID and payload.
- `Range` visits intersecting shards in key order and returns one ordered
  page honoring the prefix, exclusive `after` cursor, and limit. In Rust the
  router returns `Reply::ShardedRange { entries, next }`. `next` is the last
  key returned when more data was observed. Each shard read has its own
  linearizable barrier. The page has no global revision or shared point-in-time
  view. If a shard needed to construct the page is unavailable, the request
  fails without returning a partial page.
- `Txn` checks all comparison keys and all keys in both branches before
  dispatch. They must belong to one shard, otherwise it returns
  `CrossShardTransaction`. An empty transaction uses the first shard.
- `snapshot ROOT INSTANCE ROUTING_KEY` and `compact ROOT INSTANCE ROUTING_KEY`
  target the shard containing the given key. The key need not exist. Automatic
  maintenance runs independently on each owner. `serve-shard ROOT TABLET
  [SNAPSHOT_ENTRIES]` accepts the same snapshot threshold as `serve`.

Restart a stopped shard with the same tablet ID. It fences its previous owner
and replays its own state from BlobStorage. The router keeps the same endpoint
and map. A request for a different shard can succeed while that owner is down.

```sh
kill "$right_pid"
wait "$right_pid" || true
"$bin" kv serve-shard "$root" 101 & right_pid=$!
```

## Run a single tablet

Start a three-process group and wait for its Raft leader. The commands below
reuse the `root` shell variable from the group guide. Choose a tablet ID
reserved for KV, such as `100` in a fresh group. [Local BlobStorage guide](blobstorage-local.md)

```sh
"$bin" kv serve "$root" a 100 & kv_pid=$!
```

Wait for `get` to print `revision=0` and `not found` before running the writes.

```sh
"$bin" kv get "$root" a /config/timeout
"$bin" kv put "$root" a 1 /config/timeout 30
"$bin" kv txn "$root" a 2 cmp /config/timeout 1 \
    put /config/timeout 45 put /config/retries 3
"$bin" kv get "$root" a /config/timeout
"$bin" kv range "$root" a /config/
```

The transaction gives both keys `mod_revision=2`. `cmp KEY 0` matches an
absent key. The CLI also accepts `del KEY` in a transaction and `else` to start
its failure branch. Use `delete ROOT INSTANCE REQUEST_ID KEY` to delete a
single key. The CLI accepts UTF-8 arguments. The Rust `kv::local::call` API
supports arbitrary byte keys and values.

To move the tablet, stop its process and start it with the same tablet ID.
An instance name selects the loopback endpoint and can change on restart. If you
start a new instance before stopping the previous one, the previous instance
returns `StaleEpoch` once the new fence commits.

```sh
kill "$kv_pid"
wait "$kv_pid" || true
"$bin" kv serve "$root" b 100 &
```

Once `get` succeeds on instance `b`, retry the transaction.

```sh
"$bin" kv txn "$root" b 2 cmp /config/timeout 1 \
    put /config/timeout 45 put /config/retries 3
```

The repeated request returns the original result (`succeeded: true`, revision
2). The diagnostic services bind to loopback TCP, write address files into
the private cluster directory and trust local callers. Reserve the tablet ID for
this process. Direct BlobStorage writes to its keys can break the journal.

## Tablet API and recovery

- `Get` and `Range` read the latest state at a Raft read barrier. Each reply
  includes the tablet revision, even for an empty read. Each returned entry
  includes its `mod_revision`. A failed barrier returns `Unavailable`.
- `Range` filters by prefix. An empty prefix scans all keys. Pass `limit` and
  optional `after` (exclusive) to page through results. `next` supplies the
  cursor when more entries were visible. Each page has its own read barrier,
  so concurrent writes can change what appears on later pages.
- `Txn` evaluates all `mod_revision` comparisons against one state, then
  applies the selected branch atomically. `Put` and `Delete` wrap unconditional
  single-key transactions. A transaction that writes a value or removes an
  existing key increments the revision once. Writing identical bytes still
  counts as a write. An empty branch or a delete of an absent key leaves the
  revision unchanged. Limits are 4 KiB per key, 64 KiB per value, 32 compares
  and 32 mutations per branch, and 64 entries per range page. A branch may
  mutate each key at most once.
- Each new mutation request, including a no-op, publishes one immutable
  journal record with its transaction and result. Request IDs are `u64` and
  unique within the tablet across clients and epochs. Repeating an ID with
  the same transaction returns the original result. Reusing it with a
  different transaction returns `RequestConflict`. After `OutcomeUnknown` or
  a lost connection, repeat the same request ID and transaction against the
  current owner.

At startup, the owner advances the tablet epoch through `Fence`, reads the
committed journal head and checkpoint pointer at a single read barrier, then
loads the checkpoint and replays the contiguous tail into an in-memory index.
Without a checkpoint, replay starts at the first record. The journal sequence
counts requests and legacy inline snapshots. The revision counts transactions
that changed state. Before each operation the owner validates
its epoch and catches up to the journal head, which can include a write whose
reply was lost. The BlobStorage publication itself checks the epoch for new
records, so a takeover between the read barrier and the write cannot let an
old owner publish. Confirmed writes have two synced copies and a committed
publication.

## Disk checkpoints for gRPC

The gRPC owner keeps ordered keys, value locations, request fingerprints and
results, leases, and a bounded history index in memory. Fresh values resolve
to the replicated journal record that wrote them. A checkpoint packs values
from the journal and legacy inline snapshots into immutable blocks of up to
1 MiB. Previously published blocks are reused while the index or history
references them. Partly live blocks keep their original size, so overwrites
and deletes can leave reclaimable space pinned by another value in a block.

The owner stages two synced copies of each new block and of the manifest.
It then uses a single Raft command to switch the manifest and retire the
covered journal and unreferenced blocks. Recovery loads the manifest and
replays the journal tail. `Get`, `Range`, and historical reads fetch value
bytes as needed. The shard worker captures the index and history, then a
background worker reads, packs, and stages the referenced data. Only one
checkpoint per shard can stage at a time. Requests continue during staging.
The shard worker publishes the checkpoint and updates references in its
current index and history, preserving mutations in the journal tail. After
an ambiguous publication it restores the committed manifest and replays that
tail before serving the next request. Capture and publication can still delay
queued requests. A manifest fits in one VDisk record, up to 128 MiB minus the
header.
Its size depends on metadata, including request IDs, rather than live value
bytes. The publication lists fewer than 100,000 value blocks. A point read
fetches the full backing blob. A range page can reuse a fetched blob for
successive values in that blob.

This follows YDB KeyValue's separation of the key index from value blobs.
YDB writes value blobs before updating individual index records through its
flat executor. FuseDB uses the existing Raft-backed SST publication protocol
to move values out of the journal at checkpoint time. It follows YDB's
separation of blob I/O from committing reference updates. FuseDB captures a
journal prefix while YDB's KV path commits reference updates per request.
[YDB value references](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/keyvalue/keyvalue_state.cpp#L1216-L1255) ·
[YDB index recovery](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/keyvalue/keyvalue_flat_impl.h#L97-L120)

## Legacy diagnostic snapshots

By default the owner creates a snapshot after 256 new journal records since
the previous snapshot, including records for no-op mutations. Set another
threshold with `serve ROOT INSTANCE TABLET SNAPSHOT_ENTRIES`. A threshold of
`0` disables automatic snapshots and compaction. To request a snapshot on
demand, use the running tablet's instance name.

```sh
"$bin" kv snapshot "$root" b
```

The snapshot saves the key index, each `mod_revision`, the current revision,
the journal position, and all request fingerprints and results. It takes the
next journal key without changing the KV revision. BlobStorage syncs two
copies and commits their publication and the snapshot pointer together. A
failed or interrupted attempt can leave staged data. Recovery only uses the
pointer committed in Raft. If a reply is lost, issuing `snapshot` again can
create another checkpoint without applying any KV changes.

The owner serves one request at a time, including snapshot creation. Automatic
maintenance takes one step between requests, also runs while idle, and backs
off on failure. Each snapshot fits in one VDisk record, up to 128 MiB minus the
record header.
Larger states return `SnapshotTooLarge` and can continue serving KV requests.
Snapshots bound the journal replay to the tail after the latest checkpoint.
[YDB snapshot comparison](ydb-write-path.md#tablet-recovery-snapshots-in-ydb)

## Compact the legacy journal

Automatic maintenance compacts only after the snapshot is confirmed. A new
owner resumes compaction from the latest durable pointer after it fences the
previous owner. Run `compact` to request the same operation on demand.

```sh
"$bin" kv compact "$root" b
```

`compacted_before=N` means every journal key below `N` has been retired. The
checkpoint at `N` and subsequent entries remain available for recovery.
Compaction preserves KV revisions and deduplication results. The command can
be repeated after a lost reply. Each VDisk reclaims retired payload blocks
once it applies the compaction. [Local GC](blobstorage-local.md#collect-retired-blobs)

Ownership transfer is manual. The roadmap tracks etcd wire compatibility.

```sh
cargo test --locked --test blobstorage_local kv_
```
