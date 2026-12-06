# Local row tables

`fusedb serve ROOT MEMBER --pg ADDR:PORT` hosts the PostgreSQL frontend, catalog and row-table
owners alongside a BlobStorage member. PostgreSQL calls DataShard in-process.
BlobStorage replicates the catalog, every shard's journal, and its SST blocks.
[YDB row-table schemas and routing](ydb-datashard.md)

## Run with psql

Start the three members as shown in the [local BlobStorage guide](blobstorage-local.md).
The SQL node replays the catalog once a quorum is available. Use `status` to
check the election and connect once the SQL node is ready.

```sh
psql -X -h 127.0.0.1 -p 5432 -U fusedb -d fusedb <<'SQL'
CREATE TABLE accounts (id UINT64 PRIMARY KEY, name TEXT NOT NULL, balance BIGINT)
    SPLIT AT (100);
INSERT INTO accounts VALUES (1, 'Alice', 20), (2, 'Bob', 30);
UPSERT INTO accounts VALUES (100, 'Zoe', 40);
SELECT id, name, balance FROM accounts WHERE id >= 1 AND id <= 100 ORDER BY id;
SQL

kill "$p1"
wait "$p1" || true
"$bin" serve "$root" 1 --pg 127.0.0.1:5432 & p1=$!
# Run the query once the node has recovered.
psql -X -h 127.0.0.1 -p 5432 -U fusedb -d fusedb \
    -c 'SELECT * FROM accounts ORDER BY id;'
```

`--pg` accepts a numeric loopback address and port. The listener is plaintext
and trusts local clients. User and database names are accepted as startup
parameters for one shared catalog. Each frontend allows 32 sessions, with a
five-second startup deadline and 60-second socket inactivity timeouts.

The PostgreSQL v3 frontend accepts one statement per simple query or Parse
message. `CREATE TABLE` supports `UINT64`, `BIGINT`,
`TEXT` and `BOOLEAN`, with one `UINT64` primary key. `INSERT` rejects duplicates
and `UPSERT` replaces the full row. Both accept a batch and an optional column
list. Omitted columns receive `NULL`. `DELETE` takes primary-key equality.
`SELECT` supports projections, primary-key comparisons joined by `AND`,
ascending primary-key order and `LIMIT`. A SQL result can contain up to 64
rows. The SQL frontend uses statement-level commits and generates a new
request ID for each write it receives. SQLSTATE `40003` reports an unknown
write outcome. Use the Rust API for explicit retries with a stable request ID.

Extended query supports `$1`, `$2`, and so on in values and primary-key
comparisons. Bind accepts text or binary parameters and results. The frontend
infers `NUMERIC` for `UINT64` and also accepts integer parameter OIDs for
integer columns. `NUMERIC` parameters must have integral values and fit the
destination column. Named statements last for the session. Portals last
until `Sync`. Use `autocommit=True` with `psycopg` for statement-level commits.

```python
import psycopg

with psycopg.connect("host=127.0.0.1 dbname=fusedb user=fusedb sslmode=disable",
                     autocommit=True) as conn:
    conn.execute("INSERT INTO accounts VALUES (%s, %s, %s)", (3, "Eve", 50))
    print(conn.execute("SELECT name, balance FROM accounts WHERE id = %s", (3,)).fetchone())
```

## Catalog and schema recovery

The catalog reserves tablet IDs from `2^63` upward. The first ID is the
catalog. `Create` atomically publishes the table name, stable table ID,
column IDs, types, nullability, primary-key column ID, schema version, and
versioned partition map. It also advances the tablet ID allocator and records
the request ID in the same transaction. Each split is the inclusive start of
the following shard. A table without splits uses one shard. Schema and split
boundaries have separate versions. A manual split changes only the partition
version.

On first access the owner fences the shard, restores its state, and installs
or checks its persisted schema and partition assignment. Rows carry a schema
version and use big-endian key bytes so the underlying ordered index scans in
numeric `u64` order. A restart fences and loads the catalog before it accepts
requests, then opens row shards on demand. The catalog retains the
catalog checkpoint with inline values and no KV watch history.

## Shard queues and manual split

The catalog resolves requests at a quorum read barrier and admits them to a queue
of up to three waiting commands per shard. Each opened shard has one worker. It executes
commands in order and performs its own maintenance. Ordinary point requests
release the catalog lock after enqueueing. Shards share the point cache and the same
BlobStorage group, and at most one automatic SST worker runs at a time.
A full shard queue returns `Overloaded` before the command reaches the shard.

```sh
"$bin" datashard split "$root" 1001 accounts 50
```

Start the SQL node with `--datashard-diagnostics` for this command and the
Rust `datashard::call` API. This adds a loopback diagnostic endpoint with an
address file `ds.addr` in the data directory. Like SQL, it trusts local clients.
The command and `Request::Split` accept a nonzero request ID and an interior
key. The key becomes the inclusive lower bound of the right child. Repeat
the same command to check progress. The first call returns `SplitPending`
after persisting the intent and allocating two tablet IDs. After commit, the
same request returns the current table and its partition version. Split
request IDs have a separate catalog namespace from `Create` IDs.

One split can run at a time in the local catalog. The intent stops admission
to the source range. The source worker drains admitted commands, finishes
its in-flight SST flush, and fences the old epoch before copying. It streams
the live rows into replicated SSTs for both children at the configured
compaction I/O rate. During the copy, calls that touch the source return
`SplitInProgress` (SQLSTATE `40001`). Other
shards remain routable. A single catalog transaction replaces the source
with both children, increments the partition version, and marks the request
complete with the retired tablet ID. A restarted owner resumes pending splits
using the same tablet IDs and skips already published child checkpoints.

Both children inherit the source's request fingerprints and results so
existing IDs can be retried after the split. A batch that now spans both
children can return its original result or error via an exact retry. The inherited IDs are reserved in
both children. The old source worker exits after the copy. The completion
record also queues source cleanup. Once the new map is committed, the
coordinator retires the source with an empty checkpoint on a quorum. The
catalog keeps the retirement task until the source is fenced and its blocks
are queued for collection on all three replicas. A restart resumes both the
catalog task and each replica's durable punch queue. Split temporarily
requires space for the children alongside the source.

Catalog reads share a quorum barrier with other requests already waiting
when the barrier starts. Every request uses the catalog lock until it has
resolved its current route and enqueued the shard command. Before a catalog
write the owner invalidates the shared result, including when it freezes the
source or publishes the children. A range scan reacquires the catalog lock
between shards and returns `SplitInProgress` if the map version changed.
`--no-read-batch` runs one catalog barrier per request for measurements. With
`--cross-shard-writes`, a range request holds the lock for the entire page.

### Automatic split

Set `--auto-split-mib N` on the DataShard node to enable size-based splits.
The default is zero. The coordinator probes opened shards in tablet ID order
with at most one probe outstanding and skips a shard if its queue is full.
The probe counts live encoded row bytes and chooses the first key after the
half-threshold prefix. This avoids counting old versions and tombstones and
does not guarantee equal-sized children for uneven key distributions. A
matching shard uses the same persisted intent, copy, catalog publication, and
retirement as a manual split. Children become candidates once opened.

### Cross-shard writes

`--cross-shard-writes` enables atomic single-table statements across shards in
the same BlobStorage group. This covers SQL autocommit and Rust `Transact`
batches of up to 32 mutations. The catalog records an intent containing the
request ID, fingerprint, partition-map version, and participating tablets.
Each participant evaluates its transaction behind its existing queue and
durably journals the prepared transaction without changing its rows. The
catalog records the decision after all participants acknowledge prepare.
Each participant then journals the decision and applies its committed rows.
A duplicate key aborts the statement and leaves a durable retry result.

Successful cross-shard writes are visible atomically to point reads and
individual range pages. A range page can still observe independently admitted
single-shard writes. Pagination has no shared snapshot, and the feature covers
one statement at a time. The catalog serializes cross-shard writes, including
the time spent waiting for participants and replication. The result sums the
changed rows and reports the maximum participant revision. A statement that
touches the source of a pending split receives `SplitInProgress` and can retry
against the new partition map.

After an ambiguous catalog write the owner resolves that journal step before
routing more work. A replacement owner fences the previous generation and
replays the journal on startup. Recovery aborts an intent without a decision and fences
any prepare that could still be in flight. It completes durable decisions
idempotently before admitting reads, writes, or split publication. The
catalog retains the result after the last participant finishes, so an exact
Rust retry with the same nonzero request ID and payload returns the original
result. The SQL endpoint reports an ambiguous result as `40003`. Transaction
IDs should be unique per table when issuing Rust requests across shards.

FuseDB borrows the separation between deciding the outcome and applying the
participant journals from YDB. The catalog and SST journals use direct
tablet quorums. [Coordinator comparison](ydb-datashard.md#transactions-across-shards)

### Direct SQL publication

Use fresh disks or disks already initialized by direct SQL. To move data from
a Raft-backed SQL cluster, export it with the previous build and import it into
a fresh cluster. Use one active SQL frontend per cluster and stop it before
starting a replacement. SQL tablets use members `1,2,3`, including when the
KV journal has a placement file for four nodes.

The owner persists `Block` on two replicas, reads the checkpoint and tail from
the blocked quorum, and reconfirms the last journal record before serving. Its
read barrier checks the generation on two replicas. Single-shard writes,
participant prepares and finishes, and the catalog decision each require two
durable receipts. The owner retains the exact bytes of an ambiguous proposal
and resolves it before advancing the journal. The catalog checkpoint retains
the active intent, decisions and replay records.

SST blocks are immutable and their IDs encode generation, member and a local
counter within each tablet. Each checkpoint receipt covers the manifest and
all referenced blocks, checked by ID, size and SHA-256. After two such receipts,
collection can retire the journal prefix and unpinned SST blocks up to the
manifest ID. The persisted checkpoint rejects late repair of discarded blocks.
Collection queues physical IDs durably before the worker punches their data.
A split publishes its new partition map after both child manifests are durable.
Retirement fences the source and installs a durable checkpoint with an empty
keep set before collection.

Local A/B results and the test method are in [the SST benchmark report](datashard-sst-bench.md#direct-quorum-publication).

## SST storage and recovery

Row shards store sorted, immutable runs. Each run has a sparse index of the
first and last key in each block. Point reads look up at most one candidate
block per run; range scans merge intersecting blocks with the memory tables,
with newer entries and deletions taking precedence. Blocks target 512 KiB and
hold at most 512 entries. Point lookups share an owner-wide LRU of decoded
blocks (4 MiB by default). Each request still checks the tablet generation
with a quorum read barrier before using cached bytes. Range scans and
compaction do not populate the cache.

Each successful journal append updates the active memory table. The worker
flushes a frozen memory table while the owner can keep journaling changes into
a new one. Run `serve ROOT [SNAPSHOT_ENTRIES [CACHE_MIB [COMPACTION_MIB_PER_SEC]]]`
to tune the journal-entry trigger (256 by default), cache, and background
worker. With maintenance enabled, 16 MiB of active row changes also triggers
a flush. An automatic flush merges all runs when there are already three;
a full merge can discard row tombstones. The background worker paces logical
block read and write bytes at 16 MiB/s by default, excluding replica and
filesystem overhead. `0` disables the corresponding feature or limit. Manual
maintenance still works and new manual jobs are unpaced.

The shard stages each new block on a quorum. It then publishes the manifest
and journal position `through` with the complete keep set. The next owner
recovers the manifest, deduplication blocks and journal tail from replicas
after persisting its generation fence.
See [YDB's flat executor and its influence on the design](ydb-sst.md).

The sparsely indexed row data is loaded on demand. Request IDs and results
remain in memory for exact retry semantics; they have no expiry in v1. The
16 MiB trigger starts maintenance. At 64 MiB of estimated row bytes in the
active and frozen buffers of one shard, new row mutations are rejected before
journaling (`Overloaded`, SQLSTATE `53300`). Already committed request IDs
can still be retried. The watermark applies with automatic maintenance on;
one batch can cross it, and it does not bound the full process RSS or the
deduplication index. A later checkpoint can retire unused staged copies whose
IDs are below its manifest ID.

## Rust RPC

`fusedb::datashard::call` accepts table names for `Create`, `Describe`, `Get`,
`Range`, `Transact`, `Snapshot`, `Compact`, and `StorageStats`. The last three
select a shard by key. `Snapshot` flushes synchronously; `Compact` also merges
the runs. Both return the first journal position after the checkpoint, not
an SST blob ID. Large flushes or merges can outlast the 30-second client
timeout. The shard may still publish the checkpoint after a timeout.
`StorageStats` returns the checkpoint position, run and row
block counts, estimated row and cache memory, and whether a flush or full
merge is in flight. `ProfiledGet` reports the row and the lookup path
(memtable, cache, storage, or index-only); `ProfiledTransact` reports the
transaction result and maintenance state at dispatch.
Profiled replies report total catalog time, catalog lock wait, the duration
of the catalog quorum barrier if the request performed it, and time waiting
for the shard worker. A cross-shard write reports the largest participant
queue wait and reports a merge ahead of a flush or idle participant. Returning
a stored cross-shard result does not enqueue a shard command. All timings are
in microseconds. Use
matching client and server builds for the local Rust RPC. Owners that read
child checkpoints must support the split manifest format.
`Transact` commits up to 32 `Insert`, `Upsert`, or `Delete` mutations.
Rows follow schema column order. New cross-shard batches require
`--cross-shard-writes`. Duplicate primary keys in
an insert cause the entire batch to fail. Retrying the same nonzero request
ID and batch against the same shard returns the original result through an
owner restart. The request ID namespace for `Create` is scoped to the catalog.

`Range` reads the half-open interval `[start, end)` in primary-key order,
with `None` for an unbounded end. Each page contains up to 64 rows. Pass
`next` as the next inclusive `start`. A page that spans several shards uses
one read barrier per shard and has no shared snapshot revision. If the
partition map changes while gathering a page, retry it from the same start.
With `--cross-shard-writes`, the partition map is held stable for each page.

```sh
cargo test --locked --test blobstorage_local datashard_
cargo test --locked --release --test blobstorage_local \
  datashard_sst_large_table_survives_interrupted_merge -- --ignored
```

The release test writes 2,240 rows with 131.25 MiB of payload to one shard,
kills its owner after it acknowledges another write during background
compaction, and verifies every surviving row after recovery. It also runs
point and range queries with `psql`.

See [local SST measurements](datashard-sst-bench.md) for the benchmark workload
and results.
