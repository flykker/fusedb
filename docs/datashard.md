# Local row tables

`fusedb-datashard` runs the catalog and the owners of row-table shards in one
local process. A separate PostgreSQL frontend and Rust clients use the same
table RPC. BlobStorage replicates the catalog, every shard's journal, and its
SST blocks. See [how YDB stores and routes row-table schemas](ydb-datashard.md).

## Run with psql

Start the three BlobStorage processes and wait for a Raft leader. The commands
use `root` from the [local BlobStorage guide](blobstorage-local.md). The path
must be absolute for `psql -h` to select a Unix socket.

```sh
cargo build --locked --bins
ds=target/debug/fusedb-datashard
"$ds" serve "$root" & owner_pid=$!
"$ds" pg "$root" & pg_pid=$!

psql -X -h "$root" -p 5432 -U fusedb -d fusedb <<'SQL'
CREATE TABLE accounts (id UINT64 PRIMARY KEY, name TEXT NOT NULL, balance BIGINT)
    SPLIT AT (100);
INSERT INTO accounts VALUES (1, 'Alice', 20), (2, 'Bob', 30);
UPSERT INTO accounts VALUES (100, 'Zoe', 40);
SELECT id, name, balance FROM accounts WHERE id >= 1 AND id <= 100 ORDER BY id;
SQL

kill "$owner_pid"
wait "$owner_pid" || true
"$ds" serve "$root" & owner_pid=$!
psql -X -h "$root" -p 5432 -U fusedb -d fusedb \
    -c 'SELECT * FROM accounts ORDER BY id;'
```

The frontend listens at `.s.PGSQL.5432` in the private cluster directory. The
optional `PORT` argument changes the socket suffix. Users and database names
are accepted as startup parameters for this one local catalog. Directory
permissions control access. All sessions see the same tables.

The SQL subset uses the PostgreSQL v3 simple-query protocol. It accepts one
statement per query message. `CREATE TABLE` supports `UINT64`, `BIGINT`,
`TEXT` and `BOOLEAN`, with one `UINT64` primary key. `INSERT` rejects duplicates
and `UPSERT` replaces the full row. Both accept a batch and an optional column
list. Omitted columns receive `NULL`. `DELETE` takes primary-key equality.
`SELECT` supports projections, primary-key comparisons joined by `AND`,
ascending primary-key order and `LIMIT`. A SQL result can contain up to 64
rows. The SQL frontend uses statement-level commits and generates a new
request ID for each write it receives. Use the Rust API for explicit retries
with a stable request ID.

## Catalog and schema recovery

The catalog reserves tablet IDs from `2^63` upward. The first ID is the
catalog. `Create` atomically publishes the table name, stable table ID,
column IDs, types, nullability, primary-key column ID, schema version, and
versioned partition map. It also advances the tablet ID allocator and records
the request ID in the same transaction. Each split is the inclusive start of
the following shard. A table without splits uses one shard. Schema and split
boundaries are fixed for the lifetime of a table in v1.

On first access the owner fences the shard, restores its state, and installs
or checks its persisted schema and partition assignment. Rows carry a schema
version and use big-endian key bytes so the underlying ordered index scans in
numeric `u64` order. A restart fences and loads the catalog before it accepts
requests, then opens row shards on demand. The catalog retains the
[KV checkpoint format](kv-tablet.md#snapshots).

## SST storage and recovery

Row shards store sorted, immutable runs. Each run has a sparse index of the
first and last key in each block. Point reads look up at most one candidate
block per run; range scans merge intersecting blocks with the memory tables,
with newer entries and deletions taking precedence. Blocks target 512 KiB and
hold at most 512 entries. No row block cache is used in v1.

Each successful journal append updates the active memory table. The worker
flushes a frozen memory table while the owner can keep journaling changes into
a new one. Run `serve ROOT [SNAPSHOT_ENTRIES]` to set the journal-entry trigger
(default 256); with maintenance enabled, 16 MiB of active row changes also
triggers a flush. An automatic flush merges all runs when there are already
three; a full merge can discard row tombstones. `0` disables automatic
maintenance, but manual requests still work.

BlobStorage synchronizes each staged block to two VDisks. A single Raft commit
publishes the new manifest and journal position `through`, retains the tail
after `through`, and retires replaced blocks and the covered journal prefix.
The next owner fences off unfinished staged blocks and restores the committed
manifest, deduplication blocks, and journal tail. A legacy KV `Snapshot::V1`
on a row shard is still readable and is converted at the first SST flush.
See [YDB's flat executor and its influence on the design](ydb-sst.md).

The sparsely indexed row data is loaded on demand. Request IDs and results
remain in memory for exact retry semantics; they have no expiry in v1. The
16 MiB trigger is not a hard memory limit: the active memory table can grow
while a flush is running or storage is unavailable. GC processes retired
physical IDs on each VDisk. Copies written before their stage command commits
are not tracked by this GC.

## Rust RPC

`fusedb::datashard::call` accepts table names for `Create`, `Describe`, `Get`,
`Range`, `Transact`, `Snapshot`, `Compact`, and `StorageStats`. The last three
select a shard by key. `Snapshot` flushes synchronously; `Compact` also merges
the runs. Both return the first journal position after the checkpoint, not
an SST blob ID. `StorageStats` returns the checkpoint position, run and row
block counts, estimated row memory, and whether a flush is in flight.
`Transact` commits up to 32 `Insert`, `Upsert`, or `Delete` mutations in a
single shard. Rows follow schema column order. A request crossing shard
boundaries is rejected before any row is modified. Duplicate primary keys in
an insert cause the entire batch to fail. Retrying the same nonzero request
ID and batch against the same shard returns the original result through an
owner restart. The request ID namespace for `Create` is scoped to the catalog.

`Range` reads the half-open interval `[start, end)` in primary-key order,
with `None` for an unbounded end. Each page contains up to 64 rows. Pass
`next` as the next inclusive `start`. A page that spans several shards uses
one read barrier per shard and has no shared snapshot revision.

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
