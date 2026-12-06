# YDB row tables and DataShard

Source revision `bc7bc2943d8fd853a94684e01e334e94daf5aabc`.

1. SchemeShard validates the table schema and builds partition endpoints for
   the typed primary key. It creates `DataShard` tablets, installs the schema
   on them, and persists the table and its partitioning. Initial boundaries
   can be explicit. Later split and merge operations can change them.
   [Create table][create] · [Partitioning][partitions]
2. KQP uses SchemeCache to resolve the table and the tablets covering the key
   ranges touched by a request. The caller names the table and its keys.
   [Key resolution][resolve]
3. DataShard writes go through an execution pipeline. An eligible one-shard
   write can take the immediate path. The write unit applies row updates and
   erases to the tablet's local transactional database. Range iterators read
   using a row version. Tablet commit, recovery, and BlobStorage are described
   in the [write path notes](ydb-write-path.md).
   [Immediate writes][write] · [Row mutations][apply] · [Versioned reads][read]
4. This revision documents the removal of YDB's experimental PostgreSQL
   wire and SQL compatibility. FuseDB uses PostgreSQL's v3 simple-query
   protocol for the requested `psql` interface.
   [YDB compatibility history][pg-history] · [PostgreSQL protocol flow][pg-flow]

## Schema storage

The flat tablet executor's immutable parts and recovery are covered in
[YDB tablet parts and FuseDB SSTs](ydb-sst.md).

SchemeShard stores the table's alter version and partitioning version, columns
identified by numeric column ID with name, type and key order, and partition
records with shard references and encoded key boundaries in its local system
tables. DataShard installs a versioned schema through its create-table unit
and loads it back from `UserTables` at startup. It also stores schema snapshots
keyed by table path and schema version for operations that retain old versions.
[SchemeShard system tables][scheme-tables] · [DataShard schema install][schema-install]
· [DataShard startup][schema-load] · [Schema snapshots][schema-history]

FuseDB v1 uses a dedicated replicated catalog tablet. One catalog transaction
publishes a table ID, schema and partition-map versions, stable numeric column
IDs with types and nullability, the primary-key column ID, and a versioned map
of `u64` key ranges to reserved tablet IDs. The query service resolves rows
through that map. On first access a DataShard journals its copy of the schema
and range before accepting row work. It checks the copy after recovery. Typed
rows carry the schema version and use big-endian primary keys for order. One
shard transaction commits a batch with its request ID and result. The
PostgreSQL frontend uses the same table API as local RPC clients.

## Shard concurrency and split

YDB resolves key ranges through SchemeCache, then sends work to individual
DataShard tablet actors. Each actor runs its own execution pipeline. A slow
tablet can delay the operations that need it without serializing unrelated
tablet actors. [Key resolution][resolve] · [DataShard actor startup][actor]

SchemeShard coordinates split as a durable multi-step operation. It configures
destination tablets, asks the source to split, and waits for its transfer
acknowledgment. The source persists a split state, drains in-flight work, and
borrows snapshot parts for each destination's key range. A destination persists
receipt so duplicate transfers can be ignored and waits for `LoanTable` before
activating its new state. The source acknowledges SchemeShard after all
destinations have acknowledged. SchemeShard then commits the new partition map
and publishes it through SchemeBoard before notifying the source to retire.
[Split coordinator][split] · [Source drain][drain] · [Part transfer][borrow]
· [Destination install][loan] · [Source acknowledgment and retirement][ack]

FuseDB uses the same ordering with a bounded queue per local shard, a
replicated split intent, and an atomic catalog update after both children have
durable checkpoints. It freezes the source range, streams live rows into new
SST blocks, and resumes the persisted intent after a restart.
[FuseDB manual split](datashard.md#shard-queues-and-manual-split)

## Source retirement and route resolution

After publishing the new partitioning, SchemeShard enters `NotifyPartitioningChanged`
and sends the source a notification. The source drops its user tables and
persists `PreOffline`. When it reports `Offline`, SchemeShard queues tablet
deletion through Hive. Hive persists `Deleting`, stops the tablet and starts
blocking its storage before collection. SchemeShard can resend outstanding
deletion requests. [Map publication and notification][notify-source] ·
[Source transition][preoffline] · [Offline handling][offline] ·
[Deletion retries][delete-retry] · [Hive storage block][hive-delete]

SchemeCache receives SchemeBoard updates. It serves a populated cache entry
directly when synchronization is unnecessary. It queues lookups that request
`SyncVersion` and answers them after a synchronized response. This lets
multiple lookups wait for the same refreshed state. [Queueing lookups][cache-queue]
· [Completing lookups][cache-complete]

FuseDB copies the source into independently owned child SSTs. The catalog can
therefore record cleanup work with the map update, then let BlobStorage
permanently fence the source and collect its physical IDs. For routing, FuseDB
can share a fresh quorum read barrier among requests already waiting when it
starts. It still resolves and enqueues each command under the catalog lock and
invalidates the shared result around catalog writes, including split intent
and map publication.

## Transactions across shards

The YDB coordinator records a plan step and the set of affected tablets. This
separates the durable decision from execution at the participants.
[Coordinator state][tx-coordinator]

FuseDB records an intent with the request ID, statement fingerprint,
partition-map version, and participants in the catalog. Each participant
durably prepares its transaction in its SST journal. The catalog publishes
the decision after all prepares acknowledge and then resolves participants
idempotently before admitting reads, writes, or splits. The catalog owner
holds the routing lock throughout and fences the prior catalog epoch on
recovery.
[FuseDB isolation and recovery](datashard.md#cross-shard-writes)

The direct publication mode uses YDB's ordering of `Block` before recovery
and durable dependencies before acknowledgment. FuseDB's catalog decision
depends on every participant's durable prepare. An SST checkpoint receipt
depends on the entire keep set on that replica. FuseDB allows one journal
step in flight per tablet. [Direct SQL publication](datashard.md#direct-sql-publication)

[create]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/schemeshard/schemeshard__operation_create_table.cpp#L77-L169
[partitions]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/docs/ru/core/concepts/datamodel/_includes/table.md#L39-L58
[resolve]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/kqp/executer_actor/kqp_table_resolver.cpp#L276-L327
[write]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard__write.cpp#L205-L270
[apply]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/execute_write_unit.cpp#L518-L566
[read]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard__read_iterator.cpp#L600-L613
[pg-history]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/docs/ru/core/postgresql/intro.md
[pg-flow]: https://www.postgresql.org/docs/current/protocol-flow.html
[scheme-tables]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/schemeshard/schemeshard_schema.h#L128-L375
[schema-install]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/create_table_unit.cpp#L55-L95
[schema-load]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard__init.cpp#L434-L450
[schema-history]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard_schema_snapshots.cpp#L23-L45
[actor]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard.cpp#L407-L470
[split]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/schemeshard/schemeshard__operation_split_merge.cpp#L173-L382
[drain]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard_split_src.cpp#L45-L137
[borrow]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard_split_src.cpp#L451-L529
[loan]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard_split_dst.cpp#L531-L660
[ack]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard_split_src.cpp#L681-L781
[notify-source]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/schemeshard/schemeshard__operation_split_merge.cpp#L340-L494
[preoffline]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/datashard/datashard_split_src.cpp#L744-L798
[offline]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/schemeshard/schemeshard__state_changed_reply.cpp#L26-L86
[delete-retry]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/schemeshard/schemeshard_shard_deleter.cpp#L16-L79
[hive-delete]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/mind/hive/tx__delete_tablet.cpp#L20-L55
[cache-queue]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/scheme_board/cache.cpp#L2514-L2533
[cache-complete]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/scheme_board/cache.cpp#L1481-L1520
[tx-coordinator]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tx/coordinator/coordinator_impl.h
