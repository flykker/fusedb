# FuseDB

FuseDB is an early Rust prototype of a YDB-inspired OLTP database. The design
keeps tablets, BlobStorage groups, and VDisks. Each VDisk stores data in ordinary
Linux filesystem segments. The storage layer does not require a raw disk.

The first runnable piece is a local `VDisk`. It stores immutable blobs and
rotates files at a configurable target size (128 MiB by default). An
acknowledged write has been synced. Only one process or handle can open a VDisk
directory at a time.

An in-memory map covers the active segment. `blobs.redb` indexes closed
segments; it stores locations and lengths alongside the index progress. On
open, `VDisk` checks the lengths of indexed files and scans the active segment
and any unindexed segments. It removes a partial record at the active tail
and rejects bad checksums during scanning and blob reads. To rebuild a damaged
index, stop `VDisk`, move `blobs.redb` out of its directory, and reopen using the
original segment files, inventory, and `gc.redb`. The GC database records
retired physical IDs and is required to interpret punched payloads.

The segment inventory detects missing registered files on open. A directory
from the prototype without an inventory is scanned before one is created.
After an append I/O error, the write may or may not have reached storage.
Reopen the VDisk and retry with the same ID and bytes; a lookup miss on the old
handle yields an error because the index cannot confirm absence.

```rust,no_run
use fusedb::VDisk;

fn main() -> std::io::Result<()> {
    // Use an existing, dedicated directory whose parent entry is durable.
    let mut disk = VDisk::open("./vdisk")?;
    disk.put(42, b"tablet record")?;
    assert_eq!(disk.get(42)?.as_deref(), Some(b"tablet record".as_slice()));
    Ok(())
}
```

Run `cargo test --locked` from the repository root. The local prototype runs
three BlobStorage processes and KV tablets with shard-local revisions, prefix
scans, conditional transactions, and automatic journal compaction. A local
router serves a single KV namespace partitioned by key ranges. [Local BlobStorage guide](docs/blobstorage-local.md) · [KV guide](docs/kv-tablet.md)

The [row-table service](docs/datashard.md) adds a replicated schema catalog,
typed DataShard rows, single-shard transactions, and a local `psql` frontend.
Rows are stored in replicated SST blocks with selective reads and background
compaction. [YDB tablet parts](docs/ydb-sst.md) · [SST measurements](docs/datashard-sst-bench.md)

See the [VDisk benchmark](docs/vdisk-bench.md), the [BlobStorage contract](docs/blobstorage-v1.md)
and [benchmark](docs/blobstorage-bench.md), the [KV maintenance benchmark](docs/kv-maintenance-bench.md),
the [comparison with YDB](docs/ydb-write-path.md), and the [roadmap](docs/roadmap.md).
