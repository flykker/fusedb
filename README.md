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

Build with `cargo build --locked --bin fusedb`. Each `fusedb serve` process
runs one BlobStorage member. Add `--pg 127.0.0.1:5432` on the node that should
also run PostgreSQL and DataShard. SQL calls the colocated DataShard service
in-process. [Node design](docs/node.md) · [Local cluster](docs/blobstorage-local.md)

Add `--kv 127.0.0.1:50051 100` to serve a replicated byte-key namespace over
gRPC. The Rust client supports reads, prefix scans, and atomic conditional
mutations within a tablet. [KV API and setup](docs/kv-tablet.md#serve-kv-over-grpc)

The row-table service adds a replicated schema catalog, typed DataShard rows,
and atomic writes, including opt-in cross-shard statements within one group.
Its PostgreSQL frontend serves simple and
parameterized queries over loopback TCP. [SQL guide](docs/datashard.md)
Rows are stored in replicated SST blocks with selective reads and background
compaction. [YDB tablet parts](docs/ydb-sst.md) · [SST measurements](docs/datashard-sst-bench.md)

BlobStorage supports a three-member gRPC group with static addresses and
separate connections for Raft and bulk transfers. Each VDisk groups replica
appends behind a shared sync. [Network setup](docs/networking.md) · [gRPC measurements](docs/blobstorage-grpc-bench.md)

Run `cargo test --locked` from the repository root. See the [KV guide](docs/kv-tablet.md),
the [VDisk benchmark](docs/vdisk-bench.md), the [BlobStorage contract](docs/blobstorage-v1.md)
and [benchmark](docs/blobstorage-bench.md), the [KV maintenance benchmark](docs/kv-maintenance-bench.md),
the [comparison with YDB](docs/ydb-write-path.md), and the [roadmap](docs/roadmap.md).
