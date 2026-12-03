# VDisk benchmark

Run from the repository root on Linux. `TMPDIR` can point to a filesystem
you want to measure; it must already exist. The driver creates its own
temporary VDisk and removes it on normal exit.

```sh
cargo build --release --locked --example vdisk_bench
target/release/examples/vdisk_bench small                # 4,096 x 4 KiB, 4 MiB segments
target/release/examples/vdisk_bench large                # 64 x 1 MiB, 8 MiB segments
target/release/examples/vdisk_bench small 65536 128       # 256 MiB payload, default segment size
```

The optional arguments set the record count, segment size in MiB, and the
maximum number of records per batch (default: one).
Each record has 24 bytes of framing; plan for segment files plus the index.
The data generator uses fixed pseudo-random bytes with a different ID in
each payload. The writer is single-threaded and calls the normal synchronous
`VDisk::put` for single records or `VDisk::put_batch` for explicit batches.
A call is classified as rotating if it advances the active segment ID. Its
latency includes segment creation, manifest update, indexing of the previous
segment, and syncing the new records. Batch latency is measured per call,
and excludes time spent assembling or waiting to fill the batch. Percentiles
are rounded up to a 10 microsecond bucket; the maximum is measured separately.

Write, reopen, and rebuild run in separate processes. Peak RSS is the Linux
`VmHWM` before validation reads, including the benchmark process and its
buffers but not the system's filesystem cache. Rebuild throughput is the
number of segment bytes divided by total reopen time after removing the index.
The benchmark does not evict the filesystem cache. Treat reopen and rebuild
as warm-cache measurements and repeat on the intended storage hardware before
using the results for capacity planning.

## Baseline

Single runs on this development machine (Linux aarch64, F2FS). Low rotation
counts give a rough indication of rotation cost, not a stable tail estimate.

| Profile | Ordinary Put p50 / p99 | Rotating Put p50 / max | Reopen | Full rebuild | Peak RSS, write / reopen / rebuild |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB x 4,096, 4 MiB segments | 0.38 / 1.70 ms | 15.47 / 23.30 ms (4) | 11.74 ms | 75.27 ms (213.8 MiB/s) | 6,912 / 4,088 / 7,044 KiB |
| 1 MiB x 64, 8 MiB segments | 6.21 / 30.80 ms | 17.01 / 21.91 ms (9) | 27.22 ms | 89.51 ms (715.0 MiB/s) | 6,912 / 4,088 / 7,048 KiB |
| 4 KiB x 65,536, 128 MiB segments | 0.37 / 1.57 ms | 161.41 / 180.95 ms (2) | 15.79 ms | 546.13 ms (471.5 MiB/s) | 6,912 / 4,088 / 7,044 KiB |

## Batch appends

Three interleaved release runs per setting on the same Linux aarch64 / F2FS
machine. Each run wrote 4,096 x 4 KiB into one 128 MiB segment, with no rotation.

```sh
target/release/examples/vdisk_bench small 4096 128 1
target/release/examples/vdisk_bench small 4096 128 32
```

| Records per call | Throughput | Call p50 across runs | Call p99 across runs |
| ---: | ---: | ---: | ---: |
| 1 | 2,310-2,456 blobs/s | 0.36-0.37 ms | 1.36-1.68 ms |
| 32 | 19,640-22,211 blobs/s | 1.41-1.51 ms | 2.20-3.53 ms |

The median throughput improved 8.5x. Each batch latency is for the full call;
the benchmark submits preassembled batches without a client queue.
