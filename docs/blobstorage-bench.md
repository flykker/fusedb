# BlobStorage benchmark

Run from the repository root on Linux. `TMPDIR` can point to an existing
directory on the filesystem to measure.

```sh
cargo build --release --locked --example blobstorage_bench
target/release/examples/blobstorage_bench 32 128 1
target/release/examples/blobstorage_bench 32 128 32
```

Arguments are concurrent clients, records per client, and maximum records per
batch. Each client writes 4 KiB blobs to unique keys in its own tablet, with one
request outstanding. The driver groups queued requests, waiting up to 250 us
after dequeuing the first request. A batch shares VDisk syncs and Raft Append
messages. Each staged write still gets a separate Raft log entry and result.
Client latency covers queueing, batching, replica writes, and Raft publication.
Group bootstrap, election, and initial tablet fencing are outside the timed run.

## Local results

Three interleaved runs per setting on Linux aarch64 / F2FS, with 4,096 writes
per run and no segment rotation. The coordinator and metadata leader are
different members, but all three nodes and VDisks run in one process and use
the same filesystem. These results do not measure RPC or separate hosts.

| Max batch | Writes/s across runs | Client p50 across runs | Client p99 across runs |
| ---: | ---: | ---: | ---: |
| 1 | 244-251 | 125.21-129.19 ms | 157.56-187.34 ms |
| 32 | 2,627-2,989 | 10.10-10.16 ms | 18.56-39.17 ms |

Median throughput across the runs increased from 251 to 2,954 writes/s (11.8x),
with a mean of 30.1-31.0 requests per batch. The single-record run serializes 32
clients through the synchronous driver, so its p50 includes queue time. The
results compare batching settings of the current write path; they do not
measure the separate effect of removing `Reserve`.
