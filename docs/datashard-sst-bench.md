# Local DataShard SST measurements

```sh
cargo build --locked --release --bins --example datashard_sst_bench
target/release/examples/datashard_sst_bench 128
target/release/examples/datashard_sst_bench 128 on-first
```

Each run starts a new local three-member BlobStorage group and a DataShard
owner. The workload sends 128 transactions of four 16 KiB rows each and one
point read after each transaction. Reads sample keys across the growing table.
The automatic mode triggers a flush at 32 journal entries and merges when
there are three existing runs; the comparison mode disables maintenance and
serves from journaled memory. Timings are end-to-end DataShard RPC latencies,
excluding request construction and the separate storage stats call. RSS is a
single owner-process sample before restart, excluding the storage processes
and their filesystem cache. Recovery time includes process startup, opening the
catalog and shard, and the first successful point read.

Release build on local AArch64 Linux, two trials with the mode order reversed:

| Trial | Automatic SST | Read p99 | Write p99 | Row memtables | Owner RSS | Restart to first read |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Off | 50.38 ms | 90.64 ms | 8.02 MiB | 10.06 MiB | 2,322 ms |
| 1 | On | 144.38 ms | 147.36 ms | 64.2 KiB | 1.44 MiB | 283 ms |
| 2 | On | 126.59 ms | 144.71 ms | 64.2 KiB | 1.85 MiB | 320 ms |
| 2 | Off | 46.93 ms | 77.48 ms | 8.02 MiB | 10.06 MiB | 2,327 ms |

Both automatic runs ended with one merged run, 17 row blocks, and one journal
entry beyond the checkpoint. SST reduced owner memory and restart time, and
increased p99 for this workload. The automatic measurements combine disk
reads and contention with the worker and collector. Only 4 and 5 samples,
respectively, started with a flush observed in flight; those samples are too
few to estimate a separate compaction-only p99.
