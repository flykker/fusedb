# Local DataShard SST measurements

```sh
cargo build --locked --release --bins --example datashard_sst_bench
target/release/examples/datashard_sst_bench 128 4
```

The optional third argument selects one configuration: `serial` (one
BlobStorage RPC worker per member), `pool` (four workers), `cache` (pool plus
4 MiB SST cache), or `paced` (cache plus a 16 MiB/s compaction budget).

Each mode starts a fresh three-member group, writes 576 rows of 16 KiB in
three SST runs, and restarts the owner. Four concurrent clients first issue
point reads on the idle shard, then send transactions of four new rows and
one point read per transaction. The first automatic flush starts a full
merge. Reads cover hot keys, a wider key range, holes within block ranges,
keys outside the index, and recently written rows. The owner reports lookup
path and maintenance state in the response, without a separate probe between
operations. `Storage` means a block fetch RPC, irrespective of filesystem
cache residency. Maintenance state is classified at shard dispatch.

Timings include client queueing and end-to-end RPC. Throughput is for the whole
phase. `VmHWM` is peak RSS of the restarted owner, excluding the three
BlobStorage processes and filesystem cache. Small p99 buckets are useful for
locating cost, not for estimating a production latency distribution.

## Concurrent local results

Two release runs on local AArch64 Linux, with the mode order reversed on the
second run, 128 operations in each read or write population, and four clients.
Read and write p99 in the table refer to the mixed phase unless marked idle.

| Mode | Mixed ops/s | Idle read p99 | Read p99 | Write p99 | Owner peak RSS | Restart to first read |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `serial` | 8.7-9.2 | 274-289 ms | 629-660 ms | 673-769 ms | 5.43-5.62 MiB | 264-277 ms |
| `pool` | 14.7-16.5 | 260-379 ms | 299-483 ms | 339-430 ms | 5.99-6.38 MiB | 223-394 ms |
| `cache` | 17.4-18.4 | 209-345 ms | 291-294 ms | 309-331 ms | 10.82-11.06 MiB | 229 ms |
| `paced` | 18.0-18.8 | 213-219 ms | 285-315 ms | 315-328 ms | 11.18-11.80 MiB | 246-265 ms |

The pool improved mixed throughput and tails in both runs. In the `cache`
mode, 86 of 128 idle reads used cached blocks in each run. During a merge,
40 reads used the cache, 25-26 fetched from storage, 22-23 were served from
memtables, and one was resolved by the index alone. The cache increased peak
owner RSS. Pacing produced no consistent p99 improvement over `cache`, and
the idle results vary even between modes whose idle path is identical. The
four modes use fresh groups on one host; larger samples are needed to choose
a production rate.

## Historical comparison (initial SST implementation)

The previous benchmark in commit `29452a6` used one client, 128 transactions,
and a 32-entry flush trigger. Its results are not directly comparable to the
concurrent workload above.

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
