# Local DataShard SST measurements

```sh
cargo build --locked --release --bin fusedb --example datashard_sst_bench
target/release/examples/datashard_sst_bench 128 4
```

The optional third argument selects one configuration: `serial` (one
BlobStorage RPC worker per member), `pool` (four workers), `cache` (pool plus
4 MiB SST cache), or `paced` (cache plus a 16 MiB/s compaction budget).
The fourth argument selects the number of DataShards (1–4). With multiple
shards, the same total population is spread across the ranges. Every shard
starts with three SST runs and shares one automatic maintenance slot. The
benchmark reports catalog lock wait, catalog `ReadIndex` RPC time, total
catalog time and shard queue time. The `ReadIndex` timer covers the full call
to BlobStorage, including gRPC when the leader is remote. Requests that share
a barrier report their own lock wait and count toward `shared barriers`. The
benchmark counts admission overloads and transient BlobStorage failures
separately. Retried transactions keep their original request ID and payload.

Each mode starts a fresh three-member group, writes 576 rows of 16 KiB, and
restarts the node hosting DataShard. The benchmark reports the first successful
read and then runs two idle phases. The first includes lazy opens of the remaining
shards. The second runs on open shards. The clients then send transactions of
four new rows and one point read per transaction. The first automatic flush
starts a full merge. Reads cover hot keys, a wider key range, holes within
block ranges, keys outside the index, and recently written rows. The owner
reports lookup path and maintenance state in the response, without a separate
probe between operations. `Storage` means a block fetch RPC, irrespective of
filesystem cache residency. Maintenance state is classified at shard dispatch.

Timings include client queueing and end-to-end RPC. Throughput is for the whole
phase. `VmHWM` is peak RSS of the restarted node, including its colocated
BlobStorage member. Small p99 buckets help locate costs within the benchmark.

## Single-process node smoke run

One local release run used `128 4 cache 4` (128 batches per phase, four
clients, four shards). Times are in milliseconds. The mixed phase
contains 128 reads and 128 writes. End-to-end times include retries. The
catalog `ReadIndex` column only covers samples that sent a barrier request.

| Phase | Ops/s | Read p99 | Write p99 | Catalog lock p99 | Catalog `ReadIndex` p99 | Shared barriers |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Idle after restart | 80.4 | 200.83 | — | 74.03 | 46.72 | 32/128 |
| Warm idle | 73.7 | 130.42 | — | 79.05 | 46.30 | 31/128 |
| Mixed | 54.7 | 113.20 | 252.41 | 55.05 | 48.03 | 49/256 |

The first successful read after restarting the node that hosts DataShard took
435.45 ms. The run counted 39 transient storage retries
across setup and all phases, and zero shard admission overloads. In the mixed
phase, 22 reads and 22 writes saw a merge in progress at shard dispatch.

## Catalog barrier batching before the single-process node

```sh
target/release/examples/datashard_sst_bench 256 4 cache 1
target/release/examples/datashard_sst_bench 256 4 cache 4
```

One sequential release comparison on local AArch64 Linux. Both runs used
four clients and four BlobStorage RPC workers per member. Latencies are in
milliseconds. `ReadIndex` p99 covers only requests that sent the catalog RPC.
The mixed phase includes 256 reads and 256 writes. Its catalog timings and
barrier counts include both request types.

| DataShards | Phase | Ops/s | Read p99 | Catalog p99 | Catalog lock p99 | Catalog `ReadIndex` RPC p99 | Shared barriers | Shard queue p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Idle after restart | 41.3 | 179.91 | 41.58 | 36.85 | 26.23 | 4/256 | 117.98 |
| 4 | Idle after restart | 58.6 | 366.32 | 84.73 | 55.62 | 56.78 | 91/256 | 3.21 |
| 1 | Warm idle | 41.1 | 207.56 | 38.92 | 15.34 | 30.94 | 2/256 | 148.37 |
| 4 | Warm idle | 58.3 | 163.51 | 94.90 | 78.03 | 70.32 | 97/256 | 2.33 |
| 1 | Mixed | 19.2 | 517.02 | 83.06 | 23.52 | 79.93 | 3/512 | 364.69 |
| 4 | Mixed | 14.2 | 837.94 | 570.10 | 380.10 | 454.43 | 163/512 | 63.30 |

The first successful read after restart took 286.83 ms on one shard and
286.55 ms on four. Catalog lock wait for that read was 29.94 and 27.09 ms,
and its catalog RPC took 16.03 and 10.51 ms, respectively.
The mixed phase observed a merge at dispatch on 186 of 256 reads on one
shard and 37 of 256 on four. Mixed write p99 was 855.10 and 1,511.71 ms,
respectively. Existing-row lookups had the following latency by read path.

| DataShards | Phase and maintenance state | Cache p99 (n) | Storage p99 (n) |
| --- | --- | ---: | ---: |
| 1 | Warm idle | 207.56 ms (111) | 268.70 ms (49) |
| 4 | Warm idle | 155.39 ms (112) | 158.20 ms (48) |
| 1 | Mixed, merge in progress | 309.92 ms (53) | 275.30 ms (40) |
| 4 | Mixed, merge in progress | 1,140.02 ms (14) | 750.61 ms (4) |

With four shards, 38% of warm idle reads and 32% of mixed
requests skipped an individual catalog RPC. Catalog lock wait and RPC p99
both grew under mixed load on four shards. This run measures the sharing
rate and the remaining bottlenecks. Estimating the latency gain from
batching requires paired runs with batching enabled and disabled.

## Local shard concurrency before catalog batching

The two comparisons ran in opposite order on the same local host. Each run
uses four clients, four BlobStorage RPC workers per member, a
4 MiB shared cache, and no I/O pacing. The mixed phase collects 256 reads and
256 writes. The idle phase includes the first accesses to shards other than
the one opened for the restart probe. Catalog p99 includes waiting for the
catalog lock and performing its read barrier. Shard queue p99 measures time
from admission until the worker receives a command. End-to-end timings also
include storage RPCs, lazy shard recovery, and any overload retries.

| DataShards | Mixed ops/s | Mixed read p99 | Mixed write p99 | Mixed catalog p99 | Mixed shard queue p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 21.5–22.4 | 260–264 ms | 294–314 ms | 56–60 ms | 202–205 ms |
| 4 | 23.7–24.2 | 249–258 ms | 272–290 ms | 153–154 ms | 30–52 ms |

Spreading the work reduced shard queue p99. The catalog took a larger share
of the mixed request time and end-to-end p99 improved by a smaller margin.
The single-shard runs returned 12–13 overload replies each. The four-shard
runs had zero. Idle read p99 was 172–178 ms on one shard and 422–1,000 ms on
four. Separate shard workers remove
the dependency on a busy shard's queue, while the catalog and the
BlobStorage group remain shared.

## BlobStorage worker pool results (before shard concurrency)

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
