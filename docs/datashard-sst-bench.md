# Local DataShard SST measurements

## Direct quorum publication

The benchmark calls DataShard via its diagnostic RPC. The mixed phase alternates
a four-row single-shard upsert with a point read per client, using 16 KiB per
row. Three storage processes share one host and use tmpfs. Each run seeds a
fresh cluster with 144 batches and takes three checkpoints per shard. It then
kills and restarts the SQL owner with the two peers running and measures the
time to the first successful point read. Two read-only phases precede the
mixed phase.

The SQL A/B compares the current direct-quorum FuseDB binary with an
archived FuseDB binary that publishes SQL through Raft. The two binaries
must support compatible diagnostic RPCs. Set `FUSEDB_SQL_RAFT_BIN` to the
archive's absolute path. To benchmark the current binary alone, use `direct`
in place of `ab` or `ba`.

```sh
cargo build --locked --release --bin fusedb --example datashard_sst_bench
mkdir -p /dev/shm/fusedb-sql-ab
export FUSEDB_SQL_RAFT_BIN=/path/to/archived/fusedb
TMPDIR=/dev/shm/fusedb-sql-ab target/release/examples/datashard_sst_bench 1024 4 cache 3 on ab
TMPDIR=/dev/shm/fusedb-sql-ab target/release/examples/datashard_sst_bench 1024 4 cache 3 on ba
```

| Run order | Publication | Mixed goodput (op/s) | Read p99 (ms) | Write p99 (ms) | Restart to first read (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| A/B | Raft | 272.6 | 25.34 | 30.27 | 1,307.82 |
| A/B | Direct | 605.8 | 10.36 | 11.88 | 42.10 |
| B/A | Direct | 577.2 | 11.02 | 12.51 | 41.17 |
| B/A | Raft | 226.5 | 33.38 | 34.22 | 63.67 |

Each mixed phase completed 1,024 writes and 1,024 reads. The Raft runs
reported 46 and 44 unavailable retries and one and three unknown-outcome
retries across all phases. Both direct runs reported zero retries. The
restart time includes election when the SQL owner was also the Raft leader.
The process fault suite also exercises cross-shard abort, partial apply,
lost receipts, owner replacement, split and full restart.

### Two-shard writes and owner transfer

Append `cross-shard` and use 512 batches to repeat the comparison with two
rows in each of two shards per write. After the mixed phase, the benchmark
commits a write, stops members 2 and 1, and starts member 2 as the SQL owner
while member 3 stays up. Transfer times include starting member 2 and are
measured from the confirmed stop of member 1. Replay is timed from that same
point and must return the original transaction result.

| Run order | Publication | Mixed goodput (op/s) | Read p99 (ms) | Write p99 (ms) | Restart to first read (ms) | Transfer to first read (ms) | Transfer to replay (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A/B | Raft | 51.6 | 119.10 | 143.19 | 795.58 | 178.10 | 182.52 |
| A/B | Direct | 206.4 | 32.37 | 39.27 | 39.60 | 214.91 | 217.70 |
| B/A | Direct | 208.8 | 30.90 | 38.26 | 42.71 | 227.30 | 229.09 |
| B/A | Raft | 50.4 | 123.65 | 147.61 | 1,936.56 | 2,143.82 | 2,148.74 |

Raft leadership stayed on member 3 during the first Raft transfer. In the
second Raft run, the leader was member 2 before the stop. Both direct runs
also stopped member 2 while it was the Raft leader.

#### Transfer during mixed load

Run both orders with the same tmpfs and archived binary as above.

```sh
TMPDIR=/dev/shm/fusedb-sql-ab target/release/examples/datashard_sst_bench 512 4 cache 3 on ab cross-shard transfer-during-mix
TMPDIR=/dev/shm/fusedb-sql-ab target/release/examples/datashard_sst_bench 512 4 cache 3 on ba cross-shard transfer-during-mix
```

At batch 256, the controller stops member 2 and then the SQL owner on member
1. The clients keep running and retry disconnected writes with the original
request ID and bytes. Independent probes time a read and exact replay of a
previously committed transaction from the confirmed stop of member 1. The
mixed goodput and p99 include the outage and client retries.

| Run order | Publication | Mixed goodput (op/s) | Read p99 (ms) | Write p99 (ms) | Transfer read (ms) | Transfer replay (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A/B | Raft | 32.5 | 350.58 | 376.45 | 2,273.78 | 2,110.80 |
| A/B | Direct | 116.9 | 53.69 | 69.43 | 242.53 | 291.37 |
| B/A | Direct | 118.4 | 64.13 | 75.68 | 241.75 | 418.51 |
| B/A | Raft | 32.4 | 253.19 | 286.31 | 321.97 | 451.33 |

All four runs completed 512 reads and 512 writes. Across all phases, the
direct runs reported 60 and 66 transport retries. The Raft runs reported
1,734 and 150 transport retries and one and three `Unavailable` retries.
Member 2 was the Raft leader in the first Raft run before the mixed phase.
The other three had member 3 as leader before the mixed phase. A separate
VM workload shared the host. Raw output is in
`/tmp/opencode/fusedb-sql-mixed-transfer-{ab,ba}.log`.

## SST maintenance and read batching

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

The fifth argument selects catalog batching. Use `on` or `off` for a single
run and `ab` or `ba` for paired runs in either order. Each half uses a fresh
group with the same data, shard count, and workload. The benchmark also shows
the leader and term at the start and end of measurement, plus per-member
BlobStorage counters and histogram deltas across the three measured phases.
Retry totals include setup. The histograms only measure work observed
by the server and do not attribute every client retry to an individual RPC.

```sh
target/release/examples/datashard_sst_bench 128 4 cache 4 ab
target/release/examples/datashard_sst_bench 128 4 cache 4 ba
```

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

## Paired ReadIndex runs

One local release run with `128 4 cache 4 ab` measured the same four-shard
workload with batching enabled and disabled. Latencies are p99 in milliseconds.

| Phase | Batching | Ops/s | Read | Write | Catalog lock | Catalog `ReadIndex` | Shared barriers |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Idle after restart | On | 68.2 | 267.01 | — | 78.15 | 47.43 | 26/128 |
| Idle after restart | Off | 54.9 | 185.77 | — | 88.87 | 47.85 | 0/128 |
| Warm idle | On | 79.2 | 130.23 | — | 81.86 | 50.87 | 30/128 |
| Warm idle | Off | 54.9 | 167.82 | — | 119.71 | 50.81 | 0/128 |
| Mixed | On | 57.2 | 139.48 | 184.41 | 55.52 | 44.80 | 41/256 |
| Mixed | Off | 45.0 | 147.39 | 221.57 | 82.79 | 51.00 | 0/256 |

During the measured phases the runs recorded 47 and 38 client admission
rejections and 25 peer admission rejections each. Replica quorum misses were
2 and 0. Both runs recorded zero failed VDisk writes, peer deadlines, and
ambiguous Raft proposals. The runs chose different leaders, restarted with
different recovery times (483.65 ms on and 2,030.33 ms off), and saw different
amounts of compaction. In the mixed phase, 16 reads and 13 writes saw a merge
at dispatch with batching on, versus 19 reads and 17 writes with it off.

The reverse-order `128 4 cache 4 ba` run gave the following results.

| Phase | Batching | Ops/s | Read | Write | Catalog lock | Catalog `ReadIndex` | Shared barriers |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Idle after restart | Off | 61.2 | 202.77 | — | 124.67 | 47.04 | 0/128 |
| Idle after restart | On | 69.7 | 284.24 | — | 80.49 | 48.80 | 29/128 |
| Warm idle | Off | 67.3 | 180.41 | — | 120.84 | 47.85 | 0/128 |
| Warm idle | On | 69.6 | 161.14 | — | 80.28 | 47.47 | 42/128 |
| Mixed | Off | 52.3 | 150.30 | 226.83 | 88.35 | 50.72 | 0/256 |
| Mixed | On | 61.0 | 139.53 | 230.69 | 54.54 | 51.23 | 42/256 |

Member 2 led at both measurement boundaries in each half of `ba` (term 2
with batching off, term 1 with it on). The first successful read after
restarting DataShard took 1,433.27 ms off and 408.71 ms on. The final storage
sample also showed different checkpoint positions (56 off and 37 on).
For that first read, catalog lock wait was 42.31 ms off and 45.98 ms on.
The catalog `ReadIndex` RPC took 2.99 ms off and 6.10 ms on. In the mixed
phase, 18 reads and 17 writes saw a merge at dispatch with batching off,
versus 18 reads and 15 writes with it on.
The runs recorded 27/28 client admission rejections, 16/19 peer admission
rejections, and 1/2 replica quorum misses (off/on). Both recorded zero
failed VDisk writes, peer deadlines, and ambiguous Raft proposals during the
measured phases.

Across both orders, batching lowered catalog lock p99 in each phase and
raised mixed throughput by 17–27%. Warm throughput gains ranged from 3% to
44%. The post-restart idle read p99 was higher with batching in both pairs.
First-read time includes startup and recovery, and the mixed write p99 moved
in opposite directions across the pairs.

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
