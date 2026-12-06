# KV gRPC load and failover

`kv_grpc_load` connects to an already-running `fusedb serve --kv` endpoint.
Use a dedicated test namespace with two unused tablets and the split key
`kvbench/m`. The driver writes under `kvbench/a/` and `kvbench/z/` and keeps
its verification state in memory. Give each run a fresh nonzero 32-bit ID.
Use the same tablet IDs and split boundary on every owner in a run.
The ID reserves the upper 32 bits of the generated request IDs. Use a fresh
group for the journal retirement check, which assumes the left anchor is
the first journal record.

```sh
cargo build --locked --release --bin fusedb --example kv_grpc_load
python3 scripts/kv_grpc_local.py ./kv-local-off-first --clients 16 --seconds 12
python3 scripts/kv_grpc_local.py ./kv-local-on-first --clients 16 --seconds 12 --order on-first
```

The Python runner starts three local processes on fresh data directories for
each run. The paired maintenance phases use the same load with automatic KV
maintenance disabled or with a 16-entry checkpoint threshold. The runner
confirms whether checkpoint publication and compaction retired the first
journal record during measurement. The separate fault run kills the Raft
leader while the KV owner stays up, restarts the leader, then stops the KV
owner and starts the same namespace on another member. It waits 750 ms before
starting the replacement, so the owner-loss timing includes that pause and
the process startup. If the old owner became the Raft leader during the first
failure, the owner-loss timing includes a second election. Each run saves
process logs, client results, and per-member BlobStorage metrics. Choose a
new output directory for each invocation.

Each worker sends one request at a time. Its cycle includes `Get` (50%),
prefix `Range` (25%), and conditional two-key `Txn` (25%) across both tablets.
`Get` checks immutable anchor data. Transactions compare both keys against
absence and write two distinct 1 KiB values. Successful transactions include
the resulting tablet revision. The driver records errors by type, including
`Overloaded`. It reports successful operations per second, p50 and p99 for
successful calls, and time to the first successful call of each type in each
phase. An operation is attributed to the phase it starts in. Measure fault
time by updating the phase as soon as the process stops. The driver checks
the control file every 20 ms and applies a 2 s deadline per attempt. A call
started in the previous phase can still be in flight at the phase boundary.

After the load, the driver checks both anchors again and uses a single range
read per transaction to check both keys, payloads, and revision for every
acknowledged write **before** any replay. It checks whether each failed
transaction is visible as both keys or neither key, then retries with the
same ID, comparisons and mutations. A previously visible pair must return
the original revision. It also replays a
sample of acknowledged writes on both tablets. The final `verified` line
reports counts of verified acknowledged writes, retries, ambiguous writes,
and failed attempts that had already committed. Verification traffic is
outside the timed phases. Verification runs concurrently across the two
tablets, with one outstanding request per tablet. Retry classification and
bounded backoff follow
[YDB's SDK retry guidance](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/docs/en/core/recipes/ydb-sdk/retry.md).

## Local load results with legacy inline snapshots

Release build on one Linux aarch64 host with F2FS. The driver used 16 workers,
two tablets, and about 12 s of mixed load per maintenance mode. VDisk GC and
Raft metadata checkpoint settings were the same in both modes. Latencies are
p99 for successful calls in milliseconds.

| Pair order | KV maintenance | Successful ops/s | Get p99 | Range p99 | Txn p99 | Overloaded |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Off → on | Off | 206.3 | 172.16 | 175.21 | 182.34 | 96/2,614 |
| Off → on | On | 189.4 | 205.25 | 221.74 | 233.47 | 152/2,482 |
| On → off | On | 114.2 | 279.77 | 311.89 | 304.22 | 110/1,538 |
| On → off | Off | 211.6 | 161.05 | 186.02 | 182.00 | 143/2,767 |
| On → off (repeat) | On | 180.4 | 215.99 | 216.00 | 218.78 | 132/2,352 |
| On → off (repeat) | Off | 134.5 | 522.33 | 526.36 | 509.03 | 106/1,847 |

All enabled phases retired the first journal record during timed load. All
disabled phases kept it. The `Overloaded` column counts rejections over all
attempts in the phase. Enabled maintenance raised p99 in the first two pairs
and lowered it in the repeat. The short loopback runs on a shared host and
filesystem show substantial run-to-run variation. The maintenance switch
measures the combined effect of snapshot publication and journal compaction.

Across the two completed fault runs, the driver verified 3,800 acknowledged
transactions and retried 684 failed transactions with their original IDs and
payloads, including 272 ambiguous outcomes. Two failed attempts had already
committed and returned their original revisions on replay. The first on-first
fault run reached recovery but exceeded the original serial verification
timeout. The repeat used concurrent verification across both tablets and
completed.

| Run | Fault phase | First successful Get | First successful Range | First successful Txn |
| --- | --- | ---: | ---: | ---: |
| Off → on | Raft leader loss with KV owner alive | 1.35 s | 1.38 s | 1.39 s |
| Off → on | KV owner loss and endpoint switch | 2.00 s | 2.00 s | 2.01 s |
| On → off (repeat) | Raft leader loss with KV owner alive | 1.70 s | 1.74 s | 1.73 s |
| On → off (repeat) | KV owner loss, endpoint switch, and Raft election | 2.27 s | 2.30 s | 2.28 s |

The separate release integration test
`network::grpc_snapshot_interruption_repair_and_minority` passed as well.

## Local disk-backed KV capacity check

```sh
cargo build --locked --release --bin fusedb --example kv_capacity
python3 -B scripts/kv_capacity.py ./kv-capacity-disk --tablets 1 \
  --mib-per-tablet 1024 --checkpoints-mib 160 512
python3 -B scripts/kv_capacity.py ./kv-capacity-disk-2112 --tablets 1 \
  --mib-per-tablet 2112 --checkpoints-mib 1024 2048
```

The driver writes distinct 64 KiB values in transactions of 16 keys. At each
size it checks that the disk manifest is published, the journal record at the
checkpoint is no longer addressable, and the remaining tail is shorter than
the configured checkpoint interval. It records the owner process RSS and peak
RSS, plus allocated file blocks across all three members. Those disk figures
include replica data, journal and Raft files, and any space still awaiting GC.
After `SIGKILL` and restart it checks every value and `mod_revision` and retries
the first transaction on each tablet with the original ID and payload.

The single-tablet runs used three local Linux aarch64 processes on F2FS and
a checkpoint interval of 16 journal entries. Each measured checkpoint
covered the entire observed journal head.

| Live values | Head / checkpoint | Owner RSS / peak | Cluster disk allocation |
| ---: | ---: | ---: | ---: |
| 160 MiB | 160 / 160 | 6.7 / 12.6 MiB | 355 MiB |
| 512 MiB | 512 / 512 | 8.8 / 18.3 MiB | 1,072 MiB |
| 1,024 MiB | 1,024 / 1,024 | 11.5 / 21.4 MiB | 2,198 MiB |
| 2,048 MiB | 2,048 / 2,048 | 15.9 / 27.5 MiB | 4,353 MiB |
| 2,112 MiB | 2,112 / 2,112 | 16.1 / 27.5 MiB | 4,431 MiB |

After the 1 GiB restart, the first successful `Get` took 0.27 s. The full
verification of 16,384 keys and the original transaction retry finished in
38.43 s, with 2,065 MiB allocated across the group at the end. A separate
160 MiB run recovered its first value in 0.25 s and verified all 2,560
keys and the original transaction in 7.59 s. Restart timings are single
observations and include client retries.

At 2,112 MiB, the first successful `Get` after the owner restart took 1.51 s.
The test runner restarted during the scan. Starting all three processes on
the existing data directories gave a first successful `Get` in 2.01 s. The
driver then verified 33,792 keys and revisions and retried the original
transaction in 83.55 s total. The checkpoint still covered all 2,112 journal
records and the group had 4,260 MiB allocated after verification.

In a separate mixed `Get`/`Range`/`Txn` run with 16 clients, turning on disk
checkpoints advanced the journal cutoff past the anchor record. The two
12-second phases each acknowledged 97 transactions. Transaction p99 was
932 ms with maintenance off and 1,438 ms with maintenance on. These are
single local measurements. During a separate workload that killed the Raft
leader and later the KV owner, the first successful transaction took 1.36 s
and 3.48 s respectively. The driver checked 1,865 acknowledged transactions
and retried 302 failed attempts with their original IDs and payloads. Of 76
ambiguous attempts, five had already committed.

The release integration test
`network::kv_grpc_recovers_committed_checkpoint_after_lost_reply_and_physical_gc`
drops the successful `PublishSst` response and verifies that GC punched the
covered journal payload on all three VDisks. The original owner still serves
the current value. After that process is killed, the replacement owner
returns both current and historical values with their original revisions
and the original results for both retried request IDs.

## Disk checkpoint staging and mixed-load latency

The synchronous disk checkpoint baseline used 16 clients, two shards and
fresh three-member groups for each 12-second phase. All enabled phases
retired the first journal record. All disabled phases retained it.

| Pair order | Maintenance | Ops/s | Ack Txn/s | Get p99 (ms) | Range p99 (ms) | Txn p99 (ms) | Syncs/Ack Txn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Off → on | Off | 29.4 | 7.29 | 1075.66 | 1253.81 | 1126.95 | 1.900 |
| Off → on | On | 30.6 | 7.76 | 1463.14 | 1613.26 | 1625.84 | 2.146 |
| On → off | On | 30.8 | 7.69 | 1456.39 | 1527.41 | 1545.53 | 2.221 |
| On → off | Off | 30.8 | 7.77 | 998.66 | 1128.02 | 1125.81 | 1.916 |

A separate instrumented synchronous pair observed 2.147 and 1.935 VDisk
syncs per acknowledged transaction with maintenance on and off respectively.
In the enabled phase the checkpoint stage histograms contained four samples
each. Their p99 bucket upper bounds were 0.512 ms for state capture,
1048.576 ms for reads, packing and manifest serialization, 131.072 ms for
replicated staging, and 16.384 ms for publication. The log2 histograms report
bucket bounds. With so few samples, these percentiles represent the maximum
observed bucket. VDisk sync p99 was below 8.192 ms in both phases.
The sync ratio uses the per-member counter deltas sampled before driver
startup and immediately before the stop signal, divided by the timed phase's
acknowledged transactions. It includes checkpoint writes and initialization
traffic and can exclude requests completing during the final drain.

The background checkpoint path captures the shard state, stages the blocks
and manifest on a scoped worker, and publishes from the shard owner. The
owner can serve requests while staging is in progress. Publication remaps
references in the live index and history while retaining the newer journal
tail. The same epoch and base manifest checks protect staging and publication.

The extended release integration test pauses the first `StageSst` request,
acknowledges a third write while the checkpoint covers the first two writes,
and drops the committed publication response. It confirms that the covered
journal is retired and physically collected, that the third journal entry
survives, and that both owners can read the expected current and historical
values. The replacement owner also returns the original results for all three
request IDs. All four KV gRPC integration tests passed with background staging.

The background implementation was measured with the same workload and fresh
groups in both orders.

| Pair order | Maintenance | Ops/s | Ack Txn/s | Get p99 (ms) | Range p99 (ms) | Txn p99 (ms) | Syncs/Ack Txn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Off → on | Off | 31.6 | 8.157 | 956.63 | 1096.08 | 891.62 | 1.880 |
| Off → on | On | 36.8 | 8.987 | 792.30 | 973.32 | 838.20 | 2.173 |
| On → off | On | 40.3 | 10.227 | 722.61 | 846.83 | 690.62 | 2.103 |
| On → off | Off | 32.5 | 8.320 | 1220.60 | 1312.75 | 1013.19 | 1.980 |

With maintenance enabled, transaction p99 fell by 48% and 55% relative to
the synchronous runs in the respective orders. Within the new pairs,
enabling maintenance lowered p99 by 6% and 32%. The throughput and latency
figures are observations from short runs on the same shared local host.
Both enabled phases retired the first journal entry during measurement.
All 438 acknowledged transactions were verified, 29 failed attempts were
retried and eight acknowledged requests were replayed. No ambiguous results
were reported.

| Background stage p99 upper bound (ms) | Off → on, enabled | On → off, enabled |
| --- | ---: | ---: |
| Capture | 0.512 | 0.512 |
| Reads and packing | 1048.576 | 1048.576 |
| Replicated staging | 131.072 | 262.144 |
| Publication | 16.384 | 65.536 |
| Shard queue | 1048.576 | 1048.576 |
| VDisk sync | 8.192 | 8.192 |

Each checkpoint stage histogram has six samples per enabled phase. The shard
queue includes accepted work that reaches the shard worker. Its p99 bucket
upper bound in the disabled phases was 1048.576 and 2097.152 ms respectively.

```sh
cargo build --locked --release --bin fusedb --example kv_grpc_load --example kv_capacity
python3 -B scripts/kv_grpc_local.py ./kv-background-off-first --clients 16 --seconds 12 --maintenance-only
python3 -B scripts/kv_grpc_local.py ./kv-background-on-first --clients 16 --seconds 12 --order on-first --maintenance-only
python3 -B scripts/kv_capacity.py ./kv-churn --tablets 1 --mib-per-tablet 80 --churn-rounds 9
```

The churn driver keeps one key per 16-key batch unchanged, overwrites eight
keys per batch, and alternately deletes and recreates seven. It runs paged
physical GC on each member after checkpoint progress, with automatic GC
disabled for the measurements. After owner transfer it scans the live key
set and checks payloads, revisions, and absence of deleted keys, then retries
every acknowledged transaction using the original ID and mutations.
The unchanged keys deliberately retain references to their original blocks.
Physical allocation therefore includes partially live blocks, retained
history, the journal tail and metadata as well as the current values.

The ten-round run used one shard, three local members, 1,280 keys and 64 KiB
values. It acknowledged 800 transactions containing 580 MiB of value writes
in total (excluding replicated copies and metadata).

| Round | Live values (MiB) | Head / checkpoint | Tail entries | Before GC (MiB) | After GC (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 80 | 80 / 70 | 10 | 301.2 | 161.7 |
| 1 | 45 | 160 / 160 | 0 | 342.4 | 242.8 |
| 2 | 80 | 240 / 240 | 0 | 543.8 | 320.3 |
| 3 | 45 | 320 / 309 | 11 | 470.1 | 277.1 |
| 4 | 80 | 400 / 399 | 1 | 587.3 | 324.5 |
| 5 | 45 | 480 / 476 | 4 | 483.1 | 266.7 |
| 6 | 80 | 560 / 560 | 0 | 571.7 | 326.5 |
| 7 | 45 | 640 / 628 | 12 | 475.4 | 285.5 |
| 8 | 80 | 720 / 707 | 13 | 574.2 | 341.5 |
| 9 | 45 | 800 / 800 | 0 | 526.4 | 265.2 |

After killing the owner and moving the shard to another member, the first
successful read took 1.510 s including retries. The full scan verified all
720 remaining keys and their revisions, and the absence of 560 deleted keys.
Replaying all 800 acknowledged transactions returned their original results
without advancing revision 800. The scan and replays finished in 39.430 s.
After transfer and another GC pass, the group occupied 265.2 MiB and the
checkpoint covered the full journal head. The allocation fell after every
GC pass. Partially live blocks still cause space amplification, and longer
runs are needed to characterize metadata growth from retained request IDs.

## Raft failover on three Firecracker microVMs

The x86-64 test host ran Firecracker v1.18.0 with 2 vCPUs, 768 MiB of RAM,
and a separate sparse 3 GiB ext4 data image in tmpfs for each member. The KV
owner stayed up while the controller killed the Raft leader. The driver used
two tablets and a 16-entry KV checkpoint interval. `Local` means the KV owner
became Raft leader. `Remote` means the owner contacted the new leader on
another microVM. These are single runs on one host with different accumulated
journal and checkpoint state.

| Build | Clients | New leader | Quorum head (s) | First Get / Range / Txn (s) | Ops/s while leader down | Get / Range / Txn p99 (ms) |
| --- | ---: | --- | ---: | --- | ---: | --- |
| `7a54abe` | 2 | Local | 1.20 | 14.96 / 16.43 / 15.02 | 40.6 | 87 / 51 / 96 |
| Client keepalive, snapshot validation, queue isolation | 2 | Remote | 1.80 | 2.19 / 3.24 / 4.21 | 2.3 | 1000 / 1803 / 1049 |
| Same intermediate build | 16 | Local | 1.30 | 1.20 / 1.22 / 1.21 | 182.9 | 145 / 148 / 155 |
| Keepalive on all lanes, peer backoff, queue isolation, snapshot validation | 2 | Remote | 1.17 | 2.17 / 2.21 / 2.25 | 32.4 | 587 / 331 / 305 |
| Same failover build | 16 | Remote | 1.79 | 1.79 / 1.83 / 1.82 | 124.2 | 239 / 232 / 233 |
| Same failover build with Raft snapshot V5 | 16 | Local | 1.34 | 1.53 / 1.48 / 1.53 | 86.3 | 881 / 792 / 1073 |
| V5 repeat with Raft timing metrics | 16 | Local | 1.49 | 1.84 / 1.90 / 1.79 | 138.9 | 596 / 579 / 611 |

In a separate 16-client baseline on `7a54abe`, none of the KV calls succeeded
during the 7.3 s leader-loss phase before the old leader restarted. The
28-second baseline above resumed KV after roughly 15 s even though the new
leader answered quorum reads in 1.20 s. The failover build resumed all three KV
operations within 2.25 s in both remote-leader runs.

Each remote-leader run on the failover build ended the timed phase at 28 s
and verified the writes while the old leader was still down. The two runs
checked 280 and 1,262 acknowledged transactions before replay, then retried
1 and 88 failed attempts. Of the seven ambiguous attempts, one had already
committed and returned its original revision on replay. Both runs sampled two
acknowledged replays. The 16-client run recorded 414 KV `Overloaded` responses
in the timed fault phase. Its live members recorded zero Raft control queue
overflows, client queue expirations, and pending-limit rejections in the
corresponding counter interval.

In the V5 run, member 2 hosted KV and took over from member 1. The driver
recorded 473 `Overloaded` responses during the fault and verified 996
acknowledged transactions before member 1 returned. It also retried 102
failed attempts and sampled two acknowledged replays. In the repeat with the
same leader and owner placement, the driver recorded 560 `Overloaded`
responses and verified 1,437 acknowledged transactions. It retried 109
failed attempts, including three ambiguous ones. One had already committed
and returned its original revision. The driver sampled two acknowledged
replays before restarting member 1.

During the repeat, the new leader completed two Raft checkpoints, each under
32.8 ms. The completed `ReadIndex` p99 histogram bound was 16.4 ms across
7,835 samples, and the Raft queue bound was 1.0 ms. The p99 bounds for the
KV shard queue, KV checkpoint staging, and peer stores were 1,049, 1,049,
and 524 ms respectively. These process-wide histograms include maintenance
work and sample different requests.

With two clients and a remote leader, the leader recorded 18 peer store
transport errors across 36 store attempts on the intermediate build and 4
across 260 on the final build. The store RPC p99 histogram bound fell from
1049 to 524 ms. The Raft queue p99 bound stayed at or below 2.048 ms in both
runs. The build used a two-second penalty for peers with recent transport
failures. Both peers remained eligible and publication still required two
durable receipts.

Use the isolated-host procedure below with three guests and a host-side
driver to reproduce the fault. Keep the old leader powered off for 28 s,
send `stop` to the driver, and wait for `verified` and a zero exit code before
restarting the guest. Record which VM the KV owner and new leader occupy.

### KV checkpoint interval during failover

Four V5 runs started from copies of the same stopped data images, with 16
clients, two tablets on member 2, a 12-second warm-up and a 28-second outage
of the initial Raft leader, member 1. The checkpoint interval was 16, 0, 0,
then 16. Member 2 won the first two elections and member 3 won the last two.
To repeat the comparison, copy all three data images with the guests stopped,
restore the copies before each run, and change `--kv-snapshot-entries` only on
the KV owner. Keep the load arguments and outage duration fixed. Group the
results by the elected member because a remote leader adds a network hop.

| Run | Checkpoint interval | New leader | Ops/s | Get / Range / Txn p99 (ms) | Overloaded | Verified ACKs |
| ---: | ---: | --- | ---: | --- | ---: | ---: |
| 1 | 16 | Local | 158.6 | 548 / 550 / 566 | 479 | 1,552 |
| 2 | 0 | Local | 154.2 | 555 / 540 / 568 | 671 | 1,538 |
| 3 | 0 | Remote | 97.2 | 662 / 675 / 640 | 829 | 1,085 |
| 4 | 16 | Remote | 112.6 | 588 / 641 / 600 | 559 | 1,220 |

All three operation types resumed within 2.29 s in every run. The driver
checked the acknowledged writes before restarting member 1 and sampled two
acknowledged replays per run. Disabling checkpoints changed operation p99 by
at most 11 ms in the local pair and raised it by 34–74 ms in the remote pair.
There was one pair per placement, with opposite order across the pairs.

The KV shard queue p99 stayed in the same bucket (upper bound 1,049 ms) in
all four runs. Raft queue p99 stayed under 1.1 ms and completed `ReadIndex`
p99 under 16.4 ms. Enabled runs recorded 69 local and 49 remote KV checkpoint
stage samples, with a 1,049 ms p99 upper bound in both. The local leader saw
24 and 22 peer store transport errors with checkpoints on and off. These
results led to measuring peer replication during the outage before changing
the KV checkpoint interval or batching `ReadIndex`.

### Peer retry ordering during failover

The next comparison used the same image-copy setup and a KV checkpoint
interval of 16. The two builds varied only the duration of the priority
penalty after a peer transport failure. Both tried the other peer if the
first store failed. Four of the nine runs elected member 2, which also
hosted KV. In this placement the default peer order puts the stopped member 1
first again when its penalty expires. The other five runs all used 2 seconds
and elected member 3.

| Run | Peer penalty | Ops/s | Get / Range / Txn p99 (ms) | Overloaded | Peer store transport errors / attempts | Verified ACKs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 15 s | 178.6 | 171 / 161 / 190 | 332 | 5 / 1,449 | 1,688 |
| 3 | 2 s | 150.8 | 567 / 570 / 585 | 594 | 25 / 1,274 | 1,511 |
| 4 | 15 s | 168.8 | 197 / 186 / 219 | 361 | 4 / 1,395 | 1,628 |
| 9 | 2 s | 145.6 | 551 / 589 / 797 | 524 | 25 / 1,235 | 1,461 |

In these runs the p99 upper bucket bound for peer stores fell from 524 to
65.5 ms and the bound for the KV shard queue fell from 1,049 to 262 ms.
Completed `ReadIndex` p99 stayed in the 16.4 ms bucket. KV checkpoint staging
p99 stayed in the 1,049 ms bucket. With the 15-second penalty, all operation
types resumed within 1.93 s, and the driver verified 3,316 acknowledged
transactions, retried 115 failed attempts and sampled four acknowledged
replays before the old leader returned. FuseDB uses the 15-second penalty
based on this comparison. A separate gRPC regression checks that a write
reaches a recently recovered peer before its penalty expires when the
preferred replica goes down.

A follow-up collected two 28-second windows per penalty with member 1 as the
initial leader, member 2 as the KV owner, and member 3 as the new leader.
The follow-up and the first SST cache sweep overlapped on the same physical
cores. The table records the observations from those overlapping runs.

| Run | Peer penalty | Ops/s | Get / Range / Txn p99 (ms) | Overloaded | Peer store transport errors | Verified ACKs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 2 s | 47.3 | 856 / 860 / 903 | 315 | 11 | 522 |
| 5 | 15 s | 51.9 | 537 / 486 / 508 | 329 | 0 | 558 |
| 6 | 15 s | 50.5 | 783 / 686 / 503 | 297 | 2 | 547 |
| 7 | 2 s | 70.6 | 800 / 799 / 774 | 494 | 9 | 698 |

The quorum read resumed in 1.11–1.89 s, and all three operation types
resumed within 2.43 s across these four runs. The driver verified 2,325
acknowledged transactions and sampled eight acknowledged replays. One Get
timed out in run 6. The 15-second penalty saw fewer peer store transport
errors in both windows. Goodput varied across the overlapping runs.

The sequential repeat used 16 clients and the same 28-second leader-loss
window. Three of 12 runs matched the `1/2/3` placement. Peer store counters
are deltas from just before the fault through the end of the window.

| Run | Peer penalty | Ops/s | Get / Range / Txn p99 (ms) | Overloaded | Peer store transport errors / attempts | Verified ACKs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 15 s | 129.0 | 223 / 217 / 217 | 219 | 2 / 1,047 | 1,375 |
| 6 | 2 s | 113.6 | 610 / 590 / 640 | 626 | 7 / 950 | 1,287 |
| 9 | 2 s | 114.0 | 618 / 626 / 624 | 498 | 10 / 957 | 1,291 |

All three operation types resumed within 1.96 s in the 15-second window
and within 1.52 s in both 2-second windows. The quorum reads resumed at
1.64 s and 1.20–1.34 s, respectively. The driver verified 3,953 acknowledged
transactions and six acknowledged replays across the three runs. The one
matched 15-second window had higher goodput and lower p99 than both matched
2-second windows.

### Snapshot catch-up and KV owner transfer

In a separate run on the failover build, member 3 fell behind at commit index
9,084. After the leader checkpointed at 9,133 and truncated its prefix, member 3
installed checkpoint 9,133 and reached commit index 9,399. KV then moved from
member 2 to member 3. The first Get, Range, and Txn succeeded after 2.00,
2.01, and 1.98 s, respectively. The driver verified 491 acknowledged
transactions and sampled two acknowledged replays. All 16 BlobStorage
test values written across the Raft checkpoint boundary remained readable.

After the V5 upgrade, member 3 fell behind at 11,171, installed V5 snapshot
11,218 (38,879 bytes), and advanced to commit 11,467. Following the KV move
from member 2 to member 3, Get, Range, and Txn resumed in 2.18, 2.26, and
2.19 s. All 16 BlobStorage values remained readable, compacted key `100/1`
remained absent, and the driver verified 425 acknowledged transactions and
sampled two acknowledged replays.

With the 15-second penalty, member 3 fell behind at commit index 13,817,
installed V5 snapshot 13,867 (48,648 bytes), and reached commit 14,110.
After the KV move from member 2 to member 3, Get, Range, and Txn resumed
in 2.00, 2.01, and 1.97 s. The driver read all 16 BlobStorage test values,
checked that compacted key `100/1` remained absent, verified 459 acknowledged
transactions, and sampled two acknowledged replays.

### Retired ID growth at bounded live size

```sh
cargo build --locked --release --bin fusedb --example kv_capacity
python3 -B scripts/kv_capacity.py /dev/shm/kv-retired --tablets 1 \
  --mib-per-tablet 16 --churn-rounds 24
```

This run used three local processes with tmpfs storage. The same 256 keys
held 16 MiB after every even round and 9 MiB after every odd round. Each
checkpoint covered the full head. The script counts Raft retired IDs from
one complete GC scan. It separately measures the allocated blocks across all
three members after physical collection.

| Round | Live values (MiB) | Journal head | Retired IDs | After GC (MiB) |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 16 | 16 | 16 | 32.7 |
| 2 | 16 | 48 | 55 | 69.1 |
| 8 | 16 | 144 | 226 | 70.7 |
| 16 | 16 | 272 | 454 | 72.8 |
| 24 | 16 | 400 | 682 | 75.1 |

After owner transfer the driver recovered all 256 keys and revisions and
replayed all 400 acknowledged requests without advancing the revision. The
retired ID count stayed at 682 after collection and transfer. From round 2
onward the count rose by 57 per two rounds at the same live size. The disk
figures include Raft files, VDisk tombstones, and retained KV history.

The V4 snapshot at Raft index 1,024 had 655 retired IDs. They formed three
ranges. The V5 encoding for those same IDs takes 17 bytes, down from 6,552
bytes in V4. The longer V5 churn run (`--churn-rounds 96`) reached 2,734
retired IDs and 16 MiB of live values. Its last automatic Raft checkpoint
was at index 3,072. It stored 2,023 retired IDs in three ranges that took
16 bytes of the 3,671-byte snapshot. The later log suffix and snapshot
together restored all 256 keys. The driver replayed all 1,552 acknowledged
transactions after owner transfer and counted the same 2,734 retired IDs.

The Firecracker V5 recovery snapshot had more fragmented retirement history.
It stored 9,014 retired IDs in 545 ranges, occupying 1,126 bytes of the
38,879-byte snapshot. Range encoding preserves gaps. Physical GC and the
separate VDisk tombstone index still track individual IDs.

A forced checkpoint at Raft index 1,062 from identical copies of the V4
journal produced 9,188 bytes with the old writer and 2,383 bytes with V5
(74% smaller). Ten attempts per writer timed the full CLI command, including
process startup and gRPC. Median time was 50 ms with V4 and 31 ms with V5,
with overlapping ranges of 8–58 ms and 8–57 ms. The command timings cannot
isolate the cost of Raft checkpointing.

## Native gRPC comparison on three Firecracker VMs

Each throughput guest has 2 vCPUs, 768 MiB RAM, and a separate 3 GiB ext4 data
disk in host tmpfs. All three VMs and the client share one host. The client
shares physical cores with member 1 through SMT. The disks survive a guest
kill and restart as long as the host and tmpfs survive.

`kv_compare` uses the native gRPC KV services of FuseDB and etcd 3.6.7. The
throughput profile starts with 48 MiB of 1 KiB values spread evenly across
12 prefixes, `ab/00/` through `ab/11/`. Each closed-loop client chooses a
linearizable Get (60%), an eight-value Range (20%), or a conditional Txn that
updates four values (20%). Range and Txn stay inside one prefix. Client p99 is
computed from successful calls started in the measured window. Errors are
reported by operation and are never retried within the mixed workload.

In `TABLETSxOWNERS`, each owner serves a contiguous set of prefixes. For
`6x3`, tablets `100`–`101` go to member 1, `102`–`103` to member 2 and
`104`–`105` to member 3. The driver sends `ab/00/`–`ab/03/`, `ab/04/`–`ab/07/`
and `ab/08/`–`ab/11/` to those owners respectively. All tablets share one
BlobStorage Raft group. FuseDB checkpoints use a 256-entry interval in the
throughput profile. The runner measures etcd both at the leader and with
clients assigned round-robin to the three endpoints. It sets the backend
quota to 2.5 GiB, revision compaction to 256, snapshot count to 256, snapshot
catch-up entries to 128, two retained snapshots and WALs, and fsync enabled.

```sh
cargo build --locked --release --bin fusedb --example kv_compare --example kv_capacity
python3 -B scripts/kv_compare_firecracker.py /path/to/new-output \
  --rootfs "$guest_rootfs" --kernel "$vmlinux" \
  --etcd "$etcd" --etcdctl "$etcdctl" \
  --layout etcd 1x1 3x1 6x1 6x3 12x1 12x3 \
  --groups 256 --clients 1 4 12 32 64 128 --warm 2 --seconds 6 \
  --vm-cpus 0,2 4,6 8,10 --client-cpus 1,3
```

Use an existing Firecracker rootfs directory containing BusyBox, the FuseDB
binary's dynamic libraries and the mount points used by `kv_compare_guest.sh`.
Give the VM user access to `/dev/kvm` and three TAPs on an isolated bridge.
The defaults expect `fdbabtap1`–`fdbabtap3` and `192.168.220.1/24` on the host.
The guests use addresses `.11`–`.13`. Match CPU assignments to the host's
physical cores. The runner writes each configuration to a new directory and
saves per-run client logs, metrics, guest disk and process counters, and VM
console logs. FuseDB's process-wide metric deltas include warmup and cover
different sets of operations. Their p99 values describe separate distributions.
Use `--fuse-start-first 3` to bias the initial election toward member 3 and
require that leader in the baseline FuseDB windows. The journal records the
background Raft leader when available without requiring one. Run comparisons
sequentially when they share physical cores.

### Initial sweep with the default four BlobStorage workers

These are six-second observations after a two-second warmup. Each cell lists
successful operations per second and the percentage of calls that failed.
The FuseDB sweep uses `TCP_NODELAY` on accepted sockets in the KV and
BlobStorage gRPC servers. Tonic's server builder socket options do not apply
when the caller passes an incoming stream.

| Configuration | 1 client | 4 clients | 12 clients | 32 clients | 64 clients | 128 clients |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| etcd leader | 318 / 0% | 818 / 0% | 1,541 / 0% | 2,655 / 0% | 3,667 / 0% | 5,257 / 0% |
| etcd spread | 264 / 0% | 733 / 0% | 1,298 / 0% | 2,112 / 0% | 3,196 / 0% | 4,673 / 0% |
| FuseDB `1x1` | 72 / 0% | 76 / 0% | 71 / 92.5% | 69 / 98.8% | 59 / 99.4% | 59 / 99.6% |
| FuseDB `3x1` | 60 / 0% | 104 / 0% | 113 / 0.3% | 106 / 92.1% | 99 / 98.6% | 99 / 99.1% |
| FuseDB `6x3` | 70 / 0% | 143 / 0% | 138 / 30.9% | 132 / 65.1% | 108 / 96.4% | 76 / 99.5% |
| FuseDB `12x3` | 59 / 3.0% | 165 / 8.9% | 144 / 67.3% | 153 / 75.9% | 109 / 92.6% | 90 / 98.4% |
| FuseDB `6x1` | 128 / 0% | 163 / 9.1% | 179 / 28.2% | 169 / 49.2% | 138 / 94.9% | 136 / 97.1% |
| FuseDB `12x1` | 120 / 0% | 175 / 0% | 157 / 58.1% | 148 / 73.5% | 116 / 92.2% | 117 / 91.9% |

At four clients, the `6x3` Get / Range / Txn p99 was 61.5 / 58.3 / 56.5 ms.
The corresponding etcd leader figures were 10.1 / 10.2 / 11.1 ms. At 128
clients etcd leader reached 47.4 / 48.2 / 46.8 ms with zero errors. Its leader
WAL fsync p99 was within the 16 ms bucket and backend commit within 32 ms
at that point. etcd throughput was still increasing at the last step.

For FuseDB `6x3` at 12 clients, the leader recorded 538 `client_busy`
rejections during warmup plus measurement. Every KV operation checks the
tablet head with a linearizable BlobStorage request. Get and Range can then
issue additional BlobStorage lookups to fetch value blocks or journal records.
All tablets use the same leader, where those requests share admission slots
with Txn replication and checkpoint work. One worker per tablet serializes
these waits, with eight queue positions per tablet. Increasing the number
of owners spreads the KV workers, while the BlobStorage work stays on one
leader. The short sweep used different leaders across layouts. Compare worker
counts and layouts with the same leader placement and longer windows before
using these results for sizing.

### Accepted-socket TCP_NODELAY comparison

The saved build from before the socket change and the current build both
elected member 1 in `6x3` with four BlobStorage workers. Each ran ascending
and descending sweeps with a 3-second warmup and 15 seconds of measurement.
The table reports the ranges over both sweeps.

| Clients | Before ops/s | Before failed calls | Current ops/s | Current failed calls |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 102.7–108.0 | 5.0–6.0% | 157.8–166.5 | 7.5–10.1% |
| 12 | 146.6–154.3 | 25.1–26.1% | 159.3–177.4 | 35.5–43.7% |

The current build served more successful calls per second and rejected more
calls. At 12 clients, the leader recorded 2,103–2,511 `client_busy` events
with the current build and 1,082–1,152 with the saved build. The current
build also includes new telemetry. The companion run with 16 workers
elected member 3, so use the member-2 runs below to compare worker counts.

### Sixteen BlobStorage workers

Both `6x3` runs had member 2 as leader. At 12 clients the error rate fell
from 30.9% with 4 BlobStorage workers to zero with 16. Throughput moved from
138 to 144 ops/s. The 16-worker run used a 3-second warmup and a 12-second
measurement. Member 2 led all four layouts. Each cell lists successful
operations per second and the number of failed calls.

| Clients | `6x3` | `12x3` | `6x1` | `12x1` |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 131.4 / 0 | 114.6 / 0 | 113.6 / 0 | 104.4 / 0 |
| 8 | 137.8 / 0 | 136.1 / 0 | 128.5 / 0 | 131.7 / 0 |
| 12 | 144.4 / 0 | 130.5 / 0 | 136.2 / 0 | 133.2 / 0 |
| 24 | 117.6 / 50 | 129.8 / 2 | 120.0 / 55 | 127.9 / 5 |
| 32 | 133.0 / 130 | 128.6 / 14 | 120.6 / 122 | 124.3 / 7 |
| 48 | 133.5 / 611 | 113.3 / 42 | 123.6 / 604 | 122.8 / 55 |

Start with six tablets on three owners and `--rpc-workers 16` for this
workload. At four clients, `6x3` had Get / Range / Txn p99 of 70 / 73 / 67 ms.
At eight clients it reached 152 / 151 / 148 ms. At 12 clients it delivered
144.4 ops/s with zero errors and p99 of 241 / 231 / 248 ms. The corresponding
etcd leader point was 1,540.8 ops/s and 15.6 / 15.5 / 16.0 ms. At 24 clients
`12x3` had fewer failed calls than `6x3`, with 129.8 successful ops/s and
p99 of 551 / 569 / 497 ms. These are starting points for a sustained-load test.

At 12 clients the per-owner `kv_shard_queue` p99 bucket ended at 262 ms.
On the leader, the `raft_read_index`, `raft_publish`, `peer_store_rpc`,
`vdisk_sync_data`, and `raft_queue` p99 buckets ended at 32.8, 32.8, 16.4,
8.2, and 4.1 ms respectively. The admission change lets more requests wait
at the tablets. It barely shifts the throughput plateau in these runs.
The leader recorded 3,974 ReadIndex samples for 2,172 KV calls that entered a
tablet worker across the three owners during warmup and measurement. These
process-wide counts include background work. A `Reader` only reuses a value
block within one request. A miss can read and verify a full 1 MiB block for a
1 KiB Get. Reusing validated blocks across calls after the tablet head check
would reduce both the extra lookups and the amount of data read. The change
needs to preserve the epoch and checkpoint checks on owner transfer.

For profiling, `kv_recover_sst` measures the owner-side recovery RPC,
including leader routing. `kv_journal_fetch` and `kv_block_fetch` measure
payload fetches on `Reader` cache misses. Journal fetches also include
checkpoint packing reads. `kv_block_fetch_bytes` records the sizes of
blocks returned. The Raft checkpoint metrics time metadata encoding, the
durable snapshot and log truncation transaction, and in-memory installation
separately. Use these histograms alongside the full `raft_checkpoint` time.

### Longer windows on `6x3`

With 16 BlobStorage workers and member 3 as leader, an ascending and a
descending sweep each used a 5-second warmup and a 45-second measurement at
every load. Each range gives the two observed values for that metric. Failed
calls were all `Overloaded`.

| Clients | Successful ops/s | Failed calls (ascending / descending) | Get / Range / Txn p99 (ms) |
| ---: | ---: | ---: | ---: |
| 4 | 119.6–131.8 | 0 / 0 | 70–78 / 71–96 / 70–83 |
| 8 | 122.6–123.3 | 0 / 0 | 179–184 / 197–208 / 193–198 |
| 12 | 121.4–126.7 | 2 / 3 | 278–309 / 289–306 / 269–303 |
| 16 | 122.2–124.4 | 46 / 40 | 378–383 / 385–396 / 370–390 |

In the ascending sweep at 12 clients, the highest `kv_shard_queue` p99 bucket
ended at 524 ms across the owners, compared with 65.5 ms at four clients. The
leader's `raft_read_index` p99 bucket ended at 32.8 ms at both loads. Across the
twelve- and sixteen-client windows the leader process used about 98% of one
vCPU, while each other member used 51–56% of one vCPU. Start with four clients
for this workload when targeting p99 under 100 ms. Eight clients also passed
both windows without errors, with p99 as high as 208 ms and no consistent
gain in successful ops/s. Both sweeps used closed-loop clients, so the
concurrency recommendation is specific to this request mix and hardware.

### Read-path profile

A separate sweep with the same layout and leader measured 30 s per load
after 5 s of warmup. Counts combine all three members and include warmup
and background work. Latencies are histogram bucket upper bounds.

| Clients | Successful ops/s | Failed calls | `RecoverSst` count / p99 (ms) | Journal fetch count / p99 (ms) | Block fetch count / p99 (ms) | Leader ReadIndex count |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 131.6 | 0 | 4,557 / 32.8 | 382 / 32.8 | 3,562 / 32.8 | 8,499 |
| 8 | 124.1 | 0 | 4,442 / 32.8 | 1,933 / 65.5 | 3,449 / 65.5 | 9,824 |
| 12 | 136.2 | 3 | 4,771 / 32.8 | 326 / 65.5 | 3,838 / 65.5 | 8,935 |

Each successful block fetch landed in the 1 MiB to under 2 MiB bucket.
The 1 MiB block size limit makes this 3.37–3.75 GiB of block reads
per window across the owners. Requests mix 1 KiB Gets with eight-value
ranges. Each cache miss also triggers a blob lookup through the shared Raft
leader. Raft checkpoint persistence and total checkpoint time were under
16.4 ms in the six recorded observations across the 4- and 12-client
windows. The 8-client window recorded no Raft checkpoints. The combination
of repeated block fetches and a nearly saturated leader makes the read path
the first optimization to test.

`--kv-cache-blocks N` retains up to `N` validated immutable SST blocks per
tablet across calls. The default is zero. Each block holds at most 1 MiB of
payload. Reads perform `RecoverSst` and refresh the owner state before
consulting the cache. The cache scope includes the owner epoch and published
manifest. A manifest change or fencing invalidates the entries, and misses
use the existing BlobStorage fetch and validation path.

### SST cache A/B

Two fresh `6x3` groups ran the same binary with 16 RPC workers, a
256-entry checkpoint interval, and member 3 as leader throughout. The runs
were sequential. Each configuration measured 20 s after 5 s of warmup in
client order 4, 12, 12, 4. Error counts are per window. The p99 columns give
the range across the two windows for each operation.

| Blocks per tablet | Clients | Successful ops/s | Errors | Get / Range / Txn p99 (ms) | SST fetches per window | Leader ReadIndex per window |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 4 | 128.0–130.3 | 0 / 0 | 69–72 / 71–79 / 70–70 | 2,486–2,612 | 6,001–6,060 |
| 32 | 4 | 243.1–258.8 | 0 / 0 | 38–42 / 43–50 / 59–61 | 20–58 | 6,912–7,470 |
| 0 | 12 | 109.9–137.1 | 3 / 0 | 251–332 / 241–356 / 247–316 | 2,277–2,603 | 6,291–6,930 |
| 32 | 12 | 198.2–210.2 | 2 / 5 | 210–220 / 217–228 / 222–261 | 50–54 | 7,286–7,437 |

All errors were `Overloaded`. Every sampled fetch was 1 MiB, so cached
windows fetched 20–58 MiB of SST blocks across all owners, down from
2.22–2.55 GiB. The leader handled more `ReadIndex` requests per window as
goodput grew. Dividing the counter deltas by successful measured operations
gives 39% fewer at four clients and 33% fewer at twelve. Those ratios still
include warmup and background work in the counters. `RecoverSst` remains on
the request path, and cached 12-client windows also fetched 1,969–2,001
journal records. In both cached 12-client windows, the largest shard queue
p99 bucket ended at 262 ms across the owners, and the leader's `ReadIndex`
p99 bucket ended at 65.5 ms. The leader process used about 87% of one vCPU
across those windows, down from 95–96% with the cache disabled. The cache
remains opt-in and can hold up to 64 MiB of block payload per owner in this
layout.

### Sustained load with the SST cache

A fresh `6x3` group ran with 16 RPC workers, 32 cached blocks per tablet,
and member 3 as leader throughout. The driver ran six 45-second windows
after 5 s of warmup per window, in client order 4, 6, 8, 8, 6, 4.

| Clients | Successful ops/s | Errors | Get / Range / Txn p99 (ms) |
| ---: | ---: | ---: | ---: |
| 4 | 252.0–255.8 | 0 / 0 | 41.3–47.3 / 46.1–48.8 / 54.8–61.3 |
| 6 | 246.1–251.9 | 0 / 0 | 65.9–74.8 / 66.1–85.2 / 81.8–89.2 |
| 8 | 259.8–262.2 | 0 / 0 | 95.0–95.1 / 92.6–95.9 / 108.2–112.8 |

At eight clients, average goodput was 2.8% higher than at four and Txn p99
exceeded 100 ms in both windows. The highest per-owner `kv_shard_queue`
p99 bucket ended at 131 ms at eight clients and at or below 65.5 ms at
four and six. The leader's `ReadIndex` p99 bucket ended at or below 32.8 ms
in all six windows. For this workload, start with four clients when
targeting p99 below 100 ms. Six also met the target in both windows.

### Direct quorum tablet journal

Use `--layout 6x3 journal-6x3 etcd --groups 256 --clients 4 --warm 5 --seconds 45
--repeats 2 --rpc-workers 16 --kv-cache-blocks 32 --fuse-start-first 3` with the
same guest and CPU settings as above. Each layout uses fresh disks. The
baseline uses checkpoint interval 256 and its SST cache. In these runs the
direct journal kept values in owner memory, used its own per-tablet read
barrier, and retained the full write log. The comparison measures both storage
paths as configured; it does not measure large disk-backed value reads.

The first run used two 45-second windows per endpoint profile after a
5-second warmup. There were zero errors in all windows. The p99 ranges below
cover the reported percentiles for the two windows.

| Engine and endpoint profile | Successful ops/s | Get / Range / Txn p99 (ms) |
| --- | ---: | ---: |
| FuseDB baseline `6x3` | 231–234 | 49.5–50.7 / 54.0–62.1 / 67.8–74.7 |
| FuseDB tablet journal `6x3` | 437–603 | 31.7–41.6 / 28.8–41.9 / 44.6–61.0 |
| etcd 3.6.7 leader | 571–728 | 14.1–26.1 / 13.4–25.5 / 16.2–29.6 |
| etcd 3.6.7 spread | 507–705 | 13.9–52.1 / 14.5–52.1 / 18.0–65.8 |

The baseline and journal groups both had member 3 as the background Raft
leader. The run used three Firecracker guests on one host. Raw logs and
configuration are in `/tmp/opencode/fusedb-tablet-journal-ab-01/`.

#### Concurrent journal RPCs

The next run started the remote journal RPC before executing the local one.
Each row is one 45-second window after 5 seconds of warmup, with the same
48 MiB dataset and a 60/20/20 Get/Range/Txn mix. The run used fresh disks,
the same VM and client CPU sets as the first run, and no client retries.
Each cell reports successful ops/s, then Get / Range / Txn p99 in ms.

| Engine and endpoint profile | 4 clients | 8 clients | 12 clients |
| --- | ---: | ---: | ---: |
| FuseDB baseline `6x3` | 248; 45.0 / 51.8 / 63.5 | 228; 122.6 / 127.5 / 128.5 | 252; 151.0 / 188.7 / 198.3 |
| FuseDB tablet journal `6x3` | 907; 9.2 / 9.0 / 12.7 | 1,109; 18.3 / 18.7 / 22.3 | 1,210; 27.0 / 27.4 / 31.6 |
| etcd 3.6.7 leader | 815; 10.0 / 10.2 / 11.8 | 1,205; 13.7 / 13.4 / 14.6 | 1,460; 16.9 / 16.6 / 16.4 |
| etcd 3.6.7 spread | 764; 10.3 / 10.3 / 13.7 | 757; 25.8 / 25.1 / 22.8 | 1,214; 23.5 / 23.7 / 21.2 |

Only the 12-client FuseDB windows had errors: 13 baseline and 14 journal
`Overloaded` responses. At four and eight clients the journal delivered
3.7× and 4.9× baseline goodput, respectively. It was ahead of etcd through
the leader at four clients but behind at eight. These windows were not
repeated, and unrelated VMs shared host CPUs during the run. The measurements
do not establish variance on an otherwise idle host. Raw artifacts:
`/tmp/opencode/fusedb-tablet-journal-ab-03-mix/`.

#### Single-operation windows

The next run used one 45-second window at four clients for each of
`--workload get`, `--workload range` (eight values), and `--workload txn`
(four writes). Each workload started on fresh disks with the same 48 MiB
seed. All windows had zero errors. Cells are successful ops/s and p99 in ms.

| Engine and endpoint profile | Get | Range | Txn |
| --- | ---: | ---: | ---: |
| FuseDB baseline `6x3` | 503 / 16.7 | 281 / 88.1 | 23.6 / 611.8 |
| FuseDB tablet journal `6x3` | 1,100 / 7.5 | 961 / 11.0 | 471 / 17.6 |
| etcd 3.6.7 leader | 1,124 / 6.5 | 804 / 15.2 | 248 / 80.7 |
| etcd 3.6.7 spread | 1,021 / 6.6 | 596 / 15.5 | 461 / 18.1 |

Baseline Raft leaders were 2 / 3 / 3 across Get / Range / Txn. In its Txn
window the leader's `raft_read_index`, `raft_publish` and `peer_store_rpc`
p99 buckets ended at 262 ms, and all three owners ran checkpoints. The
etcd leader-only Txn window was also slower than its spread window. Neither
ordering is established by a repeated run. Raw artifacts are in
`/tmp/opencode/fusedb-tablet-journal-ab-04-{get,range,txn}/`.

#### Segment-backed journal mixed load

The `record-v3` build ran the 48 MiB mixed workload on fresh disks for
each engine, with one 45-second window per client count and endpoint
profile after 5 seconds of warmup. Both FuseDB modes held member 3 as
their Raft leader, and etcd held member 2. The baseline used its 256-entry
checkpoint interval and 32 cached SST blocks per tablet. Journal
checkpointing was disabled. At 1 KiB per value, this workload exercises
inline records and does not measure large segment-backed reads or writes.

| Engine and endpoint profile | 4 clients, ops/s · p99 (ms) | 8 clients, ops/s · p99 (ms) | 12 clients, ops/s · p99 (ms) |
| --- | ---: | ---: | ---: |
| FuseDB baseline `6x3` | 268 · 41.6 / 47.6 / 57.4 | 244 · 108.0 / 119.9 / 129.3 | 253 · 151.9 / 159.2 / 174.0 |
| FuseDB tablet journal `6x3` | 881 · 9.0 / 9.1 / 11.9 | 1,121 · 17.4 / 17.5 / 21.2 | 1,234 · 26.1 / 25.7 / 30.4 |
| etcd 3.6.7 leader | 793 · 10.4 / 10.4 / 11.7 | 1,191 · 14.4 / 14.6 / 15.0 | 1,448 · 19.1 / 20.1 / 19.6 |
| etcd 3.6.7 spread | 702 · 12.1 / 12.1 / 13.8 | 979 · 20.7 / 21.0 / 19.7 | 1,156 · 30.2 / 30.1 / 34.0 |

Each p99 triplet is in Get / Range / Txn order. At four and eight clients
the journal delivered 3.3× and 4.6× baseline goodput, respectively, with
zero errors. At twelve clients both FuseDB modes returned seven `Overloaded`
responses. All etcd windows completed without errors. Journal goodput was
11% above etcd leader-only at four clients and 6% and 15% below it at eight
and twelve clients. Three other VMs shared the host during this run. Raw
artifacts are in `/tmp/opencode/fusedb-tablet-journal-segments-ab-01/`.

#### Txn repeat and checkpointed mixed load

The Txn-only repeat used four clients and two 45-second windows per
profile. Baseline member 3 started two seconds earlier and remained the
leader. The journal's background Raft leader was member 1 and etcd's
leader was member 2. All windows completed without errors.

| Engine and endpoint profile | Goodput, ops/s (r1 / r2) | Txn p99, ms (r1 / r2) |
| --- | ---: | ---: |
| FuseDB baseline `6x3` | 99.62 / 94.76 | 113.2 / 104.5 |
| FuseDB tablet journal `6x3` | 499.27 / 500.27 | 15.9 / 16.0 |
| etcd 3.6.7 leader | 523.91 / 519.93 | 14.8 / 17.0 |
| etcd 3.6.7 spread | 447.16 / 447.29 | 20.2 / 21.9 |

The repeat did not reproduce the earlier 23.6 ops/s baseline window or the
etcd leader-only slowdown. Raw artifacts are in
`/tmp/opencode/fusedb-tablet-journal-segments-ab-03-txn/`.

A separate journal-only run repeated the mixed workload with
`--journal-workload-checkpoint 256` and member 3 as background Raft leader.

| Clients | Goodput, ops/s | Get / Range / Txn p99, ms | Errors |
| ---: | ---: | ---: | ---: |
| 4 | 820.09 | 12.1 / 12.2 / 18.6 | 0 |
| 8 | 1,126.29 | 17.6 / 17.8 / 20.0 | 0 |
| 12 | 1,230.76 | 28.4 / 27.0 / 47.8 | 700 `Overloaded` |

The 12-client window had similar goodput to the checkpoint-disabled window
above, with Txn p99 up from 30.4 ms and 428 / 139 / 133 overloads across Get,
Range and Txn. Both settings have one mixed-load window per client count.
Raw artifacts are in `/tmp/opencode/fusedb-tablet-journal-segments-ab-04-checkpoint/`.

#### Leader loss and owner transfer

Run `scripts/kv_grpc_local.py DIR --faults-only --clients 8 --seconds 12`
with and without `--kv-quorum-journal`, using a new directory each time.
This is a separate native-loopback experiment: one owner, two tablets and a
2:1:1 Get/Range/Txn mix. The two runs elected different initial Raft leaders;
in both cases the KV owner was on another member. The transfer deliberately
includes a 750 ms pause before starting the replacement. Times below are from
the driver's phase switch to the first successful operation of each type.

| FuseDB mode | Raft leader stopped: Get / Range / Txn | Owner stopped: Get / Range / Txn | Verified ACKs / ACK replays |
| --- | ---: | ---: | ---: |
| Baseline | 1,125 / 1,142 / 1,147 ms | 874 / 884 / 875 ms | 4,004 / 2 |
| Tablet journal | 4 / 8 / 9 ms | 1,174 / 1,176 / 1,176 ms | 26,280 / 2 |

There were no journal errors in the leader-loss phase. The baseline returned
160 `Unavailable` errors in that phase. Both modes saw RPC errors while the
replacement owner was offline and verified all acknowledged transactions
afterward. This run did not compare failover with etcd. Raw artifacts:
`/tmp/opencode/fusedb-tablet-journal-faults-01-{baseline,journal}/`.

The same loopback scenario on the segment-backed build stopped Raft leader
3 while member 1 owned KV in both modes. First successful calls and the ACK
audit were:

| FuseDB mode | Raft leader stopped: Get / Range / Txn | Owner stopped: Get / Range / Txn | Verified ACKs / ACK replays |
| --- | ---: | ---: | ---: |
| Baseline | 1,606 / 1,604 / 1,606 ms | 1,899 / 1,902 / 1,896 ms | 5,446 / 2 |
| Segment-backed tablet journal | 4.1 / 5.8 / 3.9 ms | 1,258 / 1,261 / 1,258 ms | 24,850 / 2 |

During Raft leader loss the baseline returned 232 `Unavailable` errors and
the tablet journal reported zero errors. Goodput reached 492 and 2,196 op/s,
respectively. The owner-loss phase includes the 750 ms pause and the
replacement startup. The smaller baseline time in the earlier run shows
the variability of owner transfer across single runs. Raw artifacts are in
`/tmp/opencode/fusedb-tablet-journal-segments-faults-01-{baseline,journal}/`.

#### Raft leader loss on Firecracker, including etcd

Use `--leader-loss --layout 6x1 journal-6x1 etcd --groups 256 --clients 8
--warm 3 --seconds 12 --fuse-start-first 3 --fuse-start-delay 2` with the
same VM and client CPU sets as the mixed-load run. Both FuseDB modes used
member 1 for all six KV tablets. The runner verified the leader before
stopping its VM. The etcd clients spread across all three endpoints before
the stop and moved the clients assigned to the failed endpoint to a survivor
afterward. The driver measures calls started after confirmation that the VM
stopped. Each window uses the 60/20/20 mix and no request retries.

| Engine | Goodput before / after, op/s | Post-stop Get / Range / Txn p99, ms | First successful Get / Range / Txn, ms | Post-stop errors |
| --- | ---: | ---: | ---: | ---: |
| FuseDB baseline | 255 / 295 | 65.6 / 61.9 / 66.2 | 2,148 / 1,897 / 2,669 | 0 |
| Segment-backed tablet journal | 1,437 / 1,225 | 14.2 / 14.3 / 17.3 | 894 / 892 / 897 | 0 |
| etcd 3.6.7 spread | 1,042 / 767 | 34.4 / 34.5 / 23.8 | 1,479 / 1,470 / 1,494 | 0 |

Both FuseDB modes stopped member 2 and etcd stopped member 1. Member 3 became
leader in all three runs. The baseline recorded three errors in the healthy
window. These are single trials on one physical host, with the journal
checkpoint interval disabled for the mixed load. The direct quorum waits for
its preferred peer before retrying with the other peer, so an unresponsive
peer can add a transport timeout even with Raft off the KV path. The archived
metrics were sampled before the stop, leaving the cause of the 0.89 s
first-success time unresolved. Raw artifacts are in
`/tmp/opencode/fusedb-tablet-journal-segments-firecracker-faults-02/`.

The post-cutover repeat used the same workload and CPU allocation. The
journal owner on member 1 lost member 3, so its preferred peer (member 2)
remained available. The first Get / Range / Txn completed in 6.9 / 8.1 /
9.7 ms. The archived run lost member 2. The repeat measures the case with
the preferred replica still available. Raw counters and logs are in
`/dev/shm/fusedb-cutover-repro.JE7A2P/faults/`.

| Engine | Goodput before / after, op/s | Post-stop Get / Range / Txn p99, ms | First successful Get / Range / Txn, ms | Post-stop errors |
| --- | ---: | ---: | ---: | ---: |
| FuseDB baseline | 248 / 295 | 62.3 / 64.8 / 68.5 | 1,918 / 2,922 / 2,669 | 0 |
| Segment-backed tablet journal | 1,421 / 1,454 | 12.8 / 12.5 / 15.8 | 6.9 / 8.1 / 9.7 | 0 |
| etcd 3.6.7 spread | 1,053 / 939 | 30.9 / 30.5 / 21.4 | 1,286 / 1,297 / 1,290 | 0 |

A journal-only repeat stopped member 2. The first Get / Range / Txn took
898 / 908 / 901 ms. Goodput went from 1,449 to 1,259 op/s and post-stop
p99 was 13.4 / 13.4 / 16.9 ms, with zero errors. The owner recorded three
read barriers and one journal accept in the 0.52–1.05 s histogram bucket,
consistent with waiting for the failed preferred peer before falling back.
The owner recorded zero generation blocks or recoveries. Raw metrics are
in `/dev/shm/fusedb-cutover-repro.JE7A2P/preferred-peer-loss/`.

### Capacity and restart

Run the same command with `--layout 6x3 etcd --checkpoint 16 --capacity 8 16
32 --capacity-batch 4 --repair` in place of the mixed-load flags. Each group
target adds 12 MiB of live data in 16-key transactions with 64 KiB values.
The first target must supply at least one checkpoint interval of transactions
per tablet. The runner checks the least free space of any guest between
write batches, waits for published FuseDB checkpoints and journal retirement,
and compacts etcd through the current revision minus 256. If a batch only
partly completes, the preceding verified stage defines the reported volume.

After `SIGKILL` and restart of all guests, the driver reads and compares every
value in the completed stage. With `--repair`, FuseDB also scans all published
blobs and copies missing payloads to each member before restart. It repeats
the scan after restart and requires zero new copies for the three-copy result.
`--repair-space-wait` gives background GC a bounded interval to reclaim space
when the fullest member is below the repair threshold after checkpointing.
The fill and verification driver retries transient errors with a 30-second
budget per key group and reports retries on success. A byte mismatch fails
immediately. For etcd, the runner also compares each member's local KV hash
at the same revision and compaction boundary.

For the direct journal use `--layout journal-6x3 --repair`. The runner
repairs each disk from the committed tablet view before stopping all guests.
After restart it compares every value byte for byte through the owners and
separately audits the checkpoint, pinned records and tail on each of the
three disks. It requires a stable journal head and checkpoint across scan
pages and zero missing records after restart. A fill error leaves the head
ambiguous and prevents a journal capacity result.

The initial, unsplit redb format verified **384 MiB** (6,144 values) with
zero retries, and the post-restart audit found all records on all three
disks. Free space was 2,163 / 2,163 / 2,165 MiB. Splitting large records
avoided redb's 2 MiB allocation for a record slightly over 1 MiB. A subsequent
fill reached 2,496 MiB. Repair then stopped at tablet 101 on member 3 with
`Unavailable`. Its last guest sample showed about 1,450 MiB free and disk
usage still rising during the repair attempt. The logs do not identify which
repair stage returned the error. The run ended before a full restart and
three-copy verification. Raw artifacts are in
`/tmp/opencode/fusedb-tablet-journal-capacity-{01,02}/`.

The archived split-record binary reproduced `Unavailable` twice on tablet
101 of member 3 at cursor 176. A third attempt completed the page. The
first failure snapshot showed about 1,503 MiB free on member 3 and 434 MiB
on each peer. The archived counters aggregate journal calls and do not
identify the failing RPC within the page. The runner then verified all
39,936 values after a full restart and found zero missing objects on each
replica. Each disk had 433 MiB free. Artifacts are in
`/dev/shm/fusedb-cutover-repro.JE7A2P/archive-redb-repair/`.

The next run verified **2,400 MiB (2.344 GiB)** with three copies on fresh
3 GiB disks: `journal-6x3`, a 64-entry checkpoint interval, 36 MiB fill
batches, and three driver workers. Repair copied 0 / 802 / 1,378 objects
(records and checkpoints) in 9.7 / 20.4 / 27.4 s. After stopping and restarting
all guests, readiness took 15.23 s and all **38,400** values matched byte for
byte in 10.25 s without retries. The local audit found zero missing records
on every member. Free space after audit was **517 / 518 / 518 MiB**. The run
stopped at its configured target. Raw results are in
`/tmp/opencode/fusedb-tablet-journal-capacity-03/`.

The fourth run verified **2,472 MiB (2.414 GiB)** with the same settings on
fresh disks. After restarting all three guests, readiness took 12.59 s and
all **39,552** values matched byte for byte in 10.40 s without read retries.
The local audit found zero missing records on each member. One audit page
required a retry after a peer HTTP/2 keepalive timeout. Free space after
audit was **445 / 446 / 446 MiB**. The runner skipped the next 36 MiB batch
because the fullest disk had 447 MiB free and the guard required 456 MiB
(384 MiB reserve plus twice the batch size). This is a verified lower bound.
Raw results are in `/tmp/opencode/fusedb-tablet-journal-capacity-04/`.

The fifth run used 12 MiB batches beyond 2,472 MiB and verified **2,520 MiB
(2.461 GiB)** with three copies on fresh disks. All three guests restarted
and reached readiness in 14.32 s. All **40,320** values matched byte for
byte in 10.27 s, and the local audits completed in 9.7 / 9.7 / 9.5 s with
zero missing records. Neither verification nor audit needed retries. Free
space before restart was 398 / 399 / 399 MiB and after audit was **396 / 397 /
397 MiB**. The runner skipped the batch targeting 2,532 MiB because the
fullest disk had 398 MiB free and the guard required 408 MiB (384 MiB
reserve plus twice the batch size). Raw results are in
`/tmp/opencode/fusedb-tablet-journal-capacity-05/`.

With the segment-backed format on three fresh 3 GiB disks, the same workload
verified **2,532 MiB (2.473 GiB)**. Repair copied 0 / 846 / 1,692 objects before
restart. The guests reached readiness in 3.45 s after a full restart and
all **40,512** values matched byte for byte in 13.40 s without read retries.
Each local audit found zero missing objects. All three disks had 397 MiB
free after audit. The next 12 MiB batch was skipped because the guard
required 408 MiB free. Raw results are in
`/tmp/opencode/fusedb-tablet-journal-segments-capacity-01/`.

The next segment-backed run lowered the reserve from 384 to 256 MiB and
used 12 MiB batches above 2,532 MiB. It verified **2,652 MiB (2.590 GiB)**
and **42,432** values on three fresh 3 GiB disks. Repair copied 0 / 886 /
1,764 objects with one transient `Unavailable` on member 3. Full restart
to readiness took 5.10 s, and byte-for-byte verification took 12.12 s
without retries. The local audits found zero missing records, and free
space was **277 MiB on each disk**. The batch targeting 2,664 MiB required
280 MiB free and was skipped. The run establishes a verified lower bound.
Raw results are in `/tmp/opencode/fusedb-tablet-journal-segments-capacity-02/`.

With a 64 MiB reserve, `capacity-03` verified **2,844 MiB (2.777 GiB)** and
**45,504 values** on three fresh 3 GiB ext4 disks on tmpfs. Repair copied
0 / 950 / 1,887 objects and retried one `Unavailable` page on member 3.
After a full restart, readiness took 3.39 s and the byte-for-byte comparison
took 14.32 s with zero retries. All three local audits found zero missing
objects. Each disk had 85 MiB free before the restart and after the audit.
The guard required 88 MiB to attempt the next 12 MiB batch targeting
2,856 MiB. The filesystem had 2,933 MiB free at the start, and the run
established a lower bound for the workload at the configured reserve.
Raw results are in `/tmp/opencode/fusedb-tablet-journal-segments-capacity-03/`.

The capacity runs enabled frequent checkpoints and hashed large journal
records. The throughput and p99 figures above describe the mixed-load and
owner-transfer configurations.

The baseline acknowledges with two durable payload receipts and a Raft commit.
The direct journal acknowledges after two durable journal receipts. Disk space
for a third payload copy matters when sizing a three-copy deployment.
Three replicas on 3 GiB disks give a theoretical ceiling of 3 GiB of unique
payloads. Filesystem overhead, journal, history, checkpoint staging and GC
all draw from the same per-member budget.

The smoke run used `--layout 6x3 etcd --rpc-workers 16 --checkpoint 8
--capacity 4 8 --capacity-batch 2 --repair`. Both engines recovered 96 MiB
and verified all 1,536 values byte for byte. FuseDB's first successful
readiness check after restarting all three VMs took 2.82 s. All six tablet
checkpoints covered their journal heads at entry 16, and after repair and
restart a complete repair scan copied zero blobs on each member. The least
free space across its three disks was 2,837 MiB. etcd's readiness check took
3.42 s. Each endpoint verified the full key set, and the least free space
after restart was 2,587 MiB.

FuseDB verified **1,920 MiB (1.875 GiB)** with three copies in `6x3` using
16 RPC workers, a 16-entry checkpoint interval, 48 MiB fill batches, and three
driver workers for fill and verification. All six tablets reached journal head
320 with disk checkpoints at entries 309–320 and verified prefix retirement.
Repair copied 1,926 blobs to member 3 in 285 s. After restarting all three VMs,
the cluster answered the readiness probe in 3.61 s. The driver verified all
30,720 values in 16.92 s with zero retries, and the repair audit copied zero
blobs on each member. The disks had 1,003 / 1,003 / 1,011 MiB free after
verification and audit. This run ended at its last configured target.

Across the three members through the 1,920 MiB stage, the p99 upper bounds
were 1.0 ms for KV checkpoint capture, 2.10 s for packing, 4.19 s for
replicated staging, and 131 ms for publication. The full Raft checkpoint
upper bound was 65.5 ms across 15 observations. KV checkpoint staging spent
seconds packing new value blocks from journal records and replicating them.

In an earlier run the 2,112 MiB stage dropped to 383 MiB free on its fullest
member, below the 384 MiB reserve. That run ended before repair and hit
`Unavailable` during post-restart verification. Another run hit a write
deadline for `ab/02/000030/` at the 384 MiB stage, followed by `Unavailable`
during repair. The pre-batch sample showed at least 2,535 MiB free on every
disk. That run saved no failure-time metrics, so the slow write stage could
not be identified from the artifacts. The batch completed in the other runs.

A repeat using the FuseDB binary extracted from the archived VM image
wrote the final 48 MiB batch in 1.75 s. All three replicas passed a local
audit and the client verified all 6,144 values after the full restart. The
write deadline did not recur. The runner now saves guest counters and server
metrics on fill, verification and journal repair errors. Artifacts are in
`/dev/shm/fusedb-cutover-repro.JE7A2P/baseline-384/`.

A staged run with 36 MiB fill batches reached 2,112 MiB and verified all
33,792 values in 28.55 s with zero retries after restarting all three VMs.
All six disk checkpoints covered entry 352 and the retirement probe passed.
Repair requires at least 512 MiB free with this reserve setting. The fullest
member had 495 MiB free before restart and 740 MiB afterward, so the runner
skipped repair and recorded `fuse_repair_audited=false`.

The repeat reached **2,112 MiB (2.0625 GiB)** with three copies. It had
616 MiB free on the fullest disk before repair and needed no extra GC wait.
Repair copied 2,118 blobs to member 3 in 307 s. All three VMs restarted and
reached readiness in 10.23 s. The driver verified all 33,792 values in
43.04 s with zero retries, and each member's repair audit copied zero blobs.
Free space after the audit was 810 / 810 / 819 MiB. The run ended at the
highest configured target.

The etcd run with 768 MiB of guest RAM stopped during the batch targeting
960 MiB with an RPC cancellation. With 2 GiB of RAM per guest, etcd wrote
2,016 MiB and stopped before the next 48 MiB batch at 434 MiB free on the
fullest disk. That run exhausted the 40-second readiness retry budget after
restarting all three VMs, before byte verification or the local hash audit.
With `--ready-timeout 180`, the repeat reached readiness in about 125 s
and all three endpoints verified the 32,256 values (2,016 MiB) byte for
byte with zero retries. The local `HashKV` request timed out during the
audit. The runner supports independent per-member hash deadlines and
records the byte verification result even if the local hash audit fails.

With `--vm-memory-mib 2048 --ready-timeout 180 --hash-timeout 300` and
parallel local hashes, etcd verified **2,016 MiB (1.969 GiB)** with three
copies. All three VMs reached readiness in 124.75 s, and each endpoint
verified 32,256 values with zero retries in 40.5–47.1 s. All three members
returned `HashKV=2034258097` at revision 2,018 and compaction boundary 1,762.
The smallest disk free-space reading was 448 MiB before and after restart.
The batch guard required 480 MiB free for the next 48 MiB batch. These tested
volumes establish lower bounds on three-copy capacity on three 3 GiB disks.

| Engine | Verified live data | Readiness after full restart | Least free space after audit |
| --- | ---: | ---: | ---: |
| FuseDB segment-backed tablet journal `6x3` | 2,844 MiB | 3.39 s | 85 MiB |
| FuseDB baseline `6x3` | 2,112 MiB | 10.23 s | 810 MiB |
| etcd 3.6.7, 2 GiB RAM per guest | 2,016 MiB | 124.75 s | 448 MiB |

The FuseDB baseline reached its configured target. The tablet journal and
etcd reached their respective free-space guards at different batch sizes.

The two 2 GiB RAM repeats took about 125 s to pass the client readiness
probe. During the first repeat, the metrics service reported a leader and
2,045 applied and committed proposals on every member while client RPCs
were still timing out. In the second repeat, startup RSS high-water marks
were about 1.85 GiB per member, with no OOM or out-of-space errors in the
guest logs. The first repeat logged a local member-publication timeout,
multi-second member-attribute applies and delayed heartbeats early in
startup. In the parallel-hash repeat, connection refusals ended by 2.6 s,
followed by roughly five-second `Cancelled` or `DeadlineExceeded` responses.
The server logs recorded slow member-attribute applies about 110–122 s
after etcd startup. All endpoints passed the linearizable readiness check
at 124.75 s. Part of the delay followed Raft log application in the first
repeat. The logs do not time backend recovery or compaction separately.

An instrumented repeat returned `Cancelled` during the batch targeting
2,112 MiB and failed to pass readiness within 180 s after restart. Near
the deadline, all three members reported a leader and 2,092 committed
proposals, with 2,070–2,071 applied. Between 155 and 182 s the applied count
increased by eight on each member while readiness probes kept returning
`Cancelled`. Each guest logged eight slow applies for transactions from
the batch that timed out. Those applies took 3.19–4.49 s. Process RSS at
the deadline was 1.82–1.84 GiB per member.
This run produced no verified capacity result. The guest logs
and metrics captured during readiness are in
`/dev/shm/fusedb-cutover-repro.JE7A2P/etcd-readiness/`.

## Static placement on four Firecracker VMs

The Raft-backed FuseDB baseline uses a fixed three-member group. The
four-member benchmark compares the direct journal with etcd. The VMs in
both configurations share one physical host.

`journal-12x4` splits the 12 prefixes across four owners. Each three-member
subset holds three tablets. Each node owns three tablets, stores nine and
is the first remote peer for three. Members 1–3 still run the background
BlobStorage Raft group. Member 4 serves the direct journal. The `journal-12x3`
comparison uses the same prefix boundaries and keeps all 12 tablets on each
of its three disks. etcd 3.6.7 uses a single Raft group and stores the full
dataset on every voting member, with a quorum of two out of three or three
out of four. Reads stay linearizable in all runs.

Each node starts with the same `journal-placement.conf` alongside
`members.conf`. Each row lists a tablet ID followed by its three member IDs
in a fixed order. Each owner tries the member after itself in that list,
wrapping from the last member back to the first. The first startup durably
binds the map to the local journal. A populated journal requires its
original map on restart. Startup also rejects applying an explicit map to a
populated journal that used the default three-member placement. Moving an
existing dataset to the four-node map uses `migrate-kv-journal`.

### Offline migration to four members

Stop application writes and allow any pending operations to resolve. Repair
every source tablet onto all three replicas and run the local journal audit.
Stop all three source processes before copying. The command requires matching
heads, checkpoints, pins and live record bytes across the source replicas.
Keep the source offline during validation and retire it when traffic switches
to the target.

Initialize a fresh shared target root with `fusedb init TARGET`. Add member
4 to `TARGET/members.conf` and write `TARGET/journal-placement.conf` with
every initialized source tablet ID and its new replica triplet. Keep the
original tablet IDs and key boundaries when configuring the target owners.
Supply the source roots in member order, repeating the root if the three
members share it. For separate hosts, use offline copies of the private
source directories and their placement files.

```sh
fusedb migrate-kv-journal TARGET SOURCE_1 SOURCE_2 SOURCE_3
```

The command initializes the fourth journal and copies the existing checkpoint,
its pinned records and the tail onto every assigned target disk. The preserved
checkpoint and records carry revisions, retained history, leases and request
results. Lease deadlines continue to use wall time. The scope is direct KV
tablets. Transfer SQL and Raft-backed data independently. An interrupted copy
leaves a durable marker that prevents target startup. Retry using a fresh
target. Start the target owners with a positive `--kv-snapshot-entries` so
they can reconfirm the recovered checkpoint on a quorum. Verify the values
through the configured owners and audit each assigned replica before routing
application traffic.

A local run on tmpfs migrated 1,152 MiB across 12 tablets from three full
replicas to the four-member map. The offline copy took 8.88 s after source
repair and audit. After starting and then restarting all four members, the
client verified all 18,432 values byte for byte in 2.39 s. The local audit
found zero missing objects on all 36 assigned replicas and confirmed that
every tablet retained its source head and checkpoint. The integration test
also checks historical reads, leased values and exact request replay. The
local run used `/tmp/opencode/fusedb-kv-migration-run.py` and wrote its summary
to `/tmp/opencode/fusedb-kv-migration-run.log`.

### Initial uniform-load runs

Both layouts used 48 MiB of seeded data and two 12-second windows at each
client count. Each window started with three seconds of warmup. The initial
run pinned the VMs to `0,2`, `4,6`, `1,3` and `5,7`, with a client on `8,10`.
VMs shared physical cores through SMT, and builds and tests also ran on the
host. The table records the range of the two observed goodput values.

| Engine and routing | Nodes | 8 clients, op/s | 16 clients, op/s | 32 clients, op/s |
| --- | ---: | ---: | ---: | ---: |
| FuseDB journal owners | 3 | 1,169–1,401 | 1,780–1,847 | 2,168–2,211 |
| FuseDB journal owners | 4 | 546–1,027 | 1,046–1,581 | 1,785–1,865 |
| etcd leader | 3 | 607–1,287 | 1,228–1,648 | 2,247–2,671 |
| etcd leader | 4 | 935–972 | 1,398–1,399 | 2,054–2,061 |
| etcd spread | 3 | 1,036–1,077 | 835–1,158 | 1,775–2,291 |
| etcd spread | 4 | 781–784 | 1,123–1,126 | 1,612–1,637 |

For the journal, the first 32-client window recorded 4,125 / 4,191 / 4,160
durable accepts on three replicas and 2,646 / 2,743 / 2,693 / 2,680 on four.
Counters include warmup and maintenance. The near-even distribution of
accepts in this window tracks the balanced replica and owner map. Absolute
throughput varied across repeats. The raw RPC, CPU, RX/TX, disk, and replica
samples are in `/tmp/opencode/fusedb-scale-v1-ab-{3,4}/`.

### Uniform load with one vCPU per guest

The repeat used one vCPU and 768 MiB of RAM per guest. Guests were pinned
to CPUs 0, 2, 4 and 6, with the three-node configuration using the first
three sets. The client ran on CPU 8. The compared processes used distinct
physical cores. The host also had other VMs running. The runner executed the
configurations sequentially with no concurrent builds or test suite. Both
FuseDB layouts used 16 RPC workers and a 256-entry checkpoint interval.

```sh
python3 -B scripts/kv_compare_firecracker.py /path/to/new-output \
  --rootfs "$guest_rootfs" --kernel "$vmlinux" --etcd "$etcd" --etcdctl "$etcdctl" \
  --tmpfs "$data_tmpfs" --node-count 4 --layout journal-12x4 etcd \
  --vm-vcpus 1 --vm-cpus 0 2 4 6 --client-cpus 8 --rpc-workers 16 \
  --groups 256 --clients 8 16 32 --warm 3 --seconds 12 --repeats 2 \
  --journal-workload-checkpoint 256
```

For three nodes, use `--node-count 3 --layout journal-12x3 etcd --vm-cpus 0 2 4`.
The four-node layout needs a fourth TAP on the same isolated bridge.
`--workload hot-mix` forces 80% of requests to `ab/00/` and distributes the
remaining 20% uniformly over all 12 prefixes, including `ab/00/`.

| Engine and routing | Nodes | Clients | Goodput, op/s | Get / Range / Txn p99, ms | Errors in both windows |
| --- | ---: | ---: | ---: | ---: | ---: |
| FuseDB journal owners | 3 | 8 | 1,295–1,468 | 12.6–15.7 / 13.5–17.4 / 20.0–23.9 | 0 |
| FuseDB journal owners | 4 | 8 | 1,275–1,446 | 12.5–15.8 / 12.7–17.1 / 20.1–21.8 | 0 |
| FuseDB journal owners | 3 | 16 | 1,649–1,734 | 27.8–38.5 / 26.3–36.2 / 41.8–44.3 | 397 |
| FuseDB journal owners | 4 | 16 | 1,635–1,711 | 27.5–35.3 / 27.6–30.0 / 40.4–53.9 | 381 |
| FuseDB journal owners | 3 | 32 | 1,944–2,010 | 54.3–57.5 / 54.2–59.1 / 59.1–70.8 | 1,055 |
| FuseDB journal owners | 4 | 32 | 1,865–1,916 | 55.7–67.0 / 56.4–68.1 / 70.8–77.4 | 1,225 |
| etcd leader | 3 | 8 | 1,021–1,031 | 16.9–17.0 / 16.1–16.2 / 16.2–17.1 | 0 |
| etcd leader | 4 | 8 | 863–879 | 18.5–19.6 / 18.9–19.7 / 19.9 | 0 |
| etcd leader | 3 | 16 | 1,459–1,467 | 23.3–23.4 / 23.4–23.8 / 22.3–23.1 | 0 |
| etcd leader | 4 | 16 | 1,252–1,259 | 24.4–25.0 / 24.3–25.6 / 23.5–23.8 | 0 |
| etcd leader | 3 | 32 | 2,152–2,187 | 30.3–30.7 / 29.7–30.7 / 28.4–29.5 | 0 |
| etcd leader | 4 | 32 | 1,844–1,892 | 32.3–34.1 / 32.2–33.2 / 29.5–30.9 | 0 |
| etcd spread | 3 | 8 | 866–885 | 21.5–21.8 / 21.0–21.1 / 17.0–17.3 | 0 |
| etcd spread | 4 | 8 | 703–713 | 24.7–25.0 / 24.7–25.3 / 20.1–20.2 | 0 |
| etcd spread | 3 | 16 | 1,223–1,264 | 27.9–29.3 / 27.7–30.1 / 22.5–23.0 | 0 |
| etcd spread | 4 | 16 | 988–1,012 | 33.9 / 33.7–35.0 / 25.0–25.9 | 0 |
| etcd spread | 3 | 32 | 1,780–1,846 | 39.0–41.9 / 38.6–41.8 / 28.7–30.5 | 0 |
| etcd spread | 4 | 32 | 1,451–1,458 | 43.3–44.0 / 42.8–46.1 / 31.3–31.7 | 0 |

At 32 clients, mean FuseDB goodput went from 1,977 to 1,890 op/s (−4.4%).
Mean etcd goodput went from 2,169 to 1,868 op/s with leader routing and from
1,813 to 1,455 op/s with spread routing. All FuseDB errors in this table
were `Overloaded`. The first 32-client window showed the following per-node
load in member order. The CPU and network deltas include warmup and use
the interval between the guest's two-second samples. Process CPU is a
percentage of one vCPU. Disk is guest filesystem space in use after the window and
includes the journal or etcd WAL and backend. Journal accepts count local
durable accepts on each replica, including recovery or maintenance traffic.

| Engine and routing | Nodes | Process CPU, % | RX / TX, MiB/s per node | Disk used, MiB | Journal accepts |
| --- | ---: | ---: | --- | ---: | ---: |
| FuseDB journal owners | 3 | 56 / 58 / 57 | 4.38/5.24, 4.42/5.26, 4.40/4.88 | 116 / 75 / 70 | 3,776 / 3,846 / 3,790 |
| FuseDB journal owners | 4 | 52 / 54 / 55 / 55 | 3.18/3.81, 3.31/3.87, 3.29/3.90, 3.28/3.87 | 58 / 57 / 57 / 56 | 2,717 / 2,814 / 2,747 / 2,758 |
| etcd leader | 3 | 31 / 33 / 62 | 1.83/0.11, 1.78/0.24, 2.20/8.32 | 414 / 414 / 415 | — |
| etcd leader | 4 | 61 / 30 / 30 / 30 | 1.92/8.33, 1.53/0.10, 1.53/0.10, 1.53/0.10 | 335 / 334 / 334 / 334 | — |
| etcd spread | 3 | 47 / 48 / 59 | 2.08/1.72, 2.07/1.70, 1.87/5.04 | 383 / 379 / 380 | — |
| etcd spread | 4 | 57 / 46 / 47 / 46 | 1.63/5.12, 1.59/1.07, 1.60/1.10, 1.60/1.08 | 418 / 420 / 420 / 420 | — |

Raw results for all client counts are in `/tmp/opencode/fusedb-scale-v2-mix-{3,4}/`.

### Hot prefix with one vCPU per guest

The hot prefix belongs to tablet 100 on member 1 in both layouts. Its
four-node replica set is `134`, with member 3 as the preferred remote peer.
The remaining tablets preserve the same uniform placement as in the
preceding run. The table reports p99 for successful calls and sums errors
over both 12-second windows.

| Engine and routing | Nodes | Clients | Goodput, op/s | Get / Range / Txn p99, ms | Errors | Successful calls |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| FuseDB journal owners | 3 | 8 | 773–854 | 19.3–20.0 / 19.3–21.7 / 20.3–22.7 | 0 | 100% |
| FuseDB journal owners | 4 | 8 | 841–888 | 16.2–20.4 / 17.8–18.0 / 18.3–21.6 | 0 | 100% |
| FuseDB journal owners | 3 | 16 | 932–947 | 26.8–34.4 / 26.6–43.1 / 31.0–48.2 | 33,279 | 40.4% |
| FuseDB journal owners | 4 | 16 | 975–995 | 25.0–29.5 / 23.6–30.4 / 30.1–49.4 | 34,110 | 40.9% |
| FuseDB journal owners | 3 | 32 | 1,146–1,190 | 95.3–107.1 / 72.2–90.3 / 96.4–104.5 | 81,950 | 25.5% |
| FuseDB journal owners | 4 | 32 | 1,221–1,243 | 60.5–64.0 / 70.3–72.4 / 96.3–132.2 | 86,497 | 25.5% |
| etcd leader | 3 | 8 | 983–1,004 | 18.1–18.2 / 18.2–19.2 / 17.1–18.4 | 0 | 100% |
| etcd leader | 4 | 8 | 870–877 | 18.6–19.4 / 18.5–18.6 / 17.9–18.0 | 0 | 100% |
| etcd leader | 3 | 16 | 1,416–1,425 | 23.0–23.1 / 22.5–23.2 / 20.8–21.6 | 0 | 100% |
| etcd leader | 4 | 16 | 1,217–1,232 | 24.7–25.3 / 26.1–27.8 / 23.5–24.1 | 0 | 100% |
| etcd leader | 3 | 32 | 2,097–2,117 | 32.1–32.4 / 31.7–32.1 / 28.0–29.0 | 0 | 100% |
| etcd leader | 4 | 32 | 1,830–1,902 | 31.8–34.3 / 32.1–34.6 / 29.9–31.5 | 0 | 100% |
| etcd spread | 3 | 8 | 849–868 | 21.2–22.5 / 21.6–22.5 / 18.4–19.4 | 0 | 100% |
| etcd spread | 4 | 8 | 696–710 | 25.0–25.1 / 24.9–26.5 / 20.8–21.2 | 0 | 100% |
| etcd spread | 3 | 16 | 1,220–1,226 | 29.2–30.7 / 28.4–30.7 / 22.8–24.4 | 0 | 100% |
| etcd spread | 4 | 16 | 975–998 | 33.8–34.0 / 34.5–36.4 / 25.2–26.5 | 0 | 100% |
| etcd spread | 3 | 32 | 1,779–1,804 | 40.7 / 38.4–42.3 / 27.6–29.0 | 0 | 100% |
| etcd spread | 4 | 32 | 1,445–1,463 | 45.5–46.3 / 44.6–45.5 / 32.0–33.0 | 0 | 100% |

All FuseDB errors were `Overloaded`. The closed-loop driver issues a new
operation after each response. Fast overload responses increase the number
of attempts in a fixed-duration window, so compare error fractions as well
as counts. At 32 clients the fourth member raised mean hot-load goodput
from 1,168 to 1,232 op/s while the success fraction stayed at 25.5%.
The hot prefix still used one owner and one bounded tablet queue.

The first 32-client window showed the following per-node load. With three
nodes, members 1 and 2 accepted most of the journal work. With four nodes,
that work concentrated on members 1 and 3, consistent with the new
preferred peer for tablet 100. The owner's RX and CPU remained the highest
in the four-node run.

| Engine and routing | Nodes | Process CPU, % | RX / TX, MiB/s per node | Disk used, MiB | Journal accepts |
| --- | ---: | ---: | --- | --- | --- |
| FuseDB journal owners | 3 | 57 / 47 / 38 | 6.00/5.15, 4.08/2.86, 2.41/2.79 | 109 / 72 / 68 | 2,851 / 2,866 / 1,845 |
| FuseDB journal owners | 4 | 55 / 33 / 44 / 34 | 5.36/4.60, 1.67/1.97, 3.56/2.04, 1.67/1.93 | 74 / 64 / 56 / 52 | 2,393 / 1,466 / 2,424 / 1,479 |
| etcd leader | 3 | 32 / 33 / 61 | 1.80/0.14, 1.80/0.12, 2.16/8.00 | 413 / 414 / 415 | — |
| etcd leader | 4 | 61 / 30 / 30 / 30 | 1.92/8.20, 1.55/0.12, 1.55/0.11, 1.55/0.12 | 338 / 337 / 337 / 337 | — |
| etcd spread | 3 | 47 / 48 / 58 | 2.11/1.69, 2.09/1.64, 1.90/5.07 | 383 / 384 / 381 | — |
| etcd spread | 4 | 58 / 45 / 46 / 45 | 1.64/5.18, 1.61/1.08, 1.59/1.06, 1.61/1.07 | 421 / 423 / 423 / 423 | — |

Raw results are in `/tmp/opencode/fusedb-scale-v2-hot-mix-{3,4}/`.

### Verified capacity after full restart

The four-node FuseDB run used `--node-count 4 --layout journal-12x4 --checkpoint 64
--capacity-batch 1 --capacity-workers 4 --reserve 64 --repair`, 12 MiB per
batch and four fresh 3 GiB ext4 images on a dedicated 12 GiB tmpfs. The
full-copy space guard stopped before the batch targeting 3,828 MiB, budgeting
for three copies even where writes had only two durable receipts. At the
completed 3,816 MiB stage each disk was assigned 2,862 MiB of live values.

| Layout | Full copies per key | Verified live data | Readiness after full restart | Byte verification | Free MiB per disk after audit |
| --- | ---: | ---: | ---: | ---: | --- |
| FuseDB `journal-6x3` | 3 | 2,844 MiB / 45,504 values | 3.39 s | 14.32 s | 85 / 85 / 85 |
| FuseDB `journal-12x4` | 3 | 3,816 MiB / 61,056 values | 7.01 s | 14.85 s | 67 / 67 / 67 / 67 |
| etcd 3.6.7, 3 members | 3 | 2,016 MiB / 32,256 values | 124.75 s | 40.5–47.1 s per endpoint | 448 minimum |
| etcd 3.6.7, 4 members | 4 | 1,920 MiB / 30,720 values | 233.36 s | 38.67–47.25 s per endpoint | 494 / 491 / 492 / 494 |

The verified FuseDB volume grew by 34.2% across the two layouts. Verification
needed zero retries in both runs. Before restart, four-node repair copied
816 / 842 / 697 / 901 objects. After restart, the runner checked every value
byte for byte and audited all 36 assigned tablet replicas, including each
checkpoint, referenced record and tail. Every local audit found zero missing
objects. The raw results are in `/tmp/opencode/fusedb-scale-capacity-4/`.

The four-member etcd run used four 3 GiB ext4 images on tmpfs, two vCPUs
and 2 GiB RAM per guest, and fsync enabled. The fill stopped on `Cancelled`
during the batch targeting 1,968 MiB. The driver verified the preceding
1,920 MiB stage byte for byte through each endpoint with zero retries.
All four members returned `HashKV=160322284` at revision 1,956 and
compaction boundary 1,582. The verified volumes are lower bounds under the
tested settings. Raw results are in `/tmp/opencode/fusedb-etcd-capacity-4.5BOivd/`.

### Loss of an owner node

`--owner-loss 4 --node-count 4 --layout journal-12x4 --clients 8 --warm 3
--seconds 12 --groups 256 --rpc-workers 16 --journal-workload-checkpoint 256`
stops member 4 during uniform mixed load. After the runner confirms the
stop, the driver routes tablets 109–111 to members 2, 1 and 1. The
replacement routes start in standby.
Their first KV request triggers a durable quorum `Block` and recovery before
the worker serves it. The operator or driver controls when traffic moves.

Before the stop, the initial trial delivered 1,292 op/s with p99 of
17.0 / 15.8 / 21.5 ms and zero errors. The repeat on the final release build
delivered 1,285 op/s with p99 of 16.1 / 15.4 / 21.3 ms and two
`DeadlineExceeded` errors (one Get and one Txn). Stop confirmation took
115 ms and 117 ms, respectively, from the end of the healthy window.
Both trials measured zero errors in the window after confirmation.

| Trial | Requests after stop | Tablets | Goodput, op/s | Get / Range / Txn p99, ms | First Get / Range / Txn, ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Initial | All | 12 | 729 | 234.1 / 102.1 / 192.6 | 1,132 / 892 / 1,271 |
| Initial | Owner moved | 3 | 179 | 10.7 / 11.9 / 11.3 | 1,167 / 1,376 / 1,687 |
| Initial | Only a replica lost | 6 | 366 | 252.8 / 241.6 / 236.1 | 1,132 / 1,169 / 1,271 |
| Initial | Replica set intact | 3 | 183 | 10.8 / 11.0 / 14.2 | 1,145 / 892 / 1,271 |
| Final build | All | 12 | 1,085 | 12.7 / 12.4 / 15.0 | 896 / 898 / 906 |
| Final build | Owner moved | 3 | 271 | 12.8 / 13.2 / 16.7 | 960 / 1,362 / 1,148 |
| Final build | Only a replica lost | 6 | 547 | 12.5 / 11.5 / 14.2 | 896 / 898 / 906 |
| Final build | Replica set intact | 3 | 268 | 12.2 / 13.7 / 15.7 | 899 / 1,144 / 910 |

First-success times start at confirmation and include the time until a
closed-loop client issues a request for the given group. In-flight requests
contribute to this wait even for tablets whose replica sets stayed intact.
The driver checks returned keys and response sizes and issues each measured
call once. Requests issued between the window boundary and confirmation
fall outside both windows. Post-stop goodput and tail latency differed
substantially across the two trials on the shared host.

Both trials recorded two owner recoveries on member 1 and one on member 2.
The guest counters below span both windows on the survivors in member order.

| Trial | Process CPU, % of one vCPU | RX / TX, MiB/s per node | Disk used, MiB | Journal accepts |
| --- | ---: | --- | --- | --- |
| Initial | 36 / 36 / 35 | 2.29/3.19, 2.83/2.83, 2.73/2.53 | 73 / 61 / 68 | 2,999 / 3,078 / 3,043 |
| Final build | 43 / 44 / 40 | 2.78/3.41, 3.33/3.01, 2.88/2.68 | 87 / 75 / 70 | 3,708 / 3,780 / 3,577 |

Both trials used one vCPU per VM, pinned to CPUs 0, 2, 4 and 6, with the
client pinned to CPU 8. Raw results are in `/tmp/opencode/fusedb-scale-owner-4/`
and `/tmp/opencode/fusedb-scale-owner-4-final/`.

### Loss of an etcd leader

The `--layout etcd --clients 8 --leader-loss` runs used the same VM and
client pinning as the uniform-load repeat. Clients used the spread routing
before the stop. After confirmation, clients assigned to the stopped
endpoint moved to the next endpoint. The survivors elected a leader while
serving linearizable requests. Confirmation took 154 ms on three nodes and
163 ms on four. Each row is one trial with zero measured RPC errors in both
windows. First-success times start at stop confirmation and include client
scheduling and in-flight work.

| Nodes | Stopped → elected | Goodput before → after, op/s | Get / Range / Txn p99 before, ms | Get / Range / Txn p99 after, ms | First Get / Range / Txn, ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 3 | 3 → 2 | 856 → 652 | 21.4 / 20.6 / 18.3 | 40.6 / 40.2 / 28.9 | 1,318 / 1,327 / 1,320 |
| 4 | 1 → 4 | 722 → 507 | 24.7 / 24.5 / 20.3 | 53.6 / 53.3 / 34.0 | 1,240 / 1,255 / 1,298 |

The guest counters below cover both windows on the survivors. Each RX/TX
pair is in MiB/s and all columns list surviving members in ascending order.

| Nodes before stop | Surviving members | Process CPU, % | RX / TX, MiB/s per node | Disk used, MiB |
| ---: | --- | ---: | --- | ---: |
| 3 | 1 / 2 | 43 / 53 | 1.26/1.09, 1.09/1.23 | 270 / 270 |
| 4 | 2 / 3 / 4 | 39 / 40 / 49 | 0.92/0.69, 0.90/0.63, 0.89/1.04 | 265 / 265 / 266 |

Raw results are in `/tmp/opencode/fusedb-scale-etcd-loss-{3,4}/`.

## Local KV capacity check with legacy inline snapshots

Run the legacy server binary with the current verification driver to reproduce
these measurements.

```sh
cargo build --locked --release --example kv_capacity
python3 -B scripts/kv_capacity.py ./kv-capacity-local --legacy --server /path/to/legacy/fusedb
python3 -B scripts/kv_capacity.py ./kv-capacity-more-tablets --legacy --server /path/to/legacy/fusedb --tablets 5 6
```

Run on one Linux aarch64 host with F2FS, using three FuseDB processes per
configuration. The client wrote distinct 64 KiB values in transactions of 16
keys. The one- and two-tablet runs used the same 2,560 keys and payloads.
The one-tablet run paused at 112 MiB to observe maintenance. The sharded runs
used static key ranges with 80 MiB of live values per tablet and kept all
owners in one process. The explicit snapshot interval was 16 journal entries.
The probe checked both the published snapshot pointer and that the journal
record immediately before it was no longer addressable in BlobStorage.

| Configuration | Live values | Tablet journal head / snapshot | Journal entry before snapshot retired |
| --- | ---: | --- | --- |
| One tablet | 112 MiB | 119 / 119 | Yes |
| One tablet | 160 MiB | 167 / 119 | Yes, at the previous snapshot |
| Two tablets | 160 MiB total | 85 / 85 on each tablet | Yes, on both tablets |
| Five tablets | 400 MiB total | 85 / 85 on each tablet | Yes, on all five tablets |
| Six tablets | 480 MiB total | 85 / 85 on each tablet | Yes, on all six tablets |

The one-tablet run acknowledged 48 more journal entries after the last
snapshot. After 30 seconds of observation, maintenance had not advanced
the snapshot. A KV snapshot stores live values and additional state and
must fit in one VDisk record of just under 128 MiB. In the sharded runs,
each 80 MiB tablet independently checkpointed and retired the preceding
journal entries.

After `SIGKILL` and restart of the KV owner on the same member, the driver
verified all payloads and per-key revisions through a paged range scan. It
also replayed the first transaction on each tablet with its original request
ID and payload. The first successful `Get` times are single observations
that include client retries and any Raft startup effects.

| Tablets | Keys verified | Time to first successful `Get` |
| ---: | ---: | ---: |
| 1 | 2,560 | 6.57 s |
| 2 | 2,560 | 2.46 s |
| 5 | 6,400 | 6.02 s |
| 6 | 7,680 | 3.75 s |

For a baseline, three local etcd 3.6.7 members with the default 2 GiB backend
quota accepted the same keys and values in 16-key transactions. After
logical compaction through revision 161, a read at revision 2 returned the
compacted-revision error. The backend reported 193,875,968 bytes allocated
and 173,355,008 bytes in use. After restarting one member, its first
successful read took 3.03 s and a full scan verified all 2,560 values and
revisions. A preliminary run timed out waiting for physical compaction with
a 10 s client deadline. The completed run used logical compaction. The etcd
driver used the HTTP/JSON gateway, and both engines' restart times are
single observations. The etcd baseline used 160 MiB of live values.

## Yandex Cloud results with legacy inline snapshots

The driver ran on member 1 of the same [three-zone group used for the
BlobStorage benchmark](blobstorage-grpc-bench.md#yandex-cloud-configuration).
Each fresh group used the default replica batching and 16 concurrent KV
clients. The controller allowed 15 seconds of load after collecting the initial
metrics. The measured phases also include the time taken by the controller's
RPCs before it told the driver to stop. The journal retirement probe ran
before verification traffic.

| Pair order | KV maintenance | Successful ops/s | Get p99 (ms) | Range p99 (ms) | Txn p99 (ms) | Overloaded |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Off → on | Off | 81.1 | 310.25 | 315.17 | 334.19 | 58/1,757 |
| Off → on | On | 73.6 | 406.98 | 396.51 | 377.12 | 40/1,673 |
| On → off | On | 77.4 | 368.09 | 435.38 | 411.30 | 73/1,686 |
| On → off | Off | 88.4 | 291.94 | 337.09 | 317.93 | 79/2,099 |

The first journal record was retired during both enabled runs and retained
during both disabled runs. Enabling maintenance reduced throughput by 9–12%
and raised p99 for each operation in these pairs.

In the separate fault drill, Raft leadership moved from member 1 to member 3
while the KV owner stayed on member 2. KV ownership then moved from member 2
to member 1. The driver verified 1,428 acknowledged transactions and retried
333 with their original request IDs and payloads, including 251 with ambiguous
outcomes. Times below are from the driver's phase change to the first
successful call. The owner-loss phase includes restarting the replacement.

| Fault phase | First successful Get | First successful Range | First successful Txn |
| --- | ---: | ---: | ---: |
| Raft leader loss | 1.22 s | 1.23 s | 1.37 s |
| KV owner loss and endpoint switch | 3.23 s | 3.30 s | 3.24 s |

## Run on three isolated hosts

### Native gRPC throughput

Use three separate 3 GiB data volumes and the same filesystem, CPU budget
and network for all engines. Place the driver on a fourth host or reserve
and record its CPU allocation on one of the three hosts. Use a fresh data
root for each engine and repeat, with the original roots reserved for the
restart verification runs. Configure the FuseDB members as described in
[networking.md](networking.md#configure-the-cluster). For `6x3`, run these
commands on members 1, 2 and 3 respectively, with `root` set to each host's
local cluster root. Set the checkpoint interval and cache explicitly to match
the baseline microVM throughput run.

```sh
fusedb serve "$root" 1 --kv 10.42.0.11:50051 100 --kv-split ab/02/ 101 \
  --rpc-workers 16 --kv-snapshot-entries 256 --kv-cache-blocks 32
fusedb serve "$root" 2 --kv 10.42.0.12:50051 102 --kv-split ab/06/ 103 \
  --rpc-workers 16 --kv-snapshot-entries 256 --kv-cache-blocks 32
fusedb serve "$root" 3 --kv 10.42.0.13:50051 104 --kv-split ab/10/ 105 \
  --rpc-workers 16 --kv-snapshot-entries 256 --kv-cache-blocks 32
```

For the direct journal use fresh roots and replace both baseline KV flags
with `--kv-quorum-journal`. For etcd, use the flags in `scripts/kv_compare_guest.sh` and
substitute the three host addresses and local data directory. On the driver
host, build `cargo build --locked --release --example kv_compare` and run
the following workload. For an etcd leader-only window, set `endpoints` to
the current leader's address and `engine=etcd`. For an etcd spread window,
list all three etcd endpoints in `endpoints`.

```sh
engine=fuse
endpoints=10.42.0.11:50051,10.42.0.12:50051,10.42.0.13:50051
driver=target/release/examples/kv_compare
"$driver" "$engine" "$endpoints" ready
"$driver" "$engine" "$endpoints" seed 0 256 10000 4
run_id=0
for clients in 4 8 12 16 16 12 8 4; do
  run_id=$((run_id + 1))
  "$driver" "$engine" "$endpoints" mix 256 "$clients" 5 45 "$((run_id * 10000000))" \
    > "mix-$run_id-$clients.log" 2>&1
done
```

Seed etcd once before the first window. Use a distinct request ID base
for every FuseDB mix window on the same roots. Record the leader and member
metrics before and after each window, along with the process CPU, RSS and
free space on each host. For the SST cache comparison use the same binary
and compare `--kv-cache-blocks 0` with `--kv-cache-blocks 32` on fresh groups
with the same leader placement.

### Capacity and restart

Start with fresh data roots and use a 16-entry checkpoint interval for
FuseDB. Fill in 36 MiB batches using the same endpoints as above. For each
batch call `kv_compare ENGINE ENDPOINTS fill FIRST END 10000 3`. Start at
group zero and advance `FIRST` to `END` after each successful batch. Check
free space on all three volumes before each batch and allow 384 MiB of
reserve plus twice the next batch size. Record the completed group count
after checking checkpoint publication and journal retirement for FuseDB or
physical compaction for etcd at each stage.

For a three-copy FuseDB run, require 512 MiB free on every volume before
repair and check free space as repair advances. Use `fusedb repair ROOT
LEADER TARGET` for each target member and pass the returned `next` tablet
and key to the next invocation until `next` is `None`. After restarting all
three nodes on their original roots, time `kv_compare ENGINE ENDPOINTS ready`
and run `kv_compare ENGINE ENDPOINTS verify 0 END 10000 3` with the last
completed stage's `END`. Repeat the paginated FuseDB repair scan and
require zero copies on each member. For etcd, verify against each endpoint
individually and compare each endpoint's local `etcdctl endpoint hashkv`
result at a common revision and compaction boundary.

### Failover and replay

Use the [three-host group setup](networking.md#configure-the-cluster) with one
build, three fresh roots, and separate disks. Run the driver on a trusted host
that can reach both KV endpoints over the isolated network. The commands
assume member 1 is the KV owner and member 3 will take over. Substitute the
actual member IDs and addresses. Choose a follower to host KV initially so
that the KV owner stays up through the first leader failure.

```sh
fusedb serve "$root" 1 --kv 10.42.0.11:50051 100 \
  --kv-split kvbench/m 101 --kv-snapshot-entries 16
```

On the driver host, change the `PHASE ENDPOINT` control file by atomic rename.
Use a different phase name for every transition in a run. Endpoint changes
apply to new calls while workers finish any in-flight calls.

```sh
phase() {
  printf '%s %s\n' "$1" "$2" > "$control.new"
  mv "$control.new" "$control"
}
control=./kv-run.control
old=10.42.0.11:50051
new=10.42.0.13:50051
phase baseline "$old"
target/release/examples/kv_grpc_load "$control" 1 16 180 > kv-run.log 2>&1 &
load_pid=$!
```

1. Compare maintenance off and on in separate fresh groups with
   the same workload. Set `--kv-snapshot-entries 0` or `16` respectively.
   Capture `fusedb metrics ROOT MEMBER` on each member before and after the
   timed load. On the leader, `fusedb get ROOT LEADER 100 1` reports `blob not
   found` once compaction retires the first record. Do this check before
   stopping the load. Repeat with the opposite run order.
2. For the fault run, start the cluster with maintenance enabled. Wait for
   `ready` and a healthy baseline, then stop the current Raft leader while
   leaving the KV owner running. Mark the phase with `phase leader-loss
   "$old"`. Use `fusedb status ROOT MEMBER` to record the subsequent leader
   and term. After measuring recovery, restart the stopped member with the
   same root and no change to the KV owner. Mark `phase catchup "$old"` and
   collect metrics through catch-up.
3. Select a replacement from the two other members. Prefer a follower so
   the replacement can restart without stopping the Raft leader. Stop the
   old KV owner and run `phase owner-loss "$new"`. Start the old owner as
   BlobStorage-only and restart the replacement with `--kv ADDRESS 100
   --kv-split kvbench/m 101` and the same snapshot threshold. Capture the
   remaining metrics and end the timed phase with `phase stop "$new"`.
   Run `wait "$load_pid"` and check for `verified` and exit code zero.

For a maintenance-only run, end the load with `phase stop "$old"` and wait
for verification. Metrics counters reset on process restart. Record the
member and restart boundary for each capture. Keep the driver log and member
logs together with the metrics. To explicitly test Raft snapshot catch-up
and paginated VDisk repair, also follow the [BlobStorage fault drill](networking.md#run-on-an-isolated-three-host-test-group).
