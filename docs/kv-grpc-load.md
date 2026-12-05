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
