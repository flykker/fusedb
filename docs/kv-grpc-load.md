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

## Local results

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

## Yandex Cloud results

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
