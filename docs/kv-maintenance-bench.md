# Local KV maintenance benchmark

The benchmark runs the same write workload against a fresh three-process
BlobStorage cluster and one KV owner with maintenance enabled and disabled.
One client overwrites 128 keys in round-robin order with 16 KiB values and
unique request IDs. Each cluster runs 64 warm-up writes before measurement.
With maintenance enabled the benchmark uses the default 256-entry KV snapshot
threshold and runs automatic GC on all three VDisks. It checks that the first
journal entry was compacted by the end of the run. With maintenance disabled it
disables both KV maintenance and VDisk GC. Raft metadata checkpoints use the
same settings in both modes. The reported latency measures the KV RPC from the
client's perspective.

```sh
cargo build --release --locked --bin fusedb --example kv_maintenance_bench
target/release/examples/kv_maintenance_bench 1200
target/release/examples/kv_maintenance_bench 1200 on-first
```

The second invocation reverses the run order.

## Results

Release build on one Linux aarch64 host with F2FS and `rustc 1.99.1`.
Each row represents 1,200 measured writes after warm-up. Latencies are in ms.

| Pair order | Maintenance | Writes/s | p50 | p95 | p99 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Off → on | Off | 21.2 | 46.48 | 60.24 | 73.26 | 115.40 |
| Off → on | On | 21.5 | 45.60 | 60.68 | 72.87 | 199.36 |
| On → off | On | 21.5 | 45.22 | 60.14 | 74.76 | 210.96 |
| On → off | Off | 20.3 | 45.53 | 77.05 | 115.89 | 193.59 |

Both enabled runs published a snapshot at key 1028 and passed the check
that the first journal entry had been compacted. Measured p99 with
maintenance was 72.87–74.76 ms. The disabled runs varied from 73.26 to
115.89 ms, so these two pairs do not establish a repeatable p99 improvement.
The maximum was higher with maintenance in both pairs. KV snapshots run
synchronously between requests, so a request arriving during a snapshot can
wait for it. The benchmark measures the combined effect of KV maintenance
and VDisk GC with one client on one host. It does not isolate the cost of
each mechanism or quantify concurrent or multi-host latency.

## Recovery check

The failure-injection test covers owner replacement, Raft leader turnover,
and physical GC after a member restarts.

```sh
cargo test --locked --test blobstorage_local automatic_maintenance_recovers_after_owner_and_leader_loss
```
