# BlobStorage gRPC replica batching

One writer per VDisk accepts local writes and remote `Store` RPCs. It groups
up to 16 records or 4 MiB including record headers, and waits up to 250 µs
from admission of the first record for more work. The queue has 32 waiting
slots and a 128 MiB budget covering admitted records, including the active
batch. A record larger than 4 MiB gets its own batch. Load on a busy disk
can queue for longer than the batching window. Full queues return
unavailability.

The writer syncs all new records in the current segment before rotating to
the next one. If an append or sync fails, the writer withholds all new
acknowledgements from that batch and the VDisk requires reopen before it
accepts more writes. Previously durable matching IDs can succeed within the
same batch. A conflicting ID fails independently. The coordinator still
needs two durable replica receipts and an applied Raft publication before
acknowledging a new client write.

## Loopback

```sh
cargo build --locked --release --bin fusedb --example blobstorage_grpc_load
mkdir -p measurements
python3 scripts/blobstorage_grpc_local.py --output measurements
```

The default sequence is single, batch, batch, single, then a SIGKILL of the
leader under load in each mode. All runs use three fresh member-local VDisks,
16 concurrent clients, 4 KiB blobs, two seconds of warmup and eight seconds
of measured writes. Each client keeps one operation in flight. The measured
interval includes completion of the final in-flight writes. Use `--warmup`
and `--seconds` for longer phases. The runner saves the load report and
server logs in a separate scratch directory for each run. Automatic GC is
disabled in both modes. `--no-replica-batch` uses the same queue, limits,
network transport and Raft path with one record per disk write.

The report includes end-to-end p50 and p99, per-node timing deltas for
VDisk queue, lock, batch, and `sync_data()`, network replication, and Raft
prepare and publication. `vdisk_batch_records` and `vdisk_batch_bytes` are
logarithmic histograms of group sizes. In a healthy run, `syncs_per_put` is
the total number of VDisk `sync_data()` attempts across the three members
divided by the number of successful measured `Put` operations. It excludes
Raft persistence, segment creation and directory syncs. In a fault run only
surviving members supply a full interval of metrics.

The fault run retries with each original tablet, key, epoch and payload.
While the old leader is down, it reads every acknowledged value, including
warmup, then repeats each `Put` and checks that the physical ID is unchanged.

### Paired measurement without a concurrent build

The three members and the loader shared one Linux aarch64 host and one F2FS
volume. Each run used four seconds of warmup and twelve seconds of measured
load. The first pair elected the same member in both runs. The reverse pair
elected different members.

| Order | Mode | Leader | Put/s | p99 (ms) | VDisk syncs per Put |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Single | 3 | 229.1 | 113.0 | 2.001 |
| 2 | Batch | 3 | 234.3 | 116.0 | 1.755 |
| 3 | Batch | 3 | 220.5 | 117.2 | 1.753 |
| 4 | Single | 2 | 228.8 | 125.7 | 2.000 |

Batching reduced VDisk syncs per Put by about 12% in both pairs. Throughput
changed by +2.3% and −3.6%, and end-to-end p99 moved in opposite directions.
The VDisk queue p99 bucket upper bound dropped from 8.191 ms to 4.095 ms on
both active replicas. The `sync_data()` p99 upper bound was 4.095–8.191 ms
in single mode and 8.191 ms in batch mode. Across the four runs the leader
had a `peer_store_rpc` p99 upper bound of 32.767 ms and a `raft_publish`
p99 upper bound of 131.071 ms. Publication had the highest measured stage
p99 in these runs.

### First measurement series with a concurrent build

The first four runs overlapped the release-test build. The three processes
and the loader shared a Linux aarch64 host and one F2FS volume.

| Order | Mode | Leader | Put/s | p99 (ms) | VDisk syncs per Put |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Single | 1 | 177.4 | 165.3 | 2.000 |
| 2 | Batch | 1 | 183.7 | 144.2 | 1.740 |
| 3 | Batch | 1 | 183.5 | 129.2 | 1.748 |
| 4 | Single | 3 | 176.8 | 133.5 | 2.000 |

The leader's `raft_publish` p99 was in the 65.536–131.071 ms bucket in all
four runs. The two active VDisks averaged about 1.15 records per batch.

### Leader loss under writes

| Mode | Leader change | Acknowledged blobs read and replayed | Writes with an ambiguous attempt |
| --- | --- | ---: | ---: |
| Single | 3 → 2 | 1,679 | 16 |
| Batch | 3 → 1 | 2,252 | 16 |

Each read matched the original 4 KiB payload, and each replay returned the
original physical ID. The two runs had 305 and 480 ambiguous attempts
respectively, including repeated connection failures while the leader was
unavailable. These runs exercise process loss on a shared host. The VDisk
simulator separately injects sync failure after segment rotation and checks
which records are recoverable after simulated power loss.
The local runs used three processes on one Linux aarch64 host with one F2FS
volume.

## Three isolated hosts

1. Configure three members on the isolated network. Copy the same
   `members.conf` to the loader's directory, which can be on one of the
   hosts or a separate load machine on the same network. Build from the
   same revision on all hosts. [Host setup](networking.md#configure-the-cluster)
2. Start each member with `fusedb serve ROOT MEMBER --rpc-workers 16 --no-auto-gc`.
   Add `--no-replica-batch` to all three for the single-write runs. Use the
   same loader and endpoints in both modes and fresh data directories for
   each run. Record the leader and match leader placement across pairs.
3. Run `target/release/examples/blobstorage_grpc_load LOADER_ROOT 16 15 60`
   in each mode, then reverse the order for the second pair. Keep the raw
   reports for node-level metrics and retries.
4. For each fault run, append an absent marker path in the loader's scratch
   directory to that command. The driver writes the current leader's member
   ID to the marker once writes are flowing. Watch for the marker and send
   SIGKILL to that member's FuseDB PID only. Keep it stopped until the driver
   reports a higher term and completes verification. Then restart the
   member for the separate catch-up and repair drill. [Catch-up and repair](networking.md#run-on-an-isolated-three-host-test-group)

### Yandex Cloud configuration

The cloud group used three regular Ubuntu 24.04 x86-64 VMs on Intel Ice Lake
(`standard-v3`). Each had two 100% vCPUs, 2 GiB RAM, and a 10 GiB `network-ssd`
boot disk on which it stored VDisk and Raft data. The account's zonal CPU
quota allowed one VM per zone, so members 1, 2, and 3 ran in `ru-central1-a`,
`ru-central1-e`, and `ru-central1-d`, respectively, in a spread placement
group. All measured traffic used private addresses. The loader ran on
member 1 with the same release build (`476136e`) used by all servers.

With 16 clients and 4 KiB blobs, each run used 15 seconds of warmup and 60
seconds of measured writes. A preliminary single-mode run changed leader and
was rejected by the driver. The completed runs retained their respective
leaders. An on-VM build overlapped the first measured run. The reverse pair
ran after that build and had the same leader in both modes.

| Order | Mode | Leader | Put/s | p99 (ms) | VDisk syncs per Put |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Single | 2 | 63.4 | 341.6 | 2.003 |
| 2 | Batch | 1 | 69.5 | 383.9 | 1.414 |
| 3 | Batch | 1 | 69.3 | 384.8 | 1.376 |
| 4 | Single | 1 | 63.7 | 293.2 | 2.008 |

In the same-leader pair, batching reduced VDisk syncs per write by 31%,
raised throughput by 8.8%, and raised client p99 by 31%. The following values
are per-stage p99 histogram upper bounds in milliseconds for that pair.

| Stage | Member | Single | Batch |
| --- | --- | ---: | ---: |
| VDisk queue | 1, leader | 131.071 | 16.383 |
| VDisk queue | 2, replica | 8.191 | 16.383 |
| VDisk `sync_data()` | 1, leader | 32.767 | 32.767 |
| VDisk `sync_data()` | 2, replica | 16.383 | 32.767 |
| Peer `Store` RPC | 1, leader | 65.535 | 65.535 |
| Raft publication | 1, leader | 262.143 | 262.143 |

In separate runs with four seconds of warmup and twelve seconds of measured
writes, the operator sent `SIGKILL` to the leader. The driver verified the
payload and physical ID of every acknowledged blob while that leader was
still down.

| Mode | Leader change | Acknowledged blobs read and replayed | Writes with an ambiguous attempt |
| --- | --- | ---: | ---: |
| Single | 1 → 2 | 1,020 | 16 |
| Batch | 1 → 3 | 1,171 | 16 |

In a separate snapshot and repair drill, the first two members checkpointed
with 80 published blobs while member 3 was offline. Member 3 reached the
checkpoint after joining with a fresh disk. Paginated repair copied all 80
blobs in 20 pages. With the original leader then stopped, all 80 payloads
matched through the new leader.
