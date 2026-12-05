use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

const BUCKETS: usize = 32;

#[derive(Clone, Copy)]
pub(crate) enum Timer {
    RaftQueue,
    Prepare,
    ReplicaLock,
    ReplicaSync,
    ReplicaPut,
    PeerStore,
    Publish,
    ReplicaQueue,
    BatchRecords,
    BatchBytes,
    KvCheckpointCapture,
    KvCheckpointPack,
    KvCheckpointStage,
    KvCheckpointPublish,
    KvShardQueue,
}

impl Timer {
    const NAMES: [&str; 15] = [
        "raft_queue",
        "put_prepare",
        "vdisk_lock",
        "vdisk_sync_data",
        "vdisk_put",
        "peer_store_rpc",
        "raft_publish",
        "vdisk_queue",
        "vdisk_batch_records",
        "vdisk_batch_bytes",
        "kv_checkpoint_capture",
        "kv_checkpoint_pack",
        "kv_checkpoint_stage",
        "kv_checkpoint_publish",
        "kv_shard_queue",
    ];

    pub(crate) fn record(self, start: Instant) {
        self.record_duration(start.elapsed());
    }

    pub(crate) fn record_duration(self, duration: Duration) {
        let micros = duration.as_micros().min(u64::MAX as u128) as u64;
        self.record_value(micros);
    }

    fn record_value(self, value: u64) {
        let index = (u64::BITS - value.leading_zeros()) as usize;
        TIMERS[self as usize][index.min(BUCKETS - 1)].fetch_add(1, Relaxed);
    }

    pub(super) fn record_batch(records: usize, bytes: usize) {
        Self::BatchRecords.record_value(records as u64);
        Self::BatchBytes.record_value(bytes as u64);
    }
}

#[derive(Clone, Copy)]
pub(super) enum Failure {
    ClientBusy,
    PeerBusy,
    RaftQueueFull,
    PeerDeadline,
    PeerTransport,
    ReplicaWrite,
    ReplicaQuorum,
    PublishUnknown,
    ReplicaQueueFull,
}

impl Failure {
    const NAMES: [&str; 9] = [
        "client_busy",
        "peer_busy",
        "raft_queue_full",
        "peer_deadline",
        "peer_transport",
        "replica_write",
        "replica_quorum",
        "publish_unknown",
        "vdisk_queue_full",
    ];

    pub(super) fn increment(self) {
        FAILURES[self as usize].fetch_add(1, Relaxed);
    }
}

static TIMERS: [[AtomicU64; BUCKETS]; Timer::NAMES.len()] =
    [const { [const { AtomicU64::new(0) }; BUCKETS] }; Timer::NAMES.len()];
static FAILURES: [AtomicU64; Failure::NAMES.len()] =
    [const { AtomicU64::new(0) }; Failure::NAMES.len()];

/// Process lifetime counters. Bucket zero covers 0. Bucket i covers
/// [2^(i-1), 2^i), in microseconds except for `vdisk_batch_records` and
/// `vdisk_batch_bytes`. The final bucket is open-ended.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metrics {
    // The existing wire field also carries the named batch histograms.
    pub latency: Vec<(String, [u64; BUCKETS])>,
    pub failures: Vec<(String, u64)>,
}

impl Metrics {
    pub(super) fn snapshot() -> Self {
        Self {
            latency: Timer::NAMES
                .into_iter()
                .zip(&TIMERS)
                .map(|(name, buckets)| {
                    (
                        name.into(),
                        buckets.each_ref().map(|count| count.load(Relaxed)),
                    )
                })
                .collect(),
            failures: Failure::NAMES
                .into_iter()
                .zip(&FAILURES)
                .map(|(name, count)| (name.into(), count.load(Relaxed)))
                .collect(),
        }
    }
}
