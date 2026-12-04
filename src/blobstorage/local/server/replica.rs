use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::super::metrics::{Failure, Timer};
use crate::blobstorage::{Blob, Content};
use crate::{DEFAULT_SEGMENT_BYTES, HEADER_SIZE, VDisk};

const QUEUE: usize = 32;
const MAX_RECORDS: usize = 16;
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_WAIT: Duration = Duration::from_micros(250);
const SHUTDOWN_POLL: Duration = Duration::from_millis(50);

struct Write {
    blob: Blob,
    bytes: Arc<Vec<u8>>,
    enqueued: Instant,
    done: SyncSender<bool>,
    _budget: OwnedSemaphorePermit,
}

impl Write {
    fn size(&self) -> usize {
        self.bytes.len() + HEADER_SIZE
    }
}

#[derive(Clone)]
pub(super) struct Writer {
    send: SyncSender<Write>,
    budget: Arc<Semaphore>,
}

impl Writer {
    pub(super) fn store(&self, blob: Blob, bytes: Arc<Vec<u8>>) -> bool {
        let size = bytes.len() + HEADER_SIZE;
        if size as u64 > DEFAULT_SEGMENT_BYTES || Content::of(&bytes) != blob.content {
            Failure::ReplicaWrite.increment();
            return false;
        }
        let Ok(budget) = self.budget.clone().try_acquire_many_owned(size as u32) else {
            Failure::ReplicaQueueFull.increment();
            return false;
        };
        let (done, result) = mpsc::sync_channel(1);
        if self
            .send
            .try_send(Write {
                blob,
                bytes,
                enqueued: Instant::now(),
                done,
                _budget: budget,
            })
            .is_err()
        {
            Failure::ReplicaQueueFull.increment();
            return false;
        }
        result.recv().unwrap_or(false)
    }
}

pub(super) fn open() -> (Writer, impl FnOnce(&Mutex<VDisk>, bool, &AtomicBool)) {
    let (send, receive) = mpsc::sync_channel(QUEUE);
    let writer = Writer {
        send,
        budget: Arc::new(Semaphore::new(DEFAULT_SEGMENT_BYTES as usize)),
    };
    (writer, move |disk, batch, stop| {
        run(disk, batch, stop, receive)
    })
}

fn run(disk: &Mutex<VDisk>, batch: bool, stop: &AtomicBool, receive: Receiver<Write>) {
    let mut carry = None;
    let mut writes = Vec::with_capacity(MAX_RECORDS);
    while !stop.load(Ordering::Relaxed) {
        let first = match carry
            .take()
            .map_or_else(|| receive.recv_timeout(SHUTDOWN_POLL), Ok)
        {
            Ok(job) => job,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        };
        let deadline = first.enqueued + MAX_WAIT;
        let mut size = first.size();
        writes.push(first);
        while batch && writes.len() < MAX_RECORDS && size < MAX_BYTES {
            // Drain already queued work even if the oldest job has waited out
            // its batching window. The deadline only bounds idle waiting.
            let Ok(next) = receive.try_recv().or_else(|_| {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if !remaining.is_zero() {
                    receive.recv_timeout(remaining).map_err(|_| ())
                } else {
                    Err(())
                }
            }) else {
                break;
            };
            if next.size() > MAX_BYTES - size {
                carry = Some(next);
                break;
            }
            size += next.size();
            writes.push(next);
        }
        let records: Vec<_> = writes
            .iter()
            .map(|job| {
                Timer::ReplicaQueue.record(job.enqueued);
                (job.blob.physical_id, job.bytes.as_slice())
            })
            .collect();
        Timer::record_batch(records.len(), size);
        let started = Instant::now();
        let results = {
            let mut disk = disk.lock().unwrap();
            Timer::ReplicaLock.record(started);
            let started = Instant::now();
            let results = disk.put_replicas(&records, |at| Timer::ReplicaSync.record(at));
            Timer::ReplicaPut.record(started);
            results
        };
        for (job, stored) in writes.drain(..).zip(results) {
            if !stored {
                Failure::ReplicaWrite.increment();
            }
            let _ = job.done.send(stored);
        }
    }
}
