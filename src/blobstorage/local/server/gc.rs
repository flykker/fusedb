use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, SyncSender};
use std::time::{Duration, Instant};

use crate::VDisk;
use crate::blobstorage::local::{Client, Request, Response};
use crate::blobstorage::{Member, Metadata, SEQUENCE_BITS, SEQUENCE_MAX};

const PAGE: usize = 8;
const PAGE_INTERVAL: Duration = Duration::from_millis(50);
const BUSY_INTERVAL: Duration = Duration::from_millis(250);
const ERROR_INTERVAL: Duration = Duration::from_secs(1);
const ORPHAN_GRACE: Duration = Duration::from_secs(60);

pub(super) fn punch_journal(journal: &crate::blobstorage::journal::Replica, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        let interval = match journal.punch_retired() {
            Ok(true) => PAGE_INTERVAL,
            Ok(false) => BUSY_INTERVAL,
            Err(error) => {
                eprintln!("tablet journal collection: {error}");
                ERROR_INTERVAL
            }
        };
        std::thread::park_timeout(interval);
    }
}

pub(super) fn sweep_orphans(disk: &Mutex<VDisk>, rpc: Client, local: Member, stop: &AtomicBool) {
    let mut leader = local;
    while !stop.load(Ordering::Relaxed) {
        // Each allocator has its own monotonic sequence. A cluster-wide max
        // would let newer IDs from a lower-numbered member bypass the grace.
        let bounds = {
            let disk = disk.lock().unwrap();
            Member::ALL.map(|member| {
                let prefix = member.raft_id() << SEQUENCE_BITS;
                (
                    prefix + 1,
                    disk.last_id(prefix + 1..=(prefix | SEQUENCE_MAX)),
                )
            })
        };
        pause(stop, ORPHAN_GRACE);
        for (start, end) in bounds {
            if let Ok(Some(end)) = end {
                sweep_range(disk, &rpc, &mut leader, stop, start, end);
            }
        }
    }
}

fn sweep_range(
    disk: &Mutex<VDisk>,
    rpc: &Client,
    leader: &mut Member,
    stop: &AtomicBool,
    mut start: u64,
    end: u64,
) {
    while start <= end && !stop.load(Ordering::Relaxed) {
        let page = disk
            .lock()
            .unwrap()
            .inventory_page(start..=end, super::client::GC_PAGE);
        let Ok((ids, Some(last))) = page else { break };
        if !ids.is_empty() {
            let request = Request::RetireUnpublished { ids };
            let preferred = *leader;
            let targets = std::iter::once(preferred).chain(
                Member::ALL
                    .into_iter()
                    .filter(|&member| member != preferred),
            );
            let mut retired = false;
            for member in targets {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                if matches!(
                    rpc.request(member, &request),
                    Ok(Response::UnpublishedRetired)
                ) {
                    *leader = member;
                    retired = true;
                    break;
                }
            }
            if !retired {
                pause(stop, ERROR_INTERVAL);
                continue;
            }
        }
        let Some(next) = last.checked_add(1) else {
            break;
        };
        start = next;
        pause(stop, PAGE_INTERVAL);
    }
}

fn pause(stop: &AtomicBool, duration: Duration) {
    let end = Instant::now() + duration;
    while !stop.load(Ordering::Relaxed) {
        let remaining = end.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        std::thread::sleep(remaining.min(PAGE_INTERVAL));
    }
}

pub(super) enum ResultOfPage {
    Collected,
    Busy,
    Failed,
}

pub(super) struct Scheduler {
    jobs: SyncSender<Vec<u64>>,
    completed: Receiver<ResultOfPage>,
    // The set only grows. At the end of a pass, a changed count means some
    // insertions could have landed behind the physical ID cursor.
    observed_count: u64,
    after: Option<u64>,
    in_flight: Option<u64>,
    finished: bool,
    next_page: Instant,
}

impl Scheduler {
    pub(super) fn new(jobs: SyncSender<Vec<u64>>, completed: Receiver<ResultOfPage>) -> Self {
        Self {
            jobs,
            completed,
            observed_count: 0,
            after: None,
            in_flight: None,
            finished: true,
            next_page: Instant::now(),
        }
    }

    pub(super) fn poll(&mut self, metadata: &Metadata, now: Instant) {
        if let Some(last) = self.in_flight {
            let Ok(result) = self.completed.try_recv() else {
                return;
            };
            self.in_flight = None;
            self.next_page = now
                + match result {
                    ResultOfPage::Collected => {
                        self.after = Some(last);
                        PAGE_INTERVAL
                    }
                    ResultOfPage::Busy => BUSY_INTERVAL,
                    ResultOfPage::Failed => ERROR_INTERVAL,
                };
        }
        if now < self.next_page {
            return;
        }
        if self.finished {
            let count = metadata.retired_count();
            if count == self.observed_count {
                return;
            }
            self.observed_count = count;
            self.after = None;
            self.finished = false;
        }
        let page: Vec<_> = metadata.retired_after(self.after).take(PAGE).collect();
        if let Some(&last) = page.last() {
            if self.jobs.try_send(page).is_ok() {
                self.in_flight = Some(last);
            }
        } else {
            self.finished = true;
        }
    }
}

pub(super) fn worker(disk: &Mutex<VDisk>, jobs: Receiver<Vec<u64>>, results: Sender<ResultOfPage>) {
    while let Ok(page) = jobs.recv() {
        let result = match disk.try_lock() {
            Ok(mut disk) => match disk.collect(&page) {
                Ok(()) => ResultOfPage::Collected,
                Err(_) => ResultOfPage::Failed,
            },
            Err(_) => ResultOfPage::Busy,
        };
        if results.send(result).is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn retries_failed_page_and_rescans_ids_inserted_behind_cursor() {
        let (jobs, pages) = mpsc::sync_channel(1);
        let (results, completed) = mpsc::channel();
        let mut scheduler = Scheduler::new(jobs, completed);
        let mut metadata = Metadata::default();
        metadata.retired = (10..=19).collect();
        let mut now = Instant::now();

        scheduler.poll(&metadata, now);
        let first = pages.try_recv().unwrap();
        assert_eq!(first, (10..18).collect::<Vec<_>>());
        results.send(ResultOfPage::Failed).unwrap();
        scheduler.poll(&metadata, now);
        assert!(pages.try_recv().is_err());
        now += ERROR_INTERVAL;
        scheduler.poll(&metadata, now);
        assert_eq!(pages.try_recv().unwrap(), first);
        metadata.retired.insert(4);
        results.send(ResultOfPage::Collected).unwrap();
        scheduler.poll(&metadata, now);
        now += PAGE_INTERVAL;
        scheduler.poll(&metadata, now);
        assert_eq!(pages.try_recv().unwrap(), [18, 19]);

        results.send(ResultOfPage::Collected).unwrap();
        scheduler.poll(&metadata, now);
        now += PAGE_INTERVAL;
        scheduler.poll(&metadata, now); // End of the current pass.
        scheduler.poll(&metadata, now);
        assert_eq!(pages.try_recv().unwrap().first(), Some(&4));
    }
}
