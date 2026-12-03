use std::sync::Mutex;
use std::sync::mpsc::{Receiver, Sender, SyncSender};
use std::time::{Duration, Instant};

use crate::VDisk;
use crate::blobstorage::Metadata;

const PAGE: usize = 8;
const PAGE_INTERVAL: Duration = Duration::from_millis(50);
const BUSY_INTERVAL: Duration = Duration::from_millis(250);
const ERROR_INTERVAL: Duration = Duration::from_secs(1);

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
    observed_count: usize,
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
        metadata.retired.extend(10..=19);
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
