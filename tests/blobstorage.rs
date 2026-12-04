use fusedb::blobstorage::{
    Blob, BlobKey, Command, Content, Member, Metadata, OutOfOrder, Receipt, Rejection, Reply,
    StageReceipt, StagedPut,
};

const KEY: BlobKey = BlobKey { tablet: 42, key: 1 };
const DATA: Content = Content {
    len: 3,
    sha256: [1; 32],
};
const OTHER: Content = Content {
    len: 3,
    sha256: [2; 32],
};

fn fence(expected_epoch: u64, request_id: u64) -> Command {
    Command::Fence {
        tablet: KEY.tablet,
        expected_epoch,
        request_id,
    }
}

fn reserve(epoch: u64, content: Content) -> Command {
    Command::Reserve {
        key: KEY,
        epoch,
        content,
    }
}

fn publish(epoch: u64, physical_id: u64, receipts: [Receipt; 2]) -> Command {
    Command::Publish {
        key: KEY,
        epoch,
        physical_id,
        receipts,
    }
}

fn receipt(member: Member, physical_id: u64) -> Receipt {
    Receipt {
        member,
        physical_id,
    }
}

fn quorum(physical_id: u64) -> [Receipt; 2] {
    [
        receipt(Member::One, physical_id),
        receipt(Member::Two, physical_id),
    ]
}

#[test]
fn publication_requires_two_distinct_receipts_for_the_reserved_blob() {
    let mut state = Metadata::default();
    assert_eq!(
        state.apply(1, reserve(0, DATA)),
        Ok(Reply::Rejected(Rejection::StaleEpoch { current: 0 }))
    );
    assert_eq!(state.apply(2, fence(0, 1)), Ok(Reply::Fenced(1)));
    let blob = Blob {
        physical_id: 3,
        content: DATA,
    };
    assert_eq!(state.apply(3, reserve(1, DATA)), Ok(Reply::Reserved(blob)));
    assert_eq!(
        state.apply(4, reserve(1, OTHER)),
        Ok(Reply::Rejected(Rejection::Conflict))
    );
    assert_eq!(state.apply(5, reserve(1, DATA)), Ok(Reply::Reserved(blob)));
    assert_eq!(
        state.apply(6, publish(1, 3, [receipt(Member::One, 3); 2])),
        Ok(Reply::Rejected(Rejection::InvalidReceipts))
    );
    assert_eq!(
        state.apply(
            7,
            publish(1, 3, [receipt(Member::One, 3), receipt(Member::Three, 7)])
        ),
        Ok(Reply::Rejected(Rejection::InvalidReceipts))
    );
    assert_eq!(state.get(KEY), None);
    assert_eq!(state.publications().count(), 0);

    assert_eq!(
        state.apply(8, publish(1, 3, quorum(3))),
        Ok(Reply::Stored(blob))
    );
    assert_eq!(state.get(KEY), Some(blob));
    assert_eq!(state.publications().collect::<Vec<_>>(), [(KEY, blob)]);
}

#[test]
fn fence_blocks_old_publication_in_either_log_order() {
    for publish_first in [false, true] {
        let mut state = Metadata::default();
        let blob = Blob {
            physical_id: 2,
            content: DATA,
        };
        assert_eq!(state.apply(1, fence(0, 1)), Ok(Reply::Fenced(1)));
        assert_eq!(state.apply(2, reserve(1, DATA)), Ok(Reply::Reserved(blob)));
        if publish_first {
            assert_eq!(
                state.apply(3, publish(1, 2, quorum(2))),
                Ok(Reply::Stored(blob))
            );
            assert_eq!(state.apply(4, fence(1, 2)), Ok(Reply::Fenced(2)));
            assert_eq!(state.get(KEY), Some(blob));
        } else {
            assert_eq!(state.apply(3, fence(1, 2)), Ok(Reply::Fenced(2)));
            assert_eq!(
                state.apply(4, publish(1, 2, quorum(2))),
                Ok(Reply::Rejected(Rejection::StaleEpoch { current: 2 }))
            );
            assert_eq!(state.get(KEY), None);
            let replacement = Blob {
                physical_id: 5,
                content: OTHER,
            };
            assert_eq!(
                state.apply(5, reserve(2, OTHER)),
                Ok(Reply::Reserved(replacement))
            );
            assert_eq!(
                state.apply(6, publish(2, 2, quorum(2))),
                Ok(Reply::Rejected(Rejection::UnknownReservation))
            );
            assert_eq!(
                state.apply(7, publish(2, 5, quorum(5))),
                Ok(Reply::Stored(replacement))
            );
        }
    }
}

#[test]
fn replay_preserves_ids_and_retries_after_lost_replies() {
    let log = [
        (1, fence(0, 1)),
        (3, reserve(1, DATA)),
        (4, publish(1, 3, quorum(3))),
        (5, fence(1, 2)),
    ];
    let mut restarted = Metadata::default();
    for (index, command) in log {
        restarted.apply(index, command).unwrap();
    }
    let blob = Blob {
        physical_id: 3,
        content: DATA,
    };
    assert_eq!(
        restarted.apply(5, fence(0, 1)),
        Err(OutOfOrder {
            last_applied: 5,
            received: 5
        })
    );
    assert_eq!(restarted.apply(6, fence(0, 1)), Ok(Reply::Fenced(1)));
    assert_eq!(
        restarted.apply(7, fence(2, 1)),
        Ok(Reply::Rejected(Rejection::Conflict))
    );
    assert_eq!(
        restarted.apply(8, reserve(1, DATA)),
        Ok(Reply::Stored(blob))
    );
    assert_eq!(
        restarted.apply(9, reserve(2, OTHER)),
        Ok(Reply::Rejected(Rejection::Conflict))
    );
    assert_eq!(restarted.publications().collect::<Vec<_>>(), [(KEY, blob)]);
}

#[test]
fn publication_requires_matching_receipts_and_preserves_first_committed_content() {
    let mut state = Metadata::default();
    assert_eq!(state.apply(1, fence(0, 1)), Ok(Reply::Fenced(1)));
    let write = StagedPut {
        key: KEY,
        epoch: 1,
        blob: Blob {
            physical_id: (1 << 62) | 1,
            content: DATA,
        },
    };
    let command = |write| Command::PublishStaged {
        write,
        receipts: [
            StageReceipt {
                member: Member::One,
                write,
            },
            StageReceipt {
                member: Member::Two,
                write,
            },
        ],
    };
    let Command::PublishStaged { mut receipts, .. } = command(write) else {
        unreachable!();
    };
    receipts[1].write.blob.content = OTHER;
    assert_eq!(
        state.apply(2, Command::PublishStaged { write, receipts }),
        Ok(Reply::Rejected(Rejection::InvalidReceipts))
    );
    receipts[1] = receipts[0];
    assert_eq!(
        state.apply(3, Command::PublishStaged { write, receipts }),
        Ok(Reply::Rejected(Rejection::InvalidReceipts))
    );
    let legacy_id = Blob {
        physical_id: 42,
        ..write.blob
    };
    assert_eq!(
        state.apply(
            4,
            command(StagedPut {
                blob: legacy_id,
                ..write
            })
        ),
        Ok(Reply::Rejected(Rejection::InvalidPhysicalId))
    );
    assert_eq!(state.get(KEY), None);
    assert_eq!(
        state.apply(5, command(write)),
        Ok(Reply::Stored(write.blob))
    );

    let retry = Blob {
        physical_id: (2 << 62) | 1,
        ..write.blob
    };
    assert_eq!(
        state.apply(
            6,
            command(StagedPut {
                blob: retry,
                ..write
            })
        ),
        Ok(Reply::Stored(write.blob))
    );
    let different = Blob {
        content: OTHER,
        ..retry
    };
    assert_eq!(
        state.apply(
            7,
            command(StagedPut {
                blob: different,
                ..write
            })
        ),
        Ok(Reply::Rejected(Rejection::Conflict))
    );
    assert_eq!(state.get(KEY), Some(write.blob));
}

#[test]
fn snapshot_publication_requires_current_epoch_next_key_and_two_copies() {
    let mut state = Metadata::default();
    state.apply(1, fence(0, 1)).unwrap();
    let write = StagedPut {
        key: KEY,
        epoch: 1,
        blob: Blob {
            physical_id: (1 << 62) | 1,
            content: DATA,
        },
    };
    let snapshot = |write| Command::PublishSnapshot {
        write,
        receipts: [Member::One, Member::Two].map(|member| StageReceipt { member, write }),
    };
    let one_copy = [StageReceipt {
        member: Member::One,
        write,
    }; 2];
    assert_eq!(
        state.apply(
            2,
            Command::PublishSnapshot {
                write,
                receipts: one_copy
            }
        ),
        Ok(Reply::Rejected(Rejection::InvalidReceipts))
    );
    assert_eq!(state.get(KEY), None);

    let skipped = StagedPut {
        key: BlobKey { key: 2, ..KEY },
        ..write
    };
    assert_eq!(
        state.apply(3, snapshot(skipped)),
        Ok(Reply::Rejected(Rejection::Conflict))
    );
    state.apply(4, fence(1, 2)).unwrap();
    assert_eq!(
        state.apply(5, snapshot(write)),
        Ok(Reply::Rejected(Rejection::StaleEpoch { current: 2 }))
    );
    assert_eq!(state.publications().count(), 0);

    let current = StagedPut { epoch: 2, ..write };
    assert_eq!(
        state.apply(6, snapshot(current)),
        Ok(Reply::Stored(current.blob))
    );
    assert_eq!(
        state.apply(7, snapshot(current)),
        Ok(Reply::Stored(current.blob))
    );
    let replacement = StagedPut {
        blob: Blob {
            content: OTHER,
            ..current.blob
        },
        ..current
    };
    assert_eq!(
        state.apply(8, snapshot(replacement)),
        Ok(Reply::Rejected(Rejection::Conflict))
    );
    assert_eq!(
        state.publications().collect::<Vec<_>>(),
        [(KEY, current.blob)]
    );
}

#[test]
fn compaction_requires_confirmed_checkpoint_and_replays_the_write_barrier() {
    let write = StagedPut {
        key: KEY,
        epoch: 1,
        blob: Blob {
            physical_id: (1 << 62) | 1,
            content: DATA,
        },
    };
    let snapshot = StagedPut {
        key: BlobKey { key: 2, ..KEY },
        blob: Blob {
            physical_id: (1 << 62) | 2,
            content: OTHER,
        },
        ..write
    };
    let receipts = |write| [Member::One, Member::Two].map(|member| StageReceipt { member, write });
    let staged = Command::PublishStaged {
        write,
        receipts: receipts(write),
    };
    let compact = |epoch, snapshot_key| Command::CompactTablet {
        tablet: KEY.tablet,
        epoch,
        snapshot_key,
    };
    let commands = [
        (fence(0, 1), Reply::Fenced(1)),
        (staged.clone(), Reply::Stored(write.blob)),
        (compact(1, 1), Reply::Rejected(Rejection::InvalidSnapshot)),
        (
            Command::PublishSnapshot {
                write: snapshot,
                receipts: receipts(snapshot),
            },
            Reply::Stored(snapshot.blob),
        ),
        (fence(1, 2), Reply::Fenced(2)),
        (
            compact(1, 2),
            Reply::Rejected(Rejection::StaleEpoch { current: 2 }),
        ),
        (compact(2, 3), Reply::Rejected(Rejection::InvalidSnapshot)),
        (compact(2, 2), Reply::Compacted { before: 2 }),
        (reserve(2, DATA), Reply::Rejected(Rejection::Compacted)),
        (
            publish(2, 2, quorum(2)),
            Reply::Rejected(Rejection::Compacted),
        ),
        (staged, Reply::Rejected(Rejection::Compacted)),
        (compact(2, 2), Reply::Compacted { before: 2 }),
    ];
    for _ in 0..2 {
        let mut state = Metadata::default();
        for (index, (command, expected)) in (1..).zip(commands.iter().cloned()) {
            assert_eq!(state.apply(index, command), Ok(expected));
            if (2..8).contains(&index) {
                assert_eq!(state.get(KEY), Some(write.blob));
            }
        }
        assert_eq!(state.get(KEY), None);
        assert_eq!(
            state.publications().collect::<Vec<_>>(),
            [(snapshot.key, snapshot.blob)]
        );
    }
}

#[test]
fn sst_publish_switches_blocks_and_retires_only_the_covered_prefix() {
    for tablet in [42, (1 << 63) + 1] {
        check_sst_publish(tablet);
    }
}

fn check_sst_publish(tablet: u64) {
    use fusedb::blobstorage::SstCheckpoint;

    let mut state = Metadata::default();
    let key = |key| BlobKey { tablet, key };
    let fence = |expected_epoch| Command::Fence {
        tablet,
        expected_epoch,
        request_id: expected_epoch,
    };
    let write = |key_number, epoch, physical| {
        let write = StagedPut {
            key: key(key_number),
            epoch,
            blob: Blob {
                physical_id: (1 << 62) | physical,
                content: DATA,
            },
        };
        let receipts = [Member::One, Member::Two].map(|member| StageReceipt { member, write });
        (write, receipts)
    };
    let stage = |epoch, physical, base| {
        let (write, receipts) = write(0, epoch, physical);
        Command::StageSst {
            base,
            write,
            receipts,
        }
    };
    let journal = |key_number| {
        let (write, receipts) = write(key_number, 1, key_number);
        (
            Command::PublishStaged { write, receipts },
            Reply::Stored(write.blob),
        )
    };
    let sst = |index: u64| (1u64 << 63) | index;
    let first = SstCheckpoint {
        manifest: sst(5),
        through: 1,
    };
    let second = SstCheckpoint {
        manifest: sst(10),
        through: 2,
    };
    let publish = |epoch, base, checkpoint, blocks| Command::PublishSst {
        tablet,
        epoch,
        base,
        checkpoint,
        blocks,
    };
    let (one, one_reply) = journal(1);
    let (two, two_reply) = journal(2);
    let steps = [
        (fence(0), Reply::Fenced(1)),
        (one, one_reply),
        (two, two_reply),
        (stage(1, 4, None), Reply::SstStaged(sst(4))),
        (stage(1, 5, None), Reply::SstStaged(sst(5))),
        (
            publish(1, None, first, vec![sst(99)]),
            Reply::Rejected(Rejection::InvalidSnapshot),
        ),
        (
            publish(1, None, first, vec![sst(4)]),
            Reply::SstPublished(first),
        ),
        (stage(1, 8, Some(first.manifest)), Reply::SstStaged(sst(8))),
        (fence(1), Reply::Fenced(2)),
        (
            stage(2, 10, Some(first.manifest)),
            Reply::SstStaged(sst(10)),
        ),
        (
            publish(1, Some(first.manifest), second, vec![]),
            Reply::Rejected(Rejection::StaleEpoch { current: 2 }),
        ),
        (
            publish(2, Some(first.manifest), second, vec![]),
            Reply::SstPublished(second),
        ),
        (
            publish(2, Some(first.manifest), second, vec![]),
            Reply::SstPublished(second),
        ),
    ];
    for (index, (command, expected)) in (1..).zip(steps) {
        assert_eq!(state.apply(index, command), Ok(expected));
        if index == 6 {
            assert!(state.get(key(1)).is_some());
        }
        if index == 7 {
            assert_eq!(state.get(key(1)), None);
            assert!(state.get(key(2)).is_some());
        }
        if index == 9 {
            assert!(state.get(key(sst(4))).is_some());
            assert_eq!(state.get(key(sst(8))), None);
        }
    }
    assert_eq!(
        state.publications().map(|(key, _)| key).collect::<Vec<_>>(),
        [key(second.manifest)]
    );
}

#[test]
fn kv_checkpoint_namespace_rejects_legacy_high_keys_and_reservations() {
    let high_key = BlobKey {
        tablet: KEY.tablet,
        key: (1 << 63) | 4,
    };
    let raw = Command::Reserve {
        key: high_key,
        epoch: 1,
        content: DATA,
    };
    let write = StagedPut {
        key: BlobKey { key: 0, ..KEY },
        epoch: 1,
        blob: Blob {
            physical_id: (1 << 62) | 1,
            content: OTHER,
        },
    };
    let stage = Command::ReserveSst { base: None, write };

    for publish_raw in [false, true] {
        let mut state = Metadata::default();
        assert_eq!(state.apply(1, fence(0, 1)), Ok(Reply::Fenced(1)));
        let Ok(Reply::Reserved(blob)) = state.apply(2, raw.clone()) else {
            panic!("legacy high key was not reserved");
        };
        if publish_raw {
            assert_eq!(
                state.apply(
                    3,
                    Command::Publish {
                        key: high_key,
                        epoch: 1,
                        physical_id: blob.physical_id,
                        receipts: quorum(blob.physical_id),
                    },
                ),
                Ok(Reply::Stored(blob))
            );
        }
        assert_eq!(
            state.apply(if publish_raw { 4 } else { 3 }, stage.clone()),
            Ok(Reply::Rejected(Rejection::InvalidSnapshot))
        );
    }

    let mut state = Metadata::default();
    assert_eq!(state.apply(1, fence(0, 1)), Ok(Reply::Fenced(1)));
    assert_eq!(state.apply(2, stage), Ok(Reply::Reserved(write.blob)));
    assert_eq!(
        state.apply(3, raw),
        Ok(Reply::Rejected(Rejection::InvalidSnapshot))
    );
}
