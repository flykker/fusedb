use fusedb::blobstorage::group::{Group, GroupError};
use fusedb::blobstorage::{BlobKey, Member, Rejection};

const KEY: BlobKey = BlobKey { tablet: 42, key: 1 };
const OTHER: BlobKey = BlobKey { tablet: 42, key: 2 };

#[test]
fn a_confirmed_blob_survives_any_single_member_loss() {
    for stopped in Member::ALL {
        let dir = tempfile::tempdir().unwrap();
        let mut group = Group::create(dir.path()).unwrap();
        group.elect(Member::One).unwrap();
        assert_eq!(group.fence(Member::One, KEY.tablet, 0, 10).unwrap(), 1);
        let blob = group.put(Member::One, KEY, 1, b"durable").unwrap();
        group.stop(stopped);

        let leader = if stopped == Member::One {
            Member::Two
        } else {
            Member::One
        };
        if leader != Member::One {
            group.elect(leader).unwrap();
        }
        assert_eq!(
            group.get(leader, KEY).unwrap().as_deref(),
            Some(b"durable".as_slice())
        );
        assert_eq!(group.get(leader, OTHER).unwrap(), None);
        assert_eq!(group.put(leader, KEY, 1, b"durable").unwrap(), blob);
        assert!(matches!(
            group.put(leader, KEY, 1, b"conflict"),
            Err(GroupError::Rejected(Rejection::Conflict))
        ));
    }
}

#[test]
fn offline_member_catches_up_and_serves_repaired_bytes_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut group = Group::create(dir.path()).unwrap();
    group.stop(Member::Three);
    group.elect(Member::One).unwrap();
    group.fence(Member::One, KEY.tablet, 0, 10).unwrap();
    let blob = group.put(Member::One, KEY, 1, b"repair me").unwrap();
    group.restart(Member::Three).unwrap();
    group.heartbeat(Member::One).unwrap();
    assert_eq!(group.repair(Member::One, Member::Three).unwrap(), 1);
    assert_eq!(group.repair(Member::One, Member::Three).unwrap(), 0);

    // Reopen all journals and elect the repaired member with one original
    // holder offline.
    drop(group);
    let mut group = Group::open(dir.path()).unwrap();
    group.stop(Member::One);
    group.elect(Member::Three).unwrap();
    assert_eq!(
        group.put(Member::Three, KEY, 1, b"repair me").unwrap(),
        blob
    );
    assert_eq!(
        group.get(Member::Three, KEY).unwrap().as_deref(),
        Some(b"repair me".as_slice())
    );
    group.stop(Member::Three);

    // Inspect the third member's durable copy directly after it stops.
    let disk = fusedb::VDisk::open(dir.path().join("member-3")).unwrap();
    assert_eq!(
        disk.get(blob.physical_id).unwrap().as_deref(),
        Some(b"repair me".as_slice())
    );
}

#[test]
fn minority_cannot_publish_or_confirm_absence_and_heals_to_the_majority() {
    let dir = tempfile::tempdir().unwrap();
    let mut group = Group::create(dir.path()).unwrap();
    group.elect(Member::One).unwrap();
    group.fence(Member::One, KEY.tablet, 0, 10).unwrap();
    group.set_link(Member::One, Member::Two, false);
    group.set_link(Member::One, Member::Three, false);
    assert!(matches!(
        group.get(Member::One, KEY),
        Err(GroupError::Unavailable)
    ));
    assert!(matches!(
        group.put(Member::One, KEY, 1, b"minority"),
        Err(GroupError::OutcomeUnknown)
    ));

    group.elect(Member::Two).unwrap();
    assert_eq!(group.fence(Member::Two, KEY.tablet, 1, 11).unwrap(), 2);
    let blob = group.put(Member::Two, KEY, 2, b"majority").unwrap();
    assert!(matches!(
        group.put(Member::Two, OTHER, 1, b"stale"),
        Err(GroupError::Rejected(Rejection::StaleEpoch { current: 2 }))
    ));
    group.set_link(Member::One, Member::Two, true);
    group.set_link(Member::One, Member::Three, true);
    group.heartbeat(Member::Two).unwrap();
    assert_eq!(group.repair(Member::Two, Member::One).unwrap(), 1);
    drop(group);

    let mut group = Group::open(dir.path()).unwrap();
    group.stop(Member::Two);
    group.elect(Member::One).unwrap();
    assert_eq!(group.put(Member::One, KEY, 2, b"majority").unwrap(), blob);
    assert_eq!(
        group.get(Member::One, KEY).unwrap().as_deref(),
        Some(b"majority".as_slice())
    );
    assert_eq!(group.get(Member::One, OTHER).unwrap(), None);
}

#[test]
fn grouped_puts_keep_independent_results_across_failover_and_retry() {
    let dir = tempfile::tempdir().unwrap();
    let mut group = Group::create(dir.path()).unwrap();
    let (leader, coordinator) = (Member::One, Member::Two);
    let third = BlobKey { key: 3, ..KEY };
    group.elect(leader).unwrap();
    group.fence(leader, KEY.tablet, 0, 10).unwrap();
    group.fence(leader, KEY.tablet, 1, 11).unwrap();

    let writes: &[(BlobKey, u64, &[u8])] = &[
        (third, 1, b"stale"),
        (KEY, 2, b"winner"),
        (OTHER, 2, b"independent"),
        (KEY, 2, b"loser"),
        (KEY, 2, b"winner"),
    ];
    let replies = group.put_batch_from(coordinator, leader, writes).unwrap();
    let [stale, winner, independent, loser, retry] = &replies[..] else {
        panic!("expected one result per request");
    };
    assert!(matches!(
        stale,
        Err(GroupError::Rejected(Rejection::StaleEpoch { current: 2 }))
    ));
    assert!(matches!(
        loser,
        Err(GroupError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(winner.as_ref().unwrap(), retry.as_ref().unwrap());
    assert_ne!(winner.as_ref().unwrap(), independent.as_ref().unwrap());
    assert_eq!(group.get(leader, third).unwrap(), None);
    drop(group);

    let mut group = Group::open(dir.path()).unwrap();
    group.stop(coordinator);
    let new_leader = Member::Three;
    group.elect(new_leader).unwrap();
    assert_eq!(group.get(new_leader, third).unwrap(), None);
    for (i, key, bytes) in [(1, KEY, b"winner".as_slice()), (2, OTHER, b"independent")] {
        assert_eq!(group.get(new_leader, key).unwrap().as_deref(), Some(bytes));
        assert_eq!(
            &group.put(new_leader, key, 2, bytes).unwrap(),
            replies[i].as_ref().unwrap()
        );
    }
}
