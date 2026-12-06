//! In-process transport for three real Raft nodes and three local VDisks.
//! Links can be disabled to exercise the protocol without network timing.

use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::thread;

use raft::StateRole;
use raft::prelude::{Entry, Message, MessageType};

use super::raft_node::{Node, Output, encode, other};
use super::{Blob, BlobKey, Command, Content, Member, Rejection, Reply, StageReceipt, StagedPut};
use crate::{DEFAULT_SEGMENT_BYTES, HEADER_SIZE, VDisk, invalid_data, invalid_input};

const MAX_BATCH_RECORDS: usize = 256;

#[derive(Debug)]
pub enum GroupError {
    Unavailable,
    OutcomeUnknown,
    Rejected(Rejection),
    Storage(io::Error),
}

impl From<io::Error> for GroupError {
    fn from(error: io::Error) -> Self {
        Self::Storage(error)
    }
}

enum WaitFor {
    Commands {
        term: u64,
        first_index: u64,
        replies: Vec<Option<Reply>>,
    },
    Read {
        context: [u8; 8],
        index: Option<u64>,
    },
}

struct Watch {
    member: Member,
    wait_for: WaitFor,
}

/// A testable, fixed-membership BlobStorage group rooted in one directory.
/// Operations are synchronous, with parallel I/O during replica staging.
pub struct Group {
    root: PathBuf,
    nodes: [Option<Node>; 3],
    links: [[bool; 3]; 3],
    next_read: u64,
}

impl Group {
    /// Bootstrap in an existing directory. Member subdirectories must not
    /// already exist. Once bootstrapped, use `open` to recover the group.
    pub fn create(root: impl AsRef<Path>) -> io::Result<Self> {
        Self::load(root.as_ref(), true)
    }

    pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        Self::load(root.as_ref(), false)
    }

    fn load(root: &Path, create: bool) -> io::Result<Self> {
        let mut group = Self {
            root: root.canonicalize()?,
            nodes: [None, None, None],
            links: [[true; 3]; 3],
            next_read: 0,
        };
        for member in Member::ALL {
            let path = group.member_path(member);
            if create {
                fs::create_dir(&path)?;
            }
            group.nodes[slot(member)] = Some(Node::open(&path, member, create)?);
        }
        if create {
            fs::File::open(&group.root)?.sync_all()?;
        }
        Ok(group)
    }

    pub fn stop(&mut self, member: Member) {
        if let Some(node) = self.nodes.get_mut(slot(member)) {
            *node = None;
        }
    }

    pub fn restart(&mut self, member: Member) -> io::Result<()> {
        if !Member::ALL.contains(&member) {
            return Err(invalid_input("not a Raft member"));
        }
        if self.nodes[slot(member)].is_none() {
            self.nodes[slot(member)] = Some(Node::open(&self.member_path(member), member, false)?);
        }
        Ok(())
    }

    pub fn set_link(&mut self, first: Member, second: Member, connected: bool) {
        if !Member::ALL.contains(&first) || !Member::ALL.contains(&second) {
            return;
        }
        self.links[slot(first)][slot(second)] = connected;
        self.links[slot(second)][slot(first)] = connected;
    }

    /// Trigger an election explicitly so fault scenarios do not depend on
    /// randomized election timeouts.
    pub fn elect(&mut self, member: Member) -> Result<(), GroupError> {
        self.node_mut(member)?.raft.campaign().map_err(other)?;
        self.drive(None)?;
        self.require_leader(member)?;
        self.barrier(member)
    }

    /// Drive a leader heartbeat to retry delivery to a reconnected follower.
    pub fn heartbeat(&mut self, leader: Member) -> Result<(), GroupError> {
        self.require_leader(leader)?;
        self.node_mut(leader)?.raft.raft.bcast_heartbeat();
        self.drive(None)?;
        Ok(())
    }

    pub fn fence(
        &mut self,
        leader: Member,
        tablet: u64,
        expected_epoch: u64,
        request_id: u64,
    ) -> Result<u64, GroupError> {
        match self.propose(
            leader,
            Command::Fence {
                tablet,
                expected_epoch,
                request_id,
            },
        )? {
            Reply::Fenced(epoch) => Ok(epoch),
            Reply::Rejected(error) => Err(GroupError::Rejected(error)),
            _ => Err(invalid_data("unexpected fence reply").into()),
        }
    }

    pub fn put(
        &mut self,
        leader: Member,
        key: BlobKey,
        epoch: u64,
        bytes: &[u8],
    ) -> Result<Blob, GroupError> {
        self.put_from(leader, leader, key, epoch, bytes)
    }

    /// Stage bytes from any member that can reach the metadata leader. The
    /// leader need not hold a byte copy to publish the blob.
    pub fn put_from(
        &mut self,
        coordinator: Member,
        leader: Member,
        key: BlobKey,
        epoch: u64,
        bytes: &[u8],
    ) -> Result<Blob, GroupError> {
        self.put_batch_from(coordinator, leader, &[(key, epoch, bytes)])?
            .pop()
            .expect("one result for one write")
    }

    /// Stage up to 256 writes (128 MiB of payload in total) from one member.
    /// Returns one result per request in input order. Publications are
    /// independent, not an atomic transaction; an error may leave staged
    /// data or a committed publication. Retry by logical key and content.
    pub fn put_batch_from(
        &mut self,
        coordinator: Member,
        leader: Member,
        requests: &[(BlobKey, u64, &[u8])],
    ) -> Result<Vec<Result<Blob, GroupError>>, GroupError> {
        if requests.len() > MAX_BATCH_RECORDS
            || requests.iter().any(|&(_, _, bytes)| {
                bytes.len() as u64 > DEFAULT_SEGMENT_BYTES - HEADER_SIZE as u64
            })
            || requests
                .iter()
                .map(|&(_, _, bytes)| bytes.len() as u64)
                .sum::<u64>()
                > DEFAULT_SEGMENT_BYTES
        {
            return Err(invalid_input("BlobStorage batch exceeds size limits").into());
        }
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        self.node(coordinator)?;
        if !self.connected(coordinator, leader) {
            return Err(GroupError::Unavailable);
        }
        self.require_leader(leader)?;
        let metadata = &self.node(leader)?.metadata;
        if requests
            .iter()
            .any(|&(key, _, _)| metadata.get(key).is_some() || metadata.is_compacted(key))
        {
            // An isolated old leader cannot acknowledge even an identical retry.
            self.barrier(leader)?;
        }

        let mut results = Vec::with_capacity(requests.len());
        let mut writes = Vec::new();
        let mut payloads = Vec::new();
        for (position, &(key, epoch, bytes)) in requests.iter().enumerate() {
            let metadata = &self.node(leader)?.metadata;
            if metadata.is_compacted(key) {
                results.push(Err(GroupError::Rejected(Rejection::Compacted)));
                continue;
            }
            let content = Content::of(bytes);
            let result = if let Some(blob) = metadata.get(key) {
                if blob.content == content {
                    Ok(blob)
                } else {
                    Err(GroupError::Rejected(Rejection::Conflict))
                }
            } else {
                let physical_id = self.node_mut(coordinator)?.allocate_blob_id()?;
                writes.push((
                    position,
                    StagedPut {
                        key,
                        epoch,
                        blob: Blob {
                            physical_id,
                            content,
                        },
                    },
                ));
                payloads.push((physical_id, bytes));
                Err(GroupError::OutcomeUnknown)
            };
            results.push(result);
        }
        if writes.is_empty() {
            return Ok(results);
        }

        // Here each disk receives the same immutable slices that were hashed
        // above. RPC receivers must verify their received payloads themselves.
        let members = match self.stage_batch(coordinator, leader, &payloads) {
            Ok(members) => members,
            Err(GroupError::OutcomeUnknown) => return Ok(results),
            Err(error) => return Err(error),
        };
        let commands: Vec<_> = writes
            .iter()
            .map(|&(_, write)| Command::PublishStaged {
                write,
                receipts: members.map(|member| StageReceipt { member, write }),
            })
            .collect();
        let replies = self.propose_many(leader, &commands)?;
        for ((position, _), reply) in writes.into_iter().zip(replies) {
            results[position] = match reply {
                Some(Reply::Stored(blob)) => Ok(blob),
                Some(Reply::Rejected(error)) => Err(GroupError::Rejected(error)),
                None => Err(GroupError::OutcomeUnknown),
                _ => Err(invalid_data("unexpected publish reply").into()),
            };
        }
        Ok(results)
    }

    /// `None` is a confirmed absence at a Raft read barrier. Missing or
    /// unreadable copies of a published blob return `Unavailable` instead.
    pub fn get(&mut self, leader: Member, key: BlobKey) -> Result<Option<Vec<u8>>, GroupError> {
        self.barrier(leader)?;
        let Some(blob) = self.node(leader)?.metadata.get(key) else {
            return Ok(None);
        };
        self.fetch(leader, blob).map(Some)
    }

    /// Copy committed publications to one reachable member. The target must
    /// be able to fetch a healthy copy; corrupt local copies require operator
    /// intervention because VDisk blobs are immutable.
    pub fn repair(&mut self, leader: Member, target: Member) -> Result<usize, GroupError> {
        self.barrier(leader)?;
        if !self.connected(leader, target) {
            return Err(GroupError::Unavailable);
        }
        self.node(target)?;
        let publications: Vec<_> = self.node(leader)?.metadata.publications().collect();
        let mut copied = 0;
        for (_, blob) in publications {
            if let Some(bytes) = self.node(target)?.disk.get(blob.physical_id)? {
                if Content::of(&bytes) != blob.content {
                    return Err(invalid_data("corrupt blob on repair target").into());
                }
                continue;
            }
            let bytes = self.fetch(target, blob)?;
            self.node_mut(target)?.disk.put(blob.physical_id, &bytes)?;
            copied += 1;
        }
        Ok(copied)
    }

    fn stage_batch(
        &mut self,
        coordinator: Member,
        leader: Member,
        payloads: &[(u64, &[u8])],
    ) -> Result<[Member; 2], GroupError> {
        let links = self.links[slot(coordinator)];
        let mut targets: Vec<_> = Member::ALL
            .into_iter()
            .zip(&mut self.nodes)
            .filter_map(|(member, node)| {
                let reachable = member == coordinator || links[slot(member)];
                node.as_mut()
                    .filter(|_| reachable)
                    .map(|node| (member, &mut node.disk))
            })
            .collect();
        // Prefer the coordinator's disk, then keep payload off a remote
        // metadata leader when another replica is available.
        targets.sort_unstable_by_key(|(member, _)| (*member != coordinator, *member == leader));
        let mut targets = targets.into_iter();
        let first = targets.next().ok_or(GroupError::OutcomeUnknown)?;
        let second = targets.next().ok_or(GroupError::OutcomeUnknown)?;
        let store =
            |(member, disk): (Member, &mut VDisk)| disk.put_batch(payloads).ok().map(|()| member);
        let (left, right) = thread::scope(|scope| -> io::Result<_> {
            let worker = thread::Builder::new().spawn_scoped(scope, || store(first))?;
            let right = store(second);
            let left = worker
                .join()
                .map_err(|_| io::Error::other("replica writer panicked"))?;
            Ok((left, right))
        })?;
        match (left, right) {
            (Some(left), Some(right)) => Ok([left, right]),
            (Some(receipt), None) | (None, Some(receipt)) => targets
                .next()
                .and_then(store)
                .map(|fallback| [receipt, fallback])
                .ok_or(GroupError::OutcomeUnknown),
            (None, None) => Err(GroupError::OutcomeUnknown),
        }
    }

    fn fetch(&self, reader: Member, blob: Blob) -> Result<Vec<u8>, GroupError> {
        for member in [reader]
            .into_iter()
            .chain(Member::ALL.into_iter().filter(|&member| member != reader))
        {
            if self.connected(reader, member)
                && let Ok(node) = self.node(member)
                && let Ok(Some(bytes)) = node.disk.get(blob.physical_id)
                && Content::of(&bytes) == blob.content
            {
                return Ok(bytes);
            }
        }
        Err(GroupError::Unavailable)
    }

    fn propose(&mut self, leader: Member, command: Command) -> Result<Reply, GroupError> {
        self.propose_many(leader, &[command])?
            .pop()
            .flatten()
            .ok_or(GroupError::OutcomeUnknown)
    }

    fn propose_many(
        &mut self,
        leader: Member,
        commands: &[Command],
    ) -> Result<Vec<Option<Reply>>, GroupError> {
        debug_assert!(!commands.is_empty());
        self.require_leader(leader)?;
        let entries = commands
            .iter()
            .map(|command| {
                Ok(Entry {
                    data: encode(command)?.into(),
                    ..Entry::default()
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let raft = &mut self.node_mut(leader)?.raft;
        let term = raft.raft.term;
        let last_index = raft.raft.raft_log.last_index();
        let expected_last = last_index
            .checked_add(entries.len() as u64)
            .ok_or_else(|| io::Error::other("Raft log indices exhausted"))?;
        let first_index = last_index + 1;
        // RawNode::propose takes one entry. Submit the local message with all
        // entries so Raft can replicate them together in each Append.
        let mut proposal = Message::default();
        proposal.set_msg_type(MessageType::MsgPropose);
        proposal.from = leader.raft_id();
        proposal.set_entries(entries.into());
        raft.raft.step(proposal).map_err(other)?;
        if raft.raft.raft_log.last_index() != expected_last {
            return Err(GroupError::OutcomeUnknown);
        }
        let mut watch = Watch {
            member: leader,
            wait_for: WaitFor::Commands {
                term,
                first_index,
                replies: vec![None; commands.len()],
            },
        };
        self.drive(Some(&mut watch))?;
        let WaitFor::Commands { replies, .. } = watch.wait_for else {
            unreachable!()
        };
        Ok(replies)
    }

    fn barrier(&mut self, leader: Member) -> Result<(), GroupError> {
        self.require_leader(leader)?;
        self.next_read = self
            .next_read
            .checked_add(1)
            .ok_or_else(|| io::Error::other("Raft read IDs exhausted"))?;
        let context = self.next_read.to_le_bytes();
        self.node_mut(leader)?.raft.read_index(context.to_vec());
        let mut watch = Watch {
            member: leader,
            wait_for: WaitFor::Read {
                context,
                index: None,
            },
        };
        self.drive(Some(&mut watch))?;
        if let WaitFor::Read {
            index: Some(index), ..
        } = watch.wait_for
            && self.node(leader)?.applied() >= index
        {
            Ok(())
        } else {
            Err(GroupError::Unavailable)
        }
    }

    fn drive(&mut self, mut watch: Option<&mut Watch>) -> Result<(), GroupError> {
        let mut messages = VecDeque::<Message>::new();
        loop {
            for member in Member::ALL {
                if !self.nodes[slot(member)]
                    .as_ref()
                    .is_some_and(|node| node.raft.has_ready())
                {
                    continue;
                }
                let node = self.node_mut(member)?;
                let output = match node.ready().and_then(|output| {
                    node.maybe_checkpoint()?;
                    Ok(output)
                }) {
                    Ok(output) => output,
                    Err(error) => {
                        self.stop(member);
                        return Err(error.into());
                    }
                };
                let Output {
                    messages: outbound,
                    applied,
                    reads,
                } = output;
                if let Some(watch) = watch.as_deref_mut().filter(|watch| watch.member == member) {
                    match &mut watch.wait_for {
                        WaitFor::Commands {
                            term,
                            first_index,
                            replies,
                        } => {
                            for (entry_term, entry_index, reply) in applied {
                                if entry_term == *term
                                    && let Some(offset) = entry_index.checked_sub(*first_index)
                                    && offset < replies.len() as u64
                                {
                                    replies[offset as usize] = Some(reply);
                                }
                            }
                        }
                        WaitFor::Read { context, index } => {
                            for read in reads {
                                if read.request_ctx == *context {
                                    *index = Some(read.index);
                                }
                            }
                        }
                    }
                }
                messages.extend(outbound);
            }

            if let Some(message) = messages.pop_front() {
                let from = member_of(message.from)?;
                let to = member_of(message.to)?;
                if self.connected(from, to)
                    && let Some(node) = &mut self.nodes[slot(to)]
                {
                    node.raft.step(message).map_err(other)?;
                } else if message.get_msg_type() == MessageType::MsgSnapshot
                    && let Some(sender) = &mut self.nodes[slot(from)]
                {
                    sender.report_snapshot(
                        to.raft_id(),
                        message.term,
                        message.get_snapshot().get_metadata().index,
                        false,
                    );
                }
            } else if !self
                .nodes
                .iter()
                .flatten()
                .any(|node| node.raft.has_ready())
            {
                return Ok(());
            }
        }
    }

    fn member_path(&self, member: Member) -> PathBuf {
        self.root.join(format!("member-{}", member.raft_id()))
    }

    fn require_leader(&self, member: Member) -> Result<(), GroupError> {
        if self.node(member)?.raft.raft.state == StateRole::Leader {
            Ok(())
        } else {
            Err(GroupError::Unavailable)
        }
    }

    fn connected(&self, from: Member, to: Member) -> bool {
        self.links
            .get(slot(from))
            .and_then(|links| links.get(slot(to)))
            .is_some_and(|&link| from == to || link)
    }

    fn node(&self, member: Member) -> Result<&Node, GroupError> {
        self.nodes
            .get(slot(member))
            .and_then(Option::as_ref)
            .ok_or(GroupError::Unavailable)
    }

    fn node_mut(&mut self, member: Member) -> Result<&mut Node, GroupError> {
        self.nodes
            .get_mut(slot(member))
            .and_then(Option::as_mut)
            .ok_or(GroupError::Unavailable)
    }
}

fn slot(member: Member) -> usize {
    member.raft_id() as usize - 1
}

fn member_of(id: u64) -> io::Result<Member> {
    match id {
        1 => Ok(Member::One),
        2 => Ok(Member::Two),
        3 => Ok(Member::Three),
        _ => Err(invalid_data("invalid Raft member")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blobstorage::Receipt;
    use raft::Storage;

    #[test]
    fn automatic_checkpoint_replaces_a_lagging_log_and_preserves_the_tail() {
        let dir = tempfile::tempdir().unwrap();
        let [leader, follower, lagging] = Member::ALL;
        let mut group = Group::create(dir.path()).unwrap();
        group.elect(leader).unwrap();
        group.stop(lagging);
        let fence = Command::Fence {
            tablet: 42,
            expected_epoch: 0,
            request_id: 17,
        };
        // An old fence retry consumes a Raft entry but keeps the state small.
        for _ in 0..4 {
            assert_eq!(
                group
                    .propose_many(leader, &vec![fence.clone(); 256])
                    .unwrap(),
                vec![Some(Reply::Fenced(1)); 256],
            );
        }
        let checkpoint = group.node(leader).unwrap().checkpoint_index();
        assert!(checkpoint >= 1024);
        assert_eq!(
            group
                .node(leader)
                .unwrap()
                .raft
                .store()
                .first_index()
                .unwrap(),
            checkpoint + 1
        );
        let key = BlobKey { tablet: 42, key: 1 };
        let blob = group.put(leader, key, 1, b"tail").unwrap();
        group.restart(lagging).unwrap();

        // Model a transport acknowledgment followed by a receiver crash
        // before installation. The leader must probe and send another copy.
        group.node_mut(leader).unwrap().raft.raft.bcast_heartbeat();
        let mut delivered = false;
        'exchange: for _ in 0..8 {
            for (from, to) in [(leader, lagging), (lagging, leader)] {
                let sender = group.node_mut(from).unwrap();
                if !sender.raft.has_ready() {
                    continue;
                }
                for message in sender.ready().unwrap().messages {
                    if message.to != to.raft_id() {
                        continue;
                    }
                    if message.get_msg_type() == MessageType::MsgSnapshot {
                        assert_eq!(message.get_snapshot().get_metadata().index, checkpoint);
                        group.node_mut(from).unwrap().report_snapshot(
                            message.to,
                            message.term,
                            checkpoint,
                            true,
                        );
                        delivered = true;
                        break 'exchange;
                    }
                    group.node_mut(to).unwrap().raft.step(message).unwrap();
                }
            }
        }
        assert!(delivered, "leader did not send a snapshot");
        group.stop(lagging);
        group.restart(lagging).unwrap();
        assert!(group.node(lagging).unwrap().checkpoint_index() < checkpoint);

        for _ in 0..4 {
            group.heartbeat(leader).unwrap();
        }
        let node = group.node(lagging).unwrap();
        assert_eq!(node.checkpoint_index(), checkpoint);
        assert_eq!(node.metadata.get(key), Some(blob));
        assert_eq!(node.disk.get(blob.physical_id).unwrap(), None);
        assert_eq!(group.repair(leader, lagging).unwrap(), 1);

        drop(group);
        let mut group = Group::open(dir.path()).unwrap();
        group.stop(follower);
        group.elect(lagging).unwrap();
        assert_eq!(group.propose(lagging, fence).unwrap(), Reply::Fenced(1));
        assert_eq!(
            group.get(lagging, key).unwrap().as_deref(),
            Some(b"tail".as_slice())
        );
    }

    #[test]
    fn checkpoint_keeps_the_durable_uncommitted_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let [leader, left, right] = Member::ALL;
        let mut group = Group::create(dir.path()).unwrap();
        group.elect(leader).unwrap();
        group.fence(leader, 42, 0, 1).unwrap();
        group.stop(left);
        group.stop(right);
        assert!(matches!(
            group.fence(leader, 42, 1, 2),
            Err(GroupError::OutcomeUnknown)
        ));
        let node = group.node_mut(leader).unwrap();
        let applied = node.applied();
        let last = node.raft.store().last_index().unwrap();
        assert_eq!(last, applied + 1);
        assert_eq!(node.checkpoint().unwrap(), Some(applied));
        group.stop(leader);
        group.restart(leader).unwrap();
        let node = group.node(leader).unwrap();
        assert_eq!(node.checkpoint_index(), applied);
        assert_eq!(node.raft.store().last_index().unwrap(), last);
        assert_eq!(node.metadata.tablet_head(42), (1, None));
        group.restart(left).unwrap();
        group.elect(leader).unwrap();
        assert_eq!(
            group.node(leader).unwrap().metadata.tablet_head(42),
            (2, None)
        );
    }

    #[test]
    fn reopens_legacy_publication_and_allocates_in_a_separate_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let leader = Member::One;
        let key = BlobKey { tablet: 42, key: 1 };
        let bytes = b"legacy";
        let mut group = Group::create(dir.path()).unwrap();
        group.elect(leader).unwrap();
        group.fence(leader, key.tablet, 0, 1).unwrap();
        let command = Command::Reserve {
            key,
            epoch: 1,
            content: Content::of(bytes),
        };
        let Reply::Reserved(blob) = group.propose(leader, command).unwrap() else {
            panic!("expected a legacy reservation");
        };
        let physical_id = blob.physical_id;
        let receipts = [Member::One, Member::Two].map(|member| {
            group
                .node_mut(member)
                .unwrap()
                .disk
                .put(physical_id, bytes)
                .unwrap();
            Receipt {
                member,
                physical_id,
            }
        });
        let command = Command::Publish {
            key,
            epoch: 1,
            physical_id,
            receipts,
        };
        assert_eq!(group.propose(leader, command).unwrap(), Reply::Stored(blob));
        drop(group);

        let mut group = Group::open(dir.path()).unwrap();
        let leader = Member::Two;
        group.elect(leader).unwrap();
        assert_eq!(
            group.get(leader, key).unwrap().as_deref(),
            Some(bytes.as_slice())
        );
        assert_eq!(group.put(leader, key, 1, bytes).unwrap(), blob);
        let other = BlobKey { key: 2, ..key };
        let new_blob = group.put(leader, other, 1, b"new").unwrap();
        assert_eq!(physical_id >> super::super::SEQUENCE_BITS, 0);
        assert_eq!(
            new_blob.physical_id >> super::super::SEQUENCE_BITS,
            leader.raft_id()
        );
    }

    #[test]
    fn staged_copies_stay_hidden_and_a_new_epoch_can_publish() {
        let dir = tempfile::tempdir().unwrap();
        let mut group = Group::create(dir.path()).unwrap();
        let leader = Member::One;
        let key = BlobKey { tablet: 42, key: 1 };
        let bytes = b"old owner";
        group.elect(leader).unwrap();
        group.fence(leader, key.tablet, 0, 1).unwrap();
        let write = StagedPut {
            key,
            epoch: 1,
            blob: Blob {
                physical_id: group.node_mut(leader).unwrap().allocate_blob_id().unwrap(),
                content: Content::of(bytes),
            },
        };
        let receipts = group
            .stage_batch(leader, leader, &[(write.blob.physical_id, bytes)])
            .unwrap()
            .map(|member| StageReceipt { member, write });
        for receipt in receipts {
            let node = group.node(receipt.member).unwrap();
            assert_eq!(
                node.disk.get(write.blob.physical_id).unwrap().as_deref(),
                Some(bytes.as_slice())
            );
        }
        assert_eq!(group.get(leader, key).unwrap(), None);
        assert_eq!(group.repair(leader, Member::Three).unwrap(), 0);
        assert_eq!(
            group
                .node(leader)
                .unwrap()
                .metadata
                .snapshot_key(key.tablet),
            None
        );

        // Restart after bytes are durable but before a publication command.
        drop(group);
        let mut group = Group::open(dir.path()).unwrap();
        let leader = Member::Two;
        group.elect(leader).unwrap();
        let next = group
            .node_mut(Member::One)
            .unwrap()
            .allocate_blob_id()
            .unwrap();
        assert!(next > write.blob.physical_id + 1);
        assert_eq!(group.get(leader, key).unwrap(), None);
        assert_eq!(
            group
                .node(leader)
                .unwrap()
                .metadata
                .snapshot_key(key.tablet),
            None
        );
        assert_eq!(group.fence(leader, key.tablet, 1, 2).unwrap(), 2);
        let late_publish = Command::PublishStaged { write, receipts };
        assert_eq!(
            group.propose(leader, late_publish).unwrap(),
            Reply::Rejected(Rejection::StaleEpoch { current: 2 })
        );
        let late_snapshot = Command::PublishSnapshot { write, receipts };
        assert_eq!(
            group.propose(leader, late_snapshot).unwrap(),
            Reply::Rejected(Rejection::StaleEpoch { current: 2 })
        );
        assert_eq!(
            group
                .node(leader)
                .unwrap()
                .metadata
                .snapshot_key(key.tablet),
            None
        );
        assert_eq!(group.get(leader, key).unwrap(), None);
        let replacement = group.put(leader, key, 2, b"new owner").unwrap();
        assert_ne!(write.blob.physical_id, replacement.physical_id);
        assert_eq!(
            group.get(leader, key).unwrap().as_deref(),
            Some(b"new owner".as_slice())
        );
    }

    #[test]
    fn non_leader_coordinator_publishes_in_one_entry_without_writing_leader_disk() {
        let dir = tempfile::tempdir().unwrap();
        let mut group = Group::create(dir.path()).unwrap();
        let (leader, coordinator) = (Member::One, Member::Two);
        let key = BlobKey { tablet: 42, key: 1 };
        group.elect(leader).unwrap();
        group.fence(leader, key.tablet, 0, 1).unwrap();
        let before = group.node(leader).unwrap().applied();
        let blob = group
            .put_from(coordinator, leader, key, 1, b"remote copies")
            .unwrap();

        let node = group.node(leader).unwrap();
        assert_eq!(node.applied(), before + 1);
        assert_eq!(node.disk.get(blob.physical_id).unwrap(), None);
        assert_eq!(
            blob.physical_id >> super::super::SEQUENCE_BITS,
            coordinator.raft_id()
        );
        assert_eq!(
            group.get(leader, key).unwrap().as_deref(),
            Some(b"remote copies".as_slice())
        );

        group.stop(coordinator);
        assert_eq!(group.put(leader, key, 1, b"remote copies").unwrap(), blob);
        assert_eq!(group.node(leader).unwrap().applied(), before + 1);
        assert_eq!(
            group.get(leader, key).unwrap().as_deref(),
            Some(b"remote copies".as_slice())
        );
    }
}
