//! The [`DagConsensus`] trait and its Mysticeti implementation.

use crate::{
    committee::{Committee, InvalidBlock},
    committer::{ConflictingCertificates, LeaderStatus, decide_leaders},
    dag::{Dag, Insert},
    store::{DagStore, StoreError},
    types::{
        AuthorityIndex, BlockRef, CommitRecord, CommittedSubDag, DagBlock, Round, SignedBlock,
        Slot, StateVote, VerifiedBlock,
    },
};
use alloy_primitives::{B256, Bytes};
use ed25519_dalek::SigningKey;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// A DAG-based consensus protocol, as a deterministic state machine.
///
/// Implementations do no networking and never look at a clock: the caller feeds in blocks and the
/// current time, broadcasts what [`Self::try_propose`] returns, fetches what [`Self::missing`]
/// asks for and executes what [`Self::try_commit`] produces. This keeps the protocol independent
/// of the transport and the execution layer, and lets tests replay any interleaving.
///
/// # Contract
///
/// On all correct nodes the concatenated output of [`Self::try_commit`] must be a prefix of one
/// common sequence, no matter in which order blocks are delivered.
pub trait DagConsensus: Send + 'static {
    /// The validator set.
    fn committee(&self) -> &Arc<Committee>;

    /// Verifies blocks received from the network and adds them to the DAG.
    fn process_blocks(
        &mut self,
        now_ms: u64,
        blocks: Vec<SignedBlock>,
    ) -> Result<ProcessedBlocks, ConsensusFault>;

    /// When this node may create its next block.
    fn next_proposal(&self) -> ProposalTime;

    /// Creates, persists and returns this node's next block if it is due at `now_ms`. The caller
    /// has to broadcast it.
    fn try_propose(
        &mut self,
        now_ms: u64,
        payload: &mut dyn PayloadSource,
    ) -> Result<Option<VerifiedBlock>, ConsensusFault>;

    /// Extends the committed sequence as far as the DAG allows.
    fn try_commit(&mut self, now_ms: u64) -> Result<Vec<CommittedSubDag>, ConsensusFault>;

    /// Blocks that others reference but that this node does not have, oldest first.
    fn missing(&self) -> Vec<BlockRef>;

    /// This node's most recent block, for retransmission.
    fn own_last_block(&self) -> Option<&VerifiedBlock>;

    /// Snapshot of the protocol state.
    fn status(&self) -> ConsensusStatus;
}

/// Supplies the transactions for new blocks.
pub trait PayloadSource {
    /// Selects transactions for a block in `round`, respecting the committee's block limits.
    fn select(&mut self, round: Round) -> Vec<Bytes>;

    /// The latest execution state. Must result only from commits this node's consensus engine
    /// returned earlier, because [`StateTally`](crate::StateTally) relies on that.
    fn state_vote(&mut self) -> Option<StateVote> {
        None
    }

    /// Called for blocks of other authorities that became part of the DAG.
    fn on_accepted(&mut self, _blocks: &[VerifiedBlock]) {}

    /// Called for every new commit, in order.
    fn on_commit(&mut self, _commit: &CommittedSubDag) {}
}

/// The empty payload.
impl PayloadSource for () {
    fn select(&mut self, _round: Round) -> Vec<Bytes> {
        Vec::new()
    }
}

/// Result of [`DagConsensus::process_blocks`].
#[derive(Debug, Default)]
pub struct ProcessedBlocks {
    /// Blocks that became part of the DAG.
    pub accepted: Vec<VerifiedBlock>,
    /// Violations of the protocol by the peer that sent the blocks.
    pub invalid: Vec<InvalidBlock>,
    /// Set if a valid block is so far ahead that this node should sync ranges of rounds instead
    /// of individual blocks.
    pub lagging: bool,
}

/// See [`DagConsensus::next_proposal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProposalTime {
    /// At this time, unless new blocks allow it earlier.
    At(u64),
    /// Not before more blocks arrive.
    AwaitingBlocks,
    /// Never: this node does not hold a validator key.
    Observer,
}

/// Snapshot of the protocol state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConsensusStatus {
    /// This node's position in the committee, if it is a validator.
    pub authority: Option<AuthorityIndex>,
    /// Highest round with blocks from a quorum.
    pub round: Round,
    /// Highest round this node created a block in.
    pub last_proposed_round: Round,
    pub last_commit_index: u64,
    pub last_commit_digest: B256,
    pub last_commit_round: Round,
    /// Blocks waiting for missing ancestors.
    pub suspended_blocks: usize,
}

/// Unrecoverable failure. The node has to stop participating.
#[derive(Debug, thiserror::Error)]
pub enum ConsensusFault {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(
        "conflicting blocks certified for leader {} in round {}: more than a third of the stake is Byzantine",
        .0.author, .0.round
    )]
    SafetyViolation(Slot),
    #[error("the validator key is not part of the committee")]
    NotInCommittee,
}

impl From<ConflictingCertificates> for ConsensusFault {
    fn from(ConflictingCertificates(slot): ConflictingCertificates) -> Self {
        Self::SafetyViolation(slot)
    }
}

/// Local timing knobs. Unlike [`ProtocolParams`](crate::ProtocolParams) they may differ between
/// validators.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// How long to wait for the leaders of a round before moving on without them. Leaders that seem
    /// to be down are not waited for.
    pub leader_timeout_ms: u64,
    /// Minimum time between two blocks of this node.
    pub min_round_interval_ms: u64,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            leader_timeout_ms: 500,
            min_round_interval_ms: 100,
        }
    }
}

/// Blocks further ahead than this are not buffered.
const MAX_ROUNDS_AHEAD: Round = 32;
/// Do not wait for the blocks of leaders that have not been heard of for this many rounds. Messages
/// take about one round, so this is far more than what a slow connection causes.
const SILENT_ROUNDS: Round = 10;
/// Bounds the memory a single faulty authority can consume with blocks that never complete.
const MAX_SUSPENDED_PER_AUTHOR: usize = 256;

/// Mysticeti-C: an uncertified DAG with one overlapping three-round wave per round.
pub struct Mysticeti<S> {
    committee: Arc<Committee>,
    timing: Timing,
    store: Arc<S>,
    signer: Option<(AuthorityIndex, SigningKey)>,
    dag: Dag,
    /// Highest round with a quorum of blocks, and when it was reached.
    clock: (Round, u64),
    own_last: Option<VerifiedBlock>,
    /// Per authority, the round of its newest block referenced by one of ours. Only avoids
    /// redundant references, so it need not survive restarts.
    referenced: Vec<Round>,
    last_proposal_ms: u64,
    last_decided: Option<Slot>,
    last_commit: Option<(CommitRecord, B256)>,
}

impl<S: DagStore> Mysticeti<S> {
    /// Restores the protocol state from `store`. Without a `key` the node only observes.
    pub fn new(
        committee: Arc<Committee>,
        timing: Timing,
        key: Option<SigningKey>,
        store: Arc<S>,
    ) -> Result<Self, ConsensusFault> {
        let signer = key
            .map(|key| {
                let index = committee.index_of(&key.verifying_key());
                index
                    .map(|index| (index, key))
                    .ok_or(ConsensusFault::NotInCommittee)
            })
            .transpose()?;

        let last_commit = store.last_commit()?;
        let floor = last_commit.as_ref().map_or(0, |commit| {
            commit
                .leader
                .round
                .saturating_sub(committee.params().gc_depth)
        });
        let mut dag = Dag::new(floor);
        let mut cursor = BlockRef::round_start(floor + 1);
        loop {
            let blocks = store.blocks_after(cursor, 16 * 1024 * 1024)?;
            let Some(last) = blocks.last() else { break };
            cursor = last.reference();
            blocks.into_iter().for_each(|block| dag.restore(block));
        }

        // A block above the floor can only have been committed by a leader above the floor.
        let mut index = last_commit.as_ref().map_or(0, |commit| commit.index);
        while index >= committee.first_commit() {
            let commit = store
                .commit(index)?
                .filter(|commit| commit.leader.round > floor);
            let Some(commit) = commit else { break };
            commit
                .blocks
                .iter()
                .for_each(|reference| dag.mark_committed(reference));
            index -= 1;
        }

        let round = (floor..=dag.highest_round())
            .rev()
            .find(|round| dag.has_quorum(*round, &committee))
            .unwrap_or(floor);
        let own_last = store.own_last_block()?;
        info!(
            target: "mysticeti",
            authority = ?signer.as_ref().map(|(index, _)| index),
            round,
            last_commit = last_commit.as_ref().map_or(0, |commit| commit.index),
            last_proposed = own_last.as_ref().map_or(0, |block| block.round),
            "Restored consensus state"
        );
        Ok(Self {
            timing,
            store,
            signer,
            dag,
            clock: (round, 0),
            own_last,
            referenced: vec![0; committee.size()],
            last_proposal_ms: 0,
            last_decided: last_commit.as_ref().map(|commit| commit.leader.slot()),
            last_commit: last_commit.map(|commit| {
                let digest = commit.digest();
                (commit, digest)
            }),
            committee,
        })
    }

    /// Bookkeeping for blocks that entered the DAG.
    fn on_accepted(
        &mut self,
        now_ms: u64,
        accepted: &[VerifiedBlock],
    ) -> Result<(), ConsensusFault> {
        self.store.write_blocks(accepted)?;
        for block in accepted {
            if block.round > self.clock.0 && self.dag.has_quorum(block.round, &self.committee) {
                self.clock = (block.round, now_ms);
            }
            // Our own block coming back to us means that local state was lost. Continue after it
            // instead of equivocating.
            if self
                .signer
                .as_ref()
                .is_some_and(|(index, _)| *index == block.author)
                && block.round > self.last_proposed_round()
            {
                warn!(target: "mysticeti", block = %block.reference(), "Recovered own block from peers");
                self.store.write_own_block(block)?;
                self.own_last = Some(block.clone());
            }
        }
        Ok(())
    }

    fn last_proposed_round(&self) -> Round {
        self.own_last.as_ref().map_or(0, |block| block.round)
    }

    /// Whether an authority seems to be down. Waiting for it would delay every round that it leads
    /// by the leader timeout. As soon as a new block of it arrives, it is waited for again.
    fn is_silent(&self, author: AuthorityIndex) -> bool {
        let latest = self.dag.latest_at_or_below(author, self.clock.0);
        latest.map_or(0, |block| block.round) + SILENT_ROUNDS < self.clock.0
    }

    /// Own previous block first, then the newest block of everyone else that adds information.
    fn select_parents(&self, author: AuthorityIndex, round: Round) -> Vec<BlockRef> {
        let own = self
            .own_last
            .as_ref()
            .map_or(BlockRef::genesis(author), |b| b.reference());
        let others = (0..self.committee.size() as AuthorityIndex)
            .filter(|other| *other != author)
            .filter_map(|other| {
                if round == 1 {
                    return Some(BlockRef::genesis(other));
                }
                let block = self.dag.latest_at_or_below(other, round - 1)?.reference();
                (block.round > self.referenced[other as usize]).then_some(block)
            });
        std::iter::once(own).chain(others).collect()
    }

    /// Consensus time of a commit: the stake-weighted median over the leader's parents. As long as
    /// a quorum is honest it lies between the clocks of two honest validators.
    fn commit_timestamp(&self, leader: &VerifiedBlock) -> u64 {
        let mut votes: Vec<_> = leader
            .parents
            .iter()
            .filter(|parent| parent.round + 1 == leader.round)
            .filter_map(|parent| self.dag.get(parent))
            .map(|block| (block.timestamp_ms, self.committee.stake_of([block.author])))
            .collect();
        votes.sort_unstable();
        let total: u64 = votes.iter().map(|(_, stake)| stake).sum();
        let mut seen = 0;
        let median = votes
            .iter()
            .find(|(_, stake)| {
                seen += stake;
                seen * 2 >= total
            })
            .map_or(0, |(timestamp, _)| *timestamp);
        median.max(
            self.last_commit
                .as_ref()
                .map_or(0, |(commit, _)| commit.timestamp_ms),
        )
    }

    fn commit_leader(&mut self, leader: &VerifiedBlock) -> CommittedSubDag {
        let floor = leader
            .round
            .saturating_sub(self.committee.params().gc_depth);
        let timestamp_ms = self.commit_timestamp(leader);
        let blocks = self.dag.commit_history(leader, floor);
        let (index, parent) = self.last_commit.as_ref().map_or(
            (self.committee.first_commit(), self.committee.id()),
            |(commit, digest)| (commit.index + 1, *digest),
        );
        let record = CommitRecord {
            index,
            parent,
            leader: leader.reference(),
            timestamp_ms,
            blocks: blocks.iter().map(|block| block.reference()).collect(),
        };
        let digest = record.digest();
        self.last_commit = Some((record.clone(), digest));
        CommittedSubDag {
            record,
            digest,
            blocks,
        }
    }
}

impl<S: DagStore> DagConsensus for Mysticeti<S> {
    fn committee(&self) -> &Arc<Committee> {
        &self.committee
    }

    fn process_blocks(
        &mut self,
        now_ms: u64,
        blocks: Vec<SignedBlock>,
    ) -> Result<ProcessedBlocks, ConsensusFault> {
        let mut result = ProcessedBlocks::default();
        for signed in blocks {
            // Skip the signature check for blocks that would be ignored anyway. The same block
            // usually arrives more than once.
            if signed.block.round <= self.dag.floor() {
                continue;
            }
            let slot = Slot {
                round: signed.block.round,
                author: signed.block.author,
            };
            if self
                .dag
                .slot(slot)
                .any(|known| known.signed().block == signed.block)
            {
                continue;
            }
            let block = match self.committee.verify_block(signed) {
                Ok(block) => block,
                Err(err) => {
                    result.invalid.push(err);
                    continue;
                }
            };
            let reference = block.reference();
            if !self.dag.is_wanted(&reference) {
                if block.round > self.clock.0 + MAX_ROUNDS_AHEAD {
                    result.lagging = true;
                    continue;
                }
                if self.dag.suspended_by(block.author) >= MAX_SUSPENDED_PER_AUTHOR {
                    continue;
                }
            }
            match self.dag.insert(block) {
                Insert::Ignored | Insert::Suspended => {}
                Insert::Equivocation => {
                    warn!(target: "mysticeti", block = %reference, "Ignoring equivocating block");
                }
                Insert::Accepted(accepted) => {
                    self.on_accepted(now_ms, &accepted)?;
                    result.accepted.extend(accepted);
                }
            }
        }
        Ok(result)
    }

    fn next_proposal(&self) -> ProposalTime {
        if self.signer.is_none() {
            return ProposalTime::Observer;
        }
        let (round, reached_at) = self.clock;
        if round < self.last_proposed_round() {
            return ProposalTime::AwaitingBlocks;
        }
        let mut at = self.last_proposal_ms + self.timing.min_round_interval_ms;
        let has_leaders = self
            .committee
            .leaders(round)
            .iter()
            .all(|slot| self.dag.slot(*slot).next().is_some() || self.is_silent(slot.author));
        if !has_leaders {
            at = at.max(reached_at + self.timing.leader_timeout_ms);
        }
        ProposalTime::At(at)
    }

    fn try_propose(
        &mut self,
        now_ms: u64,
        payload: &mut dyn PayloadSource,
    ) -> Result<Option<VerifiedBlock>, ConsensusFault> {
        let Some((author, key)) = &self.signer else {
            return Ok(None);
        };
        match self.next_proposal() {
            ProposalTime::At(at) if at <= now_ms => {}
            _ => return Ok(None),
        }

        let round = self.clock.0 + 1;
        let block = DagBlock {
            round,
            author: *author,
            timestamp_ms: now_ms,
            parents: self.select_parents(*author, round),
            transactions: payload.select(round),
            state_vote: payload.state_vote(),
        };
        let digest = block.digest();
        let block = VerifiedBlock::with_digest(block.sign(key, &self.committee), digest);
        debug_assert!(self.committee.verify_block(block.signed().clone()).is_ok());

        self.store.write_own_block(&block)?;
        for parent in &block.parents {
            self.referenced[parent.author as usize] = parent.round;
        }
        self.own_last = Some(block.clone());
        self.last_proposal_ms = now_ms;
        match self.dag.insert(block.clone()) {
            Insert::Accepted(accepted) => self.on_accepted(now_ms, &accepted)?,
            other => unreachable!(
                "own block {} was not accepted: {other:?}",
                block.reference()
            ),
        }
        debug!(target: "mysticeti", block = %block.reference(), txs = block.transactions.len(), "Proposed block");
        Ok(Some(block))
    }

    fn try_commit(&mut self, now_ms: u64) -> Result<Vec<CommittedSubDag>, ConsensusFault> {
        let mut commits = Vec::new();
        loop {
            let decided = decide_leaders(&self.dag, &self.committee, self.last_decided)?;
            let Some(last) = decided.last() else { break };
            self.last_decided = Some(last.slot());

            let first_new = commits.len();
            for status in decided {
                match status {
                    LeaderStatus::Commit(leader) => commits.push(self.commit_leader(&leader)),
                    LeaderStatus::Skip(slot) => {
                        debug!(target: "mysticeti", round = slot.round, author = slot.author, "Skipped leader");
                    }
                    LeaderStatus::Undecided(_) => unreachable!("only decided leaders returned"),
                }
            }
            let records: Vec<_> = commits[first_new..]
                .iter()
                .map(|commit| commit.record.clone())
                .collect();
            self.store.write_commits(&records)?;

            // Raising the floor can complete suspended blocks, which can decide more leaders.
            let Some(last) = records.last() else { break };
            let floor = last
                .leader
                .round
                .saturating_sub(self.committee.params().gc_depth);
            let accepted = self.dag.collect_garbage(floor);
            if accepted.is_empty() {
                break;
            }
            self.on_accepted(now_ms, &accepted)?;
        }
        Ok(commits)
    }

    fn missing(&self) -> Vec<BlockRef> {
        self.dag.missing().collect()
    }

    fn own_last_block(&self) -> Option<&VerifiedBlock> {
        self.own_last.as_ref()
    }

    fn status(&self) -> ConsensusStatus {
        let commit = self.last_commit.as_ref();
        ConsensusStatus {
            authority: self.signer.as_ref().map(|(index, _)| *index),
            round: self.clock.0,
            last_proposed_round: self.last_proposed_round(),
            last_commit_index: commit.map_or(self.committee.first_commit() - 1, |(commit, _)| {
                commit.index
            }),
            last_commit_digest: commit.map_or(self.committee.id(), |(_, digest)| *digest),
            last_commit_round: commit.map_or(0, |(commit, _)| commit.leader.round),
            suspended_blocks: self.dag.suspended_len(),
        }
    }
}
