//! The Mysticeti-C commit rule.
//!
//! Every round `r` has a fixed list of leader slots. A leader block in round `r` is
//!
//! * *voted for* by blocks of round `r + 1` that have it as a parent, and
//! * *certified* by blocks of round `r + 2` whose parents include a quorum of votes for it.
//!
//! Waves overlap: each round starts a new one, so there are leaders in every round and in the good
//! case a leader is final after three message delays, without any explicit certificates on the
//! wire. See <https://arxiv.org/abs/2310.14821>, section 3.

use crate::{
    committee::Committee,
    dag::Dag,
    types::{BlockRef, Round, Slot, VerifiedBlock},
};
use std::collections::{HashSet, VecDeque};

/// Rounds from a leader to the blocks that can certify it, inclusive.
const WAVE_LENGTH: Round = 3;

/// The fate of a leader slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LeaderStatus {
    Commit(VerifiedBlock),
    Skip(Slot),
    Undecided(Slot),
}

impl LeaderStatus {
    fn round(&self) -> Round {
        match self {
            Self::Commit(block) => block.round,
            Self::Skip(slot) | Self::Undecided(slot) => slot.round,
        }
    }

    pub(crate) fn slot(&self) -> Slot {
        match self {
            Self::Commit(block) => block.reference().slot(),
            Self::Skip(slot) | Self::Undecided(slot) => *slot,
        }
    }
}

/// Two conflicting blocks were certified, which takes more than a third of Byzantine stake.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConflictingCertificates(pub(crate) Slot);

/// Decides as many leader slots after `last_decided` as possible.
///
/// Returns the longest decided prefix, so all validators see the same sequence of leaders even
/// if they learn about blocks in different orders.
pub(crate) fn decide_leaders(
    dag: &Dag,
    committee: &Committee,
    last_decided: Option<Slot>,
) -> Result<Vec<LeaderStatus>, ConflictingCertificates> {
    let first_round = last_decided.map_or(dag.floor() + 1, |slot| slot.round);
    let mut slots: Vec<Slot> = (first_round..dag.highest_round())
        .flat_map(|round| committee.leaders(round))
        .collect();
    if let Some(last) = last_decided
        && let Some(position) = slots.iter().position(|slot| *slot == last)
    {
        slots.drain(..=position);
    }

    // Newest first, because undecided leaders are decided through later ones.
    let mut statuses = VecDeque::with_capacity(slots.len());
    for slot in slots.into_iter().rev() {
        let status = match decide_directly(dag, committee, slot)? {
            LeaderStatus::Undecided(_) => decide_indirectly(dag, committee, slot, &statuses)?,
            decided => decided,
        };
        statuses.push_front(status);
    }
    Ok(statuses
        .into_iter()
        .take_while(|status| !matches!(status, LeaderStatus::Undecided(_)))
        .collect())
}

/// Commits a leader with a quorum of certificates, skips one that a quorum did not vote for.
fn decide_directly(
    dag: &Dag,
    committee: &Committee,
    slot: Slot,
) -> Result<LeaderStatus, ConflictingCertificates> {
    // An authority without a vote for any block in the slot. With a quorum of those, no block in
    // the slot can ever gather a quorum of votes.
    let blames = dag
        .round(slot.round + 1)
        .filter(|block| block.parents.iter().all(|parent| parent.slot() != slot))
        .map(|block| block.author);
    if committee.is_quorum(blames) {
        return Ok(LeaderStatus::Skip(slot));
    }

    let decision_round: Vec<_> = dag.round(slot.round + WAVE_LENGTH - 1).collect();
    let committed = dag.slot(slot).filter(|leader| {
        let votes = votes(dag, leader);
        committee.is_quorum(
            decision_round
                .iter()
                .filter(|block| is_certificate(committee, block, &votes))
                .map(|block| block.author),
        )
    });
    Ok(at_most_one(slot, committed)?.map_or(LeaderStatus::Undecided(slot), LeaderStatus::Commit))
}

/// Decides a leader through the *anchor*: the first later leader outside of its wave that was not
/// skipped. The leader is committed iff the anchor has a certificate for it in its history.
fn decide_indirectly(
    dag: &Dag,
    committee: &Committee,
    slot: Slot,
    later: &VecDeque<LeaderStatus>,
) -> Result<LeaderStatus, ConflictingCertificates> {
    let anchor = later
        .iter()
        .filter(|status| status.round() >= slot.round + WAVE_LENGTH)
        .find(|status| !matches!(status, LeaderStatus::Skip(_)));
    let Some(LeaderStatus::Commit(anchor)) = anchor else {
        return Ok(LeaderStatus::Undecided(slot));
    };
    let candidates = dag.linked(anchor, slot.round + WAVE_LENGTH - 1);
    let certified = dag.slot(slot).filter(|leader| {
        let votes = votes(dag, leader);
        candidates
            .iter()
            .any(|block| is_certificate(committee, block, &votes))
    });
    Ok(at_most_one(slot, certified)?.map_or(LeaderStatus::Skip(slot), LeaderStatus::Commit))
}

fn votes(dag: &Dag, leader: &VerifiedBlock) -> HashSet<BlockRef> {
    let leader = leader.reference();
    dag.round(leader.round + 1)
        .filter(|block| block.parents.contains(&leader))
        .map(|block| block.reference())
        .collect()
}

fn is_certificate(committee: &Committee, block: &VerifiedBlock, votes: &HashSet<BlockRef>) -> bool {
    committee.is_quorum(
        block
            .parents
            .iter()
            .filter(|p| votes.contains(p))
            .map(|p| p.author),
    )
}

fn at_most_one<'a>(
    slot: Slot,
    mut blocks: impl Iterator<Item = &'a VerifiedBlock>,
) -> Result<Option<VerifiedBlock>, ConflictingCertificates> {
    let first = blocks.next().cloned();
    match blocks.next() {
        Some(_) => Err(ConflictingCertificates(slot)),
        None => Ok(first),
    }
}
