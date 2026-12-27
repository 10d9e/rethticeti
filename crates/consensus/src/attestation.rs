//! Agreement on execution results.
//!
//! Consensus only orders transactions. To notice when validators compute different results from
//! the same order, each DAG block carries a [`StateVote`] for the author's latest execution state.
//! Votes are counted when their block is committed, so all nodes count the same votes in the same
//! order and no additional messages are needed.

use crate::{
    committee::Committee,
    types::{AuthorityIndex, CommittedSubDag, StateVote},
};
use alloy_primitives::B256;
use std::sync::Arc;

/// An authority's position relative to the local execution state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Opinion {
    /// Has the same state as we do at this height, and therefore at all lower ones.
    Agrees(u64),
    Contradicts(StateVote),
}

/// So much stake contradicts the local state that it can never be attested by a quorum.
///
/// Either the local node is wrong, or more than a third of the stake is.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("local execution state is contradicted by validators {:?}", self.votes.iter().map(|(author, _)| author).collect::<Vec<_>>())]
pub struct StateDivergence {
    pub votes: Vec<(AuthorityIndex, StateVote)>,
}

/// Compares the votes of all authorities with the local execution state.
#[derive(Clone, Debug)]
pub struct StateTally {
    committee: Arc<Committee>,
    /// Based on the most recently committed vote of each authority.
    opinions: Vec<Option<Opinion>>,
    attested: Option<u64>,
}

impl StateTally {
    pub fn new(committee: Arc<Committee>) -> Self {
        Self {
            opinions: vec![None; committee.size()],
            committee,
            attested: None,
        }
    }

    /// Counts the votes in `commit`. Has to be called for each commit *before* executing it.
    ///
    /// `local_state` returns the local digest at a height, or `None` if it was not reached yet.
    /// An honest author has committed everything it votes for before creating the block, and the
    /// block can only be part of a later commit. A vote for a height that we did not reach by
    /// then is therefore a contradiction, too, and not a sign of the local node being slow.
    pub fn add_commit<E>(
        &mut self,
        commit: &CommittedSubDag,
        mut local_state: impl FnMut(u64) -> Result<Option<B256>, E>,
    ) -> Result<(), E> {
        for block in &commit.blocks {
            let Some(vote) = block.state_vote else {
                continue;
            };
            let agrees = local_state(vote.height)? == Some(vote.digest);
            self.opinions[block.author as usize] = Some(if agrees {
                Opinion::Agrees(vote.height)
            } else {
                Opinion::Contradicts(vote)
            });
        }
        self.attested = self.attested.max(self.quorum_height());
        Ok(())
    }

    /// Highest height at which a quorum is known to have the same state as the local node.
    pub const fn attested(&self) -> Option<u64> {
        self.attested
    }

    /// Authorities whose latest vote contradicts the local state.
    pub fn contradicting(&self) -> impl Iterator<Item = (AuthorityIndex, StateVote)> {
        (0..)
            .zip(&self.opinions)
            .filter_map(|(author, opinion)| match opinion {
                Some(Opinion::Contradicts(vote)) => Some((author, *vote)),
                _ => None,
            })
    }

    /// Fails if the stake that does not contradict the local state is less than a quorum. Up to
    /// a third of Byzantine stake cannot cause this.
    pub fn check(&self) -> Result<(), StateDivergence> {
        let votes: Vec<_> = self.contradicting().collect();
        let contradicting = self
            .committee
            .stake_of(votes.iter().map(|(author, _)| *author));
        if self.committee.total_stake() - contradicting < self.committee.quorum() {
            return Err(StateDivergence { votes });
        }
        Ok(())
    }

    fn quorum_height(&self) -> Option<u64> {
        let mut heights: Vec<_> = (0..)
            .zip(&self.opinions)
            .filter_map(|(author, opinion)| match opinion {
                Some(Opinion::Agrees(height)) => Some((*height, author)),
                _ => None,
            })
            .collect();
        heights.sort_unstable_by(|a, b| b.cmp(a));
        let mut stake = 0;
        heights.into_iter().find_map(|(height, author)| {
            stake += self.committee.stake_of([author]);
            (stake >= self.committee.quorum()).then_some(height)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        committee::{Authority, ProtocolParams},
        types::{BlockRef, CommitRecord, DagBlock, SignedBlock, VerifiedBlock},
    };
    use ed25519_dalek::SigningKey;
    use std::convert::Infallible;

    const HEAD: u64 = 10;

    fn tally(stakes: &[u64]) -> StateTally {
        let authorities = (1..)
            .zip(stakes)
            .map(|(seed, stake)| Authority {
                public_key: SigningKey::from_bytes(&[seed; 32]).verifying_key(),
                stake: *stake,
            })
            .collect();
        let params = ProtocolParams::default();
        StateTally::new(Arc::new(
            Committee::new(B256::ZERO, authorities, params).unwrap(),
        ))
    }

    fn digest(height: u64) -> B256 {
        B256::with_last_byte(height as u8)
    }

    fn good(author: AuthorityIndex, height: u64) -> (AuthorityIndex, Option<StateVote>) {
        (
            author,
            Some(StateVote {
                height,
                digest: digest(height),
            }),
        )
    }

    fn bad(author: AuthorityIndex, height: u64) -> (AuthorityIndex, Option<StateVote>) {
        (
            author,
            Some(StateVote {
                height,
                digest: B256::repeat_byte(0xbb),
            }),
        )
    }

    fn add(tally: &mut StateTally, votes: &[(AuthorityIndex, Option<StateVote>)]) {
        let blocks = votes
            .iter()
            .map(|(author, state_vote)| {
                let block = DagBlock {
                    round: 1,
                    author: *author,
                    timestamp_ms: 0,
                    parents: vec![],
                    transactions: vec![],
                    state_vote: *state_vote,
                };
                VerifiedBlock::new_unchecked(SignedBlock {
                    block,
                    signature: Default::default(),
                })
            })
            .collect();
        let record = CommitRecord {
            index: 1,
            parent: B256::ZERO,
            leader: BlockRef::genesis(0),
            timestamp_ms: 0,
            blocks: vec![],
        };
        let commit = CommittedSubDag {
            digest: record.digest(),
            record,
            blocks,
        };
        tally
            .add_commit(&commit, |height| {
                Ok::<_, Infallible>((height <= HEAD).then(|| digest(height)))
            })
            .unwrap();
    }

    #[test]
    fn quorum_attests_the_highest_common_height() {
        let mut tally = tally(&[1; 4]);
        add(&mut tally, &[good(0, 9), good(1, 5)]);
        assert_eq!(tally.attested(), None);
        add(&mut tally, &[good(2, 7), (3, None)]);
        assert_eq!(tally.attested(), Some(5));
        add(&mut tally, &[good(3, 8)]);
        assert_eq!(tally.attested(), Some(7));
        // A restarted validator votes for old heights again. What is attested stays attested.
        add(&mut tally, &[good(0, 1), good(3, 1)]);
        assert_eq!(tally.attested(), Some(7));
        assert_eq!(tally.check(), Ok(()));
    }

    #[test]
    fn votes_are_weighted_by_stake_and_repetition_does_not_help() {
        let mut tally = tally(&[1, 1, 1, 7]);
        add(
            &mut tally,
            &[good(0, 5), good(1, 5), good(2, 5), good(0, 5), good(0, 5)],
        );
        assert_eq!(tally.attested(), None);
        add(&mut tally, &[good(3, 4)]);
        assert_eq!(tally.attested(), Some(4));
    }

    #[test]
    fn a_faulty_minority_cannot_stop_anyone() {
        for (stakes, faulty) in [(4, 1), (6, 1), (7, 2), (10, 3)] {
            let mut tally = tally(&vec![1; stakes]);
            let lies: Vec<_> = (0..faulty).map(|author| bad(author, 3)).collect();
            add(&mut tally, &lies);
            assert_eq!(tally.check(), Ok(()), "n = {stakes}");
            add(&mut tally, &[bad(faulty, 3)]);
            assert_eq!(tally.check().unwrap_err().votes.len(), faulty as usize + 1);
        }
    }

    #[test]
    fn votes_beyond_the_local_head_are_contradictions() {
        let mut tally = tally(&[1; 4]);
        add(&mut tally, &[good(0, HEAD + 1), good(1, HEAD)]);
        assert_eq!(
            tally
                .contradicting()
                .map(|(author, _)| author)
                .collect::<Vec<_>>(),
            [0]
        );
    }

    #[test]
    fn repaired_validator_counts_again() {
        let mut tally = tally(&[1; 4]);
        add(&mut tally, &[bad(0, 3), good(1, 3), good(2, 3)]);
        assert_eq!(tally.attested(), None);
        add(&mut tally, &[good(0, 4)]);
        assert_eq!(
            (tally.attested(), tally.contradicting().count()),
            (Some(3), 0)
        );
    }
}
