//! The validator set: quorum arithmetic, leader election and block verification.

use crate::types::{AuthorityIndex, BlockRef, Round, SignedBlock, Slot, Stake, VerifiedBlock};
use alloy_primitives::{B256, keccak256};
use ed25519_dalek::{Signature, VerifyingKey};
use std::collections::HashSet;

/// A committee member.
#[derive(Clone, Debug)]
pub struct Authority {
    pub public_key: VerifyingKey,
    pub stake: Stake,
}

/// Parameters that influence which blocks are valid or what gets committed. They have to be
/// identical on all validators, so they are part of [`Committee::id`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtocolParams {
    /// Leader slots per round.
    pub leaders_per_round: usize,
    /// Blocks more than this many rounds older than a leader are never committed by it.
    pub gc_depth: Round,
    /// Maximum number of transactions in a block.
    pub max_block_transactions: usize,
    /// Maximum total size of the transactions in a block.
    pub max_block_bytes: usize,
}

impl Default for ProtocolParams {
    fn default() -> Self {
        Self {
            leaders_per_round: 1,
            gc_depth: 64,
            max_block_transactions: 10_000,
            max_block_bytes: 1024 * 1024,
        }
    }
}

/// Part of [`Committee::id`], so incompatible versions neither share databases nor networks.
const PROTOCOL_VERSION: &[u8] = b"mysticeti/3";

/// Smallest usable [`ProtocolParams::gc_depth`]: a leader has to be able to commit its wave.
pub const MIN_GC_DEPTH: Round = 8;

/// Why the committee is unusable.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CommitteeError {
    #[error("committee is empty")]
    Empty,
    #[error("authority {0} has zero stake")]
    ZeroStake(AuthorityIndex),
    #[error("authority {0} reuses another authority's key")]
    DuplicateKey(AuthorityIndex),
    #[error("total stake overflows")]
    StakeOverflow,
    #[error("leaders per round must be between 1 and the committee size")]
    InvalidLeaderCount,
    #[error("gc depth must be at least {MIN_GC_DEPTH} rounds")]
    InvalidGcDepth,
}

/// Why a block was rejected. Any of these proves the sender or author is faulty.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum InvalidBlock {
    #[error("unknown author {0}")]
    UnknownAuthor(AuthorityIndex),
    #[error("blocks must not be created for round 0")]
    GenesisRound,
    #[error("invalid signature")]
    Signature,
    #[error("first parent is not the author's own previous block")]
    MissingOwnParent,
    #[error("parent {0} is not from an earlier round")]
    ParentRound(BlockRef),
    #[error("parent {0} is not a known authority or genesis block")]
    UnknownParent(BlockRef),
    #[error("more than one parent by authority {0}")]
    DuplicateParent(AuthorityIndex),
    #[error("parents hold {0} stake in the previous round, which is not a quorum")]
    NoQuorum(Stake),
    #[error("too many transactions or transaction bytes")]
    TooLarge,
}

/// A validator set. It is fixed for one run of the protocol: to change it, stop at some commit and
/// start over with an empty DAG and [`Committee::starting_at`] the next commit.
#[derive(Clone, Debug)]
pub struct Committee {
    id: B256,
    authorities: Vec<Authority>,
    total_stake: Stake,
    params: ProtocolParams,
    first_commit: u64,
}

impl Committee {
    /// Creates a committee. `chain_id` separates signatures of different chains; use something
    /// unique such as the execution genesis hash.
    pub fn new(
        chain_id: B256,
        authorities: Vec<Authority>,
        params: ProtocolParams,
    ) -> Result<Self, CommitteeError> {
        if authorities.is_empty() {
            return Err(CommitteeError::Empty);
        }
        if params.leaders_per_round == 0 || params.leaders_per_round > authorities.len() {
            return Err(CommitteeError::InvalidLeaderCount);
        }
        if params.gc_depth < MIN_GC_DEPTH {
            return Err(CommitteeError::InvalidGcDepth);
        }
        let mut keys = HashSet::new();
        let mut total_stake: Stake = 0;
        let mut preimage = [PROTOCOL_VERSION, chain_id.as_slice()].concat();
        for param in [
            params.leaders_per_round as u64,
            params.gc_depth,
            params.max_block_transactions as u64,
            params.max_block_bytes as u64,
        ] {
            preimage.extend(param.to_be_bytes());
        }
        for (index, authority) in authorities.iter().enumerate() {
            let index = index as AuthorityIndex;
            if authority.stake == 0 {
                return Err(CommitteeError::ZeroStake(index));
            }
            if !keys.insert(authority.public_key.to_bytes()) {
                return Err(CommitteeError::DuplicateKey(index));
            }
            total_stake = total_stake
                .checked_add(authority.stake)
                .ok_or(CommitteeError::StakeOverflow)?;
            preimage.extend(authority.public_key.to_bytes());
            preimage.extend(authority.stake.to_be_bytes());
        }
        // Keeps `2 * total` in range for the quorum computation.
        if total_stake > Stake::MAX / 2 {
            return Err(CommitteeError::StakeOverflow);
        }
        Ok(Self {
            id: keccak256(preimage),
            authorities,
            total_stake,
            params,
            first_commit: 1,
        })
    }

    /// Numbers commits from `index` instead of 1.
    pub fn starting_at(mut self, index: u64) -> Self {
        self.id = keccak256([self.id.as_slice(), &index.to_be_bytes()].concat());
        self.first_commit = index;
        self
    }

    /// Index of the first commit by this committee.
    pub const fn first_commit(&self) -> u64 {
        self.first_commit
    }

    /// Commits to the chain, the validator set and all protocol parameters.
    pub const fn id(&self) -> B256 {
        self.id
    }

    pub const fn size(&self) -> usize {
        self.authorities.len()
    }

    pub const fn params(&self) -> &ProtocolParams {
        &self.params
    }

    pub fn authorities(&self) -> &[Authority] {
        &self.authorities
    }

    pub fn authority(&self, index: AuthorityIndex) -> Option<&Authority> {
        self.authorities.get(index as usize)
    }

    pub fn index_of(&self, key: &VerifyingKey) -> Option<AuthorityIndex> {
        self.authorities
            .iter()
            .position(|a| a.public_key == *key)
            .map(|i| i as AuthorityIndex)
    }

    pub const fn total_stake(&self) -> Stake {
        self.total_stake
    }

    /// Stake needed so that any two quorums intersect in an honest authority (`2f + 1`).
    pub const fn quorum(&self) -> Stake {
        self.total_stake * 2 / 3 + 1
    }

    /// Whether the distinct `authors` hold a quorum of stake.
    pub fn is_quorum(&self, authors: impl IntoIterator<Item = AuthorityIndex>) -> bool {
        self.stake_of(authors) >= self.quorum()
    }

    /// Total stake of `authors`, counting everyone once.
    pub fn stake_of(&self, authors: impl IntoIterator<Item = AuthorityIndex>) -> Stake {
        let mut seen = vec![false; self.size()];
        authors
            .into_iter()
            .filter(|author| {
                seen.get_mut(*author as usize)
                    .is_some_and(|seen| !std::mem::replace(seen, true))
            })
            .map(|author| self.authorities[author as usize].stake)
            .sum()
    }

    /// The leader slots of `round` in commit order.
    ///
    /// Leaders are drawn by stake without replacement, seeded by the round number, so every
    /// validator computes the same schedule without communication.
    pub fn leaders(&self, round: Round) -> Vec<Slot> {
        if round == 0 {
            return Vec::new();
        }
        let mut candidates: Vec<_> = (0..self.size() as AuthorityIndex).collect();
        let mut remaining = self.total_stake;
        (0..self.params.leaders_per_round as u64)
            .map(|offset| {
                let seed = keccak256(
                    [
                        self.id.as_slice(),
                        &round.to_be_bytes(),
                        &offset.to_be_bytes(),
                    ]
                    .concat(),
                );
                let mut ticket =
                    u64::from_be_bytes(seed[..8].try_into().expect("8 bytes")) % remaining;
                let position = candidates
                    .iter()
                    .position(|author| {
                        let stake = self.authorities[*author as usize].stake;
                        if ticket < stake {
                            return true;
                        }
                        ticket -= stake;
                        false
                    })
                    .expect("ticket is below the remaining stake");
                let author = candidates.remove(position);
                remaining -= self.authorities[author as usize].stake;
                Slot { round, author }
            })
            .collect()
    }

    /// Checks everything about a block that does not depend on the local DAG.
    pub fn verify_block(&self, signed: SignedBlock) -> Result<VerifiedBlock, InvalidBlock> {
        let block = &signed.block;
        let author = self
            .authority(block.author)
            .ok_or(InvalidBlock::UnknownAuthor(block.author))?;
        if block.round == 0 {
            return Err(InvalidBlock::GenesisRound);
        }

        // Cheap structural checks first, the signature last.
        if block.transactions.len() > self.params.max_block_transactions
            || block.transactions.iter().map(|tx| tx.len()).sum::<usize>()
                > self.params.max_block_bytes
        {
            return Err(InvalidBlock::TooLarge);
        }
        if block
            .parents
            .first()
            .is_none_or(|parent| parent.author != block.author)
        {
            return Err(InvalidBlock::MissingOwnParent);
        }
        let mut seen = HashSet::new();
        for parent in &block.parents {
            if parent.round >= block.round {
                return Err(InvalidBlock::ParentRound(*parent));
            }
            if self.authority(parent.author).is_none()
                || (parent.round == 0 && *parent != BlockRef::genesis(parent.author))
            {
                return Err(InvalidBlock::UnknownParent(*parent));
            }
            if !seen.insert(parent.author) {
                return Err(InvalidBlock::DuplicateParent(parent.author));
            }
        }
        let previous_round_stake = self.stake_of(
            block
                .parents
                .iter()
                .filter(|p| p.round + 1 == block.round)
                .map(|p| p.author),
        );
        if previous_round_stake < self.quorum() {
            return Err(InvalidBlock::NoQuorum(previous_round_stake));
        }

        let digest = block.digest();
        let message = crate::types::signing_message(self, digest);
        author
            .public_key
            .verify_strict(
                message.as_slice(),
                &Signature::from_bytes(&signed.signature.0),
            )
            .map_err(|_| InvalidBlock::Signature)?;
        Ok(VerifiedBlock::with_digest(signed, digest))
    }
}
