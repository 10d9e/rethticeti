//! Core data types of the DAG.

use crate::committee::Committee;
use alloy_primitives::{B256, Bytes, FixedBytes, keccak256};
use alloy_rlp::{RlpDecodable, RlpEncodable};
use ed25519_dalek::{Signer, SigningKey};
use std::{fmt, ops::Deref, sync::Arc};

/// A DAG round. Round 0 holds the implicit genesis blocks.
pub type Round = u64;
/// Position of a validator in the [`Committee`].
pub type AuthorityIndex = u32;
/// Voting power.
pub type Stake = u64;

const SIGNING_DOMAIN: &[u8] = b"mysticeti/dag-block/v1";
const GENESIS_DOMAIN: &[u8] = b"mysticeti/genesis/v1";

/// Uniquely identifies a DAG block. Ordered by round, then author, then digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, RlpEncodable, RlpDecodable)]
pub struct BlockRef {
    pub round: Round,
    pub author: AuthorityIndex,
    pub digest: B256,
}

impl BlockRef {
    /// Smallest possible reference in `round`.
    pub const fn round_start(round: Round) -> Self {
        Self {
            round,
            author: 0,
            digest: B256::ZERO,
        }
    }

    pub const fn slot(&self) -> Slot {
        Slot {
            round: self.round,
            author: self.author,
        }
    }

    /// The implicit, unsigned block every authority "produced" in round 0.
    pub fn genesis(author: AuthorityIndex) -> Self {
        let digest = keccak256([GENESIS_DOMAIN, &author.to_be_bytes()].concat());
        Self {
            round: 0,
            author,
            digest,
        }
    }
}

impl fmt::Display for BlockRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "R{}/A{}/{}",
            self.round,
            self.author,
            alloy_primitives::hex::encode(&self.digest[..4])
        )
    }
}

/// An `(author, round)` position. An honest authority fills each slot at most once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Slot {
    pub round: Round,
    pub author: AuthorityIndex,
}

/// An authority's statement about the result of executing the commits so far.
#[derive(Clone, Copy, Debug, PartialEq, Eq, RlpEncodable, RlpDecodable)]
pub struct StateVote {
    /// Application-defined height, e.g. a block number.
    pub height: u64,
    /// Commits to the entire state at `height` and how it came about, e.g. a block hash.
    pub digest: B256,
}

/// The unsigned contents of a DAG block.
#[derive(Clone, Debug, PartialEq, Eq, RlpEncodable, RlpDecodable)]
#[rlp(trailing)]
pub struct DagBlock {
    pub round: Round,
    pub author: AuthorityIndex,
    /// Author's wall clock. Only ever used through a stake-weighted median.
    pub timestamp_ms: u64,
    /// Causal history: at most one block per authority, the author's own previous block first.
    pub parents: Vec<BlockRef>,
    /// Opaque application transactions.
    pub transactions: Vec<Bytes>,
    /// The author's latest execution state. `None` if it has not executed anything yet.
    pub state_vote: Option<StateVote>,
}

impl DagBlock {
    pub fn digest(&self) -> B256 {
        keccak256(alloy_rlp::encode(self))
    }

    /// Signs the block. `committee` binds the signature to one chain and validator set.
    pub fn sign(self, key: &SigningKey, committee: &Committee) -> SignedBlock {
        let message = signing_message(committee, self.digest());
        let signature = FixedBytes(key.sign(message.as_slice()).to_bytes());
        SignedBlock {
            block: self,
            signature,
        }
    }
}

pub(crate) fn signing_message(committee: &Committee, digest: B256) -> B256 {
    keccak256([SIGNING_DOMAIN, committee.id().as_slice(), digest.as_slice()].concat())
}

/// Wire representation of a DAG block. Nothing in here can be trusted until it went through
/// [`Committee::verify_block`].
#[derive(Clone, Debug, PartialEq, Eq, RlpEncodable, RlpDecodable)]
pub struct SignedBlock {
    pub block: DagBlock,
    pub signature: FixedBytes<64>,
}

/// A block whose signature and structure were checked. Cheap to clone.
#[derive(Clone, PartialEq, Eq)]
pub struct VerifiedBlock(Arc<(BlockRef, SignedBlock)>);

impl VerifiedBlock {
    /// Wraps a block without checking it. Only for blocks that were verified earlier, e.g. ones
    /// read back from local storage.
    pub(crate) fn new_unchecked(signed: SignedBlock) -> Self {
        let digest = signed.block.digest();
        Self::with_digest(signed, digest)
    }

    pub(crate) fn with_digest(signed: SignedBlock, digest: B256) -> Self {
        let reference = BlockRef {
            round: signed.block.round,
            author: signed.block.author,
            digest,
        };
        Self(Arc::new((reference, signed)))
    }

    pub fn reference(&self) -> BlockRef {
        self.0.0
    }

    pub fn signed(&self) -> &SignedBlock {
        &self.0.1
    }
}

impl Deref for VerifiedBlock {
    type Target = DagBlock;

    fn deref(&self) -> &DagBlock {
        &self.0.1.block
    }
}

impl fmt::Debug for VerifiedBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Block({}, {} txs)",
            self.reference(),
            self.transactions.len()
        )
    }
}

/// The durable description of a commit. Together with the DAG blocks it references, it fully
/// determines a [`CommittedSubDag`].
#[derive(Clone, Debug, PartialEq, Eq, RlpEncodable, RlpDecodable)]
pub struct CommitRecord {
    /// 1-based position in the commit sequence.
    pub index: u64,
    /// Digest of the previous commit, making the sequence a hash chain.
    pub parent: B256,
    pub leader: BlockRef,
    /// Monotonically non-decreasing consensus time.
    pub timestamp_ms: u64,
    /// Every block committed by this leader, in execution order.
    pub blocks: Vec<BlockRef>,
}

impl CommitRecord {
    pub fn digest(&self) -> B256 {
        keccak256(alloy_rlp::encode(self))
    }
}

/// A commit with its blocks attached: the output of consensus.
#[derive(Clone, Debug)]
pub struct CommittedSubDag {
    pub record: CommitRecord,
    pub digest: B256,
    /// Same order as [`CommitRecord::blocks`].
    pub blocks: Vec<VerifiedBlock>,
}

impl CommittedSubDag {
    /// All transactions of the commit in execution order.
    pub fn transactions(&self) -> impl Iterator<Item = &Bytes> {
        self.blocks
            .iter()
            .flat_map(|block| block.transactions.iter())
    }
}
