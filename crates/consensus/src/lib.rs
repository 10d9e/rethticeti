//! Mysticeti-C, a DAG-based Byzantine fault tolerant consensus protocol.
//!
//! Validators continuously broadcast signed blocks that reference a quorum of blocks from the
//! previous round. The resulting DAG doubles as the voting protocol: there are no separate votes
//! or certificates. [`Mysticeti`] interprets the DAG and emits a totally ordered sequence of
//! [`CommittedSubDag`]s that is identical on all honest nodes as long as less than a third of the
//! stake is faulty.
//!
//! This crate knows nothing about networking or the EVM. It is driven through the
//! [`DagConsensus`] trait.

mod attestation;
mod committee;
mod committer;
mod dag;
mod engine;
mod store;
mod types;

#[cfg(test)]
mod tests;

pub use attestation::{StateDivergence, StateTally};
pub use committee::{
    Authority, Committee, CommitteeError, InvalidBlock, MIN_GC_DEPTH, ProtocolParams,
};
pub use ed25519_dalek::{SigningKey, VerifyingKey};
pub use engine::{
    ConsensusFault, ConsensusStatus, DagConsensus, Mysticeti, PayloadSource, ProcessedBlocks,
    ProposalTime, Timing,
};
pub use store::{DagStore, RedbStore, StoreError};
pub use types::{
    AuthorityIndex, BlockRef, CommitRecord, CommittedSubDag, DagBlock, Round, SignedBlock, Slot,
    Stake, StateVote, VerifiedBlock,
};
