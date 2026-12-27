//! The `mysticeti_` RPC namespace.

use crate::{
    epoch::Epochs, executor::ExecutionStatus, network::ConsensusPeers, service::ServiceStatus,
};
use alloy_primitives::{Address, B256};
use jsonrpsee::{
    core::RpcResult,
    proc_macros::rpc,
    types::{ErrorObjectOwned, error::INTERNAL_ERROR_CODE},
};
use mysticeti_consensus::BlockRef;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

/// Read-only access to the consensus layer.
#[rpc(server, namespace = "mysticeti")]
pub trait MysticetiApi {
    /// Current state of this node.
    #[method(name = "status")]
    fn status(&self) -> RpcResult<RpcStatus>;

    /// The current validators.
    #[method(name = "committee")]
    fn committee(&self) -> RpcResult<Vec<RpcValidator>>;

    /// A commit by its index, starting at 1.
    #[method(name = "getCommit", blocking)]
    fn commit(&self, index: u64) -> RpcResult<Option<RpcCommit>>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcStatus {
    /// Number of the current validator set. The one from genesis has number 0.
    pub epoch: u64,
    /// Position in the committee, or `null` for nodes that only observe.
    pub authority: Option<u32>,
    pub round: u64,
    pub last_proposed_round: u64,
    pub last_commit_index: u64,
    pub last_commit_digest: B256,
    pub last_commit_round: u64,
    /// Index of the last commit that was executed by the EVM.
    pub last_executed_commit: u64,
    /// Highest EVM block that a quorum of validators is known to have the same result for.
    pub attested_block: Option<u64>,
    /// Validators whose latest vote contradicts the execution results of this node.
    pub contradicting_validators: Vec<u32>,
    pub suspended_blocks: usize,
    pub consensus_peers: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcValidator {
    pub index: u32,
    pub public_key: B256,
    pub operator: Address,
    pub stake: u64,
    pub fee_recipient: Address,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcBlockRef {
    pub round: u64,
    pub author: u32,
    pub digest: B256,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcCommit {
    pub index: u64,
    pub digest: B256,
    pub parent: B256,
    pub leader: RpcBlockRef,
    pub timestamp_ms: u64,
    pub blocks: Vec<RpcBlockRef>,
}

impl From<BlockRef> for RpcBlockRef {
    fn from(
        BlockRef {
            round,
            author,
            digest,
        }: BlockRef,
    ) -> Self {
        Self {
            round,
            author,
            digest,
        }
    }
}

pub(crate) struct MysticetiRpc {
    pub(crate) epochs: Epochs,
    pub(crate) peers: ConsensusPeers,
    pub(crate) status: watch::Receiver<ServiceStatus>,
    pub(crate) executed: watch::Receiver<ExecutionStatus>,
}

impl MysticetiApiServer for MysticetiRpc {
    fn status(&self) -> RpcResult<RpcStatus> {
        let ServiceStatus {
            epoch,
            consensus: status,
        } = self.status.borrow().clone();
        let executed = self.executed.borrow().clone();
        Ok(RpcStatus {
            epoch,
            authority: status.authority,
            round: status.round,
            last_proposed_round: status.last_proposed_round,
            last_commit_index: status.last_commit_index,
            last_commit_digest: status.last_commit_digest,
            last_commit_round: status.last_commit_round,
            last_executed_commit: executed.commit,
            attested_block: executed.attested,
            contradicting_validators: executed.contradicting,
            suspended_blocks: status.suspended_blocks,
            consensus_peers: self.peers.count(),
        })
    }

    fn committee(&self) -> RpcResult<Vec<RpcValidator>> {
        let epoch = self.epochs.current();
        Ok((0..)
            .zip(&epoch.validators)
            .map(|(index, validator)| RpcValidator {
                index,
                public_key: validator.public_key,
                operator: validator.operator,
                stake: validator.stake,
                fee_recipient: validator.fee_recipient,
            })
            .collect())
    }

    fn commit(&self, index: u64) -> RpcResult<Option<RpcCommit>> {
        let record = self.epochs.commit(index).map_err(|err| {
            ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, err.to_string(), None::<()>)
        })?;
        Ok(record.map(|record| RpcCommit {
            index: record.index,
            digest: record.digest(),
            parent: record.parent,
            leader: record.leader.into(),
            timestamp_ms: record.timestamp_ms,
            blocks: record.blocks.into_iter().map(Into::into).collect(),
        }))
    }
}
