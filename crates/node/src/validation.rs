//! Implementation of reth's consensus traits for blocks derived from Mysticeti commits.

use crate::cursor::CommitCursor;
use alloy_primitives::B256;
use reth_ethereum::{
    EthPrimitives,
    chainspec::{EthChainSpec, EthereumHardforks},
    consensus::{
        Consensus, ConsensusError, EthBeaconConsensus, FullConsensus, HeaderValidator,
        ReceiptRootBloom, TransactionRoot,
        validation::{
            validate_against_parent_4844, validate_against_parent_eip1559_base_fee,
            validate_against_parent_hash_number,
        },
    },
    node::{
        api::{FullNodeTypes, NodeTypes},
        builder::{BuilderContext, components::ConsensusBuilder},
    },
    primitives::{Block, BlockHeader, NodePrimitives, RecoveredBlock, SealedBlock, SealedHeader},
    provider::BlockExecutionResult,
};
use std::sync::Arc;

/// Validates EVM blocks of a Mysticeti chain.
///
/// Follows the Ethereum rules, except that
///
/// * `extraData` must hold a [`CommitCursor`] that moves forward with every block,
/// * `parentBeaconBlockRoot` holds the digest of the executed commit,
/// * blocks may share a timestamp, because there are several blocks per second,
/// * the gas limit is fixed by genesis, and
/// * there are no blobs, as nobody would guarantee their availability.
///
/// The order of transactions needs no validation here: every node derives the blocks from its own
/// copy of the DAG and never accepts EVM blocks from peers.
#[derive(Debug, Clone)]
pub struct MysticetiBlockConsensus<ChainSpec> {
    ethereum: EthBeaconConsensus<ChainSpec>,
}

impl<ChainSpec: EthChainSpec + EthereumHardforks> MysticetiBlockConsensus<ChainSpec> {
    pub const fn new(chain_spec: Arc<ChainSpec>) -> Self {
        Self {
            ethereum: EthBeaconConsensus::new(chain_spec)
                .with_max_extra_data_size(CommitCursor::LEN),
        }
    }
}

fn cursor<H: BlockHeader>(header: &H) -> Result<CommitCursor, ConsensusError> {
    CommitCursor::decode(header.extra_data())
        .ok_or_else(|| ConsensusError::msg("extra data is not a commit cursor"))
}

impl<H, ChainSpec> HeaderValidator<H> for MysticetiBlockConsensus<ChainSpec>
where
    H: BlockHeader,
    ChainSpec: EthChainSpec<Header = H> + EthereumHardforks,
{
    fn validate_header(&self, header: &SealedHeader<H>) -> Result<(), ConsensusError> {
        self.ethereum.validate_header(header)?;
        if header.number() == 0 {
            return Ok(());
        }
        if cursor(header.header())?.commit == 0 {
            return Err(ConsensusError::msg("block does not belong to a commit"));
        }
        if header
            .parent_beacon_block_root()
            .is_none_or(|digest| digest == B256::ZERO)
        {
            return Err(ConsensusError::msg("missing commit digest"));
        }
        if header.blob_gas_used().is_some_and(|gas| gas != 0) {
            return Err(ConsensusError::msg("blobs are not supported"));
        }
        Ok(())
    }

    fn validate_header_against_parent(
        &self,
        header: &SealedHeader<H>,
        parent: &SealedHeader<H>,
    ) -> Result<(), ConsensusError> {
        let chain_spec = self.ethereum.chain_spec();
        validate_against_parent_hash_number(header.header(), parent)?;
        validate_against_parent_eip1559_base_fee(header.header(), parent.header(), chain_spec)?;
        if let Some(blob_params) = chain_spec.blob_params_at_timestamp(header.timestamp()) {
            validate_against_parent_4844(header.header(), parent.header(), blob_params)?;
        }

        if header.timestamp() < parent.timestamp() {
            return Err(ConsensusError::TimestampIsInPast {
                parent_timestamp: parent.timestamp(),
                timestamp: header.timestamp(),
            });
        }
        if header.gas_limit() != parent.gas_limit() {
            return Err(ConsensusError::msg("gas limit differs from parent"));
        }

        let next = cursor(header.header())?;
        let previous = if parent.number() == 0 {
            CommitCursor::default()
        } else {
            cursor(parent.header())?
        };
        if next <= previous {
            return Err(ConsensusError::msg(format_args!(
                "commit cursor went from {previous:?} to {next:?}"
            )));
        }
        if next.commit == previous.commit
            && header.parent_beacon_block_root() != parent.parent_beacon_block_root()
        {
            return Err(ConsensusError::msg(
                "blocks of the same commit have different commit digests",
            ));
        }
        Ok(())
    }
}

impl<B, ChainSpec> Consensus<B> for MysticetiBlockConsensus<ChainSpec>
where
    B: Block,
    ChainSpec: EthChainSpec<Header = B::Header> + EthereumHardforks,
{
    fn validate_body_against_header(
        &self,
        body: &B::Body,
        header: &SealedHeader<B::Header>,
    ) -> Result<(), ConsensusError> {
        Consensus::<B>::validate_body_against_header(&self.ethereum, body, header)
    }

    fn validate_block_pre_execution(&self, block: &SealedBlock<B>) -> Result<(), ConsensusError> {
        self.ethereum.validate_block_pre_execution(block)
    }

    fn validate_block_pre_execution_with_tx_root(
        &self,
        block: &SealedBlock<B>,
        transaction_root: Option<TransactionRoot>,
    ) -> Result<(), ConsensusError> {
        self.ethereum
            .validate_block_pre_execution_with_tx_root(block, transaction_root)
    }
}

impl<ChainSpec, N> FullConsensus<N> for MysticetiBlockConsensus<ChainSpec>
where
    ChainSpec: Send + EthChainSpec<Header = N::BlockHeader> + EthereumHardforks,
    N: NodePrimitives,
{
    fn validate_block_post_execution(
        &self,
        block: &RecoveredBlock<N::Block>,
        result: &BlockExecutionResult<N::Receipt>,
        receipt_root_bloom: Option<ReceiptRootBloom>,
        block_access_list_hash: Option<B256>,
    ) -> Result<(), ConsensusError> {
        FullConsensus::<N>::validate_block_post_execution(
            &self.ethereum,
            block,
            result,
            receipt_root_bloom,
            block_access_list_hash,
        )
    }
}

/// Plugs [`MysticetiBlockConsensus`] into the reth node builder.
#[derive(Debug, Default, Clone, Copy)]
pub struct MysticetiConsensusBuilder;

impl<Node> ConsensusBuilder<Node> for MysticetiConsensusBuilder
where
    Node: FullNodeTypes<
        Types: NodeTypes<ChainSpec: EthChainSpec + EthereumHardforks, Primitives = EthPrimitives>,
    >,
{
    type Consensus = Arc<MysticetiBlockConsensus<<Node::Types as NodeTypes>::ChainSpec>>;

    async fn build_consensus(self, ctx: &BuilderContext<Node>) -> eyre::Result<Self::Consensus> {
        Ok(Arc::new(MysticetiBlockConsensus::new(ctx.chain_spec())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;
    use alloy_primitives::U256;
    use reth_ethereum::chainspec::{ChainSpec, ChainSpecBuilder, MAINNET};

    const GAS_LIMIT: u64 = 30_000_000;

    fn consensus() -> MysticetiBlockConsensus<ChainSpec> {
        let spec = ChainSpecBuilder::from(&*MAINNET)
            .shanghai_activated()
            .build();
        let spec = ChainSpecBuilder::from(&Arc::new(spec))
            .cancun_activated()
            .build();
        MysticetiBlockConsensus::new(Arc::new(spec))
    }

    fn header(number: u64, cursor: (u64, u32), parent: B256) -> Header {
        Header {
            number,
            parent_hash: parent,
            timestamp: 100,
            gas_limit: GAS_LIMIT,
            // At the gas target the base fee stays the same.
            gas_used: GAS_LIMIT / 2,
            base_fee_per_gas: Some(1000),
            difficulty: U256::ZERO,
            withdrawals_root: Some(B256::ZERO),
            blob_gas_used: Some(0),
            excess_blob_gas: Some(0),
            parent_beacon_block_root: Some(B256::with_last_byte(cursor.0 as u8)),
            extra_data: CommitCursor {
                commit: cursor.0,
                next_transaction: cursor.1,
            }
            .encode(),
            ..Default::default()
        }
    }

    fn check(edit: impl FnOnce(&mut Header)) -> Result<(), ConsensusError> {
        let parent = SealedHeader::seal_slow(header(1, (5, 3), B256::ZERO));
        let mut child = header(2, (6, 1), parent.hash());
        edit(&mut child);
        let child = SealedHeader::seal_slow(child);
        consensus().validate_header(&child)?;
        consensus().validate_header_against_parent(&child, &parent)
    }

    fn set_cursor(header: &mut Header, commit: u64, next_transaction: u32) {
        header.extra_data = CommitCursor {
            commit,
            next_transaction,
        }
        .encode();
        header.parent_beacon_block_root = Some(B256::with_last_byte(commit as u8));
    }

    #[test]
    fn accepts_blocks_of_later_commits_and_continued_commits() {
        check(|_| {}).unwrap();
        check(|h| set_cursor(h, 9, 0)).unwrap();
        check(|h| set_cursor(h, 5, 4)).unwrap();
        check(|h| h.timestamp = 101).unwrap();
    }

    #[test]
    fn rejects_blocks_that_do_not_follow_the_commit_sequence() {
        assert!(check(|h| set_cursor(h, 5, 3)).is_err());
        assert!(check(|h| set_cursor(h, 4, 9)).is_err());
        assert!(check(|h| h.extra_data = Default::default()).is_err());
        assert!(check(|h| h.parent_beacon_block_root = Some(B256::ZERO)).is_err());
        // Same commit index, different commit.
        assert!(
            check(|h| {
                set_cursor(h, 5, 4);
                h.parent_beacon_block_root = Some(B256::with_last_byte(9));
            })
            .is_err()
        );
    }

    #[test]
    fn rejects_other_violations() {
        assert!(check(|h| h.timestamp = 99).is_err());
        assert!(check(|h| h.gas_limit += 1).is_err());
        assert!(check(|h| h.base_fee_per_gas = Some(1001)).is_err());
        assert!(check(|h| h.blob_gas_used = Some(131_072)).is_err());
        assert!(check(|h| h.number = 3).is_err());
    }
}
