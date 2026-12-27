//! The transaction pool: Ethereum's, configured for a chain without reorgs and blobs.

use reth_ethereum::{
    TransactionSigned,
    chainspec::EthereumHardforks,
    evm::primitives::ConfigureEvm,
    node::{
        api::{FullNodeTypes, NodeTypes, PrimitivesTy},
        builder::{
            BuilderContext,
            components::{PoolBuilder, TxPoolBuilder},
        },
    },
    pool::{
        EthTransactionPool, PoolConfig, TransactionValidationTaskExecutor,
        blobstore::InMemoryBlobStore,
    },
    primitives::NodePrimitives,
};
use tracing::info;

/// Builds the transaction pool. Takes the same command line options as Ethereum's.
#[derive(Debug, Default, Clone, Copy)]
pub struct MysticetiPoolBuilder;

/// Transactions are validated against a recent state before they enter the pool. If a block with
/// the sender's previous transaction arrives in between, the pool would by default fall back to the
/// older nonce and consider the new transaction to be waiting for the previous one. It would then
/// neither be proposed nor gossiped until the sender's account changes again. With many blocks per
/// second this does happen.
///
/// Instead, let the pool trust the newest nonce it knows of. reth does not do so by default because
/// nonces can decrease in reorgs, which do not exist here.
const fn configure(config: PoolConfig) -> PoolConfig {
    config.with_enforce_tracked_nonce(true)
}

impl<Node, Evm> PoolBuilder<Node, Evm> for MysticetiPoolBuilder
where
    Node: FullNodeTypes<
        Types: NodeTypes<
            ChainSpec: EthereumHardforks,
            Primitives: NodePrimitives<SignedTx = TransactionSigned>,
        >,
    >,
    Evm: ConfigureEvm<Primitives = PrimitivesTy<Node::Types>> + 'static,
{
    type Pool = EthTransactionPool<Node::Provider, InMemoryBlobStore, Evm>;

    async fn build_pool(
        self,
        ctx: &BuilderContext<Node>,
        evm_config: Evm,
    ) -> eyre::Result<Self::Pool> {
        let config = configure(ctx.pool_config());
        let args = &ctx.config().txpool;
        // Stays empty.
        let blob_store = InMemoryBlobStore::default();
        let validator =
            TransactionValidationTaskExecutor::eth_builder(ctx.provider().clone(), evm_config)
                .set_eip4844(false)
                .with_max_tx_input_bytes(args.max_tx_input_bytes)
                .with_local_transactions_config(config.local_transactions_config.clone())
                .set_tx_fee_cap(ctx.config().rpc.rpc_tx_fee_cap)
                .with_max_tx_gas_limit(args.max_tx_gas_limit)
                .with_minimum_priority_fee(args.minimum_priority_fee)
                .with_additional_tasks(args.additional_validation_tasks)
                .build_with_tasks(ctx.task_executor().clone(), blob_store.clone());
        let pool = TxPoolBuilder::new(ctx)
            .with_validator(validator)
            .build_and_spawn_maintenance_task(blob_store, config)?;
        info!(target: "reth::cli", "Transaction pool initialized");
        Ok(pool)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{SignableTransaction, TxLegacy};
    use alloy_primitives::{Address, Signature, U256};
    use reth_ethereum::{
        pool::{
            CoinbaseTipOrdering, EthPooledTransaction, Pool, TransactionOrigin, TransactionPool,
            TransactionPoolExt, TransactionValidationOutcome, TransactionValidator,
            validate::ValidTransaction,
        },
        primitives::Recovered,
        provider::ChangedAccount,
    };

    /// Validates everything against a state in which all nonces are 0.
    #[derive(Debug)]
    struct OutdatedValidator;

    impl TransactionValidator for OutdatedValidator {
        type Transaction = EthPooledTransaction;
        type Block = reth_ethereum::Block;

        async fn validate_transaction(
            &self,
            _: TransactionOrigin,
            transaction: EthPooledTransaction,
        ) -> TransactionValidationOutcome<EthPooledTransaction> {
            TransactionValidationOutcome::Valid {
                balance: U256::MAX,
                state_nonce: 0,
                bytecode_hash: None,
                transaction: ValidTransaction::Valid(transaction),
                propagate: true,
                authorities: None,
            }
        }
    }

    /// Whether the sender's second transaction can be proposed if the first one is executed while
    /// the second is being validated.
    async fn is_executable(config: PoolConfig) -> bool {
        let sender = Address::repeat_byte(1);
        let pool = Pool::new(
            OutdatedValidator,
            CoinbaseTipOrdering::default(),
            InMemoryBlobStore::default(),
            config,
        );
        let tx = |nonce| {
            let tx = TxLegacy {
                nonce,
                gas_price: 1_000_000_000,
                gas_limit: 21_000,
                ..Default::default()
            };
            let tx = TransactionSigned::from(tx.into_signed(Signature::test_signature()));
            EthPooledTransaction::new(Recovered::new_unchecked(tx, sender), 100)
        };
        let add = |nonce| pool.add_transaction(TransactionOrigin::Local, tx(nonce));
        add(0).await.unwrap();
        pool.update_accounts(vec![ChangedAccount {
            address: sender,
            nonce: 1,
            balance: U256::MAX,
        }]);
        assert_eq!(pool.best_transactions().count(), 0);
        add(1).await.unwrap();
        pool.best_transactions().count() == 1
    }

    #[tokio::test]
    async fn transactions_validated_against_outdated_state_do_not_get_stuck() {
        assert!(is_executable(configure(PoolConfig::default())).await);
        // If this fails, reth fixed the problem and this module may not be needed any more.
        assert!(!is_executable(PoolConfig::default()).await);
    }
}
