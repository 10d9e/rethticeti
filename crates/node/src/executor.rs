//! Turns consensus commits into EVM blocks.
//!
//! Every node derives the blocks independently. Block contents must therefore depend on nothing
//! but the commit and the parent block: no clocks, no pool, no local configuration.

use crate::{
    config::ChainConfig,
    cursor::CommitCursor,
    epoch::{Epoch, Epochs},
    service::Progress,
    validators::VALIDATOR_SET_ADDRESS,
};
use alloy_consensus::BlockHeader as _;
use alloy_eips::eip2718::{Decodable2718, Encodable2718};
use alloy_primitives::{B256, Bytes, U256, keccak256};
use eyre::{WrapErr, bail, ensure, eyre};
use mysticeti_consensus::{AuthorityIndex, CommittedSubDag, DagStore, StateTally, StateVote};
use rayon::prelude::*;
use reth_ethereum::{
    EthPrimitives, TransactionSigned,
    consensus::validation::MAX_RLP_BLOCK_SIZE,
    evm::primitives::{
        ConfigureEvm, NextBlockEnvAttributes,
        cached::CachedReads,
        database::StateProviderDatabase,
        execute::{BlockBuilder, BlockExecutionError, BlockValidationError},
    },
    node::{EthEngineTypes, api::ConsensusEngineHandle},
    primitives::{Block as _, Recovered, SealedBlock, SealedHeader, SignedTransaction},
    provider::{BlockReaderIdExt, ProviderError},
    rpc::types::engine::{ForkchoiceState, PayloadStatusEnum},
    storage::{StateProvider, StateProviderFactory},
};
use reth_payload_primitives::PayloadTypes;
use std::{sync::Arc, time::Instant};
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

type Block = reth_ethereum::Block;

/// Leaves room for the header and the transaction list's own encoding.
const MAX_BLOCK_TRANSACTION_BYTES: usize = MAX_RLP_BLOCK_SIZE - 64 * 1024;

/// What came out of executing commits so far.
#[derive(Clone, Debug, Default)]
pub(crate) struct ExecutionStatus {
    /// Index of the last commit that was executed completely.
    pub(crate) commit: u64,
    /// EVM block number and hash after `commit`. The hash covers the state root, the receipts
    /// and, through the parent hash, all earlier blocks. `None` until something was executed
    /// since startup.
    pub(crate) state: Option<StateVote>,
    /// Highest block that a quorum has the same hash for.
    pub(crate) attested: Option<u64>,
    /// Validators with a different state.
    pub(crate) contradicting: Vec<AuthorityIndex>,
}

/// Channels that connect the executor to the consensus service.
pub(crate) struct ExecutorChannels {
    /// Tells the consensus service to enter a new epoch.
    pub(crate) epoch_started: mpsc::UnboundedSender<Arc<Epoch>>,
    pub(crate) committed: watch::Receiver<Progress>,
    /// Updated after each executed commit.
    pub(crate) executed: watch::Sender<ExecutionStatus>,
}

/// Executes commits in order and makes the resulting blocks canonical.
pub(crate) struct CommitExecutor<Provider, Evm> {
    provider: Provider,
    evm_config: Evm,
    engine: ConsensusEngineHandle<EthEngineTypes>,
    config: ChainConfig,
    epochs: Epochs,
    epoch: Arc<Epoch>,
    channels: ExecutorChannels,
    /// Only counts votes of the current epoch.
    tally: StateTally,
    /// Highest attested block in any epoch.
    attested: Option<u64>,
    /// Votes in commits up to this one do not count.
    ignore_votes_until: u64,
    /// Hash of the highest attested block, zero if unknown.
    finalized: B256,
}

impl<Provider, Evm> CommitExecutor<Provider, Evm>
where
    Provider: StateProviderFactory
        + BlockReaderIdExt<Header = alloy_consensus::Header>
        + Send
        + Sync
        + 'static,
    Evm: ConfigureEvm<Primitives = EthPrimitives, NextBlockEnvCtx = NextBlockEnvAttributes>
        + 'static,
{
    pub(crate) fn new(
        provider: Provider,
        evm_config: Evm,
        engine: ConsensusEngineHandle<EthEngineTypes>,
        config: ChainConfig,
        epochs: Epochs,
        channels: ExecutorChannels,
    ) -> Self {
        let epoch = epochs.current();
        Self {
            tally: StateTally::new(epoch.committee.clone()),
            attested: None,
            epochs,
            epoch,
            provider,
            evm_config,
            engine,
            config,
            channels,
            ignore_votes_until: 0,
            finalized: B256::ZERO,
        }
    }

    /// Does not count votes in commits up to `index`.
    pub(crate) const fn ignore_votes_until(mut self, index: u64) -> Self {
        self.ignore_votes_until = index;
        self
    }

    /// Runs until the consensus service goes away, execution fails or its results turn out to be
    /// different from those of the validators.
    pub(crate) async fn run(mut self) -> eyre::Result<()> {
        let mut head = self
            .provider
            .latest_header()?
            .ok_or_else(|| eyre!("no genesis block"))?;
        let mut cursor = self.resume_point(&head)?;
        info!(target: "mysticeti::exec", block = head.number(), ?cursor, "Resuming execution");
        // Tells reth that it is in sync, which enables transaction gossip among others.
        self.make_canonical(head.hash()).await?;

        let mut next_index = cursor.commit.max(1);
        // If the consensus database was lost, consensus starts over behind the EVM state. Commits
        // up to that point must not count as backlog, or sync would wait for us forever.
        self.channels
            .executed
            .send_modify(|status| status.commit = next_index - 1);
        loop {
            let committed = *self.channels.committed.borrow_and_update();
            while committed.epoch == self.epoch.number && next_index <= committed.commit {
                let commit = self
                    .epoch
                    .store
                    .sub_dag(next_index)?
                    .ok_or_else(|| eyre!("commit {next_index} is missing"))?;
                if commit.record.index == cursor.commit {
                    // The execution state ends within or right after this commit. Make sure that
                    // it really is the same one.
                    ensure!(
                        head.parent_beacon_block_root() == Some(commit.digest),
                        "EVM block {} was derived from a different commit {next_index} than the \
                         one in the consensus database; the databases do not belong together",
                        head.number()
                    );
                }
                if self.count_votes(&commit)? {
                    self.make_canonical(head.hash()).await?;
                }
                self.execute(&commit, &mut head, &mut cursor).await?;
                self.channels.executed.send_replace(ExecutionStatus {
                    commit: next_index,
                    state: Some(StateVote {
                        height: head.number(),
                        digest: head.hash(),
                    }),
                    attested: self.attested,
                    contradicting: self
                        .tally
                        .contradicting()
                        .map(|(author, _)| author)
                        .collect(),
                });
                next_index += 1;
                // Commits after this one are void if it changed the validators.
                self.start_next_epoch(&head)?;
            }
            if self.channels.committed.changed().await.is_err() {
                return Ok(());
            }
        }
    }

    /// Compares the votes in `commit` with the local state. Must be called before executing it.
    /// Returns whether more blocks are attested than before.
    fn count_votes(&mut self, commit: &CommittedSubDag) -> eyre::Result<bool> {
        if commit.record.index <= self.ignore_votes_until {
            return Ok(false);
        }
        let known: Vec<_> = self
            .tally
            .contradicting()
            .map(|(author, _)| author)
            .collect();
        self.tally
            .add_commit(commit, |height| self.provider.block_hash(height))?;
        for (author, vote) in self.tally.contradicting() {
            if !known.contains(&author) {
                warn!(
                    target: "mysticeti::exec",
                    validator = author, block = vote.height, theirs = %vote.digest,
                    ours = ?self.provider.block_hash(vote.height)?,
                    "Validator has a different EVM state"
                );
            }
        }
        self.tally.check().wrap_err_with(|| {
            format!(
                "refusing to execute commit {}, because this node's EVM state differs from that \
                 of too many validators. Make sure that it runs the same version with the same \
                 genesis file. If only this node is affected, delete all of its data except for \
                 the mysticeti directory to execute the chain again. Otherwise see 'Diverging validators' in \
                 the README",
                commit.record.index
            )
        })?;

        let Some(height) = self
            .tally
            .attested()
            .filter(|height| Some(*height) > self.attested)
        else {
            return Ok(false);
        };
        self.attested = Some(height);
        self.finalized = self
            .provider
            .block_hash(height)?
            .ok_or_else(|| eyre!("attested block {height} is missing"))?;
        Ok(true)
    }

    fn start_next_epoch(&mut self, head: &SealedHeader) -> eyre::Result<()> {
        let state = self.provider.state_by_block_hash(head.hash())?;
        let next = self.epochs.advance(head.header(), |slot| {
            Ok(validator_storage(state.as_ref(), slot)?)
        })?;
        if let Some(epoch) = next {
            info!(
                target: "mysticeti::exec",
                epoch = epoch.number, validators = epoch.validators.len(),
                first_commit = epoch.committee.first_commit(), "Validator set changed"
            );
            self.tally = StateTally::new(epoch.committee.clone());
            self.epoch = epoch.clone();
            // Fails if the node is shutting down.
            let _ = self.channels.epoch_started.send(epoch);
        }
        Ok(())
    }

    fn resume_point(&self, head: &SealedHeader) -> eyre::Result<CommitCursor> {
        if head.number() == 0 {
            return Ok(CommitCursor::default());
        }
        CommitCursor::decode(head.extra_data())
            .ok_or_else(|| eyre!("block {} was not created by this chain", head.number()))
    }

    /// Executes whatever part of `commit` lies behind `cursor`.
    async fn execute(
        &self,
        commit: &CommittedSubDag,
        head: &mut SealedHeader,
        cursor: &mut CommitCursor,
    ) -> eyre::Result<()> {
        let transactions = decode_transactions(commit.transactions());
        let resuming = commit.record.index == cursor.commit;
        let mut next = if resuming {
            cursor.next_transaction as usize
        } else {
            0
        };
        // Commits without executable transactions only result in a block now and then.
        let mut allow_empty = !resuming
            && commit.record.timestamp_ms / 1000
                >= head.timestamp() + self.config.empty_block_interval_secs;
        while next < transactions.len() || allow_empty {
            let started = Instant::now();
            let Some((block, end)) = self
                .build_block(commit, &transactions, next, head, allow_empty)
                .wrap_err_with(|| format!("failed to execute commit {}", commit.record.index))?
            else {
                break;
            };
            next = end;
            allow_empty = false;
            *cursor = CommitCursor {
                commit: commit.record.index,
                next_transaction: end as u32,
            };
            *head = block.clone_sealed_header();
            let (txs, gas) = (block.body().transactions.len(), block.gas_used());

            self.submit(block).await?;
            self.make_canonical(head.hash()).await?;
            debug!(
                target: "mysticeti::exec",
                number = head.number(), hash = %head.hash(), commit = commit.record.index,
                txs, gas, elapsed = ?started.elapsed(), "Executed block"
            );
        }
        Ok(())
    }

    /// Builds a block from as many of `transactions[start..]` as fit. Invalid transactions are
    /// skipped. Returns the block and the index of the first unprocessed transaction, or `None`
    /// if there was nothing valid left and the block may not be empty.
    fn build_block(
        &self,
        commit: &CommittedSubDag,
        transactions: &[Option<Recovered<TransactionSigned>>],
        start: usize,
        parent: &SealedHeader,
        allow_empty: bool,
    ) -> eyre::Result<Option<(SealedBlock<Block>, usize)>> {
        let record = &commit.record;
        let state = self.provider.state_by_block_hash(parent.hash())?;
        let mut cached_reads = CachedReads::default();
        let db = cached_reads.as_db_mut(StateProviderDatabase::new(
            state.as_ref().into_evm_state_provider(),
        ));
        let attributes = NextBlockEnvAttributes {
            timestamp: (record.timestamp_ms / 1000).max(parent.timestamp()),
            suggested_fee_recipient: self.epoch.fee_recipient(record.leader.author),
            // Not biasable by a single validator beyond withholding its own leader block.
            prev_randao: keccak256([b"randao".as_slice(), commit.digest.as_slice()].concat()),
            gas_limit: parent.gas_limit(),
            parent_beacon_block_root: Some(commit.digest),
            withdrawals: Some(Default::default()),
            extra_data: Bytes::new(),
            slot_number: None,
        };
        let mut builder = self
            .evm_config
            .builder_for_next_block(db, parent, attributes)
            .map_err(|err| eyre!("invalid block environment: {err}"))?;
        builder.apply_pre_execution_changes()?;

        let mut included = 0;
        let mut bytes = 0;
        let mut end = start;
        for tx in &transactions[start..] {
            if let Some(tx) = tx {
                let size = tx.encode_2718_len();
                if included > 0 && bytes + size > MAX_BLOCK_TRANSACTION_BYTES {
                    break;
                }
                match builder.execute_transaction(tx.clone()) {
                    Ok(_) => {
                        included += 1;
                        bytes += size;
                    }
                    Err(BlockExecutionError::Validation(
                        BlockValidationError::TransactionGasLimitMoreThanAvailableBlockGas {
                            ..
                        },
                    )) if included > 0 => break,
                    // Invalid on every node, including transactions that would not even fit into
                    // an empty block. Any other error may be a local problem, such as a failing
                    // disk. Skipping the transaction would then fork this node off.
                    Err(BlockExecutionError::Validation(
                        err @ (BlockValidationError::InvalidTx { .. }
                        | BlockValidationError::TransactionGasLimitMoreThanAvailableBlockGas {
                            ..
                        }),
                    )) => {
                        debug!(target: "mysticeti::exec", hash = %tx.tx_hash(), %err, "Skipped invalid transaction");
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            end += 1;
        }
        if included == 0 && !allow_empty {
            return Ok(None);
        }

        let outcome = builder.finish(state.as_ref(), None)?;
        let (mut block, _) = outcome.block.split();
        // Only known after execution. The EVM cannot observe `extraData`, so setting it now does
        // not invalidate the results.
        block.header.extra_data = CommitCursor {
            commit: record.index,
            next_transaction: end as u32,
        }
        .encode();
        Ok(Some((block.seal_slow(), end)))
    }

    /// Hands a block to reth's engine, which validates and executes it like any other payload.
    async fn submit(&self, block: SealedBlock<Block>) -> eyre::Result<()> {
        let number = block.number();
        let payload = <EthEngineTypes>::block_to_payload(block, None);
        let status = self.engine.new_payload(payload).await?;
        match status.status {
            PayloadStatusEnum::Valid => Ok(()),
            other => bail!("engine did not accept block {number}: {other:?}"),
        }
    }

    /// Commits are never reverted, so the head is always safe. It counts as finalized once a
    /// quorum has confirmed the result of executing it.
    async fn make_canonical(&self, hash: B256) -> eyre::Result<()> {
        let state = ForkchoiceState {
            head_block_hash: hash,
            safe_block_hash: hash,
            finalized_block_hash: self.finalized,
        };
        let updated = self.engine.fork_choice_updated(state, None).await?;
        ensure!(
            updated.is_valid(),
            "engine rejected fork choice {hash}: {updated:?}"
        );
        Ok(())
    }
}

/// Reads a storage slot of the validator contract.
pub(crate) fn validator_storage(
    state: &dyn StateProvider,
    slot: B256,
) -> Result<U256, ProviderError> {
    Ok(state
        .storage(VALIDATOR_SET_ADDRESS, slot)?
        .unwrap_or_default())
}

/// Decodes transactions and recovers their senders. Undecodable ones and blob transactions become
/// `None`, keeping the positions of the others.
fn decode_transactions<'a>(
    transactions: impl Iterator<Item = &'a Bytes>,
) -> Vec<Option<Recovered<TransactionSigned>>> {
    let raw: Vec<_> = transactions.collect();
    raw.into_par_iter()
        .map(|bytes| {
            let tx = TransactionSigned::decode_2718_exact(bytes).ok()?;
            if tx.is_eip4844() {
                return None;
            }
            SignedTransaction::try_into_recovered(tx).ok()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{SignableTransaction, TxEip4844, TxLegacy};
    use alloy_primitives::Signature;

    /// A Byzantine validator can put arbitrary bytes into its blocks. They must not shift the
    /// positions of other transactions, because positions are part of the commit cursor.
    #[test]
    fn unusable_transactions_keep_their_position() {
        let legacy = TxLegacy {
            gas_limit: 21_000,
            ..Default::default()
        };
        let valid =
            TransactionSigned::from(legacy.clone().into_signed(Signature::test_signature()));
        let blob = TxEip4844 {
            blob_versioned_hashes: vec![B256::ZERO],
            ..Default::default()
        };
        let blob = TransactionSigned::from(blob.into_signed(Signature::test_signature()));
        let bad_signature = Signature::new(Default::default(), Default::default(), false);
        let unrecoverable = TransactionSigned::from(legacy.into_signed(bad_signature));

        let encoded = |tx: &TransactionSigned| Bytes::from(tx.encoded_2718());
        let mut trailing = valid.encoded_2718();
        trailing.push(0);
        let raw = [
            Bytes::new(),
            Bytes::from_static(b"garbage"),
            encoded(&blob),
            encoded(&unrecoverable),
            trailing.into(),
            encoded(&valid),
        ];
        let decoded = decode_transactions(raw.iter());
        assert_eq!(decoded.len(), raw.len());
        assert!(decoded[..5].iter().all(Option::is_none));
        assert_eq!(decoded[5].as_ref().unwrap().tx_hash(), valid.tx_hash());
    }
}
