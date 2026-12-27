//! Selects transactions from reth's pool for new DAG blocks.

use crate::executor::ExecutionStatus;
use alloy_eips::eip2718::Encodable2718;
use alloy_primitives::{Address, Bytes, TxHash, keccak256};
use mysticeti_consensus::{
    AuthorityIndex, CommittedSubDag, PayloadSource, ProtocolParams, Round, StateVote,
};
use reth_ethereum::pool::{PoolTransaction, TransactionPool, ValidPoolTransaction};
use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};
use tokio::sync::watch;

/// How long the validators responsible for a transaction get before others take over.
const TAKEOVER_AFTER: Duration = Duration::from_secs(2);
/// Number of rounds until responsibility moves on to the next validator.
const TAKEOVER_ROUNDS: Round = 16;
/// Propose empty blocks if execution is this many commits behind consensus.
const MAX_EXECUTION_BACKLOG: u64 = 128;
/// Commits to wait before proposing a transaction again that was committed but is still in the
/// pool. The pool lags slightly behind execution.
const REPROPOSE_AFTER_COMMITS: u64 = 4;

/// [`PayloadSource`] backed by the transaction pool.
///
/// Transactions reach all validators through gossip. To avoid that all of them propose the same
/// ones, a validator only proposes transactions that were submitted to it directly or whose
/// sender is assigned to it. Everything else is a fallback in case those validators are down.
pub(crate) struct PoolPayload<Pool> {
    pub(crate) pool: Pool,
    pub(crate) authority: AuthorityIndex,
    pub(crate) committee_size: u64,
    pub(crate) params: ProtocolParams,
    pub(crate) executed: watch::Receiver<ExecutionStatus>,
    in_flight: InFlight,
}

/// Transactions in our own recent blocks.
#[derive(Default)]
struct InFlight {
    proposed: HashMap<TxHash, Round>,
    /// Transactions of our committed blocks by commit index.
    committed: VecDeque<(u64, Vec<TxHash>)>,
    last_commit: u64,
}

impl<Pool> PoolPayload<Pool> {
    pub(crate) fn new(
        pool: Pool,
        authority: AuthorityIndex,
        committee_size: usize,
        params: ProtocolParams,
        executed: watch::Receiver<ExecutionStatus>,
    ) -> Self {
        let committee_size = committee_size as u64;
        Self {
            pool,
            authority,
            committee_size,
            params,
            executed,
            in_flight: Default::default(),
        }
    }

    fn is_responsible(&self, sender: &Address, round: Round, age: Duration) -> bool {
        let primary = u64::from_be_bytes(keccak256(sender)[..8].try_into().expect("8 bytes"));
        let shift = if age < TAKEOVER_AFTER {
            0
        } else {
            round / TAKEOVER_ROUNDS
        };
        primary.wrapping_add(shift) % self.committee_size == u64::from(self.authority)
    }

    fn should_propose<T: PoolTransaction>(
        &self,
        tx: &ValidPoolTransaction<T>,
        round: Round,
    ) -> bool {
        !tx.is_eip4844()
            && !self.in_flight.proposed.contains_key(tx.hash())
            && (tx.origin.is_local()
                || self.is_responsible(tx.sender_ref(), round, tx.timestamp.elapsed()))
    }
}

impl InFlight {
    /// Allows transactions to be proposed again if they were not executed even though the block
    /// they were in was committed, or if that block can no longer be committed.
    fn release(&mut self, round: Round, executed: u64, gc_depth: Round) {
        while let Some((commit, _)) = self.committed.front()
            && commit + REPROPOSE_AFTER_COMMITS <= executed
        {
            let (_, hashes) = self.committed.pop_front().expect("front exists");
            for hash in hashes {
                self.proposed.remove(&hash);
            }
        }
        self.proposed
            .retain(|_, proposed| *proposed + 2 * gc_depth > round);
    }
}

impl<Pool: TransactionPool> PayloadSource for PoolPayload<Pool>
where
    Pool::Transaction: PoolTransaction<Consensus: Encodable2718>,
{
    fn select(&mut self, round: Round) -> Vec<Bytes> {
        let executed = self.executed.borrow().commit;
        self.in_flight
            .release(round, executed, self.params.gc_depth);
        if self.in_flight.last_commit > executed + MAX_EXECUTION_BACKLOG {
            return Vec::new();
        }

        let mut transactions = Vec::new();
        let mut bytes = 0;
        // Yields the transactions of a sender in nonce order.
        let mut best = self.pool.best_transactions();
        best.no_updates();
        for tx in best {
            if transactions.len() == self.params.max_block_transactions {
                break;
            }
            if !self.should_propose(&tx, round) {
                continue;
            }
            let encoded: Bytes = tx.transaction.clone_into_consensus().encoded_2718().into();
            if bytes + encoded.len() > self.params.max_block_bytes {
                break;
            }
            bytes += encoded.len();
            transactions.push(encoded);
            self.in_flight.proposed.insert(*tx.hash(), round);
        }
        transactions
    }

    fn state_vote(&mut self) -> Option<StateVote> {
        self.executed.borrow().state
    }

    fn on_commit(&mut self, commit: &CommittedSubDag) {
        self.in_flight.last_commit = commit.record.index;
        let hashes: Vec<_> = commit
            .blocks
            .iter()
            .filter(|block| block.author == self.authority)
            // The hash of an EIP-2718 transaction is the hash of its encoding.
            .flat_map(|block| block.transactions.iter().map(keccak256))
            .collect();
        if !hashes.is_empty() {
            self.in_flight
                .committed
                .push_back((commit.record.index, hashes));
        }
    }
}

/// Payload of validators and observers.
pub(crate) enum NodePayload<P> {
    Validator(P),
    Observer,
}

impl<P: PayloadSource> PayloadSource for NodePayload<P> {
    fn select(&mut self, round: Round) -> Vec<Bytes> {
        match self {
            Self::Validator(payload) => payload.select(round),
            Self::Observer => Vec::new(),
        }
    }

    fn state_vote(&mut self) -> Option<StateVote> {
        match self {
            Self::Validator(payload) => payload.state_vote(),
            Self::Observer => None,
        }
    }

    fn on_commit(&mut self, commit: &CommittedSubDag) {
        if let Self::Validator(payload) = self {
            payload.on_commit(commit);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exactly_one_validator_is_responsible_until_takeover() {
        let payloads: Vec<_> = (0..4)
            .map(|authority| {
                let (_, executed) = watch::channel(ExecutionStatus::default());
                PoolPayload::new((), authority, 4, ProtocolParams::default(), executed)
            })
            .collect();
        let responsible = |sender: &Address, round, age| {
            let all: Vec<_> = payloads
                .iter()
                .filter(|payload| payload.is_responsible(sender, round, age))
                .map(|payload| payload.authority)
                .collect();
            assert_eq!(all.len(), 1);
            all[0]
        };
        for byte in 0..32 {
            let sender = Address::repeat_byte(byte);
            let primary = responsible(&sender, 0, Duration::ZERO);
            assert_eq!(primary, responsible(&sender, 1000, Duration::ZERO));
            // Every validator gets its turn once the primary has had enough time.
            let mut turns: Vec<_> = (0..4)
                .map(|turn| responsible(&sender, turn * TAKEOVER_ROUNDS, TAKEOVER_AFTER))
                .collect();
            turns.sort_unstable();
            assert_eq!(turns, [0, 1, 2, 3]);
        }
    }

    #[test]
    fn in_flight_transactions_are_released() {
        let hash = TxHash::repeat_byte;
        let mut in_flight = InFlight::default();
        in_flight
            .proposed
            .extend([(hash(1), 10), (hash(2), 10), (hash(3), 100)]);
        in_flight.committed.push_back((7, vec![hash(1)]));

        in_flight.release(20, 7 + REPROPOSE_AFTER_COMMITS - 1, 64);
        assert_eq!(in_flight.proposed.len(), 3);
        in_flight.release(20, 7 + REPROPOSE_AFTER_COMMITS, 64);
        assert!(!in_flight.proposed.contains_key(&hash(1)));
        // Far behind the garbage collection depth the block cannot be committed anymore.
        in_flight.release(10 + 128, 20, 64);
        assert_eq!(in_flight.proposed.keys().collect::<Vec<_>>(), [&hash(3)]);
    }
}
