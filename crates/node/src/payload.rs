//! Selects transactions from reth's pool for new DAG blocks.

use crate::executor::ExecutionStatus;
use alloy_eips::eip2718::Encodable2718;
use alloy_primitives::{Address, Bytes, TxHash, keccak256};
use mysticeti_consensus::{
    AuthorityIndex, CommittedSubDag, PayloadSource, ProtocolParams, Round, StateVote, VerifiedBlock,
};
use reth_ethereum::pool::{PoolTransaction, TransactionPool, ValidPoolTransaction};
use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};
use tokio::sync::watch;

/// How long to wait for the validator that a transaction was submitted to. Longer than it takes until
/// its block arrives, even across continents.
const ASSIGNED_AFTER: Duration = Duration::from_millis(300);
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
/// Transactions reach all validators through gossip, but ideally only one of them proposes each. The
/// validator that a transaction was submitted to does so at once. If it was submitted to an
/// observer, the validator that its sender is assigned to follows after [`ASSIGNED_AFTER`], and in
/// case that one is down, the others take turns after [`TAKEOVER_AFTER`]. Nobody proposes what is
/// already in a block of somebody else.
pub(crate) struct PoolPayload<Pool> {
    pub(crate) pool: Pool,
    pub(crate) authority: AuthorityIndex,
    pub(crate) committee_size: u64,
    pub(crate) params: ProtocolParams,
    pub(crate) executed: watch::Receiver<ExecutionStatus>,
    in_flight: InFlight,
}

/// Transactions in recent DAG blocks of all validators.
#[derive(Default)]
struct InFlight {
    /// The round of the last block that a transaction was in.
    proposed: HashMap<TxHash, Round>,
    /// Transactions of committed blocks by commit index.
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

    /// Whether it is up to us to propose a transaction that was submitted to another node `age`
    /// ago.
    fn is_responsible(&self, sender: &Address, round: Round, age: Duration) -> bool {
        if age < ASSIGNED_AFTER {
            return false;
        }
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

    fn add(&mut self, round: Round, transactions: &[Bytes]) {
        // The hash of an EIP-2718 transaction is the hash of its encoding.
        let hashes = transactions.iter().map(keccak256);
        self.proposed.extend(hashes.map(|hash| (hash, round)));
    }

    fn on_commit(&mut self, commit: &CommittedSubDag) {
        self.last_commit = commit.record.index;
        let transactions: Vec<_> = commit.transactions().map(keccak256).collect();
        if !transactions.is_empty() {
            self.committed.push_back((self.last_commit, transactions));
        }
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

    fn on_accepted(&mut self, blocks: &[VerifiedBlock]) {
        for block in blocks {
            self.in_flight.add(block.round, &block.transactions);
        }
    }

    fn on_commit(&mut self, commit: &CommittedSubDag) {
        self.in_flight.on_commit(commit);
        // Also needed while we do not propose anything, for example during sync.
        let executed = self.executed.borrow().commit;
        self.in_flight
            .release(commit.record.leader.round, executed, self.params.gc_depth);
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

    fn on_accepted(&mut self, blocks: &[VerifiedBlock]) {
        if let Self::Validator(payload) = self {
            payload.on_accepted(blocks);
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
            assert!(all.len() <= 1);
            all.first().copied()
        };
        for byte in 0..32 {
            let sender = Address::repeat_byte(byte);
            // The validator it was submitted to goes first.
            assert_eq!(responsible(&sender, 0, Duration::ZERO), None);
            let primary = responsible(&sender, 0, ASSIGNED_AFTER);
            assert!(primary.is_some());
            assert_eq!(primary, responsible(&sender, 1000, ASSIGNED_AFTER));
            // Every validator gets its turn once the primary has had enough time.
            let mut turns: Vec<_> = (0..4)
                .map(|turn| responsible(&sender, turn * TAKEOVER_ROUNDS, TAKEOVER_AFTER))
                .collect();
            turns.sort_unstable();
            assert_eq!(turns, [0, 1, 2, 3].map(Some));
        }
    }

    #[test]
    fn transactions_in_blocks_of_others_are_in_flight() {
        let tx = Bytes::from_static(b"tx");
        let mut in_flight = InFlight::default();
        in_flight.add(10, std::slice::from_ref(&tx));
        assert!(in_flight.proposed.contains_key(&keccak256(&tx)));
        // In a newer block, too, so it can still be committed.
        in_flight.add(100, std::slice::from_ref(&tx));
        in_flight.release(150, 0, 64);
        assert!(in_flight.proposed.contains_key(&keccak256(&tx)));
        in_flight.release(300, 0, 64);
        assert!(in_flight.proposed.is_empty());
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
