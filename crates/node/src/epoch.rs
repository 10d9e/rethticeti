//! Epochs: the periods between two changes of the validator set.
//!
//! Each epoch is a separate run of the consensus protocol with its own DAG and database. An epoch
//! ends with the first commit whose execution results in a new version of the validator set. All
//! nodes execute the same commits, so they agree on which one that is. Whatever the old validators
//! committed after it is void; its transactions are still in the pool and get proposed again.
//!
//! Which epoch a node is in follows from its EVM state alone. There is nothing to keep in sync.

use crate::{
    config::{ChainConfig, GenesisValidator},
    cursor::CommitCursor,
    validators::{ValidatorSetVersion, read_set, read_version},
};
use alloy_consensus::BlockHeader;
use alloy_primitives::{Address, B256, U256};
use eyre::{OptionExt, WrapErr};
use mysticeti_consensus::{
    AuthorityIndex, CommitRecord, Committee, DagStore, RedbStore, StoreError,
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, PoisonError, RwLock},
};
use tracing::error;

/// A run of the consensus protocol with a fixed validator set.
pub(crate) struct Epoch {
    /// Version of the validator set. Skips versions that never took effect.
    pub(crate) number: u64,
    pub(crate) committee: Arc<Committee>,
    pub(crate) validators: Vec<GenesisValidator>,
    pub(crate) store: Arc<RedbStore>,
}

impl Epoch {
    pub(crate) fn fee_recipient(&self, authority: AuthorityIndex) -> Address {
        self.validators[authority as usize].fee_recipient
    }
}

/// A validator set that is ready to take over.
struct NextEpoch {
    number: u64,
    committee: Committee,
    validators: Vec<GenesisValidator>,
}

/// The current epoch and those before it, whose blocks are kept for nodes that sync.
#[derive(Clone)]
pub(crate) struct Epochs {
    dir: PathBuf,
    config: ChainConfig,
    epochs: Arc<RwLock<BTreeMap<u64, Arc<Epoch>>>>,
}

impl Epochs {
    /// Determines the epoch in which to continue and opens all databases up to there.
    ///
    /// `head` is the last executed block, `storage` the validator contract's storage after it and
    /// `header` returns earlier headers.
    pub(crate) fn restore<H: BlockHeader>(
        dir: PathBuf,
        config: ChainConfig,
        head: &H,
        mut storage: impl FnMut(B256) -> eyre::Result<U256>,
        mut header: impl FnMut(u64) -> eyre::Result<H>,
    ) -> eyre::Result<Self> {
        std::fs::create_dir_all(&dir)
            .wrap_err_with(|| format!("cannot create {}", dir.display()))?;
        let this = Self {
            dir,
            config,
            epochs: Default::default(),
        };
        let head_commit = commit_of(head)?.0;

        // By commit, so that only the last one of several versions in the same commit remains.
        let mut started = BTreeMap::new();
        for number in 0..=read_version(&mut storage)? {
            let set = read_set(number, &mut storage)?;
            let (commit, digest) = commit_of(&header(set.approved_in)?)?;
            // The last commit of an epoch may span several blocks. Unless there is a block of a
            // later commit, it is not certain that it was executed completely. The executor
            // finishes it first and starts the next epoch then.
            if number > 0 && commit >= head_commit {
                break;
            }
            if let Some(next) = this.prepare(number, set, commit, digest) {
                started.insert(commit, next);
            }
        }
        for next in started.into_values() {
            this.start(next)?;
        }
        this.epochs
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .last_key_value()
            .ok_or_eyre("the genesis validator set is unusable")?;
        Ok(this)
    }

    /// Starts a new epoch if execution of a commit resulted in a new validator set. `head` is the
    /// last block of the commit.
    pub(crate) fn advance<H: BlockHeader>(
        &self,
        head: &H,
        mut storage: impl FnMut(B256) -> eyre::Result<U256>,
    ) -> eyre::Result<Option<Arc<Epoch>>> {
        let current = self.current().number;
        let newest = read_version(&mut storage)?;
        let (commit, digest) = commit_of(head)?;
        for number in (current + 1..=newest).rev() {
            let set = read_set(number, &mut storage)?;
            if let Some(next) = self.prepare(number, set, commit, digest) {
                return self.start(next).map(Some);
            }
        }
        Ok(None)
    }

    /// Returns `None` if consensus cannot use the set. The contract rules out almost everything,
    /// but it cannot tell whether a public key is valid. The previous validators then continue
    /// until the operators in the unusable set voted for another one.
    fn prepare(
        &self,
        number: u64,
        set: ValidatorSetVersion,
        commit: u64,
        digest: B256,
    ) -> Option<NextEpoch> {
        match self.config.committee(number, &set.validators, digest) {
            Ok(committee) => Some(NextEpoch {
                number,
                committee: committee.starting_at(commit + 1),
                validators: set.validators,
            }),
            Err(err) => {
                error!(target: "mysticeti", version = number, "Ignoring unusable validator set: {err:#}");
                None
            }
        }
    }

    fn start(&self, next: NextEpoch) -> eyre::Result<Arc<Epoch>> {
        let path = self.dir.join(format!("epoch-{}.redb", next.number));
        let store = RedbStore::open(&path, next.committee.id())
            .wrap_err_with(|| format!("cannot open consensus database {}", path.display()))?;
        let epoch = Arc::new(Epoch {
            number: next.number,
            committee: Arc::new(next.committee),
            validators: next.validators,
            store: Arc::new(store),
        });
        self.epochs
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(epoch.number, epoch.clone());
        Ok(epoch)
    }

    pub(crate) fn current(&self) -> Arc<Epoch> {
        let epochs = self.epochs.read().unwrap_or_else(PoisonError::into_inner);
        let (_, epoch) = epochs.last_key_value().expect("never empty");
        epoch.clone()
    }

    pub(crate) fn get(&self, number: u64) -> Option<Arc<Epoch>> {
        let epochs = self.epochs.read().unwrap_or_else(PoisonError::into_inner);
        epochs.get(&number).cloned()
    }

    /// Looks up a commit in the epoch it belongs to.
    pub(crate) fn commit(&self, index: u64) -> Result<Option<CommitRecord>, StoreError> {
        let epochs = self.epochs.read().unwrap_or_else(PoisonError::into_inner);
        let epoch = epochs
            .values()
            .rfind(|epoch| epoch.committee.first_commit() <= index)
            .cloned();
        drop(epochs);
        epoch.map_or(Ok(None), |epoch| epoch.store.commit(index))
    }
}

/// Index and digest of the commit that a block belongs to.
fn commit_of<H: BlockHeader>(header: &H) -> eyre::Result<(u64, B256)> {
    if header.number() == 0 {
        return Ok((0, B256::ZERO));
    }
    let cursor = CommitCursor::decode(header.extra_data());
    let digest = header.parent_beacon_block_root();
    cursor
        .zip(digest)
        .map(|(cursor, digest)| (cursor.commit, digest))
        .ok_or_eyre("block was not created by this chain")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::tests::config, validators::VALIDATOR_SET_ADDRESS};
    use alloy_consensus::Header;
    use alloy_primitives::keccak256;
    use mysticeti_consensus::SigningKey;
    use std::collections::HashMap;

    const _: Address = VALIDATOR_SET_ADDRESS;

    /// What the contract and the EVM chain look like to [`Epochs`].
    #[derive(Default)]
    struct Chain {
        storage: HashMap<B256, U256>,
        headers: Vec<Header>,
    }

    impl Chain {
        fn new() -> Self {
            let mut chain = Self::default();
            chain.headers.push(Header::default());
            chain.set(0, 0, &[1, 2, 3, 4]);
            chain
        }

        /// Appends a block that belongs to `commit`.
        fn block(&mut self, commit: u64) {
            let cursor = CommitCursor {
                commit,
                next_transaction: self.headers.len() as u32,
            };
            self.headers.push(Header {
                number: self.headers.len() as u64,
                extra_data: cursor.encode(),
                parent_beacon_block_root: Some(B256::from(U256::from(commit))),
                ..Default::default()
            });
        }

        /// Like `approve` in the contract. Seed 0 stands for an invalid public key.
        fn set(&mut self, version: u64, approved_in: u64, seeds: &[u8]) {
            let base: U256 =
                keccak256([B256::from(U256::from(version)), B256::with_last_byte(1)].concat())
                    .into();
            let mut put = |slot: U256, value: U256| self.storage.insert(slot.into(), value);
            put(U256::ZERO, U256::from(version));
            put(base, U256::from(approved_in));
            put(base + U256::from(1), U256::from(seeds.len()));
            let data: U256 = keccak256(B256::from(base + U256::from(1))).into();
            for (index, seed) in (0..).zip(seeds) {
                let key = match seed {
                    // Only about half of all numbers are valid keys.
                    0 => (0..=u8::MAX)
                        .map(B256::with_last_byte)
                        .find(|key| mysticeti_consensus::VerifyingKey::from_bytes(key).is_err())
                        .unwrap(),
                    seed => SigningKey::from_bytes(&[*seed; 32])
                        .verifying_key()
                        .to_bytes()
                        .into(),
                };
                put(data + U256::from(3 * index), key.into());
                put(data + U256::from(3 * index + 1), U256::from(1) << 160);
            }
        }

        fn read(&self) -> impl FnMut(B256) -> eyre::Result<U256> {
            |slot| Ok(self.storage.get(&slot).copied().unwrap_or_default())
        }

        fn head(&self) -> &Header {
            self.headers.last().unwrap()
        }

        fn restore(&self, dir: &tempfile::TempDir) -> Epochs {
            let header = |number: u64| Ok(self.headers[number as usize].clone());
            Epochs::restore(
                dir.path().into(),
                config(),
                self.head(),
                self.read(),
                header,
            )
            .unwrap()
        }

        fn advance(&self, epochs: &Epochs) -> bool {
            epochs.advance(self.head(), self.read()).unwrap().is_some()
        }
    }

    fn describe(epochs: &Epochs) -> (u64, u64, usize, B256) {
        let epoch = epochs.current();
        let committee = &epoch.committee;
        (
            epoch.number,
            committee.first_commit(),
            committee.size(),
            committee.id(),
        )
    }

    #[test]
    fn epoch_starts_after_the_commit_that_changed_the_validators() {
        let dir = tempfile::tempdir().unwrap();
        let mut chain = Chain::new();
        let epochs = chain.restore(&dir);
        chain.block(3);
        assert!(!chain.advance(&epochs));
        // The change is in the first of two blocks of commit 7.
        chain.block(7);
        chain.set(1, 2, &[1, 2, 3, 4, 5]);
        chain.block(7);
        assert!(chain.advance(&epochs));
        assert!(!chain.advance(&epochs));
        let started = describe(&epochs);
        assert_eq!((started.0, started.1, started.2), (1, 8, 5));
        drop(epochs);

        // Commit 7 may not have been executed completely, so continue in the old epoch...
        let epochs = chain.restore(&dir);
        assert_eq!(epochs.current().number, 0);
        assert!(chain.advance(&epochs));
        assert_eq!(describe(&epochs), started);
        drop(epochs);
        // ...unless there is a block of a later commit.
        chain.block(9);
        let epochs = chain.restore(&dir);
        assert_eq!(describe(&epochs), started);
        assert!(epochs.get(0).is_some());
    }

    #[test]
    fn only_the_last_change_in_a_commit_takes_effect() {
        let dir = tempfile::tempdir().unwrap();
        let mut chain = Chain::new();
        let epochs = chain.restore(&dir);
        chain.block(5);
        chain.set(1, 1, &[1, 2]);
        chain.set(2, 1, &[1, 2, 3]);
        assert!(chain.advance(&epochs));
        let started = describe(&epochs);
        assert_eq!((started.0, started.1, started.2), (2, 6, 3));
        drop(epochs);
        chain.block(6);
        let epochs = chain.restore(&dir);
        assert_eq!(describe(&epochs), started);
        assert!(epochs.get(1).is_none());
    }

    #[test]
    fn unusable_sets_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let mut chain = Chain::new();
        let epochs = chain.restore(&dir);
        chain.block(5);
        chain.set(1, 1, &[1, 2, 0]);
        assert!(!chain.advance(&epochs));
        assert_eq!(epochs.current().number, 0);
        drop(epochs);
        chain.block(6);
        let epochs = chain.restore(&dir);
        assert_eq!(epochs.current().number, 0);
        // The operators can fix it.
        chain.set(2, 2, &[1, 2, 3]);
        assert!(chain.advance(&epochs));
        let started = describe(&epochs);
        assert_eq!((started.0, started.1), (2, 7));
        drop(epochs);
        chain.block(8);
        assert_eq!(describe(&chain.restore(&dir)), started);
    }
}
