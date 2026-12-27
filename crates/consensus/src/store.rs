//! Durable storage for DAG blocks and commits.

use crate::types::{BlockRef, CommitRecord, CommittedSubDag, SignedBlock, VerifiedBlock};
use alloy_primitives::B256;
use alloy_rlp::Decodable;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use std::{ops::Bound, path::Path};

/// Storage failure. Consensus must stop on any of these: continuing without durable state could
/// make an honest validator equivocate.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("consensus database: {0}")]
    Database(Box<redb::Error>),
    #[error("corrupt entry in consensus database: {0}")]
    Corrupt(#[from] alloy_rlp::Error),
    #[error("consensus database belongs to committee {found}, expected {expected}")]
    WrongCommittee { found: B256, expected: B256 },
    #[error("block {0} is referenced by a commit but missing from the consensus database")]
    MissingBlock(BlockRef),
}

/// Persistence needed by the consensus engine.
pub trait DagStore: Send + Sync + 'static {
    /// Stores blocks that became part of the DAG.
    fn write_blocks(&self, blocks: &[VerifiedBlock]) -> Result<(), StoreError>;

    /// Stores a block created by this validator. Must be on disk when this returns, because the
    /// block is broadcast right after and must never be replaced by a different one.
    fn write_own_block(&self, block: &VerifiedBlock) -> Result<(), StoreError>;

    fn write_commits(&self, commits: &[CommitRecord]) -> Result<(), StoreError>;

    fn block(&self, reference: &BlockRef) -> Result<Option<VerifiedBlock>, StoreError>;

    /// Blocks strictly after `cursor` in [`BlockRef`] order, up to roughly `max_bytes`, but at
    /// least one if there is any.
    fn blocks_after(
        &self,
        cursor: BlockRef,
        max_bytes: usize,
    ) -> Result<Vec<VerifiedBlock>, StoreError>;

    fn commit(&self, index: u64) -> Result<Option<CommitRecord>, StoreError>;

    fn last_commit(&self) -> Result<Option<CommitRecord>, StoreError>;

    /// The last block passed to [`Self::write_own_block`].
    fn own_last_block(&self) -> Result<Option<VerifiedBlock>, StoreError>;

    /// Loads a commit together with its blocks.
    fn sub_dag(&self, index: u64) -> Result<Option<CommittedSubDag>, StoreError> {
        let Some(record) = self.commit(index)? else {
            return Ok(None);
        };
        let blocks = record
            .blocks
            .iter()
            .map(|reference| {
                self.block(reference)?
                    .ok_or(StoreError::MissingBlock(*reference))
            })
            .collect::<Result<_, _>>()?;
        Ok(Some(CommittedSubDag {
            digest: record.digest(),
            record,
            blocks,
        }))
    }
}

const BLOCKS: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("blocks");
const COMMITS: TableDefinition<'_, u64, &[u8]> = TableDefinition::new("commits");
const META: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("meta");
const META_COMMITTEE: &str = "committee";
const META_OWN_LAST: &str = "own-last";

const CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Commits and foreign blocks can be recovered from peers, so they are only flushed now and then.
const FLUSH_EVERY_COMMITS: u64 = 32;

/// [`DagStore`] backed by an embedded [`redb`] database.
#[derive(Debug)]
pub struct RedbStore {
    db: Database,
}

impl RedbStore {
    /// Opens or creates the database, making sure that it belongs to `committee_id`.
    pub fn open(path: impl AsRef<Path>, committee_id: B256) -> Result<Self, StoreError> {
        let db = Database::builder()
            .set_cache_size(CACHE_BYTES)
            .create(path)
            .map_err(db_err)?;
        Self::init(db, committee_id)
    }

    /// Creates a store that lives and dies with the process, for tests and simulations.
    pub fn in_memory(committee_id: B256) -> Result<Self, StoreError> {
        let db = Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .map_err(db_err)?;
        Self::init(db, committee_id)
    }

    fn init(db: Database, committee_id: B256) -> Result<Self, StoreError> {
        let store = Self { db };
        let tx = store.db.begin_write().map_err(db_err)?;
        {
            tx.open_table(BLOCKS).map_err(db_err)?;
            tx.open_table(COMMITS).map_err(db_err)?;
            let mut meta = tx.open_table(META).map_err(db_err)?;
            let found = meta
                .get(META_COMMITTEE)
                .map_err(db_err)?
                .map(|value| B256::try_from(value.value()).unwrap_or_default());
            match found {
                Some(found) if found != committee_id => {
                    return Err(StoreError::WrongCommittee {
                        found,
                        expected: committee_id,
                    });
                }
                Some(_) => {}
                None => {
                    meta.insert(META_COMMITTEE, committee_id.as_slice())
                        .map_err(db_err)?;
                }
            }
        }
        tx.commit().map_err(db_err)?;
        Ok(store)
    }

    fn write(
        &self,
        durability: Durability,
        f: impl FnOnce(&redb::WriteTransaction) -> Result<(), redb::Error>,
    ) -> Result<(), StoreError> {
        let mut tx = self.db.begin_write().map_err(db_err)?;
        tx.set_durability(durability).map_err(db_err)?;
        f(&tx).map_err(db_err)?;
        tx.commit().map_err(db_err)
    }
}

fn db_err(err: impl Into<redb::Error>) -> StoreError {
    StoreError::Database(Box::new(err.into()))
}

/// Order-preserving encoding of a [`BlockRef`].
fn block_key(reference: &BlockRef) -> [u8; 44] {
    let mut key = [0; 44];
    key[..8].copy_from_slice(&reference.round.to_be_bytes());
    key[8..12].copy_from_slice(&reference.author.to_be_bytes());
    key[12..].copy_from_slice(reference.digest.as_slice());
    key
}

fn decode_block(mut bytes: &[u8]) -> Result<VerifiedBlock, StoreError> {
    Ok(VerifiedBlock::new_unchecked(SignedBlock::decode(
        &mut bytes,
    )?))
}

impl DagStore for RedbStore {
    fn write_blocks(&self, blocks: &[VerifiedBlock]) -> Result<(), StoreError> {
        if blocks.is_empty() {
            return Ok(());
        }
        self.write(Durability::None, |tx| {
            let mut table = tx.open_table(BLOCKS)?;
            for block in blocks {
                let value = alloy_rlp::encode(block.signed());
                table.insert(block_key(&block.reference()).as_slice(), value.as_slice())?;
            }
            Ok(())
        })
    }

    fn write_own_block(&self, block: &VerifiedBlock) -> Result<(), StoreError> {
        self.write(Durability::Immediate, |tx| {
            let key = block_key(&block.reference());
            let value = alloy_rlp::encode(block.signed());
            tx.open_table(BLOCKS)?
                .insert(key.as_slice(), value.as_slice())?;
            tx.open_table(META)?.insert(META_OWN_LAST, key.as_slice())?;
            Ok(())
        })
    }

    fn write_commits(&self, commits: &[CommitRecord]) -> Result<(), StoreError> {
        if commits.is_empty() {
            return Ok(());
        }
        let flush = commits
            .iter()
            .any(|commit| commit.index % FLUSH_EVERY_COMMITS == 0);
        let durability = if flush {
            Durability::Immediate
        } else {
            Durability::None
        };
        self.write(durability, |tx| {
            let mut table = tx.open_table(COMMITS)?;
            for commit in commits {
                table.insert(commit.index, alloy_rlp::encode(commit).as_slice())?;
            }
            Ok(())
        })
    }

    fn block(&self, reference: &BlockRef) -> Result<Option<VerifiedBlock>, StoreError> {
        let table = self
            .db
            .begin_read()
            .map_err(db_err)?
            .open_table(BLOCKS)
            .map_err(db_err)?;
        let value = table.get(block_key(reference).as_slice()).map_err(db_err)?;
        value.map(|value| decode_block(value.value())).transpose()
    }

    fn blocks_after(
        &self,
        cursor: BlockRef,
        max_bytes: usize,
    ) -> Result<Vec<VerifiedBlock>, StoreError> {
        use Bound::{Excluded, Unbounded};
        let table = self
            .db
            .begin_read()
            .map_err(db_err)?
            .open_table(BLOCKS)
            .map_err(db_err)?;
        let start = block_key(&cursor);
        let mut blocks = Vec::new();
        let mut bytes = 0;
        let range: (Bound<&[u8]>, Bound<&[u8]>) = (Excluded(start.as_slice()), Unbounded);
        for entry in table.range(range).map_err(db_err)? {
            let (_, value) = entry.map_err(db_err)?;
            bytes += value.value().len();
            if bytes > max_bytes && !blocks.is_empty() {
                break;
            }
            blocks.push(decode_block(value.value())?);
        }
        Ok(blocks)
    }

    fn commit(&self, index: u64) -> Result<Option<CommitRecord>, StoreError> {
        let table = self
            .db
            .begin_read()
            .map_err(db_err)?
            .open_table(COMMITS)
            .map_err(db_err)?;
        let value = table.get(index).map_err(db_err)?;
        Ok(value
            .map(|value| CommitRecord::decode(&mut value.value()))
            .transpose()?)
    }

    fn last_commit(&self) -> Result<Option<CommitRecord>, StoreError> {
        let table = self
            .db
            .begin_read()
            .map_err(db_err)?
            .open_table(COMMITS)
            .map_err(db_err)?;
        let last = table.last().map_err(db_err)?;
        Ok(last
            .map(|(_, value)| CommitRecord::decode(&mut value.value()))
            .transpose()?)
    }

    fn own_last_block(&self) -> Result<Option<VerifiedBlock>, StoreError> {
        let tx = self.db.begin_read().map_err(db_err)?;
        let meta = tx.open_table(META).map_err(db_err)?;
        let Some(key) = meta.get(META_OWN_LAST).map_err(db_err)? else {
            return Ok(None);
        };
        let blocks = tx.open_table(BLOCKS).map_err(db_err)?;
        let value = blocks.get(key.value()).map_err(db_err)?;
        value.map(|value| decode_block(value.value())).transpose()
    }
}
