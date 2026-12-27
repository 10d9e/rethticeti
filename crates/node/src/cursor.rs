//! Links EVM blocks to the consensus commits they execute.

use alloy_primitives::Bytes;

/// Position in the committed transaction sequence *after* a block was executed.
///
/// It is stored in the `extraData` of every EVM block. A restarting node can therefore resume
/// exactly where its execution state ends, without keeping separate bookkeeping that could get
/// out of sync with the EVM database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct CommitCursor {
    /// Index of the commit the block belongs to. 0 for genesis.
    pub commit: u64,
    /// First transaction of the commit that was not processed yet. Commits that do not fit into
    /// one block are spread over several.
    pub next_transaction: u32,
}

impl CommitCursor {
    /// Encoded size in bytes.
    pub const LEN: usize = 12;

    pub fn encode(&self) -> Bytes {
        let mut bytes = [0; Self::LEN];
        bytes[..8].copy_from_slice(&self.commit.to_be_bytes());
        bytes[8..].copy_from_slice(&self.next_transaction.to_be_bytes());
        bytes.into()
    }

    pub fn decode(extra_data: &[u8]) -> Option<Self> {
        let bytes: &[u8; Self::LEN] = extra_data.try_into().ok()?;
        let (commit, next_transaction) = bytes.split_at(8);
        Some(Self {
            commit: u64::from_be_bytes(commit.try_into().ok()?),
            next_transaction: u32::from_be_bytes(next_transaction.try_into().ok()?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_rejects_other_data() {
        let cursor = CommitCursor {
            commit: 0x0102,
            next_transaction: 7,
        };
        assert_eq!(CommitCursor::decode(&cursor.encode()), Some(cursor));
        assert_eq!(CommitCursor::decode(b""), None);
        assert_eq!(CommitCursor::decode(&[0; 13]), None);
    }
}
