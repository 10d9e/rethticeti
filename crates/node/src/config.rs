//! Consensus configuration embedded in the genesis file.

use alloy_genesis::Genesis;
use alloy_primitives::{Address, B256, keccak256};
use eyre::{WrapErr, ensure, eyre};
use mysticeti_consensus::{
    Authority, AuthorityIndex, Committee, ProtocolParams, Round, SigningKey, Stake, VerifyingKey,
};
use reth_ethereum::chainspec::ChainSpec;
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Arc};

/// Key of [`MysticetiGenesis`] inside the genesis `config` object.
pub const GENESIS_KEY: &str = "mysticeti";

/// Upper bound for `maxBlockBytes`, so a DAG block always fits into an RLPx frame.
const MAX_BLOCK_BYTES: usize = 4 * 1024 * 1024;

/// The `config.mysticeti` section of the genesis file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MysticetiGenesis {
    pub validators: Vec<GenesisValidator>,
    #[serde(default = "defaults::leaders_per_round")]
    pub leaders_per_round: usize,
    #[serde(default = "defaults::gc_depth")]
    pub gc_depth: Round,
    #[serde(default = "defaults::max_block_transactions")]
    pub max_block_transactions: usize,
    #[serde(default = "defaults::max_block_bytes")]
    pub max_block_bytes: usize,
    /// An empty EVM block is created if consensus time is this far ahead of the last block. Keeps
    /// `block.timestamp` moving and lets the base fee fall while there are no transactions.
    #[serde(default = "defaults::empty_block_interval_secs")]
    pub empty_block_interval_secs: u64,
}

/// One entry of the validator set.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GenesisValidator {
    /// Ed25519 consensus key.
    pub public_key: B256,
    #[serde(default = "defaults::stake")]
    pub stake: Stake,
    /// Receives the fees of EVM blocks whose commit was led by this validator.
    pub fee_recipient: Address,
}

mod defaults {
    use super::{ProtocolParams, Round, Stake};

    pub(super) const fn stake() -> Stake {
        1
    }
    pub(super) const fn empty_block_interval_secs() -> u64 {
        1
    }
    pub(super) fn leaders_per_round() -> usize {
        ProtocolParams::default().leaders_per_round
    }
    pub(super) fn gc_depth() -> Round {
        ProtocolParams::default().gc_depth
    }
    pub(super) fn max_block_transactions() -> usize {
        ProtocolParams::default().max_block_transactions
    }
    pub(super) fn max_block_bytes() -> usize {
        ProtocolParams::default().max_block_bytes
    }
}

impl MysticetiGenesis {
    /// Reads the section from a genesis file.
    pub fn from_genesis(genesis: &Genesis) -> eyre::Result<Self> {
        genesis
            .config
            .extra_fields
            .get_deserialized::<Self>(GENESIS_KEY)
            .ok_or_else(|| eyre!("genesis has no `config.{GENESIS_KEY}` section"))?
            .wrap_err_with(|| format!("invalid `config.{GENESIS_KEY}` section in genesis"))
    }

    /// Identifies the chain towards other validators.
    ///
    /// The genesis hash does not cover the `config` object. Nodes that disagree about how commits
    /// are executed must not form a network, because their EVM states would diverge. Consensus
    /// parameters are covered by the committee id.
    fn chain_id(&self, genesis_hash: B256) -> B256 {
        let mut preimage = genesis_hash.to_vec();
        preimage.extend(self.empty_block_interval_secs.to_be_bytes());
        for validator in &self.validators {
            preimage.extend(validator.fee_recipient);
        }
        keccak256(preimage)
    }
}

/// Everything the node needs to know about the validator set.
#[derive(Clone, Debug)]
pub struct ChainConfig {
    pub committee: Arc<Committee>,
    pub empty_block_interval_secs: u64,
    fee_recipients: Arc<[Address]>,
}

impl ChainConfig {
    pub fn from_chain_spec(spec: &ChainSpec) -> eyre::Result<Self> {
        let genesis = MysticetiGenesis::from_genesis(spec.genesis())?;
        ensure!(
            genesis.max_block_bytes <= MAX_BLOCK_BYTES,
            "`maxBlockBytes` must not exceed {MAX_BLOCK_BYTES}"
        );
        let authorities = genesis
            .validators
            .iter()
            .enumerate()
            .map(|(index, validator)| {
                let public_key = VerifyingKey::from_bytes(&validator.public_key.0)
                    .map_err(|err| eyre!("invalid public key of validator {index}: {err}"))?;
                Ok(Authority {
                    public_key,
                    stake: validator.stake,
                })
            })
            .collect::<eyre::Result<_>>()?;
        let params = ProtocolParams {
            leaders_per_round: genesis.leaders_per_round,
            gc_depth: genesis.gc_depth,
            max_block_transactions: genesis.max_block_transactions,
            max_block_bytes: genesis.max_block_bytes,
        };
        let chain_id = genesis.chain_id(spec.genesis_hash());
        Ok(Self {
            committee: Arc::new(Committee::new(chain_id, authorities, params)?),
            empty_block_interval_secs: genesis.empty_block_interval_secs,
            fee_recipients: genesis.validators.iter().map(|v| v.fee_recipient).collect(),
        })
    }

    pub fn fee_recipient(&self, authority: AuthorityIndex) -> Address {
        self.fee_recipients[authority as usize]
    }
}

/// Loads a hex encoded Ed25519 secret key.
pub fn load_key(path: &Path) -> eyre::Result<SigningKey> {
    let hex = std::fs::read_to_string(path)
        .wrap_err_with(|| format!("cannot read validator key {}", path.display()))?;
    // Do not include the parse error, it could contain parts of the key.
    let secret: B256 = hex
        .trim()
        .parse()
        .map_err(|_| eyre!("{} does not contain a 32 byte hex key", path.display()))?;
    Ok(SigningKey::from_bytes(&secret.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(edit: impl FnOnce(&mut serde_json::Value)) -> ChainSpec {
        let key = |i: u8| B256::from(SigningKey::from_bytes(&[i; 32]).verifying_key().to_bytes());
        let mut section = serde_json::json!({ "validators": [
            { "publicKey": key(1), "feeRecipient": Address::repeat_byte(1) },
            { "publicKey": key(2), "feeRecipient": Address::repeat_byte(2), "stake": 3 },
        ]});
        edit(&mut section);
        let mut genesis = Genesis::default();
        genesis
            .config
            .extra_fields
            .insert(GENESIS_KEY.to_owned(), section);
        genesis.into()
    }

    #[test]
    fn reads_genesis_with_defaults() {
        let config = ChainConfig::from_chain_spec(&spec(|_| {})).unwrap();
        assert_eq!(*config.committee.params(), ProtocolParams::default());
        assert_eq!(config.committee.quorum(), 3);
        assert_eq!(config.fee_recipient(1), Address::repeat_byte(2));
    }

    #[test]
    fn rejects_bad_genesis() {
        assert!(ChainConfig::from_chain_spec(&ChainSpec::from(Genesis::default())).is_err());
        assert!(ChainConfig::from_chain_spec(&spec(|s| s["typo"] = 1.into())).is_err());
        assert!(
            ChainConfig::from_chain_spec(&spec(|s| s["maxBlockBytes"] = (1u64 << 30).into()))
                .is_err()
        );
    }

    #[test]
    fn every_setting_changes_the_chain_identity() {
        let id = |edit: fn(&mut serde_json::Value)| {
            ChainConfig::from_chain_spec(&spec(edit))
                .unwrap()
                .committee
                .id()
        };
        let ids = [
            id(|_| {}),
            id(|s| s["validators"][0]["feeRecipient"] = serde_json::json!(Address::ZERO)),
            id(|s| s["validators"][0]["stake"] = 2.into()),
            id(|s| s["emptyBlockIntervalSecs"] = 2.into()),
            id(|s| s["gcDepth"] = 32.into()),
            id(|s| s["leadersPerRound"] = 2.into()),
            id(|s| s["maxBlockBytes"] = 1000.into()),
            id(|s| s["maxBlockTransactions"] = 10.into()),
        ];
        let unique: std::collections::HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len());
    }
}
