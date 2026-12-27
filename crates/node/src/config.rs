//! Consensus configuration embedded in the genesis file.

use crate::validators::{VALIDATOR_SET_ADDRESS, validator_set_account};
use alloy_genesis::Genesis;
use alloy_primitives::{Address, B256, keccak256};
use eyre::{WrapErr, ensure, eyre};
use mysticeti_consensus::{
    Authority, Committee, ProtocolParams, Round, SigningKey, Stake, VerifyingKey,
};
use reth_ethereum::chainspec::ChainSpec;
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Key of [`MysticetiGenesis`] inside the genesis `config` object.
pub const GENESIS_KEY: &str = "mysticeti";

/// Upper bound for `maxBlockBytes`, so a DAG block always fits into an RLPx frame.
const MAX_BLOCK_BYTES: usize = 4 * 1024 * 1024;

/// The `config.mysticeti` section of the genesis file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MysticetiGenesis {
    /// The initial validators. Has to match the validator contract in the genesis state.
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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GenesisValidator {
    /// Ed25519 consensus key.
    pub public_key: B256,
    /// EVM account that votes on changes of the validator set for this validator.
    pub operator: Address,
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
    /// are executed must not form a network, because their EVM states would diverge. Validators and
    /// consensus parameters are covered by the committee id.
    fn chain_id(&self, genesis_hash: B256) -> B256 {
        let mut preimage = genesis_hash.to_vec();
        preimage.extend(self.empty_block_interval_secs.to_be_bytes());
        keccak256(preimage)
    }
}

/// Everything the node needs to know from the genesis file.
#[derive(Clone, Debug)]
pub struct ChainConfig {
    chain_id: B256,
    params: ProtocolParams,
    pub empty_block_interval_secs: u64,
}

impl ChainConfig {
    pub fn from_chain_spec(spec: &ChainSpec) -> eyre::Result<Self> {
        let genesis = MysticetiGenesis::from_genesis(spec.genesis())?;
        ensure!(
            genesis.max_block_bytes <= MAX_BLOCK_BYTES,
            "`maxBlockBytes` must not exceed {MAX_BLOCK_BYTES}"
        );
        let account = spec.genesis().alloc.get(&VALIDATOR_SET_ADDRESS);
        let expected = validator_set_account(&genesis.validators);
        ensure!(
            account.is_some_and(|a| (&a.code, &a.storage) == (&expected.code, &expected.storage)),
            "the validator contract at {VALIDATOR_SET_ADDRESS} in the genesis state is missing or \
             does not match `config.{GENESIS_KEY}.validators`; use rethticeti-testnet to generate it"
        );
        let config = Self {
            chain_id: genesis.chain_id(spec.genesis_hash()),
            params: ProtocolParams {
                leaders_per_round: genesis.leaders_per_round,
                gc_depth: genesis.gc_depth,
                max_block_transactions: genesis.max_block_transactions,
                max_block_bytes: genesis.max_block_bytes,
            },
            empty_block_interval_secs: genesis.empty_block_interval_secs,
        };
        config.committee(0, &genesis.validators, B256::ZERO)?;
        Ok(config)
    }

    /// The committee of an epoch. `previous` is the digest of the last commit before it.
    pub(crate) fn committee(
        &self,
        epoch: u64,
        validators: &[GenesisValidator],
        previous: B256,
    ) -> eyre::Result<Committee> {
        let mut preimage = [self.chain_id.as_slice(), previous.as_slice()].concat();
        preimage.extend(epoch.to_be_bytes());
        let mut authorities = Vec::new();
        for (index, validator) in validators.iter().enumerate() {
            preimage.extend(validator.fee_recipient);
            authorities.push(Authority {
                public_key: VerifyingKey::from_bytes(&validator.public_key.0)
                    .map_err(|err| eyre!("invalid public key of validator {index}: {err}"))?,
                stake: validator.stake,
            });
        }
        let params = ProtocolParams {
            // There may be fewer validators than at genesis.
            leaders_per_round: if epoch == 0 {
                self.params.leaders_per_round
            } else {
                self.params.leaders_per_round.min(validators.len())
            },
            ..self.params
        };
        Ok(Committee::new(keccak256(preimage), authorities, params)?)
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
pub(crate) mod tests {
    use super::*;

    pub(crate) fn config() -> ChainConfig {
        ChainConfig::from_chain_spec(&spec(|_| {})).unwrap()
    }

    fn spec(edit: impl FnOnce(&mut serde_json::Value)) -> ChainSpec {
        let key = |i: u8| B256::from(SigningKey::from_bytes(&[i; 32]).verifying_key().to_bytes());
        let mut section = serde_json::json!({ "validators": [
            { "publicKey": key(1), "operator": Address::repeat_byte(3), "feeRecipient": Address::repeat_byte(1) },
            { "publicKey": key(2), "operator": Address::repeat_byte(4), "feeRecipient": Address::repeat_byte(2), "stake": 3 },
        ]});
        edit(&mut section);
        let mut genesis = Genesis::default();
        if let Ok(section) = serde_json::from_value::<MysticetiGenesis>(section.clone()) {
            let account = validator_set_account(&section.validators);
            genesis.alloc.insert(VALIDATOR_SET_ADDRESS, account);
        }
        genesis
            .config
            .extra_fields
            .insert(GENESIS_KEY.to_owned(), section);
        genesis.into()
    }

    #[test]
    fn reads_genesis_with_defaults() {
        let config = config();
        assert_eq!(config.params, ProtocolParams::default());
        assert_eq!(config.empty_block_interval_secs, 1);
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
    fn contract_has_to_match_the_validators() {
        let mut genesis = spec(|_| {}).genesis().clone();
        assert!(ChainConfig::from_chain_spec(&genesis.clone().into()).is_ok());
        let account = genesis.alloc.get_mut(&VALIDATOR_SET_ADDRESS).unwrap();
        account.storage.as_mut().unwrap().pop_last();
        assert!(ChainConfig::from_chain_spec(&genesis.clone().into()).is_err());
        genesis.alloc.clear();
        assert!(ChainConfig::from_chain_spec(&genesis.into()).is_err());
    }

    #[test]
    fn every_setting_changes_the_chain_identity() {
        let id = |edit: fn(&mut serde_json::Value)| {
            let spec = spec(edit);
            let genesis = MysticetiGenesis::from_genesis(spec.genesis()).unwrap();
            let config = ChainConfig::from_chain_spec(&spec).unwrap();
            config
                .committee(0, &genesis.validators, B256::ZERO)
                .unwrap()
                .id()
        };
        let ids = [
            id(|_| {}),
            id(|s| s["validators"][0]["feeRecipient"] = serde_json::json!(Address::ZERO)),
            id(|s| s["validators"][0]["stake"] = 2.into()),
            id(|s| s["validators"][0]["operator"] = serde_json::json!(Address::ZERO)),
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
