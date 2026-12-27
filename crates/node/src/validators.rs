//! Access to the contract that holds the validator set, `contracts/src/ValidatorSet.sol`.
//!
//! The nodes read its storage directly instead of calling it. That way the result cannot depend on
//! the EVM version, and the genesis state can be generated without executing anything.

use crate::config::GenesisValidator;
use alloy_genesis::GenesisAccount;
use alloy_primitives::{Address, B256, Bytes, U256, address, hex, keccak256};
use eyre::{OptionExt, ensure};
use std::collections::BTreeMap;

/// Where the contract is located on every chain.
pub const VALIDATOR_SET_ADDRESS: Address = address!("0x4d79737469636574690000000000000000000001");

const CODE: &str = include_str!("validator_set.hex");
const VERSION_SLOT: B256 = B256::ZERO;
const SETS_SLOT: B256 = B256::with_last_byte(1);
/// The contract enforces this. Bounds what a wrong genesis file could make us read.
const MAX_VALIDATORS: u64 = 100;
/// Storage slots per validator.
const VALIDATOR_SLOTS: u64 = 3;

/// One version of the validator set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ValidatorSetVersion {
    /// EVM block with the vote that brought about this version. 0 for genesis.
    pub(crate) approved_in: u64,
    pub(crate) validators: Vec<GenesisValidator>,
}

/// Slot of `sets[version]`.
fn set_slot(version: u64) -> U256 {
    keccak256([B256::from(U256::from(version)), SETS_SLOT].concat()).into()
}

/// First slot of the elements of the array at `slot`.
fn array_data(slot: U256) -> U256 {
    keccak256(B256::from(slot)).into()
}

/// Number of the newest set. `storage` returns the value of a slot of the contract.
pub(crate) fn read_version(
    mut storage: impl FnMut(B256) -> eyre::Result<U256>,
) -> eyre::Result<u64> {
    storage(VERSION_SLOT)?
        .try_into()
        .ok()
        .ok_or_eyre("validator set version is too large")
}

pub(crate) fn read_set(
    version: u64,
    mut storage: impl FnMut(B256) -> eyre::Result<U256>,
) -> eyre::Result<ValidatorSetVersion> {
    let base = set_slot(version);
    let approved_in = storage(base.into())?.to::<u64>();
    let list = base.wrapping_add(U256::from(1));
    let count = storage(list.into())?;
    ensure!(
        count > U256::ZERO && count <= U256::from(MAX_VALIDATORS),
        "validator set {version} has {count} members"
    );
    let data = array_data(list);
    let validators = (0..count.to::<u64>())
        .map(|index| {
            let mut slot = |offset: u64| {
                storage(
                    data.wrapping_add(U256::from(index * VALIDATOR_SLOTS + offset))
                        .into(),
                )
                .map(B256::from)
            };
            let (public_key, operator_and_stake, fee_recipient) = (slot(0)?, slot(1)?, slot(2)?);
            Ok(GenesisValidator {
                public_key,
                operator: Address::from_word(operator_and_stake),
                stake: u64::from_be_bytes(operator_and_stake[4..12].try_into().expect("8 bytes")),
                fee_recipient: Address::from_word(fee_recipient),
            })
        })
        .collect::<eyre::Result<_>>()?;
    Ok(ValidatorSetVersion {
        approved_in,
        validators,
    })
}

/// The contract as it has to be in the genesis state, at [`VALIDATOR_SET_ADDRESS`].
pub fn validator_set_account(validators: &[GenesisValidator]) -> GenesisAccount {
    let list = set_slot(0).wrapping_add(U256::from(1));
    let mut storage = BTreeMap::from([(list, B256::from(U256::from(validators.len())))]);
    for (index, validator) in (0..).zip(validators) {
        let slot = array_data(list).wrapping_add(U256::from(index * VALIDATOR_SLOTS));
        let mut operator_and_stake = validator.operator.into_word();
        operator_and_stake[4..12].copy_from_slice(&validator.stake.to_be_bytes());
        for (offset, value) in (0..).zip([
            validator.public_key,
            operator_and_stake,
            validator.fee_recipient.into_word(),
        ]) {
            storage.insert(slot.wrapping_add(U256::from(offset)), value);
        }
    }
    GenesisAccount {
        code: Some(Bytes::from(hex::decode(CODE.trim()).expect("valid hex"))),
        storage: Some(
            storage
                .into_iter()
                .filter(|(_, value)| *value != B256::ZERO)
                .map(|(slot, value)| (slot.into(), value))
                .collect(),
        ),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn genesis_account_round_trips() {
        let validators: Vec<_> = (1..=5)
            .map(|i| GenesisValidator {
                public_key: B256::repeat_byte(i),
                operator: Address::repeat_byte(0x10 + i),
                stake: u64::MAX / u64::from(i),
                fee_recipient: if i == 3 {
                    Address::ZERO
                } else {
                    Address::repeat_byte(0x20 + i)
                },
            })
            .collect();
        let storage = validator_set_account(&validators).storage.unwrap();
        let read = |slot: B256| Ok(storage.get(&slot).copied().unwrap_or_default().into());
        assert_eq!(read_version(read).unwrap(), 0);
        let set = read_set(0, read).unwrap();
        assert_eq!((set.approved_in, set.validators), (0, validators));
        assert!(read_set(1, read).is_err());
    }
}
