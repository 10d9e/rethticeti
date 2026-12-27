//! Generates keys, genesis and peer lists for a local or test network.

use alloy_genesis::{ChainConfig, Genesis, GenesisAccount};
use alloy_primitives::{Address, B256, U256, hex, keccak256};
use clap::Parser;
use eyre::{WrapErr, ensure};
use mysticeti_consensus::SigningKey;
use reth_ethereum::{
    chainspec::{ChainSpec, DEV},
    network::config::{SecretKey, rng_secret_key},
};
use reth_network_peers::NodeRecord;
use rethticeti_node::{
    GENESIS_KEY, GenesisValidator, MysticetiGenesis, VALIDATOR_SET_ADDRESS, validator_set_account,
};
use std::{
    fs,
    io::Write,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

/// Creates the files needed to run a test network.
///
/// The genesis funds the publicly known "test test ... junk" development accounts, so the result
/// must not be used for anything of value. It also funds the operators of the validators, whose keys
/// are in `operator.key`.
#[derive(Debug, Parser)]
struct Args {
    /// Directory to create. Must not exist yet.
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value_t = 4)]
    validators: u16,
    /// Nodes that have a validator key and an operator account, but have to be voted in first. They
    /// come after the observers.
    #[arg(long, default_value_t = 0)]
    candidates: u16,
    /// Additional nodes without a validator key.
    #[arg(long, default_value_t = 0)]
    observers: u16,
    #[arg(long, default_value_t = 7_357)]
    chain_id: u64,
    #[arg(long, default_value_t = 60_000_000)]
    gas_limit: u64,
    #[arg(long, default_value_t = 1)]
    leaders_per_round: usize,
    /// IP address the nodes reach each other at.
    #[arg(long, default_value_t = Ipv4Addr::LOCALHOST.into())]
    ip: IpAddr,
    /// Reach the nodes at `<PREFIX><index>` instead of the IP address, all at the same port. For
    /// networks with name resolution, such as those of Docker Compose.
    #[arg(long, value_name = "PREFIX", conflicts_with = "ip")]
    host_prefix: Option<String>,
    /// P2P port of the first node, incremented for each further node.
    #[arg(long, default_value_t = 30_400)]
    base_port: u16,
}

fn main() -> eyre::Result<()> {
    let args = Args::parse();
    ensure!(args.validators > 0, "need at least one validator");
    ensure!(!args.out.exists(), "{} already exists", args.out.display());
    fs::create_dir_all(&args.out)?;

    let mut validators = Vec::new();
    let mut enodes = Vec::new();
    let mut operators = Vec::new();
    for index in 0..args.validators + args.observers + args.candidates {
        let dir = args.out.join(format!("node{index}"));
        fs::create_dir(&dir)?;
        if index < args.validators || index >= args.validators + args.observers {
            let secret = B256::from(rand::random::<[u8; 32]>());
            let public_key =
                B256::from(SigningKey::from_bytes(&secret.0).verifying_key().to_bytes());
            write_secret(&dir.join("validator.key"), secret.as_slice())?;
            let operator_key: SecretKey = rng_secret_key();
            write_secret(&dir.join("operator.key"), &operator_key.to_secret_bytes())?;
            // Node IDs are uncompressed public keys, of which an address is the hash.
            let id = NodeRecord::from_secret_key((args.ip, 0).into(), &operator_key).id;
            let validator = GenesisValidator {
                public_key,
                operator: Address::from_word(keccak256(id)),
                stake: 1,
                // Nobody holds the key; replace it to collect fees.
                fee_recipient: Address::from_word(keccak256(public_key)),
            };
            operators.push(validator.operator);
            fs::write(
                dir.join("validator.json"),
                serde_json::to_string_pretty(&validator)?,
            )?;
            if index < args.validators {
                validators.push(validator);
            }
        }
        let p2p_key: SecretKey = rng_secret_key();
        write_secret(&dir.join("p2p.key"), &p2p_key.to_secret_bytes())?;
        let enode = match &args.host_prefix {
            Some(prefix) => {
                let id = NodeRecord::from_secret_key((args.ip, 0).into(), &p2p_key).id;
                format!(
                    "enode://{}@{prefix}{index}:{}",
                    hex::encode(id),
                    args.base_port
                )
            }
            None => {
                let address = SocketAddr::new(args.ip, args.base_port + index);
                NodeRecord::from_secret_key(address, &p2p_key).to_string()
            }
        };
        enodes.push(enode);
    }

    let genesis = genesis(&args, validators, &operators)?;
    // Catches configuration errors now instead of at node startup.
    rethticeti_node::ChainConfig::from_chain_spec(&ChainSpec::from(genesis.clone()))?;
    fs::write(
        args.out.join("genesis.json"),
        serde_json::to_string_pretty(&genesis)?,
    )?;
    fs::write(args.out.join("peers"), enodes.join(","))?;
    println!("Created {} nodes in {}", enodes.len(), args.out.display());
    Ok(())
}

fn genesis(
    args: &Args,
    validators: Vec<GenesisValidator>,
    operators: &[Address],
) -> eyre::Result<Genesis> {
    // Development accounts and the system contracts of the enabled hardforks.
    let mut alloc = DEV.genesis().alloc.clone();
    alloc.insert(VALIDATOR_SET_ADDRESS, validator_set_account(&validators));
    for operator in operators {
        let funds = GenesisAccount::default().with_balance(U256::from(10).pow(U256::from(20)));
        alloc.insert(*operator, funds);
    }
    let params = mysticeti_consensus::ProtocolParams::default();
    let consensus = MysticetiGenesis {
        validators,
        leaders_per_round: args.leaders_per_round,
        gc_depth: params.gc_depth,
        max_block_transactions: params.max_block_transactions,
        max_block_bytes: params.max_block_bytes,
        empty_block_interval_secs: 1,
    };
    let mut config = ChainConfig {
        chain_id: args.chain_id,
        homestead_block: Some(0),
        eip150_block: Some(0),
        eip155_block: Some(0),
        eip158_block: Some(0),
        byzantium_block: Some(0),
        constantinople_block: Some(0),
        petersburg_block: Some(0),
        istanbul_block: Some(0),
        berlin_block: Some(0),
        london_block: Some(0),
        shanghai_time: Some(0),
        cancun_time: Some(0),
        prague_time: Some(0),
        osaka_time: Some(0),
        terminal_total_difficulty: Some(U256::ZERO),
        terminal_total_difficulty_passed: true,
        ..Default::default()
    };
    config
        .extra_fields
        .insert_value(GENESIS_KEY.to_owned(), consensus)?;
    Ok(Genesis {
        config,
        timestamp: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        gas_limit: args.gas_limit,
        alloc,
        ..Default::default()
    })
}

fn write_secret(path: &Path, secret: &[u8]) -> eyre::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(path)
        .wrap_err_with(|| format!("cannot create {}", path.display()))?;
    Ok(file.write_all(hex::encode(secret).as_bytes())?)
}
