//! An EVM chain built with the reth SDK whose blocks are ordered by the Mysticeti DAG consensus.
//!
//! ```text
//!  pool ──▶ payload ──▶ ┌──────────────────┐ ──▶ commits ──▶ executor ──▶ reth engine
//!                       │ ConsensusService │      (store)
//!  peers ◀─ mysticeti/3 │  drives a        │
//!           (RLPx)   ─▶ │  DagConsensus    │
//!                       └──────────────────┘
//! ```
//!
//! [`MysticetiNode`] is the entry point. It assembles all of this with reth's node builder.

mod add_ons;
mod config;
mod cursor;
mod epoch;
mod executor;
mod network;
mod node;
mod payload;
mod pool;
mod rpc;
mod service;
mod validation;
mod validators;

pub use add_ons::MysticetiAddOns;
pub use config::{ChainConfig, GENESIS_KEY, GenesisValidator, MysticetiGenesis, load_key};
pub use cursor::CommitCursor;
pub use network::{
    ConsensusConnection, ConsensusMessage, ConsensusPeers, ConsensusProtocol,
    MysticetiNetworkBuilder,
};
pub use node::{MysticetiArgs, MysticetiComponents, MysticetiNode};
pub use pool::MysticetiPoolBuilder;
pub use rpc::{MysticetiApiServer, RpcBlockRef, RpcCommit, RpcStatus, RpcValidator};
pub use validation::{MysticetiBlockConsensus, MysticetiConsensusBuilder};
pub use validators::{VALIDATOR_SET_ADDRESS, validator_set_account};
