//! The node type: which components and add-ons make up a Mysticeti node.

use crate::{
    add_ons::MysticetiAddOns,
    network::{ConsensusProtocol, MysticetiNetworkBuilder},
    pool::MysticetiPoolBuilder,
    validation::MysticetiConsensusBuilder,
};
use eyre::ensure;
use mysticeti_consensus::Timing;
use reth_ethereum::{
    EthPrimitives,
    chainspec::{ChainSpec, EthereumHardforks, Hardforks},
    node::{
        EthereumEngineValidatorBuilder, EthereumNode,
        api::{FullNodeTypes, NodeTypes},
        builder::{
            Node, NodeAdapter,
            components::{ComponentsBuilder, NoopPayloadServiceBuilder},
        },
        core::node_config::NodeConfig,
        node::{EthereumAddOns, EthereumEthApiBuilder, EthereumExecutorBuilder},
    },
};
use std::path::PathBuf;

/// Command line arguments added to `reth node`.
#[derive(Debug, Clone, clap::Args)]
#[command(next_help_heading = "Mysticeti")]
pub struct MysticetiArgs {
    /// File with the hex encoded Ed25519 validator key. Without it the node follows the chain
    /// but does not take part in consensus.
    #[arg(long = "mysticeti.key", value_name = "FILE")]
    pub key: Option<PathBuf>,

    /// How long to wait for the leader block of a round before continuing without it.
    #[arg(long = "mysticeti.leader-timeout-ms", value_name = "MS", default_value_t = Timing::default().leader_timeout_ms)]
    pub leader_timeout_ms: u64,

    /// Minimum time between two DAG blocks of this validator.
    #[arg(long = "mysticeti.min-round-interval-ms", value_name = "MS", default_value_t = Timing::default().min_round_interval_ms)]
    pub min_round_interval_ms: u64,

    /// Do not count the votes on EVM state in commits up to this one. Only needed to continue a
    /// chain that stopped because more than a third of the stake had a wrong state: those votes
    /// remain in its history.
    #[arg(
        long = "mysticeti.ignore-state-votes-until",
        value_name = "COMMIT",
        default_value_t = 0
    )]
    pub ignore_state_votes_until: u64,
}

impl MysticetiArgs {
    pub(crate) const fn timing(&self) -> Timing {
        Timing {
            leader_timeout_ms: self.leader_timeout_ms,
            min_round_interval_ms: self.min_round_interval_ms,
        }
    }
}

/// An Ethereum node that is driven by Mysticeti instead of a beacon chain client.
///
/// Implements [`Node`], so it plugs into reth's node builder:
///
/// ```ignore
/// MysticetiNode::prepare_config(builder.config_mut())?;
/// builder.node(MysticetiNode::new(args)).launch().await?;
/// ```
///
/// To replace parts of it, use [`Self::components`] and [`Self::mysticeti_add_ons`] of the same
/// instance; they are two ends of the same consensus transport.
#[derive(Debug, Clone)]
pub struct MysticetiNode {
    args: MysticetiArgs,
    protocol: ConsensusProtocol,
}

/// Ethereum's components, except for those that Mysticeti replaces.
pub type MysticetiComponents<N> = ComponentsBuilder<
    N,
    MysticetiPoolBuilder,
    // Blocks are derived from commits, never built on request.
    NoopPayloadServiceBuilder,
    MysticetiNetworkBuilder,
    EthereumExecutorBuilder,
    MysticetiConsensusBuilder,
>;

impl MysticetiNode {
    pub fn new(args: MysticetiArgs) -> Self {
        Self {
            args,
            protocol: ConsensusProtocol::new(),
        }
    }

    /// Adjusts reth's configuration to what this chain supports. Launching fails without it.
    pub fn prepare_config(config: &mut NodeConfig<ChainSpec>) -> eyre::Result<()> {
        // Consensus is the only one allowed to extend the chain.
        ensure!(!config.dev.dev, "--dev is not supported");
        config.rpc.disable_auth_server = true;
        // Blob transactions cannot be executed, so do not accept them either.
        config.txpool.disable_blobs_support = true;
        Ok(())
    }

    pub fn components<N>(&self) -> MysticetiComponents<N>
    where
        N: FullNodeTypes<
            Types: NodeTypes<
                ChainSpec: Hardforks + EthereumHardforks,
                Primitives = EthPrimitives,
                Payload = <EthereumNode as NodeTypes>::Payload,
            >,
        >,
    {
        EthereumNode::components::<N>()
            .pool(MysticetiPoolBuilder)
            .payload(NoopPayloadServiceBuilder::default())
            .network(MysticetiNetworkBuilder {
                protocol: self.protocol.clone(),
            })
            .consensus(MysticetiConsensusBuilder)
    }

    /// Wraps the add-ons that serve RPC with those that run consensus.
    pub fn mysticeti_add_ons<Rpc>(&self, rpc: Rpc) -> MysticetiAddOns<Rpc> {
        MysticetiAddOns::new(rpc, self.args.clone(), self.protocol.clone())
    }
}

impl NodeTypes for MysticetiNode {
    type Primitives = <EthereumNode as NodeTypes>::Primitives;
    type ChainSpec = <EthereumNode as NodeTypes>::ChainSpec;
    type Storage = <EthereumNode as NodeTypes>::Storage;
    type Payload = <EthereumNode as NodeTypes>::Payload;
}

impl<N: FullNodeTypes<Types = Self>> Node<N> for MysticetiNode {
    type ComponentsBuilder = MysticetiComponents<N>;
    type AddOns = MysticetiAddOns<
        EthereumAddOns<NodeAdapter<N>, EthereumEthApiBuilder, EthereumEngineValidatorBuilder>,
    >;

    fn components_builder(&self) -> Self::ComponentsBuilder {
        self.components()
    }

    fn add_ons(&self) -> Self::AddOns {
        self.mysticeti_add_ons(EthereumAddOns::default())
    }
}
