//! Runs consensus and execution of commits on top of the node's components.

use crate::{
    config::{ChainConfig, load_key},
    executor::{CommitExecutor, ExecutionStatus},
    network::ConsensusProtocol,
    node::MysticetiArgs,
    payload::{NodePayload, PoolPayload},
    rpc::{MysticetiApiServer, MysticetiRpc},
    service::{Channels, ConsensusService, serve_requests},
};
use eyre::{WrapErr, ensure, eyre};
use mysticeti_consensus::{DagConsensus, Mysticeti, RedbStore};
use reth_ethereum::{
    EthPrimitives,
    chainspec::ChainSpec,
    evm::primitives::{ConfigureEvm, NextBlockEnvAttributes},
    node::{
        EthEngineTypes,
        api::{AddOnsContext, FullNodeComponents, NodeAddOns, NodeTypes},
        builder::rpc::{EngineValidatorAddOn, RethRpcAddOns, RpcContext, RpcHooks},
    },
};
use std::{fmt::Display, sync::Arc};
use tokio::sync::watch;
use tracing::{info, warn};

/// Adds consensus and the `mysticeti_` RPC namespace to `Rpc`, the add-ons that serve RPC.
///
/// The node shuts down if consensus or execution fails.
#[derive(Debug)]
pub struct MysticetiAddOns<Rpc> {
    rpc: Rpc,
    args: MysticetiArgs,
    protocol: ConsensusProtocol,
}

impl<Rpc> MysticetiAddOns<Rpc> {
    pub(crate) const fn new(rpc: Rpc, args: MysticetiArgs, protocol: ConsensusProtocol) -> Self {
        Self {
            rpc,
            args,
            protocol,
        }
    }
}

impl<N, Rpc> NodeAddOns<N> for MysticetiAddOns<Rpc>
where
    N: FullNodeComponents<
            Types: NodeTypes<
                ChainSpec = ChainSpec,
                Primitives = EthPrimitives,
                Payload = EthEngineTypes,
            >,
            Evm: ConfigureEvm<NextBlockEnvCtx = NextBlockEnvAttributes>,
        >,
    Rpc: RethRpcAddOns<N>,
    Rpc::EthApi: 'static,
{
    type Handle = Rpc::Handle;

    async fn launch_add_ons(mut self, ctx: AddOnsContext<'_, N>) -> eyre::Result<Self::Handle> {
        ensure!(
            ctx.config.rpc.disable_auth_server && ctx.config.txpool.disable_blobs_support,
            "MysticetiNode::prepare_config was not called"
        );
        let config = ChainConfig::from_chain_spec(&ctx.config.chain)?;
        let committee = config.committee.clone();
        let key = self.args.key.as_deref().map(load_key).transpose()?;

        let path = ctx.config.datadir().data_dir().join("mysticeti.redb");
        let store = RedbStore::open(&path, committee.id())
            .wrap_err_with(|| format!("cannot open consensus database {}", path.display()))?;
        let store = Arc::new(store);
        let consensus = Mysticeti::new(committee.clone(), self.args.timing(), key, store.clone())?;
        let status = consensus.status();

        let peers = self.protocol.peers().clone();
        let inbound = self
            .protocol
            .take_inbound()
            .ok_or_else(|| eyre!("this MysticetiNode was launched before"))?;
        let (committed_tx, committed_rx) = watch::channel(status.last_commit_index);
        let (executed_tx, executed_rx) = watch::channel(ExecutionStatus::default());
        let (status_tx, status_rx) = watch::channel(status.clone());

        let api = MysticetiRpc {
            config: config.clone(),
            store: store.clone(),
            peers: peers.clone(),
            status: status_rx,
            executed: executed_rx.clone(),
        };
        // Keep the hook that may have been set through the node builder.
        let hooks = self.rpc.hooks_mut();
        let extend = std::mem::replace(&mut hooks.extend_rpc_modules, Box::new(()));
        hooks.extend_rpc_modules = Box::new(move |ctx: RpcContext<'_, N, Rpc::EthApi>| {
            ctx.modules.merge_configured(api.into_rpc())?;
            extend.extend_rpc_modules(ctx)
        });

        let node = ctx.node.clone();
        let engine = ctx.beacon_engine_handle.clone();
        let handle = self.rpc.launch_add_ons(ctx).await?;

        let payload = match status.authority {
            Some(authority) => {
                info!(target: "mysticeti", authority, "Running as validator");
                NodePayload::Validator(PoolPayload::new(
                    node.pool().clone(),
                    authority,
                    committee.size(),
                    *committee.params(),
                    executed_rx.clone(),
                ))
            }
            None => {
                warn!(target: "mysticeti", "No validator key, running as observer");
                NodePayload::Observer
            }
        };
        let (service, requests) = ConsensusService::new(
            consensus,
            payload,
            node.network().clone(),
            peers.clone(),
            inbound,
            Channels {
                status: status_tx,
                committed: committed_tx,
                executed: executed_rx,
            },
        );
        let executor = CommitExecutor::new(
            node.provider().clone(),
            node.evm_config().clone(),
            engine,
            store.clone(),
            config,
            committed_rx,
            executed_tx,
        )
        .ignore_votes_until(self.args.ignore_state_votes_until);

        // All of these do blocking disk I/O.
        let tasks = node.task_executor();
        tasks.spawn_critical_blocking_task(
            "mysticeti requests",
            serve_requests(store, peers, requests),
        );
        tasks.spawn_critical_blocking_task("mysticeti executor", async move {
            stop_node_on_error(executor.run().await);
        });
        tasks.spawn_critical_blocking_task("mysticeti consensus", async move {
            stop_node_on_error(service.run().await);
        });
        Ok(handle)
    }
}

/// Panicking is how a critical task makes reth shut down in an orderly way and exit with an error.
fn stop_node_on_error<E: Display>(result: Result<(), E>) {
    if let Err(err) = result {
        panic!("{err:#}");
    }
}

impl<N, Rpc> RethRpcAddOns<N> for MysticetiAddOns<Rpc>
where
    N: FullNodeComponents,
    Rpc: RethRpcAddOns<N>,
    Self: NodeAddOns<N, Handle = Rpc::Handle>,
{
    type EthApi = Rpc::EthApi;

    fn hooks_mut(&mut self) -> &mut RpcHooks<N, Self::EthApi> {
        self.rpc.hooks_mut()
    }
}

impl<N, Rpc> EngineValidatorAddOn<N> for MysticetiAddOns<Rpc>
where
    N: FullNodeComponents,
    Rpc: EngineValidatorAddOn<N>,
{
    type ValidatorBuilder = Rpc::ValidatorBuilder;

    fn engine_validator_builder(&self) -> Self::ValidatorBuilder {
        self.rpc.engine_validator_builder()
    }
}
