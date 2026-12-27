//! Runs consensus and execution of commits on top of the node's components.

use crate::{
    config::{ChainConfig, load_key},
    epoch::{Epoch, Epochs},
    executor::{CommitExecutor, ExecutionStatus, ExecutorChannels, validator_storage},
    network::ConsensusProtocol,
    node::MysticetiArgs,
    payload::{NodePayload, PoolPayload},
    rpc::{MysticetiApiServer, MysticetiRpc},
    service::{Channels, ConsensusService, Progress, ServiceStatus, serve_requests},
};
use eyre::{ensure, eyre};
use mysticeti_consensus::Mysticeti;
use reth_ethereum::{
    EthPrimitives,
    chainspec::ChainSpec,
    evm::primitives::{ConfigureEvm, NextBlockEnvAttributes},
    node::{
        EthEngineTypes,
        api::{AddOnsContext, FullNodeComponents, NodeAddOns, NodeTypes},
        builder::rpc::{EngineValidatorAddOn, RethRpcAddOns, RpcContext, RpcHooks},
    },
    provider::{BlockReaderIdExt, HeaderProvider},
    storage::StateProviderFactory,
};
use std::fmt::Display;
use tokio::sync::{mpsc, watch};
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
        let key = self.args.key.as_deref().map(load_key).transpose()?;

        let provider = ctx.node.provider();
        let head = provider
            .latest_header()?
            .ok_or_else(|| eyre!("no genesis block"))?;
        let state = provider.state_by_block_hash(head.hash())?;
        let epochs = Epochs::restore(
            ctx.config.datadir().data_dir().join("mysticeti"),
            config.clone(),
            head.header(),
            |slot| Ok(validator_storage(state.as_ref(), slot)?),
            |number| {
                provider
                    .header_by_number(number)?
                    .ok_or_else(|| eyre!("header {number} is missing"))
            },
        )?;
        drop(state);

        let peers = self.protocol.peers().clone();
        let inbound = self
            .protocol
            .take_inbound()
            .ok_or_else(|| eyre!("this MysticetiNode was launched before"))?;
        let (committed_tx, committed_rx) = watch::channel(Progress {
            epoch: 0,
            commit: 0,
        });
        let (executed_tx, executed_rx) = watch::channel(ExecutionStatus::default());
        let (status_tx, status_rx) = watch::channel(ServiceStatus::default());
        let (epoch_tx, epoch_rx) = mpsc::unbounded_channel();

        let api = MysticetiRpc {
            epochs: epochs.clone(),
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

        if key.is_none() {
            warn!(target: "mysticeti", "No validator key, running as observer");
        }
        let (pool, executed) = (node.pool().clone(), executed_rx.clone());
        let timing = self.args.timing();
        let start_epoch = move |epoch: &Epoch| {
            let committee = &epoch.committee;
            let authority = key
                .as_ref()
                .and_then(|key| committee.index_of(&key.verifying_key()));
            info!(
                target: "mysticeti",
                epoch = epoch.number, validators = committee.size(), ?authority, "Entering epoch"
            );
            if key.is_some() && authority.is_none() {
                warn!(target: "mysticeti", "Not in the validator set, running as observer");
            }
            let payload = match authority {
                Some(authority) => NodePayload::Validator(PoolPayload::new(
                    pool.clone(),
                    authority,
                    committee.size(),
                    *committee.params(),
                    executed.clone(),
                )),
                None => NodePayload::Observer,
            };
            let key = key.clone().filter(|_| authority.is_some());
            let consensus = Mysticeti::new(committee.clone(), timing, key, epoch.store.clone())?;
            Ok((consensus, payload))
        };
        let (service, requests) = ConsensusService::new(
            &epochs.current(),
            start_epoch,
            node.network().clone(),
            peers.clone(),
            inbound,
            Channels {
                status: status_tx,
                committed: committed_tx,
                executed: executed_rx,
                epochs: epoch_rx,
            },
        )?;
        let executor = CommitExecutor::new(
            node.provider().clone(),
            node.evm_config().clone(),
            engine,
            config,
            epochs.clone(),
            ExecutorChannels {
                epoch_started: epoch_tx,
                committed: committed_rx,
                executed: executed_tx,
            },
        )
        .ignore_votes_until(self.args.ignore_state_votes_until);

        // All of these do blocking disk I/O.
        let tasks = node.task_executor();
        tasks.spawn_critical_blocking_task(
            "mysticeti requests",
            serve_requests(epochs, peers, requests),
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
