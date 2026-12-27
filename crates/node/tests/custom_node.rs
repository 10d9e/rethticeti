//! `MysticetiNode` can be customized through reth's node builder like in reth's examples.

use reth_ethereum::{
    chainspec::ChainSpec,
    evm::EthEvmConfig,
    node::{
        api::FullNodeTypes,
        builder::{BuilderContext, NodeBuilder, WithLaunchContext, components::ExecutorBuilder},
        node::EthereumAddOns,
    },
    provider::db::DatabaseEnv,
};
use rethticeti_node::{MysticetiArgs, MysticetiNode};

#[derive(Debug, Default, Clone, Copy)]
struct MyExecutorBuilder;

impl<N: FullNodeTypes<Types = MysticetiNode>> ExecutorBuilder<N> for MyExecutorBuilder {
    type EVM = EthEvmConfig;

    async fn build_evm(self, ctx: &BuilderContext<N>) -> eyre::Result<Self::EVM> {
        Ok(EthEvmConfig::ethereum(ctx.chain_spec()))
    }
}

/// Only has to compile.
async fn launch(
    mut builder: WithLaunchContext<NodeBuilder<DatabaseEnv, ChainSpec>>,
    args: MysticetiArgs,
) -> eyre::Result<()> {
    MysticetiNode::prepare_config(builder.config_mut())?;
    let node = MysticetiNode::new(args);
    let handle = builder
        .with_types::<MysticetiNode>()
        .with_components(node.components().executor(MyExecutorBuilder))
        .with_add_ons(node.mysticeti_add_ons(EthereumAddOns::default()))
        .launch()
        .await?;
    handle.wait_for_node_exit().await
}

#[test]
fn components_can_be_replaced() {
    let _ = launch;
}
