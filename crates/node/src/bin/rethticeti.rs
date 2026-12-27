//! The node binary: `reth`, but with Mysticeti instead of an external consensus client.

use clap::Parser;
use reth_ethereum::{
    chainspec::ChainSpec,
    cli::{chainspec::EthereumChainSpecParser, interface::Cli},
    evm::EthEvmConfig,
};
use rethticeti_node::{MysticetiArgs, MysticetiBlockConsensus, MysticetiNode};
use std::sync::Arc;

#[global_allocator]
static ALLOC: reth_ethereum::cli::allocator::Allocator =
    reth_ethereum::cli::allocator::new_allocator();

fn main() {
    reth_ethereum::cli::sigsegv_handler::install();

    // Used by commands other than `node`.
    let components = |chain_spec: Arc<ChainSpec>| {
        (
            EthEvmConfig::ethereum(chain_spec.clone()),
            Arc::new(MysticetiBlockConsensus::new(chain_spec)),
        )
    };
    let result = Cli::<EthereumChainSpecParser, MysticetiArgs>::parse()
        .run_with_components::<MysticetiNode>(components, async move |mut builder, args| {
            MysticetiNode::prepare_config(builder.config_mut())?;
            let handle = builder.node(MysticetiNode::new(args)).launch().await?;
            handle.wait_for_node_exit().await
        });
    if let Err(err) = result {
        eprintln!("Error: {err:?}");
        std::process::exit(1);
    }
}
