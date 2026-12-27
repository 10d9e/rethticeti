# rethticeti

An EVM chain built with the [reth](https://github.com/paradigmxyz/reth) SDK (v2.11.0) in which
[Mysticeti](https://arxiv.org/abs/2310.14821), a DAG-based BFT protocol, takes the place of the
beacon chain. Validators order transactions by jointly building a DAG of signed blocks; every node
derives the same EVM blocks from it. There are no reorgs. Validators also vote on the resulting
state, and a node whose state is wrong stops.

> Experimental and unaudited. Do not secure anything of value with it.

## Try it

Needs Rust 1.96. `scripts/e2e.py` also needs Python 3 and [foundry](https://getfoundry.sh)'s `cast`.

```bash
cargo build --release
scripts/localnet.sh start 4 1     # 4 validators, 1 observer; RPC on ports 8545 to 8549
scripts/localnet.sh status
cast send --rpc-url http://127.0.0.1:8545 --value 1ether \
  --private-key 0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80 \
  0x000000000000000000000000000000000000dEaD
scripts/localnet.sh stop
```

The network lives in `./localnet`; delete it to start over. The key above is a publicly known
development key that the generated genesis funds.

### With Docker

```bash
docker compose up --build --wait  # the same network in containers, also on ports 8545 to 8549
docker compose down -v            # stop and delete it
```

The first build takes several minutes. `NETWORK_DELAY="50ms 5ms"` in front of `docker compose up`
adds that latency and jitter to everything the nodes send. See `compose.yaml` for more options.

## How it works

```text
 tx pool ─▶ PoolPayload ─▶ ┌──────────────────┐ commits ┌────────────────┐ newPayload + FCU
                           │ ConsensusService ├────────▶│ CommitExecutor ├─────────────────▶ reth
 peers ◀── mysticeti/2 ──▶ │ : DagConsensus   │ (redb)  └────────────────┘                  engine
           over RLPx       └──────────────────┘
```

**`crates/consensus`** is the protocol, without any I/O or knowledge of the EVM.

* `DagConsensus` is the consensus trait. An implementation is a deterministic state machine: blocks
  and the current time go in; proposals, fetch requests and a sequence of `CommittedSubDag`s come
  out. `ConsensusService` can drive any implementation.
* `Mysticeti` implements it with the uncertified DAG and commit rule of Mysticeti-C. Each round
  has one or more leaders; a leader commits after three message delays, through a quorum of
  certificates or indirectly through a later leader (`committer.rs`).

* `StateTally` compares the state votes in commits with the local state.

**`crates/node`** connects it to reth. `MysticetiNode` implements the node builder's `Node` trait, so
it is launched like any other reth node:

```rust
MysticetiNode::prepare_config(builder.config_mut())?;
let handle = builder.node(MysticetiNode::new(args)).launch().await?;
handle.wait_for_node_exit().await
```

| Part | Ethereum node | `MysticetiNode` |
| --- | --- | --- |
| Pool, EVM | `EthereumPoolBuilder`, `EthereumExecutorBuilder` | the same |
| Consensus | `EthereumConsensusBuilder` | `MysticetiConsensusBuilder` |
| Network | `EthereumNetworkBuilder` | `MysticetiNetworkBuilder` |
| Payload builder | `BasicPayloadServiceBuilder` | none, blocks are derived from commits |
| Add-ons | `EthereumAddOns` | `MysticetiAddOns<EthereumAddOns>` |

To customize it, e.g. with precompiles as in reth's `custom-evm` example, replace a component:

```rust
let node = MysticetiNode::new(args);
builder
    .with_types::<MysticetiNode>()
    .with_components(node.components().executor(MyExecutorBuilder::default()))
    .with_add_ons(node.mysticeti_add_ons(EthereumAddOns::default()))
```

* `MysticetiBlockConsensus` implements reth's `HeaderValidator`, `Consensus` and `FullConsensus`.
* Consensus messages are an RLPx subprotocol, so there is one port and one encrypted transport. Of
  two nodes that trust each other, the one with the lower node ID dials; the other one only does so
  if it is not connected after 15 seconds. Peers that are silent for 10 seconds are disconnected.
* `MysticetiAddOns` starts the consensus service, the executor and the `mysticeti_` RPC namespace.
* `CommitExecutor` turns commits into EVM blocks, skipping invalid transactions. Large commits are
  split over several blocks. Without transactions there is one empty block per second.

EVM headers differ from Ethereum in what some fields mean:

| Field | Content |
| --- | --- |
| `extraData` | Commit index (8 bytes) and position in the commit (4 bytes). Restarting nodes resume from here. |
| `parentBeaconBlockRoot` | Digest of the commit, also available to contracts through EIP-4788 |
| `mixHash` / `PREVRANDAO` | Hash of the commit digest. The leader can bias it; do not use it for lotteries. |
| `timestamp` | Stake-weighted median of validator clocks. Consecutive blocks can have the same one. |
| `miner` | `feeRecipient` of the validator that led the commit |

### State votes

Every DAG block carries the number and hash of the last EVM block its author executed. The hash
covers the state root, the receipts and all earlier blocks. Votes count once they are committed, so
all nodes see the same ones.

* `finalized` is the highest block for which votes of a quorum match the local one. `latest` and
  `safe` are already irreversible in terms of order, but not yet confirmed in terms of results.
* A node stops with an error if validators with more than a third of the stake contradict it, since
  a quorum can then no longer agree with it. Fewer cannot stop anyone; they are logged and listed
  in `mysticeti_status` as `contradictingValidators`.

Votes compare execution between nodes. They do not show which side is right.

#### Diverging validators

**A single node stopped:** make sure that it runs the right version and genesis file, delete
everything in its data directory *except* `mysticeti.redb` (and keys, if you keep them there), and
start it. It executes the chain again.

**The chain stopped**, because more than a third of the stake was wrong: some nodes stop with the
error, and the others may keep running without being able to commit anything. Stop all of them, find out which side is
right and repair the others as above. Their old votes remain in the history, so every node also
needs `--mysticeti.ignore-state-votes-until <commit>`, with a commit some hundred after the one in
the error message. Votes up to there are not checked, so choose it no higher than necessary. Nodes
that replay the chain later need the option, too.

## Configuration

The validator set is part of the genesis file, under `config.mysticeti`:

```json
{
  "validators": [{ "publicKey": "0x…", "stake": 1, "feeRecipient": "0x…" }],
  "leadersPerRound": 1,
  "gcDepth": 64,
  "maxBlockTransactions": 10000,
  "maxBlockBytes": 1048576,
  "emptyBlockIntervalSecs": 1
}
```

Everything but `validators` is optional. All values have to be the same on all nodes; signatures
are bound to them, so nodes with different values reject each other's blocks.

`rethticeti node` takes the same options as `reth node`, plus `--mysticeti.key` (without it, the
node observes), `--mysticeti.leader-timeout-ms`, `--mysticeti.min-round-interval-ms` and
`--mysticeti.ignore-state-votes-until`. The RPC namespace `mysticeti` has `mysticeti_status`, `mysticeti_committee` and `mysticeti_getCommit`.
`rethticeti-testnet --help` shows how to generate keys and a genesis.

## Tests

```bash
cargo test
scripts/e2e.py         # real nodes: crashes, quorum loss, lost databases, congestion, diverging state
scripts/docker_e2e.py  # containers: partitions, frozen nodes, latency, packet loss, new addresses
cargo bench -p mysticeti-consensus --bench consensus   # see BENCHMARKS.md
```

`e2e.py` uses debug binaries unless `PROFILE=release` is set. Both scripts take the names of
scenarios to run; the first line of each explains how.

`crates/consensus/tests/simulation.rs` runs networks with message loss, partitions, crashes and
equivocating validators in simulated time. Failures print the seed that reproduces them.

## Limitations

* The validator set is fixed at genesis. There is no staking, slashing or key rotation.
* Consensus history is never pruned, and new nodes replay it from the start. There is no snapshot
  sync, so `mysticeti.redb` grows by a few kilobytes per round even without transactions.
* Wrong state votes have no consequences for a validator other than being reported.
* A validator that loses `mysticeti.redb` recovers its blocks from peers, but could sign
  conflicting ones until then. That is tolerated like any other fault, i.e. for less than a third
  of the stake at a time. Never run two nodes with the same key.
* Blob transactions are rejected, and the Engine API is disabled.

## Upgrading reth

Change the `tag` of all reth dependencies in `Cargo.toml` and copy the `[patch]` sections from
reth's `Cargo.toml` of that version; Cargo does not inherit them. v2.12 needs Rust 1.100.
