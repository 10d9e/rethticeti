//! Consensus transport: the `mysticeti/3` RLPx subprotocol.
//!
//! Consensus messages share reth's encrypted p2p connections. Peers do not have to be validators:
//! DAG blocks are signed by their author, so it does not matter who delivers them.

use alloy_primitives::bytes::{Buf, BufMut, BytesMut};
use alloy_rlp::{Decodable, Encodable};
use futures::{Stream, StreamExt};
use mysticeti_consensus::{BlockRef, SignedBlock};
use rand::seq::IteratorRandom;
use reth_ethereum::{
    chainspec::Hardforks,
    network::{
        EthNetworkPrimitives, NetworkHandle, NetworkManager, Peers, PeersInfo,
        api::{Direction, PeerId},
        eth_wire::{
            Capability, capability::SharedCapabilities, multiplex::ProtocolConnection,
            protocol::Protocol,
        },
        protocol::{ConnectionHandler, IntoRlpxSubProtocol, OnNotSupported, ProtocolHandler},
    },
    node::{
        api::{FullNodeTypes, NodeTypes, TxTy},
        builder::{BuilderContext, components::NetworkBuilder},
    },
    pool::{PoolPooledTx, PoolTransaction, TransactionPool},
};
use reth_network_peers::TrustedPeer;
use std::{
    collections::HashMap,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, info, trace};

/// Most blocks that can be requested at once.
pub(crate) const MAX_REQUESTED_BLOCKS: usize = 512;
/// Target size of messages that carry several blocks. RLPx frames are limited to 16 MiB.
pub(crate) const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Messages queued per peer. If a peer does not keep up, further messages to it are dropped: lost
/// blocks are fetched again on demand.
const OUTBOUND_QUEUE: usize = 256;
const INBOUND_QUEUE: usize = 4096;

/// How long to wait for a peer that is supposed to dial us before dialing it ourselves.
const DIAL_ANYWAY_AFTER: Duration = Duration::from_secs(15);

/// A `mysticeti/3` message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsensusMessage {
    /// New blocks, or the answer to [`Self::GetBlocks`]. Observers send empty ones as a sign of life.
    Blocks(Vec<SignedBlock>),
    /// Asks for specific blocks.
    GetBlocks(Vec<BlockRef>),
    /// Asks for the blocks following a position in `(round, author, digest)` order.
    GetRange(BlockRef),
    /// Answer to [`Self::GetRange`]. Empty if there are no more blocks.
    Range(Vec<SignedBlock>),
}

impl ConsensusMessage {
    /// Number of message ids.
    const COUNT: u8 = 4;

    fn protocol() -> Protocol {
        Protocol::new(Capability::new_static("mysticeti", 3), Self::COUNT)
    }

    /// `epoch` is the one that the blocks in the message belong to.
    fn encoded(&self, epoch: u64) -> BytesMut {
        let mut out = BytesMut::new();
        let (id, body): (u8, &dyn Encodable) = match self {
            Self::Blocks(blocks) => (0, blocks),
            Self::GetBlocks(references) => (1, references),
            Self::GetRange(cursor) => (2, cursor),
            Self::Range(blocks) => (3, blocks),
        };
        out.reserve(9 + body.length());
        out.put_u8(id);
        out.put_u64(epoch);
        body.encode(&mut out);
        out
    }

    fn decode(mut buf: &[u8]) -> alloy_rlp::Result<(u64, Self)> {
        if buf.len() < 9 {
            return Err(alloy_rlp::Error::InputTooShort);
        }
        let id = buf.get_u8();
        let epoch = buf.get_u64();
        let message = match id {
            0 => Self::Blocks(Decodable::decode(&mut buf)?),
            1 => Self::GetBlocks(Decodable::decode(&mut buf)?),
            2 => Self::GetRange(Decodable::decode(&mut buf)?),
            3 => Self::Range(Decodable::decode(&mut buf)?),
            _ => return Err(alloy_rlp::Error::Custom("unknown message id")),
        };
        if !buf.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok((epoch, message))
    }
}

#[derive(Debug)]
struct PeerHandle {
    connection: u64,
    /// Holds encoded messages, so a broadcast is only serialized once.
    outbound: mpsc::Sender<BytesMut>,
    last_heard: Instant,
}

/// The currently connected peers that speak the consensus protocol.
#[derive(Clone, Debug, Default)]
pub struct ConsensusPeers(Arc<Mutex<HashMap<PeerId, PeerHandle>>>);

impl ConsensusPeers {
    fn lock(&self) -> MutexGuard<'_, HashMap<PeerId, PeerHandle>> {
        // The map is never left in an inconsistent state.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn count(&self) -> usize {
        self.lock().len()
    }

    fn contains(&self, peer: &PeerId) -> bool {
        self.lock().contains_key(peer)
    }

    pub(crate) fn random(&self) -> Option<PeerId> {
        self.lock().keys().choose(&mut rand::rng()).copied()
    }

    /// Peers that have not sent anything for `duration`.
    pub(crate) fn silent_for(&self, duration: Duration) -> Vec<PeerId> {
        self.lock()
            .iter()
            .filter(|(_, handle)| handle.last_heard.elapsed() >= duration)
            .map(|(peer, _)| *peer)
            .collect()
    }

    fn heard_from(&self, peer: &PeerId) {
        if let Some(handle) = self.lock().get_mut(peer) {
            handle.last_heard = Instant::now();
        }
    }

    /// Queues a message. Returns `false` if the peer is gone or too slow.
    pub(crate) fn send(&self, peer: &PeerId, epoch: u64, message: &ConsensusMessage) -> bool {
        let Some(outbound) = self.lock().get(peer).map(|peer| peer.outbound.clone()) else {
            return false;
        };
        outbound.try_send(message.encoded(epoch)).is_ok()
    }

    pub(crate) fn broadcast(&self, epoch: u64, message: &ConsensusMessage) {
        let encoded = message.encoded(epoch);
        for (peer, handle) in self.lock().iter() {
            if handle.outbound.try_send(encoded.clone()).is_err() {
                trace!(target: "mysticeti::net", %peer, "Dropped broadcast to slow peer");
            }
        }
    }
}

/// Sender, epoch and content.
pub(crate) type InboundMessage = (PeerId, u64, ConsensusMessage);
pub(crate) type Inbound = mpsc::Receiver<InboundMessage>;

/// Announces the consensus protocol on every connection.
#[derive(Clone, Debug)]
pub struct ConsensusProtocol {
    peers: ConsensusPeers,
    inbound: mpsc::Sender<InboundMessage>,
    /// The other end of `inbound`, until the consensus service takes it.
    receiver: Arc<Mutex<Option<Inbound>>>,
    next_connection: Arc<AtomicU64>,
}

impl ConsensusProtocol {
    pub(crate) fn new() -> Self {
        let (inbound, receiver) = mpsc::channel(INBOUND_QUEUE);
        Self {
            peers: Default::default(),
            inbound,
            receiver: Arc::new(Mutex::new(Some(receiver))),
            next_connection: Default::default(),
        }
    }

    pub(crate) const fn peers(&self) -> &ConsensusPeers {
        &self.peers
    }

    /// The messages from all peers. `None` if they were taken already.
    pub(crate) fn take_inbound(&self) -> Option<Inbound> {
        self.receiver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

impl ProtocolHandler for ConsensusProtocol {
    type ConnectionHandler = Self;

    fn on_incoming(&self, _socket_addr: SocketAddr) -> Option<Self> {
        Some(self.clone())
    }

    fn on_outgoing(&self, _socket_addr: SocketAddr, _peer_id: PeerId) -> Option<Self> {
        Some(self.clone())
    }
}

impl ConnectionHandler for ConsensusProtocol {
    type Connection = ConsensusConnection;

    fn protocol(&self) -> Protocol {
        ConsensusMessage::protocol()
    }

    fn on_unsupported_by_peer(
        self,
        _supported: &SharedCapabilities,
        _direction: Direction,
        _peer_id: PeerId,
    ) -> OnNotSupported {
        OnNotSupported::KeepAlive
    }

    fn into_connection(
        self,
        _direction: Direction,
        peer: PeerId,
        conn: ProtocolConnection,
    ) -> ConsensusConnection {
        let (outbound, receiver) = mpsc::channel(OUTBOUND_QUEUE);
        let connection = self.next_connection.fetch_add(1, Ordering::Relaxed);
        self.peers.lock().insert(
            peer,
            PeerHandle {
                connection,
                outbound,
                last_heard: Instant::now(),
            },
        );
        debug!(target: "mysticeti::net", %peer, "Consensus peer connected");
        ConsensusConnection {
            peer,
            connection,
            peers: self.peers,
            inbound: self.inbound,
            outbound: ReceiverStream::new(receiver),
            conn,
        }
    }
}

/// Shovels messages between an RLPx connection and the consensus service.
#[derive(Debug)]
pub struct ConsensusConnection {
    peer: PeerId,
    connection: u64,
    peers: ConsensusPeers,
    inbound: mpsc::Sender<InboundMessage>,
    outbound: ReceiverStream<BytesMut>,
    conn: ProtocolConnection,
}

impl Stream for ConsensusConnection {
    type Item = BytesMut;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<BytesMut>> {
        let this = self.get_mut();
        while let Poll::Ready(message) = this.conn.poll_next_unpin(cx) {
            let Some(message) = message else {
                return Poll::Ready(None);
            };
            match ConsensusMessage::decode(&message) {
                Ok((epoch, message)) => {
                    this.peers.heard_from(&this.peer);
                    if this.inbound.try_send((this.peer, epoch, message)).is_err() {
                        trace!(target: "mysticeti::net", peer = %this.peer, "Inbound queue full");
                    }
                }
                Err(err) => {
                    debug!(target: "mysticeti::net", peer = %this.peer, %err, "Malformed message");
                    return Poll::Ready(None);
                }
            }
        }
        this.outbound.poll_next_unpin(cx)
    }
}

impl Drop for ConsensusConnection {
    fn drop(&mut self) {
        let mut peers = self.peers.lock();
        // The peer may have reconnected before the old connection was torn down.
        if peers
            .get(&self.peer)
            .is_some_and(|peer| peer.connection == self.connection)
        {
            peers.remove(&self.peer);
            debug!(target: "mysticeti::net", peer = %self.peer, "Consensus peer disconnected");
        }
    }
}

/// Splits trusted peers into those that we dial and those that dial us. Both sides of each pair
/// come to the same conclusion.
fn split_peers(own_id: PeerId, peers: Vec<TrustedPeer>) -> (Vec<TrustedPeer>, Vec<TrustedPeer>) {
    peers
        .into_iter()
        .filter(|peer| peer.id != own_id)
        .partition(|peer| own_id < peer.id)
}

/// Builds the regular Ethereum network with the consensus protocol on top.
#[derive(Clone, Debug)]
pub struct MysticetiNetworkBuilder {
    pub(crate) protocol: ConsensusProtocol,
}

impl<Node, Pool> NetworkBuilder<Node, Pool> for MysticetiNetworkBuilder
where
    Node: FullNodeTypes<Types: NodeTypes<ChainSpec: Hardforks, Primitives = reth_ethereum::EthPrimitives>>,
    Pool: TransactionPool<
            Transaction: PoolTransaction<
                Consensus = TxTy<Node::Types>,
                Pooled = <EthNetworkPrimitives as reth_ethereum::network::NetworkPrimitives>::PooledTransaction,
            >,
        > + Unpin
        + 'static,
    PoolPooledTx<Pool>: Send,
{
    type Network = NetworkHandle<EthNetworkPrimitives>;

    async fn build_network(
        self,
        ctx: &BuilderContext<Node>,
        pool: Pool,
    ) -> eyre::Result<Self::Network> {
        let mut config = ctx.network_config()?;
        let connected = self.protocol.peers().clone();
        config.extra_protocols.push(self.protocol.into_rlpx_sub_protocol());
        // The defaults suit a large public network, where a lost peer is easily replaced. Here a
        // lost connection to a validator hurts until it is re-established.
        let peers = &mut config.peers_config;
        peers.refill_slots_interval = Duration::from_secs(1);
        peers.backoff_durations.low = Duration::from_secs(1);
        peers.backoff_durations.medium = Duration::from_secs(2);
        peers.backoff_durations.high = Duration::from_secs(4);
        peers.backoff_durations.max = Duration::from_secs(4);
        // Also how long to wait before dialing a peer again that shut down properly.
        peers.incoming_ip_throttle_duration = Duration::from_secs(1);
        // Peers given by name may start later than we do, or come back with another address.
        peers.trusted_nodes_resolution_interval = Duration::from_secs(5);
        peers.backoff_durations.low = Duration::from_secs(1);
        peers.backoff_durations.medium = Duration::from_secs(3);
        peers.backoff_durations.high = Duration::from_secs(10);
        peers.backoff_durations.max = Duration::from_secs(30);

        // If two nodes dial each other at the same time, both connections are dropped, and nodes
        // that were started together would do that over and over again. So only one side dials.
        let own_id = config.hello_message.id;
        let (dialed, awaited) = split_peers(own_id, std::mem::take(&mut peers.trusted_nodes));
        // Peers remembered from the last run would be dialed as well, maybe at an old address.
        peers
            .persisted_peers
            .retain(|peer| awaited.iter().chain(&dialed).all(|p| p.id != peer.record.id));
        peers.trusted_nodes = dialed;

        let handle = ctx.start_network(NetworkManager::builder(config).await?, pool);
        for peer in &awaited {
            handle.add_trusted_peer_id(peer.id);
        }
        let network = handle.clone();
        ctx.task_executor().spawn_task(async move {
            // The other side may be unable to reach us, for example because of a firewall.
            tokio::time::sleep(DIAL_ANYWAY_AFTER).await;
            for peer in awaited {
                if !connected.contains(&peer.id) {
                    debug!(target: "mysticeti::net", %peer, "Peer did not connect, dialing it");
                    network.add_trusted_peer_node(peer);
                }
            }
        });
        info!(target: "mysticeti::net", enode = %handle.local_node_record(), "P2P networking initialized");
        Ok(handle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{B256, Bytes};
    use mysticeti_consensus::{DagBlock, StateVote};

    #[test]
    fn exactly_one_side_dials() {
        let peers: Vec<TrustedPeer> = (1..=4)
            .map(|id| {
                let id = PeerId::repeat_byte(id);
                format!("enode://{id:x}@node:30303")
                    .replace("0x", "")
                    .parse()
                    .unwrap()
            })
            .collect();
        let dials = |from: &TrustedPeer, to: &TrustedPeer| {
            let (dialed, awaited) = split_peers(from.id, peers.clone());
            assert_eq!(dialed.len() + awaited.len(), peers.len() - 1);
            assert_ne!(dialed.contains(to), awaited.contains(to));
            dialed.contains(to)
        };
        for a in &peers {
            for b in peers.iter().filter(|b| b.id != a.id) {
                assert_ne!(dials(a, b), dials(b, a));
            }
        }
    }

    #[test]
    fn messages_round_trip() {
        let block = SignedBlock {
            block: DagBlock {
                round: 3,
                author: 1,
                timestamp_ms: 5,
                parents: vec![BlockRef::genesis(1), BlockRef::genesis(0)],
                transactions: vec![Bytes::from_static(b"tx"), Bytes::new()],
                state_vote: Some(StateVote {
                    height: 4,
                    digest: B256::repeat_byte(5),
                }),
            },
            signature: [7; 64].into(),
        };
        let reference = BlockRef {
            round: 1,
            author: 2,
            digest: B256::repeat_byte(3),
        };
        for message in [
            ConsensusMessage::Blocks(vec![block.clone(), block.clone()]),
            ConsensusMessage::GetBlocks(vec![reference]),
            ConsensusMessage::GetRange(reference),
            ConsensusMessage::Range(vec![]),
            ConsensusMessage::Range(vec![block]),
        ] {
            let encoded = message.encoded(7);
            assert_eq!(ConsensusMessage::decode(&encoded).unwrap(), (7, message));
            for length in 0..encoded.len() {
                assert!(ConsensusMessage::decode(&encoded[..length]).is_err());
            }
            let mut trailing = encoded.clone();
            trailing.put_u8(0);
            assert!(ConsensusMessage::decode(&trailing).is_err());
        }
        assert!(ConsensusMessage::decode(&[4, 0, 0, 0, 0, 0, 0, 0, 0, 0xc0]).is_err());
    }
}
