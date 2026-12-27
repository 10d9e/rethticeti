//! Drives a [`DagConsensus`] implementation: networking, timers and synchronization.

use crate::{
    executor::ExecutionStatus,
    network::{
        ConsensusMessage, ConsensusPeers, Inbound, MAX_REQUESTED_BLOCKS, MAX_RESPONSE_BYTES,
    },
};
use mysticeti_consensus::{
    BlockRef, ConsensusFault, ConsensusStatus, DagConsensus, DagStore, PayloadSource, ProposalTime,
    RedbStore, SignedBlock, StoreError,
};
use reth_ethereum::network::api::{PeerId, Peers, ReputationChangeKind};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tracing::{debug, error, warn};

/// How often to ask for missing blocks.
const FETCH_INTERVAL: Duration = Duration::from_millis(100);
/// When to repeat our last block. Covers lost messages and newly connected peers.
const RETRANSMIT_INTERVAL: Duration = Duration::from_secs(1);
/// When to drop the connection to a peer. Everyone sends something every [`RETRANSMIT_INTERVAL`], so
/// it must be dead. TCP and reth take more than a minute to notice, e.g. after a network outage.
const SILENCE_TIMEOUT: Duration = Duration::from_secs(10);
/// When to give up on a peer that does not answer a range request.
const SYNC_TIMEOUT: Duration = Duration::from_secs(5);
/// Do not sync further ahead of execution than this many commits.
const MAX_SYNC_BACKLOG: u64 = 256;
/// Most messages to process before proposing and committing.
const MAX_BATCH: usize = 256;
/// Requests queued for [`serve_requests`].
const REQUEST_QUEUE: usize = 256;

/// The consensus event loop.
pub(crate) struct ConsensusService<C, P, N> {
    consensus: C,
    payload: P,
    network: N,
    peers: ConsensusPeers,
    inbound: Inbound,
    requests: mpsc::Sender<(PeerId, ConsensusMessage)>,
    status: watch::Sender<ConsensusStatus>,
    committed: watch::Sender<u64>,
    executed: watch::Receiver<ExecutionStatus>,
    /// The peer we currently stream old rounds from, and when we expect its next answer.
    sync: Option<(PeerId, Instant)>,
    next_fetch: Instant,
    next_retransmit: Instant,
}

/// Channels that connect the consensus service to the rest of the node.
pub(crate) struct Channels {
    pub(crate) status: watch::Sender<ConsensusStatus>,
    pub(crate) committed: watch::Sender<u64>,
    pub(crate) executed: watch::Receiver<ExecutionStatus>,
}

impl<C, P, N> ConsensusService<C, P, N>
where
    C: DagConsensus,
    P: PayloadSource,
    N: Peers,
{
    /// Also returns the requests by peers, which have to be passed to [`serve_requests`].
    pub(crate) fn new(
        consensus: C,
        payload: P,
        network: N,
        peers: ConsensusPeers,
        inbound: Inbound,
        channels: Channels,
    ) -> (Self, mpsc::Receiver<(PeerId, ConsensusMessage)>) {
        let (requests, request_receiver) = mpsc::channel(REQUEST_QUEUE);
        let Channels {
            status,
            committed,
            executed,
        } = channels;
        let now = Instant::now();
        let service = Self {
            consensus,
            payload,
            network,
            peers,
            inbound,
            requests,
            status,
            committed,
            executed,
            sync: None,
            next_fetch: now,
            next_retransmit: now,
        };
        (service, request_receiver)
    }

    /// Runs until the network shuts down or consensus fails.
    pub(crate) async fn run(mut self) -> Result<(), ConsensusFault> {
        loop {
            self.advance()?;
            let wakeup = self.next_wakeup();

            tokio::select! {
                message = self.inbound.recv() => {
                    let Some((peer, message)) = message else { return Ok(()) };
                    self.on_message(peer, message)?;
                    for _ in 1..MAX_BATCH {
                        let Ok((peer, message)) = self.inbound.try_recv() else { break };
                        self.on_message(peer, message)?;
                    }
                }
                () = tokio::time::sleep_until(wakeup) => {}
            }
        }
    }

    /// Does everything that is due: commit, propose, fetch, retransmit.
    fn advance(&mut self) -> Result<(), ConsensusFault> {
        self.commit()?;
        if let Some(block) = self.consensus.try_propose(now_ms(), &mut self.payload)? {
            self.broadcast_own(vec![block.signed().clone()]);
            // Our own block may complete a certificate.
            self.commit()?;
        }

        let now = Instant::now();
        if now >= self.next_fetch {
            self.fetch_missing();
            self.next_fetch = now + FETCH_INTERVAL;
        }
        if now >= self.next_retransmit {
            for peer in self.peers.silent_for(SILENCE_TIMEOUT) {
                debug!(target: "mysticeti", %peer, "Peer is silent, disconnecting");
                self.network.disconnect_peer(peer);
            }
            let block = self.consensus.own_last_block();
            let blocks = block.map(|block| block.signed().clone());
            self.broadcast_own(blocks.into_iter().collect());
        }
        if self.sync.is_some_and(|(_, deadline)| now >= deadline) {
            self.sync = None;
        }
        self.status.send_if_modified(|status| {
            let new = self.consensus.status();
            let modified = *status != new;
            *status = new;
            modified
        });
        Ok(())
    }

    fn next_wakeup(&self) -> Instant {
        let mut wakeup = self.next_fetch;
        if let ProposalTime::At(at) = self.consensus.next_proposal() {
            let delay = Duration::from_millis(at.saturating_sub(now_ms()));
            wakeup = wakeup.min(Instant::now() + delay);
        }
        wakeup
    }

    fn commit(&mut self) -> Result<(), ConsensusFault> {
        for commit in self.consensus.try_commit(now_ms())? {
            debug!(
                target: "mysticeti",
                index = commit.record.index, leader = %commit.record.leader,
                blocks = commit.blocks.len(), "Committed"
            );
            self.payload.on_commit(&commit);
            // The executor reads the commit from the store. This way it does not matter how far
            // it is behind.
            self.committed.send_replace(commit.record.index);
        }
        Ok(())
    }

    fn broadcast_own(&mut self, blocks: Vec<SignedBlock>) {
        self.peers.broadcast(&ConsensusMessage::Blocks(blocks));
        self.next_retransmit = Instant::now() + RETRANSMIT_INTERVAL;
    }

    fn fetch_missing(&self) {
        let mut missing = self.consensus.missing();
        // While syncing, most missing blocks arrive on their own.
        if missing.is_empty() || self.sync.is_some() && missing.len() > MAX_REQUESTED_BLOCKS {
            return;
        }
        missing.truncate(MAX_REQUESTED_BLOCKS);
        // A random peer each time, so no faulty peer can keep us from making progress.
        if let Some(peer) = self.peers.random() {
            self.peers
                .send(&peer, &ConsensusMessage::GetBlocks(missing));
        }
    }

    fn on_message(
        &mut self,
        peer: PeerId,
        message: ConsensusMessage,
    ) -> Result<(), ConsensusFault> {
        match message {
            ConsensusMessage::Blocks(blocks) => {
                let lagging = self.process(peer, blocks)?;
                if lagging && self.sync.is_none() {
                    let round = self.consensus.status().round;
                    debug!(target: "mysticeti", round, %peer, "Fell behind, syncing");
                    self.request_range(peer, BlockRef::round_start(round.saturating_sub(1)));
                }
            }
            ConsensusMessage::Range(blocks) => {
                if self.sync.is_none_or(|(expected, _)| expected != peer) {
                    return Ok(());
                }
                self.sync = None;
                // The peer sends blocks in order, so this is where the next batch starts.
                let last = blocks.last().map(|signed| BlockRef {
                    round: signed.block.round,
                    author: signed.block.author,
                    digest: signed.block.digest(),
                });
                self.process(peer, blocks)?;
                self.commit()?;
                if let Some(last) = last {
                    self.request_range(peer, last);
                }
            }
            request @ (ConsensusMessage::GetBlocks(_) | ConsensusMessage::GetRange(_)) => {
                // If we are overloaded the peer will ask someone else.
                let _ = self.requests.try_send((peer, request));
            }
        }
        Ok(())
    }

    /// Returns whether we are too far behind to use the blocks.
    fn process(&mut self, peer: PeerId, blocks: Vec<SignedBlock>) -> Result<bool, ConsensusFault> {
        let result = self.consensus.process_blocks(now_ms(), blocks)?;
        if let Some(err) = result.invalid.first() {
            warn!(target: "mysticeti", %peer, %err, "Peer sent an invalid block");
            self.network
                .reputation_change(peer, ReputationChangeKind::BadBlock);
        }
        Ok(result.lagging)
    }

    fn request_range(&mut self, peer: PeerId, cursor: BlockRef) {
        // Wait for execution to catch up. Sync restarts with the next block we receive.
        let backlog = self
            .committed
            .borrow()
            .saturating_sub(self.executed.borrow().commit);
        if backlog <= MAX_SYNC_BACKLOG
            && self.peers.send(&peer, &ConsensusMessage::GetRange(cursor))
        {
            self.sync = Some((peer, Instant::now() + SYNC_TIMEOUT));
        }
    }
}

/// Answers block requests from the store, independently of the consensus loop.
pub(crate) async fn serve_requests(
    store: Arc<RedbStore>,
    peers: ConsensusPeers,
    mut requests: mpsc::Receiver<(PeerId, ConsensusMessage)>,
) {
    while let Some((peer, request)) = requests.recv().await {
        match answer(&store, request) {
            Ok(Some(response)) => {
                peers.send(&peer, &response);
            }
            Ok(None) => {}
            Err(err) => error!(target: "mysticeti", %err, "Failed to serve blocks"),
        }
    }
}

fn answer(
    store: &RedbStore,
    request: ConsensusMessage,
) -> Result<Option<ConsensusMessage>, StoreError> {
    Ok(match request {
        ConsensusMessage::GetBlocks(references) => {
            let mut blocks = Vec::new();
            let mut bytes = 0;
            for reference in references.iter().take(MAX_REQUESTED_BLOCKS) {
                let Some(block) = store.block(reference)? else {
                    continue;
                };
                bytes += block.transactions.iter().map(|tx| tx.len()).sum::<usize>();
                if bytes > MAX_RESPONSE_BYTES && !blocks.is_empty() {
                    break;
                }
                blocks.push(block.signed().clone());
            }
            (!blocks.is_empty()).then_some(ConsensusMessage::Blocks(blocks))
        }
        ConsensusMessage::GetRange(cursor) => {
            let blocks = store.blocks_after(cursor, MAX_RESPONSE_BYTES)?;
            let blocks = blocks.iter().map(|block| block.signed().clone()).collect();
            Some(ConsensusMessage::Range(blocks))
        }
        ConsensusMessage::Blocks(_) | ConsensusMessage::Range(_) => None,
    })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |now| now.as_millis() as u64)
}
