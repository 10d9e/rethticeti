//! Drives a [`DagConsensus`] implementation: networking, timers and synchronization.

use crate::{
    epoch::{Epoch, Epochs},
    executor::ExecutionStatus,
    network::{
        ConsensusMessage, ConsensusPeers, Inbound, InboundMessage, MAX_REQUESTED_BLOCKS,
        MAX_RESPONSE_BYTES,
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

/// The state of consensus.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ServiceStatus {
    pub(crate) epoch: u64,
    pub(crate) consensus: ConsensusStatus,
}

/// Position in the sequence of commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Progress {
    pub(crate) epoch: u64,
    /// The epoch's newest commit in the store.
    pub(crate) commit: u64,
}

/// The consensus event loop.
///
/// `F` creates the consensus engine and the payload source for an epoch.
pub(crate) struct ConsensusService<C, P, N, F> {
    epoch: u64,
    start_epoch: F,
    consensus: C,
    payload: P,
    network: N,
    peers: ConsensusPeers,
    inbound: Inbound,
    requests: mpsc::Sender<InboundMessage>,
    channels: Channels,
    /// The peer we currently stream old rounds from, and when we expect its next answer.
    sync: Option<(PeerId, Instant)>,
    next_fetch: Instant,
    next_retransmit: Instant,
}

/// Channels that connect the consensus service to the rest of the node.
pub(crate) struct Channels {
    pub(crate) status: watch::Sender<ServiceStatus>,
    pub(crate) committed: watch::Sender<Progress>,
    pub(crate) executed: watch::Receiver<ExecutionStatus>,
    /// New epochs, sent when the last commit of the previous one was executed.
    pub(crate) epochs: mpsc::UnboundedReceiver<Arc<Epoch>>,
}

impl<C, P, N, F> ConsensusService<C, P, N, F>
where
    C: DagConsensus,
    P: PayloadSource,
    N: Peers,
    F: FnMut(&Epoch) -> Result<(C, P), ConsensusFault>,
{
    /// Also returns the requests by peers, which have to be passed to [`serve_requests`].
    pub(crate) fn new(
        epoch: &Epoch,
        mut start_epoch: F,
        network: N,
        peers: ConsensusPeers,
        inbound: Inbound,
        channels: Channels,
    ) -> Result<(Self, mpsc::Receiver<InboundMessage>), ConsensusFault> {
        let (requests, request_receiver) = mpsc::channel(REQUEST_QUEUE);
        let (consensus, payload) = start_epoch(epoch)?;
        let now = Instant::now();
        let service = Self {
            epoch: epoch.number,
            start_epoch,
            consensus,
            payload,
            network,
            peers,
            inbound,
            requests,
            channels,
            sync: None,
            next_fetch: now,
            next_retransmit: now,
        };
        service.publish_progress();
        Ok((service, request_receiver))
    }

    /// Runs until the network shuts down or consensus fails.
    pub(crate) async fn run(mut self) -> Result<(), ConsensusFault> {
        loop {
            self.advance()?;
            let wakeup = self.next_wakeup();

            tokio::select! {
                message = self.inbound.recv() => {
                    let Some(message) = message else { return Ok(()) };
                    self.on_message(message)?;
                    for _ in 1..MAX_BATCH {
                        let Ok(message) = self.inbound.try_recv() else { break };
                        self.on_message(message)?;
                    }
                }
                Some(epoch) = self.channels.epochs.recv() => self.enter(&epoch)?,
                () = tokio::time::sleep_until(wakeup) => {}
            }
        }
    }

    /// Drops everything that belongs to the previous epoch.
    fn enter(&mut self, epoch: &Epoch) -> Result<(), ConsensusFault> {
        (self.consensus, self.payload) = (self.start_epoch)(epoch)?;
        self.epoch = epoch.number;
        self.sync = None;
        self.publish_progress();
        Ok(())
    }

    fn publish_progress(&self) {
        self.channels.committed.send_replace(Progress {
            epoch: self.epoch,
            commit: self.consensus.status().last_commit_index,
        });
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
        self.channels.status.send_if_modified(|status| {
            let new = ServiceStatus {
                epoch: self.epoch,
                consensus: self.consensus.status(),
            };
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
        let commits = self.consensus.try_commit(now_ms())?;
        for commit in &commits {
            debug!(
                target: "mysticeti",
                index = commit.record.index, leader = %commit.record.leader,
                blocks = commit.blocks.len(), "Committed"
            );
            self.payload.on_commit(commit);
        }
        if !commits.is_empty() {
            // The executor reads the commits from the store. This way it does not matter how far
            // it is behind.
            self.publish_progress();
        }
        Ok(())
    }

    fn broadcast_own(&mut self, blocks: Vec<SignedBlock>) {
        self.peers
            .broadcast(self.epoch, &ConsensusMessage::Blocks(blocks));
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
                .send(&peer, self.epoch, &ConsensusMessage::GetBlocks(missing));
        }
    }

    fn on_message(&mut self, (peer, epoch, message): InboundMessage) -> Result<(), ConsensusFault> {
        match message {
            // The peer is about to learn that there is a new epoch.
            ConsensusMessage::Blocks(_) | ConsensusMessage::Range(_) if epoch < self.epoch => {}
            ConsensusMessage::Blocks(blocks) => {
                // If the peer is in a later epoch, it has all blocks that are left in this one.
                let lagging = epoch > self.epoch || self.process(peer, blocks)?;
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
                let _ = self.requests.try_send((peer, epoch, request));
            }
        }
        Ok(())
    }

    /// Returns whether we are too far behind to use the blocks.
    fn process(&mut self, peer: PeerId, blocks: Vec<SignedBlock>) -> Result<bool, ConsensusFault> {
        let result = self.consensus.process_blocks(now_ms(), blocks)?;
        self.payload.on_accepted(&result.accepted);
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
            .channels
            .committed
            .borrow()
            .commit
            .saturating_sub(self.channels.executed.borrow().commit);
        if backlog <= MAX_SYNC_BACKLOG
            && self
                .peers
                .send(&peer, self.epoch, &ConsensusMessage::GetRange(cursor))
        {
            self.sync = Some((peer, Instant::now() + SYNC_TIMEOUT));
        }
    }
}

/// Answers block requests from the store, independently of the consensus loop.
pub(crate) async fn serve_requests(
    epochs: Epochs,
    peers: ConsensusPeers,
    mut requests: mpsc::Receiver<InboundMessage>,
) {
    while let Some((peer, number, request)) = requests.recv().await {
        let Some(epoch) = epochs.get(number) else {
            continue;
        };
        match answer(&epoch.store, request) {
            Ok(Some(response)) => {
                peers.send(&peer, number, &response);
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
