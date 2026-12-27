//! Runs whole networks of consensus engines against a simulated, hostile network.
//!
//! Everything, including time, is driven by a seeded event loop, so a failure can be replayed
//! from the seed in its message.

use alloy_primitives::{B256, Bytes};
use mysticeti_consensus::{
    Authority, AuthorityIndex, BlockRef, CommittedSubDag, Committee, DagBlock, DagConsensus,
    DagStore, Mysticeti, PayloadSource, ProtocolParams, RedbStore, Round, SignedBlock, SigningKey,
    StateTally, StateVote, Timing,
};
use rand::{Rng, SeedableRng, rngs::StdRng, seq::IteratorRandom};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet},
    sync::Arc,
};

const TICK_MS: u64 = 10;
const FETCH_MS: u64 = 50;
const RETRANSMIT_MS: u64 = 500;
const TIMING: Timing = Timing {
    leader_timeout_ms: 200,
    min_round_interval_ms: 20,
};

#[derive(Clone)]
enum Message {
    Blocks(Vec<SignedBlock>),
    GetBlocks(Vec<BlockRef>),
    GetRange(BlockRef),
}

enum Event {
    Deliver {
        from: usize,
        to: usize,
        message: Message,
    },
    Tick(usize),
}

struct Node {
    /// `None` while crashed.
    engine: Option<Mysticeti<RedbStore>>,
    store: Arc<RedbStore>,
    key: Option<SigningKey>,
    /// Commits since the (simulated) execution layer was created.
    commits: Vec<CommittedSubDag>,
    lagging: bool,
    last_sent_ms: u64,
}

/// Emits numbered transactions and remembers them.
struct Payload<'a> {
    node: usize,
    issued: &'a mut Vec<(u64, Bytes)>,
    now: u64,
    state: Option<StateVote>,
}

impl PayloadSource for Payload<'_> {
    fn select(&mut self, _round: Round) -> Vec<Bytes> {
        let tx = Bytes::from(format!("{}/{}", self.node, self.issued.len()).into_bytes());
        self.issued.push((self.now, tx.clone()));
        vec![tx]
    }

    fn state_vote(&mut self) -> Option<StateVote> {
        self.state
    }
}

struct Simulation {
    seed: u64,
    rng: StdRng,
    now: u64,
    sequence: u64,
    queue: BinaryHeap<Reverse<(u64, u64)>>,
    events: BTreeMap<u64, Event>,
    committee: Arc<Committee>,
    nodes: Vec<Node>,
    issued: Vec<(u64, Bytes)>,
    loss: f64,
    latency_ms: std::ops::RangeInclusive<u64>,
    /// Nodes in different groups cannot talk to each other.
    groups: Option<Vec<usize>>,
    /// Nodes driven by the test instead of an engine; receives what they are sent.
    byzantine: BTreeMap<usize, Equivocator>,
}

fn key(index: usize) -> SigningKey {
    SigningKey::from_bytes(&[index as u8 + 1; 32])
}

impl Simulation {
    fn new(seed: u64, validators: usize, observers: usize, params: ProtocolParams) -> Self {
        let authorities = (0..validators)
            .map(|index| Authority {
                public_key: key(index).verifying_key(),
                stake: 1,
            })
            .collect();
        let committee = Arc::new(Committee::new(B256::ZERO, authorities, params).unwrap());
        let nodes = (0..validators + observers)
            .map(|index| Node {
                engine: None,
                store: Arc::new(RedbStore::in_memory(committee.id()).unwrap()),
                key: (index < validators).then(|| key(index)),
                commits: Vec::new(),
                lagging: false,
                last_sent_ms: 0,
            })
            .collect::<Vec<_>>();
        let mut sim = Self {
            seed,
            rng: StdRng::seed_from_u64(seed),
            now: 1_000_000,
            sequence: 0,
            queue: BinaryHeap::new(),
            events: BTreeMap::new(),
            committee,
            nodes,
            issued: Vec::new(),
            loss: 0.0,
            latency_ms: 5..=60,
            groups: None,
            byzantine: BTreeMap::new(),
        };
        for node in 0..validators + observers {
            sim.start(node);
            sim.schedule(node as u64 % TICK_MS, Event::Tick(node));
        }
        sim
    }

    fn start(&mut self, node: usize) {
        let node = &mut self.nodes[node];
        let engine = Mysticeti::new(
            self.committee.clone(),
            TIMING,
            node.key.clone(),
            node.store.clone(),
        );
        node.engine = Some(engine.unwrap());
    }

    fn crash(&mut self, node: usize) {
        self.nodes[node].engine = None;
    }

    fn schedule(&mut self, delay: u64, event: Event) {
        self.sequence += 1;
        self.queue.push(Reverse((self.now + delay, self.sequence)));
        self.events.insert(self.sequence, event);
    }

    fn send(&mut self, from: usize, to: usize, message: Message) {
        let partitioned = self
            .groups
            .as_ref()
            .is_some_and(|groups| groups[from] != groups[to]);
        if from == to || partitioned || self.rng.random_bool(self.loss) {
            return;
        }
        let latency = self.rng.random_range(self.latency_ms.clone());
        self.schedule(latency, Event::Deliver { from, to, message });
    }

    fn broadcast(&mut self, from: usize, blocks: Vec<SignedBlock>) {
        for to in 0..self.nodes.len() {
            self.send(from, to, Message::Blocks(blocks.clone()));
        }
    }

    fn run_ms(&mut self, duration: u64) {
        let end = self.now + duration;
        while let Some(Reverse((at, id))) = self.queue.peek().copied()
            && at <= end
        {
            self.queue.pop();
            self.now = at;
            match self.events.remove(&id).unwrap() {
                Event::Tick(node) => {
                    self.tick(node);
                    self.schedule(TICK_MS, Event::Tick(node));
                }
                Event::Deliver { from, to, message } => self.deliver(from, to, message),
            }
        }
        self.now = end;
    }

    fn deliver(&mut self, from: usize, to: usize, message: Message) {
        let Some(engine) = &mut self.nodes[to].engine else {
            return;
        };
        match message {
            Message::Blocks(blocks) => {
                let result = engine.process_blocks(self.now, blocks).unwrap();
                assert!(
                    result.invalid.is_empty(),
                    "seed {}: {:?}",
                    self.seed,
                    result.invalid
                );
                if let Some(byzantine) = self.byzantine.get_mut(&to) {
                    byzantine.observe(result.accepted.iter().map(|block| block.reference()));
                }
                self.nodes[to].lagging |= result.lagging;
                self.commit(to);
            }
            Message::GetBlocks(references) => {
                let store = &self.nodes[to].store;
                let mut blocks: Vec<_> = references
                    .iter()
                    .filter_map(|r| store.block(r).unwrap())
                    .map(|block| block.signed().clone())
                    .collect();
                if let Some(byzantine) = self.byzantine.get(&to) {
                    blocks.extend(
                        references
                            .iter()
                            .filter_map(|r| byzantine.blocks.get(r))
                            .cloned(),
                    );
                }
                self.send(to, from, Message::Blocks(blocks));
            }
            Message::GetRange(cursor) => {
                let blocks = self.nodes[to].store.blocks_after(cursor, 100_000).unwrap();
                let blocks = blocks.iter().map(|block| block.signed().clone()).collect();
                self.send(to, from, Message::Blocks(blocks));
            }
        }
    }

    fn commit(&mut self, node: usize) {
        let node = &mut self.nodes[node];
        let commits = node.engine.as_mut().unwrap().try_commit(self.now).unwrap();
        node.commits.extend(commits);
    }

    fn tick(&mut self, index: usize) {
        let Some(engine) = &mut self.nodes[index].engine else {
            return;
        };
        if let Some(byzantine) = self.byzantine.get_mut(&index) {
            let blocks = byzantine.propose(engine.status().round, self.now, &self.committee);
            for (version, block) in blocks.into_iter().enumerate() {
                for to in (0..self.nodes.len()).filter(|to| to % 2 == version) {
                    self.send(index, to, Message::Blocks(vec![block.clone()]));
                }
            }
        } else {
            // The "execution state" is just the last commit.
            let state = self.nodes[index].commits.last().map(|commit| StateVote {
                height: commit.record.index,
                digest: commit.digest,
            });
            let engine = self.nodes[index].engine.as_mut().unwrap();
            let mut payload = Payload {
                node: index,
                issued: &mut self.issued,
                now: self.now,
                state,
            };
            let proposal = engine.try_propose(self.now, &mut payload).unwrap();
            let last_sent = &mut self.nodes[index].last_sent_ms;
            let block = if proposal.is_some() || self.now >= *last_sent + RETRANSMIT_MS {
                *last_sent = self.now;
                proposal.or_else(|| {
                    self.nodes[index]
                        .engine
                        .as_ref()
                        .unwrap()
                        .own_last_block()
                        .cloned()
                })
            } else {
                None
            };
            if let Some(block) = block {
                self.broadcast(index, vec![block.signed().clone()]);
            }
            self.commit(index);
        }

        if (self.now / TICK_MS).is_multiple_of(FETCH_MS / TICK_MS) {
            let engine = self.nodes[index].engine.as_ref().unwrap();
            let (missing, round) = (engine.missing(), engine.status().round);
            let lagging = std::mem::take(&mut self.nodes[index].lagging);
            let count = self.nodes.len();
            let peer = (0..count)
                .filter(|p| *p != index)
                .choose(&mut self.rng)
                .unwrap();
            if lagging {
                let cursor = BlockRef::round_start(round.saturating_sub(1));
                self.send(index, peer, Message::GetRange(cursor));
            }
            if !missing.is_empty() {
                self.send(index, peer, Message::GetBlocks(missing));
            }
        }
    }

    fn honest(&self) -> impl Iterator<Item = (usize, &Node)> {
        self.nodes
            .iter()
            .enumerate()
            .filter(|(index, _)| !self.byzantine.contains_key(index))
    }

    /// All honest nodes agree on a common sequence.
    fn assert_safety(&self) {
        let (_, longest) = self
            .honest()
            .max_by_key(|(_, node)| node.commits.len())
            .unwrap();
        for (index, node) in self.honest() {
            for (position, (own, reference)) in
                node.commits.iter().zip(&longest.commits).enumerate()
            {
                assert_eq!(own.record.index, position as u64 + 1, "seed {}", self.seed);
                assert_eq!(
                    own.record, reference.record,
                    "seed {}: node {index} disagrees at commit {position}",
                    self.seed
                );
                assert_eq!(own.digest, reference.digest);
            }
        }
        let mut committed = HashSet::new();
        let mut timestamp = 0;
        for commit in &longest.commits {
            assert!(commit.record.timestamp_ms >= timestamp);
            timestamp = commit.record.timestamp_ms;
            for block in &commit.record.blocks {
                assert!(
                    committed.insert(*block),
                    "seed {}: {block} committed twice",
                    self.seed
                );
            }
        }
        assert!(timestamp <= self.now);
        self.assert_state_votes(&longest.commits);
    }

    /// Votes of honest nodes only refer to earlier commits than the one they are part of, and
    /// what the tally makes of them is right.
    fn assert_state_votes(&self, commits: &[CommittedSubDag]) {
        let mut tally = StateTally::new(self.committee.clone());
        for (executed, commit) in commits.iter().enumerate() {
            let state = |height: u64| {
                let reached = (1..=executed as u64).contains(&height);
                Ok::<_, ()>(reached.then(|| commits[height as usize - 1].digest))
            };
            tally.add_commit(commit, state).unwrap();
            tally.check().unwrap();
            for (author, vote) in tally.contradicting() {
                assert!(
                    self.byzantine.contains_key(&(author as usize)),
                    "seed {}: vote {vote:?} of honest node {author} in commit {}",
                    self.seed,
                    executed + 1
                );
            }
        }
        if commits.len() > 50 {
            assert!(
                tally.attested().is_some(),
                "seed {}: nothing attested",
                self.seed
            );
        }
    }

    fn min_commits(&self) -> usize {
        self.honest()
            .map(|(_, node)| node.commits.len())
            .min()
            .unwrap()
    }

    fn assert_progress(&mut self, duration: u64, at_least: usize) {
        let before = self.min_commits();
        self.run_ms(duration);
        self.assert_safety();
        let after = self.min_commits();
        assert!(
            after >= before + at_least,
            "seed {}: only {} new commits in {duration} ms",
            self.seed,
            after - before
        );
    }

    /// Everything handed to consensus before `until` was committed exactly once on every node.
    fn assert_all_included(&self, until: u64) {
        for (index, node) in self.honest() {
            let mut included = BTreeSet::new();
            for tx in node.commits.iter().flat_map(|commit| commit.transactions()) {
                assert!(
                    included.insert(tx.clone()),
                    "seed {}: duplicate {tx}",
                    self.seed
                );
            }
            for (at, tx) in self.issued.iter().filter(|(at, _)| *at < until) {
                assert!(
                    included.contains(tx),
                    "seed {}: node {index} misses {} issued at {at}",
                    self.seed,
                    String::from_utf8_lossy(tx)
                );
            }
        }
    }
}

/// Creates two conflicting blocks per round and shows each to half of the network.
struct Equivocator {
    index: AuthorityIndex,
    key: SigningKey,
    round: Round,
    own: BlockRef,
    seen: BTreeMap<(Round, AuthorityIndex), BlockRef>,
    blocks: BTreeMap<BlockRef, SignedBlock>,
}

impl Equivocator {
    fn new(index: usize) -> Self {
        let author = index as AuthorityIndex;
        Self {
            index: author,
            key: key(index),
            round: 0,
            own: BlockRef::genesis(author),
            seen: BTreeMap::new(),
            blocks: BTreeMap::new(),
        }
    }

    fn observe(&mut self, references: impl Iterator<Item = BlockRef>) {
        self.seen
            .extend(references.map(|r| ((r.round, r.author), r)));
    }

    fn propose(&mut self, clock: Round, now: u64, committee: &Committee) -> Vec<SignedBlock> {
        if clock < self.round {
            return Vec::new();
        }
        self.round = clock + 1;
        let others = (0..committee.size() as AuthorityIndex).filter(|a| *a != self.index);
        let parents: Vec<_> = std::iter::once(self.own)
            .chain(others.filter_map(|author| match clock {
                0 => Some(BlockRef::genesis(author)),
                _ => self.seen.get(&(clock, author)).copied(),
            }))
            .collect();
        let versions: Vec<_> = ["left", "right"]
            .map(|version| DagBlock {
                round: self.round,
                author: self.index,
                // Also lie about the time.
                timestamp_ms: if version == "left" { 0 } else { now * 1000 },
                parents: parents.clone(),
                transactions: vec![Bytes::from(
                    format!("{version}/{}", self.round).into_bytes(),
                )],
                // And about the state.
                state_vote: Some(StateVote {
                    height: 1,
                    digest: B256::repeat_byte(0xbb),
                }),
            })
            .into_iter()
            .map(|block| block.sign(&self.key, committee))
            .filter(|block| committee.verify_block(block.clone()).is_ok())
            .collect();
        for block in &versions {
            let reference = committee.verify_block(block.clone()).unwrap().reference();
            self.own = reference;
            self.blocks.insert(reference, block.clone());
        }
        versions
    }
}

fn for_seeds(seeds: u64, run: impl Fn(u64) + Sync) {
    std::thread::scope(|scope| {
        for seed in 0..seeds {
            let run = &run;
            scope.spawn(move || run(seed));
        }
    });
}

#[test]
fn healthy_network_commits_every_transaction() {
    for_seeds(4, |seed| {
        for leaders_per_round in [1, 2] {
            let params = ProtocolParams {
                leaders_per_round,
                ..Default::default()
            };
            let mut sim = Simulation::new(seed, 4, 1, params);
            sim.assert_progress(5_000, 40);
            let until = sim.now;
            sim.run_ms(1_000);
            sim.assert_all_included(until);
        }
    });
}

#[test]
fn single_validator_makes_progress() {
    let mut sim = Simulation::new(0, 1, 1, ProtocolParams::default());
    sim.assert_progress(2_000, 50);
}

#[test]
fn lossy_and_slow_network_stays_safe_and_live() {
    for_seeds(6, |seed| {
        let mut sim = Simulation::new(seed, 7, 0, ProtocolParams::default());
        sim.loss = 0.2;
        sim.latency_ms = 1..=400;
        sim.assert_progress(20_000, 10);
        sim.loss = 0.0;
        sim.latency_ms = 5..=60;
        sim.assert_progress(5_000, 20);
    });
}

#[test]
fn tolerates_f_crashed_validators() {
    for_seeds(4, |seed| {
        let mut sim = Simulation::new(seed, 7, 0, ProtocolParams::default());
        sim.assert_progress(1_000, 5);
        sim.crash(1);
        sim.crash(4);
        let before = sim.nodes[0].commits.len();
        sim.run_ms(8_000);
        sim.assert_safety();
        // Waiting for the crashed leaders whenever it is their turn would only allow about 36.
        assert!(sim.nodes[0].commits.len() >= before + 60, "seed {seed}");

        // One more is too many: no quorum, no progress, but also no harm.
        sim.crash(5);
        sim.run_ms(1_000);
        let stalled = sim.nodes[0].commits.len();
        sim.run_ms(3_000);
        assert_eq!(sim.nodes[0].commits.len(), stalled, "seed {seed}");

        sim.start(1);
        sim.start(4);
        sim.start(5);
        sim.assert_progress(8_000, 20);
    });
}

#[test]
fn whole_network_restarts_from_disk() {
    for_seeds(4, |seed| {
        let mut sim = Simulation::new(seed, 4, 0, ProtocolParams::default());
        for _ in 0..5 {
            let pause = sim.rng.random_range(300..1500);
            sim.assert_progress(pause, 0);
            // Messages in flight get lost, too.
            (0..4).for_each(|node| sim.crash(node));
            sim.run_ms(200);
            (0..4).for_each(|node| sim.start(node));
        }
        sim.assert_progress(4_000, 20);
    });
}

#[test]
fn partition_heals() {
    for_seeds(4, |seed| {
        let mut sim = Simulation::new(seed, 7, 0, ProtocolParams::default());
        sim.assert_progress(1_000, 5);
        // No side has a quorum.
        sim.groups = Some(vec![0, 0, 0, 0, 1, 1, 1]);
        sim.run_ms(500);
        let stalled = sim.min_commits();
        sim.run_ms(3_000);
        assert_eq!(sim.min_commits(), stalled, "seed {seed}");
        sim.groups = None;
        sim.assert_progress(4_000, 20);
    });
}

#[test]
fn node_far_behind_garbage_collection_catches_up() {
    for_seeds(3, |seed| {
        let params = ProtocolParams {
            gc_depth: 16,
            ..Default::default()
        };
        let mut sim = Simulation::new(seed, 4, 1, params);
        // Validator 3 and the observer miss far more than the garbage collection depth.
        sim.groups = Some(vec![0, 0, 0, 1, 1]);
        sim.run_ms(15_000);
        assert!(sim.nodes[0].commits.len() > 50, "seed {seed}");
        assert_eq!(sim.nodes[3].commits.len(), 0);
        sim.groups = None;
        sim.run_ms(8_000);
        sim.assert_safety();
        let lag = sim.nodes[0]
            .commits
            .len()
            .abs_diff(sim.nodes[3].commits.len());
        assert!(lag < 10, "seed {seed}: still {lag} commits behind");
        sim.assert_progress(2_000, 10);
    });
}

#[test]
fn equivocating_validators_cannot_break_agreement() {
    for_seeds(6, |seed| {
        let mut sim = Simulation::new(seed, 7, 0, ProtocolParams::default());
        sim.loss = 0.05;
        for node in [2, 5] {
            sim.byzantine.insert(node, Equivocator::new(node));
        }
        sim.assert_progress(15_000, 30);
        // The attack is only meaningful if conflicting blocks actually reached the DAG.
        let equivocations = sim.nodes[0]
            .store
            .blocks_after(BlockRef::round_start(0), usize::MAX)
            .unwrap()
            .windows(2)
            .filter(|pair| pair[0].reference().slot() == pair[1].reference().slot())
            .count();
        assert!(equivocations > 0, "seed {seed}");
        // Lying clocks must not drag consensus time away from real time.
        let last = sim.nodes[0].commits.last().unwrap().record.timestamp_ms;
        assert!(
            last <= sim.now && last + 5_000 > sim.now,
            "seed {seed}: {last} vs {}",
            sim.now
        );
    });
}

#[test]
fn restarted_engine_continues_the_same_sequence() {
    let mut sim = Simulation::new(9, 4, 0, ProtocolParams::default());
    sim.run_ms(3_000);
    let before = sim.nodes[2].engine.as_ref().unwrap().status();
    sim.crash(2);
    sim.start(2);
    let after = sim.nodes[2].engine.as_ref().unwrap().status();
    assert_eq!(before.last_commit_digest, after.last_commit_digest);
    assert_eq!(before.last_proposed_round, after.last_proposed_round);
    assert_eq!(before.round, after.round);
    for commit in &sim.nodes[2].commits {
        let stored = sim.nodes[2]
            .store
            .sub_dag(commit.record.index)
            .unwrap()
            .unwrap();
        assert_eq!(
            (stored.digest, stored.record),
            (commit.digest, commit.record.clone())
        );
    }
    sim.assert_progress(3_000, 20);
}

/// A validator that lost its database learns about its old blocks from peers and must not
/// create conflicting ones for the rounds its peers still consider.
#[test]
fn wiped_validator_rejoins() {
    let mut sim = Simulation::new(3, 4, 0, ProtocolParams::default());
    sim.run_ms(5_000);
    sim.crash(1);
    sim.nodes[1].store = Arc::new(RedbStore::in_memory(sim.committee.id()).unwrap());
    sim.nodes[1].commits.clear();
    sim.start(1);
    sim.run_ms(5_000);
    sim.assert_safety();
    sim.assert_progress(3_000, 20);
    assert!(
        sim.nodes[1]
            .engine
            .as_ref()
            .unwrap()
            .status()
            .last_proposed_round
            > 100
    );
}
