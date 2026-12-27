//! Throughput and latency of the consensus crate, measured like in the evaluation of the
//! Mysticeti paper (<https://arxiv.org/abs/2310.14821>, section VII).
//!
//! ```text
//! cargo bench -p mysticeti-consensus                      # the standard series
//! cargo bench -p mysticeti-consensus -- network --help    # a single configuration
//! cargo bench -p mysticeti-consensus -- capacity --help
//! ```
//!
//! `network` runs a committee in real time. Each validator has its own thread and database, and
//! blocks are really encoded, signed, sent to and verified by every other validator. Only the
//! links are emulated: they delay messages like the public internet would between the 13 AWS
//! regions of the paper, but have unlimited bandwidth. As all validators share one computer, it
//! runs out of CPU at a much lower load than the paper's 10 to 50 servers.
//!
//! `capacity` therefore measures how much a single validator can process on one core if it gets
//! the blocks of all others for free.
//!
//! Latency is the time from the submission of a transaction until a validator commits it, over
//! all transactions and validators. Transactions have 512 bytes and arrive at a constant rate.

use alloy_primitives::{B256, Bytes};
use alloy_rlp::Decodable;
use clap::{Args, Parser, Subcommand};
use ed25519_dalek::SigningKey;
use mysticeti_consensus::{
    Authority, AuthorityIndex, BlockRef, CommittedSubDag, Committee, DagBlock, DagConsensus,
    Mysticeti, PayloadSource, ProposalTime, ProtocolParams, RedbStore, Round, SignedBlock, Timing,
};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    sync::{
        Arc,
        mpsc::{Receiver, RecvTimeoutError, Sender, channel},
    },
    time::{Duration, Instant},
};

const TRANSACTION_BYTES: usize = 512;

/// The AWS regions used in the paper: name, latitude, longitude.
const REGIONS: [(&str, f64, f64); 13] = [
    ("N. Virginia", 38.9, -77.4),
    ("Oregon", 45.8, -119.7),
    ("Canada", 45.5, -73.6),
    ("Frankfurt", 50.1, 8.7),
    ("Ireland", 53.3, -6.3),
    ("London", 51.5, -0.1),
    ("Paris", 48.9, 2.4),
    ("Stockholm", 59.3, 18.1),
    ("Mumbai", 19.1, 72.9),
    ("Singapore", 1.4, 103.8),
    ("Sydney", -33.9, 151.2),
    ("Tokyo", 35.7, 139.7),
    ("Seoul", 37.6, 127.0),
];

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    /// Passed by `cargo bench`.
    #[arg(long, global = true, hide = true)]
    bench: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Runs a whole committee in real time.
    Network(Network),
    /// Measures how fast a single validator processes the blocks of all others.
    Capacity(Capacity),
}

#[derive(Args, Clone, Debug)]
struct Network {
    #[arg(long, default_value_t = 10)]
    validators: usize,
    /// Number of validators that are down from the start.
    #[arg(long, default_value_t = 0)]
    faults: usize,
    /// Transactions per second, submitted evenly to all running validators.
    #[arg(long, default_value_t = 10_000)]
    load: u64,
    #[arg(long, default_value_t = 2)]
    leaders: usize,
    /// Do not delay messages.
    #[arg(long)]
    lan: bool,
    /// Keep databases in memory, i.e. never wait for the disk.
    #[arg(long)]
    memory: bool,
    #[arg(long, default_value_t = 10)]
    seconds: u64,
    /// Not included in the results.
    #[arg(long, default_value_t = 4)]
    warmup_seconds: u64,
    #[arg(long, default_value_t = 20)]
    min_round_interval_ms: u64,
    #[arg(long, default_value_t = 1_000)]
    leader_timeout_ms: u64,
    /// Block limits. The defaults are those of the reference implementation.
    #[arg(long, default_value_t = 10_000)]
    max_block_transactions: usize,
}

#[derive(Args, Clone, Debug)]
struct Capacity {
    #[arg(long, default_value_t = 10)]
    validators: usize,
    #[arg(long, default_value_t = 1_000)]
    transactions_per_block: usize,
    #[arg(long, default_value_t = 60)]
    rounds: Round,
    #[arg(long)]
    memory: bool,
}

fn main() {
    match Cli::parse().command {
        Some(Command::Network(config)) => {
            print_network_header();
            network(&config);
        }
        Some(Command::Capacity(config)) => {
            print_capacity_header();
            capacity(&config);
        }
        None => series(),
    }
}

fn series() {
    let base = Network {
        validators: 10,
        faults: 0,
        load: 10_000,
        leaders: 2,
        lan: false,
        memory: false,
        seconds: 8,
        warmup_seconds: 3,
        min_round_interval_ms: 20,
        leader_timeout_ms: 1_000,
        max_block_transactions: 10_000,
    };
    println!("One validator on one core");
    print_capacity_header();
    for transactions_per_block in [100, 1_000, 4_000] {
        capacity(&Capacity {
            validators: 10,
            transactions_per_block,
            rounds: 60,
            memory: false,
        });
    }
    println!("\nWhole committee on this computer, delays between 13 AWS regions");
    print_network_header();
    for load in [10_000, 50_000] {
        network(&Network {
            load,
            ..base.clone()
        });
    }
    // Ten validators hardly ever share one disk, so this is closer to a real deployment at high
    // load. It is also how the reference implementation is benchmarked.
    let base = Network {
        memory: true,
        ..base
    };
    for load in [10_000, 50_000, 100_000, 200_000] {
        network(&Network {
            load,
            ..base.clone()
        });
    }
    network(&Network {
        // The maximum.
        faults: 3,
        // Long enough for the others to notice that nobody has to wait for them.
        warmup_seconds: 12,
        ..base.clone()
    });
    network(&Network {
        validators: 50,
        ..base
    });
}

fn committee(size: usize, params: ProtocolParams) -> (Arc<Committee>, Vec<SigningKey>) {
    let keys: Vec<_> = (0..size as u64)
        .map(|index| {
            let mut seed = [7; 32];
            seed[..8].copy_from_slice(&index.to_le_bytes());
            SigningKey::from_bytes(&seed)
        })
        .collect();
    let authorities = keys
        .iter()
        .map(|key| Authority {
            public_key: key.verifying_key(),
            stake: 1,
        })
        .collect();
    let committee = Committee::new(B256::ZERO, authorities, params).expect("valid committee");
    (Arc::new(committee), keys)
}

fn open_store(committee: &Committee, memory: bool) -> (Arc<RedbStore>, Option<tempfile::TempDir>) {
    if memory {
        return (
            Arc::new(RedbStore::in_memory(committee.id()).unwrap()),
            None,
        );
    }
    let dir = tempfile::tempdir().expect("temporary directory");
    let store = RedbStore::open(dir.path().join("mysticeti.redb"), committee.id()).unwrap();
    (Arc::new(store), Some(dir))
}

/// Creates `count` transactions. The first 8 bytes hold what `timestamp` returns for each.
fn transactions(count: usize, seed: u64, timestamp: impl Fn(usize) -> u64) -> Vec<Bytes> {
    let mut buffer = vec![0; count * TRANSACTION_BYTES];
    for (i, tx) in buffer.chunks_exact_mut(TRANSACTION_BYTES).enumerate() {
        tx[..8].copy_from_slice(&timestamp(i).to_le_bytes());
        tx[8..16].copy_from_slice(&(seed + i as u64).to_le_bytes());
    }
    let buffer = Bytes::from(buffer);
    (0..count)
        .map(|i| buffer.slice(i * TRANSACTION_BYTES..(i + 1) * TRANSACTION_BYTES))
        .collect()
}

/// One-way delay between two regions: the great-circle distance at the speed of light in fiber,
/// with 40% added for detours and 4 ms for the last mile. Round trips between regions are then
/// 10 to 320 ms, e.g. 91 ms from N. Virginia to Frankfurt.
fn delay(a: usize, b: usize) -> Duration {
    let (_, lat_a, lon_a) = REGIONS[a % REGIONS.len()];
    let (_, lat_b, lon_b) = REGIONS[b % REGIONS.len()];
    if lat_a == lat_b {
        return Duration::from_micros(500);
    }
    let (lat_a, lat_b) = (lat_a.to_radians(), lat_b.to_radians());
    let cos =
        lat_a.sin() * lat_b.sin() + lat_a.cos() * lat_b.cos() * (lon_a - lon_b).to_radians().cos();
    let km = 6_371.0 * cos.clamp(-1.0, 1.0).acos();
    Duration::from_secs_f64(km / 200_000.0 * 1.4 + 0.004)
}

/// User and system CPU time of this process.
fn cpu_time() -> Duration {
    // SAFETY: `getrusage` only writes to the struct, for which all zeros is a valid value.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &raw mut usage), 0);
        usage
    };
    let duration = |time: libc::timeval| {
        Duration::from_secs(time.tv_sec as u64) + Duration::from_micros(time.tv_usec as u64)
    };
    duration(usage.ru_utime) + duration(usage.ru_stime)
}

// ---- network ----

/// An encoded block on its way. Ordered by arrival.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Message {
    arrives: Instant,
    from: usize,
    round: Round,
    block: Bytes,
}

/// Turns the constant stream of submitted transactions into payloads.
struct Load {
    epoch: Instant,
    per_second: f64,
    /// Number of transactions that were put into blocks so far.
    proposed: u64,
    seed: u64,
    limit: usize,
}

impl PayloadSource for Load {
    fn select(&mut self, _: Round) -> Vec<Bytes> {
        let submitted = (self.epoch.elapsed().as_secs_f64() * self.per_second) as u64;
        let count = (submitted - self.proposed).min(self.limit as u64);
        let first = self.proposed;
        self.proposed += count;
        transactions(count as usize, self.seed + first, |i| {
            ((first + i as u64 + 1) as f64 / self.per_second * 1e6) as u64
        })
    }

    fn on_commit(&mut self, _: &CommittedSubDag) {}
}

/// Latencies in milliseconds.
#[derive(Default)]
struct Histogram(Vec<u64>);

impl Histogram {
    fn add(&mut self, ms: usize, count: u64) {
        if self.0.len() <= ms {
            self.0.resize(ms + 1, 0);
        }
        self.0[ms] += count;
    }

    fn count(&self) -> u64 {
        self.0.iter().sum()
    }

    fn mean(&self, f: impl Fn(f64) -> f64) -> f64 {
        let sum: f64 = (0..)
            .zip(&self.0)
            .map(|(ms, n)| f(f64::from(ms)) * *n as f64)
            .sum();
        sum / self.count() as f64
    }

    fn quantile(&self, q: f64) -> usize {
        let target = (self.count() as f64 * q) as u64;
        let mut seen = 0;
        self.0
            .iter()
            .position(|n| {
                seen += n;
                seen > target
            })
            .unwrap_or(0)
    }
}

struct Validator {
    engine: Mysticeti<RedbStore>,
    load: Load,
    inbox: Receiver<Message>,
    peers: Vec<(Sender<Message>, Duration)>,
    index: usize,
    epoch: Instant,
    /// Start and end of the measurement since `epoch`.
    window: (Duration, Duration),
    latencies: Histogram,
    commits: Vec<B256>,
    measured_commits: u64,
}

impl Validator {
    fn now_ms(&self) -> u64 {
        // The offset only avoids zero, which has a meaning in the engine.
        1_000_000 + self.epoch.elapsed().as_millis() as u64
    }

    fn run(mut self) -> Self {
        let mut in_transit = BinaryHeap::new();
        let end = self.epoch + self.window.1;
        loop {
            while let Ok(message) = self.inbox.try_recv() {
                in_transit.push(Reverse(message));
            }
            let now = Instant::now();
            if now >= end {
                return self;
            }
            let mut arrived = Vec::new();
            while in_transit
                .peek()
                .is_some_and(|Reverse(next)| next.arrives <= now)
            {
                let Reverse(message) = in_transit.pop().expect("peeked");
                arrived.push(SignedBlock::decode(&mut message.block.as_ref()).unwrap());
            }
            let result = self.engine.process_blocks(self.now_ms(), arrived).unwrap();
            assert!(result.invalid.is_empty() && !result.lagging);
            self.commit();
            if let Some(block) = self
                .engine
                .try_propose(self.now_ms(), &mut self.load)
                .unwrap()
            {
                let encoded = Bytes::from(alloy_rlp::encode(block.signed()));
                let now = Instant::now();
                for (peer, delay) in &self.peers {
                    // Fails if the peer reached the end already.
                    let _ = peer.send(Message {
                        arrives: now + *delay,
                        from: self.index,
                        round: block.round,
                        block: encoded.clone(),
                    });
                }
                self.commit();
            }

            let mut wakeup = end;
            if let Some(Reverse(next)) = in_transit.peek() {
                wakeup = wakeup.min(next.arrives);
            }
            if let ProposalTime::At(at) = self.engine.next_proposal() {
                let wait = Duration::from_millis(at.saturating_sub(self.now_ms()));
                wakeup = wakeup.min(Instant::now() + wait);
            }
            match self
                .inbox
                .recv_timeout(wakeup.saturating_duration_since(Instant::now()))
            {
                Ok(message) => in_transit.push(Reverse(message)),
                Err(RecvTimeoutError::Timeout) => {}
                // All others are done.
                Err(RecvTimeoutError::Disconnected) => return self,
            }
        }
    }

    fn commit(&mut self) {
        for commit in self.engine.try_commit(self.now_ms()).unwrap() {
            self.commits.push(commit.digest);
            let now = self.epoch.elapsed();
            if now < self.window.0 || now >= self.window.1 {
                continue;
            }
            self.measured_commits += 1;
            for tx in commit.transactions() {
                let submitted = u64::from_le_bytes(tx[..8].try_into().expect("8 bytes"));
                let latency = now.saturating_sub(Duration::from_micros(submitted));
                self.latencies.add(latency.as_millis() as usize, 1);
            }
        }
    }
}

fn print_network_header() {
    println!(
        "{:>10} {:>6} {:>5} {:>9} {:>11} | {:>8} {:>6} {:>6} {:>6} | {:>9} {:>15}",
        "validators",
        "faults",
        "disk",
        "load tx/s",
        "commit tx/s",
        "avg ms",
        "stddev",
        "p50",
        "p95",
        "commits/s",
        "cores/validator"
    );
}

fn network(config: &Network) {
    let params = ProtocolParams {
        leaders_per_round: config.leaders,
        max_block_transactions: config.max_block_transactions,
        max_block_bytes: config.max_block_transactions * TRANSACTION_BYTES,
        ..Default::default()
    };
    let (committee, keys) = committee(config.validators, params);
    let running = config.validators - config.faults;
    let timing = Timing {
        leader_timeout_ms: config.leader_timeout_ms,
        min_round_interval_ms: config.min_round_interval_ms,
    };
    let warmup = Duration::from_secs(config.warmup_seconds);
    let window = (warmup, warmup + Duration::from_secs(config.seconds));
    let (senders, inboxes): (Vec<_>, Vec<_>) = (0..running).map(|_| channel()).unzip();
    let mut dirs = Vec::new();
    let engines: Vec<_> = keys
        .iter()
        .take(running)
        .map(|key| {
            let (store, dir) = open_store(&committee, config.memory);
            dirs.push(dir);
            Mysticeti::new(committee.clone(), timing, Some(key.clone()), store).unwrap()
        })
        .collect();

    let epoch = Instant::now();
    let threads: Vec<_> = engines
        .into_iter()
        .zip(inboxes)
        .enumerate()
        .map(|(index, (engine, inbox))| {
            let peers = (0..running)
                .filter(|peer| *peer != index)
                .map(|peer| {
                    let delay = if config.lan {
                        Duration::ZERO
                    } else {
                        delay(index, peer)
                    };
                    (senders[peer].clone(), delay)
                })
                .collect();
            let validator = Validator {
                engine,
                load: Load {
                    epoch,
                    per_second: config.load as f64 / running as f64,
                    proposed: 0,
                    seed: (index as u64) << 40,
                    limit: config.max_block_transactions,
                },
                inbox,
                peers,
                index,
                epoch,
                window,
                latencies: Histogram::default(),
                commits: Vec::new(),
                measured_commits: 0,
            };
            std::thread::spawn(move || validator.run())
        })
        .collect();
    drop(senders);
    std::thread::sleep(window.0);
    let cpu_before = cpu_time();
    std::thread::sleep(window.1 - window.0 - Duration::from_millis(100));
    let cpu = cpu_time() - cpu_before;
    let results: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();

    // Numbers are worthless if the validators did not agree.
    let common = results
        .iter()
        .map(|result| result.commits.len())
        .min()
        .unwrap();
    assert!(common > 0, "nothing was committed");
    assert!(
        results
            .iter()
            .all(|r| r.commits[common - 1] == results[0].commits[common - 1])
    );

    let mut latencies = Histogram::default();
    for result in &results {
        for (ms, count) in result.latencies.0.iter().enumerate() {
            latencies.add(ms, *count);
        }
    }
    let seconds = config.seconds as f64;
    let mean = latencies.mean(|ms| ms);
    let deviation = latencies.mean(|ms| (ms - mean).powi(2)).sqrt();
    let commits: u64 = results.iter().map(|result| result.measured_commits).sum();
    println!(
        "{:>10} {:>6} {:>5} {:>9} {:>11.0} | {:>8.0} {:>6.0} {:>6} {:>6} | {:>9.1} {:>15.2}",
        config.validators,
        config.faults,
        if config.memory { "no" } else { "yes" },
        config.load,
        latencies.count() as f64 / running as f64 / seconds,
        mean,
        deviation,
        latencies.quantile(0.5),
        latencies.quantile(0.95),
        commits as f64 / running as f64 / seconds,
        cpu.as_secs_f64() / (seconds - 0.1) / running as f64,
    );
}

// ---- capacity ----

/// Proposes empty blocks.
struct NoPayload;

impl PayloadSource for NoPayload {
    fn select(&mut self, _: Round) -> Vec<Bytes> {
        Vec::new()
    }

    fn on_commit(&mut self, _: &CommittedSubDag) {}
}

fn print_capacity_header() {
    println!(
        "{:>10} {:>10} | {:>14} {:>8} {:>17}",
        "validators", "txs/block", "commit tx/s", "MB/s", "CPU us per block"
    );
}

fn capacity(config: &Capacity) {
    let params = ProtocolParams {
        leaders_per_round: 2,
        max_block_transactions: config.transactions_per_block,
        max_block_bytes: config.transactions_per_block * TRANSACTION_BYTES,
        ..Default::default()
    };
    let (committee, keys) = committee(config.validators, params);

    // Everyone but validator 0 builds a full DAG among themselves.
    let mut parents: Vec<_> = (0..config.validators as AuthorityIndex)
        .map(BlockRef::genesis)
        .collect();
    let mut rounds = Vec::new();
    for round in 1..=config.rounds {
        let blocks: Vec<_> = (1..config.validators)
            .map(|author| {
                let own = parents.iter().filter(|p| p.author as usize == author);
                let others = parents.iter().filter(|p| p.author as usize != author);
                let seed = (round << 40) + ((author as u64) << 20);
                let block = DagBlock {
                    round,
                    author: author as AuthorityIndex,
                    timestamp_ms: round,
                    parents: own.chain(others).copied().collect(),
                    transactions: transactions(config.transactions_per_block, seed, |_| 0),
                    state_vote: None,
                };
                block.sign(&keys[author], &committee)
            })
            .collect();
        parents = blocks
            .iter()
            .map(|signed| BlockRef {
                round,
                author: signed.block.author,
                digest: signed.block.digest(),
            })
            .collect();
        let encoded: Vec<_> = blocks
            .iter()
            .map(|block| Bytes::from(alloy_rlp::encode(block)))
            .collect();
        rounds.push(encoded);
    }

    let (store, _dir) = open_store(&committee, config.memory);
    let timing = Timing {
        leader_timeout_ms: 0,
        min_round_interval_ms: 0,
    };
    let mut engine = Mysticeti::new(committee, timing, Some(keys[0].clone()), store).unwrap();
    let mut committed = 0;
    let started = Instant::now();
    let cpu_before = cpu_time();
    for (now_ms, round) in (1..).zip(&rounds) {
        for block in round {
            let block = SignedBlock::decode(&mut block.as_ref()).unwrap();
            let result = engine.process_blocks(now_ms, vec![block]).unwrap();
            assert_eq!(result.accepted.len(), 1);
            for commit in engine.try_commit(now_ms).unwrap() {
                committed += commit.transactions().count();
            }
        }
        engine.try_propose(now_ms, &mut NoPayload).unwrap();
    }
    let elapsed = started.elapsed().as_secs_f64();
    let blocks = rounds.len() * (config.validators - 1);
    println!(
        "{:>10} {:>10} | {:>14.0} {:>8.0} {:>17.0}",
        config.validators,
        config.transactions_per_block,
        committed as f64 / elapsed,
        (committed * TRANSACTION_BYTES) as f64 / elapsed / 1e6,
        (cpu_time() - cpu_before).as_secs_f64() * 1e6 / blocks as f64,
    );
}
