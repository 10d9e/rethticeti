//! Commit rule and DAG tests on hand-crafted DAGs.

use crate::{
    committee::{Authority, Committee, CommitteeError, InvalidBlock, ProtocolParams},
    committer::{ConflictingCertificates, LeaderStatus, decide_leaders},
    dag::{Dag, Insert},
    types::{AuthorityIndex, BlockRef, DagBlock, Round, Slot, VerifiedBlock},
};
use alloy_primitives::{B256, Bytes};
use ed25519_dalek::SigningKey;

fn keys(n: u8) -> Vec<SigningKey> {
    (0..n)
        .map(|i| SigningKey::from_bytes(&[i + 1; 32]))
        .collect()
}

fn committee_with(stakes: &[u64], params: ProtocolParams) -> Result<Committee, CommitteeError> {
    let authorities = keys(stakes.len() as u8)
        .iter()
        .zip(stakes)
        .map(|(key, stake)| Authority {
            public_key: key.verifying_key(),
            stake: *stake,
        })
        .collect();
    Committee::new(B256::ZERO, authorities, params)
}

fn committee() -> Committee {
    committee_with(&[1; 4], ProtocolParams::default()).unwrap()
}

/// Builds DAGs block by block, bypassing signatures.
struct Builder {
    committee: Committee,
    dag: Dag,
}

impl Builder {
    fn new() -> Self {
        Self {
            committee: committee(),
            dag: Dag::new(0),
        }
    }

    fn block(&mut self, author: AuthorityIndex, parents: &[BlockRef]) -> BlockRef {
        self.block_with(author, parents, "")
    }

    /// `salt` makes otherwise equal blocks distinct, i.e. equivocations.
    fn block_with(&mut self, author: AuthorityIndex, parents: &[BlockRef], salt: &str) -> BlockRef {
        let mut parents = parents.to_vec();
        parents.sort_by_key(|parent| parent.author != author);
        let block = DagBlock {
            round: parents.iter().map(|parent| parent.round).max().unwrap() + 1,
            author,
            timestamp_ms: 0,
            parents,
            transactions: vec![Bytes::copy_from_slice(salt.as_bytes())],
            state_vote: None,
        };
        let digest = block.digest();
        let signed = crate::types::SignedBlock {
            block,
            signature: Default::default(),
        };
        let block = VerifiedBlock::with_digest(signed, digest);
        self.dag.restore(block.clone());
        block.reference()
    }

    /// One block by each of `authors`, all with the same parents.
    fn layer(&mut self, authors: &[AuthorityIndex], parents: &[BlockRef]) -> Vec<BlockRef> {
        authors
            .iter()
            .map(|author| self.block(*author, parents))
            .collect()
    }

    fn full_layers(&mut self, mut parents: Vec<BlockRef>, count: usize) -> Vec<BlockRef> {
        for _ in 0..count {
            parents = self.layer(&[0, 1, 2, 3], &parents);
        }
        parents
    }

    fn leader(&self, round: Round) -> AuthorityIndex {
        self.committee.leaders(round)[0].author
    }

    fn others(&self, author: AuthorityIndex) -> Vec<AuthorityIndex> {
        (0..4).filter(|other| *other != author).collect()
    }

    fn decide(&self) -> Vec<LeaderStatus> {
        decide_leaders(&self.dag, &self.committee, None).unwrap()
    }
}

fn genesis() -> Vec<BlockRef> {
    (0..4).map(BlockRef::genesis).collect()
}

fn without(blocks: &[BlockRef], author: AuthorityIndex) -> Vec<BlockRef> {
    blocks
        .iter()
        .filter(|block| block.author != author)
        .copied()
        .collect()
}

fn committed(status: &LeaderStatus) -> BlockRef {
    match status {
        LeaderStatus::Commit(block) => block.reference(),
        other => panic!("expected a commit, got {other:?}"),
    }
}

#[test]
fn full_dag_commits_a_leader_every_round() {
    let mut b = Builder::new();
    b.full_layers(genesis(), 2);
    assert_eq!(b.decide(), []);
    let tip: Vec<_> = b.dag.round(2).map(|block| block.reference()).collect();
    b.full_layers(tip, 8);

    let decided = b.decide();
    // Leaders of the last two rounds do not have certificates yet.
    assert_eq!(decided.len(), 8);
    for (status, round) in decided.iter().zip(1..) {
        assert_eq!(
            committed(status).slot(),
            Slot {
                round,
                author: b.leader(round)
            }
        );
    }
}

#[test]
fn absent_leader_is_skipped_directly() {
    let mut b = Builder::new();
    let dead = b.leader(2);
    let r1 = b.full_layers(genesis(), 1);
    let r2 = b.layer(&b.others(dead), &r1);
    let r3 = b.layer(&b.others(dead), &r2);
    b.layer(&b.others(dead), &r3);
    let decided = b.decide();
    committed(&decided[0]);
    assert_eq!(
        decided[1],
        LeaderStatus::Skip(Slot {
            round: 2,
            author: dead
        })
    );
}

/// The leader of round 1 gets a quorum of votes but just one certificate: too little to commit
/// directly, too much to skip. A later leader has to decide.
fn partially_certified(certificate_in_history: bool) -> (Builder, BlockRef) {
    let mut b = Builder::new();
    let leader = b.leader(1);
    let others = b.others(leader);
    let r1 = b.full_layers(genesis(), 1);
    let leader_ref = *r1.iter().find(|block| block.author == leader).unwrap();

    // Votes by three authorities, a blame by the fourth.
    let mut r2 = b.layer(&[leader, others[0], others[1]], &r1);
    r2.push(b.block(others[2], &without(&r1, leader)));
    // `others[0]` sees all three votes, everybody else misses one.
    let certificate = b.block(others[0], &without(&r2, others[2]));
    let mut r3 = vec![certificate];
    for author in [leader, others[1], others[2]] {
        r3.push(b.block(author, &without(&r2, others[0])));
    }
    assert_eq!(b.decide(), [], "undecided leader blocks the sequence");

    let visible = if certificate_in_history {
        r3
    } else {
        without(&r3, others[0])
    };
    let authors: Vec<_> = visible.iter().map(|block| block.author).collect();
    let mut tip = visible;
    for _ in 0..8 {
        tip = b.layer(&authors, &tip);
    }
    (b, leader_ref)
}

#[test]
fn anchor_commits_certified_leader_indirectly() {
    let (b, leader) = partially_certified(true);
    assert_eq!(committed(&b.decide()[0]), leader);
}

#[test]
fn anchor_skips_leader_without_visible_certificate() {
    let (b, leader) = partially_certified(false);
    assert_eq!(b.decide()[0], LeaderStatus::Skip(leader.slot()));
}

/// An undecided leader may still turn out to be the anchor. Deciding through a later, already
/// committed leader instead would skip a leader that other validators commit.
#[test]
fn undecided_leader_blocks_later_anchors() {
    // Only the round 4 leader (the rightful anchor) knows a certificate for the round 1 leader.
    let mut b = (8..)
        .map(|gc_depth| {
            let params = ProtocolParams {
                gc_depth,
                ..Default::default()
            };
            Builder {
                committee: committee_with(&[1; 4], params).unwrap(),
                dag: Dag::new(0),
            }
        })
        .find(|b| b.leader(4) != b.leader(1) && b.leader(4) != b.leader(5))
        .unwrap();
    let (first, holder, later) = (b.leader(1), b.leader(4), b.leader(5));
    let blamer = (0..4)
        .find(|author| ![first, holder].contains(author))
        .unwrap();
    // A layer in which `special` misses `special_misses` and everybody else `others_miss`.
    let layer = |b: &mut Builder,
                 parents: &[BlockRef],
                 special: AuthorityIndex,
                 special_misses: Option<AuthorityIndex>,
                 others_miss: Option<AuthorityIndex>| {
        [0, 1, 2, 3].map(|author| {
            let misses = if author == special {
                special_misses
            } else {
                others_miss
            };
            b.block(
                author,
                &misses.map_or(parents.to_vec(), |misses| without(parents, misses)),
            )
        })
    };

    let r1 = b.full_layers(genesis(), 1);
    let r2 = layer(&mut b, &r1, blamer, Some(first), None);
    let r3 = layer(&mut b, &r2, holder, Some(blamer), Some(holder));
    let r4 = layer(&mut b, &r3, holder, None, Some(holder));
    // The round 5 leader does not see the anchor, everybody else votes for it.
    let r5 = layer(&mut b, &r4, later, Some(holder), None);
    // One certificate for the anchor, three votes for the round 5 leader.
    let r6 = layer(&mut b, &r5, holder, Some(later), Some(holder));
    let r7 = b.full_layers(r6.to_vec(), 1);
    assert_eq!(b.decide(), [], "the anchor is still undecided");

    b.full_layers(r7, 6);
    let decided = b.decide();
    assert_eq!(
        committed(&decided[3]).slot(),
        Slot {
            round: 4,
            author: holder
        }
    );
    assert_eq!(
        committed(&decided[0]).slot(),
        Slot {
            round: 1,
            author: first
        }
    );
}

#[test]
fn only_the_certified_equivocation_is_committed() {
    let mut b = Builder::new();
    let leader = b.leader(1);
    let others = b.others(leader);
    let mut r1 = b.layer(&others, &genesis());
    let good = b.block_with(leader, &genesis(), "good");
    let evil = b.block_with(leader, &genesis(), "evil");
    r1.push(good);
    let mut r2 = b.layer(&[leader, others[0], others[1]], &r1);
    *r1.last_mut().unwrap() = evil;
    r2.push(b.block(others[2], &r1));
    b.full_layers(r2, 1);
    assert_eq!(b.dag.slot(good.slot()).count(), 2);
    assert_eq!(committed(&b.decide()[0]), good);
}

#[test]
fn two_certified_blocks_in_a_slot_are_a_fault() {
    let mut b = Builder::new();
    let leader = b.leader(1);
    let others = b.layer(&b.others(leader), &genesis());
    // Everybody votes for both versions, which needs everybody to be Byzantine.
    for salt in ["a", "b"] {
        let version = b.block_with(leader, &genesis(), salt);
        let mut r1 = others.clone();
        r1.push(version);
        let r2 = b.layer(&[0, 1, 2, 3], &r1);
        b.layer(&[0, 1, 2, 3], &r2);
    }
    assert_eq!(
        decide_leaders(&b.dag, &b.committee, None),
        Err(ConflictingCertificates(Slot {
            round: 1,
            author: leader
        }))
    );
}

#[test]
fn dag_waits_for_ancestors() {
    let mut source = Builder::new();
    source.full_layers(genesis(), 3);
    let blocks: Vec<_> = (1..=3)
        .flat_map(|round| source.dag.round(round).cloned().collect::<Vec<_>>())
        .collect();

    let mut dag = Dag::new(0);
    for block in blocks[1..].iter().rev() {
        assert!(!matches!(dag.insert(block.clone()), Insert::Equivocation));
    }
    assert_eq!(dag.missing().collect::<Vec<_>>(), [blocks[0].reference()]);
    let Insert::Accepted(accepted) = dag.insert(blocks[0].clone()) else {
        panic!()
    };
    // The other round 1 blocks were already in; everything above hung on the missing one.
    assert_eq!(accepted.len(), 9);
    assert_eq!((dag.suspended_len(), dag.missing().count()), (0, 0));
}

#[test]
fn garbage_collection_releases_blocks_waiting_for_collected_ancestors() {
    let mut source = Builder::new();
    source.full_layers(genesis(), 3);
    let mut dag = Dag::new(0);
    for round in 2..=3 {
        for block in source.dag.round(round) {
            assert_eq!(dag.insert(block.clone()), Insert::Suspended);
        }
    }
    assert_eq!(dag.collect_garbage(1).len(), 8);
    assert_eq!((dag.suspended_len(), dag.missing().count()), (0, 0));

    let old = source.dag.round(1).next().unwrap().clone();
    assert_eq!(dag.insert(old), Insert::Ignored);
}

#[test]
fn unreferenced_equivocations_are_dropped() {
    let mut b = Builder::new();
    let first = b.block_with(0, &genesis(), "first");
    let mut other = Builder::new();
    let second = other.block_with(0, &genesis(), "second");
    let second = other.dag.get(&second).unwrap().clone();
    assert_eq!(b.dag.insert(second), Insert::Equivocation);
    assert_eq!(b.dag.slot(first.slot()).count(), 1);
}

#[test]
fn quorum_counts_every_authority_once() {
    let committee = committee();
    assert_eq!(committee.quorum(), 3);
    assert!(!committee.is_quorum([0, 0, 0, 1]));
    assert!(!committee.is_quorum([0, 1, 7]));
    assert!(committee.is_quorum([0, 1, 3]));
    for (n, quorum) in [
        (1, 1),
        (2, 2),
        (3, 3),
        (4, 3),
        (5, 4),
        (6, 5),
        (7, 5),
        (10, 7),
    ] {
        let committee = committee_with(&vec![1; n], ProtocolParams::default()).unwrap();
        assert_eq!(committee.quorum(), quorum, "n = {n}");
    }
}

#[test]
fn leaders_are_distinct_and_proportional_to_stake() {
    let params = ProtocolParams {
        leaders_per_round: 2,
        ..Default::default()
    };
    let committee = committee_with(&[1, 1, 1, 7], params).unwrap();
    let mut first = [0u32; 4];
    for round in 1..=4000 {
        let leaders = committee.leaders(round);
        assert_eq!(leaders.len(), 2);
        assert_ne!(leaders[0].author, leaders[1].author);
        first[leaders[0].author as usize] += 1;
    }
    assert!((2600..3000).contains(&first[3]), "{first:?}");
}

#[test]
fn invalid_committees_are_rejected() {
    let params = ProtocolParams::default();
    assert_eq!(
        committee_with(&[], params).unwrap_err(),
        CommitteeError::Empty
    );
    assert_eq!(
        committee_with(&[1, 0], params).unwrap_err(),
        CommitteeError::ZeroStake(1)
    );
    assert_eq!(
        committee_with(&[u64::MAX, 1], params).unwrap_err(),
        CommitteeError::StakeOverflow
    );
    let params = ProtocolParams {
        leaders_per_round: 5,
        ..params
    };
    assert_eq!(
        committee_with(&[1; 4], params).unwrap_err(),
        CommitteeError::InvalidLeaderCount
    );
}

#[test]
fn malformed_blocks_are_rejected() {
    let committee = committee();
    let keys = keys(4);
    let valid = DagBlock {
        round: 1,
        author: 0,
        timestamp_ms: 1,
        parents: genesis(),
        transactions: vec![Bytes::from_static(b"tx")],
        state_vote: None,
    };
    let check = |edit: &dyn Fn(&mut DagBlock)| {
        let mut block = valid.clone();
        edit(&mut block);
        let key = &keys[(block.author as usize).min(3)];
        committee
            .verify_block(block.sign(key, &committee))
            .map(|_| ())
    };
    let unknown = BlockRef {
        digest: B256::ZERO,
        ..BlockRef::genesis(1)
    };

    assert_eq!(check(&|_| {}), Ok(()));
    assert_eq!(
        check(&|b| b.author = 9),
        Err(InvalidBlock::UnknownAuthor(9))
    );
    assert_eq!(check(&|b| b.round = 0), Err(InvalidBlock::GenesisRound));
    assert_eq!(
        check(&|b| b.parents.swap(0, 1)),
        Err(InvalidBlock::MissingOwnParent)
    );
    assert_eq!(
        check(&|b| b.parents.truncate(2)),
        Err(InvalidBlock::NoQuorum(2))
    );
    assert_eq!(check(&|b| b.round = 2), Err(InvalidBlock::NoQuorum(0)));
    assert_eq!(
        check(&|b| b.parents[1] = unknown),
        Err(InvalidBlock::UnknownParent(unknown))
    );
    assert_eq!(
        check(&|b| b.parents[1] = b.parents[2]),
        Err(InvalidBlock::DuplicateParent(2))
    );
    let future = BlockRef {
        round: 1,
        ..unknown
    };
    assert_eq!(
        check(&|b| b.parents[1] = future),
        Err(InvalidBlock::ParentRound(future))
    );
    let huge = Bytes::from(vec![0; committee.params().max_block_bytes + 1]);
    assert_eq!(
        check(&|b| b.transactions = vec![huge.clone()]),
        Err(InvalidBlock::TooLarge)
    );

    // Tampering after signing, the wrong key, and a signature for another chain.
    let mut tampered = valid.clone().sign(&keys[0], &committee);
    tampered.block.timestamp_ms += 1;
    assert_eq!(
        committee.verify_block(tampered),
        Err(InvalidBlock::Signature)
    );
    let wrong_key = valid.clone().sign(&keys[1], &committee);
    assert_eq!(
        committee.verify_block(wrong_key),
        Err(InvalidBlock::Signature)
    );
    let params = ProtocolParams {
        gc_depth: 65,
        ..Default::default()
    };
    let other_chain = committee_with(&[1; 4], params).unwrap();
    let replayed = valid.sign(&keys[0], &other_chain);
    assert_eq!(
        committee.verify_block(replayed),
        Err(InvalidBlock::Signature)
    );
}

#[test]
fn commits_can_start_at_any_index() {
    struct Nothing;
    impl crate::PayloadSource for Nothing {
        fn select(&mut self, _: Round) -> Vec<Bytes> {
            vec![]
        }
        fn on_commit(&mut self, _: &crate::CommittedSubDag) {}
    }
    use crate::DagConsensus;

    let first = committee_with(&[1], ProtocolParams::default()).unwrap();
    let id = first.id();
    let committee = std::sync::Arc::new(first.starting_at(10));
    assert_ne!(committee.id(), id);
    let store = std::sync::Arc::new(crate::RedbStore::in_memory(committee.id()).unwrap());
    let timing = crate::Timing {
        leader_timeout_ms: 1,
        min_round_interval_ms: 1,
    };
    let key = keys(1).remove(0);
    let new = || {
        crate::Mysticeti::new(committee.clone(), timing, Some(key.clone()), store.clone()).unwrap()
    };
    let mut engine = new();
    assert_eq!(engine.status().last_commit_index, 9);
    let mut commits = vec![];
    for now in 1..20 {
        engine.try_propose(now * 10, &mut Nothing).unwrap();
        commits.extend(engine.try_commit(now * 10).unwrap());
    }
    assert!(commits.len() > 5);
    assert_eq!(commits[0].record.parent, committee.id());
    for (index, commit) in (10..).zip(&commits) {
        assert_eq!(commit.record.index, index);
    }
    // Also after a restart.
    assert_eq!(new().status(), engine.status());
}
