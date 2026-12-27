//! The in-memory window of the DAG.
//!
//! Only causally complete blocks enter the DAG: every parent above the garbage collection floor
//! is present. Blocks that arrive early are parked until their ancestors show up.

use crate::{
    committee::Committee,
    types::{AuthorityIndex, BlockRef, Round, Slot, VerifiedBlock},
};
use alloy_primitives::B256;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

#[derive(Debug)]
struct Entry {
    block: VerifiedBlock,
    committed: bool,
}

/// What happened to a block handed to [`Dag::insert`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Insert {
    /// Already known, or too old to matter.
    Ignored,
    /// Waiting for missing ancestors.
    Suspended,
    /// The author already has a different block in this slot and nobody references this one.
    Equivocation,
    /// These blocks became causally complete, in causal order.
    Accepted(Vec<VerifiedBlock>),
}

#[derive(Debug, Default)]
pub(crate) struct Dag {
    entries: BTreeMap<BlockRef, Entry>,
    /// Blocks waiting for ancestors, with the ancestors they wait for.
    suspended: HashMap<BlockRef, (VerifiedBlock, HashSet<BlockRef>)>,
    /// Ancestors that are not part of the DAG yet (absent or suspended) and who waits for them.
    waiting: BTreeMap<BlockRef, HashSet<BlockRef>>,
    /// Highest accepted block per authority.
    latest: BTreeMap<AuthorityIndex, BlockRef>,
    /// Blocks at or below this round are no longer kept, required or accepted.
    floor: Round,
}

impl Dag {
    pub(crate) fn new(floor: Round) -> Self {
        Self {
            floor,
            ..Default::default()
        }
    }

    pub(crate) const fn floor(&self) -> Round {
        self.floor
    }

    pub(crate) fn get(&self, reference: &BlockRef) -> Option<&VerifiedBlock> {
        self.entries.get(reference).map(|entry| &entry.block)
    }

    pub(crate) fn highest_round(&self) -> Round {
        self.entries
            .last_key_value()
            .map_or(self.floor, |(reference, _)| reference.round)
    }

    pub(crate) fn latest(&self, author: AuthorityIndex) -> Option<&VerifiedBlock> {
        self.latest
            .get(&author)
            .and_then(|reference| self.get(reference))
    }

    pub(crate) fn round(&self, round: Round) -> impl Iterator<Item = &VerifiedBlock> {
        self.entries
            .range(BlockRef::round_start(round)..BlockRef::round_start(round + 1))
            .map(|(_, entry)| &entry.block)
    }

    /// All blocks in a slot. More than one means the author equivocated.
    pub(crate) fn slot(&self, slot: Slot) -> impl DoubleEndedIterator<Item = &VerifiedBlock> {
        let Slot { round, author } = slot;
        self.entries
            .range(
                BlockRef {
                    round,
                    author,
                    digest: B256::ZERO,
                }..=BlockRef {
                    round,
                    author,
                    digest: B256::repeat_byte(0xff),
                },
            )
            .map(|(_, entry)| &entry.block)
    }

    /// The newest block of `author` at or below `round`.
    pub(crate) fn latest_at_or_below(
        &self,
        author: AuthorityIndex,
        round: Round,
    ) -> Option<&VerifiedBlock> {
        if let Some(latest) = self.latest(author)
            && latest.round <= round
        {
            return Some(latest);
        }
        (self.floor + 1..=round)
            .rev()
            .find_map(|round| self.slot(Slot { round, author }).next())
    }

    /// Whether blocks from a quorum of authorities exist in `round`.
    pub(crate) fn has_quorum(&self, round: Round, committee: &Committee) -> bool {
        committee.is_quorum(self.round(round).map(|block| block.author))
    }

    pub(crate) fn suspended_len(&self) -> usize {
        self.suspended.len()
    }

    pub(crate) fn suspended_by(&self, author: AuthorityIndex) -> usize {
        self.suspended
            .keys()
            .filter(|reference| reference.author == author)
            .count()
    }

    /// Whether some other block is waiting for this one.
    pub(crate) fn is_wanted(&self, reference: &BlockRef) -> bool {
        self.waiting.contains_key(reference)
    }

    /// Ancestors that have to be fetched from peers, oldest first.
    pub(crate) fn missing(&self) -> impl Iterator<Item = BlockRef> {
        self.waiting
            .keys()
            .filter(|reference| !self.suspended.contains_key(*reference))
            .copied()
    }

    pub(crate) fn insert(&mut self, block: VerifiedBlock) -> Insert {
        let reference = block.reference();
        if reference.round <= self.floor
            || self.entries.contains_key(&reference)
            || self.suspended.contains_key(&reference)
        {
            return Insert::Ignored;
        }
        // Honest authorities fill a slot once. Alternative blocks are only of interest if they
        // made it into somebody's causal history; dropping the rest bounds what an equivocating
        // authority can make us store.
        if !self.is_wanted(&reference) && self.slot(reference.slot()).next().is_some() {
            return Insert::Equivocation;
        }

        let missing: HashSet<_> = block
            .parents
            .iter()
            .filter(|parent| parent.round > self.floor && !self.entries.contains_key(*parent))
            .copied()
            .collect();
        if !missing.is_empty() {
            for parent in &missing {
                self.waiting.entry(*parent).or_default().insert(reference);
            }
            self.suspended.insert(reference, (block, missing));
            return Insert::Suspended;
        }

        let mut accepted = Vec::new();
        self.accept(block, &mut accepted);
        Insert::Accepted(accepted)
    }

    /// Re-adds a block that was accepted before a restart.
    pub(crate) fn restore(&mut self, block: VerifiedBlock) {
        if block.round > self.floor {
            self.accept(block, &mut Vec::new());
        }
    }

    /// Adds a causally complete block and everything it unblocks.
    fn accept(&mut self, block: VerifiedBlock, accepted: &mut Vec<VerifiedBlock>) {
        let mut ready = vec![block];
        while let Some(block) = ready.pop() {
            let reference = block.reference();
            let latest = self.latest.entry(reference.author).or_insert(reference);
            if reference.round > latest.round {
                *latest = reference;
            }
            self.entries.insert(
                reference,
                Entry {
                    block: block.clone(),
                    committed: false,
                },
            );
            accepted.push(block);
            self.resolve(reference, &mut ready);
        }
    }

    /// Stops waiting for `ancestor`, collecting blocks that have nothing left to wait for.
    fn resolve(&mut self, ancestor: BlockRef, ready: &mut Vec<VerifiedBlock>) {
        for dependent in self.waiting.remove(&ancestor).into_iter().flatten() {
            let Some((_, missing)) = self.suspended.get_mut(&dependent) else {
                continue;
            };
            missing.remove(&ancestor);
            if missing.is_empty() {
                let (block, _) = self.suspended.remove(&dependent).expect("just looked up");
                ready.push(block);
            }
        }
    }

    pub(crate) fn mark_committed(&mut self, reference: &BlockRef) {
        if let Some(entry) = self.entries.get_mut(reference) {
            entry.committed = true;
        }
    }

    /// Collects the not yet committed causal history of `leader` above `floor` and marks it
    /// committed. The result is sorted by round, author and digest, which is a causal order.
    pub(crate) fn commit_history(
        &mut self,
        leader: &VerifiedBlock,
        floor: Round,
    ) -> Vec<VerifiedBlock> {
        let mut history = BTreeMap::new();
        let mut stack = vec![leader.reference()];
        while let Some(reference) = stack.pop() {
            if reference.round <= floor {
                continue;
            }
            let entry = self
                .entries
                .get_mut(&reference)
                .expect("DAG is causally complete");
            if std::mem::replace(&mut entry.committed, true) {
                continue;
            }
            stack.extend(&entry.block.parents);
            history.insert(reference, entry.block.clone());
        }
        history.into_values().collect()
    }

    /// Blocks in `round` that are in the causal history of `from`.
    pub(crate) fn linked(&self, from: &VerifiedBlock, round: Round) -> Vec<&VerifiedBlock> {
        let mut frontier = BTreeSet::from([from.reference()]);
        let mut linked = Vec::new();
        // Visits references in descending order, so everything is expanded at most once.
        while let Some(reference) = frontier.pop_last() {
            if reference.round < round {
                break;
            }
            let block = self.get(&reference).expect("DAG is causally complete");
            if reference.round == round {
                linked.push(block);
            } else {
                frontier.extend(block.parents.iter().filter(|parent| parent.round >= round));
            }
        }
        linked
    }

    /// Raises the garbage collection floor. Suspended blocks that only waited for ancestors below
    /// the new floor become acceptable and are returned.
    pub(crate) fn collect_garbage(&mut self, floor: Round) -> Vec<VerifiedBlock> {
        if floor <= self.floor {
            return Vec::new();
        }
        self.floor = floor;
        let first_kept = BlockRef::round_start(floor + 1);
        self.entries = self.entries.split_off(&first_kept);
        self.latest.retain(|_, reference| reference.round > floor);

        let mut ready = Vec::new();
        while let Some((reference, _)) = self.waiting.first_key_value()
            && *reference < first_kept
        {
            let reference = *reference;
            self.suspended.remove(&reference);
            self.resolve(reference, &mut ready);
        }
        // A suspended block at or below the floor may not be anyone's ancestor.
        let stale: Vec<_> = self
            .suspended
            .keys()
            .filter(|reference| reference.round <= floor)
            .copied()
            .collect();
        for reference in stale {
            let (_, missing) = self.suspended.remove(&reference).expect("key exists");
            for ancestor in missing {
                if let Some(dependents) = self.waiting.get_mut(&ancestor) {
                    dependents.remove(&reference);
                    if dependents.is_empty() {
                        self.waiting.remove(&ancestor);
                    }
                }
            }
        }

        let mut accepted = Vec::new();
        for block in ready {
            if block.round > floor {
                self.accept(block, &mut accepted);
            }
        }
        accepted
    }
}
