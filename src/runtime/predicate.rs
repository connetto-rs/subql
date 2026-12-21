//! Predicate storage with deduplication and refcounting

use super::ids::{ConsumerOrdinal, PredicateHash, PredicateId};
use super::indexes::IndexableAtom;
use crate::backend::{PgVersion, Postgres};
use crate::term::TermSeed;
use crate::term::{TermGrant, TermKey, TermRow, TermSubject};
use crate::{
    compiler::{sql_shape::QueryProjection, BytecodeProgram, PrefilterPlan},
    ColumnId, IdTypes, SubscriptionId, SubscriptionScope,
};
use hashbrown::{HashMap, HashSet};
use roaring::RoaringBitmap;
use rpds::{HashTrieMapSync, RedBlackTreeSetSync};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Compiled predicate and metadata for PostgreSQL version `V`.
pub struct Predicate<V: PgVersion + 'static> {
    /// Stable predicate ID (slab index).
    pub id: PredicateId,
    /// Hash of normalized SQL (for deduplication).
    pub hash: PredicateHash,
    /// Normalized / canonicalised SQL WHERE clause.
    pub normalized_sql: Arc<str>,
    /// Compiled bytecode for VM evaluation.
    pub bytecode: Arc<BytecodeProgram<Postgres<V>>>,
    /// Columns the predicate reads, plus the aggregated column for a column
    /// aggregate. Prunes aggregate UPDATE candidates, and selects row
    /// predicates reading a cell that failed to decode.
    pub dependency_columns: Arc<[ColumnId]>,
    /// Precomputed indexable atoms for this predicate.
    pub index_atoms: Arc<[IndexableAtom]>,
    /// Planner metadata used for OR/NOT-aware candidate pruning.
    pub prefilter_plan: Arc<PrefilterPlan>,
    /// Projection kind: row events or aggregate deltas.
    pub projection: QueryProjection,
    /// Canonical group identity selected during planning.
    pub group_key_encoder: Option<crate::backend::GroupKeyEncoder<Postgres<V>>>,
    /// Reference count (number of subscriptions using this predicate).
    /// Timestamp for conflict resolution in merge (milliseconds since Unix epoch).
    pub updated_at_unix_ms: u64,
}

impl<V: PgVersion + 'static> Clone for Predicate<V> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            hash: self.hash,
            normalized_sql: Arc::clone(&self.normalized_sql),
            bytecode: Arc::clone(&self.bytecode),
            dependency_columns: Arc::clone(&self.dependency_columns),
            index_atoms: Arc::clone(&self.index_atoms),
            prefilter_plan: Arc::clone(&self.prefilter_plan),
            projection: self.projection.clone(),
            group_key_encoder: self.group_key_encoder.clone(),
            updated_at_unix_ms: self.updated_at_unix_ms,
        }
    }
}

impl<V: PgVersion + 'static> core::fmt::Debug for Predicate<V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Predicate")
            .field("id", &self.id)
            .field("hash", &self.hash)
            .field("normalized_sql", &self.normalized_sql)
            .field("bytecode", &self.bytecode)
            .field("dependency_columns", &self.dependency_columns)
            .field("index_atoms", &self.index_atoms)
            .field("prefilter_plan", &self.prefilter_plan)
            .field("projection", &self.projection)
            .field("group_key_encoder", &self.group_key_encoder)
            .field("updated_at_unix_ms", &self.updated_at_unix_ms)
            .finish()
    }
}

impl<V: PgVersion + 'static> Predicate<V> {
    /// The hash the statement alone gives this predicate, which differs from [`Self::hash`] only when it tracks columns.
    #[must_use]
    pub(crate) fn statement_hash(&self) -> PredicateHash {
        match &self.projection {
            QueryProjection::Columns { tracked, .. } if !tracked.is_empty() => {
                crate::compiler::canonicalize::hash_sql(
                    &crate::compiler::parser::statement_hash_input(
                        &self.normalized_sql,
                        &self.projection,
                    ),
                )
            }
            _ => self.hash,
        }
    }
}

/// Subscription binding (consumer -> predicate -> subscription)
#[derive(Debug)]
pub struct SubscriptionBinding<I: IdTypes> {
    /// Engine-assigned subscription identifier
    pub subscription_id: SubscriptionId,
    /// Predicate this subscription uses
    pub predicate_id: PredicateId,
    /// Consumer who owns this subscription
    pub consumer_id: I::ConsumerId,
    /// Dense consumer ordinal for bitmap indexing
    pub consumer_ordinal: ConsumerOrdinal,
    /// Lifetime scope: durable or session-bound
    pub scope: SubscriptionScope<I>,
    /// Timestamp for conflict resolution
    pub updated_at_unix_ms: u64,
}

impl<I: IdTypes> Clone for SubscriptionBinding<I> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<I: IdTypes> Copy for SubscriptionBinding<I> {}

/// Which subscribers one membership term admits, for one predicate's slot.
///
/// Two indexes over the same bindings, because the set moves from both ends. A
/// changed row of the subscribed table carries the compared value and asks which
/// subscribers it admits. A changed row of the membership table carries a
/// subscriber and a value, and asks which of this predicate's subscribers claim
/// that identity, so it can move them under that value.
///
/// A caller states a set of subjects, so the second question is ambiguous when a
/// row disappears: two of its subjects may grant the same value, and dropping the
/// caller because one of them stopped would lose rows the other still reaches,
/// permanently. The granting subjects are therefore kept, for the ordinals
/// claiming more than one and no others.
#[derive(Clone, Debug)]
pub struct TermMembers {
    /// Which consumer ordinals a compared value row admits, keyed by the
    /// values in the filter's column order (one-wide for a single-column
    /// term).
    by_value: TermAdmissions,
    /// Which consumer ordinals claim each subscriber identity.
    by_subscriber: HashTrieMapSync<TermSubject, RoaringBitmap>,
    /// Ordinals holding at least one claim, so seeding one a second time is
    /// recognised without reading the claim index backwards.
    claimed: RoaringBitmap,
    /// Ordinals claiming more than one subject, the only ones whose admissions
    /// are attributed.
    several: RoaringBitmap,
    /// Which subjects of a several-subject ordinal grant a value row, keyed by
    /// ordinal first so a withdrawal reaches them through the row it holds.
    granted_by: HashTrieMapSync<ConsumerOrdinal, TermGrants>,
    /// Ordinals whose member rows may have moved since their set was last
    /// stated, until a reread of their seed restates it.
    awaiting: RoaringBitmap,
}

/// Which ordinals each compared value row admits.
pub type TermAdmissions = HashTrieMapSync<TermRow, RoaringBitmap>;

/// Which subjects of one ordinal grant each value row it holds.
pub type TermGrants = HashTrieMapSync<TermRow, Vec<TermSubject>>;

impl Default for TermMembers {
    fn default() -> Self {
        Self {
            by_value: TermAdmissions::new_sync(),
            by_subscriber: HashTrieMapSync::new_sync(),
            claimed: RoaringBitmap::new(),
            several: RoaringBitmap::new(),
            granted_by: HashTrieMapSync::new_sync(),
            awaiting: RoaringBitmap::new(),
        }
    }
}

impl TermMembers {
    /// The consumer ordinals `values` admit, empty when they admit none.
    #[must_use]
    pub fn admits(&self, values: &[TermKey]) -> Option<&RoaringBitmap> {
        self.by_value.get(values)
    }

    /// The ordinals `values` admit today, ready to be changed and put back.
    fn admitted(&self, values: &[TermKey]) -> RoaringBitmap {
        self.by_value.get(values).cloned().unwrap_or_default()
    }

    /// Record that `ordinal` matches `values` through this term, granted by
    /// `subject`.
    fn admit(&mut self, subject: &[TermKey], values: TermRow, ordinal: ConsumerOrdinal) {
        if self.several.contains(ordinal.get()) {
            self.grant(ordinal, &values, subject);
        }
        let mut admitted = self.admitted(&values);
        admitted.insert(ordinal.get());
        self.by_value.insert_mut(values, admitted);
    }

    /// Record that `subject` grants `values` to `ordinal`.
    fn grant(&mut self, ordinal: ConsumerOrdinal, values: &TermRow, subject: &[TermKey]) {
        let mut rows = self
            .granted_by
            .get(&ordinal)
            .cloned()
            .unwrap_or_else(TermGrants::new_sync);
        let mut granting = rows.get(values).cloned().unwrap_or_default();
        if !granting.iter().any(|held| held.as_slice() == subject) {
            granting.push(subject.to_vec());
        }
        rows.insert_mut(values.clone(), granting);
        self.granted_by.insert_mut(ordinal, rows);
    }

    /// Record that `ordinal` filters for every subject in `subjects`.
    ///
    /// An ordinal claiming several of them has its admissions attributed from
    /// here on. One that claimed a single subject until now was admitted
    /// through that subject and no other, so the rows it already holds are
    /// attributed to it here rather than left for the first withdrawal to take.
    fn claim(&mut self, subjects: &[TermSubject], ordinal: ConsumerOrdinal) {
        let held = if self.claimed.contains(ordinal.get()) && !self.several.contains(ordinal.get())
        {
            self.subjects_of(ordinal)
        } else {
            Vec::new()
        };
        for subject in subjects {
            let mut claiming = self.by_subscriber.get(subject).cloned().unwrap_or_default();
            claiming.insert(ordinal.get());
            self.by_subscriber.insert_mut(subject.clone(), claiming);
        }
        self.claimed.insert(ordinal.get());

        if self.several.contains(ordinal.get()) {
            return;
        }
        let distinct = held.len() + subjects.iter().filter(|new| !held.contains(new)).count();
        if distinct < 2 {
            return;
        }
        self.several.insert(ordinal.get());
        let [granted] = held.as_slice() else {
            return;
        };
        let mut backfilled = TermGrants::new_sync();
        for (values, admitted) in &self.by_value {
            if admitted.contains(ordinal.get()) {
                backfilled.insert_mut(values.clone(), vec![granted.clone()]);
            }
        }
        self.granted_by.insert_mut(ordinal, backfilled);
    }

    /// The subjects `ordinal` claims today.
    ///
    /// Reads the claim index backwards, which only a second seeding of an
    /// ordinal already claiming one subject needs.
    fn subjects_of(&self, ordinal: ConsumerOrdinal) -> Vec<TermSubject> {
        self.by_subscriber
            .iter()
            .filter(|(_, ordinals)| ordinals.contains(ordinal.get()))
            .map(|(subject, _)| subject.clone())
            .collect()
    }

    /// The consumer ordinals filtering for `subscriber`.
    #[must_use]
    pub fn claimed_by(&self, subscriber: &[TermKey]) -> Option<&RoaringBitmap> {
        self.by_subscriber.get(subscriber)
    }

    /// The ordinals holding at least one subject claim.
    #[must_use]
    pub const fn claimed(&self) -> &RoaringBitmap {
        &self.claimed
    }

    /// The ordinals whose set awaits a reread of their seed.
    #[must_use]
    pub const fn awaiting(&self) -> &RoaringBitmap {
        &self.awaiting
    }

    /// Mark `ordinals` as awaiting a reread of their seed.
    pub fn await_restatement(&mut self, ordinals: &RoaringBitmap) {
        self.awaiting |= ordinals;
    }

    /// Replace what `ordinal` holds with `rows`, each value row beside the
    /// subject granting it, and report the value rows that entered and left.
    ///
    /// `settled` ends the wait for a reread.
    ///
    /// # Errors
    ///
    /// The first subject of `rows` that `ordinal` does not claim, with nothing
    /// changed.
    pub fn restate(
        &mut self,
        ordinal: ConsumerOrdinal,
        rows: &[TermGrant],
        settled: bool,
    ) -> Result<crate::term::TermRestated, TermSubject> {
        let subjects = self.subjects_of(ordinal);
        if let Some((unclaimed, _)) = rows.iter().find(|(subject, _)| !subjects.contains(subject)) {
            return Err(unclaimed.clone());
        }
        let only = RoaringBitmap::from_iter([ordinal.get()]);
        let mut held: Vec<TermGrant> = Vec::new();
        for (values, admitted) in &self.by_value {
            if !admitted.contains(ordinal.get()) {
                continue;
            }
            match self.granted_by.get(&ordinal) {
                Some(grants) => {
                    for subject in grants.get(values).into_iter().flatten() {
                        held.push((subject.clone(), values.clone()));
                    }
                }
                None => held.extend(
                    subjects
                        .first()
                        .map(|subject| (subject.clone(), values.clone())),
                ),
            }
        }
        let mut entered = Vec::new();
        for (subject, values) in rows {
            if !held
                .iter()
                .any(|pair| pair.0 == *subject && pair.1 == *values)
                && !self.widen(values.clone(), subject, &only).is_empty()
                && !entered.contains(values)
            {
                entered.push(values.clone());
            }
        }
        let mut left = Vec::new();
        for (subject, values) in &held {
            if !rows
                .iter()
                .any(|pair| pair.0 == *subject && pair.1 == *values)
                && !self.narrow(values, subject, &only).is_empty()
            {
                left.push(values.clone());
            }
        }
        if settled {
            self.awaiting.remove(ordinal.get());
        }
        Ok((entered, left))
    }

    /// One seed per ordinal holding a subject claim, pairing its claimed subjects with the value rows it admits today, each row under the subject granting it.
    #[must_use]
    pub(crate) fn snapshot_seeds(&self) -> Vec<(ConsumerOrdinal, TermSeed)> {
        let mut seeds: BTreeMap<ConsumerOrdinal, TermSeed> = BTreeMap::new();
        for ordinal in &self.claimed {
            seeds.insert(
                ConsumerOrdinal::new(ordinal),
                TermSeed {
                    subjects: Vec::new(),
                    rows: Vec::new(),
                },
            );
        }
        for (subject, ordinals) in &self.by_subscriber {
            for ordinal in ordinals {
                if let Some(seed) = seeds.get_mut(&ConsumerOrdinal::new(ordinal)) {
                    seed.subjects.push(subject.clone());
                }
            }
        }
        for (values, ordinals) in &self.by_value {
            for ordinal in ordinals {
                let Some(seed) = seeds.get_mut(&ConsumerOrdinal::new(ordinal)) else {
                    continue;
                };
                let [sole] = seed.subjects.as_slice() else {
                    continue;
                };
                seed.rows.push((sole.clone(), values.clone()));
            }
        }
        for (ordinal, rows) in &self.granted_by {
            let Some(seed) = seeds.get_mut(ordinal) else {
                continue;
            };
            for (values, subjects) in rows {
                for subject in subjects {
                    seed.rows.push((subject.clone(), values.clone()));
                }
            }
        }
        seeds.into_iter().collect()
    }

    /// Add `ordinals` to the set `values` admit, as a membership row naming
    /// `subject` appearing does, and report the ones that did not hold it
    /// already.
    pub fn widen(
        &mut self,
        values: TermRow,
        subject: &[TermKey],
        ordinals: &RoaringBitmap,
    ) -> RoaringBitmap {
        for ordinal in &(ordinals & &self.several) {
            self.grant(ConsumerOrdinal::new(ordinal), &values, subject);
        }
        let mut admitted = self.admitted(&values);
        let entered = ordinals - &admitted;
        admitted |= ordinals;
        self.by_value.insert_mut(values, admitted);
        entered
    }

    /// Take `ordinals` out of the set `values` admit, as a membership row
    /// naming `subject` disappearing does, and report the ones that left.
    ///
    /// An ordinal claiming several subjects keeps the row while another of them
    /// still grants it, which is the whole reason the grants are kept.
    pub fn narrow(
        &mut self,
        values: &[TermKey],
        subject: &[TermKey],
        ordinals: &RoaringBitmap,
    ) -> RoaringBitmap {
        let Some(admitted) = self.by_value.get(values) else {
            return RoaringBitmap::new();
        };
        let mut left = ordinals & admitted;
        for ordinal in &(&left & &self.several) {
            let ordinal = ConsumerOrdinal::new(ordinal);
            let Some(rows) = self.granted_by.get(&ordinal) else {
                continue;
            };
            let Some(granting) = rows.get(values) else {
                continue;
            };
            let mut granting = granting.clone();
            granting.retain(|held| held != subject);
            let mut rows = rows.clone();
            if granting.is_empty() {
                rows.remove_mut(values);
            } else {
                left.remove(ordinal.get());
                rows.insert_mut(values.to_vec(), granting);
            }
            self.granted_by.insert_mut(ordinal, rows);
        }
        let mut admitted = self.admitted(values);
        admitted -= &left;
        if admitted.is_empty() {
            self.by_value.remove_mut(values);
        } else {
            self.by_value.insert_mut(values.to_vec(), admitted);
        }
        left
    }

    /// Take every value this term admits, leaving it admitting none.
    ///
    /// The subscriber claims stay: the subscriptions are still registered and
    /// still filter for the same identities, so a membership row appearing again
    /// moves them back.
    pub fn clear_admissions(&mut self) -> Vec<(TermRow, RoaringBitmap)> {
        let withdrawn = self
            .by_value
            .iter()
            .map(|(values, admitted)| (values.clone(), admitted.clone()))
            .collect();
        self.by_value = TermAdmissions::new_sync();
        self.granted_by = HashTrieMapSync::new_sync();
        withdrawn
    }

    /// Drop `ordinal` from every set, as unbinding its subscription does.
    fn forget(&mut self, ordinal: ConsumerOrdinal) {
        self.by_value = forgotten(&self.by_value, ordinal);
        self.by_subscriber = forgotten(&self.by_subscriber, ordinal);
        self.granted_by.remove_mut(&ordinal);
        self.claimed.remove(ordinal.get());
        self.several.remove(ordinal.get());
        self.awaiting.remove(ordinal.get());
    }
}

/// `index` without `ordinal`, dropping every key it leaves admitting nobody.
///
/// Only the keys that held the ordinal are rewritten, so unbinding one
/// subscription reads the index but copies the paths it actually changes.
fn forgotten<K>(
    index: &HashTrieMapSync<K, RoaringBitmap>,
    ordinal: ConsumerOrdinal,
) -> HashTrieMapSync<K, RoaringBitmap>
where
    K: Eq + core::hash::Hash + Clone,
{
    let mut kept = index.clone();
    for (key, set) in index {
        if !set.contains(ordinal.get()) {
            continue;
        }
        let mut set = set.clone();
        set.remove(ordinal.get());
        if set.is_empty() {
            kept.remove_mut(key);
        } else {
            kept.insert_mut(key.clone(), set);
        }
    }
    kept
}

/// Every predicate of one table, by id.
pub type PredicateMap<V> = HashTrieMapSync<PredicateId, Predicate<V>>;

/// Which subscribers each of a predicate's term slots admits, one shared entry
/// per slot.
pub type TermSlots = HashMap<(PredicateId, u16), Arc<TermMembers>>;

/// Every index is shared rather than inline.
///
/// A snapshot is published after each mutation, and the next mutation clones
/// whatever it finds shared. Inline, that was the whole store on every
/// membership event, including the bindings and predicates the event never
/// reads. Shared, the clone copies seven pointers and deepens only into the
/// index the mutation reaches.
/// What a removed binding took with it.
#[derive(Clone, Copy, Debug)]
pub struct BindingRemoved<I: IdTypes> {
    /// The binding that was removed.
    pub binding: SubscriptionBinding<I>,
    /// Whether it was the last reference, so the predicate went too.
    pub predicate_removed: bool,
}

/// Subscriptions, ordered so a walk over them is deterministic and an insert
/// copies a path instead of the whole set.
pub type SubscriptionSet = RedBlackTreeSetSync<SubscriptionId>;

/// Everything a predicate's bindings answer.
///
/// One record rather than three maps keyed alike, because a binding used to
/// write all three and they could only agree by hand.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PredicateBindings {
    /// How many bindings hold the predicate.
    pub refcount: u32,
    /// The consumer ordinals holding it.
    pub consumers: RoaringBitmap,
    /// The subscriptions each ordinal holds it through.
    pub by_ordinal: HashTrieMapSync<ConsumerOrdinal, SubscriptionSet>,
}

impl PredicateBindings {
    /// The subscriptions held by `ordinal`, in order.
    pub(crate) fn subscription_ids(
        &self,
        ordinal: ConsumerOrdinal,
    ) -> impl Iterator<Item = SubscriptionId> + '_ {
        let set = self.by_ordinal.get(&ordinal);
        // A singleton avoids the tree iterator's allocated stack.
        let one = set
            .filter(|set| set.size() == 1)
            .and_then(|set| set.first());
        let many = set.filter(|set| set.size() > 1).map(|set| set.iter());
        one.into_iter().chain(many.into_iter().flatten()).copied()
    }
}

pub struct PredicateStore<I: IdTypes, V: PgVersion + 'static> {
    /// Every predicate on this table, by id.
    pub predicates: PredicateMap<V>,
    /// The next id to hand out when nothing has been released.
    next_predicate: usize,
    /// Ids released by removed predicates, newest first.
    ///
    /// An id is a bit in every candidate bitmap, so handing them out fresh
    /// forever would spread those bitmaps over an ever higher range and walk
    /// a churning partition towards the `u32` ceiling. Reusing the last
    /// released id keeps the space as dense as the slab this replaced.
    released: Vec<PredicateId>,
    /// Hash -> candidate PredicateIds (for deduplication with collision checks).
    pub hash_index: HashTrieMapSync<PredicateHash, Vec<PredicateId>>,
    /// SubscriptionId -> SubscriptionBinding.
    pub bindings: HashTrieMapSync<SubscriptionId, SubscriptionBinding<I>>,
    /// SessionId -> `Vec<SubscriptionId>` (for session cleanup).
    pub scope_index: HashTrieMapSync<I::SessionId, SubscriptionSet>,
    /// PredicateId -> who holds it, and through which subscriptions.
    pub bound: HashTrieMapSync<PredicateId, PredicateBindings>,
    /// The distinct predicates each consumer ordinal holds on this table.
    pub by_consumer: HashTrieMapSync<ConsumerOrdinal, RedBlackTreeSetSync<PredicateId>>,
    /// How many bindings each consumer holds on this table.
    ///
    /// Answers whether a consumer is still referenced without walking every
    /// binding, which unbinding asked once per subscription.
    pub consumer_bindings: HashTrieMapSync<I::ConsumerId, u32>,
    /// (PredicateId, term slot) -> which subscribers that term admits.
    ///
    /// Empty for every predicate carrying no membership term, which is every
    /// predicate until one is registered, so a term-free engine pays one absent
    /// hash lookup per event and nothing else.
    ///
    /// Each slot is shared on its own, so a membership row touching one term
    /// copies that term's members and leaves every other slot's pointer alone.
    pub term_members: Arc<TermSlots>,
}

// Manual cloning keeps `Clone` bounds off the version and identity markers.
impl<I: IdTypes, V: PgVersion + 'static> Clone for PredicateStore<I, V> {
    fn clone(&self) -> Self {
        Self {
            predicates: self.predicates.clone(),
            next_predicate: self.next_predicate,
            released: self.released.clone(),
            hash_index: self.hash_index.clone(),
            bindings: self.bindings.clone(),
            scope_index: self.scope_index.clone(),
            bound: self.bound.clone(),
            by_consumer: self.by_consumer.clone(),
            consumer_bindings: self.consumer_bindings.clone(),
            term_members: Arc::clone(&self.term_members),
        }
    }
}

impl<I: IdTypes, V: PgVersion + 'static> PredicateStore<I, V> {
    /// Create new empty predicate store
    #[must_use]
    pub fn new() -> Self {
        Self {
            predicates: PredicateMap::new_sync(),
            next_predicate: 0,
            released: Vec::new(),
            hash_index: HashTrieMapSync::new_sync(),
            bindings: HashTrieMapSync::new_sync(),
            scope_index: HashTrieMapSync::new_sync(),
            bound: HashTrieMapSync::new_sync(),
            by_consumer: HashTrieMapSync::new_sync(),
            consumer_bindings: HashTrieMapSync::new_sync(),
            term_members: Arc::new(HashMap::new()),
        }
    }

    /// Find predicate by hash (for deduplication)
    #[must_use]
    pub fn find_by_hash(&self, hash: PredicateHash) -> Option<PredicateId> {
        self.hash_index
            .get(&hash)
            .and_then(|ids| ids.first().copied())
    }

    /// Find predicate by hash and normalized SQL.
    #[must_use]
    pub fn find_by_hash_and_sql(
        &self,
        hash: PredicateHash,
        normalized_sql: &str,
    ) -> Option<PredicateId> {
        let ids = self.hash_index.get(&hash)?;
        ids.iter().copied().find(|id| {
            self.get_predicate(*id)
                .is_some_and(|pred| pred.normalized_sql.as_ref() == normalized_sql)
        })
    }

    /// Get predicate by ID
    #[must_use]
    pub fn get_predicate(&self, id: PredicateId) -> Option<&Predicate<V>> {
        self.predicates.get(&id)
    }

    /// The members of one term slot, ready to be changed.
    ///
    /// Deepens the sharing exactly twice, once for the slot table and once for
    /// the slot itself, so a membership row leaves every other slot shared.
    pub(super) fn term_members_mut(
        &mut self,
        pred: PredicateId,
        slot: u16,
    ) -> Option<&mut TermMembers> {
        Arc::make_mut(&mut self.term_members)
            .get_mut(&(pred, slot))
            .map(Arc::make_mut)
    }

    /// Add new predicate
    ///
    /// Returns allocated `PredicateId` from slab insertion.
    pub fn add_predicate(&mut self, mut predicate: Predicate<V>) -> PredicateId {
        let id = self.released.pop().unwrap_or_else(|| {
            let id = PredicateId::from_slab_index(self.next_predicate);
            self.next_predicate += 1;
            id
        });
        let hash = predicate.hash;
        predicate.id = id;

        self.predicates.insert_mut(id, predicate);
        let mut candidates = self.hash_index.get(&hash).cloned().unwrap_or_default();
        candidates.push(id);
        self.hash_index.insert_mut(hash, candidates);

        id
    }

    /// How many bindings hold `id`.
    #[must_use]
    pub fn refcount(&self, id: PredicateId) -> u32 {
        self.bound.get(&id).map_or(0, |held| held.refcount)
    }

    /// The consumer ordinals holding `id`.
    #[must_use]
    pub fn consumers_of(&self, id: PredicateId) -> Option<&RoaringBitmap> {
        self.bound.get(&id).map(|held| &held.consumers)
    }

    /// The subscriptions through which `ordinal` holds `id`.
    #[must_use]
    pub fn subscriptions_of(
        &self,
        id: PredicateId,
        ordinal: ConsumerOrdinal,
    ) -> Option<&SubscriptionSet> {
        self.bound
            .get(&id)
            .and_then(|held| held.by_ordinal.get(&ordinal))
    }

    /// The ids [`subscriptions_of`](Self::subscriptions_of) holds, in order.
    pub fn subscription_ids_of(
        &self,
        id: PredicateId,
        ordinal: ConsumerOrdinal,
    ) -> impl Iterator<Item = SubscriptionId> + '_ {
        self.bound
            .get(&id)
            .into_iter()
            .flat_map(move |held| held.subscription_ids(ordinal))
    }

    /// The distinct predicates `ordinal` holds, in id order.
    pub(crate) fn predicate_ids_for(
        &self,
        ordinal: ConsumerOrdinal,
    ) -> impl Iterator<Item = PredicateId> + '_ {
        let set = self.by_consumer.get(&ordinal);
        // A singleton avoids the tree iterator's allocated stack.
        let one = set
            .filter(|set| set.size() == 1)
            .and_then(|set| set.first());
        let many = set.filter(|set| set.size() > 1).map(|set| set.iter());
        one.into_iter().chain(many.into_iter().flatten()).copied()
    }

    /// Every predicate that has a holder, with the ordinals holding it.
    pub fn held_predicates(&self) -> impl Iterator<Item = (PredicateId, &RoaringBitmap)> {
        self.bound
            .iter()
            .map(|(pred_id, held)| (*pred_id, &held.consumers))
    }

    /// Read, change and write one predicate's record in a single path copy.
    fn with_bindings(&mut self, id: PredicateId, change: impl FnOnce(&mut PredicateBindings)) {
        let mut held = self.bound.get(&id).cloned().unwrap_or_default();
        change(&mut held);
        if held.refcount == 0 && held.by_ordinal.is_empty() {
            self.bound.remove_mut(&id);
        } else {
            self.bound.insert_mut(id, held);
        }
    }

    /// Remove predicate completely
    fn remove_predicate(&mut self, id: PredicateId) {
        let Some(hash) = self.predicates.get(&id).map(|pred| pred.hash) else {
            return;
        };
        self.predicates.remove_mut(&id);
        self.released.push(id);
        {
            if let Some(ids) = self.hash_index.get(&hash) {
                let mut ids = ids.clone();
                ids.retain(|existing| *existing != id);
                if ids.is_empty() {
                    self.hash_index.remove_mut(&hash);
                } else {
                    self.hash_index.insert_mut(hash, ids);
                }
            }
            self.bound.remove_mut(&id);
            Arc::make_mut(&mut self.term_members).retain(|(pred, _), _| *pred != id);
        }
    }

    /// Add subscription binding
    pub fn add_binding(&mut self, binding: SubscriptionBinding<I>) {
        let sub_id = binding.subscription_id;

        // Overwrite-safe upsert: remove previous secondary index entries when
        // replacing an existing subscription ID.
        let previous = self.bindings.get(&sub_id).copied();
        self.bindings.insert_mut(sub_id, binding);
        if let Some(previous) = previous {
            self.remove_binding_indexes(previous);
        }

        self.add_binding_indexes(binding);
    }

    /// Remove subscription binding
    ///
    /// Returns the removed binding if it existed.
    pub fn remove_binding(&mut self, sub_id: SubscriptionId) -> Option<BindingRemoved<I>> {
        let binding = self.bindings.get(&sub_id).copied()?;
        self.bindings.remove_mut(&sub_id);

        self.remove_binding_indexes(binding);

        // The binding was the reference, so the predicate goes with the last
        // one. Nothing else takes or drops a reference, which is why the
        // count cannot disagree with the bindings that produced it.
        let predicate_removed = self.refcount(binding.predicate_id) == 0
            && self.get_predicate(binding.predicate_id).is_some();
        if predicate_removed {
            self.remove_predicate(binding.predicate_id);
        }

        Some(BindingRemoved {
            binding,
            predicate_removed,
        })
    }

    /// Get all subscription IDs for a session
    #[must_use]
    pub fn get_session_subscriptions(&self, session_id: I::SessionId) -> Option<&SubscriptionSet> {
        self.scope_index.get(&session_id)
    }

    /// Returns `true` if any active binding references the given consumer.
    #[must_use]
    pub fn is_consumer_referenced(&self, consumer_id: I::ConsumerId) -> bool {
        self.consumer_bindings.contains_key(&consumer_id)
    }

    /// Collect the set of distinct consumer IDs across all active bindings.
    #[must_use]
    pub fn active_consumer_ids(&self) -> HashSet<I::ConsumerId> {
        self.consumer_bindings.keys().copied().collect()
    }

    fn add_binding_indexes(&mut self, binding: SubscriptionBinding<I>) {
        let sub_id = binding.subscription_id;
        let pred_id = binding.predicate_id;
        let consumer_ord = binding.consumer_ordinal;

        if let SubscriptionScope::Session(sid) = binding.scope {
            let mut session = self.scope_index.get(&sid).cloned().unwrap_or_default();
            session.insert_mut(sub_id);
            self.scope_index.insert_mut(sid, session);
        }

        let held = self
            .consumer_bindings
            .get(&binding.consumer_id)
            .copied()
            .unwrap_or_default();
        self.consumer_bindings
            .insert_mut(binding.consumer_id, held + 1);

        self.with_bindings(pred_id, |held| {
            held.refcount += 1;
            held.consumers.insert(consumer_ord.get());
            let mut bound = held
                .by_ordinal
                .get(&consumer_ord)
                .cloned()
                .unwrap_or_default();
            bound.insert_mut(sub_id);
            held.by_ordinal.insert_mut(consumer_ord, bound);
        });

        let mut held_preds = self
            .by_consumer
            .get(&consumer_ord)
            .cloned()
            .unwrap_or_default();
        held_preds.insert_mut(pred_id);
        self.by_consumer.insert_mut(consumer_ord, held_preds);
    }

    fn remove_binding_indexes(&mut self, binding: SubscriptionBinding<I>) {
        let sub_id = binding.subscription_id;
        let pred_id = binding.predicate_id;
        let consumer_ord = binding.consumer_ordinal;

        let held = self
            .consumer_bindings
            .get(&binding.consumer_id)
            .copied()
            .unwrap_or_default()
            .saturating_sub(1);
        if held == 0 {
            self.consumer_bindings.remove_mut(&binding.consumer_id);
        } else {
            self.consumer_bindings.insert_mut(binding.consumer_id, held);
        }

        // The record is keyed by exactly this question, and the upsert path
        // asks it while the replacement already sits under the same id.
        let replaced_in_place = self.bindings.get(&sub_id).is_some_and(|replacement| {
            replacement.predicate_id == pred_id && replacement.consumer_ordinal == consumer_ord
        });
        let mut ordinal_left = false;
        self.with_bindings(pred_id, |held| {
            held.refcount = held.refcount.saturating_sub(1);
            let remaining = held.by_ordinal.get(&consumer_ord).map(|bound| {
                let mut bound = bound.clone();
                bound.remove_mut(&sub_id);
                bound
            });
            match remaining {
                Some(bound) if bound.is_empty() => {
                    held.by_ordinal.remove_mut(&consumer_ord);
                }
                Some(bound) => {
                    held.by_ordinal.insert_mut(consumer_ord, bound);
                    ordinal_left = true;
                }
                None => {}
            }
            if !ordinal_left && !replaced_in_place {
                held.consumers.remove(consumer_ord.get());
            }
        });

        if !ordinal_left && !replaced_in_place {
            // Under the same guard as the ordinal: the ordinal is what a term
            // admits, so it stays while any binding still holds it, and a
            // stale ordinal would admit rows to a subscription that is gone.
            for ((pred, _), members) in Arc::make_mut(&mut self.term_members) {
                if *pred == pred_id {
                    Arc::make_mut(members).forget(consumer_ord);
                }
            }
            if let Some(mut held_preds) = self.by_consumer.get(&consumer_ord).cloned() {
                held_preds.remove_mut(&pred_id);
                if held_preds.is_empty() {
                    self.by_consumer.remove_mut(&consumer_ord);
                } else {
                    self.by_consumer.insert_mut(consumer_ord, held_preds);
                }
            }
        }

        if let SubscriptionScope::Session(session_id) = binding.scope {
            if let Some(session) = self.scope_index.get(&session_id) {
                let mut session = session.clone();
                session.remove_mut(&sub_id);
                if session.is_empty() {
                    self.scope_index.remove_mut(&session_id);
                } else {
                    self.scope_index.insert_mut(session_id, session);
                }
            }
        }
    }

    /// Record that `ordinal` filters for `subjects` through the term in `slot`
    /// of `pred`, and matches `rows` today, each through the subject granting
    /// it.
    ///
    /// The rows are what the subscription stated at registration, and the
    /// subjects are what a changed membership row is matched against. Empty
    /// `rows` admit nobody until such a row arrives, which is the partial list
    /// a client is allowed to send.
    pub fn seed_term(
        &mut self,
        pred: PredicateId,
        slot: u16,
        ordinal: ConsumerOrdinal,
        subjects: &[TermSubject],
        rows: Vec<TermGrant>,
    ) {
        let members = Arc::make_mut(
            Arc::make_mut(&mut self.term_members)
                .entry((pred, slot))
                .or_default(),
        );
        members.claim(subjects, ordinal);
        for (subject, row) in rows {
            members.admit(&subject, row, ordinal);
        }
    }

    /// The subscribers one term admits, or [`None`] when the predicate carries
    /// no term in that slot.
    #[must_use]
    pub fn term_members(&self, pred: PredicateId, slot: u16) -> Option<&TermMembers> {
        self.term_members.get(&(pred, slot)).map(|slot| &**slot)
    }
}

impl<I: IdTypes, V: PgVersion + 'static> Default for PredicateStore<I, V> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::clone_on_copy)]
mod tests {
    use super::*;
    use crate::backend::Pg18;
    use crate::compiler::{Instruction, PrefilterPlan};
    use crate::DefaultIds;

    fn make_predicate(id: usize, hash: u128) -> Predicate<Pg18> {
        Predicate {
            id: PredicateId::from_slab_index(id),
            hash,
            normalized_sql: "test".into(),
            bytecode: Arc::new(BytecodeProgram::new(vec![Instruction::Not])),
            dependency_columns: Arc::from([]),
            index_atoms: Arc::from([IndexableAtom::Fallback]),
            prefilter_plan: Arc::new(PrefilterPlan::default()),
            projection: QueryProjection::Rows,
            group_key_encoder: None,
            updated_at_unix_ms: 0,
        }
    }

    /// A binding is the reference, so two of them hold the predicate and the
    /// second removal is what takes it away.
    #[test]
    fn the_last_binding_takes_the_predicate_with_it() {
        let mut store = PredicateStore::<DefaultIds, Pg18>::new();
        let id = store.add_predicate(make_predicate(0, 0x1234));

        for sub_id in [1u64, 2] {
            store.add_binding(SubscriptionBinding {
                subscription_id: sub_id,
                predicate_id: id,
                consumer_id: sub_id,
                consumer_ordinal: ConsumerOrdinal::new(u32::try_from(sub_id).unwrap()),
                scope: SubscriptionScope::Durable,
                updated_at_unix_ms: 0,
            });
        }
        assert_eq!(store.refcount(id), 2);

        let first = store.remove_binding(1).expect("bound above");
        assert!(!first.predicate_removed, "one holder is left");
        assert_eq!(store.refcount(id), 1);
        assert!(store.get_predicate(id).is_some());

        let second = store.remove_binding(2).expect("bound above");
        assert!(second.predicate_removed, "and none after this one");
        assert!(store.get_predicate(id).is_none());
        assert_eq!(store.refcount(id), 0);
    }

    #[test]
    fn test_add_binding_overwrite_cleans_secondary_indexes() {
        let mut store = PredicateStore::<DefaultIds, Pg18>::new();

        let pred1 = make_predicate(0, 0x1111);
        let pred2 = make_predicate(1, 0x2222);
        let pred1_id = store.add_predicate(pred1);
        let pred2_id = store.add_predicate(pred2);

        store.add_binding(SubscriptionBinding {
            subscription_id: 100,
            predicate_id: pred1_id,
            consumer_id: 10,
            consumer_ordinal: ConsumerOrdinal::new(0),
            scope: SubscriptionScope::Session(500),
            updated_at_unix_ms: 1,
        });
        store.add_binding(SubscriptionBinding {
            subscription_id: 100, // overwrite same subscription id
            predicate_id: pred2_id,
            consumer_id: 20,
            consumer_ordinal: ConsumerOrdinal::new(1),
            scope: SubscriptionScope::Session(600),
            updated_at_unix_ms: 2,
        });

        assert!(!store
            .consumers_of(pred1_id)
            .is_some_and(|bitmap| bitmap.contains(0)));
        assert!(store
            .consumers_of(pred2_id)
            .is_some_and(|bitmap| bitmap.contains(1)));
        assert!(store.get_session_subscriptions(500).is_none());
        assert_eq!(
            store
                .get_session_subscriptions(600)
                .map(|held| held.iter().copied().collect::<Vec<_>>()),
            Some(vec![100])
        );
    }

    #[test]
    fn test_hash_collision_lookup_uses_normalized_sql() {
        let mut store = PredicateStore::<DefaultIds, Pg18>::new();

        let mut pred1 = make_predicate(0, 0x00C0_FFEE);
        pred1.normalized_sql = "amount > 100".into();
        let id1 = store.add_predicate(pred1);

        let mut pred2 = make_predicate(1, 0x00C0_FFEE);
        pred2.normalized_sql = "status = 'paid'".into();
        let id2 = store.add_predicate(pred2);

        assert_eq!(
            store.find_by_hash_and_sql(0x00C0_FFEE, "amount > 100"),
            Some(id1)
        );
        assert_eq!(
            store.find_by_hash_and_sql(0x00C0_FFEE, "status = 'paid'"),
            Some(id2)
        );
        assert_eq!(
            store.find_by_hash_and_sql(0x00C0_FFEE, "amount > 0"),
            None,
            "different SQL under same hash must not be treated as equivalent"
        );
    }

    #[cfg(feature = "membership-term")]
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn snapshot_seeds_roundtrips_the_state_a_withdrawal_leaves() {
        use crate::backend::{Postgres, Value};
        use crate::testing::{deployment, TestEvent};
        use crate::{SubscriptionEngine, SubscriptionRequest};

        const DDL: &str = "CREATE TABLE memberships (subject TEXT, project INTEGER);
             CREATE TABLE documents (id INTEGER PRIMARY KEY, project INTEGER);";
        const QUERY: &str = "SELECT * FROM documents WHERE project IN
            (SELECT project FROM memberships WHERE subject = ANY(string_to_array(current_setting('app.subjects', true), ',')))";
        let storage = tempfile::tempdir().expect("the store opens");
        let database = crate::testdb::deployment_database(DDL);
        let documents = crate::catalog_helpers::table_id::<Postgres>(&database, "documents")
            .expect("the document table exists");
        let memberships = crate::catalog_helpers::table_id::<Postgres>(&database, "memberships")
            .expect("the membership table exists");
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::with_storage(database, storage.path().to_path_buf())
                .expect("the engine opens")
                .into_parts()
                .0
                .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
        engine
            .register(
                SubscriptionRequest::new(1, QUERY)
                    .subjects(vec![
                        Value::String("first".into()),
                        Value::String("second".into()),
                    ])
                    .term_values(
                        vec!["project"],
                        [("first", 1), ("second", 1), ("first", 2), ("second", 3)]
                            .into_iter()
                            .map(|(subject, project)| {
                                (
                                    vec![Value::String(subject.into())],
                                    vec![Value::Int(project)],
                                )
                            })
                            .collect(),
                    ),
            )
            .expect("the grants register");
        engine
            .register(
                SubscriptionRequest::new(2, QUERY)
                    .subjects(vec![])
                    .term_values(vec!["project"], vec![]),
            )
            .expect("the empty claim registers");
        engine
            .consumers(&TestEvent::delete(
                memberships,
                vec![Value::String("first".into()), Value::Int(1)],
            ))
            .expect("the first grant is withdrawn");
        engine
            .snapshot_table(documents)
            .expect("the grants persist");
        drop(engine);
        let database = crate::testdb::deployment_database(DDL);
        let mut restored: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::with_storage(database, storage.path().to_path_buf())
                .expect("the engine reopens")
                .into_parts()
                .0
                .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
        for project in [1, 2, 3] {
            assert_eq!(
                restored
                    .consumers(&TestEvent::insert(
                        documents,
                        vec![Value::Int(10), Value::Int(project)]
                    ))
                    .expect("the retained grant dispatches")
                    .inserted(),
                &[1]
            );
        }
        let narrowing = restored
            .consumers(&TestEvent::delete(
                memberships,
                vec![Value::String("second".into()), Value::Int(1)],
            ))
            .expect("the remaining grant is withdrawn");
        assert_eq!(narrowing.narrowings().len(), 1);
        assert!(!narrowing.narrowings()[0].entered);
        assert_eq!(
            restored
                .consumers(&TestEvent::insert(
                    documents,
                    vec![Value::Int(10), Value::Int(1)]
                ))
                .expect("the removed grant dispatches")
                .inserted(),
            [0_u64; 0]
        );
        restored
            .consumers(&TestEvent::insert(
                memberships,
                vec![Value::String("third".into()), Value::Int(4)],
            ))
            .expect("an unclaimed subject dispatches");
        assert_eq!(
            restored
                .consumers(&TestEvent::insert(
                    documents,
                    vec![Value::Int(10), Value::Int(4)]
                ))
                .expect("the empty claim stays empty")
                .inserted(),
            [0_u64; 0]
        );
    }

    #[test]
    fn predicate_ids_for_lists_distinct_predicates_in_order() {
        let mut store = PredicateStore::<DefaultIds, Pg18>::new();
        let pred_a = store.add_predicate(make_predicate(0, 0xA001));
        let pred_b = store.add_predicate(make_predicate(1, 0xA002));
        let ord = ConsumerOrdinal::new(7);

        store.add_binding(SubscriptionBinding {
            subscription_id: 1,
            predicate_id: pred_a,
            consumer_id: 1,
            consumer_ordinal: ord,
            scope: SubscriptionScope::Durable,
            updated_at_unix_ms: 0,
        });
        store.add_binding(SubscriptionBinding {
            subscription_id: 2,
            predicate_id: pred_b,
            consumer_id: 1,
            consumer_ordinal: ord,
            scope: SubscriptionScope::Durable,
            updated_at_unix_ms: 0,
        });
        store.add_binding(SubscriptionBinding {
            subscription_id: 3,
            predicate_id: pred_a,
            consumer_id: 1,
            consumer_ordinal: ord,
            scope: SubscriptionScope::Durable,
            updated_at_unix_ms: 0,
        });

        let ids: Vec<_> = store.predicate_ids_for(ord).collect();
        assert_eq!(
            ids,
            vec![pred_a, pred_b],
            "each distinct predicate once, in id order"
        );
        assert!(
            store
                .predicate_ids_for(ConsumerOrdinal::new(99))
                .next()
                .is_none(),
            "an ordinal with no binding names no predicate"
        );
    }
}
