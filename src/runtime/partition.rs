//! Table partition with lock-free snapshot reads

use super::{
    ids::{ConsumerOrdinal, PredicateId},
    indexes::{HybridIndexes, IndexableCell},
    predicate::{Predicate, PredicateStore, SubscriptionBinding},
};
use crate::backend::PgVersion;
use crate::term::TermKey;
use crate::{ColumnId, EventKind, IdTypes, SubscriptionId, SubscriptionScope, TableId};
use arc_swap::ArcSwap;
use roaring::RoaringBitmap;
use std::sync::Arc;

pub use crate::backend::CellPresence;

/// Column probe result yielded by
/// [`TablePartition::select_candidates`]'s caller-supplied closure.
///
/// Combines a presence flag with an optional indexable payload. Only
/// cells whose scalar payload downcasts to one of the four indexable
/// primitives (`bool` / `i64` / `f64` / `String`) carry a `value`.
#[derive(Clone, Debug)]
pub struct ColumnProbe {
    /// Whether the cell was `Missing`, `Null`, or `Present`.
    pub presence: CellPresence,
    /// The indexable payload if the cell is present and downcasts to a
    /// primitive supported by the equality / range indexes.
    pub value: Option<IndexableCell>,
}

impl ColumnProbe {
    /// Convenience: a `Missing` cell with no value.
    #[must_use]
    pub const fn missing() -> Self {
        Self {
            presence: CellPresence::Missing,
            value: None,
        }
    }

    /// Convenience: a `Null` cell with no value.
    #[must_use]
    pub const fn null() -> Self {
        Self {
            presence: CellPresence::Null,
            value: None,
        }
    }

    /// Convenience: a `Present` cell. `value` may still be `None` when
    /// the scalar payload does not downcast to an indexable primitive
    /// (e.g. a UUID or JSONB cell on Postgres).
    #[must_use]
    pub const fn present(value: Option<IndexableCell>) -> Self {
        Self {
            presence: CellPresence::Present,
            value,
        }
    }

    /// Convenience: an `Undecodable` cell. The prefilter selects every
    /// predicate depending on this column so the VM re-reads and errors.
    #[must_use]
    pub const fn undecodable() -> Self {
        Self {
            presence: CellPresence::Undecodable,
            value: None,
        }
    }
}

/// Immutable snapshot of table partition
///
/// Used for lock-free reads during dispatch.
#[derive(Clone)]
pub struct TablePartitionSnapshot<I: IdTypes, V: PgVersion + 'static> {
    pub table_id: TableId,
    pub indexes: HybridIndexes,
    pub predicates: Arc<PredicateStore<I, V>>,
}

impl<I: IdTypes, V: PgVersion + 'static> TablePartitionSnapshot<I, V> {
    /// Candidate predicates for one row image, with no false negatives.
    ///
    /// An UPDATE has two images, so it selects through
    /// [`HybridIndexes::select_update_candidates`] instead.
    #[must_use]
    pub fn select_candidates(
        &self,
        arity: usize,
        mut read_col: impl FnMut(ColumnId) -> ColumnProbe,
    ) -> RoaringBitmap {
        let mut candidates = self.indexes.fallback.clone();
        for col_id in (0..=ColumnId::MAX).take(arity) {
            let probe = read_col(col_id);
            if let Some(indexable) = probe.value.as_ref() {
                if let Some(bitmap) = self.indexes.query_equality(col_id, indexable) {
                    candidates |= bitmap;
                }
                self.indexes
                    .query_range_into(col_id, indexable, &mut candidates);
            }
            let null_kind = match probe.presence {
                CellPresence::Null => super::indexes::NullKind::IsNull,
                CellPresence::Present => super::indexes::NullKind::IsNotNull,
                // An absent cell cannot prune, so every predicate reading it stays a candidate.
                CellPresence::Missing | CellPresence::Undecodable => {
                    if let Some(deps) = self.indexes.dependency.get(&col_id) {
                        candidates |= deps;
                    }
                    continue;
                }
            };
            if let Some(bitmap) = self.indexes.null_checks.get(&(col_id, null_kind)) {
                candidates |= bitmap;
            }
        }
        candidates
    }
}

/// What removing a binding removed: the consumer it belonged to, its scope,
/// the hash of its predicate, and whether that predicate went with it.
pub struct BindingRemoval<I: IdTypes> {
    pub predicate_removed: bool,
    pub consumer_id: I::ConsumerId,
    pub scope: SubscriptionScope<I>,
    /// `None` when the store held no predicate under the binding's id.
    pub predicate_hash: Option<u128>,
}

/// Table partition with atomic swap
///
/// Partitions predicates by table for efficient dispatch.
/// Uses ArcSwap for lock-free snapshot reads during event dispatch.
/// The `mutable_predicates` field uses copy-on-write via `Arc::make_mut`,
/// so snapshots share the store until a mutation occurs.
pub struct TablePartition<I: IdTypes, V: PgVersion + 'static> {
    table_id: TableId,
    snapshot: ArcSwap<TablePartitionSnapshot<I, V>>,
    /// COW predicate store: `Arc::clone` for cheap snapshots, `Arc::make_mut` for mutations.
    mutable_predicates: Arc<PredicateStore<I, V>>,
}

impl<I: IdTypes, V: PgVersion + 'static> TablePartition<I, V> {
    /// Create new table partition
    #[must_use]
    pub fn new(table_id: TableId) -> Self {
        let predicates = Arc::new(PredicateStore::<I, V>::new());
        let snapshot = TablePartitionSnapshot::<I, V> {
            table_id,
            indexes: HybridIndexes::new(),
            predicates: Arc::clone(&predicates),
        };

        Self {
            table_id,
            snapshot: ArcSwap::new(Arc::new(snapshot)),
            mutable_predicates: predicates,
        }
    }

    /// Load current snapshot (lock-free)
    #[must_use]
    pub fn load_snapshot(&self) -> Arc<TablePartitionSnapshot<I, V>> {
        self.snapshot.load_full()
    }

    /// Apply one logical mutation and publish at most one new snapshot.
    ///
    /// Every change lands through the transaction handed to `f`: the store is
    /// cloned at most once however many operations run, the indexes are
    /// settled once, and the snapshot is published once at the end, or not at
    /// all when nothing changed.
    pub fn mutate<R>(&mut self, f: impl FnOnce(&mut PartitionTxn<'_, I, V>) -> R) -> R {
        let mut txn = PartitionTxn {
            partition: self,
            indexes: None,
            rebuild_all: false,
            dirty: false,
        };
        let result = f(&mut txn);
        txn.commit();
        result
    }

    /// Update snapshot with current mutable predicates (no index rebuild)
    fn store_snapshot_with_indexes(&self, indexes: HybridIndexes) {
        let new_snapshot = TablePartitionSnapshot {
            table_id: self.table_id,
            indexes,
            predicates: Arc::clone(&self.mutable_predicates),
        };

        self.snapshot.store(Arc::new(new_snapshot));
    }

    /// Candidate predicates for one row image, as
    /// [`TablePartitionSnapshot::select_candidates`] selects them.
    #[must_use]
    pub fn select_candidates(
        &self,
        arity: usize,
        read_col: impl FnMut(ColumnId) -> ColumnProbe,
    ) -> RoaringBitmap {
        self.load_snapshot().select_candidates(arity, read_col)
    }

    /// Select candidate row predicates for an UPDATE.
    ///
    /// Delegates to [`HybridIndexes::select_update_candidates`], which explains
    /// why no row image and no changed-column list enter into it.
    #[must_use]
    pub fn select_update_candidates(&self) -> RoaringBitmap {
        self.load_snapshot().indexes.select_update_candidates()
    }

    /// Select candidate agg predicates for an event.
    ///
    /// Delegates to `HybridIndexes::select_agg_candidates`.
    #[must_use]
    pub fn select_agg_candidates(
        &self,
        kind: EventKind,
        changed_cols: &[ColumnId],
    ) -> roaring::RoaringBitmap {
        let snapshot = self.load_snapshot();
        snapshot.indexes.select_agg_candidates(kind, changed_cols)
    }

    /// Get table ID
    #[must_use]
    pub const fn table_id(&self) -> TableId {
        self.table_id
    }
}

/// One partition mutation in flight: operations accumulate against the
/// mutable store, and the snapshot is published once on commit.
///
/// Reads through [`Self::store`] observe the operations already applied in
/// this transaction, exactly as they observed the intermediate snapshots when
/// each operation published its own.
pub struct PartitionTxn<'a, I: IdTypes, V: PgVersion + 'static> {
    partition: &'a mut TablePartition<I, V>,
    /// Indexes patched incrementally, cloned from the current snapshot at the
    /// first predicate add. `None` until then, and discarded when a removal
    /// forces a full rebuild.
    indexes: Option<HybridIndexes>,
    /// A predicate was removed, so commit rebuilds the indexes from the final
    /// store rather than patching incrementally.
    rebuild_all: bool,
    dirty: bool,
}

impl<I: IdTypes, V: PgVersion + 'static> PartitionTxn<'_, I, V> {
    /// The store as this transaction has left it so far.
    #[must_use]
    pub fn store(&self) -> &PredicateStore<I, V> {
        &self.partition.mutable_predicates
    }

    /// Clone-on-write handle. The deep clone happens on the first call only:
    /// after it, the published snapshot no longer shares the `Arc`.
    fn store_mut(&mut self) -> &mut PredicateStore<I, V> {
        Arc::make_mut(&mut self.partition.mutable_predicates)
    }

    /// Add a predicate, patching its own
    /// [`index_atoms`](Predicate::index_atoms) into the indexes.
    ///
    /// The stored atoms are the only index source, so the incremental patch
    /// here and the full rebuild after a removal can never diverge.
    pub fn add_predicate(&mut self, predicate: Predicate<V>) -> PredicateId {
        let atoms = Arc::clone(&predicate.index_atoms);
        let deps = Arc::clone(&predicate.dependency_columns);
        let projection = predicate.projection.clone();
        let pred_id = self.store_mut().add_predicate(predicate);
        self.dirty = true;
        if !self.rebuild_all {
            let indexes = self
                .indexes
                .get_or_insert_with(|| self.partition.load_snapshot().indexes.clone());
            indexes.add_predicate(pred_id, &atoms, &deps, &projection);
        }
        pred_id
    }

    /// Bind a subscription to an existing predicate, taking a refcount.
    pub fn add_binding(&mut self, binding: SubscriptionBinding<I>, pred_id: PredicateId) {
        debug_assert!(
            self.store().get_predicate(pred_id).is_some(),
            "a binding names a predicate the store holds"
        );
        self.store_mut().add_binding(binding);
        self.dirty = true;
    }

    /// Record which subscribers each of a predicate's terms admits, for one
    /// newly bound subscription.
    ///
    /// `seeds` is indexed by term slot: `seeds[i]` is what this subscription
    /// states it matches through slot `i` today, each row paired with the
    /// subject granting it, and the caller's values that slot matches against.
    pub fn seed_terms(
        &mut self,
        pred_id: PredicateId,
        ordinal: ConsumerOrdinal,
        seeds: &[crate::term::TermSeed],
    ) {
        if seeds.is_empty() {
            return;
        }
        let store = self.store_mut();
        for (slot, seed) in seeds.iter().enumerate() {
            let Ok(slot) = u16::try_from(slot) else {
                continue;
            };
            store.seed_term(pred_id, slot, ordinal, &seed.subjects, seed.rows.clone());
        }
        self.dirty = true;
    }

    /// Move who one term admits, as a changed membership row naming `subject`
    /// does, and report the ordinals whose admission actually changed.
    ///
    /// `values` is what the row keys, and `ordinals` are the subscribers it
    /// names. Nothing moves when the term is not tracked here, which is
    /// checked on the shared view first so that case pays no store clone.
    pub fn move_term_members(
        &mut self,
        pred_id: PredicateId,
        slot: u16,
        values: crate::term::TermRow,
        subject: &TermKey,
        ordinals: &RoaringBitmap,
        widen: bool,
    ) -> RoaringBitmap {
        if !self.store().term_members.contains_key(&(pred_id, slot)) {
            return RoaringBitmap::new();
        }
        let Some(members) = self.store_mut().term_members_mut(pred_id, slot) else {
            return RoaringBitmap::new();
        };
        let changed = if widen {
            members.widen(values, subject, ordinals)
        } else {
            members.narrow(&values, subject, ordinals)
        };
        self.dirty = true;
        changed
    }

    /// Mark `ordinals` as awaiting a reread of one term's seed.
    pub fn await_term_restatement(
        &mut self,
        pred_id: PredicateId,
        slot: u16,
        ordinals: &RoaringBitmap,
    ) {
        if !self.store().term_members.contains_key(&(pred_id, slot)) {
            return;
        }
        if let Some(members) = self.store_mut().term_members_mut(pred_id, slot) {
            members.await_restatement(ordinals);
            self.dirty = true;
        }
    }

    /// Replace what `ordinal` holds through one term with `rows`, per
    /// [`TermMembers::restate`](crate::runtime::predicate::TermMembers::restate).
    ///
    /// # Errors
    ///
    /// The first subject of `rows` that `ordinal` does not claim.
    pub fn restate_term_members(
        &mut self,
        pred_id: PredicateId,
        slot: u16,
        ordinal: ConsumerOrdinal,
        rows: &[(TermKey, crate::term::TermRow)],
        settled: bool,
    ) -> Result<crate::term::TermRestated, TermKey> {
        let Some(members) = self.store_mut().term_members_mut(pred_id, slot) else {
            return Ok((Vec::new(), Vec::new()));
        };
        let restated = members.restate(ordinal, rows, settled)?;
        self.dirty = true;
        Ok(restated)
    }

    /// Withdraw every value one term admits, and report what was withdrawn.
    ///
    /// Used when the table carrying the memberships is truncated: the values
    /// are only knowable from the sets themselves, and the caller reports
    /// them.
    pub fn clear_term_admissions(
        &mut self,
        pred_id: PredicateId,
        slot: u16,
    ) -> Vec<(crate::term::TermRow, RoaringBitmap)> {
        if !self.store().term_members.contains_key(&(pred_id, slot)) {
            return Vec::new();
        }
        let Some(members) = self.store_mut().term_members_mut(pred_id, slot) else {
            return Vec::new();
        };
        let withdrawn = members.clear_admissions();
        if !withdrawn.is_empty() {
            self.dirty = true;
        }
        withdrawn
    }

    /// Remove a binding and drop its refcount, removing the predicate when the
    /// count reaches zero.
    ///
    /// Returns what was removed, or `None` when no binding existed, which is
    /// checked on the shared view first so that case pays no store clone.
    pub fn remove_binding(&mut self, sub_id: SubscriptionId) -> Option<BindingRemoval<I>> {
        if !self.store().bindings.contains_key(&sub_id) {
            return None;
        }
        let store = self.store_mut();
        // Read before the binding goes, since what decided where the
        // predicate's bits went is gone with the predicate.
        let predicate_id = store.bindings.get(&sub_id)?.predicate_id;
        let bits = store.get_predicate(predicate_id).map(|pred| {
            (
                pred.hash,
                Arc::clone(&pred.index_atoms),
                Arc::clone(&pred.dependency_columns),
                pred.projection.clone(),
            )
        });
        let predicate_hash = bits.as_ref().map(|(hash, ..)| *hash);
        let removal = store.remove_binding(sub_id)?;
        let binding = removal.binding;
        let removed = removal.predicate_removed;
        self.dirty = true;
        if removed && !self.rebuild_all {
            if let Some((_, atoms, deps, projection)) = bits {
                let patched = self
                    .indexes
                    .get_or_insert_with(|| self.partition.load_snapshot().indexes.clone());
                patched.remove_predicate(binding.predicate_id, &atoms, &deps, &projection);
            } else {
                // Nothing to patch from, so the indexes come back from the
                // final store instead.
                self.rebuild_all = true;
                self.indexes = None;
            }
        }
        Some(BindingRemoval {
            predicate_removed: removed,
            consumer_id: binding.consumer_id,
            scope: binding.scope,
            predicate_hash,
        })
    }

    /// Publish the accumulated changes as one snapshot, or none at all when no
    /// operation changed anything.
    fn commit(self) {
        if !self.dirty {
            return;
        }
        let indexes = if self.rebuild_all {
            let mut rebuilt = HybridIndexes::new();
            for (id, pred) in self.partition.mutable_predicates.predicates.iter() {
                rebuilt.add_predicate(
                    *id,
                    &pred.index_atoms,
                    &pred.dependency_columns,
                    &pred.projection,
                );
            }
            rebuilt
        } else if let Some(indexes) = self.indexes {
            indexes
        } else {
            self.partition.load_snapshot().indexes.clone()
        };
        self.partition.store_snapshot_with_indexes(indexes);
    }
}

#[cfg(test)]
mod tests {
    use super::super::ids::ConsumerOrdinal;
    use super::super::indexes::{IndexableAtom, NullKind};
    use super::*;
    use crate::backend::{Pg18, Postgres, Value};
    use crate::{
        compiler::{BytecodeProgram, Instruction, PrefilterPlan},
        DefaultIds, SubscriptionScope,
    };

    /// Test spelling that states the atoms in one place: they are written
    /// into the predicate, which is the index's single source.
    fn add_predicate(
        partition: &mut TablePartition<DefaultIds, Pg18>,
        mut pred: Predicate<Pg18>,
        atoms: &[IndexableAtom],
    ) -> PredicateId {
        pred.index_atoms = Arc::from(atoms);
        partition.mutate(|txn| txn.add_predicate(pred))
    }

    fn add_binding(
        partition: &mut TablePartition<DefaultIds, Pg18>,
        binding: SubscriptionBinding<DefaultIds>,
        pred_id: PredicateId,
    ) {
        partition.mutate(|txn| txn.add_binding(binding, pred_id));
    }

    /// Whether removing the binding removed its predicate too.
    fn remove_binding(
        partition: &mut TablePartition<DefaultIds, Pg18>,
        sub_id: SubscriptionId,
    ) -> bool {
        partition
            .mutate(|txn| txn.remove_binding(sub_id))
            .is_some_and(|removal| removal.predicate_removed)
    }

    fn make_predicate(id: usize, hash: u128) -> Predicate<Pg18> {
        make_predicate_on_col(id, hash, 1)
    }

    fn make_predicate_on_col(id: usize, hash: u128, col: ColumnId) -> Predicate<Pg18> {
        use crate::compiler::sql_shape::QueryProjection;
        Predicate {
            id: PredicateId::from_slab_index(id),
            hash,
            normalized_sql: "test".into(),
            bytecode: Arc::new(BytecodeProgram::new(vec![Instruction::Not])),
            dependency_columns: Arc::from([col]),
            index_atoms: Arc::from([IndexableAtom::Fallback]),
            prefilter_plan: Arc::new(PrefilterPlan::default()),
            projection: QueryProjection::Rows,
            group_key_encoder: None,
            updated_at_unix_ms: 0,
        }
    }

    /// `SUM(col)` over a WHERE clause reading `col`. Aggregates are the
    /// projection whose candidate set the changed-column prune narrows: their
    /// value moves only when a column they read moves.
    fn make_agg_predicate_on_col(id: usize, hash: u128, col: ColumnId) -> Predicate<Pg18> {
        use crate::compiler::sql_shape::{AggSpec, QueryProjection};
        Predicate {
            projection: QueryProjection::Aggregate(AggSpec::Sum { column: col }),
            ..make_predicate_on_col(id, hash, col)
        }
    }

    fn make_row(cells: Vec<Value<Postgres>>) -> Vec<Value<Postgres>> {
        cells
    }

    fn probe_from_row(row: &[Value<Postgres>]) -> impl FnMut(ColumnId) -> ColumnProbe + '_ {
        move |col: ColumnId| match row.get(col as usize) {
            None | Some(Value::Missing) => ColumnProbe::missing(),
            Some(Value::Null) => ColumnProbe::null(),
            Some(v) => ColumnProbe::present(super::super::indexes::IndexableCell::from_value(v)),
        }
    }

    /// A partition whose live predicate holds the id a removed one freed.
    ///
    /// The dead predicate filtered column 0 for a consumer on a session, the
    /// live one filters column 1 for another consumer, so every index keyed by
    /// id would answer differently if anything survived the removal.
    fn partition_with_a_recycled_id() -> (TablePartition<DefaultIds, Pg18>, PredicateId) {
        let mut partition = TablePartition::<DefaultIds, Pg18>::new(1);
        let dead = add_predicate(
            &mut partition,
            make_predicate_on_col(0, 0xDEAD, 0),
            &[IndexableAtom::Equality {
                column_id: 0,
                value: IndexableCell::Int(42),
            }],
        );
        add_binding(
            &mut partition,
            SubscriptionBinding {
                subscription_id: 100,
                predicate_id: dead,
                consumer_id: 7,
                consumer_ordinal: ConsumerOrdinal::new(0),
                scope: SubscriptionScope::Session(9),
                updated_at_unix_ms: 0,
            },
            dead,
        );
        assert!(
            remove_binding(&mut partition, 100),
            "the only binding takes its predicate with it"
        );

        let live = add_predicate(
            &mut partition,
            make_predicate_on_col(1, 0xBEEF, 1),
            &[IndexableAtom::Equality {
                column_id: 1,
                value: IndexableCell::Int(7),
            }],
        );
        assert_eq!(live, dead, "the freed id is the one handed out next");
        add_binding(
            &mut partition,
            SubscriptionBinding {
                subscription_id: 200,
                predicate_id: live,
                consumer_id: 8,
                consumer_ordinal: ConsumerOrdinal::new(1),
                scope: SubscriptionScope::Durable,
                updated_at_unix_ms: 0,
            },
            live,
        );
        (partition, live)
    }

    /// And no row the dead predicate matched reaches the id it freed.
    #[test]
    fn a_recycled_id_is_not_a_candidate_for_the_dead_predicate_s_rows() {
        let (partition, live) = partition_with_a_recycled_id();
        let stale = make_row(vec![Value::<Postgres>::Int(42), Value::<Postgres>::Int(0)]);
        assert!(
            !partition
                .select_candidates(stale.len(), probe_from_row(&stale))
                .contains(live.as_u32()),
            "a row the dead predicate matched must not reach the id it left"
        );
        let matching = make_row(vec![Value::<Postgres>::Int(0), Value::<Postgres>::Int(7)]);
        assert!(
            partition
                .select_candidates(matching.len(), probe_from_row(&matching))
                .contains(live.as_u32()),
            "and a row the live predicate matches still does"
        );
    }

    #[test]
    fn test_update_dependency_overlap_keeps_aggregate_candidates() {
        let mut partition = TablePartition::<DefaultIds, Pg18>::new(1);

        let changed = make_agg_predicate_on_col(0, 0xBBBB, 0);
        let changed_id = add_predicate(
            &mut partition,
            changed,
            &[IndexableAtom::Equality {
                column_id: 0,
                value: IndexableCell::Int(1),
            }],
        );

        let unchanged = make_agg_predicate_on_col(1, 0xCCCC, 1);
        let unchanged_id = add_predicate(
            &mut partition,
            unchanged,
            &[IndexableAtom::Equality {
                column_id: 1,
                value: IndexableCell::Int(100),
            }],
        );

        // UPDATE changed column 0 only.
        let candidates = partition.select_agg_candidates(EventKind::Update, &[0]);
        assert!(candidates.contains(changed_id.as_u32()));
        assert!(
            !candidates.contains(unchanged_id.as_u32()),
            "aggregates with no changed-column overlap must be excluded on UPDATE"
        );
    }

    #[test]
    fn test_null_index_on_insert_and_delete() {
        let mut partition = TablePartition::<DefaultIds, Pg18>::new(1);

        // IS NULL predicate on col 0
        let pred = make_predicate_on_col(0, 0xCCCC, 0);
        let pred_id = add_predicate(
            &mut partition,
            pred,
            &[IndexableAtom::Null {
                column_id: 0,
                kind: NullKind::IsNull,
            }],
        );

        // INSERT with NULL value: should be candidate
        let row_null = make_row(vec![Value::<Postgres>::Null]);
        let candidates = partition.select_candidates(row_null.len(), probe_from_row(&row_null));
        assert!(
            candidates.contains(pred_id.as_u32()),
            "null index must include predicate on INSERT with NULL value"
        );

        // INSERT with non-NULL value: should not be candidate
        let row_non_null = make_row(vec![Value::<Postgres>::Int(5)]);
        let candidates =
            partition.select_candidates(row_non_null.len(), probe_from_row(&row_non_null));
        assert!(
            !candidates.contains(pred_id.as_u32()),
            "null index must exclude IS NULL predicate on INSERT with non-NULL value"
        );

        // DELETE with NULL value
        let candidates = partition.select_candidates(row_null.len(), probe_from_row(&row_null));
        assert!(
            candidates.contains(pred_id.as_u32()),
            "null index must include predicate on DELETE with NULL value"
        );
    }

    // C3: UPDATE candidate set

    /// An UPDATE selects every row predicate, whatever its index atom. No row
    /// image enters the selection: dispatch evaluates both of them, so a
    /// predicate the new image fails may be the one the row left the view with,
    /// and a full-row subscription observes every column anyway.
    #[test]
    fn test_update_selects_every_row_predicate() {
        let atoms = [
            ("unindexable", IndexableAtom::Fallback),
            (
                "equality",
                IndexableAtom::Equality {
                    column_id: 1,
                    value: IndexableCell::Int(100),
                },
            ),
            (
                "IS NULL",
                IndexableAtom::Null {
                    column_id: 1,
                    kind: NullKind::IsNull,
                },
            ),
        ];

        for (label, atom) in atoms {
            let mut partition = TablePartition::<DefaultIds, Pg18>::new(1);
            let pred_id = add_predicate(&mut partition, make_predicate(0, 0x0A11), &[atom]);

            assert!(
                partition
                    .select_update_candidates()
                    .contains(pred_id.as_u32()),
                "row predicate must be an UPDATE candidate ({label})"
            );
        }
    }
}
