#![doc = include_str!("../../../REPLAY_STATE.md")]

use std::{
    borrow::Cow,
    collections::{btree_map::Entry, BTreeMap},
    sync::Arc,
};

use core::{
    any::Any,
    hash::{Hash, Hasher},
};
use hashbrown::{HashMap, HashSet};
use rpds::{RedBlackTreeMapSync as RedBlackTreeMap, VectorSync};
use serde::{Deserialize, Serialize};

use super::SubscriptionEngine;
use crate::backend::{
    Backend, CdcEvent, ColumnComparisonOf, ComparisonContext, GroupKeyEncoder, PgVersion, Postgres,
    RowKind, ScalarFamily, TextOperation, TextRule, Value,
};
use crate::compiler::{
    sql_shape::{AggSpec, QueryProjection, ScalarAggKind},
    value_cmp::{compare_ordered_values, values_equal},
    BytecodeProgram, Possible, Tri, Vm,
};
use crate::reexec::{
    plan::{build_plan, GroupedHavingCheck, QueryPlan},
    BoundQuery,
};
use crate::runtime::agg::{agg_delta_for_row, AggCellRead, DeltaSpec};
use crate::runtime::aggregate::{AggAccumulator, AggDelta, FoldRule, FoldSnapshot, GroupHaving};
use crate::term::{TermCaller, TermKey, TermLookup, TermPlan, TermSubject};
use crate::types::{AggValue, EventKind, GroupIdentity};
use crate::{catalog_helpers, ColumnId, IdTypes, RegisterError, SubscriptionRequest, TableId};

/// The checkpoint format this module writes and verifies.
const WIRE_FORMAT: u32 = 2;

/// One complete captured dependency input at the bootstrap boundary.
pub struct ReplayTable<V: PgVersion + 'static> {
    pub table_id: TableId,
    pub rows: Vec<Vec<Value<Postgres<V>>>>,
}

impl<V: PgVersion + 'static> core::fmt::Debug for ReplayTable<V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ReplayTable")
            .field("table_id", &self.table_id)
            .field("rows", &self.rows)
            .finish()
    }
}

/// A rejected durable replay state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ReplayError {
    /// The statement is outside the shapes this crate replays in process.
    #[error("replay refuses the statement: {0}")]
    Unsupported(String),
    /// The retained inputs cannot answer the statement exactly.
    #[error("replay cannot answer exactly: {0}")]
    InvalidState(String),
    /// A bootstrap input or source event omits state the detector requires.
    #[error("replay input is incomplete: {0}")]
    IncompleteInput(String),
    /// A source event contradicts the retained rows.
    #[error("replay input conflicts with the retained rows: {0}")]
    InputConflict(String),
    /// A retained cell cannot be evaluated.
    #[error("replay evaluation failed: {0}")]
    Evaluation(String),
    /// The checkpoint encoding exceeds the byte budget.
    #[error("checkpoint exceeds the byte budget of {0}")]
    Capacity(usize),
    /// A checkpointed operator state fails verification on restore.
    #[error("checkpointed replay state fails verification: {0}")]
    Restore(String),
}

/// One value of a scalar replay answer.
pub enum ReplayValue<V: PgVersion + 'static> {
    /// A folded aggregate value.
    Folded(AggValue),
    /// A plain scalar cell, `NULL` for an empty extreme.
    Scalar(Value<Postgres<V>>),
}

/// The selected result a detector maintains exactly.
pub enum ReplayAnswer<V: PgVersion + 'static> {
    /// Distinct projected rows with their multiplicities, unordered.
    Rows(Vec<(Vec<Value<Postgres<V>>>, u64)>),
    /// One scalar value.
    Scalar(ReplayValue<V>),
    /// One value per surviving group, in group-key order.
    Grouped(Vec<(GroupIdentity<V>, ReplayValue<V>)>),
}

impl<V: PgVersion + 'static> Clone for ReplayTable<V> {
    fn clone(&self) -> Self {
        Self {
            table_id: self.table_id,
            rows: self.rows.clone(),
        }
    }
}

impl<V: PgVersion + 'static> Clone for ReplayValue<V> {
    fn clone(&self) -> Self {
        match self {
            Self::Folded(value) => Self::Folded(value.clone()),
            Self::Scalar(value) => Self::Scalar(value.clone()),
        }
    }
}

impl<V: PgVersion + 'static> Clone for ReplayAnswer<V> {
    fn clone(&self) -> Self {
        match self {
            Self::Rows(rows) => Self::Rows(rows.clone()),
            Self::Scalar(value) => Self::Scalar(value.clone()),
            Self::Grouped(groups) => Self::Grouped(
                groups
                    .iter()
                    .map(|(group, value)| {
                        (
                            GroupIdentity {
                                key: group.key.clone(),
                                values: group.values.clone(),
                            },
                            value.clone(),
                        )
                    })
                    .collect(),
            ),
        }
    }
}

impl<V: PgVersion + 'static> core::fmt::Debug for ReplayValue<V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Folded(value) => f.debug_tuple("Folded").field(value).finish(),
            Self::Scalar(value) => f.debug_tuple("Scalar").field(value).finish(),
        }
    }
}

impl<V: PgVersion + 'static> core::fmt::Debug for ReplayAnswer<V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Rows(rows) => f.debug_tuple("Rows").field(rows).finish(),
            Self::Scalar(value) => f.debug_tuple("Scalar").field(value).finish(),
            Self::Grouped(groups) => f.debug_tuple("Grouped").field(groups).finish(),
        }
    }
}

impl<V: PgVersion + 'static> PartialEq for ReplayValue<V> {
    fn eq(&self, other: &Self) -> bool {
        replay_values_match(self, other)
    }
}

impl<V: PgVersion + 'static> PartialEq for ReplayAnswer<V> {
    fn eq(&self, other: &Self) -> bool {
        answers_match(self, other)
    }
}

struct OwnedRow<V: PgVersion + 'static>(Vec<Value<Postgres<V>>>);

struct RowView<'a, V: PgVersion + 'static> {
    row: &'a [Value<Postgres<V>>],
    columns: Option<&'a [ColumnId]>,
}

impl<V: PgVersion + 'static> RowView<'_, V> {
    fn len(&self) -> usize {
        self.columns.map_or(self.row.len(), <[ColumnId]>::len)
    }

    fn cells(&self) -> impl Iterator<Item = &Value<Postgres<V>>> {
        self.row
            .iter()
            .take(self.columns.map_or(self.row.len(), |_| 0))
            .chain(
                self.columns
                    .into_iter()
                    .flatten()
                    .map(|column| &self.row[usize::from(*column)]),
            )
    }
}

impl<V: PgVersion + 'static> From<&RowView<'_, V>> for OwnedRow<V> {
    fn from(view: &RowView<'_, V>) -> Self {
        Self(view.cells().cloned().collect())
    }
}

impl<V: PgVersion + 'static> PartialEq for RowView<'_, V> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .cells()
                .zip(other.cells())
                .all(|(left, right)| cells_match(left, right))
    }
}

impl<V: PgVersion + 'static> Eq for RowView<'_, V> {}

impl<V: PgVersion + 'static> Hash for RowView<'_, V> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.len().hash(state);
        for value in self.cells() {
            core::mem::discriminant(value).hash(state);
            match value {
                Value::Missing | Value::Null => {}
                Value::Bool(value) => value.hash(state),
                Value::Int(value) => value.hash(state),
                Value::String(value) => value.hash(state),
                Value::Bytes(value) => value.hash(state),
                Value::Uuid(value) => value.hash(state),
                Value::Timestamp(value) => value.hash(state),
                Value::TimestampTz(value) => value.hash(state),
                Value::Date(value) => value.hash(state),
                Value::Time(value) => value.hash(state),
                Value::Decimal(value) => value.hash(state),
                Value::Custom(value) => value.hash(state),
                Value::Interval(value) => value.hash(state),
                Value::Float(value) => {
                    if let Some(value) = (value as &dyn Any).downcast_ref::<f64>() {
                        canonical_float_bits(*value).hash(state);
                    }
                }
                Value::Json(value) => {
                    if let Some(value) = (value as &dyn Any).downcast_ref::<serde_json::Value>() {
                        value.hash(state);
                    }
                }
                Value::Jsonb(value) => {
                    if let Some(value) = (value as &dyn Any).downcast_ref::<serde_json::Value>() {
                        match postgres_jsonb_canonical::encode::<V>(value) {
                            Ok(bytes) => bytes.hash(state),
                            Err(_) => value.hash(state),
                        }
                    }
                }
            }
        }
    }
}

impl<V: PgVersion + 'static> PartialEq for OwnedRow<V> {
    fn eq(&self, other: &Self) -> bool {
        RowView {
            row: &self.0,
            columns: None,
        } == RowView {
            row: &other.0,
            columns: None,
        }
    }
}

impl<V: PgVersion + 'static> Eq for OwnedRow<V> {}

impl<V: PgVersion + 'static> Hash for OwnedRow<V> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        RowView {
            row: &self.0,
            columns: None,
        }
        .hash(state);
    }
}

impl<V: PgVersion + 'static> hashbrown::Equivalent<OwnedRow<V>> for RowView<'_, V> {
    fn equivalent(&self, key: &OwnedRow<V>) -> bool {
        *self
            == RowView {
                row: &key.0,
                columns: None,
            }
    }
}

fn cells_match<V: PgVersion + 'static>(
    left: &Value<Postgres<V>>,
    right: &Value<Postgres<V>>,
) -> bool {
    left == right
        || matches!((left, right), (Value::Float(left), Value::Float(right))
        if left.partial_cmp(left).is_none() && right.partial_cmp(right).is_none())
}

fn canonical_float_bits(value: f64) -> u64 {
    if value == 0.0 {
        0
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

type CkRow<V> = Arc<Vec<Value<Postgres<V>>>>;

struct InputBag<V: PgVersion + 'static> {
    rows: VectorSync<CkRow<V>>,
    sizes: VectorSync<usize>,
    bytes: usize,
    keys: RedBlackTreeMap<Vec<u8>, usize>,
    encoder: Option<GroupKeyEncoder<Postgres<V>>>,
}

impl<V: PgVersion + 'static> Clone for InputBag<V> {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            sizes: self.sizes.clone(),
            bytes: self.bytes,
            keys: self.keys.clone(),
            encoder: self.encoder.clone(),
        }
    }
}

impl<V: PgVersion + 'static> InputBag<V> {
    fn new(
        rows: VectorSync<CkRow<V>>,
        pk: &[ColumnId],
        table: TableId,
        db: &crate::PgDieselDatabase,
        budget: usize,
    ) -> Result<Self, ReplayError> {
        let encoder = if pk.is_empty() {
            None
        } else {
            let columns = pk
                .iter()
                .map(|column| catalog_helpers::column_comparison::<Postgres<V>>(db, table, *column))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| {
                    ReplayError::Unsupported("the primary key has no comparison contract".into())
                })?;
            Some(Postgres::<V>::group_key_encoder(columns).ok_or_else(|| {
                ReplayError::Unsupported("the primary key has no canonical encoder".into())
            })?)
        };
        let mut bag = Self {
            rows,
            sizes: VectorSync::new_sync(),
            bytes: 0,
            keys: RedBlackTreeMap::new_sync(),
            encoder,
        };
        for (position, row) in bag.rows.iter().enumerate() {
            let size = encoded_row_size(row, budget)?;
            bag.bytes = bag.bytes.saturating_add(size);
            if bag.bytes > budget {
                return Err(ReplayError::Capacity(budget));
            }
            bag.sizes.push_back_mut(size);
            if let Some(key) = bag.row_key(pk, row)? {
                if bag.keys.contains_key(&key) {
                    return Err(ReplayError::InputConflict(
                        "duplicate captured primary key".into(),
                    ));
                }
                bag.keys.insert_mut(key, position);
            }
        }
        Ok(bag)
    }

    fn row_key(
        &self,
        pk: &[ColumnId],
        row: &[Value<Postgres<V>>],
    ) -> Result<Option<Vec<u8>>, ReplayError> {
        self.encoder
            .as_ref()
            .map(|encoder| {
                let values: Vec<_> = pk
                    .iter()
                    .map(|column| row[usize::from(*column)].clone())
                    .collect();
                encoder.encode(&values).ok_or_else(|| {
                    ReplayError::IncompleteInput("the primary key cannot be encoded".into())
                })
            })
            .transpose()
    }

    fn insert(&mut self, row: CkRow<V>, pk: &[ColumnId], budget: usize) -> Result<(), ReplayError> {
        let size = encoded_row_size(&row, budget)?;
        let bytes = self.bytes.saturating_add(size);
        if bytes > budget {
            return Err(ReplayError::Capacity(budget));
        }
        if let Some(key) = self.row_key(pk, &row)? {
            if self.keys.contains_key(&key) {
                return Err(ReplayError::InputConflict(
                    "the inserted primary key is retained".into(),
                ));
            }
            self.keys.insert_mut(key, self.rows.len());
        }
        self.rows.push_back_mut(row);
        self.sizes.push_back_mut(size);
        self.bytes = bytes;
        Ok(())
    }

    fn replace(
        &mut self,
        position: usize,
        row: CkRow<V>,
        pk: &[ColumnId],
        budget: usize,
    ) -> Result<(), ReplayError> {
        let size = encoded_row_size(&row, budget)?;
        let bytes = (self.bytes - self.sizes[position]).saturating_add(size);
        if bytes > budget {
            return Err(ReplayError::Capacity(budget));
        }
        if let Some(key) = self.row_key(pk, &row)? {
            if self.keys.get(&key).is_some_and(|other| *other != position) {
                return Err(ReplayError::InputConflict(
                    "the updated primary key is retained".into(),
                ));
            }
            let old_key = self
                .row_key(pk, &self.rows[position])?
                .expect("the input has a primary key");
            self.keys.remove_mut(&old_key);
            self.keys.insert_mut(key, position);
        }
        self.rows.set_mut(position, row);
        self.sizes.set_mut(position, size);
        self.bytes = bytes;
        Ok(())
    }

    fn remove(&mut self, position: usize, pk: &[ColumnId]) -> Result<CkRow<V>, ReplayError> {
        let old = Arc::clone(&self.rows[position]);
        if let Some(key) = self.row_key(pk, &old)? {
            self.keys.remove_mut(&key);
        }
        self.bytes -= self.sizes[position];
        let last = self.rows.len() - 1;
        if position != last {
            let moved = Arc::clone(&self.rows[last]);
            if let Some(key) = self.row_key(pk, &moved)? {
                self.keys.insert_mut(key, position);
            }
            self.rows.set_mut(position, moved);
            self.sizes.set_mut(position, self.sizes[last]);
        }
        self.rows.drop_last_mut();
        self.sizes.drop_last_mut();
        Ok(old)
    }

    fn clear(&mut self) {
        self.rows = VectorSync::new_sync();
        self.sizes = VectorSync::new_sync();
        self.keys = RedBlackTreeMap::new_sync();
        self.bytes = 0;
    }

    /// The position of the row whose primary key holds `values`, if any.
    fn key_position(&self, values: &[Value<Postgres<V>>]) -> Result<Option<usize>, ReplayError> {
        let key = self
            .encoder
            .as_ref()
            .expect("the input has a primary key")
            .encode(values)
            .ok_or_else(|| {
                ReplayError::IncompleteInput("the event key cannot be encoded".into())
            })?;
        Ok(self.keys.get(&key).copied())
    }

    /// Undoes `event` on rows that stand just after it.
    fn rewind<E2>(
        &mut self,
        event: &E2,
        db: &crate::PgDieselDatabase,
        pk: &[ColumnId],
        arity: usize,
    ) -> Result<(), ReplayError>
    where
        E2: CdcEvent<Version = V>,
    {
        match event.kind() {
            EventKind::Insert => {
                let new = read_complete(event, db, RowKind::New, arity)?;
                let position = match self.row_key(pk, &new)? {
                    Some(key) => self
                        .keys
                        .get(&key)
                        .copied()
                        .filter(|position| rows_match(&self.rows[*position], &new)),
                    None => no_pk_position(&self.rows, &new),
                }
                .ok_or_else(|| {
                    ReplayError::InputConflict("the inserted row is not captured".into())
                })?;
                self.remove(position, pk)?;
            }
            EventKind::Update => {
                let (position, previous) = if pk.is_empty() {
                    let previous = read_complete(event, db, RowKind::Old, arity)?;
                    let current = merge_image(event, db, RowKind::New, &previous, arity)?;
                    let position = no_pk_position(&self.rows, &current).ok_or_else(|| {
                        ReplayError::InputConflict("the updated row is not captured".into())
                    })?;
                    (position, previous)
                } else {
                    let key = pk_key(event, db, pk, &[RowKind::New, RowKind::Old, RowKind::Pk])?;
                    let position = self.key_position(&key)?.ok_or_else(|| {
                        ReplayError::InputConflict("the updated primary key is not captured".into())
                    })?;
                    let current = &self.rows[position];
                    let previous = previous_image(event, db, current, arity)?;
                    if !rows_match(
                        &merge_image(event, db, RowKind::New, &previous, arity)?,
                        current,
                    ) {
                        return Err(ReplayError::InputConflict(
                            "the new image contradicts its captured row".into(),
                        ));
                    }
                    (position, previous)
                };
                self.replace(position, Arc::new(previous), pk, usize::MAX)?;
            }
            EventKind::Delete => {
                let old = read_complete(event, db, RowKind::Old, arity)?;
                self.insert(Arc::new(old), pk, usize::MAX)?;
            }
            EventKind::Truncate => {
                return Err(ReplayError::IncompleteInput(
                    "a truncate carries no rows to put back".into(),
                ));
            }
        }
        Ok(())
    }
}

fn encoded_row_size<V: PgVersion + 'static>(
    row: &[Value<Postgres<V>>],
    budget: usize,
) -> Result<usize, ReplayError> {
    super::state_codec::encoded_size(row, budget).map_err(|error| match error {
        super::state_codec::StateCodecError::OverBudget(_) => ReplayError::Capacity(budget),
        error => ReplayError::InvalidState(error.to_string()),
    })
}

struct PendingFold<V: PgVersion + 'static> {
    values: Vec<Value<Postgres<V>>>,
    rows: i64,
    cells: BTreeMap<Vec<u8>, (CkRow<V>, i64)>,
}

impl<V: PgVersion + 'static> PendingFold<V> {
    fn delta(&self, spec: &AggSpec, widens: bool) -> Result<Option<AggDelta>, ReplayError> {
        let mut merged: Option<AggDelta> = None;
        for (row, weight) in self.cells.values() {
            let stats = widens && spec.column().is_some();
            let repetitions = if stats { weight.unsigned_abs() } else { 1 };
            let weight = if stats { weight.signum() } else { *weight };
            for _ in 0..repetitions {
                if let Some(delta) = row_delta(row, delta_spec(spec, widens), weight)? {
                    if let Some(held) = &mut merged {
                        held.merge(&delta);
                    } else {
                        merged = Some(delta);
                    }
                }
            }
        }
        Ok(merged.filter(|delta| !delta.is_zero()))
    }
}

/// The one shape the subscription replays in process.
enum Tier<V: PgVersion + 'static> {
    Rows {
        projection: QueryProjection,
    },
    ScalarFold {
        spec: AggSpec,
        widens: bool,
    },
    GroupedFold {
        groups: Vec<ColumnId>,
        spec: AggSpec,
        rule: FoldRule,
        having: Option<GroupHaving>,
        widens: bool,
        encoder: GroupKeyEncoder<Postgres<V>>,
    },
    ScalarExtreme {
        kind: ScalarAggKind,
        column: ColumnId,
    },
    GroupedExtreme {
        kind: ScalarAggKind,
        column: ColumnId,
        groups: Vec<ColumnId>,
        encoder: GroupKeyEncoder<Postgres<V>>,
        having: Option<GroupedHavingCheck<V>>,
    },
}

#[derive(Serialize)]
#[serde(bound = "")]
enum TierSig<'a, V: PgVersion + 'static> {
    Rows {
        projection: &'a QueryProjection,
    },
    ScalarFold {
        spec: &'a AggSpec,
        widens: bool,
    },
    GroupedFold {
        groups: &'a [ColumnId],
        spec: &'a AggSpec,
        having: Option<&'a GroupHaving>,
        widens: bool,
    },
    ScalarExtreme {
        kind: u8,
        column: ColumnId,
    },
    GroupedExtreme {
        kind: u8,
        column: ColumnId,
        groups: &'a [ColumnId],
        having: Option<&'a GroupedHavingCheck<V>>,
    },
}

/// Everything `restore` and `apply` re-derive must agree with at byte level.
#[derive(Serialize)]
#[serde(bound = "")]
struct PlanSig<'a, V: PgVersion + 'static> {
    bytecode: &'a BytecodeProgram<Postgres<V>>,
    table: TableId,
    pks: &'a [Vec<ColumnId>],
    terms: TermPlans<'a>,
    tier: TierSig<'a, V>,
    extreme_comparison: Option<&'a ExtremeComparison<V>>,
}

struct TermPlans<'a>(&'a [TermPlan]);

impl Serialize for TermPlans<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|plan| {
            (
                plan.slot,
                &plan.columns,
                match plan.caller {
                    TermCaller::Identity => 0u8,
                    TermCaller::Subjects => 1u8,
                    TermCaller::Rows => 2u8,
                },
                &plan.stated,
                &plan.moved_by,
            )
        }))
    }
}

const fn kind_tag(kind: ScalarAggKind) -> u8 {
    match kind {
        ScalarAggKind::Min => 0,
        ScalarAggKind::Max => 1,
    }
}

fn tier_sig<V: PgVersion + 'static>(tier: &Tier<V>) -> TierSig<'_, V> {
    match tier {
        Tier::Rows { projection } => TierSig::Rows { projection },
        Tier::ScalarFold { spec, widens } => TierSig::ScalarFold {
            spec,
            widens: *widens,
        },
        Tier::GroupedFold {
            groups,
            spec,
            having,
            widens,
            ..
        } => TierSig::GroupedFold {
            groups,
            spec,
            having: having.as_ref(),
            widens: *widens,
        },
        Tier::ScalarExtreme { kind, column } => TierSig::ScalarExtreme {
            kind: kind_tag(*kind),
            column: *column,
        },
        Tier::GroupedExtreme {
            kind,
            column,
            groups,
            having,
            ..
        } => TierSig::GroupedExtreme {
            kind: kind_tag(*kind),
            column: *column,
            groups,
            having: having.as_ref(),
        },
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WireFp {
    table: TableId,
    algorithm: String,
    version: u16,
    profile: u16,
    digest: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct WireInput<'a, V: PgVersion + 'static> {
    table: TableId,
    rows: Cow<'a, VectorSync<CkRow<V>>>,
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct WireGroup<'a, V: PgVersion + 'static> {
    key: Cow<'a, [u8]>,
    values: Cow<'a, [Value<Postgres<V>>]>,
    rows: i64,
    acc: FoldSnapshot,
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct WireExtremeGroup<'a, V: PgVersion + 'static> {
    key: Cow<'a, [u8]>,
    values: Cow<'a, [Value<Postgres<V>>]>,
    extreme: Cow<'a, Option<Value<Postgres<V>>>>,
    rows: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
enum WireState<'a, V: PgVersion + 'static> {
    Rows(Cow<'a, [(Vec<Value<Postgres<V>>>, u64)]>),
    Empty,
    ScalarExtreme(Cow<'a, Option<Value<Postgres<V>>>>),
    GroupedExtreme(Vec<WireExtremeGroup<'a, V>>),
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Wire<'a, V: PgVersion + 'static> {
    format: u32,
    backend: Cow<'a, str>,
    fingerprints: Cow<'a, [WireFp]>,
    plan_signature: Cow<'a, [u8]>,
    inputs: Vec<WireInput<'a, V>>,
    fold: Option<FoldSnapshot>,
    groups: Vec<WireGroup<'a, V>>,
    state: WireState<'a, V>,
}

struct GroupState<V: PgVersion + 'static> {
    values: Vec<Value<Postgres<V>>>,
    acc: AggAccumulator,
    rows: i64,
}

struct ExtremeGroupState<V: PgVersion + 'static> {
    values: Vec<Value<Postgres<V>>>,
    extreme: Option<Value<Postgres<V>>>,
    rows: i64,
}

impl<V: PgVersion + 'static> Clone for GroupState<V> {
    fn clone(&self) -> Self {
        Self {
            values: self.values.clone(),
            acc: self.acc.clone(),
            rows: self.rows,
        }
    }
}

impl<V: PgVersion + 'static> Clone for ExtremeGroupState<V> {
    fn clone(&self) -> Self {
        Self {
            values: self.values.clone(),
            extreme: self.extreme.clone(),
            rows: self.rows,
        }
    }
}

struct ReplayPlan<V: PgVersion + 'static> {
    backend: String,
    fingerprints: Vec<WireFp>,
    plan_signature: Vec<u8>,
    program: Arc<BytecodeProgram<Postgres<V>>>,
    table: TableId,
    deps: Vec<TableId>,
    pks: Vec<Vec<ColumnId>>,
    arity: Vec<usize>,
    term_plans: Vec<TermPlan>,
    term_subjects: Vec<HashSet<TermSubject>>,
    tier: Tier<V>,
    extreme_comparison: Option<ExtremeComparison<V>>,
}

impl<V: PgVersion + 'static> ReplayPlan<V> {
    const fn comparison(&self) -> &ExtremeComparison<V> {
        self.extreme_comparison
            .as_ref()
            .expect("an extreme tier carries its comparison contract")
    }
}

#[derive(Serialize)]
#[serde(bound = "")]
struct ExtremeComparison<V: PgVersion + 'static> {
    column: ColumnComparisonOf<Postgres<V>>,
    ordering_text: Option<TextRule>,
    equality_text: Option<TextRule>,
    having_text: Option<TextRule>,
}

impl<V: PgVersion + 'static> ExtremeComparison<V> {
    const fn ordering(&self) -> ComparisonContext<'_, Postgres<V>> {
        ComparisonContext {
            left: Some(&self.column),
            right: Some(&self.column),
            text: self.ordering_text,
        }
    }

    const fn equality(&self) -> ComparisonContext<'_, Postgres<V>> {
        ComparisonContext {
            left: Some(&self.column),
            right: Some(&self.column),
            text: self.equality_text,
        }
    }

    const fn having(&self) -> ComparisonContext<'_, Postgres<V>> {
        ComparisonContext {
            left: Some(&self.column),
            right: None,
            text: self.having_text,
        }
    }
}

fn extreme_comparison<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table: TableId,
    column: ColumnId,
    has_having: bool,
) -> Result<ExtremeComparison<V>, ReplayError> {
    let column = catalog_helpers::column_comparison::<Postgres<V>>(database, table, column)
        .ok_or_else(|| {
            ReplayError::Unsupported("the extreme column has no comparison contract".into())
        })?;
    if matches!(
        column.kind.family(),
        None | Some(ScalarFamily::Json | ScalarFamily::Jsonb)
    ) {
        return Err(ReplayError::Unsupported(
            "the extreme ordering is not reproducible in process".into(),
        ));
    }
    let mut comparison = ExtremeComparison {
        column,
        ordering_text: None,
        equality_text: None,
        having_text: None,
    };
    if comparison.column.kind.family() == Some(ScalarFamily::String) {
        let rule = |context, operation| {
            Postgres::<V>::text_rule(&context, operation)
                .rule()
                .ok_or_else(|| {
                    ReplayError::Unsupported(
                        "the extreme text comparison is not reproducible in process".into(),
                    )
                })
        };
        let ordering_text = rule(comparison.ordering(), TextOperation::Ordering)?;
        let equality_text = rule(comparison.equality(), TextOperation::Equality)?;
        let having_text = has_having
            .then(|| rule(comparison.having(), TextOperation::Ordering))
            .transpose()?;
        comparison.ordering_text = Some(ordering_text);
        comparison.equality_text = Some(equality_text);
        comparison.having_text = having_text;
    }
    Ok(comparison)
}

/// A compiled subscription and its transactionally retained inputs and result.
pub struct ReplayDetector<V: PgVersion + 'static> {
    plan: Arc<ReplayPlan<V>>,
    bags: Vec<InputBag<V>>,
    grants: Arc<Vec<HashSet<Vec<TermKey>>>>,
    fold: Option<AggAccumulator>,
    groups: RedBlackTreeMap<Vec<u8>, GroupState<V>>,
    extreme: Option<Value<Postgres<V>>>,
    extreme_groups: RedBlackTreeMap<Vec<u8>, ExtremeGroupState<V>>,
    answer: Arc<ReplayAnswer<V>>,
}

impl<V: PgVersion + 'static> Clone for ReplayDetector<V> {
    fn clone(&self) -> Self {
        Self {
            plan: Arc::clone(&self.plan),
            bags: self.bags.clone(),
            grants: Arc::clone(&self.grants),
            fold: self.fold.clone(),
            groups: self.groups.clone(),
            extreme: self.extreme.clone(),
            extreme_groups: self.extreme_groups.clone(),
            answer: Arc::clone(&self.answer),
        }
    }
}

impl<V: PgVersion + 'static> core::fmt::Debug for ReplayDetector<V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ReplayDetector")
            .field("dependencies", &self.plan.deps)
            .field("answer", &self.answer)
            .finish_non_exhaustive()
    }
}

struct ResolvedPlan<V: PgVersion + 'static> {
    tier: Tier<V>,
    extreme_comparison: Option<ExtremeComparison<V>>,
    program: Arc<BytecodeProgram<Postgres<V>>>,
    table: TableId,
    deps: Vec<TableId>,
    pks: Vec<Vec<ColumnId>>,
    term_plans: Vec<TermPlan>,
}

impl<E, I> SubscriptionEngine<E, I>
where
    E: CdcEvent,
    I: IdTypes,
{
    /// Build a detector from complete dependency inputs at the acknowledged boundary.
    ///
    /// # Errors
    /// Refuses unsupported statements and duplicate, missing, or incomplete inputs.
    pub fn replay_detector(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
        tables: Vec<ReplayTable<E::Version>>,
    ) -> Result<ReplayDetector<E::Version>, ReplayError> {
        self.replay_detector_bounded(spec, tables, usize::MAX)
    }

    /// The tables [`Self::replay_detector`] takes one [`ReplayTable`] each for, in the order
    /// [`ReplayDetector::dependencies`] reports them, answered without any input.
    ///
    /// Over row-level security the owner's read rule is folded in, so a membership table only
    /// that rule reads is named too.
    ///
    /// # Errors
    /// The refusal `replay_detector` gives a statement or caller it does not replay.
    pub fn replay_dependencies(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
    ) -> Result<Vec<TableId>, ReplayError> {
        self.resolve(spec).map(|plan| plan.deps)
    }

    pub(crate) fn replay_detector_bounded(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
        tables: Vec<ReplayTable<E::Version>>,
        budget: usize,
    ) -> Result<ReplayDetector<E::Version>, ReplayError> {
        let plan = self.resolve(spec)?;
        let plan_signature = plan_signature_bytes(&plan, spec, budget)?;
        let (bags, arity) = validate_inputs(&self.database, &plan.deps, &plan.pks, tables, budget)?;
        self.seeded_detector(spec, plan, plan_signature, bags, arity)
    }

    /// `detector` rebuilt for `spec` under the plan the engine compiles now, from the rows it
    /// retains and, for a dependency it does not retain, from `captured`, or [`None`] when the
    /// plan is the one `detector` runs.
    pub(crate) fn refold_replay_detector(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
        detector: &ReplayDetector<E::Version>,
        captured: &[CapturedTable<E::Version>],
        budget: usize,
    ) -> Result<Option<ReplayDetector<E::Version>>, ReplayError> {
        let plan = self.resolve(spec)?;
        let plan_signature = plan_signature_bytes(&plan, spec, budget)?;
        if plan_signature == detector.plan.plan_signature {
            return Ok(None);
        }
        let (bags, arity) =
            dependency_bags(&self.database, &plan.deps, &plan.pks, budget, |dep| {
                if let Some(position) = detector.plan.deps.iter().position(|table| *table == dep) {
                    return Ok(DependencyRows::Bag(detector.bags[position].clone()));
                }
                captured
                    .iter()
                    .find(|table| table.table_id == dep)
                    .map(|table| DependencyRows::Bag(table.bag.clone()))
                    .ok_or_else(|| {
                        ReplayError::IncompleteInput(
                            "a dependency of the refolded plan has no input".into(),
                        )
                    })
            })?;
        self.seeded_detector(spec, plan, plan_signature, bags, arity)
            .map(Some)
    }

    /// A detector over `bags` with its folds seeded and its answer computed from their rows.
    fn seeded_detector(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
        plan: ResolvedPlan<E::Version>,
        plan_signature: Vec<u8>,
        bags: Vec<InputBag<E::Version>>,
        arity: Vec<usize>,
    ) -> Result<ReplayDetector<E::Version>, ReplayError> {
        let fingerprints = fingerprints_of(&self.database, &plan.deps)?;
        let mut detector =
            Self::unfolded_detector(spec, plan, fingerprints, plan_signature, bags, arity)?;
        detector.seed_folds(&self.database)?;
        detector.recompute_answer()?;
        Ok(detector)
    }

    /// Restore and verify checkpointed operator state against the configured plan and catalog.
    ///
    /// # Errors
    /// Returns [`ReplayError::Restore`] for incompatible bytes, plans, or catalogs.
    pub fn restore_replay_detector(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
        operator: &[u8],
    ) -> Result<ReplayDetector<E::Version>, ReplayError> {
        let plan = self.resolve(spec)?;
        let wire = super::state_codec::decode::<Wire<'static, E::Version>>(operator)
            .map_err(|error| ReplayError::Restore(error.to_string()))?;
        let backend = core::any::type_name::<Postgres<E::Version>>().to_string();
        if wire.format != WIRE_FORMAT || wire.backend != backend.as_str() {
            return Err(ReplayError::Restore(
                "the operator state is not for this backend".into(),
            ));
        }
        let plan_signature = plan_signature_bytes(&plan, spec, operator.len())
            .map_err(|error| ReplayError::Restore(error.to_string()))?;
        if plan_signature.as_slice() != wire.plan_signature.as_ref() {
            return Err(ReplayError::Restore(
                "the plan no longer matches the operator state".into(),
            ));
        }
        let fingerprints = fingerprints_of(&self.database, &plan.deps)?;
        if fingerprints.as_slice() != wire.fingerprints.as_ref() {
            return Err(ReplayError::Restore(
                "the catalog no longer matches the operator state".into(),
            ));
        }
        if wire.inputs.len() != plan.deps.len() {
            return Err(ReplayError::Restore(
                "the operator inputs no longer match the dependencies".into(),
            ));
        }
        let mut bags = Vec::with_capacity(plan.deps.len());
        let mut arity = Vec::with_capacity(plan.deps.len());
        for (input, dep) in wire.inputs.iter().zip(&plan.deps) {
            if input.table != *dep {
                return Err(ReplayError::Restore(
                    "an operator input is in the wrong order".into(),
                ));
            }
            let width = catalog_helpers::table_arity(&self.database, *dep)
                .map_err(|error| ReplayError::InvalidState(error.to_string()))?;
            arity.push(width);
            for row in input.rows.as_ref() {
                if row.len() != width || row.iter().any(Value::is_missing) {
                    return Err(ReplayError::Restore(
                        "an operator input row is incomplete".into(),
                    ));
                }
            }
            bags.push(InputBag::new(
                input.rows.as_ref().clone(),
                &plan.pks[bags.len()],
                *dep,
                &self.database,
                operator.len(),
            )?);
        }
        let mut detector =
            Self::unfolded_detector(spec, plan, fingerprints, plan_signature, bags, arity)?;
        detector.restore_state(&self.database, wire)?;
        Ok(detector)
    }

    /// A detector over `bags` holding no fold, group or extreme yet, which
    /// the caller then seeds from the rows or restores from saved state.
    fn unfolded_detector(
        spec: &SubscriptionRequest<I, E::Version>,
        plan: ResolvedPlan<E::Version>,
        fingerprints: Vec<WireFp>,
        plan_signature: Vec<u8>,
        bags: Vec<InputBag<E::Version>>,
        arity: Vec<usize>,
    ) -> Result<ReplayDetector<E::Version>, ReplayError> {
        let term_subjects = term_subjects(spec, &plan.term_plans)?;
        let grants = grant_sets(&term_subjects, &plan.term_plans, &bags, &plan.deps)?;
        Ok(ReplayDetector {
            plan: Arc::new(ReplayPlan {
                backend: core::any::type_name::<Postgres<E::Version>>().to_string(),
                fingerprints,
                plan_signature,
                program: plan.program,
                table: plan.table,
                deps: plan.deps,
                pks: plan.pks,
                arity,
                term_plans: plan.term_plans,
                term_subjects,
                tier: plan.tier,
                extreme_comparison: plan.extreme_comparison,
            }),
            bags,
            grants: Arc::new(grants),
            fold: None,
            groups: RedBlackTreeMap::new_sync(),
            extreme: None,
            extreme_groups: RedBlackTreeMap::new_sync(),
            answer: Arc::new(ReplayAnswer::Scalar(ReplayValue::Folded(
                AggValue::CountStar(0),
            ))),
        })
    }

    fn resolve(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
    ) -> Result<ResolvedPlan<E::Version>, ReplayError> {
        match self.compile_spec(spec.clone(), &spec.tracked_columns, super::Readers::Owner) {
            Ok(compiled) => self.resolve_compiled(compiled),
            Err(RegisterError::UnsupportedSql(_) | RegisterError::NotServedInProcess(_)) => {
                self.resolve_reread(spec)
            }
            Err(error) => Err(ReplayError::InvalidState(error.to_string())),
        }
    }

    fn resolve_compiled(
        &self,
        compiled: super::CompiledSpec<I, E::Version>,
    ) -> Result<ResolvedPlan<E::Version>, ReplayError> {
        let table = compiled.table_id;
        if self
            .access_rules()
            .table_has_rls(table)
            .map_err(|error| ReplayError::InvalidState(error.to_string()))?
            && compiled.folded_rule.is_none()
        {
            return Err(ReplayError::Unsupported(
                "the read rule is not folded into the predicate".into(),
            ));
        }
        let program = Arc::new(compiled.bytecode);
        let tier = match &compiled.projection {
            QueryProjection::Rows | QueryProjection::Columns { .. } => Tier::Rows {
                projection: compiled.projection.clone(),
            },
            QueryProjection::Aggregate(agg) => match agg {
                AggSpec::CountStar | AggSpec::CountColumn { .. } | AggSpec::Sum { .. } => {
                    Tier::ScalarFold {
                        spec: agg.clone(),
                        widens: false,
                    }
                }
                _ => {
                    return Err(ReplayError::Unsupported(
                        "only COUNT and SUM folds are replayed in process".into(),
                    ))
                }
            },
            QueryProjection::GroupedAggregate {
                groups,
                agg,
                having,
                ..
            } => {
                if !matches!(
                    agg,
                    AggSpec::CountStar | AggSpec::CountColumn { .. } | AggSpec::Sum { .. }
                ) {
                    return Err(ReplayError::Unsupported(
                        "only COUNT and SUM folds are replayed in process".into(),
                    ));
                }
                let comparisons: Option<
                    Vec<crate::backend::ColumnComparisonOf<Postgres<E::Version>>>,
                > = groups
                    .iter()
                    .map(|column| {
                        catalog_helpers::column_comparison::<Postgres<E::Version>>(
                            &self.database,
                            table,
                            *column,
                        )
                    })
                    .collect();
                let Some(encoder) = comparisons.and_then(Postgres::<E::Version>::group_key_encoder)
                else {
                    return Err(ReplayError::Unsupported(
                        "the group key cannot be encoded canonically".into(),
                    ));
                };
                let rule = catalog_helpers::grouped_fold_rule::<E::Version>(
                    agg,
                    having.as_ref(),
                    &self.database,
                    table,
                );
                let check = compile_having::<E::Version>(having.as_ref(), rule)?;
                Tier::GroupedFold {
                    groups: groups.clone(),
                    spec: agg.clone(),
                    rule,
                    having: check,
                    widens: having.as_ref().is_some_and(|having| having.widens(agg)),
                    encoder,
                }
            }
        };
        match &tier {
            Tier::ScalarFold { spec, widens } | Tier::GroupedFold { spec, widens, .. } => {
                validate_fold_carrier::<E::Version>(spec, *widens, &self.database, table)?;
            }
            _ => {}
        }
        let deps = dependency_tables(table, &compiled.term_plans);
        let pks = primary_keys(&self.database, &deps)?;
        Ok(ResolvedPlan {
            tier,
            extreme_comparison: None,
            program,
            table,
            deps,
            pks,
            term_plans: compiled.term_plans,
        })
    }

    fn resolve_reread(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
    ) -> Result<ResolvedPlan<E::Version>, ReplayError> {
        let query = BoundQuery::new(spec.sql.clone(), spec.binds.clone());
        let plan = build_plan(&query, &self.database).map_err(|error| match error {
            RegisterError::UnsupportedSql(prose) => ReplayError::Unsupported(prose),
            other => ReplayError::InvalidState(other.to_string()),
        })?;
        match plan {
            QueryPlan::Partial(plan) if plan.where_program.term_columns.is_empty() => {
                let table = plan.table_id;
                let (program, term_plans) = self.owner_filter(spec, table, plan.where_program)?;
                let deps = dependency_tables(table, &term_plans);
                Ok(ResolvedPlan {
                    extreme_comparison: Some(extreme_comparison::<E::Version>(
                        &self.database,
                        table,
                        plan.agg_column,
                        false,
                    )?),
                    tier: Tier::ScalarExtreme {
                        kind: plan.kind,
                        column: plan.agg_column,
                    },
                    program,
                    table,
                    pks: primary_keys(&self.database, &deps)?,
                    deps,
                    term_plans,
                })
            }
            QueryPlan::GroupedPartial(plan) if plan.where_program.term_columns.is_empty() => {
                let table = plan.table_id;
                let (program, term_plans) = self.owner_filter(spec, table, plan.where_program)?;
                let deps = dependency_tables(table, &term_plans);
                Ok(ResolvedPlan {
                    extreme_comparison: Some(extreme_comparison::<E::Version>(
                        &self.database,
                        table,
                        plan.agg_column,
                        matches!(plan.having, Some(GroupedHavingCheck::Extreme { .. })),
                    )?),
                    tier: Tier::GroupedExtreme {
                        kind: plan.kind,
                        column: plan.agg_column,
                        groups: plan.group_columns,
                        encoder: plan.group_key_encoder,
                        having: plan.having,
                    },
                    program,
                    table,
                    pks: primary_keys(&self.database, &deps)?,
                    deps,
                    term_plans,
                })
            }
            QueryPlan::Partial(_) | QueryPlan::GroupedPartial(_) => Err(ReplayError::Unsupported(
                "an extreme over a membership term is not replayed in process".into(),
            )),
            QueryPlan::Total(_) | QueryPlan::Keyed(_) => Err(ReplayError::Unsupported(
                "the statement is not maintainable in process".into(),
            )),
        }
    }

    /// `program`, or over row-level security the statement's filter with the owner's read rule folded in and the plans of the terms it brings.
    #[cfg_attr(
        not(feature = "membership-term"),
        expect(
            unused_variables,
            reason = "only a deployment states the owner's read rule"
        )
    )]
    fn owner_filter(
        &self,
        spec: &SubscriptionRequest<I, E::Version>,
        table: TableId,
        program: Arc<BytecodeProgram<Postgres<E::Version>>>,
    ) -> Result<(Arc<BytecodeProgram<Postgres<E::Version>>>, Vec<TermPlan>), ReplayError> {
        if !self
            .access_rules()
            .table_has_rls(table)
            .map_err(|error| ReplayError::InvalidState(error.to_string()))?
        {
            return Ok((program, Vec::new()));
        }
        #[cfg(feature = "membership-term")]
        {
            let statement = crate::compiler::sql_shape::parse_single_statement(
                &spec.sql,
                &sqlparser::dialect::PostgreSqlDialect {},
            )
            .map_err(|error| ReplayError::InvalidState(error.to_string()))?;
            let columns_read = crate::ColumnsRead::of::<E::Version>(&statement, &self.database);
            if let (Some(rule), Some(request)) = (
                self.caller_read_rule(spec, table, columns_read.get(table))
                    .map_err(|error| ReplayError::InvalidState(error.to_string()))?,
                &spec.request,
            ) {
                if let Ok((folded, terms)) = crate::compiler::parser::parse_table_and_where_terms::<
                    E::Version,
                >(
                    &spec.sql, &self.database, &spec.binds, Some(&rule)
                ) {
                    if let Some(plans) = self.folded_term_plans(spec, &terms, table, request) {
                        // The fold tiers' compile settles the same seeds, so both admit the same callers.
                        self.settle_term_seeds(&terms, &plans, table, spec)
                            .map_err(|error| ReplayError::InvalidState(error.to_string()))?;
                        return Ok((Arc::new(folded.where_program), plans));
                    }
                }
            }
        }
        Err(ReplayError::Unsupported(
            "the read rule is not folded into the predicate".into(),
        ))
    }
}

fn compile_having<V: PgVersion + 'static>(
    having: Option<&crate::AggHaving>,
    rule: FoldRule,
) -> Result<Option<GroupHaving>, ReplayError> {
    let check = having
        .map(|having| {
            GroupHaving::new::<V>(having).ok_or_else(|| {
                ReplayError::InvalidState(
                    "the `HAVING` threshold does not parse as a number".into(),
                )
            })
        })
        .transpose()?;
    if check
        .as_ref()
        .is_some_and(|check| !check.comparisons_served::<V>(rule))
    {
        return Err(ReplayError::Unsupported(
            "the backend does not serve the `HAVING` numeric comparison".into(),
        ));
    }
    Ok(check)
}

fn dependency_tables(table: TableId, term_plans: &[TermPlan]) -> Vec<TableId> {
    let mut deps = vec![table];
    for plan in term_plans {
        if let Some(movement) = &plan.moved_by {
            if !deps.contains(&movement.member_table) {
                deps.push(movement.member_table);
            }
        }
    }
    deps
}

fn primary_keys(
    database: &crate::PgDieselDatabase,
    deps: &[TableId],
) -> Result<Vec<Vec<ColumnId>>, ReplayError> {
    deps.iter()
        .map(|dep| {
            catalog_helpers::primary_key_columns(database, *dep)
                .map_err(|error| ReplayError::InvalidState(error.to_string()))
        })
        .collect()
}

fn plan_signature_bytes<I: IdTypes, V: PgVersion + 'static>(
    plan: &ResolvedPlan<V>,
    spec: &SubscriptionRequest<I, V>,
    budget: usize,
) -> Result<Vec<u8>, ReplayError> {
    let signature = PlanSig {
        bytecode: &plan.program,
        table: plan.table,
        pks: &plan.pks,
        terms: TermPlans(&plan.term_plans),
        tier: tier_sig(&plan.tier),
        extreme_comparison: plan.extreme_comparison.as_ref(),
    };
    super::state_codec::encode_limited(&(signature, spec), budget).map_err(|error| match error {
        super::state_codec::StateCodecError::OverBudget(_) => ReplayError::Capacity(budget),
        error => ReplayError::InvalidState(error.to_string()),
    })
}

fn fingerprints_of(
    database: &crate::PgDieselDatabase,
    deps: &[TableId],
) -> Result<Vec<WireFp>, ReplayError> {
    deps.iter()
        .map(|dep| {
            let Some(fingerprint) = catalog_helpers::schema_fingerprint(database, *dep)
                .map_err(|error| ReplayError::InvalidState(error.to_string()))?
            else {
                return Err(ReplayError::InvalidState(
                    "a dependency table is not in the catalog".into(),
                ));
            };
            Ok(WireFp {
                table: *dep,
                algorithm: fingerprint.algorithm_id().as_str().to_string(),
                version: fingerprint.canonicalization_version(),
                profile: fingerprint.profile_id(),
                digest: fingerprint.fingerprint256(),
            })
        })
        .collect()
}

/// One complete captured dependency input, its bag shared by every detector built from it.
pub(crate) struct CapturedTable<V: PgVersion + 'static> {
    table_id: TableId,
    bag: InputBag<V>,
}

/// `tables` as shared captures, refused unless they name each of `deps` exactly once and
/// nothing else, with every row as wide as its table, no cell missing and no primary key
/// supplied twice.
pub(crate) fn captured_inputs<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    deps: &[TableId],
    tables: Vec<ReplayTable<V>>,
) -> Result<Vec<CapturedTable<V>>, ReplayError> {
    check_inputs(database, deps, &tables)?;
    tables
        .into_iter()
        .map(|table| {
            let pk = catalog_helpers::primary_key_columns(database, table.table_id)
                .map_err(|error| ReplayError::InvalidState(error.to_string()))?;
            Ok(CapturedTable {
                table_id: table.table_id,
                bag: InputBag::new(
                    table.rows.into_iter().map(Arc::new).collect(),
                    &pk,
                    table.table_id,
                    database,
                    usize::MAX,
                )?,
            })
        })
        .collect()
}

/// `tables`, captured after `events`, as their rows stood before the first of them.
///
/// Events of a table outside `tables` are skipped.
pub(crate) fn rewind_capture<E2>(
    database: &crate::PgDieselDatabase,
    tables: Vec<ReplayTable<E2::Version>>,
    events: &[E2],
) -> Result<Vec<ReplayTable<E2::Version>>, ReplayError>
where
    E2: CdcEvent,
{
    let arity = check_rows(database, &tables)?;
    let ids: Vec<TableId> = tables.iter().map(|table| table.table_id).collect();
    let pks = primary_keys(database, &ids)?;
    let mut bags = tables
        .into_iter()
        .zip(&pks)
        .map(|(table, pk)| {
            InputBag::new(
                table.rows.into_iter().map(Arc::new).collect(),
                pk,
                table.table_id,
                database,
                usize::MAX,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    for event in events.iter().rev() {
        let table = event.table_id(database);
        if let Some(index) = ids.iter().position(|id| *id == table) {
            bags[index].rewind(event, database, &pks[index], arity[index])?;
        }
    }
    Ok(ids
        .into_iter()
        .zip(bags)
        .map(|(table_id, bag)| {
            #[expect(
                clippy::needless_collect,
                reason = "dropping the bag first leaves each row one handle to unwrap without a copy"
            )]
            let rows: Vec<CkRow<E2::Version>> = bag.rows.iter().cloned().collect();
            drop(bag);
            ReplayTable {
                table_id,
                rows: rows.into_iter().map(Arc::unwrap_or_clone).collect(),
            }
        })
        .collect())
}

/// Where the rows one dependency of a new detector start from come from.
enum DependencyRows<V: PgVersion + 'static> {
    /// A complete capture at the boundary, its rows checked by [`check_inputs`].
    Captured(Vec<CkRow<V>>),
    /// Rows already in a bag at the same boundary, retained by an earlier detector or
    /// captured by [`captured_inputs`].
    Bag(InputBag<V>),
}

/// One bag and one width per table of `deps`, filled from what `rows_of` answers for it,
/// within a `budget` the bags share.
fn dependency_bags<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    deps: &[TableId],
    pks: &[Vec<ColumnId>],
    budget: usize,
    mut rows_of: impl FnMut(TableId) -> Result<DependencyRows<V>, ReplayError>,
) -> Result<(Vec<InputBag<V>>, Vec<usize>), ReplayError> {
    let mut bags = Vec::with_capacity(deps.len());
    let mut arity = Vec::with_capacity(deps.len());
    let mut remaining = budget;
    for (dep, pk) in deps.iter().zip(pks) {
        let width = catalog_helpers::table_arity(database, *dep)
            .map_err(|error| ReplayError::InvalidState(error.to_string()))?;
        arity.push(width);
        let bag = match rows_of(*dep)? {
            DependencyRows::Bag(bag) => bag,
            DependencyRows::Captured(rows) => {
                let mut bag = InputBag::new(VectorSync::new_sync(), pk, *dep, database, remaining)?;
                for row in rows {
                    if bag.bytes > remaining {
                        break;
                    }
                    bag.insert(row, pk, budget)?;
                }
                bag
            }
        };
        if bag.bytes > remaining {
            return Err(ReplayError::Capacity(budget));
        }
        remaining -= bag.bytes;
        bags.push(bag);
    }
    Ok((bags, arity))
}

fn validate_inputs<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    deps: &[TableId],
    pks: &[Vec<ColumnId>],
    mut tables: Vec<ReplayTable<V>>,
    budget: usize,
) -> Result<(Vec<InputBag<V>>, Vec<usize>), ReplayError> {
    check_inputs(database, deps, &tables)?;
    dependency_bags(database, deps, pks, budget, |dep| {
        let position = tables
            .iter()
            .position(|table| table.table_id == dep)
            .expect("the input set was checked complete above");
        Ok(DependencyRows::Captured(
            tables
                .swap_remove(position)
                .rows
                .into_iter()
                .map(Arc::new)
                .collect(),
        ))
    })
}

/// Refuses `tables` unless they name each of `deps` exactly once and nothing else, with every
/// row as wide as its table and no cell missing.
fn check_inputs<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    deps: &[TableId],
    tables: &[ReplayTable<V>],
) -> Result<(), ReplayError> {
    if tables.iter().any(|input| !deps.contains(&input.table_id)) {
        return Err(ReplayError::InvalidState(
            "an input table is not a dependency".into(),
        ));
    }
    check_rows(database, tables)?;
    if tables.len() != deps.len() {
        return Err(ReplayError::InvalidState(
            "a dependency table has no input".into(),
        ));
    }
    Ok(())
}

/// The width of each of `tables`, refused unless no table is supplied twice and every row is
/// as wide as its table with no cell missing.
fn check_rows<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    tables: &[ReplayTable<V>],
) -> Result<Vec<usize>, ReplayError> {
    let mut seen = HashSet::new();
    let mut widths = Vec::with_capacity(tables.len());
    for input in tables {
        if !seen.insert(input.table_id) {
            return Err(ReplayError::InvalidState(
                "a table is supplied twice".into(),
            ));
        }
        let width = catalog_helpers::table_arity(database, input.table_id)
            .map_err(|error| ReplayError::InvalidState(error.to_string()))?;
        for row in &input.rows {
            if row.len() != width {
                return Err(ReplayError::IncompleteInput(
                    "an input row has the wrong width".into(),
                ));
            }
            if row.iter().any(Value::is_missing) {
                return Err(ReplayError::IncompleteInput(
                    "an input row omits a cell".into(),
                ));
            }
        }
        widths.push(width);
    }
    Ok(widths)
}

fn term_subjects<I: IdTypes, V: PgVersion + 'static>(
    spec: &SubscriptionRequest<I, V>,
    plans: &[TermPlan],
) -> Result<Vec<HashSet<TermSubject>>, ReplayError> {
    let key = |value: &Value<Postgres<V>>| match TermLookup::of(value.clone()) {
        TermLookup::Key(key) => Ok(key),
        _ => Err(ReplayError::InvalidState(
            "a stated subject is not a term key".into(),
        )),
    };
    plans
        .iter()
        .map(|plan| match plan.caller {
            TermCaller::Identity => spec
                .subscriber
                .iter()
                .map(|value| Ok(vec![key(value)?]))
                .collect(),
            TermCaller::Subjects => spec
                .subjects
                .iter()
                .map(|value| Ok(vec![key(value)?]))
                .collect(),
            TermCaller::Rows => spec
                .subject_rows
                .iter()
                .map(|row| row.iter().map(key).collect())
                .collect(),
        })
        .collect()
}

fn grant_sets<V: PgVersion + 'static>(
    subjects: &[HashSet<TermSubject>],
    term_plans: &[TermPlan],
    bags: &[InputBag<V>],
    deps: &[TableId],
) -> Result<Vec<HashSet<Vec<TermKey>>>, ReplayError> {
    term_plans
        .iter()
        .zip(subjects)
        .map(|(plan, subjects)| match &plan.moved_by {
            None => Ok(subjects
                .iter()
                .map(|subject| {
                    plan.stated
                        .iter()
                        .map(|position| subject[*position].clone())
                        .collect()
                })
                .collect()),
            Some(movement) => {
                let Some(member) = deps.iter().position(|dep| *dep == movement.member_table) else {
                    return Err(ReplayError::InvalidState(
                        "a membership table is not a dependency".into(),
                    ));
                };
                let mut grants = HashSet::new();
                for row in &bags[member].rows {
                    let Some(subject) = movement
                        .member_subjects
                        .iter()
                        .map(
                            |column| match TermLookup::of(row[usize::from(*column)].clone()) {
                                TermLookup::Key(key) => Some(key),
                                TermLookup::Nobody | TermLookup::Unknown => None,
                            },
                        )
                        .collect::<Option<TermSubject>>()
                    else {
                        continue;
                    };
                    if !subjects.contains(&subject) {
                        continue;
                    }
                    let mut key = Vec::with_capacity(movement.member_keys.len());
                    let mut complete = true;
                    for column in &movement.member_keys {
                        if let TermLookup::Key(value) =
                            TermLookup::of(row[usize::from(*column)].clone())
                        {
                            key.push(value);
                        } else {
                            complete = false;
                            break;
                        }
                    }
                    if complete {
                        grants.insert(key);
                    }
                }
                Ok(grants)
            }
        })
        .collect()
}

fn cell_read(
    value: &Value<Postgres<impl PgVersion + 'static>>,
) -> Result<AggCellRead, ReplayError> {
    let unsupported = || {
        ReplayError::Unsupported(
            "the backend's numeric carrier is unsupported by the fold kernel".into(),
        )
    };
    Ok(match value {
        Value::Int(value) => AggCellRead::Integer(
            *(value as &dyn Any)
                .downcast_ref::<i64>()
                .ok_or_else(unsupported)?,
        ),
        Value::Float(value) => AggCellRead::Real(
            *(value as &dyn Any)
                .downcast_ref::<f64>()
                .ok_or_else(unsupported)?,
        ),
        Value::Decimal(value) => AggCellRead::Decimal(
            crate::backend::ScalarDecimal::to_big_decimal(value)
                .ok_or_else(unsupported)?
                .into_owned(),
        ),
        Value::Missing => AggCellRead::Missing,
        Value::Null => AggCellRead::Null,
        Value::Interval(value) => AggCellRead::Interval(*value),
        _ => AggCellRead::NonNumeric,
    })
}

fn validate_fold_carrier<V: PgVersion + 'static>(
    spec: &AggSpec,
    widens: bool,
    database: &crate::PgDieselDatabase,
    table: TableId,
) -> Result<(), ReplayError> {
    if !matches!(spec, AggSpec::Sum { .. }) && !widens {
        return Ok(());
    }
    let Some(column) = spec.column() else {
        return Ok(());
    };
    let kind = catalog_helpers::column_comparison::<Postgres<V>>(database, table, column)
        .and_then(|column| column.kind.family());
    let supported = match kind {
        Some(ScalarFamily::Int | ScalarFamily::Float | ScalarFamily::Decimal) => true,
        // Every backend carries an interval as the same type, and only the
        // engine that has one classifies a column as an interval.
        Some(ScalarFamily::Interval) => !widens,
        _ => false,
    };
    if supported {
        Ok(())
    } else {
        Err(ReplayError::Unsupported(
            "the backend's numeric carrier is unsupported by the fold kernel".into(),
        ))
    }
}

fn contribution_key<V: PgVersion + 'static>(
    cell: &Value<Postgres<V>>,
) -> Result<Vec<u8>, ReplayError> {
    let encoded = match cell {
        Value::Float(value) => {
            let value = (value as &dyn Any).downcast_ref::<f64>().ok_or_else(|| {
                ReplayError::Unsupported("the fold kernel requires an f64 carrier".into())
            })?;
            super::state_codec::encode(&canonical_float_bits(*value))
        }
        Value::Decimal(value) => {
            let value = crate::backend::ScalarDecimal::to_big_decimal(value).ok_or_else(|| {
                ReplayError::Unsupported("the fold kernel holds no non-finite decimal".into())
            })?;
            super::state_codec::encode(&value.normalized())
        }
        _ => super::state_codec::encode(cell),
    };
    encoded.map_err(|error| ReplayError::InvalidState(error.to_string()))
}

const fn delta_spec(spec: &AggSpec, widens: bool) -> DeltaSpec<'_> {
    match (widens, spec.column()) {
        (true, Some(column)) => DeltaSpec::FullStats(column),
        _ => DeltaSpec::Projected(spec),
    }
}

fn row_delta(
    cells: &[Value<Postgres<impl PgVersion + 'static>>],
    spec: DeltaSpec<'_>,
    weight: i64,
) -> Result<Option<AggDelta>, ReplayError> {
    let mut cell = match spec {
        DeltaSpec::Projected(AggSpec::CountStar) => None,
        DeltaSpec::Projected(AggSpec::CountColumn { column }) => {
            Some(match &cells[usize::from(*column)] {
                Value::Null => AggCellRead::Null,
                Value::Missing => AggCellRead::Missing,
                _ => AggCellRead::NonNumeric,
            })
        }
        _ => {
            let column = match spec {
                DeltaSpec::FullStats(column) => column,
                DeltaSpec::Projected(spec) => {
                    spec.column().expect("a numeric aggregate names a column")
                }
            };
            let cell = cell_read(&cells[usize::from(column)])?;
            if matches!(cell, AggCellRead::NonNumeric | AggCellRead::Missing) {
                return Err(ReplayError::IncompleteInput(
                    "a numeric aggregate received a nonnumeric cell".into(),
                ));
            }
            Some(cell)
        }
    };
    Ok(agg_delta_for_row(spec, weight, |_| {
        cell.take().expect("the delta kernel reads its cell once")
    }))
}

fn apply_delta(
    cells: &[Value<Postgres<impl PgVersion + 'static>>],
    spec: DeltaSpec<'_>,
    weight: i64,
    acc: &mut AggAccumulator,
) -> Result<(), ReplayError> {
    let Some(delta) = row_delta(cells, spec, weight)? else {
        return Ok(());
    };
    acc.apply(&delta)
        .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))
}

fn rows_match<V: PgVersion + 'static>(a: &[Value<Postgres<V>>], b: &[Value<Postgres<V>>]) -> bool {
    RowView {
        row: a,
        columns: None,
    } == RowView {
        row: b,
        columns: None,
    }
}

fn option_values_match<V: PgVersion + 'static>(
    a: Option<&Value<Postgres<V>>>,
    b: Option<&Value<Postgres<V>>>,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => cells_match(a, b),
        _ => false,
    }
}

fn replay_values_match<V: PgVersion + 'static>(a: &ReplayValue<V>, b: &ReplayValue<V>) -> bool {
    match (a, b) {
        (ReplayValue::Scalar(a), ReplayValue::Scalar(b)) => cells_match(a, b),
        (ReplayValue::Folded(a), ReplayValue::Folded(b)) => {
            if let (
                AggValue::Sum(Some(crate::NumericValue::Double(a))),
                AggValue::Sum(Some(crate::NumericValue::Double(b))),
            ) = (a, b)
            {
                return canonical_float_bits(*a) == canonical_float_bits(*b);
            }
            a == b
        }
        _ => false,
    }
}

fn bags_match<V: PgVersion + 'static>(
    a: &[(Vec<Value<Postgres<V>>>, u64)],
    b: &[(Vec<Value<Postgres<V>>>, u64)],
) -> bool {
    let mut counts: HashMap<RowView<'_, V>, u128> = HashMap::new();
    for (row, count) in a {
        if *count != 0 {
            *counts.entry(RowView { row, columns: None }).or_default() += u128::from(*count);
        }
    }
    for (row, count) in b {
        if *count == 0 {
            continue;
        }
        let view = RowView { row, columns: None };
        let Some(held) = counts.get_mut(&view) else {
            return false;
        };
        let Some(remaining) = held.checked_sub(u128::from(*count)) else {
            return false;
        };
        if remaining == 0 {
            counts.remove(&view);
        } else {
            *held = remaining;
        }
    }
    counts.is_empty()
}

fn answers_match<V: PgVersion + 'static>(a: &ReplayAnswer<V>, b: &ReplayAnswer<V>) -> bool {
    match (a, b) {
        (ReplayAnswer::Scalar(a), ReplayAnswer::Scalar(b)) => replay_values_match(a, b),
        (ReplayAnswer::Rows(a), ReplayAnswer::Rows(b)) => bags_match(a, b),
        (ReplayAnswer::Grouped(a), ReplayAnswer::Grouped(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((a, x), (b, y))| a.key == b.key && replay_values_match(x, y))
        }
        _ => false,
    }
}

impl<V: PgVersion + 'static> ReplayDetector<V> {
    /// The selected result at the last applied boundary.
    #[must_use]
    pub fn answer(&self) -> &ReplayAnswer<V> {
        &self.answer
    }

    /// Every table whose committed transactions this detector applies.
    #[must_use]
    pub fn dependencies(&self) -> &[TableId] {
        &self.plan.deps
    }

    /// The complete checkpointed state.
    ///
    /// # Errors
    /// Returns [`ReplayError::InvalidState`] if the encoding fails.
    pub fn checkpoint(&self) -> Result<Vec<u8>, ReplayError> {
        self.wire_bytes()
    }

    pub(crate) fn checkpoint_limited(&self, budget: usize) -> Result<Vec<u8>, ReplayError> {
        self.wire_bytes_limited(budget)
    }

    /// Apply one complete source transaction.
    ///
    /// # Errors
    /// Evaluation and input errors preserve the published detector.
    pub fn apply_transaction<E2>(
        &mut self,
        events: &[E2],
        database: &crate::PgDieselDatabase,
    ) -> Result<bool, ReplayError>
    where
        E2: CdcEvent<Version = V>,
    {
        let (staged, changed) = self.stage_transaction(events, database, usize::MAX)?;
        *self = staged;
        Ok(changed)
    }

    /// Apply one complete source transaction atomically under a byte budget.
    ///
    /// # Errors
    /// Refuses inconsistent inputs, evaluation failures, or retained state exceeding `budget`.
    pub fn apply_transaction_limited<E2>(
        &mut self,
        events: &[E2],
        database: &crate::PgDieselDatabase,
        budget: usize,
    ) -> Result<(bool, Vec<u8>), ReplayError>
    where
        E2: CdcEvent<Version = V>,
    {
        let (staged, changed) = self.stage_transaction(events, database, budget)?;
        let bytes = staged.wire_bytes_limited(budget)?;
        *self = staged;
        Ok((changed, bytes))
    }

    fn stage_transaction<E2>(
        &self,
        events: &[E2],
        database: &crate::PgDieselDatabase,
        budget: usize,
    ) -> Result<(Self, bool), ReplayError>
    where
        E2: CdcEvent<Version = V>,
    {
        let mut staged = self.clone();
        let mut folds = BTreeMap::new();
        for event in events {
            staged.apply_event(event, database, budget, &mut folds)?;
            if budget != usize::MAX
                && staged
                    .bags
                    .iter()
                    .fold(0usize, |bytes, bag| bytes.saturating_add(bag.bytes))
                    > budget
            {
                return Err(ReplayError::Capacity(budget));
            }
        }
        if staged.grants == self.grants || matches!(staged.plan.tier, Tier::Rows { .. }) {
            staged.finish_folds(folds)?;
        } else {
            // Moved grants change which retained rows match, which no staged delta records.
            staged.fold = None;
            staged.groups = RedBlackTreeMap::new_sync();
            staged.extreme = None;
            staged.extreme_groups = RedBlackTreeMap::new_sync();
            staged.seed_folds(database)?;
        }
        staged.recompute_answer()?;
        let changed = !answers_match(&self.answer, &staged.answer);
        Ok((staged, changed))
    }

    fn wire_bytes(&self) -> Result<Vec<u8>, ReplayError> {
        self.wire_bytes_limited(usize::MAX)
    }

    fn wire_bytes_limited(&self, budget: usize) -> Result<Vec<u8>, ReplayError> {
        let wire = Wire {
            format: WIRE_FORMAT,
            backend: Cow::Borrowed(&self.plan.backend),
            fingerprints: Cow::Borrowed(&self.plan.fingerprints),
            plan_signature: Cow::Borrowed(&self.plan.plan_signature),
            inputs: self
                .bags
                .iter()
                .zip(&self.plan.deps)
                .map(|(rows, table)| WireInput {
                    table: *table,
                    rows: Cow::Borrowed(&rows.rows),
                })
                .collect(),
            fold: match &self.plan.tier {
                Tier::ScalarFold { .. } => self.fold.as_ref().map(AggAccumulator::snapshot),
                _ => None,
            },
            groups: match &self.plan.tier {
                Tier::GroupedFold { .. } => self
                    .groups
                    .iter()
                    .map(|(key, group)| WireGroup {
                        key: Cow::Borrowed(key),
                        values: Cow::Borrowed(&group.values),
                        rows: group.rows,
                        acc: group.acc.snapshot(),
                    })
                    .collect(),
                _ => Vec::new(),
            },
            state: match &self.plan.tier {
                Tier::Rows { .. } => {
                    let ReplayAnswer::Rows(rows) = self.answer.as_ref() else {
                        unreachable!("a rows tier recomputes a rows answer")
                    };
                    WireState::Rows(Cow::Borrowed(rows))
                }
                Tier::ScalarExtreme { .. } => {
                    WireState::ScalarExtreme(Cow::Borrowed(&self.extreme))
                }
                Tier::GroupedExtreme { .. } => WireState::GroupedExtreme(
                    self.extreme_groups
                        .iter()
                        .map(|(key, group)| WireExtremeGroup {
                            key: Cow::Borrowed(key),
                            values: Cow::Borrowed(&group.values),
                            extreme: Cow::Borrowed(&group.extreme),
                            rows: group.rows,
                        })
                        .collect(),
                ),
                _ => WireState::Empty,
            },
        };
        super::state_codec::encode_limited(&wire, budget).map_err(|error| match error {
            super::state_codec::StateCodecError::OverBudget(_) => ReplayError::Capacity(budget),
            error => ReplayError::InvalidState(error.to_string()),
        })
    }

    fn apply_event<E2>(
        &mut self,
        event: &E2,
        db: &crate::PgDieselDatabase,
        budget: usize,
        folds: &mut BTreeMap<Vec<u8>, PendingFold<V>>,
    ) -> Result<(), ReplayError>
    where
        E2: CdcEvent<Version = V>,
    {
        let table = event.table_id(db);
        let Some(dep) = self.plan.deps.iter().position(|t| *t == table) else {
            return Ok(());
        };
        if event.kind() == EventKind::Truncate {
            self.bags[dep].clear();
            if dep == 0 {
                folds.clear();
                if let Some(acc) = &mut self.fold {
                    acc.clear();
                }
                self.groups = RedBlackTreeMap::new_sync();
                self.extreme = None;
                self.extreme_groups = RedBlackTreeMap::new_sync();
            } else {
                self.grants = Arc::new(grant_sets(
                    &self.plan.term_subjects,
                    &self.plan.term_plans,
                    &self.bags,
                    &self.plan.deps,
                )?);
            }
            Ok(())
        } else {
            let (old, new) = self.hydrate(event, db, dep, budget)?;
            if dep != 0 {
                self.grants = Arc::new(grant_sets(
                    &self.plan.term_subjects,
                    &self.plan.term_plans,
                    &self.bags,
                    &self.plan.deps,
                )?);
                return Ok(());
            }
            if matches!(
                self.plan.tier,
                Tier::ScalarFold { .. } | Tier::GroupedFold { .. }
            ) {
                if let Some(row) = old {
                    self.stage_fold_row(row, -1, folds)?;
                }
                if let Some(row) = new {
                    self.stage_fold_row(row, 1, folds)?;
                }
                Ok(())
            } else {
                self.apply_row_change(
                    old.as_ref().map(|row| row.as_slice()),
                    new.as_ref().map(|row| row.as_slice()),
                )
            }
        }
    }

    fn stage_fold_row(
        &self,
        row: CkRow<V>,
        weight: i64,
        folds: &mut BTreeMap<Vec<u8>, PendingFold<V>>,
    ) -> Result<(), ReplayError> {
        if !self.matches_where(&row)? {
            return Ok(());
        }
        let (spec, widens, group) = match &self.plan.tier {
            Tier::ScalarFold { spec, widens } => (spec, *widens, None),
            Tier::GroupedFold {
                spec,
                widens,
                groups,
                encoder,
                ..
            } => (spec, *widens, Some((groups, encoder))),
            _ => return Ok(()),
        };
        let (key, values) = if let Some((columns, encoder)) = group {
            let values: Vec<_> = columns
                .iter()
                .map(|column| row[usize::from(*column)].clone())
                .collect();
            let key = encoder.encode(&values).ok_or_else(|| {
                ReplayError::Evaluation("the input group cannot be encoded".into())
            })?;
            (key, values)
        } else {
            (Vec::new(), Vec::new())
        };
        let group = folds.entry(key).or_insert_with(|| PendingFold {
            values,
            rows: 0,
            cells: BTreeMap::new(),
        });
        group.rows += weight;
        let key = match spec {
            AggSpec::CountStar => Vec::new(),
            AggSpec::CountColumn { column } if !widens => {
                if row[usize::from(*column)].is_absent() {
                    return Ok(());
                }
                Vec::new()
            }
            _ => {
                let cell =
                    &row[usize::from(spec.column().expect("a numeric aggregate names a column"))];
                if cell.is_absent() {
                    return Ok(());
                }
                contribution_key(cell)?
            }
        };
        match group.cells.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert((row, weight));
            }
            Entry::Occupied(mut entry) => {
                entry.get_mut().1 += weight;
                if entry.get().1 == 0 {
                    entry.remove();
                }
            }
        }
        Ok(())
    }

    fn finish_folds(
        &mut self,
        folds: BTreeMap<Vec<u8>, PendingFold<V>>,
    ) -> Result<(), ReplayError> {
        let plan = Arc::clone(&self.plan);
        let (spec, widens, rule) = match &plan.tier {
            Tier::ScalarFold { spec, widens } => (spec, *widens, None),
            Tier::GroupedFold {
                spec, widens, rule, ..
            } => (spec, *widens, Some(rule)),
            _ => return Ok(()),
        };
        for (key, pending) in folds {
            if pending.rows == 0 && pending.cells.is_empty() {
                continue;
            }
            let Some(rule) = rule else {
                if let Some(delta) = pending.delta(spec, widens)? {
                    self.fold
                        .as_mut()
                        .expect("the scalar fold holds an accumulator")
                        .apply(&delta)
                        .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))?;
                }
                continue;
            };
            let rows = self.groups.get(&key).map_or(0, |group| group.rows) + pending.rows;
            if rows < 0 {
                return Err(ReplayError::InputConflict(
                    "a group loses more rows than it retains".into(),
                ));
            }
            if rows == 0 {
                self.groups.remove_mut(&key);
                continue;
            }
            let delta = pending.delta(spec, widens)?;
            if !self.groups.contains_key(&key) {
                self.groups.insert_mut(
                    key.clone(),
                    GroupState {
                        values: pending.values,
                        acc: AggAccumulator::from_spec(spec, *rule),
                        rows: 0,
                    },
                );
            }
            let group = self.groups.get_mut(&key).expect("the fold group exists");
            group.rows = rows;
            if let Some(delta) = delta {
                group
                    .acc
                    .apply(&delta)
                    .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))?;
            }
        }
        Ok(())
    }

    fn hydrate<E2>(
        &mut self,
        event: &E2,
        db: &crate::PgDieselDatabase,
        dep: usize,
        budget: usize,
    ) -> Result<(Option<CkRow<V>>, Option<CkRow<V>>), ReplayError>
    where
        E2: CdcEvent<Version = V>,
    {
        let arity = self.plan.arity[dep];
        let pk = &self.plan.pks[dep];
        let bag = &mut self.bags[dep];
        match event.kind() {
            EventKind::Insert => {
                let row = Arc::new(read_complete(event, db, RowKind::New, arity)?);
                bag.insert(Arc::clone(&row), pk, budget)?;
                Ok((None, Some(row)))
            }
            EventKind::Update | EventKind::Delete => {
                let position = if pk.is_empty() {
                    let old = read_complete(event, db, RowKind::Old, arity)?;
                    no_pk_position(&bag.rows, &old).ok_or_else(|| {
                        ReplayError::InputConflict("the old image is not retained".into())
                    })?
                } else {
                    let values = pk_key(event, db, pk, &[RowKind::Old, RowKind::Pk])?;
                    bag.key_position(&values)?.ok_or_else(|| {
                        ReplayError::InputConflict(
                            "the previous primary key is not retained".into(),
                        )
                    })?
                };
                let old = Arc::clone(&bag.rows[position]);
                for (index, retained) in old.iter().enumerate() {
                    let column = u16::try_from(index).map_err(|_| {
                        ReplayError::InvalidState("the table is wider than a column id".into())
                    })?;
                    let supplied = event
                        .value_at(db, RowKind::Old, column)
                        .map_err(|error| ReplayError::IncompleteInput(error.to_string()))?;
                    if !supplied.is_missing() && !cells_match(&supplied, retained) {
                        return Err(ReplayError::InputConflict(
                            "the previous image contradicts its retained row".into(),
                        ));
                    }
                }
                if event.kind() == EventKind::Delete {
                    bag.remove(position, pk)?;
                    Ok((Some(old), None))
                } else {
                    let new = Arc::new(merge_image(event, db, RowKind::New, &old, arity)?);
                    bag.replace(position, Arc::clone(&new), pk, budget)?;
                    Ok((Some(old), Some(new)))
                }
            }
            EventKind::Truncate => Ok((None, None)),
        }
    }

    fn apply_row_change(
        &mut self,
        old: Option<&[Value<Postgres<V>>]>,
        new: Option<&[Value<Postgres<V>>]>,
    ) -> Result<(), ReplayError> {
        let plan = Arc::clone(&self.plan);
        match &plan.tier {
            Tier::ScalarFold { spec, widens } => {
                let widens = *widens;
                let old_match = match old {
                    Some(cells) => self.matches_where(cells)?,
                    None => false,
                };
                let new_match = match new {
                    Some(cells) => self.matches_where(cells)?,
                    None => false,
                };
                let acc = self
                    .fold
                    .as_mut()
                    .expect("the fold tier holds an accumulator");
                if let Some(cells) = old.filter(|_| old_match) {
                    apply_delta(cells, delta_spec(spec, widens), -1, acc)?;
                }
                if let Some(cells) = new.filter(|_| new_match) {
                    apply_delta(cells, delta_spec(spec, widens), 1, acc)?;
                }
                Ok(())
            }
            Tier::GroupedFold { .. } => {
                let old_match = match old {
                    Some(cells) => self.matches_where(cells)?,
                    None => false,
                };
                let new_match = match new {
                    Some(cells) => self.matches_where(cells)?,
                    None => false,
                };
                if let Some(cells) = old.filter(|_| old_match) {
                    self.group_apply(cells, -1)?;
                }
                if let Some(cells) = new.filter(|_| new_match) {
                    self.group_apply(cells, 1)?;
                }
                Ok(())
            }
            Tier::ScalarExtreme { kind, column } => {
                let (kind, column) = (*kind, *column);
                if let Some(cells) = old {
                    if self.matches_where(cells)? {
                        self.extreme_remove(kind, column, cells)?;
                    }
                }
                if let Some(cells) = new {
                    if self.matches_where(cells)? {
                        self.extreme_add(kind, column, cells)?;
                    }
                }
                Ok(())
            }
            Tier::GroupedExtreme {
                kind,
                column,
                groups,
                encoder,
                ..
            } => {
                let (kind, column) = (*kind, *column);
                if let Some(cells) = old {
                    if self.matches_where(cells)? {
                        self.extreme_group_remove(kind, groups, encoder, column, cells)?;
                    }
                }
                if let Some(cells) = new {
                    if self.matches_where(cells)? {
                        self.extreme_group_add(kind, groups, encoder, column, cells)?;
                    }
                }
                Ok(())
            }
            Tier::Rows { .. } => Ok(()),
        }
    }

    fn seed_folds(&mut self, db: &crate::PgDieselDatabase) -> Result<(), ReplayError> {
        if let Tier::ScalarFold { spec, .. } = &self.plan.tier {
            let rule = catalog_helpers::fold_rule::<V>(spec, db, self.plan.table);
            self.fold = Some(AggAccumulator::from_spec(spec, rule));
        }
        let rows = self.bags[0].rows.clone();
        for row in &rows {
            self.apply_row_change(None, Some(row))?;
        }
        Ok(())
    }

    fn recompute_answer(&mut self) -> Result<(), ReplayError> {
        self.answer = Arc::new(match &self.plan.tier {
            Tier::ScalarFold { .. } => ReplayAnswer::Scalar(ReplayValue::Folded(
                self.fold
                    .as_ref()
                    .expect("the fold tier holds an accumulator")
                    .value(),
            )),
            Tier::GroupedFold { having, .. } => {
                let mut rows = Vec::new();
                for (key, group) in &self.groups {
                    let passes = match having {
                        Some(check) => check.passes::<V>(group.rows, &group.acc).map_err(|_| {
                            ReplayError::Evaluation(
                                "the `HAVING` comparison exceeds native numeric range".into(),
                            )
                        })?,
                        None => true,
                    };
                    if passes {
                        rows.push((
                            GroupIdentity {
                                key: key.clone(),
                                values: group.values.clone(),
                            },
                            ReplayValue::Folded(group.acc.value()),
                        ));
                    }
                }
                ReplayAnswer::Grouped(rows)
            }
            Tier::Rows { .. } => self.recompute_rows_answer()?,
            Tier::ScalarExtreme { .. } => ReplayAnswer::Scalar(ReplayValue::Scalar(
                self.extreme.clone().unwrap_or(Value::Null),
            )),
            Tier::GroupedExtreme { having, .. } => {
                let mut rows = Vec::new();
                for (key, group) in &self.extreme_groups {
                    if self.extreme_group_visible(having.as_ref(), group)? {
                        rows.push((
                            GroupIdentity {
                                key: key.clone(),
                                values: group.values.clone(),
                            },
                            ReplayValue::Scalar(group.extreme.clone().unwrap_or(Value::Null)),
                        ));
                    }
                }
                ReplayAnswer::Grouped(rows)
            }
        });
        Ok(())
    }

    fn recompute_rows_answer(&self) -> Result<ReplayAnswer<V>, ReplayError> {
        let Tier::Rows { projection } = &self.plan.tier else {
            unreachable!("only a rows tier recomputes its answer by scan");
        };
        let mut vm = Vm::<Postgres<V>>::new();
        let mut multiplicity: HashMap<OwnedRow<V>, u64> = HashMap::new();
        for row in &self.bags[0].rows {
            let values = row.as_slice();
            if self.verdict(&mut vm, values)? != Tri::True {
                continue;
            }
            let columns = match projection {
                QueryProjection::Rows => None,
                QueryProjection::Columns { columns, .. } => Some(columns.as_slice()),
                _ => unreachable!("only a rows tier recomputes its answer by scan"),
            };
            *multiplicity
                .entry_ref(&RowView {
                    row: values,
                    columns,
                })
                .or_insert(0) += 1;
        }
        Ok(ReplayAnswer::Rows(
            multiplicity
                .into_iter()
                .map(|(row, count)| (row.0, count))
                .collect(),
        ))
    }

    /// The where verdict of one retained row image, with each term slot's
    /// truth read from the recomputed grants.
    fn verdict(
        &self,
        vm: &mut Vm<Postgres<V>>,
        cells: &[Value<Postgres<V>>],
    ) -> Result<Tri, ReplayError> {
        if self.plan.program.term_columns.is_empty() {
            return vm
                .eval(&self.plan.program, cells)
                .map(Possible::tri)
                .map_err(|error| ReplayError::Evaluation(format!("{error:?}")));
        }
        let mut truths = Vec::new();
        for (slot, columns) in self.plan.program.term_columns.iter().enumerate() {
            let mut key = Vec::with_capacity(columns.len());
            for column in columns {
                match TermLookup::of(cells[usize::from(*column)].clone()) {
                    TermLookup::Unknown => {
                        truths.push(Possible::ANY);
                        break;
                    }
                    TermLookup::Nobody => {
                        truths.push(Possible::of(Tri::False));
                        break;
                    }
                    TermLookup::Key(value) => key.push(value),
                }
            }
            if truths.len() <= slot {
                truths.push(Possible::of(if self.grants[slot].contains(&key) {
                    Tri::True
                } else {
                    Tri::False
                }));
            }
        }
        vm.eval_with_terms(&self.plan.program, cells, &truths, None)
            .map(Possible::tri)
            .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))
    }

    fn matches_where(&self, cells: &[Value<Postgres<V>>]) -> Result<bool, ReplayError> {
        let mut vm = Vm::<Postgres<V>>::new();
        Ok(self.verdict(&mut vm, cells)? == Tri::True)
    }

    fn better(
        context: ComparisonContext<'_, Postgres<V>>,
        kind: ScalarAggKind,
        cand: &Value<Postgres<V>>,
        cur: &Value<Postgres<V>>,
    ) -> Result<bool, ReplayError> {
        let predicate = match kind {
            ScalarAggKind::Min => core::cmp::Ordering::is_lt,
            ScalarAggKind::Max => core::cmp::Ordering::is_gt,
        };
        compare_ordered_values(context, cand, cur, predicate)
            .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))
            .map(|verdict| verdict == Tri::True)
    }

    fn extreme_remove(
        &mut self,
        kind: ScalarAggKind,
        column: ColumnId,
        cells: &[Value<Postgres<V>>],
    ) -> Result<(), ReplayError> {
        let cand = &cells[usize::from(column)];
        let Some(cur) = self.extreme.as_ref() else {
            return Ok(());
        };
        if cand.is_absent() {
            return Ok(());
        }
        let equal = values_equal(self.plan.comparison().equality(), cand, cur)
            .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))?;
        if !equal {
            return Ok(());
        }
        self.extreme = self.scan_extreme(kind, column)?;
        Ok(())
    }

    fn extreme_add(
        &mut self,
        kind: ScalarAggKind,
        column: ColumnId,
        cells: &[Value<Postgres<V>>],
    ) -> Result<(), ReplayError> {
        let cand = &cells[usize::from(column)];
        if cand.is_absent() {
            return Ok(());
        }
        let better = match self.extreme.as_ref() {
            None => true,
            Some(cur) => Self::better(self.plan.comparison().ordering(), kind, cand, cur)?,
        };
        if better {
            self.extreme = Some(cand.clone());
        }
        Ok(())
    }

    fn scan_extreme(
        &self,
        kind: ScalarAggKind,
        column: ColumnId,
    ) -> Result<Option<Value<Postgres<V>>>, ReplayError> {
        let mut vm = Vm::<Postgres<V>>::new();
        let mut best: Option<Value<Postgres<V>>> = None;
        for row in &self.bags[0].rows {
            let values = row.as_slice();
            if self.verdict(&mut vm, values)? != Tri::True {
                continue;
            }
            let cand = &values[usize::from(column)];
            if cand.is_absent() {
                continue;
            }
            let replace = match best.as_ref() {
                None => true,
                Some(cur) => Self::better(self.plan.comparison().ordering(), kind, cand, cur)?,
            };
            if replace {
                best = Some(cand.clone());
            }
        }
        Ok(best)
    }

    fn extreme_group_add(
        &mut self,
        kind: ScalarAggKind,
        groups: &[ColumnId],
        encoder: &GroupKeyEncoder<Postgres<V>>,
        column: ColumnId,
        cells: &[Value<Postgres<V>>],
    ) -> Result<(), ReplayError> {
        let group_values: Vec<Value<Postgres<V>>> = groups
            .iter()
            .map(|c| cells[usize::from(*c)].clone())
            .collect();
        let Some(key) = encoder.encode(&group_values) else {
            return Err(ReplayError::Evaluation(
                "the group key encoder refuses a retained row".into(),
            ));
        };
        if !self.extreme_groups.contains_key(&key) {
            self.extreme_groups.insert_mut(
                key.clone(),
                ExtremeGroupState {
                    values: group_values,
                    extreme: None,
                    rows: 0,
                },
            );
        }
        let entry = self
            .extreme_groups
            .get_mut(&key)
            .expect("the group was inserted");
        entry.rows += 1;
        let cand = &cells[usize::from(column)];
        if cand.is_absent() {
            return Ok(());
        }
        let better = match entry.extreme.as_ref() {
            None => true,
            Some(cur) => Self::better(self.plan.comparison().ordering(), kind, cand, cur)?,
        };
        if better {
            entry.extreme = Some(cand.clone());
        }
        Ok(())
    }

    fn extreme_group_remove(
        &mut self,
        kind: ScalarAggKind,
        groups: &[ColumnId],
        encoder: &GroupKeyEncoder<Postgres<V>>,
        column: ColumnId,
        cells: &[Value<Postgres<V>>],
    ) -> Result<(), ReplayError> {
        let group_values: Vec<Value<Postgres<V>>> = groups
            .iter()
            .map(|c| cells[usize::from(*c)].clone())
            .collect();
        let Some(key) = encoder.encode(&group_values) else {
            return Err(ReplayError::Evaluation(
                "the group key encoder refuses a retained row".into(),
            ));
        };
        let Some(entry) = self.extreme_groups.get_mut(&key) else {
            return Ok(());
        };
        let cand = &cells[usize::from(column)];
        let holds_extreme = match &entry.extreme {
            Some(cur) => {
                !cand.is_absent()
                    && values_equal(self.plan.comparison().equality(), cand, cur)
                        .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))?
            }
            None => false,
        };
        entry.rows -= 1;
        if entry.rows == 0 {
            self.extreme_groups.remove_mut(&key);
            return Ok(());
        }
        if holds_extreme {
            let _ = entry;
            let mut vm = Vm::<Postgres<V>>::new();
            let mut best: Option<Value<Postgres<V>>> = None;
            for row in &self.bags[0].rows {
                let values = row.as_slice();
                if self.verdict(&mut vm, values)? != Tri::True {
                    continue;
                }
                let row_values: Vec<Value<Postgres<V>>> = groups
                    .iter()
                    .map(|c| values[usize::from(*c)].clone())
                    .collect();
                let Some(row_key) = encoder.encode(&row_values) else {
                    continue;
                };
                if row_key != key {
                    continue;
                }
                let cand = &values[usize::from(column)];
                if cand.is_absent() {
                    continue;
                }
                let replace = match best.as_ref() {
                    None => true,
                    Some(cur) => Self::better(self.plan.comparison().ordering(), kind, cand, cur)?,
                };
                if replace {
                    best = Some(cand.clone());
                }
            }
            let entry = self
                .extreme_groups
                .get_mut(&key)
                .expect("the group remains populated");
            entry.extreme = best;
        }
        Ok(())
    }

    fn extreme_group_visible(
        &self,
        having: Option<&GroupedHavingCheck<V>>,
        group: &ExtremeGroupState<V>,
    ) -> Result<bool, ReplayError> {
        let Some(check) = having else {
            return Ok(true);
        };
        match check {
            GroupedHavingCheck::RowCount { op, threshold } => {
                Ok(op.admits(group.rows.cmp(threshold)))
            }
            GroupedHavingCheck::Extreme { op, threshold } => {
                let Some(extreme) = &group.extreme else {
                    return Ok(false);
                };
                Ok(compare_ordered_values(
                    self.plan.comparison().having(),
                    extreme,
                    threshold,
                    |ordering| op.admits(ordering),
                )
                .map_err(|error| ReplayError::Evaluation(format!("{error:?}")))?
                    == Tri::True)
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one exhaustive tier match validates native folds and retained candidates before publication"
    )]
    fn restore_state(
        &mut self,
        db: &crate::PgDieselDatabase,
        wire: Wire<'_, V>,
    ) -> Result<(), ReplayError> {
        let plan = Arc::clone(&self.plan);
        if wire.fold.is_some() != matches!(plan.tier, Tier::ScalarFold { .. })
            || (!wire.groups.is_empty() && !matches!(plan.tier, Tier::GroupedFold { .. }))
        {
            return Err(ReplayError::Restore(
                "the fold state does not match the compiled tier".into(),
            ));
        }
        if let Tier::ScalarFold { spec, .. } = &plan.tier {
            let snapshot = wire
                .fold
                .as_ref()
                .ok_or_else(|| ReplayError::Restore("the fold snapshot is missing".into()))?;
            let rule = catalog_helpers::fold_rule::<V>(spec, db, plan.table);
            self.fold = Some(
                AggAccumulator::from_snapshot(snapshot, spec, rule)
                    .map_err(|error| ReplayError::Restore(error.into()))?,
            );
        }
        if let Tier::GroupedFold {
            groups,
            spec,
            rule,
            encoder,
            ..
        } = &plan.tier
        {
            for group in wire.groups {
                let values = group.values.into_owned();
                let key = group.key.into_owned();
                if values.len() != groups.len()
                    || encoder.encode(&values).as_ref() != Some(&key)
                    || group.rows <= 0
                    || self.groups.contains_key(&key)
                {
                    return Err(ReplayError::Restore(
                        "invalid or duplicate fold group".into(),
                    ));
                }
                self.groups.insert_mut(
                    key,
                    GroupState {
                        values,
                        rows: group.rows,
                        acc: AggAccumulator::from_snapshot(&group.acc, spec, *rule)
                            .map_err(|error| ReplayError::Restore(error.into()))?,
                    },
                );
            }
        }
        match (&plan.tier, wire.state) {
            (Tier::Rows { .. }, WireState::Rows(rows)) => {
                let saved = ReplayAnswer::Rows(rows.into_owned());
                if let ReplayAnswer::Rows(rows) = &saved {
                    if rows.iter().any(|(_, count)| *count == 0) {
                        return Err(ReplayError::Restore(
                            "a projected row has zero multiplicity".into(),
                        ));
                    }
                }
                let answer = self.recompute_rows_answer()?;
                if !answers_match(&saved, &answer) {
                    return Err(ReplayError::Restore(
                        "the projected bag contradicts its inputs".into(),
                    ));
                }
                self.answer = Arc::new(answer);
                return Ok(());
            }
            (Tier::ScalarFold { .. } | Tier::GroupedFold { .. }, WireState::Empty) => {
                self.verify_fold_inputs()?;
            }
            (Tier::ScalarExtreme { kind, column }, WireState::ScalarExtreme(value)) => {
                self.extreme = value.into_owned();
                if !option_values_match(
                    self.extreme.as_ref(),
                    self.scan_extreme(*kind, *column)?.as_ref(),
                ) {
                    return Err(ReplayError::Restore(
                        "the extreme contradicts its retained candidates".into(),
                    ));
                }
            }
            (
                Tier::GroupedExtreme {
                    groups, encoder, ..
                },
                WireState::GroupedExtreme(saved),
            ) => {
                for group in saved {
                    let key = group.key.into_owned();
                    let values = group.values.into_owned();
                    if values.len() != groups.len()
                        || encoder.encode(&values).as_ref() != Some(&key)
                        || group.rows <= 0
                        || self.extreme_groups.contains_key(&key)
                    {
                        return Err(ReplayError::Restore(
                            "invalid or duplicate extreme group".into(),
                        ));
                    }
                    self.extreme_groups.insert_mut(
                        key,
                        ExtremeGroupState {
                            values,
                            extreme: group.extreme.into_owned(),
                            rows: group.rows,
                        },
                    );
                }
                let saved = self.extreme_groups.clone();
                self.extreme_groups = RedBlackTreeMap::new_sync();
                self.seed_folds(db)?;
                if saved.size() != self.extreme_groups.size() {
                    return Err(ReplayError::Restore(
                        "the extreme groups contradict their inputs".into(),
                    ));
                }
                for (key, group) in &saved {
                    let Some(actual) = self.extreme_groups.get(key) else {
                        return Err(ReplayError::Restore(
                            "an extreme group has no retained inputs".into(),
                        ));
                    };
                    if group.rows != actual.rows
                        || !option_values_match(group.extreme.as_ref(), actual.extreme.as_ref())
                    {
                        return Err(ReplayError::Restore(
                            "an extreme group contradicts its inputs".into(),
                        ));
                    }
                }
                self.extreme_groups = saved;
            }
            _ => {
                return Err(ReplayError::Restore(
                    "the result state does not match the compiled tier".into(),
                ))
            }
        }
        self.recompute_answer()
    }

    fn verify_fold_inputs(&self) -> Result<(), ReplayError> {
        let (spec, grouped) = match &self.plan.tier {
            Tier::ScalarFold { spec, .. } => (spec, None),
            Tier::GroupedFold {
                spec,
                groups,
                encoder,
                ..
            } => (spec, Some((groups, encoder))),
            _ => return Ok(()),
        };
        let mut counts = HashMap::<Vec<u8>, (i64, i64)>::new();
        let mut scalar = (0i64, 0i64);
        for row in &self.bags[0].rows {
            if !self.matches_where(row)? {
                continue;
            }
            let contributes = spec
                .column()
                .is_none_or(|column| !row[usize::from(column)].is_absent());
            let entry = if let Some((groups, encoder)) = grouped {
                let values: Vec<_> = groups
                    .iter()
                    .map(|column| row[usize::from(*column)].clone())
                    .collect();
                let key = encoder.encode(&values).ok_or_else(|| {
                    ReplayError::Restore("an input group cannot be encoded".into())
                })?;
                counts.entry(key).or_default()
            } else {
                &mut scalar
            };
            entry.0 += 1;
            entry.1 += i64::from(contributes);
        }
        if grouped.is_some() {
            if counts.len() != self.groups.size() {
                return Err(ReplayError::Restore(
                    "the fold groups contradict their inputs".into(),
                ));
            }
            for (key, (rows, contributions)) in counts {
                let Some(group) = self.groups.get(&key) else {
                    return Err(ReplayError::Restore(
                        "a retained fold group is missing".into(),
                    ));
                };
                if group.rows != rows || !group.acc.counts_match(rows, contributions) {
                    return Err(ReplayError::Restore(
                        "a fold group's counters contradict its inputs".into(),
                    ));
                }
            }
        } else if !self
            .fold
            .as_ref()
            .is_some_and(|acc| acc.counts_match(scalar.0, scalar.1))
        {
            return Err(ReplayError::Restore(
                "the fold counters contradict their inputs".into(),
            ));
        }
        Ok(())
    }

    fn group_apply(
        &mut self,
        cells: &[Value<Postgres<V>>],
        weight: i64,
    ) -> Result<(), ReplayError> {
        let plan = Arc::clone(&self.plan);
        let Tier::GroupedFold {
            groups,
            spec,
            rule,
            encoder,
            widens,
            ..
        } = &plan.tier
        else {
            unreachable!("only a grouped fold applies a group delta");
        };
        let widens = *widens;
        let group_values: Vec<Value<Postgres<V>>> = groups
            .iter()
            .map(|column| cells[usize::from(*column)].clone())
            .collect();
        let Some(key) = encoder.encode(&group_values) else {
            return Err(ReplayError::Evaluation(
                "the group key encoder refuses a retained row".into(),
            ));
        };
        if !self.groups.contains_key(&key) {
            if weight < 0 {
                return Err(ReplayError::InputConflict(
                    "the removed group is not retained".into(),
                ));
            }
            self.groups.insert_mut(
                key.clone(),
                GroupState {
                    values: group_values,
                    acc: AggAccumulator::from_spec(spec, *rule),
                    rows: 0,
                },
            );
        }
        let entry = self.groups.get_mut(&key).expect("the group was inserted");
        apply_delta(cells, delta_spec(spec, widens), weight, &mut entry.acc)?;
        entry.rows += weight;
        if entry.rows == 0 {
            self.groups.remove_mut(&key);
        }
        Ok(())
    }
}

fn read_complete<E2, V>(
    event: &E2,
    db: &crate::PgDieselDatabase,
    row: RowKind,
    arity: usize,
) -> Result<Vec<Value<Postgres<V>>>, ReplayError>
where
    E2: CdcEvent<Version = V>,
    V: PgVersion + 'static,
{
    let mut values = Vec::with_capacity(arity);
    for index in 0..arity {
        let column = u16::try_from(index)
            .map_err(|_| ReplayError::InvalidState("the table is wider than a column id".into()))?;
        let cell = event
            .value_at(db, row, column)
            .map_err(|error| ReplayError::IncompleteInput(error.to_string()))?;
        if cell.is_missing() {
            return Err(ReplayError::IncompleteInput(
                "a required cell is missing from the event image".into(),
            ));
        }
        values.push(cell);
    }
    Ok(values)
}

fn merge_image<E2, V>(
    event: &E2,
    db: &crate::PgDieselDatabase,
    row: RowKind,
    retained: &[Value<Postgres<V>>],
    arity: usize,
) -> Result<Vec<Value<Postgres<V>>>, ReplayError>
where
    E2: CdcEvent<Version = V>,
    V: PgVersion + 'static,
{
    (0..arity)
        .map(|index| {
            let column = u16::try_from(index).map_err(|_| {
                ReplayError::InvalidState("the table is wider than a column id".into())
            })?;
            match event
                .value_at(db, row, column)
                .map_err(|error| ReplayError::IncompleteInput(error.to_string()))?
            {
                Value::Missing => Ok(retained[index].clone()),
                cell => Ok(cell),
            }
        })
        .collect()
}

/// The primary key of `event`, each cell from the first of `images` that carries it.
fn pk_key<E2, V>(
    event: &E2,
    db: &crate::PgDieselDatabase,
    pk: &[ColumnId],
    images: &[RowKind],
) -> Result<Vec<Value<Postgres<V>>>, ReplayError>
where
    E2: CdcEvent<Version = V>,
    V: PgVersion + 'static,
{
    let mut key = Vec::with_capacity(pk.len());
    for column in pk {
        let mut cell = Value::Missing;
        for image in images {
            cell = event
                .value_at(db, *image, *column)
                .map_err(|error| ReplayError::IncompleteInput(error.to_string()))?;
            if !cell.is_missing() {
                break;
            }
        }
        if cell.is_missing() {
            return Err(ReplayError::IncompleteInput(
                "a primary-key cell is missing from the event".into(),
            ));
        }
        key.push(cell);
    }
    Ok(key)
}

/// The row an update replaced, its cells from the previous image and, where the new image
/// leaves a cell missing as unchanged, from `current`.
fn previous_image<E2, V>(
    event: &E2,
    db: &crate::PgDieselDatabase,
    current: &[Value<Postgres<V>>],
    arity: usize,
) -> Result<Vec<Value<Postgres<V>>>, ReplayError>
where
    E2: CdcEvent<Version = V>,
    V: PgVersion + 'static,
{
    (0..arity)
        .map(|index| {
            let column = u16::try_from(index).map_err(|_| {
                ReplayError::InvalidState("the table is wider than a column id".into())
            })?;
            let read = |row| {
                event
                    .value_at(db, row, column)
                    .map_err(|error| ReplayError::IncompleteInput(error.to_string()))
            };
            match read(RowKind::Old)? {
                Value::Missing if read(RowKind::New)?.is_missing() => Ok(current[index].clone()),
                Value::Missing => Err(ReplayError::IncompleteInput(
                    "a changed cell is missing from the previous image".into(),
                )),
                cell => Ok(cell),
            }
        })
        .collect()
}

fn no_pk_position<V: PgVersion + 'static>(
    bag: &VectorSync<CkRow<V>>,
    row: &[Value<Postgres<V>>],
) -> Option<usize> {
    bag.iter().position(|retained| rows_match(retained, row))
}
