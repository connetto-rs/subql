//! [`CdcEvent`] for pgoutput row changes.
//!
//! subql's Postgres CDC sources decode the wire with
//! [`pg_walstream::PgOutputDecoder`] into the ecosystem [`ChangeEvent`] and
//! yield each row change as a [`PgChangeEvent`], the change together with its
//! [`PgCommitPosition`]. This module is the subql-side view over it, which
//! resolves the change's table and column names to catalog ordinals and
//! decodes each cell against the catalog scalar kind on demand.
//!
//! [`ChangeEvent`] carries more than the row events subql dispatches
//! (transaction boundaries, relation definitions, streaming markers). The
//! sources reduce a raw stream to row events with [`PgOutputOrder`], which
//! reads the transaction frames to place each row, before handing anything
//! to the engine, so [`CdcEvent::kind`] is only ever called on an Insert,
//! Update, Delete, or Truncate.

use alloc::sync::Arc;
use alloc::vec::Vec;

#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
use pg_walstream::RelationColumn;
use pg_walstream::{ChangeEvent, ColumnValue, EventType, ReplicaIdentity, RowData};
use sql_traits::prelude::DatabaseLike;

#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
use super::pg_array::binary_array_elements;
use super::pg_array::text_array_cell;
use super::pg_format::PgCellFormat;
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
use super::pg_format::{ColumnPlan, PgRelationFormat};
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
use super::pg_type::binary_to_pg_value_by_kind;
use super::pg_type::text_to_pg_value_by_kind;
use super::resolve_table;
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
use super::transaction_order::{TransactionOrder, TransactionOrderError};
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
use super::PgSourceItem;
use crate::backend::{ArrayCell, Postgres, RowKind, Value};
use crate::catalog_helpers;
use crate::types::{ColumnId, EventKind, TableId};
use crate::wal::wire_event::{wire_cdc_event, WireEvent};
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
use crate::PgXid;
use crate::{PgCommitPosition, PgLsn};

/// A pgoutput row change and where it falls in commit order.
///
/// The change's own `lsn` is the position of its WAL record, which does not
/// follow commit order when transactions interleave. The checkpoint this
/// event carries is its [`PgCommitPosition`].
#[derive(Clone, Debug)]
pub struct PgChangeEvent {
    change: ChangeEvent,
    position: PgCommitPosition,
    /// The column plans of a binary stream's relation, `None` on a text stream.
    #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
    format: Option<Arc<PgRelationFormat>>,
}

impl PgChangeEvent {
    /// The row change `change` at `position`, from a text-format stream.
    ///
    /// `change` is an Insert, Update, Delete, or single-table Truncate. Any
    /// other variant is not a row event, and reading its kind panics.
    #[must_use]
    pub const fn new(change: ChangeEvent, position: PgCommitPosition) -> Self {
        Self {
            change,
            position,
            #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
            format: None,
        }
    }

    /// The row change `change` at `position`, read by `format`'s column plans.
    #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
    const fn on_binary_stream(
        change: ChangeEvent,
        position: PgCommitPosition,
        format: Arc<PgRelationFormat>,
    ) -> Self {
        Self {
            change,
            position,
            format: Some(format),
        }
    }

    /// The plan of column `name`, or `None` on a text stream.
    #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
    fn plan(&self, name: &str) -> Option<ColumnPlan> {
        self.format.as_ref().map(|format| format.column(name))
    }

    /// How column `name` is sent on this event's stream: `None` for text,
    /// or the type its binary cells read as.
    ///
    /// # Errors
    ///
    /// [`crate::ValueError::UnresolvedFormat`] when the stream does not
    /// know the column's format.
    #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
    fn binary_reader(&self, col: ColumnId, name: &str) -> Result<Option<u32>, crate::ValueError> {
        match self.plan(name) {
            None | Some(ColumnPlan::Text) => Ok(None),
            Some(ColumnPlan::Binary { reader_oid }) => Ok(Some(reader_oid)),
            Some(ColumnPlan::Unresolved { type_oid }) => Err(crate::ValueError::UnresolvedFormat {
                column: col,
                type_oid,
            }),
        }
    }

    /// The array cell `bytes`, in PostgreSQL's binary array format, carries,
    /// each element read by the type its header names and decoded as
    /// `element`, the column's declared element type.
    ///
    /// # Errors
    ///
    /// [`crate::ValueError::Array`] for bytes that are not such an array,
    /// [`crate::ValueError::UnresolvedFormat`] for an element type the stream
    /// does not know, and the error [`crate::backend::decode_cell`] gives for
    /// an element that is not a value of `element`.
    #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
    fn binary_array_cell(
        &self,
        col: ColumnId,
        element: crate::backend::ScalarKindOf<Postgres>,
        bytes: &[u8],
    ) -> Result<ArrayCell<Postgres>, crate::ValueError> {
        let elements = binary_array_elements(col, bytes)?;
        let plan = self
            .format
            .as_ref()
            .map_or(ColumnPlan::Unresolved { type_oid: None }, |format| {
                format.element(elements.element_oid())
            });
        let reader_oid = match plan {
            ColumnPlan::Binary { reader_oid } => reader_oid,
            // `array_send` raises on an element type without a send
            // function, so no binary array holds text elements.
            ColumnPlan::Text => return Err(crate::ValueError::Array { column: col }),
            ColumnPlan::Unresolved { type_oid } => {
                return Err(crate::ValueError::UnresolvedFormat {
                    column: col,
                    type_oid,
                })
            }
        };
        let mut values = Vec::with_capacity(elements.capacity());
        for item in elements {
            values.push(match item? {
                None => Value::Null,
                Some(item) => crate::backend::decode_cell(col, element, |builtin| {
                    binary_to_pg_value_by_kind(item, reader_oid, builtin)
                })?,
            });
        }
        Ok(ArrayCell::Elements(values))
    }

    /// Where the change falls in commit order.
    #[must_use]
    pub const fn position(&self) -> PgCommitPosition {
        self.position
    }

    /// The decoded change.
    #[must_use]
    pub const fn change(&self) -> &ChangeEvent {
        &self.change
    }

    /// The decoded change, without its position.
    #[must_use]
    pub fn into_change(self) -> ChangeEvent {
        self.change
    }
}

/// The DML or truncate kind of `event`, or `None` for the non-row events
/// (`Begin`, `Commit`, `Relation`, streaming and two-phase markers) that a
/// pg_walstream stream also carries.
const fn dml_kind(event: &ChangeEvent) -> Option<EventKind> {
    match event.event_type {
        EventType::Insert { .. } => Some(EventKind::Insert),
        EventType::Update { .. } => Some(EventKind::Update),
        EventType::Delete { .. } => Some(EventKind::Delete),
        EventType::Truncate { .. } => Some(EventKind::Truncate),
        _ => None,
    }
}

/// The commit a Postgres source yields after the last row of its transaction.
///
/// Acknowledging its [`position`](Self::position) moves the slot's
/// `confirmed_flush_lsn` to its [`end_lsn`](Self::end_lsn), and acknowledging
/// rows alone never moves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PgCommit {
    position: PgCommitPosition,
    end_lsn: PgLsn,
}

impl PgCommit {
    /// The commit at `position` whose record ends at `end_lsn`.
    #[must_use]
    pub const fn new(position: PgCommitPosition, end_lsn: PgLsn) -> Self {
        Self { position, end_lsn }
    }

    /// Where the commit falls in commit order, after every row of its
    /// transaction.
    #[must_use]
    pub const fn position(&self) -> PgCommitPosition {
        self.position
    }

    /// Where the commit record ends, the flush position acknowledging this
    /// commit releases the slot to.
    #[must_use]
    pub const fn end_lsn(&self) -> PgLsn {
        self.end_lsn
    }
}

/// The column of a table definition a pgoutput `Relation` message states.
///
/// `type_oid` is the server's type oid, which subql's catalog does not
/// resolve. `is_key` flags the columns the identity uses, which a consumer
/// that detects schema changes from the definition checks against its own
/// catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgRelationColumn {
    name: Arc<str>,
    type_oid: u32,
    type_modifier: i32,
    is_key: bool,
}

impl PgRelationColumn {
    /// The column `name` of the server type `type_oid`, a key when `is_key`.
    #[must_use]
    pub const fn new(name: Arc<str>, type_oid: u32, type_modifier: i32, is_key: bool) -> Self {
        Self {
            name,
            type_oid,
            type_modifier,
            is_key,
        }
    }

    /// The column's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The server's type oid of the column.
    #[must_use]
    pub const fn type_oid(&self) -> u32 {
        self.type_oid
    }

    /// The server's type modifier of the column, negative when the type
    /// carries none.
    #[must_use]
    pub const fn type_modifier(&self) -> i32 {
        self.type_modifier
    }

    /// Whether the column is part of the table's identity.
    #[must_use]
    pub const fn is_key(&self) -> bool {
        self.is_key
    }
}

/// A table definition a pgoutput `Relation` message states.
///
/// The server sends one for a table ahead of its first row change in a
/// session and again after the table's definition changes, so a consumer
/// holding an older schema detects a destructive change from it. `lsn` is
/// the message's WAL position, which the polling source dedups redelivered
/// messages on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgRelation {
    lsn: PgLsn,
    oid: u32,
    schema: Arc<str>,
    table: Arc<str>,
    replica_identity: ReplicaIdentity,
    columns: Vec<PgRelationColumn>,
}

impl PgRelation {
    /// The definition of `schema`.`table` under `oid`, stated at `lsn`.
    #[must_use]
    pub const fn new(
        lsn: PgLsn,
        oid: u32,
        schema: Arc<str>,
        table: Arc<str>,
        replica_identity: ReplicaIdentity,
        columns: Vec<PgRelationColumn>,
    ) -> Self {
        Self {
            lsn,
            oid,
            schema,
            table,
            replica_identity,
            columns,
        }
    }

    /// The message's WAL position.
    #[must_use]
    pub const fn lsn(&self) -> PgLsn {
        self.lsn
    }

    /// The table's server-side oid.
    #[must_use]
    pub const fn oid(&self) -> u32 {
        self.oid
    }

    /// The table's namespace.
    #[must_use]
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// The table's name.
    #[must_use]
    pub fn table(&self) -> &str {
        &self.table
    }

    /// The identity the server applies to the table's updates and deletes.
    #[must_use]
    pub const fn replica_identity(&self) -> ReplicaIdentity {
        self.replica_identity
    }

    /// The table's columns in definition order.
    #[must_use]
    pub fn columns(&self) -> &[PgRelationColumn] {
        &self.columns
    }
}

/// Delivered commits the slot still holds, and how far the consumer has
/// acknowledged.
///
/// The flush position moves only to the end of a transaction whose commit
/// the consumer acknowledged, since a flush past a transaction tells the
/// server the consumer holds all of it.
#[cfg(feature = "pg-streaming")]
pub struct ReleaseQueue {
    /// In commit order, so the releasable ones are a prefix.
    held: alloc::collections::VecDeque<PgCommit>,
    acknowledged: Option<PgCommitPosition>,
}

#[cfg(feature = "pg-streaming")]
impl ReleaseQueue {
    pub const fn new() -> Self {
        Self {
            held: alloc::collections::VecDeque::new(),
            acknowledged: None,
        }
    }

    /// Hold `commit`, delivered and not yet acknowledged.
    pub fn committed(&mut self, commit: PgCommit) {
        self.held.push_back(commit);
    }

    /// Record that the consumer applied every event up to `upto`.
    pub fn acknowledge(&mut self, upto: PgCommitPosition) {
        self.acknowledged = self.acknowledged.max(Some(upto));
    }

    /// Let go of every held commit the consumer acknowledged, returning the
    /// flush position that releases them, or `None` when there is none.
    pub fn release(&mut self) -> Option<PgLsn> {
        let acknowledged = self.acknowledged?;
        let released = self
            .held
            .iter()
            .take_while(|commit| commit.position <= acknowledged)
            .count();
        self.held
            .drain(..released)
            .next_back()
            .map(|commit| commit.end_lsn)
    }
}

/// Reduces a decoded pgoutput stream to the row events subql's engine
/// consumes, each at its [`PgCommitPosition`], and the commits that end
/// them.
///
/// Insert, Update, and Delete become one event each. A `Truncate` naming
/// several tables fans out into one single-table `Truncate` per table, since
/// a subql event is always about one table, and each takes its own ordinal.
/// A `Relation` message becomes a relation item at the place it decodes,
/// type, origin and logical messages yield nothing. Streaming and two-phase
/// messages are refused, since the sources decode protocol 1 without either.
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
pub struct PgOutputOrder {
    order: TransactionOrder<(PgLsn, PgXid)>,
    /// The column plans of a binary stream, `None` on a text stream.
    binary: Option<BinaryStream>,
}

/// What a binary stream knows about how each announced relation is sent.
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
struct BinaryStream {
    registry: Arc<super::pg_format::PgTypeRegistry>,
    relations: alloc::collections::BTreeMap<u32, Arc<PgRelationFormat>>,
    unannounced: Arc<PgRelationFormat>,
}

#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
impl PgOutputOrder {
    /// The order of a text-format stream.
    pub const fn new() -> Self {
        Self {
            order: TransactionOrder::new(),
            binary: None,
        }
    }

    /// The order of a stream that asked for `binary on`, whose types
    /// `registry` describes.
    pub fn binary(registry: super::pg_format::PgTypeRegistry) -> Self {
        let registry = Arc::new(registry);
        Self {
            order: TransactionOrder::new(),
            binary: Some(BinaryStream {
                unannounced: Arc::new(PgRelationFormat::unannounced(&registry)),
                registry,
                relations: alloc::collections::BTreeMap::new(),
            }),
        }
    }

    /// Drop the open transaction, keeping what the stream announced.
    #[cfg(feature = "pg-sqlite-emu")]
    pub const fn abandon_transaction(&mut self) {
        self.order = TransactionOrder::new();
    }

    /// `change` at `position`, carrying its relation's column plans on a
    /// binary stream.
    fn row(&self, change: ChangeEvent, position: PgCommitPosition) -> PgChangeEvent {
        let Some(stream) = &self.binary else {
            return PgChangeEvent::new(change, position);
        };
        let relation = match &change.event_type {
            EventType::Insert { relation_oid, .. }
            | EventType::Update { relation_oid, .. }
            | EventType::Delete { relation_oid, .. } => stream.relations.get(relation_oid),
            _ => None,
        };
        let format = Arc::clone(relation.unwrap_or(&stream.unannounced));
        PgChangeEvent::on_binary_stream(change, position, format)
    }

    /// Place `change`, appending the items it carries to `items`, and
    /// report the commit when `change` ends a transaction that carried rows.
    ///
    /// A `Relation` message becomes a [`SourceItem::Relation`] at the place
    /// it decodes, inside a transaction or outside one, since the server
    /// sends one ahead of a table's first row change.
    pub fn apply(
        &mut self,
        change: ChangeEvent,
        items: &mut impl Extend<PgRowItem>,
    ) -> Result<Option<PgCommit>, TransactionOrderError> {
        match &change.event_type {
            EventType::Insert { .. } | EventType::Update { .. } | EventType::Delete { .. } => {
                let ((commit, xid), ordinal) = self.order.next_row()?;
                items.extend([PgRowItem::Event(
                    self.row(change, PgCommitPosition::new(commit, xid, ordinal)),
                )]);
            }
            EventType::Truncate {
                tables,
                cascade,
                restart_identity,
            } => {
                for table in tables {
                    let ((commit, xid), ordinal) = self.order.next_row()?;
                    let single = ChangeEvent {
                        event_type: EventType::Truncate {
                            tables: vec![Arc::clone(table)],
                            cascade: *cascade,
                            restart_identity: *restart_identity,
                        },
                        lsn: change.lsn,
                        metadata: change.metadata.clone(),
                        xid: change.xid,
                    };
                    items.extend([PgRowItem::Event(PgChangeEvent::new(
                        single,
                        PgCommitPosition::new(commit, xid, ordinal),
                    ))]);
                }
            }
            EventType::Relation {
                relation_id,
                namespace,
                relation_name,
                replica_identity,
                columns,
            } => {
                if let Some(stream) = &mut self.binary {
                    let format = PgRelationFormat::plan(&stream.registry, columns);
                    stream.relations.insert(*relation_id, Arc::new(format));
                }
                items.extend([PgRowItem::Relation(relation_item(
                    PgLsn(change.lsn.value()),
                    *relation_id,
                    namespace,
                    relation_name,
                    *replica_identity,
                    columns,
                ))]);
            }
            EventType::Begin {
                transaction_id,
                final_lsn,
                ..
            } => {
                self.order
                    .begin((PgLsn(final_lsn.value()), PgXid(*transaction_id)))?;
            }
            EventType::Commit {
                commit_lsn,
                end_lsn,
                ..
            } => {
                let (began, placed) = self.order.commit()?;
                let (commit, xid) = began;
                let committed = PgLsn(commit_lsn.value());
                if committed != commit {
                    return Err(TransactionOrderError::CommitMismatch {
                        began: commit,
                        committed,
                    });
                }
                return Ok((placed > 0).then(|| {
                    PgCommit::new(
                        PgCommitPosition::at_commit(commit, xid),
                        PgLsn(end_lsn.value()),
                    )
                }));
            }

            EventType::Type { .. } | EventType::Origin { .. } | EventType::Message { .. } => {}
            EventType::StreamStart { .. }
            | EventType::StreamStop
            | EventType::StreamCommit { .. }
            | EventType::StreamAbort { .. }
            | EventType::BeginPrepare { .. }
            | EventType::Prepare { .. }
            | EventType::CommitPrepared { .. }
            | EventType::RollbackPrepared { .. }
            | EventType::StreamPrepare { .. } => {
                return Err(TransactionOrderError::UnexpectedMessage(
                    change.event_type_str().into(),
                ));
            }
        }
        Ok(None)
    }
}

/// The item a `Relation` message becomes, built from the fields the
/// `EventType::Relation` arm destructures.
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
fn relation_item(
    lsn: PgLsn,
    relation_id: u32,
    namespace: &Arc<str>,
    relation_name: &Arc<str>,
    replica_identity: ReplicaIdentity,
    columns: &[RelationColumn],
) -> PgRelation {
    PgRelation::new(
        lsn,
        relation_id,
        Arc::clone(namespace),
        Arc::clone(relation_name),
        replica_identity,
        columns
            .iter()
            .map(|column| {
                PgRelationColumn::new(
                    Arc::clone(&column.name),
                    column.type_id,
                    column.type_modifier,
                    column.is_key,
                )
            })
            .collect(),
    )
}

/// The items a decoded `pgoutput` stream appends to the caller's buffer, a
/// row event at its position or a table relation. Commits come back from
/// [`PgOutputOrder::apply`] instead, so a buffer of these holds no commit.
#[derive(Debug)]
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
#[expect(
    clippy::large_enum_variant,
    reason = "`Event` holds the decoder's row, which a box would allocate per item"
)]
pub enum PgRowItem {
    /// A row change, at the position it commits at.
    Event(PgChangeEvent),
    /// A table relation the server announced ahead of the table's rows.
    Relation(PgRelation),
}

#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
impl From<PgRowItem> for PgSourceItem {
    fn from(item: PgRowItem) -> Self {
        match item {
            PgRowItem::Event(event) => Self::Event(event),
            PgRowItem::Relation(relation) => Self::Relation(relation),
        }
    }
}

/// Resolve the observed table for `event` to a subql [`TableId`], or
/// `None` when the event carries no table (a non-row event) or the name is
/// not in `db`.
fn event_table_id<DB: DatabaseLike>(event: &ChangeEvent, db: &DB) -> Option<TableId> {
    match &event.event_type {
        EventType::Insert { schema, table, .. }
        | EventType::Update { schema, table, .. }
        | EventType::Delete { schema, table, .. } => {
            resolve_table::<crate::backend::Postgres, DB>(schema, table, db).ok()
        }
        EventType::Truncate { tables, .. } => {
            let full = tables.first()?.as_ref();
            let (schema, table) = full.rsplit_once('.').unwrap_or(("", full));
            resolve_table::<crate::backend::Postgres, DB>(schema, table, db).ok()
        }
        _ => None,
    }
}

/// The row image `row` selects for `event`, or `None` when the event does
/// not carry that image. Matches the pgoutput access rules: Insert exposes
/// its row as New and Pk, Delete its old row as Old and Pk, and Update its
/// new row as New and its old row as Old and Pk.
const fn image_for(event: &ChangeEvent, row: RowKind) -> Option<&RowData> {
    match (&event.event_type, row) {
        (EventType::Insert { data, .. }, RowKind::New | RowKind::Pk) => Some(data),
        (EventType::Delete { old_data, .. }, RowKind::Old | RowKind::Pk) => Some(old_data),
        (EventType::Update { new_data, .. }, RowKind::New) => Some(new_data),
        (EventType::Update { old_data, .. }, RowKind::Old | RowKind::Pk) => old_data.as_ref(),
        _ => None,
    }
}

/// Whether a `NULL` in column `name` of the `row` image of `event` is
/// padding rather than a value.
///
/// Postgres sends the old image of a table whose replica identity is not
/// `FULL` full width, its key columns followed by `NULL` in every other
/// column. Those `NULL`s say nothing about the row. A non-null cell there is
/// a real value, which a `DEFAULT` partitioned root sends for a `FULL`
/// partition under `publish_via_partition_root`.
fn is_padding(event: &ChangeEvent, row: RowKind, name: &str) -> bool {
    if row == RowKind::New {
        return false;
    }
    match &event.event_type {
        EventType::Update {
            replica_identity,
            key_columns,
            ..
        }
        | EventType::Delete {
            replica_identity,
            key_columns,
            ..
        } => {
            *replica_identity != ReplicaIdentity::Full
                && !key_columns.iter().any(|key| &**key == name)
        }
        _ => false,
    }
}

wire_cdc_event!(PgChangeEvent, Postgres, PgCommitPosition);

impl WireEvent for PgChangeEvent {
    type Backend = Postgres;
    type Checkpoint = PgCommitPosition;

    fn wire_kind(&self) -> EventKind {
        dml_kind(&self.change).expect(
            "CdcEvent::kind called on a non-row PgChangeEvent. Build one from an Insert, Update, Delete, or single-table Truncate",
        )
    }

    fn wire_table_id<DB: DatabaseLike>(&self, db: &DB) -> TableId {
        // Infallible in the trait, so an unresolved name yields the
        // `u32` sentinel, which the engine reports as an unknown table.
        event_table_id(&self.change, db).unwrap_or(TableId::MAX)
    }

    fn wire_checkpoint(&self) -> Option<Self::Checkpoint> {
        Some(self.position)
    }

    fn wire_pk_columns<DB: DatabaseLike>(&self, db: &DB, table_id: TableId) -> Vec<ColumnId> {
        match &self.change.event_type {
            EventType::Insert { .. } | EventType::Update { .. } | EventType::Delete { .. } => {
                catalog_helpers::primary_key_columns(db, table_id).unwrap_or_default()
            }
            _ => Vec::new(),
        }
    }

    fn wire_changed_columns<DB: DatabaseLike>(&self, db: &DB, table_id: TableId) -> Vec<ColumnId> {
        // Only a `FULL` old image carries the columns an update left alone.
        let EventType::Update {
            old_data: Some(old),
            new_data,
            replica_identity: ReplicaIdentity::Full,
            ..
        } = &self.change.event_type
        else {
            return Vec::new();
        };
        let Ok(arity) = catalog_helpers::table_arity(db, table_id) else {
            return Vec::new();
        };
        // An unchanged TOASTed value is not sent even under `FULL`.
        if old.len() != arity || new_data.len() != arity {
            return Vec::new();
        }
        super::changed_columns_by_name(db, table_id, arity, |name| {
            (old.get(name), new_data.get(name))
        })
    }

    fn wire_value_at<DB: DatabaseLike>(
        &self,
        db: &DB,
        table_id: TableId,
        row: RowKind,
        col: ColumnId,
    ) -> Result<Value<Postgres>, crate::ValueError> {
        if row == RowKind::Pk && !WireEvent::wire_pk_columns(self, db, table_id).contains(&col) {
            return Ok(Value::Missing);
        }
        let Some(image) = image_for(&self.change, row) else {
            return Ok(Value::Missing);
        };
        let Some(name) = catalog_helpers::column_name::<Postgres, DB>(db, table_id, col) else {
            return Ok(Value::Missing);
        };
        match image.get(&name) {
            // The wire did not carry the column, so the cell escalates to
            // re-execution.
            None => Ok(Value::Missing),
            Some(ColumnValue::Null) if is_padding(&self.change, row, &name) => Ok(Value::Missing),
            Some(ColumnValue::Null) => Ok(Value::Null),
            Some(ColumnValue::Text(bytes)) => {
                #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
                if self.binary_reader(col, &name)?.is_some() {
                    return Err(crate::ValueError::CellFormat {
                        column: col,
                        expected: PgCellFormat::Binary,
                    });
                }
                catalog_helpers::column_scalar_kind::<Postgres, DB>(db, table_id, col).map_or(
                    Ok(Value::Missing),
                    |kind| {
                        // Non-UTF-8 bytes fail before any kind is consulted,
                        // so they are reported against the kind the column
                        // declares, custom or not.
                        let Ok(text) = core::str::from_utf8(bytes) else {
                            return Err(kind.family().map_or_else(
                                || crate::ValueError::Custom {
                                    column: col,
                                    custom: alloc::format!("{kind:?}"),
                                },
                                |builtin| crate::ValueError::Builtin {
                                    column: col,
                                    kind: builtin,
                                },
                            ));
                        };
                        crate::backend::decode_cell(col, kind, |builtin| {
                            text_to_pg_value_by_kind(text, builtin)
                        })
                    },
                )
            }
            Some(ColumnValue::Binary(bytes)) => {
                #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
                if let Some(reader_oid) = self.binary_reader(col, &name)? {
                    return catalog_helpers::column_scalar_kind::<Postgres, DB>(db, table_id, col)
                        .map_or(Ok(Value::Missing), |kind| {
                            crate::backend::decode_cell(col, kind, |builtin| {
                                binary_to_pg_value_by_kind(bytes, reader_oid, builtin)
                            })
                        });
                }
                #[cfg(not(any(feature = "pg-streaming", feature = "pg-sqlite-emu")))]
                let _ = bytes;
                Err(crate::ValueError::CellFormat {
                    column: col,
                    expected: PgCellFormat::Text,
                })
            }
        }
    }

    fn wire_list_at<DB: DatabaseLike>(
        &self,
        db: &DB,
        table_id: TableId,
        row: RowKind,
        col: ColumnId,
    ) -> Result<ArrayCell<Postgres>, crate::ValueError> {
        if row == RowKind::Pk && !WireEvent::wire_pk_columns(self, db, table_id).contains(&col) {
            return Ok(ArrayCell::Missing);
        }
        let Some(image) = image_for(&self.change, row) else {
            return Ok(ArrayCell::Missing);
        };
        let Some(name) = catalog_helpers::column_name::<Postgres, DB>(db, table_id, col) else {
            return Ok(ArrayCell::Missing);
        };
        let Some(element) =
            catalog_helpers::column_array_element_kind::<Postgres, DB>(db, table_id, col)
        else {
            return Ok(ArrayCell::Missing);
        };
        match image.get(&name) {
            None => Ok(ArrayCell::Missing),
            Some(ColumnValue::Null) if is_padding(&self.change, row, &name) => {
                Ok(ArrayCell::Missing)
            }
            Some(ColumnValue::Null) => Ok(ArrayCell::Null),
            Some(ColumnValue::Text(bytes)) => {
                #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
                if self.binary_reader(col, &name)?.is_some() {
                    return Err(crate::ValueError::CellFormat {
                        column: col,
                        expected: PgCellFormat::Binary,
                    });
                }
                let text = core::str::from_utf8(bytes)
                    .map_err(|_| crate::ValueError::Array { column: col })?;
                text_array_cell(col, element, text)
            }
            Some(ColumnValue::Binary(bytes)) => {
                #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
                if self.binary_reader(col, &name)?.is_some() {
                    return self.binary_array_cell(col, element, bytes);
                }
                #[cfg(not(any(feature = "pg-streaming", feature = "pg-sqlite-emu")))]
                let _ = bytes;
                Err(crate::ValueError::CellFormat {
                    column: col,
                    expected: PgCellFormat::Text,
                })
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::backend::CdcEvent;
    use crate::visibility::transition::{transitions, Transition, TransitionError, Transitions};
    use crate::visibility::{RowView, RowWrite, Verdict, VisibilityPolicy};
    use crate::{PgLsn, PgXid};
    use core::convert::Infallible;
    use core::future::{ready, Future};
    use pg_walstream::Lsn;
    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::PostgreSqlDialect;

    fn orders() -> ParserDB {
        ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE orders (id INT PRIMARY KEY, customer INT, amount INT, status TEXT);",
        )
        .expect("parse DDL")
    }

    fn row(pairs: Vec<(&str, ColumnValue)>) -> RowData {
        RowData::from_pairs(pairs)
    }

    /// `change` as the first row of transaction 3, committing at `0x10`.
    fn at(change: ChangeEvent) -> PgChangeEvent {
        PgChangeEvent::new(change, PgCommitPosition::new(PgLsn(0x10), PgXid(3), 1))
    }

    #[test]
    fn insert_exposes_pk_and_typed_cells() {
        let db = orders();
        let ev = at(ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                data: row(vec![
                    ("id", ColumnValue::text("7")),
                    ("customer", ColumnValue::text("3")),
                    ("amount", ColumnValue::text("250")),
                    ("status", ColumnValue::text("paid")),
                ]),
            },
            lsn: Lsn::new(0x10),
            metadata: None,
            xid: None,
        });
        assert_eq!(ev.kind(), EventKind::Insert);
        assert_eq!(ev.pk_columns(&db), vec![0u16]);
        assert!(
            ev.changed_columns(&db).is_empty(),
            "insert has no old image so no changed columns arise"
        );
        assert_eq!(
            ev.checkpoint(),
            Some(PgCommitPosition::new(PgLsn(0x10), PgXid(3), 1)),
            "the checkpoint is the commit position, whatever the record position"
        );
        assert_eq!(ev.value_at(&db, RowKind::New, 0).unwrap(), Value::Int(7));
        assert_eq!(
            ev.value_at(&db, RowKind::New, 3).unwrap(),
            Value::String("paid".into())
        );
        assert_eq!(ev.value_at(&db, RowKind::Pk, 0).unwrap(), Value::Int(7));
        // Non-PK column read through Pk is Missing.
        assert_eq!(ev.value_at(&db, RowKind::Pk, 2).unwrap(), Value::Missing);
        // Insert carries no old image.
        assert_eq!(ev.value_at(&db, RowKind::Old, 0).unwrap(), Value::Missing);
    }

    /// pgoutput names a column by the spelling PostgreSQL stores, so a
    /// column the catalog declared unquoted in mixed case reads from its
    /// folded key.
    #[test]
    fn an_unquoted_mixed_case_column_reads_from_its_stored_spelling() {
        let db = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE orders (id INT PRIMARY KEY, Status TEXT);",
        )
        .expect("parse DDL");
        let ev = at(ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                data: row(vec![
                    ("id", ColumnValue::text("7")),
                    ("status", ColumnValue::text("paid")),
                ]),
            },
            lsn: Lsn::new(0x10),
            metadata: None,
            xid: None,
        });

        assert_eq!(
            ev.value_at(&db, RowKind::New, 1).unwrap(),
            Value::String("paid".into())
        );
    }

    #[test]
    fn update_full_identity_derives_changed_columns() {
        let db = orders();
        let ev = at(ChangeEvent {
            event_type: EventType::Update {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                old_data: Some(row(vec![
                    ("id", ColumnValue::text("7")),
                    ("customer", ColumnValue::text("3")),
                    ("amount", ColumnValue::text("100")),
                    ("status", ColumnValue::text("pending")),
                ])),
                new_data: row(vec![
                    ("id", ColumnValue::text("8")),
                    ("customer", ColumnValue::text("3")),
                    ("amount", ColumnValue::text("250")),
                    ("status", ColumnValue::text("paid")),
                ]),
                replica_identity: ReplicaIdentity::Full,
                key_columns: vec!["id".into()],
            },
            lsn: Lsn::new(0),
            metadata: None,
            xid: None,
        });
        assert_eq!(ev.kind(), EventKind::Update);
        assert_eq!(ev.pk_columns(&db), vec![0u16]);
        let mut changed = ev.changed_columns(&db);
        changed.sort_unstable();
        assert_eq!(changed, vec![0u16, 2u16, 3u16]);
        assert_eq!(ev.value_at(&db, RowKind::Old, 2).unwrap(), Value::Int(100));
        assert_eq!(ev.value_at(&db, RowKind::New, 2).unwrap(), Value::Int(250));
        let resolved = crate::backend::ResolvedEvent::new(&ev, &db);
        assert_eq!(
            resolved.value_at_known_pk(&db, 0).expect("old primary key"),
            Value::Int(7)
        );
    }

    /// Postgres sends a key-only old image full width, every non-key cell
    /// `NULL`, and pg_walstream decodes those cells to [`ColumnValue::Null`].
    fn padded_old_image(id: &str) -> RowData {
        row(vec![
            ("id", ColumnValue::text(id)),
            ("customer", ColumnValue::Null),
            ("amount", ColumnValue::Null),
            ("status", ColumnValue::Null),
        ])
    }

    fn delete(
        old_data: RowData,
        replica_identity: ReplicaIdentity,
        keys: &[&str],
    ) -> PgChangeEvent {
        at(ChangeEvent {
            event_type: EventType::Delete {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                old_data,
                replica_identity,
                key_columns: keys.iter().map(|&key| key.into()).collect(),
            },
            lsn: Lsn::new(0),
            metadata: None,
            xid: None,
        })
    }

    #[test]
    fn update_key_only_old_image_leaves_changed_empty() {
        let db = orders();
        let ev = at(ChangeEvent {
            event_type: EventType::Update {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                old_data: Some(padded_old_image("7")),
                // `SET id = 8, status = NULL` changed `status` to the value
                // its padding happens to spell.
                new_data: row(vec![
                    ("id", ColumnValue::text("8")),
                    ("customer", ColumnValue::text("3")),
                    ("amount", ColumnValue::text("250")),
                    ("status", ColumnValue::Null),
                ]),
                replica_identity: ReplicaIdentity::Default,
                key_columns: vec!["id".into()],
            },
            lsn: Lsn::new(0),
            metadata: None,
            xid: None,
        });
        assert!(
            ev.changed_columns(&db).is_empty(),
            "old image has only the key so non-key changes are indeterminate"
        );
        assert_eq!(ev.value_at(&db, RowKind::Old, 3).unwrap(), Value::Missing);
        // Pre-update PK identifies the row through the old image.
        assert_eq!(ev.value_at(&db, RowKind::Pk, 0).unwrap(), Value::Int(7));
    }

    #[test]
    fn delete_key_only_old_image_reads_padding_as_missing() {
        let db = orders();
        let ev = delete(padded_old_image("9"), ReplicaIdentity::Default, &["id"]);
        assert_eq!(ev.kind(), EventKind::Delete);
        assert_eq!(ev.pk_columns(&db), vec![0u16]);
        assert_eq!(ev.value_at(&db, RowKind::Old, 0).unwrap(), Value::Int(9));
        assert_eq!(ev.value_at(&db, RowKind::Pk, 0).unwrap(), Value::Int(9));
        for col in 1..=3 {
            assert_eq!(ev.value_at(&db, RowKind::Old, col).unwrap(), Value::Missing);
        }
        assert_eq!(ev.value_at(&db, RowKind::New, 0).unwrap(), Value::Missing);
    }

    /// Under `publish_via_partition_root` a `DEFAULT` root over a `FULL`
    /// partition sends key tuples carrying the whole old row. Its values are
    /// read, and a `NULL` among them cannot be told from padding.
    #[test]
    fn key_tuple_with_real_values_keeps_them() {
        let db = orders();
        let old = row(vec![
            ("id", ColumnValue::text("9")),
            ("customer", ColumnValue::text("3")),
            ("amount", ColumnValue::Null),
            ("status", ColumnValue::text("paid")),
        ]);
        let ev = delete(old, ReplicaIdentity::Default, &["id"]);
        assert_eq!(ev.value_at(&db, RowKind::Old, 1).unwrap(), Value::Int(3));
        assert_eq!(ev.value_at(&db, RowKind::Old, 2).unwrap(), Value::Missing);
        assert_eq!(
            ev.value_at(&db, RowKind::Old, 3).unwrap(),
            Value::String("paid".into())
        );
    }

    #[test]
    fn full_old_image_keeps_null() {
        let db = orders();
        let ev = delete(
            padded_old_image("9"),
            ReplicaIdentity::Full,
            &["id", "customer", "amount", "status"],
        );
        for col in 1..=3 {
            assert_eq!(ev.value_at(&db, RowKind::Old, col).unwrap(), Value::Null);
        }
    }

    /// Grants the row to the watcher its `customer` column names.
    struct CustomerPolicy;

    impl VisibilityPolicy for CustomerPolicy {
        type Watcher = i64;
        type Error = Infallible;
        type Backend = Postgres;

        fn may_see<R>(
            &self,
            row: &R,
            watchers: &[i64],
            verdicts: &mut [Verdict],
        ) -> impl Future<Output = Result<(), Infallible>> + Send
        where
            R: RowView<Backend = Postgres> + Sync + ?Sized,
        {
            let customer = row.value_at(1);
            for (watcher, verdict) in watchers.iter().zip(verdicts.iter_mut()) {
                if matches!(customer, Ok(Value::Int(id)) if id == *watcher) {
                    *verdict = Verdict::Allow;
                }
            }
            ready(Ok(()))
        }

        fn may_write<R>(
            &self,
            _write: RowWrite<'_, R>,
            _watcher: &i64,
        ) -> impl Future<Output = Result<Verdict, Infallible>> + Send
        where
            R: RowView<Backend = Postgres> + Sync + ?Sized,
        {
            ready(Ok(Verdict::Deny))
        }
    }

    /// What `ev` does to watcher 3's copy of the row.
    fn transitions_of(
        ev: &PgChangeEvent,
        db: &ParserDB,
    ) -> Result<Vec<Transition>, TransitionError<Infallible>> {
        let mut buffers = Transitions::new();
        crate::testing::block_on(transitions(&CustomerPolicy, ev, db, &[3], &mut buffers))?;
        Ok(buffers.get().to_vec())
    }

    #[test]
    fn key_only_delete_refuses_transitions() {
        let db = orders();
        let ev = delete(padded_old_image("9"), ReplicaIdentity::Default, &["id"]);
        assert_eq!(
            transitions_of(&ev, &db),
            Err(TransitionError::IncompletePreviousImage)
        );
    }

    #[test]
    fn key_tuple_with_real_values_is_judged() {
        let db = orders();
        let old = row(vec![
            ("id", ColumnValue::text("9")),
            ("customer", ColumnValue::text("3")),
            ("amount", ColumnValue::Null),
            ("status", ColumnValue::Null),
        ]);
        let ev = delete(old, ReplicaIdentity::Default, &["id"]);
        assert_eq!(transitions_of(&ev, &db), Ok(vec![Transition::Withdraw]));
    }

    fn team_members() -> ParserDB {
        ParserDB::parse(&PostgreSqlDialect {},
            "CREATE SCHEMA authz;
             CREATE TYPE authz.team_role AS ENUM ('member', 'admin');
             CREATE TABLE team_members (team_id INT, user_id INT, team_role authz.team_role NOT NULL, PRIMARY KEY (team_id, user_id));",
        )
        .expect("parse DDL")
    }

    /// A membership row of user 3 in team 9 holding `role`.
    fn membership(role: &str) -> RowData {
        row(vec![
            ("team_id", ColumnValue::text("9")),
            ("user_id", ColumnValue::text("3")),
            ("team_role", ColumnValue::text(role)),
        ])
    }

    /// An enumerated column is the only one outside the key, so its cell is
    /// what tells a complete previous image from a key-only one.
    #[test]
    fn a_full_image_whose_only_non_key_column_is_enumerated_is_judged() {
        let db = team_members();
        let keys = || vec!["team_id".into(), "user_id".into()];
        let update = at(ChangeEvent {
            event_type: EventType::Update {
                schema: "public".into(),
                table: "team_members".into(),
                relation_oid: 1,
                old_data: Some(membership("member")),
                new_data: membership("admin"),
                replica_identity: ReplicaIdentity::Full,
                key_columns: keys(),
            },
            lsn: Lsn::new(0),
            metadata: None,
            xid: None,
        });
        assert_eq!(
            update.value_at(&db, RowKind::Old, 2).unwrap(),
            Value::String("member".into())
        );
        assert_eq!(
            update.value_at(&db, RowKind::New, 2).unwrap(),
            Value::String("admin".into())
        );
        assert_eq!(transitions_of(&update, &db), Ok(vec![Transition::Deliver]));

        let delete = at(ChangeEvent {
            event_type: EventType::Delete {
                schema: "public".into(),
                table: "team_members".into(),
                relation_oid: 1,
                old_data: membership("admin"),
                replica_identity: ReplicaIdentity::Full,
                key_columns: keys(),
            },
            lsn: Lsn::new(0),
            metadata: None,
            xid: None,
        });
        assert_eq!(transitions_of(&delete, &db), Ok(vec![Transition::Withdraw]));
    }

    #[test]
    fn null_is_distinct_from_missing() {
        let db = orders();
        let ev = at(ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                data: row(vec![
                    ("id", ColumnValue::text("7")),
                    ("status", ColumnValue::Null),
                ]),
            },
            lsn: Lsn::new(0),
            metadata: None,
            xid: None,
        });
        // Present-but-NULL decodes to Null.
        assert_eq!(ev.value_at(&db, RowKind::New, 3).unwrap(), Value::Null);
        // Column the wire did not carry decodes to Missing.
        assert_eq!(ev.value_at(&db, RowKind::New, 1).unwrap(), Value::Missing);
    }

    #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
    mod order {
        use super::super::{PgChangeEvent, PgCommit, PgOutputOrder, PgRelationColumn, PgRowItem};
        use crate::wal::{PgSourceItem, SourceItem, TransactionOrderError};
        use crate::{PgCommitPosition, PgLsn, PgXid};
        use alloc::sync::Arc;
        use bytes::Bytes;
        use pg_walstream::{
            ChangeEvent, ColumnValue, Lsn, RelationColumn, ReplicaIdentity, RowData,
        };

        fn begin(xid: u32, commit: u64) -> ChangeEvent {
            ChangeEvent::begin(
                xid,
                Lsn::new(commit),
                chrono::DateTime::UNIX_EPOCH,
                Lsn::new(0),
            )
        }

        fn commit(commit: u64, end: u64) -> ChangeEvent {
            ChangeEvent::commit(
                chrono::DateTime::UNIX_EPOCH,
                Lsn::new(end),
                Lsn::new(commit),
                Lsn::new(end),
            )
        }

        /// An insert whose WAL record sits at `record`.
        fn insert(record: u64) -> ChangeEvent {
            ChangeEvent::insert(
                "public",
                "orders",
                1,
                RowData::from_pairs(vec![("id", ColumnValue::text("1"))]),
                Lsn::new(record),
            )
        }

        /// The relation that leads the table's rows, at its decode position.
        fn relation(lsn: u64) -> ChangeEvent {
            ChangeEvent::relation(
                1,
                "public",
                "orders",
                ReplicaIdentity::Default,
                vec![RelationColumn {
                    name: "id".into(),
                    type_id: 20,
                    type_modifier: -1,
                    is_key: true,
                }],
                Lsn::new(lsn),
            )
        }

        /// The truncate an event carries, `None` for every other event type.
        fn truncate_of(event: &PgChangeEvent) -> Option<(Vec<Arc<str>>, bool, bool)> {
            match &event.change().event_type {
                pg_walstream::EventType::Truncate {
                    tables,
                    cascade,
                    restart_identity,
                } => Some((tables.clone(), *cascade, *restart_identity)),
                _ => None,
            }
        }

        fn positions(
            order: &mut PgOutputOrder,
            changes: Vec<ChangeEvent>,
        ) -> Vec<PgCommitPosition> {
            let mut items: Vec<PgRowItem> = Vec::new();
            for change in changes {
                order.apply(change, &mut items).expect("frames in place");
            }
            items
                .into_iter()
                .filter_map(|item| match item {
                    PgRowItem::Event(event) => Some(event.position()),
                    // A relation states the table, not a row position.
                    PgRowItem::Relation(_) => None,
                })
                .collect()
        }

        /// T1, xid 3, writes at 1000 and commits at 1500, and T2, xid 4,
        /// writes at 1200 and commits at 1300, so T2 arrives first.
        #[test]
        fn an_older_transaction_committing_later_orders_later() {
            let mut order = PgOutputOrder::new();
            let placed = positions(
                &mut order,
                vec![
                    begin(4, 1300),
                    insert(1200),
                    commit(1300, 1310),
                    begin(3, 1500),
                    insert(1000),
                    insert(1100),
                    commit(1500, 1510),
                ],
            );
            assert_eq!(
                placed,
                vec![
                    PgCommitPosition::new(PgLsn(1300), PgXid(4), 1),
                    PgCommitPosition::new(PgLsn(1500), PgXid(3), 1),
                    PgCommitPosition::new(PgLsn(1500), PgXid(3), 2),
                ]
            );
        }

        #[test]
        fn a_commit_reports_its_position_after_its_rows_and_where_it_ends() {
            let mut order = PgOutputOrder::new();
            let mut items: Vec<PgRowItem> = Vec::new();
            // The server states the table's relation ahead of its first row,
            // and the row-position mapping below drops it.
            for change in [relation(900), begin(3, 1500), insert(1000), insert(1100)] {
                assert_eq!(order.apply(change, &mut items), Ok(None));
            }
            let commit = order
                .apply(commit(1500, 1510), &mut items)
                .expect("frames in place")
                .expect("a transaction with rows reports its commit");
            assert_eq!(
                commit,
                PgCommit::new(
                    PgCommitPosition::at_commit(PgLsn(1500), PgXid(3)),
                    PgLsn(1510)
                )
            );
            let ordinals: Vec<PgCommitPosition> = items
                .into_iter()
                .filter_map(|item| match item {
                    PgRowItem::Event(event) => Some(event.position()),
                    // A relation states the table, not a row position.
                    PgRowItem::Relation(_) => None,
                })
                .collect();
            assert!(ordinals
                .iter()
                .all(|position| *position < commit.position()));
        }

        #[test]
        fn a_transaction_without_rows_reports_no_commit() {
            let mut order = PgOutputOrder::new();
            let mut rows = Vec::new();
            order.apply(begin(5, 1600), &mut rows).unwrap();
            assert_eq!(order.apply(commit(1600, 1610), &mut rows), Ok(None));
        }

        #[test]
        fn a_truncate_of_several_tables_takes_an_ordinal_per_table() {
            let mut order = PgOutputOrder::new();
            let mut items: Vec<PgRowItem> = Vec::new();
            for change in [
                begin(5, 1500),
                ChangeEvent::truncate(
                    vec!["public.orders".into(), "public.items".into()],
                    true,
                    false,
                    Lsn::new(1000),
                ),
                insert(1100),
            ] {
                order.apply(change, &mut items).unwrap();
            }
            let events: Vec<PgChangeEvent> = items
                .into_iter()
                .filter_map(|item| match item {
                    PgRowItem::Event(event) => Some(event),
                    PgRowItem::Relation(_) => None,
                })
                .collect();
            let tables: Vec<_> = events
                .iter()
                .map(|event| truncate_of(event).expect("the fanout emits one truncate per table"))
                .take(2)
                .collect();
            assert_eq!(
                truncate_of(&events[2]),
                None,
                "the insert after the fanout keeps its own event type"
            );
            let orders: Arc<str> = "public.orders".into();
            let items: Arc<str> = "public.items".into();
            assert_eq!(
                tables,
                vec![(vec![orders], true, false), (vec![items], true, false)],
                "each table keeps the statement's CASCADE and RESTART IDENTITY"
            );
            let ordinals: Vec<u64> = events
                .iter()
                .map(|event| event.position().ordinal())
                .collect();
            assert_eq!(ordinals, vec![1, 2, 3]);
        }

        #[test]
        fn metadata_messages_carry_no_row_and_leave_the_frame_alone() {
            let mut order = PgOutputOrder::new();
            let origin = || ChangeEvent::origin(Lsn::new(1), "upstream", Lsn::new(0));
            let message =
                || ChangeEvent::message(0, Lsn::new(1), "prefix", Bytes::new(), Lsn::new(0));
            let placed = positions(
                &mut order,
                vec![
                    message(),
                    begin(6, 1500),
                    origin(),
                    insert(1000),
                    message(),
                    commit(1500, 1510),
                    origin(),
                ],
            );
            assert_eq!(
                placed,
                vec![PgCommitPosition::new(PgLsn(1500), PgXid(6), 1)]
            );
        }

        #[test]
        fn frames_out_of_place_are_refused() {
            let mut rows = Vec::new();
            assert_eq!(
                PgOutputOrder::new().apply(insert(1000), &mut rows),
                Err(TransactionOrderError::RowOutsideTransaction)
            );
            assert_eq!(
                PgOutputOrder::new().apply(commit(1500, 1510), &mut rows),
                Err(TransactionOrderError::CommitOutsideTransaction)
            );
            let mut nested = PgOutputOrder::new();
            nested.apply(begin(7, 1500), &mut rows).unwrap();
            assert_eq!(
                nested.apply(begin(8, 1600), &mut rows),
                Err(TransactionOrderError::NestedBegin)
            );
            let mut mismatched = PgOutputOrder::new();
            mismatched.apply(begin(9, 1500), &mut rows).unwrap();
            assert_eq!(
                mismatched.apply(commit(1600, 1610), &mut rows),
                Err(TransactionOrderError::CommitMismatch {
                    began: PgLsn(1500),
                    committed: PgLsn(1600),
                })
            );
            assert!(rows.is_empty());
        }

        #[test]
        fn streaming_and_two_phase_messages_are_refused() {
            let stop = ChangeEvent {
                event_type: pg_walstream::EventType::StreamStop,
                lsn: Lsn::new(0),
                metadata: None,
                xid: None,
            };
            let prepare = ChangeEvent::begin_prepare(
                1,
                Lsn::new(1500),
                Lsn::new(1510),
                chrono::DateTime::UNIX_EPOCH,
                "gid",
                Lsn::new(0),
            );
            for change in [stop, prepare] {
                let kind = change.event_type_str().to_owned();
                assert_eq!(
                    PgOutputOrder::new().apply(change, &mut Vec::new()),
                    Err(TransactionOrderError::UnexpectedMessage(kind))
                );
            }
        }

        /// A `Relation` message states the table's definition and takes the
        /// place the frame decodes at, ahead of the rows that follow it.
        #[test]
        fn a_relation_states_the_table_before_the_rows_that_follow_it() {
            let mut order = PgOutputOrder::new();
            let mut items: Vec<PgRowItem> = Vec::new();
            let relation_event = ChangeEvent::relation(
                1,
                "public",
                "orders",
                ReplicaIdentity::Default,
                vec![
                    RelationColumn {
                        name: "id".into(),
                        type_id: 20,
                        type_modifier: -1,
                        is_key: true,
                    },
                    RelationColumn {
                        name: "price".into(),
                        type_id: 701,
                        type_modifier: 22,
                        is_key: false,
                    },
                ],
                Lsn::new(1000),
            );
            for change in [
                relation_event,
                begin(3, 1500),
                insert(1000),
                commit(1500, 1510),
            ] {
                order.apply(change, &mut items).expect("frames in place");
            }
            let source_items: Vec<PgSourceItem> =
                items.into_iter().map(PgSourceItem::from).collect();
            let relations: Vec<_> = source_items
                .iter()
                .cloned()
                .filter_map(SourceItem::into_relation)
                .collect();
            let events: Vec<_> = source_items
                .iter()
                .cloned()
                .filter_map(SourceItem::into_event)
                .collect();
            assert!(
                matches!(source_items.first(), Some(PgSourceItem::Relation(_)))
                    && relations.len() == 1
                    && events.len() == 1,
                "the relation leads the rows, got {source_items:?}"
            );
            let relation = &relations[0];
            assert_eq!(relation.lsn(), PgLsn(1000));
            assert_eq!(relation.oid(), 1);
            assert_eq!(relation.schema(), "public");
            assert_eq!(relation.table(), "orders");
            assert_eq!(relation.replica_identity(), ReplicaIdentity::Default);
            let columns = relation.columns();
            let names: Vec<&str> = columns.iter().map(PgRelationColumn::name).collect();
            assert_eq!(names, alloc::vec!["id", "price"]);
            assert!(columns[0].is_key());
            assert!(!columns[1].is_key());
            // The server's type oids and modifiers ride the definition, which
            // a consumer holding an older schema diffs against its catalog.
            assert_eq!(columns[0].type_oid(), 20);
            assert_eq!(columns[0].type_modifier(), -1);
            assert_eq!(columns[1].type_oid(), 701);
            assert_eq!(columns[1].type_modifier(), 22);
            let row = &events[0];
            assert!(row.position() < PgCommitPosition::at_commit(PgLsn(1500), PgXid(3)));
        }

        /// A `Relation` outside any transaction still gets delivered, because
        /// real pgoutput sends it while the first row's transaction is still
        /// open.
        #[test]
        fn a_relation_outside_a_transaction_still_delivers() {
            let mut order = PgOutputOrder::new();
            let mut items: Vec<PgRowItem> = Vec::new();
            let change = ChangeEvent::relation(
                1,
                "public",
                "orders",
                ReplicaIdentity::Full,
                vec![RelationColumn {
                    name: "id".into(),
                    type_id: 20,
                    type_modifier: -1,
                    is_key: true,
                }],
                Lsn::new(1000),
            );
            order
                .apply(change, &mut items)
                .expect("a relation needs no transaction");
            let source_items: Vec<PgSourceItem> =
                items.into_iter().map(PgSourceItem::from).collect();
            let relations: Vec<_> = source_items
                .iter()
                .cloned()
                .filter_map(SourceItem::into_relation)
                .collect();
            assert_eq!(
                (source_items.len(), relations.len()),
                (1, 1),
                "the relation alone is delivered, got {source_items:?}"
            );
            assert_eq!(relations[0].replica_identity(), ReplicaIdentity::Full);
        }
    }

    #[cfg(feature = "pg-streaming")]
    mod release {
        use super::super::{PgCommit, ReleaseQueue};
        use crate::{PgCommitPosition, PgLsn, PgXid};

        /// The commit of transaction `xid` committing at `commit`, ending ten past it.
        fn commit(xid: u32, commit: u64) -> PgCommit {
            PgCommit::new(
                PgCommitPosition::at_commit(PgLsn(commit), PgXid(xid)),
                PgLsn(commit + 10),
            )
        }

        #[test]
        fn acknowledging_every_row_without_the_commit_releases_nothing() {
            let mut queue = ReleaseQueue::new();
            queue.committed(commit(3, 1300));
            queue.acknowledge(PgCommitPosition::new(PgLsn(1300), PgXid(3), 2));
            assert_eq!(queue.release(), None);
            queue.acknowledge(PgCommitPosition::at_commit(PgLsn(1300), PgXid(3)));
            assert_eq!(queue.release(), Some(PgLsn(1310)));
        }

        #[test]
        fn a_commit_is_released_with_every_commit_before_it_and_none_after() {
            let mut queue = ReleaseQueue::new();
            queue.committed(commit(3, 1300));
            queue.committed(commit(4, 1500));
            queue.committed(commit(5, 1700));
            queue.acknowledge(PgCommitPosition::new(PgLsn(1700), PgXid(5), 1));
            assert_eq!(queue.release(), Some(PgLsn(1510)), "T1 and T2 are whole");
            assert_eq!(queue.release(), None, "T3's commit is unacknowledged");
            queue.acknowledge(PgCommitPosition::at_commit(PgLsn(1700), PgXid(5)));
            assert_eq!(queue.release(), Some(PgLsn(1710)));
        }

        #[test]
        fn an_acknowledgement_ahead_of_the_commit_releases_it_when_it_arrives() {
            let mut queue = ReleaseQueue::new();
            queue.acknowledge(PgCommitPosition::at_commit(PgLsn(1500), PgXid(4)));
            assert_eq!(queue.release(), None);
            queue.committed(commit(4, 1500));
            assert_eq!(queue.release(), Some(PgLsn(1510)));
        }

        #[test]
        fn an_older_acknowledgement_never_takes_the_position_back() {
            let mut queue = ReleaseQueue::new();
            queue.acknowledge(PgCommitPosition::at_commit(PgLsn(1500), PgXid(4)));
            queue.acknowledge(PgCommitPosition::at_commit(PgLsn(1300), PgXid(3)));
            queue.committed(commit(4, 1500));
            assert_eq!(queue.release(), Some(PgLsn(1510)));
        }

        #[test]
        fn nothing_is_released_before_any_acknowledgement() {
            let mut queue = ReleaseQueue::new();
            queue.committed(commit(3, 1300));
            assert_eq!(queue.release(), None);
        }
    }
}

#[cfg(all(test, any(feature = "pg-streaming", feature = "pg-sqlite-emu")))]
#[allow(clippy::unwrap_used)]
mod binary_tests;
