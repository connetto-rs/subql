//! Outbound CDC emission: fold ecosystem CDC events into a
//! [`sqlite-diff-rs`](sqlite_diff_rs) patchset.
//!
//! This is the server-to-client half of the round trip. subql ingests
//! generic CDC and emits a [`PatchsetFormat`](sqlite_diff_rs::PatchsetFormat) patchset directed at the
//! subscribed SQLite clients, which apply it into their local replica.
//! The apply half (client-to-server) lives in [`crate::patchset`].
//!
//! # How it works
//!
//! `sqlite-diff-rs` exposes a schema-driven `digest` entry point:
//! `DiffSetBuilder::digest(event, schema, adapter)` folds one CDC event
//! into a builder, resolving the event's table through a
//! [`WireSchema`] and decoding each column payload through a
//! [`WireAdapter`]. The schema declares one
//! [`WireType`] per column, a source-independent semantic type that
//! selects the decoder. subql's catalog is [`ScalarFamily`]-based, and
//! [`scalar_kind_to_wire_type`] maps one to the other, so a single
//! [`WireCatalog`] over any [`DatabaseLike`] drives every wire source. A
//! decimal column with a declared scale is the one exception: it travels as
//! [`WireType::ScaledDecimal`], an integer count of minor units, which is how
//! a pg2sqlite replica stores a `NUMERIC(p,s)` column.
//!
//! # Scope
//!
//! Changesets carry old and new values for primary-key-changing updates.

#[cfg(feature = "pgoutput-emit")]
use crate::backend::Pg18;
use crate::backend::{PgVersion, Postgres};

use hashbrown::HashMap;
use sql_traits::prelude::{
    ColumnLike, DataTypeLike, DatabaseLike, EnumerationKind, TableLike, VectorKind,
};
#[cfg(feature = "pgoutput-emit")]
use sqlite_diff_rs::pg_walstream::{
    ChangeEvent, ConversionError as PgConversionError, EventType, PgBinaryStream, PgWalstream,
    RowData,
};
use sqlite_diff_rs::wire::ConversionError;
use sqlite_diff_rs::{
    ArrayElement, ColumnNames, DiffOps, DynTable, IndexableValues, Insert, IntervalPostgresDecoder,
    NamedColumns, PatchSet, PgBinary, PgBinaryColumn, SchemaWithPK, SimpleTable, TypeMap,
    Value as WireValue, WireAdapter, WireColumnTypes, WireKind, WireSchema, WireType,
};
#[cfg(feature = "pgoutput-emit")]
use sqlite_diff_rs::{ChangeSet, DiffFormat, DiffSetBuilder, Digestable, UuidBlob16Decoder};
#[cfg(feature = "pgoutput-emit")]
use std::sync::Arc;

use crate::backend::ScalarFamily;
use crate::catalog_helpers;
use crate::types::TableId;

#[cfg(feature = "pgoutput-emit")]
mod storage;
#[cfg(feature = "pgoutput-emit")]
pub use storage::{StorageEncoder, StorageError};

/// Map a subql catalog [`ScalarFamily`] to the source-independent
/// [`WireType`] that selects a decoder in `sqlite-diff-rs`'s `digest`.
///
/// The mapping is total: every `ScalarFamily` has a `WireType`.
#[must_use]
pub const fn scalar_kind_to_wire_type(kind: ScalarFamily) -> WireType {
    match kind {
        ScalarFamily::Bool => WireType::Bool,
        ScalarFamily::Int => WireType::Int,
        ScalarFamily::Float => WireType::Real,
        ScalarFamily::String => WireType::Text,
        ScalarFamily::Bytes => WireType::Bytes,
        ScalarFamily::Uuid => WireType::Uuid,
        ScalarFamily::Timestamp => WireType::Timestamp,
        ScalarFamily::TimestampTz => WireType::TimestampTz,
        ScalarFamily::Date => WireType::Date,
        ScalarFamily::Time => WireType::Time,
        ScalarFamily::Decimal => WireType::Decimal,
        ScalarFamily::Json => WireType::Json,
        ScalarFamily::Jsonb => WireType::Jsonb,
        ScalarFamily::Interval => WireType::Interval,
    }
}

/// One subql catalog table viewed as a `sqlite-diff-rs` schema entry.
///
/// Wraps [`SimpleTable`] for the name, column, and primary-key surface
/// and adds one [`WireType`] per column so `digest` selects a decoder
/// without any source-native type key. This is the table type a
/// [`WireCatalog`] resolves each CDC event against.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WireTable {
    inner: SimpleTable,
    wire_types: Vec<WireType>,
}

impl DynTable for WireTable {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn number_of_columns(&self) -> usize {
        self.inner.number_of_columns()
    }

    fn write_pk_flags(&self, buf: &mut [u8]) {
        self.inner.write_pk_flags(buf);
    }
}

impl SchemaWithPK for WireTable {
    fn number_of_primary_keys(&self) -> usize {
        self.inner.number_of_primary_keys()
    }

    fn primary_key_index(&self, col_idx: usize) -> Option<usize> {
        self.inner.primary_key_index(col_idx)
    }

    fn extract_pk<S: Clone, B: Clone>(
        &self,
        values: &impl IndexableValues<Text = S, Binary = B>,
    ) -> Vec<WireValue<S, B>> {
        self.inner.extract_pk(values)
    }
}

impl NamedColumns for WireTable {
    fn column_index(&self, column_name: &str) -> Option<usize> {
        self.inner.column_index(column_name)
    }

    fn column_affinity(&self, column_index: usize) -> Option<sqlite_diff_rs::Affinity> {
        self.inner.column_affinity(column_index)
    }

    fn rowid_alias(&self) -> Option<usize> {
        self.inner.rowid_alias()
    }
}

impl WireColumnTypes for WireTable {
    fn column_type(&self, column_index: usize) -> WireType {
        // The vector holds one entry per column, so an in-range index
        // always hits. The fallback only guards a caller that asks past
        // the column count, which the crate's `digest` never does.
        self.wire_types
            .get(column_index)
            .copied()
            .unwrap_or(WireType::Opaque)
    }
}

impl ColumnNames for WireTable {
    fn column_name(&self, index: usize) -> Option<&str> {
        self.inner.column_name(index)
    }
}

/// A subql catalog exposed as a `sqlite-diff-rs` [`WireSchema`].
///
/// Holds one owned [`WireTable`] per catalog table, grouped by the bare
/// name its engine stores and carrying the schema it stores, which are the
/// names that engine's change messages carry. Built once from a
/// [`DatabaseLike`] catalog and reused across a batch of events.
///
/// Lookup is source-qualified: when several tables share a bare name, the
/// event's source schema must name the declaring schema exactly, and an
/// unmatched qualifier refuses rather than guessing.
#[derive(Debug, Clone)]
pub struct WireCatalog {
    /// Bare table name to declaring schema and table, one entry per table.
    tables: HashMap<String, Vec<(Option<String>, WireTable)>>,
}

impl WireCatalog {
    /// Build a catalog over every table in `database`, naming each table,
    /// its schema and its columns as the PostgreSQL stores them.
    ///
    /// Columns whose declared SQL type does not map to a [`ScalarFamily`]
    /// travel as [`WireType::Opaque`], their type's text output, which a
    /// binary cell cannot be decoded into.
    ///
    /// # Errors
    /// [`CatalogError`](crate::CatalogError) when any table's metadata cannot
    /// be resolved: a catalog that cannot describe itself must not emit.
    pub fn from_database<V: PgVersion + 'static>(
        database: &crate::PgDieselDatabase,
    ) -> Result<Self, crate::CatalogError> {
        let mut tables: HashMap<String, Vec<(Option<String>, WireTable)>> = HashMap::new();
        for index in 0..database.number_of_tables() {
            let Ok(table_id) = TableId::try_from(index) else {
                break;
            };
            let schema = catalog_helpers::stored_table_name::<V>(database, table_id)?
                .schema
                .map(std::borrow::Cow::into_owned);
            let wire_table = build_wire_table::<V>(database, table_id)?;
            tables
                .entry(wire_table.name().to_string())
                .or_default()
                .push((schema, wire_table));
        }
        Ok(Self { tables })
    }

    /// Number of resolved tables.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tables.values().map(Vec::len).sum()
    }

    /// True when no table resolved.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }
}

impl WireSchema for WireCatalog {
    type Table = WireTable;

    fn get(&self, source_schema: Option<&str>, table_name: &str) -> Option<&WireTable> {
        let candidates = self.tables.get(table_name)?;
        let exact = candidates
            .iter()
            .find(|(schema, _)| schema.as_deref() == source_schema)
            .map(|(_, table)| table);
        if exact.is_some() {
            return exact;
        }
        // One candidate is unambiguous under any qualifier.
        match candidates.as_slice() {
            [(_, only)] => Some(only),
            _ => None,
        }
    }
}

/// The [`WireType`] `column` travels as, the form a pg2sqlite replica
/// stores it in, or `None` when no replica can hold it.
fn column_wire_type(
    database: &crate::PgDieselDatabase,
    column: &pg_diesel::model_metadata::PgColumn,
) -> Option<WireType> {
    let data_type = column.data_type(database);
    if let Some(element) = data_type.array_element(database) {
        return array_element(database, element).map(|element| WireType::Array { element });
    }
    if let Some(vector) = data_type.vector(database) {
        // sqlite-vec stores single-precision vectors only.
        return (vector.kind() == VectorKind::Vector).then(|| WireType::Vector {
            dimensions: vector.dimensions(),
        });
    }
    // A label travels as text in both pgoutput formats, `enum_send` writing
    // the label's own text.
    if data_type
        .enumeration(database)
        .is_some_and(|enumeration| enumeration.kind() == EnumerationKind::Enum)
    {
        return Some(WireType::Text);
    }
    data_type
        .scalar_family(database)
        .map(|family| match family {
            ScalarFamily::Decimal => catalog_helpers::minor_unit_scale(database, data_type)
                .map_or(WireType::Decimal, |scale| WireType::ScaledDecimal { scale }),
            other => scalar_kind_to_wire_type(other),
        })
}

/// The type an output of a subscription is stored as in the replica.
///
/// A [`WireType`], plus the one fact a `WireType` leaves out: whether a
/// `real` is held at PostgreSQL's single precision, which the encoder
/// needs to hand the decoder the value's own send form.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StorageType {
    wire_type: WireType,
    single_precision: bool,
}

impl StorageType {
    /// Stored as `wire_type`, a `real` at double precision.
    #[must_use]
    pub const fn new(wire_type: WireType) -> Self {
        Self {
            wire_type,
            single_precision: false,
        }
    }

    /// A `real` held at single precision, PostgreSQL's `real`/`float4`.
    #[must_use]
    pub const fn single_precision() -> Self {
        Self {
            wire_type: WireType::Real,
            single_precision: true,
        }
    }

    /// The type the replica stores the output as.
    #[must_use]
    pub const fn wire_type(self) -> WireType {
        self.wire_type
    }

    /// Whether the output is a `real` held at single precision.
    #[must_use]
    pub const fn is_single_precision(self) -> bool {
        self.single_precision
    }

    /// The SQLite storage class every non-NULL value of this type is stored
    /// in under [`pgoutput_adapter`] and [`pgbinary_adapter`], the class a
    /// `STRICT` column holding it declares.
    ///
    /// A NaN `real` is stored as NULL, which SQLite holds in any column that
    /// allows it.
    #[must_use]
    pub const fn storage_class(self) -> StorageClass {
        match self.wire_type {
            WireType::Bool | WireType::Int | WireType::ScaledDecimal { .. } => {
                StorageClass::Integer
            }
            WireType::Real => StorageClass::Real,
            WireType::Bytes | WireType::Uuid | WireType::Vector { .. } => StorageClass::Blob,
            // Text, decimal, temporal, interval, JSON, array and opaque types
            // are stored as text, and so is a type added to the
            // non-exhaustive `WireType` until its decoder is named here.
            _ => StorageClass::Text,
        }
    }
}

/// A SQLite storage class, as a `STRICT` table declares a column's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StorageClass {
    /// `INTEGER`.
    Integer,
    /// `REAL`.
    Real,
    /// `TEXT`.
    Text,
    /// `BLOB`.
    Blob,
}

/// Where a registration's outputs sit in its select list and the type each
/// is stored as.
///
/// Every row a registration delivers is in select order, so `outputs`
/// types them. An aggregate value arrives apart from its group's values,
/// and `groups` and `aggregate` place both in that same order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageLayout {
    pub(crate) outputs: Box<[Option<StorageType>]>,
    pub(crate) groups: Box<[Option<usize>]>,
    pub(crate) aggregate: Option<usize>,
}

impl StorageLayout {
    /// One entry per output column in select order, a wildcard expanded to
    /// its table's columns. A column reference takes its column's type and
    /// the maintained aggregate the type its value is held in. `None` is any
    /// other expression, which [`StorageEncoder`] stores by its value's
    /// family.
    #[must_use]
    pub fn outputs(&self) -> &[Option<StorageType>] {
        &self.outputs
    }

    /// For each value of a delivered group, in [`GroupIdentity::values`]
    /// order, its position in [`Self::outputs`], or `None` when the select
    /// list does not project it. Empty for a registration that delivers no
    /// aggregate values.
    ///
    /// [`GroupIdentity::values`]: crate::GroupIdentity::values
    #[must_use]
    pub fn groups(&self) -> &[Option<usize>] {
        &self.groups
    }

    /// The position in [`Self::outputs`] of the one aggregate whose value
    /// the registration delivers, or `None` when it delivers rows.
    #[must_use]
    pub const fn aggregate(&self) -> Option<usize> {
        self.aggregate
    }
}

/// The [`StorageType`] of column `column_id` of table `table_id`, the type
/// its rows travel as, or `None` when the catalog has no such column.
pub(crate) fn column_storage_type<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table_id: TableId,
    column_id: crate::ColumnId,
) -> Option<StorageType> {
    let table = database.table_by_id(usize::try_from(table_id).ok()?)?;
    let column = table
        .column_by_id(usize::from(column_id), database)
        .ok()??;
    Some(
        match column_wire_type(database, column).unwrap_or(WireType::Opaque) {
            WireType::Real
                if catalog_helpers::classify_scalar_kind::<Postgres<V>>(
                    &column.data_type(database).name(database),
                )
                .and_then(|kind| kind.declared_type())
                    == Some(crate::backend::DeclaredType::Float(
                        crate::backend::FloatWidth::Single,
                    )) =>
            {
                StorageType::single_precision()
            }
            wire_type => StorageType::new(wire_type),
        },
    )
}

/// The [`ArrayElement`] an array of `element` travels as, or `None` when the
/// element is BLOB-stored or minor units, which a JSON array cannot hold.
fn array_element(
    database: &crate::PgDieselDatabase,
    element: &pg_diesel::model_metadata::PgDataType,
) -> Option<ArrayElement> {
    if element.vector(database).is_some() {
        return None;
    }
    let Some(family) = element.scalar_family(database) else {
        return Some(ArrayElement::Text);
    };
    Some(match family {
        ScalarFamily::Bool => ArrayElement::Bool,
        ScalarFamily::Int => ArrayElement::Int,
        ScalarFamily::Float => ArrayElement::Real,
        ScalarFamily::Decimal => {
            if catalog_helpers::minor_unit_scale(database, element).is_some() {
                return None;
            }
            ArrayElement::Decimal
        }
        ScalarFamily::String => ArrayElement::Text,
        ScalarFamily::Bytes | ScalarFamily::Uuid => return None,
        ScalarFamily::Date => ArrayElement::Date,
        ScalarFamily::Time => ArrayElement::Time,
        ScalarFamily::Timestamp => ArrayElement::Timestamp,
        ScalarFamily::TimestampTz => ArrayElement::TimestampTz,
        ScalarFamily::Json => ArrayElement::Json,
        ScalarFamily::Jsonb => ArrayElement::Jsonb,
        ScalarFamily::Interval => ArrayElement::Interval,
    })
}

/// Build one [`WireTable`] for `table_id`, named as the PostgreSQL stores it.
fn build_wire_table<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table_id: TableId,
) -> Result<WireTable, crate::CatalogError> {
    let inner = catalog_helpers::simple_table::<V>(database, table_id)?;
    let wire_types = catalog_helpers::table_columns(database, table_id)?
        .map(|column| column_wire_type(database, column).unwrap_or(WireType::Opaque))
        .collect();
    Ok(WireTable { inner, wire_types })
}

/// Fold `events` into one diff set of format `F` over `database`, resolving
/// each event's table through a [`WireCatalog`] and decoding its columns
/// through `adapter`.
///
/// Resolve `database` into a [`WireCatalog`] named as the PostgreSQL stores
/// its tables, the one spelling of the catalog failure that every vehicle
/// below shares.
#[cfg(feature = "pgoutput-emit")]
fn wire_catalog<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
) -> Result<WireCatalog, ConversionError> {
    WireCatalog::from_database::<V>(database)
        .map_err(|e| ConversionError::TableNotFound(e.to_string()))
}

/// Rebuild `row` without the names `table` does not know, or `None` when
/// `row` names only columns `table` has. The check walks the row's own
/// names, so a row the catalog fully knows allocates nothing.
#[cfg(feature = "pgoutput-emit")]
fn project_row(row: &RowData, table: &WireTable) -> Option<RowData> {
    let unknown = row
        .iter()
        .any(|(name, _)| table.column_index(name).is_none());
    if !unknown {
        return None;
    }
    let mut projected = RowData::new();
    for (name, value) in row.iter() {
        if table.column_index(name).is_some() {
            projected.push(Arc::clone(name), value.clone());
        }
    }
    Some(projected)
}

/// Project a row event onto the columns of its table in `catalog`, returning
/// the rebuilt event when a row names a column the catalog's table lacks and
/// `None` when the event folds as is.
///
/// The fold is strict about columns its table lacks, which is the right
/// contract for the library. Projecting onto subql's own catalog is subql's
/// policy for a server built from an older schema whose database picked up a
/// column afterwards. A table the catalog lacks stays for the fold to
/// report, and destructive changes are not this path's concern, since
/// connetto detects them from the `Relation` item and refuses the table
/// first.
#[cfg(feature = "pgoutput-emit")]
fn project_event(event: &EventType, catalog: &WireCatalog) -> Option<EventType> {
    match event {
        EventType::Insert {
            schema,
            table,
            relation_oid,
            data,
        } => {
            let wire = catalog.get(Some(schema.as_ref()), table)?;
            let data = project_row(data, wire)?;
            Some(EventType::Insert {
                schema: Arc::clone(schema),
                table: Arc::clone(table),
                relation_oid: *relation_oid,
                data,
            })
        }
        EventType::Update {
            schema,
            table,
            relation_oid,
            old_data,
            new_data,
            replica_identity,
            key_columns,
        } => {
            let wire = catalog.get(Some(schema.as_ref()), table)?;
            let new_data = project_row(new_data, wire)?;
            let old_data = old_data.as_ref().and_then(|row| project_row(row, wire));
            Some(EventType::Update {
                schema: Arc::clone(schema),
                table: Arc::clone(table),
                relation_oid: *relation_oid,
                old_data,
                new_data,
                replica_identity: *replica_identity,
                key_columns: key_columns
                    .iter()
                    .filter(|name| wire.column_index(name).is_some())
                    .cloned()
                    .collect(),
            })
        }
        EventType::Delete {
            schema,
            table,
            relation_oid,
            old_data,
            replica_identity,
            key_columns,
        } => {
            let wire = catalog.get(Some(schema.as_ref()), table)?;
            let old_data = project_row(old_data, wire)?;
            Some(EventType::Delete {
                schema: Arc::clone(schema),
                table: Arc::clone(table),
                relation_oid: *relation_oid,
                old_data,
                replica_identity: *replica_identity,
                key_columns: key_columns
                    .iter()
                    .filter(|name| wire.column_index(name).is_some())
                    .cloned()
                    .collect(),
            })
        }
        _ => None,
    }
}

/// Fold a batch of pgoutput events over `catalog`, projecting each event's
/// rows onto the catalog's columns first, through `adapter`.
///
/// The pg builders project before folding because the fold is strict about
/// columns its table lacks. The common event, whose rows the catalog fully
/// knows, folds as is, and the projected event borrows from the batch-local
/// buffer until its digest, which one buffer serves.
#[cfg(feature = "pgoutput-emit")]
fn fold_pg_events<'a, F>(
    catalog: &WireCatalog,
    adapter: &impl WireAdapter<
        <EventType as Digestable<F, WireTable, String, Vec<u8>>>::Src,
        String,
        Vec<u8>,
    >,
    events: impl IntoIterator<Item = &'a EventType>,
) -> Result<DiffSetBuilder<F, WireTable, String, Vec<u8>>, ConversionError>
where
    F: DiffFormat<String, Vec<u8>>,
    EventType: Digestable<F, WireTable, String, Vec<u8>, Error = ConversionError>,
{
    let mut builder = DiffSetBuilder::<F, WireTable, String, Vec<u8>>::new();
    let mut cache: Vec<EventType> = Vec::new();
    for event in events {
        let event = project_event(event, catalog).map_or(event, |projected| {
            cache.push(projected);
            cache.last().expect("the projected event was just pushed")
        });
        builder = builder.digest(event, catalog, adapter)?;
    }
    Ok(builder)
}

/// The pgoutput decoder registry subql feeds to `digest`, for a stream in
/// either format.
///
/// Requires the `pgoutput-emit` feature. Each cell decodes through the
/// registry of its own format byte, a binary cell through
/// [`pgbinary_adapter`] and a text cell through a pgoutput registry that
/// overrides UUID to [`UuidBlob16Decoder`] and `interval` to
/// [`IntervalPostgresDecoder`] for the SQLite client's storage.
#[cfg(feature = "pgoutput-emit")]
#[must_use]
pub fn pgoutput_adapter() -> PgBinaryStream<String, Vec<u8>> {
    PgBinaryStream::new(
        pgbinary_adapter(),
        TypeMap::<PgWalstream, String, Vec<u8>>::defaults()
            .with(WireKind::Uuid, UuidBlob16Decoder)
            .with(WireKind::Interval, IntervalPostgresDecoder),
    )
}

/// Fold a batch of pgoutput `ChangeEvent`s into one [`PatchsetFormat`](sqlite_diff_rs::PatchsetFormat)
/// patchset builder over `database`.
///
/// `sqlite-diff-rs` implements the pg `Digestable` on
/// `pg_walstream::EventType`, so each event's `event_type` folds into the
/// builder over the same source-agnostic [`WireCatalog`]. Non-row events
/// (begin, commit, relation, and similar) digest to no-ops.
///
/// # Errors
///
/// Propagates the pg source `ConversionError` when an event names a table
/// or column absent from `database`, or a decoder rejects a payload.
#[cfg(feature = "pgoutput-emit")]
pub fn pgoutput_patchset_builder(
    database: &crate::PgDieselDatabase,
    events: &[ChangeEvent],
) -> Result<PatchSet<WireTable, String, Vec<u8>>, PgConversionError> {
    let catalog = wire_catalog::<Pg18>(database)?;
    fold_pg_events(
        &catalog,
        &pgoutput_adapter(),
        events.iter().map(|event| &event.event_type),
    )
}

/// Serialize [`pgoutput_patchset_builder`] to wire bytes.
///
/// # Errors
///
/// Propagates the pg source `ConversionError`.
#[cfg(feature = "pgoutput-emit")]
pub fn pgoutput_patchset(
    database: &crate::PgDieselDatabase,
    events: &[ChangeEvent],
) -> Result<Vec<u8>, PgConversionError> {
    Ok(pgoutput_patchset_builder(database, events)?.build())
}

/// Fold a batch of pgoutput `ChangeEvent`s into one [`ChangesetFormat`](sqlite_diff_rs::ChangesetFormat)
/// changeset builder over `database`, the changeset counterpart to
/// [`pgoutput_patchset_builder`].
///
/// A changeset records old and new values, so it can carry a
/// primary-key-changing UPDATE. The old values come from each event's old
/// tuple, so full fidelity needs `REPLICA IDENTITY FULL`.
///
/// # Errors
///
/// Propagates the pg source `ConversionError` when an event names a table
/// or column absent from `database`, or a decoder rejects a payload.
#[cfg(feature = "pgoutput-emit")]
pub fn pgoutput_changeset_builder(
    database: &crate::PgDieselDatabase,
    events: &[ChangeEvent],
) -> Result<ChangeSet<WireTable, String, Vec<u8>>, PgConversionError> {
    let catalog = wire_catalog::<Pg18>(database)?;
    fold_pg_events(
        &catalog,
        &pgoutput_adapter(),
        events.iter().map(|event| &event.event_type),
    )
}

/// Serialize [`pgoutput_changeset_builder`] to wire bytes.
///
/// # Errors
///
/// Propagates the pg source `ConversionError`.
#[cfg(feature = "pgoutput-emit")]
pub fn pgoutput_changeset(
    database: &crate::PgDieselDatabase,
    events: &[ChangeEvent],
) -> Result<Vec<u8>, PgConversionError> {
    Ok(pgoutput_changeset_builder(database, events)?.build())
}

/// The `PgBinary` decoder registry for snapshot reads.
///
/// The snapshot counterpart to [`pgoutput_adapter`]. The `PgBinary`
/// `defaults()` already map [`WireKind::Uuid`] to [`UuidBlob16Decoder`], so
/// only `interval` is overridden, to [`IntervalPostgresDecoder`]. Every
/// column then lowers byte-identically to the pgoutput CDC path.
#[must_use]
pub fn pgbinary_adapter() -> TypeMap<PgBinary, String, Vec<u8>> {
    TypeMap::defaults().with(WireKind::Interval, IntervalPostgresDecoder)
}

/// Encode Postgres binary result rows for `table` into an insert-patchset
/// builder, the snapshot counterpart to [`pgoutput_patchset_builder`].
///
/// `column_names` names the result columns in order. Each row in `rows`
/// carries one `Option<&[u8]>` per result column, the raw Postgres binary
/// bytes (or `None` for SQL NULL), aligned to `column_names`. Column order
/// and primary key come from the catalog, and each column's [`WireType`] is
/// the catalog's (a scaled decimal as [`WireType::ScaledDecimal`]), the
/// same source the pgoutput CDC path folds through, so the patchset is
/// byte-identical to that path for the same rows (a `uuid` lands as a
/// 16-byte blob). `column_names` are the names the server reports, which
/// are the names the PostgreSQL stores, and a catalog column absent from
/// them is stored as NULL.
///
/// A snapshot is a set of rows to insert with no old images, so this
/// assembles [`Insert`]s directly rather than using the `Digestable` fold
/// the CDC vehicles need for old-image-carrying ops.
///
/// # Errors
///
/// [`ConversionError::TableNotFound`] when `table` is not in the catalog,
/// [`ConversionError::UnsupportedType`] when a catalog column's declared
/// type has no [`ScalarFamily`], [`ConversionError::MissingColumns`] when a
/// row's width does not match `column_names`, and
/// [`ConversionError::Decode`] when a column's bytes do not decode for its
/// type.
pub fn pgbinary_patchset_builder<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table: &str,
    column_names: &[&str],
    rows: &[Vec<Option<&[u8]>>],
) -> Result<PatchSet<SimpleTable, String, Vec<u8>>, ConversionError> {
    let table_id = catalog_helpers::table_id::<Postgres<V>>(database, table)
        .ok_or_else(|| ConversionError::TableNotFound(table.to_string()))?;
    let simple = catalog_helpers::simple_table::<V>(database, table_id)
        .map_err(|e| ConversionError::TableNotFound(e.to_string()))?;

    // The same catalog columns the CDC path folds through, so the two encoders agree.
    let mut columns: Vec<(String, WireType)> = Vec::with_capacity(simple.number_of_columns());
    for column in catalog_helpers::table_columns(database, table_id)
        .map_err(|e| ConversionError::TableNotFound(e.to_string()))?
    {
        let name = catalog_helpers::stored_column_name::<V, _>(column).into_owned();
        let wire_type = column_wire_type(database, column)
            .ok_or_else(|| ConversionError::UnsupportedType(name.clone()))?;
        columns.push((name, wire_type));
    }

    // Map each catalog column name to its position in the result row.
    let mut positions: HashMap<&str, usize> = HashMap::with_capacity(column_names.len());
    for (idx, name) in column_names.iter().enumerate() {
        positions.insert(*name, idx);
    }

    let adapter = pgbinary_adapter();
    let mut builder = PatchSet::<SimpleTable, String, Vec<u8>>::new();
    for row in rows {
        if row.len() != column_names.len() {
            return Err(ConversionError::MissingColumns);
        }
        let mut insert = Insert::<SimpleTable, String, Vec<u8>>::from(simple.clone());
        for (ordinal, (name, wire_type)) in columns.iter().enumerate() {
            let raw = positions.get(name.as_str()).and_then(|&idx| row[idx]);
            let value = adapter.decode(PgBinaryColumn {
                column_name: name,
                wire_type: *wire_type,
                raw,
            })?;
            // `ordinal` is bounded by the catalog arity that sized the
            // insert, so `set` cannot report an out-of-bounds column.
            insert = insert
                .set(ordinal, value)
                .map_err(|_| ConversionError::MissingColumns)?;
        }
        builder = builder.insert(insert);
    }
    Ok(builder)
}

/// Encode Postgres binary result rows for `table` into an insert-patchset,
/// the snapshot counterpart to [`pgoutput_patchset`].
///
/// A thin wrapper over [`pgbinary_patchset_builder`] that serializes with
/// `build()`. An empty `rows` yields an empty patchset (zero bytes),
/// matching the CDC vehicles.
///
/// # Errors
///
/// Propagates [`ConversionError`], as [`pgbinary_patchset_builder`] does.
pub fn pgbinary_patchset<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table: &str,
    column_names: &[&str],
    rows: &[Vec<Option<&[u8]>>],
) -> Result<Vec<u8>, ConversionError> {
    Ok(pgbinary_patchset_builder::<V>(database, table, column_names, rows)?.build())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::backend::Pg18;
    #[cfg(feature = "pgoutput-emit")]
    use crate::backend::Postgres;
    use pg_diesel::PgDieselDatabase;
    #[cfg(feature = "pgoutput-emit")]
    use sqlite_diff_rs::{ChangesetFormat, PatchDelete, Update};
    use sqlite_diff_rs::{DiffSet, ParsedDiffSet, PatchsetFormat, PatchsetOp, TableSchema};

    /// The parsed patchset, typed for the patchset wire format.
    type PatchDiff = DiffSet<PatchsetFormat, TableSchema<String>, String, Vec<u8>>;

    /// Parse bytes as a patchset, asserting the patchset marker in the one
    /// match below. The panic arm is the assertion, reached when the bytes
    /// carry the changeset marker instead.
    fn parse_patchset(bytes: &[u8]) -> PatchDiff {
        let parsed = ParsedDiffSet::parse(bytes).unwrap();
        let ParsedDiffSet::Patchset(diff) = parsed else {
            panic!("expected the SQLite patchset marker, got a changeset");
        };
        diff
    }

    fn orders_uuid_db() -> PgDieselDatabase {
        crate::testdb::database("CREATE TABLE Orders (ID UUID PRIMARY KEY, Quantity BIGINT);")
    }

    fn only_insert_values(bytes: &[u8]) -> Vec<WireValue<String, Vec<u8>>> {
        let diff = parse_patchset(bytes);
        let ops: Vec<_> = diff.iter().collect();
        assert_eq!(ops.len(), 1);
        let PatchsetOp::Insert { values, .. } = &ops[0] else {
            panic!("expected an insert op, got {:?}", ops[0]);
        };
        values.to_vec()
    }

    /// `enum_send` writes a label's text, so the snapshot stores an
    /// enumerated cell as that label.
    #[test]
    fn pgbinary_patchset_stores_an_enumerated_cell_as_its_label() {
        let db = crate::testdb::database_in(
            "CREATE SCHEMA authz;
             CREATE TYPE authz.team_role AS ENUM ('member', 'admin');
             CREATE TABLE team_members (id BIGINT PRIMARY KEY, team_role authz.team_role NOT NULL);",
            &["public", "authz"],
        );
        let id = 7i64.to_be_bytes();
        let rows = vec![vec![Some(id.as_slice()), Some(b"admin".as_slice())]];
        let bytes =
            pgbinary_patchset::<Pg18>(&db, "team_members", &["id", "team_role"], &rows).unwrap();
        assert_eq!(
            only_insert_values(&bytes),
            vec![WireValue::Integer(7), WireValue::Text("admin".into())]
        );
    }

    /// The subql-level guard against the snapshot and CDC encoders drifting:
    /// the same logical uuid lands as the same 16-byte blob whether it
    /// arrives as raw binary (snapshot) or as pgoutput text (CDC).
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn pgbinary_and_pgoutput_agree_on_uuid_blob() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, RowData};

        let db = orders_uuid_db();
        let uuid_bytes: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        let uuid_str = "00010203-0405-0607-0809-0a0b0c0d0e0f";

        // Snapshot path: raw 16 binary bytes.
        let qty = 7i64.to_be_bytes();
        let rows = vec![vec![Some(uuid_bytes.as_slice()), Some(qty.as_slice())]];
        let binary_bytes =
            pgbinary_patchset::<Pg18>(&db, "orders", &["id", "quantity"], &rows).unwrap();

        // CDC path: the same uuid as pgoutput text.
        let ev = ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text(uuid_str)),
                    ("quantity", ColumnValue::text("7")),
                ]),
            },
            lsn: Lsn::new(1),
            metadata: None,
            xid: None,
        };
        let cdc_bytes = pgoutput_patchset(&db, core::slice::from_ref(&ev)).unwrap();

        assert_eq!(
            only_insert_values(&binary_bytes),
            only_insert_values(&cdc_bytes),
        );
        assert_eq!(
            only_insert_values(&binary_bytes),
            vec![WireValue::Blob(uuid_bytes.to_vec()), WireValue::Integer(7)]
        );
    }

    /// A `timestamptz` lands as the same canonical UTC text whether it
    /// arrives as binary microseconds (snapshot) or as pgoutput text in the
    /// server's session time zone (CDC).
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn pgbinary_and_pgoutput_agree_on_timestamptz_text() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, RowData};

        let db = crate::testdb::database(
            "CREATE TABLE orders (id UUID PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL);",
        );
        let uuid_bytes: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        let uuid_str = "00010203-0405-0607-0809-0a0b0c0d0e0f";

        let pg_epoch = chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let instant = chrono::NaiveDate::from_ymd_opt(2026, 9, 23)
            .unwrap()
            .and_hms_micro_opt(13, 42, 7, 957_522)
            .unwrap()
            .and_utc();
        let micros = (instant - pg_epoch)
            .num_microseconds()
            .unwrap()
            .to_be_bytes();
        let rows = vec![vec![Some(uuid_bytes.as_slice()), Some(micros.as_slice())]];
        let binary_bytes =
            pgbinary_patchset::<Pg18>(&db, "orders", &["id", "created_at"], &rows).unwrap();

        let ev = ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text(uuid_str)),
                    (
                        "created_at",
                        ColumnValue::text("2026-09-23 15:42:07.957522+02"),
                    ),
                ]),
            },
            lsn: Lsn::new(1),
            metadata: None,
            xid: None,
        };
        let cdc_bytes = pgoutput_patchset(&db, core::slice::from_ref(&ev)).unwrap();

        assert_eq!(binary_bytes, cdc_bytes);
        assert_eq!(
            only_insert_values(&binary_bytes)[1],
            WireValue::Text("2026-09-23 13:42:07.957522+00:00".into())
        );
    }

    /// Snapshots and `pgoutput` emit scaled numerics as integer minor units.
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn a_scaled_numeric_travels_as_minor_units_on_every_path() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, RowData};

        // An amount as PostgreSQL binary `numeric` (ndigits, weight, sign,
        // dscale, then base-10000 digits) and as its text output, `None` for
        // NULL.
        type Amount = Option<(&'static [u8], &'static str)>;

        let db = crate::testdb::database(
            "CREATE TABLE amounts (id INT PRIMARY KEY, amount NUMERIC(10,2));",
        );
        let amounts: [(i32, Amount); 5] = [
            (
                1,
                Some((&[0, 1, 0xff, 0xff, 0, 0, 0, 2, 0x05, 0x78], "0.14")),
            ),
            (
                2,
                Some((&[0, 2, 0, 0, 0, 0, 0, 2, 0, 12, 0x13, 0x88], "12.50")),
            ),
            (3, Some((&[0, 1, 0, 0, 0, 0, 0, 2, 0, 7], "7.00"))),
            (
                4,
                Some((&[0, 2, 0, 0, 0x40, 0, 0, 2, 0, 3, 0x13, 0x88], "-3.50")),
            ),
            (5, None),
        ];

        let ids: Vec<[u8; 4]> = amounts.iter().map(|(id, _)| id.to_be_bytes()).collect();
        let rows: Vec<Vec<Option<&[u8]>>> = amounts
            .iter()
            .zip(&ids)
            .map(|((_, amount), id)| vec![Some(id.as_slice()), amount.map(|(raw, _)| raw)])
            .collect();
        let snapshot = pgbinary_patchset::<Pg18>(&db, "amounts", &["id", "amount"], &rows).unwrap();

        let events: Vec<ChangeEvent> = amounts
            .iter()
            .map(|(id, amount)| ChangeEvent {
                event_type: EventType::Insert {
                    schema: "public".into(),
                    table: "amounts".into(),
                    relation_oid: 1,
                    data: RowData::from_pairs(vec![
                        ("id", ColumnValue::text(&id.to_string())),
                        (
                            "amount",
                            amount.map_or(ColumnValue::Null, |(_, text)| ColumnValue::text(text)),
                        ),
                    ]),
                },
                lsn: Lsn::new(1),
                metadata: None,
                xid: None,
            })
            .collect();
        let pgoutput = pgoutput_patchset(&db, &events).unwrap();

        assert_eq!(snapshot, pgoutput, "the snapshot and pgoutput agree");
        let table = catalog_helpers::simple_table::<Pg18>(
            &db,
            catalog_helpers::table_id::<Postgres>(&db, "amounts").unwrap(),
        )
        .unwrap();
        let expected = [
            (1, WireValue::Integer(14)),
            (2, WireValue::Integer(1250)),
            (3, WireValue::Integer(700)),
            (4, WireValue::Integer(-350)),
            (5, WireValue::Null),
        ]
        .into_iter()
        .fold(
            PatchSet::<SimpleTable, String, Vec<u8>>::new(),
            |builder, (id, amount)| {
                builder.insert(
                    Insert::from(table.clone())
                        .set(0, id)
                        .unwrap()
                        .set(1, amount)
                        .unwrap(),
                )
            },
        );
        assert_eq!(snapshot, expected.build());
    }

    /// Snapshots and `pgoutput` share array, vector and interval replica formats.
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn arrays_vectors_and_intervals_agree_on_every_path() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, RowData};

        let db = crate::testdb::database(
            "CREATE EXTENSION vector; \
             CREATE TABLE things (id INT PRIMARY KEY, tags INT[], emb vector(3), span INTERVAL);",
        );

        let id = 1_i32.to_be_bytes();
        // `array_send` of `{1,2}`: ndim, has-null flag, element OID 23,
        // then the dimension's length and lower bound, then each element.
        let tags: Vec<u8> = [1_i32, 0, 23, 2, 1, 4, 1, 4, 2]
            .iter()
            .flat_map(|word| word.to_be_bytes())
            .collect();
        // pgvector's `vector_send` of `[1,2,3]`: dimension and an unused
        // word as `u16`, then each element as a big-endian `f32`.
        let emb: Vec<u8> = [3_u16, 0]
            .iter()
            .flat_map(|word| word.to_be_bytes())
            .chain([1.0_f32, 2.0, 3.0].iter().flat_map(|x| x.to_be_bytes()))
            .collect();
        // `interval_send` of 15 minutes: microseconds, days, months.
        let span: Vec<u8> = 900_000_000_i64
            .to_be_bytes()
            .into_iter()
            .chain(0_i32.to_be_bytes())
            .chain(0_i32.to_be_bytes())
            .collect();
        let rows = vec![vec![
            Some(id.as_slice()),
            Some(tags.as_slice()),
            Some(emb.as_slice()),
            Some(span.as_slice()),
        ]];
        let snapshot =
            pgbinary_patchset::<Pg18>(&db, "things", &["id", "tags", "emb", "span"], &rows)
                .unwrap();

        let event = ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "things".into(),
                relation_oid: 1,
                data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text("1")),
                    ("tags", ColumnValue::text("{1,2}")),
                    ("emb", ColumnValue::text("[1,2,3]")),
                    ("span", ColumnValue::text("00:15:00")),
                ]),
            },
            lsn: Lsn::new(1),
            metadata: None,
            xid: None,
        };
        let pgoutput = pgoutput_patchset(&db, core::slice::from_ref(&event)).unwrap();

        assert_eq!(snapshot, pgoutput, "the snapshot and pgoutput agree");
        let blob: Vec<u8> = [1.0_f32, 2.0, 3.0]
            .iter()
            .flat_map(|x| x.to_le_bytes())
            .collect();
        assert_eq!(
            only_insert_values(&snapshot),
            vec![
                WireValue::Integer(1),
                WireValue::Text("[1,2]".into()),
                WireValue::Blob(blob),
                WireValue::Text("00:15:00".into()),
            ]
        );
    }

    #[test]
    fn pgbinary_absent_column_stored_as_null() {
        let db = orders_uuid_db();
        let uuid_bytes: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        // The result projects only `id`; `quantity` is absent, so the
        // catalog stores it as NULL.
        let rows = vec![vec![Some(uuid_bytes.as_slice())]];
        let bytes = pgbinary_patchset::<Pg18>(&db, "orders", &["id"], &rows).unwrap();
        assert_eq!(
            only_insert_values(&bytes),
            vec![WireValue::Blob(uuid_bytes.to_vec()), WireValue::Null]
        );
    }

    #[test]
    fn pgbinary_row_width_mismatch_is_missing_columns() {
        let db = orders_uuid_db();
        let uuid_bytes: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        // Two column names but a one-cell row.
        let rows = vec![vec![Some(uuid_bytes.as_slice())]];
        let err = pgbinary_patchset::<Pg18>(&db, "orders", &["id", "quantity"], &rows).unwrap_err();
        assert!(matches!(err, ConversionError::MissingColumns));
    }

    /// `pgoutput` resolves same-named tables by source schema.
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn pgoutput_resolves_duplicate_table_names_by_schema() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, RowData};

        let db = crate::testdb::database_in(
            "CREATE SCHEMA a; CREATE SCHEMA b; \
             CREATE TABLE a.items (id INT PRIMARY KEY, left_text TEXT); \
             CREATE TABLE b.items (id INT PRIMARY KEY, right_num INT);",
            &["a", "b"],
        );
        let ev = ChangeEvent {
            event_type: EventType::Insert {
                schema: "a".into(),
                table: "items".into(),
                relation_oid: 1,
                data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text("1")),
                    ("left_text", ColumnValue::text("x")),
                ]),
            },
            lsn: Lsn::new(1),
            metadata: None,
            xid: None,
        };
        let bytes = pgoutput_patchset(&db, core::slice::from_ref(&ev)).unwrap();
        let diff = parse_patchset(&bytes);
        let ops: Vec<_> = diff.iter().collect();
        assert_eq!(ops.len(), 1);
        let PatchsetOp::Insert { values, .. } = &ops[0] else {
            panic!("expected an insert op, got {:?}", ops[0]);
        };
        assert_eq!(
            values.to_vec(),
            vec![WireValue::Integer(1), WireValue::Text(String::from("x"))]
        );
    }

    /// An event naming a column the catalog's table lacks folds into a patch
    /// holding only the catalog's columns. The fold is strict about columns
    /// its schema lacks, so subql projects the event onto its own catalog
    /// before handing it over, the policy for a server built from an older
    /// schema whose database picked up a column afterwards.
    ///
    /// The common event, one whose row names only columns the catalog knows,
    /// allocates nothing on this path. The check compares the row's own
    /// column names against the catalog's table, and a row is rebuilt only
    /// when a column is genuinely unknown, which a schema change makes rare
    /// in a stream.
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn pgoutput_fold_projects_an_event_onto_the_catalogs_columns() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, ReplicaIdentity, RowData};

        // The catalog was built before the server added `status`.
        let db = crate::testdb::database("CREATE TABLE orders (id INT PRIMARY KEY, amount INT);");
        let insert = ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text("1")),
                    ("amount", ColumnValue::text("100")),
                    ("status", ColumnValue::text("new")),
                ]),
            },
            lsn: Lsn::new(1),
            metadata: None,
            xid: None,
        };
        let update = ChangeEvent {
            event_type: EventType::Update {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                // A distinct key, so the fold reports both events rather
                // than the coalesced final state of one key.
                old_data: Some(RowData::from_pairs(vec![
                    ("id", ColumnValue::text("2")),
                    ("amount", ColumnValue::text("100")),
                    ("status", ColumnValue::text("new")),
                ])),
                new_data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text("2")),
                    ("amount", ColumnValue::text("200")),
                    ("status", ColumnValue::text("paid")),
                ]),
                replica_identity: ReplicaIdentity::Full,
                key_columns: vec!["id".into()],
            },
            lsn: Lsn::new(2),
            metadata: None,
            xid: None,
        };

        let delete = ChangeEvent {
            event_type: EventType::Delete {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                old_data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text("3")),
                    ("amount", ColumnValue::text("300")),
                    ("status", ColumnValue::text("paid")),
                ]),
                replica_identity: ReplicaIdentity::Full,
                key_columns: vec!["id".into()],
            },
            lsn: Lsn::new(3),
            metadata: None,
            xid: None,
        };

        let bytes = pgoutput_patchset(&db, &[insert, update, delete]).unwrap();
        let table = catalog_helpers::simple_table::<Pg18>(
            &db,
            catalog_helpers::table_id::<Postgres>(&db, "orders").unwrap(),
        )
        .unwrap();
        let expected = PatchSet::<SimpleTable, String, Vec<u8>>::new()
            .insert(
                Insert::from(table.clone())
                    .set(0, 1i64)
                    .unwrap()
                    .set(1, 100i64)
                    .unwrap(),
            )
            .update(
                Update::<_, PatchsetFormat, String, Vec<u8>>::from(table.clone())
                    .set(0, 2i64)
                    .unwrap()
                    .set(1, 200i64)
                    .unwrap(),
            )
            .delete(PatchDelete::<SimpleTable, String, Vec<u8>>::new(
                table,
                vec![WireValue::Integer(3)],
            ))
            .build();
        assert_eq!(
            bytes, expected,
            "the patch holds only the catalog's columns, in catalog order"
        );
    }

    /// An event naming a table the catalog lacks passes the projection
    /// untouched and is the fold's to report, one report per event type,
    /// since each takes its own path through the projection.
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn pgoutput_fold_reports_a_table_absent_from_the_catalog() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, ReplicaIdentity, RowData};

        // The catalog has `orders`, so an event naming `other` is absent.
        let db = crate::testdb::database("CREATE TABLE orders (id INT PRIMARY KEY, amount INT);");
        let data = || {
            RowData::from_pairs(vec![
                ("id", ColumnValue::text("1")),
                ("amount", ColumnValue::text("100")),
            ])
        };
        let insert = ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "other".into(),
                relation_oid: 1,
                data: data(),
            },
            lsn: Lsn::new(1),
            metadata: None,
            xid: None,
        };
        let update = ChangeEvent {
            event_type: EventType::Update {
                schema: "public".into(),
                table: "other".into(),
                relation_oid: 1,
                old_data: Some(data()),
                new_data: data(),
                replica_identity: ReplicaIdentity::Full,
                key_columns: vec!["id".into()],
            },
            lsn: Lsn::new(2),
            metadata: None,
            xid: None,
        };
        let delete = ChangeEvent {
            event_type: EventType::Delete {
                schema: "public".into(),
                table: "other".into(),
                relation_oid: 1,
                old_data: data(),
                replica_identity: ReplicaIdentity::Default,
                key_columns: vec!["id".into()],
            },
            lsn: Lsn::new(3),
            metadata: None,
            xid: None,
        };
        for event in [insert, update, delete] {
            let err = pgoutput_patchset(&db, core::slice::from_ref(&event)).unwrap_err();
            assert!(
                matches!(err, ConversionError::TableNotFound(_)),
                "an event naming a table the catalog lacks is the fold's to report, got {err:?}"
            );
        }
        let identifier = 1_i32.to_be_bytes();
        let amount = 100_i32.to_be_bytes();
        let rows = vec![vec![Some(identifier.as_slice()), Some(amount.as_slice())]];
        assert!(matches!(
            pgbinary_patchset::<Pg18>(&db, "other", &["id", "amount"], &rows),
            Err(ConversionError::TableNotFound(_))
        ));
    }

    /// The changeset vehicle projects the same way, so a column the catalog
    /// lacks stays out of the old and new images it records.
    #[cfg(feature = "pgoutput-emit")]
    #[test]
    fn pgoutput_changeset_projects_an_event_onto_the_catalogs_columns() {
        use sqlite_diff_rs::pg_walstream::{ColumnValue, EventType, Lsn, ReplicaIdentity, RowData};

        // The catalog was built before the server added `status`.
        let db = crate::testdb::database("CREATE TABLE orders (id INT PRIMARY KEY, amount INT);");
        let insert = ChangeEvent {
            event_type: EventType::Insert {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text("1")),
                    ("amount", ColumnValue::text("100")),
                    ("status", ColumnValue::text("new")),
                ]),
            },
            lsn: Lsn::new(1),
            metadata: None,
            xid: None,
        };
        let update = ChangeEvent {
            event_type: EventType::Update {
                schema: "public".into(),
                table: "orders".into(),
                relation_oid: 1,
                // A distinct key, so the fold reports both events rather
                // than the coalesced final state of one key.
                old_data: Some(RowData::from_pairs(vec![
                    ("id", ColumnValue::text("2")),
                    ("amount", ColumnValue::text("100")),
                    ("status", ColumnValue::text("new")),
                ])),
                new_data: RowData::from_pairs(vec![
                    ("id", ColumnValue::text("2")),
                    ("amount", ColumnValue::text("200")),
                    ("status", ColumnValue::text("paid")),
                ]),
                replica_identity: ReplicaIdentity::Full,
                key_columns: vec!["id".into()],
            },
            lsn: Lsn::new(2),
            metadata: None,
            xid: None,
        };

        let bytes = pgoutput_changeset(&db, &[insert, update]).unwrap();
        let table = catalog_helpers::simple_table::<Pg18>(
            &db,
            catalog_helpers::table_id::<Postgres>(&db, "orders").unwrap(),
        )
        .unwrap();
        let expected = ChangeSet::<SimpleTable, String, Vec<u8>>::new()
            .insert(
                Insert::from(table.clone())
                    .set(0, 1i64)
                    .unwrap()
                    .set(1, 100i64)
                    .unwrap(),
            )
            .update(
                Update::<_, ChangesetFormat, String, Vec<u8>>::from(table)
                    .set(0, 2i64, 2i64)
                    .unwrap()
                    .set(1, 100i64, 200i64)
                    .unwrap(),
            )
            .build();
        assert_eq!(
            bytes, expected,
            "the old and new images hold only the catalog's columns"
        );
    }
}
