//! Adapter helpers between subql's compact ID types and the `sql-traits`
//! schema model.
//!
//! subql's runtime works with `TableId = u32` and `ColumnId = u16` (compact
//! integers chosen for bytecode/bitmap density). `sql-traits` exposes
//! schemas through [`DatabaseLike`], [`TableLike`] and [`ColumnLike`], which
//! identify columns and tables via `usize`. These free functions perform
//! the `usize` <-> `u32`/`u16` boundary conversion and centralize the
//! identifier-resolution rules so call sites never reinvent them.
//!
//! Functions: [`table_id`], [`table_name`], [`column_id`], [`resolve_table`],
//! [`table_arity`], [`schema_fingerprint`], [`primary_key_columns`],
//! [`column_scalar_kind`], [`column_comparison`], [`table_has_rls`].

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use sql_traits::{
    prelude::{ColumnLike, DataTypeLike, DatabaseLike, EnumerationKind, TableLike},
    structs::{FingerprintError, SchemaFingerprint, TargetName},
    utils::scalar_family::scalar_family,
};
use sqlite_diff_rs::SimpleTable;

use crate::backend::{ColumnComparison, ColumnComparisonOf, ScalarKind, ScalarKindOf};
use crate::types::{ColumnId, TableId};

/// Resolve a table name, written as SQL, to subql's compact [`TableId`].
///
/// The text is read by [`TargetName::parse`], so a dot separates the
/// qualifier only outside quotes and a doubled quote stands for one.
/// Resolution is the catalog's own [`DatabaseLike::resolve_target_table`]:
/// an unqualified name resolves through the search path, and a table stored
/// without a schema resides in the default schema.
///
/// What the quoting means is the engine's, through
/// [`Backend::WRITTEN_TABLE_NAME_CASE`](crate::backend::Backend::WRITTEN_TABLE_NAME_CASE).
///
/// Returns `None` when the text is not one valid identifier or a
/// qualified pair, when the catalog holds no such table, when the name is
/// ambiguous across the search path, or when the table's index exceeds
/// `u32::MAX`. The cases are indistinguishable to callers, whose question
/// is "which compact id, if any".
#[must_use]
pub fn table_id<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_name: &str,
) -> Option<TableId> {
    table_id_for_name::<B, DB>(database, TargetName::parse(table_name).ok()?)
}

/// Resolve a name whose parts a caller already holds, quoting included.
///
/// [`table_id`] is for text somebody wrote as SQL. This is for a caller that
/// took the name off a parsed statement, where the identifier and its
/// quoting arrive separately and rendering them back to text only to read
/// them again would lose the quoting or invent a qualifier out of a dot
/// inside a name.
///
/// The comparison is the engine's
/// [`Backend::WRITTEN_TABLE_NAME_CASE`](crate::backend::Backend::WRITTEN_TABLE_NAME_CASE).
#[must_use]
pub fn table_id_for_name<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    target: TargetName<'_>,
) -> Option<TableId> {
    let table = database
        .resolve_target_table(target, B::WRITTEN_TABLE_NAME_CASE)
        .ok()??;
    let id = database.table_id(table)?;
    u32::try_from(id).ok()
}

/// Build a target from identifier values an engine stores, which are
/// literal names and so read as quoted.
fn parts_target<'a>(schema: Option<&'a str>, name: &'a str) -> TargetName<'a> {
    let target = TargetName::new(name, true);
    match schema {
        Some(schema) => target.with_schema(schema, true),
        None => target,
    }
}

fn table_id_for_parts<DB: DatabaseLike>(
    database: &DB,
    schema: Option<&str>,
    table_name: &str,
    case: sql_traits::structs::IdentifierCase,
) -> Option<TableId> {
    let table = database
        .table_by_target(parts_target(schema, table_name), case)
        .ok()??;
    let id = database.table_id(table)?;
    u32::try_from(id).ok()
}

/// The name a table is looked up by in another catalog of the same
/// database, as `table`'s own catalog writes it.
pub(crate) fn written_target<T: TableLike>(table: &T) -> TargetName<'_> {
    let target = TargetName::new(table.table_name(), table.table_name_is_quoted());
    match table.table_schema() {
        Some(schema) => target.with_schema(schema, table.table_schema_is_quoted()),
        None => target,
    }
}

/// Resolve the table a SQLite session diffset names, comparing the name as
/// SQLite compares names, without ASCII case.
///
/// subql emits a table under the name its engine stores, and a pg2sqlite
/// replica uploads the name its DDL wrote, so both `orders` and `Orders`
/// reach a table declared unquoted as `Orders`.
///
/// # Errors
///
/// [`LookupError::AmbiguousTableLookup`](sql_traits::errors::LookupError::AmbiguousTableLookup)
/// when the name reaches more than one table.
#[cfg(any(
    feature = "apply-patchset-postgres",
    feature = "apply-patchset-mysql",
    feature = "apply-patchset-sqlite",
    feature = "apply-patchset-postgres-async",
    feature = "apply-patchset-mysql-async"
))]
pub(crate) fn table_id_by_diffset_name<DB: DatabaseLike>(
    database: &DB,
    table_name: &str,
) -> Result<Option<TableId>, sql_traits::errors::LookupError> {
    let table = database.table_by_target(
        parts_target(None, table_name),
        <crate::backend::SQLite as crate::backend::Backend>::WIRE_TABLE_NAME_CASE,
    )?;
    Ok(table
        .and_then(|table| database.table_id(table))
        .and_then(|id| u32::try_from(id).ok()))
}

/// Resolve separate schema and relation values under the engine's wire policy.
#[must_use]
pub(crate) fn table_id_in_schema<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    schema: Option<&str>,
    table_name: &str,
) -> Option<TableId> {
    table_id_for_parts(database, schema, table_name, B::WIRE_TABLE_NAME_CASE)
}

/// Resolve a column by the spelling the database stores, which is what a
/// quoted identifier names, so on PostgreSQL a stored `Owner` reaches the
/// quoted `"Owner"` and never folds to `owner`.
#[cfg(feature = "membership-term")]
pub(crate) fn stored_column_id<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table: TableId,
    column: &str,
) -> Option<ColumnId> {
    column_id_for_name::<B, DB>(database, table, column, true)
}

/// `columns` of `table` as the quoted stored names `rlsish` looks them up by,
/// every column for [`None`].
pub(crate) fn quoted_column_names<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    table: &DB::Table,
    columns: Option<&[ColumnId]>,
) -> Result<Vec<String>, crate::CatalogError> {
    let lookup = |error| crate::CatalogError::Lookup {
        table_id,
        error: Box::new(error),
    };
    match columns {
        None => Ok(table
            .columns(database)
            .map_err(lookup)?
            .map(quoted_name)
            .collect()),
        Some(columns) => columns
            .iter()
            .map(|&column| {
                table
                    .column_by_id(usize::from(column), database)
                    .map_err(lookup)?
                    .map(quoted_name)
                    .ok_or_else(|| crate::CatalogError::UnknownColumn {
                        table_id,
                        ordinal: usize::from(column),
                    })
            })
            .collect(),
    }
}

/// `column`'s stored name as a quoted identifier, which reaches it whatever
/// case it was declared in.
fn quoted_name<C: ColumnLike>(column: &C) -> String {
    let stored = sql_traits::structs::IdentifierCase::AsWritten
        .compared_form(column.column_name(), column.column_name_is_quoted());
    alloc::format!("\"{}\"", stored.replace('"', "\"\""))
}

/// The name the database stores for `table_id`, unqualified, or [`None`]
/// when the catalog knows no such table.
///
/// PostgreSQL folds an unquoted name to lowercase and keeps a quoted one as
/// written, so a table declared `Reports` is `reports` and one declared
/// `"Reports"` is `Reports`. An engine whose
/// [`Backend::WRITTEN_TABLE_NAME_CASE`](crate::backend::Backend::WRITTEN_TABLE_NAME_CASE)
/// ignores quoting is answered every name as written.
#[must_use]
pub fn table_name<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Option<String> {
    stored_table_name::<B, DB>(database, table_id)
        .ok()
        .map(|stored| stored.name.into_owned())
}

/// A table's schema and name as the database stores them, as
/// [`table_name`] answers the name.
///
/// Both parts are identifier values, not SQL text, so a table stored as
/// `Members` is not the `members` that text would fold to. Resolve one back
/// with [`stored_table_id`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredTableName<'a> {
    /// The schema the table was declared in, or [`None`] for a table declared
    /// without one, which resides in the default schema.
    pub schema: Option<alloc::borrow::Cow<'a, str>>,
    /// The table's own name.
    pub name: alloc::borrow::Cow<'a, str>,
}

impl StoredTableName<'_> {
    /// The same name holding its own strings.
    #[must_use]
    pub fn into_owned(self) -> StoredTableName<'static> {
        use alloc::borrow::Cow;

        StoredTableName {
            schema: self.schema.map(|schema| Cow::Owned(schema.into_owned())),
            name: Cow::Owned(self.name.into_owned()),
        }
    }
}

/// Resolve a table by the schema and name the database stores, as
/// [`StoredTableName`] carries them, to subql's compact [`TableId`].
///
/// Each part is compared as the engine compares a quoted identifier, and no
/// search path is consulted, so a table stored without a schema is the one
/// in the default schema rather than whichever table of that name the path
/// reaches first.
///
/// Returns `None` when the catalog holds no such table, when the engine's
/// comparison reaches more than one, or when the table's index exceeds
/// `u32::MAX`.
#[must_use]
pub fn stored_table_id<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    stored: &StoredTableName<'_>,
) -> Option<TableId> {
    table_id_for_parts(
        database,
        stored.schema.as_deref(),
        &stored.name,
        B::WRITTEN_TABLE_NAME_CASE,
    )
}

/// The schema and name the database stores for `table_id`.
///
/// # Errors
///
/// [`CatalogError::UnknownTable`](crate::CatalogError::UnknownTable) when the
/// catalog knows no such table.
pub(crate) fn stored_table_name<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<StoredTableName<'_>, crate::CatalogError> {
    Ok(stored_name_of::<B, _>(lookup_table(database, table_id)?))
}

/// The schema and name the database stores for `table`, as
/// [`stored_table_name`] answers them.
pub(crate) fn stored_name_of<B: crate::backend::Backend, T: TableLike>(
    table: &T,
) -> StoredTableName<'_> {
    use alloc::borrow::Cow;
    use sql_traits::structs::IdentifierCase;

    match B::WRITTEN_TABLE_NAME_CASE {
        IdentifierCase::AsWritten => StoredTableName {
            schema: table.stored_table_schema(),
            name: table.stored_table_name(),
        },
        IdentifierCase::Folded | IdentifierCase::Exact => StoredTableName {
            schema: table.table_schema().map(Cow::Borrowed),
            name: Cow::Borrowed(table.table_name()),
        },
    }
}

/// Resolve a column name within a table to subql's compact [`ColumnId`].
///
/// The name is read under the engine's own column comparison,
/// [`Backend::COLUMN_NAME_CASE`](crate::backend::Backend::COLUMN_NAME_CASE),
/// through [`TableLike::column_id_by_name`]. Under PostgreSQL's rule a quoted
/// lookup of an already folded spelling reaches a bare column, so `"id"` and
/// `id` answer the same ordinal, while `"ID"` answers a separately declared
/// quoted column. MySQL and SQLite fold whatever quoting was written, so
/// there `"ID"` reaches `id` too, matching what those engines answer. A
/// folded lookup can never reach two columns: the catalog declares columns
/// under the same comparison the engine compares by, so one that folds
/// cannot hold two names a folded lookup cannot tell apart.
///
/// Returns `None` when the table is unknown, the column is not present, or
/// the column's ordinal exceeds `u16::MAX`, which is 65536 columns in one
/// table and unreachable in any sane schema.
///
/// **Complexity**: O(n) per call where `n = table.number_of_columns()`.
/// Upstream answers with one walk rather than the nested walk this used to
/// perform, but it is still a walk: callers needing repeated lookups should
/// keep the result.
#[must_use]
pub fn column_id<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_name: &str,
) -> Option<ColumnId> {
    let table = database.table_by_id(usize::try_from(table_id).ok()?)?;
    let ordinal = table
        .column_id_by_name(column_name, database, B::COLUMN_NAME_CASE)
        .ok()??;
    u16::try_from(ordinal).ok()
}

/// Resolve a column whose name a caller already holds, quoting included.
///
/// [`column_id`] is for text spelled as SQL, where the lookup carries its
/// own quotes. This is for a caller holding a parsed identifier, whose text
/// and quoting arrive separately: rendering them back to a lookup string
/// would either lose the quoting, which silently reaches a differently
/// spelled column, or need an allocation per lookup to put the quotes back.
///
/// The quoting means what the engine says it means, through
/// [`Backend::COLUMN_NAME_CASE`](crate::backend::Backend::COLUMN_NAME_CASE).
/// PostgreSQL keeps a delimited identifier as written, so `"Owner"` and
/// `owner` are two columns. MySQL and SQLite fold it, so a written
/// `"Owner"` reaches a column declared `Owner`, and refusing there would
/// refuse a filter the engine answers.
///
/// **Complexity**: O(n) per call where `n = table.number_of_columns()`, the
/// same walk [`column_id`] performs.
#[must_use]
pub fn column_id_for_name<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_name: &str,
    column_name_is_quoted: bool,
) -> Option<ColumnId> {
    let table = database.table_by_id(usize::try_from(table_id).ok()?)?;
    let ordinal = table.columns(database).ok()?.position(|column| {
        B::COLUMN_NAME_CASE.identifiers_match(
            column.column_name(),
            column.column_name_is_quoted(),
            column_name,
            column_name_is_quoted,
        )
    })?;
    u16::try_from(ordinal).ok()
}

/// The catalog table for `table_id`, or the typed refusal every metadata
/// helper shares.
pub(crate) fn lookup_table<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<&DB::Table, crate::CatalogError> {
    usize::try_from(table_id)
        .ok()
        .and_then(|index| database.table_by_id(index))
        .ok_or(crate::CatalogError::UnknownTable(table_id))
}

/// Number of columns in the table.
///
/// # Errors
/// [`CatalogError::UnknownTable`](crate::CatalogError::UnknownTable) for an id
/// the catalog does not know, [`CatalogError::Lookup`](crate::CatalogError::Lookup)
/// when the catalog itself fails to answer.
pub fn table_arity<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<usize, crate::CatalogError> {
    let table = lookup_table(database, table_id)?;
    table
        .number_of_columns(database)
        .map_err(|error| crate::CatalogError::Lookup {
            table_id,
            error: Box::new(error),
        })
}

/// Compute the spec-compliant [`SchemaFingerprint`] for the table.
///
/// Returns:
/// - `Ok(Some(fp))` when the table is known and its canonical model is
///   well-formed.
/// - `Ok(None)` when the table id is unknown to the database.
/// - `Err(FingerprintError)` when the table is known but its column model
///   is malformed (non-contiguous ordinals, duplicate or out-of-range
///   primary-key ordinals).
///
/// # Errors
///
/// See above. Propagates the validation errors from
/// [`compute_persistence_v1`](sql_traits::structs::canonical_bytes_v1).
pub fn schema_fingerprint<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<Option<SchemaFingerprint>, FingerprintError> {
    let Some(table) = database.table_by_id(table_id as usize) else {
        return Ok(None);
    };
    table.schema_fingerprint(database).map(Some)
}

/// Primary-key column ordinals for the table, in declaration order.
///
/// `Ok(vec![])` is a table with no declared primary key. Failure stays typed
/// the whole way: upstream's
/// [`TableLike::primary_key_column_ids`] answers
/// [`LookupError::ColumnNotFound`](sql_traits::errors::LookupError::ColumnNotFound)
/// for a key column that resolves to no ordinal rather than handing back a
/// shorter key, and this maps that onto
/// [`CatalogError::Lookup`](crate::CatalogError::Lookup), which is a refusal
/// and never an empty key.
///
/// # Errors
/// [`CatalogError`](crate::CatalogError) when the table is unknown, a lookup
/// fails, or a key column has no resolvable ordinal or one too wide for
/// [`ColumnId`].
pub fn primary_key_columns<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<Vec<ColumnId>, crate::CatalogError> {
    let table = lookup_table(database, table_id)?;
    let ordinals =
        table
            .primary_key_column_ids(database)
            .map_err(|error| crate::CatalogError::Lookup {
                table_id,
                error: Box::new(error),
            })?;
    ordinals
        .into_iter()
        .map(|ordinal| {
            u16::try_from(ordinal)
                .map_err(|_| crate::CatalogError::UnknownColumn { table_id, ordinal })
        })
        .collect()
}

/// The name the database stores for a column, from its compact [`ColumnId`].
///
/// This is the name a wire message carries and the one a quoted identifier
/// names, so [`column_id_for_name`] reads it back with the quoting set.
/// PostgreSQL folds an unquoted name to lowercase and keeps a quoted one as
/// written, so a column declared `Status` is `status` and one declared
/// `"Status"` is `Status`. An engine whose
/// [`Backend::COLUMN_NAME_CASE`](crate::backend::Backend::COLUMN_NAME_CASE)
/// ignores quoting stores every name as written. Returns `None` when the
/// table or column id is unknown.
#[must_use]
pub fn column_name<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_id: ColumnId,
) -> Option<String> {
    let table = database.table_by_id(usize::try_from(table_id).ok()?)?;
    let column = table
        .column_by_id(usize::from(column_id), database)
        .ok()??;
    Some(stored_column_name::<B, _>(column).into_owned())
}

/// The name the database stores for `column`, as [`column_name`] answers it.
pub(crate) fn stored_column_name<B: crate::backend::Backend, C: ColumnLike>(
    column: &C,
) -> alloc::borrow::Cow<'_, str> {
    use sql_traits::structs::IdentifierCase;

    match B::COLUMN_NAME_CASE {
        IdentifierCase::AsWritten => column.stored_column_name(),
        IdentifierCase::Folded | IdentifierCase::Exact => {
            alloc::borrow::Cow::Borrowed(column.column_name())
        }
    }
}

/// Build a [`SimpleTable`] from the catalog for `table_id`, naming the table
/// and its columns as the engine `B` stores them, which is how its wire
/// messages name them.
///
/// Reads the column names in order and the primary-key indices from the
/// catalog, so the catalog is the authoritative source for both. The
/// outbound emit path and the inbound patchset apply path both build their
/// table shape through this one helper, so a single catalog is the source
/// of truth for the column order and the primary key on both sides.
///
/// Columns are untyped and have no rowid alias because CDC values carry their storage classes.
///
/// # Errors
/// [`CatalogError`](crate::CatalogError) when the table id or any of its
/// columns cannot be resolved.
pub fn simple_table<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<SimpleTable, crate::CatalogError> {
    let table = lookup_table(database, table_id)?;
    let arity = table_arity(database, table_id)?;
    let mut names = Vec::with_capacity(arity);
    for ordinal in 0..arity {
        let column = table
            .column_by_id(ordinal, database)
            .ok()
            .flatten()
            .ok_or(crate::CatalogError::UnknownColumn { table_id, ordinal })?;
        names.push(stored_column_name::<B, _>(column));
    }
    let column_refs: Vec<(&str, &str)> = names.iter().map(|name| (name.as_ref(), "")).collect();
    let table_name = stored_name_of::<B, _>(table).name.into_owned();
    let pk_indices: Vec<usize> = primary_key_columns(database, table_id)?
        .into_iter()
        .map(usize::from)
        .collect();
    Ok(SimpleTable::new(table_name, &column_refs, &pk_indices))
}

/// A table resolved to subql's compact ids, returned by [`resolve_table`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTable {
    /// Compact id of the table.
    pub table_id: TableId,
    /// Ids of the requested columns, in the order their names were passed.
    pub column_ids: Vec<ColumnId>,
    /// Primary-key column ids, in declaration order (empty when none).
    pub primary_key: Vec<ColumnId>,
}

/// Resolve a table and a set of its columns in one call.
///
/// Bundles [`table_id`], a [`column_id`] lookup per name, and
/// [`primary_key_columns`]. `Ok(None)` is a table or column name the catalog
/// does not contain.
///
/// ```
/// use sql_traits::structs::ParserDB;
/// use sqlparser::dialect::PostgreSqlDialect;
/// use subql::catalog_helpers;
///
/// let db = ParserDB::parse::<PostgreSqlDialect>(
///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);",
/// )?;
/// let t = catalog_helpers::resolve_table::<subql::backend::Postgres, _, _>(
///     &db,
///     "orders",
///     &["id", "amount", "status"],
/// )?
/// .unwrap();
/// assert_eq!(t.column_ids, vec![0, 1, 2]);
/// assert_eq!(t.primary_key, vec![0]);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # Errors
/// [`CatalogError`](crate::CatalogError) when the catalog fails to answer a
/// lookup about a table it does contain.
pub fn resolve_table<B: crate::backend::Backend, DB: DatabaseLike, S: AsRef<str>>(
    database: &DB,
    table_name: &str,
    columns: &[S],
) -> Result<Option<ResolvedTable>, crate::CatalogError> {
    let Some(table_id) = table_id::<B, DB>(database, table_name) else {
        return Ok(None);
    };
    let mut column_ids = Vec::with_capacity(columns.len());
    for name in columns {
        let Some(column_id) = column_id::<B, _>(database, table_id, name.as_ref()) else {
            return Ok(None);
        };
        column_ids.push(column_id);
    }
    let primary_key = primary_key_columns(database, table_id)?;
    Ok(Some(ResolvedTable {
        table_id,
        column_ids,
        primary_key,
    }))
}

/// Resolve a column's declared SQL type into its runtime [`ScalarKind`].
///
/// Builtin classification comes directly from sql-traits before the custom
/// fallback runs.
///
/// Returns `None` when the table / column id is unknown or when the
/// declared type doesn't match any supported scalar (compiler surfaces
/// this as [`crate::RegisterError::UnsupportedSql`]).
#[must_use]
pub fn column_scalar_kind<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_id: ColumnId,
) -> Option<ScalarKindOf<B>> {
    let table_index = usize::try_from(table_id).ok()?;
    let table = database.table_by_id(table_index)?;
    let column = table
        .column_by_id(usize::from(column_id), database)
        .ok()??;
    classify_data_type::<B, DB>(database, column.data_type(database))
}

/// Resolve an array column's declared element type into its runtime
/// [`ScalarKind`], classified as [`column_scalar_kind`] classifies a scalar
/// column.
///
/// A nested declaration such as `INT[][]` answers its innermost element.
/// Returns `None` when the table or column id is unknown, when the column is
/// not an array, or when its element type matches no supported scalar.
#[must_use]
pub fn column_array_element_kind<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_id: ColumnId,
) -> Option<ScalarKindOf<B>> {
    let table = database.table_by_id(usize::try_from(table_id).ok()?)?;
    let column = table
        .column_by_id(usize::from(column_id), database)
        .ok()??;
    let element = column.data_type(database).array_element(database)?;
    classify_data_type::<B, DB>(database, element)
}

/// The width a fixed-length binary column pads its values to with zero
/// bytes, as MySQL's `BINARY(n)` does, or `None` for any other column.
#[must_use]
pub fn fixed_binary_length<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_id: ColumnId,
) -> Option<usize> {
    let table = database.table_by_id(usize::try_from(table_id).ok()?)?;
    let column = table
        .column_by_id(usize::from(column_id), database)
        .ok()??;
    usize::try_from(column.data_type(database).fixed_binary_length(database)?).ok()
}

/// Returns the scalar and comparison facts for one group-key column.
#[must_use]
pub fn column_comparison<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_id: ColumnId,
) -> Option<ColumnComparisonOf<B>> {
    let table_index = usize::try_from(table_id).ok()?;
    let table = database.table_by_id(table_index)?;
    let column = table
        .column_by_id(usize::from(column_id), database)
        .ok()??;
    let data_type = column.data_type(database);
    let kind = classify_data_type::<B, DB>(database, data_type)?;
    let labels = (kind == ScalarKind::Builtin(crate::backend::DeclaredType::Enum))
        .then(|| enumerated_labels(database, data_type))
        .flatten();
    let collation = column.collation(database).ok()?.into_owned();
    Some(ColumnComparison {
        kind,
        declared_type: data_type.name(database).into_owned(),
        collation,
        labels,
    })
}

/// Classify `data_type` into its runtime [`ScalarKind`]: an enumerated type
/// where the backend has them, otherwise by name through
/// [`classify_scalar_kind`].
fn classify_data_type<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    data_type: &DB::DataType,
) -> Option<ScalarKindOf<B>> {
    if B::HAS_ENUM_TYPES
        && data_type
            .enumeration(database)
            .is_some_and(|enumeration| enumeration.kind() == EnumerationKind::Enum)
    {
        return Some(ScalarKind::Builtin(crate::backend::DeclaredType::Enum));
    }
    classify_scalar_kind::<B>(&data_type.name(database))
}

/// The labels of the enumerated type `data_type` names, in declared order.
fn enumerated_labels<DB: DatabaseLike>(
    database: &DB,
    data_type: &DB::DataType,
) -> Option<Vec<String>> {
    Some(
        data_type
            .enumeration(database)?
            .into_members()
            .map(|member| String::from(member.label()))
            .collect(),
    )
}

/// Classify a declared SQL type into its runtime [`ScalarKind`], builtins
/// first, then the backend's custom fallback. The type-only core of
/// [`column_scalar_kind`], for callers that already hold the column.
pub(crate) fn classify_scalar_kind<B: crate::backend::Backend>(
    declared_type: &str,
) -> Option<ScalarKindOf<B>> {
    if let Some(family) = scalar_family(declared_type)
        .filter(|family| *family != crate::backend::ScalarFamily::Interval || B::HAS_INTERVAL)
    {
        // The family is upstream's coarse answer; the refinements the
        // declaration fixes are the backend's, because the spellings differ
        // per engine.
        return Some(ScalarKind::Builtin(B::refine_declared_type(
            family,
            declared_type,
        )));
    }
    <B::Custom as crate::backend::CustomScalars>::classify(declared_type).map(ScalarKind::Custom)
}

/// How a fold over `spec`'s column answers on this backend.
///
/// Resolved once at registration, because it follows the column's declared
/// type: measured, PostgreSQL sums an `int` column into `bigint` and a
/// `bigint` column into `numeric`, so the same statement over two integer
/// columns answers two different types. The mean and the division rule
/// come from the backend itself.
///
/// A spec that sums nothing (`COUNT`) still needs an answer, and
/// [`crate::backend::SumRule::Double`] is the one that carries no exact
/// total to disagree about. A column the catalog cannot type takes it too,
/// which is the same conservative reading `column_scalar_kind` gives every
/// other caller.
#[must_use]
pub fn fold_rule<B: crate::backend::Backend, DB: DatabaseLike>(
    spec: &crate::compiler::AggSpec,
    database: &DB,
    table_id: crate::TableId,
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
) -> crate::runtime::aggregate::FoldRule {
    fold_rule_with_total::<B>(total_rule::<B, DB>(spec, database, table_id), increment)
}

pub(crate) fn grouped_fold_rule<B: crate::backend::Backend, DB: DatabaseLike>(
    spec: &crate::compiler::AggSpec,
    having: Option<&crate::AggHaving>,
    database: &DB,
    table_id: crate::TableId,
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
) -> crate::runtime::aggregate::FoldRule {
    fold_rule_with_total::<B>(
        grouped_total_rule::<B, DB>(spec, having, database, table_id),
        increment,
    )
}

fn fold_rule_with_total<B: crate::backend::Backend>(
    total: crate::backend::SumRule,
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
) -> crate::runtime::aggregate::FoldRule {
    crate::runtime::aggregate::FoldRule {
        total,
        mean: B::MEAN,
        variance_seed: B::VARIANCE_SEED,
        float_overflow: B::FLOAT_SUM_OVERFLOW,
        // A fold that computes no mean never reads this, and one that
        // does is refused at registration when the setting is missing,
        // which `mysql_avg_without_the_declared_increment_is_refused`
        // holds in place.
        quotient: crate::compiler::bytecode::Quotient::resolve::<B>(increment)
            .unwrap_or(crate::compiler::bytecode::Quotient::FromTheOperands),
    }
}

pub(crate) fn grouped_total_rule<B: crate::backend::Backend, DB: DatabaseLike>(
    spec: &crate::compiler::AggSpec,
    having: Option<&crate::AggHaving>,
    database: &DB,
    table_id: crate::TableId,
) -> crate::backend::SumRule {
    if having.is_some_and(|having| {
        having.subject == crate::HavingSubject::Aggregate(crate::HavingFunction::Sum)
    }) {
        if let Some(column) = spec.column() {
            return total_rule::<B, DB>(
                &crate::compiler::AggSpec::Sum { column },
                database,
                table_id,
            );
        }
    }
    total_rule::<B, DB>(spec, database, table_id)
}

/// What a total over `spec`'s column accumulates in, which is the half of
/// [`fold_rule`] a seed's decode kinds need.
#[must_use]
pub fn total_rule<B: crate::backend::Backend, DB: DatabaseLike>(
    spec: &crate::compiler::AggSpec,
    database: &DB,
    table_id: crate::TableId,
) -> crate::backend::SumRule {
    let rule = spec
        .column()
        .map_or(crate::backend::SumRule::Double, |column| {
            column_scalar_kind::<B, DB>(database, table_id, column)
                .as_ref()
                .and_then(crate::backend::ScalarKind::declared_type)
                .map_or(crate::backend::SumRule::Double, B::sum_rule)
        });
    // The accumulator's width belongs to the aggregate, not only to the
    // column. Measured on PostgreSQL 16.15 over a `real` column:
    // `pg_typeof(SUM(v))` is `real`, while `pg_typeof(AVG(v))` and
    // `pg_typeof(VAR_POP(v))` are both `double precision`, and
    // `AVG` over three `0.1`s answers `0.10000000149011612`, which is
    // the double sum divided by three rather than the single one. So a
    // narrower total is a `SUM`'s alone.
    match (rule, spec) {
        (crate::backend::SumRule::Single, crate::compiler::AggSpec::Sum { .. }) => rule,
        (crate::backend::SumRule::Single, _) => crate::backend::SumRule::Double,
        _ => rule,
    }
}

/// The builtin kind a column declares, or `None` when it declares none.
///
/// For callers whose question is genuinely about builtins: whether a column
/// can be aggregated, which wire type it emits, how a seed row decodes. A
/// column of a custom type answers `None`, which is the honest answer to
/// "which builtin is this", and each caller refuses it in its own terms.
/// Use [`column_scalar_kind`] where a custom column has to be served.
#[must_use]
pub fn column_scalar_family<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    column_id: ColumnId,
) -> Option<crate::backend::ScalarFamily> {
    let table = database.table_by_id(usize::try_from(table_id).ok()?)?;
    let column = table
        .column_by_id(usize::from(column_id), database)
        .ok()??;
    column.data_type(database).scalar_family(database)
}

/// The scale at which a value of `data_type` travels the SQLite wire as an
/// integer count of minor units, or `None` for a type that travels as itself.
///
/// A pg2sqlite replica stores a `NUMERIC(p,s)` column as an `INTEGER` of
/// `value × 10^s`, so `12.50` at scale 2 is `1250`. A decimal declared
/// without a scale has no such column, and neither has a negative scale, so
/// both answer `None` and keep the decimal text.
#[must_use]
pub fn minor_unit_scale<DB: DatabaseLike>(database: &DB, data_type: &DB::DataType) -> Option<u32> {
    u32::try_from(data_type.numeric_scale(database)?).ok()
}

/// The catalog columns of `table_id`, in the ordinal order its [`ColumnId`]s
/// count.
///
/// # Errors
/// [`CatalogError::UnknownTable`](crate::CatalogError::UnknownTable) for an id
/// the catalog does not know, [`CatalogError::Lookup`](crate::CatalogError::Lookup)
/// when the catalog itself fails to answer.
pub fn table_columns<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<impl Iterator<Item = &DB::Column>, crate::CatalogError> {
    lookup_table(database, table_id)?
        .columns(database)
        .map_err(|error| crate::CatalogError::Lookup {
            table_id,
            error: Box::new(error),
        })
}

/// Whether the table has row-level security enabled (per
/// [`TableLike::has_row_level_security`]).
///
/// The reexec wrapper consults this when classifying aggregator queries:
/// under RLS, different viewers observe different result rows, so a single
/// in-process IVM state would be unsafe to share across consumers. The
/// wrapper rejects such registrations until per-consumer total re-execution
/// lands. Failure is typed so a catalog that cannot answer refuses the
/// registration instead of silently authorizing a shared answer.
///
/// # Errors
/// [`CatalogError`](crate::CatalogError) when the table is unknown or the
/// lookup fails.
pub fn table_has_rls<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
) -> Result<bool, crate::CatalogError> {
    rls_of(database, lookup_table(database, table_id)?, table_id)
}

/// Whether `table` of `database` has row-level security, a failed lookup
/// reported under `table_id`.
pub(crate) fn rls_of<DB: DatabaseLike>(
    database: &DB,
    table: &DB::Table,
    table_id: TableId,
) -> Result<bool, crate::CatalogError> {
    table
        .has_row_level_security(database)
        .map_err(|error| crate::CatalogError::Lookup {
            table_id,
            error: Box::new(error),
        })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::backend::{Postgres, ScalarFamily};
    use alloc::string::ToString;
    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::GenericDialect;

    fn make_db() -> ParserDB {
        ParserDB::parse::<GenericDialect>(
            "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);",
        )
        .expect("DDL parses")
    }

    /// A table's columns come in declaration order, and an id past the last
    /// table is refused rather than answering another table's columns.
    #[test]
    fn table_columns_answer_in_declaration_order() {
        let db = make_db();
        let orders = table_id::<Postgres, _>(&db, "orders").unwrap();
        let names: Vec<&str> = table_columns(&db, orders)
            .unwrap()
            .map(ColumnLike::column_name)
            .collect();
        assert_eq!(names, ["id", "amount", "status"]);
        assert!(matches!(
            table_columns(&db, orders + 1).map(Iterator::count),
            Err(crate::CatalogError::UnknownTable(id)) if id == orders + 1
        ));
    }

    /// What a quoted table name matches is the engine's rule, not one rule.
    ///
    /// Measured against the engines' own documentation. PostgreSQL keeps a
    /// delimited relation name exactly as written, so `"Docs"` is not the
    /// table declared `Docs`, which it folded to `docs` on creation. SQLite
    /// folds a table name for ASCII whatever the quoting, with no setting
    /// that changes it. MySQL answers whichever way its server was
    /// initialized, which `lower_case_table_names` records and the marker
    /// type carries: `0` on Unix compares case-sensitively, `1` and `2`
    /// compare case-insensitively.
    #[test]
    fn a_quoted_table_name_follows_the_engine() {
        use crate::backend::{MySql, NamesFoldedAtLookup, NamesStoredAsWritten, SQLite};

        let ddl = "CREATE TABLE Docs (id INT PRIMARY KEY);";
        let pg = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(ddl).unwrap();
        let lite = ParserDB::parse::<sqlparser::dialect::SQLiteDialect>(ddl).unwrap();
        let my = ParserDB::parse::<sqlparser::dialect::MySqlDialect>(ddl).unwrap();

        // Every engine reaches the table by the spelling it was declared
        // with, and by the folded one.
        assert_eq!(table_id::<Postgres, _>(&pg, "Docs"), Some(0));
        assert_eq!(table_id::<Postgres, _>(&pg, "docs"), Some(0));
        assert_eq!(table_id::<SQLite, _>(&lite, "Docs"), Some(0));
        assert_eq!(table_id::<MySql, _>(&my, "Docs"), Some(0));

        // The quoted spelling is where they part.
        assert_eq!(
            table_id::<Postgres, _>(&pg, r#""Docs""#),
            None,
            "PostgreSQL folded the declaration, so the quoted name is another table"
        );
        assert_eq!(
            table_id::<SQLite, _>(&lite, r#""Docs""#),
            Some(0),
            "SQLite folds a table name quoted or not"
        );
        // Exact comparison, so the written spelling reaches the stored one
        // and a differing case does not. This asserted `None` while subql
        // could only fold, which was the missing primitive rather than
        // MySQL: a server at `lower_case_table_names = 0` stores `Docs` and
        // answers `` `Docs` `` while refusing `docs`.
        assert_eq!(
            table_id::<MySql<NamesStoredAsWritten>, _>(&my, r#""Docs""#),
            Some(0),
            "lower_case_table_names = 0 compares exactly, so the spelling matches"
        );
        assert_eq!(
            table_id::<MySql<NamesStoredAsWritten>, _>(&my, "docs"),
            None,
            "and a differing case is another table"
        );
        assert_eq!(
            table_id::<MySql<NamesFoldedAtLookup>, _>(&my, r#""Docs""#),
            Some(0),
            "lower_case_table_names = 2 folds at lookup"
        );

        // The qualifier folds with the name, since the same setting governs
        // database names: "How table and database names are stored on disk
        // and used in MySQL is affected by the lower_case_table_names
        // system variable."
        let qualified = ParserDB::parse::<sqlparser::dialect::MySqlDialect>(
            "CREATE SCHEMA App; CREATE TABLE App.Docs (id INT PRIMARY KEY);",
        )
        .unwrap();
        assert_eq!(
            table_id::<MySql<NamesFoldedAtLookup>, _>(&qualified, r#""App"."Docs""#),
            Some(0),
            "a quoted qualifier folds where the engine folds names"
        );
        // Exact, so the written spelling matches the stored one and only a
        // differing case misses. This asserted `None` while subql could
        // only fold, which was the workaround rather than the engine.
        assert_eq!(
            table_id::<MySql<NamesStoredAsWritten>, _>(&qualified, r#""App"."Docs""#),
            Some(0),
            "mode 0 compares exactly, and the spelling is the stored one"
        );
        assert_eq!(
            table_id::<MySql<NamesStoredAsWritten>, _>(&qualified, r#""app"."docs""#),
            None,
            "while a differing case names nothing this catalog holds"
        );
    }

    /// A diffset names a table as SQLite does, so a name two PostgreSQL
    /// tables answer once case is ignored is refused, whichever spelling
    /// the diffset carried.
    #[cfg(any(
        feature = "apply-patchset-postgres",
        feature = "apply-patchset-mysql",
        feature = "apply-patchset-sqlite",
        feature = "apply-patchset-postgres-async",
        feature = "apply-patchset-mysql-async"
    ))]
    #[test]
    fn a_diffset_name_two_tables_answer_is_refused() {
        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            r#"CREATE TABLE "Docs" (id INT PRIMARY KEY); CREATE TABLE docs (id INT PRIMARY KEY);"#,
        )
        .unwrap();

        for spelling in ["Docs", "docs", "DOCS"] {
            assert!(
                matches!(
                    table_id_by_diffset_name(&db, spelling),
                    Err(sql_traits::errors::LookupError::AmbiguousTableLookup { .. })
                ),
                "`{spelling}` reaches both tables"
            );
        }
    }

    /// subql emits an unquoted `Ledger` as `ledger`, the name PostgreSQL
    /// stores, and a pg2sqlite replica uploads it as `Ledger`, so both
    /// reach the table.
    #[cfg(any(
        feature = "apply-patchset-postgres",
        feature = "apply-patchset-mysql",
        feature = "apply-patchset-sqlite",
        feature = "apply-patchset-postgres-async",
        feature = "apply-patchset-mysql-async"
    ))]
    #[test]
    fn an_emitted_and_an_uploaded_name_reach_the_table() {
        use sqlite_diff_rs::DynTable;

        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            "CREATE TABLE Ledger (id INT PRIMARY KEY);",
        )
        .unwrap();
        let ledger = table_id::<Postgres, _>(&db, "ledger").expect("ledger exists");
        let emitted = simple_table::<Postgres, _>(&db, ledger).unwrap();

        assert_eq!(emitted.name(), "ledger");
        let resolve = |name: &str| table_id_by_diffset_name(&db, name).expect("one table at most");
        assert_eq!(resolve(emitted.name()), Some(ledger));
        assert_eq!(resolve("Ledger"), Some(ledger));
        assert_eq!(resolve("journal"), None);
    }

    /// The two spellings no lookup could reach before the comparison was
    /// the caller's.
    ///
    /// `table_id_for_name` used to document both as unreachable: a stored
    /// quoted name where the engine folds, and an unquoted stored name
    /// where the engine compares exactly. Upstream now takes the rule, so
    /// each engine answers what it answers.
    #[test]
    fn the_engine_rule_reaches_both_stored_spellings() {
        use crate::backend::{MySql, NamesStoredAsWritten, SQLite};

        let lite = ParserDB::parse::<sqlparser::dialect::SQLiteDialect>(
            r#"CREATE TABLE "Docs" (id INT PRIMARY KEY);"#,
        )
        .unwrap();
        for written in [r#""Docs""#, "Docs", "docs", r#""docs""#] {
            assert_eq!(
                table_id::<SQLite, _>(&lite, written),
                Some(0),
                "SQLite folds a table name, so `{written}` reaches the stored `Docs`"
            );
        }

        let my = ParserDB::parse::<sqlparser::dialect::MySqlDialect>(
            "CREATE TABLE Docs (id INT PRIMARY KEY);",
        )
        .unwrap();
        assert_eq!(
            table_id::<MySql<NamesStoredAsWritten>, _>(&my, "Docs"),
            Some(0)
        );
        for written in ["docs", r#""docs""#] {
            assert_eq!(
                table_id::<MySql<NamesStoredAsWritten>, _>(&my, written),
                None,
                "lower_case_table_names = 0 compares exactly, so `{written}` is another table"
            );
        }
    }

    /// The shipped MySQL adapters carry the marker too, not only the
    /// backend trait.
    ///
    /// Each of these is an associated type that used to name the default,
    /// so a Windows or macOS embedder could pick a marker and still get the
    /// Unix rule underneath. Written as a compile-time assertion because
    /// what broke was type resolution, not behaviour: naming the types is
    /// the whole test.
    #[test]
    fn the_mysql_adapters_carry_the_case_marker() {
        use crate::backend::{Backend, NamesStoredLowercased};
        use sql_traits::structs::IdentifierCase;

        fn assert_folds<B: Backend>() {
            assert_eq!(B::WRITTEN_TABLE_NAME_CASE, IdentifierCase::Folded);
            assert_eq!(B::WIRE_TABLE_NAME_CASE, IdentifierCase::Folded);
        }

        fn assert_keeps_case<B: Backend>() {
            assert_eq!(B::WRITTEN_TABLE_NAME_CASE, IdentifierCase::Exact);
            assert_eq!(B::WIRE_TABLE_NAME_CASE, IdentifierCase::Exact);
        }

        // The bind path, whose `BindDecode` is implemented on diesel's own
        // `Mysql` and therefore takes the subql backend as a parameter.
        #[cfg(feature = "diesel-typed-mysql")]
        fn bind_path_holds<C: crate::backend::MySqlTableNameCase>()
        where
            diesel::mysql::Mysql: crate::diesel_api::BindDecode<crate::backend::MySql<C>>,
        {
        }
        #[cfg(feature = "diesel-typed-mysql")]
        bind_path_holds::<NamesStoredLowercased>();

        // The executors, whose connectors carry the marker on the type.
        #[cfg(feature = "executor-diesel-mysql")]
        assert_folds::<<crate::reexec::MysqlDieselConnector<(), NamesStoredLowercased> as crate::reexec::Connector>::Backend>();
        #[cfg(feature = "executor-diesel-async-mysql")]
        assert_folds::<<crate::reexec::MysqlAsyncDieselConnector<(), crate::backend::NamesFoldedAtLookup> as crate::reexec::AsyncConnector>::Backend>();

        // The Maxwell event, wrapped because its message type is another
        // crate's and has no slot for the marker.
        assert_folds::<
            <crate::wal::MaxwellEvent<NamesStoredLowercased> as crate::backend::CdcEvent>::Backend,
        >();
        assert_keeps_case::<<crate::wal::MaxwellEvent as crate::backend::CdcEvent>::Backend>();
    }

    /// A non-default marker is usable where the default is, which is the
    /// point of carrying the setting on the type.
    ///
    /// The reviewer's own example: an engine driven by a test event whose
    /// backend is `MySql<NamesStoredLowercased>` registers a filter, which
    /// needs `SqlLiteralParse`, `Backend` and the rest to hold for every
    /// marker rather than only the default.
    #[test]
    fn a_non_default_mysql_marker_registers_a_filter() {
        use crate::backend::{MySql, NamesStoredLowercased};
        use crate::testing::TestEvent;
        use crate::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

        let db = ParserDB::parse::<sqlparser::dialect::MySqlDialect>(
            "CREATE TABLE Docs (id INT PRIMARY KEY, title TEXT);",
        )
        .unwrap();
        let mut engine: SubscriptionEngine<
            TestEvent<MySql<NamesStoredLowercased>>,
            DefaultIds,
            ParserDB,
        > = SubscriptionEngine::new(db, sqlparser::dialect::MySqlDialect {});

        let registered = engine
            .register(SubscriptionRequest::new(
                1u64,
                r#"SELECT * FROM "Docs" WHERE id = 1"#,
            ))
            .expect("the quoted name resolves where the server folds it");
        assert!(registered.served().is_some());
    }

    #[test]
    fn table_id_resolves_known_table() {
        let db = make_db();
        let tid =
            table_id::<crate::backend::Postgres, _>(&db, "orders").expect("orders table exists");
        assert_eq!(table_arity(&db, tid), Ok(3));
    }

    #[test]
    fn table_id_none_for_unknown_table() {
        let db = make_db();
        assert!(table_id::<crate::backend::Postgres, _>(&db, "no_such_table").is_none());
    }

    /// The review's reproduction, kept permanently: a quoted, case-sensitive
    /// qualified name resolves by identifier semantics, never by string
    /// splitting on dots and quotes.
    #[test]
    fn table_id_resolves_quoted_qualified_name() {
        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            r#"CREATE SCHEMA "App"; CREATE TABLE "App"."Items" (id INT PRIMARY KEY);"#,
        )
        .unwrap();
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, r#""App"."Items""#),
            Some(0)
        );
    }

    /// A dot inside a quoted identifier belongs to the identifier, never a
    /// qualifier separator.
    #[test]
    fn table_id_resolves_quoted_name_containing_a_dot() {
        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            r#"CREATE TABLE "my.table" (id INT PRIMARY KEY);"#,
        )
        .unwrap();
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, r#""my.table""#),
            Some(0)
        );
    }

    /// A doubled quote inside a quoted identifier stands for one quote.
    #[test]
    fn table_id_resolves_escaped_quotes() {
        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            r#"CREATE TABLE "we""ird" (id INT PRIMARY KEY);"#,
        )
        .unwrap();
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, r#""we""ird""#),
            Some(0)
        );
    }

    /// An unqualified name resolves through the search path, exactly as the
    /// catalog resolves every other written target.
    #[test]
    fn table_id_resolves_through_the_search_path() {
        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            "CREATE SCHEMA app; SET search_path TO app; CREATE TABLE app.docs (id INT PRIMARY KEY);",
        )
        .unwrap();
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, "docs"),
            Some(0)
        );
    }

    /// A bare spelling and its default-schema qualified spelling reach the
    /// same table.
    #[test]
    fn table_id_resolves_bare_and_qualified_spellings() {
        let db = make_db();
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, "orders"),
            Some(0)
        );
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, "public.orders"),
            Some(0)
        );
    }

    /// Text that does not spell one identifier, or a qualifier and a name,
    /// resolves to nothing.
    ///
    /// The refusals are the part of this contract a caller can trip over by
    /// passing text it did not build itself, so each spelling is named
    /// rather than sampled. A three-part name is refused because subql's
    /// catalog has no cross-database resolution to hand it to, not because
    /// the text is unreadable.
    ///
    /// The fixture stores two tables whose real names are themselves
    /// unreadable as written text, a dotted one and one carrying a quote.
    /// Without them the test cannot tell a refusal from a name that simply
    /// resolves to nothing: taking the whole text as one unquoted
    /// identifier would answer `None` for every other spelling here and
    /// still reach these two.
    #[test]
    fn table_id_refuses_text_that_is_not_one_written_name() {
        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            r#"CREATE TABLE orders (id INT PRIMARY KEY);
               CREATE TABLE "a.b.c" (id INT PRIMARY KEY);
               CREATE TABLE "we""ird" (id INT PRIMARY KEY);"#,
        )
        .unwrap();
        for text in [
            "",
            " ",
            ".",
            "orders.",
            ".orders",
            "\"orders",
            "\"orders\"x",
            "orders orders",
            "orders,",
            "public.public.orders",
            "SELECT",
            // Three parts, and the catalog does hold a table named `a.b.c`,
            // which only its quoted spelling reaches.
            "a.b.c",
            // A quote where a dot or the end of the name was required, and
            // the catalog does hold a table named `we"ird`.
            "we\"ird",
        ] {
            assert_eq!(
                table_id::<crate::backend::Postgres, _>(&db, text),
                None,
                "`{text}` does not name one table"
            );
        }
        // The spellings that do reach those two tables, so the refusals
        // above are about how the text was written and not about the
        // catalog missing them. The ids are not asserted by number: the
        // catalog orders its tables by name, not by the order the DDL
        // declared them.
        let dotted = table_id::<crate::backend::Postgres, _>(&db, r#""a.b.c""#)
            .expect("the quoted dotted name resolves");
        let quoted = table_id::<crate::backend::Postgres, _>(&db, r#""we""ird""#)
            .expect("the doubled quote resolves");
        let plain =
            table_id::<crate::backend::Postgres, _>(&db, "orders").expect("the bare name resolves");
        assert_ne!(dotted, quoted);
        assert_ne!(dotted, plain);
        assert_ne!(quoted, plain);
    }

    /// A name whose parts are spelled unquoted resolves case-insensitively,
    /// and a quoted part only matches what the catalog stored.
    #[test]
    fn table_id_reads_quoting_as_sql_would() {
        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            r#"CREATE SCHEMA app; CREATE TABLE app."Items" (id INT PRIMARY KEY);"#,
        )
        .unwrap();
        // The stored name is quoted and mixed case, so only that spelling
        // reaches it.
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, r#"app."Items""#),
            Some(0)
        );
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, r#""app"."Items""#),
            Some(0)
        );
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, r#"app."items""#),
            None
        );
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, "app.Items"),
            None
        );
    }

    /// Whitespace around a written name, which SQL's tokenizer skips.
    ///
    /// Kept separate from the refusals because this is the case where the
    /// text is a name and only its padding is in question.
    #[test]
    fn table_id_reads_a_padded_name() {
        let db = make_db();
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, " orders"),
            Some(0)
        );
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, "orders "),
            Some(0)
        );
        assert_eq!(
            table_id::<crate::backend::Postgres, _>(&db, "public . orders"),
            Some(0)
        );
    }

    #[test]
    fn table_id_in_schema_keeps_the_name_parts_separate() {
        let db = ParserDB::parse::<GenericDialect>(
            "CREATE SCHEMA east;
             CREATE SCHEMA west;
             CREATE TABLE east.orders (id INT);
             CREATE TABLE west.orders (id INT);",
        )
        .expect("DDL parses");

        let east = table_id_in_schema::<Postgres, _>(&db, Some("east"), "orders")
            .expect("east orders exists");
        let west = table_id_in_schema::<Postgres, _>(&db, Some("west"), "orders")
            .expect("west orders exists");

        assert_ne!(east, west);
    }

    #[test]
    fn column_id_resolves_each_column_to_its_ordinal() {
        let db = make_db();
        let tid = table_id::<crate::backend::Postgres, _>(&db, "orders").unwrap();
        assert_eq!(column_id::<Postgres, _>(&db, tid, "id"), Some(0));
        assert_eq!(column_id::<Postgres, _>(&db, tid, "amount"), Some(1));
        assert_eq!(column_id::<Postgres, _>(&db, tid, "status"), Some(2));
    }

    #[test]
    fn column_name_resolves_the_requested_ordinal() {
        let db = make_db();
        let table = table_id::<crate::backend::Postgres, _>(&db, "orders").expect("orders exists");

        assert_eq!(
            column_name::<Postgres, _>(&db, table, 1).as_deref(),
            Some("amount")
        );
        assert_eq!(column_name::<Postgres, _>(&db, table, 3), None);
    }

    /// PostgreSQL stores an unquoted name folded and a quoted one as written,
    /// and MySQL and SQLite store both as written, so each answers the name
    /// its own wire messages carry and its own quoted identifier reaches.
    #[test]
    fn names_are_answered_as_each_engine_stores_them() {
        use crate::backend::{MySql, SQLite};

        let db = ParserDB::parse::<GenericDialect>(
            r#"CREATE TABLE Reports (Status TEXT, "Kind" TEXT); CREATE TABLE "Notes" (id INT);"#,
        )
        .expect("DDL parses");
        let reports = table_id::<Postgres, _>(&db, "Reports").expect("Reports exists");
        let notes = table_id::<Postgres, _>(&db, r#""Notes""#).expect("Notes exists");
        let columns = |name: fn(&ParserDB, TableId, ColumnId) -> Option<String>| {
            [0, 1].map(|column| name(&db, reports, column).expect("the column has a name"))
        };
        let tables = |name: fn(&ParserDB, TableId) -> Option<String>| {
            [reports, notes].map(|table| name(&db, table).expect("the table has a name"))
        };

        assert_eq!(columns(column_name::<Postgres, _>), ["status", "Kind"]);
        assert_eq!(tables(table_name::<Postgres, _>), ["reports", "Notes"]);
        assert_eq!(columns(column_name::<MySql, _>), ["Status", "Kind"]);
        assert_eq!(tables(table_name::<MySql, _>), ["Reports", "Notes"]);
        assert_eq!(columns(column_name::<SQLite, _>), ["Status", "Kind"]);
        assert_eq!(tables(table_name::<SQLite, _>), ["Reports", "Notes"]);
    }

    #[test]
    fn column_id_is_case_insensitive_for_unquoted_lookup() {
        let db = make_db();
        let tid = table_id::<crate::backend::Postgres, _>(&db, "orders").unwrap();
        assert_eq!(column_id::<Postgres, _>(&db, tid, "AMOUNT"), Some(1));
    }

    #[test]
    fn column_id_none_for_unknown_column() {
        let db = make_db();
        let tid = table_id::<crate::backend::Postgres, _>(&db, "orders").unwrap();
        assert!(column_id::<Postgres, _>(&db, tid, "nope").is_none());
    }

    #[test]
    fn a_folded_engine_reaches_a_column_under_every_written_spelling() {
        use crate::backend::{MySql, NamesStoredAsWritten, SQLite};
        let my = ParserDB::parse::<sqlparser::dialect::MySqlDialect>(
            "CREATE TABLE docs (Owner INT PRIMARY KEY);",
        )
        .expect("DDL parses");
        let tid = table_id::<MySql<NamesStoredAsWritten>, _>(&my, "docs").unwrap();
        assert_eq!(
            column_id::<MySql<NamesStoredAsWritten>, _>(&my, tid, "\"Owner\""),
            Some(0)
        );
        assert_eq!(
            column_id::<MySql<NamesStoredAsWritten>, _>(&my, tid, "\"owner\""),
            Some(0)
        );
        assert_eq!(
            column_id::<MySql<NamesStoredAsWritten>, _>(&my, tid, "OWNER"),
            Some(0)
        );

        let lite = ParserDB::parse::<sqlparser::dialect::SQLiteDialect>(
            "CREATE TABLE docs (Owner INT PRIMARY KEY);",
        )
        .expect("DDL parses");
        let tid = table_id::<SQLite, _>(&lite, "docs").unwrap();
        assert_eq!(column_id::<SQLite, _>(&lite, tid, "\"OWNER\""), Some(0));
    }

    #[test]
    fn a_folded_catalog_holds_no_two_names_a_folded_lookup_cannot_tell_apart() {
        // The folded text lookup above relies on the catalog refusing the
        // duplicate the engine itself refuses.
        assert!(
            ParserDB::parse::<sqlparser::dialect::MySqlDialect>(
                "CREATE TABLE t (\"Col\" INT, \"COL\" INT);",
            )
            .is_err(),
            "MySQL compares column names case-insensitively and refuses the pair"
        );
    }

    #[test]
    fn primary_key_columns_returns_pk_ordinals() {
        let db = make_db();
        let tid = table_id::<crate::backend::Postgres, _>(&db, "orders").unwrap();
        assert_eq!(primary_key_columns(&db, tid), Ok(vec![0]));
    }

    #[test]
    fn primary_key_columns_empty_when_no_pk() {
        let db = ParserDB::parse::<GenericDialect>("CREATE TABLE t (a INT, b TEXT);")
            .expect("DDL parses");
        let tid = table_id::<crate::backend::Postgres, _>(&db, "t").unwrap();
        assert_eq!(primary_key_columns(&db, tid), Ok(vec![]));
    }

    /// The identifier rule for a column lookup is upstream's, and it is not a
    /// string compare: the lookup text is read as SQL would read it. A quoted
    /// lookup of an already folded spelling reaches a bare column, so `"id"`
    /// and `id` answer the same ordinal, while `"ID"` answers the separately
    /// declared quoted column beside it.
    #[test]
    fn column_id_reads_the_lookup_as_sql_would() {
        let db = ParserDB::parse::<GenericDialect>(
            r#"CREATE TABLE mixed (id INT, "ID" INT, amount INT);"#,
        )
        .expect("DDL parses");
        let tid = table_id::<crate::backend::Postgres, _>(&db, "mixed").expect("mixed exists");

        assert_eq!(column_id::<Postgres, _>(&db, tid, "id"), Some(0));
        assert_eq!(column_id::<Postgres, _>(&db, tid, "\"id\""), Some(0));
        assert_eq!(column_id::<Postgres, _>(&db, tid, "\"ID\""), Some(1));
        assert_eq!(
            column_id::<Postgres, _>(&db, tid, "ID"),
            Some(0),
            "an unquoted lookup folds, so it reaches the bare column"
        );
        // And the inverse answers the stored spelling of each.
        assert_eq!(
            column_name::<Postgres, _>(&db, tid, 0).as_deref(),
            Some("id")
        );
        assert_eq!(
            column_name::<Postgres, _>(&db, tid, 1).as_deref(),
            Some("ID")
        );
    }

    /// A composite key declared in an order the columns do not follow comes
    /// back in key order. Sorting the ordinals, or reading the columns rather
    /// than the key, answers `[0, 2]` and pairs every key value with the wrong
    /// column.
    #[test]
    fn primary_key_columns_keeps_the_declared_key_order() {
        let db = ParserDB::parse::<GenericDialect>(
            "CREATE TABLE lots (id INT, amount INT, status TEXT, PRIMARY KEY (status, id));",
        )
        .expect("DDL parses");
        let tid = table_id::<crate::backend::Postgres, _>(&db, "lots").expect("lots exists");

        assert_eq!(primary_key_columns(&db, tid), Ok(alloc::vec![2, 0]));
    }
    /// A table id the catalog does not know is a typed refusal on every
    /// metadata helper, never a silent empty or false answer.
    #[test]
    fn unknown_table_id_is_a_typed_error() {
        let db = make_db();
        let missing: TableId = 99;
        assert_eq!(
            table_arity(&db, missing),
            Err(crate::CatalogError::UnknownTable(missing))
        );
        assert_eq!(
            table_has_rls(&db, missing),
            Err(crate::CatalogError::UnknownTable(missing))
        );
        assert_eq!(
            primary_key_columns(&db, missing),
            Err(crate::CatalogError::UnknownTable(missing))
        );
        assert_eq!(
            simple_table::<Postgres, _>(&db, missing).unwrap_err(),
            crate::CatalogError::UnknownTable(missing)
        );
        assert!(matches!(
            stored_table_name::<crate::backend::Postgres, _>(&db, missing),
            Err(crate::CatalogError::UnknownTable(id)) if id == missing
        ));
        assert_eq!(
            table_name::<crate::backend::Postgres, _>(&db, missing),
            None
        );
    }

    #[test]
    fn schema_fingerprint_round_trips_for_same_schema() {
        let db_a = make_db();
        let db_b = make_db();
        let tid_a = table_id::<crate::backend::Postgres, _>(&db_a, "orders").unwrap();
        let tid_b = table_id::<crate::backend::Postgres, _>(&db_b, "orders").unwrap();
        let fp_a = schema_fingerprint(&db_a, tid_a).unwrap().unwrap();
        let fp_b = schema_fingerprint(&db_b, tid_b).unwrap().unwrap();
        assert_eq!(fp_a, fp_b);
    }

    #[test]
    fn schema_fingerprint_differs_for_different_schemas() {
        let db_a = make_db();
        let db_b = ParserDB::parse::<GenericDialect>(
            "CREATE TABLE orders (id INT PRIMARY KEY, total INT, status TEXT);",
        )
        .unwrap();
        let tid_a = table_id::<crate::backend::Postgres, _>(&db_a, "orders").unwrap();
        let tid_b = table_id::<crate::backend::Postgres, _>(&db_b, "orders").unwrap();
        let fp_a = schema_fingerprint(&db_a, tid_a).unwrap().unwrap();
        let fp_b = schema_fingerprint(&db_b, tid_b).unwrap().unwrap();
        assert_ne!(fp_a, fp_b);
    }

    #[test]
    fn schema_fingerprint_none_for_unknown_table() {
        let db = make_db();
        assert!(schema_fingerprint(&db, 9_999).unwrap().is_none());
    }

    #[test]
    fn column_scalar_kind_classifies_temporal_columns_through_ddl() {
        // Postgres spellings must classify precisely, because `PgAdapter`
        // dispatches native temporal binds off the resolved `ScalarKind`.
        let pg = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            "CREATE TABLE e (id INT PRIMARY KEY, ts TIMESTAMP, tstz TIMESTAMPTZ, d DATE, t TIME);",
        )
        .unwrap();
        let tid = table_id::<crate::backend::Postgres, _>(&pg, "e").unwrap();
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&pg, tid, 1),
            Some(ScalarFamily::Timestamp.into())
        );
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&pg, tid, 2),
            Some(ScalarFamily::TimestampTz.into())
        );
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&pg, tid, 3),
            Some(ScalarFamily::Date.into())
        );
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&pg, tid, 4),
            Some(ScalarFamily::Time.into())
        );

        // MySQL spellings, including `DATETIME` and `BIGINT UNSIGNED`.
        // `DATETIME` classifies as a wall-clock `Timestamp`, and `BIGINT
        // UNSIGNED` folds into the integer family.
        let my = ParserDB::parse::<sqlparser::dialect::MySqlDialect>(
            "CREATE TABLE e (id INT PRIMARY KEY, dt DATETIME, ts TIMESTAMP, d DATE, t TIME, big BIGINT UNSIGNED);",
        )
        .unwrap();
        let tid = table_id::<crate::backend::Postgres, _>(&my, "e").unwrap();
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&my, tid, 1),
            Some(ScalarFamily::Timestamp.into())
        );
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&my, tid, 2),
            Some(ScalarFamily::Timestamp.into())
        );
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&my, tid, 3),
            Some(ScalarFamily::Date.into())
        );
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&my, tid, 4),
            Some(ScalarFamily::Time.into())
        );
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&my, tid, 5),
            Some(ScalarFamily::Int.into())
        );
    }

    #[test]
    fn an_enumerated_column_classifies_as_its_labels_in_declared_order() {
        use crate::backend::{ColumnComparisonOf, DeclaredType, ScalarKind};

        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            "CREATE SCHEMA authz;
             CREATE TYPE authz.team_role AS ENUM ('member', 'admin');
             CREATE TABLE team_members (team_id INT, user_id INT, team_role authz.team_role NOT NULL, roles authz.team_role[], PRIMARY KEY (team_id, user_id));",
        )
        .unwrap();
        let table = table_id::<Postgres, _>(&db, "team_members").unwrap();
        let role = column_id::<Postgres, _>(&db, table, "team_role").unwrap();
        let roles = column_id::<Postgres, _>(&db, table, "roles").unwrap();

        let enumerated = Some(ScalarKind::Builtin(DeclaredType::Enum));
        assert_eq!(
            column_scalar_kind::<Postgres, _>(&db, table, role),
            enumerated
        );
        assert_eq!(
            column_array_element_kind::<Postgres, _>(&db, table, roles),
            enumerated
        );
        let comparison: ColumnComparisonOf<Postgres> =
            column_comparison::<Postgres, _>(&db, table, role).unwrap();
        assert_eq!(
            comparison.labels.as_deref(),
            Some(&["member".to_string(), "admin".to_string()][..])
        );

        // MySQL compares an `ENUM` with a string under the column's
        // collation, which a label comparison does not reproduce.
        assert_eq!(
            column_scalar_kind::<crate::backend::MySql, _>(&db, table, role),
            None
        );
    }

    #[test]
    fn column_comparison_preserves_postgres_collation_facts() {
        use crate::backend::{ColumnCollation, ColumnComparisonOf};

        let db = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
            "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
             CREATE TABLE labels (name TEXT COLLATE ci);",
        )
        .unwrap();
        let table = table_id::<crate::backend::Postgres, _>(&db, "labels").unwrap();

        let column: ColumnComparisonOf<Postgres> =
            column_comparison::<Postgres, _>(&db, table, 0).unwrap();
        assert_eq!(column.kind, ScalarFamily::String.into());
        assert_eq!(column.declared_type, "TEXT");
        let ColumnCollation::Named(collation) = column.collation else {
            panic!("expected named collation")
        };
        assert_eq!(collation.name().name(), "ci");
        assert_eq!(collation.postgres_deterministic(), Some(false));
    }

    #[test]
    fn column_comparison_distinguishes_default_and_unknown_collations() {
        use crate::backend::{ColumnCollation, ColumnComparisonOf};

        let default_db = ParserDB::parse::<sqlparser::dialect::SQLiteDialect>(
            "CREATE TABLE labels (name TEXT);",
        )
        .unwrap();
        let table = table_id::<crate::backend::Postgres, _>(&default_db, "labels").unwrap();
        let column: ColumnComparisonOf<crate::backend::SQLite> =
            column_comparison::<crate::backend::SQLite, _>(&default_db, table, 0).unwrap();
        assert_eq!(column.collation, ColumnCollation::DatabaseDefault);

        let unknown_db = ParserDB::parse::<sqlparser::dialect::MySqlDialect>(
            "CREATE TABLE labels (name TEXT CHARACTER SET utf8mb4);",
        )
        .unwrap();
        let table = table_id::<crate::backend::Postgres, _>(&unknown_db, "labels").unwrap();
        let column: ColumnComparisonOf<crate::backend::MySql> =
            column_comparison::<crate::backend::MySql, _>(&unknown_db, table, 0).unwrap();
        assert_eq!(column.collation, ColumnCollation::Unknown);
    }
}
