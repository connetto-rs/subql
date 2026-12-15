//! Adapters between the compact ids a program names and the `sql-traits`
//! catalog model, which identifies tables and columns by `usize`.

use crate::backend::{Backend, ColumnComparison, ColumnComparisonOf, ScalarKind, ScalarKindOf};
use crate::{ColumnId, TableId};
use alloc::string::String;
use alloc::vec::Vec;
use sql_traits::{
    prelude::{ColumnLike, DataTypeLike, DatabaseLike, EnumerationKind, TableLike},
    structs::TargetName,
    utils::scalar_family::scalar_family,
};

/// Resolve a table name, written as SQL, to the compact [`TableId`].
///
/// The text is read by [`TargetName::parse`], so a dot separates the
/// qualifier only outside quotes and a doubled quote stands for one.
/// Resolution is the catalog's own [`DatabaseLike::resolve_target_table`]:
/// an unqualified name resolves through the search path, and a table stored
/// without a schema resides in the default schema.
///
/// What the quoting means is the engine's, through
/// [`Backend::WRITTEN_TABLE_NAME_CASE`].
///
/// Returns `None` when the text is not one valid identifier or a
/// qualified pair, when the catalog holds no such table, when the name is
/// ambiguous across the search path, or when the table's index exceeds
/// `u32::MAX`. The cases are indistinguishable to callers, whose question
/// is "which compact id, if any".
#[must_use]
pub fn table_id<B: Backend, DB: DatabaseLike>(database: &DB, table_name: &str) -> Option<TableId> {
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
/// [`Backend::WRITTEN_TABLE_NAME_CASE`].
#[must_use]
pub fn table_id_for_name<B: Backend, DB: DatabaseLike>(
    database: &DB,
    target: TargetName<'_>,
) -> Option<TableId> {
    let table = database
        .resolve_target_table(target, B::WRITTEN_TABLE_NAME_CASE)
        .ok()??;
    let id = database.table_id(table)?;
    u32::try_from(id).ok()
}

/// Resolve a column name within a table to the compact [`ColumnId`].
///
/// The name is read under the engine's own column comparison,
/// [`Backend::COLUMN_NAME_CASE`],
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
pub fn column_id<B: Backend, DB: DatabaseLike>(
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
/// [`Backend::COLUMN_NAME_CASE`].
/// PostgreSQL keeps a delimited identifier as written, so `"Owner"` and
/// `owner` are two columns. MySQL and SQLite fold it, so a written
/// `"Owner"` reaches a column declared `Owner`, and refusing there would
/// refuse a filter the engine answers.
///
/// **Complexity**: O(n) per call where `n = table.number_of_columns()`, the
/// same walk [`column_id`] performs.
#[must_use]
pub fn column_id_for_name<B: Backend, DB: DatabaseLike>(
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

/// Resolve a column's declared SQL type into its runtime [`ScalarKind`].
///
/// Builtin classification comes directly from sql-traits before the custom
/// fallback runs.
///
/// Returns `None` when the table / column id is unknown or when the
/// declared type doesn't match any supported scalar (compiler surfaces
/// this as [`crate::CompileError::UnsupportedSql`]).
#[must_use]
pub fn column_scalar_kind<B: Backend, DB: DatabaseLike>(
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
pub fn column_array_element_kind<B: Backend, DB: DatabaseLike>(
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

/// Returns the scalar and comparison facts for one group-key column.
#[must_use]
pub fn column_comparison<B: Backend, DB: DatabaseLike>(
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
fn classify_data_type<B: Backend, DB: DatabaseLike>(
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

/// Classify a declared SQL type into its runtime [`ScalarKind`].
///
/// Builtins first, then the backend's custom fallback. The type-only core
/// of [`column_scalar_kind`], for callers that already hold the column.
pub fn classify_scalar_kind<B: Backend>(declared_type: &str) -> Option<ScalarKindOf<B>> {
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
