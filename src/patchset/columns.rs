//! Catalog metadata indexed once, shared by the patchset adapters.
//!
//! [`sqlite_diff_rs::Adapter`] resolves `(table_name, column_index)` for
//! every adapted cell. Walking the catalog for each cell scales with the
//! whole schema, so each adapter builds this index at construction and
//! answers every lookup with one hash lookup and one slice index.

use crate::backend::{Backend, PgVersion, Postgres};
use core::hash::{BuildHasher as _, Hasher as _};
use std::borrow::Cow;

use diesel::result::Error as DieselError;
use sql_traits::prelude::{DatabaseLike, TableLike};
use sql_traits::structs::IdentifierCase;
#[cfg(any(test, feature = "apply-patchset-postgres"))]
use sqlite_diff_rs::Value as WireValue;

/// The columns of every catalog table, keyed by the table's bare name as
/// the engine given to [`ColumnIndex::new`] stores it, and compared as that
/// engine compares table names.
///
/// When two tables answer the same name, the first table the catalog
/// yields wins, matching the linear scan this index replaced.
#[derive(Debug)]
pub struct ColumnIndex<'db> {
    /// Whether names compare without ASCII case, as SQLite compares them.
    caseless: bool,
    hasher: hashbrown::DefaultHashBuilder,
    tables: hashbrown::HashTable<IndexedTable<'db>>,
}

/// One table's stored name and its columns in ordinal order.
#[derive(Debug)]
struct IndexedTable<'db> {
    name: Cow<'db, str>,
    columns: Vec<IndexedColumn<'db>>,
}

/// A column and the name the engine stores for it.
#[derive(Debug)]
struct IndexedColumn<'db> {
    column: &'db pg_diesel::model_metadata::PgColumn,
    name: Cow<'db, str>,
}

impl<'db> ColumnIndex<'db> {
    /// Walk the catalog once and index it under the names the PostgreSQL
    /// stores.
    ///
    /// # Errors
    /// [`CatalogError::Lookup`](crate::CatalogError::Lookup) when the
    /// catalog fails to yield a table's columns.
    pub fn new<V: PgVersion + 'static>(
        catalog: &'db crate::PgDieselDatabase,
    ) -> Result<Self, crate::CatalogError> {
        let mut index = Self {
            caseless: matches!(
                <Postgres<V> as Backend>::WIRE_TABLE_NAME_CASE,
                IdentifierCase::Folded
            ),
            hasher: hashbrown::DefaultHashBuilder::default(),
            tables: hashbrown::HashTable::new(),
        };
        for table in catalog.tables() {
            let columns = table
                .columns(catalog)
                .map_err(|error| crate::CatalogError::Lookup {
                    table_id: catalog
                        .table_id(table)
                        .and_then(|id| u32::try_from(id).ok())
                        .unwrap_or(u32::MAX),
                    error: Box::new(error),
                })?
                .map(|column| IndexedColumn {
                    column,
                    name: crate::catalog_helpers::stored_column_name::<V, _>(column),
                })
                .collect();
            let name = crate::catalog_helpers::stored_name_of::<V>(table).name;
            if index.table(&name).is_none() {
                let hash = name_hash(&index.hasher, &name);
                index
                    .tables
                    .insert_unique(hash, IndexedTable { name, columns }, |entry| {
                        name_hash(&index.hasher, &entry.name)
                    });
            }
        }
        Ok(index)
    }

    /// The column at `index` of `table_name`, or `None` when the catalog
    /// knows no such table or the index is out of range.
    pub fn column_at(
        &self,
        table_name: &str,
        index: usize,
    ) -> Option<&'db pg_diesel::model_metadata::PgColumn> {
        Some(self.table(table_name)?.columns.get(index)?.column)
    }

    /// The name the engine stores for the column at `index` of
    /// `table_name`, which is the name its SQL quotes, or `None` where
    /// [`Self::column_at`] answers `None`.
    pub fn column_name_at(&self, table_name: &str, index: usize) -> Option<&str> {
        Some(&self.table(table_name)?.columns.get(index)?.name)
    }

    fn table(&self, table_name: &str) -> Option<&IndexedTable<'db>> {
        self.tables
            .find(name_hash(&self.hasher, table_name), |entry| {
                if self.caseless {
                    entry.name.eq_ignore_ascii_case(table_name)
                } else {
                    entry.name == table_name
                }
            })
    }
}

/// Hash `name` without ASCII case, so names that compare equal under
/// either rule land in one bucket.
fn name_hash(hasher: &hashbrown::DefaultHashBuilder, name: &str) -> u64 {
    let mut state = hasher.build_hasher();
    for byte in name.bytes() {
        state.write_u8(byte.to_ascii_lowercase());
    }
    state.finish()
}

/// The refusal for a bind against a column the catalog does not know.
///
/// [`sqlite_diff_rs::Adapter::column_name`] has no failure channel, so the
/// same missed lookup there can only answer an empty string. The bind path
/// carries a `Result` and refuses explicitly instead of binding a default
/// into a statement that is already wrong.
pub fn unknown_column_error(table_name: &str, column_index: usize) -> DieselError {
    refusal(format!(
        "column {column_index} of table {table_name} is not in the catalog"
    ))
}

/// The refusal for a wire value whose shape the target column cannot take.
///
/// Shared by every adapter, so one column carries one message wherever it is
/// refused.
#[cfg(any(test, feature = "apply-patchset-postgres"))]
pub fn bind_error(column: &str, expected: &str, got: &str) -> DieselError {
    refusal(format!("column `{column}` expects {expected}, got {got}"))
}

/// Name the SQLite wire shape of a value for use in a refusal.
#[cfg(any(test, feature = "apply-patchset-postgres"))]
pub const fn shape_of<S, B>(value: &WireValue<S, B>) -> &'static str {
    match value {
        WireValue::Null => "NULL",
        WireValue::Integer(_) => "INTEGER",
        WireValue::Real(_) => "REAL",
        WireValue::Text(_) => "TEXT",
        WireValue::Blob(_) => "BLOB",
    }
}

/// The decimal a replica's integer count of minor units stands for at
/// `scale`, or `None` for NULL, refusing every other wire shape.
///
/// A pg2sqlite replica stores a `NUMERIC(p,s)` column as `value × 10^s`, so
/// `1250` at scale 2 is `12.50`.
#[cfg(feature = "apply-patchset-postgres")]
pub fn minor_units<S, B>(
    column: &str,
    value: &WireValue<S, B>,
    scale: u32,
) -> Result<Option<bigdecimal::BigDecimal>, DieselError> {
    match value {
        WireValue::Integer(count) => Ok(Some(bigdecimal::BigDecimal::new(
            (*count).into(),
            i64::from(scale),
        ))),
        WireValue::Null => Ok(None),
        other => Err(bind_error(
            column,
            "minor-units INTEGER or NULL",
            shape_of(other),
        )),
    }
}

fn refusal(message: String) -> DieselError {
    DieselError::QueryBuilderError(Box::new(BindRefusal::Refused(message)))
}

/// A bind the adapter refuses, carrying the message the caller sees.
#[derive(Debug, Clone, thiserror::Error)]
enum BindRefusal {
    #[error("{0}")]
    Refused(String),
}
