//! Catalog metadata indexed once, shared by the patchset adapters.
//!
//! [`sqlite_diff_rs::Adapter`] resolves `(table_name, column_index)` for
//! every adapted cell. Walking the catalog for each cell scales with the
//! whole schema, so each adapter builds this index at construction and
//! answers every lookup with one hash lookup and one slice index.

use crate::backend::{Backend, PgVersion, Postgres};
use alloc::borrow::Cow;
use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::hash::{BuildHasher as _, Hasher as _};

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
pub struct ColumnIndex<'db, DB: DatabaseLike> {
    /// Whether names compare without ASCII case, as SQLite compares them.
    caseless: bool,
    hasher: hashbrown::DefaultHashBuilder,
    tables: hashbrown::HashTable<IndexedTable<'db, DB>>,
}

/// One table's stored name and its columns in ordinal order.
#[derive(Debug)]
struct IndexedTable<'db, DB: DatabaseLike> {
    name: Cow<'db, str>,
    columns: Vec<IndexedColumn<'db, DB>>,
}

/// A column and the name the engine stores for it.
#[derive(Debug)]
struct IndexedColumn<'db, DB: DatabaseLike> {
    column: &'db DB::Column,
    name: Cow<'db, str>,
}

impl<'db, DB: DatabaseLike> ColumnIndex<'db, DB> {
    /// Walk the catalog once and index it under the names the PostgreSQL
    /// stores.
    ///
    /// # Errors
    /// [`CatalogError::Lookup`](crate::CatalogError::Lookup) when the
    /// catalog fails to yield a table's columns.
    pub fn new<V: PgVersion + 'static>(catalog: &'db DB) -> Result<Self, crate::CatalogError> {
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
            let name = crate::catalog_helpers::stored_name_of::<V, _>(table).name;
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
    pub fn column_at(&self, table_name: &str, index: usize) -> Option<&'db DB::Column> {
        Some(self.table(table_name)?.columns.get(index)?.column)
    }

    /// The name the engine stores for the column at `index` of
    /// `table_name`, which is the name its SQL quotes, or `None` where
    /// [`Self::column_at`] answers `None`.
    pub fn column_name_at(&self, table_name: &str, index: usize) -> Option<&str> {
        Some(&self.table(table_name)?.columns.get(index)?.name)
    }

    fn table(&self, table_name: &str) -> Option<&IndexedTable<'db, DB>> {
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
    refusal(alloc::format!(
        "column {column_index} of table {table_name} is not in the catalog"
    ))
}

/// The refusal for a wire value whose shape the target column cannot take.
///
/// Shared by every adapter, so one column carries one message wherever it is
/// refused.
#[cfg(any(test, feature = "apply-patchset-postgres"))]
pub fn bind_error(column: &str, expected: &str, got: &str) -> DieselError {
    refusal(alloc::format!(
        "column `{column}` expects {expected}, got {got}"
    ))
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

#[cfg(test)]
mod tests {
    use super::{bind_error, shape_of, unknown_column_error, ColumnIndex};
    use crate::backend::Pg18;
    use alloc::string::{String, ToString as _};
    use alloc::vec::Vec;
    use sql_traits::prelude::{ColumnLike, DatabaseLike, TableLike as _};
    use sql_traits::structs::ParserDB;
    use sqlite_diff_rs::Value;
    use sqlparser::dialect::PostgreSqlDialect;

    /// Every adapter refuses a mismatched cell with the same sentence, naming
    /// the column, the shape it takes and the shape it got.
    #[test]
    fn a_refused_bind_names_the_column_the_expectation_and_the_shape() {
        assert_eq!(
            bind_error("active", "INTEGER or NULL", "TEXT").to_string(),
            "column `active` expects INTEGER or NULL, got TEXT"
        );
        assert_eq!(
            unknown_column_error("things", 3).to_string(),
            "column 3 of table things is not in the catalog"
        );
    }

    /// The wire shape a refusal reports, one name per SQLite storage class.
    #[test]
    fn every_wire_shape_has_a_name() {
        let shapes: [Value<String, Vec<u8>>; 5] = [
            Value::Null,
            Value::Integer(1),
            Value::Real(1.0),
            Value::Text("a".to_string()),
            Value::Blob(Vec::new()),
        ];
        let named: Vec<&str> = shapes.iter().map(shape_of).collect();
        assert_eq!(named, ["NULL", "INTEGER", "REAL", "TEXT", "BLOB"]);
    }

    /// Two schemas may declare the same bare table name. The index answers
    /// with the columns of the first such table the catalog yields, matching
    /// the linear scan it replaced, never with the last one's.
    #[test]
    fn the_first_table_with_a_bare_name_wins() {
        fn names<'db>(
            db: &'db ParserDB,
            table: &'db <ParserDB as DatabaseLike>::Table,
        ) -> Vec<&'db str> {
            table
                .columns(db)
                .expect("the fixture catalog yields its columns")
                .map(ColumnLike::column_name)
                .collect()
        }

        let db = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE SCHEMA a; CREATE SCHEMA b; \
             CREATE TABLE a.items (id INT PRIMARY KEY, left_text TEXT); \
             CREATE TABLE b.items (id INT PRIMARY KEY, right_num INT);",
        )
        .expect("the fixture DDL parses");

        let mut items = db.tables().filter(|table| table.table_name() == "items");
        let first = names(&db, items.next().expect("the catalog holds a.items"));
        let last = names(&db, items.next().expect("the catalog holds b.items"));
        assert_ne!(
            first, last,
            "the fixture's two tables must differ for the tie-break to be visible"
        );

        let index = ColumnIndex::new::<Pg18>(&db).expect("the catalog indexes");
        let indexed: Vec<&str> = (0..first.len())
            .map(|position| {
                index
                    .column_at("items", position)
                    .expect("the index holds one items table")
                    .column_name()
            })
            .collect();
        assert_eq!(indexed, first, "the first table yielded wins the bare name");
        assert!(
            index.column_at("items", first.len()).is_none(),
            "a position past the winning table's width is out of range"
        );
    }

    const MIXED_CASE: &str = "CREATE TABLE Orders (Id INT PRIMARY KEY, Status TEXT);";

    /// PostgreSQL stores an unquoted `Orders` as `orders`, the name its change
    /// messages carry.
    #[test]
    fn a_postgres_index_answers_the_folded_name_only() {
        let db =
            ParserDB::parse(&PostgreSqlDialect {}, MIXED_CASE).expect("the fixture DDL parses");
        let index = ColumnIndex::new::<Pg18>(&db).expect("the catalog indexes");
        assert_eq!(index.column_name_at("orders", 1), Some("status"));
        assert!(
            index.column_at("Orders", 1).is_none(),
            "PostgreSQL compares a stored name exactly"
        );
    }

    #[test]
    fn a_postgres_index_preserves_quoted_names() {
        let catalog = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE \"Orders\" (\"Id\" INT PRIMARY KEY, \"Status\" TEXT);",
        )
        .expect("the fixture DDL parses");
        let index = ColumnIndex::new::<Pg18>(&catalog).expect("the catalog indexes");
        assert_eq!(index.column_name_at("Orders", 1), Some("Status"));
        assert!(index.column_at("orders", 1).is_none());
    }

    /// Tables stay reachable after the index grows.
    #[test]
    fn every_table_is_found_after_the_index_grows() {
        let db = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE Alpha (A INT); CREATE TABLE Beta (B INT); \
             CREATE TABLE Gamma (C INT); CREATE TABLE Delta (D INT); \
             CREATE TABLE Epsilon (E INT);",
        )
        .expect("the fixture DDL parses");
        let index = ColumnIndex::new::<Pg18>(&db).expect("the catalog indexes");
        for (table, column) in [
            ("alpha", "a"),
            ("beta", "b"),
            ("gamma", "c"),
            ("delta", "d"),
            ("epsilon", "e"),
        ] {
            assert_eq!(index.column_name_at(table, 0), Some(column), "`{table}`");
        }
    }
}
