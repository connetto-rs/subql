//! The shape of a test table under the backend each dialect is judged by.

use sql_traits::prelude::{DatabaseLike, SqlparserDialect};
use sql_traits::structs::ParserDB;
use sql_traits::traits::ParserDialect;

use crate::backend::{MySql, Postgres, SQLite};
use crate::drift::shape::TableShape;

/// The shape of the one table `ddl` declares under `dialect`.
///
/// A dialect subql ships no backend for keeps its declared type names, as
/// SQLite's backend does, and its own collation rules.
pub fn shape_of(dialect: &'static dyn ParserDialect<ParserDB>, ddl: &str) -> TableShape {
    let db = ParserDB::parse(dialect, ddl).expect("DDL parses");
    let table = db.tables().next().expect("one table");
    let classified = SqlparserDialect::of(dialect);
    let mut shape = match classified {
        SqlparserDialect::PostgreSql => TableShape::from_table::<Postgres, _>(table, &db),
        SqlparserDialect::MySql => TableShape::from_table::<MySql, _>(table, &db),
        _ => TableShape::from_table::<SQLite, _>(table, &db),
    }
    .expect("shape builds");
    shape.dialect = classified;
    shape
}
