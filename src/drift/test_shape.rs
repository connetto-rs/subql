//! Shapes of PostgreSQL test tables.

use sql_traits::prelude::{DatabaseLike, SqlparserDialect};
use sql_traits::structs::ParserDB;
use sql_traits::traits::ParserDialect;

use crate::backend::Postgres;
use crate::drift::shape::TableShape;

/// The shape of the table `ddl` declares under `dialect`.
pub fn shape_of(dialect: &'static dyn ParserDialect<ParserDB>, ddl: &str) -> TableShape {
    let database = ParserDB::parse(dialect, ddl).expect("DDL parses");
    let table = database.tables().next().expect("one table");
    let mut shape = TableShape::from_table::<Postgres, _>(table, &database).expect("shape builds");
    shape.dialect = SqlparserDialect::of(dialect);
    shape
}
