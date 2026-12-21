//! Shapes of PostgreSQL test tables.

use crate::backend::Pg18;
use crate::drift::shape::TableShape;
use sql_traits::prelude::{DatabaseLike, SqlparserDialect};

/// The shape of the table `ddl` declares under `dialect`.
pub fn shape_of(dialect: &dyn sqlparser::dialect::Dialect, ddl: &str) -> TableShape {
    let database = crate::testdb::database(ddl);
    let table = database.tables().next().expect("one table");
    let mut shape = TableShape::from_table::<Pg18>(table, &database).expect("shape builds");
    shape.dialect = SqlparserDialect::of(dialect);
    shape
}
