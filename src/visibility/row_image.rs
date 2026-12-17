//! One version of a row as `rlsish` reads it, each column as PostgreSQL's text
//! input reads it back.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use rlsish::Image;
use sql_traits::prelude::{ColumnLike, DataTypeLike, DatabaseLike, TableLike};

use super::judging::JudgeError;
use super::RowView;
use crate::backend::pg_text::{self, CellText};
use crate::backend::{ArrayCell, PgVersion, Postgres};
use crate::{CatalogError, ColumnId, TableId};

/// `row` of `table` as an [`Image`], keyed by the names PostgreSQL stores for
/// its columns, each column's cell read from the column of `row` that
/// `carried` names at its position.
///
/// A column whose cell has no spelling PostgreSQL reads back as the same value
/// is left out, as is a cell the view did not carry and a column `carried`
/// names no column of `row` for, and `rlsish` reads a column left out as
/// unknown.
///
/// # Errors
///
/// [`JudgeError::Catalog`] when the catalog cannot list the table's columns,
/// [`JudgeError::Cell`] when a carried cell does not decode.
pub fn image_of<DB, R, V>(
    database: &DB,
    table_id: TableId,
    table: &DB::Table,
    carried: &[Option<ColumnId>],
    row: &R,
) -> Result<Image, JudgeError>
where
    DB: DatabaseLike,
    R: RowView<Backend = Postgres<V>> + ?Sized,
    V: PgVersion + 'static,
{
    let columns = table
        .columns(database)
        .map_err(|error| CatalogError::Lookup {
            table_id,
            error: Box::new(error),
        })?;
    let mut cells: Vec<(String, Option<String>)> = Vec::new();
    for (column, &id) in columns.zip(carried) {
        let Some(id) = id else {
            continue;
        };
        let array = column.data_type(database).array_element(database).is_some();
        let cell = if array {
            array_cell(&row.list_at(id)?)
        } else {
            pg_text::cell_text(&row.value_at(id)?)
        };
        if let Some(cell) = cell {
            cells.push((column.stored_column_name().into_owned(), cell.into_text()));
        }
    }
    Ok(cells.into_iter().collect())
}

/// The array literal of one array cell, read as [`pg_text::cell_text`]
/// reads a scalar.
fn array_cell<V: PgVersion + 'static>(cell: &ArrayCell<Postgres<V>>) -> Option<CellText> {
    match cell {
        ArrayCell::Missing => None,
        ArrayCell::Null => Some(CellText::Null),
        ArrayCell::Elements(elements) => pg_text::array_text(elements).map(CellText::Text),
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::PostgreSqlDialect;

    use super::image_of;
    use crate::backend::{Postgres, Value};
    use crate::catalog_helpers;
    use crate::testing::TestEvent;
    use crate::visibility::EventRow;

    #[test]
    fn an_image_names_each_column_as_postgres_stores_it() {
        let database = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE docs (Id INT PRIMARY KEY, \"Owner\" TEXT);",
        )
        .expect("the schema parses");
        let docs = catalog_helpers::table_id::<Postgres, _>(&database, "docs").expect("docs");
        let table = catalog_helpers::lookup_table(&database, docs).expect("docs");
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())]);
        let row = EventRow::current(&event, &database).expect("an insert carries a post-image");
        let carried = [Some(0), Some(1)];
        let image = image_of(&database, docs, table, &carried, &row).expect("the row has an image");
        assert_eq!(image.value("id"), Some(Some("4")));
        assert_eq!(image.value("Owner"), Some(Some("alice")));
    }

    /// An array cell is spelled as the literal `array_in` reads back, a
    /// `NULL` array as `NULL`, and an array cell the row did not carry is
    /// left out of the image.
    #[test]
    fn an_image_spells_each_array_cell_or_leaves_it_out() {
        use crate::backend::ArrayCell;
        use crate::visibility::RowView;
        use crate::{ColumnId, TableId, ValueError};

        struct Arrays(TableId);
        impl RowView for Arrays {
            type Backend = Postgres;
            fn table_id(&self) -> TableId {
                self.0
            }
            fn value_at(&self, _: ColumnId) -> Result<Value<Postgres>, ValueError> {
                Ok(Value::Int(4))
            }
            fn list_at(&self, column: ColumnId) -> Result<ArrayCell<Postgres>, ValueError> {
                Ok(match column {
                    1 => ArrayCell::Elements(vec![Value::String("a\"b".into()), Value::Null]),
                    2 => ArrayCell::Null,
                    _ => ArrayCell::Missing,
                })
            }
        }

        let database = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE docs (id INT PRIMARY KEY, tags TEXT[], scores INT[], extra INT[]);",
        )
        .expect("the schema parses");
        let docs = catalog_helpers::table_id::<Postgres, _>(&database, "docs").expect("docs");
        let table = catalog_helpers::lookup_table(&database, docs).expect("docs");
        let carried = [Some(0), Some(1), Some(2), Some(3)];
        let image = image_of(&database, docs, table, &carried, &Arrays(docs))
            .expect("the row has an image");
        assert_eq!(image.value("id"), Some(Some("4")));
        assert_eq!(image.value("tags"), Some(Some(r#"{"a\"b",NULL}"#)));
        assert_eq!(image.value("scores"), Some(None));
        assert_eq!(image.value("extra"), None);
    }
}
