//! One version of a row as `rlsish` reads it, each column as PostgreSQL's text
//! input reads it back.

use pg_diesel::model_metadata::PgTable;
use pg_diesel::PgDieselDatabase;
use rlsish::Image;
use sql_traits::prelude::{ColumnLike, DataTypeLike, TableLike};

use super::judging::JudgeError;
use super::RowView;
use crate::backend::pg_text::{self, CellText};
use crate::backend::{ArrayCell, PgVersion};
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
pub fn image_of<R, V>(
    database: &PgDieselDatabase,
    table_id: TableId,
    table: &PgTable,
    carried: &[Option<ColumnId>],
    row: &R,
) -> Result<Image, JudgeError>
where
    R: RowView<Version = V> + ?Sized,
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
fn array_cell<V: PgVersion + 'static>(cell: &ArrayCell<V>) -> Option<CellText> {
    match cell {
        ArrayCell::Missing => None,
        ArrayCell::Null => Some(CellText::Null),
        ArrayCell::Elements(elements) => pg_text::array_text(elements).map(CellText::Text),
    }
}

#[cfg(test)]
mod tests {

    use crate::backend::{Pg18, Postgres, Value};
    use crate::catalog_helpers;
    use crate::testing::block_on;
    use crate::visibility::{LocalPolicy, Verdict, VisibilityPolicy};
    use rlsish::Request;
    use sql_traits::structs::Deployment;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// Policies distinguish array values, null arrays and absent cells.
    #[test]
    fn an_image_spells_each_array_cell_or_leaves_it_out() {
        use crate::backend::ArrayCell;
        use crate::visibility::RowView;
        use crate::{ColumnId, TableId, ValueError};

        struct Arrays(TableId, ArrayCell<Pg18>);
        impl RowView for Arrays {
            type Version = Pg18;
            fn table_id(&self) -> TableId {
                self.0
            }
            fn value_at(&self, _: ColumnId) -> Result<Value<Postgres>, ValueError> {
                Ok(Value::Int(4))
            }
            fn list_at(&self, _: ColumnId) -> Result<ArrayCell<Pg18>, ValueError> {
                Ok(match &self.1 {
                    ArrayCell::Elements(elements) => ArrayCell::Elements(elements.clone()),
                    ArrayCell::Null => ArrayCell::Null,
                    ArrayCell::Missing => ArrayCell::Missing,
                })
            }
        }

        let database = Arc::new(crate::testdb::database(
            r#"CREATE ROLE app;
               CREATE ROLE array_reader;
               CREATE ROLE null_reader;
               CREATE TABLE docs (id INT PRIMARY KEY, tags TEXT[]);
               GRANT SELECT ON docs TO array_reader, null_reader;
               ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
               CREATE POLICY arrays ON docs TO array_reader USING (tags = ARRAY['a"b', NULL]::text[]);
               CREATE POLICY nulls ON docs TO null_reader USING (tags IS NULL);"#,
        ));
        let docs = catalog_helpers::table_id::<Postgres>(&database, "docs").expect("docs");
        let deployment =
            Deployment::new("app", ["array_reader", "null_reader"], vec![]).expect("deployment");
        let policy = LocalPolicy::<Request>::new(database, deployment).expect("policy");
        let watchers = ["array_reader", "null_reader"].map(|role| Request {
            role: role.into(),
            settings: BTreeMap::new(),
        });
        for (cell, expected) in [
            (
                ArrayCell::Elements(vec![Value::String("a\"b".into()), Value::Null]),
                [Verdict::Allow, Verdict::Deny],
            ),
            (ArrayCell::Null, [Verdict::Deny, Verdict::Allow]),
            (ArrayCell::Missing, [Verdict::Deny, Verdict::Deny]),
        ] {
            let mut verdicts = [Verdict::Deny; 2];
            block_on(policy.may_see(&Arrays(docs, cell), &watchers, &mut verdicts))
                .expect("array policy verdict");
            assert_eq!(verdicts, expected);
        }
    }
}
