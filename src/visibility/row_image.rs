//! One version of a row as `rlsish` reads it, each column as PostgreSQL's text
//! input reads it back.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use rlsish::Image;
use sql_traits::prelude::{ColumnLike, DataTypeLike, DatabaseLike, TableLike};

use super::judging::JudgeError;
use super::RowView;
use crate::backend::{ArrayCell, JsonDocument, PgVersion, Postgres, ScalarText, Value};
use crate::{CatalogError, ColumnId, TableId};

/// `row` of `table` as an [`Image`], keyed by the names PostgreSQL stores for
/// its columns.
///
/// A column whose cell has no spelling PostgreSQL reads back as the same value
/// is left out, as is a cell the view did not carry, and `rlsish` reads a column
/// left out as unknown.
///
/// # Errors
///
/// [`JudgeError::Catalog`] when the catalog cannot list the table's columns,
/// [`JudgeError::Cell`] when a carried cell does not decode.
pub fn image_of<DB, R, V>(
    database: &DB,
    table_id: TableId,
    table: &DB::Table,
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
    for (ordinal, column) in columns.enumerate() {
        let id = ColumnId::try_from(ordinal)
            .map_err(|_| CatalogError::UnknownColumn { table_id, ordinal })?;
        let array = column.data_type(database).array_element(database).is_some();
        let cell = if array {
            array_cell(row.list_at(id)?)
        } else {
            scalar_cell(&row.value_at(id)?)
        };
        if let Some(cell) = cell {
            cells.push((column.stored_column_name().into_owned(), cell.text()));
        }
    }
    Ok(cells.into_iter().collect())
}

/// One carried cell as PostgreSQL's text output spells it.
enum Cell {
    Null,
    Text(String),
}

impl Cell {
    /// The text `rlsish` reads, `None` for `NULL`.
    fn text(self) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Text(text) => Some(text),
        }
    }
}

/// The spelling of one scalar cell, or `None` when the cell is absent or has
/// no faithful spelling.
fn scalar_cell<V: PgVersion + 'static>(value: &Value<Postgres<V>>) -> Option<Cell> {
    match value {
        Value::Missing | Value::Custom(_) => None,
        Value::Null => Some(Cell::Null),
        other => text(other).map(Cell::Text),
    }
}

/// The array literal of one array cell, read as [`scalar_cell`] reads a scalar.
fn array_cell<V: PgVersion + 'static>(cell: ArrayCell<Postgres<V>>) -> Option<Cell> {
    let elements = match cell {
        ArrayCell::Missing => return None,
        ArrayCell::Null => return Some(Cell::Null),
        ArrayCell::Elements(elements) => elements,
    };
    let mut literal = String::from("{");
    for (position, element) in elements.iter().enumerate() {
        if position > 0 {
            literal.push(',');
        }
        match scalar_cell(element)? {
            Cell::Null => literal.push_str("NULL"),
            Cell::Text(value) => {
                literal.push('"');
                for character in value.chars() {
                    if matches!(character, '"' | '\\') {
                        literal.push('\\');
                    }
                    literal.push(character);
                }
                literal.push('"');
            }
        }
    }
    literal.push('}');
    Some(Cell::Text(literal))
}

/// A non-`NULL` value as PostgreSQL's text input reads it back.
fn text<V: PgVersion + 'static>(value: &Value<Postgres<V>>) -> Option<String> {
    Some(match value {
        Value::Missing | Value::Null | Value::Custom(_) => return None,
        Value::Bool(flag) => if *flag { "true" } else { "false" }.to_string(),
        Value::Int(number) => number.to_string(),
        Value::Float(number) => float_text(*number),
        Value::String(text) => text.clone(),
        Value::Bytes(bytes) => bytea_text(bytes),
        Value::Uuid(uuid) => uuid.to_string(),
        Value::Timestamp(stamp) => stamp.to_string(),
        Value::TimestampTz(stamp) => stamp.scalar_text().into_owned(),
        Value::Date(date) => date.to_string(),
        Value::Time(time) => time.to_string(),
        Value::Decimal(decimal) => decimal.to_string(),
        Value::Json(document) | Value::Jsonb(document) => {
            serde_json::to_string(document.json_document()?).ok()?
        }
        Value::Interval(interval) => interval.to_string(),
    })
}

/// `float8in`'s spelling of the three values that have no digits.
fn float_text(number: f64) -> String {
    if number.is_nan() {
        "NaN".to_string()
    } else if number.is_infinite() {
        if number.is_sign_positive() {
            "Infinity"
        } else {
            "-Infinity"
        }
        .to_string()
    } else {
        number.to_string()
    }
}

/// `bytea` in PostgreSQL's hex format.
fn bytea_text(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("\\x");
    for byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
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
        let database = ParserDB::parse::<PostgreSqlDialect>(
            "CREATE TABLE docs (Id INT PRIMARY KEY, \"Owner\" TEXT);",
        )
        .expect("the schema parses");
        let docs = catalog_helpers::table_id::<Postgres, _>(&database, "docs").expect("docs");
        let table = catalog_helpers::lookup_table(&database, docs).expect("docs");
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())]);
        let row = EventRow::current(&event, &database).expect("an insert carries a post-image");
        let image = image_of(&database, docs, table, &row).expect("the row has an image");
        assert_eq!(image.value("id"), Some(Some("4")));
        assert_eq!(image.value("Owner"), Some(Some("alice")));
    }
}
