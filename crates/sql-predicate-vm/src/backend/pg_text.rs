//! A [`Postgres`] cell as the text PostgreSQL's input function reads back as
//! the same value.

use alloc::string::{String, ToString};

use super::{JsonDocument, PgVersion, Postgres, ScalarText, Value};

/// A present cell as PostgreSQL's text input reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CellText {
    /// SQL `NULL`.
    Null,
    /// The text the column type's input function reads back as the value.
    Text(String),
}

impl CellText {
    /// The text, `None` for `NULL`.
    #[must_use]
    pub fn into_text(self) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Text(text) => Some(text),
        }
    }
}

/// The text PostgreSQL's input function reads back as `value`, or `None` for
/// a cell the row did not carry or one no text reads back as.
#[must_use]
pub fn cell_text<V: PgVersion + 'static>(value: &Value<Postgres<V>>) -> Option<CellText> {
    Some(CellText::Text(match value {
        Value::Missing | Value::Custom(_) => return None,
        Value::Null => return Some(CellText::Null),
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
    }))
}

/// The array literal `array_in` reads back as `elements`, each element read
/// as [`cell_text`] reads a scalar, or `None` when an element has no such
/// text.
#[must_use]
pub fn array_text<V: PgVersion + 'static>(elements: &[Value<Postgres<V>>]) -> Option<String> {
    let mut literal = String::from("{");
    for (position, element) in elements.iter().enumerate() {
        if position > 0 {
            literal.push(',');
        }
        match cell_text(element)? {
            CellText::Null => literal.push_str("NULL"),
            CellText::Text(value) => {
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
    Some(literal)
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
    use alloc::string::String;
    use alloc::vec;

    use sql_values::postgres::PgNumeric;

    use super::{array_text, cell_text, CellText};
    use crate::backend::{Postgres, Value};

    fn text(value: &Value<Postgres>) -> Option<CellText> {
        cell_text(value)
    }

    fn spelled(text: &str) -> CellText {
        CellText::Text(text.into())
    }

    #[test]
    fn a_numeric_reads_back_from_its_numeric_out_text() {
        for written in ["NaN", "Infinity", "-Infinity", "-12.3400", "0.0000000001"] {
            let numeric = PgNumeric::parse(written).expect("PostgreSQL reads it");
            let Some(CellText::Text(read)) = text(&Value::Decimal(numeric.clone())) else {
                panic!("{written} has a text");
            };
            assert_eq!(PgNumeric::parse(&read), Ok(numeric), "{written}");
        }
    }

    #[test]
    fn a_float_without_digits_takes_float8in_spelling() {
        assert_eq!(text(&Value::Float(f64::NAN)), Some(spelled("NaN")));
        assert_eq!(
            text(&Value::Float(f64::NEG_INFINITY)),
            Some(spelled("-Infinity"))
        );
    }

    #[test]
    fn bytea_is_hex() {
        assert_eq!(
            text(&Value::Bytes(vec![0, 0xab, 0xff])),
            Some(spelled("\\x00abff"))
        );
    }

    #[test]
    fn null_and_missing_differ() {
        assert_eq!(text(&Value::Null), Some(CellText::Null));
        assert_eq!(text(&Value::Missing), None);
    }

    #[test]
    fn array_elements_are_quoted_and_escaped() {
        let elements: [Value<Postgres>; 3] =
            [Value::String("a\"b\\c".into()), Value::Null, Value::Int(7)];
        assert_eq!(
            array_text(&elements),
            Some(String::from(r#"{"a\"b\\c",NULL,"7"}"#))
        );
        let carried_none: [Value<Postgres>; 1] = [Value::Missing];
        assert_eq!(array_text(&carried_none), None);
    }
}
