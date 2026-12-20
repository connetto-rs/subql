#![allow(clippy::match_same_arms)]
//! PostgreSQL wire values.

use sql_values::postgres::{PgJsonb, PgUuid};

#[cfg(feature = "pg-streaming")]
use crate::backend::{at_float4, Pg18};

use crate::backend::{DeclaredType, FloatWidth, PgVersion, Postgres, ScalarFamily, Value};

/// Parse float text at the width the column declares.
///
/// The wire text for a float4 column is the shortest round-trip text of the
/// float4 value, so reading it as `f64` yields a different number: `0.1` on
/// a `real` column means `0.10000000149011612`, which is what the server
/// compares. Parsing at float4 and widening reproduces the server's value
/// exactly, because every float4 is an f64.
fn parse_float_at_width(text: &str, width: FloatWidth) -> Value<Postgres> {
    match width {
        FloatWidth::Single => text
            .parse::<f32>()
            .map_or(Value::Missing, |single| Value::Float(f64::from(single))),
        FloatWidth::Double => sql_values::parse_f64(text).map_or(Value::Missing, Value::Float),
    }
}

/// pgoutput carries only positional text, so the type comes from the
/// catalog at decode time rather than the wire OID. Parse failures and
/// shapes the kind cannot accept collapse to [`Value::Missing`], matching
/// the `value_at` contract (a corrupt cell escalates to re-execution).
pub fn text_to_pg_value_by_kind(text: &str, kind: DeclaredType) -> Value<Postgres> {
    if let DeclaredType::Float(width) = kind {
        return parse_float_at_width(text, width);
    }
    match kind.family() {
        ScalarFamily::Bool => {
            if matches!(text, "t" | "f") {
                sql_values::parse_bool(text).map_or(Value::Missing, Value::Bool)
            } else {
                Value::Missing
            }
        }
        ScalarFamily::Int => sql_values::parse_i64(text).map_or(Value::Missing, Value::Int),
        ScalarFamily::Decimal => crate::backend::ScalarDecimal::parse_decimal(text)
            .map_or(Value::Missing, Value::Decimal),
        ScalarFamily::String => Value::String(text.to_string()),
        ScalarFamily::Bytes => {
            sql_values::parse_pg_bytea_hex(text).map_or(Value::Missing, Value::Bytes)
        }
        ScalarFamily::Uuid => PgUuid::parse(text).map_or(Value::Missing, Value::Uuid),
        ScalarFamily::Timestamp
        | ScalarFamily::TimestampTz
        | ScalarFamily::Date
        | ScalarFamily::Time => temporal_cell(text, kind.family()),
        ScalarFamily::Json => serde_json::from_str(text).map_or(Value::Missing, Value::Json),
        ScalarFamily::Jsonb => PgJsonb::parse(text).map_or(Value::Missing, Value::Jsonb),
        // Answered above, where the width decides.
        ScalarFamily::Float => Value::Missing,
        ScalarFamily::Interval => {
            crate::backend::Interval::parse(text).map_or(Value::Missing, Value::Interval)
        }
    }
}

/// Read a binary pgoutput cell sent by type `reader_oid` as the type the
/// column declares, or [`Value::Missing`] when the bytes are not a value of
/// that type, matching what [`text_to_pg_value_by_kind`] answers for text.
#[cfg(feature = "pg-streaming")]
pub(super) fn binary_to_pg_value_by_kind(
    bytes: &[u8],
    reader_oid: u32,
    kind: DeclaredType,
) -> Value<Postgres> {
    use crate::diesel_decode::{pg_canonical, value_from_canonical};

    // `enum_send` writes the label's text, under the type's own OID.
    if kind == DeclaredType::Enum {
        return core::str::from_utf8(bytes)
            .map_or(Value::Missing, |label| Value::String(label.to_string()));
    }
    let Ok(canonical) = pg_canonical(Some(bytes), reader_oid) else {
        return Value::Missing;
    };
    let value = match (value_from_canonical::<Pg18>(canonical), kind) {
        (Value::Float(double), DeclaredType::Float(FloatWidth::Single)) => {
            Value::Float(at_float4(double))
        }
        (value, _) => value,
    };
    let read_as_declared =
        value.scalar_kind() == Some(crate::backend::ValueKind::Builtin(kind.family()));
    if read_as_declared {
        value
    } else {
        Value::Missing
    }
}

fn temporal_cell<V: PgVersion + 'static>(text: &str, family: ScalarFamily) -> Value<Postgres<V>> {
    use sql_values::postgres::{parse_date, parse_time, parse_timestamp, parse_timestamp_tz};
    match family {
        ScalarFamily::Timestamp => parse_timestamp(text).map_or(Value::Missing, Value::Timestamp),
        ScalarFamily::TimestampTz => {
            parse_timestamp_tz(text).map_or(Value::Missing, Value::TimestampTz)
        }
        ScalarFamily::Date => parse_date(text).map_or(Value::Missing, Value::Date),
        ScalarFamily::Time => parse_time(text).map_or(Value::Missing, Value::Time),
        _ => Value::Missing,
    }
}
