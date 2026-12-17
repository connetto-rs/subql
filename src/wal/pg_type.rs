#![allow(clippy::match_same_arms)]
//! PostgreSQL wire encoding to typed [`Value<Postgres>`] and
//! [`Value<MySql>`] conversion.
//!
//! Shared by all JSON-based WAL parsers (wal2json, Maxwell)
//! and the pgoutput binary wire path. Every consumer is Phase-7 typed.
//! The legacy untyped-scalar decoders were retired in Phase 7F.

use alloc::string::ToString;

use sql_values::postgres::{PgJsonb, PgUuid};

use crate::backend::{at_float4, DeclaredType, FloatWidth, MySql, Postgres, ScalarFamily, Value};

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
        | ScalarFamily::Time => Postgres::temporal_cell(text, kind.family()),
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
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
pub(super) fn binary_to_pg_value_by_kind(
    bytes: &[u8],
    reader_oid: u32,
    kind: DeclaredType,
) -> Value<Postgres> {
    use crate::diesel_decode::{pg_canonical, SpellCanonical};

    // `enum_send` writes the label's text, under the type's own OID.
    if kind == DeclaredType::Enum {
        return core::str::from_utf8(bytes)
            .map_or(Value::Missing, |label| Value::String(label.to_string()));
    }
    let Ok(canonical) = pg_canonical(Some(bytes), reader_oid) else {
        return Value::Missing;
    };
    let value = match (Postgres::value_from_canonical(canonical), kind) {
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

fn decode_hex_bytes(hex: &str) -> Option<alloc::vec::Vec<u8>> {
    if !hex.is_ascii() || !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).ok())
        .collect()
}

/// The JSON wire families the two engines read differently.
///
/// Every other family decodes identically from a JSON cell, so
/// [`json_value_by_kind`] takes only these from the backend and the carrier
/// list is stated once here.
trait JsonWireScalars:
    Sized
    + crate::backend::Backend<
        Bool = bool,
        Int = i64,
        Float = f64,
        String = alloc::string::String,
        Bytes = alloc::vec::Vec<u8>,
        Json = serde_json::Value,
    >
{
    /// PostgreSQL carries a native `uuid`, MySQL stores one as text.
    fn uuid_cell(value: &serde_json::Value) -> Value<Self>;

    /// wal2json writes `bytea` as bare hex, and Maxwell writes a binary
    /// column in base64.
    fn bytes_cell(value: &serde_json::Value) -> Value<Self>;

    /// wal2json writes a `json` or `jsonb` cell as the document's text in a
    /// string, and Maxwell writes a `JSON` cell as the document itself.
    fn document(value: &serde_json::Value) -> Option<serde_json::Value>;

    /// A `jsonb` cell, the document [`Self::document`] reads.
    fn jsonb_cell(value: &serde_json::Value) -> Value<Self>;

    /// A cell of the temporal `family`, written in PostgreSQL's input text on
    /// both wires.
    fn temporal_cell(text: &str, family: ScalarFamily) -> Value<Self>;
}

impl JsonWireScalars for Postgres {
    fn uuid_cell(value: &serde_json::Value) -> Value<Self> {
        value
            .as_str()
            .and_then(|text| PgUuid::parse(text).ok())
            .map_or(Value::Missing, Value::Uuid)
    }

    fn bytes_cell(value: &serde_json::Value) -> Value<Self> {
        json_pg_bytea(value).map_or(Value::Missing, Value::Bytes)
    }

    fn document(value: &serde_json::Value) -> Option<serde_json::Value> {
        match value {
            serde_json::Value::String(s) => serde_json::from_str(s).ok(),
            other => Some(other.clone()),
        }
    }

    fn jsonb_cell(value: &serde_json::Value) -> Value<Self> {
        let parsed = match value {
            serde_json::Value::String(text) => PgJsonb::parse(text),
            other => PgJsonb::parse(&other.to_string()),
        };
        parsed.map_or(Value::Missing, Value::Jsonb)
    }

    fn temporal_cell(text: &str, family: ScalarFamily) -> Value<Self> {
        use sql_values::postgres::{parse_date, parse_time, parse_timestamp, parse_timestamp_tz};
        match family {
            ScalarFamily::Timestamp => {
                parse_timestamp(text).map_or(Value::Missing, Value::Timestamp)
            }
            ScalarFamily::TimestampTz => {
                parse_timestamp_tz(text).map_or(Value::Missing, Value::TimestampTz)
            }
            ScalarFamily::Date => parse_date(text).map_or(Value::Missing, Value::Date),
            ScalarFamily::Time => parse_time(text).map_or(Value::Missing, Value::Time),
            _ => Value::Missing,
        }
    }
}

impl<C: crate::backend::MySqlTableNameCase> JsonWireScalars for MySql<C> {
    fn uuid_cell(value: &serde_json::Value) -> Value<Self> {
        value
            .as_str()
            .map_or(Value::Missing, |text| Value::Uuid(text.to_string()))
    }

    fn bytes_cell(value: &serde_json::Value) -> Value<Self> {
        value
            .as_str()
            .and_then(decode_base64)
            .map_or(Value::Missing, Value::Bytes)
    }

    fn document(value: &serde_json::Value) -> Option<serde_json::Value> {
        Some(value.clone())
    }

    fn jsonb_cell(value: &serde_json::Value) -> Value<Self> {
        Value::Jsonb(value.clone())
    }

    fn temporal_cell(text: &str, family: ScalarFamily) -> Value<Self> {
        use crate::backend::chrono_bridge::{
            parse_date, parse_time, parse_timestamp, parse_timestamp_tz,
        };
        match family {
            ScalarFamily::Timestamp => {
                parse_timestamp(text).map_or(Value::Missing, Value::Timestamp)
            }
            ScalarFamily::TimestampTz => {
                parse_timestamp_tz(text).map_or(Value::Missing, Value::TimestampTz)
            }
            ScalarFamily::Date => parse_date(text).map_or(Value::Missing, Value::Date),
            ScalarFamily::Time => parse_time(text).map_or(Value::Missing, Value::Time),
            _ => Value::Missing,
        }
    }
}

/// Decode a JSON wire value into a typed [`Value<B>`] routed by the column's
/// catalog [`ScalarFamily`], the schema-driven path for wal2json and Maxwell.
///
/// A wire-carried JSON null becomes [`Value::Null`]. Any shape the kind cannot
/// accept collapses to [`Value::Missing`], matching the `value_at` contract: a
/// corrupt cell escalates to re-execution.
///
/// The width decides what a float cell means, for the same reason
/// [`parse_float_at_width`] gives: both wires print the float4 value's own
/// shortest text, and MySQL's `FLOAT` is float4 as PostgreSQL's `real` is.
fn json_value_by_kind<B: JsonWireScalars>(
    value: &serde_json::Value,
    kind: DeclaredType,
) -> Value<B> {
    if value.is_null() {
        return Value::Null;
    }
    if let DeclaredType::Float(width) = kind {
        return json_f64(value).map_or(Value::Missing, |double| {
            Value::Float(match width {
                FloatWidth::Single => at_float4(double),
                FloatWidth::Double => double,
            })
        });
    }
    match kind.family() {
        ScalarFamily::Bool => json_bool(value).map_or(Value::Missing, Value::Bool),
        ScalarFamily::Int => json_i64(value).map_or(Value::Missing, Value::Int),
        ScalarFamily::Decimal => json_decimal(value).map_or(Value::Missing, Value::Decimal),
        ScalarFamily::String => Value::String(json_string(value)),
        ScalarFamily::Bytes => B::bytes_cell(value),
        ScalarFamily::Uuid => B::uuid_cell(value),
        family @ (ScalarFamily::Timestamp
        | ScalarFamily::TimestampTz
        | ScalarFamily::Date
        | ScalarFamily::Time) => value
            .as_str()
            .map_or(Value::Missing, |text| B::temporal_cell(text, family)),
        ScalarFamily::Json => B::document(value).map_or(Value::Missing, Value::Json),
        ScalarFamily::Jsonb => B::jsonb_cell(value),
        // Answered above, where the width decides.
        ScalarFamily::Float => Value::Missing,
        ScalarFamily::Interval => value
            .as_str()
            .and_then(crate::backend::Interval::parse)
            .map_or(Value::Missing, Value::Interval),
    }
}

/// [`json_value_by_kind`] for the wal2json path.
pub(super) fn json_value_to_pg_value_by_kind(
    value: &serde_json::Value,
    kind: DeclaredType,
) -> Value<Postgres> {
    json_value_by_kind(value, kind)
}

/// [`json_value_by_kind`] for the Maxwell path.
pub(super) fn json_value_to_mysql_value_by_kind<C: crate::backend::MySqlTableNameCase>(
    value: &serde_json::Value,
    kind: DeclaredType,
) -> Value<MySql<C>> {
    json_value_by_kind(value, kind)
}

// Backend-agnostic pure JSON scalar parsers shared by the two by-kind
// decoders above. The `Value<B>` wrapping, the Uuid arm and the Bytes arm are
// what differ between backends, so the parsing itself lives here once.

#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::option_if_let_else
)]
fn json_i64(value: &serde_json::Value) -> Option<i64> {
    match value {
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).ok()
            } else {
                n.as_f64().and_then(|f| {
                    (f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64)
                        .then_some(f as i64)
                })
            }
        }
        serde_json::Value::String(s) => sql_values::parse_i64(s),
        _ => None,
    }
}

fn json_f64(value: &serde_json::Value) -> Option<f64> {
    match value {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => sql_values::parse_f64(s),
        _ => None,
    }
}

fn json_decimal<D: crate::backend::ScalarDecimal>(value: &serde_json::Value) -> Option<D> {
    match value {
        serde_json::Value::String(s) => D::parse_decimal(s),
        serde_json::Value::Number(n) => D::parse_decimal(n.as_str()),
        _ => None,
    }
}

fn json_bool(value: &serde_json::Value) -> Option<bool> {
    match value {
        serde_json::Value::Bool(b) => Some(*b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(0) => Some(false),
            Some(1) => Some(true),
            _ => None,
        },
        serde_json::Value::String(s) => sql_values::parse_bool(s.as_str()).or(match s.as_str() {
            "true" | "TRUE" | "True" => Some(true),
            "false" | "FALSE" | "False" => Some(false),
            _ => None,
        }),
        _ => None,
    }
}

fn json_string(value: &serde_json::Value) -> alloc::string::String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn json_pg_bytea(value: &serde_json::Value) -> Option<alloc::vec::Vec<u8>> {
    value
        .as_str()
        .and_then(|text| sql_values::parse_pg_bytea_hex(text).or_else(|| decode_hex_bytes(text)))
}

/// Standard base64 with its `=` padding, as Java's encoder writes it.
fn decode_base64(text: &str) -> Option<alloc::vec::Vec<u8>> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return None;
    }
    let sextet = |c: u8| match c {
        b'A'..=b'Z' => Some(c - b'A'),
        b'a'..=b'z' => Some(c - b'a' + 26),
        b'0'..=b'9' => Some(c - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    };
    let mut out = alloc::vec::Vec::with_capacity(bytes.len() / 4 * 3);
    let (quads, _) = bytes.as_chunks::<4>();
    let last = quads.len().saturating_sub(1);
    for (index, quad) in quads.iter().enumerate() {
        let padding = quad.iter().rev().take_while(|&&c| c == b'=').count();
        if padding > 2 || (padding > 0 && index != last) {
            return None;
        }
        let mut word = 0u32;
        for &c in &quad[..4 - padding] {
            word = word << 6 | u32::from(sextet(c)?);
        }
        word <<= 6 * padding;
        let [_, a, b, c] = word.to_be_bytes();
        out.extend_from_slice(&[a, b, c][..3 - padding]);
    }
    Some(out)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::approx_constant,
    clippy::unreadable_literal
)]
mod tests {
    /// A family widened to a declared type for these fixtures, which assert
    /// the kind-routed decode rather than the width. The width has its own
    /// tests.
    fn declared(family: ScalarFamily) -> DeclaredType {
        crate::backend::declared_type_of(
            family,
            crate::backend::IntWidth::SixtyFour,
            crate::backend::FloatWidth::Double,
            crate::backend::TextWidth::Varying,
        )
    }

    /// The width decides what float text means, on both wire paths.
    ///
    /// pgoutput carries positional text and wal2json carries a JSON number,
    /// and in each case a `real` column's text is the shortest round-trip
    /// text of the float4 value: `0.1` there is `0.10000000149011612`, which
    /// is the number the server compares.
    #[test]
    fn float_text_decodes_at_the_declared_width() {
        use crate::backend::{DeclaredType, FloatWidth};

        let single = DeclaredType::Float(FloatWidth::Single);
        let double = DeclaredType::Float(FloatWidth::Double);

        assert_eq!(
            text_to_pg_value_by_kind("0.1", single),
            Value::Float(f64::from(0.1_f32)),
            "a real column's text names a float4 value"
        );
        assert_eq!(
            text_to_pg_value_by_kind("0.1", double),
            Value::Float(0.1),
            "and a double precision column's text names an f64"
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(0.1), single),
            Value::Float(f64::from(0.1_f32)),
            "the same on the wal2json path"
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(0.1), double),
            Value::Float(0.1)
        );
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(0.1),
                single
            ),
            Value::Float(f64::from(0.1_f32)),
            "MySQL's FLOAT is float4 too, and Maxwell prints it the same way"
        );
        assert_eq!(
            text_to_pg_value_by_kind("not a number", single),
            Value::Missing,
            "an unparseable cell still collapses to missing"
        );
    }
    use super::*;
    use sql_values::postgres::{parse_date, parse_timestamp, parse_timestamp_tz, PgNumeric};

    // Sub-block E: text_to_pg_value_by_kind (pgoutput catalog-driven decode)

    #[test]
    fn kind_bool_uses_pg_text_forms_only() {
        assert_eq!(
            text_to_pg_value_by_kind("t", declared(ScalarFamily::Bool)),
            Value::Bool(true)
        );
        assert_eq!(
            text_to_pg_value_by_kind("f", declared(ScalarFamily::Bool)),
            Value::Bool(false)
        );
        // pgoutput never emits these spellings; they must not decode.
        assert_eq!(
            text_to_pg_value_by_kind("true", declared(ScalarFamily::Bool)),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind("1", declared(ScalarFamily::Bool)),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind("", declared(ScalarFamily::Bool)),
            Value::Missing
        );
    }

    #[test]
    fn kind_int_extremes_and_garbage() {
        assert_eq!(
            text_to_pg_value_by_kind("0", declared(ScalarFamily::Int)),
            Value::Int(0)
        );
        assert_eq!(
            text_to_pg_value_by_kind("-9223372036854775808", declared(ScalarFamily::Int)),
            Value::Int(i64::MIN)
        );
        assert_eq!(
            text_to_pg_value_by_kind("9223372036854775807", declared(ScalarFamily::Int)),
            Value::Int(i64::MAX)
        );
        // i64::MAX + 1 overflows: Missing, never a wrapped or clamped value.
        assert_eq!(
            text_to_pg_value_by_kind("9223372036854775808", declared(ScalarFamily::Int)),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind("3.5", declared(ScalarFamily::Int)),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind("0x10", declared(ScalarFamily::Int)),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind("", declared(ScalarFamily::Int)),
            Value::Missing
        );
    }

    #[test]
    fn kind_float_specials() {
        assert_eq!(
            text_to_pg_value_by_kind("1.5", declared(ScalarFamily::Float)),
            Value::Float(1.5)
        );
        assert_eq!(
            text_to_pg_value_by_kind("1e10", declared(ScalarFamily::Float)),
            Value::Float(1e10)
        );
        // pg emits Infinity / -Infinity / NaN for float specials.
        assert_eq!(
            text_to_pg_value_by_kind("Infinity", declared(ScalarFamily::Float)),
            Value::Float(f64::INFINITY)
        );
        assert_eq!(
            text_to_pg_value_by_kind("-Infinity", declared(ScalarFamily::Float)),
            Value::Float(f64::NEG_INFINITY)
        );
        match text_to_pg_value_by_kind("NaN", declared(ScalarFamily::Float)) {
            Value::Float(f) => assert!(f.is_nan()),
            other => panic!("expected NaN float, got {other:?}"),
        }
        assert_eq!(
            text_to_pg_value_by_kind("abc", declared(ScalarFamily::Float)),
            Value::Missing
        );
    }

    #[test]
    fn kind_decimal_high_precision_preserved() {
        let s = "12345678901234567890.12345678901234567890";
        assert_eq!(
            text_to_pg_value_by_kind(s, declared(ScalarFamily::Decimal)),
            Value::Decimal(PgNumeric::parse(s).unwrap())
        );
        // f64 would lose these digits, the numeric keeps them.
        assert_ne!(
            text_to_pg_value_by_kind(s, declared(ScalarFamily::Decimal)),
            Value::Decimal(PgNumeric::parse("12345678901234567890").unwrap())
        );
        assert_eq!(
            text_to_pg_value_by_kind("nope", declared(ScalarFamily::Decimal)),
            Value::Missing
        );
    }

    #[test]
    fn kind_bytes_decodes_pg_hex_format() {
        // pgoutput text format for bytea is `\x` + hex. The OID decoder
        // never handled this (it fell back to String); the catalog-driven
        // path decodes it to real bytes.
        assert_eq!(
            text_to_pg_value_by_kind(r"\xdeadbeef", declared(ScalarFamily::Bytes)),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
        assert_eq!(
            text_to_pg_value_by_kind(r"\x", declared(ScalarFamily::Bytes)),
            Value::Bytes(vec![])
        );
        // Missing prefix / bad hex / odd nibble count all fail closed.
        assert_eq!(
            text_to_pg_value_by_kind("deadbeef", declared(ScalarFamily::Bytes)),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind(r"\xzz", declared(ScalarFamily::Bytes)),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind(r"\xabc", declared(ScalarFamily::Bytes)),
            Value::Missing
        );
    }

    #[test]
    fn kind_uuid() {
        let u = "550e8400-e29b-41d4-a716-446655440000";
        assert_eq!(
            text_to_pg_value_by_kind(u, declared(ScalarFamily::Uuid)),
            Value::Uuid(PgUuid::parse(u).unwrap())
        );
        assert_eq!(
            text_to_pg_value_by_kind("not-a-uuid", declared(ScalarFamily::Uuid)),
            Value::Missing
        );
    }

    #[test]
    fn kind_string_is_verbatim_including_cursed_text() {
        // A string column keeps the exact bytes, even text that looks like
        // another type, is empty, unicode, or holds backslashes / braces.
        for s in [
            "",
            "t",
            "42",
            r"\xdeadbeef",
            "hello world",
            "a\nb",
            "{\"k\":1}",
        ] {
            assert_eq!(
                text_to_pg_value_by_kind(s, declared(ScalarFamily::String)),
                Value::String(s.to_string())
            );
        }
    }

    #[test]
    fn kind_json_vs_jsonb_same_text_distinct_variants() {
        let j = text_to_pg_value_by_kind(r#"{"k":1}"#, declared(ScalarFamily::Json));
        let jb = text_to_pg_value_by_kind(r#"{"k":1}"#, declared(ScalarFamily::Jsonb));
        assert_eq!(j, Value::Json(serde_json::json!({"k": 1})));
        assert_eq!(jb, Value::Jsonb(PgJsonb::parse(r#"{"k":1}"#).unwrap()));
        assert_eq!(
            text_to_pg_value_by_kind("5", declared(ScalarFamily::Json)),
            Value::Json(serde_json::json!(5))
        );
        assert_eq!(
            text_to_pg_value_by_kind("[1,2]", declared(ScalarFamily::Jsonb)),
            Value::Jsonb(PgJsonb::parse("[1,2]").unwrap())
        );
        assert_eq!(
            text_to_pg_value_by_kind("{bad", declared(ScalarFamily::Json)),
            Value::Missing
        );
    }

    /// A binary temporal cell holding what `chrono` cannot, an infinity,
    /// 24:00:00 or a year past 262142, reads as its text does.
    #[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
    #[test]
    fn a_binary_temporal_cell_reads_as_its_text_does() {
        use crate::diesel_decode::oid;
        let far = parse_timestamp("263000-01-01 00:00:00")
            .unwrap()
            .pg_micros();
        let cases: [(alloc::vec::Vec<u8>, u32, ScalarFamily, &str); 6] = [
            (
                i64::MAX.to_be_bytes().to_vec(),
                oid::TIMESTAMP,
                ScalarFamily::Timestamp,
                "infinity",
            ),
            (
                i64::MIN.to_be_bytes().to_vec(),
                oid::TIMESTAMPTZ,
                ScalarFamily::TimestampTz,
                "-infinity",
            ),
            (
                i32::MAX.to_be_bytes().to_vec(),
                oid::DATE,
                ScalarFamily::Date,
                "infinity",
            ),
            (
                86_400_000_000_i64.to_be_bytes().to_vec(),
                oid::TIME,
                ScalarFamily::Time,
                "24:00:00",
            ),
            (
                far.to_be_bytes().to_vec(),
                oid::TIMESTAMP,
                ScalarFamily::Timestamp,
                "263000-01-01 00:00:00",
            ),
            (
                far.to_be_bytes().to_vec(),
                oid::TIMESTAMPTZ,
                ScalarFamily::TimestampTz,
                "263000-01-01 00:00:00+00",
            ),
        ];
        for (bytes, reader_oid, family, text) in cases {
            let from_text = text_to_pg_value_by_kind(text, declared(family));
            assert_ne!(from_text, Value::Missing, "{text} is a value");
            assert_eq!(
                binary_to_pg_value_by_kind(&bytes, reader_oid, declared(family)),
                from_text,
                "the binary {text}"
            );
        }
    }

    #[test]
    fn kind_temporal_including_offset_normalization() {
        assert_eq!(
            text_to_pg_value_by_kind("2021-02-03", declared(ScalarFamily::Date)),
            Value::Date(parse_date("2021-02-03").unwrap())
        );
        assert_eq!(
            text_to_pg_value_by_kind("2021-02-03 04:05:06", declared(ScalarFamily::Timestamp)),
            Value::Timestamp(parse_timestamp("2021-02-03 04:05:06").unwrap())
        );
        match text_to_pg_value_by_kind("04:05:06", declared(ScalarFamily::Time)) {
            Value::Time(_) => {}
            other => panic!("expected time, got {other:?}"),
        }
        // pg timestamptz text carries an offset; result normalizes to UTC.
        let expected = parse_timestamp_tz("2021-02-03 02:05:06+00").unwrap();
        assert_eq!(
            text_to_pg_value_by_kind(
                "2021-02-03 04:05:06+02",
                declared(ScalarFamily::TimestampTz)
            ),
            Value::TimestampTz(expected)
        );
        assert_eq!(
            text_to_pg_value_by_kind("nope", declared(ScalarFamily::Date)),
            Value::Missing
        );
    }

    // Sub-block F: json_value_to_{pg,mysql}_value_by_kind. Catalog-driven
    // decode for the JSON wire parsers (wal2json = Postgres, Maxwell =
    // MySQL). Decode is infallible: a shape the kind cannot accept
    // collapses to Value::Missing, matching the value_at re-exec contract.

    #[test]
    fn json_kind_null_is_sql_null_not_missing() {
        // A wire-carried JSON null is SQL NULL under any catalog kind.
        for kind in [
            ScalarFamily::Int,
            ScalarFamily::String,
            ScalarFamily::Uuid,
            ScalarFamily::Json,
        ] {
            assert_eq!(
                json_value_to_pg_value_by_kind(&serde_json::json!(null), declared(kind)),
                Value::<Postgres>::Null
            );
            assert_eq!(
                json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                    &serde_json::json!(null),
                    declared(kind)
                ),
                Value::<MySql>::Null
            );
        }
    }

    #[test]
    fn json_kind_int_accepts_number_and_string() {
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(250), declared(ScalarFamily::Int)),
            Value::Int(250)
        );
        // Postgres numeric-as-string still lands as Int.
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!("250"), declared(ScalarFamily::Int)),
            Value::Int(250)
        );
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(-7),
                declared(ScalarFamily::Int)
            ),
            Value::Int(-7)
        );
    }

    #[test]
    fn json_kind_int_rejects_fractional_and_overflow() {
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(1.5), declared(ScalarFamily::Int)),
            Value::Missing
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!(u64::MAX),
                declared(ScalarFamily::Int)
            ),
            Value::Missing
        );
        // A whole-valued JSON float is accepted under an Int kind.
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(42.0), declared(ScalarFamily::Int)),
            Value::Int(42)
        );
    }

    #[test]
    fn json_kind_float_accepts_number_and_string() {
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(1.25), declared(ScalarFamily::Float)),
            Value::Float(1.25)
        );
        // Integer-valued JSON number under a Float column widens to f64.
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(250), declared(ScalarFamily::Float)),
            Value::Float(250.0)
        );
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!("3.5"),
                declared(ScalarFamily::Float)
            ),
            Value::Float(3.5)
        );
    }

    #[test]
    fn json_kind_decimal_preserves_precision() {
        let s = "12345678901234567890.0987654321";
        let Value::Decimal(d) =
            json_value_to_pg_value_by_kind(&serde_json::json!(s), declared(ScalarFamily::Decimal))
        else {
            panic!("decimal kind must decode a numeric string");
        };
        assert_eq!(d, PgNumeric::parse(s).unwrap());
        // A bare JSON number also decodes through its lexical form.
        assert!(matches!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(1.5),
                declared(ScalarFamily::Decimal)
            ),
            Value::Decimal(_)
        ));
    }

    #[test]
    fn json_kind_bool_accepts_bool_number_and_string() {
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(true), declared(ScalarFamily::Bool)),
            Value::Bool(true)
        );
        // MySQL tinyint(1) arrives as a bare 0 / 1 number.
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(1),
                declared(ScalarFamily::Bool)
            ),
            Value::Bool(true)
        );
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(0),
                declared(ScalarFamily::Bool)
            ),
            Value::Bool(false)
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!("t"), declared(ScalarFamily::Bool)),
            Value::Bool(true)
        );
        for (text, expected) in [
            ("true", Value::Bool(true)),
            ("TRUE", Value::Bool(true)),
            ("True", Value::Bool(true)),
            ("false", Value::Bool(false)),
            ("FALSE", Value::Bool(false)),
            ("False", Value::Bool(false)),
            ("tRUE", Value::Missing),
        ] {
            assert_eq!(
                json_value_to_pg_value_by_kind(
                    &serde_json::json!(text),
                    declared(ScalarFamily::Bool)
                ),
                expected,
                "{text}"
            );
        }
        // 2 is neither true nor false.
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(2),
                declared(ScalarFamily::Bool)
            ),
            Value::Missing
        );
    }

    #[test]
    fn json_kind_string_stringifies_nonstring() {
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("paid"),
                declared(ScalarFamily::String)
            ),
            Value::String("paid".to_string())
        );
        // A number under a String kind stringifies rather than dropping.
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(42), declared(ScalarFamily::String)),
            Value::String("42".to_string())
        );
    }

    #[test]
    fn json_kind_bytea_decodes_pg_hex_forms() {
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!(r"\x0102ff"),
                declared(ScalarFamily::Bytes)
            ),
            Value::Bytes(alloc::vec![0x01, 0x02, 0xff])
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("0102ff"),
                declared(ScalarFamily::Bytes)
            ),
            Value::Bytes(alloc::vec![0x01, 0x02, 0xff])
        );
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!("0102ff"),
                declared(ScalarFamily::Bytes)
            ),
            Value::Missing
        );
        // Maxwell writes binary in base64, so hex in either spelling is not
        // a Maxwell cell.
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(r"\x00"),
                declared(ScalarFamily::Bytes)
            ),
            Value::Missing
        );
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!("AA=="),
                declared(ScalarFamily::Bytes)
            ),
            Value::Bytes(alloc::vec![0])
        );
    }

    #[test]
    fn json_kind_uuid_diverges_by_backend() {
        let u = "550e8400-e29b-41d4-a716-446655440000";
        let Value::Uuid(parsed) =
            json_value_to_pg_value_by_kind(&serde_json::json!(u), declared(ScalarFamily::Uuid))
        else {
            panic!("pg uuid kind must parse a native uuid");
        };
        assert_eq!(parsed.to_string(), u);
        // MySQL keeps the textual form verbatim.
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!(u),
                declared(ScalarFamily::Uuid)
            ),
            Value::Uuid(u.to_string())
        );
        // Malformed uuid: Postgres -> Missing; MySQL takes the raw text.
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("not-a-uuid"),
                declared(ScalarFamily::Uuid)
            ),
            Value::Missing
        );
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!("not-a-uuid"),
                declared(ScalarFamily::Uuid)
            ),
            Value::Uuid("not-a-uuid".to_string())
        );
    }

    #[test]
    fn json_kind_temporal_parses_pg_and_offset_forms() {
        assert!(matches!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("2024-01-15 10:30:00"),
                declared(ScalarFamily::Timestamp)
            ),
            Value::Timestamp(_)
        ));
        // timestamptz with a bare +02 pg offset.
        assert!(matches!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("2024-01-15 10:30:00+02"),
                declared(ScalarFamily::TimestampTz)
            ),
            Value::TimestampTz(_)
        ));
        assert!(matches!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("2024-01-15"),
                declared(ScalarFamily::Date)
            ),
            Value::Date(_)
        ));
        assert!(matches!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("10:30:00"),
                declared(ScalarFamily::Time)
            ),
            Value::Time(_)
        ));
        // Garbage temporal -> Missing.
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("nope"),
                declared(ScalarFamily::Date)
            ),
            Value::Missing
        );
    }

    #[test]
    fn json_kind_json_vs_jsonb_and_nested_vs_string() {
        let nested = serde_json::json!({"a": 1});
        assert_eq!(
            json_value_to_pg_value_by_kind(&nested, declared(ScalarFamily::Json)),
            Value::Json(serde_json::json!({"a": 1}))
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(&nested, declared(ScalarFamily::Jsonb)),
            Value::Jsonb(PgJsonb::parse(r#"{"a": 1}"#).unwrap())
        );
        // A stringified JSON payload is parsed.
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("{\"b\":2}"),
                declared(ScalarFamily::Json)
            ),
            Value::Json(serde_json::json!({"b": 2}))
        );
        // Invalid JSON string -> Missing.
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("{not json"),
                declared(ScalarFamily::Jsonb)
            ),
            Value::Missing
        );
    }

    #[test]
    fn json_kind_shape_mismatch_collapses_to_missing() {
        // Int kind but a JSON bool -> Missing (escalates to re-exec).
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(true), declared(ScalarFamily::Int)),
            Value::Missing
        );
        // Float kind but a JSON object -> Missing.
        assert_eq!(
            json_value_to_mysql_value_by_kind::<crate::backend::NamesStoredAsWritten>(
                &serde_json::json!({"x": 1}),
                declared(ScalarFamily::Float)
            ),
            Value::Missing
        );
        // Timestamp kind but a JSON number (not a string) -> Missing.
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!(123),
                declared(ScalarFamily::Timestamp)
            ),
            Value::Missing
        );
    }

    #[test]
    fn temporal_wire_cell_maps_representative_values() {
        assert!(matches!(
            text_to_pg_value_by_kind("2026-01-01 00:00:00", declared(ScalarFamily::Timestamp)),
            Value::Timestamp(_)
        ));
        assert!(matches!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("2026-01-01 00:00:00"),
                declared(ScalarFamily::Timestamp)
            ),
            Value::Timestamp(_)
        ));
        let expected = parse_timestamp_tz("2026-01-01 00:00:00+00").unwrap();
        assert_eq!(
            text_to_pg_value_by_kind(
                "2025-12-31 22:00:00-02",
                declared(ScalarFamily::TimestampTz)
            ),
            Value::TimestampTz(expected)
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("2025-12-31 22:00:00-02"),
                declared(ScalarFamily::TimestampTz)
            ),
            Value::TimestampTz(expected)
        );
        assert!(matches!(
            text_to_pg_value_by_kind("2026-01-01", declared(ScalarFamily::Date)),
            Value::Date(_)
        ));
        assert!(matches!(
            text_to_pg_value_by_kind("12:34:56.789", declared(ScalarFamily::Time)),
            Value::Time(_)
        ));
    }

    #[test]
    fn temporal_wire_cell_rejects_key_boundaries() {
        assert_eq!(
            text_to_pg_value_by_kind("2026-01-01 00:00:00", declared(ScalarFamily::TimestampTz)),
            Value::Missing
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(
                &serde_json::json!("2026-01-01 00:00:00"),
                declared(ScalarFamily::TimestampTz)
            ),
            Value::Missing
        );
        assert_eq!(
            text_to_pg_value_by_kind("2026-01-01 00:00:00+00", declared(ScalarFamily::Timestamp)),
            Value::Missing
        );
    }

    /// An interval cell reads as the text PostgreSQL printed on both wire
    /// paths, and text that is no interval escalates.
    #[test]
    fn an_interval_cell_decodes_on_both_wire_paths() {
        let interval = declared(ScalarFamily::Interval);
        let quarter_hour = Value::Interval(crate::backend::Interval::parse("00:15:00").unwrap());
        assert_eq!(text_to_pg_value_by_kind("00:15:00", interval), quarter_hour);
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!("00:15:00"), interval),
            quarter_hour
        );
        assert_eq!(
            text_to_pg_value_by_kind("1 fortnight", interval),
            Value::Missing
        );
        assert_eq!(
            json_value_to_pg_value_by_kind(&serde_json::json!(900), interval),
            Value::Missing
        );
    }
}
