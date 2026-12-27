//! Native binds for the PostgreSQL arrays and pgvector vectors a replica
//! uploads, and typed reads of the array cells a replica holds.
//!
//! A pg2sqlite replica holds an array as JSON array text and a `vector(n)` as
//! sqlite-vec's float32 BLOB, and PostgreSQL takes neither as a text or bytea
//! bind. Each is rebuilt here in PostgreSQL's binary send format and bound
//! natively. An array binds as the widest type of its element family, such as
//! `int8[]`, and PostgreSQL's assignment cast narrows it to the column's own
//! element type. [`replica_array_cell`] reads the same element forms into an
//! [`ArrayCell`] of the column's element type.

// diesel's `Output` is written through `std::io::Write`, which its PostgreSQL backend links.
use std::io::Write;

use bigdecimal::BigDecimal;
use diesel::pg::data_types::PgNumeric;
use diesel::pg::Pg;
use diesel::query_builder::AstPass;
use diesel::result::QueryResult;
use diesel::serialize::{self, IsNull, Output, ToSql};
use diesel::sql_types::{
    Array, BigInt, Bool, Date, Double, HasSqlType, Interval as IntervalSql, Json as JsonSql, Jsonb,
    Numeric, Text, Time, Timestamp, Timestamptz,
};
use serde_json::Value as Json;
use sql_values::postgres::{
    parse_date, parse_time, parse_timestamp, parse_timestamp_tz, PgDate, PgInterval, PgJsonb,
    PgTime, PgTimestamp, PgTimestampTz,
};
use sqlite_diff_rs::Binder;

use super::bind_as;
use crate::backend::{
    at_float4, decode_cell, ArrayCell, DeclaredType, FloatWidth, Interval, Pg18, Postgres,
    ScalarFamily, ScalarKindOf, Value,
};
use crate::types::ColumnId;
use crate::ValueError;

/// A PostgreSQL array read from a replica's JSON array text, its elements in
/// row-major order.
///
/// `[1,null,3]` is one dimension of three elements, `[[1,2],[3,4]]` two
/// dimensions of two, and `[]` an empty array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgArray {
    dimensions: Vec<i32>,
    elements: Vec<Json>,
}

impl PgArray {
    /// Read `text` as a JSON array, or `None` when it is not one or is not
    /// rectangular, which a PostgreSQL array must be.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let Json::Array(top) = serde_json::from_str::<Json>(text).ok()? else {
            return None;
        };
        let mut dimensions = Vec::new();
        let mut level = &top;
        loop {
            dimensions.push(i32::try_from(level.len()).ok()?);
            match level.first() {
                Some(Json::Array(inner)) => level = inner,
                _ => break,
            }
        }
        let mut elements = Vec::new();
        flatten(&top, &dimensions, &mut elements)?;
        // PostgreSQL holds every empty array as zero-dimensional.
        if elements.is_empty() {
            dimensions.clear();
        }
        Some(Self {
            dimensions,
            elements,
        })
    }

    /// The elements in row-major order, `Json::Null` for a NULL element.
    #[must_use]
    pub fn elements(&self) -> &[Json] {
        &self.elements
    }
}

/// Append `level`'s elements to `out`, refusing a level whose length differs
/// from its dimension.
fn flatten(level: &[Json], dimensions: &[i32], out: &mut Vec<Json>) -> Option<()> {
    let (&length, inner) = dimensions.split_first().unwrap_or((&0, &[]));
    if usize::try_from(length).ok()? != level.len() {
        return None;
    }
    for item in level {
        match (item, inner.is_empty()) {
            (Json::Array(next), false) => flatten(next, inner, out)?,
            (Json::Array(_), true) | (_, false) => return None,
            (scalar, true) => out.push(scalar.clone()),
        }
    }
    Some(())
}

/// Box a native bind of `array` as `ST[]`, each non-null element encoded by
/// `encode` into `ST`'s binary send format, or `None` when an element does
/// not encode.
#[must_use]
pub fn bind_array_as<ST>(
    array: &PgArray,
    encode: impl Fn(&Json) -> Option<Vec<u8>>,
) -> Option<Box<dyn Binder<Pg> + Send>>
where
    ST: Send + 'static,
    Pg: HasSqlType<ST>,
{
    Some(bind_as::<Array<ST>, EncodedArray>(EncodedArray::new(
        array, encode,
    )?))
}

/// An array in PostgreSQL's binary send format, less the element type's OID,
/// which is resolved from the database at execute time.
#[derive(Debug)]
struct EncodedArray {
    /// The dimension count and the has-null flag.
    header: [u8; 8],
    /// Each dimension's length and lower bound, then each element's length and bytes.
    body: Vec<u8>,
}

impl EncodedArray {
    fn new(array: &PgArray, encode: impl Fn(&Json) -> Option<Vec<u8>>) -> Option<Self> {
        let mut body = Vec::new();
        for &length in &array.dimensions {
            body.extend_from_slice(&length.to_be_bytes());
            body.extend_from_slice(&1_i32.to_be_bytes());
        }
        let mut has_null = false;
        for element in &array.elements {
            if element.is_null() {
                has_null = true;
                body.extend_from_slice(&(-1_i32).to_be_bytes());
            } else {
                let bytes = encode(element)?;
                body.extend_from_slice(&i32::try_from(bytes.len()).ok()?.to_be_bytes());
                body.extend_from_slice(&bytes);
            }
        }
        let mut header = [0; 8];
        header[..4].copy_from_slice(&i32::try_from(array.dimensions.len()).ok()?.to_be_bytes());
        header[4..].copy_from_slice(&i32::from(has_null).to_be_bytes());
        Some(Self { header, body })
    }
}

impl<ST> ToSql<Array<ST>, Pg> for EncodedArray
where
    Pg: HasSqlType<ST>,
{
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Pg>) -> serialize::Result {
        let element_oid = Pg::metadata(out.metadata_lookup()).oid()?;
        out.write_all(&self.header)?;
        out.write_all(&element_oid.to_be_bytes())?;
        out.write_all(&self.body)?;
        Ok(IsNull::No)
    }
}

/// Bind an array of a builtin `family`, or `None` when the family has no
/// array form in a replica or an element does not encode.
pub(super) fn bind_builtin_array(
    family: ScalarFamily,
    array: &PgArray,
) -> Option<Box<dyn Binder<Pg> + Send>> {
    match family {
        ScalarFamily::Bool => bind_array_as::<Bool>(array, encode_bool),
        ScalarFamily::Int => bind_array_as::<BigInt>(array, encode_int),
        ScalarFamily::Float => bind_array_as::<Double>(array, encode_float),
        ScalarFamily::Decimal => bind_array_as::<Numeric>(array, encode_decimal),
        ScalarFamily::String => bind_array_as::<Text>(array, encode_text),
        ScalarFamily::Date => bind_array_as::<Date>(array, encode_date),
        ScalarFamily::Time => bind_array_as::<Time>(array, encode_time),
        ScalarFamily::Timestamp => bind_array_as::<Timestamp>(array, encode_timestamp),
        ScalarFamily::TimestampTz => bind_array_as::<Timestamptz>(array, encode_timestamptz),
        ScalarFamily::Json => bind_array_as::<JsonSql>(array, encode_json),
        ScalarFamily::Jsonb => bind_array_as::<Jsonb>(array, encode_jsonb),
        ScalarFamily::Interval => bind_array_as::<IntervalSql>(array, encode_interval),
        // A replica holds no array of BLOB-stored elements.
        ScalarFamily::Bytes | ScalarFamily::Uuid => None,
    }
}

/// Bind an array of enum labels, or `None` when an element is not text.
///
/// `element_type` is the enum, or a domain over one, as `format_type` prints it.
pub(super) fn bind_enum_array(
    element_type: String,
    array: &PgArray,
) -> Option<Box<dyn Binder<Pg> + Send>> {
    Some(Box::new(EnumArray {
        element_type,
        labels: EncodedArray::new(array, encode_text)?,
    }))
}

/// A `text[]` bind cast to an array of `element_type`.
///
/// PostgreSQL's binary array format carries its element type's OID, which
/// diesel resolves only for a type declared at compile time.
struct EnumArray {
    element_type: String,
    labels: EncodedArray,
}

impl Binder<Pg> for EnumArray {
    fn walk<'b>(&'b self, out: &mut AstPass<'_, 'b, Pg>) -> QueryResult<()> {
        out.push_sql("CAST(");
        let bound = out.push_bind_param::<Array<Text>, EncodedArray>(&self.labels);
        out.push_sql(" AS ");
        out.push_sql(&self.element_type);
        out.push_sql("[])");
        bound
    }
}

/// The array cell a replica holds as JSON array `text`, each element read as
/// `element`, the column's declared element type, in the forms
/// [`PgAdapter`](super::PgAdapter) binds an uploaded array from.
///
/// # Errors
///
/// [`ValueError::Array`] for text that is not a rectangular JSON array, and
/// the error [`decode_cell`] gives for an element that is not a value of
/// `element`.
pub fn replica_array_cell(
    column: ColumnId,
    element: ScalarKindOf<Postgres>,
    text: &str,
) -> Result<ArrayCell<Pg18>, ValueError> {
    let array = PgArray::parse(text).ok_or(ValueError::Array { column })?;
    array
        .elements
        .iter()
        .map(|item| {
            if item.is_null() {
                Ok(Value::Null)
            } else {
                decode_cell(column, element, |declared| replica_element(item, declared))
            }
        })
        .collect::<Result<Vec<_>, _>>()
        .map(ArrayCell::Elements)
}

/// The non-null `item` read as `declared`, or [`Value::Missing`] when it is
/// not in the form [`bind_builtin_array`] binds for its family.
fn replica_element(item: &Json, declared: DeclaredType) -> Value<Postgres> {
    let value = match declared {
        DeclaredType::Bool => bool_element(item).map(Value::Bool),
        DeclaredType::Int(_) => int_element(item).map(Value::Int),
        DeclaredType::Float(width) => float_element(item).map(|double| {
            Value::Float(match width {
                FloatWidth::Single => at_float4(double),
                FloatWidth::Double => double,
            })
        }),
        DeclaredType::Decimal => decimal_element(item).map(Value::Decimal),
        DeclaredType::Text(_) | DeclaredType::Enum => {
            text_element(item).map(|text| Value::String(text.into()))
        }
        DeclaredType::Date => date_element(item).map(Value::Date),
        DeclaredType::Time => time_element(item).map(Value::Time),
        DeclaredType::Timestamp => timestamp_element(item).map(Value::Timestamp),
        DeclaredType::TimestampTz => timestamptz_element(item).map(Value::TimestampTz),
        DeclaredType::Json => json_element(item).map(|(_, document)| Value::Json(document)),
        DeclaredType::Jsonb => item
            .as_str()
            .and_then(|text| PgJsonb::parse(text).ok())
            .map(Value::Jsonb),
        DeclaredType::Interval => {
            interval_element(item).map(|interval| Value::Interval(Interval::from(interval)))
        }
        // A replica holds no array of BLOB-stored elements.
        DeclaredType::Bytes | DeclaredType::Uuid => None,
    };
    value.unwrap_or(Value::Missing)
}

fn int_element(item: &Json) -> Option<i64> {
    item.as_i64()
}

fn float_element(item: &Json) -> Option<f64> {
    item.as_f64()
}

fn text_element(item: &Json) -> Option<&str> {
    item.as_str()
}

fn date_element(item: &Json) -> Option<PgDate> {
    parse_date(item.as_str()?)
}

fn interval_element(item: &Json) -> Option<PgInterval> {
    sql_values::postgres::parse_interval(item.as_str()?).ok()
}

fn time_element(item: &Json) -> Option<PgTime> {
    parse_time(item.as_str()?)
}

fn timestamp_element(item: &Json) -> Option<PgTimestamp> {
    parse_timestamp(item.as_str()?)
}

fn timestamptz_element(item: &Json) -> Option<PgTimestampTz> {
    parse_timestamp_tz(item.as_str()?)
}

/// A JSON element, which the replica holds as a JSON string of its text,
/// answered as that text and the document it holds.
fn json_element(item: &Json) -> Option<(&str, Json)> {
    let text = item.as_str()?;
    Some((text, serde_json::from_str(text).ok()?))
}

/// `true`/`false`, or the `1`/`0` SQLite's `json_array` writes for a boolean.
fn bool_element(item: &Json) -> Option<bool> {
    match item {
        Json::Bool(flag) => Some(*flag),
        Json::Number(number) => match number.as_i64()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        },
        _ => None,
    }
}

/// A decimal element, written as a JSON string or number.
fn decimal_element<D: crate::backend::ScalarDecimal>(item: &Json) -> Option<D> {
    match item {
        Json::String(text) => D::parse_decimal(text),
        Json::Number(written) => D::parse_decimal(written.as_str()),
        _ => None,
    }
}

fn encode_int(value: &Json) -> Option<Vec<u8>> {
    Some(int_element(value)?.to_be_bytes().to_vec())
}

fn encode_float(value: &Json) -> Option<Vec<u8>> {
    Some(float_element(value)?.to_be_bytes().to_vec())
}

fn encode_text(value: &Json) -> Option<Vec<u8>> {
    Some(text_element(value)?.as_bytes().to_vec())
}

fn encode_date(value: &Json) -> Option<Vec<u8>> {
    Some(date_element(value)?.pg_days().to_be_bytes().to_vec())
}

/// An interval element, its binary format being microseconds, days, then months.
fn encode_interval(value: &Json) -> Option<Vec<u8>> {
    let interval = interval_element(value)?;
    let mut bytes = Vec::with_capacity(16);
    bytes.extend_from_slice(&interval.microseconds.to_be_bytes());
    bytes.extend_from_slice(&interval.days.to_be_bytes());
    bytes.extend_from_slice(&interval.months.to_be_bytes());
    Some(bytes)
}

fn encode_time(value: &Json) -> Option<Vec<u8>> {
    Some(time_element(value)?.micros().to_be_bytes().to_vec())
}

fn encode_timestamp(value: &Json) -> Option<Vec<u8>> {
    Some(timestamp_element(value)?.pg_micros().to_be_bytes().to_vec())
}

fn encode_timestamptz(value: &Json) -> Option<Vec<u8>> {
    Some(
        timestamptz_element(value)?
            .pg_micros()
            .to_be_bytes()
            .to_vec(),
    )
}

/// A JSON element, bound as the text the replica holds.
fn encode_json(value: &Json) -> Option<Vec<u8>> {
    Some(json_element(value)?.0.as_bytes().to_vec())
}

/// A `jsonb` element, its binary format being a version byte before the text.
fn encode_jsonb(value: &Json) -> Option<Vec<u8>> {
    let mut bytes = vec![1];
    bytes.extend(encode_json(value)?);
    Some(bytes)
}

fn encode_bool(value: &Json) -> Option<Vec<u8>> {
    Some(vec![u8::from(bool_element(value)?)])
}

/// A decimal element in `numeric`'s binary send format.
fn encode_decimal(value: &Json) -> Option<Vec<u8>> {
    let text = match value {
        Json::String(text) => text.as_str(),
        Json::Number(number) => number.as_str(),
        _ => return None,
    };
    let numeric = PgNumeric::from(text.parse::<BigDecimal>().ok()?);
    let sign: u16 = if matches!(numeric, PgNumeric::Negative { .. }) {
        0x4000
    } else {
        0
    };
    let (PgNumeric::Positive {
        weight,
        scale,
        digits,
    }
    | PgNumeric::Negative {
        weight,
        scale,
        digits,
    }) = numeric
    else {
        return None;
    };
    let mut bytes = Vec::with_capacity(8 + 2 * digits.len());
    bytes.extend_from_slice(&u16::try_from(digits.len()).ok()?.to_be_bytes());
    bytes.extend_from_slice(&weight.to_be_bytes());
    bytes.extend_from_slice(&sign.to_be_bytes());
    bytes.extend_from_slice(&scale.to_be_bytes());
    for digit in digits {
        bytes.extend_from_slice(&digit.to_be_bytes());
    }
    Some(bytes)
}

/// pgvector's `vector` type, resolved by name so its OID comes from the
/// database the bind runs against.
#[derive(diesel::sql_types::SqlType, diesel::query_builder::QueryId)]
#[diesel(postgres_type(name = "vector"))]
pub struct VectorType;

/// A single-precision vector in pgvector's binary send format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgVector {
    dimensions: u16,
    /// The dimension count, an unused word, then each element as big-endian `f32`.
    bytes: Vec<u8>,
}

impl PgVector {
    /// Read sqlite-vec's float32 BLOB, the elements as little-endian `f32`,
    /// or `None` when its length is not a whole number of elements or it
    /// holds more elements than pgvector's `u16` dimension count can name.
    #[must_use]
    pub fn from_float32_blob(blob: &[u8]) -> Option<Self> {
        let (elements, rest) = blob.as_chunks::<4>();
        if !rest.is_empty() {
            return None;
        }
        let dimensions = u16::try_from(elements.len()).ok()?;
        let mut bytes = Vec::with_capacity(4 + blob.len());
        bytes.extend_from_slice(&dimensions.to_be_bytes());
        bytes.extend_from_slice(&0_u16.to_be_bytes());
        for &element in elements {
            bytes.extend_from_slice(&f32::from_le_bytes(element).to_be_bytes());
        }
        Some(Self { dimensions, bytes })
    }

    /// The number of elements.
    #[must_use]
    pub const fn dimensions(&self) -> u16 {
        self.dimensions
    }
}

impl ToSql<VectorType, Pg> for PgVector {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Pg>) -> serialize::Result {
        out.write_all(&self.bytes)?;
        Ok(IsNull::No)
    }
}

/// Bind sqlite-vec's float32 BLOB as a pgvector `vector`, or `None` when the
/// BLOB is not a whole number of `f32` elements or not `dimensions` of them.
pub(super) fn bind_vector(
    blob: &[u8],
    dimensions: Option<u32>,
) -> Option<Box<dyn Binder<Pg> + Send>> {
    let vector = PgVector::from_float32_blob(blob)?;
    if dimensions.is_some_and(|expected| expected != u32::from(vector.dimensions())) {
        return None;
    }
    Some(bind_as::<VectorType, PgVector>(vector))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::backend::{IntWidth, ScalarKind, TextWidth};
    use crate::catalog_helpers::{column_array_element_kind, resolve_table};

    const BIGINT: DeclaredType = DeclaredType::Int(IntWidth::SixtyFour);

    fn replica_cases() -> [(DeclaredType, &'static str, Value<Postgres>); 14] {
        let date = parse_date("2024-03-04").unwrap();
        let time = parse_time("05:06:07").unwrap();
        let stamp = parse_timestamp("2024-03-04 05:06:07").unwrap();
        let instant = parse_timestamp_tz("2024-03-04 05:06:07+00").unwrap();
        [
            (DeclaredType::Bool, "[0]", Value::Bool(false)),
            (BIGINT, "[-2]", Value::Int(-2)),
            (
                DeclaredType::Float(FloatWidth::Double),
                "[0.1]",
                Value::Float(0.1),
            ),
            (
                DeclaredType::Float(FloatWidth::Single),
                "[0.1]",
                Value::Float(f64::from(0.1_f32)),
            ),
            (
                DeclaredType::Decimal,
                "[\"12.50\"]",
                Value::Decimal(sql_values::postgres::PgNumeric::parse("12.50").unwrap()),
            ),
            (
                DeclaredType::Decimal,
                "[12.5]",
                Value::Decimal(sql_values::postgres::PgNumeric::parse("12.5").unwrap()),
            ),
            (
                DeclaredType::Text(TextWidth::Fixed),
                "[\"ab\"]",
                Value::String("ab".into()),
            ),
            (DeclaredType::Date, "[\"2024-03-04\"]", Value::Date(date)),
            (DeclaredType::Time, "[\"05:06:07\"]", Value::Time(time)),
            (
                DeclaredType::Timestamp,
                "[\"2024-03-04 05:06:07\"]",
                Value::Timestamp(stamp),
            ),
            (
                DeclaredType::TimestampTz,
                "[\"2024-03-04 06:06:07+01:00\"]",
                Value::TimestampTz(instant),
            ),
            (
                DeclaredType::Json,
                r#"["{\"a\":1}"]"#,
                Value::Json(json!({"a": 1})),
            ),
            (
                DeclaredType::Jsonb,
                r#"["[1]"]"#,
                Value::Jsonb(PgJsonb::parse("[1]").unwrap()),
            ),
            (
                DeclaredType::Interval,
                "[\"00:15:00\"]",
                Value::Interval(Interval::parse("00:15:00").unwrap()),
            ),
        ]
    }

    /// Each family's elements read as the values its array bind sends.
    #[test]
    fn every_builtin_family_reads_its_replica_elements() {
        let database = crate::testdb::live_database(
            "CREATE TABLE replica_arrays (id BIGINT PRIMARY KEY, \
             flags BOOLEAN[], integers BIGINT[], doubles DOUBLE PRECISION[], singles REAL[], \
             decimals NUMERIC[], numbers NUMERIC[], labels CHAR(2)[], dates DATE[], times TIME[], \
             stamps TIMESTAMP[], instants TIMESTAMPTZ[], documents JSON[], \
             binary_documents JSONB[], spans INTERVAL[]);",
        );
        let catalog = database.read();
        let columns = resolve_table::<Pg18, _>(
            &catalog,
            "replica_arrays",
            &[
                "flags",
                "integers",
                "doubles",
                "singles",
                "decimals",
                "numbers",
                "labels",
                "dates",
                "times",
                "stamps",
                "instants",
                "documents",
                "binary_documents",
                "spans",
            ],
        )
        .unwrap()
        .unwrap();
        for (column, (declared, text, expected)) in
            columns.column_ids.into_iter().zip(replica_cases())
        {
            let element =
                column_array_element_kind::<Postgres>(&catalog, columns.table_id, column).unwrap();
            assert_eq!(element, ScalarKind::Builtin(declared));
            assert_eq!(
                crate::patchset::replica_array_cell(column, element, text),
                Ok(ArrayCell::Elements(vec![expected])),
                "{declared:?} {text}"
            );
            assert_eq!(
                crate::patchset::replica_array_cell(column, element, "[null]"),
                Ok(ArrayCell::Elements(vec![Value::Null])),
                "{declared:?}"
            );
            assert_eq!(
                crate::patchset::replica_array_cell(column, element, "[]"),
                Ok(ArrayCell::Elements(vec![])),
                "{declared:?}"
            );
            for refused in ["null", "{}", "[[null],[null,null]]", "[{}]"] {
                assert!(
                    crate::patchset::replica_array_cell(column, element, refused).is_err(),
                    "{declared:?} {refused}"
                );
            }
        }
    }
}
