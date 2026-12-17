//! Value decoding shared by the diesel-typed query API and the diesel-backed
//! re-execution connectors.
//!
//! One decode convention, reachable from both `diesel-typed` (which renders a
//! typed query and reads back its binds) and `executor-diesel` (which runs a
//! captured query and reads back its rows). Both need the same question
//! answered: given a raw value the database handed over and whatever runtime
//! type tag came with it, which [`Value`] variant is it?
//!
//! Every arm delegates the byte reading to diesel's own `FromSql` for the Rust
//! type the tag means. Diesel wrote those readers for the wire format it also
//! serializes, so a second reader here would only be a second place for the two
//! to disagree. What stays subql's own is the dispatch: which `Value` variant a
//! tag becomes, and which tags have no variant and are refused.

use crate::backend::Value;
use crate::RegisterError;
use alloc::format;
use alloc::string::{String, ToString};
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
use core::num::NonZeroU32;
use diesel::backend::Backend;
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary",
    feature = "diesel-typed-mysql",
    feature = "executor-diesel-mysql",
    feature = "executor-diesel-async-mysql"
))]
use diesel::deserialize::FromSql;
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
use diesel::pg::{Pg, PgValue};
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
use diesel::sql_types;
use sql_values::postgres::{PgDate, PgTime, PgTimestamp, PgTimestampTz};

/// Postgres built-in scalar type OIDs, as `diesel` itself declares them in
/// `sql_types` (`#[diesel(postgres_type(oid = ...))]`).
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
pub mod oid {
    pub const BOOL: u32 = 16;
    pub const BYTEA: u32 = 17;
    pub const NAME: u32 = 19;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const TEXT: u32 = 25;
    pub const JSON: u32 = 114;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const BPCHAR: u32 = 1042;
    pub const VARCHAR: u32 = 1043;
    pub const DATE: u32 = 1082;
    pub const TIME: u32 = 1083;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const INTERVAL: u32 = 1186;
    pub const NUMERIC: u32 = 1700;
    pub const UUID: u32 = 2950;
    pub const JSONB: u32 = 3802;
}

/// Map an owned SQLite bind value to a `Value<SQLite>`.
///
/// SQLite has no boolean or uuid storage class, so those arrive as integer or
/// text, and a BLOB maps to [`Value::Bytes`]. The mapping is total over
/// `OwnedSqliteBindValue`.
#[cfg(feature = "diesel-typed-sqlite")]
#[must_use]
pub fn owned_sqlite_canonical(value: &diesel::sqlite::OwnedSqliteBindValue) -> Canonical {
    use diesel::sqlite::OwnedSqliteBindValue as V;
    match value {
        V::I32(i) => Canonical::Int(i64::from(*i)),
        V::I64(i) => Canonical::Int(*i),
        V::F64(f) => Canonical::Float(*f),
        V::String(s) => Canonical::Text(s.as_ref().to_string()),
        V::Binary(b) => Canonical::Bytes(b.to_vec()),
        V::Null => Canonical::Null,
    }
}

/// Decode one MySQL bind into a `Value<MySql>` by its `MysqlType`.
///
/// The buffer is a native-endian client buffer, and `None` bytes are a SQL
/// NULL. Integers read by their actual byte length, which also handles `bool`
/// (serialized as a 4-byte `i32`).
#[cfg(any(
    feature = "diesel-typed-mysql",
    feature = "executor-diesel-mysql",
    feature = "executor-diesel-async-mysql"
))]
pub fn mysql_canonical(
    bytes: Option<&[u8]>,
    ty: diesel::mysql::MysqlType,
) -> Result<Canonical, RegisterError> {
    use diesel::mysql::MysqlType as T;
    let Some(b) = bytes else {
        return Ok(Canonical::Null);
    };
    let value = match ty {
        T::Tiny | T::Short | T::Long | T::LongLong => Canonical::Int(mysql_int_ne(b, true)?),
        T::UnsignedTiny | T::UnsignedShort | T::UnsignedLong | T::UnsignedLongLong => {
            Canonical::Int(mysql_int_ne(b, false)?)
        }
        T::Float => Canonical::Float(f64::from(f32::from_ne_bytes(fixed(b, "mysql float")?))),
        T::Double => Canonical::Float(f64::from_ne_bytes(fixed(b, "mysql double")?)),
        T::String | T::Enum | T::Set => {
            let s = core::str::from_utf8(b).map_err(|_| {
                RegisterError::UnsupportedSql(
                    "diesel MySQL text bind is not valid UTF-8".to_string(),
                )
            })?;
            Canonical::Text(s.to_string())
        }
        T::Blob => Canonical::Bytes(mysql_from_sql::<
            diesel::sql_types::Binary,
            alloc::vec::Vec<u8>,
        >(b, ty, "blob")?),
        T::Numeric => Canonical::Decimal(mysql_from_sql::<
            diesel::sql_types::Numeric,
            bigdecimal::BigDecimal,
        >(b, ty, "numeric")?),
        T::Date => Canonical::Date(in_pg_range(
            pg_chrono::date_to_pg(
                mysql_from_sql::<diesel::sql_types::Date, chrono::NaiveDate>(b, ty, "date")?,
            ),
            "date",
        )?),
        T::Time => Canonical::Time(in_pg_range(
            pg_chrono::time_to_pg(
                mysql_from_sql::<diesel::sql_types::Time, chrono::NaiveTime>(b, ty, "time")?,
            ),
            "time",
        )?),
        T::DateTime => Canonical::Timestamp(in_pg_range(
            pg_chrono::timestamp_to_pg(mysql_from_sql::<
                diesel::sql_types::Datetime,
                chrono::NaiveDateTime,
            >(b, ty, "datetime")?),
            "datetime",
        )?),
        T::Timestamp => Canonical::Timestamp(in_pg_range(
            pg_chrono::timestamp_to_pg(mysql_from_sql::<
                diesel::sql_types::Timestamp,
                chrono::NaiveDateTime,
            >(b, ty, "timestamp")?),
            "timestamp",
        )?),
        // MySQL has no JSON bind tag: a JSON column binds as `String` and the
        // arm above reads it. `Bit` is the one tag today with no `Value`
        // payload, and `MysqlType` is `#[non_exhaustive]`, so a tag diesel adds
        // later lands here too and is refused by name rather than mis-decoded.
        other => {
            return Err(RegisterError::UnsupportedSql(format!(
                "unsupported diesel MySQL bind type ({other:?}); SubQL's `Value` has no payload \
                 for it to become"
            )))
        }
    };
    Ok(value)
}

/// Read one MySQL client bind through diesel's `FromSql` for `T`.
///
/// The peer of [`pg_from_sql`], and for the same reason: diesel wrote the
/// readers for the buffer shapes it also serializes, so a second reader here
/// would only be a second place for the two to disagree. Notably the temporal
/// tags carry diesel's `MysqlTime` struct rather than text or an integer.
#[cfg(any(
    feature = "diesel-typed-mysql",
    feature = "executor-diesel-mysql",
    feature = "executor-diesel-async-mysql"
))]
fn mysql_from_sql<ST, T>(
    bytes: &[u8],
    ty: diesel::mysql::MysqlType,
    what: &str,
) -> Result<T, RegisterError>
where
    T: FromSql<ST, diesel::mysql::Mysql>,
{
    T::from_sql(diesel::mysql::MysqlValue::new(bytes, ty))
        .map_err(|e| RegisterError::UnsupportedSql(format!("diesel MySQL {what} bind: {e}")))
}

/// Read a native-endian MySQL integer bind of 1/2/4/8 bytes into an `i64`,
/// interpreting the bytes as signed or unsigned per the `MysqlType`.
#[cfg(any(
    feature = "diesel-typed-mysql",
    feature = "executor-diesel-mysql",
    feature = "executor-diesel-async-mysql"
))]
fn mysql_int_ne(b: &[u8], signed: bool) -> Result<i64, RegisterError> {
    Ok(match (b.len(), signed) {
        (1, true) => i64::from(i8::from_ne_bytes(fixed(b, "mysql tiny")?)),
        (1, false) => i64::from(u8::from_ne_bytes(fixed(b, "mysql utiny")?)),
        (2, true) => i64::from(i16::from_ne_bytes(fixed(b, "mysql short")?)),
        (2, false) => i64::from(u16::from_ne_bytes(fixed(b, "mysql ushort")?)),
        (4, true) => i64::from(i32::from_ne_bytes(fixed(b, "mysql long")?)),
        (4, false) => i64::from(u32::from_ne_bytes(fixed(b, "mysql ulong")?)),
        (8, true) => i64::from_ne_bytes(fixed(b, "mysql longlong")?),
        (8, false) => {
            i64::try_from(u64::from_ne_bytes(fixed(b, "mysql ulonglong")?)).map_err(|_| {
                RegisterError::UnsupportedSql(
                    "diesel MySQL unsigned bind exceeds i64 range".to_string(),
                )
            })?
        }
        (n, _) => return Err(bad_len("mysql integer", n)),
    })
}

/// Decode one Postgres binary-format bind value into a `Value<Postgres>`.
/// `None` bytes are a SQL NULL.
///
/// The OID dispatch is subql's, since it decides which `Value` variant a bind
/// becomes, but each arm's bytes are read by diesel's own `FromSql` for the
/// Rust type that OID means. Diesel wrote those binary readers for the wire
/// format it also serializes, so re-implementing them here only added a second
/// place for the two to disagree.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
pub fn pg_canonical(bytes: Option<&[u8]>, type_oid: u32) -> Result<Canonical, RegisterError> {
    let Some(b) = bytes else {
        return Ok(Canonical::Null);
    };
    pg_builtin_canonical(b, type_oid)?.ok_or_else(|| unsupported_pg_type(type_oid))
}

/// The refusal of a value of `type_oid`, a type with no `Value` variant.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
fn unsupported_pg_type(type_oid: u32) -> RegisterError {
    RegisterError::UnsupportedSql(format!(
        "unsupported diesel bind type (Postgres OID {type_oid}); SubQL reads the scalar types \
         its own `Value` carries, so an array, a range, or a user-declared enum, domain or \
         composite has no `Value` variant to become"
    ))
}

/// The non-NULL value `b` of the builtin type `type_oid`, or `None` when
/// `type_oid` names no builtin type subql reads.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
fn pg_builtin_canonical(b: &[u8], type_oid: u32) -> Result<Option<Canonical>, RegisterError> {
    Ok(Some(match type_oid {
        oid::BOOL => Canonical::Bool(pg_from_sql::<sql_types::Bool, bool>(b, type_oid, "bool")?),
        oid::INT2 => Canonical::Int(i64::from(pg_from_sql::<sql_types::SmallInt, i16>(
            b, type_oid, "int2",
        )?)),
        oid::INT4 => Canonical::Int(i64::from(pg_from_sql::<sql_types::Integer, i32>(
            b, type_oid, "int4",
        )?)),
        oid::INT8 => Canonical::Int(pg_from_sql::<sql_types::BigInt, i64>(b, type_oid, "int8")?),
        oid::FLOAT4 => Canonical::Float(f64::from(pg_from_sql::<sql_types::Float, f32>(
            b, type_oid, "float4",
        )?)),
        oid::FLOAT8 => Canonical::Float(pg_from_sql::<sql_types::Double, f64>(
            b, type_oid, "float8",
        )?),
        oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME => {
            Canonical::Text(pg_from_sql::<sql_types::Text, String>(b, type_oid, "text")?)
        }
        oid::UUID => Canonical::Uuid(pg_from_sql::<sql_types::Uuid, uuid::Uuid>(
            b, type_oid, "uuid",
        )?),
        oid::BYTEA => Canonical::Bytes(pg_from_sql::<sql_types::Binary, alloc::vec::Vec<u8>>(
            b, type_oid, "bytea",
        )?),
        oid::TIMESTAMP => {
            let micros = pg_from_sql::<sql_types::Timestamp, diesel::pg::data_types::PgTimestamp>(
                b,
                type_oid,
                "timestamp",
            )?
            .0;
            Canonical::Timestamp(in_pg_range(
                PgTimestamp::from_pg_micros(micros),
                "timestamp",
            )?)
        }
        oid::TIMESTAMPTZ => {
            let micros =
                pg_from_sql::<sql_types::Timestamptz, diesel::pg::data_types::PgTimestamp>(
                    b,
                    type_oid,
                    "timestamptz",
                )?
                .0;
            Canonical::TimestampTz(in_pg_range(
                PgTimestampTz::from_pg_micros(micros),
                "timestamptz",
            )?)
        }
        oid::DATE => {
            let days = pg_from_sql::<sql_types::Date, diesel::pg::data_types::PgDate>(
                b, type_oid, "date",
            )?
            .0;
            Canonical::Date(in_pg_range(PgDate::from_pg_days(days), "date")?)
        }
        oid::TIME => {
            let micros = pg_from_sql::<sql_types::Time, diesel::pg::data_types::PgTime>(
                b, type_oid, "time",
            )?
            .0;
            Canonical::Time(in_pg_range(PgTime::from_micros(micros), "time")?)
        }
        oid::NUMERIC => Canonical::Decimal(pg_from_sql::<
            sql_types::Numeric,
            bigdecimal::BigDecimal,
        >(b, type_oid, "numeric")?),
        oid::JSON => Canonical::Json(pg_from_sql::<sql_types::Json, serde_json::Value>(
            b, type_oid, "json",
        )?),
        oid::JSONB => Canonical::Jsonb(pg_from_sql::<sql_types::Jsonb, serde_json::Value>(
            b, type_oid, "jsonb",
        )?),
        oid::INTERVAL => {
            let interval = pg_from_sql::<sql_types::Interval, diesel::pg::data_types::PgInterval>(
                b, type_oid, "interval",
            )?;
            Canonical::Interval(crate::backend::Interval::from(
                sql_values::postgres::PgInterval {
                    months: interval.months,
                    days: interval.days,
                    microseconds: interval.microseconds,
                },
            ))
        }
        _ => return Ok(None),
    }))
}

/// Read one Postgres binary bind through diesel's `FromSql` for `T`.
///
/// `ty` names the arm in the error, since diesel's own message describes the
/// Rust type it was decoding rather than the bind that carried it.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
fn pg_from_sql<ST, T: FromSql<ST, Pg>>(
    bytes: &[u8],
    type_oid: u32,
    ty: &str,
) -> Result<T, RegisterError> {
    // Zero is not a Postgres OID, and every arm above matches a real one.
    let lookup = NonZeroU32::new(type_oid)
        .ok_or_else(|| RegisterError::UnsupportedSql("diesel bind carries OID 0".to_string()))?;
    T::from_sql(PgValue::new(bytes, &lookup))
        .map_err(|e| RegisterError::UnsupportedSql(format!("diesel {ty} bind: {e}")))
}

/// diesel's form of a `numeric`, or `None` for an infinity, which diesel's
/// `PgNumeric` does not carry.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pg-sqlite-emu"
))]
pub(crate) fn diesel_numeric(
    numeric: &sql_values::postgres::PgNumeric,
) -> Option<diesel::pg::data_types::PgNumeric> {
    if numeric.is_nan() {
        return Some(diesel::pg::data_types::PgNumeric::NaN);
    }
    crate::backend::ScalarDecimal::to_big_decimal(numeric)
        .map(|decimal| diesel::pg::data_types::PgNumeric::from(decimal.as_ref()))
}

/// The bytes type `type_oid`'s send function writes for `value`, the inverse
/// of [`pg_canonical`], written by diesel's own `ToSql`.
///
/// # Errors
///
/// [`RegisterError::UnsupportedSql`] when `value` is not a value of
/// `type_oid`, or diesel refuses to write it.
#[cfg(feature = "pg-sqlite-emu")]
pub fn pg_send(
    value: &Value<crate::backend::Postgres>,
    type_oid: u32,
) -> Result<alloc::vec::Vec<u8>, RegisterError> {
    use diesel::pg::data_types::{PgDate, PgTime, PgTimestamp};
    use diesel::pg::{PgMetadataLookup, PgTypeMetadata};
    use diesel::query_builder::bind_collector::{BindCollector, RawBytesBindCollector};
    use diesel::serialize::ToSql;
    use diesel::sql_types::HasSqlType;

    /// Builtin types carry fixed OIDs and never look one up.
    struct NoLookup;

    impl PgMetadataLookup for NoLookup {
        fn lookup_type(&mut self, _type_name: &str, _schema: Option<&str>) -> PgTypeMetadata {
            PgTypeMetadata::new(0, 0)
        }
    }

    fn send<ST, T>(value: &T) -> Result<alloc::vec::Vec<u8>, RegisterError>
    where
        Pg: HasSqlType<ST>,
        T: ToSql<ST, Pg>,
    {
        let mut collector = RawBytesBindCollector::<Pg>::new();
        collector
            .push_bound_value::<ST, T>(value, &mut NoLookup)
            .map_err(|e| RegisterError::UnsupportedSql(format!("diesel send: {e}")))?;
        collector
            .binds
            .pop()
            .flatten()
            .ok_or_else(|| RegisterError::UnsupportedSql("diesel send wrote a NULL".to_string()))
    }

    let narrow =
        |what: &str| RegisterError::UnsupportedSql(format!("{value:?} does not fit {what}"));
    match (type_oid, value) {
        (oid::BOOL, Value::Bool(b)) => send::<sql_types::Bool, bool>(b),
        (oid::INT2, Value::Int(i)) => {
            send::<sql_types::SmallInt, i16>(&i16::try_from(*i).map_err(|_| narrow("int2"))?)
        }
        (oid::INT4, Value::Int(i)) => {
            send::<sql_types::Integer, i32>(&i32::try_from(*i).map_err(|_| narrow("int4"))?)
        }
        (oid::INT8, Value::Int(i)) => send::<sql_types::BigInt, i64>(i),
        // A float4 column's value is already on the float4 grid.
        #[allow(clippy::cast_possible_truncation)]
        (oid::FLOAT4, Value::Float(f)) => send::<sql_types::Float, f32>(&(*f as f32)),
        (oid::FLOAT8, Value::Float(f)) => send::<sql_types::Double, f64>(f),
        (oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME, Value::String(s)) => {
            send::<sql_types::Text, String>(s)
        }
        (oid::UUID, Value::Uuid(u)) => {
            send::<sql_types::Uuid, uuid::Uuid>(&uuid::Uuid::from_bytes(*u.as_bytes()))
        }
        (oid::BYTEA, Value::Bytes(b)) => send::<sql_types::Binary, alloc::vec::Vec<u8>>(b),
        (oid::TIMESTAMP, Value::Timestamp(t)) => {
            send::<sql_types::Timestamp, PgTimestamp>(&PgTimestamp(t.pg_micros()))
        }
        (oid::TIMESTAMPTZ, Value::TimestampTz(t)) => {
            send::<sql_types::Timestamptz, PgTimestamp>(&PgTimestamp(t.pg_micros()))
        }
        (oid::DATE, Value::Date(d)) => send::<sql_types::Date, PgDate>(&PgDate(d.pg_days())),
        (oid::TIME, Value::Time(t)) => send::<sql_types::Time, PgTime>(&PgTime(t.micros())),
        (oid::NUMERIC, Value::Decimal(d)) => diesel_numeric(d).map_or_else(
            || {
                Err(RegisterError::UnsupportedSql(format!(
                    "{value:?} has no diesel numeric form"
                )))
            },
            |numeric| send::<sql_types::Numeric, diesel::pg::data_types::PgNumeric>(&numeric),
        ),
        (oid::JSON, Value::Json(j)) => send::<sql_types::Json, serde_json::Value>(j),
        (oid::JSONB, Value::Jsonb(j)) => {
            let document: serde_json::Value = serde_json::from_str(&j.to_string())
                .map_err(|e| RegisterError::UnsupportedSql(format!("jsonb send: {e}")))?;
            send::<sql_types::Jsonb, serde_json::Value>(&document)
        }
        (oid::INTERVAL, Value::Interval(i)) => {
            send::<sql_types::Interval, diesel::pg::data_types::PgInterval>(
                &diesel::pg::data_types::PgInterval::new(i.microseconds(), i.days(), i.months()),
            )
        }
        _ => Err(RegisterError::UnsupportedSql(format!(
            "{value:?} has no binary form for Postgres OID {type_oid}"
        ))),
    }
}

#[must_use]
pub fn bad_len(ty: &str, got: usize) -> RegisterError {
    RegisterError::UnsupportedSql(format!("diesel {ty} bind has unexpected byte length {got}"))
}

pub fn fixed<const N: usize>(b: &[u8], ty: &str) -> Result<[u8; N], RegisterError> {
    b.try_into().map_err(|_| bad_len(ty, b.len()))
}

/// One row of a result whose shape is not known at compile time, decoded
/// column by column.
///
/// `diesel::sql_query(...).load::<T>()` needs `T: QueryableByName`, and that
/// trait's only method receives the row itself, so a `T` that iterates the row
/// positionally needs no schema, no `table!`, and no column list. That is what
/// lets a captured query of arbitrary shape be read at all.
#[derive(Clone, Debug, PartialEq)]
pub struct DynamicRow<B: crate::backend::Backend> {
    /// Column names as the database reported them, in projection order.
    pub columns: alloc::vec::Vec<String>,
    /// Column values, in the same order as [`Self::columns`].
    pub values: alloc::vec::Vec<Value<B>>,
    /// The cells of a type no builtin decoder reads, each
    /// [`Value::Missing`] in [`Self::values`] until [`resolve_rows`]
    /// reads it.
    pub unresolved: alloc::vec::Vec<UnresolvedCell>,
}

/// A non-NULL cell of a type the connection names only by its OID, a
/// user-declared type whose kind only the database's catalog answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnresolvedCell {
    /// The cell's position in its row.
    pub index: usize,
    /// The OID the database reported for the cell's type.
    pub type_oid: u32,
    /// The cell's binary form.
    pub bytes: alloc::vec::Vec<u8>,
}

/// One read field, or the cell a catalog lookup has to resolve.
#[derive(Clone, Debug, PartialEq)]
pub enum FieldRead {
    /// A field read into its canonical spelling.
    Read(Canonical),
    /// A non-NULL field of a type no builtin decoder reads.
    Unresolved {
        /// The OID the database reported for the field's type.
        type_oid: u32,
        /// The field's binary form.
        bytes: alloc::vec::Vec<u8>,
    },
}

/// Reads every unresolved cell of `rows` whose type is one of
/// `enumerated`, an enumerated type's binary form being its label's text.
///
/// # Errors
/// [`diesel::result::Error::DeserializationError`] for a cell of any other
/// type, which has no `Value` variant, or of a label that is not UTF-8.
pub fn resolve_rows<B: SpellCanonical>(
    rows: &mut [DynamicRow<B>],
    enumerated: &[u32],
) -> diesel::QueryResult<()> {
    for row in rows {
        row.resolve(enumerated).map_err(|error| {
            diesel::result::Error::DeserializationError(alloc::boxed::Box::new(error))
        })?;
    }
    Ok(())
}

/// The type OIDs of the unresolved cells of `rows`, each once.
#[must_use]
pub fn unresolved_oids<B: crate::backend::Backend>(rows: &[DynamicRow<B>]) -> alloc::vec::Vec<u32> {
    let oids: alloc::collections::BTreeSet<u32> = rows
        .iter()
        .flat_map(|row| row.unresolved.iter().map(|cell| cell.type_oid))
        .collect();
    oids.into_iter().collect()
}

#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
mod pg_catalog {
    diesel::table! {
        /// The columns of PostgreSQL's type catalog naming an enumerated type.
        pg_catalog.pg_type (oid) {
            oid -> diesel::sql_types::Oid,
            typtype -> diesel::sql_types::CChar,
        }
    }
}

/// The query answering which of `oids` name enumerated types.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
#[must_use]
pub fn enumerated_types_query(
    oids: alloc::vec::Vec<u32>,
) -> pg_catalog::pg_type::BoxedQuery<'static, Pg, diesel::sql_types::Oid> {
    use diesel::{ExpressionMethods, QueryDsl};
    use pg_catalog::pg_type;

    pg_type::table
        .filter(pg_type::typtype.eq(b'e'))
        .filter(pg_type::oid.eq_any(oids))
        .select(pg_type::oid)
        .into_boxed()
}

impl<B: SpellCanonical> DynamicRow<B> {
    fn resolve(&mut self, enumerated: &[u32]) -> Result<(), RegisterError> {
        for cell in core::mem::take(&mut self.unresolved) {
            if !enumerated.contains(&cell.type_oid) {
                return Err(RegisterError::UnsupportedSql(format!(
                    "the type with OID {} is no enumerated type, and subql carries no `Value` \
                     for an array, a range, or a user-declared domain or composite",
                    cell.type_oid
                )));
            }
            let label = String::from_utf8(cell.bytes).map_err(|_| {
                RegisterError::UnsupportedSql(format!(
                    "a label of the enumerated type with OID {} is not UTF-8",
                    cell.type_oid
                ))
            })?;
            if let Some(value) = self.values.get_mut(cell.index) {
                *value = B::value_from_canonical(Canonical::Text(label));
            }
        }
        Ok(())
    }
}

impl<DB, B> diesel::deserialize::QueryableByName<DB> for DynamicRow<B>
where
    DB: RowFieldDecode,
    B: SpellCanonical,
{
    fn build<'a>(row: &impl diesel::row::NamedRow<'a, DB>) -> diesel::deserialize::Result<Self> {
        use diesel::row::{Field, Row};

        let count = row.field_count();
        let mut columns = alloc::vec::Vec::with_capacity(count);
        let mut values = alloc::vec::Vec::with_capacity(count);
        let mut unresolved = alloc::vec::Vec::new();
        for index in 0..count {
            let field = Row::get(row, index).ok_or_else(|| {
                alloc::boxed::Box::<dyn core::error::Error + Send + Sync>::from(alloc::format!(
                    "row reported {count} fields but field {index} is absent"
                ))
            })?;
            columns.push(field.field_name().unwrap_or_default().to_string());
            // Reading is the connection's job, spelling is the declared
            // backend's, which is what lets the two differ.
            let read = DB::read_field(field.value()).map_err(|e| {
                alloc::boxed::Box::<dyn core::error::Error + Send + Sync>::from(alloc::format!(
                    "{e}"
                ))
            })?;
            match read {
                FieldRead::Read(canonical) => values.push(B::value_from_canonical(canonical)),
                FieldRead::Unresolved { type_oid, bytes } => {
                    unresolved.push(UnresolvedCell {
                        index,
                        type_oid,
                        bytes,
                    });
                    values.push(Value::Missing);
                }
            }
        }
        Ok(Self {
            columns,
            values,
            unresolved,
        })
    }
}

// These exercise the Postgres decoder, so they compile exactly where it does.
#[cfg(all(
    test,
    any(
        feature = "diesel-typed",
        feature = "executor-diesel-postgres",
        feature = "executor-diesel-async-postgres",
        feature = "pgoutput-binary"
    )
))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::backend::Postgres;

    #[test]
    fn decode_scalars() {
        assert_eq!(pg_canonical(None, oid::INT4).unwrap(), Canonical::Null);
        assert_eq!(
            pg_canonical(Some(&5i32.to_be_bytes()), oid::INT4).unwrap(),
            Canonical::Int(5)
        );
        assert_eq!(
            pg_canonical(Some(&(-7i64).to_be_bytes()), oid::INT8).unwrap(),
            Canonical::Int(-7)
        );
        assert_eq!(
            pg_canonical(Some(&3.5f64.to_be_bytes()), oid::FLOAT8).unwrap(),
            Canonical::Float(3.5)
        );
        assert_eq!(
            pg_canonical(Some(&[1]), oid::BOOL).unwrap(),
            Canonical::Bool(true)
        );
        assert_eq!(
            pg_canonical(Some(b"hello"), oid::TEXT).unwrap(),
            Canonical::Text("hello".into())
        );
    }

    /// A decimal reads as PostgreSQL's `numeric` while PostgreSQL can hold
    /// it, and as a cell the row did not carry past that range, which no
    /// PostgreSQL row reaches.
    #[test]
    fn a_decimal_past_the_numeric_range_reads_as_not_carried() {
        let read =
            |text: &str| Postgres::value_from_canonical(Canonical::Decimal(text.parse().unwrap()));
        assert_eq!(
            read("12.50"),
            Value::Decimal(sql_values::postgres::PgNumeric::parse("12.50").unwrap())
        );
        assert_eq!(read("1e200000"), Value::Missing);
    }

    /// A `numeric` is sent as PostgreSQL 18.7's `numeric_send` writes it,
    /// `NaN` included, and an infinity, which diesel's binary `numeric` does
    /// not carry, is refused.
    #[cfg(feature = "pg-sqlite-emu")]
    #[test]
    fn a_numeric_is_sent_as_postgres_writes_it_and_an_infinity_is_refused() {
        let send = |text: &str| {
            pg_send(
                &Value::Decimal(sql_values::postgres::PgNumeric::parse(text).unwrap()),
                oid::NUMERIC,
            )
        };
        assert_eq!(
            send("12.50").unwrap(),
            [0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x0c, 0x13, 0x88]
        );
        assert_eq!(
            send("NaN").unwrap(),
            [0x00, 0x00, 0x00, 0x00, 0xc0, 0x00, 0x00, 0x00]
        );
        for text in ["Infinity", "-Infinity"] {
            assert!(
                matches!(send(text), Err(RegisterError::UnsupportedSql(_))),
                "{text}"
            );
        }
    }

    #[test]
    fn decode_uuid_is_canonical() {
        let bytes: [u8; 16] = [
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00,
        ];
        assert_eq!(
            pg_canonical(Some(&bytes), oid::UUID).unwrap(),
            Canonical::Uuid(uuid::Uuid::from_bytes(bytes))
        );
    }

    /// A type with no `Value` variant to become is refused by OID, and the
    /// refusal names the OID so the caller can look it up. The example is a
    /// type diesel itself can read, the array of a type subql does read, so
    /// what is missing is subql's payload, not diesel's reader.
    #[test]
    fn a_type_with_no_value_variant_is_refused_by_oid() {
        let refusal = pg_canonical(Some(&[0, 0, 0, 0]), 1001);
        assert!(
            matches!(
                &refusal,
                Err(RegisterError::UnsupportedSql(message))
                    if message.contains("OID 1001")
            ),
            "bytea[] (OID 1001) should be refused naming its OID, got {refusal:?}"
        );
    }

    /// An interval's binary form is microseconds, days and months, read
    /// apart rather than folded into one span. PostgreSQL spells it as an
    /// interval, and the engines without the type as the text it prints. A
    /// value too short to hold the three is refused.
    #[test]
    fn decode_interval_keeps_its_three_fields() {
        let mut bytes = 14_706_789_000_i64.to_be_bytes().to_vec();
        bytes.extend_from_slice(&(-3_i32).to_be_bytes());
        bytes.extend_from_slice(&14_i32.to_be_bytes());
        let interval =
            crate::backend::Interval::parse("1 year 2 mons -3 days +04:05:06.789").unwrap();
        let canonical = pg_canonical(Some(&bytes), oid::INTERVAL).unwrap();
        assert_eq!(canonical, Canonical::Interval(interval));
        assert_eq!(
            Postgres::value_from_canonical(canonical.clone()),
            Value::Interval(interval)
        );
        let printed = String::from("1 year 2 mons -3 days +04:05:06.789");
        assert_eq!(
            <crate::backend::MySql>::value_from_canonical(canonical.clone()),
            Value::String(printed.clone())
        );
        assert_eq!(
            crate::backend::SQLite::value_from_canonical(canonical),
            Value::String(printed)
        );
        assert!(pg_canonical(Some(&bytes[..4]), oid::INTERVAL).is_err());
    }

    /// Every arm's decode, pinned across the value range and the boundaries
    /// the wire can carry. These hold both before and after the arms delegate
    /// to diesel's own `FromSql`, which is what makes them the evidence that
    /// delegation changed no decoded value.
    #[test]
    fn decode_bool_reads_the_first_byte() {
        assert_eq!(
            pg_canonical(Some(&[0]), oid::BOOL).unwrap(),
            Canonical::Bool(false)
        );
        assert_eq!(
            pg_canonical(Some(&[1]), oid::BOOL).unwrap(),
            Canonical::Bool(true)
        );
        // Any nonzero byte is true, and an empty buffer has no answer.
        assert_eq!(
            pg_canonical(Some(&[2]), oid::BOOL).unwrap(),
            Canonical::Bool(true)
        );
        assert!(pg_canonical(Some(&[]), oid::BOOL).is_err());
    }

    #[test]
    fn decode_integers_span_their_range() {
        for v in [0i16, -1, i16::MIN, i16::MAX] {
            assert_eq!(
                pg_canonical(Some(&v.to_be_bytes()), oid::INT2).unwrap(),
                Canonical::Int(i64::from(v)),
                "int2 {v}"
            );
        }
        for v in [0i32, -1, i32::MIN, i32::MAX] {
            assert_eq!(
                pg_canonical(Some(&v.to_be_bytes()), oid::INT4).unwrap(),
                Canonical::Int(i64::from(v)),
                "int4 {v}"
            );
        }
        for v in [0i64, -1, i64::MIN, i64::MAX] {
            assert_eq!(
                pg_canonical(Some(&v.to_be_bytes()), oid::INT8).unwrap(),
                Canonical::Int(v),
                "int8 {v}"
            );
        }
        // An integer arm reads its own width and refuses any other.
        assert!(pg_canonical(Some(&[0]), oid::INT2).is_err());
        assert!(pg_canonical(Some(&0i64.to_be_bytes()), oid::INT2).is_err());
        assert!(pg_canonical(Some(&0i16.to_be_bytes()), oid::INT4).is_err());
        assert!(pg_canonical(Some(&0i32.to_be_bytes()), oid::INT8).is_err());
    }

    #[test]
    fn decode_floats_keep_their_bits() {
        for v in [0.0f32, -0.0, 1.5, -1.5, f32::MIN, f32::MAX, f32::EPSILON] {
            let Canonical::Float(got) = pg_canonical(Some(&v.to_be_bytes()), oid::FLOAT4).unwrap()
            else {
                panic!("float4 {v} decodes as a float")
            };
            assert_eq!(got.to_bits(), f64::from(v).to_bits(), "float4 {v}");
        }
        for v in [0.0f64, -0.0, 1.5, -1.5, f64::MIN, f64::MAX, f64::EPSILON] {
            let Canonical::Float(got) = pg_canonical(Some(&v.to_be_bytes()), oid::FLOAT8).unwrap()
            else {
                panic!("float8 {v} decodes as a float")
            };
            assert_eq!(got.to_bits(), v.to_bits(), "float8 {v}");
        }
        // NaN and the infinities survive as themselves.
        for (bytes, oid) in [
            (f32::NAN.to_be_bytes().to_vec(), oid::FLOAT4),
            (f64::NAN.to_be_bytes().to_vec(), oid::FLOAT8),
        ] {
            let Canonical::Float(got) = pg_canonical(Some(&bytes), oid).unwrap() else {
                panic!("NaN decodes as a float")
            };
            assert!(got.is_nan());
        }
        for (bytes, oid, sign) in [
            (f32::INFINITY.to_be_bytes().to_vec(), oid::FLOAT4, 1.0f64),
            (
                f32::NEG_INFINITY.to_be_bytes().to_vec(),
                oid::FLOAT4,
                -1.0f64,
            ),
            (f64::INFINITY.to_be_bytes().to_vec(), oid::FLOAT8, 1.0f64),
            (
                f64::NEG_INFINITY.to_be_bytes().to_vec(),
                oid::FLOAT8,
                -1.0f64,
            ),
        ] {
            assert_eq!(
                pg_canonical(Some(&bytes), oid).unwrap(),
                Canonical::Float(f64::INFINITY * sign)
            );
        }
        assert!(pg_canonical(Some(&[0, 0]), oid::FLOAT4).is_err());
        assert!(pg_canonical(Some(&[0, 0, 0, 0]), oid::FLOAT8).is_err());
    }

    #[test]
    fn decode_text_covers_every_text_oid() {
        for oid in [oid::TEXT, oid::VARCHAR, oid::BPCHAR, oid::NAME] {
            assert_eq!(
                pg_canonical(Some(b""), oid).unwrap(),
                Canonical::Text(String::new()),
                "empty text under oid {oid}"
            );
            assert_eq!(
                pg_canonical(Some("héllo".as_bytes()), oid).unwrap(),
                Canonical::Text("héllo".to_string()),
                "text under oid {oid}"
            );
            // A lone continuation byte is not UTF-8.
            assert!(
                pg_canonical(Some(&[0x80]), oid).is_err(),
                "invalid utf-8 under oid {oid}"
            );
        }
    }

    #[test]
    fn decode_uuid_spans_the_boundaries() {
        for bytes in [[0x00u8; 16], [0xff; 16]] {
            assert_eq!(
                pg_canonical(Some(&bytes), oid::UUID).unwrap(),
                Canonical::Uuid(uuid::Uuid::from_bytes(bytes))
            );
        }
        assert!(pg_canonical(Some(&[0u8; 15]), oid::UUID).is_err());
        assert!(pg_canonical(Some(&[0u8; 17]), oid::UUID).is_err());
    }

    /// A NULL bind carries no bytes whatever type it was declared as.
    #[test]
    fn decode_null_ignores_the_oid() {
        for oid in [
            oid::BOOL,
            oid::INT2,
            oid::INT4,
            oid::INT8,
            oid::FLOAT4,
            oid::FLOAT8,
            oid::TEXT,
            oid::UUID,
        ] {
            assert_eq!(
                pg_canonical(None, oid).unwrap(),
                Canonical::Null,
                "oid {oid}"
            );
        }
    }

    fn unresolved_row<B: crate::backend::Backend>(bytes: &[u8]) -> DynamicRow<B> {
        DynamicRow {
            columns: alloc::vec!["role".into()],
            values: alloc::vec![Value::Missing],
            unresolved: alloc::vec![UnresolvedCell {
                index: 0,
                type_oid: 70_000,
                bytes: bytes.to_vec(),
            }],
        }
    }

    /// A cell of an enumerated type reads as its label, and one whose label
    /// is not UTF-8 is refused naming its type.
    #[test]
    fn an_enumerated_cell_reads_as_its_label() {
        let mut rows = [unresolved_row::<crate::backend::Postgres>(b"admin")];
        resolve_rows(&mut rows, &[70_000]).unwrap();
        assert_eq!(rows[0].values, [Value::String("admin".into())]);
        assert_eq!(rows[0].unresolved, []);

        let mut rows = [unresolved_row::<crate::backend::Postgres>(&[0xff, 0xfe])];
        let refusal = resolve_rows(&mut rows, &[70_000]).unwrap_err().to_string();
        assert!(refusal.contains("OID 70000 is not UTF-8"), "got {refusal}");
    }

    /// SQLite names no enumerated type, so a cell left unresolved stays
    /// refused.
    #[cfg(feature = "diesel-typed-sqlite")]
    #[test]
    fn sqlite_resolves_no_cell() {
        use diesel::Connection;

        let mut connection = diesel::sqlite::SqliteConnection::establish(":memory:").unwrap();
        let enumerated = <diesel::sqlite::Sqlite as RowFieldDecode>::enumerated_types(
            &mut connection,
            alloc::vec![70_000],
        )
        .unwrap();
        let mut rows = [unresolved_row::<crate::backend::SQLite>(b"admin")];
        let refusal = resolve_rows(&mut rows, &enumerated)
            .unwrap_err()
            .to_string();
        assert!(
            refusal.contains("OID 70000 is no enumerated type"),
            "got {refusal}"
        );
    }
}

/// `value`, or the refusal of a `ty` outside PostgreSQL's range.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary",
    feature = "diesel-typed-mysql",
    feature = "executor-diesel-mysql",
    feature = "executor-diesel-async-mysql"
))]
fn in_pg_range<T>(value: Option<T>, ty: &str) -> Result<T, RegisterError> {
    value.ok_or_else(|| {
        RegisterError::UnsupportedSql(format!("diesel {ty} bind: outside PostgreSQL's range"))
    })
}

/// PostgreSQL's date and time carriers as `chrono` holds them and back, for
/// the engines that carry `chrono` values. A value one side does not hold,
/// such as an infinity or 24:00:00 in `chrono`, is `None`.
pub(crate) mod pg_chrono {
    use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
    #[cfg(any(
        feature = "diesel-typed-mysql",
        feature = "executor-diesel-mysql",
        feature = "executor-diesel-async-mysql"
    ))]
    use chrono::{Datelike as _, Timelike as _};
    use sql_values::postgres::{PgDate, PgTime, PgTimestamp, PgTimestampTz};

    /// Microseconds from the Unix epoch to PostgreSQL's, 2000-01-01.
    const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;
    /// `NaiveDate::num_days_from_ce` of 2000-01-01.
    const PG_EPOCH_DAYS_FROM_CE: i32 = 730_120;

    /// Microseconds from midnight to `time`.
    #[cfg(any(
        feature = "diesel-typed-mysql",
        feature = "executor-diesel-mysql",
        feature = "executor-diesel-async-mysql"
    ))]
    fn micros_of_day(time: NaiveTime) -> i64 {
        i64::from(time.num_seconds_from_midnight()) * 1_000_000
            + i64::from(time.nanosecond() / 1_000)
    }

    /// `timestamp` as PostgreSQL carries it.
    #[cfg(any(
        feature = "diesel-typed-mysql",
        feature = "executor-diesel-mysql",
        feature = "executor-diesel-async-mysql"
    ))]
    pub fn timestamp_to_pg(timestamp: NaiveDateTime) -> Option<PgTimestamp> {
        let days = i64::from(date_to_pg(timestamp.date())?.pg_days());
        PgTimestamp::from_pg_micros(
            days.checked_mul(86_400_000_000)?
                .checked_add(micros_of_day(timestamp.time()))?,
        )
    }

    /// `date` as PostgreSQL carries it.
    #[cfg(any(
        feature = "diesel-typed-mysql",
        feature = "executor-diesel-mysql",
        feature = "executor-diesel-async-mysql"
    ))]
    pub fn date_to_pg(date: NaiveDate) -> Option<PgDate> {
        PgDate::from_pg_days(date.num_days_from_ce().checked_sub(PG_EPOCH_DAYS_FROM_CE)?)
    }

    /// `time` as PostgreSQL carries it.
    #[cfg(any(
        feature = "diesel-typed-mysql",
        feature = "executor-diesel-mysql",
        feature = "executor-diesel-async-mysql"
    ))]
    pub fn time_to_pg(time: NaiveTime) -> Option<PgTime> {
        PgTime::from_micros(micros_of_day(time))
    }

    /// A `timestamp` as `chrono` carries it.
    pub fn timestamp_from_pg(timestamp: PgTimestamp) -> Option<NaiveDateTime> {
        if !timestamp.is_finite() {
            return None;
        }
        let unix = timestamp.pg_micros().checked_add(PG_EPOCH_UNIX_MICROS)?;
        DateTime::from_timestamp_micros(unix).map(|instant| instant.naive_utc())
    }

    /// A `timestamptz` as `chrono` carries it.
    pub fn timestamp_tz_from_pg(timestamp: PgTimestampTz) -> Option<DateTime<Utc>> {
        if !timestamp.is_finite() {
            return None;
        }
        DateTime::from_timestamp_micros(timestamp.pg_micros().checked_add(PG_EPOCH_UNIX_MICROS)?)
    }

    /// A `date` as `chrono` carries it.
    pub fn date_from_pg(date: PgDate) -> Option<NaiveDate> {
        if !date.is_finite() {
            return None;
        }
        NaiveDate::from_num_days_from_ce_opt(date.pg_days().checked_add(PG_EPOCH_DAYS_FROM_CE)?)
    }

    /// A `time` as `chrono` carries it.
    pub fn time_from_pg(time: PgTime) -> Option<NaiveTime> {
        let micros = time.micros();
        NaiveTime::from_num_seconds_from_midnight_opt(
            u32::try_from(micros / 1_000_000).ok()?,
            u32::try_from(micros % 1_000_000).ok()? * 1_000,
        )
    }
}

/// A field's value in its canonical Rust spelling, before any backend spells it.
///
/// Reading a raw field is the connection's job and produces one of these,
/// turning it into a [`Value<B>`] is `B`'s job. Keeping those apart is what lets
/// a connector declare a backend that differs from its connection's.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::derive_partial_eq_without_eq)]
#[non_exhaustive]
pub enum Canonical {
    /// SQL NULL.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer, widened to the largest the wire carries.
    Int(i64),
    /// A floating-point number, widened to double.
    Float(f64),
    /// Text.
    Text(String),
    /// Raw bytes.
    Bytes(alloc::vec::Vec<u8>),
    /// A UUID.
    Uuid(uuid::Uuid),
    /// A timestamp with no zone, over PostgreSQL's range, the widest an
    /// engine stores.
    Timestamp(PgTimestamp),
    /// A timestamp in UTC.
    TimestampTz(PgTimestampTz),
    /// A calendar date.
    Date(PgDate),
    /// A time of day, up to 24:00:00.
    Time(PgTime),
    /// An exact decimal.
    Decimal(bigdecimal::BigDecimal),
    /// A JSON document.
    Json(serde_json::Value),
    /// A binary JSON document.
    Jsonb(serde_json::Value),
    /// A PostgreSQL interval.
    Interval(crate::backend::Interval),
}

/// Read one column of a returned row, without choosing who spells it.
///
/// Implemented per diesel backend. The result is a [`Canonical`], so the same
/// read serves any subql backend the caller declares, exactly as the scalar
/// path's `i64` / `f64` / `String` do.
pub trait RowFieldDecode: Backend {
    /// Read one field's raw value, or a SQL NULL, into its canonical spelling.
    ///
    /// # Errors
    /// [`RegisterError::UnsupportedSql`] when the column's type has no
    /// canonical spelling, which means subql carries no payload for it.
    fn field_to_canonical(value: Option<Self::RawValue<'_>>) -> Result<Canonical, RegisterError>;

    /// Read one field like [`Self::field_to_canonical`], answering a
    /// non-NULL field of a type only the database's catalog describes as
    /// [`FieldRead::Unresolved`] rather than refusing it.
    ///
    /// # Errors
    /// As [`Self::field_to_canonical`] for a type it reads.
    fn read_field(value: Option<Self::RawValue<'_>>) -> Result<FieldRead, RegisterError> {
        Self::field_to_canonical(value).map(FieldRead::Read)
    }

    /// Which of `oids`, the types of cells [`Self::read_field`] left
    /// unresolved, name enumerated types, read off `connection`. The default
    /// names none, which fits the default [`Self::read_field`].
    ///
    /// # Errors
    /// The connection's error when the catalog read fails.
    fn enumerated_types<C>(
        _connection: &mut C,
        _oids: alloc::vec::Vec<u32>,
    ) -> diesel::QueryResult<alloc::vec::Vec<u32>>
    where
        C: diesel::connection::LoadConnection<Backend = Self>,
    {
        Ok(alloc::vec::Vec::new())
    }
}

/// Spell a [`Canonical`] as this backend's own [`Value`].
///
/// The half of decoding that belongs to the backend a caller declared rather
/// than to the connection it read through. A backend that spells a payload
/// differently says so here once: SQLite has no boolean or uuid storage class,
/// so both arrive as the shape it does carry.
pub trait SpellCanonical: crate::backend::Backend + Sized {
    /// Turn a canonical field value into this backend's `Value`.
    fn value_from_canonical(value: Canonical) -> Value<Self>;
}

/// [`SpellCanonical`] for [`Postgres`], whose dates, times, `uuid` and `jsonb`
/// travel as PostgreSQL carriers.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
mod postgres_spelling {
    use sql_values::postgres::{PgJsonb, PgUuid};

    use super::{Canonical, SpellCanonical};
    use crate::backend::{Postgres, Value};

    impl SpellCanonical for Postgres {
        fn value_from_canonical(value: Canonical) -> Value<Self> {
            match value {
                Canonical::Bool(b) => Value::Bool(b),
                Canonical::Uuid(u) => Value::Uuid(PgUuid::from(u.into_bytes())),
                Canonical::Null => Value::Null,
                Canonical::Int(i) => Value::Int(i),
                Canonical::Float(f) => Value::Float(f),
                Canonical::Text(s) => Value::String(s),
                Canonical::Bytes(b) => Value::Bytes(b),
                Canonical::Timestamp(t) => Value::Timestamp(t),
                Canonical::TimestampTz(t) => Value::TimestampTz(t),
                Canonical::Date(d) => Value::Date(d),
                Canonical::Time(t) => Value::Time(t),
                Canonical::Decimal(d) => crate::backend::ScalarDecimal::from_big_decimal(d)
                    .map_or(Value::Missing, Value::Decimal),
                Canonical::Json(j) => Value::Json(j),
                Canonical::Jsonb(j) => {
                    PgJsonb::parse(&j.to_string()).map_or(Value::Missing, Value::Jsonb)
                }
                Canonical::Interval(i) => Value::Interval(i),
            }
        }
    }
}

impl<C: crate::backend::MySqlTableNameCase> SpellCanonical for crate::backend::MySql<C> {
    fn value_from_canonical(value: Canonical) -> Value<Self> {
        match value {
            Canonical::Bool(b) => Value::Bool(b),
            Canonical::Null => Value::Null,
            Canonical::Int(i) => Value::Int(i),
            Canonical::Float(f) => Value::Float(f),
            Canonical::Text(s) => Value::String(s),
            Canonical::Bytes(b) => Value::Bytes(b),
            Canonical::Timestamp(t) => {
                pg_chrono::timestamp_from_pg(t).map_or(Value::Missing, Value::Timestamp)
            }
            Canonical::TimestampTz(t) => {
                pg_chrono::timestamp_tz_from_pg(t).map_or(Value::Missing, Value::TimestampTz)
            }
            Canonical::Date(d) => pg_chrono::date_from_pg(d).map_or(Value::Missing, Value::Date),
            Canonical::Time(t) => pg_chrono::time_from_pg(t).map_or(Value::Missing, Value::Time),
            Canonical::Decimal(d) => Value::Decimal(d),
            Canonical::Json(j) => Value::Json(j),
            Canonical::Jsonb(j) => Value::Jsonb(j),
            // MySQL stores a UUID as CHAR(36) or BINARY(16), never natively, so
            // the backend spells it as the text it carries on the wire.
            Canonical::Uuid(u) => Value::Uuid(u.to_string()),
            // MySQL has no interval type, so a column holding one holds its text.
            Canonical::Interval(i) => Value::String(i.to_string()),
        }
    }
}

impl SpellCanonical for crate::backend::SQLite {
    fn value_from_canonical(value: Canonical) -> Value<Self> {
        match value {
            // SQLite has no boolean storage class: the column contract is 0/1
            // in an INTEGER, so the backend surfaces the wire shape honestly.
            Canonical::Bool(b) => Value::Bool(i64::from(b)),
            Canonical::Uuid(u) => Value::Uuid(u.to_string()),
            Canonical::Null => Value::Null,
            Canonical::Int(i) => Value::Int(i),
            Canonical::Float(f) => Value::Float(f),
            Canonical::Text(s) => Value::String(s),
            Canonical::Bytes(b) => Value::Bytes(b),
            Canonical::Timestamp(t) => {
                pg_chrono::timestamp_from_pg(t).map_or(Value::Missing, Value::Timestamp)
            }
            Canonical::TimestampTz(t) => {
                pg_chrono::timestamp_tz_from_pg(t).map_or(Value::Missing, Value::TimestampTz)
            }
            Canonical::Date(d) => pg_chrono::date_from_pg(d).map_or(Value::Missing, Value::Date),
            Canonical::Time(t) => pg_chrono::time_from_pg(t).map_or(Value::Missing, Value::Time),
            Canonical::Decimal(d) => Value::Decimal(d),
            Canonical::Json(j) => Value::Json(j.into()),
            Canonical::Jsonb(j) => Value::Jsonb(j.into()),
            // SQLite stores an interval as the text PostgreSQL prints.
            Canonical::Interval(i) => Value::String(i.to_string()),
        }
    }
}

#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
impl RowFieldDecode for Pg {
    fn field_to_canonical(value: Option<PgValue<'_>>) -> Result<Canonical, RegisterError> {
        value.map_or(Ok(Canonical::Null), |v| {
            pg_canonical(Some(v.as_bytes()), v.get_oid().get())
        })
    }

    fn read_field(value: Option<PgValue<'_>>) -> Result<FieldRead, RegisterError> {
        let Some(v) = value else {
            return Ok(FieldRead::Read(Canonical::Null));
        };
        let type_oid = v.get_oid().get();
        Ok(pg_builtin_canonical(v.as_bytes(), type_oid)?.map_or_else(
            || FieldRead::Unresolved {
                type_oid,
                bytes: v.as_bytes().to_vec(),
            },
            FieldRead::Read,
        ))
    }

    fn enumerated_types<C>(
        connection: &mut C,
        oids: alloc::vec::Vec<u32>,
    ) -> diesel::QueryResult<alloc::vec::Vec<u32>>
    where
        C: diesel::connection::LoadConnection<Backend = Self>,
    {
        use diesel::RunQueryDsl;

        enumerated_types_query(oids).load(connection)
    }
}

// The emulator reads rows of runtime-known shape through this too, and it
// carries only `diesel/sqlite`, so this impl must not require the typed-bind
// features. It does not: `SqliteValue` and its accessors are exported ungated.
#[cfg(any(feature = "diesel-typed-sqlite", feature = "pg-sqlite-emu"))]
impl RowFieldDecode for diesel::sqlite::Sqlite {
    fn field_to_canonical(value: Option<Self::RawValue<'_>>) -> Result<Canonical, RegisterError> {
        use diesel::sqlite::SqliteType;
        let Some(mut v) = value else {
            return Ok(Canonical::Null);
        };
        Ok(match v.value_type() {
            None => Canonical::Null,
            Some(SqliteType::SmallInt | SqliteType::Integer | SqliteType::Long) => {
                Canonical::Int(v.read_long())
            }
            Some(SqliteType::Float | SqliteType::Double) => Canonical::Float(v.read_double()),
            Some(SqliteType::Text) => Canonical::Text(v.read_text().to_string()),
            Some(SqliteType::Binary) => Canonical::Bytes(v.read_blob().to_vec()),
        })
    }
}

#[cfg(any(
    feature = "diesel-typed-mysql",
    feature = "executor-diesel-mysql",
    feature = "executor-diesel-async-mysql"
))]
impl RowFieldDecode for diesel::mysql::Mysql {
    fn field_to_canonical(value: Option<Self::RawValue<'_>>) -> Result<Canonical, RegisterError> {
        value.map_or(Ok(Canonical::Null), |v| {
            mysql_canonical(Some(v.as_bytes()), v.value_type())
        })
    }
}
