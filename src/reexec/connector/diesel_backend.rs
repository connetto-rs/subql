#![allow(clippy::type_complexity)]
//! [`DieselBackend`] trait and its impls for the three shipped backends,
//! plus the boxed query helpers shared by the diesel connector impls.

use super::ReadQuery;
use crate::backend::Value;
use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use diesel::query_builder::{BoxedSqlQuery, SqlQuery};
use diesel::sql_query;
use diesel::sql_types::{BigInt, Binary, Bool, Date, Double, Json, Numeric, Text, Time, Timestamp};
use diesel::QueryResult;

/// This error is for unsupported bind types in the generic boxed query builder.
/// `sql_query` with typed binds is necessary here: the re-execution queries
/// are user-supplied SQL that the typed DSL cannot express.
#[cfg(feature = "executor-diesel")]
#[derive(Debug, thiserror::Error)]
#[error("this diesel connector does not support typed read binds")]
struct UnsupportedReadBinds;

/// Bridge trait: names the subql [`crate::backend::Backend`] a diesel-backed connector
/// produces [`Value`]s for, and spells its binds.
///
/// Implemented for the three shipped backends ([`crate::backend::Postgres`],
/// [`crate::backend::MySql`], [`crate::backend::SQLite`]). The standard
/// carriers are part of the contract rather than a coincidence, which keeps
/// the generic [`DieselConnector<C, B>`](super::DieselConnector)
/// backend-agnostic at the type level while producing correctly typed
/// [`Value<B>`]s.
///
/// Stated as supertrait equality, not a `where` clause: a `where` clause on a
/// trait is not an implied bound, so every `B: DieselBackend` site would have
/// to repeat it.
#[cfg(feature = "executor-diesel")]
pub trait DieselBackend:
    crate::backend::Backend<Int = i64, Float = f64, String = String> + Sized
{
    /// Converts a subql value to the shared diesel bind vocabulary.
    fn read_bind(value: &Value<Self>) -> Option<DieselReadBind<'_>>;
    /// SQL type name to cast a `SUM` component to double precision in this
    /// backend's dialect, so `SUM`'s promoted integer type decodes as `f64`
    /// for the accumulator. Defaults to `DOUBLE PRECISION` (PostgreSQL, and
    /// SQLite via `REAL` affinity); MySQL overrides to `DOUBLE`.
    #[must_use]
    fn double_cast_type() -> &'static str {
        "DOUBLE PRECISION"
    }
}

#[cfg(feature = "executor-diesel")]
#[doc(hidden)]
pub enum DieselReadBind<'a> {
    Bool(&'a bool),
    Int(&'a i64),
    Float(&'a f64),
    Text(&'a str),
    Bytes(&'a [u8]),
    Timestamp(chrono::NaiveDateTime),
    Date(chrono::NaiveDate),
    Time(chrono::NaiveTime),
    Decimal(alloc::borrow::Cow<'a, bigdecimal::BigDecimal>),
    Json(&'a serde_json::Value),
}

#[cfg(feature = "executor-diesel")]
impl DieselBackend for crate::backend::Postgres {
    fn read_bind(value: &Value<Self>) -> Option<DieselReadBind<'_>> {
        Some(match value {
            Value::Bool(value) => DieselReadBind::Bool(value),
            Value::Int(value) => DieselReadBind::Int(value),
            Value::Float(value) => DieselReadBind::Float(value),
            Value::String(value) => DieselReadBind::Text(value),
            Value::Bytes(value) => DieselReadBind::Bytes(value),
            Value::Timestamp(value) => DieselReadBind::Timestamp(
                crate::diesel_decode::pg_chrono::timestamp_from_pg(*value)?,
            ),
            Value::Date(value) => {
                DieselReadBind::Date(crate::diesel_decode::pg_chrono::date_from_pg(*value)?)
            }
            Value::Time(value) => {
                DieselReadBind::Time(crate::diesel_decode::pg_chrono::time_from_pg(*value)?)
            }
            Value::Decimal(value) => {
                DieselReadBind::Decimal(crate::backend::ScalarDecimal::to_big_decimal(value)?)
            }
            Value::Json(value) => DieselReadBind::Json(value),
            Value::Missing
            | Value::Null
            | Value::Uuid(_)
            | Value::TimestampTz(_)
            | Value::Jsonb(_)
            | Value::Custom(_)
            | Value::Interval(_) => return None,
        })
    }
}

#[cfg(feature = "executor-diesel")]
impl<C: crate::backend::MySqlTableNameCase> DieselBackend for crate::backend::MySql<C> {
    fn read_bind(value: &Value<Self>) -> Option<DieselReadBind<'_>> {
        Some(match value {
            Value::Bool(value) => DieselReadBind::Bool(value),
            Value::Int(value) => DieselReadBind::Int(value),
            Value::Float(value) => DieselReadBind::Float(value),
            Value::String(value) | Value::Uuid(value) => DieselReadBind::Text(value),
            Value::Bytes(value) => DieselReadBind::Bytes(value),
            Value::Timestamp(value) => DieselReadBind::Timestamp(*value),
            Value::Date(value) => DieselReadBind::Date(*value),
            Value::Time(value) => DieselReadBind::Time(*value),
            Value::Decimal(value) => DieselReadBind::Decimal(alloc::borrow::Cow::Borrowed(value)),
            Value::Json(value) | Value::Jsonb(value) => DieselReadBind::Json(value),
            Value::Missing
            | Value::Null
            | Value::TimestampTz(_)
            | Value::Custom(_)
            | Value::Interval(_) => return None,
        })
    }
    fn double_cast_type() -> &'static str {
        "DOUBLE"
    }
}

#[cfg(feature = "executor-diesel")]
impl DieselBackend for crate::backend::SQLite {
    fn read_bind(value: &Value<Self>) -> Option<DieselReadBind<'_>> {
        Some(match value {
            Value::Bool(value) | Value::Int(value) => DieselReadBind::Int(value),
            Value::Float(value) => DieselReadBind::Float(value),
            Value::String(value) | Value::Uuid(value) => DieselReadBind::Text(value),
            Value::Bytes(value) => DieselReadBind::Bytes(value),
            Value::Timestamp(value) => DieselReadBind::Timestamp(*value),
            Value::Date(value) => DieselReadBind::Date(*value),
            Value::Time(value) => DieselReadBind::Time(*value),
            Value::Decimal(value) => DieselReadBind::Decimal(alloc::borrow::Cow::Borrowed(value)),
            Value::Json(value) | Value::Jsonb(value) => match value.storage() {
                crate::backend::SqliteJsonStorage::Text(value) => DieselReadBind::Text(value),
                crate::backend::SqliteJsonStorage::Integer(value) => DieselReadBind::Int(value),
                crate::backend::SqliteJsonStorage::Real(value) => DieselReadBind::Float(value),
                crate::backend::SqliteJsonStorage::Blob(value) => DieselReadBind::Bytes(value),
            },
            Value::Missing
            | Value::Null
            | Value::TimestampTz(_)
            | Value::Custom(_)
            | Value::Interval(_) => return None,
        })
    }
}

/// Defines [`ScalarSqlBackend`] and its blanket impl from one bound list,
/// since the trait declaration and the impl must repeat the same bounds.
#[cfg(feature = "executor-diesel")]
macro_rules! define_scalar_sql_backend {
    ($($ty:ty),+ $(,)?) => {
        /// A diesel backend that speaks every SQL type the re-execution read
        /// path routes through.
        ///
        /// Naming the conjunction once keeps a new SQL type a one-line
        /// change. The matching Rust-side `ToSql` pairings stay explicit at
        /// the consumers, because rustc does not elaborate trait `where`
        /// clauses into generic contexts, so only supertraits survive.
        pub trait ScalarSqlBackend:
            diesel::backend::Backend
            + diesel::backend::DieselReserveSpecialization
            $(+ diesel::sql_types::HasSqlType<$ty>)+
        {
        }

        impl<DB> ScalarSqlBackend for DB where
            DB: diesel::backend::Backend
                + diesel::backend::DieselReserveSpecialization
                $(+ diesel::sql_types::HasSqlType<$ty>)+
        {
        }
    };
}

#[cfg(feature = "executor-diesel")]
define_scalar_sql_backend!(
    Bool, BigInt, Double, Text, Binary, Timestamp, Date, Time, Numeric, Json,
);

/// Decode one dynamic row column-by-column against `kinds`, falling back to
/// [`Value::Missing`] for a cell the backend cannot decode. Arity is the
/// caller's business: the sync and async paths refuse a shape mismatch with
/// their own error type before calling.
#[must_use]
#[cfg(feature = "executor-diesel")]
pub fn decoded_group_values<B: crate::backend::Backend>(
    row: crate::diesel_decode::DynamicRow<B>,
    kinds: &[crate::backend::ScalarFamily],
) -> Vec<Value<B>> {
    row.values
        .into_iter()
        .zip(kinds)
        .map(|(value, kind)| {
            B::decode_group_value(crate::backend::ValueKind::from(*kind), value)
                .unwrap_or(Value::Missing)
        })
        .collect()
}

/// Build a boxed, bind-populated query for any diesel backend.
///
/// The re-execution SQL is user-supplied and cannot be expressed through the
/// typed DSL, so `sql_query` with typed binds is the correct tool here.
#[cfg(feature = "executor-diesel")]
pub(super) fn boxed_read_query<'a, DB, B>(
    query: &'a ReadQuery<'_, B>,
) -> QueryResult<BoxedSqlQuery<'a, DB, SqlQuery>>
where
    DB: ScalarSqlBackend,
    B: DieselBackend,
    bool: diesel::serialize::ToSql<Bool, DB>,
    i64: diesel::serialize::ToSql<BigInt, DB>,
    f64: diesel::serialize::ToSql<Double, DB>,
    for<'b> &'b str: diesel::serialize::ToSql<Text, DB>,
    for<'b> &'b [u8]: diesel::serialize::ToSql<Binary, DB>,
    chrono::NaiveDateTime: diesel::serialize::ToSql<Timestamp, DB>,
    chrono::NaiveDate: diesel::serialize::ToSql<Date, DB>,
    chrono::NaiveTime: diesel::serialize::ToSql<Time, DB>,
    for<'b> &'b bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, DB>,
    bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, DB>,
    for<'b> &'b serde_json::Value: diesel::serialize::ToSql<Json, DB>,
{
    let mut boxed = sql_query(query.sql()).into_boxed::<DB>();
    for value in query.binds() {
        boxed = match B::read_bind(value) {
            Some(DieselReadBind::Bool(value)) => boxed.bind::<Bool, _>(*value),
            Some(DieselReadBind::Int(value)) => boxed.bind::<BigInt, _>(*value),
            Some(DieselReadBind::Float(value)) => boxed.bind::<Double, _>(*value),
            Some(DieselReadBind::Text(value)) => boxed.bind::<Text, _>(value),
            Some(DieselReadBind::Bytes(value)) => boxed.bind::<Binary, _>(value),
            Some(DieselReadBind::Timestamp(value)) => boxed.bind::<Timestamp, _>(value),
            Some(DieselReadBind::Date(value)) => boxed.bind::<Date, _>(value),
            Some(DieselReadBind::Time(value)) => boxed.bind::<Time, _>(value),
            Some(DieselReadBind::Decimal(alloc::borrow::Cow::Borrowed(value))) => {
                boxed.bind::<Numeric, _>(value)
            }
            Some(DieselReadBind::Decimal(alloc::borrow::Cow::Owned(value))) => {
                boxed.bind::<Numeric, _>(value)
            }
            Some(DieselReadBind::Json(value)) => boxed.bind::<Json, _>(value),
            None => {
                return Err(diesel::result::Error::QueryBuilderError(Box::new(
                    UnsupportedReadBinds,
                )));
            }
        };
    }
    Ok(boxed)
}

/// diesel's form of a `uuid` bind.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres"
))]
const fn diesel_uuid(uuid: sql_values::postgres::PgUuid) -> uuid::Uuid {
    uuid::Uuid::from_bytes(*uuid.as_bytes())
}

/// diesel's form of a `jsonb` bind, the document `jsonb_out` prints.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres"
))]
fn diesel_jsonb(jsonb: &sql_values::postgres::PgJsonb) -> QueryResult<serde_json::Value> {
    serde_json::from_str(&jsonb.to_string())
        .map_err(|error| diesel::result::Error::SerializationError(Box::new(error)))
}

#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres"
))]
use diesel::pg::data_types::PgTimestamp;

/// diesel's form of an interval bind, the same three fields.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres"
))]
const fn diesel_interval(interval: crate::backend::Interval) -> diesel::pg::data_types::PgInterval {
    diesel::pg::data_types::PgInterval::new(
        interval.microseconds(),
        interval.days(),
        interval.months(),
    )
}

#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres"
))]
use crate::diesel_decode::diesel_numeric;

/// Build a Postgres-specific boxed query with borrowed binds.
///
/// Uses `sql_query` because the re-execution query is user-supplied SQL
/// that the typed DSL cannot express.
#[cfg(feature = "executor-diesel-postgres")]
pub(super) fn boxed_postgres_read_query<'a>(
    query: &'a ReadQuery<'_, crate::backend::Postgres>,
) -> QueryResult<BoxedSqlQuery<'a, diesel::pg::Pg, SqlQuery>> {
    let mut boxed = sql_query(query.sql()).into_boxed::<diesel::pg::Pg>();
    for value in query.binds() {
        boxed = match value {
            Value::Bool(value) => boxed.bind::<Bool, _>(*value),
            Value::Int(value) => boxed.bind::<BigInt, _>(*value),
            Value::Float(value) => boxed.bind::<Double, _>(*value),
            Value::String(value) => boxed.bind::<Text, _>(value.as_str()),
            Value::Bytes(value) => boxed.bind::<Binary, _>(value.as_slice()),
            Value::Uuid(value) => boxed.bind::<diesel::sql_types::Uuid, _>(diesel_uuid(*value)),
            Value::Timestamp(value) => boxed.bind::<Timestamp, _>(PgTimestamp(value.pg_micros())),
            Value::TimestampTz(value) => {
                boxed.bind::<diesel::sql_types::Timestamptz, _>(PgTimestamp(value.pg_micros()))
            }
            Value::Date(value) => {
                boxed.bind::<Date, _>(diesel::pg::data_types::PgDate(value.pg_days()))
            }
            Value::Time(value) => {
                boxed.bind::<Time, _>(diesel::pg::data_types::PgTime(value.micros()))
            }
            Value::Decimal(value) => match diesel_numeric(value) {
                Some(numeric) => boxed.bind::<Numeric, _>(numeric),
                None => {
                    return Err(diesel::result::Error::QueryBuilderError(Box::new(
                        UnsupportedReadBinds,
                    )))
                }
            },
            Value::Json(value) => boxed.bind::<Json, _>(value),
            Value::Jsonb(value) => boxed.bind::<diesel::sql_types::Jsonb, _>(diesel_jsonb(value)?),
            Value::Interval(value) => {
                boxed.bind::<diesel::sql_types::Interval, _>(diesel_interval(*value))
            }
            Value::Missing | Value::Null | Value::Custom(_) => {
                return Err(diesel::result::Error::QueryBuilderError(Box::new(
                    UnsupportedReadBinds,
                )));
            }
        };
    }
    Ok(boxed)
}

/// Build a Postgres-specific boxed query with owned (static-lifetime) binds
/// for use by the async connector, which must hold the query across awaits.
///
/// Uses `sql_query` because the re-execution query is user-supplied SQL.
#[cfg(feature = "executor-diesel-async-postgres")]
pub fn boxed_postgres_read_query_owned(
    query: &ReadQuery<'_, crate::backend::Postgres>,
) -> QueryResult<BoxedSqlQuery<'static, diesel::pg::Pg, SqlQuery>> {
    let mut boxed = sql_query(query.sql()).into_boxed::<diesel::pg::Pg>();
    for value in query.binds() {
        boxed = match value {
            Value::Bool(value) => boxed.bind::<Bool, _>(*value),
            Value::Int(value) => boxed.bind::<BigInt, _>(*value),
            Value::Float(value) => boxed.bind::<Double, _>(*value),
            Value::String(value) => boxed.bind::<Text, _>(value.clone()),
            Value::Bytes(value) => boxed.bind::<Binary, _>(value.clone()),
            Value::Uuid(value) => boxed.bind::<diesel::sql_types::Uuid, _>(diesel_uuid(*value)),
            Value::Timestamp(value) => boxed.bind::<Timestamp, _>(PgTimestamp(value.pg_micros())),
            Value::TimestampTz(value) => {
                boxed.bind::<diesel::sql_types::Timestamptz, _>(PgTimestamp(value.pg_micros()))
            }
            Value::Date(value) => {
                boxed.bind::<Date, _>(diesel::pg::data_types::PgDate(value.pg_days()))
            }
            Value::Time(value) => {
                boxed.bind::<Time, _>(diesel::pg::data_types::PgTime(value.micros()))
            }
            Value::Decimal(value) => match diesel_numeric(value) {
                Some(numeric) => boxed.bind::<Numeric, _>(numeric),
                None => {
                    return Err(diesel::result::Error::QueryBuilderError(Box::new(
                        UnsupportedReadBinds,
                    )))
                }
            },
            Value::Json(value) => boxed.bind::<Json, _>(value.clone()),
            Value::Jsonb(value) => boxed.bind::<diesel::sql_types::Jsonb, _>(diesel_jsonb(value)?),
            Value::Interval(value) => {
                boxed.bind::<diesel::sql_types::Interval, _>(diesel_interval(*value))
            }
            Value::Missing | Value::Null | Value::Custom(_) => {
                return Err(diesel::result::Error::QueryBuilderError(Box::new(
                    UnsupportedReadBinds,
                )));
            }
        };
    }
    Ok(boxed)
}

/// Build a MySQL-specific boxed query with owned binds for async use.
///
/// Uses `sql_query` because the re-execution query is user-supplied SQL.
#[cfg(feature = "executor-diesel-async-mysql")]
pub fn boxed_mysql_read_query_owned<C: crate::backend::MySqlTableNameCase>(
    query: &ReadQuery<'_, crate::backend::MySql<C>>,
) -> QueryResult<BoxedSqlQuery<'static, diesel::mysql::Mysql, SqlQuery>> {
    let mut boxed = sql_query(query.sql()).into_boxed::<diesel::mysql::Mysql>();
    for value in query.binds() {
        boxed = match value {
            Value::Bool(value) => boxed.bind::<Bool, _>(*value),
            Value::Int(value) => boxed.bind::<BigInt, _>(*value),
            Value::Float(value) => boxed.bind::<Double, _>(*value),
            Value::String(value) | Value::Uuid(value) => boxed.bind::<Text, _>(value.clone()),
            Value::Bytes(value) => boxed.bind::<Binary, _>(value.clone()),
            Value::Timestamp(value) => boxed.bind::<Timestamp, _>(*value),
            Value::Date(value) => boxed.bind::<Date, _>(*value),
            Value::Time(value) => boxed.bind::<Time, _>(*value),
            Value::Decimal(value) => boxed.bind::<Numeric, _>(value.clone()),
            Value::Json(value) | Value::Jsonb(value) => boxed.bind::<Json, _>(value.clone()),
            Value::Missing
            | Value::Null
            | Value::TimestampTz(_)
            | Value::Custom(_)
            | Value::Interval(_) => {
                return Err(diesel::result::Error::QueryBuilderError(Box::new(
                    UnsupportedReadBinds,
                )));
            }
        };
    }
    Ok(boxed)
}

#[cfg(test)]
mod tests {
    use alloc::string::String;

    use super::{boxed_read_query, ReadQuery, Value};
    use crate::backend::{Interval, MySql, Postgres, SQLite};
    use diesel::result::Error;

    /// A one-bind PostgreSQL read of the `numeric` `text` spells.
    fn numeric_read(text: &str) -> ReadQuery<'static, Postgres> {
        ReadQuery::<Postgres>::owned(
            String::from("SELECT 1"),
            vec![Value::Decimal(
                sql_values::postgres::PgNumeric::parse(text)
                    .expect("PostgreSQL reads this numeric"),
            )],
        )
    }

    /// The generic read binds a PostgreSQL `numeric` as the `BigDecimal` it
    /// holds, and refuses one no `BigDecimal` holds at the bind rather than
    /// at the connection.
    #[test]
    fn the_generic_read_binds_a_finite_numeric_and_refuses_a_non_finite_one() {
        let finite = numeric_read("12.50");
        let boxed =
            boxed_read_query::<diesel::pg::Pg, Postgres>(&finite).expect("a finite numeric binds");
        let rendered = diesel::debug_query::<diesel::pg::Pg, _>(&boxed).to_string();
        let expected = format!(
            "{:?}",
            "12.50"
                .parse::<bigdecimal::BigDecimal>()
                .expect("a fixed decimal")
        );
        assert!(rendered.contains(&expected), "{rendered}");
        for text in ["NaN", "Infinity", "-Infinity"] {
            assert!(
                matches!(
                    boxed_read_query::<diesel::pg::Pg, Postgres>(&numeric_read(text)),
                    Err(Error::QueryBuilderError(_))
                ),
                "{text}"
            );
        }
    }

    /// MySQL and SQLite carry their decimal as a `BigDecimal` and bind it as
    /// it is.
    #[test]
    fn the_generic_read_binds_a_mysql_and_a_sqlite_decimal() {
        let decimal = || {
            "12.50"
                .parse::<bigdecimal::BigDecimal>()
                .expect("a fixed decimal")
        };
        let expected = format!("{:?}", decimal());
        let mysql =
            ReadQuery::<MySql>::owned(String::from("SELECT 1"), vec![Value::Decimal(decimal())]);
        let boxed =
            boxed_read_query::<diesel::mysql::Mysql, MySql>(&mysql).expect("a MySQL decimal binds");
        let rendered = diesel::debug_query::<diesel::mysql::Mysql, _>(&boxed).to_string();
        assert!(rendered.contains(&expected), "{rendered}");
        let sqlite =
            ReadQuery::<SQLite>::owned(String::from("SELECT 1"), vec![Value::Decimal(decimal())]);
        let boxed = boxed_read_query::<diesel::sqlite::Sqlite, SQLite>(&sqlite)
            .expect("a SQLite decimal binds");
        let rendered = diesel::debug_query::<diesel::sqlite::Sqlite, _>(&boxed).to_string();
        assert!(rendered.contains(&expected), "{rendered}");
    }

    /// The PostgreSQL page reads bind `NaN` as diesel's `numeric` `NaN`, and
    /// refuse an infinity, which diesel's binary `numeric` does not carry, at
    /// construction.
    #[cfg(any(
        feature = "executor-diesel-postgres",
        feature = "executor-diesel-async-postgres"
    ))]
    #[test]
    fn the_postgres_page_reads_bind_nan_and_refuse_an_infinite_numeric() {
        let nan = format!("{:?}", diesel::pg::data_types::PgNumeric::NaN);
        #[cfg(feature = "executor-diesel-postgres")]
        {
            let query = numeric_read("NaN");
            let boxed = super::boxed_postgres_read_query(&query).expect("NaN binds");
            let rendered = diesel::debug_query::<diesel::pg::Pg, _>(&boxed).to_string();
            assert!(rendered.contains(&nan), "{rendered}");
            for text in ["Infinity", "-Infinity"] {
                assert!(
                    matches!(
                        super::boxed_postgres_read_query(&numeric_read(text)),
                        Err(Error::QueryBuilderError(_))
                    ),
                    "{text}"
                );
            }
        }
        #[cfg(feature = "executor-diesel-async-postgres")]
        {
            let boxed =
                super::boxed_postgres_read_query_owned(&numeric_read("NaN")).expect("NaN binds");
            let rendered = diesel::debug_query::<diesel::pg::Pg, _>(&boxed).to_string();
            assert!(rendered.contains(&nan), "{rendered}");
            for text in ["Infinity", "-Infinity"] {
                assert!(
                    matches!(
                        super::boxed_postgres_read_query_owned(&numeric_read(text)),
                        Err(Error::QueryBuilderError(_))
                    ),
                    "{text}"
                );
            }
        }
    }

    /// The generic re-execution read carries no interval bind, so a query
    /// that binds an interval refuses at construction on every diesel
    /// backend, never at the connection. The PostgreSQL page read alone
    /// takes the interval-native query builder beside it.
    #[test]
    fn a_generic_read_query_refuses_an_interval_bind() {
        let span = Interval::parse("1 day").expect("PostgreSQL reads this interval");
        let postgres =
            ReadQuery::<Postgres>::owned(String::from("SELECT 1"), vec![Value::Interval(span)]);
        assert!(
            matches!(
                boxed_read_query::<diesel::pg::Pg, Postgres>(&postgres),
                Err(Error::QueryBuilderError(_))
            ),
            "the generic read refuses an interval bind"
        );
        let mysql =
            ReadQuery::<MySql>::owned(String::from("SELECT 1"), vec![Value::Interval(span)]);
        assert!(
            matches!(
                boxed_read_query::<diesel::mysql::Mysql, MySql>(&mysql),
                Err(Error::QueryBuilderError(_))
            ),
            "the generic read refuses an interval bind"
        );
        let sqlite =
            ReadQuery::<SQLite>::owned(String::from("SELECT 1"), vec![Value::Interval(span)]);
        assert!(
            matches!(
                boxed_read_query::<diesel::sqlite::Sqlite, SQLite>(&sqlite),
                Err(Error::QueryBuilderError(_))
            ),
            "the generic read refuses an interval bind"
        );
    }

    /// The shared bind vocabulary has no interval, so a re-execution read
    /// that would bind one refuses it at the bind on every backend, never at
    /// the connection once the query runs.
    #[test]
    fn read_bind_refuses_an_interval() {
        use super::DieselBackend;

        let span = Interval::parse("1 day").expect("PostgreSQL reads this interval");
        assert!(
            <Postgres as DieselBackend>::read_bind(&Value::Interval(span)).is_none(),
            "PostgreSQL answers an interval only through its own page read"
        );
        assert!(
            <MySql as DieselBackend>::read_bind(&Value::Interval(span)).is_none(),
            "MySQL has no native interval bind"
        );
        assert!(
            <SQLite as DieselBackend>::read_bind(&Value::Interval(span)).is_none(),
            "SQLite has no native interval bind"
        );
    }

    /// The PostgreSQL page read alone binds an interval natively, and the
    /// bind carries the span's months, days and microseconds.
    #[cfg(feature = "executor-diesel-async-postgres")]
    #[test]
    fn the_postgres_page_read_binds_the_interval_span() {
        let span = Interval::parse("1 mon 01:02:03").expect("PostgreSQL reads this interval");
        let query =
            ReadQuery::<Postgres>::owned(String::from("SELECT 1"), vec![Value::Interval(span)]);
        let boxed = super::boxed_postgres_read_query_owned(&query)
            .expect("the page read binds an interval natively");
        let rendered = diesel::debug_query::<diesel::pg::Pg, _>(&boxed).to_string();
        assert!(
            rendered.contains("PgInterval { microseconds: 3723000000, days: 0, months: 1 }"),
            "the bind carries the span's fields, {rendered}"
        );
    }

    /// The MySQL page read has no native interval, so an interval bind
    /// refuses at construction rather than at the connection.
    #[cfg(feature = "executor-diesel-async-mysql")]
    #[test]
    fn the_mysql_page_read_refuses_an_interval_bind() {
        let span = Interval::parse("1 day").expect("PostgreSQL reads this interval");
        let query =
            ReadQuery::<MySql>::owned(String::from("SELECT 1"), vec![Value::Interval(span)]);
        assert!(
            super::boxed_mysql_read_query_owned(&query).is_err(),
            "MySQL refuses the interval at construction"
        );
    }
}
