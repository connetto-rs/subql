#![allow(clippy::type_complexity)]

//! Diesel-typed subscription API.
//!
//! Renders a typed diesel query to placeholder SQL plus a list of resolved bind
//! [`Value<B>`](crate::backend::Value)s, so callers get compile-time-checked
//! queries from their diesel `table!` schema while the engine keeps consuming
//! SQL + binds (see [`crate::SubscriptionRequest::binds`]).
//!
//! PostgreSQL binds decode from binary wire bytes, and SQLite storage binds retain their storage classes.
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use diesel::backend::Backend;
use diesel::connection::{DefaultLoadingMode, LoadConnection};
use diesel::expression::QueryMetadata;
use diesel::pg::{Pg, PgMetadataLookup, PgTypeMetadata};
use diesel::query_builder::bind_collector::RawBytesBindCollector;
use diesel::query_builder::returning::ReturningClause;
use diesel::query_builder::{InsertStatement, Query, QueryBuilder, QueryFragment, QueryId};
use diesel::row::{Field, Row};
use diesel::Table;

/// A follow-insert query: the caller's insert with a `RETURNING <primary key>`
/// clause that we derive from the table type, so the returned columns are always
/// the table's primary key, in its order (never restated by the caller).
type PkReturningInsert<T, U, Op> =
    InsertStatement<T, U, Op, ReturningClause<<T as Table>::PrimaryKey>>;
use sql_traits::prelude::DatabaseLike;

use crate::backend::{CdcEvent, Postgres, Value};
use crate::compiler::literals::SqlLiteralParse;
#[cfg(feature = "diesel-typed-sqlite")]
use crate::diesel_decode::owned_sqlite_canonical;
use crate::diesel_decode::pg_canonical;
use crate::diesel_decode::{RowFieldDecode, SpellCanonical};
use crate::{IdTypes, RegisterError, Registered, SubscriptionEngine, SubscriptionRequest};

/// A metadata lookup that resolves nothing. Built-in scalar Postgres types
/// report their OID statically without consulting the lookup, so this suffices
/// for scalar binds without a database connection. A custom type (enum, domain,
/// composite) would consult it; we return sentinel OID `0`, which
/// [`decode_pg_bind`] then rejects as an unsupported bind type.
struct NoLookup;

impl PgMetadataLookup for NoLookup {
    fn lookup_type(&mut self, _type_name: &str, _schema: Option<&str>) -> PgTypeMetadata {
        PgTypeMetadata::new(0, 0)
    }
}

/// Render a typed diesel query to placeholder SQL plus its bind values.
///
/// The binds are decoded to [`Value<B>`](crate::backend::Value)s, in
/// placeholder order, where `B` is the subql
/// [`crate::backend::Backend`] the diesel backend corresponds to.
///
/// Generic over the diesel backend `D` that decodes its own binds
/// ([`BindDecode`]): `Pg` yields `$N` placeholders and decodes the
/// Postgres binary wire format by type OID, `Sqlite` yields `?`
/// placeholders and reads its typed bind values directly.
///
/// # Errors
/// Returns [`RegisterError::UnsupportedSql`] if diesel fails to render
/// the query or a bind uses a type outside the supported scalar set
/// (bool, integer, float, text, uuid).
pub fn render_typed<B, D, Q>(query: &Q) -> Result<(String, Vec<Value<B>>), RegisterError>
where
    B: crate::backend::Backend,
    D: BindDecode<B>,
    Q: QueryFragment<D>,
{
    D::render_sql_and_binds(query)
}

/// Render only the placeholder SQL skeleton for a backend, no binds. Needs just
/// the backend type, no connection.
fn render_sql<B, Q>(query: &Q, what: &str) -> Result<String, RegisterError>
where
    B: Backend + Default,
    <B as Backend>::QueryBuilder: Default,
    Q: QueryFragment<B>,
{
    let mut qb = <B as Backend>::QueryBuilder::default();
    query.to_sql(&mut qb, &B::default()).map_err(|e| {
        RegisterError::UnsupportedSql(format!("diesel {what} rendering failed: {e}"))
    })?;
    Ok(qb.finish())
}

/// Render a typed diesel query to placeholder SQL plus its bind [`Value`]s.
pub trait BindDecode<B: crate::backend::Backend>: Backend {
    /// Render `query` to `(placeholder SQL, ordered bind values)`.
    ///
    /// # Errors
    /// [`RegisterError::UnsupportedSql`] if rendering fails or a bind
    /// uses a type outside the supported scalar set.
    fn render_sql_and_binds<Q>(query: &Q) -> Result<(String, Vec<Value<B>>), RegisterError>
    where
        Q: QueryFragment<Self>;
}

impl BindDecode<Postgres> for Pg {
    fn render_sql_and_binds<Q>(query: &Q) -> Result<(String, Vec<Value<Postgres>>), RegisterError>
    where
        Q: QueryFragment<Self>,
    {
        let sql = render_sql::<Self, _>(query, "query")?;

        // Binds as serialized wire bytes + type OIDs, decoded per OID.
        let mut collector = RawBytesBindCollector::<Self>::new();
        let mut lookup = NoLookup;
        query
            .collect_binds(&mut collector, &mut lookup, &Self)
            .map_err(|e| {
                RegisterError::UnsupportedSql(format!("diesel bind collection failed: {e}"))
            })?;
        let mut values = Vec::with_capacity(collector.binds.len());
        for (bytes, meta) in collector.binds.iter().zip(collector.metadata.iter()) {
            let type_oid = meta.oid().map_err(|_| {
                RegisterError::UnsupportedSql("diesel bind has an unresolved type OID".to_string())
            })?;
            values.push(Postgres::value_from_canonical(pg_canonical(
                bytes.as_deref(),
                type_oid,
            )?));
        }
        Ok((sql, values))
    }
}

#[cfg(feature = "diesel-typed-sqlite")]
impl BindDecode<Postgres> for diesel::sqlite::Sqlite {
    fn render_sql_and_binds<Q>(query: &Q) -> Result<(String, Vec<Value<Postgres>>), RegisterError>
    where
        Q: QueryFragment<Self>,
    {
        use diesel::query_builder::MoveableBindCollector;
        use diesel::sqlite::SqliteBindCollector;

        let sql = render_sql::<Self, _>(query, "query")?;

        let mut collector = SqliteBindCollector::default();
        query
            .collect_binds(&mut collector, &mut (), &Self)
            .map_err(|e| {
                RegisterError::UnsupportedSql(format!("diesel bind collection failed: {e}"))
            })?;
        let data = collector.moveable();
        let mut values = Vec::with_capacity(data.binds().len());
        for (value, _ty) in data.binds() {
            values.push(Postgres::value_from_canonical(owned_sqlite_canonical(
                value,
            )));
        }
        Ok((sql, values))
    }
}

/// The SQL dialect emitted by a Diesel query backend.
pub trait QueryDialect: Backend {
    /// The parser dialect for this backend's rendered SQL.
    fn query_dialect() -> &'static dyn sqlparser::dialect::Dialect;
}

impl QueryDialect for Pg {
    fn query_dialect() -> &'static dyn sqlparser::dialect::Dialect {
        &sqlparser::dialect::PostgreSqlDialect {}
    }
}

#[cfg(feature = "diesel-typed-sqlite")]
impl QueryDialect for diesel::sqlite::Sqlite {
    fn query_dialect() -> &'static dyn sqlparser::dialect::Dialect {
        &sqlparser::dialect::SQLiteDialect {}
    }
}

/// Resolve the catalog table targeted by the typed insert.
fn insert_target_table<T, C, B, DB>(database: &DB) -> Result<crate::TableId, RegisterError>
where
    T: Table + QueryFragment<C> + Default,
    C: QueryDialect + Default,
    <C as Backend>::QueryBuilder: Default,
    B: crate::backend::Backend,
    DB: DatabaseLike,
{
    let rendered = render_sql::<C, T>(&T::default(), "table")?;
    let name = sqlparser::parser::Parser::new(C::query_dialect())
        .try_with_sql(&rendered)
        .and_then(|mut parser| parser.parse_object_name(false))
        .map_err(|error| crate::compiler::sql_shape::parse_error(&error))?;
    crate::table_resolution::SqlTableName::new(&name)?.resolve::<B, DB>(database)
}

/// Error from [`SubscriptionEngine::register_follow_insert`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FollowInsertError {
    /// Executing or reading the `INSERT ... RETURNING` failed.
    #[error("insert execution failed: {0}")]
    Load(#[from] diesel::result::Error),
    /// Building or registering the follow failed (unknown table, no primary key,
    /// key-arity mismatch, or an unsupported returned column type).
    #[error("follow registration failed: {0}")]
    Register(#[from] RegisterError),
}

/// Diesel-typed registration methods on the engine.
impl<E, I, DB> SubscriptionEngine<E, I, DB>
where
    E: CdcEvent,
    E::Backend: SqlLiteralParse,
    I: IdTypes,
    DB: DatabaseLike + 'static,
{
    /// Register a subscription from a typed diesel query.
    pub fn register_select_typed<D, Q>(
        &mut self,
        consumer_id: I::ConsumerId,
        query: &Q,
    ) -> Result<Registered<E::Backend>, RegisterError>
    where
        D: BindDecode<E::Backend>,
        Q: QueryFragment<D>,
    {
        let (sql, binds) = render_typed::<E::Backend, D, _>(query)?;
        self.register(SubscriptionRequest::new(consumer_id, sql).binds(binds))
    }

    /// Register a follow subscription from a typed diesel UPDATE.
    pub fn register_follow_update_typed<D, Q>(
        &mut self,
        consumer_id: I::ConsumerId,
        update: &Q,
    ) -> Result<Registered<E::Backend>, RegisterError>
    where
        D: BindDecode<E::Backend>,
        Q: QueryFragment<D>,
    {
        let (sql, binds) = render_typed::<E::Backend, D, _>(update)?;
        // Diesel emits binds in placeholder order (SET first, then WHERE).
        // The follow SELECT drops the SET clause, so its `?` positional
        // placeholders bind against the wrong end of the collected list
        // and its `$N` numbered placeholders reference indices that no
        // longer exist after trimming. Ask the derive helper to also report
        // how many SET binds it discarded and to renumber surviving `$N`s
        // so the caller's slice + engine round-trip line up.
        let (select_sql, set_bind_count) =
            crate::compiler::derive_update_follow_select_with_set_binds(&sql, self.dialect())?;
        let where_binds: Vec<Value<E::Backend>> = binds.into_iter().skip(set_bind_count).collect();
        self.register(SubscriptionRequest::new(consumer_id, select_sql).binds(where_binds))
    }

    /// Execute a typed diesel `INSERT ... RETURNING <pk>` and follow the
    /// inserted row(s) by their (possibly DB-minted) primary key.
    pub fn register_follow_insert<T, U, Op, C>(
        &mut self,
        consumer_id: I::ConsumerId,
        insert: InsertStatement<T, U, Op>,
        conn: &mut C,
    ) -> Result<alloc::vec::Vec<Registered<E::Backend>>, FollowInsertError>
    where
        C: LoadConnection<DefaultLoadingMode>,
        E::Backend: SpellCanonical,
        C::Backend: RowFieldDecode
            + QueryDialect
            + Default
            + QueryMetadata<<PkReturningInsert<T, U, Op> as Query>::SqlType>,
        <C::Backend as Backend>::QueryBuilder: Default,
        T: Table + QueryFragment<C::Backend> + Default,
        PkReturningInsert<T, U, Op>: Query + QueryFragment<C::Backend> + QueryId,
    {
        let table = insert_target_table::<T, C::Backend, E::Backend, DB>(self.database())
            .map_err(FollowInsertError::Register)?;

        let insert = insert.returning(T::default().primary_key());

        let rows: alloc::vec::Vec<alloc::vec::Vec<Value<E::Backend>>> = {
            let cursor = conn.load(insert)?;
            let mut out = alloc::vec::Vec::new();
            for row in cursor {
                let row = row?;
                let n = row.field_count();
                let mut values = alloc::vec::Vec::with_capacity(n);
                for i in 0..n {
                    let value = match row.get(i) {
                        Some(field) => E::Backend::value_from_canonical(
                            <C::Backend as RowFieldDecode>::field_to_canonical(field.value())
                                .map_err(FollowInsertError::Register)?,
                        ),
                        None => Value::Null,
                    };
                    values.push(value);
                }
                out.push(values);
            }
            out
        };

        let mut results = alloc::vec::Vec::with_capacity(rows.len());
        for pk in rows {
            results.push(
                self.follow_row_of(consumer_id, table, pk)
                    .map_err(FollowInsertError::Register)?,
            );
        }
        Ok(results)
    }
}

/// Diesel columns naming the compared columns of one membership term, in the
/// order the stated value rows follow.
///
/// Implemented for tuples of one to eight columns, so a static schema states
/// values as `term_values_for((docs::id,), rows)` or
/// `term_values_for((docs::tenant_id, docs::id), rows)` and can never
/// misspell a name. The one-wide spelling keeps its trailing comma: a bare
/// column cannot carry this trait beside a foreign `Column` bound, since a
/// later diesel could implement `Column` for tuples and the two impls would
/// then overlap.
pub trait TermColumns {
    /// The column names, in tuple order.
    fn names() -> Vec<String>;
}

macro_rules! term_columns_tuple {
    ($($column:ident),+) => {
        impl<$($column: diesel::Column),+> TermColumns for ($($column,)+) {
            fn names() -> Vec<String> {
                alloc::vec![$($column::NAME.to_string()),+]
            }
        }
    };
}
term_columns_tuple!(C1);
term_columns_tuple!(C1, C2);
term_columns_tuple!(C1, C2, C3);
term_columns_tuple!(C1, C2, C3, C4);
term_columns_tuple!(C1, C2, C3, C4, C5);
term_columns_tuple!(C1, C2, C3, C4, C5, C6);
term_columns_tuple!(C1, C2, C3, C4, C5, C6, C7);
term_columns_tuple!(C1, C2, C3, C4, C5, C6, C7, C8);

impl<I: IdTypes, B: crate::backend::Backend> SubscriptionRequest<I, B> {
    /// State the value rows this caller's subjects currently match, naming the
    /// compared columns as diesel columns rather than as strings.
    ///
    /// The typed spelling of [`SubscriptionRequest::term_values`], and the
    /// preferred one wherever a static `table!` schema exists: the names come
    /// from the schema and cannot be misspelled. Each row is the subject
    /// granting it and the values it grants, which follow the tuple's order,
    /// and that may differ from the filter's own since the engine matches by
    /// name.
    #[must_use]
    pub fn term_values_for<T: TermColumns>(
        self,
        _columns: T,
        rows: Vec<(Value<B>, Vec<Value<B>>)>,
    ) -> Self {
        self.term_values(T::names(), rows)
    }
}

#[cfg(test)]
mod term_columns_tests {
    use super::TermColumns;
    use crate::backend::{Postgres, Value};
    use crate::{DefaultIds, SubscriptionRequest};

    diesel::table! {
        docs (tenant_id, id) {
            tenant_id -> Integer,
            id -> Integer,
            title -> Text,
        }
    }

    /// The typed door and the string door state the same thing: one produces
    /// exactly what the other spells by hand, one-wide and two-wide.
    #[test]
    fn the_typed_columns_spell_the_catalog_names() {
        assert_eq!(
            <(docs::id,) as TermColumns>::names(),
            vec!["id".to_string()],
            "a one-wide tuple spells one name"
        );
        assert_eq!(
            <(docs::tenant_id, docs::id) as TermColumns>::names(),
            vec!["tenant_id".to_string(), "id".to_string()],
            "a tuple keeps its order"
        );

        let rows = vec![(
            Value::<Postgres>::String("alice".into()),
            vec![Value::<Postgres>::Int(1), Value::<Postgres>::Int(5)],
        )];
        let typed: SubscriptionRequest<DefaultIds, Postgres> =
            SubscriptionRequest::new(1u64, "SELECT 1")
                .term_values_for((docs::tenant_id, docs::id), rows.clone());
        let spelled: SubscriptionRequest<DefaultIds, Postgres> =
            SubscriptionRequest::new(1u64, "SELECT 1").term_values(vec!["tenant_id", "id"], rows);
        assert_eq!(
            typed.term_values, spelled.term_values,
            "the two doors fill the request identically"
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod render_tests {
    use super::render_typed;
    use crate::backend::{Postgres, Value};
    use crate::testing::TestEvent;
    use diesel::pg::Pg;
    use diesel::prelude::*;

    diesel::table! {
        users (id) {
            id -> Integer,
            name -> Text,
            active -> Bool,
        }
    }

    diesel::table! {
        blobs (id) {
            id -> Integer,
            name -> Text,
            payload -> Binary,
        }
    }

    // Every payload `Value` carries that the Postgres decoder used to refuse.
    diesel::table! {
        readings (id) {
            id -> Integer,
            at -> Timestamp,
            at_tz -> Timestamptz,
            on_day -> Date,
            at_time -> Time,
            amount -> Numeric,
            doc -> Json,
            docb -> Jsonb,
            raw -> Binary,
        }
    }

    /// A bind of every remaining payload kind round trips: diesel's own
    /// serializer writes the wire bytes, and the decoder reads them back into
    /// the `Value` variant the catalog would name for that column. Hand-written
    /// bytes would only pin subql's guess at each binary format.
    #[test]
    fn every_payload_kind_round_trips_through_a_bind() {
        use bigdecimal::BigDecimal;
        use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
        use core::str::FromStr;
        use sql_values::postgres::{
            parse_date, parse_time, parse_timestamp, parse_timestamp_tz, PgJsonb,
        };

        let at = NaiveDate::from_ymd_opt(2026, 8, 22)
            .unwrap()
            .and_hms_micro_opt(13, 45, 6, 123_456)
            .unwrap();
        let at_tz: DateTime<Utc> = DateTime::from_naive_utc_and_offset(at, Utc);
        let on_day = NaiveDate::from_ymd_opt(2026, 8, 22).unwrap();
        let at_time = NaiveTime::from_hms_micro_opt(13, 45, 6, 123_456).unwrap();
        let amount = BigDecimal::from_str("1234.5678").unwrap();
        let doc = serde_json::json!({"a": 1});
        let docb = serde_json::json!({"b": [true, null]});
        let raw = alloc::vec![0_u8, 1, 2, 255];

        let query = readings::table
            .filter(readings::at.eq(at))
            .filter(readings::at_tz.eq(at_tz))
            .filter(readings::on_day.eq(on_day))
            .filter(readings::at_time.eq(at_time))
            .filter(readings::amount.eq(amount))
            .filter(readings::doc.eq(doc.clone()))
            .filter(readings::docb.eq(docb))
            .filter(readings::raw.eq(raw.clone()));

        let (_sql, binds) = render_typed::<Postgres, Pg, _>(&query).expect("render");
        assert_eq!(
            binds,
            alloc::vec![
                Value::<Postgres>::Timestamp(
                    parse_timestamp("2026-08-22 13:45:06.123456").unwrap()
                ),
                Value::TimestampTz(parse_timestamp_tz("2026-08-22 13:45:06.123456+00").unwrap()),
                Value::Date(parse_date("2026-08-22").unwrap()),
                Value::Time(parse_time("13:45:06.123456").unwrap()),
                Value::Decimal(sql_values::postgres::PgNumeric::parse("1234.5678").unwrap()),
                Value::Json(doc),
                Value::Jsonb(PgJsonb::parse(r#"{"b": [true, null]}"#).unwrap()),
                Value::Bytes(raw),
            ]
        );
    }

    /// `numeric` used to be this file's example of an unsupported type. It is
    /// read now, so the case that used to prove the refusal arm would pass for
    /// the wrong reason: malformed bytes rather than an unknown OID.
    #[test]
    fn numeric_is_read_rather_than_refused() {
        use core::str::FromStr;
        use diesel::sql_types;

        let encoded = render_typed::<Postgres, Pg, _>(
            &diesel::dsl::sql::<sql_types::Bool>("")
                .bind::<sql_types::Numeric, _>(bigdecimal::BigDecimal::from_str("-0.5").unwrap()),
        )
        .expect("render");
        assert_eq!(
            encoded.1,
            alloc::vec![Value::<Postgres>::Decimal(
                sql_values::postgres::PgNumeric::parse("-0.5").unwrap()
            )]
        );
    }

    #[test]
    fn render_select_with_binds() {
        let query = users::table
            .filter(users::id.eq(5))
            .filter(users::name.eq("ann"))
            .filter(users::active.eq(true));
        let (sql, binds) = render_typed::<Postgres, Pg, _>(&query).expect("render");
        assert!(sql.contains("$1"), "sql: {sql}");
        assert_eq!(
            binds,
            alloc::vec![
                Value::Int(5),
                Value::String("ann".into()),
                Value::Bool(true)
            ]
        );
    }

    #[test]
    fn register_typed_row_query_via_engine() {
        use crate::SubscriptionEngine;
        use sql_traits::structs::ParserDB;
        use sqlparser::dialect::PostgreSqlDialect;

        let catalog = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, active BOOL);",
        )
        .expect("catalog");
        let mut engine = SubscriptionEngine::<TestEvent<Postgres>, crate::DefaultIds, _>::new(
            catalog,
            PostgreSqlDialect {},
        );

        // Diesel renders a row query as a fully-qualified all-columns list plus a
        // parameterized WHERE. The typed path must accept it (complete column
        // list == SELECT *) and resolve the bind.
        let query = users::table.filter(users::id.eq(5));
        let a = engine
            .register_select_typed::<Pg, _>(1, &query)
            .expect("typed register");
        // Deterministic: registering the same typed query dedups to the same id.
        let b = engine
            .register_select_typed::<Pg, _>(1, &query)
            .expect("typed register again");
        assert_eq!(a.subscription_id, b.subscription_id);
    }

    #[test]
    fn register_typed_update_follow_via_engine() {
        use crate::SubscriptionEngine;
        use sql_traits::structs::ParserDB;
        use sqlparser::dialect::PostgreSqlDialect;

        let catalog = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, active BOOL);",
        )
        .expect("catalog");
        let mut engine = SubscriptionEngine::<TestEvent<Postgres>, crate::DefaultIds, _>::new(
            catalog,
            PostgreSqlDialect {},
        );

        // A typed diesel UPDATE registers as a follow on its target rows.
        let update = diesel::update(users::table.filter(users::id.eq(5))).set(users::name.eq("x"));
        let a = engine
            .register_follow_update_typed::<Pg, _>(1, &update)
            .expect("typed update follow");
        // Deterministic: the same typed UPDATE dedups to the same subscription.
        let b = engine
            .register_follow_update_typed::<Pg, _>(1, &update)
            .expect("typed update follow again");
        assert_eq!(a.subscription_id, b.subscription_id);
    }

    #[cfg(feature = "diesel-typed-sqlite")]
    #[test]
    fn render_select_with_binds_sqlite() {
        use diesel::sqlite::Sqlite;

        let query = users::table
            .filter(users::id.eq(5))
            .filter(users::name.eq("ann"))
            .filter(users::active.eq(true));
        let (sql, binds) = render_typed::<Postgres, Sqlite, _>(&query).expect("render sqlite");
        assert!(sql.contains('?'), "sql: {sql}");
        // SQLite stores boolean binds as integers.
        assert_eq!(
            binds,
            alloc::vec![
                Value::<Postgres>::Int(5),
                Value::String("ann".into()),
                Value::Int(1)
            ]
        );
    }

    #[test]
    fn register_typed_select_via_postgres_engine() {
        use crate::SubscriptionEngine;
        use sql_traits::structs::ParserDB;
        use sqlparser::dialect::PostgreSqlDialect;

        let catalog = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, active BOOL);",
        )
        .expect("catalog");
        let mut engine = SubscriptionEngine::<TestEvent<Postgres>, crate::DefaultIds, _>::new(
            catalog,
            PostgreSqlDialect {},
        );

        let query = users::table.filter(users::id.eq(5));
        let a = engine
            .register_select_typed::<Pg, _>(1, &query)
            .expect("typed register");
        let b = engine
            .register_select_typed::<Pg, _>(1, &query)
            .expect("typed register again");
        assert_eq!(a.subscription_id, b.subscription_id);
    }

    /// A blob bind renders to a `?` placeholder plus a `Value::Bytes`, not
    /// an inlined literal. Empty blobs round-trip too.
    #[cfg(feature = "diesel-typed-sqlite")]
    #[test]
    fn render_blob_bind_sqlite() {
        use diesel::sqlite::Sqlite;

        let query = blobs::table.filter(blobs::payload.eq(alloc::vec![1u8, 2, 3]));
        let (sql, binds) = render_typed::<Postgres, Sqlite, _>(&query).expect("render blob");
        assert!(sql.contains('?'), "sql: {sql}");
        // The value rides as a bind, never inlined as a hex literal.
        assert!(!sql.contains("X'"), "blob must not be inlined: {sql}");
        assert_eq!(
            binds,
            alloc::vec![Value::<Postgres>::Bytes(alloc::vec![1, 2, 3])]
        );

        let empty = blobs::table.filter(blobs::payload.eq(alloc::vec::Vec::<u8>::new()));
        let (_, binds) = render_typed::<Postgres, Sqlite, _>(&empty).expect("render empty blob");
        assert_eq!(binds, alloc::vec![Value::<Postgres>::Bytes(alloc::vec![])]);
    }

    /// Bind order follows placeholder order: text, then blob, then integer
    /// come back in exactly that sequence, so a `?` at position N pairs with
    /// bind N.
    #[cfg(feature = "diesel-typed-sqlite")]
    #[test]
    fn render_blob_bind_order_sqlite() {
        use diesel::sqlite::Sqlite;

        let query = blobs::table
            .filter(blobs::name.eq("ann"))
            .filter(blobs::payload.eq(alloc::vec![0xaau8, 0xbb]))
            .filter(blobs::id.eq(7));
        let (_, binds) = render_typed::<Postgres, Sqlite, _>(&query).expect("render ordered");
        assert_eq!(
            binds,
            alloc::vec![
                Value::<Postgres>::String("ann".into()),
                Value::Bytes(alloc::vec![0xaa, 0xbb]),
                Value::Int(7),
            ]
        );
    }

    /// Every owned SQLite storage-class bind decodes.
    #[cfg(feature = "diesel-typed-sqlite")]
    #[test]
    fn owned_sqlite_binds_read_every_variant() {
        use crate::diesel_decode::{owned_sqlite_canonical, Canonical};
        use diesel::sqlite::OwnedSqliteBindValue as V;

        let dec = owned_sqlite_canonical;
        assert_eq!(dec(&V::Null), Canonical::Null);
        assert_eq!(dec(&V::I32(5)), Canonical::Int(5));
        assert_eq!(dec(&V::I64(9)), Canonical::Int(9));
        assert_eq!(dec(&V::F64(1.5)), Canonical::Float(1.5));
        assert_eq!(dec(&V::String("hi".into())), Canonical::Text("hi".into()));
        assert_eq!(
            dec(&V::Binary(alloc::vec![1u8, 2, 3].into())),
            Canonical::Bytes(alloc::vec![1, 2, 3])
        );
        assert_eq!(
            dec(&V::Binary(alloc::vec::Vec::<u8>::new().into())),
            Canonical::Bytes(alloc::vec![])
        );
    }

    /// A typed blob predicate matches only rows carrying the bound bytes.
    #[test]
    fn register_typed_blob_matches_postgres() {
        use crate::SubscriptionEngine;
        use sql_traits::structs::ParserDB;
        use sqlparser::dialect::PostgreSqlDialect;

        let catalog = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE blobs (id INTEGER PRIMARY KEY, name TEXT, payload BYTEA);",
        )
        .expect("catalog");
        let table_id =
            crate::catalog_helpers::table_id::<crate::backend::Postgres, _>(&catalog, "blobs")
                .expect("blobs table");
        let mut engine = SubscriptionEngine::<TestEvent<Postgres>, crate::DefaultIds, _>::new(
            catalog,
            PostgreSqlDialect {},
        );

        let bytes = alloc::vec![0xde, 0xad, 0xbe, 0xef];
        let query = blobs::table.filter(blobs::payload.eq(bytes.clone()));
        engine
            .register_select_typed::<Pg, _>(1, &query)
            .expect("register typed blob");

        let hit = TestEvent::<Postgres>::insert(
            table_id,
            alloc::vec![Value::Int(1), Value::Null, Value::Bytes(bytes)],
        )
        .with_pk_columns([0u16]);
        let notif = engine.consumers(&hit).expect("dispatch hit");
        assert_eq!(notif.inserted(), &[1u64]);
        let miss = TestEvent::<Postgres>::insert(
            table_id,
            alloc::vec![Value::Int(2), Value::Null, Value::Bytes(alloc::vec![0x00])],
        )
        .with_pk_columns([0u16]);
        let notif = engine.consumers(&miss).expect("dispatch miss");
        assert!(
            notif.inserted().is_empty(),
            "wrong payload bytes notified no consumer"
        );
    }

    /// An update follow retains the blob predicate after removing its assignment binds.
    #[test]
    fn register_typed_update_follow_blob_postgres() {
        use crate::SubscriptionEngine;
        use sql_traits::structs::ParserDB;
        use sqlparser::dialect::PostgreSqlDialect;

        let catalog = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE blobs (id INTEGER PRIMARY KEY, name TEXT, payload BYTEA);",
        )
        .expect("catalog");
        let table_id =
            crate::catalog_helpers::table_id::<crate::backend::Postgres, _>(&catalog, "blobs")
                .expect("blobs table");
        let mut engine = SubscriptionEngine::<TestEvent<Postgres>, crate::DefaultIds, _>::new(
            catalog,
            PostgreSqlDialect {},
        );

        let bytes = alloc::vec![0xcau8, 0xfe];
        let update = diesel::update(blobs::table.filter(blobs::payload.eq(bytes.clone())))
            .set(blobs::name.eq("x"));
        engine
            .register_follow_update_typed::<Pg, _>(1, &update)
            .expect("register update follow");

        let hit = TestEvent::<Postgres>::insert(
            table_id,
            alloc::vec![
                Value::Int(1),
                Value::String("y".into()),
                Value::Bytes(bytes)
            ],
        )
        .with_pk_columns([0u16]);
        let notif = engine.consumers(&hit).expect("dispatch hit");
        assert_eq!(notif.inserted(), &[1u64]);
        let miss = TestEvent::<Postgres>::insert(
            table_id,
            alloc::vec![
                Value::Int(2),
                Value::String("y".into()),
                Value::Bytes(alloc::vec![0x00])
            ],
        )
        .with_pk_columns([0u16]);
        let notif = engine.consumers(&miss).expect("dispatch miss");
        assert!(
            notif.inserted().is_empty(),
            "wrong payload bytes notified no consumer"
        );
    }
}
