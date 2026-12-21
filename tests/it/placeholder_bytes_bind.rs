//! PostgreSQL `Value::Bytes` binds match inline hex literals.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

type PgEngine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn pg_engine() -> (PgEngine, TableId) {
    let db = ParserDB::parse(
        &PostgreSqlDialect {},
        "CREATE TABLE t (id INT PRIMARY KEY, payload BYTEA);",
    )
    .expect("parse DDL");
    let table_id = catalog_helpers::table_id::<Postgres, _>(&db, "t").expect("table t exists");
    (SubscriptionEngine::new(db), table_id)
}

fn pg_row(table_id: TableId, id: i64, payload: Vec<u8>) -> TestEvent<Pg18> {
    TestEvent::<Pg18>::insert(table_id, vec![Value::Int(id), Value::Bytes(payload)])
        .with_pk_columns([0u16])
}

fn matched(engine: &mut PgEngine, event: &TestEvent<Pg18>) -> Vec<u64> {
    engine
        .consumers(event)
        .expect("dispatch")
        .inserted()
        .to_vec()
}

/// The bind path and the inline hex-literal path converge: a subscription
/// written as `payload = X'DEADBEEF'` and one written as `payload = $1`
/// bound to the same bytes both fire on the same row and both stay silent
/// on a non-match. This also guards the prefilter fix behaviorally, since
/// the inline literal was silently unmatchable before bytes comparisons
/// were routed to the scan set.
#[test]
fn inline_hex_literal_and_bind_match_identically() {
    let (mut engine, table_id) = pg_engine();
    let payload = vec![0xde, 0xad, 0xbe, 0xef];
    engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM t WHERE payload = X'DEADBEEF'",
        ))
        .expect("inline literal registers");
    engine
        .register(
            SubscriptionRequest::new(2u64, "SELECT * FROM t WHERE payload = $1")
                .binds(vec![Value::Bytes(payload.clone())]),
        )
        .expect("bind registers");

    let mut hit = matched(&mut engine, &pg_row(table_id, 1, payload));
    hit.sort_unstable();
    assert_eq!(hit, vec![1u64, 2u64]);

    assert!(
        matched(&mut engine, &pg_row(table_id, 2, vec![0x00])).is_empty(),
        "payload 0x00 matches neither the literal nor the bind",
    );
}

/// An unbound PostgreSQL placeholder is refused by name.
#[test]
fn a_placeholder_without_a_bind_is_refused_by_name() {
    fn refusal<V>(ddl: &str, sql: &str, binds: Vec<Value<Postgres<V>>>) -> subql::RegisterError
    where
        V: PgVersion + 'static,
    {
        let db = ParserDB::parse(&PostgreSqlDialect {}, ddl).expect("DDL parses");
        let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(db);
        match engine.register(SubscriptionRequest::new(1u64, sql).binds(binds)) {
            Ok(_) => panic!("{sql} registered with an unbound placeholder"),
            Err(error) => error,
        }
    }
    const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, qty INT)";
    for (error, placeholder) in [
        (
            refusal::<Pg18>(DDL, "SELECT * FROM t WHERE qty = $1", vec![]),
            "$1",
        ),
        (
            refusal::<Pg18>(
                DDL,
                "SELECT * FROM t WHERE qty = $1 OR id = $2",
                vec![Value::Int(1)],
            ),
            "$2",
        ),
    ] {
        assert!(
            matches!(&error, subql::RegisterError::UnboundPlaceholder { placeholder: named } if named == placeholder),
            "expected the unbound {placeholder} to be named, got {error:?}"
        );
        assert!(error.to_string().contains(placeholder), "{error}");
    }
}

/// Ending by statement only hashes the SQL and never compiles it, so a
/// statement still carrying its placeholders is not refused as unbound. It
/// names no predicate the resolved registration hashed to, and ends nothing.
#[test]
fn ending_by_a_statement_with_placeholders_is_not_refused() {
    let db = ParserDB::parse(
        &PostgreSqlDialect {},
        "CREATE TABLE t (id INT PRIMARY KEY, qty INT)",
    )
    .expect("DDL parses");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);
    let sql = "SELECT * FROM t WHERE qty = $1";
    engine
        .register(SubscriptionRequest::new(1u64, sql).binds(vec![Value::Int(3)]))
        .expect("the bound statement registers");
    let report = engine
        .unregister_query(1u64, sql)
        .expect("hashing a statement tolerates its placeholders");
    assert_eq!(report.removed_bindings, 0, "{report:?}");
    assert_eq!(engine.subscription_count(), 1);
}
