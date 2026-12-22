//! PostgreSQL `Value::Bytes` binds match inline `bytea` literals.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

type PgEngine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn pg_engine() -> (PgEngine, TableId) {
    let db = crate::common::catalog("CREATE TABLE t (id INT PRIMARY KEY, payload BYTEA);");
    let table_id = catalog_helpers::table_id::<Postgres>(&db, "t").expect("table t exists");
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

/// Byte binds and literals select the same rows.
#[test]
fn inline_bytea_literal_and_bind_match_identically() {
    for (literal, bound, binds, expected) in [
        (
            "payload = '\\xDEADBEEF'",
            "payload = $1",
            vec![Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])],
            [false, false, false, true],
        ),
        (
            "payload = '\\x'",
            "payload = $1",
            vec![Value::Bytes(vec![])],
            [true, false, false, false],
        ),
        (
            "payload > '\\x00'",
            "payload > $1",
            vec![Value::Bytes(vec![0])],
            [false, false, true, true],
        ),
        (
            "payload IN ('\\x', '\\x01')",
            "payload IN ($1, $2)",
            vec![Value::Bytes(vec![]), Value::Bytes(vec![1])],
            [true, false, true, false],
        ),
        (
            "payload <> '\\x00'",
            "payload <> $1",
            vec![Value::Bytes(vec![0])],
            [true, false, true, true],
        ),
        (
            "id > 0 AND payload = '\\x01'",
            "id > $1 AND payload = $2",
            vec![Value::Int(0), Value::Bytes(vec![1])],
            [false, false, true, false],
        ),
    ] {
        let (mut engine, table_id) = pg_engine();
        engine
            .register(SubscriptionRequest::new(
                1u64,
                format!("SELECT * FROM t WHERE {literal}"),
            ))
            .expect("literal registers");
        engine
            .register(
                SubscriptionRequest::new(2u64, format!("SELECT * FROM t WHERE {bound}"))
                    .binds(binds),
            )
            .expect("bind registers");
        for (payload, matches) in [vec![], vec![0], vec![1], vec![0xde, 0xad, 0xbe, 0xef]]
            .into_iter()
            .zip(expected)
        {
            let mut heard = matched(&mut engine, &pg_row(table_id, 1, payload));
            heard.sort_unstable();
            assert_eq!(
                heard,
                if matches { vec![1, 2] } else { vec![] },
                "{literal}"
            );
        }
    }
}

/// An unbound PostgreSQL placeholder is refused by name.
#[test]
fn a_placeholder_without_a_bind_is_refused_by_name() {
    fn refusal<V>(ddl: &str, sql: &str, binds: Vec<Value<Postgres<V>>>) -> subql::RegisterError
    where
        V: PgVersion + 'static,
    {
        let db = crate::common::catalog(ddl);
        let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds> = SubscriptionEngine::new(db);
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
    let db = crate::common::catalog("CREATE TABLE t (id INT PRIMARY KEY, qty INT)");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> = SubscriptionEngine::new(db);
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
