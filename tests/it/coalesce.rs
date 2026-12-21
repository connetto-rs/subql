#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, NotServed, SubscriptionEngine, SubscriptionRequest};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n INT, m INT, big BIGINT, \
                      price DOUBLE PRECISION, label TEXT COLLATE \"C\", strict TEXT COLLATE \"POSIX\", \
                      loose TEXT, flag BOOLEAN, at DATE, until DATE)";

/// Why `predicate` is not served in process, `None` when it is.
fn not_served<V>(ddl: &str, predicate: &str) -> Option<NotServed<V>>
where
    V: PgVersion + 'static,
{
    let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database);
    engine
        .register(SubscriptionRequest::new(
            7u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        ))
        .unwrap_or_else(|error| panic!("{predicate} registers on some tier, got {error:?}"))
        .not_served_because
}

fn routed_everywhere(predicate: &str) {
    assert!(
        not_served::<Pg18>(PG_DDL, predicate).is_some(),
        "PostgreSQL routes {predicate}"
    );
}

/// Every other mix is left to the engine, which types it by its own rules.
#[test]
fn a_coalesce_the_engines_type_differently_is_routed() {
    for predicate in [
        // Two families, or a literal of another family.
        "COALESCE(n, label) = 'a'",
        "COALESCE(n, 2.5) > 1",
        "COALESCE(n, '1') = 1",
        // Two widths, two collations, and a family no literal spells alike.
        "COALESCE(n, big) = 1",
        "COALESCE(label, strict) = 'a'",
        "COALESCE(at, until) IS NULL",
        // One argument, and an argument that is not a column or a literal.
        "COALESCE(n) = 1",
        "COALESCE(n + 1, 0) = 1",
        "COALESCE(n, n + 1) = 1",
        // A literal beside it in another family's form.
        "COALESCE(n, 0) = '1'",
        "COALESCE(n, 0) IN ('1')",
        "COALESCE(n, 0) IS NOT DISTINCT FROM '1'",
    ] {
        routed_everywhere(predicate);
    }
}

/// A cell the event did not carry before the first present argument leaves
/// the value unknown and names the column. After it, it is never read.
#[test]
fn a_missing_cell_before_the_answer_leaves_it_unanswered() {
    let dispatch = |predicate: &str, row: Vec<Value<Postgres>>| {
        let database = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).unwrap();
        let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(database);
        engine
            .register(SubscriptionRequest::new(
                1u64,
                format!("SELECT * FROM t WHERE {predicate}"),
            ))
            .unwrap();
        let notifications = engine.consumers(&TestEvent::insert(table, row)).unwrap();
        (
            notifications.inserted().to_vec(),
            notifications
                .unanswered()
                .iter()
                .map(|entry| entry.column)
                .collect::<Vec<_>>(),
        )
    };
    let row = |n: Value<Postgres>, m: Value<Postgres>| {
        let mut cells: Vec<Value<Postgres>> = (0..11).map(|_| Value::Null).collect();
        cells[0] = Value::Int(1);
        cells[1] = n;
        cells[2] = m;
        cells
    };
    assert_eq!(
        dispatch("COALESCE(n, 0) = 0", row(Value::Missing, Value::Null)),
        (vec![], vec![1]),
        "`n` may hold anything"
    );
    assert_eq!(
        dispatch("COALESCE(n, m) = 3", row(Value::Null, Value::Missing)),
        (vec![], vec![2]),
        "`n` is NULL, so the answer is the absent `m`"
    );
    assert_eq!(
        dispatch("COALESCE(m, n) = 3", row(Value::Missing, Value::Int(3))),
        (vec![1], vec![]),
        "`m` answers, so the absent `n` is never needed"
    );
    assert_eq!(
        dispatch("COALESCE(n, m, 4) = 4", row(Value::Null, Value::Null)),
        (vec![1], vec![]),
        "every column is NULL, so the literal answers"
    );
}
