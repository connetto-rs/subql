use crate::common::refused_by_postgres;
use subql::backend::Pg18;
use subql::testing::TestEvent;
use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT, s TEXT, b BOOLEAN, ts TIMESTAMP, tz TIMESTAMPTZ, d DATE, q NUMERIC, x DOUBLE PRECISION, u UUID, j JSONB)";

const REFUSED_WHILE_PARSING: [(&str, &str); 23] = [
    ("n > 0 OR ('1' + '2') = 3", "42725"),
    ("n > 0 OR 1 = TRUE", "42883"),
    ("n > 0 OR d + n > d", "42883"),
    (
        "s = 'a' OR (tz > '2024-01-01' AND (NULL + NULL) IS NULL)",
        "42725",
    ),
    (
        "(timestamptz '2024-01-31 23:00:00+00' IS NOT NULL) OR ((NULL + NULL) IS NULL)",
        "42725",
    ),
    (
        "(timestamptz '2024-01-31 23:00:00+00' IS NOT NULL) OR (1 = TRUE)",
        "42883",
    ),
    (
        "(timestamptz '2024-01-31 23:00:00+00' IS NOT NULL) OR (n = 'abc')",
        "22P02",
    ),
    ("n > 0 OR length(n) = 1", "42883"),
    ("n > 0 OR upper(n) = 'A'", "42883"),
    ("n > 0 OR nonexistent_function(n) = 1", "42883"),
    ("n > 0 OR s LIKE 1", "42883"),
    ("n > 0 OR -s = 'a'", "42883"),
    ("n > 0 OR (n, s) = (1, 2)", "42883"),
    ("n > 0 OR n::date IS NULL", "42846"),
    ("n > 0 OR tz + INTERVAL 'x' > tz", "22007"),
    ("CASE WHEN n > 0 THEN 1 ELSE 'x' END = 1", "22P02"),
    ("COALESCE(n, 'x') = 1", "22P02"),
    ("COALESCE(n, TRUE) = 1", "42804"),
    ("b OR n", "42804"),
    ("n > 0 OR n", "42804"),
    ("n BETWEEN 1 AND (- NULL)", "42725"),
    ("n NOT BETWEEN 1 AND (- NULL)", "42725"),
    ("n BETWEEN 1 AND (NULL + NULL)", "42725"),
];

/// PostgreSQL refuses each filter while it parses the query, so no read of it
/// ever runs, and registration refuses it with PostgreSQL's SQLSTATE rather
/// than accepting a subscription whose every read raises.
#[test]
fn postgres_refusals_while_parsing_refuse_registration() {
    for (predicate, sqlstate) in REFUSED_WHILE_PARSING {
        let reason =
            refused_by_postgres::<Pg18>(DDL, &format!("SELECT * FROM t WHERE {predicate}"));
        assert!(
            reason.contains(sqlstate),
            "{predicate}: PostgreSQL's SQLSTATE {sqlstate} travels with the refusal: {reason}"
        );
    }
}

/// A filter raising on every row it reads still registers, since PostgreSQL
/// runs it without error until a row arrives.
#[test]
fn a_filter_raising_on_every_row_still_registers() {
    let catalog = crate::common::catalog(DDL);
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
        SubscriptionEngine::new(catalog);
    let registered = engine.register(SubscriptionRequest::new(
        1u64,
        "SELECT * FROM t WHERE n / 0 = 1".to_owned(),
    ));
    assert!(registered.is_ok(), "{registered:?}");
}
