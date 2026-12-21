#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, qty BIGINT, \
                      d2 NUMERIC, d6 NUMERIC)";

fn pg_matches(predicate: &str, cells: Vec<Value<Postgres>>) -> bool {
    let db = crate::common::catalog(PG_DDL);
    let table = catalog_helpers::table_id::<Postgres>(&db, "t").expect("t is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> = SubscriptionEngine::new(db);
    engine
        .register(SubscriptionRequest::new(1u64, predicate))
        .expect("the predicate registers");
    !engine
        .consumers(&TestEvent::insert(table, cells))
        .expect("dispatch succeeds")
        .inserted()
        .is_empty()
}

/// `(id, qty, d2, d6)` under PostgreSQL. A `numeric` value carries its own
/// scale rather than the column's, which is what its rule reads.
fn pg_row(qty: i64, d2: &str, d6: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(1),
        Value::Int(qty),
        Value::Decimal(crate::common::decimal(d2)),
        Value::Decimal(crate::common::decimal(d6)),
    ]
}

/// PostgreSQL's `numeric` quotient carries the scale that gives sixteen
/// significant digits, so one third is twenty digits and no more.
#[test]
fn pg_numeric_quotient_takes_the_significant_digit_scale() {
    for (numerator, denominator, quotient) in [
        ("2", "3", "0.66666666666666666667"),
        ("-2", "3", "-0.66666666666666666667"),
        ("1", "6", "0.16666666666666666667"),
        ("10", "3", "3.3333333333333333"),
        ("1", "30", "0.03333333333333333333"),
        ("10000", "3", "3333.3333333333333333"),
        ("10000", "30000", "0.33333333333333333333"),
    ] {
        assert!(pg_matches(
            &format!("SELECT * FROM t WHERE d2 / d6 = {quotient}"),
            pg_row(0, numerator, denominator),
        ));
    }
    assert!(
        pg_matches(
            "SELECT * FROM t WHERE d2 / 3 > 0.3333333333333333333",
            pg_row(0, "1", "1"),
        ),
        "one third exceeds nineteen digits of threes"
    );
    assert!(
        !pg_matches(
            "SELECT * FROM t WHERE d2 / 3 > 0.33333333333333333333",
            pg_row(0, "1", "1"),
        ),
        "and equals twenty of them"
    );
}

/// PostgreSQL's integer division is untouched: it truncates, so `7 / 2`
/// is 3 and not greater than 3.
#[test]
fn pg_integer_division_still_truncates() {
    assert!(
        !pg_matches("SELECT * FROM t WHERE qty / 2 > 3", pg_row(7, "0", "0"),),
        "PostgreSQL answers 3 for 7 / 2"
    );
    assert!(
        pg_matches("SELECT * FROM t WHERE qty / 2 = 3", pg_row(7, "0", "0")),
        "and it is exactly 3"
    );
}
