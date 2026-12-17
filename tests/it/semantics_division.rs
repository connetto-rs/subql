#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, qty BIGINT, \
                      d2 NUMERIC, d6 NUMERIC)";

fn pg_matches(predicate: &str, cells: Vec<Value<Postgres>>) -> bool {
    let db = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<subql::backend::Postgres, _>(&db, "t")
        .expect("t is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db, PostgreSqlDialect {});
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

/// And it is rounded half away from zero, not truncated: two thirds ends
/// in a seven.
#[test]
fn pg_numeric_quotient_rounds_half_up() {
    assert!(
        pg_matches(
            "SELECT * FROM t WHERE d2 / 3 = 0.66666666666666666667",
            pg_row(0, "2", "2"),
        ),
        "two thirds rounds up at the twentieth digit"
    );
    assert!(
        !pg_matches(
            "SELECT * FROM t WHERE d2 / 3 = 0.66666666666666666666",
            pg_row(0, "2", "2"),
        ),
        "so the truncated spelling does not match"
    );
}

/// The dividend's own scale raises the quotient's scale only when it
/// exceeds the significant-digit floor. `7.00 / 3` is sixteen digits,
/// measured, and the value's scale of 2 does not lift that.
#[test]
fn pg_quotient_scale_follows_the_leading_digits() {
    assert!(
        pg_matches(
            "SELECT * FROM t WHERE d2 / 3 = 2.3333333333333333",
            pg_row(0, "7.00", "7.000000"),
        ),
        "seven thirds is sixteen digits because the quotient's leading digit is bigger"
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
