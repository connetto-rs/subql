#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, qty BIGINT, \
                      price DOUBLE PRECISION, amount NUMERIC, label TEXT)";

/// `(id, qty, price, amount, label)`.
fn row(qty: i64, price: f64, amount: &str, label: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(1),
        Value::Int(qty),
        Value::Float(price),
        Value::Decimal(crate::common::decimal(amount)),
        Value::String(label.to_string()),
    ]
}

/// An integer against a decimal is compared exactly on both engines that
/// have a decimal type, which is why the widening cannot go through `f64`.
#[test]
fn numeric_column_equals_int_column() {
    assert!(
        crate::common::semantics::notifies::<Pg18>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE amount = qty",
            row(10, 0.0, "10", "")
        ),
        "10 equals 10 across the two kinds"
    );
    assert!(
        !crate::common::semantics::notifies::<Pg18>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE amount = qty",
            row(9_007_199_254_740_993, 0.0, "9007199254740992", "")
        ),
        "the comparison is exact, so these two do not collapse"
    );
}

/// PostgreSQL casts the integer when the other side is a float, so two
/// integers `f64` cannot separate compare equal. This is the vector that
/// forbids comparing the numeric family exactly across the board.
#[test]
fn pg_int_against_float_compares_at_float_width() {
    assert!(
        crate::common::semantics::notifies::<Pg18>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE qty = price",
            row(9_007_199_254_740_993, 9_007_199_254_740_992.0, "0", "")
        ),
        "measured as t: the integer is cast to double precision"
    );
}

#[test]
fn a_decimal_past_the_double_range_refuses_the_comparison() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<Postgres, _>(&db, "t").expect("t is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);
    let subscription = engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM t WHERE amount > price",
        ))
        .expect("the comparison registers")
        .subscription_id;

    let huge = "1".to_string() + &"0".repeat(309);
    let refused = engine
        .consumers(&TestEvent::insert(table, row(5, 1.5, &huge, "paid")))
        .expect("dispatch succeeds");
    assert_eq!(
        refused
            .evaluation_failures()
            .iter()
            .map(|failure| (failure.subscription_id, failure.refusal))
            .collect::<Vec<_>>(),
        vec![(
            subscription,
            subql::EvaluationRefusal::DecimalOutsideFloatRange
        )],
        "the report names the subscription and the operand the server will not cast"
    );
    assert!(
        refused.inserted().is_empty(),
        "a refusal is not a match, and not a no-match either"
    );

    // Both signs, because the server raises for both and a check that
    // looked only at one would pass the test above while letting the
    // other through.
    let huge_negative = "-".to_string() + &huge;
    let refused_negative = engine
        .consumers(&TestEvent::insert(
            table,
            row(5, 1.5, &huge_negative, "paid"),
        ))
        .expect("dispatch succeeds");
    assert_eq!(
        refused_negative
            .evaluation_failures()
            .iter()
            .map(|failure| failure.refusal)
            .collect::<Vec<_>>(),
        vec![subql::EvaluationRefusal::DecimalOutsideFloatRange],
        "measured: PostgreSQL raises for the negative overflow too"
    );

    // A decimal the double range holds is answered, so the refusal is
    // about the range and not about the pairing.
    assert!(
        crate::common::semantics::notifies::<Pg18>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE amount > price",
            row(5, 1.5, "1e300", "paid")
        ),
        "measured as true: 1e300 is inside the double range"
    );
}
