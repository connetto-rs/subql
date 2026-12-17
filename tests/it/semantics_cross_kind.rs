#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, ScalarFamily, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, NotServed, SubscriptionEngine, SubscriptionRequest};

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

/// The finding: an integer column against a float column is a comparison
/// every engine answers, and subql answered no-match.
#[test]
fn int_column_compares_against_real_column() {
    assert!(
        crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE qty > price",
            row(5, 1.0, "0", "")
        ),
        "5 is above 1.0"
    );
    assert!(
        !crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE qty > price",
            row(1, 5.0, "0", "")
        ),
        "and 1 is not above 5.0"
    );
}

/// An integer against a decimal is compared exactly on both engines that
/// have a decimal type, which is why the widening cannot go through `f64`.
#[test]
fn numeric_column_equals_int_column() {
    assert!(
        crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE amount = qty",
            row(10, 0.0, "10", "")
        ),
        "10 equals 10 across the two kinds"
    );
    assert!(
        !crate::common::semantics::notifies::<Postgres>(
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
        crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE qty = price",
            row(9_007_199_254_740_993, 9_007_199_254_740_992.0, "0", "")
        ),
        "measured as t: the integer is cast to double precision"
    );
}

/// A cross-kind pair outside the numeric family is not served in process.
/// PostgreSQL has no operator for it, so there is nothing to reproduce, and
/// the cause names both operands.
#[test]
fn non_numeric_cross_kind_is_not_served_in_process() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<subql::backend::Postgres, _>(&db, "t")
        .expect("t is in the catalog");
    let qty = catalog_helpers::column_id::<Postgres, _>(&db, table, "qty")
        .expect("qty is in the catalog");
    let label = catalog_helpers::column_id::<Postgres, _>(&db, table, "label")
        .expect("label is in the catalog");

    let registered =
        crate::common::semantics::register::<Postgres>(PG_DDL, "SELECT * FROM t WHERE qty = label");
    assert!(
        registered.served().is_none(),
        "there is no in-process answer to reproduce"
    );
    assert_eq!(
        registered.not_served_because,
        Some(NotServed::CrossKindComparison {
            left: qty,
            left_kind: ScalarFamily::Int.into(),
            right: label,
            right_kind: ScalarFamily::String.into(),
        }),
        "the cause names both operands and both kinds"
    );
}

#[test]
fn an_expression_against_a_column_of_another_kind_is_not_served() {
    for predicate in [
        "(1 * price) >= label",
        "label < (qty + 1)",
        "(- qty) = label",
    ] {
        let sql = format!("SELECT * FROM t WHERE {predicate}");
        assert!(
            crate::common::semantics::register::<Postgres>(PG_DDL, &sql)
                .served()
                .is_none(),
            "PostgreSQL does not serve {predicate}"
        );
    }
    let widened = crate::common::semantics::register::<Postgres>(
        PG_DDL,
        "SELECT * FROM t WHERE (qty + 1) > price",
    );
    assert!(
        widened.served().is_some(),
        "a numeric pair with a widening stays served"
    );
}

#[test]
fn unary_plus_over_a_non_number_is_not_served() {
    for predicate in [
        "qty = +(label IS NULL)",
        "qty = +(qty > 1)",
        "+(qty > 1)",
        "qty = -(label IS NULL)",
    ] {
        let sql = format!("SELECT * FROM t WHERE {predicate}");
        assert!(
            crate::common::semantics::register::<Postgres>(PG_DDL, &sql)
                .served()
                .is_none(),
            "PostgreSQL does not serve {predicate}"
        );
    }
    assert!(
        crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE qty = +qty",
            row(5, 0.0, "0", "")
        ),
        "unary plus over a number stays served"
    );
}

/// The control: a same-kind comparison is untouched by any of this.
#[test]
fn same_kind_comparison_still_folds_in_process() {
    let registered =
        crate::common::semantics::register::<Postgres>(PG_DDL, "SELECT * FROM t WHERE qty > 3");
    assert!(registered.served().is_some());
    assert!(crate::common::semantics::notifies::<Postgres>(
        PG_DDL,
        "t",
        "SELECT * FROM t WHERE qty > 3",
        row(5, 0.0, "0", "")
    ));
}

#[test]
fn a_decimal_past_the_double_range_refuses_the_comparison() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<subql::backend::Postgres, _>(&db, "t")
        .expect("t is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db, PostgreSqlDialect {});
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
        crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "t",
            "SELECT * FROM t WHERE amount > price",
            row(5, 1.5, "1e300", "paid")
        ),
        "measured as true: 1e300 is inside the double range"
    );
}
