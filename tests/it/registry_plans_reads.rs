//! One registration path: a bare registry plans a read for what it cannot
//! serve itself, rather than refusing it.
#![allow(clippy::unwrap_used)]

use subql::backend::Pg18;
use subql::testing::TestEvent;
use subql::SubscriptionRequest;

use crate::common::postgres_engine;

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);\
                   CREATE TABLE managers (id INT PRIMARY KEY);";

/// A query nothing can plan is still refused, and says why.
#[test]
fn a_statement_no_tier_can_serve_is_still_refused() {
    let (mut engine, _) = postgres_engine::<TestEvent<Pg18>>(DDL);

    let refusal = engine
        .register(SubscriptionRequest::new(1u64, "DELETE FROM orders"))
        .expect_err("only a SELECT can be maintained or re-read");
    assert!(
        matches!(refusal, subql::RegisterError::UnsupportedSql(_)),
        "got {refusal:?}"
    );
}
