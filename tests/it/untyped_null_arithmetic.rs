#![allow(clippy::unwrap_used)]

use subql::backend::Pg18;
use subql::testing::TestEvent;
use subql::{DefaultIds, RegisterError, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT)";

/// The arithmetic PostgreSQL refuses, as filters that are otherwise true.
const AMBIGUOUS: [&str; 7] = [
    "(- NULL) IS NULL",
    "(- (NULL)) IS NULL",
    "(NULL + NULL) IS NULL",
    "(NULL - NULL) IS NULL",
    "(NULL * NULL) IS NULL",
    "(NULL / NULL) IS NULL",
    "((NULL) % (NULL)) IS NULL",
];

/// PostgreSQL will not run arithmetic it cannot pick an operator for, so
/// registration says so rather than answering or promising a read.
#[test]
fn postgres_refuses_arithmetic_over_null_alone() {
    for predicate in AMBIGUOUS {
        let db = crate::common::catalog(DDL);
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(db);
        match engine.register(SubscriptionRequest::new(
            1u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        )) {
            Err(RegisterError::RefusedByEngine { reason, .. }) => assert!(
                reason.contains("operator is not unique"),
                "PostgreSQL's own account travels with the refusal: {reason}"
            ),
            other => panic!("{predicate}: expected a refusal by the engine, got {other:?}"),
        }
    }
}

const DECIDED_BESIDE_AMBIGUOUS: [&str; 3] = [
    "('2024-03-31 00:30:00+00' > timestamptz '2024-01-31 23:00:00+00') OR (('2024-01-31' + NULL) = ('2024-01-31' + NULL))",
    "(timestamptz '2024-01-31 23:00:00+00' > '2024-01-01 00:00:00+00') OR ((NULL + NULL) = 1)",
    "(CAST(1 AS bigint) = 2) AND (('1' + '2') = 3)",
];

/// PostgreSQL resolves every operator while it parses the filter, so an
/// ambiguous one raises even where the other side of `OR` or `AND` decides
/// the constant.
#[test]
fn postgres_refuses_ambiguous_arithmetic_a_decided_constant_skips() {
    for predicate in DECIDED_BESIDE_AMBIGUOUS {
        let db = crate::common::catalog(DDL);
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(db);
        match engine.register(SubscriptionRequest::new(
            1u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        )) {
            Err(RegisterError::RefusedByEngine { reason, .. }) => assert!(
                reason.contains("42725"),
                "{predicate}: PostgreSQL's ambiguous_function travels with the refusal: {reason}"
            ),
            other => panic!("{predicate}: expected a refusal by the engine, got {other:?}"),
        }
    }
}
