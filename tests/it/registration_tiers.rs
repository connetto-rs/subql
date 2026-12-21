//! One registration answer: every shape reports its identity and its tier the
//! same way, whichever tier maintains it.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres};
use subql::testing::TestEvent;
use subql::{
    DefaultIds, QueryProjection, SubscriptionEngine, SubscriptionId, SubscriptionRequest, Tier,
};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);\
                   CREATE TABLE managers (id INT PRIMARY KEY);";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn engine() -> Engine {
    let catalog = crate::common::catalog(DDL);
    SubscriptionEngine::new(catalog)
}

/// Register `sql` and report what came back.
fn register(engine: &mut Engine, consumer: u64, sql: &str) -> (SubscriptionId, Tier) {
    let registered = engine
        .register(SubscriptionRequest::new(consumer, sql))
        .unwrap_or_else(|e| panic!("`{sql}` should register, got {e:?}"));
    (registered.subscription_id, registered.tier)
}

/// One statement per tier, and each names its own tier.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn every_shape_reports_the_tier_that_maintains_it() {
    #[derive(diesel::QueryableByName)]
    struct Key {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        id: i32,
    }
    use diesel::RunQueryDsl as _;
    let database = crate::common::pg_database();
    database.apply(DDL);
    database.apply("INSERT INTO orders VALUES (1, 7.0, 'paid'), (2, 2.0, 'void'); INSERT INTO managers VALUES (1);");
    let mut engine: Engine = SubscriptionEngine::new(database.read());

    let (_, rows) = register(&mut engine, 1, "SELECT * FROM orders WHERE status = 'paid'");
    match rows {
        Tier::InProcess(served) => assert_eq!(
            served.projection,
            QueryProjection::Rows,
            "a plain filter is matched in process, row by row"
        ),
        other => panic!("expected an in-process match, got {other:?}"),
    }

    let (_, fold) = register(&mut engine, 2, "SELECT COUNT(*) FROM orders");
    match fold {
        Tier::InProcess(served) => assert!(
            served.aggregate_bootstrap.is_some(),
            "a fold the engine maintains reports the query that seeds it"
        ),
        other => panic!("expected an in-process fold, got {other:?}"),
    }

    let (_, scalar) = register(&mut engine, 3, "SELECT MIN(price) FROM orders");
    match scalar {
        Tier::Scalar { column_kind, .. } => assert_eq!(
            column_kind,
            subql::backend::ScalarFamily::Float,
            "the extreme is re-read and decoded as its column's kind"
        ),
        other => panic!("expected a scalar re-read, got {other:?}"),
    }

    let (_, grouped) = register(
        &mut engine,
        6,
        "SELECT status, MIN(price) FROM orders GROUP BY status",
    );
    match grouped {
        Tier::GroupedScalar { bootstrap } => assert_eq!(
            bootstrap.group_columns, 1,
            "a grouped extreme seeds one row per group and re-reads one group at a time"
        ),
        other => panic!("expected a grouped scalar re-read, got {other:?}"),
    }

    let (_, keyed) = register(
        &mut engine,
        4,
        "SELECT * FROM orders WHERE lower(status) = 'paid'",
    );
    match keyed {
        Tier::KeyedRows { table_id, .. } => assert_eq!(
            table_id,
            subql::catalog_helpers::table_id::<Postgres>(engine.database(), "orders")
                .expect("orders resolves"),
            "a keyed re-read reads exactly one table"
        ),
        other => panic!("expected a keyed re-read, got {other:?}"),
    }

    let (_, whole) = register(
        &mut engine,
        5,
        "SELECT * FROM orders WHERE lower(status) = 'paid' \
         AND id IN (SELECT id FROM managers)",
    );
    match whole {
        Tier::WholeRows { tables, .. } => assert_eq!(
            tables.len(),
            2,
            "a whole re-read is triggered by every table it reads"
        ),
        other => panic!("expected a whole re-read, got {other:?}"),
    }

    for (consumer, sql) in [
        (
            7,
            "SELECT id FROM orders WHERE status = $1 UNION SELECT id FROM managers",
        ),
        (
            8,
            "SELECT * FROM (SELECT id FROM orders WHERE status = $1) AS chosen",
        ),
    ] {
        let registered = engine
            .register(
                SubscriptionRequest::new(consumer, sql)
                    .binds(vec![subql::backend::Value::String("paid".into())]),
            )
            .expect("the bound shape registers");
        let Tier::WholeRows { query, .. } = registered.tier else {
            panic!("a set or derived table needs a whole read");
        };
        assert_eq!(
            query.binds(),
            &[subql::backend::Value::String("paid".into())]
        );
        // The query under test is generated SQL.
        let rows: Vec<Key> = diesel::sql_query(query.sql())
            .bind::<diesel::sql_types::Text, _>("paid")
            .load(&mut database.connect())
            .expect("the generated read executes");
        assert_eq!(rows.into_iter().map(|row| row.id).collect::<Vec<_>>(), [1]);
    }
}

/// The identity is one field on the answer, whatever the tier, and no two
/// registrations share it.
#[test]
fn every_tier_draws_its_identity_from_one_counter() {
    let mut engine = engine();
    let ids: Vec<SubscriptionId> = [
        "SELECT * FROM orders WHERE status = 'paid'",
        "SELECT COUNT(*) FROM orders",
        "SELECT MIN(price) FROM orders",
        "SELECT status, MIN(price) FROM orders GROUP BY status",
        "SELECT * FROM orders WHERE lower(status) = 'paid'",
        "SELECT * FROM orders WHERE lower(status) = 'paid' AND id IN (SELECT id FROM managers)",
    ]
    .iter()
    .enumerate()
    .map(|(i, sql)| register(&mut engine, i as u64 + 1, sql).0)
    .collect();

    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        ids.len(),
        "six registrations, six identities, got {ids:?}"
    );
}

/// A cause a caller can branch on, rather than prose it must parse.
#[test]
fn not_served_because_carries_structured_operands() {
    {
        let catalog = crate::common::catalog(DDL);
        let orders = subql::catalog_helpers::table_id::<Postgres>(&catalog, "orders")
            .expect("orders is known");
        let status = subql::catalog_helpers::column_id::<Postgres>(&catalog, orders, "status")
            .expect("status column");
        let mut engine: Engine = SubscriptionEngine::new(catalog);
        let registered = engine
            .register(SubscriptionRequest::new(
                1u64,
                "SELECT SUM(status) FROM orders WHERE id > 0",
            ))
            .expect("the aggregate registers on a read tier");

        let reason = registered
            .not_served_because
            .as_ref()
            .expect("a read tier reports why it is not served in process");
        assert_eq!(
            reason,
            &subql::NotServed::UnfoldableAggregate {
                column: status,
                kind: subql::backend::ScalarFamily::String.into(),
                function: "SUM".to_string(),
            },
            "the cause names its column and that column's kind"
        );
        assert_eq!(
            reason.to_string(),
            format!(
                "SUM requires a numeric column (Int, Float, or Decimal), \
                 but column {status} has type String"
            ),
            "Display keeps rendering the sentence callers log today"
        );
    }

    {
        let catalog = crate::common::catalog(
            "CREATE TABLE guarded (id INT PRIMARY KEY, amount INT);\
             ALTER TABLE guarded ENABLE ROW LEVEL SECURITY;",
        );
        let table = subql::catalog_helpers::table_id::<Postgres>(&catalog, "guarded")
            .expect("guarded is known");

        let mut engine: Engine = SubscriptionEngine::new(catalog);
        let registered = engine
            .register(
                SubscriptionRequest::new(1u64, "SELECT SUM(amount) FROM guarded WHERE id > 0")
                    .database_reads_per_consumer(),
            )
            .expect("a per-consumer read registers");

        assert_eq!(
            registered.not_served_because,
            Some(subql::NotServed::RowSecurityNeedsPerConsumerRead { table }),
            "the engine routes on this cause, so it must be typed"
        );

        assert!(
            matches!(&registered.tier, Tier::WholeRows { tables, .. } if tables == &vec![table]),
            "the row-security cause routes to a whole-rows read, got {:?}",
            registered.tier
        );
    }

    {
        let mut engine = engine();
        let registered = engine
            .register(SubscriptionRequest::new(
                1u64,
                "SELECT MIN(price) FROM orders WHERE id > 0",
            ))
            .expect("the aggregate registers on a read tier");
        let reason = registered
            .not_served_because
            .as_ref()
            .expect("a read tier reports a reason");
        assert!(
            matches!(reason, subql::NotServed::UnsupportedSql(_)),
            "an unsupported form carries its prose, got {reason:?}"
        );
        assert!(
            reason.to_string().contains("MIN"),
            "the prose still names the function, got {reason}"
        );
    }
}
