//! A subscription is the rows of one table that satisfy one WHERE clause,
//! delivered as they change. Every other part of a `SELECT` asks a question
//! about rows the change event does not carry, and subql used to accept those
//! statements and then answer the reduced query instead, twice over: delta
//! maintenance ignored the clause while the generated seed SQL kept it, so the
//! seed and the live stream answered different questions.
//!
//! These tests pin the refusal, at the surface a caller registers through.
//! Each refused clause is a future capture: the re-execution wrapper triggers
//! on `RegisterError::UnsupportedSql`, so a clause the core engine accepts is
//! a clause no tier above it can ever serve.

#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{DefaultIds, RegisterError, Registered, SubscriptionEngine, SubscriptionRequest, Tier};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, status TEXT, amount INT); \
     CREATE TABLE m (id INT PRIMARY KEY, t_id INT, owner TEXT); \
     CREATE TABLE g (id INT PRIMARY KEY, status TEXT, amount INT, price DOUBLE PRECISION, \
     paid NUMERIC, doc JSON, at TIMESTAMP);";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;
type Wrapper = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn engine() -> Engine {
    let db = crate::common::catalog(DDL);
    SubscriptionEngine::new(db)
}

/// Register `sql` and return why it is not served in process, failing loudly
/// on anything else. A clause outside the served shape is not turned away any
/// more: it lands on a tier that re-reads the caller's own statement, which
/// honours the clause the in-process evaluator would have dropped.
fn refusal(sql: &str) -> String {
    match engine().register(SubscriptionRequest::new(1u64, sql)) {
        Ok(Registered {
            tier: Tier::InProcess(served),
            ..
        }) => panic!("{sql} should not be served in process, got {served:?}"),
        Ok(registered) => registered
            .not_served_because
            .map(|reason| reason.to_string())
            .expect("a tier that needs a read says why"),
        Err(RegisterError::UnsupportedSql(message)) => message,
        Err(other) => panic!("{sql} should land on a read tier, got {other:?}"),
    }
}

/// The refusal names the clause the caller wrote, so the message is actionable
/// without reading subql's source.
fn refused_naming(sql: &str, clause: &str) {
    let message = refusal(sql);
    assert!(
        message.contains(clause),
        "the refusal of {sql} should name {clause}, got {message:?}"
    );
}

/// Only the shape the fold can maintain is served. Everything else is a
/// question about rows the fold does not hold, so it is refused here and
/// re-read by the tier above.
#[test]
fn a_grouped_shape_the_fold_cannot_maintain_is_refused() {
    // Grouped by an expression rather than a bare column: the changed row
    // cannot name its own group without evaluating it.
    refusal("SELECT lower(status), COUNT(*) FROM g GROUP BY lower(status)");
    // `GROUP BY ALL` names its groups by position in the projection.
    refusal("SELECT status, COUNT(*) FROM g GROUP BY ALL");
    // Projects a column that is not grouped by.
    refusal("SELECT amount, COUNT(*) FROM g GROUP BY status");
    // Groups by a column the projection does not carry, so a delivered value
    // could not be attributed to anything the caller asked for.
    refusal("SELECT COUNT(*) FROM g GROUP BY status");
    // Two aggregates: the fold maintains one accumulator per group.
    refusal("SELECT status, COUNT(*), SUM(amount) FROM g GROUP BY status");
    // An aggregate outside the accumulable family.
    refusal("SELECT status, MIN(amount) FROM g GROUP BY status");
}

/// `q.*` is `*` when `q` names the one table the statement reads: its
/// alias when it has one, its name otherwise. Served in process, and
/// notified exactly as `*` is.
#[test]
fn a_wildcard_qualified_by_the_table_is_served_as_the_wildcard() {
    for sql in [
        "SELECT t.* FROM t WHERE amount > 3",
        "SELECT public.t.* FROM t WHERE amount > 3",
        "SELECT x.* FROM t x WHERE amount > 3",
        "SELECT X.* FROM t AS x WHERE amount > 3",
    ] {
        let mut engine = engine();
        let registered = engine
            .register(SubscriptionRequest::new(1u64, sql))
            .unwrap_or_else(|error| panic!("{sql} should register, got {error:?}"));
        assert!(
            matches!(registered.tier, Tier::InProcess(_)),
            "{sql} should be served in process, got {:?}",
            registered.not_served_because
        );
        engine
            .register(SubscriptionRequest::new(
                2u64,
                "SELECT * FROM t WHERE amount > 3",
            ))
            .unwrap();
        let table = subql::catalog_helpers::table_id::<Postgres>(&crate::common::catalog(DDL), "t")
            .unwrap();
        let row = |amount: i64| vec![Value::Int(1), Value::String("a".into()), Value::Int(amount)];
        let inserted = engine.consumers(&TestEvent::insert(table, row(5))).unwrap();
        assert_eq!(
            inserted.inserted(),
            [1, 2],
            "{sql} insert is notified as `*` is"
        );
        let updated = engine
            .consumers(&TestEvent::update(table, row(5), row(6)))
            .unwrap();
        assert_eq!(
            updated.updated(),
            [1, 2],
            "{sql} update is notified as `*` is"
        );
        let deleted = engine.consumers(&TestEvent::delete(table, row(6))).unwrap();
        assert_eq!(
            deleted.deleted(),
            [1, 2],
            "{sql} delete is notified as `*` is"
        );
    }
    // An alias hides the table's name, and another table is not read at all.
    refused_naming("SELECT t.* FROM t x WHERE amount > 3", "Qualified wildcard");
    refused_naming("SELECT m.* FROM t WHERE amount > 3", "Qualified wildcard");
    refused_naming(
        "SELECT nope.* FROM t WHERE amount > 3",
        "Qualified wildcard",
    );

    // Unaliased, the written name qualifies even where the search path cannot
    // resolve it to the table.
    let db = crate::common::catalog_in(
        "CREATE SCHEMA s; CREATE TABLE s.u (id INT PRIMARY KEY, amount INT);",
        &["s"],
    );
    let registered = Engine::new(db)
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT u.* FROM s.u WHERE amount > 3",
        ))
        .unwrap();
    assert!(
        matches!(registered.tier, Tier::InProcess(_)),
        "{:?}",
        registered.not_served_because
    );
}

/// `ORDER BY` without a window is the one clause that does not change which
/// rows the answer contains: it changes only the sequence they arrive in. It
/// is served as an ordinary row subscription now, the in-process evaluator
/// matching the same rows while a caller applies the ordering to its own
/// snapshot. `LIMIT`/`OFFSET`, which do change membership, stay refused.
#[test]
fn ordering_alone_is_served_but_a_window_is_refused() {
    for sql in [
        "SELECT * FROM t ORDER BY id",
        "SELECT * FROM t ORDER BY status DESC, id",
    ] {
        let result = engine().register(SubscriptionRequest::new(1u64, sql));
        assert!(
            matches!(
                result,
                Ok(Registered {
                    tier: Tier::InProcess(_),
                    ..
                })
            ),
            "{sql} should be served in process, got {result:?}"
        );
    }
    refused_naming("SELECT * FROM t ORDER BY id LIMIT 3", "LIMIT");
    refused_naming("SELECT * FROM t ORDER BY id OFFSET 5", "OFFSET");
}

/// `IN` and `BETWEEN` type their literals by the column the tested side reads,
/// through arithmetic as `=` does, so `amount + 1 IN (5, 6)` is served and
/// answers as the engine does. A tested side reading no column, or a condition
/// where a value is read, is routed rather than refused as a bad literal.
#[test]
fn an_expression_tested_by_in_or_between_is_served_or_routed() {
    let selects = |predicate: &str, amount: i64| {
        let mut engine = engine();
        let table = subql::catalog_helpers::table_id::<Postgres>(&crate::common::catalog(DDL), "t")
            .unwrap();
        let registered = engine
            .register(SubscriptionRequest::new(
                1u64,
                format!("SELECT * FROM t WHERE {predicate}"),
            ))
            .unwrap_or_else(|error| panic!("{predicate} registers, got {error:?}"));
        assert!(
            matches!(registered.tier, Tier::InProcess(_)),
            "{predicate}: {:?}",
            registered.not_served_because
        );
        let row = vec![Value::Int(1), Value::String("a".into()), Value::Int(amount)];
        !engine
            .consumers(&TestEvent::insert(table, row))
            .unwrap()
            .inserted()
            .is_empty()
    };
    assert!(selects("amount + 1 IN (5, 6)", 4));
    assert!(!selects("amount + 1 IN (5, 6)", 7));
    assert!(selects("amount * 2 BETWEEN 7 AND 9", 4));
    assert!(!selects("amount * 2 BETWEEN 7 AND 9", 5));
    assert!(selects("amount + 1 NOT IN (5, 6)", 7));
    for predicate in [
        "1 + 1 IN (2, 3)",
        "1 + 1 BETWEEN 1 AND 3",
        "(amount = 1) IN (true)",
        "(amount = 1) BETWEEN false AND true",
    ] {
        let _ = refusal(&format!("SELECT * FROM t WHERE {predicate}"));
    }
    for predicate in [
        "amount BETWEEN (amount = 1) AND 3",
        "(status = 'a') LIKE 't%'",
    ] {
        let reason = crate::common::refused_by_postgres::<Pg18>(
            DDL,
            &format!("SELECT * FROM t WHERE {predicate}"),
        );
        assert!(reason.contains("42883"), "{predicate}: {reason}");
    }
}

/// `IN` asks the question `=` asks of each item, so a column whose collation
/// `=` leaves to the database leaves `IN` there too, however it is wrapped.
/// It used to compare bytes: under a case-insensitive collation
/// `folded IN ('a')` missed a stored `'A'` that the database selects.
#[test]
fn in_is_classified_as_equality_is() {
    const COLLATED: &str = "CREATE COLLATION locale_order (provider = icu, locale = 'en-US');
                            CREATE COLLATION ci (provider = icu, \
                            locale = 'und-u-ks-level2', deterministic = false); \
                            CREATE TABLE t (id INT PRIMARY KEY, label TEXT COLLATE locale_order, \
                            strict TEXT COLLATE \"C\", folded TEXT COLLATE \"ci\")";
    for (column, expected) in [("label", true), ("strict", true), ("folded", false)] {
        for predicate in [
            format!("{column} = 'a'"),
            format!("{column} IN ('a', 'b')"),
            format!("{column} NOT IN ('a', 'b')"),
            format!("({column}) IN ('a', 'b')"),
            format!("COALESCE({column}, 'x') IN ('a', 'b')"),
            format!("({column}) = 'a'"),
            format!("({column}) IS NOT DISTINCT FROM 'a'"),
            format!("{column} LIKE 'a%'"),
            format!("({column}) LIKE 'a%'"),
        ] {
            let registered = crate::common::semantics::register::<Pg18>(
                COLLATED,
                &format!("SELECT * FROM t WHERE {predicate}"),
            );
            assert_eq!(registered.served().is_some(), expected, "{predicate}");
        }
        for predicate in [
            format!("{column} < 'b'"),
            format!("({column}) < 'b'"),
            format!("({column}) BETWEEN 'a' AND 'b'"),
        ] {
            let registered = crate::common::semantics::register::<Pg18>(
                COLLATED,
                &format!("SELECT * FROM t WHERE {predicate}"),
            );
            assert_eq!(
                registered.served().is_some(),
                column == "strict",
                "{predicate}"
            );
        }
        if expected {
            for (text, matches) in [("a", true), ("A", false)] {
                assert_eq!(
                    crate::common::semantics::notifies::<Pg18>(
                        COLLATED,
                        "t",
                        &format!("SELECT * FROM t WHERE {column} = 'a'"),
                        vec![
                            Value::Int(1),
                            Value::String(text.into()),
                            Value::String(text.into()),
                            Value::String(text.into())
                        ],
                    ),
                    matches,
                );
            }
        }
    }
}

/// A grouped aggregate's seed keeps the grouping and projects the group
/// columns ahead of the components, one row per group.
///
/// This is the half that made the clause a defect before it was served: the
/// seed SQL kept the `GROUP BY` while the maintenance ignored it, so the two
/// answered different questions. They agree now only because the seed says
/// which group each row is, and `group_columns` is how a caller knows where
/// the group values stop and the components begin.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn a_grouped_aggregate_seeds_one_row_per_group() {
    use diesel::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct CountSeed {
        #[diesel(sql_type = diesel::sql_types::Text)]
        c0: String,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        c1: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        c2: i64,
    }
    #[derive(diesel::QueryableByName)]
    struct SumSeed {
        #[diesel(sql_type = diesel::sql_types::Text)]
        c0: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        c1: i32,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        c2: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        c3: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        c4: i64,
    }
    let database = crate::common::pg_database();
    database.apply(DDL);
    database
        .apply("INSERT INTO g (id, status, amount) VALUES (1, 'a', 5), (2, 'a', 7), (3, 'b', 9)");
    let catalog = database.read();
    let table = subql::catalog_helpers::table_id::<Postgres>(&catalog, "g").unwrap();
    let mut engine = Engine::new(catalog);
    let mut connection = database.connect();
    for (consumer, statement, groups) in [
        (
            1u64,
            "SELECT status, COUNT(*) FROM g WHERE amount > 3 GROUP BY status",
            1,
        ),
        (
            2u64,
            "SELECT id, status, SUM(amount) FROM g GROUP BY status, id",
            2,
        ),
    ] {
        let report = engine
            .register(SubscriptionRequest::new(consumer, statement))
            .unwrap();
        let bootstrap = report
            .served()
            .unwrap()
            .aggregate_bootstrap
            .as_ref()
            .unwrap();
        assert_eq!(bootstrap.group_columns, groups);
        // Execute the generated bootstrap SQL through its declared result columns.
        let mut rows: Vec<Vec<Value<Postgres>>> = if groups == 1 {
            diesel::sql_query(bootstrap.query.sql())
                .load::<CountSeed>(&mut connection)
                .unwrap()
                .into_iter()
                .map(|seed| {
                    vec![
                        Value::String(seed.c0),
                        Value::Int(seed.c1),
                        Value::Int(seed.c2),
                    ]
                })
                .collect()
        } else {
            diesel::sql_query(bootstrap.query.sql())
                .load::<SumSeed>(&mut connection)
                .unwrap()
                .into_iter()
                .map(|seed| {
                    vec![
                        Value::String(seed.c0),
                        Value::Int(seed.c1.into()),
                        Value::Int(seed.c2),
                        Value::Int(seed.c3),
                        Value::Int(seed.c4),
                    ]
                })
                .collect()
        };
        rows.sort_by_key(|row| format!("{row:?}"));
        let expected = if groups == 1 {
            vec![
                vec![Value::String("a".into()), Value::Int(2), Value::Int(2)],
                vec![Value::String("b".into()), Value::Int(1), Value::Int(1)],
            ]
        } else {
            [("a", 1, 5), ("a", 2, 7), ("b", 3, 9)]
                .map(|(status, identifier, amount)| {
                    vec![
                        Value::String(status.into()),
                        Value::Int(identifier),
                        Value::Int(amount),
                        Value::Int(1),
                        Value::Int(1),
                    ]
                })
                .to_vec()
        };
        assert_eq!(rows, expected);
        subql::Install::install(
            &mut engine,
            report.subscription_id,
            subql::AggregateSeedInstall { rows, fence: None },
        )
        .unwrap();
    }
    let updates = engine
        .aggregate_updates(&TestEvent::insert(
            table,
            vec![
                Value::Int(4),
                Value::String("a".into()),
                Value::Int(11),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ))
        .unwrap();
    assert_eq!(updates.len(), 2);
    for update in updates {
        let expected = if update.consumer == 1 {
            subql::AggValue::CountStar(3)
        } else {
            subql::AggValue::Sum(Some(subql::NumericValue::Integer(11)))
        };
        assert_eq!(
            update.change,
            subql::AggregateValueChange::Set(subql::AggregateResultValue::Folded(expected))
        );
    }
}

/// A dropped clause must never ride a *scalar* re-execution. That would make
/// the re-run answer a different query than the one being read: `GROUP BY`
/// returns one row per group where a scalar read takes one value.
///
/// These statements are captured rather than refused now, because the
/// whole-re-read tier re-runs them verbatim and delivers every row they ask
/// for, which is correct rather than silently wrong. The invariant this pins is
/// therefore about which tier they land in, not about being rejected: the core
/// engine still refuses them, and the wrapper never treats them as scalars.
#[test]
fn a_dropped_clause_never_rides_a_scalar_reexecution() {
    for sql in [
        "SELECT MIN(amount) FROM t GROUP BY status",
        "SELECT MAX(amount) FROM t HAVING COUNT(*) > 1",
        "SELECT MIN(amount) FROM t LIMIT 1",
    ] {
        let db = crate::common::catalog(DDL);
        let mut wrapper: Wrapper = SubscriptionEngine::new(db);
        match wrapper.register(SubscriptionRequest::new(1u64, sql)) {
            Ok(Registered {
                tier: Tier::WholeRows { query, .. },
                ..
            }) => {
                assert_eq!(
                    query.sql(),
                    sql,
                    "the tier re-reads the statement as written"
                );
            }
            other => panic!("{sql} should be captured for a whole re-read, got {other:?}"),
        }
    }
}

/// The nested query of a membership subquery is bounded by the same rule as
/// the outer statement, stated in one place so the two cannot drift. A `LIMIT`
/// there really does change which rows the subscription delivers, and the
/// refusal is the statement's, not the term planner's, so it reports as
/// unsupported SQL in every build.
#[test]
fn a_clause_inside_a_membership_subquery_is_refused() {
    refused_naming(
        "SELECT * FROM t WHERE id IN (SELECT t_id FROM m LIMIT 1)",
        "LIMIT",
    );
    refused_naming(
        "SELECT * FROM t WHERE id IN (SELECT t_id FROM m GROUP BY t_id)",
        "GROUP BY",
    );
    refused_naming(
        "SELECT * FROM t WHERE id IN (SELECT DISTINCT t_id FROM m)",
        "DISTINCT",
    );
    refused_naming(
        "SELECT * FROM t WHERE id IN (SELECT t_id FROM m HAVING COUNT(*) > 1)",
        "HAVING",
    );
}
