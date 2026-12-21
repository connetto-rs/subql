//! A membership whose linking key spans two columns, spelled as the bounded
//! `EXISTS`, end to end: the subscriber states value pairs, a changed row is
//! matched on the pair rather than on each column alone, and changed
//! membership rows move the pair set.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId, UnansweredCell,
};

// `docs` is keyed on (tenant_id, id) together: upstream serves a multi-pair
// membership exactly when the pairs cover the filtered table's composite key,
// since that is what lets one share row name one document.
const DDL: &str = "CREATE TABLE tenants(id INTEGER PRIMARY KEY);
     CREATE TABLE shares(tenant_id INTEGER NOT NULL, doc_id INTEGER NOT NULL, viewer TEXT NOT NULL, PRIMARY KEY(tenant_id, doc_id, viewer));
     CREATE TABLE docs(tenant_id INTEGER NOT NULL, id INTEGER NOT NULL, title TEXT, PRIMARY KEY(tenant_id, id));";

/// The filter under test: a document is shared with the caller under its
/// tenant, and the share names the document by (tenant, document) together.
const TERM: &str = "SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM shares s \
     WHERE s.tenant_id = docs.tenant_id AND s.doc_id = docs.id \
       AND s.viewer = current_setting('app.user_id', true))";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn engine() -> (Engine, TableId, TableId) {
    let db = crate::common::deployment_catalog(DDL);
    let docs = catalog_helpers::table_id::<Postgres>(&db, "docs").expect("docs is in the catalog");
    let shares =
        catalog_helpers::table_id::<Postgres>(&db, "shares").expect("shares is in the catalog");
    let engine = SubscriptionEngine::new(db)
        .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
    (engine, docs, shares)
}

/// One subscription for `consumer`, filtering for `user`, stating the
/// (tenant, document) pairs shared with it today.
fn subscribe(
    consumer: u64,
    user: &str,
    pairs: &[(i64, i64)],
) -> SubscriptionRequest<DefaultIds, Pg18> {
    SubscriptionRequest::new(consumer, TERM)
        .subscriber(Value::String(user.into()))
        .term_values(
            vec!["tenant_id", "id"],
            pairs
                .iter()
                .map(|&(tenant, document)| {
                    (
                        vec![Value::String(user.into())],
                        vec![Value::Int(tenant), Value::Int(document)],
                    )
                })
                .collect(),
        )
}

/// A `docs` row: `(tenant_id, id, title)`.
fn doc(id: i64, tenant: i64) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(tenant),
        Value::Int(id),
        Value::String("d".into()),
    ]
}

/// A `shares` row: `(tenant_id, doc_id, viewer)`.
fn share(tenant: i64, document: i64, viewer: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(tenant),
        Value::Int(document),
        Value::String(viewer.into()),
    ]
}

/// A missing cell beside a NULL one cannot change the term's answer, so it is reported only when no NULL decides the term.
#[test]
fn a_missing_cell_beside_a_null_one_is_not_unanswered() {
    let (mut engine, docs, _) = engine();
    let sql = format!("{TERM} OR title = 'x'");
    let registered = engine
        .register(
            SubscriptionRequest::new(1u64, sql.as_str())
                .subscriber(Value::String("alice".into()))
                .term_values(
                    vec!["tenant_id", "id"],
                    vec![(
                        vec![Value::String("alice".into())],
                        vec![Value::Int(1), Value::Int(5)],
                    )],
                ),
        )
        .unwrap();

    let decided = TestEvent::insert(docs, vec![Value::Null, Value::Missing, Value::Null]);
    let whole = engine.consumers(&decided).unwrap();
    assert_eq!(whole.inserted(), &[] as &[u64]);
    assert_eq!(whole.unanswered(), []);
    assert_eq!(
        engine.matches_consumer(&decided, 1).unwrap().unanswered(),
        []
    );

    let undecided = engine
        .consumers(&TestEvent::insert(
            docs,
            vec![Value::Int(1), Value::Missing, Value::Null],
        ))
        .unwrap();
    assert_eq!(
        undecided.unanswered(),
        [UnansweredCell {
            subscription_id: registered.subscription_id,
            consumer_id: 1,
            column: 1
        }]
    );
}

/// An updated membership row reports both halves of the move.
#[test]
fn an_updated_membership_row_reports_both_halves() {
    let (mut engine, docs, shares) = engine();
    engine.register(subscribe(1, "alice", &[(1, 5)])).unwrap();

    let moved = TestEvent::update(shares, share(1, 5, "alice"), share(2, 9, "alice"))
        .with_changed_columns([0u16, 1u16]);
    let notifs = engine.consumers(&moved).unwrap();
    let mut narrowings: Vec<(Vec<Value<Postgres>>, bool)> = notifs
        .narrowings()
        .iter()
        .map(|n| (n.values.clone(), n.entered))
        .collect();
    narrowings.sort_by_key(|(_, entered)| *entered);
    assert_eq!(
        narrowings,
        vec![
            (vec![Value::Int(1), Value::Int(5)], false),
            (vec![Value::Int(2), Value::Int(9)], true),
        ]
    );
    assert_eq!(
        engine
            .consumers(&TestEvent::insert(docs, doc(5, 1)))
            .unwrap()
            .inserted(),
        [0_u64; 0]
    );
    assert_eq!(
        engine
            .consumers(&TestEvent::insert(docs, doc(9, 2)))
            .unwrap()
            .inserted(),
        &[1]
    );
    let inserted = engine
        .consumers(&TestEvent::insert(shares, share(3, 10, "alice")))
        .unwrap();
    assert_eq!(
        inserted.narrowings()[0].values,
        vec![Value::Int(3), Value::Int(10)]
    );
    assert!(inserted.narrowings()[0].entered);
    let deleted = engine
        .consumers(&TestEvent::delete(shares, share(3, 10, "alice")))
        .unwrap();
    assert_eq!(
        deleted.narrowings()[0].values,
        vec![Value::Int(3), Value::Int(10)]
    );
    assert!(!deleted.narrowings()[0].entered);
    engine.consumers(&TestEvent::truncate(shares)).unwrap();
    assert_eq!(
        engine
            .consumers(&TestEvent::insert(docs, doc(9, 2)))
            .unwrap()
            .inserted(),
        [0_u64; 0]
    );
    engine
        .register(
            SubscriptionRequest::new(
                2,
                TERM.replace(
                    "s.viewer = current_setting('app.user_id', true)",
                    "s.viewer = ANY(string_to_array(current_setting('app.subjects', true), ','))",
                ),
            )
            .subjects([Value::String("bob".into())])
            .term_values(
                vec!["tenant_id", "id"],
                vec![(
                    vec![Value::String("bob".into())],
                    vec![Value::Int(4), Value::Int(11)],
                )],
            ),
        )
        .unwrap();
    assert_eq!(
        engine
            .consumers(&TestEvent::insert(docs, doc(11, 4)))
            .unwrap()
            .inserted(),
        &[2]
    );
}

/// `describe_terms` names both pairs, in the filter's order, and hands over a
/// runnable seed read projecting the membership columns in the same order.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn describe_terms_names_both_pairs_and_the_seed_read() {
    use diesel::connection::SimpleConnection;
    use diesel::{ExpressionMethods as _, RunQueryDsl as _};
    diesel::table! {
        shares (tenant_id, doc_id, viewer) {
            tenant_id -> Integer,
            doc_id -> Integer,
            viewer -> Text,
        }
    }
    #[derive(Debug, PartialEq, diesel::QueryableByName)]
    struct Grant {
        #[diesel(sql_type = diesel::sql_types::Text)]
        viewer: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        tenant_id: i32,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        doc_id: i32,
    }
    let database = crate::common::pg_database();
    database.apply(&format!("{} {DDL}", deployment::ROLES));
    let mut connection = database.connect();
    diesel::insert_into(shares::table)
        .values(&[
            (
                shares::tenant_id.eq(1),
                shares::doc_id.eq(5),
                shares::viewer.eq("alice"),
            ),
            (
                shares::tenant_id.eq(2),
                shares::doc_id.eq(9),
                shares::viewer.eq("bob"),
            ),
        ])
        .execute(&mut connection)
        .unwrap();
    connection
        .batch_execute("SET app.user_id = 'alice'")
        .unwrap();
    let mut engine: Engine = SubscriptionEngine::new(database.read())
        .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
    let described = engine
        .describe_terms(&SubscriptionRequest::new(1u64, TERM))
        .expect("the composite term is describable");
    let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
        panic!("one membership subquery, got {described:?}");
    };
    assert_eq!(term.member_table.name, "shares");
    assert_eq!(term.member_subjects[0].column, "viewer");
    assert_eq!(term.member_subjects[0].kind, ScalarFamily::String);
    let pairs: Vec<(&str, &str)> = term
        .pairs
        .iter()
        .map(|pair| (pair.column.as_str(), pair.member_key.as_str()))
        .collect();
    assert_eq!(
        pairs,
        vec![("tenant_id", "tenant_id"), ("id", "doc_id")],
        "compared and membership columns pair up in written order"
    );
    assert!(
        term.pairs.iter().all(|pair| pair.kind == ScalarFamily::Int),
        "both pairs decode as integers"
    );
    assert_eq!(
        term.seed_sql,
        "SELECT s.viewer, s.tenant_id, s.doc_id FROM shares s \
         WHERE s.viewer = current_setting('app.user_id', true)",
        "the seed projects the granting subject, then the membership columns in pair order"
    );
    // The term compiler supplies this query at runtime.
    let grants = diesel::sql_query(&term.seed_sql)
        .load::<Grant>(&mut connection)
        .unwrap();
    assert_eq!(
        grants,
        vec![Grant {
            viewer: "alice".into(),
            tenant_id: 1,
            doc_id: 5
        }]
    );
    for statement in [
        TERM.replace("EXISTS", "NOT EXISTS"),
        format!(
            "{} IS NOT TRUE",
            TERM.replace("WHERE EXISTS", "WHERE (EXISTS")
        ) + ")",
        "SELECT * FROM docs WHERE (tenant_id, id) IN (SELECT tenant_id, doc_id FROM shares)".into(),
    ] {
        assert!(engine
            .describe_terms(&SubscriptionRequest::new(1, statement))
            .is_err());
    }
    for (columns, values) in [
        (vec!["tenant_id", "id"], vec![Value::Int(1)]),
        (vec!["tenant_id"], vec![Value::Int(1)]),
    ] {
        assert!(engine
            .register(
                SubscriptionRequest::new(1, TERM)
                    .subscriber(Value::String("alice".into()))
                    .term_values(columns, vec![(vec![Value::String("alice".into())], values)])
            )
            .is_err());
    }
}

mod refusals {
    use super::*;

    /// The filter may write its pairs in any order. The membership row is read by
    /// the written pairing, whatever order the member table declares its key in.
    #[test]
    fn a_reversed_pair_order_still_pairs_by_name() {
        const REVERSED: &str = "SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM shares s \
             WHERE s.doc_id = docs.id AND s.tenant_id = docs.tenant_id \
               AND s.viewer = current_setting('app.user_id', true))";
        let (mut engine, docs, shares) = engine();
        engine
            .register(
                SubscriptionRequest::new(1u64, REVERSED)
                    .subscriber(Value::String("alice".into()))
                    .term_values(
                        vec!["id", "tenant_id"],
                        vec![(
                            vec![Value::String("alice".into())],
                            vec![Value::Int(5), Value::Int(1)],
                        )],
                    ),
            )
            .unwrap();

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(5, 1)))
            .unwrap();
        assert_eq!(
            notifs.inserted(),
            &[1],
            "document 5 under tenant 1 is stated"
        );
        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(1, 5)))
            .unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "document 1 under tenant 5 crosses the pair"
        );

        engine
            .register(
                SubscriptionRequest::new(2, REVERSED)
                    .subscriber(Value::String("bob".into()))
                    .term_values(
                        vec!["tenant_id", "id"],
                        vec![(
                            vec![Value::String("bob".into())],
                            vec![Value::Int(1), Value::Int(7)],
                        )],
                    ),
            )
            .unwrap();
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(7, 1)))
                .unwrap()
                .inserted(),
            &[2]
        );
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(7, 7)))
                .unwrap()
                .inserted(),
            [0_u64; 0]
        );
        let granted = TestEvent::insert(shares, share(1, 6, "alice"));
        let narrowings = engine.consumers(&granted).unwrap();
        assert_eq!(
            narrowings.narrowings()[0].values,
            vec![Value::Int(6), Value::Int(1)],
            "the narrowing follows the filter's own order, document first"
        );
        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(6, 1)))
            .unwrap();
        assert_eq!(
            notifs.inserted(),
            &[1],
            "the share row was read by the written pairing"
        );
    }
}

/// The tuple-IN spelling pairs its columns as the EXISTS spelling does, so a
/// share moves the pair it names and no other.
#[test]
fn a_row_value_in_pairs_its_columns_as_exists_does() {
    let (mut engine, docs, shares) = engine();
    let tuple_in = "SELECT * FROM docs WHERE (tenant_id, id) IN \
         (SELECT tenant_id, doc_id FROM shares WHERE viewer = current_setting('app.user_id', true))";
    engine
        .register(
            SubscriptionRequest::new(1u64, tuple_in)
                .subscriber(Value::String("alice".into()))
                .term_values(
                    vec!["tenant_id", "id"],
                    vec![(
                        vec![Value::String("alice".into())],
                        vec![Value::Int(1), Value::Int(5)],
                    )],
                ),
        )
        .unwrap();

    let reached = |engine: &mut Engine, row| {
        engine
            .consumers(&TestEvent::insert(docs, row))
            .unwrap()
            .inserted()
            .to_vec()
    };
    assert_eq!(reached(&mut engine, doc(5, 1)), [1]);
    assert_eq!(reached(&mut engine, doc(5, 2)), [0_u64; 0]);

    engine
        .consumers(&TestEvent::insert(shares, share(2, 6, "alice")))
        .unwrap();
    assert_eq!(reached(&mut engine, doc(6, 2)), [1]);
    assert_eq!(reached(&mut engine, doc(6, 1)), [0_u64; 0]);
}
