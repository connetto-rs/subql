//! A membership subquery, end to end: two subscribers share one filter and one
//! compiled predicate, and each changed row reaches only the subscribers the
//! relationship admits.
//!
//! The filter under test is the shape the whole feature exists for: `docs`
//! filtered on membership of the project the document belongs to, where the
//! discriminating value lives on neither the subscribed row nor the subscriber.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, DefaultIds, RegisterError, StatedTermRow, SubscriptionEngine,
    SubscriptionRequest, TableId,
};

/// One-wide value rows granted by `subject`, the shape the tuple-stating API
/// takes for the ordinary single-column term.
fn rows_of(subject: &str, values: Vec<Value<Postgres>>) -> Vec<StatedTermRow<Pg18>> {
    values
        .into_iter()
        .map(|value| (vec![Value::String(subject.into())], vec![value]))
        .collect()
}

const DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
     CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id));
     CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT, score DOUBLE PRECISION, a INTEGER, b INTEGER, c INTEGER, d INTEGER);";

/// The filter the whole feature exists for: which documents belong to a project
/// the subscriber is a member of.
const TERM: &str = "SELECT * FROM docs WHERE project_id IN \
     (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";

/// The same membership for a caller that is a set, the spelling a Postgres
/// policy uses for the subjects a session holds.
const SET_TERM: &str = "SELECT * FROM docs WHERE project_id IN \
     (SELECT project_id FROM project_members \
      WHERE user_id = ANY(string_to_array(current_setting('app.subjects', true), ',')))";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn engine() -> (Engine, TableId) {
    let db = crate::common::deployment_catalog(DDL);
    let docs = catalog_helpers::table_id::<Postgres>(&db, "docs").expect("docs is in the catalog");
    let engine = SubscriptionEngine::new(db)
        .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
    (engine, docs)
}

/// One subscription for `consumer`, filtering for `user`'s identity, stating
/// the projects it currently belongs to.
fn subscribe(consumer: u64, user: &str, projects: &[i64]) -> SubscriptionRequest<DefaultIds, Pg18> {
    SubscriptionRequest::new(consumer, TERM)
        .subscriber(Value::String(user.into()))
        .term_values(
            vec!["project_id"],
            rows_of(user, projects.iter().copied().map(Value::Int).collect()),
        )
}

/// One subscription for `consumer`, filtering for a set of subjects, stating
/// which project each of them grants today.
fn subscribe_as(consumer: u64, grants: &[(&str, i64)]) -> SubscriptionRequest<DefaultIds, Pg18> {
    let mut subjects: Vec<Value<Postgres>> = Vec::new();
    for (subject, _) in grants {
        let subject = Value::String((*subject).into());
        if !subjects.contains(&subject) {
            subjects.push(subject);
        }
    }
    let rows = grants
        .iter()
        .map(|(subject, project)| {
            (
                vec![Value::String((*subject).into())],
                vec![Value::Int(*project)],
            )
        })
        .collect();
    SubscriptionRequest::new(consumer, SET_TERM)
        .subjects(subjects)
        .term_values(vec!["project_id"], rows)
}

/// A `docs` row: `(id, project_id, title, score)`.
fn doc(id: i64, project: i64, title: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::Int(project),
        Value::String(title.into()),
        Value::Float(1.0),
    ]
}

/// A membership naming the subscriber in a type SubQL cannot read has no kind
/// to build the caller's value at, so describing the term is refused.
#[test]
fn a_subscriber_named_in_an_unreadable_type_cannot_be_described() {
    let db = crate::common::deployment_catalog(
        "CREATE DOMAIN handle AS TEXT;
         CREATE TABLE project_members(project_id INTEGER, user_id handle, PRIMARY KEY(project_id, user_id));
         CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT, score DOUBLE PRECISION);",
    );
    let engine: Engine = SubscriptionEngine::new(db)
        .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
    match engine.describe_terms(&subscribe(1, "alice", &[7])) {
        Err(RegisterError::MembershipTermRefused(reason)) => {
            assert!(
                reason.contains("in a SQL type SubQL cannot read"),
                "{reason}"
            );
        }
        other => panic!("expected a term refusal, got {other:?}"),
    }
}

/// The refusal a filter carrying a term is met with, or a panic naming what
/// happened instead.
fn refusal(engine: &mut Engine, spec: SubscriptionRequest<DefaultIds, Pg18>) -> String {
    match engine.register(spec) {
        Err(RegisterError::MembershipTermRefused(reason)) => reason,
        other => panic!("expected a term refusal, got {other:?}"),
    }
}

/// One base UPDATE, three different verdicts, out of one evaluation of one
/// shared predicate. This is the case a boolean predicate cannot express.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn one_update_is_an_insert_for_one_subscriber_and_a_delete_for_another() {
    {
        let (mut engine, docs) = engine();
        engine.register(subscribe(1, "alice", &[7])).unwrap();
        engine.register(subscribe(2, "bob", &[9])).unwrap();
        engine.register(subscribe(3, "carol", &[7, 9])).unwrap();

        let moved = TestEvent::update(docs, doc(1, 7, "spec"), doc(1, 9, "spec"))
            .with_changed_columns([1u16]);
        let notifs = engine.consumers(&moved).unwrap();

        assert_eq!(
            notifs.inserted(),
            &[2],
            "the document moved into bob's project"
        );
        assert_eq!(
            notifs.deleted(),
            &[1],
            "and out of alice's, which she is told about"
        );
        assert_eq!(
            notifs.updated(),
            &[3],
            "carol belongs to both, so for her the row only changed"
        );
    }

    {
        let (mut engine, docs) = engine();
        engine.register(subscribe(1, "alice", &[7])).unwrap();
        engine.register(subscribe(2, "bob", &[9])).unwrap();

        assert_eq!(
            engine.predicate_count(docs),
            1,
            "identical filter text still collapses to one compiled predicate"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
            .unwrap();
        assert_eq!(
            notifs.inserted(),
            &[1],
            "the document belongs to project 7, which only alice is a member of"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(2, 9, "plan")))
            .unwrap();
        assert_eq!(notifs.inserted(), &[2], "project 9 is bob's");

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(3, 11, "other")))
            .unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "project 11 is nobody's, and the filter is not simply ignored"
        );
    }

    {
        let (mut engine, docs) = engine();
        engine.register(subscribe(1, "alice", &[7])).unwrap();
        engine.register(subscribe(2, "bob", &[9])).unwrap();

        let notifs = engine
            .consumers(&TestEvent::delete(docs, doc(1, 7, "spec")))
            .unwrap();
        assert_eq!(notifs.deleted(), &[1]);
        assert!(
            notifs.inserted().is_empty(),
            "a delete event fires no insertions"
        );
    }

    {
        let (mut engine, docs) = engine();
        let and_filter = "SELECT * FROM docs WHERE title = 'keep' AND project_id IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";
        engine
            .register(
                SubscriptionRequest::new(1u64, and_filter)
                    .subscriber(Value::String("alice".into()))
                    .term_values(vec!["project_id"], rows_of("alice", vec![Value::Int(7)])),
            )
            .unwrap();

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(1, 7, "keep")))
            .unwrap();
        assert_eq!(notifs.inserted(), &[1], "both halves hold");

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(2, 7, "drop")))
            .unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "the term admits alice and the row test refuses the row"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(3, 11, "keep")))
            .unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "the row test holds and the term admits nobody"
        );
    }

    {
        let (mut engine, docs) = engine();
        let or_filter = "SELECT * FROM docs WHERE title = 'public' OR project_id IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";
        let subscribe_or = |consumer: u64, user: &str, project: i64| {
            SubscriptionRequest::new(consumer, or_filter)
                .subscriber(Value::String(user.into()))
                .term_values(vec!["project_id"], rows_of(user, vec![Value::Int(project)]))
        };
        engine.register(subscribe_or(1, "alice", 7)).unwrap();
        engine.register(subscribe_or(2, "bob", 9)).unwrap();

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(1, 11, "public")))
            .unwrap();
        assert_eq!(
            notifs.inserted(),
            &[1, 2],
            "nobody is a member of project 11, and the row is public, so both see it"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(2, 7, "private")))
            .unwrap();
        assert_eq!(
            notifs.inserted(),
            &[1],
            "not public, so only the member of project 7 sees it"
        );
    }

    {
        let (mut engine, docs) = engine();
        engine
            .register(
                SubscriptionRequest::new(1u64, TERM).subscriber(Value::String("alice".into())),
            )
            .unwrap();

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
            .unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "no stated membership means no row, never every row"
        );
    }

    {
        let (mut engine, docs) = engine();
        engine.register(subscribe(1, "alice", &[7])).unwrap();

        let partial = TestEvent::insert(docs, vec![Value::Int(1)]);
        let notifs = engine.consumers(&partial).unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "project_id absent so no subscriber can be admitted"
        );
    }

    {
        let (mut engine, docs) = engine();
        engine.register(subscribe(1, "alice", &[7])).unwrap();

        let null_project = TestEvent::insert(
            docs,
            vec![
                Value::Int(1),
                Value::Null,
                Value::String("spec".into()),
                Value::Float(1.0),
            ],
        );
        assert!(
            engine
                .consumers(&null_project)
                .unwrap()
                .inserted()
                .is_empty(),
            "null cannot be IN any set so no subscriber is admitted"
        );
    }

    {
        let (mut engine, _) = engine();
        let reason = refusal(
            &mut engine,
            SubscriptionRequest::new(1u64, TERM)
                .subjects([Value::String("alice".into())])
                .term_values(vec!["project_id"], rows_of("alice", vec![Value::Int(7)])),
        );
        assert!(
            reason.contains("state its subscriber"),
            "the refusal should ask for the subscriber, got {reason:?}"
        );
    }

    {
        let (mut engine, docs) = engine();
        let members = changed_membership::members_table(&engine);
        engine
            .register(
                SubscriptionRequest::new(1u64, SET_TERM).subscriber(Value::String("alice".into())),
            )
            .expect("the empty subject set registers");
        engine
            .register(subscribe_as(2, &[("alice", 7)]))
            .expect("the claimed subject registers");

        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(1, 7, "initial")))
                .expect("the initial document dispatches")
                .inserted(),
            &[2]
        );
        engine
            .consumers(&TestEvent::insert(
                members,
                changed_membership::membership(9, "alice"),
            ))
            .expect("the membership grant dispatches");
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(2, 9, "granted")))
                .expect("the newly granted document dispatches")
                .inserted(),
            &[2]
        );
    }
}

/// Unregistering takes the subscriber out of the term's set. Asserted by
/// re-registering the same consumer with different membership rather than by
/// checking that a removed subscription receives nothing: the predicate's own
/// bitmap already excludes a removed binding, so that weaker assertion holds
/// whether or not the term set was cleaned up, and would be vacuous.
#[test]
fn unregistering_takes_the_subscriber_out_of_the_set() {
    let (mut engine, docs) = engine();
    let alice = engine.register(subscribe(1, "alice", &[7])).unwrap();
    engine.register(subscribe(2, "bob", &[9])).unwrap();

    assert!(engine.unregister_subscription(alice.subscription_id));
    // Same consumer, same filter, different membership. Her ordinal is the one
    // she had, so a set that kept the old value admits her to project 7 still.
    engine.register(subscribe(1, "alice", &[11])).unwrap();

    let notifs = engine
        .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
        .unwrap();
    assert!(
        notifs.inserted().is_empty(),
        "alice left project 7, so the row that project admitted reaches nobody"
    );

    let notifs = engine
        .consumers(&TestEvent::insert(docs, doc(2, 11, "spec")))
        .unwrap();
    assert_eq!(notifs.inserted(), &[1], "and her new membership admits her");
}

/// Two spellings of one two-term filter share a predicate, because the
/// normalized text sorts conjuncts. The slots a subscriber's values land in
/// must therefore not depend on the order its own source text named the
/// terms, or one column's values are stored where dispatch reads another's:
/// rows the subscriber should get never arrive, and rows whose columns hold
/// each other's values arrive wrongly.
#[test]
fn a_reversed_spelling_binds_its_values_to_the_columns_they_name() {
    {
        let (mut engine, docs) = engine();
        let subquery = "(SELECT project_id FROM project_members \
         WHERE user_id = current_setting('app.user_id', true))";
        let forward =
            format!("SELECT * FROM docs WHERE project_id IN {subquery} AND a IN {subquery}");
        let reversed =
            format!("SELECT * FROM docs WHERE a IN {subquery} AND project_id IN {subquery}");
        engine
            .register(
                SubscriptionRequest::new(1u64, forward)
                    .subscriber(Value::String("alice".into()))
                    .term_values(vec!["project_id"], rows_of("alice", vec![Value::Int(7)]))
                    .term_values(vec!["a"], rows_of("alice", vec![Value::Int(70)])),
            )
            .unwrap();
        engine
            .register(
                SubscriptionRequest::new(2u64, reversed)
                    .subscriber(Value::String("bob".into()))
                    .term_values(vec!["project_id"], rows_of("bob", vec![Value::Int(9)]))
                    .term_values(vec!["a"], rows_of("bob", vec![Value::Int(90)])),
            )
            .unwrap();

        assert_eq!(
            engine.predicate_count(docs),
            1,
            "the premise: both spellings share one compiled predicate"
        );
        let row = |id: i64, project: i64, a: i64| {
            vec![
                Value::<Postgres>::Int(id),
                Value::Int(project),
                Value::String("spec".into()),
                Value::Float(1.0),
                Value::Int(a),
            ]
        };

        let notifs = engine
            .consumers(&TestEvent::insert(docs, row(1, 7, 70)))
            .unwrap();
        assert_eq!(
            notifs.inserted(),
            &[1],
            "the spelling that created the predicate is bound straight"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, row(2, 9, 90)))
            .unwrap();
        assert_eq!(
            notifs.inserted(),
            &[2],
            "bob stated project 9 and a 90, and this row is exactly that"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, row(3, 90, 9)))
            .unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "nobody stated project 90, so a row whose columns hold each other's \
         values reaches nobody"
        );
    }

    {
        let (engine, _) = engine();
        let sql = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true)) \
         AND a IN (SELECT pm.project_id FROM project_members AS pm WHERE pm.user_id = current_setting('app.user_id', true))";
        let described = engine
            .describe_terms(&SubscriptionRequest::new(1u64, sql))
            .expect("two terms on two columns are describable");
        let pairs: Vec<(&str, bool)> = described
            .iter()
            .map(|term| {
                let subql::term::TermDescription::Membership(term) = term else {
                    panic!("a membership subquery describes a seed read, got {term:?}");
                };
                (
                    term.pairs[0].column.as_str(),
                    term.seed_sql.contains("AS pm"),
                )
            })
            .collect();
        assert_eq!(
            pairs,
            [("a", true), ("project_id", false)],
            "each description carries the subquery of its own compared column"
        );
    }
}

mod refusals {
    use super::{engine, refusal, rows_of, SET_TERM, TERM};

    use subql::backend::Value;

    use subql::SubscriptionRequest;

    /// A stated row has to name a subject the caller holds, because that is
    /// what a later membership change withdraws it through. A row granted by
    /// nobody the caller holds could never be taken away.
    #[test]
    fn a_stated_row_granted_by_an_unheld_subject_is_refused() {
        {
            let (mut engine, _) = engine();
            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, TERM)
                    .subscriber(Value::String("alice".into()))
                    .term_values(
                        vec!["project_id"],
                        vec![(vec![Value::String("bob".into())], vec![Value::Int(7)])],
                    ),
            );
            assert!(
                reason.contains("does not name the caller by"),
                "the refusal should name the subject the caller does not hold, got {reason:?}"
            );
        }

        {
            let (mut engine, _) = engine();
            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, TERM)
                    .subscriber(Value::String("alice".into()))
                    .term_values(
                        vec!["title"],
                        rows_of("alice", vec![Value::String("x".into())]),
                    ),
            );
            assert!(
                reason.contains("no membership subquery"),
                "the refusal should name the column nothing compares, got {reason:?}"
            );
        }

        {
            let (mut engine, _) = engine();
            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, SET_TERM)
                    .subjects([Value::String("alice".into()), Value::Int(7)]),
            );
            assert!(
                reason.contains("membership column naming subjects"),
                "the refusal should name the column's kind, got {reason:?}"
            );
        }
    }
}

mod changed_membership {
    use super::{doc, engine, subscribe, subscribe_as, Engine, SET_TERM};
    use subql::backend::{Postgres, Value};

    use subql::testing::TestEvent;
    use subql::{catalog_helpers, SubscriptionRequest, SubscriptionScope, TableId};

    /// The membership table, and a row of it: `(project_id, user_id)`.
    pub(super) fn members_table(engine: &Engine) -> TableId {
        catalog_helpers::table_id::<Postgres>(engine.database(), "project_members")
            .expect("project_members is in the catalog")
    }

    pub(super) fn membership(project: i64, user: &str) -> Vec<Value<Postgres>> {
        vec![Value::Int(project), Value::String(user.into())]
    }

    /// The direction stated as carefully as the absent one: a value the subscriber
    /// does not match is trusted too, and only a membership row naming that same
    /// pair ever takes it away. A membership that never existed has no row to send,
    /// so the widening lasts as long as the subscription.
    #[test]
    fn a_value_the_subscriber_never_matched_keeps_admitting_it() {
        let (mut engine, docs) = engine();
        let members = members_table(&engine);
        // Alice is a member of project 7. Project 11 is the stale value: she is not
        // a member, so the membership table holds no row naming the pair.
        engine.register(subscribe(1, "alice", &[7, 11])).unwrap();

        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(1, 11, "spec")))
                .unwrap()
                .inserted(),
            &[1],
            "a stated value admits whether or not a membership row backs it"
        );

        // Membership traffic naming another project, or another person in this one,
        // moves nothing: no pass reconciles the set against the table.
        engine
            .consumers(&TestEvent::delete(members, membership(7, "alice")))
            .unwrap();
        engine
            .consumers(&TestEvent::delete(members, membership(11, "bob")))
            .unwrap();

        assert!(
            engine
                .consumers(&TestEvent::insert(docs, doc(2, 7, "gone")))
                .unwrap()
                .inserted()
                .is_empty(),
            "the pair that did change was withdrawn, so what survives is not a dead dispatch path"
        );
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(3, 11, "plan")))
                .unwrap()
                .inserted(),
            &[1],
            "neither event named (11, alice), so the value she never matched still admits her"
        );

        // Only that pair's own row withdraws it, which is the row a membership that
        // never existed cannot produce.
        let notifs = engine
            .consumers(&TestEvent::delete(members, membership(11, "alice")))
            .unwrap();
        let narrowings = notifs.narrowings();
        assert_eq!(narrowings.len(), 1, "one subscription, one withdrawal");
        assert_eq!(narrowings[0].values, vec![Value::Int(11)]);
        assert!(!narrowings[0].entered, "the value left her set");
        assert!(
            engine
                .consumers(&TestEvent::insert(docs, doc(4, 11, "note")))
                .unwrap()
                .inserted()
                .is_empty(),
            "and once that row arrives the value stops admitting, as any other would"
        );
    }

    /// Subscriptions registered together follow membership rows as those
    /// registered one by one do.
    #[test]
    fn a_membership_row_moves_subscriptions_registered_in_a_batch() {
        let (mut engine, docs) = engine();
        let members = members_table(&engine);
        let registered: Vec<_> = engine
            .register_batch(vec![subscribe(1, "alice", &[7]), subscribe(2, "bob", &[9])])
            .into_iter()
            .map(Result::unwrap)
            .collect();

        let notifs = engine
            .consumers(&TestEvent::insert(members, membership(11, "alice")))
            .unwrap();
        let narrowings = notifs.narrowings();
        assert_eq!(narrowings.len(), 1, "only alice joined a project");
        assert_eq!(narrowings[0].subscription, registered[0].subscription_id);
        assert_eq!(narrowings[0].values, vec![Value::Int(11)]);
        assert!(narrowings[0].entered);
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(1, 11, "spec")))
                .unwrap()
                .inserted(),
            &[1]
        );
    }

    /// A member row that does not decode ends every subscription holding the
    /// term, since it may have moved any of them, and they receive nothing more.
    #[test]
    fn a_member_row_that_does_not_decode_stops_the_subscriptions_holding_the_term() {
        use crate::common::altered_cell::AlteredCell;
        use subql::backend::{Pg18, RowKind, ScalarFamily};
        use subql::testing::deployment;
        use subql::{DefaultIds, DispatchError, SubscriptionEngine, ValueError};

        let database = crate::common::deployment_catalog(super::DDL);
        let docs = catalog_helpers::table_id::<Postgres>(&database, "docs").unwrap();
        let members = catalog_helpers::table_id::<Postgres>(&database, "project_members").unwrap();
        let mut engine: SubscriptionEngine<AlteredCell<TestEvent<Pg18>>, DefaultIds> =
            SubscriptionEngine::new(database)
                .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
        let alice = engine.register(subscribe(1, "alice", &[7])).unwrap();
        let bob = engine.register(subscribe(2, "bob", &[9])).unwrap();
        engine
            .register(SubscriptionRequest::new(3, "SELECT * FROM docs"))
            .unwrap();
        let clean = |event| AlteredCell::new(event, RowKind::New, 0, ScalarFamily::Int, false);

        let notifs = engine
            .consumers(&AlteredCell::new(
                TestEvent::insert(members, membership(11, "alice")),
                RowKind::New,
                0,
                ScalarFamily::Int,
                true,
            ))
            .unwrap();
        let stopped: Vec<_> = notifs
            .stopped()
            .iter()
            .map(|stop| (stop.subscription_id, stop.consumer_id))
            .collect();
        assert_eq!(
            stopped,
            [(alice.subscription_id, 1), (bob.subscription_id, 2)]
        );
        assert!(notifs.stopped().iter().all(|stop| matches!(
            stop.error,
            DispatchError::Value(ValueError::Builtin { column: 0, .. })
        )));
        assert!(
            notifs.narrowings().is_empty(),
            "a member row that does not decode moves no set"
        );
        for project in [7, 9] {
            assert_eq!(
                engine
                    .consumers(&clean(TestEvent::insert(docs, doc(1, project, "spec"))))
                    .unwrap()
                    .inserted(),
                &[3],
                "only the subscription not holding the term receives the row"
            );
        }
    }

    /// A subject stated twice is held once, so a membership row it grants
    /// withdraws its value once.
    #[test]
    fn a_subject_stated_twice_is_held_once() {
        let (mut engine, docs) = engine();
        let members = members_table(&engine);
        let alice = Value::String("alice".into());
        engine
            .register(
                SubscriptionRequest::new(1, SET_TERM)
                    .subjects([alice.clone(), alice.clone()])
                    .term_values(vec!["project_id"], vec![(vec![alice], vec![Value::Int(7)])]),
            )
            .unwrap();

        let notifs = engine
            .consumers(&TestEvent::delete(members, membership(7, "alice")))
            .unwrap();
        let narrowings = notifs.narrowings();
        assert_eq!(narrowings.len(), 1, "{narrowings:?}");
        assert!(!narrowings[0].entered);
        assert!(
            engine
                .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
                .unwrap()
                .inserted()
                .is_empty(),
            "the only grant of project 7 is gone"
        );
    }

    /// A membership moving from one project to another is one departure and one
    /// arrival, reported as both.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn an_updated_membership_row_reports_both_halves() {
        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            engine.register(subscribe(1, "alice", &[7])).unwrap();

            let moved = TestEvent::update(members, membership(7, "alice"), membership(11, "alice"))
                .with_changed_columns([0u16]);
            let notifs = engine.consumers(&moved).unwrap();

            let mut narrowings: Vec<(Vec<Value<Postgres>>, bool)> = notifs
                .narrowings()
                .iter()
                .map(|n| (n.values.clone(), n.entered))
                .collect();
            narrowings.sort_by_key(|(_, entered)| *entered);
            assert_eq!(
                narrowings,
                vec![(vec![Value::Int(7)], false), (vec![Value::Int(11)], true)],
                "one row moved, so one value left and one arrived"
            );

            assert!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 7, "old")))
                    .unwrap()
                    .inserted()
                    .is_empty(),
                "alice left project 7 so that document no longer reaches her"
            );
            assert_eq!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(2, 11, "new")))
                    .unwrap()
                    .inserted(),
                &[1]
            );
        }

        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            let alice = engine.register(subscribe(1, "alice", &[7])).unwrap();

            assert!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 11, "spec")))
                    .unwrap()
                    .inserted()
                    .is_empty(),
                "project 11 is not yet in alice's admitted set"
            );

            let notifs = engine
                .consumers(&TestEvent::insert(members, membership(11, "alice")))
                .unwrap();

            assert!(
                notifs.inserted().is_empty() && notifs.updated().is_empty(),
                "a membership row is not a row of the subscription, so no row is delivered"
            );
            let narrowings = notifs.narrowings();
            assert_eq!(narrowings.len(), 1, "one subscription, one narrowing");
            assert_eq!(narrowings[0].subscription, alice.subscription_id);
            assert_eq!(narrowings[0].table, docs, "it names the subscribed table");
            assert_eq!(narrowings[0].values, vec![Value::Int(11)]);
            assert!(narrowings[0].entered, "the value entered her set");

            assert_eq!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(2, 11, "spec")))
                    .unwrap()
                    .inserted(),
                &[1],
                "the set moved, so the filter now admits the project"
            );
        }

        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            let alice = engine.register(subscribe(1, "alice", &[7])).unwrap();

            let notifs = engine
                .consumers(&TestEvent::delete(members, membership(7, "alice")))
                .unwrap();

            let narrowings = notifs.narrowings();
            assert_eq!(narrowings.len(), 1);
            assert_eq!(narrowings[0].subscription, alice.subscription_id);
            assert_eq!(narrowings[0].values, vec![Value::Int(7)]);
            assert!(!narrowings[0].entered, "the value left her set");

            assert!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
                    .unwrap()
                    .inserted()
                    .is_empty(),
                "she is no longer a member, so project 7 admits her no longer"
            );
        }

        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            engine.register(subscribe(1, "alice", &[7])).unwrap();

            let notifs = engine
                .consumers(&TestEvent::insert(members, membership(11, "stranger")))
                .unwrap();
            assert!(
                notifs.narrowings().is_empty(),
                "nobody here filters for that identity"
            );
            assert!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 11, "spec")))
                    .unwrap()
                    .inserted()
                    .is_empty(),
                "stranger is not any subscriber so project 11 admits nobody"
            );
        }

        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            engine.register(subscribe(1, "alice", &[7, 11])).unwrap();

            let notifs = engine.consumers(&TestEvent::truncate(members)).unwrap();
            let mut values: Vec<Value<Postgres>> = notifs
                .narrowings()
                .iter()
                .map(|narrowing| {
                    assert!(!narrowing.entered);
                    assert_eq!(
                        narrowing.values.len(),
                        1,
                        "a one-column term withdraws one-wide rows"
                    );
                    narrowing.values[0].clone()
                })
                .collect();
            values.sort_by_key(|value| match value {
                Value::Int(v) => *v,
                other => panic!("expected an int, got {other:?}"),
            });
            assert_eq!(values, vec![Value::Int(7), Value::Int(11)]);

            for project in [7, 11] {
                assert!(
                    engine
                        .consumers(&TestEvent::insert(docs, doc(1, project, "spec")))
                        .unwrap()
                        .inserted()
                        .is_empty(),
                    "every membership is gone, so no project admits anybody"
                );
            }
        }

        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            engine.register(subscribe(1, "alice", &[7])).unwrap();

            let partial = TestEvent::insert(members, vec![Value::Int(11)]);
            assert!(
                engine.consumers(&partial).unwrap().narrowings().is_empty(),
                "a membership row without user_id names no subscriber"
            );
            assert!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 11, "spec")))
                    .unwrap()
                    .inserted()
                    .is_empty(),
                "the partial row never opened project 11 to any subscriber"
            );
        }

        {
            let (mut engine, _) = engine();
            let members = members_table(&engine);
            engine.register(subscribe(1, "alice", &[7])).unwrap();

            let nameless =
                TestEvent::insert(members, vec![Value::Null, Value::String("alice".into())]);
            assert!(
                engine.consumers(&nameless).unwrap().narrowings().is_empty(),
                "a membership row naming no project opens none to its subscriber"
            );
        }

        {
            let (mut engine, docs) = engine();
            engine.register(subscribe(1, "alice", &[7])).unwrap();

            let notifs = engine
                .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
                .unwrap();
            assert_eq!(notifs.inserted(), &[1]);
            assert!(
                notifs.narrowings().is_empty(),
                "a docs event never touches the membership set"
            );
        }
    }

    /// The case a caller holding several subjects exists for: two of them grant
    /// the same project, and one of them losing its membership must not take
    /// the project away, because the other still grants it. Nothing would ever
    /// give it back, so the loss would be permanent.
    #[test]
    fn a_value_two_subjects_grant_survives_one_of_them_leaving() {
        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            let caller = engine
                .register(subscribe_as(1, &[("key:a", 7), ("key:b", 7)]))
                .unwrap();

            let notifs = engine
                .consumers(&TestEvent::delete(members, membership(7, "key:a")))
                .unwrap();
            assert!(
                notifs.narrowings().is_empty(),
                "key:b still grants project 7, so nothing about the answer changed"
            );
            assert_eq!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
                    .unwrap()
                    .inserted(),
                &[1],
                "the caller still reaches project 7 through the subject it kept"
            );

            let notifs = engine
                .consumers(&TestEvent::delete(members, membership(7, "key:b")))
                .unwrap();
            let narrowings = notifs.narrowings();
            assert_eq!(narrowings.len(), 1, "the last grant leaving is the change");
            assert_eq!(narrowings[0].subscription, caller.subscription_id);
            assert_eq!(narrowings[0].values, vec![Value::Int(7)]);
            assert!(!narrowings[0].entered, "the value left the caller's set");
            assert!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(2, 7, "spec")))
                    .unwrap()
                    .inserted()
                    .is_empty(),
                "no subject grants project 7 any more"
            );
        }

        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            let first = engine.register(subscribe_as(1, &[("key:a", 7)])).unwrap();

            let notifs = engine
                .consumers(&TestEvent::insert(members, membership(11, "key:b")))
                .unwrap();
            assert!(
                notifs.narrowings().is_empty(),
                "key:b is not one of this caller's subjects"
            );

            let second = engine
                .register(subscribe_as(2, &[("key:a", 7), ("key:b", 7)]))
                .unwrap();
            let notifs = engine
                .consumers(&TestEvent::insert(members, membership(12, "key:b")))
                .unwrap();
            let narrowings = notifs.narrowings();
            assert_eq!(narrowings.len(), 1, "only the caller holding key:b moves");
            assert_eq!(narrowings[0].subscription, second.subscription_id);
            assert_eq!(narrowings[0].values, vec![Value::Int(12)]);
            assert!(narrowings[0].entered);

            assert_eq!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 12, "spec")))
                    .unwrap()
                    .inserted(),
                &[2],
                "the second caller reaches project 12 through its key, the first does not"
            );
            assert_ne!(
                first.subscription_id, second.subscription_id,
                "two subscriptions, one predicate"
            );
        }

        {
            let (mut engine, docs) = engine();
            let members = members_table(&engine);
            engine
                .register(subscribe_as(1, &[("key:a", 7), ("key:b", 11)]))
                .unwrap();

            let notifs = engine
                .consumers(&TestEvent::update(
                    members,
                    membership(7, "key:a"),
                    membership(7, "key:b"),
                ))
                .unwrap();
            assert!(
                notifs.narrowings().is_empty(),
                "project 7 was granted before and after, by two subjects the caller holds"
            );
            assert_eq!(
                engine
                    .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
                    .unwrap()
                    .inserted(),
                &[1],
                "and it still reaches the caller"
            );
        }
    }

    /// One consumer registering the same filter under two scopes shares one
    /// ordinal, so its second seeding is where a single-subject caller turns
    /// into a several-subject one. What it already held was granted by the
    /// subject it claimed alone, and losing that attribution would withdraw
    /// the value on the first membership row to disappear under any other
    /// subject.
    #[test]
    fn a_caller_that_gains_a_subject_keeps_what_the_first_one_granted() {
        let (mut engine, docs) = engine();
        let members = members_table(&engine);
        engine.register(subscribe_as(1, &[("key:a", 7)])).unwrap();
        engine
            .register(
                SubscriptionRequest::new(1u64, SET_TERM)
                    .scope(SubscriptionScope::Session(9))
                    .subjects([Value::String("key:a".into()), Value::String("key:b".into())])
                    .term_values(
                        vec!["project_id"],
                        vec![(vec![Value::String("key:b".into())], vec![Value::Int(11)])],
                    ),
            )
            .unwrap();

        let notifs = engine
            .consumers(&TestEvent::delete(members, membership(7, "key:b")))
            .unwrap();
        assert!(
            notifs.narrowings().is_empty(),
            "key:b never granted project 7, so its membership leaving changes nothing"
        );
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(docs, doc(1, 7, "spec")))
                .unwrap()
                .inserted(),
            &[1],
            "project 7 is still granted by key:a, which the caller claimed before key:b"
        );
    }
}

mod describe_terms {

    fn admits_alice(ddl: &str, table: &str, term: &str) {
        let db = crate::common::catalog_in(
            &format!("{} {ddl}", deployment::ROLES),
            &["public", "org", "app"],
        );
        let reports = catalog_helpers::table_id::<Postgres>(&db, table)
            .expect("the subscribed table is in the catalog");
        let mut engine: Engine = SubscriptionEngine::new(db)
            .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
        let request =
            SubscriptionRequest::new(1u64, term).subscriber(Value::String("alice".into()));
        let described = engine
            .describe_terms(&request)
            .expect("the term is describable");
        let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
            panic!("one membership subquery, got {described:?}");
        };
        let column = term.pairs[0].column.clone();
        engine
            .register(request.term_values(vec![column], rows_of("alice", vec![Value::Int(7)])))
            .expect("the term registers");

        let notifs = engine
            .consumers(&TestEvent::insert(
                reports,
                vec![Value::Int(1), Value::Int(7)],
            ))
            .unwrap();
        assert_eq!(notifs.inserted(), &[1]);
    }

    use super::{engine, refusal, rows_of, subscribe, Engine, RegisterError, DDL, SET_TERM, TERM};
    use subql::compiler::MAX_TERMS_PER_FILTER;

    use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
    use subql::term::TermCaller;

    use subql::testing::{deployment, TestEvent};
    use subql::{catalog_helpers, SubscriptionEngine, SubscriptionRequest, Tier};

    /// Registration consumes the seed, so a caller that cannot ask what to seed can
    /// only guess. This is that question, and the answer names the read in the
    /// catalog's own words.
    #[test]
    fn describe_terms_names_what_a_seed_read_needs() {
        {
            let (engine, _) = engine();
            let described = engine
                .describe_terms(&SubscriptionRequest::new(1u64, TERM))
                .expect("the canonical term is describable");
            let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
                panic!("one membership subquery, got {described:?}");
            };

            let [pair] = term.pairs.as_slice() else {
                panic!("one compared column, got {:?}", term.pairs);
            };
            assert_eq!(pair.column, "project_id", "the term_values key");
            assert_eq!(term.member_table.schema.as_deref(), Some("public"));
            assert_eq!(term.member_table.name, "project_members");
            assert!(
                term.dependencies.is_empty() && !term.reads_clock,
                "a member row alone says whom it admits"
            );
            assert_eq!(pair.member_key, "project_id");
            assert_eq!(term.member_subjects[0].column, "user_id");
            assert_eq!(
                term.member_subjects[0].kind,
                ScalarFamily::String,
                "user_id is TEXT, and a subscriber built at another kind admits nobody"
            );
            assert_eq!(
                pair.kind,
                ScalarFamily::Int,
                "project_id is INTEGER, which is what the seed rows decode as"
            );
            assert_eq!(
                term.seed_sql,
                "SELECT \"user_id\", project_id FROM project_members WHERE user_id = \
         current_setting('app.user_id', true)",
                "the seed read is the subquery itself, projecting the subject granting each row"
            );
            assert_eq!(
                term.caller,
                TermCaller::Identity,
                "one session value, so the subscriber is what to state"
            );
        }

        {
            let (engine, _) = engine();
            let described = engine
                .describe_terms(&SubscriptionRequest::new(1u64, SET_TERM))
                .expect("the set spelling is describable");
            let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
                panic!("one membership subquery, got {described:?}");
            };
            assert_eq!(term.caller, TermCaller::Subjects);
            assert_eq!(term.member_subjects[0].column, "user_id");
            assert_eq!(term.member_subjects[0].kind, ScalarFamily::String);
            assert_eq!(
                term.seed_sql,
                "SELECT \"user_id\", project_id FROM project_members WHERE user_id = \
             ANY(string_to_array(current_setting('app.subjects', true), ','))"
            );
        }

        {
            let (mut engine, _) = engine();
            let unseeded = SubscriptionRequest::new(1u64, TERM);
            assert_eq!(
                engine.describe_terms(&unseeded).map(|d| d.len()).ok(),
                Some(1),
                "an unseeded request must still be describable"
            );
            assert!(
                matches!(
                    engine.register(SubscriptionRequest::new(1u64, TERM)),
                    Err(RegisterError::MembershipTermRefused(_))
                ),
                "registering the same unseeded request is what is refused"
            );
        }

        {
            let (mut engine, docs) = engine();
            engine
                .describe_terms(&SubscriptionRequest::new(1u64, TERM))
                .expect("describable");

            assert_eq!(engine.predicate_count(docs), 0, "no predicate was compiled");
            assert_eq!(engine.subscription_count(), 0, "nothing was bound");

            engine.register(subscribe(1, "alice", &[7])).unwrap();
            assert_eq!(engine.predicate_count(docs), 1);
        }

        {
            let (engine, _) = engine();
            assert_eq!(
                engine
                    .describe_terms(&SubscriptionRequest::new(
                        1u64,
                        "SELECT * FROM docs WHERE project_id = 7"
                    ))
                    .expect("a plain filter describes"),
                [] as [subql::term::TermDescription; 0]
            );
        }
    }

    /// Describing and registering the same request agree, or a panic naming which
    /// of the two broke ranks. Registering no longer turns these away: a shape the
    /// in-process evaluator refuses lands on a tier that re-reads it, carrying the
    /// same words describing refused with. Both serving it in process is a failure
    /// too: a parity assertion over two successes proves nothing.
    fn refuses_alike(sql: &str) {
        let (mut engine, _) = engine();
        let request =
            || SubscriptionRequest::new(1u64, sql).subscriber(Value::String("alice".into()));
        let described = engine
            .describe_terms(&request())
            .err()
            .map(|error| error.to_string());
        assert!(described.is_some(), "{sql} must be refused at all");
        let described = described.expect("checked just above");

        match engine.register(request()) {
            Ok(registered) => {
                assert!(
                    !matches!(registered.tier, Tier::InProcess(_)),
                    "{sql} must not be served in process, got {:?}",
                    registered.tier
                );
                let reason = registered
                    .not_served_because
                    .map(|reason| reason.to_string())
                    .expect("a tier that needs a read says why");
                assert!(
                    described.contains(&reason),
                    "describing said `{described}`, registering said `{reason}`, for {sql}"
                );
            }
            Err(refused) => assert_eq!(
                described,
                refused.to_string(),
                "describing must refuse exactly as registering does, for {sql}"
            ),
        }
    }

    /// The point of sharing one classification: a filter the caller was told to seed
    /// is a filter registration accepts, and one it refuses is refused there for the
    /// same stated reason.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn describe_terms_refuses_exactly_what_register_refuses() {
        {
            let member = "(SELECT project_id FROM project_members WHERE user_id = \
                  current_setting('app.user_id', true))";
            for sql in [
        format!("SELECT COUNT(*) FROM docs WHERE project_id IN {member}"),
        format!("SELECT * FROM docs WHERE score IN {member}"),
        format!("SELECT * FROM docs WHERE title IN {member}"),
        format!(
            "SELECT * FROM docs WHERE project_id IN {member} AND project_id IN (SELECT \
             project_id FROM project_members WHERE user_id = 'x')"
        ),
        "SELECT * FROM docs WHERE project_id IN (SELECT project_id FROM project_members WHERE \
         user_id = 'someone-else')"
            .to_string(),
        format!("SELECT * FROM docs d JOIN projects p ON p.id = d.project_id WHERE d.project_id IN {member}"),
        "SELECT * FROM docs WHERE project_id IN (SELECT pm.project_id FROM project_members pm \
         JOIN projects p ON p.id = pm.project_id WHERE pm.user_id = \
         current_setting('app.user_id', true))"
            .to_string(),
    ] {
        refuses_alike(&sql);
    }
        }

        {
            let db = crate::common::deployment_catalog(DDL);
            let mut engine: Engine = SubscriptionEngine::new(db);
            let reason = refusal(&mut engine, subscribe(1, "alice", &[7]));
            assert!(
                reason.contains("with_deployment"),
                "the refusal should name the missing configuration, got {reason:?}"
            );
        }

        {
            let (mut engine, _) = engine();
            let sql = "SELECT COUNT(*) FROM docs WHERE project_id IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";
            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, sql).subscriber(Value::String("alice".into())),
            );
            assert!(
                reason.contains("accumulator"),
                "the refusal should say why an aggregate cannot carry one, got {reason:?}"
            );
        }

        {
            let (mut engine, _) = engine();
            let sql = "SELECT * FROM docs WHERE score IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";
            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, sql).subscriber(Value::String("alice".into())),
            );
            assert!(
                reason.contains("not equal to itself"),
                "the refusal should say why the column cannot be a key, got {reason:?}"
            );
        }

        {
            let (mut engine, _) = engine();
            let sql = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true)) \
         AND project_id IN (SELECT project_id FROM project_members WHERE user_id = 'x')";
            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, sql).subscriber(Value::String("alice".into())),
            );
            assert!(
                reason.contains("two membership terms"),
                "the refusal should name the ambiguity, got {reason:?}"
            );
        }

        {
            let (mut engine, _) = engine();
            let sql = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM project_members WHERE user_id = 'someone-else')";
            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, sql).subscriber(Value::String("alice".into())),
            );
            assert!(
                reason.contains("compares no member column with the caller"),
                "the reason should say the subquery names no caller, got {reason:?}"
            );
        }

        {
            let (mut engine, _) = engine();
            let sql = "SELECT * FROM docs WHERE title IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";
            match engine.register(
                SubscriptionRequest::new(1u64, sql).subscriber(Value::String("alice".into())),
            ) {
                Err(RegisterError::RefusedByEngine { engine, reason }) => {
                    assert_eq!(engine, "PostgreSQL");
                    assert_eq!(
                        reason,
                        "operator does not exist: text = integer (SQLSTATE 42883)"
                    );
                }
                other => panic!("expected PostgreSQL's refusal, got {other:?}"),
            }
        }

        {
            let (mut engine, _) = engine();
            let term_on = |column: &str| {
                format!(
                    "{column} IN (SELECT project_id FROM project_members WHERE user_id = \
             current_setting('app.user_id', true))"
                )
            };
            let sql = format!(
                "SELECT * FROM docs WHERE {}",
                ["project_id", "a", "b", "c", "d"]
                    .map(term_on)
                    .join(" AND ")
            );

            let reason = refusal(
                &mut engine,
                SubscriptionRequest::new(1u64, sql).subscriber(Value::String("alice".into())),
            );
            assert!(
                reason.contains(&format!("at most {MAX_TERMS_PER_FILTER}")),
                "the refusal should name the cap, got {reason:?}"
            );

            let under = format!(
                "SELECT * FROM docs WHERE {}",
                ["project_id", "a", "b", "c"].map(term_on).join(" AND ")
            );
            assert!(engine
                .register(
                    SubscriptionRequest::new(2u64, under).subscriber(Value::String("alice".into()))
                )
                .is_ok());
        }
    }

    /// A quoted `"ProjectId"` is described under the name PostgreSQL stores,
    /// and values stated under that name bind to it, never to the unquoted
    /// `projectid` beside it.
    #[test]
    fn a_quoted_mixed_case_compared_column_takes_the_values_stated_as_described() {
        {
            const QUOTED_DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE reports(id INTEGER PRIMARY KEY, \"ProjectId\" INTEGER, projectid INTEGER);";
            const QUOTED_TERM: &str = "SELECT * FROM reports WHERE \"ProjectId\" IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";

            let db = crate::common::catalog_in(
                &format!("{} {}", deployment::ROLES, QUOTED_DDL),
                &["public", "org", "app"],
            );
            let reports = catalog_helpers::table_id::<Postgres>(&db, "reports")
                .expect("reports is in the catalog");
            let mut engine: Engine = SubscriptionEngine::new(db)
                .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
            let request = SubscriptionRequest::new(1u64, QUOTED_TERM)
                .subscriber(Value::String("alice".into()));
            let described = engine
                .describe_terms(&request)
                .expect("the term is describable");
            let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
                panic!("one membership subquery, got {described:?}");
            };
            let column = term.pairs[0].column.clone();

            engine
                .register(request.term_values(vec![column], rows_of("alice", vec![Value::Int(7)])))
                .expect("values stated under the described name register");

            let row = |id: i64, quoted: i64, unquoted: i64| {
                vec![Value::Int(id), Value::Int(quoted), Value::Int(unquoted)]
            };
            let notifs = engine
                .consumers(&TestEvent::insert(reports, row(1, 7, 999)))
                .unwrap();
            assert_eq!(
                notifs.inserted(),
                &[1],
                "\"ProjectId\" holds alice's project"
            );
            let notifs = engine
                .consumers(&TestEvent::insert(reports, row(2, 999, 7)))
                .unwrap();
            assert!(
                notifs.inserted().is_empty(),
                "only projectid holds alice's project, so the row must not reach her"
            );
        }

        {
            const CROSS_DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE reports(id INTEGER PRIMARY KEY, proj INTEGER, project_id INTEGER, title TEXT);";
            const CROSS_TERM: &str = "SELECT * FROM reports WHERE proj IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";

            let db = crate::common::deployment_catalog(CROSS_DDL);
            let reports = catalog_helpers::table_id::<Postgres>(&db, "reports")
                .expect("reports is in the catalog");
            let mut engine: Engine = SubscriptionEngine::new(db)
                .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));

            engine
                .register(
                    SubscriptionRequest::new(1u64, CROSS_TERM)
                        .subscriber(Value::String("alice".into()))
                        .term_values(vec!["proj"], rows_of("alice", vec![Value::Int(7)])),
                )
                .expect("a cross-named correlation registers");

            let row = |id: i64, proj: i64, decoy: i64| {
                vec![
                    Value::Int(id),
                    Value::Int(proj),
                    Value::Int(decoy),
                    Value::String("r".into()),
                ]
            };

            let notifs = engine
                .consumers(&TestEvent::insert(reports, row(1, 7, 999)))
                .unwrap();
            assert_eq!(
                notifs.inserted(),
                &[1],
                "the compared column holds alice's project, the decoy does not"
            );

            let notifs = engine
                .consumers(&TestEvent::insert(reports, row(2, 999, 7)))
                .unwrap();
            assert!(
                notifs.inserted().is_empty(),
                "only the decoy column holds alice's project, so the row must not reach her"
            );
        }
    }

    /// A quoted mixed-case membership table under a schema resolves back by
    /// its stored spelling rather than a folded one.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn a_quoted_membership_table_under_a_schema_resolves_to_itself() {
        {
            const QUOTED_DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY);
         CREATE SCHEMA org;
         CREATE TABLE org.\"Members\"(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE org.members(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT);";
            const QUOTED_TERM: &str = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM org.\"Members\" WHERE user_id = current_setting('app.user_id', true))";

            let catalog = crate::common::catalog_in(
                &format!("{} {}", deployment::ROLES, QUOTED_DDL),
                &["public", "org", "app"],
            );
            let engine: Engine = SubscriptionEngine::new(crate::common::catalog_in(
                &format!("{} {}", deployment::ROLES, QUOTED_DDL),
                &["public", "org", "app"],
            ))
            .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
            let described = engine
                .describe_terms(&SubscriptionRequest::new(1u64, QUOTED_TERM))
                .expect("the term is describable");
            let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
                panic!("one membership subquery, got {described:?}");
            };

            assert_eq!(term.member_table.schema.as_deref(), Some("org"));
            assert_eq!(term.member_table.name, "Members");
            assert_eq!(
                catalog_helpers::stored_table_id::<Pg18>(&catalog, &term.member_table),
                catalog_helpers::table_id::<Postgres>(&catalog, "org.\"Members\""),
            );
        }

        {
            admits_alice(
            "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
             CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id));
             CREATE TABLE \"Reports\"(id INTEGER PRIMARY KEY, project_id INTEGER);",
            "\"Reports\"",
            "SELECT * FROM \"Reports\" WHERE project_id IN \
             (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))",
        );
        }

        {
            admits_alice(
            "CREATE SCHEMA app;
             CREATE TABLE app.projects(id INTEGER PRIMARY KEY, name TEXT);
             CREATE TABLE app.project_members(project_id INTEGER REFERENCES app.projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id));
             CREATE TABLE app.\"Reports\"(id INTEGER PRIMARY KEY, project_id INTEGER);",
            "app.\"Reports\"",
            "SELECT * FROM app.\"Reports\" WHERE project_id IN \
             (SELECT project_id FROM app.project_members WHERE user_id = current_setting('app.user_id', true))",
        );
        }

        {
            const MIXED_DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE ProjectMembers(project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER);";
            const MIXED_TERM: &str = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM ProjectMembers WHERE user_id = current_setting('app.user_id', true))";

            let engine: Engine =
                SubscriptionEngine::new(crate::common::deployment_catalog(MIXED_DDL))
                    .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
            let described = engine
                .describe_terms(&SubscriptionRequest::new(1u64, MIXED_TERM))
                .expect("the term is describable");
            let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
                panic!("one membership subquery, got {described:?}");
            };

            assert_eq!(term.member_table.name, "projectmembers");
        }

        {
            const ORG_DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY);
         CREATE SCHEMA org;
         CREATE TABLE org.members(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE public.members(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT);";
            const ORG_TERM: &str = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM org.members WHERE user_id = current_setting('app.user_id', true))";

            let catalog = crate::common::catalog_in(
                &format!("{} {}", deployment::ROLES, ORG_DDL),
                &["public", "org", "app"],
            );
            let engine: Engine = SubscriptionEngine::new(crate::common::catalog_in(
                &format!("{} {}", deployment::ROLES, ORG_DDL),
                &["public", "org", "app"],
            ))
            .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
            let described = engine
                .describe_terms(&SubscriptionRequest::new(1u64, ORG_TERM))
                .expect("the term is describable");
            let [subql::term::TermDescription::Membership(term)] = described.as_slice() else {
                panic!("one membership subquery, got {described:?}");
            };

            assert_eq!(term.member_table.schema.as_deref(), Some("org"));
            assert_eq!(term.member_table.name, "members");
            let resolved = catalog_helpers::stored_table_id::<Pg18>(&catalog, &term.member_table);
            assert_eq!(
                resolved,
                catalog_helpers::table_id::<Postgres>(&catalog, "org.members"),
                "the table the seed read names"
            );
            assert_ne!(
                resolved,
                catalog_helpers::table_id::<Postgres>(&catalog, "public.members"),
                "the same-named table the search path reaches"
            );
        }
    }
}

/// A membership table with row-level security, read by a subscriber that states
/// the role it reads as. The policies are the ones a deployment enabling
/// row-level security on every table writes: one open permissive policy, and a
/// restrictive cap on the `bot` role and the roles inheriting it.
mod acting_role {
    fn refused(request: &SubscriptionRequest<subql::DefaultIds, Pg18>) -> String {
        let (mut engine, _) = engine();

        let Err(RegisterError::MembershipTermRefused(described)) = engine.describe_terms(request)
        else {
            panic!("describe_terms must refuse the term");
        };
        let Err(RegisterError::MembershipTermRefused(registered)) =
            engine.register(request.clone())
        else {
            panic!("register must refuse the term");
        };
        assert_eq!(described, registered);
        registered
    }

    use super::{rows_of, Engine};
    use sql_traits::structs::Deployment;
    use std::collections::BTreeMap;
    use subql::backend::{Pg18, Postgres, Value};
    use subql::term::TermDescription;

    use subql::testing::{deployment, TestEvent};
    use subql::{catalog_helpers, RegisterError, SubscriptionEngine, SubscriptionRequest, TableId};

    const TEAMS: &str = "
        CREATE ROLE app_login LOGIN;
        CREATE ROLE authenticated NOLOGIN;
        CREATE ROLE bot NOLOGIN;
        CREATE ROLE bot_installation NOLOGIN;
        GRANT bot TO bot_installation;
        CREATE TABLE team_members (team_id TEXT NOT NULL, member_id TEXT NOT NULL, PRIMARY KEY (team_id, member_id));
        CREATE TABLE team_notes (id UUID PRIMARY KEY, team_id TEXT NOT NULL, author_id TEXT NOT NULL, body TEXT NOT NULL);
        ALTER TABLE team_notes ENABLE ROW LEVEL SECURITY;
        CREATE POLICY team_notes_p ON team_notes USING (
          team_id IN (SELECT team_id FROM team_members WHERE member_id = current_setting('app.user_id', true))
        );
        ALTER TABLE team_members ENABLE ROW LEVEL SECURITY;
        CREATE POLICY team_members_open ON team_members FOR ALL USING (true) WITH CHECK (true);
        CREATE POLICY team_members_cap_read ON team_members AS RESTRICTIVE FOR SELECT TO bot
          USING ('team_members:read' = ANY(string_to_array(current_setting('app.bot_list', true), ',')));
        GRANT SELECT ON team_notes, team_members TO authenticated, bot;";

    const TEAM_TERM: &str = "SELECT * FROM team_notes WHERE team_id IN \
         (SELECT team_id FROM team_members WHERE member_id = current_setting('app.user_id', true))";

    fn deployment() -> Deployment {
        Deployment::new(
            "app_login",
            ["authenticated", "bot", "bot_installation"],
            [
                deployment::caller("app.user_id"),
                deployment::set("app.bot_list"),
            ],
        )
        .expect("a valid deployment")
    }

    fn engine() -> (Engine, TableId) {
        let db = crate::common::catalog(TEAMS);
        let notes = catalog_helpers::table_id::<Postgres>(&db, "team_notes")
            .expect("team_notes is in the catalog");
        let engine = SubscriptionEngine::new(db).with_deployment(deployment());
        (engine, notes)
    }

    /// `alice`'s subscription to the notes of team `t1`, reading as `role`
    /// when one is given.
    fn alice(consumer: u64, role: Option<&str>) -> SubscriptionRequest<subql::DefaultIds, Pg18> {
        role.map_or_else(
            || alice_unrequested(consumer),
            |role| stating(consumer, role, &[]),
        )
    }

    fn alice_unrequested(consumer: u64) -> SubscriptionRequest<subql::DefaultIds, Pg18> {
        SubscriptionRequest::new(consumer, TEAM_TERM)
            .subscriber(Value::String("alice".into()))
            .term_values(
                vec!["team_id"],
                rows_of("alice", vec![Value::String("t1".into())]),
            )
    }

    /// `alice`'s subscription reading as `role` with `settings` stated beside
    /// her identity.
    fn stating(
        consumer: u64,
        role: &str,
        settings: &[(&str, &str)],
    ) -> SubscriptionRequest<subql::DefaultIds, Pg18> {
        let mut stated = BTreeMap::from([("app.user_id".into(), "alice".into())]);
        stated.extend(
            settings
                .iter()
                .map(|(name, value)| ((*name).into(), (*value).into())),
        );
        alice_unrequested(consumer).request(subql::rlsish::Request {
            role: role.into(),
            settings: stated,
        })
    }

    fn note(id: &str, team: &str) -> Vec<Value<Postgres>> {
        vec![
            Value::Uuid(sql_values::postgres::PgUuid::parse(id).unwrap()),
            Value::String(team.into()),
            Value::String("bob".into()),
            Value::String("hello".into()),
        ]
    }

    /// Two subscriptions to one filter share its predicate, and the second,
    /// reading as a role the cap narrows, is planned for its own role rather
    /// than joining the plan made for the first.
    #[test]
    fn one_filter_is_served_for_one_role_and_refused_for_another() {
        {
            let (mut engine, notes) = engine();
            engine
                .register(alice(1, Some("authenticated")))
                .expect("the term registers for authenticated");
            let Err(RegisterError::MembershipTermRefused(reason)) =
                engine.register(alice(2, Some("bot")))
            else {
                panic!("the same filter must be refused for bot");
            };
            assert!(reason.contains("role bot"), "{reason}");
            assert_eq!(engine.subscription_count(), 1);

            let notifs = engine
                .consumers(&TestEvent::insert(
                    notes,
                    note("550e8400-e29b-41d4-a716-446655440000", "t1"),
                ))
                .unwrap();
            assert_eq!(notifs.inserted(), &[1], "only the authenticated subscriber");
        }

        {
            let (mut engine, notes) = engine();
            let described = engine
                .describe_terms(&alice(1, Some("authenticated")))
                .expect("the term is describable for authenticated");
            let [TermDescription::Membership(term)] = described.as_slice() else {
                panic!("one membership subquery, got {described:?}");
            };
            assert_eq!(term.member_table.name, "team_members");
            assert_eq!(term.member_subjects[0].column, "member_id");

            engine
                .register(alice(1, Some("authenticated")))
                .expect("the term registers for authenticated");
            let notifs = engine
                .consumers(&TestEvent::insert(
                    notes,
                    note("550e8400-e29b-41d4-a716-446655440000", "t1"),
                ))
                .unwrap();
            assert_eq!(notifs.inserted(), &[1]);
            let notifs = engine
                .consumers(&TestEvent::insert(
                    notes,
                    note("550e8400-e29b-41d4-a716-446655440001", "t2"),
                ))
                .unwrap();
            assert!(notifs.inserted().is_empty(), "alice is not a member of t2");
        }

        {
            for role in ["bot", "bot_installation"] {
                let reason = refused(&alice(1, Some(role)));
                assert!(
                    reason.contains("app.bot_list") && reason.contains("does not settle"),
                    "{role}: {reason}"
                );
                assert!(
                    reason.contains(&format!("reading as role {role}")),
                    "{role}: {reason}"
                );
            }
        }

        {
            let (mut engine, notes) = engine();
            engine
                .register(stating(
                    1,
                    "bot",
                    &[("app.bot_list", "notes:read,team_members:read")],
                ))
                .expect("the cap settles true for this request");
            let notifs = engine
                .consumers(&TestEvent::insert(
                    notes,
                    note("550e8400-e29b-41d4-a716-446655440000", "t1"),
                ))
                .unwrap();
            assert_eq!(notifs.inserted(), &[1]);
        }

        {
            let reason = refused(&stating(1, "bot", &[("app.bot_list", "notes:read")]));
            assert!(reason.contains("admit no member row"), "{reason}");
        }

        {
            let reason = refused(&alice(1, None));
            assert!(
                reason.contains("may not read the member columns")
                    && reason.contains("reading as role app_login"),
                "{reason}"
            );
        }
    }
}
