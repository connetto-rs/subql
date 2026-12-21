//! A membership subquery, end to end: two subscribers share one filter and one
//! compiled predicate, and each changed row reaches only the subscribers the
//! relationship admits.
//!
//! The filter under test is the shape the whole feature exists for: `docs`
//! filtered on membership of the project the document belongs to, where the
//! discriminating value lives on neither the subscribed row nor the subscriber.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, DefaultIds, RegisterError, SubscriptionEngine, SubscriptionRequest, TableId,
};

/// One-wide value rows granted by `subject`, the shape the tuple-stating API
/// takes for the ordinary single-column term.
fn rows_of(
    subject: &str,
    values: Vec<Value<Postgres>>,
) -> Vec<(Value<Postgres>, Vec<Value<Postgres>>)> {
    values
        .into_iter()
        .map(|value| (Value::String(subject.into()), vec![value]))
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

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn engine() -> (Engine, TableId) {
    let db = deployment::db(DDL);
    let docs =
        catalog_helpers::table_id::<Postgres, _>(&db, "docs").expect("docs is in the catalog");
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
        .map(|(subject, project)| (Value::String((*subject).into()), vec![Value::Int(*project)]))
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
fn one_update_is_an_insert_for_one_subscriber_and_a_delete_for_another() {
    let (mut engine, docs) = engine();
    engine.register(subscribe(1, "alice", &[7])).unwrap();
    engine.register(subscribe(2, "bob", &[9])).unwrap();
    engine.register(subscribe(3, "carol", &[7, 9])).unwrap();

    let moved =
        TestEvent::update(docs, doc(1, 7, "spec"), doc(1, 9, "spec")).with_changed_columns([1u16]);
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
    let (mut engine, docs) = engine();
    let subquery = "(SELECT project_id FROM project_members \
         WHERE user_id = current_setting('app.user_id', true))";
    let forward = format!("SELECT * FROM docs WHERE project_id IN {subquery} AND a IN {subquery}");
    let reversed = format!("SELECT * FROM docs WHERE a IN {subquery} AND project_id IN {subquery}");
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

    // A `docs` row: `(id, project_id, title, score, a)`.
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

mod refusals {
    use super::{engine, refusal, TERM};

    use subql::backend::Value;

    use subql::SubscriptionRequest;

    /// A stated row has to name a subject the caller holds, because that is
    /// what a later membership change withdraws it through. A row granted by
    /// nobody the caller holds could never be taken away.
    #[test]
    fn a_stated_row_granted_by_an_unheld_subject_is_refused() {
        let (mut engine, _) = engine();
        let reason = refusal(
            &mut engine,
            SubscriptionRequest::new(1u64, TERM)
                .subscriber(Value::String("alice".into()))
                .term_values(
                    vec!["project_id"],
                    vec![(Value::String("bob".into()), vec![Value::Int(7)])],
                ),
        );
        assert!(
            reason.contains("does not name the caller by"),
            "the refusal should name the subject the caller does not hold, got {reason:?}"
        );
    }
}

mod changed_membership {
    use super::{doc, engine, subscribe, subscribe_as, Engine, SET_TERM};
    use subql::backend::{Postgres, Value};

    use subql::testing::TestEvent;
    use subql::{catalog_helpers, SubscriptionRequest, SubscriptionScope, TableId};

    /// The membership table, and a row of it: `(project_id, user_id)`.
    fn members_table(engine: &Engine) -> TableId {
        catalog_helpers::table_id::<Postgres, _>(engine.database(), "project_members")
            .expect("project_members is in the catalog")
    }

    fn membership(project: i64, user: &str) -> Vec<Value<Postgres>> {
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

    /// A membership moving from one project to another is one departure and one
    /// arrival, reported as both.
    #[test]
    fn an_updated_membership_row_reports_both_halves() {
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

    /// The case a caller holding several subjects exists for: two of them grant
    /// the same project, and one of them losing its membership must not take
    /// the project away, because the other still grants it. Nothing would ever
    /// give it back, so the loss would be permanent.
    #[test]
    fn a_value_two_subjects_grant_survives_one_of_them_leaving() {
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
                        vec![(Value::String("key:b".into()), vec![Value::Int(11)])],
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
    use super::{engine, rows_of, Engine, TERM};

    use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
    use subql::term::TermCaller;

    use subql::testing::{deployment, TestEvent};
    use subql::{catalog_helpers, SubscriptionEngine, SubscriptionRequest, Tier};

    /// Registration consumes the seed, so a caller that cannot ask what to seed can
    /// only guess. This is that question, and the answer names the read in the
    /// catalog's own words.
    #[test]
    fn describe_terms_names_what_a_seed_read_needs() {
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
        assert_eq!(
            term.member_table.schema, None,
            "declared in no explicit schema"
        );
        assert_eq!(term.member_table.name, "project_members");
        assert!(
            term.dependencies.is_empty() && !term.reads_clock,
            "a member row alone says whom it admits"
        );
        assert_eq!(pair.member_key, "project_id");
        assert_eq!(term.member_subject, "user_id");
        assert_eq!(
            term.subject_kind,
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
    fn describe_terms_refuses_exactly_what_register_refuses() {
        let member = "(SELECT project_id FROM project_members WHERE user_id = \
                  current_setting('app.user_id', true))";
        for sql in [
        // An aggregate cannot carry a term.
        format!("SELECT COUNT(*) FROM docs WHERE project_id IN {member}"),
        // A float column cannot key the lookup.
        format!("SELECT * FROM docs WHERE score IN {member}"),
        // Text compared against an integer key.
        format!("SELECT * FROM docs WHERE title IN {member}"),
        // Two distinct subqueries comparing one column. Identical text collapses
        // to one slot instead, so the two have to differ to reach the refusal.
        format!(
            "SELECT * FROM docs WHERE project_id IN {member} AND project_id IN (SELECT \
             project_id FROM project_members WHERE user_id = 'x')"
        ),
        // A relationship naming no caller, since the inner filter names nobody.
        "SELECT * FROM docs WHERE project_id IN (SELECT project_id FROM project_members WHERE \
         user_id = 'someone-else')"
            .to_string(),
        // Outside SubQL's statement shape, refused before any term is seen.
        format!("SELECT * FROM docs d JOIN projects p ON p.id = d.project_id WHERE d.project_id IN {member}"),
        // A joined membership subquery, refused by the bounded form before the
        // relationship is ever classified. Same rule as the outer statement, so
        // no caller can be told to seed a shape registration will not take.
        "SELECT * FROM docs WHERE project_id IN (SELECT pm.project_id FROM project_members pm \
         JOIN projects p ON p.id = pm.project_id WHERE pm.user_id = \
         current_setting('app.user_id', true))"
            .to_string(),
    ] {
        refuses_alike(&sql);
    }
    }

    /// A quoted `"ProjectId"` is described under the name PostgreSQL stores,
    /// and values stated under that name bind to it, never to the unquoted
    /// `projectid` beside it.
    #[test]
    fn a_quoted_mixed_case_compared_column_takes_the_values_stated_as_described() {
        const QUOTED_DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE reports(id INTEGER PRIMARY KEY, \"ProjectId\" INTEGER, projectid INTEGER);";
        const QUOTED_TERM: &str = "SELECT * FROM reports WHERE \"ProjectId\" IN \
         (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";

        let db = deployment::db(QUOTED_DDL);
        let reports = catalog_helpers::table_id::<Postgres, _>(&db, "reports")
            .expect("reports is in the catalog");
        let mut engine: Engine = SubscriptionEngine::new(db)
            .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
        let request =
            SubscriptionRequest::new(1u64, QUOTED_TERM).subscriber(Value::String("alice".into()));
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

    /// A quoted mixed-case membership table under a schema resolves back by
    /// its stored spelling rather than a folded one.
    #[test]
    fn a_quoted_membership_table_under_a_schema_resolves_to_itself() {
        const QUOTED_DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY);
         CREATE SCHEMA org;
         CREATE TABLE org.\"Members\"(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE org.members(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT);";
        const QUOTED_TERM: &str = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM org.\"Members\" WHERE user_id = current_setting('app.user_id', true))";

        let catalog = deployment::db(QUOTED_DDL);
        let engine: Engine = SubscriptionEngine::new(deployment::db(QUOTED_DDL))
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
            catalog_helpers::stored_table_id::<Pg18, _>(&catalog, &term.member_table),
            catalog_helpers::table_id::<Postgres, _>(&catalog, "org.\"Members\""),
        );
    }
}

/// A membership table with row-level security, read by a subscriber that states
/// the role it reads as. The policies are the ones a deployment enabling
/// row-level security on every table writes: one open permissive policy, and a
/// restrictive cap on the `bot` role and the roles inheriting it.
mod acting_role {
    use super::{rows_of, Engine};
    use sql_traits::structs::{Deployment, ParserDB};
    use sqlparser::dialect::PostgreSqlDialect;
    use std::collections::BTreeMap;
    use subql::backend::{Pg18, Postgres, Value};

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
        let db = ParserDB::parse(&PostgreSqlDialect {}, TEAMS).expect("the fixture parses");
        let notes = catalog_helpers::table_id::<Postgres, _>(&db, "team_notes")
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
}
