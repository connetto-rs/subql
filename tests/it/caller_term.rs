//! A filter comparing a column to the caller directly, end to end: the
//! comparison compiles against the stated subscriber, so one predicate text
//! serves every subscriber and each changed row reaches exactly the one the
//! row names.
//!
//! The shape under test is `WHERE owner = current_setting('app.user_id', true)`,
//! the spelling Postgres row-level security resolves per connection. SubQL has
//! neither a connection nor a session, so the subscription states the identity
//! and the term seeds itself from it: no membership table, no seed read, and
//! nothing ever moves the set, because an identity does not change.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, DefaultIds, StatedTermRow, SubscriptionEngine, SubscriptionRequest, TableId,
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
     CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER, title TEXT);";

/// The caller comparison in the column-first spelling.
const CALLER: &str = "SELECT * FROM notes WHERE owner = current_setting('app.user_id', true)";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn engine() -> (Engine, TableId) {
    let db = crate::common::deployment_catalog(DDL);
    let notes =
        catalog_helpers::table_id::<Postgres>(&db, "notes").expect("notes is in the catalog");
    let engine = SubscriptionEngine::new(db)
        .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
    (engine, notes)
}

/// One subscription for `consumer`, filtering for `user`.
fn subscribe(consumer: u64, user: &str) -> SubscriptionRequest<DefaultIds, Pg18> {
    SubscriptionRequest::new(consumer, CALLER).subscriber(Value::String(user.into()))
}

/// A `notes` row: `(id, owner, project_id, title)`.
fn note(id: i64, owner: &str, project: i64) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::String(owner.into()),
        Value::Int(project),
        Value::String("title".into()),
    ]
}

/// An update that moves a row between owners is a delete for one subscriber and
/// an insert for the other, out of one evaluation of one shared predicate.
#[test]
fn an_update_moving_the_owner_reports_both_halves() {
    let (mut engine, notes) = engine();
    engine.register(subscribe(1, "alice")).unwrap();
    engine.register(subscribe(2, "bob")).unwrap();

    let moved = TestEvent::update(notes, note(1, "alice", 7), note(1, "bob", 7))
        .with_changed_columns([1u16]);
    let notifs = engine.consumers(&moved).unwrap();

    assert_eq!(notifs.inserted(), &[2], "the row moved to bob");
    assert_eq!(notifs.deleted(), &[1], "and away from alice, who is told");
    assert!(notifs.updated().is_empty(), "it changed for nobody else");
    let mut unowned = note(2, "alice", 7);
    unowned[1] = Value::Null;
    assert_eq!(
        engine
            .consumers(&TestEvent::insert(notes, unowned))
            .unwrap()
            .inserted(),
        [0_u64; 0]
    );
    let registered = engine.register_batch(vec![
        subscribe(3, "alice"),
        SubscriptionRequest::new(4, format!("{CALLER} AND project_id = 9"))
            .subscriber(Value::String("alice".into())),
    ]);
    let first = registered
        .into_iter()
        .next()
        .unwrap()
        .unwrap()
        .subscription_id;
    assert_eq!(
        engine
            .consumers(&TestEvent::insert(notes, note(3, "alice", 7)))
            .unwrap()
            .inserted(),
        &[1, 3]
    );
    assert!(engine.unregister_subscription(first));
    assert_eq!(
        engine
            .consumers(&TestEvent::insert(notes, note(4, "alice", 9)))
            .unwrap()
            .inserted(),
        &[1, 4]
    );
}

/// A caller comparison and a membership subquery compose in one filter, each
/// keeping its own semantics.
#[test]
fn a_caller_comparison_composes_with_a_membership_subquery() {
    let (mut engine, notes) = engine();
    let mixed = "SELECT * FROM notes WHERE owner = current_setting('app.user_id', true) \
         AND project_id IN (SELECT project_id FROM project_members \
         WHERE user_id = current_setting('app.user_id', true))";
    engine
        .register(
            SubscriptionRequest::new(1u64, mixed)
                .subscriber(Value::String("alice".into()))
                .term_values(vec!["project_id"], rows_of("alice", vec![Value::Int(7)])),
        )
        .unwrap();

    let notifs = engine
        .consumers(&TestEvent::insert(notes, note(1, "alice", 7)))
        .unwrap();
    assert_eq!(notifs.inserted(), &[1], "owned by alice, in her project");

    let notifs = engine
        .consumers(&TestEvent::insert(notes, note(2, "alice", 9)))
        .unwrap();
    assert!(
        notifs.inserted().is_empty(),
        "owned by alice, but project 9 is not hers"
    );

    let notifs = engine
        .consumers(&TestEvent::insert(notes, note(3, "bob", 7)))
        .unwrap();
    assert!(
        notifs.inserted().is_empty(),
        "in her project, but owned by bob"
    );
}

/// The set spelling as diesel renders it, with the setting key and the
/// separator arriving as binds rather than literals, registers and filters.
#[cfg(feature = "diesel-typed")]
mod typed {
    use super::{engine, note};
    use diesel::prelude::*;
    use diesel::sql_types::{Bool, Text};
    use subql::backend::{Pg18, Value};
    use subql::diesel_api::render_typed;
    use subql::term::{TermCaller, TermDescription};
    use subql::testing::TestEvent;
    use subql::SubscriptionRequest;

    diesel::table! {
        notes (id) {
            id -> Integer,
            owner -> Text,
            project_id -> Integer,
            title -> Text,
        }
    }

    diesel::define_sql_function! {
        fn current_setting(name: Text, missing_ok: Bool) -> Text
    }

    diesel::define_sql_function! {
        fn string_to_array(text: Text, separator: Text) -> Array<Text>
    }

    #[test]
    fn the_typed_api_reaches_the_set_spelling() {
        #[expect(
            deprecated,
            reason = "eq_any takes a list or a subquery, not an array expression"
        )]
        let query = notes::table.filter(notes::owner.eq(diesel::dsl::any(string_to_array(
            current_setting("app.subjects", true),
            ",",
        ))));
        let (sql, binds) = render_typed::<Pg18, diesel::pg::Pg, _>(&query).unwrap();
        assert!(
            sql.contains("= ANY(string_to_array(current_setting($1, $2), $3))"),
            "{sql}"
        );

        let (mut engine, notes_id) = engine();
        let request = || {
            SubscriptionRequest::new(1u64, sql.clone())
                .binds(binds.clone())
                .subjects([Value::String("key:a".into())])
        };
        let described = engine.describe_terms(&request()).unwrap();
        let [TermDescription::Caller(caller)] = described.as_slice() else {
            panic!("one caller comparison, got {described:?}");
        };
        assert_eq!(caller.caller, TermCaller::Subjects);

        engine.register(request()).unwrap();
        engine
            .register(
                SubscriptionRequest::new(2u64, sql)
                    .binds(binds)
                    .subjects(std::iter::empty()),
            )
            .unwrap();
        super::uuid_caller::subject_sets();
        let notifs = engine
            .consumers(&TestEvent::insert(notes_id, note(1, "key:a", 7)))
            .unwrap();
        assert_eq!(notifs.inserted(), &[1]);
        let notifs = engine
            .consumers(&TestEvent::insert(notes_id, note(2, "alice", 7)))
            .unwrap();
        assert!(
            notifs.inserted().is_empty(),
            "the identity is not in the set"
        );
    }
}

mod refusals {
    use super::engine;
    use subql::backend::{Pg18, Value};
    use subql::{DefaultIds, SubscriptionRequest, Tier};

    /// A truth test or a null-safe equality over a caller comparison can negate
    /// it, as `IS NOT TRUE` does, so neither is served in process.
    #[test]
    fn a_caller_comparison_under_a_truth_test_is_not_served_in_process() {
        for sql in [
            "SELECT * FROM notes WHERE (owner = current_setting('app.user_id', true)) IS NOT TRUE",
            "SELECT * FROM notes WHERE (owner = current_setting('app.user_id', true)) IS TRUE",
            "SELECT * FROM notes WHERE (owner = current_setting('app.user_id', true)) \
             IS DISTINCT FROM true",
            // The right operand is read as closely as the left.
            "SELECT * FROM notes WHERE false IS DISTINCT FROM \
             (owner = current_setting('app.user_id', true))",
            // The set spelling is a caller comparison too.
            "SELECT * FROM notes WHERE (owner = ANY(string_to_array(\
             current_setting('app.subjects', true), ','))) IS NOT TRUE",
            "SELECT * FROM notes WHERE (owner = ANY(string_to_array(\
             current_setting('app.subjects', true), ','))) IS DISTINCT FROM true",
        ] {
            let (mut engine, _) = engine();
            let spec = SubscriptionRequest::<DefaultIds, Pg18>::new(1u64, sql)
                .subscriber(Value::String("alice".into()))
                .subjects([Value::String("alice".into())]);
            let registered = engine
                .register(spec)
                .expect("a shape the evaluator refuses is re-read, not turned away");
            assert!(
                !matches!(registered.tier, Tier::InProcess(_)),
                "{sql} got {:?}",
                registered.tier
            );
            let reason = registered
                .not_served_because
                .map(|reason| reason.to_string())
                .expect("a read tier says why");
            assert!(
                reason.contains("membership subquery or a comparison to the caller"),
                "{sql} names the hazard: {reason}"
            );
        }
        for sql in [
            "SELECT * FROM notes WHERE NOT (owner = current_setting('app.user_id', true))",
            "SELECT * FROM notes WHERE lower(owner) = current_setting('app.user_id', true)",
        ] {
            let (mut engine, _) = engine();
            let registered = engine
                .register(
                    SubscriptionRequest::new(1, sql).subscriber(Value::String("alice".into())),
                )
                .unwrap();
            assert!(!matches!(registered.tier, Tier::InProcess(_)));
            assert!(matches!(
                registered.not_served_because,
                Some(subql::NotServed::UnsupportedSql(_))
            ));
        }
    }
}

mod describe_terms {
    use super::engine;
    use subql::backend::ScalarFamily;
    use subql::SubscriptionRequest;

    /// A mixed filter describes both halves: the membership subquery with its
    /// seed read, and the caller comparison with the kind to build the
    /// subscriber at.
    #[test]
    fn describe_terms_names_both_halves_of_a_mixed_filter() {
        let (engine, _) = engine();
        let mixed = "SELECT * FROM notes WHERE owner = current_setting('app.user_id', true) \
         AND project_id IN (SELECT project_id FROM project_members \
         WHERE user_id = current_setting('app.user_id', true))";
        let described = engine
            .describe_terms(&SubscriptionRequest::new(1u64, mixed))
            .unwrap();
        assert_eq!(described.len(), 2, "one entry per term");
        let membership = described
            .iter()
            .find_map(|term| match term {
                subql::term::TermDescription::Membership(membership) => Some(membership),
                subql::term::TermDescription::Caller(_) => None,
            })
            .expect("the subquery is described with its seed read");
        assert_eq!(
            membership.pairs[0].column, "project_id",
            "the subquery's compared column"
        );
        let caller = described
            .iter()
            .find_map(|term| match term {
                subql::term::TermDescription::Caller(caller) => Some(caller),
                subql::term::TermDescription::Membership(_) => None,
            })
            .expect("the caller comparison is described with its kind");
        assert_eq!(caller.columns[0].column, "owner");
        assert_eq!(caller.columns[0].kind, ScalarFamily::String);
        let mut compiled = engine;
        assert!(compiled
            .register(
                SubscriptionRequest::new(1, super::CALLER)
                    .subscriber(subql::backend::Value::Float(1.0))
            )
            .is_err());
        assert!(compiled
            .describe_terms(&SubscriptionRequest::new(
                1,
                "SELECT * FROM notes WHERE owner = current_setting('app.undeclared', true)",
            ))
            .is_err());
        let absent: super::Engine = subql::SubscriptionEngine::new(compiled.database().clone());
        assert!(absent
            .describe_terms(&SubscriptionRequest::new(1, super::CALLER))
            .is_err());
        compiled.register(super::subscribe(2, "alice")).unwrap();
        super::uuid_caller::descriptions();
    }
}

/// A caller declared as `uuid`, read the way PostgreSQL types it: cast to the
/// declared type, alone or behind `NULLIF(<read>, '')`.
mod uuid_caller {
    use super::Engine;
    use sql_traits::structs::{SessionSetting, SetPacking, SettingValue};
    use sqlparser::ast::DataType;

    use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
    use subql::term::{TermCaller, TermDescription};
    use subql::testing::{deployment, TestEvent};
    use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

    const DDL: &str = "CREATE TABLE project_members(project_id INTEGER, user_id UUID, PRIMARY KEY(project_id, user_id));
         CREATE TABLE notes(id INTEGER PRIMARY KEY, owner UUID, project_id INTEGER, title TEXT);";

    const ALICE: &str = "550e8400-e29b-41d4-a716-446655440000";
    const BOB: &str = "550e8400-e29b-41d4-a716-446655440001";

    const READS: [&str; 5] = [
        "current_setting('app.user_id', true)::uuid",
        "CAST(current_setting('app.user_id', true) AS uuid)",
        "NULLIF(current_setting('app.user_id', true), '')::uuid",
        "(current_setting('app.user_id'::text, true))::uuid",
        "(NULLIF(current_setting('app.user_id'::text, true), ''::text))::uuid",
    ];

    fn engine() -> (Engine, TableId) {
        let db = crate::common::deployment_catalog(DDL);
        let notes =
            catalog_helpers::table_id::<Postgres>(&db, "notes").expect("notes is in the catalog");
        let engine = SubscriptionEngine::new(db).with_deployment(deployment::with_settings([
            SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Uuid))
                .expect("a caller setting"),
            SessionSetting::value(
                "app.subjects",
                SettingValue::Set {
                    element: DataType::Uuid,
                    packing: SetPacking::Delimited(",".to_string()),
                },
            )
            .expect("a set setting"),
        ]));
        (engine, notes)
    }

    pub(super) fn descriptions() {
        let (engine, _) = engine();
        let correct =
            "SELECT * FROM notes WHERE owner = current_setting('app.user_id', true)::uuid";
        assert_eq!(
            described_caller(&engine, correct).columns[0].kind,
            ScalarFamily::Uuid
        );
        let wrong =
            "SELECT * FROM notes WHERE owner = current_setting('app.user_id', true)::integer";
        assert!(engine
            .describe_terms(&SubscriptionRequest::new(1, wrong))
            .is_err());
        let membership = "SELECT * FROM notes WHERE project_id IN (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true)::uuid)";
        assert!(matches!(
            engine
                .describe_terms(&SubscriptionRequest::new(1, membership))
                .unwrap()
                .as_slice(),
            [TermDescription::Membership(_)]
        ));
    }

    #[cfg(feature = "diesel-typed")]
    pub(super) fn subject_sets() {
        let (mut engine, notes) = engine();
        let statement = "SELECT * FROM notes WHERE owner = ANY(string_to_array(current_setting('app.subjects', true), ',')::uuid[])";
        engine
            .register(SubscriptionRequest::new(1, statement).subjects([uuid(ALICE)]))
            .unwrap();
        engine
            .register(SubscriptionRequest::new(2, statement).subjects(std::iter::empty()))
            .unwrap();
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(notes, note(1, ALICE)))
                .unwrap()
                .inserted(),
            &[1]
        );
        assert_eq!(
            engine
                .consumers(&TestEvent::insert(notes, note(2, BOB)))
                .unwrap()
                .inserted(),
            [0_u64; 0]
        );
    }

    fn uuid(text: &str) -> Value<Postgres> {
        Value::Uuid(sql_values::postgres::PgUuid::parse(text).unwrap())
    }

    fn note(id: i64, owner: &str) -> Vec<Value<Postgres>> {
        vec![
            Value::Int(id),
            uuid(owner),
            Value::Int(7),
            Value::String("hello".into()),
        ]
    }

    /// The one caller comparison `sql` describes.
    fn described_caller(engine: &Engine, sql: &str) -> subql::term::CallerTermDescription {
        let described = engine
            .describe_terms(&SubscriptionRequest::<DefaultIds, Pg18>::new(1u64, sql))
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        match <[TermDescription; 1]>::try_from(described) {
            Ok([TermDescription::Caller(caller)]) => caller,
            other => panic!("{sql}: one caller comparison, got {other:?}"),
        }
    }

    #[test]
    fn a_cast_caller_read_is_served_as_the_caller() {
        let comparisons = READS
            .iter()
            .flat_map(|read| [format!("owner = {read}"), format!("{read} = owner")]);
        for comparison in comparisons {
            let sql = format!("SELECT * FROM notes WHERE {comparison}");
            let (mut engine, notes) = engine();
            let caller = described_caller(&engine, &sql);
            assert_eq!(caller.columns[0].column, "owner", "{sql}");
            assert_eq!(caller.caller, TermCaller::Identity, "{sql}");
            assert_eq!(caller.columns[0].kind, ScalarFamily::Uuid, "{sql}");

            engine
                .register(SubscriptionRequest::new(1u64, sql.as_str()).subscriber(uuid(ALICE)))
                .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            let notifs = engine
                .consumers(&TestEvent::insert(notes, note(1, ALICE)))
                .unwrap();
            assert_eq!(notifs.inserted(), &[1], "{sql}: the row names alice");
            let notifs = engine
                .consumers(&TestEvent::insert(notes, note(2, BOB)))
                .unwrap();
            assert!(notifs.inserted().is_empty(), "{sql}: the row names bob");
        }
    }
}
