//! Caller-bound query interest intersected with the table's read rule.

use sql_traits::structs::Deployment;
use sql_traits::structs::ParserDB;

use std::sync::Arc;
use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::term::{TermCaller, TermDescription};
use subql::testing::{deployment, TestEvent};
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

use crate::common::store::{StoredEngine, TempStore};

const DDL: &str =
    "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER, title TEXT);
     ALTER TABLE items ENABLE ROW LEVEL SECURITY;
     CREATE POLICY items_p ON items FOR ALL USING (
       owner = current_setting('app.user_id', true)
       OR owner = ANY(string_to_array(current_setting('app.subjects', true), ',')));";

const RESTRICTIVE_DDL: &str =
    "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER, title TEXT);
     ALTER TABLE items ENABLE ROW LEVEL SECURITY;
     CREATE POLICY items_p ON items FOR ALL USING (
       owner = current_setting('app.user_id', true)
       OR owner = ANY(string_to_array(current_setting('app.subjects', true), ',')));
     CREATE POLICY items_shared ON items AS RESTRICTIVE FOR ALL USING (title = 'shared');";

const MEMBERSHIP_DDL: &str =
    "CREATE TABLE team_members(team_id INTEGER, user_id TEXT, PRIMARY KEY(team_id, user_id));
     CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER, title TEXT);
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
     CREATE POLICY docs_p ON docs FOR ALL USING (
       EXISTS (SELECT 1 FROM team_members
               WHERE team_members.team_id = docs.team_id
                 AND team_members.user_id = current_setting('app.user_id', true)));";

const OPEN_MEMBERSHIP_DDL: &str =
    "CREATE TABLE team_members(team_id INTEGER, user_id TEXT, PRIMARY KEY(team_id, user_id));
     CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER, title TEXT);
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
     CREATE POLICY docs_p ON docs FOR ALL USING (true);";

const FUNCTION_DDL: &str =
    "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER, title TEXT);
     ALTER TABLE items ENABLE ROW LEVEL SECURITY;
     CREATE FUNCTION item_is_mine(owner TEXT) RETURNS boolean LANGUAGE sql AS $$
       SELECT owner = current_setting('app.user_id', true)
     $$;
     CREATE POLICY items_p ON items FOR ALL USING (item_is_mine(owner));";

const ABAC_DDL: &str =
    "CREATE TABLE team_members(team_id INTEGER, user_id TEXT, PRIMARY KEY(team_id, user_id));
     CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER, status TEXT);
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
     CREATE POLICY docs_p ON docs FOR ALL USING (
       EXISTS (SELECT 1 FROM team_members
               WHERE team_members.team_id = docs.team_id
                 AND team_members.user_id = current_setting('app.user_id', true))
       AND docs.status LIKE 'active%');";

const QUERY: &str = "SELECT * FROM items";

const MEMBERS_QUERY: &str = "SELECT * FROM docs";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn deployment() -> Deployment {
    deployment::with_settings([deployment::set("app.subjects")])
}

fn parse(ddl: &str) -> ParserDB {
    deployment::db(ddl)
}

fn table_id(db: &ParserDB, name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres, _>(db, name).expect("the table is in the catalog")
}

fn engine_with(ddl: &str) -> (Engine, TableId) {
    let db = parse(ddl);
    let items = table_id(&db, "items");
    let engine = SubscriptionEngine::new(db).with_deployment(deployment());
    (engine, items)
}

fn stored_with(path: std::path::PathBuf, db: ParserDB) -> Engine {
    StoredEngine::with_storage(db, path)
        .expect("the store opens")
        .into_parts()
        .0
        .with_deployment(deployment())
}

fn for_user(consumer: u64, user: &str, subjects: &[&str]) -> SubscriptionRequest<DefaultIds, Pg18> {
    SubscriptionRequest::new(consumer, QUERY)
        .subscriber(Value::String(user.into()))
        .subjects(
            subjects
                .iter()
                .map(|subject| Value::String((*subject).into())),
        )
        .request(deployment::reading(user, subjects))
}

fn rows_of(
    subject: &str,
    values: Vec<Value<Postgres>>,
) -> Vec<(Value<Postgres>, Vec<Value<Postgres>>)> {
    values
        .into_iter()
        .map(|value| (Value::String(subject.into()), vec![value]))
        .collect()
}

/// An `items` row as the change stream carries it, `(id, owner, project_id, title)`.
fn item(id: i64, owner: &str, project: i64) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::String(owner.into()),
        Value::Int(project),
        Value::String("title".into()),
    ]
}

#[test]
fn the_rule_admits_the_row_to_only_the_callers_it_names() {
    let (mut engine, items) = engine_with(DDL);
    let registered = engine
        .register(for_user(1, "alice", &["team:a"]))
        .expect("the rule folds into the registration");
    assert!(
        registered
            .served()
            .expect("an in-process answer")
            .read_rule_folded,
        "the rule is in the registered predicate"
    );
    engine
        .register(for_user(2, "bob", &[]))
        .expect("the second caller registers");

    assert_eq!(
        engine.predicate_count(items),
        1,
        "the rule is caller-independent, so every caller shares the one predicate"
    );

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(1, "alice", 7)))
        .expect("dispatch runs");
    assert_eq!(notifs.inserted(), &[1], "the row names alice's identity");

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(2, "team:a", 7)))
        .expect("dispatch runs");
    assert_eq!(
        notifs.inserted(),
        &[1],
        "the row names a subject only alice's session holds"
    );

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(3, "bob", 7)))
        .expect("dispatch runs");
    assert_eq!(notifs.inserted(), &[2], "the row names bob's identity");

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(4, "carol", 7)))
        .expect("dispatch runs");
    assert!(
        notifs.inserted().is_empty(),
        "the row admits no registered caller and reaches nobody"
    );
}

#[test]
fn an_update_moving_the_owner_reports_both_sides_of_the_transfer() {
    let (mut engine, items) = engine_with(DDL);
    engine
        .register(for_user(1, "alice", &[]))
        .expect("alice registers");
    engine
        .register(for_user(2, "bob", &[]))
        .expect("bob registers");

    let moved = TestEvent::update(items, item(1, "alice", 7), item(1, "bob", 7))
        .with_changed_columns([1u16]);
    let notifs = engine.consumers(&moved).expect("dispatch runs");

    assert_eq!(notifs.inserted(), &[2], "the row moved into bob");
    assert_eq!(notifs.deleted(), &[1], "and out of alice, who is told");
    assert!(notifs.updated().is_empty(), "the row is nobody's update");
}

#[test]
fn a_key_only_transfer_leaves_every_caller_unanswered() {
    let (mut engine, items) = engine_with(DDL);
    engine
        .register(for_user(1, "alice", &[]))
        .expect("alice registers");
    engine
        .register(for_user(2, "bob", &[]))
        .expect("bob registers");

    let old = vec![
        Value::Int(1),
        Value::Missing,
        Value::Missing,
        Value::Missing,
    ];
    let moved = TestEvent::update(items, old, item(1, "bob", 7)).with_changed_columns([1u16]);
    let notifs = engine.consumers(&moved).expect("dispatch runs");

    assert!(
        notifs.inserted().is_empty(),
        "a caller may hold the row it cannot be told it lost"
    );
    assert!(
        notifs.deleted().is_empty(),
        "the old image cannot show the row leaving anyone"
    );
    assert!(
        notifs.updated().is_empty(),
        "an undecidable side is no transition"
    );

    let mut unanswered = notifs
        .unanswered()
        .iter()
        .map(|cell| (cell.consumer_id, cell.column))
        .collect::<Vec<_>>();
    unanswered.sort_unstable();
    assert_eq!(
        unanswered,
        vec![(1u64, 1u16), (2u64, 1u16)],
        "every caller read the owner the event does not carry"
    );
}

#[test]
fn a_restrictive_policy_intersects_the_union() {
    let (mut engine, items) = engine_with(RESTRICTIVE_DDL);
    let registered = engine
        .register(for_user(1, "alice", &[]))
        .expect("the rule folds into the registration");
    assert!(
        registered
            .served()
            .expect("an in-process answer")
            .read_rule_folded,
        "the barrier is in the registered predicate"
    );

    let titled = |id: i64, owner: &str, title: &str| {
        vec![
            Value::Int(id),
            Value::String(owner.into()),
            Value::Int(7),
            Value::String(title.into()),
        ]
    };

    let notifs = engine
        .consumers(&TestEvent::insert(items, titled(1, "alice", "shared")))
        .expect("dispatch runs");
    assert_eq!(
        notifs.inserted(),
        &[1],
        "the deployment's arm and the barrier both admit the row"
    );

    let notifs = engine
        .consumers(&TestEvent::insert(items, titled(2, "alice", "x")))
        .expect("dispatch runs");
    assert!(
        notifs.inserted().is_empty(),
        "the deployment's arm admits the row and the barrier refuses it"
    );

    let notifs = engine
        .consumers(&TestEvent::insert(items, titled(3, "bob", "shared")))
        .expect("dispatch runs");
    assert!(
        notifs.inserted().is_empty(),
        "the barrier admits the row and the deployment's arm names bob"
    );
}

#[test]
fn role_keywords_read_the_acting_role_not_a_same_named_column() {
    for keyword in [
        "current_role",
        "CURRENT_ROLE",
        "current_user",
        "user",
        "session_user",
    ] {
        let cases: [(String, &[u64]); 2] = [
            (format!("{keyword} = 'app_user'"), &[1, 2]),
            (
                format!(
                    "owner = current_setting('app.user_id', true) AND ({keyword} = 'app_user')"
                ),
                &[1],
            ),
        ];
        for (clause, admitted) in cases {
            let ddl = format!(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER, \"{}\" TEXT);
                 ALTER TABLE items ENABLE ROW LEVEL SECURITY;
                 CREATE POLICY items_p ON items FOR SELECT TO PUBLIC USING ({clause});",
                keyword.to_ascii_lowercase(),
            );
            let (mut engine, items) = engine_with(&ddl);
            for (consumer, user) in [(1, "alice"), (2, "bob")] {
                let registered = engine
                    .register(for_user(consumer, user, &[]))
                    .expect("the rule folds into the registration");
                assert!(
                    registered
                        .served()
                        .expect("an in-process answer")
                        .read_rule_folded,
                    "{clause}",
                );
            }

            let notifs = engine
                .consumers(&TestEvent::insert(items, item(1, "alice", 7)))
                .expect("dispatch runs");
            assert_eq!(notifs.inserted(), admitted, "{clause}");
        }
    }
}

#[test]
fn a_membership_rule_describes_its_seed_and_moves_its_admissions() {
    let db = parse(MEMBERSHIP_DDL);
    let docs = table_id(&db, "docs");
    let members = table_id(&db, "team_members");
    let engine: Engine = SubscriptionEngine::new(db).with_deployment(deployment());

    let described = engine
        .describe_terms(
            &SubscriptionRequest::new(1u64, MEMBERS_QUERY)
                .subscriber(Value::String("alice".into()))
                .request(deployment::reading("alice", &[])),
        )
        .expect("the plain query describes the rule's term");
    let [TermDescription::Membership(membership)] = described.as_slice() else {
        panic!("one membership seed read, got {described:?}")
    };
    assert_eq!(membership.pairs[0].column, "team_id");
    assert_eq!(membership.member_table.name, "team_members");
    assert_eq!(membership.member_subject, "user_id");
    assert_eq!(membership.caller, TermCaller::Identity);
    assert_eq!(membership.subject_kind, ScalarFamily::String);

    let mut engine = engine;
    let registered = engine
        .register(
            SubscriptionRequest::new(1u64, MEMBERS_QUERY)
                .subscriber(Value::String("alice".into()))
                .request(deployment::reading("alice", &[]))
                .term_values(vec!["team_id"], rows_of("alice", vec![Value::Int(7)])),
        )
        .expect("the seeded registration");
    assert!(
        registered
            .served()
            .expect("an in-process answer")
            .read_rule_folded,
        "the membership rule is in the registered predicate"
    );

    let doc = |id: i64, team: i64| {
        vec![
            Value::Int(id),
            Value::Int(team),
            Value::String("title".into()),
        ]
    };

    let notifs = engine
        .consumers(&TestEvent::insert(docs, doc(1, 7)))
        .expect("dispatch runs");
    assert_eq!(notifs.inserted(), &[1], "the row is in a team alice holds");

    let notifs = engine
        .consumers(&TestEvent::insert(docs, doc(2, 9)))
        .expect("dispatch runs");
    assert!(notifs.inserted().is_empty(), "team 9 is not alice's yet");

    let notifs = engine
        .consumers(&TestEvent::insert(
            members,
            vec![Value::Int(9), Value::String("alice".into())],
        ))
        .expect("dispatch runs");
    let [narrowing] = notifs.narrowings() else {
        panic!("the membership change narrows, got {notifs:?}")
    };
    assert_eq!(narrowing.subscription, registered.subscription_id);
    assert_eq!(narrowing.table, docs);
    assert_eq!(narrowing.columns, [1u16]);
    assert_eq!(narrowing.values, [Value::Int(9)]);
    assert!(narrowing.entered, "team 9 entered alice's set");

    let notifs = engine
        .consumers(&TestEvent::insert(docs, doc(3, 9)))
        .expect("dispatch runs");
    assert_eq!(
        notifs.inserted(),
        &[1],
        "the moved admission admits the row"
    );

    let notifs = engine
        .consumers(&TestEvent::delete(
            members,
            vec![Value::Int(9), Value::String("alice".into())],
        ))
        .expect("dispatch runs");
    let [narrowing] = notifs.narrowings() else {
        panic!("the withdrawal narrows, got {notifs:?}")
    };
    assert!(!narrowing.entered, "team 9 left alice's set");

    let notifs = engine
        .consumers(&TestEvent::insert(docs, doc(4, 9)))
        .expect("dispatch runs");
    assert!(
        notifs.inserted().is_empty(),
        "the withdrawn admission admits nobody"
    );
}

#[test]
fn followed_rules_judge_a_replacement_while_the_earlier_registration_keeps_its_fold() {
    let db = parse(MEMBERSHIP_DDL);
    let docs = table_id(&db, "docs");
    let mut engine: Engine = SubscriptionEngine::new(db).with_deployment(deployment());
    engine
        .register(
            SubscriptionRequest::new(1u64, MEMBERS_QUERY)
                .subscriber(Value::String("alice".into()))
                .request(deployment::reading("alice", &[]))
                .term_values(vec!["team_id"], rows_of("alice", vec![Value::Int(7)])),
        )
        .expect("alice registers under the membership rule");

    engine.follow_access_rules(Arc::new(parse(OPEN_MEMBERSHIP_DDL)));

    let bob = SubscriptionRequest::new(2u64, MEMBERS_QUERY)
        .subscriber(Value::String("bob".into()))
        .request(deployment::reading("bob", &[]));
    assert!(
        engine
            .describe_terms(&bob)
            .expect("the open rule describes")
            .is_empty(),
        "the followed rule names no membership"
    );
    engine
        .register(bob)
        .expect("bob registers under the followed rule");

    let notifs = engine
        .consumers(&TestEvent::insert(
            docs,
            vec![Value::Int(1), Value::Int(9), Value::String("title".into())],
        ))
        .expect("dispatch runs");
    assert_eq!(
        notifs.inserted(),
        &[2],
        "the followed rule admits team 9 to bob, and alice keeps the rule she was folded with"
    );

    let report = engine
        .unregister_query(1, MEMBERS_QUERY)
        .expect("the original SQL reaches the earlier fold");
    assert_eq!(
        report.removed_bindings, 1,
        "alice's registration is removed"
    );
    assert_eq!(engine.subscription_count(), 1, "bob's registration remains");
}

#[test]
fn unregistering_by_the_original_sql_after_a_restore() {
    let store = TempStore::new();
    let db = parse(DDL);
    let items = table_id(&db, "items");
    let mut engine = stored_with(store.path(), db);
    engine
        .register(for_user(1, "alice", &["team:a"]))
        .expect("alice registers");
    engine
        .register(for_user(2, "bob", &[]))
        .expect("bob registers");
    engine
        .snapshot_table(items)
        .expect("the snapshot writes the shard");
    drop(engine);

    let mut restored = store.open(parse(DDL));
    let notifs = restored
        .consumers(&TestEvent::insert(items, item(1, "alice", 7)))
        .expect("dispatch runs");
    assert_eq!(
        notifs.inserted(),
        &[1],
        "the restored fold admits its audience before the removal"
    );

    let report = restored
        .unregister_query(1, QUERY)
        .expect("the original SQL reaches the restored fold");
    assert_eq!(
        report.removed_bindings, 1,
        "the restored registration is removed"
    );
    assert_eq!(restored.subscription_count(), 1, "the other caller stays");

    let notifs = restored
        .consumers(&TestEvent::insert(items, item(2, "alice", 7)))
        .expect("dispatch runs");
    assert!(
        notifs.inserted().is_empty(),
        "the removed caller receives nothing"
    );

    let notifs = restored
        .consumers(&TestEvent::insert(items, item(3, "bob", 7)))
        .expect("dispatch runs");
    assert_eq!(
        notifs.inserted(),
        &[2],
        "the caller that stays keeps its audience"
    );
}

#[test]
fn restored_membership_watches_keep_current_grants_and_empty_claims() {
    let store = TempStore::new();
    let db = parse(MEMBERSHIP_DDL);
    let docs = table_id(&db, "docs");
    let members = table_id(&db, "team_members");
    let mut engine = stored_with(store.path(), db);
    let registered = engine
        .register(
            SubscriptionRequest::new(1u64, MEMBERS_QUERY)
                .subscriber(Value::String("alice".into()))
                .request(deployment::reading("alice", &[]))
                .term_values(
                    vec!["team_id"],
                    rows_of("alice", vec![Value::Int(7), Value::Int(9)]),
                ),
        )
        .expect("membership registration folds");
    assert!(
        registered
            .served()
            .expect("in-process registration")
            .read_rule_folded
    );
    let membership = |team| vec![Value::Int(team), Value::String("alice".into())];
    let doc = |team| {
        vec![
            Value::Int(1),
            Value::Int(team),
            Value::String("title".into()),
        ]
    };
    let withdrawn = engine
        .consumers(&TestEvent::delete(members, membership(7)))
        .expect("membership withdrawal dispatches");
    assert_eq!(withdrawn.narrowings().len(), 1);
    assert!(!withdrawn.narrowings()[0].entered);
    engine.snapshot_table(docs).expect("current grants persist");
    drop(engine);

    let mut restored = store.open(parse(MEMBERSHIP_DDL));
    assert_eq!(
        restored
            .consumers(&TestEvent::insert(docs, doc(7)))
            .expect("withdrawn team dispatches")
            .inserted(),
        &[] as &[u64]
    );
    assert_eq!(
        restored
            .consumers(&TestEvent::insert(docs, doc(9)))
            .expect("retained team dispatches")
            .inserted(),
        &[1]
    );
    let withdrawn = restored
        .consumers(&TestEvent::delete(members, membership(9)))
        .expect("restored watch withdraws the final grant");
    assert_eq!(withdrawn.narrowings().len(), 1);
    assert_eq!(
        withdrawn.narrowings()[0].subscription,
        registered.subscription_id
    );
    assert!(!withdrawn.narrowings()[0].entered);
    assert_eq!(
        restored
            .consumers(&TestEvent::insert(docs, doc(9)))
            .expect("final withdrawal dispatches")
            .inserted(),
        &[] as &[u64]
    );
    restored
        .snapshot_table(docs)
        .expect("empty admissions persist");
    drop(restored);

    let mut restored = store.open(parse(MEMBERSHIP_DDL));
    assert_eq!(
        restored
            .consumers(&TestEvent::insert(docs, doc(9)))
            .expect("empty state dispatches")
            .inserted(),
        &[] as &[u64]
    );
    let granted = restored
        .consumers(&TestEvent::insert(members, membership(11)))
        .expect("restored empty claim receives a new grant");
    assert_eq!(granted.narrowings().len(), 1);
    assert_eq!(
        granted.narrowings()[0].subscription,
        registered.subscription_id
    );
    assert!(granted.narrowings()[0].entered);
    assert_eq!(
        restored
            .consumers(&TestEvent::insert(docs, doc(11)))
            .expect("new grant dispatches")
            .inserted(),
        &[1]
    );
}

#[test]
fn a_function_rule_the_compiler_cannot_serve_keeps_query_only_matching() {
    const INTEREST: &str = "SELECT * FROM items WHERE project_id = $1";
    let (mut engine, items) = engine_with(FUNCTION_DDL);
    let registered = engine
        .register(
            SubscriptionRequest::new(1u64, INTEREST)
                .subscriber(Value::String("alice".into()))
                .binds(vec![Value::Int(7)]),
        )
        .expect("the registration falls back to the query");
    assert!(
        !registered
            .served()
            .expect("an in-process answer")
            .read_rule_folded,
        "a clause the indexed compiler cannot serve is not folded in"
    );
    engine
        .register(
            SubscriptionRequest::new(2u64, INTEREST)
                .subscriber(Value::String("bob".into()))
                .binds(vec![Value::Int(7)]),
        )
        .expect("the second caller registers");

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(1, "alice", 7)))
        .expect("dispatch runs");
    assert_eq!(
        notifs.inserted(),
        &[1, 2],
        "the query-only predicate admits the row to every caller"
    );
    let notifs = engine
        .consumers(&TestEvent::insert(items, item(2, "alice", 8)))
        .expect("dispatch runs");
    assert!(
        notifs.inserted().is_empty(),
        "the original bound interest excludes another project"
    );
}

/// The guard folds whichever pattern operator it is spelled with, since the
/// translator hands each over with its pattern cast to the column's type.
/// The `ILIKE` guard reads a byte-ordered column, since folding case under any
/// other collation is the locale's and never folds in.
#[test]
fn a_partial_grade_abac_rule_folds_when_the_floor_allows_it() {
    let byte_ordered_ilike = ABAC_DDL
        .replace(" LIKE ", " ILIKE ")
        .replace("status TEXT", "status TEXT COLLATE \"C\"");
    for ddl in [ABAC_DDL.to_string(), byte_ordered_ilike] {
        let db = parse(&ddl);
        let docs = table_id(&db, "docs");
        let mut engine: Engine = SubscriptionEngine::new(db).with_deployment(deployment());

        let described = engine
            .describe_terms(
                &SubscriptionRequest::new(1u64, MEMBERS_QUERY)
                    .subscriber(Value::String("alice".into()))
                    .request(deployment::reading("alice", &[])),
            )
            .expect("the plain query describes the rule's term");
        let [TermDescription::Membership(membership)] = described.as_slice() else {
            panic!("one membership seed read under {ddl}, got {described:?}")
        };
        assert_eq!(membership.pairs[0].column, "team_id");
        assert_eq!(membership.member_table.name, "team_members");
        assert_eq!(membership.member_subject, "user_id");
        assert_eq!(membership.caller, TermCaller::Identity);

        let registered = engine
            .register(
                SubscriptionRequest::new(1u64, MEMBERS_QUERY)
                    .subscriber(Value::String("alice".into()))
                    .request(deployment::reading("alice", &[]))
                    .term_values(vec!["team_id"], rows_of("alice", vec![Value::Int(7)])),
            )
            .expect("the seeded registration");
        assert!(
            registered
                .served()
                .expect("an in-process answer")
                .read_rule_folded,
            "a rule whose relationship half clears the floor folds in under {ddl}"
        );

        let doc = |id: i64, team: i64, status: &str| {
            vec![
                Value::Int(id),
                Value::Int(team),
                Value::String(status.into()),
            ]
        };

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(1, 7, "active")))
            .expect("dispatch runs");
        assert_eq!(
            notifs.inserted(),
            &[1],
            "the membership and the guard both hold under {ddl}"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(2, 7, "archived")))
            .expect("dispatch runs");
        assert!(
            notifs.inserted().is_empty(),
            "the attribute guard keeps its hold through the fold under {ddl}"
        );

        let notifs = engine
            .consumers(&TestEvent::insert(docs, doc(3, 9, "active")))
            .expect("dispatch runs");
        assert!(
            notifs.inserted().is_empty(),
            "the relationship half keeps its hold through the fold under {ddl}"
        );
    }
}

#[test]
fn a_batch_reregistration_of_a_live_caller_keeps_its_binding() {
    let (mut engine, items) = engine_with(DDL);
    let first = engine
        .register(for_user(1, "alice", &[]))
        .expect("alice registers");
    let first_served = first.served().expect("an in-process answer");
    assert!(
        first_served.read_rule_folded,
        "the fold reports on the first registration"
    );

    let results = engine.register_batch(vec![for_user(1, "alice", &[]), for_user(2, "bob", &[])]);
    let repeat = results[0].as_ref().expect("the repeat registers");
    assert_eq!(
        repeat.subscription_id, first.subscription_id,
        "the repeat keeps the live subscription's identity"
    );
    let repeat_served = repeat.served().expect("an in-process answer");
    assert!(
        !repeat_served.created_new_predicate,
        "the repeat creates no second predicate"
    );
    assert!(
        repeat_served.read_rule_folded,
        "the repeat still reports the fold"
    );
    assert_eq!(
        repeat_served.predicate_hash, first_served.predicate_hash,
        "the repeat binds the same predicate"
    );

    let bob = results[1].as_ref().expect("bob registers");
    assert_ne!(
        bob.subscription_id, first.subscription_id,
        "bob is a new subscription"
    );
    assert!(
        !bob.served()
            .expect("an in-process answer")
            .created_new_predicate,
        "bob shares the folded predicate rather than duplicating it"
    );
    assert_eq!(
        engine.predicate_count(items),
        1,
        "one predicate serves both callers"
    );
    assert_eq!(
        engine.subscription_count(),
        2,
        "the repeat adds no subscription"
    );

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(1, "alice", 7)))
        .expect("dispatch runs");
    assert_eq!(notifs.inserted(), &[1], "admission stays bound to alice");

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(2, "bob", 7)))
        .expect("dispatch runs");
    assert_eq!(notifs.inserted(), &[2], "and to bob, not to anyone else");

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(3, "carol", 7)))
        .expect("dispatch runs");
    assert!(
        notifs.inserted().is_empty(),
        "the row admits nobody registered"
    );
}
