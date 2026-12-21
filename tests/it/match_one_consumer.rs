//! Read-only replay matching against live dispatch, one consumer through
//! `matches_consumer` and every consumer through `match_rows`.
#![expect(clippy::unwrap_used, reason = "Fixture failures must abort the test.")]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, ConsumerMatch, DefaultIds, NoCheckpoint, SubscriptionEngine,
    SubscriptionRequest, SubscriptionScope, TableId, UnansweredCell,
};

const DDL: &str =
    "CREATE TABLE t (id INT PRIMARY KEY, a BIGINT, b INT); CREATE TABLE s (id INT PRIMARY KEY);";
type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;
type Match = ConsumerMatch<DefaultIds, NoCheckpoint>;

fn build(specs: &[(u64, &str)]) -> (Engine, TableId) {
    let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let table = catalog_helpers::table_id::<Postgres, _>(&db, "t").unwrap();
    let mut engine = Engine::new(db);
    for &(consumer, sql) in specs {
        engine.register_select(consumer, sql).unwrap();
    }
    (engine, table)
}

fn row(a: Value<Postgres>, b: i64) -> Vec<Value<Postgres>> {
    vec![Value::Int(1), a, Value::Int(b)]
}

const fn flags(answer: &Match) -> (bool, bool, bool) {
    (answer.inserted(), answer.deleted(), answer.updated())
}

fn sorted(list: &[u64]) -> Vec<u64> {
    let mut sorted = list.to_vec();
    sorted.sort_unstable();
    sorted
}

// Query first so live dispatch still observes any state a replay must leave untouched.
fn parity(engine: &mut Engine, event: &TestEvent<Pg18>, consumer: u64) -> Match {
    let selected = engine.matches_consumer(event, consumer).unwrap();
    let rows = engine.match_rows(event).unwrap();
    let whole = engine.consumers(event).unwrap();
    assert_eq!(sorted(rows.inserted()), sorted(whole.inserted()));
    assert_eq!(sorted(rows.deleted()), sorted(whole.deleted()));
    assert_eq!(sorted(rows.updated()), sorted(whole.updated()));
    assert_eq!(rows.unanswered(), whole.unanswered());
    assert_eq!(rows.evaluation_failures(), whole.evaluation_failures());
    assert_eq!(rows.checkpoint(), whole.checkpoint());
    assert_eq!(rows.narrowings(), []);
    assert_eq!(
        flags(&selected),
        (
            whole.inserted().contains(&consumer),
            whole.deleted().contains(&consumer),
            whole.updated().contains(&consumer)
        )
    );
    assert_eq!(
        selected.unanswered().iter().collect::<Vec<_>>(),
        whole
            .unanswered()
            .iter()
            .filter(|item| item.consumer_id == consumer)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        selected.evaluation_failures().iter().collect::<Vec<_>>(),
        whole
            .evaluation_failures()
            .iter()
            .filter(|item| item.consumer_id == consumer)
            .collect::<Vec<_>>()
    );
    assert_eq!(selected.checkpoint(), whole.checkpoint());
    selected
}

#[test]
fn update_splits_all_four_view_transitions() {
    let (mut engine, table) = build(&[(1, "SELECT * FROM t WHERE a > 0")]);
    for (old, new, expected) in [
        (0, 5, (true, false, false)),
        (5, 0, (false, true, false)),
        (5, 6, (false, false, true)),
        (0, -1, (false, false, false)),
    ] {
        let event = TestEvent::update(table, row(Value::Int(old), 1), row(Value::Int(new), 1))
            .with_changed_columns([1u16]);
        assert_eq!(flags(&parity(&mut engine, &event, 1)), expected);
    }
    let (mut engine, table) = build(&[(1, "SELECT id, a FROM t WHERE a > 0")]);
    let event = TestEvent::update(table, row(Value::Int(5), 1), row(Value::Int(5), 2))
        .with_changed_columns([2u16]);
    assert_eq!(
        flags(&parity(&mut engine, &event, 1)),
        (false, false, false)
    );
}

#[test]
fn diagnostics_name_every_selected_binding_and_no_neighbours() {
    let (mut engine, table) = build(&[(2, "SELECT * FROM t WHERE a > 0")]);
    let mut ids = Vec::new();
    for scope in [SubscriptionScope::Durable, SubscriptionScope::Session(9)] {
        ids.push(
            engine
                .register(SubscriptionRequest::new(1, "SELECT * FROM t WHERE a > 0").scope(scope))
                .unwrap()
                .subscription_id,
        );
    }
    let selected = parity(
        &mut engine,
        &TestEvent::insert(table, row(Value::Missing, 0)),
        1,
    );
    assert_eq!(
        selected.unanswered(),
        ids.iter()
            .map(|&subscription_id| UnansweredCell {
                subscription_id,
                consumer_id: 1,
                column: 1
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(
        flags(&parity(
            &mut engine,
            &TestEvent::insert(table, row(Value::Int(5), 0)),
            1
        )),
        (true, false, false)
    );
    engine.unregister_session(9);
    assert_eq!(
        flags(&parity(
            &mut engine,
            &TestEvent::insert(table, row(Value::Int(5), 0)),
            1
        )),
        (true, false, false)
    );
    assert!(engine.unregister_subscription(ids[0]));
    engine
        .register_select(3, "SELECT * FROM t WHERE b > 0")
        .unwrap();
    let event = TestEvent::insert(table, row(Value::Int(5), 0));
    assert_eq!(
        flags(&parity(&mut engine, &event, 3)),
        (false, false, false)
    );
    assert!(parity(&mut engine, &event, 2).inserted());
    let event = TestEvent::insert(table, row(Value::Int(5), 5));
    assert_eq!(
        flags(&parity(&mut engine, &event, 1)),
        (false, false, false)
    );
    assert_eq!(flags(&parity(&mut engine, &event, 3)), (true, false, false));
}

#[test]
fn positioned_events_keep_the_checkpoint_for_matched_and_absent_consumers() {
    use pg_walstream::{ChangeEvent, ColumnValue, Lsn, RowData};
    use subql::{PgChangeEvent, PgCommitPosition, PgLsn, PgXid};
    let db = ParserDB::parse(
        &PostgreSqlDialect {},
        "CREATE TABLE items (id INT PRIMARY KEY);",
    )
    .unwrap();
    let mut engine: SubscriptionEngine<PgChangeEvent, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);
    engine
        .register_select(1, "SELECT * FROM items WHERE id > 0")
        .unwrap();
    let mut data = RowData::with_capacity(1);
    data.push("id".into(), ColumnValue::text("7"));
    let position = PgCommitPosition::new(PgLsn(0x100), PgXid(1), 1);
    let event = PgChangeEvent::new(
        ChangeEvent::insert("public", "items", 1, data, Lsn::new(0x100)),
        position,
    );
    for (consumer, inserted) in [(1, true), (99, false)] {
        let selected = engine.matches_consumer(&event, consumer).unwrap();
        assert_eq!(selected.inserted(), inserted);
        assert_eq!(selected.checkpoint(), Some(&position));
    }
}

#[cfg(feature = "membership-term")]
mod membership {
    use super::*;
    use subql::backend::Postgres;
    use subql::testing::deployment;
    const DDL: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY); CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY(project_id, user_id)); CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER, qty BIGINT);";
    const TERM: &str = "SELECT * FROM docs WHERE project_id IN (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true))";

    fn members(sql: &str) -> (Engine, TableId, TableId, Vec<u64>) {
        let db = deployment::db(DDL);
        let docs = catalog_helpers::table_id::<Postgres, _>(&db, "docs").unwrap();
        let membership = catalog_helpers::table_id::<Postgres, _>(&db, "project_members").unwrap();
        let mut engine = Engine::new(db).with_deployment(deployment::callers());
        let mut ids = Vec::new();
        for (consumer, user, project) in [(1, "alice", 7), (2, "bob", 9)] {
            ids.push(
                engine
                    .register(
                        SubscriptionRequest::new(consumer, sql)
                            .subscriber(Value::String(user.into()))
                            .term_values(
                                vec!["project_id"],
                                vec![(Value::String(user.into()), vec![Value::Int(project)])],
                            ),
                    )
                    .unwrap()
                    .subscription_id,
            );
        }
        (engine, docs, membership, ids)
    }

    #[test]
    fn match_rows_replays_a_withdrawn_admission_without_restoring_it() {
        let (mut engine, docs, membership, _) = members(TERM);
        let alice_on_9 = || vec![Value::Int(9), Value::String("alice".into())];
        let admission = TestEvent::insert(membership, alice_on_9());
        let withdrawal = TestEvent::delete(membership, alice_on_9());
        let probe = TestEvent::insert(docs, row(Value::Int(9), 3));
        let _ = engine.consumers(&admission).unwrap();
        let _ = engine.consumers(&withdrawal).unwrap();
        let replayed = engine.match_rows(&admission).unwrap();
        assert_eq!(replayed.narrowings(), []);
        assert_eq!(
            flags(&parity(&mut engine, &probe, 1)),
            (false, false, false),
            "alice left project 9 after the admission being replayed"
        );
        assert_eq!(engine.match_rows(&probe).unwrap().inserted(), [2]);
    }
}

#[cfg(feature = "membership-term")]
mod read_rule {
    use super::*;
    use subql::backend::{Pg18, Postgres};
    use subql::testing::deployment;

    const OWNER_DDL: &str =
        "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER, title TEXT);
         ALTER TABLE items ENABLE ROW LEVEL SECURITY;
         CREATE POLICY items_p ON items FOR ALL USING (
           owner = current_setting('app.user_id', true)
           OR owner = ANY(string_to_array(current_setting('app.subjects', true), ',')));";
    fn folding(ddl: &str) -> Engine {
        let db = deployment::db(ddl);
        Engine::new(db)
            .with_deployment(deployment::with_settings([deployment::set("app.subjects")]))
    }

    fn register_folded(engine: &mut Engine, request: SubscriptionRequest<DefaultIds, Pg18>) {
        let registered = engine.register(request).unwrap();
        assert!(registered.served().unwrap().read_rule_folded);
    }

    fn item(owner: &str, title: &str) -> Vec<Value<Postgres>> {
        vec![
            Value::Int(1),
            Value::String(owner.into()),
            Value::Int(7),
            Value::String(title.into()),
        ]
    }

    /// Both consumers share one predicate over the whole table, so the folded rule alone tells them apart.
    #[test]
    fn a_folded_rule_admits_each_consumer_as_the_whole_event_does() {
        let mut engine = folding(OWNER_DDL);
        let items = catalog_helpers::table_id::<Postgres, _>(engine.database(), "items").unwrap();
        for (consumer, user, subjects) in [(1, "alice", vec!["team:a"]), (2, "bob", vec![])] {
            register_folded(
                &mut engine,
                SubscriptionRequest::new(consumer, "SELECT * FROM items")
                    .subscriber(Value::String(user.into()))
                    .request(deployment::reading(user, &subjects))
                    .subjects(
                        subjects
                            .into_iter()
                            .map(|subject| Value::String(subject.into())),
                    ),
            );
        }
        assert_eq!(engine.predicate_count(items), 1);

        let none = (false, false, false);
        let inserted = (true, false, false);
        let deleted = (false, true, false);
        let updated = (false, false, true);
        let cases = [
            (TestEvent::insert(items, item("alice", "t")), inserted, none),
            (
                TestEvent::insert(items, item("team:a", "t")),
                inserted,
                none,
            ),
            (TestEvent::insert(items, item("carol", "t")), none, none),
            (
                TestEvent::update(items, item("alice", "t"), item("bob", "t"))
                    .with_changed_columns([1u16]),
                deleted,
                inserted,
            ),
            (
                TestEvent::update(items, item("bob", "t"), item("bob", "u"))
                    .with_changed_columns([3u16]),
                none,
                updated,
            ),
            (TestEvent::delete(items, item("bob", "u")), none, deleted),
        ];
        for (event, alice, bob) in cases {
            assert_eq!(flags(&parity(&mut engine, &event, 1)), alice, "{event:?}");
            assert_eq!(flags(&parity(&mut engine, &event, 2)), bob, "{event:?}");
        }
    }
}
