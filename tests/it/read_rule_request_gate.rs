//! A read rule carrying a clause that reads only the request, settled from the
//! settings the registration's request states.

use std::collections::BTreeMap;

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::rlsish::Request;
use subql::testing::{deployment, TestEvent};
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

const CAPPED: &str = "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT);
     ALTER TABLE items ENABLE ROW LEVEL SECURITY;
     CREATE POLICY items_p ON items FOR ALL USING (
       owner = current_setting('app.user_id', true)
       OR owner = ANY(string_to_array(current_setting('app.subjects', true), ',')));
     CREATE POLICY items_cap_read ON items AS RESTRICTIVE FOR SELECT USING (
       'items:read' = ANY(string_to_array(current_setting('app.bot_list', true), ','))
       OR '*' = ANY(string_to_array(current_setting('app.bot_list', true), ',')));";

const MODED: &str = "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT);
     ALTER TABLE items ENABLE ROW LEVEL SECURITY;
     CREATE POLICY items_p ON items FOR ALL USING (
       owner = current_setting('app.user_id', true)
       OR (owner = 'shared' AND current_setting('app.mode', true) = 'main'));";

type Engine = SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB>;

fn engine_with(ddl: &str) -> (Engine, TableId) {
    let db = deployment::db(ddl);
    let items = catalog_helpers::table_id::<Postgres, _>(&db, "items").expect("items exists");
    let engine = SubscriptionEngine::new(db, PostgreSqlDialect {}).with_deployment(
        deployment::with_settings([
            deployment::set("app.subjects"),
            deployment::set("app.bot_list"),
            deployment::scalar("app.mode"),
        ]),
    );
    (engine, items)
}

/// The fixture role reading with `settings` set.
fn reading(settings: &[(&str, &str)]) -> Request {
    Request {
        role: deployment::ROLE.into(),
        settings: settings
            .iter()
            .map(|&(name, value)| (name.into(), value.into()))
            .collect::<BTreeMap<_, _>>(),
    }
}

/// Alice, in team `a`, reading with `settings` set beside her identity.
fn alice(consumer: u64, settings: &[(&str, &str)]) -> SubscriptionRequest<DefaultIds, Postgres> {
    let mut stated = vec![("app.user_id", "alice"), ("app.subjects", "team:a")];
    stated.extend_from_slice(settings);
    SubscriptionRequest::new(consumer, "SELECT * FROM items")
        .subscriber(Value::String("alice".into()))
        .subjects([Value::String("team:a".into())])
        .request(reading(&stated))
}

/// Register `request` and answer whether its read rule folded.
fn folded(engine: &mut Engine, request: SubscriptionRequest<DefaultIds, Postgres>) -> bool {
    engine
        .register(request)
        .expect("registers")
        .served()
        .expect("served in process")
        .read_rule_folded
}

/// The consumers an insert of an `items` row owned by `owner` reaches.
fn reached(engine: &mut Engine, items: TableId, id: i64, owner: &str) -> Vec<u64> {
    engine
        .consumers(&TestEvent::insert(
            items,
            vec![Value::Int(id), Value::String(owner.into())],
        ))
        .expect("dispatch runs")
        .inserted()
        .to_vec()
}

/// PostgreSQL reads an empty `app.bot_list` as no element, which the cap's
/// `= ANY` admits nothing over, and splits a listed value on its commas.
#[test]
fn a_stated_bot_list_settles_the_cap_as_postgres_reads_it() {
    let cases: [(&str, &[u64]); 5] = [
        ("*", &[1]),
        ("items:read", &[1]),
        ("notes:read,items:read", &[1]),
        ("notes:read", &[]),
        ("", &[]),
    ];
    for (bot_list, admitted) in cases {
        let (mut engine, items) = engine_with(CAPPED);
        assert!(
            folded(&mut engine, alice(1, &[("app.bot_list", bot_list)])),
            "a bot list {bot_list:?} settles the cap"
        );
        assert_eq!(
            reached(&mut engine, items, 1, "alice"),
            admitted,
            "{bot_list:?}"
        );
        assert_eq!(
            reached(&mut engine, items, 2, "team:a"),
            admitted,
            "{bot_list:?}"
        );
        assert!(
            reached(&mut engine, items, 3, "carol").is_empty(),
            "{bot_list:?}"
        );
    }
}

#[test]
fn callers_the_cap_settles_apart_keep_apart_predicates() {
    let (mut engine, items) = engine_with(CAPPED);
    assert!(folded(&mut engine, alice(1, &[("app.bot_list", "*")])));
    assert!(folded(
        &mut engine,
        SubscriptionRequest::new(2, "SELECT * FROM items")
            .subscriber(Value::String("bob".into()))
            .request(reading(&[
                ("app.user_id", "bob"),
                ("app.bot_list", "notes:read")
            ]))
    ));

    assert_eq!(reached(&mut engine, items, 1, "alice"), [1]);
    assert!(
        reached(&mut engine, items, 2, "bob").is_empty(),
        "bob's bot list holds no read on items"
    );
}

#[test]
fn a_registration_stating_no_request_keeps_query_only_matching() {
    let (mut engine, _) = engine_with(CAPPED);
    assert!(
        !folded(
            &mut engine,
            SubscriptionRequest::new(1, "SELECT * FROM items")
                .subscriber(Value::String("alice".into()))
        ),
        "no role says whose rule applies, so the rule stays out"
    );
}

#[test]
fn a_request_scalar_inside_a_permissive_arm_settles_too() {
    for (mode, admitted) in [("main", &[1u64][..]), ("draft", &[])] {
        let (mut engine, items) = engine_with(MODED);
        assert!(
            folded(&mut engine, alice(1, &[("app.mode", mode)])),
            "a stated mode {mode} settles the arm"
        );
        assert_eq!(reached(&mut engine, items, 1, "alice"), [1], "{mode}");
        assert_eq!(reached(&mut engine, items, 2, "shared"), admitted, "{mode}");
    }
}

/// A restrictive policy reading another table leaves a clause subql cannot
/// compile, so the rule stays out with or without the cap beside it.
#[test]
fn a_blocklist_beside_the_cap_is_judged_as_without_it() {
    const BLOCKS: &str = "CREATE TABLE blocks(item_id INTEGER, user_id TEXT, PRIMARY KEY (item_id, user_id));
     CREATE POLICY items_unblocked ON items AS RESTRICTIVE FOR SELECT USING (
       NOT EXISTS (SELECT 1 FROM blocks b
                   WHERE b.item_id = items.id AND b.user_id = current_setting('app.user_id', true)));";
    let (mut uncapped, uncapped_items) = engine_with(&format!(
        "{} {BLOCKS}",
        CAPPED
            .split_once("CREATE POLICY items_cap_read")
            .expect("the cap")
            .0
    ));
    let (mut capped, capped_items) = engine_with(&format!("{CAPPED} {BLOCKS}"));
    assert_eq!(
        folded(&mut capped, alice(1, &[("app.bot_list", "*")])),
        folded(&mut uncapped, alice(1, &[])),
    );
    assert_eq!(reached(&mut capped, capped_items, 1, "alice"), [1]);
    assert_eq!(reached(&mut uncapped, uncapped_items, 1, "alice"), [1]);
}

#[test]
fn a_cap_two_policies_repeat_settles_as_one() {
    let (mut engine, items) = engine_with(&format!(
        "{CAPPED}
         CREATE POLICY items_cap_list ON items AS RESTRICTIVE FOR SELECT USING (
           'items:read' = ANY(string_to_array(current_setting('app.bot_list', true), ','))
           OR '*' = ANY(string_to_array(current_setting('app.bot_list', true), ',')));"
    ));
    assert!(folded(
        &mut engine,
        alice(1, &[("app.bot_list", "items:read")])
    ));
    assert_eq!(reached(&mut engine, items, 1, "alice"), [1]);
    assert_eq!(reached(&mut engine, items, 2, "carol"), [0u64; 0]);
}
