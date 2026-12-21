//! A read rule carrying a clause that reads only the request, settled from the
//! settings the registration's request states.

use std::collections::BTreeMap;

use sql_traits::structs::ParserDB;

use subql::backend::{Pg18, Postgres, Value};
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

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn engine_with(ddl: &str) -> (Engine, TableId) {
    let db = deployment::db(ddl);
    let items = catalog_helpers::table_id::<Postgres, _>(&db, "items").expect("items exists");
    let engine = SubscriptionEngine::new(db).with_deployment(deployment::with_settings([
        deployment::set("app.subjects"),
        deployment::set("app.bot_list"),
        deployment::scalar("app.mode"),
    ]));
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
fn alice(consumer: u64, settings: &[(&str, &str)]) -> SubscriptionRequest<DefaultIds, Pg18> {
    let mut stated = vec![("app.user_id", "alice"), ("app.subjects", "team:a")];
    stated.extend_from_slice(settings);
    SubscriptionRequest::new(consumer, "SELECT * FROM items")
        .subscriber(Value::String("alice".into()))
        .subjects([Value::String("team:a".into())])
        .request(reading(&stated))
}

/// Register `request` and answer whether its read rule folded.
fn folded(engine: &mut Engine, request: SubscriptionRequest<DefaultIds, Pg18>) -> bool {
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
