//! A filter comparing a column pair with a set of rows the caller carries,
//! such as the share links a session binds as a JSON array of objects and
//! reads through `jsonb_to_recordset`.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::{RowField, SessionSetting, SettingValue};
use sqlparser::ast::DataType;
use std::collections::BTreeMap;

use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::term::{TermCaller, TermDescription};
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, AggValue, DefaultIds, RegisterError, ReplayAnswer, ReplayError, ReplayTable,
    ReplayValue, SubscriptionEngine, SubscriptionRequest, TableId,
};

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

const DDL: &str =
    "CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT, namespace_id UUID, link_id UUID);
     CREATE TABLE shared(id INTEGER PRIMARY KEY, owner TEXT, namespace_id UUID, link_id UUID);
     CREATE TABLE grants(resource_id UUID, resource_namespace_id UUID, grantee_namespace_id UUID, grantee_id UUID, PRIMARY KEY(resource_id, grantee_namespace_id, grantee_id));
     CREATE TABLE things(id INTEGER PRIMARY KEY, resource_id UUID);
     CREATE TABLE photos(namespace_id UUID, id UUID, title TEXT, PRIMARY KEY(namespace_id, id));
     CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT);
     ALTER TABLE shared ENABLE ROW LEVEL SECURITY;
     CREATE POLICY shared_p ON shared FOR ALL USING (
         (namespace_id, link_id) IN (
             SELECT link.namespace_id, link.id
             FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
                 AS link(namespace_id UUID, id UUID)));
     ALTER TABLE items ENABLE ROW LEVEL SECURITY;
     CREATE POLICY items_p ON items FOR ALL USING (
         owner = current_setting('app.user_id', true)
         OR (namespace_id, link_id) IN (
             SELECT link.namespace_id, link.id
             FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
                 AS link(namespace_id UUID, id UUID)));";

const LINKED: &str = "SELECT * FROM items WHERE (namespace_id, link_id) IN (
     SELECT link.namespace_id, link.id
     FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
         AS link(namespace_id UUID, id UUID))";

fn engine() -> (Engine, TableId) {
    let links = SessionSetting::value(
        "app.link_ids",
        SettingValue::RowSet {
            fields: vec![
                RowField {
                    name: "namespace_id".into(),
                    data_type: DataType::Uuid,
                },
                RowField {
                    name: "id".into(),
                    data_type: DataType::Uuid,
                },
            ],
        },
    )
    .unwrap();
    let db = crate::common::deployment_catalog(DDL);
    let items = catalog_helpers::table_id::<Postgres>(&db, "items").unwrap();
    let engine = SubscriptionEngine::new(db).with_deployment(deployment::with_settings([
        links,
        deployment::set("app.subjects"),
    ]));
    (engine, items)
}

fn uuid(last: u8) -> Value<Postgres> {
    Value::Uuid(
        sql_values::postgres::PgUuid::parse(&format!(
            "00000000-0000-4000-8000-0000000000{last:02x}"
        ))
        .unwrap(),
    )
}

/// A link as the caller presents it, namespace first as the setting declares.
fn link(namespace: u8, id: u8) -> Vec<Value<Postgres>> {
    vec![uuid(namespace), uuid(id)]
}

/// An `items` row as the change stream carries it.
fn item(id: i64, owner: &str, namespace: u8, link: u8) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::String(owner.into()),
        uuid(namespace),
        uuid(link),
    ]
}

fn reading(user: &str) -> rlsish::Request {
    rlsish::Request {
        role: deployment::ROLE.into(),
        settings: BTreeMap::from([
            ("app.user_id".into(), user.into()),
            ("app.link_ids".into(), "[]".into()),
        ]),
    }
}

#[test]
fn a_row_reaches_the_callers_presenting_its_pair_and_never_crossed_halves() {
    let (mut engine, items) = engine();
    engine
        .register(SubscriptionRequest::new(1u64, LINKED).subject_rows([link(1, 11), link(2, 12)]))
        .unwrap();
    engine
        .register(SubscriptionRequest::new(2u64, LINKED).subject_rows([link(1, 12)]))
        .unwrap();
    assert_eq!(engine.predicate_count(items), 1);

    let reached = |engine: &mut Engine, row| {
        engine
            .consumers(&TestEvent::insert(items, row))
            .unwrap()
            .inserted()
            .to_vec()
    };
    assert_eq!(reached(&mut engine, item(1, "x", 1, 11)), [1]);
    assert_eq!(reached(&mut engine, item(2, "x", 2, 12)), [1]);
    assert_eq!(
        reached(&mut engine, item(3, "x", 1, 12)),
        [2],
        "the first caller holds both halves, in different links"
    );
    assert_eq!(reached(&mut engine, item(4, "x", 2, 11)), [] as [u64; 0]);
}

#[test]
fn columns_written_in_another_order_are_matched_field_by_field() {
    let (mut engine, items) = engine();
    engine
        .register(
            SubscriptionRequest::new(
                1u64,
                "SELECT * FROM items WHERE (link_id, namespace_id) IN (
                     SELECT link.id, link.namespace_id
                     FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
                         AS link(namespace_id UUID, id UUID))",
            )
            .subject_rows([link(1, 11)]),
        )
        .unwrap();

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(1, "x", 1, 11)))
        .unwrap();
    assert_eq!(notifs.inserted(), &[1]);
    let notifs = engine
        .consumers(&TestEvent::insert(items, item(2, "x", 11, 1)))
        .unwrap();
    assert_eq!(notifs.inserted(), &[] as &[u64]);
}

#[test]
fn a_column_compared_with_two_fields_must_equal_both() {
    let (mut engine, items) = engine();
    engine
        .register(
            SubscriptionRequest::new(
                1u64,
                "SELECT * FROM items WHERE (link_id, link_id) IN (
                     SELECT link.namespace_id, link.id
                     FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
                         AS link(namespace_id UUID, id UUID))",
            )
            .subject_rows([link(1, 2), link(5, 5)]),
        )
        .unwrap();

    let reached = |engine: &mut Engine, row| {
        engine
            .consumers(&TestEvent::insert(items, row))
            .unwrap()
            .inserted()
            .to_vec()
    };
    assert_eq!(reached(&mut engine, item(1, "x", 0, 1)), [] as [u64; 0]);
    assert_eq!(reached(&mut engine, item(2, "x", 0, 2)), [] as [u64; 0]);
    assert_eq!(reached(&mut engine, item(3, "x", 0, 5)), [1]);
}

#[test]
fn describe_terms_names_each_compared_column_in_the_order_the_setting_declares() {
    let (engine, _) = engine();
    let described = engine
        .describe_terms(&SubscriptionRequest::new(
            1u64,
            "SELECT * FROM items WHERE (link_id, namespace_id) IN (
                 SELECT link.id, link.namespace_id
                 FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
                     AS link(namespace_id UUID, id UUID))",
        ))
        .unwrap();
    let [TermDescription::Caller(caller)] = described.as_slice() else {
        panic!("one caller comparison, got {described:?}");
    };
    assert_eq!(caller.caller, TermCaller::Rows);
    let columns: Vec<(&str, ScalarFamily)> = caller
        .columns
        .iter()
        .map(|column| (column.column.as_str(), column.kind))
        .collect();
    assert_eq!(
        columns,
        [
            ("namespace_id", ScalarFamily::Uuid),
            ("link_id", ScalarFamily::Uuid)
        ]
    );
}

#[test]
fn a_presented_row_of_another_width_is_refused() {
    let (mut engine, _) = engine();
    let refused =
        engine.register(SubscriptionRequest::new(1u64, LINKED).subject_rows([vec![uuid(1)]]));
    let Err(RegisterError::MembershipTermRefused(reason)) = refused else {
        panic!("expected a term refusal, got {refused:?}");
    };
    assert!(reason.contains("carries 1 values"), "{reason}");
}

#[test]
fn a_presented_row_holding_a_null_is_refused() {
    let (mut engine, _) = engine();
    let refused = engine.register(
        SubscriptionRequest::new(1u64, LINKED).subject_rows([vec![uuid(1), Value::Null]]),
    );
    let Err(RegisterError::MembershipTermRefused(reason)) = refused else {
        panic!("expected a term refusal, got {refused:?}");
    };
    assert!(reason.contains("is null"), "{reason}");
}

#[test]
fn a_presented_row_of_another_kind_is_refused() {
    let (mut engine, _) = engine();
    let refused = engine.register(
        SubscriptionRequest::new(1u64, LINKED)
            .subject_rows([vec![uuid(1), Value::String("link".into())]]),
    );
    assert!(
        matches!(refused, Err(RegisterError::MembershipTermRefused(_))),
        "{refused:?}"
    );
}

#[test]
fn a_read_rule_comparing_presented_pairs_folds_and_admits_only_what_it_names() {
    let (mut engine, items) = engine();
    let registered = engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM items")
                .subscriber(Value::String("alice".into()))
                .request(reading("alice")),
        )
        .unwrap();
    assert!(registered.served().unwrap().read_rule_folded);
    engine
        .register(
            SubscriptionRequest::new(2u64, "SELECT * FROM items")
                .subscriber(Value::String("bob".into()))
                .subject_rows([link(1, 11)])
                .request(reading("bob")),
        )
        .unwrap();

    let notifs = engine
        .consumers(&TestEvent::insert(items, item(1, "alice", 2, 12)))
        .unwrap();
    assert_eq!(notifs.inserted(), &[1], "bob holds no link to alice's row");
    let notifs = engine
        .consumers(&TestEvent::insert(items, item(2, "carol", 1, 11)))
        .unwrap();
    assert_eq!(notifs.inserted(), &[2], "bob presents the row's link");
}

#[test]
fn a_grant_to_a_presented_link_moves_the_rows_it_reaches() {
    const GRANTED: &str = "SELECT id FROM things WHERE resource_id IN (
         SELECT resource_id FROM grants
         WHERE (grantee_namespace_id, grantee_id) IN (
               SELECT link.namespace_id, link.id
               FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
                   AS link(namespace_id UUID, id UUID)))";
    let (mut engine, _) = engine();
    let grants = catalog_helpers::table_id::<Postgres>(engine.database(), "grants").unwrap();
    let things = catalog_helpers::table_id::<Postgres>(engine.database(), "things").unwrap();
    let request = SubscriptionRequest::new(1u64, GRANTED).subject_rows([link(1, 11), link(2, 12)]);
    let described = engine.describe_terms(&request).unwrap();
    let [TermDescription::Membership(membership)] = described.as_slice() else {
        panic!("one membership subquery, got {described:?}");
    };
    assert_eq!(membership.caller, TermCaller::Rows);
    let subjects: Vec<&str> = membership
        .member_subjects
        .iter()
        .map(|subject| subject.column.as_str())
        .collect();
    assert_eq!(subjects, ["grantee_namespace_id", "grantee_id"]);
    engine
        .register(request.term_values(vec!["resource_id"], vec![(link(1, 11), vec![uuid(40)])]))
        .unwrap();

    let grant = |resource: u8, namespace: u8, grantee: u8| {
        vec![uuid(resource), uuid(0x63), uuid(namespace), uuid(grantee)]
    };
    let thing = |id: i64, resource: u8| vec![Value::Int(id), uuid(resource)];
    let reached = |engine: &mut Engine, row| {
        engine
            .consumers(&TestEvent::insert(things, row))
            .unwrap()
            .inserted()
            .to_vec()
    };
    assert_eq!(reached(&mut engine, thing(1, 40)), [1]);

    engine
        .consumers(&TestEvent::insert(grants, grant(41, 1, 12)))
        .unwrap();
    assert_eq!(
        reached(&mut engine, thing(2, 41)),
        [] as [u64; 0],
        "a grant to crossed halves of two presented links reaches nobody"
    );

    let entered = engine
        .consumers(&TestEvent::insert(grants, grant(42, 2, 12)))
        .unwrap();
    assert_eq!(entered.narrowings().len(), 1);
    assert_eq!(reached(&mut engine, thing(3, 42)), [1]);

    let left = engine
        .consumers(&TestEvent::delete(grants, grant(40, 1, 11)))
        .unwrap();
    assert_eq!(left.narrowings().len(), 1);
    assert_eq!(reached(&mut engine, thing(4, 40)), [] as [u64; 0]);
}

#[test]
fn a_grant_keyed_by_a_resource_pair_to_a_presented_link_moves_the_rows_it_reaches() {
    const GRANTED: &str = "SELECT * FROM photos WHERE (namespace_id, id) IN (
         SELECT resource_namespace_id, resource_id FROM grants
         WHERE (grantee_namespace_id, grantee_id) IN (
               SELECT link.namespace_id, link.id
               FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
                   AS link(namespace_id UUID, id UUID)))";
    let (mut engine, _) = engine();
    let grants = catalog_helpers::table_id::<Postgres>(engine.database(), "grants").unwrap();
    let photos = catalog_helpers::table_id::<Postgres>(engine.database(), "photos").unwrap();
    let request = SubscriptionRequest::new(1u64, GRANTED).subject_rows([link(1, 11), link(2, 12)]);
    let described = engine.describe_terms(&request).unwrap();
    let [TermDescription::Membership(membership)] = described.as_slice() else {
        panic!("one membership subquery, got {described:?}");
    };
    assert_eq!(membership.caller, TermCaller::Rows);
    let pairs: Vec<(&str, &str)> = membership
        .pairs
        .iter()
        .map(|pair| (pair.column.as_str(), pair.member_key.as_str()))
        .collect();
    assert_eq!(
        pairs,
        [
            ("namespace_id", "resource_namespace_id"),
            ("id", "resource_id")
        ]
    );
    engine
        .register(request.term_values(
            vec!["namespace_id", "id"],
            vec![(link(1, 11), vec![uuid(7), uuid(40)])],
        ))
        .unwrap();

    let grant = |namespace: u8, resource: u8, link: (u8, u8)| {
        vec![uuid(resource), uuid(namespace), uuid(link.0), uuid(link.1)]
    };
    let photo = |namespace: u8, id: u8| vec![uuid(namespace), uuid(id), Value::String("p".into())];
    let reached = |engine: &mut Engine, row| {
        engine
            .consumers(&TestEvent::insert(photos, row))
            .unwrap()
            .inserted()
            .to_vec()
    };
    assert_eq!(reached(&mut engine, photo(7, 40)), [1]);
    assert_eq!(
        reached(&mut engine, photo(8, 40)),
        [] as [u64; 0],
        "the same resource id in another namespace is another resource"
    );

    engine
        .consumers(&TestEvent::insert(grants, grant(7, 41, (1, 12))))
        .unwrap();
    assert_eq!(
        reached(&mut engine, photo(7, 41)),
        [] as [u64; 0],
        "a grant to crossed halves of two presented links reaches nobody"
    );

    let entered = engine
        .consumers(&TestEvent::insert(grants, grant(7, 42, (2, 12))))
        .unwrap();
    assert_eq!(entered.narrowings().len(), 1);
    assert_eq!(reached(&mut engine, photo(7, 42)), [1]);

    let left = engine
        .consumers(&TestEvent::delete(grants, grant(7, 40, (1, 11))))
        .unwrap();
    assert_eq!(left.narrowings().len(), 1);
    assert_eq!(reached(&mut engine, photo(7, 40)), [] as [u64; 0]);
}

#[test]
fn a_caller_presenting_only_links_has_the_read_rule_folded() {
    let (mut engine, _) = engine();
    let shared = catalog_helpers::table_id::<Postgres>(engine.database(), "shared").unwrap();
    let registered = engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM shared")
                .subject_rows([link(1, 11)])
                .request(reading("")),
        )
        .unwrap();
    assert!(registered.served().unwrap().read_rule_folded);

    let notifs = engine
        .consumers(&TestEvent::insert(shared, item(1, "x", 1, 11)))
        .unwrap();
    assert_eq!(notifs.inserted(), &[1]);
    let notifs = engine
        .consumers(&TestEvent::insert(shared, item(2, "x", 1, 12)))
        .unwrap();
    assert_eq!(notifs.inserted(), &[] as &[u64]);
}

/// Things reached through a grant to one of the caller's presented links.
const LINK_GRANTS: &str = "WHERE resource_id IN (
     SELECT resource_id FROM grants
     WHERE (grantee_namespace_id, grantee_id) IN (
           SELECT link.namespace_id, link.id
           FROM jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb)
               AS link(namespace_id UUID, id UUID)))";

/// A `grants` row giving `resource` to the link `(namespace, grantee)`.
fn grant(resource: u8, namespace: Value<Postgres>, grantee: u8) -> Vec<Value<Postgres>> {
    vec![uuid(resource), uuid(0x63), namespace, uuid(grantee)]
}

#[test]
fn a_stated_grant_from_a_null_link_is_refused() {
    let (mut engine, _) = engine();
    let refused = engine.register(
        SubscriptionRequest::new(1u64, format!("SELECT id FROM things {LINK_GRANTS}"))
            .subject_rows([link(1, 11)])
            .term_values(
                vec!["resource_id"],
                vec![(vec![uuid(1), Value::Null], vec![uuid(40)])],
            ),
    );
    let Err(RegisterError::MembershipTermRefused(reason)) = refused else {
        panic!("expected a term refusal, got {refused:?}");
    };
    assert!(reason.contains("names a subject that is null"), "{reason}");
}

fn count_of(answer: &ReplayAnswer<Pg18>) -> i64 {
    match answer {
        ReplayAnswer::Scalar(ReplayValue::Folded(AggValue::CountStar(count))) => *count,
        other => panic!("count(*) answers a row count, got {other:?}"),
    }
}

/// A replayed count reaches a thing only through a grant naming a presented
/// link whole, and a grant naming a null half reaches nobody.
#[test]
fn a_replayed_count_follows_grants_to_presented_links() {
    let (engine, _) = engine();
    let things = catalog_helpers::table_id::<Postgres>(engine.database(), "things").unwrap();
    let grants = catalog_helpers::table_id::<Postgres>(engine.database(), "grants").unwrap();
    let request =
        SubscriptionRequest::new(1u64, format!("SELECT COUNT(*) FROM things {LINK_GRANTS}"))
            .subject_rows([link(1, 11), link(2, 12)]);
    let thing = |id: i64, resource: u8| vec![Value::Int(id), uuid(resource)];
    let detector = engine
        .replay_detector(
            &request,
            vec![
                ReplayTable {
                    table_id: things,
                    rows: vec![thing(1, 40), thing(2, 41), thing(3, 42), thing(4, 43)],
                },
                ReplayTable {
                    table_id: grants,
                    rows: vec![
                        grant(40, uuid(1), 11),
                        grant(41, uuid(1), 12),
                        grant(42, Value::Null, 12),
                        grant(43, uuid(2), 12),
                    ],
                },
            ],
        )
        .unwrap();
    assert_eq!(
        count_of(detector.answer()),
        2,
        "resources 40 and 43 are granted to presented links, 41 to crossed halves and 42 to a null"
    );

    let restored = engine
        .restore_replay_detector(&request, &detector.checkpoint().unwrap())
        .unwrap();
    assert_eq!(restored.answer(), detector.answer());
}

/// Each caller spelling replays against the values the request states for it,
/// and a stated value that cannot be looked up is refused.
#[test]
fn a_replayed_caller_comparison_reads_its_stated_values() {
    const IDENTITY: &str =
        "SELECT COUNT(*) FROM notes WHERE owner = current_setting('app.user_id', true)";
    const SUBJECTS: &str = "SELECT COUNT(*) FROM notes WHERE owner = \
         ANY(string_to_array(current_setting('app.subjects', true), ','))";
    let (engine, _) = engine();
    let notes = catalog_helpers::table_id::<Postgres>(engine.database(), "notes").unwrap();
    let note = |id: i64, owner: &str| vec![Value::Int(id), Value::String(owner.into())];
    let count = |request: &SubscriptionRequest<DefaultIds, Pg18>| {
        engine
            .replay_detector(
                request,
                vec![ReplayTable {
                    table_id: notes,
                    rows: vec![note(1, "alice"), note(2, "key:a"), note(3, "bob")],
                }],
            )
            .map(|detector| count_of(detector.answer()))
    };

    assert_eq!(
        count(&SubscriptionRequest::new(1u64, IDENTITY).subscriber(Value::String("alice".into())))
            .unwrap(),
        1
    );
    assert_eq!(
        count(
            &SubscriptionRequest::new(1u64, SUBJECTS)
                .subjects([Value::String("alice".into()), Value::String("key:a".into()),])
        )
        .unwrap(),
        2
    );
    assert!(matches!(
        count(&SubscriptionRequest::new(1u64, IDENTITY).subscriber(Value::Null)),
        Err(ReplayError::InvalidState(_))
    ));
}

/// A replayed extreme under the folded read rule admits the caller's own rows
/// and the rows its presented links reach, and a subscriber that cannot be
/// looked up is refused.
#[test]
fn a_replayed_extreme_under_the_read_rule_reads_the_callers_links() {
    let (engine, items) = engine();
    let replayed = |subscriber: Value<Postgres>| {
        engine
            .replay_detector(
                &SubscriptionRequest::new(1u64, "SELECT MAX(id) FROM items")
                    .subscriber(subscriber)
                    .subject_rows([link(1, 11)])
                    .request(reading("alice")),
                vec![ReplayTable {
                    table_id: items,
                    rows: vec![
                        item(1, "alice", 2, 12),
                        item(2, "x", 1, 11),
                        item(3, "x", 1, 12),
                        item(4, "x", 2, 11),
                    ],
                }],
            )
            .map(|detector| detector.answer().clone())
    };
    assert_eq!(
        replayed(Value::String("alice".into())).unwrap(),
        ReplayAnswer::Scalar(ReplayValue::Scalar(Value::Int(2))),
        "alice owns 1 and presents the link of 2, and 3 and 4 cross its halves"
    );
    assert!(matches!(
        replayed(Value::Null),
        Err(ReplayError::InvalidState(_))
    ));
}
