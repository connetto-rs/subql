//! Follows inserted rows through [`PgSqliteEmuSource`]'s CDC stream using [`SubscriptionEngine::register_follow_insert`].

#![allow(clippy::unwrap_used)]

use diesel::prelude::*;
use subql::backend::{CdcEvent, Value};
use subql::{
    DefaultIds, EventKind, PgChangeEvent, PgSqliteEmuSource, SourceItem, SubscriptionEngine,
};

const PG_DDL: &str = "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);";

diesel::table! {
    users (id) {
        id -> Integer,
        name -> Text,
    }
}

fn next_event(source: &mut PgSqliteEmuSource) -> PgChangeEvent {
    loop {
        match source
            .poll_next_item()
            .unwrap()
            .expect("an event in the queue")
        {
            SourceItem::Event(ev) => return ev,
            SourceItem::Relation(_) | SourceItem::Commit(_) => {}
        }
    }
}

#[test]
fn follow_row_receives_inserted_row_delta() {
    let mut source = PgSqliteEmuSource::open_in_memory(PG_DDL).expect("build source");
    let mut engine: SubscriptionEngine<PgChangeEvent, DefaultIds, _> =
        SubscriptionEngine::new(source.pg_catalog().clone());

    let bob = engine
        .follow_row(2, "users", vec![Value::Int(2)])
        .expect("register follow for id=2");
    let ann = engine
        .register_follow_insert(
            1,
            diesel::insert_into(users::table).values((users::id.eq(1), users::name.eq("ann"))),
            source.connection(),
        )
        .expect("follow insert ann");
    assert_eq!(ann.len(), 1);
    assert_ne!(ann[0].subscription_id, bob.subscription_id);

    let event = next_event(&mut source);
    assert_eq!(event.kind(), EventKind::Insert);

    let notifs = engine.consumers(&event).expect("dispatch");

    assert!(
        notifs.inserted().contains(&1),
        "consumer 1 follows id=1 and should see the INSERT: notifs.inserted() = {:?}",
        notifs.inserted(),
    );
    assert!(
        !notifs.inserted().contains(&2),
        "consumer 2 follows id=2 and should NOT see the id=1 INSERT: notifs.inserted() = {:?}",
        notifs.inserted(),
    );
}

#[test]
fn follow_row_ignores_unrelated_deletes() {
    // Prove that after a followed row goes away, the follow does not
    // spuriously fire on later inserts targeting a different PK.
    let mut source = PgSqliteEmuSource::open_in_memory(PG_DDL).expect("build source");
    let mut engine: SubscriptionEngine<PgChangeEvent, DefaultIds, _> =
        SubscriptionEngine::new(source.pg_catalog().clone());

    engine
        .follow_row(1, "users", vec![Value::Int(7)])
        .expect("register follow for id=7");

    source
        .execute_sql("INSERT INTO users (id, name) VALUES (7, 'seven')")
        .expect("insert seven");
    let insert_event = next_event(&mut source);
    let notifs = engine.consumers(&insert_event).unwrap();
    assert!(notifs.inserted().contains(&1), "follow observes its INSERT");

    source
        .execute_sql("DELETE FROM users WHERE id = 7")
        .expect("delete seven");
    let delete_event = next_event(&mut source);
    let notifs = engine.consumers(&delete_event).unwrap();
    assert!(
        notifs.deleted().contains(&1),
        "follow observes its DELETE: notifs.deleted() = {:?}",
        notifs.deleted(),
    );

    // A subsequent INSERT targeting a different id must not fire the
    // (now-closed) follow.
    source
        .execute_sql("INSERT INTO users (id, name) VALUES (99, 'other')")
        .expect("insert other");
    let event = next_event(&mut source);
    let notifs = engine.consumers(&event).unwrap();
    assert!(
        !notifs.inserted().contains(&1),
        "closed follow must not fire on unrelated INSERT: notifs.inserted() = {:?}",
        notifs.inserted(),
    );
}

#[test]
fn deleting_a_followed_row_auto_closes_the_pk_follow() {
    // Behavioural regression test for the pk-follow lifecycle:
    // registering `follow_row` on a PK, deleting that row, and then
    // dispatching the DELETE event must unregister the follow so it
    // stops occupying a subscription slot. Pre-fix (Phase-5 TODO),
    // the auto-close was disabled and the follow leaked.
    let mut source = PgSqliteEmuSource::open_in_memory(PG_DDL).expect("build source");
    let mut engine: SubscriptionEngine<PgChangeEvent, DefaultIds, _> =
        SubscriptionEngine::new(source.pg_catalog().clone());

    source
        .execute_sql("INSERT INTO users (id, name) VALUES (11, 'eleven')")
        .expect("insert eleven");
    let insert_event = next_event(&mut source);

    engine
        .follow_row(1, "users", vec![Value::Int(11)])
        .expect("register follow for id=11");
    let before = engine.subscription_count();
    assert_eq!(before, 1, "follow was just registered");

    // Dispatch the pre-existing INSERT event first (irrelevant to the
    // auto-close but exercises the engine + follow pipeline).
    let _ = engine.dispatch(&insert_event).unwrap();
    assert_eq!(
        engine.subscription_count(),
        1,
        "INSERT dispatch does not close the follow",
    );

    source
        .execute_sql("DELETE FROM users WHERE id = 11")
        .expect("delete eleven");
    let delete_event = next_event(&mut source);
    assert_eq!(delete_event.kind(), EventKind::Delete);

    // Dispatch closes the pk-follow because its tracked row was just
    // deleted.
    let _ = engine.dispatch(&delete_event).unwrap();
    assert_eq!(
        engine.subscription_count(),
        0,
        "DELETE dispatch must close the pk-follow whose row is gone",
    );
}

#[test]
fn deleting_an_unrelated_row_leaves_the_pk_follow_open() {
    // Symmetric guard: a DELETE for a *different* PK must not close
    // a pk-follow tracking another PK. Verifies the auto-close
    // condition is a PK match, not a table-wide DELETE sweep.
    let mut source = PgSqliteEmuSource::open_in_memory(PG_DDL).expect("build source");
    let mut engine: SubscriptionEngine<PgChangeEvent, DefaultIds, _> =
        SubscriptionEngine::new(source.pg_catalog().clone());

    source
        .execute_sql("INSERT INTO users (id, name) VALUES (20, 'twenty')")
        .expect("insert twenty");
    source
        .execute_sql("INSERT INTO users (id, name) VALUES (21, 'twentyone')")
        .expect("insert twentyone");
    let _ = next_event(&mut source);
    let _ = next_event(&mut source);

    // Follow id=20; delete id=21. The follow on id=20 must survive.
    engine
        .follow_row(1, "users", vec![Value::Int(20)])
        .expect("register follow for id=20");
    assert_eq!(engine.subscription_count(), 1);

    source
        .execute_sql("DELETE FROM users WHERE id = 21")
        .expect("delete twentyone");
    let event = next_event(&mut source);
    assert_eq!(event.kind(), EventKind::Delete);

    let _ = engine.dispatch(&event).unwrap();
    assert_eq!(
        engine.subscription_count(),
        1,
        "unrelated DELETE must not close the pk-follow for id=20",
    );
}
