//! Insert following registers PostgreSQL-generated primary keys.
#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::prelude::*;
use subql::backend::{Pg18, Value};

use subql::diesel_api::FollowInsertError;
use subql::testing::TestEvent;
use subql::{DefaultIds, RegisterError, SubscriptionEngine};

diesel::table! {
    users (id) {
        id -> Integer,
        name -> Text,
    }
}

diesel::table! {
    #[sql_name = "Users"]
    quoted_users (id) {
        id -> Integer,
        name -> Text,
    }
}

#[test]
fn register_follow_insert_decodes_minted_pk() {
    {
        let db = common::pg_database();
        let mut conn = db.connect();
        // A genuine auto-generated (SERIAL) primary key: the id is minted by the DB.
        diesel::sql_query("CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT)")
            .execute(&mut conn)
            .expect("CREATE TABLE users");

        let catalog = db.read();
        let mut engine = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(catalog);

        // Execute `INSERT INTO users (name) VALUES ('ann') RETURNING id` on real PG.
        // The DB mints id=1; subql reads the RETURNING row, decodes the minted key,
        // and follows it.
        let ann = engine
            .register_follow_insert(
                1,
                diesel::insert_into(users::table).values(users::name.eq("ann")),
                &mut conn,
            )
            .expect("follow insert ann");
        assert_eq!(ann.len(), 1);
        // The minted key was decoded as 1: this follow dedups with an explicit
        // follow on id = 1 (same predicate -> same subscription).
        let ann_pk = engine.follow_row(1, "users", vec![Value::Int(1)]).unwrap();
        assert_eq!(ann[0].subscription_id, ann_pk.subscription_id);

        // Second insert mints id=2 and follows a distinct row.
        let bob = engine
            .register_follow_insert(
                1,
                diesel::insert_into(users::table).values(users::name.eq("bob")),
                &mut conn,
            )
            .expect("follow insert bob");
        assert_eq!(bob.len(), 1);
        let bob_pk = engine.follow_row(1, "users", vec![Value::Int(2)]).unwrap();
        assert_eq!(bob[0].subscription_id, bob_pk.subscription_id);

        assert_ne!(ann[0].subscription_id, bob[0].subscription_id);
    }

    {
        let db = common::pg_database();
        let mut conn = db.connect();
        diesel::sql_query(r#"CREATE TABLE "Users" (id SERIAL PRIMARY KEY, name TEXT)"#)
            .execute(&mut conn)
            .expect("CREATE TABLE \"Users\"");
        let catalog = db.read();
        let mut engine = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(catalog);

        let ann = engine
            .register_follow_insert(
                1,
                diesel::insert_into(quoted_users::table).values(quoted_users::name.eq("ann")),
                &mut conn,
            )
            .expect("follow insert ann");
        let explicit = engine
            .follow_row(1, r#""Users""#, vec![Value::Int(1)])
            .unwrap();
        assert_eq!(ann.len(), 1);
        assert_eq!(ann[0].subscription_id, explicit.subscription_id);
    }
}

/// An insert into a table the engine's catalog does not hold is refused
/// before it runs, naming the table as diesel rendered it.
#[test]
fn register_follow_insert_refuses_a_table_outside_the_catalog_before_inserting() {
    let db = common::pg_database();
    db.apply("CREATE TABLE docs (id BYTEA PRIMARY KEY, name TEXT);");
    let catalog = db.read();
    let mut conn = db.connect();
    diesel::sql_query("CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT)")
        .execute(&mut conn)
        .expect("CREATE TABLE users");
    let mut engine = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(catalog);

    let refused = engine.register_follow_insert(
        1,
        diesel::insert_into(users::table).values(users::name.eq("ann")),
        &mut conn,
    );
    assert!(matches!(
        refused,
        Err(FollowInsertError::Register(RegisterError::UnknownTable(name))) if name == "\"users\""
    ));
    let inserted: i64 = users::table.count().get_result(&mut conn).unwrap();
    assert_eq!(inserted, 0);
}
