//! SQLite changesets relocate PostgreSQL primary keys.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, Connection, PgConnection, QueryableByName, RunQueryDsl, SqliteConnection};
use diesel_sqlite_session::SqliteSessionExt;
use subql::drift::NoRefusals;
use subql::patchset::PgAdapter;
use subql::{DefaultIds, PgChangeEvent, SubscriptionEngine};

const PG_DDL: &str = "CREATE TABLE items (id INT PRIMARY KEY, label TEXT, qty INT)";
const SQLITE_DDL: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, qty INTEGER);";

#[derive(QueryableByName, Debug, PartialEq)]
struct Item {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    id: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    label: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    qty: i32,
}

fn load_pg(conn: &mut PgConnection) -> Vec<Item> {
    sql_query("SELECT id, label, qty FROM items ORDER BY id")
        .load(conn)
        .unwrap()
}

// Seed rows shared by both sides.
const SEED: &[(i32, &str, i32)] = &[(1, "a", 10), (2, "b", 200), (3, "c", 30)];

// Net state after the client relocates id 2 to id 20 and relabels it. The
// qty is untouched, so a correct changeset apply preserves it while moving
// the key.
fn final_rows() -> Vec<Item> {
    vec![
        Item {
            id: 1,
            label: "a".to_owned(),
            qty: 10,
        },
        Item {
            id: 3,
            label: "c".to_owned(),
            qty: 30,
        },
        Item {
            id: 20,
            label: "moved".to_owned(),
            qty: 200,
        },
    ]
}

#[test]
fn round_trip_pk_change_via_changeset() {
    let db = common::pg_database();
    let mut pg = db.connect();

    // Server state: create and seed the Postgres table
    sql_query(PG_DDL).execute(&mut pg).unwrap();
    for (id, label, qty) in SEED {
        sql_query(format!(
            "INSERT INTO items (id, label, qty) VALUES ({id}, '{label}', {qty})"
        ))
        .execute(&mut pg)
        .unwrap();
    }

    // Client replica: same rows in SQLite
    let mut sqlite = SqliteConnection::establish(":memory:").unwrap();
    sql_query(SQLITE_DDL).execute(&mut sqlite).unwrap();
    for (id, label, qty) in SEED {
        sql_query(format!(
            "INSERT INTO items (id, label, qty) VALUES ({id}, '{label}', {qty})"
        ))
        .execute(&mut sqlite)
        .unwrap();
    }

    // Client mutation: relocate a primary key, recorded in a session
    let mut session = sqlite.create_session().unwrap();
    session.attach_all().unwrap();
    sql_query("UPDATE items SET id = 20, label = 'moved' WHERE id = 2")
        .execute(&mut sqlite)
        .unwrap();
    let changeset = session.changeset().unwrap();
    assert!(!changeset.is_empty(), "session recorded no changes");

    // Apply the client changeset to the server
    let pg_engine: SubscriptionEngine<PgChangeEvent, DefaultIds> =
        SubscriptionEngine::new(db.read());
    let pg_adapter = PgAdapter::new(pg_engine.database()).expect("the catalog indexes");
    pg_engine
        .apply_diffset_bytes(&changeset, &NoRefusals, &mut pg, &pg_adapter)
        .unwrap();

    assert_eq!(
        load_pg(&mut pg),
        final_rows(),
        "server row relocated to the new primary key with its non-key value preserved"
    );
}
