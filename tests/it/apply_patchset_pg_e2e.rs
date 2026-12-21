//! PostgreSQL uploads preserve boolean rows.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, RunQueryDsl};
use subql::drift::NoRefusals;
use subql::patchset::PgAdapter;
use subql::{DefaultIds, PgChangeEvent, SubscriptionEngine};

const PG_DDL: &str = "CREATE TABLE things (id INT PRIMARY KEY, active BOOLEAN)";

#[test]

fn apply_patchset_bool_roundtrip_insert_update_delete() {
    let db = common::pg_database();
    let mut conn = db.connect();
    sql_query(PG_DDL).execute(&mut conn).expect("create table");

    // subql catalog mirrors the PG DDL so the adapter can resolve
    // "things.active -> BOOLEAN" for dispatch.
    let catalog = db.read();
    let engine: SubscriptionEngine<PgChangeEvent, DefaultIds> = SubscriptionEngine::new(catalog);
    let adapter = PgAdapter::new(engine.database()).expect("the catalog indexes");

    let (inserts, updates, deletes) = common::patchset::bool_roundtrip_ops();

    assert_eq!(
        engine
            .apply_patchset(&inserts, &NoRefusals, &mut conn, &adapter)
            .expect("apply inserts"),
        2,
        "two rows inserted"
    );
    assert_eq!(
        common::patchset::load_all(&mut conn),
        common::patchset::expected_after_inserts()
    );

    assert_eq!(
        engine
            .apply_patchset(&updates, &NoRefusals, &mut conn, &adapter)
            .expect("apply updates"),
        1,
        "one row updated"
    );
    assert_eq!(
        common::patchset::load_all(&mut conn),
        common::patchset::expected_after_update()
    );

    assert_eq!(
        engine
            .apply_patchset(&deletes, &NoRefusals, &mut conn, &adapter)
            .expect("apply deletes"),
        1,
        "one row deleted"
    );
    assert_eq!(
        common::patchset::load_all(&mut conn),
        common::patchset::expected_after_delete()
    );
    #[cfg(feature = "apply-patchset-postgres-async")]
    {
        use diesel_async::AsyncConnection as _;
        drop(conn);
        drop(db);
        let database = common::pg_database();
        database.apply(PG_DDL);
        let engine: SubscriptionEngine<PgChangeEvent, DefaultIds> =
            SubscriptionEngine::new(database.read());
        let adapter = PgAdapter::new(engine.database()).unwrap();
        let mut verify = database.connect();
        common::multi_thread_rt().block_on(async {
            let mut connection = diesel_async::AsyncPgConnection::establish(&database.url())
                .await
                .unwrap();
            for (changes, affected, expected) in [
                (&inserts, 2, common::patchset::expected_after_inserts()),
                (&updates, 1, common::patchset::expected_after_update()),
                (&deletes, 1, common::patchset::expected_after_delete()),
            ] {
                assert_eq!(
                    engine
                        .apply_patchset_async(changes, &NoRefusals, &mut connection, &adapter)
                        .await
                        .unwrap(),
                    affected
                );
                assert_eq!(common::patchset::load_all(&mut verify), expected);
            }
        });
    }
}
