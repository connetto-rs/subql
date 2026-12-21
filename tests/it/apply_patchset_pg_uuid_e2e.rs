//! PostgreSQL uploads accept text and binary UUIDs.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::result::Error as DieselError;
use diesel::{sql_query, QueryDsl as _, QueryableByName, RunQueryDsl};
use sqlite_diff_rs::{
    DiffOps, Insert, PatchDelete, PatchSet, PatchsetFormat, SimpleTable, Update, Value,
};
use subql::drift::NoRefusals;
use subql::patchset::{ApplyError, PgAdapter};
use subql::{DefaultIds, PgChangeEvent, SubscriptionEngine};
use uuid::Uuid;

diesel::table! {
    things (id) {
        id -> Uuid,
        tag -> Text,
    }
}

const PG_DDL: &str = "CREATE TABLE things (id UUID PRIMARY KEY, tag TEXT)";

#[derive(QueryableByName, Debug, PartialEq)]
struct ThingRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    tag: String,
}

#[test]
#[allow(clippy::too_many_lines)]
fn apply_patchset_uuid_roundtrip_blob_and_text_clients() {
    let db = common::pg_database();
    let mut conn = db.connect();
    sql_query(PG_DDL).execute(&mut conn).expect("create table");

    let catalog = db.read();
    let engine: SubscriptionEngine<PgChangeEvent, DefaultIds> = SubscriptionEngine::new(catalog);

    let things = SimpleTable::new("things", &[("id", ""), ("tag", "")], &[0]);
    let adapter = PgAdapter::new(engine.database()).expect("the catalog indexes");

    // Two UUIDs, one delivered by a BLOB-preferring client, one by a
    // TEXT-preferring client. Both must land natively.
    let uuid_blob_client = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
    let uuid_text_client = Uuid::from_u128(0xAAAA_BBBB_CCCC_DDDD_EEEE_FFFF_0000_1111);

    // Round 1: INSERT one row with BLOB PK, one row with TEXT PK.
    let inserts = PatchSet::<SimpleTable, String, Vec<u8>>::new()
        .insert(
            Insert::from(things.clone())
                .set(0, uuid_blob_client.as_bytes().to_vec())
                .unwrap()
                .set(1, String::from("from-blob-client"))
                .unwrap(),
        )
        .insert(
            Insert::from(things.clone())
                .set(0, uuid_text_client.hyphenated().to_string())
                .unwrap()
                .set(1, String::from("from-text-client"))
                .unwrap(),
        );

    let n = engine
        .apply_patchset(&inserts, &NoRefusals, &mut conn, &adapter)
        .expect("apply inserts (BLOB + TEXT UUID flavors)");
    assert_eq!(n, 2, "two rows inserted");

    let rows: Vec<ThingRow> = sql_query("SELECT id, tag FROM things ORDER BY tag")
        .load(&mut conn)
        .expect("load");
    assert_eq!(
        rows,
        vec![
            ThingRow {
                id: uuid_blob_client,
                tag: "from-blob-client".to_string()
            },
            ThingRow {
                id: uuid_text_client,
                tag: "from-text-client".to_string()
            },
        ]
    );

    // Round 2: UPDATE the BLOB-client row's tag via a TEXT PK reference
    // (proving the adapter accepts both flavors even for the same row).
    let updates = PatchSet::<SimpleTable, String, Vec<u8>>::new().update(
        Update::<_, PatchsetFormat, String, Vec<u8>>::from(things.clone())
            .set(0, uuid_blob_client.hyphenated().to_string())
            .unwrap()
            .set(1, String::from("relabeled"))
            .unwrap(),
    );
    let n = engine
        .apply_patchset(&updates, &NoRefusals, &mut conn, &adapter)
        .expect("apply updates");
    assert_eq!(n, 1, "one row updated");

    let row: ThingRow = sql_query("SELECT id, tag FROM things WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(uuid_blob_client)
        .get_result(&mut conn)
        .expect("load");
    assert_eq!(row.tag, "relabeled");

    // Round 3: DELETE the TEXT-client row via a BLOB PK reference (same
    // adapter accepts either flavor for identifying the same row).
    let deletes = PatchSet::<SimpleTable, String, Vec<u8>>::new().delete(PatchDelete::<
        SimpleTable,
        String,
        Vec<u8>,
    >::new(
        things.clone(),
        vec![Value::Blob(uuid_text_client.as_bytes().to_vec())],
    ));
    let n = engine
        .apply_patchset(&deletes, &NoRefusals, &mut conn, &adapter)
        .expect("apply deletes");
    assert_eq!(n, 1, "one row deleted");

    let remaining: Vec<ThingRow> = sql_query("SELECT id, tag FROM things ORDER BY id")
        .load(&mut conn)
        .expect("load");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, uuid_blob_client);

    // Round 4 (strict-error path): INTEGER wire value on a UUID column is
    // refused at bind time with `Error::QueryBuilderError`, transaction
    // rolls back.
    for malformed in [Value::Blob(vec![0; 15]), Value::Text("invalid-uuid".into())] {
        let changes = PatchSet::<SimpleTable, String, Vec<u8>>::new().insert(
            Insert::from(things.clone())
                .set(0, malformed)
                .unwrap()
                .set(1, "invalid")
                .unwrap(),
        );
        assert!(engine
            .apply_patchset(&changes, &NoRefusals, &mut conn, &adapter)
            .is_err());
        assert_eq!(
            things::table
                .select((things::id, things::tag))
                .load::<(Uuid, String)>(&mut conn)
                .unwrap(),
            vec![(uuid_blob_client, "relabeled".into())]
        );
    }
    let bad = PatchSet::<SimpleTable, String, Vec<u8>>::new().insert(
        Insert::from(things)
            .set(0, 42_i64)
            .unwrap()
            .set(1, String::from("this insert must be refused"))
            .unwrap(),
    );
    let err = engine
        .apply_patchset(&bad, &NoRefusals, &mut conn, &adapter)
        .expect_err("INTEGER on UUID column must error at bind time");
    match err {
        ApplyError::Diesel(DieselError::QueryBuilderError(inner)) => {
            let msg = inner.to_string();
            assert!(
                msg.contains("id")
                    && msg.contains("16-byte BLOB or hyphenated TEXT")
                    && msg.contains("INTEGER"),
                "error message must name the column, expected shape, and observed shape; got: {msg}",
            );
        }
        other => panic!("expected QueryBuilderError, got {other:?}"),
    }

    // Post-rollback: the "refused" row must NOT be present.
    let after_rollback: Vec<ThingRow> = sql_query("SELECT id, tag FROM things ORDER BY id")
        .load(&mut conn)
        .expect("load");
    assert_eq!(
        after_rollback.len(),
        1,
        "batch rollback must leave prior state intact"
    );
    assert_eq!(after_rollback[0].id, uuid_blob_client);
}
