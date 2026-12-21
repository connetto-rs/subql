//! Asynchronous uploads apply diffs to PostgreSQL.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, Connection, PgConnection, QueryableByName, RunQueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection};
use sqlite_diff_rs::{DiffOps, Insert, PatchSet, PatchsetFormat, SimpleTable, Update, Value};
use subql::drift::{Incompatibility, NoRefusals, RefusalView};
use subql::patchset::{ApplyError, PgAdapter};
use subql::{DefaultIds, PgChangeEvent, SubscriptionEngine};

const PG_DDL: &str = "CREATE TABLE items (id INT PRIMARY KEY, label TEXT, qty INT)";

#[derive(QueryableByName, Debug, PartialEq)]
struct Item {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    id: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    label: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    qty: i32,
}

fn load_items(conn: &mut diesel::PgConnection) -> Vec<Item> {
    sql_query("SELECT id, label, qty FROM items ORDER BY id")
        .load(conn)
        .expect("load items")
}

fn items_table() -> SimpleTable {
    SimpleTable::new("items", &[("id", ""), ("label", ""), ("qty", "")], &[0])
}

struct RefusedItems;

impl RefusalView for RefusedItems {
    fn refusal(&self, table: &str) -> Option<Vec<Incompatibility>> {
        (table == "items").then(|| {
            vec![Incompatibility::ColumnDropped {
                column: "label".into(),
            }]
        })
    }
}

async fn assert_refused_upload(
    apply: impl core::future::Future<Output = Result<usize, ApplyError>>,
    verify: &mut PgConnection,
    expected: &[Item],
) {
    let error = apply.await.unwrap_err();
    assert!(matches!(
        error,
        ApplyError::RefusedTable { table, reasons }
            if table == "items"
                && matches!(
                    reasons.as_slice(),
                    [Incompatibility::ColumnDropped { column }] if column == "label"
                )
    ));
    assert_eq!(load_items(verify), expected);
}

/// `apply_diffset_bytes_async` dispatches uploaded **patchset** bytes: parse,
/// reconstruct against the catalog, and apply. Covers the patchset arm plus
/// the byte-parse entry point.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn diffset_bytes_async_applies_patchset_bytes() {
    let db = common::pg_database();
    let url = db.url();

    common::multi_thread_rt().block_on(async move {
        let mut verify = PgConnection::establish(&url).expect("PG connection");
        sql_query(PG_DDL)
            .execute(&mut verify)
            .expect("create table");
        let mut conn = AsyncPgConnection::establish(&url)
            .await
            .expect("async pg connect");

        let engine: SubscriptionEngine<PgChangeEvent, DefaultIds> =
            SubscriptionEngine::new(db.read());
        let adapter = PgAdapter::new(engine.database()).expect("the catalog indexes");
        let table = items_table();

        let insert_batch = PatchSet::<SimpleTable, String, Vec<u8>>::new()
            .insert(
                Insert::from(table.clone())
                    .set(0, 1_i64)
                    .unwrap()
                    .set(1, Value::Text("a".into()))
                    .unwrap()
                    .set(2, 10_i64)
                    .unwrap(),
            )
            .insert(
                Insert::from(table.clone())
                    .set(0, 2_i64)
                    .unwrap()
                    .set(1, Value::Text("b".into()))
                    .unwrap()
                    .set(2, 20_i64)
                    .unwrap(),
            );
        assert_refused_upload(
            engine.apply_patchset_async(&insert_batch, &RefusedItems, &mut conn, &adapter),
            &mut verify,
            &[],
        )
        .await;
        let insert_bytes = insert_batch.build();
        assert_refused_upload(
            engine.apply_diffset_bytes_async(&insert_bytes, &RefusedItems, &mut conn, &adapter),
            &mut verify,
            &[],
        )
        .await;

        let n = engine
            .apply_diffset_bytes_async(&insert_bytes, &NoRefusals, &mut conn, &adapter)
            .await
            .expect("apply patchset bytes");
        assert_eq!(n, 2, "two rows inserted from patchset bytes");
        assert_eq!(
            load_items(&mut verify),
            vec![
                Item {
                    id: 1,
                    label: "a".into(),
                    qty: 10
                },
                Item {
                    id: 2,
                    label: "b".into(),
                    qty: 20
                },
            ]
        );

        let changes = sqlite_diff_rs::ChangeSet::<SimpleTable, String, Vec<u8>>::new().update(
            Update::<_, sqlite_diff_rs::ChangesetFormat, String, Vec<u8>>::from(table.clone())
                .set(0, 1_i64, 3_i64)
                .unwrap(),
        );
        let changes_bytes = changes.build();
        let before = load_items(&mut verify);
        assert_refused_upload(
            engine.apply_diffset_bytes_async(&changes_bytes, &RefusedItems, &mut conn, &adapter),
            &mut verify,
            &before,
        )
        .await;
        assert_refused_upload(
            engine.apply_changeset_async(&changes, &RefusedItems, &mut conn, &adapter),
            &mut verify,
            &before,
        )
        .await;
        assert_eq!(
            engine
                .apply_diffset_bytes_async(&changes_bytes, &NoRefusals, &mut conn, &adapter)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            load_items(&mut verify),
            vec![
                Item {
                    id: 2,
                    label: "b".into(),
                    qty: 20
                },
                Item {
                    id: 3,
                    label: "a".into(),
                    qty: 10
                },
            ]
        );
        let moved = sqlite_diff_rs::ChangeSet::<SimpleTable, String, Vec<u8>>::new().update(
            Update::<_, sqlite_diff_rs::ChangesetFormat, String, Vec<u8>>::from(table.clone())
                .set(0, 3_i64, 1_i64)
                .unwrap(),
        );
        assert_eq!(
            engine
                .apply_changeset_async(&moved, &NoRefusals, &mut conn, &adapter)
                .await
                .unwrap(),
            1
        );
        assert_eq!(load_items(&mut verify), before);
        let update_bytes = PatchSet::<SimpleTable, String, Vec<u8>>::new()
            .update(
                Update::<_, PatchsetFormat, String, Vec<u8>>::from(table)
                    .set(0, 2_i64)
                    .unwrap()
                    .set(1, Value::Text("bb".into()))
                    .unwrap(),
            )
            .build();
        let n = engine
            .apply_diffset_bytes_async(&update_bytes, &NoRefusals, &mut conn, &adapter)
            .await
            .expect("apply update bytes");
        assert_eq!(n, 1, "one row updated from patchset bytes");
        let row: Item = sql_query("SELECT id, label, qty FROM items WHERE id = 2")
            .get_result(&mut verify)
            .expect("load id=2");
        assert_eq!(
            row,
            Item {
                id: 2,
                label: "bb".into(),
                qty: 20
            }
        );
    });
}
