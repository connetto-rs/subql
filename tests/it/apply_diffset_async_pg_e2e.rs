//! Asynchronous uploads apply diffs to PostgreSQL.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, Connection, PgConnection, QueryDsl, QueryableByName, RunQueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection};
use serde_json::json;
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

/// An enum column binds by its label, in a key and through a domain too,
/// whichever schema holds the type, beside a type looked up by name, and
/// PostgreSQL refuses a label the type lacks.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn enum_columns_take_their_label() {
    #[derive(QueryableByName, Debug, PartialEq)]
    struct Printed {
        #[diesel(sql_type = diesel::sql_types::Text)]
        row: String,
    }
    fn printed(conn: &mut PgConnection) -> Vec<String> {
        sql_query("SELECT resources::text AS row FROM resources ORDER BY id")
            .load::<Printed>(conn)
            .unwrap()
            .into_iter()
            .map(|printed| printed.row)
            .collect()
    }

    let db = common::pg_database();
    db.apply(
        "CREATE EXTENSION vector; CREATE SCHEMA authz; \
         CREATE TYPE authz.resource_kind AS ENUM ('ownable', 'team'); \
         CREATE DOMAIN parent_kind AS authz.resource_kind; \
         CREATE TABLE resources (id INT, kind authz.resource_kind, parent parent_kind, emb vector(1), \
         PRIMARY KEY (id, kind));",
    );
    let url = db.url();
    let engine: SubscriptionEngine<PgChangeEvent, DefaultIds> = SubscriptionEngine::new(db.read());
    let adapter = PgAdapter::new(engine.database()).expect("the catalog indexes");
    let table = SimpleTable::new(
        "resources",
        &[("id", ""), ("kind", ""), ("parent", ""), ("emb", "")],
        &[0, 1],
    );
    let resource = |id: i64, kind: Value<String, Vec<u8>>, parent: Value<String, Vec<u8>>| {
        PatchSet::<SimpleTable, String, Vec<u8>>::new()
            .insert(
                Insert::from(table.clone())
                    .set(0, id)
                    .unwrap()
                    .set(1, kind)
                    .unwrap()
                    .set(2, parent)
                    .unwrap()
                    .set(3, 1.0_f32.to_le_bytes().to_vec())
                    .unwrap(),
            )
            .build()
    };
    let text = |label: &str| Value::Text(label.into());

    common::multi_thread_rt().block_on(async {
        let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
        for upload in [
            resource(1, text("ownable"), text("team")),
            resource(2, text("team"), Value::Null),
        ] {
            assert_eq!(
                engine
                    .apply_diffset_bytes_async(&upload, &NoRefusals, &mut conn, &adapter)
                    .await
                    .unwrap(),
                1
            );
        }
        for (kind, refusal) in [
            (
                text("planet"),
                "invalid input value for enum authz.resource_kind: \"planet\"",
            ),
            (
                Value::Integer(1),
                "column `kind` expects enum label TEXT or NULL, got INTEGER",
            ),
        ] {
            let error = engine
                .apply_diffset_bytes_async(
                    &resource(3, kind, Value::Null),
                    &NoRefusals,
                    &mut conn,
                    &adapter,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(refusal), "{error}");
        }
    });

    let mut conn = db.connect();
    assert_eq!(
        printed(&mut conn),
        ["(1,ownable,team,[1])", "(2,team,,[1])"]
    );
    let changes = sqlite_diff_rs::ChangeSet::<SimpleTable, String, Vec<u8>>::new().update(
        Update::<_, sqlite_diff_rs::ChangesetFormat, String, Vec<u8>>::from(table)
            .set(0, 1_i64, 1_i64)
            .unwrap()
            .set(1, text("ownable"), text("team"))
            .unwrap()
            .set(2, text("team"), text("ownable"))
            .unwrap(),
    );
    assert_eq!(
        engine
            .apply_changeset(&changes, &NoRefusals, &mut conn, &adapter)
            .unwrap(),
        1
    );
    assert_eq!(
        printed(&mut conn),
        ["(1,team,ownable,[1])", "(2,team,,[1])"]
    );
}

const GRANTS_DDL: &str = "CREATE SCHEMA authz; \
     CREATE TYPE authz.\"Resource Kind\" AS ENUM ('ownable', 'team'); \
     CREATE DOMAIN parent_kind AS authz.\"Resource Kind\" CHECK (VALUE <> 'ownable'); \
     CREATE TABLE grants (id INT PRIMARY KEY, kinds authz.\"Resource Kind\"[], \
     parents parent_kind[]);";

diesel::table! {
    grants (id) {
        id -> Integer,
        kinds -> Nullable<Array<Nullable<Text>>>,
        parents -> Nullable<Array<Nullable<Text>>>,
    }
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn array_to_json(
        array: diesel::sql_types::Nullable<
            diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Text>>,
        >,
    ) -> diesel::sql_types::Nullable<diesel::sql_types::Json>;
}

/// An array of an enum, or of a domain over one, lands from the replica's
/// JSON array text without a registered binder, whatever the type's schema
/// and spelling, and a label or element the type cannot hold is refused.
#[test]
fn enum_array_columns_take_their_labels() {
    let db = common::pg_database();
    db.apply(GRANTS_DDL);
    let engine: SubscriptionEngine<PgChangeEvent, DefaultIds> = SubscriptionEngine::new(db.read());
    let adapter = PgAdapter::new(engine.database()).expect("the catalog indexes");
    let table = SimpleTable::new(
        "grants",
        &[("id", ""), ("kinds", ""), ("parents", "")],
        &[0],
    );
    let grant = |id: i64, kinds: Value<String, Vec<u8>>, parents: Value<String, Vec<u8>>| {
        PatchSet::<SimpleTable, String, Vec<u8>>::new()
            .insert(
                Insert::from(table.clone())
                    .set(0, id)
                    .unwrap()
                    .set(1, kinds)
                    .unwrap()
                    .set(2, parents)
                    .unwrap(),
            )
            .build()
    };
    let text = |array: &str| Value::Text(array.into());

    common::multi_thread_rt().block_on(async {
        let mut conn = AsyncPgConnection::establish(&db.url()).await.unwrap();
        for upload in [
            grant(1, text(r#"["ownable",null,"team"]"#), text(r#"["team"]"#)),
            grant(2, text(r#"[["ownable"],["team"]]"#), Value::Null),
            grant(3, text("[]"), text("[]")),
        ] {
            assert_eq!(
                engine
                    .apply_diffset_bytes_async(&upload, &NoRefusals, &mut conn, &adapter)
                    .await
                    .unwrap(),
                1
            );
        }
        for (kinds, parents, refusal) in [
            (
                text(r#"["planet"]"#),
                Value::Null,
                "invalid input value for enum authz.\"Resource Kind\": \"planet\"",
            ),
            (
                Value::Null,
                text(r#"["ownable"]"#),
                "value for domain parent_kind violates check constraint",
            ),
            (
                text("[1]"),
                Value::Null,
                "column `kinds` expects a JSON array of its element type, got TEXT that is not",
            ),
        ] {
            let error = engine
                .apply_diffset_bytes_async(
                    &grant(4, kinds, parents),
                    &NoRefusals,
                    &mut conn,
                    &adapter,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(refusal), "{error}");
        }
    });

    let mut conn = db.connect();
    let changes = sqlite_diff_rs::ChangeSet::<SimpleTable, String, Vec<u8>>::new().update(
        Update::<_, sqlite_diff_rs::ChangesetFormat, String, Vec<u8>>::from(table)
            .set(0, 1_i64, 1_i64)
            .unwrap()
            .set(1, text(r#"["ownable",null,"team"]"#), text(r#"["team"]"#))
            .unwrap(),
    );
    assert_eq!(
        engine
            .apply_changeset(&changes, &NoRefusals, &mut conn, &adapter)
            .unwrap(),
        1
    );
    let stored = grants::table
        .order(grants::id)
        .select((array_to_json(grants::kinds), array_to_json(grants::parents)))
        .load::<(Option<serde_json::Value>, Option<serde_json::Value>)>(&mut conn)
        .unwrap();
    assert_eq!(
        stored,
        [
            (Some(json!(["team"])), Some(json!(["team"]))),
            (Some(json!([["ownable"], ["team"]])), None),
            (Some(json!([])), Some(json!([]))),
        ]
    );
}
