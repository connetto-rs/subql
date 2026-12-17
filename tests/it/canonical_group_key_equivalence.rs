#![allow(clippy::unwrap_used)]

use crate::common;
#[cfg(feature = "executor-diesel-postgres")]
use subql::backend::Backend;
use subql::backend::Pg18;

use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use sql_traits::structs::TargetName;
use subql::backend::{
    ColumnCollation, ColumnComparison, NamedColumnCollation, NoCustom, Postgres, ScalarFamily,
    Value,
};
#[cfg(feature = "executor-diesel-postgres")]
use subql::reexec::PgDieselConnector;
#[cfg(feature = "executor-diesel-postgres")]
use subql::reexec::{Connector, ReadQuery};

mod schema {
    diesel::table! {
        pg_groups (id) {
            id -> Integer,
            float_value -> Double,
            text_value -> Text,
            exact_text -> Text,
            jsonb_value -> Jsonb,
        }
    }
}

fn column(
    kind: subql::backend::ScalarFamily,
    collation: ColumnCollation<'static>,
) -> ColumnComparison<NoCustom> {
    ColumnComparison {
        kind: kind.into(),
        declared_type: String::from("test"),
        collation,
        labels: None,
    }
}

fn named(name: &str, postgres_deterministic: Option<bool>) -> ColumnCollation<'static> {
    ColumnCollation::Named(
        NamedColumnCollation::new(TargetName::new(name, false))
            .with_postgres_deterministic(postgres_deterministic),
    )
    .into_owned()
}

#[derive(Insertable)]
#[diesel(table_name = schema::pg_groups)]
struct NewPgGroup {
    id: i32,
    float_value: f64,
    text_value: String,
    exact_text: String,
    jsonb_value: serde_json::Value,
}

fn pg_rows() -> [NewPgGroup; 12] {
    [
        NewPgGroup {
            id: 1,
            float_value: 0.0,
            text_value: String::from("A"),
            exact_text: String::from("A"),
            jsonb_value: serde_json::from_str(r#"{"a":1.0,"b":true}"#).unwrap(),
        },
        NewPgGroup {
            id: 2,
            float_value: -0.0,
            text_value: String::from("a"),
            exact_text: String::from("a"),
            jsonb_value: serde_json::from_str(r#"{"b":true,"a":1.00}"#).unwrap(),
        },
        NewPgGroup {
            id: 3,
            float_value: f64::NAN,
            text_value: String::from("B"),
            exact_text: String::from("B"),
            jsonb_value: serde_json::from_str(r#"{"a":2,"b":true}"#).unwrap(),
        },
        NewPgGroup {
            id: 4,
            float_value: f64::from_bits(0x7ff0_0000_0000_0001),
            text_value: String::from("b"),
            exact_text: String::from("b"),
            jsonb_value: serde_json::from_str(r#"{"b":true,"a":2.0}"#).unwrap(),
        },
        NewPgGroup {
            id: 5,
            float_value: 0.0,
            text_value: String::from("C"),
            exact_text: String::from("C"),
            jsonb_value: serde_json::from_str(r#"{"a":1e2,"big":1234567890123456789012345.0}"#)
                .unwrap(),
        },
        NewPgGroup {
            id: 6,
            float_value: -0.0,
            text_value: String::from("c"),
            exact_text: String::from("c"),
            jsonb_value: serde_json::from_str(r#"{"big":1234567890123456789012345.00,"a":100}"#)
                .unwrap(),
        },
        NewPgGroup {
            id: 7,
            float_value: 0.0,
            text_value: String::from("D"),
            exact_text: String::from("D"),
            jsonb_value: serde_json::from_str(r#"{"duplicate":1,"duplicate":2}"#).unwrap(),
        },
        NewPgGroup {
            id: 8,
            float_value: -0.0,
            text_value: String::from("d"),
            exact_text: String::from("d"),
            jsonb_value: serde_json::from_str(r#"{"duplicate":2}"#).unwrap(),
        },
        // Exponent spellings of one value. `1e-3` and `0.001` group together, and both
        // differ from the neighbouring pair below.
        NewPgGroup {
            id: 9,
            float_value: 0.0,
            text_value: String::from("E"),
            exact_text: String::from("E"),
            jsonb_value: serde_json::from_str(r#"{"e":1e-3,"f":1E2}"#).unwrap(),
        },
        NewPgGroup {
            id: 10,
            float_value: -0.0,
            text_value: String::from("e"),
            exact_text: String::from("e"),
            jsonb_value: serde_json::from_str(r#"{"f":100.000,"e":0.001}"#).unwrap(),
        },
        // Differ in the twenty-fifth significant digit, which an f64 cannot hold, so a
        // lossy path would group these together and PostgreSQL does not.
        NewPgGroup {
            id: 11,
            float_value: 0.0,
            text_value: String::from("F"),
            exact_text: String::from("F"),
            jsonb_value: serde_json::from_str(r#"{"n":1234567890123456789012345}"#).unwrap(),
        },
        NewPgGroup {
            id: 12,
            float_value: -0.0,
            text_value: String::from("f"),
            exact_text: String::from("f"),
            jsonb_value: serde_json::from_str(r#"{"n":1234567890123456789012346}"#).unwrap(),
        },
    ]
}

#[cfg(feature = "executor-diesel-postgres")]
fn pg_jsonb(value: &serde_json::Value) -> Value<Postgres> {
    Value::Jsonb(sql_values::postgres::PgJsonb::parse(&value.to_string()).unwrap())
}

#[cfg(feature = "executor-diesel-postgres")]
#[test]
#[ignore = "requires Docker"]
fn postgres_keys_match_group_by_equality() {
    use schema::pg_groups::dsl as groups;

    let db = common::pg_database();
    let mut connection = db.connect();
    connection
        .batch_execute(
            "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
             CREATE TABLE pg_groups (
                 id INTEGER PRIMARY KEY,
                 float_value DOUBLE PRECISION NOT NULL,
                 text_value TEXT COLLATE ci NOT NULL,
                 exact_text TEXT COLLATE \"C\" NOT NULL,
                 jsonb_value JSONB NOT NULL
             );",
        )
        .unwrap();
    let rows = pg_rows();
    diesel::insert_into(groups::pg_groups)
        .values(&rows)
        .execute(&mut connection)
        .unwrap();

    let float_groups = groups::pg_groups
        .group_by(groups::float_value)
        .select((groups::float_value, diesel::dsl::count_star()))
        .load::<(f64, i64)>(&mut connection)
        .unwrap();
    assert_eq!(float_groups.len(), 2);
    let float_encoder = Postgres::<Pg18>::group_key_encoder(vec![column(
        ScalarFamily::Float,
        ColumnCollation::DatabaseDefault,
    )])
    .unwrap();
    assert_eq!(
        float_encoder.encode(&[Value::Float(0.0)]),
        float_encoder.encode(&[Value::Float(-0.0)])
    );
    assert_eq!(
        float_encoder.encode(&[Value::Float(f64::NAN)]),
        float_encoder.encode(&[Value::Float(f64::from_bits(0x7ff0_0000_0000_0001))])
    );

    let text_groups = groups::pg_groups
        .group_by(groups::text_value)
        .select((groups::text_value, diesel::dsl::count_star()))
        .load::<(String, i64)>(&mut connection)
        .unwrap();
    assert_eq!(text_groups.len(), 6);
    assert!(Postgres::<Pg18>::group_key_encoder(vec![column(
        ScalarFamily::String,
        named("ci", Some(false)),
    )])
    .is_none());

    let exact_groups = groups::pg_groups
        .group_by(groups::exact_text)
        .select((groups::exact_text, diesel::dsl::count_star()))
        .load::<(String, i64)>(&mut connection)
        .unwrap();
    assert_eq!(exact_groups.len(), 12);
    assert!(Postgres::<Pg18>::group_key_encoder(vec![column(
        ScalarFamily::String,
        named("C", Some(true)),
    )])
    .is_some());

    let jsonb_groups = groups::pg_groups
        .group_by(groups::jsonb_value)
        .select((groups::jsonb_value, diesel::dsl::count_star()))
        .load::<(serde_json::Value, i64)>(&mut connection)
        .unwrap();
    assert_eq!(jsonb_groups.len(), 7);
    let jsonb_encoder = Postgres::<Pg18>::group_key_encoder(vec![column(
        ScalarFamily::Jsonb,
        ColumnCollation::DatabaseDefault,
    )])
    .unwrap();
    assert_eq!(
        jsonb_encoder.encode(&[pg_jsonb(&rows[0].jsonb_value)]),
        jsonb_encoder.encode(&[pg_jsonb(&rows[1].jsonb_value)])
    );
    assert_eq!(
        jsonb_encoder.encode(&[pg_jsonb(&rows[4].jsonb_value)]),
        jsonb_encoder.encode(&[pg_jsonb(&rows[5].jsonb_value)])
    );
    assert_eq!(
        jsonb_encoder.encode(&[pg_jsonb(&rows[6].jsonb_value)]),
        jsonb_encoder.encode(&[pg_jsonb(&rows[7].jsonb_value)])
    );
    // Exponent spellings of one value fold together.
    assert_eq!(
        jsonb_encoder.encode(&[pg_jsonb(&rows[8].jsonb_value)]),
        jsonb_encoder.encode(&[pg_jsonb(&rows[9].jsonb_value)])
    );
    // Differing in the twenty-fifth significant digit, which an f64 cannot hold, so a
    // lossy path would fold these and PostgreSQL does not.
    assert_ne!(
        jsonb_encoder.encode(&[pg_jsonb(&rows[10].jsonb_value)]),
        jsonb_encoder.encode(&[pg_jsonb(&rows[11].jsonb_value)])
    );

    let connector = PgDieselConnector::new(db.connect());
    let query = ReadQuery::owned(
        String::from("SELECT id FROM pg_groups WHERE jsonb_value = $1 ORDER BY id"),
        vec![pg_jsonb(&rows[0].jsonb_value)],
    );
    let page = connector.read_page(&query, 4096, &()).unwrap();
    assert_eq!(page.value.rows.len(), 2);
}
