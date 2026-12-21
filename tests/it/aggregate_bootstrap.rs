//! Generated aggregate seeds install PostgreSQL results.

#![allow(clippy::unwrap_used)]

use diesel::{QueryableByName, RunQueryDsl};
use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::testing::TestEvent;
use subql::{AggValue, DefaultIds, NumericValue, SubscriptionEngine, SubscriptionRequest};

const DDL: &str =
    "CREATE TABLE t (id INT PRIMARY KEY, amount INT, status TEXT, big BIGINT, \"a\"\"b\" TEXT)";
type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

#[derive(QueryableByName)]
struct SeedRow {
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Text>>)]
    cells: Vec<Option<String>>,
}

fn install_server_seed(
    statement: &str,
    inserted: &str,
) -> Vec<subql::AggregateValueUpdate<DefaultIds>> {
    let database = crate::common::pg_database();
    database.apply(DDL);
    if !inserted.is_empty() {
        database.apply(inserted);
    }
    let mut engine: Engine = SubscriptionEngine::new(database.read());
    let registered = engine
        .register(SubscriptionRequest::new(1, statement).binds(vec![Value::Int(0)]))
        .unwrap();
    let bootstrap = registered
        .served()
        .unwrap()
        .aggregate_bootstrap
        .as_ref()
        .unwrap();
    assert_eq!(bootstrap.query.binds(), &[Value::Int(0)]);
    // The generated projection has a runtime-defined shape.
    let rows = diesel::sql_query(format!(
        "SELECT ARRAY(SELECT value FROM json_each_text(row_to_json(seed))) AS cells FROM ({}) seed",
        bootstrap.query.sql(),
    ))
    .bind::<diesel::sql_types::Integer, _>(0)
    .load::<SeedRow>(&mut database.connect())
    .unwrap();
    let rows = rows
        .into_iter()
        .map(|row| {
            assert_eq!(row.cells.len(), bootstrap.kinds.len());
            row.cells
                .into_iter()
                .zip(&bootstrap.kinds)
                .map(|(cell, kind)| {
                    let Some(cell) = cell else {
                        return Value::<Postgres>::Null;
                    };
                    match kind {
                        ScalarFamily::Int => Value::Int(cell.parse().unwrap()),
                        ScalarFamily::Float => Value::Float(cell.parse().unwrap()),
                        ScalarFamily::Decimal => Value::Decimal(crate::common::decimal(&cell)),
                        ScalarFamily::String => Value::String(cell),
                        other => panic!("unexpected seed kind {other:?}"),
                    }
                })
                .collect()
        })
        .collect();
    subql::Install::install(
        &mut engine,
        registered.subscription_id,
        subql::AggregateSeedInstall { rows, fence: None },
    )
    .unwrap()
    .updates
}

#[test]
fn a_seed_row_decodes_into_the_value_it_describes() {
    for (projection, inserted, expected) in [
        (
            "COUNT(*)",
            "INSERT INTO t (id, amount) VALUES (1,2),(2,4),(3,6),(4,NULL),(5,NULL)",
            AggValue::CountStar(5),
        ),
        (
            "COUNT(amount)",
            "INSERT INTO t (id, amount) VALUES (1,2),(2,4),(3,6),(4,NULL),(5,NULL)",
            AggValue::CountColumn(3),
        ),
        (
            "SUM(amount)",
            "INSERT INTO t (id, amount) VALUES (1,10)",
            AggValue::Sum(Some(NumericValue::Integer(10))),
        ),
        (
            "SUM(amount)",
            "INSERT INTO t (id, amount) VALUES (1,-1),(2,-3)",
            AggValue::Sum(Some(NumericValue::Integer(-4))),
        ),
        (
            "AVG(amount)",
            "INSERT INTO t (id, amount) VALUES (1,1),(2,2),(3,3),(4,4)",
            AggValue::Avg(Some(NumericValue::Decimal(
                "2.5000000000000000".parse().expect("decimal result"),
            ))),
        ),
        (
            "VAR_POP(amount)",
            "INSERT INTO t (id, amount) VALUES (1,2),(2,4),(3,6)",
            AggValue::VarPop(Some(8.0 / 3.0)),
        ),
        (
            "STDDEV_POP(amount)",
            "INSERT INTO t (id, amount) VALUES (1,2),(2,4),(3,6)",
            AggValue::StddevPop(Some((8.0f64 / 3.0).sqrt())),
        ),
        ("COUNT(*)", "", AggValue::CountStar(0)),
        ("SUM(amount)", "", AggValue::Sum(None)),
        ("AVG(amount)", "", AggValue::Avg(None)),
    ] {
        let updates = install_server_seed(
            &format!("SELECT {projection} FROM t WHERE id > $1"),
            inserted,
        );
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].folded_value(), Some(expected));
    }
    let updates = install_server_seed(
        "SELECT \"a\"\"b\", SUM(big) FROM t WHERE id > $1 GROUP BY \"a\"\"b\" HAVING SUM(big) > 9007199254740992",
        "INSERT INTO t (id, big, \"a\"\"b\") VALUES (1,9007199254740993,'north'),(2,1,'south')",
    );
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].group.as_ref().unwrap().values,
        vec![Value::String("north".into())]
    );
    assert_eq!(
        updates[0].folded_value(),
        Some(AggValue::Sum(Some(NumericValue::Decimal(
            "9007199254740993".parse().expect("decimal result")
        ))))
    );
}
