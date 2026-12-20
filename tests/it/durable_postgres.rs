use sql_traits::structs::ParserDB;
use subql::backend::{Pg18, Postgres, Value};
use subql::reexec::ReExecutionRead;
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, DefaultIds, GroupedScalarSeedInstall, Install, PgLsn, ScalarInstall,
    SubscriptionEngine, SubscriptionRequest, TableId, Tier,
};

type LiveEvent = TestEvent<Pg18, PgLsn>;

const SCHEMA: &str = "
CREATE TABLE items (id INTEGER PRIMARY KEY, cost INTEGER, qty INTEGER, status TEXT);
CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
CREATE TABLE projects (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE project_members (project_id INTEGER REFERENCES projects(id), user_id TEXT, PRIMARY KEY (project_id, user_id));
CREATE TABLE docs (id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT);
";

fn catalog() -> ParserDB {
    deployment::db(SCHEMA)
}

fn table_id(name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres, _>(&catalog(), name).expect("the table resolves")
}

#[test]
fn live_extremes_enter_read_tiers_and_emit_read_triggers() {
    // The ordinary scalar MIN query.
    let mut engine = SubscriptionEngine::<LiveEvent, DefaultIds, _>::new(catalog());
    let registered = engine
        .register(SubscriptionRequest::new(1, "SELECT MIN(cost) FROM items"))
        .expect("a scalar extreme registers");
    assert!(
        matches!(registered.tier, Tier::Scalar { .. }),
        "the ordinary MIN query enters the read-backed tier"
    );
    Install::install(
        &mut engine,
        registered.subscription_id,
        ScalarInstall {
            value: Value::Int(10),
            checkpoint: Some(PgLsn(5)),
            fence: None,
        },
    )
    .expect("the current minimum installs");
    let removed = TestEvent::delete(
        table_id("items"),
        vec![
            Value::Int(1),
            Value::Int(10),
            Value::Int(2),
            Value::String("a".into()),
        ],
    )
    .with_pk_columns([0u16])
    .with_checkpoint(PgLsn(10));
    let output = engine.dispatch(&removed).expect("the removal dispatches");
    assert_eq!(
        output.triggers().len(),
        1,
        "removing the current extreme emits a read trigger"
    );
    assert!(
        matches!(output.triggers()[0].read, ReExecutionRead::Subscription),
        "the live path must re-read the source, which cannot recover an intermediate extreme after a compensation"
    );

    // The ordinary grouped MAX query.
    let mut engine = SubscriptionEngine::<LiveEvent, DefaultIds, _>::new(catalog());
    let registered = engine
        .register(SubscriptionRequest::new(
            2,
            "SELECT status, MAX(cost) FROM items GROUP BY status",
        ))
        .expect("a grouped extreme registers");
    assert!(
        matches!(registered.tier, Tier::GroupedScalar { .. }),
        "the ordinary grouped MAX query enters the read-backed tier"
    );
    Install::install(
        &mut engine,
        registered.subscription_id,
        GroupedScalarSeedInstall {
            rows: vec![
                vec![Value::String("a".into()), Value::Int(10), Value::Int(2)],
                vec![Value::String("b".into()), Value::Int(30), Value::Int(1)],
            ],
            fence: Some(PgLsn(5)),
        },
    )
    .expect("the grouped seed installs");
    let removed = TestEvent::delete(
        table_id("items"),
        vec![
            Value::Int(1),
            Value::Int(10),
            Value::Int(2),
            Value::String("a".into()),
        ],
    )
    .with_pk_columns([0u16])
    .with_checkpoint(PgLsn(10));
    let output = engine.dispatch(&removed).expect("the removal dispatches");
    assert_eq!(
        output.triggers().len(),
        1,
        "only the displaced group re-reads"
    );
    let ReExecutionRead::GroupedScalar { query, .. } = &output.triggers()[0].read else {
        panic!("the displaced group answers with its scoped read");
    };
    assert_eq!(
        query.binds(),
        &[Value::String("a".into())],
        "group a's scoped read triggers"
    );
}
