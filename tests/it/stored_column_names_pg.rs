//! PostgreSQL reads resolve stored column names.
#![allow(clippy::unwrap_used)]

use crate::common;

#[cfg(feature = "membership-term")]
use diesel::sql_types::BigInt;
#[cfg(feature = "membership-term")]
use diesel::QueryableByName;
use diesel::{sql_query, PgConnection, RunQueryDsl};
use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Value};
use subql::reexec::{AutoResolvingEngine, PgDieselConnector, SnapshotResult, SyncMode};
use subql::{
    AggregateResultValue, AggregateValueChange, DefaultIds, PgChangeEvent, Registered,
    SubscriptionEngine, SubscriptionRequest, Tier,
};

const LEDGER: &str = "CREATE TABLE ledger (Id INT PRIMARY KEY, Region TEXT NOT NULL, \
                      Amount INT NOT NULL);";

type Engine = AutoResolvingEngine<PgChangeEvent, DefaultIds, ParserDB, SyncMode<PgDieselConnector>>;

fn ledger(db: &common::pg::PgDatabase) -> (PgConnection, Engine) {
    let mut conn = db.connect();
    for statement in [
        LEDGER,
        "ALTER TABLE ledger REPLICA IDENTITY FULL",
        "INSERT INTO ledger VALUES (1, 'North', 5), (2, 'South', 7)",
    ] {
        sql_query(statement).execute(&mut conn).expect(statement);
    }
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, LEDGER).expect("catalog");
    let inner = SubscriptionEngine::<PgChangeEvent, DefaultIds, ParserDB>::new(catalog);
    let engine = AutoResolvingEngine::new(inner, SyncMode(PgDieselConnector::new(db.connect())));
    (conn, engine)
}

#[cfg(feature = "membership-term")]
#[derive(QueryableByName)]
struct Counted {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

/// How many rows the server answers `sql` with, or a panic carrying the
/// server's refusal and the statement it refused.
#[cfg(feature = "membership-term")]
fn rows_answering(conn: &mut PgConnection, sql: &str) -> i64 {
    let counted: Vec<Counted> = sql_query(format!("SELECT count(*) AS n FROM ({sql}) AS read"))
        .load(conn)
        .unwrap_or_else(|error| panic!("the server refused the read: {error}\n{sql}"));
    counted[0].n
}

/// Register `sql`, asserting the tier `expected` accepts.
fn register(engine: &mut Engine, sql: &str, expected: fn(&Tier) -> bool) -> Registered {
    let registered = engine
        .register(SubscriptionRequest::<DefaultIds, Pg18>::new(1u64, sql), ())
        .unwrap_or_else(|error| panic!("{sql} registers: {error:?}"));
    assert!(
        expected(&registered.tier),
        "unexpected tier for {sql}: {:?}",
        registered.tier
    );
    registered
}

/// A grouped `MIN` is re-read by the database, and its seed names the group
/// and the aggregated column.
#[test]
#[ignore = "requires Docker"]
fn a_grouped_reread_seed_names_each_column_as_postgres_stores_it() {
    common::assert_docker_available();
    let db = common::pg_database();
    let (_conn, mut engine) = ledger(&db);
    let subscription = register(
        &mut engine,
        "SELECT Region, MIN(Amount) FROM ledger GROUP BY Region",
        |tier| matches!(tier, Tier::GroupedScalar { .. }),
    )
    .subscription_id;

    let snapshot = engine
        .snapshot(subscription)
        .expect("the seed reads")
        .expect("the subscription exists");

    let SnapshotResult::GroupedAggregate { updates, .. } = snapshot else {
        panic!("expected a grouped snapshot, got {snapshot:?}");
    };
    let mut minima: Vec<_> = updates.into_iter().map(|update| update.change).collect();
    minima.sort_by_key(|change| format!("{change:?}"));
    assert_eq!(
        minima,
        [5, 7].map(
            |amount| AggregateValueChange::Set(AggregateResultValue::Scalar(Value::Int(amount)))
        )
    );
}
#[cfg(feature = "membership-term")]
mod membership {
    use super::rows_answering;
    use crate::common;

    use diesel::{sql_query, RunQueryDsl};
    use sql_traits::structs::ParserDB;

    use subql::backend::{Pg18, Value};

    use subql::term::TermDescription;
    use subql::testing::{deployment, TestEvent};
    use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

    const SCHEMA: &str = "CREATE TABLE teams (Id INTEGER PRIMARY KEY);
        CREATE TABLE team_members (TeamId INTEGER REFERENCES teams (Id), UserId TEXT,
                                   PRIMARY KEY (TeamId, UserId));
        CREATE TABLE notes (Id INTEGER PRIMARY KEY, TeamId INTEGER);";

    const TERM: &str = "SELECT * FROM notes WHERE TeamId IN \
         (SELECT TeamId FROM team_members WHERE UserId = current_setting('app.user_id', true))";

    /// The seed read subql hands the caller selects the membership's subject
    /// by its stored name, so the server answers it.
    #[test]
    #[ignore = "requires Docker"]
    fn a_membership_seed_names_each_column_as_postgres_stores_it() {
        common::assert_docker_available();
        let db = common::pg_database();
        let mut conn = db.connect();
        for statement in SCHEMA.split(';').filter(|s| !s.trim().is_empty()) {
            sql_query(statement).execute(&mut conn).expect(statement);
        }
        for statement in [
            "INSERT INTO teams VALUES (1)",
            "INSERT INTO team_members VALUES (1, 'alice')",
            "SET app.user_id = 'alice'",
        ] {
            sql_query(statement).execute(&mut conn).expect(statement);
        }
        let engine = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds, ParserDB>::new(
            deployment::db(SCHEMA),
        )
        .with_deployment(deployment::callers());
        let request =
            SubscriptionRequest::new(1u64, TERM).subscriber(Value::String("alice".into()));
        let TermDescription::Membership(description) =
            engine.describe_terms(&request).unwrap().remove(0)
        else {
            panic!("a membership subquery is described with its seed read");
        };

        assert_eq!(rows_answering(&mut conn, &description.seed_sql), 1);
    }
}
