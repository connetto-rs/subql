//! PostgreSQL CDC dispatch over an insert, update and delete sequence.

use diesel::prelude::*;
use sqlparser::dialect::PostgreSqlDialect;

use sql_traits::structs::ParserDB;

// Diesel schema + model

diesel::table! {
    readings (sensor_id) {
        sensor_id -> Integer,
        temperature -> Double,
        humidity -> Double,
        location -> Varchar,
    }
}

#[derive(Insertable)]
#[diesel(table_name = readings)]
struct NewReading {
    sensor_id: i32,
    temperature: f64,
    humidity: f64,
    location: String,
}

// IoT Catalog

fn iot_catalog() -> ParserDB {
    ParserDB::parse(&PostgreSqlDialect {},
        "CREATE TABLE readings (sensor_id INT PRIMARY KEY, temperature DOUBLE PRECISION, humidity DOUBLE PRECISION, location VARCHAR(100));",
    )
    .expect("iot fixture DDL parses")
}

mod dml_setup {
    use super::NewReading;
    use diesel::prelude::*;

    pub(super) fn setup_postgres(pg: &mut PgConnection, slot: &str) {
        diesel::sql_query(
            "CREATE TABLE IF NOT EXISTS readings (
            sensor_id INT PRIMARY KEY,
            temperature DOUBLE PRECISION,
            humidity DOUBLE PRECISION,
            location VARCHAR(100)
        )",
        )
        .execute(pg)
        .expect("PG CREATE TABLE");

        diesel::sql_query("ALTER TABLE readings REPLICA IDENTITY FULL")
            .execute(pg)
            .expect("PG REPLICA IDENTITY FULL");

        crate::common::create_slot(pg, slot);
    }

    pub(super) fn apply_dml(pg: &mut PgConnection) {
        use super::readings::dsl;

        // INSERT (1, 35.0, 45.0, 'warehouse-A')
        let r1 = NewReading {
            sensor_id: 1,
            temperature: 35.0,
            humidity: 45.0,
            location: "warehouse-A".into(),
        };
        diesel::insert_into(dsl::readings)
            .values(&r1)
            .execute(pg)
            .expect("PG insert 1");

        // INSERT (2, 28.0, 35.0, 'warehouse-B')
        let r2 = NewReading {
            sensor_id: 2,
            temperature: 28.0,
            humidity: 35.0,
            location: "warehouse-B".into(),
        };
        diesel::insert_into(dsl::readings)
            .values(&r2)
            .execute(pg)
            .expect("PG insert 2");

        // UPDATE readings SET temperature = 40.0 WHERE sensor_id = 1
        diesel::update(dsl::readings.filter(dsl::sensor_id.eq(1)))
            .set(dsl::temperature.eq(40.0))
            .execute(pg)
            .expect("PG update");

        // DELETE FROM readings WHERE sensor_id = 2
        diesel::delete(dsl::readings.filter(dsl::sensor_id.eq(2)))
            .execute(pg)
            .expect("PG delete");
    }
}

mod engine_setup {
    use super::dml_setup::{apply_dml, setup_postgres};
    use super::iot_catalog;
    use crate::common::{assert_docker_available, drain_slot, pg_database};
    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::PostgreSqlDialect;
    use std::collections::BTreeSet;
    use subql::backend::Postgres;
    use subql::{
        DefaultIds, SubscriptionEngine, SubscriptionRequest, Wal2JsonV2Event, Wal2JsonV2Reader,
    };

    const SUBSCRIPTIONS: &[(u64, &str)] = &[
        (1, "SELECT * FROM readings WHERE temperature > 30"),
        (2, "SELECT * FROM readings WHERE location = 'warehouse-A'"),
        (
            3,
            "SELECT * FROM readings WHERE humidity < 40 AND temperature > 25",
        ),
        (4, "SELECT * FROM readings WHERE sensor_id = 1"),
    ];

    fn setup_pg_engine(
        catalog: ParserDB,
    ) -> SubscriptionEngine<Wal2JsonV2Event, DefaultIds, ParserDB> {
        let mut engine = SubscriptionEngine::new(catalog, PostgreSqlDialect {});
        for (consumer_id, sql) in SUBSCRIPTIONS {
            engine
                .register(SubscriptionRequest::<DefaultIds, Postgres>::new(
                    *consumer_id,
                    *sql,
                ))
                .unwrap_or_else(|e| panic!("register PG subscription {consumer_id}: {e}"));
        }
        engine
    }

    // Dispatch and collect matched consumers

    fn dispatch_events<E>(
        engine: &mut SubscriptionEngine<E, DefaultIds, ParserDB>,
        mut parse: impl FnMut(&[u8]) -> Result<Vec<E>, subql::WalParseError>,
        messages: &[String],
    ) -> Vec<BTreeSet<u64>>
    where
        E: subql::backend::CdcEvent,
        E::Backend: subql::compiler::literals::SqlLiteralParse,
    {
        let mut results = Vec::with_capacity(messages.len());

        for (i, msg) in messages.iter().enumerate() {
            let events = parse(msg.as_bytes())
                .unwrap_or_else(|e| panic!("Failed to parse message {i}: {e}"));

            for event in &events {
                let notifs = engine
                    .consumers(event)
                    .unwrap_or_else(|e| panic!("Dispatch failed for event {i}: {e}"));
                let consumers: BTreeSet<u64> = notifs
                    .inserted()
                    .iter()
                    .chain(notifs.deleted())
                    .chain(notifs.updated())
                    .copied()
                    .collect();
                results.push(consumers);
            }
        }

        results
    }

    // Main test

    #[test]
    #[ignore = "requires Docker; run with: cargo test --test it cdc_cross_db:: -- --ignored"]
    #[allow(clippy::print_stderr)]
    fn postgres_cdc_dispatch() {
        assert_docker_available();

        let pg_db = pg_database();
        let mut pg = pg_db.connect();

        // DDL setup
        let slot = pg_db.slot("subql_test");
        setup_postgres(&mut pg, &slot);
        apply_dml(&mut pg);

        // Capture CDC events
        let pg_messages = drain_slot(&mut pg, &slot);

        // Set up engines, one per CDC source
        let mut pg_engine = setup_pg_engine(iot_catalog());

        // Dispatch and collect results
        let mut reader = Wal2JsonV2Reader::new();
        let pg_results = dispatch_events(
            &mut pg_engine,
            |bytes| reader.parse(bytes).map(|event| event.into_iter().collect()),
            &pg_messages,
        );

        // Expected matched consumer IDs per event.
        //
        // Every subscription here is `SELECT *`, so an UPDATE that leaves a
        // subscription's predicate satisfied still changes the row image it holds.
        // The UPDATE below raises `temperature` on the row consumers 1, 2 and 4
        // match, so all three hear about it, exactly as they did for the INSERT of
        // that row. Consumer 3 wants `humidity < 40` and the row carries 45, so it
        // matches neither image and hears nothing.
        let expected: Vec<BTreeSet<u64>> = vec![
            BTreeSet::from([1, 2, 4]), // INSERT (1, 35, 45, 'warehouse-A'): temp>30, loc match, sensor match
            BTreeSet::from([3]),       // INSERT (2, 28, 35, 'warehouse-B'): hum<40 AND temp>25
            BTreeSet::from([1, 2, 4]), // UPDATE sensor_id=1 temp=40: still in all three views
            BTreeSet::from([3]),       // DELETE sensor_id=2: old row matches hum<40 AND temp>25
        ];

        assert_eq!(
            pg_results.len(),
            expected.len(),
            "Expected {} events, got {}",
            expected.len(),
            pg_results.len()
        );

        assert_eq!(pg_results, expected);
    }
}
