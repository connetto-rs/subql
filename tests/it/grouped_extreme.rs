//! Grouped extrema fold cheap changes and re-read only a displaced group.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, RowKind, ScalarFamily, Value};
use subql::reexec::ReExecutionRead;
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggregateResultValue, AggregateValueChange, DefaultIds, DispatchError,
    GroupedScalarInstall, GroupedScalarSeedInstall, Install, MaintenanceStopReason, PgLsn,
    ScalarInstall, SubscriptionEngine, SubscriptionRequest, Tier, TierKind, ValueError,
};

use crate::common::altered_cell::AlteredCell;
use crate::common::postgres_engine;

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, status TEXT);";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds>;

fn row(id: i64, region: Value<Postgres>, amount: Value<Postgres>) -> Vec<Value<Postgres>> {
    vec![Value::Int(id), region, amount, Value::String("paid".into())]
}

fn text_row(id: i64, region: &str, amount: i64) -> Vec<Value<Postgres>> {
    row(id, Value::String(region.into()), Value::Int(amount))
}

fn register(engine: &mut Engine, function: &str) -> (u64, subql::AggregateBootstrap) {
    let sql = format!(
        "SELECT region, {function}(amount) FROM orders WHERE status = 'paid' GROUP BY region"
    );
    let registered = engine
        .register(SubscriptionRequest::new(7u64, sql))
        .expect("grouped extreme registers");
    let Tier::GroupedScalar { bootstrap } = registered.tier else {
        panic!("expected grouped scalar tier")
    };
    (registered.subscription_id, bootstrap)
}

fn seed(
    engine: &mut Engine,
    subscription: u64,
    rows: Vec<Vec<Value<Postgres>>>,
) -> subql::AggregateMaintenanceOutput<DefaultIds, Pg18, PgLsn> {
    Install::install(
        engine,
        subscription,
        GroupedScalarSeedInstall {
            rows,
            fence: Some(PgLsn(5)),
        },
    )
    .expect("grouped extreme seed installs")
}

const fn scalar(value: Value<Postgres>) -> AggregateValueChange<Pg18> {
    AggregateValueChange::Set(AggregateResultValue::Scalar(value))
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn insert_folds_delete_requeries_only_the_displaced_group() {
    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        let opening = seed(
            &mut engine,
            subscription,
            vec![
                vec![Value::String("north".into()), Value::Int(5), Value::Int(2)],
                vec![Value::String("south".into()), Value::Int(9), Value::Int(2)],
            ],
        );
        let north = opening
            .updates
            .iter()
            .find(|update| update.change == scalar(Value::Int(5)))
            .and_then(|update| update.group.clone())
            .expect("north group key");

        let inserted = Event::insert(orders, text_row(3, "north", 3))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&inserted).expect("insert dispatches");
        assert_eq!(output.aggregate_updates().len(), 1);
        assert_eq!(output.aggregate_updates()[0].change, scalar(Value::Int(3)));
        assert!(output.triggers().is_empty());

        let non_extreme = Event::delete(orders, text_row(4, "south", 12))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(20));
        let output = engine.dispatch(&non_extreme).expect("delete dispatches");
        assert!(output.aggregate_updates().is_empty());
        assert!(output.triggers().is_empty());

        let displaced = Event::delete(orders, text_row(3, "north", 3))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(30));
        let output = engine.dispatch(&displaced).expect("delete dispatches");
        assert!(output.aggregate_updates().is_empty());
        assert_eq!(output.triggers().len(), 1);
        let ReExecutionRead::GroupedScalar {
            group,
            query,
            column_kinds,
        } = &output.triggers()[0].read
        else {
            panic!("expected grouped scalar read")
        };
        assert_eq!(group, &north.key);
        assert_eq!(*column_kinds, [ScalarFamily::Int, ScalarFamily::Int]);
        assert!(
            query.sql().contains("\"region\" = $1"),
            "scoped SQL was {query:?}"
        );
        assert_eq!(query.binds(), &[Value::String("north".into())]);
        assert!(!query.sql().contains("south"));

        let installed = Install::install(
            &mut engine,
            subscription,
            GroupedScalarInstall {
                group: north.key.clone(),
                row: vec![Value::Int(5), Value::Int(1)],
                checkpoint: Some(PgLsn(30)),
                fence: None,
            },
        )
        .expect("scoped result installs");
        assert_eq!(installed.updates[0].group.as_ref(), Some(&north));
        assert_eq!(installed.updates[0].change, scalar(Value::Int(5)));
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MAX");
        let opening = seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(5),
                Value::Int(1),
            ]],
        );
        let north = opening.updates[0].group.clone().expect("north key");

        let removed = Event::delete(orders, text_row(1, "north", 5))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&removed).expect("delete dispatches");
        assert_eq!(output.aggregate_updates().len(), 1);
        assert_eq!(output.aggregate_updates()[0].group.as_ref(), Some(&north));
        assert_eq!(
            output.aggregate_updates()[0].change,
            AggregateValueChange::Remove
        );
        assert!(output.triggers().is_empty());
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(3),
            ]],
        );
        let displaced = Event::delete(orders, text_row(1, "north", 2))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&displaced).expect("delete dispatches");
        let ReExecutionRead::GroupedScalar { group, .. } = &output.triggers()[0].read else {
            panic!("expected grouped scalar read")
        };
        Install::install(
            &mut engine,
            subscription,
            GroupedScalarInstall {
                group: group.clone(),
                row: vec![Value::Int(7), Value::Int(2)],
                checkpoint: Some(PgLsn(10)),
                fence: None,
            },
        )
        .expect("scoped result installs");

        let insert = Event::insert(orders, text_row(9, "north", 5))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(20));
        let output = engine.dispatch(&insert).expect("insert dispatches");
        assert_eq!(output.aggregate_updates().len(), 1);
        assert_eq!(
            output.aggregate_updates()[0].change,
            scalar(Value::Int(5)),
            "an insert between the stale and the installed extreme must fold"
        );
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(3),
            ]],
        );
        let displaced = Event::delete(orders, text_row(1, "north", 2))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&displaced).expect("delete dispatches");
        let ReExecutionRead::GroupedScalar { group, .. } = &output.triggers()[0].read else {
            panic!("expected grouped scalar read")
        };
        Install::install(
            &mut engine,
            subscription,
            GroupedScalarInstall {
                group: group.clone(),
                row: vec![Value::Int(7), Value::Int(1)],
                checkpoint: Some(PgLsn(10)),
                fence: None,
            },
        )
        .expect("scoped result installs");

        let non_extreme = Event::delete(orders, text_row(2, "north", 9))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(20));
        let output = engine.dispatch(&non_extreme).expect("delete dispatches");
        assert_eq!(output.aggregate_updates().len(), 1);
        assert_eq!(
            output.aggregate_updates()[0].change,
            AggregateValueChange::Remove,
            "the installed count is the row count, so this delete empties the group"
        );
        assert!(output.triggers().is_empty());
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        let opening = seed(
            &mut engine,
            subscription,
            vec![
                vec![Value::String("north".into()), Value::Int(2), Value::Int(2)],
                vec![Value::String("south".into()), Value::Int(9), Value::Int(1)],
            ],
        );
        let north = opening
            .updates
            .iter()
            .find(|update| update.change == scalar(Value::Int(2)))
            .and_then(|update| update.group.clone())
            .expect("north key");
        let south = opening
            .updates
            .iter()
            .find(|update| update.change == scalar(Value::Int(9)))
            .and_then(|update| update.group.clone())
            .expect("south key");
        let event = Event::update(orders, text_row(1, "north", 2), text_row(1, "south", 1))
            .with_pk_columns([0u16])
            .with_changed_columns([1u16, 2u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("move dispatches");
        assert_eq!(output.aggregate_updates().len(), 1);
        assert_eq!(output.aggregate_updates()[0].group.as_ref(), Some(&south));
        assert_eq!(output.aggregate_updates()[0].change, scalar(Value::Int(1)));
        assert_eq!(output.triggers().len(), 1);
        let ReExecutionRead::GroupedScalar { group, .. } = &output.triggers()[0].read else {
            panic!("expected grouped scalar read")
        };
        assert_eq!(group, &north.key);
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![
                vec![Value::String("north".into()), Value::Int(2), Value::Int(2)],
                vec![Value::String("south".into()), Value::Int(9), Value::Int(2)],
            ],
        );
        let event = Event::update(
            orders,
            text_row(1, "north", 2),
            row(1, Value::String("south".into()), Value::Missing),
        )
        .with_pk_columns([0u16])
        .with_changed_columns([1u16, 2u16])
        .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("update dispatches");
        assert_eq!(
            output.triggers().len(),
            2,
            "the displaced old group and the unreadable new group each keep their read"
        );
        let mut groups: Vec<_> = output
            .triggers()
            .iter()
            .filter_map(|trigger| match &trigger.read {
                ReExecutionRead::GroupedScalar { group, .. } => Some(group.clone()),
                ReExecutionRead::Subscription
                | ReExecutionRead::Fence
                | ReExecutionRead::TermSeed { .. } => None,
            })
            .collect();
        groups.sort_unstable();
        groups.dedup();
        assert_eq!(groups.len(), 2, "the two reads name two distinct groups");
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(3),
            ]],
        );
        let event = Event::delete(orders, text_row(1, "north", 2))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("delete dispatches");
        assert!(output.aggregate_updates().is_empty());
        assert_eq!(output.triggers().len(), 1);
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let registered = engine
            .register(SubscriptionRequest::new(
                9u64,
                "SELECT region, MAX(status) FROM orders GROUP BY region",
            ))
            .expect("grouped text max registers");
        assert!(matches!(registered.tier, Tier::GroupedScalar { .. }));
        let opening = seed(
            &mut engine,
            registered.subscription_id,
            vec![vec![
                Value::String("north".into()),
                Value::String("paid".into()),
                Value::Int(1),
            ]],
        );
        assert_eq!(
            opening.updates[0].change,
            scalar(Value::String("paid".into()))
        );

        let mut changed = text_row(2, "north", 3);
        changed[3] = Value::String("void".into());
        let event = Event::insert(orders, changed)
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("text insert dispatches");
        assert_eq!(
            output.aggregate_updates()[0].change,
            scalar(Value::String("void".into()))
        );
    }
}

#[test]
fn null_group_values_use_is_null_in_the_scoped_read() {
    let (mut engine, orders) = postgres_engine(DDL);
    let (subscription, _) = register(&mut engine, "MIN");
    let opening = seed(
        &mut engine,
        subscription,
        vec![vec![Value::Null, Value::Int(2), Value::Int(2)]],
    );
    let null_group = opening.updates[0].group.clone().expect("null group key");

    let removed = Event::delete(orders, row(1, Value::Null, Value::Int(2)))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(10));
    let output = engine.dispatch(&removed).expect("delete dispatches");
    let ReExecutionRead::GroupedScalar { group, query, .. } = &output.triggers()[0].read else {
        panic!("expected grouped scalar read")
    };
    assert_eq!(group, &null_group.key);
    assert!(
        query.sql().contains("\"region\" IS NULL"),
        "scoped query was {query:?}"
    );
    assert_eq!(query.binds(), []);
}

#[test]
fn an_extreme_removed_during_the_seed_read_requests_its_group_after_install() {
    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        let event = Event::delete(orders, text_row(1, "north", 2))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let before_seed = engine.dispatch(&event).expect("delete queues");
        assert!(before_seed.aggregate_updates().is_empty());
        assert!(before_seed.triggers().is_empty());

        let installed = seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(2),
            ]],
        );
        assert!(installed.updates.is_empty());
        assert_eq!(installed.triggers.len(), 1);
        assert!(matches!(
            installed.triggers[0].read,
            ReExecutionRead::GroupedScalar { .. }
        ));
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        let event = Event::delete(orders, text_row(1, "north", 2))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(5));
        let queued = engine.dispatch(&event).expect("delete queues");
        assert!(queued.aggregate_updates().is_empty());
        assert!(queued.triggers().is_empty());

        let installed = seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(2),
            ]],
        );
        assert!(
            installed.triggers.is_empty(),
            "a change at the read position was already in the seed rows"
        );
        assert_eq!(installed.updates.len(), 1);
        assert_eq!(installed.updates[0].change, scalar(Value::Int(2)));
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        let event = Event::insert(orders, text_row(1, "south", 4))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        engine.dispatch(&event).expect("insert queues");

        let installed = seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(1),
            ]],
        );
        assert_eq!(
            installed.updates.len(),
            2,
            "north and south once each, got {:?}",
            installed.updates
        );
        let mut south_sets = installed
            .updates
            .iter()
            .filter(|update| update.change == scalar(Value::Int(4)));
        let south = south_sets.next().expect("replayed group opens");
        assert!(
            south_sets.next().is_none(),
            "the replayed insert must not double-announce"
        );
        let identity = south
            .group
            .as_ref()
            .expect("grouped update carries identity");
        assert_eq!(identity.values, vec![Value::String("south".into())]);
        assert_eq!(&identity.key[..5], b"SQGK\x01");
    }
}

#[test]
fn an_unreadable_old_group_transitions_under_the_same_identity() {
    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(2),
            ]],
        );

        let event = Event::update(
            orders,
            row(1, Value::Missing, Value::Int(2)),
            text_row(1, "south", 4),
        )
        .with_pk_columns([0u16])
        .with_changed_columns([1u16, 2u16])
        .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("transition succeeds");

        assert_eq!(output.transitions().len(), 1);
        assert_eq!(output.transitions()[0].subscription_id, subscription);
        assert_eq!(output.transitions()[0].from, TierKind::GroupedScalar);
        assert_eq!(
            output.transitions()[0].reason,
            MaintenanceStopReason::MissingOldRow { table_id: orders }
        );
        assert!(matches!(output.transitions()[0].to, Tier::WholeRows { .. }));
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(2),
            ]],
        );
        let mut old = text_row(1, "north", 2);
        old[2] = Value::Missing;
        let event = Event::update(orders, old, text_row(1, "north", 4))
            .with_pk_columns([0u16])
            .with_changed_columns([2u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("sparse update dispatches");
        assert_eq!(output.transitions(), []);
        assert_eq!(output.triggers().len(), 1);
        let ReExecutionRead::GroupedScalar { group, .. } = &output.triggers()[0].read else {
            panic!("expected grouped scalar read")
        };
        Install::install(
            &mut engine,
            subscription,
            GroupedScalarInstall {
                group: group.clone(),
                row: vec![Value::Int(4), Value::Int(2)],
                checkpoint: Some(PgLsn(10)),
                fence: None,
            },
        )
        .expect("complete group state installs");
        let non_extreme = Event::delete(orders, text_row(2, "north", 5))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(20));
        let output = engine
            .dispatch(&non_extreme)
            .expect("later delete uses installed count");
        assert!(output.aggregate_updates().is_empty());
        assert!(output.triggers().is_empty());
        let current = Event::delete(orders, text_row(1, "north", 4))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(30));
        let output = engine
            .dispatch(&current)
            .expect("last row uses installed count");
        assert_eq!(output.aggregate_updates().len(), 1);
        assert_eq!(
            output.aggregate_updates()[0].change,
            AggregateValueChange::Remove
        );
        assert!(output.triggers().is_empty());
    }
}
/// Pins the seed-time group limit stop on the grouped scalar path: the
/// whole seed gives way to a whole-row re-read under the same identity,
/// it does not fail installation and it does not half-install groups.
#[test]
fn seeding_more_groups_than_the_limit_stops_the_seed_read() {
    {
        let (engine, _) = postgres_engine(DDL);
        let mut engine = engine.with_max_groups_per_aggregate(1);
        let (subscription, _) = register(&mut engine, "MIN");

        let output = Install::install(
            &mut engine,
            subscription,
            GroupedScalarSeedInstall {
                rows: vec![
                    vec![Value::String("north".into()), Value::Int(2), Value::Int(1)],
                    vec![Value::String("south".into()), Value::Int(3), Value::Int(1)],
                ],
                fence: Some(PgLsn(5)),
            },
        )
        .expect("the limit changes tier rather than failing installation");

        assert!(output.updates.is_empty(), "no group is half-installed");
        assert_eq!(output.transitions.len(), 1);
        assert_eq!(output.transitions[0].subscription_id, subscription);
        assert_eq!(output.transitions[0].from, TierKind::GroupedScalar);
        assert_eq!(
            output.transitions[0].reason,
            MaintenanceStopReason::GroupLimit { limit: 1 }
        );
        assert!(matches!(output.transitions[0].to, Tier::WholeRows { .. }));
        assert_eq!(output.triggers.len(), 1);
        assert_eq!(output.triggers[0].subscription_id, subscription);
    }

    {
        let (engine, orders) = postgres_engine(DDL);
        let mut engine = engine.with_max_groups_per_aggregate(1);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(2),
                Value::Int(1),
            ]],
        );
        let event = Event::insert(orders, text_row(2, "south", 3))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("transition succeeds");
        assert_eq!(output.transitions().len(), 1);
        assert_eq!(output.transitions()[0].subscription_id, subscription);
        assert_eq!(output.transitions()[0].from, TierKind::GroupedScalar);
        assert_eq!(
            output.transitions()[0].reason,
            MaintenanceStopReason::GroupLimit { limit: 1 }
        );
        assert!(matches!(output.transitions()[0].to, Tier::WholeRows { .. }));
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn every_postgres_group_kind_renders_into_a_scoped_read() {
    {
        let ddl = "CREATE TABLE samples (
        id INT PRIMARY KEY,
        enabled BOOL,
        payload BYTEA,
        created TIMESTAMP,
        zoned TIMESTAMPTZ,
        day DATE,
        clock TIME,
        label TEXT,
        token UUID,
        metric DOUBLE PRECISION,
        doc JSONB,
        amount INT
    );";
        let database = crate::common::pg_database();
        database.apply(ddl);
        let catalog = database.read();
        let table =
            catalog_helpers::table_id::<Postgres>(&catalog, "samples").expect("samples resolves");

        let mut engine = SubscriptionEngine::<Event, DefaultIds>::new(catalog);
        let sql = "SELECT enabled, payload, created, zoned, day, clock, label, token, metric, doc, MIN(amount) \
               FROM samples \
               GROUP BY enabled, payload, created, zoned, day, clock, label, token, metric, doc";
        let registered = engine
            .register(SubscriptionRequest::new(10u64, sql))
            .expect("all exact group kinds register");
        assert!(matches!(registered.tier, Tier::GroupedScalar { .. }));

        let day = sql_values::postgres::parse_date("2026-01-02").expect("valid date");
        let clock = sql_values::postgres::parse_time("03:04:05").expect("valid time");
        let created =
            sql_values::postgres::parse_timestamp("2026-01-02 03:04:05").expect("valid timestamp");
        let token = sql_values::postgres::PgUuid::parse("550e8400-e29b-41d4-a716-446655440000")
            .expect("valid UUID");
        let groups = vec![
            Value::Bool(true),
            Value::Bytes(vec![1, 2]),
            Value::Timestamp(created),
            Value::TimestampTz(
                sql_values::postgres::parse_timestamp_tz("2026-01-02 03:04:05+00")
                    .expect("valid instant"),
            ),
            Value::Date(day),
            Value::Time(clock),
            Value::String("north".into()),
            Value::Uuid(token),
            Value::Float(-0.0),
            Value::Jsonb(sql_values::postgres::PgJsonb::parse(r#"{"a":1.00,"b":true}"#).unwrap()),
        ];
        let mut seed_row = groups.clone();
        seed_row.extend([Value::Int(2), Value::Int(2)]);
        let seeded = seed(&mut engine, registered.subscription_id, vec![seed_row]);
        assert_eq!(seeded.updates.len(), 1);
        assert_eq!(
            seeded.updates[0]
                .group
                .as_ref()
                .expect("grouped update carries identity")
                .values,
            groups
        );

        let mut old = vec![Value::Int(1)];
        old.extend(groups.clone());
        old.push(Value::Int(2));
        let event = Event::delete(table, old)
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).expect("delete dispatches");
        let ReExecutionRead::GroupedScalar { query, .. } = &output.triggers()[0].read else {
            panic!("expected grouped scalar read")
        };
        assert_eq!(query.binds(), groups);
        assert!(!query.sql().contains("true"));
        assert!(!query.sql().contains("550e8400-e29b-41d4-a716-446655440000"));
    }

    {
        let (mut engine, orders) = postgres_engine(DDL);
        let registered = engine
            .register(
                SubscriptionRequest::new(
                    7u64,
                    "SELECT region, MIN(amount) FROM orders WHERE status = $1 GROUP BY region",
                )
                .binds(vec![Value::String("paid".into())]),
            )
            .expect("grouped extreme registers");
        let subscription = registered.subscription_id;
        let opening = seed(
            &mut engine,
            subscription,
            vec![vec![
                Value::String("north".into()),
                Value::Int(5),
                Value::Int(2),
            ]],
        );
        let north = opening.updates[0].group.clone().expect("north key");
        let displaced = Event::delete(orders, text_row(1, "north", 5))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));

        let output = engine.dispatch(&displaced).expect("delete dispatches");
        let ReExecutionRead::GroupedScalar { query, group, .. } = &output.triggers()[0].read else {
            panic!("expected grouped scalar read")
        };

        assert_eq!(group, &north.key);
        assert!(query.sql().contains("status = $1"), "{query:?}");
        assert!(query.sql().contains("\"region\" = $2"));
        assert_eq!(
            query.binds(),
            &[Value::String("paid".into()), Value::String("north".into())]
        );
    }
    {
        let database = crate::common::pg_database();
        database.apply(DDL);
        let catalog = database.read();
        let orders = catalog_helpers::table_id::<Postgres>(&catalog, "orders").unwrap();
        let mut engine = Engine::new(catalog);
        let (subscription, _) = register(&mut engine, "MIN");
        seed(
            &mut engine,
            subscription,
            vec![vec![Value::Null, Value::Int(5), Value::Int(2)]],
        );
        let event = Event::delete(orders, row(1, Value::Null, Value::Int(5)))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(10));
        let output = engine.dispatch(&event).unwrap();
        let ReExecutionRead::GroupedScalar {
            query,
            column_kinds,
            ..
        } = &output.triggers()[0].read
        else {
            panic!("a scoped group read");
        };
        assert!(query.sql().contains("IS NULL"));
        assert_eq!(query.binds(), []);
        #[cfg(feature = "executor-diesel-postgres")]
        {
            use subql::reexec::Connector;
            let connector = subql::reexec::PgDieselConnector::new(database.connect());
            let (row, _) = connector
                .execute_scalar_row(&query.as_read_query(), column_kinds, &())
                .unwrap();
            assert_eq!(row, vec![Value::Null, Value::Int(0)]);
        }
        #[cfg(not(feature = "executor-diesel-postgres"))]
        let _ = column_kinds;
    }
}

mod having_on_grouped_extreme {
    use super::*;
    /// Register a grouped extreme with a `HAVING`, expecting the hybrid tier.
    fn register_having(engine: &mut Engine, sql: &str) -> (u64, subql::AggregateBootstrap) {
        let registered = engine
            .register(SubscriptionRequest::new(7u64, sql))
            .unwrap_or_else(|e| panic!("`{sql}` should register, got {e:?}"));
        let Tier::GroupedScalar { bootstrap } = registered.tier else {
            panic!(
                "`{sql}` should be a grouped extreme, got {:?}",
                registered.tier
            )
        };
        (registered.subscription_id, bootstrap)
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn an_extreme_crossing_out_on_a_scoped_read_install_emits_remove() {
        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_having(
                &mut engine,
                "SELECT region, MIN(amount) FROM orders GROUP BY region HAVING MIN(amount) < 5",
            );
            seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(7),
                    Value::Int(1),
                ]],
            );
            let entering = Event::insert(orders, text_row(2, "north", 3))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(10));
            engine.dispatch(&entering).expect("insert dispatches");

            let displaced = Event::delete(orders, text_row(2, "north", 3))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(20));
            let output = engine.dispatch(&displaced).expect("delete dispatches");
            let ReExecutionRead::GroupedScalar { group, query, .. } = &output.triggers()[0].read
            else {
                panic!("expected grouped scalar read")
            };
            assert!(
            !query.sql().to_uppercase().contains("HAVING"),
            "the scoped read replaces the group's whole state, so the condition must not filter it: {query:?}"
        );
            let installed = Install::install(
                &mut engine,
                subscription,
                GroupedScalarInstall {
                    group: group.clone(),
                    row: vec![Value::Int(7), Value::Int(1)],
                    checkpoint: Some(PgLsn(20)),
                    fence: None,
                },
            )
            .expect("scoped result installs");
            assert_eq!(installed.updates.len(), 1);
            assert_eq!(
                installed.updates[0].change,
                AggregateValueChange::Remove,
                "the replacement minimum 7 leaves the result"
            );
        }

        {
            let (mut engine, _) = postgres_engine(DDL);
            let (_, bootstrap) = register_having(
                &mut engine,
                "SELECT region, MIN(amount) FROM orders GROUP BY region HAVING MIN(amount) < 5",
            );
            assert!(
                !bootstrap.query.sql().to_uppercase().contains("HAVING"),
                "the seed must fetch every group, hidden ones included: {}",
                bootstrap.query.sql()
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_having(
                &mut engine,
                "SELECT region, MIN(amount) FROM orders GROUP BY region HAVING MIN(amount) < 5",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(7),
                    Value::Int(1),
                ]],
            );
            assert!(opening.updates.is_empty(), "minimum 7 does not pass");

            let entering = Event::insert(orders, text_row(2, "north", 3))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(10));
            let output = engine.dispatch(&entering).expect("insert dispatches");
            assert_eq!(output.aggregate_updates().len(), 1);
            assert_eq!(output.aggregate_updates()[0].change, scalar(Value::Int(3)));
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_having(
                &mut engine,
                "SELECT region, MAX(amount) FROM orders GROUP BY region HAVING COUNT(*) > 1",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(9),
                    Value::Int(1),
                ]],
            );
            assert!(opening.updates.is_empty(), "one row does not pass");

            let second = Event::insert(orders, text_row(2, "north", 4))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(10));
            let output = engine.dispatch(&second).expect("insert dispatches");
            assert_eq!(output.aggregate_updates().len(), 1);
            assert_eq!(
                output.aggregate_updates()[0].change,
                scalar(Value::Int(9)),
                "the second row crosses the row-count threshold without moving the maximum"
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_having(
                &mut engine,
                "SELECT region, MIN(amount) FROM orders GROUP BY region HAVING MIN(amount) < 5",
            );
            seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(7),
                    Value::Int(1),
                ]],
            );
            let removed = Event::delete(orders, text_row(1, "north", 7))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(10));
            let output = engine.dispatch(&removed).expect("delete dispatches");
            assert!(
                output.aggregate_updates().is_empty(),
                "a group never announced must not announce its removal"
            );
            assert!(output.triggers().is_empty());
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register(&mut engine, "MIN");
            seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(2),
                    Value::Int(3),
                ]],
            );
            let tied = Event::delete(orders, text_row(1, "north", 2))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(10));
            let output = engine.dispatch(&tied).expect("delete dispatches");
            let ReExecutionRead::GroupedScalar { group, .. } = &output.triggers()[0].read else {
                panic!("expected grouped scalar read")
            };
            let installed = Install::install(
                &mut engine,
                subscription,
                GroupedScalarInstall {
                    group: group.clone(),
                    row: vec![Value::Int(2), Value::Int(2)],
                    checkpoint: Some(PgLsn(10)),
                    fence: None,
                },
            )
            .expect("confirming result installs");
            assert!(
                installed.updates.is_empty(),
                "the extreme did not change, got {:?}",
                installed.updates
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_having(
                &mut engine,
                "SELECT region, MIN(amount) FROM orders GROUP BY region HAVING MIN(amount) < 5",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![
                    vec![Value::String("north".into()), Value::Int(7), Value::Int(1)],
                    vec![Value::String("south".into()), Value::Int(2), Value::Int(1)],
                ],
            );
            assert_eq!(opening.updates.len(), 1, "north stays hidden");
            let south = opening.updates[0].group.clone().expect("south key");

            let truncated = Event::truncate(orders).with_checkpoint(PgLsn(10));
            let output = engine.dispatch(&truncated).expect("truncate dispatches");
            assert_eq!(
                output.aggregate_updates().len(),
                1,
                "north was never announced"
            );
            assert_eq!(output.aggregate_updates()[0].group.as_ref(), Some(&south));
            assert_eq!(
                output.aggregate_updates()[0].change,
                AggregateValueChange::Remove
            );
            assert!(output.triggers().is_empty());
        }
    }

    #[test]
    fn a_text_or_signed_threshold_is_served_and_a_null_one_is_not() {
        let (mut engine, _) = postgres_engine(DDL);
        register_having(
            &mut engine,
            "SELECT status, MIN(region) FROM orders GROUP BY status HAVING MIN(region) > 'm'",
        );
        register_having(
            &mut engine,
            "SELECT region, MIN(amount) FROM orders GROUP BY region HAVING MIN(amount) > (-5)",
        );
        let registered = engine
            .register(SubscriptionRequest::new(
                7u64,
                "SELECT region, MIN(amount) FROM orders GROUP BY region HAVING MIN(amount) < NULL",
            ))
            .expect("the capture tier serves it");
        assert!(
            !matches!(registered.tier, Tier::GroupedScalar { .. }),
            "{:?}",
            registered.tier
        );
    }
}

type AlteredEvent = AlteredCell<Event>;

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn an_undecodable_group_column_stops_only_its_subscription() {
    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        // A grouped extreme seeded over its regions.
        let sql = "SELECT region, MIN(amount) FROM orders WHERE status = 'paid' GROUP BY region";
        let registered = engine
            .register(SubscriptionRequest::new(7u64, sql))
            .expect("the grouped extreme registers");
        assert!(
            matches!(registered.tier, Tier::GroupedScalar { .. }),
            "expected the grouped scalar tier, got {:?}",
            registered.tier
        );
        let grouped = registered.subscription_id;
        Install::install(
            &mut engine,
            grouped,
            GroupedScalarSeedInstall {
                rows: vec![vec![
                    Value::String("north".into()),
                    Value::Int(5),
                    Value::Int(2),
                ]],
                fence: Some(PgLsn(5)),
            },
        )
        .expect("the group seed installs");
        // A sibling extreme on the same table that never reads the group column.
        let sibling = engine
            .register(SubscriptionRequest::new(
                8u64,
                "SELECT MIN(amount) FROM orders WHERE status = 'paid'",
            ))
            .expect("the sibling registers")
            .subscription_id;
        Install::install(
            &mut engine,
            sibling,
            ScalarInstall {
                value: Value::Int(4),
                checkpoint: None,
                fence: None,
            },
        )
        .expect("the sibling seeds");

        // One event whose new region cell no longer decodes as the declared text.
        let event = AlteredCell::new(
            Event::insert(orders, row(9, Value::String("south".into()), Value::Int(3)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(11)),
            RowKind::New,
            1,
            ScalarFamily::String,
            true,
        );
        let output = engine
            .dispatch(&event)
            .expect("the dispatch isolates the failing subscription");

        // The sibling folded the event.
        assert_eq!(output.scalar_updates().len(), 1);
        assert_eq!(output.scalar_updates()[0].subscription_id, sibling);
        assert_eq!(output.scalar_updates()[0].consumer_id, 8);
        assert_eq!(output.scalar_updates()[0].value, Value::Int(3));
        // The grouped one is reported with its id, its consumer and the decode
        // failure, and nothing else of it moved or read.
        assert_eq!(output.stopped().len(), 1);
        assert_eq!(output.stopped()[0].subscription_id, grouped);
        assert_eq!(output.stopped()[0].consumer_id, 7);
        assert!(matches!(
            output.stopped()[0].error,
            DispatchError::Value(ValueError::Builtin { column: 1, .. })
        ));
        assert!(output.aggregate_updates().is_empty());
        assert!(output.triggers().is_empty());
        assert_eq!(output.transitions(), []);
        // The engine ended the subscription, so a second unregistration finds
        // nothing.
        assert!(!engine.unregister_subscription(grouped));

        // A second event carries the changed column too and reaches only the
        // sibling.
        let second = AlteredCell::new(
            Event::insert(orders, row(10, Value::String("east".into()), Value::Int(2)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(12)),
            RowKind::New,
            1,
            ScalarFamily::String,
            true,
        );
        let second_output = engine
            .dispatch(&second)
            .expect("the second event dispatches");
        assert!(second_output.stopped().is_empty());
        assert_eq!(second_output.scalar_updates().len(), 1);
        assert_eq!(second_output.scalar_updates()[0].subscription_id, sibling);
        assert_eq!(second_output.scalar_updates()[0].value, Value::Int(2));
    }

    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        let registered = engine
            .register(SubscriptionRequest::new(
                7u64,
                "SELECT region, COUNT(*) FROM orders WHERE status = 'paid' GROUP BY region",
            ))
            .expect("the grouped count registers");
        assert!(
            matches!(registered.tier, Tier::InProcess(_)),
            "expected the in-process fold tier, got {:?}",
            registered.tier
        );
        let count = registered.subscription_id;
        let sibling = engine
            .register(SubscriptionRequest::new(
                8u64,
                "SELECT MIN(amount) FROM orders WHERE status = 'paid'",
            ))
            .expect("the sibling registers")
            .subscription_id;
        Install::install(
            &mut engine,
            sibling,
            ScalarInstall {
                value: Value::Int(4),
                checkpoint: None,
                fence: None,
            },
        )
        .expect("the sibling seeds");

        let event = AlteredCell::new(
            Event::insert(orders, row(9, Value::String("south".into()), Value::Int(3)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(11)),
            RowKind::New,
            1,
            ScalarFamily::String,
            false,
        );
        let output = engine.dispatch(&event).expect("the event dispatches");
        assert!(output.stopped().is_empty());
        assert_eq!(output.scalar_updates().len(), 1);
        assert_eq!(output.scalar_updates()[0].subscription_id, sibling);
        assert_eq!(output.scalar_updates()[0].consumer_id, 8);
        assert_eq!(output.scalar_updates()[0].value, Value::Int(3));

        let altered = AlteredCell::new(
            Event::insert(orders, row(10, Value::String("east".into()), Value::Int(2)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(12)),
            RowKind::New,
            1,
            ScalarFamily::String,
            true,
        );
        let second = engine
            .dispatch(&altered)
            .expect("the altered event dispatches");
        assert_eq!(second.stopped().len(), 1);
        assert_eq!(second.stopped()[0].subscription_id, count);
        assert_eq!(second.stopped()[0].consumer_id, 7);
        assert!(matches!(
            second.stopped()[0].error,
            DispatchError::Value(ValueError::Builtin { column: 1, .. })
        ));
        assert_eq!(second.scalar_updates().len(), 1);
        assert_eq!(second.scalar_updates()[0].subscription_id, sibling);
        assert_eq!(second.scalar_updates()[0].value, Value::Int(2));
        assert!(!engine.unregister_subscription(count));
    }

    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        let region = engine
            .register(SubscriptionRequest::new(
                9u64,
                "SELECT * FROM orders WHERE region = 'north'",
            ))
            .expect("the region filter registers")
            .subscription_id;
        engine
            .register(SubscriptionRequest::new(
                10u64,
                "SELECT * FROM orders WHERE status = 'paid'",
            ))
            .expect("the sibling registers");

        let event = AlteredCell::new(
            Event::insert(orders, row(9, Value::String("south".into()), Value::Int(3)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(11)),
            RowKind::New,
            1,
            ScalarFamily::String,
            true,
        );
        let output = engine
            .dispatch(&event)
            .expect("the dispatch isolates the failing subscription");

        assert_eq!(output.notifications().inserted(), [10u64]);
        assert_eq!(output.stopped().len(), 1);
        assert_eq!(output.stopped()[0].subscription_id, region);
        assert_eq!(output.stopped()[0].consumer_id, 9);
        assert!(matches!(
            output.stopped()[0].error,
            DispatchError::Value(ValueError::Builtin { column: 1, .. })
        ));
        assert!(!engine.unregister_subscription(region));

        let second = AlteredCell::new(
            Event::insert(orders, row(10, Value::String("east".into()), Value::Int(2)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(12)),
            RowKind::New,
            1,
            ScalarFamily::String,
            false,
        );
        let second_output = engine
            .dispatch(&second)
            .expect("the second event dispatches");
        assert!(second_output.stopped().is_empty());
        assert_eq!(second_output.notifications().inserted(), [10u64]);
    }

    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        let (region, sibling) = region_filter_and_sibling(&mut engine);

        let event = AlteredCell::new(
            Event::update(
                orders,
                row(9, Value::String("north".into()), Value::Int(3)),
                row(9, Value::String("east".into()), Value::Int(5)),
            )
            .with_pk_columns([0u16])
            .with_changed_columns([1u16, 2u16])
            .with_checkpoint(PgLsn(11)),
            RowKind::New,
            1,
            ScalarFamily::String,
            true,
        );
        let output = engine
            .dispatch(&event)
            .expect("the dispatch isolates the failing subscription");

        assert_eq!(output.notifications().updated(), [10u64]);
        assert_eq!(output.stopped().len(), 1);
        assert_eq!(output.stopped()[0].subscription_id, region);
        assert_eq!(output.stopped()[0].consumer_id, 9);
        assert!(matches!(
            output.stopped()[0].error,
            DispatchError::Value(ValueError::Builtin { column: 1, .. })
        ));
        assert!(!engine.unregister_subscription(region));

        let second = AlteredCell::new(
            Event::update(
                orders,
                row(10, Value::String("north".into()), Value::Int(1)),
                row(10, Value::String("east".into()), Value::Int(2)),
            )
            .with_pk_columns([0u16])
            .with_changed_columns([1u16, 2u16])
            .with_checkpoint(PgLsn(12)),
            RowKind::New,
            1,
            ScalarFamily::String,
            false,
        );
        let second_output = engine
            .dispatch(&second)
            .expect("the second event dispatches");
        assert!(second_output.stopped().is_empty());
        assert_eq!(second_output.notifications().updated(), [10u64]);
        assert!(engine.unregister_subscription(sibling));
    }

    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        let (region, sibling) = region_filter_and_sibling(&mut engine);

        let event = AlteredCell::new(
            Event::update(
                orders,
                row(9, Value::String("north".into()), Value::Int(3)),
                row(9, Value::String("east".into()), Value::Int(5)),
            )
            .with_pk_columns([0u16])
            .with_changed_columns([1u16, 2u16])
            .with_checkpoint(PgLsn(11)),
            RowKind::Old,
            1,
            ScalarFamily::String,
            true,
        );
        let output = engine
            .dispatch(&event)
            .expect("the dispatch isolates the failing subscription");

        assert_eq!(output.notifications().updated(), [10u64]);
        assert_eq!(output.stopped().len(), 1);
        assert_eq!(output.stopped()[0].subscription_id, region);
        assert_eq!(output.stopped()[0].consumer_id, 9);
        assert!(matches!(
            output.stopped()[0].error,
            DispatchError::Value(ValueError::Builtin { column: 1, .. })
        ));
        assert!(!engine.unregister_subscription(region));

        let second = AlteredCell::new(
            Event::update(
                orders,
                row(10, Value::String("north".into()), Value::Int(1)),
                row(10, Value::String("east".into()), Value::Int(2)),
            )
            .with_pk_columns([0u16])
            .with_changed_columns([1u16, 2u16])
            .with_checkpoint(PgLsn(12)),
            RowKind::Old,
            1,
            ScalarFamily::String,
            false,
        );
        let second_output = engine
            .dispatch(&second)
            .expect("the second event dispatches");
        assert!(second_output.stopped().is_empty());
        assert_eq!(second_output.notifications().updated(), [10u64]);
        assert!(engine.unregister_subscription(sibling));
    }

    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        let star = engine
            .register(SubscriptionRequest::new(
                9u64,
                "SELECT id, region, status FROM orders WHERE status = 'paid'",
            ))
            .expect("the projection registers")
            .subscription_id;
        let sibling = engine
            .register(SubscriptionRequest::new(
                10u64,
                "SELECT amount FROM orders WHERE status = 'paid'",
            ))
            .expect("the sibling registers")
            .subscription_id;

        let event = AlteredCell::new(
            Event::update(
                orders,
                row(9, Value::String("north".into()), Value::Int(3)),
                row(9, Value::String("east".into()), Value::Int(5)),
            )
            .with_pk_columns([0u16])
            .with_changed_columns([1u16, 2u16])
            .with_checkpoint(PgLsn(11)),
            RowKind::New,
            1,
            ScalarFamily::String,
            true,
        );
        let output = engine
            .dispatch(&event)
            .expect("the dispatch isolates the failing subscription");

        assert_eq!(output.notifications().updated(), [10u64]);
        assert_eq!(output.stopped().len(), 1);
        assert_eq!(output.stopped()[0].subscription_id, star);
        assert_eq!(output.stopped()[0].consumer_id, 9);
        assert!(matches!(
            output.stopped()[0].error,
            DispatchError::Value(ValueError::Builtin { column: 1, .. })
        ));
        assert!(!engine.unregister_subscription(star));

        let second = AlteredCell::new(
            Event::update(
                orders,
                row(10, Value::String("north".into()), Value::Int(1)),
                row(10, Value::String("east".into()), Value::Int(2)),
            )
            .with_pk_columns([0u16])
            .with_changed_columns([1u16, 2u16])
            .with_checkpoint(PgLsn(12)),
            RowKind::New,
            1,
            ScalarFamily::String,
            false,
        );
        let second_output = engine
            .dispatch(&second)
            .expect("the second event dispatches");
        assert!(second_output.stopped().is_empty());
        assert_eq!(second_output.notifications().updated(), [10u64]);
        assert!(engine.unregister_subscription(sibling));
    }

    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        let total = engine
            .register(SubscriptionRequest::new(
                7u64,
                "SELECT SUM(amount) FROM orders WHERE status = 'paid'",
            ))
            .expect("the sum registers")
            .subscription_id;
        Install::install(
            &mut engine,
            total,
            subql::AggregateSeedInstall {
                rows: vec![vec![Value::Null, Value::Int(0)]],
                fence: None,
            },
        )
        .expect("the sum seeds");
        let sibling = engine
            .register(SubscriptionRequest::new(
                8u64,
                "SELECT * FROM orders WHERE status = 'paid'",
            ))
            .expect("the sibling registers")
            .subscription_id;

        let event = AlteredCell::new(
            Event::insert(orders, row(9, Value::String("south".into()), Value::Int(3)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(11)),
            RowKind::New,
            2,
            ScalarFamily::Int,
            true,
        );
        let output = engine
            .dispatch(&event)
            .expect("the dispatch isolates the failing subscription");

        assert_eq!(output.notifications().inserted(), [8u64]);
        assert_eq!(output.stopped().len(), 1);
        assert_eq!(output.stopped()[0].subscription_id, total);
        assert_eq!(output.stopped()[0].consumer_id, 7);
        assert!(matches!(
            output.stopped()[0].error,
            DispatchError::Value(ValueError::Builtin { column: 2, .. })
        ));
        assert!(output.scalar_updates().is_empty());
        assert!(!engine.unregister_subscription(total));

        let second = AlteredCell::new(
            Event::insert(orders, row(10, Value::String("east".into()), Value::Int(2)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(12)),
            RowKind::New,
            2,
            ScalarFamily::Int,
            false,
        );
        let second_output = engine
            .dispatch(&second)
            .expect("the second event dispatches");
        assert!(second_output.stopped().is_empty());
        assert_eq!(second_output.notifications().inserted(), [8u64]);
        assert!(engine.unregister_subscription(sibling));
    }

    {
        let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
        let total = engine
            .register(SubscriptionRequest::new(
                7u64,
                "SELECT SUM(amount) FROM orders WHERE status = 'paid'",
            ))
            .expect("the sum registers")
            .subscription_id;
        Install::install(
            &mut engine,
            total,
            subql::AggregateSeedInstall {
                rows: vec![vec![Value::Null, Value::Int(0)]],
                fence: None,
            },
        )
        .expect("the sum seeds");

        let event = AlteredCell::new(
            Event::insert(orders, row(9, Value::String("south".into()), Value::Int(3)))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(11)),
            RowKind::New,
            2,
            ScalarFamily::Int,
            true,
        );
        let output = engine
            .dispatch(&event)
            .expect("the dispatch isolates the failing subscription");

        assert_eq!(output.stopped().len(), 1);
        assert_eq!(output.stopped()[0].subscription_id, total);
        assert!(output.aggregate_updates().is_empty());
        assert!(output.scalar_updates().is_empty());
        assert!(output.triggers().is_empty());
        assert_eq!(output.transitions(), []);
        assert!(!output.is_empty());
    }
}

#[test]
fn match_rows_reports_a_stop_without_ending_the_subscription() {
    let (mut engine, orders) = postgres_engine::<AlteredEvent>(DDL);
    let region = engine
        .register(SubscriptionRequest::new(
            9u64,
            "SELECT * FROM orders WHERE region = 'north'",
        ))
        .expect("the region filter registers")
        .subscription_id;

    // The new image's region cell no longer decodes as the declared text.
    let event = AlteredCell::new(
        Event::insert(orders, row(9, Value::String("south".into()), Value::Int(3)))
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(11)),
        RowKind::New,
        1,
        ScalarFamily::String,
        true,
    );
    let notifs = engine
        .match_rows(&event)
        .expect("row matching reports stops instead of erroring");

    // The filter is named with its decode failure.
    assert_eq!(notifs.stopped().len(), 1);
    assert_eq!(notifs.stopped()[0].subscription_id, region);
    assert_eq!(notifs.stopped()[0].consumer_id, 9);
    assert!(matches!(
        notifs.stopped()[0].error,
        DispatchError::Value(ValueError::Builtin { column: 1, .. })
    ));
    // match_rows leaves the engine as it found it, so the subscription is
    // still registered and a real unregistration finds it.
    assert!(engine.unregister_subscription(region));
}

fn region_filter_and_sibling(
    engine: &mut SubscriptionEngine<AlteredEvent, DefaultIds>,
) -> (u64, u64) {
    let region = engine
        .register(SubscriptionRequest::new(
            9u64,
            "SELECT * FROM orders WHERE region = 'north'",
        ))
        .expect("the region filter registers")
        .subscription_id;
    let sibling = engine
        .register(SubscriptionRequest::new(
            10u64,
            "SELECT amount FROM orders WHERE status = 'paid'",
        ))
        .expect("the sibling registers")
        .subscription_id;
    (region, sibling)
}
