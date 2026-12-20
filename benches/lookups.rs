//! Catalog and CDC lookup benchmarks.
//!
//! Covers the paths a wire event actually walks: resolving a column name from
//! its ordinal, deriving an UPDATE's changed columns from two full row images,
//! and dispatching a `pgoutput` event through the engine.
#![allow(clippy::unwrap_used)]

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use pg_walstream::{
    encode_message, ColumnData, ColumnInfo, LogicalReplicationMessage, Lsn, PgOutputDecoder,
    TupleData,
};
use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use std::fmt::Write as _;
use std::hint::black_box;
use subql::backend::{CdcEvent, Pg18, Postgres};
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};
use subql::{PgChangeEvent, PgCommitPosition, PgLsn, PgXid};

const WIDTH: usize = 40;

/// A catalog holding one `wide` table of [`WIDTH`] integer columns.
fn wide_catalog() -> ParserDB {
    let mut ddl = String::from("CREATE TABLE wide (c0 INT PRIMARY KEY");
    for column in 1..WIDTH {
        let _ = write!(ddl, ", c{column} INT");
    }
    ddl.push_str(");");
    ParserDB::parse(&PostgreSqlDialect {}, &ddl).expect("bench DDL parses")
}

/// A `pgoutput` update carrying full images with `changed` cells moved.
fn pgoutput_update(changed: usize) -> PgChangeEvent {
    let columns = (0..WIDTH)
        .map(|column| ColumnInfo::new(1, format!("c{column}"), 23, -1))
        .collect();
    let tuple = |shift: i64| {
        TupleData::new(
            (0..WIDTH)
                .map(|column| {
                    let moved = i64::from(column < changed) * shift;
                    ColumnData::text(
                        (i64::try_from(column).unwrap_or(0) + moved)
                            .to_string()
                            .into_bytes(),
                    )
                })
                .collect(),
        )
    };
    let mut decoder = PgOutputDecoder::with_protocol_version(1);
    let mut decode = |message: &LogicalReplicationMessage| {
        let mut buffer = bytes::BytesMut::new();
        encode_message(message, 1, &mut buffer);
        decoder
            .decode_message(buffer, Lsn::new(1))
            .expect("bench message decodes")
    };
    decode(&LogicalReplicationMessage::Relation {
        relation_id: 16_384,
        namespace: "public".into(),
        relation_name: "wide".into(),
        replica_identity: b'f',
        columns,
    });
    let change = decode(&LogicalReplicationMessage::Update {
        relation_id: 16_384,
        old_tuple: Some(tuple(0)),
        new_tuple: tuple(1000),
        key_type: Some('O'),
    })
    .expect("an update is a change");
    PgChangeEvent::new(change, PgCommitPosition::new(PgLsn(1), PgXid(1), 1))
}

/// Resolving every column name of a wide table by ordinal.
fn column_name_benchmark(c: &mut Criterion) {
    let db = wide_catalog();
    let table = catalog_helpers::table_id::<Postgres, _>(&db, "wide").expect("wide resolves");
    let mut group = c.benchmark_group("catalog_column_name");
    group.bench_function("wide_table_every_ordinal", |b| {
        b.iter(|| {
            for column in 0..u16::try_from(WIDTH).unwrap_or(0) {
                black_box(catalog_helpers::column_name::<Pg18, _>(&db, table, column));
            }
        });
    });
    group.finish();
}

/// Deriving the changed columns of a full-image UPDATE, per wire format.
fn changed_columns_benchmark(c: &mut Criterion) {
    let db = wide_catalog();
    let mut group = c.benchmark_group("wire_changed_columns");
    for changed in [1usize, WIDTH] {
        let event = pgoutput_update(changed);
        group.bench_with_input(BenchmarkId::new("pgoutput", changed), &changed, |b, _| {
            b.iter(|| black_box(event.changed_columns(&db)));
        });
    }
    group.finish();
}

/// Dispatch a `pgoutput` event across subscriptions on the wide table.
fn wire_dispatch_benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("wire_dispatch");
    for predicates in [1usize, 16] {
        let db = wide_catalog();
        let mut engine: SubscriptionEngine<PgChangeEvent, DefaultIds, ParserDB> =
            SubscriptionEngine::new(db);
        for subscription in 0..predicates {
            engine
                .register(SubscriptionRequest::new(
                    u64::try_from(subscription).unwrap_or(0),
                    format!("SELECT * FROM wide WHERE c{} > 5", subscription % WIDTH),
                ))
                .expect("bench subscription registers");
        }
        let event = pgoutput_update(WIDTH / 2);
        group.bench_with_input(
            BenchmarkId::new("pgoutput_update", predicates),
            &predicates,
            |b, _| {
                b.iter(|| black_box(engine.dispatch(&event).expect("bench event dispatches")));
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    column_name_benchmark,
    changed_columns_benchmark,
    wire_dispatch_benchmark
);
criterion_main!(benches);
