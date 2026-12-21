//! Typed PostgreSQL and SQLite round trips through `pgoutput`.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, PgConnection, QueryableByName, RunQueryDsl};
use pg_walstream::{ChangeEvent, Lsn, PgOutputDecoder};
use subql::emit::pgoutput_patchset_builder;

const SLOT: &str = "rt_pgo_slot";
const PUBLICATION: &str = "rt_pub";

#[derive(QueryableByName)]
struct BinaryChange {
    #[diesel(sql_type = diesel::sql_types::Binary)]
    data: Vec<u8>,
}

/// Drain every pending pgoutput binary message and decode it to a
/// `ChangeEvent`. The decoder is shared across phases so its relation
/// cache survives between drains.
fn drain(pg: &mut PgConnection, slot: &str, decoder: &mut PgOutputDecoder) -> Vec<ChangeEvent> {
    let changes: Vec<BinaryChange> = sql_query(format!(
        "SELECT data FROM pg_logical_slot_get_binary_changes('{slot}', NULL, NULL, 'proto_version', '1', 'publication_names', '{PUBLICATION}')"
    ))
    .load(pg)
    .unwrap();
    let mut events = Vec::new();
    for change in changes {
        if let Some(event) = decoder.decode_message(change.data, Lsn::new(0)).unwrap() {
            events.push(event);
        }
    }
    events
}

#[test]
fn round_trip_pgoutput_dispatches_bool_uuid_domain_enum() {
    let db = common::pg_database();
    let mut pg = db.connect();
    let slot = db.slot(SLOT);

    common::dispatch::create_schema(&mut pg);
    common::create_publication(&mut pg, PUBLICATION, "orders");
    common::create_pgoutput_slot(&mut pg, &slot);
    let catalog = db.read();
    let mut decoder = PgOutputDecoder::with_protocol_version(1);

    // Seed phase: inserts.
    common::dispatch::seed_dml(&mut pg);
    let seed_events = drain(&mut pg, &slot, &mut decoder);
    assert!(!seed_events.is_empty(), "seed drain yielded no events");
    let seed_builder = pgoutput_patchset_builder(&catalog, &seed_events).unwrap();

    // Mutate phase: update and delete.
    common::dispatch::mutate_dml(&mut pg);
    let mutate_events = drain(&mut pg, &slot, &mut decoder);
    assert!(!mutate_events.is_empty(), "mutate drain yielded no events");
    let mutate_builder = pgoutput_patchset_builder(&catalog, &mutate_events).unwrap();

    common::dispatch::finish_loop(&mut pg, &seed_builder, &mutate_builder);
}
