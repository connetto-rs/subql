#![allow(
    clippy::manual_let_else,
    clippy::too_long_first_doc_paragraph,
    clippy::items_after_statements,
    clippy::needless_pass_by_value,
    clippy::map_entry,
    clippy::match_same_arms
)]

use std::collections::BTreeMap;

use arbitrary::{Arbitrary, Unstructured};
use pg_walstream::{Lsn, PgOutputDecoder};
use sql_traits::structs::ParserDB;

use crate::backend::{CdcEvent, Pg18, Postgres};
use crate::testing::TestEvent;
use crate::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

use super::aggregate_consistency::{agg_catalog, agg_row_values, VirtRow};

/// Fixed pool of `SELECT *` queries the snapshot/restore harness picks
/// from. All target the same `agg_catalog()` `orders` table so
/// registrations always succeed. The fuzzer controls which subset of
/// the pool ends up registered and in what order.
const SNAPSHOT_REGISTER_SQLS: &[&str] = &[
    "SELECT * FROM orders WHERE amount > 100",
    "SELECT * FROM orders WHERE status = 'open'",
    "SELECT * FROM orders WHERE amount IS NULL",
    "SELECT * FROM orders WHERE id IN (1, 2, 3)",
    "SELECT * FROM orders WHERE amount BETWEEN 10 AND 100",
    "SELECT * FROM orders WHERE status = 'shipped' OR amount > 500",
    "SELECT * FROM orders WHERE amount > 0 AND status = 'pending'",
    "SELECT * FROM orders WHERE status != 'cancelled'",
];

#[derive(Debug, Arbitrary)]
struct SnapRegister {
    consumer_id: u8,
    sql_idx: u8,
}

#[derive(Debug, Arbitrary)]
enum SnapEvent {
    Insert {
        id: u8,
        amount: Option<i16>,
        status: Option<u8>,
    },
    Update {
        id: u8,
        amount: Option<i16>,
        status: Option<u8>,
    },
    Delete {
        id: u8,
    },
}

fn snap_event_to_event(
    op: SnapEvent,
    table_id: crate::TableId,
    pk_col: crate::ColumnId,
    virt: &mut BTreeMap<i64, VirtRow>,
) -> Option<TestEvent<Pg18>> {
    match op {
        SnapEvent::Insert { id, amount, status } => {
            let id = i64::from(id);
            if virt.contains_key(&id) {
                return None;
            }
            let row = VirtRow::from_op(amount, status);
            let values = agg_row_values(id, &row);
            virt.insert(id, row);
            Some(TestEvent::<Pg18>::insert(table_id, values).with_pk_columns([pk_col]))
        }
        SnapEvent::Update { id, amount, status } => {
            let id = i64::from(id);
            let old = virt.get(&id).cloned()?;
            let new_row = VirtRow::from_op(amount, status);
            let old_values = agg_row_values(id, &old);
            let new_values = agg_row_values(id, &new_row);
            virt.insert(id, new_row);
            Some(
                TestEvent::<Pg18>::update(table_id, old_values, new_values)
                    .with_pk_columns([pk_col]),
            )
        }
        SnapEvent::Delete { id } => {
            let id = i64::from(id);
            let old = virt.remove(&id)?;
            let old_values = agg_row_values(id, &old);
            Some(TestEvent::<Pg18>::delete(table_id, old_values).with_pk_columns([pk_col]))
        }
    }
}

fn notifications_equal(
    a: &crate::ConsumerNotifications<DefaultIds>,
    b: &crate::ConsumerNotifications<DefaultIds>,
) -> bool {
    let mut a_ins = a.inserted().to_vec();
    let mut b_ins = b.inserted().to_vec();
    let mut a_upd = a.updated().to_vec();
    let mut b_upd = b.updated().to_vec();
    let mut a_del = a.deleted().to_vec();
    let mut b_del = b.deleted().to_vec();
    a_ins.sort_unstable();
    b_ins.sort_unstable();
    a_upd.sort_unstable();
    b_upd.sort_unstable();
    a_del.sort_unstable();
    b_del.sort_unstable();
    a_ins == b_ins && a_upd == b_upd && a_del == b_del
}

/// Build an engine, register an arbitrary set of subscriptions, snapshot
/// them to disk, rebuild a fresh engine from the same on-disk shards,
/// then dispatch an arbitrary event sequence through both engines and
/// assert their `ConsumerNotifications` match for every event.
///
/// Strong oracle: any drift between the in-memory state of the
/// registering engine and the restored engine surfaces as a real test
/// failure.
///
/// Contract: panics are bugs. Assertion failures are bugs. Errors from
/// `register`, `snapshot_table`, `with_storage`, or `consumers` are
/// fine - the harness simply bails out cleanly on any of them.
pub fn harness_snapshot_restore_roundtrip(data: &[u8]) {
    let mut u = Unstructured::new(data);
    // Bounded register and event counts: the harness is by far the
    // slowest one because it constructs two engines and snapshots /
    // restores per iteration. Capping at 4 / 16 keeps a typical
    // iteration well under 1 second even under disk / CPU contention
    // from the other fuzz panes.
    let Ok(n_reg) = u.int_in_range(1usize..=4) else {
        return;
    };
    let Ok(regs): arbitrary::Result<Vec<SnapRegister>> = (0..n_reg)
        .map(|_| SnapRegister::arbitrary(&mut u))
        .collect()
    else {
        return;
    };
    let Ok(n_events) = u.int_in_range(0usize..=16) else {
        return;
    };
    let Ok(events): arbitrary::Result<Vec<SnapEvent>> = (0..n_events)
        .map(|_| SnapEvent::arbitrary(&mut u))
        .collect()
    else {
        return;
    };

    let Ok(store) = super::store_dir() else {
        return;
    };
    let workdir = store.path().to_path_buf();

    let database = agg_catalog();
    let Some(table_id) = catalog_helpers::table_id::<Postgres, _>(&database, "orders") else {
        return;
    };
    let pk_col = match catalog_helpers::column_id::<Postgres, _>(&database, table_id, "id") {
        Some(c) => c,
        None => return,
    };

    let mut engine_a: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        match SubscriptionEngine::with_storage(agg_catalog(), workdir.clone()) {
            // The oracle compares the in-process half, which needs no read,
            // so the answers are taken apart rather than adopted.
            Ok(restored) => restored.into_parts().0,
            Err(_) => return,
        };

    // Track which (consumer_id, sql) pairs we've registered to avoid
    // duplicate consumer_id collisions, which would fail on the engine
    // side and desynchronise A and B's view of the consumer set.
    use std::collections::HashSet;
    let mut seen_consumers: HashSet<u64> = HashSet::new();
    for reg in &regs {
        let cid = u64::from(reg.consumer_id);
        if !seen_consumers.insert(cid) {
            continue;
        }
        let sql = SNAPSHOT_REGISTER_SQLS[(reg.sql_idx as usize) % SNAPSHOT_REGISTER_SQLS.len()];
        let _ = engine_a.register(SubscriptionRequest::<DefaultIds>::new(cid, sql));
    }

    if engine_a.snapshot_table(table_id).is_err() {
        return;
    }

    let mut engine_b: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        match SubscriptionEngine::with_storage(database, workdir) {
            Ok(restored) => restored.into_parts().0,
            Err(_) => return,
        };

    let mut virt: BTreeMap<i64, VirtRow> = BTreeMap::new();
    for op in events {
        let Some(event) = snap_event_to_event(op, table_id, pk_col, &mut virt) else {
            continue;
        };
        let notif_a = match engine_a.consumers(&event) {
            Ok(n) => n,
            Err(_) => return,
        };
        let notif_b = match engine_b.consumers(&event) {
            Ok(n) => n,
            Err(_) => return,
        };
        assert!(
            notifications_equal(&notif_a, &notif_b),
            "snapshot/restore drift: A={:?} B={:?} event_kind={:?}",
            (notif_a.inserted(), notif_a.updated(), notif_a.deleted()),
            (notif_b.inserted(), notif_b.updated(), notif_b.deleted()),
            event.kind(),
        );
    }
}

/// Drive raw bytes through the pgoutput binary parser. Exercises both
/// the cursor-parsing paths in every message-type branch (single-message
/// mode) and the relation-cache cross-message state (sequenced mode).
///
/// Contract: panics are bugs. Any decode error is fine.
pub fn harness_pgoutput(data: &[u8]) {
    // Single-message mode: the whole input is one pgoutput message body.
    {
        let mut decoder = PgOutputDecoder::with_protocol_version(1);
        let _ = decoder.decode_message(data.to_vec(), Lsn::new(0));
    }

    // Sequenced mode: up to 8 length-prefixed chunks through one decoder
    // so a relation chunk can prime the cache for a later chunk.
    {
        let mut decoder = PgOutputDecoder::with_protocol_version(1);
        let mut cur = data;
        for _ in 0..8 {
            if cur.len() < 2 {
                break;
            }
            let len = u16::from_le_bytes([cur[0], cur[1]]) as usize;
            cur = &cur[2..];
            let take = len.min(cur.len());
            let (chunk, rest) = cur.split_at(take);
            cur = rest;
            let _ = decoder.decode_message(chunk.to_vec(), Lsn::new(0));
        }
    }
}
