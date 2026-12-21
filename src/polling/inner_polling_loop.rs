// All `Arc` arguments are consumed by the loop's `Drop`-on-exit guard
// or held for the loop's lifetime, so `clippy::needless_pass_by_value`
// would only push us toward `Arc::clone` at every call site without a
// real readability win.

use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Arc;

use pg_walstream::{parse_lsn, Lsn, PgOutputDecoder, PgReplicationConnection};

use crate::wal::{PgOutputOrder, PgRowItem, PgSourceItem, ReleaseQueue, SourceItem};
use crate::{PgCommitPosition, PgLsn};

use super::helpers::{render_lsn, sql_string_literal};
use super::PollingPgCdcError;

/// Highest position the consumer has acknowledged since the last look, if
/// it acknowledged anything.
fn acknowledged(ack_rx: &std::sync::mpsc::Receiver<PgCommitPosition>) -> Option<PgCommitPosition> {
    let mut upto = None;
    while let Ok(position) = ack_rx.try_recv() {
        upto = upto.max(Some(position));
    }
    upto
}

#[allow(
    clippy::too_many_arguments,
    clippy::needless_pass_by_value,
    clippy::too_many_lines
)]
pub(super) fn polling_loop(
    mut conn: PgReplicationConnection,
    slot_name: String,
    publication_name: String,
    binary: Option<crate::wal::PgTypeRegistry>,
    poll_interval: Duration,
    event_tx: tokio::sync::mpsc::Sender<Result<PgSourceItem, PollingPgCdcError>>,
    ack_rx: std::sync::mpsc::Receiver<PgCommitPosition>,
    polls_issued: Arc<AtomicU64>,
    events_received: Arc<AtomicU64>,
    empty_polls_observed: Arc<AtomicU64>,
    total_drained_events: Arc<AtomicU64>,
    non_empty_drains: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    task_exited: Arc<AtomicBool>,
) {
    let _exit_guard = crate::wal::ExitFlagGuard(task_exited);

    let mut decoder = PgOutputDecoder::with_protocol_version(1);
    // The consuming `get` discards its output, so only `peek` asks for the format.
    let format = if binary.is_some() {
        "'binary', 'on', "
    } else {
        ""
    };
    let mut order = binary.map_or_else(PgOutputOrder::new, PgOutputOrder::binary);
    let mut items: Vec<PgRowItem> = Vec::new();
    let mut releases = ReleaseQueue::new();
    // A peek re-reads every unacknowledged transaction at the same positions.
    let mut last_delivered: Option<PgCommitPosition> = None;
    // pgoutput announces a relation again in every peek, at the LSN it first
    // had, and a truncate announces each of its tables at one LSN.
    let mut last_relations: Option<(PgLsn, Vec<u32>)> = None;

    let unseen = |last: Option<PgCommitPosition>, position| last.is_none_or(|last| position > last);
    let slot = sql_string_literal(&slot_name);
    let publication = sql_string_literal(&publication_name);

    // Peeking leaves the slot where it is, so it advances on an ack and
    // nowhere else, which is what `CdcSource::ack` promises. A consumer that
    // dies with events buffered then loses a read rather than the events.
    //
    // pg_walstream's `exec` uses libpq's `PQexec`, which returns every column
    // in text format, so the payload goes through `encode(data, 'hex')` and is
    // decoded here.
    loop {
        if shutdown.load(Ordering::Relaxed) {
            return;
        }
        std::thread::sleep(poll_interval);
        if shutdown.load(Ordering::Relaxed) {
            return;
        }

        if let Some(upto) = acknowledged(&ack_rx) {
            releases.acknowledge(upto);
        }
        if let Some(release) = releases.release() {
            // `get` with an upper bound consumes whole transactions and
            // stops at the commit, so the server does the boundary
            // arithmetic that `pg_replication_slot_advance` would not.
            let consume = format!(
                "SELECT 1 FROM pg_logical_slot_get_binary_changes(\
                    {slot}, '{}'::pg_lsn, NULL, \
                    'proto_version', '1', \
                    'publication_names', {publication}\
                )",
                render_lsn(release.0)
            );
            if let Err(e) = conn.exec(&consume) {
                let _ = event_tx.blocking_send(Err(PollingPgCdcError::Postgres(e)));
                return;
            }
        }

        let query = format!(
            "SELECT lsn::text, encode(data, 'hex') FROM pg_logical_slot_peek_binary_changes(\
                {slot}, NULL, NULL, \
                'proto_version', '1', {format}\
                'publication_names', {publication}\
            )"
        );

        polls_issued.fetch_add(1, Ordering::Relaxed);
        let result = match conn.exec(&query) {
            Ok(r) => r,
            Err(error) => {
                // Only a binary peek calls send functions, since every type
                // has an output function.
                let error = crate::wal::BinaryUnavailable::mid_stream(&error)
                    .map_or(PollingPgCdcError::Postgres(error), Into::into);
                let _ = event_tx.blocking_send(Err(error));
                return;
            }
        };

        if result.ntuples() == 0 {
            empty_polls_observed.fetch_add(1, Ordering::Relaxed);
            continue;
        }

        // Counted before the send, so a consumer that has the event has the
        // counters that describe it. A drain is counted non-empty by its first
        // event rather than at the end, which keeps the average at or above one
        // for as long as any event has been delivered.
        let mut drain_counted = false;

        for row_idx in 0..result.ntuples() {
            let Some(lsn_text) = result.get_value(row_idx, 0) else {
                continue;
            };
            let Some(hex_text) = result.get_value(row_idx, 1) else {
                continue;
            };
            let bytes = match sql_values::decode_hex(hex_text.as_bytes()) {
                Ok(b) => b,
                Err(error) => {
                    let _ = event_tx.blocking_send(Err(PollingPgCdcError::Protocol(format!(
                        "encode(data, 'hex') output: {error}"
                    ))));
                    return;
                }
            };
            let raw_lsn = match parse_lsn(&lsn_text) {
                Ok(v) => v,
                Err(e) => {
                    let _ = event_tx.blocking_send(Err(PollingPgCdcError::Postgres(e)));
                    return;
                }
            };
            let change = match decoder.decode_message(bytes, Lsn::new(raw_lsn)) {
                Ok(Some(change)) => change,
                Ok(None) => continue,
                Err(e) => {
                    let _ = event_tx.blocking_send(Err(PollingPgCdcError::Postgres(e)));
                    return;
                }
            };
            let committed = match order.apply(change, &mut items) {
                Ok(committed) => committed,
                Err(e) => {
                    let _ = event_tx.blocking_send(Err(e.into()));
                    return;
                }
            };
            #[expect(
                clippy::iter_with_drain,
                reason = "the buffer is reused for every message"
            )]
            for item in items.drain(..) {
                let outgoing = match item {
                    PgRowItem::Event(ev) => {
                        if !unseen(last_delivered, ev.position()) {
                            continue;
                        }
                        last_delivered = Some(ev.position());
                        events_received.fetch_add(1, Ordering::Relaxed);
                        total_drained_events.fetch_add(1, Ordering::Relaxed);
                        if !drain_counted {
                            drain_counted = true;
                            non_empty_drains.fetch_add(1, Ordering::Relaxed);
                        }
                        SourceItem::Event(ev)
                    }
                    PgRowItem::Relation(relation) => {
                        match &mut last_relations {
                            Some((lsn, _)) if relation.lsn() < *lsn => continue,
                            Some((lsn, oids)) if relation.lsn() == *lsn => {
                                if oids.contains(&relation.oid()) {
                                    continue;
                                }
                                oids.push(relation.oid());
                            }
                            _ => last_relations = Some((relation.lsn(), vec![relation.oid()])),
                        }
                        SourceItem::Relation(relation)
                    }
                };
                if event_tx.blocking_send(Ok(outgoing)).is_err() {
                    return;
                }
            }
            if let Some(commit) =
                committed.filter(|commit| unseen(last_delivered, commit.position()))
            {
                last_delivered = Some(commit.position());
                releases.committed(commit);
                if event_tx
                    .blocking_send(Ok(SourceItem::Commit(commit)))
                    .is_err()
                {
                    return;
                }
            }
        }
    }
}
