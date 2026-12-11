//! Pull-based Postgres CDC source driven by `pg_walstream`'s typed
//! logical replication stream.
//!
//! Owns a `pg_walstream::LogicalReplicationStream` bound to the
//! pre-existing replication slot. Each row change surfaces as a
//! [`crate::PgChangeEvent`] through the [`crate::CdcSource`] trait,
//! placed in commit order by its transaction's commit position and its
//! ordinal in that transaction, and then the transaction's
//! [`crate::PgCommit`]. A relation message surfaces as a
//! [`crate::PgRelation`] at the place it decodes. Acks flow back so the
//! slot's `confirmed_flush_lsn` moves to the end of each commit the
//! consumer has acknowledged, and no further.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

use pg_walstream::error::ReplicationError;
use pg_walstream::{
    AlignedSnapshot, LogicalReplicationStream, Lsn, ReplicationStreamConfig, RetryConfig,
    SharedLsnFeedback,
};
use sql_traits::prelude::DatabaseLike;
use tokio_util::sync::CancellationToken;

use super::{
    BoundedCdcSource, PgChangeEvent, PgCommit, PgOutputOrder, PgRelation, PgRowItem, PgSourceItem,
    ReleaseQueue, SourceItem, TransactionOrderError,
};
use crate::{PgCommitPosition, PgLsn};

mod wire_format_helpers;
use wire_format_helpers::ensure_replication_param;

/// Configuration for a [`PgStreamingCdcSource`].
///
/// The caller creates the publication and the replication slot before
/// constructing the source, and `connect` auto-creates neither.
///
/// `#[non_exhaustive]` so future fields can be added without breaking
/// downstream call sites. Construct via [`PgStreamingConfig::new`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct PgStreamingConfig {
    /// libpq connection string (URL form or key=value form). The source
    /// appends `?replication=database` if the caller did not.
    pub url: String,
    /// Name of the pre-created logical replication slot
    /// (`pg_create_logical_replication_slot(slot, 'pgoutput')`).
    pub slot_name: String,
    /// Name of the publication the slot should follow
    /// (`CREATE PUBLICATION pub FOR TABLE ...`).
    pub publication_name: String,
    /// Optional resume position. The source delivers only the items
    /// after it, and `None` starts from the slot's current
    /// `confirmed_flush_lsn`.
    ///
    /// Resuming after a row of a transaction redelivers the later rows
    /// of that transaction and its commit.
    pub start: Option<PgCommitPosition>,
    /// Minimum interval between changed-LSN feedback checks while the reader is polled.
    pub status_interval: Duration,
    /// Ask pgoutput for `binary on`. Default off.
    ///
    /// The stream reads `pg_type` on its own connection before it starts, so
    /// a type created later is unknown to it and its columns are refused.
    pub binary: bool,
}

impl PgStreamingConfig {
    /// Build a config with the defaults `start = None`,
    /// `status_interval = 10s` and text format.
    #[must_use]
    pub fn new(
        url: impl Into<String>,
        slot_name: impl Into<String>,
        publication_name: impl Into<String>,
    ) -> Self {
        Self {
            url: url.into(),
            slot_name: slot_name.into(),
            publication_name: publication_name.into(),
            start: None,
            status_interval: Duration::from_secs(10),
            binary: false,
        }
    }

    /// Override the resume position. `None` means the slot's current
    /// `confirmed_flush_lsn`.
    #[must_use]
    pub const fn start(mut self, start: Option<PgCommitPosition>) -> Self {
        self.start = start;
        self
    }

    /// Override the periodic feedback cadence (default 10s).
    #[must_use]
    pub const fn status_interval(mut self, status_interval: Duration) -> Self {
        self.status_interval = status_interval;
        self
    }

    /// Ask pgoutput for its binary format (default text).
    ///
    /// A binary source ends with [`PgStreamingError::BinaryUnavailable`] when
    /// a published column nests a type without a send function, which
    /// PostgreSQL cannot send in binary. It refuses such a column at connect,
    /// and reports one added later when the server's send call raises.
    /// The consumer then reconnects from its resume position with
    /// `binary(false)`.
    #[must_use]
    pub const fn binary(mut self, binary: bool) -> Self {
        self.binary = binary;
        self
    }
}

/// Errors surfaced by [`PgStreamingCdcSource`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PgStreamingError {
    /// Underlying `pg_walstream` failure (transport, auth, server error).
    #[error("postgres error: {0}")]
    Postgres(#[from] ReplicationError),
    /// The server's response to a replication command did not match what
    /// the spec mandates, such as an unreadable `IDENTIFY_SYSTEM` row.
    #[error("replication protocol error: {0}")]
    Protocol(String),
    /// The source ended, either dropped or after a terminal reader,
    /// ordering, or feedback error.
    #[error("streaming source shut down")]
    SourceClosed,
    /// The stream's transaction frames were out of place, so its rows
    /// could not be placed in commit order.
    #[error("replication stream out of order: {0}")]
    TransactionOrder(#[from] TransactionOrderError),
    /// A published column nests a type without a send function, so a
    /// binary stream cannot carry it.
    #[error(transparent)]
    BinaryUnavailable(#[from] crate::wal::BinaryUnavailable),
}

impl PgStreamingError {
    /// `error` from the reader, as [`Self::BinaryUnavailable`] when the
    /// server's send call refused a value. Only a binary stream calls send
    /// functions, since every type has an output function.
    fn from_reader(error: ReplicationError) -> Self {
        crate::wal::BinaryUnavailable::mid_stream(&error)
            .map_or_else(|| Self::Postgres(error), Self::BinaryUnavailable)
    }
}

/// One point where a later timeline branched from `timeline`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimelineSwitch {
    /// The ancestor timeline, the history line's first field.
    pub timeline: u32,
    /// Position where the branch left the ancestor.
    pub switch_lsn: PgLsn,
}

/// The history a [`PgStreamingCdcSource`] streams from, which a WAL
/// position is only meaningful within.
///
/// A promoted point-in-time restore keeps `system_id` and moves to a new
/// `timeline` branching below earlier positions, while a dump restored
/// into a fresh cluster changes `system_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterIdentity {
    /// `IDENTIFY_SYSTEM`'s `systemid`.
    pub system_id: u64,
    /// `IDENTIFY_SYSTEM`'s `timeline`, the one the server is writing.
    pub timeline: u32,
    /// One entry per ancestor timeline in ascending order, empty on timeline 1.
    pub history: Vec<TimelineSwitch>,
}

/// Pull-based Postgres CDC source whose caller must keep polling for idle keepalive replies.
pub struct PgStreamingCdcSource {
    config: PgStreamingConfig,
    /// The owned stream. Dropping it closes the replication socket.
    reader: LogicalReplicationStream,
    /// Cancellation token required by the reader's typed API.
    cancel: CancellationToken,
    delivery: Delivery,
    /// Delivered row events counted since `connect`.
    events_received: u64,
    /// The slot's `confirmed_flush_lsn` at `connect`, the retention
    /// gauges' lower bound and the feedback tracker's seed.
    base_lsn: u64,
    /// The released commit end last reported as applied, seeded at the
    /// slot's own position.
    acked_lsn: u64,
    /// Whether a caller has acknowledged anything, which the position
    /// alone cannot say now that it starts at the slot's own.
    acked_seen: bool,
    /// Set on a terminal reader, ordering, or feedback error.
    terminal: bool,
    cluster_identity: ClusterIdentity,
}

impl PgStreamingCdcSource {
    /// Read identity, timeline history and the slot's confirmed flush seed through the owned replication connection, then start streaming.
    ///
    /// # Pre-conditions
    ///
    /// - The publication `config.publication_name` must already exist.
    /// - The logical replication slot `config.slot_name` must already
    ///   exist with the `pgoutput` plugin.
    /// - `config.url` is a libpq conninfo string. The source appends
    ///   `replication=database` if the caller did not.
    ///
    /// The engine resolves events against its own catalog at dispatch time, so this constructor releases `catalog` before creating its future.
    ///
    /// # Errors
    ///
    /// Returns an error if connection setup, identity discovery, slot lookup or replication startup fails, and [`PgStreamingError::BinaryUnavailable`] when a binary source's publication sends a column nesting a type without a send function.
    pub fn connect<DB: DatabaseLike + 'static>(
        config: PgStreamingConfig,
        catalog: DB,
    ) -> impl core::future::Future<Output = Result<Self, PgStreamingError>> {
        drop(catalog);
        async move {
            let conninfo = ensure_replication_param(&config.url);

            // One connection attempt. The consumer owns reconnection.
            let stream_config = ReplicationStreamConfig::builder(
                config.slot_name.clone(),
                config.publication_name.clone(),
            )
            .with_protocol_version(1)
            .with_binary(config.binary)
            .with_feedback_interval(config.status_interval)
            .with_retry_config(RetryConfig {
                max_attempts: 1,
                ..RetryConfig::default()
            })
            .with_existing_slot_required(true);

            let reader = LogicalReplicationStream::new(&conninfo, stream_config).await?;
            Self::start_reader(config, reader).await
        }
    }

    // Separate initialization bounds the public constructor's future frame.
    async fn start_reader(
        config: PgStreamingConfig,
        mut reader: LogicalReplicationStream,
    ) -> Result<Self, PgStreamingError> {
        let start = config.start;
        let identity = reader.server_identity();
        let system_id = identity.system_id();
        let timeline = identity.timeline();
        let history = reader
            .timeline_history()
            .await?
            .into_iter()
            .map(|switch| TimelineSwitch {
                timeline: switch.timeline(),
                switch_lsn: PgLsn(switch.switchpoint().value()),
            })
            .collect();
        // The slot position seeds the distance gauges rather than an absolute LSN.
        let base_lsn = reader
            .slot_confirmed_flush_lsn()
            .await?
            .map_or(0, |lsn| lsn.value());
        let cluster_identity = ClusterIdentity {
            system_id,
            timeline,
            history,
        };
        // `pg_type` and the publication are readable only before `START_REPLICATION`.
        let order = if config.binary {
            let registry = reader.type_catalog().await?.iter().fold(
                crate::wal::PgTypeRegistry::builtin(),
                |registry, info| {
                    let nested = info
                        .element()
                        .into_iter()
                        .chain(info.range_subtype())
                        .chain(info.fields().iter().copied());
                    registry.with_type(info.oid(), info.sends_binary(), info.base_type(), nested)
                },
            );
            for relation in reader.published_relations().await? {
                for column in &relation.columns {
                    if let Some(refusal) = registry.unsendable_column(
                        &relation.namespace,
                        &relation.relation_name,
                        &column.name,
                        column.type_id,
                    ) {
                        return Err(crate::wal::BinaryUnavailable::from(refusal).into());
                    }
                }
            }
            PgOutputOrder::binary(registry)
        } else {
            PgOutputOrder::new()
        };
        reader
            .start(start.map(|position| position.commit_lsn().0))
            .await?;
        // A row-ordinal resume does not acknowledge its transaction.
        reader.shared_lsn_feedback = SharedLsnFeedback::new_shared();
        reader.shared_lsn_feedback.update_applied_lsn(base_lsn);
        Ok(Self {
            config,
            reader,
            cancel: CancellationToken::new(),
            delivery: Delivery::new(start, order),
            events_received: 0,
            base_lsn,
            acked_lsn: base_lsn,
            acked_seen: false,
            terminal: false,
            cluster_identity,
        })
    }

    /// Cumulative number of [`PgChangeEvent`]s the source has delivered
    /// since `connect`. Symmetric with
    /// [`crate::polling::PollingPgCdcSource::events_received`].
    #[must_use]
    pub const fn events_received(&self) -> u64 {
        self.events_received
    }

    /// Applied position queued for reader feedback, or `None` until the first acknowledgement.
    #[must_use]
    pub fn acknowledged_position(&self) -> Option<PgLsn> {
        self.acked_seen.then_some(PgLsn(self.acked_lsn))
    }

    /// Distance from received WAL to locally acknowledged progress, seeded at the slot's confirmed flush position.
    #[must_use]
    pub fn unacknowledged_bytes(&self) -> u64 {
        self.reader
            .current_lsn()
            .max(self.base_lsn)
            .saturating_sub(self.acked_lsn)
    }

    /// Borrow the configuration the source was built with.
    #[must_use]
    pub const fn config(&self) -> &PgStreamingConfig {
        &self.config
    }

    /// The cluster identity read at `connect`, which a fresh `connect` re-reads.
    #[must_use]
    pub const fn cluster_identity(&self) -> &ClusterIdentity {
        &self.cluster_identity
    }

    /// Capture `tables`, given as `(schema, table)` catalog names, as this
    /// source's publication publishes them, at the consistent point of a new
    /// temporary slot on the server the source streams from.
    ///
    /// The capture connects with the source's connection string and fails
    /// before creating its slot when that connection reaches another cluster
    /// or timeline than [`cluster_identity`](Self::cluster_identity) names.
    /// The future borrows nothing from the source, which can keep being read
    /// while the capture waits for the server's open transactions.
    ///
    /// # Errors
    ///
    /// [`PgStreamingError::Postgres`] when the capture fails, including when
    /// its connection reaches another cluster or timeline.
    pub fn capture_aligned(
        &self,
        tables: &[(&str, &str)],
    ) -> impl core::future::Future<Output = Result<AlignedSnapshot, PgStreamingError>> + Send + 'static
    {
        // Boxed once here, since pg-walstream's capture future spans 18 KB.
        let capture = Box::pin(self.reader.capture_aligned(tables));
        async move { Ok(capture.await?) }
    }

    /// Queue a released commit end for the reader's feedback.
    fn publish_applied(&mut self, end: PgLsn) {
        self.acked_lsn = self.acked_lsn.max(end.0);
        self.reader.shared_lsn_feedback.update_applied_lsn(end.0);
    }

    /// The next item, or with `before` the next one committed below it.
    async fn next_from(
        &mut self,
        before: Option<PgLsn>,
    ) -> Result<Option<PgSourceItem>, PgStreamingError> {
        loop {
            if before.is_some_and(|boundary| self.delivery.reached(boundary)) {
                return Ok(None);
            }
            if let Some((item, released)) = self.delivery.next_item() {
                if !self.terminal {
                    if let Some(end) = released {
                        self.publish_applied(end);
                    }
                }
                if matches!(item, SourceItem::Event(_)) {
                    self.events_received += 1;
                }
                return Ok(Some(item));
            }
            if self.terminal {
                return Err(PgStreamingError::SourceClosed);
            }
            let read = match before {
                None => self.reader.next_event(&self.cancel).await.map(Some),
                Some(boundary) => {
                    self.reader
                        .next_event_before(Lsn::new(boundary.0), &self.cancel)
                        .await
                }
            };
            let staged = match read {
                Ok(Some(change)) => self.delivery.stage(change).map_err(PgStreamingError::from),
                Ok(None) => return Ok(None),
                Err(error) => Err(PgStreamingError::from_reader(error)),
            };
            if let Err(error) = staged {
                self.terminal = true;
                return Err(error);
            }
        }
    }
}

impl crate::CdcSource for PgStreamingCdcSource {
    type Event = PgChangeEvent;
    type Commit = PgCommit;
    type Relation = PgRelation;
    type Error = PgStreamingError;

    async fn next_item(&mut self) -> Result<Option<PgSourceItem>, Self::Error> {
        self.next_from(None).await
    }

    async fn ack(&mut self, upto: PgCommitPosition) -> Result<(), Self::Error> {
        if self.terminal {
            return Err(PgStreamingError::SourceClosed);
        }
        if let Some(end) = self.delivery.acknowledge(upto) {
            self.publish_applied(end);
            if let Err(error) = self.reader.send_feedback().await {
                self.terminal = true;
                return Err(error.into());
            }
        }
        self.acked_seen = true;
        Ok(())
    }
}

/// The boundary is a commit LSN, and an idle stream reaches it once a
/// keepalive reports the server's WAL end at or past it.
impl BoundedCdcSource for PgStreamingCdcSource {
    type Boundary = PgLsn;

    async fn next_item_before(
        &mut self,
        boundary: PgLsn,
    ) -> Result<Option<PgSourceItem>, Self::Error> {
        self.next_from(Some(boundary)).await
    }

    fn at_or_past<Relation>(
        item: &SourceItem<PgChangeEvent, PgCommit, Relation>,
        boundary: PgLsn,
    ) -> bool {
        let position = match item {
            SourceItem::Event(event) => event.position(),
            SourceItem::Commit(commit) => commit.position(),
            SourceItem::Relation(_) => return false,
        };
        position.commit_lsn() >= boundary
    }
}

/// Item delivery for the source. The transaction frame, the resume filter,
/// the staged items of one decoded event, and the commits the slot still
/// holds.
struct Delivery {
    order: PgOutputOrder,
    items: VecDeque<PgSourceItem>,
    staged: Vec<PgRowItem>,
    releases: ReleaseQueue,
    start: Option<PgCommitPosition>,
}

impl Delivery {
    const fn new(start: Option<PgCommitPosition>, order: PgOutputOrder) -> Self {
        Self {
            order,
            items: VecDeque::new(),
            staged: Vec::new(),
            releases: ReleaseQueue::new(),
            start,
        }
    }

    /// Place `change` in the transaction frame and stage its fanout, the
    /// items first and a commit ending a transaction after them.
    fn stage(&mut self, change: pg_walstream::ChangeEvent) -> Result<(), TransactionOrderError> {
        let commit = self.order.apply(change, &mut self.staged)?;
        self.items
            .extend(self.staged.drain(..).map(PgSourceItem::from));
        self.items.extend(commit.map(SourceItem::Commit));
        Ok(())
    }

    /// The next staged item past the resume filter, alongside the flush
    /// end its delivery releases when the item is a commit.
    fn next_item(&mut self) -> Option<(PgSourceItem, Option<PgLsn>)> {
        while let Some(item) = self.items.pop_front() {
            if !self.passes(&item) {
                continue;
            }
            let released = match &item {
                SourceItem::Commit(commit) => {
                    self.releases.committed(*commit);
                    // The consumer may have acknowledged past this commit
                    // before it was returned.
                    self.releases.release()
                }
                SourceItem::Event(_) | SourceItem::Relation(_) => None,
            };
            return Some((item, released));
        }
        None
    }

    /// Whether the next staged item past the resume filter belongs to a
    /// transaction committed at or past `boundary`.
    fn reached(&self, boundary: PgLsn) -> bool {
        self.items
            .iter()
            .find(|item| self.passes(item))
            .is_some_and(|item| PgStreamingCdcSource::at_or_past(item, boundary))
    }

    /// Whether `item` passes the resume filter.
    ///
    /// A relation always passes. The resume filter applies to commit
    /// positions, and a relation carries a message LSN instead, which a
    /// reconnected consumer may not hold yet.
    fn passes(&self, item: &PgSourceItem) -> bool {
        match item {
            SourceItem::Event(row) => self.unseen(row.position()),
            SourceItem::Commit(commit) => self.unseen(commit.position()),
            SourceItem::Relation(_) => true,
        }
    }

    /// Record the consumer's acknowledgement, returning the flush end it
    /// releases, if any.
    fn acknowledge(&mut self, upto: PgCommitPosition) -> Option<PgLsn> {
        self.releases.acknowledge(upto);
        self.releases.release()
    }

    fn unseen(&self, position: PgCommitPosition) -> bool {
        self.start.is_none_or(|start| position > start)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "The staged frames are well formed.")]
mod tests {
    use pg_walstream::{ChangeEvent, ColumnValue, RelationColumn, ReplicaIdentity, RowData};

    use super::{Delivery, Lsn, PgOutputOrder, PgSourceItem, SourceItem};
    use crate::{PgCommitPosition, PgLsn, PgXid};

    fn begin(xid: u32, commit: u64) -> ChangeEvent {
        ChangeEvent::begin(
            xid,
            Lsn::new(commit),
            chrono::DateTime::UNIX_EPOCH,
            Lsn::new(0),
        )
    }

    fn commit(commit: u64, end: u64) -> ChangeEvent {
        ChangeEvent::commit(
            chrono::DateTime::UNIX_EPOCH,
            Lsn::new(end),
            Lsn::new(commit),
            Lsn::new(end),
        )
    }

    fn insert(record: u64) -> ChangeEvent {
        ChangeEvent::insert(
            "public",
            "orders",
            1,
            RowData::from_pairs(vec![("id", ColumnValue::text("1"))]),
            Lsn::new(record),
        )
    }

    fn relation(lsn: u64) -> ChangeEvent {
        ChangeEvent::relation(
            1,
            "public",
            "orders",
            ReplicaIdentity::Default,
            vec![RelationColumn {
                name: "id".into(),
                type_id: 20,
                type_modifier: -1,
                is_key: true,
            }],
            Lsn::new(lsn),
        )
    }

    /// A transaction committed at 0x100 with one row, then one committed at
    /// 0x200 whose table's relation leads its two rows.
    fn two_transactions() -> [ChangeEvent; 8] {
        [
            begin(7, 0x100),
            insert(0x80),
            commit(0x100, 0x110),
            begin(8, 0x200),
            relation(0x180),
            insert(0x190),
            insert(0x1a0),
            commit(0x200, 0x210),
        ]
    }

    fn staged(
        start: Option<PgCommitPosition>,
        changes: impl IntoIterator<Item = ChangeEvent>,
    ) -> Delivery {
        let mut delivery = Delivery::new(start, PgOutputOrder::new());
        for change in changes {
            delivery.stage(change).unwrap();
        }
        delivery
    }

    /// The commit position of each item a bounded read takes before
    /// `boundary` stops it, `None` for a relation.
    fn read_before(delivery: &mut Delivery, boundary: PgLsn) -> Vec<Option<PgCommitPosition>> {
        let mut positions = Vec::new();
        while !delivery.reached(boundary) {
            let Some((item, _)) = delivery.next_item() else {
                break;
            };
            positions.push(position(&item));
        }
        positions
    }

    fn position(item: &PgSourceItem) -> Option<PgCommitPosition> {
        match item {
            SourceItem::Event(event) => Some(event.position()),
            SourceItem::Commit(commit) => Some(commit.position()),
            SourceItem::Relation(_) => None,
        }
    }

    #[test]
    fn a_bounded_read_stops_at_the_first_staged_item_committed_at_the_boundary() {
        let mut delivery = staged(None, two_transactions());
        assert_eq!(
            read_before(&mut delivery, PgLsn(0x200)),
            [
                Some(PgCommitPosition::new(PgLsn(0x100), PgXid(7), 1)),
                Some(PgCommitPosition::at_commit(PgLsn(0x100), PgXid(7))),
                None,
            ],
            "the relation carries no commit position and passes"
        );
        assert!(delivery.reached(PgLsn(0x200)));
        assert!(!delivery.reached(PgLsn(0x201)));
        assert_eq!(
            delivery.next_item().map(|(item, _)| position(&item)),
            Some(Some(PgCommitPosition::new(PgLsn(0x200), PgXid(8), 1))),
            "the stopped item stays queued for the next read"
        );
    }

    #[test]
    fn a_resumed_bounded_read_judges_the_boundary_past_the_items_already_seen() {
        let start = PgCommitPosition::at_commit(PgLsn(0x100), PgXid(7));
        let mut delivery = staged(
            Some(start),
            [
                begin(7, 0x100),
                insert(0x80),
                commit(0x100, 0x110),
                begin(8, 0x200),
                insert(0x190),
                commit(0x200, 0x210),
            ],
        );
        assert_eq!(
            read_before(&mut delivery, PgLsn(0x200)),
            [],
            "the seen transaction is skipped and the next one is at the boundary"
        );
    }
}
