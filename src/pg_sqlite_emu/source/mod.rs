//! `PgSqliteEmuSource`: fake Postgres CDC source layered on SQLite.
//!
//! The wire encoding (changeset -> `pgoutput` message) lives upstream
//! in [`sqlite_diff_rs::pg_walstream_reverse`]. This module owns the
//! surrounding orchestration: PG DDL translation via [`pg2sqlite`],
//! session lifecycle, per-table [`RelationSchema`] cache, the
//! unchanged-column row lookup, and the `PgOutputDecoder` feedback loop
//! that turns the encoded frames back into the [`crate::PgRelation`]
//! ahead of each table's first frame, the [`crate::PgChangeEvent`]s, and
//! the [`crate::PgCommit`] ending each transaction.

use alloc::collections::VecDeque;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use bytes::BytesMut;
use diesel::{sql_query, RunQueryDsl, SqliteConnection};
use diesel_sqlite_session::{Session, SqliteSessionExt};
use hashbrown::{HashMap, HashSet};
use pg2sqlite::{
    options::Pg2SqliteOptions, pg2sqlite::Pg2Sqlite, traits::translation_options::JsonbFunctions,
};
use pg_walstream::{encode_message, Lsn, PgOutputDecoder};
use sql_traits::prelude::{DatabaseLike, TableLike};
use sql_traits::structs::ParserDB;
use sqlite_diff_rs::pg_walstream_reverse::{
    op_to_message, relation_message, ColumnData, ColumnSchema, LogicalReplicationMessage, Oid,
    RelationSchema, TupleData,
};
use sqlite_diff_rs::{ChangesetOp, ParsedDiffSet, TableSchema};

use super::error::PgSqliteEmuError;
use crate::wal::{PgChangeEvent, PgOutputOrder, PgRowItem, PgSourceItem, SourceItem};
use crate::TableId;

mod row_lookup;
mod table_meta;

use row_lookup::{fetch_current_row, FallbackRow};
use table_meta::build_table_meta;

/// `pgoutput` protocol version 1: base messages only. Matches what the
/// production parser handles by default.
const PROTOCOL_VERSION: u8 = 1;

/// Fake Postgres CDC source that runs against an in-process SQLite
/// database. See the [module docs](super) for the pipeline overview.
///
/// # Examples
///
/// Build a source, drive one INSERT through the wrapped connection,
/// and inspect the table's [`crate::PgRelation`], then the
/// [`PgChangeEvent`] the source materialises from SQLite's session
/// changeset, then the [`crate::PgCommit`] ending its transaction. Full
/// engine-dispatch pipeline lives in the [module docs](super#quickstart).
///
/// ```
/// use subql::backend::{RowKind, Value};
/// use subql::{EventKind, PgSqliteEmuSource, SourceItem};
/// use subql::backend::CdcEvent;
///
/// let mut source = PgSqliteEmuSource::open_in_memory(
///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
/// )?;
/// source.execute_sql("INSERT INTO orders (id, amount) VALUES (7, 250)")?;
///
/// let relation = source
///     .poll_next_item()?
///     .and_then(SourceItem::into_relation)
///     .expect("the table's relation leads the stream");
/// assert_eq!(relation.table(), "orders");
///
/// let event = source
///     .poll_next_item()?
///     .and_then(SourceItem::into_event)
///     .expect("insert reaches the queue");
/// assert_eq!(event.kind(), EventKind::Insert);
/// assert_eq!(event.value_at(source.pg_catalog(), RowKind::New, 0).unwrap(), Value::Int(7));
/// assert_eq!(event.value_at(source.pg_catalog(), RowKind::New, 1).unwrap(), Value::Int(250));
///
/// let commit = source
///     .poll_next_item()?
///     .and_then(SourceItem::into_commit)
///     .expect("its commit follows");
/// assert!(event.position() < commit.position());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct PgSqliteEmuSource {
    // `session` MUST stay declared above `connection`. A `Session` holds a
    // raw pointer into the connection's `sqlite3` handle, and its drop calls
    // `sqlite3session_delete`, which locks that handle. Fields drop in
    // declaration order, so a `connection` declared first would close and
    // free the handle before the session reads it, which is a use after free
    // that intermittently deadlocks on the freed mutex.
    session: Session,
    connection: SqliteConnection,
    pg_catalog: ParserDB,
    /// The DDL's schema as pg2sqlite reads it, which each statement
    /// [`Self::execute_sql`] runs is translated against.
    translation_schema: ParserDB,
    /// The options the DDL and each statement [`Self::execute_sql`] runs are
    /// translated under.
    translation_options: Pg2SqliteOptions,
    decoder: PgOutputDecoder,
    order: PgOutputOrder,
    pending: VecDeque<PgSourceItem>,
    staged: Vec<PgRowItem>,
    announced: HashSet<Oid>,
    tables: HashMap<String, TableMeta>,
    /// WAL position of the last frame, which the next transaction's
    /// positions follow.
    next_lsn: u64,
    /// Transaction id the next transaction takes, from 3, Postgres' first
    /// normal xid, so the positions name distinct transactions.
    next_xid: u32,
    /// Whether cells travel in their type's binary send format.
    binary: bool,
}

#[derive(Clone, Debug)]
pub(super) struct TableMeta {
    pub(super) oid: Oid,
    /// SQLite table name; matches the PG catalog's name after pg2sqlite
    /// preserves identifiers verbatim for basic `CREATE TABLE`.
    pub(super) sqlite_table: String,
    /// The table's name as PostgreSQL stores it, which a real server's
    /// `Relation` message carries.
    pub(super) relation_name: String,
    /// Column metadata in column order, index-aligned with the PG
    /// catalog.
    pub(super) columns: Vec<ColumnMeta>,
    /// Ordinals of the PK columns. Used to construct `WHERE` clauses
    /// when the source has to fetch the current row image for an
    /// UPDATE whose changeset carries `(None, None)` on some non-PK
    /// column.
    pub(super) pk_column_indices: Vec<usize>,
}

#[derive(Clone, Debug)]
pub(super) struct ColumnMeta {
    /// The column's name as PostgreSQL stores it, which a real server's
    /// messages carry. SQLite reaches the same column by it, since it
    /// compares names without regard to case.
    pub(super) name: String,
    pub(super) pg_type_oid: Oid,
    /// The column's builtin type, `None` when the catalog declares none.
    pub(super) declared: Option<crate::backend::DeclaredType>,
    pub(super) is_pk: bool,
}

impl PgSqliteEmuSource {
    /// Build a source from an owned diesel [`SqliteConnection`] plus a
    /// Postgres-flavored DDL string.
    ///
    /// The DDL is parsed twice: once as Postgres SQL to build the
    /// engine-facing [`ParserDB`] catalog, and once by `pg2sqlite` to
    /// translate every statement into SQLite DDL applied to
    /// `connection`. The `jsonb` functions and collation the translation
    /// names are registered on `connection` first. After translation the
    /// connection is attached to a fresh session tracking every declared
    /// table.
    ///
    /// # Errors
    ///
    /// See [`PgSqliteEmuError`].
    ///
    /// # Examples
    ///
    /// Wrap an already-open diesel connection. Callers pick this over
    /// [`Self::open_in_memory`] when the connection needs to point at
    /// a file, a shared cache URL, or an existing pool handle.
    ///
    /// ```
    /// use diesel::{Connection, SqliteConnection};
    /// use subql::{catalog_helpers, PgSqliteEmuSource};
    ///
    /// let conn = SqliteConnection::establish(":memory:")?;
    /// let source = PgSqliteEmuSource::new(
    ///     conn,
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
    /// )?;
    /// assert!(catalog_helpers::table_id::<subql::backend::Postgres, _>(source.pg_catalog(), "orders").is_some());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn new(mut connection: SqliteConnection, pg_ddl: &str) -> Result<Self, PgSqliteEmuError> {
        let pg_catalog = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, pg_ddl)
            .map_err(|e| PgSqliteEmuError::Catalog(alloc::format!("{e:?}")))?;

        let jsonb_functions = JsonbFunctions::new("pg_jsonb", "pg_jsonb_text", "pg_jsonb");
        jsonb_functions.register(&mut connection)?;
        let translation_options = Pg2SqliteOptions::default().with_jsonb_functions(jsonb_functions);
        let translator = Pg2Sqlite::default()
            .sql(pg_ddl)
            .map_err(|e| PgSqliteEmuError::Translate(alloc::format!("{e:?}")))?;
        let sqlite_ddl = translator
            .translate_to_sql(&translation_options)
            .map_err(|e| PgSqliteEmuError::Translate(alloc::format!("{e:?}")))?;
        let translation_schema = translator
            .build_schema()
            .map_err(|e| PgSqliteEmuError::Translate(alloc::format!("{e:?}")))?;
        // DDL from the pg2sqlite translator: diesel cannot express CREATE TABLE
        // DDL through its query DSL, so raw sql_query is correct here.
        for stmt in sqlite_ddl.iter() {
            sql_query(stmt).execute(&mut connection)?;
        }

        let tables = build_table_meta(&pg_catalog)?;

        let mut session = connection.create_session()?;
        session.attach_all()?;

        Ok(Self {
            connection,
            session,
            pg_catalog,
            translation_schema,
            translation_options,
            decoder: PgOutputDecoder::with_protocol_version(u32::from(PROTOCOL_VERSION)),
            order: PgOutputOrder::new(),
            pending: VecDeque::new(),
            staged: Vec::new(),
            announced: HashSet::new(),
            tables,
            next_lsn: 0,
            next_xid: 3,
            binary: false,
        })
    }

    /// Send every cell from the next drain on in its type's binary send
    /// format, as a stream that asked pgoutput for `binary on` receives it.
    ///
    /// # Examples
    ///
    /// ```
    /// use subql::backend::{CdcEvent, RowKind, Value};
    /// use subql::{PgSqliteEmuSource, SourceItem};
    ///
    /// let mut source = PgSqliteEmuSource::open_in_memory(
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, price DOUBLE PRECISION);",
    /// )?
    /// .with_binary_cells();
    /// source.execute_sql("INSERT INTO orders VALUES (7, 12.5)")?;
    /// let relation = source
    ///     .poll_next_item()?
    ///     .and_then(SourceItem::into_relation)
    ///     .expect("the table's relation leads the stream");
    /// assert_eq!(relation.table(), "orders");
    /// let event = source
    ///     .poll_next_item()?
    ///     .and_then(SourceItem::into_event)
    ///     .expect("insert reaches the queue");
    /// assert_eq!(event.value_at(source.pg_catalog(), RowKind::New, 0)?, Value::Int(7));
    /// assert_eq!(event.value_at(source.pg_catalog(), RowKind::New, 1)?, Value::Float(12.5));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn with_binary_cells(mut self) -> Self {
        // A fresh decoder announces every relation again, which plans its columns.
        self.decoder = PgOutputDecoder::with_protocol_version(u32::from(PROTOCOL_VERSION));
        self.order = PgOutputOrder::binary(crate::wal::PgTypeRegistry::builtin());
        self.announced.clear();
        self.binary = true;
        self
    }

    /// Convenience: open a fresh in-memory diesel [`SqliteConnection`]
    /// and build a source over it in one step.
    ///
    /// Equivalent to
    /// `PgSqliteEmuSource::new(SqliteConnection::establish(":memory:")?, pg_ddl)`
    /// but saves the diesel establish incantation on every caller.
    /// Intended for doctests and short-lived integration tests. Use
    /// [`Self::new`] when the connection needs to point at a file, at
    /// a shared cache URL, or at anything other than a private
    /// in-memory database.
    ///
    /// # Errors
    ///
    /// See [`PgSqliteEmuError`]. Adds a
    /// [`PgSqliteEmuError::ApplyDdl`] wrapping any diesel
    /// `ConnectionError` when the in-memory connection cannot open,
    /// which in practice happens only on OOM.
    ///
    /// # Examples
    ///
    /// The shortest usable pipeline opens, runs one DML, and drains the
    /// table's relation and then one event. The typed row image round-trips
    /// through the pgoutput wire and back into a `PgChangeEvent` before
    /// the assertion sees it.
    ///
    /// ```
    /// use subql::backend::{CdcEvent, RowKind, Value};
    /// use subql::{EventKind, PgSqliteEmuSource, SourceItem};
    ///
    /// let mut source = PgSqliteEmuSource::open_in_memory(
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, status TEXT);",
    /// )?;
    /// source.execute_sql("INSERT INTO orders VALUES (1, 'paid')")?;
    ///
    /// let relation = source
    ///     .poll_next_item()?
    ///     .and_then(SourceItem::into_relation)
    ///     .expect("the table's relation leads the stream");
    /// assert_eq!(relation.table(), "orders");
    ///
    /// let event = source
    ///     .poll_next_item()?
    ///     .and_then(SourceItem::into_event)
    ///     .expect("one event pending");
    /// assert_eq!(event.kind(), EventKind::Insert);
    /// assert_eq!(
    ///     event.value_at(source.pg_catalog(), RowKind::New, 1).unwrap(),
    ///     Value::String("paid".to_string()),
    /// );
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open_in_memory(pg_ddl: &str) -> Result<Self, PgSqliteEmuError> {
        use diesel::Connection;
        let conn = SqliteConnection::establish(":memory:")
            .map_err(|e| PgSqliteEmuError::Catalog(alloc::format!("open in-memory sqlite: {e}")))?;
        Self::new(conn, pg_ddl)
    }

    /// Run the PostgreSQL statements in `sql` against the wrapped
    /// connection and return the number of rows the last one affected.
    /// Named `execute_sql` rather than `execute` so it does not clash
    /// with diesel's `RunQueryDsl::execute`, whose by-value receiver
    /// would otherwise shadow this method whenever the query DSL is in
    /// scope.
    ///
    /// `sql` is translated by `pg2sqlite` against the source's schema, as
    /// the DDL was, so a value is stored as the text the translation writes
    /// for its column, the way a replica holds the row a server sends. A
    /// `timestamptz` literal in any offset is stored as UTC text.
    ///
    /// Saves doctests and short integration tests from importing
    /// `diesel::{sql_query, RunQueryDsl}` just to drive DML. Use
    /// [`Self::connection`] when the caller needs a bind-parameter
    /// query or a typed diesel expression, each of which runs on SQLite
    /// untranslated.
    ///
    /// # Errors
    ///
    /// [`PgSqliteEmuError::Translate`] when `pg2sqlite` refuses `sql`, and
    /// [`PgSqliteEmuError::ApplyDdl`] on any diesel execution error.
    ///
    /// # Examples
    ///
    /// ```
    /// use subql::PgSqliteEmuSource;
    ///
    /// let mut source = PgSqliteEmuSource::open_in_memory(
    ///     "CREATE TABLE items (id INT PRIMARY KEY);",
    /// )?;
    /// let rows = source.execute_sql("INSERT INTO items VALUES (42)")?;
    /// assert_eq!(rows, 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn execute_sql(&mut self, sql: &str) -> Result<usize, PgSqliteEmuError> {
        let translator = Pg2Sqlite::default()
            .sql(sql)
            .map_err(|error| PgSqliteEmuError::Translate(alloc::format!("{error:?}")))?;
        let script = translator
            .translate_to_sql_with_schema(&self.translation_schema, &self.translation_options)
            .map_err(|error| PgSqliteEmuError::Translate(alloc::format!("{error:?}")))?;
        // The translated statements are SQLite text, which the typed DSL cannot run.
        let mut affected = 0;
        for statement in script.files.iter() {
            affected = sql_query(statement).execute(&mut self.connection)?;
        }
        Ok(affected)
    }

    /// Drain every item currently pending.
    ///
    /// Loops [`Self::poll_next_item`] until the session and pending
    /// queue both report empty, collecting the yielded items in
    /// order. Useful in tests that do not care about per-item
    /// pacing; production consumers should call `poll_next_item`
    /// directly.
    ///
    /// # Errors
    ///
    /// See [`PgSqliteEmuError`]. The first failure short-circuits and
    /// returns without yielding any of the items already collected.
    ///
    /// # Examples
    ///
    /// Changes accumulated between two drains form one transaction, so
    /// three inserts yield the table's relation, three rows, and then
    /// one commit.
    ///
    /// ```
    /// use subql::{PgSqliteEmuError, PgSqliteEmuSource, SourceItem};
    ///
    /// let mut source = PgSqliteEmuSource::open_in_memory(
    ///     "CREATE TABLE items (id INT PRIMARY KEY);",
    /// )?;
    /// for id in 1..=3 {
    ///     source.execute_sql(&format!("INSERT INTO items VALUES ({id})"))?;
    /// }
    /// let items = source.drain()?;
    /// assert_eq!(items.len(), 5);
    /// assert!(matches!(items[0], SourceItem::Relation(_)));
    /// assert!(matches!(items[4], SourceItem::Commit(_)));
    /// assert!(source.drain()?.is_empty(), "queue is now flushed");
    /// # Ok::<(), PgSqliteEmuError>(())
    /// ```
    pub fn drain(&mut self) -> Result<Vec<PgSourceItem>, PgSqliteEmuError> {
        let mut out = Vec::new();
        while let Some(item) = self.poll_next_item()? {
            out.push(item);
        }
        Ok(out)
    }

    /// Drain the next item from the source, a row change or the commit
    /// ending the transaction its row changes belong to.
    ///
    /// Returns `Ok(None)` when the session has accumulated no new
    /// changes since the last drain and the pending buffer is empty.
    ///
    /// # Errors
    ///
    /// See [`PgSqliteEmuError`].
    ///
    /// # Examples
    ///
    /// Polling an idle source returns `None` without touching the
    /// session extension. Callers can loop on this without a busy
    /// wait guard.
    ///
    /// ```
    /// use subql::PgSqliteEmuSource;
    ///
    /// let mut source = PgSqliteEmuSource::open_in_memory(
    ///     "CREATE TABLE items (id INT PRIMARY KEY);",
    /// )?;
    /// assert!(source.poll_next_item()?.is_none());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn poll_next_item(&mut self) -> Result<Option<PgSourceItem>, PgSqliteEmuError> {
        if self.pending.is_empty() && !self.session.is_empty() {
            self.drain_session()?;
            // SQLite sessions accumulate: `.changeset()` snapshots
            // everything since the session was created. Recreate so
            // the next poll only sees changes AFTER this drain.
            let mut fresh = self.connection.create_session()?;
            fresh.attach_all()?;
            self.session = fresh;
        }
        Ok(self.pending.pop_front())
    }

    /// Encode + parse a single synthesised `Truncate` event.
    ///
    /// SQLite's session extension has no `TRUNCATE` primitive, but the
    /// engine's Truncate dispatch path still needs to be exercised.
    /// Callers can inject a truncate on any known PG table id through
    /// this helper.
    ///
    /// # Errors
    ///
    /// [`PgSqliteEmuError::UnknownTable`] when `table_id` was not part
    /// of the PG DDL used to build the source.
    ///
    /// # Examples
    ///
    /// The session extension has no TRUNCATE primitive, so callers
    /// synthesise one when they want the engine's TRUNCATE dispatch
    /// path exercised end-to-end.
    ///
    /// ```
    /// use subql::backend::CdcEvent;
    /// use subql::{catalog_helpers, EventKind, PgSqliteEmuSource, SourceItem};
    ///
    /// let mut source = PgSqliteEmuSource::open_in_memory(
    ///     "CREATE TABLE items (id INT PRIMARY KEY);",
    /// )?;
    /// let table_id = catalog_helpers::table_id::<subql::backend::Postgres, _>(source.pg_catalog(), "items")
    ///     .expect("items table resolves");
    /// source.inject_truncate(table_id)?;
    /// let relation = source
    ///     .poll_next_item()?
    ///     .and_then(SourceItem::into_relation)
    ///     .expect("the table's relation leads the stream");
    /// assert_eq!(relation.table(), "items");
    /// let event = source
    ///     .poll_next_item()?
    ///     .and_then(SourceItem::into_event)
    ///     .expect("truncate emitted");
    /// assert_eq!(event.kind(), EventKind::Truncate);
    /// assert_eq!(event.table_id(source.pg_catalog()), table_id);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn inject_truncate(&mut self, table_id: TableId) -> Result<(), PgSqliteEmuError> {
        let table_name = self
            .name_by_table_id(table_id)
            .ok_or_else(|| PgSqliteEmuError::UnknownTable(alloc::format!("table id {table_id}")))?;
        let meta = self
            .tables
            .get(&table_name)
            .cloned()
            .ok_or(PgSqliteEmuError::UnknownTable(table_name.clone()))?;
        let mut messages: alloc::vec::Vec<LogicalReplicationMessage> = alloc::vec::Vec::new();
        if let Some(relation_msg) = self.announce_if_needed(&meta) {
            messages.push(relation_msg);
        }
        messages.push(LogicalReplicationMessage::Truncate {
            relation_ids: alloc::vec![meta.oid],
            flags: 0,
        });
        self.push_transaction(&messages)
    }

    /// Mutable access to the underlying [`SqliteConnection`].
    ///
    /// Drive DML through this connection. Writes performed through a
    /// sibling connection to the same database bypass the session and
    /// will not surface as events.
    pub const fn connection(&mut self) -> &mut SqliteConnection {
        &mut self.connection
    }

    /// Immutable access to the PG catalog. Downstream consumers pass
    /// this into `SubscriptionEngine::new` so the engine resolves the
    /// emitted events against the same catalog.
    #[must_use]
    pub const fn pg_catalog(&self) -> &ParserDB {
        &self.pg_catalog
    }

    fn drain_session(&mut self) -> Result<(), PgSqliteEmuError> {
        let bytes = self.session.changeset()?;
        if bytes.is_empty() {
            return Ok(());
        }
        let parsed = ParsedDiffSet::parse(&bytes)?;
        let ParsedDiffSet::Changeset(diffset) = parsed else {
            return Err(PgSqliteEmuError::UnknownTable(
                "session emitted patchset instead of changeset".into(),
            ));
        };
        let mut messages = Vec::new();
        for op in diffset.iter() {
            let name = op.table().name().clone();
            let meta = self
                .tables
                .get(&name)
                .cloned()
                .ok_or(PgSqliteEmuError::UnknownTable(name))?;
            if let Some(relation_msg) = self.announce_if_needed(&meta) {
                messages.push(relation_msg);
            }
            let fallback = self.fallback_row_for(&op, &meta)?;
            let cols = meta.column_schemas();
            let schema = RelationSchema {
                relation_oid: meta.oid,
                namespace: "",
                relation_name: meta.relation_name.as_str(),
                columns: cols.as_slice(),
            };
            let message = op_to_message(&op, &schema, fallback.as_deref()).map_err(|e| {
                PgSqliteEmuError::UnknownTable(alloc::format!("op_to_message: {e}"))
            })?;
            messages.push(if self.binary {
                binary_message(message, &meta)?
            } else {
                message
            });
        }
        self.push_transaction(&messages)
    }

    /// Frame the `Relation` message for a table the first time it appears
    /// in a drain, where the server writes it, inside the transaction,
    /// ahead of the table's first data frame.
    ///
    /// The message is owned and its names are `Arc`, so it outlives this
    /// call's borrow of `meta`.
    fn announce_if_needed(&mut self, meta: &TableMeta) -> Option<LogicalReplicationMessage> {
        if !self.announced.insert(meta.oid) {
            return None;
        }
        let cols = meta.column_schemas();
        let schema = RelationSchema {
            relation_oid: meta.oid,
            namespace: "",
            relation_name: meta.relation_name.as_str(),
            columns: cols.as_slice(),
        };
        Some(relation_message(&schema))
    }

    /// Frame `messages` as one transaction and queue the rows it carries.
    fn push_transaction(
        &mut self,
        messages: &[LogicalReplicationMessage],
    ) -> Result<(), PgSqliteEmuError> {
        let rows = u64::try_from(messages.len()).expect("a message count fits in u64");
        // Laid out as a server writes them, the rows' records and then the commit record.
        let commit_lsn = self.next_lsn + rows + 2;
        let xid = self.next_xid;
        self.next_xid = self.next_xid.wrapping_add(1);
        let pushed = self
            .push_frame(&LogicalReplicationMessage::Begin {
                final_lsn: commit_lsn,
                timestamp: 0,
                xid,
            })
            .and_then(|()| messages.iter().try_for_each(|msg| self.push_frame(msg)))
            .and_then(|()| {
                self.push_frame(&LogicalReplicationMessage::Commit {
                    flags: 0,
                    commit_lsn,
                    end_lsn: commit_lsn + 1,
                    timestamp: 0,
                })
            });
        if pushed.is_err() {
            // A failed frame leaves the transaction open, and the next drain begins afresh.
            self.order.abandon_transaction();
        }
        pushed
    }

    fn push_frame(&mut self, msg: &LogicalReplicationMessage) -> Result<(), PgSqliteEmuError> {
        let mut buf = BytesMut::new();
        encode_message(msg, PROTOCOL_VERSION, &mut buf);
        self.next_lsn += 1;
        if let Some(decoded) = self.decoder.decode_message(buf, Lsn::new(self.next_lsn))? {
            let commit = self.order.apply(decoded, &mut self.staged)?;
            self.pending
                .extend(self.staged.drain(..).map(PgSourceItem::from));
            self.pending.extend(commit.map(SourceItem::Commit));
        }
        Ok(())
    }

    /// For an UPDATE with any `(None, None)` column pair (unchanged
    /// non-PK column), return the current row read from SQLite so we
    /// can fill in the missing positions. Non-UPDATE ops, and UPDATE
    /// ops that already carry values for every column, return `None`.
    ///
    /// Only the PK columns come from the changeset; the row we fetch
    /// is the DB state right after the DML that produced this
    /// changeset, which is by construction the correct new-image (and
    /// also the correct old-image for the unchanged columns, since
    /// they did not change).
    fn fallback_row_for(
        &mut self,
        op: &ChangesetOp<'_, TableSchema<String>, String, Vec<u8>>,
        meta: &TableMeta,
    ) -> Result<Option<FallbackRow>, PgSqliteEmuError> {
        let ChangesetOp::Update { values, .. } = op else {
            return Ok(None);
        };
        // Any None slot needs a fallback so the upstream encoder can
        // fill in the missing pgoutput cell. New-side None is a hard
        // error without fallback; old-side None would lower to
        // `ColumnData::unchanged`, which subql's parser accepts on
        // the old side but is a lossy shape we would rather avoid.
        // Filling both sides from the fallback keeps the emitted
        // event's old image and new image structurally identical to
        // what a real Postgres source under `REPLICA IDENTITY FULL`
        // would produce.
        if !values.iter().any(|p| p.0.is_none() || p.1.is_none()) {
            return Ok(None);
        }
        // The changeset always carries every PK column on both sides
        // for an UPDATE, so we prefer the NEW-side value (matches the
        // post-image row we are about to read out of SQLite).
        let mut pk_values: FallbackRow = Vec::with_capacity(meta.pk_column_indices.len());
        for &pk_idx in &meta.pk_column_indices {
            let pair = values
                .get(pk_idx)
                .ok_or_else(|| PgSqliteEmuError::UnknownTable(meta.sqlite_table.clone()))?;
            let value = pair.1.clone().or_else(|| pair.0.clone()).ok_or_else(|| {
                PgSqliteEmuError::UnknownTable(alloc::format!(
                    "{} update missing PK column {pk_idx}",
                    meta.sqlite_table
                ))
            })?;
            pk_values.push(value);
        }
        let row = fetch_current_row(&mut self.connection, meta, &pk_values)?;
        Ok(Some(row))
    }

    fn name_by_table_id(&self, table_id: TableId) -> Option<String> {
        self.pg_catalog
            // table_id is u32; usize is always >= 32 bits on all stable targets
            .table_by_id(table_id as usize)
            .map(|t| t.table_name().to_string())
    }
}

impl TableMeta {
    /// Build a per-column [`ColumnSchema`] slice pointing at this
    /// `TableMeta`'s owned column names. The upstream API takes the
    /// resulting `Vec` by reference through
    /// [`RelationSchema::columns`]; the caller pins the vec to a
    /// local so the `RelationSchema` borrow lives long enough.
    pub(super) fn column_schemas(&self) -> Vec<ColumnSchema<'_>> {
        self.columns
            .iter()
            .map(|c| ColumnSchema {
                name: c.name.as_str(),
                pg_type_oid: c.pg_type_oid,
                is_pk: c.is_pk,
            })
            .collect()
    }
}

/// `message` with every text cell rewritten as the bytes its column type's
/// send function writes.
fn binary_message(
    message: LogicalReplicationMessage,
    meta: &TableMeta,
) -> Result<LogicalReplicationMessage, PgSqliteEmuError> {
    Ok(match message {
        LogicalReplicationMessage::Insert { relation_id, tuple } => {
            LogicalReplicationMessage::Insert {
                relation_id,
                tuple: binary_tuple(tuple, meta)?,
            }
        }
        LogicalReplicationMessage::Update {
            relation_id,
            old_tuple,
            new_tuple,
            key_type,
        } => LogicalReplicationMessage::Update {
            relation_id,
            old_tuple: old_tuple.map(|old| binary_tuple(old, meta)).transpose()?,
            new_tuple: binary_tuple(new_tuple, meta)?,
            key_type,
        },
        LogicalReplicationMessage::Delete {
            relation_id,
            old_tuple,
            key_type,
        } => LogicalReplicationMessage::Delete {
            relation_id,
            old_tuple: binary_tuple(old_tuple, meta)?,
            key_type,
        },
        other => other,
    })
}

fn binary_tuple(mut tuple: TupleData, meta: &TableMeta) -> Result<TupleData, PgSqliteEmuError> {
    for (cell, column) in tuple.columns.iter_mut().zip(&meta.columns) {
        if cell.is_text() {
            *cell = ColumnData::binary(binary_cell(cell.as_bytes(), column)?);
        }
    }
    Ok(tuple)
}

/// The send-format bytes of the text cell `text` in `column`.
fn binary_cell(text: &[u8], column: &ColumnMeta) -> Result<Vec<u8>, PgSqliteEmuError> {
    let refuse = |why: String| {
        PgSqliteEmuError::UnsupportedColumnType(alloc::format!("{}: {why}", column.name))
    };
    let text = core::str::from_utf8(text).map_err(|_| refuse("text cell is not UTF-8".into()))?;
    // A column with no builtin type travels as `text`, whose send format is its UTF-8.
    let Some(declared) = column.declared else {
        return Ok(text.as_bytes().to_vec());
    };
    let value = crate::wal::pg_type::text_to_pg_value_by_kind(text, declared);
    crate::diesel_decode::pg_send(&value, column.pg_type_oid).map_err(|e| refuse(e.to_string()))
}
impl crate::CdcSource for PgSqliteEmuSource {
    type Event = PgChangeEvent;
    type Commit = crate::PgCommit;
    type Relation = crate::wal::PgRelation;
    type Error = PgSqliteEmuError;

    fn next_item(
        &mut self,
    ) -> impl core::future::Future<Output = Result<Option<PgSourceItem>, Self::Error>> + Send {
        core::future::ready(self.poll_next_item())
    }

    fn ack(
        &mut self,
        _upto: <Self::Event as crate::backend::CdcEvent>::Checkpoint,
    ) -> impl core::future::Future<Output = Result<(), Self::Error>> + Send {
        // The upstream is an in-process session extension. There is
        // no one to acknowledge.
        core::future::ready(Ok(()))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::row_lookup::{key_predicate, DynTable};
    use super::PgSqliteEmuSource;
    use crate::backend::{CdcEvent, RowKind, Value};
    use crate::catalog_helpers;
    use crate::SourceItem;
    use diesel::{sql_query, Connection, RunQueryDsl, SqliteConnection};
    use sqlite_diff_rs::Value as WireValue;

    const ORDERS_DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);";

    fn build_source() -> PgSqliteEmuSource {
        let conn = SqliteConnection::establish(":memory:").expect("open in-memory sqlite");
        PgSqliteEmuSource::new(conn, ORDERS_DDL).expect("source construction")
    }

    /// The row lookup sends its key values as binds, not as SQL text.
    ///
    /// The escaping the old inlined-literal path did was correct, so no
    /// behavioural test distinguishes the two shapes. This asserts the shape
    /// directly instead, because otherwise nothing stops a future edit from
    /// going back to pasting values into the statement.
    #[test]
    fn the_row_lookup_binds_its_key_values() {
        use diesel::prelude::*;
        use diesel::sql_types::Untyped;

        const VALUE: &str = "o'brien";

        let table: DynTable = diesel_dynamic_schema::table("t".to_string());
        let predicate = key_predicate(
            &table,
            "k".to_string(),
            &WireValue::Text(VALUE.to_string()),
            "t",
        )
        .unwrap();
        let query = table
            .clone()
            .select(table.column::<Untyped, _>("k".to_string()))
            .filter(predicate);

        let rendered = diesel::debug_query::<diesel::sqlite::Sqlite, _>(&query).to_string();
        // `debug_query` prints the binds after the statement, so compare against
        // the statement alone.
        let statement = rendered.split(" -- binds").next().unwrap_or(&rendered);
        assert!(
            statement.contains('?'),
            "no bind placeholder in {statement}"
        );
        assert!(
            !statement.contains(VALUE),
            "the key value was inlined into the statement: {statement}"
        );
    }

    #[test]
    fn empty_source_yields_none() {
        let mut src = build_source();
        assert!(src.poll_next_item().unwrap().is_none());
    }

    #[test]
    fn insert_emits_pgoutput_event() {
        let mut src = build_source();
        sql_query("INSERT INTO orders (id, amount, status) VALUES (1, 250, 'paid')")
            .execute(src.connection())
            .unwrap();
        let relation = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_relation)
            .expect("the table's relation leads the stream");
        assert_eq!(relation.table(), "orders");
        let ev = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("one event pending");
        assert_eq!(ev.kind(), crate::EventKind::Insert);
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::New, 0).unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::New, 1).unwrap(),
            Value::Int(250)
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::New, 2).unwrap(),
            Value::String("paid".into())
        );
        assert!(
            src.poll_next_item()
                .unwrap()
                .and_then(SourceItem::into_commit)
                .is_some(),
            "commit follows"
        );
        assert!(src.poll_next_item().unwrap().is_none());
    }

    /// A `timestamptz` literal PostgreSQL accepts in any offset is stored as
    /// the UTC text the translation writes, the way a replica holds the row
    /// the server sends.
    #[test]
    fn a_timestamptz_literal_with_an_offset_is_stored_as_utc_text() {
        use diesel::QueryDsl;

        diesel::table! {
            stamps (id) {
                id -> Integer,
                observed -> Text,
            }
        }

        let mut src = PgSqliteEmuSource::open_in_memory(
            "CREATE TABLE stamps (id INT PRIMARY KEY, observed TIMESTAMPTZ NOT NULL);",
        )
        .unwrap();
        src.execute_sql("INSERT INTO stamps VALUES (1, '2026-09-23 15:42:07.957522+02')")
            .unwrap();
        let stored: String = stamps::table
            .select(stamps::observed)
            .get_result(src.connection())
            .unwrap();
        assert_eq!(stored, "2026-09-23 13:42:07.957522+00:00");
    }

    /// A value PostgreSQL refuses for its column is refused before SQLite runs
    /// the statement.
    #[test]
    fn a_value_postgresql_refuses_is_a_translate_error() {
        let mut src = PgSqliteEmuSource::open_in_memory(
            "CREATE TABLE stamps (id INT PRIMARY KEY, observed TIMESTAMPTZ NOT NULL);",
        )
        .unwrap();
        assert!(matches!(
            src.execute_sql("INSERT INTO stamps VALUES (1, 'not a time')"),
            Err(super::PgSqliteEmuError::Translate(_))
        ));
    }

    /// A translated statement SQLite refuses reports the SQLite error.
    #[test]
    fn a_statement_sqlite_refuses_is_an_apply_error() {
        let mut src = PgSqliteEmuSource::open_in_memory(
            "CREATE TABLE stamps (id INT PRIMARY KEY, observed TIMESTAMPTZ NOT NULL);",
        )
        .unwrap();
        let insert = "INSERT INTO stamps VALUES (1, '2026-09-23 15:42:07+02')";
        assert_eq!(src.execute_sql(insert).unwrap(), 1);
        assert!(matches!(
            src.execute_sql(insert),
            Err(super::PgSqliteEmuError::ApplyDdl(_))
        ));
    }

    /// The emulated stream names a table and its columns as PostgreSQL stores
    /// them, so a catalog that wrote them unquoted in mixed case is announced
    /// and read under the folded names a real server sends.
    #[test]
    fn an_unquoted_mixed_case_table_streams_under_its_stored_names() {
        let conn = SqliteConnection::establish(":memory:").expect("open in-memory sqlite");
        let mut src = PgSqliteEmuSource::new(
            conn,
            "CREATE TABLE Orders (Id INT PRIMARY KEY, Status TEXT);",
        )
        .expect("source construction");
        sql_query("INSERT INTO Orders (Id, Status) VALUES (1, 'paid')")
            .execute(src.connection())
            .unwrap();
        let relation = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_relation)
            .expect("the table's relation leads the stream");
        let ev = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("one event pending");

        assert_eq!(relation.table(), "orders");
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::New, 1).unwrap(),
            Value::String("paid".into())
        );
    }

    #[test]
    fn update_carries_old_and_new_full_image() {
        let mut src = build_source();
        sql_query("INSERT INTO orders (id, amount, status) VALUES (5, 100, 'pending')")
            .execute(src.connection())
            .unwrap();
        let _ = src.poll_next_item().unwrap(); // INSERT relation
        let _ = src.poll_next_item().unwrap(); // INSERT event
        let _ = src.poll_next_item().unwrap(); // INSERT commit
        sql_query("UPDATE orders SET status = 'shipped' WHERE id = 5")
            .execute(src.connection())
            .unwrap();
        let ev = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("update event");
        assert_eq!(ev.kind(), crate::EventKind::Update);
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::Pk, 0).unwrap(),
            Value::Int(5)
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::Old, 1).unwrap(),
            Value::Int(100)
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::Old, 2).unwrap(),
            Value::String("pending".into())
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::New, 1).unwrap(),
            Value::Int(100)
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::New, 2).unwrap(),
            Value::String("shipped".into())
        );
    }

    #[test]
    fn pk_changing_update_surfaces_as_delete_plus_insert() {
        // SQLite session extension treats a PK-changing UPDATE as a
        // DELETE of the old row plus an INSERT of the new row. This
        // is a SQLite semantic, not an emulator choice: the changeset
        // op stream contains one Delete and one Insert with the old
        // and new PKs respectively. Any downstream that wants a
        // single Update event needs to reconcile at a higher layer.
        let mut src = build_source();
        sql_query("INSERT INTO orders (id, amount, status) VALUES (7, 500, 'paid')")
            .execute(src.connection())
            .unwrap();
        let _ = src.poll_next_item().unwrap(); // INSERT relation
        let _ = src.poll_next_item().unwrap(); // INSERT event
        let _ = src.poll_next_item().unwrap(); // INSERT commit
        sql_query("UPDATE orders SET id = 8 WHERE id = 7")
            .execute(src.connection())
            .unwrap();

        let first = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("first event");
        let second = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("second event");
        assert!(
            src.poll_next_item()
                .unwrap()
                .and_then(SourceItem::into_commit)
                .is_some(),
            "commit follows the two events"
        );
        assert!(src.poll_next_item().unwrap().is_none());

        let mut events = [first, second];
        events.sort_by_key(|e| match e.kind() {
            crate::EventKind::Delete => 0,
            crate::EventKind::Insert => 1,
            _ => 2,
        });
        let [del, ins] = events;

        assert_eq!(del.kind(), crate::EventKind::Delete);
        assert_eq!(
            del.value_at(src.pg_catalog(), RowKind::Old, 0).unwrap(),
            Value::Int(7)
        );
        assert_eq!(
            del.value_at(src.pg_catalog(), RowKind::Old, 1).unwrap(),
            Value::Int(500)
        );
        assert_eq!(
            del.value_at(src.pg_catalog(), RowKind::Old, 2).unwrap(),
            Value::String("paid".into())
        );

        assert_eq!(ins.kind(), crate::EventKind::Insert);
        assert_eq!(
            ins.value_at(src.pg_catalog(), RowKind::New, 0).unwrap(),
            Value::Int(8)
        );
        assert_eq!(
            ins.value_at(src.pg_catalog(), RowKind::New, 1).unwrap(),
            Value::Int(500)
        );
        assert_eq!(
            ins.value_at(src.pg_catalog(), RowKind::New, 2).unwrap(),
            Value::String("paid".into())
        );
    }

    #[test]
    fn delete_carries_full_old_image() {
        let mut src = build_source();
        sql_query("INSERT INTO orders (id, amount, status) VALUES (9, 500, 'paid')")
            .execute(src.connection())
            .unwrap();
        let _ = src.poll_next_item().unwrap(); // INSERT relation
        let _ = src.poll_next_item().unwrap(); // INSERT event
        let _ = src.poll_next_item().unwrap(); // INSERT commit
        sql_query("DELETE FROM orders WHERE id = 9")
            .execute(src.connection())
            .unwrap();
        let ev = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("delete event");
        assert_eq!(ev.kind(), crate::EventKind::Delete);
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::Old, 0).unwrap(),
            Value::Int(9)
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::Old, 1).unwrap(),
            Value::Int(500)
        );
        assert_eq!(
            ev.value_at(src.pg_catalog(), RowKind::Old, 2).unwrap(),
            Value::String("paid".into())
        );
    }

    #[test]
    fn truncate_injection_reaches_engine_dispatch() {
        let mut src = build_source();
        let table_id =
            catalog_helpers::table_id::<crate::backend::Postgres, _>(src.pg_catalog(), "orders")
                .expect("orders id");
        src.inject_truncate(table_id).expect("truncate");
        // A fresh source states the table's relation ahead of its first frame.
        let first = src.poll_next_item().unwrap();
        assert!(
            matches!(first, Some(SourceItem::Relation(_))),
            "the fresh source states its table first, got {first:?}"
        );
        let ev = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("truncate event");
        assert_eq!(ev.kind(), crate::EventKind::Truncate);
        assert_eq!(ev.table_id(src.pg_catalog()), table_id);
    }

    /// A truncate of a table a drain has already announced does not re-state
    /// the definition, so a consumer that overwrites its view on receipt sees
    /// it once, from the first frame that needed it.
    #[test]
    fn a_truncate_does_not_reannounce_an_already_announced_table() {
        let mut src = build_source();
        sql_query("INSERT INTO orders (id, amount, status) VALUES (9, 500, 'paid')")
            .execute(src.connection())
            .unwrap();
        // The insert's drain announces the table.
        assert!(
            matches!(src.poll_next_item().unwrap(), Some(SourceItem::Relation(_))),
            "the insert's drain states the table first"
        );
        assert!(
            src.poll_next_item()
                .unwrap()
                .and_then(SourceItem::into_event)
                .is_some(),
            "the insert follows its table's relation"
        );
        assert!(
            matches!(src.poll_next_item().unwrap(), Some(SourceItem::Commit(_))),
            "the insert's transaction ends in a commit"
        );
        let table_id =
            catalog_helpers::table_id::<crate::backend::Postgres, _>(src.pg_catalog(), "orders")
                .expect("orders id");
        src.inject_truncate(table_id).expect("truncate");
        let ev = src
            .poll_next_item()
            .unwrap()
            .and_then(SourceItem::into_event)
            .expect("the truncate arrives without a second relation");
        assert_eq!(ev.kind(), crate::EventKind::Truncate);
    }

    /// Every drain is one transaction, and its rows order after every row of
    /// the drains before it and among themselves in their order, and each drain
    /// names a transaction id of its own, from 3 upward.
    #[test]
    fn events_carry_strictly_increasing_commit_positions() {
        let mut src = build_source();
        let insert = |src: &mut PgSqliteEmuSource, id: u32| {
            sql_query(alloc::format!(
                "INSERT INTO orders (id, amount, status) VALUES ({id}, {id}0, 'paid')"
            ))
            .execute(src.connection())
            .unwrap();
        };
        insert(&mut src, 1);
        insert(&mut src, 2);
        let mut items = src.drain().unwrap();
        insert(&mut src, 3);
        items.extend(src.drain().unwrap());
        let events: Vec<crate::PgChangeEvent> = items
            .into_iter()
            .filter_map(crate::SourceItem::into_event)
            .collect();

        let checkpoints: Vec<crate::PgCommitPosition> = events
            .iter()
            .map(|e| e.checkpoint().expect("emulator event carries a position"))
            .collect();
        let ordinals: Vec<u64> = checkpoints.iter().map(|c| c.ordinal()).collect();
        assert_eq!(ordinals, [1, 2, 1], "ordinals count from 1 in each drain");
        assert_eq!(checkpoints[0].commit_lsn(), checkpoints[1].commit_lsn());
        let xids: Vec<crate::PgXid> = checkpoints.iter().map(|c| c.xid()).collect();
        assert_eq!(
            xids,
            [crate::PgXid(3), crate::PgXid(3), crate::PgXid(4)],
            "each drain takes the next xid, from 3"
        );
        assert!(
            checkpoints.windows(2).all(|w| w[1] > w[0]),
            "checkpoints must be strictly increasing, got {checkpoints:?}"
        );
    }
}
