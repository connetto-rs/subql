//! PostgreSQL change stream parsing.

mod change_event;
mod pg_array;
mod pg_format;
#[cfg(feature = "pg-streaming")]
mod pg_streaming;
pub(crate) mod pg_type;
pub(crate) mod shared_helpers;
#[cfg(feature = "std")]
mod streaming;
mod transaction_order;
mod wal2json;
pub(crate) mod wire_event;

#[cfg(feature = "pg-streaming")]
pub(crate) use change_event::ReleaseQueue;
pub use change_event::{PgChangeEvent, PgCommit, PgRelation, PgRelationColumn};
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
pub(crate) use change_event::{PgOutputOrder, PgRowItem};
#[cfg(feature = "pg-streaming")]
pub use pg_streaming::{
    ClusterIdentity, PgStreamingCdcSource, PgStreamingConfig, PgStreamingError, TimelineSwitch,
};
pub use pg_walstream::ChangeEvent;
pub(crate) use shared_helpers::{changed_columns_by_name, resolve_table};
#[cfg(feature = "pg-streaming")]
pub(crate) use streaming::ExitFlagGuard;
#[cfg(feature = "std")]
pub use streaming::{BoundedCdcSource, CdcSource, SourceItem, SourceItemOf};
/// What a Postgres source yields, a row change, the table definition a
/// relation message states, or the commit ending its transaction.
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
pub(crate) type PgSourceItem = SourceItem<PgChangeEvent, PgCommit, PgRelation>;
pub use pg_format::PgCellFormat;
#[cfg(any(feature = "pg-streaming", feature = "pg-sqlite-emu"))]
pub use pg_format::{BinaryUnavailable, PgTypeRegistry, PgTypeRegistryError, UnsendableColumn};
pub use transaction_order::TransactionOrderError;
pub use wal2json::{parse_wal2json_v1, Wal2JsonV2Event, Wal2JsonV2Reader};
pub use wal2json_events::{ChangeV1, MessageV2};

use crate::TableId;
use alloc::string::String;
use thiserror::Error;

/// Errors that can occur during WAL message parsing.
#[derive(Error, Clone, Debug)]
pub enum WalParseError {
    /// Raw bytes were not valid UTF-8 (required by JSON formats).
    #[error("Invalid UTF-8: {0}")]
    InvalidUtf8(String),

    /// JSON deserialization failed.
    #[error("JSON error: {0}")]
    JsonError(String),

    /// Unrecognized event kind / action value.
    #[error("Unknown event kind: {0}")]
    UnknownEventKind(String),

    /// Table not found in schema database.
    #[error("Unknown table: {schema}.{table}")]
    UnknownTable { schema: String, table: String },

    /// Table reference resolves to conflicting qualified/unqualified IDs.
    #[error(
        "Ambiguous table resolution for {schema}.{table}: qualified '{qualified}' -> {qualified_id}, unqualified '{table}' -> {unqualified_id}"
    )]
    AmbiguousTable {
        schema: String,
        table: String,
        qualified: String,
        qualified_id: TableId,
        unqualified_id: TableId,
    },

    /// Column name not found in schema database.
    #[error("Unknown column '{column}' in table {table_id}")]
    UnknownColumn { table_id: TableId, column: String },

    /// A required JSON field was absent.
    #[error("Missing field: {0}")]
    MissingField(String),

    /// Payload structure is malformed (mismatched lengths, invalid counts, etc.).
    #[error("Malformed payload: {0}")]
    MalformedPayload(String),

    /// Numeric value cannot be represented in target runtime type.
    #[error("Numeric overflow in '{field}': value {value} does not fit into {target}")]
    NumericOverflow {
        field: String,
        value: String,
        target: &'static str,
    },

    /// WAL column count does not match database arity.
    #[error("Arity mismatch for table {table_id}: WAL has {wal_count} columns, database has {catalog_arity}")]
    ArityMismatch {
        table_id: TableId,
        wal_count: usize,
        catalog_arity: usize,
    },

    /// Binary message too short.
    #[error("Truncated binary message: expected {expected} bytes, got {actual}")]
    TruncatedMessage { expected: usize, actual: usize },

    /// DML references unknown relation OID (no preceding Relation message).
    #[error("Unknown relation OID: {0}")]
    UnknownRelationOid(u32),

    /// Unrecognized tuple data tag byte (expected 'n', 'u', or 't').
    #[error("Unknown tuple data tag: 0x{0:02X}")]
    UnknownTupleTag(u8),

    /// A transaction boundary or row out of place in the stream.
    #[error(transparent)]
    TransactionOrder(#[from] TransactionOrderError),
}
