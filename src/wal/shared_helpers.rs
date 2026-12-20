use crate::backend::{Pg18, PgVersion};
use crate::table_resolution::{resolve_table_parts, TableResolutionError};
use crate::{catalog_helpers, ColumnId, TableId};
use sql_traits::prelude::DatabaseLike;

use super::WalParseError;

/// Resolve table name through database with qualified-first semantics.
///
/// Resolution rules:
/// 1. If `schema.table` resolves, it is preferred.
/// 2. If only `table` resolves, use it.
/// 3. If both resolve to different IDs, return ambiguity instead of guessing.
pub fn resolve_table<V: PgVersion + 'static, DB: DatabaseLike>(
    schema: &str,
    table: &str,
    database: &DB,
) -> Result<TableId, WalParseError> {
    resolve_table_parts::<V, DB>((!schema.is_empty()).then_some(schema), table, database).map_err(
        |err| match err {
            TableResolutionError::Ambiguous {
                qualified,
                qualified_id,
                unqualified_id,
                ..
            } => WalParseError::AmbiguousTable {
                schema: schema.to_string(),
                table: table.to_string(),
                qualified,
                qualified_id,
                unqualified_id,
            },
            TableResolutionError::Unknown { .. } => WalParseError::UnknownTable {
                schema: schema.to_string(),
                table: table.to_string(),
            },
        },
    )
}

/// Compare full `pgoutput` row images by stored column name.
pub fn changed_columns_by_name<DB, V, F>(
    db: &DB,
    table_id: TableId,
    arity: usize,
    lookup: F,
) -> Vec<ColumnId>
where
    DB: DatabaseLike,
    V: PartialEq,
    F: Fn(&str) -> (Option<V>, Option<V>),
{
    let mut changed = Vec::new();
    for idx in 0..arity {
        let Ok(col) = ColumnId::try_from(idx) else {
            break;
        };
        let Some(name) = catalog_helpers::column_name::<Pg18, DB>(db, table_id, col) else {
            continue;
        };
        if let (Some(old), Some(new)) = lookup(&name) {
            if old != new {
                changed.push(col);
            }
        }
    }
    changed
}

/// Pull the next item off a source channel shared by the polling and
/// streaming `CdcSource` implementations. A value becomes `Ok(Some(..))`
/// and a closed channel ends the stream as `Ok(None)`.
///
/// # Errors
///
/// Propagates an error the sender pushed through the channel, unchanged.
#[cfg(feature = "pg-streaming")]
pub async fn recv_source_item<T, E>(
    rx: &mut tokio::sync::mpsc::Receiver<Result<T, E>>,
) -> Result<Option<T>, E> {
    match rx.recv().await {
        Some(Ok(event)) => Ok(Some(event)),
        Some(Err(error)) => Err(error),
        None => Ok(None),
    }
}
