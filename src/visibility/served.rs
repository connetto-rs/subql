//! The served catalog's ids for the tables and columns of the database a
//! policy judges by.
//!
//! Change events and registrations name tables and columns by the served
//! catalog's ids. A policy following a live database judges by that
//! database's tables, which number differently once it holds a table the
//! server does not serve and may declare a table's columns in another order.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use hashbrown::HashMap;
use sql_traits::prelude::{ColumnLike, DatabaseLike, TableLike};

use crate::backend::Postgres;
use crate::{catalog_helpers, CatalogError, ColumnId, TableId};

/// One served table as the judged database holds it.
pub struct ServedTable {
    /// The table's id in the judged database.
    pub(crate) judged: TableId,
    /// For each column of the judged table, by its position there, the
    /// served column carrying its cell, [`None`] for one the served table
    /// lacks.
    pub(crate) carried: Box<[Option<ColumnId>]>,
    /// The quoted stored name of each served column by its served position,
    /// which `rlsish` looks up in the judged table.
    names: Box<[String]>,
}

impl ServedTable {
    /// The names `rlsish` looks the served `columns` of `table_id` up by,
    /// every served column for [`None`].
    pub(crate) fn column_names(
        &self,
        table_id: TableId,
        columns: Option<&[ColumnId]>,
    ) -> Result<Vec<String>, CatalogError> {
        columns.map_or_else(
            || Ok(self.names.to_vec()),
            |columns| {
                columns
                    .iter()
                    .map(|&column| {
                        self.names.get(usize::from(column)).cloned().ok_or_else(|| {
                            CatalogError::UnknownColumn {
                                table_id,
                                ordinal: usize::from(column),
                            }
                        })
                    })
                    .collect()
            },
        )
    }
}

/// The served catalog's ids for the tables and columns of the database a
/// policy judges by.
pub struct ServedIds {
    /// Each served table the judged database holds, by its served id.
    tables: HashMap<TableId, ServedTable>,
    /// The served id of each judged table the served catalog holds.
    served: HashMap<TableId, TableId>,
}

impl ServedIds {
    /// Every table of `database` under its own ids.
    pub(crate) fn identity<DB: DatabaseLike>(database: &DB) -> Result<Self, CatalogError> {
        let pairs = database.tables().filter_map(|table| {
            let id = TableId::try_from(database.table_id(table)?).ok()?;
            Some((id, id))
        });
        Self::paired(database, database, pairs)
    }

    /// Each table of `served` matched to the table of `judged` its written
    /// name resolves to, as [`Engine::follow_access_rules`] matches them.
    ///
    /// A served table `judged` lacks, or names ambiguously, stays unmatched.
    ///
    /// [`Engine::follow_access_rules`]: crate::SubscriptionEngine::follow_access_rules
    pub(crate) fn matched<S: DatabaseLike, DB: DatabaseLike>(
        served: &S,
        judged: &DB,
    ) -> Result<Self, CatalogError> {
        let pairs = crate::access_rules::matched_tables::<Postgres, S, DB>(served, judged);
        Self::paired(served, judged, pairs)
    }

    /// Each served table of `pairs` beside the judged table paired with it,
    /// their columns matched by stored name.
    fn paired<S: DatabaseLike, DB: DatabaseLike>(
        served: &S,
        judged: &DB,
        pairs: impl IntoIterator<Item = (TableId, TableId)>,
    ) -> Result<Self, CatalogError> {
        let mut ids = Self {
            tables: HashMap::new(),
            served: HashMap::new(),
        };
        for (served_id, judged_id) in pairs {
            let served_table = catalog_helpers::lookup_table(served, served_id)?;
            let judged_table = catalog_helpers::lookup_table(judged, judged_id)?;
            let stored: Vec<String> = served_table
                .columns(served)
                .map_err(|error| CatalogError::Lookup {
                    table_id: served_id,
                    error: Box::new(error),
                })?
                .map(|column| column.stored_column_name().into_owned())
                .collect();
            let carried = judged_table
                .columns(judged)
                .map_err(|error| CatalogError::Lookup {
                    table_id: judged_id,
                    error: Box::new(error),
                })?
                .map(|column| {
                    let name = column.stored_column_name();
                    let position = stored.iter().position(|served| *served == *name)?;
                    ColumnId::try_from(position).ok()
                })
                .collect();
            let names =
                catalog_helpers::quoted_column_names(served, served_id, served_table, None)?;
            ids.served.insert(judged_id, served_id);
            ids.tables.insert(
                served_id,
                ServedTable {
                    judged: judged_id,
                    carried,
                    names: names.into(),
                },
            );
        }
        Ok(ids)
    }

    /// The judged database's hold of the served table `table`.
    ///
    /// # Errors
    ///
    /// [`CatalogError::UnknownTable`] when the judged database lacks it.
    pub(crate) fn table(&self, table: TableId) -> Result<&ServedTable, CatalogError> {
        self.tables
            .get(&table)
            .ok_or(CatalogError::UnknownTable(table))
    }

    /// The served id of the judged table `judged`, [`None`] for one the
    /// served catalog lacks.
    pub(crate) fn served(&self, judged: TableId) -> Option<TableId> {
        self.served.get(&judged).copied()
    }
}
