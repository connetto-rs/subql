//! The access rules an engine judges reads by.
//!
//! An engine judges by its served catalog until a consumer hands it another
//! database to follow, typically the live database the drift guard read.
//! That database names its tables by its own ids, so each table is matched to
//! the served catalog's by its written schema and name, and every answer is
//! given under the served catalog's id.

use crate::backend::{Backend, PgVersion, Postgres};
use alloc::sync::Arc;
use hashbrown::HashMap;
use sql_traits::prelude::DatabaseLike;

use crate::{catalog_helpers, CatalogError, TableId};

#[cfg(feature = "membership-term")]
use crate::term_compile::TermShape;
#[cfg(feature = "membership-term")]
use crate::RegisterError;
#[cfg(feature = "membership-term")]
use alloc::string::ToString;
#[cfg(feature = "membership-term")]
use rlsish::Request;
#[cfg(feature = "membership-term")]
use sql_traits::structs::Deployment;
#[cfg(feature = "membership-term")]
use sqlparser::ast::Expr;

/// Access rules read from a database other than the served catalog.
///
/// Object safe, so an engine holds rules of any database type without a type
/// parameter of its own.
pub trait FollowedRules: Send + Sync {
    /// Whether `table` has row-level security under these rules.
    fn table_has_rls(&self, table: TableId) -> Result<bool, CatalogError>;

    /// [`crate::read_rule::read_rule`] for the served `table`, [`None`] for a
    /// table these rules lack.
    #[cfg(feature = "membership-term")]
    fn read_rule(
        &self,
        deployment: &Deployment,
        table: TableId,
        columns: &[&str],
        request: &Request,
    ) -> Result<Option<Expr>, RegisterError>;

    /// [`crate::term_compile::describe`] for the served `table`, its member
    /// table named by the served id.
    #[cfg(feature = "membership-term")]
    fn describe_term(
        &self,
        deployment: &Deployment,
        table: TableId,
        expr: &Expr,
        request: Option<&Request>,
    ) -> Result<TermShape, RegisterError>;
}

/// The rules of `database`, its tables matched to the served catalog's.
pub struct Followed<R> {
    database: Arc<R>,
    /// Each matched served table's id in `database`.
    rules_ids: HashMap<TableId, TableId>,
    /// The inverse of `rules_ids`.
    #[cfg(feature = "membership-term")]
    served_ids: HashMap<TableId, TableId>,
}

/// Each table of `served` by id beside the id of the table of `database` its
/// written name resolves to under PostgreSQL comparison.
///
/// A served table `database` lacks, or names ambiguously, is left out.
pub fn matched_tables<V: PgVersion + 'static, DB: DatabaseLike, R: DatabaseLike>(
    served: &DB,
    database: &R,
) -> HashMap<TableId, TableId> {
    served
        .tables()
        .filter_map(|table| {
            let served_id = u32::try_from(served.table_id(table)?).ok()?;
            let found = database
                .resolve_target_table(
                    catalog_helpers::written_target(table),
                    <Postgres<V> as Backend>::WRITTEN_TABLE_NAME_CASE,
                )
                .ok()??;
            let rules_id = u32::try_from(database.table_id(found)?).ok()?;
            Some((served_id, rules_id))
        })
        .collect()
}

impl<R: DatabaseLike> Followed<R> {
    /// Match every table of `served` to the table of `database` its written
    /// name resolves to under PostgreSQL comparison.
    ///
    /// A served table `database` lacks, or names ambiguously, stays unmatched.
    pub fn new<V: PgVersion + 'static, DB: DatabaseLike>(served: &DB, database: Arc<R>) -> Self {
        let rules_ids = matched_tables::<V, DB, R>(served, &*database);
        #[cfg(feature = "membership-term")]
        let served_ids = rules_ids
            .iter()
            .map(|(&served_id, &rules_id)| (rules_id, served_id))
            .collect();
        Self {
            database,
            rules_ids,
            #[cfg(feature = "membership-term")]
            served_ids,
        }
    }

    /// The table of these rules the served `table` was matched to.
    fn rules_table(&self, table: TableId) -> Option<&R::Table> {
        let rules_id = *self.rules_ids.get(&table)?;
        self.database.table_by_id(usize::try_from(rules_id).ok()?)
    }
}

impl<R: DatabaseLike> FollowedRules for Followed<R> {
    fn table_has_rls(&self, table: TableId) -> Result<bool, CatalogError> {
        let rules_table = self
            .rules_table(table)
            .ok_or(CatalogError::UnknownTable(table))?;
        catalog_helpers::rls_of(&*self.database, rules_table, table)
    }

    #[cfg(feature = "membership-term")]
    fn read_rule(
        &self,
        deployment: &Deployment,
        table: TableId,
        columns: &[&str],
        request: &Request,
    ) -> Result<Option<Expr>, RegisterError> {
        let Some(rules_table) = self.rules_table(table) else {
            return Ok(None);
        };
        crate::read_rule::read_rule(&*self.database, deployment, rules_table, columns, request)
    }

    #[cfg(feature = "membership-term")]
    fn describe_term(
        &self,
        deployment: &Deployment,
        table: TableId,
        expr: &Expr,
        request: Option<&Request>,
    ) -> Result<TermShape, RegisterError> {
        let rules_table = self
            .rules_table(table)
            .ok_or(CatalogError::UnknownTable(table))?;
        match crate::term_compile::describe(
            &*self.database,
            deployment,
            rules_table,
            expr,
            request,
        )? {
            TermShape::Membership {
                member_table,
                pairs,
                subject,
                caller,
                dependencies,
                reads_clock,
            } => Ok(TermShape::Membership {
                reads_clock,
                member_table: *self.served_ids.get(&member_table).ok_or_else(|| {
                    RegisterError::MembershipTermRefused(
                        "the membership subquery reads a table the served catalog does not hold"
                            .to_string(),
                    )
                })?,
                pairs,
                subject,
                caller,
                dependencies: dependencies
                    .iter()
                    .map(|table| {
                        self.served_ids.get(table).copied().ok_or_else(|| {
                            RegisterError::MembershipTermRefused(
                                "the member table's policies read a table the served catalog \
                                 does not hold, so no change to it would reach SubQL"
                                    .to_string(),
                            )
                        })
                    })
                    .collect::<Result<_, _>>()?,
            }),
            caller @ TermShape::Caller { .. } => Ok(caller),
        }
    }
}

/// The rules an engine currently judges by.
pub enum AccessRules<'a, DB> {
    /// The served catalog's own.
    Served(&'a DB),
    /// Rules a consumer handed the engine to follow.
    Followed(&'a dyn FollowedRules),
}

impl<DB: DatabaseLike> AccessRules<'_, DB> {
    /// Whether `table` has row-level security.
    ///
    /// # Errors
    ///
    /// [`CatalogError::UnknownTable`] for a table the rules do not hold,
    /// [`CatalogError::Lookup`] when the rules cannot answer.
    pub fn table_has_rls(&self, table: TableId) -> Result<bool, CatalogError> {
        match *self {
            Self::Served(database) => catalog_helpers::table_has_rls(database, table),
            Self::Followed(rules) => rules.table_has_rls(table),
        }
    }

    /// The condition `request` reads `columns` of the served `table` under,
    /// settled from its settings, or [`None`] when nothing narrows the read.
    ///
    /// # Errors
    ///
    /// [`RegisterError::Catalog`] for a table the served catalog lacks, and
    /// [`RegisterError::ReadRuleRefused`] when `rlsish` cannot answer.
    #[cfg(feature = "membership-term")]
    pub fn read_rule(
        &self,
        deployment: &Deployment,
        table: TableId,
        columns: &[&str],
        request: &Request,
    ) -> Result<Option<Expr>, RegisterError> {
        match *self {
            Self::Served(database) => crate::read_rule::read_rule(
                database,
                deployment,
                catalog_helpers::lookup_table(database, table)?,
                columns,
                request,
            ),
            Self::Followed(rules) => rules.read_rule(deployment, table, columns, request),
        }
    }

    /// [`crate::term_compile::describe`] for the served `table`, its member
    /// table named by the served id.
    ///
    /// # Errors
    ///
    /// [`RegisterError::Catalog`] for a table the rules lack, and
    /// [`RegisterError::MembershipTermRefused`] when they do not describe the
    /// term.
    #[cfg(feature = "membership-term")]
    pub fn describe_term(
        &self,
        deployment: &Deployment,
        table: TableId,
        expr: &Expr,
        request: Option<&Request>,
    ) -> Result<TermShape, RegisterError> {
        match *self {
            Self::Served(database) => crate::term_compile::describe(
                database,
                deployment,
                catalog_helpers::lookup_table(database, table)?,
                expr,
                request,
            ),
            Self::Followed(rules) => rules.describe_term(deployment, table, expr, request),
        }
    }
}

#[cfg(all(test, feature = "membership-term"))]
#[allow(clippy::unwrap_used)]
mod tests {
    use alloc::sync::Arc;

    use super::{Followed, FollowedRules};
    use crate::backend::{Pg18, Postgres};
    use crate::catalog_helpers;
    use crate::testing::deployment;

    /// Followed rules lacking a served table narrow no read of it.
    #[test]
    fn rules_lacking_a_table_narrow_no_read_of_it() {
        let served = deployment::db(
            "CREATE TABLE notes(id INTEGER PRIMARY KEY);
             CREATE TABLE drafts(id INTEGER PRIMARY KEY);",
        );
        let drafts = catalog_helpers::table_id::<Postgres, _>(&served, "drafts").unwrap();
        let rules = Followed::new::<Pg18, _>(
            &served,
            Arc::new(deployment::db(
                "CREATE TABLE notes(id INTEGER PRIMARY KEY);
                 ALTER TABLE notes ENABLE ROW LEVEL SECURITY;",
            )),
        );
        let read = rules.read_rule(
            &deployment::callers(),
            drafts,
            &["\"id\""],
            &deployment::reading("alice", &[]),
        );
        assert_eq!(read.unwrap(), None);
    }
}
