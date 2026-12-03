//! Asking whether a membership term can be served, and by which table's rows.
//!
//! One filter has two executors: the SQL it was written as, which the snapshot
//! runs, and the records compiled here, which answer per changed row. A filter
//! they answer differently is worse than one that is refused, so this refuses
//! whatever `rlsish` and the deployment do not describe in full rather than
//! serving half of it.
//!
//! Switched by the `membership-term` feature. The bounded form itself is
//! recognised in every build, both wasm targets included.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use rlsish::{Request, Rule};
use sql_traits::prelude::{ColumnLike, DatabaseLike, TableLike};
use sql_traits::structs::{ComparisonOperands, Deployment, SettingComparison};
use sqlparser::ast::{Expr, Value};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::access_rules::AccessRules;
use crate::term::{CompiledTerm, TermCaller, TermMovement, TermPlan};
use crate::{catalog_helpers, RegisterError, TableId};

/// What the access rules say about one term, columns named by their stored
/// spelling.
#[derive(Debug, PartialEq, Eq)]
pub enum TermShape {
    /// The filtered row's `column` compared with the caller directly.
    Caller { column: String, caller: TermCaller },
    /// A membership subquery over `member_table`.
    Membership {
        /// The member table, by the id of the database describing it.
        member_table: TableId,
        /// Each compared column of the filtered table beside the member
        /// column it equals, in written order.
        pairs: Vec<(String, String)>,
        /// The member column compared with the caller.
        subject: String,
        caller: TermCaller,
    },
}

/// Describe `expr` on `table` for a subscriber reading under `request`, or
/// as the deployment's login role without one.
///
/// # Errors
///
/// [`RegisterError::MembershipTermRefused`] when `rlsish` refuses the
/// membership subquery, the filter compares no single column with the
/// caller or a set of subjects the deployment declares, or the member rows
/// are filtered by more than that comparison once `request` settles what
/// reads only the session.
pub fn describe<DB: DatabaseLike>(
    database: &DB,
    deployment: &Deployment,
    table: &DB::Table,
    expr: &Expr,
    request: Option<&Request>,
) -> Result<TermShape, RegisterError> {
    let role = request.map_or_else(|| deployment.login_role(), |request| request.role.as_str());
    let refused = |error: rlsish::Error| {
        RegisterError::MembershipTermRefused(format!("{error}, reading as role {role}"))
    };
    if crate::compiler::sql_shape::is_caller_comparison(expr) {
        let acting = database
            .role(role)
            .ok_or_else(|| refused(rlsish::Error::UndeclaredRole(role.into())))?;
        let comparison = table
            .setting_comparison(database, deployment, acting, expr)
            .map_err(|error| refused(error.into()))?
            .ok_or_else(|| {
                RegisterError::MembershipTermRefused(
                    "this comparison reads neither the caller nor a set of subjects the \
                     deployment declares"
                        .to_string(),
                )
            })?;
        let (column, caller) = subject(&comparison)?;
        return Ok(TermShape::Caller { column, caller });
    }
    let term = rlsish::term(database, table, expr, role).map_err(refused)?;
    let comparisons = term.comparisons(database, deployment).map_err(refused)?;
    let comparison = match comparisons.as_slice() {
        [comparison] => comparison,
        [] => {
            return Err(RegisterError::MembershipTermRefused(
                "the membership subquery compares no member column with the caller or a set of \
                 subjects the deployment declares, so the caller decides none of the rows it \
                 admits"
                    .to_string(),
            ));
        }
        _ => {
            return Err(RegisterError::MembershipTermRefused(format!(
                "the membership subquery compares {} member columns with the caller or a set \
                 of subjects the deployment declares, and SubQL serves exactly one",
                comparisons.len()
            )));
        }
    };
    let (subject, caller) = subject(comparison)?;
    let member = term.member().table(database).ok_or_else(|| {
        refused(rlsish::Error::UnresolvedRelation(
            term.member().name().to_string(),
        ))
    })?;
    if let Some(relevance) = term.member().relevance() {
        let acting = database
            .role(role)
            .ok_or_else(|| refused(rlsish::Error::UndeclaredRole(role.into())))?;
        member_rows_unfiltered(database, deployment, member, acting, relevance, request).map_err(
            |what| {
                RegisterError::MembershipTermRefused(format!(
                    "{what}, reading as role {role}. SubQL moves a membership by the member rows \
                     the comparison with the caller names, so any other filter on those rows \
                     would let the snapshot and the change path answer differently"
                ))
            },
        )?;
    }
    if core::ptr::eq(member, table) {
        return Err(RegisterError::MembershipTermRefused(
            "the membership subquery reads the table it filters, so one change would move both \
             a member and a row the membership admits"
                .to_string(),
        ));
    }
    let member_table = database
        .table_id(member)
        .and_then(|id| TableId::try_from(id).ok())
        .ok_or_else(|| {
            RegisterError::MembershipTermRefused(
                "the membership subquery reads a table the catalog does not number".to_string(),
            )
        })?;
    Ok(TermShape::Membership {
        member_table,
        pairs: term.pairs().to_vec(),
        subject,
        caller,
    })
}

/// Whether the member rows `relevance` admits are exactly those its one
/// comparison with the caller or a set of subjects names, once `request`
/// settles each clause reading only the session, and what else filters
/// them when not.
fn member_rows_unfiltered<DB: DatabaseLike>(
    database: &DB,
    deployment: &Deployment,
    member: &DB::Table,
    role: &DB::Role,
    relevance: &str,
    request: Option<&Request>,
) -> Result<(), String> {
    let parsed = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(relevance)
        .and_then(|mut parser| parser.parse_expr())
        .map_err(|error| format!("the member read `{relevance}` does not parse ({error})"))?;
    let unsettled = Rule::Condition(Box::new(parsed));
    let settled = match request {
        Some(request) => unsettled
            .settled(database, deployment, member, request)
            .map_err(|error| {
                format!("the member read `{relevance}` cannot be settled ({error})")
            })?,
        None => unsettled,
    };
    let condition = match settled {
        Rule::Exempt => return Ok(()),
        Rule::Raised(state) => {
            return Err(format!("the member read raises SQLSTATE {state}"));
        }
        Rule::Condition(condition) => condition,
    };
    let mut conjuncts = Vec::new();
    crate::compiler::sql_shape::conjuncts_of(&condition, &mut conjuncts);
    for conjunct in conjuncts {
        match conjunct {
            Expr::Value(value) if value.value == Value::Boolean(true) => {}
            Expr::Value(value) if value.value == Value::Boolean(false) => {
                return Err(String::from(
                    "the member table's policies admit no member row for this request",
                ));
            }
            _ => {
                let compared = member
                    .setting_comparison(database, deployment, role, conjunct)
                    .map_err(|error| format!("`{conjunct}` cannot be read ({error})"))?
                    .is_some_and(|comparison| {
                        matches!(
                            comparison.operands(),
                            ComparisonOperands::Caller { .. } | ComparisonOperands::Set { .. }
                        )
                    });
                if !compared {
                    return Err(match request {
                        Some(_) => format!(
                            "the member rows are also filtered by `{conjunct}`, which this \
                             request does not settle"
                        ),
                        None => format!(
                            "the member rows are also filtered by `{conjunct}`, and this \
                             subscription states no request to settle it"
                        ),
                    });
                }
            }
        }
    }
    Ok(())
}

/// The column `comparison` compares and which of the caller's values it reads.
fn subject<DB: DatabaseLike>(
    comparison: &SettingComparison<'_, DB>,
) -> Result<(String, TermCaller), RegisterError> {
    let setting = comparison.setting().name();
    if let Some(normalization) = comparison.normalization() {
        return Err(RegisterError::MembershipTermRefused(format!(
            "the filter compares `{normalization}` of `{setting}`, and SubQL matches the value \
             the request states as it is"
        )));
    }
    match comparison.operands() {
        ComparisonOperands::Caller { column, .. } => Ok((
            column.stored_column_name().into_owned(),
            TermCaller::Identity,
        )),
        ComparisonOperands::Set { column, .. } => Ok((
            column.stored_column_name().into_owned(),
            TermCaller::Subjects,
        )),
        _ => Err(RegisterError::MembershipTermRefused(format!(
            "the filter compares with `{setting}`, which the deployment declares as neither the \
             caller nor a set of subjects"
        ))),
    }
}

/// Settle whether `term` on `table` can be served for a subscriber reading
/// under `request`, and how its subscriber set moves.
///
/// # Errors
///
/// [`RegisterError::MembershipTermRefused`] when the rules do not describe the
/// term, or describe it reading something a changed row cannot answer.
pub fn plan_term<B: crate::backend::Backend, DB: DatabaseLike>(
    term: &CompiledTerm,
    table: TableId,
    database: &DB,
    rules: &AccessRules<'_, DB>,
    deployment: &Deployment,
    request: Option<&Request>,
) -> Result<TermPlan, RegisterError> {
    match rules.describe_term(deployment, table, &term.expr, request)? {
        TermShape::Caller { column, caller } => {
            if catalog_helpers::stored_column_id::<B, _>(database, table, &column)
                != Some(term.columns[0])
            {
                return Err(RegisterError::MembershipTermRefused(format!(
                    "the caller is compared with `{column}`, which is not the column this \
                     filter compares"
                )));
            }
            Ok(TermPlan {
                slot: term.slot,
                columns: term.columns.clone(),
                caller,
                moved_by: None,
            })
        }
        TermShape::Membership {
            member_table,
            pairs,
            subject,
            caller,
        } => {
            let movement =
                movement::<B, DB>(term, table, database, member_table, &pairs, &subject)?;
            // Each value the term compares has to be the value the membership
            // row keys its object on at the same position, or the lookup
            // stores under one key and reads under another.
            for (compared_column, member_key) in term.columns.iter().zip(&movement.member_keys) {
                let compared =
                    catalog_helpers::column_scalar_kind::<B, DB>(database, table, *compared_column);
                let keyed = catalog_helpers::column_scalar_kind::<B, DB>(
                    database,
                    movement.member_table,
                    *member_key,
                );
                if compared != keyed {
                    return Err(RegisterError::MembershipTermRefused(format!(
                        "a column this filter compares and the column the relationship is keyed \
                         on hold different kinds of value ({compared:?} against {keyed:?}), so a \
                         row's value could never be found in the set the relationship admits"
                    )));
                }
            }
            Ok(TermPlan {
                slot: term.slot,
                columns: term.columns.clone(),
                caller,
                moved_by: Some(movement),
            })
        }
    }
}

/// The member table's columns `pairs` key the term on, aligned with the
/// term's compared columns, and the column naming the subscriber.
fn movement<B: crate::backend::Backend, DB: DatabaseLike>(
    term: &CompiledTerm,
    table: TableId,
    database: &DB,
    member_table: TableId,
    pairs: &[(String, String)],
    subject: &str,
) -> Result<TermMovement, RegisterError> {
    let refuse = |what: &str| {
        RegisterError::MembershipTermRefused(format!(
            "the membership subquery {what}, so a changed membership row could not be matched \
             against what this filter compares"
        ))
    };
    if pairs.len() != term.columns.len() {
        return Err(refuse(
            "pairs a different number of columns than this filter compares",
        ));
    }
    let member_keys = term
        .columns
        .iter()
        .zip(pairs)
        .map(|(&compared, (outer, member))| {
            (catalog_helpers::stored_column_id::<B, _>(database, table, outer) == Some(compared))
                .then(|| catalog_helpers::stored_column_id::<B, _>(database, member_table, member))
                .flatten()
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| refuse("pairs its columns differently than the filter compares them"))?;
    let member_subject = catalog_helpers::stored_column_id::<B, _>(database, member_table, subject)
        .ok_or_else(|| refuse("names the subscriber by a column the catalog does not hold"))?;
    if let Expr::Exists { subquery, .. } = &term.expr {
        let parts =
            crate::compiler::sql_shape::membership_exists_parts::<B, DB>(subquery, table, database)
                .map_err(|_| refuse("lost the shape SubQL recognized"))?;
        if parts.member_table != member_table
            || !parts
                .pairs
                .iter()
                .map(|pair| (pair.outer, pair.inner))
                .eq(term
                    .columns
                    .iter()
                    .copied()
                    .zip(member_keys.iter().copied()))
        {
            return Err(refuse(
                "reads different columns than the ones SubQL compiled",
            ));
        }
    }
    Ok(TermMovement {
        member_table,
        member_keys,
        member_subject,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use alloc::format;
    use alloc::vec;

    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    use super::{describe, TermShape};
    use crate::backend::Postgres;
    use crate::term::TermCaller;
    use crate::testing::deployment;
    use crate::{catalog_helpers, RegisterError};

    const DDL: &str = "CREATE TABLE project_members(project_id INTEGER, user_id TEXT, \
                       PRIMARY KEY(project_id, user_id));
         CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER);";

    fn described(database: &ParserDB, filter: &str) -> Result<TermShape, RegisterError> {
        let notes = catalog_helpers::table_id::<Postgres, _>(database, "notes").unwrap();
        let expr = Parser::new(&PostgreSqlDialect {})
            .try_with_sql(filter)
            .unwrap()
            .parse_expr()
            .unwrap();
        describe(
            database,
            &deployment::with_settings([deployment::scalar("app.tenant")]),
            catalog_helpers::lookup_table(database, notes).unwrap(),
            &expr,
            None,
        )
    }

    /// A scalar setting names no subscriber, so a term comparing one is refused
    /// where the same term comparing the caller is served.
    #[test]
    fn only_the_caller_or_a_set_of_subjects_names_the_subscriber() {
        let database = deployment::db(DDL);
        let members =
            catalog_helpers::table_id::<Postgres, _>(&database, "project_members").unwrap();
        let membership = |setting: &str| {
            described(
                &database,
                &format!(
                    "project_id IN (SELECT project_id FROM project_members \
                     WHERE user_id = current_setting('{setting}', true))"
                ),
            )
        };
        assert_eq!(
            membership("app.user_id").unwrap(),
            TermShape::Membership {
                member_table: members,
                pairs: vec![("project_id".into(), "project_id".into())],
                subject: "user_id".into(),
                caller: TermCaller::Identity,
            }
        );
        assert!(matches!(
            membership("app.tenant"),
            Err(RegisterError::MembershipTermRefused(_))
        ));
        assert_eq!(
            described(&database, "owner = current_setting('app.user_id', true)").unwrap(),
            TermShape::Caller {
                column: "owner".into(),
                caller: TermCaller::Identity,
            }
        );
        assert!(matches!(
            described(&database, "owner = current_setting('app.tenant', true)"),
            Err(RegisterError::MembershipTermRefused(_))
        ));
    }
}
