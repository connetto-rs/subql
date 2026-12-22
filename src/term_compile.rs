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

use pg_diesel::{model_metadata::PgTable, models::PgRole, PgDieselDatabase};
use rlsish::{Request, Rule};
use sql_traits::prelude::{ColumnLike, DatabaseLike, TableLike};
use sql_traits::structs::{ComparisonOperands, Deployment, SettingComparison};
use sqlparser::ast::{Expr, Value};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::access_rules::AccessRules;
use crate::backend::{PgVersion, Postgres};
use crate::term::{
    CompiledTerm, TermCaller, TermMovement, TermPlan, TermRestatement, TermSubjectColumn,
};
use crate::{catalog_helpers, RegisterError, TableId};

/// What the access rules say about one term, columns named by their stored
/// spelling.
#[derive(Debug, PartialEq, Eq)]
pub enum TermShape {
    /// The filtered row's `columns` compared with the caller directly, in the
    /// order the caller states each subject's values.
    Caller {
        columns: Vec<String>,
        caller: TermCaller,
    },
    /// A membership subquery over `member_table`.
    Membership {
        /// The member table, by the id of the database describing it.
        member_table: TableId,
        /// Each compared column of the filtered table beside the member
        /// column it equals, in written order.
        pairs: Vec<(String, String)>,
        /// The member columns compared with the caller, in the order the
        /// caller states each subject's values.
        subjects: Vec<String>,
        caller: TermCaller,
        /// The other tables the member policies read, empty when the member
        /// row and the session decide alone.
        dependencies: Vec<TableId>,
        /// Whether the member policies may read the clock.
        reads_clock: bool,
    },
}

/// Describe `expr` on `table` for a subscriber reading under `request`, or
/// as the deployment's login role without one.
///
/// # Errors
///
/// [`RegisterError::MembershipTermRefused`] when `rlsish` refuses the
/// membership subquery, the filter compares no column with the caller, a set
/// of subjects or a set of rows the deployment declares, the member policies
/// read a table the catalog does not number, or, when they read no other
/// table, the member rows are filtered by more than that comparison once
/// `request` settles what reads only the session.
pub fn describe(
    database: &PgDieselDatabase,
    deployment: &Deployment,
    table: &PgTable,
    expr: &Expr,
    request: Option<&Request>,
) -> Result<TermShape, RegisterError> {
    let role = request.map_or_else(|| deployment.login_role(), |request| request.role.as_str());
    let refused = |error: rlsish::Error| {
        RegisterError::MembershipTermRefused(format!("{error}, reading as role {role}"))
    };
    if sql_predicate_vm::compile::shape::is_caller_comparison(expr) {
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
        let (columns, caller) = subject(&comparison)?;
        return Ok(TermShape::Caller { columns, caller });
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
    let (subjects, caller) = subject(comparison)?;
    let member = term.member().table(database).ok_or_else(|| {
        refused(rlsish::Error::UnresolvedRelation(
            term.member().name().to_string(),
        ))
    })?;
    let dependencies = dependency_tables(database, term.dependencies())?;
    let reads_clock = term.reads_clock();
    // A restated term's seed read runs under the member policies, which may then filter further.
    if let (true, false, Some(relevance)) = (
        dependencies.is_empty(),
        reads_clock,
        term.member().relevance(),
    ) {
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
        subjects,
        caller,
        dependencies,
        reads_clock,
    })
}

/// The ids of the tables `reads` name, each once, in the order first read.
fn dependency_tables(
    database: &PgDieselDatabase,
    reads: &[rlsish::Read],
) -> Result<Vec<TableId>, RegisterError> {
    let mut tables = Vec::new();
    for read in reads {
        let id = read
            .table(database)
            .and_then(|table| database.table_id(table))
            .and_then(|id| TableId::try_from(id).ok())
            .ok_or_else(|| {
                RegisterError::MembershipTermRefused(format!(
                    "the member table's policies read `{}`, a table the catalog does not number, \
                     so no change to it would reach SubQL",
                    read.name()
                ))
            })?;
        if !tables.contains(&id) {
            tables.push(id);
        }
    }
    Ok(tables)
}

/// Whether the member rows `relevance` admits are exactly those its one
/// comparison with the caller or a set of subjects names, once `request`
/// settles each clause reading only the session, and what else filters
/// them when not.
fn member_rows_unfiltered(
    database: &PgDieselDatabase,
    deployment: &Deployment,
    member: &PgTable,
    role: &PgRole,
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
    sql_predicate_vm::compile::shape::conjuncts_of(&condition, &mut conjuncts);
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
                            ComparisonOperands::Caller { .. }
                                | ComparisonOperands::Set { .. }
                                | ComparisonOperands::RowSet { .. }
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

/// The columns `comparison` compares, in the order the caller states each
/// subject's values, and which of the caller's values it reads.
fn subject(
    comparison: &SettingComparison<'_, PgDieselDatabase>,
) -> Result<(Vec<String>, TermCaller), RegisterError> {
    let setting = comparison.setting().name();
    if let Some(normalization) = comparison.normalization() {
        return Err(RegisterError::MembershipTermRefused(format!(
            "the filter compares `{normalization}` of `{setting}`, and SubQL matches the value \
             the request states as it is"
        )));
    }
    match comparison.operands() {
        ComparisonOperands::Caller { column, .. } => Ok((
            vec![column.stored_column_name().into_owned()],
            TermCaller::Identity,
        )),
        ComparisonOperands::Set { column, .. } => Ok((
            vec![column.stored_column_name().into_owned()],
            TermCaller::Subjects,
        )),
        ComparisonOperands::RowSet { columns } => Ok((
            columns
                .iter()
                .map(|(column, _)| column.stored_column_name().into_owned())
                .collect(),
            TermCaller::Rows,
        )),
        _ => Err(RegisterError::MembershipTermRefused(format!(
            "the filter compares with `{setting}`, which the deployment declares as neither the \
             caller, a set of subjects nor a set of rows"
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
pub fn plan_term<V: PgVersion + 'static>(
    term: &CompiledTerm,
    table: TableId,
    database: &PgDieselDatabase,
    rules: &AccessRules<'_>,
    deployment: &Deployment,
    request: Option<&Request>,
    dialect: &dyn sqlparser::dialect::Dialect,
) -> Result<TermPlan, RegisterError> {
    match rules.describe_term(deployment, table, &term.expr, request)? {
        TermShape::Caller { columns, caller } => {
            let subjects = columns
                .iter()
                .map(|column| TermSubjectColumn::named::<V>(database, table, column))
                .collect::<Option<Vec<_>>>();
            let (stated, caller_columns) = subjects
                .filter(|subjects| subjects.len() == term.columns.len())
                .and_then(|subjects| {
                    // A column written twice is compared with two fields, so each takes its own.
                    let mut taken = vec![false; subjects.len()];
                    term.columns
                        .iter()
                        .map(|compared| {
                            let position = subjects.iter().enumerate().position(
                                |(position, (subject, _))| !taken[position] && subject == compared,
                            )?;
                            taken[position] = true;
                            Some(position)
                        })
                        .collect::<Option<Vec<_>>>()
                        .map(|stated| {
                            let named = subjects.into_iter().map(|(_, column)| column);
                            (stated, named.collect())
                        })
                })
                .ok_or_else(|| {
                    let named: Vec<String> =
                        columns.iter().map(|column| format!("`{column}`")).collect();
                    RegisterError::MembershipTermRefused(format!(
                        "the caller is compared with {}, which is not what this filter compares",
                        named.join(", ")
                    ))
                })?;
            Ok(TermPlan {
                slot: term.slot,
                columns: term.columns.clone(),
                caller,
                stated,
                caller_columns,
                moved_by: None,
            })
        }
        TermShape::Membership {
            member_table,
            pairs,
            subjects,
            caller,
            dependencies,
            reads_clock,
        } => {
            let mut movement =
                movement::<V>(term, table, database, member_table, &pairs, &subjects)?;
            if !dependencies.is_empty() || reads_clock {
                let subjects: Vec<&str> = subjects.iter().map(String::as_str).collect();
                movement.restated = Some(TermRestatement {
                    dependencies,
                    reads_clock,
                    seed_sql: crate::term::seed_sql::<V>(
                        term, table, database, &subjects, dialect,
                    )?,
                });
            }
            // Each value the term compares has to be the value the membership
            // row keys its object on at the same position, or the lookup
            // stores under one key and reads under another.
            for (compared_column, member_key) in term.columns.iter().zip(&movement.member_keys) {
                let compared = catalog_helpers::column_scalar_kind::<Postgres<V>>(
                    database,
                    table,
                    *compared_column,
                );
                let keyed = catalog_helpers::column_scalar_kind::<Postgres<V>>(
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
                stated: Vec::new(),
                caller_columns: Vec::new(),
                moved_by: Some(movement),
            })
        }
    }
}

/// The member table's columns `pairs` key the term on, aligned with the
/// term's compared columns, and the columns naming the subscriber.
fn movement<V: PgVersion + 'static>(
    term: &CompiledTerm,
    table: TableId,
    database: &PgDieselDatabase,
    member_table: TableId,
    pairs: &[(String, String)],
    subjects: &[String],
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
            (catalog_helpers::stored_column_id::<V>(database, table, outer) == Some(compared))
                .then(|| catalog_helpers::stored_column_id::<V>(database, member_table, member))
                .flatten()
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| refuse("pairs its columns differently than the filter compares them"))?;
    let member_subjects = subjects
        .iter()
        .map(|subject| catalog_helpers::stored_column_id::<V>(database, member_table, subject))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| refuse("names the subscriber by a column the catalog does not hold"))?;
    if let Expr::Exists { subquery, .. } = &term.expr {
        let parts = crate::compiler::sql_shape::membership_exists_parts::<Postgres<V>>(
            subquery, table, database,
        )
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
        member_subjects,
        restated: None,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;

    use crate::PgDieselDatabase;
    use rlsish::Request;
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    use super::TermShape;
    use crate::access_rules::AccessRules;
    use crate::backend::{Pg18, Postgres};
    use crate::term::TermCaller;
    use crate::testing::deployment;
    use crate::{catalog_helpers, RegisterError};

    const DDL: &str = "CREATE TABLE project_members(project_id INTEGER, user_id TEXT, \
                       PRIMARY KEY(project_id, user_id));
         CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER);";

    const MEMBERSHIP: &str = "project_id IN (SELECT project_id FROM project_members \
                              WHERE user_id = current_setting('app.user_id', true))";

    /// The fixture with the member rows the deployment role reads filtered by
    /// `policy`.
    fn guarded(policy: &str) -> PgDieselDatabase {
        crate::testdb::deployment_database(&format!(
            "CREATE TABLE project_members(project_id INTEGER, user_id TEXT, reviewer TEXT, \
             PRIMARY KEY(project_id, user_id));
             ALTER TABLE project_members ENABLE ROW LEVEL SECURITY;
             CREATE POLICY members_read ON project_members FOR SELECT USING ({policy});
             CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT, project_id INTEGER);"
        ))
    }

    /// `role` reading as alice in tenant `tenant`.
    fn request(role: &str, tenant: &str) -> Request {
        Request {
            role: role.into(),
            settings: BTreeMap::from([
                ("app.user_id".into(), "alice".into()),
                ("app.tenant".into(), tenant.into()),
            ]),
        }
    }

    fn expression(filter: &str) -> sqlparser::ast::Expr {
        Parser::new(&PostgreSqlDialect {})
            .try_with_sql(filter)
            .unwrap()
            .parse_expr()
            .unwrap()
    }

    fn described(
        database: &PgDieselDatabase,
        filter: &str,
        request: Option<&Request>,
    ) -> Result<TermShape, RegisterError> {
        let notes = catalog_helpers::table_id::<Postgres>(database, "notes").unwrap();
        let expr = expression(filter);
        AccessRules::Served(database).describe_term(
            &deployment::with_settings([deployment::scalar("app.tenant")]),
            notes,
            &expr,
            request,
        )
    }

    /// Why `filter` is refused, or a panic naming what happened instead.
    fn refusal(database: &PgDieselDatabase, filter: &str, request: Option<&Request>) -> String {
        match described(database, filter, request) {
            Err(RegisterError::MembershipTermRefused(reason)) => reason,
            other => panic!("expected a term refusal, got {other:?}"),
        }
    }

    /// A scalar setting names no subscriber, so a term comparing one is refused
    /// where the same term comparing the caller is served.
    #[test]
    fn only_the_caller_or_a_set_of_subjects_names_the_subscriber() {
        let database = crate::testdb::deployment_database(DDL);
        let members = catalog_helpers::table_id::<Postgres>(&database, "project_members").unwrap();
        let membership = |setting: &str| {
            described(
                &database,
                &format!(
                    "project_id IN (SELECT project_id FROM project_members \
                     WHERE user_id = current_setting('{setting}', true))"
                ),
                None,
            )
        };
        assert_eq!(
            membership("app.user_id").unwrap(),
            TermShape::Membership {
                member_table: members,
                pairs: vec![("project_id".into(), "project_id".into())],
                subjects: vec!["user_id".into()],
                caller: TermCaller::Identity,
                dependencies: Vec::new(),
                reads_clock: false,
            }
        );
        assert!(matches!(
            membership("app.tenant"),
            Err(RegisterError::MembershipTermRefused(_))
        ));
        assert_eq!(
            described(
                &database,
                "owner = current_setting('app.user_id', true)",
                None
            )
            .unwrap(),
            TermShape::Caller {
                columns: vec!["owner".into()],
                caller: TermCaller::Identity,
            }
        );
        assert!(matches!(
            described(
                &database,
                "owner = current_setting('app.tenant', true)",
                None
            ),
            Err(RegisterError::MembershipTermRefused(_))
        ));
        for filter in [
            "owner = lower(current_setting('app.user_id', true))",
            "project_id IN (SELECT project_id FROM project_members WHERE user_id = lower(current_setting('app.user_id', true)))",
        ] {
            assert!(matches!(
                described(&database, filter, None),
                Err(RegisterError::MembershipTermRefused(_))
            ), "{filter}");
        }
        let multiple = guarded("true");
        assert!(matches!(
            described(
                &multiple,
                "project_id IN (SELECT project_id FROM project_members WHERE user_id = current_setting('app.user_id', true) AND reviewer = current_setting('app.user_id', true))",
                None,
            ),
            Err(RegisterError::MembershipTermRefused(_))
        ));
    }

    /// A member policy reading a setting besides the caller's filters the
    /// member rows until a request settles that read, and the settled value
    /// either drops the clause or admits no member row.
    #[test]
    fn member_rows_are_served_once_the_request_settles_every_other_filter() {
        let database = guarded(
            "user_id = current_setting('app.user_id', true) \
             AND current_setting('app.tenant', true) = 'acme'",
        );
        let unsettled = refusal(&database, MEMBERSHIP, None);
        assert!(
            unsettled.contains("states no request to settle it"),
            "{unsettled}"
        );
        assert!(matches!(
            described(
                &database,
                MEMBERSHIP,
                Some(&request(deployment::ROLE, "acme"))
            ),
            Ok(TermShape::Membership { .. })
        ));
        let elsewhere = refusal(
            &database,
            MEMBERSHIP,
            Some(&request(deployment::ROLE, "globex")),
        );
        assert!(elsewhere.contains("admit no member row"), "{elsewhere}");
        assert!(matches!(
            described(&database, MEMBERSHIP, Some(&request("undeclared", "acme"))),
            Err(RegisterError::MembershipTermRefused(_))
        ));
    }

    /// A term whose expression is not the bare `IN (SELECT ...)` or `EXISTS`
    /// the seed read is built from is refused rather than seeded with nothing.
    #[test]
    fn a_term_whose_seed_read_cannot_be_named_is_refused() {
        let nested = format!("({MEMBERSHIP})");
        for (database, restated) in [
            (crate::testdb::deployment_database(DDL), false),
            (
                guarded("user_id = current_setting('app.user_id', true) AND now() IS NOT NULL"),
                true,
            ),
        ] {
            let notes = catalog_helpers::table_id::<Postgres>(&database, "notes").unwrap();
            let term = crate::term::CompiledTerm {
                slot: 0,
                columns: vec![catalog_helpers::stored_column_id::<Pg18>(
                    &database,
                    notes,
                    "project_id",
                )
                .unwrap()],
                expr: expression(&nested),
            };
            let planned = super::plan_term::<Pg18>(
                &term,
                notes,
                &database,
                &AccessRules::Served(&database),
                &deployment::callers(),
                None,
                &PostgreSqlDialect {},
            );
            let described = planned.and_then(|plan| {
                assert_eq!(plan.moved_by.as_ref().unwrap().restated.is_some(), restated);
                crate::term::TermDescription::resolve::<Pg18>(
                    &plan,
                    &term,
                    notes,
                    &database,
                    &PostgreSqlDialect {},
                )
            });
            let reason = described
                .expect_err("the seed read cannot be named")
                .to_string();
            assert!(
                reason.contains("cannot say which read seeds it"),
                "restated {restated}: {reason}"
            );
        }
    }

    /// A term the compiler lifted over other columns than the rules describe is
    /// refused, since its records would answer for rows the rules do not admit.
    #[test]
    fn a_term_compiled_over_other_columns_than_the_rules_describe_is_refused() {
        let database = crate::testdb::deployment_database(DDL);
        let notes = catalog_helpers::table_id::<Postgres>(&database, "notes").unwrap();
        let planned = |filter: &str, columns: &[&str]| {
            let term = crate::term::CompiledTerm {
                slot: 0,
                columns: columns
                    .iter()
                    .map(|name| {
                        catalog_helpers::stored_column_id::<Pg18>(&database, notes, name).unwrap()
                    })
                    .collect(),
                expr: expression(filter),
            };
            super::plan_term::<Pg18>(
                &term,
                notes,
                &database,
                &AccessRules::Served(&database),
                &deployment::callers(),
                None,
                &PostgreSqlDialect {},
            )
            .map_or_else(|error| error.to_string(), |_| String::new())
        };
        let caller = "owner = current_setting('app.user_id', true)";
        assert_eq!(planned(caller, &["owner"]), "");
        let reason = planned(caller, &["project_id"]);
        assert!(
            reason.starts_with(
                "Membership term refused: the caller is compared with `owner`, which is not what \
                 this filter compares"
            ),
            "{reason}"
        );
        assert_eq!(planned(MEMBERSHIP, &["project_id"]), "");
        for (columns, refused) in [
            (&["id"][..], "pairs its columns differently"),
            (
                &["project_id", "id"][..],
                "pairs a different number of columns",
            ),
        ] {
            let reason = planned(MEMBERSHIP, columns);
            assert!(
                reason.starts_with("Membership term refused: ") && reason.contains(refused),
                "{columns:?}: {reason}"
            );
        }
    }
}
