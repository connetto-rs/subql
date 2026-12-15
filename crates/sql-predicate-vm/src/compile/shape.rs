//! The statement and membership shapes the compiler accepts.
//!
//! A membership term's inner query is bounded by the same single-table rule
//! a caller applies to its own statement, so the rule is stated once here.

use crate::{catalog, CompileError};
use alloc::string::ToString;
use alloc::vec::Vec;
use sql_traits::{
    prelude::DatabaseLike, structs::TargetName, utils::identifier_resolution::identifiers_match,
};
use sqlparser::ast::{
    BinaryOperator, CastKind, Distinct, Expr, Fetch, ForClause, FormatClause, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, InTarget, LimitClause, LockClause,
    ObjectName, PipeOperator, Query, Select, SelectItem, SelectModifiers, SetExpr, Setting,
    TableFactor, With,
};

/// Whether a `GROUP BY` is a served shape where the clause gate is applied.
///
/// A parameter rather than a default, so a new call site has to say which it
/// is. Letting one inherit the permissive answer is how a grouping reaches
/// code that ignores it, which answers a different query than the caller
/// wrote and is the failure this whole gate exists to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grouping {
    /// The outer statement, whose caller decides whether this particular
    /// grouping is one it can maintain.
    Served,
    /// Everywhere else. A membership subquery matches its inner query value by
    /// value and a keyed capture asks about one changed row, and a grouping
    /// invalidates both without failing.
    Refused,
}

/// Maximum expression nesting depth to prevent stack overflow from fuzzer-crafted SQL.
pub const MAX_EXPR_DEPTH: usize = 128;

/// The refusal for `UNION`, `INTERSECT`, and `EXCEPT`, one statement shape no
/// re-execution tier can serve.
pub const SET_OPERATIONS_NOT_SUPPORTED: &str =
    "Set operations (UNION, INTERSECT, EXCEPT) not supported - SubQL is for single-table CDC event filtering. \
     For queries combining multiple result sets, run this as a regular SQL query in your database.";

/// The one `SELECT` a query reduces to, with the table it reads.
///
/// This is SubQL's statement-shape rule: one table, and of the statement only
/// the projection, that table, and the WHERE clause. A subscription is the
/// rows of one table that satisfy one filter, delivered as they change, so
/// every other clause asks a question no single change event can answer, and
/// answering the reduced query instead is silent wrongness. Refusing is also
/// what routes a statement upward: the re-execution wrapper triggers on
/// [`CompileError::UnsupportedSql`], so a clause accepted here is a clause no
/// tier above can serve.
///
/// The gate takes the parts it inspects, the statement's `body` and
/// [`QueryClauses`], rather than the whole [`Query`], so a caller can match
/// `body` once and read the clauses through borrows that stay disjoint from
/// the match's own.
///
/// Stated once and applied both to the subscription statement and to the inner
/// query of a membership subquery, so the two cannot drift apart.
pub fn single_table_select<'s>(
    body: &'s SetExpr,
    clauses: &QueryClauses,
    grouping: Grouping,
) -> Result<(&'s Select, &'s ObjectName), CompileError> {
    let SetExpr::Select(select) = body else {
        return Err(CompileError::UnsupportedSql(
            SET_OPERATIONS_NOT_SUPPORTED.to_string(),
        ));
    };
    let name = single_table_name(clauses, select, grouping)?;
    Ok((select, name))
}

/// The one table `select` reads after the clause gate, the shared validation
/// of the served and keyed tiers.
pub fn single_table_name<'s>(
    clauses: &QueryClauses,
    select: &'s Select,
    grouping: Grouping,
) -> Result<&'s ObjectName, CompileError> {
    if select.from.len() != 1 {
        return Err(CompileError::UnsupportedSql(
            "Exactly one table required (no joins)".to_string(),
        ));
    }

    if !select.from[0].joins.is_empty() {
        return Err(CompileError::UnsupportedSql(
            "JOINs not supported - SubQL is for single-table CDC event filtering. \
             For multi-table queries, run this as a regular SQL query in your database."
                .to_string(),
        ));
    }

    let TableFactor::Table { name, .. } = &select.from[0].relation else {
        return Err(CompileError::UnsupportedSql(
            "Subqueries and derived tables not supported - SubQL is for single-table WHERE clauses. \
             Run this as a regular SQL query in your database."
                .to_string(),
        ));
    };

    check_served_clauses(clauses, select, grouping)?;

    Ok(name)
}

/// The clauses of a `Query` the served-shape gate looks at, everything but
/// `body` and `order_by`.
///
/// Held by field borrows so the gate runs while a caller holds the statement's
/// `Select` mutably, where a whole-`Query` shared borrow could not.
pub struct QueryClauses<'q> {
    pub with: &'q Option<With>,
    pub limit_clause: &'q Option<LimitClause>,
    pub fetch: &'q Option<Fetch>,
    pub locks: &'q Vec<LockClause>,
    pub for_clause: &'q Option<ForClause>,
    pub settings: &'q Option<Vec<Setting>>,
    pub format_clause: &'q Option<FormatClause>,
    pub pipe_operators: &'q Vec<PipeOperator>,
}

impl<'q> QueryClauses<'q> {
    /// The gate's clauses of `query`, destructured exhaustively, no `..`, so a
    /// clause sqlparser learns to parse arrives as a compile error.
    #[must_use]
    pub const fn of(query: &'q Query) -> Self {
        let Query {
            with,
            // Reduced to `select` by the caller.
            body: _,
            // Served, not gated: `ORDER BY` changes arrival order, never membership.
            order_by: _,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = query;
        Self {
            with,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        }
    }
}

/// Refuse every clause outside the projection, the table, and the WHERE clause.
fn check_served_clauses(
    clauses: &QueryClauses,
    select: &Select,
    grouping: Grouping,
) -> Result<(), CompileError> {
    let Select {
        // Span of the `SELECT` keyword, not a clause.
        select_token: _,
        optimizer_hints,
        distinct,
        select_modifiers,
        top,
        // Only meaningful alongside `top`, refused below.
        top_before_distinct: _,
        projection: _,
        exclude,
        into,
        // Reduced to the one table by the caller.
        from: _,
        lateral_views,
        prewhere,
        selection: _,
        connect_by,
        group_by,
        cluster_by,
        distribute_by,
        sort_by,
        having,
        named_window,
        qualify,
        // Only meaningful alongside `named_window` and `qualify`, both refused below.
        window_before_qualify: _,
        value_table_mode,
        // `FROM t SELECT *` spells the same query as `SELECT * FROM t`.
        flavor: _,
    } = select;

    // A `GROUP BY` is a served shape only where a grouped fold can be built
    // from it, which is the outer statement of a subscription. There
    // `extract_projection` decides, refusing every grouped shape the fold
    // cannot maintain, including a grouped row subscription. Everywhere else
    // it is refused here, because nothing downstream would look at it: a
    // membership subquery's inner query is matched value by value, and a keyed
    // capture asks about one changed row, both of which a grouping invalidates
    // without failing.
    //
    // `GROUP BY ALL` is refused even where grouping is served, since it names
    // its groups by position in the projection rather than by column.
    let (grouped, grouped_by_position) = match group_by {
        GroupByExpr::All(_) => (true, true),
        GroupByExpr::Expressions(exprs, modifiers) => {
            (!exprs.is_empty() || !modifiers.is_empty(), false)
        }
    };
    let grouping_refused = grouped_by_position || (grouped && grouping == Grouping::Refused);

    // `SELECT ALL` asks for every row and no deduplication, which is the served
    // shape spelled out, so only the deduplicating spellings are refused.
    let deduplicating = match distinct {
        None | Some(Distinct::All) => false,
        Some(Distinct::Distinct | Distinct::On(_)) => true,
    };

    // Most-written first. Later entries name clauses no backend dialect here
    // parses, so no test reaches them and refusing is the only safe blind call.
    for (present, clause) in [
        (clauses.with.is_some(), "WITH"),
        (grouping_refused, "GROUP BY"),
        // Like `GROUP BY`: on the served path the projection logic decides,
        // parsing the fast-path comparison and refusing everything else, so
        // no shape can silently drop the clause. Everywhere else it is
        // refused outright.
        (having.is_some() && grouping == Grouping::Refused, "HAVING"),
        (deduplicating, "DISTINCT"),
        (
            clauses.limit_clause.is_some(),
            limit_clause_name(clauses.limit_clause.as_ref()),
        ),
        (clauses.fetch.is_some(), "FETCH"),
        (!clauses.locks.is_empty(), "FOR UPDATE / FOR SHARE"),
        (clauses.for_clause.is_some(), "FOR XML / FOR JSON"),
        (clauses.settings.is_some(), "SETTINGS"),
        (clauses.format_clause.is_some(), "FORMAT"),
        (!clauses.pipe_operators.is_empty(), "a pipe operator"),
        (!optimizer_hints.is_empty(), "an optimizer hint"),
        (
            select_modifiers
                .as_ref()
                .is_some_and(SelectModifiers::is_any_set),
            "a SELECT modifier",
        ),
        (top.is_some(), "TOP"),
        (exclude.is_some(), "EXCLUDE"),
        (into.is_some(), "INTO"),
        (!lateral_views.is_empty(), "LATERAL VIEW"),
        (prewhere.is_some(), "PREWHERE"),
        (!connect_by.is_empty(), "CONNECT BY"),
        (!cluster_by.is_empty(), "CLUSTER BY"),
        (!distribute_by.is_empty(), "DISTRIBUTE BY"),
        (!sort_by.is_empty(), "SORT BY"),
        (!named_window.is_empty(), "WINDOW"),
        (qualify.is_some(), "QUALIFY"),
        (
            value_table_mode.is_some(),
            "SELECT AS VALUE / SELECT AS STRUCT",
        ),
    ] {
        if present {
            return Err(unserved_clause(clause));
        }
    }

    Ok(())
}

/// Which part of a `LIMIT` clause the caller actually wrote, so the refusal
/// quotes their own keyword.
const fn limit_clause_name(limit: Option<&LimitClause>) -> &'static str {
    match limit {
        Some(LimitClause::LimitOffset {
            limit: None,
            offset,
            limit_by,
        }) => {
            if offset.is_some() {
                "OFFSET"
            } else if limit_by.is_empty() {
                "LIMIT"
            } else {
                "LIMIT BY"
            }
        }
        None | Some(LimitClause::LimitOffset { .. } | LimitClause::OffsetCommaLimit { .. }) => {
            "LIMIT"
        }
    }
}

/// Refuse a clause outside the shape SubQL serves.
fn unserved_clause(clause: &str) -> CompileError {
    CompileError::UnsupportedSql(format!(
        "{clause} not supported - a SubQL subscription is the rows of one table that satisfy one \
         WHERE clause, delivered as they change, and nothing else in a SELECT survives that \
         reduction. Run this as a regular SQL query in your database."
    ))
}

/// The disjunction of per-field equalities that `fields IN (list)` means.
///
/// Each item must be a row of the tested row's width whose fields are
/// literals, the items a scalar `IN` list takes. The disjunction is built
/// balanced, so a long list nests logarithmically and stays under
/// [`MAX_EXPR_DEPTH`].
pub fn row_value_in_disjunction(fields: &[Expr], list: &[Expr]) -> Result<Expr, CompileError> {
    let refusal = || {
        CompileError::UnsupportedSql(
            "A row-value IN needs a list of rows as wide as the tested row, each field a \
             literal, like (a, b) IN ((1, 'x'), (2, 'y'))."
                .to_string(),
        )
    };
    let rows = list
        .iter()
        .map(|item| match item {
            Expr::Tuple(values)
                if values.len() == fields.len()
                    && values
                        .iter()
                        .all(|value| matches!(value, Expr::Value(_) | Expr::Interval(_))) =>
            {
                let equalities = fields
                    .iter()
                    .zip(values)
                    .map(|(field, value)| Expr::BinaryOp {
                        left: alloc::boxed::Box::new(field.clone()),
                        op: BinaryOperator::Eq,
                        right: alloc::boxed::Box::new(value.clone()),
                    })
                    .collect();
                balanced(&BinaryOperator::And, equalities)
                    .map(|row| Expr::Nested(alloc::boxed::Box::new(row)))
                    .ok_or_else(refusal)
            }
            _ => Err(refusal()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    balanced(&BinaryOperator::Or, rows).ok_or_else(refusal)
}

/// `operands` joined by `op` as a balanced tree, or `None` when empty.
fn balanced(op: &BinaryOperator, mut operands: Vec<Expr>) -> Option<Expr> {
    while operands.len() > 1 {
        let mut pairs = Vec::with_capacity(operands.len().div_ceil(2));
        let mut remaining = operands.into_iter();
        while let Some(left) = remaining.next() {
            pairs.push(match remaining.next() {
                Some(right) => Expr::BinaryOp {
                    left: alloc::boxed::Box::new(left),
                    op: op.clone(),
                    right: alloc::boxed::Box::new(right),
                },
                None => left,
            });
        }
        operands = pairs;
    }
    operands.pop()
}

/// Does any expression under `expr` satisfy `matches`?
///
/// Recurses through exactly the composite variants the predicate compiler
/// handles, so the two agree on what SubQL's predicate language contains. A
/// variant outside that set is a leaf here, and the compiler refuses it anyway.
fn contains_matching(expr: &Expr, matches: fn(&Expr) -> bool) -> bool {
    if matches(expr) {
        return true;
    }
    match expr {
        Expr::Nested(inner)
        | Expr::UnaryOp { expr: inner, .. }
        | Expr::IsNull { expr: inner, .. }
        | Expr::IsNotNull { expr: inner, .. }
        | Expr::IsTrue(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotFalse(inner)
        | Expr::IsUnknown(inner)
        | Expr::IsNotUnknown(inner) => contains_matching(inner, matches),
        Expr::BinaryOp { left, right, .. }
        | Expr::IsDistinctFrom(left, right)
        | Expr::IsNotDistinctFrom(left, right) => {
            contains_matching(left, matches) || contains_matching(right, matches)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            contains_matching(expr, matches)
                || contains_matching(low, matches)
                || contains_matching(high, matches)
        }
        Expr::In {
            expr,
            target: InTarget::List(list),
            ..
        } => {
            contains_matching(expr, matches)
                || list.iter().any(|item| contains_matching(item, matches))
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            contains_matching(expr, matches) || contains_matching(pattern, matches)
        }
        _ => false,
    }
}

/// Is there a subquery of any kind anywhere in `expr`?
fn contains_subquery(expr: &Expr) -> bool {
    contains_matching(expr, |inner| {
        matches!(
            inner,
            Expr::In {
                target: InTarget::Subquery(_),
                ..
            } | Expr::Exists { .. }
                | Expr::Subquery(_)
        )
    })
}

/// Is there a membership subquery anywhere in `expr`?
///
/// Narrower than [`contains_subquery`] on purpose: a `NOT` over one of these
/// is refused as subtraction, and saying that about a bare scalar subquery
/// would describe the wrong thing. `EXISTS` counts, since the bounded
/// membership `EXISTS` is a term and its negation is the same subtraction.
pub(super) fn contains_membership_subquery(expr: &Expr) -> bool {
    contains_matching(expr, |inner| {
        matches!(
            inner,
            Expr::In {
                target: InTarget::Subquery(_),
                ..
            } | Expr::Exists { .. }
        )
    })
}

/// Whether `expr` is a call carrying no column reference, which is a bare
/// keyword function or a function whose arguments are literals or such calls,
/// alone, in parentheses or under a plain cast.
///
/// The shape a session accessor takes (`current_setting('app.user_id', true)`,
/// `current_user`, `string_to_array(current_setting('app.subjects', true), ',')`),
/// recognised structurally. A literal argument may carry a cast, since
/// PostgreSQL's deparse writes `current_setting('app.user_id'::text, true)`,
/// and so may the call, since a caller declared at another type than text is
/// read as `current_setting('app.user_id', true)::uuid`, which PostgreSQL
/// deparses as `(current_setting('app.user_id'::text, true))::uuid`. Which
/// calls actually name the caller, and whether a cast is the declared type, is
/// registration's question, answered by the deployment.
fn is_columnless_call(expr: &Expr) -> bool {
    let function = match expr {
        Expr::Function(function) => function,
        Expr::Nested(expr)
        | Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            format: None,
            ..
        } => return is_columnless_call(expr),
        _ => return false,
    };
    if function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || function.over.is_some()
        || !function.within_group.is_empty()
        || function.keep.is_some()
    {
        return false;
    }
    match &function.args {
        FunctionArguments::None => true,
        FunctionArguments::Subquery(_) => false,
        FunctionArguments::List(list) => {
            list.duplicate_treatment.is_none()
                && list.clauses.is_empty()
                && list.args.iter().all(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)) => {
                        is_literal_argument(inner) || is_columnless_call(inner)
                    }
                    _ => false,
                })
        }
    }
}

/// Whether `expr` is a literal, bare or under a cast.
fn is_literal_argument(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) => true,
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            format: None,
            ..
        } => matches!(**expr, Expr::Value(_)),
        _ => false,
    }
}

/// The column and the call of a comparison of a column to the caller.
///
/// `None` unless `expr` is one structurally. That is `<column> = <columnless
/// call>` in either operand order, or `<column> = ANY(<columnless call>)`,
/// the set-valued form of the same question, the call cast or not.
///
/// Structural on purpose, mirroring the membership subquery. The form is
/// recognised in every build, and whether the call names the caller, and
/// whether the set is one the deployment declared, is registration's question.
#[must_use]
pub(crate) fn caller_comparison_sides(expr: &Expr) -> Option<(&Expr, &Expr)> {
    let is_column = |expr: &Expr| matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            if is_column(left) && is_columnless_call(right) {
                Some((left, right))
            } else if is_column(right) && is_columnless_call(left) {
                Some((right, left))
            } else {
                None
            }
        }
        Expr::AnyOp {
            left,
            compare_op: BinaryOperator::Eq,
            right,
            ..
        } if is_column(left) && is_columnless_call(right) => Some((left, right)),
        _ => None,
    }
}

/// Is `expr` a comparison of a column to the caller, structurally?
///
/// That is `<column> = <columnless call>` in either operand order, or
/// `<column> = ANY(<columnless call>)`, the call cast or not.
#[must_use]
pub fn is_caller_comparison(expr: &Expr) -> bool {
    caller_comparison_sides(expr).is_some()
}

/// Is there a caller comparison anywhere in `expr`?
///
/// Same purpose as [`contains_membership_subquery`]: a `NOT` over one is
/// refused before the compiler recurses into it.
pub(super) fn contains_caller_comparison(expr: &Expr) -> bool {
    contains_matching(expr, is_caller_comparison)
}

/// Enforce the bounded form a membership subquery has to take.
///
/// The inner query is bounded exactly as the outer statement is, by the same
/// [`single_table_select`] rule, plus two things only a subquery can get wrong:
/// it projects exactly one value, since the tested value is matched against
/// that one value, and it nests nothing, since one subscription tracks one
/// relationship.
///
/// Whether the projected value is a column, and whether the relationship is one
/// SubQL can serve, are not decided here.
pub(super) fn check_membership_subquery_bound(query: &Query) -> Result<(), CompileError> {
    let (select, _) =
        single_table_select(&query.body, &QueryClauses::of(query), Grouping::Refused)?;

    match select.projection.as_slice() {
        [SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }] => {}
        _ => {
            return Err(CompileError::UnsupportedSql(
                "A membership subquery must select exactly one column. SubQL matches the \
                 tested value against that one column, so a wildcard or a second column has \
                 nothing to match."
                    .to_string(),
            ))
        }
    }

    if select.selection.as_ref().is_some_and(contains_subquery) {
        return Err(CompileError::UnsupportedSql(
            "A membership subquery cannot contain another subquery. SubQL tracks one \
             relationship for the subscription, and a nested subquery names a second one it \
             cannot follow."
                .to_string(),
        ));
    }

    Ok(())
}

/// The parts of a bounded membership `EXISTS`, from one recognizer for both
/// the compiler and the seed synthesis, so the two cannot drift.
pub struct ExistsParts<'a> {
    /// One entry per pair equality, in written order.
    pub pairs: Vec<ExistsPair<'a>>,
    /// The caller comparison conjunct, verbatim.
    pub caller: &'a Expr,
    /// The membership column the caller comparison names, verbatim, so the
    /// seed read says which subject grants each row.
    pub subject: &'a Expr,
    /// The membership table clause, verbatim, alias included.
    pub from: &'a sqlparser::ast::TableWithJoins,
    /// The membership table, resolved.
    pub member_table: crate::TableId,
}

/// One pair equality of a bounded membership `EXISTS`.
pub struct ExistsPair<'a> {
    /// The membership-side expression, verbatim, for the seed projection.
    pub inner_expr: &'a Expr,
    /// The membership column it names, resolved on the membership table.
    pub inner: crate::ColumnId,
    /// The compared column, resolved on the subscribed table.
    pub outer: crate::ColumnId,
}

/// The refusal every violation of the bounded `EXISTS` form shares its frame
/// with: name what the form is, then what this filter got wrong.
fn exists_refusal(what: &str) -> CompileError {
    CompileError::UnsupportedSql(alloc::format!(
        "A membership EXISTS is served in one bounded form: a single-table subquery whose \
         WHERE is one or more pair equalities (membership column against a column of the \
         subscribed table, written qualified as its table) plus exactly one comparison \
         naming the caller. This filter {what}."
    ))
}

/// Append `expr`'s AND-conjuncts to `out`, in written order.
pub fn conjuncts_of<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            conjuncts_of(left, out);
            conjuncts_of(right, out);
        }
        Expr::Nested(inner) => conjuncts_of(inner, out),
        other => out.push(other),
    }
}

/// The qualifier and column of a one- or two-part column reference.
///
/// Both stay [`Ident`]s: each names a catalog object, and the catalog
/// resolves a name by its text and its quoting together, so a written
/// `"Owner"` reaches the column stored under that spelling rather than the
/// `owner` beside it.
const fn qualified_parts(expr: &Expr) -> Option<(Option<&Ident>, &Ident)> {
    match expr {
        Expr::Identifier(ident) => Some((None, ident)),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [qualifier, column] => Some((Some(qualifier), column)),
            _ => None,
        },
        _ => None,
    }
}

/// The column a written reference names, quoting kept.
pub fn written_column<B: crate::backend::Backend, DB: DatabaseLike>(
    database: &DB,
    table_id: crate::TableId,
    column: &Ident,
) -> Option<crate::ColumnId> {
    catalog::column_id_for_name::<B, DB>(
        database,
        table_id,
        &column.value,
        column.quote_style.is_some(),
    )
}

/// The name a written table reference spells, quoting and qualifier kept.
///
/// `None` when the reference has more parts than a qualifier and a name,
/// which subql's catalog has nothing to resolve against.
pub fn written_table_name(name: &ObjectName) -> Option<TargetName<'_>> {
    let parts: Vec<&Ident> = name
        .0
        .iter()
        .map(sqlparser::ast::ObjectNamePart::as_ident)
        .collect::<Option<_>>()?;
    match parts.as_slice() {
        [name] => Some(written_name_part(name)),
        [schema, name] => {
            Some(written_name_part(name).with_schema(&schema.value, schema.quote_style.is_some()))
        }
        _ => None,
    }
}

/// One identifier as the catalog reads it: its text and whether it was
/// quoted, which is what decides case sensitivity.
#[must_use]
pub fn written_name_part(ident: &Ident) -> TargetName<'_> {
    TargetName::new(&ident.value, ident.quote_style.is_some())
}

/// Recognize and bound the membership `EXISTS` form.
///
/// The membership side of a pair may be bare or qualified by the membership
/// table's name or alias. The subscribed side must be qualified by the
/// subscribed table's name: a bare name resolves to the membership table
/// inside the subquery under SQL's own rules, so accepting one as the
/// subscribed column would serve a filter the database reads differently.
#[allow(
    clippy::too_many_lines,
    reason = "one pass classifies every conjunct against resolvers that close over the \
              subquery's alias, and splitting it would hand the closures around"
)]
pub fn membership_exists_parts<'a, B: crate::backend::Backend, DB: DatabaseLike>(
    query: &'a Query,
    table_id: crate::TableId,
    database: &DB,
) -> Result<ExistsParts<'a>, CompileError> {
    let (select, member_name) =
        single_table_select(&query.body, &QueryClauses::of(query), Grouping::Refused)?;
    if select.selection.as_ref().is_some_and(contains_subquery) {
        return Err(CompileError::UnsupportedSql(
            "A membership subquery cannot contain another subquery. SubQL tracks one \
             relationship for the subscription, and a nested subquery names a second one it \
             cannot follow."
                .to_string(),
        ));
    }
    let member_target = written_table_name(member_name)
        .ok_or_else(|| exists_refusal("names its membership table in a form SubQL cannot read"))?;
    let member_table = catalog::table_id_for_name::<B, DB>(database, member_target)
        .ok_or_else(|| exists_refusal("reads a membership table the catalog does not know"))?;
    let alias = match &select.from[0].relation {
        TableFactor::Table { alias, .. } => alias.as_ref().map(|alias| alias.name.value.as_str()),
        _ => None,
    };
    // A qualifier names the membership side when it is the alias, or, when
    // the relation carries no alias, its own written name or a name
    // resolving to the same table.
    //
    // The written name is its own case because SQL exposes an unaliased
    // relation under that name whatever schema it lives in, where resolving
    // the name alone would need the search path to hold that schema. An
    // alias hides the name, so once one is written the name belongs to
    // whatever else carries it, which is how `FROM app."Shares" s` leaves
    // `"Shares"` naming the subscribed table.
    let member_written = member_name
        .0
        .last()
        .and_then(sqlparser::ast::ObjectNamePart::as_ident)
        .filter(|_| alias.is_none());
    let is_member_qualifier = |qualifier: &Ident| {
        Some(qualifier.value.as_str()) == alias
            || member_written.is_some_and(|written| {
                identifiers_match(
                    written.value.as_str(),
                    written.quote_style.is_some(),
                    qualifier.value.as_str(),
                    qualifier.quote_style.is_some(),
                )
            })
            || catalog::table_id_for_name::<B, DB>(database, written_name_part(qualifier))
                == Some(member_table)
    };
    let member_column = |expr: &Expr| -> Option<crate::ColumnId> {
        let (qualifier, column) = qualified_parts(expr)?;
        if qualifier.is_some_and(|qualifier| !is_member_qualifier(qualifier)) {
            return None;
        }
        written_column::<B, DB>(database, member_table, column)
    };
    let subscribed_column = |expr: &Expr| -> Option<crate::ColumnId> {
        let (qualifier, column) = qualified_parts(expr)?;
        let qualifier = qualifier?;
        if is_member_qualifier(qualifier)
            || catalog::table_id_for_name::<B, DB>(database, written_name_part(qualifier))
                != Some(table_id)
        {
            return None;
        }
        written_column::<B, DB>(database, table_id, column)
    };
    let make_pair = |member: &'a Expr, subscribed: &'a Expr| -> Option<ExistsPair<'a>> {
        let inner = member_column(member)?;
        let outer = subscribed_column(subscribed)?;
        Some(ExistsPair {
            inner_expr: member,
            inner,
            outer,
        })
    };

    let Some(selection) = select.selection.as_ref() else {
        return Err(exists_refusal(
            "has no WHERE, so it correlates with nothing",
        ));
    };
    let mut flat = Vec::new();
    conjuncts_of(selection, &mut flat);

    let mut pairs = Vec::new();
    let mut caller: Option<(&Expr, &Expr)> = None;
    for conjunct in flat {
        if let Some((column_side, _)) = caller_comparison_sides(conjunct) {
            if caller.is_some() {
                return Err(exists_refusal("compares the caller twice"));
            }
            if member_column(column_side).is_none() {
                return Err(exists_refusal(
                    "compares the caller against something other than a membership column",
                ));
            }
            caller = Some((conjunct, column_side));
            continue;
        }
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = conjunct
        else {
            return Err(exists_refusal(
                "carries a condition that is neither a pair equality nor a caller comparison",
            ));
        };
        let pair = make_pair(left, right).or_else(|| make_pair(right, left));
        let Some(pair) = pair else {
            return Err(exists_refusal(
                "carries an equality that does not pair a membership column with a qualified \
                 column of the subscribed table",
            ));
        };
        pairs.push(pair);
    }
    let Some((caller, subject)) = caller else {
        return Err(exists_refusal("never names the caller"));
    };
    if pairs.is_empty() {
        return Err(exists_refusal(
            "correlates no membership column with the subscribed table",
        ));
    }
    Ok(ExistsParts {
        pairs,
        caller,
        subject,
        from: &select.from[0],
        member_table,
    })
}

/// The compared columns of a bounded membership `EXISTS`, in written order.
pub(super) fn check_membership_exists_bound<B: crate::backend::Backend, DB: DatabaseLike>(
    query: &Query,
    table_id: crate::TableId,
    database: &DB,
) -> Result<Vec<crate::ColumnId>, CompileError> {
    Ok(membership_exists_parts::<B, DB>(query, table_id, database)?
        .pairs
        .into_iter()
        .map(|pair| pair.outer)
        .collect())
}

/// How the membership `EXISTS` reads the names its subquery wrote.
///
/// The names arrive as `Ident`s, which carry their text and their quoting
/// separately, and the catalog resolves a name by both. A test here rather
/// than at the engine's edge because the question is which table the parts
/// name, and the answer is the same for every consumer of the form.
#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod membership_naming_tests {
    use super::membership_exists_parts;
    use crate::{catalog, CompileError};
    use alloc::string::ToString;
    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::PostgreSqlDialect;

    const DDL: &str = r#"CREATE SCHEMA app;
        CREATE TABLE docs (id INT PRIMARY KEY, title TEXT, "Owner" INT, owner INT);
        CREATE TABLE "my.shares" (doc_id INT, viewer TEXT);
        CREATE TABLE app."Shares" (doc_id INT, viewer TEXT, "Doc.Id" INT);
        CREATE TABLE "Shares" (id INT PRIMARY KEY);"#;

    /// The `EXISTS` subquery of `sql`, which the parser hands back verbatim.
    fn exists_subquery(sql: &str) -> sqlparser::ast::Query {
        let statements = sqlparser::parser::Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        let [sqlparser::ast::Statement::Query(query)] = statements.as_slice() else {
            panic!("one query");
        };
        let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("a select");
        };
        let selection = select.selection.as_ref().expect("the filter has a WHERE");
        let sqlparser::ast::Expr::Exists { subquery, .. } = selection else {
            panic!("the filter is one EXISTS");
        };
        subquery.as_ref().clone()
    }

    /// A membership table whose real name carries a dot is named by its
    /// quoted spelling, and the dot belongs to the name.
    #[test]
    fn a_membership_table_named_with_a_dot_resolves() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let docs = catalog::table_id::<crate::backend::Postgres, _>(&db, "docs").unwrap();
        let subquery = exists_subquery(
            r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM "my.shares" s
               WHERE s.doc_id = docs.id
                 AND s.viewer = current_setting('app.user_id', true))"#,
        );

        let parts = membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
            .expect("the catalog knows a table named `my.shares`");
        assert_eq!(parts.pairs.len(), 1);
    }

    /// A qualified, quoted membership table is named by both its parts.
    #[test]
    fn a_qualified_quoted_membership_table_resolves() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let docs = catalog::table_id::<crate::backend::Postgres, _>(&db, "docs").unwrap();
        let subquery = exists_subquery(
            r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM app."Shares" s
               WHERE s.doc_id = docs.id
                 AND s.viewer = current_setting('app.user_id', true))"#,
        );

        let parts = membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
            .expect("the catalog knows `app.\"Shares\"`");
        assert_eq!(parts.pairs.len(), 1);
    }

    /// The set spelling of the caller conjunct is the caller conjunct, kept
    /// verbatim as the seed's WHERE, and a call nesting a column is not.
    #[test]
    fn a_set_valued_caller_conjunct_is_the_caller_conjunct() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let docs = catalog::table_id::<crate::backend::Postgres, _>(&db, "docs").unwrap();
        let subquery = exists_subquery(
            r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM "my.shares" s
               WHERE s.doc_id = docs.id
                 AND s.viewer = ANY(string_to_array(current_setting('app.subjects', true), ',')))"#,
        );

        let parts = membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
            .expect("the set spelling names the caller");
        assert_eq!(parts.pairs.len(), 1);
        assert_eq!(parts.subject.to_string(), "s.viewer");
        assert_eq!(
            parts.caller.to_string(),
            "s.viewer = ANY(string_to_array(current_setting('app.subjects', true), ','))"
        );

        let subquery = exists_subquery(
            r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM "my.shares" s
               WHERE s.doc_id = docs.id
                 AND s.viewer = ANY(string_to_array(s.grants, ',')))"#,
        );
        let Err(error) =
            membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
        else {
            panic!("a call reading a column is not the caller");
        };
        assert!(error
            .to_string()
            .contains("neither a pair equality nor a caller comparison"));
    }

    /// A three-part name is refused rather than read as its last two parts.
    ///
    /// subql's catalog resolves a qualifier and a name, so a name carrying
    /// a database in front of them names something it cannot reach. Reading
    /// the tail would resolve a table in this database while the filter
    /// asked for another one's.
    #[test]
    fn a_three_part_membership_name_is_refused() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let docs = catalog::table_id::<crate::backend::Postgres, _>(&db, "docs").unwrap();
        let subquery = exists_subquery(
            r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM other.app."Shares" s
               WHERE s.doc_id = docs.id
                 AND s.viewer = current_setting('app.user_id', true))"#,
        );

        let Err(error) =
            membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
        else {
            panic!("a database-qualified name names nothing this catalog holds");
        };
        assert!(
            matches!(&error, CompileError::UnsupportedSql(message)
                if message.contains("in a form SubQL cannot read")),
            "{error:?}"
        );
    }

    /// A membership table the qualifier names by its own written spelling,
    /// rather than by an alias, still classifies the pair's two sides.
    #[test]
    fn a_written_membership_qualifier_names_the_membership_side() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let docs = catalog::table_id::<crate::backend::Postgres, _>(&db, "docs").unwrap();
        let subquery = exists_subquery(
            r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM app."Shares"
               WHERE "Shares".doc_id = docs.id
                 AND "Shares".viewer = current_setting('app.user_id', true))"#,
        );

        let parts = membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
            .expect("the qualifier names the membership table");
        assert_eq!(parts.pairs.len(), 1);
    }

    /// An alias hides the relation's own name, which then belongs to
    /// whatever else carries it.
    ///
    /// SQL exposes an aliased relation under the alias alone, so a
    /// qualifier spelling the relation's name names the subscribed table
    /// when that is what the name resolves to. Reported by a reviewer on
    /// the change that started comparing written names.
    #[test]
    fn an_alias_hides_the_membership_relation_name() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let shares = catalog::table_id::<crate::backend::Postgres, _>(&db, r#""Shares""#).unwrap();
        let subquery = exists_subquery(
            r#"SELECT * FROM "Shares" WHERE EXISTS (SELECT 1 FROM app."Shares" s
               WHERE s.doc_id = "Shares".id
                 AND s.viewer = current_setting('app.user_id', true))"#,
        );

        let parts = membership_exists_parts::<crate::backend::Postgres, _>(&subquery, shares, &db)
            .expect("the alias names the membership side, the written name the subscribed one");
        assert_eq!(parts.pairs.len(), 1);
    }

    /// A column written quoted reaches the column stored under that exact
    /// spelling, and the unquoted spelling reaches the other one.
    ///
    /// `docs` declares `"Owner"` and `owner` side by side, which is two
    /// columns in PostgreSQL, so the pair's subscribed side has to carry
    /// the quoting the filter wrote to name either of them.
    #[test]
    fn a_quoted_column_names_the_column_stored_quoted() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let docs = catalog::table_id::<crate::backend::Postgres, _>(&db, "docs").unwrap();
        let quoted_owner =
            catalog::column_id::<crate::backend::Postgres, _>(&db, docs, r#""Owner""#).unwrap();
        let bare_owner =
            catalog::column_id::<crate::backend::Postgres, _>(&db, docs, "owner").unwrap();
        assert_ne!(quoted_owner, bare_owner);

        for (written, expected) in [(r#""Owner""#, quoted_owner), ("owner", bare_owner)] {
            let subquery = exists_subquery(&alloc::format!(
                r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM app."Shares" s
                   WHERE s.doc_id = docs.{written}
                     AND s.viewer = current_setting('app.user_id', true))"#
            ));

            let parts =
                membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
                    .expect("the subscribed column is named as written");
            let [pair] = parts.pairs.as_slice() else {
                panic!("one pair");
            };
            assert_eq!(pair.outer, expected, "`docs.{written}`");
        }
    }

    /// A membership column whose real name carries a dot is named by its
    /// quoted spelling, the same way its table is.
    #[test]
    fn a_membership_column_named_with_a_dot_resolves() {
        let db = ParserDB::parse::<PostgreSqlDialect>(DDL).unwrap();
        let docs = catalog::table_id::<crate::backend::Postgres, _>(&db, "docs").unwrap();
        let shares =
            catalog::table_id::<crate::backend::Postgres, _>(&db, r#"app."Shares""#).unwrap();
        let dotted =
            catalog::column_id::<crate::backend::Postgres, _>(&db, shares, r#""Doc.Id""#).unwrap();
        let subquery = exists_subquery(
            r#"SELECT * FROM docs WHERE EXISTS (SELECT 1 FROM app."Shares" s
               WHERE s."Doc.Id" = docs.id
                 AND s.viewer = current_setting('app.user_id', true))"#,
        );

        let parts = membership_exists_parts::<crate::backend::Postgres, _>(&subquery, docs, &db)
            .expect("the membership column is named as written");
        let [pair] = parts.pairs.as_slice() else {
            panic!("one pair");
        };
        assert_eq!(pair.inner, dotted);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod caller_comparison_tests {
    use super::is_caller_comparison;
    use sqlparser::ast::Expr;
    use sqlparser::dialect::GenericDialect;

    fn expr(sql: &str) -> Expr {
        sqlparser::parser::Parser::new(&GenericDialect {})
            .try_with_sql(sql)
            .unwrap()
            .parse_expr()
            .unwrap()
    }

    /// A `KEEP` clause orders by a column, so the call it rides on is no
    /// longer columnless.
    #[test]
    fn a_call_carrying_a_keep_clause_is_no_caller() {
        assert!(is_caller_comparison(&expr(
            "owner = current_setting('app.user_id')"
        )));
        assert!(!is_caller_comparison(&expr(
            "owner = current_setting('app.user_id') KEEP (DENSE_RANK FIRST ORDER BY id)"
        )));
    }
}
