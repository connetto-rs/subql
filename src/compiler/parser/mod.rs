//! SQL parser for subscription predicates.
//!
//! Compiles subscription `SELECT` statements into a Backend-generic
//! [`BytecodeProgram<B>`] the VM interprets against any
//! `E: CdcEvent<Backend = B>`. Public entry points are parameterised on
//! `B: Backend + SqlLiteralParse`; the concrete backend supplies both the
//! [`sqlparser::dialect::Dialect`] used to parse SQL text and the
//! literal-coercion rules ([`SqlLiteralParse::parse_literal`]) used to
//! turn AST literals into typed `Value<B>`.

use super::{
    canonicalize,
    literals::{hex_upper, SqlLiteralParse},
    prefilter::build_prefilter_plan,
    sql_shape, BytecodeProgram, PredicateHash, PrefilterPlan,
};
use crate::backend::{Backend, ScalarText, ScalarTruth, Value};
use crate::compiler::sql_shape::{AggSpec, QueryProjection};
use crate::compiler::ColumnsRead;
use crate::table_resolution::SqlTableName;
use crate::term::CompiledTerm;
use crate::{ColumnId, RegisterError, TableId};
use alloc::borrow::ToOwned;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use sql_traits::prelude::DatabaseLike;
use sql_traits::utils::walk::walk_expressions_mut;
use sqlparser::ast::{Expr, ObjectName, Statement, Value as SqlValue};
use sqlparser::dialect::Dialect;
use sqlparser_canonicalize::Canonicalizer;

/// Everything one subscription statement compiles to.
///
/// A struct rather than a tuple because the membership terms are its sixth
/// member and a six-tuple says nothing about which field is which.
pub struct CompiledQuery<B: Backend> {
    /// The table the statement reads.
    pub table_id: TableId,
    /// The WHERE clause as bytecode.
    pub program: BytecodeProgram<B>,
    /// Canonical WHERE-clause text, which is what predicate sharing keys on.
    pub normalized: String,
    /// Planner metadata for candidate pruning.
    pub prefilter_plan: PrefilterPlan,
    /// Row events or aggregate deltas.
    pub projection: QueryProjection,
    /// The membership terms the filter names, one per slot.
    pub terms: Vec<CompiledTerm>,
    /// The columns of each table the statement references, read before any
    /// read rule is folded into its `WHERE` clause.
    pub columns_read: ColumnsRead,
    /// Where the statement's outputs sit in its select list and the type
    /// each is stored as, or `None` when its select list does not resolve.
    pub storage_layout: Option<crate::emit::StorageLayout>,
}

/// Parse and compile a subscription SQL statement into bytecode.
///
/// # Arguments
/// * `sql` — SQL `SELECT` statement with optional WHERE clause.
/// * `dialect` — the sqlparser dialect for `B`. Callers typically pass
///   `&<B::Dialect as Default>::default()` or a shared instance.
/// * `database` — schema catalog for table / column resolution.
///
/// # Errors
///
/// Returns [`RegisterError`] variants for parse, catalog, or literal
/// coercion failures.
pub fn parse_and_compile<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
) -> Result<(TableId, BytecodeProgram<B>), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let compiled = parse_compile_normalize_and_prefilter(sql, dialect, database)?;
    Ok((compiled.table_id, compiled.program))
}

/// Parse SQL once and produce compiled bytecode plus canonical normalized form.
pub fn parse_compile_and_normalize<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
) -> Result<(TableId, BytecodeProgram<B>, String), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let compiled = parse_compile_normalize_and_prefilter(sql, dialect, database)?;
    Ok((compiled.table_id, compiled.program, compiled.normalized))
}

/// Shared front-half of query parsing: parse -> extract table + WHERE -> resolve
/// table_id -> extract projection -> normalize.
struct ParsedQuery {
    table_id: TableId,
    where_clause: Option<Expr>,
    projection: QueryProjection,
    normalized: String,
    columns_read: ColumnsRead,
    storage_layout: Option<crate::emit::StorageLayout>,
}

fn parse_query_front_half<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    read_rule: Option<&Expr>,
) -> Result<ParsedQuery, RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let stmt = sql_shape::parse_single_statement(sql, dialect as &dyn Dialect)?;
    let (table_name, where_clause) = sql_shape::extract_single_table_and_where(&stmt)?;
    let columns_read = ColumnsRead::of::<B, DB>(&stmt, database);
    let where_clause = resolve_where_placeholders::<B>(where_clause, binds)?;
    let where_clause = intersect_read_rule(where_clause, read_rule);
    let table_id = resolve_table_id::<B, DB>(&table_name, database)?;
    let projection = sql_shape::extract_projection::<B, DB>(&stmt, table_id, database)?;
    let canonicalizer = Canonicalizer::new(dialect as &dyn Dialect);
    let normalized = canonicalize::normalize_where_clause(where_clause.as_ref(), &canonicalizer)?;
    let storage_layout = crate::compiler::storage_layout::storage_layout::<B, DB>(
        &stmt,
        database,
        !projection.delivers_rows(),
    );
    Ok(ParsedQuery {
        table_id,
        where_clause,
        projection,
        normalized,
        columns_read,
        storage_layout,
    })
}

/// `where_clause` intersected with `read_rule` when one is given.
fn intersect_read_rule(where_clause: Option<Expr>, read_rule: Option<&Expr>) -> Option<Expr> {
    let Some(rule) = read_rule else {
        return where_clause;
    };
    Some(where_clause.map_or_else(
        || rule.clone(),
        |interest| Expr::BinaryOp {
            left: alloc::boxed::Box::new(interest),
            op: sqlparser::ast::BinaryOperator::And,
            right: alloc::boxed::Box::new(rule.clone()),
        },
    ))
}

/// Parse SQL once and produce compiled bytecode, canonical normalized form,
/// OR/NOT-aware prefilter plan, and projection kind.
pub fn parse_compile_normalize_and_prefilter<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
) -> Result<CompiledQuery<B>, RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    parse_compile_normalize_and_prefilter_with_binds(sql, dialect, database, &[], None)
}

/// Like [`parse_compile_normalize_and_prefilter`], but first resolves `$N`/`?`
/// placeholders in the WHERE clause against `binds` (in placeholder order).
///
/// Used by the typed diesel API, which renders parameterised SQL plus a
/// list of typed bind values. With an empty `binds` slice this is
/// identical to the plain entry point.
pub fn parse_compile_normalize_and_prefilter_with_binds<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
) -> Result<CompiledQuery<B>, RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    compile_bound(sql, dialect, database, binds, increment, None)
}

/// Compile bind-resolved query interest intersected with the table's read rule.
#[cfg(feature = "membership-term")]
pub(crate) fn parse_compile_normalize_and_prefilter_with_read_rule<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
    read_rule: &Expr,
) -> Result<CompiledQuery<B>, RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    compile_bound(sql, dialect, database, binds, increment, Some(read_rule))
}

/// Compile bind-resolved query interest, intersected with `read_rule` when
/// one is given.
fn compile_bound<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
    read_rule: Option<&Expr>,
) -> Result<CompiledQuery<B>, RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let pq = parse_query_front_half::<B, DB>(sql, dialect, database, binds, read_rule)?;
    let (program, terms) = compile_where_clause(
        pq.where_clause.as_ref(),
        pq.table_id,
        database,
        dialect,
        increment,
    )?;
    let prefilter_plan =
        build_prefilter_plan::<B, DB>(pq.where_clause.as_ref(), pq.table_id, database);

    Ok(CompiledQuery {
        table_id: pq.table_id,
        program,
        normalized: pq.normalized,
        prefilter_plan,
        projection: pq.projection,
        terms,
        columns_read: pq.columns_read,
        storage_layout: pq.storage_layout,
    })
}

/// Hash bind-resolved query interest intersected with the table's read rule.
#[cfg(all(feature = "membership-term", not(feature = "std")))]
pub(crate) fn parse_and_resolve_hash_with_read_rule<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    read_rule: &Expr,
) -> Result<(TableId, PredicateHash), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    hash_bound(sql, dialect, database, binds, Some(read_rule))
}

/// Compile one statement's WHERE clause, absent clauses included, into
/// bytecode and the membership terms the clause lifts.
fn compile_where_clause<B, DB>(
    where_clause: Option<&Expr>,
    table_id: TableId,
    database: &DB,
    dialect: &B::Dialect,
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
) -> Result<(BytecodeProgram<B>, Vec<CompiledTerm>), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    if let Some(expr) = where_clause {
        let compiled =
            sql_predicate_vm::compile::<B, DB>(expr, table_id, database, dialect, increment)?;
        Ok((compiled.program, compiled.terms))
    } else {
        // No WHERE clause matches every row.
        Ok((sql_predicate_vm::compile::always_true::<B>()?, Vec::new()))
    }
}

/// Compile `filter` as the WHERE clause of a statement over `table_id`.
#[cfg(feature = "testing")]
pub(crate) fn compile_filter<B, DB>(
    filter: &Expr,
    table_id: TableId,
    dialect: &B::Dialect,
    database: &DB,
) -> Result<BytecodeProgram<B>, RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    Ok(sql_predicate_vm::compile::<B, DB>(filter, table_id, database, dialect, None)?.program)
}

/// Table identity and WHERE-clause column dependencies for a single-table
/// SELECT, plus the parsed statement.
///
/// Lets callers outside the core compile path (the reexec wrapper) obtain
/// routing information for queries whose projection the engine does not
/// support, without re-parsing.
pub(crate) struct TableAndWhereDeps<B: Backend> {
    pub table_id: TableId,
    /// The WHERE clause compiled to bytecode, so callers can evaluate row
    /// membership in-process via the VM. A query with no WHERE compiles to
    /// an always-true program (matches every row).
    pub where_program: BytecodeProgram<B>,
    /// Columns the WHERE clause depends on (mirrors
    /// `where_program.dependency_columns`).
    pub where_dependency_columns: Vec<ColumnId>,
    pub statement: Statement,
}

/// Parse a single-table SELECT and return its table id, the compiled WHERE
/// clause (plus its dependency columns), and the parsed statement.
///
/// Unlike [`parse_and_compile`], this neither validates nor compiles the
/// projection, so it succeeds for queries (e.g. `MIN`/`MAX`) the core engine
/// rejects. It still enforces the single-table statement shape (no joins,
/// subqueries, or set operations) and resolves the table against the catalog.
pub(crate) fn parse_table_and_where_deps<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
) -> Result<TableAndWhereDeps<B>, RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let (parsed, terms) =
        parse_table_and_where_terms::<B, DB>(sql, dialect, database, binds, increment, None)?;
    // The scalar aggregates this serves share one accumulator, which a term would split per consumer.
    if !terms.is_empty() {
        return Err(RegisterError::MembershipTermRefused(
            "an aggregate cannot carry a membership term. SubQL keeps one accumulator \
             per aggregate and shares it between consumers, and a membership term gives \
             each consumer a different set of rows to aggregate."
                .to_string(),
        ));
    }
    Ok(parsed)
}

/// [`parse_table_and_where_deps`] over the WHERE clause intersected with `read_rule` when one is given, answering the membership terms the clause lifts.
pub(crate) fn parse_table_and_where_terms<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
    read_rule: Option<&Expr>,
) -> Result<(TableAndWhereDeps<B>, Vec<CompiledTerm>), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let stmt = sql_shape::parse_single_statement(sql, dialect as &dyn Dialect)?;
    let (table_name, where_clause) = sql_shape::extract_single_table_and_where(&stmt)?;
    let where_clause = intersect_read_rule(
        resolve_where_placeholders::<B>(where_clause, binds)?,
        read_rule,
    );
    let table_id = resolve_table_id::<B, DB>(&table_name, database)?;
    let (where_program, terms) = compile_where_clause::<B, DB>(
        where_clause.as_ref(),
        table_id,
        database,
        dialect,
        increment,
    )?;
    let where_dependency_columns = where_program.dependency_columns.clone();
    Ok((
        TableAndWhereDeps {
            table_id,
            where_program,
            where_dependency_columns,
            statement: stmt,
        },
        terms,
    ))
}

fn resolve_table_id<B: Backend, DB: DatabaseLike>(
    table_name: &ObjectName,
    database: &DB,
) -> Result<TableId, RegisterError> {
    SqlTableName::new(table_name)?.resolve::<B, DB>(database)
}

/// Convert a resolved bind [`Value<B>`] into a sqlparser literal so
/// placeholder resolution can re-inject it into the AST as if the user
/// had written the literal inline.
///
/// Handles the scalars commonly bound through placeholders (Int, Float,
/// String, Bool, Null) plus Bytes, whose canonical `X'...'` hex spelling round
/// trips through [`SqlLiteralParse::parse_literal`], Interval, whose printed
/// text reads back field for field, Uuid, as its quoted text, and Decimal, as
/// a numeral that reads back digit for digit. Every other scalar returns
/// [`RegisterError::BindResolution`] until a downstream test exercises it and
/// pins a canonical round-trip format.
pub(crate) fn value_to_sql_value<B: Backend>(v: &Value<B>) -> Result<SqlValue, RegisterError> {
    match v {
        Value::Custom(_) => Err(RegisterError::BindResolution(
            "a bind of a custom type has no SQL literal spelling, so it cannot be re-rendered"
                .into(),
        )),
        Value::Missing => Err(RegisterError::BindResolution(
            "bind value is Missing (not a concrete value)".to_string(),
        )),
        Value::Null => Ok(SqlValue::Null),
        Value::Bool(b) => Ok(SqlValue::Boolean(b.scalar_truth())),
        Value::Int(i) => Ok(SqlValue::Number(format!("{i:?}"), false)),
        Value::Float(f) => Ok(SqlValue::Number(format!("{f:?}"), false)),
        Value::String(s) => Ok(SqlValue::SingleQuotedString(s.as_ref().to_string())),
        // Uppercase hex matches sqlparser's `X'...'` rendering. The decode
        // leg (`parse_literal` -> `parse_hex_bytes`) accepts either case,
        // so `parse_literal(value_to_sql_value(Bytes(v))) == Bytes(v)`.
        Value::Bytes(b) => Ok(SqlValue::HexStringLiteral(hex_upper(b.as_ref()))),
        Value::Interval(interval) => Ok(SqlValue::SingleQuotedString(interval.to_string())),
        Value::Uuid(uuid) => Ok(SqlValue::SingleQuotedString(
            uuid.scalar_text().into_owned(),
        )),
        Value::Decimal(decimal) => Ok(SqlValue::Number(decimal.scalar_text().into_owned(), false)),
        Value::Timestamp(_)
        | Value::TimestampTz(_)
        | Value::Date(_)
        | Value::Time(_)
        | Value::Json(_)
        | Value::Jsonb(_) => Err(RegisterError::BindResolution(format!(
            "bind value of {kind:?} scalar not yet supported through placeholder resolution",
            kind = v.scalar_kind(),
        ))),
    }
}

/// Map a placeholder token to a bind index: `$N` (1-based) by number, `?` by
/// position (consuming `next_positional`).
fn placeholder_index(
    token: &str,
    binds_len: usize,
    next_positional: &mut usize,
) -> Result<usize, RegisterError> {
    let idx = if token == "?" {
        let i = *next_positional;
        *next_positional += 1;
        i
    } else if let Some(n) = token.strip_prefix('$') {
        n.parse::<usize>()
            .map_err(|_| RegisterError::BindResolution(format!("malformed placeholder {token:?}")))?
            .checked_sub(1)
            .ok_or_else(|| RegisterError::BindResolution("placeholder $0 is invalid".to_string()))?
    } else {
        return Err(RegisterError::BindResolution(format!(
            "unsupported placeholder {token:?}"
        )));
    };
    if idx >= binds_len {
        return Err(RegisterError::UnboundPlaceholder {
            placeholder: token.to_string(),
        });
    }
    Ok(idx)
}

/// Replace every `Value::Placeholder` leaf of `expr` with its literal bind
/// value, in written order, wherever the derived walk finds one.
///
/// Written order is what a positional `?` is numbered by, and the derived
/// visitor walks each node's fields in declaration order, which is the
/// written order for every shape the compiler serves.
fn resolve_expr_placeholders<B: Backend>(
    expr: &mut Expr,
    binds: &[Value<B>],
    next_positional: &mut usize,
) -> Result<(), RegisterError> {
    let mut failure = None;
    let _: core::ops::ControlFlow<()> = walk_expressions_mut(expr, |inner| {
        let Expr::Value(val) = inner else {
            return core::ops::ControlFlow::Continue(());
        };
        let SqlValue::Placeholder(token) = &val.value else {
            return core::ops::ControlFlow::Continue(());
        };
        match placeholder_index(token, binds.len(), next_positional)
            .and_then(|idx| value_to_sql_value(&binds[idx]))
        {
            Ok(literal) => {
                val.value = literal;
                core::ops::ControlFlow::Continue(())
            }
            Err(error) => {
                failure = Some(error);
                core::ops::ControlFlow::Break(())
            }
        }
    });
    failure.map_or(Ok(()), Err)
}

/// Resolve `$N`/`?` placeholders in the optional WHERE clause against `binds`.
///
/// A no-op when `binds` is empty, so plain literal SQL (and the existing
/// rejection of stray placeholders at compile time) is byte-for-byte
/// unchanged.
fn resolve_where_placeholders<B: Backend>(
    where_clause: Option<Expr>,
    binds: &[Value<B>],
) -> Result<Option<Expr>, RegisterError> {
    if binds.is_empty() {
        return Ok(where_clause);
    }
    match where_clause {
        Some(mut expr) => {
            let mut next_positional = 0usize;
            resolve_expr_placeholders(&mut expr, binds, &mut next_positional)?;
            Ok(Some(expr))
        }
        None => Ok(None),
    }
}

/// Build the projection-disambiguated hash input from a normalized WHERE
/// clause and a projection kind.
///
/// Same WHERE clause with different projection (e.g. `SELECT *` vs
/// `SELECT COUNT(*)`) must hash to distinct predicates, and so must the same
/// aggregate grouped differently, since one maintains a value per group and
/// the other one value in total.
pub(crate) fn projection_hash_input(normalized: &str, projection: &QueryProjection) -> String {
    let mut out = statement_hash_input(normalized, projection);
    // Each tracked set reports updates of its own columns, so it is its own predicate.
    if let QueryProjection::Columns { tracked, .. } = projection {
        if !tracked.is_empty() {
            out.push_str("\x00TRACKED");
            for column in tracked {
                out.push('\x00');
                let _ = core::fmt::Write::write_fmt(&mut out, format_args!("{column}"));
            }
        }
    }
    out
}

/// The hash input of what the statement alone says, without the tracked columns only a request states.
pub(crate) fn statement_hash_input(normalized: &str, projection: &QueryProjection) -> String {
    match projection {
        QueryProjection::Rows => normalized.to_owned(),
        // Two subsets over one filter report different changes, and so do
        // two orders of one subset, since the consumer trims by position.
        QueryProjection::Columns { columns, .. } => {
            let mut out = format!("{normalized}\x00COLUMNS");
            for column in columns {
                out.push('\x00');
                let _ = core::fmt::Write::write_fmt(&mut out, format_args!("{column}"));
            }
            out
        }
        QueryProjection::Aggregate(spec) => {
            format!("{normalized}\x00{}", agg_tag(spec))
        }
        QueryProjection::GroupedAggregate {
            groups,
            agg,
            having,
        } => {
            let mut out = format!("{normalized}\x00{}\x00BY", agg_tag(agg));
            // Ordered as written: `GROUP BY a, b` and `GROUP BY b, a` produce
            // the same groups, but a group's key encodes its values in this
            // order, so two subscriptions sharing one predicate would hand the
            // same group two different keys.
            for column in groups {
                out.push('\x00');
                let _ = core::fmt::Write::write_fmt(&mut out, format_args!("{column}"));
            }
            // The same fold filtered differently answers differently, so the
            // condition joins the identity, spelled through the enums' own
            // stable hash strings rather than AST `Debug`, which embeds
            // source offsets.
            if let Some(having) = having {
                let subject = match having.subject {
                    crate::HavingSubject::RowCount => "COUNT(*)",
                    crate::HavingSubject::Aggregate(function) => function.as_hash_str(),
                };
                let _ = core::fmt::Write::write_fmt(
                    &mut out,
                    format_args!(
                        "\x00HAVING\x00{subject}{}{}",
                        having.op.as_hash_str(),
                        having.threshold
                    ),
                );
            }
            out
        }
    }
}

/// The aggregate's spelling inside a predicate's identity. Explicit per
/// variant rather than derived, so a new aggregate has to be spelled here
/// instead of silently sharing another's identity.
fn agg_tag(spec: &AggSpec) -> String {
    match spec {
        AggSpec::CountStar => "COUNT(*)".to_owned(),
        AggSpec::CountColumn { column } => format!("COUNT({column})"),
        AggSpec::Sum { column } => format!("SUM({column})"),
        AggSpec::Avg { column } => format!("AVG({column})"),
        AggSpec::VarPop { column } => format!("VAR_POP({column})"),
        AggSpec::VarSamp { column } => format!("VAR_SAMP({column})"),
        AggSpec::StddevPop { column } => format!("STDDEV_POP({column})"),
        AggSpec::StddevSamp { column } => format!("STDDEV_SAMP({column})"),
    }
}

/// Hash query interest after resolving its bind values.
pub(crate) fn parse_and_resolve_hash_with_binds<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
) -> Result<(TableId, PredicateHash), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    hash_bound(sql, dialect, database, binds, None)
}

/// Hash bind-resolved query interest, intersected with `read_rule` when one
/// is given.
fn hash_bound<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
    binds: &[Value<B>],
    read_rule: Option<&Expr>,
) -> Result<(TableId, PredicateHash), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let pq = parse_query_front_half::<B, DB>(sql, dialect, database, binds, read_rule)?;
    let hash_input = projection_hash_input(&pq.normalized, &pq.projection);
    Ok((pq.table_id, canonicalize::hash_sql(&hash_input)))
}

/// Lightweight parse path that extracts `(TableId, PredicateHash)` from SQL
/// without compiling bytecode or building a prefilter plan.
///
/// Used by `unregister_query` to find matching predicates by hash.
pub fn parse_and_resolve_hash<B, DB>(
    sql: &str,
    dialect: &B::Dialect,
    database: &DB,
) -> Result<(TableId, PredicateHash), RegisterError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    parse_and_resolve_hash_with_binds::<B, DB>(sql, dialect, database, &[])
}

/// Derive the follow-subscription SELECT for an UPDATE statement.
///
/// Parses `sql` and returns `SELECT * FROM t WHERE <the UPDATE's WHERE>`
/// (see `sql_shape::derive_update_follow_sql`), so the caller can register
/// it as a standing subscription. Any `$N`/`?` placeholders in the WHERE
/// are preserved and resolved later against the request's binds.
///
/// This function stays generic over `D: Dialect` rather than `B: Backend`
/// because it produces SQL text, not bytecode, so no literal coercion is
/// involved.
pub fn derive_update_follow_select<D: Dialect>(
    sql: &str,
    dialect: &D,
) -> Result<String, RegisterError> {
    let stmt = sql_shape::parse_single_statement(sql, dialect)?;
    sql_shape::derive_update_follow_sql(&stmt)
}

/// Like [`derive_update_follow_select`], but additionally reports the number
/// of bind placeholders (`$N` / `?`) that the discarded SET clause consumed.
///
/// The caller uses that count to trim SET binds from a diesel-collected bind
/// list before compiling the follow SELECT. `$N` placeholders in the returned
/// SELECT are already renumbered so the first surviving one is `$1`.
pub fn derive_update_follow_select_with_set_binds<D: Dialect>(
    sql: &str,
    dialect: &D,
) -> Result<(String, usize), RegisterError> {
    let stmt = sql_shape::parse_single_statement(sql, dialect)?;
    sql_shape::derive_update_follow_sql_and_set_binds(&stmt)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    //! Bind-placeholder resolution tests, and the conditions only a foreign
    //! dialect parses. The broad parser suite is not here yet. The bind tests
    //! pin each bind's spelling against the `SqlLiteralParse::parse_literal`
    //! decode leg.
    use super::{value_to_sql_value, SqlLiteralParse};
    use crate::backend::{Backend, MySql, Postgres, SQLite, ScalarFamily, Value};
    use crate::RegisterError;
    use alloc::vec::Vec;
    use sqlparser::ast::Value as SqlValue;

    /// The pinned contract: `parse_literal(value_to_sql_value(Bytes(v)))`
    /// returns `Bytes(v)` for every byte vector, empty included. Encode
    /// and decode share the `X'...'` hex spelling, so a bytes bind behaves
    /// exactly as an inline hex literal.
    fn assert_bytes_round_trip<B: Backend + SqlLiteralParse>(bytes: Vec<u8>)
    where
        B::Bytes: From<Vec<u8>>,
    {
        let value = Value::<B>::Bytes(B::Bytes::from(bytes.clone()));
        let sql = value_to_sql_value(&value).unwrap();
        assert!(matches!(sql, SqlValue::HexStringLiteral(_)));
        let decoded = B::parse_literal(&sql, ScalarFamily::Bytes.into()).unwrap();
        assert_eq!(decoded, Value::<B>::Bytes(B::Bytes::from(bytes)));
    }

    #[test]
    fn bytes_round_trip_postgres() {
        assert_bytes_round_trip::<Postgres>(vec![0xde, 0xad, 0xbe, 0xef]);
        assert_bytes_round_trip::<Postgres>(vec![]);
    }

    /// Exhaustive per-byte guard: every value 0..=255 encodes to two hex
    /// digits and decodes back, so no nibble combination is lost.
    #[test]
    fn bytes_round_trip_all_byte_values() {
        assert_bytes_round_trip::<Postgres>((0u8..=255).collect());
    }

    #[test]
    fn bytes_round_trip_sqlite() {
        assert_bytes_round_trip::<SQLite>(vec![0xde, 0xad, 0xbe, 0xef]);
        assert_bytes_round_trip::<SQLite>(vec![]);
    }

    #[test]
    fn bytes_round_trip_mysql() {
        assert_bytes_round_trip::<MySql>(vec![0xde, 0xad, 0xbe, 0xef]);
        assert_bytes_round_trip::<MySql>(vec![]);
    }

    /// A uuid bind spells as the quoted text each backend's `parse_literal`
    /// reads back as the same uuid, whether the backend carries a uuid or its
    /// text.
    #[test]
    fn uuid_round_trips_on_every_backend() {
        const TEXT: &str = "550e8400-e29b-41d4-a716-446655440000";
        let uuid: uuid::Uuid = TEXT.parse().unwrap();
        let sql = value_to_sql_value(&Value::<Postgres>::Uuid(uuid)).unwrap();
        assert_eq!(sql, SqlValue::SingleQuotedString(TEXT.into()));
        assert_eq!(
            Postgres::parse_literal(&sql, ScalarFamily::Uuid.into()).unwrap(),
            Value::<Postgres>::Uuid(uuid)
        );
        for text in [TEXT, "550E8400-E29B-41D4-A716-446655440000"] {
            let sql = value_to_sql_value(&Value::<SQLite>::Uuid(text.into())).unwrap();
            assert_eq!(
                SQLite::parse_literal(&sql, ScalarFamily::Uuid.into()).unwrap(),
                Value::<SQLite>::Uuid(text.into())
            );
            let sql = value_to_sql_value(&Value::<MySql>::Uuid(text.into())).unwrap();
            assert_eq!(
                MySql::parse_literal(&sql, ScalarFamily::Uuid.into()).unwrap(),
                Value::<MySql>::Uuid(text.into())
            );
        }
    }

    /// A decimal bind spells as a numeral that reads back digit for digit,
    /// scale included, so no bind passes through a float.
    #[test]
    fn decimal_round_trips_exactly_on_every_backend() {
        fn assert_round_trip<B: Backend<Decimal = bigdecimal::BigDecimal> + SqlLiteralParse>(
            text: &str,
        ) {
            let bound = Value::<B>::Decimal(text.parse().unwrap());
            let sql = value_to_sql_value(&bound).unwrap();
            assert!(
                matches!(sql, SqlValue::Number(..)),
                "{text} spelled {sql:?}"
            );
            let read = B::parse_literal(&sql, ScalarFamily::Decimal.into()).unwrap();
            assert_eq!(read, bound, "{text}");
            // The numeral carries the scale, which decimal equality ignores.
            assert_eq!(value_to_sql_value(&read).unwrap(), sql, "{text}");
        }
        for text in [
            "0",
            "1.50",
            "-12.3400",
            "12345678901234567890.123456789",
            "0.0000000001",
            "1E+30",
        ] {
            assert_round_trip::<Postgres>(text);
            assert_round_trip::<SQLite>(text);
            assert_round_trip::<MySql>(text);
        }
    }

    /// `X'...'` renders uppercase to match sqlparser's own spelling.
    #[test]
    fn bytes_encode_is_uppercase_hex() {
        let value = Value::<Postgres>::Bytes(vec![0x0a, 0xff, 0x00]);
        match value_to_sql_value(&value).unwrap() {
            SqlValue::HexStringLiteral(s) => assert_eq!(s, "0AFF00"),
            other => panic!("expected HexStringLiteral, got {other:?}"),
        }
    }

    /// A `Missing` bind surfaces `RegisterError::BindResolution`, and a bool
    /// bind round-trips as the boolean literal, which is what
    /// `current_setting($1, $2)` under the typed API needs.
    #[test]
    fn missing_binds_stay_rejected_and_bools_round_trip() {
        assert!(matches!(
            value_to_sql_value(&Value::<Postgres>::Missing),
            Err(RegisterError::BindResolution(_))
        ));
        for bool in [true, false] {
            let sql = value_to_sql_value(&Value::<Postgres>::Bool(bool)).unwrap();
            assert_eq!(sql, SqlValue::Boolean(bool));
            assert_eq!(
                Postgres::parse_literal(&sql, ScalarFamily::Bool.into()).unwrap(),
                Value::<Postgres>::Bool(bool)
            );
        }
    }

    /// A placeholder inside a call, an `ANY` or a membership subquery is a
    /// placeholder like any other: the follow derivation counts and renumbers
    /// it past the SET binds, and resolution then reads the right bind.
    #[test]
    fn placeholders_inside_calls_and_subqueries_are_counted_renumbered_and_resolved() {
        use crate::compiler::sql_shape::extract_single_table_and_where;
        use sqlparser::dialect::PostgreSqlDialect;

        let (select, set_binds) = super::derive_update_follow_select_with_set_binds(
            "UPDATE notes SET title = $1 WHERE owner = ANY(string_to_array(current_setting($2, \
             $3), $4)) AND project_id IN (SELECT project_id FROM project_members WHERE user_id \
             = current_setting($5, $6))",
            &PostgreSqlDialect {},
        )
        .unwrap();
        assert_eq!(set_binds, 1);
        assert_eq!(
            select,
            "SELECT * FROM notes WHERE owner = ANY(string_to_array(current_setting($1, $2), $3)) \
             AND project_id IN (SELECT project_id FROM project_members WHERE user_id = \
             current_setting($4, $5))"
        );

        let stmt =
            crate::compiler::sql_shape::parse_single_statement(&select, &PostgreSqlDialect {})
                .unwrap();
        let (_, where_clause) = extract_single_table_and_where(&stmt).unwrap();
        let resolved = super::resolve_where_placeholders::<Postgres>(
            where_clause,
            &[
                Value::String("app.subjects".into()),
                Value::Bool(true),
                Value::String(",".into()),
                Value::String("app.user_id".into()),
                Value::Bool(true),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            resolved.to_string(),
            "owner = ANY(string_to_array(current_setting('app.subjects', true), ',')) AND \
             project_id IN (SELECT project_id FROM project_members WHERE user_id = \
             current_setting('app.user_id', true))"
        );
    }

    /// Compile the WHERE clause of `SELECT * FROM orders WHERE {condition}` as
    /// ClickHouse parses it, the one dialect that spells `GLOBAL IN`.
    fn compile_clickhouse_condition(condition: &str) -> Result<(), RegisterError> {
        use sql_traits::structs::ParserDB;
        use sqlparser::dialect::{ClickHouseDialect, PostgreSqlDialect};

        let database = ParserDB::parse::<PostgreSqlDialect>(
            "CREATE TABLE orders (id INT PRIMARY KEY); \
             CREATE TABLE members (order_id INT, user_id TEXT);",
        )
        .unwrap();
        let sql = format!("SELECT * FROM orders WHERE {condition}");
        let stmt = crate::compiler::sql_shape::parse_single_statement(&sql, &ClickHouseDialect {})
            .unwrap();
        let (table_name, where_clause) =
            crate::compiler::sql_shape::extract_single_table_and_where(&stmt).unwrap();
        let table_id = super::resolve_table_id::<Postgres, _>(&table_name, &database).unwrap();
        sql_predicate_vm::compile::<Postgres, _>(
            &where_clause.unwrap(),
            table_id,
            &database,
            &PostgreSqlDialect {},
            None,
        )
        .map(|_| ())
        .map_err(RegisterError::from)
    }

    /// `GLOBAL` makes a distributed ClickHouse query read the right-hand side
    /// on the initiator and broadcast it, which no backend here has, so a
    /// `GLOBAL` membership test is refused where its plain spelling compiles.
    #[test]
    fn a_global_membership_test_is_refused_where_the_plain_one_compiles() {
        let membership = "(SELECT order_id FROM members WHERE user_id = \
                          current_setting('app.user_id', true))";
        for (plain, global) in [
            (
                "id IN (1, 2)".to_string(),
                "id GLOBAL IN (1, 2)".to_string(),
            ),
            (
                "id NOT IN (1, 2)".to_string(),
                "id GLOBAL NOT IN (1, 2)".to_string(),
            ),
            (
                format!("id IN {membership}"),
                format!("id GLOBAL IN {membership}"),
            ),
        ] {
            assert!(
                compile_clickhouse_condition(&plain).is_ok(),
                "{plain} should compile"
            );
            assert!(
                matches!(
                    compile_clickhouse_condition(&global),
                    Err(RegisterError::UnsupportedSql(_))
                ),
                "{global} should be refused as an unsupported condition"
            );
        }
    }
}
