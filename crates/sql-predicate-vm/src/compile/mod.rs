//! Compilation of a SQL condition over one table into a [`BytecodeProgram`].
//!
//! [`compile`] lowers a sqlparser [`Expr`] read against one table of a
//! catalog. A form the VM does not cover is refused with a [`CompileError`]
//! naming why, at compile time, so evaluation never meets it.

mod expression;
pub mod shape;
mod temporal_arithmetic;

use crate::backend::{Backend, DivisionPrecisionIncrement, ScalarFamily};
use crate::bytecode::ComparisonRef;
use crate::literals::SqlLiteralParse;
use crate::{BytecodeProgram, ColumnId, Instruction, TableId};
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use sql_traits::prelude::DatabaseLike;
use sqlparser::ast::Expr;
use sqlparser::dialect::Dialect;
use sqlparser_canonicalize::{CanonicalizeError, Canonicalizer};

/// Why a condition does not compile.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CompileError {
    /// The VM does not cover this form.
    #[error("Unsupported SQL: {0}")]
    UnsupportedSql(String),
    /// The VM cannot reproduce the engine's answer to this form, which a
    /// read on the engine itself can.
    #[error("{0}")]
    NotServedInProcess(NotServed),
    /// The engine itself will not execute this condition.
    #[error("{engine} will not execute this statement: {reason}")]
    RefusedByEngine {
        /// Which engine refuses it.
        engine: &'static str,
        /// The engine's own account of why.
        reason: String,
    },
    /// The engine raises an error folding a typed constant of the condition,
    /// as PostgreSQL raises `22P02` for `CAST('abc' AS integer)`.
    #[error("{engine} raises SQLSTATE {sqlstate} folding a constant: {message}")]
    ConstantRaises {
        /// Which engine raises it.
        engine: &'static str,
        /// The SQLSTATE the engine raises.
        sqlstate: sqlstate::SqlState,
        /// The engine's primary message.
        message: String,
    },
    /// The condition names a column the table does not have.
    #[error("Unknown column '{column}' in table {table_id}")]
    UnknownColumn {
        /// The table the condition is read against.
        table_id: TableId,
        /// The column as written.
        column: String,
    },
    /// A literal does not fit the type it is compared at.
    #[error("Type error: {0}")]
    TypeError(String),
    /// A bind placeholder was left in the condition.
    #[error("placeholder {placeholder} has no bind value in this request")]
    UnboundPlaceholder {
        /// The placeholder as the condition spells it.
        placeholder: String,
    },
    /// A membership term was recognised and still cannot be lifted.
    #[error("Membership term refused: {0}")]
    MembershipTermRefused(String),
    /// Two membership terms could not be put in canonical order.
    #[error(transparent)]
    Canonicalize(#[from] CanonicalizeError),
}

/// A form the VM cannot reproduce the engine's answer to, by cause.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum NotServed {
    /// The comparison orders a kind whose order this build cannot
    /// reproduce, `jsonb` being the one such kind today.
    #[error(
        "ordered comparison on column {column} of type {kind:?} is not reproducible in process"
    )]
    OrderNotReproducible {
        /// The compared column.
        column: ColumnId,
        /// The column's builtin kind, which is what carries no order here.
        kind: ScalarFamily,
    },
    /// The operands' collations describe a text comparison this build does
    /// not reproduce.
    #[error("column {column} compares under a collation that is not reproducible in process")]
    CollationNotReproducible {
        /// The compared column.
        column: ColumnId,
        /// The collation as the catalog names it, or `None` for the
        /// database default and for rules the catalog cannot name.
        collation: Option<String>,
    },
    /// `/` on this engine answers a decimal whose scale depends on a
    /// session setting the compiler was not given.
    #[error(
        "division on this engine needs its declared div_precision_increment, which this engine \
         was not given: pass it through with_division_precision_increment"
    )]
    DivisionPrecisionNotDeclared,
    /// The comparison names two columns of different kinds and this
    /// backend has no widening for the pair.
    #[error("columns {left} and {right} have kinds {left_kind:?} and {right_kind:?}, which are not compared in process")]
    CrossKindComparison {
        /// Left operand column.
        left: ColumnId,
        /// Left operand's builtin kind.
        left_kind: ScalarFamily,
        /// Right operand column.
        right: ColumnId,
        /// Right operand's builtin kind.
        right_kind: ScalarFamily,
    },
}

/// One membership term the compiler lifted out of a condition.
///
/// The program carries only the slot, because that is all the VM needs. The
/// caller needs the expression, to decide what the term's truth is, and the
/// columns, to read the row the term compares.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledTerm {
    /// The slot [`Instruction::TermTruth`] names, and the index into the
    /// program's `term_columns`.
    pub slot: u16,
    /// The columns of the table the term compares, in the order the
    /// condition wrote them. One column for the ordinary `IN` term, one per
    /// pair equality for the `EXISTS` spelling of a composite membership.
    pub columns: Vec<ColumnId>,
    /// The whole membership expression, `<column> IN (SELECT ...)`, the
    /// bounded `EXISTS`, or the comparison of a column to the caller.
    pub expr: Expr,
}

impl CompiledTerm {
    /// Whether this term compares the caller directly rather than through a
    /// membership subquery.
    #[must_use]
    pub fn compares_the_caller(&self) -> bool {
        shape::is_caller_comparison(&self.expr)
    }
}

/// The column tuples `terms` compare, indexed by slot.
///
/// The compiler assigns slots densely from zero, so this is a reindexing
/// rather than a search. Each entry lists the compared columns in the order
/// the condition wrote them.
#[must_use]
pub fn term_columns(terms: &[CompiledTerm]) -> Vec<Vec<ColumnId>> {
    let mut columns = alloc::vec![Vec::new(); terms.len()];
    for term in terms {
        if let Some(slot) = columns.get_mut(usize::from(term.slot)) {
            slot.clone_from(&term.columns);
        }
    }
    columns
}

/// A condition compiled: the program and the membership terms it lifted.
pub struct Compiled<B: Backend> {
    /// The program, ending in the condition's truth.
    pub program: BytecodeProgram<B>,
    /// The terms [`Instruction::TermTruth`] names, in slot order.
    pub terms: Vec<CompiledTerm>,
}

/// Compile `condition`, read against the table `table_id` of `database`.
///
/// `increment` is MySQL's `div_precision_increment`, which only an engine
/// whose `/` answers a decimal reads.
///
/// # Errors
///
/// [`CompileError`] naming why the VM does not cover the condition.
pub fn compile<B, DB>(
    condition: &Expr,
    table_id: TableId,
    database: &DB,
    dialect: &B::Dialect,
    increment: Option<DivisionPrecisionIncrement>,
) -> Result<Compiled<B>, CompileError>
where
    B: Backend + SqlLiteralParse,
    DB: DatabaseLike,
{
    let canonicalizer = Canonicalizer::new(dialect as &dyn Dialect);
    let (program, terms) = expression::compile_expression::<B, DB>(
        condition,
        table_id,
        database,
        &canonicalizer,
        increment,
    )?;
    Ok(Compiled { program, terms })
}

/// The program a condition that holds for every row compiles to.
///
/// # Errors
///
/// [`CompileError::TypeError`] when the backend cannot spell `true`.
pub fn always_true<B: Backend + SqlLiteralParse>() -> Result<BytecodeProgram<B>, CompileError> {
    let mut instructions = alloc::vec![Instruction::PushLiteral(B::parse_literal(
        &sqlparser::ast::Value::Boolean(true),
        ScalarFamily::Bool.into(),
    )?)];
    expression::wrap_bare_value_as_tri::<B>(&mut instructions, ComparisonRef::NONE)?;
    Ok(BytecodeProgram::new(instructions))
}

/// `expr`'s canonical text under `canonicalizer`.
fn normalize(expr: &Expr, canonicalizer: &Canonicalizer<'_>) -> Result<String, CompileError> {
    Ok(canonicalizer.normalize_where_clause(Some(expr))?)
}

/// Where a filter's instructions accumulate, with the membership terms lifted
/// out of it as they are met.
///
/// Derefs to the instruction vector so every `out.push(..)` and every recursive
/// call in the compiler reads as it did before terms existed. The alternative
/// was a nineteenth parameter threaded through nineteen recursive calls, which
/// is the same information carried less legibly.
struct Compiling<B: Backend> {
    out: Vec<Instruction<B>>,
    terms: Vec<CompiledTerm>,
    /// Comparison facts interned as they are needed, addressed by
    /// [`crate::bytecode::ComparisonRef`] index.
    comparisons: Vec<crate::backend::ColumnComparisonOf<B>>,
    /// MySQL's `div_precision_increment` as the deployment declared it, or
    /// `None` when it did not. Only an engine whose `/` answers a decimal
    /// reads it, and that engine refuses the operator without it.
    increment: Option<crate::backend::DivisionPrecisionIncrement>,
}

impl<B: Backend> Compiling<B> {
    const fn new(increment: Option<crate::backend::DivisionPrecisionIncrement>) -> Self {
        Self {
            out: Vec::new(),
            terms: Vec::new(),
            comparisons: Vec::new(),
            increment,
        }
    }

    /// The [`Quotient`](crate::bytecode::Quotient) a `/` compiles
    /// to under this backend, or the refusal when its rule needs a setting
    /// this engine was not given.
    fn quotient(&self) -> Result<crate::bytecode::Quotient, CompileError> {
        crate::bytecode::Quotient::resolve::<B>(self.increment)
            .map_err(CompileError::NotServedInProcess)
    }

    /// The slot for `expr`, assigning the next one if this term is new.
    ///
    /// Two structurally equal terms share a slot, because the assignment the VM
    /// evaluates is per term rather than per occurrence: the same relationship
    /// admits the same subscribers wherever the filter mentions it.
    ///
    /// The cap is what keeps the `2^k` enumeration small. Four terms is sixteen
    /// evaluations per row version, and one term, the ordinary case, is two.
    fn term_slot(&mut self, expr: &Expr, columns: Vec<ColumnId>) -> Result<u16, CompileError> {
        if let Some(existing) = self.terms.iter().find(|term| &term.expr == expr) {
            return Ok(existing.slot);
        }
        let slot = u16::try_from(self.terms.len()).unwrap_or(u16::MAX);
        if usize::from(slot) >= MAX_TERMS_PER_FILTER {
            return Err(CompileError::MembershipTermRefused(format!(
                "a filter may name at most {MAX_TERMS_PER_FILTER} membership terms, because \
                 SubQL answers each changed row for every combination of them and that is \
                 2^{MAX_TERMS_PER_FILTER} evaluations at the cap"
            )));
        }
        self.terms.push(CompiledTerm {
            slot,
            columns,
            expr: expr.clone(),
        });
        Ok(slot)
    }

    /// The slot holding `expr`'s comparison facts, interning them on first
    /// use, or `None` when `expr` names no single column or the catalog
    /// cannot classify it.
    ///
    /// Facts are deduplicated by value: two columns declaring the same type
    /// and collation compare the same way, so they share a slot.
    fn intern_comparison<DB: DatabaseLike>(
        &mut self,
        expr: &Expr,
        table_id: TableId,
        database: &DB,
    ) -> Option<u16> {
        let column = crate::literals::resolve_column_ref::<B, DB>(
            crate::literals::value_column(expr),
            table_id,
            database,
        )?;
        let facts = crate::catalog::column_comparison::<B, DB>(database, table_id, column)?;
        if let Some(slot) = self.comparisons.iter().position(|held| *held == facts) {
            return u16::try_from(slot).ok();
        }
        let slot = u16::try_from(self.comparisons.len()).ok()?;
        self.comparisons.push(facts);
        Some(slot)
    }

    /// The facts of both operands of one comparison, with its text rule
    /// resolved for `operation`, or the refusal that sends the statement
    /// to a database read.
    ///
    /// Two reasons a comparison cannot be answered in process, both
    /// resolved here so the decision is taken once, at registration:
    ///
    /// * The operand kind has no order this build reproduces. `jsonb` is
    ///   that kind: PostgreSQL's order over it is not the order of the
    ///   canonical binary form. Its equality is fine, being equivalence of
    ///   that form.
    /// * The operands' collations describe a text comparison this build
    ///   cannot reproduce, which the backend decides per operation. A
    ///   locale ordering and a case-insensitive equality are both in that
    ///   set, and answering them by byte would answer wrongly.
    fn comparison_for<DB: DatabaseLike>(
        &mut self,
        left: &Expr,
        right: &Expr,
        table_id: TableId,
        database: &DB,
        operation: crate::backend::TextOperation,
    ) -> Result<ComparisonRef, CompileError> {
        use crate::backend::TextOperation;

        let mut text_column = None;
        let mut columns = alloc::vec::Vec::with_capacity(2);
        let mut kinds = alloc::vec::Vec::with_capacity(2);
        for side in [left, right] {
            let Some(column) = crate::literals::resolve_column_ref::<B, DB>(
                crate::literals::value_column(side),
                table_id,
                database,
            ) else {
                // Arithmetic over a column carries that column's kind.
                if let Some(kind) =
                    expression::nested_column_scalar_of::<B, DB>(side, table_id, database, 0)
                        .and_then(|kind| kind.family())
                {
                    kinds.push(kind);
                }
                continue;
            };
            let kind = Self::compared_family(database, table_id, column);
            columns.push((column, kind));
            kinds.extend(kind);
            match kind {
                Some(crate::backend::ScalarFamily::Jsonb)
                    if operation == TextOperation::Ordering =>
                {
                    return Err(CompileError::NotServedInProcess(
                        crate::compile::NotServed::OrderNotReproducible {
                            column,
                            kind: crate::backend::ScalarFamily::Jsonb,
                        },
                    ));
                }
                Some(crate::backend::ScalarFamily::String) => text_column = Some(column),
                _ => {}
            }
        }

        // Two columns of different kinds: served only where this backend
        // has a widening for the pair. Nothing coerces silently, because a
        // coercion the engine does not perform is a wrong answer, and the
        // engines differ on which pairs they widen and how.
        if let [(left_column, Some(left_kind)), (right_column, Some(right_kind))] = columns[..] {
            if left_kind != right_kind && B::numeric_widening(left_kind, right_kind).is_none() {
                return Err(CompileError::NotServedInProcess(
                    crate::compile::NotServed::CrossKindComparison {
                        left: left_column,
                        left_kind,
                        right: right_column,
                        right_kind,
                    },
                ));
            }
        }

        // The same rule when a side is arithmetic over a column. SQLite gives
        // such a side no affinity, so against a text column it compares text.
        if let [left_kind, right_kind] = kinds[..] {
            if left_kind != right_kind && B::numeric_widening(left_kind, right_kind).is_none() {
                return Err(CompileError::UnsupportedSql(format!(
                    "a {left_kind:?} side is not compared with a {right_kind:?} side in process"
                )));
            }
        }

        let reference = ComparisonRef::new(
            self.intern_comparison(left, table_id, database),
            self.intern_comparison(right, table_id, database),
        );
        let Some(column) = text_column else {
            return Self::string_pair_rule(left, right, operation, reference);
        };

        let context = crate::backend::ComparisonContext {
            left: reference
                .left
                .and_then(|slot| self.comparisons.get(usize::from(slot))),
            right: reference
                .right
                .and_then(|slot| self.comparisons.get(usize::from(slot))),
            // The rule is what this call resolves; it is not an input.
            text: None,
        };
        let rule = match B::text_rule(&context, operation) {
            crate::backend::TextResolution::Rule(rule) => rule,
            // The engine will not run the statement, so neither an
            // in-process answer nor a read produces one. Reporting this
            // as not-served would promise a read that raises.
            crate::backend::TextResolution::Refused { reason } => {
                return Err(CompileError::RefusedByEngine {
                    engine: core::any::type_name::<B>(),
                    reason: reason.to_string(),
                });
            }
            crate::backend::TextResolution::NeedsRead => {
                // The named collation, when a side has one to name. No
                // `expect` here: a text column whose facts were never
                // interned is a refusal like any other, and panicking in
                // `register` would be worse than the refusal it sits
                // beside.
                let collation = reference
                    .left
                    .or(reference.right)
                    .and_then(|slot| self.comparisons.get(usize::from(slot)))
                    .and_then(|facts| match &facts.collation {
                        crate::backend::ColumnCollation::Named(collation) => {
                            Some(alloc::string::String::from(collation.name().name()))
                        }
                        crate::backend::ColumnCollation::DatabaseDefault
                        | crate::backend::ColumnCollation::Unknown
                        | crate::backend::ColumnCollation::Absent => None,
                    });
                return Err(CompileError::NotServedInProcess(
                    crate::compile::NotServed::CollationNotReproducible { column, collation },
                ));
            }
        };
        Self::check_labels(context.labels(), [left, right])?;
        Ok(reference.with_text(Some(rule)))
    }

    /// Refuses an item of `items` that is none of the labels of the
    /// enumerated type `comparison` reads, as [`Self::comparison_for`]
    /// refuses one compared item.
    pub(super) fn check_enumerated_items(
        &self,
        comparison: ComparisonRef,
        items: &[Expr],
    ) -> Result<(), CompileError> {
        let labels = [comparison.left, comparison.right]
            .into_iter()
            .flatten()
            .filter_map(|slot| self.comparisons.get(usize::from(slot)))
            .find_map(|facts| facts.labels.as_deref());
        Self::check_labels(labels, items)
    }

    /// The family `column` compares in. sql-traits gives an enumerated
    /// type no family, and its label compares as text.
    fn compared_family<DB: DatabaseLike>(
        database: &DB,
        table_id: TableId,
        column: ColumnId,
    ) -> Option<crate::backend::ScalarFamily> {
        crate::catalog::column_scalar_family(database, table_id, column).or_else(|| {
            crate::catalog::column_scalar_kind::<B, DB>(database, table_id, column)
                .and_then(|kind| kind.declared_type())
                .filter(|declared| *declared == crate::backend::DeclaredType::Enum)
                .map(crate::backend::DeclaredType::family)
        })
    }

    /// Refuses a string literal among `sides` that is none of an
    /// enumerated type's `labels`, a statement the engine answers with
    /// `invalid input value for enum`.
    fn check_labels<'side>(
        labels: Option<&[alloc::string::String]>,
        sides: impl IntoIterator<Item = &'side Expr>,
    ) -> Result<(), CompileError> {
        let Some(labels) = labels else {
            return Ok(());
        };
        for side in sides {
            if let Expr::Value(sqlparser::ast::ValueWithSpan {
                value: sqlparser::ast::Value::SingleQuotedString(literal),
                ..
            }) = crate::literals::value_column(side)
            {
                if !labels.iter().any(|label| label == literal) {
                    return Err(CompileError::RefusedByEngine {
                        engine: core::any::type_name::<B>(),
                        reason: format!(
                            "'{literal}' is no label of the enumerated type, and the engine \
                             answers `invalid input value for enum`"
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    /// Two strings with no column between them compare under the database
    /// default collation, which is what a column declaring none reads, so
    /// the backend answers them as it answers such a column.
    fn string_pair_rule(
        left: &Expr,
        right: &Expr,
        operation: crate::backend::TextOperation,
        reference: ComparisonRef,
    ) -> Result<ComparisonRef, CompileError> {
        let is_string = |side: &Expr| {
            matches!(
                crate::literals::value_column(side),
                Expr::Value(sqlparser::ast::ValueWithSpan {
                    value: sqlparser::ast::Value::SingleQuotedString(_),
                    ..
                })
            )
        };
        if !(is_string(left) && is_string(right)) {
            return Ok(reference);
        }
        let default_text = crate::backend::ColumnComparisonOf::<B> {
            kind: crate::backend::ScalarKind::Builtin(crate::backend::DeclaredType::Text(
                crate::backend::TextWidth::Varying,
            )),
            declared_type: alloc::string::String::from("text"),
            collation: crate::backend::ColumnCollation::DatabaseDefault,
            labels: None,
        };
        let context = crate::backend::ComparisonContext {
            left: Some(&default_text),
            right: None,
            text: None,
        };
        match B::text_rule(&context, operation) {
            crate::backend::TextResolution::Rule(rule) => Ok(reference.with_text(Some(rule))),
            crate::backend::TextResolution::NeedsRead
            | crate::backend::TextResolution::Refused { .. } => Err(CompileError::UnsupportedSql(
                "two strings compare under the database default collation, which the catalog \
                 does not name"
                    .into(),
            )),
        }
    }
}

impl<B: Backend> core::ops::Deref for Compiling<B> {
    type Target = Vec<Instruction<B>>;

    fn deref(&self) -> &Self::Target {
        &self.out
    }
}

impl<B: Backend> core::ops::DerefMut for Compiling<B> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.out
    }
}

/// How many membership subqueries one filter may name.
///
/// Dispatch evaluates the filter once per assignment over the terms, so the
/// cost is `2^k` per row version and the cap is what keeps it small.
pub const MAX_TERMS_PER_FILTER: usize = 4;
