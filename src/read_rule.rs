//! The read rule a registration's request folds into its filter.

use pg_diesel::model_metadata::PgTable;
use pg_diesel::PgDieselDatabase;
use rlsish::{Request, Rule};
use sql_traits::prelude::{ExpressionScope, SemanticProofs};
use sql_traits::structs::{Deployment, IdentifierCase};
use sqlparser::ast::{
    BinaryOperator, CastKind, DataType, Expr, InTarget, LikeKind, UnaryOperator, Value as SqlValue,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;
use sqlparser_canonicalize::{Canonicalizer, Site};
use sqlparser_expr_eval::predicate::{self, Matching};

use crate::RegisterError;

/// The condition `request` reads `columns` of `table` under, each clause its
/// settings settle replaced by its value, or [`None`] when no policy applies.
///
/// A read PostgreSQL refuses sees no row, so it folds as `FALSE`.
///
/// # Errors
///
/// [`RegisterError::ReadRuleRefused`] when `rlsish` cannot compose or settle
/// the rule, such as for a role the schema never declares.
pub fn read_rule(
    database: &PgDieselDatabase,
    deployment: &Deployment,
    table: &PgTable,
    columns: &[&str],
    request: &Request,
) -> Result<Option<Expr>, RegisterError> {
    let refused = |error: rlsish::Error| RegisterError::ReadRuleRefused(error.to_string());
    let rule = rlsish::read_rule(database, table, columns, &request.role)
        .and_then(|rule| rule.settled(database, deployment, table, request))
        .map_err(refused)?;
    Ok(match rule {
        Rule::Exempt => None,
        Rule::Raised(_) => Some(Expr::Value(SqlValue::Boolean(false).into())),
        Rule::Condition(condition) => Some(written_spelling(&condition, table, database)),
    })
}

/// `clause` with each subtree `replace` answers for replaced, asked top down through `AND`, `OR` and parentheses.
fn replaced(clause: &Expr, replace: &mut impl FnMut(&Expr) -> Option<Expr>) -> Expr {
    if let Some(replacement) = replace(clause) {
        return replacement;
    }
    match clause {
        Expr::BinaryOp {
            left,
            op: op @ (BinaryOperator::And | BinaryOperator::Or),
            right,
        } => Expr::BinaryOp {
            left: Box::new(replaced(left, replace)),
            op: op.clone(),
            right: Box::new(replaced(right, replace)),
        },
        Expr::Nested(inner) => Expr::Nested(Box::new(replaced(inner, replace))),
        other => other.clone(),
    }
}

/// Whether `clause` is an `AND`, an `OR` or parentheses, which [`replaced`] reads through.
const fn connective(clause: &Expr) -> bool {
    matches!(
        clause,
        Expr::BinaryOp {
            op: BinaryOperator::And | BinaryOperator::Or,
            ..
        } | Expr::Nested(_)
    )
}

/// `clause` with each comparison PostgreSQL's deparse spells respelled as
/// written, only where the semantic proofs give both spellings one canonical
/// text, so a converting cast such as `(ch)::text` on a `char` column stays.
fn written_spelling(clause: &Expr, table: &PgTable, database: &PgDieselDatabase) -> Expr {
    replaced(clause, &mut |comparison| {
        if connective(comparison) {
            return None;
        }
        Some(match without_conversions(comparison) {
            Some(respelled) if canonically_alike(&respelled, comparison, table, database) => {
                respelled
            }
            _ => comparison.clone(),
        })
    })
}

/// `comparison` without the conversions the deparse spells, or `None` when it
/// spells none.
fn without_conversions(comparison: &Expr) -> Option<Expr> {
    let respelled = match comparison {
        Expr::BinaryOp {
            left,
            op:
                op @ (BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq),
            right,
        } => Expr::BinaryOp {
            left: Box::new(bare(left)),
            op: op.clone(),
            right: Box::new(bare(right)),
        },
        Expr::AnyOp {
            left,
            compare_op: BinaryOperator::Eq,
            right,
            is_some,
        } => array_elements(right).map_or_else(
            || Expr::AnyOp {
                left: Box::new(bare(left)),
                compare_op: BinaryOperator::Eq,
                right: right.clone(),
                is_some: *is_some,
            },
            |elements| in_list(left, elements),
        ),
        Expr::In {
            expr,
            target: InTarget::List(elements),
            negated,
            global,
        } => Expr::In {
            expr: Box::new(bare(expr)),
            target: InTarget::List(elements.iter().map(bare).collect()),
            negated: *negated,
            global: *global,
        },
        Expr::BinaryOp { .. } => written_pattern_match(comparison)?,
        Expr::Like {
            negated,
            any,
            kind,
            expr,
            pattern,
            escape_char,
        } => Expr::Like {
            negated: *negated,
            any: *any,
            kind: *kind,
            expr: Box::new(bare(expr)),
            pattern: Box::new(bare(pattern)),
            escape_char: escape_char.as_ref().map(|escape| Box::new(bare(escape))),
        },
        Expr::ILike {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => Expr::ILike {
            negated: *negated,
            any: *any,
            expr: Box::new(bare(expr)),
            pattern: Box::new(bare(pattern)),
            escape_char: escape_char.as_ref().map(|escape| Box::new(bare(escape))),
        },
        _ => return None,
    };
    (respelled != *comparison).then_some(respelled)
}

/// The pattern match PostgreSQL prints as `comparison`, such as `x ~~ p`,
/// written as `LIKE`, `ILIKE` or `SIMILAR TO` with each operand without its
/// conversion.
fn written_pattern_match(comparison: &Expr) -> Option<Expr> {
    let printed = predicate::pattern_match(comparison)?;
    let negated = printed.negated;
    let expr = Box::new(bare(printed.subject));
    let pattern = Box::new(bare(printed.pattern));
    let escape_char = printed.escape.map(|escape| Box::new(bare(escape)));
    Some(match printed.matching {
        Matching::Like => Expr::Like {
            negated,
            any: false,
            kind: LikeKind::Like,
            expr,
            pattern,
            escape_char,
        },
        Matching::ILike => Expr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char,
        },
        Matching::SimilarTo => Expr::SimilarTo {
            negated,
            expr,
            pattern,
            escape_char,
        },
    })
}

/// `tested IN (elements)`, each operand without its conversion.
fn in_list(tested: &Expr, elements: &[Expr]) -> Expr {
    Expr::In {
        expr: Box::new(bare(tested)),
        target: InTarget::List(elements.iter().map(bare).collect()),
        negated: false,
        global: false,
    }
}

/// The elements of an `ARRAY[...]` constructor, under any cast and parentheses.
fn array_elements(expr: &Expr) -> Option<&[Expr]> {
    match expr {
        Expr::Array(array) => Some(&array.elem),
        Expr::Nested(inner)
        | Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr: inner,
            format: None,
            ..
        } => array_elements(inner),
        _ => None,
    }
}

/// `operand` without the casts and the parentheses around a constant or a column.
fn bare(operand: &Expr) -> Expr {
    let mut inner = operand;
    let mut numeric = false;
    while let Expr::Nested(expr)
    | Expr::Cast {
        kind: CastKind::Cast | CastKind::DoubleColon,
        expr,
        format: None,
        ..
    } = inner
    {
        if let Expr::Cast { data_type, .. } = inner {
            numeric = matches!(
                data_type,
                DataType::Numeric(_) | DataType::Decimal(_) | DataType::Dec(_)
            );
        }
        inner = expr;
    }
    if numeric {
        if let Expr::Value(value) = inner {
            if let SqlValue::SingleQuotedString(digits) = &value.value {
                if let Some(number) = number_literal(digits) {
                    return number;
                }
            }
        }
    }
    match inner {
        Expr::Value(_) | Expr::Identifier(_) | Expr::CompoundIdentifier(_) => inner.clone(),
        _ => operand.clone(),
    }
}

/// Parses one signed or unsigned number without accepting trailing SQL.
fn number_literal(digits: &str) -> Option<Expr> {
    let mut parser = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(digits)
        .ok()?;
    let expression = parser.parse_expr().ok()?;
    let unsigned = match &expression {
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => expr.as_ref(),
        other => other,
    };
    (matches!(unsigned, Expr::Value(value) if matches!(value.value, SqlValue::Number(..)))
        && parser.peek_token().token == Token::EOF)
        .then_some(expression)
}

/// Whether `respelled` and `deparsed` canonicalize alike over `table`.
fn canonically_alike(
    respelled: &Expr,
    deparsed: &Expr,
    table: &PgTable,
    database: &PgDieselDatabase,
) -> bool {
    let canonical = |expr: &Expr| {
        let scope = ExpressionScope::Table(table);
        SemanticProofs::for_expression(expr, &scope, database, IdentifierCase::Folded)
            .ok()
            .and_then(|mut proofs| {
                Canonicalizer::normalize_with_context(
                    &PostgreSqlDialect {},
                    expr,
                    &mut proofs.view(),
                    Site::Value,
                )
                .ok()
            })
    };
    canonical(respelled).is_some_and(|text| canonical(deparsed).is_some_and(|other| text == other))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;

    use rlsish::Request;
    use sql_traits::structs::{Deployment, SessionSetting};
    use sqlparser::ast::{Expr, Value};

    use crate::access_rules::AccessRules;
    use crate::backend::Postgres;
    use crate::catalog_helpers;

    /// A table the role reads without row security adds nothing to the
    /// filter, and one the role may not read at all admits no row, as
    /// PostgreSQL refuses the read.
    #[test]
    fn an_open_table_adds_nothing_and_an_unreadable_one_admits_no_row() {
        let database = crate::testdb::database(
            "CREATE ROLE reader;
             CREATE TABLE open(id INTEGER PRIMARY KEY);
             CREATE TABLE closed(id INTEGER PRIMARY KEY);
             GRANT SELECT ON open TO reader;",
        );
        let deployment =
            Deployment::new("reader", ["reader"], Vec::<SessionSetting>::new()).unwrap();
        let request = Request {
            role: "reader".into(),
            settings: BTreeMap::new(),
        };
        let rule = |name: &str| {
            let table = catalog_helpers::table_id::<Postgres>(&database, name).unwrap();
            AccessRules::Served(&database)
                .read_rule(&deployment, table, &["\"id\""], &request)
                .unwrap()
        };
        assert_eq!(rule("open"), None);
        assert_eq!(
            rule("closed"),
            Some(Expr::Value(Value::Boolean(false).into()))
        );
    }
}
