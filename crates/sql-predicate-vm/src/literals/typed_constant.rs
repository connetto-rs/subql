//! Typed constants, a cast of a literal or of `NULL` to a type, as
//! `CAST('1.5' AS numeric)`, `'1.5'::numeric` or `numeric '1.5'`, which
//! PostgreSQL folds to a value of that type before it compares it.

use crate::backend::{chrono_bridge, PgVersion, Postgres, ScalarFamily, Value};
use crate::compile::shape::MAX_EXPR_DEPTH;
use crate::CompileError;
use alloc::format;
use alloc::string::ToString;
use sql_values::postgres::{cast_literal, cast_value, BuiltinType, CastError, CastValue, Literal};
use sqlparser::ast::{CastKind, Expr, TypedString, UnaryOperator, Value as SqlValue};

/// `expr` without the parentheses around it.
fn unparenthesized(mut expr: &Expr) -> &Expr {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

/// The digits of a negated number constant, `-1.5` or `-(1.5)`.
fn negated_number(expr: &Expr) -> Option<&str> {
    let Expr::UnaryOp {
        op: UnaryOperator::Minus,
        expr,
    } = expr
    else {
        return None;
    };
    match unparenthesized(expr) {
        Expr::Value(literal) => match &literal.value {
            SqlValue::Number(digits, _) => Some(digits),
            _ => None,
        },
        _ => None,
    }
}

/// Whether `expr`, parentheses aside, is a typed constant, `CAST(x AS t)` or
/// `x::t` over a literal, `NULL` or another typed constant, or `t 'x'`.
#[must_use]
pub fn is_typed_constant(expr: &Expr) -> bool {
    typed_constant_within(expr, 0)
}

/// [`is_typed_constant`] at nesting `depth`.
fn typed_constant_within(expr: &Expr, depth: usize) -> bool {
    if depth > MAX_EXPR_DEPTH {
        return false;
    }
    match unparenthesized(expr) {
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr: operand,
            format: None,
            ..
        } => {
            let operand = unparenthesized(operand);
            matches!(operand, Expr::Value(_))
                || negated_number(operand).is_some()
                || typed_constant_within(operand, depth + 1)
        }
        Expr::TypedString(TypedString {
            uses_odbc_syntax: false,
            ..
        }) => true,
        _ => false,
    }
}

/// The type `data_type` names, refusing one PostgreSQL reads a constant of
/// under the session `TimeZone`, which the compiler is not given.
fn target_type(data_type: &sqlparser::ast::DataType) -> Result<BuiltinType, CompileError> {
    match sqlparser_expr_eval::builtin_type(data_type) {
        Some(BuiltinType::TimestampTz(_) | BuiltinType::TimeTz(_)) => {
            Err(CompileError::UnsupportedSql(format!(
                "a constant of type {data_type} is read under the session TimeZone"
            )))
        }
        Some(target) => Ok(target),
        None => Err(CompileError::UnsupportedSql(format!(
            "a constant of type {data_type} is not folded in process"
        ))),
    }
}

/// The text of a quoted literal.
fn quoted(literal: &SqlValue) -> Result<&str, CompileError> {
    super::parse_helpers::quoted_string(literal).ok_or_else(|| {
        CompileError::UnsupportedSql(format!("the literal {literal} is not folded in process"))
    })
}

/// The error PostgreSQL 18 raises where a cast raises `error`.
fn raised(error: CastError) -> CompileError {
    use sql_values::postgres::JsonbError;
    use sqlstate::pg;

    let sqlstate = match error {
        CastError::InvalidInputSyntax(
            BuiltinType::Date
            | BuiltinType::Time(_)
            | BuiltinType::Timestamp(_)
            | BuiltinType::Interval(_),
        ) => pg::INVALID_DATETIME_FORMAT,
        CastError::Jsonb(JsonbError::CodePointZero) => pg::UNTRANSLATABLE_CHARACTER,
        CastError::InvalidInputSyntax(_) | CastError::Jsonb(_) => pg::INVALID_TEXT_REPRESENTATION,
        CastError::ValueOutOfRange(_)
        | CastError::OutOfRange(_)
        | CastError::NumericFieldOverflow
        | CastError::NumericFormatOverflow => pg::NUMERIC_VALUE_OUT_OF_RANGE,
        CastError::CannotConvertNaN(_) | CastError::CannotConvertInfinity(_) => {
            pg::FEATURE_NOT_SUPPORTED
        }
        CastError::DateTimeFieldOutOfRange
        | CastError::DateOutOfRange
        | CastError::TimestampOutOfRange
        | CastError::DateOutOfRangeForTimestamp
        | CastError::IntervalOutOfRange
        | CastError::CannotConvertInfiniteIntervalToTime => pg::DATETIME_FIELD_OVERFLOW,
        CastError::TimeZoneDisplacementOutOfRange => pg::INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
        CastError::IntervalFieldValueOutOfRange => pg::INTERVAL_FIELD_OVERFLOW,
        CastError::CannotCast { .. } => pg::CANNOT_COERCE,
        CastError::CannotCastJsonb { .. } => pg::INVALID_PARAMETER_VALUE,
        _ => {
            return CompileError::UnsupportedSql(format!(
                "a constant whose cast fails with {error} is not folded in process"
            ))
        }
    };
    CompileError::ConstantRaises {
        engine: "PostgreSQL",
        sqlstate,
        message: error.to_string(),
    }
}

/// The type and the value PostgreSQL 18 folds `constant` to, `None` for a
/// typed `NULL`.
fn fold(constant: &Expr, depth: usize) -> Result<(BuiltinType, Option<CastValue>), CompileError> {
    if depth > MAX_EXPR_DEPTH {
        return Err(CompileError::UnsupportedSql(
            "Expression nesting too deep".to_string(),
        ));
    }
    match unparenthesized(constant) {
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr: operand,
            data_type,
            format: None,
        } => {
            let target = target_type(data_type)?;
            let operand = unparenthesized(operand);
            let value = if let Some(digits) = negated_number(operand) {
                Some(cast_literal(Literal::Number(&format!("-{digits}")), target))
            } else if let Expr::Value(literal) = operand {
                match &literal.value {
                    SqlValue::Null => None,
                    SqlValue::Number(digits, _) => {
                        Some(cast_literal(Literal::Number(digits), target))
                    }
                    SqlValue::Boolean(truth) => {
                        cast_value(CastValue::Boolean(*truth), target).transpose()
                    }
                    other => Some(cast_literal(Literal::Quoted(quoted(other)?), target)),
                }
            } else {
                fold(operand, depth + 1)?
                    .1
                    .and_then(|value| cast_value(value, target).transpose())
            };
            Ok((target, value.transpose().map_err(raised)?))
        }
        Expr::TypedString(TypedString {
            data_type,
            value,
            uses_odbc_syntax: false,
        }) => {
            let target = target_type(data_type)?;
            let value = cast_literal(Literal::Quoted(quoted(&value.value)?), target);
            Ok((target, Some(value.map_err(raised)?)))
        }
        other => Err(CompileError::UnsupportedSql(format!(
            "{other} is not a typed constant"
        ))),
    }
}

/// The family the VM compares a value of `target` in, or `None` for a type
/// it does not compare.
const fn compared_family(target: BuiltinType) -> Option<ScalarFamily> {
    Some(match target {
        BuiltinType::Boolean => ScalarFamily::Bool,
        BuiltinType::Smallint | BuiltinType::Integer | BuiltinType::Bigint => ScalarFamily::Int,
        BuiltinType::Numeric(_) => ScalarFamily::Decimal,
        BuiltinType::DoublePrecision => ScalarFamily::Float,
        BuiltinType::Text | BuiltinType::Varchar(_) => ScalarFamily::String,
        BuiltinType::Date => ScalarFamily::Date,
        BuiltinType::Timestamp(_) => ScalarFamily::Timestamp,
        BuiltinType::Time(_) => ScalarFamily::Time,
        BuiltinType::Interval(_) => ScalarFamily::Interval,
        BuiltinType::Jsonb => ScalarFamily::Jsonb,
        BuiltinType::Uuid => ScalarFamily::Uuid,
        _ => return None,
    })
}

/// [`crate::literals::SqlLiteralParse::typed_constant`] for PostgreSQL.
pub(super) fn postgres<V: PgVersion + 'static>(
    constant: &Expr,
) -> Result<super::TypedConstant<Postgres<V>>, CompileError> {
    use super::SqlLiteralParse;

    let (target, value) = fold(constant, 0)?;
    let family = compared_family(target).ok_or_else(|| {
        CompileError::UnsupportedSql(format!(
            "a constant of type {target} is not compared in process"
        ))
    })?;
    let Some(value) = value else {
        return Ok((family.into(), Value::Null));
    };
    let carried = match value {
        CastValue::Boolean(truth) => Some(Value::Bool(truth)),
        CastValue::Smallint(int) => Some(Value::Int(int.into())),
        CastValue::Integer(int) => Some(Value::Int(int.into())),
        CastValue::Bigint(int) => Some(Value::Int(int)),
        CastValue::Numeric(numeric) => Some(Value::Decimal(numeric)),
        CastValue::Float8(float) => Some(Value::Float(float.value())),
        CastValue::Text(text) => Some(Value::String(text)),
        CastValue::Date(date) => chrono_bridge::date_from_pg(date).map(Value::Date),
        CastValue::Timestamp(at) => chrono_bridge::timestamp_from_pg(at).map(Value::Timestamp),
        CastValue::Time(time) => chrono_bridge::time_from_pg(time).map(Value::Time),
        CastValue::Interval(span) => Some(Value::Interval(span.into())),
        CastValue::Uuid(id) => Some(Value::Uuid(uuid::Uuid::from_bytes(*id.as_bytes()))),
        CastValue::Jsonb(document) => Some(Postgres::<V>::parse_literal(
            &SqlValue::SingleQuotedString(document.to_string()),
            ScalarFamily::Jsonb.into(),
        )?),
        _ => None,
    };
    carried.map(|value| (family.into(), value)).ok_or_else(|| {
        CompileError::UnsupportedSql(format!(
            "the constant {constant} has no value the VM carries"
        ))
    })
}

#[cfg(test)]
mod tests {
    use crate::backend::{Postgres, SQLite, ScalarDecimal, Value};
    use crate::{CompileError, Tri, Vm};
    use alloc::string::String;
    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::{PostgreSqlDialect, SQLiteDialect};
    use sqlstate::pg;

    const DDL: &str = "CREATE TYPE mood AS ENUM ('happy', 'sad');
        CREATE TABLE t (
            id INT PRIMARY KEY, owner TEXT, qty INT, price NUMERIC, tenant UUID,
            active BOOLEAN, code CHAR(3), seen DATE, feeling mood
        );";

    const TENANT: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";

    /// Compile `condition` over `t` for PostgreSQL.
    fn compile(condition: &str) -> Result<crate::BytecodeProgram<Postgres>, CompileError> {
        let database = ParserDB::parse::<PostgreSqlDialect>(DDL).expect("the DDL parses");
        let table =
            crate::catalog::table_id::<Postgres, _>(&database, "t").expect("t is cataloged");
        let condition = sqlparser::parser::Parser::new(&PostgreSqlDialect {})
            .try_with_sql(condition)
            .and_then(|mut parser| parser.parse_expr())
            .expect("the condition parses");
        crate::compile::<Postgres, _>(&condition, table, &database, &PostgreSqlDialect {}, None)
            .map(|compiled| compiled.program)
    }

    /// The row `(1, owner, qty, price, tenant, true, 'ab ', 2026-12-15, 'happy')`.
    fn row(owner: &str, qty: i64, price: &str) -> [Value<Postgres>; 9] {
        [
            Value::Int(1),
            Value::String(String::from(owner)),
            Value::Int(qty),
            Value::Decimal(ScalarDecimal::parse_decimal(price).expect("a numeric")),
            Value::Uuid(uuid::Uuid::parse_str(TENANT).expect("a uuid")),
            Value::Bool(true),
            Value::String(String::from("ab ")),
            Value::Date(chrono::NaiveDate::from_ymd_opt(2026, 12, 15).expect("a date")),
            Value::String(String::from("happy")),
        ]
    }

    /// The truth `condition` answers over `row`.
    fn truth(condition: &str, row: &[Value<Postgres>]) -> Tri {
        let program = compile(condition)
            .unwrap_or_else(|error| panic!("{condition} compiles, refused with {error}"));
        Vm::new()
            .eval(&program, row)
            .expect("the row evaluates")
            .tri()
    }

    /// The SQLSTATE `condition` is refused with at compile time.
    fn raised(condition: &str) -> sqlstate::SqlState {
        match compile(condition) {
            Err(CompileError::ConstantRaises { sqlstate, .. }) => sqlstate,
            other => panic!("{condition} raises, compiled to {other:?}"),
        }
    }

    #[test]
    fn each_spelling_of_a_text_constant_compares_with_a_text_column() {
        let alice = row("alice", 1, "0");
        let bob = row("bob", 1, "0");
        for condition in [
            "owner = CAST('alice' AS TEXT)",
            "owner = 'alice'::text",
            "owner = TEXT 'alice'",
            "owner = ('alice')::text",
            "CAST('alice' AS varchar(10)) = owner",
        ] {
            assert_eq!(truth(condition, &alice), Tri::True, "{condition}");
            assert_eq!(truth(condition, &bob), Tri::False, "{condition}");
        }
    }

    /// `qty = '1.5'` raises `22P02` on PostgreSQL, which reads the untyped
    /// literal as an integer, while a `numeric` constant keeps its type and
    /// compares the column as a `numeric`.
    #[test]
    fn an_integer_column_compares_with_a_numeric_constant_as_a_numeric() {
        let one = row("alice", 1, "0");
        assert_eq!(truth("qty = CAST('1.5' AS numeric)", &one), Tri::False);
        assert_eq!(truth("qty < CAST('1.5' AS numeric)", &one), Tri::True);
        assert_eq!(truth("qty = 1.0::numeric", &one), Tri::True);
        assert_eq!(truth("qty < 1.5::double precision", &one), Tri::True);
    }

    #[test]
    fn a_numeric_constant_takes_its_modifier() {
        assert_eq!(
            truth(
                "price = CAST('1.555' AS numeric(4, 2))",
                &row("alice", 1, "1.56")
            ),
            Tri::True
        );
        assert_eq!(
            raised("price = CAST('123.4' AS numeric(3, 1))"),
            pg::NUMERIC_VALUE_OUT_OF_RANGE
        );
    }

    #[test]
    fn text_the_type_refuses_raises_the_sqlstate_postgresql_raises() {
        assert_eq!(
            raised("qty = CAST('abc' AS integer)"),
            pg::INVALID_TEXT_REPRESENTATION
        );
        assert_eq!(
            raised("qty = '1.5'::integer"),
            pg::INVALID_TEXT_REPRESENTATION
        );
        assert_eq!(
            raised("qty = CAST('99999999999' AS integer)"),
            pg::NUMERIC_VALUE_OUT_OF_RANGE
        );
        assert_eq!(
            raised("tenant = 'nope'::uuid"),
            pg::INVALID_TEXT_REPRESENTATION
        );
        assert_eq!(
            raised("seen = DATE 'yesterday-ish'"),
            pg::INVALID_DATETIME_FORMAT
        );
        assert_eq!(
            raised("seen = DATE '2026-13-01'"),
            pg::DATETIME_FIELD_OVERFLOW
        );
        assert_eq!(
            raised("active = CAST('maybe' AS boolean)"),
            pg::INVALID_TEXT_REPRESENTATION
        );
    }

    /// `current_setting('app.tenant')::uuid` with the setting read reaches
    /// the compiler as a `text` constant cast again to `uuid`.
    #[test]
    fn a_cast_of_a_typed_constant_folds_through_both_casts() {
        let tenant = row("alice", 1, "0");
        assert_eq!(
            truth(
                &format!("tenant = CAST(CAST('{TENANT}' AS text) AS uuid)"),
                &tenant
            ),
            Tri::True
        );
        assert_eq!(truth("qty = '1'::text::integer", &tenant), Tri::True);
        assert_eq!(truth("CAST(-1 AS integer) < qty", &tenant), Tri::True);
        assert_eq!(
            raised("qty = 'x'::text::integer"),
            pg::INVALID_TEXT_REPRESENTATION
        );
    }

    #[test]
    fn a_typed_null_compares_to_unknown() {
        let one = row("alice", 1, "0");
        assert_eq!(truth("qty = CAST(NULL AS integer)", &one), Tri::Unknown);
        assert_eq!(truth("CAST(NULL AS boolean)", &one), Tri::Unknown);
    }

    #[test]
    fn a_boolean_constant_reads_as_a_condition() {
        let one = row("alice", 1, "0");
        assert_eq!(truth("CAST('true' AS boolean)", &one), Tri::True);
        assert_eq!(truth("'f'::boolean OR qty = 1", &one), Tri::True);
        assert_eq!(truth("'f'::boolean AND qty = 1", &one), Tri::False);
    }

    /// PostgreSQL resolves the untyped literal to the constant's type.
    #[test]
    fn an_untyped_literal_takes_the_type_of_the_constant_beside_it() {
        let one = row("alice", 1, "0");
        assert_eq!(truth("CAST('admin' AS text) = 'admin'", &one), Tri::True);
        assert_eq!(truth("'2'::integer > 1", &one), Tri::True);
    }

    #[test]
    fn typed_constants_serve_in_and_between() {
        let one = row("alice", 1, "0");
        assert_eq!(
            truth("qty IN (CAST('1' AS integer), 2::integer)", &one),
            Tri::True
        );
        assert_eq!(
            truth("owner IN ('bob'::text, 'carol'::text)", &one),
            Tri::False
        );
        assert_eq!(
            truth(
                "qty BETWEEN CAST('0.5' AS numeric) AND CAST('1.5' AS numeric)",
                &one
            ),
            Tri::True
        );
    }

    /// Each is refused at compile time rather than compiled to an answer
    /// PostgreSQL does not give. `text = integer` and `mood = text` have no
    /// operator, `bpchar = text` casts the column to `text` and drops its
    /// padding, and a `timestamptz` constant reads its text under the session
    /// `TimeZone`.
    #[test]
    fn a_constant_postgresql_compares_otherwise_is_refused() {
        for condition in [
            "owner = CAST(1 AS integer)",
            "tenant = CAST('x' AS text)",
            "feeling = 'happy'::text",
            "code = 'ab '::text",
            "seen = CAST('2026-12-15 00:00:00+00' AS timestamptz)",
            "qty + CAST(1 AS integer) > 1",
            "qty IN (CAST('1' AS numeric))",
            "CAST(1 AS integer) = CAST(1 AS numeric)",
        ] {
            assert!(
                matches!(compile(condition), Err(CompileError::UnsupportedSql(_))),
                "{condition} compiled to {:?}",
                compile(condition)
            );
        }
    }

    #[test]
    fn a_backend_that_does_not_fold_typed_constants_refuses_them() {
        let database =
            ParserDB::parse::<SQLiteDialect>("CREATE TABLE t (id INT PRIMARY KEY, owner TEXT)")
                .expect("the DDL parses");
        let table = crate::catalog::table_id::<SQLite, _>(&database, "t").expect("t is cataloged");
        let condition = sqlparser::parser::Parser::new(&SQLiteDialect {})
            .try_with_sql("owner = CAST('alice' AS TEXT)")
            .and_then(|mut parser| parser.parse_expr())
            .expect("the condition parses");
        assert!(matches!(
            crate::compile::<SQLite, _>(&condition, table, &database, &SQLiteDialect {}, None),
            Err(CompileError::UnsupportedSql(_))
        ));
    }
}
