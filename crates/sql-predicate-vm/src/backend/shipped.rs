//! Split out of the former single `backend.rs`; the module boundary is now real
//! rather than a banner comment.

use super::scalar_value::{
    decode_exact_group_value, encode_mysql_component, encode_postgres_component,
    encode_sqlite_component, mysql_binary_text_rule, postgres_reproduces, single_column_rule,
    sqlite_text_rule, widen_i64_to_f64,
};
use super::{
    Backend, ColumnComparisonOf, GroupKeyEncoder, NoCustomScalars, NumericWidening, ScalarFamily,
    SqliteJson, TextRule, Value,
};
use alloc::string::ToString;
use sql_values::postgres::PgNumeric;

/// How PostgreSQL reads trailing spaces for one text comparison.
///
/// Measured on 16.11, with a `char(5)` column holding `ab` (so stored as
/// `ab   `) and a `varchar`/`text` column holding `ab   `:
///
/// | left   | right             | answer for `=`               |
/// |--------|-------------------|------------------------------|
/// | `char` | `char`            | trailing spaces ignored      |
/// | `char` | literal           | trailing spaces ignored      |
/// | `char` | `varchar`         | trailing spaces ignored      |
/// | `char` | `text`            | `char` side stripped, then exact |
/// | other  | other             | exact                        |
///
/// The `text` row is not an inconsistency: converting `char` to `text`
/// strips the padding, and `text` comparison is then exact. So a `char`
/// against `text` answers `false` for `ab` versus `ab   `, while the same
/// pair as `char` against `varchar` answers `true`.
fn postgres_trailing_spaces<V: postgres_jsonb_canonical::PgVersion + 'static>(
    comparison: &super::scalar_value::ComparisonContext<'_, Postgres<V>>,
) -> super::TrailingSpaces {
    use super::TrailingSpaces;

    let declares_char = |side: Option<&ColumnComparisonOf<Postgres<V>>>| {
        side.is_some_and(ColumnComparisonOf::<Postgres<V>>::declares_char_type)
    };
    // `text` is the one partner that keeps its own trailing spaces while
    // stripping the `char` side. A literal carries no facts and resolves
    // to the `char` side's type, so it is not this case.
    let declares_text = |side: Option<&ColumnComparisonOf<Postgres<V>>>| {
        side.is_some_and(|facts| facts.declared_type.trim().eq_ignore_ascii_case("text"))
    };

    match (
        declares_char(comparison.left),
        declares_char(comparison.right),
    ) {
        (true, true) => TrailingSpaces::BothIgnored,
        (true, false) if declares_text(comparison.right) => TrailingSpaces::LeftStripped,
        (false, true) if declares_text(comparison.left) => TrailingSpaces::RightStripped,
        (true, false) | (false, true) => TrailingSpaces::BothIgnored,
        (false, false) => TrailingSpaces::BothSignificant,
    }
}

/// Postgres backend marker, parameterised by the server major it targets.
///
/// The default covers the newest supported server. Name another, as `Postgres<Pg14>`, to
/// hold `jsonb` to what an older major accepts. Only acceptance changes, never the bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Postgres<V = postgres_jsonb_canonical::Pg18>(core::marker::PhantomData<V>);

impl<V: postgres_jsonb_canonical::PgVersion + 'static> Backend for Postgres<V> {
    fn hold_float_at_single(value: f64) -> f64 {
        super::scalar_value::at_float4(value)
    }

    /// Measured on 16.11: two float4 operands keep a float4 result, while
    /// any other pair promotes. `real * 3` has no operator, so an integer
    /// operand lands in the promoting arm.
    fn float_arithmetic_width(
        left: Option<super::scalar_value::FloatWidth>,
        right: Option<super::scalar_value::FloatWidth>,
    ) -> Option<super::scalar_value::FloatWidth> {
        use super::scalar_value::FloatWidth;

        match (left, right) {
            (Some(FloatWidth::Single), Some(FloatWidth::Single)) => Some(FloatWidth::Single),
            (Some(_), _) | (_, Some(_)) => Some(FloatWidth::Double),
            (None, None) => None,
        }
    }

    /// Measured: `real` and `float4` are float4, `double precision` and
    /// `float8` are float8.
    fn refine_declared_type(
        family: super::scalar_value::ScalarFamily,
        declared_type: &str,
    ) -> super::scalar_value::DeclaredType {
        let declared = declared_type.trim();
        let float = if ["real", "float4"]
            .iter()
            .any(|name| declared.eq_ignore_ascii_case(name))
        {
            super::scalar_value::FloatWidth::Single
        } else {
            super::scalar_value::FloatWidth::Double
        };
        super::scalar_value::declared_type_of(
            family,
            super::scalar_value::declares_sixty_four_bit_int(declared),
            float,
            super::scalar_value::declares_fixed_width_text(declared),
        )
    }

    /// Measured: PostgreSQL raises `division by zero`.
    const DIVISION_BY_ZERO: crate::vm::refusal::DivisionByZero =
        crate::vm::refusal::DivisionByZero::Fails;

    /// Measured: PostgreSQL raises `bigint out of range`.
    const INTEGER_OVERFLOW: crate::vm::refusal::IntegerOverflow =
        crate::vm::refusal::IntegerOverflow::Fails;

    /// Measured: `var_pop(x) * count(x)` is `2` exactly over the three
    /// rows whose sum of squares loses the answer.
    /// Measured: two rows of `1e308` in a `double precision` column
    /// answer `ERROR value out of range: overflow`, and two rows of
    /// `3e38` in a `real` column answer the same.
    const FLOAT_SUM_OVERFLOW: super::scalar_value::FloatSumOverflow =
        super::scalar_value::FloatSumOverflow::Raises;

    /// Measured on 16.15: `'NaN'::float8 = 'NaN'::float8` is true,
    /// `'NaN'::float8 > 1` is true, and so are `f > i`, `f > x` and
    /// `i < f` for `f = 'NaN'::float8`, `i = 1::int` and `x = 1::numeric`,
    /// since the engine widens the other operand and then applies this
    /// order.
    const FLOAT_ORDER: super::scalar_value::FloatOrder =
        super::scalar_value::FloatOrder::NanIsGreatest;

    const VARIANCE_SEED: super::scalar_value::VarianceSeed =
        super::scalar_value::VarianceSeed::EnginesOwn;

    /// Measured: `avg(int)` of 1 and 2 is `1.5000000000000000`, which is
    /// this engine's own `numeric` division of the total by the count.
    const MEAN: super::scalar_value::MeanRule = super::scalar_value::MeanRule::Exact;

    /// Measured: `sum(smallint)` and `sum(int)` are `bigint`, `sum(bigint)`
    /// and `sum(numeric)` are `numeric`, and `sum(double precision)` is a
    /// double. `numeric` stops at 131072 integer digits.
    fn sum_rule(column: super::scalar_value::DeclaredType) -> super::scalar_value::SumRule {
        use super::scalar_value::{DeclaredType, IntWidth, SumRule};

        match column {
            DeclaredType::Int(IntWidth::UpToThirtyTwo) => SumRule::Integer,
            DeclaredType::Int(IntWidth::SixtyFour) | DeclaredType::Decimal => SumRule::Decimal {
                integer_digits: Some(131_072),
            },
            // `sum(real)` is a `real` aggregate here, unlike on the other
            // two engines, so the width the column declares is the width
            // the total accumulates in.
            DeclaredType::Float(super::scalar_value::FloatWidth::Single) => SumRule::Single,
            DeclaredType::Interval => SumRule::Interval,
            _ => SumRule::Double,
        }
    }

    /// Measured: `7 / 2` is `3`, and `1::numeric / 3` is
    /// `0.33333333333333333333`, twenty digits and rounded up.
    const DIVISION: super::scalar_value::DivisionRule =
        super::scalar_value::DivisionRule::IntegersTruncate;

    /// Measured: `<=>` is `operator does not exist`.
    const NULL_SAFE_EQUALITY: super::scalar_value::NullSafeEquality =
        super::scalar_value::NullSafeEquality::DistinctFrom;

    /// Measured: `(NULL = 1) IS UNKNOWN` is true.
    const READS_IS_UNKNOWN: bool = true;

    const HAS_INTERVAL: bool = true;

    const HAS_ENUM_TYPES: bool = true;

    /// Measured: `b BETWEEN NULL AND (b - 1)` is false with `b` a `bigint`
    /// holding 9007199254740993, since the `NULL` takes the type of `b`.
    const RANGE_WITH_NULL_BOUND_COMPARES_DOUBLES: bool = false;

    /// Measured on 16 and 18: `- NULL` and `NULL + NULL`, and `-`, `*`, `/`
    /// and `%` alike, raise `operator is not unique`, while `+ NULL` and
    /// `NULL + n` are answered.
    const NULL_ARITHMETIC_IS_AMBIGUOUS: bool = true;

    /// `numeric_div`, whose scale the operands decide.
    fn decimal_quotient(
        dividend: PgNumeric,
        divisor: PgNumeric,
        _quotient: crate::bytecode::Quotient,
    ) -> Result<PgNumeric, super::DecimalQuotientError> {
        dividend.checked_div(&divisor).map_err(|error| match error {
            sql_values::postgres::NumericError::DivisionByZero => {
                super::DecimalQuotientError::DivisionByZero
            }
            _ => super::DecimalQuotientError::OutOfRange,
        })
    }

    /// Never called: this engine's `/` truncates two integers rather than
    /// answering a decimal, so the integer arm stays on
    /// [`Backend::integer_binary`].
    fn integer_quotient(
        dividend: i64,
        divisor: i64,
        _increment: super::scalar_value::DivisionPrecisionIncrement,
    ) -> Option<PgNumeric> {
        PgNumeric::from(dividend)
            .checked_div(&PgNumeric::from(divisor))
            .ok()
    }

    type Custom = NoCustomScalars<Self>;

    /// Measured: a backslash escapes.
    const LIKE_DEFAULT_ESCAPE: Option<char> = Some('\\');

    /// Measured: refused once the matcher reaches it with input still to read.
    const LIKE_DANGLING_ESCAPE: crate::vm::refusal::DanglingEscape =
        crate::vm::refusal::DanglingEscape::Fails;

    /// Measured: one character escapes, and `ESCAPE ''` is no escape.
    fn like_escape_clause(written: &str) -> Result<Option<char>, &'static str> {
        if written.is_empty() {
            return Ok(None);
        }
        one_escape_character(written)
    }

    /// PostgreSQL reads a delimited column name exactly as written, which
    /// is what makes `"Owner"` and `owner` two columns.
    const COLUMN_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::AsWritten;

    /// PostgreSQL folds unquoted written names and preserves quoted names.
    const WRITTEN_TABLE_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::AsWritten;

    /// PostgreSQL reports the schema and relation spellings it stores, which
    /// an unquoted catalog name matches folded and a quoted one as written.
    const WIRE_TABLE_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::AsWritten;

    /// PostgreSQL's catalog answers its own spelling of every type.
    const TYPE_NAMES: crate::backend::TypeNames = crate::backend::TypeNames::Postgres;

    /// PostgreSQL answers its deparse of a stored `CHECK`, with casts and
    /// rewrites the declared one does not write.
    const CHECK_TEXTS: crate::backend::CheckTexts = crate::backend::CheckTexts::Postgres;

    /// Measured on 16.11. Equality under a deterministic collation is byte
    /// equality, including for the database default, since `CREATE
    /// DATABASE` cannot select a nondeterministic collation. Ordering is
    /// the locale's and byte order does not reproduce it, so only `C` and
    /// `POSIX` are served. A `char(n)` column's padding is then handled on
    /// top, per operation: `=` and `<` ignore it, `LIKE` does not.
    fn text_rule(
        comparison: &super::scalar_value::ComparisonContext<'_, Self>,
        operation: crate::backend::TextOperation,
    ) -> crate::backend::TextResolution {
        use crate::backend::{TextOperation, TextResolution, TextRule};

        if let Some(resolution) =
            super::scalar_value::postgres_enumerated_rule(comparison, operation)
        {
            return resolution;
        }
        // Two columns naming different collations is a statement the
        // server will not run: measured, `c ("C") = p ("POSIX")` answers
        // `ERROR: could not determine which collation to use for string
        // comparison`, while `c = d` against the database default and
        // `c = 'ab'` both answer normally, because those sides yield.
        if super::scalar_value::named_collations_conflict(comparison) {
            return TextResolution::Refused {
                reason: "the operands name different collations, and PostgreSQL answers \
                         `could not determine which collation to use for string comparison`",
            };
        }
        for side in [comparison.left, comparison.right] {
            let Some(facts) = side else { continue };
            if !postgres_reproduces(facts, operation) {
                return TextResolution::NeedsRead;
            }
        }
        let rule = TextRule::EXACT;
        TextResolution::Rule(match operation {
            // `LIKE` reads the stored value, padding included: measured,
            // a `char(5)` holding `ab` does not match the pattern `ab`.
            TextOperation::Pattern => rule,
            // `ILIKE` folds, and `postgres_reproduces` has already
            // refused every collation whose folding is not ASCII-only.
            TextOperation::CaseInsensitivePattern => TextRule {
                case: crate::backend::TextCase::AsciiNoCase,
                ..rule
            },
            TextOperation::Equality | TextOperation::Ordering => {
                rule.with_spaces(postgres_trailing_spaces(comparison))
            }
        })
    }

    fn integer_binary(
        operation: crate::vm::refusal::ArithmeticOp,
        left: i64,
        right: i64,
    ) -> Result<Value<Self>, crate::vm::refusal::EvaluationRefusal> {
        crate::vm::arithmetic::checked_integer_binary(
            Self::INTEGER_OVERFLOW,
            operation,
            left,
            right,
        )
    }

    fn integer_negate(value: i64) -> Result<Value<Self>, crate::vm::refusal::EvaluationRefusal> {
        crate::vm::arithmetic::checked_integer_negate(Self::INTEGER_OVERFLOW, value)
    }

    /// Measured: a float operand puts the comparison at `double precision`
    /// width, and an integer against a decimal is exact.
    fn numeric_widening(left: ScalarFamily, right: ScalarFamily) -> Option<NumericWidening> {
        super::scalar_value::standard_numeric_widening(left, right)
    }

    fn numeric_literal_family(text: &str) -> ScalarFamily {
        if sql_values::parse_i64(text).is_some() {
            ScalarFamily::Int
        } else {
            ScalarFamily::Decimal
        }
    }

    /// An integer against a `numeric` is exact, with `NaN` above every
    /// number, and a float operand puts the pair at `double precision`.
    fn compare_cross_kind_numeric(
        left: &Value<Self>,
        right: &Value<Self>,
    ) -> Result<Option<core::cmp::Ordering>, crate::vm::refusal::EvaluationRefusal> {
        let double = |value: &Value<Self>| match value {
            Value::Int(int) => Ok(Some(widen_i64_to_f64(*int))),
            Value::Float(float) => Ok(Some(*float)),
            Value::Decimal(decimal) => numeric_as_double(decimal).map(Some),
            _ => Ok(None),
        };
        Ok(match (left, right) {
            (Value::Int(int), Value::Decimal(decimal)) => Some(decimal.cmp_integer(*int).reverse()),
            (Value::Decimal(decimal), Value::Int(int)) => Some(decimal.cmp_integer(*int)),
            (Value::Float(_), Value::Int(_) | Value::Decimal(_))
            | (Value::Int(_) | Value::Decimal(_), Value::Float(_)) => {
                match (double(left)?, double(right)?) {
                    (Some(left), Some(right)) => Self::FLOAT_ORDER.compare(left, right),
                    _ => None,
                }
            }
            _ => None,
        })
    }

    fn int_as_float(value: &i64) -> Option<f64> {
        Some(super::scalar_value::widen_i64_to_f64(*value))
    }

    /// PostgreSQL's own float rule: NaN equals NaN. IEEE, which is what
    /// `PartialOrd` on `f64` implements, says a NaN equals nothing, so
    /// `WHERE value = value` skipped the row the server returns. A
    /// `numeric` `NaN` already equals itself under [`PgNumeric`]'s own
    /// equality.
    fn scalars_equal(
        comparison: super::scalar_value::ComparisonContext<'_, Self>,
        left: &Value<Self>,
        right: &Value<Self>,
    ) -> Result<bool, crate::vm::refusal::EvaluationRefusal> {
        Ok(match (left, right) {
            (Value::Float(x), Value::Float(y)) if x.is_nan() || y.is_nan() => {
                x.is_nan() && y.is_nan()
            }
            // The rule was resolved at registration, so no collation is
            // consulted here. Its absence means the comparison came from a
            // path that carries no facts, such as extreme maintenance,
            // where byte comparison is the standing behaviour.
            (Value::String(x), Value::String(y)) => {
                comparison.text.unwrap_or(TextRule::EXACT).equal(x, y)
            }
            _ => crate::value_cmp::structural_equality(comparison, left, right)?,
        })
    }

    /// NaN is PostgreSQL's largest float: above every non-NaN value, and
    /// equal to another NaN. IEEE leaves every such pair unordered, which
    /// answered `Tri::Unknown` and dropped the row. Text ordering reads
    /// trailing spaces the same way equality does.
    fn compare_scalars(
        comparison: super::scalar_value::ComparisonContext<'_, Self>,
        left: &Value<Self>,
        right: &Value<Self>,
    ) -> Result<Option<core::cmp::Ordering>, crate::vm::refusal::EvaluationRefusal> {
        Ok(match (left, right) {
            (Value::Float(x), Value::Float(y)) => Self::FLOAT_ORDER.compare(*x, *y),
            _ => crate::value_cmp::structural_ordering(comparison, left, right)?,
        })
    }

    fn group_key_encoder(
        columns: alloc::vec::Vec<ColumnComparisonOf<Self>>,
    ) -> Option<GroupKeyEncoder<Self>> {
        let supported = columns.iter().all(|column| match column.kind.family() {
            Some(
                ScalarFamily::Int
                | ScalarFamily::Bool
                | ScalarFamily::Bytes
                | ScalarFamily::Uuid
                | ScalarFamily::Timestamp
                | ScalarFamily::TimestampTz
                | ScalarFamily::Date
                | ScalarFamily::Time
                | ScalarFamily::Float
                | ScalarFamily::Jsonb,
            ) => true,
            Some(ScalarFamily::String) => single_column_rule::<Self>(column).is_some(),
            // PostgreSQL numeric waits on Diesel #5168 for infinity support.
            Some(ScalarFamily::Decimal | ScalarFamily::Json | ScalarFamily::Interval) | None => {
                false
            }
        });
        supported.then(|| GroupKeyEncoder::new(columns, encode_postgres_component))
    }

    fn decode_group_value(
        kind: super::scalar_value::ValueKindOf<Self>,
        value: Value<Self>,
    ) -> Option<Value<Self>> {
        super::scalar_value::decode_widening_group_value(kind, value)
    }
    type Dialect = sqlparser::dialect::PostgreSqlDialect;
    type Bool = bool;
    type Int = i64;
    type Float = f64;
    type String = alloc::string::String;
    type Bytes = alloc::vec::Vec<u8>;
    type Uuid = uuid::Uuid;
    type Timestamp = chrono::NaiveDateTime;
    type TimestampTz = chrono::DateTime<chrono::Utc>;
    type Date = chrono::NaiveDate;
    type Time = chrono::NaiveTime;
    type Decimal = PgNumeric;
    type Json = serde_json::Value;
    type Jsonb = serde_json::Value;
    type JsonbVersion = V;
}

/// `numeric_float8`, which reads the `numeric`'s text as a double.
///
/// # Errors
///
/// [`crate::vm::refusal::EvaluationRefusal::DecimalOutsideFloatRange`] for a
/// finite value no double holds, which PostgreSQL raises on.
fn numeric_as_double(decimal: &PgNumeric) -> Result<f64, crate::vm::refusal::EvaluationRefusal> {
    decimal
        .to_string()
        .parse::<f64>()
        .ok()
        .filter(|double| double.is_finite() || decimal.is_infinite() || decimal.is_nan())
        .ok_or(crate::vm::refusal::EvaluationRefusal::DecimalOutsideFloatRange)
}

/// How a MySQL server compares a table or database name, which is its
/// `lower_case_table_names` setting.
///
/// The setting is fixed when the server is initialized and cannot be
/// changed afterwards, and its default differs per platform: `0` on Unix,
/// `1` on Windows, `2` on macOS. So it is not a property of MySQL that a
/// library can know, and it rides on the marker type the embedder names.
/// Read it from a server with `SELECT @@lower_case_table_names`.
///
/// Column names are not governed by it: they are case-insensitive on every
/// platform, which is what
/// [`Backend::COLUMN_NAME_CASE`](super::Backend::COLUMN_NAME_CASE) answers.
pub trait MySqlTableNameCase: 'static {
    /// The value `SELECT @@lower_case_table_names` answers.
    const LOWER_CASE_TABLE_NAMES: u8;

    /// The comparison this setting gives a table name: values `1` and `2`
    /// fold, and value `0` compares exactly, which is what makes a table
    /// created `Docs` unreachable as `docs` on a Unix server.
    const TABLE_NAME_CASE: sql_traits::structs::IdentifierCase;
}

/// `lower_case_table_names = 0`, the Unix default: a name is stored as
/// written and compared case-sensitively.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct NamesStoredAsWritten;

impl MySqlTableNameCase for NamesStoredAsWritten {
    const LOWER_CASE_TABLE_NAMES: u8 = 0;
    const TABLE_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::Exact;
}

/// `lower_case_table_names = 1`, the Windows default: a name is lowercased
/// on storage and compared case-insensitively.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct NamesStoredLowercased;

impl MySqlTableNameCase for NamesStoredLowercased {
    const LOWER_CASE_TABLE_NAMES: u8 = 1;
    const TABLE_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::Folded;
}

/// `lower_case_table_names = 2`, the macOS default: a name is stored as
/// written and lowercased at lookup, so comparison ignores case.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct NamesFoldedAtLookup;

impl MySqlTableNameCase for NamesFoldedAtLookup {
    const LOWER_CASE_TABLE_NAMES: u8 = 2;
    const TABLE_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::Folded;
}

/// MySQL backend marker, parameterised by the server's
/// `lower_case_table_names`.
///
/// The default is the Unix default, `0`, which compares table names
/// case-sensitively. Name another, as `MySql<NamesStoredLowercased>`, for a
/// server initialized the way Windows and macOS initialize theirs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MySql<C = NamesStoredAsWritten>(core::marker::PhantomData<C>);

impl<C: MySqlTableNameCase> Backend for MySql<C> {
    fn hold_float_at_single(value: f64) -> f64 {
        super::scalar_value::at_float4(value)
    }

    /// Measured on 8.4.11: `FLOAT + FLOAT + FLOAT` answers the double sum,
    /// so a float4 operand promotes and nothing is held at float4.
    fn float_arithmetic_width(
        left: Option<super::scalar_value::FloatWidth>,
        right: Option<super::scalar_value::FloatWidth>,
    ) -> Option<super::scalar_value::FloatWidth> {
        left.or(right)
            .map(|_| super::scalar_value::FloatWidth::Double)
    }

    /// Measured: MySQL's `FLOAT` is float4 and its `DOUBLE` is float8.
    fn refine_declared_type(
        family: super::scalar_value::ScalarFamily,
        declared_type: &str,
    ) -> super::scalar_value::DeclaredType {
        let declared = declared_type.trim();
        let float = if declared.eq_ignore_ascii_case("float") {
            super::scalar_value::FloatWidth::Single
        } else {
            super::scalar_value::FloatWidth::Double
        };
        super::scalar_value::declared_type_of(
            family,
            super::scalar_value::declares_sixty_four_bit_int(declared),
            float,
            super::scalar_value::declares_fixed_width_text(declared),
        )
    }

    type Custom = NoCustomScalars<Self>;

    /// Measured: a backslash escapes.
    const LIKE_DEFAULT_ESCAPE: Option<char> = Some('\\');

    /// Measured: 0 whether or not input remains, so it never raises.
    const LIKE_DANGLING_ESCAPE: crate::vm::refusal::DanglingEscape =
        crate::vm::refusal::DanglingEscape::NoMatch;

    /// Measured on 8.0.46: one ASCII character escapes, and a character
    /// outside ASCII is `ERROR 1210 Incorrect arguments to ESCAPE`. What
    /// `ESCAPE ''` means turns on the session's `NO_BACKSLASH_ESCAPES`.
    fn like_escape_clause(written: &str) -> Result<Option<char>, &'static str> {
        if written.is_empty() {
            return Err("MySQL reads `ESCAPE ''` by the session's NO_BACKSLASH_ESCAPES");
        }
        if !written.is_ascii() {
            return Err("MySQL rejects an escape character outside ASCII");
        }
        one_escape_character(written)
    }

    /// MySQL compares a column name case-insensitively whether or not it
    /// was written in backticks.
    const COLUMN_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::Folded;

    /// Written names follow the server's `lower_case_table_names` setting.
    const WRITTEN_TABLE_NAME_CASE: sql_traits::structs::IdentifierCase = C::TABLE_NAME_CASE;

    /// Reported names follow the same server setting.
    const WIRE_TABLE_NAME_CASE: sql_traits::structs::IdentifierCase = C::TABLE_NAME_CASE;

    /// A bare MySQL `FLOAT` is single precision, which PostgreSQL's names
    /// would read as double.
    const TYPE_NAMES: crate::backend::TypeNames = crate::backend::TypeNames::Declared;

    /// No MySQL live read spells a `CHECK` yet, so it keeps the declared
    /// text.
    const CHECK_TEXTS: crate::backend::CheckTexts = crate::backend::CheckTexts::Declared;

    /// Measured: MySQL answers `NULL` with warning 1365, even with
    /// `ERROR_FOR_DIVISION_BY_ZERO` in `sql_mode`, which raises on writes.
    const DIVISION_BY_ZERO: crate::vm::refusal::DivisionByZero =
        crate::vm::refusal::DivisionByZero::IsNull;

    /// Measured: MySQL raises `BIGINT value is out of range`. Its unary
    /// minus on the smallest integer promotes past `i64` instead, which is
    /// reported as a failure here rather than answered from a number this
    /// carrier cannot hold.
    const INTEGER_OVERFLOW: crate::vm::refusal::IntegerOverflow =
        crate::vm::refusal::IntegerOverflow::Fails;

    /// Measured: it answers `var_pop` and `stddev_pop` digit for digit
    /// with PostgreSQL, so it can hand back its own spread too.
    /// Measured on 8.0.46 and 8.4.11: two rows of `1e308` in a `DOUBLE`
    /// column answer `0`, and adding `-1e308` to them still answers `0`,
    /// so the total stays there once it leaves range. Its `+` operator
    /// raises `ERROR 1690` for the same pair.
    const FLOAT_SUM_OVERFLOW: super::scalar_value::FloatSumOverflow =
        super::scalar_value::FloatSumOverflow::Unmaintainable;

    /// IEEE, and reachable only in principle: measured, MySQL refuses a
    /// non-finite double on the way into a column with
    /// `ERROR 1367 Illegal double '1e400' value found during parsing`, so
    /// no `NaN` cell reaches a comparison.
    const FLOAT_ORDER: super::scalar_value::FloatOrder = super::scalar_value::FloatOrder::Ieee;

    const VARIANCE_SEED: super::scalar_value::VarianceSeed =
        super::scalar_value::VarianceSeed::EnginesOwn;

    /// Measured: `avg` over 1, 2 and 2 compares as `1.666666666`, which is
    /// this engine's own `/` applied to the total and the count, and it
    /// follows the declared increment exactly as `/` does.
    const MEAN: super::scalar_value::MeanRule = super::scalar_value::MeanRule::Exact;

    /// Measured: every integer width and every decimal sums into a decimal,
    /// `decimal(32,0)` for an `int` column and `decimal(41,0)` for a
    /// `bigint` one, and a floating column sums into a double. No bound is
    /// reachable in a `SELECT`.
    fn sum_rule(column: super::scalar_value::DeclaredType) -> super::scalar_value::SumRule {
        use super::scalar_value::{DeclaredType, SumRule};

        match column {
            DeclaredType::Int(_) | DeclaredType::Decimal => SumRule::Decimal {
                integer_digits: None,
            },
            _ => SumRule::Double,
        }
    }

    /// Measured: `7 / 2` is `3.5000` and `2 / 3` compares as
    /// `0.666666666`, truncated at a nine-digit word. MySQL spells integer
    /// division `DIV`, which is a different operator.
    const DIVISION: super::scalar_value::DivisionRule =
        super::scalar_value::DivisionRule::QuotientsAreDecimalInWords;

    /// Measured: `IS DISTINCT FROM` is `ERROR 1064`, a syntax error.
    const NULL_SAFE_EQUALITY: super::scalar_value::NullSafeEquality =
        super::scalar_value::NullSafeEquality::Spaceship;

    /// Measured: `(NULL = 1) IS UNKNOWN` is `1`.
    const READS_IS_UNKNOWN: bool = true;

    /// MySQL has no interval type, only `INTERVAL` as date arithmetic syntax.
    const HAS_INTERVAL: bool = false;

    const HAS_ENUM_TYPES: bool = false;

    /// Measured on 8.0.46: `b BETWEEN NULL AND (b - 1)` is `NULL` with `b` a
    /// `BIGINT` holding 9007199254740993, and so is the range with the bound
    /// `NULL + 0`, while `b BETWEEN 0 AND (b - 1)` is `0`.
    const RANGE_WITH_NULL_BOUND_COMPARES_DOUBLES: bool = true;

    /// Measured on 8.0.46: `(- NULL) IS NULL` and `(NULL + NULL) IS NULL`
    /// are `1`, and so are `-`, `*`, `/` and `%`.
    const NULL_ARITHMETIC_IS_AMBIGUOUS: bool = false;

    /// The quotient's scale is the engine's, resolved at registration.
    fn decimal_quotient(
        dividend: bigdecimal::BigDecimal,
        divisor: bigdecimal::BigDecimal,
        quotient: crate::bytecode::Quotient,
    ) -> Result<bigdecimal::BigDecimal, super::DecimalQuotientError> {
        crate::vm::arithmetic::quotient_by_rule(&dividend, &divisor, quotient)
    }

    /// Two integers divide to a decimal here, so both widen and take the
    /// same word quantisation any other pair takes.
    fn integer_quotient(
        dividend: i64,
        divisor: i64,
        increment: super::scalar_value::DivisionPrecisionIncrement,
    ) -> Option<bigdecimal::BigDecimal> {
        Some(crate::vm::arithmetic::integer_quotient_in_words(
            dividend, divisor, increment,
        ))
    }

    fn integer_binary(
        operation: crate::vm::refusal::ArithmeticOp,
        left: i64,
        right: i64,
    ) -> Result<Value<Self>, crate::vm::refusal::EvaluationRefusal> {
        crate::vm::arithmetic::checked_integer_binary(
            Self::INTEGER_OVERFLOW,
            operation,
            left,
            right,
        )
    }

    fn integer_negate(value: i64) -> Result<Value<Self>, crate::vm::refusal::EvaluationRefusal> {
        crate::vm::arithmetic::checked_integer_negate(Self::INTEGER_OVERFLOW, value)
    }

    /// Measured: a float operand puts the comparison at `double precision`
    /// width, and an integer against a decimal is exact.
    fn numeric_widening(left: ScalarFamily, right: ScalarFamily) -> Option<NumericWidening> {
        super::scalar_value::standard_numeric_widening(left, right)
    }

    fn numeric_literal_family(text: &str) -> ScalarFamily {
        if text.contains(['e', 'E']) {
            ScalarFamily::Float
        } else if sql_values::parse_i64(text).is_some() {
            ScalarFamily::Int
        } else {
            ScalarFamily::Decimal
        }
    }

    fn compare_cross_kind_numeric(
        left: &Value<Self>,
        right: &Value<Self>,
    ) -> Result<Option<core::cmp::Ordering>, crate::vm::refusal::EvaluationRefusal> {
        crate::backend::cross_kind_numeric_ordering(left, right)
    }

    fn int_as_float(value: &i64) -> Option<f64> {
        Some(super::scalar_value::widen_i64_to_f64(*value))
    }

    /// Measured on 8.4.11: only the binary collations are reproducible.
    /// The server default folds case and accents, and a case-sensitive UCA
    /// collation is not byte-exact either, since `utf8mb4_0900_as_cs`
    /// reports the NFC and NFD spellings of one letter equal where
    /// `utf8mb4_bin` reports them different. Every other collation, and an
    /// unnamed database default, is a database read.
    fn text_rule(
        comparison: &super::scalar_value::ComparisonContext<'_, Self>,
        operation: crate::backend::TextOperation,
    ) -> crate::backend::TextResolution {
        use crate::backend::{TextResolution, TextRule};

        // Measured: `a ILIKE 'x'` is a syntax error on 8.4.11, so there is
        // no answer to reproduce and none is offered.
        if matches!(
            operation,
            crate::backend::TextOperation::CaseInsensitivePattern
        ) {
            return TextResolution::NeedsRead;
        }
        // Two columns naming different collations: measured,
        // `b (utf8mb4_bin) = n (utf8mb4_0900_bin)` answers `ERROR 1267
        // Illegal mix of collations`, and so does any other differing
        // pair of the same charset. A column against the database default
        // resolves instead, in favour of the binary side.
        if super::scalar_value::named_collations_conflict(comparison) {
            return TextResolution::Refused {
                reason: "the operands name different collations, and MySQL answers \
                         `ERROR 1267 Illegal mix of collations`",
            };
        }
        for side in [comparison.left, comparison.right] {
            let Some(facts) = side else { continue };
            if mysql_binary_text_rule(facts).is_none() {
                return TextResolution::NeedsRead;
            }
        }
        // Both sides name the same collation or one side is a literal, so
        // either resolves the pair.
        let rule = comparison
            .left
            .or(comparison.right)
            .and_then(mysql_binary_text_rule)
            .unwrap_or(TextRule::EXACT);
        // A collation's padding is a fact about equality and ordering, not
        // about a pattern. Measured on 8.0 with a `VARCHAR` holding
        // `ab   ` under `utf8mb4_bin`, which is `PAD SPACE`: `b = 'ab'`
        // is 1 and `b LIKE 'ab'` is 0, so the pattern reads the stored
        // value with its spaces where equality does not.
        TextResolution::Rule(match operation {
            crate::backend::TextOperation::Pattern => {
                rule.with_spaces(crate::backend::TrailingSpaces::BothSignificant)
            }
            _ => rule,
        })
    }

    fn group_key_encoder(
        columns: alloc::vec::Vec<ColumnComparisonOf<Self>>,
    ) -> Option<GroupKeyEncoder<Self>> {
        let supported = columns.iter().all(|column| match column.kind.family() {
            Some(
                ScalarFamily::Int
                | ScalarFamily::Bool
                | ScalarFamily::Bytes
                | ScalarFamily::Timestamp
                | ScalarFamily::TimestampTz
                | ScalarFamily::Date
                | ScalarFamily::Time
                | ScalarFamily::Decimal,
            ) => true,
            Some(ScalarFamily::String | ScalarFamily::Uuid) => {
                single_column_rule::<Self>(column).is_some()
            }
            // MySQL 8.0 groups persisted signed zero into two groups.
            Some(
                ScalarFamily::Float
                | ScalarFamily::Json
                | ScalarFamily::Jsonb
                | ScalarFamily::Interval,
            )
            | None => false,
        });
        supported.then(|| GroupKeyEncoder::new(columns, encode_mysql_component))
    }

    fn decode_group_value(
        kind: super::scalar_value::ValueKindOf<Self>,
        value: Value<Self>,
    ) -> Option<Value<Self>> {
        super::scalar_value::decode_widening_group_value(kind, value)
    }
    type Dialect = sqlparser::dialect::MySqlDialect;
    type Bool = bool;
    type Int = i64;
    type Float = f64;
    type String = alloc::string::String;
    type Bytes = alloc::vec::Vec<u8>;
    // MySQL stores UUIDs as CHAR(36) or BINARY(16) with no native type.
    // Downstream code treats them as strings on the wire.
    type Uuid = alloc::string::String;
    type Timestamp = chrono::NaiveDateTime;
    type TimestampTz = chrono::DateTime<chrono::Utc>;
    type Date = chrono::NaiveDate;
    type Time = chrono::NaiveTime;
    type Decimal = bigdecimal::BigDecimal;
    type Json = serde_json::Value;
    // MySQL does not distinguish JSON from JSONB. Keep the type alias for
    // symmetry with Postgres so the engine surface stays uniform.
    type Jsonb = serde_json::Value;
    // Named because associated type defaults are unstable; MySQL and SQLite JSON
    // semantics never route through the PostgreSQL crate.
    type JsonbVersion = postgres_jsonb_canonical::Pg18;
}

/// SQLite backend marker.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct SQLite;

impl Backend for SQLite {
    fn hold_float_at_single(value: f64) -> f64 {
        super::scalar_value::at_float4(value)
    }

    /// SQLite has one floating type and it is float8, so no result is held
    /// at float4.
    fn float_arithmetic_width(
        left: Option<super::scalar_value::FloatWidth>,
        right: Option<super::scalar_value::FloatWidth>,
    ) -> Option<super::scalar_value::FloatWidth> {
        left.or(right)
            .map(|_| super::scalar_value::FloatWidth::Double)
    }

    /// SQLite has one floating type, `REAL`, and it is float8. Its
    /// `CHAR(n)` is advisory, stored as given, so no text type is fixed
    /// width here.
    fn refine_declared_type(
        family: super::scalar_value::ScalarFamily,
        _declared_type: &str,
    ) -> super::scalar_value::DeclaredType {
        // SQLite's one integer is 64 bits wide, whatever a column
        // declares, so every integer column resolves the same way.
        super::scalar_value::declared_type_of(
            family,
            super::scalar_value::IntWidth::SixtyFour,
            super::scalar_value::FloatWidth::Double,
            super::scalar_value::TextWidth::Varying,
        )
    }

    type Custom = NoCustomScalars<Self>;

    /// Measured: SQLite answers `NULL`.
    const DIVISION_BY_ZERO: crate::vm::refusal::DivisionByZero =
        crate::vm::refusal::DivisionByZero::IsNull;

    /// Measured: SQLite carries an overflowed integer result as a real.
    const INTEGER_OVERFLOW: crate::vm::refusal::IntegerOverflow =
        crate::vm::refusal::IntegerOverflow::PromotesToFloat;

    /// Measured: `no such function: VAR_POP`. SQLite has no variance
    /// function, so a seed there can only ask for a sum of squares.
    /// Measured: two rows of `9e307` answer `inf`, and subtracting
    /// `9e307` from them still answers `inf`, which is plain IEEE.
    const FLOAT_SUM_OVERFLOW: super::scalar_value::FloatSumOverflow =
        super::scalar_value::FloatSumOverflow::Saturates;

    /// IEEE, and likewise unreachable in practice: SQLite binds a
    /// non-finite double as `NULL`, so a comparison never sees one.
    const FLOAT_ORDER: super::scalar_value::FloatOrder = super::scalar_value::FloatOrder::Ieee;

    const VARIANCE_SEED: super::scalar_value::VarianceSeed =
        super::scalar_value::VarianceSeed::SumOfSquares;

    /// Measured: `typeof(avg(x))` is `real` for every column, and
    /// `avg` of one row of `9007199254740993` is `9.00719925474099e+15`,
    /// so the mean is inexact there and reproducing it means staying in
    /// `f64`.
    const MEAN: super::scalar_value::MeanRule = super::scalar_value::MeanRule::Double;

    /// Measured: integers sum as one 64-bit integer, answering `integer
    /// overflow` past it, and the total turns real as soon as a
    /// non-integer joins. SQLite has no decimal type, so a column
    /// declaring one carries integers or reals and follows the same rule.
    fn sum_rule(column: super::scalar_value::DeclaredType) -> super::scalar_value::SumRule {
        use super::scalar_value::{DeclaredType, SumRule};

        match column {
            DeclaredType::Int(_) => SumRule::IntegerPromotingToDouble,
            _ => SumRule::Double,
        }
    }

    /// Measured: `7 / 2` is `3`. Only the integer half of this rule can
    /// run, since SQLite has no decimal type.
    const DIVISION: super::scalar_value::DivisionRule =
        super::scalar_value::DivisionRule::IntegersTruncate;

    /// Measured: `<=>` is a syntax error.
    const NULL_SAFE_EQUALITY: super::scalar_value::NullSafeEquality =
        super::scalar_value::NullSafeEquality::DistinctFrom;

    /// Measured on 3.51: `x IS UNKNOWN` fails with `no such column: UNKNOWN`,
    /// since the word is read as a name.
    const READS_IS_UNKNOWN: bool = false;

    /// SQLite stores an `INTERVAL` column's text and compares it as text.
    const HAS_INTERVAL: bool = false;

    const HAS_ENUM_TYPES: bool = false;

    /// Measured on 3.51: `b BETWEEN NULL AND (b - 1)` is `0` with `b` an
    /// `INTEGER` holding 9007199254740993, since SQLite compares by value.
    const RANGE_WITH_NULL_BOUND_COMPARES_DOUBLES: bool = false;

    /// Measured on 3.45: `(- NULL) IS NULL` and `(NULL + NULL) IS NULL` are
    /// `1`, and so are `-`, `*`, `/` and `%`.
    const NULL_ARITHMETIC_IS_AMBIGUOUS: bool = false;

    /// SQLite decodes no decimal cell, so this states the rule it declares rather than a second one.
    fn decimal_quotient(
        dividend: bigdecimal::BigDecimal,
        divisor: bigdecimal::BigDecimal,
        quotient: crate::bytecode::Quotient,
    ) -> Result<bigdecimal::BigDecimal, super::DecimalQuotientError> {
        crate::vm::arithmetic::quotient_by_rule(&dividend, &divisor, quotient)
    }

    /// Never called: this engine's `/` truncates two integers.
    fn integer_quotient(
        dividend: i64,
        divisor: i64,
        increment: super::scalar_value::DivisionPrecisionIncrement,
    ) -> Option<bigdecimal::BigDecimal> {
        Some(crate::vm::arithmetic::integer_quotient_in_words(
            dividend, divisor, increment,
        ))
    }

    fn integer_binary(
        operation: crate::vm::refusal::ArithmeticOp,
        left: i64,
        right: i64,
    ) -> Result<Value<Self>, crate::vm::refusal::EvaluationRefusal> {
        crate::vm::arithmetic::checked_integer_binary(
            Self::INTEGER_OVERFLOW,
            operation,
            left,
            right,
        )
    }

    fn integer_negate(value: i64) -> Result<Value<Self>, crate::vm::refusal::EvaluationRefusal> {
        crate::vm::arithmetic::checked_integer_negate(Self::INTEGER_OVERFLOW, value)
    }

    /// SQLite compares an integer against a real without rounding either,
    /// measured: `9007199254740993 = 9007199254740992.0` is 0 where the
    /// other two engines answer 1. It has no decimal type, so a decimal
    /// operand has no measured rule and is not served.
    fn numeric_widening(left: ScalarFamily, right: ScalarFamily) -> Option<NumericWidening> {
        match (left, right) {
            (ScalarFamily::Int, ScalarFamily::Float) | (ScalarFamily::Float, ScalarFamily::Int) => {
                Some(NumericWidening::Exact)
            }
            _ => None,
        }
    }

    fn numeric_literal_family(text: &str) -> ScalarFamily {
        if sql_values::parse_i64(text).is_some() {
            ScalarFamily::Int
        } else {
            ScalarFamily::Float
        }
    }

    /// SQLite gives `LIKE` no default escape: a backslash in a pattern
    /// matches a backslash.
    const LIKE_DEFAULT_ESCAPE: Option<char> = None;

    /// Measured: a clause's escape ending the pattern answers 0.
    const LIKE_DANGLING_ESCAPE: crate::vm::refusal::DanglingEscape =
        crate::vm::refusal::DanglingEscape::NoMatch;

    /// Measured: one character escapes, and anything else is `ESCAPE
    /// expression must be a single character`.
    fn like_escape_clause(written: &str) -> Result<Option<char>, &'static str> {
        one_escape_character(written)
    }

    /// SQLite compares a column name case-insensitively, quoted or not.
    const COLUMN_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::Folded;

    /// SQLite folds written table names with ASCII case comparison.
    const WRITTEN_TABLE_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::Folded;

    /// SQLite reports names under the same folded comparison.
    const WIRE_TABLE_NAME_CASE: sql_traits::structs::IdentifierCase =
        sql_traits::structs::IdentifierCase::Folded;

    /// SQLite stores the declared type as written.
    const TYPE_NAMES: crate::backend::TypeNames = crate::backend::TypeNames::Declared;

    /// SQLite stores the declared `CREATE TABLE` text.
    const CHECK_TEXTS: crate::backend::CheckTexts = crate::backend::CheckTexts::Declared;

    fn compare_cross_kind_numeric(
        left: &Value<Self>,
        right: &Value<Self>,
    ) -> Result<Option<core::cmp::Ordering>, crate::vm::refusal::EvaluationRefusal> {
        crate::backend::cross_kind_numeric_ordering(left, right)
    }

    fn int_as_float(value: &i64) -> Option<f64> {
        Some(super::scalar_value::widen_i64_to_f64(*value))
    }

    /// Measured: SQLite reads both operands back as integers, a real past
    /// the integer range as the nearest end of it, and answers a real, or
    /// `NULL` for a divisor of zero. With `qty` the smallest integer,
    /// `(- qty) % 10` is `7.0` and `(qty * 2) % 10` is `-8.0`.
    fn float_remainder(dividend: &Value<Self>, divisor: &Value<Self>) -> Option<Value<Self>> {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "Rust's float to integer cast saturates at both ends, as SQLite's does"
        )]
        let integer = |value: &Value<Self>| match value {
            Value::Int(value) => Some(*value),
            Value::Float(value) => Some(*value as i64),
            _ => None,
        };
        let (dividend, divisor) = (integer(dividend)?, integer(divisor)?);
        Some(if divisor == 0 {
            Value::Null
        } else {
            // `i64::MIN % -1` is 0, where the division it implies overflows.
            Value::Float(super::scalar_value::widen_i64_to_f64(
                dividend.wrapping_rem(divisor),
            ))
        })
    }

    /// SQLite's three built-in collations are all exactly reproducible:
    /// `BINARY` compares bytes, `NOCASE` folds ASCII case only, measured
    /// as leaving a ligature alone, and `RTRIM` ignores trailing spaces.
    ///
    /// `LIKE` is the one operation that does not take the column's
    /// collation: measured, `'ABC' LIKE 'abc'` is `1` and `'Ä' LIKE 'ä'`
    /// is `0`, so it folds ASCII case whatever the column says. And there
    /// is no `ILIKE` keyword, so no case-insensitive pattern is offered.
    fn text_rule(
        comparison: &super::scalar_value::ComparisonContext<'_, Self>,
        operation: crate::backend::TextOperation,
    ) -> crate::backend::TextResolution {
        use crate::backend::TextResolution;

        if matches!(
            operation,
            crate::backend::TextOperation::CaseInsensitivePattern
        ) {
            return TextResolution::NeedsRead;
        }
        // The leftmost operand carrying a collation decides, which is
        // SQLite's own rule and not an arbitrary choice: measured on
        // 3.51.1, `nocase_col = binary_col` is 1 and `binary_col =
        // nocase_col` is 0, and a literal carries no collation, so a
        // column against one answers under the column's either way.
        //
        // The loop used to overwrite the rule per side, so the *last*
        // operand decided and the two directions answered alike.
        let mut rule = None;
        for side in [comparison.left, comparison.right] {
            let Some(facts) = side else { continue };
            let Some(resolved) = sqlite_text_rule(facts) else {
                return TextResolution::NeedsRead;
            };
            if rule.is_none() {
                rule = Some(resolved);
            }
        }
        let mut rule = rule.unwrap_or(crate::backend::TextRule::EXACT);
        if matches!(operation, crate::backend::TextOperation::Pattern) {
            rule.case = crate::backend::TextCase::AsciiNoCase;
            // `LIKE` is a function here and consults no collation at all.
            // Measured on 3.51.1 with a `TEXT COLLATE RTRIM` column
            // holding `ab   `: `r = 'ab'` is 1 and `r LIKE 'ab'` is 0.
            rule.spaces = crate::backend::TrailingSpaces::BothSignificant;
        }
        TextResolution::Rule(rule)
    }

    fn group_key_encoder(
        columns: alloc::vec::Vec<ColumnComparisonOf<Self>>,
    ) -> Option<GroupKeyEncoder<Self>> {
        let supported = columns.iter().all(|column| match column.kind.family() {
            Some(
                ScalarFamily::Int
                | ScalarFamily::Bool
                | ScalarFamily::Bytes
                | ScalarFamily::Timestamp
                | ScalarFamily::TimestampTz
                | ScalarFamily::Date
                | ScalarFamily::Time
                | ScalarFamily::Float
                | ScalarFamily::Json
                | ScalarFamily::Jsonb,
            ) => true,
            Some(ScalarFamily::String | ScalarFamily::Uuid) => {
                single_column_rule::<Self>(column).is_some()
            }
            Some(ScalarFamily::Decimal | ScalarFamily::Interval) | None => false,
        });
        supported.then(|| GroupKeyEncoder::new(columns, encode_sqlite_component))
    }
    type Dialect = sqlparser::dialect::SQLiteDialect;
    // SQLite has no native BOOL. The column-type contract stores 0 or 1
    // as INTEGER. The backend surfaces the wire type rather than inventing
    // a `bool`.
    type Bool = i64;
    type Int = i64;
    type Float = f64;
    type String = alloc::string::String;
    type Bytes = alloc::vec::Vec<u8>;
    // SQLite stores UUIDs as TEXT (36-byte hyphenated) by convention.
    type Uuid = alloc::string::String;
    // SQLite has no native temporal types. Downstream code stores dates and
    // times as ISO-8601 TEXT. `Timestamp` and related types carry parsed
    // `chrono` values after decoding.
    type Timestamp = chrono::NaiveDateTime;
    type TimestampTz = chrono::DateTime<chrono::Utc>;
    type Date = chrono::NaiveDate;
    type Time = chrono::NaiveTime;
    type Decimal = bigdecimal::BigDecimal;
    type Json = SqliteJson;

    fn decode_group_value(
        kind: super::scalar_value::ValueKindOf<Self>,
        value: Value<Self>,
    ) -> Option<Value<Self>> {
        match (kind.family(), value) {
            (Some(ScalarFamily::Bool), Value::Int(value)) => Some(Value::Bool(value)),
            (Some(ScalarFamily::Uuid), Value::String(value)) => Some(Value::Uuid(value)),
            (Some(ScalarFamily::Timestamp), Value::String(value)) => {
                super::chrono_bridge::parse_timestamp(&value).map(Value::Timestamp)
            }
            (Some(ScalarFamily::TimestampTz), Value::String(value)) => {
                super::chrono_bridge::parse_timestamp_tz(&value).map(Value::TimestampTz)
            }
            (Some(ScalarFamily::Date), Value::String(value)) => {
                super::chrono_bridge::parse_date(&value).map(Value::Date)
            }
            (Some(ScalarFamily::Time), Value::String(value)) => {
                super::chrono_bridge::parse_time(&value).map(Value::Time)
            }
            (Some(ScalarFamily::Decimal), Value::String(value)) => {
                sql_values::parse_decimal(&value).map(Value::Decimal)
            }
            (Some(ScalarFamily::Float), Value::Int(value)) => {
                Some(Value::Float(widen_i64_to_f64(value)))
            }
            (Some(ScalarFamily::Decimal), Value::Int(value)) => {
                Some(Value::Decimal(bigdecimal::BigDecimal::from(value)))
            }
            (Some(ScalarFamily::Decimal), Value::Float(value)) => {
                value.to_string().parse().ok().map(Value::Decimal)
            }
            (Some(ScalarFamily::Json), Value::String(value)) => {
                Some(Value::Json(SqliteJson::text(value)))
            }
            (Some(ScalarFamily::Json), Value::Int(value)) => {
                Some(Value::Json(SqliteJson::integer(value)))
            }
            (Some(ScalarFamily::Json), Value::Float(value)) => {
                Some(Value::Json(SqliteJson::real(value)))
            }
            (Some(ScalarFamily::Json), Value::Bytes(value)) => {
                Some(Value::Json(SqliteJson::blob(value)))
            }
            (Some(ScalarFamily::Jsonb), Value::String(value)) => {
                Some(Value::Jsonb(SqliteJson::text(value)))
            }
            (Some(ScalarFamily::Jsonb), Value::Int(value)) => {
                Some(Value::Jsonb(SqliteJson::integer(value)))
            }
            (Some(ScalarFamily::Jsonb), Value::Float(value)) => {
                Some(Value::Jsonb(SqliteJson::real(value)))
            }
            (Some(ScalarFamily::Jsonb), Value::Bytes(value)) => {
                Some(Value::Jsonb(SqliteJson::blob(value)))
            }
            (_, value) => decode_exact_group_value(kind, value),
        }
    }
    type Jsonb = SqliteJson;
    // Named because associated type defaults are unstable; MySQL and SQLite JSON
    // semantics never route through the PostgreSQL crate.
    type JsonbVersion = postgres_jsonb_canonical::Pg18;
}

/// The one character `written` spells, as every engine reads an escape.
fn one_escape_character(written: &str) -> Result<Option<char>, &'static str> {
    let mut characters = written.chars();
    match (characters.next(), characters.next()) {
        (Some(character), None) => Ok(Some(character)),
        _ => Err("an escape clause names exactly one character"),
    }
}

#[cfg(test)]
mod tests {
    use super::SQLite;
    use crate::backend::{Backend, ScalarFamily, Value, ValueKind};
    use chrono::{NaiveDate, NaiveTime};

    fn decode(family: ScalarFamily, text: &str) -> Option<Value<SQLite>> {
        SQLite::decode_group_value(ValueKind::from(family), Value::String(text.into()))
    }

    /// SQLite stores temporals and decimals as TEXT, so a group value read back parses into its family.
    #[test]
    fn sqlite_group_text_parses_into_its_family() {
        let date = NaiveDate::from_ymd_opt(2026, 1, 2).expect("a date");
        let time = NaiveTime::from_hms_opt(3, 4, 5).expect("a time");
        assert_eq!(
            decode(ScalarFamily::Timestamp, "2026-01-02 03:04:05"),
            Some(Value::Timestamp(date.and_time(time)))
        );
        assert_eq!(
            decode(ScalarFamily::TimestampTz, "2026-01-02 05:04:05+02:00"),
            Some(Value::TimestampTz(date.and_time(time).and_utc()))
        );
        assert_eq!(
            decode(ScalarFamily::Date, "2026-01-02"),
            Some(Value::Date(date))
        );
        assert_eq!(
            decode(ScalarFamily::Time, "03:04:05"),
            Some(Value::Time(time))
        );
        assert_eq!(
            decode(ScalarFamily::Decimal, "12.50"),
            Some(Value::Decimal("12.50".parse().expect("a decimal")))
        );
        for family in [
            ScalarFamily::Timestamp,
            ScalarFamily::TimestampTz,
            ScalarFamily::Date,
            ScalarFamily::Time,
            ScalarFamily::Decimal,
        ] {
            assert_eq!(decode(family, "noon"), None, "{family:?}");
        }
    }
}
