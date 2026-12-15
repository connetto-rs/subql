#![allow(clippy::match_same_arms)]
//! The SQL engines a program is compiled for and the values it reads.
//!
//! [`Backend`] names one SQL database (PostgreSQL, MySQL, SQLite). Each impl
//! declares:
//!
//! * The [`sqlparser::dialect::Dialect`] SQL text for that database is parsed
//!   with.
//! * A Rust type per SQL scalar (`Bool`, `Int`, `Float`, `String`, `Bytes`,
//!   `Uuid`, `Timestamp`, `TimestampTz`, `Date`, `Time`, `Decimal`, `Json`,
//!   `Jsonb`), spelling out how a value of that engine is carried.
//! * How that engine compares, orders, widens and computes over them.
//!
//! Concrete markers: [`Postgres`], [`MySql`], [`SQLite`].
//!
//! Cell state is three-valued through [`Value`]: [`Value::Missing`] for a
//! cell the row did not carry, [`Value::Null`] for SQL NULL, and a typed
//! variant for a present value.

/// The PostgreSQL majors [`Postgres`] can target, re-exported so callers naming one need
/// not depend on the canonical crate directly.
pub use postgres_jsonb_canonical::{Pg14, Pg15, Pg16, Pg17, Pg18, PgVersion};

pub mod chrono_bridge;
mod interval;
pub mod pg_text;
mod scalar_value;
mod scalars_and_backend;
mod shipped;

pub use crate::value_cmp::cross_kind_numeric_ordering;
pub use interval::Interval;
pub(crate) use scalar_value::jsonb_payloads_equal;
pub use scalar_value::{
    at_float4, declared_type_of, declares_fixed_width_text, declares_sixty_four_bit_int,
    single_column_rule, widen_i64_to_f64, Carried, ColumnCollation, ColumnComparison,
    ColumnComparisonOf, ComparisonContext, CustomScalars, DeclaredType, DivisionPrecisionIncrement,
    DivisionRule, FloatOrder, FloatSumOverflow, FloatWidth, GroupKeyEncoder, IntWidth, MeanRule,
    MySqlCollationPadding, NamedColumnCollation, NoCustom, NoCustomScalars, NullSafeEquality,
    NumericWidening, ScalarFamily, ScalarKind, ScalarKindOf, SumRule, TextCase, TextOperation,
    TextResolution, TextRule, TextWidth, TrailingSpaces, Value, ValueKind, ValueKindOf,
    VarianceSeed,
};
pub use scalars_and_backend::{
    Backend, CheckTexts, DecimalQuotientError, JsonDocument, ScalarCore, ScalarDecimal, ScalarKey,
    ScalarText, ScalarTruth, SqliteJson, SqliteJsonStorage, TypeNames,
};
pub use shipped::{
    MySql, MySqlTableNameCase, NamesFoldedAtLookup, NamesStoredAsWritten, NamesStoredLowercased,
    Postgres, SQLite,
};
