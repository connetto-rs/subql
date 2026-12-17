#![allow(clippy::match_same_arms)]
//! PostgreSQL backend types and generic change events.

use crate::checkpoint::Checkpoint;
use crate::types::{ColumnId, EventKind, TableId};
use sql_traits::prelude::DatabaseLike;

pub use sql_predicate_vm::backend::{
    at_float4, chrono_bridge, cross_kind_numeric_ordering, declared_int_width, declared_type_of,
    declares_fixed_width_text, pg_text, single_column_rule, widen_i64_to_f64, Backend, Carried,
    CheckTexts, ColumnCollation, ColumnComparison, ColumnComparisonOf, ComparisonContext,
    CustomScalars, DecimalQuotientError, DeclaredType, DivisionRule, FloatOrder, FloatSumOverflow,
    FloatWidth, GroupKeyEncoder, IntWidth, Interval, JsonDocument, MeanRule, NamedColumnCollation,
    NoCustom, NoCustomScalars, NullSafeEquality, NumericWidening, NumericWidth, Pg14, Pg15, Pg16,
    Pg17, Pg18, PgVersion, Postgres, ScalarCore, ScalarDecimal, ScalarFamily, ScalarKey,
    ScalarKind, ScalarKindOf, ScalarText, ScalarTruth, SumRule, TextCase, TextOperation,
    TextResolution, TextRule, TextWidth, TrailingSpaces, TypeNames, Value, ValueKind, ValueKindOf,
    VarianceSeed,
};

pub(crate) mod cdc_event;
pub(crate) mod row_kind;

pub use cdc_event::{decode_cell, encode_value_key, ArrayCell, CdcEvent, CellPresence};
pub(crate) use cdc_event::{EventRow, ResolvedEvent};
pub use row_kind::RowKind;
