#![allow(clippy::match_same_arms)]
//! PostgreSQL backend types and generic change events.

pub use sql_predicate_vm::backend::{
    at_float4, chrono_bridge, declared_int_width, declared_type_of, declares_fixed_width_text,
    float_order, pg_text, single_column_rule, widen_i64_to_f64, Backend, Carried, ColumnCollation,
    ColumnComparison, ColumnComparisonOf, ComparisonContext, CustomScalars, DecimalQuotientError,
    DeclaredType, FloatWidth, GroupKeyEncoder, IntWidth, Interval, JsonDocument,
    NamedColumnCollation, NoCustom, NoCustomScalars, NumericWidening, NumericWidth, Pg15, Pg16,
    Pg17, Pg18, PgVersion, Postgres, ScalarCore, ScalarDecimal, ScalarFamily, ScalarKey,
    ScalarKind, ScalarKindOf, ScalarText, ScalarTruth, SumRule, TextCase, TextOperation,
    TextResolution, TextRule, TextWidth, TrailingSpaces, Value, ValueKind, ValueKindOf,
};

pub(crate) mod cdc_event;
pub(crate) mod row_kind;

pub use cdc_event::{decode_cell, encode_value_key, ArrayCell, CdcEvent, CellPresence};
pub(crate) use cdc_event::{EventRow, ResolvedEvent};
pub use row_kind::RowKind;
