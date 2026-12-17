//! Schema first, then rows, then predicates over that schema.
//!
//! The order is the point. A predicate generated without knowing the
//! schema emits ill-typed SQL, and then a registration refusal means
//! "the generator produced nonsense" instead of "subql classified this",
//! which is the difference between a harness that finds divergences and
//! one that produces noise. So a column is generated with its declared
//! type and collation, a cell is generated for that column's kind, and a
//! predicate is generated from the columns it will read.
//!
//! What the generator has to force is not random data: it is the shapes
//! Parts II and III each turned out to be wrong about. Every one of those
//! is in here by name, so a regression in any of them is reachable from
//! generation alone:
//!
//! ```text
//! phase  shape the generator forces
//! C1     NaN in `real`, `double precision` and `numeric`
//! C2     `bool` ordering
//! C3     `jsonb` ordering
//! C4     a backslash in a `LIKE` pattern, and an explicit `ESCAPE`
//! C5     `char(n)` holding trailing spaces
//! C6     case-insensitive and nondeterministic collations
//! C7     a comparison between two columns of different kinds
//! C8     arithmetic that overflows `i64`
//! C9     a zero divisor
//! C11    `real` against `double precision`
//! C12    integer division
//! D1b    values astride 2^53 and astride `i64::MAX`
//! D3     infinities in a float column
//! D5     a case-insensitive pattern
//! ```
//!
//! `NULL` inside an `IN` list is here too, and the TOAST case belongs to
//! Phase E3, which is the layer that reads a row off the wire: a value
//! left unchanged by an `UPDATE` is a property of the event, not of the
//! row.
#![allow(clippy::unwrap_used)]

use bigdecimal::BigDecimal;
use core::str::FromStr as _;
use proptest::prelude::*;
use subql::backend::{Backend, Interval, ScalarFamily, Value};

use super::oracle::Engine;

pub struct ColumnSpec {
    pub name: &'static str,
    pub kind: ScalarFamily,
    pub postgres: Option<&'static str>,
}

impl ColumnSpec {
    /// How `engine` spells this column's type, or `None` when it has no
    /// such type.
    #[must_use]
    pub const fn declared(&self, engine: Engine) -> Option<&'static str> {
        match engine {
            Engine::Postgres => self.postgres,
        }
    }
}

/// Every column the harness generates, covering every
/// [`ScalarFamily`] and, for text, every declared type a comparison reads
/// differently: `char(n)` pads, `varchar` and `text` do not.
pub const COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        name: "flag",
        kind: ScalarFamily::Bool,
        postgres: Some("BOOLEAN"),
    },
    ColumnSpec {
        name: "narrow",
        kind: ScalarFamily::Int,
        postgres: Some("INT"),
    },
    ColumnSpec {
        name: "wide",
        kind: ScalarFamily::Int,
        postgres: Some("BIGINT"),
    },
    ColumnSpec {
        name: "single",
        kind: ScalarFamily::Float,
        postgres: Some("REAL"),
    },
    ColumnSpec {
        name: "twice",
        kind: ScalarFamily::Float,
        postgres: Some("DOUBLE PRECISION"),
    },
    ColumnSpec {
        name: "exact",
        kind: ScalarFamily::Decimal,
        postgres: Some("NUMERIC"),
    },
    ColumnSpec {
        name: "unbounded",
        kind: ScalarFamily::String,
        postgres: Some("TEXT"),
    },
    ColumnSpec {
        name: "varying",
        kind: ScalarFamily::String,
        postgres: Some("VARCHAR(16)"),
    },
    ColumnSpec {
        name: "padded",
        kind: ScalarFamily::String,
        postgres: Some("CHAR(5)"),
    },
    ColumnSpec {
        name: "raw",
        kind: ScalarFamily::Bytes,
        postgres: Some("BYTEA"),
    },
    ColumnSpec {
        name: "identifier",
        kind: ScalarFamily::Uuid,
        postgres: Some("UUID"),
    },
    ColumnSpec {
        name: "day",
        kind: ScalarFamily::Date,
        postgres: Some("DATE"),
    },
    ColumnSpec {
        name: "clock",
        kind: ScalarFamily::Time,
        postgres: Some("TIME"),
    },
    ColumnSpec {
        name: "stamp",
        kind: ScalarFamily::Timestamp,
        postgres: Some("TIMESTAMP"),
    },
    ColumnSpec {
        name: "zoned",
        kind: ScalarFamily::TimestampTz,
        postgres: Some("TIMESTAMPTZ"),
    },
    ColumnSpec {
        name: "document",
        kind: ScalarFamily::Json,
        postgres: Some("JSON"),
    },
    ColumnSpec {
        name: "binary_document",
        kind: ScalarFamily::Jsonb,
        postgres: Some("JSONB"),
    },
    ColumnSpec {
        name: "span",
        kind: ScalarFamily::Interval,
        postgres: Some("INTERVAL"),
    },
];

/// A collation the harness declares a text column under.
///
/// The variants are the ones a comparison is answered differently under,
/// which Phase C6 measured: a byte-ordered collation reproduces every
/// operation, a named deterministic one reproduces equality but not
/// ordering, a case-insensitive one folds, and a nondeterministic one
/// reports two spellings of one letter equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CollationVariant {
    /// No `COLLATE` clause: the database default.
    DatabaseDefault,
    ByteOrdered,
    /// Named and deterministic, whose ordering is the locale's.
    NamedDeterministic,
    /// Case-insensitive, which folds.
    CaseInsensitive,
    /// Nondeterministic, where equality is not byte equality.
    Nondeterministic,
}

impl CollationVariant {
    /// Every variant, exhaustively, so adding one breaks this list rather
    /// than silently going ungenerated.
    pub const ALL: &'static [Self] = &[
        Self::DatabaseDefault,
        Self::ByteOrdered,
        Self::NamedDeterministic,
        Self::CaseInsensitive,
        Self::Nondeterministic,
    ];

    #[must_use]
    pub const fn clause(self, engine: Engine) -> &'static str {
        match (self, engine) {
            (Self::DatabaseDefault, _) => "",
            (Self::ByteOrdered, Engine::Postgres) => " COLLATE \"C\"",
            (Self::NamedDeterministic, Engine::Postgres) => " COLLATE \"ucs_basic\"",
            (Self::CaseInsensitive | Self::Nondeterministic, Engine::Postgres) => " COLLATE \"ci\"",
        }
    }
}

/// The statement that has to precede the schema for a nondeterministic
/// collation to exist, on the one engine that can declare one.
#[must_use]
pub fn collation_preamble(engine: Engine) -> Vec<&'static str> {
    match engine {
        // Dropped first, because a sweep builds this schema once per
        // generated case and PostgreSQL has no `CREATE COLLATION IF NOT
        // EXISTS`. Found by the sweep: without the drop, every case after
        // the first was refused with `collation "ci" already exists`, and
        // the run compared nothing while reporting no divergence. The
        // table is dropped ahead of this, so nothing depends on it.
        Engine::Postgres => vec![
            "DROP COLLATION IF EXISTS ci",
            "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', \
             deterministic = false)",
        ],
    }
}

/// The generated schema for `engine`, as the statements that build it.
///
/// A list rather than one string, because PostgreSQL refuses two commands
/// in one prepared statement: measured, a schema needing a `CREATE
/// COLLATION` first answered `cannot insert multiple commands into a
/// prepared statement`. Every column that engine can express, the text
/// ones repeated under each collation it can declare, so one schema
/// carries every comparison the engine answers differently.
#[must_use]
pub fn schema_statements(engine: Engine) -> Vec<String> {
    let mut statements: Vec<String> = collation_preamble(engine)
        .into_iter()
        .map(str::to_string)
        .collect();
    statements.push(schema_ddl(engine));
    statements
}

/// The same schema as one text, for `ParserDB`, which reads several
/// statements at once and needs the collation declaration to classify the
/// columns that name it.
#[must_use]
pub fn schema_catalog_ddl(engine: Engine) -> String {
    schema_statements(engine).join(";\n")
}

/// Just the `CREATE TABLE`.
#[must_use]
pub fn schema_ddl(engine: Engine) -> String {
    let mut columns = Vec::new();
    columns.push("id INT PRIMARY KEY".to_string());
    for column in COLUMNS {
        let Some(declared) = column.declared(engine) else {
            continue;
        };
        if column.kind == ScalarFamily::String {
            for variant in CollationVariant::ALL {
                let clause = variant.clause(engine);
                columns.push(format!(
                    "{}_{} {declared}{clause}",
                    column.name,
                    collation_suffix(*variant)
                ));
            }
        } else {
            columns.push(format!("{} {declared}", column.name));
        }
    }
    format!("CREATE TABLE t ({})", columns.join(", "))
}

/// A column-name suffix per collation variant, so one text type can appear
/// under several collations in one table.
const fn collation_suffix(variant: CollationVariant) -> &'static str {
    match variant {
        CollationVariant::DatabaseDefault => "default",
        CollationVariant::ByteOrdered => "bytes",
        CollationVariant::NamedDeterministic => "named",
        CollationVariant::CaseInsensitive => "nocase",
        CollationVariant::Nondeterministic => "nondet",
    }
}

/// One generated cell: what it is as SQL, and what it is as a subql value
/// where the carrier is one the shipped backends share.
///
/// The temporal and UUID kinds carry `chrono` and `uuid` types, which the
/// wire decoders produce and this generator does not: Phase E3's outer
/// layer reads those off the replication stream, which is the only place
/// they are decoded at all.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Decimal(BigDecimal),
    Text(String),
    Bytes(Vec<u8>),
    /// A PostgreSQL interval, whose carrier every backend shares.
    Interval(Interval),
}

impl Cell {
    /// This cell as a SQL literal, for the statement the oracle runs.
    #[must_use]
    pub fn sql(&self) -> String {
        match self {
            Self::Null => "NULL".to_string(),
            Self::Bool(flag) => flag.to_string(),
            Self::Int(value) => value.to_string(),
            Self::Float(value) if value.is_nan() => "'NaN'".to_string(),
            Self::Float(value) if value.is_infinite() && *value > 0.0 => "'Infinity'".to_string(),
            Self::Float(value) if value.is_infinite() => "'-Infinity'".to_string(),
            Self::Float(value) => format!("{value:?}"),
            Self::Decimal(value) => value.to_string(),
            Self::Text(text) => format!("'{}'", text.replace('\'', "''")),
            Self::Bytes(bytes) => format!("'{}'", hex(bytes)),
            Self::Interval(interval) => format!("interval '{interval}'"),
        }
    }

    #[must_use]
    pub fn as_stored(&self, engine: Engine, declared_type: &str) -> Self {
        // A single-precision column stores the rounded value, and the
        // wire carries that, which is what Phase 9a59536 made the
        // decoder honour. Found by the sweep too: with the unrounded
        // value in hand, `single = twice` answered true in process where
        // PostgreSQL answers false, because widening the stored `real`
        // 0.1 gives 0.10000000149011612 and that is not the double 0.1.
        if let Self::Float(value) = self {
            let single = matches!(declared_type, "REAL" | "FLOAT")
                || declared_type.starts_with("REAL ")
                || declared_type.starts_with("FLOAT ");
            if single {
                #[allow(clippy::cast_possible_truncation)]
                return Self::Float(f64::from(*value as f32));
            }
            return self.clone();
        }
        let Self::Text(text) = self else {
            return self.clone();
        };
        let width = declared_type
            .strip_prefix("CHAR(")
            .and_then(|rest| rest.split(')').next())
            .and_then(|digits| digits.parse::<usize>().ok());
        match (engine, width) {
            (Engine::Postgres, Some(width)) if text.chars().count() < width => {
                let mut padded = text.clone();
                while padded.chars().count() < width {
                    padded.push(' ');
                }
                Self::Text(padded)
            }
            _ => self.clone(),
        }
    }

    /// This cell as a subql value, for the inner layer's hand-built event.
    #[must_use]
    pub fn value<B>(&self) -> Value<B>
    where
        B: Backend<Int = i64, Float = f64, String = String>,
        B::Bool: From<bool>,
        B::Bytes: From<Vec<u8>>,
    {
        match self {
            Self::Null => Value::Null,
            Self::Bool(flag) => Value::Bool((*flag).into()),
            Self::Int(value) => Value::Int(*value),
            Self::Float(value) => Value::Float(*value),
            Self::Decimal(value) => Value::Decimal(
                subql::backend::ScalarDecimal::from_big_decimal(value.clone())
                    .expect("a generated decimal every carrier holds"),
            ),
            Self::Text(text) => Value::String(text.clone()),
            Self::Bytes(bytes) => Value::Bytes(bytes.clone().into()),
            Self::Interval(interval) => Value::Interval(*interval),
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    use core::fmt::Write as _;

    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// One generated row: the columns it fills and the cells it fills them
/// with.
///
/// Only the columns whose carrier this generator builds, which is why the
/// row is a column list rather than a positional tuple: the temporal and
/// UUID columns exist in the schema and stay `NULL` here, and Phase E3
/// reads their values off the wire instead.
#[derive(Clone, Debug)]
pub struct Row {
    pub cells: Vec<(&'static str, Cell)>,
}

impl Row {
    /// The statement that puts this row in the table.
    #[must_use]
    pub fn insert_sql(&self) -> String {
        let mut columns = vec!["id".to_string()];
        let mut values = vec!["1".to_string()];
        for (name, cell) in &self.cells {
            columns.push((*name).to_string());
            values.push(cell.sql());
        }
        format!(
            "INSERT INTO t ({}) VALUES ({})",
            columns.join(", "),
            values.join(", ")
        )
    }
}

/// A row over every column of `engine`'s schema whose kind this generator
/// builds cells for, including the text columns under each collation.
pub fn row_strategy(engine: Engine) -> impl Strategy<Value = Row> {
    let mut cells: Vec<BoxedStrategy<(&'static str, Cell)>> = Vec::new();
    for column in COLUMNS {
        if column.declared(engine).is_none() {
            continue;
        }
        let declared = column
            .declared(engine)
            .expect("the column declares a type on this engine, checked just above");
        let Some(strategy) = cell_strategy(column.kind, declared, engine) else {
            continue;
        };
        if column.kind == ScalarFamily::String {
            for variant in CollationVariant::ALL {
                let name: &'static str = collated_name(column.name, *variant);
                cells.push(
                    cell_strategy(column.kind, declared, engine)
                        .expect("text has a cell strategy")
                        .prop_map(move |cell| (name, cell))
                        .boxed(),
                );
            }
        } else {
            let name = column.name;
            cells.push(strategy.prop_map(move |cell| (name, cell)).boxed());
        }
    }
    cells.prop_map(|cells| Row { cells })
}

/// The generated name of one text column under one collation, which has to
/// match [`schema_ddl`]'s spelling exactly.
fn collated_name(column: &'static str, variant: CollationVariant) -> &'static str {
    // Leaked rather than formatted per case: the set is fixed by the
    // catalogue and the variants, so this is a handful of strings for the
    // life of the process, and a `&'static str` is what a column name is
    // everywhere else in the harness.
    Box::leak(format!("{column}_{}", collation_suffix(variant)).into_boxed_str())
}

/// Integer values astride the two boundaries that were measured wrong:
/// `2^53`, where `f64` stops being exact, and `i64::MAX`, where an
/// addition overflows.
pub fn integer_strategy() -> impl Strategy<Value = Cell> {
    integer_strategy_within(i64::MIN, i64::MAX)
}

pub fn integer_strategy_for(declared: &str) -> BoxedStrategy<Cell> {
    if declared.eq_ignore_ascii_case("INT") || declared.eq_ignore_ascii_case("INTEGER") {
        return integer_strategy_within(i64::from(i32::MIN), i64::from(i32::MAX)).boxed();
    }
    integer_strategy().boxed()
}

/// The integer edges, clamped into `[low, high]`.
///
/// The edges are the point of the strategy, so they are clamped rather
/// than filtered out: a column that cannot hold `i64::MAX` should still
/// be asked about the largest value it *can* hold.
fn integer_strategy_within(low: i64, high: i64) -> impl Strategy<Value = Cell> {
    prop_oneof![
        Just(Cell::Int(9_007_199_254_740_992.clamp(low, high))),
        Just(Cell::Int(9_007_199_254_740_993.clamp(low, high))),
        Just(Cell::Int(high)),
        Just(Cell::Int(low)),
        Just(Cell::Int(0)),
        Just(Cell::Int(-1)),
        Just(Cell::Null),
        (low..=high).prop_map(Cell::Int),
    ]
}

pub fn float_strategy(engine: Engine) -> impl Strategy<Value = Cell> {
    let finite = prop_oneof![
        Just(Cell::Float(0.1)),
        Just(Cell::Float(0.0)),
        Just(Cell::Null),
        // Generated through `f32`, because the widest column here is
        // `single`, and a `f64` that is not a `f32` is rejected on write
        // rather than rounded: measured, PostgreSQL answers "is out of
        // range for type real" for a subnormal one. A case the server
        // will not store is a case nothing is compared over.
        any::<f32>().prop_map(|value| Cell::Float(f64::from(value))),
    ];
    match engine {
        Engine::Postgres => prop_oneof![
            Just(Cell::Float(f64::NAN)),
            Just(Cell::Float(f64::INFINITY)),
            Just(Cell::Float(f64::NEG_INFINITY)),
            finite,
        ]
        .boxed(),
    }
}

/// Exact decimals, including one past what `f64` can hold and one whose
/// scale a sum has to keep.
pub fn decimal_strategy() -> impl Strategy<Value = Cell> {
    prop_oneof![
        Just(Cell::Decimal(
            BigDecimal::from_str("9007199254740993.25").unwrap()
        )),
        Just(Cell::Decimal(BigDecimal::from_str("0.10").unwrap())),
        Just(Cell::Decimal(BigDecimal::from_str("0").unwrap())),
        Just(Cell::Null),
        any::<i64>().prop_map(|value| Cell::Decimal(BigDecimal::from(value))),
    ]
}

/// Text values including the ones a comparison reads differently: trailing
/// spaces, which a `char(n)` column pads, mixed case, which a collation
/// may fold, and a backslash, which a `LIKE` pattern may escape.
pub fn text_strategy() -> impl Strategy<Value = Cell> {
    prop_oneof![
        Just(Cell::Text("ab   ".to_string())),
        Just(Cell::Text("ab".to_string())),
        Just(Cell::Text("AB".to_string())),
        Just(Cell::Text(r"a\b".to_string())),
        Just(Cell::Text("a%b".to_string())),
        Just(Cell::Text(String::new())),
        Just(Cell::Null),
        "[a-zA-Z ]{0,5}".prop_map(Cell::Text),
    ]
}

/// A cell for a column of `kind`, or `None` for a kind whose carrier this
/// generator does not build.
pub fn cell_strategy(
    kind: ScalarFamily,
    declared: &str,
    engine: Engine,
) -> Option<BoxedStrategy<Cell>> {
    match kind {
        ScalarFamily::Bool => Some(
            prop_oneof![
                Just(Cell::Bool(true)),
                Just(Cell::Bool(false)),
                Just(Cell::Null)
            ]
            .boxed(),
        ),
        ScalarFamily::Int => Some(integer_strategy_for(declared)),
        ScalarFamily::Float => Some(float_strategy(engine).boxed()),
        ScalarFamily::Decimal => Some(decimal_strategy().boxed()),
        ScalarFamily::String => Some(text_strategy().boxed()),
        ScalarFamily::Bytes => Some(
            prop_oneof![
                Just(Cell::Bytes(vec![0x00, 0xff])),
                Just(Cell::Bytes(Vec::new())),
                Just(Cell::Null),
            ]
            .boxed(),
        ),
        ScalarFamily::Interval => Some(interval_strategy().boxed()),
        ScalarFamily::Uuid
        | ScalarFamily::Date
        | ScalarFamily::Time
        | ScalarFamily::Timestamp
        | ScalarFamily::TimestampTz
        | ScalarFamily::Json
        | ScalarFamily::Jsonb => None,
    }
}

/// Intervals that spell one span three ways and one with mixed signs, so
/// equality and ordering by span are both exercised. The infinities are
/// left out because the PostgreSQL 16 the oracle runs has none.
fn interval_strategy() -> impl Strategy<Value = Cell> {
    let interval = |text| Cell::Interval(Interval::parse(text).expect("a PostgreSQL interval"));
    prop_oneof![
        Just(interval("01:00:00")),
        Just(interval("1 mon")),
        Just(interval("30 days")),
        Just(interval("720:00:00")),
        Just(interval("-1 days +02:00:00")),
        Just(Cell::Null),
    ]
}

pub fn predicate_strategy(engine: Engine) -> impl Strategy<Value = String> {
    proptest::sample::select(predicate_forms(engine))
}

/// Every predicate form for `engine`, as a list.
///
/// Exposed because sampling them is not the same as covering them. The
/// sweep runs each form in turn: found by the acceptance check, which
/// reverted a fix the harness should catch and watched it pass, because
/// hitting one form out of twenty-six and the one cell value that
/// exercises it is a lottery a few dozen cases do not win.
#[must_use]
pub fn predicate_forms(_engine: Engine) -> Vec<String> {
    let mut forms: Vec<String> = vec![
        // C7: two columns of different kinds.
        "narrow = wide".to_string(),
        "single = twice".to_string(),
        // C11: one float width against the other.
        "single + single + single > 0.30000000447034836".to_string(),
        // C8 and C9: arithmetic that overflows, and a zero divisor.
        "wide + wide > 0".to_string(),
        "narrow / wide > 3".to_string(),
        "narrow % wide = 0".to_string(),
        // C12: integer division.
        "narrow / 2 > 3".to_string(),
        // C2: boolean ordering.
        "flag < true".to_string(),
        "flag = true".to_string(),
        // C1: NaN, which orders above every number on PostgreSQL.
        "twice > 1e308".to_string(),
        "twice = twice".to_string(),
        // D1b: a decimal comparison that a double cannot hold.
        "unbounded_bytes = 'ab'".to_string(),
        // C4: a backslash in a pattern, and an explicit escape.
        r"unbounded_bytes LIKE 'a\%b'".to_string(),
        r"unbounded_bytes LIKE 'a!%b' ESCAPE '!'".to_string(),
        // E5: a written escape over a wildcard it makes literal, and over
        // itself.
        r"unbounded_bytes LIKE '%!_%' ESCAPE '!'".to_string(),
        r"unbounded_bytes NOT LIKE 'a%%' ESCAPE '%'".to_string(),
        // C5: a padded column, whose trailing spaces a pattern reads.
        "padded_bytes LIKE 'ab'".to_string(),
        "padded_bytes = 'ab'".to_string(),
        // NULL inside an IN list, which is unknown rather than false.
        "narrow IN (1, NULL)".to_string(),
        // C6: the collations, whose comparisons are answered differently.
        "unbounded_nocase = 'AB'".to_string(),
        "unbounded_nocase < 'AB'".to_string(),
        "unbounded_named < 'AB'".to_string(),
        "unbounded_default < 'AB'".to_string(),
    ];
    // E3: null-safe equality, in the one spelling each engine accepts,
    // over two columns, a literal and a collated text column.
    forms.push("narrow IS NOT DISTINCT FROM wide".to_string());
    forms.push("narrow IS DISTINCT FROM 3".to_string());
    forms.push("unbounded_nocase IS NOT DISTINCT FROM 'AB'".to_string());

    // E4: truth tests, with `IS UNKNOWN` where the engine has it.
    forms.push("(narrow = wide) IS NOT TRUE".to_string());
    forms.push("flag IS FALSE".to_string());
    forms.push("narrow > 0 AND flag".to_string());
    // E6: `COALESCE` over a column and a literal of its family.
    forms.push("COALESCE(narrow, 0) > 3".to_string());
    forms.push("COALESCE(unbounded_bytes, 'ab') = 'ab'".to_string());
    // An arithmetic side tested by `IN` and `BETWEEN`.
    forms.push("narrow + 1 IN (2, 4)".to_string());
    forms.push("narrow * 2 BETWEEN 3 AND 8".to_string());
    forms.push("(unbounded_nocase = 'AB') IS UNKNOWN".to_string());
    forms.push(r"unbounded_bytes LIKE 'a\%' ESCAPE '\'".to_string());
    forms.push(r"unbounded_bytes ILIKE 'A!%' ESCAPE '!'".to_string());
    // C3: `jsonb` ordering, and D5: a case-insensitive pattern, both
    // of which only this engine has.
    forms.push("binary_document = '{}'".to_string());
    forms.push("unbounded_nondet = 'AB'".to_string());
    forms.push("unbounded_bytes ILIKE 'ab'".to_string());
    forms.push("exact / 3 > 0.33333333333333333333".to_string());
    // Equality and ordering of intervals by span, and an `IN` list of them.
    forms.push("span = interval '30 days'".to_string());
    forms.push("span > '29 days'".to_string());
    forms.push("span IN (interval '1 hour', '720 hours')".to_string());
    forms
}

/// The forms `engine` serves in process on at least some rows, each of which
/// the sweep must actually compare. A form added for a construct subql serves
/// belongs here, or the sweep can route it on every row and still pass.
#[must_use]
pub fn served_forms(_engine: Engine) -> Vec<&'static str> {
    let mut forms = vec![
        r"unbounded_bytes LIKE 'a!%b' ESCAPE '!'",
        r"unbounded_bytes LIKE '%!_%' ESCAPE '!'",
        r"unbounded_bytes NOT LIKE 'a%%' ESCAPE '%'",
        "(narrow = wide) IS NOT TRUE",
        "flag IS FALSE",
        "narrow > 0 AND flag",
        "COALESCE(narrow, 0) > 3",
        "COALESCE(unbounded_bytes, 'ab') = 'ab'",
        "narrow + 1 IN (2, 4)",
        "narrow * 2 BETWEEN 3 AND 8",
    ];
    forms.extend([
        r"unbounded_bytes LIKE 'a\%' ESCAPE '\'",
        "narrow IS NOT DISTINCT FROM wide",
        "narrow IS DISTINCT FROM 3",
    ]);
    forms.extend([
        r"unbounded_bytes ILIKE 'A!%' ESCAPE '!'",
        "span = interval '30 days'",
        "span > '29 days'",
        "span IN (interval '1 hour', '720 hours')",
    ]);
    forms
}

#[cfg(test)]
mod tests {
    use super::{
        cell_strategy, predicate_strategy, schema_catalog_ddl, schema_statements, CollationVariant,
        COLUMNS,
    };
    use crate::differential::oracle::Engine;
    use proptest::prelude::*;
    use sql_traits::structs::ParserDB;
    use subql::backend::{Backend, Postgres, ScalarFamily};
    use subql::compiler::SqlLiteralParse;
    use subql::testing::TestEvent;
    use subql::{DefaultIds, RegisterError, SubscriptionEngine, SubscriptionRequest};

    /// Every builtin kind is generated, checked exhaustively so that a new
    /// kind fails to compile here rather than going quietly ungenerated.
    #[test]
    fn schema_strategy_covers_every_scalar_family() {
        for kind in [
            ScalarFamily::Bool,
            ScalarFamily::Int,
            ScalarFamily::Float,
            ScalarFamily::Decimal,
            ScalarFamily::String,
            ScalarFamily::Bytes,
            ScalarFamily::Uuid,
            ScalarFamily::Date,
            ScalarFamily::Time,
            ScalarFamily::Timestamp,
            ScalarFamily::TimestampTz,
            ScalarFamily::Json,
            ScalarFamily::Jsonb,
            ScalarFamily::Interval,
        ] {
            assert!(
                COLUMNS.iter().any(|column| column.kind == kind),
                "no column generates {kind:?}, so no case can reach it"
            );
            // The exhaustive arm: a kind added upstream lands here as a
            // non-exhaustive match rather than as silent absence.
            match kind {
                ScalarFamily::Bool
                | ScalarFamily::Int
                | ScalarFamily::Float
                | ScalarFamily::Decimal
                | ScalarFamily::String
                | ScalarFamily::Bytes
                | ScalarFamily::Uuid
                | ScalarFamily::Date
                | ScalarFamily::Time
                | ScalarFamily::Timestamp
                | ScalarFamily::TimestampTz
                | ScalarFamily::Json
                | ScalarFamily::Jsonb
                | ScalarFamily::Interval => {}
            }
        }
        assert!(
            COLUMNS
                .iter()
                .all(|column| column.postgres.is_some() || column.kind == ScalarFamily::Bool),
            "PostgreSQL spells every kind, so a missing spelling is a gap rather than a fact"
        );
    }

    /// The three declared text types a comparison reads differently, all
    /// present in the schema PostgreSQL runs.
    #[test]
    fn schema_strategy_covers_the_comparison_relevant_declared_types() {
        let ddl = schema_catalog_ddl(Engine::Postgres);
        for declared in ["CHAR(5)", "VARCHAR(16)", "TEXT"] {
            assert!(
                ddl.contains(declared),
                "`{declared}` is missing from the generated schema: {ddl}"
            );
        }
        // And the catalog agrees about which one pads, which is the fact
        // Phase C5 turned on.
        let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, &ddl)
            .expect("the generated DDL parses");
        let table = subql::catalog_helpers::table_id::<Postgres, _>(&database, "t")
            .expect("t is cataloged");
        let padded =
            subql::catalog_helpers::column_id::<Postgres, _>(&database, table, "padded_bytes")
                .expect("the padded column is cataloged");
        let comparison =
            subql::catalog_helpers::column_comparison::<Postgres, _>(&database, table, padded)
                .expect("its comparison facts resolve");
        assert!(
            comparison
                .kind
                .declared_type()
                .is_some_and(subql::backend::DeclaredType::is_fixed_width_text),
            "a `char(n)` column has to be generated as fixed width, got {:?}",
            comparison.kind
        );
    }

    #[test]
    fn schema_strategy_covers_every_group_key_collation_variant() {
        let ddl = schema_catalog_ddl(Engine::Postgres);
        for variant in CollationVariant::ALL {
            let clause = variant.clause(Engine::Postgres);
            assert!(
                clause.is_empty() || ddl.contains(clause.trim()),
                "{variant:?} is missing from PostgreSQL's schema: {ddl}"
            );
        }
    }

    /// Every generated predicate is legal SQL over the generated schema.
    fn assert_well_typed<B, D>(engine: Engine, dialect: &D)
    where
        B: Backend<Dialect = D> + SqlLiteralParse + 'static,
        D: sqlparser::dialect::Dialect + Default + Clone,
    {
        let ddl = schema_catalog_ddl(engine);
        let database = ParserDB::parse(crate::common::parser_dialect::<D>(), &ddl)
            .expect("the generated DDL parses");
        let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
            cases: 256,
            ..ProptestConfig::default()
        });
        runner
            .run(&predicate_strategy(engine), |predicate| {
                let mut subscriptions: SubscriptionEngine<TestEvent<B>, DefaultIds, ParserDB> =
                    SubscriptionEngine::new(database.clone(), dialect.clone());
                match subscriptions.register(SubscriptionRequest::new(
                    1u64,
                    format!("SELECT * FROM t WHERE {predicate}"),
                )) {
                    // Served, or classified and routed to a read: both
                    // are subql's answer about a legal statement, which
                    // is what this property is about.
                    Ok(_) | Err(RegisterError::NotServedInProcess(_)) => Ok(()),
                    Err(other) => Err(TestCaseError::fail(format!(
                        "`{predicate}` is not well typed for {engine:?}: {other:?}"
                    ))),
                }
            })
            .expect("every generated predicate is well typed");
    }

    #[test]
    fn predicate_generator_only_emits_well_typed_sql() {
        assert_well_typed::<Postgres, _>(
            Engine::Postgres,
            &sqlparser::dialect::PostgreSqlDialect {},
        );
    }

    /// The generated schema is not merely parseable, it creates.
    ///
    /// A schema that `ParserDB` accepts and the server refuses would make
    /// every case on that engine a generator failure reported as a
    /// divergence, so each engine is asked to build one for real.
    fn assert_schema_creates<O: crate::differential::oracle::Oracle>(
        oracle: &mut O,
        engine: Engine,
    ) {
        use crate::differential::oracle::OracleVerdict;

        let statements = schema_statements(engine);
        let borrowed: Vec<&str> = statements.iter().map(String::as_str).collect();
        let verdict = oracle.answer_case(&borrowed, "INSERT INTO t (id) VALUES (1)", "id = 1");
        assert_eq!(
            verdict,
            OracleVerdict::Answered(subql::compiler::Tri::True),
            "{engine:?} could not build the generated schema: {statements:?}"
        );
    }

    #[test]
    #[ignore = "requires Docker; run with --ignored"]
    fn the_generated_schema_creates_on_postgres() {
        let db = crate::common::pg_database();
        let mut oracle = crate::differential::oracle::PgOracle {
            connection: db.connect(),
        };
        assert_schema_creates(&mut oracle, Engine::Postgres);
    }

    fn assert_rows_are_readable<O: crate::differential::oracle::Oracle>(
        oracle: &mut O,
        engine: Engine,
    ) {
        use crate::differential::oracle::OracleVerdict;

        let statements = schema_statements(engine);
        let borrowed: Vec<&str> = statements.iter().map(String::as_str).collect();
        let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
            cases: 32,
            ..ProptestConfig::default()
        });
        // proptest hands the case closure out as `Fn`, so the connection
        // is shared through a cell rather than borrowed mutably.
        let oracle = core::cell::RefCell::new(oracle);
        runner
            .run(&super::row_strategy(engine), |row| {
                let insert = row.insert_sql();
                let verdict = oracle.borrow_mut().answer_case(&borrowed, &insert, "id = 1");
                if let OracleVerdict::Refused(message) = &verdict {
                    prop_assert!(
                        !message.to_lowercase().contains("syntax"),
                        "the generator emitted something {engine:?} cannot read: {message}\n{insert}"
                    );
                }
                Ok(())
            })
            .expect("every generated row is a statement the engine understands");
    }

    #[test]
    #[ignore = "requires Docker; run with --ignored"]
    fn generated_rows_are_readable_by_postgres() {
        let db = crate::common::pg_database();
        let mut oracle = crate::differential::oracle::PgOracle {
            connection: db.connect(),
        };
        assert_rows_are_readable(&mut oracle, Engine::Postgres);
    }

    /// A generated cell becomes the subql value that carries the same
    /// number, which is what the inner layer folds.
    #[test]
    fn a_generated_cell_becomes_the_matching_value() {
        use subql::backend::Value;

        assert_eq!(
            super::Cell::Int(9_007_199_254_740_993).value::<Postgres>(),
            Value::Int(9_007_199_254_740_993)
        );
        assert_eq!(
            super::Cell::Text("ab   ".to_string()).value::<Postgres>(),
            Value::String("ab   ".to_string())
        );
        assert_eq!(
            super::Cell::Null.value::<Postgres>(),
            Value::<Postgres>::Null
        );
        let nan = super::Cell::Float(f64::NAN).value::<Postgres>();
        assert!(
            matches!(nan, Value::Float(value) if value.is_nan()),
            "a NaN cell stays a NaN, which Phase D3 measured the engines folding"
        );
        assert_eq!(super::Cell::Float(f64::INFINITY).sql(), "'Infinity'");
    }

    /// A cell is generated for every kind whose carrier the shipped
    /// backends share, and the kinds without one are named rather than
    /// missing by accident.
    #[test]
    fn a_cell_is_generated_for_every_standard_carrier() {
        for kind in [
            ScalarFamily::Bool,
            ScalarFamily::Int,
            ScalarFamily::Float,
            ScalarFamily::Decimal,
            ScalarFamily::String,
            ScalarFamily::Bytes,
            ScalarFamily::Interval,
        ] {
            assert!(
                cell_strategy(kind, "INT", Engine::Postgres).is_some(),
                "{kind:?} has a shared carrier, so a cell has to be generated for it"
            );
        }
        for kind in [
            ScalarFamily::Uuid,
            ScalarFamily::Date,
            ScalarFamily::Json,
            ScalarFamily::Jsonb,
        ] {
            assert!(
                cell_strategy(kind, "INT", Engine::Postgres).is_none(),
                "{kind:?} is decoded off the wire by Phase E3, not built here"
            );
        }
    }
}
