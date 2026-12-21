//! [`TableShape`] records columns, types, nullability, defaults, primary keys, PostgreSQL's own `CHECK` expression texts and replica identity for drift comparisons.

use crate::backend::{PgVersion, Postgres};
use pg_diesel::model_metadata::PgTable;
use pg_diesel::PgDieselDatabase;

use sql_traits::prelude::SqlparserDialect;
use sql_traits::prelude::{ColumnLike, DatabaseLike, ExpressionScope, SemanticProofs, TableLike};
use sql_traits::structs::IdentifierCase;
use sql_traits::traits::{
    ArrayDimension, CharacterLengthUnit, ColumnCollation, DataTypeLike, DialectLike, EnumWidth,
    EnumerationKind, IntervalFields, StructureKind, StructuredField, TypeMatch, TypeMatchLike,
};
use sqlparser::ast::Expr;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser_canonicalize::{Canonicalizer, Site};

use super::verdict::{collation_reason, CollationPathStep, Incompatibility};
use crate::backend::Backend;

/// The replica identity a PostgreSQL table records, `pg_class.relreplident`,
/// which decides the old values its updates and deletes carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum ReplicaIdentity {
    /// `DEFAULT`, the old values of the primary key's columns, if any.
    Default,
    /// `NOTHING`, no old values.
    Nothing,
    /// `USING INDEX`, the old values of one unique index's columns.
    Index,
    /// `FULL`, the old values of every column.
    Full,
}

/// A kind of change a publication can stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PublishedChange {
    /// A row inserted.
    Insert,
    /// A row updated.
    Update,
    /// A row deleted.
    Delete,
    /// The table truncated.
    Truncate,
}

impl PublishedChange {
    /// Every kind of change, in this order.
    pub const ALL: [Self; 4] = [Self::Insert, Self::Update, Self::Delete, Self::Truncate];
}

/// What the source's publication streams of a table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Publication {
    /// The publication does not carry the table.
    Unpublished,
    /// The publication carries the table.
    Published {
        /// The kinds of change it streams.
        operations: Vec<PublishedChange>,
        /// The columns it streams, or `None` when it streams every column.
        columns: Option<Vec<String>>,
        /// The text of its row filter, or `None` when it streams every row.
        row_filter: Option<String>,
    },
}

/// A field of a structured type, as sql-traits answers it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FieldShape {
    step: CollationPathStep,
    name_is_quoted: bool,
    data_type: TypeShape,
    nullable: bool,
    options: Vec<(String, String)>,
    collation: ColumnCollation<'static>,
}

impl FieldShape {
    fn of(
        field: &StructuredField<'_, <PgDieselDatabase as DatabaseLike>::DataType>,
        position: usize,
        database: &PgDieselDatabase,
    ) -> Self {
        Self {
            step: field
                .name()
                .map_or(CollationPathStep::Unnamed(position), |name| {
                    CollationPathStep::Named(name.into())
                }),
            name_is_quoted: field.name_is_quoted(),
            data_type: TypeShape::of(field.data_type(), database),
            nullable: field.is_nullable(),
            options: field
                .options()
                .iter()
                .map(|(key, value)| (String::from(key.as_ref()), String::from(value.as_ref())))
                .collect(),
            collation: field.collation().clone().into_owned(),
        }
    }
}

struct CollationPath<'path> {
    parent: Option<&'path Self>,
    step: &'path CollationPathStep,
    depth: usize,
}

impl CollationPath<'_> {
    fn to_vec(&self) -> Vec<CollationPathStep> {
        let mut steps = Vec::with_capacity(self.depth);
        self.extend(&mut steps);
        steps
    }

    fn extend(&self, steps: &mut Vec<CollationPathStep>) {
        if let Some(parent) = self.parent {
            parent.extend(steps);
        }
        steps.push(self.step.clone());
    }
}

/// A map type's key and value, as sql-traits answers them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct MapShape {
    key: TypeShape,
    value: TypeShape,
    value_nullable: bool,
}

/// An enumerated type's members, as sql-traits answers them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct EnumerationShape {
    kind: EnumerationKind,
    width: Option<EnumWidth>,
    /// Each member's label and stored value, in the order sql-traits answers them.
    members: Vec<(String, Option<i16>)>,
}

/// The declared bounds sql-traits answers for a type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TypeBounds {
    fixed_binary_length: Option<u64>,
    max_binary_length: Option<u64>,
    max_bit_length: Option<u64>,
    max_character_length: Option<u64>,
    character_length_unit: Option<CharacterLengthUnit>,
    fractional_seconds_precision: Option<u64>,
    numeric_precision: Option<u64>,
    numeric_scale: Option<i64>,
    interval_fields: Option<IntervalFields>,
    unsigned: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TypeShape {
    normalized: String,
    bounds: TypeBounds,
    time_zone: Option<String>,
    element: Option<Box<Self>>,
    structure_kind: Option<StructureKind>,
    fields: Vec<FieldShape>,
    map: Option<Box<MapShape>>,
    enumeration: Option<EnumerationShape>,
    /// Each enforced dimension's size and element nullability, outermost first.
    array_dimensions: Option<Vec<ArrayDimension>>,
    admits_null: bool,
}

impl TypeShape {
    fn type_matches(&self, other: &Self) -> bool {
        self.normalized == other.normalized
            && self.bounds == other.bounds
            && self.time_zone == other.time_zone
            && self.structure_kind == other.structure_kind
            && self.enumeration == other.enumeration
            && self.array_dimensions == other.array_dimensions
            && self.admits_null == other.admits_null
            && match (&self.element, &other.element) {
                (Some(element), Some(other)) => element.type_matches(other),
                (None, None) => true,
                _ => false,
            }
            && match (&self.map, &other.map) {
                (Some(entry), Some(other)) => {
                    entry.value_nullable == other.value_nullable
                        && entry.key.type_matches(&other.key)
                        && entry.value.type_matches(&other.value)
                }
                (None, None) => true,
                _ => false,
            }
            && self.fields.len() == other.fields.len()
            && self.fields.iter().zip(&other.fields).all(|(field, other)| {
                field.step == other.step
                    && field.name_is_quoted == other.name_is_quoted
                    && field.nullable == other.nullable
                    && field.options == other.options
                    && field.data_type.type_matches(&other.data_type)
            })
    }

    fn collation_reasons(
        &self,
        other: &Self,
        column: &str,
        dialect: SqlparserDialect,
        parent: Option<&CollationPath<'_>>,
        reasons: &mut Vec<Incompatibility>,
    ) {
        let depth = parent.map_or(1, |path| path.depth + 1);
        if let (Some(element), Some(other)) = (&self.element, &other.element) {
            let path = CollationPath {
                parent,
                step: &CollationPathStep::ArrayElement,
                depth,
            };
            element.collation_reasons(other, column, dialect, Some(&path), reasons);
        }
        for (field, other) in self.fields.iter().zip(&other.fields) {
            let path = CollationPath {
                parent,
                step: &field.step,
                depth,
            };
            if let Some(reason) =
                collation_reason(column, &field.collation, &other.collation, dialect, || {
                    path.to_vec()
                })
            {
                reasons.push(reason);
            }
            field.data_type.collation_reasons(
                &other.data_type,
                column,
                dialect,
                Some(&path),
                reasons,
            );
        }
        if let (Some(entry), Some(other)) = (&self.map, &other.map) {
            for (catalog, live, step) in [
                (&entry.key, &other.key, CollationPathStep::MapKey),
                (&entry.value, &other.value, CollationPathStep::MapValue),
            ] {
                let path = CollationPath {
                    parent,
                    step: &step,
                    depth,
                };
                catalog.collation_reasons(live, column, dialect, Some(&path), reasons);
            }
        }
    }

    /// The normalized shape of `data_type`.
    fn of(
        data_type: &<PgDieselDatabase as DatabaseLike>::DataType,
        database: &PgDieselDatabase,
    ) -> Self {
        let element = data_type
            .array_element(database)
            .map(|element| Box::new(Self::of(element, database)));
        let enforces_dimensions = data_type.enforces_array_dimensions(database);
        // Without an enforced dimension count, an array is named by its element and one `[]`.
        let normalized = match (enforces_dimensions, &element) {
            (Some(false), Some(element)) => format!("{}[]", element.normalized),
            _ => data_type.normalized_name(database).into_owned(),
        };
        Self {
            normalized,
            bounds: TypeBounds {
                fixed_binary_length: data_type.fixed_binary_length(database),
                max_binary_length: data_type.max_binary_length(database),
                max_bit_length: data_type.max_bit_length(database),
                max_character_length: data_type.max_character_length(database),
                character_length_unit: data_type.character_length_unit(database),
                fractional_seconds_precision: data_type.fractional_seconds_precision(database),
                numeric_precision: data_type.numeric_precision(database),
                numeric_scale: data_type.numeric_scale(database),
                interval_fields: data_type.interval_fields(database),
                unsigned: data_type.is_unsigned(database),
            },
            time_zone: data_type.time_zone(database).map(String::from),
            element,
            structure_kind: data_type.structure_kind(database),
            fields: data_type
                .structured_fields(database)
                .into_iter()
                .flatten()
                .enumerate()
                .map(|(position, field)| FieldShape::of(&field, position, database))
                .collect(),
            map: data_type.map_entry(database).map(|entry| {
                Box::new(MapShape {
                    key: Self::of(entry.key(), database),
                    value: Self::of(entry.value(), database),
                    value_nullable: entry.value_is_nullable(),
                })
            }),
            enumeration: data_type
                .enumeration(database)
                .map(|enumeration| EnumerationShape {
                    kind: enumeration.kind(),
                    width: enumeration.width(),
                    members: enumeration
                        .into_members()
                        .map(|member| (String::from(member.label()), member.value()))
                        .collect(),
                }),
            array_dimensions: enforces_dimensions
                .filter(|enforced| *enforced)
                .and_then(|_| data_type.array_dimension_declarations(database))
                .map(Iterator::collect),
            admits_null: data_type.admits_null(database),
        }
    }
}

/// One column of a [`TableShape`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnShape {
    name: String,
    data_type: TypeShape,
    collation: ColumnCollation<'static>,
    /// Whether the declared type reads as a boolean.
    boolean: TypeMatch,
    nullable: bool,
    has_default: bool,
    computed: bool,
}

impl ColumnShape {
    /// The column's unqualified name, in the form its backend compares names.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The declared type under its normalized spelling.
    #[must_use]
    pub fn type_normalized(&self) -> &str {
        &self.data_type.normalized
    }

    /// Whether the column accepts `NULL`.
    #[must_use]
    pub const fn nullable(&self) -> bool {
        self.nullable
    }

    /// Whether the column declares a default.
    #[must_use]
    pub const fn has_default(&self) -> bool {
        self.has_default
    }

    /// Whether a `GENERATED ALWAYS AS (expression)` derives the value.
    #[must_use]
    pub const fn computed(&self) -> bool {
        self.computed
    }

    /// Whether the declared type, bounds, members and boolean reading match, excluding collations.
    #[must_use]
    pub fn type_matches(&self, other: &Self) -> bool {
        self.data_type.type_matches(&other.data_type) && self.boolean == other.boolean
    }

    pub(super) fn collation_reasons(
        &self,
        other: &Self,
        dialect: SqlparserDialect,
        matching_type: bool,
        reasons: &mut Vec<Incompatibility>,
    ) {
        if let Some(reason) = collation_reason(
            &self.name,
            &self.collation,
            &other.collation,
            dialect,
            Vec::new,
        ) {
            reasons.push(reason);
        }
        if matching_type {
            self.data_type
                .collation_reasons(&other.data_type, &self.name, dialect, None, reasons);
        }
    }
}

/// One table's shape, one side of the drift judgment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableShape {
    pub(super) dialect: SqlparserDialect,
    columns: Vec<ColumnShape>,
    /// The primary key's column names, in the order the key declares them.
    primary_key: Vec<String>,
    /// PostgreSQL's own `CHECK` expression texts in declaration order.
    checks: Vec<String>,
    /// The replica identity, where the backend has one.
    replica_identity: Option<ReplicaIdentity>,
    /// What the source's publication streams of the table, where the
    /// backend has publications.
    publication: Option<Publication>,
}

impl TableShape {
    /// Build the shape of `table` as `database` declares it, for backend `V`.
    ///
    /// # Errors
    ///
    /// A [`sql_traits::errors::LookupError`] when a column, key or check
    /// lookup on the table fails.
    pub fn from_table<V: PgVersion + 'static>(
        table: &PgTable,
        database: &PgDieselDatabase,
    ) -> Result<Self, sql_traits::errors::LookupError> {
        let mut columns = Vec::new();
        for column in table.columns(database)? {
            let boolean = database.dialect().is_bool(database, column);
            columns.push(ColumnShape {
                name: column_name::<V>(column),
                data_type: TypeShape::of(column.data_type(database), database),
                collation: column.collation(database)?.into_owned(),
                boolean: if boolean.is_yes() {
                    TypeMatch::Yes
                } else if boolean.is_maybe() {
                    TypeMatch::Maybe
                } else {
                    TypeMatch::No
                },
                nullable: column.is_nullable(database)?,
                has_default: column.has_default(),
                computed: column.generation_expression().is_some(),
            });
        }
        let primary_key = table
            .primary_key_columns(database)?
            .map(column_name::<V>)
            .collect();
        let checks = table
            .check_constraints(database)?
            .map(|check| check_text(table, database, check.expression()))
            .collect();
        Ok(Self {
            dialect: SqlparserDialect::PostgreSql,
            columns,
            primary_key,
            checks,
            replica_identity: None,
            publication: None,
        })
    }

    /// State the replica identity on a shape the live side read from a
    /// backend that has one.
    #[must_use]
    pub const fn with_replica_identity(mut self, identity: ReplicaIdentity) -> Self {
        self.replica_identity = Some(identity);
        self
    }

    /// State what the source's publication streams of the table, on a shape
    /// the live side read from a backend that has publications.
    #[must_use]
    pub fn with_publication(mut self, publication: Publication) -> Self {
        self.publication = Some(publication);
        self
    }

    /// The columns in table order.
    #[must_use]
    pub fn columns(&self) -> &[ColumnShape] {
        &self.columns
    }

    /// The primary key's column names, in key declaration order.
    #[must_use]
    pub fn primary_key(&self) -> &[String] {
        &self.primary_key
    }

    /// PostgreSQL's own `CHECK` expression texts in declaration order.
    #[must_use]
    pub fn checks(&self) -> &[String] {
        &self.checks
    }

    /// The replica identity, where the backend has one.
    #[must_use]
    pub const fn replica_identity(&self) -> Option<ReplicaIdentity> {
        self.replica_identity
    }

    /// What the source's publication streams of the table, where the
    /// backend has publications.
    #[must_use]
    pub const fn publication(&self) -> Option<&Publication> {
        self.publication.as_ref()
    }
}

/// The name `column` compares under in backend `V`.
fn column_name<V: PgVersion + 'static>(
    column: &<PgDieselDatabase as DatabaseLike>::Column,
) -> String {
    Postgres::<V>::COLUMN_NAME_CASE
        .compared_form(column.column_name(), column.column_name_is_quoted())
        .into_owned()
}

/// The canonical text of a table check.
fn check_text<'db>(
    table: &'db PgTable,
    database: &'db PgDieselDatabase,
    expression: &Expr,
) -> String {
    let scope = ExpressionScope::Table(table);
    SemanticProofs::for_expression(expression, &scope, database, IdentifierCase::Folded)
        .ok()
        .and_then(|mut proofs| {
            Canonicalizer::normalize_with_context(
                &PostgreSqlDialect {},
                expression,
                &mut proofs.view(),
                Site::Check,
            )
            .ok()
            .map(|canonical| canonical.to_string())
        })
        .unwrap_or_else(|| expression.to_string())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::drift::test_shape::shape_of;
    use crate::drift::verdict::{judge, Incompatibility, Verdict};
    use sqlparser::dialect::PostgreSqlDialect;

    fn shape_with_type(dialect: &dyn sqlparser::dialect::Dialect, data_type: &str) -> TableShape {
        shape_of(dialect, &format!("CREATE TABLE t (v {data_type})"))
    }

    fn assert_retyped(catalog: &TableShape, live: &TableShape) {
        for shape in [catalog, live] {
            assert_eq!(judge(shape, Some(shape)), Verdict::Unchanged);
        }
        assert_retyped_pair(catalog, live);
    }

    fn assert_retyped_pair(catalog: &TableShape, live: &TableShape) {
        for (catalog, live) in [(catalog, live), (live, catalog)] {
            assert!(!catalog.columns()[0].type_matches(&live.columns()[0]));
            assert_eq!(
                judge(catalog, Some(live)),
                Verdict::Incompatible {
                    reasons: vec![Incompatibility::ColumnRetyped {
                        column: "v".into(),
                        catalog: catalog.columns()[0].type_normalized().into(),
                        live: live.columns()[0].type_normalized().into(),
                    }],
                }
            );
        }
    }

    #[test]
    fn numeric_precision_and_scale_are_independent_bounds() {
        for (catalog_type, live_type) in [
            ("SMALLINT", "INTEGER"),
            ("INTEGER", "BIGINT"),
            ("NUMERIC", "NUMERIC(10)"),
            ("NUMERIC(10)", "NUMERIC(12)"),
            ("NUMERIC(10, 2)", "NUMERIC(10, 3)"),
            ("NUMERIC(10, -2)", "NUMERIC(10, -3)"),
            ("VARCHAR(8)", "VARCHAR(16)"),
            ("CHAR(8)", "CHAR(16)"),
            ("BIT(8)", "BIT(16)"),
            ("BIT VARYING(8)", "BIT VARYING(16)"),
            ("TIME(2)", "TIME(3)"),
            ("TIME(2) WITH TIME ZONE", "TIME(3) WITH TIME ZONE"),
            ("TIMESTAMP(2)", "TIMESTAMP(3)"),
            ("TIMESTAMP(2) WITH TIME ZONE", "TIMESTAMP(3) WITH TIME ZONE"),
            ("INTERVAL YEAR", "INTERVAL YEAR TO MONTH"),
            ("INTERVAL DAY TO SECOND(2)", "INTERVAL DAY TO SECOND(3)"),
        ] {
            assert_retyped(
                &shape_with_type(&PostgreSqlDialect {}, catalog_type),
                &shape_with_type(&PostgreSqlDialect {}, live_type),
            );
        }
        for (catalog_type, live_type) in [
            ("INT", "INTEGER"),
            ("DECIMAL(10, 2)", "NUMERIC(10, 2)"),
            ("CHAR VARYING(8)", "VARCHAR(8)"),
            ("CHARACTER(8)", "CHAR(8)"),
            ("NATIONAL CHARACTER(8)", "CHAR(8)"),
            ("NATIONAL CHARACTER VARYING(8)", "VARCHAR(8)"),
            ("BIT VARYING(8)", "VARBIT(8)"),
            ("BIT", "BIT(1)"),
            ("TIME", "TIME(6)"),
            ("TIMESTAMP", "TIMESTAMP(6)"),
            ("TIMESTAMPTZ", "TIMESTAMP(6) WITH TIME ZONE"),
            ("INTERVAL", "INTERVAL(6)"),
        ] {
            let catalog = shape_with_type(&PostgreSqlDialect {}, catalog_type);
            let live = shape_with_type(&PostgreSqlDialect {}, live_type);
            assert_eq!(
                judge(&catalog, Some(&live)),
                Verdict::Unchanged,
                "{catalog_type} and {live_type}"
            );
        }
    }

    #[test]
    fn postgres_arrays_compare_only_their_element() {
        let catalog = shape_with_type(&PostgreSqlDialect {}, "VARCHAR(8)[2][3]");
        for unenforced in [
            "VARCHAR(8)[3][2]",
            "VARCHAR(8)[][]",
            "VARCHAR(8)[]",
            "VARCHAR(8) ARRAY",
            "CHARACTER VARYING(8)[3]",
        ] {
            let live = shape_with_type(&PostgreSqlDialect {}, unenforced);
            assert_eq!(judge(&catalog, Some(&live)), Verdict::Unchanged);
        }
        assert_retyped(
            &catalog,
            &shape_with_type(&PostgreSqlDialect {}, "VARCHAR(16)[2][3]"),
        );
        assert_retyped(
            &catalog,
            &shape_with_type(&PostgreSqlDialect {}, "VARCHAR(8)"),
        );
    }

    #[test]
    fn composite_type_attributes_are_part_of_the_declared_type() {
        let composite = |attributes: &str| {
            shape_of(
                &PostgreSqlDialect {},
                &format!("CREATE TYPE pair AS ({attributes}); CREATE TABLE t (v pair);"),
            )
        };
        let catalog = composite("left_side INT, right_side TEXT");
        assert_retyped(&catalog, &composite("left_side BIGINT, right_side TEXT"));
        assert_retyped(&catalog, &composite("left_side INT, label TEXT"));
        assert_retyped(&catalog, &composite("right_side TEXT, left_side INT"));
        let collated = composite("left_side INT, right_side TEXT COLLATE \"C\"");
        assert_eq!(
            judge(&catalog, Some(&collated)),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnCollationChanged {
                    column: "v".into(),
                    field: vec![CollationPathStep::Named("right_side".into())],
                    catalog: catalog.columns[0].data_type.fields[1].collation.clone(),
                    live: collated.columns[0].data_type.fields[1].collation.clone(),
                }],
            }
        );
        assert_eq!(
            judge(
                &catalog,
                Some(&composite("left_side INTEGER, right_side TEXT"))
            ),
            Verdict::Unchanged
        );
    }

    #[test]
    fn postgres_enum_type_labels_are_part_of_the_declared_type() {
        let enumerated = |ddl: &str| {
            shape_of(
                &PostgreSqlDialect {},
                &format!("{ddl}; CREATE TABLE t (v status);"),
            )
        };
        let catalog = enumerated("CREATE TYPE status AS ENUM ('pending', 'ready')");
        assert_retyped(
            &catalog,
            &enumerated("CREATE TYPE status AS ENUM ('pending', 'done')"),
        );
        assert_retyped(
            &catalog,
            &enumerated("CREATE TYPE status AS ENUM ('ready', 'pending')"),
        );
        assert_retyped(
            &catalog,
            &enumerated("CREATE TYPE status AS ENUM ('pending', 'ready', 'done')"),
        );
        assert_eq!(
            judge(
                &catalog,
                Some(&enumerated(
                    "CREATE TYPE status AS ENUM ('pending'); ALTER TYPE status ADD VALUE 'ready'"
                ))
            ),
            Verdict::Unchanged
        );
    }
}
