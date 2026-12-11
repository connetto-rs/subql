//! The drift judgment: a catalog shape against a live shape.
//!
//! [`judge`] compares the consumer's fixed catalog shape of one table
//! against the live shape, or a missing live table, and answers the
//! verdict the vocabulary fixes: unchanged, allowed additions,
//! incompatible with every reason, identity weakened, or unpublished. A renamed
//! column reads as a drop plus an add, since the judgment compares
//! names and a rename is exactly that on the wire.

use alloc::string::String;
use alloc::vec::Vec;
use sql_traits::prelude::SqlparserDialect;
use sql_traits::traits::{CollationMatch, ColumnCollation};

use super::shape::{Publication, PublishedChange, ReplicaIdentity, TableShape};

/// A step from a column's type to a collated field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollationPathStep {
    /// A named field, under its declared spelling.
    Named(String),
    /// An unnamed field's zero-based position.
    Unnamed(usize),
    /// An array's element.
    ArrayElement,
    /// A map's key.
    MapKey,
    /// A map's value.
    MapValue,
}

/// One reason a live table no longer conforms to the catalog's.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Incompatibility {
    /// The table is missing from the live database.
    TableMissing,
    /// A catalog column is absent from the live shape.
    ColumnDropped {
        /// The catalog column's name.
        column: String,
    },
    /// A live column that is neither in the catalog nor nullable nor
    /// defaulted, so a write the catalog allows the live table rejects.
    ColumnNotAddedNullSafe {
        /// The live column's name.
        column: String,
    },
    /// A column present in both declares a different type or bounds.
    ColumnRetyped {
        /// The column's name.
        column: String,
        /// The catalog's normalized type spelling.
        catalog: String,
        /// The live normalized type spelling.
        live: String,
    },
    /// A column or field uses a different comparison rule.
    ColumnCollationChanged {
        /// The column's name.
        column: String,
        /// The path to the field, empty for the column's own collation.
        field: Vec<CollationPathStep>,
        /// The catalog's collation.
        catalog: ColumnCollation<'static>,
        /// The live collation.
        live: ColumnCollation<'static>,
    },
    /// A column or field's comparison rules cannot be proven equivalent.
    ColumnCollationUndetermined {
        /// The column's name.
        column: String,
        /// The path to the field, empty for the column's own collation.
        field: Vec<CollationPathStep>,
        /// The catalog's collation.
        catalog: ColumnCollation<'static>,
        /// The live collation.
        live: ColumnCollation<'static>,
    },
    /// A column present in both declares a different nullability.
    ColumnNullabilityChanged {
        /// The column's name.
        column: String,
        /// The catalog's nullability.
        catalog_nullable: bool,
        /// The live nullability.
        live_nullable: bool,
    },
    /// A `NOT NULL` column present in both lost the default the catalog
    /// declares, so a write that omits it, which the catalog allows, fails.
    ColumnDefaultDropped {
        /// The column's name.
        column: String,
    },
    /// A live `CHECK` constraint with no counterpart in the catalog.
    CheckAdded {
        /// The live expression.
        expression: String,
    },
    /// A `CHECK` present in both carries a different expression.
    CheckChanged {
        /// The catalog expression.
        catalog: String,
        /// The live expression.
        live: String,
    },
    /// A catalog `CHECK` constraint absent from the live shape.
    CheckDropped {
        /// The catalog expression.
        expression: String,
    },
    /// The primary key's columns or their order differ.
    PrimaryKeyChanged {
        /// The catalog's key columns, in key order.
        catalog: Vec<String>,
        /// The live key columns, in key order.
        live: Vec<String>,
    },
    /// The live replica identity is other than `FULL`.
    IdentityWeakened {
        /// The identity the live backend states.
        identity: ReplicaIdentity,
    },
    /// The source's publication does not carry the table, so none of its
    /// changes reach the stream.
    Unpublished,
    /// A catalog column the publication's column list leaves out, so its
    /// values never reach the stream. A column both sides compute is never
    /// one, since the replica computes it from the published columns.
    ColumnUnpublished {
        /// The catalog column's name.
        column: String,
    },
    /// The publication skips these kinds of change for the table.
    OperationsUnpublished {
        /// The skipped kinds, in [`PublishedChange::ALL`] order.
        operations: Vec<PublishedChange>,
    },
    /// The publication streams only the rows matching a filter, while the
    /// snapshot reads every row.
    RowFiltered {
        /// The filter's text.
        filter: String,
    },
}

/// The judgment of a live shape against the catalog's table.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Verdict {
    /// The live shape is the catalog's, nothing to do.
    Unchanged,
    /// Every catalog column is present with the same type and
    /// nullability and every extra column is nullable or has a default.
    /// The extra columns are projected away by the reader.
    AllowedAdditions,
    /// The live table no longer conforms, with every reason.
    Incompatible {
        /// Every reason, in a fixed order.
        reasons: Vec<Incompatibility>,
    },
    /// The live replica identity is other than `FULL`.
    IdentityWeakened(ReplicaIdentity),
    /// The source's publication does not carry the table.
    Unpublished,
}

/// Judge the live shape, or a missing live table, against the catalog's.
///
/// The publication is judged first, since a table the source does not
/// publish streams no changes whatever its identity and shape. The identity
/// is judged next, since a live identity other than `FULL` refuses the table
/// on its own, as the old-image reasoning a consumer builds on needs every
/// column. The shape judgment runs when both hold, and its reasons come back
/// in a fixed order, catalog columns first in catalog order, each one the
/// publication's column list leaves out included, then the live extras in
/// live order, the key, the `CHECK` constraints, the kinds of change the
/// publication skips, and its row filter.
///
/// Within each column, a retype precedes collation reasons, the column's
/// own first, then fields in declaration order, before nullability and defaults.
#[must_use]
pub fn judge(catalog: &TableShape, live: Option<&TableShape>) -> Verdict {
    let Some(live) = live else {
        return Verdict::Incompatible {
            reasons: alloc::vec![Incompatibility::TableMissing],
        };
    };
    if matches!(live.publication(), Some(Publication::Unpublished)) {
        return Verdict::Unpublished;
    }
    if let Some(identity) = live.replica_identity() {
        if identity != ReplicaIdentity::Full {
            return Verdict::IdentityWeakened(identity);
        }
    }
    let mut reasons = Vec::new();
    column_reasons(catalog, live, &mut reasons);
    if live.primary_key() != catalog.primary_key() {
        reasons.push(Incompatibility::PrimaryKeyChanged {
            catalog: catalog.primary_key().to_vec(),
            live: live.primary_key().to_vec(),
        });
    }
    check_reasons(catalog, live, &mut reasons);
    publication_reasons(live, &mut reasons);
    if reasons.is_empty() {
        if live
            .columns()
            .iter()
            .zip(catalog.columns().iter())
            .all(|(live, catalog)| live.name() == catalog.name())
            && live.columns().len() == catalog.columns().len()
        {
            Verdict::Unchanged
        } else {
            Verdict::AllowedAdditions
        }
    } else {
        Verdict::Incompatible { reasons }
    }
}

/// Report every catalog column the live table dropped, changed or does not
/// publish, in catalog order, then every live extra a write the catalog
/// allows would fail on, in live order.
fn column_reasons(catalog: &TableShape, live: &TableShape, reasons: &mut Vec<Incompatibility>) {
    let published_columns = match live.publication() {
        Some(Publication::Published {
            columns: Some(columns),
            ..
        }) => Some(columns.as_slice()),
        _ => None,
    };
    for catalog_column in catalog.columns() {
        let column = catalog_column.name();
        let Some(live_column) = live.columns().iter().find(|c| c.name() == column) else {
            reasons.push(Incompatibility::ColumnDropped {
                column: column.into(),
            });
            continue;
        };
        if !(catalog_column.computed() && live_column.computed())
            && published_columns.is_some_and(|columns| !columns.iter().any(|c| c == column))
        {
            reasons.push(Incompatibility::ColumnUnpublished {
                column: column.into(),
            });
        }
        let matching_type = live_column.type_matches(catalog_column);
        if !matching_type {
            reasons.push(Incompatibility::ColumnRetyped {
                column: column.into(),
                catalog: catalog_column.type_normalized().into(),
                live: live_column.type_normalized().into(),
            });
        }
        catalog_column.collation_reasons(live_column, catalog.dialect, matching_type, reasons);
        if live_column.nullable() != catalog_column.nullable() {
            reasons.push(Incompatibility::ColumnNullabilityChanged {
                column: column.into(),
                catalog_nullable: catalog_column.nullable(),
                live_nullable: live_column.nullable(),
            });
        }
        if catalog_column.has_default() && !live_column.has_default() && !live_column.nullable() {
            reasons.push(Incompatibility::ColumnDefaultDropped {
                column: column.into(),
            });
        }
    }
    for live_column in live.columns() {
        if catalog
            .columns()
            .iter()
            .any(|c| c.name() == live_column.name())
        {
            continue;
        }
        if !live_column.nullable() && !live_column.has_default() {
            reasons.push(Incompatibility::ColumnNotAddedNullSafe {
                column: live_column.name().into(),
            });
        }
    }
}

pub(super) fn collation_reason(
    column: &str,
    catalog: &ColumnCollation<'static>,
    live: &ColumnCollation<'static>,
    dialect: SqlparserDialect,
    field: impl FnOnce() -> Vec<CollationPathStep>,
) -> Option<Incompatibility> {
    match catalog.is_same_rule(dialect, live) {
        CollationMatch::Same => None,
        CollationMatch::Different => Some(Incompatibility::ColumnCollationChanged {
            column: column.into(),
            field: field(),
            catalog: catalog.clone(),
            live: live.clone(),
        }),
        CollationMatch::Undetermined => Some(Incompatibility::ColumnCollationUndetermined {
            column: column.into(),
            field: field(),
            catalog: catalog.clone(),
            live: live.clone(),
        }),
    }
}

/// Report the kinds of change the live table's publication skips, then its
/// row filter.
fn publication_reasons(live: &TableShape, reasons: &mut Vec<Incompatibility>) {
    let Some(Publication::Published {
        operations,
        row_filter,
        ..
    }) = live.publication()
    else {
        return;
    };
    let skipped: Vec<PublishedChange> = PublishedChange::ALL
        .into_iter()
        .filter(|change| !operations.contains(change))
        .collect();
    if !skipped.is_empty() {
        reasons.push(Incompatibility::OperationsUnpublished {
            operations: skipped,
        });
    }
    if let Some(filter) = row_filter {
        reasons.push(Incompatibility::RowFiltered {
            filter: filter.clone(),
        });
    }
}

/// Pair the catalog's and the live `CHECK` expressions and report every
/// difference. SQLite names no constraint, so the two sides compare as a
/// multiset of expressions, each occurrence matching one equal occurrence
/// on the other side: a reordered equal set costs no reason, the unmatched
/// ones pair by position as changes, and whatever is left over is a drop
/// or an add.
fn check_reasons(catalog: &TableShape, live: &TableShape, reasons: &mut Vec<Incompatibility>) {
    let catalog_checks = catalog.checks();
    let live_checks = live.checks();
    let catalog_unmatched = unmatched_indexes(catalog_checks, live_checks);
    let live_unmatched = unmatched_indexes(live_checks, catalog_checks);
    let matched = core::cmp::min(catalog_unmatched.len(), live_unmatched.len());
    for (i, j) in catalog_unmatched.iter().zip(live_unmatched.iter()) {
        reasons.push(Incompatibility::CheckChanged {
            catalog: catalog_checks[*i].clone(),
            live: live_checks[*j].clone(),
        });
    }
    for i in catalog_unmatched.iter().skip(matched) {
        reasons.push(Incompatibility::CheckDropped {
            expression: catalog_checks[*i].clone(),
        });
    }
    for j in live_unmatched.iter().skip(matched) {
        reasons.push(Incompatibility::CheckAdded {
            expression: live_checks[*j].clone(),
        });
    }
}

/// The indexes of `all` that hold an occurrence `other` lacks, in the
/// order `all` declares them. An occurrence at `i` is unmatched when the
/// occurrences of the same expression from the start of `all` through `i`
/// outnumber the copies `other` carries.
fn unmatched_indexes(all: &[String], other: &[String]) -> Vec<usize> {
    (0..all.len())
        .filter(|i| {
            let upto_i = all.iter().take(*i + 1).filter(|c| *c == &all[*i]).count();
            let in_other = other.iter().filter(|c| *c == &all[*i]).count();
            upto_i > in_other
        })
        .collect()
}

/// The refusal's reasons, or `None` when the verdict allows the table.
///
/// The guard keeps the names of refused tables and hands these reasons
/// to the consumer, so an allowed table answers `None`.
#[must_use]
pub fn refusal_reasons(
    catalog: &TableShape,
    live: Option<&TableShape>,
) -> Option<Vec<Incompatibility>> {
    match judge(catalog, live) {
        Verdict::Unchanged | Verdict::AllowedAdditions => None,
        Verdict::Incompatible { reasons } => Some(reasons),
        Verdict::IdentityWeakened(identity) => {
            Some(Vec::from([Incompatibility::IdentityWeakened { identity }]))
        }
        Verdict::Unpublished => Some(Vec::from([Incompatibility::Unpublished])),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::drift::test_dialect::TestDialect;
    use alloc::{format, vec};
    use sql_traits::prelude::DatabaseLike;
    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::{MySqlDialect, PostgreSqlDialect, SQLiteDialect};

    fn shape_of<D: TestDialect>(ddl: &str) -> TableShape {
        let db = ParserDB::parse::<D>(ddl).expect("DDL parses");
        let table = db.tables().next().expect("one table");
        TableShape::from_table::<D::Backend, _>(table, &db).expect("shape builds")
    }

    fn sqlite(catalog: &str, live: &str) -> (TableShape, Option<TableShape>) {
        (
            shape_of::<SQLiteDialect>(catalog),
            Some(shape_of::<SQLiteDialect>(live)),
        )
    }

    fn postgres(catalog: &str, live: &str) -> (TableShape, Option<TableShape>) {
        (
            shape_of::<PostgreSqlDialect>(catalog),
            Some(shape_of::<PostgreSqlDialect>(live)),
        )
    }

    const BASE: &str = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT)";

    #[test]
    fn postgres_column_collation_rules_are_judged() {
        let (catalog, live) = postgres(
            "CREATE TABLE t (v TEXT COLLATE \"C\")",
            "CREATE TABLE t (v TEXT COLLATE pg_catalog.\"C\")",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
        let (catalog, live) = postgres(
            "CREATE TABLE t (v TEXT COLLATE \"C\")",
            "CREATE TABLE t (v TEXT COLLATE pg_catalog.\"POSIX\")",
        );
        assert!(matches!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible { reasons }
                if matches!(&reasons[..], [Incompatibility::ColumnCollationChanged {
                    column, field, ..
                }] if column == "v" && field.is_empty())
        ));
        let (catalog, live) = postgres("CREATE TABLE t (v TEXT)", "CREATE TABLE t (v TEXT)");
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn an_unchanged_table_is_unchanged() {
        let (catalog, live) = sqlite(BASE, BASE);
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn an_unchanged_check_keeps_its_verdict() {
        let ddl = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER CHECK (v > 0))";
        let (catalog, live) = sqlite(ddl, ddl);
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn an_added_nullable_column_is_an_allowed_addition() {
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, extra TEXT)";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::AllowedAdditions);
    }

    #[test]
    fn an_added_not_null_column_with_a_default_is_allowed() {
        let live =
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, extra INTEGER NOT NULL DEFAULT 1)";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::AllowedAdditions);
    }

    #[test]
    fn an_added_not_null_column_without_a_default_is_incompatible() {
        let live =
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, extra INTEGER NOT NULL)";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnNotAddedNullSafe {
                    column: "extra".into()
                }]
            }
        );
    }

    #[test]
    fn a_dropped_column_is_incompatible() {
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnDropped {
                    column: "note".into()
                }]
            }
        );
    }

    #[test]
    fn a_renamed_column_is_a_drop_plus_an_add() {
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, renamed TEXT NOT NULL)";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![
                    Incompatibility::ColumnDropped {
                        column: "note".into()
                    },
                    Incompatibility::ColumnNotAddedNullSafe {
                        column: "renamed".into()
                    },
                ]
            }
        );
    }

    #[test]
    fn a_retyped_column_is_incompatible_in_either_direction() {
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT, note TEXT)";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnRetyped {
                    column: "v".into(),
                    catalog: "INT".into(),
                    live: "TEXT".into(),
                }]
            }
        );
    }

    #[test]
    fn a_changed_bound_is_incompatible_in_either_direction() {
        let widened = postgres(
            "CREATE TABLE t1 (v VARCHAR(10))",
            "CREATE TABLE t1 (v VARCHAR(20))",
        );
        assert_eq!(
            judge(&widened.0, widened.1.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnRetyped {
                    column: "v".into(),
                    catalog: "VARCHAR".into(),
                    live: "VARCHAR".into(),
                }]
            }
        );
        let narrowed = postgres(
            "CREATE TABLE t1 (v VARCHAR(20))",
            "CREATE TABLE t1 (v VARCHAR(10))",
        );
        assert_eq!(
            judge(&narrowed.0, narrowed.1.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnRetyped {
                    column: "v".into(),
                    catalog: "VARCHAR".into(),
                    live: "VARCHAR".into(),
                }]
            }
        );
    }

    #[test]
    fn an_integer_width_change_is_incompatible() {
        let (catalog, live) = postgres("CREATE TABLE t1 (v INT)", "CREATE TABLE t1 (v BIGINT)");
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnRetyped {
                    column: "v".into(),
                    catalog: "INT".into(),
                    live: "BIGINT".into(),
                }]
            }
        );
    }

    #[test]
    fn a_numeric_scale_change_is_incompatible() {
        let (catalog, live) = postgres(
            "CREATE TABLE t1 (v NUMERIC(10, 2))",
            "CREATE TABLE t1 (v NUMERIC(12, 2))",
        );
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnRetyped {
                    column: "v".into(),
                    catalog: "NUMERIC".into(),
                    live: "NUMERIC".into(),
                }]
            }
        );
    }

    #[test]
    fn a_nullability_change_is_incompatible_in_either_direction() {
        let (catalog, live) = (
            shape_of::<PostgreSqlDialect>("CREATE TABLE t1 (note TEXT NOT NULL)"),
            shape_of::<PostgreSqlDialect>("CREATE TABLE t1 (note TEXT)"),
        );
        assert_eq!(
            judge(&catalog, Some(&live)),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnNullabilityChanged {
                    column: "note".into(),
                    catalog_nullable: false,
                    live_nullable: true,
                }]
            }
        );
        let (catalog, live) = (
            shape_of::<PostgreSqlDialect>("CREATE TABLE t1 (note TEXT)"),
            shape_of::<PostgreSqlDialect>("CREATE TABLE t1 (note TEXT NOT NULL)"),
        );
        assert_eq!(
            judge(&catalog, Some(&live)),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnNullabilityChanged {
                    column: "note".into(),
                    catalog_nullable: true,
                    live_nullable: false,
                }]
            }
        );
    }

    #[test]
    fn a_default_dropped_from_a_not_null_column_is_incompatible() {
        let (catalog, live) = sqlite(
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER NOT NULL DEFAULT 0)",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
        );
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnDefaultDropped { column: "v".into() }]
            }
        );
    }

    #[test]
    fn a_default_dropped_from_a_nullable_column_keeps_the_table() {
        let (catalog, live) = sqlite(
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER DEFAULT 0)",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn an_added_check_is_incompatible() {
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER CHECK (v > 0), note TEXT)";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckAdded {
                    expression: "v > 0".into(),
                }]
            }
        );
    }

    #[test]
    fn a_changed_check_is_incompatible() {
        let catalog =
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER CHECK (v > 0), note TEXT)";
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER CHECK (v > -5), note TEXT)";
        let (catalog, live) = sqlite(catalog, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckChanged {
                    catalog: "v > 0".into(),
                    live: "v > -5".into(),
                }]
            }
        );
    }

    #[test]
    fn a_dropped_check_is_incompatible() {
        let catalog =
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER CHECK (v > 0), note TEXT)";
        let (catalog, live) = sqlite(catalog, BASE);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckDropped {
                    expression: "v > 0".into(),
                }]
            }
        );
    }

    /// SQLite names no `CHECK` constraint, so the judgment compares the
    /// expressions as a multiset: a reordered equal set is unchanged, and
    /// any added, removed or changed expression is reported.
    #[test]
    fn a_reordered_check_set_is_unchanged() {
        let catalog = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                       CHECK (v > 0), CHECK (note IS NOT NULL))";
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                    CHECK (note IS NOT NULL), CHECK (v > 0))";
        let (catalog, live) = sqlite(catalog, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Unchanged,
            "the same expressions in another order are one set"
        );
    }

    #[test]
    fn a_removed_duplicated_check_is_reported() {
        let catalog = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                       CHECK (v > 0), CHECK (v > 0))";
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                    CHECK (v > 0))";
        let (catalog, live) = sqlite(catalog, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckDropped {
                    expression: "v > 0".into()
                }]
            }
        );
    }

    #[test]
    fn an_added_duplicated_check_is_reported() {
        let catalog = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                       CHECK (v > 0))";
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                    CHECK (v > 0), CHECK (v > 0))";
        let (catalog, live) = sqlite(catalog, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckAdded {
                    expression: "v > 0".into()
                }]
            }
        );
    }

    #[test]
    fn a_swapped_duplicated_check_set_is_reported() {
        let catalog = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                       CHECK (v > 0), CHECK (v > 0), CHECK (note IS NOT NULL))";
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                    CHECK (v > 0), CHECK (note IS NOT NULL), CHECK (note IS NOT NULL))";
        let (catalog, live) = sqlite(catalog, live);
        // Each side holds one unmatched expression, and they pair into the
        // one change the multiset difference leaves.
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckChanged {
                    catalog: "v > 0".into(),
                    live: "note IS NOT NULL".into()
                }]
            }
        );
    }

    #[test]
    fn a_changed_check_among_unchanged_ones_is_reported() {
        let catalog = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                       CHECK (v > 0), CHECK (note IS NOT NULL))";
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, \
                    CHECK (note IS NOT NULL), CHECK (v > -5))";
        let (catalog, live) = sqlite(catalog, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckChanged {
                    catalog: "v > 0".into(),
                    live: "v > -5".into()
                }]
            }
        );
    }

    #[test]
    fn a_changed_primary_key_is_incompatible() {
        let live = "CREATE TABLE t1 (id INTEGER, v INTEGER, note TEXT, PRIMARY KEY (id, v))";
        let (catalog, live) = sqlite(BASE, live);
        // SQLite admits NULL in a key column of a rowid table unless it is the
        // rowid alias, so `id`, the catalog's alias, turns nullable beside the
        // key change, and both reasons are reported.
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![
                    Incompatibility::ColumnNullabilityChanged {
                        column: "id".into(),
                        catalog_nullable: false,
                        live_nullable: true,
                    },
                    Incompatibility::PrimaryKeyChanged {
                        catalog: vec!["id".into()],
                        live: vec!["id".into(), "v".into()],
                    },
                ]
            }
        );
    }

    #[test]
    fn postgres_compares_types_under_its_own_names_for_them() {
        let (catalog, live) = postgres(
            "CREATE TABLE t1 (id INT4 PRIMARY KEY, at TIMESTAMPTZ, ratio FLOAT, share FLOAT8)",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, at TIMESTAMP WITH TIME ZONE, ratio DOUBLE PRECISION, share DOUBLE PRECISION)",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn mysql_keeps_a_single_precision_float_apart_from_double() {
        let catalog = shape_of::<MySqlDialect>("CREATE TABLE t1 (id INT PRIMARY KEY, v FLOAT)");
        let live = shape_of::<MySqlDialect>("CREATE TABLE t1 (id INT PRIMARY KEY, v DOUBLE)");
        assert_eq!(
            judge(&catalog, Some(&live)),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnRetyped {
                    column: "v".into(),
                    catalog: "FLOAT".into(),
                    live: "DOUBLE".into(),
                }]
            }
        );
    }

    #[test]
    fn postgres_names_an_unquoted_column_and_key_as_it_stores_them() {
        let (catalog, live) = postgres(
            "CREATE TABLE t1 (ID INTEGER PRIMARY KEY, Amount INTEGER, \"Note\" TEXT)",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, amount INTEGER, \"Note\" TEXT)",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn postgres_keeps_a_quoted_column_apart_from_its_folded_spelling() {
        let (catalog, live) = postgres(
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, \"Amount\" INTEGER)",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, amount INTEGER)",
        );
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnDropped {
                    column: "Amount".into()
                }]
            }
        );
    }

    /// Each live `CHECK` is spelled as PostgreSQL 18's `pg_get_constraintdef`
    /// returns the declared one.
    #[test]
    fn postgres_compares_checks_as_its_deparse_spells_them() {
        let (catalog, live) = postgres(
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, s TEXT CHECK (s <> ''), \
             k TEXT CHECK (k IN ('a', 'b')), i INTEGER CHECK (t1.i = '7'))",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, s TEXT CHECK ((s <> ''::text)), \
             k TEXT CHECK ((k = ANY (ARRAY['a'::text, 'b'::text]))), i INTEGER CHECK ((i = 7)))",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    /// The second pair's operator has no canonical spelling yet, so its
    /// `CHECK`s compare as written.
    #[test]
    fn postgres_refuses_a_changed_check() {
        for (catalog_check, live_check) in [("s <> ''", "(s <> 'x'::text)"), ("s ~ 'a'", "s ~ 'b'")]
        {
            let (catalog, live) = postgres(
                &format!(
                    "CREATE TABLE t1 (id INTEGER PRIMARY KEY, s TEXT CHECK ({catalog_check}))"
                ),
                &format!("CREATE TABLE t1 (id INTEGER PRIMARY KEY, s TEXT CHECK ({live_check}))"),
            );
            let verdict = judge(&catalog, live.as_ref());
            assert!(
                matches!(
                    &verdict,
                    Verdict::Incompatible { reasons }
                        if matches!(reasons.as_slice(), [Incompatibility::CheckChanged { .. }])
                ),
                "{catalog_check} against {live_check}: {verdict:?}"
            );
        }
    }

    /// SQLite compares two columns under the left one's collation, "with
    /// precedence to the left operand" (<https://www.sqlite.org/datatype3.html#collation>),
    /// so swapped operands make another `CHECK`.
    #[test]
    fn sqlite_keeps_the_operand_order_of_a_check() {
        let (catalog, live) = sqlite(
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b TEXT, CHECK (a = b))",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b TEXT, CHECK (b = a))",
        );
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::CheckChanged {
                    catalog: "a = b".into(),
                    live: "b = a".into(),
                }]
            }
        );
    }

    #[test]
    fn sqlite_collation_names_compare_without_case() {
        let (catalog, live) = sqlite(
            "CREATE TABLE t (value TEXT COLLATE NOCASE)",
            "CREATE TABLE t (value TEXT COLLATE nocase)",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn sqlite_default_collation_matches_explicit_binary() {
        let (catalog, live) = sqlite(
            "CREATE TABLE t (value TEXT)",
            "CREATE TABLE t (value TEXT COLLATE BINARY)",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn sqlite_different_collation_rules_are_reported() {
        let (catalog, live) = sqlite(
            "CREATE TABLE t (value TEXT COLLATE NOCASE)",
            "CREATE TABLE t (value TEXT COLLATE RTRIM)",
        );
        assert!(matches!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible { reasons }
                if matches!(&reasons[..], [Incompatibility::ColumnCollationChanged {
                    column, field, ..
                }] if column == "value" && field.is_empty())
        ));
    }

    #[test]
    fn sqlite_matches_column_and_key_names_whatever_their_case_or_quoting() {
        let (catalog, live) = sqlite(
            "CREATE TABLE t1 (\"ID\" INTEGER PRIMARY KEY, \"Amount\" INTEGER)",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, amount INTEGER)",
        );
        assert_eq!(judge(&catalog, live.as_ref()), Verdict::Unchanged);
    }

    #[test]
    fn quoted_names_differing_in_whitespace_or_composition_stay_apart() {
        for (catalog_column, live_column) in [
            ("\"amount \"", "\"amount\""),
            ("\"caf\u{e9}\"", "\"cafe\u{301}\""),
        ] {
            let catalog =
                format!("CREATE TABLE t1 (id INTEGER PRIMARY KEY, {catalog_column} INTEGER)");
            let live = format!("CREATE TABLE t1 (id INTEGER PRIMARY KEY, {live_column} INTEGER)");
            let dropped = catalog_column.trim_matches('"');
            for (catalog, live) in [postgres(&catalog, &live), sqlite(&catalog, &live)] {
                assert_eq!(
                    judge(&catalog, live.as_ref()),
                    Verdict::Incompatible {
                        reasons: vec![Incompatibility::ColumnDropped {
                            column: dropped.into()
                        }]
                    },
                    "{catalog_column} against {live_column}"
                );
            }
        }
    }

    #[test]
    fn a_missing_table_is_incompatible() {
        let catalog = shape_of::<SQLiteDialect>(BASE);
        assert_eq!(
            judge(&catalog, None),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::TableMissing]
            }
        );
    }

    #[test]
    fn a_weakened_identity_is_a_weakened_verdict() {
        let catalog = shape_of::<SQLiteDialect>(BASE);
        let live = shape_of::<SQLiteDialect>(BASE).with_replica_identity(ReplicaIdentity::Default);
        assert_eq!(
            judge(&catalog, Some(&live)),
            Verdict::IdentityWeakened(ReplicaIdentity::Default)
        );
    }

    #[test]
    fn a_full_identity_is_not_weakened() {
        let catalog = shape_of::<SQLiteDialect>(BASE);
        let live = shape_of::<SQLiteDialect>(BASE).with_replica_identity(ReplicaIdentity::Full);
        assert_eq!(judge(&catalog, Some(&live)), Verdict::Unchanged);
    }

    /// A publication streaming every change, column and row.
    fn published() -> Publication {
        Publication::Published {
            operations: PublishedChange::ALL.to_vec(),
            columns: None,
            row_filter: None,
        }
    }

    #[test]
    fn an_unpublished_table_is_an_unpublished_verdict() {
        let catalog = shape_of::<PostgreSqlDialect>(BASE);
        let live = shape_of::<PostgreSqlDialect>(BASE);
        assert_eq!(
            judge(
                &catalog,
                Some(&live.clone().with_publication(Publication::Unpublished))
            ),
            Verdict::Unpublished
        );
        assert_eq!(
            judge(&catalog, Some(&live.with_publication(published()))),
            Verdict::Unchanged
        );
    }

    #[test]
    fn a_catalog_column_the_column_list_leaves_out_is_unpublished() {
        let catalog = shape_of::<PostgreSqlDialect>(BASE);
        let live = shape_of::<PostgreSqlDialect>(
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, extra TEXT)",
        )
        .with_publication(Publication::Published {
            operations: PublishedChange::ALL.to_vec(),
            columns: Some(vec!["id".into(), "v".into()]),
            row_filter: None,
        });
        assert_eq!(
            judge(&catalog, Some(&live)),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnUnpublished {
                    column: "note".into()
                }]
            }
        );
    }

    const COMPUTED: &str = "CREATE TABLE r (a INTEGER PRIMARY KEY, \
                            archived BOOLEAN GENERATED ALWAYS AS (a IS NOT NULL) STORED)";

    /// `ddl` as a source whose publication streams column `a` alone.
    fn streaming_a(ddl: &str) -> TableShape {
        shape_of::<PostgreSqlDialect>(ddl).with_publication(Publication::Published {
            operations: PublishedChange::ALL.to_vec(),
            columns: Some(vec!["a".into()]),
            row_filter: None,
        })
    }

    #[test]
    fn a_computed_column_the_column_list_leaves_out_keeps_the_table() {
        let catalog = shape_of::<PostgreSqlDialect>(COMPUTED);
        assert_eq!(
            judge(&catalog, Some(&streaming_a(COMPUTED))),
            Verdict::Unchanged
        );
    }

    #[test]
    fn a_column_computed_only_at_the_source_the_column_list_leaves_out_is_unpublished() {
        let catalog = shape_of::<PostgreSqlDialect>(
            "CREATE TABLE r (a INTEGER PRIMARY KEY, archived BOOLEAN)",
        );
        assert_eq!(
            judge(&catalog, Some(&streaming_a(COMPUTED))),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnUnpublished {
                    column: "archived".into()
                }]
            }
        );
    }

    #[test]
    fn a_column_list_names_an_unquoted_catalog_column_by_its_stored_name() {
        let ddl = "CREATE TABLE t1 (ID INTEGER PRIMARY KEY, Amount INTEGER)";
        let catalog = shape_of::<PostgreSqlDialect>(ddl);
        let live = shape_of::<PostgreSqlDialect>(ddl).with_publication(Publication::Published {
            operations: PublishedChange::ALL.to_vec(),
            columns: Some(vec!["id".into(), "amount".into()]),
            row_filter: None,
        });
        assert_eq!(judge(&catalog, Some(&live)), Verdict::Unchanged);
    }

    #[test]
    fn publication_reasons_follow_the_shape_reasons() {
        let catalog = shape_of::<PostgreSqlDialect>(BASE);
        let live =
            shape_of::<PostgreSqlDialect>("CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)")
                .with_publication(Publication::Published {
                    operations: vec![PublishedChange::Update, PublishedChange::Insert],
                    columns: Some(vec!["id".into()]),
                    row_filter: Some("(v > 0)".into()),
                });
        assert_eq!(
            judge(&catalog, Some(&live)),
            Verdict::Incompatible {
                reasons: vec![
                    Incompatibility::ColumnUnpublished { column: "v".into() },
                    Incompatibility::ColumnDropped {
                        column: "note".into()
                    },
                    Incompatibility::OperationsUnpublished {
                        operations: vec![PublishedChange::Delete, PublishedChange::Truncate],
                    },
                    Incompatibility::RowFiltered {
                        filter: "(v > 0)".into()
                    },
                ]
            }
        );
    }

    #[test]
    fn every_reason_survives_in_one_verdict() {
        let live = "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT, extra INTEGER NOT NULL, PRIMARY KEY (id, extra))";
        let (catalog, live) = sqlite(BASE, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![
                    Incompatibility::ColumnRetyped {
                        column: "v".into(),
                        catalog: "INT".into(),
                        live: "TEXT".into(),
                    },
                    Incompatibility::ColumnDropped {
                        column: "note".into()
                    },
                    Incompatibility::ColumnNotAddedNullSafe {
                        column: "extra".into()
                    },
                    Incompatibility::PrimaryKeyChanged {
                        catalog: vec!["id".into()],
                        live: vec!["id".into(), "extra".into()],
                    },
                ]
            }
        );
    }

    #[test]
    fn refusal_reasons_follow_the_verdict() {
        let (catalog, live) = sqlite(
            BASE,
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, extra TEXT)",
        );
        assert_eq!(refusal_reasons(&catalog, live.as_ref()), None);
        let (catalog, live) = sqlite(BASE, "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)");
        assert_eq!(
            refusal_reasons(&catalog, live.as_ref()),
            Some(vec![Incompatibility::ColumnDropped {
                column: "note".into()
            }])
        );
    }

    #[test]
    fn refusal_reasons_preserve_each_weakened_identity_before_shape_changes() {
        let catalog = shape_of::<PostgreSqlDialect>(BASE);
        let changed = shape_of::<PostgreSqlDialect>("CREATE TABLE t1 (id INTEGER PRIMARY KEY)");
        for identity in [
            ReplicaIdentity::Default,
            ReplicaIdentity::Nothing,
            ReplicaIdentity::Index,
        ] {
            let live = changed.clone().with_replica_identity(identity);
            assert_eq!(
                refusal_reasons(&catalog, Some(&live)),
                Some(vec![Incompatibility::IdentityWeakened { identity }])
            );
        }
        let full = changed.with_replica_identity(ReplicaIdentity::Full);
        assert_eq!(
            refusal_reasons(&catalog, Some(&full)),
            Some(vec![
                Incompatibility::ColumnDropped { column: "v".into() },
                Incompatibility::ColumnDropped {
                    column: "note".into()
                },
            ])
        );
        let unchanged = catalog.clone().with_replica_identity(ReplicaIdentity::Full);
        assert_eq!(refusal_reasons(&catalog, Some(&unchanged)), None);
    }

    #[test]
    fn refusal_reasons_report_an_unpublished_table_before_its_identity_and_shape() {
        let catalog = shape_of::<PostgreSqlDialect>(BASE);
        let changed = shape_of::<PostgreSqlDialect>("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
            .with_replica_identity(ReplicaIdentity::Default);
        assert_eq!(
            refusal_reasons(
                &catalog,
                Some(&changed.clone().with_publication(Publication::Unpublished))
            ),
            Some(vec![Incompatibility::Unpublished])
        );
        assert_eq!(
            refusal_reasons(&catalog, Some(&changed.with_publication(published()))),
            Some(vec![Incompatibility::IdentityWeakened {
                identity: ReplicaIdentity::Default
            }])
        );
    }
}
