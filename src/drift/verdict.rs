//! The drift judgment: a catalog shape against a live shape.
//!
//! [`judge`] compares the consumer's fixed catalog shape of one table
//! against the live shape, or a missing live table, and answers the
//! verdict the vocabulary fixes: unchanged, allowed additions,
//! incompatible with every reason, identity weakened, or unpublished. A renamed
//! column reads as a drop plus an add, since the judgment compares
//! names and a rename is exactly that on the wire.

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
            reasons: vec![Incompatibility::TableMissing],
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

/// Pair `CHECK` expressions as a multiset and report unmatched occurrences.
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
    use crate::drift::test_shape::shape_of;
    use sqlparser::dialect::PostgreSqlDialect;
    use std::{format, vec};

    fn postgres(catalog: &str, live: &str) -> (TableShape, Option<TableShape>) {
        (
            shape_of(&PostgreSqlDialect {}, catalog),
            Some(shape_of(&PostgreSqlDialect {}, live)),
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
    fn a_nullability_change_is_incompatible_in_either_direction() {
        for nullable in [false, true] {
            let nullability = if nullable { "" } else { "NOT NULL" };
            let (catalog, live) = postgres(
                &format!("CREATE TABLE t1 (note TEXT {nullability} DEFAULT '')"),
                &format!("CREATE TABLE t1 (note TEXT {nullability})"),
            );
            assert_eq!(
                judge(&catalog, live.as_ref()),
                if nullable {
                    Verdict::Unchanged
                } else {
                    Verdict::Incompatible {
                        reasons: vec![Incompatibility::ColumnDefaultDropped {
                            column: "note".into(),
                        }],
                    }
                }
            );
        }
        let (catalog, live) = (
            shape_of(
                &PostgreSqlDialect {},
                "CREATE TABLE t1 (note TEXT NOT NULL)",
            ),
            shape_of(&PostgreSqlDialect {}, "CREATE TABLE t1 (note TEXT)"),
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
            shape_of(&PostgreSqlDialect {}, "CREATE TABLE t1 (note TEXT)"),
            shape_of(
                &PostgreSqlDialect {},
                "CREATE TABLE t1 (note TEXT NOT NULL)",
            ),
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
    fn a_changed_check_among_unchanged_ones_is_reported() {
        let with_checks = |checks: &str| {
            shape_of(
                &PostgreSqlDialect {},
                &format!("CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT{checks})"),
            )
        };
        let positive = with_checks(", CHECK (v > 0)").checks()[0].clone();
        let negative = with_checks(", CHECK (v > -5)").checks()[0].clone();
        let added = Incompatibility::CheckAdded {
            expression: positive.clone(),
        };
        let dropped = Incompatibility::CheckDropped {
            expression: positive.clone(),
        };
        let changed = Incompatibility::CheckChanged {
            catalog: positive,
            live: negative,
        };
        for (catalog_checks, live_checks, reasons) in [
            ("", ", CHECK (v > 0)", vec![added.clone()]),
            (", CHECK (v > 0)", "", vec![dropped.clone()]),
            (", CHECK (v > 0)", ", CHECK (v > -5)", vec![changed.clone()]),
            (
                ", CHECK (v > 0), CHECK (note IS NOT NULL)",
                ", CHECK (note IS NOT NULL), CHECK (v > -5)",
                vec![changed.clone()],
            ),
            (
                ", CHECK (v > 0), CHECK (note IS NOT NULL)",
                ", CHECK (note IS NOT NULL), CHECK (v > 0)",
                vec![],
            ),
            (
                ", CHECK (v > 0), CHECK (v > 0)",
                ", CHECK (v > 0)",
                vec![dropped],
            ),
            (
                ", CHECK (v > 0)",
                ", CHECK (v > 0), CHECK (v > 0)",
                vec![added],
            ),
            (
                ", CHECK (v > 0), CHECK (v > 0), CHECK (v > -5)",
                ", CHECK (v > 0), CHECK (v > -5), CHECK (v > -5)",
                vec![changed],
            ),
        ] {
            let catalog = with_checks(catalog_checks);
            let live = with_checks(live_checks);
            let expected = if reasons.is_empty() {
                Verdict::Unchanged
            } else {
                Verdict::Incompatible { reasons }
            };
            assert_eq!(judge(&catalog, Some(&live)), expected);
        }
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
            let (catalog, live) = postgres(&catalog, &live);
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

    /// A publication streaming every change, column and row.
    fn published() -> Publication {
        Publication::Published {
            operations: PublishedChange::ALL.to_vec(),
            columns: None,
            row_filter: None,
        }
    }

    const COMPUTED: &str = "CREATE TABLE r (a INTEGER PRIMARY KEY, \
                            archived BOOLEAN GENERATED ALWAYS AS (a IS NOT NULL) STORED)";

    /// `ddl` as a source whose publication streams column `a` alone.
    fn streaming_a(ddl: &str) -> TableShape {
        shape_of(&PostgreSqlDialect {}, ddl).with_publication(Publication::Published {
            operations: PublishedChange::ALL.to_vec(),
            columns: Some(vec!["a".into()]),
            row_filter: None,
        })
    }

    #[test]
    fn a_computed_column_the_column_list_leaves_out_keeps_the_table() {
        let catalog = shape_of(&PostgreSqlDialect {}, COMPUTED);
        assert_eq!(
            judge(&catalog, Some(&streaming_a(COMPUTED))),
            Verdict::Unchanged
        );
        let catalog = shape_of(
            &PostgreSqlDialect {},
            "CREATE TABLE r (a INTEGER PRIMARY KEY, archived BOOLEAN)",
        );
        assert_eq!(
            judge(&catalog, Some(&streaming_a(COMPUTED))),
            Verdict::Incompatible {
                reasons: vec![Incompatibility::ColumnUnpublished {
                    column: "archived".into(),
                }],
            }
        );
    }

    #[test]
    fn publication_reasons_follow_the_shape_reasons() {
        let catalog = shape_of(&PostgreSqlDialect {}, BASE);
        let live = shape_of(
            &PostgreSqlDialect {},
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)",
        )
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
        let live =
            "CREATE TABLE t1 (id INTEGER, v TEXT, extra INTEGER NOT NULL, PRIMARY KEY (id, extra))";
        let (catalog, live) = postgres(BASE, live);
        assert_eq!(
            judge(&catalog, live.as_ref()),
            Verdict::Incompatible {
                reasons: vec![
                    Incompatibility::ColumnRetyped {
                        column: "v".into(),
                        catalog: catalog.columns()[1].type_normalized().into(),
                        live: live.as_ref().unwrap().columns()[1].type_normalized().into(),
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
        for live in [
            BASE,
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, extra TEXT)",
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER, note TEXT, extra TEXT NOT NULL DEFAULT '')",
        ] {
            let (catalog, live) = postgres(BASE, live);
            assert_eq!(refusal_reasons(&catalog, live.as_ref()), None);
        }
        let (catalog, live) = postgres(BASE, "CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)");
        assert_eq!(
            refusal_reasons(&catalog, live.as_ref()),
            Some(vec![Incompatibility::ColumnDropped {
                column: "note".into()
            }])
        );
    }

    #[test]
    fn refusal_reasons_preserve_each_weakened_identity_before_shape_changes() {
        let catalog = shape_of(&PostgreSqlDialect {}, BASE);
        let changed = shape_of(
            &PostgreSqlDialect {},
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY)",
        );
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
        let catalog = shape_of(&PostgreSqlDialect {}, BASE);
        let changed = shape_of(
            &PostgreSqlDialect {},
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY)",
        )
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
