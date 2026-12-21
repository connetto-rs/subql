use std::collections::BTreeMap;
use std::io::Write as _;

use pg_diesel::database::PgDieselDatabaseBuilder;
use sql_traits::structs::SchemaFingerprint;
use sql_traits::traits::{
    CheckConstraintLike, ColumnLike, DatabaseLike, ForeignKeyLike, FunctionLike, IndexLike,
    PolicyLike, TableLike, TriggerLike,
};
use subql::PgDieselDatabase;

use super::common;

fn fingerprints(database: &PgDieselDatabase) -> BTreeMap<(String, String), SchemaFingerprint> {
    database
        .tables()
        .map(|table| {
            (
                (
                    table.table_schema().unwrap_or_default().to_owned(),
                    table.table_name().to_owned(),
                ),
                table
                    .schema_fingerprint(database)
                    .expect("a table fingerprint"),
            )
        })
        .collect()
}

fn index_metadata(
    index: &pg_diesel::model_metadata::PgIndexEntry,
    database: &PgDieselDatabase,
) -> String {
    format!(
        "{:?}",
        (
            IndexLike::name(index),
            IndexLike::constraint_name(index, database),
            IndexLike::keys(index, database)
                .expect("index keys")
                .collect::<Vec<_>>(),
            index.is_unique(),
            IndexLike::is_valid(index, database),
            IndexLike::include_column_names(index).collect::<Vec<_>>(),
            index.access_method(),
            index.predicate(),
            index.nulls_distinct(),
            sql_traits::traits::TableIndexLike::deferral(index, database),
        )
    )
}
fn constraints(
    table: &pg_diesel::model_metadata::PgTable,
    database: &PgDieselDatabase,
    facts: &mut Vec<String>,
) {
    facts.extend(
        table
            .check_constraints(database)
            .expect("table checks")
            .map(|constraint| {
                format!(
                    "check={:?}",
                    (
                        CheckConstraintLike::constraint_name(constraint, database),
                        CheckConstraintLike::expression(constraint, database),
                        constraint.no_inherit(),
                        constraint.is_enforced(),
                        CheckConstraintLike::is_validated(constraint, database)
                    )
                )
            }),
    );
    facts.extend(
        table
            .foreign_keys(database)
            .expect("table foreign keys")
            .map(|constraint| {
                format!(
                    "foreign={:?}",
                    (
                        constraint.foreign_key_name(),
                        constraint
                            .host_columns(database)
                            .expect("foreign key columns")
                            .map(ColumnLike::column_name)
                            .collect::<Vec<_>>(),
                        constraint.referenced_table_name(),
                        constraint.referenced_column_names().collect::<Vec<_>>(),
                        constraint.on_delete(database),
                        constraint.on_update(database),
                        constraint.match_kind(database),
                        ForeignKeyLike::deferral(constraint, database),
                        ForeignKeyLike::is_validated(constraint, database),
                        ForeignKeyLike::is_enforced(constraint, database)
                    )
                )
            }),
    );
    let indexes = table
        .indices(database)
        .expect("table indexes")
        .map(|index| ("index", index))
        .chain(
            table
                .unique_indices(database)
                .expect("unique indexes")
                .map(|index| ("unique", index)),
        )
        .chain(
            table
                .exclusion_indices(database)
                .expect("exclusion indexes")
                .map(|index| ("exclusion", index)),
        );
    facts
        .extend(indexes.map(|(kind, index)| format!("{kind}={}", index_metadata(index, database))));
}
fn metadata(database: &PgDieselDatabase) -> BTreeMap<(String, String), Vec<String>> {
    database
        .tables()
        .map(|table| {
            let mut facts = vec![format!(
                "rls={:?},force={:?}",
                table.has_row_level_security(database),
                table.has_forced_row_level_security(database)
            )];
            facts.extend(
                table
                    .policies(database)
                    .expect("table policies")
                    .map(|policy| {
                        format!(
                            "policy={:?}",
                            (
                                policy.name(),
                                policy.command(),
                                policy.policy_type(),
                                policy.roles(database).collect::<Vec<_>>(),
                                policy.using_clause(database),
                                policy.check_clause(database)
                            )
                        )
                    }),
            );
            constraints(table, database, &mut facts);
            facts.extend(
                table
                    .triggers(database)
                    .expect("table triggers")
                    .map(|trigger| {
                        format!(
                            "trigger={:?}",
                            (
                                trigger.name(),
                                trigger.events(),
                                trigger.timing(),
                                trigger.orientation(),
                                trigger.condition(),
                                trigger.transition_tables().collect::<Vec<_>>(),
                                trigger.enablement(database),
                                trigger.deferral(),
                                trigger.function_name(),
                                trigger.statements()
                            )
                        )
                    }),
            );
            facts.sort();
            (
                (
                    table.table_schema().unwrap_or_default().to_owned(),
                    table.table_name().to_owned(),
                ),
                facts,
            )
        })
        .collect()
}

fn functions(database: &PgDieselDatabase) -> BTreeMap<String, String> {
    database
        .functions()
        .map(|function| {
            let identity = format!(
                "{:?}({:?})",
                function.target_name(),
                function.argument_type_names(database).collect::<Vec<_>>()
            );
            let definition = format!(
                "{:?} {:?} {:?} {:?}",
                (
                    function.return_type_name(database),
                    function.returns_set(),
                    function.argument_modes().collect::<Vec<_>>(),
                    function.argument_defaults().collect::<Vec<_>>()
                ),
                (
                    function.language(),
                    function.written_body(),
                    function.configuration_parameters()
                ),
                (
                    function.null_input_behavior(),
                    function.volatility(),
                    function.is_leakproof(),
                    function.security_mode()
                ),
                (
                    function.owner(database),
                    function.is_executable_by_public(database)
                )
            );
            (identity, definition)
        })
        .collect()
}

fn check(name: &str, ddl: &str, committed: fn() -> PgDieselDatabase) {
    let database = common::pg_database();
    database.apply(ddl);
    let rows = database
        .connect()
        .build_transaction()
        .repeatable_read()
        .read_only()
        .run(|connection| {
            PgDieselDatabaseBuilder::default()
                .connection(connection)
                .catalog(database.name())
                .schema("public")
                .fetch()
        })
        .expect("catalog rows read in one transaction");
    if std::env::var("SUBQL_WRITE_CATALOGS").as_deref() == Ok("1") {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/testing/catalogs")
            .join(format!("{name}.postcard.lz4"));
        let bytes = postcard::to_stdvec(&rows).expect("serializable catalog rows");
        let mut encoder = lz4::EncoderBuilder::new()
            .build(std::fs::File::create(path).expect("a writable fixture"))
            .expect("an LZ4 encoder");
        encoder.write_all(&bytes).expect("the complete catalog");
        encoder.finish().1.expect("a complete LZ4 frame");
        return;
    }
    let fresh = PgDieselDatabase::try_from(rows).expect("a fresh catalog");
    let committed = committed();
    assert_eq!(fingerprints(&committed), fingerprints(&fresh), "{name}");
    assert_eq!(metadata(&committed), metadata(&fresh), "{name}");
    assert_eq!(functions(&committed), functions(&fresh), "{name}");
}

#[test]
fn fuzz_orders() {
    check(
        "fuzz_orders",
        include_str!("../../src/testing/catalogs/fuzz_orders.sql"),
        subql::testing::catalogs::fuzz_orders,
    );
}

#[test]
fn aggregate_orders() {
    check(
        "aggregate_orders",
        include_str!("../../src/testing/catalogs/aggregate_orders.sql"),
        subql::testing::catalogs::aggregate_orders,
    );
}

#[test]
fn rls_aggregate_orders() {
    check(
        "rls_aggregate_orders",
        include_str!("../../src/testing/catalogs/rls_aggregate_orders.sql"),
        subql::testing::catalogs::rls_aggregate_orders,
    );
}

#[test]
fn predicate() {
    check(
        "predicate",
        include_str!("../../src/testing/catalogs/predicate.sql"),
        subql::testing::catalogs::predicate,
    );
}

#[test]
fn temporal() {
    check(
        "temporal",
        include_str!("../../src/testing/catalogs/temporal.sql"),
        subql::testing::catalogs::temporal,
    );
}

#[test]
fn dispatch_orders() {
    check(
        "dispatch_orders",
        include_str!("../../src/testing/catalogs/dispatch_orders.sql"),
        subql::testing::catalogs::dispatch_orders,
    );
}

#[test]
fn dispatch_shared() {
    check(
        "dispatch_shared",
        include_str!("../../src/testing/catalogs/dispatch_shared.sql"),
        subql::testing::catalogs::dispatch_shared,
    );
}

#[test]
fn lookups() {
    check(
        "lookups",
        include_str!("../../src/testing/catalogs/lookups.sql"),
        subql::testing::catalogs::lookups,
    );
}

#[test]
fn dispatch_orders_folded() {
    check(
        "dispatch_orders_folded",
        include_str!("../../src/testing/catalogs/dispatch_orders_folded.sql"),
        subql::testing::catalogs::dispatch_orders_folded,
    );
}

#[test]
fn registration() {
    check(
        "registration",
        include_str!("../../src/testing/catalogs/registration.sql"),
        subql::testing::catalogs::registration,
    );
}

#[test]
fn registration_rls() {
    check(
        "registration_rls",
        include_str!("../../src/testing/catalogs/registration_rls.sql"),
        subql::testing::catalogs::registration_rls,
    );
}

#[test]
fn registration_membership_1() {
    check(
        "registration_membership_1",
        include_str!("../../src/testing/catalogs/registration_membership_1.sql"),
        subql::testing::catalogs::registration_membership_1,
    );
}

#[test]
fn registration_membership_2() {
    check(
        "registration_membership_2",
        include_str!("../../src/testing/catalogs/registration_membership_2.sql"),
        subql::testing::catalogs::registration_membership_2,
    );
}

#[test]
fn registration_membership_3() {
    check(
        "registration_membership_3",
        include_str!("../../src/testing/catalogs/registration_membership_3.sql"),
        subql::testing::catalogs::registration_membership_3,
    );
}

#[test]
fn registration_membership_4() {
    check(
        "registration_membership_4",
        include_str!("../../src/testing/catalogs/registration_membership_4.sql"),
        subql::testing::catalogs::registration_membership_4,
    );
}

#[test]
fn term_events() {
    check(
        "term_events",
        include_str!("../../src/testing/catalogs/term_events.sql"),
        subql::testing::catalogs::term_events,
    );
}

#[test]
fn decoder_roundtrip() {
    check(
        "decoder_roundtrip",
        include_str!("../../src/testing/catalogs/decoder_roundtrip.sql"),
        subql::testing::catalogs::decoder_roundtrip,
    );
}
