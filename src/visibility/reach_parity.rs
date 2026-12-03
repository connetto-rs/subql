//! The reach index against `rlsish` itself on every rls-parity fixture.
//!
//! `rlsish::parity::flips` proves on these fixtures, against PostgreSQL, that
//! `rlsish::reads` covers every row whose deletion changes what a caller
//! sees. The index only has to answer as `rlsish` does, which needs no
//! database.

#![expect(
    clippy::unwrap_used,
    reason = "a fixture the test cannot read fails it"
)]
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec::Vec;

use rlsish::{Image, Read, Request, Settings, Statement};
use sql_traits::parity::{fixtures, Case};
use sql_traits::prelude::{ColumnLike, DatabaseLike, TableLike};
use sql_traits::structs::{Deployment, ParserDB};
use sqlparser::ast::{Expr, SetExpr, Statement as Sql, TableObject, Value};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use super::judging::Rules;
use crate::backend::Postgres;
use crate::{catalog_helpers, TableId};

/// What `rlsish` answers for one table with row-level security under one
/// acting role.
struct Walk {
    table: TableId,
    role: String,
    reads: Vec<(TableId, Read)>,
    settings: Settings,
}

/// `rlsish`'s own answers for every table with row-level security of
/// `database` under every acting role of `deployment`.
fn walks(database: &ParserDB, deployment: &Deployment) -> Result<Vec<Walk>, rlsish::Error> {
    let mut walks = Vec::new();
    for table in database.tables() {
        let table_id = TableId::try_from(database.table_id(table).unwrap()).unwrap();
        if !catalog_helpers::rls_of(database, table, table_id).unwrap() {
            continue;
        }
        let names = catalog_helpers::quoted_column_names(database, table_id, table, None).unwrap();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        for role in deployment.acting_roles() {
            let reads =
                rlsish::reads(database, table, Statement::Select { columns: &names }, role)?
                    .into_iter()
                    .map(|read| {
                        let read_table = read.table(database).unwrap();
                        let read_id = TableId::try_from(database.table_id(read_table).unwrap());
                        (read_id.unwrap(), read)
                    })
                    .collect();
            let settings =
                rlsish::settings(database, table, Statement::Select { columns: &names }, role)?;
            walks.push(Walk {
                table: table_id,
                role: role.to_string(),
                reads,
                settings,
            });
        }
    }
    Ok(walks)
}

/// Every row `case`'s seed inserts, by table, each as the image `rlsish`
/// reads, a cell the seed spells as anything but a literal left out.
fn seeded(case: &Case, database: &ParserDB) -> Vec<(TableId, Image)> {
    let mut rows = Vec::new();
    for statement in Parser::parse_sql(&PostgreSqlDialect {}, &case.seed).unwrap() {
        let Sql::Insert(insert) = statement else {
            continue;
        };
        let TableObject::TableName(name) = &insert.table else {
            continue;
        };
        let table_id =
            catalog_helpers::table_id::<Postgres, _>(database, &name.to_string()).unwrap();
        let table = catalog_helpers::lookup_table(database, table_id).unwrap();
        let columns: Vec<String> = if insert.columns.is_empty() {
            table
                .columns(database)
                .unwrap()
                .map(|column| column.column_name().to_string())
                .collect()
        } else {
            insert
                .columns
                .iter()
                .map(|column| {
                    let ident = column.0.last().unwrap().as_ident().unwrap();
                    let id = catalog_helpers::column_id_for_name::<Postgres, _>(
                        database,
                        table_id,
                        &ident.value,
                        ident.quote_style.is_some(),
                    )
                    .unwrap();
                    table
                        .column_by_id(usize::from(id), database)
                        .unwrap()
                        .unwrap()
                        .column_name()
                        .to_string()
                })
                .collect()
        };
        let Some(SetExpr::Values(values)) = insert.source.as_deref().map(|query| &*query.body)
        else {
            continue;
        };
        for row in &values.rows {
            let image: Image = columns
                .iter()
                .zip(&row.content)
                .filter_map(|(column, cell)| {
                    let Expr::Value(literal) = cell else {
                        return None;
                    };
                    let text = match &literal.value {
                        Value::SingleQuotedString(text) => Some(text.clone()),
                        Value::Number(digits, _) => Some(digits.clone()),
                        Value::Boolean(truth) => Some(truth.to_string()),
                        Value::Null => None,
                        _ => return None,
                    };
                    Some((column.clone(), text))
                })
                .collect();
            rows.push((table_id, image));
        }
    }
    rows
}

#[test]
fn the_index_answers_as_rlsish_on_every_fixture() {
    let mut cases = 0;
    let mut rows_judged = 0;
    for fixture in fixtures() {
        let fixture = fixture.unwrap();
        let case = &fixture.case;
        let deployment = case.config.deployment().unwrap();
        let Ok(database) = ParserDB::parse::<PostgreSqlDialect>(&case.schema) else {
            continue;
        };
        let database = Arc::new(database);
        let built = Rules::new(Arc::clone(&database), deployment.clone());
        let walks = match walks(&database, &deployment) {
            Ok(walks) => walks,
            Err(refusal) => {
                assert!(
                    built.is_err(),
                    "{}: rlsish refuses {refusal} where the index builds",
                    case.name
                );
                continue;
            }
        };
        let rules = built.unwrap_or_else(|error| panic!("{}: {error}", case.name));
        cases += 1;
        tables_match(case, &database, &rules, &walks);
        settings_match(case, &rules, &walks);
        rows_judged += rows_match(case, &database, &deployment, &rules, &walks);
    }
    assert!(cases > 0, "no fixture built an index");
    assert!(rows_judged > 0, "no seeded row was judged");
}

/// Asserts the index reaches from and to each table the tables `walks` do.
fn tables_match(case: &Case, database: &ParserDB, rules: &Rules<ParserDB>, walks: &[Walk]) {
    let reach = rules.reach();
    let mut read_by: BTreeMap<TableId, BTreeSet<TableId>> = BTreeMap::new();
    let mut reaching: BTreeMap<TableId, BTreeSet<TableId>> = BTreeMap::new();
    for walk in walks {
        read_by.entry(walk.table).or_default();
        for (read, _) in &walk.reads {
            read_by.entry(walk.table).or_default().insert(*read);
            reaching.entry(*read).or_default().insert(walk.table);
        }
    }
    let set = |tables: &[TableId]| tables.iter().copied().collect::<BTreeSet<_>>();
    for table in database.tables() {
        let id = TableId::try_from(database.table_id(table).unwrap()).unwrap();
        assert_eq!(
            set(reach.read_by(id)),
            read_by.remove(&id).unwrap_or_default(),
            "{}: read_by({})",
            case.name,
            table.table_name()
        );
        assert_eq!(
            set(reach.reaching(id)),
            reaching.remove(&id).unwrap_or_default(),
            "{}: reaching({})",
            case.name,
            table.table_name()
        );
    }
}

/// Asserts the index finds a table under a role depending on a setting
/// exactly when `rlsish` reads that setting there.
fn settings_match(case: &Case, rules: &Rules<ParserDB>, walks: &[Walk]) {
    let reach = rules.reach();
    let mut settings: BTreeSet<&str> = walks
        .iter()
        .flat_map(|walk| walk.settings.named())
        .collect();
    settings.insert("rlsish.unread");
    for walk in walks {
        for setting in &settings {
            assert_eq!(
                reach
                    .depending(setting, &walk.role)
                    .any(|table| table == walk.table),
                walk.settings.reads(setting),
                "{}: {} under {} depending on {setting}",
                case.name,
                walk.table,
                walk.role
            );
        }
    }
}

/// Asserts every seeded row concerns each caller's read of each table
/// exactly when one of `rlsish`'s reads concerns it, and counts the rows
/// judged.
fn rows_match(
    case: &Case,
    database: &ParserDB,
    deployment: &Deployment,
    rules: &Rules<ParserDB>,
    walks: &[Walk],
) -> usize {
    let seeded = seeded(case, database);
    let mut judged = 0;
    for caller in &case.config.callers {
        if !deployment.acting_roles().any(|role| role == caller.role) {
            continue;
        }
        let request = Request {
            role: caller.role.clone(),
            settings: caller.settings.clone(),
        };
        for walk in walks.iter().filter(|walk| walk.role == caller.role) {
            for (changed, image) in &seeded {
                let expected = walk.reads.iter().any(|(read_id, read)| {
                    read_id == changed
                        && read
                            .concerns(database, deployment, &request, image)
                            .unwrap_or(true)
                });
                let mut concerned = [false];
                rules.concerned_images(
                    *changed,
                    walk.table,
                    &[Some(image.clone())],
                    core::slice::from_ref(&request),
                    &mut concerned,
                );
                assert_eq!(
                    concerned[0], expected,
                    "{}: {} reading {} as {}, a row of {changed}",
                    case.name, walk.table, changed, caller.name
                );
                judged += 1;
            }
        }
    }
    judged
}
