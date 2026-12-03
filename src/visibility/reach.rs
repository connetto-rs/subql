//! The index behind [`PolicyReach`](super::PolicyReach) for the policies
//! judging PostgreSQL row-level security through `rlsish`.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::ops::ControlFlow;

use rlsish::{Read, Rule, Settings, Statement};
use sql_traits::prelude::DatabaseLike;
use sql_traits::structs::Deployment;
use sqlparser::ast::{visit_expressions, Expr, Ident};

use super::judging::JudgeError;
use crate::backend::Postgres;
use crate::{catalog_helpers, ColumnId, TableId};

/// The own columns a table's read rule names under each acting role,
/// [`None`] for every column.
type RoleColumns = BTreeMap<String, Option<Box<[ColumnId]>>>;

/// One place the `SELECT` policies of a table read another table when a
/// role acts.
pub struct Reading {
    /// The table whose policies read.
    pub(crate) table: TableId,
    /// The acting role the policies read under.
    pub(crate) role: String,
    /// What they read.
    pub(crate) read: Read,
}

/// What the `SELECT` policies of every table with row-level security read,
/// for every acting role of a deployment.
pub struct Reach {
    /// For each table read, every place a policy reads it.
    readings: BTreeMap<TableId, Vec<Reading>>,
    /// For each table read, the tables whose policies read it.
    reaching: BTreeMap<TableId, Vec<TableId>>,
    /// For each table with row-level security, the tables its policies read.
    read_by: BTreeMap<TableId, Vec<TableId>>,
    /// For each table with row-level security, the own columns its read rule
    /// names under each acting role.
    columns: BTreeMap<TableId, RoleColumns>,
    /// For each table with row-level security, the request settings its
    /// policies read under each acting role.
    settings: BTreeMap<TableId, BTreeMap<String, Settings>>,
    /// The acting roles the index walked the policies under.
    roles: Vec<String>,
}

impl Reach {
    /// The index of `database`'s policies under `deployment`'s acting roles.
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when the catalog cannot list a table or its columns, or
    /// `rlsish` cannot walk a table's policies, such as for a policy reading a
    /// relation the schema does not hold.
    pub(crate) fn new<DB: DatabaseLike>(
        database: &DB,
        deployment: &Deployment,
    ) -> Result<Self, JudgeError> {
        let mut reach = Self {
            readings: BTreeMap::new(),
            reaching: BTreeMap::new(),
            read_by: BTreeMap::new(),
            columns: BTreeMap::new(),
            settings: BTreeMap::new(),
            roles: deployment.acting_roles().map(String::from).collect(),
        };
        for table in database.tables() {
            let Some(table_id) = database
                .table_id(table)
                .and_then(|id| TableId::try_from(id).ok())
            else {
                continue;
            };
            if !catalog_helpers::rls_of(database, table, table_id)? {
                continue;
            }
            let names = catalog_helpers::quoted_column_names(database, table_id, table, None)?;
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let mut columns = BTreeMap::new();
            let mut settings = BTreeMap::new();
            for role in &reach.roles {
                let statement = Statement::Select { columns: &names };
                for read in rlsish::reads(database, table, statement, role)? {
                    let read_id = read
                        .table(database)
                        .and_then(|read_table| database.table_id(read_table))
                        .and_then(|id| TableId::try_from(id).ok())
                        .ok_or_else(|| {
                            rlsish::Error::UnresolvedRelation(read.name().to_string())
                        })?;
                    insert_once(reach.reaching.entry(read_id).or_default(), table_id);
                    insert_once(reach.read_by.entry(table_id).or_default(), read_id);
                    reach.readings.entry(read_id).or_default().push(Reading {
                        table: table_id,
                        role: role.clone(),
                        read,
                    });
                }
                let rule_columns = match rlsish::read_rule(database, table, &names, role) {
                    Ok(Rule::Exempt | Rule::Raised(_)) => Some(Box::default()),
                    Ok(Rule::Condition(condition)) => {
                        Some(own_columns(database, table_id, &condition))
                    }
                    Err(_) => None,
                };
                columns.insert(role.clone(), rule_columns);
                let statement = Statement::Select { columns: &names };
                settings.insert(
                    role.clone(),
                    rlsish::settings(database, table, statement, role)?,
                );
            }
            reach.columns.insert(table_id, columns);
            reach.settings.insert(table_id, settings);
        }
        Ok(reach)
    }

    pub(crate) fn reaching(&self, table: TableId) -> &[TableId] {
        self.reaching.get(&table).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn read_by(&self, table: TableId) -> &[TableId] {
        self.read_by.get(&table).map_or(&[], Vec::as_slice)
    }

    /// Every place the policies of `reading` read `read`.
    pub(crate) fn readings(
        &self,
        read: TableId,
        reading: TableId,
    ) -> impl Iterator<Item = &Reading> + '_ {
        self.readings
            .get(&read)
            .into_iter()
            .flatten()
            .filter(move |each| each.table == reading)
    }

    /// Whether the index walked the policies under `role`.
    pub(crate) fn walked(&self, role: &str) -> bool {
        self.roles.iter().any(|walked| walked == role)
    }

    pub(crate) fn policy_columns(&self, table: TableId, role: &str) -> Option<&[ColumnId]> {
        match self.columns.get(&table) {
            None => Some(&[]),
            Some(roles) => roles.get(role)?.as_deref(),
        }
    }

    /// The tables with row-level security whose read answers under `role`
    /// may depend on the request setting `setting`, every one of them for a
    /// role the index never walked.
    pub(crate) fn depending<'a>(
        &'a self,
        setting: &'a str,
        role: &'a str,
    ) -> impl Iterator<Item = TableId> + 'a {
        let walked = self.walked(role);
        self.settings
            .iter()
            .filter(move |(_, roles)| {
                !walked || roles.get(role).is_some_and(|read| read.reads(setting))
            })
            .map(|(&table, _)| table)
    }
}

/// Pushes `table` onto `tables` unless it is there already.
fn insert_once(tables: &mut Vec<TableId>, table: TableId) {
    if !tables.contains(&table) {
        tables.push(table);
    }
}

/// The columns of `table_id` an identifier in `condition` may name.
///
/// An identifier inside a subquery may name a column of another table that
/// shares a name with one of `table_id`'s, which counts that column too.
fn own_columns<DB: DatabaseLike>(
    database: &DB,
    table_id: TableId,
    condition: &Expr,
) -> Box<[ColumnId]> {
    let mut columns: Vec<ColumnId> = Vec::new();
    let mut name = |ident: &Ident| {
        if let Some(column) = catalog_helpers::column_id_for_name::<Postgres, DB>(
            database,
            table_id,
            &ident.value,
            ident.quote_style.is_some(),
        ) {
            if !columns.contains(&column) {
                columns.push(column);
            }
        }
    };
    let _: ControlFlow<()> = visit_expressions(condition, |expr| {
        match expr {
            Expr::Identifier(ident) => name(ident),
            Expr::CompoundIdentifier(parts) => {
                if let Some(last) = parts.last() {
                    name(last);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    });
    columns.sort_unstable();
    columns.into_boxed_slice()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use alloc::vec;
    use alloc::vec::Vec;

    use sql_traits::structs::{Deployment, ParserDB, SessionSetting, SettingValue};
    use sqlparser::ast::DataType;
    use sqlparser::dialect::PostgreSqlDialect;

    use super::Reach;
    use crate::backend::{Postgres, Value};
    use crate::rlsish::Request;
    use crate::testing::TestEvent;
    use crate::visibility::judging::JudgeError;
    use crate::visibility::{EventRow, LocalPolicy, PolicyReach};
    use crate::{catalog_helpers, ColumnId, TableId};
    use alloc::collections::BTreeMap;
    use alloc::sync::Arc;

    const SCHEMA: &str = "CREATE ROLE app;
        CREATE TABLE members (doc INT, member TEXT);
        CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, title TEXT);
        CREATE TABLE notes (id INT PRIMARY KEY, body TEXT);
        GRANT SELECT ON docs, members, notes TO app;
        ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
        CREATE POLICY shared ON docs FOR SELECT USING (
            owner = current_setting('app.user_id', true)
            OR EXISTS (SELECT 1 FROM members m
                       WHERE m.doc = docs.id AND m.member = current_setting('app.user_id', true)));";

    fn deployment() -> Deployment {
        let caller =
            SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Text)).unwrap();
        Deployment::new("app", ["app"], vec![caller]).unwrap()
    }

    fn table(database: &ParserDB, name: &str) -> TableId {
        catalog_helpers::table_id::<Postgres, _>(database, name).unwrap()
    }

    fn column(database: &ParserDB, table: TableId, name: &str) -> ColumnId {
        catalog_helpers::column_id::<Postgres, _>(database, table, name).unwrap()
    }

    #[test]
    fn a_setting_names_the_tables_whose_policies_read_it() {
        let database = ParserDB::parse::<PostgreSqlDialect>(SCHEMA).unwrap();
        let reach = Reach::new(&database, &deployment()).unwrap();
        let docs = table(&database, "docs");
        let depending =
            |setting: &str, role: &str| reach.depending(setting, role).collect::<Vec<_>>();
        assert_eq!(depending("app.user_id", "app"), [docs]);
        assert_eq!(
            depending("APP.User_Id", "app"),
            [docs],
            "PostgreSQL folds a setting name's ASCII case"
        );
        assert!(depending("app.tenant_id", "app").is_empty());
        assert_eq!(
            depending("app.tenant_id", "stranger"),
            [docs],
            "a role the index never walked may depend on any setting"
        );
    }

    #[test]
    fn a_policy_subquery_reaches_its_table_both_ways() {
        let database = ParserDB::parse::<PostgreSqlDialect>(SCHEMA).unwrap();
        let reach = Reach::new(&database, &deployment()).unwrap();
        let (docs, members, notes) = (
            table(&database, "docs"),
            table(&database, "members"),
            table(&database, "notes"),
        );
        assert_eq!(reach.reaching(members), [docs]);
        assert_eq!(reach.read_by(docs), [members]);
        assert!(reach.reaching(notes).is_empty());
        assert!(reach.reaching(docs).is_empty());
        assert!(reach.read_by(notes).is_empty());
    }

    #[test]
    fn policy_columns_are_the_own_columns_the_read_rule_names() {
        let database = ParserDB::parse::<PostgreSqlDialect>(SCHEMA).unwrap();
        let reach = Reach::new(&database, &deployment()).unwrap();
        let docs = table(&database, "docs");
        let mut named: Vec<ColumnId> = reach.policy_columns(docs, "app").unwrap().to_vec();
        named.sort_unstable();
        let mut expected = vec![
            column(&database, docs, "id"),
            column(&database, docs, "owner"),
        ];
        expected.sort_unstable();
        assert_eq!(named, expected, "title is never read by the policy");
        assert_eq!(
            reach.policy_columns(table(&database, "notes"), "app"),
            Some(&[][..]),
            "a table without row-level security depends on none of its columns"
        );
        assert_eq!(
            reach.policy_columns(docs, "stranger"),
            None,
            "a role the index never walked depends on every column"
        );
    }

    #[test]
    fn a_policy_reading_a_missing_relation_refuses_the_index() {
        let database = ParserDB::parse::<PostgreSqlDialect>(
            "CREATE ROLE app;
             CREATE TABLE docs (id INT PRIMARY KEY);
             GRANT SELECT ON docs TO app;
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY ghostly ON docs FOR SELECT USING (EXISTS (SELECT 1 FROM ghosts));",
        )
        .unwrap();
        let refused = Reach::new(&database, &deployment());
        assert!(
            matches!(
                refused,
                Err(JudgeError::Judge(rlsish::Error::UnresolvedRelation(_)))
            ),
            "{:?}",
            refused.err()
        );
    }

    fn reading_as(role: &str, user: &str) -> Request {
        Request {
            role: role.into(),
            settings: BTreeMap::from([("app.user_id".into(), user.into())]),
        }
    }

    /// The watchers of `docs` a new row of `members` concerns, given
    /// `schema`, the row's cells and the watchers' requests.
    fn concerned_by_insert(
        schema: &str,
        cells: Vec<Value<Postgres>>,
        watchers: &[Request],
    ) -> Vec<bool> {
        let database = Arc::new(ParserDB::parse::<PostgreSqlDialect>(schema).unwrap());
        let policy: LocalPolicy<ParserDB, Request> =
            LocalPolicy::new(Arc::clone(&database), deployment()).unwrap();
        let event = TestEvent::<Postgres>::insert(table(&database, "members"), cells);
        let row = EventRow::current(&event, &*database).unwrap();
        let mut concerned = vec![false; watchers.len()];
        policy
            .concerned(
                None,
                Some(&row),
                table(&database, "docs"),
                watchers,
                &mut concerned,
            )
            .unwrap();
        concerned
    }

    #[test]
    fn a_membership_concerns_only_the_member_it_names() {
        let concerned = concerned_by_insert(
            SCHEMA,
            vec![Value::Int(1), Value::String("alice".into())],
            &[reading_as("app", "alice"), reading_as("app", "bob")],
        );
        assert_eq!(concerned, [true, false]);
    }

    #[test]
    fn a_read_without_relevance_concerns_every_watcher() {
        let concerned = concerned_by_insert(
            "CREATE ROLE app;
             CREATE TABLE members (doc INT, member TEXT);
             CREATE TABLE docs (id INT PRIMARY KEY);
             GRANT SELECT ON docs, members TO app;
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY shared ON docs FOR SELECT USING (
                 EXISTS (SELECT 1 FROM members m WHERE m.doc = docs.id));",
            vec![Value::Int(1), Value::String("alice".into())],
            &[reading_as("app", "alice"), reading_as("app", "bob")],
        );
        assert_eq!(concerned, [true, true]);
    }

    #[test]
    fn a_role_the_index_never_walked_is_concerned() {
        let concerned = concerned_by_insert(
            SCHEMA,
            vec![Value::Int(1), Value::String("alice".into())],
            &[reading_as("stranger", "bob")],
        );
        assert_eq!(concerned, [true]);
    }

    #[test]
    fn a_row_of_a_table_no_policy_reads_concerns_nobody() {
        let database = Arc::new(ParserDB::parse::<PostgreSqlDialect>(SCHEMA).unwrap());
        let policy: LocalPolicy<ParserDB, Request> =
            LocalPolicy::new(Arc::clone(&database), deployment()).unwrap();
        let event = TestEvent::<Postgres>::insert(
            table(&database, "notes"),
            vec![Value::Int(1), Value::String("hello".into())],
        );
        let row = EventRow::current(&event, &*database).unwrap();
        let mut concerned = vec![false];
        policy
            .concerned(
                None,
                Some(&row),
                table(&database, "docs"),
                &[reading_as("app", "alice")],
                &mut concerned,
            )
            .unwrap();
        assert_eq!(concerned, [false]);
    }
}
