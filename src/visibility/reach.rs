//! The index behind [`PolicyReach`](super::PolicyReach) for the policies
//! judging PostgreSQL row-level security through `rlsish`.

use alloc::collections::BTreeMap;
use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::ops::ControlFlow;

use rlsish::{Read, Rule, Settings, Statement};
use sql_traits::prelude::DatabaseLike;
use sql_traits::structs::Deployment;
use sql_traits::utils::walk::walk_expressions;
use sqlparser::ast::{Expr, Ident};

use super::judging::JudgeError;
use super::served::{ServedIds, ServedTable};
use crate::backend::Postgres;
use crate::{catalog_helpers, ColumnId, TableId};

/// The own columns a table's read rule names under each acting role,
/// [`None`] for every column.
type RoleColumns = BTreeMap<String, Option<Arc<[ColumnId]>>>;

const JUDGED: [Statement<'static>; 5] = [
    Statement::Select { columns: &[] },
    Statement::SelectLocking { columns: &[] },
    Statement::Insert { columns: &[] },
    Statement::Update {
        reads: &[],
        sets: &[],
    },
    Statement::Delete { reads: &[] },
];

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

/// What the `SELECT` policies of every served table with row-level security
/// read, for every acting role of a deployment, every table and column
/// named by its served id.
pub struct Reach {
    /// For each table read, every place a policy reads it.
    readings: BTreeMap<TableId, Vec<Reading>>,
    /// For each table read, the tables whose policies read it.
    reaching: BTreeMap<TableId, Arc<[TableId]>>,
    /// For each table with row-level security, the tables its policies read.
    read_by: BTreeMap<TableId, Arc<[TableId]>>,
    /// For each table with row-level security, the own columns its read rule
    /// names under each acting role, whichever columns the role may select.
    columns: BTreeMap<TableId, RoleColumns>,
    /// For each table with row-level security, the request settings its
    /// policies read under each acting role.
    settings: BTreeMap<TableId, BTreeMap<String, Settings>>,
    /// The acting roles the index walked the policies under.
    roles: Vec<String>,
    /// No table, handed out wherever the index names none.
    no_tables: Arc<[TableId]>,
    /// No column, handed out wherever the index names none.
    no_columns: Arc<[ColumnId]>,
}

impl Reach {
    /// The index of `database`'s policies under `deployment`'s acting roles,
    /// keyed by the served ids `served` gives its tables and columns.
    ///
    /// A table the served catalog lacks has no watcher and no change of its
    /// rows arrives, so the index leaves out its policies and every read of
    /// it.
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when the catalog cannot list a table or its columns, or
    /// `rlsish` cannot walk a table's policies, such as for a policy reading a
    /// relation the schema does not hold. A gate raising on every row for the
    /// request holding no caller, under a statement the role may run, is
    /// refused as [`rlsish::Error::AbsentCallerRaises`].
    pub(crate) fn new<DB: DatabaseLike>(
        database: &DB,
        deployment: &Deployment,
        served: &ServedIds,
    ) -> Result<Self, JudgeError> {
        let mut readings: BTreeMap<TableId, Vec<Reading>> = BTreeMap::new();
        let mut reaching: BTreeMap<TableId, Vec<TableId>> = BTreeMap::new();
        let mut read_by: BTreeMap<TableId, Vec<TableId>> = BTreeMap::new();
        let mut all_columns = BTreeMap::new();
        let mut all_settings = BTreeMap::new();
        let roles: Vec<String> = deployment.acting_roles().map(String::from).collect();
        for table in database.tables() {
            let Some(judged_id) = database
                .table_id(table)
                .and_then(|id| TableId::try_from(id).ok())
            else {
                continue;
            };
            let Some(table_id) = served.served(judged_id) else {
                continue;
            };
            if !catalog_helpers::rls_of(database, table, judged_id)? {
                continue;
            }
            let served_table = served.table(table_id)?;
            let names = catalog_helpers::quoted_column_names(database, judged_id, table, None)?;
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let mut columns = BTreeMap::new();
            let mut settings = BTreeMap::new();
            for role in &roles {
                for statement in JUDGED {
                    rlsish::absent_caller(database, deployment, table, statement, role)?;
                }
                let statement = Statement::Select { columns: &names };
                for read in rlsish::reads(database, table, statement, role)? {
                    let read_judged = read
                        .table(database)
                        .and_then(|read_table| database.table_id(read_table))
                        .and_then(|id| TableId::try_from(id).ok())
                        .ok_or_else(|| {
                            rlsish::Error::UnresolvedRelation(read.name().to_string())
                        })?;
                    let Some(read_id) = served.served(read_judged) else {
                        continue;
                    };
                    insert_once(reaching.entry(read_id).or_default(), table_id);
                    insert_once(read_by.entry(table_id).or_default(), read_id);
                    readings.entry(read_id).or_default().push(Reading {
                        table: table_id,
                        role: role.clone(),
                        read,
                    });
                }
                let rule_columns = match rlsish::read_rule(database, table, &[], role) {
                    Ok(Rule::Exempt | Rule::Raised(_)) => Some(Arc::from([])),
                    Ok(Rule::Condition(condition)) => {
                        Some(own_columns(database, judged_id, served_table, &condition))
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
            all_columns.insert(table_id, columns);
            all_settings.insert(table_id, settings);
        }
        let owned = |tables: BTreeMap<TableId, Vec<TableId>>| {
            tables
                .into_iter()
                .map(|(table, tables)| (table, Arc::from(tables)))
                .collect()
        };
        Ok(Self {
            readings,
            reaching: owned(reaching),
            read_by: owned(read_by),
            columns: all_columns,
            settings: all_settings,
            roles,
            no_tables: Arc::from([]),
            no_columns: Arc::from([]),
        })
    }

    pub(crate) fn reaching(&self, table: TableId) -> Arc<[TableId]> {
        Arc::clone(self.reaching.get(&table).unwrap_or(&self.no_tables))
    }

    pub(crate) fn read_by(&self, table: TableId) -> Arc<[TableId]> {
        Arc::clone(self.read_by.get(&table).unwrap_or(&self.no_tables))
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

    pub(crate) fn policy_columns(&self, table: TableId, role: &str) -> Option<Arc<[ColumnId]>> {
        match self.columns.get(&table) {
            None => Some(Arc::clone(&self.no_columns)),
            Some(roles) => roles.get(role)?.clone(),
        }
    }

    /// The tables with row-level security whose read answers under `role`
    /// may depend on the request setting `setting`, every one of them for a
    /// role the index never walked.
    pub(crate) fn depending(&self, setting: &str, role: &str) -> Arc<[TableId]> {
        let walked = self.walked(role);
        self.settings
            .iter()
            .filter(|(_, roles)| !walked || roles.get(role).is_some_and(|read| read.reads(setting)))
            .map(|(&table, _)| table)
            .collect()
    }
}

/// Pushes `table` onto `tables` unless it is there already.
fn insert_once(tables: &mut Vec<TableId>, table: TableId) {
    if !tables.contains(&table) {
        tables.push(table);
    }
}

/// The served columns carrying the columns of the judged `judged_id` an
/// identifier in `condition` may name.
///
/// An identifier inside a subquery may name a column of another table that
/// shares a name with one of `judged_id`'s, which counts that column too. A
/// judged column the served table lacks carries no cell and is left out.
fn own_columns<DB: DatabaseLike>(
    database: &DB,
    judged_id: TableId,
    served_table: &ServedTable,
    condition: &Expr,
) -> Arc<[ColumnId]> {
    let mut columns: Vec<ColumnId> = Vec::new();
    let mut name = |ident: &Ident| {
        let served = catalog_helpers::column_id_for_name::<Postgres, DB>(
            database,
            judged_id,
            &ident.value,
            ident.quote_style.is_some(),
        )
        .and_then(|judged| *served_table.carried.get(usize::from(judged))?);
        if let Some(column) = served {
            if !columns.contains(&column) {
                columns.push(column);
            }
        }
    };
    let _: ControlFlow<()> = walk_expressions(condition, |expr| {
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
    columns.into()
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
    use crate::visibility::served::ServedIds;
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

    /// No table, as an index answer naming none compares.
    const NO_TABLE: [TableId; 0] = [];

    /// The index of `database` under its own ids.
    fn reach_of(database: &ParserDB) -> Result<Reach, JudgeError> {
        Reach::new(database, &deployment(), &ServedIds::identity(database)?)
    }

    #[test]
    fn a_setting_names_the_tables_whose_policies_read_it() {
        let database = ParserDB::parse::<PostgreSqlDialect>(SCHEMA).unwrap();
        let reach = reach_of(&database).unwrap();
        let docs = table(&database, "docs");
        assert_eq!(*reach.depending("app.user_id", "app"), [docs]);
        assert_eq!(
            *reach.depending("APP.User_Id", "app"),
            [docs],
            "PostgreSQL folds a setting name's ASCII case"
        );
        assert_eq!(*reach.depending("app.tenant_id", "app"), NO_TABLE);
        assert_eq!(
            *reach.depending("app.tenant_id", "stranger"),
            [docs],
            "a role the index never walked may depend on any setting"
        );
    }

    #[test]
    fn a_policy_subquery_reaches_its_table_both_ways() {
        let database = ParserDB::parse::<PostgreSqlDialect>(SCHEMA).unwrap();
        let reach = reach_of(&database).unwrap();
        let (docs, members, notes) = (
            table(&database, "docs"),
            table(&database, "members"),
            table(&database, "notes"),
        );
        assert_eq!(*reach.reaching(members), [docs]);
        assert_eq!(*reach.read_by(docs), [members]);
        assert_eq!(*reach.reaching(notes), NO_TABLE);
        assert_eq!(*reach.reaching(docs), NO_TABLE);
        assert_eq!(*reach.read_by(notes), NO_TABLE);
    }

    #[test]
    fn policy_columns_are_the_own_columns_the_read_rule_names() {
        let database = ParserDB::parse::<PostgreSqlDialect>(SCHEMA).unwrap();
        let reach = reach_of(&database).unwrap();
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
            reach
                .policy_columns(table(&database, "notes"), "app")
                .as_deref(),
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
    fn policy_columns_include_a_column_the_role_may_not_select() {
        let database = ParserDB::parse::<PostgreSqlDialect>(
            "CREATE ROLE app;
             CREATE TABLE orders (id INT PRIMARY KEY, owner TEXT, status TEXT, quantity INT);
             GRANT SELECT (id, owner, status) ON orders TO app;
             ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
             CREATE POLICY mine ON orders USING (
                 owner = current_setting('app.user_id', true) AND quantity > 0);",
        )
        .unwrap();
        let reach = reach_of(&database).unwrap();
        let orders = table(&database, "orders");
        let mut named: Vec<ColumnId> = reach.policy_columns(orders, "app").unwrap().to_vec();
        named.sort_unstable();
        let mut expected = vec![
            column(&database, orders, "owner"),
            column(&database, orders, "quantity"),
        ];
        expected.sort_unstable();
        assert_eq!(named, expected);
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
        let refused = reach_of(&database);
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

    const ABSENT: &str = "connetto:absent:9a3c1f0e7b2d4c11";

    const OWN: &str = "CREATE POLICY own ON docs
        USING (owner = NULLIF(current_setting('app.user_id', true), '')::uuid);";

    /// `LocalPolicy::new` over `docs`, `app` granted `grant` and
    /// `app.user_id` a `uuid` caller a request holding none sets to `absent`.
    fn built(grant: &str, policies: &str, absent: &str) -> Result<(), JudgeError> {
        let database = Arc::new(
            ParserDB::parse::<PostgreSqlDialect>(&alloc::format!(
                "CREATE ROLE app;
                 CREATE TABLE docs (id INT PRIMARY KEY, owner UUID);
                 GRANT {grant} TO app;
                 ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
                 {policies}"
            ))
            .unwrap(),
        );
        let caller = SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Uuid))
            .unwrap()
            .may_be_unset()
            .with_absent_value(absent);
        let deployment = Deployment::new("app", ["app"], vec![caller]).unwrap();
        LocalPolicy::<ParserDB, Request>::new(database, deployment).map(drop)
    }

    /// Whether `result` refuses the policy for the caller holding no
    /// `app.user_id`.
    fn refused_absent(result: &Result<(), JudgeError>) -> bool {
        matches!(
            result,
            Err(JudgeError::Judge(rlsish::Error::AbsentCallerRaises { setting, .. }))
                if setting == "app.user_id"
        )
    }

    #[test]
    fn a_read_gate_raising_for_the_absent_caller_refuses_the_policy() {
        let refused = built("SELECT ON docs", OWN, ABSENT);
        assert!(
            matches!(
                &refused,
                Err(JudgeError::Judge(rlsish::Error::AbsentCallerRaises { setting, clause }))
                    if setting == "app.user_id"
                        && clause == "owner = NULLIF(current_setting('app.user_id', true), '')::UUID"
            ),
            "{refused:?}"
        );
        built("SELECT ON docs", OWN, "").unwrap();
        let partly_granted = built("SELECT (id) ON docs", OWN, ABSENT);
        assert!(
            refused_absent(&partly_granted),
            "a role granted some columns only reads the table too: {partly_granted:?}"
        );
    }

    #[test]
    fn a_write_gate_raising_for_the_absent_caller_refuses_the_policy() {
        for write in [
            "FOR INSERT WITH CHECK",
            "FOR UPDATE USING",
            "FOR DELETE USING",
        ] {
            let policies = alloc::format!(
                "CREATE POLICY reading ON docs FOR SELECT USING (true);
                 CREATE POLICY writing ON docs {write}
                     (owner = current_setting('app.user_id', true)::uuid);"
            );
            let writer = built("ALL ON docs", &policies, ABSENT);
            assert!(refused_absent(&writer), "{write}: {writer:?}");
            built("SELECT ON docs", &policies, ABSENT).unwrap();
        }
    }
}
