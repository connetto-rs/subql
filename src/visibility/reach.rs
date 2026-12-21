//! The index behind [`PolicyReach`](super::PolicyReach) for the policies
//! judging PostgreSQL row-level security through `rlsish`.

use core::ops::ControlFlow;
use pg_diesel::PgDieselDatabase;
use std::collections::BTreeMap;
use std::sync::Arc;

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
    pub(crate) fn new(
        database: &PgDieselDatabase,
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
                let walked =
                    rlsish::reads(database, table, Statement::Select { columns: &names }, role)?;
                for read in walked.reads() {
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
                        read: read.clone(),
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
                settings.insert(role.clone(), walked.settings().clone());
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
fn own_columns(
    database: &PgDieselDatabase,
    judged_id: TableId,
    served_table: &ServedTable,
    condition: &Expr,
) -> Arc<[ColumnId]> {
    let mut columns: Vec<ColumnId> = Vec::new();
    let mut name = |ident: &Ident| {
        let served = catalog_helpers::column_id_for_name::<Postgres>(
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

    use crate::backend::{Pg18, Postgres, Value};
    use crate::rlsish::Request;
    use crate::testing::TestEvent;
    use crate::visibility::judging::JudgeError;
    use crate::visibility::{EventRow, LocalPolicy, PolicyReach};
    use crate::PgDieselDatabase;
    use crate::{catalog_helpers, ColumnId, TableId};
    use sql_traits::structs::{Deployment, SessionSetting, SettingValue};
    use sqlparser::ast::DataType;
    use std::collections::BTreeMap;
    use std::sync::Arc;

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

    fn table(database: &PgDieselDatabase, name: &str) -> TableId {
        catalog_helpers::table_id::<Postgres>(database, name).unwrap()
    }

    fn column(database: &PgDieselDatabase, table: TableId, name: &str) -> ColumnId {
        catalog_helpers::column_id::<Postgres>(database, table, name).unwrap()
    }

    #[test]
    fn policy_columns_include_a_column_the_role_may_not_select() {
        let database = crate::testdb::database(
            "CREATE ROLE app;
             CREATE TABLE orders (id INT PRIMARY KEY, owner TEXT, status TEXT, quantity INT);
             CREATE TABLE unrestricted (id INT PRIMARY KEY);
             GRANT SELECT ON unrestricted TO app;
             GRANT SELECT (id, owner, status) ON orders TO app;
             ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
             CREATE POLICY mine ON orders USING (
                 owner = current_setting('app.user_id', true) AND quantity > 0);",
        );
        let database = Arc::new(database);
        let policy = LocalPolicy::<Request>::new(Arc::clone(&database), deployment()).unwrap();
        let orders = table(&database, "orders");
        let mut named: Vec<ColumnId> = policy
            .policy_columns(orders, &reading_as("app", "alice"))
            .unwrap()
            .to_vec();
        named.sort_unstable();
        let mut expected = vec![
            column(&database, orders, "owner"),
            column(&database, orders, "quantity"),
        ];
        expected.sort_unstable();
        assert_eq!(named, expected);
        assert!(policy
            .policy_columns(orders, &reading_as("unknown", "alice"))
            .is_none());
        assert!(policy
            .policy_columns(
                table(&database, "unrestricted"),
                &reading_as("app", "alice")
            )
            .unwrap()
            .is_empty());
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
        let database = Arc::new(crate::testdb::database(schema));
        let policy: LocalPolicy<Request> =
            LocalPolicy::new(Arc::clone(&database), deployment()).unwrap();
        let event = TestEvent::<Pg18>::insert(table(&database, "members"), cells);
        let row = EventRow::current(&event, &database).unwrap();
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
        let database = Arc::new(crate::testdb::database(SCHEMA));
        let policy = LocalPolicy::<Request>::new(Arc::clone(&database), deployment()).unwrap();
        let watchers = [reading_as("app", "alice"), reading_as("unknown", "bob")];
        let event = TestEvent::<Pg18>::insert(
            table(&database, "members"),
            vec![Value::Int(1), Value::String("alice".into())],
        );
        let row = EventRow::current(&event, &database).unwrap();
        let mut concerned = [false; 2];
        policy
            .concerned(
                None,
                Some(&row),
                table(&database, "docs"),
                &watchers,
                &mut concerned,
            )
            .unwrap();
        assert_eq!(concerned, [true, true]);
        let unrestricted =
            SCHEMA.replace(" AND m.member = current_setting('app.user_id', true)", "");
        assert_eq!(
            concerned_by_insert(
                &unrestricted,
                vec![Value::Int(1), Value::String("alice".into())],
                &[reading_as("app", "alice"), reading_as("app", "bob")],
            ),
            [true, true]
        );
        let unrelated = TestEvent::<Pg18>::insert(
            table(&database, "notes"),
            vec![Value::Int(1), Value::String("body".into())],
        );
        let row = EventRow::current(&unrelated, &database).unwrap();
        concerned.fill(false);
        policy
            .concerned(
                None,
                Some(&row),
                table(&database, "docs"),
                &watchers[..1],
                &mut concerned[..1],
            )
            .unwrap();
        assert!(!concerned[0]);
        assert_eq!(
            policy.depending("app.user_id", &watchers[0]).as_ref(),
            [table(&database, "docs")]
        );
        assert!(policy.depending("app.unrelated", &watchers[0]).is_empty());
        assert_eq!(
            policy.depending("app.unrelated", &watchers[1]).as_ref(),
            [table(&database, "docs")]
        );
        assert_eq!(
            policy.read_by(table(&database, "docs")).as_ref(),
            [table(&database, "members")]
        );
        assert_eq!(
            policy.reaching(table(&database, "members")).as_ref(),
            [table(&database, "docs")]
        );
    }

    const ABSENT: &str = "connetto:absent:9a3c1f0e7b2d4c11";

    const OWN: &str = "CREATE POLICY own ON docs
        USING (owner = NULLIF(current_setting('app.user_id', true), '')::uuid);";

    /// `LocalPolicy::new` over `docs`, `app` granted `grant` and
    /// `app.user_id` a `uuid` caller a request holding none sets to `absent`.
    fn built(grant: &str, policies: &str, absent: &str) -> Result<(), JudgeError> {
        let database = Arc::new(crate::testdb::database(&format!(
            "CREATE ROLE app;
                 CREATE TABLE docs (id INT PRIMARY KEY, owner UUID);
                 GRANT {grant} TO app;
                 ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
                 {policies}"
        )));
        let caller = SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Uuid))
            .unwrap()
            .may_be_unset()
            .with_absent_value(absent);
        let deployment = Deployment::new("app", ["app"], vec![caller]).unwrap();
        LocalPolicy::<Request>::new(database, deployment).map(drop)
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
                        && clause == "owner = (NULLIF(current_setting('app.user_id'::TEXT, true), ''::TEXT))::UUID"
            ),
            "{refused:?}"
        );
        built("SELECT ON docs", OWN, "").unwrap();
        for (grant, policy) in [
            ("INSERT ON docs", "CREATE POLICY own ON docs FOR INSERT WITH CHECK (owner = NULLIF(current_setting('app.user_id', true), '')::uuid);"),
            ("UPDATE ON docs", "CREATE POLICY own ON docs FOR UPDATE USING (owner = NULLIF(current_setting('app.user_id', true), '')::uuid);"),
            ("UPDATE ON docs", "CREATE POLICY own ON docs FOR UPDATE USING (true) WITH CHECK (owner = NULLIF(current_setting('app.user_id', true), '')::uuid);"),
            ("DELETE ON docs", "CREATE POLICY own ON docs FOR DELETE USING (owner = NULLIF(current_setting('app.user_id', true), '')::uuid);"),
        ] {
            assert!(refused_absent(&built(grant, policy, ABSENT)), "{grant}");
            built(grant, policy, "").unwrap();
            built("SELECT ON docs", policy, ABSENT).unwrap();
        }
        built(
            "INSERT ON docs",
            "CREATE POLICY own ON docs FOR SELECT USING (owner = NULLIF(current_setting('app.user_id', true), '')::uuid);",
            ABSENT,
        ).unwrap();
        let partly_granted = built("SELECT (id) ON docs", OWN, ABSENT);
        assert!(
            refused_absent(&partly_granted),
            "a role granted some columns only reads the table too: {partly_granted:?}"
        );
    }
}
