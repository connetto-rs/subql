//! The columns of each table a registered statement references, checked
//! against what PostgreSQL holds a reader with column grants to.

use subql::PgDieselDatabase;

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, ColumnId, ColumnsRead, DefaultIds, SubscriptionEngine, SubscriptionRequest,
    TableId,
};

/// `docs (id, title, body, owner)` and `members (doc_id, user_id)`.
const TABLES: &str =
    "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT, owner TEXT);
     CREATE TABLE members (doc_id INTEGER, user_id TEXT, PRIMARY KEY (doc_id, user_id));";

/// [`TABLES`] with a read rule on `docs` that reads `owner`.
const POLICY: &str = "ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
     CREATE POLICY docs_p ON docs FOR ALL TO PUBLIC USING (
       owner = current_setting('app.user_id', true));";

const ID: ColumnId = 0;
const TITLE: ColumnId = 1;
const DOC_ID: ColumnId = 0;
const USER_ID: ColumnId = 1;

/// One statement the grants are checked against.
struct Case {
    sql: &'static str,
}

/// A membership term, which registers only for a subscriber stating the
/// `docs.id` values it is a member of.
const MEMBERSHIP: &str = "SELECT id FROM docs WHERE EXISTS (SELECT 1 FROM members m \
     WHERE m.doc_id = docs.id AND m.user_id = current_setting('app.user_id', true))";

const CASES: [Case; 10] = [
    Case {
        sql: "SELECT id, title FROM docs",
    },
    Case {
        sql: "SELECT id, title FROM docs WHERE body = 'secret'",
    },
    Case {
        sql: "SELECT id FROM docs ORDER BY body",
    },
    Case {
        sql: "SELECT title AS body FROM docs ORDER BY body",
    },
    Case {
        sql: "SELECT 1 FROM docs",
    },
    Case {
        sql: "SELECT count(*) FROM docs",
    },
    Case {
        sql: "SELECT * FROM docs",
    },
    Case { sql: MEMBERSHIP },
    Case {
        sql: "SELECT d.id, m.user_id FROM docs d JOIN members m ON m.doc_id = d.id",
    },
    // A set operation is a shape subql does not enumerate, so it reports no
    // set rather than the projection alone.
    Case {
        sql: "SELECT id, title FROM docs UNION SELECT id, title FROM docs WHERE body = 'secret'",
    },
];

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn table(db: &PgDieselDatabase, name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres>(db, name).expect("the table is in the catalog")
}

fn engine(db: PgDieselDatabase) -> Engine {
    SubscriptionEngine::new(db)
        .with_deployment(deployment::with_settings([deployment::set("app.subjects")]))
}

/// What registering `case` for alice on `engine` reports it reads.
fn registered(engine: &mut Engine, consumer: u64, case: &Case) -> ColumnsRead {
    let request = SubscriptionRequest::new(consumer, case.sql);
    let request = if case.sql == MEMBERSHIP {
        request
            .subscriber(Value::String("alice".into()))
            .term_values(
                vec!["id"],
                vec![(vec![Value::String("alice".into())], vec![Value::Int(1)])],
            )
    } else {
        request
    };
    engine
        .register(request)
        .expect("the statement registers")
        .columns_read
}

/// Every case runs on PostgreSQL as a reader granted `SELECT (id, title)` on
/// `docs` and `SELECT (doc_id, user_id)` on `members`, under the read rule, and
/// PostgreSQL serves exactly the statements whose reported columns lie within
/// those grants.
#[test]

fn postgres_serves_exactly_the_reads_within_the_grants() {
    use diesel::connection::SimpleConnection;

    let catalog = crate::common::deployment_catalog(TABLES);
    let db = crate::common::pg::pg_database();
    // Roles are cluster-wide, so the reader is named after this database.
    let role = format!("{}_reader", db.name());
    let mut pg = db.connect();
    pg.batch_execute(&format!(
        "{} {TABLES}
         {POLICY}
         CREATE ROLE {role};
         GRANT SELECT (id, title) ON docs TO {role};
         GRANT SELECT (doc_id, user_id) ON members TO {role};",
        deployment::ROLES
    ))
    .expect("create the tables, the policy and the reader");
    let (docs, members) = (table(&catalog, "docs"), table(&catalog, "members"));
    let mut engine = engine(catalog);
    let within = |read: Option<&[ColumnId]>, granted: &[ColumnId]| {
        read.is_some_and(|read| read.iter().all(|column| granted.contains(column)))
    };
    let mut answers = Vec::new();
    for (consumer, case) in (1..).zip(&CASES) {
        let read = registered(&mut engine, consumer, case);
        if case.sql == "SELECT id, title FROM docs" {
            assert_eq!(read.get(docs), Some([ID, TITLE].as_slice()));
        }
        let reads_members = case.sql.contains("members");
        let granted = within(read.get(docs), &[ID, TITLE])
            && (!reads_members || within(read.get(members), &[DOC_ID, USER_ID]));
        let served = crate::common::pg::postgres_allows(&mut pg, &role, case.sql);
        answers.push((case.sql, granted, served));
    }

    for (sql, granted, served) in answers {
        assert_eq!(
            granted, served,
            "{sql}: reported within the grants vs served"
        );
    }
}
