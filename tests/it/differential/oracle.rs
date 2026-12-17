#![allow(clippy::unwrap_used)]

use diesel::{sql_query, RunQueryDsl};
use sql_traits::structs::ParserDB;
use subql::backend::Backend;
use subql::compiler::{SqlLiteralParse, Tri};
use subql::testing::TestEvent;
use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

/// What an engine did with one predicate over one row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OracleVerdict {
    /// It answered a nullable boolean, which is the tri-state.
    Answered(Tri),
    /// It raised. Not an answer, and never equal to one: a harness that
    /// read this as [`Tri::Unknown`] would have called every measured
    /// raise agreement.
    Refused(String),
    /// It would not build the schema or accept the row, so the predicate
    /// was never asked.
    ///
    /// Separate from [`Self::Refused`] because the two mean opposite
    /// things about the harness. A refused predicate is a legitimate
    /// measurement: the engine will not answer that question and subql
    /// has to agree it cannot. A refused setup is a defect in the
    /// generator, and it is silent, because a case that was never asked
    /// cannot disagree. Dropping the `DROP COLLATION` from the
    /// PostgreSQL preamble made every case after the first refuse its
    /// DDL, and the sweep still passed on the strength of the one case
    /// that ran.
    SetupFailed(String),
}

impl OracleVerdict {
    /// The tri-state this verdict carries, or `None` when the engine
    /// refused to answer at all.
    #[must_use]
    pub const fn answered(&self) -> Option<Tri> {
        match self {
            Self::Answered(tri) => Some(*tri),
            Self::Refused(_) | Self::SetupFailed(_) => None,
        }
    }
}

/// Which engine an oracle speaks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    Postgres,
}

/// One engine, asked directly.
pub trait Oracle {
    /// The subql backend that targets this engine, and the only one whose
    /// answers this oracle judges.
    type Backend: Backend + SqlLiteralParse;

    /// Which engine this is, checked against the paired backend so a
    /// mismatched pairing fails rather than reporting a divergence that
    /// is only a mismatch.
    const ENGINE: Engine;

    /// The dialect that backend compiles under.
    fn dialect() -> <Self::Backend as Backend>::Dialect;

    /// Create the table, insert the row, and answer what the predicate
    /// evaluates to over it.
    fn answer(&mut self, case: &OracleCase<'_>) -> OracleVerdict;

    /// The same, for a case spelled inline.
    fn answer_case(&mut self, ddl: &[&str], insert: &str, predicate: &str) -> OracleVerdict {
        self.answer(&OracleCase {
            ddl,
            insert,
            predicate,
        })
    }
}

/// Which engine a subql backend targets, so a pairing can be checked
/// rather than assumed.
fn engine_of<B: Backend + 'static>() -> Engine {
    use core::any::TypeId;

    let id = TypeId::of::<B>();
    if id == TypeId::of::<subql::backend::Postgres>() {
        Engine::Postgres
    } else {
        panic!("a differential case needs a backend with an engine to compare against")
    }
}

/// One case: a schema, a row, and a predicate over it.
pub struct OracleCase<'a> {
    /// The statements that build the schema, in order.
    ///
    /// A list rather than one string because PostgreSQL refuses two
    /// commands in one prepared statement, measured while building the
    /// generated schema, whose collation has to be declared first.
    pub ddl: &'a [&'a str],
    pub insert: &'a str,
    pub predicate: &'a str,
}

impl OracleCase<'_> {
    /// The statements that put the row in place, in order. Dropping
    /// first is what lets one connection serve every case in a run.
    fn setup(&self) -> Vec<&str> {
        let mut statements = vec!["DROP TABLE IF EXISTS t"];
        statements.extend(self.ddl.iter().copied());
        statements.push(self.insert);
        statements
    }

    /// The schema as one text, for `ParserDB`, which reads several
    /// statements at once.
    fn catalog_ddl(&self) -> String {
        self.ddl.join(";\n")
    }

    /// The statement the oracle evaluates, which is the predicate read as
    /// a value rather than as a filter, so that `NULL` comes back as
    /// `NULL` instead of as a row that did not match.
    fn verdict_sql(&self) -> String {
        format!("SELECT ({}) AS verdict FROM t", self.predicate)
    }

    /// Register this case's predicate under the paired backend and prove
    /// the engine serves it in process.
    ///
    /// A refused registration is not a divergence and must never be read
    /// as one: it means subql routed the statement to a database read, so
    /// there is no in-process answer to compare. A case that cannot be
    /// served is skipped by the caller, and `false` says so.
    pub fn registered_and_served<O>(&self) -> bool
    where
        O: Oracle,
        O::Backend: 'static,
        <O::Backend as Backend>::Dialect: sqlparser::dialect::Dialect + Default,
    {
        assert_eq!(
            engine_of::<O::Backend>(),
            O::ENGINE,
            "an oracle judges only the backend that targets its engine"
        );
        let database = ParserDB::parse(
            crate::common::parser_dialect::<<O::Backend as Backend>::Dialect>(),
            &self.catalog_ddl(),
        )
        .expect("DDL parses");
        let mut engine: SubscriptionEngine<TestEvent<O::Backend>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(database, O::dialect());
        engine
            .register(SubscriptionRequest::new(
                1u64,
                format!("SELECT * FROM t WHERE {}", self.predicate),
            ))
            .is_ok_and(|registered| registered.not_served_because.is_none())
    }
}

/// A nullable boolean, as PostgreSQL returns one.
#[derive(diesel::QueryableByName)]
struct BoolVerdict {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Bool>)]
    verdict: Option<bool>,
}

/// Map a nullable boolean to the tri-state, which is the whole mapping:
/// `NULL` is unknown, and nothing else is.
const fn tri_of(verdict: Option<bool>) -> Tri {
    match verdict {
        Some(true) => Tri::True,
        Some(false) => Tri::False,
        None => Tri::Unknown,
    }
}

/// PostgreSQL, asked over a live connection.
pub struct PgOracle {
    pub connection: diesel::PgConnection,
}

impl Oracle for PgOracle {
    type Backend = subql::backend::Postgres;
    const ENGINE: Engine = Engine::Postgres;

    fn dialect() -> sqlparser::dialect::PostgreSqlDialect {
        sqlparser::dialect::PostgreSqlDialect {}
    }

    fn answer(&mut self, case: &OracleCase<'_>) -> OracleVerdict {
        for statement in case.setup() {
            if let Err(error) = sql_query(statement).execute(&mut self.connection) {
                return OracleVerdict::SetupFailed(error.to_string());
            }
        }
        match sql_query(case.verdict_sql()).get_result::<BoolVerdict>(&mut self.connection) {
            Ok(row) => OracleVerdict::Answered(tri_of(row.verdict)),
            Err(error) => OracleVerdict::Refused(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Engine, Oracle, OracleCase, OracleVerdict, PgOracle};
    use subql::compiler::Tri;

    const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, amount INT, label TEXT)";
    const INSERT: &str = "INSERT INTO t (id, amount, label) VALUES (1, 7, 'abc')";
    /// A row whose `amount` is NULL, so a comparison over it is unknown.
    const NULL_INSERT: &str = "INSERT INTO t (id, amount, label) VALUES (1, NULL, 'abc')";

    /// The three answers an engine has, and the mapping onto the
    /// tri-state, asked of each engine in turn.
    fn assert_tri_state<O: Oracle>(oracle: &mut O, ddl: &str) {
        assert_eq!(
            oracle.answer_case(&[ddl], INSERT, "amount = 7"),
            OracleVerdict::Answered(Tri::True),
            "a true predicate answers TRUE"
        );
        assert_eq!(
            oracle.answer_case(&[ddl], INSERT, "amount = 8"),
            OracleVerdict::Answered(Tri::False),
            "a false predicate answers FALSE"
        );
        assert_eq!(
            oracle.answer_case(&[ddl], NULL_INSERT, "amount = 7"),
            OracleVerdict::Answered(Tri::Unknown),
            "a comparison against NULL answers NULL, which is unknown"
        );
    }

    #[test]
    #[ignore = "requires Docker; run with --ignored"]
    fn pg_oracle_answers_the_tri_state() {
        let db = crate::common::pg_database();
        let mut oracle = PgOracle {
            connection: db.connect(),
        };
        assert_tri_state(&mut oracle, PG_DDL);
    }

    #[test]
    fn an_oracle_error_is_not_unknown() {
        let refused = OracleVerdict::Refused("division by zero".to_string());
        assert_eq!(
            refused.answered(),
            None,
            "a refusal carries no tri-state at all, so it cannot compare equal to one"
        );
        assert_ne!(
            refused,
            OracleVerdict::Answered(Tri::Unknown),
            "and it is not unknown, which is the confusion this type exists to prevent"
        );
    }

    /// PostgreSQL's own raise, asked of the server rather than asserted
    /// from memory.
    #[test]
    #[ignore = "requires Docker; run with --ignored"]
    fn pg_oracle_reports_a_raise_rather_than_unknown() {
        let db = crate::common::pg_database();
        let mut oracle = PgOracle {
            connection: db.connect(),
        };
        let verdict = oracle.answer_case(
            &[PG_DDL],
            "INSERT INTO t (id, amount, label) VALUES (1, 0, 'abc')",
            "1 / amount > 0",
        );
        assert!(
            matches!(&verdict, OracleVerdict::Refused(message) if message.contains("division by zero")),
            "measured: PostgreSQL raises `division by zero`, got {verdict:?}"
        );
        assert_eq!(
            verdict.answered(),
            None,
            "so there is no tri-state to compare against subql's"
        );
    }

    /// An oracle judges only the backend that targets its engine, which
    /// the pairing check enforces before any comparison.
    #[test]
    fn an_oracle_is_paired_with_one_backend() {
        assert_eq!(PgOracle::ENGINE, Engine::Postgres);
        let case = OracleCase {
            ddl: &[PG_DDL],
            insert: INSERT,
            predicate: "amount = 7",
        };
        assert!(
            case.registered_and_served::<PgOracle>(),
            "this predicate is served in process, so its answers are comparable"
        );
    }
}
