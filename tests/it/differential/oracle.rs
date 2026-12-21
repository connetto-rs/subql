#![allow(clippy::unwrap_used)]

use diesel::{sql_query, RunQueryDsl};

use subql::backend::{Pg18, PgVersion};
use subql::compiler::Tri;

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
    #[cfg(feature = "pg-streaming")]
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
    type Version: PgVersion + 'static;

    /// Which engine this is, checked against the paired backend so a
    /// mismatched pairing fails rather than reporting a divergence that
    /// is only a mismatch.
    const ENGINE: Engine;

    /// Create the table, insert the row, and answer what the predicate
    /// evaluates to over it.
    fn answer(&mut self, case: &OracleCase<'_>) -> OracleVerdict;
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

    /// The statement the oracle evaluates, which is the predicate read as
    /// a value rather than as a filter, so that `NULL` comes back as
    /// `NULL` instead of as a row that did not match.
    fn verdict_sql(&self) -> String {
        format!("SELECT ({}) AS verdict FROM t", self.predicate)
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
    type Version = Pg18;

    const ENGINE: Engine = Engine::Postgres;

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
