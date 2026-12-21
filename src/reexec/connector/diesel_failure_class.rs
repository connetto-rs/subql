//! Failure classification for PostgreSQL storage drivers.

use super::FailureClass;
use diesel::result::{DatabaseErrorInformation, DatabaseErrorKind, Error};

/// Classifies a failed diesel read by the codes of the database the
/// connection talks to.
///
/// diesel's backend types implement it, because the codes come from the
/// connection.
pub trait DieselFailureClass: diesel::backend::Backend {
    /// Classify a database error by the code the server or the driver
    /// reported.
    #[must_use]
    fn database_failure_class(information: &dyn DatabaseErrorInformation) -> FailureClass;

    /// Transient for a lost connection and a transaction-manager error,
    /// permanent for an error raised before the query reaches the database,
    /// and [`database_failure_class`](Self::database_failure_class) for any
    /// other database error.
    #[must_use]
    fn failure_class(error: &Error) -> FailureClass {
        match error {
            Error::DatabaseError(
                DatabaseErrorKind::ClosedConnection | DatabaseErrorKind::UnableToSendCommand,
                _,
            ) => FailureClass::Transient,
            Error::DatabaseError(_, information) => {
                Self::database_failure_class(information.as_ref())
            }
            Error::QueryBuilderError(_)
            | Error::SerializationError(_)
            | Error::DeserializationError(_)
            | Error::InvalidCString(_)
            | Error::IntegerConversion(_)
            | Error::NotFound => FailureClass::Permanent,
            _ => FailureClass::Transient,
        }
    }
}

#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
impl DieselFailureClass for diesel::pg::Pg {
    fn database_failure_class(information: &dyn DatabaseErrorInformation) -> FailureClass {
        postgres_sqlstate_failure_class(
            information
                .sqlstate()
                .as_ref()
                .map(diesel::result::SqlState::as_str),
        )
    }
}

/// Transient for an SQLSTATE on Npgsql's `PostgresException.IsTransient`
/// list and for an error without SQLSTATE, permanent for any other code.
#[cfg(any(
    feature = "diesel-typed",
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    feature = "pgoutput-binary"
))]
fn postgres_sqlstate_failure_class(sqlstate: Option<&str>) -> FailureClass {
    match sqlstate {
        None
        | Some(
            "08000" | "08001" | "08003" | "08004" | "08006" | "08007" | "40001" | "40P01" | "53000"
            | "53100" | "53200" | "53300" | "53400" | "55000" | "55006" | "55P03" | "57P01"
            | "57P02" | "57P03" | "57P05" | "58000" | "58030",
        ) => FailureClass::Transient,
        Some(_) => FailureClass::Permanent,
    }
}

#[cfg(all(
    test,
    any(
        feature = "diesel-typed",
        feature = "executor-diesel-postgres",
        feature = "executor-diesel-async-postgres",
        feature = "pgoutput-binary"
    )
))]
#[cfg(feature = "executor-diesel-postgres")]
mod tests {

    use super::{DatabaseErrorKind, Error};
    use crate::reexec::{Connector, FailureClass, PgDieselConnector, ReadQuery};

    fn assert_classes(
        connector: &PgDieselConnector,
        cases: impl IntoIterator<Item = Error>,
        expected: FailureClass,
    ) {
        for error in cases {
            assert_eq!(connector.failure_class(&error), expected, "{error:?}");
        }
    }

    /// A database error the driver raised with a message and no code.
    fn uncoded(kind: DatabaseErrorKind) -> Error {
        Error::DatabaseError(kind, Box::new(String::from("driver")))
    }

    /// Errors whose class every backend shares.
    fn assert_shared_classes(connector: &PgDieselConnector) {
        assert_classes(
            connector,
            [
                Error::BrokenTransactionManager,
                Error::RollbackTransaction,
                Error::AlreadyInTransaction,
                Error::NotInTransaction,
                Error::ClosingHandle("handle"),
                Error::RollbackErrorOnCommit {
                    rollback_error: Box::new(Error::NotFound),
                    commit_error: Box::new(Error::NotFound),
                },
                uncoded(DatabaseErrorKind::ClosedConnection),
                uncoded(DatabaseErrorKind::UnableToSendCommand),
            ],
            FailureClass::Transient,
        );
        assert_classes(
            connector,
            [
                Error::NotFound,
                Error::QueryBuilderError("query".into()),
                Error::SerializationError("serialization".into()),
                Error::DeserializationError("deserialization".into()),
                Error::InvalidCString(
                    std::ffi::CString::new(b"embedded\0nul".to_vec()).expect_err("embedded nul"),
                ),
                Error::IntegerConversion(u8::try_from(256_u16).expect_err("outside byte range")),
            ],
            FailureClass::Permanent,
        );
    }

    #[cfg(any(
        feature = "diesel-typed",
        feature = "executor-diesel-postgres",
        feature = "executor-diesel-async-postgres",
        feature = "pgoutput-binary"
    ))]
    #[test]
    fn postgres_classifies_by_the_npgsql_sqlstate_list() {
        let database = crate::testdb::live_database(
            "CREATE FUNCTION fail_read(code TEXT) RETURNS INT LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION USING ERRCODE = code; END $$",
        );
        let connector = PgDieselConnector::new(database.connect());
        assert_shared_classes(&connector);
        assert_classes(
            &connector,
            [uncoded(DatabaseErrorKind::Unknown)],
            FailureClass::Transient,
        );
        for (sqlstates, expected) in [
            (
                &[
                    "08000", "08001", "08003", "08004", "08006", "08007", "40001", "40P01",
                    "53000", "53100", "53200", "53300", "53400", "55000", "55006", "55P03",
                    "57P01", "57P02", "57P03", "57P05", "58000", "58030",
                ][..],
                FailureClass::Transient,
            ),
            (
                &[
                    "42P01", "42703", "42501", "57014", "57P04", "23505", "08002", "58001",
                ][..],
                FailureClass::Permanent,
            ),
        ] {
            for sqlstate in sqlstates {
                let query = ReadQuery::owned(format!("SELECT fail_read('{sqlstate}')"), Vec::new());
                let error = connector
                    .read_page(&query, usize::MAX, &())
                    .expect_err("the server raises the requested error");
                assert_eq!(connector.failure_class(&error), expected, "{sqlstate}");
            }
        }
    }
}
