#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::{catalog_helpers, NotServed};

const PG_DDL: &str = "CREATE TABLE people (id INT PRIMARY KEY, name TEXT)";
const PG_C_DDL: &str = "CREATE TABLE people (id INT PRIMARY KEY, name TEXT COLLATE \"C\")";

/// The control: PostgreSQL equality under a deterministic collation is byte
/// equality, and must keep answering `false` for a case difference and for
/// two spellings of one letter.
#[test]
fn deterministic_pg_text_equality_stays_byte_exact() {
    assert!(
        crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "people",
            "SELECT * FROM people WHERE name = 'alice'",
            vec![Value::Int(1), Value::String("alice".to_string())]
        ),
        "equal bytes are equal"
    );
    assert!(
        !crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "people",
            "SELECT * FROM people WHERE name = 'ALICE'",
            vec![Value::Int(1), Value::String("alice".to_string())]
        ),
        "a deterministic collation does not fold case"
    );
    assert!(
        !crate::common::semantics::notifies::<Postgres>(
            PG_DDL,
            "people",
            "SELECT * FROM people WHERE name = 'e\u{301}'",
            vec![Value::Int(1), Value::String("\u{e9}".to_string())]
        ),
        "nor does it equate the NFC and NFD spellings, measured as f"
    );
}

/// Ordering under a locale collation is not byte ordering, and nothing here
/// reproduces it, so the comparison becomes a database read carrying a
/// typed cause.
#[test]
fn locale_ordering_is_classified_not_served() {
    let registered = crate::common::semantics::register::<Postgres>(
        PG_DDL,
        "SELECT * FROM people WHERE name < 'B'",
    );
    assert!(
        registered.served().is_none(),
        "byte ordering answers 'a' < 'B' false where the server answers true"
    );
    let column = catalog_helpers::column_id::<Postgres, _>(
        &ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses"),
        catalog_helpers::table_id::<subql::backend::Postgres, _>(
            &ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses"),
            "people",
        )
        .expect("people is in the catalog"),
        "name",
    )
    .expect("name is in the catalog");
    assert_eq!(
        registered.not_served_because,
        Some(NotServed::CollationNotReproducible {
            column,
            collation: None,
        }),
        "the cause names the column, and the database default has no name"
    );
}

/// `C` and `POSIX` order by byte, which is reproducible, so ordering on
/// such a column stays in process and answers what the server answers.
#[test]
fn c_collation_ordering_is_served() {
    let registered = crate::common::semantics::register::<Postgres>(
        PG_C_DDL,
        "SELECT * FROM people WHERE name < 'B'",
    );
    assert!(
        registered.served().is_some(),
        "byte ordering reproduces the C collation exactly"
    );
    assert!(
        !crate::common::semantics::notifies::<Postgres>(
            PG_C_DDL,
            "people",
            "SELECT * FROM people WHERE name < 'B'",
            vec![Value::Int(1), Value::String("a".to_string())]
        ),
        "under C, lowercase a is above uppercase B, measured as f"
    );
    assert!(
        crate::common::semantics::notifies::<Postgres>(
            PG_C_DDL,
            "people",
            "SELECT * FROM people WHERE name < 'B'",
            vec![Value::Int(1), Value::String("A".to_string())]
        ),
        "and uppercase A is below it"
    );
}

/// A nondeterministic collation folds case in equality itself, which byte
/// equality cannot reproduce, so even equality becomes a read.
#[test]
fn nondeterministic_pg_equality_is_classified() {
    let ddl = "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', \
               deterministic = false); \
               CREATE TABLE people (id INT PRIMARY KEY, name TEXT COLLATE ci)";
    let registered = crate::common::semantics::register::<Postgres>(
        ddl,
        "SELECT * FROM people WHERE name = 'A'",
    );
    assert!(
        registered.served().is_none(),
        "the server answers 'a' = 'A' true here, which bytes cannot"
    );
    assert!(
        matches!(
            registered.not_served_because,
            Some(NotServed::CollationNotReproducible { .. })
        ),
        "got {:?}",
        registered.not_served_because
    );
}
