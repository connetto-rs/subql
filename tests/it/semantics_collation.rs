#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::{catalog_helpers, NotServed};

const PG_DDL: &str = "CREATE TABLE people (id INT PRIMARY KEY, name TEXT)";
const PG_C_DDL: &str = "CREATE TABLE people (id INT PRIMARY KEY, name TEXT COLLATE \"C\")";

/// Ordering under a locale collation is not byte ordering, and nothing here
/// reproduces it, so the comparison becomes a database read carrying a
/// typed cause.
#[test]
fn locale_ordering_is_classified_not_served() {
    let registered =
        crate::common::semantics::register::<Pg18>(PG_DDL, "SELECT * FROM people WHERE name < 'B'");
    assert!(
        registered.served().is_none(),
        "byte ordering answers 'a' < 'B' false where the server answers true"
    );
    let column = catalog_helpers::column_id::<Postgres, _>(
        &ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses"),
        catalog_helpers::table_id::<Postgres, _>(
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
    let registered = crate::common::semantics::register::<Pg18>(
        PG_C_DDL,
        "SELECT * FROM people WHERE name < 'B'",
    );
    assert!(
        registered.served().is_some(),
        "byte ordering reproduces the C collation exactly"
    );
    assert!(
        !crate::common::semantics::notifies::<Pg18>(
            PG_C_DDL,
            "people",
            "SELECT * FROM people WHERE name < 'B'",
            vec![Value::Int(1), Value::String("a".to_string())]
        ),
        "under C, lowercase a is above uppercase B, measured as f"
    );
    assert!(
        crate::common::semantics::notifies::<Pg18>(
            PG_C_DDL,
            "people",
            "SELECT * FROM people WHERE name < 'B'",
            vec![Value::Int(1), Value::String("A".to_string())]
        ),
        "and uppercase A is below it"
    );
}
