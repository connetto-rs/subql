# sql-predicate-vm

[![CI](https://github.com/connetto-rs/subql/actions/workflows/ci.yml/badge.svg)](https://github.com/connetto-rs/subql/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/connetto-rs/subql/blob/main/LICENSE)

Compile a SQL condition over one table once, then evaluate it against each row with the comparison rules of the engine the row comes from (PostgreSQL, MySQL or SQLite). A row is anything implementing [`Row`], and a cell it does not carry leaves the answer open rather than false.

```rust
use sql_predicate_vm::backend::{Postgres, Value};
use sql_predicate_vm::{catalog, compile, Tri, Vm};
use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

let database = ParserDB::parse::<PostgreSqlDialect>(
    "CREATE TABLE notes (id INT PRIMARY KEY, owner TEXT, words INT);",
)
.unwrap();
let table = catalog::table_id::<Postgres, _>(&database, "notes").unwrap();
let condition = Parser::new(&PostgreSqlDialect {})
    .try_with_sql("owner = 'ada' AND words > 10")
    .unwrap()
    .parse_expr()
    .unwrap();
let compiled = compile::<Postgres, _>(&condition, table, &database, &PostgreSqlDialect {}, None).unwrap();

let mut vm = Vm::<Postgres>::new();
let row = [Value::Int(1), Value::String("ada".into()), Value::Int(12)];
assert_eq!(vm.eval(&compiled.program, &row[..]).unwrap().tri(), Tri::True);

let partial = [Value::Int(1), Value::String("ada".into())];
assert!(vm.eval(&compiled.program, &partial[..]).unwrap().is_open());
```
