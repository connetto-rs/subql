# subql

[![CI](https://github.com/connetto-rs/subql/actions/workflows/ci.yml/badge.svg)](https://github.com/connetto-rs/subql/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/connetto-rs/subql/graph/badge.svg)](https://codecov.io/gh/connetto-rs/subql)
[![crates.io](https://img.shields.io/crates/v/subql.svg)](https://crates.io/crates/subql)
[![docs.rs](https://docs.rs/subql/badge.svg)](https://docs.rs/subql)
[![MSRV](https://img.shields.io/badge/rust-1.95%2B-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](https://raw.githubusercontent.com/connetto-rs/subql/refs/heads/main/LICENSE)

`subql` dispatches change-data-capture row events to consumers with SQL subscriptions. It deduplicates equivalent predicates, indexes candidates, and maintains row matches and streaming aggregates. Subscriptions can persist across restarts and replay retained transactions.

## Quick Start

```rust
# #[cfg(feature = "diesel-typed")] {
use diesel::prelude::*;
use pg_diesel::test_support::Pool;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine};

diesel::table! {
    orders (id) {
        id -> Int4,
        amount -> Int4,
        status -> Text,
    }
}

let pool = Pool::from_env(std::env::temp_dir())?;
let lease = pool.lease()?;
let database = lease.create_database()?;
database.apply("CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);")?;
let catalog = database.read(["public"])?;
let orders_id = catalog_helpers::table_id::<Postgres>(&catalog, "orders")
    .expect("orders is cataloged");
let mut engine = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(catalog);

engine.register_select_typed::<diesel::pg::Pg, _>(
    42,
    &orders::table.filter(orders::amount.gt(100)),
)?;

let event = TestEvent::<Pg18>::insert(
    orders_id,
    vec![Value::Int(1), Value::Int(250), Value::String("paid".into())],
)
.with_pk_columns([0u16]);

let notifications = engine.consumers(&event)?;
assert_eq!(notifications.inserted(), [42]);
# }
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Capabilities

- [Typed Diesel subscriptions](https://docs.rs/subql/latest/subql/struct.SubscriptionEngine.html#method.register_select_typed) with bound parameters.
- [Reconnect catchup](https://docs.rs/subql/latest/subql/struct.SubscriptionEngine.html#method.match_rows) without changing subscription state.
- [Caller-bound read rules](https://docs.rs/subql/latest/subql/struct.SubscriptionEngine.html#method.with_deployment) and membership terms.
- [Streaming aggregates](https://docs.rs/subql/latest/subql/enum.AggValue.html) with snapshot-fenced bootstrap.
- [Exact replay](REPLAY_STATE.md) and [durable replay](DURABLE_REPLAY.md) with caller-owned persistence.
