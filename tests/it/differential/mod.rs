//! Compare PostgreSQL predicate results with subql, keeping refusals distinct from `NULL`.

#[cfg(any(feature = "executor-diesel", feature = "pg-sqlite-emu"))]
pub mod generated;
pub mod generators;
pub mod layers;
pub mod oracle;
pub mod sweep;
pub mod triage;
