//! Shared fuzz harness functions.
//!
//! Each `harness_*` function takes raw bytes and exercises a library subsystem.
//! The contract: errors are fine, **panics are bugs**.
//!
//! This module is only compiled under `#[cfg(feature = "testing")]`.

// Clippy allows scoped to this fuzz-harness module. These lints flag
// stylistic patterns (manual let-else, items after statements, doc
// paragraph length, identical match arms, by-value generated test
// data, and `BTreeMap` contains_key+insert) that are intentional or
// load-bearing for readability in arbitrary-driven test code. The
// module is feature-gated behind `testing` and is not part of the
// production lib build.
#![allow(
    clippy::manual_let_else,
    clippy::too_long_first_doc_paragraph,
    clippy::items_after_statements,
    clippy::needless_pass_by_value,
    clippy::map_entry,
    clippy::match_same_arms
)]

pub(crate) mod aggregate_consistency;
pub mod decoder_roundtrip;
pub(crate) mod harness_functions;
pub mod predicate_grammar;
pub(crate) mod snapshot_restore;
pub mod temporal_grammar;

pub use aggregate_consistency::harness_aggregate_consistency;
pub use decoder_roundtrip::{decoder_roundtrip, harness_decoder_roundtrip, DecoderCoverage};
pub use harness_functions::{
    fuzz_catalog, harness_canonicalize, harness_codec_decode, harness_deserialize_shard,
    harness_parse_sql, harness_vm_eval,
};
pub use snapshot_restore::{harness_pgoutput, harness_snapshot_restore_roundtrip};

/// A fresh directory for a harness's store, removed when dropped.
///
/// A store syncs every write it makes, so the directory goes on `/dev/shm`
/// when the host has that memory filesystem, where a sync costs nothing, and
/// in the platform's temporary directory otherwise.
pub(crate) fn store_dir() -> std::io::Result<tempfile::TempDir> {
    let root = Some(std::path::Path::new("/dev/shm"))
        .filter(|shm| shm.is_dir())
        .map_or_else(std::env::temp_dir, std::path::Path::to_path_buf);
    tempfile::Builder::new()
        .prefix("subql-harness-")
        .tempdir_in(root)
}
