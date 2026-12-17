//! Generated rows round-trip through PostgreSQL CDC decoders.

use core::cell::Cell;
use proptest::collection::vec;
use proptest::prelude::any;
use proptest::test_runner::{Config, FileFailurePersistence, TestCaseError, TestRunner};

use subql::test_harnesses::{decoder_roundtrip, DecoderCoverage};

/// Where a failing byte string is recorded.
const REGRESSIONS: &str = "tests/it/decoder_roundtrip.proptest-regressions";

/// `SUBQL_SWEEP_ROWS` times fifty rows per run, so the pull-request depth
/// is 2400 and the weekly one 30000.
fn cases() -> u32 {
    std::env::var("SUBQL_SWEEP_ROWS")
        .ok()
        .and_then(|rows| rows.parse::<u32>().ok())
        .filter(|rows| *rows > 0)
        .unwrap_or(48)
        .saturating_mul(50)
}

#[test]
fn generated_rows_decode_to_their_values() {
    let mut runner = TestRunner::new(Config {
        cases: cases(),
        failure_persistence: Some(Box::new(FileFailurePersistence::Direct(REGRESSIONS))),
        ..Config::default()
    });
    let coverage = Cell::new(DecoderCoverage::default());
    let outcome = runner.run(&vec(any::<u8>(), 64..512), |bytes| {
        let reached = std::panic::catch_unwind(|| decoder_roundtrip(&bytes)).map_err(|panic| {
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("the harness panicked");
            TestCaseError::fail(message.to_string())
        })?;
        let mut total = coverage.get();
        total += reached;
        coverage.set(total);
        Ok(())
    });
    if let Err(failure) = outcome {
        panic!("{failure}");
    }
    // Every source has to decode cells, and most cells have to carry a
    // value, or the run passed by decoding nothing or only `NULL`s.
    let reached = coverage.get();
    let decoded = reached.pgoutput + reached.wal2json_v1 + reached.wal2json_v2;
    assert!(
        reached.pgoutput > 0
            && reached.wal2json_v1 > 0
            && reached.wal2json_v2 > 0
            && reached.values * 2 > decoded,
        "the rows left a source undecoded or carried mostly `NULL`: {reached:?}"
    );
}
