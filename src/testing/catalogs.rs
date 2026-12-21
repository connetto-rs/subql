//! Catalogs captured from PostgreSQL for benchmarks and fuzzing.

use std::io::Read as _;
use std::sync::LazyLock;

use crate::PgDieselDatabase;

fn decode(bytes: &[u8]) -> PgDieselDatabase {
    let mut decoder = lz4::Decoder::new(bytes).expect("a catalog LZ4 frame");
    let mut contents = Vec::new();
    decoder
        .read_to_end(&mut contents)
        .expect("a complete catalog frame");
    let rows: pg_diesel::database::PgCatalogRows =
        postcard::from_bytes(&contents).expect("catalog rows");
    PgDieselDatabase::try_from(rows).expect("a valid catalog")
}

/// The `fuzz_orders` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn fuzz_orders() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/fuzz_orders.postcard.lz4")));
    CATALOG.clone()
}

/// The `aggregate_orders` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn aggregate_orders() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/aggregate_orders.postcard.lz4")));
    CATALOG.clone()
}

/// The `rls_aggregate_orders` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn rls_aggregate_orders() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/rls_aggregate_orders.postcard.lz4")));
    CATALOG.clone()
}

/// The `predicate` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn predicate() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/predicate.postcard.lz4")));
    CATALOG.clone()
}

/// The `temporal` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn temporal() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/temporal.postcard.lz4")));
    CATALOG.clone()
}

/// The `dispatch_orders` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn dispatch_orders() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/dispatch_orders.postcard.lz4")));
    CATALOG.clone()
}

/// The `dispatch_shared` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn dispatch_shared() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/dispatch_shared.postcard.lz4")));
    CATALOG.clone()
}

/// The `lookups` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn lookups() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/lookups.postcard.lz4")));
    CATALOG.clone()
}

/// The `dispatch_orders_folded` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn dispatch_orders_folded() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> = LazyLock::new(|| {
        decode(include_bytes!(
            "catalogs/dispatch_orders_folded.postcard.lz4"
        ))
    });
    CATALOG.clone()
}

/// The `registration` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn registration() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/registration.postcard.lz4")));
    CATALOG.clone()
}

/// The `registration_rls` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn registration_rls() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/registration_rls.postcard.lz4")));
    CATALOG.clone()
}

/// The `registration_membership_1` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn registration_membership_1() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> = LazyLock::new(|| {
        decode(include_bytes!(
            "catalogs/registration_membership_1.postcard.lz4"
        ))
    });
    CATALOG.clone()
}

/// The `registration_membership_2` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn registration_membership_2() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> = LazyLock::new(|| {
        decode(include_bytes!(
            "catalogs/registration_membership_2.postcard.lz4"
        ))
    });
    CATALOG.clone()
}

/// The `registration_membership_3` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn registration_membership_3() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> = LazyLock::new(|| {
        decode(include_bytes!(
            "catalogs/registration_membership_3.postcard.lz4"
        ))
    });
    CATALOG.clone()
}

/// The `registration_membership_4` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn registration_membership_4() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> = LazyLock::new(|| {
        decode(include_bytes!(
            "catalogs/registration_membership_4.postcard.lz4"
        ))
    });
    CATALOG.clone()
}

/// The `term_events` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn term_events() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/term_events.postcard.lz4")));
    CATALOG.clone()
}

/// The `decoder_roundtrip` fixture catalog.
///
/// # Panics
/// Panics if the committed catalog cannot be decoded or assembled.
#[must_use]
pub fn decoder_roundtrip() -> PgDieselDatabase {
    static CATALOG: LazyLock<PgDieselDatabase> =
        LazyLock::new(|| decode(include_bytes!("catalogs/decoder_roundtrip.postcard.lz4")));
    CATALOG.clone()
}
