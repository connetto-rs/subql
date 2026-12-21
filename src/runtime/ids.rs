//! ID types for runtime predicate and consumer management

use core::num::NonZeroU32;

/// Predicate identifier (slab index)
///
/// Uses NonZeroU32 for `Option<PredicateId>` optimization (no extra byte).
/// Slab allocates stable IDs that don't change during predicate lifetime.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PredicateId(NonZeroU32);

impl PredicateId {
    /// Try to create `PredicateId` from slab index.
    ///
    /// Returns error when index would overflow the internal non-zero u32 layout.
    pub const fn try_from_slab_index(index: usize) -> Result<Self, &'static str> {
        if index >= u32::MAX as usize {
            return Err("Slab index too large");
        }

        #[allow(clippy::cast_possible_truncation)]
        let raw = (index as u32) + 1;
        match NonZeroU32::new(raw) {
            Some(inner) => Ok(Self(inner)),
            None => Err("Slab index too large"),
        }
    }

    /// Create PredicateId from slab index
    ///
    /// # Panics
    /// Panics if index is `usize::MAX` (reserved for None representation)
    #[must_use]
    pub fn from_slab_index(index: usize) -> Self {
        Self::try_from_slab_index(index).unwrap_or_else(|msg| panic!("{msg}"))
    }

    /// Convert back to slab index
    #[must_use]
    pub const fn to_slab_index(self) -> usize {
        (self.0.get() - 1) as usize
    }

    /// Get raw u32 representation
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        self.0.get()
    }

    /// Try to reconstruct PredicateId from raw u32 (inverse of as_u32).
    ///
    /// Returns `None` if `raw` is 0.
    #[must_use]
    pub const fn try_from_u32(raw: u32) -> Option<Self> {
        match NonZeroU32::new(raw) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Reconstruct PredicateId from raw u32 (inverse of as_u32)
    ///
    /// # Panics
    /// Panics if `raw` is 0.
    #[must_use]
    pub const fn from_u32(raw: u32) -> Self {
        match Self::try_from_u32(raw) {
            Some(value) => value,
            None => panic!("PredicateId cannot be zero"),
        }
    }
}

impl TryFrom<u32> for PredicateId {
    type Error = &'static str;

    fn try_from(raw: u32) -> Result<Self, Self::Error> {
        Self::try_from_u32(raw).ok_or("PredicateId cannot be zero")
    }
}

impl TryFrom<usize> for PredicateId {
    type Error = &'static str;

    fn try_from(index: usize) -> Result<Self, Self::Error> {
        Self::try_from_slab_index(index)
    }
}

/// Consumer ordinal within table partition (for bitmap indexing)
///
/// Dense, 0-based ordinal assigned within each table partition.
/// Used as bitmap index in `RoaringBitmap` for fast set operations.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConsumerOrdinal(u32);

impl ConsumerOrdinal {
    /// Create ConsumerOrdinal from u32
    #[must_use]
    pub const fn new(ordinal: u32) -> Self {
        Self(ordinal)
    }

    /// Get raw u32 value
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Increment ordinal (for dictionary allocation)
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Predicate hash for deduplication
///
/// 128-bit hash computed via seahash. Collision probability is negligible
/// (< 2^-64 for millions of predicates).
pub type PredicateHash = u128;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_predicate_id_try_from_u32() {
        for raw in [1, 7, u32::MAX] {
            let index = usize::try_from(raw - 1).expect("the index fits");
            let expected = PredicateId::from_u32(raw);
            assert_eq!(PredicateId::try_from_u32(raw), Some(expected));
            assert_eq!(PredicateId::try_from(raw), Ok(expected));
            assert_eq!(PredicateId::try_from_slab_index(index), Ok(expected));
            assert_eq!(PredicateId::try_from(index), Ok(expected));
            assert_eq!(PredicateId::from_slab_index(index), expected);
            assert_eq!(expected.as_u32(), raw);
            assert_eq!(expected.to_slab_index(), index);
        }
        assert!(PredicateId::try_from_u32(0).is_none());
        assert!(PredicateId::try_from(0_u32).is_err());
        assert!(std::panic::catch_unwind(|| PredicateId::from_u32(0)).is_err());
        for index in [
            usize::try_from(u32::MAX).expect("the index fits"),
            usize::MAX,
        ] {
            assert!(PredicateId::try_from_slab_index(index).is_err());
            assert!(PredicateId::try_from(index).is_err());
            assert!(std::panic::catch_unwind(|| PredicateId::from_slab_index(index)).is_err());
        }
    }

    #[test]
    fn test_consumer_ordinal() {
        let ord = ConsumerOrdinal::new(42);
        assert_eq!(ord.get(), 42);

        let next = ord.next();
        assert_eq!(next.get(), 43);
    }
}
