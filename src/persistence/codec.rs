//! Serialization codec with compression

use crate::StorageError;
use lz4;

/// Serialize a value to binary bytes.
pub fn serialize<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, StorageError> {
    postcard::to_stdvec(value)
        .map_err(|e| StorageError::Codec(format!("Postcard serialize error: {e}")))
}

/// Deserialize a value from binary bytes.
///
/// Rejects inputs that have trailing bytes after the deserialized value,
/// preventing silent data corruption from partial/mismatched payloads.
pub fn deserialize<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, StorageError> {
    let (value, remaining) = postcard::take_from_bytes(bytes)
        .map_err(|e| StorageError::Codec(format!("Postcard deserialize error: {e}")))?;
    if !remaining.is_empty() {
        return Err(StorageError::Codec(format!(
            "Trailing bytes after deserialization: {} unexpected bytes",
            remaining.len()
        )));
    }
    Ok(value)
}

/// Serialize and compress data
///
/// Uses postcard for efficient binary encoding, then LZ4 for fast compression.
pub fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, StorageError> {
    let serialized = serialize(value)?;

    encode_serialized(&serialized)
}

/// Compress already-serialized bytes with LZ4.
pub fn encode_serialized(mut serialized: &[u8]) -> Result<Vec<u8>, StorageError> {
    // Compress with LZ4
    let mut encoder = lz4::EncoderBuilder::new()
        .level(4) // Fast compression
        .build(Vec::new())
        .map_err(|e| StorageError::Codec(format!("LZ4 encoder error: {e}")))?;

    std::io::copy(&mut serialized, &mut encoder)
        .map_err(|e| StorageError::Codec(format!("LZ4 compression error: {e}")))?;

    let (compressed, result) = encoder.finish();
    result.map_err(|e| StorageError::Codec(format!("LZ4 finish error: {e}")))?;

    Ok(compressed)
}

fn decompress_internal(bytes: &[u8], max_output: Option<usize>) -> Result<Vec<u8>, StorageError> {
    // Decompress with LZ4
    let mut decoder = lz4::Decoder::new(bytes)
        .map_err(|e| StorageError::Codec(format!("LZ4 decoder error: {e}")))?;

    let mut decompressed = Vec::new();
    let mut chunk = [0_u8; 8 * 1024];

    loop {
        let read = std::io::Read::read(&mut decoder, &mut chunk)
            .map_err(|e| StorageError::Codec(format!("LZ4 decompression error: {e}")))?;
        if read == 0 {
            break;
        }

        if let Some(limit) = max_output {
            let new_len = decompressed.len().saturating_add(read);
            if new_len > limit {
                return Err(StorageError::Corrupt(format!(
                    "Decompressed payload exceeds limit: {new_len} > {limit}"
                )));
            }
        }

        decompressed.extend_from_slice(&chunk[..read]);
    }

    Ok(decompressed)
}

/// Decompress bytes with an explicit maximum output size.
pub(crate) fn decompress_with_limit(
    bytes: &[u8],
    max_output: usize,
) -> Result<Vec<u8>, StorageError> {
    decompress_internal(bytes, Some(max_output))
}

/// Hard cap for decompressed data in `decode` (defense against decompression bombs).
///
/// Separate from [`super::shard::MAX_SHARD_UNCOMPRESSED_SIZE`]: each layer
/// enforces its own limit independently.
pub(super) const MAX_DECODE_UNCOMPRESSED: usize = 256 * 1024 * 1024; // 256 MiB

/// Decompress and deserialize data
///
/// Decompresses LZ4 (capped at 256 MiB to prevent decompression bombs),
/// then deserializes with postcard.
pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, StorageError> {
    let decompressed = decompress_internal(bytes, Some(MAX_DECODE_UNCOMPRESSED))?;
    deserialize(&decompressed)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct TestData {
        id: u64,
        name: String,
        values: Vec<i32>,
    }

    // D1: Trailing bytes must be rejected

    #[test]
    fn test_trailing_bytes_rejected() {
        let data = TestData {
            id: 1,
            name: "hello".to_string(),
            values: vec![1, 2, 3],
        };

        let mut encoded = serialize(&data).unwrap();
        // Append garbage bytes
        encoded.extend_from_slice(&[0xFF, 0xFF]);

        let err: Result<TestData, _> = deserialize(&encoded);
        assert!(
            err.is_err(),
            "deserialize must reject inputs with trailing bytes"
        );
        if let Err(StorageError::Codec(msg)) = err {
            assert!(msg.contains("Trailing bytes"), "unexpected message: {msg}");
        } else {
            panic!("expected StorageError::Codec, got ok or different variant");
        }
    }
}
