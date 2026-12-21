/// Escape a string for embedding as a single-quoted SQL literal.
pub(super) fn sql_string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Render a raw LSN the way Postgres spells one, for a `pg_lsn` literal.
pub(super) fn render_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// Decode lowercase ASCII hex bytes into raw bytes. Rejects odd-length
/// or non-hex inputs with a structured error message.
pub(super) fn hex_decode(bytes: &[u8]) -> Result<Vec<u8>, String> {
    if !bytes.len().is_multiple_of(2) {
        return Err(format!(
            "encode(data, 'hex') returned odd-length output ({} chars)",
            bytes.len()
        ));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for i in 0..bytes.len() / 2 {
        let hi = hex_nibble(bytes[2 * i])?;
        let lo = hex_nibble(bytes[2 * i + 1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        other => Err(format!("invalid hex digit 0x{other:02X}")),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::hex_decode;

    #[test]
    fn hex_decode_round_trip() {
        let bytes = [0x00, 0xFF, 0x42, 0xc0];
        let mut hex = Vec::with_capacity(bytes.len() * 2);
        for b in bytes {
            hex.push(b"0123456789abcdef"[usize::from(b >> 4)]);
            hex.push(b"0123456789abcdef"[usize::from(b & 0x0F)]);
        }
        assert_eq!(hex_decode(&hex).unwrap(), bytes);
    }
}
