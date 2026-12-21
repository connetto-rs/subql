/// Escape a string for embedding as a single-quoted SQL literal.
pub(super) fn sql_string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Render a raw LSN the way Postgres spells one, for a `pg_lsn` literal.
pub(super) fn render_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}
