/// Append `replication=database` to a libpq conninfo string if the
/// caller did not already include it. Accepts both URL-style
/// (`postgresql://...`) and key=value forms. The latter just needs the
/// param appended.
pub(super) fn ensure_replication_param(url: &str) -> String {
    if url.contains("replication=") {
        return url.to_string();
    }
    if url.contains("://") {
        if url.contains('?') {
            format!("{url}&replication=database")
        } else {
            format!("{url}?replication=database")
        }
    } else {
        format!("{url} replication=database")
    }
}

#[cfg(test)]
mod tests {
    use super::ensure_replication_param;

    #[test]
    fn ensure_replication_param_url_with_query() {
        assert_eq!(
            ensure_replication_param("postgresql://u:p@h:5432/db?sslmode=require"),
            "postgresql://u:p@h:5432/db?sslmode=require&replication=database"
        );
    }
}
