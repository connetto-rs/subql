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
    use diesel::{ExpressionMethods, QueryDsl, RunQueryDsl};

    diesel::table! {
        pg_catalog.pg_stat_activity (pid) {
            pid -> Int4,
            application_name -> Nullable<Text>,
            backend_type -> Nullable<Text>,
        }
    }

    #[test]
    fn ensure_replication_param_url_with_query() {
        let database = crate::testdb::live_database(
            "CREATE TABLE items (id INT PRIMARY KEY);
             CREATE PUBLICATION connection_test FOR TABLE items;",
        );
        database.apply("SELECT pg_create_logical_replication_slot('connection_test', 'pgoutput')");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let url = database.url();
            let (authority, name) = url.strip_prefix("postgres://").expect("pool URL").split_once('/').expect("database path");
            let (user, address) = authority.split_once('@').expect("pool user");
            let (host, port) = address.rsplit_once(':').expect("pool port");
            for (connection, application) in [
                (format!("{url}?application_name=subql_url&connect_timeout=3"), "subql_url"),
                (format!("host={host} port={port} user={user} dbname={name} application_name=subql_keyword connect_timeout=3"), "subql_keyword"),
                (format!("{url}?application_name=subql_explicit&replication=database&connect_timeout=3"), "subql_explicit"),
            ] {
                let source = tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    crate::PgStreamingCdcSource::connect(
                        crate::PgStreamingConfig::new(connection, "connection_test", "connection_test"),
                        database.read(),
                    ),
                ).await.expect("connection deadline").expect("connection");
                let preserved = diesel::select(diesel::dsl::exists(
                    pg_stat_activity::table
                        .filter(pg_stat_activity::application_name.eq(application))
                        .filter(pg_stat_activity::backend_type.eq("walsender")),
                ))
                .get_result::<bool>(&mut database.connect())
                .expect("connection options");
                assert!(preserved, "{application}");
                drop(source);
            }
        });
    }
}
