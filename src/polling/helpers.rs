/// Escape a string for embedding as a single-quoted SQL literal.
pub(super) fn sql_string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Render a raw LSN the way Postgres spells one, for a `pg_lsn` literal.
pub(super) fn render_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::backend::{CdcEvent, RowKind, Value};
    use crate::{CdcSource, EventKind, PollingPgCdcConfig, PollingPgCdcSource, SourceItem};
    use std::time::Duration;

    async fn transaction(
        source: &mut PollingPgCdcSource,
        catalog: &crate::PgDieselDatabase,
        expected_id: i64,
    ) -> crate::PgCommitPosition {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut row_position = None;
            loop {
                match source.next_item().await.unwrap().unwrap() {
                    SourceItem::Relation(_) => {}
                    SourceItem::Event(event) => {
                        assert!(row_position.is_none());
                        assert_eq!(event.kind(), EventKind::Insert);
                        assert_eq!(
                            event.value_at(catalog, RowKind::New, 0),
                            Ok(Value::Int(expected_id)),
                        );
                        assert_eq!(
                            event.value_at(catalog, RowKind::New, 1),
                            Ok(Value::Bytes(vec![0x00, 0xff, 0x42, 0xc0])),
                        );
                        assert_eq!(
                            event.value_at(catalog, RowKind::New, 2),
                            Ok(Value::String("reader's rôle".into())),
                        );
                        row_position = Some(event.position());
                    }
                    SourceItem::Commit(commit) => {
                        assert!(row_position.unwrap() < commit.position());
                        return commit.position();
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("transaction {expected_id} timed out"))
    }

    #[test]
    fn polled_rows_decode_and_resume_at_their_reported_position() {
        let database = crate::testdb::live_database(
            "CREATE TABLE payloads (id INTEGER PRIMARY KEY, payload BYTEA, label TEXT);
             CREATE PUBLICATION payload_publication FOR TABLE payloads;",
        );
        let slot = database.slot("quoted_slot");
        let url = database.url();
        let separator = if url.contains('?') { '&' } else { '?' };
        let mut replication = pg_walstream::PgReplicationConnection::connect(&format!(
            "{url}{separator}replication=database",
        ))
        .unwrap();
        replication
            .exec(&format!(
                "CREATE_REPLICATION_SLOT \"{slot}\" LOGICAL pgoutput NOEXPORT_SNAPSHOT",
            ))
            .unwrap();
        drop(replication);
        let catalog = database.read();
        let config = PollingPgCdcConfig::new(url, slot, "payload_publication")
            .poll_interval(Duration::from_millis(10));
        let insert = |identifier| {
            database.apply(&format!(
                "INSERT INTO payloads VALUES ({identifier}, decode('00ff42c0', 'hex'), 'reader''s rôle')",
            ));
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (checkpoint, pending) = runtime.block_on(async {
            let mut source = PollingPgCdcSource::connect(config.clone(), catalog.clone())
                .await
                .unwrap();
            insert(1);
            let checkpoint = transaction(&mut source, &catalog, 1).await;
            source.ack(checkpoint).await.unwrap();
            insert(2);
            let pending = transaction(&mut source, &catalog, 2).await;
            insert(3);
            let following = transaction(&mut source, &catalog, 3).await;
            assert!(checkpoint < pending);
            assert!(pending < following);
            (checkpoint, pending)
        });
        runtime.shutdown_timeout(Duration::from_secs(5));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut resumed = PollingPgCdcSource::connect(config, catalog.clone())
                .await
                .unwrap();
            let replayed = transaction(&mut resumed, &catalog, 2).await;
            assert_eq!(replayed, pending);
            assert!(replayed > checkpoint);
            let following = transaction(&mut resumed, &catalog, 3).await;
            assert!(following > replayed);
            resumed.ack(following).await.unwrap();
        });
        runtime.shutdown_timeout(Duration::from_secs(5));
    }
}
