//! Read-shaping helpers both engines call.
//!
//! Each lives here because the sync and async engines differ only in how they
//! obtain a page, and everything after that is identical.

use super::{IdTypes, ReExecError, RowDelta, ScalarFamily, SubscriptionId, Value};
use crate::backend::Backend;
use crate::backend::{PgVersion, Postgres};

/// Carry a connector's read fence into the event-fence domain.
///
/// Identity when the two checkpoint types share a fence type, which is every
/// shipped pairing (a `PgCommitPosition` connector with `PgCommitPosition`
/// events, and so on). `None` when one side has no fence domain
/// (`NoCheckpoint`), a positionless seed the install layer already handles.
/// Two DIFFERENT real fence domains are a wiring mistake, caught by the debug
/// assertion rather than degraded into a silent `None`.
pub fn reconcile_fence<F: crate::Checkpoint, T: crate::Checkpoint>(
    fence: Option<&F::Fence>,
) -> Option<T::Fence> {
    use core::any::{Any, TypeId};
    debug_assert!(
        TypeId::of::<F::Fence>() == TypeId::of::<T::Fence>()
            || TypeId::of::<F::Fence>() == TypeId::of::<core::convert::Infallible>()
            || TypeId::of::<T::Fence>() == TypeId::of::<core::convert::Infallible>(),
        "a connector and its events speak different fence domains"
    );
    fence
        .and_then(|value| (value as &dyn Any).downcast_ref::<T::Fence>())
        .cloned()
}

/// Walks a key set in bounded batches.
///
/// Bounded because statement duration tracks how many keys a statement names,
/// and a caller's statement timeout applies per statement, so one unbounded
/// request puts the duration under the burst's control rather than the
/// caller's.
pub struct KeyBatches<'a, V: PgVersion + 'static> {
    keys: &'a [Vec<Value<Postgres<V>>>],
    size: usize,
    at: usize,
}

impl<'a, V: PgVersion + 'static> KeyBatches<'a, V> {
    pub const fn new(keys: &'a [Vec<Value<Postgres<V>>>], size: usize) -> Self {
        Self {
            keys,
            // Zero would never advance.
            size: if size == 0 { 1 } else { size },
            at: 0,
        }
    }
}

impl<'a, V: PgVersion + 'static> Iterator for KeyBatches<'a, V> {
    type Item = &'a [Vec<Value<Postgres<V>>>];

    fn next(&mut self) -> Option<Self::Item> {
        if self.at >= self.keys.len() {
            return None;
        }
        let start = self.at;
        let end = self.keys.len().min(start + self.size);
        self.at = end;
        Some(&self.keys[start..end])
    }
}

/// What a keyed batch read does after one page.
///
/// Named rather than returned as a bare `Option`, because both outcomes
/// are ordinary and the empty one is not a failure: a batch whose keys
/// all came back is answered.
#[derive(Debug)]
pub enum KeyedPage<V: PgVersion + 'static> {
    /// This batch is answered. Stop reading it.
    Answered,
    /// Read this batch again for the keys that have not come back.
    Resume(Vec<Vec<Value<Postgres<V>>>>),
}

/// Absorb one page of a keyed batch read, and say whether to read again.
///
/// Shared by both engines, which differ only in how they obtain the page:
/// the synchronous one calls `read_page`, the asynchronous one awaits it.
/// Everything after that is this function, and it holds no borrow of
/// either engine, so neither has to change shape to use it.
///
/// Three rules live here, and each was written twice before:
///
/// - `seen` accumulates across pages, never per page. Resetting it would
///   let a key answered on an earlier page back into the next statement,
///   which delivers it twice and, with a stable row order, never
///   terminates: the remaining sets oscillate between the halves of the
///   batch.
/// - A page with no new keys ends the read whatever it claims about
///   there being more, and "new" counts distinct keys rather than rows: a
///   repeated key is a row that moves nothing. This crate's own readers
///   cannot report that combination, but the connector trait has outside
///   implementors, and without this a connector that did would loop forever.
/// - Resumption is inside the batch, so the statement stays bounded by
///   it. Because `seen` accumulates, the remaining set strictly shrinks
///   and the loop ends.
///
/// # Errors
///
/// [`ReExecError::KeyedRowShape`] when a row does not carry every key column
/// the read named. The key such a row yields is shorter than the key that was
/// asked about, so absorbing it would upsert a row under a key nobody named
/// and, the requested key never having come back, delete the row that was.
/// The check is arity only: a row carrying a different column at that
/// position is indistinguishable from the right one and is absorbed.
pub fn absorb_keyed_page<V: PgVersion + 'static, Err>(
    subscription: SubscriptionId,
    page: crate::reexec::RowPage<V>,
    batch: &[Vec<Value<Postgres<V>>>],
    key_positions: &[usize],
    columns: &mut Vec<String>,
    seen: &mut SeenKeys<V>,
    present: &mut Vec<(Vec<Value<Postgres<V>>>, Vec<Value<Postgres<V>>>)>,
) -> Result<KeyedPage<V>, ReExecError<Err>> {
    if columns.is_empty() {
        columns.clone_from(&page.columns);
    }
    let before = seen.distinct();
    for row in page.rows {
        let mut key: Vec<Value<Postgres<V>>> = Vec::with_capacity(key_positions.len());
        for position in key_positions {
            let Some(value) = row.get(*position) else {
                return Err(ReExecError::KeyedRowShape {
                    subscription,
                    position: *position,
                });
            };
            key.push(value.clone());
        }
        seen.record(&key);
        present.push((key, row));
    }
    if !page.more || seen.distinct() == before {
        return Ok(KeyedPage::Answered);
    }
    let remaining: Vec<Vec<Value<Postgres<V>>>> = batch
        .iter()
        .filter(|key| !seen.contains(key))
        .cloned()
        .collect();
    if remaining.is_empty() {
        return Ok(KeyedPage::Answered);
    }
    Ok(KeyedPage::Resume(remaining))
}

/// The one row a grouped scalar read has to answer with.
///
/// # Errors
///
/// [`crate::AggregateInstallError::RowCount`] when the read answered
/// anything else. A grouped scalar reads one group's aggregate, so more
/// than one row, no row, or a first page that claims a second all mean
/// the statement was not the one this tier thinks it sent, and guessing
/// which row to install would install an aggregate for the wrong group.
pub fn one_grouped_row<V: PgVersion + 'static, Err>(
    subscription: SubscriptionId,
    page: crate::reexec::RowPage<V>,
) -> Result<Vec<Value<Postgres<V>>>, ReExecError<Err>> {
    if page.more || page.rows.len() != 1 {
        return Err(crate::AggregateInstallError::RowCount {
            subscription,
            rows: page.rows.len(),
        }
        .into());
    }
    Ok(page
        .rows
        .into_iter()
        .next()
        .expect("the row count was just checked"))
}

pub fn decode_grouped_seed_rows<V: PgVersion + 'static>(
    rows: &mut [Vec<Value<Postgres<V>>>],
    kinds: &[ScalarFamily],
) {
    for row in rows {
        for (value, kind) in row.iter_mut().zip(kinds) {
            let raw = core::mem::replace(value, Value::Missing);
            *value = Postgres::<V>::decode_group_value(crate::backend::ValueKind::from(*kind), raw)
                .unwrap_or(Value::Missing);
        }
    }
}

/// Keys already returned across the pages of one keyed batch.
///
/// Membership is a hash lookup over the same encoding
/// [`KeyedQuery`](crate::reexec::maintain::KeyedQuery) dedups with, so the
/// resume computation stays linear in keys and returned rows. `Value`
/// carries floats, so it has neither `Hash` nor `Ord`, and a key that
/// cannot be encoded falls back to a scan of its peers, which is correct
/// and merely slower.
pub struct SeenKeys<V: PgVersion + 'static> {
    encoded: hashbrown::HashSet<Vec<u8>>,
    unencodable: Vec<Vec<Value<Postgres<V>>>>,
}

impl<V: PgVersion + 'static> SeenKeys<V> {
    pub fn new() -> Self {
        Self {
            encoded: hashbrown::HashSet::new(),
            unencodable: Vec::new(),
        }
    }

    /// Distinct keys recorded so far, which is what the progress check needs:
    /// a page of repeated keys leaves this unchanged and so ends the read.
    pub fn distinct(&self) -> usize {
        self.encoded.len() + self.unencodable.len()
    }

    pub fn record(&mut self, key: &[Value<Postgres<V>>]) {
        match crate::backend::encode_value_key(key) {
            Some(encoded) => {
                self.encoded.insert(encoded);
            }
            // Reached only by a carrier whose `Serialize` fails, since the
            // encoder is `postcard`, so the scan is deduplicated on the same
            // rule the set gives for free rather than tested.
            None => {
                if !self.unencodable.iter().any(|held| held == key) {
                    self.unencodable.push(key.to_vec());
                }
            }
        }
    }

    pub fn contains(&self, key: &[Value<Postgres<V>>]) -> bool {
        crate::backend::encode_value_key(key).map_or_else(
            || self.unencodable.iter().any(|held| held == key),
            |encoded| self.encoded.contains(&encoded),
        )
    }
}

/// Turn "these keys were asked about, these rows came back" into one delta per
/// key: present is an upsert, absent is a removal.
///
/// A free function because both engines produce it from the same answer, and a
/// method on the sync engine would drag its [`Connector`] bound into the async
/// one. `columns` is turned into one shared allocation carried by every
/// upsert, and a removal carries a shared empty schema: there is no row to
/// describe.
pub fn deltas_from<I, V, C>(
    subscription_id: SubscriptionId,
    consumer_id: I::ConsumerId,
    checkpoint: Option<&C>,
    keys: &[Vec<Value<Postgres<V>>>],
    present: &[(Vec<Value<Postgres<V>>>, Vec<Value<Postgres<V>>>)],
    columns: Vec<String>,
) -> Vec<RowDelta<I, V, C>>
where
    I: IdTypes,
    V: PgVersion + 'static,
    C: crate::Checkpoint,
{
    let columns: std::sync::Arc<[String]> = columns.into();
    let removed: std::sync::Arc<[String]> = std::sync::Arc::from(Vec::new());
    let mut deltas = Vec::with_capacity(keys.len());
    // Which keys came back, by encoded form. `Value` carries floats so it has
    // neither `Hash` nor `Ord`, and scanning the returned rows once per key
    // asked about is the product of the two counts.
    let mut returned: hashbrown::HashSet<Vec<u8>> = hashbrown::HashSet::new();
    for (key, row) in present {
        if let Some(encoded) = crate::backend::encode_value_key(key) {
            returned.insert(encoded);
        }
        deltas.push(RowDelta {
            subscription_id,
            consumer_id,
            key: key.clone(),
            columns: std::sync::Arc::clone(&columns),
            row: Some(row.clone()),
            checkpoint: checkpoint.cloned(),
        });
    }
    for key in keys {
        // A key that could not be encoded falls back to the scan, which is
        // correct and merely slower, rather than being reported as removed.
        let came_back = crate::backend::encode_value_key(key).map_or_else(
            || present.iter().any(|(k, _)| k == key),
            |encoded| returned.contains(&encoded),
        );
        if !came_back {
            deltas.push(RowDelta {
                subscription_id,
                consumer_id,
                key: key.clone(),
                columns: std::sync::Arc::clone(&removed),
                row: None,
                checkpoint: checkpoint.cloned(),
            });
        }
    }
    deltas
}

#[cfg(test)]
mod tests {
    use crate::backend::{Pg18, Postgres, ScalarFamily, Value};
    use crate::reexec::{AutoResolvingEngine, Connector, ReadQuery, RowPage, Snapshot, SyncMode};
    use crate::testing::TestEvent;
    use crate::{DefaultIds, NoCheckpoint, SubscriptionEngine, SubscriptionRequest};

    struct Pages {
        pages: std::cell::RefCell<std::collections::VecDeque<RowPage<Pg18>>>,
        queries: std::cell::RefCell<Vec<String>>,
    }

    impl Connector for Pages {
        type AuthContext = ();
        type Error = std::convert::Infallible;
        type Checkpoint = NoCheckpoint;
        type Version = Pg18;

        fn failure_class(&self, _error: &Self::Error) -> crate::reexec::FailureClass {
            crate::reexec::FailureClass::Permanent
        }

        fn execute_scalar(
            &self,
            _: &ReadQuery<'_, Pg18>,
            _: ScalarFamily,
            _authorization: &(),
        ) -> Result<(Value<Postgres>, Option<std::convert::Infallible>), Self::Error> {
            panic!("a keyed subscription does not read a scalar")
        }

        fn read_page(
            &self,
            query: &ReadQuery<'_, Pg18>,
            _: usize,
            _authorization: &(),
        ) -> Result<Snapshot<RowPage<Pg18>, NoCheckpoint>, Self::Error> {
            self.queries.borrow_mut().push(query.sql().to_owned());
            Ok(Snapshot {
                value: self.pages.borrow_mut().pop_front().expect("a staged page"),
                fence: None,
            })
        }
    }

    fn page(identifiers: &[i64], more: bool) -> RowPage<Pg18> {
        RowPage {
            columns: vec!["id".into(), "status".into()],
            rows: identifiers
                .iter()
                .map(|identifier| vec![Value::Int(*identifier), Value::String("paid".into())])
                .collect(),
            more,
        }
    }

    #[test]
    fn seen_keys_accumulate_across_pages() {
        for ending in [page(&[3], false), page(&[], true), page(&[2], true)] {
            let database =
                crate::testdb::database("CREATE TABLE orders (id INT PRIMARY KEY, status TEXT);");
            let table =
                crate::catalog_helpers::table_id::<Postgres>(&database, "orders").expect("orders");
            let inner = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(database);
            let connector = Pages {
                pages: std::cell::RefCell::new([page(&[1], true), page(&[2], true), ending].into()),
                queries: std::cell::RefCell::new(Vec::new()),
            };
            let mut engine = AutoResolvingEngine::new(inner, SyncMode(connector));
            let registered = engine
                .register(
                    SubscriptionRequest::new(
                        1u64,
                        "SELECT * FROM orders WHERE lower(status) = 'paid'",
                    ),
                    (),
                )
                .expect("register");
            for identifier in [1, 2, 3] {
                engine
                    .apply_leaving_reads_queued(
                        &TestEvent::insert(
                            table,
                            vec![Value::Int(identifier), Value::String("paid".into())],
                        )
                        .with_pk_columns([0u16]),
                    )
                    .expect("dispatch");
            }
            let delivered = engine.resolve_collect().expect("resolve");
            assert!(delivered
                .row_deltas
                .iter()
                .all(|delta| delta.subscription_id == registered.subscription_id));
            for identifier in [1, 2] {
                assert!(delivered
                    .row_deltas
                    .iter()
                    .any(|delta| delta.key == [Value::Int(identifier)] && delta.row.is_some()));
            }
            let queries = engine.connector().queries.borrow();
            assert_eq!(queries.len(), 3);
            assert!(queries[0].contains("IN (1, 2, 3)"));
            assert!(queries[1].contains("IN (2, 3)"));
            assert!(queries[2].contains("IN (3)"));
            assert_eq!(engine.pending_read_count(), 0);
        }
    }

    #[test]
    fn a_row_missing_a_key_column_is_refused() {
        let database = crate::testdb::database(
            "CREATE TABLE orders (id INT, tenant INT, status TEXT, PRIMARY KEY(id, tenant));",
        );
        let table =
            crate::catalog_helpers::table_id::<Postgres>(&database, "orders").expect("orders");
        let inner = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(database);
        let connector = Pages {
            pages: std::cell::RefCell::new(
                [RowPage {
                    columns: vec!["id".into(), "tenant".into(), "status".into()],
                    rows: vec![vec![Value::Int(1)]],
                    more: false,
                }]
                .into(),
            ),
            queries: std::cell::RefCell::new(Vec::new()),
        };
        let mut engine = AutoResolvingEngine::new(inner, SyncMode(connector));
        let registered = engine
            .register(
                SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE lower(status) = 'paid'"),
                (),
            )
            .expect("register");
        engine
            .apply_leaving_reads_queued(
                &TestEvent::insert(
                    table,
                    vec![Value::Int(1), Value::Int(2), Value::String("paid".into())],
                )
                .with_pk_columns([0u16, 1]),
            )
            .expect("dispatch");
        let refused = engine.resolve_collect().expect_err("missing key refused");
        assert!(
            matches!(refused, crate::reexec::ReExecError::KeyedRowShape {
            subscription, position: 1
        } if subscription == registered.subscription_id)
        );
        assert_eq!(engine.pending_read_count(), 0);
        assert!(engine
            .resolve_collect()
            .expect("no retry")
            .row_deltas
            .is_empty());
        assert_eq!(engine.connector().queries.borrow().len(), 1);
    }
}
