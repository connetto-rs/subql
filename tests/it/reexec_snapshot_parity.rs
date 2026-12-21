//! Stream-served filters require no snapshot read in either resolver mode.
#![allow(clippy::unwrap_used)]

use std::future::Future;
use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::reexec::{
    AsyncConnector, AsyncMode, AutoResolvingEngine, Connector, ReadQuery, RowPage, Snapshot,
    SyncMode,
};
use subql::testing::TestEvent;
use subql::{DefaultIds, NoCheckpoint, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, amount INT)";
/// Served in process by the stream, so it registers as a
/// `StreamServedFilter` and holds its query for a report.
const SERVED: &str = "SELECT * FROM t WHERE amount > 10";

/// Every read this connector is asked for is a failure, which is the
/// point: a snapshot that reaches the database for a stream-served
/// filter is the defect, and the failure is how the test sees it.
#[derive(Debug, thiserror::Error)]
enum RefusingError {
    #[error("a stream-served filter must not be primed by a read")]
    ReadIssued,
}

struct Refusing;

#[allow(clippy::manual_async_fn)]
impl AsyncConnector for Refusing {
    type AuthContext = ();
    type Error = RefusingError;
    type Checkpoint = NoCheckpoint;
    type Version = Pg18;

    fn failure_class(&self, _error: &Self::Error) -> subql::reexec::FailureClass {
        subql::reexec::FailureClass::Transient
    }

    fn execute_scalar(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _kind: ScalarFamily,
        _auth: &(),
    ) -> impl Future<
        Output = Result<
            (
                Value<Postgres>,
                Option<<NoCheckpoint as subql::Checkpoint>::Fence>,
            ),
            RefusingError,
        >,
    > + Send {
        async move { Err(RefusingError::ReadIssued) }
    }

    fn read_page(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _max_bytes: usize,
        _auth: &(),
    ) -> impl Future<Output = Result<Snapshot<RowPage<Pg18>, NoCheckpoint>, RefusingError>> + Send
    {
        async move { Err(RefusingError::ReadIssued) }
    }
}

fn inner() -> SubscriptionEngine<TestEvent<Pg18>, DefaultIds> {
    let database = crate::common::catalog(DDL);
    SubscriptionEngine::new(database)
}

/// And so does the async engine, which is what drifted.
#[test]
fn async_snapshot_of_a_stream_served_filter_reads_nothing() {
    {
        let mut engine: AutoResolvingEngine<TestEvent<Pg18>, DefaultIds, AsyncMode<Refusing>> =
            AutoResolvingEngine::new(inner(), AsyncMode::new(Refusing));
        let registered = engine
            .register(
                SubscriptionRequest::<DefaultIds, Pg18>::new(1u64, SERVED),
                (),
            )
            .expect("the filter registers");
        assert!(registered.not_served_because.is_none());
        let snapshot = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a current-thread runtime builds")
            .block_on(engine.snapshot(registered.subscription_id))
            .expect("a stream-served filter needs no read, so nothing can fail");
        assert!(
            snapshot.is_none(),
            "the same answer as its twin, which is the whole point of this file"
        );
    }

    {
        let mut engine: AutoResolvingEngine<TestEvent<Pg18>, DefaultIds, SyncMode<Refusing>> =
            AutoResolvingEngine::new(inner(), SyncMode(Refusing));
        let registered = engine
            .register(
                SubscriptionRequest::<DefaultIds, Pg18>::new(1u64, SERVED),
                (),
            )
            .expect("the filter registers");
        assert!(
            registered.not_served_because.is_none(),
            "this filter is served in process, and it was refused: {:?}",
            registered.not_served_because
        );
        let snapshot = engine
            .snapshot(registered.subscription_id)
            .expect("a stream-served filter needs no read, so nothing can fail");
        assert!(
            snapshot.is_none(),
            "there is nothing to prime, so there is nothing to report"
        );
    }
}

impl Connector for Refusing {
    type AuthContext = ();
    type Error = RefusingError;
    type Checkpoint = NoCheckpoint;
    type Version = Pg18;

    fn failure_class(&self, _error: &Self::Error) -> subql::reexec::FailureClass {
        subql::reexec::FailureClass::Transient
    }

    fn execute_scalar(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _kind: ScalarFamily,
        _auth: &(),
    ) -> Result<
        (
            Value<Postgres>,
            Option<<NoCheckpoint as subql::Checkpoint>::Fence>,
        ),
        RefusingError,
    > {
        Err(RefusingError::ReadIssued)
    }

    fn read_page(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _max_bytes: usize,
        _auth: &(),
    ) -> Result<Snapshot<RowPage<Pg18>, NoCheckpoint>, RefusingError> {
        Err(RefusingError::ReadIssued)
    }
}
