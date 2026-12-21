//! The mock async connector and engine builder every topic below drives.

use super::*;
use crate::backend::{Pg18, Postgres};

/// `parking_lot::Mutex`-backed mock so the futures are `Send`.
pub(super) struct MockAsyncConnector {
    pub(super) values: Mutex<Vec<Value<Postgres>>>,
    pub(super) scalar_failures: Mutex<Vec<Option<MockError>>>,
    pub(super) page_failures: Mutex<Vec<Option<MockError>>>,
    pub(super) cursor_failure: Mutex<Option<MockError>>,
    pub(super) suspend_scalar: bool,
    pub(super) active_reads: std::sync::atomic::AtomicUsize,
    pub(super) peak_reads: std::sync::atomic::AtomicUsize,
    pub(super) call_count: Mutex<usize>,
    pub(super) scalar_queries: Mutex<Vec<crate::reexec::ReadQuery<'static, Pg18>>>,
    pub(super) page_queries: Mutex<Vec<crate::reexec::ReadQuery<'static, Pg18>>>,
    pub(super) cursor_queries: Mutex<Vec<crate::reexec::ReadQuery<'static, Pg18>>>,
    /// When set, the next scalar read suspends once before answering, so
    /// a test can drop a resolve future mid-read.
    pub(super) pend_next_read: Mutex<bool>,
    /// Pages a whole re-read serves, front first. Empty means the mock
    /// holds no cursors and `open_cursor` refuses.
    pub(super) cursor_pages: Mutex<Vec<crate::reexec::RowPage<Pg18>>>,
    /// Pages `read_page` serves, popped from the back like `values`.
    /// Empty keeps the historic refusal, which the scalar tests rely on.
    pub(super) pages: Mutex<Vec<crate::reexec::RowPage<Pg18>>>,
    /// Fetch index that suspends once before serving, so a test can drop
    /// a resolve future between pages.
    pub(super) pend_fetch_at: Mutex<Option<usize>>,
    /// Fetches served so far.
    pub(super) fetch_count: Mutex<usize>,
    /// Interleaving log shared with the test's sink.
    pub(super) log: Arc<Mutex<Vec<&'static str>>>,
}

impl MockAsyncConnector {
    pub(super) fn new(values: Vec<Value<Postgres>>) -> Self {
        Self {
            values: Mutex::new(values),
            scalar_failures: Mutex::new(Vec::new()),
            page_failures: Mutex::new(Vec::new()),
            cursor_failure: Mutex::new(None),
            suspend_scalar: false,
            active_reads: std::sync::atomic::AtomicUsize::new(0),
            peak_reads: std::sync::atomic::AtomicUsize::new(0),
            call_count: Mutex::new(0),
            scalar_queries: Mutex::new(Vec::new()),
            page_queries: Mutex::new(Vec::new()),
            cursor_queries: Mutex::new(Vec::new()),
            pend_next_read: Mutex::new(false),
            cursor_pages: Mutex::new(Vec::new()),
            pages: Mutex::new(Vec::new()),
            pend_fetch_at: Mutex::new(None),
            fetch_count: Mutex::new(0),
            log: Arc::new(Mutex::new(Vec::new())),
        }
    }
    pub(super) fn call_count(&self) -> usize {
        *self.call_count.lock()
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum MockError {
    #[error("{0}")]
    Unstaged(&'static str),
    #[error("permanent read failure")]
    Permanent,
}

// The `+ Send` bound on the returned futures is the whole point of
// the trait shape. `async fn in trait` cannot express it directly.
#[allow(clippy::manual_async_fn)]
impl AsyncConnector for MockAsyncConnector {
    type AuthContext = ();
    type Error = MockError;
    type Checkpoint = NoCheckpoint;
    type Version = Pg18;

    fn failure_class(&self, error: &Self::Error) -> super::super::super::FailureClass {
        match error {
            MockError::Unstaged(_) => super::super::super::FailureClass::Transient,
            MockError::Permanent => super::super::super::FailureClass::Permanent,
        }
    }

    fn execute_scalar(
        &self,
        query: &crate::reexec::ReadQuery<'_, Pg18>,
        _kind: ScalarFamily,
        _auth: &(),
    ) -> impl Future<
        Output = Result<
            (
                Value<Postgres>,
                Option<<Self::Checkpoint as crate::Checkpoint>::Fence>,
            ),
            Self::Error,
        >,
    > + Send {
        async move {
            if self.suspend_scalar {
                let active = self
                    .active_reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1;
                self.peak_reads
                    .fetch_max(active, std::sync::atomic::Ordering::Relaxed);
                YieldOnce(false).await;
                self.active_reads
                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
            if core::mem::take(&mut *self.pend_next_read.lock()) {
                YieldOnce(false).await;
            }
            *self.call_count.lock() += 1;
            self.scalar_queries.lock().push(query.clone().into_owned());
            let failure = self.scalar_failures.lock().pop();
            if let Some(Some(error)) = failure {
                return Err(error);
            }
            let value = self
                .values
                .lock()
                .pop()
                .ok_or(MockError::Unstaged("queue empty"))?;
            Ok((value, None))
        }
    }

    fn read_page(
        &self,
        query: &crate::reexec::ReadQuery<'_, Pg18>,
        _max_bytes: usize,
        _auth: &(),
    ) -> impl Future<
        Output = Result<Snapshot<crate::reexec::RowPage<Pg18>, Self::Checkpoint>, Self::Error>,
    > + Send {
        async move {
            self.page_queries.lock().push(query.clone().into_owned());
            let failure = self.page_failures.lock().pop();
            YieldOnce(false).await;
            if let Some(Some(error)) = failure {
                return Err(error);
            }
            let popped = self.pages.lock().pop();
            let Some(page) = popped else {
                return Err(MockError::Unstaged(
                    "read_page is not exercised by the scalar tests",
                ));
            };
            Ok(Snapshot {
                value: page,
                fence: None,
            })
        }
    }

    fn open_cursor(
        &self,
        query: &crate::reexec::ReadQuery<'_, Pg18>,
        _auth: &(),
    ) -> impl Future<Output = Result<crate::reexec::CursorId, crate::reexec::CursorError<Self::Error>>>
           + Send {
        self.cursor_queries.lock().push(query.clone().into_owned());
        let failure = self.cursor_failure.lock().take();
        if let Some(error) = failure {
            return std::future::ready(Err(crate::reexec::CursorError::Connector(error)));
        }
        if self.cursor_pages.lock().is_empty() {
            return core::future::ready(Err(crate::reexec::CursorError::Unsupported));
        }
        self.log.lock().push("open");
        core::future::ready(Ok(crate::reexec::CursorId(1)))
    }

    fn fetch_cursor(
        &self,
        _cursor: crate::reexec::CursorId,
        _max_bytes: usize,
    ) -> impl Future<
        Output = Result<
            Snapshot<crate::reexec::RowPage<Pg18>, Self::Checkpoint>,
            crate::reexec::CursorError<Self::Error>,
        >,
    > + Send {
        async move {
            let index = {
                let mut count = self.fetch_count.lock();
                let index = *count;
                *count += 1;
                index
            };
            if *self.pend_fetch_at.lock() == Some(index) {
                YieldOnce(false).await;
            }
            self.log.lock().push("fetch");
            let page = self.cursor_pages.lock().remove(0);
            Ok(Snapshot {
                value: page,
                fence: None,
            })
        }
    }

    fn close_cursor(
        &self,
        _cursor: crate::reexec::CursorId,
    ) -> impl Future<Output = Result<(), crate::reexec::CursorError<Self::Error>>> + Send {
        self.log.lock().push("close");
        core::future::ready(Ok(()))
    }
}

pub(super) fn engine_with_values(
    values: Vec<Value<Postgres>>,
) -> (
    AutoResolvingEngine<TestEvent<Pg18>, DefaultIds, AsyncMode<MockAsyncConnector>>,
    TableId,
) {
    let database = catalog();
    let orders_id = crate::catalog_helpers::table_id::<Postgres>(&database, "orders")
        .expect("orders table exists");
    let inner = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(database);
    (
        AutoResolvingEngine::new(inner, AsyncMode::new(MockAsyncConnector::new(values))),
        orders_id,
    )
}
