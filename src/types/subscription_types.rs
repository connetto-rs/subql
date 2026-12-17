//! Subscription request, registration, and install types.

use super::domain_id_types::{ColumnId, TableId};
use super::generic_id_types::{IdTypes, SubscriptionId, SubscriptionScope};
use crate::backend::{Pg18, PgVersion, Postgres};
use crate::backend::{ScalarFamily, Value, ValueKind, ValueKindOf};
use crate::checkpoint::{Checkpoint, NoCheckpoint};
use alloc::string::String;
use alloc::vec::Vec;

/// Serde for [`SubscriptionRequest::request`], since `rlsish` derives none.
mod stated_request {
    use alloc::collections::BTreeMap;
    use alloc::string::String;

    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(remote = "rlsish::Request")]
    struct Request {
        role: String,
        settings: BTreeMap<String, String>,
    }

    struct Borrowed<'a>(&'a rlsish::Request);

    impl serde::Serialize for Borrowed<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            Request::serialize(self.0, serializer)
        }
    }

    #[derive(serde::Deserialize)]
    struct Owned(#[serde(with = "Request")] rlsish::Request);

    #[expect(
        clippy::ref_option,
        reason = "serde's `with` hands the field over by reference"
    )]
    pub fn serialize<S: serde::Serializer>(
        request: &Option<rlsish::Request>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serde::Serialize::serialize(&request.as_ref().map(Borrowed), serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<rlsish::Request>, D::Error> {
        let owned: Option<Owned> = serde::Deserialize::deserialize(deserializer)?;
        Ok(owned.map(|Owned(request)| request))
    }
}

/// Subscription request provided by caller
///
/// `Eq` is not derived: `binds` holds [`crate::backend::Value<Postgres<V>>`]s,
/// which may carry `f64` and are only `PartialEq`.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(bound = "")]
pub struct SubscriptionRequest<I: IdTypes, V: PgVersion + 'static = Pg18> {
    /// Consumer who owns this subscription.
    pub(crate) consumer_id: I::ConsumerId,
    /// Lifetime scope: durable or session-bound.
    pub(crate) scope: SubscriptionScope<I>,
    /// SQL SELECT statement with WHERE clause.
    pub(crate) sql: String,
    /// Timestamp for conflict resolution in merge (milliseconds since Unix epoch).
    pub(crate) updated_at_unix_ms: u64,
    /// Resolved bind values for `$N` / `?` placeholders in `sql`, in
    /// placeholder order. Empty for plain literal SQL (the default);
    /// populated by the typed diesel API, which renders parameterised
    /// SQL plus these values.
    ///
    /// Binds use the observed PostgreSQL version.
    pub(crate) binds: alloc::vec::Vec<Value<Postgres<V>>>,
    /// The one value a term naming the caller's identity admits.
    ///
    /// Required by a filter carrying one, written
    /// `owner = current_setting('app.user_id')` or
    /// `user_id = current_setting('app.user_id')` inside a membership subquery,
    /// and resolved per connection by Postgres. SubQL has neither a connection
    /// nor a session, so the subscription states it. One value rather than a
    /// set, because that SQL reads one session value, and admitting a union
    /// would deliver rows the registered query does not return.
    ///
    /// Trusting it is safe because visibility gates every delivery afterwards:
    /// a subscription claiming another identity receives nothing it is not
    /// permitted to see, it only fails to receive its own rows.
    pub(crate) subscriber: Option<Value<Postgres<V>>>,
    /// The subjects a term naming the caller's set admits.
    ///
    /// A caller is a set. A login, a capability key, or several at once, and a
    /// filter written `= ANY(string_to_array(current_setting('app.subjects'),
    /// ','))` reads the whole set out of its own session setting, whether it
    /// compares a column of the subscribed table or the subject column of a
    /// membership table. A changed membership row naming any of them moves
    /// what the filter admits.
    ///
    /// An empty set admits no rows.
    pub(crate) subjects: alloc::vec::Vec<Value<Postgres<V>>>,
    /// The role and session settings this subscriber reads as, which settle
    /// the subscribed table's read rule and the read rules of a membership
    /// table a term reads through.
    #[serde(with = "stated_request")]
    pub(crate) request: Option<rlsish::Request>,
    /// The value rows this caller's subjects currently match, grouped by the
    /// columns each membership subquery compares, each row carrying the subject
    /// that grants it.
    ///
    /// Read them from the membership table, which
    /// [`SubscriptionEngine::describe_terms`](crate::SubscriptionEngine::describe_terms)
    /// hands over as a runnable query. Not from the snapshot rows: a value whose
    /// rows do not exist yet is in no snapshot, and no later membership event
    /// supplies it, because the membership never changed, so every row inserted
    /// under that value afterwards is silently never delivered.
    ///
    /// Grouped by column names because a filter may name several subqueries and
    /// the compared columns are the names both sides share. The list is taken on
    /// trust, and only a membership row naming the same values ever moves it, so
    /// it bounds this subscriber's own results and nobody else's. Neither
    /// direction self-corrects: a missing row admits nobody until a membership
    /// row adds it, and a row the subscriber does not match keeps admitting rows
    /// to it, with no row to withdraw values whose membership never existed.
    pub(crate) term_values: StatedTermValues<V>,
    /// Columns whose UPDATE a column subset reports although no projected cell moved.
    pub(crate) tracked_columns: alloc::vec::Vec<String>,
}

impl<I: IdTypes, V: PgVersion + 'static> Clone for SubscriptionRequest<I, V> {
    fn clone(&self) -> Self {
        Self {
            consumer_id: self.consumer_id,
            scope: self.scope,
            sql: self.sql.clone(),
            updated_at_unix_ms: self.updated_at_unix_ms,
            binds: self.binds.clone(),
            subscriber: self.subscriber.clone(),
            subjects: self.subjects.clone(),
            request: self.request.clone(),
            term_values: self.term_values.clone(),
            tracked_columns: self.tracked_columns.clone(),
        }
    }
}

/// Value rows stated per membership term: the compared column names, then the
/// rows, each one the subject granting it and the values following the names'
/// order.
pub type StatedTermValues<V> =
    alloc::vec::Vec<(alloc::vec::Vec<String>, alloc::vec::Vec<StatedTermRow<V>>)>;

/// A subject and its stated membership values.
pub type StatedTermRow<V> = (Value<Postgres<V>>, alloc::vec::Vec<Value<Postgres<V>>>);

impl<I: IdTypes, V: PgVersion + 'static> SubscriptionRequest<I, V> {
    /// Create a new subscription request with default scope (`Durable`)
    /// and timestamp (`0`).
    pub fn new(consumer_id: I::ConsumerId, sql: impl Into<String>) -> Self {
        Self {
            consumer_id,
            scope: SubscriptionScope::Durable,
            sql: sql.into(),
            updated_at_unix_ms: 0,
            binds: alloc::vec::Vec::new(),
            subscriber: None,
            subjects: alloc::vec::Vec::new(),
            request: None,
            term_values: alloc::vec::Vec::new(),
            tracked_columns: alloc::vec::Vec::new(),
        }
    }

    /// Set the subscription scope (default: [`SubscriptionScope::Durable`]).
    #[must_use]
    pub const fn scope(mut self, scope: SubscriptionScope<I>) -> Self {
        self.scope = scope;
        self
    }

    /// Set the conflict-resolution timestamp in milliseconds since Unix
    /// epoch (default: `0`).
    #[must_use]
    pub const fn updated_at_unix_ms(mut self, ts: u64) -> Self {
        self.updated_at_unix_ms = ts;
        self
    }

    /// Attach resolved bind values for `$N` / `?` placeholders in the
    /// SQL, in placeholder order (default: none). Used by the typed
    /// diesel API.
    #[must_use]
    pub fn binds(mut self, binds: alloc::vec::Vec<Value<Postgres<V>>>) -> Self {
        self.binds = binds;
        self
    }

    /// State the one value this subscription's identity terms admit (default:
    /// none).
    ///
    /// A filter naming the caller's identity is refused without it, since that
    /// comparison admits exactly this value and nothing else. Build it at the
    /// kind [`describe_terms`](crate::SubscriptionEngine::describe_terms)
    /// names: the compared column's kind is in the catalog, so a value of
    /// another kind is refused at registration rather than serving the
    /// subscription dead.
    ///
    /// A filter naming the caller's set reads [`subjects`](Self::subjects)
    /// instead. Which one a term reads is what
    /// [`TermCaller`](crate::term::TermCaller) says on its description. The
    /// two are separate because the database holds them separately, one
    /// session value for the caller and the subject set beside it, and a
    /// caller whose identity is also a subject states it in both.
    #[must_use]
    pub fn subscriber(mut self, subscriber: Value<Postgres<V>>) -> Self {
        self.subscriber = Some(subscriber);
        self
    }

    /// State the subjects this subscription's set terms admit (default: none).
    ///
    /// A caller is a set: an identity, the capability keys it holds, or both,
    /// and a row naming any of them reaches it. A filter naming the caller's
    /// set is refused with none, since nothing would ever move what it admits.
    ///
    /// Build every member at the kind
    /// [`describe_terms`](crate::SubscriptionEngine::describe_terms) names.
    /// The lookup keys a string and a UUID under different variants, so a
    /// member of another kind is refused rather than left matching no row in
    /// silence.
    ///
    /// Adds to what is already stated rather than replacing it.
    #[must_use]
    pub fn subjects(mut self, subjects: impl IntoIterator<Item = Value<Postgres<V>>>) -> Self {
        self.subjects.extend(subjects);
        self
    }

    /// State the role and session settings this subscriber reads as (default:
    /// none).
    ///
    /// The subscribed table's read rule for that role, each clause the
    /// settings settle replaced by its value, is folded into the filter. A
    /// membership subquery is planned for the role, and one reading through a
    /// table with row-level security is refused without it, since nothing says
    /// whom that table's policies narrow.
    ///
    /// State what a connection reading for this subscriber would `SET ROLE` to
    /// and `set_config`. It is taken on trust, as
    /// [`subscriber`](Self::subscriber) is, and visibility gates every delivery
    /// afterwards.
    #[must_use]
    pub fn request(mut self, request: rlsish::Request) -> Self {
        self.request = Some(request);
        self
    }

    /// State the value rows this caller's subjects currently match for
    /// `columns`, the columns one of the filter's membership subqueries
    /// compares (default: none for every term).
    ///
    /// Each row is the subject that grants it and the values it grants, one
    /// value per name for the ordinary single-column term and several for a
    /// term whose `EXISTS` pairs span a composite key. That is the shape
    /// [`MembershipTermDescription::seed_sql`](crate::term::MembershipTermDescription::seed_sql)
    /// projects, subject first, because a row two of the caller's subjects
    /// grant has to survive either one of them losing its membership. The
    /// values follow the order of `columns`, which may differ from the filter's
    /// own: the engine matches by name. Each name is the one the database
    /// stores, as [`TermColumnPair::column`](crate::term::TermColumnPair::column)
    /// reports it and diesel's `table!` spells it, so on PostgreSQL a column
    /// declared `ProjectId` is `projectid` and one declared `"ProjectId"` is
    /// `ProjectId`. With a static diesel schema, prefer `term_values_for`
    /// (feature `diesel-typed`), which takes the columns themselves and cannot
    /// misspell a name.
    ///
    /// Both the columns and the read that yields the rows come from
    /// [`SubscriptionEngine::describe_terms`](crate::SubscriptionEngine::describe_terms),
    /// which reads the membership table. Deriving them from the snapshot rows
    /// instead loses every value whose rows do not exist yet, permanently.
    ///
    /// A row the subject does not match is trusted just as readily, and keeps
    /// admitting rows until a membership row naming those values is deleted. A
    /// membership that never existed has none to delete.
    ///
    /// Called once per term. Calling it twice for one term's columns adds to
    /// what those columns already carry rather than replacing it.
    #[must_use]
    pub fn term_values<C: Into<String>>(
        mut self,
        columns: alloc::vec::Vec<C>,
        rows: alloc::vec::Vec<StatedTermRow<V>>,
    ) -> Self {
        self.term_values
            .push((columns.into_iter().map(Into::into).collect(), rows));
        self
    }

    /// Report an UPDATE of any of these columns, named as the database stores them, as a change
    /// of a column subset whose projected cells did not move (default: none).
    ///
    /// ```
    /// use sql_traits::structs::ParserDB;
    /// use sqlparser::dialect::PostgreSqlDialect;
    /// use subql::backend::{Pg18, Postgres, Value};
    /// use subql::testing::TestEvent;
    /// use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};
    ///
    /// let database = ParserDB::parse(&PostgreSqlDialect {},
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, quantity INT, status TEXT);",
    /// )
    /// .expect("the schema parses");
    /// let orders = catalog_helpers::table_id::<Postgres, _>(&database, "orders").expect("orders");
    /// let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
    ///     SubscriptionEngine::new(database);
    /// engine
    ///     .register(
    ///         SubscriptionRequest::new(1u64, "SELECT id, status FROM orders")
    ///             .tracked_columns(["quantity"]),
    ///     )
    ///     .expect("registers");
    ///
    /// let row = |quantity| vec![Value::Int(2), Value::Int(quantity), Value::String("open".into())];
    /// let event = TestEvent::update(orders, row(2), row(0));
    /// assert_eq!(engine.consumers(&event).expect("dispatches").updated(), [1]);
    /// ```
    #[must_use]
    pub fn tracked_columns<C: Into<String>>(
        mut self,
        columns: impl IntoIterator<Item = C>,
    ) -> Self {
        self.tracked_columns
            .extend(columns.into_iter().map(Into::into));
        self
    }

    /// Declare that downstream Rust code executes database reads under this
    /// consumer's database identity.
    ///
    /// Required for row re-reads on a table with row-level security. This is a
    /// compile-time request type, not a runtime flag.
    #[must_use]
    pub const fn database_reads_per_consumer(self) -> PerConsumerDatabaseReads<I, V> {
        PerConsumerDatabaseReads(self)
    }
}

/// Input accepted by [`SubscriptionEngine::register`](crate::SubscriptionEngine::register).
///
/// The associated constant states whether downstream Rust code executes every
/// database read under the individual consumer's database identity.
pub trait RegistrationRequest<I: IdTypes, V: PgVersion + 'static> {
    /// `true` only when database reads are isolated per consumer.
    const DATABASE_READS_PER_CONSUMER: bool;

    /// Recover the SQL request consumed by registration.
    fn into_request(self) -> SubscriptionRequest<I, V>;
}

impl<I: IdTypes, V: PgVersion + 'static> RegistrationRequest<I, V> for SubscriptionRequest<I, V> {
    const DATABASE_READS_PER_CONSUMER: bool = false;

    fn into_request(self) -> Self {
        self
    }
}

/// A subscription request whose database reads are isolated per consumer.
#[derive(Clone, Debug, PartialEq)]
pub struct PerConsumerDatabaseReads<I: IdTypes, V: PgVersion + 'static = Pg18>(
    SubscriptionRequest<I, V>,
);

impl<I: IdTypes, V: PgVersion + 'static> RegistrationRequest<I, V>
    for PerConsumerDatabaseReads<I, V>
{
    const DATABASE_READS_PER_CONSUMER: bool = true;

    fn into_request(self) -> SubscriptionRequest<I, V> {
        self.0
    }
}

/// Eviction policy applied when the registry cap is hit.
///
/// Default is `Reject`: registrations past the cap fail with
/// [`crate::RegisterError::RegistryFull`]. Other variants make room for
/// the incoming subscription by removing an existing one and surface the
/// evicted [`SubscriptionId`]s in [`Registered::evicted`].
///
/// For closure-based policies that pick the victim per-call (e.g. fair
/// share across tenants, custom heuristics that read live activity
/// counters), use
/// [`SubscriptionEngine::with_custom_eviction`](crate::SubscriptionEngine::with_custom_eviction)
/// instead of this enum.
///
/// ```
///
/// use sql_traits::structs::ParserDB;
/// use sqlparser::dialect::PostgreSqlDialect;
/// use subql::backend::{Pg18, Postgres, Value};
/// use subql::testing::TestEvent;
/// use subql::{DefaultIds, EvictionPolicy, SubscriptionEngine, SubscriptionRequest};
///
/// let database = ParserDB::parse(&PostgreSqlDialect {},
///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
/// )?;
///
/// let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
///     SubscriptionEngine::new(database)
///         .with_max_subscriptions(1, EvictionPolicy::EvictOldest);
///
/// let first = engine.register(SubscriptionRequest::new(
///     1u64,
///     "SELECT * FROM orders WHERE amount > 1",
/// ))?;
/// let second = engine.register(SubscriptionRequest::new(
///     2u64,
///     "SELECT * FROM orders WHERE amount > 2",
/// ))?;
///
/// // The cap was already at 1 when `second` was registered, so the
/// // oldest subscription got evicted to make room.
/// assert_eq!(second.evicted, vec![first.subscription_id]);
/// assert_eq!(engine.subscription_count(), 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum EvictionPolicy {
    /// Hard cap: reject the registration when the registry is full.
    ///
    /// ```
    ///
    /// use sql_traits::structs::ParserDB;
    /// use sqlparser::dialect::PostgreSqlDialect;
    /// use subql::backend::{Pg18, Postgres, Value};
    /// use subql::testing::TestEvent;
    /// use subql::{
    ///     DefaultIds, EvictionPolicy, RegisterError, SubscriptionEngine,
    ///     SubscriptionRequest,
    /// };
    ///
    /// let database = ParserDB::parse(&PostgreSqlDialect {},
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
    /// )?;
    /// let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
    ///     SubscriptionEngine::new(database)
    ///         .with_max_subscriptions(1, EvictionPolicy::Reject);
    ///
    /// engine.register(SubscriptionRequest::new(
    ///     1u64,
    ///     "SELECT * FROM orders WHERE amount > 1",
    /// ))?;
    ///
    /// match engine.register(SubscriptionRequest::new(
    ///     2u64,
    ///     "SELECT * FROM orders WHERE amount > 2",
    /// )) {
    ///     Err(RegisterError::RegistryFull { cap }) => assert_eq!(cap, 1),
    ///     other => panic!("expected RegistryFull, got {other:?}"),
    /// }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[default]
    Reject,
    /// Evict the oldest subscription (lowest `SubscriptionId`) and proceed.
    /// Reports the evicted id via [`Registered::evicted`].
    ///
    /// See the [enum-level doctest](EvictionPolicy) for a runnable
    /// example.
    EvictOldest,
    /// Evict the subscription with the oldest `last_dispatch_at`.
    /// Subscriptions never matched by an event are considered "least
    /// active" (their `last_dispatch_at` is `None`, treated as -infinity)
    /// and are evicted first. Ties resolve by oldest `SubscriptionId`.
    ///
    /// Requires activity stamping: configuring this policy makes
    /// [`SubscriptionEngine::consumers`](crate::SubscriptionEngine::consumers)
    /// record the subscriptions that contributed to each match.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use sql_traits::structs::ParserDB;
    /// use sqlparser::dialect::PostgreSqlDialect;
    /// use subql::backend::{Pg18, Postgres, Value};
    /// use subql::testing::TestEvent;
    /// use subql::{
    ///     catalog_helpers, ClockHandle, DefaultIds, EvictionPolicy, ManualClock,
    ///     SubscriptionEngine, SubscriptionRequest,
    /// };
    ///
    /// let database = ParserDB::parse(&PostgreSqlDialect {},
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
    /// )?;
    /// let orders_id = catalog_helpers::table_id::<Postgres, _>(&database, "orders").unwrap();
    /// let clock = Arc::new(ManualClock::new(0));
    /// let handle: ClockHandle = clock.clone();
    ///
    /// let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
    ///     SubscriptionEngine::new(database)
    ///         .with_max_subscriptions(2, EvictionPolicy::EvictLeastActive)
    ///         .with_activity_clock(handle);
    ///
    /// let make_event = |id: i64, amount: i64| -> TestEvent<Pg18> {
    ///     TestEvent::<Pg18>::insert(
    ///         orders_id,
    ///         vec![Value::Int(id), Value::Int(amount)],
    ///     )
    ///     .with_pk_columns([0u16])
    /// };
    ///
    /// // Register and stamp `first` early. Predicate matches amount = 5.
    /// let first = engine.register(SubscriptionRequest::new(
    ///     1u64,
    ///     "SELECT * FROM orders WHERE amount = 5",
    /// ))?;
    /// clock.advance(Duration::from_micros(10));
    /// engine.consumers(&make_event(1, 5))?;
    ///
    /// // Register `second` and stamp it later. Predicate matches amount = 10
    /// // exclusively, so `first` is not re-stamped.
    /// let _second = engine.register(SubscriptionRequest::new(
    ///     2u64,
    ///     "SELECT * FROM orders WHERE amount = 10",
    /// ))?;
    /// clock.advance(Duration::from_micros(20));
    /// engine.consumers(&make_event(2, 10))?;
    ///
    /// // Third registration hits the cap. `first` was stamped at t=10
    /// // and `_second` at t=30. `first` is the least active and is
    /// // evicted to make room.
    /// let third = engine.register(SubscriptionRequest::new(
    ///     3u64,
    ///     "SELECT * FROM orders WHERE amount = 999",
    /// ))?;
    /// assert_eq!(third.evicted, vec![first.subscription_id]);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    EvictLeastActive,
    /// Evict the subscription with the lowest `dispatch_count` (the
    /// "coldest" subscription, with the fewest matches over its
    /// lifetime). Ties resolve by oldest `SubscriptionId`.
    ///
    /// Requires activity stamping (see [`EvictLeastActive`](Self::EvictLeastActive)).
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use sql_traits::structs::ParserDB;
    /// use sqlparser::dialect::PostgreSqlDialect;
    /// use subql::backend::{Pg18, Postgres, Value};
    /// use subql::testing::TestEvent;
    /// use subql::{
    ///     catalog_helpers, DefaultIds, EvictionPolicy,
    ///     SubscriptionEngine, SubscriptionRequest,
    /// };
    ///
    /// let database = ParserDB::parse(&PostgreSqlDialect {},
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
    /// )?;
    /// let orders_id = catalog_helpers::table_id::<Postgres, _>(&database, "orders").unwrap();
    ///
    /// let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
    ///     SubscriptionEngine::new(database)
    ///         .with_max_subscriptions(2, EvictionPolicy::EvictColdest);
    ///
    /// let _hot = engine.register(SubscriptionRequest::new(
    ///     1u64,
    ///     "SELECT * FROM orders WHERE amount = 5",
    /// ))?;
    /// let cold = engine.register(SubscriptionRequest::new(
    ///     2u64,
    ///     "SELECT * FROM orders WHERE amount = 9999",
    /// ))?;
    /// for i in 0..3 {
    ///     let event = TestEvent::<Pg18>::insert(
    ///         orders_id,
    ///         vec![Value::Int(i), Value::Int(5)],
    ///     )
    ///     .with_pk_columns([0u16]);
    ///     engine.consumers(&event)?;
    /// }
    /// let third = engine.register(SubscriptionRequest::new(
    ///     3u64,
    ///     "SELECT * FROM orders WHERE amount = 7",
    /// ))?;
    /// assert_eq!(third.evicted, vec![cold.subscription_id]);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    EvictColdest,
    /// Prefer evicting session-scoped subscriptions before durable ones.
    /// Among session subscriptions, the oldest `SubscriptionId` is
    /// evicted first. If no session subscriptions exist, falls back to
    /// [`EvictOldest`](Self::EvictOldest).
    ///
    /// ```
    ///
    /// use sql_traits::structs::ParserDB;
    /// use sqlparser::dialect::PostgreSqlDialect;
    /// use subql::backend::{Pg18, Postgres, Value};
    /// use subql::testing::TestEvent;
    /// use subql::{
    ///     DefaultIds, EvictionPolicy, SubscriptionEngine, SubscriptionRequest,
    ///     SubscriptionScope,
    /// };
    ///
    /// let database = ParserDB::parse(&PostgreSqlDialect {},
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
    /// )?;
    /// let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
    ///     SubscriptionEngine::new(database)
    ///         .with_max_subscriptions(2, EvictionPolicy::EvictBySession);
    ///
    /// let _durable = engine.register(SubscriptionRequest::new(
    ///     1u64,
    ///     "SELECT * FROM orders WHERE amount > 1",
    /// ))?;
    /// let session = engine.register(
    ///     SubscriptionRequest::new(2u64, "SELECT * FROM orders WHERE amount > 2")
    ///         .scope(SubscriptionScope::Session(7_777)),
    /// )?;
    ///
    /// let third = engine.register(SubscriptionRequest::new(
    ///     3u64,
    ///     "SELECT * FROM orders WHERE amount > 3",
    /// ))?;
    /// assert_eq!(third.evicted, vec![session.subscription_id]);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    EvictBySession,
    /// Evict from the consumer currently holding the most live
    /// subscriptions ("the biggest hog"). Among that consumer's
    /// subscriptions, the oldest `SubscriptionId` is evicted first.
    /// Ties between consumers (same count) resolve by lowest consumer id.
    ///
    /// ```
    ///
    /// use sql_traits::structs::ParserDB;
    /// use sqlparser::dialect::PostgreSqlDialect;
    /// use subql::backend::{Pg18, Postgres, Value};
    /// use subql::testing::TestEvent;
    /// use subql::{
    ///     DefaultIds, EvictionPolicy, SubscriptionEngine, SubscriptionRequest,
    /// };
    ///
    /// let database = ParserDB::parse(&PostgreSqlDialect {},
    ///     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
    /// )?;
    /// let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
    ///     SubscriptionEngine::new(database)
    ///         .with_max_subscriptions(3, EvictionPolicy::EvictByConsumer);
    ///
    /// let hog_a = engine.register(SubscriptionRequest::new(
    ///     1u64,
    ///     "SELECT * FROM orders WHERE amount > 1",
    /// ))?;
    /// let _hog_b = engine.register(SubscriptionRequest::new(
    ///     1u64,
    ///     "SELECT * FROM orders WHERE amount > 2",
    /// ))?;
    /// let _other = engine.register(SubscriptionRequest::new(
    ///     2u64,
    ///     "SELECT * FROM orders WHERE amount > 3",
    /// ))?;
    /// let fourth = engine.register(SubscriptionRequest::new(
    ///     3u64,
    ///     "SELECT * FROM orders WHERE amount > 4",
    /// ))?;
    /// // Consumer 1 was the biggest hog (2 subs). The oldest of its
    /// // subscriptions is evicted.
    /// assert_eq!(fourth.evicted, vec![hog_a.subscription_id]);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    EvictByConsumer,
}

/// Snapshot of a single subscription's metadata.
///
/// Surfaced through [`SubscriptionsView`] to the closure passed to
/// [`SubscriptionEngine::with_custom_eviction`](crate::SubscriptionEngine::with_custom_eviction).
/// Activity-aware policies use `last_dispatch_at` / `dispatch_count` to
/// pick a victim. Scope/consumer-aware policies use `scope` / `consumer_id`.
/// Subscriptions never matched by an event have `last_dispatch_at = None`
/// and `dispatch_count = 0`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SubscriptionMetadata<I: IdTypes> {
    /// Engine-assigned subscription identifier (monotonic. Lower is older).
    pub subscription_id: SubscriptionId,
    /// Consumer who owns this subscription.
    pub consumer_id: I::ConsumerId,
    /// Lifetime scope: durable or session-bound.
    pub scope: SubscriptionScope<I>,
    /// Microsecond timestamp from the engine's activity clock at the most
    /// recent dispatch that matched this subscription, or `None` if it
    /// has never matched. Compare with other entries within the same
    /// view, never with absolute wall-clock time.
    pub last_dispatch_at: Option<u64>,
    /// Number of dispatch events that matched this subscription since
    /// registration. Saturates at `u64::MAX`.
    pub dispatch_count: u64,
}

impl<I: IdTypes> SubscriptionMetadata<I> {
    /// Construct a [`SubscriptionMetadata`] with the canonical fields.
    /// The struct is `#[non_exhaustive]`. Use this constructor (rather
    /// than a struct literal) so callers compile across future field
    /// additions.
    #[must_use]
    pub const fn new(
        subscription_id: SubscriptionId,
        consumer_id: I::ConsumerId,
        scope: SubscriptionScope<I>,
        last_dispatch_at: Option<u64>,
        dispatch_count: u64,
    ) -> Self {
        Self {
            subscription_id,
            consumer_id,
            scope,
            last_dispatch_at,
            dispatch_count,
        }
    }
}

/// Borrowed read-only view of every live subscription, used by custom
/// eviction closures.
///
/// Cheap to construct (borrows the engine's internal HashMap entries).
/// The closure must not retain the borrow past the call. Lifetime is
/// bounded to the single call into the custom eviction function.
///
/// ```
/// use subql::{DefaultIds, SubscriptionMetadata, SubscriptionScope, SubscriptionsView};
///
/// let entries: Vec<SubscriptionMetadata<DefaultIds>> = vec![
///     SubscriptionMetadata::new(1, 10, SubscriptionScope::Durable, Some(100), 5),
///     SubscriptionMetadata::new(2, 10, SubscriptionScope::Durable, None, 0),
/// ];
/// let view = SubscriptionsView::<DefaultIds>::new(&entries);
/// let coldest = view.iter().min_by_key(|m| m.dispatch_count).unwrap();
/// assert_eq!(coldest.subscription_id, 2);
/// ```
pub struct SubscriptionsView<'a, I: IdTypes> {
    entries: &'a [SubscriptionMetadata<I>],
}

impl<'a, I: IdTypes> SubscriptionsView<'a, I> {
    /// Build a view from a slice of metadata. Public so eviction closures
    /// can be unit-tested with hand-rolled views.
    #[must_use]
    pub const fn new(entries: &'a [SubscriptionMetadata<I>]) -> Self {
        Self { entries }
    }

    /// Iterator over the metadata entries.
    pub fn iter(&self) -> core::slice::Iter<'_, SubscriptionMetadata<I>> {
        self.entries.iter()
    }

    /// Number of live subscriptions in the view.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.entries.len()
    }

    /// True when no live subscriptions are present.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Borrow the underlying metadata slice.
    #[must_use]
    pub const fn as_slice(&self) -> &[SubscriptionMetadata<I>] {
        self.entries
    }
}

impl<'a, I: IdTypes> IntoIterator for &'a SubscriptionsView<'_, I> {
    type Item = &'a SubscriptionMetadata<I>;
    type IntoIter = core::slice::Iter<'a, SubscriptionMetadata<I>>;
    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}

/// Runnable seed query whose decode kinds order group values, native components, an optional double sum for widened single-precision totals, and the grouped source-row count.
#[derive(PartialEq)]
pub struct AggregateBootstrap<V: PgVersion + 'static = Pg18> {
    /// Runnable seed query with positionally-aliased component columns.
    pub query: crate::reexec::BoundQuery<V>,
    /// Per-column decode kinds, in column order, group columns included.
    pub kinds: Vec<ScalarFamily>,
    /// How many leading columns of each row are group values.
    ///
    /// Zero for an ungrouped aggregate, in which case every column is a
    /// component and the query returns one row.
    pub group_columns: usize,
}

impl<V: PgVersion + 'static> core::fmt::Debug for AggregateBootstrap<V> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("AggregateBootstrap")
            .field("query", &self.query)
            .field("kinds", &self.kinds)
            .field("group_columns", &self.group_columns)
            .finish()
    }
}

impl<V: PgVersion + 'static> Clone for AggregateBootstrap<V> {
    fn clone(&self) -> Self {
        Self {
            query: self.query.clone(),
            kinds: self.kinds.clone(),
            group_columns: self.group_columns,
        }
    }
}

/// Why an answer is maintained by a database read instead of in process.
///
/// Typed so a caller branches rather than parsing prose: "your column's
/// collation is not reproducible in process, so this query now costs a round
/// trip" is a deployment decision, while "this comparison mixes two column
/// types" is a query fix, and the two used to arrive as the same `String`.
///
/// Generic over the backend because a cause names a column's scalar kind, and
/// a custom backend kind is not a [`ScalarFamily`].
///
/// [`Display`](core::fmt::Display) renders the sentence a caller logs today,
/// so migrating is a match arm rather than a message change.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotServed<V: PgVersion + 'static> {
    /// A shared in-process answer over a row-security table would be one
    /// viewer's answer served to another, so the read happens per consumer.
    RowSecurityNeedsPerConsumerRead {
        /// The table whose row security forces the read.
        table: TableId,
    },
    /// The aggregate reads a column the fold cannot carry.
    UnfoldableAggregate {
        /// The aggregated column.
        column: ColumnId,
        /// What a value of the column is, which is what the compiler knew
        /// when it refused: a family, or one custom type.
        kind: ValueKindOf<Postgres<V>>,
        /// The aggregate function, as the statement spelled it.
        function: String,
    },
    /// The comparison orders a kind whose order this build cannot
    /// reproduce. `jsonb` is the one such kind today: PostgreSQL's order
    /// over it is not the order of the canonical binary form, and its
    /// string arm follows the database collation.
    OrderNotReproducible {
        /// The compared column.
        column: ColumnId,
        /// What a value of the column is, which is what the compiler knew
        /// when it refused: a family, or one custom type.
        kind: ValueKindOf<Postgres<V>>,
    },
    /// The column's collation is one the in-process comparator cannot
    /// reproduce, so only the database can answer comparisons on it.
    CollationNotReproducible {
        /// The compared column.
        column: ColumnId,
        /// The collation as the catalog names it, or `None` when the catalog
        /// reports the rules changed without naming them.
        collation: Option<String>,
    },
    /// The comparison mixes two column types the in-process comparator does
    /// not reconcile, so the database's own coercion decides it.
    CrossKindComparison {
        /// Left operand column.
        left: ColumnId,
        /// What a value of the left operand is.
        left_kind: ValueKindOf<Postgres<V>>,
        /// Right operand column.
        right: ColumnId,
        /// What a value of the right operand is.
        right_kind: ValueKindOf<Postgres<V>>,
    },
    /// A form with no structured cause to report, carrying the compiler's own
    /// words.
    UnsupportedSql(String),
}

/// Renders a scalar kind the way a refusal message names it: the builtin's
/// own name, without the wrapper `Debug` would print.
struct ScalarKindName<'a, V: PgVersion + 'static>(&'a ValueKindOf<Postgres<V>>);

impl<V: PgVersion + 'static> core::fmt::Display for ScalarKindName<'_, V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self.0 {
            ValueKind::Builtin(family) => write!(f, "{family:?}"),
            ValueKind::Custom(custom) => write!(f, "{custom:?}"),
        }
    }
}

impl<V: PgVersion + 'static> core::fmt::Debug for NotServed<V> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::RowSecurityNeedsPerConsumerRead { table } => formatter
                .debug_struct("RowSecurityNeedsPerConsumerRead")
                .field("table", table)
                .finish(),
            Self::UnfoldableAggregate {
                column,
                kind,
                function,
            } => formatter
                .debug_struct("UnfoldableAggregate")
                .field("column", column)
                .field("kind", kind)
                .field("function", function)
                .finish(),
            Self::OrderNotReproducible { column, kind } => formatter
                .debug_struct("OrderNotReproducible")
                .field("column", column)
                .field("kind", kind)
                .finish(),
            Self::CollationNotReproducible { column, collation } => formatter
                .debug_struct("CollationNotReproducible")
                .field("column", column)
                .field("collation", collation)
                .finish(),
            Self::CrossKindComparison {
                left,
                left_kind,
                right,
                right_kind,
            } => formatter
                .debug_struct("CrossKindComparison")
                .field("left", left)
                .field("left_kind", left_kind)
                .field("right", right)
                .field("right_kind", right_kind)
                .finish(),
            Self::UnsupportedSql(message) => formatter
                .debug_tuple("UnsupportedSql")
                .field(message)
                .finish(),
        }
    }
}

impl<V: PgVersion + 'static> core::fmt::Display for NotServed<V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::RowSecurityNeedsPerConsumerRead { .. } => {
                f.write_str("aggregate on RLS table requires database re-execution")
            }
            Self::UnfoldableAggregate {
                column,
                kind,
                function,
            } => write!(
                f,
                "{function} requires a numeric column (Int, Float, or Decimal), \
                 but column {column} has type {kind}",
                kind = ScalarKindName::<V>(kind)
            ),
            Self::OrderNotReproducible { column, kind } => write!(
                f,
                "column {column} has type {kind}, whose ordered comparison \
                 subql cannot reproduce in process",
                kind = ScalarKindName::<V>(kind)
            ),
            Self::CollationNotReproducible { column, collation } => match collation {
                Some(name) => write!(
                    f,
                    "column {column} declares collation {name}, whose comparison \
                     subql cannot reproduce in process"
                ),
                None => write!(
                    f,
                    "column {column} compares under the database default collation or one the \
                     catalog cannot name, so subql cannot reproduce its comparison in process"
                ),
            },
            Self::CrossKindComparison {
                left,
                left_kind,
                right,
                right_kind,
            } => write!(
                f,
                "column {left} has type {left_name} and column {right} has type \
                 {right_name}, and subql does not reconcile the two in process",
                left_name = ScalarKindName::<V>(left_kind),
                right_name = ScalarKindName::<V>(right_kind)
            ),
            Self::UnsupportedSql(message) => f.write_str(message),
        }
    }
}

/// What a registration produced: the identity, and the tier that maintains it.
#[derive(Clone, PartialEq)]
pub struct Registered<V: PgVersion + 'static = Pg18> {
    /// Engine-assigned identity, from the one counter every maintained answer
    /// draws from.
    pub subscription_id: SubscriptionId,
    /// How the answer is maintained, carrying whatever that tier needs.
    pub tier: Tier<V>,
    /// Subscriptions evicted to make room for this registration.
    ///
    /// Empty under the default policy ([`EvictionPolicy::Reject`]) and when the
    /// registry is below cap. Populated when an eviction policy freed space, so
    /// a caller can tell the affected clients.
    pub evicted: Vec<SubscriptionId>,
    /// Why this answer needs a database read, in the compiler's own words.
    ///
    /// `None` for [`Tier::InProcess`], which needs no read. For every other
    /// tier this is what the in-process evaluator said it could not do, which
    /// is the only thing telling a caller why its query costs a read per
    /// change rather than being answered from memory.
    pub not_served_because: Option<NotServed<V>>,
    /// The columns of each table the statement references, whichever tier
    /// maintains it. A caller whose readers hold column privileges answers
    /// `Reader::columns_read` from it.
    pub columns_read: crate::ColumnsRead,
    /// Where the statement's outputs sit in its select list and the type the
    /// replica stores each as, which lays a delivered aggregate value and
    /// its group's values out as the row they belong to. `None` when the
    /// select list does not resolve to the catalog.
    pub storage_layout: Option<crate::emit::StorageLayout>,
}

impl<V: PgVersion + 'static> core::fmt::Debug for Registered<V> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("Registered")
            .field("subscription_id", &self.subscription_id)
            .field("tier", &self.tier)
            .field("evicted", &self.evicted)
            .field("not_served_because", &self.not_served_because)
            .field("columns_read", &self.columns_read)
            .field("storage_layout", &self.storage_layout)
            .finish()
    }
}

impl<V: PgVersion + 'static> Registered<V> {
    /// The registry's own record, for an answer it maintains in process.
    ///
    /// `None` for every tier that needs a read, which have no predicate and no
    /// normalized statement to report.
    #[must_use]
    pub const fn served(&self) -> Option<&Served<V>> {
        match &self.tier {
            Tier::InProcess(served) => Some(served),
            Tier::Scalar { .. }
            | Tier::GroupedScalar { .. }
            | Tier::KeyedRows { .. }
            | Tier::WholeRows { .. } => None,
        }
    }

    /// The aggregate this registration maintains, when it maintains one.
    ///
    /// `None` for a row subscription and for every tier that needs a read.
    #[must_use]
    pub const fn aggregate_spec(&self) -> Option<&crate::AggSpec> {
        match &self.tier {
            Tier::InProcess(served) => served.aggregate_spec(),
            Tier::Scalar { .. }
            | Tier::GroupedScalar { .. }
            | Tier::KeyedRows { .. }
            | Tier::WholeRows { .. } => None,
        }
    }
}

/// How a registered answer is maintained, and what its tier hands back.
///
/// Every variant other than [`Self::InProcess`] hands the caller an executable
/// bound query because the engine cannot read the database itself.
#[derive(Clone, PartialEq)]
pub enum Tier<V: PgVersion + 'static = Pg18> {
    /// Maintained from the change stream alone, with no read at all.
    ///
    /// Rows or a fold: [`Served::projection`] says which, and a fold carries
    /// the query that seeds it.
    InProcess(Served<V>),
    /// A scalar extreme, re-read when the extreme itself leaves the answer.
    Scalar {
        /// Bound query for the initial value and later triggers.
        query: crate::reexec::BoundQuery<V>,
        /// Decode hint for the scalar result.
        column_kind: ScalarFamily,
    },
    /// Grouped extrema seeded together and re-read one displaced group at a time.
    GroupedScalar {
        /// Bound seed query and decode kinds for the initial group map.
        bootstrap: AggregateBootstrap<V>,
    },
    /// One table's rows, re-read for the keys that changed.
    KeyedRows {
        /// Bound query, unchanged from the caller's request.
        query: crate::reexec::BoundQuery<V>,
        /// The one table this tier reads, and the only one that triggers it.
        table_id: TableId,
    },
    /// The whole answer, re-read when any table it reads changes.
    WholeRows {
        /// Bound query, unchanged from the caller's request.
        query: crate::reexec::BoundQuery<V>,
        /// Tables whose changes trigger a read.
        tables: Vec<TableId>,
    },
}

impl<V: PgVersion + 'static> core::fmt::Debug for Tier<V> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InProcess(served) => formatter.debug_tuple("InProcess").field(served).finish(),
            Self::Scalar { query, column_kind } => formatter
                .debug_struct("Scalar")
                .field("query", query)
                .field("column_kind", column_kind)
                .finish(),
            Self::GroupedScalar { bootstrap } => formatter
                .debug_struct("GroupedScalar")
                .field("bootstrap", bootstrap)
                .finish(),
            Self::KeyedRows { query, table_id } => formatter
                .debug_struct("KeyedRows")
                .field("query", query)
                .field("table_id", table_id)
                .finish(),
            Self::WholeRows { query, tables } => formatter
                .debug_struct("WholeRows")
                .field("query", query)
                .field("tables", tables)
                .finish(),
        }
    }
}

impl<V: PgVersion + 'static> Tier<V> {
    /// This tier's bare name, for reporting and comparison.
    #[must_use]
    pub const fn kind(&self) -> TierKind {
        match self {
            Self::InProcess(_) => TierKind::InProcess,
            Self::Scalar { .. } => TierKind::Scalar,
            Self::GroupedScalar { .. } => TierKind::GroupedScalar,
            Self::KeyedRows { .. } => TierKind::KeyedRows,
            Self::WholeRows { .. } => TierKind::WholeRows,
        }
    }
}

/// Which read serves an answer, without the payload that goes with it.
///
/// [`Tier`] carries a bound query and the tables behind it, while a stored
/// record keeps the source SQL and plans the executable query again on load.
///
/// One of three spellings of the same ladder: [`Tier`] is the registration
/// answer with payloads, [`TierKind`] is the bare name a transition reports,
/// and this names the read tiers, which are the ones the file stores as
/// reads. An in-process answer is stored too, as its statement rather than
/// as a tier. A new tier must appear in all three, which is what the
/// [`From<ReadTier>`](TierKind#impl-From<ReadTier>-for-TierKind) conversion
/// and [`Tier::kind`] exist to keep honest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReadTier {
    /// A scalar extreme, re-read when the extreme leaves.
    Scalar,
    /// Grouped extrema with reads scoped to one displaced group.
    GroupedScalar,
    /// One table's rows, re-read for the keys that changed.
    KeyedRows,
    /// The whole answer, re-read when any table it reads changes.
    WholeRows,
}

/// Tier names without the data carried by [`Tier`].
///
/// The bare-name spelling of the ladder [`Tier`] answers registrations with
/// and [`ReadTier`] persists. A new tier must appear in all three.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TierKind {
    /// Maintained from CDC events.
    InProcess,
    /// One scalar database read.
    Scalar,
    /// Grouped extrema with reads scoped to one displaced group.
    GroupedScalar,
    /// Database reads scoped to changed primary keys.
    KeyedRows,
    /// Complete database result replacement.
    WholeRows,
}

impl From<ReadTier> for TierKind {
    fn from(tier: ReadTier) -> Self {
        match tier {
            ReadTier::Scalar => Self::Scalar,
            ReadTier::GroupedScalar => Self::GroupedScalar,
            ReadTier::KeyedRows => Self::KeyedRows,
            ReadTier::WholeRows => Self::WholeRows,
        }
    }
}

/// What the registry recorded for an answer it maintains itself.
#[derive(Clone, PartialEq)]
pub struct Served<V: PgVersion + 'static = Pg18> {
    /// Table this subscription applies to
    pub table_id: TableId,
    /// Normalized/canonicalized SQL
    pub normalized_sql: String,
    /// Hash of the predicate (for deduplication)
    pub predicate_hash: u128,
    /// True if a new predicate was created, false if reused existing
    pub created_new_predicate: bool,
    /// Whether the predicate includes the table's classified read rule.
    pub read_rule_folded: bool,
    /// Projection kind for this subscription
    pub projection: crate::compiler::sql_shape::QueryProjection,
    /// Component-seed query for the aggregate, for bootstrap or reset.
    /// `None` for a row subscription. Run [`AggregateBootstrap::query`]
    /// (typing each column by [`AggregateBootstrap::kinds`]) and pass the
    /// decoded row to
    /// [`Install::install`](crate::Install::install) with [`AggregateSeedInstall`](crate::AggregateSeedInstall).
    pub aggregate_bootstrap: Option<AggregateBootstrap<V>>,
}

impl<V: PgVersion + 'static> core::fmt::Debug for Served<V> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("Served")
            .field("table_id", &self.table_id)
            .field("normalized_sql", &self.normalized_sql)
            .field("predicate_hash", &self.predicate_hash)
            .field("created_new_predicate", &self.created_new_predicate)
            .field("read_rule_folded", &self.read_rule_folded)
            .field("projection", &self.projection)
            .field("aggregate_bootstrap", &self.aggregate_bootstrap)
            .finish()
    }
}

impl<V: PgVersion + 'static> Served<V> {
    /// The aggregate spec when the registered query is an aggregate, grouped
    /// or not, else `None` for a row-set (`SELECT *`) query.
    ///
    /// A grouped registration answers with its aggregate here and its group
    /// columns on the projection, because every caller of this wants to know
    /// which function is maintained rather than how many values of it there
    /// are.
    #[must_use]
    pub const fn aggregate_spec(&self) -> Option<&crate::AggSpec> {
        match &self.projection {
            crate::QueryProjection::Aggregate(spec)
            | crate::QueryProjection::GroupedAggregate { agg: spec, .. } => Some(spec),
            crate::QueryProjection::Rows | crate::QueryProjection::Columns { .. } => None,
        }
    }
}

/// Durability policy for registration writes when storage is enabled.
#[cfg(feature = "std")]
#[derive(Copy, Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DurabilityMode {
    /// Registration succeeds even if snapshot/rotation persistence fails.
    BestEffort,
    /// Registration fails (and is rolled back) if persistence fails.
    Required,
}

/// Report from pruning session subscriptions
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnregisterReport {
    /// Number of subscription bindings removed
    pub removed_bindings: usize,
    /// Number of predicates removed (refcount reached 0)
    pub removed_predicates: usize,
    /// Number of consumer dictionary entries removed
    pub removed_consumers: usize,
    /// Number of re-read answers removed, which have no predicate of their own
    pub removed_reads: usize,
}

/// Write a database result back into the registry.
///
/// `T` is a concrete Rust struct. Each supported struct has its own
/// implementation, output and error type.
pub trait Install<T> {
    /// Value produced after the registry accepts `T`.
    type Output;
    /// Why the registry could not accept `T`.
    type Error;

    /// Apply `input` to `subscription_id`.
    fn install(
        &mut self,
        subscription_id: SubscriptionId,
        input: T,
    ) -> Result<Self::Output, Self::Error>;
}

/// Result of a scalar SQL read.
#[derive(Clone, Debug, PartialEq)]
pub struct ScalarInstall<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Scalar returned by SQL.
    pub value: Value<Postgres<V>>,
    /// Position of the change that caused the read, when known.
    pub checkpoint: Option<C>,
    /// What the read saw, so changes it already holds are not applied again
    /// and changes it missed are.
    pub fence: Option<C::Fence>,
}

/// One page in a complete row result.
#[derive(Clone, Debug, PartialEq)]
pub struct InstalledPage<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Column names reported by the database.
    pub columns: Vec<String>,
    /// Rows in column order.
    pub rows: Vec<Vec<Value<Postgres<V>>>>,
    /// Whether another page follows.
    pub more: bool,
    /// Position the read is tied to, when known.
    pub checkpoint: Option<C>,
}

/// Complete row result from one database read.
#[derive(Clone, Debug, PartialEq)]
pub struct WholeRowsInstall<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Read generation used to group pages from one replacement.
    pub generation: u64,
    /// Pages in delivery order.
    pub pages: Vec<InstalledPage<V, C>>,
}

/// One keyed row change returned by a database read.
#[derive(Clone, Debug, PartialEq)]
pub struct InstalledRowDelta<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Primary-key values in key-column order.
    pub key: Vec<Value<Postgres<V>>>,
    /// Current row, or `None` when the row left the result.
    pub row: Option<Vec<Value<Postgres<V>>>>,
    /// Position of the change that caused the read, when known.
    pub checkpoint: Option<C>,
}

/// Keyed row changes from one database read.
#[derive(Clone, Debug, PartialEq)]
pub struct KeyedRowsInstall<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Column names for `row`, in projection order.
    pub columns: Vec<String>,
    /// Changes in delivery order.
    pub deltas: Vec<InstalledRowDelta<V, C>>,
}

/// Starting rows for an in-process aggregate.
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateSeedInstall<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Decoded rows returned by the aggregate seed SQL.
    ///
    /// An ungrouped aggregate supplies exactly one row. A grouped aggregate
    /// supplies one row per group.
    pub rows: Vec<Vec<Value<Postgres<V>>>>,
    /// What the read saw, so changes it already holds are not applied again
    /// and changes it missed are.
    pub fence: Option<C::Fence>,
}

/// Starting rows for a grouped extreme.
#[derive(Clone, Debug, PartialEq)]
pub struct GroupedScalarSeedInstall<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Group values, extreme and source-row count in bootstrap order.
    pub rows: Vec<Vec<Value<Postgres<V>>>>,
    /// What the read saw, so changes it already holds are not applied again
    /// and changes it missed are.
    pub fence: Option<C::Fence>,
}

/// Result of re-reading one displaced extreme.
#[derive(Clone, Debug, PartialEq)]
pub struct GroupedScalarInstall<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// Opaque canonical identity of the constrained group.
    pub group: Vec<u8>,
    /// Current extreme and source-row count returned by the scoped query.
    pub row: Vec<Value<Postgres<V>>>,
    /// Position of the change that caused the read.
    pub checkpoint: Option<C>,
    /// What the read saw, so changes it already holds are not applied again
    /// and changes it missed are.
    pub fence: Option<C::Fence>,
}

/// The answer to a [`ReExecutionRead::Fence`](crate::reexec::ReExecutionRead::Fence)
/// read, the database's current fence with no query behind it.
#[derive(Clone, Debug, PartialEq)]
pub struct FenceInstall<C: Checkpoint = NoCheckpoint> {
    /// `None` when the connector reports no fences.
    pub fence: Option<C::Fence>,
}

/// The answer to a
/// [`ReExecutionRead::TermSeed`](crate::reexec::ReExecutionRead::TermSeed)
/// read, run as the subscription's consumer.
#[derive(Clone, Debug, PartialEq)]
pub struct TermSeedInstall<V: PgVersion + 'static, C: Checkpoint = NoCheckpoint> {
    /// The term the read restates, as the read named it.
    pub slot: u16,
    /// The rows the read returned, each the granting subject followed by one
    /// value per compared column in the filter's order.
    pub rows: Vec<Vec<Value<Postgres<V>>>>,
    /// What the read saw, so a membership change it missed asks for it again.
    pub fence: Option<C::Fence>,
}

/// A result struct does not match the registered tier or identity.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InstallError {
    /// No re-read subscription has this identity.
    #[error("subscription {0} is not a re-read subscription")]
    UnknownSubscription(SubscriptionId),
    /// The concrete input struct is for another tier.
    #[error("subscription {subscription} does not accept {input}")]
    WrongTier {
        /// Subscription that was addressed.
        subscription: SubscriptionId,
        /// Concrete input struct the caller supplied.
        input: &'static str,
    },
    /// A term seed row SubQL cannot hold, for the reason given.
    #[error("subscription {subscription} term {slot} refused a seed row: {reason}")]
    TermSeedRow {
        /// Subscription that was addressed.
        subscription: SubscriptionId,
        /// The term the row was meant for.
        slot: u16,
        /// Why the row was refused.
        reason: String,
    },
}

/// Why aggregate starting rows could not be reconciled with changes during the
/// database read.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AggregateInstallError {
    #[error("subscription {0}: the total leaves what this engine can represent")]
    SumOutOfRange(crate::SubscriptionId),
    /// No aggregate subscription with this id, or it was unregistered.
    #[error("subscription {0} is not a live aggregate subscription")]
    UnknownAggregate(SubscriptionId),
    /// The subscription already holds a total. Reset it first.
    #[error("subscription {0} is already seeded")]
    AlreadySeeded(SubscriptionId),
    /// Grouped starting rows or pending changes exceed the configured limit.
    #[error("subscription {subscription} exceeds its {limit}-group limit")]
    GroupLimit {
        /// Grouped aggregate subscription.
        subscription: SubscriptionId,
        /// Configured maximum groups.
        limit: usize,
    },
    /// Changes and the read cannot be ordered because a stream position is
    /// missing on one side.
    #[error("subscription {0} cannot order changes against the database read")]
    PositionUnknown(SubscriptionId),
    /// More changes arrived during the read than the registry kept.
    #[error("subscription {subscription} held more than {cap} changes during the read")]
    TooManyChangesDuringRead {
        /// Aggregate subscription.
        subscription: SubscriptionId,
        /// Configured ceiling.
        cap: usize,
    },
    /// This phase accepts exactly one ungrouped aggregate row.
    #[error("ungrouped aggregate {subscription} needs one seed row, got {rows}")]
    RowCount {
        /// Aggregate subscription.
        subscription: SubscriptionId,
        /// Rows supplied.
        rows: usize,
    },
    /// A grouped seed or replacement row has the wrong number of cells.
    #[error(
        "subscription {subscription} received a grouped row of {got} cells \
         where {expected} were selected"
    )]
    GroupedRowArity {
        /// Grouped aggregate subscription.
        subscription: SubscriptionId,
        /// Cells the seed or scoped read selects.
        expected: usize,
        /// Cells the row carried.
        got: usize,
    },
    /// A grouped row cannot produce the canonical identity selected at registration.
    #[error("subscription {0} received values outside its canonical group-key domain")]
    GroupKeyUnencodable(SubscriptionId),
    /// A grouped row's source-row count is missing, non-integer, or not
    /// positive.
    #[error("subscription {0} received a grouped row without a positive source-row count")]
    GroupedRowCount(SubscriptionId),
    /// A scoped read delivered a group the registry was not waiting for.
    #[error("subscription {0} received a scoped read it never asked for")]
    UnexpectedGroupRead(SubscriptionId),
    /// Aggregate state could not be rebuilt as a complete row read.
    ///
    /// Raised from the install paths when seed reconciliation cannot plan a
    /// tier change. The dispatch path's twin lives on
    /// [`DispatchError::TierTransition`](crate::DispatchError::TierTransition).
    #[error("subscription {subscription} could not change tier: {message}")]
    TierTransition {
        /// Aggregate subscription.
        subscription: SubscriptionId,
        /// Planner or registry invariant that failed.
        message: String,
    },
    /// Seed SQL returned the same encoded group twice.
    #[error("subscription {0} received the same aggregate group twice")]
    DuplicateGroup(SubscriptionId),
}

/// What reading the saved answers' file restored, and what it could not.
///
/// Every restored answer comes back not knowing its value, so each one needs
/// a read before it can report anything. This is that list, the record of
/// what was dropped, and the answers the engine maintains itself, which read
/// only when the stream cannot answer them.
#[derive(Clone, Debug, PartialEq)]
pub struct RestoredReads<V: PgVersion + 'static = Pg18> {
    /// Answers that came back, each needing a read to fill it in.
    pub restored: Vec<RestoredRead<V>>,
    /// Answers that could not come back, with the reason.
    pub dropped: Vec<DroppedRead>,
    /// Answers the engine maintains itself, which read only when the
    /// stream cannot answer them and so still need a context.
    pub in_process: Vec<RestoredInProcess<V>>,
}

/// One answer the engine maintains itself, come back from the file.
#[derive(Clone, Debug, PartialEq)]
pub struct RestoredInProcess<V: PgVersion + 'static = Pg18> {
    /// The identity it had before the restart, which it keeps.
    pub subscription_id: SubscriptionId,
    /// The statement it was registered with, which is what it falls back
    /// to reading.
    pub source_query: crate::reexec::BoundQuery<V>,
    /// Its initial grouped read, when the answer is a folding aggregate.
    pub aggregate_bootstrap: Option<crate::AggregateBootstrap<V>>,
}

impl<V: PgVersion + 'static> Default for RestoredReads<V> {
    fn default() -> Self {
        Self {
            restored: Vec::new(),
            dropped: Vec::new(),
            in_process: Vec::new(),
        }
    }
}

/// One answer that came back from the file.
#[derive(Clone, Debug, PartialEq)]
pub struct RestoredRead<V: PgVersion + 'static = Pg18> {
    /// The identity it had before the restart, which it keeps.
    pub subscription_id: SubscriptionId,
    /// The tier planning its SQL chose this time.
    pub tier: Tier<V>,
    /// Whether that tier differs from the one it was saved with.
    pub tier_changed: bool,
}

/// One answer the file held that could not be restored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DroppedRead {
    /// The identity it had. A caller still holding it has nothing behind it.
    pub subscription_id: SubscriptionId,
    /// Its statement, so a caller can register it again if it wants to.
    pub sql: String,
    /// Why it could not come back.
    pub reason: DropReason,
}

/// Why a saved answer could not be restored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DropReason {
    /// A table it reads has a different shape than when it was saved.
    TableChanged {
        /// The table whose shape moved.
        table_id: TableId,
    },
    /// A table it reads is not in the catalog at all any more.
    TableGone {
        /// The table the statement named.
        table_id: TableId,
    },
    /// Its statement no longer plans: no tier can serve it.
    Unplannable {
        /// What planning said.
        message: String,
    },
}

/// Report from background merge operation
#[cfg(feature = "std")]
#[derive(Clone, Debug, PartialEq)]
pub struct MergeReport {
    /// Number of input shards merged
    pub input_shards: usize,
    /// Number of predicates in output shard
    pub output_predicates: usize,
    /// Number of bindings in output shard
    pub output_bindings: usize,
    /// Deduplication ratio (1.0 = no dedup, 2.0 = 50% reduction)
    pub dedup_ratio: f32,
    /// Time spent building merged shard (milliseconds)
    pub build_ms: u64,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::backend::Pg18;
    use alloc::collections::BTreeMap;

    use super::SubscriptionRequest;
    use crate::DefaultIds;

    /// The stated request survives a round trip, so a subscription restored
    /// from storage is read under the role and settings it was registered
    /// with.
    #[test]
    fn a_stated_request_round_trips() {
        let spec: SubscriptionRequest<DefaultIds, Pg18> =
            SubscriptionRequest::new(1u64, "SELECT * FROM notes").request(rlsish::Request {
                role: "reader".into(),
                settings: BTreeMap::from([("app.user_id".into(), "alice".into())]),
            });
        let stored = serde_json::to_string(&spec).unwrap();
        let restored: SubscriptionRequest<DefaultIds, Pg18> =
            serde_json::from_str(&stored).unwrap();
        assert_eq!(restored.request, spec.request);
        assert!(restored.request.is_some());
    }
}
