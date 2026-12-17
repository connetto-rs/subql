//! Install and dispatch plumbing shared by both modes.

use super::{AutoResolvingEngine, CdcEvent, DatabaseLike, IdTypes, ResolverMode, SubscriptionId};
use crate::backend::PgVersion;

/// Exposes the tier transitions an install produced, so the facade can apply
/// them to its own per-subscription context. Most install shapes carry none.
/// A grouped-aggregate seed that overflows the group budget demotes at install
/// time and carries the demotion here, which the facade must apply or a later
/// snapshot mistakes the demoted subscription for a still-folding aggregate.
pub trait InstallOutputTransitions<V: PgVersion + 'static> {
    /// Defaults to none, which is what every install shape but the
    /// grouped-aggregate seed carries.
    fn transitions(&self) -> &[crate::MaintenanceTransition<V>] {
        &[]
    }
}

impl<I: IdTypes, V: PgVersion + 'static, C: crate::Checkpoint> InstallOutputTransitions<V>
    for crate::AggregateMaintenanceOutput<I, V, C>
{
    fn transitions(&self) -> &[crate::MaintenanceTransition<V>] {
        &self.transitions
    }
}

impl<I: IdTypes, V: PgVersion + 'static, C: crate::Checkpoint> InstallOutputTransitions<V>
    for crate::reexec::ScalarInstalled<I, V, C>
{
}

impl<V: PgVersion + 'static> InstallOutputTransitions<V> for () {}

impl<I: IdTypes, V: PgVersion + 'static, C: crate::Checkpoint> InstallOutputTransitions<V>
    for crate::reexec::TermSeedInstalled<I, V, C>
{
}

impl<I: IdTypes, V: PgVersion + 'static, C: crate::Checkpoint> InstallOutputTransitions<V>
    for alloc::vec::Vec<crate::reexec::RowsUpdate<I, V, C>>
{
}

impl<I: IdTypes, V: PgVersion + 'static, C: crate::Checkpoint> InstallOutputTransitions<V>
    for alloc::vec::Vec<crate::reexec::RowDelta<I, V, C>>
{
}

impl<E, I, DB, M, T> crate::Install<T> for AutoResolvingEngine<E, I, DB, M>
where
    E: CdcEvent,
    I: IdTypes,
    DB: DatabaseLike + 'static,
    M: ResolverMode<E::Version>,
    crate::SubscriptionEngine<E, I, DB>: crate::Install<T>,
    <crate::SubscriptionEngine<E, I, DB> as crate::Install<T>>::Output:
        InstallOutputTransitions<E::Version>,
{
    type Output = <crate::SubscriptionEngine<E, I, DB> as crate::Install<T>>::Output;
    type Error = <crate::SubscriptionEngine<E, I, DB> as crate::Install<T>>::Error;

    fn install(
        &mut self,
        subscription_id: SubscriptionId,
        input: T,
    ) -> Result<Self::Output, Self::Error> {
        let output = crate::Install::install(&mut self.inner, subscription_id, input)?;
        self.apply_transitions(output.transitions());
        Ok(output)
    }
}

impl<E, I, DB, M> crate::SubscriptionDispatch<I, E> for AutoResolvingEngine<E, I, DB, M>
where
    E: CdcEvent + Send,
    I: IdTypes,
    DB: DatabaseLike + Send + 'static,
    M: ResolverMode<E::Version> + Send,
    M::AuthContext: Send,
{
    type Notifications<'engine>
        = crate::reexec::Dispatch<'engine, E, I, DB, M>
    where
        Self: 'engine;
    type Error = crate::DispatchError;

    fn consumers(&mut self, event: &E) -> Result<Self::Notifications<'_>, Self::Error> {
        self.apply(event)
    }
}
