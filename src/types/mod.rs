//! Core type definitions for subql

mod consumer_match;
mod domain_id_types;
mod generic_id_types;
mod subscription_types;
mod trait_definitions;

pub use consumer_match::ConsumerMatch;
pub use domain_id_types::{ColumnId, EventKind, MergeJobId, ShardId, TableId};
pub use generic_id_types::{DefaultIds, Id, IdTypes, SubscriptionId, SubscriptionScope};
pub use subscription_types::{
    AggregateBootstrap, AggregateInstallError, AggregateSeedInstall, DropReason, DroppedRead,
    EvictionPolicy, FenceInstall, GroupedScalarInstall, GroupedScalarSeedInstall, Install,
    InstallError, InstalledPage, InstalledRowDelta, KeyedRowsInstall, NotServed,
    PerConsumerDatabaseReads, ReadTier, Registered, RegistrationRequest, RestoredInProcess,
    RestoredRead, RestoredReads, ScalarInstall, Served, StatedTermRow, StatedTermValues,
    SubscriptionMetadata, SubscriptionRequest, SubscriptionsView, TermSeedInstall, Tier, TierKind,
    UnregisterReport, WholeRowsInstall,
};
pub use subscription_types::{DurabilityMode, MergeReport};
pub use trait_definitions::{
    AggValue, AggregateDispatch, AggregateMaintenanceOutput, AggregateResultValue,
    AggregateValueChange, AggregateValueUpdate, AsyncSubscriptionDispatch, ConsumerNotifications,
    ConsumerNotificationsIter, DispatchOutput, EvaluationFailure, GroupIdentity,
    MaintenanceStopReason, MaintenanceTransition, NumericValue, StoppedSubscription,
    SubscriptionDispatch, SubscriptionRegistration, SubscriptionUnregistration, TermNarrowing,
    UnansweredCell,
};
pub use trait_definitions::{DurableShardMerge, DurableShardStore};

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::generic_id_types::{DefaultIds, SubscriptionScope};

    #[test]
    fn subscription_scope_wire_compatible_with_option() {
        let none_bytes = crate::persistence::codec::serialize(&Option::<u64>::None).unwrap();
        let durable_bytes =
            crate::persistence::codec::serialize(&SubscriptionScope::<DefaultIds>::Durable)
                .unwrap();
        assert_eq!(none_bytes, durable_bytes);

        let some_bytes = crate::persistence::codec::serialize(&Some(42u64)).unwrap();
        let session_bytes =
            crate::persistence::codec::serialize(&SubscriptionScope::<DefaultIds>::Session(42))
                .unwrap();
        assert_eq!(some_bytes, session_bytes);
    }
}
