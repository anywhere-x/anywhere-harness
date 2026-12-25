//! Store capabilities used by the single service and scheduler.

use std::sync::OnceLock;

use anywhere_engine_store::store::{
    ArchiveStore, BlockingStore, CompactionStore, ConfigProvenanceStore,
    CreateSessionWithBackground, NotifyConfigStore, ProductStore,
    RewindForkStore, RunClaimStore,
    RunCommitStore, RunObservationStore, ScheduledAdmissionStore, StopStore, WakeStore, WithdrawStore,
    ai_review::AiReviewStore,
    background_process::BackgroundProcessStore,
    device_endpoint::DeviceEndpointStore,
    observe::{DebugJournalStore, ObserveStore, docs::CommittedDocsStore},
    process_reads::ProcessReadStore,
    subagent_directory::SubagentDirectoryStore,
    subagent_status::SubagentStatusStore,
    SessionAdmissionGate,
};

pub(crate) trait EngineStore:
    AiReviewStore
    + NotifyConfigStore
    + ArchiveStore
    + BackgroundProcessStore
    + BlockingStore
    + CompactionStore
    + DeviceEndpointStore
    + CommittedDocsStore
    + ConfigProvenanceStore
    + CreateSessionWithBackground
    + anywhere_engine_store::store::CrossAgentDeliveryStore
    + ProductStore
    + RewindForkStore
    + RunClaimStore
    + RunCommitStore
    + RunObservationStore
    + ScheduledAdmissionStore
    + StopStore
    + WakeStore
    + WithdrawStore
    + ObserveStore
    + DebugJournalStore
    + ProcessReadStore
    + SubagentDirectoryStore
    + SubagentStatusStore
    + Clone
    + 'static
{
}

impl<T> EngineStore for T where
    T: AiReviewStore
        + NotifyConfigStore
        + ArchiveStore
        + BackgroundProcessStore
        + BlockingStore
            + CompactionStore
        + DeviceEndpointStore
        + CommittedDocsStore
        + ConfigProvenanceStore
        + CreateSessionWithBackground
        + anywhere_engine_store::store::CrossAgentDeliveryStore
        + ProductStore
        + RewindForkStore
        + RunClaimStore
        + RunCommitStore
        + RunObservationStore
        + ScheduledAdmissionStore
        + StopStore
        + WakeStore
        + WithdrawStore
        + ObserveStore
        + DebugJournalStore
        + ProcessReadStore
        + SubagentDirectoryStore
        + SubagentStatusStore
        + Clone
        + 'static
{
}

/// Process-local admission shared by scheduler commits and delivery application.
/// The database remains the cross-node authority; this only avoids avoidable
/// same-session lock races inside one Engine process.
pub(crate) fn session_admission() -> &'static SessionAdmissionGate {
    static GATE: OnceLock<SessionAdmissionGate> = OnceLock::new();
    GATE.get_or_init(SessionAdmissionGate::new)
}
