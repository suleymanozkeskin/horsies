//! The operator calls of `app.ops`: list runs, the health report, drain a
//! worker, the registered versions of a workflow and the database time.
//!
//! The live check is another operation, built with the check. The replay test
//! ([`replay_test::ReplayTest`]) is built with the durable host.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use crate::live_check::call as check_live;
mod convert;
pub mod install_outbox;
pub mod public_runs;
pub use crate::live_check::replay_test;

// The members of the requests and answers of the ops calls.
pub use install_outbox::{InstallOutbox, OutboxInstallAnswer};
pub use perennial_core_model::wire::forms::broker_ops_list_runs_filter::{
    NothingWanted, OpenTaskState, OpenWorkflowState, Wanted,
};
pub use perennial_core_store::broker::ops::child_exits::WorkerChildExits;
pub use perennial_core_store::broker::ops::health::{
    HealthCheck, HealthCheckName, HealthReport, HealthStatus,
};
pub use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;
pub use perennial_core_store::broker::ops::limits::{
    LimitKeyFilter, LimitKeyValue, LimitRole, LimitRunsCursor, LimitRunsPage, LimitRunsRequest,
    LimitRunsRequestError, LimitStanding, LimitedRun,
};
pub use perennial_core_store::broker::ops::list_runs::{
    ChildRuns, RunFilter, RunForm, RunListCursor, RunListRequest, RunListRequestError, RunPage,
    RunState, RunSubject, RunSummary, RunsBefore, TaskTarget, WorkflowTarget,
};
pub use perennial_core_store::broker::ops::refused_calls::{RefusedCallCount, RefusedHeldCalls};
pub use perennial_core_store::broker::ops::registered::{RegisteredVersion, RegisteredWorkflow};
pub use perennial_core_store::broker::ops::worker_facts::{
    ChildProcessFacts, SeatFacts, SnapshotFacts, UnreportedWorker, WorkerEntry, WorkerFacts,
    WorkerFactsRead, WorkerStateOfRow,
};
pub use perennial_core_store::broker::worker_state::{
    ChildDrainClock, ChildState, HandlerChildSnapshotState, TelemetryState, WorkerStateError,
};

use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::refusal_sets::{refusal_set, INFRASTRUCTURE_CODES, SERVICE_CODES};
use crate::operations::commands::support::{command_site, open_pools, read_site};
use crate::operations::commands::types::{
    CommandApplied, CommandEffect, CommandId, OperatorReason,
};
use crate::operations::ops::public_runs::PublicRunPage;
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::defaults::LEAF_LEAD_TIME_REQUIRED_LEAVES;
use perennial_core_model::core::id_texts::WorkerIdText;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    Failure, RefusalCode, RefusalKind, RegisteredName, SubjectTarget,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::ops::database_time::read_database_time;
use perennial_core_store::broker::ops::drain::{drain_worker, DrainOutcome, DrainWorkerRequest};
use perennial_core_store::broker::ops::health::{read_health, HealthReadSettings};
use perennial_core_store::broker::ops::list_runs::list_runs;
use perennial_core_store::broker::ops::registered::{
    read_registered_workflow, RegisteredWorkflowRead,
};
use perennial_core_store::broker::wire_forms::commands_types::VersionNumber;

/// The fewest runs that one `replay_test` call takes.
pub const REPLAY_RUNS_MINIMUM: u32 = 1;

/// The most runs that one `replay_test` call takes.
pub const REPLAY_RUNS_MAXIMUM: u32 = 1_000_000;

/// Lists runs by a filter, one page at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListRuns {
    pub request: RunListRequest,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ListRuns {}

impl CoreOperation for ListRuns {
    const CALL: CallName = CallName::ListRuns;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES;);
    type Answer = PublicRunPage;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, PublicRunPage> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            list_runs(pools.main(), on.statement_log(), &self.request)
                .await
                .map(|page| PublicRunPage::from(&page))
                .map_err(|error| error.failure(&site))
        })
    }
}

/// Reads the health report: the worker facts, the child process exits and the
/// checks. The watch keeps what the sequencer check saw at the earlier reads;
/// the client keeps one for as long as it reads health.
#[derive(Debug, Clone)]
pub struct ReadHealth {
    pub sequencer_watch: Arc<FeedSequencerWatch>,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadHealth {}

impl CoreOperation for ReadHealth {
    const CALL: CallName = CallName::Health;
    const REFUSALS: &'static [RefusalCode] = SERVICE_CODES;
    type Answer = HealthReport;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, HealthReport> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let settings = HealthReadSettings {
                sequencer_watch: self.sequencer_watch.as_ref(),
                ranges_required: u32::from(LEAF_LEAD_TIME_REQUIRED_LEAVES),
            };
            read_health(pools.main(), on.statement_log(), settings)
                .await
                .map_err(|error| error.failure(&site))
        })
    }
}

/// Asks one worker to drain: it stops claiming and lets its work finish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainWorker {
    pub worker: WorkerIdText,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for DrainWorker {}

impl CoreOperation for DrainWorker {
    const CALL: CallName = CallName::DrainWorker;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(
        INFRASTRUCTURE_CODES;
        WorkerNotFound, WorkerAlreadyDeclaredDead, OutcomeUnknownReadsTheState, CommandIdReused
    );
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadsTheState
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(async move {
            let site = command_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let request = DrainWorkerRequest {
                worker_id: self.worker.0,
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
            };
            let outcome = drain_worker(pools.main(), on.statement_log(), &request)
                .await
                .map_err(|error| error.failure(&site))?;
            let (applied_at, effect) = match outcome {
                DrainOutcome::Applied { requested_at } => (requested_at, CommandEffect::Applied),
                DrainOutcome::AlreadyApplied { applied_at } => {
                    (applied_at, CommandEffect::AlreadyApplied)
                }
                DrainOutcome::AlreadyDraining { requested_at } => {
                    (requested_at, CommandEffect::AlreadyInTargetState)
                }
            };
            Ok(CommandApplied::of_effect(effect, applied_at))
        })
    }
}

/// Reads the registered versions of a workflow: all of them, or one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadRegisteredWorkflow {
    pub name: RegisteredName,
    pub version: Option<VersionNumber>,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadRegisteredWorkflow {}

impl CoreOperation for ReadRegisteredWorkflow {
    const CALL: CallName = CallName::RegisteredWorkflow;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES;);
    type Answer = RegisteredWorkflow;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Named(perennial_core_model::refusal::NamedTarget {
            kind: perennial_core_model::refusal::NameKind::Workflow,
            name: self.name.clone(),
        })
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, RegisteredWorkflow> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let read = read_registered_workflow(
                pools.main(),
                on.statement_log(),
                self.name.as_str(),
                self.version.map(VersionNumber::stored),
            )
            .await
            .map_err(|error| error.failure(&site))?;
            match read {
                RegisteredWorkflowRead::Found(workflow) => Ok(workflow),
                RegisteredWorkflowRead::NoSuchWorkflow { name } => Err(Failure::refused(
                    RefusalKind::Deploy(DeployCode::NameNeverRegistered),
                    &format!("no workflow named {name:?} is registered"),
                )),
                RegisteredWorkflowRead::NoSuchVersion { name, version } => Err(Failure::refused(
                    RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
                    &format!("workflow {name:?} has no registered version {version}"),
                )),
            }
        })
    }
}

/// Reads the database time (`perennial_now()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadDatabaseTime;

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadDatabaseTime {}

impl CoreOperation for ReadDatabaseTime {
    const CALL: CallName = CallName::DatabaseTime;
    const REFUSALS: &'static [RefusalCode] = SERVICE_CODES;
    type Answer = DateTime<Utc>;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, DateTime<Utc>> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            read_database_time(pools.main(), on.statement_log())
                .await
                .map_err(|error| error.failure(&site))
        })
    }
}
