//! What a build of a creating call reads and makes before the prepare step:
//! the id of a retention class, the location of a workflow run, the run ids of
//! a client whose ids come from the database clock, and the prepare settings.
//!
//! Each function reads at most one registry row or one run location; none
//! writes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use uuid::Uuid;

use crate::broker::core_rows::{checkout_batch, column, first_row, query_on};
use crate::broker::ops::database_time::read_database_time;
use crate::broker::registries::{RetentionFamily, RetentionKind};
use crate::broker::workflow_reads::{
    locate_workflow_run, WorkflowAbsenceReason, WorkflowReadOutcome, WorkflowRunLocation,
};
use crate::catalog::DeployCode;
use crate::check::CheckedClient;
use crate::client::{Connected, IdClock, SendsAndStarts};
use crate::core::history::enqueue::{PrepareSendConfig, SendValidationError};
use crate::core::history::identity::uuid7::{mint_task_id_at, mint_workflow_id, Uuid7Error};
use crate::db::{ParameterType, TypedStatement};
use crate::operations::wire::families::sends::values::RetentionWire;
use crate::operations::wire::operation::BuildContext;
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, HorsiesDefect, RefusalKind,
    RefusalOf, WorkflowRunId,
};
use crate::workflow_engine::start::PrepareWorkflowStartConfig;

/// The class of a period retention of a family.
static PERIOD_CLASS: TypedStatement = TypedStatement::new(
    "wire_retention_period_class",
    "SELECT retention_class_id FROM horsies.horsies_retention_classes \
     WHERE family = $1 AND kind = $2 AND period_days = $3",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

/// The forever class of a family.
static FOREVER_CLASS: TypedStatement = TypedStatement::new(
    "wire_retention_forever_class",
    "SELECT retention_class_id FROM horsies.horsies_retention_classes \
     WHERE family = $1 AND kind = $2",
    &[ParameterType::Int2, ParameterType::Int2],
);

/// The site of a read of a build: it writes nothing.
pub(crate) fn build_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The id of the retention class of `family` that `retention` names, read
/// from the registry.
///
/// Errors: `DeployError(RETENTION_CLASS_NOT_REGISTERED)` when no worker
/// registered the class; the failure of the read.
pub(crate) async fn retention_class_id(
    on: &Connected,
    call: CallName,
    family: RetentionFamily,
    retention: RetentionWire,
) -> Result<i16, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let family_code = family.as_i16();
    let kind = match retention {
        RetentionWire::Days(days) => RetentionKind::Period { days: days.get() },
        RetentionWire::Forever => RetentionKind::Forever,
    };
    let kind_code = kind.code();
    let period_days = kind.period_days();
    let statement = match period_days {
        Some(_) => &PERIOD_CLASS,
        None => &FOREVER_CLASS,
    };
    let mut connection = checkout_batch(pool, statement, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let bound = match &period_days {
        Some(days) => statement
            .bind()
            .value(&family_code)
            .value(&kind_code)
            .value(days)
            .finish(),
        None => statement
            .bind()
            .value(&family_code)
            .value(&kind_code)
            .finish(),
    };
    let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(Failure::refused(
            RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered),
            &format!("no worker registered the {family:?} retention {retention:?}"),
        ));
    };
    column(&row, statement, "retention_class_id").map_err(|error| error.failure(&site))
}

/// The workflow class of the lowest id.
static FIRST_WORKFLOW_CLASS: TypedStatement = TypedStatement::new(
    "wire_first_workflow_class",
    "SELECT retention_class_id FROM horsies.horsies_retention_classes \
     WHERE family = $1 ORDER BY retention_class_id LIMIT 1",
    &[ParameterType::Int2],
);

/// The retention class of the row that holds a call about a workflow run that
/// the call did not find: the workflow class of the lowest id. The class of
/// the run is not known (the run may start in the caller's own transaction),
/// and a held call needs a registered workflow class to take its id range.
///
/// Errors: `DeployError(RETENTION_CLASS_NOT_REGISTERED)` when no worker
/// registered a workflow class; the failure of the read.
pub(crate) async fn holding_class_of_workflow_calls(
    on: &Connected,
    call: CallName,
) -> Result<i16, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let family_code = RetentionFamily::Workflow.as_i16();
    let mut connection = checkout_batch(pool, &FIRST_WORKFLOW_CLASS, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let bound = FIRST_WORKFLOW_CLASS.bind().value(&family_code).finish();
    let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(Failure::refused(
            RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered),
            "no worker registered a workflow retention class",
        ));
    };
    column(&row, &FIRST_WORKFLOW_CLASS, "retention_class_id").map_err(|error| error.failure(&site))
}

/// The ids of the retention classes of `family` that `retentions` name, in
/// the order of `retentions`: one read for each distinct retention (at most
/// one for each item of a batch).
///
/// Errors: as [`retention_class_id`].
pub(crate) async fn retention_class_ids(
    on: &Connected,
    call: CallName,
    family: RetentionFamily,
    retentions: &[RetentionWire],
) -> Result<Vec<i16>, Failure> {
    let mut read: HashMap<RetentionWire, i16> = HashMap::new();
    let mut ids = Vec::with_capacity(retentions.len());
    for retention in retentions {
        let id = match read.get(retention) {
            Some(id) => *id,
            None => {
                let id = retention_class_id(on, call, family, *retention).await?;
                let _earlier: Option<i16> = read.insert(*retention, id);
                id
            }
        };
        ids.push(id);
    }
    Ok(ids)
}

/// Where the workflow run `run` lives: its retention class.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention` or
/// `RunNotFoundMayStillCommit` for a run that the read does not find; the
/// failure of the read.
pub(crate) async fn workflow_location(
    on: &Connected,
    call: CallName,
    run: WorkflowRunId,
) -> Result<WorkflowRunLocation, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let found = locate_workflow_run(pools.main(), on.statement_log(), run.uuid())
        .await
        .map_err(|error| error.failure(&site))?;
    match found {
        WorkflowReadOutcome::Found(location) => Ok(location),
        WorkflowReadOutcome::Absent(reason) => {
            let detail = format!("no workflow run {} is found", run.uuid());
            let kind = match reason {
                WorkflowAbsenceReason::RunNotFound => RefusalKind::RunNotFound,
                WorkflowAbsenceReason::RunDroppedByRetention => RefusalKind::RunDroppedByRetention,
                WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                    RefusalKind::RunNotFoundMayStillCommit
                }
            };
            Err(Failure::refused(kind, &detail))
        }
    }
}

/// Where the run ids of a call come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdSource {
    /// The wall clock: an id that the call does not name is minted by the
    /// prepare step.
    Wall,
    /// The database clock: ids are minted at `horsies_now()`, in
    /// milliseconds since the epoch.
    DatabaseNow { millis: i64 },
}

/// The source of the run ids of the client of `context`. A client on the
/// database clock reads `horsies_now()` once.
///
/// Errors: the failure of the read of the clock.
pub(crate) async fn id_source(
    context: &BuildContext<'_>,
    call: CallName,
) -> Result<IdSource, Failure> {
    match context.ids {
        IdClock::Wall => Ok(IdSource::Wall),
        IdClock::DatabaseClock => {
            let site = build_site(call);
            let pools = context
                .connected
                .open_pools()
                .map_err(|error| error.failure(&site))?;
            let now = read_database_time(pools.main(), context.connected.statement_log())
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(IdSource::DatabaseNow {
                millis: now.timestamp_millis(),
            })
        }
    }
}

impl IdSource {
    /// The run id of an item: `given`, or none (the prepare step mints it from
    /// the wall clock), or one minted at the database clock.
    ///
    /// Errors: [`Uuid7Error`] for a clock outside the range of an id.
    pub(crate) fn item_id(self, given: Option<Uuid>) -> Result<Option<Uuid>, Uuid7Error> {
        match (given, self) {
            (Some(id), IdSource::Wall | IdSource::DatabaseNow { .. }) => Ok(Some(id)),
            (None, IdSource::Wall) => Ok(None),
            (None, IdSource::DatabaseNow { millis }) => mint_task_id_at(millis).map(Some),
        }
    }

    /// An id that the call needs before its prepare step: `given`, or one
    /// minted from the clock of the client.
    ///
    /// Errors: [`Uuid7Error`] for a clock outside the range of an id.
    pub(crate) fn required_id(self, given: Option<Uuid>) -> Result<Uuid, Uuid7Error> {
        match (given, self) {
            (Some(id), IdSource::Wall | IdSource::DatabaseNow { .. }) => Ok(id),
            (None, IdSource::Wall) => mint_workflow_id(),
            (None, IdSource::DatabaseNow { millis }) => mint_task_id_at(millis),
        }
    }
}

/// The failure of an id that the clock could not mint.
pub(crate) fn mint_failure(error: Uuid7Error, call: CallName) -> Failure {
    SendValidationError::IdGenerationFailed(error).failure(&build_site(call))
}

/// The stored value limit of the checked definitions, in bytes.
fn stored_value_limit(checked: &CheckedClient) -> usize {
    let limit = checked.definitions().cluster_settings.stored_value_limit;
    match usize::try_from(limit) {
        Ok(bytes) => bytes,
        Err(_) => HorsiesDefect {
            subject: DefectSubject::Component(CoreComponent::Dispatch),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::ConstantOutsideItsBound,
            },
        }
        .raise(),
    }
}

/// Whether the client runs the creating calls.
fn sends_and_starts_enabled(checked: &CheckedClient) -> bool {
    match checked.config().sends_and_starts() {
        SendsAndStarts::Allowed => true,
        SendsAndStarts::TurnedOff => false,
    }
}

/// The settings of the prepare step of a task send: the codec of the client,
/// the stored value limit and the sends and starts rule of its check.
pub(crate) fn send_config<'a>(context: &'a BuildContext<'a>) -> PrepareSendConfig<'a> {
    PrepareSendConfig {
        codec: Some(context.connected.codec().as_ref()),
        stored_value_limit: stored_value_limit(context.checked),
        sends_and_starts_enabled: sends_and_starts_enabled(context.checked),
    }
}

/// The settings of the prepare step of a workflow start.
pub(crate) fn start_config<'a>(context: &'a BuildContext<'a>) -> PrepareWorkflowStartConfig<'a> {
    PrepareWorkflowStartConfig {
        codec: Some(context.connected.codec().as_ref()),
        stored_value_limit: stored_value_limit(context.checked),
        sends_and_starts_enabled: sends_and_starts_enabled(context.checked),
    }
}
