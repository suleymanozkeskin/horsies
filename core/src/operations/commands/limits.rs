//! The run limit operations: set the live bound, read the state of a limit,
//! and list the runs under a limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;

use crate::broker::ops::limits::{
    list_limit_runs, LimitRunsError, LimitRunsPage, LimitRunsRead, LimitRunsRequest,
};
use crate::broker::registries::RunLimitWhenFull;
use crate::broker::run_limits::{
    read_holders_over_maximum, read_run_limit_facts, set_max_open, RunLimitError,
    SetMaxOpenOutcome, SetMaxOpenRequest,
};
use crate::catalog::{DeployCode, InvalidCallCode};
use crate::client::Connected;
use crate::operations::commands::lost::{member, LostCommandName};
use crate::operations::commands::refusal_sets::{refusal_set, INFRASTRUCTURE_CODES};
use crate::operations::commands::support::{
    command_record, command_site, invalid_call, open_pools, read_site, record_lost_to_retention,
};
use crate::operations::commands::types::{CommandId, MaxOpen, OperatorReason};
use crate::operations::ops::public_runs::PublicLimitRunsPage;
use crate::operations::{
    sealed, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, NameKind, NamedTarget,
    RefusalCode, RefusalKind, RefusalOf, RegisteredName, SubjectTarget,
};

fn limit_target(limit: &RegisteredName) -> SubjectTarget {
    SubjectTarget::Named(NamedTarget {
        kind: NameKind::RunLimit,
        name: limit.clone(),
    })
}

fn not_registered(detail: &str) -> Failure {
    Failure::refused(
        RefusalKind::Deploy(DeployCode::RunLimitNotRegistered),
        detail,
    )
}

impl RefusalOf for RunLimitError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            RunLimitError::MaxOpenOutOfRange { .. }
            | RunLimitError::InvalidLimitName { .. }
            | RunLimitError::InvalidOperatorReason { .. }
            | RunLimitError::InvalidCommandId { .. } => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::TypedValueRefusedByBroker,
                },
                CoreComponent::Conversion,
            ),
            RunLimitError::NotRegistered { .. } => not_registered(&detail),
            RunLimitError::RequestRecordLostToRetention { .. } => {
                record_lost_to_retention(None, &detail)
            }
            RunLimitError::CommandIdReused { .. } => {
                Failure::refused(RefusalKind::CommandIdReused, &detail)
            }
            RunLimitError::OutcomeUnknown { source, .. } => source.failure(site),
            RunLimitError::Broker(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for LimitRunsError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            LimitRunsError::Broker(broker) => broker.failure(site),
            LimitRunsError::KeyValue(_) => invalid_call(
                InvalidCallCode::TextFormMalformed,
                CallField::Key,
                "the limit key text cannot be written as a JSON string",
            ),
        }
    }
}

/// What `set_max_open` answers: v9 `MaxOpenChanged`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaxOpenChanged {
    /// The live bound after the command.
    pub max_open: MaxOpen,
    /// The holders above the new bound: they keep their places until they end.
    /// A count above 32 bits cannot be: a holder is a run that holds a place
    /// of a limit of at most `RUN_LIMIT_MAXIMUM` places in each key.
    pub holders_above: u32,
    pub effect: crate::operations::commands::types::CommandEffect,
}

/// Sets the live bound of a run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetMaxOpen {
    pub limit: RegisteredName,
    pub max_open: MaxOpen,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for SetMaxOpen {}

impl CoreOperation for SetMaxOpen {
    const CALL: CallName = CallName::SetMaxOpen;
    const REFUSALS: &'static [RefusalCode] =
        refusal_set!(INFRASTRUCTURE_CODES; OutcomeUnknown, CommandIdReused);
    type Answer = MaxOpenChanged;

    fn target(&self) -> SubjectTarget {
        limit_target(&self.limit)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::SetMaxOpen.as_str(),
            json!({
                member::LIMIT: self.limit.as_str(),
                member::MAX_OPEN: self.max_open.get(),
                member::COMMAND_ID: self.command_id.uuid(),
                member::REASON: self.reason.as_str(),
            }),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, MaxOpenChanged> {
        Box::pin(self.set(on))
    }
}

impl SetMaxOpen {
    async fn set(self, on: &Connected) -> Result<MaxOpenChanged, Failure> {
        use crate::operations::commands::types::CommandEffect;
        let site = command_site(Self::CALL, self.lost_reply());
        let pools = open_pools(on, &site)?;
        let log = on.statement_log();
        let request = SetMaxOpenRequest {
            command_id: self.command_id.uuid(),
            limit_name: self.limit.as_str().to_owned(),
            new_max_open: self.max_open.stored(),
            operator_reason: self.reason.as_str().to_owned(),
        };
        let outcome = set_max_open(pools.main(), log, &request)
            .await
            .map_err(|error| error.failure(&site))?;
        let (run_limit_id, max_open, over, effect) = match outcome {
            SetMaxOpenOutcome::Applied {
                run_limit_id,
                new_max_open,
                holders_over_new_maximum,
                ..
            } => (
                run_limit_id,
                new_max_open,
                Some(holders_over_new_maximum),
                CommandEffect::Applied,
            ),
            SetMaxOpenOutcome::AlreadyInTargetState {
                run_limit_id,
                max_open,
            } => (
                run_limit_id,
                max_open,
                None,
                CommandEffect::AlreadyInTargetState,
            ),
            SetMaxOpenOutcome::AlreadyApplied {
                run_limit_id,
                new_max_open,
                ..
            } => (
                run_limit_id,
                new_max_open,
                None,
                CommandEffect::AlreadyApplied,
            ),
        };
        let holders_above = match over {
            Some(count) => holders_over_of(count)?,
            None => read_holders_over_maximum(pools.main(), log, run_limit_id, max_open)
                .await
                .map_err(|error| error.failure(&site))?,
        };
        let holders_above = holders_above_of(holders_above)?;
        Ok(MaxOpenChanged {
            max_open: bound_of(max_open)?,
            holders_above,
            effect,
        })
    }
}

/// The count of holders above the new bound at the width of v9. A count
/// above 32 bits is a defect: the command committed, and no count of holders
/// can pass the places of the keys of one limit.
pub(super) fn holders_above_of(count: u64) -> Result<u32, Failure> {
    u32::try_from(count).map_err(|_| holders_count_defect())
}

/// The count of holders that the apply of a command counted above the new
/// bound. A negative count is a defect, never zero holders. Pure.
pub(super) fn holders_over_of(count: i64) -> Result<u64, Failure> {
    u64::try_from(count).map_err(|_| holders_count_defect())
}

/// The defect of a count of holders that no count can be: negative, or above
/// 32 bits. Pure.
fn holders_count_defect() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: crate::refusal::StoredWhat::RowShape,
        },
        CoreComponent::Conversion,
    )
}

/// The stored bound as a [`MaxOpen`]: the table CHECK keeps it in range.
fn bound_of(stored: i32) -> Result<MaxOpen, Failure> {
    u32::try_from(stored)
        .ok()
        .and_then(|bound| MaxOpen::new(bound).ok())
        .ok_or_else(|| {
            defect(
                DefectCause::StoredValueCorrupt {
                    what: crate::refusal::StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            )
        })
}

/// The state of a run limit: v9 `RunLimitState`. `initial_max_open` is the
/// seed that the first registration of the limit wrote; it never changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLimitState {
    pub max_open: MaxOpen,
    pub initial_max_open: MaxOpen,
    pub when_full: RunLimitWhenFull,
}

/// Reads the state of a run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadLimitState {
    pub limit: RegisteredName,
}

impl sealed::Sealed for ReadLimitState {}

impl CoreOperation for ReadLimitState {
    const CALL: CallName = CallName::LimitState;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES;);
    type Answer = RunLimitState;

    fn target(&self) -> SubjectTarget {
        limit_target(&self.limit)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, RunLimitState> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let facts = read_run_limit_facts(pools.main(), on.statement_log(), self.limit.as_str())
                .await
                .map_err(|error| error.failure(&site))?;
            match facts {
                Some(facts) => Ok(RunLimitState {
                    max_open: bound_of(facts.max_open)?,
                    initial_max_open: bound_of(facts.initial_max_open)?,
                    when_full: facts.when_full,
                }),
                None => Err(not_registered("no run limit has this name")),
            }
        })
    }
}

/// Lists the runs that hold or wait for a place under a run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListLimitRuns {
    pub request: LimitRunsRequest,
}

impl sealed::Sealed for ListLimitRuns {}

impl CoreOperation for ListLimitRuns {
    const CALL: CallName = CallName::LimitRuns;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES;);
    type Answer = PublicLimitRunsPage;

    fn target(&self) -> SubjectTarget {
        members_target(&self.request)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, PublicLimitRunsPage> {
        Box::pin(async move {
            let page = limit_members(on, &self.request, &read_site(Self::CALL)).await?;
            Ok(PublicLimitRunsPage::from(&page))
        })
    }
}

/// [`ListLimitRuns`] with the time of each held place, for the web: the
/// answer of the client API has no time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListLimitMembers {
    pub request: LimitRunsRequest,
}

impl sealed::Sealed for ListLimitMembers {}

impl CoreOperation for ListLimitMembers {
    const CALL: CallName = ListLimitRuns::CALL;
    const REFUSALS: &'static [RefusalCode] = ListLimitRuns::REFUSALS;
    type Answer = LimitRunsPage;

    fn target(&self) -> SubjectTarget {
        members_target(&self.request)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, LimitRunsPage> {
        Box::pin(async move { limit_members(on, &self.request, &read_site(Self::CALL)).await })
    }
}

fn members_target(request: &LimitRunsRequest) -> SubjectTarget {
    match RegisteredName::new(request.limit_name.clone()) {
        Ok(name) => limit_target(&name),
        Err(_) => SubjectTarget::NoTarget,
    }
}

/// Reads the page of `request`, with the refusals of the two list operations.
async fn limit_members(
    on: &Connected,
    request: &LimitRunsRequest,
    site: &CallSite,
) -> Result<LimitRunsPage, Failure> {
    let pools = open_pools(on, site)?;
    let read = list_limit_runs(pools.main(), on.statement_log(), request)
        .await
        .map_err(|error| error.failure(site))?;
    match read {
        LimitRunsRead::Page(page) => Ok(page),
        LimitRunsRead::NoSuchLimit { .. } => Err(not_registered("no run limit has this name")),
        LimitRunsRead::LimitHasNoKeyField { .. } => Err(invalid_call(
            InvalidCallCode::RunLimitHasNoKeyField,
            CallField::Key,
            "the run limit is not keyed by an input field",
        )),
        LimitRunsRead::LimitNotKeyedByCreatingRun { .. } => Err(invalid_call(
            InvalidCallCode::RunLimitNotKeyedByCreatingRun,
            CallField::Key,
            "the run limit is not keyed by the creating run",
        )),
    }
}
