//! The operator calls on the wire: the drain of a worker and its command
//! answer, the registered versions of a workflow, the replay test and the
//! live check.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::kit::{bounded_text, closed_choice, count, cut_text, StoredVersion, UnsignedCount};
use super::runs::QUARANTINE_TEXT_WIRE_MAXIMUM;
use crate::broker::ops::check_live::ShortSample;
use crate::broker::ops::database_time::read_database_time;
use crate::broker::ops::registered::{RegisteredVersion, RegisteredWorkflow};
use crate::broker::registries::{ExecutionMode, WorkflowForm};
use crate::broker::repeat::WorkerIdText;
use crate::catalog::{CodeEnum, DeployCode, InvalidCallCode};
use crate::check::{
    CheckProblem, CheckProblemCode, CheckSeverity, NoSourceCause, ProblemLocation,
    CHECK_PROBLEM_LIST_MAXIMUM, CHECK_REMEDY_MAXIMUM_BYTES, CHECK_TEXT_MAXIMUM_BYTES,
};
use crate::client::IdClock;
use crate::core::config::app_databases::APP_DATABASE_NAME_MAX_BYTES;
use crate::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, OPERATOR_REASON_MAXIMUM, QUEUE_NAME_MAX_BYTES,
};
use crate::core::history::identity::uuid7::{mint_task_id_at, Uuid7Error};
use crate::operations::commands::support::{invalid_call, read_site};
use crate::operations::commands::types::{
    CommandApplied, CommandEffect, CommandId, OperatorReason, VersionNumber,
};
use crate::operations::ops::check_live::LiveCheck;
use crate::operations::ops::replay_test::{
    ReplayCouldNotTestGroup, ReplayCouldNotTestReason, ReplayQuarantineGroup, ReplayReachedStep,
    ReplayReport, REPLAY_GROUP_SAMPLE, REPLAY_RUNS_MAXIMUM, REPLAY_RUNS_MINIMUM,
};
use crate::operations::ops::ReadDatabaseTime;
use crate::operations::wire::operation::{BuildContext, BuildFailure};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Int, Items, Text};
use crate::operations::wire::shape::{Presence, WireField, WireShape, WireType, WireVariant};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::operations::CallName;
use crate::refusal::{CallField, Failure, RefusalKind, RefusalOf, RegisteredName};
use crate::{wire_answer, wire_request, wire_union};

wire_request!(ReadDatabaseTime {});

/// The reason of an operator command on the wire: 1 to
/// [`OPERATOR_REASON_MAXIMUM`] bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReasonWire(pub OperatorReason);

impl WireShape for ReasonWire {
    const SHAPE: WireType = WireType::Text {
        max_bytes: OPERATOR_REASON_MAXIMUM,
    };
}

impl ReadWire for ReasonWire {
    /// Errors: `TEXT_SIZE_OUT_OF_RANGE` for an empty reason or a reason
    /// above its bound.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        OperatorReason::new(from.text()?.to_owned())
            .map(Self)
            .map_err(|error| from.refuse(error.invalid_call().0, error.to_string()))
    }
}

impl WriteWire for ReasonWire {
    fn write(&self, out: &mut WireOut) -> Value {
        self.0.write(out)
    }
}

/// The members of a `drain_worker` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainWorkerRequest {
    pub worker: WorkerIdText,
    pub reason: ReasonWire,
}

wire_request!(DrainWorkerRequest {
    worker: WorkerIdText => CallField::Worker,
    reason: ReasonWire => CallField::Reason,
});

/// The members of an `install_outbox` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallOutboxRequest {
    pub database: Text<APP_DATABASE_NAME_MAX_BYTES>,
}

wire_request!(InstallOutboxRequest {
    database: Text<APP_DATABASE_NAME_MAX_BYTES> => CallField::Database,
});

/// A new command id for the call `call`, minted from the clock of the run
/// ids of the client: the wall clock, or the database clock of a test
/// runtime.
///
/// Errors: the refusal of the database time read; the refusal
/// `CLIENT_CLOCK_SKEW_TOO_LARGE` for a clock outside the range of a UUIDv7.
pub async fn mint_command_id(
    call: CallName,
    context: &BuildContext<'_>,
) -> Result<CommandId, BuildFailure> {
    let minted = match context.facts.ids {
        IdClock::Wall => CommandId::mint().map_err(|error| clock_failure(&error))?,
        IdClock::DatabaseClock => {
            let site = read_site(call);
            let pools = context
                .connected
                .open_pools()
                .map_err(|error| error.failure(&site))?;
            let now = read_database_time(pools.main(), context.connected.statement_log())
                .await
                .map_err(|error| error.failure(&site))?;
            let id =
                mint_task_id_at(now.timestamp_millis()).map_err(|error| clock_failure(&error))?;
            match CommandId::new(id) {
                Ok(id) => id,
                Err(refused) => panic!("a minted UUIDv7 is a client UUIDv7, yet: {refused}"),
            }
        }
    };
    Ok(minted)
}

/// The failure of a command id that the clock cannot mint.
fn clock_failure(error: &Uuid7Error) -> Failure {
    match error {
        Uuid7Error::ClockOutOfRange => Failure::refused(
            RefusalKind::Deploy(DeployCode::ClientClockSkewTooLarge),
            &format!("the clock cannot mint a command id: {error}"),
        ),
        Uuid7Error::EntropyOutOfRange => {
            panic!("the entropy of a minted command id passed 62 bits: {error}")
        }
    }
}

closed_choice!(
    /// What a command did, as the core knows it.
    EffectWire(CommandEffect) {
        CommandEffect::Applied => "APPLIED",
        CommandEffect::AlreadyApplied => "ALREADY_APPLIED",
        CommandEffect::AlreadyInTargetState => "ALREADY_IN_TARGET_STATE",
    }
);

/// The largest workflow version on the wire, as a number.
const VERSION_NUMBER_MAXIMUM: i64 = VersionNumber::MAXIMUM as i64;

/// The most versions of one registered workflow.
const VERSIONS_MAXIMUM: usize = VersionNumber::MAXIMUM as usize;

/// A workflow version that a call names: 1 to [`VersionNumber::MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionWire(pub VersionNumber);

impl WireShape for VersionWire {
    const SHAPE: WireType = WireType::Integer {
        min: 1,
        max: VERSION_NUMBER_MAXIMUM,
    };
}

impl ReadWire for VersionWire {
    /// Errors: `COUNT_OUT_OF_RANGE` for a version outside 1 to the maximum.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = Int::<1, VERSION_NUMBER_MAXIMUM>::read(from)?;
        let refused = |detail: String| from.refuse(InvalidCallCode::CountOutOfRange, detail);
        let number = u16::try_from(number.0).map_err(|error| refused(error.to_string()))?;
        VersionNumber::new(number)
            .map(Self)
            .map_err(|error| refused(error.to_string()))
    }
}

impl WriteWire for VersionWire {
    fn write(&self, out: &mut WireOut) -> Value {
        self.0.write(out)
    }
}

/// The members of a `registered_workflow` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredWorkflowRequest {
    pub name: RegisteredName,
    pub version: Option<VersionWire>,
}

wire_request!(RegisteredWorkflowRequest {
    name: RegisteredName => CallField::Name,
    version: Option<VersionWire> => CallField::Version,
});

closed_choice!(
    /// The form of a workflow.
    FormWire(WorkflowForm) {
        WorkflowForm::Graph => "GRAPH",
        WorkflowForm::DurableFunction => "DURABLE_FUNCTION",
    }
);

closed_choice!(
    /// The execution mode of the wake-ups of a version.
    ExecutionWire(ExecutionMode) {
        ExecutionMode::Isolated => "ISOLATED",
        ExecutionMode::SharedAsync => "SHARED_ASYNC",
        ExecutionMode::SharedThread => "SHARED_THREAD",
    }
);

wire_answer!(RegisteredVersion {
    version: StoredVersion = |version| StoredVersion(version.version),
    queue: Text<QUEUE_NAME_MAX_BYTES> = |version| bounded_text(&version.queue),
    execution: ExecutionWire = |version| ExecutionWire(version.execution),
    registered_at: DateTime<Utc> = |version| version.registered_at,
});

wire_answer!(RegisteredWorkflow {
    name: Text<DEFINITION_NAME_MAX_BYTES> = |workflow| bounded_text(&workflow.name),
    form: FormWire = |workflow| FormWire(workflow.form),
    versions: Items<RegisteredVersion, VERSIONS_MAXIMUM> = |workflow| {
        Items(workflow.versions.clone())
    },
});

/// The fewest runs of a replay test on the wire.
const REPLAY_RUNS_WIRE_MINIMUM: i64 = REPLAY_RUNS_MINIMUM as i64;

/// The most runs of a replay test on the wire.
const REPLAY_RUNS_WIRE_MAXIMUM: i64 = REPLAY_RUNS_MAXIMUM as i64;

/// The most groups of a replay report: one for each replayed run.
const REPLAY_GROUPS_MAXIMUM: usize = REPLAY_RUNS_MAXIMUM as usize;

/// The members of a `replay_test` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayTestRequest {
    pub max_runs: Int<REPLAY_RUNS_WIRE_MINIMUM, REPLAY_RUNS_WIRE_MAXIMUM>,
}

wire_request!(ReplayTestRequest {
    max_runs: Int<REPLAY_RUNS_WIRE_MINIMUM, REPLAY_RUNS_WIRE_MAXIMUM> => CallField::MaxRuns,
});

impl ReplayTestRequest {
    /// The run count of the call.
    ///
    /// Errors: `COUNT_OUT_OF_RANGE` on `max_runs` for a count that is not a
    /// `u32` (the read bounds it, so this does not occur).
    pub fn max_runs(self) -> Result<u32, Failure> {
        u32::try_from(self.max_runs.0).map_err(|error| {
            invalid_call(
                InvalidCallCode::CountOutOfRange,
                CallField::MaxRuns,
                &error.to_string(),
            )
        })
    }
}

closed_choice!(
    /// Why a live run could not be replayed.
    CouldNotTestWire(ReplayCouldNotTestReason) {
        ReplayCouldNotTestReason::NoBodyInThisBuild => "NO_BODY_IN_THIS_BUILD",
        ReplayCouldNotTestReason::ReadFailed => "READ_FAILED",
        ReplayCouldNotTestReason::RunEndedDuringTest => "RUN_ENDED_DURING_TEST",
        ReplayCouldNotTestReason::BodyNewSegmentRefused => "BODY_NEW_SEGMENT_REFUSED",
        ReplayCouldNotTestReason::BodyWorkflowFailed => "BODY_WORKFLOW_FAILED",
        ReplayCouldNotTestReason::BodyCallInvalid => "BODY_CALL_INVALID",
        ReplayCouldNotTestReason::BodyCallDeferred => "BODY_CALL_DEFERRED",
        ReplayCouldNotTestReason::RecordUnreadable => "RECORD_UNREADABLE",
    }
);

wire_union!(ReplayReachedStep, "kind", {
    ReplayReachedStep::NoStepReached => "no_step_reached" {},
    ReplayReachedStep::Step(number) => "step" { number: UnsignedCount = count(*number) },
});

wire_answer!(ReplayQuarantineGroup {
    workflow_name: Text<DEFINITION_NAME_MAX_BYTES> = |group| bounded_text(&group.workflow_name),
    workflow_version: StoredVersion = |group| StoredVersion(group.workflow_version),
    first_difference: Text<QUARANTINE_TEXT_WIRE_MAXIMUM> = |group| {
        cut_text(&group.first_difference)
    },
    runs: Items<Uuid, REPLAY_GROUP_SAMPLE> = |group| Items(group.runs.clone()),
    total: UnsignedCount = |group| count(group.total),
});

wire_answer!(ReplayCouldNotTestGroup {
    workflow_name: Text<DEFINITION_NAME_MAX_BYTES> = |group| bounded_text(&group.workflow_name),
    workflow_version: StoredVersion = |group| StoredVersion(group.workflow_version),
    step: ReplayReachedStep = |group| group.step,
    reason: CouldNotTestWire = |group| CouldNotTestWire(group.reason),
    runs: Items<Uuid, REPLAY_GROUP_SAMPLE> = |group| Items(group.runs.clone()),
    total: UnsignedCount = |group| count(group.total),
});

wire_answer!(ReplayReport {
    tested: UnsignedCount = |report| count(report.tested),
    not_tested: UnsignedCount = |report| count(report.not_tested),
    groups: Items<ReplayQuarantineGroup, REPLAY_GROUPS_MAXIMUM> = |report| {
        Items(report.groups.clone())
    },
    could_not_test: Items<ReplayCouldNotTestGroup, REPLAY_GROUPS_MAXIMUM> = |report| {
        Items(report.could_not_test.clone())
    },
});

closed_choice!(
    /// Whether a problem blocks a check.
    SeverityWire(CheckSeverity) {
        CheckSeverity::Problem => "PROBLEM",
        CheckSeverity::Finding => "FINDING",
    }
);

/// The count of the check problem codes.
const CHECK_CODE_COUNT: usize = <CheckProblemCode as CodeEnum>::VARIANTS.len();

/// The wire text of every check problem code, in the order of the catalog.
const CHECK_CODE_TEXTS: [&str; CHECK_CODE_COUNT] = {
    let members = <CheckProblemCode as CodeEnum>::CATALOG.members;
    let mut texts = [""; CHECK_CODE_COUNT];
    let mut index = 0;
    while index < CHECK_CODE_COUNT {
        texts[index] = members[index].value;
        index += 1;
    }
    texts
};

/// A check problem code on the wire: its catalog text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckCodeWire(pub CheckProblemCode);

impl WireShape for CheckCodeWire {
    const SHAPE: WireType = WireType::Choice(&CHECK_CODE_TEXTS);
}

impl WriteWire for CheckCodeWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.wire_value().to_owned())
    }
}

/// The wire texts of the causes of a problem with no source.
const NO_SOURCE_CAUSE_TEXTS: [&str; 5] = [
    "SERVER_SETTING",
    "RUNTIME_STATE",
    "REMOVED_FROM_THIS_BUILD",
    "BUILD_SETTING",
    "NOT_CAPTURED",
];

const AT_SOURCE_FIELDS: &[WireField] = &[
    WireField {
        name: "file",
        ty: WireType::Text {
            max_bytes: CHECK_TEXT_MAXIMUM_BYTES,
        },
        presence: Presence::Required,
    },
    WireField {
        name: "line",
        ty: WireType::Integer {
            min: 1,
            max: 4_294_967_295,
        },
        presence: Presence::Required,
    },
    WireField {
        name: "column",
        ty: WireType::Integer {
            min: 1,
            max: 4_294_967_295,
        },
        presence: Presence::Required,
    },
];

const NO_SOURCE_FIELDS: &[WireField] = &[WireField {
    name: "cause",
    ty: WireType::Choice(&NO_SOURCE_CAUSE_TEXTS),
    presence: Presence::Required,
}];

const PROBLEM_LOCATION_VARIANTS: &[WireVariant] = &[
    WireVariant {
        tag: "AT_SOURCE",
        fields: AT_SOURCE_FIELDS,
    },
    WireVariant {
        tag: "NO_SOURCE",
        fields: NO_SOURCE_FIELDS,
    },
];

impl WireShape for ProblemLocation {
    const SHAPE: WireType = WireType::Tagged {
        tag: "kind",
        variants: PROBLEM_LOCATION_VARIANTS,
    };
}

impl WriteWire for ProblemLocation {
    fn write(&self, out: &mut WireOut) -> Value {
        let mut members = serde_json::Map::new();
        match self {
            ProblemLocation::AtSource(source) => {
                members.insert("kind".to_owned(), Value::String("AT_SOURCE".to_owned()));
                members.insert(
                    "file".to_owned(),
                    bounded_text::<CHECK_TEXT_MAXIMUM_BYTES>(source.file()).write(out),
                );
                members.insert("line".to_owned(), Value::from(source.line()));
                members.insert("column".to_owned(), Value::from(source.column()));
            }
            ProblemLocation::NoSource(cause) => {
                members.insert("kind".to_owned(), Value::String("NO_SOURCE".to_owned()));
                members.insert(
                    "cause".to_owned(),
                    Value::String(cause_text(*cause).to_owned()),
                );
            }
        }
        Value::Object(members)
    }
}

/// The wire text of a no-source cause. Pure.
const fn cause_text(cause: NoSourceCause) -> &'static str {
    match cause {
        NoSourceCause::ServerSetting => NO_SOURCE_CAUSE_TEXTS[0],
        NoSourceCause::RuntimeState => NO_SOURCE_CAUSE_TEXTS[1],
        NoSourceCause::RemovedFromThisBuild => NO_SOURCE_CAUSE_TEXTS[2],
        NoSourceCause::BuildSetting => NO_SOURCE_CAUSE_TEXTS[3],
        NoSourceCause::NotCaptured => NO_SOURCE_CAUSE_TEXTS[4],
    }
}

wire_answer!(CheckProblem {
    code: CheckCodeWire = |problem| CheckCodeWire(problem.code),
    severity: SeverityWire = |problem| SeverityWire(problem.severity),
    subject: Text<CHECK_TEXT_MAXIMUM_BYTES> = |problem| bounded_text(problem.subject.as_str()),
    detail: Text<CHECK_TEXT_MAXIMUM_BYTES> = |problem| bounded_text(problem.detail.as_str()),
    location: ProblemLocation = |problem| problem.location.clone(),
    remedy: Text<CHECK_REMEDY_MAXIMUM_BYTES> = |problem| bounded_text(problem.remedy()),
});

wire_answer!(ShortSample {
    values_of: Text<CHECK_TEXT_MAXIMUM_BYTES> = |sample| cut_text(&sample.values_of),
    judged: UnsignedCount = |sample| size_count(sample.judged),
    wanted: UnsignedCount = |sample| size_count(sample.wanted),
    rows_read: UnsignedCount = |sample| {
        count(u32::try_from(sample.rows_read).unwrap_or(u32::MAX))
    },
});

/// A number of values of a sample, which its size bounds far below `u32`.
fn size_count(values: usize) -> UnsignedCount {
    count(u32::try_from(values).unwrap_or(u32::MAX))
}

wire_union!(LiveCheck, "kind", {
    LiveCheck::Passed(passed, reach) => "passed" {
        definitions: UnsignedCount = count(passed.definitions),
        builders_run: UnsignedCount = count(passed.builders_run),
        installation: Text<CHECK_TEXT_MAXIMUM_BYTES> = {
            bounded_text(&reach.installation.to_string())
        },
        short_samples: Items<ShortSample, CHECK_PROBLEM_LIST_MAXIMUM> = {
            Items(reach.short_samples.clone())
        },
    },
    LiveCheck::Problems(found, reach) => "problems" {
        problems: Items<CheckProblem, CHECK_PROBLEM_LIST_MAXIMUM> = {
            Items(found.problems.problems().to_vec())
        },
        installation: Text<CHECK_TEXT_MAXIMUM_BYTES> = {
            bounded_text(&reach.installation.to_string())
        },
        short_samples: Items<ShortSample, CHECK_PROBLEM_LIST_MAXIMUM> = {
            Items(reach.short_samples.clone())
        },
    },
});

wire_union!(
    crate::operations::ops::OutboxInstallAnswer,
    "kind",
    {
        crate::operations::ops::OutboxInstallAnswer::Installed => "installed" {},
        crate::operations::ops::OutboxInstallAnswer::AlreadyCurrent => "already_current" {},
    }
);

#[cfg(test)]
mod could_not_test_tests {
    use super::*;
    use crate::operations::wire::shape::{WireShape, WireType};
    use crate::operations::wire::write::{WireOut, WriteWire};

    /// Each reason of a group that could not be tested has its own wire text,
    /// and the choice of the wire shape lists exactly those texts.
    #[test]
    fn each_reason_of_a_group_that_could_not_be_tested_has_its_own_wire_text() {
        let cases = [
            (
                ReplayCouldNotTestReason::NoBodyInThisBuild,
                "NO_BODY_IN_THIS_BUILD",
            ),
            (ReplayCouldNotTestReason::ReadFailed, "READ_FAILED"),
            (
                ReplayCouldNotTestReason::RunEndedDuringTest,
                "RUN_ENDED_DURING_TEST",
            ),
            (
                ReplayCouldNotTestReason::BodyNewSegmentRefused,
                "BODY_NEW_SEGMENT_REFUSED",
            ),
            (
                ReplayCouldNotTestReason::BodyWorkflowFailed,
                "BODY_WORKFLOW_FAILED",
            ),
            (
                ReplayCouldNotTestReason::BodyCallInvalid,
                "BODY_CALL_INVALID",
            ),
            (
                ReplayCouldNotTestReason::BodyCallDeferred,
                "BODY_CALL_DEFERRED",
            ),
            (
                ReplayCouldNotTestReason::RecordUnreadable,
                "RECORD_UNREADABLE",
            ),
        ];
        let WireType::Choice(listed) = CouldNotTestWire::SHAPE else {
            panic!("the reason is a closed choice");
        };
        assert_eq!(listed.len(), cases.len());
        for (reason, text) in cases {
            let written = CouldNotTestWire(reason).write(&mut WireOut::new());
            assert_eq!(written, Value::String(text.to_owned()), "{reason:?}");
            assert!(listed.contains(&text), "{text} is not in the choice");
        }
    }
}
