//! The bounded values of a command request, read into the typed values of the
//! core at the boundary, and the id of a new command.
//!
//! A value outside its bound is the refusal `InvalidCall` with the code and
//! the argument that the `*Refused::invalid_call()` of its core type names.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use perennial_core_store::broker::wire_forms::commands_values::refused_as;

use std::time::Duration;

use serde_json::{json, Value};

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::support::{open_pools, read_site};
use crate::operations::commands::types::{
    CommandId, EndWindow, EndWindowRefused, MaxOpen, MaxOpenRefused, OperatorReason,
};
use crate::operations::wire::operation::{BuildContext, BuildFailure};
use crate::operations::{prepare::refusal_at_prepare, CoreOperation};
use perennial_core_model::catalog::{EndingTaskPolicy, InvalidCallCode};
use perennial_core_model::core::defaults::{OPERATOR_REASON_MAXIMUM, RUN_LIMIT_MAXIMUM};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::refusal::{
    CallField, Failure, NameKind, NamedTarget, RefusalKind, RegisteredName, SubjectTarget,
};
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader};
use perennial_core_model::wire::shape::{WireShape, WireType, JSON_INTEGER_MAXIMUM};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::schedules::ScheduleDeadline;
use perennial_core_store::broker::task_run_cancel::CancelScope;

/// The largest run limit bound, as the wire integer holds it.
const MAX_OPEN_MAXIMUM: i64 = RUN_LIMIT_MAXIMUM as i64;

/// The longest duration that a JSON integer of microseconds holds (about 285
/// years). v9 states no maximum for an end window or a deadline after a fire
/// time; the wire integer is the bound.
pub const DURATION_MICROS_MAXIMUM: i64 = JSON_INTEGER_MAXIMUM;

impl WireShape for OperatorReason {
    const SHAPE: WireType = WireType::Text {
        max_bytes: OPERATOR_REASON_MAXIMUM,
    };
}

impl ReadWire for OperatorReason {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        OperatorReason::new(from.text()?.to_owned())
            .map_err(|refused| refused_as(from, refused.invalid_call(), refused))
    }
}

impl WriteWire for OperatorReason {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}

impl WireShape for MaxOpen {
    const SHAPE: WireType = WireType::Integer {
        min: 1,
        max: MAX_OPEN_MAXIMUM,
    };
}

impl ReadWire for MaxOpen {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        // A number outside 32 bits is refused as the largest 32-bit number is.
        let given = u32::try_from(number).unwrap_or(u32::MAX);
        MaxOpen::new(given).map_err(|refused: MaxOpenRefused| {
            refused_as(
                from,
                refused.invalid_call(),
                format!("max_open {number} is outside 1..={MAX_OPEN_MAXIMUM}"),
            )
        })
    }
}

impl WriteWire for MaxOpen {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.get())
    }
}

/// The microseconds at `from` as a length of time, or the count when it is
/// below zero.
fn micros_at(from: &Reader<'_>) -> Result<Result<Duration, i64>, ReadFailure> {
    Ok(from.length_micros()?.map(Duration::from_micros))
}

/// The wire integer of `duration`: whole microseconds. A length above the wire
/// maximum is written as it is (above `i64::MAX` as `i64::MAX`), and the reader
/// refuses it: no length is changed into one inside the bound. Pure.
pub fn micros_json(duration: Duration) -> Value {
    json!(i64::try_from(duration.as_micros()).unwrap_or(i64::MAX))
}

impl WireShape for EndWindow {
    const SHAPE: WireType = WireType::Micros {
        min: 1,
        max: DURATION_MICROS_MAXIMUM,
    };
}

impl ReadWire for EndWindow {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let refused = |refused: EndWindowRefused| refused_as(from, refused.invalid_call(), refused);
        match micros_at(from)? {
            Ok(window) => EndWindow::new(window).map_err(refused),
            // A window below zero is refused as a window of zero is.
            Err(_) => Err(refused(EndWindowRefused::NotAboveZero)),
        }
    }
}

impl WriteWire for EndWindow {
    fn write(&self, _out: &mut WireOut) -> Value {
        micros_json(self.get())
    }
}

/// The deadline of the runs of a task schedule after each fire time: above 0,
/// with no maximum below [`DURATION_MICROS_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadlineAfter(pub ScheduleDeadline);

impl WireShape for DeadlineAfter {
    const SHAPE: WireType = WireType::Micros {
        min: 1,
        max: DURATION_MICROS_MAXIMUM,
    };
}

impl ReadWire for DeadlineAfter {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let refusal = (InvalidCallCode::DurationOutOfRange, CallField::StartWithin);
        match micros_at(from)? {
            Ok(after) => ScheduleDeadline::new(after)
                .map(Self)
                .map_err(|refused| refused_as(from, refusal, refused)),
            Err(_) => Err(refused_as(from, refusal, "a deadline after is above 0")),
        }
    }
}

impl WriteWire for DeadlineAfter {
    fn write(&self, _out: &mut WireOut) -> Value {
        micros_json(self.0.get())
    }
}

/// The newest missed fire times that a catch-up fires: 1 to the largest
/// `integer` (the stored column; v9 states no maximum).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatchUp(pub(crate) i32);

/// The largest catch-up: the stored column is an `integer`.
const CATCH_UP_MAXIMUM: i64 = i32::MAX as i64;

impl WireShape for CatchUp {
    const SHAPE: WireType = WireType::Integer {
        min: 1,
        max: CATCH_UP_MAXIMUM,
    };
}

impl ReadWire for CatchUp {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        match i32::try_from(number) {
            Ok(value) if value >= 1 => Ok(Self(value)),
            Ok(_) | Err(_) => Err(from.refuse(
                InvalidCallCode::CountOutOfRange,
                format!("catch_up {number} is outside 1..={CATCH_UP_MAXIMUM}"),
            )),
        }
    }
}

impl WriteWire for CatchUp {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// The member that names the variant of a tagged request record.
pub const TAG: &str = "kind";

/// The object of the variant `variant` of a tagged request record: the tag
/// member and then the members of the variant. Pure.
pub fn tagged_object(variant: &str, members: Vec<(&str, Value)>) -> Value {
    let mut object = serde_json::Map::new();
    object.insert(TAG.to_owned(), Value::String(variant.to_owned()));
    for (name, value) in members {
        // A member that has no value is absent, as the reader takes it.
        if !value.is_null() {
            object.insert(name.to_owned(), value);
        }
    }
    Value::Object(object)
}

/// The tag of the tagged record at `from`, and the reader of the tag.
///
/// Errors: a shape failure when the tag is missing or not a text.
pub fn tag_of<'a>(from: &Reader<'a>) -> Result<(&'a str, Reader<'a>), ReadFailure> {
    let tag = from.member(TAG)?;
    let text = tag.text()?;
    Ok((text, tag))
}

/// The arguments of a call that names one registered name: a state read.
pub struct NameArgs {
    pub name: RegisteredName,
}

perennial_core_model::wire_request!(NameArgs {
    name: RegisteredName => CallField::Name,
});

/// The arguments of a command on one registered name: a schedule, a queue.
pub struct NamedCommandArgs {
    pub name: RegisteredName,
    pub reason: OperatorReason,
}

perennial_core_model::wire_request!(NamedCommandArgs {
    name: RegisteredName => CallField::Name,
    reason: OperatorReason => CallField::Reason,
});

/// The subject of a call on the registered name `name` of `kind`.
pub fn named(kind: NameKind, name: &RegisteredName) -> SubjectTarget {
    SubjectTarget::Named(NamedTarget {
        kind,
        name: name.clone(),
    })
}

perennial_core_model::wire_choice!(CancelScope {
    CancelScope::StopIfRunning => "STOP_IF_RUNNING",
    CancelScope::OnlyIfNotRunning => "ONLY_IF_NOT_RUNNING",
});

/// What ending a workflow run does to its running steps (v9 `RunningSteps`).
/// Waiting and claimed steps are always cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunningSteps {
    /// Running steps are asked to stop.
    StopRunningSteps,
    /// Running steps finish.
    LetRunningStepsFinish,
}

perennial_core_model::wire_choice!(RunningSteps {
    RunningSteps::StopRunningSteps => "STOP_RUNNING_STEPS",
    RunningSteps::LetRunningStepsFinish => "LET_RUNNING_STEPS_FINISH",
});

impl From<RunningSteps> for EndingTaskPolicy {
    fn from(steps: RunningSteps) -> Self {
        match steps {
            RunningSteps::StopRunningSteps => EndingTaskPolicy::IncludeRunning,
            RunningSteps::LetRunningStepsFinish => EndingTaskPolicy::WaitingOrClaimedOnly,
        }
    }
}

/// The refusal of the build of `O` on `target`: the failure with the subject
/// of the call, checked against the refusals of `O`.
pub fn build_refused<O: CoreOperation>(target: SubjectTarget, failure: Failure) -> BuildFailure {
    BuildFailure::Refused(refusal_at_prepare(O::CALL, target, failure, O::REFUSALS))
}

/// The id of a new command of `O` on `target`, from the clock of the client:
/// the wall clock in production, the database clock in a test runtime (whose
/// clock may run ahead, so an id from the wall clock would look older than
/// the sweep of the command records).
///
/// Errors: a clock outside the UUIDv7 range (`InvalidCall`, `COUNT_OUT_OF_RANGE`
/// on `id`, as for a run id); the failure of the read of the database clock.
pub async fn new_command_id<O: CoreOperation>(
    target: &SubjectTarget,
    context: &BuildContext<'_>,
) -> Result<CommandId, BuildFailure> {
    let minted = match context.facts.ids {
        IdClock::Wall => CommandId::mint(),
        IdClock::DatabaseClock => {
            let now = database_time::<O>(context.connected)
                .await
                .map_err(|failure| build_refused::<O>(target.clone(), failure))?;
            CommandId::mint_at(now)
        }
    };
    minted.map_err(|clock| {
        let failure = Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::CountOutOfRange,
                field: CallField::Id,
            },
            &clock.to_string(),
        );
        build_refused::<O>(target.clone(), failure)
    })
}

/// The database time, read for the call of `O`.
///
/// Errors: the failure of the read.
async fn database_time<O: CoreOperation>(
    connected: &Connected,
) -> Result<chrono::DateTime<chrono::Utc>, Failure> {
    let site = read_site(O::CALL);
    let pools = open_pools(connected, &site)?;
    perennial_core_store::broker::ops::database_time::read_database_time(
        pools.main(),
        connected.statement_log(),
    )
    .await
    .map_err(|error| error.failure(&site))
}
