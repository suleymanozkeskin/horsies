//! The operator calls on the wire: the drain of a worker and its command
//! answer, the registered versions of a workflow, and the request of the replay
//! test.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use perennial_core_store::broker::ops::database_time::read_database_time;

use crate::client_calls::refusal_of::RefusalOf;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};

use perennial_core_model::core::defaults::OPERATOR_REASON_MAXIMUM;
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::id_texts::WorkerIdText;

use crate::operations::commands::support::{invalid_call, read_site};
use crate::operations::commands::types::{
    CommandApplied, CommandEffect, CommandId, OperatorReason,
};
use crate::operations::ops::{ReadDatabaseTime, REPLAY_RUNS_MAXIMUM, REPLAY_RUNS_MINIMUM};
use crate::operations::wire::operation::{BuildContext, BuildFailure};
use crate::operations::CallName;
use perennial_core_model::refusal::{CallField, Failure, RefusalKind, RegisteredName};
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader};
use perennial_core_model::wire::scalars::Int;
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_model::{closed_choice, wire_request};
use perennial_core_store::broker::wire_forms::commands_types::VersionNumber;
use perennial_core_store::history::identity::uuid7::{mint_task_id_at, Uuid7Error};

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

/// The fewest runs of a replay test on the wire.
const REPLAY_RUNS_WIRE_MINIMUM: i64 = REPLAY_RUNS_MINIMUM as i64;

/// The most runs of a replay test on the wire.
const REPLAY_RUNS_WIRE_MAXIMUM: i64 = REPLAY_RUNS_MAXIMUM as i64;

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
