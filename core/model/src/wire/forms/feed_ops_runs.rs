//! How types of this layer stand on the wire.

use crate::catalog::{InvalidCallCode, QuarantineReason, RunEndKind};
use crate::wire::forms::broker_ops_list_runs_filter::{OpenTaskState, OpenWorkflowState, Wanted};
use crate::wire::read::{ReadFailure, ReadWire, Reader};
use crate::wire::scalars::Items;
use crate::wire::shape::{WireShape, WireType};
use crate::wire::write::{WireOut, WriteWire};
use crate::{catalog_choice, closed_choice};
use serde_json::Value;

catalog_choice!(
    /// A run end on the wire.
    EndWire(RunEndKind)
);

catalog_choice!(
    /// A quarantine reason on the wire.
    QuarantineReasonWire(QuarantineReason)
);

closed_choice!(
    /// An open state of a task run, as v9 `TaskRunStateCode` names it.
    OpenTaskStateWire(OpenTaskState) {
        OpenTaskState::Waiting => "WAITING",
        OpenTaskState::WaitsForWorkflowRun => "WAITS_FOR_WORKFLOW_RUN",
        OpenTaskState::Claimed => "CLAIMED",
        OpenTaskState::Running => "RUNNING",
        OpenTaskState::Cancelling => "CANCELLING",
    }
);

closed_choice!(
    /// An open state of a workflow run that is not quarantined, as v9
    /// `WorkflowRunStateCode` names it.
    OpenWorkflowStateWire(OpenWorkflowState) {
        OpenWorkflowState::Active => "ACTIVE",
        OpenWorkflowState::Paused => "PAUSED",
        OpenWorkflowState::Ending => "ENDING",
    }
);

/// The states, the ends or the reasons that a list wants, on the wire: at least one, and not
/// more than there are. An empty list is refused with `COUNT_OUT_OF_RANGE`.
macro_rules! wanted_wire {
    ($state:ty, $wire:ident) => {
        impl WireShape for Wanted<$state> {
            const SHAPE: WireType = <Items<$wire, { <$state>::ALL.len() }> as WireShape>::SHAPE;
        }

        impl ReadWire for Wanted<$state> {
            fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
                let states = Items::<$wire, { <$state>::ALL.len() }>::read(from)?;
                Wanted::new(states.0.into_iter().map(|state| state.0).collect()).map_err(|error| {
                    from.refuse(InvalidCallCode::CountOutOfRange, error.to_string())
                })
            }
        }

        impl WriteWire for Wanted<$state> {
            fn write(&self, out: &mut WireOut) -> Value {
                Value::Array(
                    self.as_slice()
                        .iter()
                        .map(|state| $wire(*state).write(out))
                        .collect(),
                )
            }
        }
    };
}

wanted_wire!(OpenTaskState, OpenTaskStateWire);

wanted_wire!(OpenWorkflowState, OpenWorkflowStateWire);

wanted_wire!(RunEndKind, EndWire);

wanted_wire!(QuarantineReason, QuarantineReasonWire);

pub(crate) use wanted_wire;
