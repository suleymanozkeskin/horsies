//! How types of this layer stand on the wire.

use crate::broker::schedules::{FiredRunTarget, ScheduleFiringState, ScheduleOwner};
use perennial_core_model::core::workflow::definition::{
    MAX_WORKFLOW_VERSION, MIN_WORKFLOW_VERSION,
};
use perennial_core_model::refusal::subject::RegisteredName;
use perennial_core_model::wire::scalars::SmallInt;
use perennial_core_model::{wire_choice, wire_union_rw};

/// The version that every fire of a workflow schedule starts.
pub(crate) type WorkflowVersionWire = SmallInt<MIN_WORKFLOW_VERSION, MAX_WORKFLOW_VERSION>;

wire_choice!(ScheduleFiringState {
    ScheduleFiringState::Firing => "FIRING",
    ScheduleFiringState::Paused => "PAUSED",
});

wire_choice!(ScheduleOwner {
    ScheduleOwner::Code => "CODE",
    ScheduleOwner::Data => "DATA",
});

wire_union_rw!(FiredRunTarget, "kind", {
    FiredRunTarget::Task { task_name } => "task" {
        name: RegisteredName = RegisteredName::new(task_name.clone()).expect("a stored schedule target name fits its bound"),
    } => FiredRunTarget::Task { task_name: name.as_str().to_owned() },
    FiredRunTarget::DurableFunction { workflow_name, workflow_version } => "durable_function" {
        name: RegisteredName = RegisteredName::new(workflow_name.clone()).expect("a stored schedule target name fits its bound"),
        version: WorkflowVersionWire = SmallInt(*workflow_version),
    } => FiredRunTarget::DurableFunction {
        workflow_name: name.as_str().to_owned(),
        workflow_version: version.0,
    },
    FiredRunTarget::Graph { workflow_name, workflow_version } => "graph" {
        name: RegisteredName = RegisteredName::new(workflow_name.clone()).expect("a stored schedule target name fits its bound"),
        version: WorkflowVersionWire = SmallInt(*workflow_version),
    } => FiredRunTarget::Graph {
        workflow_name: name.as_str().to_owned(),
        workflow_version: version.0,
    },
});
