//! How types of this layer stand on the wire.

use crate::broker::ops::registered::{RegisteredVersion, RegisteredWorkflow};
use crate::broker::wire_forms::commands_types::VersionNumber;
use crate::broker::wire_forms::feed_ops_kit::StoredVersion;
use chrono::{DateTime, Utc};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::{DEFINITION_NAME_MAX_BYTES, QUEUE_NAME_MAX_BYTES};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::wire::forms::feed_ops_kit::bounded_text;
use perennial_core_model::wire::scalars::{Items, Text};
use perennial_core_model::{closed_choice, wire_answer_rw};

/// The most versions of one registered workflow.
pub(crate) const VERSIONS_MAXIMUM: usize = VersionNumber::MAXIMUM as usize;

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

wire_answer_rw!(RegisteredVersion {
    version: StoredVersion = |version| StoredVersion(version.version),
    queue: Text<QUEUE_NAME_MAX_BYTES> = |version| bounded_text(&version.queue),
    execution: ExecutionWire = |version| ExecutionWire(version.execution),
    registered_at: DateTime<Utc> = |version| version.registered_at,
} reads RegisteredVersion { version: version.0, queue: queue.0, execution: execution.0, registered_at });

wire_answer_rw!(RegisteredWorkflow {
    name: Text<DEFINITION_NAME_MAX_BYTES> = |workflow| bounded_text(&workflow.name),
    form: FormWire = |workflow| FormWire(workflow.form),
    versions: Items<RegisteredVersion, VERSIONS_MAXIMUM> = |workflow| {
        Items(workflow.versions.clone())
    },
} reads RegisteredWorkflow { name: name.0, form: form.0, versions: versions.0 });
