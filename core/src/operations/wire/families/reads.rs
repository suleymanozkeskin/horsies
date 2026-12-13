//! The reads and the waits on the wire (v9 `state`, `input`, `published`,
//! `attempts`, `steps`, `step`, `end_hooks`, `history` and the waits).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::{
    ExpectedDefinition, PlainValue, PublishedRead, ReadTaskInput, ReadTaskPublished,
    ReadWorkflowInput,
};
use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireOperation,
};
use crate::operations::wire::scalars::Int;
use crate::operations::wire::shape::{ValueSlot, WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{CallField, RegisteredName, TaskRunId, WorkflowRunId};
use crate::{wire_request, wire_union};

impl From<Option<RegisteredName>> for ExpectedDefinition {
    fn from(name: Option<RegisteredName>) -> Self {
        match name {
            Some(name) => ExpectedDefinition::Named(name),
            None => ExpectedDefinition::Any,
        }
    }
}

impl WireShape for PlainValue {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: crate::values::STORED_VALUE_MAXIMUM,
    };
}

impl WriteWire for PlainValue {
    fn write(&self, out: &mut WireOut) -> serde_json::Value {
        out.slot(self.as_bytes())
    }
}

wire_request!(ReadTaskInput {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
});

wire_request!(ReadWorkflowInput {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
});

wire_request!(ReadTaskPublished {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
    value: RegisteredName => CallField::Published,
});

wire_union!(PublishedRead, "kind", {
    PublishedRead::Published(fact) => "published" {
        value: PlainValue = PlainValue::clone(&fact.value),
        publish_count: Int<1, 2_147_483_647> = Int(i64::from(fact.publish_count)),
    },
    PublishedRead::NotPublishedYet => "not_published_yet" {},
});

impl WireOperation for ReadTaskInput {
    const NAME: &'static str = "read_task_input";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ReadWorkflowInput {
    const NAME: &'static str = "read_workflow_input";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ReadTaskPublished {
    const NAME: &'static str = "read_task_published";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

crate::wire_family!(ReadTaskInput, ReadWorkflowInput, ReadTaskPublished);
