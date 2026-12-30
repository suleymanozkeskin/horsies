//! How types of this layer stand on the wire.

use crate::core::value_codec::{CodecRole, CodecRoot, ValueErased};
use crate::refusal::ids::{TaskRunId, WorkflowRunId};
use crate::wire::code::Code;
use crate::{wire_answer_rw, wire_union_rw};
use uuid::Uuid;

wire_union_rw!(CodecRoot, "kind", {
    CodecRoot::TaskRun(id) => "task_run" {
        id: TaskRunId = *id,
    } => CodecRoot::TaskRun(id),
    CodecRoot::WorkflowRun(id) => "workflow_run" {
        id: WorkflowRunId = *id,
    } => CodecRoot::WorkflowRun(id),
    CodecRoot::Schedule(id) => "schedule" {
        id: Uuid = *id,
    } => CodecRoot::Schedule(id),
    CodecRoot::HeldCall(id) => "held_call" {
        id: Uuid = *id,
    } => CodecRoot::HeldCall(id),
});

wire_answer_rw!(ValueErased {
    role: Code<CodecRole> = |erased| Code(erased.role),
    root: CodecRoot = |erased| erased.root,
} reads ValueErased { role: role.0, root });
