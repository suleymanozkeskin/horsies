//! `published`: the latest value that a run published under one name.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::history_reads::read_task_run_published_value;
use crate::broker::published_values::read_workflow_published_value;
use crate::broker::published_values::{
    resolve_task_value_name_id, ReadWorkflowPublishedValueOutcome,
};
use crate::broker::workflow_reads::{locate_workflow_run, WorkflowReadOutcome};
use crate::catalog::InvalidCallCode;
use crate::client::Connected;
use crate::core::history::reads::{TaskPublishedValueRead, TaskReadOutcome};
use crate::operations::reads::answers::{PublishedFact, PublishedRead};
use crate::operations::reads::context::{
    codec_of, invalid_call, read_failure, read_site, until_closed, ReadContext,
};
use crate::operations::reads::convert::{
    plain_of_published, published_value_failure, task_absent_failure, workflow_absent_failure,
};
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{
    check_workflow_definition, task_detail, ExpectedDefinition,
};
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, NoWaitOperation, OperationFuture,
};
use crate::refusal::{
    CallField, Failure, RefusalCode, RefusalKind, RegisteredName, RunId, SubjectTarget, TaskRunId,
    WorkflowRunId,
};

/// `published` of a task run: the value named `value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadTaskPublished {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
    pub value: RegisteredName,
}

/// `published` of a workflow run: the value named `value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadWorkflowPublished {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub value: RegisteredName,
}

/// The refusals of a published value read: the read refusals, an erased
/// value, and a name that the definition does not declare.
const PUBLISHED_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::ValueErased,
        RefusalCode::PublishedValueNotDeclared
    ]
];

/// The refusal of a value name that the definition of the run does not declare.
pub(super) fn value_not_declared(name: &RegisteredName) -> Failure {
    invalid_call(
        InvalidCallCode::PublishedValueNotDeclared,
        CallField::Published,
        &format!(
            "the definition of the run declares no published value {:?}",
            name.as_str()
        ),
    )
}

async fn read_task_published(
    on: &Connected,
    op: ReadTaskPublished,
) -> Result<PublishedRead, Failure> {
    let call = CallName::Published;
    let ctx = ReadContext::open(on, call)?;
    let detail = task_detail(on, &ctx, call, op.run, &op.expected).await?;
    let value_name_id = resolve_task_value_name_id(
        ctx.pool(),
        ctx.log(),
        detail.run.task_name_id,
        op.value.as_str(),
    )
    .await
    .map_err(|error| read_failure(call, error))?
    .ok_or_else(|| value_not_declared(&op.value))?;
    let read = read_task_run_published_value(
        ctx.pool(),
        ctx.log(),
        op.run.uuid(),
        detail.run.retention_class_id,
        value_name_id,
        codec_of(on),
        None,
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    match read {
        TaskReadOutcome::Found(TaskPublishedValueRead::Found(row)) => {
            Ok(PublishedRead::Published(PublishedFact {
                value: plain_of_published(row.value)?,
                publish_count: row.publish_count,
            }))
        }
        TaskReadOutcome::Found(TaskPublishedValueRead::NotPublishedYet) => {
            Ok(PublishedRead::NotPublishedYet)
        }
        TaskReadOutcome::Absent { reason, .. } => {
            Err(task_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

async fn read_workflow_published(
    on: &Connected,
    op: ReadWorkflowPublished,
) -> Result<PublishedRead, Failure> {
    let call = CallName::Published;
    let ctx = ReadContext::open(on, call)?;
    check_workflow_definition(on, &ctx, call, op.run, &op.expected).await?;
    let id = op.run.uuid().to_string();
    let located = locate_workflow_run(ctx.pool(), ctx.log(), op.run.uuid())
        .await
        .map_err(|error| read_failure(call, error))?;
    let location = match located {
        WorkflowReadOutcome::Found(location) => location,
        WorkflowReadOutcome::Absent(reason) => return Err(workflow_absent_failure(reason, &id)),
    };
    let read = read_workflow_published_value(
        ctx.pool(),
        ctx.log(),
        location,
        op.value.as_str(),
        codec_of(on),
    )
    .await
    .map_err(|error| published_value_failure(error, &read_site(call)))?;
    match read {
        ReadWorkflowPublishedValueOutcome::Found(found) => {
            Ok(PublishedRead::Published(PublishedFact {
                value: plain_of_published(found.value)?,
                publish_count: found.publish_count,
            }))
        }
        ReadWorkflowPublishedValueOutcome::NotPublishedYet => Ok(PublishedRead::NotPublishedYet),
        ReadWorkflowPublishedValueOutcome::ValueNameNotDeclared => {
            Err(value_not_declared(&op.value))
        }
        ReadWorkflowPublishedValueOutcome::RunNotFound => Err(Failure::refused(
            RefusalKind::RunNotFound,
            &format!("the workflow run {id} has no row"),
        )),
        ReadWorkflowPublishedValueOutcome::MissingLeaf { leaf_name } => Err(Failure::refused(
            RefusalKind::RunDroppedByRetention,
            &format!("the leaf {leaf_name} of the workflow run {id} does not exist"),
        )),
    }
}

impl sealed::Sealed for ReadTaskPublished {}

impl CoreOperation for ReadTaskPublished {
    const CALL: CallName = CallName::Published;
    const REFUSALS: &'static [RefusalCode] = PUBLISHED_REFUSALS;
    type Answer = PublishedRead;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, PublishedRead> {
        Box::pin(until_closed(on, Self::CALL, read_task_published(on, self)))
    }
}

impl NoWaitOperation for ReadTaskPublished {
    fn relay_form(&self) -> crate::operations::RelayForm<Self::Answer> {
        crate::operations::RelayForm::BuiltFromRequest
    }
}

impl sealed::Sealed for ReadWorkflowPublished {}

impl CoreOperation for ReadWorkflowPublished {
    const CALL: CallName = CallName::Published;
    const REFUSALS: &'static [RefusalCode] = PUBLISHED_REFUSALS;
    type Answer = PublishedRead;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, PublishedRead> {
        Box::pin(until_closed(
            on,
            Self::CALL,
            read_workflow_published(on, self),
        ))
    }
}

impl NoWaitOperation for ReadWorkflowPublished {
    fn relay_form(&self) -> crate::operations::RelayForm<Self::Answer> {
        crate::operations::RelayForm::BuiltFromRequest
    }
}
