//! `TaskRunForKey` and `WorkflowRunForKey`: the run that an idempotency key
//! of a task or of a workflow names now (v9 `run_for_key`).
//!
//! Both read the key row and write nothing. A key with no active row is an
//! answer ([`KeyedTaskRunRead::NoKeyRow`]), not a refusal. The union of both
//! is `InfrastructureRefusal`: `InvalidCall`, `DeployError`, `TransientError`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::{
    CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture, StatementAccess,
};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, KeyText, NameKind, NamedTarget,
    RefusalCode, RefusalKind, RegisteredName, SubjectTarget,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::history_reads::{
    read_task_run_for_key, KeyedTaskRunRead, TaskReadError,
};
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run_for_key, KeyedWorkflowRunRead, WorkflowReadError,
};

/// The site of a read of a key row.
fn key_read_site() -> CallSite {
    CallSite {
        call: CallName::RunForKey,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The refusal of a name or a key that the read refused: a size bound that the
/// value types hold already, so it cannot happen on a valid value.
fn invalid_text(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

/// The failure of a read of a task key row.
///
/// The variants that only another read makes (a page, a codec, an output
/// chunk, a published value) are the defect
/// [`ContractDefect::ReadErrorOfAnotherRead`].
pub(super) fn task_key_failure(error: TaskReadError, site: &CallSite) -> Failure {
    let detail = error.to_string();
    match error {
        TaskReadError::InvalidTaskName { .. } => {
            invalid_text(InvalidCallCode::NameInvalid, CallField::Task, &detail)
        }
        TaskReadError::InvalidKey { .. } => {
            invalid_text(InvalidCallCode::TextSizeOutOfRange, CallField::Key, &detail)
        }
        TaskReadError::Broker(error) => error.failure(site),
        TaskReadError::Page(_)
        | TaskReadError::Codec(_)
        | TaskReadError::OutputChunk(_)
        | TaskReadError::PublishedValue(_) => other_read_defect(),
    }
}

/// The failure of a read of a workflow key row.
pub(super) fn workflow_key_failure(error: WorkflowReadError, site: &CallSite) -> Failure {
    let detail = error.to_string();
    match error {
        WorkflowReadError::InvalidWorkflowName { .. } => {
            invalid_text(InvalidCallCode::NameInvalid, CallField::Workflow, &detail)
        }
        WorkflowReadError::InvalidKey { .. } => {
            invalid_text(InvalidCallCode::TextSizeOutOfRange, CallField::Key, &detail)
        }
        WorkflowReadError::Broker(error) => error.failure(site),
        WorkflowReadError::Page(_) | WorkflowReadError::Codec(_) => other_read_defect(),
    }
}

fn other_read_defect() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: ContractDefect::ReadErrorOfAnotherRead,
        },
        CoreComponent::Conversion,
    )
}

/// The task run that the key `key` of the task `task` names now.
///
/// Answers [`KeyedTaskRunRead`]. Reads only: a lost reply is
/// `TransientError(DATABASE_CONNECTION_LOST)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunForKey {
    pub task: RegisteredName,
    pub key: KeyText,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for TaskRunForKey {}

impl CoreOperation for TaskRunForKey {
    const CALL: CallName = CallName::RunForKey;
    const REFUSALS: &'static [RefusalCode] =
        crate::refusal_set![INVALID_CALL_CODES, DEPLOY_CODES, TRANSIENT_CODES];
    type Answer = KeyedTaskRunRead;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Named(NamedTarget {
            kind: NameKind::Task,
            name: self.task.clone(),
        })
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, KeyedTaskRunRead> {
        Box::pin(async move {
            let site = key_read_site();
            let pools = on.open_pools().map_err(|error| error.failure(&site))?;
            read_task_run_for_key(
                pools.main(),
                on.statement_log(),
                self.task.as_str(),
                self.key.as_str(),
            )
            .await
            .map_err(|error| task_key_failure(error, &site))
        })
    }
}

/// The workflow run that the key `key` of the workflow `workflow` names now.
///
/// Answers [`KeyedWorkflowRunRead`]. Reads only: a lost reply is
/// `TransientError(DATABASE_CONNECTION_LOST)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunForKey {
    pub workflow: RegisteredName,
    pub key: KeyText,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WorkflowRunForKey {}

impl CoreOperation for WorkflowRunForKey {
    const CALL: CallName = CallName::RunForKey;
    const REFUSALS: &'static [RefusalCode] =
        crate::refusal_set![INVALID_CALL_CODES, DEPLOY_CODES, TRANSIENT_CODES];
    type Answer = KeyedWorkflowRunRead;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Named(NamedTarget {
            kind: NameKind::Workflow,
            name: self.workflow.clone(),
        })
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, KeyedWorkflowRunRead> {
        Box::pin(async move {
            let site = key_read_site();
            let pools = on.open_pools().map_err(|error| error.failure(&site))?;
            read_workflow_run_for_key(
                pools.main(),
                on.statement_log(),
                self.workflow.as_str(),
                self.key.as_str(),
            )
            .await
            .map_err(|error| workflow_key_failure(error, &site))
        })
    }
}
