//! `workflow_run`: which workflow a run is a run of.
//!
//! The call has the id of a run and nothing else, and its answer has what a ref
//! of the run names: the workflow, the version and the form. No value of the
//! run is read, so a client with no value codec (an operator tool) can ask.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::context::{until_closed, ReadContext};
use crate::operations::reads::refusals::{
    refusal_set, ABSENT_RUN_CODES, DEPLOY_CODES, TRANSIENT_CODES,
};
use crate::operations::reads::target::workflow_definition;
use crate::operations::{
    CallMode, CallName, CoreOperation, LostReplyRepair, NoWaitOperation, OperationFuture,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget, WorkflowRunId};
use perennial_core_store::broker::connected::Connected;

/// The workflow, the version and the form of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadWorkflowDefinition {
    pub run: WorkflowRunId,
}

/// Which workflow a run is a run of: what a ref of the run names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowOfRun {
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
}

/// The refusals of the read of a definition: the run is absent, or the
/// database could not serve the call.
const DEFINITION_REFUSALS: &[RefusalCode] =
    refusal_set![ABSENT_RUN_CODES, TRANSIENT_CODES, DEPLOY_CODES];

async fn read_workflow_definition(
    on: &Connected,
    run: WorkflowRunId,
) -> Result<WorkflowOfRun, Failure> {
    let ctx = ReadContext::open(on, CallName::State)?;
    let found = workflow_definition(&ctx, CallName::State, run).await?;
    Ok(WorkflowOfRun {
        workflow_name: found.workflow_name,
        version: found.version,
        form: found.form,
    })
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadWorkflowDefinition {}

impl CoreOperation for ReadWorkflowDefinition {
    const CALL: CallName = CallName::State;
    const REFUSALS: &'static [RefusalCode] = DEFINITION_REFUSALS;
    type Answer = WorkflowOfRun;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, WorkflowOfRun> {
        Box::pin(until_closed(
            on,
            Self::CALL,
            read_workflow_definition(on, self.run),
        ))
    }
}

impl NoWaitOperation for ReadWorkflowDefinition {}
