//! The names of the calls of a durable context, and what the refusal of an
//! argument is for each call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// What the refusal of an argument is, by the type of the call: whether that
/// type has the outcome `InvalidCall`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalOfCall {
    /// The type has no outcome for a refusal, so the client raises it: a
    /// defect of the code. The run is quarantined with it, also when the body
    /// catches what the client raised.
    DefectOfTheCode,
    /// The refusal is an answer, and the body goes on with it. Each replay
    /// gives it again: the check is pure and comes before the step number of
    /// the call, or the step records the refusal.
    AnswerOfTheCall,
}

/// The name of a call of a durable context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ContextCallName {
    RunStep,
    StartStep,
    StartSteps,
    AwaitStep,
    RunInlineStep,
    RunDatabaseStep,
    StepStatement,
    RunChild,
    StartChild,
    Sleep,
    StopSteps,
    RecordBegin,
    RecordFinish,
    PatchApplies,
    Now,
    NewId,
    Publish,
    Send,
    Start,
    Signal,
    SignalOrStart,
    Reply,
    RequestEnd,
    CommandWorkflowRun,
    CancelTaskRun,
    ReadOtherRun,
    WaitFirst,
    WaitAll,
    NewSegment,
}

impl ContextCallName {
    /// Every call.
    pub const ALL: [Self; 29] = [
        Self::RunStep,
        Self::StartStep,
        Self::StartSteps,
        Self::AwaitStep,
        Self::RunInlineStep,
        Self::RunDatabaseStep,
        Self::StepStatement,
        Self::RunChild,
        Self::StartChild,
        Self::Sleep,
        Self::StopSteps,
        Self::RecordBegin,
        Self::RecordFinish,
        Self::PatchApplies,
        Self::Now,
        Self::NewId,
        Self::Publish,
        Self::Send,
        Self::Start,
        Self::Signal,
        Self::SignalOrStart,
        Self::Reply,
        Self::RequestEnd,
        Self::CommandWorkflowRun,
        Self::CancelTaskRun,
        Self::ReadOtherRun,
        Self::WaitFirst,
        Self::WaitAll,
        Self::NewSegment,
    ];

    /// The name on the wire and in the detail of a quarantine.
    pub const fn text(self) -> &'static str {
        match self {
            Self::RunStep => "run_step",
            Self::StartStep => "start_step",
            Self::StartSteps => "start_steps",
            Self::AwaitStep => "await_step",
            Self::RunInlineStep => "run_inline_step",
            Self::RunDatabaseStep => "run_database_step",
            Self::StepStatement => "step_statement",
            Self::RunChild => "run_child",
            Self::StartChild => "start_child",
            Self::Sleep => "sleep",
            Self::StopSteps => "stop_steps",
            Self::RecordBegin => "record_begin",
            Self::RecordFinish => "record_finish",
            Self::PatchApplies => "patch_applies",
            Self::Now => "now",
            Self::NewId => "new_id",
            Self::Publish => "publish",
            Self::Send => "send",
            Self::Start => "start",
            Self::Signal => "signal",
            Self::SignalOrStart => "signal_or_start",
            Self::Reply => "reply",
            Self::RequestEnd => "request_end",
            Self::CommandWorkflowRun => "command_workflow_run",
            Self::CancelTaskRun => "cancel_task_run",
            Self::ReadOtherRun => "read_other_run",
            Self::WaitFirst => "wait_first",
            Self::WaitAll => "wait_all",
            Self::NewSegment => "new_segment",
        }
    }

    /// The text of a refusal that is a defect of the code: the call and its
    /// `cause`, which ends with the code of the refusal. Pure.
    pub(crate) fn refused_text(self, cause: &str) -> String {
        format!("ctx.{} is refused: {cause}", self.text())
    }

    /// What the refusal of an argument of the call is.
    ///
    /// Two values over their limit are no refusal here. A recorded value: the
    /// step of the record holds it as its failure. The input of `new_segment`:
    /// the step of the call holds it as a `SegmentRefusal`, and the error of the
    /// call is a `NewSegmentError`, which the body handles. A bad argument of
    /// `new_segment` stays a defect: the clients raise it, and the run is held
    /// also when the body catches it.
    pub const fn refusal(self) -> RefusalOfCall {
        match self {
            Self::StepStatement
            | Self::Send
            | Self::Start
            | Self::Signal
            | Self::SignalOrStart
            | Self::RequestEnd
            | Self::CommandWorkflowRun
            | Self::CancelTaskRun
            | Self::ReadOtherRun => RefusalOfCall::AnswerOfTheCall,
            Self::RunStep
            | Self::StartStep
            | Self::StartSteps
            | Self::AwaitStep
            | Self::RunInlineStep
            | Self::RunDatabaseStep
            | Self::RunChild
            | Self::StartChild
            | Self::Sleep
            | Self::StopSteps
            | Self::RecordBegin
            | Self::RecordFinish
            | Self::PatchApplies
            | Self::Now
            | Self::NewId
            | Self::Publish
            | Self::Reply
            | Self::WaitFirst
            | Self::WaitAll
            | Self::NewSegment => RefusalOfCall::DefectOfTheCode,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// The code sets of the API model: `[call."<id>"]` lists the codes that
    /// each call can give.
    const MODEL_CODE_SETS: &str = include_str!("../../../tests/fixtures/model/code-sets.toml");

    /// The ids of the calls of the model that `call` serves, without the
    /// surface `workflow_context.`. Empty: the call takes no argument of the
    /// body, or it is no call of the model.
    fn ids_in_the_model(call: ContextCallName) -> &'static [&'static str] {
        match call {
            ContextCallName::RunStep => &["run_step"],
            ContextCallName::StartStep => &["start_step"],
            ContextCallName::StartSteps => &["start_steps"],
            ContextCallName::RunInlineStep => &["run_inline_step"],
            ContextCallName::RunDatabaseStep => &["run_database_step"],
            ContextCallName::RunChild => &["run_child.durable", "run_child.graph"],
            ContextCallName::StartChild => &["start_child"],
            ContextCallName::Sleep => &["sleep"],
            ContextCallName::StopSteps => &["stop_steps"],
            ContextCallName::PatchApplies => &["patch_applies"],
            ContextCallName::Publish => &["publish"],
            ContextCallName::Send => &["send", "send_keyed"],
            ContextCallName::Start => &["start", "start_keyed"],
            ContextCallName::Signal => &["signal"],
            ContextCallName::SignalOrStart => &["signal_or_start"],
            ContextCallName::Reply => &["reply"],
            ContextCallName::RequestEnd => &["request_end"],
            ContextCallName::CommandWorkflowRun => &[
                "cancel.workflow",
                "pause",
                "resume",
                "unblock",
                "fail",
                "move_to_version",
            ],
            ContextCallName::CancelTaskRun => &["cancel.task"],
            ContextCallName::ReadOtherRun => &["state.task", "state.workflow", "published"],
            ContextCallName::WaitFirst => &["wait_first", "wait_first_list"],
            ContextCallName::WaitAll => &["wait_all", "wait_all_list"],
            ContextCallName::NewSegment => &["new_segment"],
            ContextCallName::AwaitStep
            | ContextCallName::StepStatement
            | ContextCallName::RecordBegin
            | ContextCallName::RecordFinish
            | ContextCallName::Now
            | ContextCallName::NewId => &[],
        }
    }

    /// The calls of the model whose type has the outcome `InvalidCall`.
    fn calls_with_an_invalid_call() -> BTreeSet<&'static str> {
        MODEL_CODE_SETS
            .split("[call.\"workflow_context.")
            .skip(1)
            .filter_map(|section| section.split_once("\"]"))
            .filter(|(_, codes)| {
                let own = codes.split("\n[").next().unwrap_or_default();
                own.lines().any(|line| line.starts_with("InvalidCall = "))
            })
            .map(|(id, _)| id)
            .collect()
    }

    #[test]
    fn a_refusal_is_an_answer_exactly_where_the_model_has_the_outcome_invalid_call() {
        let answers: BTreeSet<&str> = ContextCallName::ALL
            .into_iter()
            .filter(|call| call.refusal() == RefusalOfCall::AnswerOfTheCall)
            .flat_map(ids_in_the_model)
            .copied()
            .collect();
        let mut in_the_model = calls_with_an_invalid_call();
        assert!(
            in_the_model.remove("record"),
            "the step of `record` holds a value over the limit as its failure"
        );
        // `new_segment` is not in the set on purpose. In the set, a body could
        // catch the defect of a bad argument and go on.
        assert!(
            in_the_model.remove("new_segment"),
            "the step of `new_segment` holds an input over the limit as its refusal"
        );
        assert_eq!(answers, in_the_model);
    }

    #[test]
    fn each_call_has_a_name_of_its_own() {
        let names: BTreeSet<&str> = ContextCallName::ALL.map(ContextCallName::text).into();
        assert_eq!(names.len(), ContextCallName::ALL.len());
    }
}
