//! Conversions of the answers of the core to the v9 types that more than one call family answers.

use horsies_core::definitions::RunLimitWhenFull;
use horsies_core::operations::commands::types::CommandApplied as CoreCommandApplied;
use horsies_core::operations::ops::public_runs::PublicRunSummary;
use horsies_core::operations::reads::public_state::{PublicQuarantine, PublicRunOrigin};
use horsies_core::operations::reads::RunKeyText;

use crate::definitions::WhenFull;
use crate::results::{RunId, RunStateCode};
use crate::runs::{
    CommandApplied, Origin, Quarantine, QuarantineId, RunKey, RunSummary, TaskRunId, WorkflowRunId,
};

pub(crate) fn command_applied_of(answer: CoreCommandApplied) -> CommandApplied {
    match answer {
        CoreCommandApplied::Applied { applied_at, .. } => CommandApplied::Applied { applied_at },
        CoreCommandApplied::AlreadyInTargetState => CommandApplied::AlreadyInTargetState,
    }
}

pub(crate) fn origin_of(origin: &PublicRunOrigin) -> Origin {
    match origin {
        PublicRunOrigin::SentByCaller => Origin::SentByCaller,
        PublicRunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => Origin::ScheduledFire {
            schedule: schedule.clone(),
            fire_time: *fire_time,
        },
        PublicRunOrigin::SentByRun { run, step } => Origin::SentByRun {
            run: crate::refusal_map::run_id_of(*run),
            step: *step,
        },
        PublicRunOrigin::RerunOf { source } => Origin::RerunOf {
            source: crate::refusal_map::run_id_of(*source),
        },
        PublicRunOrigin::EndHookOf { run, step } => Origin::EndHookOf {
            run: WorkflowRunId::of_core(*run),
            step: *step,
        },
    }
}

pub(crate) fn run_key_text_of(key: &Option<RunKeyText>) -> Option<RunKey> {
    match key {
        Some(RunKeyText::Decoded(text)) => Some(RunKey::Value(text.clone())),
        Some(RunKeyText::Erased(_)) => Some(RunKey::Erased),
        None => None,
    }
}

pub(crate) fn when_full_of(value: RunLimitWhenFull) -> WhenFull {
    match value {
        RunLimitWhenFull::Wait => WhenFull::Wait,
        RunLimitWhenFull::Refuse => WhenFull::Refuse,
    }
}

pub(crate) fn quarantine_of(run: &WorkflowRunId, quarantine: &PublicQuarantine) -> Quarantine {
    Quarantine {
        id: QuarantineId::of_core_in(run, quarantine.id),
        reason: crate::mirror::quarantine_reason_of_core(quarantine.reason),
        detail: quarantine.detail.clone(),
        since: quarantine.since,
    }
}

/// The v9 run summary of a run of a page of the core.
pub(crate) fn run_summary_of(summary: &PublicRunSummary) -> RunSummary {
    use horsies_core::operations::ops::{RunState, RunSubject};
    let run = match summary.subject {
        RunSubject::TaskRun(id) => RunId::Task(TaskRunId::of_core(
            horsies_core::refusal::TaskRunId::new(id),
        )),
        RunSubject::WorkflowRun(id) => RunId::Workflow(WorkflowRunId::of_core(
            horsies_core::refusal::WorkflowRunId::new(id),
        )),
    };
    let quarantine = summary.quarantine.as_ref().map(|q| match &run {
        RunId::Workflow(wf_id) => quarantine_of(wf_id, q),
        RunId::Task(_) => crate::link::defect(
            "list_runs".to_owned(),
            "a task run summary carried a quarantine".to_owned(),
        ),
    });
    RunSummary {
        run,
        name: summary.name.clone(),
        workflow_version: summary
            .workflow_version
            .map(|version| match u16::try_from(version) {
                Ok(version) => version,
                Err(_) => crate::link::defect(
                    "list_runs".to_owned(),
                    format!("a stored workflow version {version} is below zero"),
                ),
            }),
        state: match summary.state {
            RunState::Task(code) => {
                RunStateCode::Task(crate::mirror::task_run_state_code_of_core(code))
            }
            RunState::Workflow(code) => {
                RunStateCode::Workflow(crate::mirror::workflow_run_state_code_of_core(code))
            }
        },
        sent_at: summary.sent_at,
        end: summary.end.map(crate::mirror::run_end_kind_of_core),
        quarantine,
    }
}

/// The execution kind of the stored execution mode of a registered workflow version.
pub(crate) fn execution_kind_of_mode(
    mode: horsies_core::definitions::ExecutionMode,
) -> crate::definitions::ExecutionKind {
    use horsies_core::definitions::ExecutionMode;
    match mode {
        ExecutionMode::Isolated => crate::definitions::ExecutionKind::Isolated,
        ExecutionMode::SharedAsync => crate::definitions::ExecutionKind::SharedAsync,
        ExecutionMode::SharedThread => crate::definitions::ExecutionKind::SharedThread,
    }
}
