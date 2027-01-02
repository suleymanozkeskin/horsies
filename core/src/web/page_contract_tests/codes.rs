//! The closed code lists of the web views, as a TypeScript module of the page.

use serde::Serialize;

use crate::web::app::ActionsDisabledReason;
use crate::web::closed_values::names_of;
use crate::web::commands::RunningSteps;
use crate::web::common::ApiCode;
use crate::web::feed_stream::kind_text;
use crate::web::run_parts::delivery_text;
use crate::web::schema::SchemaState;
use crate::web::view::{step_kind_text, step_state_text};
use crate::web::worker_facts::{ChildState, TelemetryState};
use crate::web::worker_load::window_text;
use crate::web::Actions;
use perennial_core_model::catalog::{
    AttemptEndedBy, ChildProcessExitKind, GraphBuildStage, LimitPlace, PauseReason,
    QuarantineReason, RunEndKind, TaskRunStateCode, WakeUpEndCode, WakeUpQueueState,
    WorkflowCommand, WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode,
};
use perennial_core_model::core::lifecycle::attempt::AttemptQueueState;
use perennial_core_model::core::task::{ExecutionMode, TaskRunOrigin};
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_store::broker::ops::worker_load::LoadWindow;
use perennial_core_store::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use perennial_core_store::workflow_engine::signals::SignalDelivery;

/// Every value of a closed type with no list of its own, from `first` on.
/// `next` matches each value, so a new value does not compile before it has a
/// place in the list.
fn every<T: Copy>(first: T, next: fn(T) -> Option<T>) -> Vec<T> {
    std::iter::successors(Some(first), |value| next(*value)).collect()
}

const fn next_child_state(state: ChildState) -> Option<ChildState> {
    match state {
        ChildState::Serving => Some(ChildState::Closing),
        ChildState::Closing => Some(ChildState::Draining),
        ChildState::Draining => Some(ChildState::Killed),
        ChildState::Killed => None,
    }
}

const fn next_telemetry_state(state: TelemetryState) -> Option<TelemetryState> {
    match state {
        TelemetryState::Off => Some(TelemetryState::Binding),
        TelemetryState::Binding => Some(TelemetryState::Serving),
        TelemetryState::Serving => Some(TelemetryState::Down),
        TelemetryState::Down => None,
    }
}

const fn next_delivery(delivery: SignalDelivery) -> Option<SignalDelivery> {
    match delivery {
        SignalDelivery::Delivered => Some(SignalDelivery::Buffered),
        SignalDelivery::Buffered => None,
    }
}

const fn next_schema_state(state: SchemaState) -> Option<SchemaState> {
    match state {
        SchemaState::Match => Some(SchemaState::Absent),
        SchemaState::Absent => Some(SchemaState::LedgerEmpty),
        SchemaState::LedgerEmpty => Some(SchemaState::Newer),
        SchemaState::Newer => Some(SchemaState::Older),
        SchemaState::Older => None,
    }
}

const fn next_action_switch(switch: Actions) -> Option<Actions> {
    match switch {
        Actions::Enabled => Some(Actions::Disabled),
        Actions::Disabled => None,
    }
}

const fn next_disabled_reason(reason: ActionsDisabledReason) -> Option<ActionsDisabledReason> {
    match reason {
        ActionsDisabledReason::DeploymentSwitch => Some(ActionsDisabledReason::SchemaIncompatible),
        ActionsDisabledReason::SchemaIncompatible => None,
    }
}

/// One closed code list: its TypeScript names and its codes, in the order of
/// the Rust type.
struct CodeList {
    constant: &'static str,
    type_name: &'static str,
    codes: Vec<String>,
}

impl CodeList {
    /// The list of a type that serializes to its code.
    fn serialized<T: Serialize>(
        constant: &'static str,
        type_name: &'static str,
        all: &[T],
    ) -> Self {
        let codes = all
            .iter()
            .map(|code| match serde_json::to_value(code) {
                Ok(serde_json::Value::String(text)) => text,
                other => panic!("a code of {type_name} serializes to its text, not {other:?}"),
            })
            .collect();
        Self {
            constant,
            type_name,
            codes,
        }
    }

    /// The list of a type that a view writes through a text function.
    fn texts(
        constant: &'static str,
        type_name: &'static str,
        codes: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            constant,
            type_name,
            codes: codes.into_iter().collect(),
        }
    }

    fn declaration(&self) -> String {
        let Self {
            constant,
            type_name,
            codes,
        } = self;
        let lines: String = codes.iter().map(|code| format!("  '{code}',\n")).collect();
        format!(
            "export const {constant} = [\n{lines}] as const;\n\
             export type {type_name} = (typeof {constant})[number];\n"
        )
    }
}

/// The states and kinds of the runs.
fn run_lists() -> Vec<CodeList> {
    vec![
        CodeList::serialized("TASK_RUN_STATES", "TaskRunState", &TaskRunStateCode::ALL),
        CodeList::serialized("TASK_RUN_ORIGINS", "TaskRunOrigin", &TaskRunOrigin::ALL),
        CodeList::texts(
            "ATTEMPT_QUEUE_STATES",
            "AttemptQueueState",
            AttemptQueueState::ALL.map(|state| state.as_str().to_owned()),
        ),
        CodeList::serialized("RUN_END_KINDS", "RunEndKind", &RunEndKind::ALL),
        CodeList::serialized("ATTEMPT_ENDED_BY", "AttemptEndedBy", &AttemptEndedBy::ALL),
        CodeList::serialized("LIMIT_PLACES", "LimitPlace", &LimitPlace::ALL),
        CodeList::serialized(
            "WORKFLOW_RUN_STATES",
            "WorkflowRunState",
            &WorkflowRunState::ALL,
        ),
        CodeList::serialized(
            "WORKFLOW_RUN_STATE_CODES",
            "WorkflowRunStateCode",
            &WorkflowRunStateCode::ALL,
        ),
        CodeList::serialized("WORKFLOW_ORIGINS", "WorkflowOrigin", &WorkflowOrigin::ALL),
        CodeList::serialized(
            "WORKFLOW_COMMANDS",
            "WorkflowCommand",
            &WorkflowCommand::ALL,
        ),
        CodeList::serialized("PAUSE_REASONS", "PauseReason", &PauseReason::ALL),
        CodeList::serialized(
            "QUARANTINE_REASONS",
            "QuarantineReason",
            &QuarantineReason::ALL,
        ),
        CodeList::serialized(
            "GRAPH_BUILD_STAGES",
            "GraphBuildStage",
            &GraphBuildStage::ALL,
        ),
        CodeList::serialized("RUNNING_STEPS", "RunningSteps", &RunningSteps::ALL),
        CodeList::texts(
            "FIRE_REFUSALS",
            "FireRefusal",
            ScheduleRefusalCause::ALL.map(|cause| cause.as_str().to_owned()),
        ),
    ]
}

/// The wake-up ends that the engine blames on the code of the run. They count
/// against its crash limit.
fn blamed_wake_up_ends() -> Vec<WakeUpEndCode> {
    WakeUpEndCode::ALL
        .into_iter()
        .filter(|end| end.seat_end().is_blamed())
        .collect()
}

/// The steps and the wake-ups of a workflow run. The stored step codes start
/// at 1 and have no gap, so the first code with no kind ends the walk.
fn step_and_wake_up_lists() -> Vec<CodeList> {
    vec![
        CodeList::texts(
            "STEP_KINDS",
            "StepKind",
            (1..)
                .map_while(WorkflowStepKind::from_db_code)
                .map(|kind| step_kind_text(kind).to_owned()),
        ),
        CodeList::texts(
            "STEP_STATES",
            "StepState",
            (1..)
                .map_while(WorkflowStepState::from_db_code)
                .map(|state| step_state_text(state).to_owned()),
        ),
        CodeList::serialized(
            "WAKE_UP_QUEUE_STATES",
            "WakeUpQueueState",
            &WakeUpQueueState::ALL,
        ),
        CodeList::serialized("WAKE_UP_ENDS", "WakeUpEnd", &WakeUpEndCode::ALL),
        CodeList::texts(
            "SIGNAL_DELIVERIES",
            "SignalDelivery",
            every(SignalDelivery::Delivered, next_delivery)
                .into_iter()
                .map(|delivery| delivery_text(delivery).to_owned()),
        ),
        CodeList::texts(
            "HOOK_NOT_STARTED_CAUSES",
            "HookNotStartedCause",
            HookNotStartedCause::ALL.map(|cause| cause.as_str().to_owned()),
        ),
        CodeList::serialized(
            "BLAMED_WAKE_UP_ENDS",
            "BlamedWakeUpEnd",
            &blamed_wake_up_ends(),
        ),
        CodeList::serialized(
            "CHILD_EXIT_KINDS",
            "ChildExitKind",
            &ChildProcessExitKind::ALL,
        ),
    ]
}

/// The states of a worker and of the page.
fn worker_and_page_lists() -> Vec<CodeList> {
    vec![
        CodeList::serialized("EXECUTION_MODES", "ExecutionMode", &ExecutionMode::ALL),
        CodeList::serialized(
            "CHILD_STATES",
            "ChildState",
            &every(ChildState::Serving, next_child_state),
        ),
        CodeList::serialized(
            "TELEMETRY_STATES",
            "TelemetryState",
            &every(TelemetryState::Off, next_telemetry_state),
        ),
        CodeList::texts(
            "LOAD_WINDOWS",
            "LoadWindow",
            LoadWindow::ALL.map(|window| window_text(window).to_owned()),
        ),
        CodeList::serialized(
            "SCHEMA_STATES",
            "SchemaState",
            &every(SchemaState::Match, next_schema_state),
        ),
        CodeList::serialized(
            "ACTION_SWITCHES",
            "ActionSwitch",
            &every(Actions::Enabled, next_action_switch),
        ),
        CodeList::serialized(
            "ACTIONS_DISABLED_REASONS",
            "ActionsDisabledReason",
            &every(
                ActionsDisabledReason::DeploymentSwitch,
                next_disabled_reason,
            ),
        ),
        CodeList::texts(
            "FEED_EVENT_KINDS",
            "FeedEventKind",
            FeedEventKind::ALL.map(|kind| kind_text(kind).to_owned()),
        ),
        CodeList::texts(
            "API_CODES",
            "ApiCode",
            names_of::<ApiCode>().iter().map(|&name| name.to_owned()),
        ),
    ]
}

const HEADER: &str = "\
// The closed code lists of the web JSON. The core test
// `web::page_contract_tests` writes this file; do not edit it. Run that test
// with PERENNIAL_UPDATE_PAGE_CONTRACT=1 to write it again.
";

/// The text of `webui/src/types/server-codes.ts`.
pub(super) fn module_text() -> String {
    let lists = run_lists()
        .into_iter()
        .chain(step_and_wake_up_lists())
        .chain(worker_and_page_lists());
    let mut text = HEADER.to_owned();
    for list in lists {
        text.push('\n');
        text.push_str(&list.declaration());
    }
    text
}
