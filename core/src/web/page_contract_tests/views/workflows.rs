//! The examples of workflow runs: a quarantined durable function, a graph
//! that waits on a quarantined child, and an ended run.

use super::parts::{
    ended_hooks, open_wait, published_values, received_signal, waiting_hook, waiting_signal,
};
use super::{at, at_second, run_id, Example};
use crate::web::commands::RunningSteps;
use crate::web::run_history::HistoryEventView;
use crate::web::started_by::StartedByView;
use crate::web::step_timing::{AttemptEndView, AttemptTimesView, StepTimesView, StepTimingView};
use crate::web::view::{
    quarantined_child_wait, step_kind_text, step_state_text, ChildRunView, CodeAtStepView,
    FailureView, GraphEdgeView, GraphNodeView, PageView, QuarantineEntryView,
    SegmentFillWarningView, StepTurnView, StepView, ValueView, WakeUpCountersView, WakeUpTurnView,
    WakeUpView, WorkflowDetailView, WorkflowEntryView, WorkflowRunView,
};
use perennial_core_model::catalog::{
    ChildProcessExitKind, GraphBuildStage, LimitPlace, PauseReason, QuarantineReason, RunEndKind,
    WakeUpEndCode, WakeUpQueueState, WorkflowCommand, WorkflowOrigin, WorkflowRunState,
    WorkflowRunStateCode,
};
use perennial_core_model::events::{
    FeedEventNotice, FeedNotice, OptionalCount, OptionalExitKind, WorkflowRunNotice,
};
use perennial_core_operations::operations::reads::answers::HistoryEventRead;
use perennial_core_store::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};

const MISMATCH_DETAIL: &str = "step 2: the record has the task step \"assess_claim\", and the \
                               code now has the task step \"review_claim\"";

/// A durable function run that is active and has recorded nothing yet.
fn active_durable_run() -> WorkflowRunView {
    WorkflowRunView {
        workflow_run_id: run_id(10),
        root_workflow_run_id: run_id(10),
        parent_workflow_run_id: None,
        parent_step_seq: None,
        retention_class_id: 2,
        workflow_name: "claim_flow".to_owned(),
        version: 3,
        form: "DURABLE_FUNCTION",
        origin: WorkflowOrigin::CallerStart,
        started_by: StartedByView::App,
        idempotency_key: None,
        idempotency_key_erased: false,
        depth: 0,
        state: WorkflowRunState::Active,
        state_code: WorkflowRunStateCode::Active,
        allowed_commands: vec![WorkflowCommand::Pause, WorkflowCommand::Cancel],
        end_kind: None,
        limit_place: LimitPlace::NoRunLimit,
        build_stage: None,
        segment: Some(1),
        open_steps: 0,
        failed_steps: 0,
        pause_reason: None,
        quarantine_reason: None,
        quarantine_detail: None,
        quarantine_step_seq: None,
        quarantine_code_now: None,
        quarantine_id: None,
        quarantined_at: None,
        wait_summary: None,
        limit_place_warning: None,
        segment_fill_warning: None,
        intended_end: None,
        running_steps: None,
        pending_version_id: None,
        run_limit_id: None,
        trace_id: None,
        started_at: at_second(0),
        due_at: at_second(0),
        ended_at: None,
        deadline: None,
        end_window_ends_at: None,
        wake_up: None,
        wake_up_counters: WakeUpCountersView {
            generation: None,
            crash_count: 0,
            suspect_count: 0,
            worker_id: None,
            began_at: None,
        },
        result: None,
        failure: None,
    }
}

fn quarantined_durable_run() -> WorkflowRunView {
    WorkflowRunView {
        idempotency_key: Some("claim-R7".to_owned()),
        state: WorkflowRunState::Quarantined,
        state_code: WorkflowRunStateCode::Quarantined,
        allowed_commands: vec![
            WorkflowCommand::Unblock,
            WorkflowCommand::Fail,
            WorkflowCommand::Cancel,
        ],
        limit_place: LimitPlace::HoldsPlace,
        open_steps: 1,
        failed_steps: 1,
        quarantine_reason: Some(QuarantineReason::JournalMismatch),
        quarantine_detail: Some(MISMATCH_DETAIL.to_owned()),
        quarantine_step_seq: Some(2),
        quarantine_code_now: Some(CodeAtStepView::MakesCall {
            kind: "QUEUED_TASK",
            name: Some("review_claim".to_owned()),
            version: None,
            stopped_steps: Vec::new(),
            stopped_step_count: 0,
        }),
        quarantine_id: Some(11),
        quarantined_at: Some(at_second(120)),
        limit_place_warning: Some("limit place held by a quarantined run".to_owned()),
        segment_fill_warning: Some(SegmentFillWarningView {
            segment: 1,
            steps_used: 5,
            step_limit: 6,
        }),
        run_limit_id: Some(3),
        trace_id: Some(run_id(90)),
        deadline: Some(at_second(3_600)),
        wake_up_counters: WakeUpCountersView {
            generation: Some(4),
            crash_count: 1,
            suspect_count: 0,
            worker_id: Some(8),
            began_at: Some(at_second(119)),
        },
        ..active_durable_run()
    }
}

/// Step `step_seq` of a run: recorded at that second, and not open any more
/// one second later.
fn ended_step(step_seq: i32, kind: WorkflowStepKind, state: WorkflowStepState) -> StepView {
    let recorded = i64::from(step_seq);
    StepView {
        step_seq,
        node_id: None,
        kind: step_kind_text(kind),
        state: step_state_text(state),
        name: None,
        published_name: None,
        segment: Some(1),
        turn: StepTurnView::Ended { generation: 1 },
        wait_members: Vec::new(),
        child: None,
        task_run_id: None,
        child_workflow_run_id: None,
        due_at: None,
        started_at: Some(at_second(recorded)),
        ended_at: Some(at_second(recorded + 1)),
        recorded_at: at_second(recorded),
        remaining_dependencies: None,
        error_code: None,
    }
}

/// The steps of the durable run: one of each kind of work, an open wait, and a
/// published value.
fn durable_steps() -> Vec<StepView> {
    use WorkflowStepKind as Kind;
    use WorkflowStepState as State;
    vec![
        StepView {
            task_run_id: Some(run_id(1)),
            ..ended_step(1, Kind::QueuedTask, State::Succeeded)
        },
        StepView {
            task_run_id: Some(run_id(2)),
            error_code: Some("CLAIM_REJECTED".to_owned()),
            ..ended_step(2, Kind::QueuedTask, State::Failed)
        },
        StepView {
            due_at: Some(at_second(4)),
            ..ended_step(3, Kind::Sleep, State::Succeeded)
        },
        StepView {
            child_workflow_run_id: Some(run_id(12)),
            name: Some("ship_order".to_owned()),
            turn: StepTurnView::OlderThanListed,
            child: Some(ChildRunView {
                state: WorkflowRunState::Cancelled,
                open_steps: 0,
                ended_steps: 6,
                failed_steps: 1,
            }),
            ..ended_step(4, Kind::ChildWorkflow, State::Cancelled)
        },
        StepView {
            due_at: Some(at_second(3_000)),
            ended_at: None,
            turn: StepTurnView::Running,
            wait_members: vec![2, 4],
            ..ended_step(5, Kind::WaitForFirst, State::Started)
        },
        StepView {
            published_name: Some("stage".to_owned()),
            ..ended_step(6, Kind::PublishedValue, State::Succeeded)
        },
    ]
}

/// Wake-up `generation`: it began at that many seconds and took `micros`.
fn turn(generation: i64, worker_id: i32, micros: i64, ended_how: WakeUpEndCode) -> WakeUpTurnView {
    WakeUpTurnView {
        generation,
        began_at: at_second(generation * 30),
        ended_at: at(generation * 30_000_000 + micros),
        worker_id,
        steps_recorded: 0,
        ended_how: ended_how.as_str(),
        exit_kind: None,
        exit_value: None,
    }
}

/// The turns of the durable run: it suspended twice, its worker process died,
/// and the reordered code quarantined it.
fn durable_turns() -> Vec<WakeUpTurnView> {
    vec![
        WakeUpTurnView {
            steps_recorded: 4,
            ..turn(1, 7, 12_400, WakeUpEndCode::Suspended)
        },
        WakeUpTurnView {
            steps_recorded: 1,
            ..turn(2, 7, 812, WakeUpEndCode::Suspended)
        },
        WakeUpTurnView {
            exit_kind: Some(ChildProcessExitKind::OsSignal.as_str()),
            exit_value: Some(9),
            ..turn(
                3,
                7,
                4_820_000,
                WakeUpEndCode::CrashedAloneInFreshChildProcess,
            )
        },
        turn(4, 8, 48_200, WakeUpEndCode::QuarantinedWorkflowRun),
    ]
}

/// A graph run that waits on a quarantined child run and on a signal. Its
/// engine runs a turn now.
fn waiting_graph_run() -> WorkflowRunView {
    WorkflowRunView {
        workflow_run_id: run_id(11),
        root_workflow_run_id: run_id(10),
        parent_workflow_run_id: Some(run_id(10)),
        parent_step_seq: Some(4),
        workflow_name: "order_graph".to_owned(),
        version: 1,
        form: "GRAPH",
        origin: WorkflowOrigin::ChildStart,
        depth: 1,
        build_stage: Some(GraphBuildStage::Built),
        segment: None,
        open_steps: 4,
        wait_summary: Some(
            quarantined_child_wait(run_id(12)).expect("the text of a workflow run id"),
        ),
        deadline: Some(at_second(900)),
        wake_up: Some(WakeUpView {
            queue_state: WakeUpQueueState::Claimed,
            due_at: at_second(60),
            claimed_at: Some(at_second(61)),
            claim_generation: Some(5),
            worker_id: Some(7),
            priority: 50,
        }),
        ..active_durable_run()
    }
}

fn node(
    step_seq: i32,
    node_id: &str,
    kind: &'static str,
    depends_on: Vec<GraphEdgeView>,
) -> GraphNodeView {
    GraphNodeView {
        step_seq,
        node_id: node_id.to_owned(),
        kind,
        depends_on,
    }
}

const fn edge(from_step_seq: i32, allow_failure: bool) -> GraphEdgeView {
    GraphEdgeView {
        from_step_seq,
        allow_failure,
    }
}

/// One node of each kind.
fn graph_nodes() -> Vec<GraphNodeView> {
    vec![
        node(1, "approval", "SIGNAL_WAIT", Vec::new()),
        node(2, "nap", "SLEEP", Vec::new()),
        node(3, "charge", "TASK", vec![edge(1, false)]),
        node(4, "ship", "CHILD_WORKFLOW", vec![edge(2, false)]),
        node(5, "both", "JOIN", vec![edge(3, true), edge(4, false)]),
    ]
}

fn node_step(
    step_seq: i32,
    node_id: &str,
    kind: WorkflowStepKind,
    state: WorkflowStepState,
) -> StepView {
    StepView {
        node_id: Some(node_id.to_owned()),
        segment: None,
        ended_at: None,
        remaining_dependencies: Some(0),
        ..ended_step(step_seq, kind, state)
    }
}

/// The steps of the graph: the sleep ended, the signal wait and the child run
/// are open, and the other nodes wait for them.
fn graph_steps() -> Vec<StepView> {
    use WorkflowStepKind as Kind;
    use WorkflowStepState as State;
    vec![
        StepView {
            due_at: Some(at_second(600)),
            ..node_step(1, "approval", Kind::SignalWait, State::Started)
        },
        StepView {
            due_at: Some(at_second(90)),
            ended_at: Some(at_second(90)),
            ..node_step(2, "nap", Kind::Sleep, State::Succeeded)
        },
        StepView {
            started_at: None,
            remaining_dependencies: Some(1),
            ..node_step(3, "charge", Kind::QueuedTask, State::Pending)
        },
        StepView {
            child_workflow_run_id: Some(run_id(12)),
            ..node_step(4, "ship", Kind::ChildWorkflow, State::Started)
        },
        StepView {
            started_at: None,
            remaining_dependencies: Some(2),
            ..node_step(5, "both", Kind::Join, State::Pending)
        },
    ]
}

/// A run that failed while it was ending, with a destroyed key.
fn failed_run() -> WorkflowRunView {
    WorkflowRunView {
        idempotency_key_erased: true,
        state: WorkflowRunState::Failed,
        state_code: WorkflowRunStateCode::Ended,
        allowed_commands: Vec::new(),
        end_kind: Some(RunEndKind::Failed),
        limit_place: LimitPlace::PlaceReleased,
        failed_steps: 1,
        pause_reason: Some(PauseReason::Operator),
        segment: Some(3),
        intended_end: Some(WorkflowRunState::Failed),
        running_steps: Some(RunningSteps::LetRunningStepsFinish),
        pending_version_id: Some(9),
        ended_at: Some(at_second(300)),
        end_window_ends_at: Some(at_second(400)),
        result: Some(ValueView::Stored { bytes: 7 }),
        failure: Some(FailureView {
            code: "CLAIM_REJECTED".to_owned(),
            message: Some("the claim has no receipt".to_owned()),
            data: Some(ValueView::Stored { bytes: 31 }),
        }),
        ..active_durable_run()
    }
}

fn quarantined_durable_detail() -> WorkflowDetailView {
    WorkflowDetailView {
        run: quarantined_durable_run(),
        steps: durable_steps(),
        steps_truncated: false,
        graph: None,
        open_waits: vec![open_wait(
            5,
            WorkflowStepKind::WaitForFirst,
            &["approval", "perennial.end_request"],
            Some(at_second(3_000)),
        )],
        signals: vec![waiting_signal("note", 70)],
        signals_truncated: false,
        published_values: published_values(),
        end_hooks: vec![waiting_hook()],
        wake_ups: durable_turns(),
        wake_ups_truncated: false,
    }
}

fn waiting_graph_detail() -> WorkflowDetailView {
    WorkflowDetailView {
        run: waiting_graph_run(),
        steps: graph_steps(),
        steps_truncated: false,
        graph: Some(graph_nodes()),
        open_waits: vec![open_wait(
            1,
            WorkflowStepKind::SignalWait,
            &["approval"],
            Some(at_second(600)),
        )],
        signals: Vec::new(),
        signals_truncated: false,
        published_values: Vec::new(),
        end_hooks: Vec::new(),
        wake_ups: vec![turn(1, 7, 3_100, WakeUpEndCode::ReArmed)],
        wake_ups_truncated: false,
    }
}

/// The steps of the third segment of the failed run: a wait that a signal
/// ended, and a task that failed. The ended segments have 40 steps.
fn failed_steps() -> Vec<StepView> {
    vec![
        ended_step(
            41,
            WorkflowStepKind::WaitForFirst,
            WorkflowStepState::Succeeded,
        ),
        StepView {
            task_run_id: Some(run_id(2)),
            error_code: Some("CLAIM_REJECTED".to_owned()),
            ..ended_step(42, WorkflowStepKind::QueuedTask, WorkflowStepState::Failed)
        },
    ]
}

fn failed_detail() -> WorkflowDetailView {
    WorkflowDetailView {
        run: failed_run(),
        steps: failed_steps(),
        steps_truncated: true,
        graph: None,
        open_waits: Vec::new(),
        signals: vec![
            received_signal("receipt", 20, 41),
            waiting_signal("note", 70),
        ],
        signals_truncated: true,
        published_values: Vec::new(),
        end_hooks: ended_hooks(),
        wake_ups: vec![turn(1, 7, 9_000, WakeUpEndCode::WorkflowRunEnded)],
        wake_ups_truncated: true,
    }
}

fn quarantined_entry() -> WorkflowEntryView {
    WorkflowEntryView {
        workflow_run_id: run_id(10),
        retention_class_id: 2,
        workflow_name: "claim_flow".to_owned(),
        version: 3,
        form: "DURABLE_FUNCTION",
        origin: WorkflowOrigin::CallerStart,
        depth: 0,
        state: WorkflowRunState::Quarantined,
        state_code: WorkflowRunStateCode::Quarantined,
        end_kind: None,
        limit_place: LimitPlace::HoldsPlace,
        build_stage: None,
        started_at: at_second(0),
        due_at: at_second(0),
        deadline: Some(at_second(3_600)),
        ended_at: None,
    }
}

fn completed_entry() -> WorkflowEntryView {
    WorkflowEntryView {
        workflow_run_id: run_id(13),
        workflow_name: "order_graph".to_owned(),
        form: "GRAPH",
        state: WorkflowRunState::Completed,
        state_code: WorkflowRunStateCode::Ended,
        end_kind: Some(RunEndKind::Completed),
        limit_place: LimitPlace::NoRunLimit,
        build_stage: Some(GraphBuildStage::Built),
        deadline: None,
        ended_at: Some(at_second(40)),
        ..quarantined_entry()
    }
}

fn entries() -> PageView<WorkflowEntryView> {
    PageView {
        entries: vec![quarantined_entry(), completed_entry()],
        next_cursor: None,
        has_more: false,
    }
}

fn quarantines() -> PageView<QuarantineEntryView> {
    PageView {
        entries: vec![QuarantineEntryView {
            workflow_run_id: run_id(10),
            retention_class_id: 2,
            workflow_name: "claim_flow".to_owned(),
            version: 3,
            state: WorkflowRunState::Quarantined,
            reason: QuarantineReason::JournalMismatch,
            quarantine_id: 11,
            since: at_second(120),
            started_at: at_second(0),
            detail: MISMATCH_DETAIL.to_owned(),
        }],
        next_cursor: None,
        has_more: false,
    }
}

/// The end of a turn: an event with times and with values that can be absent.
fn history() -> PageView<HistoryEventView> {
    let ended = HistoryEventRead {
        at: at_second(9),
        notice: FeedNotice {
            event: FeedEventNotice::WorkflowRun {
                event: WorkflowRunNotice::WakeUpEnded {
                    run: run_id(1),
                    generation: 4,
                    began_at: at_second(8),
                    ended_at: at_second(9),
                    worker_id: 7,
                    steps_recorded: 2,
                    ended_how: WakeUpEndCode::Suspended,
                    exit_kind: OptionalExitKind::Absent,
                    exit_value: OptionalCount::Absent,
                },
            },
        },
    };
    PageView {
        entries: vec![HistoryEventView::of(&ended).expect("the view of the event")],
        next_cursor: None,
        has_more: false,
    }
}

/// The times of a step whose first attempt failed and whose second one runs.
fn step_timing() -> StepTimingView {
    let attempt = |attempt, second, end| AttemptTimesView {
        attempt,
        due_at: at_second(second),
        claimed_at: Some(at_second(second + 1)),
        began_at: Some(at_second(second + 2)),
        worker_id: Some(7),
        end,
    };
    let retried = AttemptEndView::Retried {
        ended_at: at_second(5),
        error_code: "TIMEOUT".to_owned(),
    };
    let failed = AttemptEndView::Final {
        ended_at: at_second(9),
        outcome: RunEndKind::Failed,
        error_code: Some("CLAIM_REJECTED".to_owned()),
    };
    StepTimingView {
        steps: vec![
            StepTimesView {
                step_seq: 1,
                attempts: vec![attempt(1, 0, retried), attempt(2, 10, AttemptEndView::Open)],
            },
            StepTimesView {
                step_seq: 2,
                attempts: vec![attempt(1, 4, failed)],
            },
        ],
        attempts_truncated: false,
    }
}

pub(super) fn examples() -> Vec<Example> {
    vec![
        Example::of("workflowPage", "Page<WorkflowEntry>", &entries()),
        Example::of(
            "quarantinedDurableRun",
            "WorkflowDetail",
            &quarantined_durable_detail(),
        ),
        Example::of("waitingGraphRun", "WorkflowDetail", &waiting_graph_detail()),
        Example::of("failedRun", "WorkflowDetail", &failed_detail()),
        Example::of("quarantinePage", "Page<Quarantine>", &quarantines()),
        Example::of("stepTiming", "StepTiming", &step_timing()),
        Example::of("runHistory", "Page<HistoryEvent>", &history()),
    ]
}
