//! The examples of task runs, run lists, run limits and schedules.

use super::parts::published_values;
use super::{at_second, run_id, Example};
use crate::catalog::{
    AttemptEndedBy, ChildProcessExitKind, LimitPlace, QuarantineReason, RunEndKind,
    TaskRunStateCode, WorkflowRunStateCode,
};
use crate::core::lifecycle::attempt::AttemptQueueState;
use crate::core::task::TaskRunOrigin;
use crate::web::ops_routes::{
    LimitRunsView, LimitedRunView, QuarantineMarkView, RunKindView, RunPageView, RunSummaryView,
    StandingView, StateView,
};
use crate::web::recent_tasks::{
    EndsView, ErrorCount, ErrorFamily, GroupView, RecentSummaryView, RunStatus, StatusCount,
    WindowView,
};
use crate::web::schedule_fires::{FiredByView, FiredRunView, ScheduleFireView};
use crate::web::started_by::StartedByView;
use crate::web::time_text::{task_run_text, workflow_run_text, RunIdView};
use crate::web::view::{
    AttemptStatusView, AttemptView, EndedRunView, LifecycleView, LiveAttemptView, PageView,
    RunLimitView, ScheduleView, TaskDetailView, TaskEntryView, TaskRunView, ValueView,
};

fn page<T>(entries: Vec<T>) -> PageView<T> {
    PageView {
        entries,
        next_cursor: Some("next".to_owned()),
        has_more: true,
    }
}

fn waiting_entry() -> TaskEntryView {
    TaskEntryView {
        task_run_id: run_id(1),
        retention_class_id: 1,
        task_name: "send_invoice".to_owned(),
        queue_name: Some("default".to_owned()),
        attempt: Some(1),
        worker_id: None,
        claimed_at: None,
        began_at: None,
        error_code: None,
        origin: TaskRunOrigin::Send,
        priority: 50,
        max_attempts: 3,
        sent_at: at_second(0),
        due_at: at_second(0),
        deadline: Some(at_second(3_600)),
        state: TaskRunStateCode::Waiting,
        end_outcome: None,
        ended_at: None,
        rerun_of_task_run_id: None,
    }
}

fn failed_rerun_entry() -> TaskEntryView {
    TaskEntryView {
        task_run_id: run_id(2),
        attempt: Some(3),
        worker_id: Some(7),
        claimed_at: Some(at_second(80)),
        began_at: Some(at_second(81)),
        error_code: Some("CARD_DECLINED".to_owned()),
        origin: TaskRunOrigin::Rerun,
        deadline: None,
        state: TaskRunStateCode::Ended,
        end_outcome: Some(RunEndKind::Failed),
        ended_at: Some(at_second(90)),
        rerun_of_task_run_id: Some(run_id(1)),
        ..waiting_entry()
    }
}

/// Attempt `attempt`, which ran for four seconds on worker 7 and ended with
/// `status`.
fn ended_attempt(attempt: i16, status: AttemptStatusView) -> AttemptView {
    let begun = i64::from(attempt) * 10;
    AttemptView {
        attempt,
        status,
        claims: 1,
        worker_id: Some(7),
        claimed_at: Some(at_second(begun)),
        began_at: Some(at_second(begun + 1)),
        ended_at: Some(at_second(begun + 5)),
        retry_due_at: None,
        ended_by: Some(AttemptEndedBy::Worker),
        exit_kind: None,
        exit_value: None,
        error_code: None,
        error_message: None,
    }
}

fn retried_attempt() -> AttemptView {
    AttemptView {
        retry_due_at: Some(at_second(20)),
        error_code: Some("TASK_TIMEOUT".to_owned()),
        error_message: Some("the attempt passed its timeout of 30 s".to_owned()),
        ..ended_attempt(1, AttemptStatusView::Superseded)
    }
}

/// Attempt 2: a drain of worker 7 released it, then worker 8 took it on.
fn released_attempt() -> AttemptView {
    AttemptView {
        ended_by: None,
        ..ended_attempt(2, AttemptStatusView::ReleasedAtDrain)
    }
}

fn live_attempt() -> AttemptView {
    AttemptView {
        claims: 2,
        worker_id: Some(8),
        ended_at: None,
        ended_by: None,
        ..ended_attempt(
            2,
            AttemptStatusView::Live {
                state: AttemptQueueState::Begun.as_str(),
            },
        )
    }
}

fn crashed_attempt() -> AttemptView {
    AttemptView {
        ended_by: Some(AttemptEndedBy::Recovery),
        exit_kind: Some(ChildProcessExitKind::OsSignal.as_str()),
        exit_value: Some(9),
        error_code: Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()),
        error_message: Some("the child process ended by signal 9".to_owned()),
        ..ended_attempt(
            3,
            AttemptStatusView::Final {
                outcome: RunEndKind::Failed,
            },
        )
    }
}

fn running_lifecycle() -> LifecycleView {
    LifecycleView::Live(LiveAttemptView {
        state: AttemptQueueState::Begun.as_str(),
        state_code: TaskRunStateCode::Running,
        limit_place: LimitPlace::HoldsPlace,
        attempt: 2,
        claims: 2,
        suspect_count: 0,
        due_at: at_second(20),
        arrives_at: Some(at_second(20)),
        claimed_at: Some(at_second(26)),
        begun_at: Some(at_second(27)),
        lease_until: Some(at_second(57)),
        stop_requested_at: Some(at_second(40)),
        worker_id: Some(8),
        claim_generation: Some(4),
    })
}

fn failed_lifecycle() -> LifecycleView {
    LifecycleView::Ended(EndedRunView {
        outcome: RunEndKind::Failed,
        ended_by: AttemptEndedBy::Recovery,
        ended_at: at_second(35),
        final_attempt: Some(3),
        claims: Some(3),
        worker_id: Some(7),
        began_at: Some(at_second(31)),
        exit_kind: Some(ChildProcessExitKind::OsSignal.as_str()),
        exit_value: Some(9),
        error_code: Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()),
        error_message: Some("the child process ended by signal 9".to_owned()),
        result: None,
        error_data: Some(ValueView::Erased),
    })
}

fn completed_lifecycle() -> LifecycleView {
    LifecycleView::Ended(EndedRunView {
        outcome: RunEndKind::Completed,
        ended_by: AttemptEndedBy::Worker,
        ended_at: at_second(15),
        final_attempt: Some(1),
        claims: Some(1),
        worker_id: Some(7),
        began_at: Some(at_second(11)),
        exit_kind: None,
        exit_value: None,
        error_code: None,
        error_message: None,
        result: Some(ValueView::Stored { bytes: 42 }),
        error_data: None,
    })
}

/// A run that a durable function's step sent.
fn step_task_run(lifecycle: LifecycleView) -> TaskRunView {
    TaskRunView {
        task_run_id: run_id(1),
        retention_class_id: 1,
        task_name: "send_invoice".to_owned(),
        queue_name: Some("default".to_owned()),
        run_limit_id: Some(3),
        priority: 50,
        max_attempts: 3,
        origin: TaskRunOrigin::WorkflowStep,
        workflow_run_id: Some(run_id(10)),
        step_seq: Some(2),
        started_by: StartedByView::WorkflowRun {
            run_id: run_id(10),
            step_seq: Some(2),
        },
        rerun_of_task_run_id: None,
        rerun_root_task_run_id: None,
        trace_id: Some(run_id(90)),
        sent_at: at_second(0),
        due_at: at_second(0),
        deadline: Some(at_second(3_600)),
        lifecycle,
    }
}

fn plain_task_run(lifecycle: LifecycleView) -> TaskRunView {
    TaskRunView {
        queue_name: None,
        run_limit_id: None,
        origin: TaskRunOrigin::Rerun,
        workflow_run_id: None,
        step_seq: None,
        started_by: StartedByView::None,
        rerun_of_task_run_id: Some(run_id(2)),
        rerun_root_task_run_id: Some(run_id(2)),
        trace_id: None,
        deadline: None,
        ..step_task_run(lifecycle)
    }
}

/// A run whose second attempt was released at a drain and runs again.
fn running_task() -> TaskDetailView {
    TaskDetailView {
        run: step_task_run(running_lifecycle()),
        attempts: vec![retried_attempt(), released_attempt(), live_attempt()],
        published_values: Vec::new(),
    }
}

fn failed_task() -> TaskDetailView {
    TaskDetailView {
        run: plain_task_run(failed_lifecycle()),
        attempts: vec![retried_attempt(), crashed_attempt()],
        published_values: Vec::new(),
    }
}

fn completed_task() -> TaskDetailView {
    TaskDetailView {
        run: plain_task_run(completed_lifecycle()),
        attempts: vec![ended_attempt(
            1,
            AttemptStatusView::Final {
                outcome: RunEndKind::Completed,
            },
        )],
        published_values: published_values(),
    }
}

fn listed_task_run() -> RunSummaryView {
    RunSummaryView {
        kind: RunKindView::TaskRun,
        run_id: task_run_text(run_id(1)).expect("the text of a task run id"),
        retention_class_id: 1,
        name: "send_invoice".to_owned(),
        workflow_version: None,
        state: StateView::Task(TaskRunStateCode::Ended),
        sent_at: at_second(0),
        end: Some(RunEndKind::Completed),
        quarantine: None,
    }
}

fn listed_quarantined_run() -> RunSummaryView {
    RunSummaryView {
        kind: RunKindView::WorkflowRun,
        run_id: workflow_run_text(run_id(10)).expect("the text of a workflow run id"),
        retention_class_id: 2,
        name: "claim_flow".to_owned(),
        workflow_version: Some(3),
        state: StateView::Workflow(WorkflowRunStateCode::Quarantined),
        sent_at: at_second(0),
        end: None,
        quarantine: Some(QuarantineMarkView {
            quarantine_id: 11,
            reason: QuarantineReason::JournalMismatch,
            since: at_second(120),
        }),
    }
}

fn limit_runs() -> LimitRunsView {
    LimitRunsView {
        entries: vec![
            LimitedRunView {
                run: listed_quarantined_run(),
                key_digest: run_id(80),
                standing: StandingView::HoldsPlace {
                    place: 1,
                    taken_at: at_second(5),
                },
                line: Some("limit place held by a quarantined run"),
            },
            LimitedRunView {
                run: listed_task_run(),
                key_digest: run_id(80),
                standing: StandingView::WaitsForPlace { arrival_seq: 9 },
                line: None,
            },
        ],
        next_cursor: None,
        has_more: false,
        position: "fp_1".to_owned(),
    }
}

fn run_limits() -> PageView<RunLimitView> {
    page(vec![
        RunLimitView {
            name: "per_customer".to_owned(),
            max_open: 4,
            when_full: "WAIT",
            place_reuse_after_seconds: None,
            holders: 4,
            waiters: 6,
            active_keys: 12,
        },
        RunLimitView {
            name: "burst".to_owned(),
            max_open: 10,
            when_full: "REFUSE",
            place_reuse_after_seconds: Some(60.0),
            holders: 2,
            waiters: 0,
            active_keys: 1,
        },
    ])
}

fn schedules() -> PageView<ScheduleView> {
    let firing = ScheduleView {
        name: "nightly_report".to_owned(),
        owner: "CODE",
        firing_state: "FIRING",
        pattern: "daily 03:00".to_owned(),
        timezone: "UTC".to_owned(),
        catch_up: 1,
        retention_class_id: 1,
        next_fire_at: at_second(7_200),
        next_fires: vec![at_second(7_200), at_second(93_600)],
        last_fire_at: None,
        last_fire_subject_id: None,
        paused_at: None,
        fire_count: 0,
        skipped_since_fire: 0,
    };
    let paused = ScheduleView {
        name: "customer_digest".to_owned(),
        owner: "DATA",
        firing_state: "PAUSED",
        pattern: "daily 04:00".to_owned(),
        timezone: "Europe/Berlin".to_owned(),
        catch_up: 1,
        retention_class_id: 1,
        next_fire_at: at_second(7_200),
        next_fires: Vec::new(),
        last_fire_at: Some(at_second(0)),
        last_fire_subject_id: Some(RunIdView::Task(run_id(1))),
        paused_at: Some(at_second(60)),
        fire_count: 12,
        skipped_since_fire: 1,
    };
    page(vec![firing, paused])
}

/// The newest runs: one of each kind of count, and a full window.
fn recent_tasks() -> RecentSummaryView {
    let count = |status, count| StatusCount { status, count };
    let group = |name: &str| GroupView {
        name: name.to_owned(),
        counts: vec![count(RunStatus::Completed, 8), count(RunStatus::Failed, 1)],
    };
    RecentSummaryView {
        window: WindowView::Newest {
            runs: 5_000,
            full: true,
            oldest_sent_at: at_second(0),
            as_of: at_second(120),
        },
        statuses: vec![
            count(RunStatus::WaitsForPlace, 2),
            count(RunStatus::Completed, 8),
        ],
        errors: vec![ErrorCount {
            code: "CARD_DECLINED".to_owned(),
            family: ErrorFamily::Declared,
            count: 1,
        }],
        tasks: vec![group("send_invoice")],
        queues: vec![group("default")],
        workers: vec![group("7")],
        ends: vec![EndsView {
            from: at_second(0),
            completed: 8,
            failed: 1,
            cancelled: 0,
            deadline_passed: 0,
        }],
        matching: 11,
        entries: vec![failed_rerun_entry()],
    }
}

/// The summary of a database with no task run.
fn no_recent_tasks() -> RecentSummaryView {
    RecentSummaryView {
        window: WindowView::Empty,
        statuses: Vec::new(),
        errors: Vec::new(),
        tasks: Vec::new(),
        queues: Vec::new(),
        workers: Vec::new(),
        ends: Vec::new(),
        matching: 0,
        entries: Vec::new(),
    }
}

fn schedule_fires() -> PageView<ScheduleFireView> {
    let fired = |run_id, run| ScheduleFireView::Fired {
        fire_time: at_second(0),
        run_id,
        target_name: "nightly_report".to_owned(),
        fired_by: FiredByView::Scheduler,
        run,
        skipped_before: 0,
    };
    page(vec![
        fired(
            RunIdView::Task(run_id(1)),
            FiredRunView::Open {
                state: StateView::Task(TaskRunStateCode::Running),
            },
        ),
        fired(
            RunIdView::Workflow(run_id(2)),
            FiredRunView::Ended {
                end_kind: RunEndKind::Failed,
                ended_at: at_second(9),
            },
        ),
        ScheduleFireView::Refused {
            fire_time: at_second(0),
            cause: "RUN_LIMIT_FULL",
            skipped_before: 2,
        },
    ])
}

pub(super) fn examples() -> Vec<Example> {
    vec![
        Example::of(
            "taskPage",
            "Page<TaskEntry>",
            &page(vec![waiting_entry(), failed_rerun_entry()]),
        ),
        Example::of("runningTask", "TaskDetail", &running_task()),
        Example::of("failedTask", "TaskDetail", &failed_task()),
        Example::of("completedTask", "TaskDetail", &completed_task()),
        Example::of(
            "runPage",
            "RunPage",
            &RunPageView {
                entries: vec![listed_task_run(), listed_quarantined_run()],
                next_cursor: Some("next".to_owned()),
                has_more: true,
                position: "fp_1".to_owned(),
                scan_limit_reached: false,
            },
        ),
        Example::of("limitRunsPage", "LimitRunsPage", &limit_runs()),
        Example::of("runLimitPage", "Page<RunLimit>", &run_limits()),
        Example::of("schedulePage", "Page<DataSchedule>", &schedules()),
        Example::of("recentTasks", "RecentTasks", &recent_tasks()),
        Example::of("noRecentTasks", "RecentTasks", &no_recent_tasks()),
        Example::of("scheduleFires", "Page<ScheduleFire>", &schedule_fires()),
    ]
}
