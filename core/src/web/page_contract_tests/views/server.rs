//! The examples of the views that are not about one run: the page's own
//! facts, health, workers, queues, the feed, and the answers of a command.

use std::time::Duration;

use super::{at_second, run_id, Example};
use crate::web::app::{ActionsDisabledReason, MetaResponse};
use crate::web::child_exits::{ChildExitGroupView, ChildExitsView};
use crate::web::commands::CommandView;
use crate::web::common::{ApiCode, ErrorBody, RefusalFacts, RefusedQueryValue};
use crate::web::due_history::{DueCountsView, DueHistoryView, DuePointView};
use crate::web::feed_stream::{kind_text, EventView, GroupView};
use crate::web::fleet_now::{
    BusySeatsView, CapView, CapsView, CoverageView, FleetView, HeldTaskState, HeldTasksView,
    NamedCountView, OldestView, PartView, QueueCapView, ServedClassView, WaitingView,
    WakeUpCountView, WakeUpsView,
};
use crate::web::name_list::NameListView;
use crate::web::ops_routes::{CheckView, HealthView, RefusedCallCountView, RefusedHeldCallsView};
use crate::web::routes::PausedQueueView;
use crate::web::schema::{SchemaState, SchemaStatus};
use crate::web::time_text::RunIdView;
use crate::web::worker_configuration::{WorkerConfigurationView, WorkerStartView};
use crate::web::worker_facts::{
    AppDatabaseWithoutListenView, ChildDrain, ChildFacts, ChildState, SeatFacts, SnapshotFacts,
    TelemetryState, WorkerFacts, WorkerFactsRead, WorkerLiveness,
};
use crate::web::worker_load::WorkerLoadView;
use crate::web::Actions;
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::config::worker_profile::{
    MemoryBytes, MemoryLimitSetting, TaskCount, TaskLimitSetting,
};
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::class_coverage::StreamCoverageState;
use perennial_core_store::broker::ops::worker_configuration::{
    QueuePriority, RegisteredWorker, WorkerStart,
};
use perennial_core_store::broker::ops::worker_load::{LoadPoint, LoadWindow, WorkerLoad};
use perennial_core_store::broker::registries::{
    ChildrenConfiguration, ModeConfiguration, StartedConfiguration, TurnConfiguration,
    TurnsConfiguration, WorkerConfiguration,
};

/// The facts of a page that may send commands.
fn acting_meta() -> MetaResponse {
    MetaResponse {
        perennial_version: "0.9.0".to_owned(),
        base_path: "/monitoring".to_owned(),
        actions: Actions::Enabled,
        can_act: true,
        schema: SchemaStatus {
            state: SchemaState::Match,
            version: Some(1),
            expected_version: 1,
        },
        actions_disabled_reason: None,
        trace_link_template: Some("https://traces.example/{trace_id}".to_owned()),
        commands: &["cancel_task", "drain_worker"],
    }
}

/// The facts of a page on a database with no Perennial schema.
fn meta_without_schema() -> MetaResponse {
    MetaResponse {
        perennial_version: "0.9.0".to_owned(),
        base_path: "/".to_owned(),
        actions: Actions::Disabled,
        can_act: false,
        schema: SchemaStatus {
            state: SchemaState::Absent,
            version: None,
            expected_version: 1,
        },
        actions_disabled_reason: Some(ActionsDisabledReason::SchemaIncompatible),
        trace_link_template: None,
        commands: &[],
    }
}

fn health() -> HealthView {
    HealthView {
        checks: vec![
            CheckView {
                name: "SCHEMA",
                status: "PASSING",
                detail: "the schema is at version 1".to_owned(),
            },
            CheckView {
                name: "FEED_READER_LAG",
                status: "FAILING",
                detail: "reader audit is 900 positions behind".to_owned(),
            },
        ],
        refused_held_calls: RefusedHeldCallsView {
            window_seconds: 86_400.0,
            by_code: vec![
                refused_calls("REASON", "RUN_LIMIT_FULL", 12),
                refused_calls("INVALID_CALL", "INPUT_REFUSED", 4),
                refused_calls("DEPLOY", "TASK_NOT_REGISTERED", 1),
            ],
        },
    }
}

fn refused_calls(kind: &'static str, code: &'static str, calls: u64) -> RefusedCallCountView {
    RefusedCallCountView { kind, code, calls }
}

fn child(pid: i32, execution: ExecutionMode, state: ChildState, drain: ChildDrain) -> ChildFacts {
    ChildFacts {
        pid,
        execution,
        state,
        occupants: 1,
        stuck: 0,
        drain,
    }
}

/// The children of a worker, one in each state; the draining one has a stuck
/// occupant, and its drain clock runs.
fn children() -> Vec<ChildFacts> {
    vec![
        child(
            9_001,
            ExecutionMode::SharedAsync,
            ChildState::Serving,
            ChildDrain::NoDrainClock,
        ),
        child(
            9_002,
            ExecutionMode::SharedThread,
            ChildState::Closing,
            ChildDrain::NoDrainClock,
        ),
        ChildFacts {
            stuck: 1,
            ..child(
                9_003,
                ExecutionMode::SharedAsync,
                ChildState::Draining,
                ChildDrain::Running {
                    started_at: at_second(100),
                    deadline: at_second(130),
                },
            )
        },
        child(
            9_004,
            ExecutionMode::Isolated,
            ChildState::Killed,
            ChildDrain::NoDrainClock,
        ),
    ]
}

fn snapshot() -> SnapshotFacts {
    SnapshotFacts {
        snapshot_at: at_second(115),
        hostname: "host-a".to_owned(),
        pid: 4_242,
        memory_bytes: Some(1_000_000),
        children_memory_bytes: None,
        cpu_millicores: Some(250),
        children_cpu_millicores: Some(1_500),
        attempts_running: 3,
        attempts_claimed: 1,
        wake_ups_running: 1,
        seats: SeatFacts {
            isolated: 2,
            shared_async: 4,
            shared_thread: 1,
            down: 1,
        },
        telemetry: TelemetryState::Serving,
        profile_name: Some("mixed".to_owned()),
        queues: vec!["default".to_owned(), "bulk".to_owned()],
        child_process_count: 4,
        children: children(),
        tasks_without_body: vec!["old_task".to_owned()],
        tasks_without_body_count: 1,
        app_databases_without_listen: vec![
            AppDatabaseWithoutListenView {
                name: "billing".to_owned(),
                since: at_second(-120),
            },
            AppDatabaseWithoutListenView {
                name: "crm".to_owned(),
                since: at_second(0),
            },
        ],
    }
}

/// Worker `worker_id` with `liveness`, which wrote no snapshot.
fn worker(worker_id: i32, liveness: WorkerLiveness) -> WorkerFacts {
    WorkerFacts {
        worker_id,
        started_at: at_second(0),
        last_beat_at: at_second(118),
        liveness,
        start: WorkerStartView::from(&worker_start()),
        snapshot: None,
    }
}

/// One worker in each liveness.
fn workers() -> WorkerFactsRead {
    WorkerFactsRead {
        workers: vec![
            WorkerFacts {
                snapshot: Some(snapshot()),
                ..worker(7, WorkerLiveness::Live)
            },
            worker(
                8,
                WorkerLiveness::Draining {
                    requested_at: at_second(110),
                },
            ),
            worker(
                9,
                WorkerLiveness::Stopped {
                    stopped_at: at_second(60),
                },
            ),
            worker(
                10,
                WorkerLiveness::Dead {
                    dead_at: at_second(50),
                },
            ),
        ],
        database_time: at_second(120),
        database_round_trip_ms: 0.8,
    }
}

/// The load of a worker in an hour: it wrote no snapshot for a time, and it
/// measured no memory at first.
fn worker_load() -> WorkerLoadView {
    let window = LoadWindow::Hour;
    let from = at_second(0);
    let point = |bucket: i32, seats_busy: i32, memory_bytes: Option<i64>| LoadPoint {
        from: from + window.bucket() * bucket,
        seats: 7,
        seats_down: 1,
        seats_busy,
        seats_busy_mean: f64::from(seats_busy) / 2.0,
        attempts_claimed: 1,
        cpu_millicores: Some(250),
        children_cpu_millicores: Some(1_500),
        memory_bytes,
        children_memory_bytes: None,
    };
    let load = WorkerLoad {
        from,
        until: from + window.length(),
        points: vec![
            point(0, 2, None),
            point(2, 5, Some(1_000_000)),
            point(100, 7, Some(3_000_000)),
            point(102, 0, Some(2_000_000)),
        ],
    };
    WorkerLoadView::of(7, window, &load)
}

/// A worker with isolated and shared async children, and with no thread child.
fn worker_start() -> WorkerStart {
    let bounded = "a number inside its bound";
    let children = |children, seats_per_child, connections_per_child| ChildrenConfiguration {
        children,
        seats_per_child,
        connections_per_child,
        replaced_after: TaskLimitSetting::TaskLimit {
            tasks: TaskCount::try_from(100).expect(bounded),
        },
        replaced_above: MemoryLimitSetting::NoMemoryLimit {},
    };
    WorkerStart {
        death_span: Duration::from_secs(185),
        claim_lease: Duration::from_secs(60),
        configuration: StartedConfiguration::OfProfile(Box::new(WorkerConfiguration {
            beat_interval: Duration::from_secs(30),
            self_stop_after: Duration::from_secs(120),
            drain_timeout: Duration::from_secs(300),
            claims_past_seats: 0,
            connections: 10,
            isolated: ModeConfiguration::Children(children(2, 1, 2)),
            shared_async: ModeConfiguration::Children(ChildrenConfiguration {
                replaced_after: TaskLimitSetting::NoTaskLimit {},
                replaced_above: MemoryLimitSetting::MemoryLimit {
                    bytes: MemoryBytes::try_from(536_870_912).expect(bounded),
                },
                ..children(2, 20, 20)
            }),
            shared_thread: ModeConfiguration::NoChildren,
            turns: TurnsConfiguration::Turns(TurnConfiguration {
                linger: Duration::from_secs(2),
                time_slice: Duration::from_secs(10),
                time_limit: Duration::from_secs(60),
                crash_limit: 3,
            }),
        })),
    }
}

fn registered_worker() -> RegisteredWorker {
    let queue = |queue: &str, priority| QueuePriority {
        queue: queue.to_owned(),
        priority,
    };
    RegisteredWorker {
        start: worker_start(),
        queues: vec![queue("reports", 10), queue("default", 50)],
    }
}

/// One event of each kind.
fn feed_group() -> GroupView {
    GroupView {
        position: "fp_1".to_owned(),
        sequenced_at: at_second(120),
        events: FeedEventKind::ALL
            .into_iter()
            .map(|kind| EventView {
                kind: kind_text(kind),
                subject: Some(RunIdView::Workflow(run_id(10))),
                other: Some(RunIdView::Task(run_id(1))),
                code: 1,
                detail: 0,
                number: 4,
                at: at_second(119),
            })
            .collect(),
    }
}

fn count(name: &'static str, count: u64) -> NamedCountView {
    NamedCountView { name, count }
}

fn served_class(queue: &str, coverage: StreamCoverageState) -> ServedClassView {
    ServedClassView {
        queue: queue.to_owned(),
        execution: ExecutionMode::SharedAsync,
        coverage,
    }
}

/// A line with a count that failed and one that stopped at its bound.
fn due_history() -> DueHistoryView {
    let point = |age_ms, waits_for_seat, waits_for_cap, past_limit| DuePointView {
        age_ms,
        due: Some(DueCountsView {
            waits_for_seat,
            waits_for_cap,
            past_limit,
        }),
    };
    DueHistoryView {
        window_ms: 900_000,
        interval_ms: 15_000,
        points: vec![
            point(75_900, 0, 0, false),
            point(60_900, 4, 0, false),
            DuePointView {
                age_ms: 45_900,
                due: None,
            },
            point(30_900, 6, 14, false),
            point(15_900, 1, 100_001, true),
        ],
    }
}

/// The cluster with a part that failed, a count that stopped at its bound and
/// each kind of coverage.
fn fleet_now() -> FleetView {
    let waiting = WaitingView {
        queue: "default".to_owned(),
        execution: ExecutionMode::SharedAsync,
        count: 100_000,
        capped: true,
    };
    let oldest = OldestView {
        queue: "default".to_owned(),
        execution: ExecutionMode::SharedAsync,
        age_ms: 4_200,
    };
    let held = |state| HeldTasksView {
        queue: "default".to_owned(),
        execution: ExecutionMode::Isolated,
        state,
        count: 3,
    };
    let turns = |count| WakeUpCountView {
        queue: "default".to_owned(),
        execution: ExecutionMode::SharedAsync,
        count,
    };
    FleetView {
        age_ms: 900,
        queues: vec!["default".to_owned(), "reports".to_owned()],
        waiting_tasks: PartView::Read {
            value: vec![waiting.clone()],
        },
        later_tasks: PartView::Read {
            value: vec![WaitingView {
                count: 2,
                capped: false,
                ..waiting.clone()
            }],
        },
        held_tasks: PartView::Read {
            value: vec![
                held(HeldTaskState::NotClaimableYet),
                held(HeldTaskState::WaitsForLimitPlace),
                held(HeldTaskState::WaitsForWorkflowRun),
                held(HeldTaskState::Claimed),
                held(HeldTaskState::Running),
                held(HeldTaskState::Cancelling),
            ],
        },
        oldest_tasks: PartView::Failed,
        wake_ups: PartView::Read {
            value: WakeUpsView {
                waiting: vec![waiting],
                oldest: vec![oldest],
                held: vec![turns(1)],
                waits_for_limit_place: vec![turns(3)],
            },
        },
        caps: PartView::Read {
            value: CapsView {
                queues: vec![QueueCapView {
                    queue: "default".to_owned(),
                    cap: CapView {
                        limit: 12,
                        in_use: 11,
                    },
                }],
                cluster: Some(CapView {
                    limit: 40,
                    in_use: 14,
                }),
            },
        },
        busy_seats: PartView::Read {
            value: vec![BusySeatsView {
                worker_id: 7,
                execution: ExecutionMode::SharedAsync,
                busy: 2,
            }],
        },
        open_workflow_runs: PartView::Read {
            value: vec![count("ACTIVE", 12), count("QUARANTINED_WHILE_PAUSED", 1)],
        },
        open_waits: PartView::Read {
            value: vec![count("SLEEP", 4)],
        },
        coverage: PartView::Read {
            value: CoverageView {
                checked_at: at_second(120),
                live_workers: 2,
                classes: vec![
                    served_class(
                        "default",
                        StreamCoverageState::Served {
                            workers: 2,
                            capacity: 16,
                        },
                    ),
                    served_class("mail", StreamCoverageState::NoCapacity { workers: 1 }),
                    served_class("reports", StreamCoverageState::Unserved),
                ],
            },
        },
        paused_queues: vec![PausedQueueView {
            queue_name: "reports".to_owned(),
            paused_at: at_second(60),
        }],
        due_history: due_history(),
    }
}

fn child_exits(
    exit_kind: ChildProcessExitKind,
    latest_exit_value: Option<i32>,
) -> ChildExitGroupView {
    ChildExitGroupView {
        worker_id: 7,
        exit_kind,
        latest_exit_value,
        incidents: 3,
        latest_at: at_second(60),
    }
}

pub(super) fn examples() -> Vec<Example> {
    vec![
        Example::of("actingMeta", "Meta", &acting_meta()),
        Example::of("metaWithoutSchema", "Meta", &meta_without_schema()),
        Example::of("health", "Health", &health()),
        Example::of("fleetNow", "Fleet", &fleet_now()),
        Example::of(
            "childExits",
            "ChildExits",
            &ChildExitsView {
                groups: vec![
                    child_exits(ChildProcessExitKind::OsSignal, Some(9)),
                    child_exits(ChildProcessExitKind::NotSeen, None),
                ],
            },
        ),
        Example::of(
            "names",
            "NameList",
            &NameListView {
                names: vec!["send_invoice".to_owned()],
                truncated: false,
            },
        ),
        Example::of("workerFacts", "WorkerFactsRead", &workers()),
        Example::of("workerLoad", "WorkerLoad", &worker_load()),
        Example::of(
            "workerConfiguration",
            "WorkerConfiguration",
            &WorkerConfigurationView::of(7, &registered_worker()),
        ),
        Example::of(
            "pausedQueues",
            "PausedQueue[]",
            &[PausedQueueView {
                queue_name: "bulk".to_owned(),
                paused_at: at_second(30),
            }],
        ),
        Example::of("feedGroup", "FeedGroup", &feed_group()),
        Example::of(
            "commandAnswer",
            "CommandAnswer",
            &CommandView {
                command_id: run_id(70),
                outcome: "APPLIED",
                at: Some(at_second(120)),
            },
        ),
        Example::of(
            "refusal",
            "ErrorBody",
            &ErrorBody {
                code: ApiCode::RunAlreadyEnded,
                detail: "the run ended before the command".to_owned(),
                facts: RefusalFacts::NoMoreFields {},
            },
        ),
        Example::of(
            "queryValueRefusal",
            "ErrorBody",
            &ErrorBody {
                code: ApiCode::QueryValueNotAccepted,
                detail: "owner \"LOST\" is not accepted; accepted values: CODE, DATA".to_owned(),
                facts: RefusalFacts::QueryValue(RefusedQueryValue {
                    parameter: "owner",
                    value: "LOST".to_owned(),
                    accepted: vec!["CODE", "DATA"],
                }),
            },
        ),
    ]
}
