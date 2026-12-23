//! The pools of a worker from its profile: the init frame of each child
//! kind, the database of a child by the workload, the recycle limits, the
//! pending limit, the layout of the board, the spawn path and the join of
//! the stop reports. Pure.

use std::path::PathBuf;

use super::*;
use crate::core::config::child_sizing::{
    shared_async_executor_threads, shared_async_pool_connections, shared_thread_pool_connections,
};
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::protocol::{ChildConnection, DatabaseUrl, PythonProgram};
use crate::worker::executor::slots::board::KilledChild;
use crate::worker::executor::supervisor::{BootFailureCause, ExitState};
use crate::worker::liveness::WorkerLivenessTiming;

/// The worker id of every pool config of these tests.
const WORKER_ID: i32 = 7;

fn profile(document: serde_json::Value) -> WorkerProfile {
    serde_json::from_value(document).expect("a valid test profile")
}

fn database() -> ChildDatabaseInit {
    ChildDatabaseInit {
        database_url: DatabaseUrl::new("postgresql://u:p@localhost/db".to_owned()),
        connection: ChildConnection::default(),
    }
}

fn launch() -> ChildLaunch {
    ChildLaunch {
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: crate::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: crate::worker::served_app::ServedApp::NoClient,
        command: ChildCommand {
            program: PathBuf::from("/usr/bin/python3"),
            args: vec!["-m".into(), "horsies.core.worker.child_main".into()],
        },
        preload: PreloadProgram::NoPreloadProgram,
        program: ChildProgram::Python(PythonProgram {
            app_locator: "app.main:app".to_owned(),
            imports: vec!["app.tasks".to_owned()],
            sys_path_roots: vec!["/srv/app".to_owned()],
            parent_sys_path: vec!["/srv/app".to_owned()],
            parent_argv: vec!["horsies".to_owned(), "worker".to_owned()],
        }),
        log_level: ChildLogLevel::Info,
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        database: database(),
    }
}

fn facts_of(pending: usize, workload: WorkerWorkloadKind) -> PoolFacts {
    PoolFacts {
        worker_id: WORKER_ID,
        pending_limit: NonZeroUsize::new(pending).expect("a test pending limit above 0"),
        placement: CpuPlacement::SharedCpus,
        workload,
        telemetry: WorkerTelemetry::Off,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts: crate::client::SendsAndStarts::Allowed,
        notices: crate::worker::executor::supervisor::notice_route::NoticeRoute::Dropped,
        attempts: crate::worker::executor::supervisor::AttemptRoute::NotServed,
        seat_lease_bound: SeatLeaseBound::of(&WorkerLivenessTiming::default()),
        wait_without_child: WaitWithoutChild::of(&WorkerLivenessTiming::default()),
    }
}

fn facts(pending: usize) -> PoolFacts {
    facts_of(pending, WorkerWorkloadKind::TasksOnly)
}

fn pool(min_size: u64, max_size: u64, check: bool) -> ChildPool {
    ChildPool {
        min_size: PoolMinSize::new(min_size).expect("a test min_size"),
        max_size: PoolMaxSize::new(max_size).expect("a test max_size"),
        check,
    }
}

fn seats(seats: u32) -> NonZeroU32 {
    NonZeroU32::new(seats).expect("test seats above 0")
}

const ALL_KINDS: &str = r#"{
    "isolated": {"kind": "isolated_children", "count": 1,
                 "pool": {"min_size": 1, "max_size": {"kind": "pool_size", "connections": 3}}},
    "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15000000, "count": 1, "seats": 25,
                     "pool": {"min_size": 1},
                     "executor": {"kind": "executor_threads", "threads": 6}},
    "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15000000, "count": 1, "seats": 8}
}"#;

fn all_kinds() -> WorkerProfile {
    profile(serde_json::from_str(ALL_KINDS).expect("test JSON"))
}

/// The init frames of the three pools of `profile` with `facts`.
fn init_frames(profile: &WorkerProfile, facts: &PoolFacts) -> [InitFrame; 3] {
    [
        isolated_pool_config(profile, &launch(), facts)
            .expect("isolated children")
            .init,
        shared_async_pool_config(profile, &launch(), facts)
            .expect("shared async children")
            .init,
        shared_thread_pool_config(profile, &launch(), facts)
            .expect("shared thread children")
            .init,
    ]
}

#[test]
fn each_kind_gets_the_resolved_pool_of_its_setting() {
    let [isolated, shared_async, shared_thread] = init_frames(&all_kinds(), &facts(8));

    assert_eq!(
        isolated.child_kind,
        ChildKind::Isolated(IsolatedChild {
            pool: pool(1, 3, false),
        })
    );
    assert_eq!(
        shared_async.child_kind,
        ChildKind::SharedAsync(SharedAsyncChild {
            seats: AsyncSeats::new(25).expect("25 seats"),
            pool: pool(
                1,
                u64::from(shared_async_pool_connections(seats(25)).get()),
                false
            ),
            executor_threads: ExecutorThreads::new(6).expect("6 threads"),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
        })
    );
    assert_eq!(
        shared_thread.child_kind,
        ChildKind::SharedThread(SharedThreadChild {
            seats: ThreadSeats::new(8).expect("8 seats"),
            pool: pool(
                0,
                u64::from(shared_thread_pool_connections(seats(8)).get()),
                false
            ),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
            recycle_above: MemoryLimit::Off,
        })
    );
}

/// One pool config per kind, whose init frame every slot of the kind sends;
/// a kind with no children has no pool.
#[test]
fn every_child_of_a_kind_gets_the_same_pool() {
    let profile = profile(serde_json::json!({
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 3, "seats": 40},
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 2, "seats": 4,
                          "pool": {"max_size": {"kind": "pool_size", "connections": 7}}}
    }));
    let facts = facts(8);

    assert!(isolated_pool_config(&profile, &launch(), &facts).is_none());
    let shared_async = shared_async_pool_config(&profile, &launch(), &facts).expect("async");
    let shared_thread = shared_thread_pool_config(&profile, &launch(), &facts).expect("thread");
    assert_eq!(
        shared_async.init.child_kind,
        ChildKind::SharedAsync(SharedAsyncChild {
            seats: AsyncSeats::new(40).expect("40 seats"),
            pool: pool(
                0,
                u64::from(shared_async_pool_connections(seats(40)).get()),
                false
            ),
            executor_threads: ExecutorThreads::new(u64::from(
                shared_async_executor_threads(seats(40)).get()
            ))
            .expect("derived threads"),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
        })
    );
    assert_eq!(
        shared_thread.init.child_kind,
        ChildKind::SharedThread(SharedThreadChild {
            seats: ThreadSeats::new(4).expect("4 seats"),
            pool: pool(0, 7, false),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
            recycle_above: MemoryLimit::Off,
        })
    );
    assert_eq!(
        child_layout(&profile),
        ChildLayout {
            isolated: 0,
            shared_async: 3,
            shared_thread: 2,
        }
    );
}

#[test]
fn the_isolated_default_is_a_pool_of_one_without_a_check() {
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 2}
    }));
    let isolated = isolated_pool_config(&profile, &launch(), &facts(4)).expect("isolated");
    assert_eq!(
        isolated.init.child_kind,
        ChildKind::Isolated(IsolatedChild {
            pool: pool(0, 1, false),
        })
    );
    assert_eq!(child_layout(&profile).isolated, 2);
}

/// A child of a worker that serves workflows gets the database of the
/// launch in its init frame; a child of a worker of tasks only gets none,
/// so it opens no database connection. Every kind follows the one rule.
#[test]
fn a_child_gets_the_database_only_when_its_worker_serves_workflows() {
    let tasks_only = init_frames(&all_kinds(), &facts_of(8, WorkerWorkloadKind::TasksOnly));
    let with_workflows = init_frames(
        &all_kinds(),
        &facts_of(8, WorkerWorkloadKind::WithWorkflows),
    );

    for init in &tasks_only {
        assert_eq!(init.database, None, "{:?}", init.child_kind);
    }
    for init in &with_workflows {
        assert_eq!(init.database, Some(database()), "{:?}", init.child_kind);
    }
}

/// The init frame of every kind carries the sends and starts setting of the
/// client that serves the worker: a wake-up child refuses by it.
#[test]
fn every_init_frame_carries_the_sends_and_starts_setting_of_the_worker() {
    for setting in [SendsAndStarts::Allowed, SendsAndStarts::TurnedOff] {
        let facts = PoolFacts {
            sends_and_starts: setting,
            ..facts(8)
        };
        for init in init_frames(&all_kinds(), &facts) {
            assert_eq!(init.sends_and_starts, setting, "{:?}", init.child_kind);
        }
    }
}

/// Each pool config carries the launch of the host, the worker id, the
/// recycle limits of its kind, the pending limit, the kill wait, and the
/// rule that an unseen exit after a kill is left to the seat occupant lease
/// bound.
#[test]
fn the_pool_config_carries_what_a_child_needs() {
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 2,
                     "recycle": {"after": {"kind": "task_limit", "tasks": 50},
                                 "above": {"kind": "memory_limit", "bytes": 536870912}}},
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 10,
                         "recycle": {"after": {"kind": "no_task_limit"},
                                     "above": {"kind": "memory_limit", "bytes": 943718400}}},
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 4}
    }));
    let facts = facts(32);
    let launch = launch();

    let isolated = isolated_pool_config(&profile, &launch, &facts).expect("isolated");
    assert_eq!(isolated.command, launch.command);
    assert_eq!(isolated.init.program, launch.program);
    assert_eq!(isolated.init.log_level, ChildLogLevel::Info);
    assert_eq!(isolated.init.process_name, CHILD_PROCESS_NAME);
    assert_eq!(isolated.worker_id, WORKER_ID);
    assert_eq!(isolated.pending_limit.get(), 32);
    assert_eq!(
        isolated.tasks_per_child,
        TaskLimit::After(NonZeroU64::new(50).expect("50"))
    );
    assert_eq!(
        isolated.memory_per_child,
        MemoryLimit::AtBytes(NonZeroU64::new(536_870_912).expect("512 MiB"))
    );
    assert_eq!(isolated.child_cpus, ChildCpus::Inherited);
    assert_eq!(isolated.kill_wait, CHILD_KILL_WAIT);

    let shared_async = shared_async_pool_config(&profile, &launch, &facts).expect("async");
    assert_eq!(shared_async.worker_id, WORKER_ID);
    assert_eq!(shared_async.tasks_per_child, TaskLimit::Off);
    assert_eq!(
        shared_async.memory_per_child,
        MemoryLimit::AtBytes(NonZeroU64::new(943_718_400).expect("900 MiB"))
    );
    let shared_thread = shared_thread_pool_config(&profile, &launch, &facts).expect("thread");
    assert_eq!(
        shared_thread.tasks_per_child,
        TaskLimit::After(NonZeroU64::new(100).expect("the default recycle"))
    );
    assert_eq!(shared_thread.memory_per_child, MemoryLimit::Off);

    assert_eq!(
        baseline_limits(&profile),
        BaselineLimits {
            isolated: MemoryLimit::AtBytes(NonZeroU64::new(536_870_912).expect("512 MiB")),
            shared_async: MemoryLimit::AtBytes(NonZeroU64::new(943_718_400).expect("900 MiB")),
            shared_thread: MemoryLimit::Off,
        }
    );
}

fn pid(number: u32) -> ProcessId {
    ProcessId::new(number).expect("a test pid above 0")
}

/// The phase of a slot whose child could not start.
fn down() -> SlotPhase {
    SlotPhase::Down(crate::worker::executor::slots::DownState {
        cause: BootFailureCause::SpawnFailed,
        detail: "no child".to_owned(),
        down_since: Utc::now(),
        failed_boots: NonZeroU32::MIN,
    })
}

/// The fact of a child with no drain clock.
fn child(
    pid: i32,
    mode: ExecutionMode,
    state: ChildState,
    occupants: i16,
    stuck: i16,
) -> ChildProcessFact {
    ChildProcessFact {
        pid,
        mode,
        state,
        occupants,
        stuck,
        drain: ChildDrainClock::NoDrainClock,
    }
}

/// Counts with no shared thread child.
fn counts(isolated: u32, shared_async: u32) -> ClassCounts {
    ClassCounts {
        isolated,
        shared_async,
        shared_thread: 0,
    }
}

/// The seats of a snapshot are the declared ones, also of a slot that is
/// down; the seats out of service are the seats of a slot that is down or
/// that has no child to serve beside a killed one whose exit is not seen. A
/// slot whose next child serves beside such a child is in service, and a slot
/// that boots is too. Each child has its occupants: a serving one, and a
/// killed one until its exit is seen.
#[tokio::test]
async fn the_board_facts_hold_the_declared_seats_the_seats_down_and_the_occupants_of_each_child() {
    let board = Arc::new(PoolBoard::new(ChildLayout {
        isolated: 2,
        shared_async: 4,
        shared_thread: 0,
    }));
    let view = ChildrenView {
        board: Arc::clone(&board),
        seats: SeatsPerChild {
            shared_async: 4,
            shared_thread: 0,
        },
    };
    let serving = |number, runs| SlotPhase::Serving {
        pid: pid(number),
        runs,
    };
    let killed = |number, runs, stuck| KilledChild {
        pid: pid(number),
        runs,
        stuck,
    };
    let (exits, not_seen) = tokio::sync::watch::channel(ExitState::Running);
    board.set(0, serving(10, 1));
    board.set(1, down());
    board.set(2, serving(20, 3));
    board.keep_killed_until_exit(3, killed(30, 4, 1), not_seen.clone());
    board.set(4, serving(41, 0));
    board.keep_killed_until_exit(4, killed(40, 2, 0), not_seen);

    let facts = view.board_facts();

    let (isolated, shared) = (ExecutionMode::Isolated, ExecutionMode::SharedAsync);
    assert_eq!(
        facts,
        BoardFacts {
            seats: counts(2, 16),
            seats_down: counts(1, 4),
            slots_down: counts(1, 0),
            children: vec![
                child(10, isolated, ChildState::Serving, 1, 0),
                child(20, shared, ChildState::Serving, 3, 0),
                child(30, shared, ChildState::Killed, 4, 1),
                child(41, shared, ChildState::Serving, 0, 0),
                child(40, shared, ChildState::Killed, 2, 0),
            ],
        }
    );
    assert_eq!(facts.seats_in_service(), counts(1, 12));

    let _running = exits.send_replace(ExitState::ReapedElsewhere);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while view.board_facts().children.len() > 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a killed child leaves the facts once its exit is seen");
    assert_eq!(view.board_facts().seats_down, counts(1, 0));
}

/// The claim budget is `max(seats + prefetch_buffer, claimed_per_worker)`,
/// and the pending limit twice the claim budget.
#[test]
fn the_pending_limit_is_twice_the_claim_budget() {
    let isolated = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 4}
    }));
    assert_eq!(claim_budget(&isolated, 0).get(), 4);
    assert_eq!(pending_task_limit(&isolated, 0).get(), 8);
    assert_eq!(pending_task_limit(&isolated, 3).get(), 14);

    let claimed_limit = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 4},
        "claim": {"claimed_per_worker": {"kind": "task_limit", "tasks": 20}}
    }));
    assert_eq!(claim_budget(&claimed_limit, 3).get(), 20);
    assert_eq!(pending_task_limit(&claimed_limit, 3).get(), 40);

    let shared = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 2, "seats": 10},
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 4}
    }));
    assert_eq!(pending_task_limit(&shared, 0).get(), 2 * (1 + 20 + 4));
}

/// Python `test_child_placement.py::test_a_refused_placement_stops_the_worker_start`
/// (the plan): `SHARED` places nothing; `OWN_CORE` off Linux is refused.
#[test]
fn shared_cpus_place_nothing_and_own_core_needs_linux() {
    assert_eq!(
        plan_placement(ParentCpu::Shared).expect("shared CPUs need no plan"),
        CpuPlacement::SharedCpus
    );
    #[cfg(not(target_os = "linux"))]
    assert!(matches!(
        plan_placement(ParentCpu::OwnCore),
        Err(PlacementRefused::NotLinux { .. })
    ));
}

/// The worker joins the reports of its three pools: the worst stop, with
/// the killed tasks of every pool in pool order.
#[test]
fn the_stop_reports_of_the_pools_join_their_killed_tasks() {
    let isolated = Uuid::from_u128(1);
    let shared = [Uuid::from_u128(2), Uuid::from_u128(3)];

    assert_eq!(
        join_stop_reports([
            PoolStopReport::KilledAtDrainDeadline {
                killed: vec![isolated]
            },
            PoolStopReport::Drained,
            PoolStopReport::KilledAtDrainDeadline {
                killed: shared.to_vec()
            },
        ]),
        PoolStopReport::KilledAtDrainDeadline {
            killed: vec![isolated, shared[0], shared[1]]
        }
    );
    assert_eq!(
        join_stop_reports([
            PoolStopReport::KilledAtDrainDeadline {
                killed: vec![isolated]
            },
            PoolStopReport::AbortedAfterDrain { killed: Vec::new() },
            PoolStopReport::Drained,
        ]),
        PoolStopReport::AbortedAfterDrain {
            killed: vec![isolated]
        }
    );
    assert_eq!(
        join_stop_reports([
            PoolStopReport::Drained,
            PoolStopReport::Drained,
            PoolStopReport::Drained,
        ]),
        PoolStopReport::Drained
    );
}

fn preload_command() -> ChildCommand {
    ChildCommand {
        program: PathBuf::from("/usr/bin/python3"),
        args: vec!["-m".into(), "horsies.core.worker.preload_main".into()],
    }
}

fn launch_with_preload() -> ChildLaunch {
    ChildLaunch {
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        preload: PreloadProgram::Command(preload_command()),
        ..launch()
    }
}

fn preload_of(path: ChildSpawnPath) -> PreloadPlan {
    match path {
        ChildSpawnPath::FromPreload(plan) => *plan,
        ChildSpawnPath::ExecEachChild => panic!("the profile and the program have a preload"),
    }
}

/// Python `SlotPool._start_preload`: the mode of the profile, the preload
/// command of the child program, and the init frame of the first kind of
/// child of the profile.
#[test]
fn the_preload_plan_takes_the_mode_the_command_and_the_init_frame_of_the_first_kind() {
    let mut document: serde_json::Value = serde_json::from_str(ALL_KINDS).expect("test JSON");
    document["preload"] = serde_json::json!("library");
    let all_kinds = profile(document);
    let workload = WorkerWorkloadKind::WithWorkflows;
    let facts = facts_of(8, workload);
    let plan = preload_of(child_spawn_path(&all_kinds, &launch_with_preload(), &facts));
    assert_eq!(plan.mode, PreloadMode::Library);
    assert_eq!(plan.command, preload_command());
    let isolated = isolated_pool_config(&all_kinds, &launch_with_preload(), &facts)
        .expect("isolated children");
    assert_eq!(plan.init, isolated.init);

    let threads_only = profile(serde_json::json!({
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 8},
        "preload": "app",
    }));
    let plan = preload_of(child_spawn_path(
        &threads_only,
        &launch_with_preload(),
        &facts,
    ));
    assert_eq!(plan.mode, PreloadMode::App);
    let threads = shared_thread_pool_config(&threads_only, &launch_with_preload(), &facts)
        .expect("shared thread children");
    assert_eq!(plan.init, threads.init);
}

/// A profile that asks for no preload, or a child program with no preload
/// process: every child starts with `exec`.
#[test]
fn every_child_starts_with_exec_for_a_profile_or_a_program_without_a_preload() {
    let no_preload = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "preload": "no_preload",
    }));
    let library = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "preload": "library",
    }));
    for (profile, launch) in [(no_preload, launch_with_preload()), (library, launch())] {
        assert!(matches!(
            child_spawn_path(
                &profile,
                &launch,
                &facts_of(8, WorkerWorkloadKind::TasksOnly)
            ),
            ChildSpawnPath::ExecEachChild
        ));
    }
}

/// The init frame of a shared thread child carries the `recycle.above` of
/// its profile, as the limit that the parent recycles at.
#[test]
fn the_shared_thread_init_frame_carries_the_memory_limit_of_the_profile() {
    let limited = profile(serde_json::json!({
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 4,
                          "recycle": {"above": {"kind": "memory_limit", "bytes": 734003200}}}
    }));
    let unlimited = profile(serde_json::json!({
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 4,
                          "recycle": {"above": {"kind": "no_memory_limit"}}}
    }));
    let recycle_above_of =
        |profile: &WorkerProfile| match shared_thread_pool_config(profile, &launch(), &facts(8))
            .expect("shared thread children")
            .init
            .child_kind
        {
            ChildKind::SharedThread(child) => child.recycle_above,
            other @ (ChildKind::Isolated(_) | ChildKind::SharedAsync(_) | ChildKind::Handler) => {
                panic!("a shared thread pool builds a shared thread kind: {other:?}")
            }
        };

    assert_eq!(
        recycle_above_of(&limited),
        MemoryLimit::AtBytes(NonZeroU64::new(734_003_200).expect("700 MiB"))
    );
    assert_eq!(recycle_above_of(&unlimited), MemoryLimit::Off);
}

/// The README of the crate names the three clients that start their
/// children through these pools.
#[test]
fn the_readme_names_three_clients() {
    let readme = include_str!("../../../README.md");
    for client in [
        "the `horsies` package on PyPI",
        "the `horsies` crate",
        "the `horsies` package on npm",
    ] {
        assert!(readme.contains(client), "the README lacks {client}");
    }
}

/// The finalize batch queue bound `Q = max(2·B, H + B + 1)` is strictly
/// above the held ends (`H`, the seats) plus the tasks in flight (`B`, the
/// claim budget) and never below `2·B`, for every profile shape: one child
/// kind, mixed kinds, a prefetch buffer, and a claimed limit below and above
/// the seats.
#[test]
fn the_finalize_queue_bound_is_above_the_held_ends_and_the_tasks_in_flight() {
    let shapes = [
        (
            "isolated",
            serde_json::json!({"isolated": {"kind": "isolated_children", "count": 4}}),
        ),
        (
            "shared async",
            serde_json::json!({
                "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 2, "seats": 10}
            }),
        ),
        (
            "shared thread",
            serde_json::json!({
                "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 4}
            }),
        ),
        (
            "mixed",
            serde_json::json!({
                "isolated": {"kind": "isolated_children", "count": 1},
                "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 2, "seats": 10},
                "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 4}
            }),
        ),
        (
            "claimed limit below the seats",
            serde_json::json!({
                "isolated": {"kind": "isolated_children", "count": 16},
                "claim": {"claimed_per_worker": {"kind": "task_limit", "tasks": 8}}
            }),
        ),
        (
            "claimed limit above the seats",
            serde_json::json!({
                "isolated": {"kind": "isolated_children", "count": 4},
                "claim": {"claimed_per_worker": {"kind": "task_limit", "tasks": 20}}
            }),
        ),
    ];
    for (shape, document) in shapes {
        let profile = profile(document);
        for prefetch_buffer in [0, 3] {
            let held_ends = HeldEndsCapacity::of_profile(&profile).get().get();
            let in_flight = claim_budget(&profile, prefetch_buffer).get();
            let bound = finalize_queue_bound(&profile, prefetch_buffer).get();
            assert!(
                bound > held_ends + in_flight,
                "{shape}, prefetch {prefetch_buffer}: Q = {bound}, H + B = {}",
                held_ends + in_flight,
            );
            assert!(
                bound >= 2 * in_flight,
                "{shape}, prefetch {prefetch_buffer}: Q = {bound}, 2·B = {}",
                2 * in_flight,
            );
        }
    }
}

/// The corner where `2·B` alone is not enough: no prefetch and a claimed
/// limit at most the seats give `B = H` = 16, so `2·B = H + B` = 32, which
/// 16 held ends and 16 tasks in flight fill. The bound is 33.
#[test]
fn the_finalize_queue_bound_is_one_above_the_held_ends_and_the_tasks_in_flight_at_b_equal_h() {
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 16},
        "claim": {"claimed_per_worker": {"kind": "task_limit", "tasks": 16}}
    }));
    assert_eq!(claim_budget(&profile, 0).get(), 16);
    assert_eq!(pending_task_limit(&profile, 0).get(), 32);
    assert_eq!(finalize_queue_bound(&profile, 0).get(), 33);
}
