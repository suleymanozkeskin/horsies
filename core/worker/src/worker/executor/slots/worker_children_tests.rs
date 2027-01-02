//! The pools of a worker from its profile, with scripted children (real
//! processes): the start and the stop of the child processes of a profile,
//! the claim plan from the board, the free capacity of each kind, and the
//! route of each claimed attempt to the pool of its kind (Python
//! `clients/python/tests/unit/test_claim_plan.py::TestClaimPassWithClasses::test_the_pass_sends_the_budgets_and_the_routes`).

use super::on_demand::{RouteLook, WaitingWork};
use super::scripted::{
    act_on_runs, boot_any_kind, ended, idle_child_of_any_kind, process_ended, read_frame, reported,
    result_frame, run_ref, send, serving, shared_result, shell, task, until, Shown, ANSWER_WAIT,
    SPAWNER_STOP_WAIT, STATE_WAIT, WORKER_ID,
};
use super::*;
use crate::worker::cancel_router::LiveDispatches;
use crate::worker::children::{
    attempt_end, ChildLaunch, ChildrenStopped, PoolFacts, PreloadProgram, WorkerChildren,
};
use crate::worker::connection_fit::WorkerWorkloadKind;
use crate::worker::executor::placement::{CpuPlacement, WorkerThreads};
use crate::worker::executor::protocol::{
    ChildConnection, ChildDatabaseInit, ChildFrame, ChildLogLevel, ChildProgram, DatabaseUrl,
    ReadyFrame, TaskInputText,
};
use crate::worker::executor::supervisor::{Spawner, SpawnerStopReport};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::config::worker_profile::WorkerProfile;
use perennial_core_model::core::reported_work::{RssMb, RssReading};
use perennial_core_model::core::task::retry::read_stored_options;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;

/// The drain timeout of a stop whose children run no task, or whose tasks
/// the test lets the drain deadline kill.
const SHORT_DRAIN: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest a stop of the pools of these tests takes: its drain timeout
/// (at most [`STATE_WAIT`]) and the bound of a pool stop past its drain
/// deadline, with a margin for the scheduler of the test host.
const CHILDREN_STOP_BOUND: std::time::Duration = STATE_WAIT
    .saturating_add(pool::POOL_STOP_AFTER_DRAIN_DEADLINE)
    .saturating_add(std::time::Duration::from_secs(10));

fn launch(command: ChildCommand) -> ChildLaunch {
    ChildLaunch {
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        command,
        preload: PreloadProgram::NoPreloadProgram,
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        database: ChildDatabaseInit {
            database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
            connection: ChildConnection::default(),
        },
    }
}

fn facts() -> PoolFacts {
    PoolFacts {
        worker_id: WORKER_ID,
        pending_limit: std::num::NonZeroUsize::new(16).unwrap(),
        placement: CpuPlacement::SharedCpus,
        workload: WorkerWorkloadKind::TasksOnly,
        telemetry: crate::worker::telemetry::WorkerTelemetry::Off,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .unwrap(),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        notices: crate::worker::executor::supervisor::notice_route::NoticeRoute::Dropped,
        attempts: crate::worker::executor::supervisor::AttemptRoute::NotServed,
        seat_lease_bound: SeatLeaseBound::of(
            &perennial_core_model::core::worker_liveness::WorkerLivenessTiming::default(),
        ),
        wait_without_child: WaitWithoutChild::of(
            &perennial_core_model::core::worker_liveness::WorkerLivenessTiming::default(),
        ),
    }
}

fn profile(document: serde_json::Value) -> WorkerProfile {
    serde_json::from_value(document).expect("a valid test profile")
}

fn start(profile: &WorkerProfile, command: ChildCommand, spawner: &Spawner) -> WorkerChildren {
    WorkerChildren::start(
        profile,
        &launch(command),
        &facts(),
        &spawner.handle(),
        &LiveDispatches::default(),
        &crate::worker::cancel_router::LiveWakeUps::default(),
    )
}

/// Submits `task` with an empty input and a placement watch that no one
/// reads.
fn submit(children: &WorkerChildren, task: &ClaimedTask) -> Submitted {
    submit_on(children, task, ChildOfRun::AnyChild)
}

/// As [`submit`], on the child `child`.
fn submit_on(children: &WorkerChildren, task: &ClaimedTask, child: ChildOfRun) -> Submitted {
    let (watch, _receipt) = pool::test_watched_placement();
    children.submit_watched(
        Claimed {
            task: task.clone(),
            input: TaskInputText::new("{}".to_owned()),
        },
        child,
        watch,
    )
}

/// Stops the pools with `drain_timeout`, within [`CHILDREN_STOP_BOUND`],
/// then the spawner.
async fn stop(
    children: WorkerChildren,
    spawner: Spawner,
    drain_timeout: std::time::Duration,
) -> ChildrenStopped {
    let stopped = tokio::time::timeout(CHILDREN_STOP_BOUND, children.stop(drain_timeout))
        .await
        .expect("the pools stop within their bound");
    let _spawner_stopped: SpawnerStopReport = spawner.stop(SPAWNER_STOP_WAIT);
    stopped
}

/// A profile of one child of each kind starts one process per child: the
/// first generation comes with a baseline per slot, each child runs until
/// the stop, and the stop drains every pool and ends every process.
#[tokio::test]
async fn the_children_of_a_profile_start_one_process_each_and_end_at_the_stop() {
    let spawner = Spawner::start().unwrap();
    let dir = TestDir::new();
    let pids = dir.file("pids");
    let command = shell(&format!(
        "echo $$ >> '{pids}'; {}{}exit 3",
        boot_any_kind(),
        read_frame()
    ));
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2},
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2}
    }));
    let children = start(&profile, command, &spawner);

    let started = tokio::time::timeout(
        STATE_WAIT,
        children.wait_first_generation(&WorkerThreads::of_this_process()),
    )
    .await
    .expect("the first generation comes within the bound")
    .expect("every child of the profile starts");
    match started {
        ChildrenStart::Started { baselines } => assert_eq!(baselines.len(), 3),
        ChildrenStart::Stopped => panic!("no stop was asked"),
    }
    let pids: Vec<libc::pid_t> = dir
        .lines("pids")
        .iter()
        .map(|line| line.parse().expect("a pid line"))
        .collect();
    assert_eq!(pids.len(), 3, "one process per child: {pids:?}");
    assert!(pids.iter().all(|pid| !process_ended(*pid)), "{pids:?}");

    let stopped = stop(children, spawner, SHORT_DRAIN).await;

    assert_eq!(stopped.report, PoolStopReport::Drained);
    for pid in pids {
        ended(pid).await;
    }
}

/// Python `TestClaimPassWithClasses::test_the_pass_sends_the_budgets_and_the_routes`,
/// through the board: a worker of one isolated child plans the budget
/// `{ISOLATED: 1}` and routes every class into it, before and after its
/// child is ready.
#[tokio::test]
async fn the_claim_plan_of_a_worker_of_one_isolated_child_routes_every_class_to_it() {
    let spawner = Spawner::start().unwrap();
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1}
    }));
    let children = start(&profile, idle_child_of_any_kind(), &spawner);
    let expected = ClaimClasses::new(
        [(ExecutionMode::Isolated, 1)].into_iter().collect(),
        ExecutionMode::ALL
            .into_iter()
            .map(|class| (class, ExecutionMode::Isolated))
            .collect(),
    )
    .unwrap();

    assert_eq!(children.view().service().claim_classes(), expected);
    let _pid = serving(children.board(), 0).await;
    assert_eq!(children.view().service().claim_classes(), expected);
    assert!(children.view().down_slots().is_empty());

    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// Each attempt goes to the pool of its kind, and its end comes back from
/// that pool. One child of each kind answers only the task of its kind.
#[tokio::test]
async fn each_route_goes_to_the_pool_of_its_kind() {
    let spawner = Spawner::start().unwrap();
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2},
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2}
    }));
    let isolated = task(1, ExecutionMode::Isolated);
    let shared_async = ClaimedTask {
        options: read_stored_options(Some(
            r#"{"timeout_micros": 5000000, "cancel_grace_micros": 500000}"#,
        )),
        ..task(2, ExecutionMode::SharedAsync)
    };
    let shared_thread = ClaimedTask {
        options: read_stored_options(Some(r#"{"timeout_micros": 5000000}"#)),
        ..task(3, ExecutionMode::SharedThread)
    };
    let answers = [
        (&isolated, send(&[result_frame(&isolated, 1)])),
        (
            &shared_async,
            send(&[shared_result(run_ref(&shared_async, 1), 2)]),
        ),
        (
            &shared_thread,
            send(&[shared_result(run_ref(&shared_thread, 1), 3)]),
        ),
    ];
    let script = format!("{}{}", boot_any_kind(), act_on_runs(&answers, 1));
    let children = start(&profile, shell(&script), &spawner);

    for (task, value) in [(&isolated, 1), (&shared_async, 2), (&shared_thread, 3)] {
        let end = tokio::time::timeout(ANSWER_WAIT, attempt_end(submit(&children, task)))
            .await
            .expect("the end of the task comes within the bound");
        assert_eq!(end, reported(value), "{}", task.execution);
    }

    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// An attempt of a class that the worker does not serve never reaches a
/// child: a worker of shared async children only takes no `SHARED_THREAD`
/// attempt.
#[tokio::test]
async fn an_attempt_of_an_unserved_class_never_reaches_a_child() {
    let spawner = Spawner::start().unwrap();
    let profile = profile(serde_json::json!({
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2}
    }));
    let children = start(&profile, idle_child_of_any_kind(), &spawner);

    let end = attempt_end(submit(&children, &task(4, ExecutionMode::SharedThread))).await;

    assert_eq!(
        end,
        AttemptEnd::NotDispatched(NotRunCause::NoChildOfItsKind)
    );
    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// A worker of shared children only has no process for isolated work until work
/// waits for one: one isolated child then starts in the place of one shared
/// seat, runs the attempt, and ends when no work waits any more. The board
/// declares no isolated seat for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_isolated_child_starts_on_demand_in_the_place_of_a_shared_seat_and_ends_when_no_work_waits(
) {
    let spawner = Spawner::start().unwrap();
    let dir = TestDir::new();
    let pids = dir.file("pids");
    let profile = profile(serde_json::json!({
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2}
    }));
    let isolated = task(1, ExecutionMode::Isolated);
    let script = format!(
        "echo $$ >> '{pids}'; {}{}",
        boot_any_kind(),
        act_on_runs(&[(&isolated, send(&[result_frame(&isolated, 1)]))], 1),
    );
    let children = start(&profile, shell(&script), &spawner);
    let free = |isolated, shared_async| FreeCapacity {
        isolated,
        shared_async,
        shared_thread: 0,
    };
    let shown = [Shown::Board(children.board())];
    until("the shared child serves", STATE_WAIT, &shown, || {
        children.free_capacity() == free(0, 2)
    })
    .await;
    assert_eq!(
        dir.lines("pids").len(),
        1,
        "no isolated process at the start"
    );
    let on_demand = children
        .on_demand()
        .expect("a worker with no isolated child");

    assert_eq!(on_demand.work_waits(), WaitingWork::New);
    children.start_on_demand_child_in_a_free_seat();
    until(
        "the isolated child waits for work",
        STATE_WAIT,
        &shown,
        || children.free_capacity() == free(1, 1),
    )
    .await;
    let end = tokio::time::timeout(ANSWER_WAIT, attempt_end(submit(&children, &isolated)))
        .await
        .expect("the end of the task comes within the bound");
    assert_eq!(end, reported(1));
    assert_eq!(
        children
            .view()
            .board_facts()
            .seats
            .of(ExecutionMode::Isolated),
        0
    );
    let isolated_pid: libc::pid_t = dir.lines("pids")[1].parse().expect("a pid line");
    on_demand.seat().offered();
    until("the child holds no attempt", STATE_WAIT, &shown, || {
        children.free_capacity() == free(1, 2)
    })
    .await;
    on_demand.no_work_waits();

    ended(isolated_pid).await;
    until("the slot has no child", STATE_WAIT, &shown, || {
        children.free_capacity() == free(0, 2)
    })
    .await;
    assert_eq!(
        dir.lines("pids").len(),
        2,
        "one child on demand, and no replacement"
    );
    assert_eq!(
        stop(children.clone(), spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// The attempt after a crash can need the isolated child too. So the end of that child makes
/// the next look at the isolated routes due at once: the waiting attempt starts then, and not
/// after the rest of the poll interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_of_the_isolated_child_on_demand_makes_the_next_look_due_at_once() {
    let spawner = Spawner::start().unwrap();
    let profile = profile(serde_json::json!({
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2}
    }));
    let crashing = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}",
        boot_any_kind(),
        act_on_runs(&[(&crashing, "exit 7".to_owned())], 1),
    );
    let children = start(&profile, shell(&script), &spawner);
    let free = |isolated, shared_async| FreeCapacity {
        isolated,
        shared_async,
        shared_thread: 0,
    };
    let shown = [Shown::Board(children.board())];
    until("the shared child serves", STATE_WAIT, &shown, || {
        children.free_capacity() == free(0, 2)
    })
    .await;
    let on_demand = children
        .on_demand()
        .expect("a worker with no isolated child");
    let looked = tokio::time::Instant::now();
    assert_eq!(
        on_demand.seat().look_at(looked, CLAIM_POLL_INTERVAL),
        RouteLook::Due
    );
    assert_eq!(on_demand.work_waits(), WaitingWork::New);
    children.start_on_demand_child_in_a_free_seat();
    until(
        "the isolated child waits for work",
        STATE_WAIT,
        &shown,
        || children.free_capacity() == free(1, 1),
    )
    .await;
    on_demand.seat().offered();
    assert_eq!(
        on_demand.seat().look_at(looked, CLAIM_POLL_INTERVAL),
        RouteLook::NotBefore(looked + CLAIM_POLL_INTERVAL),
        "the look of this interval is done"
    );

    let _lost = tokio::time::timeout(ANSWER_WAIT, attempt_end(submit(&children, &crashing)))
        .await
        .expect("the end of the task comes within the bound");
    until("the slot has no child", STATE_WAIT, &shown, || {
        children.free_capacity() == free(0, 2)
    })
    .await;

    assert_eq!(
        on_demand.seat().look_at(looked, CLAIM_POLL_INTERVAL),
        RouteLook::Due
    );
    assert_eq!(
        stop(children.clone(), spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// The free capacity of each kind, for the claim: an isolated child that
/// waits for a task and each free seat of an open shared child; a kind
/// with no pool has none. A run takes its child or its seat until it ends;
/// the drain deadline of the stop kills the isolated child of the run that
/// does not end.
#[tokio::test]
async fn the_free_capacity_counts_the_waiting_children_and_the_free_seats_of_each_kind() {
    let spawner = Spawner::start().unwrap();
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2}
    }));
    let isolated = task(1, ExecutionMode::Isolated);
    let shared_async = ClaimedTask {
        options: read_stored_options(Some(
            r#"{"timeout_micros": 60000000, "cancel_grace_micros": 500000}"#,
        )),
        ..task(2, ExecutionMode::SharedAsync)
    };
    let script = format!(
        "{}{}",
        boot_any_kind(),
        act_on_runs(
            &[
                (&isolated, "exec sleep 60".to_owned()),
                (&shared_async, ":".to_owned()),
            ],
            1,
        ),
    );
    let live = LiveDispatches::default();
    let children = WorkerChildren::start(
        &profile,
        &launch(shell(&script)),
        &facts(),
        &spawner.handle(),
        &live,
        &crate::worker::cancel_router::LiveWakeUps::default(),
    );
    let all_free = FreeCapacity {
        isolated: 1,
        shared_async: 2,
        shared_thread: 0,
    };
    until(
        "every child serves",
        STATE_WAIT,
        &[Shown::Board(children.board())],
        || children.free_capacity() == all_free,
    )
    .await;

    let _runs: Vec<Submitted> = [&isolated, &shared_async]
        .into_iter()
        .map(|task| submit(&children, task))
        .collect();
    until(
        "both children hold their run",
        STATE_WAIT,
        &[Shown::Board(children.board())],
        || live.held_task_ids().len() == 2,
    )
    .await;

    assert_eq!(
        children.free_capacity(),
        FreeCapacity {
            isolated: 0,
            shared_async: 1,
            shared_thread: 0,
        }
    );
    match stop(children, spawner, SHORT_DRAIN).await.report {
        PoolStopReport::KilledAtDrainDeadline { killed } => {
            assert!(killed.contains(&isolated.task_id), "{killed:?}");
        }
        report @ (PoolStopReport::Drained | PoolStopReport::AbortedAfterDrain { .. }) => {
            panic!("the drain deadline kills the isolated run: {report:?}")
        }
    }
}

/// The occupants of each child in the facts of the worker snapshot: none on
/// a child that waits for work, one on a child that has a run, and none again
/// after the run ended.
#[tokio::test]
async fn the_snapshot_facts_count_the_run_on_each_serving_child_until_it_ends() {
    let spawner = Spawner::start().unwrap();
    let dir = TestDir::new();
    let gate = dir.file("gate");
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2},
        "shared_thread": {"kind": "shared_thread_children", "max_drain_time_micros": 15_000_000, "count": 1, "seats": 2}
    }));
    let isolated = task(1, ExecutionMode::Isolated);
    let shared_async = ClaimedTask {
        options: read_stored_options(Some(
            r#"{"timeout_micros": 60000000, "cancel_grace_micros": 500000}"#,
        )),
        ..task(2, ExecutionMode::SharedAsync)
    };
    let shared_thread = ClaimedTask {
        options: read_stored_options(Some(r#"{"timeout_micros": 60000000}"#)),
        ..task(3, ExecutionMode::SharedThread)
    };
    let end_at_gate = |end: ChildFrame| {
        format!(
            "while [ ! -e '{gate}' ]; do sleep 0.02; done; {}",
            send(&[end])
        )
    };
    let actions = [
        (&isolated, end_at_gate(result_frame(&isolated, 1))),
        (
            &shared_async,
            end_at_gate(shared_result(run_ref(&shared_async, 1), 2)),
        ),
        (
            &shared_thread,
            end_at_gate(shared_result(run_ref(&shared_thread, 1), 3)),
        ),
    ];
    let script = format!("{}{}", boot_any_kind(), act_on_runs(&actions, 1));
    let children = start(&profile, shell(&script), &spawner);
    let occupants = || -> Vec<(ExecutionMode, i16)> {
        let facts = children.view().board_facts();
        facts
            .children
            .iter()
            .map(|child| (child.mode, child.occupants))
            .collect()
    };
    let one_child_of_each_kind_with = |runs: i16| ExecutionMode::ALL.map(|mode| (mode, runs));
    until(
        "every child serves with no occupant",
        STATE_WAIT,
        &[Shown::Board(children.board())],
        || occupants() == one_child_of_each_kind_with(0),
    )
    .await;

    let runs: Vec<Submitted> = [&isolated, &shared_async, &shared_thread]
        .into_iter()
        .map(|task| submit(&children, task))
        .collect();
    until(
        "every child has one occupant",
        STATE_WAIT,
        &[Shown::Board(children.board())],
        || occupants() == one_child_of_each_kind_with(1),
    )
    .await;

    std::fs::write(&gate, "").unwrap();
    for run in runs {
        let _end = tokio::time::timeout(ANSWER_WAIT, attempt_end(run))
            .await
            .expect("the end of the run comes within the bound");
    }
    until(
        "every child serves with no occupant again",
        STATE_WAIT,
        &[Shown::Board(children.board())],
        || occupants() == one_child_of_each_kind_with(0),
    )
    .await;
    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// A run that must start alone in a fresh child never starts on a child
/// that ran a task: the isolated slot retires its used child and runs it on
/// a new process. A run of a shared class that must start fresh goes to the
/// isolated pool.
#[tokio::test]
async fn a_run_that_needs_a_fresh_child_starts_on_a_new_process_of_the_isolated_pool() {
    let spawner = Spawner::start().unwrap();
    let dir = TestDir::new();
    let pids = dir.file("pids");
    let first = task(1, ExecutionMode::Isolated);
    let fresh = task(2, ExecutionMode::SharedAsync);
    let answers = [
        (&first, send(&[result_frame(&first, 1)])),
        (&fresh, send(&[result_frame(&fresh, 2)])),
    ];
    let script = format!(
        "echo $$ >> '{pids}'; {}{}",
        boot_any_kind(),
        act_on_runs(&answers, 1)
    );
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1}
    }));
    let children = start(&profile, shell(&script), &spawner);

    let first_end = tokio::time::timeout(ANSWER_WAIT, attempt_end(submit(&children, &first)))
        .await
        .expect("the first run ends within the bound");
    let fresh_end = tokio::time::timeout(
        ANSWER_WAIT,
        attempt_end(submit_on(&children, &fresh, ChildOfRun::FreshChild)),
    )
    .await
    .expect("the fresh run ends within the bound");

    assert_eq!(first_end, reported(1));
    assert_eq!(fresh_end, reported(2));
    let pids: Vec<libc::pid_t> = dir
        .lines("pids")
        .iter()
        .map(|line| line.parse().expect("a pid line"))
        .collect();
    assert_eq!(
        pids.len(),
        2,
        "the fresh run started on a second process: {pids:?}"
    );
    assert!(
        process_ended(pids[0]),
        "the used child was retired: {pids:?}"
    );
    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
    ended(pids[1]).await;
}

/// One slot boots a fresh child for a run that needs one. The other slot
/// keeps its used child and runs the next task on it: the pool starts one
/// process for the fresh run, not one for each slot.
#[tokio::test]
async fn one_slot_boots_a_fresh_child_for_a_run_and_the_other_slot_serves_on() {
    let spawner = Spawner::start().unwrap();
    let dir = TestDir::new();
    let pids = dir.file("pids");
    let [first, second, fresh, next] = [1, 2, 3, 4].map(|n| task(n, ExecutionMode::Isolated));
    // The first two runs wait for each other, so each child runs one.
    let beside = |own: &str, other: &str, frame: ChildFrame| {
        format!(
            "touch '{}'; while [ ! -e '{}' ]; do sleep 0.05; done; {}",
            dir.file(own),
            dir.file(other),
            send(&[frame])
        )
    };
    let answers = [
        (&first, beside("first", "second", result_frame(&first, 1))),
        (&second, beside("second", "first", result_frame(&second, 2))),
        (&fresh, send(&[result_frame(&fresh, 3)])),
        (&next, send(&[result_frame(&next, 4)])),
    ];
    let script = format!(
        "echo $$ >> '{pids}'; {}{}",
        boot_any_kind(),
        act_on_runs(&answers, 2)
    );
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 2}
    }));
    let children = start(&profile, shell(&script), &spawner);
    let end_of = |submitted: Submitted| async move {
        tokio::time::timeout(ANSWER_WAIT, attempt_end(submitted))
            .await
            .expect("the run ends within the bound")
    };

    let both_used = [submit(&children, &first), submit(&children, &second)];
    for (submitted, value) in both_used.into_iter().zip([1, 2]) {
        assert_eq!(end_of(submitted).await, reported(value));
    }
    let on_a_fresh_child = submit_on(&children, &fresh, ChildOfRun::FreshChild);
    let behind_it = submit(&children, &next);
    assert_eq!(end_of(behind_it).await, reported(4));
    assert_eq!(end_of(on_a_fresh_child).await, reported(3));

    assert_eq!(
        dir.lines("pids").len(),
        3,
        "two first children and one fresh child"
    );
    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// The wait of a serving worker for a failure of its children ends when the
/// first ready child of a kind that was down at the start is over the memory
/// limit of its kind: the shared async slot is down at the start (its child is
/// short of descriptors), and its first ready child, which boots after the
/// start, reads 120 MiB against a limit of 100 MiB.
#[tokio::test]
async fn a_late_kind_over_its_memory_limit_is_a_failure_of_the_serving_children() {
    let spawner = Spawner::start().unwrap();
    let dir = TestDir::new();
    let started = dir.file("started");
    let ready = |rss: RssReading| {
        send(&[ChildFrame::Ready(ReadyFrame {
            pid: crate::worker::executor::protocol::ProcessId::new(1).unwrap(),
            rss,
        })])
    };
    let shared_async = format!(
        "{ticket}if [ \"$n\" -eq 1 ]; then {short}exit 75; fi; \
         while [ ! -e '{started}' ]; do sleep 0.05; done; {ready}",
        ticket = super::scripted::ticket(&dir),
        short = send(&[super::scripted::short_of_descriptors()]),
        ready = ready(RssReading::Mb(RssMb::new(120.0).unwrap())),
    );
    let script = format!(
        "{init}case $meta in *'\"kind\":\"shared_async\"'*) {shared_async};; *) {idle};; esac; {next}exit 3",
        init = read_frame(),
        idle = ready(RssReading::Unreadable),
        next = read_frame(),
    );
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1},
        "shared_async": {"kind": "shared_async_children", "max_drain_time_micros": 15_000_000,
                         "count": 1, "seats": 2,
                         "recycle": {"above": {"kind": "memory_limit", "bytes": 104_857_600}}}
    }));
    let children = start(&profile, shell(&script), &spawner);
    let first = tokio::time::timeout(
        STATE_WAIT,
        children.wait_first_generation(&WorkerThreads::of_this_process()),
    )
    .await
    .expect("the first generation comes within the bound")
    .expect("the worker starts degraded");
    match first {
        ChildrenStart::Started { baselines } => assert_eq!(baselines.len(), 1, "{baselines:?}"),
        ChildrenStart::Stopped => panic!("no stop was asked"),
    }

    std::fs::write(&started, "").expect("let the shared async child boot");
    let failure = tokio::time::timeout(STATE_WAIT, children.failed_while_serving())
        .await
        .expect("the wait ends at the baseline over the limit");

    let ChildrenServeFailed::BaselineOverLimit(over) = failure else {
        panic!("the late kind is over its limit: {failure:?}");
    };
    assert_eq!(over.class, ExecutionMode::SharedAsync);
    assert_eq!(over.baseline_bytes, 120 * 1_048_576);
    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}

/// A run that must start fresh starts at once on a child that ran no task.
#[tokio::test]
async fn a_run_that_needs_a_fresh_child_starts_on_a_child_that_ran_no_task() {
    let spawner = Spawner::start().unwrap();
    let dir = TestDir::new();
    let pids = dir.file("pids");
    let fresh = task(3, ExecutionMode::Isolated);
    let answers = [(&fresh, send(&[result_frame(&fresh, 3)]))];
    let script = format!(
        "echo $$ >> '{pids}'; {}{}",
        boot_any_kind(),
        act_on_runs(&answers, 1)
    );
    let profile = profile(serde_json::json!({
        "isolated": {"kind": "isolated_children", "count": 1}
    }));
    let children = start(&profile, shell(&script), &spawner);

    let end = tokio::time::timeout(
        ANSWER_WAIT,
        attempt_end(submit_on(&children, &fresh, ChildOfRun::FreshChild)),
    )
    .await
    .expect("the fresh run ends within the bound");

    assert_eq!(end, reported(3));
    assert_eq!(dir.lines("pids").len(), 1, "no child was retired for it");
    assert_eq!(
        stop(children, spawner, SHORT_DRAIN).await.report,
        PoolStopReport::Drained
    );
}
