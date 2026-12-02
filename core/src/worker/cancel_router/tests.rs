//! The cancel router: the notice parser, the action of each claim state,
//! the route of each stop, the reads after a listener gap, a payload that
//! does not parse and a beat miss, and the coverage of a beat pass.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    action_of, on_step, parse_cancel_notice, read_and_route, route_stop, ClaimAction,
    ClaimStatesReader, NoticeRefused, ReadCoverage, Routed, RouterStep, StepEnd,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::run_claim_states::{
    read_run_claim_states, ClaimStateOfRun, HeldPhase, LostEvidence, RunClaim, RunClaimState,
    RunClaimStatesReadError,
};
use crate::db::{CorePool, PayloadEvent};
use crate::worker::executor::slots::dispatch::AttemptLog;
use crate::worker::executor::supervisor::{ExitState, Spawner};
use crate::worker::runner_beats::{
    end_child, launch_runner_beats, sleeping_child, test_beat_pool, BeatMisses, BeatSender,
    FailClosedState, FailClosedStop, HeldDispatch, LiveDispatches, StaleRunningRecovery, StopCause,
    StopRouting, StopTake, TestCoverage,
};

/// The longest wait for a bell or a beat miss that must come.
const EVENT_BOUND: Duration = Duration::from_secs(15);

fn generation() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 24, 10, 0, 0).unwrap() + chrono::Duration::microseconds(123_456)
}

fn run(task_id: Uuid, claimed_at: DateTime<Utc>) -> RunClaim {
    RunClaim {
        task_id,
        claimed_at,
    }
}

/// The payload that `horsies_cancel_task` sends for `run`.
fn payload_of(run: RunClaim) -> String {
    format!("{} {}", run.task_id, run.claimed_at.timestamp_micros())
}

/// Whether the reads of a scripted reader answer.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadsAnswer {
    Answer,
    Fail,
}

/// A reader that answers every read with the scripted state of each run
/// (held and running for a run with no script), or fails every read, and
/// records each read.
struct ScriptedReader {
    states: HashMap<RunClaim, RunClaimState>,
    answer: ReadsAnswer,
    reads: Mutex<Vec<Vec<RunClaim>>>,
}

impl ScriptedReader {
    fn with_states(states: &[(RunClaim, RunClaimState)]) -> Self {
        Self {
            states: states.iter().copied().collect(),
            answer: ReadsAnswer::Answer,
            reads: Mutex::new(Vec::new()),
        }
    }

    /// Every run of `runs` was cancelled by an operator.
    fn cancelled(runs: &[RunClaim]) -> Self {
        let states: Vec<(RunClaim, RunClaimState)> = runs
            .iter()
            .map(|run| (*run, RunClaimState::CancelledByOperator))
            .collect();
        Self::with_states(&states)
    }

    fn failing() -> Self {
        Self {
            states: HashMap::new(),
            answer: ReadsAnswer::Fail,
            reads: Mutex::new(Vec::new()),
        }
    }

    fn reads(&self) -> Vec<Vec<RunClaim>> {
        self.reads.lock().unwrap().clone()
    }
}

impl ClaimStatesReader for ScriptedReader {
    async fn read_claim_states(
        &self,
        runs: &[RunClaim],
    ) -> Result<Vec<ClaimStateOfRun>, RunClaimStatesReadError> {
        self.reads.lock().unwrap().push(runs.to_vec());
        match self.answer {
            ReadsAnswer::Fail => Err(RunClaimStatesReadError::EmptyWorkerId),
            ReadsAnswer::Answer => Ok(runs
                .iter()
                .map(|run| ClaimStateOfRun {
                    run: *run,
                    state: self
                        .states
                        .get(run)
                        .copied()
                        .unwrap_or(RunClaimState::Held(HeldPhase::Running)),
                })
                .collect()),
        }
    }
}

/// A reader on a test database: the read of the worker [`WORKER_ID`].
struct PoolReader(CorePool);

impl ClaimStatesReader for PoolReader {
    async fn read_claim_states(
        &self,
        runs: &[RunClaim],
    ) -> Result<Vec<ClaimStateOfRun>, RunClaimStatesReadError> {
        read_run_claim_states(&self.0, StatementLog::Off, WORKER_ID, runs).await
    }
}

/// A registry that holds `runs`, each on one sleeping child, with the
/// guards and the spawner to end it.
struct Held {
    live: LiveDispatches,
    guards: Vec<HeldDispatch>,
    spawner: Spawner,
    spawned: crate::worker::executor::supervisor::SpawnedChild,
    bell: crate::worker::runner_beats::CancelBell,
}

async fn hold(runs: &[RunClaim]) -> Held {
    let spawner = Spawner::start().unwrap();
    let (spawned, child) = sleeping_child(&spawner).await;
    let bell = child.cancel_bell.clone();
    let live = LiveDispatches::default();
    let guards = runs
        .iter()
        .map(|run| {
            live.hold(
                run.task_id,
                run.claimed_at,
                AttemptLog::FIRST_UNTRACED,
                child.clone(),
            )
            .unwrap()
        })
        .collect();
    Held {
        live,
        guards,
        spawner,
        spawned,
        bell,
    }
}

impl Held {
    async fn end(self) {
        drop(self.guards);
        end_child(self.spawner, self.spawned).await;
    }
}

/// The route of a stop for `cause` to a held run of the first attempt.
fn routed(run: RunClaim, cause: StopCause) -> Routed {
    Routed {
        run,
        cause,
        routing: StopRouting::Routed {
            log: AttemptLog::FIRST_UNTRACED,
        },
    }
}

// ---------------------------------------------------------------------------
// The notice parser
// ---------------------------------------------------------------------------

#[test]
fn a_notice_names_the_task_and_its_claim_generation_to_the_microsecond() {
    let expected = run(Uuid::new_v4(), generation());
    assert_eq!(parse_cancel_notice(&payload_of(expected)), Ok(expected));
}

#[test]
fn a_notice_that_is_not_two_fields_is_refused() {
    let task_id = Uuid::new_v4();
    for payload in [
        String::new(),
        task_id.to_string(),
        format!("{task_id} 1 2"),
        format!("{task_id}  1"),
    ] {
        assert!(
            matches!(
                parse_cancel_notice(&payload),
                Err(NoticeRefused::NotTwoFields { .. })
            ),
            "{payload:?}"
        );
    }
}

#[test]
fn a_notice_with_a_bad_field_names_the_field() {
    let task_id = Uuid::new_v4();
    assert!(matches!(
        parse_cancel_notice("not-a-uuid 1"),
        Err(NoticeRefused::TaskIdInvalid { .. })
    ));
    assert!(matches!(
        parse_cancel_notice(&format!("{task_id} 1.5")),
        Err(NoticeRefused::ClaimGenerationInvalid { .. })
    ));
    assert!(matches!(
        parse_cancel_notice(&format!("{task_id} {}", i64::MAX)),
        Err(NoticeRefused::ClaimGenerationOutOfRange { .. })
    ));
}

// ---------------------------------------------------------------------------
// The action of each claim state
// ---------------------------------------------------------------------------

/// A held run (not started, running or finalizing) and a run that its claim
/// ended itself get nothing; an operator cancel and each evidence of a lost
/// claim get their stop.
#[test]
fn each_claim_state_gives_its_action() {
    for (state, expected) in [
        (
            RunClaimState::Held(HeldPhase::NotStarted),
            ClaimAction::Nothing,
        ),
        (
            RunClaimState::Held(HeldPhase::Running),
            ClaimAction::Nothing,
        ),
        (
            RunClaimState::Held(HeldPhase::Finalizing),
            ClaimAction::Nothing,
        ),
        (RunClaimState::EndedByThisClaim, ClaimAction::Nothing),
        (
            RunClaimState::CancelledByOperator,
            ClaimAction::Stop(StopCause::OperatorCancel),
        ),
        (
            RunClaimState::ClaimLost(LostEvidence::LiveAtOtherClaim),
            ClaimAction::Stop(StopCause::ClaimLost(LostEvidence::LiveAtOtherClaim)),
        ),
        (
            RunClaimState::ClaimLost(LostEvidence::InHistory),
            ClaimAction::Stop(StopCause::ClaimLost(LostEvidence::InHistory)),
        ),
        (
            RunClaimState::ClaimLost(LostEvidence::NotFound),
            ClaimAction::Stop(StopCause::ClaimLost(LostEvidence::NotFound)),
        ),
    ] {
        assert_eq!(action_of(state), expected, "{state:?}");
    }
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

/// A notice for a held run is routed once: the bell of its slot rings, the
/// slot takes the stop once, and the beats leave the run out. A second
/// stop is `AlreadyRequested` with the first cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notice_for_a_held_run_is_routed_once() {
    let target = run(Uuid::new_v4(), generation());
    let held = hold(&[target]).await;

    let first = route_stop(&held.live, target, StopCause::OperatorCancel);
    let second = route_stop(
        &held.live,
        target,
        StopCause::ClaimLost(LostEvidence::InHistory),
    );

    assert_eq!(first, routed(target, StopCause::OperatorCancel));
    assert_eq!(
        second.routing,
        StopRouting::AlreadyRequested {
            log: AttemptLog::FIRST_UNTRACED,
            first: StopCause::OperatorCancel,
        }
    );
    tokio::time::timeout(EVENT_BOUND, held.bell.rung())
        .await
        .expect("the bell of the slot rings");
    assert_eq!(
        held.guards[0].take_stop(),
        StopTake::Requested(StopCause::OperatorCancel)
    );
    assert_eq!(held.guards[0].take_stop(), StopTake::NoRequest);
    assert_eq!(held.live.held_task_ids(), Vec::<Uuid>::new());
    assert_eq!(held.live.stop_candidates(), Vec::new());
    held.end().await;
}

/// A notice for a task this worker does not hold, or holds at another claim
/// generation, is dropped: the held run keeps its beats.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notice_for_a_run_that_is_not_held_is_dropped() {
    let target = run(Uuid::new_v4(), generation());
    let held = hold(&[target]).await;

    let other_task = route_stop(
        &held.live,
        run(Uuid::new_v4(), generation()),
        StopCause::OperatorCancel,
    );
    let other_generation = route_stop(
        &held.live,
        run(
            target.task_id,
            generation() + chrono::Duration::microseconds(1),
        ),
        StopCause::OperatorCancel,
    );

    assert_eq!(other_task.routing, StopRouting::NotHeld);
    assert_eq!(other_generation.routing, StopRouting::NotHeld);
    assert_eq!(held.guards[0].take_stop(), StopTake::NoRequest);
    assert_eq!(held.live.held_task_ids(), vec![target.task_id]);
    held.end().await;
}

/// A payload that does not parse reads the claim states of every held run
/// with no stop, and routes what the read finds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_payload_that_does_not_parse_reads_the_held_runs() {
    let cancelled = run(Uuid::new_v4(), generation());
    let running = run(Uuid::new_v4(), generation());
    let held = hold(&[cancelled, running]).await;
    let reader = ScriptedReader::cancelled(&[cancelled]);

    let (end, routes) = on_step(
        RouterStep::Notice(PayloadEvent::Payload("garbled".to_owned())),
        &held.live,
        &reader,
    )
    .await;

    assert_eq!(end, StepEnd::Continue);
    assert_eq!(reader.reads(), vec![vec![cancelled, running]]);
    assert_eq!(routes, vec![routed(cancelled, StopCause::OperatorCancel)]);
    assert_eq!(held.live.held_task_ids(), vec![running.task_id]);
    held.end().await;
}

/// A listener gap and an overflow each read the claim states of the held
/// runs: a notice that the listener lost is routed, and so is a lost claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_gap_or_overflow_reads_the_claim_states() {
    for event in [PayloadEvent::Gap, PayloadEvent::Overflowed] {
        let cancelled = run(Uuid::new_v4(), generation());
        let lost = run(Uuid::new_v4(), generation());
        let held = hold(&[cancelled, lost]).await;
        let lost_claim = StopCause::ClaimLost(LostEvidence::LiveAtOtherClaim);
        let reader = ScriptedReader::with_states(&[
            (cancelled, RunClaimState::CancelledByOperator),
            (
                lost,
                RunClaimState::ClaimLost(LostEvidence::LiveAtOtherClaim),
            ),
        ]);

        let (end, routes) = on_step(RouterStep::Notice(event), &held.live, &reader).await;

        assert_eq!(end, StepEnd::Continue);
        assert_eq!(
            routes,
            vec![
                routed(cancelled, StopCause::OperatorCancel),
                routed(lost, lost_claim),
            ]
        );
        assert_eq!(
            held.guards[0].take_stop(),
            StopTake::Requested(StopCause::OperatorCancel)
        );
        assert_eq!(held.guards[1].take_stop(), StopTake::Requested(lost_claim));
        held.end().await;
    }
}

/// A notice that comes after a read routed the same run is
/// `AlreadyRequested`; a run with a stop is not read again, and a read with
/// no run left sends no statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_routed_run_is_not_read_again_and_its_late_notice_changes_nothing() {
    let lost = run(Uuid::new_v4(), generation());
    let held = hold(&[lost]).await;
    let reader = ScriptedReader::cancelled(&[lost]);

    let _routed = on_step(RouterStep::Notice(PayloadEvent::Gap), &held.live, &reader).await;
    let (_, late) = on_step(
        RouterStep::Notice(PayloadEvent::Payload(payload_of(lost))),
        &held.live,
        &reader,
    )
    .await;
    let (_, second_gap) = on_step(RouterStep::Notice(PayloadEvent::Gap), &held.live, &reader).await;

    assert_eq!(
        late[0].routing,
        StopRouting::AlreadyRequested {
            log: AttemptLog::FIRST_UNTRACED,
            first: StopCause::OperatorCancel,
        }
    );
    assert_eq!(second_gap, Vec::new());
    assert_eq!(reader.reads(), vec![vec![lost]]);
    held.end().await;
}

#[tokio::test]
async fn a_stopped_listener_ends_the_router() {
    let live = LiveDispatches::default();
    let reader = ScriptedReader::with_states(&[]);
    let (end, routes) = on_step(RouterStep::Notice(PayloadEvent::Stopped), &live, &reader).await;
    assert_eq!(end, StepEnd::ListenerStopped);
    assert_eq!(routes, Vec::new());
    assert_eq!(reader.reads(), Vec::<Vec<RunClaim>>::new());
}

/// Each claim state of a beat miss gets its route: a held run in each phase
/// and a run that its claim ended itself are not stopped; an operator cancel
/// and each evidence of a lost claim are routed with their cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn beat_misses_are_routed_by_their_claim_state() {
    let cases: Vec<(RunClaim, RunClaimState)> = [
        RunClaimState::Held(HeldPhase::NotStarted),
        RunClaimState::Held(HeldPhase::Running),
        RunClaimState::Held(HeldPhase::Finalizing),
        RunClaimState::EndedByThisClaim,
        RunClaimState::CancelledByOperator,
        RunClaimState::ClaimLost(LostEvidence::LiveAtOtherClaim),
        RunClaimState::ClaimLost(LostEvidence::InHistory),
        RunClaimState::ClaimLost(LostEvidence::NotFound),
    ]
    .into_iter()
    .map(|state| (run(Uuid::new_v4(), generation()), state))
    .collect();
    let runs: Vec<RunClaim> = cases.iter().map(|(run, _)| *run).collect();
    let held = hold(&runs).await;
    let reader = ScriptedReader::with_states(&cases);

    let read = read_and_route(&held.live, &reader, &runs).await;

    let expected: Vec<Routed> = cases
        .iter()
        .filter_map(|(run, state)| match action_of(*state) {
            ClaimAction::Nothing => None,
            ClaimAction::Stop(cause) => Some(routed(*run, cause)),
        })
        .collect();
    assert_eq!(expected.len(), 4);
    assert_eq!(read.routed, expected);
    assert_eq!(read.coverage, ReadCoverage::EveryRunRead);
    for (guard, (run, state)) in held.guards.iter().zip(&cases) {
        let taken = guard.take_stop();
        match action_of(*state) {
            ClaimAction::Nothing => assert_eq!(taken, StopTake::NoRequest, "{state:?}"),
            ClaimAction::Stop(cause) => {
                assert_eq!(taken, StopTake::Requested(cause), "{state:?} of {run:?}");
            }
        }
    }
    held.end().await;
}

/// The beat pass of a step of misses is confirmed once the read answered for
/// every miss, and stays unconfirmed when a read failed: its start is then
/// the newest pass whose misses were not read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_beat_pass_counts_as_covered_only_after_every_miss_was_read() {
    let finalizing = run(Uuid::new_v4(), generation());
    let held = hold(&[finalizing]).await;
    let start = std::time::Instant::now();
    let pass_time = start + Duration::from_secs(5);

    let failed = TestCoverage::starting_at(start);
    let failing = ScriptedReader::failing();
    let _ = on_step(
        RouterStep::BeatMisses(BeatMisses {
            runs: vec![finalizing],
            pass: failed.pass_from(pass_time),
        }),
        &held.live,
        &failing,
    )
    .await;

    let read = TestCoverage::starting_at(start);
    let answering =
        ScriptedReader::with_states(&[(finalizing, RunClaimState::Held(HeldPhase::Finalizing))]);
    let (_, routes) = on_step(
        RouterStep::BeatMisses(BeatMisses {
            runs: vec![finalizing],
            pass: read.pass_from(pass_time),
        }),
        &held.live,
        &answering,
    )
    .await;

    assert_eq!(failing.reads(), vec![vec![finalizing]]);
    assert_eq!(failed.covered_at(), start);
    assert_eq!(failed.newest_unread_pass_start(), pass_time);
    assert_eq!(read.covered_at(), pass_time);
    assert_eq!(read.newest_unread_pass_start(), start);
    assert_eq!(routes, Vec::new());
    assert_eq!(held.guards[0].take_stop(), StopTake::NoRequest);
    held.end().await;
}

// ---------------------------------------------------------------------------
// On a database
// ---------------------------------------------------------------------------

const WORKER_ID: &str = "cancel-router-worker";

/// The heartbeat and history leaves that the worker start creates.
const COVERAGE_HORIZON: u32 = 2;

async fn migrated_pool() -> crate::test_support::sql::TestPool {
    let pool = crate::test_support::migrated_pool().await;
    crate::core::history::maintenance::coverage::ensure_startup_coverage_in_pool(
        &crate::broker::pools::core_pool_for_test_url(pool.url()),
        StatementLog::Off,
        COVERAGE_HORIZON,
        COVERAGE_HORIZON,
        &[],
    )
    .await
    .expect("partition coverage");
    pool
}

/// One RUNNING plain task of [`WORKER_ID`], started 30 minutes ago, with
/// the finalizing marker when `finalizing`; returns its run.
async fn seed_running(pool: &crate::test_support::sql::TestPool, finalizing: bool) -> RunClaim {
    use crate::test_support::sql;
    let task_id = Uuid::new_v4();
    let claimed_at: DateTime<Utc> =
        sql::query_scalar("SELECT date_trunc('milliseconds', now()) - interval '31 minutes'")
            .fetch_one(pool)
            .await
            .expect("database clock");
    sql::query(
        "INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, task_options, execution,
            retention_class_key, sent_at, created_at, command_fingerprint_version,
            command_fingerprint, idempotency_key_digest, status, enqueued_at,
            claimed_at, claimed_by_worker_id, claim_expires_at, started_at,
            finalizing_at, finalizing_by_worker_id, worker_pid, worker_hostname,
            worker_process_name, retry_count, max_retries, next_retry_at, good_until,
            is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
            rerun_root_task_id
        ) VALUES (
            $1, 'cancel_router_spec', 'default', 100, '{}', NULL, 'ISOLATED',
            'forever', NOW() - interval '31 minutes', NOW() - interval '31 minutes', 1,
            decode(repeat('00', 32), 'hex'), NULL, 'RUNNING', NOW() - interval '31 minutes',
            $2, $3, NULL, NOW() - interval '30 minutes',
            CASE WHEN $4 THEN NOW() END, CASE WHEN $4 THEN $3 END, 4242, 'router-host',
            'router-process', 0, 0, NULL, NULL,
            FALSE, NOW(), FALSE, NULL,
            NULL
        )",
    )
    .bind(task_id)
    .bind(claimed_at)
    .bind(WORKER_ID)
    .bind(finalizing)
    .execute(pool)
    .await
    .expect("seed a running task");
    run(task_id, claimed_at)
}

/// The operator cancel of a RUNNING task: `horsies_cancel_task` with
/// `include_running`.
async fn cancel_running(pool: &crate::test_support::sql::TestPool, task_id: Uuid) {
    let outcome: String = crate::test_support::sql::query_scalar(
        "SELECT outcome FROM horsies_cancel_task($1, TRUE, $2)",
    )
    .bind(task_id)
    .bind(crate::broker::release_line::RELEASE_LINE.as_sql())
    .fetch_one(pool)
    .await
    .expect("cancel the running task");
    assert_eq!(outcome, "APPLIED");
}

async fn cleanup(pool: &crate::test_support::sql::TestPool, task_ids: &[Uuid]) {
    for statement in [
        "DELETE FROM horsies_heartbeats WHERE task_id = ANY($1)",
        "DELETE FROM horsies_task_attempts WHERE task_id = ANY($1)",
        "DELETE FROM horsies_tasks WHERE id = ANY($1)",
        "DELETE FROM horsies_task_history WHERE task_id = ANY($1)",
    ] {
        crate::test_support::sql::query(statement)
            .bind(task_ids)
            .execute(pool)
            .await
            .expect("cleanup");
    }
}

/// Another claim of another worker took the task: the live row is at
/// another claim.
async fn take_by_another_worker(pool: &crate::test_support::sql::TestPool, task_id: Uuid) {
    let moved = crate::test_support::sql::query(
        "UPDATE horsies_tasks SET claimed_by_worker_id = 'another-worker' WHERE id = $1",
    )
    .bind(task_id)
    .execute(pool)
    .await
    .expect("move the claim to another worker");
    assert_eq!(moved.rows_affected(), 1);
}

/// The beats of a test on the test database: the watchdog, the writer, the
/// fail-closed stop and the worker stop it asks for.
struct Beats {
    watch: crate::worker::runner_beats::RunnerBeatWatch,
    writer: tokio::task::JoinHandle<()>,
    beats_cancel: CancellationToken,
    worker_stop: CancellationToken,
    fail_closed_stop: FailClosedStop,
}

/// Start the beats of [`WORKER_ID`] on `pool` for `live`, every `interval`.
fn start_beats(
    pool: &crate::test_support::sql::TestPool,
    live: &LiveDispatches,
    interval: Duration,
    stale_running: StaleRunningRecovery,
) -> Beats {
    let beats_cancel = CancellationToken::new();
    let worker_stop = CancellationToken::new();
    let fail_closed_stop = FailClosedStop::new(worker_stop.clone());
    let (watch, writer) = launch_runner_beats(
        test_beat_pool(pool.url()),
        BeatSender {
            worker_id: WORKER_ID.to_owned(),
            hostname: "router-host".to_owned(),
            pid: 4242,
        },
        interval,
        stale_running,
        live.clone(),
        beats_cancel.clone(),
        fail_closed_stop.clone(),
        crate::worker::liveness::LivenessExitFacts::without_exits_for_test(
            crate::worker::liveness::HeldWork::of_dispatches_for_test(live.clone()),
        ),
        crate::process_exit::ProcessExit::Standard,
    )
    .expect("start the beat loop");
    Beats {
        watch,
        writer,
        beats_cancel,
        worker_stop,
        fail_closed_stop,
    }
}

impl Beats {
    async fn stop(self) {
        self.beats_cancel.cancel();
        let _ = self.writer.await;
        let watch = self.watch;
        tokio::task::spawn_blocking(move || watch.stop())
            .await
            .expect("the watchdog stops");
    }
}

/// A reader that counts the reads it was asked for, and gives each to
/// `inner`.
struct CountedReads<R> {
    inner: R,
    reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl<R: ClaimStatesReader> ClaimStatesReader for CountedReads<R> {
    async fn read_claim_states(
        &self,
        runs: &[RunClaim],
    ) -> Result<Vec<ClaimStateOfRun>, RunClaimStatesReadError> {
        let _before = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.read_claim_states(runs).await
    }
}

/// The router loop of the worker on beat misses only, with `reader`, until
/// `stop` fires.
fn spawn_miss_router<R: ClaimStatesReader + 'static>(
    live: LiveDispatches,
    reader: R,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let misses = tokio::select! {
                () = stop.cancelled() => return,
                misses = live.next_beat_misses() => misses,
            };
            let _ = on_step(RouterStep::BeatMisses(misses), &live, &reader).await;
        }
    })
}

/// The read gives each run its claim state on the database: a running and a
/// finalizing run of this claim are held, a cancelled one is cancelled by
/// the operator, a run whose claim another worker took is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_read_gives_each_run_its_claim_state() {
    let pool = migrated_pool().await;
    let running = seed_running(&pool, false).await;
    let finalizing = seed_running(&pool, true).await;
    let cancelled = seed_running(&pool, false).await;
    let taken = seed_running(&pool, false).await;
    cancel_running(&pool, cancelled.task_id).await;
    take_by_another_worker(&pool, taken.task_id).await;
    let reader = PoolReader(crate::broker::pools::core_pool_for_test_url(pool.url()));

    let states: Vec<RunClaimState> = reader
        .read_claim_states(&[running, finalizing, cancelled, taken])
        .await
        .expect("the read runs")
        .into_iter()
        .map(|answer| answer.state)
        .collect();

    assert_eq!(
        states,
        vec![
            RunClaimState::Held(HeldPhase::Running),
            RunClaimState::Held(HeldPhase::Finalizing),
            RunClaimState::CancelledByOperator,
            RunClaimState::ClaimLost(LostEvidence::LiveAtOtherClaim),
        ]
    );
    cleanup(
        &pool,
        &[
            running.task_id,
            finalizing.task_id,
            cancelled.task_id,
            taken.task_id,
        ],
    )
    .await;
}

/// The cancel notice was lost and the listener stays down, and another
/// worker took the claim of a second run: neither beat lands, and the router
/// reads the misses and routes the operator cancel and the stop of the lost
/// claim within one beat interval. A finalizing row gets no beat either; the
/// beat statement answers it as held, so it is no miss, and it is not
/// stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_beat_miss_read_stops_a_cancelled_and_a_lost_run_only() {
    let pool = migrated_pool().await;
    let cancelled = seed_running(&pool, false).await;
    let taken = seed_running(&pool, false).await;
    let finalizing = seed_running(&pool, true).await;
    cancel_running(&pool, cancelled.task_id).await;
    take_by_another_worker(&pool, taken.task_id).await;
    let held = hold(&[cancelled, taken, finalizing]).await;
    let beats = start_beats(
        &pool,
        &held.live,
        Duration::from_secs(1),
        StaleRunningRecovery::Off,
    );
    let reader = PoolReader(crate::broker::pools::core_pool_for_test_url(pool.url()));

    let misses = tokio::time::timeout(EVENT_BOUND, held.live.next_beat_misses())
        .await
        .expect("the first beat pass notes its misses");
    let mut missed = misses.runs.clone();
    let (_, routes) = on_step(RouterStep::BeatMisses(misses), &held.live, &reader).await;

    missed.sort_by_key(|run| run.task_id);
    let mut expected = vec![cancelled, taken];
    expected.sort_by_key(|run| run.task_id);
    assert_eq!(missed, expected);
    let lost_claim = StopCause::ClaimLost(LostEvidence::LiveAtOtherClaim);
    let mut routes = routes;
    routes.sort_by_key(|route| route.run.task_id);
    let mut expected_routes = vec![
        routed(cancelled, StopCause::OperatorCancel),
        routed(taken, lost_claim),
    ];
    expected_routes.sort_by_key(|route| route.run.task_id);
    assert_eq!(routes, expected_routes);
    assert_eq!(
        held.guards[0].take_stop(),
        StopTake::Requested(StopCause::OperatorCancel)
    );
    assert_eq!(held.guards[1].take_stop(), StopTake::Requested(lost_claim));
    assert_eq!(held.guards[2].take_stop(), StopTake::NoRequest);
    beats.stop().await;
    held.end().await;
    cleanup(
        &pool,
        &[cancelled.task_id, taken.task_id, finalizing.task_id],
    )
    .await;
}

/// The beat interval of the fail-closed tests on the database.
const COVERAGE_TEST_INTERVAL: Duration = Duration::from_millis(200);

/// The fail-closed window of the fail-closed tests on the database: five
/// beat intervals.
const COVERAGE_TEST_WINDOW: Duration = Duration::from_secs(1);

/// How long the fail-closed tests on the database watch: three windows.
const COVERAGE_TEST_WATCH: Duration = Duration::from_secs(3);

/// Stale running recovery whose fail-closed window is
/// [`COVERAGE_TEST_WINDOW`].
fn recovery_with_test_window() -> StaleRunningRecovery {
    StaleRunningRecovery::On {
        threshold: COVERAGE_TEST_WINDOW
            * crate::core::config::recovery::FAIL_CLOSED_WINDOW_DIVISOR as u32,
    }
}

/// Another worker took the claim of a held run: its beat does not land,
/// and the beat statement does not answer it as held. A beat pass that ran
/// with such a miss is not a covered pass: with no read of the claim state,
/// the worker fails closed when the window passes, and kills the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_whose_beat_did_not_land_is_not_covered_without_the_read() {
    let pool = migrated_pool().await;
    let taken = seed_running(&pool, false).await;
    take_by_another_worker(&pool, taken.task_id).await;
    let held = hold(&[taken]).await;
    let beats = start_beats(
        &pool,
        &held.live,
        COVERAGE_TEST_INTERVAL,
        recovery_with_test_window(),
    );

    tokio::time::timeout(EVENT_BOUND, beats.worker_stop.cancelled())
        .await
        .expect("the watchdog fails closed and asks the worker to stop");

    assert!(matches!(
        beats.fail_closed_stop.state(),
        FailClosedState::FailedClosed { .. }
    ));
    beats.stop().await;
    held.end().await;
    cleanup(&pool, &[taken.task_id]).await;
}

/// A finalizing run is held: the beat statement answers it as held without
/// a beat, so no pass has a miss, the router never reads, and each pass is
/// covered on the beat connection alone. The window does not depend on the
/// time of a read. The worker does not fail closed, and the child that
/// serves the run is not killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finalizing_run_is_neither_stopped_nor_killed() {
    let pool = migrated_pool().await;
    let finalizing = seed_running(&pool, true).await;
    let held = hold(&[finalizing]).await;
    let router_stop = CancellationToken::new();
    let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let router = spawn_miss_router(
        held.live.clone(),
        CountedReads {
            inner: PoolReader(crate::broker::pools::core_pool_for_test_url(pool.url())),
            reads: std::sync::Arc::clone(&reads),
        },
        router_stop.clone(),
    );
    let beats = start_beats(
        &pool,
        &held.live,
        COVERAGE_TEST_INTERVAL,
        recovery_with_test_window(),
    );

    tokio::time::sleep(COVERAGE_TEST_WATCH).await;

    assert_eq!(beats.fail_closed_stop.state(), FailClosedState::Watching);
    assert!(!beats.worker_stop.is_cancelled());
    assert_eq!(*held.spawned.exit.borrow(), ExitState::Running);
    assert_eq!(held.guards[0].take_stop(), StopTake::NoRequest);
    assert_eq!(held.live.held_task_ids(), vec![finalizing.task_id]);
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    beats.stop().await;
    router_stop.cancel();
    router.await.expect("the router ends");
    held.end().await;
    cleanup(&pool, &[finalizing.task_id]).await;
}
