//! Helpers of the mode-mix scenarios: faults placed by the pid that a body recorded, the order of the events of a run
//! that ends while a thread body runs, and the waits that bind them.

use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    AttemptFacts as AttemptRead, Client, StartCall, StartOutcome, StateChangeCause, WakeUpEndCode,
    WorkflowRef, WorkflowRunEvent, WorkflowRunStateCode,
};

use crate::harness::{WorkerProcess, wait_until, when_range_open};
use crate::invariants::{self, StepAddress};
use crate::ledger;
use crate::liveness::{DEATH_SPAN, REAPER_PASS_INTERVAL, RECOVERY_BOOT_ALLOWANCE, STEP_BOUND};

/// From a worker kill to the end of the recovery: the death span, two reaper passes, and the boot of a worker.
pub const RECOVERY_BOUND: Duration = Duration::from_secs(
    DEATH_SPAN.as_secs() + 2 * REAPER_PASS_INTERVAL.as_secs() + RECOVERY_BOOT_ALLOWANCE.as_secs(),
);

/// From the start of a blocking body to the end of the run that the blocked loop slowed: the block, the kill of the
/// shared child, the retry.
pub const LOOP_BLOCK_BOUND: Duration = Duration::from_secs(120);

/// Start a workflow run (the `IdRangeNotOpen` of a fresh database is retried); gives its ref. `make_call` builds the
/// call again for each try.
pub async fn start_run<S: StartCall>(app: &Client, make_call: impl Fn() -> S) -> S::Run {
    match when_range_open(async || app.start(make_call()).await).await {
        StartOutcome::Started(started) => started.run,
        other @ (StartOutcome::NotStarted(_) | StartOutcome::MaybeStarted(_)) => {
            panic!("start of a workflow run: {}", describe_start(&other))
        }
    }
}

fn describe_start<R>(outcome: &StartOutcome<R>) -> String {
    match outcome {
        StartOutcome::Started(_) => "started".to_owned(),
        StartOutcome::NotStarted(reason) => format!("NotStarted {reason}"),
        StartOutcome::MaybeStarted(maybe) => format!("MaybeStarted {}", maybe.reason),
    }
}

/// Wait until the body `body` has started `count` times for `key`; gives those starts.
pub async fn wait_body_starts(
    url: &str,
    body: &str,
    key: &str,
    count: usize,
) -> Vec<ledger::BodyStart> {
    let read = async || {
        let starts: Vec<ledger::BodyStart> = invariants::ledger_starts(url, Some(body))
            .await
            .into_iter()
            .filter(|start| start.key == key)
            .collect();
        (starts.len() >= count).then_some(starts)
    };
    wait_until(read, STEP_BOUND, &format!("{count} starts of {body} {key}")).await
}

/// Wait until the effect `effect` of `key` is in the ledger.
pub async fn wait_effect(url: &str, effect: &str, key: &str) {
    let read = async || {
        let applied = match ledger::effects(url).await {
            Ok(found) => found
                .iter()
                .any(|found| found.effect == effect && found.key == key),
            Err(error) => panic!("read the effects of the ledger: {error}"),
        };
        applied.then_some(())
    };
    wait_until(read, STEP_BOUND, &format!("the effect {effect} {key}")).await;
}

/// SIGKILL the child process `pid` of `worker` (a pid that a body recorded). It must be a child of this worker's tree,
/// and not the worker itself: the harness never signals a process that it did not start.
pub fn kill_child(worker: &mut WorkerProcess, pid: u32) {
    let members = match worker.descendants() {
        Ok(members) => members,
        Err(error) => panic!("the children of worker {}: {error}", worker.name()),
    };
    assert!(
        members.contains(&pid),
        "pid {pid} is not a child of worker {} (children {members:?})",
        worker.name()
    );
    assert_ne!(pid, worker.pid(), "pid {pid} is the worker itself");
    let target = match libc::pid_t::try_from(pid) {
        Ok(target) => target,
        Err(cause) => panic!("process id {pid}: {cause}"),
    };
    // SAFETY: `kill` reads its two integer arguments only; `target` is a descendant of a process that the harness started.
    let result = unsafe { libc::kill(target, libc::SIGKILL) };
    assert_eq!(
        result,
        0,
        "SIGKILL of child {pid}: {}",
        std::io::Error::last_os_error()
    );
}

/// The id of the task run of the step `number` of `root`, once the step made it. The scenario makes the typed ref with
/// `Task::ref_of`.
pub async fn task_step_run_id<W: WorkflowRef>(
    app: &Client,
    root: &W,
    number: u32,
) -> perennial::TaskRunId {
    let found = wait_until(
        async || invariants::step_run_id(app, root, StepAddress::Number(number)).await,
        STEP_BOUND,
        &format!("the run of step {number} of {}", root.id()),
    )
    .await;
    invariants::task_id(found, "task_step_run_id")
}

/// The time at which an ended attempt ended.
pub fn attempt_ended_at(attempt: &AttemptRead) -> DateTime<Utc> {
    match attempt {
        AttemptRead::Ended(ended) => invariants::attempt_end_time(&ended.end),
        AttemptRead::Open(_) | AttemptRead::ReleasedAtDrain(_) => {
            panic!("attempt {} is not ended: {attempt}", attempt.number())
        }
    }
}

/// The time of the first state change of `events` to `state` for `cause`.
pub fn state_change_time(
    events: &[perennial::HistoryRow],
    state: WorkflowRunStateCode,
    cause: StateChangeCause,
) -> Option<DateTime<Utc>> {
    events.iter().find_map(|row| match &row.event {
        WorkflowRunEvent::StateChanged {
            state: changed,
            cause: because,
            ..
        } if *changed == state && *because == cause => Some(row.at),
        _ => None,
    })
}

/// Wait until the history of `run` holds the state change to `state` for `cause`; gives its time.
pub async fn wait_state_change<W: WorkflowRef>(
    app: &Client,
    run: &W,
    state: WorkflowRunStateCode,
    cause: StateChangeCause,
) -> DateTime<Utc> {
    let read = async || state_change_time(&invariants::history(app, run).await, state, cause);
    wait_until(
        read,
        STEP_BOUND,
        &format!("{} state {state} by {cause:?}", run.id()),
    )
    .await
}

/// The time of the one end event of a run.
pub fn end_event_time(events: &[perennial::HistoryRow]) -> DateTime<Utc> {
    let ends: Vec<DateTime<Utc>> = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::Ended { .. }))
        .map(|row| row.at)
        .collect();
    assert_eq!(ends.len(), 1, "{} end events", ends.len());
    ends[0]
}

/// The time at which `key` of `effect` was first applied.
pub async fn effect_time(url: &str, effect: &str, key: &str) -> DateTime<Utc> {
    let times = match ledger::effect_times(url, effect).await {
        Ok(times) => times,
        Err(error) => panic!("read the effect times: {error}"),
    };
    match times.get(key) {
        Some(at) => *at,
        None => panic!(
            "effect {effect} {key} was not applied: {:?}",
            times.keys().collect::<Vec<_>>()
        ),
    }
}

/// The run has not ended now: its outcome is not yet readable.
pub async fn wait_not_ended<W: WorkflowRef>(app: &Client, run: &W) {
    match app.wait(run, Duration::ZERO).await {
        Ok(perennial::WaitAnswer::StillOpen(_)) => {}
        other => panic!(
            "{} ended while a thread body still runs: {}",
            run.id(),
            other.map(|_| "completed").unwrap_or("not completed")
        ),
    }
}

/// The wake-up ends of a run that ended in a process loss: the codes that a kill of a worker or of a shared child process
/// gives (not suspended, re-armed, yielded or ended runs, and not a time limit).
pub async fn lost_wake_up_codes<W: WorkflowRef>(app: &Client, run: &W) -> Vec<WakeUpEndCode> {
    invariants::history(app, run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { ended_how, .. } if is_process_loss(ended_how) => {
                Some(ended_how)
            }
            _ => None,
        })
        .collect()
}

fn is_process_loss(code: WakeUpEndCode) -> bool {
    match code {
        WakeUpEndCode::WorkerLost
        | WakeUpEndCode::LostWithSharedChildProcess
        | WakeUpEndCode::KilledAsNeighbourOfBlockedLoop
        | WakeUpEndCode::BlockedSharedEventLoop
        | WakeUpEndCode::CrashedAloneInFreshChildProcess
        | WakeUpEndCode::MemoryLimitAloneInFreshChildProcess
        | WakeUpEndCode::StuckChildKilled => true,
        WakeUpEndCode::Suspended
        | WakeUpEndCode::ReArmed
        | WakeUpEndCode::Yielded
        | WakeUpEndCode::WorkflowRunEnded
        | WakeUpEndCode::QuarantinedWorkflowRun
        | WakeUpEndCode::NewSegment
        | WakeUpEndCode::WorkerShutdownDrainBound
        | WakeUpEndCode::TimeLimitAloneInOwnCode
        | WakeUpEndCode::EndNotRecorded
        | WakeUpEndCode::NotHeldByWorker
        | WakeUpEndCode::LostInReusedChildProcess
        | WakeUpEndCode::TimeLimitOnSharedSeat
        | WakeUpEndCode::TimeLimitInDatabaseCall
        | WakeUpEndCode::KilledAsNeighbourOfStuckOccupant
        | WakeUpEndCode::SeatOccupantLeaseExpired
        | WakeUpEndCode::SeatDefect
        | WakeUpEndCode::DatabaseCallFailed
        | WakeUpEndCode::DatabaseStatementRefused
        | WakeUpEndCode::RecordUnreadable
        | WakeUpEndCode::ResultRefusedByValueCodec => false,
    }
}
