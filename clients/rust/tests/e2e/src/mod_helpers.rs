//! Shared helpers of the MOD scenarios (MOD-01 to MOD-06): the waits, the ledger reads and the worker profiles that
//! those scenarios share.

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::path::Path;
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptEnded, AttemptFacts, BuiltInCode, Client, Definitions, PageRequest,
    PerennialError, Reason, RunFilter, RunRef, SendOutcome, SharedProcessSpec, TaskCall, TaskRunId,
    TaskRunRef, TaskRunState, WaitAnswer, WakeUpEndCode, Worker, WorkerEntry, WorkerStateCode,
    WorkflowRef, WorkflowRunEvent,
};
use serde::Serialize;
use sysinfo::{Pid, ProcessStatus, ProcessesToUpdate, System};

use crate::harness::{WORKER_BOOT_BOUND, WorkerExit, WorkerProcess, producer, wait_until};
use crate::invariants::{self, StepAddress};
use crate::ledger::BodyStart;
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, SELF_STOP_AFTER, SHUTDOWN_WAIT_LIMIT, STEP_BOUND,
};

/// How long a child process death takes to show in the history of a run: the worker sees the death of its own child at
/// once; 60 s covers the retry delay and a loaded machine.
pub const DEATH_BOUND: Duration = Duration::from_secs(60);

/// How long a worker may take to write its first snapshot (children listed): twice the boot bound.
pub const SNAPSHOT_BOUND: Duration = Duration::from_secs(WORKER_BOOT_BOUND.as_secs() * 2);

/// The liveness settings of every scenario worker: short, so that a killed worker is declared dead soon.
pub fn scenario_liveness(worker: Worker) -> Worker {
    worker
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

/// The shared child process spec of a group with `count` processes, `seats` seats each, and `max_drain_time`.
pub fn shared_spec(count: u32, seats: u32, max_drain_time: Duration) -> SharedProcessSpec {
    SharedProcessSpec {
        count,
        seats_per_process: seats,
        max_drain_time,
    }
}

/// A wake-up end that is normal progress, not a fault or a loss.
pub fn is_clean_wake_up_end(code: WakeUpEndCode) -> bool {
    matches!(
        code,
        WakeUpEndCode::Suspended
            | WakeUpEndCode::ReArmed
            | WakeUpEndCode::Yielded
            | WakeUpEndCode::WorkflowRunEnded
    )
}

/// The starts of `body` for `key`, oldest first.
pub async fn starts_of(url: &str, body: &str, key: &str) -> Vec<BodyStart> {
    invariants::ledger_starts(url, Some(body))
        .await
        .into_iter()
        .filter(|start| start.key == key)
        .collect()
}

/// True while the process `pid` exists and is not a zombie.
pub fn process_alive(pid: u32) -> bool {
    let mut system = System::new().expect("the process table");
    let _updated = system.refresh_processes(ProcessesToUpdate::All, true);
    match system.process(Pid::from_u32(pid)) {
        Some(process) => process.status() != ProcessStatus::Zombie,
        None => false,
    }
}

/// Wait until the process `pid` is gone (not in the table, or a zombie no longer runs).
pub async fn wait_process_gone(pid: u32, what: &str) {
    let read = async || (!process_alive(pid)).then_some(());
    wait_until(read, STEP_BOUND, what).await;
}

/// The pids of the helper processes that bodies left a marker file for, oldest name first.
pub fn helper_pids(folder: &Path) -> Vec<u32> {
    let mut pids: Vec<u32> = std::fs::read_dir(folder)
        .expect("read the helper folder")
        .map(|entry| {
            let entry = entry.expect("read a helper folder entry");
            let name = entry.file_name().into_string().expect("a helper file name");
            name.parse::<u32>().expect("a helper pid file name")
        })
        .collect();
    pids.sort_unstable();
    pids
}

/// Send a task run, retrying the transient `IdRangeNotOpen` of a fresh database; gives its ref.
pub async fn send_task<In, T, E>(
    app: &Client,
    make_call: impl Fn() -> TaskCall<In, T, E>,
) -> TaskRunRef<In, T, E>
where
    In: perennial::Value,
    T: perennial::Value,
    E: PerennialError,
{
    match crate::flt_helpers::send_task(app, make_call).await {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send of a task run: {other:?}"),
    }
}

/// One attempt of the read of a task run, ended (every attempt of a run that a scenario reads after its end).
pub fn ended_attempt(attempt: &AttemptFacts, subject: &str) -> AttemptEnded {
    match attempt {
        AttemptFacts::Ended(ended) => ended.clone(),
        AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_) => {
            panic!("{subject}: an attempt is not ended: {attempt}")
        }
    }
}

/// The attempts of a task run, every one ended.
pub async fn attempts_of_run<In, T, E>(
    app: &Client,
    run: &TaskRunRef<In, T, E>,
) -> Vec<AttemptEnded> {
    let found = invariants::attempts(app, run).await;
    found
        .iter()
        .map(|attempt| ended_attempt(attempt, &run.id().to_string()))
        .collect()
}

/// The built-in code of an attempt that Perennial ended.
pub fn end_code(attempt: &AttemptEnded) -> BuiltInCode {
    match &attempt.end {
        AttemptEnd::EndedByEngine {
            code: perennial::AttemptEndCode::BuiltIn(code),
            ..
        } => *code,
        AttemptEnd::EndedByEngine {
            code: perennial::AttemptEndCode::DeadlinePassed(cause),
            ..
        } => {
            panic!("the attempt ended with the deadline cause {cause:?}, not with a built-in code")
        }
        other => panic!("the attempt ended with {other:?}, not by Perennial"),
    }
}

/// The task run that the node `node` of `run` made, once it made it.
pub async fn wait_node_run_id<W: WorkflowRef>(
    app: &Client,
    run: &W,
    node: &str,
    what: &str,
) -> TaskRunId {
    let made = wait_until(
        async || invariants::step_run_id(app, run, StepAddress::Node(node)).await,
        STEP_BOUND,
        what,
    )
    .await;
    invariants::task_id(made, what)
}

/// A run (task, durable function or graph) that must complete within `bound`; a run that stays open fails with its
/// state, and a run that ends another way fails with its reason.
pub async fn wait_completed<R>(app: &Client, run: &R, bound: Duration) -> R::Output
where
    R: RunRef,
    R::Error: PerennialError + Debug,
    R::EndReason: Reason,
{
    match app.wait(run, bound).await {
        Ok(WaitAnswer::Completed(value)) => value,
        Ok(WaitAnswer::StillOpen(open)) => panic!(
            "run {} did not end within {} s: still open in {:?}",
            run.id(),
            bound.as_secs(),
            open.state
        ),
        Err(failure) => panic!("run {} did not complete: {failure}", run.id()),
    }
}

/// A producer app of `definitions` used to read the outcomes again after a scenario ended.
pub fn fresh_producer(definitions: Definitions, url: &str) -> Client {
    match producer(definitions, url) {
        Ok(fresh) => fresh,
        Err(error) => panic!("the fresh producer: {error}"),
    }
}

/// outcome_everywhere, last surface: a fresh app reads the completed value of `run`.
pub async fn check_fresh_completed<R>(fresh: &Client, run: &R, expected: &R::Output, subject: &str)
where
    R: RunRef,
    R::Output: Serialize,
    R::StateCode: Debug,
    R::Error: PerennialError,
    R::EndReason: Reason,
{
    let expected_text = invariants::completed_text(expected);
    let read = invariants::read_text(fresh, run).await;
    assert_eq!(
        read, expected_text,
        "{subject}: a fresh app read {read}, expected {expected_text}"
    );
}

/// The wake-up end codes of a run's history, in order.
pub fn wake_up_codes_of(history: &[perennial::HistoryRow]) -> Vec<WakeUpEndCode> {
    history
        .iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { ended_how, .. } => Some(ended_how),
            _ => None,
        })
        .collect()
}

/// The wake-up end codes of a run's history, in order.
pub async fn wake_up_ends<W: WorkflowRef>(app: &Client, run: &W) -> Vec<WakeUpEndCode> {
    wake_up_codes_of(&invariants::history(app, run).await)
}

/// The seat kinds of the child processes that the snapshot of the worker `pid` lists, once it lists any.
pub async fn children_modes(app: &Client, pid: u32) -> BTreeSet<String> {
    let read = async || match app.ops().health().await {
        Ok(health) => {
            for entry in health.workers {
                if let WorkerEntry::Reported(facts) = entry
                    && facts.pid == pid
                    && !facts.child_processes.is_empty()
                {
                    return Some(
                        facts
                            .child_processes
                            .iter()
                            .map(|child| format!("{:?}", child.execution))
                            .collect(),
                    );
                }
            }
            None
        }
        Err(reason) => panic!("health: {reason}"),
    };
    wait_until(
        read,
        SNAPSHOT_BOUND,
        &format!("the snapshot of worker {pid} with its child processes"),
    )
    .await
}

/// Stop the worker with a drain (SIGTERM); it must exit with code 0.
pub fn drain_worker(worker: &mut WorkerProcess) {
    let name = worker.name().to_owned();
    match worker.terminate().expect("drain the worker") {
        WorkerExit::Code(0) => {}
        other => panic!(
            "{name} did not stop cleanly: {other:?}\n{}",
            worker.log_tail()
        ),
    }
}

/// Drain the worker and wait until no worker is live: the next topology starts alone.
pub async fn stop_worker(app: &Client, worker: &mut WorkerProcess) {
    let name = worker.name().to_owned();
    drain_worker(worker);
    let read = async || match app.ops().health().await {
        Ok(health) => {
            let live = health.workers.iter().any(|entry| match entry {
                WorkerEntry::Reported(facts) => facts.state == WorkerStateCode::Live,
                WorkerEntry::WithoutSnapshot { state, .. } => *state == WorkerStateCode::Live,
            });
            (!live).then_some(())
        }
        Err(reason) => panic!("health: {reason}"),
    };
    wait_until(read, WORKER_BOOT_BOUND, &format!("{name} no longer live")).await;
}

/// The task names of the task runs that are in `state` now.
pub async fn run_states(app: &Client, state: perennial::TaskRunOpenCode) -> Vec<String> {
    let found = app
        .ops()
        .list_runs(
            RunFilter::open_task_runs().states(&[state]),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await;
    match found {
        Ok(page) => {
            let mut names: Vec<String> = page
                .items
                .iter()
                .map(|item| item.name().to_owned())
                .collect();
            names.sort();
            names
        }
        Err(reason) => panic!("list the task runs in state {state:?}: {reason}"),
    }
}

/// The task run wait check: the task run is open in `WAITING` now.
pub fn task_waiting(state: &perennial::TaskRunFacts) -> bool {
    matches!(
        &state.state,
        TaskRunState::Open(open) if open.code == perennial::TaskRunOpenCode::Waiting
    )
}
