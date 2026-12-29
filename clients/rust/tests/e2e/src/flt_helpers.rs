//! Shared reads and checks of the fault scenarios. They add to `harness`, `invariants`, `helpers` and `mix` in a
//! module of their own.

use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, EndedBy, IsolatedProcesses, PerennialError,
    Reason, ReasonCode, RunRef, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses,
    StartCall, StartOutcome, StepError, TaskRunFacts, TaskRunOpenCode, TaskRunQueue, TaskRunRef,
    TaskRunState, Worker, WorkerEntry, WorkerId, WorkerStateCode, WorkflowPolicy,
};
use serde::Serialize;

use crate::harness::{POLL, producer, wait_until, when_range_open};
use crate::invariants;
use crate::ledger;
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, STEP_BOUND, WAKE_UP_CRASH_LIMIT,
};

/// From a worker kill to the end of a run whose lost work recovery ended: the death watch and the time that the
/// work after recovery needs on a loaded machine.
pub const RECOVERED_WORK_BOUND: Duration =
    Duration::from_secs(DEATH_WATCH_BOUND.as_secs() + STEP_BOUND.as_secs());

/// The silent span after which a peer declares a worker dead: the profile's four terms.
pub const DEATH_SPAN_OF_PROFILE: Duration = Duration::from_secs(
    SELF_STOP_AFTER.as_secs()
        + BEAT_INTERVAL.as_secs()
        + crate::liveness::CHILD_KILL_WAIT.as_secs()
        + LIVENESS_MARGIN.as_secs(),
);

/// The span between the declaration of the death of a worker and the end of its attempts: a worker that still runs has
/// it to learn of its death and to end its child processes.
pub const SETTLE_SPAN_OF_PROFILE: Duration =
    Duration::from_secs(BEAT_INTERVAL.as_secs() + crate::liveness::CHILD_KILL_WAIT.as_secs());

/// From the last beat of a worker to the end of its attempts at the earliest: the death span and the settle span.
pub const RECOVERY_SPAN_OF_PROFILE: Duration =
    Duration::from_secs(DEATH_SPAN_OF_PROFILE.as_secs() + SETTLE_SPAN_OF_PROFILE.as_secs());

/// From the SIGKILL of a worker to the end of its attempts: both spans and a few beat intervals.
pub const DEATH_WATCH_BOUND: Duration =
    Duration::from_secs(RECOVERY_SPAN_OF_PROFILE.as_secs() + 4 * BEAT_INTERVAL.as_secs());

/// The state of a worker and the time of its last beat, as `ops().health()` reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerBeat {
    pub state: WorkerStateCode,
    pub last_beat_at: DateTime<Utc>,
}

/// What `ops().health()` reads of `worker` now; a worker that it does not list fails.
pub async fn worker_beat(app: &Client, worker: &WorkerId) -> WorkerBeat {
    let report = match app.ops().health().await {
        Ok(report) => report,
        Err(reason) => panic!("health: {reason}"),
    };
    let found = report.workers.iter().find_map(|entry| match entry {
        WorkerEntry::Reported(facts) if &facts.id == worker => Some(WorkerBeat {
            state: facts.state,
            last_beat_at: facts.last_beat_at,
        }),
        WorkerEntry::WithoutSnapshot {
            id,
            state,
            last_beat_at,
            ..
        } if id == worker => Some(WorkerBeat {
            state: *state,
            last_beat_at: *last_beat_at,
        }),
        WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
    });
    match found {
        Some(beat) => beat,
        None => panic!(
            "ops().health() does not list worker {worker}: {:?}",
            report.workers
        ),
    }
}

/// The state of `worker` once it beat after `last_beat`, or once it is no longer LIVE.
pub async fn state_at_next_beat(
    app: &Client,
    worker: &WorkerId,
    last_beat: DateTime<Utc>,
) -> WorkerStateCode {
    let read = async || {
        let now = worker_beat(app, worker).await;
        let beat_or_ended = now.last_beat_at > last_beat || now.state != WorkerStateCode::Live;
        beat_or_ended.then_some(now.state)
    };
    wait_until(
        read,
        STEP_BOUND,
        &format!("a beat of worker {worker} after {last_beat}"),
    )
    .await
}

/// The status of `run` once it is open with `code`; a run that is not so when `bound` ends gives the status that it has
/// then, for the assertion of the caller.
pub async fn task_status_within<In, T, E>(
    app: &Client,
    run: &TaskRunRef<In, T, E>,
    code: TaskRunOpenCode,
    bound: Duration,
) -> TaskRunState
where
    TaskRunRef<In, T, E>: RunRef<Facts = TaskRunFacts>,
{
    let deadline = std::time::Instant::now() + bound;
    loop {
        let status = match app.state(run).await {
            Ok(state) => state.state,
            Err(reason) => panic!("state of a task run: {reason}"),
        };
        let is_reached = matches!(&status, TaskRunState::Open(open) if open.code == code);
        if is_reached || std::time::Instant::now() >= deadline {
            return status;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// A mixed worker of the scenario profile with `isolated` isolated processes and `seats` seats per shared child.
pub fn mixed_worker_seats(name: &str, isolated: u32, seats: u32) -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: seats,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new(name)
        .isolated(IsolatedProcesses::new(isolated))
        .shared_async(SharedAsyncProcesses::new(spec))
        .shared_thread(SharedThreadProcesses::new(spec))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

/// Start a workflow run, retrying the `IdRangeNotOpen` of a fresh database; gives its ref.
pub async fn start_run<S: StartCall>(app: &Client, make_call: impl Fn() -> S) -> S::Run {
    match when_range_open(async || app.start(make_call()).await).await {
        StartOutcome::Started(started) => started.run,
        other @ (StartOutcome::NotStarted(_) | StartOutcome::MaybeStarted(_)) => {
            panic!("start of a workflow run: {other:?}")
        }
    }
}

/// Whether an outcome is `NotCompleted` with the system failure `AttemptLostWithWorker`.
pub fn is_lost_with_worker<T, E, N: Reason>(outcome: &Result<T, StepError<E, N>>) -> bool {
    match outcome {
        Err(StepError::NotCompleted(not_completed)) => {
            Reason::code(&not_completed.reason) == ReasonCode::AttemptLostWithWorker
        }
        Ok(_) | Err(StepError::Failed(_)) => false,
    }
}

/// The largest number of intervals that hold one instant. An interval that ends at an instant frees it for one
/// that begins at that instant.
pub fn max_overlap(intervals: &[(DateTime<Utc>, DateTime<Utc>)]) -> usize {
    let mut points: Vec<(DateTime<Utc>, i32)> = Vec::new();
    for (begin, end) in intervals {
        points.push((*begin, 1));
        points.push((*end, -1));
    }
    points.sort();
    let mut held = 0_i32;
    let mut most = 0_i32;
    for (_, change) in points {
        held += change;
        most = most.max(held);
    }
    most as usize
}

/// The time from which an ended attempt ran to its end (it must have begun).
pub fn attempt_interval(attempt: &AttemptFacts) -> (DateTime<Utc>, DateTime<Utc>) {
    let began = match attempt.began_at() {
        Some(began) => began,
        None => panic!("attempt {} never began", attempt.number()),
    };
    match attempt {
        AttemptFacts::Ended(ended) => {
            let ended_at = invariants::attempt_end_time(&ended.end);
            (began, ended_at)
        }
        AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_) => {
            panic!("attempt {} is not ended: {attempt}", attempt.number())
        }
    }
}

/// crash_traceable: the task run has exactly one attempt; it ended `ATTEMPT_LOST_WITH_WORKER`, ended by recovery, on
/// the killed worker.
pub fn check_lost_once(facts: &[AttemptFacts], worker: &perennial::WorkerId, subject: &str) {
    assert_eq!(
        facts.len(),
        1,
        "{subject}: {} attempts, expected 1: {facts:?}",
        facts.len()
    );
    let attempt = &facts[0];
    match attempt {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::EndedByEngine { code, ended_by, .. } => {
                assert_eq!(
                    *code,
                    perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                    "{subject}: {attempt}"
                );
                assert_eq!(*ended_by, EndedBy::Recovery, "{subject}: {attempt}");
            }
            other => panic!("{subject}: {other:?}"),
        },
        AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_) => {
            panic!("{subject}: {attempt}")
        }
    }
    assert_eq!(
        attempt.worker(),
        worker,
        "{subject}: lost on {}, the killed worker is {worker}",
        attempt.worker()
    );
}

/// The task run waited on the queue `queue_name`.
pub fn check_queue_state(state: &TaskRunFacts, queue_name: &str, subject: &str) {
    match &state.queue {
        TaskRunQueue::OnQueue(on) => assert_eq!(on.name, queue_name, "{subject}: queue {on:?}"),
        TaskRunQueue::InlineStepRun | TaskRunQueue::DatabaseStepRun => {
            panic!("{subject}: queue {:?}, expected {queue_name}", state.queue)
        }
    }
}

/// Wait until `body` has started `count` times for `key`; gives those starts.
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

/// A fresh producer app of the same definitions reads the same outcome text of a run.
pub async fn check_fresh_read<W: perennial::RunRef>(
    definitions: perennial::Definitions,
    url: &str,
    run: &W,
    expected: &str,
) where
    W::Output: Serialize,
    W::StateCode: std::fmt::Debug,
    W::Error: PerennialError,
    W::EndReason: Reason,
{
    let fresh = match producer(definitions, url) {
        Ok(fresh) => fresh,
        Err(error) => panic!("the fresh producer: {error}"),
    };
    let read = invariants::read_text(&fresh, run).await;
    fresh.close().await;
    assert_eq!(read, expected, "{}: a fresh app read", run.id());
}

/// `("body", "key")` pair, used by the ledger checks of the scenarios.
pub fn body_key<Body: Into<String>, Key: Into<String>>(body: Body, key: Key) -> (String, String) {
    (body.into(), key.into())
}

/// Whether a database error is a connection outage: the server ended the session, refuses connections now, or the
/// connection is closed or reset. Any other error is a fault that the scenario must report, not wait out.
fn is_outage_error(error: &tokio_postgres::Error) -> bool {
    if error.is_closed() || is_lost_connection(error) {
        return true;
    }
    if let Some(code) = error.code() {
        let text = code.code();
        if text.starts_with("08") || matches!(text, "57P01" | "57P02" | "57P03" | "55000") {
            return true;
        }
    }
    let message = error.to_string();
    message.contains("Connection terminated")
        || message.contains("not queryable")
        || message.contains("timeout expired")
        || message.contains("connection closed")
}

/// The socket of the connection failed: the other side closed or reset it, or accepts no connection.
fn is_lost_connection(error: &tokio_postgres::Error) -> bool {
    use std::error::Error;
    use std::io::ErrorKind;

    let Some(socket_error) = error
        .source()
        .and_then(|cause| cause.downcast_ref::<std::io::Error>())
    else {
        return false;
    };
    matches!(
        socket_error.kind(),
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionRefused
            | ErrorKind::BrokenPipe
            | ErrorKind::UnexpectedEof
    )
}

/// Wait at a gate in a body that must live through a database outage: a read that fails on a lost or refused
/// connection is made again on a new connection. Any error that is not an outage is a defect and panics.
pub async fn wait_gate_through_outages(gate: &str) -> Option<ledger::GateTimedOut> {
    let deadline = std::time::Instant::now() + ledger::GATE_BOUND;
    let mut connection: Option<tokio_postgres::Client> = None;
    loop {
        if connection.is_none() {
            let url = match std::env::var(ledger::DATABASE_URL_VARIABLE) {
                Ok(url) if !url.is_empty() => url,
                other => panic!("DATABASE_URL: {other:?}"),
            };
            match tokio_postgres::connect(&url, tokio_postgres::NoTls).await {
                Ok((client, driver)) => {
                    let _driver = tokio::spawn(driver);
                    connection = Some(client);
                }
                Err(error) if is_outage_error(&error) => {}
                Err(error) => panic!(
                    "wait at gate {gate}: connect failed with a fault that is not an outage: {error}"
                ),
            }
        }
        if let Some(client) = &connection {
            match client
                .query_opt("SELECT 1 FROM e2e_gates WHERE gate = $1", &[&gate])
                .await
            {
                Ok(Some(_)) => return None,
                Ok(None) => {}
                Err(error) if is_outage_error(&error) => connection = None,
                Err(error) => panic!(
                    "wait at gate {gate}: read failed with a fault that is not an outage: {error}"
                ),
            }
        }
        if std::time::Instant::now() >= deadline {
            return Some(ledger::GateTimedOut {
                gate: gate.to_owned(),
            });
        }
        tokio::time::sleep(ledger::GATE_POLL).await;
    }
}

/// A control database beside the scenario database that refuses every connection of the subject database and ends
/// its backends, then accepts connections again. Dropping the value drops the control database.
pub struct DatabaseOutage {
    control: perennial_program_test_support::database::ScratchDatabase,
    subject: String,
    control_url: String,
}

impl DatabaseOutage {
    /// A control database beside the scenario database `subject_url`.
    pub async fn create(
        subject_url: &str,
    ) -> Result<DatabaseOutage, perennial_program_test_support::error::SupportError> {
        let subject = subject_url
            .rsplit('/')
            .next()
            .unwrap_or(subject_url)
            .split('?')
            .next()
            .unwrap_or(subject_url)
            .to_owned();
        let control =
            perennial_program_test_support::database::ScratchDatabase::create("flt03ctl").await?;
        let control_url = control.url().to_owned();
        Ok(DatabaseOutage {
            control,
            subject,
            control_url,
        })
    }

    async fn statement(&self, sql: &str) {
        let (client, driver) = tokio_postgres::connect(&self.control_url, tokio_postgres::NoTls)
            .await
            .expect("connect to the control database");
        let handle = tokio::spawn(driver);
        if let Err(error) = client.batch_execute(sql).await {
            panic!("control database statement {sql:?}: {error}");
        }
        drop(client);
        let _ended = handle.await;
    }

    /// Refuse new connections and end every backend of the subject database.
    pub async fn begin(&self) {
        let sql = format!(
            "ALTER DATABASE \"{}\" ALLOW_CONNECTIONS false",
            self.subject
        );
        self.statement(&sql).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let (client, driver) =
                tokio_postgres::connect(&self.control_url, tokio_postgres::NoTls)
                    .await
                    .expect("connect to the control database");
            let handle = tokio::spawn(driver);
            let _terminated = client
                .query(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                    &[&self.subject],
                )
                .await
                .expect("terminate the backends of the subject database");
            let row = client
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = $1",
                    &[&self.subject],
                )
                .await
                .expect("count the backends of the subject database");
            let remaining: i64 = row.get(0);
            drop(client);
            let _ended = handle.await;
            if remaining == 0 {
                return;
            }
            if std::time::Instant::now() >= deadline {
                panic!(
                    "outage: {remaining} backends of {} are still connected",
                    self.subject
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Accept connections again.
    pub async fn end(&self) {
        let sql = format!("ALTER DATABASE \"{}\" ALLOW_CONNECTIONS true", self.subject);
        self.statement(&sql).await;
    }

    /// The name of the subject database.
    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// The control database (kept so its lifetime is the outage's).
    pub fn control_name(&self) -> &str {
        self.control.name()
    }
}

/// Send a task run, retrying the `IdRangeNotOpen` of a fresh database; gives the outcome.
pub async fn send_task<In: perennial::Value, T: perennial::Value, E: PerennialError>(
    app: &Client,
    make_call: impl Fn() -> perennial::TaskCall<In, T, E>,
) -> perennial::SendOutcome<perennial::TaskRunRef<In, T, E>> {
    when_range_open(async || app.send(make_call()).await).await
}
