//! The driver of a generated case on the Rust test runtime: the time grid, the faults and the outside events.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use perennial::{
    Client, CommandOutcome, CrashPoint, KeyedSendOutcome, KeyedSignalOutcome, KeyedStartOutcome,
    NextItem, Once, Reason, RunRef, RunningSteps, SignalDelivery, SignalOutcome, StartOutcome,
    TestRuntime, VersionMoveOutcome, WorkerEntry, WorkerStateCode,
};
use serde_json::Value;

use crate::generated::case_model::{Case, Event, EventKind, Fault, RootStart, Run, canonical_run};
use crate::generated::logs::{SendRecord, with_logs};
use crate::generated::observe::{PaletteRef, RunHandle, index_runs, open_run_count};
use crate::generated::palette::PaletteOps;
use crate::generated::palette_types::{
    GEN_ASK, GEN_NOTE, GEN_TIGHT, KEYED_GEN_ASK, KEYED_GEN_NOTE, KEYED_GEN_TIGHT, PaletteNodeValue,
    RunIn,
};

pub const TIME_UNIT_SECONDS: u64 = 3600;
pub const SETTLE_STEP_SECONDS: u64 = 90;
pub const SETTLE_ZONE_SECONDS: u64 = 20 * 60;
pub const WINDOW_REAL_SECONDS_MAXIMUM: u64 = 5 * 60;
/// The outside events of a window are sent this long before its start (the reason is in the Python `bounds.py`).
pub const EVENT_HEADROOM_SECONDS: u64 = WINDOW_REAL_SECONDS_MAXIMUM;
pub const RUN_TO_IDLE_REAL_SECONDS_MAXIMUM: u64 = 30;
pub const IDLE_STEPS: usize = 5000;
pub const MAX_WINDOWS: i64 = 12;
pub const KEY_KEEP_LONG_UNITS: u64 = 13;

#[derive(Debug, Clone)]
pub struct FaultReport {
    pub step_index: i64,
    pub point: String,
    pub armed_at_step: Option<i64>,
    pub fired_at_step: Option<i64>,
    pub superseded: bool,
}

#[derive(Debug, Clone)]
pub struct EventReport {
    pub index: i64,
    pub window: i64,
    pub outcome: String,
    pub answer: String,
}

#[derive(Debug, Clone)]
pub struct WindowReport {
    pub window: i64,
    pub working_steps: i64,
    pub advances: i64,
}

pub struct Driven {
    pub started_how: String,
    pub send_started_how: Option<String>,
    pub steps: i64,
    pub windows: Vec<WindowReport>,
    pub faults: Vec<FaultReport>,
    pub events: Vec<EventReport>,
    pub ended_all: bool,
}

#[derive(Debug, Clone)]
pub enum DriveFailure {
    GridViolation {
        window: i64,
        cause: &'static str,
        detail: String,
    },
    EngineFailure {
        call: String,
        detail: String,
    },
}

impl DriveFailure {
    fn engine(call: &str, detail: impl Into<String>) -> DriveFailure {
        DriveFailure::EngineFailure {
            call: call.to_owned(),
            detail: detail.into(),
        }
    }

    pub fn json(&self) -> Value {
        match self {
            DriveFailure::GridViolation {
                window,
                cause,
                detail,
            } => serde_json::json!({
                "kind": "grid_violation",
                "window": window,
                "cause": cause,
                "detail": detail,
            }),
            DriveFailure::EngineFailure { call, detail } => serde_json::json!({
                "kind": "engine_failure",
                "call": call,
                "detail": detail,
            }),
        }
    }
}

struct Counter {
    faults: Vec<Fault>,
    steps: i64,
    pending: Vec<(usize, i64)>,
    armed: Option<usize>,
    reports: Vec<FaultReport>,
    baseline: BTreeSet<String>,
    /// The latest test time after a window start at which a step did work, over all windows so far.
    latest_work: Duration,
}

impl Counter {
    fn new(faults: &[Fault]) -> Counter {
        let mut pending: Vec<(usize, i64)> = faults
            .iter()
            .enumerate()
            .map(|(index, fault)| (index, fault.step_index))
            .collect();
        pending.sort_by_key(|item| item.1);
        let reports = faults
            .iter()
            .map(|fault| FaultReport {
                step_index: fault.step_index,
                point: fault.point.clone(),
                armed_at_step: None,
                fired_at_step: None,
                superseded: false,
            })
            .collect();
        Counter {
            faults: faults.to_vec(),
            steps: 0,
            pending,
            armed: None,
            reports,
            baseline: BTreeSet::new(),
            latest_work: Duration::ZERO,
        }
    }

    fn take_due(&mut self) -> Vec<usize> {
        let mut due = Vec::new();
        let step = self.steps;
        self.pending.retain(|(index, fault_step)| {
            if *fault_step == step {
                due.push(*index);
                false
            } else {
                true
            }
        });
        due
    }

    /// Whether a fault is due at one of the next `count` steps.
    fn fault_due_within(&self, count: u64) -> bool {
        let next = u64::try_from(self.steps).expect("steps are counted up from zero");
        self.pending.iter().any(|(_, fault_step)| {
            u64::try_from(*fault_step).is_ok_and(|step| step >= next && step - next < count)
        })
    }

    fn mark_armed(&mut self, index: usize, armed: bool, fired: bool, superseded: bool) {
        let report = &mut self.reports[index];
        if armed {
            report.armed_at_step = Some(self.steps);
        }
        if fired {
            report.fired_at_step = Some(self.steps);
        }
        if superseded {
            report.superseded = true;
        }
    }
}

fn crash_point_of(text: &str) -> CrashPoint {
    match text {
        "AFTER_SEND_COMMIT" => CrashPoint::AfterSendCommit,
        "AFTER_CLAIM_COMMIT" => CrashPoint::AfterClaimCommit,
        "AFTER_BEGIN_COMMIT" => CrashPoint::AfterBeginCommit,
        "CHILD_PROCESS_DIES_IN_BODY" => CrashPoint::ChildProcessDiesInBody,
        "BEFORE_END_COMMIT" => CrashPoint::BeforeEndCommit,
        "AFTER_END_COMMIT" => CrashPoint::AfterEndCommit,
        "AFTER_WAKE_UP_CLAIM_COMMIT" => CrashPoint::AfterWakeUpClaimCommit,
        "AFTER_WAKE_UP_BEGIN_COMMIT" => CrashPoint::AfterWakeUpBeginCommit,
        "CHILD_PROCESS_DIES_IN_WAKE_UP" => CrashPoint::ChildProcessDiesInWakeUp,
        "BEFORE_WAKE_UP_SLICE_COMMIT" => CrashPoint::BeforeWakeUpSliceCommit,
        "AFTER_WAKE_UP_SLICE_COMMIT" => CrashPoint::AfterWakeUpSliceCommit,
        "AFTER_FRONTIER_COMMIT" => CrashPoint::AfterFrontierCommit,
        "BEFORE_DATABASE_STEP_COMMIT" => CrashPoint::BeforeDatabaseStepCommit,
        "AFTER_QUARANTINE_COMMIT" => CrashPoint::AfterQuarantineCommit,
        "AFTER_RUN_END_BEFORE_NOTICE" => CrashPoint::AfterRunEndBeforeNotice,
        other => panic!("unknown crash point {other}"),
    }
}

async fn live_worker_ids(app: &Client) -> Result<BTreeSet<String>, DriveFailure> {
    let health = app
        .ops()
        .health()
        .await
        .map_err(|reason| DriveFailure::engine("ops.health", format!("{reason:?}")))?;
    Ok(health
        .workers
        .into_iter()
        .filter_map(|entry| match entry {
            WorkerEntry::Reported(facts) if facts.state == WorkerStateCode::Live => {
                Some(facts.id.to_string())
            }
            WorkerEntry::WithoutSnapshot {
                id,
                state: WorkerStateCode::Live,
                ..
            } => Some(id.to_string()),
            _ => None,
        })
        .collect())
}

async fn arm_due(runtime: &TestRuntime, counter: &mut Counter) -> Result<(), DriveFailure> {
    let due = counter.take_due();
    if due.is_empty() {
        return Ok(());
    }
    if let Some(previous) = counter.armed.take() {
        counter.mark_armed(previous, false, false, true);
    }
    let last = *due.last().expect("a due fault");
    for index in &due[..due.len() - 1] {
        counter.mark_armed(*index, true, false, true);
        counter.reports[*index].armed_at_step = Some(counter.steps);
    }
    let baseline = live_worker_ids(runtime.app()).await?;
    counter.baseline = baseline;
    let point = &counter.faults[last].point;
    runtime.crash_at(crash_point_of(point));
    counter.armed = Some(last);
    counter.mark_armed(last, true, false, false);
    Ok(())
}

async fn note_fired(runtime: &TestRuntime, counter: &mut Counter) -> Result<(), DriveFailure> {
    let Some(armed) = counter.armed else {
        return Ok(());
    };
    if counter.faults[armed].point == "CHILD_PROCESS_DIES_IN_BODY" {
        return Ok(());
    }
    let now = live_worker_ids(runtime.app()).await?;
    if now != counter.baseline {
        counter.mark_armed(armed, false, true, false);
        counter.armed = None;
        counter.baseline = now;
    }
    Ok(())
}

enum IdleResult {
    Worked(i64),
    Failure(DriveFailure),
    StepCap,
}

async fn run_to_idle(runtime: &TestRuntime, counter: &mut Counter) -> IdleResult {
    let mut worked = 0i64;
    for _ in 0..IDLE_STEPS {
        if let Err(failure) = arm_due(runtime, counter).await {
            return IdleResult::Failure(failure);
        }
        let stepped = match runtime.run_next().await {
            Ok(step) => step,
            Err(reason) => {
                return IdleResult::Failure(DriveFailure::engine(
                    "test_runtime.run_next",
                    format!("{reason:?}"),
                ));
            }
        };
        counter.steps += 1;
        if let Err(failure) = note_fired(runtime, counter).await {
            return IdleResult::Failure(failure);
        }
        match stepped {
            NextItem::NothingDue => return IdleResult::Worked(worked),
            NextItem::ItemRan => worked += 1,
        }
    }
    IdleResult::StepCap
}

/// How many settle steps the next advance of the clock takes: 1, or all that are left of the zone.
///
/// All that are left when nothing was due in a whole step past the latest work: a fast retry, a lease and a recovery are
/// due within one step, and a timer of whole units is due as late in its window as the work that made it. The steps
/// between still count as engine steps, so a fault keeps its step; when a fault is due at one of them, the driver takes
/// them one by one. The rule of `idle_settle_steps` in the Python driver.
fn idle_settle_steps(elapsed: Duration, worked: i64, counter: &Counter) -> u32 {
    let left = SETTLE_ZONE_SECONDS
        .saturating_sub(elapsed.as_secs())
        .div_ceil(SETTLE_STEP_SECONDS);
    if worked > 0
        || elapsed <= counter.latest_work
        || left <= 1
        || counter.fault_due_within(left - 1)
    {
        return 1;
    }
    u32::try_from(left).expect("the settle zone holds few steps")
}

async fn settle(
    runtime: &TestRuntime,
    counter: &mut Counter,
    window: i64,
    window_started: Instant,
) -> Result<WindowReport, DriveFailure> {
    let settle_step = Duration::from_secs(SETTLE_STEP_SECONDS);
    let settle_zone = Duration::from_secs(SETTLE_ZONE_SECONDS);
    let mut elapsed = Duration::ZERO;
    let mut working = 0i64;
    let mut advances = 0i64;
    let mut steps = 1u32;
    loop {
        let idle_started = Instant::now();
        let worked = run_to_idle(runtime, counter).await;
        let idle_real = idle_started.elapsed();
        if idle_real > Duration::from_secs(RUN_TO_IDLE_REAL_SECONDS_MAXIMUM) {
            return Err(DriveFailure::GridViolation {
                window,
                cause: "run_to_idle_too_slow",
                detail: format!(
                    "one run to idle took {:?} more than {:?} of real time",
                    idle_real - Duration::from_secs(RUN_TO_IDLE_REAL_SECONDS_MAXIMUM),
                    Duration::from_secs(RUN_TO_IDLE_REAL_SECONDS_MAXIMUM)
                ),
            });
        }
        let count = match worked {
            IdleResult::StepCap => {
                return Err(DriveFailure::GridViolation {
                    window,
                    cause: "step_cap",
                    detail: format!("{IDLE_STEPS} engine steps in one run to idle"),
                });
            }
            IdleResult::Failure(failure) => return Err(failure),
            IdleResult::Worked(count) => count,
        };
        working += count;
        if count > 0 && steps > 1 {
            return Err(DriveFailure::GridViolation {
                window,
                cause: "work_after_idle",
                detail: format!(
                    "work at {elapsed:?} after the window start, after an advance over {steps} steps"
                ),
            });
        }
        if count > 0 {
            counter.latest_work = counter.latest_work.max(elapsed);
        }
        if count > 0 && elapsed >= settle_zone + settle_step {
            return Err(DriveFailure::GridViolation {
                window,
                cause: "work_after_zone",
                detail: format!("work at {:?} after the window start", elapsed),
            });
        }
        if count == 0 && elapsed >= settle_zone {
            break;
        }
        steps = idle_settle_steps(elapsed, count, counter);
        if let Err(reason) = runtime.clock().advance(settle_step * steps).await {
            return Err(DriveFailure::engine("clock.advance", format!("{reason:?}")));
        }
        counter.steps += i64::from(steps - 1);
        elapsed += settle_step * steps;
        advances += i64::from(steps);
    }
    let real = window_started.elapsed();
    if real > Duration::from_secs(WINDOW_REAL_SECONDS_MAXIMUM) {
        return Err(DriveFailure::GridViolation {
            window,
            cause: "window_too_slow",
            detail: format!(
                "{real:?} of real time in one window: {:?} more than {:?}",
                real - Duration::from_secs(WINDOW_REAL_SECONDS_MAXIMUM),
                Duration::from_secs(WINDOW_REAL_SECONDS_MAXIMUM)
            ),
        });
    }
    Ok(WindowReport {
        window,
        working_steps: working,
        advances,
    })
}

async fn jump_to(
    runtime: &TestRuntime,
    target: DateTime<Utc>,
    window: i64,
) -> Result<(), DriveFailure> {
    let now = runtime
        .clock()
        .now()
        .await
        .map_err(|reason| DriveFailure::engine("clock.now", format!("{reason:?}")))?;
    let ahead = target - now;
    if ahead <= chrono::Duration::zero() {
        return Err(DriveFailure::GridViolation {
            window,
            cause: "clock_behind",
            detail: format!("the clock is {:?} past the start of the window", -ahead),
        });
    }
    let duration = ahead.to_std().unwrap_or(Duration::ZERO);
    runtime
        .clock()
        .advance(duration)
        .await
        .map_err(|reason| DriveFailure::engine("clock.advance", format!("{reason:?}")))?;
    Ok(())
}

fn root_key(case: &Case) -> Once {
    Once::keep(
        format!("gen-root-{}", case.seed),
        Duration::from_secs(TIME_UNIT_SECONDS * KEY_KEEP_LONG_UNITS),
    )
}

fn root_call(_ops: &PaletteOps, case: &Case) -> Result<RootCall, DriveFailure> {
    let input = RunIn {
        text: canonical_run(&case.program),
    };
    match &case.program {
        Run::Durable { version, .. } => Ok(RootCall::Durable {
            version: *version,
            input,
        }),
        Run::Graph { .. } => Ok(RootCall::Graph { input }),
    }
}

enum RootCall {
    Durable { version: u8, input: RunIn },
    Graph { input: RunIn },
}

async fn start_root(
    runtime: &TestRuntime,
    ops: &PaletteOps,
    case: &Case,
) -> Result<(String, String), DriveFailure> {
    if let RootStart::KeyedStart {
        lose_first_reply: true,
    } = case.root_start
    {
        runtime.lose_next_reply(perennial::CallName::Start);
    }
    let call = root_call(ops, case)?;
    let keyed = matches!(case.root_start, RootStart::KeyedStart { .. });
    match (call, keyed) {
        (RootCall::Durable { version, input }, true) => {
            let outcome = runtime
                .app()
                .start_keyed((ops.durable_call)(version, input), root_key(case))
                .await;
            keyed_start_answer(outcome)
        }
        (RootCall::Durable { version, input }, false) => {
            let outcome = runtime
                .app()
                .start((ops.durable_call)(version, input))
                .await;
            start_answer(outcome)
        }
        (RootCall::Graph { input }, true) => {
            let outcome = runtime
                .app()
                .start_keyed((ops.graph_call)(input), root_key(case))
                .await;
            keyed_start_answer(outcome)
        }
        (RootCall::Graph { input }, false) => {
            let outcome = runtime.app().start((ops.graph_call)(input)).await;
            start_answer(outcome)
        }
    }
}

fn start_answer<R: RunRef>(outcome: StartOutcome<R>) -> Result<(String, String), DriveFailure> {
    match outcome {
        StartOutcome::Started(started) => Ok((started.run.id().to_string(), "started".to_owned())),
        StartOutcome::MaybeStarted(maybe) => {
            Ok((maybe.run.id().to_string(), "maybe_started".to_owned()))
        }
        other => Err(DriveFailure::engine("app.start", format!("{other:?}"))),
    }
}

fn keyed_start_answer<R: RunRef>(
    outcome: KeyedStartOutcome<R>,
) -> Result<(String, String), DriveFailure> {
    match outcome {
        KeyedStartOutcome::Started(started) => {
            Ok((started.run.id().to_string(), "started".to_owned()))
        }
        KeyedStartOutcome::AlreadyStarted(already) => {
            Ok((already.run.id().to_string(), "replayed".to_owned()))
        }
        KeyedStartOutcome::MaybeKeyedStarted(maybe) => {
            Ok((maybe.run.id().to_string(), "maybe_started".to_owned()))
        }
        other => Err(DriveFailure::engine(
            "app.start_keyed",
            format!("{other:?}"),
        )),
    }
}

async fn start_root_send(
    runtime: &TestRuntime,
    ops: &PaletteOps,
    case: &Case,
) -> Result<Option<String>, DriveFailure> {
    let Some(root) = &case.root_send else {
        return Ok(None);
    };
    if root.lose_first_reply {
        runtime.lose_next_reply(perennial::CallName::Send);
    }
    let step_in = crate::generated::interpreter::work_input(&root.work, "queued");
    let call = (ops.task_call)(&root.work.palette_task, step_in)
        .unwrap_or_else(|| panic!("{} cannot be the root send", root.work.path));
    let key = match root.key.keep.as_str() {
        "forever" => Once::forever(root.key.text.clone()),
        _ => Once::keep(
            root.key.text.clone(),
            Duration::from_secs(TIME_UNIT_SECONDS * KEY_KEEP_LONG_UNITS),
        ),
    };
    let (run_id, answer) = match runtime.app().send_keyed(call, key).await {
        KeyedSendOutcome::Sent(sent) => (sent.run.id().to_string(), "sent"),
        KeyedSendOutcome::AlreadySent(already) => (already.run.id().to_string(), "replayed"),
        KeyedSendOutcome::MaybeKeyedSent(_) => return Ok(Some("maybe_started".to_owned())),
        other => {
            return Err(DriveFailure::engine("app.send_keyed", format!("{other:?}")));
        }
    };
    with_logs(|logs| {
        logs.sends.push(SendRecord {
            sender: "caller".to_owned(),
            work_path: root.work.path.clone(),
            task_name: root.work.palette_task.clone(),
            run_id,
        })
    });
    Ok(Some(answer.to_owned()))
}

fn delivery_word(delivery: SignalDelivery) -> &'static str {
    match delivery {
        SignalDelivery::Delivered => "delivered",
        SignalDelivery::Buffered => "buffered",
        SignalDelivery::Duplicate => "duplicate",
    }
}

async fn signal_word<W: perennial::WorkflowRef>(
    app: &Client,
    run: &W,
    signal: &str,
    payload: &str,
    match_key: &Option<String>,
    dedup_key: &Option<String>,
) -> Result<(String, String), DriveFailure> {
    let value = match signal {
        "GenNote" => PaletteNodeValue::GenNote {
            text: payload.to_owned(),
        },
        "GenTight" => PaletteNodeValue::GenTight {
            word: payload.to_owned(),
        },
        "GenAsk" => PaletteNodeValue::GenAsk {
            question: payload.to_owned(),
        },
        other => panic!("unknown signal {other}"),
    };
    let call = match (signal, match_key) {
        ("GenNote", None) => GEN_NOTE.with(value),
        ("GenNote", Some(key)) => KEYED_GEN_NOTE.with_match_key(value, key.clone()),
        ("GenTight", None) => GEN_TIGHT.with(value),
        ("GenTight", Some(key)) => KEYED_GEN_TIGHT.with_match_key(value, key.clone()),
        (_, None) => GEN_ASK.with(value),
        (_, Some(key)) => KEYED_GEN_ASK.with_match_key(value, key.clone()),
    };
    if let Some(key) = dedup_key {
        return match app.signal(run, call.dedup_key(key.clone())).await {
            KeyedSignalOutcome::Signaled(signaled) => signal_answer(Ok(signaled.delivery)),
            KeyedSignalOutcome::NotSignaled(reason) => signal_answer(Err(reason)),
            KeyedSignalOutcome::MaybeKeyedSignaled(_) => Err(DriveFailure::engine(
                "app.signal",
                "the signal answered MaybeKeyedSignaled",
            )),
        };
    }
    match app.signal(run, call).await {
        SignalOutcome::Signaled(signaled) => signal_answer(Ok(signaled.delivery)),
        SignalOutcome::NotSignaled(reason) => signal_answer(Err(reason)),
        SignalOutcome::MaybeSignaled(_) => Err(DriveFailure::engine(
            "app.signal",
            "the signal answered MaybeSignaled",
        )),
    }
}

/// The word of the model for a signal that was written, or was not, and the name of its outcome.
fn signal_answer(
    answer: Result<SignalDelivery, perennial::sets::SignalReason>,
) -> Result<(String, String), DriveFailure> {
    match answer {
        Ok(delivery) => Ok((delivery_word(delivery).to_owned(), "Signaled".to_owned())),
        Err(reason) => {
            let code = reason.code().text();
            let word = match code {
                "SIGNAL_BUFFER_FULL" => "buffer_full",
                "SIGNAL_DEDUP_KEY_CONFLICT" => "conflict",
                "RUN_ALREADY_ENDED" => "run_ended",
                "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING" => "run_ending",
                other => panic!("a signal answer with no delivery word: {other}"),
            };
            Ok((word.to_owned(), "NotSignaled".to_owned()))
        }
    }
}

async fn cancel_word(
    app: &Client,
    reference: &PaletteRef,
    running_steps: &str,
) -> Result<(String, String), DriveFailure> {
    let how = match running_steps {
        "LET_RUNNING_STEPS_FINISH" => RunningSteps::LetRunningStepsFinish,
        _ => RunningSteps::StopRunningSteps,
    };
    let outcome = match reference {
        PaletteRef::Durable(run) => app.cancel(run, how, "generated case").await,
        PaletteRef::Graph(run) => app.cancel(run, how, "generated case").await,
    };
    command_word(outcome)
}

fn command_word<N: Reason>(outcome: CommandOutcome<N>) -> Result<(String, String), DriveFailure> {
    match outcome {
        CommandOutcome::Applied { .. } => Ok(("applied".to_owned(), "Applied".to_owned())),
        CommandOutcome::AlreadyInTargetState => Ok((
            "already_in_target_state".to_owned(),
            "AlreadyInTargetState".to_owned(),
        )),
        CommandOutcome::NotApplied(reason) => Err2::not_applied(reason),
        CommandOutcome::MaybeApplied(_) => Err(DriveFailure::engine(
            "command",
            "the command answered MaybeApplied",
        )),
    }
}

struct Err2;
impl Err2 {
    fn not_applied<N: Reason>(reason: N) -> Result<(String, String), DriveFailure> {
        let code = reason.code().text();
        let word = match code {
            "RUN_ALREADY_ENDED" => "run_already_ended",
            "COMMAND_NOT_ALLOWED_IN_STATE" => "not_allowed_in_state",
            "VERSION_MOVE_CHANGES_RUN_LIMIT" => "version_move_changes_run_limit",
            "VERSION_MOVE_DROPS_BUFFERED_SIGNAL" => "version_move_drops_buffered_signal",
            other => panic!("a command answer with no word: {other}"),
        };
        Ok((word.to_owned(), "NotApplied".to_owned()))
    }
}

async fn pause_word(
    app: &Client,
    reference: &PaletteRef,
) -> Result<(String, String), DriveFailure> {
    let outcome = match reference {
        PaletteRef::Durable(run) => app.pause(run, "generated case").await,
        PaletteRef::Graph(run) => app.pause(run, "generated case").await,
    };
    command_word(outcome)
}

async fn resume_word(
    app: &Client,
    reference: &PaletteRef,
) -> Result<(String, String), DriveFailure> {
    let outcome = match reference {
        PaletteRef::Durable(run) => app.resume(run, "generated case").await,
        PaletteRef::Graph(run) => app.resume(run, "generated case").await,
    };
    command_word(outcome)
}

async fn move_word(
    app: &Client,
    reference: &PaletteRef,
    version: u8,
) -> Result<(String, String), DriveFailure> {
    let outcome = match reference {
        PaletteRef::Durable(run) => {
            app.move_to_version(run, u16::from(version), "generated case")
                .await
        }
        PaletteRef::Graph(_) => {
            return Err(DriveFailure::engine(
                "move_to_version",
                "a version move of a non-durable run",
            ));
        }
    };
    match outcome {
        VersionMoveOutcome::VersionMoveRecorded(_) => {
            Ok(("move_recorded".to_owned(), "VersionMoveRecorded".to_owned()))
        }
        VersionMoveOutcome::NotApplied(reason) => Err2::not_applied(reason),
        VersionMoveOutcome::MaybeApplied(_) => Err(DriveFailure::engine(
            "move_to_version",
            "the move answered MaybeApplied",
        )),
    }
}

pub async fn send_event(
    app: &Client,
    ops: &PaletteOps,
    index: usize,
    event: &Event,
) -> Result<EventReport, DriveFailure> {
    let indexed = index_runs(app, ops)
        .await
        .map_err(|failure| DriveFailure::engine(&failure.call, failure.detail))?;
    let kind = &event.kind;
    let target = indexed.get(kind.path());
    let Some(RunHandle {
        workflow_ref: Some(reference),
        ..
    }) = target
    else {
        return Ok(EventReport {
            index: i64::try_from(index).unwrap_or(0),
            window: event.window,
            outcome: "not_sent".to_owned(),
            answer: format!("no run at {}", kind.path()),
        });
    };
    let (outcome, answer) = match kind {
        EventKind::SendSignal {
            signal,
            payload,
            match_key,
            dedup_key,
            ..
        } => match reference {
            PaletteRef::Durable(run) => {
                signal_word(app, run, signal, payload, match_key, dedup_key).await?
            }
            PaletteRef::Graph(run) => {
                signal_word(app, run, signal, payload, match_key, dedup_key).await?
            }
        },
        EventKind::CancelRun { running_steps, .. } => {
            cancel_word(app, reference, running_steps).await?
        }
        EventKind::PauseRun { .. } => pause_word(app, reference).await?,
        EventKind::ResumeRun { .. } => resume_word(app, reference).await?,
        EventKind::MoveToVersion { version, .. } => move_word(app, reference, *version).await?,
        EventKind::RepeatStart { .. } => {
            return Err(DriveFailure::engine(
                "repeat_start",
                "a repeat of the root start is sent by repeat_start",
            ));
        }
    };
    Ok(EventReport {
        index: i64::try_from(index).unwrap_or(0),
        window: event.window,
        outcome,
        answer,
    })
}

pub async fn repeat_start_live(
    app: &Client,
    ops: &PaletteOps,
    case: &Case,
    index: usize,
    event: &Event,
) -> Result<EventReport, DriveFailure> {
    let EventKind::RepeatStart { same_input, .. } = &event.kind else {
        panic!("event {index} is not a repeat of the root start");
    };
    let given = canonical_run(&case.program);
    let text = if *same_input {
        given
    } else {
        format!("{given} ")
    };
    let input = RunIn { text };
    let key = root_key(case);
    let answer = match &case.program {
        Run::Durable { version, .. } => {
            let call = (ops.durable_call)(*version, input);
            let outcome = app.start_keyed(call, key).await;
            repeat_keyed_answer(outcome)
        }
        Run::Graph { .. } => {
            let call = (ops.graph_call)(input);
            let outcome = app.start_keyed(call, key).await;
            repeat_keyed_answer(outcome)
        }
    };
    Ok(EventReport {
        index: i64::try_from(index).unwrap_or(0),
        window: event.window,
        outcome: answer.0.to_owned(),
        answer: answer.1.to_owned(),
    })
}

fn repeat_keyed_answer<R: RunRef>(outcome: KeyedStartOutcome<R>) -> (&'static str, &'static str) {
    match outcome {
        KeyedStartOutcome::AlreadyStarted(_) => ("replayed", "AlreadyStarted"),
        KeyedStartOutcome::KeyConflict(_) => ("key_conflict", "KeyConflict"),
        KeyedStartOutcome::MaybeKeyedStarted(_) => ("maybe_started", "MaybeKeyedStarted"),
        KeyedStartOutcome::Started(_) => ("not_sent", "Started"),
        KeyedStartOutcome::NotStarted(_) => ("not_sent", "NotStarted"),
    }
}

pub async fn drive(
    case: &Case,
    ops: &PaletteOps,
    runtime: &TestRuntime,
) -> Result<Driven, DriveFailure> {
    let mut counter = Counter::new(&case.faults);
    let base = runtime
        .clock()
        .now()
        .await
        .map_err(|reason| DriveFailure::engine("clock.now", format!("{reason:?}")))?;
    arm_due(runtime, &mut counter).await?;
    let (root_id, started_how) = start_root(runtime, ops, case).await?;
    let send_started_how = start_root_send(runtime, ops, case).await?;
    let mut reports = Vec::new();
    let mut events = Vec::new();
    let last_event_window = case
        .events
        .iter()
        .map(|event| event.window)
        .max()
        .unwrap_or(0);
    let mut ended_all = false;
    for window in 0..MAX_WINDOWS {
        let window_started = Instant::now();
        let window_start = base
            + chrono::Duration::seconds(
                i64::try_from(TIME_UNIT_SECONDS * u64::try_from(window).unwrap_or(0)).unwrap_or(0),
            );
        let window_events: Vec<(usize, &Event)> = case
            .events
            .iter()
            .enumerate()
            .filter(|(_, event)| event.window == window)
            .collect();
        if window > 0 && !window_events.is_empty() {
            let event_time = window_start - Duration::from_secs(EVENT_HEADROOM_SECONDS);
            jump_to(runtime, event_time, window).await?;
        }
        for (index, event) in &window_events {
            let report = if matches!(event.kind, EventKind::RepeatStart { .. }) {
                repeat_start_live(runtime.app(), ops, case, *index, event).await?
            } else {
                send_event(runtime.app(), ops, *index, event).await?
            };
            events.push(report);
        }
        if window > 0 {
            jump_to(runtime, window_start, window).await?;
        }
        let settled = settle(runtime, &mut counter, window, window_started).await?;
        reports.push(settled);
        let open_runs = open_run_count(runtime.app())
            .await
            .map_err(|failure| DriveFailure::engine(&failure.call, failure.detail))?;
        ended_all = open_runs == 0;
        if ended_all && window >= last_event_window {
            break;
        }
    }
    let indexed = index_runs(runtime.app(), ops)
        .await
        .map_err(|failure| DriveFailure::engine(&failure.call, failure.detail))?;
    let _ = indexed
        .values()
        .find(|handle| {
            handle
                .workflow_ref
                .as_ref()
                .is_some_and(|reference| reference.id().to_string() == root_id)
        })
        .unwrap_or_else(|| panic!("the root run {root_id} is not in the observation index"));
    Ok(Driven {
        started_how,
        send_started_how,
        steps: counter.steps,
        windows: reports,
        faults: counter.reports,
        events,
        ended_all,
    })
}
