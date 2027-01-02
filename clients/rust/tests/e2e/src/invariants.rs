//! Reads of every page of a run, and the invariant checks of the catalog.
//!
//! Each check reads public surfaces (the app's reads) and the ledger, and panics naming the subject and the
//! difference: a failed check fails the scenario. Expected values come from the scenario's own specification, never
//! from the reads under test.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Debug;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use perennial::{
    AttemptEnd, AttemptFacts as AttemptRead, BuiltInCode, Client, EndedBy, EventAtPosition,
    FeedEvent, FeedPosition, FeedReadOutcome, FeedRegisterOutcome, FeedStart,
    FeedUnregisterOutcome, HistoryRow, Origin, PageRequest, PerennialError, Reason, ReasonCode,
    RunEndKind, RunFilter, RunId, RunRef, SignalDelivery, StepFacts, StepKind, StepRun,
    StepStateCode, TaskRunRef, WaitAnswer, WaitError, WakeUpEndCode, WorkerEntry, WorkerId,
    WorkerStateCode, WorkflowForm, WorkflowRef, WorkflowRunEndCause, WorkflowRunEvent,
    WorkflowRunState,
};
use serde::Serialize;

use crate::ledger;

/// The largest page of a read (the API bound `PageRequest::first` documents: 1 to 1,000); a scenario's runs have far
/// fewer events or steps.
pub const PAGE_SIZE: u32 = 1_000;

/// The most pages that one read follows: 100,000 items, far above any scenario; more is a defect of the read.
pub const PAGE_BOUND: usize = 100;

/// How long the feed read waits for the end event of a run whose end is already readable through `wait`: the end
/// event is written in the end transaction, so only a loaded machine can delay the read.
pub const FEED_END_BOUND: Duration = Duration::from_secs(30);

/// One read of the feed waits this long for events: the end event is already committed when this check runs.
pub const FEED_READ_WAIT: Duration = Duration::from_secs(1);

/// Engine tuning: health commits on worker beats (1 s), so the poll stays below one beat.
const WAKE_UP_POLL: Duration = Duration::from_millis(250);

/// How much unread feed a reader of a check may lag (the API minimum is one minute).
pub const FEED_READER_MAX_LAG: Duration = Duration::from_secs(300);

// --- Reads

/// Every event of a workflow run, in order.
pub async fn history<W: WorkflowRef>(app: &Client, run: &W) -> Vec<HistoryRow> {
    let mut rows = Vec::new();
    let mut page = PageRequest::first(PAGE_SIZE);
    for _ in 0..PAGE_BOUND {
        let found = match app.history(run, page.clone()).await {
            Ok(found) => found,
            Err(reason) => panic!("history of {}: {reason}", run.id()),
        };
        rows.extend(found.items);
        match found.next_page {
            None => return rows,
            Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
        }
    }
    panic!("history of {}: more than {PAGE_BOUND} pages", run.id())
}

/// Every step of a workflow run, in order (empty while a graph is not built).
pub async fn steps<W: WorkflowRef>(app: &Client, run: &W) -> Vec<StepFacts> {
    let mut facts = Vec::new();
    let mut page = PageRequest::first(PAGE_SIZE);
    for _ in 0..PAGE_BOUND {
        let found = match app.steps(run, page.clone()).await {
            Ok(found) => found,
            Err(reason) if reason.code() == ReasonCode::GraphNotBuiltYet => return Vec::new(),
            Err(reason) => panic!("steps of {}: {reason}", run.id()),
        };
        facts.extend(found.items);
        match found.next_page {
            None => return facts,
            Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
        }
    }
    panic!("steps of {}: more than {PAGE_BOUND} pages", run.id())
}

/// The attempts of a task run, in attempt order.
pub async fn attempts<In, T, E>(app: &Client, run: &TaskRunRef<In, T, E>) -> Vec<AttemptRead> {
    match app.attempts(run).await {
        Ok(found) => found,
        Err(reason) => panic!("attempts of {}: {reason}", run.id()),
    }
}

/// How a step read names a step: its number (a durable function) or its node id (a graph).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepAddress<'a> {
    Number(u32),
    Node(&'a str),
}

impl StepAddress<'_> {
    fn names(self, step: &StepFacts) -> bool {
        match self {
            StepAddress::Number(number) => step.number() == number,
            StepAddress::Node(node) => step.node() == Some(node),
        }
    }
}

/// The run that a step or a node made, or `None` while it has made none.
pub async fn step_run_id<W: WorkflowRef>(
    app: &Client,
    run: &W,
    step: StepAddress<'_>,
) -> Option<RunId> {
    for facts in steps(app, run).await {
        if !step.names(&facts) {
            continue;
        }
        return match facts {
            StepFacts::Open(open) => match open.run {
                perennial::OpenStepRun::StepHasRun(made) => Some(made.run_id),
                perennial::OpenStepRun::StepHasNoRun
                | perennial::OpenStepRun::StepRunNotMadeYet => None,
            },
            StepFacts::Ended(ended) => match ended.run {
                StepRun::StepHasRun(made) => Some(made.run_id),
                StepRun::StepHasNoRun => None,
            },
            StepFacts::Skipped(_) | StepFacts::KeptRunning(_) => None,
        };
    }
    None
}

/// The id of the workflow run that `run` names. A task run id here is a defect of the scenario.
pub fn workflow_id(run: RunId, subject: &str) -> perennial::WorkflowRunId {
    match run {
        RunId::Workflow(id) => id,
        RunId::Task(id) => {
            panic!("{subject}: expected a workflow run, the step made the task run {id}")
        }
    }
}

/// The id of the task run that `run` names. A workflow run id here is a defect of the scenario.
pub fn task_id(run: RunId, subject: &str) -> perennial::TaskRunId {
    match run {
        RunId::Task(id) => id,
        RunId::Workflow(id) => {
            panic!("{subject}: expected a task run, the step made the workflow run {id}")
        }
    }
}

/// The text of the event kind, for the message of a failed wait.
pub fn event_kind(event: &WorkflowRunEvent) -> &'static str {
    match event {
        WorkflowRunEvent::Started { .. } => "Started",
        WorkflowRunEvent::Ended { .. } => "Ended",
        WorkflowRunEvent::SignalAccepted { .. } => "SignalAccepted",
        WorkflowRunEvent::SignalConsumed { .. } => "SignalConsumed",
        WorkflowRunEvent::SignalNotConsumedAtEnd { .. } => "SignalNotConsumedAtEnd",
        WorkflowRunEvent::WakeUpEnded { .. } => "WakeUpEnded",
        WorkflowRunEvent::StateChanged { .. } => "StateChanged",
        WorkflowRunEvent::Quarantined { .. } => "Quarantined",
        WorkflowRunEvent::CommandApplied { .. } => "CommandApplied",
        WorkflowRunEvent::EndRequested { .. } => "EndRequested",
        WorkflowRunEvent::EndHookNotStarted { .. } => "EndHookNotStarted",
        WorkflowRunEvent::ChildStepKeptRunning { .. } => "ChildStepKeptRunning",
        WorkflowRunEvent::StepRecorded { .. } => "StepRecorded",
        WorkflowRunEvent::DuplicateInboxItemDropped { .. } => "DuplicateInboxItemDropped",
        WorkflowRunEvent::VersionMoved { .. } => "VersionMoved",
        WorkflowRunEvent::VersionMoveRefused { .. } => "VersionMoveRefused",
    }
}

// --- The text of an outcome

/// What `wait` answers for a run, as one text: the value (JSON), the declared error (code and JSON), or the end
/// reason (its flat code and its facts). Two reads that give the same text gave the same outcome.
pub fn wait_text<R: RunRef>(answer: &Waited<R>) -> String
where
    R::Output: Serialize,
    R::StateCode: Debug,
    R::Error: PerennialError,
    R::EndReason: Reason,
{
    match answer {
        Ok(WaitAnswer::Completed(value)) => completed_text(value),
        Ok(WaitAnswer::StillOpen(open)) => format!("STILL_OPEN {:?}", open.state),
        Err(WaitError::Failed(error)) => failed_text(error),
        Err(WaitError::NotCompleted(not_completed)) => {
            format!(
                "NOT_COMPLETED {} {:?}",
                not_completed.reason.code().text(),
                not_completed.reason
            )
        }
        Err(WaitError::NotRead(reason)) => format!("NOT_READ {reason:?}"),
    }
}

/// The text of a run that completed with `value`: the text that `wait_text` gives for it.
pub fn completed_text<T: Serialize>(value: &T) -> String {
    match serde_json::to_string(value) {
        Ok(json) => format!("COMPLETED {json}"),
        Err(cause) => panic!("the value of a completed run does not encode: {cause}"),
    }
}

/// The text of a run that failed with the declared error `error`: the text that `wait_text` gives for it.
pub fn failed_text<E: PerennialError>(error: &E) -> String {
    match serde_json::to_string(error) {
        Ok(json) => format!("FAILED {} {json}", error.code()),
        Err(cause) => panic!(
            "the declared error {} does not encode: {cause}",
            error.code()
        ),
    }
}

/// The wait of a run that has ended, read once (`max_wait` 0).
pub async fn wait_now<R: RunRef>(app: &Client, run: &R) -> Waited<R> {
    app.wait(run, Duration::ZERO).await
}

/// `wait_text` of the wait of `run` read once.
pub async fn read_text<R: RunRef>(app: &Client, run: &R) -> String
where
    R::Output: Serialize,
    R::StateCode: Debug,
    R::Error: PerennialError,
    R::EndReason: Reason,
{
    wait_text::<R>(&wait_now(app, run).await)
}

// --- Ledger invariants

/// The effects of a scenario by name: the keys that each effect holds.
pub type EffectSet = BTreeMap<String, BTreeSet<String>>;

/// The effect set that `entries` list: `("schema", &["t1:db", "t1:cache"])`. An effect with no key is not in the set.
pub fn effect_set(entries: &[(&str, &[&str])]) -> EffectSet {
    entries
        .iter()
        .filter(|(_, keys)| !keys.is_empty())
        .map(|(effect, keys)| {
            (
                (*effect).to_owned(),
                keys.iter().map(|key| (*key).to_owned()).collect(),
            )
        })
        .collect()
}

/// A body and the business key of one of its starts.
pub type BodyKey = (String, String);

/// `("reserve", "A")` as a [`BodyKey`].
pub fn body_key(body: &str, key: &str) -> BodyKey {
    (body.to_owned(), key.to_owned())
}

async fn ledger_effects(url: &str) -> Vec<ledger::Effect> {
    match ledger::effects(url).await {
        Ok(found) => found,
        Err(error) => panic!("read the effects of the ledger: {error}"),
    }
}

async fn ledger_repeats(url: &str) -> Vec<ledger::Repeat> {
    match ledger::repeats(url).await {
        Ok(found) => found,
        Err(error) => panic!("read the repeats of the ledger: {error}"),
    }
}

/// The starts of the ledger, oldest first; those of `body` when it is given.
pub async fn ledger_starts(url: &str, body: Option<&str>) -> Vec<ledger::BodyStart> {
    match ledger::body_starts(url, body).await {
        Ok(found) => found,
        Err(error) => panic!("read the body starts of the ledger: {error}"),
    }
}

fn applied_effects(effects: &[ledger::Effect]) -> EffectSet {
    let mut applied = EffectSet::new();
    for effect in effects {
        let _inserted = applied
            .entry(effect.effect.clone())
            .or_default()
            .insert(effect.key.clone());
    }
    applied
}

fn without_empty(expected: &EffectSet) -> EffectSet {
    expected
        .iter()
        .filter(|(_, keys)| !keys.is_empty())
        .map(|(effect, keys)| (effect.clone(), keys.clone()))
        .collect()
}

/// effects_once: the ledger holds exactly the expected effects, and no effect was applied a second time.
pub async fn check_effects_once(url: &str, expected: &EffectSet) {
    let applied = applied_effects(&ledger_effects(url).await);
    assert_eq!(
        applied,
        without_empty(expected),
        "effects: applied {applied:?}, expected {expected:?}"
    );
    let repeats = ledger_repeats(url).await;
    assert!(
        repeats.is_empty(),
        "effects applied a second time: {repeats:?}"
    );
}

fn start_counts(starts: &[ledger::BodyStart]) -> BTreeMap<BodyKey, usize> {
    let mut counted = BTreeMap::new();
    for start in starts {
        *counted
            .entry((start.body.clone(), start.key.clone()))
            .or_insert(0) += 1;
    }
    counted
}

/// The effect ledger refused exactly the stale writes named by `(effect, key, attempt)`, each with a fencing token
/// strictly below the fence that a later attempt took.
pub async fn check_refusals(url: &str, expected: &[(&str, &str, u32)]) -> Vec<ledger::Refusal> {
    let refusals = match ledger::refusals(url).await {
        Ok(found) => found,
        Err(error) => panic!("read the refusals of the ledger: {error}"),
    };
    let got: BTreeSet<(String, String, u32)> = refusals
        .iter()
        .map(|refusal| (refusal.effect.clone(), refusal.key.clone(), refusal.attempt))
        .collect();
    let wanted: BTreeSet<(String, String, u32)> = expected
        .iter()
        .map(|(effect, key, attempt)| ((*effect).to_owned(), (*key).to_owned(), *attempt))
        .collect();
    assert_eq!(got, wanted, "refused stale writes differ");
    let effects: BTreeMap<(String, String), ledger::Effect> = ledger_effects(url)
        .await
        .into_iter()
        .map(|effect| ((effect.effect.clone(), effect.key.clone()), effect))
        .collect();
    for refusal in &refusals {
        let applied = effects
            .get(&(refusal.effect.clone(), refusal.key.clone()))
            .unwrap_or_else(|| panic!("refusal without an applied effect: {refusal:?}"));
        assert!(
            refusal.fencing_token < applied.fencing_token,
            "{} {}: refused attempt {} with token {}, but the fence token is {}",
            refusal.effect,
            refusal.key,
            refusal.attempt,
            refusal.fencing_token,
            applied.fencing_token
        );
        assert!(
            refusal.attempt < applied.attempt,
            "{} {}: refused attempt {}, applied attempt {}",
            refusal.effect,
            refusal.key,
            refusal.attempt,
            applied.attempt
        );
    }
    refusals
}

/// The attempts of one step carry the same operation key across retries and wake-up replays.
pub async fn check_operation_key_stable(url: &str, body: &str, key: &str) -> String {
    let starts: Vec<ledger::BodyStart> = ledger_starts(url, Some(body))
        .await
        .into_iter()
        .filter(|start| start.key == key)
        .collect();
    assert!(!starts.is_empty(), "{body} {key}: no body starts");
    let keys: BTreeSet<String> = starts
        .iter()
        .map(|start| start.operation_key.clone())
        .collect();
    assert_eq!(
        keys.len(),
        1,
        "{body} {key}: operation keys differ across attempts: {keys:?}"
    );
    keys.into_iter().next().expect("one operation key")
}

/// The ended wake-ups of one run never overlap in time and name one generation each.
pub fn check_wake_ups_serial<W: WorkflowRef>(rows: &[HistoryRow], run: &W) -> Vec<u64> {
    let mut wake_ups: Vec<(
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
        u64,
    )> = rows
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded {
                began_at,
                ended_at,
                generation,
                ..
            } => Some((*began_at, *ended_at, *generation)),
            _ => None,
        })
        .collect();
    wake_ups.sort_by_key(|(began_at, _, _)| *began_at);
    for pair in wake_ups.windows(2) {
        let (previous_began, previous_ended, _) = pair[0];
        let (current_began, _, _) = pair[1];
        assert!(
            previous_began <= previous_ended,
            "{}: wake-up ended before it began",
            run.id()
        );
        assert!(
            current_began >= previous_ended,
            "{}: wake-up ended at {previous_ended}, next wake-up began at {current_began}",
            run.id()
        );
    }
    let generations: Vec<u64> = wake_ups
        .iter()
        .map(|(_, _, generation)| *generation)
        .collect();
    let distinct: BTreeSet<u64> = generations.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        generations.len(),
        "{}: wake-ups repeat a generation: {generations:?}",
        run.id()
    );
    generations
}

/// bodies_bounded: each body started exactly as often as the faults and the retry policies give.
pub async fn check_body_starts(url: &str, expected: &BTreeMap<BodyKey, usize>) {
    let counted = start_counts(&ledger_starts(url, None).await);
    assert_eq!(
        &counted, expected,
        "body starts: {counted:?}, expected {expected:?}"
    );
}

/// no_overlap, from the ledger: the fencing tokens of the starts of one key strictly grow, attempt by attempt, and
/// the body of a later attempt never started before the body of the attempt before it. Each of `attempts` is also
/// checked with [`check_attempt_sequence`] (the read's begin and end facts).
pub async fn check_tokens_grow(url: &str, body: &str, attempts: &[&[AttemptRead]]) {
    check_tokens_grow_with_keys(url, body, attempts, &BTreeMap::new()).await;
}

/// [`check_tokens_grow`], and for each `(body, key)` in `attempts_by_key` (keyed by the business key) the body
/// starts of that key are checked against its attempt facts: every start names an attempt, no later attempt began
/// before the attempt before ended, and a retry after a loss ran in another process.
pub async fn check_tokens_grow_with_keys(
    url: &str,
    body: &str,
    attempts: &[&[AttemptRead]],
    attempts_by_key: &BTreeMap<String, Vec<AttemptRead>>,
) {
    let mut by_key: BTreeMap<String, Vec<ledger::BodyStart>> = BTreeMap::new();
    for start in ledger_starts(url, Some(body)).await {
        by_key.entry(start.key.clone()).or_default().push(start);
    }
    for (key, starts) in &mut by_key {
        starts.sort_by_key(|start| start.attempt);
        let tokens: Vec<u64> = starts.iter().map(|start| start.fencing_token).collect();
        let distinct: BTreeSet<u64> = tokens.iter().copied().collect();
        assert!(
            tokens.iter().copied().eq(distinct.iter().copied()),
            "{body} {key}: fencing tokens {tokens:?} do not strictly grow"
        );
        let numbers: Vec<u32> = starts.iter().map(|start| start.attempt).collect();
        let distinct_numbers: BTreeSet<u32> = numbers.iter().copied().collect();
        assert!(
            numbers.iter().copied().eq(distinct_numbers.iter().copied()),
            "{body} {key}: body starts {numbers:?} repeat an attempt"
        );
        for pair in starts.windows(2) {
            let (earlier, later) = (&pair[0], &pair[1]);
            assert!(
                earlier.started_at <= later.started_at,
                "{body} {key}: attempt {} body started at {}, before attempt {} body at {}",
                later.attempt,
                later.started_at,
                earlier.attempt,
                earlier.started_at
            );
        }
    }
    for facts in attempts {
        check_attempt_sequence(facts, &format!("{body} attempts"));
    }
    for (key, facts) in attempts_by_key {
        check_attempt_sequence(facts, &format!("{body} {key} attempts"));
        if let Some(starts) = by_key.get(key) {
            check_attempt_starts(starts, facts, &format!("{body} {key}"));
        }
    }
}

/// The attempt end codes that a process loss ended; the process of such an attempt is gone when its end is written.
pub const LOSS_ATTEMPT_CODES: [BuiltInCode; 10] = [
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptCrashedItsChildProcess,
    BuiltInCode::AttemptPassedChildMemoryLimit,
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

/// The end codes that a living worker recorded: it saw the child process, the seat or the body end. The next wake-up
/// writes such a code as the end of a lost inline attempt (`lost_inline_end` in
/// core/durable/src/durable/inline_step.rs), so the end reads `Recovery` although the worker lived on. A seat
/// lease expires when the worker no longer renews it, so `AttemptLostSeatLeaseExpired` is not here.
pub const WORKER_LIVED_ON_CODES: [BuiltInCode; 12] = [
    BuiltInCode::AttemptCrashedItsChildProcess,
    BuiltInCode::AttemptPassedChildMemoryLimit,
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::AttemptLostSeatStartTimedOut,
    BuiltInCode::AttemptLostSeatStartFailed,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
    BuiltInCode::TaskBlockedEventLoop,
    BuiltInCode::TaskStuck,
    BuiltInCode::InlineStepStoppedByWakeUpTimeLimit,
];

/// Whether recovery wrote the end `end` and its code does not say that the worker of the attempt lived on.
fn lost_with_its_worker(end: &SpanEnd) -> bool {
    match end {
        SpanEnd::EndedByEngine {
            code,
            ended_by: EndedBy::Recovery,
        } => match code {
            perennial::AttemptEndCode::BuiltIn(built_in) => {
                !WORKER_LIVED_ON_CODES.contains(built_in)
            }
            perennial::AttemptEndCode::DeadlinePassed(_) => true,
        },
        SpanEnd::EndedByEngine {
            ended_by: EndedBy::Worker,
            ..
        }
        | SpanEnd::Completed
        | SpanEnd::Failed
        | SpanEnd::Cancelled
        | SpanEnd::ReleasedAtDrain
        | SpanEnd::Open => false,
    }
}

fn is_loss_attempt_code(code: &perennial::AttemptEndCode) -> bool {
    match code {
        perennial::AttemptEndCode::BuiltIn(built_in) => LOSS_ATTEMPT_CODES.contains(built_in),
        perennial::AttemptEndCode::DeadlinePassed(_) => false,
    }
}

/// no_overlap, from the ledger's starts and the attempt facts: every body start names an attempt of the task run; no
/// body of a later attempt began before the attempt before it ended; and when a loss ended an attempt (by recovery or
/// by its child process's death), the retry's body began in another process after that end.
pub fn check_attempt_starts(starts: &[ledger::BodyStart], facts: &[AttemptRead], subject: &str) {
    let mut ordered = starts.to_vec();
    ordered.sort_by_key(|start| start.attempt);
    let numbers: BTreeSet<u32> = facts.iter().map(AttemptRead::number).collect();
    for start in &ordered {
        assert!(
            numbers.contains(&start.attempt),
            "{subject}: body start attempt {} is not an attempt of the run: {facts:?}",
            start.attempt
        );
    }
    let by_attempt: BTreeMap<u32, &ledger::BodyStart> =
        ordered.iter().map(|start| (start.attempt, start)).collect();
    for pair in facts.windows(2) {
        let (previous, current) = (&pair[0], &pair[1]);
        let previous_number = previous.number();
        let current_number = current.number();
        if previous_number == current_number {
            continue;
        }
        let previous_end = match previous {
            AttemptRead::Ended(ended) => attempt_end_time(&ended.end),
            AttemptRead::ReleasedAtDrain(_) | AttemptRead::Open(_) => continue,
        };
        assert!(
            current.claimed_at() >= previous_end,
            "{subject}: attempt {current_number} was claimed at {}, before attempt {previous_number} ended at {previous_end}",
            current.claimed_at()
        );
        let (Some(previous_start), Some(current_start)) = (
            by_attempt.get(&previous_number),
            by_attempt.get(&current_number),
        ) else {
            continue;
        };
        assert!(
            current_start.started_at >= previous_end,
            "{subject}: attempt {current_number} body started at {}, before attempt {previous_number} ended at {previous_end}",
            current_start.started_at
        );
        let loss = matches!(
            previous,
            AttemptRead::Ended(ended)
                if matches!(&ended.end, AttemptEnd::EndedByEngine { code, ended_by, .. }
                    if is_loss_attempt_code(code)
                    && (*ended_by == EndedBy::Recovery || *ended_by == EndedBy::Worker))
        );
        if loss {
            assert_ne!(
                current_start.pid, previous_start.pid,
                "{subject}: attempt {current_number} body ran in process {}, the process of the lost attempt {previous_number} ({}) was not gone",
                current_start.pid, previous_start.pid
            );
        }
    }
}

// --- Run invariants

/// no_stuck_run: no task run is claimed or running, no task run waits for a workflow run, no workflow run is open or
/// quarantined in any open state, and no wake-up is open on a live worker.
async fn open_wake_up_count(app: &Client) -> u32 {
    let health = match app.ops().health().await {
        Ok(health) => health,
        Err(reason) => panic!("read the health of the workers: {reason}"),
    };
    health
        .workers
        .iter()
        .filter_map(|entry| match entry {
            WorkerEntry::Reported(facts) if facts.state == WorkerStateCode::Live => {
                Some(facts.wake_ups_running)
            }
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
        })
        .sum()
}

/// Every run of the workflow `definition`, each run once. The ended runs are read last: a run that ends between the lists is
/// in two of them, and its ended row counts.
pub async fn every_workflow_run<W: WorkflowRef>(
    app: &Client,
    definition: perennial::DefinitionRef<W>,
) -> Vec<perennial::RunSummary> {
    let mut rows = std::collections::BTreeMap::new();
    for filter in [
        RunFilter::from(RunFilter::open_workflow_runs().definition(definition)),
        RunFilter::quarantined_workflow_runs()
            .definition(definition)
            .into(),
        RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
            .definition(definition)
            .into(),
    ] {
        let page = match app
            .ops()
            .list_runs(filter, PageRequest::first(PAGE_SIZE))
            .await
        {
            Ok(page) => page,
            Err(reason) => panic!("list the runs of one workflow: {reason}"),
        };
        assert!(
            page.next_page.is_none(),
            "the runs of one workflow fit one page"
        );
        rows.extend(
            page.items
                .into_iter()
                .map(|row| (row.run_id().to_string(), row)),
        );
    }
    rows.into_values().collect()
}

pub async fn check_no_stuck_run(app: &Client) {
    async fn every_page(
        app: &Client,
        filter: impl Into<RunFilter>,
        subject: &str,
    ) -> Vec<perennial::RunSummary> {
        let filter = filter.into();
        let mut items = Vec::new();
        let mut page = PageRequest::first(PAGE_SIZE);
        for _ in 0..PAGE_BOUND {
            let found = match app.ops().list_runs(filter.clone(), page).await {
                Ok(found) => found,
                Err(reason) => panic!("list {subject}: {reason}"),
            };
            items.extend(found.items);
            match found.next_page {
                None => return items,
                Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
            }
        }
        panic!("list {subject}: more than {PAGE_BOUND} pages")
    }
    let live = every_page(
        app,
        RunFilter::open_task_runs().states(&[
            perennial::TaskRunOpenCode::Claimed,
            perennial::TaskRunOpenCode::Running,
            perennial::TaskRunOpenCode::Cancelling,
        ]),
        "the live task runs",
    )
    .await;
    assert!(
        live.is_empty(),
        "task runs still claimed or running: {live:?}"
    );
    for (kind, filter) in [
        ("open", RunFilter::from(RunFilter::open_workflow_runs())),
        ("quarantined", RunFilter::quarantined_workflow_runs().into()),
    ] {
        let found = every_page(app, filter, &format!("the {kind} workflow runs")).await;
        assert!(found.is_empty(), "workflow runs still {kind}: {found:?}");
    }
    for task_code in [
        perennial::TaskRunOpenCode::Waiting,
        perennial::TaskRunOpenCode::WaitsForWorkflowRun,
    ] {
        let waiting = every_page(
            app,
            RunFilter::open_task_runs().states(&[task_code]),
            &format!("the task runs in state {task_code:?}"),
        )
        .await;
        assert!(
            waiting.is_empty(),
            "task runs still {task_code:?}: {waiting:?}"
        );
    }
    let deadline = Instant::now() + FEED_END_BOUND;
    let mut running_wake_ups = open_wake_up_count(app).await;
    while running_wake_ups > 0 && Instant::now() < deadline {
        tokio::time::sleep(WAKE_UP_POLL).await;
        running_wake_ups = open_wake_up_count(app).await;
    }
    assert_eq!(
        running_wake_ups, 0,
        "{running_wake_ups} wake-ups still open on live workers"
    );
}

/// How one accepted signal resolves: consumed by a wait, or left in the buffer at the end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalResolution {
    Consumed,
    NotConsumedAtEnd,
}

/// signals_once: the accepted signals of a run, in order, each with its delivery and its expected resolution,
/// resolved exactly once after its acceptance, in event order and per signal name.
pub async fn check_signals_once<W: WorkflowRef>(
    app: &Client,
    run: &W,
    expected: &[(SignalDelivery, SignalResolution)],
) {
    let rows = history(app, run).await;
    let accepted_events: Vec<(String, SignalDelivery)> = rows
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::SignalAccepted {
                signal, delivery, ..
            } => Some((signal.clone(), *delivery)),
            _ => None,
        })
        .collect();
    let accepted: Vec<SignalDelivery> = accepted_events
        .iter()
        .map(|(_, delivery)| *delivery)
        .collect();
    let expected_deliveries: Vec<SignalDelivery> =
        expected.iter().map(|(delivery, _)| *delivery).collect();
    assert_eq!(
        accepted,
        expected_deliveries,
        "{}: accepted {accepted:?}, expected {expected_deliveries:?}",
        run.id()
    );
    let mut expected_consumed: BTreeMap<String, usize> = BTreeMap::new();
    let mut expected_left: BTreeMap<String, usize> = BTreeMap::new();
    for ((signal, _), (_, resolution)) in accepted_events.iter().zip(expected) {
        match resolution {
            SignalResolution::Consumed => {
                *expected_consumed.entry(signal.clone()).or_insert(0) += 1;
            }
            SignalResolution::NotConsumedAtEnd => {
                *expected_left.entry(signal.clone()).or_insert(0) += 1;
            }
        }
    }
    let mut accepted_by_name: BTreeMap<String, usize> = BTreeMap::new();
    let mut consumed_by_name: BTreeMap<String, usize> = BTreeMap::new();
    let mut left_by_name: BTreeMap<String, usize> = BTreeMap::new();
    let mut consumed_steps = Vec::new();
    for row in &rows {
        match &row.event {
            WorkflowRunEvent::SignalAccepted { signal, .. } => {
                *accepted_by_name.entry(signal.clone()).or_insert(0) += 1
            }
            WorkflowRunEvent::SignalConsumed { signal, step, .. } => {
                consumed_steps.push(*step);
                resolve_signal(
                    run,
                    &accepted_by_name,
                    &consumed_by_name,
                    &left_by_name,
                    signal,
                    &row.event,
                );
                *consumed_by_name.entry(signal.clone()).or_insert(0) += 1;
            }
            WorkflowRunEvent::SignalNotConsumedAtEnd { signal, .. } => {
                resolve_signal(
                    run,
                    &accepted_by_name,
                    &consumed_by_name,
                    &left_by_name,
                    signal,
                    &row.event,
                );
                *left_by_name.entry(signal.clone()).or_insert(0) += 1;
            }
            WorkflowRunEvent::Started { .. }
            | WorkflowRunEvent::Ended { .. }
            | WorkflowRunEvent::WakeUpEnded { .. }
            | WorkflowRunEvent::StateChanged { .. }
            | WorkflowRunEvent::Quarantined { .. }
            | WorkflowRunEvent::CommandApplied { .. }
            | WorkflowRunEvent::EndRequested { .. }
            | WorkflowRunEvent::EndHookNotStarted { .. }
            | WorkflowRunEvent::ChildStepKeptRunning { .. }
            | WorkflowRunEvent::StepRecorded { .. }
            | WorkflowRunEvent::DuplicateInboxItemDropped { .. }
            | WorkflowRunEvent::VersionMoved { .. }
            | WorkflowRunEvent::VersionMoveRefused { .. } => {}
        }
    }
    assert_eq!(
        consumed_by_name,
        expected_consumed,
        "{}: consumed {consumed_by_name:?}, expected {expected_consumed:?}",
        run.id()
    );
    assert_eq!(
        left_by_name,
        expected_left,
        "{}: left at end {left_by_name:?}, expected {expected_left:?}",
        run.id()
    );
    for (name, count) in &accepted_by_name {
        let resolved = consumed_by_name.get(name).copied().unwrap_or(0)
            + left_by_name.get(name).copied().unwrap_or(0);
        assert_eq!(
            resolved,
            *count,
            "{}: {count} accepted {name:?} signals, {resolved} resolved",
            run.id()
        );
    }
    let distinct: BTreeSet<u32> = consumed_steps.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        consumed_steps.len(),
        "{}: one step consumed two signals: {consumed_steps:?}",
        run.id()
    );
}

fn resolve_signal<W: WorkflowRef>(
    run: &W,
    accepted: &BTreeMap<String, usize>,
    consumed: &BTreeMap<String, usize>,
    left: &BTreeMap<String, usize>,
    signal: &str,
    event: &WorkflowRunEvent,
) {
    let accepted_so_far = accepted.get(signal).copied().unwrap_or(0);
    let consumed_so_far = consumed.get(signal).copied().unwrap_or(0);
    let left_so_far = left.get(signal).copied().unwrap_or(0);
    assert!(
        accepted_so_far > consumed_so_far + left_so_far,
        "{}: {} for signal {signal:?} has no earlier accepted signal: {event:?}",
        run.id(),
        event_kind(event)
    );
}

/// The end of a workflow run as an end event states it.
#[derive(Debug, Clone)]
pub struct EndFacts {
    pub end: RunEndKind,
    pub cause: Option<WorkflowRunEndCause>,
}

impl EndFacts {
    /// The cause as text: the cause type has no equality, and its debug text states every field.
    fn cause_text(&self) -> String {
        format!("{:?}", self.cause)
    }
}

/// The one end event of the history of `run`, with its time.
pub async fn end_event<W: WorkflowRef>(app: &Client, run: &W) -> (DateTime<Utc>, EndFacts) {
    let mut ends: Vec<(DateTime<Utc>, EndFacts)> = history(app, run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::Ended { end, cause, .. } => Some((row.at, EndFacts { end, cause })),
            _ => None,
        })
        .collect();
    assert_eq!(ends.len(), 1, "{}: {} end events", run.id(), ends.len());
    ends.remove(0)
}

fn feed_ends_of(
    events: &[EventAtPosition<FeedEvent>],
    run: &perennial::WorkflowRunId,
) -> Vec<EndFacts> {
    events
        .iter()
        .filter_map(|item| match &item.event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
                run_id: ended,
                end,
                cause,
            }) if ended == run => Some(EndFacts {
                end: *end,
                cause: cause.clone(),
            }),
            _ => None,
        })
        .collect()
}

async fn read_feed_end(
    app: &Client,
    reader: &str,
    mut position: FeedPosition,
    run: &perennial::WorkflowRunId,
) -> Result<EndFacts, String> {
    let deadline = Instant::now() + FEED_END_BOUND;
    let mut found: Option<EndFacts> = None;
    loop {
        match app
            .feed()
            .acknowledge_and_read(reader, &position, FEED_READ_WAIT)
            .await
        {
            FeedReadOutcome::FeedWindow {
                events,
                last_position,
            } => {
                position = last_position;
                let mut ends = feed_ends_of(&events, run);
                if ends.len() > 1 || (found.is_some() && !ends.is_empty()) {
                    return Err(format!(
                        "{run}: more than one end event in the feed: {found:?}, {ends:?}"
                    ));
                }
                if let Some(end) = ends.pop() {
                    found = Some(end);
                }
            }
            FeedReadOutcome::FeedEmpty {
                position: last_position,
            } => {
                position = last_position;
                if let Some(end) = found {
                    return Ok(end);
                }
            }
            other @ (FeedReadOutcome::NotRead(_) | FeedReadOutcome::MaybeAcknowledged(_)) => {
                return Err(format!("{run}: feed read failed: {other:?}"));
            }
        }
        if Instant::now() >= deadline {
            if let Some(end) = found {
                return Ok(end);
            }
            return Err(format!(
                "{run}: no end event in the feed within {} s",
                FEED_END_BOUND.as_secs()
            ));
        }
    }
}

/// The one end event of `run` in the sequenced feed; read by a fresh reader from the oldest event. Fails if the feed
/// does not hold the end event within [`FEED_END_BOUND`].
pub async fn feed_end_event<W: WorkflowRef>(app: &Client, run: &W) -> EndFacts {
    let reader = format!("e2e-feed-{}", uuid::Uuid::new_v4().simple());
    let position = match app
        .feed()
        .register(&reader, FeedStart::Oldest, FEED_READER_MAX_LAG)
        .await
    {
        FeedRegisterOutcome::ReaderRegistered { position }
        | FeedRegisterOutcome::ReaderAlreadyRegistered { position } => position,
        other @ (FeedRegisterOutcome::ReaderNotRegistered(_)
        | FeedRegisterOutcome::MaybeReaderRegistered(_)) => {
            panic!(
                "{}: feed reader {reader} not registered: {other:?}",
                run.id()
            )
        }
    };
    let read = read_feed_end(app, &reader, position, run.id()).await;
    match app.feed().unregister(&reader).await {
        FeedUnregisterOutcome::ReaderRemoved | FeedUnregisterOutcome::ReaderAlreadyAbsent => {}
        other @ (FeedUnregisterOutcome::ReaderNotRemoved(_)
        | FeedUnregisterOutcome::MaybeReaderRemoved(_)) => {
            panic!("{}: feed reader {reader} not removed: {other:?}", run.id())
        }
    }
    match read {
        Ok(end) => end,
        Err(message) => panic!("{message}"),
    }
}

async fn check_feed_end<W: WorkflowRef>(app: &Client, run: &W, history_end: &EndFacts) {
    let feed_end = feed_end_event(app, run).await;
    assert_eq!(
        feed_end.end,
        history_end.end,
        "{}: feed end {:?}, history end {:?}",
        run.id(),
        feed_end.end,
        history_end.end
    );
    assert_eq!(
        feed_end.cause_text(),
        history_end.cause_text(),
        "{}: feed end cause {}, history end cause {}",
        run.id(),
        feed_end.cause_text(),
        history_end.cause_text()
    );
}

pub fn is_graph_step_end(state: StepStateCode) -> bool {
    match state {
        StepStateCode::Succeeded
        | StepStateCode::Failed
        | StepStateCode::Skipped
        | StepStateCode::Cancelled
        | StepStateCode::KeptRunning => true,
        StepStateCode::Pending | StepStateCode::Ready | StepStateCode::Started => false,
    }
}

/// The time at which an ended attempt ended (every end variant carries it).
pub fn attempt_end_time(end: &AttemptEnd) -> DateTime<Utc> {
    match end {
        AttemptEnd::Completed { ended_at }
        | AttemptEnd::Failed { ended_at, .. }
        | AttemptEnd::EndedByEngine { ended_at, .. }
        | AttemptEnd::Cancelled { ended_at, .. } => *ended_at,
    }
}

/// The time at which an attempt ended or was released at a drain. An open attempt has no such time.
fn attempt_over_at(attempt: &AttemptRead) -> Option<DateTime<Utc>> {
    match attempt {
        AttemptRead::Ended(ended) => Some(attempt_end_time(&ended.end)),
        AttemptRead::ReleasedAtDrain(released) => Some(released.released_at),
        AttemptRead::Open(_) => None,
    }
}

/// The form of a workflow run, read from its state.
pub async fn form_of<W: WorkflowRef>(app: &Client, run: &W) -> WorkflowForm {
    match app.state(run).await {
        Ok(state) => state.form,
        Err(reason) => panic!("state of {}: {reason}", run.id()),
    }
}

/// graph_ends_after_nodes (promise G4): a graph run ends only after every node is terminal. The run end event time is
/// at or after each node's step end in the history and each node task run's last attempt end. No node attempt begins
/// after the run end.
pub async fn check_graph_end_order<W: WorkflowRef>(app: &Client, run: &W) {
    let rows = history(app, run).await;
    let ends: Vec<DateTime<Utc>> = rows
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::Ended { run_id: ended, .. } if ended == run.id() => Some(row.at),
            _ => None,
        })
        .collect();
    assert_eq!(ends.len(), 1, "{}: {} end events", run.id(), ends.len());
    let end_at = ends[0];
    for step in steps(app, run).await {
        let subject = format!("{} node {} ({:?})", run.id(), step.number(), step.node());
        let terminal_times: Vec<DateTime<Utc>> = rows
            .iter()
            .filter_map(|row| match &row.event {
                WorkflowRunEvent::StepRecorded {
                    run_id: recorded,
                    step: number,
                    state,
                    ..
                } if recorded == run.id()
                    && *number == step.number()
                    && is_graph_step_end(*state) =>
                {
                    Some(row.at)
                }
                _ => None,
            })
            .collect();
        if let Some(latest) = terminal_times.iter().max() {
            assert!(
                *latest <= end_at,
                "{subject} step ended at {latest}, after the run end at {end_at}"
            );
        }
        match &step {
            StepFacts::Open(_) => panic!("{subject} is open at the run end: {step}"),
            StepFacts::KeptRunning(released) => {
                assert!(
                    released.parent_ended_at <= end_at,
                    "{subject} released at {}, after the run end at {end_at}",
                    released.parent_ended_at
                );
            }
            StepFacts::Ended(ended) => match ended.kind {
                StepKind::Task => {
                    if let StepRun::StepHasRun(made) = &ended.run {
                        let task = TaskRunRef::of_id(task_id(made.run_id.clone(), &subject));
                        check_node_attempts(app, &task, &subject, end_at).await;
                    }
                }
                _ => assert!(
                    !terminal_times.is_empty(),
                    "{subject}: no step end event in the history for ended step {step}"
                ),
            },
            StepFacts::Skipped(skipped) => {
                if skipped.kind != StepKind::Task {
                    assert!(
                        !terminal_times.is_empty(),
                        "{subject}: no skipped step event in the history for step {step}"
                    );
                }
            }
        }
    }
}

async fn check_node_attempts<In, T, E>(
    app: &Client,
    task: &TaskRunRef<In, T, E>,
    subject: &str,
    end_at: DateTime<Utc>,
) {
    let facts = attempts(app, task).await;
    for attempt in &facts {
        if let Some(began) = attempt.began_at() {
            assert!(
                began <= end_at,
                "{subject} attempt {} began at {began}, after the run end at {end_at}",
                attempt.number()
            );
        }
    }
    if let Some(last) = facts.last() {
        match last {
            AttemptRead::Ended(ended) => {
                let ended_at = attempt_end_time(&ended.end);
                assert!(
                    ended_at <= end_at,
                    "{subject}: last attempt ended at {ended_at}, after the run end at {end_at}"
                );
            }
            AttemptRead::Open(_) | AttemptRead::ReleasedAtDrain(_) => {
                panic!("{subject}: last attempt is not ended at the run end: {last}")
            }
        }
    }
}

/// outcome_everywhere, for one workflow run: `wait`, `state`, the history end event and the feed end event agree with
/// the expected outcome text (see [`wait_text`]). A graph run also checks its end order against its nodes.
fn camel_to_snake(text: &str) -> String {
    let mut out = String::new();
    let mut previous_lower = false;
    for character in text.chars() {
        if character.is_uppercase() && previous_lower {
            out.push('_');
        }
        previous_lower = character.is_lowercase() || character.is_ascii_digit();
        out.push(character.to_ascii_uppercase());
    }
    out
}

/// The text of the code that an end cause names, for a comparison with the reason code of `wait`.
fn workflow_end_cause_code(cause: &Option<WorkflowRunEndCause>) -> Option<String> {
    match cause {
        None => None,
        Some(WorkflowRunEndCause::DeclaredError(declared)) => Some(declared.code.clone()),
        Some(WorkflowRunEndCause::BuiltIn(code)) => Some(camel_to_snake(&format!("{code:?}"))),
        Some(WorkflowRunEndCause::Failure(cause)) => Some(camel_to_snake(&format!("{cause:?}"))),
        Some(WorkflowRunEndCause::Cancel(cause)) => Some(camel_to_snake(&format!("{cause:?}"))),
        Some(WorkflowRunEndCause::Deadline(cause)) => Some(camel_to_snake(&format!("{cause:?}"))),
    }
}

/// The cause code that the end event must carry for what `wait` read (`None` for a completed run).
fn expected_end_cause_code<R: RunRef>(waited: &Waited<R>) -> Option<String>
where
    R::Error: PerennialError,
    R::EndReason: Reason,
{
    match waited {
        Ok(WaitAnswer::Completed(_)) => None,
        Ok(WaitAnswer::StillOpen(_)) => panic!("a run that is still open has no end cause"),
        Err(WaitError::Failed(error)) => Some(error.code().to_owned()),
        Err(WaitError::NotCompleted(not_completed)) => {
            Some(not_completed.reason.code().text().to_owned())
        }
        Err(WaitError::NotRead(reason)) => panic!("wait could not read the run: {reason:?}"),
    }
}

pub async fn check_workflow_end<W: WorkflowRef>(
    app: &Client,
    run: &W,
    end: RunEndKind,
    expected_text: &str,
) where
    W::Output: Serialize,
    W::StateCode: Debug,
    W::Error: PerennialError,
    W::EndReason: Reason,
{
    let waited = wait_now(app, run).await;
    let waited_text = wait_text::<W>(&waited);
    assert_eq!(
        waited_text,
        expected_text,
        "{}: wait read {waited_text}, expected {expected_text}",
        run.id()
    );
    let expected_cause = expected_end_cause_code::<W>(&waited);
    check_end_surfaces(app, run, end, expected_cause.as_deref()).await;
}

/// The surfaces of an ended workflow run besides `wait`: `state`, the end event of the history (end kind and cause
/// code), the end event of the feed, and, for a graph, the end order.
async fn check_end_surfaces<W: WorkflowRef>(
    app: &Client,
    run: &W,
    end: RunEndKind,
    expected_cause: Option<&str>,
) {
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of {}: {reason}", run.id()),
    };
    match &state.state {
        WorkflowRunState::Ended(ended) => assert_eq!(
            ended.end,
            end,
            "{}: state {}, expected {end:?}",
            run.id(),
            state.state
        ),
        other => panic!("{}: state {other}, expected ENDED {end:?}", run.id()),
    }
    let (_, event) = end_event(app, run).await;
    assert_eq!(
        event.end,
        end,
        "{}: end event {event:?}, expected {end:?}",
        run.id()
    );
    let cause_code = workflow_end_cause_code(&event.cause);
    assert_eq!(
        cause_code.as_deref(),
        expected_cause,
        "{}: end event cause {cause_code:?}, expected {expected_cause:?}",
        run.id()
    );
    check_feed_end(app, run, &event).await;
    if state.form == WorkflowForm::Graph {
        check_graph_end_order(app, run).await;
    }
}

/// What a read of `wait` answers for a run of kind `W`.
pub type Waited<W> = Result<
    WaitAnswer<<W as RunRef>::Output, <W as RunRef>::StateCode>,
    WaitError<<W as RunRef>::Error, <W as RunRef>::EndReason>,
>;

/// outcome_everywhere, for a run whose outcome carries a reason that has no equality (a refusal, an end join, a
/// cancel cause): `wait` gives an outcome that `matches` accepts, `state` reads the end, and a workflow run's history
/// end event and feed end event read the same end. Gives the waited outcome.
pub async fn check_end_reads<W: WorkflowRef>(
    app: &Client,
    run: &W,
    end: RunEndKind,
    matches: impl Fn(&Waited<W>) -> bool,
    subject: &str,
) -> Waited<W>
where
    W::Error: PerennialError,
    W::EndReason: Reason,
{
    let waited = wait_now(app, run).await;
    assert!(
        matches(&waited),
        "{subject}: wait read an outcome that the scenario does not accept"
    );
    let expected_cause = expected_end_cause_code::<W>(&waited);
    check_end_surfaces(app, run, end, expected_cause.as_deref()).await;
    waited
}

/// outcome_everywhere, for a workflow run that ended with no output: `wait` reads `NotCompleted` with the reason
/// code `code`, `state` reads the end, and the one end event agrees. A graph run also checks its end order.
pub async fn check_workflow_not_completed<W: WorkflowRef>(
    app: &Client,
    run: &W,
    end: RunEndKind,
    code: ReasonCode,
) where
    W::EndReason: Reason,
{
    match wait_now(app, run).await {
        Err(WaitError::NotCompleted(not_completed)) => {
            let found = not_completed.reason.code();
            assert_eq!(
                found,
                code,
                "{}: reason code {found}, expected {code}",
                run.id()
            );
        }
        Ok(_) => panic!(
            "{}: wait read an outcome that is no NotCompleted, expected NotCompleted {code}",
            run.id()
        ),
        Err(WaitError::Failed(_)) => panic!(
            "{}: wait read a declared error, expected NotCompleted {code}",
            run.id()
        ),
        Err(WaitError::NotRead(reason)) => {
            panic!("{}: wait could not read the run: {reason:?}", run.id())
        }
    }
    check_end_surfaces(app, run, end, Some(code.text())).await;
}

// --- Attempt invariants

/// How an attempt ended, as far as the sequence and loss checks read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpanEnd {
    Completed,
    Failed,
    Cancelled,
    /// Ended by Perennial with a built-in code or a deadline cause, by the worker or by recovery.
    EndedByEngine {
        code: perennial::AttemptEndCode,
        ended_by: EndedBy,
    },
    ReleasedAtDrain,
    /// Not ended: the attempt is still open.
    Open,
}

/// The times and the end of one attempt, in plain values: the checks of the attempt order run on these, and a
/// self-test plants a bad value in them (the read types of the client cannot be built outside the client).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptSpan {
    pub number: u32,
    pub worker: String,
    pub claimed_at: DateTime<Utc>,
    pub began_at: Option<DateTime<Utc>>,
    /// When the attempt ended or was released; `None` while it is open.
    pub over_at: Option<DateTime<Utc>>,
    pub end: SpanEnd,
}

impl AttemptSpan {
    pub fn of(attempt: &AttemptRead) -> AttemptSpan {
        let end = match attempt {
            AttemptRead::Ended(ended) => match &ended.end {
                AttemptEnd::Completed { .. } => SpanEnd::Completed,
                AttemptEnd::Failed { .. } => SpanEnd::Failed,
                AttemptEnd::Cancelled { .. } => SpanEnd::Cancelled,
                AttemptEnd::EndedByEngine { code, ended_by, .. } => SpanEnd::EndedByEngine {
                    code: *code,
                    ended_by: *ended_by,
                },
            },
            AttemptRead::ReleasedAtDrain(_) => SpanEnd::ReleasedAtDrain,
            AttemptRead::Open(_) => SpanEnd::Open,
        };
        AttemptSpan {
            number: attempt.number(),
            worker: attempt.worker().to_string(),
            claimed_at: attempt.claimed_at(),
            began_at: attempt.began_at(),
            over_at: attempt_over_at(attempt),
            end,
        }
    }
}

fn spans_of(facts: &[AttemptRead]) -> Vec<AttemptSpan> {
    facts.iter().map(AttemptSpan::of).collect()
}

fn span_over_at(span: &AttemptSpan) -> DateTime<Utc> {
    match span.over_at {
        Some(at) => at,
        None => panic!("attempt {} is not ended", span.number),
    }
}

/// no_overlap, from the attempt facts the read gives: attempts are in increasing number order; every attempt began at
/// or after it was claimed and ended at or after it began; every attempt after the first began at or after the attempt
/// before it ended (README rule 5: a retry never starts while the earlier attempt runs). The attempt after one that was
/// lost with its worker ran on another worker. A worker that lived on may run the next attempt; when the process was
/// lost, [`check_attempt_starts`] checks that the next one ran in another process.
///
/// The read names the attempt's end time; it does not name the child process exit time. A worker-loss attempt ends by
/// recovery after the process is gone, so its end time is later than the exit; the check uses that readable time.
pub fn check_attempt_sequence(facts: &[AttemptRead], subject: &str) {
    check_span_sequence(&spans_of(facts), subject);
}

/// [`check_attempt_sequence`] on plain values.
pub fn check_span_sequence(spans: &[AttemptSpan], subject: &str) {
    let mut previous_end: Option<DateTime<Utc>> = None;
    let mut previous_number: Option<u32> = None;
    let mut previous_worker: Option<String> = None;
    let mut previous_lost_its_worker = false;
    let mut previous_released_at_drain = false;
    for span in spans {
        let number = span.number;
        if let Some(before) = previous_number {
            assert!(
                number > before || (number == before && previous_released_at_drain),
                "{subject}: attempt {number} follows attempt {before}"
            );
        }
        previous_number = Some(number);
        let claimed = span.claimed_at;
        let ended = span_over_at(span);
        assert!(
            claimed <= ended,
            "{subject}: attempt {number} ended at {ended}, before its claim at {claimed}"
        );
        if let Some(began) = span.began_at {
            assert!(
                claimed <= began,
                "{subject}: attempt {number} began at {began}, before its claim at {claimed}"
            );
            assert!(
                began <= ended,
                "{subject}: attempt {number} ended at {ended}, before it began at {began}"
            );
        }
        if let Some(before_end) = previous_end {
            assert!(
                claimed >= before_end,
                "{subject}: attempt {number} claimed at {claimed}, before the attempt before it ended at {before_end}"
            );
            if let Some(began) = span.began_at {
                assert!(
                    began >= before_end,
                    "{subject}: attempt {number} began at {began}, before the attempt before it ended at {before_end}"
                );
            }
            if previous_lost_its_worker {
                assert!(
                    previous_worker.as_deref() != Some(span.worker.as_str()),
                    "{subject}: attempt {number} ran on worker {}, the worker of the lost attempt before it was not gone",
                    span.worker
                );
            }
        }
        previous_end = Some(ended);
        previous_worker = Some(span.worker.clone());
        previous_lost_its_worker = lost_with_its_worker(&span.end);
        previous_released_at_drain = span.end == SpanEnd::ReleasedAtDrain;
    }
}

/// crash_traceable: every attempt that the kill ended reads `AttemptLostWithWorker`, ended by recovery, on the killed
/// worker; the last attempt is not a loss. Gives the number of lost attempts. Also checks the attempt order and
/// no_overlap facts.
pub fn check_lost_then_retried(
    facts: &[AttemptRead],
    worker: &WorkerId,
    subject: &str,
    last_completed: bool,
) -> usize {
    check_lost_spans(
        &spans_of(facts),
        &worker.to_string(),
        subject,
        last_completed,
    )
}

/// [`check_lost_then_retried`] on plain values.
pub fn check_lost_spans(
    spans: &[AttemptSpan],
    worker: &str,
    subject: &str,
    last_completed: bool,
) -> usize {
    assert!(!spans.is_empty(), "{subject}: no attempts");
    check_span_sequence(spans, subject);
    let (last, earlier) = match spans.split_last() {
        Some(split) => split,
        None => panic!("{subject}: no attempts"),
    };
    let mut lost = 0;
    for span in earlier {
        assert!(
            is_ended(&span.end),
            "{subject}: an earlier attempt is not ended: {span:?}"
        );
        if let SpanEnd::EndedByEngine { code, ended_by } = &span.end
            && is_loss_attempt_code(code)
        {
            assert_eq!(
                *ended_by,
                EndedBy::Recovery,
                "{subject}: loss not ended by recovery: {span:?}"
            );
            assert_eq!(
                span.worker, worker,
                "{subject}: loss on {}, the killed worker is {worker}",
                span.worker
            );
            lost += 1;
        }
    }
    assert!(
        is_ended(&last.end),
        "{subject}: the last attempt is not ended: {last:?}"
    );
    assert!(
        !matches!(
            &last.end,
            SpanEnd::EndedByEngine { code, .. } if is_loss_attempt_code(code)
        ),
        "{subject}: the last attempt is a loss: {last:?}"
    );
    if last_completed {
        assert!(
            last.end == SpanEnd::Completed,
            "{subject}: the last attempt did not complete: {last:?}"
        );
    } else {
        assert!(
            last.end != SpanEnd::Completed,
            "{subject}: the last attempt completed, expected a failure end: {last:?}"
        );
    }
    lost
}

fn is_ended(end: &SpanEnd) -> bool {
    match end {
        SpanEnd::Completed
        | SpanEnd::Failed
        | SpanEnd::Cancelled
        | SpanEnd::EndedByEngine { .. } => true,
        SpanEnd::ReleasedAtDrain | SpanEnd::Open => false,
    }
}

/// Whether the attempt ended with the built-in code `code` (any end by Perennial).
fn ended_by_code(attempt: &AttemptRead, code: BuiltInCode) -> Option<EndedBy> {
    match AttemptSpan::of(attempt).end {
        SpanEnd::EndedByEngine {
            code: found,
            ended_by,
        } if found == perennial::AttemptEndCode::BuiltIn(code) => Some(ended_by),
        SpanEnd::EndedByEngine { .. }
        | SpanEnd::Completed
        | SpanEnd::Failed
        | SpanEnd::Cancelled
        | SpanEnd::ReleasedAtDrain
        | SpanEnd::Open => None,
    }
}

/// Wake-up ends that are normal progress, not a fault or a loss. The match is exhaustive: a new end code is a build
/// failure until it is placed here or in the loss codes.
pub fn is_wake_up_loss(code: WakeUpEndCode) -> bool {
    match code {
        WakeUpEndCode::Suspended
        | WakeUpEndCode::ReArmed
        | WakeUpEndCode::Yielded
        | WakeUpEndCode::WorkflowRunEnded
        | WakeUpEndCode::QuarantinedWorkflowRun
        | WakeUpEndCode::NewSegment
        | WakeUpEndCode::WorkerShutdownDrainBound => false,
        WakeUpEndCode::CrashedAloneInFreshChildProcess
        | WakeUpEndCode::MemoryLimitAloneInFreshChildProcess
        | WakeUpEndCode::TimeLimitAloneInOwnCode
        | WakeUpEndCode::WorkerLost
        | WakeUpEndCode::NotHeldByWorker
        | WakeUpEndCode::LostWithSharedChildProcess
        | WakeUpEndCode::KilledAsNeighbourOfBlockedLoop
        | WakeUpEndCode::BlockedSharedEventLoop
        | WakeUpEndCode::StuckChildKilled
        | WakeUpEndCode::EndNotRecorded
        | WakeUpEndCode::LostInReusedChildProcess
        | WakeUpEndCode::TimeLimitOnSharedSeat
        | WakeUpEndCode::TimeLimitInDatabaseCall
        | WakeUpEndCode::KilledAsNeighbourOfStuckOccupant
        | WakeUpEndCode::SeatOccupantLeaseExpired
        | WakeUpEndCode::SeatDefect
        | WakeUpEndCode::DatabaseCallFailed
        | WakeUpEndCode::DatabaseStatementRefused
        | WakeUpEndCode::RecordUnreadable
        | WakeUpEndCode::ResultRefusedByValueCodec => true,
    }
}

/// The built-in attempt end code that matches a wake-up loss code, or `None` when no attempt code matches.
pub fn attempt_code_for_wake_up(code: WakeUpEndCode) -> Option<BuiltInCode> {
    match code {
        WakeUpEndCode::WorkerLost => Some(BuiltInCode::AttemptLostWithWorker),
        WakeUpEndCode::NotHeldByWorker => Some(BuiltInCode::AttemptLostNotHeldByWorker),
        WakeUpEndCode::LostWithSharedChildProcess => {
            Some(BuiltInCode::AttemptLostWithSharedChildProcess)
        }
        WakeUpEndCode::CrashedAloneInFreshChildProcess => {
            Some(BuiltInCode::AttemptCrashedItsChildProcess)
        }
        WakeUpEndCode::MemoryLimitAloneInFreshChildProcess => {
            Some(BuiltInCode::AttemptPassedChildMemoryLimit)
        }
        WakeUpEndCode::KilledAsNeighbourOfBlockedLoop => Some(BuiltInCode::NeighbourBlockedLoop),
        WakeUpEndCode::BlockedSharedEventLoop => Some(BuiltInCode::TaskBlockedEventLoop),
        WakeUpEndCode::StuckChildKilled => Some(BuiltInCode::NeighbourStuck),
        WakeUpEndCode::LostInReusedChildProcess => {
            Some(BuiltInCode::AttemptLostWhenReusedChildProcessDied)
        }
        WakeUpEndCode::Suspended
        | WakeUpEndCode::ReArmed
        | WakeUpEndCode::Yielded
        | WakeUpEndCode::WorkflowRunEnded
        | WakeUpEndCode::QuarantinedWorkflowRun
        | WakeUpEndCode::NewSegment
        | WakeUpEndCode::WorkerShutdownDrainBound
        | WakeUpEndCode::TimeLimitAloneInOwnCode
        | WakeUpEndCode::EndNotRecorded
        | WakeUpEndCode::TimeLimitOnSharedSeat
        | WakeUpEndCode::TimeLimitInDatabaseCall
        | WakeUpEndCode::KilledAsNeighbourOfStuckOccupant
        | WakeUpEndCode::SeatOccupantLeaseExpired
        | WakeUpEndCode::SeatDefect
        | WakeUpEndCode::DatabaseCallFailed
        | WakeUpEndCode::DatabaseStatementRefused
        | WakeUpEndCode::RecordUnreadable
        | WakeUpEndCode::ResultRefusedByValueCodec => None,
    }
}

/// What [`check_lost_wake_ups_with`] expects of the loss that a kill left.
#[derive(Debug, Clone, Copy)]
pub struct LostWakeUpExpectation<'a> {
    /// The only loss code that a wake-up of the run may end with.
    pub expected_code: WakeUpEndCode,
    /// Attempt facts of task runs of the scenario: a loss attempt with the code that matches `expected_code`, on the
    /// worker, counts as a lost attempt.
    pub attempts: &'a [&'a [AttemptRead]],
    /// The call also requires at least one lost attempt or wake-up with that code.
    pub require_loss: bool,
}

impl<'a> LostWakeUpExpectation<'a> {
    /// A kill whose runs were suspended when it landed loses nothing: only the exact loss code is checked.
    pub const fn allowing_no_loss() -> Self {
        LostWakeUpExpectation {
            expected_code: WakeUpEndCode::WorkerLost,
            attempts: &[],
            require_loss: false,
        }
    }
}

/// crash_traceable, for wake-ups, with `WorkerLost` as the expected code and a required loss: every wake-up end that
/// is a loss code equals `WorkerLost`, names the killed worker, and has valid begin and end times; no other loss code
/// is accepted; at least one lost attempt or wake-up with that code must exist. A kill that the scenario expects to
/// lose nothing calls [`check_lost_wake_ups_with`] with `require_loss: false`. Gives the number of lost wake-ups.
pub async fn check_lost_wake_ups<W: WorkflowRef>(
    app: &Client,
    run: &W,
    worker: &WorkerId,
) -> usize {
    let expectation = LostWakeUpExpectation {
        expected_code: WakeUpEndCode::WorkerLost,
        attempts: &[],
        require_loss: true,
    };
    check_lost_wake_ups_with(app, run, worker, expectation).await
}

fn format_killed_workers(workers: &HashSet<WorkerId>) -> String {
    let mut names: Vec<String> = workers.iter().map(ToString::to_string).collect();
    names.sort();
    if names.len() == 1 {
        format!("the killed worker is {}", names[0])
    } else {
        format!("the killed workers are [{}]", names.join(", "))
    }
}

fn check_lost_wake_ups_in_events<'a>(
    run_id: &impl std::fmt::Display,
    events: impl IntoIterator<Item = &'a WorkflowRunEvent>,
    workers: &HashSet<WorkerId>,
    expectation: LostWakeUpExpectation<'_>,
) -> usize {
    let expected_attempt_code = attempt_code_for_wake_up(expectation.expected_code);
    let killed_desc = format_killed_workers(workers);
    let mut lost_wake_ups = 0;
    for event in events {
        if let WorkflowRunEvent::WakeUpEnded {
            began_at,
            ended_at,
            ended_how,
            worker: on,
            ..
        } = event
            && is_wake_up_loss(*ended_how)
        {
            assert_eq!(
                *ended_how, expectation.expected_code,
                "{run_id}: wake-up ended {ended_how:?}, expected {:?}: {event:?}",
                expectation.expected_code
            );
            assert!(
                workers.contains(on),
                "{run_id}: wake-up lost on {on}, {killed_desc}"
            );
            assert!(
                began_at <= ended_at,
                "{run_id}: wake-up ended before it began: {event:?}"
            );
            lost_wake_ups += 1;
        }
    }
    let mut lost_attempts = 0;
    for facts in expectation.attempts {
        for attempt in *facts {
            if let (Some(code), AttemptRead::Ended(_)) = (expected_attempt_code, attempt)
                && ended_by_code(attempt, code).is_some()
            {
                assert!(
                    workers.contains(attempt.worker()),
                    "{run_id}: attempt loss on {}, {killed_desc}",
                    attempt.worker()
                );
                lost_attempts += 1;
            }
        }
    }
    if expectation.require_loss {
        let mut names: Vec<String> = workers.iter().map(ToString::to_string).collect();
        names.sort();
        assert!(
            lost_wake_ups + lost_attempts >= 1,
            "{run_id}: no lost attempt or wake-up with {:?} on killed workers [{}]",
            expectation.expected_code,
            names.join(", ")
        );
    }
    lost_wake_ups
}

/// crash_traceable, for wake-ups across a set of killed workers: see [`check_lost_wake_ups`] and
/// [`LostWakeUpExpectation`].
pub async fn check_lost_wake_ups_on<W: WorkflowRef>(
    app: &Client,
    run: &W,
    workers: &HashSet<WorkerId>,
    expectation: LostWakeUpExpectation<'_>,
) -> usize {
    let rows = history(app, run).await;
    check_lost_wake_ups_in_events(
        run.id(),
        rows.iter().map(|row| &row.event),
        workers,
        expectation,
    )
}

/// crash_traceable, for wake-ups on one killed worker: delegates to [`check_lost_wake_ups_on`] with a set of one.
pub async fn check_lost_wake_ups_with<W: WorkflowRef>(
    app: &Client,
    run: &W,
    worker: &WorkerId,
    expectation: LostWakeUpExpectation<'_>,
) -> usize {
    check_lost_wake_ups_on(app, run, &HashSet::from([worker.clone()]), expectation).await
}

// --- Lineage

/// A stable text of an origin, for ledger keys and messages: the Debug form with its fields and ids.
pub fn origin_text(origin: &Origin) -> String {
    format!("{origin:?}")
}

/// Whether two origins name the same maker: the origin type has no equality, so the check compares every field.
pub fn same_origin(left: &Origin, right: &Origin) -> bool {
    match (left, right) {
        (Origin::SentByCaller, Origin::SentByCaller) => true,
        (
            Origin::ScheduledFire {
                schedule: a,
                fire_time: at,
            },
            Origin::ScheduledFire {
                schedule: b,
                fire_time: bt,
            },
        ) => a == b && at == bt,
        (
            Origin::SentByRun {
                run_id: a,
                step: astep,
            },
            Origin::SentByRun {
                run_id: b,
                step: bstep,
            },
        ) => a == b && astep == bstep,
        (Origin::RerunOf { source: a }, Origin::RerunOf { source: b }) => a == b,
        (
            Origin::EndHookOf {
                run_id: a,
                step: astep,
            },
            Origin::EndHookOf {
                run_id: b,
                step: bstep,
            },
        ) => a == b && astep == bstep,
        (Origin::SentByCaller, _)
        | (Origin::ScheduledFire { .. }, _)
        | (Origin::SentByRun { .. }, _)
        | (Origin::RerunOf { .. }, _)
        | (Origin::EndHookOf { .. }, _) => false,
    }
}

/// lineage: the origin of a workflow run (its state; the root origin is read inside the run's own code).
pub async fn check_origin<W: WorkflowRef>(app: &Client, run: &W, expected: &Origin) {
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of {}: {reason}", run.id()),
    };
    assert!(
        same_origin(&state.origin, expected),
        "{}: origin {}, expected {}",
        run.id(),
        origin_text(&state.origin),
        origin_text(expected)
    );
}

/// lineage, for a task run.
pub async fn check_task_origin<In, T, E>(
    app: &Client,
    run: &TaskRunRef<In, T, E>,
    expected: &Origin,
) where
    TaskRunRef<In, T, E>: RunRef<Facts = perennial::TaskRunFacts>,
{
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of {}: {reason}", run.id()),
    };
    assert!(
        same_origin(&state.origin, expected),
        "{}: origin {}, expected {}",
        run.id(),
        origin_text(&state.origin),
        origin_text(expected)
    );
}

// --- After a crash

/// The attempt numbers that a kill ended, by `(effect or body, key)`.
pub type LostAttempts = BTreeMap<BodyKey, BTreeSet<u32>>;

/// effects_once, for a run that an engine crash may have repeated: the ledger holds exactly the expected effects; a
/// second apply is allowed only by the step that applied the key first (same operation key: the retry of the attempt
/// that the crash ended). Each repeat must follow a lost attempt of its own `(effect, key)`, and the first apply must
/// be in that lost attempt. Gives the number of repeats.
pub async fn check_effects_once_after_crash(
    url: &str,
    expected: &EffectSet,
    lost_by_label: &LostAttempts,
) -> usize {
    let effects = ledger_effects(url).await;
    let applied = applied_effects(&effects);
    assert_eq!(
        applied,
        without_empty(expected),
        "effects: applied {applied:?}, expected {expected:?}"
    );
    let first: BTreeMap<BodyKey, &ledger::Effect> = effects
        .iter()
        .map(|effect| ((effect.effect.clone(), effect.key.clone()), effect))
        .collect();
    let repeats = ledger_repeats(url).await;
    let mut repeated_in_attempt: BTreeSet<(String, String, u32)> = BTreeSet::new();
    for repeat in &repeats {
        let label = (repeat.effect.clone(), repeat.key.clone());
        let original = match first.get(&label) {
            Some(original) => original,
            None => panic!(
                "{} {}: a repeat with no first apply",
                repeat.effect, repeat.key
            ),
        };
        let lost = lost_by_label.get(&label).cloned().unwrap_or_default();
        assert_eq!(
            repeat.operation_key, original.operation_key,
            "{} {} applied by another step: {repeat:?}",
            repeat.effect, repeat.key
        );
        assert!(
            repeat.attempt > original.attempt,
            "{} {}: repeat of attempt {} before {}",
            repeat.effect,
            repeat.key,
            repeat.attempt,
            original.attempt
        );
        assert!(
            lost.contains(&(repeat.attempt - 1)),
            "{} {}: repeat in attempt {} does not follow a lost attempt of {label:?}; lost attempts: {lost:?}",
            repeat.effect,
            repeat.key,
            repeat.attempt
        );
        assert_eq!(
            original.attempt,
            repeat.attempt - 1,
            "{} {}: repeat in attempt {}, first apply in attempt {}",
            repeat.effect,
            repeat.key,
            repeat.attempt,
            original.attempt
        );
        let seen = (repeat.effect.clone(), repeat.key.clone(), repeat.attempt);
        assert!(
            repeated_in_attempt.insert(seen),
            "{} {}: two repeats in attempt {}",
            repeat.effect,
            repeat.key,
            repeat.attempt
        );
    }
    repeats.len()
}

/// bodies_bounded, for a run that an engine crash may have repeated: each body started as often as the program gives,
/// or once less for a key in `may_start_fewer` (a crash ended an attempt before its body ran, and the retry skipped the
/// behaviour of attempt 1). A body key cannot start twice in one attempt. Each extra start must belong to a lost
/// attempt of its own `(body, key)`, and a lost attempt that started its body must have the start of its retry. Gives
/// the number of extra starts.
pub async fn check_body_starts_after_crash(
    url: &str,
    normal: &BTreeMap<BodyKey, usize>,
    lost_by_label: &LostAttempts,
    may_start_fewer: &BTreeSet<BodyKey>,
) -> usize {
    let starts = ledger_starts(url, None).await;
    let counted = start_counts(&starts);
    let seen_keys: BTreeSet<&BodyKey> = counted.keys().collect();
    let normal_keys: BTreeSet<&BodyKey> = normal.keys().collect();
    assert_eq!(
        seen_keys, normal_keys,
        "body starts: {counted:?}, expected keys {normal_keys:?}"
    );
    let mut extra = 0;
    for (label, count) in normal {
        let lost = lost_by_label.get(label).cloned().unwrap_or_default();
        let starts_here: Vec<&ledger::BodyStart> = starts
            .iter()
            .filter(|start| start.body == label.0 && start.key == label.1)
            .collect();
        let attempts: Vec<u32> = starts_here.iter().map(|start| start.attempt).collect();
        let distinct: BTreeSet<u32> = attempts.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            attempts.len(),
            "{label:?}: body started twice in one attempt: {starts_here:?}"
        );
        let lowest = if may_start_fewer.contains(label) {
            count - 1
        } else {
            *count
        };
        let found = counted[label];
        assert!(
            found >= lowest,
            "{label:?}: {found} starts, at least {lowest} expected"
        );
        if found > *count {
            let explained = lost
                .iter()
                .filter(|number| attempts.contains(number))
                .count();
            assert_eq!(
                found - count,
                explained,
                "{label:?}: {found} starts, {} extra without a lost body attempt: starts {starts_here:?}, lost attempts {lost:?}",
                found - count
            );
            extra += found - count;
        }
        for lost_number in &lost {
            if attempts.contains(lost_number) {
                assert!(
                    attempts.contains(&(lost_number + 1)),
                    "{label:?}: attempt {lost_number} started its body and was lost, but attempt {} has no body start: {starts_here:?}",
                    lost_number + 1
                );
            }
        }
    }
    extra
}

// --- Control scenarios

/// The cause of every state change of a workflow run, in order.
pub async fn state_causes<W: WorkflowRef>(
    app: &Client,
    run: &W,
) -> Vec<perennial::StateChangeCause> {
    history(app, run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::StateChanged {
                run_id: changed,
                cause,
                ..
            } if &changed == run.id() => Some(cause),
            _ => None,
        })
        .collect()
}

/// True when the task step or node ended with a completed outcome; false when it has another outcome or none.
pub async fn step_was_completed<W, In, T, E>(
    app: &Client,
    run: &W,
    step: impl Into<W::Step>,
    definition: perennial::DefinitionRef<TaskRunRef<In, T, E>>,
) -> bool
where
    W: WorkflowRef,
    TaskRunRef<In, T, E>:
        RunRef<StepOutcome = Result<T, perennial::StepError<E, perennial::sets::NodeEndReason>>>,
{
    match app.step(run, step, definition).await {
        Ok(found) => matches!(found.outcome, Some(Ok(_))),
        Err(reason) => panic!("{} step: {reason}", run.id()),
    }
}

/// history_matches_effects, for one task step: the step read completed exactly when its effect is in the ledger. A
/// completed step without its effect, or an effect of a step that did not complete, is a mismatch.
pub async fn check_completed_iff_effect<W, In, T, E>(
    app: &Client,
    url: &str,
    run: &W,
    step: impl Into<W::Step>,
    definition: perennial::DefinitionRef<TaskRunRef<In, T, E>>,
    effect: &str,
    key: &str,
) where
    W: WorkflowRef,
    TaskRunRef<In, T, E>:
        RunRef<StepOutcome = Result<T, perennial::StepError<E, perennial::sets::NodeEndReason>>>,
{
    let completed = step_was_completed(app, run, step, definition).await;
    let applied = ledger_effects(url)
        .await
        .iter()
        .any(|found| found.effect == effect && found.key == key);
    assert_eq!(
        completed,
        applied,
        "{}: completed={completed} but effect {effect}/{key} applied={applied}",
        run.id()
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use chrono::TimeZone;
    use perennial::WorkflowRunId;
    use perennial_core::text_forms::{WorkerIdText, WorkflowRunIdText};

    fn worker_id(raw: i32) -> WorkerId {
        let text = WorkerIdText(raw).to_text().expect("valid worker id text");
        WorkerId::from_str(&text).expect("valid worker id")
    }

    fn run_id() -> WorkflowRunId {
        let id = uuid::Uuid::from_u128(1);
        let text = WorkflowRunIdText(id)
            .to_text()
            .expect("valid workflow run id text");
        WorkflowRunId::from_str(&text).expect("valid workflow run id")
    }

    fn wake_up_loss(run: &WorkflowRunId, worker: &WorkerId, generation: u64) -> WorkflowRunEvent {
        let sec = u32::try_from(generation).expect("small generation");
        let began_at = Utc
            .with_ymd_and_hms(2026, 12, 22, 8, 0, sec)
            .single()
            .expect("valid began_at");
        let ended_at = Utc
            .with_ymd_and_hms(2026, 12, 22, 8, 0, sec + 1)
            .single()
            .expect("valid ended_at");
        WorkflowRunEvent::WakeUpEnded {
            run_id: run.clone(),
            began_at,
            ended_at,
            steps_recorded: 0,
            ended_how: WakeUpEndCode::WorkerLost,
            exit_kind: None,
            exit_value: None,
            generation,
            worker: worker.clone(),
        }
    }

    #[test]
    fn lost_wake_ups_accepts_any_killed_worker_in_the_set() {
        let run = run_id();
        let worker_a = worker_id(1);
        let worker_b = worker_id(2);
        let events = vec![
            wake_up_loss(&run, &worker_a, 1),
            wake_up_loss(&run, &worker_b, 2),
        ];
        let killed = HashSet::from([worker_a, worker_b]);
        let expectation = LostWakeUpExpectation {
            expected_code: WakeUpEndCode::WorkerLost,
            attempts: &[],
            require_loss: true,
        };
        assert_eq!(
            check_lost_wake_ups_in_events(&run, &events, &killed, expectation),
            2
        );
        assert_eq!(
            check_lost_wake_ups_in_events(
                &run,
                &events,
                &killed,
                LostWakeUpExpectation::allowing_no_loss()
            ),
            2
        );
    }

    #[test]
    #[should_panic(expected = "the killed worker is")]
    fn lost_wake_ups_single_worker_rejects_loss_on_another_worker() {
        let run = run_id();
        let worker_a = worker_id(1);
        let worker_b = worker_id(2);
        let events = vec![wake_up_loss(&run, &worker_a, 1)];
        let killed = HashSet::from([worker_b]);
        let _ = check_lost_wake_ups_in_events(
            &run,
            &events,
            &killed,
            LostWakeUpExpectation::allowing_no_loss(),
        );
    }

    #[test]
    #[should_panic(expected = "the killed workers are")]
    fn lost_wake_ups_rejects_worker_outside_killed_set() {
        let run = run_id();
        let worker_a = worker_id(1);
        let worker_b = worker_id(2);
        let worker_c = worker_id(3);
        let events = vec![
            wake_up_loss(&run, &worker_a, 1),
            wake_up_loss(&run, &worker_c, 2),
        ];
        let killed = HashSet::from([worker_a, worker_b]);
        let _ = check_lost_wake_ups_in_events(
            &run,
            &events,
            &killed,
            LostWakeUpExpectation::allowing_no_loss(),
        );
    }

    #[test]
    #[should_panic(expected = "no lost attempt or wake-up")]
    fn lost_wake_ups_require_loss_panics_when_empty() {
        let run = run_id();
        let killed = HashSet::from([worker_id(1), worker_id(2)]);
        let expectation = LostWakeUpExpectation {
            expected_code: WakeUpEndCode::WorkerLost,
            attempts: &[],
            require_loss: true,
        };
        let _ = check_lost_wake_ups_in_events(&run, &[], &killed, expectation);
    }
}
