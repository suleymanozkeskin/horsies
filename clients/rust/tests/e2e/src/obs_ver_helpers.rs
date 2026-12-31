//! Shared reads, waits, feed helpers, deploy-check views and the OTLP collector of the OBS and VER scenarios.
//!
//! The helpers here follow `helpers_e.py`, `helpers_h.py` and `helpers_obs.py` of the Python scenarios, with the
//! Rust client's public surface.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Debug;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    CheckProblemCode, CheckSeverity, Client, ConfigProblem, EncodedError, EncodedValue,
    EventAtPosition, FeedEvent, FeedPosition, FeedReadOutcome, GraphRunRef, LiveCheckAnswer,
    PerennialError, Reason, ReasonCode, RunId, TaskRunEvent, TaskRunId, TaskRunRef, WaitError,
    WorkflowRef, WorkflowRunEvent, WorkflowRunId, WorkflowRunState,
};
use serde::Serialize;

use crate::harness::wait_until;
use crate::invariants::{self, StepAddress};

pub use crate::liveness::STEP_BOUND;

// ---------------------------------------------------------------------------------------------------------------------
// Group h: quarantine and suspension
// ---------------------------------------------------------------------------------------------------------------------

/// The quarantine that holds `run`, or `None` while the run is not quarantined.
pub async fn quarantine_of<W: WorkflowRef>(app: &Client, run: &W) -> Option<perennial::Quarantine> {
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of {}: {reason}", run.id()),
    };
    match state.state {
        WorkflowRunState::Quarantined(quarantined) => Some(quarantined.quarantine),
        WorkflowRunState::Open(_)
        | WorkflowRunState::Paused(_)
        | WorkflowRunState::QuarantinedWhilePaused(_)
        | WorkflowRunState::Ended(_) => None,
    }
}

/// Wait until `run` is quarantined; give its quarantine.
pub async fn wait_quarantined<W: WorkflowRef>(
    app: &Client,
    run: &W,
    what: &str,
) -> perennial::Quarantine {
    wait_until(async || quarantine_of(app, run).await, STEP_BOUND, what).await
}

/// Wait until `run` holds no seat and waits in an open step of `kind`.
pub async fn wait_suspended_in<W: WorkflowRef>(
    app: &Client,
    run: &W,
    kind: perennial::StepKind,
    what: &str,
) {
    wait_until(
        async || {
            crate::helpers::suspended_in_step_of_kind(app, run, kind)
                .await
                .then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

/// The events of `run` after the quarantine event of `quarantine` and before the state change that the operator's
/// unblock caused (every later event when there is none).
pub async fn events_between_quarantine_and_unblock<W: WorkflowRef>(
    app: &Client,
    run: &W,
    quarantine: &perennial::QuarantineId,
) -> Vec<WorkflowRunEvent> {
    let events: Vec<WorkflowRunEvent> = invariants::history(app, run)
        .await
        .into_iter()
        .map(|row| row.event)
        .collect();
    let start = events
        .iter()
        .position(|event| match event {
            WorkflowRunEvent::Quarantined { quarantine_id, .. } => quarantine_id == quarantine,
            _ => false,
        })
        .unwrap_or_else(|| panic!("no quarantine event of {quarantine} in the history"));
    let mut between = Vec::new();
    for event in events.into_iter().skip(start + 1) {
        if matches!(
            event,
            WorkflowRunEvent::StateChanged {
                cause: perennial::StateChangeCause::UnblockedByOperator,
                ..
            }
        ) {
            break;
        }
        between.push(event);
    }
    between
}

// ---------------------------------------------------------------------------------------------------------------------
// Group g / e: task refs, child refs, fresh app reads
// ---------------------------------------------------------------------------------------------------------------------

/// The task run refs that the steps `numbers` of a durable run made, in the given order.
pub async fn task_run_refs<W, R>(
    app: &Client,
    run: &W,
    numbers: &[u32],
    make_ref: fn(TaskRunId) -> R,
) -> Vec<R>
where
    W: WorkflowRef,
{
    let mut refs = Vec::new();
    for &number in numbers {
        let made = invariants::step_run_id(app, run, StepAddress::Number(number)).await;
        let made = match made {
            Some(made) => made,
            None => panic!("{} step {number} made no run", run.id()),
        };
        let id = invariants::task_id(made, &format!("{} step {number}", run.id()));
        refs.push(make_ref(id));
    }
    refs
}

/// The ref of the child workflow run that `step` of `parent` made, once it made it.
pub async fn child_run_ref<W, R>(
    app: &Client,
    parent: &W,
    step: StepAddress<'_>,
    make_ref: fn(WorkflowRunId) -> R,
    what: &str,
) -> R
where
    W: WorkflowRef,
{
    let made = wait_until(
        async || invariants::step_run_id(app, parent, step).await,
        STEP_BOUND,
        what,
    )
    .await;
    make_ref(invariants::workflow_id(made, what))
}

/// outcome_everywhere, last surface: an app made after the end reads the same outcome of every run.
pub async fn check_fresh_app_reads<W>(
    definitions: perennial::Definitions,
    url: &str,
    outcomes: &[(W, String)],
) where
    W: perennial::RunRef,
    W::Output: Serialize,
    W::StateCode: Debug,
    W::Error: PerennialError,
    W::EndReason: Reason,
{
    let fresh = match crate::harness::producer(definitions, url) {
        Ok(fresh) => fresh,
        Err(error) => panic!("the fresh producer: {error}"),
    };
    for (run, expected) in outcomes {
        let read = invariants::read_text(&fresh, run).await;
        assert_eq!(
            read,
            *expected,
            "{}: a fresh app read {read}, expected {expected}",
            run.id()
        );
    }
    fresh.close().await;
}

// ---------------------------------------------------------------------------------------------------------------------
// Group h: the absent ids
// ---------------------------------------------------------------------------------------------------------------------

fn uuid7_born_at(born: DateTime<Utc>) -> uuid::Uuid {
    let millis = born.timestamp_millis() as u64;
    let random = uuid::Uuid::new_v4().into_bytes();
    let mut raw = [0_u8; 16];
    raw[..6].copy_from_slice(&millis.to_be_bytes()[2..8]);
    raw[6..].copy_from_slice(&random[..10]);
    raw[6] = (raw[6] & 0x0f) | 0x70;
    raw[8] = (raw[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(raw)
}

/// A graph run ref of an id that no run has: born two days ago, so its id range is closed.
pub fn unknown_workflow_run_ref() -> GraphRunRef<EncodedValue, EncodedValue> {
    let born = Utc::now() - chrono::Duration::days(2);
    let text = perennial_core::text_forms::WorkflowRunIdText(uuid7_born_at(born))
        .to_text()
        .expect("a workflow run id has a text form");
    let id = text
        .parse::<WorkflowRunId>()
        .expect("the text parses as a workflow run id");
    GraphRunRef::of_id(id)
}

/// A task run ref of an id that no run has, made at `born`.
pub fn unknown_task_run_ref(
    born: DateTime<Utc>,
) -> TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
    let text = perennial_core::text_forms::TaskRunIdText(uuid7_born_at(born))
        .to_text()
        .expect("a task run id has a text form");
    let id = text
        .parse::<TaskRunId>()
        .expect("the text parses as a task run id");
    TaskRunRef::of_id(id)
}

pub fn assert_read_run_not_found<E: Reason, T>(result: Result<T, E>, name: &str) {
    match result {
        Ok(_) => panic!("{name}: the read gave a value, expected RunNotFound"),
        Err(reason) => {
            assert_eq!(
                reason.code(),
                ReasonCode::RunNotFound,
                "{name}: the reason code"
            );
            assert_eq!(
                reason.retry(),
                perennial::RetryCondition::Never,
                "{name}: the retry condition"
            );
        }
    }
}

pub fn assert_wait_run_not_found<E, N, S, T>(
    result: Result<perennial::WaitAnswer<T, S>, WaitError<E, N>>,
    name: &str,
) where
    E: Debug,
    N: Debug,
{
    match result {
        Ok(_) => panic!("{name}: the wait gave a value, expected RunNotFound"),
        Err(WaitError::NotRead(reason)) => {
            assert_eq!(
                reason.code(),
                ReasonCode::RunNotFound,
                "{name}: the reason code"
            );
            assert_eq!(
                reason.retry(),
                perennial::RetryCondition::Never,
                "{name}: the retry condition"
            );
        }
        Err(WaitError::Failed(error)) => {
            panic!("{name}: the wait gave a declared error {error:?}, expected RunNotFound")
        }
        Err(WaitError::NotCompleted(not_completed)) => panic!(
            "{name}: the wait gave NotCompleted {:?}, expected RunNotFound",
            not_completed.reason
        ),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// OBS-01: the feed
// ---------------------------------------------------------------------------------------------------------------------

/// Every event after `after`, window by window, until the feed answers empty.
pub async fn read_all(
    app: &Client,
    name: &str,
    after: &FeedPosition,
    max_wait: Duration,
) -> Vec<EventAtPosition<FeedEvent>> {
    let mut events = Vec::new();
    let mut position = after.clone();
    loop {
        match app
            .feed()
            .acknowledge_and_read(name, &position, max_wait)
            .await
        {
            FeedReadOutcome::FeedEmpty { .. } => return events,
            FeedReadOutcome::FeedWindow {
                events: window,
                last_position,
            } => {
                events.extend(window);
                position = last_position;
            }
            other @ (FeedReadOutcome::NotRead(_) | FeedReadOutcome::MaybeAcknowledged(_)) => {
                panic!("feed read of {name}: {other:?}")
            }
        }
    }
}

/// Register the reader `name` at the end of the feed; gives its position.
pub async fn watch_feed(app: &Client, name: &str) -> FeedPosition {
    // Far above any scenario that reads the reader.
    let lag = Duration::from_secs(10 * 60);
    match app
        .feed()
        .register(name, perennial::FeedStart::Now, lag)
        .await
    {
        perennial::FeedRegisterOutcome::ReaderRegistered { position } => position,
        other => panic!("register reader {name}: {other:?}"),
    }
}

/// Every event after `after`, window by window, until one read answers empty.
pub async fn feed_since(app: &Client, name: &str, after: &FeedPosition) -> Vec<FeedEvent> {
    // One read waits this long for an event; the sequencer moves events every 100 ms.
    let wait = Duration::from_millis(500);
    read_all(app, name, after, wait)
        .await
        .into_iter()
        .map(|item| item.event)
        .collect()
}

/// The events of the feed that reader `name` reads in pages of `page_size` events. The reader stops after
/// `pages_before_stop` pages, keeps the text of its last position, and resumes from the parsed text.
pub async fn read_in_pages(
    app: &Client,
    name: &str,
    start: &FeedPosition,
    max_wait: Duration,
    page_size: usize,
    pages_before_stop: usize,
) -> Vec<EventAtPosition<FeedEvent>> {
    let mut events = Vec::new();
    let mut position = start.clone();
    let mut pages = 0;
    loop {
        let window = app
            .feed()
            .acknowledge_and_read(name, &position, max_wait)
            .await;
        let window_events = match window {
            FeedReadOutcome::FeedEmpty { .. } => return events,
            FeedReadOutcome::FeedWindow { events, .. } => events,
            other @ (FeedReadOutcome::NotRead(_) | FeedReadOutcome::MaybeAcknowledged(_)) => {
                panic!("feed read of {name}: {other:?}")
            }
        };
        let page: Vec<EventAtPosition<FeedEvent>> =
            window_events.into_iter().take(page_size).collect();
        assert!(!page.is_empty(), "a feed window had no events");
        let last = page
            .last()
            .expect("a non-empty page has a last event")
            .position
            .clone();
        events.extend(page);
        position = last;
        pages += 1;
        if pages == pages_before_stop {
            let saved = position.to_string();
            let parsed = saved.parse::<FeedPosition>().unwrap_or_else(|error| {
                panic!("saved feed position {saved:?} does not parse: {error:?}")
            });
            assert_eq!(
                parsed.to_string(),
                saved,
                "a parsed feed position wrote another text"
            );
            position = parsed;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedPositionKind {
    Event,
    EndOfGroup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedPositionParts {
    pub group: i64,
    pub kind: FeedPositionKind,
    pub index: u16,
}

fn base64url_decode(text: &str) -> Vec<u8> {
    let mut values = Vec::with_capacity(text.len());
    for byte in text.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            other => panic!("invalid base64url byte {other}"),
        };
        values.push(value);
    }
    let mut out = Vec::with_capacity(values.len() * 3 / 4);
    let chunks = values.len() / 4;
    for chunk in 0..chunks {
        let base = chunk * 4;
        let a = values[base] as u32;
        let b = values[base + 1] as u32;
        let c = values[base + 2] as u32;
        let d = values[base + 3] as u32;
        out.push((a << 2 | b >> 4) as u8);
        out.push((b << 4 | c >> 2) as u8);
        out.push((c << 6 | d) as u8);
    }
    let rem = values.len() % 4;
    let base = chunks * 4;
    match rem {
        0 => {}
        2 => {
            let a = values[base] as u32;
            let b = values[base + 1] as u32;
            out.push((a << 2 | b >> 4) as u8);
        }
        3 => {
            let a = values[base] as u32;
            let b = values[base + 1] as u32;
            let c = values[base + 2] as u32;
            out.push((a << 2 | b >> 4) as u8);
            out.push((b << 4 | c >> 2) as u8);
        }
        _ => panic!("invalid base64url length {}", values.len()),
    }
    out
}

/// The group and the place inside the group of a feed position, read from its text form.
pub fn feed_position_parts(text: &str) -> FeedPositionParts {
    assert!(
        text.starts_with("fp_"),
        "a feed position text starts with fp_: {text:?}"
    );
    let raw = base64url_decode(&text[3..]);
    assert!(
        raw.len() >= 13,
        "a feed position text form is shorter than its envelope: {text:?}"
    );
    let mut group_bytes = [0_u8; 8];
    group_bytes.copy_from_slice(&raw[2..10]);
    let group = i64::from_be_bytes(group_bytes);
    let tag = raw[10];
    let index = u16::from_be_bytes([raw[11], raw[12]]);
    let kind = match tag {
        1 => FeedPositionKind::Event,
        2 => {
            assert_eq!(index, 0, "an end-of-group position has an event index");
            FeedPositionKind::EndOfGroup
        }
        other => panic!("feed position tag {other} is not 1 or 2"),
    };
    FeedPositionParts { group, kind, index }
}

/// The groups of the positions count 1, 2, 3 and so on; the events of a group have the places 0, 1, 2 and so on,
/// and the last event of a group is at the end of its group.
pub fn check_positions_dense(events: &[EventAtPosition<FeedEvent>]) {
    let mut groups: BTreeMap<i64, Vec<FeedPositionParts>> = BTreeMap::new();
    for event in events {
        let parts = feed_position_parts(&event.position.to_string());
        groups.entry(parts.group).or_default().push(parts);
    }
    let group_numbers: Vec<i64> = groups.keys().copied().collect();
    let expected_groups: Vec<i64> = (1..=groups.len() as i64).collect();
    assert_eq!(group_numbers, expected_groups, "groups of the feed");
    for (group, positions) in groups {
        let kinds: Vec<FeedPositionKind> = positions.iter().map(|position| position.kind).collect();
        assert_eq!(
            kinds.last(),
            Some(&FeedPositionKind::EndOfGroup),
            "group {group}: kinds {kinds:?}"
        );
        assert!(
            kinds[..kinds.len() - 1]
                .iter()
                .all(|kind| *kind == FeedPositionKind::Event),
            "group {group}: kinds {kinds:?}"
        );
        let indices: Vec<u16> = positions[..positions.len() - 1]
            .iter()
            .map(|position| position.index)
            .collect();
        let expected: Vec<u16> = (0..positions.len() as u16 - 1).collect();
        assert_eq!(indices, expected, "group {group}: positions {positions:?}");
    }
}

/// Each run has one sent or started event and one ended event, the start before the end in feed order.
pub fn check_one_start_and_one_end_per_run(
    events: &[EventAtPosition<FeedEvent>],
) -> HashSet<RunId> {
    let mut start_list: Vec<(RunId, usize)> = Vec::new();
    let mut end_list: Vec<(RunId, usize)> = Vec::new();
    for (index, item) in events.iter().enumerate() {
        match &item.event {
            FeedEvent::TaskRun(TaskRunEvent::Sent { run_id: run, .. }) => {
                let key = RunId::Task(run.clone());
                assert!(
                    !start_list.iter().any(|(seen, _)| *seen == key),
                    "{key} started twice"
                );
                start_list.push((key, index));
            }
            FeedEvent::WorkflowRun(WorkflowRunEvent::Started { run_id: run, .. }) => {
                let key = RunId::Workflow(run.clone());
                assert!(
                    !start_list.iter().any(|(seen, _)| *seen == key),
                    "{key} started twice"
                );
                start_list.push((key, index));
            }
            FeedEvent::TaskRun(TaskRunEvent::Ended { run_id: run, .. }) => {
                let key = RunId::Task(run.clone());
                assert!(
                    !end_list.iter().any(|(seen, _)| *seen == key),
                    "{key} ended twice"
                );
                end_list.push((key, index));
            }
            FeedEvent::WorkflowRun(WorkflowRunEvent::Ended { run_id: run, .. }) => {
                let key = RunId::Workflow(run.clone());
                assert!(
                    !end_list.iter().any(|(seen, _)| *seen == key),
                    "{key} ended twice"
                );
                end_list.push((key, index));
            }
            FeedEvent::TaskRun(TaskRunEvent::AttemptSuperseded { .. })
            | FeedEvent::WorkflowRun(_)
            | FeedEvent::ChildProcessIncident { .. }
            | FeedEvent::ScheduleFireRefused { .. }
            | FeedEvent::HeldCallRefused { .. }
            | FeedEvent::TaskPlacementChanged { .. } => {}
        }
    }
    let started: HashSet<RunId> = start_list.iter().map(|(key, _)| key.clone()).collect();
    let ended: HashSet<RunId> = end_list.iter().map(|(key, _)| key.clone()).collect();
    assert_eq!(started, ended, "started and ended runs differ");
    for (key, at) in &start_list {
        let end_at = end_list
            .iter()
            .find(|(seen, _)| seen == key)
            .map(|(_, index)| *index)
            .unwrap_or_else(|| panic!("missing end of {key}"));
        assert!(*at < end_at, "{key} ended before it started in the feed");
    }
    started
}

/// The event type name as the Python notice handler records it (`type(event).__name__`).
pub fn feed_event_type_name(event: &FeedEvent) -> &'static str {
    match event {
        FeedEvent::TaskRun(task) => match task {
            TaskRunEvent::Sent { .. } => "TaskRunSentEvent",
            TaskRunEvent::Ended { .. } => "TaskRunEndedEvent",
            TaskRunEvent::AttemptSuperseded { .. } => "AttemptSupersededEvent",
        },
        FeedEvent::WorkflowRun(workflow) => match workflow {
            WorkflowRunEvent::Started { .. } => "WorkflowRunStartedEvent",
            WorkflowRunEvent::Ended { .. } => "WorkflowRunEndedEvent",
            WorkflowRunEvent::SignalAccepted { .. } => "SignalAcceptedEvent",
            WorkflowRunEvent::SignalConsumed { .. } => "SignalConsumedEvent",
            WorkflowRunEvent::SignalNotConsumedAtEnd { .. } => "SignalNotConsumedAtEndEvent",
            WorkflowRunEvent::WakeUpEnded { .. } => "WakeUpEndedEvent",
            WorkflowRunEvent::StateChanged { .. } => "WorkflowRunStateChangedEvent",
            WorkflowRunEvent::Quarantined { .. } => "WorkflowRunQuarantinedEvent",
            WorkflowRunEvent::CommandApplied { .. } => "CommandAppliedEvent",
            WorkflowRunEvent::EndRequested { .. } => "EndRequestedEvent",
            WorkflowRunEvent::EndHookNotStarted { .. } => "EndHookNotStartedEvent",
            WorkflowRunEvent::StepRecorded { .. } => "StepRecordedEvent",
            WorkflowRunEvent::ChildStepKeptRunning { .. } => "ChildStepKeptRunningEvent",
            WorkflowRunEvent::DuplicateInboxItemDropped { .. } => "DuplicateInboxItemDroppedEvent",
            WorkflowRunEvent::VersionMoved { .. } => "VersionMovedEvent",
            WorkflowRunEvent::VersionMoveRefused { .. } => "VersionMoveRefusedEvent",
        },
        FeedEvent::ChildProcessIncident { .. } => "ChildProcessIncidentEvent",
        FeedEvent::ScheduleFireRefused { .. } => "ScheduleFireRefusedEvent",
        FeedEvent::HeldCallRefused { .. } => "HeldCallRefusedEvent",
        FeedEvent::TaskPlacementChanged { .. } => "TaskPlacementChangedEvent",
    }
}

/// The run id of a feed event, when the event has one.
pub fn feed_event_run_text(event: &FeedEvent) -> Option<String> {
    match event {
        FeedEvent::TaskRun(task) => Some(match task {
            TaskRunEvent::Sent { run_id: run, .. }
            | TaskRunEvent::Ended { run_id: run, .. }
            | TaskRunEvent::AttemptSuperseded { run_id: run, .. } => run.to_string(),
        }),
        FeedEvent::WorkflowRun(workflow) => Some(match workflow {
            WorkflowRunEvent::Started { run_id: run, .. }
            | WorkflowRunEvent::Ended { run_id: run, .. }
            | WorkflowRunEvent::SignalAccepted { run_id: run, .. }
            | WorkflowRunEvent::SignalConsumed { run_id: run, .. }
            | WorkflowRunEvent::SignalNotConsumedAtEnd { run_id: run, .. }
            | WorkflowRunEvent::WakeUpEnded { run_id: run, .. }
            | WorkflowRunEvent::StateChanged { run_id: run, .. }
            | WorkflowRunEvent::Quarantined { run_id: run, .. }
            | WorkflowRunEvent::CommandApplied { run_id: run, .. }
            | WorkflowRunEvent::EndRequested { run_id: run, .. }
            | WorkflowRunEvent::EndHookNotStarted { run_id: run, .. }
            | WorkflowRunEvent::StepRecorded { run_id: run, .. }
            | WorkflowRunEvent::ChildStepKeptRunning { run_id: run, .. }
            | WorkflowRunEvent::DuplicateInboxItemDropped { run_id: run, .. }
            | WorkflowRunEvent::VersionMoved { run_id: run, .. }
            | WorkflowRunEvent::VersionMoveRefused { run_id: run, .. } => run.to_string(),
        }),
        FeedEvent::ChildProcessIncident { .. }
        | FeedEvent::ScheduleFireRefused { .. }
        | FeedEvent::HeldCallRefused { .. }
        | FeedEvent::TaskPlacementChanged { .. } => None,
    }
}

/// The notices that the recording handler wrote, as `(event type, run id)` with a count.
pub fn notice_counts(path: &std::path::Path) -> BTreeMap<(String, String), usize> {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("read notices {}: {error}", path.display()));
    let mut counted = BTreeMap::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let (kind, run) = line
            .split_once(' ')
            .unwrap_or_else(|| panic!("malformed notice line {line:?}"));
        if run != "-" {
            *counted
                .entry((kind.to_owned(), run.to_owned()))
                .or_insert(0) += 1;
        }
    }
    counted
}

// ---------------------------------------------------------------------------------------------------------------------
// OBS-02: live check views
// ---------------------------------------------------------------------------------------------------------------------

pub type CheckRow = (CheckProblemCode, &'static str, String, String);

pub fn severity_text(severity: CheckSeverity) -> &'static str {
    match severity {
        CheckSeverity::Problem => "PROBLEM",
        CheckSeverity::Finding => "FINDING",
    }
}

fn check_row(problem: &ConfigProblem) -> CheckRow {
    (
        problem.code,
        severity_text(problem.severity),
        problem.subject.text.clone(),
        problem.detail.clone(),
    )
}

/// The problems of the live check that name the server, as (code, severity, subject, detail).
pub fn server_problems(checked: &LiveCheckAnswer) -> Vec<CheckRow> {
    match checked {
        LiveCheckAnswer::LiveCheckPassed { .. } => Vec::new(),
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => problems
            .iter()
            .chain(findings.iter())
            .filter(|problem| problem.subject.text == "server")
            .map(check_row)
            .collect(),
    }
}

/// The problems of the live check that do not name the server, in the order of the check.
pub fn program_problem_rows(checked: &LiveCheckAnswer) -> Vec<CheckRow> {
    match checked {
        LiveCheckAnswer::LiveCheckPassed { .. } => Vec::new(),
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => problems
            .iter()
            .chain(findings.iter())
            .filter(|problem| problem.subject.text != "server")
            .map(check_row)
            .collect(),
    }
}

/// The waiting-work-on-an-unserved-route problems by route subject (`queue default ISOLATED`).
pub fn route_problems(checked: &LiveCheckAnswer) -> BTreeMap<String, ConfigProblem> {
    let mut found = BTreeMap::new();
    if let LiveCheckAnswer::LiveCheckReport {
        problems, findings, ..
    } = checked
    {
        for problem in problems.iter().chain(findings) {
            if problem.subject.text != "server"
                && problem.code == CheckProblemCode::WaitingWorkOnUnservedRoute
            {
                let _previous = found.insert(problem.subject.text.clone(), problem.clone());
            }
        }
    }
    found
}

// ---------------------------------------------------------------------------------------------------------------------
// OBS-03: the OTLP collector stand-in and span parser
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttributeValue {
    Text(String),
    Int(i64),
}

impl AttributeValue {
    pub fn text(&self) -> String {
        match self {
            AttributeValue::Text(text) => text.clone(),
            AttributeValue::Int(number) => number.to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectedEvent {
    pub name: String,
    pub attributes: BTreeMap<String, AttributeValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectedSpan {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub name: String,
    pub attributes: BTreeMap<String, AttributeValue>,
    pub events: Vec<CollectedEvent>,
}

#[derive(Debug, Clone)]
enum WireValue {
    Varint(u64),
    Bytes(Vec<u8>),
}

fn varint(data: &[u8], at: &mut usize) -> u64 {
    let mut shift = 0_u32;
    let mut value = 0_u64;
    loop {
        let byte = data[*at];
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
}

fn fields(data: &[u8]) -> Vec<(u64, u8, WireValue)> {
    let mut at = 0_usize;
    let mut found = Vec::new();
    while at < data.len() {
        let key = varint(data, &mut at);
        let number = key >> 3;
        let wire = (key & 7) as u8;
        let value = match wire {
            0 => WireValue::Varint(varint(data, &mut at)),
            2 => {
                let length = varint(data, &mut at) as usize;
                let value = data[at..at + length].to_vec();
                at += length;
                WireValue::Bytes(value)
            }
            1 => {
                let value = data[at..at + 8].to_vec();
                at += 8;
                WireValue::Bytes(value)
            }
            5 => {
                let value = data[at..at + 4].to_vec();
                at += 4;
                WireValue::Bytes(value)
            }
            other => panic!("protobuf wire type {other}"),
        };
        found.push((number, wire, value));
    }
    found
}

fn attribute_of(entry: &[u8]) -> (String, AttributeValue) {
    let mut key = String::new();
    let mut value: Option<AttributeValue> = None;
    for (number, _, content) in fields(entry) {
        match (number, content) {
            (1, WireValue::Bytes(bytes)) => {
                key = String::from_utf8_lossy(&bytes).into_owned();
            }
            (2, WireValue::Bytes(bytes)) => {
                for (vnumber, _, vcontent) in fields(&bytes) {
                    match (vnumber, vcontent) {
                        (1, WireValue::Bytes(text)) => {
                            value = Some(AttributeValue::Text(
                                String::from_utf8_lossy(&text).into_owned(),
                            ));
                        }
                        (3, WireValue::Varint(number)) => {
                            value = Some(AttributeValue::Int(number as i64));
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    (key, value.unwrap_or(AttributeValue::Text(String::new())))
}

fn hex_of(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn event_of(event: &[u8]) -> CollectedEvent {
    let mut name = String::new();
    let mut attributes = BTreeMap::new();
    for (number, _, content) in fields(event) {
        match (number, content) {
            (2, WireValue::Bytes(bytes)) => name = String::from_utf8_lossy(&bytes).into_owned(),
            (3, WireValue::Bytes(bytes)) => {
                let (key, value) = attribute_of(&bytes);
                let _previous = attributes.insert(key, value);
            }
            _ => {}
        }
    }
    CollectedEvent { name, attributes }
}

fn span_of(span: &[u8]) -> CollectedSpan {
    let mut trace_id = String::new();
    let mut span_id = String::new();
    let mut parent_span_id = String::new();
    let mut name = String::new();
    let mut attributes = BTreeMap::new();
    let mut events = Vec::new();
    for (number, _, content) in fields(span) {
        match (number, content) {
            (1, WireValue::Bytes(bytes)) => trace_id = hex_of(&bytes),
            (2, WireValue::Bytes(bytes)) => span_id = hex_of(&bytes),
            (4, WireValue::Bytes(bytes)) => parent_span_id = hex_of(&bytes),
            (5, WireValue::Bytes(bytes)) => name = String::from_utf8_lossy(&bytes).into_owned(),
            (9, WireValue::Bytes(bytes)) => {
                let (key, value) = attribute_of(&bytes);
                let _previous = attributes.insert(key, value);
            }
            (11, WireValue::Bytes(bytes)) => events.push(event_of(&bytes)),
            _ => {}
        }
    }
    CollectedSpan {
        trace_id,
        span_id,
        parent_span_id,
        name,
        attributes,
        events,
    }
}

/// Every span of one OTLP ExportTraceServiceRequest body.
pub fn spans_of(body: &[u8]) -> Vec<CollectedSpan> {
    let mut spans = Vec::new();
    for (number, _, resource) in fields(body) {
        if number != 1 {
            continue;
        }
        let WireValue::Bytes(resource) = resource else {
            continue;
        };
        for (rnumber, _, scope) in fields(&resource) {
            if rnumber != 2 {
                continue;
            }
            let WireValue::Bytes(scope) = scope else {
                continue;
            };
            for (snumber, _, span) in fields(&scope) {
                if snumber == 2
                    && let WireValue::Bytes(span) = span
                {
                    spans.push(span_of(&span));
                }
            }
        }
    }
    spans
}

/// A local collector stand-in on 127.0.0.1 with appended POST bodies.
pub struct Collector {
    endpoint: String,
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Collector {
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn spans(&self) -> Vec<CollectedSpan> {
        let bodies = match self.bodies.lock() {
            Ok(guard) => guard.clone(),
            Err(poison) => poison.into_inner().clone(),
        };
        bodies.iter().flat_map(|body| spans_of(body)).collect()
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _joined = thread.join();
        }
    }
}

fn handle_collector_connection(mut stream: TcpStream, bodies: Arc<Mutex<Vec<Vec<u8>>>>) {
    let _timeout = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut data: Vec<u8> = Vec::new();
    let mut buffer = [0_u8; 4096];
    let header_end = loop {
        if let Some(pos) = data.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
        match std::io::Read::read(&mut stream, &mut buffer) {
            Ok(0) => return,
            Ok(count) => data.extend_from_slice(&buffer[..count]),
            Err(_) => return,
        }
    };
    let head = String::from_utf8_lossy(&data[..header_end]);
    let mut content_length = None;
    for line in head.split("\r\n") {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse::<usize>().ok();
        }
    }
    let length = content_length.unwrap_or(0);
    let total = header_end + length;
    while data.len() < total {
        match std::io::Read::read(&mut stream, &mut buffer) {
            Ok(0) => break,
            Ok(count) => data.extend_from_slice(&buffer[..count]),
            Err(_) => break,
        }
    }
    if data.len() >= total {
        let body = data[header_end..total].to_vec();
        match bodies.lock() {
            Ok(mut guard) => guard.push(body),
            Err(poison) => poison.into_inner().push(body),
        }
    }
    let _written = std::io::Write::write_all(
        &mut stream,
        b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    );
    let _flushed = std::io::Write::flush(&mut stream);
}

/// Start a local collector on 127.0.0.1 with an ephemeral port.
pub fn start_collector() -> Collector {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the collector");
    let address: SocketAddr = listener.local_addr().expect("collector address");
    listener
        .set_nonblocking(true)
        .expect("nonblocking collector listener");
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let shutdown = Arc::new(AtomicBool::new(false));
    let bodies_thread = Arc::clone(&bodies);
    let shutdown_thread = Arc::clone(&shutdown);
    let accept_thread = thread::spawn(move || {
        while !shutdown_thread.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let bodies = Arc::clone(&bodies_thread);
                    let _connection = thread::spawn(move || {
                        handle_collector_connection(stream, bodies);
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });
    Collector {
        endpoint: format!("http://{address}/v1/traces"),
        bodies,
        shutdown,
        thread: Some(accept_thread),
    }
}

/// Wait until the collector holds at least `count` spans, up to `bound`.
pub async fn wait_for_spans(
    collector: &Collector,
    count: usize,
    bound: Duration,
) -> Vec<CollectedSpan> {
    let read = async || {
        let spans = collector.spans();
        (spans.len() >= count).then_some(spans)
    };
    wait_until(
        read,
        bound,
        &format!("{count} exported spans at the collector"),
    )
    .await
}
