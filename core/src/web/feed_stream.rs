//! The live event stream of the web: `GET /api/events`, in the text form of
//! server-sent events.
//!
//! The source is the feed (a position read with no registration). The stream
//! carries ids, codes and positions only: the position of an event, its
//! kind, subject and other ids, code, detail, number and time. It carries no
//! user value and no reason text.
//!
//! One response is one bounded window, not an endless body. The framework
//! neutral handler collects a response whole, so a window ends after its
//! first events or after `StreamLimits::window_wait`, and its `retry:` line
//! tells the client when to ask again with `after=<last id>`. A window holds
//! at most 1,000 events and may start and end inside a group. Its frames are
//! one per group (the events of the group that the window holds); the `id:`
//! of a frame is the position of the last event of the frame, so a client that
//! saves the last id and crashes resumes at the next event. A request with no
//! `after` answers the current position at once and waits for nothing: the
//! client starts from it, and misses no event.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use axum::extract::{RawQuery, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use serde::Serialize;

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::connected::ListenerAccess;
use perennial_core_store::broker::core_rows::{column, read_on, StatementLog};
use perennial_core_store::broker::outbox::CallerCommandKind;
use perennial_core_store::feed::packed::PackedEvent;
use perennial_core_store::feed::position::{FeedPosition, FeedPositionTextError};
use perennial_core_store::feed::reader::{
    check_window_position, current_position, decode_groups, window_events, Doorbell, DoorbellWatch,
    FeedFactsError, FeedReadError, PositionedEvent, WindowBounds,
};

use super::app::{open_pools_of, WebState};
use super::common::{ApiCode, ApiError, QueryValues};
use super::time_text::{utc, RunIdView};

/// The `retry:` of a window that carried groups: ask again at once.
pub(crate) const STREAM_RETRY_AFTER_GROUPS_MS: u32 = 100;

/// The `retry:` of a window that carried none.
pub(crate) const STREAM_RETRY_WHEN_IDLE_MS: u32 = 1_000;

/// The bounds of the event windows of one handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamLimits {
    /// The longest that one window waits for its first group.
    pub window_wait: Duration,
    /// How often a waiting window reads the feed when no doorbell rings (the
    /// listener is down). A waiting window reads at once at a doorbell notice.
    /// A viewer is a person: a second is fast enough as the fallback, and it
    /// keeps the reads of many viewers small.
    pub poll_interval: Duration,
    /// The most windows that wait at the same time. Each waiting window
    /// polls the feed once per `poll_interval`; past this bound a request is
    /// refused with 503 `STREAM_LIMIT_REACHED`.
    pub windows_maximum: usize,
}

impl StreamLimits {
    pub(crate) const DESIGN: StreamLimits = StreamLimits {
        window_wait: Duration::from_secs(20),
        poll_interval: Duration::from_secs(1),
        windows_maximum: 64,
    };
}

const STREAM_PARAMETERS: &[&str] = &["after"];

static READ_WINDOW: TypedStatement = TypedStatement::new(
    "web_feed_window",
    "WITH c AS MATERIALIZED ( \
         SELECT dropped_below, next_position FROM perennial.perennial_feed_counter), \
     w AS MATERIALIZED ( \
         SELECT e.position, e.event_count, \
                sum(e.event_count) OVER (ORDER BY e.position) AS running \
         FROM c CROSS JOIN LATERAL ( \
             SELECT position, event_count FROM perennial.perennial_feed_events \
             WHERE position >= $1 AND NOT (c.dropped_below > $1) \
             ORDER BY position LIMIT $2) e) \
     SELECT c.dropped_below, c.next_position, g.position, g.sequenced_at, \
            g.event_count, g.events \
     FROM (SELECT 1) AS one \
     LEFT JOIN c ON true \
     LEFT JOIN LATERAL ( \
         SELECT e.position, e.sequenced_at, e.event_count, e.events \
         FROM w JOIN perennial.perennial_feed_events e ON e.position = w.position \
         WHERE w.running - w.event_count < $3) g ON true \
     ORDER BY g.position",
    &[
        ParameterType::Int8,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// One event of a group, as ids and codes.
#[derive(Debug, Serialize)]
pub(crate) struct EventView {
    pub(super) kind: &'static str,
    /// The run that the event is about. `None`: it is about no run.
    pub(super) subject: Option<RunIdView>,
    /// The other run of the event: the run that owns, sent, started or was
    /// the source of the subject. `None`: there is none.
    pub(super) other: Option<RunIdView>,
    pub(super) code: i16,
    pub(super) detail: i16,
    pub(super) number: i64,
    #[serde(serialize_with = "utc")]
    pub(super) at: DateTime<Utc>,
}

/// The events of one group that a window holds. `position` is the position of
/// the last of those events.
#[derive(Debug, Serialize)]
pub(crate) struct GroupView {
    pub(super) position: String,
    #[serde(serialize_with = "utc")]
    pub(super) sequenced_at: DateTime<Utc>,
    pub(super) events: Vec<EventView>,
}

/// The name of a feed event kind.
pub(crate) const fn kind_text(kind: FeedEventKind) -> &'static str {
    match kind {
        FeedEventKind::TaskRunSent => "TASK_RUN_SENT",
        FeedEventKind::TaskRunEnded => "TASK_RUN_ENDED",
        FeedEventKind::AttemptSuperseded => "ATTEMPT_SUPERSEDED",
        FeedEventKind::WorkflowRunStarted => "WORKFLOW_RUN_STARTED",
        FeedEventKind::SignalReceived => "SIGNAL_RECEIVED",
        FeedEventKind::WakeUpEnded => "WAKE_UP_ENDED",
        FeedEventKind::WorkflowRunEvent => "WORKFLOW_RUN_EVENT",
        FeedEventKind::ChildProcessIncident => "CHILD_PROCESS_INCIDENT",
        FeedEventKind::ScheduleFireRefused => "SCHEDULE_FIRE_REFUSED",
        FeedEventKind::HeldCallRefused => "HELD_CALL_REFUSED",
        FeedEventKind::TaskPlacementChanged => "TASK_PLACEMENT_CHANGED",
    }
}

/// The run that `event` is about.
fn subject_run(event: &PackedEvent) -> Option<RunIdView> {
    match event.kind {
        FeedEventKind::TaskRunSent
        | FeedEventKind::TaskRunEnded
        | FeedEventKind::AttemptSuperseded
        | FeedEventKind::TaskPlacementChanged => event.subject.map(RunIdView::Task),
        FeedEventKind::WorkflowRunStarted
        | FeedEventKind::SignalReceived
        | FeedEventKind::WakeUpEnded
        | FeedEventKind::WorkflowRunEvent => event.subject.map(RunIdView::Workflow),
        // The subject of a refused held call is the id of the call.
        FeedEventKind::ChildProcessIncident
        | FeedEventKind::ScheduleFireRefused
        | FeedEventKind::HeldCallRefused => None,
    }
}

/// The other run of `event`: a workflow run, except the task run that sent a
/// task run or started a workflow run (the code of those events is the origin
/// of the subject).
fn other_run(event: &PackedEvent) -> Option<RunIdView> {
    let by_a_task_run = match event.kind {
        FeedEventKind::TaskRunSent => {
            TaskRunOrigin::from_db_code(event.code) == Some(TaskRunOrigin::SentByTaskRun)
        }
        FeedEventKind::WorkflowRunStarted => {
            WorkflowOrigin::from_db_code(event.code) == Some(WorkflowOrigin::StartedByTaskRun)
        }
        FeedEventKind::TaskRunEnded
        | FeedEventKind::AttemptSuperseded
        | FeedEventKind::SignalReceived
        | FeedEventKind::WakeUpEnded
        | FeedEventKind::WorkflowRunEvent
        | FeedEventKind::ChildProcessIncident
        | FeedEventKind::ScheduleFireRefused
        | FeedEventKind::TaskPlacementChanged => false,
        FeedEventKind::HeldCallRefused => matches!(
            CallerCommandKind::from_db_code(event.code),
            Some(CallerCommandKind::TaskSend | CallerCommandKind::TaskRerun)
        ),
    };
    event.other.map(match by_a_task_run {
        true => RunIdView::Task,
        false => RunIdView::Workflow,
    })
}

impl From<&PackedEvent> for EventView {
    fn from(event: &PackedEvent) -> Self {
        Self {
            kind: kind_text(event.kind),
            subject: subject_run(event),
            other: other_run(event),
            code: event.code,
            detail: event.detail,
            number: event.number,
            at: event.at,
        }
    }
}

fn window_error(error: &FeedReadError) -> ApiError {
    match error {
        FeedReadError::PositionAheadOfFeed { .. } | FeedReadError::PositionPastGroupEnd { .. } => {
            ApiError::conflict(ApiCode::FeedPositionAheadOfReader, error.to_string())
        }
        FeedReadError::Gap { .. } => ApiError::conflict(ApiCode::FeedGap, error.to_string()),
        FeedReadError::Statement(failure) => {
            match perennial_core_store::broker::error::is_retryable_statement_failure(failure) {
                true => ApiError::unavailable(error.to_string()),
                false => ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ApiCode::ReadFailed,
                    error.to_string(),
                ),
            }
        }
        FeedReadError::ReaderNotRegistered { .. }
        | FeedReadError::GroupUndecodable { .. }
        | FeedReadError::Unreadable(_)
        | FeedReadError::StoredPositionNegative(_) => ApiError::stored_row("feed window", error),
    }
}

/// What one read of the feed found.
enum Window {
    Events(Vec<PositionedEvent>),
    Nothing,
}

async fn read_window(pool: &CorePool, after: FeedPosition) -> Result<Window, FeedReadError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FeedReadError::Statement(StatementFailure::NotSent {
                statement: READ_WINDOW.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let window = WindowBounds::after(after);
    let bound = READ_WINDOW
        .bind()
        .value(&window.first_group)
        .value(&window.page_rows)
        .value(&window.events_wanted)
        .finish();
    let rows = read_on(&mut connection, StatementLog::Off, &bound, deadline)
        .await
        .map_err(FeedReadError::Statement)?;
    let first = rows.first().ok_or(RowDecodeError::NoRow {
        statement: READ_WINDOW.name(),
    })?;
    let dropped_below: Option<i64> = column(first, &READ_WINDOW, "dropped_below")?;
    let next_position: Option<i64> = column(first, &READ_WINDOW, "next_position")?;
    let current = next_position.map_or(0, |next_position| next_position - 1);
    check_window_position(after, dropped_below, current)?;
    let events = window_events(after, decode_groups(&rows, &READ_WINDOW)?)?;
    Ok(match events.is_empty() {
        true => Window::Nothing,
        false => Window::Events(events),
    })
}

/// The frames of a window: the events of each group that the window holds,
/// with the position of the last of them. Pure.
fn group_views(events: &[PositionedEvent]) -> Result<Vec<GroupView>, ApiError> {
    let mut views: Vec<(i64, GroupView)> = Vec::new();
    for item in events {
        let group = item.position.group();
        let text = item
            .position
            .to_text()
            .map_err(|error| ApiError::stored_row("feed position", &error))?;
        match views.last_mut() {
            Some((last_group, view)) if *last_group == group => {
                view.position = text;
                view.events.push(EventView::from(&item.event));
            }
            Some(_) | None => views.push((
                group,
                GroupView {
                    position: text,
                    sequenced_at: item.sequenced_at,
                    events: vec![EventView::from(&item.event)],
                },
            )),
        }
    }
    Ok(views.into_iter().map(|(_, view)| view).collect())
}

/// One event of the text form: the optional id, the name, the JSON data,
/// streamed directly into one pre-sized buffer.
fn frame(id: Option<&str>, name: &str, data: &impl Serialize) -> Result<String, ApiError> {
    let header_len = id.map_or(0, |id| 5 + id.len()) + 8 + name.len() + 6 + 2;
    let mut buf = Vec::with_capacity(header_len + 128);
    if let Some(id) = id {
        buf.extend_from_slice(b"id: ");
        buf.extend_from_slice(id.as_bytes());
        buf.push(b'\n');
    }
    buf.extend_from_slice(b"event: ");
    buf.extend_from_slice(name.as_bytes());
    buf.extend_from_slice(b"\ndata: ");
    serde_json::to_writer(&mut buf, data)
        .map_err(|error| ApiError::stored_row("stream frame", &error))?;
    buf.extend_from_slice(b"\n\n");
    String::from_utf8(buf).map_err(|error| ApiError::stored_row("stream frame", &error))
}

#[derive(Serialize)]
struct PositionView<'position> {
    position: &'position str,
}

fn stream_response(body: String) -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/event-stream; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
        .into_response()
}

/// The answer of a request with no `after`: the current position.
async fn start_here(pool: &CorePool) -> Result<Response, ApiError> {
    let position = current_position(pool, StatementLog::Off)
        .await
        .map_err(|error| facts_error(&error))?;
    let text = position
        .to_text()
        .map_err(|error| ApiError::stored_row("feed position", &error))?;
    let body = format!(
        "retry: {STREAM_RETRY_AFTER_GROUPS_MS}\n{}",
        frame(Some(&text), "position", &PositionView { position: &text })?
    );
    Ok(stream_response(body))
}

fn facts_error(error: &FeedFactsError) -> ApiError {
    match error {
        FeedFactsError::Statement(failure) => {
            match perennial_core_store::broker::error::is_retryable_statement_failure(failure) {
                true => ApiError::unavailable(error.to_string()),
                false => ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ApiCode::ReadFailed,
                    error.to_string(),
                ),
            }
        }
        FeedFactsError::Unreadable(_) | FeedFactsError::StoredPositionNegative(_) => {
            ApiError::stored_row("feed position", error)
        }
    }
}

/// Waits up to `limits.window_wait` for the first events after `after`.
///
/// The window subscribes to the feed doorbell on the process listener first,
/// and reads again at each notice. It reads every `limits.poll_interval` too:
/// that is the whole cadence when the listener is down.
async fn wait_for_groups(
    pool: &CorePool,
    doorbell: &Doorbell<'_>,
    after: FeedPosition,
    limits: StreamLimits,
) -> Result<Window, FeedReadError> {
    let until = Instant::now() + limits.window_wait;
    let mut watch = DoorbellWatch::subscribe(doorbell, limits.window_wait).await;
    loop {
        match read_window(pool, after).await? {
            Window::Events(events) => return Ok(Window::Events(events)),
            Window::Nothing => {
                let left = until.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Ok(Window::Nothing);
                }
                watch = watch.wait(left.min(limits.poll_interval)).await;
            }
        }
    }
}

fn groups_body(groups: &[GroupView]) -> Result<String, ApiError> {
    let mut body = format!("retry: {STREAM_RETRY_AFTER_GROUPS_MS}\n");
    for group in groups {
        body.push_str(&frame(Some(&group.position), "group", group)?);
    }
    Ok(body)
}

fn parse_after(text: &str) -> Result<FeedPosition, ApiError> {
    FeedPosition::parse(text).map_err(|error| match error {
        FeedPositionTextError::Form(_) | FeedPositionTextError::Negative { .. } => {
            ApiError::invalid(format!("after is not a feed position: {error}"))
        }
    })
}

/// `GET /api/events`.
///
/// Errors: 400 for an unknown parameter or an `after` that is no position;
/// 409 `FEED_POSITION_AHEAD` and `FEED_GAP`; 503
/// `STREAM_LIMIT_REACHED` at `windows_maximum` waiting windows.
pub(crate) async fn events(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Response, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(STREAM_PARAMETERS)?;
    let after = query.last("after").map(parse_after).transpose()?;
    let connected = state.connect().await?;
    let pools = open_pools_of(&connected)?;
    let pool = pools.main();
    let Some(after) = after else {
        return start_here(pool).await;
    };
    let _seat = state.stream_windows.try_acquire().map_err(|_| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ApiCode::StreamLimitReached,
            format!(
                "{} event windows are waiting; ask again later",
                state.stream_limits.windows_maximum
            ),
        )
    })?;
    let doorbell = match connected.listener() {
        ListenerAccess::Listener(listener) => Doorbell::ProcessListener(listener),
        ListenerAccess::NoListener => Doorbell::PollOnly,
    };
    let window = wait_for_groups(pool, &doorbell, after, state.stream_limits)
        .await
        .map_err(|error| window_error(&error))?;
    match window {
        Window::Events(events) => Ok(stream_response(groups_body(&group_views(&events)?)?)),
        Window::Nothing => {
            let text = after
                .to_text()
                .map_err(|error| ApiError::stored_row("feed position", &error))?;
            let body = format!("retry: {STREAM_RETRY_WHEN_IDLE_MS}\n: no event after {text}\n\n");
            Ok(stream_response(body))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_has_its_own_name() {
        let names: std::collections::HashSet<_> = FeedEventKind::ALL
            .iter()
            .map(|kind| kind_text(*kind))
            .collect();
        assert_eq!(names.len(), FeedEventKind::ALL.len());
    }

    /// The JSON ids of an event of `kind` with the code `code`: its subject and
    /// the other run.
    fn ids(kind: FeedEventKind, code: i16) -> (serde_json::Value, serde_json::Value) {
        let event = PackedEvent {
            other: Some(Uuid::from_u128(2)),
            code,
            ..event_of(kind, Uuid::from_u128(1), Utc::now())
        };
        let json = serde_json::to_value(EventView::from(&event)).expect("the event serializes");
        (json["subject"].clone(), json["other"].clone())
    }

    #[test]
    fn an_event_names_each_run_in_the_form_of_its_kind() {
        let task = |number: u128| task_run_text(Uuid::from_u128(number)).expect("a task run id");
        let workflow =
            |number: u128| workflow_run_text(Uuid::from_u128(number)).expect("a workflow run id");
        let by_a_task = TaskRunOrigin::SentByTaskRun.to_db_code();
        let by_a_step = TaskRunOrigin::WorkflowStep.to_db_code();
        let started_by_a_task = WorkflowOrigin::StartedByTaskRun.to_db_code();
        let started_by_a_run = WorkflowOrigin::DurableStart.to_db_code();

        assert_eq!(
            ids(FeedEventKind::TaskRunSent, by_a_task),
            (task(1).into(), task(2).into())
        );
        assert_eq!(
            ids(FeedEventKind::TaskRunSent, by_a_step),
            (task(1).into(), workflow(2).into())
        );
        assert_eq!(
            ids(FeedEventKind::WorkflowRunStarted, started_by_a_task),
            (workflow(1).into(), task(2).into())
        );
        assert_eq!(
            ids(FeedEventKind::WorkflowRunStarted, started_by_a_run),
            (workflow(1).into(), workflow(2).into())
        );
        assert_eq!(
            ids(FeedEventKind::SignalReceived, by_a_task),
            (workflow(1).into(), workflow(2).into()),
            "the code of a signal is no origin"
        );
    }

    #[test]
    fn a_frame_has_its_id_its_name_and_one_json_line() {
        let text = frame(Some("pos"), "group", &PositionView { position: "p" }).expect("frame");
        assert_eq!(
            text,
            "id: pos\nevent: group\ndata: {\"position\":\"p\"}\n\n"
        );
    }

    #[test]
    fn an_after_that_is_no_position_is_refused() {
        assert_eq!(
            parse_after("nonsense").expect_err("refused").code(),
            ApiCode::InvalidInput
        );
    }

    // ---- the window with its listener down ----

    use crate::web::time_text::{task_run_text, workflow_run_text};
    use perennial_core_store::broker::process_listener::ProcessListener;
    use perennial_core_store::feed::sequencer::{sequence_until_idle, SequenceBatch};
    use perennial_core_store::feed::support::{event_of, write_group};
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
    use uuid::Uuid;

    const POLL_LIMITS: StreamLimits = StreamLimits {
        window_wait: Duration::from_secs(8),
        poll_interval: Duration::from_millis(100),
        windows_maximum: 1,
    };

    /// Writes one group after `delay` and moves it into the feed.
    async fn move_one_group_after(fx: &TaskSendFixture, delay: Duration) {
        tokio::time::sleep(delay).await;
        let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
        write_group(
            &client,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        let moved = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
            .await
            .expect("the sequencer");
        assert_eq!(moved.groups_moved, 1);
    }

    #[tokio::test]
    async fn a_listener_that_cannot_start_leaves_the_window_to_its_poll() {
        let fx = TaskSendFixture::new().await;
        let after = current_position(&fx.core, StatementLog::Off)
            .await
            .expect("the position");
        let listener = ProcessListener::without_session_url();
        let doorbell = Doorbell::ProcessListener(&listener);
        let started = Instant::now();

        let (window, ()) = tokio::join!(
            wait_for_groups(&fx.core, &doorbell, after, POLL_LIMITS),
            move_one_group_after(&fx, Duration::from_millis(300))
        );

        let Window::Events(events) = window.expect("the window reads") else {
            panic!("the poll found the group");
        };
        assert_eq!(events.len(), 1);
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(300), "{waited:?}");
        assert!(waited < POLL_LIMITS.window_wait, "{waited:?}");
    }

    #[tokio::test]
    async fn a_listener_that_cannot_start_gives_no_doorbell_and_the_window_polls_only() {
        let listener = ProcessListener::without_session_url();

        let watch = DoorbellWatch::subscribe(
            &Doorbell::ProcessListener(&listener),
            POLL_LIMITS.window_wait,
        )
        .await;
        let no_listener =
            DoorbellWatch::subscribe(&Doorbell::PollOnly, POLL_LIMITS.window_wait).await;

        assert!(matches!(watch, DoorbellWatch::PollingOnly));
        assert!(matches!(no_listener, DoorbellWatch::PollingOnly));
    }

    #[tokio::test]
    async fn a_window_with_its_listener_down_and_no_group_ends_at_its_wait_with_nothing() {
        let fx = TaskSendFixture::new().await;
        let after = current_position(&fx.core, StatementLog::Off)
            .await
            .expect("the position");
        let listener = ProcessListener::without_session_url();
        let limits = StreamLimits {
            window_wait: Duration::from_millis(400),
            poll_interval: Duration::from_millis(100),
            windows_maximum: 1,
        };
        let started = Instant::now();

        let window = wait_for_groups(
            &fx.core,
            &Doorbell::ProcessListener(&listener),
            after,
            limits,
        )
        .await
        .expect("the window reads");

        assert!(matches!(window, Window::Nothing));
        let waited = started.elapsed();
        assert!(waited >= limits.window_wait, "{waited:?}");
        assert!(waited < Duration::from_secs(5), "{waited:?}");
    }

    #[test]
    fn sse_frame_allocates_one_buffer() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let payload = PositionView {
            position: "fp_1234567890",
        };
        let before = alloc_count_of_this_thread();
        let rendered = frame(Some("fp_1234567890"), "position", &payload).expect("frame");
        let allocs = alloc_count_of_this_thread() - before;

        assert_eq!(
            rendered,
            "id: fp_1234567890\nevent: position\ndata: {\"position\":\"fp_1234567890\"}\n\n"
        );
        assert_eq!(
            allocs, 1,
            "SSE frame must allocate 1 buffer (not json + id_line + format!), got {allocs}"
        );
    }
}
