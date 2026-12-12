//! The live event stream of the web: `GET /api/events`, in the text form of
//! server-sent events.
//!
//! The source is the feed (a position read with no registration). The stream
//! carries ids, codes and positions only: a group's position, its events'
//! kind, subject and other ids, code, detail, number and time. It carries no
//! user value and no reason text.
//!
//! One response is one bounded window, not an endless body. The framework
//! neutral handler collects a response whole, so a window ends after its
//! first groups or after `StreamLimits::window_wait`, and its `retry:` line tells
//! the client when to ask again with `after=<last id>`. A request with no
//! `after` answers the current position at once and waits for nothing: the
//! client starts from it, and misses no group.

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
use uuid::Uuid;

use crate::broker::core_rows::{column, query_on, RowDecodeError, StatementLog};
use crate::core::defaults::FEED_PAGE_ROWS;
use crate::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use crate::feed::packed::{decode_group, FeedEventKind, PackedDecodeError, PackedEvent};
use crate::feed::position::{FeedPosition, FeedPositionTextError, NegativePosition};
use crate::feed::reader::{current_position, FeedFactsError};
use crate::feed::FEED_PAGE_EVENTS_MAXIMUM;

use super::app::WebState;
use super::common::{ApiCode, ApiError, QueryValues};
use super::time_text::utc;

/// The `retry:` of a window that carried groups: ask again at once.
pub(crate) const STREAM_RETRY_AFTER_GROUPS_MS: u32 = 100;

/// The `retry:` of a window that carried none.
pub(crate) const STREAM_RETRY_WHEN_IDLE_MS: u32 = 1_000;

/// The bounds of the event windows of one handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamLimits {
    /// The longest that one window waits for its first group.
    pub window_wait: Duration,
    /// How often a waiting window reads the feed. A viewer is a person: a
    /// second is fast enough, and it keeps the reads of many viewers small.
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
         SELECT dropped_below, next_position FROM horsies.horsies_feed_counter), \
     w AS MATERIALIZED ( \
         SELECT e.position, sum(e.event_count) OVER (ORDER BY e.position) AS running \
         FROM c CROSS JOIN LATERAL ( \
             SELECT position, event_count FROM horsies.horsies_feed_events \
             WHERE position >= $1 AND NOT (c.dropped_below > $1) \
             ORDER BY position LIMIT $2) e) \
     SELECT c.dropped_below, c.next_position, g.position, g.sequenced_at, \
            g.event_count, g.events \
     FROM (SELECT 1) AS one \
     LEFT JOIN c ON true \
     LEFT JOIN LATERAL ( \
         SELECT e.position, e.sequenced_at, e.event_count, e.events \
         FROM w JOIN horsies.horsies_feed_events e ON e.position = w.position \
         WHERE w.running <= $3) g ON true \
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
    kind: &'static str,
    subject: Option<Uuid>,
    other: Option<Uuid>,
    code: i16,
    detail: i16,
    number: i64,
    #[serde(serialize_with = "utc")]
    at: DateTime<Utc>,
}

/// One group of the feed: its position and its events.
#[derive(Debug, Serialize)]
pub(crate) struct GroupView {
    position: String,
    #[serde(serialize_with = "utc")]
    sequenced_at: DateTime<Utc>,
    events: Vec<EventView>,
}

/// The name of a feed event kind.
pub(crate) const fn kind_text(kind: FeedEventKind) -> &'static str {
    match kind {
        FeedEventKind::TaskRunSent => "TASK_RUN_SENT",
        FeedEventKind::TaskRunEnded => "TASK_RUN_ENDED",
        FeedEventKind::AttemptSuperseded => "ATTEMPT_SUPERSEDED",
        FeedEventKind::WorkflowRunStarted => "WORKFLOW_RUN_STARTED",
        FeedEventKind::SignalReceived => "SIGNAL_RECEIVED",
        FeedEventKind::SignalConsumed => "SIGNAL_CONSUMED",
        FeedEventKind::WakeUpEnded => "WAKE_UP_ENDED",
        FeedEventKind::WorkflowRunEvent => "WORKFLOW_RUN_EVENT",
        FeedEventKind::ChildProcessIncident => "CHILD_PROCESS_INCIDENT",
        FeedEventKind::ScheduleFireRefused => "SCHEDULE_FIRE_REFUSED",
    }
}

impl From<&PackedEvent> for EventView {
    fn from(event: &PackedEvent) -> Self {
        Self {
            kind: kind_text(event.kind),
            subject: event.subject,
            other: event.other,
            code: event.code,
            detail: event.detail,
            number: event.number,
            at: event.at,
        }
    }
}

/// Why a window of the feed cannot be read.
#[derive(Debug, thiserror::Error)]
enum WindowError {
    /// `after` is above the last group that exists.
    #[error("the position {after} is above the last position of the feed, {current}")]
    AheadOfFeed { after: i64, current: i64 },
    /// Groups after `after` were dropped; `resume_after` is the position to
    /// ask again with.
    #[error("the groups after position {after} were dropped; ask again after {resume_after}")]
    Gap { after: i64, resume_after: String },
    #[error("the group at position {position} does not decode: {source}")]
    Undecodable {
        position: i64,
        #[source]
        source: PackedDecodeError,
    },
    #[error("the feed read failed: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Row(#[from] RowDecodeError),
    #[error(transparent)]
    Negative(#[from] NegativePosition),
    #[error("a position text cannot be made: {0}")]
    Text(#[from] crate::broker::repeat::TextFormError),
}

fn window_error(error: &WindowError) -> ApiError {
    match error {
        WindowError::AheadOfFeed { .. } => {
            ApiError::conflict(ApiCode::FeedPositionAhead, error.to_string())
        }
        WindowError::Gap { .. } => ApiError::conflict(ApiCode::FeedGap, error.to_string()),
        WindowError::Statement(failure) => {
            match crate::broker::error::is_retryable_statement_failure(failure) {
                true => ApiError::unavailable(error.to_string()),
                false => ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ApiCode::ReadFailed,
                    error.to_string(),
                ),
            }
        }
        WindowError::Undecodable { .. }
        | WindowError::Row(_)
        | WindowError::Negative(_)
        | WindowError::Text(_) => ApiError::stored_row("feed window", error),
    }
}

/// What one read of the feed found.
enum Window {
    Groups(Vec<GroupView>),
    Nothing,
}

async fn read_window(pool: &CorePool, after: FeedPosition) -> Result<Window, WindowError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            WindowError::Statement(StatementFailure::NotSent {
                statement: READ_WINDOW.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let next = after.next_group();
    let rows_bound = i64::try_from(FEED_PAGE_ROWS).unwrap_or(i64::MAX);
    let events_bound = i64::try_from(FEED_PAGE_EVENTS_MAXIMUM).unwrap_or(i64::MAX);
    let bound = READ_WINDOW
        .bind()
        .value(&next)
        .value(&rows_bound)
        .value(&events_bound)
        .finish();
    let rows = query_on(&mut connection, StatementLog::Off, &bound, deadline)
        .await
        .map_err(WindowError::Statement)?;
    let first = rows.first().ok_or(RowDecodeError::NoRow {
        statement: READ_WINDOW.name(),
    })?;
    let dropped_below: Option<i64> = column(first, &READ_WINDOW, "dropped_below")?;
    let next_position: Option<i64> = column(first, &READ_WINDOW, "next_position")?;
    let current = next_position.map_or(0, |next_position| next_position - 1);
    if after.get() > current {
        return Err(WindowError::AheadOfFeed {
            after: after.get(),
            current,
        });
    }
    if let Some(dropped_below) = dropped_below.filter(|dropped| *dropped > next) {
        return Err(WindowError::Gap {
            after: after.get(),
            resume_after: FeedPosition::from_stored(dropped_below - 1)?.to_text()?,
        });
    }
    let mut groups = Vec::with_capacity(rows.len());
    for row in &rows {
        let position: Option<i64> = column(row, &READ_WINDOW, "position")?;
        let Some(position) = position else {
            continue;
        };
        let event_count: i16 = column(row, &READ_WINDOW, "event_count")?;
        let bytes: Vec<u8> = column(row, &READ_WINDOW, "events")?;
        let events = decode_group(&bytes, event_count)
            .map_err(|source| WindowError::Undecodable { position, source })?;
        groups.push(GroupView {
            position: FeedPosition::from_stored(position)?.to_text()?,
            sequenced_at: column(row, &READ_WINDOW, "sequenced_at")?,
            events: events.iter().map(EventView::from).collect(),
        });
    }
    Ok(match groups.is_empty() {
        true => Window::Nothing,
        false => Window::Groups(groups),
    })
}

/// One event of the text form: the optional id, the name, the JSON data.
fn frame(id: Option<&str>, name: &str, data: &impl Serialize) -> Result<String, ApiError> {
    let json = serde_json::to_string(data)
        .map_err(|error| ApiError::stored_row("stream frame", &error))?;
    let id_line = id.map_or_else(String::new, |id| format!("id: {id}\n"));
    Ok(format!("{id_line}event: {name}\ndata: {json}\n\n"))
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
            match crate::broker::error::is_retryable_statement_failure(failure) {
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

/// Waits up to `limits.window_wait` for the first groups after `after`.
async fn wait_for_groups(
    pool: &CorePool,
    after: FeedPosition,
    limits: StreamLimits,
) -> Result<Window, WindowError> {
    let until = Instant::now() + limits.window_wait;
    loop {
        match read_window(pool, after).await? {
            Window::Groups(groups) => return Ok(Window::Groups(groups)),
            Window::Nothing => {
                let left = until.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Ok(Window::Nothing);
                }
                tokio::time::sleep(left.min(limits.poll_interval)).await;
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
    let pools = state.open().await?;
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
    let window = wait_for_groups(pool, after, state.stream_limits)
        .await
        .map_err(|error| window_error(&error))?;
    match window {
        Window::Groups(groups) => Ok(stream_response(groups_body(&groups)?)),
        Window::Nothing => {
            let text = after
                .to_text()
                .map_err(|error| ApiError::stored_row("feed position", &error))?;
            let body = format!("retry: {STREAM_RETRY_WHEN_IDLE_MS}\n: no group after {text}\n\n");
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
}
