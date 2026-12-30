//! The public form of a listed run: the answer of `list_runs` and of
//! `list_limit_runs`.
//!
//! The stored summary of a run ([`RunSummary`]) holds the quarantine as its
//! typed stored detail ([`ListedQuarantine`]). The public summary holds the
//! quarantine as the client reads it ([`PublicQuarantine`]): the reason and the
//! rendered detail, cut at its bound. A read through the app and a read over
//! the wire give the same value. The web reads the stored page through
//! [`list_runs`](perennial_core_store::broker::ops::list_runs::list_runs), which is not an
//! operation.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_model::catalog::{PauseReason, RunEndKind};
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_store::broker::ops::limits::{
    LimitRunsCursor, LimitRunsPage, LimitStanding, LimitedRun,
};
use perennial_core_store::broker::ops::list_runs::{
    RunForm, RunListCursor, RunPage, RunState, RunSubject, RunSummary,
};
use perennial_core_store::broker::public_state::PublicQuarantine;

/// One run of a page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicRunSummary {
    pub subject: RunSubject,
    /// The form of the run: a task run, a durable function run or a graph run.
    pub form: RunForm,
    /// Why a paused run is paused; `None` for a run that is not paused.
    pub pause_reason: Option<PauseReason>,
    pub retention_class_id: i16,
    pub name: String,
    /// The workflow version; `None` for a task run.
    pub workflow_version: Option<i16>,
    pub state: RunState,
    /// The send time of a task run, the start time of a workflow run.
    pub sent_at: DateTime<Utc>,
    /// The end of an ended run; `None` while the run is open.
    pub end: Option<RunEndKind>,
    /// The current quarantine; `None` when the run is not quarantined.
    pub quarantine: Option<PublicQuarantine>,
}

/// One page of a run list: the answer of `list_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicRunPage {
    pub items: Vec<PublicRunSummary>,
    /// The cursor of the next page; `None` after the last page.
    pub next_after: Option<RunListCursor>,
    /// The feed position of the snapshot that read the page.
    pub position: FeedPositionText,
}

/// A listed holder or waiter of a run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicLimitedRun {
    pub summary: PublicRunSummary,
    /// The digest of the limit key that the run holds or waits at.
    pub key_digest: Uuid,
    pub standing: LimitStanding,
}

/// One page of holders and waiters: the answer of `list_limit_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicLimitRunsPage {
    pub runs: Vec<PublicLimitedRun>,
    pub next: Option<LimitRunsCursor>,
    pub position: FeedPositionText,
}

impl From<&RunSummary> for PublicRunSummary {
    fn from(summary: &RunSummary) -> Self {
        Self {
            subject: summary.subject,
            form: summary.form,
            pause_reason: summary.pause_reason,
            retention_class_id: summary.retention_class_id,
            name: summary.name.clone(),
            workflow_version: summary.workflow_version,
            state: summary.state,
            sent_at: summary.sent_at,
            end: summary.end,
            quarantine: summary.quarantine.as_ref().map(PublicQuarantine::from),
        }
    }
}

impl From<&RunPage> for PublicRunPage {
    fn from(page: &RunPage) -> Self {
        Self {
            items: page.items.iter().map(PublicRunSummary::from).collect(),
            next_after: page.next_after,
            position: page.position,
        }
    }
}

impl From<&LimitedRun> for PublicLimitedRun {
    fn from(run: &LimitedRun) -> Self {
        Self {
            summary: PublicRunSummary::from(&run.summary),
            key_digest: run.key_digest,
            standing: run.standing.without_time(),
        }
    }
}

impl From<&LimitRunsPage> for PublicLimitRunsPage {
    fn from(page: &LimitRunsPage) -> Self {
        Self {
            runs: page.runs.iter().map(PublicLimitedRun::from).collect(),
            next: page.next,
            position: page.position,
        }
    }
}
