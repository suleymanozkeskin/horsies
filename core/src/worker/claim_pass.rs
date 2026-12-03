//! The claim pass of the worker parent with the claim per execution class.
//!
//! One pass:
//! 1. One `horsies_claim` statement with a budget per class and the routes
//!    of the plan ([`ClaimPassRequest::classes`]).
//! 2. When the pass took workflow tasks: the rows of paused or cancelled
//!    workflows are dropped (the existing workflow filter).
//! 3. The class check of each row against the task this worker registered
//!    ([`check_row_class`]). The rows whose class does not fit go back to
//!    the queue as `ISOLATED` in one release statement, fenced to their claim
//!    generations, with a `class` wake per queue; they are not dispatched. A
//!    row whose claim this worker lost is neither returned nor dispatched.
//! 4. The rows of task names that this worker does not register go to one
//!    return statement (`horsies_release_unregistered_claims`), fenced to
//!    their claim generations. A row that a live, not draining worker can
//!    run (it registers the name, claims the queue and serves the class)
//!    goes back to the queue with a short random wait before its next claim
//!    and no attempt charged. A row that no worker can run goes back the
//!    same way while its grace runs (`no_capable_worker_grace_ms`), with a
//!    wait that grows with the time waited. After the grace it stays claimed
//!    and is dispatched: the child fails it with `WORKER_RESOLUTION_ERROR`.
//!    The pass gives one [`NameAnswer`] per such task name, from which the
//!    worker learns the names to skip in its next claims
//!    ([`crate::worker::claim_skips`]). When the return statement fails, the
//!    registered rows are still dispatched and the unregistered claims stay
//!    for the stop or the stale-claim requeue ([`ClaimPassEnd::ReturnFailed`]).
//! 5. The other rows, in claim order, are for dispatch.
//!
//! A stop asked during a pass cuts it after the step it is in
//! ([`ClaimPassEnd::CutAtStop`]): the later steps do not run, and no row of
//! the pass is dispatched. Its claimed rows stay CLAIMED by this worker; the
//! stop returns them to their queue before the liveness lock is free.
//!
//! Before each database step, the pass moves the `/livez` turn of the claim
//! loop ([`StepTurn`]): the step is due within the bound of the longest step
//! of a pass plus the probe allowance. So a step that runs to its bound on a
//! slow database keeps the worker live, and a step that runs past it turns
//! `/livez` late.
//!
//! [`ClaimPassCounts`] says whether work can remain that no wake would
//! announce, so the loop runs the next pass at once (the repass rule).

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rand::RngExt;

use crate::broker::claims::{
    claim_pass, release_claims, release_unregistered_claims, unregistered_reclaim_delay_seconds,
    ClaimPass, ClaimPassRequest, ClaimTake, ClaimedRow, ReleaseBatch, ReleaseClaims,
    ReleaseOutcome, ReleasePlacement, ReturnUnregistered, UnregisteredReturn, MAX_RELEASED_CLAIMS,
};
use crate::broker::{BrokerError, PostgresBroker};
use crate::core::config::recovery::NoCapableWorkerGraceMs;
use crate::core::task::Execution;
use crate::telemetry::labels::ReleaseReason;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::executor::protocol::TaskOrigin;
use crate::worker::executor::slots::dispatch::attempt_of;
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker::stop_bounds::ClaimPassBound;

#[cfg(test)]
mod tests;

/// The most claim passes in a row that run again with no wait because each
/// took fewer rows than it planned. A transaction that holds planned rows
/// for longer leaves the worker to its next wake: a NOTIFY, a capacity
/// release, or the poll interval.
pub const SHORT_PASS_REPASS_LIMIT: u32 = 3;

/// The execution class of each task this worker registered, by task name.
/// The Python host gives it as data with the worker's tasks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredClasses {
    classes: HashMap<String, Execution>,
}

impl RegisteredClasses {
    pub fn new(classes: HashMap<String, Execution>) -> RegisteredClasses {
        RegisteredClasses { classes }
    }

    /// The registered task names, in no set order.
    pub fn task_names(&self) -> impl Iterator<Item = &str> {
        self.classes.keys().map(String::as_str)
    }

    fn class_of(&self, task_name: &str) -> Option<Execution> {
        self.classes.get(task_name).copied()
    }
}

/// The class stored on a claimed row against the registered task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowClassCheck {
    /// A child of the row's route can run the registered function.
    Fits,
    /// The row asks for a shared class that the registered function does
    /// not have (a deploy changed the function after the send).
    Mismatch {
        row_class: Execution,
        registered_class: Execution,
    },
    /// This worker registered no task of the row's name. The return of
    /// unregistered claims sends the row back while another worker can run
    /// it; else the child fails the row with its usual error.
    TaskNotRegistered,
}

/// Compare the class stored on a claimed row with the registered task. An
/// `ISOLATED` row fits any function: an isolated child runs both kinds. A
/// row of a shared class fits only a function of that class. Pure.
pub fn check_row_class(
    row_class: Execution,
    task_name: &str,
    registered: &RegisteredClasses,
) -> RowClassCheck {
    let Some(registered_class) = registered.class_of(task_name) else {
        return RowClassCheck::TaskNotRegistered;
    };
    match (row_class, registered_class == row_class) {
        (Execution::Isolated, _) | (Execution::SharedAsync | Execution::SharedThread, true) => {
            RowClassCheck::Fits
        }
        (Execution::SharedAsync | Execution::SharedThread, false) => RowClassCheck::Mismatch {
            row_class,
            registered_class,
        },
    }
}

/// Whether `max_claim_batch` caps a pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimBatchLimit {
    /// `max_claim_batch` is above 0: a pass can stop with free slots.
    CapsThePass,
    /// `max_claim_batch` is 0: the pass fills the budget.
    NoCap,
}

/// What one claim pass learned about a task name that this worker does not
/// register, from the return of unregistered claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NameAnswer {
    /// At least one row of the name went back to the queue because another
    /// worker can run it (`RELEASED`).
    RunsElsewhere,
    /// No row of the name went back for another worker, and at least one
    /// went back to wait for a worker that can run it
    /// (`AWAITING_CAPABLE_WORKER`). The wait is the one of the row that
    /// waits longest.
    AwaitingCapableWorker(NameWait),
    /// No row of the name went back: no worker can run them and their grace
    /// passed (`NO_CAPABLE_WORKER`); they are dispatched here and fail.
    RunsNowhere,
}

/// The wait of one row that went back to wait for a capable worker: its
/// queue and its mark (`no_capable_worker_since`, database time).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameWait {
    pub queue: String,
    pub since: DateTime<Utc>,
}

impl NameWait {
    /// The wait with the earlier mark; `self` when both marks are equal.
    /// Pure.
    pub fn earlier(self, other: NameWait) -> NameWait {
        match other.since < self.since {
            true => other,
            false => self,
        }
    }
}

impl NameAnswer {
    /// The answer for a name of which one pass returned rows with the
    /// answers `self` and `other`: a row that runs elsewhere decides it,
    /// then a row that waits, then a row that runs nowhere. Two waits merge
    /// to the one with the earlier mark. Pure.
    pub fn merged(self, other: NameAnswer) -> NameAnswer {
        match (self, other) {
            (NameAnswer::RunsElsewhere, _) | (_, NameAnswer::RunsElsewhere) => {
                NameAnswer::RunsElsewhere
            }
            (
                NameAnswer::AwaitingCapableWorker(first),
                NameAnswer::AwaitingCapableWorker(second),
            ) => NameAnswer::AwaitingCapableWorker(first.earlier(second)),
            (NameAnswer::AwaitingCapableWorker(wait), NameAnswer::RunsNowhere)
            | (NameAnswer::RunsNowhere, NameAnswer::AwaitingCapableWorker(wait)) => {
                NameAnswer::AwaitingCapableWorker(wait)
            }
            (NameAnswer::RunsNowhere, NameAnswer::RunsNowhere) => NameAnswer::RunsNowhere,
        }
    }
}

/// What one claim pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimPassCounts {
    /// Rows the claim statement took.
    pub claimed: usize,
    /// Rows of those that the checks after the claim gave up: rows of a
    /// paused or cancelled workflow, rows returned for their class, and rows
    /// whose claim was lost before a return. They used claim budget and hold
    /// no slot.
    pub dropped: usize,
    /// Rows of those that went back to the queue because this worker does
    /// not register their task name and another worker can run them, or no
    /// worker can run them and their grace runs. Each waits before its next
    /// claim, so no pass runs again for them.
    pub returned_unregistered: usize,
    /// Whether the claim took every row of its plan.
    pub take: ClaimTake,
}

impl ClaimPassCounts {
    /// Whether ready work can remain that no wake would announce.
    ///
    /// A row returned as unregistered asks for no pass: it waits before its
    /// next claim, and a pass at once would only find the rows of names
    /// that this worker does not register again, before their wait. So a
    /// capped pass counts only the rows that it kept: a capped pass whose
    /// rows all went back asks for no pass, and each pass that runs again
    /// holds at least one slot more, so the free slots bound the run.
    ///
    /// A dropped row used budget that ready work could have had, and frees
    /// no slot, so no capacity release follows. A capped pass that kept rows
    /// can stop with free slots. A short take can stop with free slots while
    /// rows that its plan did not choose are ready. In each case the NOTIFY
    /// of that work was already consumed. A short take asks for another pass
    /// only while fewer than [`SHORT_PASS_REPASS_LIMIT`] passes before it in
    /// a row were short. Pure.
    pub fn left_unannounced_work(&self, limit: ClaimBatchLimit, short_passes_before: u32) -> bool {
        let capped_pass_took_rows = match limit {
            ClaimBatchLimit::CapsThePass => self.claimed > self.returned_unregistered,
            ClaimBatchLimit::NoCap => false,
        };
        let short_take_repasses = match self.take {
            ClaimTake::Short { .. } => short_passes_before < SHORT_PASS_REPASS_LIMIT,
            ClaimTake::Full => false,
        };
        self.dropped > 0 || capped_pass_took_rows || short_take_repasses
    }

    /// How many passes in a row, ending with this one, took fewer rows than
    /// they planned. Pure.
    pub fn short_passes_after(&self, short_passes_before: u32) -> u32 {
        match self.take {
            ClaimTake::Short { .. } => short_passes_before.saturating_add(1),
            ClaimTake::Full => 0,
        }
    }
}

/// The rows of a pass to dispatch, in claim order, what the pass did, and
/// one answer per task name that the return of unregistered claims
/// answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedForDispatch {
    pub counts: ClaimPassCounts,
    pub rows: Vec<ClaimedRow>,
    pub learned: Vec<(String, NameAnswer)>,
}

/// How one claim pass ended.
#[derive(Debug)]
pub enum ClaimPassEnd {
    /// Every step ran: the rows to dispatch.
    Ran(ClaimedForDispatch),
    /// The return of unregistered claims failed: the rows of registered task
    /// names are still for dispatch, in claim order; the unregistered claims
    /// are not dispatched and stay CLAIMED by this worker (the stop or the
    /// stale-claim requeue returns them), counted as dropped. The pass
    /// learned no name. The caller counts the pass as failed for its
    /// backoff.
    ReturnFailed {
        dispatch: ClaimedForDispatch,
        error: BrokerError,
    },
    /// The stop was asked during the pass: the pass ended after the step it
    /// was in. `claimed` rows of the claim statement are not dispatched;
    /// those still CLAIMED by this worker wait for the stop, which returns
    /// them to their queue.
    CutAtStop { claimed: usize },
}

/// The `/livez` turn of the claim loop during a claim pass: the worker's
/// endpoint ([`EndpointStepTurn`]), or a recording in a test.
pub trait StepTurn: Sync {
    /// A database step of the pass starts now: the claim loop turns again
    /// within the bound of one step plus the probe allowance.
    fn step_starts(&self);
}

/// The step turn of a worker: each database step of a pass is due within
/// the bound of the longest step of a claim pass of the worker
/// ([`ClaimPassBound`]: its statements, each to its deadline and the cancel
/// grace after it) plus the probe allowance
/// ([`crate::worker::probes::LIVEZ_TURN_ALLOWANCE`]). With no endpoint, one
/// branch and no write.
pub(crate) struct EndpointStepTurn<'a> {
    endpoint: &'a WorkerEndpoint,
    step_bound: ClaimPassBound,
}

impl<'a> EndpointStepTurn<'a> {
    pub(crate) fn new(endpoint: &'a WorkerEndpoint, step_bound: ClaimPassBound) -> Self {
        Self {
            endpoint,
            step_bound,
        }
    }
}

impl StepTurn for EndpointStepTurn<'_> {
    fn step_starts(&self) {
        self.endpoint.claim_turn_within(self.step_bound.get());
    }
}

/// The database steps of a claim pass: the worker's broker, or a scripted
/// set in a test.
pub trait ClaimPassSteps: Send + Sync {
    /// One `horsies_claim` statement.
    fn claim(
        &self,
        request: &ClaimPassRequest,
    ) -> impl Future<Output = Result<ClaimPass, BrokerError>> + Send;

    /// The ids of the claimed workflow tasks whose workflow is paused or
    /// cancelled; the filter writes what such a row needs.
    fn non_runnable_workflow_tasks(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> impl Future<Output = Result<Vec<Uuid>, BrokerError>> + Send;

    /// Return the claims to the queue as `ISOLATED`, fenced to their claim
    /// generations. One outcome per claim, in input order.
    fn return_as_isolated(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> impl Future<Output = Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError>> + Send;

    /// Return the claims of task names that this worker does not register
    /// while a worker that can run them lives, or while the grace of a row
    /// that no worker can run runs, each with a random wait before its next
    /// claim, fenced to their claim generations. One outcome per claim, in
    /// input order.
    fn return_unregistered(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> impl Future<Output = Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError>> + Send;
}

/// Run one claim pass with `steps` and give the rows to dispatch.
///
/// `telemetry` gets one `TaskClaimed` per row that the claim statement
/// returned, then one `ClaimReleased` per row that a later step returned to
/// the queue: a row of a paused or cancelled workflow
/// (`WorkflowNotRunnable`), a row returned as `ISOLATED`
/// (`ReturnedAsIsolated`), a row of a task name that another worker
/// registers (`RegisteredElsewhere`), a row of a task name that no worker
/// registers while its grace runs (`AwaitingCapableWorker`). A row whose
/// claim was lost before its return gets no release.
///
/// `stop` is read after each step: once it is cancelled, the pass ends with
/// [`ClaimPassEnd::CutAtStop`] and runs no later step. So a stop waits for
/// at most the step in flight.
///
/// `turn` moves before each step that runs a statement
/// ([`StepTurn::step_starts`]).
///
/// Errors: the [`BrokerError`] of the claim, the workflow filter or the
/// class return. The claim committed before a later step fails: rows not
/// yet returned or dispatched return to the queue when their lease expires.
/// A failed return of unregistered claims is not an error of the pass: it
/// ends with [`ClaimPassEnd::ReturnFailed`], which still dispatches the
/// registered rows.
pub async fn claim_for_dispatch<S: ClaimPassSteps, T: StepTurn>(
    steps: &S,
    request: &ClaimPassRequest,
    registered: &RegisteredClasses,
    telemetry: &WorkerTelemetry,
    stop: &CancellationToken,
    turn: &T,
) -> Result<ClaimPassEnd, BrokerError> {
    turn.step_starts();
    let pass = steps.claim(request).await?;
    telemetry.claimed(&pass.claimed);
    let claimed = pass.claimed.len();
    let cut = ClaimPassEnd::CutAtStop { claimed };
    if stop.is_cancelled() {
        return Ok(cut);
    }
    let runnable = drop_non_runnable(steps, pass.claimed, telemetry, turn).await?;
    if stop.is_cancelled() {
        return Ok(cut);
    }
    let classed =
        return_rows_of_another_class(steps, runnable, registered, telemetry, turn).await?;
    if stop.is_cancelled() {
        return Ok(cut);
    }
    let step = return_unregistered_rows(steps, classed, registered, telemetry, turn).await;
    if stop.is_cancelled() {
        return Ok(cut);
    }
    let dispatch =
        |rows: Vec<ClaimedRow>, returned_unregistered: usize, learned| ClaimedForDispatch {
            counts: ClaimPassCounts {
                claimed,
                dropped: claimed - rows.len() - returned_unregistered,
                returned_unregistered,
                take: pass.take,
            },
            rows,
            learned,
        };
    match step {
        UnregisteredStep::Ran {
            rows,
            returned,
            learned,
        } => Ok(ClaimPassEnd::Ran(dispatch(rows, returned, learned))),
        UnregisteredStep::Failed { registered, error } => Ok(ClaimPassEnd::ReturnFailed {
            dispatch: dispatch(registered, 0, Vec::new()),
            error,
        }),
    }
}

/// How the return of unregistered claims of one pass ended.
enum UnregisteredStep {
    /// The return ran (or the pass had no unregistered row): the rows left
    /// for dispatch, in claim order, the count of rows that went back to the
    /// queue, and one answer per answered task name.
    Ran {
        rows: Vec<ClaimedRow>,
        returned: usize,
        learned: Vec<(String, NameAnswer)>,
    },
    /// The return statement failed: the rows of registered task names, in
    /// claim order. The unregistered claims stay CLAIMED by this worker.
    Failed {
        registered: Vec<ClaimedRow>,
        error: BrokerError,
    },
}

/// Send each row of a task name that `registered` does not hold to the
/// return of unregistered claims, in one statement. A returned row is not
/// dispatched and gets one `ClaimReleased` in `telemetry`:
/// `RegisteredElsewhere` for `Released`, `AwaitingCapableWorker` for a row
/// that waits for a capable worker; a row whose claim was lost is not
/// dispatched; a row that no worker can run after its grace stays, in its
/// place, for the dispatch that fails it. A pass with no such row runs no statement. A
/// failed statement keeps the registered rows for dispatch and logs the
/// unregistered claims that stay. `turn` moves before the statement.
async fn return_unregistered_rows<S: ClaimPassSteps, T: StepTurn>(
    steps: &S,
    rows: Vec<ClaimedRow>,
    registered: &RegisteredClasses,
    telemetry: &WorkerTelemetry,
    turn: &T,
) -> UnregisteredStep {
    let claims: Vec<(Uuid, DateTime<Utc>)> = rows
        .iter()
        .filter(|row| registered.class_of(&row.task_name).is_none())
        .map(|row| (row.id, row.claimed_at))
        .collect();
    if claims.is_empty() {
        return UnregisteredStep::Ran {
            rows,
            returned: 0,
            learned: Vec::new(),
        };
    }
    turn.step_starts();
    let outcomes: HashMap<Uuid, UnregisteredReturn> = match steps.return_unregistered(&claims).await
    {
        Ok(outcomes) => outcomes.into_iter().collect(),
        Err(error) => {
            tracing::warn!(
                error = %error,
                unreturned = claims.len(),
                "the return of {} claims of task names that this worker does not register failed: \
                 {error}; the registered rows of the pass are dispatched, and those claims stay \
                 with this worker until the stop or the stale-claim requeue returns them",
                claims.len(),
            );
            let registered = rows
                .into_iter()
                .filter(|row| registered.class_of(&row.task_name).is_some())
                .collect();
            return UnregisteredStep::Failed { registered, error };
        }
    };
    let mut kept = Vec::with_capacity(rows.len());
    let mut returned: usize = 0;
    let mut answers: HashMap<String, NameAnswer> = HashMap::new();
    for row in rows {
        match outcomes.get(&row.id) {
            None => kept.push(row),
            Some(outcome) => {
                match settle_unregistered_row(&row, *outcome, &mut answers, telemetry) {
                    UnregisteredRowFate::Dispatched => kept.push(row),
                    UnregisteredRowFate::Returned => returned += 1,
                    UnregisteredRowFate::Lost => {}
                }
            }
        }
    }
    UnregisteredStep::Ran {
        rows: kept,
        returned,
        learned: answers.into_iter().collect(),
    }
}

/// What the pass does with one row that the return of unregistered claims
/// answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnregisteredRowFate {
    /// The row stays claimed by this worker and is dispatched.
    Dispatched,
    /// The row went back to its queue.
    Returned,
    /// The claim was lost before the return: neither returned nor
    /// dispatched.
    Lost,
}

/// Apply the answer `outcome` for `row`: learn the answer for its task name
/// in `answers`, give a returned row one `ClaimReleased` in `telemetry`, and
/// log. A row that waits for a capable worker logs at debug level: the
/// worker warns once per task name when the name starts to wait
/// ([`crate::worker::name_waits`]).
fn settle_unregistered_row(
    row: &ClaimedRow,
    outcome: UnregisteredReturn,
    answers: &mut HashMap<String, NameAnswer>,
    telemetry: &WorkerTelemetry,
) -> UnregisteredRowFate {
    match outcome {
        UnregisteredReturn::Released => {
            learn(answers, &row.task_name, NameAnswer::RunsElsewhere);
            telemetry.released(
                row.id,
                &row.task_name,
                &row.queue_name,
                ReleaseReason::RegisteredElsewhere,
            );
            tracing::debug!(
                task_id = %row.id,
                attempt = attempt_of(row.retry_count).get(),
                trace_id = row.trace_id.log_field(),
                "Task {} ({}) is not registered on this worker; another worker can run it, so \
                 it went back to queue {} with a wait before its next claim",
                row.id,
                row.task_name,
                row.queue_name,
            );
            UnregisteredRowFate::Returned
        }
        UnregisteredReturn::AwaitingCapableWorker { since } => {
            let wait = NameWait {
                queue: row.queue_name.clone(),
                since,
            };
            learn(
                answers,
                &row.task_name,
                NameAnswer::AwaitingCapableWorker(wait),
            );
            telemetry.released(
                row.id,
                &row.task_name,
                &row.queue_name,
                ReleaseReason::AwaitingCapableWorker,
            );
            tracing::debug!(
                task_id = %row.id,
                attempt = attempt_of(row.retry_count).get(),
                trace_id = row.trace_id.log_field(),
                awaiting_since = %since,
                "Task {} ({}) went back to queue {} to wait for a worker that registers it, \
                 claims the queue and serves class {} (waiting since {since})",
                row.id,
                row.task_name,
                row.queue_name,
                row.execution.as_str(),
            );
            UnregisteredRowFate::Returned
        }
        UnregisteredReturn::NoCapableWorker => {
            learn(answers, &row.task_name, NameAnswer::RunsNowhere);
            tracing::warn!(
                task_id = %row.id,
                attempt = attempt_of(row.retry_count).get(),
                trace_id = row.trace_id.log_field(),
                "Task {} ({}) is not registered on this worker, no live worker that is not \
                 draining registers it, claims queue {} and serves class {}, and its \
                 no_capable_worker_grace_ms passed; it runs here and fails with \
                 WORKER_RESOLUTION_ERROR",
                row.id,
                row.task_name,
                row.queue_name,
                row.execution.as_str(),
            );
            UnregisteredRowFate::Dispatched
        }
        UnregisteredReturn::NotHeld => UnregisteredRowFate::Lost,
    }
}

/// Record `answer` for `task_name` in the answers of one pass, merged with
/// the answer of an earlier row of the name ([`NameAnswer::merged`]).
fn learn(answers: &mut HashMap<String, NameAnswer>, task_name: &str, answer: NameAnswer) {
    let merged = match answers.remove(task_name) {
        Some(earlier) => earlier.merged(answer),
        None => answer,
    };
    let _previous = answers.insert(task_name.to_owned(), merged);
}

/// Drop the rows of paused or cancelled workflows; `telemetry` gets one
/// `ClaimReleased` per dropped row. Only graph node tasks can belong to one,
/// so a pass with none runs no statement. `turn` moves before the statement.
async fn drop_non_runnable<S: ClaimPassSteps, T: StepTurn>(
    steps: &S,
    rows: Vec<ClaimedRow>,
    telemetry: &WorkerTelemetry,
    turn: &T,
) -> Result<Vec<ClaimedRow>, BrokerError> {
    let any_graph_node = rows.iter().any(|row| match row.task_origin {
        TaskOrigin::GraphNode => true,
        TaskOrigin::Plain => false,
    });
    match any_graph_node {
        false => Ok(rows),
        true => {
            let claims: Vec<(Uuid, DateTime<Utc>)> =
                rows.iter().map(|row| (row.id, row.claimed_at)).collect();
            turn.step_starts();
            let dropped = steps.non_runnable_workflow_tasks(&claims).await?;
            let (released, runnable): (Vec<ClaimedRow>, Vec<ClaimedRow>) =
                rows.into_iter().partition(|row| dropped.contains(&row.id));
            for row in &released {
                telemetry.released(
                    row.id,
                    &row.task_name,
                    &row.queue_name,
                    ReleaseReason::WorkflowNotRunnable,
                );
            }
            Ok(runnable)
        }
    }
}

/// Return each row whose class does not fit its registered task, in one
/// release as `ISOLATED`. Rows that fit, and rows of a task this worker did
/// not register, come back in their order. Logs one warning per returned
/// row; `telemetry` gets one `ClaimReleased` per row that the release
/// returned. `turn` moves before the release statement.
async fn return_rows_of_another_class<S: ClaimPassSteps, T: StepTurn>(
    steps: &S,
    rows: Vec<ClaimedRow>,
    registered: &RegisteredClasses,
    telemetry: &WorkerTelemetry,
    turn: &T,
) -> Result<Vec<ClaimedRow>, BrokerError> {
    let mut fitting = Vec::with_capacity(rows.len());
    let mut mismatched: Vec<(ClaimedRow, Execution)> = Vec::new();
    for row in rows {
        match check_row_class(row.execution, &row.task_name, registered) {
            RowClassCheck::Fits | RowClassCheck::TaskNotRegistered => fitting.push(row),
            RowClassCheck::Mismatch {
                registered_class, ..
            } => mismatched.push((row, registered_class)),
        }
    }
    if mismatched.is_empty() {
        return Ok(fitting);
    }
    let claims: Vec<(Uuid, DateTime<Utc>)> = mismatched
        .iter()
        .map(|(row, _)| (row.id, row.claimed_at))
        .collect();
    turn.step_starts();
    let outcomes = steps.return_as_isolated(&claims).await?;
    for ((row, registered_class), (_, outcome)) in mismatched.iter().zip(&outcomes) {
        let done = match outcome {
            ReleaseOutcome::Released => {
                telemetry.released(
                    row.id,
                    &row.task_name,
                    &row.queue_name,
                    ReleaseReason::ReturnedAsIsolated,
                );
                "wrote ISOLATED on the row and returned it to the queue"
            }
            ReleaseOutcome::NotHeld => "the claim was lost, so the row was left as it is",
        };
        tracing::warn!(
            task_id = %row.id,
            attempt = attempt_of(row.retry_count).get(),
            trace_id = row.trace_id.log_field(),
            "Task {} ({}) stores execution {}, and the registered function is {} on this \
             worker; {done}",
            row.id,
            row.task_name,
            row.execution.as_str(),
            registered_class.as_str(),
        );
    }
    Ok(fitting)
}

/// The claim pass steps of a worker: the 0004 claim and release on the
/// worker pool of its broker, the existing workflow filter, and the grace of
/// a row that no worker can run (`no_capable_worker_grace_ms` of the worker
/// config).
pub struct BrokerClaimSteps {
    broker: Arc<PostgresBroker>,
    worker_id: String,
    no_capable_worker_grace: NoCapableWorkerGraceMs,
}

impl BrokerClaimSteps {
    pub fn new(
        broker: Arc<PostgresBroker>,
        worker_id: String,
        no_capable_worker_grace: NoCapableWorkerGraceMs,
    ) -> BrokerClaimSteps {
        BrokerClaimSteps {
            broker,
            worker_id,
            no_capable_worker_grace,
        }
    }
}

impl ClaimPassSteps for BrokerClaimSteps {
    async fn claim(&self, request: &ClaimPassRequest) -> Result<ClaimPass, BrokerError> {
        let (open, _write) = self.broker.core_pools_for_write()?;
        claim_pass(open.main(), self.broker.statement_log(), request).await
    }

    async fn non_runnable_workflow_tasks(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<Uuid>, BrokerError> {
        self.broker
            .filter_non_runnable_workflow_tasks(claims, &self.worker_id)
            .await
    }

    /// One return statement per [`MAX_RELEASED_CLAIMS`] claims; each row
    /// gets its own random share of the reclaim jitter.
    async fn return_unregistered(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError> {
        let (open, _write) = self.broker.core_pools_for_write()?;
        let mut outcomes = Vec::with_capacity(claims.len());
        for chunk in claims.chunks(MAX_RELEASED_CLAIMS) {
            let batch = ReleaseBatch::new(chunk).expect(
                "one claim pass returns each task once, and a chunk holds at most \
                 MAX_RELEASED_CLAIMS claims",
            );
            // The thread's generator is not Send: it ends before the await.
            let reclaim_delays_s: Vec<f64> = {
                let mut random = rand::rng();
                chunk
                    .iter()
                    .map(|_| unregistered_reclaim_delay_seconds(random.random_range(0.0..=1.0)))
                    .collect()
            };
            let command = ReturnUnregistered {
                worker_id: self.worker_id.clone(),
                batch,
                reclaim_delays_s,
                no_capable_worker_grace: self.no_capable_worker_grace,
            };
            outcomes.extend(
                release_unregistered_claims(open.main(), self.broker.statement_log(), &command)
                    .await?,
            );
        }
        Ok(outcomes)
    }

    /// One release statement per [`MAX_RELEASED_CLAIMS`] claims.
    async fn return_as_isolated(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
        let (open, _write) = self.broker.core_pools_for_write()?;
        let mut outcomes = Vec::with_capacity(claims.len());
        for chunk in claims.chunks(MAX_RELEASED_CLAIMS) {
            let batch = ReleaseBatch::new(chunk).expect(
                "one claim pass returns each task once, and a chunk holds at most \
                 MAX_RELEASED_CLAIMS claims",
            );
            let command = ReleaseClaims {
                worker_id: self.worker_id.clone(),
                batch,
                placement: ReleasePlacement::Isolated,
            };
            outcomes
                .extend(release_claims(open.main(), self.broker.statement_log(), &command).await?);
        }
        Ok(outcomes)
    }
}
