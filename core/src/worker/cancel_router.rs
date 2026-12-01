//! The cancel router of a worker: it routes each stop of a run to the slot
//! that holds the run: an operator cancel of a RUNNING task, and the loss of
//! a claim.
//!
//! - The cancel statement (`horsies_cancel_task` with `include_running`)
//!   moves a RUNNING row to history, records the attempt as `CANCELLED`,
//!   and sends one notice on [`CANCEL_CHANNEL`]: `<task id> <claim
//!   generation>`, the claim generation in whole microseconds since the Unix
//!   epoch. PostgreSQL delivers it at commit, to every worker.
//! - The router parses each notice ([`parse_cancel_notice`]) and asks the
//!   registry of held dispatches to route it as an operator cancel
//!   ([`LiveDispatches::request_stop`]). A notice for a run that this worker
//!   does not hold is dropped.
//! - A held run whose runner beat did not land, and which the beat
//!   statement did not answer as held without a beat (CLAIMED, or
//!   finalizing), is a beat miss ([`LiveDispatches::next_beat_misses`]). The
//!   router reads the claim state of each miss ([`ClaimStatesReader`],
//!   `horsies_run_claim_states`) and acts on it ([`action_of`]): a held run
//!   (not started, running or finalizing) and a run that its claim ended
//!   itself get nothing; a run that an operator cancelled gets the operator
//!   cancel; a run whose claim is lost gets a stop for the loss. Once the
//!   read answered for every miss, the router confirms the coverage of the
//!   beat pass
//!   ([`PassCoverage::confirm`](crate::worker::runner_beats::PassCoverage::confirm)).
//! - The listener can lose notices: at a reconnect (`Gap`) and at a full
//!   payload queue (`Overflowed`). After either, and after a payload that
//!   does not parse, the router reads the claim states of every held run
//!   with no stop, and acts on them the same way.
//! - A read that fails is logged; the next gap or beat miss reads again,
//!   and the beat pass of a failed read stays unconfirmed. Each read takes at
//!   most [`MAX_RUN_CLAIM_STATES_READ`] runs per statement.
//! - A stop is routed only to a dispatch held at the same task and claim
//!   generation. The worker writes the end of a run only after its dispatch
//!   is no longer held, so a stop never reaches a run whose end this worker
//!   wrote.

use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::run_claim_states::{
    ClaimStateOfRun, RunClaim, RunClaimState, RunClaimStatesReadError, MAX_RUN_CLAIM_STATES_READ,
};
use crate::broker::PostgresBroker;
use crate::db::{PayloadEvent, PayloadSubscription};
use crate::worker::executor::protocol::BoundedText;
use crate::worker::runner_beats::{BeatMisses, LiveDispatches, StopCause, StopRouting};

/// The channel of the cancel notices of RUNNING tasks.
pub const CANCEL_CHANNEL: &str = "horsies_task_cancel";

/// The most characters of a refused payload that a refusal quotes.
pub const MAX_QUOTED_NOTICE_CHARS: usize = 120;

/// A payload of [`CANCEL_CHANNEL`] as a refusal quotes it.
pub type QuotedNotice = BoundedText<MAX_QUOTED_NOTICE_CHARS>;

/// Why a payload of [`CANCEL_CHANNEL`] is not a cancel notice.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NoticeRefused {
    /// The payload is not two fields with one space between them.
    #[error("the cancel notice '{payload}' is not '<task id> <claim generation>'")]
    NotTwoFields { payload: QuotedNotice },
    /// The first field is not a UUID.
    #[error("the task id of the cancel notice '{payload}' is not a UUID")]
    TaskIdInvalid { payload: QuotedNotice },
    /// The second field is not a whole number of microseconds.
    #[error("the claim generation of the cancel notice '{payload}' is not a whole number")]
    ClaimGenerationInvalid { payload: QuotedNotice },
    /// The second field is outside the range of a time.
    #[error(
        "the claim generation of the cancel notice '{payload}' is outside the range of a \
         time"
    )]
    ClaimGenerationOutOfRange { payload: QuotedNotice },
}

/// The run of one cancel notice: `<task id> <claim generation>`, the claim
/// generation in whole microseconds since the Unix epoch (the
/// `claimed_at` of the row, which the database keeps to the microsecond).
/// Pure.
///
/// Errors: [`NoticeRefused`].
pub fn parse_cancel_notice(payload: &str) -> Result<RunClaim, NoticeRefused> {
    let quoted = || QuotedNotice::cut(payload);
    let Some((task_text, micros_text)) = payload.split_once(' ') else {
        return Err(NoticeRefused::NotTwoFields { payload: quoted() });
    };
    match micros_text.contains(' ') {
        true => return Err(NoticeRefused::NotTwoFields { payload: quoted() }),
        false => {}
    }
    let task_id = Uuid::parse_str(task_text)
        .map_err(|_| NoticeRefused::TaskIdInvalid { payload: quoted() })?;
    let micros: i64 = micros_text
        .parse()
        .map_err(|_| NoticeRefused::ClaimGenerationInvalid { payload: quoted() })?;
    let claimed_at: DateTime<Utc> = DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| NoticeRefused::ClaimGenerationOutOfRange { payload: quoted() })?;
    Ok(RunClaim {
        task_id,
        claimed_at,
    })
}

/// Where the router reads the claim states of held runs: the broker of the
/// worker, or a scripted reader in a test.
pub trait ClaimStatesReader: Send + Sync {
    /// The claim state of each distinct run of `runs` (at most
    /// [`MAX_RUN_CLAIM_STATES_READ`]), in input order.
    ///
    /// Errors: [`RunClaimStatesReadError`]; nothing was read.
    fn read_claim_states(
        &self,
        runs: &[RunClaim],
    ) -> impl Future<Output = Result<Vec<ClaimStateOfRun>, RunClaimStatesReadError>> + Send;
}

/// The claim states of the runs of one worker, read with its broker.
pub struct BrokerClaimStates {
    pub broker: Arc<PostgresBroker>,
    pub worker_id: String,
}

impl ClaimStatesReader for BrokerClaimStates {
    fn read_claim_states(
        &self,
        runs: &[RunClaim],
    ) -> impl Future<Output = Result<Vec<ClaimStateOfRun>, RunClaimStatesReadError>> + Send {
        self.broker.read_run_claim_states(&self.worker_id, runs)
    }
}

/// What the router does for a run of a given claim state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimAction {
    /// Nothing: the claim holds, or the claim ended the task itself and the
    /// end of the run is on its way.
    Nothing,
    /// Route a stop for this cause to the slot of the run.
    Stop(StopCause),
}

/// The action for a run of claim state `state`. Pure.
///
/// A held run is never stopped, whatever its phase: a run that is not
/// started, that runs, or that is finalizing (its body ended and its end is
/// on its way). A run whose claim ended the task itself is never stopped.
pub fn action_of(state: RunClaimState) -> ClaimAction {
    match state {
        RunClaimState::Held(_) | RunClaimState::EndedByThisClaim => ClaimAction::Nothing,
        RunClaimState::CancelledByOperator => ClaimAction::Stop(StopCause::OperatorCancel),
        RunClaimState::ClaimLost(evidence) => ClaimAction::Stop(StopCause::ClaimLost(evidence)),
    }
}

/// What woke the router.
pub enum RouterStep {
    /// An event of the notice subscription.
    Notice(PayloadEvent),
    /// The held runs with no stop whose beat did not land, with the coverage
    /// of their beat pass.
    BeatMisses(BeatMisses),
}

/// Whether the router goes on after a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepEnd {
    Continue,
    /// The listener stopped: no notice comes again.
    ListenerStopped,
}

/// What one route did, for the log and the tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Routed {
    pub run: RunClaim,
    pub cause: StopCause,
    pub routing: StopRouting,
}

/// Whether every part of a read of claim states answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadCoverage {
    /// Every part answered: each run got its action.
    EveryRunRead,
    /// This many parts failed; their runs got no action.
    PartsFailed { failed: usize },
}

/// What a read of claim states and its routes did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadAndRouted {
    pub routed: Vec<Routed>,
    pub coverage: ReadCoverage,
}

/// Route the stop of `run` for `cause` to the slot that holds it.
///
/// A run that this worker holds is logged with its attempt. A run that it
/// does not hold names no attempt of this worker: every worker gets every
/// cancel notice, so its event names the run as the notice does
/// (`notice_task_id`, `notice_claimed_at`), not as an attempt (`task_id`).
pub fn route_stop(live: &LiveDispatches, run: RunClaim, cause: StopCause) -> Routed {
    let routing = live.request_stop(run.task_id, run.claimed_at, cause);
    match (routing, cause) {
        (StopRouting::Routed { log }, StopCause::OperatorCancel) => tracing::info!(
            task_id = %run.task_id,
            attempt = log.attempt.get(),
            trace_id = log.trace_id.log_field(),
            claimed_at = %run.claimed_at,
            "an operator cancelled a task that this worker runs; telling its child",
        ),
        (StopRouting::Routed { log }, StopCause::ClaimLost(evidence)) => tracing::warn!(
            task_id = %run.task_id,
            attempt = log.attempt.get(),
            trace_id = log.trace_id.log_field(),
            claimed_at = %run.claimed_at,
            evidence = ?evidence,
            "the claim of a task that this worker runs is lost; stopping its run",
        ),
        (StopRouting::NotHeld, _) => tracing::debug!(
            notice_task_id = %run.task_id,
            notice_claimed_at = %run.claimed_at,
            cause = ?cause,
            "a stop names a run that this worker does not hold",
        ),
        (StopRouting::AlreadyRequested { log, first }, _) => tracing::debug!(
            task_id = %run.task_id,
            attempt = log.attempt.get(),
            trace_id = log.trace_id.log_field(),
            claimed_at = %run.claimed_at,
            first = ?first,
            cause = ?cause,
            "a stop of this run was routed already",
        ),
    }
    Routed {
        run,
        cause,
        routing,
    }
}

/// Read the claim states of `runs`, in parts of at most
/// [`MAX_RUN_CLAIM_STATES_READ`], and route the stop of each run whose state
/// asks for one. A part whose read fails is logged and skipped. Returns
/// what each route did, and whether every part answered.
pub async fn read_and_route<R: ClaimStatesReader>(
    live: &LiveDispatches,
    reader: &R,
    runs: &[RunClaim],
) -> ReadAndRouted {
    let mut routed = Vec::new();
    let mut failed: usize = 0;
    for part in runs.chunks(MAX_RUN_CLAIM_STATES_READ) {
        match reader.read_claim_states(part).await {
            Ok(states) => routed.extend(states.into_iter().filter_map(|answer| {
                match action_of(answer.state) {
                    ClaimAction::Nothing => None,
                    ClaimAction::Stop(cause) => Some(route_stop(live, answer.run, cause)),
                }
            })),
            Err(error) => {
                failed += 1;
                tracing::warn!(
                    %error,
                    runs = part.len(),
                    "the read of claim states failed; the next listener gap or beat miss reads \
                     again: {error}",
                );
            }
        }
    }
    let coverage = match failed {
        0 => ReadCoverage::EveryRunRead,
        failed => ReadCoverage::PartsFailed { failed },
    };
    ReadAndRouted { routed, coverage }
}

/// Act on one step of the router. Returns what each route of the step did,
/// and whether the router goes on. The beat pass of a step of misses is
/// confirmed when the read answered for every miss; otherwise it is
/// recorded as a pass whose misses were not read
/// ([`crate::worker::runner_beats::PassCoverage::read_failed`]).
pub async fn on_step<R: ClaimStatesReader>(
    step: RouterStep,
    live: &LiveDispatches,
    reader: &R,
) -> (StepEnd, Vec<Routed>) {
    match step {
        RouterStep::Notice(PayloadEvent::Payload(payload)) => match parse_cancel_notice(&payload) {
            Ok(run) => (
                StepEnd::Continue,
                vec![route_stop(live, run, StopCause::OperatorCancel)],
            ),
            Err(refused) => {
                tracing::warn!(
                    %refused,
                    "a cancel notice did not parse; reading the claim states of the held runs: \
                     {refused}",
                );
                let held = live.stop_candidates();
                (
                    StepEnd::Continue,
                    read_and_route(live, reader, &held).await.routed,
                )
            }
        },
        RouterStep::Notice(PayloadEvent::Gap | PayloadEvent::Overflowed) => {
            tracing::debug!(
                "cancel notices may have been lost; reading the claim states of the held runs"
            );
            let held = live.stop_candidates();
            (
                StepEnd::Continue,
                read_and_route(live, reader, &held).await.routed,
            )
        }
        RouterStep::Notice(PayloadEvent::Stopped) => (StepEnd::ListenerStopped, Vec::new()),
        RouterStep::BeatMisses(BeatMisses { runs, pass }) => {
            let read = read_and_route(live, reader, &runs).await;
            match read.coverage {
                ReadCoverage::EveryRunRead => pass.confirm(),
                ReadCoverage::PartsFailed { failed } => {
                    tracing::warn!(
                        failed_parts = failed,
                        misses = runs.len(),
                        "the beat pass whose misses were not all read does not count as covered",
                    );
                    pass.read_failed();
                }
            }
            (StepEnd::Continue, read.routed)
        }
    }
}

/// Start the router: it routes the notices of `notices` and the beat misses
/// of `live`, reading claim states with `reader`, until `cancel` fires or
/// the listener stops. The worker supervises the task: an end with no stop
/// request stops the worker, as the ping responder that shares the
/// listener.
pub fn spawn_cancel_router<R: ClaimStatesReader + 'static>(
    notices: PayloadSubscription,
    live: LiveDispatches,
    reader: R,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let step = tokio::select! {
                () = cancel.cancelled() => return,
                event = notices.recv() => RouterStep::Notice(event),
                misses = live.next_beat_misses() => RouterStep::BeatMisses(misses),
            };
            match on_step(step, &live, &reader).await {
                (StepEnd::Continue, _routed) => {}
                (StepEnd::ListenerStopped, _) => {
                    tracing::warn!("the listener stopped; the cancel router ends");
                    return;
                }
            }
        }
    })
}

#[cfg(test)]
mod tests;
