//! The typed events of the history of a run, built from the rows of its four
//! sources (`broker::workflow_history`).
//!
//! A stored workflow run event decodes as the feed decodes it: its row is
//! given the layout of a packed kind 8 event (its data, then the trailer with
//! its step and the state of the run after it), so one decoder reads the feed
//! and the history. The other sources hold their facts as columns, and their
//! events are built from them. Nothing here reads the database except the
//! registry names of the decode.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_model::catalog::{
    RunEndKind, WorkflowEventKind, WorkflowOrigin, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::workflow_history::{
    HistoryPosition, HistorySource, HistorySourceRows, SignalRow, StartedVersion, StateEventRow,
    StoredEventRow, WakeUpRow,
};
use perennial_core_store::broker::workflow_reads::{WorkflowRunDetail, WorkflowStepKind};
use perennial_core_store::feed::decode::{failed_end_cause_of_code, workflow_end_cause_of_stored};
use perennial_core_store::feed::event::{
    EndRequestReason, RunOrigin, SignalDelivery, WakeUpEndFacts, WorkflowRunEndCause,
    WorkflowRunEvent,
};
use perennial_core_store::feed::packed::PackedEvent;
use perennial_core_store::workflow_engine::hooks::end_cause::ending_event_cause;
use perennial_core_store::workflow_engine::signals::decode_end_request_payload;

/// Why the events of a history could not be built. Each is a defect of the
/// stored rows or of this module, never a state of the run.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HistoryBuildError {
    #[error("the state of the run after its event {event_seq} cannot follow the state {before:?}")]
    StateReplay {
        event_seq: i64,
        before: WorkflowRunState,
    },
    #[error("the stored rows of the history do not hold: {0}")]
    Shape(String),
    #[error("the end request payload does not read: {0}")]
    EndRequestPayload(String),
    #[error("the value codec refuses the end request payload: {0}")]
    EndRequestCodecRefused(String),
}

/// One event of the history before its names are decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UndecodedEvent {
    /// A stored event in the layout of a packed kind 8 event.
    Packed(PackedEvent),
    /// An event built from columns, already typed.
    Typed(WorkflowRunEvent),
}

/// One event of the history with its place, before the decode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlacedEvent {
    pub position: HistoryPosition,
    pub at: DateTime<Utc>,
    pub event: UndecodedEvent,
}

/// The state of the run after a state change or a quarantine, from the
/// state before it. `None`: no event of that cause can follow that state.
///
/// A resume of a run quarantined while paused leaves it quarantined; an
/// unblock returns it to the state that it was quarantined from; a cause that
/// names an ending moves an open run to ending. Pure.
pub(crate) fn state_after(
    before: WorkflowRunState,
    kind: WorkflowEventKind,
    code: i16,
) -> Option<WorkflowRunState> {
    use WorkflowRunState as S;
    match kind {
        WorkflowEventKind::Quarantined => match before {
            S::Active => Some(S::Quarantined),
            S::Paused => Some(S::QuarantinedWhilePaused),
            S::Ending => Some(S::QuarantinedWhileEnding),
            S::Quarantined
            | S::QuarantinedWhilePaused
            | S::QuarantinedWhileEnding
            | S::Completed
            | S::Failed
            | S::Cancelled
            | S::Expired => None,
        },
        WorkflowEventKind::StateChange => {
            let cause = WorkflowStateChangeCause::from_db_code(code)?;
            state_after_change(before, cause)
        }
        WorkflowEventKind::NonTaskStepChange
        | WorkflowEventKind::UnconsumedSignalAtEnd
        | WorkflowEventKind::DuplicateInboxDropped
        | WorkflowEventKind::ChildStepKeptRunning
        | WorkflowEventKind::NoStateChangeCommand
        | WorkflowEventKind::VersionMoveRefused
        | WorkflowEventKind::VersionMoved
        | WorkflowEventKind::EndHookNotStarted
        | WorkflowEventKind::SignalConsumed => Some(before),
    }
}

/// The state after the state change `cause` from `before`. Pure.
fn state_after_change(
    before: WorkflowRunState,
    cause: WorkflowStateChangeCause,
) -> Option<WorkflowRunState> {
    use WorkflowRunState as S;
    use WorkflowStateChangeCause as C;
    match cause {
        C::PausedByOperator | C::PausedByRun | C::PausedByParent => {
            (before == S::Active).then_some(S::Paused)
        }
        C::ResumedByOperator | C::ResumedByRun | C::ResumedByParent => match before {
            S::Paused => Some(S::Active),
            S::QuarantinedWhilePaused => Some(S::Quarantined),
            S::Active
            | S::Quarantined
            | S::Ending
            | S::QuarantinedWhileEnding
            | S::Completed
            | S::Failed
            | S::Cancelled
            | S::Expired => None,
        },
        C::UnblockedByOperator | C::UnblockedByRun => match before {
            S::Quarantined => Some(S::Active),
            S::QuarantinedWhilePaused => Some(S::Paused),
            S::QuarantinedWhileEnding => Some(S::Ending),
            S::Active
            | S::Paused
            | S::Ending
            | S::Completed
            | S::Failed
            | S::Cancelled
            | S::Expired => None,
        },
        C::QuarantineLiftedByOperatorCancel | C::QuarantineLiftedByRunCancel => {
            (before == S::QuarantinedWhileEnding).then_some(S::Ending)
        }
        C::Ended => None,
        C::EndingByReturn
        | C::EndingByOperatorFail
        | C::EndingByOperatorCancel
        | C::EndingByParentCancel
        | C::EndingByDeadline
        | C::EndingByRunFail
        | C::EndingByRunCancel
        | C::EndingByDeadlineWhileQueuePaused
        | C::EndingByEndWindow
        | C::EndingByEndWindowWhileQueuePaused
        | C::EndingByCodeAfterEndRequest
        | C::EndingByDeadlineWaitingForLimitPlace
        | C::EndingByEndWindowWaitingForLimitPlace
        | C::RefusedByRunLimit => {
            debug_assert!(ending_event_cause(cause).is_some());
            match before {
                S::Active | S::Paused | S::Quarantined | S::QuarantinedWhilePaused => {
                    Some(S::Ending)
                }
                S::Ending
                | S::QuarantinedWhileEnding
                | S::Completed
                | S::Failed
                | S::Cancelled
                | S::Expired => None,
            }
        }
    }
}

/// The seq of the stored event that ends the run, from the state changes of an
/// ended run. Pure.
///
/// A run that went through its ending has the 'ended' row (code 18) after the
/// row that entered the ending. A run that ended in one step (a return with no
/// open step) holds one row, whose code is the cause of its ending. So the end
/// is the last 'ended' row, and for a run with none, the last row whose code
/// names an ending.
pub(crate) fn end_event_seq(events: &[StateEventRow]) -> Option<i64> {
    let ended = WorkflowStateChangeCause::Ended.to_db_code();
    let is_state_change = |event: &&StateEventRow| event.kind == WorkflowEventKind::StateChange;
    let ended_row = events
        .iter()
        .filter(is_state_change)
        .rfind(|event| event.code == ended);
    let ending_row = || {
        events.iter().filter(is_state_change).rfind(|event| {
            WorkflowStateChangeCause::from_db_code(event.code)
                .and_then(ending_event_cause)
                .is_some()
        })
    };
    ended_row.or_else(ending_row).map(|event| event.seq)
}

/// The state of the run after each state change and quarantine event, by the
/// seq of the event, from the state of its start (active). The event that
/// ends the run ('ended') has `terminal` as its state.
///
/// Errors: [`HistoryBuildError::StateReplay`] when an event cannot follow the
/// state before it.
pub(crate) fn states_after_events(
    events: &[StateEventRow],
    terminal: Option<WorkflowRunState>,
) -> Result<HashMap<i64, WorkflowRunState>, HistoryBuildError> {
    let end_seq = terminal.and_then(|_| end_event_seq(events));
    let mut states = HashMap::with_capacity(events.len());
    let mut before = WorkflowRunState::Active;
    for event in events {
        let after = match (terminal, end_seq == Some(event.seq)) {
            (Some(terminal), true) => Some(terminal),
            (Some(_) | None, _) => state_after(before, event.kind, event.code),
        };
        let after = after.ok_or(HistoryBuildError::StateReplay {
            event_seq: event.seq,
            before,
        })?;
        states.insert(event.seq, after);
        before = after;
    }
    Ok(states)
}

/// The data of a packed kind 8 event: the stored data, then the trailer.
fn packed_data(row: &StoredEventRow, state: Option<WorkflowRunState>) -> Vec<u8> {
    let mut data = row.data.clone().unwrap_or_default();
    match row.step_seq {
        Some(step) => {
            data.push(1);
            data.extend_from_slice(&step.to_be_bytes());
        }
        None => {
            data.push(0);
            data.extend_from_slice(&0_i32.to_be_bytes());
        }
    }
    data.push(state.map_or(0, |state| u8::try_from(state.to_db_code()).unwrap_or(0)));
    data
}

/// The packed form of a stored event.
fn packed_of(run: Uuid, row: &StoredEventRow, state: Option<WorkflowRunState>) -> PackedEvent {
    PackedEvent {
        kind: FeedEventKind::WorkflowRunEvent,
        subject: Some(run),
        other: None,
        code: row.kind.to_db_code(),
        detail: row.code.unwrap_or(0),
        number: row.seq,
        at: row.at,
        data: packed_data(row, state),
        reason: row.operator_reason.clone(),
    }
}

/// A step number of the stored form as a 1-based step number of an event.
fn step_of(step: i32, what: &str) -> Result<u32, HistoryBuildError> {
    if step < 1 {
        return Err(HistoryBuildError::Shape(format!(
            "{what} {step} is below 1"
        )));
    }
    u32::try_from(step).map_err(|_| HistoryBuildError::Shape(format!("{what} {step} is negative")))
}

/// The `Started` event of the run, with the version that the run started with.
fn started_event(
    detail: &WorkflowRunDetail,
    started_version: StartedVersion,
) -> Result<WorkflowRunEvent, HistoryBuildError> {
    let run = &detail.run;
    let shape = |what: &str| HistoryBuildError::Shape(format!("the run row holds no {what}"));
    let known_step = |step: Option<i32>| -> Result<Option<u32>, HistoryBuildError> {
        step.map(|step| step_of(step, "a step number")).transpose()
    };
    let origin = match run.origin {
        WorkflowOrigin::CallerStart => RunOrigin::SentByCaller,
        WorkflowOrigin::ScheduleFire => RunOrigin::ScheduledFire {
            schedule: run
                .schedule_name
                .clone()
                .ok_or_else(|| shape("schedule name"))?,
            fire_time: run.fire_time.ok_or_else(|| shape("fire time"))?,
        },
        WorkflowOrigin::ChildStart => RunOrigin::SentByRun {
            run: perennial_core_model::refusal::RunId::Workflow(
                perennial_core_model::refusal::WorkflowRunId::new(
                    run.parent_workflow_run_id.ok_or_else(|| shape("parent"))?,
                ),
            ),
            step: known_step(run.parent_step_seq)?,
        },
        WorkflowOrigin::DurableStart => RunOrigin::SentByRun {
            run: perennial_core_model::refusal::RunId::Workflow(
                perennial_core_model::refusal::WorkflowRunId::new(
                    run.started_by_workflow_run_id
                        .ok_or_else(|| shape("starting run"))?,
                ),
            ),
            step: known_step(run.started_by_step_seq)?,
        },
        WorkflowOrigin::StartedByTaskRun => RunOrigin::SentByRun {
            run: perennial_core_model::refusal::RunId::Task(
                perennial_core_model::refusal::TaskRunId::new(
                    run.started_by_workflow_run_id
                        .ok_or_else(|| shape("starting run"))?,
                ),
            ),
            step: None,
        },
        WorkflowOrigin::Rerun => RunOrigin::RerunOf {
            source: perennial_core_model::refusal::RunId::Workflow(
                perennial_core_model::refusal::WorkflowRunId::new(
                    run.rerun_of_workflow_run_id
                        .ok_or_else(|| shape("rerun source"))?,
                ),
            ),
        },
        WorkflowOrigin::EndHook => RunOrigin::EndHookOf {
            run: run
                .hook_of_workflow_run_id
                .ok_or_else(|| shape("hook subject"))?,
            step: known_step(run.hook_of_step_seq)?,
        },
    };
    let version = match started_version {
        StartedVersion::InTheRunRow => run.version,
        StartedVersion::ReplacedByFirstMove(version) => version,
    };
    let version = u16::try_from(version)
        .map_err(|_| HistoryBuildError::Shape(format!("the version {version} is negative")))?;
    Ok(WorkflowRunEvent::Started {
        run: run.workflow_run_id,
        workflow_name: run.workflow_name.clone(),
        workflow_version: version,
        origin,
    })
}

/// The `Ended` event of the run, at its end row `row`.
fn ended_event(
    detail: &WorkflowRunDetail,
    row: &StoredEventRow,
) -> Result<WorkflowRunEvent, HistoryBuildError> {
    let run = &detail.run;
    let end = run.end_kind.ok_or_else(|| {
        HistoryBuildError::Shape("an end event of a run that has not ended".to_owned())
    })?;
    // A run that went through its ending holds the cause on its row. A run that
    // took its end request and ended in one step has it only in its end event.
    let cause_of_event = || row.code.and_then(WorkflowStateChangeCause::from_db_code);
    let stored = || {
        run.ending_cause
            .or_else(cause_of_event)
            .and_then(|stored| workflow_end_cause_of_stored(end, stored))
            .ok_or_else(|| {
                HistoryBuildError::Shape("an ended run holds no valid ending cause".to_owned())
            })
    };
    let cause = match (end, &detail.failure) {
        (RunEndKind::Completed, _) => WorkflowRunEndCause::NoCause,
        (RunEndKind::Failed, Some(failure)) => failed_end_cause_of_code(&failure.code)
            .map_err(|error| HistoryBuildError::Shape(error.to_string()))?,
        (RunEndKind::Failed, None) | (RunEndKind::Cancelled | RunEndKind::DeadlinePassed, _) => {
            stored()?
        }
    };
    Ok(WorkflowRunEvent::Ended {
        run: run.workflow_run_id,
        event_seq: row.seq,
        end,
        cause,
        command: None,
        reason: None,
    })
}

/// The events of one stored row: the end of the run, or a packed event.
fn stored_event(
    detail: &WorkflowRunDetail,
    row: &StoredEventRow,
    end_seq: Option<i64>,
    states: &HashMap<i64, WorkflowRunState>,
) -> Result<UndecodedEvent, HistoryBuildError> {
    if end_seq == Some(row.seq) {
        return ended_event(detail, row).map(UndecodedEvent::Typed);
    }
    Ok(UndecodedEvent::Packed(packed_of(
        detail.run.workflow_run_id,
        row,
        states.get(&row.seq).copied(),
    )))
}

/// The end request of the run, from its stored payload. A payload that the
/// value codec erased leaves the reason unknown; the run row still holds the
/// end of the window, which the same transaction wrote.
fn end_request_event(
    detail: &WorkflowRunDetail,
    row: &SignalRow,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowRunEvent, HistoryBuildError> {
    let run = detail.run.workflow_run_id;
    let context = CodecContext::new(
        CodecRole::SignalPayload,
        CodecRoot::workflow_run(detail.run.root_workflow_run_id),
    );
    match decode_stored_bytes(codec, &row.payload, &context) {
        Ok(plain) => {
            let requested =
                decode_end_request_payload(&plain).map_err(HistoryBuildError::EndRequestPayload)?;
            Ok(WorkflowRunEvent::EndRequested {
                run,
                window_ends_at: requested.window_ends_at,
                reason: EndRequestReason::Given(requested.reason),
            })
        }
        Err(ValueCodecError::Erased(_)) => {
            let window_ends_at = detail.run.end_window_ends_at.ok_or_else(|| {
                HistoryBuildError::Shape(
                    "a run with an accepted end request holds no end of its window".to_owned(),
                )
            })?;
            Ok(WorkflowRunEvent::EndRequested {
                run,
                window_ends_at,
                reason: EndRequestReason::Erased,
            })
        }
        Err(
            refused @ (ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecReturnedFailure { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::MalformedHeader { .. }),
        ) => Err(HistoryBuildError::EndRequestCodecRefused(
            refused.to_string(),
        )),
        Err(
            other @ (ValueCodecError::StoredSizeExceeded { .. }
            | ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }),
        ) => Err(HistoryBuildError::EndRequestPayload(other.to_string())),
    }
}

/// The event of an accepted signal: the signal, or the end request.
fn signal_event(
    detail: &WorkflowRunDetail,
    row: &SignalRow,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowRunEvent, HistoryBuildError> {
    let run = detail.run.workflow_run_id;
    if row.name == perennial_core_model::core::declarations::RESERVED_END_REQUEST_SIGNAL {
        return end_request_event(detail, row, codec);
    }
    let delivery = match row.accept_answer {
        1 => SignalDelivery::Delivered,
        2 => SignalDelivery::Buffered,
        other => {
            return Err(HistoryBuildError::Shape(format!(
                "the signal accept answer {other} is not 1 or 2"
            )))
        }
    };
    Ok(WorkflowRunEvent::SignalAccepted {
        run,
        signal: row.name.clone(),
        delivery,
    })
}

/// The event of a wake-up that ended.
fn wake_up_event(run: Uuid, row: &WakeUpRow) -> WorkflowRunEvent {
    WorkflowRunEvent::WakeUpEnded {
        run,
        facts: WakeUpEndFacts {
            generation: row.generation,
            began_at: row.began_at,
            ended_at: row.ended_at,
            worker_id: row.worker_id,
            steps_recorded: row.steps_recorded,
            ended_how: row.ended_how,
            exit_kind: row.exit_kind,
            exit_value: row.exit_value,
        },
    }
}

/// Every event of the rows in one list, in the order of their positions.
///
/// Errors: [`HistoryBuildError`] for a state that an event cannot follow or a
/// row outside its check.
pub(crate) fn place_events(
    detail: &WorkflowRunDetail,
    rows: &HistorySourceRows,
    after: Option<HistoryPosition>,
    codec: Option<&dyn ValueCodec>,
) -> Result<Vec<PlacedEvent>, HistoryBuildError> {
    let run = detail.run.workflow_run_id;
    let terminal = detail.run.end_kind.map(|_| detail.run.state);
    let states = states_after_events(&rows.state_events, terminal)?;
    let end_seq = terminal.and_then(|_| end_event_seq(&rows.state_events));
    let mut placed: Vec<PlacedEvent> = Vec::new();
    let started = HistoryPosition::of(detail.run.started_at, HistorySource::RunRow, 0);
    if after.is_none_or(|after| started > after) {
        placed.push(PlacedEvent {
            position: started,
            at: detail.run.started_at,
            event: UndecodedEvent::Typed(started_event(detail, rows.started_version)?),
        });
    }
    for row in &rows.events {
        placed.push(PlacedEvent {
            position: HistoryPosition::of(row.at, HistorySource::StoredEvent, row.seq),
            at: row.at,
            event: stored_event(detail, row, end_seq, &states)?,
        });
    }
    for row in &rows.signals {
        placed.push(PlacedEvent {
            position: HistoryPosition::of(row.arrived_at, HistorySource::Signal, row.signal_seq),
            at: row.arrived_at,
            event: UndecodedEvent::Typed(signal_event(detail, row, codec)?),
        });
    }
    for row in &rows.wake_ups {
        placed.push(PlacedEvent {
            position: HistoryPosition::of(row.ended_at, HistorySource::WakeUp, row.generation),
            at: row.ended_at,
            event: UndecodedEvent::Typed(wake_up_event(run, row)),
        });
    }
    placed.sort_by_key(|event| event.position);
    Ok(placed)
}
