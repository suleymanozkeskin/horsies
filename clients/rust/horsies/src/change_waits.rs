//! The waits of a durable function on the change of another run (`ChangeOf`): the wire member of each kind of wait,
//! and the decoders of the answers of the core (`ChangeAnswer`).
//!
//! A change member is a [`WaitMember`](crate::context::WaitMember) whose kind names the run and the fact. The decoder
//! of the member reads the answer of the core through the kind that it is given, so the run, the token and the
//! value name exist in one place.

use horsies_core::host::{
    ChangeAnswer, ChangeMemberRefusal, ObservedFact, TaskEndOutcome, UnreadableRecord,
};
use horsies_core::operations::reads::{ChangeSeen, ChangeToken as CoreChangeToken, DecodedValue};
use horsies_core::operations::wire::context::members::{RunLocationWire, SentSignalWire};
use horsies_core::operations::wire::context::request_members::{
    ChangeOfWire, SeenTokenWire, TaskFactWire, WaitMemberWire, WatchedFactWire, WorkflowFactWire,
};
use horsies_core::operations::wire::context::scalars::Int32;
use horsies_core::values::{
    CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
    ValueCodec as CoreValueCodec,
};
use serde::de::DeserializeOwned;

use crate::code_sets::*;
use crate::definitions::Value;
use crate::error_codec::EndReasonWire;
use crate::error_codec::EndWire;
use crate::json_values::value_of_json;
use crate::outcomes::{ReplyNotComing, ReplyNotComingCause, StepError};
use crate::reasons::*;
use crate::recorded_calls::{OtherRun, value_of_another_run};
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, from_any};
use crate::run_ops::StoredError;
use crate::runs::{ChangeToken, Seen, WorkflowRunState};
use crate::state_map::{EndRead, EndResult, declared_end, end_result_of};
use crate::wire;

/// The token that a change member waits after.
#[derive(Debug, Clone)]
pub enum ChangeAfter {
    /// No token: a state member answers at once, a published value member answers with the first value.
    NotGiven,
    /// The `state_change_seq` of the token of a state wait.
    StateChangeSeq(i32),
    /// The `publish_count` of the token of a published value wait.
    PublishCount(i32),
    /// A token that does not belong to this member (another run, or the other kind of wait). The member is answered
    /// with `TokenOfAnotherRun` when it comes; its wire member asks for no token, so it comes at once for a state.
    OfAnotherRun { detail: &'static str },
}

impl ChangeAfter {
    /// The changes between the token and the change `count` that the wait saw; 0 with no token.
    fn skipped_before(&self, count: i32) -> u32 {
        match self {
            ChangeAfter::NotGiven | ChangeAfter::OfAnotherRun { .. } => 0,
            ChangeAfter::StateChangeSeq(seen) | ChangeAfter::PublishCount(seen) => {
                crate::link::narrowed::<i32, u32>(
                    "skipped",
                    count.saturating_sub(*seen).saturating_sub(1).max(0),
                )
            }
        }
    }

    fn wire(&self, kind_of_wait: ChangeWaitKind) -> SeenTokenWire {
        match (self, kind_of_wait) {
            (ChangeAfter::StateChangeSeq(seq), ChangeWaitKind::State) => {
                SeenTokenWire::StateChangeSeq { seq: Int32(*seq) }
            }
            (ChangeAfter::PublishCount(count), ChangeWaitKind::Published) => {
                SeenTokenWire::PublishCount {
                    count: Int32(*count),
                }
            }
            (ChangeAfter::NotGiven | ChangeAfter::OfAnotherRun { .. }, _)
            | (ChangeAfter::StateChangeSeq(_), ChangeWaitKind::Published)
            | (ChangeAfter::PublishCount(_), ChangeWaitKind::State) => SeenTokenWire::NotSeenYet {},
        }
    }

    fn mismatch(&self) -> Option<&'static str> {
        match self {
            ChangeAfter::OfAnotherRun { detail } => Some(detail),
            ChangeAfter::NotGiven
            | ChangeAfter::StateChangeSeq(_)
            | ChangeAfter::PublishCount(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum ChangeWaitKind {
    State,
    Published,
}

/// The `after` of `ChangeOf::state_after`: the `state_change_seq` of `token` if it is a state token of `run`.
pub(crate) fn state_after_of(run: &crate::runs::WorkflowRunId, token: &ChangeToken) -> ChangeAfter {
    match CoreChangeToken::from_bytes(&token.to_core().0) {
        Ok(core) if core.workflow_run_id() == run.to_core().uuid() => match core.seen() {
            ChangeSeen::StateChangeSeq(seq) => ChangeAfter::StateChangeSeq(seq),
            ChangeSeen::Published { .. } => ChangeAfter::OfAnotherRun {
                detail: "the change token is a published-value token, not a state token",
            },
        },
        Ok(_) => ChangeAfter::OfAnotherRun {
            detail: "the change token belongs to another run",
        },
        Err(_) => ChangeAfter::OfAnotherRun {
            detail: "the change token does not read",
        },
    }
}

/// The `after` of `ChangeOf::published_after`: the `publish_count` of `token` if it is a published value token of `run`.
pub(crate) fn published_after_of(run: &RunId, token: &ChangeToken) -> ChangeAfter {
    let run_uuid = match run {
        RunId::Task(id) => id.to_core().uuid(),
        RunId::Workflow(id) => id.to_core().uuid(),
    };
    match CoreChangeToken::from_bytes(&token.to_core().0) {
        Ok(core) if core.workflow_run_id() == run_uuid => match core.seen() {
            ChangeSeen::Published { publish_count, .. } => ChangeAfter::PublishCount(publish_count),
            ChangeSeen::StateChangeSeq(_) => ChangeAfter::OfAnotherRun {
                detail: "the change token is a state token, not a published-value token",
            },
        },
        Ok(_) => ChangeAfter::OfAnotherRun {
            detail: "the change token belongs to another run",
        },
        Err(_) => ChangeAfter::OfAnotherRun {
            detail: "the change token does not read",
        },
    }
}

/// What a wait member waits for. A wait on the change of another run (end, state, published value, reply) has its own
/// variants. The type is public inside a private module (not exported), so that the hooks of the run kinds can name it.
#[derive(Debug, Clone)]
pub enum WaitMemberKind {
    /// The next signal of this name, with this match key or with none.
    Signal {
        name: &'static str,
        match_key: Option<String>,
    },
    /// The end request of the run.
    EndRequest,
    /// The end of another run (`ChangeOf::end`).
    ChangeEnd { run: OtherRun },
    /// The state of a workflow run, after a token (`ChangeOf::state`, `ChangeOf::state_after`).
    ChangeState { run: OtherRun, after: ChangeAfter },
    /// A published value of another run, after a token (`ChangeOf::published`, `ChangeOf::published_after`).
    ChangePublished {
        run: OtherRun,
        value_name: &'static str,
        after: ChangeAfter,
    },
    /// The reply to a signal that this run sent (`ChangeOf::reply`).
    ChangeReply {
        receiver: OtherRun,
        receiver_retention:
            horsies_core::operations::wire::families::sends::values::LocationRetentionWire,
        dedup_digest: uuid::Uuid,
    },
}

// ---------------------------------------------------------------------------------------------------------------------
// The wire member of a change wait
// ---------------------------------------------------------------------------------------------------------------------

enum WatchedFact<'a> {
    End,
    State,
    Published { value_name: &'a str },
}

fn observe_wire(
    call: CallName,
    run: &OtherRun,
    fact: WatchedFact<'_>,
    after: SeenTokenWire,
) -> Result<WaitMemberWire, InvalidCall> {
    let watched = match run.id() {
        RunId::Task(_) => WatchedFactWire::TaskRun {
            run: run.task_location(),
            fact: match fact {
                WatchedFact::End => TaskFactWire::End {},
                WatchedFact::Published { value_name } => TaskFactWire::PublishedValue {
                    task_name: wire::text(call, "run", run.name())?,
                    value_name: wire::text(call, "value", value_name)?,
                },
                WatchedFact::State => crate::link::defect(
                    format!("{call:?}"),
                    "a task run has no state wait; the API gives ChangeOf::state to workflow runs only".to_owned(),
                ),
            },
        },
        RunId::Workflow(_) => WatchedFactWire::WorkflowRun {
            run: run.workflow_location(),
            fact: match fact {
                WatchedFact::End => WorkflowFactWire::End {},
                WatchedFact::State => WorkflowFactWire::State {},
                WatchedFact::Published { value_name } => WorkflowFactWire::PublishedValue {
                    workflow_name: wire::text(call, "run", run.name())?,
                    value_name: wire::text(call, "value", value_name)?,
                },
            },
        },
    };
    Ok(WaitMemberWire::Change {
        member: ChangeOfWire::Observe { watched, after },
    })
}

/// The wire member of the change kinds of [`WaitMemberKind`]. A kind that is no change wait is a defect of the caller.
pub(crate) fn change_member_wire_of(
    call: CallName,
    kind: &WaitMemberKind,
) -> Result<WaitMemberWire, InvalidCall> {
    match kind {
        WaitMemberKind::ChangeEnd { run } => {
            observe_wire(call, run, WatchedFact::End, SeenTokenWire::NotSeenYet {})
        }
        WaitMemberKind::ChangeState { run, after } => observe_wire(
            call,
            run,
            WatchedFact::State,
            after.wire(ChangeWaitKind::State),
        ),
        WaitMemberKind::ChangePublished {
            run,
            value_name,
            after,
        } => observe_wire(
            call,
            run,
            WatchedFact::Published { value_name },
            after.wire(ChangeWaitKind::Published),
        ),
        WaitMemberKind::ChangeReply {
            receiver,
            receiver_retention,
            dedup_digest,
        } => Ok(WaitMemberWire::Change {
            member: ChangeOfWire::Reply {
                sent: SentSignalWire {
                    receiver: RunLocationWire {
                        workflow_run_id: receiver.uuid(),
                        retention: *receiver_retention,
                    },
                    dedup_digest: *dedup_digest,
                },
            },
        }),
        WaitMemberKind::Signal { .. } | WaitMemberKind::EndRequest => crate::link::defect(
            format!("{call:?}"),
            "the wire member of a change wait was asked for a member that is no change wait"
                .to_owned(),
        ),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The answers
// ---------------------------------------------------------------------------------------------------------------------

fn refusal_any(subject: ReasonSubject, refusal: ChangeMemberRefusal) -> AnyRefusal {
    match refusal {
        ChangeMemberRefusal::RunNotFound => AnyRefusal::RunNotFound(RunNotFound {
            subject,
            detail: "the target run is not found".to_owned(),
        }),
        ChangeMemberRefusal::RunNotFoundMayStillCommit => {
            AnyRefusal::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit {
                subject,
                detail: "the target run is not found yet and may still commit".to_owned(),
            })
        }
        ChangeMemberRefusal::RunDroppedByRetention => {
            AnyRefusal::RunDroppedByRetention(RunDroppedByRetention {
                subject,
                detail: "the target run was dropped by retention".to_owned(),
            })
        }
        ChangeMemberRefusal::WaitTargetRunsInsideWakeUp => {
            AnyRefusal::WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp {
                subject,
                detail: "the target task run runs inside a wake-up".to_owned(),
            })
        }
    }
}

fn token_of_another_run(subject: ReasonSubject, detail: &str) -> AnyRefusal {
    AnyRefusal::TokenOfAnotherRun(TokenOfAnotherRun {
        subject,
        detail: detail.to_owned(),
    })
}

fn value_erased(subject: ReasonSubject) -> AnyRefusal {
    AnyRefusal::ValueErased(ValueErased {
        subject,
        detail: "the stored value was erased".to_owned(),
    })
}

fn unexpected(call: &str, kind_of_answer: &str, answer: &ChangeAnswer) -> ! {
    crate::link::defect(
        call.to_owned(),
        format!("the core answered {answer:?} to a wait on {kind_of_answer}"),
    )
}

/// A stored value of the watched run, after the value codec ([`value_of_another_run`]).
fn watched_value(
    codec: &dyn CoreValueCodec,
    stored: &[u8],
    root: CoreCodecRoot,
    role: CoreCodecRole,
) -> DecodedValue {
    value_of_another_run(
        codec,
        stored,
        &CoreCodecContext { root, role },
        UnreadableRecord::WaitAnswer,
    )
}

fn token_text(token: CoreChangeToken) -> ChangeToken {
    ChangeToken::of_core(horsies_core::text_forms::ChangeTokenText(
        token.to_bytes().to_vec(),
    ))
}

/// The answer of `ChangeOf::state` and `ChangeOf::state_after`.
pub(crate) fn decode_state<N: FromAnyRefusal>(
    kind: &WaitMemberKind,
    answer: ChangeAnswer,
    _codec: &dyn CoreValueCodec,
) -> Result<Seen<WorkflowRunState>, N> {
    let WaitMemberKind::ChangeState { run, after } = kind else {
        crate::link::defect(
            "ChangeOf::state".to_owned(),
            format!("a state decoder was given {kind:?}"),
        );
    };
    let subject = run.subject(CallName::WaitChange);
    if let Some(detail) = after.mismatch() {
        return Err(from_any(token_of_another_run(subject, detail)));
    }
    match answer {
        ChangeAnswer::Refused(refusal) => Err(from_any(refusal_any(subject, refusal))),
        ChangeAnswer::Observed(ObservedFact::WorkflowState {
            state,
            state_change_seq,
        }) => Ok(Seen {
            value: crate::state_map::workflow_run_state_of(&state),
            token: token_text(CoreChangeToken::of_state_change_seq(
                run.uuid(),
                state_change_seq,
            )),
            skipped: after.skipped_before(state_change_seq),
        }),
        other @ (ChangeAnswer::Observed(
            ObservedFact::WorkflowEnded { .. }
            | ObservedFact::WorkflowPublished { .. }
            | ObservedFact::TaskEnded { .. }
            | ObservedFact::TaskPublished { .. },
        )
        | ChangeAnswer::Replied { .. }
        | ChangeAnswer::ReplyNotComing { .. }
        | ChangeAnswer::ReplySignalNotFound
        | ChangeAnswer::EndedValueTooLarge { .. }) => {
            unexpected("ChangeOf::state", "a state", &other)
        }
    }
}

/// The answer of `ChangeOf::published` and `ChangeOf::published_after`.
pub(crate) fn decode_published<V: Value, N: FromAnyRefusal>(
    kind: &WaitMemberKind,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Seen<V>, N> {
    let WaitMemberKind::ChangePublished { run, after, .. } = kind else {
        crate::link::defect(
            "ChangeOf::published".to_owned(),
            format!("a published decoder was given {kind:?}"),
        );
    };
    let subject = run.subject(CallName::WaitPublished);
    if let Some(detail) = after.mismatch() {
        return Err(from_any(token_of_another_run(subject, detail)));
    }
    let (publish_count, value_name_id, stored, role, root) = match answer {
        ChangeAnswer::Refused(refusal) => return Err(from_any(refusal_any(subject, refusal))),
        ChangeAnswer::Observed(ObservedFact::WorkflowPublished {
            publish_count,
            value_name_id,
            stored_value,
            codec_role,
            codec_root,
            ..
        }) => (
            publish_count,
            value_name_id,
            stored_value,
            codec_role,
            CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(codec_root)),
        ),
        ChangeAnswer::Observed(ObservedFact::TaskPublished {
            publish_count,
            value_name_id,
            stored_value,
            codec_root,
        }) => (
            publish_count,
            value_name_id,
            stored_value,
            CoreCodecRole::PublishedValue,
            codec_root,
        ),
        other @ (ChangeAnswer::Observed(
            ObservedFact::WorkflowEnded { .. }
            | ObservedFact::WorkflowState { .. }
            | ObservedFact::TaskEnded { .. },
        )
        | ChangeAnswer::Replied { .. }
        | ChangeAnswer::ReplyNotComing { .. }
        | ChangeAnswer::ReplySignalNotFound
        | ChangeAnswer::EndedValueTooLarge { .. }) => {
            unexpected("ChangeOf::published", "a published value", &other)
        }
    };
    let plain = match watched_value(codec, &stored, root, role) {
        DecodedValue::Decoded(plain) => plain,
        DecodedValue::Erased(_) => return Err(from_any(value_erased(subject))),
    };
    let value = match value_of_json::<V>(&plain) {
        Ok(value) => value,
        Err(cause) => crate::link::unreadable_record(
            UnreadableRecord::WaitAnswer,
            std::any::type_name::<V>(),
            format!("the published value of a wait does not decode: {cause}"),
        ),
    };
    Ok(Seen {
        value,
        token: token_text(CoreChangeToken::of_published(
            run.uuid(),
            value_name_id,
            publish_count,
        )),
        skipped: after.skipped_before(publish_count),
    })
}

/// The answer of `ChangeOf::reply`.
pub(crate) fn decode_reply<R: Value>(
    kind: &WaitMemberKind,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<crate::context::ReplyAnswer<R>, ChangeOfReplyReason> {
    let WaitMemberKind::ChangeReply { receiver, .. } = kind else {
        crate::link::defect(
            "ChangeOf::reply".to_owned(),
            format!("a reply decoder was given {kind:?}"),
        );
    };
    let subject = receiver.subject(CallName::WaitReply);
    match answer {
        ChangeAnswer::Replied {
            stored_value,
            codec_root,
        } => {
            let root =
                CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(codec_root));
            let plain = match watched_value(codec, &stored_value, root, CoreCodecRole::Reply) {
                DecodedValue::Decoded(plain) => plain,
                DecodedValue::Erased(_) => return Err(from_any(value_erased(subject))),
            };
            match value_of_json::<R>(&plain) {
                Ok(value) => Ok(crate::context::ReplyAnswer::Replied(value)),
                Err(cause) => crate::link::unreadable_record(
                    UnreadableRecord::WaitAnswer,
                    std::any::type_name::<R>(),
                    format!("the stored reply does not decode: {cause}"),
                ),
            }
        }
        ChangeAnswer::ReplyNotComing {
            cause,
            receiver_end,
        } => {
            let cause = match cause {
                horsies_core::operations::reads::ReplyNotComingCause::SignalNotConsumed => {
                    ReplyNotComingCause::SignalNotConsumed
                }
                horsies_core::operations::reads::ReplyNotComingCause::ConsumedWithNoReply => {
                    ReplyNotComingCause::ConsumedWithNoReply
                }
            };
            Ok(crate::context::ReplyAnswer::ReplyNotComing(
                ReplyNotComing {
                    cause,
                    receiver_end: crate::recorded_calls::end_kind_of_workflow_state(
                        CallName::WaitReply,
                        receiver_end,
                    ),
                },
            ))
        }
        ChangeAnswer::ReplySignalNotFound
        | ChangeAnswer::Refused(ChangeMemberRefusal::RunDroppedByRetention) => Err(from_any(
            refusal_any(subject, ChangeMemberRefusal::RunDroppedByRetention),
        )),
        other @ (ChangeAnswer::Observed(_)
        | ChangeAnswer::Refused(
            ChangeMemberRefusal::RunNotFound
            | ChangeMemberRefusal::RunNotFoundMayStillCommit
            | ChangeMemberRefusal::WaitTargetRunsInsideWakeUp,
        )
        | ChangeAnswer::EndedValueTooLarge { .. }) => {
            unexpected("ChangeOf::reply", "a reply", &other)
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The end of a run
// ---------------------------------------------------------------------------------------------------------------------

/// How the end fact of the core reads as the end of a run (`EndRead`), or that its value was erased.
fn end_read_of(codec: &dyn CoreValueCodec, fact: ObservedFact) -> EndRead {
    use horsies_core::catalog::WorkflowRunState as CoreState;
    let call = "ChangeOf::end";
    match fact {
        ObservedFact::TaskEnded {
            outcome,
            ended_at,
            cancel_cause,
            deadline_cause,
            failure,
            stored_result,
            codec_root,
        } => match outcome {
            TaskEndOutcome::Completed => value_read(
                codec,
                call,
                codec_root,
                CoreCodecRole::Output,
                stored_result,
            ),
            TaskEndOutcome::Failed => {
                // The declared error data of a failed task end is held beside its failure, not in `stored_result`.
                let (failure, stored_error_data) = match failure {
                    Some(failed) => (Some(failed.failure), failed.stored_error_data),
                    None => (None, None),
                };
                failed_read(
                    codec,
                    call,
                    codec_root,
                    failure,
                    stored_error_data,
                    ended_at,
                )
            }
            TaskEndOutcome::Cancelled | TaskEndOutcome::Expired => {
                stopped_read(call, ended_at, cancel_cause, deadline_cause)
            }
        },
        ObservedFact::WorkflowEnded {
            state,
            ended_at,
            cancel_cause,
            deadline_cause,
            failure,
            stored_result,
            codec_root,
        } => {
            let root =
                CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(codec_root));
            match state {
                CoreState::Completed => {
                    value_read(codec, call, root, CoreCodecRole::Output, stored_result)
                }
                CoreState::Failed => {
                    failed_read(codec, call, root, failure, stored_result, ended_at)
                }
                CoreState::Cancelled | CoreState::Expired => {
                    stopped_read(call, ended_at, cancel_cause, deadline_cause)
                }
                CoreState::Active
                | CoreState::Paused
                | CoreState::Quarantined
                | CoreState::Ending
                | CoreState::QuarantinedWhileEnding
                | CoreState::QuarantinedWhilePaused => crate::link::defect(
                    call.to_owned(),
                    format!("the end fact names the state {state:?}, which is no end"),
                ),
            }
        }
        other @ (ObservedFact::WorkflowState { .. }
        | ObservedFact::WorkflowPublished { .. }
        | ObservedFact::TaskPublished { .. }) => crate::link::defect(
            call.to_owned(),
            format!("the core answered {other:?} to a wait on an end"),
        ),
    }
}

fn value_read(
    codec: &dyn CoreValueCodec,
    call: &str,
    root: CoreCodecRoot,
    role: CoreCodecRole,
    stored: Option<Vec<u8>>,
) -> EndRead {
    let Some(stored) = stored else {
        crate::link::defect(
            call.to_owned(),
            "a completed end holds no stored value".to_owned(),
        )
    };
    match watched_value(codec, &stored, root, role) {
        DecodedValue::Decoded(plain) => EndRead::Value(DecodedValue::Decoded(plain)),
        DecodedValue::Erased(_) => EndRead::Erased,
    }
}

/// The end of a run that ended failed. `stored`: the stored data of the failure.
///
/// A code of the catalog is an end reason, with or without data; `check` refuses a declared error with such a code.
/// Every other code is a declared error ([`declared_end`]).
fn failed_read(
    codec: &dyn CoreValueCodec,
    call: &str,
    root: CoreCodecRoot,
    failure: Option<horsies_core::host::EndFailure>,
    stored: Option<Vec<u8>>,
    ended_at: chrono::DateTime<chrono::Utc>,
) -> EndRead {
    use horsies_core::host::FailureMessage;
    let Some(failure) = failure else {
        crate::link::defect(call.to_owned(), "a failed end holds no failure".to_owned())
    };
    let message = match failure.message {
        FailureMessage::Given(text) => Some(text),
        FailureMessage::NotGiven => None,
    };
    let data = stored.map(|stored| watched_value(codec, &stored, root, CoreCodecRole::ErrorData));
    if crate::error_codec::failure_cause_from_str(&failure.code).is_none() {
        return declared_end(&failure.code, data.as_ref());
    }
    match data {
        Some(DecodedValue::Erased(_)) => EndRead::Erased,
        Some(DecodedValue::Decoded(plain)) => {
            catalog_failure_read(&failure.code, message, Some(plain.as_slice()), ended_at)
        }
        None => catalog_failure_read(&failure.code, message, None, ended_at),
    }
}

/// The end reason of a failure with a code of the catalog.
fn catalog_failure_read(
    code: &str,
    message: Option<String>,
    data: Option<&[u8]>,
    ended_at: chrono::DateTime<chrono::Utc>,
) -> EndRead {
    let data = match data.map(value_of_json::<Box<serde_json::value::RawValue>>) {
        None => None,
        Some(Ok(data)) => Some(data),
        Some(Err(cause)) => {
            return EndRead::Unreadable(format!(
                "the data of the failure {code} is no JSON: {cause}"
            ));
        }
    };
    let read: Result<EndWire, serde_json::Error> =
        crate::error_codec::end_wire_of_err(code, message, data.as_deref(), Some(ended_at));
    match read {
        Ok(wire) => EndRead::Other(wire),
        Err(cause) => EndRead::Unreadable(format!("the failure {code} does not read: {cause}")),
    }
}

fn stopped_read(
    call: &str,
    ended_at: chrono::DateTime<chrono::Utc>,
    cancel_cause: Option<horsies_core::catalog::CancelCause>,
    deadline_cause: Option<horsies_core::catalog::DeadlineCause>,
) -> EndRead {
    match (deadline_cause, cancel_cause) {
        (Some(cause), _) => EndRead::Other(EndWire::DeadlinePassed {
            cause: crate::mirror::deadline_cause_of_core(cause),
            ended_at,
        }),
        (None, Some(cause)) => EndRead::Other(EndWire::Cancelled {
            cause: crate::mirror::cancel_cause_of_core(cause),
            ended_at,
        }),
        (None, None) => crate::link::defect(
            call.to_owned(),
            "the core answered a cancelled end with no cancel cause and no deadline cause"
                .to_owned(),
        ),
    }
}

/// The answer of `ChangeOf::end` for a run whose value type is `T`, declared error `E` and end reasons `M`; `N` is the
/// reason set of the wait.
pub(crate) fn decode_end<
    T: DeserializeOwned,
    E: StoredError,
    M: EndReasonWire,
    N: FromAnyRefusal,
>(
    kind: &WaitMemberKind,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Result<T, StepError<E, M>>, N> {
    let WaitMemberKind::ChangeEnd { run } = kind else {
        crate::link::defect(
            "ChangeOf::end".to_owned(),
            format!("an end decoder was given {kind:?}"),
        );
    };
    let subject = run.subject(CallName::Wait);
    let fact = match answer {
        ChangeAnswer::Refused(refusal) => return Err(from_any(refusal_any(subject, refusal))),
        ChangeAnswer::Observed(fact) => fact,
        other @ (ChangeAnswer::Replied { .. }
        | ChangeAnswer::ReplyNotComing { .. }
        | ChangeAnswer::ReplySignalNotFound
        | ChangeAnswer::EndedValueTooLarge { .. }) => unexpected("ChangeOf::end", "an end", &other),
    };
    let end = end_read_of(codec, fact);
    match end_result_of::<T, E, M>(CallName::Wait, end, value_of_json::<T>, E::read_stored) {
        EndResult::Outcome(outcome) => Ok(outcome),
        EndResult::Erased => Err(from_any(value_erased(subject))),
        // The journal holds the end that the wait answered, so an end that does not read as the
        // declared types is an unreadable record of this run.
        EndResult::Unreadable(detail) => crate::link::unreadable_record(
            UnreadableRecord::WaitAnswer,
            std::any::type_name::<Result<T, E>>(),
            format!("the stored end of {subject:?} does not decode: {detail}"),
        ),
        EndResult::UnknownErrorCode(code) => crate::link::unreadable_record(
            UnreadableRecord::WaitAnswer,
            std::any::type_name::<Result<T, E>>(),
            format!(
                "the error type of {subject:?} does not declare the stored error code `{code}`"
            ),
        ),
        EndResult::OutsideReasons(cause) => crate::link::defect("ChangeOf::end".to_owned(), cause),
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use horsies_core::catalog::{CancelCause as CoreCancelCause, WorkflowRunState as CoreState};
    use horsies_core::host::{EndFailure, FailureMessage, TaskEndFailure};
    use horsies_core::values::{CodecContext, ValueCodec, encode_stored_bytes};
    use uuid::Uuid;

    use super::*;
    use crate::outcomes::NotCompleted;
    use crate::runs::TaskRunId;

    /// A codec that reads every stored value back as it was written.
    struct PlainCodec;

    impl ValueCodec for PlainCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.to_vec()
        }
        fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            Some(data.to_vec())
        }
    }

    /// A codec that writes each value and says at the read that it was erased.
    struct ErasedCodec;

    impl ValueCodec for ErasedCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.to_vec()
        }
        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            None
        }
    }

    /// A codec that refuses each value that it reads.
    struct RefusingCodec;

    impl ValueCodec for RefusingCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.to_vec()
        }
        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            panic!("the key service does not answer")
        }
    }

    fn instant() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc
            .with_ymd_and_hms(2026, 12, 17, 12, 0, 0)
            .single()
            .expect("a valid instant")
    }

    fn workflow(id: u128) -> OtherRun {
        OtherRun::workflow_of_id(Uuid::from_u128(id))
    }

    fn task(id: u128) -> OtherRun {
        let uuid = Uuid::from_u128(id);
        OtherRun::of(
            &crate::TaskRunRef::<String, String, crate::NoError>::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(uuid)),
                "echo".to_owned(),
            ),
        )
    }

    fn state_kind(run: OtherRun, after: ChangeAfter) -> WaitMemberKind {
        WaitMemberKind::ChangeState { run, after }
    }

    fn plain_codec() -> Option<&'static dyn ValueCodec> {
        None
    }

    fn stored(plain: &[u8], root: CoreCodecRoot, role: CoreCodecRole) -> Vec<u8> {
        encode_stored_bytes(plain_codec(), plain, &CodecContext { root, role }, None)
            .expect("plain bytes encode")
    }

    /// The codec root of a task run that is the root of its own tree.
    fn own_root(id: u128) -> CoreCodecRoot {
        CoreCodecRoot::task_run(Uuid::from_u128(id))
    }

    /// A codec that seals a value for its role and its root, and opens it only for them.
    struct SealingCodec;

    impl ValueCodec for SealingCodec {
        fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
            let mut sealed = format!("{context:?}|").into_bytes();
            sealed.extend_from_slice(data);
            sealed
        }
        fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
            let seal = format!("{context:?}|");
            let plain = data.strip_prefix(seal.as_bytes());
            Some(plain.expect("the seal of this context").to_vec())
        }
    }

    fn sealed(plain: &[u8], root: CoreCodecRoot, role: CoreCodecRole) -> Vec<u8> {
        encode_stored_bytes(
            Some(&SealingCodec),
            plain,
            &CodecContext { root, role },
            None,
        )
        .expect("the codec seals")
    }

    /// The codec opens a value of another run only with the role and the root of its
    /// writer: the payload of a signal that a graph published, and a value of a task run
    /// that a workflow run owns or that is a rerun.
    #[test]
    fn a_value_of_another_run_is_opened_with_the_role_and_the_root_that_the_core_names() {
        let tree = Uuid::from_u128(40);
        let tree_root = CoreCodecRoot::workflow_run(tree);
        let published = |run| WaitMemberKind::ChangePublished {
            run,
            value_name: "stage",
            after: ChangeAfter::NotGiven,
        };
        let of_a_signal = ChangeAnswer::Observed(ObservedFact::WorkflowPublished {
            step_seq: 1,
            publish_count: 1,
            value_name_id: 7,
            stored_value: sealed(b"1", tree_root, CoreCodecRole::SignalPayload),
            codec_role: CoreCodecRole::SignalPayload,
            codec_root: tree,
        });
        let of_a_step = ChangeAnswer::Observed(ObservedFact::TaskPublished {
            publish_count: 1,
            value_name_id: 7,
            stored_value: sealed(b"2", tree_root, CoreCodecRole::PublishedValue),
            codec_root: tree_root,
        });
        for (kind, answer, value) in [
            (published(workflow(6)), of_a_signal, 1),
            (published(task(6)), of_a_step, 2),
        ] {
            let seen =
                decode_published::<i64, ChangeOfPublishedReason>(&kind, answer, &SealingCodec)
                    .expect("the published value is read");
            assert_eq!(seen.value, value);
        }

        let chain_root = own_root(41);
        let end_of_a_rerun = ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Completed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: None,
            stored_result: Some(sealed(b"3", chain_root, CoreCodecRole::Output)),
            codec_root: chain_root,
        };
        match end_read_of(&SealingCodec, end_of_a_rerun) {
            EndRead::Value(DecodedValue::Decoded(plain)) => assert_eq!(plain, b"3"),
            other => panic!("expected the value: {:?}", std::mem::discriminant(&other)),
        }
    }

    #[test]
    fn a_refused_state_member_gives_the_reason_of_its_code() {
        let kind = state_kind(workflow(1), ChangeAfter::NotGiven);
        let answer = ChangeAnswer::Refused(ChangeMemberRefusal::RunDroppedByRetention);
        let reason =
            decode_state::<RecordedReadReason>(&kind, answer, &ErasedCodec).expect_err("refused");
        assert!(matches!(
            reason,
            RecordedReadReason::RunDroppedByRetention(_)
        ));
    }

    #[test]
    fn a_token_that_does_not_belong_to_the_member_gives_token_of_another_run() {
        let run = crate::runs::WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
            Uuid::from_u128(2),
        ));
        let other = token_text(CoreChangeToken::of_state_change_seq(Uuid::from_u128(9), 3));
        let after = state_after_of(&run, &other);
        assert!(matches!(after, ChangeAfter::OfAnotherRun { .. }));
        let kind = state_kind(workflow(2), after);
        let answer = ChangeAnswer::Refused(ChangeMemberRefusal::RunNotFound);
        let reason = decode_state::<ChangeOfStateAfterReason>(&kind, answer, &ErasedCodec)
            .expect_err("mismatch");
        assert!(matches!(
            reason,
            ChangeOfStateAfterReason::TokenOfAnotherRun(_)
        ));
    }

    #[test]
    fn a_state_token_of_the_run_is_read_as_its_state_change_seq_and_a_published_token_is_not() {
        let id = Uuid::from_u128(3);
        let run =
            crate::runs::WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id));
        let state = token_text(CoreChangeToken::of_state_change_seq(id, 4));
        assert!(matches!(
            state_after_of(&run, &state),
            ChangeAfter::StateChangeSeq(4)
        ));
        let published = token_text(CoreChangeToken::of_published(id, 1, 2));
        assert!(matches!(
            state_after_of(&run, &published),
            ChangeAfter::OfAnotherRun { .. }
        ));
        assert!(matches!(
            published_after_of(&RunId::Workflow(run.clone()), &published),
            ChangeAfter::PublishCount(2)
        ));
        assert!(matches!(
            published_after_of(&RunId::Workflow(run), &state),
            ChangeAfter::OfAnotherRun { .. }
        ));
    }

    #[test]
    fn the_wire_member_of_a_state_wait_asks_for_the_token_of_its_own_kind_only() {
        assert!(matches!(
            ChangeAfter::StateChangeSeq(4).wire(ChangeWaitKind::State),
            SeenTokenWire::StateChangeSeq { .. }
        ));
        assert!(matches!(
            ChangeAfter::StateChangeSeq(4).wire(ChangeWaitKind::Published),
            SeenTokenWire::NotSeenYet {}
        ));
        assert!(matches!(
            ChangeAfter::PublishCount(2).wire(ChangeWaitKind::Published),
            SeenTokenWire::PublishCount { .. }
        ));
        assert!(matches!(
            ChangeAfter::NotGiven.wire(ChangeWaitKind::State),
            SeenTokenWire::NotSeenYet {}
        ));
        assert!(matches!(
            ChangeAfter::OfAnotherRun { detail: "x" }.wire(ChangeWaitKind::State),
            SeenTokenWire::NotSeenYet {}
        ));
    }

    #[test]
    fn a_reply_that_cannot_come_gives_its_cause_and_the_end_of_the_receiver() {
        let kind = WaitMemberKind::ChangeReply {
            receiver: workflow(4),
            receiver_retention:
                horsies_core::operations::wire::families::sends::values::LocationRetentionWire::Forever,
            dedup_digest: Uuid::nil(),
        };
        let answer = ChangeAnswer::ReplyNotComing {
            cause: horsies_core::operations::reads::ReplyNotComingCause::ConsumedWithNoReply,
            receiver_end: CoreState::Cancelled,
        };
        match decode_reply::<String>(&kind, answer, &ErasedCodec) {
            Ok(crate::context::ReplyAnswer::ReplyNotComing(not_coming)) => {
                assert_eq!(not_coming.cause, ReplyNotComingCause::ConsumedWithNoReply);
                assert_eq!(not_coming.receiver_end, crate::runs::RunEndKind::Cancelled);
            }
            other => panic!("expected ReplyNotComing: {other:?}"),
        }
        let gone = decode_reply::<String>(&kind, ChangeAnswer::ReplySignalNotFound, &ErasedCodec)
            .expect_err("gone");
        assert!(matches!(
            gone,
            ChangeOfReplyReason::RunDroppedByRetention(_)
        ));
    }

    #[test]
    fn a_reply_value_is_read_as_its_type_and_an_erased_one_gives_value_erased() {
        let kind = WaitMemberKind::ChangeReply {
            receiver: workflow(5),
            receiver_retention:
                horsies_core::operations::wire::families::sends::values::LocationRetentionWire::Forever,
            dedup_digest: Uuid::nil(),
        };
        let root = Uuid::from_u128(5);
        let core_root = CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(root));
        let answer = ChangeAnswer::Replied {
            stored_value: stored(b"\"hi\"", core_root, CoreCodecRole::Reply),
            codec_root: root,
        };
        match decode_reply::<String>(&kind, answer, &ErasedCodec) {
            Ok(crate::context::ReplyAnswer::Replied(reply)) => assert_eq!(reply, "hi"),
            other => panic!("expected Replied: {other:?}"),
        }
        let custom = encode_stored_bytes(
            Some(&ErasedCodec),
            b"\"hi\"",
            &CodecContext {
                root: core_root,
                role: CoreCodecRole::Reply,
            },
            None,
        )
        .expect("custom bytes encode");
        let erased = decode_reply::<String>(
            &kind,
            ChangeAnswer::Replied {
                stored_value: custom,
                codec_root: root,
            },
            &ErasedCodec,
        )
        .expect_err("erased");
        assert!(matches!(erased, ChangeOfReplyReason::ValueErased(_)));
    }

    #[test]
    fn the_end_of_a_task_run_reads_as_its_value_its_declared_error_or_its_end_reason() {
        let kind = WaitMemberKind::ChangeEnd { run: task(6) };
        let root =
            CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
        let completed = ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Completed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: None,
            stored_result: Some(stored(b"\"done\"", root, CoreCodecRole::Output)),
            codec_root: own_root(6),
        });
        let outcome =
            decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
                &kind,
                completed,
                &ErasedCodec,
            )
            .expect("an end");
        assert_eq!(outcome.expect("completed"), "done");

        let cancelled = ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Cancelled,
            ended_at: instant(),
            cancel_cause: Some(CoreCancelCause::TaskRunCancelledByOperator),
            deadline_cause: None,
            failure: None,
            stored_result: None,
            codec_root: own_root(6),
        });
        let outcome =
            decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
                &kind,
                cancelled,
                &ErasedCodec,
            )
            .expect("an end");
        match outcome {
            Err(StepError::NotCompleted(NotCompleted {
                reason: TaskRunEndReason::Cancelled(cancelled),
            })) => {
                assert_eq!(cancelled.ended_at, instant());
            }
            other => panic!("expected a cancelled end: {other:?}"),
        }

        let failed = ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Failed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(TaskEndFailure {
                failure: EndFailure {
                    code: "UNHANDLED_EXCEPTION".to_owned(),
                    message: FailureMessage::Given("gone".to_owned()),
                },
                stored_error_data: None,
            }),
            stored_result: None,
            codec_root: own_root(6),
        });
        let outcome =
            decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
                &kind,
                failed,
                &ErasedCodec,
            )
            .expect("an end");
        assert!(matches!(
            outcome,
            Err(StepError::NotCompleted(NotCompleted {
                reason: TaskRunEndReason::SystemFailure(_)
            }))
        ));
    }

    #[test]
    fn the_end_of_a_task_run_cancelled_by_a_run_reads_its_cancel_cause() {
        let kind = WaitMemberKind::ChangeEnd { run: task(6) };
        let cancelled = ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Cancelled,
            ended_at: instant(),
            cancel_cause: Some(CoreCancelCause::CancelledByRun),
            deadline_cause: None,
            failure: None,
            stored_result: None,
            codec_root: own_root(6),
        });
        let outcome =
            decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
                &kind,
                cancelled,
                &ErasedCodec,
            )
            .expect("an end");
        match outcome {
            Err(StepError::NotCompleted(NotCompleted {
                reason: TaskRunEndReason::Cancelled(cancelled),
            })) => {
                assert_eq!(cancelled.code.text(), "CANCELLED_BY_RUN");
            }
            other => panic!("expected a cancelled end: {other:?}"),
        }
    }

    #[test]
    fn a_failed_task_end_reads_its_declared_error_data_from_the_failure_not_from_the_result() {
        let root =
            CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
        let failed = ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Failed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(TaskEndFailure {
                failure: EndFailure {
                    code: "DECLINED".to_owned(),
                    message: FailureMessage::NotGiven,
                },
                stored_error_data: Some(stored(
                    br#"{"reason":"declined"}"#,
                    root,
                    CoreCodecRole::ErrorData,
                )),
            }),
            stored_result: None,
            codec_root: own_root(6),
        };
        match end_read_of(&PlainCodec, failed) {
            EndRead::Declared { code, .. } => assert_eq!(code, "DECLINED"),
            other => panic!(
                "expected a declared error: {:?}",
                std::mem::discriminant(&other)
            ),
        }
    }

    #[test]
    fn the_end_of_a_task_run_with_an_erased_value_and_a_refused_member_give_their_reasons() {
        let kind = WaitMemberKind::ChangeEnd { run: task(7) };
        let root =
            CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(Uuid::from_u128(7)));
        let custom = encode_stored_bytes(
            Some(&ErasedCodec),
            b"\"x\"",
            &CodecContext {
                root,
                role: CoreCodecRole::Output,
            },
            None,
        )
        .expect("custom bytes encode");
        let erased = ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Completed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: None,
            stored_result: Some(custom),
            codec_root: own_root(7),
        });
        let reason = decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
            &kind,
            erased,
            &ErasedCodec,
        )
        .expect_err("erased");
        assert!(matches!(reason, ChangeOfTaskEndReason::ValueErased(_)));
        let inside = ChangeAnswer::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp);
        let reason = decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
            &kind,
            inside,
            &ErasedCodec,
        )
        .expect_err("refused");
        assert!(matches!(
            reason,
            ChangeOfTaskEndReason::WaitTargetRunsInsideWakeUp(_)
        ));
    }

    /// The unreadable record that `attempt` ends the wake-up with.
    fn unreadable_of(
        attempt: impl FnOnce() + std::panic::UnwindSafe,
    ) -> crate::panics::UnreadableRecordDefect {
        let caught = std::panic::catch_unwind(attempt).expect_err("the record does not read");
        caught
            .downcast_ref::<crate::panics::UnreadableRecordDefect>()
            .expect("the payload is an unreadable record")
            .clone()
    }

    fn failed_task_end(code: &str, stored_error_data: Option<Vec<u8>>) -> ObservedFact {
        ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Failed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(TaskEndFailure {
                failure: EndFailure {
                    code: code.to_owned(),
                    message: FailureMessage::Given("outer".to_owned()),
                },
                stored_error_data,
            }),
            stored_result: None,
            codec_root: own_root(6),
        }
    }

    #[test]
    fn a_failure_with_a_code_of_the_catalog_is_an_end_reason_with_and_without_data() {
        let root =
            CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
        let with_data = stored(
            br#"{"task_id":"t","timeout_ms":5}"#,
            root,
            CoreCodecRole::ErrorData,
        );
        for data in [None, Some(with_data)] {
            match end_read_of(&PlainCodec, failed_task_end("TASK_TIMEOUT", data)) {
                EndRead::Other(EndWire::SystemFailure { cause, detail, .. }) => {
                    assert_eq!(ReasonCode::from(cause).text(), "TASK_TIMEOUT");
                    assert_eq!(detail.as_deref(), Some("outer"));
                }
                _ => panic!("a code of the catalog is an end reason"),
            }
        }
    }

    #[test]
    fn an_end_join_that_did_not_hold_reads_with_its_nodes() {
        let root = CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(
            Uuid::from_u128(9),
        ));
        let kind = WaitMemberKind::ChangeEnd { run: workflow(9) };
        let ended = ChangeAnswer::Observed(ObservedFact::WorkflowEnded {
            state: CoreState::Failed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(EndFailure {
                code: "END_JOIN_NOT_MET".to_owned(),
                message: FailureMessage::NotGiven,
            }),
            stored_result: Some(stored(
                br#"{"not_completed_node_ids":["pay"],"total_not_completed":1}"#,
                root,
                CoreCodecRole::ErrorData,
            )),
            codec_root: Uuid::from_u128(9),
        });
        let outcome = decode_end::<
            String,
            crate::NoError,
            GraphRunEndReason,
            ChangeOfWorkflowEndReason,
        >(&kind, ended, &PlainCodec)
        .expect("the end reads");
        match outcome {
            Err(StepError::NotCompleted(NotCompleted {
                reason: GraphRunEndReason::EndJoinNotMet(found),
            })) => {
                assert_eq!(found.not_completed, vec!["pay".to_owned()]);
                assert_eq!(found.total, 1);
            }
            other => panic!("expected EndJoinNotMet, got {other:?}"),
        }
    }

    #[test]
    fn a_failure_code_that_no_catalog_lists_and_no_data_explains_is_an_unreadable_record() {
        let kind = WaitMemberKind::ChangeEnd { run: task(6) };
        let ended = ChangeAnswer::Observed(failed_task_end("REMOVED_CODE", None));
        let unreadable = unreadable_of(move || {
            let _ = decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
                &kind,
                ended,
                &PlainCodec,
            );
        });
        assert_eq!(unreadable.record, UnreadableRecord::WaitAnswer);
        assert!(unreadable.cause.contains("REMOVED_CODE"), "{unreadable:?}");
    }

    #[test]
    fn a_value_that_the_codec_refuses_and_one_with_no_codec_header_are_unreadable_records() {
        let context = CodecContext {
            root: CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(Uuid::from_u128(8))),
            role: CoreCodecRole::PublishedValue,
        };
        let encoded = encode_stored_bytes(Some(&RefusingCodec), b"1", &context, None)
            .expect("the codec writes");
        for (stored_value, cause) in [(encoded, "panicked"), (vec![0x07, b'1'], "header")] {
            let kind = WaitMemberKind::ChangePublished {
                run: task(8),
                value_name: "stage",
                after: ChangeAfter::NotGiven,
            };
            let answer = ChangeAnswer::Observed(ObservedFact::TaskPublished {
                publish_count: 1,
                value_name_id: 7,
                stored_value,
                codec_root: own_root(8),
            });
            let unreadable = unreadable_of(move || {
                let _ = decode_published::<i64, ChangeOfPublishedAfterReason>(
                    &kind,
                    answer,
                    &RefusingCodec,
                );
            });
            assert_eq!(unreadable.record, UnreadableRecord::WaitAnswer);
            assert!(unreadable.cause.contains(cause), "{unreadable:?}");
        }
    }

    #[test]
    fn a_returned_failed_outcome_with_no_cause_data_is_an_unreadable_record() {
        let kind = WaitMemberKind::ChangeEnd { run: task(6) };
        let failed = ChangeAnswer::Observed(failed_task_end("FAILED_OUTCOME_RETURNED", None));
        let unreadable = unreadable_of(move || {
            let _ = decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
                &kind,
                failed,
                &ErasedCodec,
            );
        });
        assert_eq!(unreadable.record, UnreadableRecord::WaitAnswer);
        assert!(
            unreadable.cause.contains("FAILED_OUTCOME_RETURNED cause"),
            "{unreadable:?}"
        );
    }

    #[test]
    fn a_returned_failed_outcome_end_with_no_message_is_an_unreadable_record() {
        let kind = WaitMemberKind::ChangeEnd { run: task(6) };
        let root =
            CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
        let envelope = br#"{"v":1,"kind":"FAILED_OUTCOME","outcome":"FailedOutcome","code":"UNHANDLED_EXCEPTION","message":null,"data_text":null,"ended_at_micros":null,"cause":null}"#;
        let failed = ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Failed,
            ended_at: instant(),
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(TaskEndFailure {
                failure: EndFailure {
                    code: "FAILED_OUTCOME_RETURNED".to_owned(),
                    message: FailureMessage::NotGiven,
                },
                stored_error_data: Some(stored(envelope, root, CoreCodecRole::ErrorData)),
            }),
            stored_result: None,
            codec_root: own_root(6),
        });
        let unreadable = unreadable_of(move || {
            let _ = decode_end::<String, crate::NoError, TaskRunEndReason, ChangeOfTaskEndReason>(
                &kind,
                failed,
                &PlainCodec,
            );
        });
        assert_eq!(unreadable.record, UnreadableRecord::WaitAnswer);
        assert!(
            unreadable.cause.contains("FAILED_OUTCOME_RETURNED message"),
            "{unreadable:?}"
        );
    }

    #[test]
    fn a_published_value_of_a_task_run_gives_a_token_with_the_value_name_id_of_the_fact() {
        let id = Uuid::from_u128(8);
        let kind = WaitMemberKind::ChangePublished {
            run: task(8),
            value_name: "stage",
            after: ChangeAfter::PublishCount(1),
        };
        let root = CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(id));
        let answer = ChangeAnswer::Observed(ObservedFact::TaskPublished {
            publish_count: 4,
            value_name_id: 7,
            stored_value: stored(b"\"v\"", root, CoreCodecRole::PublishedValue),
            codec_root: own_root(8),
        });
        let seen =
            decode_published::<String, ChangeOfPublishedAfterReason>(&kind, answer, &ErasedCodec)
                .expect("the published value is read");
        assert_eq!(seen.value, "v");
        assert_eq!(seen.skipped, 2);
        let expected = token_text(CoreChangeToken::of_published(id, 7, 4));
        assert_eq!(seen.token, expected);
    }

    #[test]
    fn the_skipped_changes_are_the_changes_between_the_token_and_the_change_that_the_wait_saw() {
        assert_eq!(ChangeAfter::NotGiven.skipped_before(5), 0);
        assert_eq!(ChangeAfter::PublishCount(2).skipped_before(3), 0);
        assert_eq!(ChangeAfter::PublishCount(2).skipped_before(6), 3);
        assert_eq!(ChangeAfter::StateChangeSeq(1).skipped_before(4), 2);
    }
}
