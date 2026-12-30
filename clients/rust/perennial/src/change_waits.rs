//! The waits of a durable function on the change of another run (`ChangeOf`): the wire member of each kind of wait,
//! and the decoders of the answers of the core (`ChangeAnswer`).
//!
//! A change member is a [`ChangeMember`](crate::context::ChangeMember) whose kind names the run and the fact. The decoder
//! of the member reads the answer of the core through the kind that it is given, so the run, the token and the
//! value name exist in one place.

use perennial_core::host::{
    ChangeAnswer, ChangeMemberRefusal, ObservedFact, TaskEndOutcome, TokenMismatch,
    UnreadableRecord,
};
use perennial_core::operations::reads::{ChangeSeen, ChangeToken as CoreChangeToken, DecodedValue};
use perennial_core::operations::wire::context::members::{RunLocationWire, SentSignalWire};
use perennial_core::operations::wire::context::request_members::{
    ChangeOfWire, ChangeTokenWire, SeenTokenWire, TaskFactWire, WaitMemberWire, WatchedFactWire,
    WorkflowFactWire,
};
use perennial_core::values::{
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
use crate::runs::{ChangeToken, Seen, WorkflowRunFacts};
use crate::state_map::{EndRead, EndResult, declared_end_owned, end_result_of};
use crate::wire;

/// What a change member saw before its wait. The core checks that a token belongs to the run and the fact of the member
/// and refuses it with `TokenOfAnotherRun`.
#[derive(Debug, Clone)]
pub enum ChangeAfter {
    /// No token: a state member answers at once, a published value member answers with the first value.
    NotGiven,
    /// The token of an earlier answer.
    Token(CoreChangeToken),
    /// A token whose bytes do not read.
    NotReadable,
}

impl ChangeAfter {
    /// What the token `token` of a caller says.
    pub(crate) fn of(token: &ChangeToken) -> ChangeAfter {
        match CoreChangeToken::from_bytes(&token.to_core().0) {
            Ok(token) => ChangeAfter::Token(token),
            Err(_) => ChangeAfter::NotReadable,
        }
    }

    /// The changes between the token and the change `count` that the wait saw; 0 with no token.
    fn skipped_before(&self, count: i32) -> u32 {
        let seen = match self {
            ChangeAfter::NotGiven | ChangeAfter::NotReadable => return 0,
            ChangeAfter::Token(token) => match token.seen() {
                ChangeSeen::StateChangeSeq(seq) => seq,
                ChangeSeen::Published { publish_count, .. } => publish_count,
            },
        };
        crate::link::narrowed::<i32, u32>(
            "skipped",
            count.saturating_sub(seen).saturating_sub(1).max(0),
        )
    }

    fn wire(&self) -> SeenTokenWire {
        match self {
            ChangeAfter::NotGiven => SeenTokenWire::NotSeenYet {},
            ChangeAfter::Token(token) => SeenTokenWire::Token {
                token: ChangeTokenWire(*token),
            },
            ChangeAfter::NotReadable => SeenTokenWire::NotReadable {},
        }
    }
}

/// Which change of another run a member waits for. The type is public inside a private module (not exported), so that
/// the hooks of the run kinds can name it.
#[derive(Debug, Clone)]
pub enum ChangeKind {
    /// The end of another run (`ChangeOf::end`).
    End { run: OtherRun },
    /// The state of a workflow run, after a token (`ChangeOf::state`, `ChangeOf::state_after`).
    State { run: OtherRun, after: ChangeAfter },
    /// A published value of another run, after a token (`ChangeOf::published`, `ChangeOf::published_after`).
    Published {
        run: OtherRun,
        value_name: &'static str,
        after: ChangeAfter,
    },
    /// The reply to a signal that this run sent (`ChangeOf::reply`).
    Reply {
        receiver: OtherRun,
        receiver_retention:
            perennial_core::operations::wire::families::sends::values::LocationRetentionWire,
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
            expected: run.ref_definition(call)?,
            fact: match fact {
                WatchedFact::End => TaskFactWire::End {},
                WatchedFact::Published { value_name } => TaskFactWire::PublishedValue {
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
            expected: run.expected_workflow(call)?,
            fact: match fact {
                WatchedFact::End => WorkflowFactWire::End {},
                WatchedFact::State => WorkflowFactWire::State {},
                WatchedFact::Published { value_name } => WorkflowFactWire::PublishedValue {
                    value_name: wire::text(call, "value", value_name)?,
                },
            },
        },
    };
    Ok(WaitMemberWire::Change {
        member: ChangeOfWire::Observe { watched, after },
    })
}

/// The wire member of the change kinds of [`ChangeKind`]. A kind that is no change wait is a defect of the caller.
pub(crate) fn change_member_wire_of(
    call: CallName,
    kind: &ChangeKind,
) -> Result<WaitMemberWire, InvalidCall> {
    match kind {
        ChangeKind::End { run } => {
            observe_wire(call, run, WatchedFact::End, SeenTokenWire::NotSeenYet {})
        }
        ChangeKind::State { run, after } => {
            observe_wire(call, run, WatchedFact::State, after.wire())
        }
        ChangeKind::Published {
            run,
            value_name,
            after,
        } => observe_wire(
            call,
            run,
            WatchedFact::Published { value_name },
            after.wire(),
        ),
        ChangeKind::Reply {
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
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The answers
// ---------------------------------------------------------------------------------------------------------------------

/// The reason of a member of the wait `call` on `run` that the core refused.
fn refused_member<N: FromAnyRefusal>(
    call: CallName,
    run: &OtherRun,
    refusal: ChangeMemberRefusal,
) -> N {
    let subject = run.subject(call);
    from_any(match refusal {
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
        ChangeMemberRefusal::RunDroppedOutsideRetention => {
            AnyRefusal::RunDroppedOutsideRetention(RunDroppedOutsideRetention {
                subject,
                detail: "the partition of the target run was dropped outside retention".to_owned(),
            })
        }
        ChangeMemberRefusal::WaitTargetRunsInsideWakeUp => {
            AnyRefusal::WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp {
                subject,
                detail: "the target task run runs inside a wake-up".to_owned(),
            })
        }
        ChangeMemberRefusal::RunOfAnotherDefinition { found } => {
            crate::recorded_calls::run_of_another_definition(run.name_kind(), &found, subject, call)
        }
        ChangeMemberRefusal::PublishedValueNotDeclared {
            value_name,
            definition,
        } => AnyRefusal::InvalidCall(wire::invalid_call(
            call,
            InvalidCallCode::PublishedValueNotDeclared,
            "published",
            format!("{definition:?} registers no published value {value_name:?}"),
        )),
        ChangeMemberRefusal::TokenOfAnotherRun { cause } => {
            AnyRefusal::TokenOfAnotherRun(TokenOfAnotherRun {
                subject,
                detail: token_mismatch_text(cause).to_owned(),
            })
        }
    })
}

/// Why the core refused the token of a member.
fn token_mismatch_text(cause: TokenMismatch) -> &'static str {
    match cause {
        TokenMismatch::AnotherRun => "the change token belongs to another run",
        TokenMismatch::OfPublishedValue => {
            "the change token is a published-value token, not a state token"
        }
        TokenMismatch::OfState => "the change token is a state token, not a published-value token",
        TokenMismatch::AnotherValue => "the change token belongs to another published value",
        TokenMismatch::NotReadable => "the change token does not read",
    }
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
    ChangeToken::of_core(perennial_core::text_forms::ChangeTokenText(
        token.to_bytes().to_vec(),
    ))
}

/// The answer of `ChangeOf::state` and `ChangeOf::state_after`.
pub(crate) fn decode_state<N: FromAnyRefusal>(
    kind: &ChangeKind,
    answer: ChangeAnswer,
    _codec: &dyn CoreValueCodec,
) -> Result<Seen<WorkflowRunFacts>, N> {
    let ChangeKind::State { run, after } = kind else {
        crate::link::defect(
            "ChangeOf::state".to_owned(),
            format!("a state decoder was given {kind:?}"),
        );
    };
    match answer {
        ChangeAnswer::Refused(refusal) => Err(refused_member(CallName::WaitChange, run, refusal)),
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
    kind: &ChangeKind,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Seen<V>, N> {
    let ChangeKind::Published { run, after, .. } = kind else {
        crate::link::defect(
            "ChangeOf::published".to_owned(),
            format!("a published decoder was given {kind:?}"),
        );
    };
    let subject = run.subject(CallName::WaitPublished);
    let (publish_count, value_name_id, stored, role, root) = match answer {
        ChangeAnswer::Refused(refusal) => {
            return Err(refused_member(CallName::WaitPublished, run, refusal));
        }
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
            CoreCodecRoot::WorkflowRun(perennial_core::refusal::WorkflowRunId::new(codec_root)),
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
    kind: &ChangeKind,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<crate::context::ReplyAnswer<R>, ChangeOfReplyReason> {
    let ChangeKind::Reply { receiver, .. } = kind else {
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
                CoreCodecRoot::WorkflowRun(perennial_core::refusal::WorkflowRunId::new(codec_root));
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
                perennial_core::operations::reads::ReplyNotComingCause::SignalNotConsumed => {
                    ReplyNotComingCause::SignalNotConsumed
                }
                perennial_core::operations::reads::ReplyNotComingCause::ConsumedWithNoReply => {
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
        ChangeAnswer::ReplySignalNotFound => Err(refused_member(
            CallName::WaitReply,
            receiver,
            ChangeMemberRefusal::RunDroppedByRetention,
        )),
        ChangeAnswer::Refused(
            absent @ (ChangeMemberRefusal::RunNotFound
            | ChangeMemberRefusal::RunNotFoundMayStillCommit
            | ChangeMemberRefusal::RunDroppedByRetention
            | ChangeMemberRefusal::RunDroppedOutsideRetention),
        ) => Err(refused_member(CallName::WaitReply, receiver, absent)),
        other @ (ChangeAnswer::Observed(_)
        | ChangeAnswer::Refused(
            ChangeMemberRefusal::WaitTargetRunsInsideWakeUp
            | ChangeMemberRefusal::RunOfAnotherDefinition { .. }
            | ChangeMemberRefusal::PublishedValueNotDeclared { .. }
            | ChangeMemberRefusal::TokenOfAnotherRun { .. },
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
fn end_read_of(codec: &dyn CoreValueCodec, fact: ObservedFact) -> EndRead<'static> {
    use perennial_core::catalog::WorkflowRunState as CoreState;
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
                CoreCodecRoot::WorkflowRun(perennial_core::refusal::WorkflowRunId::new(codec_root));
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
) -> EndRead<'static> {
    let Some(stored) = stored else {
        crate::link::defect(
            call.to_owned(),
            "a completed end holds no stored value".to_owned(),
        )
    };
    match watched_value(codec, &stored, root, role) {
        DecodedValue::Decoded(plain) => EndRead::Value(std::borrow::Cow::Owned(plain)),
        DecodedValue::Erased(_) => EndRead::Erased,
    }
}

/// The end of a run that ended failed. `stored`: the stored data of the failure.
///
/// A code of the catalog is an end reason, with or without data; `check` refuses a declared error with such a code.
/// Every other code is a declared error ([`declared_end_owned`]).
fn failed_read(
    codec: &dyn CoreValueCodec,
    call: &str,
    root: CoreCodecRoot,
    failure: Option<perennial_core::host::EndFailure>,
    stored: Option<Vec<u8>>,
    ended_at: chrono::DateTime<chrono::Utc>,
) -> EndRead<'static> {
    use perennial_core::host::FailureMessage;
    let Some(failure) = failure else {
        crate::link::defect(call.to_owned(), "a failed end holds no failure".to_owned())
    };
    let message = match failure.message {
        FailureMessage::Given(text) => Some(text),
        FailureMessage::NotGiven => None,
    };
    let data = stored.map(|stored| watched_value(codec, &stored, root, CoreCodecRole::ErrorData));
    if crate::error_codec::failure_cause_from_str(&failure.code).is_none() {
        return declared_end_owned(failure.code, data);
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
) -> EndRead<'static> {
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
    cancel_cause: Option<perennial_core::catalog::CancelCause>,
    deadline_cause: Option<perennial_core::catalog::DeadlineCause>,
) -> EndRead<'static> {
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
    kind: &ChangeKind,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Result<T, StepError<E, M>>, N> {
    let ChangeKind::End { run } = kind else {
        crate::link::defect(
            "ChangeOf::end".to_owned(),
            format!("an end decoder was given {kind:?}"),
        );
    };
    let subject = run.subject(CallName::Wait);
    let fact = match answer {
        ChangeAnswer::Refused(refusal) => return Err(refused_member(CallName::Wait, run, refusal)),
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
    use std::collections::BTreeSet;

    use chrono::TimeZone;
    use perennial_core::catalog::{CancelCause as CoreCancelCause, WorkflowRunState as CoreState};
    use perennial_core::host::{EndFailure, FailureMessage, TaskEndFailure};
    use perennial_core::values::{CodecContext, ValueCodec, encode_stored_bytes};
    use uuid::Uuid;

    use perennial_core::operations::wire::context::request_members::{
        RefDefinitionWire, RefFormWire,
    };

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
                TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(uuid)),
                "echo".to_owned(),
            ),
        )
    }

    fn state_kind(run: OtherRun, after: ChangeAfter) -> ChangeKind {
        ChangeKind::State { run, after }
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
        let published = |run| ChangeKind::Published {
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
            EndRead::Value(plain) => assert_eq!(&*plain, b"3"),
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
    fn a_token_that_the_core_refused_gives_token_of_another_run_with_its_cause() {
        let causes: BTreeSet<&str> = TokenMismatch::ALL
            .into_iter()
            .map(token_mismatch_text)
            .collect();
        assert_eq!(causes.len(), TokenMismatch::ALL.len());
        for cause in TokenMismatch::ALL {
            let kind = state_kind(workflow(2), ChangeAfter::NotGiven);
            let answer = ChangeAnswer::Refused(ChangeMemberRefusal::TokenOfAnotherRun { cause });
            match decode_state::<ChangeOfStateAfterReason>(&kind, answer, &ErasedCodec) {
                Err(ChangeOfStateAfterReason::TokenOfAnotherRun(refused)) => {
                    assert_eq!(refused.detail, token_mismatch_text(cause));
                }
                other => panic!("{cause:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_member_on_a_run_of_another_definition_names_the_definition_that_the_run_has() {
        let found =
            perennial_core::refusal::RegisteredName::new("order".to_owned()).expect("a name");
        let answer = ChangeAnswer::Refused(ChangeMemberRefusal::RunOfAnotherDefinition { found });
        let kind = state_kind(workflow(1), ChangeAfter::NotGiven);
        match decode_state::<RecordedReadReason>(&kind, answer, &ErasedCodec) {
            Err(RecordedReadReason::RunOfAnotherDefinition(refused)) => {
                assert_eq!(refused.found.name, "order");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_value_that_the_definition_does_not_register_is_an_invalid_call_of_the_member() {
        let answer = ChangeAnswer::Refused(ChangeMemberRefusal::PublishedValueNotDeclared {
            value_name: "stage".to_owned(),
            definition: "order".to_owned(),
        });
        let kind = ChangeKind::Published {
            run: workflow(1),
            value_name: "stage",
            after: ChangeAfter::NotGiven,
        };
        let refused = decode_published::<i64, ChangeOfPublishedReason>(&kind, answer, &ErasedCodec)
            .expect_err("refused");
        assert!(
            matches!(refused, ChangeOfPublishedReason::InvalidCall(_)),
            "{refused:?}"
        );
    }

    #[test]
    fn the_wire_member_of_a_wait_carries_the_token_as_the_caller_gave_it() {
        let id = Uuid::from_u128(3);
        let token = CoreChangeToken::of_state_change_seq(id, 4);
        let after = ChangeAfter::of(&token_text(token));
        assert_eq!(
            after.wire(),
            SeenTokenWire::Token {
                token: ChangeTokenWire(token)
            }
        );
        assert_eq!(after.skipped_before(7), 2);
        assert_eq!(ChangeAfter::NotGiven.wire(), SeenTokenWire::NotSeenYet {});
        assert_eq!(
            ChangeAfter::NotReadable.wire(),
            SeenTokenWire::NotReadable {}
        );
        assert_eq!(ChangeAfter::NotGiven.skipped_before(7), 0);
    }

    #[test]
    fn the_wire_member_of_a_wait_names_the_definition_of_its_ref_or_none() {
        let by_id = change_member_wire_of(
            CallName::WaitChange,
            &state_kind(workflow(1), ChangeAfter::NotGiven),
        )
        .expect("a member");
        let WaitMemberWire::Change {
            member:
                ChangeOfWire::Observe {
                    watched: WatchedFactWire::WorkflowRun { expected, .. },
                    ..
                },
        } = by_id
        else {
            panic!("{by_id:?}");
        };
        assert_eq!(expected.definition, RefDefinitionWire::NotKnown {});
        assert_eq!(expected.form, RefFormWire::DurableFunction);
        let of_task = change_member_wire_of(CallName::Wait, &ChangeKind::End { run: task(1) })
            .expect("a member");
        let WaitMemberWire::Change {
            member:
                ChangeOfWire::Observe {
                    watched: WatchedFactWire::TaskRun { expected, .. },
                    ..
                },
        } = of_task
        else {
            panic!("{of_task:?}");
        };
        assert!(matches!(
            expected,
            RefDefinitionWire::Named { name } if name.as_str() == "echo"
        ));
    }

    #[test]
    fn a_reply_that_cannot_come_gives_its_cause_and_the_end_of_the_receiver() {
        let kind = ChangeKind::Reply {
            receiver: workflow(4),
            receiver_retention:
                perennial_core::operations::wire::families::sends::values::LocationRetentionWire::Forever,
            dedup_digest: Uuid::nil(),
        };
        let answer = ChangeAnswer::ReplyNotComing {
            cause: perennial_core::operations::reads::ReplyNotComingCause::ConsumedWithNoReply,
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
        let absent = |refusal| {
            decode_reply::<String>(&kind, ChangeAnswer::Refused(refusal), &ErasedCodec)
                .expect_err("the receiver is absent")
        };
        assert!(matches!(
            absent(ChangeMemberRefusal::RunNotFound),
            ChangeOfReplyReason::RunNotFound(_)
        ));
        assert!(matches!(
            absent(ChangeMemberRefusal::RunNotFoundMayStillCommit),
            ChangeOfReplyReason::RunNotFoundMayStillCommit(_)
        ));
        assert!(matches!(
            absent(ChangeMemberRefusal::RunDroppedOutsideRetention),
            ChangeOfReplyReason::RunDroppedOutsideRetention(_)
        ));
    }

    #[test]
    fn a_reply_value_is_read_as_its_type_and_an_erased_one_gives_value_erased() {
        let kind = ChangeKind::Reply {
            receiver: workflow(5),
            receiver_retention:
                perennial_core::operations::wire::families::sends::values::LocationRetentionWire::Forever,
            dedup_digest: Uuid::nil(),
        };
        let root = Uuid::from_u128(5);
        let core_root =
            CoreCodecRoot::WorkflowRun(perennial_core::refusal::WorkflowRunId::new(root));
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
        let kind = ChangeKind::End { run: task(6) };
        let root =
            CoreCodecRoot::TaskRun(perennial_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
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
                reason: TaskRunEndReason::BuiltInFailure(_)
            }))
        ));
    }

    #[test]
    fn the_end_of_a_task_run_cancelled_by_a_run_reads_its_cancel_cause() {
        let kind = ChangeKind::End { run: task(6) };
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
            CoreCodecRoot::TaskRun(perennial_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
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
        let kind = ChangeKind::End { run: task(7) };
        let root =
            CoreCodecRoot::TaskRun(perennial_core::refusal::TaskRunId::new(Uuid::from_u128(7)));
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
            CoreCodecRoot::TaskRun(perennial_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
        let with_data = stored(
            br#"{"task_id":"t","timeout_ms":5}"#,
            root,
            CoreCodecRole::ErrorData,
        );
        for data in [None, Some(with_data)] {
            match end_read_of(&PlainCodec, failed_task_end("TASK_TIMEOUT", data)) {
                EndRead::Other(EndWire::BuiltInFailure { cause, detail, .. }) => {
                    assert_eq!(ReasonCode::from(cause).text(), "TASK_TIMEOUT");
                    assert_eq!(detail.as_deref(), Some("outer"));
                }
                _ => panic!("a code of the catalog is an end reason"),
            }
        }
    }

    #[test]
    fn an_end_join_that_did_not_hold_reads_with_its_nodes() {
        let root = CoreCodecRoot::WorkflowRun(perennial_core::refusal::WorkflowRunId::new(
            Uuid::from_u128(9),
        ));
        let kind = ChangeKind::End { run: workflow(9) };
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
        let kind = ChangeKind::End { run: task(6) };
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
            root: CoreCodecRoot::TaskRun(perennial_core::refusal::TaskRunId::new(Uuid::from_u128(
                8,
            ))),
            role: CoreCodecRole::PublishedValue,
        };
        let encoded = encode_stored_bytes(Some(&RefusingCodec), b"1", &context, None)
            .expect("the codec writes");
        for (stored_value, cause) in [(encoded, "panicked"), (vec![0x07, b'1'], "header")] {
            let kind = ChangeKind::Published {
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
        let kind = ChangeKind::End { run: task(6) };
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
        let kind = ChangeKind::End { run: task(6) };
        let root =
            CoreCodecRoot::TaskRun(perennial_core::refusal::TaskRunId::new(Uuid::from_u128(6)));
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
        let kind = ChangeKind::Published {
            run: task(8),
            value_name: "stage",
            after: ChangeAfter::Token(CoreChangeToken::of_published(id, 7, 1)),
        };
        let root = CoreCodecRoot::TaskRun(perennial_core::refusal::TaskRunId::new(id));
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
        let run = Uuid::from_u128(8);
        let published = ChangeAfter::Token(CoreChangeToken::of_published(run, 7, 2));
        assert_eq!(published.skipped_before(3), 0);
        assert_eq!(published.skipped_before(6), 3);
        let state = ChangeAfter::Token(CoreChangeToken::of_state_change_seq(run, 1));
        assert_eq!(state.skipped_before(4), 2);
    }
}
