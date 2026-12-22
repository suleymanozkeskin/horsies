//! Durable waits: wait for first (step kind 13) and wait for all (step kind 14).
//!
//! Members: pending steps and children (work members), signal arrivals (the
//! end request is one, by its reserved name), and other-run members
//! (`ChangeOf`: the end, the state or a published value of another run, or the
//! reply to a sent signal). A wait with a signal member or an other-run member
//! needs `until`.
//!
//! The order rule at the call, final for every replay:
//! 1. an ended work member answers (the lowest end rank); an other-run member
//!    whose fact is past its token answers next, in member order;
//! 2. else the wait opens and takes the buffered signal that the matching gives it;
//! 3. else, when `until` has passed at the database time and no inbox item
//!    answers first, the time answers; a later wake-up reads the other runs
//!    once more before it lets the time answer ([`EarlyLook`]);
//! 4. else the wait stays open and the function suspends; phase 1 of a later
//!    wake-up answers it in inbox order.
//!
//! One transaction locks the targets of at most `FRONTIER_TARGETS_MAXIMUM`
//! other-run members ([`OtherRunReads`]). The call of a wait on more of them
//! reads no fact. It records the wait with the waiter row of each member, and
//! gives the run one inbox item for each member, in member order. The item says
//! that nobody read the member's fact since its waiter row is there. The
//! wake-ups that follow read the facts in groups, in inbox order, so the order
//! rule stays the same: a member whose fact was past its token at the call
//! answers before a signal that was in the buffer, and before the time.
//!
//! A wait stops nothing: a work member that did not answer runs on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod answers;
mod confirmed;
mod frontier_record;
pub(super) mod phase1;
mod reply_members;
mod store;
mod target_runs;

use std::collections::BTreeSet;

use crate::workflow_engine::durable::invalid_call::InvalidDurableCall;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::catalog::{RunEndKind, WorkflowRunState};
use crate::core::defaults::{FRONTIER_TARGETS_MAXIMUM, WAIT_MEMBER_MAXIMUM};
use crate::refusal::{ContractDefect, CoreComponent, DefectCause, DefectSubject, HorsiesDefect};
use crate::workflow_engine::change_waiters::{
    ChangeMemberRefusal, ObservedFact, SeenToken, WatchedFact,
};
use crate::workflow_engine::durable::recorded_calls::{TaskRunTarget, WorkflowRunTarget};
use crate::workflow_engine::durable::replay::compute_durable_input_digest;
use crate::workflow_engine::durable::{
    DurableBodyError, DurableHandle, DurableStepKind, DurableStepOutcome,
};
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::signals::{
    EndRequested, ReplyNotComingCause, SentSignalRef, SignalMatchKey,
};

pub(super) use crate::workflow_engine::signals::matching::WaitInboxItem;
pub(super) use answers::delete_member_answers_in_tx;
pub(super) use confirmed::{look_before_phase1_on, EarlyLook, EarlyLookCause};
pub(super) use phase1::{
    lock_open_wait_targets_in_phase1, settle_open_wait_in_phase1, LockedTargets, OpenWaitSettled,
    Phase1Counters, Phase1Wait,
};

const STORED_MEMBERS_MAGIC: &[u8; 4] = b"HWM1";

// ---------------------------------------------------------------------------
// Members
// ---------------------------------------------------------------------------

/// One member of a durable wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitMember {
    /// A pending task step or child run of this run (a work member).
    Step(DurableHandle),
    /// The arrival of a signal.
    Signal(SignalArrival),
    /// A change of another run.
    Change(ChangeOfMember),
}

/// A signal arrival member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalArrival {
    /// A signal of a name that the workflow declares, with its match key.
    Declared {
        name: String,
        match_key: SignalMatchKey,
    },
    /// The run's end request.
    EndRequest,
}

/// An other-run member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOfMember {
    /// The end, the state or one published value of another run, after a token.
    Observe {
        watched: WatchedFact,
        after: SeenToken,
    },
    /// The reply to a signal that this run sent with a reply type.
    Reply(SentSignalRef),
}

/// An other-run member whose retention class may be `not_known`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchedFactRequest {
    WorkflowRun {
        run: WorkflowRunTarget,
        fact: crate::workflow_engine::change_waiters::WorkflowRunFact,
    },
    TaskRun {
        run: TaskRunTarget,
        fact: crate::workflow_engine::change_waiters::TaskRunFact,
    },
}

impl WatchedFactRequest {
    pub fn target_id(self) -> Uuid {
        match self {
            Self::WorkflowRun { run, .. } => run.workflow_run_id(),
            Self::TaskRun { run, .. } => run.task_run_id(),
        }
    }

    /// `change_fact_kinds` of the wait step: 1 end, 2 state, 3 one published
    /// value, for a workflow run and for a task run.
    pub(super) fn fact_kind(self) -> i16 {
        use crate::workflow_engine::change_waiters::{TaskRunFact, WorkflowRunFact};
        match self {
            Self::WorkflowRun {
                fact: WorkflowRunFact::End,
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::End,
                ..
            } => 1,
            Self::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            } => 2,
            Self::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { .. },
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::PublishedValue { .. },
                ..
            } => 3,
        }
    }

    /// The code of this fact in the input digest of a wait. The facts of a task
    /// run have codes of their own there; the stored members have
    /// [`Self::fact_kind`].
    pub fn fact_code(self) -> i16 {
        use crate::workflow_engine::change_waiters::{TaskRunFact, WorkflowRunFact};
        match self {
            Self::WorkflowRun {
                fact: WorkflowRunFact::End,
                ..
            } => 1,
            Self::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            } => 2,
            Self::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { .. },
                ..
            } => 3,
            Self::TaskRun {
                fact: TaskRunFact::End,
                ..
            } => 4,
            Self::TaskRun {
                fact: TaskRunFact::PublishedValue { .. },
                ..
            } => 5,
        }
    }

    pub fn value_name_id(self) -> i32 {
        use crate::workflow_engine::change_waiters::{TaskRunFact, WorkflowRunFact};
        match self {
            Self::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { value_name_id },
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::PublishedValue { value_name_id },
                ..
            } => value_name_id,
            Self::WorkflowRun {
                fact: WorkflowRunFact::End | WorkflowRunFact::State,
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::End,
                ..
            } => 0,
        }
    }
}

/// An other-run wait member whose retention class may be `not_known`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOfMemberRequest {
    Observe {
        watched: WatchedFactRequest,
        after: SeenToken,
    },
    Reply {
        receiver: WorkflowRunTarget,
        dedup_digest: Uuid,
    },
}

/// One member of a durable wait whose retention class may be `not_known`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitMemberRequest {
    Step(DurableHandle),
    Signal(SignalArrival),
    Change(ChangeOfMemberRequest),
}

impl From<WaitMember> for WaitMemberRequest {
    fn from(member: WaitMember) -> Self {
        match member {
            WaitMember::Step(handle) => Self::Step(handle),
            WaitMember::Signal(arrival) => Self::Signal(arrival),
            WaitMember::Change(ChangeOfMember::Observe { watched, after }) => {
                let req = match watched {
                    WatchedFact::WorkflowRun { run, fact } => WatchedFactRequest::WorkflowRun {
                        run: WorkflowRunTarget::Known(run),
                        fact,
                    },
                    WatchedFact::TaskRun { run, fact } => WatchedFactRequest::TaskRun {
                        run: TaskRunTarget::Known(run),
                        fact,
                    },
                };
                Self::Change(ChangeOfMemberRequest::Observe {
                    watched: req,
                    after,
                })
            }
            WaitMember::Change(ChangeOfMember::Reply(sent)) => {
                Self::Change(ChangeOfMemberRequest::Reply {
                    receiver: WorkflowRunTarget::Known(sent.receiver),
                    dedup_digest: sent.dedup_digest,
                })
            }
        }
    }
}

/// The time bound of a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitUntil {
    /// No time bound (a wait of work members only).
    NoTimeBound,
    /// A duration from the frontier's database time, or a timestamp.
    Bound(GraphTimerTarget),
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

/// A signal that a wait took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceivedSignal {
    pub signal_seq: i64,
    /// The plain payload.
    pub payload: Vec<u8>,
    pub match_key: Option<String>,
    pub sent_at: DateTime<Utc>,
    /// The identity of the signal in this run: a reply names it.
    pub dedup_digest: Uuid,
}

/// The answer of an other-run member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeAnswer {
    /// The target's fact, past the member's token.
    Observed(ObservedFact),
    /// The target refused the member.
    Refused(ChangeMemberRefusal),
    /// The receiver replied: the stored reply value and its codec root.
    Replied {
        stored_value: Vec<u8>,
        codec_root: Uuid,
    },
    /// No reply can come.
    ReplyNotComing {
        cause: ReplyNotComingCause,
        receiver_end: WorkflowRunState,
    },
    /// The receiver holds no signal of the sent identity.
    ReplySignalNotFound,
    /// The run ended, and the record of the wait had no room for its value
    /// beside the answers that it held: a read outside the run gives it.
    EndedValueTooLarge { end: RunEndKind },
}

/// The answer of a wait for first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitFirstAnswer {
    StepEnded {
        member: usize,
        outcome: DurableStepOutcome,
    },
    SignalReceived {
        member: usize,
        signal: ReceivedSignal,
    },
    EndRequested {
        member: usize,
        requested: EndRequested,
    },
    Changed {
        member: usize,
        answer: ChangeAnswer,
    },
    TimeReached {
        reached_at: DateTime<Utc>,
    },
}

/// The answer of one member of a wait for all that ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitAllMemberAnswer {
    Step(DurableStepOutcome),
    Change(ChangeAnswer),
}

/// The answer of a wait for all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitAllAnswer {
    /// Every member answered: their answers in input order.
    AllEnded {
        members: Vec<WaitAllMemberAnswer>,
    },
    /// An early signal member came first (`member`: its index among the early members).
    EarlySignal {
        member: usize,
        signal: ReceivedSignal,
    },
    /// The end request came first (`member`: its index among the early members).
    EarlyEndRequest {
        member: usize,
        requested: EndRequested,
    },
    TimeReached {
        reached_at: DateTime<Utc>,
    },
}

// ---------------------------------------------------------------------------
// The stored members (step static_input) and the recorded answer (outcome)
// ---------------------------------------------------------------------------

/// How a signal member names its signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum ArrivalKind {
    Declared,
    EndRequest,
}

/// One member as the wait step stores it: phase 1 reads it back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum StoredMember {
    Step {
        step_seq: i32,
    },
    Signal {
        name_id: i32,
        match_key_digest: Option<Uuid>,
        arrival: ArrivalKind,
    },
    Observe {
        watched: WatchedFact,
        after: SeenToken,
    },
    Reply(SentSignalRef),
    /// An other-run member whose target was not found in any retention class at call time.
    AbsentChange {
        target_id: Uuid,
        fact_code: i16,
        value_name_id: i32,
        reason: ChangeMemberRefusal,
    },
}

impl StoredMember {
    /// The run that an other-run member waits on; none for another member.
    pub(super) fn other_run_id(&self) -> Option<Uuid> {
        match self {
            Self::Observe { watched, .. } => Some(watched.target_id()),
            Self::Reply(sent) => Some(sent.receiver.workflow_run_id),
            Self::AbsentChange { target_id, .. } => Some(*target_id),
            Self::Step { .. } | Self::Signal { .. } => None,
        }
    }
}

/// Who reads the facts of the other-run members of a wait first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OtherRunReads {
    /// At most `FRONTIER_TARGETS_MAXIMUM` other-run members: the call locks
    /// every target and reads every fact, and so does each phase 1.
    ByTheCall,
    /// More: the wake-ups after the call read the facts, each phase 1 those of
    /// at most that many members.
    ByTheWakeUps,
}

impl OtherRunReads {
    /// The rule for a wait with `other_run_members` such members. Pure.
    const fn of_count(other_run_members: usize) -> Self {
        if other_run_members > FRONTIER_TARGETS_MAXIMUM {
            Self::ByTheWakeUps
        } else {
            Self::ByTheCall
        }
    }
}

/// The members of one wait step, in input order (a wait for all lists its early
/// signal members after its members).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct StoredMembers {
    pub kind: StoredWaitKind,
    pub members: Vec<StoredMember>,
    /// A wait for all: the count of members before its early members.
    pub main_members: usize,
}

/// The kind of a wait step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum StoredWaitKind {
    First,
    All,
}

impl StoredMembers {
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = STORED_MEMBERS_MAGIC.to_vec();
        serde_json::to_writer(&mut out, self).unwrap_or_else(|_| raise_wait_state_not_writable());
        out
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let body = bytes
            .strip_prefix(STORED_MEMBERS_MAGIC.as_slice())
            .ok_or_else(|| "wait step static input lacks its member header".to_owned())?;
        serde_json::from_slice(body).map_err(|err| format!("wait members did not decode: {err}"))
    }

    /// Whether a member waits on another run. Pure.
    pub(super) fn waits_on_other_runs(&self) -> bool {
        self.members
            .iter()
            .any(|member| member.other_run_id().is_some())
    }

    /// The distinct workflow runs that an other-run member waits on (their lock
    /// S). Pure.
    pub(super) fn workflow_targets(&self) -> BTreeSet<Uuid> {
        self.members
            .iter()
            .filter_map(|member| match member {
                StoredMember::Observe { watched, .. } => watched.workflow_run(),
                StoredMember::Reply(sent) => Some(sent.receiver),
                StoredMember::Step { .. }
                | StoredMember::Signal { .. }
                | StoredMember::AbsentChange { .. } => None,
            })
            .map(|run| run.workflow_run_id)
            .collect()
    }

    /// Who reads the facts of the other-run members first. Pure.
    pub(super) fn other_run_reads(&self) -> OtherRunReads {
        let other_runs = self.members.iter().filter_map(StoredMember::other_run_id);
        OtherRunReads::of_count(other_runs.count())
    }

    pub(super) fn work_members(&self) -> Vec<i32> {
        self.members
            .iter()
            .filter_map(|member| match member {
                StoredMember::Step { step_seq } => Some(*step_seq),
                StoredMember::Signal { .. }
                | StoredMember::Observe { .. }
                | StoredMember::Reply(_)
                | StoredMember::AbsentChange { .. } => None,
            })
            .collect()
    }
}

pub(super) use crate::workflow_engine::durable::journal_state::StoredRecordedWaitAnswer as RecordedWaitAnswer;

/// The answer that a transaction gives a wait: a signal, or a recorded answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WaitAnswerDraft {
    Signal {
        signal_seq: i64,
        signal_name_id: i32,
    },
    Recorded(RecordedWaitAnswer),
}

// ---------------------------------------------------------------------------
// The call: validation, input digest
// ---------------------------------------------------------------------------

/// One validated wait call, before the signal names resolve to their ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WaitPlan {
    pub kind: StoredWaitKind,
    pub members: Vec<WaitMemberRequest>,
    pub main_members: usize,
    pub until: WaitUntil,
    pub input_digest: Uuid,
}

/// The canonical form of a wait call for its input digest: names and keys as
/// text, targets as ids, and `until` as its form (a duration, not a time).
#[derive(Serialize)]
enum DigestMember<'a> {
    Step(i32),
    Signal(&'a str, Option<&'a str>),
    EndRequest,
    Observe(Uuid, i16, i32, SeenToken),
    Reply(Uuid, Uuid),
}

#[derive(Serialize)]
struct DigestForm<'a> {
    kind: StoredWaitKind,
    main_members: usize,
    members: Vec<DigestMember<'a>>,
    until_after_micros: Option<i64>,
    until_at_micros: Option<i64>,
}

impl WaitPlan {
    pub(super) fn new(
        kind: StoredWaitKind,
        main: &[WaitMemberRequest],
        early: &[SignalArrival],
        until: WaitUntil,
    ) -> Result<Self, DurableBodyError> {
        let mut members = main.to_vec();
        members.extend(early.iter().cloned().map(WaitMemberRequest::Signal));
        validate_members(kind, &members, main.len(), until)?;
        let input_digest = digest_of(kind, &members, main.len(), until);
        Ok(Self {
            kind,
            members,
            main_members: main.len(),
            until,
            input_digest,
        })
    }

    /// Who reads the facts of the other-run members first. Pure.
    pub(super) fn other_run_reads(&self) -> OtherRunReads {
        let other_runs = self.members.iter().filter(|member| match member {
            WaitMemberRequest::Change(_) => true,
            WaitMemberRequest::Step(_) | WaitMemberRequest::Signal(_) => false,
        });
        OtherRunReads::of_count(other_runs.count())
    }

    /// The distinct workflow runs whose fact a member reads (their lock S).
    pub(super) fn workflow_targets(&self) -> Vec<Uuid> {
        let mut ids: Vec<Uuid> = self
            .members
            .iter()
            .filter_map(|member| match member {
                WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
                    watched: WatchedFactRequest::WorkflowRun { run, .. },
                    ..
                }) => Some(run.workflow_run_id()),
                WaitMemberRequest::Change(ChangeOfMemberRequest::Reply { receiver, .. }) => {
                    Some(receiver.workflow_run_id())
                }
                WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
                    watched: WatchedFactRequest::TaskRun { .. },
                    ..
                })
                | WaitMemberRequest::Step(_)
                | WaitMemberRequest::Signal(_) => None,
            })
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }
}

fn validate_members(
    kind: StoredWaitKind,
    members: &[WaitMemberRequest],
    main_members: usize,
    until: WaitUntil,
) -> Result<(), DurableBodyError> {
    if members.is_empty() || members.len() > WAIT_MEMBER_MAXIMUM {
        return Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::WaitMemberCountOutOfRange {
                given: members.len(),
            },
        ));
    }
    if kind == StoredWaitKind::All && main_members == 0 {
        return Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::WaitAllWithoutMainMember,
        ));
    }
    let outside = members.iter().any(|member| match member {
        WaitMemberRequest::Signal(_) | WaitMemberRequest::Change(_) => true,
        WaitMemberRequest::Step(_) => false,
    });
    match until {
        WaitUntil::NoTimeBound if outside => Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::WaitOutsideMemberWithoutUntil,
        )),
        WaitUntil::Bound(GraphTimerTarget::AfterDuration { duration_micros })
            if duration_micros <= 0 =>
        {
            Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::WaitUntilNotAboveZero,
            ))
        }
        WaitUntil::NoTimeBound | WaitUntil::Bound(_) => Ok(()),
    }?;
    let main_signal = members[..main_members]
        .iter()
        .any(|member| matches!(member, WaitMemberRequest::Signal(_)));
    if kind == StoredWaitKind::All && main_signal {
        return Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::WaitAllSignalNotEarly,
        ));
    }
    Ok(())
}

fn digest_of(
    kind: StoredWaitKind,
    members: &[WaitMemberRequest],
    main_members: usize,
    until: WaitUntil,
) -> Uuid {
    let digest_members = members.iter().map(digest_member).collect();
    let (after, at) = match until {
        WaitUntil::NoTimeBound => (None, None),
        WaitUntil::Bound(GraphTimerTarget::AfterDuration { duration_micros }) => {
            (Some(duration_micros), None)
        }
        WaitUntil::Bound(GraphTimerTarget::Until(at)) => (None, Some(at.timestamp_micros())),
    };
    let form = DigestForm {
        kind,
        main_members,
        members: digest_members,
        until_after_micros: after,
        until_at_micros: at,
    };
    let canonical = serde_json::to_vec(&form).unwrap_or_else(|_| raise_wait_state_not_writable());
    let step_kind = match kind {
        StoredWaitKind::First => DurableStepKind::WaitFirst,
        StoredWaitKind::All => DurableStepKind::WaitAll,
    };
    compute_durable_input_digest(step_kind, "wait", &canonical)
}

fn digest_member(member: &WaitMemberRequest) -> DigestMember<'_> {
    match member {
        WaitMemberRequest::Step(handle) => DigestMember::Step(handle.step_seq),
        WaitMemberRequest::Signal(SignalArrival::Declared { name, match_key }) => {
            let key = match match_key {
                SignalMatchKey::NoKey => None,
                SignalMatchKey::Key(text) => Some(text.as_str()),
            };
            DigestMember::Signal(name, key)
        }
        WaitMemberRequest::Signal(SignalArrival::EndRequest) => DigestMember::EndRequest,
        WaitMemberRequest::Change(ChangeOfMemberRequest::Observe { watched, after }) => {
            DigestMember::Observe(
                watched.target_id(),
                watched.fact_code(),
                watched.value_name_id(),
                *after,
            )
        }
        WaitMemberRequest::Change(ChangeOfMemberRequest::Reply {
            receiver,
            dedup_digest,
        }) => DigestMember::Reply(receiver.workflow_run_id(), *dedup_digest),
    }
}

/// Raises the defect of a wait state that does not write as JSON: the state
/// holds numbers, texts and lists that the core builds, so it always writes.
fn raise_wait_state_not_writable() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::DurableContext),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::DurableWaitStateNotWritable,
        },
    }
    .raise()
}

#[cfg(test)]
mod last_look_tests;
#[cfg(test)]
mod many_replies_tests;
#[cfg(test)]
mod many_runs_tests;
#[cfg(test)]
mod unanswered_wait_tests;

#[cfg(test)]
mod pure_tests {
    use std::time::Duration;

    use super::*;
    use crate::broker::workflow_reads::WorkflowRunLocation;

    fn handle(step_seq: i32) -> WaitMember {
        WaitMember::Step(DurableHandle {
            step_seq,
            kind: DurableStepKind::QueuedTask,
            task_run_id: None,
            child_workflow_run_id: None,
        })
    }

    #[test]
    fn a_wait_with_a_signal_member_and_no_until_is_refused_and_a_work_wait_needs_none() {
        let signal = WaitMember::Signal(SignalArrival::EndRequest);
        let refused = WaitPlan::new(
            StoredWaitKind::First,
            &[signal.into()],
            &[],
            WaitUntil::NoTimeBound,
        );
        assert!(matches!(refused, Err(DurableBodyError::InvalidCall(_))));
        let work = WaitPlan::new(
            StoredWaitKind::First,
            &[handle(1).into()],
            &[],
            WaitUntil::NoTimeBound,
        );
        assert!(work.is_ok());
    }

    #[test]
    fn the_input_digest_covers_the_until_form_and_not_the_wall_clock() {
        let until = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(60)));
        let a =
            WaitPlan::new(StoredWaitKind::First, &[handle(1).into()], &[], until).expect("plan");
        let b =
            WaitPlan::new(StoredWaitKind::First, &[handle(1).into()], &[], until).expect("plan");
        assert_eq!(a.input_digest, b.input_digest);
        let other = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(61)));
        let c =
            WaitPlan::new(StoredWaitKind::First, &[handle(1).into()], &[], other).expect("plan");
        assert_ne!(a.input_digest, c.input_digest);
    }

    #[test]
    fn a_wait_takes_one_to_the_member_maximum_and_a_wait_for_all_takes_signals_only_as_early_members(
    ) {
        let none = WaitPlan::new(StoredWaitKind::First, &[], &[], WaitUntil::NoTimeBound);
        assert!(matches!(none, Err(DurableBodyError::InvalidCall(_))));
        let until = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(5)));
        let early = WaitPlan::new(
            StoredWaitKind::All,
            &[handle(1).into()],
            &[SignalArrival::EndRequest],
            until,
        )
        .expect("plan");
        assert_eq!(early.main_members, 1);
        assert_eq!(early.members.len(), 2);
        let signal_main = WaitPlan::new(
            StoredWaitKind::All,
            &[WaitMember::Signal(SignalArrival::EndRequest).into()],
            &[],
            until,
        );
        assert!(matches!(signal_main, Err(DurableBodyError::InvalidCall(_))));
    }

    #[test]
    fn the_wake_ups_read_the_other_runs_of_a_wait_on_more_than_one_transaction_locks() {
        let until = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(5)));
        let mut members: Vec<WaitMemberRequest> = (1..=FRONTIER_TARGETS_MAXIMUM)
            .map(|run| {
                WaitMemberRequest::Change(ChangeOfMemberRequest::Reply {
                    receiver: WorkflowRunTarget::NotKnown(Uuid::from_u128(
                        u128::try_from(run).expect("a small number"),
                    )),
                    dedup_digest: Uuid::from_u128(1),
                })
            })
            .collect();
        members.push(handle(1).into());
        let plan = WaitPlan::new(StoredWaitKind::All, &members, &[], until).expect("plan");
        assert_eq!(plan.other_run_reads(), OtherRunReads::ByTheCall);
        members.push(members[0].clone());
        let plan = WaitPlan::new(StoredWaitKind::All, &members, &[], until).expect("plan");
        assert_eq!(plan.other_run_reads(), OtherRunReads::ByTheWakeUps);
    }

    #[test]
    fn stored_members_and_recorded_answers_round_trip() {
        let watched = WatchedFact::WorkflowRun {
            run: WorkflowRunLocation {
                workflow_run_id: Uuid::from_u128(5),
                retention_class_id: 2,
            },
            fact: crate::workflow_engine::change_waiters::WorkflowRunFact::State,
        };
        let stored = StoredMembers {
            kind: StoredWaitKind::All,
            members: vec![
                StoredMember::Step { step_seq: 3 },
                StoredMember::Observe {
                    watched,
                    after: SeenToken::StateChangeSeq(1),
                },
            ],
            main_members: 2,
        };
        assert_eq!(
            StoredMembers::decode(&stored.encode()).expect("decode"),
            stored
        );
        let answer = RecordedWaitAnswer::Changed {
            member: 1,
            answer: crate::workflow_engine::durable::journal_state::StoredChangeAnswer::Observed(
                crate::workflow_engine::durable::journal_state::StoredObservedFact::WorkflowEnded {
                    state: WorkflowRunState::Cancelled,
                    ended_at: DateTime::<Utc>::from_timestamp_micros(5_000_000).expect("ts"),
                    cancel_cause: Some(crate::catalog::CancelCause::CancelledByOperator),
                    deadline_cause: None,
                    failure: None,
                    stored_result: None,
                    codec_root: Uuid::from_u128(5),
                },
            ),
        };
        let bytes = answer.encode().expect("encode");
        assert_eq!(RecordedWaitAnswer::decode(&bytes).expect("decode"), answer);
    }
}
