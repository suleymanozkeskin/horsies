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
mod observe_members;
pub(super) mod phase1;
mod reply_members;
mod store;
mod target_runs;

use std::collections::BTreeSet;

use crate::durable::invalid_call::InvalidDurableCall;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::durable::recorded_calls::{TaskRunTarget, WorkflowRunTarget};
use crate::durable::replay::compute_durable_input_digest;
use crate::durable::{DurableBodyError, DurableHandle, DurableStepOutcome};
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};
use perennial_core_model::core::defaults::{
    FRONTIER_TARGETS_MAXIMUM, STOP_STEPS_MAXIMUM, WAIT_MEMBER_MAXIMUM,
};
use perennial_core_model::core::id_texts::{ChangeSeen, ChangeToken};
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect,
};
use perennial_core_store::workflow_engine::change_waiters::{
    ChangeMemberRefusal, ObservedFact, SeenToken, TaskRunFact, TokenMismatch, WatchedFact,
    WorkflowRunFact,
};
use perennial_core_store::workflow_engine::expected_run::{ExpectedWorkflowRun, RefDefinition};
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::signals::{
    EndRequested, ReplyNotComingCause, SentSignalRef, SignalMatchKey,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;

pub(super) use answers::delete_member_answers_in_tx;
pub(super) use confirmed::{look_before_phase1_on, EarlyLook, EarlyLookCause};
pub(super) use phase1::{
    lock_open_wait_targets_in_phase1, open_wait_read, settle_open_wait_in_phase1, LockedTargets,
    OpenWait, OpenWaitSettled, Phase1Counters, Phase1Locked, Phase1Wait,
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

/// The published value that a member waits on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum PublishedValueOfMember {
    /// By its name. The digest of the call holds the name and not its
    /// registered id, so it is the same before and after a deploy that
    /// registers the name.
    Named(String),
    /// By its registered id, from a caller that has it.
    Registered { value_name_id: i32 },
}

/// The fact of a workflow run that a member asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum WorkflowFactOfMember {
    End,
    State,
    PublishedValue(PublishedValueOfMember),
}

/// The fact of a task run that a member asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum TaskFactOfMember {
    End,
    PublishedValue(PublishedValueOfMember),
}

/// The fact of another run that a member asks for, as its ref names the run:
/// the retention class and the definition of the run may be `not_known`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchedFactRequest {
    WorkflowRun {
        run: WorkflowRunTarget,
        expected: ExpectedWorkflowRun,
        fact: WorkflowFactOfMember,
    },
    TaskRun {
        run: TaskRunTarget,
        expected: RefDefinition,
        fact: TaskFactOfMember,
    },
}

impl WatchedFactRequest {
    pub const fn target_id(&self) -> Uuid {
        match self {
            Self::WorkflowRun { run, .. } => run.workflow_run_id(),
            Self::TaskRun { run, .. } => run.task_run_id(),
        }
    }

    /// `change_fact_kinds` of the wait step: 1 end, 2 state, 3 one published
    /// value, for a workflow run and for a task run. Pure.
    pub(super) const fn fact_kind(&self) -> i16 {
        match self {
            Self::WorkflowRun {
                fact: WorkflowFactOfMember::End,
                ..
            }
            | Self::TaskRun {
                fact: TaskFactOfMember::End,
                ..
            } => 1,
            Self::WorkflowRun {
                fact: WorkflowFactOfMember::State,
                ..
            } => 2,
            Self::WorkflowRun {
                fact: WorkflowFactOfMember::PublishedValue(_),
                ..
            }
            | Self::TaskRun {
                fact: TaskFactOfMember::PublishedValue(_),
                ..
            } => 3,
        }
    }
}

/// What a member saw before its wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterOfMember {
    /// Nothing, or a count of the fact of the member.
    Seen(SeenToken),
    /// The token of an earlier answer. The call checks that it belongs to the
    /// member.
    Token(ChangeToken),
    /// A token whose text the client could not read.
    TokenNotReadable,
}

impl AfterOfMember {
    /// The count of the fact `watched` that the member saw. Pure.
    ///
    /// Errors: the token belongs to another run, to the other kind of wait or
    /// to another value, or it did not read.
    pub(super) fn seen_of(self, watched: WatchedFact) -> Result<SeenToken, TokenMismatch> {
        let token = match self {
            Self::Seen(seen) => return Ok(seen),
            Self::TokenNotReadable => return Err(TokenMismatch::NotReadable),
            Self::Token(token) => token,
        };
        if token.workflow_run_id() != watched.target_id() {
            return Err(TokenMismatch::AnotherRun);
        }
        match token.seen() {
            ChangeSeen::StateChangeSeq(seq) => match watched {
                WatchedFact::WorkflowRun {
                    fact: WorkflowRunFact::State,
                    ..
                } => Ok(SeenToken::StateChangeSeq(seq)),
                WatchedFact::WorkflowRun {
                    fact: WorkflowRunFact::End | WorkflowRunFact::PublishedValue { .. },
                    ..
                }
                | WatchedFact::TaskRun { .. } => Err(TokenMismatch::OfState),
            },
            ChangeSeen::Published {
                value_name_id: of_token,
                publish_count,
            } => match watched {
                WatchedFact::WorkflowRun {
                    fact: WorkflowRunFact::PublishedValue { value_name_id },
                    ..
                }
                | WatchedFact::TaskRun {
                    fact: TaskRunFact::PublishedValue { value_name_id },
                    ..
                } if value_name_id == of_token => Ok(SeenToken::PublishCount(publish_count)),
                WatchedFact::WorkflowRun {
                    fact: WorkflowRunFact::PublishedValue { .. },
                    ..
                }
                | WatchedFact::TaskRun {
                    fact: TaskRunFact::PublishedValue { .. },
                    ..
                } => Err(TokenMismatch::AnotherValue),
                WatchedFact::WorkflowRun {
                    fact: WorkflowRunFact::End | WorkflowRunFact::State,
                    ..
                }
                | WatchedFact::TaskRun {
                    fact: TaskRunFact::End,
                    ..
                } => Err(TokenMismatch::OfPublishedValue),
            },
        }
    }
}

/// An other-run wait member whose retention class may be `not_known`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeOfMemberRequest {
    Observe {
        watched: WatchedFactRequest,
        after: AfterOfMember,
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

impl From<WatchedFact> for WatchedFactRequest {
    /// The request of a caller that has the place of the run and names no
    /// definition.
    fn from(watched: WatchedFact) -> Self {
        match watched {
            WatchedFact::WorkflowRun { run, fact } => Self::WorkflowRun {
                run: WorkflowRunTarget::Known(run),
                expected: ExpectedWorkflowRun::any(),
                fact: match fact {
                    WorkflowRunFact::End => WorkflowFactOfMember::End,
                    WorkflowRunFact::State => WorkflowFactOfMember::State,
                    WorkflowRunFact::PublishedValue { value_name_id } => {
                        WorkflowFactOfMember::PublishedValue(PublishedValueOfMember::Registered {
                            value_name_id,
                        })
                    }
                },
            },
            WatchedFact::TaskRun { run, fact } => Self::TaskRun {
                run: TaskRunTarget::Known(run),
                expected: RefDefinition::NotKnown,
                fact: match fact {
                    TaskRunFact::End => TaskFactOfMember::End,
                    TaskRunFact::PublishedValue { value_name_id } => {
                        TaskFactOfMember::PublishedValue(PublishedValueOfMember::Registered {
                            value_name_id,
                        })
                    }
                },
            },
        }
    }
}

impl From<WaitMember> for WaitMemberRequest {
    fn from(member: WaitMember) -> Self {
        match member {
            WaitMember::Step(handle) => Self::Step(handle),
            WaitMember::Signal(arrival) => Self::Signal(arrival),
            WaitMember::Change(ChangeOfMember::Observe { watched, after }) => {
                Self::Change(ChangeOfMemberRequest::Observe {
                    watched: watched.into(),
                    after: AfterOfMember::Seen(after),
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

/// What the end of a wait for first does with its other members: the member that
/// came first is not one of them, and each member is one when the time came.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum OtherMembers {
    /// They go on.
    LetRun,
    /// The open steps and child runs among them are stopped as
    /// [`DurableContext::stop_steps`](super::DurableContext::stop_steps) does,
    /// before the wait answers. A signal and a change of another run have
    /// nothing to stop.
    Stop,
}

impl OtherMembers {
    /// Whether the other members go on. Pure.
    const fn go_on(&self) -> bool {
        match self {
            Self::LetRun => true,
            Self::Stop => false,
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
    /// An other-run member that has its answer at the call, a refusal: its run
    /// was not found in any retention class, or the call of the member does not
    /// fit the run (another definition, a value that the definition does not
    /// register, the token of another fact).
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

use crate::durable::journal_state::StoredRecordedWaitAnswer as RecordedWaitAnswer;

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
    ObserveWorkflowRun {
        target: Uuid,
        expected: &'a ExpectedWorkflowRun,
        fact: &'a WorkflowFactOfMember,
        after: DigestAfter,
    },
    ObserveTaskRun {
        target: Uuid,
        expected: &'a RefDefinition,
        fact: &'a TaskFactOfMember,
        after: DigestAfter,
    },
    Reply(Uuid, Uuid),
}

/// What a member saw before its wait, as the caller gave it.
#[derive(Serialize)]
enum DigestAfter {
    Seen(SeenToken),
    Token(Vec<u8>),
    TokenNotReadable,
}

impl From<AfterOfMember> for DigestAfter {
    fn from(after: AfterOfMember) -> Self {
        match after {
            AfterOfMember::Seen(seen) => Self::Seen(seen),
            AfterOfMember::Token(token) => Self::Token(token.to_bytes().to_vec()),
            AfterOfMember::TokenNotReadable => Self::TokenNotReadable,
        }
    }
}

#[derive(Serialize)]
struct DigestForm<'a> {
    kind: StoredWaitKind,
    main_members: usize,
    members: Vec<DigestMember<'a>>,
    until_after_micros: Option<i64>,
    until_at_micros: Option<i64>,
    /// Absent for a wait that stops nothing, which is each wait for all: the
    /// digest of such a call does not name the option.
    #[serde(skip_serializing_if = "OtherMembers::go_on")]
    others: OtherMembers,
}

impl WaitPlan {
    pub(super) fn new(
        kind: StoredWaitKind,
        main: &[WaitMemberRequest],
        early: &[SignalArrival],
        until: WaitUntil,
    ) -> Result<Self, DurableBodyError> {
        Self::ending_with(kind, main, early, until, OtherMembers::LetRun)
    }

    /// The plan of a wait for first that does `others` with its other members.
    ///
    /// Errors: as [`Self::new`]; a wait that stops its other members and has
    /// more steps than one `stop_steps` call takes.
    pub(super) fn first(
        members: &[WaitMemberRequest],
        until: WaitUntil,
        others: OtherMembers,
    ) -> Result<Self, DurableBodyError> {
        let steps = members
            .iter()
            .filter(|member| matches!(member, WaitMemberRequest::Step(_)))
            .count();
        if others == OtherMembers::Stop && steps > STOP_STEPS_MAXIMUM {
            return Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::WaitStopsTooManySteps { given: steps },
            ));
        }
        Self::ending_with(StoredWaitKind::First, members, &[], until, others)
    }

    fn ending_with(
        kind: StoredWaitKind,
        main: &[WaitMemberRequest],
        early: &[SignalArrival],
        until: WaitUntil,
        others: OtherMembers,
    ) -> Result<Self, DurableBodyError> {
        let mut members = main.to_vec();
        members.extend(early.iter().cloned().map(WaitMemberRequest::Signal));
        validate_members(kind, &members, main.len(), until)?;
        let input_digest = digest_of(kind, &members, main.len(), until, others);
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
    others: OtherMembers,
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
        others,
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
            let (target, after) = (watched.target_id(), DigestAfter::from(*after));
            match watched {
                WatchedFactRequest::WorkflowRun { expected, fact, .. } => {
                    DigestMember::ObserveWorkflowRun {
                        target,
                        expected,
                        fact,
                        after,
                    }
                }
                WatchedFactRequest::TaskRun { expected, fact, .. } => {
                    DigestMember::ObserveTaskRun {
                        target,
                        expected,
                        fact,
                        after,
                    }
                }
            }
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
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::DurableContext),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::DurableWaitStateNotWritable,
        },
    }
    .raise()
}

#[cfg(test)]
mod entry_order_tests;
#[cfg(test)]
mod last_look_tests;
#[cfg(test)]
mod many_replies_tests;
#[cfg(test)]
mod many_runs_tests;
#[cfg(test)]
mod other_members_tests;
#[cfg(test)]
mod unanswered_wait_tests;

#[cfg(test)]
mod pure_tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;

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
    fn the_input_digest_covers_the_stop_of_the_other_members() {
        let members = [handle(1).into(), handle(2).into()];
        let until = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(60)));
        let plain =
            WaitPlan::new(StoredWaitKind::First, &members, &[], until).expect("a plain plan");
        let lets_run =
            WaitPlan::first(&members, until, OtherMembers::LetRun).expect("a plan that stops none");
        let stops =
            WaitPlan::first(&members, until, OtherMembers::Stop).expect("a plan that stops");
        assert_eq!(plain.input_digest, lets_run.input_digest);
        assert_ne!(lets_run.input_digest, stops.input_digest);
    }

    #[test]
    fn a_wait_stops_as_many_steps_as_one_stop_steps_call() {
        let steps = |count: usize| -> Vec<WaitMemberRequest> {
            (1..=count)
                .map(|step| handle(i32::try_from(step).expect("a small number")).into())
                .collect()
        };
        let at_the_maximum = steps(STOP_STEPS_MAXIMUM);
        let above = steps(STOP_STEPS_MAXIMUM + 1);
        let none = WaitUntil::NoTimeBound;
        assert!(WaitPlan::first(&at_the_maximum, none, OtherMembers::Stop).is_ok());
        assert!(WaitPlan::first(&above, none, OtherMembers::LetRun).is_ok());
        assert!(matches!(
            WaitPlan::first(&above, none, OtherMembers::Stop),
            Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::WaitStopsTooManySteps { given }
            )) if given == STOP_STEPS_MAXIMUM + 1
        ));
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
            fact: perennial_core_store::workflow_engine::change_waiters::WorkflowRunFact::State,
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
            answer: crate::durable::journal_state::StoredChangeAnswer::Observed(
                perennial_core_store::workflow_engine::stored_run::StoredObservedFact::WorkflowEnded {
                    state: WorkflowRunState::Cancelled,
                    ended_at: DateTime::<Utc>::from_timestamp_micros(5_000_000).expect("ts"),
                    cancel_cause: Some(
                        perennial_core_model::catalog::CancelCause::CancelledByOperator,
                    ),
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
