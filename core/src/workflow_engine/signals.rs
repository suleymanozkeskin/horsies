//! Signals of workflow runs.
//!
//! - [`send_signal`]: one signal to one run, in one transaction under the
//!   run's exclusive lock: the dedup probe, the matching rule, the buffer
//!   limit, the signal row, its inbox item and the wake.
//! - [`request_end`]: the end request command. The end request is one signal
//!   of the reserved name; a graph run refuses it with nothing written.
//! - [`signal_or_start`]: signal the open run of a key, or start a run with the
//!   key and the signal, in one transaction.
//! - [`wait_for_reply`]: the caller's wait for the reply to a signal.
//!
//! Every write path takes its advisory locks before its first in-flight row,
//! and a refusal writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod apply;
#[cfg(test)]
mod bounds_tests;
#[cfg(test)]
mod calls_tests;
#[cfg(test)]
mod command_tests;
mod end_request;
#[cfg(test)]
mod held_calls_tests;
pub(crate) mod matching;
#[cfg(test)]
mod refused_recorded_calls_tests;
mod replies;
mod signal_or_start;
#[cfg(test)]
mod taken_signal_count_tests;
pub(crate) mod target_run;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wait_order_tests;
#[cfg(test)]
mod wait_rule_tests;

use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::registries::RESERVED_END_REQUEST_SIGNAL;
use crate::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use crate::catalog::{InvalidCallCode, RunEndKind};
use crate::core::defaults::{DEDUP_KEY_PLAIN_MAXIMUM, MATCH_KEY_PLAIN_MAXIMUM};
use crate::core::history::identity::uuid7::is_client_uuid7;
use crate::core::value_codec::{digest_plain_bytes, ValueCodec, ValueCodecError};
use crate::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, StatementFailure, WorkDeadline,
};
use crate::refusal::{CallField, RegisteredName};
use crate::workflow_engine::durable::expected_run::ExpectedWorkflowRun;

pub(crate) use apply::{
    apply_signal_locked_in_tx, wait_for_replication, SignalApplyOutcome, StoredSignalRequest,
};
pub(crate) use end_request::{
    check_end_request_arguments, decode_end_request_payload, request_end_locked_in_tx,
    EndRequestOutcome,
};
pub use end_request::{
    request_end, validate_end_request, EndRequestAnswer, EndRequestCommand, EndRequestError,
    EndRequestIssuer, EndRequestRefusal, EndRequestValidationError, EndRequested, EndRunCancelled,
};
pub(crate) use replies::{
    read_reply_fact_in_tx, read_reply_facts_in_tx, LeftInDatabase, ReplyFact,
};
pub use replies::{
    wait_for_reply, wait_for_reply_listening, ReplyNotComingCause, ReplyWaitAnswer, ReplyWaitError,
    SentSignalRef,
};
pub(crate) use signal_or_start::{
    prepare_held_signal_or_start, read_key_unlocked_in, signal_or_start_again,
    signal_or_start_by_read_in_tx, signal_or_start_in_tx, SignalOrStartTry,
};
pub use signal_or_start::{
    prepare_signal_or_start, signal_or_start, PreparedSignalOrStart, SignalOrStartAnswer,
    SignalOrStartError, SignalOrStartRefusal, SignalOrStartRequest,
};
pub(crate) use target_run::{
    lock_run_exclusive_in, lock_runs_in_key_order_in, workflow_run_leaves_in, RunLockMode,
    WorkflowRunLeaves,
};

/// Upper bound of a signal name, in UTF-8 bytes (the registry's name bound).
pub const SIGNAL_NAME_MAXIMUM: usize = 255;

const DOMAIN_SIGNAL_DEDUP_KEY: &[u8] = b"horsies:0.9:signal:dedup_key";
const DOMAIN_SIGNAL_REQUEST_ID: &[u8] = b"horsies:0.9:signal:request_id";
const DOMAIN_SIGNAL_END_REQUEST: &[u8] = b"horsies:0.9:signal:end_request";
const DOMAIN_SIGNAL_MATCH_KEY: &[u8] = b"horsies:0.9:signal:match_key";
const DOMAIN_SIGNAL_PAYLOAD: &[u8] = b"horsies:0.9:signal:payload";

/// The digest of a match key: a graph signal wait, a durable signal arrival and
/// a sent signal all compare this digest, never the text.
pub fn signal_match_key_digest(match_key: &str) -> Uuid {
    digest_plain_bytes(DOMAIN_SIGNAL_MATCH_KEY, &[match_key.as_bytes()])
}

/// The digest of a plain canonical signal payload, made before the value codec.
pub fn signal_payload_digest(plain_payload: &[u8]) -> Uuid {
    digest_plain_bytes(DOMAIN_SIGNAL_PAYLOAD, &[plain_payload])
}

/// The dedup digest of a signal sent with a dedup key.
fn dedup_key_digest(dedup_key: &str) -> Uuid {
    digest_plain_bytes(DOMAIN_SIGNAL_DEDUP_KEY, &[dedup_key.as_bytes()])
}

/// The dedup digest of a signal sent with no dedup key: the digest of its request id.
fn request_id_digest(request_id: Uuid) -> Uuid {
    digest_plain_bytes(DOMAIN_SIGNAL_REQUEST_ID, &[request_id.as_bytes()])
}

/// The dedup digest of the end request of one run: one per run, in a domain of its own.
pub(crate) fn end_request_dedup_digest(workflow_run_id: Uuid) -> Uuid {
    digest_plain_bytes(DOMAIN_SIGNAL_END_REQUEST, &[workflow_run_id.as_bytes()])
}

// ---------------------------------------------------------------------------
// Request types
// ---------------------------------------------------------------------------

/// The match key of a signal or of a signal member: a signal with a key reaches
/// only a member with the same key; a signal with no key only a member with no key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalMatchKey {
    NoKey,
    Key(String),
}

/// Whether the sends and the waits of a signal give a match key, as the
/// declaration of the signal says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchKeyRule {
    /// No send and no wait of the signal gives a match key.
    NotTaken,
    /// Each send and each wait of the signal gives a match key.
    Required,
}

/// Why a send or a wait does not have the match key form of its signal. A send
/// of the wrong form reaches no wait: the signal stays in the buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MatchKeyRefused {
    #[error("the declaration of the signal requires a match key, and none is given")]
    Missing,
    #[error("the declaration of the signal takes no match key, and one is given")]
    NotTaken,
}

impl MatchKeyRefused {
    /// The `InvalidCall` code of the refusal. Pure.
    pub const fn invalid_call(self) -> InvalidCallCode {
        match self {
            Self::Missing => InvalidCallCode::SignalMatchKeyMissing,
            Self::NotTaken => InvalidCallCode::SignalMatchKeyNotTaken,
        }
    }
}

impl MatchKeyRule {
    /// The code of `horsies_signal_names.match_key_rule`. Pure.
    pub(crate) const fn stored_code(self) -> i16 {
        match self {
            Self::NotTaken => 1,
            Self::Required => 2,
        }
    }

    /// The rule of a stored code. Pure.
    ///
    /// Errors: the text of the shape error for a code that is no rule.
    pub(crate) fn of_stored_code(code: i16) -> Result<Self, String> {
        match code {
            1 => Ok(Self::NotTaken),
            2 => Ok(Self::Required),
            other => Err(format!(
                "a signal name has the match key rule {other}, which is not 1 (not taken) or 2 (required)"
            )),
        }
    }

    /// The word of the rule, as the declarations of the clients write it. Pure.
    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::NotTaken => "NOT_TAKEN",
            Self::Required => "REQUIRED",
        }
    }

    /// The match key `given` by one send or one wait of the signal, when it has
    /// the form of the declaration. Pure.
    ///
    /// Errors: [`MatchKeyRefused::Missing`] for a required key that is absent;
    /// [`MatchKeyRefused::NotTaken`] for a key that the signal does not take.
    pub fn take<Key>(self, given: Option<Key>) -> Result<Option<Key>, MatchKeyRefused> {
        match (self, given) {
            (Self::NotTaken, None) => Ok(None),
            (Self::Required, Some(key)) => Ok(Some(key)),
            (Self::Required, None) => Err(MatchKeyRefused::Missing),
            (Self::NotTaken, Some(_)) => Err(MatchKeyRefused::NotTaken),
        }
    }
}

/// The match key that a signal wait of a graph gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WaitMatchKey {
    /// The wait gives no match key.
    NotGiven,
    /// The wait gives a key, and takes the signals with the digest of its text.
    Given { digest: Uuid },
    /// The wait gives a key whose text no send can have: it is empty, or it is
    /// above [`MATCH_KEY_PLAIN_MAXIMUM`]. The validation of the graph refuses it.
    SizeOutOfRange { bytes: usize },
}

impl WaitMatchKey {
    /// The match key of a wait that gives `text`. Pure.
    pub fn of_text(text: &str) -> Self {
        match validate_text_bound(text.len(), MATCH_KEY_PLAIN_MAXIMUM) {
            Ok(()) => Self::Given {
                digest: signal_match_key_digest(text),
            },
            Err(bytes) => Self::SizeOutOfRange { bytes },
        }
    }
}

/// What makes a signal's dedup digest: the caller's dedup key, or the request id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalDedup {
    ByRequestId,
    ByKey(String),
}

/// What made the dedup digest of a prepared signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalDedupOrigin {
    RequestId,
    CallerKey,
}

/// Who sent a signal: a caller, a durable function run by a recorded call, or
/// a task run whose attempt called signal-or-start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalSender {
    Caller,
    DurableRun {
        workflow_run_id: Uuid,
        step_seq: i32,
    },
    TaskRun {
        task_run_id: Uuid,
    },
}

/// One signal send, as the caller gives it (unvalidated).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalSendRequest {
    pub target: WorkflowRunLocation,
    /// What the caller's ref names; a run of another workflow or of the other workflow form
    /// answers [`SignalRefusal::RunOfAnotherDefinition`].
    pub expected: ExpectedWorkflowRun,
    pub signal_name: String,
    /// The plain canonical payload, before the value codec.
    pub payload: Vec<u8>,
    pub match_key: SignalMatchKey,
    pub dedup: SignalDedup,
    /// The client-made UUIDv7 of this request: a repeat finds its own row by it.
    pub request_id: Uuid,
}

/// A match key with its digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PreparedMatchKey {
    NoKey,
    Key { text: String, digest: Uuid },
}

impl PreparedMatchKey {
    pub(crate) fn digest(&self) -> Option<Uuid> {
        match self {
            Self::NoKey => None,
            Self::Key { digest, .. } => Some(*digest),
        }
    }
}

/// What the signal is: a user signal of a declared name, or the end request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SignalNameKind {
    Declared(String),
    EndRequest { reason: String },
}

/// Whether the run that a signal names was found when the call was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalTargetKnowledge {
    /// The run exists: its retention class names its leaves.
    Located,
    /// The call found no run of that id. The run may start in the caller's
    /// own transaction, so the call is held and the relay finds the run when
    /// it applies the signal, or answers why it is absent. The class of the
    /// target is then the class that holds the call (the signal command row),
    /// never the class of the run.
    NotYetLocated,
}

/// A validated signal with its digests, ready for the send transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedSignal {
    pub(crate) target: WorkflowRunLocation,
    pub(crate) target_knowledge: SignalTargetKnowledge,
    pub(crate) expected: ExpectedWorkflowRun,
    pub(crate) name: SignalNameKind,
    pub(crate) payload_plain: Vec<u8>,
    pub(crate) payload_digest: Uuid,
    pub(crate) match_key: PreparedMatchKey,
    pub(crate) dedup_digest: Uuid,
    pub(crate) request_id: Uuid,
    pub(crate) sender: SignalSender,
}

impl PreparedSignal {
    pub fn target(&self) -> WorkflowRunLocation {
        self.target
    }

    /// Whether the call found the target run.
    pub fn target_knowledge(&self) -> SignalTargetKnowledge {
        self.target_knowledge
    }

    /// The signal, for a run that the call did not find: the relay finds the
    /// run when it applies the signal, and `holding_class_id` is the retention
    /// class of the row that holds the call. Pure.
    pub fn for_run_not_yet_located(mut self, holding_class_id: i16) -> Self {
        self.target.retention_class_id = holding_class_id;
        self.target_knowledge = SignalTargetKnowledge::NotYetLocated;
        self
    }

    pub fn request_id(&self) -> Uuid {
        self.request_id
    }

    pub fn dedup_digest(&self) -> Uuid {
        self.dedup_digest
    }

    /// What made the dedup digest: the request id (a call made again mints a
    /// new one) or the caller's dedup key (a call made again finds the first
    /// signal). Pure.
    pub fn dedup_origin(&self) -> SignalDedupOrigin {
        match self.dedup_digest == request_id_digest(self.request_id) {
            true => SignalDedupOrigin::RequestId,
            false => SignalDedupOrigin::CallerKey,
        }
    }

    /// The signal as a reply wait names it.
    pub fn sent_ref(&self) -> SentSignalRef {
        self.sent_ref_at(self.target)
    }

    /// Reference to this signal addressed to `receiver` without cloning the
    /// prepared signal payload.
    pub(crate) fn sent_ref_at(&self, receiver: WorkflowRunLocation) -> SentSignalRef {
        SentSignalRef {
            receiver,
            dedup_digest: self.dedup_digest,
        }
    }
}

/// A signal request that the client boundary refuses before any database work.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SignalValidationError {
    #[error("signal name of {bytes} bytes is outside 1..={SIGNAL_NAME_MAXIMUM} bytes")]
    SignalNameLength { bytes: usize },
    #[error("signal name `{RESERVED_END_REQUEST_SIGNAL}` is reserved for the end request")]
    SignalNameReserved,
    #[error("match key of {bytes} bytes is outside 1..={MATCH_KEY_PLAIN_MAXIMUM} bytes")]
    MatchKeyLength { bytes: usize },
    #[error("dedup key of {bytes} bytes is outside 1..={DEDUP_KEY_PLAIN_MAXIMUM} bytes")]
    DedupKeyLength { bytes: usize },
    #[error("request id {request_id} is not a client UUIDv7")]
    RequestIdNotUuid7 { request_id: Uuid },
}

impl SignalValidationError {
    /// The v9 code and the argument of the refusal. Pure.
    pub fn invalid_call(&self) -> (InvalidCallCode, CallField) {
        match self {
            Self::SignalNameLength { .. } => (InvalidCallCode::NameInvalid, CallField::Payload),
            Self::SignalNameReserved => (InvalidCallCode::SignalNameReserved, CallField::Payload),
            Self::MatchKeyLength { .. } => {
                (InvalidCallCode::TextSizeOutOfRange, CallField::MatchKey)
            }
            Self::DedupKeyLength { .. } => {
                (InvalidCallCode::TextSizeOutOfRange, CallField::DedupKey)
            }
            Self::RequestIdNotUuid7 { .. } => (InvalidCallCode::TextFormMalformed, CallField::Run),
        }
    }
}

/// The arguments of a signal that the client boundary checks: each fact that
/// neither the receiver nor the database decides.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SignalArguments<'a> {
    pub name: &'a str,
    pub match_key: &'a SignalMatchKey,
    pub dedup: &'a SignalDedup,
    pub request_id: Uuid,
}

impl SignalArguments<'_> {
    /// Checks the arguments. Pure.
    pub(crate) fn check(&self) -> Result<(), SignalValidationError> {
        validate_signal_name(self.name)?;
        if !is_client_uuid7(self.request_id) {
            return Err(SignalValidationError::RequestIdNotUuid7 {
                request_id: self.request_id,
            });
        }
        if let SignalMatchKey::Key(text) = self.match_key {
            validate_match_key(text)?;
        }
        match self.dedup {
            SignalDedup::ByRequestId => Ok(()),
            SignalDedup::ByKey(key) => validate_text_bound(key.len(), DEDUP_KEY_PLAIN_MAXIMUM)
                .map_err(|bytes| SignalValidationError::DedupKeyLength { bytes }),
        }
    }
}

/// Validates one signal request and computes its digests. Pure.
pub fn prepare_signal(
    request: SignalSendRequest,
    sender: SignalSender,
) -> Result<PreparedSignal, SignalValidationError> {
    SignalArguments {
        name: &request.signal_name,
        match_key: &request.match_key,
        dedup: &request.dedup,
        request_id: request.request_id,
    }
    .check()?;
    let match_key = prepare_match_key(request.match_key)?;
    let dedup_digest = match &request.dedup {
        SignalDedup::ByRequestId => request_id_digest(request.request_id),
        SignalDedup::ByKey(key) => dedup_key_digest(key),
    };
    Ok(PreparedSignal {
        target: request.target,
        target_knowledge: SignalTargetKnowledge::Located,
        expected: request.expected,
        name: SignalNameKind::Declared(request.signal_name),
        payload_digest: signal_payload_digest(&request.payload),
        payload_plain: request.payload,
        match_key,
        dedup_digest,
        request_id: request.request_id,
        sender,
    })
}

/// A signal that a caller's transaction held, as the relay reads it back
/// after it decoded the values from the call's synthetic codec root: the
/// plain payload, the match key with its digest, and the dedup digest that
/// the call made (the dedup key text is never stored).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldSignalParts {
    pub target: WorkflowRunLocation,
    pub target_knowledge: SignalTargetKnowledge,
    pub expected: ExpectedWorkflowRun,
    pub signal_name: String,
    pub payload_plain: Vec<u8>,
    pub match_key: PreparedMatchKey,
    pub dedup_digest: Uuid,
    /// The call id of the held call: the request id of the signal.
    pub request_id: Uuid,
}

impl PreparedSignal {
    /// The signal of a held call, sent by `sender`. The payload digest is made
    /// again from the plain payload. Pure.
    pub(crate) fn from_held(parts: HeldSignalParts, held_sender: SignalSender) -> Self {
        Self {
            target: parts.target,
            target_knowledge: parts.target_knowledge,
            expected: parts.expected,
            name: SignalNameKind::Declared(parts.signal_name),
            payload_digest: signal_payload_digest(&parts.payload_plain),
            payload_plain: parts.payload_plain,
            match_key: parts.match_key,
            dedup_digest: parts.dedup_digest,
            request_id: parts.request_id,
            sender: held_sender,
        }
    }

    /// Who sent the signal, as a held-call origin. Pure.
    pub(crate) const fn held_origin(&self) -> crate::broker::outbox::HeldCallOrigin {
        match self.sender {
            SignalSender::DurableRun {
                workflow_run_id,
                step_seq,
            } => crate::broker::outbox::HeldCallOrigin::DurableRun {
                workflow_run_id,
                step_seq,
            },
            SignalSender::Caller | SignalSender::TaskRun { .. } => {
                crate::broker::outbox::HeldCallOrigin::Caller
            }
        }
    }
}

/// Checks a signal name: 1 to [`SIGNAL_NAME_MAXIMUM`] bytes, not the reserved
/// end request name. Pure.
pub(crate) fn validate_signal_name(name: &str) -> Result<(), SignalValidationError> {
    validate_text_bound(name.len(), SIGNAL_NAME_MAXIMUM)
        .map_err(|bytes| SignalValidationError::SignalNameLength { bytes })?;
    if name == RESERVED_END_REQUEST_SIGNAL {
        return Err(SignalValidationError::SignalNameReserved);
    }
    Ok(())
}

/// Validates and digests a match key. Pure.
pub(crate) fn prepare_match_key(
    match_key: SignalMatchKey,
) -> Result<PreparedMatchKey, SignalValidationError> {
    match match_key {
        SignalMatchKey::NoKey => Ok(PreparedMatchKey::NoKey),
        SignalMatchKey::Key(text) => {
            validate_match_key(&text)?;
            let digest = signal_match_key_digest(&text);
            Ok(PreparedMatchKey::Key { text, digest })
        }
    }
}

/// Checks the length of the text of a match key. Pure.
fn validate_match_key(text: &str) -> Result<(), SignalValidationError> {
    validate_text_bound(text.len(), MATCH_KEY_PLAIN_MAXIMUM)
        .map_err(|bytes| SignalValidationError::MatchKeyLength { bytes })
}

/// `Ok` when `bytes` is in `1..=maximum`, else the length.
fn validate_text_bound(bytes: usize, maximum: usize) -> Result<(), usize> {
    if (1..=maximum).contains(&bytes) {
        Ok(())
    } else {
        Err(bytes)
    }
}

// ---------------------------------------------------------------------------
// Answers and refusals
// ---------------------------------------------------------------------------

/// The first answer of an accepted signal (`horsies_workflow_run_signals.accept_answer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SignalDelivery {
    /// The matching gave the signal an open wait.
    Delivered,
    /// No open wait took it: it waits in the run's buffer.
    Buffered,
}

impl SignalDelivery {
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Delivered => 1,
            Self::Buffered => 2,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Delivered),
            2 => Some(Self::Buffered),
            _ => None,
        }
    }
}

/// The answer of a signal send.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SignalSendAnswer {
    /// This send wrote the signal. `buffered`: the signals of this name that
    /// the matching leaves without a wait after this one, this one counted.
    Accepted {
        signal_seq: i64,
        delivery: SignalDelivery,
        buffered: u32,
        /// The signal as a reply wait names it.
        sent: SentSignalRef,
    },
    /// A repeat of this request found its own row: the first answer, including
    /// the stored buffered count when the first answer was buffered.
    AlreadyApplied {
        signal_seq: i64,
        delivery: SignalDelivery,
        buffered: Option<u32>,
        sent: SentSignalRef,
    },
    /// Another request with this dedup key, name, match key and payload was accepted first.
    Duplicate {
        signal_seq: i64,
        sent: SentSignalRef,
    },
}

impl SignalSendAnswer {
    /// The signal as a reply wait names it: the receiving run with its
    /// retention class, and the identity of the signal in it.
    pub const fn sent(&self) -> SentSignalRef {
        match self {
            Self::Accepted { sent, .. }
            | Self::AlreadyApplied { sent, .. }
            | Self::Duplicate { sent, .. } => *sent,
        }
    }
}

/// A signal send that the run refuses; nothing is written.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SignalRefusal {
    /// The run is ending: no wait can take a new signal.
    RunEnding,
    /// The run ended with `end` at `ended_at`.
    RunEnded {
        end: RunEndKind,
        ended_at: DateTime<Utc>,
    },
    /// The run is a run of another workflow than the caller's ref names; `found` is the
    /// workflow that the run has.
    RunOfAnotherDefinition { found: RegisteredName },
    /// The version of the run declares no signal of this name, and the version
    /// that a pending move names declares none.
    NotDeclared,
    /// The signals of this name that the matching leaves without a wait would pass the buffer limit.
    BufferFull { buffer_limit: u32 },
    /// Another request with this dedup key and another name, match key or payload was accepted first.
    DedupKeyConflict { first_sent_at: DateTime<Utc> },
    /// The stored payload passes the registered stored value limit.
    PayloadOverLimit {
        stored_bytes: usize,
        limit_bytes: usize,
    },
}

/// Why a signal send did not answer.
#[derive(Debug, thiserror::Error)]
pub enum SignalSendError {
    #[error("signal refused: {0:?}")]
    Refused(SignalRefusal),
    #[error("signal target is absent: {0:?}")]
    Absent(WorkflowAbsenceReason),
    #[error("signal payload or match key could not be encoded: {0}")]
    NotEncodable(ValueCodecError),
    #[error("cluster settings are not registered in horsies_cluster_settings")]
    ClusterSettingsNotRegistered,
    #[error("commit reply for `{statement}` was lost; repeat with the same request id: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<crate::broker::core_rows::RowDecodeError> for SignalSendError {
    fn from(error: crate::broker::core_rows::RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(error))
    }
}

impl From<StatementFailure> for SignalSendError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::from(failure))
    }
}

impl From<ContractBreach> for SignalSendError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(BrokerError::from(breach))
    }
}

/// Classifies one dedup row found for a user signal. Pure.
pub(crate) fn classify_found_signal(
    prepared: &PreparedSignal,
    stored: &StoredSignalRequest,
    signal_name_id: Option<i32>,
) -> Result<SignalSendAnswer, SignalRefusal> {
    classify_found_signal_at(prepared, prepared.target, stored, signal_name_id)
}

/// Classifies a found dedup row against `prepared` addressed to `location`
/// without cloning `prepared` to overwrite `prepared.target`.
pub(crate) fn classify_found_signal_at(
    prepared: &PreparedSignal,
    location: WorkflowRunLocation,
    stored: &StoredSignalRequest,
    signal_name_id: Option<i32>,
) -> Result<SignalSendAnswer, SignalRefusal> {
    if stored.request_id == prepared.request_id {
        return Ok(SignalSendAnswer::AlreadyApplied {
            signal_seq: stored.signal_seq,
            delivery: stored.delivery,
            buffered: stored.buffered,
            sent: prepared.sent_ref_at(location),
        });
    }
    let same_request_shape = Some(stored.signal_name_id) == signal_name_id
        && stored.match_key_digest == prepared.match_key.digest()
        && stored.payload_digest == prepared.payload_digest;
    if same_request_shape {
        Ok(SignalSendAnswer::Duplicate {
            signal_seq: stored.signal_seq,
            sent: prepared.sent_ref_at(location),
        })
    } else {
        Err(SignalRefusal::DedupKeyConflict {
            first_sent_at: stored.arrived_at,
        })
    }
}

// ---------------------------------------------------------------------------
// The caller's send
// ---------------------------------------------------------------------------

/// Sends one prepared signal in one synchronous transaction.
///
/// Locks: the target run's lock X, then its rows. Writes on acceptance: the
/// signal row and its feed event, the inbox item, the wake. A refusal, a
/// duplicate and a repeat write nothing (their answer waits for replication).
pub async fn send_signal(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
) -> Result<SignalSendAnswer, SignalSendError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, target_run::lock_statement(), deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    lock_run_exclusive_in(&mut tx, log, prepared.target.workflow_run_id, deadline).await?;
    let outcome = apply_signal_locked_in_tx(&mut tx, log, codec, prepared, deadline).await?;
    let answer = match outcome {
        SignalApplyOutcome::Written(written) => {
            commit_signal_tx(tx, deadline).await?;
            poke_notices(notice_pump);
            return Ok(SignalSendAnswer::Accepted {
                signal_seq: written.signal_seq,
                delivery: written.delivery,
                buffered: written.buffered,
                sent: prepared.sent_ref(),
            });
        }
        SignalApplyOutcome::DedupRowFound {
            stored,
            signal_name_id,
        } => classify_found_signal(prepared, &stored, signal_name_id),
        SignalApplyOutcome::Refused(refusal) => Err(refusal),
        SignalApplyOutcome::Absent(reason) => {
            roll_back(tx, deadline).await?;
            return Err(SignalSendError::Absent(reason));
        }
    };
    roll_back(tx, deadline).await?;
    apply::wait_for_replication(&mut conn, log, deadline).await?;
    answer.map_err(SignalSendError::Refused)
}

/// Commits a signal transaction; a lost commit reply is [`SignalSendError::OutcomeUnknown`].
pub(crate) async fn commit_signal_tx(
    tx: crate::db::Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), SignalSendError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(SignalSendError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(SignalSendError::from(failure)),
        },
    }
}

pub(crate) fn poke_notices(notice_pump: Option<&Arc<OpenPools>>) {
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
}
