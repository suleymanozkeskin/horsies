//! The facts that a call carries to its refusal: who calls, in which copy,
//! how a lost reply is repaired, and what a statement may have written.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, OnceLock};

use uuid::Uuid;

use crate::catalog::RetryCondition;
use crate::core::call_name::CallName;
use crate::core::id_texts::{CheckedTextForm, TextFormKind};
use crate::core::keys::PreparedOnceKey;
use crate::core::lifecycle::AttemptFence;
use crate::core::logged_step::LoggedStep;
use crate::core::task::OutputLimit;
use crate::core::value_codec::CodecRoot;
use crate::core::wake_up_fence::WakeUpFence;
use crate::refusal::ids::{BoundedRunIds, TaskRunId, WorkflowRunId};

/// The fence of an inline step of a workflow wake-up: the fence of the wake-up
/// that runs the step and the two runs that the step names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InlineStepFence {
    /// The wake-up that runs the inline step.
    pub wake_up: WakeUpFence,
    /// The workflow run of the wake-up.
    pub workflow_run: WorkflowRunId,
    /// The task run of the step.
    pub step_task_run: TaskRunId,
}

/// A queued attempt: the fence of its claim, the codec root of its run
/// tree ([`crate::core::value_codec::value_tree_root`]), the output limit of its
/// task, and the step that the log records of its calls name. The attempt carries
/// them, so a publish or an output chunk reads no statement for them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedAttempt {
    pub fence: AttemptFence,
    pub tree_root: CodecRoot,
    pub output_limit: OutputLimit,
    pub step: LoggedStep,
}

impl QueuedAttempt {
    /// The attempt of a run that is its own tree root: a task that a send
    /// started with no workflow and no rerun chain, and that declares no output limit.
    pub fn of_own_root(fence: AttemptFence) -> Self {
        Self {
            fence,
            tree_root: CodecRoot::task_run(fence.task_run_id),
            output_limit: OutputLimit::OF_NO_DECLARATION,
            step: LoggedStep::NotAStep,
        }
    }
}

/// Who makes a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallOrigin {
    /// The app: no run is the caller.
    App,
    /// The body of a queued attempt, fenced by its claim.
    Attempt(QueuedAttempt),
    /// An inline step of a wake-up, fenced by the wake-up.
    InlineStep(InlineStepFence),
}

impl CallOrigin {
    /// The task run that makes a call from this origin: the run of the
    /// attempt, or the task run of the inline step. The app is no run.
    pub fn creating_run(&self) -> Option<Uuid> {
        match self {
            Self::App => None,
            Self::Attempt(attempt) => Some(attempt.fence.task_run_id),
            Self::InlineStep(fence) => Some(fence.step_task_run.uuid()),
        }
    }
}

/// Which copy of a call runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallCopy {
    /// The first copy: the clock skew check of a new run id applies.
    First,
    /// A repeat of a lost call: its ids exist already, so the clock skew check
    /// does not apply.
    Repeat,
}

/// The facts of one run of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallMode {
    pub origin: CallOrigin,
    pub copy: CallCopy,
}

impl CallMode {
    /// The first copy of a call of the app.
    pub const FIRST_FROM_APP: CallMode = CallMode {
        origin: CallOrigin::App,
        copy: CallCopy::First,
    };
}

/// What a statement of a call may write: it decides what a lost reply means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementAccess {
    /// The statement writes nothing: a lost reply repeats safely.
    ReadOnly,
    /// The statement may write: a lost reply may hide a commit.
    Writes,
    /// The statement runs on the caller's transaction: nothing commits before
    /// the caller commits, so it reads as a read.
    CallerTransaction,
}

/// The text of a lost call: the text form that repairs it, at most the bound
/// of its text form kind. Few calls are lost, so a text that is made for each call
/// is written at its first read. A clone shares the text.
#[derive(Debug, Clone)]
pub struct LostCallText(Arc<TextOfLostCall>);

#[derive(Debug)]
enum TextOfLostCall {
    Written(String),
    WrittenAtTheFirstRead {
        checked: CheckedTextForm,
        text: OnceLock<String>,
    },
}

/// Two texts are equal when their letters are: the comparison writes them.
impl PartialEq for LostCallText {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.as_str() == other.as_str()
    }
}

impl Eq for LostCallText {}

/// Why a text is not a lost call text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a lost call text has at most {maximum} bytes; the text has {given}")]
pub struct LostCallTextRefused {
    pub given: usize,
    pub maximum: usize,
}

impl LostCallText {
    /// The lost call text `text`.
    ///
    /// Errors: [`LostCallTextRefused`] for a text above the bound of the
    /// `OutcomeUnknown` text form.
    pub fn new(text: String) -> Result<Self, LostCallTextRefused> {
        let maximum = TextFormKind::OutcomeUnknown.max_bytes();
        match text.len() > maximum {
            true => Err(LostCallTextRefused {
                given: text.len(),
                maximum,
            }),
            false => Ok(Self(Arc::new(TextOfLostCall::Written(text)))),
        }
    }

    /// The lost call text of `checked`, written at the first read.
    ///
    /// Panics for a text of another kind than `OutcomeUnknown`: its bound is not the
    /// one of a lost call.
    pub(crate) fn of_checked(checked: CheckedTextForm) -> Self {
        assert_eq!(checked.kind(), TextFormKind::OutcomeUnknown);
        Self(Arc::new(TextOfLostCall::WrittenAtTheFirstRead {
            checked,
            text: OnceLock::new(),
        }))
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        match self.0.as_ref() {
            TextOfLostCall::Written(text) => text,
            TextOfLostCall::WrittenAtTheFirstRead { checked, text } => {
                text.get_or_init(|| checked.to_text())
            }
        }
    }

    /// Whether the letters of the text exist.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn is_written(&self) -> bool {
        match self.0.as_ref() {
            TextOfLostCall::Written(_) => true,
            TextOfLostCall::WrittenAtTheFirstRead { text, .. } => text.get().is_some(),
        }
    }
}

/// What makes a second try of a lost call safe: its key, or only a repeat with
/// the ids of the first call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LostCallKeying {
    /// Every effect of the call is stopped by a key: the same call again
    /// finds the first copy.
    Keyed,
    /// An effect of the call has no key: only a repeat with the ids of the
    /// first call is safe.
    Unkeyed,
}

impl LostCallKeying {
    /// The retry condition of an `OutcomeUnknown` of a call with this keying.
    /// Pure.
    pub const fn retry(self) -> RetryCondition {
        match self {
            Self::Keyed => RetryCondition::SameCallAgain,
            Self::Unkeyed => RetryCondition::OnlyAsRepeat,
        }
    }

    /// The keying of a call whose items have the keys `keys`: keyed when every
    /// item has a key, unkeyed when any item has none (and for no item). Pure.
    pub fn of_once_keys<'a>(keys: impl IntoIterator<Item = &'a Option<PreparedOnceKey>>) -> Self {
        let mut any = false;
        for key in keys {
            any = true;
            if key.is_none() {
                return Self::Unkeyed;
            }
        }
        match any {
            true => Self::Keyed,
            false => Self::Unkeyed,
        }
    }

    /// The wire text of the keying.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Keyed => "KEYED",
            Self::Unkeyed => "UNKEYED",
        }
    }

    /// The keying of the wire text `text`; `None` for any other text. Pure.
    pub fn from_wire_text(text: &str) -> Option<Self> {
        match text {
            "KEYED" => Some(Self::Keyed),
            "UNKEYED" => Some(Self::Unkeyed),
            _ => None,
        }
    }
}

/// What a lost call keeps for its repair: the call, the runs it may have
/// created, its text form, and what makes a second try of it safe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostCallRecord {
    call: CallName,
    new_runs: BoundedRunIds,
    text: LostCallText,
    keying: LostCallKeying,
}

impl LostCallRecord {
    /// The record of the lost call `call`.
    pub fn new(
        call: CallName,
        new_runs: BoundedRunIds,
        text: LostCallText,
        keying: LostCallKeying,
    ) -> Self {
        Self {
            call,
            new_runs,
            text,
            keying,
        }
    }

    /// What makes a second try of the lost call safe.
    pub const fn keying(&self) -> LostCallKeying {
        self.keying
    }

    /// The call that was lost.
    pub fn call(&self) -> CallName {
        self.call
    }

    /// The runs that the lost call may have created (none for a command or a
    /// signal).
    pub fn new_runs(&self) -> &BoundedRunIds {
        &self.new_runs
    }

    /// The text form of the lost call.
    pub fn text(&self) -> &LostCallText {
        &self.text
    }
}

/// How the lost reply of an operation is repaired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LostReplyRepair {
    /// The operation writes nothing. A lost reply is
    /// `TransientError(DATABASE_CONNECTION_LOST)`.
    ReadOnly,
    /// The operation sets a value: the same call again repairs it.
    CallAgain,
    /// The operation names its target and acts on the state that it finds (a
    /// command, a schedule create, a fire of one fire time): the same call again
    /// finds what the first one wrote, or writes it now. No record repeats it.
    ReadsTheState,
    /// The operation creates a run or sends a signal: `app.repeat` repairs it
    /// with this record.
    Repeat(LostCallRecord),
}

/// What a conversion knows of the call that failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallSite {
    pub call: CallName,
    pub access: StatementAccess,
    pub lost_reply: LostReplyRepair,
}
