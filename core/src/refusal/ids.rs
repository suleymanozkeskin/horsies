//! The identifiers that a refusal names: a run, a list of runs, the index of
//! a batch item and the text of an idempotency key.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::catalog::InvalidCallCode;
use crate::core::defaults::BATCH_ITEM_MAXIMUM;
use crate::core::history::identity::keys::IDEMPOTENCY_KEY_MAX_BYTES;
use crate::refusal::TextHasNul;

/// The id of a task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TaskRunId(Uuid);

impl TaskRunId {
    /// The task run with this id. Any UUID names a task run: whether the run
    /// exists is a fact of the database.
    pub const fn new(id: Uuid) -> Self {
        Self(id)
    }

    /// The UUID of the run.
    pub const fn uuid(self) -> Uuid {
        self.0
    }
}

/// The id of a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorkflowRunId(Uuid);

impl WorkflowRunId {
    /// The workflow run with this id. Any UUID names a workflow run: whether
    /// the run exists is a fact of the database.
    pub const fn new(id: Uuid) -> Self {
        Self(id)
    }

    /// The UUID of the run.
    pub const fn uuid(self) -> Uuid {
        self.0
    }
}

/// The id of a run of either kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RunId {
    Task(TaskRunId),
    Workflow(WorkflowRunId),
}

impl RunId {
    /// The UUID of the run, whatever its kind.
    pub const fn uuid(self) -> Uuid {
        match self {
            Self::Task(id) => id.uuid(),
            Self::Workflow(id) => id.uuid(),
        }
    }
}

/// Why a list of run ids is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RunIdListRefused {
    /// The list holds more ids than a batch holds.
    #[error("a list of run ids holds at most {BATCH_ITEM_MAXIMUM} ids; the list holds {given}")]
    AboveMaximum { given: usize },
    /// A list that must name at least one run is empty.
    #[error("this list of run ids names at least one run; the list is empty")]
    Empty,
}

/// A list of 0 to [`BATCH_ITEM_MAXIMUM`] run ids: the runs that a lost call
/// may have created (none for a command or a signal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedRunIds(Vec<RunId>);

impl BoundedRunIds {
    /// The list of `ids`.
    ///
    /// Errors: [`RunIdListRefused::AboveMaximum`] when `ids` holds more than
    /// [`BATCH_ITEM_MAXIMUM`] ids.
    pub fn new(ids: Vec<RunId>) -> Result<Self, RunIdListRefused> {
        match ids.len() > BATCH_ITEM_MAXIMUM {
            true => Err(RunIdListRefused::AboveMaximum { given: ids.len() }),
            false => Ok(Self(ids)),
        }
    }

    /// The ids, in the order of the call.
    pub fn ids(&self) -> &[RunId] {
        &self.0
    }
}

/// A list of 1 to [`BATCH_ITEM_MAXIMUM`] run ids: the runs that a reconcile
/// reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NonEmptyRunIds(Vec<RunId>);

impl NonEmptyRunIds {
    /// The list of `ids`.
    ///
    /// Errors: [`RunIdListRefused::Empty`] for no id;
    /// [`RunIdListRefused::AboveMaximum`] for more than [`BATCH_ITEM_MAXIMUM`].
    pub fn new(ids: Vec<RunId>) -> Result<Self, RunIdListRefused> {
        match ids.len() {
            0 => Err(RunIdListRefused::Empty),
            given if given > BATCH_ITEM_MAXIMUM => Err(RunIdListRefused::AboveMaximum { given }),
            _ => Ok(Self(ids)),
        }
    }

    /// The ids, in the order of the call.
    pub fn ids(&self) -> &[RunId] {
        &self.0
    }
}

/// The runs that a reconcile after a lost record reads: the runs the lost
/// call named, or none when the call names no run (a queue, limit, schedule
/// or worker command).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunsToReconcile {
    /// The call named these runs.
    Runs(NonEmptyRunIds),
    /// The call names no run: the reconcile reads the state of its subject.
    NoRunExists,
}

impl RunsToReconcile {
    /// The ids, in the order of the call; empty for [`Self::NoRunExists`].
    pub fn ids(&self) -> &[RunId] {
        match self {
            Self::Runs(runs) => runs.ids(),
            Self::NoRunExists => &[],
        }
    }
}

/// The 0-based index of an item of a batch: below [`BATCH_ITEM_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BatchIndex(u16);

/// An item index that no batch has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a batch has at most {BATCH_ITEM_MAXIMUM} items, so no item has the index {given}")]
pub struct BatchIndexRefused {
    pub given: usize,
}

impl BatchIndex {
    /// The index `index`.
    ///
    /// Errors: [`BatchIndexRefused`] for an index of `BATCH_ITEM_MAXIMUM` or
    /// more.
    pub fn new(index: usize) -> Result<Self, BatchIndexRefused> {
        match u16::try_from(index) {
            Ok(small) if usize::from(small) < BATCH_ITEM_MAXIMUM => Ok(Self(small)),
            Ok(_) | Err(_) => Err(BatchIndexRefused { given: index }),
        }
    }

    /// The index as a number.
    pub const fn get(self) -> u16 {
        self.0
    }
}

/// Why a text is not an idempotency key text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum KeyTextRefused {
    /// The text is empty.
    #[error("an idempotency key is at least 1 byte")]
    Empty,
    /// The text is longer than a key.
    #[error(
        "an idempotency key is at most {IDEMPOTENCY_KEY_MAX_BYTES} bytes; the text has {given}"
    )]
    AboveMaximum { given: usize },
    /// The text has a NUL character.
    #[error(transparent)]
    HasNul(TextHasNul),
}

impl KeyTextRefused {
    /// The `InvalidCall` code of the refusal: `TEXT_SIZE_OUT_OF_RANGE` for
    /// the length, `TEXT_HAS_NUL` for a NUL character. Pure.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::Empty | Self::AboveMaximum { .. } => InvalidCallCode::TextSizeOutOfRange,
            Self::HasNul(refused) => refused.invalid_call(),
        }
    }
}

/// The text of an idempotency key: 1 to [`IDEMPOTENCY_KEY_MAX_BYTES`] bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KeyText(String);

impl KeyText {
    /// The key text `text`.
    ///
    /// Errors: [`KeyTextRefused`] for an empty text, a text above the key
    /// bound, or a text with a NUL character.
    pub fn new(text: String) -> Result<Self, KeyTextRefused> {
        match text.len() {
            0 => Err(KeyTextRefused::Empty),
            given if given > IDEMPOTENCY_KEY_MAX_BYTES => {
                Err(KeyTextRefused::AboveMaximum { given })
            }
            _ => match TextHasNul::check(&text) {
                Ok(()) => Ok(Self(text)),
                Err(refused) => Err(KeyTextRefused::HasNul(refused)),
            },
        }
    }

    /// The text of the key.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
