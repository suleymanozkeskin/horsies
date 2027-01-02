//! Paginated task run listing request, keyset cursor opaque text form (`pc_...`),
//! and page response types.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::detail::RunQueue;
use perennial_core_model::catalog::{InvalidCallCode, RunEndKind, TaskRunStateCode};
use perennial_core_model::core::defaults::PAGE_MAXIMUM;
use perennial_core_model::core::id_texts::{
    BinaryReader, PageCursorText, TextFormError, TextFormKind,
};
use perennial_core_model::core::task::TaskRunOrigin;

const TASK_LIST_CURSOR_VERSION: u8 = 1;
const TASK_LIST_CURSOR_LIST_TAG: u8 = 1;

/// Validation error for a [`TaskListPageRequest`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PageRequestError {
    #[error("page size {size} is outside 1..={PAGE_MAXIMUM}")]
    SizeOutOfRange { size: usize },
    #[error("invalid page cursor: {0}")]
    InvalidCursor(#[from] TextFormError),
    #[error("page cursor belongs to another list")]
    CursorOfAnotherList,
}

impl PageRequestError {
    pub const fn invalid_call_code(&self) -> InvalidCallCode {
        match self {
            Self::SizeOutOfRange { .. } => InvalidCallCode::CountOutOfRange,
            Self::InvalidCursor(err) => err.invalid_call_code(),
            Self::CursorOfAnotherList => InvalidCallCode::CursorOfAnotherList,
        }
    }
}

/// Keyset pagination cursor for task run listings, encoded as `pc_...` via
/// [`PageCursorText`].
///
/// Ordered descending by `(task_run_id DESC, retention_class_id DESC)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskListCursor {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
}

impl TaskListCursor {
    /// Encodes this cursor into its canonical `pc_...` opaque text form.
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut payload = Vec::with_capacity(20);
        payload.push(TASK_LIST_CURSOR_VERSION);
        payload.push(TASK_LIST_CURSOR_LIST_TAG);
        payload.extend_from_slice(self.task_run_id.as_bytes());
        payload.extend_from_slice(&self.retention_class_id.to_be_bytes());
        PageCursorText(payload).to_text()
    }

    /// Parses a `pc_...` opaque text form back into a [`TaskListCursor`].
    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::PageCursor,
                reason: "task list cursor version must be >= 1",
            }
            .into());
        }
        if version > TASK_LIST_CURSOR_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::PageCursor,
                version,
            }
            .into());
        }
        let list_tag = reader.read_u8()?;
        if list_tag != TASK_LIST_CURSOR_LIST_TAG {
            return Err(PageRequestError::CursorOfAnotherList);
        }
        let task_run_id = reader.read_uuid()?;
        let retention_class_id = reader.read_i16()?;
        reader.finish()?;
        Ok(Self {
            task_run_id,
            retention_class_id,
        })
    }
}

/// Request for one page of task runs (`size` in `1..=PAGE_MAXIMUM`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskListPageRequest {
    pub size: usize,
    pub after: Option<TaskListCursor>,
    pub task_name: Option<String>,
    pub retention_class_id: Option<i16>,
    pub origin: Option<TaskRunOrigin>,
    pub live_only: bool,
}

impl TaskListPageRequest {
    /// Builds a validated first-page request.
    pub fn first(size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            size,
            after: None,
            task_name: None,
            retention_class_id: None,
            origin: None,
            live_only: false,
        })
    }

    /// Builds a validated next-page request from a [`TaskListCursor`].
    pub fn after(cursor: TaskListCursor, size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            size,
            after: Some(cursor),
            task_name: None,
            retention_class_id: None,
            origin: None,
            live_only: false,
        })
    }

    pub fn validate(&self) -> Result<(), PageRequestError> {
        validate_page_size(self.size)
    }

    pub fn with_task_name(mut self, name: impl Into<String>) -> Self {
        self.task_name = Some(name.into());
        self
    }

    pub fn with_retention_class(mut self, retention_class_id: i16) -> Self {
        self.retention_class_id = Some(retention_class_id);
        self
    }

    pub fn with_origin(mut self, origin: TaskRunOrigin) -> Self {
        self.origin = Some(origin);
        self
    }

    pub fn with_live_only(mut self, live_only: bool) -> Self {
        self.live_only = live_only;
        self
    }
}

/// Validates that `size` is within `1..=PAGE_MAXIMUM` (`1..=1,000`).
pub const fn validate_page_size(size: usize) -> Result<(), PageRequestError> {
    if size == 0 || size > PAGE_MAXIMUM {
        return Err(PageRequestError::SizeOutOfRange { size });
    }
    Ok(())
}

/// Compact summary row returned by paginated task run listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskListEntry {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub task_name_id: i32,
    pub task_name: String,
    pub queue: RunQueue,
    /// The current attempt, or the attempt that ended the run. `None`: the run
    /// ended on a path that is no attempt, such as its cancel or its deadline.
    pub attempt: Option<i16>,
    /// The worker, the claim and the begin of that attempt, once it has them.
    pub worker_id: Option<i32>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub began_at: Option<DateTime<Utc>>,
    /// The error code of a run that ended and did not complete.
    pub error_code: Option<String>,
    pub origin: TaskRunOrigin,
    pub priority: i16,
    pub max_attempts: i16,
    pub sent_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub state_code: TaskRunStateCode,
    pub end_outcome: Option<RunEndKind>,
    pub ended_at: Option<DateTime<Utc>>,
    pub rerun_of_task_run_id: Option<Uuid>,
    pub rerun_root_task_run_id: Option<Uuid>,
}

/// One page of task run summary entries with optional keyset continuation cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskListPage {
    pub entries: Vec<TaskListEntry>,
    pub next_cursor: Option<TaskListCursor>,
    pub has_more: bool,
}
