//! Pages of the lists that a run holds in order: its steps and its events.
//!
//! A cursor names the position of the last item of a page. Its payload is a
//! version byte, the list tag and the position. The list tag keeps a cursor of
//! one list from reading another list.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::answers::Page;
use crate::operations::reads::context::invalid_call;
use crate::operations::wire::families::reads::PageSize;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::{
    BinaryReader, PageCursorText, TextFormError, TextFormKind,
};
use perennial_core_model::refusal::{CallField, Failure};
use perennial_core_store::broker::workflow_history::{HistoryPosition, HistorySource};

/// The version of the payload of a cursor of these lists.
const CURSOR_VERSION: u8 = 1;

/// The list that a cursor belongs to. The tags continue the tags of the lists
/// of runs, schedule fires and quarantines (1 to 5, and 30).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListKind {
    Steps,
}

impl ListKind {
    const fn tag(self) -> u8 {
        match self {
            Self::Steps => 6,
        }
    }
}

/// The tag of the cursor of the history list.
const HISTORY_CURSOR_TAG: u8 = 7;

/// The page that a call asks for: 1 to `PAGE_MAXIMUM` items, after a cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageAsked {
    pub size: PageSize,
    pub after: Option<PageCursorText>,
}

/// The cursor that names `position` in the list `kind`.
pub(crate) fn cursor_at(kind: ListKind, position: i64) -> PageCursorText {
    let mut payload = Vec::with_capacity(10);
    payload.push(CURSOR_VERSION);
    payload.push(kind.tag());
    payload.extend_from_slice(&position.to_be_bytes());
    PageCursorText(payload)
}

/// The position that `cursor` names in the list `kind`.
///
/// Errors: `InvalidCall` for the argument `after`: a payload that does not
/// read, one from a newer format, or a cursor of another list.
pub(super) fn position_of(kind: ListKind, cursor: &PageCursorText) -> Result<i64, Failure> {
    let unread = |error: TextFormError| {
        invalid_call(
            error.invalid_call_code(),
            CallField::After,
            &error.to_string(),
        )
    };
    let mut reader = BinaryReader::new(&cursor.0, TextFormKind::PageCursor);
    let version = reader.read_u8().map_err(unread)?;
    if version == 0 {
        return Err(unread(TextFormError::Malformed {
            expected: TextFormKind::PageCursor,
            reason: "list cursor version must be >= 1",
        }));
    }
    if version > CURSOR_VERSION {
        return Err(unread(TextFormError::NewerFormat {
            expected: TextFormKind::PageCursor,
            version,
        }));
    }
    if reader.read_u8().map_err(unread)? != kind.tag() {
        return Err(invalid_call(
            InvalidCallCode::CursorOfAnotherList,
            CallField::After,
            "the page cursor belongs to another list",
        ));
    }
    let position = reader.read_i64().map_err(unread)?;
    reader.finish().map_err(unread)?;
    Ok(position)
}

/// The cursor that names `position` in the history of a run.
pub(crate) fn history_cursor_at(position: HistoryPosition) -> PageCursorText {
    let mut payload = Vec::with_capacity(19);
    payload.push(CURSOR_VERSION);
    payload.push(HISTORY_CURSOR_TAG);
    payload.extend_from_slice(&position.at_micros.to_be_bytes());
    payload.push(position.source.to_code());
    payload.extend_from_slice(&position.id.to_be_bytes());
    PageCursorText(payload)
}

/// The position that `cursor` names in a history.
///
/// Errors: `InvalidCall` for the argument `after`: a payload that does not
/// read, one from a newer format, or a cursor of another list.
pub(super) fn history_position_of(cursor: &PageCursorText) -> Result<HistoryPosition, Failure> {
    let unread = |error: TextFormError| {
        invalid_call(
            error.invalid_call_code(),
            CallField::After,
            &error.to_string(),
        )
    };
    let mut reader = BinaryReader::new(&cursor.0, TextFormKind::PageCursor);
    let version = reader.read_u8().map_err(unread)?;
    if version == 0 {
        return Err(unread(TextFormError::Malformed {
            expected: TextFormKind::PageCursor,
            reason: "list cursor version must be >= 1",
        }));
    }
    if version > CURSOR_VERSION {
        return Err(unread(TextFormError::NewerFormat {
            expected: TextFormKind::PageCursor,
            version,
        }));
    }
    if reader.read_u8().map_err(unread)? != HISTORY_CURSOR_TAG {
        return Err(invalid_call(
            InvalidCallCode::CursorOfAnotherList,
            CallField::After,
            "the page cursor belongs to another list",
        ));
    }
    let at_micros = reader.read_i64().map_err(unread)?;
    let source_code = reader.read_u8().map_err(unread)?;
    let id = reader.read_i64().map_err(unread)?;
    reader.finish().map_err(unread)?;
    let source = HistorySource::from_code(source_code).ok_or_else(|| {
        unread(TextFormError::Malformed {
            expected: TextFormKind::PageCursor,
            reason: "the history cursor names no source",
        })
    })?;
    let position = HistoryPosition {
        at_micros,
        source,
        id,
    };
    match position.at() {
        Some(_) => Ok(position),
        None => Err(unread(TextFormError::Malformed {
            expected: TextFormKind::PageCursor,
            reason: "the history cursor holds a time outside the calendar",
        })),
    }
}

/// The part of a history that a page asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HistoryWindow {
    pub size: usize,
    pub after: Option<HistoryPosition>,
}

/// The window that `asked` names in a history.
///
/// Errors: `InvalidCall` for a cursor that does not read as a history
/// cursor. The size is in its bound by its type.
pub(super) fn history_window(asked: &PageAsked) -> Result<HistoryWindow, Failure> {
    let after = match &asked.after {
        Some(cursor) => Some(history_position_of(cursor)?),
        None => None,
    };
    Ok(HistoryWindow {
        size: asked.size.get(),
        after,
    })
}

/// The part of a list that a page asks for: its size, and the position that
/// the items must pass. Built by [`window_of`] only, so a size and a cursor
/// that a call gives are checked once, before any read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PageWindow {
    size: usize,
    after: Option<i64>,
}

impl PageWindow {
    /// The position that the items of the page must pass; `None` for the first page.
    pub(super) const fn after(self) -> Option<i64> {
        self.after
    }

    /// The items that a read needs for the page: its size, and one more that tells
    /// whether items remain past it.
    pub(super) const fn items_to_read(self) -> usize {
        self.size.saturating_add(1)
    }
}

/// The window that `asked` names in the list `kind`.
///
/// Errors: `InvalidCall` for a cursor that does not read as a cursor of
/// `kind`. The size is in its bound by its type.
pub(super) fn window_of(kind: ListKind, asked: &PageAsked) -> Result<PageWindow, Failure> {
    let after = match &asked.after {
        Some(cursor) => Some(position_of(kind, cursor)?),
        None => None,
    };
    Ok(PageWindow {
        size: asked.size.get(),
        after,
    })
}

/// The page of `all` (in ascending position order) that `window` names. The
/// page has a cursor when items remain past it. `all` can be the whole list, or the
/// first [`PageWindow::items_to_read`] items after the position of the window.
pub(super) fn page_within<T>(
    kind: ListKind,
    all: Vec<T>,
    position: impl Fn(&T) -> i64,
    window: PageWindow,
) -> Page<T> {
    let mut rest: Vec<T> = all
        .into_iter()
        .filter(|item| window.after.is_none_or(|after| position(item) > after))
        .collect();
    let next = match rest.len() > window.size {
        true => {
            rest.truncate(window.size);
            rest.last().map(|last| cursor_at(kind, position(last)))
        }
        false => None,
    };
    Page { items: rest, next }
}

/// The page of `all` that `asked` names: [`window_of`], then [`page_within`].
///
/// Errors: as [`window_of`].
#[cfg(any(test, feature = "test-support"))]
pub(super) fn page_of<T>(
    kind: ListKind,
    all: Vec<T>,
    position: impl Fn(&T) -> i64,
    asked: &PageAsked,
) -> Result<Page<T>, Failure> {
    let window = window_of(kind, asked)?;
    Ok(page_within(kind, all, position, window))
}
