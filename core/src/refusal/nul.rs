//! The NUL character (U+0000), which PostgreSQL stores in no text value.

use crate::catalog::InvalidCallCode;

/// A text with a NUL character. No call can store or compare it, so the types
/// of the names, the keys and the reasons refuse it before a statement holds
/// it (PostgreSQL answers SQLSTATE 22021).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the text has a NUL character (U+0000) at byte {offset}; PostgreSQL stores no such text")]
pub struct TextHasNul {
    /// The position of the first NUL character, in bytes from 0.
    pub offset: usize,
}

impl TextHasNul {
    /// The `InvalidCall` code of the refusal. Pure.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        InvalidCallCode::TextHasNul
    }

    /// Checks that `text` has no NUL character. Pure.
    ///
    /// Errors: [`TextHasNul`] with the position of the first one.
    pub fn check(text: &str) -> Result<(), TextHasNul> {
        match text.bytes().position(|byte| byte == 0) {
            Some(offset) => Err(TextHasNul { offset }),
            None => Ok(()),
        }
    }
}
