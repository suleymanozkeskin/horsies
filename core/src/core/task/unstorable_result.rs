//! Why the result of a body, or the end of an attempt, cannot be stored: the
//! code and message for each distinct cause (`RETURN_TEXT_NOT_JSON`,
//! `RESULT_REFUSED_BY_VALUE_CODEC`, `RESULT_REFUSED_BY_DATABASE`).

use crate::catalog::BuiltInCode;

/// Who refused a result, or the end of an attempt, that no row can hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StorageRefusedBy {
    /// The text that the client gave is not valid JSON.
    JsonCheck,
    /// The value codec of the app raised or answered a refusal.
    ValueCodec,
    /// The database refused a part of the end, for example a check of its table.
    Database,
}

impl StorageRefusedBy {
    /// The built-in code for this cause. Pure.
    pub(crate) const fn code(self) -> BuiltInCode {
        match self {
            Self::JsonCheck => BuiltInCode::ReturnTextNotJson,
            Self::ValueCodec => BuiltInCode::ResultRefusedByValueCodec,
            Self::Database => BuiltInCode::ResultRefusedByDatabase,
        }
    }

    /// The message of the end: who refused, then `cause`. Pure.
    pub(crate) fn message(self, cause: impl std::fmt::Display) -> String {
        let refusal = match self {
            Self::JsonCheck => "the result is not stored: it is not valid JSON",
            Self::ValueCodec => "the result is not stored: the value codec refused it",
            Self::Database => "the end of the attempt is not stored: the database refused it",
        };
        format!("{refusal}: {cause}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_cause_has_its_own_code_and_message() {
        for (refused_by, expected_code, expected_message) in [
            (
                StorageRefusedBy::JsonCheck,
                BuiltInCode::ReturnTextNotJson,
                "the result is not stored: it is not valid JSON: c",
            ),
            (
                StorageRefusedBy::ValueCodec,
                BuiltInCode::ResultRefusedByValueCodec,
                "the result is not stored: the value codec refused it: c",
            ),
            (
                StorageRefusedBy::Database,
                BuiltInCode::ResultRefusedByDatabase,
                "the end of the attempt is not stored: the database refused it: c",
            ),
        ] {
            assert_eq!(refused_by.code(), expected_code);
            assert_eq!(refused_by.message("c"), expected_message);
        }
    }
}
