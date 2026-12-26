//! Why the result of a body cannot be stored: the message of the end `RESULT_REFUSED_BY_STORAGE`.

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
    fn each_message_names_who_refused_and_the_cause() {
        for (refused_by, expected) in [
            (
                StorageRefusedBy::JsonCheck,
                "the result is not stored: it is not valid JSON: c",
            ),
            (
                StorageRefusedBy::ValueCodec,
                "the result is not stored: the value codec refused it: c",
            ),
            (
                StorageRefusedBy::Database,
                "the end of the attempt is not stored: the database refused it: c",
            ),
        ] {
            assert_eq!(refused_by.message("c"), expected);
        }
    }
}
