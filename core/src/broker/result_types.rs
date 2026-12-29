//! The codes of the database operations of a client, and the stored result envelope of a task.

use serde::{Deserialize, Serialize};

use crate::core::codec::{check_json_text, StrictJsonError};

/// Categorized broker operation failure codes.
///
/// The eight operation codes from `SCHEMA_INIT_FAILED` to
/// `LISTENER_SUBSCRIBE_FAILED` share one variant, `DatabaseOperationFailed`.
/// A client produces `NO_DATABASE` and `NO_TYPE_AVAILABLE`; only a client
/// with a sync call form produces `ASYNC_CONTEXT`.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, perennial_core_derive::CodeCatalog,
)]
#[code_catalog(module = "broker", values = "equal_text")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DatabaseErrorCode {
    SchemaInitFailed,
    EnqueueFailed,
    PayloadMismatch,
    /// The idempotency key is reserved by another task with a different
    /// command. Nothing was written.
    IdempotencyKeyConflict,
    TaskInfoQueryFailed,
    MonitoringQueryFailed,
    DatabasePingFailed,
    CleanupFailed,
    CloseFailed,
    ListenerStartFailed,
    ListenerSubscribeFailed,
    /// The task handle has no broker, so it cannot read task info. Nothing
    /// ran. A client produces it.
    NoDatabase,
    /// A typed result was requested, but the process has no registered type
    /// for the task. The stored result is unchanged. A client produces it.
    NoTypeAvailable,
    /// Stored or wire JSON failed strict validation.
    InvalidJsonPayload,
    /// The task options passed to enqueue are not valid JSON, or carry a
    /// retry limit that cannot be stored; nothing was written.
    InvalidTaskOptions,
    /// A sync facade was called on a thread that runs an event loop. Its wait
    /// would stall that loop, so nothing ran. A client with no sync call form
    /// never gives it.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// An argument of the call was refused before anything ran. Nothing was
    /// written, and the same arguments are refused again.
    InvalidInput,
    /// The broker has no listener, so an operation that needs one cannot run.
    /// Nothing ran. It does not clear for this broker.
    ListenerDisabled,
    /// A result wait was called in a process that runs task bodies. A wait
    /// there can hold the slot that the awaited task needs, so nothing ran.
    WaitInsideTask,
}

impl std::fmt::Display for DatabaseErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = serde_plain::to_string(self).unwrap_or_else(|_| format!("{:?}", self));
        write!(f, "{}", s)
    }
}

/// The stored result envelope of a task, as the text that the row stores.
///
/// The text passed the strict read rule and is one JSON object. It is not
/// parsed into a value: a `serde_json::Value` holds an integer outside the
/// `i64` and `u64` range as an `f64`, so Python's text of `2**64` would read
/// back as a float (`tests/fixtures/stored_forms/README.md`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEnvelopeText(String);

/// Why a stored result text is not a result envelope text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoredEnvelopeRefused {
    /// The text breaks the strict read rule.
    #[error("result JSON is refused: {0}")]
    NotStrictJson(#[from] StrictJsonError),
    /// The text is another JSON value than an object or `null`; the kind is
    /// named.
    #[error("result JSON must be an object, got {0}")]
    NotAnObject(&'static str),
}

impl StoredEnvelopeText {
    /// Read a stored result text: `None` for the JSON `null`, which is no
    /// result; the text for a JSON object; a refusal for a text that breaks
    /// the strict read rule or holds another JSON value. Pure.
    pub fn parse(text: String) -> Result<Option<Self>, StoredEnvelopeRefused> {
        check_json_text(&text)?;
        // The strict read passed, so the first byte after the whitespace
        // starts the one JSON value of the text.
        match text.trim_start().as_bytes().first() {
            Some(b'{') => Ok(Some(Self(text))),
            Some(b'n') => Ok(None),
            Some(b't' | b'f') => Err(StoredEnvelopeRefused::NotAnObject("boolean")),
            Some(b'"') => Err(StoredEnvelopeRefused::NotAnObject("string")),
            Some(b'[') => Err(StoredEnvelopeRefused::NotAnObject("array")),
            Some(_) => Err(StoredEnvelopeRefused::NotAnObject("number")),
            None => unreachable!("the strict read refuses a text that holds no value"),
        }
    }

    /// The envelope text, as stored.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_error_code_serde() {
        let code = DatabaseErrorCode::EnqueueFailed;
        let json = serde_json::to_string(&code).unwrap();
        assert_eq!(json, "\"ENQUEUE_FAILED\"");
        let back: DatabaseErrorCode = serde_json::from_str(&json).unwrap();
        assert_eq!(back, code);
    }

    #[test]
    fn invalid_input_has_python_wire_name() {
        assert_eq!(
            serde_json::to_string(&DatabaseErrorCode::InvalidInput).unwrap(),
            "\"INVALID_INPUT\""
        );
        assert_eq!(DatabaseErrorCode::InvalidInput.to_string(), "INVALID_INPUT");
    }

    #[test]
    fn listener_disabled_has_python_wire_name() {
        assert_eq!(
            serde_json::to_string(&DatabaseErrorCode::ListenerDisabled).unwrap(),
            "\"LISTENER_DISABLED\""
        );
    }

    #[test]
    fn all_codes_round_trip() {
        let codes = [
            DatabaseErrorCode::SchemaInitFailed,
            DatabaseErrorCode::EnqueueFailed,
            DatabaseErrorCode::PayloadMismatch,
            DatabaseErrorCode::IdempotencyKeyConflict,
            DatabaseErrorCode::TaskInfoQueryFailed,
            DatabaseErrorCode::MonitoringQueryFailed,
            DatabaseErrorCode::DatabasePingFailed,
            DatabaseErrorCode::CleanupFailed,
            DatabaseErrorCode::CloseFailed,
            DatabaseErrorCode::ListenerStartFailed,
            DatabaseErrorCode::ListenerSubscribeFailed,
            DatabaseErrorCode::NoDatabase,
            DatabaseErrorCode::NoTypeAvailable,
            DatabaseErrorCode::InvalidJsonPayload,
            DatabaseErrorCode::InvalidTaskOptions,
            DatabaseErrorCode::AsyncContext,
            DatabaseErrorCode::InvalidInput,
            DatabaseErrorCode::ListenerDisabled,
            DatabaseErrorCode::WaitInsideTask,
        ];
        for code in codes {
            let json = serde_json::to_string(&code).unwrap();
            let back: DatabaseErrorCode = serde_json::from_str(&json).unwrap();
            assert_eq!(back, code);
        }
    }
}

#[cfg(test)]
mod stored_envelope_tests {
    use super::*;

    /// The text is kept as stored: an integer above `u128::MAX` keeps every
    /// digit, and the member order and spacing stay.
    #[test]
    fn an_object_is_kept_as_its_stored_text() {
        let text = r#"{"__h_task_result__":true, "ok":340282366920938463463374607431768211456,"err":null}"#;
        let envelope = StoredEnvelopeText::parse(text.to_owned())
            .unwrap()
            .expect("an object is an envelope");
        assert_eq!(envelope.as_str(), text);
    }

    #[test]
    fn the_json_null_is_no_result() {
        assert_eq!(StoredEnvelopeText::parse(" null".to_owned()), Ok(None));
    }

    #[test]
    fn another_json_value_is_refused_with_its_kind() {
        for (text, kind) in [
            ("3", "number"),
            ("-1.5", "number"),
            (r#""x""#, "string"),
            ("[]", "array"),
            ("true", "boolean"),
            (" false", "boolean"),
        ] {
            assert_eq!(
                StoredEnvelopeText::parse(text.to_owned()),
                Err(StoredEnvelopeRefused::NotAnObject(kind)),
                "{text}"
            );
        }
    }

    #[test]
    fn a_text_that_breaks_the_strict_rule_is_refused() {
        assert!(matches!(
            StoredEnvelopeText::parse(r#"{"ok":1,"ok":2}"#.to_owned()),
            Err(StoredEnvelopeRefused::NotStrictJson(
                StrictJsonError::DuplicateKey { .. }
            ))
        ));
    }
}
