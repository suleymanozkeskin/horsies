//! The codes of the database operations of a client.

use serde::{Deserialize, Serialize};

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
