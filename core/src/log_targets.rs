//! Log targets of core records that the Python client logs on a logger other
//! than the one of the record's Rust module.
//!
//! A core event's target is its Rust module path unless the event names one.
//! The Python bridge sends a record whose target is the name of a `perennial`
//! logger to that logger (`clients/python/bridge/src/logging/names.rs`), so
//! each record below reaches the logger that the Python client used for the
//! same write. A Rust subscriber filters these records by these names, not
//! by their module path.

/// The stale RUNNING recovery pass: a candidate whose crash result does not
/// serialize, a candidate whose statement fails, each outcome, a failed
/// retry wake, and a full scan batch. Python logs them on `perennial.broker`
/// (`PostgresBroker.mark_stale_tasks_as_failed`).
pub const STALE_RUNNING_PASS: &str = "perennial.broker";

/// The failed attempt writes under the claimed-row rules `REFUSE` and
/// `RELEASE`. The Python client logs them on `perennial.lifecycle`.
pub const FAILED_ATTEMPT: &str = "perennial.lifecycle";

/// Phase 1 of a workflow task's success. The Python client logs it on
/// `perennial.lifecycle`.
pub const WORKFLOW_SUCCESS: &str = "perennial.lifecycle";

/// The outcome of each terminal write of a terminalization command, the
/// success batch included. The Python client logs every one on
/// `perennial.lifecycle`.
pub const TERMINALIZATION_OUTCOME: &str = "perennial.lifecycle";
