//! The records of a task run on the wire: its creation facts, its live attempt,
//! its end, its attempts, its output rows, and a stored value after the codec.
//!
//! The state of a task run crosses as its public state
//! ([`PublicTaskRunState`]): each record writes the fields of its public record
//! one for one, and reads them back. The stored records hold more: the
//! registry row ids (`task_name_id`, `route_id`, `queue_id`, `options_id`,
//! `run_limit_id`, `error_code_id`, `schedule_name_id`), the retention class
//! id, the digests (`limit_key_digest`, `request_digest`, `key_digest`), the
//! transaction id (`xact_id`), the claim generation, the place in the wait line
//! of a run limit (`limit_wait_seq`) and the trace carrier. The public records
//! do not have them. The attempts and the output rows write and read the
//! same way.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use perennial_core_store::broker::wire_forms::reads_task_records::{
    text, DefinitionNameText, ErrorCodeText, ErrorMessageText, OperationKeyText, TraceIdText,
};
