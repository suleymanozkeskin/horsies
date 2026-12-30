//! The check of a client's configuration and definitions.
//!
//! This module holds the types: the closed problem codes
//! ([`CheckProblemCode`]), the problems, the answers and the checked inputs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod blueprint;
pub mod client;
pub mod client_problem;
pub mod declared;
pub mod defaults;
pub mod exit_code;
pub(crate) mod generated_defaults;
pub(crate) mod idle_timeout;
pub mod inputs;
pub mod merge;
pub mod origin;
pub(crate) mod problem;
pub mod problem_code;
pub mod report;
pub(crate) mod rules;
pub mod types;

pub use blueprint::{BuilderAnswer, BuiltBlueprint};
pub use client::{check_client, check_definitions, DefinitionInputs};
pub use client_problem::{
    CheckSubject, ClientCheckCode, ClientCheckCodeRefused, ClientCheckProblem,
};
pub use declared::{
    stored_step_options_text, DeclaredBackoff, DeclaredCancelGrace, DeclaredClusterCap,
    DeclaredClusterSettings, DeclaredCodeSchedule, DeclaredCodeSchedules, DeclaredDefinitions,
    DeclaredErrorCode, DeclaredHookDeadline, DeclaredHookTarget, DeclaredMaxDelayMicros,
    DeclaredNumber, DeclaredOnStopRequest, DeclaredOutputLimit, DeclaredPlaceReuse,
    DeclaredPublishedValue, DeclaredQueue, DeclaredQueueCap, DeclaredRetention,
    DeclaredRetentionClass, DeclaredRunDeadline, DeclaredRunLimit, DeclaredScheduleSet,
    DeclaredScheduleTarget, DeclaredSign, DeclaredSignal, DeclaredStripes, DeclaredTargetRetention,
    DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry, DeclaredVersionBody, DeclaredWorkflow,
    DeclaredWorkflowVersion,
};
pub use defaults::{
    used_defaults, DefaultedOption, DefinitionDefaults, UsedDefault,
    DEFAULT_DEFINITION_RETENTION_DAYS,
};
pub use exit_code::{CheckExitCode, NotRunCause};
pub use inputs::{
    BodyKind, DurableBodyScan, RecordLiteralField, RecordMemberShape, RecordUnionDeclaration,
    RetryCodeDeclaration, ScannedCall, WakeUpTimeLimit, BODY_SCAN_DEPTH_MAXIMUM,
    BODY_SCAN_SOURCE_MAXIMUM_BYTES, CHECK_INPUT_LIST_MAXIMUM, CHILD_NESTING_WALK_DEPTH_MAXIMUM,
    DEFINITION_LIST_MAXIMUM, GRAPH_CHECK_INPUT_MAXIMUM,
};
pub use merge::merge_problems;
pub use origin::CheckOrigin;
pub use origin::LocationKind;
pub use problem_code::CheckProblemCode;
pub use report::{
    format_default_line, format_problem_line, format_problem_location_line,
    format_problem_remedy_line, render_live_check_found_problems, render_live_check_not_run,
    render_live_check_passed, render_static_check_passed, render_static_check_refused, CheckReport,
    CheckReportLine, CheckStream, LostWorkerLine,
};
pub(crate) use report::{format_lost_worker_line, format_warning_line};
pub use rules::{schedule_pattern_text_problems, schedule_pattern_text_problems_at};
pub(crate) use types::CheckedApp;
pub use types::{
    CheckPassed, CheckProblem, CheckSeverity, CheckText, CheckedClient, ClientInputs,
    DefinitionSite, InvalidConfig, LiveCheckProblems, NoSourceCause, NoSourceLocation,
    OmittedProblems, ProblemList, ProblemListRefused, ProblemLocation, SourceLocation,
    SourceLocationRefused, CHECK_PROBLEM_LIST_MAXIMUM, CHECK_REMEDY_MAXIMUM_BYTES,
    CHECK_TEXT_MAXIMUM_BYTES,
};

#[cfg(test)]
mod static_tests;
#[cfg(test)]
mod tests;
