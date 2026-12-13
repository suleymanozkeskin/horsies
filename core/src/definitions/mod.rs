//! The registration data of an app: its definitions and their declarations.
//!
//! The types live where the registration reads them; this module is the one
//! public path.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use crate::broker::registries::{
    ClusterSettingsDeclaration, CodeScheduleDeclaration, EndHookDeadline, ExecutionMode,
    HookTargetSpec, RetentionClassDeclaration, RetentionFamily, RetentionKind, RunLimitBinding,
    RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec, SegmentStepLimit,
    SignalDeclaration, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement, WaitTarget,
    WorkflowDeclaration, WorkflowForm, WorkflowRunDeadline, WorkflowVersionBody,
    WorkflowVersionDeclaration,
};
pub use crate::worker::from_manifest::AppDefinitions;
