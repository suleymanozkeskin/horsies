//! The compare rules of the registration: what a worker's declaration may not
//! change against the rows that the registry stores.
//!
//! Each function compares a stored definition with a declared one and writes
//! nothing. The registration calls them inside its transaction; the live check
//! calls them on rows that it reads. One rule has two callers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{
    ExecutionMode, RegistrationError, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use crate::workflow_engine::hooks::target_ids::HOOK_TARGET_ROWS_MAXIMUM;

/// The definition of a run limit that a declaration may not change: the
/// stored columns and the declared values in the same form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunLimitDefinition {
    /// The reuse delay in whole microseconds; none: no delay.
    pub reuse_micros: Option<i64>,
    /// The stored `when_full` code.
    pub when_full_code: i16,
    pub key_field: Option<String>,
    pub scope: RunLimitScope,
}

impl RunLimitDefinition {
    /// The declared definition of `limit`, with its reuse delay already in
    /// whole microseconds.
    pub(crate) fn declared(limit: &RunLimitDeclaration, reuse_micros: Option<i64>) -> Self {
        Self {
            reuse_micros,
            when_full_code: limit.when_full.as_i16(),
            key_field: limit.key_field.clone(),
            scope: limit.scope,
        }
    }
}

/// Compares the stored definition of the run limit `limit_name` with the
/// declared one, field by field in the order: reuse delay, when full, key
/// field, scope. Pure.
///
/// Errors: [`RegistrationError::RunLimitDefinitionConflict`] for the first
/// field that differs; [`RegistrationError::StoredCodeUnexpected`] for a stored
/// `when_full` code that is no member of the enum.
pub(crate) fn compare_run_limit_definition(
    limit_name: &str,
    stored: &RunLimitDefinition,
    declared: &RunLimitDefinition,
) -> Result<(), RegistrationError> {
    let conflict =
        |field: &'static str, stored: String, declared: String| -> Result<(), RegistrationError> {
            Err(RegistrationError::RunLimitDefinitionConflict {
                limit_name: limit_name.to_owned(),
                field,
                stored,
                declared,
            })
        };
    if stored.reuse_micros != declared.reuse_micros {
        return conflict(
            "place_reuse_after",
            format!("{:?} us", stored.reuse_micros),
            format!("{:?} us", declared.reuse_micros),
        );
    }
    if stored.when_full_code != declared.when_full_code {
        return conflict(
            "when_full",
            format!("{:?}", RunLimitWhenFull::from_i16(stored.when_full_code)?),
            format!("{:?}", RunLimitWhenFull::from_i16(declared.when_full_code)?),
        );
    }
    if stored.key_field != declared.key_field {
        return conflict(
            "key_field",
            format!("{:?}", stored.key_field),
            format!("{:?}", declared.key_field),
        );
    }
    if stored.scope != declared.scope {
        return conflict(
            "scope",
            format!("{:?}", stored.scope),
            format!("{:?}", declared.scope),
        );
    }
    Ok(())
}

/// The run limit of a task name: the stored columns or the declared binding,
/// with the id of the limit that the binding resolves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaskRunLimitBinding {
    pub limit_id: Option<i32>,
    pub scope_code: Option<i16>,
}

/// Compares the stored run limit binding of the task `task_name` with the
/// declared one. Pure.
///
/// Errors: [`RegistrationError::TaskRunLimitConflict`] when the limit or the
/// scope differs; [`RegistrationError::StoredCodeUnexpected`] for a stored scope code
/// that is no member of the enum.
pub(crate) fn compare_task_run_limit(
    task_name: &str,
    stored: TaskRunLimitBinding,
    declared: TaskRunLimitBinding,
) -> Result<(), RegistrationError> {
    if stored == declared {
        return Ok(());
    }
    Err(RegistrationError::TaskRunLimitConflict {
        task_name: task_name.to_owned(),
        stored_limit_id: stored.limit_id,
        stored_scope: stored.scope_code.map(RunLimitScope::from_i16).transpose()?,
        declared_limit_id: declared.limit_id,
        declared_scope: declared
            .scope_code
            .map(RunLimitScope::from_i16)
            .transpose()?,
    })
}

/// The scalar definition of a workflow version that a declaration may not
/// change, in the form of the stored columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VersionDefinition {
    pub wake_up_queue_id: i16,
    pub wake_up_priority: i16,
    pub execution_mode_code: i16,
    pub run_limit: TaskRunLimitBinding,
    /// The stored `(run_deadline_kind, length in microseconds)`.
    pub run_deadline: (i16, Option<i64>),
    pub signal_name_ids: Option<Vec<i32>>,
}

/// Compares the stored scalar definition of the version `version` of
/// `workflow_name` with the declared one, field by field in the order: wake-up
/// queue, wake-up priority, execution mode, run limit, run deadline, signal
/// names. Pure.
///
/// Errors: [`RegistrationError::VersionDefinitionConflict`] for the first
/// field that differs; [`RegistrationError::StoredCodeUnexpected`] for a stored mode code
/// that is no member of the enum.
pub(crate) fn compare_version_definition(
    workflow_name: &str,
    version: i16,
    stored: &VersionDefinition,
    declared: &VersionDefinition,
) -> Result<(), RegistrationError> {
    let conflict = |field: &'static str, detail: String| -> Result<(), RegistrationError> {
        Err(RegistrationError::VersionDefinitionConflict {
            workflow_name: workflow_name.to_owned(),
            version,
            field,
            detail,
        })
    };
    if stored.wake_up_queue_id != declared.wake_up_queue_id {
        return conflict(
            "wake_up_queue_id",
            format!(
                "stored {}, declared {}",
                stored.wake_up_queue_id, declared.wake_up_queue_id
            ),
        );
    }
    if stored.wake_up_priority != declared.wake_up_priority {
        return conflict(
            "wake_up_priority",
            format!(
                "stored {}, declared {}",
                stored.wake_up_priority, declared.wake_up_priority
            ),
        );
    }
    if stored.execution_mode_code != declared.execution_mode_code {
        return conflict(
            "execution_mode",
            format!(
                "stored {:?}, declared {:?}",
                super::stored_execution_mode(stored.execution_mode_code)?,
                super::stored_execution_mode(declared.execution_mode_code)?
            ),
        );
    }
    if stored.run_limit != declared.run_limit {
        return conflict(
            "run_limit",
            format!(
                "stored ({:?}, {:?}), declared ({:?}, {:?})",
                stored.run_limit.limit_id,
                stored.run_limit.scope_code,
                declared.run_limit.limit_id,
                declared.run_limit.scope_code
            ),
        );
    }
    if stored.run_deadline != declared.run_deadline {
        return conflict(
            "run_deadline",
            format!(
                "stored (kind, µs) {:?}, declared {:?}",
                stored.run_deadline, declared.run_deadline
            ),
        );
    }
    if stored.signal_name_ids != declared.signal_name_ids {
        return conflict(
            "signal_name_ids",
            format!(
                "stored {:?}, declared {:?}",
                stored.signal_name_ids, declared.signal_name_ids
            ),
        );
    }
    Ok(())
}

/// Who owns a stored schedule name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScheduleOwner {
    /// The code of an app declares the schedule (stored owner 1).
    Code,
    /// An operator command made the schedule (stored owner 2).
    Data,
}

impl ScheduleOwner {
    /// The owner of a stored `owner` code; none for a code outside 1 and 2.
    pub(crate) const fn of_stored(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Code),
            2 => Some(Self::Data),
            _ => None,
        }
    }
}

/// Refuses a code schedule whose name data owns. Pure.
///
/// Errors: [`RegistrationError::ScheduleNameOwnedByData`].
pub(crate) fn refuse_schedule_name_owned_by_data(
    name: &str,
    owner: ScheduleOwner,
) -> Result<(), RegistrationError> {
    match owner {
        ScheduleOwner::Code => Ok(()),
        ScheduleOwner::Data => Err(RegistrationError::ScheduleNameOwnedByData {
            name: name.to_owned(),
        }),
    }
}

/// Refuses a count of end hook target rows above the maximum. Pure.
///
/// Errors: [`RegistrationError::EndHookTargetMaximumReached`].
pub(crate) fn refuse_hook_target_rows_above_maximum(rows: i64) -> Result<(), RegistrationError> {
    match rows > HOOK_TARGET_ROWS_MAXIMUM {
        true => Err(RegistrationError::EndHookTargetMaximumReached { rows }),
        false => Ok(()),
    }
}
