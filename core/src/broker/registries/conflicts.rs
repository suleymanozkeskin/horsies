//! The compare rules of the registration: what a worker's declaration may not
//! change against the rows that the registry stores.
//!
//! Each function compares a stored definition with a declared one and writes
//! nothing. The registration calls them inside its transaction; the live check
//! calls them on rows that it reads. One rule has two callers. Both read the
//! wait edges of a version with the one statement here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use super::RegistrationError;
use crate::workflow_engine::hooks::target_ids::HOOK_TARGET_ROWS_MAXIMUM;
use perennial_core_model::core::declarations::{
    PlaceReuseStart, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitEdgeKind,
    WaitEdgeSpec, WaitTarget, WorkflowForm,
};

/// The definition of a run limit that a declaration may not change: the
/// stored columns and the declared values in the same form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunLimitDefinition {
    /// The reuse delay in whole microseconds; none: no delay.
    pub reuse_micros: Option<i64>,
    /// The stored `place_reuse_from` code; none: no delay.
    pub reuse_from_code: Option<i16>,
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
            reuse_from_code: limit.place_reuse.map(|reuse| reuse.counts_from.as_i16()),
            when_full_code: limit.when_full.as_i16(),
            key_field: limit.key_field.clone(),
            scope: limit.scope,
        }
    }
}

/// Compares the stored definition of the run limit `limit_name` with the
/// declared one, field by field in the order: reuse delay, the point
/// from which it counts, when full, key field, scope. Pure.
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
            "place_reuse_delay",
            format!("{:?} us", stored.reuse_micros),
            format!("{:?} us", declared.reuse_micros),
        );
    }
    if stored.reuse_from_code != declared.reuse_from_code {
        return conflict(
            "place_reuse_from",
            format!("{:?}", reuse_start_of(stored.reuse_from_code)?),
            format!("{:?}", reuse_start_of(declared.reuse_from_code)?),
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

/// The point from which a reuse delay counts, by its stored code. `None`: the
/// limit has no delay. Pure.
///
/// Errors: [`RegistrationError::StoredCodeUnexpected`] for a code that is no
/// member of the enum.
fn reuse_start_of(code: Option<i16>) -> Result<Option<PlaceReuseStart>, RegistrationError> {
    let Some(code) = code else { return Ok(None) };
    match PlaceReuseStart::of_stored(code) {
        Some(start) => Ok(Some(start)),
        None => Err(RegistrationError::StoredCodeUnexpected {
            column: "place_reuse_from",
            code,
        }),
    }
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

/// Compares the stored form of the workflow `workflow_name` with the declared
/// one. A workflow keeps its form: a new version does not change it. Pure.
///
/// Errors: [`RegistrationError::WorkflowFormConflict`].
pub(crate) fn compare_workflow_form(
    workflow_name: &str,
    stored: WorkflowForm,
    declared: WorkflowForm,
) -> Result<(), RegistrationError> {
    match stored == declared {
        true => Ok(()),
        false => Err(RegistrationError::WorkflowFormConflict {
            workflow_name: workflow_name.to_owned(),
            stored,
            declared,
        }),
    }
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

/// Compares the stored run hooks of the version `version` of `workflow_name`
/// with the declared ones: the ids of the hook targets in the order of the
/// hooks; `None`: no hook. Pure.
///
/// Errors: [`RegistrationError::VersionDefinitionConflict`] on
/// `hook_target_ids`.
pub(crate) fn compare_version_hooks(
    workflow_name: &str,
    version: i16,
    stored: Option<&[i32]>,
    declared: Option<&[i32]>,
) -> Result<(), RegistrationError> {
    match stored == declared {
        true => Ok(()),
        false => Err(RegistrationError::VersionDefinitionConflict {
            workflow_name: workflow_name.to_owned(),
            version,
            field: "hook_target_ids",
            detail: format!("stored {stored:?}, declared {declared:?}"),
        }),
    }
}

/// The stored wait edges of the workflow versions `$1`, each with the name of
/// its target. A name row is never deleted and never renamed, so the names
/// tell two edges apart as the ids do.
pub(crate) const READ_VERSION_WAIT_EDGES_SQL: &str =
    "SELECT w.workflow_version_id, w.edge_kind, w.target_kind, coalesce(t.name, f.name) AS target \
     FROM perennial.perennial_workflow_version_waits w \
     LEFT JOIN perennial.perennial_task_names t \
       ON w.target_kind = 1 AND t.task_name_id = w.target_id \
     LEFT JOIN perennial.perennial_workflows f \
       ON w.target_kind = 2 AND f.workflow_id = w.target_id \
     WHERE w.workflow_version_id = ANY ($1::integer[])";

/// The wait edge of a row of [`READ_VERSION_WAIT_EDGES_SQL`]. Pure.
///
/// Errors: [`RegistrationError::StoredCodeUnexpected`] for a kind outside its
/// closed set.
pub(crate) fn stored_wait_edge(
    edge_kind: i16,
    target_kind: i16,
    target: String,
) -> Result<WaitEdgeSpec, RegistrationError> {
    let edge_kind = match edge_kind {
        1 => WaitEdgeKind::Step,
        2 => WaitEdgeKind::Observed,
        code => {
            return Err(RegistrationError::StoredCodeUnexpected {
                column: "edge_kind",
                code,
            })
        }
    };
    let target = match target_kind {
        1 => WaitTarget::Task(target),
        2 => WaitTarget::Workflow(target),
        code => {
            return Err(RegistrationError::StoredCodeUnexpected {
                column: "target_kind",
                code,
            })
        }
    };
    Ok(WaitEdgeSpec { edge_kind, target })
}

/// Compares the stored wait edges of the version `version` of `workflow_name`
/// (its step definitions and its observed definitions) with the declared ones.
/// Pure.
///
/// Errors: [`RegistrationError::VersionDefinitionConflict`] on `wait_edges`,
/// with the edges that only one of the two has.
pub(crate) fn compare_version_wait_edges(
    workflow_name: &str,
    version: i16,
    stored: &BTreeSet<WaitEdgeSpec>,
    declared: &BTreeSet<WaitEdgeSpec>,
) -> Result<(), RegistrationError> {
    if stored == declared {
        return Ok(());
    }
    let list = |edges: Vec<String>| match edges.is_empty() {
        true => "nothing".to_owned(),
        false => edges.join(", "),
    };
    let only_stored = stored.difference(declared).map(wait_edge_text).collect();
    let only_declared = declared.difference(stored).map(wait_edge_text).collect();
    Err(RegistrationError::VersionDefinitionConflict {
        workflow_name: workflow_name.to_owned(),
        version,
        field: "wait_edges",
        detail: format!(
            "only stored: {}; only declared: {}",
            list(only_stored),
            list(only_declared)
        ),
    })
}

/// The edge in the words of a declaration. Pure.
fn wait_edge_text(edge: &WaitEdgeSpec) -> String {
    let role = match edge.edge_kind {
        WaitEdgeKind::Step => "step",
        WaitEdgeKind::Observed => "observed",
    };
    let kind = match edge.target {
        WaitTarget::Task(_) => "task",
        WaitTarget::Workflow(_) => "workflow",
    };
    format!("the {role} {kind} `{}`", edge.target.name())
}

/// Who owns a stored schedule name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScheduleOwner {
    /// The code of an app declares the schedule in this schedule set (stored
    /// owner 1).
    ScheduleSet(String),
    /// An operator command made the schedule (stored owner 2).
    Data,
}

impl ScheduleOwner {
    /// The owner of the stored columns `owner` and `schedule_set`. Pure.
    ///
    /// Errors: [`RegistrationError::StoredCodeUnexpected`] for a pair that the
    /// CHECK of the table refuses.
    pub(crate) fn of_stored(
        owner: i16,
        schedule_set: Option<String>,
    ) -> Result<Self, RegistrationError> {
        match (owner, schedule_set) {
            (1, Some(set)) => Ok(Self::ScheduleSet(set)),
            (2, None) => Ok(Self::Data),
            (code, _) => Err(RegistrationError::StoredCodeUnexpected {
                column: "owner",
                code,
            }),
        }
    }
}

/// Refuses the schedule `name` of the schedule set `declared_set` when data or
/// another set owns the name. Pure.
///
/// Errors: [`RegistrationError::ScheduleNameOwnedByData`];
/// [`RegistrationError::ScheduleNameOwnedByOtherSet`].
pub(crate) fn refuse_schedule_name_of_another_owner(
    name: &str,
    declared_set: &str,
    owner: &ScheduleOwner,
) -> Result<(), RegistrationError> {
    match owner {
        ScheduleOwner::ScheduleSet(set) if set == declared_set => Ok(()),
        ScheduleOwner::ScheduleSet(set) => Err(RegistrationError::ScheduleNameOwnedByOtherSet {
            name: name.to_owned(),
            declared_set: declared_set.to_owned(),
            owner_set: set.clone(),
        }),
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

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::declarations::wait_edges_of;

    fn edge(edge_kind: i16, target_kind: i16, name: &str) -> WaitEdgeSpec {
        stored_wait_edge(edge_kind, target_kind, name.to_owned()).expect("a known kind")
    }

    #[test]
    fn a_stored_wait_edge_reads_as_the_edge_that_its_declaration_gives() {
        let targets = [
            WaitTarget::Task("charge".to_owned()),
            WaitTarget::Workflow("audit".to_owned()),
        ];
        assert_eq!(
            wait_edges_of(&targets, &targets),
            [
                edge(1, 1, "charge"),
                edge(1, 2, "audit"),
                edge(2, 1, "charge"),
                edge(2, 2, "audit"),
            ]
        );
    }

    #[test]
    fn a_stored_wait_edge_of_an_unknown_kind_is_refused_with_its_column() {
        for (edge_kind, target_kind, wanted) in [(3, 1, "edge_kind"), (1, 0, "target_kind")] {
            let read = stored_wait_edge(edge_kind, target_kind, "charge".to_owned());
            assert!(
                matches!(
                    read,
                    Err(RegistrationError::StoredCodeUnexpected { column, .. }) if column == wanted
                ),
                "{read:?}"
            );
        }
    }

    #[test]
    fn changed_wait_edges_are_named_by_the_side_that_has_them() {
        let stored = BTreeSet::from([edge(1, 1, "charge"), edge(2, 2, "audit")]);
        let declared = BTreeSet::from([edge(1, 1, "charge"), edge(1, 1, "send_receipt")]);
        let refused = compare_version_wait_edges("order", 1, &stored, &declared);
        assert!(
            matches!(
                &refused,
                Err(RegistrationError::VersionDefinitionConflict {
                    field: "wait_edges",
                    detail,
                    ..
                }) if detail == "only stored: the observed workflow `audit`; \
                                 only declared: the step task `send_receipt`"
            ),
            "{refused:?}"
        );
        assert!(compare_version_wait_edges("order", 1, &stored, &stored).is_ok());
    }
}
