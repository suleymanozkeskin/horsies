//! 0.9.0 field provenance map for a task rerun (`origin = 3`).
//!
//! A rerun creates a brand-new standalone queued task run (`origin = 3`,
//! `invocation = 1`, `workflow_run_id = NULL`) that references its terminal
//! non-completed source via `rerun_of_task_run_id` and preserves the operation
//! chain root via `rerun_root_task_run_id`.
//!
//! Producer trace context (`trace_id`, `trace_carrier`) is NEVER copied from
//! the source task run: it comes strictly from the caller's rerun span.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RerunFieldDisposition {
    /// Fresh identity minted for the new rerun task run.
    NewIdentity,
    /// Copied from the source `perennial_task_runs` row unless explicitly overridden.
    ReplayedFromSource,
    /// Derived from the source's lineage chain (`rerun_of_task_run_id`,
    /// `rerun_root_task_run_id`, and `rerun_epoch`, which the insert takes from
    /// the sequence `perennial_rerun_epoch`) and fixed `origin = 3` / `invocation = 1`.
    DerivedLineage,
    /// Supplied directly by the caller of the rerun (`retention_class_id`,
    /// `deadline`, `due`, `once`, `trace_id`, `trace_carrier`, optional input
    /// or queue/priority/max_attempts overrides).
    CallerExplicit,
    /// Resolved against the current registries (`perennial_task_names`,
    /// `perennial_claim_routes`, `perennial_queues`, `perennial_task_options`,
    /// `perennial_run_limits`): the priority, the attempts and the run limit when
    /// the source is read, the route and the ids in the rerun enqueue
    /// transaction. The first-answer columns (`answer_*`) are written from the
    /// answer that the enqueue computes and never change after the call.
    ResolvedAtEnqueue,
    /// Fresh runtime state initialized on `perennial_attempt_queue` (`attempt = 1`,
    /// `claims = 0`, `suspect_count = 0`, no prior worker/lease/end facts).
    FreshRuntimeState,
    /// Always `NULL` for `origin = 3` (workflow/hook/schedule/durable-sender
    /// fields never copy onto a standalone rerun).
    AlwaysNullForRerun,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RerunFieldProvenance {
    pub field: &'static str,
    pub disposition: RerunFieldDisposition,
}

/// Complete provenance table for every column of `perennial_task_runs` and
/// `perennial_attempt_queue` created by a 0.9.0 task rerun (`origin = 3`).
pub const RERUN_FIELD_PROVENANCE: &[RerunFieldProvenance] = &[
    RerunFieldProvenance {
        field: "id",
        disposition: RerunFieldDisposition::NewIdentity,
    },
    RerunFieldProvenance {
        field: "task_name_id",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "route_id",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "options_id",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "run_limit_id",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "limit_key_digest",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "answer_due_at",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "answer_limit_kind",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "answer_limit_wait_seq",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "answer_limit_arrives_at",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "priority",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "max_attempts",
        disposition: RerunFieldDisposition::ResolvedAtEnqueue,
    },
    RerunFieldProvenance {
        field: "input",
        disposition: RerunFieldDisposition::ReplayedFromSource,
    },
    RerunFieldProvenance {
        field: "origin",
        disposition: RerunFieldDisposition::DerivedLineage,
    },
    RerunFieldProvenance {
        field: "invocation",
        disposition: RerunFieldDisposition::DerivedLineage,
    },
    RerunFieldProvenance {
        field: "rerun_of_task_run_id",
        disposition: RerunFieldDisposition::DerivedLineage,
    },
    RerunFieldProvenance {
        field: "rerun_root_task_run_id",
        disposition: RerunFieldDisposition::DerivedLineage,
    },
    RerunFieldProvenance {
        field: "rerun_epoch",
        disposition: RerunFieldDisposition::DerivedLineage,
    },
    RerunFieldProvenance {
        field: "request_digest",
        disposition: RerunFieldDisposition::DerivedLineage,
    },
    RerunFieldProvenance {
        field: "retention_class_id",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "sent_at",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "due_at",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "deadline",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "deadline_scope",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "key_digest",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "key_text",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "trace_id",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "trace_carrier",
        disposition: RerunFieldDisposition::CallerExplicit,
    },
    RerunFieldProvenance {
        field: "workflow_run_id",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "step_seq",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "hook_index",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "sent_by_workflow_run_id",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "sent_by_step_seq",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "schedule_name_id",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "fired_by",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "fire_command_id",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "skipped_before",
        disposition: RerunFieldDisposition::AlwaysNullForRerun,
    },
    RerunFieldProvenance {
        field: "attempt",
        disposition: RerunFieldDisposition::FreshRuntimeState,
    },
    RerunFieldProvenance {
        field: "claims",
        disposition: RerunFieldDisposition::FreshRuntimeState,
    },
    RerunFieldProvenance {
        field: "suspect_count",
        disposition: RerunFieldDisposition::FreshRuntimeState,
    },
];

pub fn disposition_of(field: &str) -> Option<RerunFieldDisposition> {
    RERUN_FIELD_PROVENANCE
        .iter()
        .find(|entry| entry.field == field)
        .map(|entry| entry.disposition)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// A field is classified once, and every disposition is in use: a
    /// disposition with no field is a name that nothing means.
    #[test]
    fn the_table_names_each_field_once_and_uses_every_disposition() {
        let mut names = HashSet::new();
        for entry in RERUN_FIELD_PROVENANCE {
            assert!(names.insert(entry.field), "duplicate field {}", entry.field);
            assert_eq!(disposition_of(entry.field), Some(entry.disposition));
        }
        assert_eq!(disposition_of("not_a_field"), None);

        let used: Vec<RerunFieldDisposition> = RERUN_FIELD_PROVENANCE
            .iter()
            .map(|entry| entry.disposition)
            .collect();
        for disposition in [
            RerunFieldDisposition::NewIdentity,
            RerunFieldDisposition::ReplayedFromSource,
            RerunFieldDisposition::DerivedLineage,
            RerunFieldDisposition::CallerExplicit,
            RerunFieldDisposition::ResolvedAtEnqueue,
            RerunFieldDisposition::FreshRuntimeState,
            RerunFieldDisposition::AlwaysNullForRerun,
        ] {
            assert!(used.contains(&disposition), "{disposition:?} has no field");
        }
    }
}
