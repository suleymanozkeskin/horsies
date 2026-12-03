//! Closed field provenance for a rerun enqueue.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FieldProvenance {
    NewIdentity,
    ReplayedFromSource,
    ReplayedViaEnvelope,
    Lineage,
    CallerExplicit,
    ResolvedAtEnqueue,
    FreshRuntimeState,
}

/// One entry per column of the `horsies_tasks` table (migrations 1000, 1001,
/// 1033 and 1037).
pub const RERUN_FIELD_PROVENANCE: &[(&str, FieldProvenance)] = &[
    ("id", FieldProvenance::NewIdentity),
    ("created_at", FieldProvenance::NewIdentity),
    ("enqueued_at", FieldProvenance::NewIdentity),
    ("sent_at", FieldProvenance::NewIdentity),
    ("updated_at", FieldProvenance::NewIdentity),
    ("task_name", FieldProvenance::ReplayedFromSource),
    ("queue_name", FieldProvenance::ReplayedFromSource),
    ("priority", FieldProvenance::ReplayedFromSource),
    ("max_retries", FieldProvenance::ReplayedFromSource),
    ("task_origin", FieldProvenance::ReplayedFromSource),
    ("input", FieldProvenance::ReplayedViaEnvelope),
    ("task_options", FieldProvenance::ReplayedViaEnvelope),
    ("rerun_of_task_id", FieldProvenance::Lineage),
    ("rerun_root_task_id", FieldProvenance::Lineage),
    ("good_until", FieldProvenance::CallerExplicit),
    ("execution", FieldProvenance::ResolvedAtEnqueue),
    ("retention_class_key", FieldProvenance::ResolvedAtEnqueue),
    ("retain_rerun_input", FieldProvenance::ResolvedAtEnqueue),
    ("idempotency_key_digest", FieldProvenance::ResolvedAtEnqueue),
    (
        "command_fingerprint_version",
        FieldProvenance::ResolvedAtEnqueue,
    ),
    ("command_fingerprint", FieldProvenance::ResolvedAtEnqueue),
    // The carrier of the rerun call's span after the core's check
    // (`RerunCommand::with_trace`), or NULL; never the source's pair.
    ("trace_carrier", FieldProvenance::ResolvedAtEnqueue),
    ("trace_id", FieldProvenance::ResolvedAtEnqueue),
    ("status", FieldProvenance::FreshRuntimeState),
    ("retry_count", FieldProvenance::FreshRuntimeState),
    ("next_retry_at", FieldProvenance::FreshRuntimeState),
    ("claimed_at", FieldProvenance::FreshRuntimeState),
    ("claimed_by_worker_id", FieldProvenance::FreshRuntimeState),
    ("claim_expires_at", FieldProvenance::FreshRuntimeState),
    ("started_at", FieldProvenance::FreshRuntimeState),
    ("finalizing_at", FieldProvenance::FreshRuntimeState),
    (
        "finalizing_by_worker_id",
        FieldProvenance::FreshRuntimeState,
    ),
    ("worker_pid", FieldProvenance::FreshRuntimeState),
    ("worker_hostname", FieldProvenance::FreshRuntimeState),
    ("worker_process_name", FieldProvenance::FreshRuntimeState),
    // The claim count of the first attempt of the new row: 0 and NULL at the
    // insert (`horsies_insert_task_rows`), never the source's.
    ("attempt_claims", FieldProvenance::FreshRuntimeState),
    ("first_claimed_at", FieldProvenance::FreshRuntimeState),
    // The start of the row's wait for a capable worker (migration 1033):
    // NULL at the insert, set only by `horsies_release_unregistered_claims`,
    // never the source's.
    (
        "no_capable_worker_since",
        FieldProvenance::FreshRuntimeState,
    ),
    // Decided at the enqueue from the origin of the rerun row, never the
    // source's: a rerun row is `PLAIN`, which the run link CHECK keeps
    // without a run, and it is not the task of a schedule slot. All three
    // are NULL.
    ("run_id", FieldProvenance::ResolvedAtEnqueue),
    ("schedule_name", FieldProvenance::ResolvedAtEnqueue),
    ("scheduled_for", FieldProvenance::ResolvedAtEnqueue),
];

pub fn field_provenance(field: &str) -> Option<FieldProvenance> {
    RERUN_FIELD_PROVENANCE
        .iter()
        .find_map(|(name, provenance)| (*name == field).then_some(*provenance))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_table_has_no_duplicates_and_all_seven_sources_are_used() {
        let mut names = std::collections::HashSet::new();
        let mut sources = std::collections::HashSet::new();
        for (name, source) in RERUN_FIELD_PROVENANCE {
            assert!(names.insert(*name), "duplicate field {name}");
            sources.insert(*source);
            assert_eq!(field_provenance(name), Some(*source));
        }
        assert_eq!(sources.len(), 7);
        assert_eq!(
            field_provenance("rerun_of_task_id"),
            Some(FieldProvenance::Lineage)
        );
        assert_eq!(
            field_provenance("rerun_root_task_id"),
            Some(FieldProvenance::Lineage)
        );
        let caller_explicit: Vec<_> = RERUN_FIELD_PROVENANCE
            .iter()
            .filter_map(|(name, provenance)| {
                (*provenance == FieldProvenance::CallerExplicit).then_some(*name)
            })
            .collect();
        assert_eq!(caller_explicit, ["good_until"]);
    }
}
