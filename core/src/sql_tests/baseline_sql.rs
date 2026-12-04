//! The text of the migration chain on a fresh database: the tables, the
//! functions, the seed rows, the checks of the leaf catalog, the manifest
//! and the workflow nodes, and the wakes of a task insert.
//!
//! Each test creates its own database ([`BaselineDatabase::create`]), with
//! the migration chain and nothing else. A case that writes runs in a
//! transaction that is rolled back, except the wake cases: a notification
//! needs a commit, so each wake case has a database of its own.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_postgres::error::SqlState;
use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{describe, BaselineDatabase};
use crate::broker::migrations::{
    ADVANCE_SELF_HEALING_MIGRATION_VERSION, ADVANCE_SELF_HEALING_VALIDATE_MIGRATION_VERSION,
    ALLOW_FAILED_ONLY_MIGRATION_VERSION, ATTEMPT_CANCELLED_MIGRATION_VERSION,
    BASELINE_MIGRATION_VERSION, CLAIM_GENERATION_BY_STATUS_MIGRATION_VERSION,
    CLAIM_LOCAL_TAKEN_MIGRATION_VERSION, COMMAND_READ_WAITS_FOR_A_FOUND_COMMIT_MIGRATION_VERSION,
    COMMIT_WAITS_FOR_REPLICATION_MIGRATION_VERSION, HISTORY_LEAF_DETACHED_MIGRATION_VERSION,
    HISTORY_LEAF_LOSSES_MIGRATION_VERSION, HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION,
    INSTALLATION_MIGRATION_VERSION, KEY_HORIZON_MIGRATION_VERSION,
    KEY_HORIZON_VALIDATE_MIGRATION_VERSION, LATER_MIGRATION_FILES,
    LIFECYCLE_RECORD_MIGRATION_VERSION, NOTICES_AFTER_THE_COMMIT_MIGRATION_VERSION,
    NO_CAPABLE_WORKER_GRACE_MIGRATION_VERSION, OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION,
    RELEASE_LINE_MIGRATION_VERSION, RELEASE_UNSTARTED_ATTEMPT_MIGRATION_VERSION,
    RERUN_IN_MIGRATION_VERSION, RERUN_IN_VALIDATE_MIGRATION_VERSION,
    RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION, RUN_ACTION_RECORDS_MIGRATION_VERSION,
    RUN_CLAIM_STATES_MIGRATION_VERSION, RUN_FUNCTION_NAMES_MIGRATION_VERSION,
    RUN_TABLES_MIGRATION_VERSION, SCHEDULE_REFUSED_FIRES_MIGRATION_VERSION,
    SEND_IN_MIGRATION_VERSION, START_COMMAND_FINGERPRINT_MIGRATION_VERSION,
    START_REFUSAL_MIGRATION_VERSION, SUB_WORKFLOW_FAILED_CODE_MIGRATION_VERSION,
    TASK_ORIGIN_MIGRATION_VERSION, TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION,
    TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION, WORKER_CAPABILITIES_MIGRATION_VERSION,
    WORKER_PROFILE_NAME_MIGRATION_VERSION, WORKFLOW_CHILD_STARTS_DEFER_MIGRATION_VERSION,
    WORKFLOW_SETTLE_ENDED_NODE_MIGRATION_VERSION,
};
use crate::broker::process_listener::RUN_DONE_CHANNEL;

const FUNCTION_CALLS_SQL: &str = include_str!("cases/baseline_function_calls.sql");

/// The tables and the functions that one migration adds and drops, by name.
/// An object that a migration replaces under the same name (CREATE OR
/// REPLACE, or DROP and CREATE) is in none of the lists.
struct MigrationObjects {
    version: i64,
    added_tables: &'static [&'static str],
    dropped_tables: &'static [&'static str],
    added_functions: &'static [&'static str],
    dropped_functions: &'static [&'static str],
}

/// Migration 1000: the files of `core/baseline/`.
const BASELINE_OBJECTS: MigrationObjects = MigrationObjects {
    version: BASELINE_MIGRATION_VERSION,
    added_tables: &[
        "horsies_client_family",
        "horsies_heartbeats",
        "horsies_key_reservations",
        "horsies_migrations",
        "horsies_recovery_scan_cursors",
        "horsies_retention_classes",
        "horsies_schedule_state",
        "horsies_schema_version",
        "horsies_task_attempts",
        "horsies_task_history",
        "horsies_task_history_clock_exceptions",
        "horsies_task_history_forever",
        "horsies_task_history_forever_open",
        "horsies_task_history_leaf_catalog",
        "horsies_task_lookup_manifest",
        "horsies_tasks",
        "horsies_worker_liveness",
        "horsies_worker_states",
        "horsies_workflow_phase2_pending",
        "horsies_workflow_phase2_quarantine",
        "horsies_workflow_recovery_failures",
        "horsies_workflow_tasks",
        "horsies_workflows",
    ],
    dropped_tables: &[],
    added_functions: &[
        // 0001_tables.sql: the UUIDv7 helper and the trigger functions.
        "horsies_uuidv7",
        "horsies_notify_task_changes",
        "horsies_notify_task_status_change",
        "horsies_notify_worker_state_change",
        "horsies_notify_workflow_status_change",
        // 0003_interim_functions.sql.
        "horsies_abandon_nodes_of_paused_workflows",
        "horsies_abandon_owned_node",
        "horsies_abandon_owned_nodes",
        "horsies_cancel_nodes_of_cancelled_workflow",
        "horsies_cancel_owned_node",
        "horsies_cancel_owned_nodes",
        "horsies_claim_plan",
        "horsies_encode_rerun_input",
        "horsies_find_non_runnable_workflow_tasks",
        "horsies_key_reservation_claim",
        "horsies_key_reservation_cleanup",
        "horsies_key_reservation_terminalize",
        "horsies_key_reservation_terminalize_batch",
        "horsies_move_task_to_history",
        "horsies_phase2_consume",
        "horsies_phase2_quarantine_one",
        "horsies_task_history_leaf_lock_key",
        "horsies_terminalization_miss",
        "horsies_uuid7_birth",
        // Dropped by core/migrations/1001_lifecycle_record.sql.
        "horsies_encode_task_attempts",
        // 0004_lifecycle_functions.sql.
        "horsies_cancel_orphaned_tasks",
        "horsies_cancel_owned_orphan",
        "horsies_cancel_task",
        "horsies_claim",
        "horsies_claim_candidates",
        "horsies_claim_in_flight",
        "horsies_complete_task_fused",
        "horsies_complete_tasks_fused",
        "horsies_enqueue_task",
        "horsies_expire_owned_claim",
        "horsies_expire_pending_tasks",
        "horsies_finish_failed_attempt",
        "horsies_finish_stale_attempt",
        "horsies_finish_workflow_success",
        "horsies_forget_ended_worker_liveness",
        "horsies_insert_task_rows",
        "horsies_mark_finalizing",
        "horsies_node_has_dependents",
        "horsies_node_downstream_subworkflow",
        "horsies_release_claims",
        "horsies_requeue_stale_claims",
        "horsies_stale_running_scan",
        "horsies_start_attempt",
        "horsies_take_worker_liveness",
        "horsies_unheld_worker_owners",
        "horsies_worker_liveness_generations",
        "horsies_worker_liveness_key",
        // 0005_workflow_functions.sql.
        "horsies_task_error_envelope",
        "horsies_task_error_object",
        "horsies_workflow_apply_recovery_limit",
        "horsies_workflow_args_from_entries",
        "horsies_workflow_args_from_index",
        "horsies_workflow_cancel",
        "horsies_workflow_child_finish",
        "horsies_workflow_child_node_result",
        "horsies_workflow_child_start_rows",
        "horsies_workflow_err_slot",
        "horsies_workflow_explicit_output",
        "horsies_workflow_fail_unbuildable",
        "horsies_workflow_failure_error",
        "horsies_workflow_json_or_null",
        "horsies_workflow_move_descendants",
        "horsies_workflow_node_apply",
        "horsies_workflow_node_finish",
        "horsies_workflow_node_tasks_insert",
        "horsies_workflow_outcome_row",
        "horsies_workflow_output_error_data",
        "horsies_workflow_pause",
        "horsies_workflow_phase2_record_raise",
        "horsies_workflow_phase2_recover",
        "horsies_workflow_phase2_source",
        "horsies_workflow_policy_indices_cause",
        "horsies_workflow_progress",
        "horsies_workflow_promote",
        "horsies_workflow_promote_and_complete",
        "horsies_workflow_promote_level",
        "horsies_workflow_python_str_list",
        "horsies_workflow_record_failure",
        "horsies_workflow_require",
        "horsies_workflow_result_kind",
        "horsies_workflow_resume",
        "horsies_workflow_source_value",
        "horsies_workflow_start",
        "horsies_workflow_start_advance",
        "horsies_workflow_start_check",
        "horsies_workflow_start_child_row",
        "horsies_workflow_start_failed_node",
        "horsies_workflow_start_nodes",
        "horsies_workflow_start_top_row",
        "horsies_workflow_start_tree",
        "horsies_workflow_success_cases",
        "horsies_workflow_task_input",
        "horsies_workflow_task_node_refusal",
        "horsies_workflow_try_complete",
        "horsies_workflow_unbuildable_nodes",
        "horsies_workflow_unreadable_result_cause",
        "horsies_workflow_tree_check",
        "horsies_workflow_child_start",
        "horsies_workflow_claimed_tasks_settle",
        "horsies_workflow_task_stop_before_start",
        "horsies_workflow_expire_paused",
        "horsies_workflow_node_reevaluate",
        "horsies_workflow_nodes_enqueue_ready",
        "horsies_workflow_recovery_audit_page",
        "horsies_workflow_audit_claim_renew",
        "horsies_workflow_recover_completion",
        "horsies_workflow_fail_orphaned",
        "horsies_workflow_recovery_record_raise",
        "horsies_workflow_json_type_name",
        "horsies_workflow_json_int",
        "horsies_workflow_json_breaks_strict_rules",
        "horsies_workflow_options_json",
        "horsies_workflow_retry_interval_entries",
        "horsies_workflow_retry_codes_plain",
        "horsies_workflow_retry_code_entries",
        "horsies_workflow_retry_policy_entries",
        "horsies_workflow_retry_policy_value_error",
        "horsies_workflow_retry_policy_refusal",
        "horsies_workflow_execution_refusal",
        "horsies_workflow_task_options_refusal",
        // Dropped by core/migrations/1009_outputless_plain_result.sql.
        "horsies_workflow_outputless_result",
        // 0006_history_functions.sql.
        "horsies_begin_leaf_detach",
        "horsies_drop_detached_leaf",
        "horsies_inspect_history_leaf",
        "horsies_move_tasks_to_history",
        "horsies_prune_candidates",
        "horsies_record_leaf_detached",
        "horsies_require_history_leaf",
        "horsies_rerun_source_read",
        "horsies_task_absence_reason",
        // 0007_scheduler_monitoring_functions.sql.
        "horsies_fire_schedule",
        "horsies_list_expired_tasks",
        "horsies_list_stale_tasks",
        "horsies_monitoring_check_scope",
        "horsies_monitoring_schedules",
        "horsies_monitoring_task_breakdown",
        "horsies_monitoring_task_detail",
        "horsies_monitoring_task_facets",
        "horsies_monitoring_task_list",
        "horsies_monitoring_task_stats",
        "horsies_monitoring_workflow_names",
        "horsies_monitoring_workflow_node",
        "horsies_monitoring_workflow_run",
        "horsies_monitoring_workflow_runs",
        "horsies_schedule_slot_task_id",
        // 0008_history_maintenance_functions.sql. horsies_terminalization_miss
        // gains an overload there; its name is listed above.
        "horsies_coverage_probe",
        "horsies_create_heartbeat_leaf",
        "horsies_create_history_leaf",
        "horsies_create_partition_leaf",
        "horsies_heartbeat_leaf_name",
        "horsies_history_absent_leaves",
        "horsies_history_leaf_indexes",
        "horsies_history_leaf_name",
        "horsies_history_leaf_state",
        "horsies_history_reader_manifest",
        "horsies_history_reader_signatures",
        "horsies_history_reader_stamp",
        "horsies_history_readers_current",
        "horsies_publish_history_readers",
        "horsies_register_retention_classes",
        "horsies_render_history_reader",
        "horsies_retention_period_days",
        "horsies_terminalization_family",
    ],
    dropped_functions: &[],
};

/// The objects of each migration of [`LATER_MIGRATION_FILES`], in its order.
/// The length is the length of that list: a migration added to the chain
/// stops this file from compiling until it has its entry here, and
/// `later_migration_objects_follow_the_migration_list` checks the versions.
const LATER_MIGRATION_OBJECTS: [MigrationObjects; LATER_MIGRATION_FILES.len()] = [
    // The version-2 attempt archive replaces horsies_encode_task_attempts.
    MigrationObjects {
        version: LIFECYCLE_RECORD_MIGRATION_VERSION,
        added_tables: &["horsies_workflow_events"],
        dropped_tables: &[],
        added_functions: &[
            "horsies_encode_attempt_archive",
            "horsies_require_attempt_placement",
        ],
        dropped_functions: &["horsies_encode_task_attempts"],
    },
    MigrationObjects {
        version: START_COMMAND_FINGERPRINT_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The read of the cancelled runs of a worker.
    MigrationObjects {
        version: ATTEMPT_CANCELLED_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_cancelled_runs"],
        dropped_functions: &[],
    },
    MigrationObjects {
        version: WORKER_PROFILE_NAME_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    MigrationObjects {
        version: CLAIM_GENERATION_BY_STATUS_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    MigrationObjects {
        version: TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    MigrationObjects {
        version: SUB_WORKFLOW_FAILED_CODE_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    MigrationObjects {
        version: RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // Nothing calls horsies_workflow_outputless_result from this migration on.
    MigrationObjects {
        version: OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &["horsies_workflow_outputless_result"],
    },
    MigrationObjects {
        version: TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The claim state of each run of a worker.
    MigrationObjects {
        version: RUN_CLAIM_STATES_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_run_claim_states"],
        dropped_functions: &[],
    },
    // The release line, its write fence and its transitions, and the clean end
    // of a worker's liveness row.
    MigrationObjects {
        version: RELEASE_LINE_MIGRATION_VERSION,
        added_tables: &["horsies_release_line"],
        dropped_tables: &[],
        added_functions: &[
            "horsies_release_line_advance_key",
            "horsies_release_line_fence_answer",
            "horsies_release_line_fence_stage",
            "horsies_release_line_fence_admitting",
            "horsies_release_line_fence_migrating",
            "horsies_release_line_fence",
            "horsies_release_line_admit_write",
            "horsies_release_line_state",
            "horsies_release_line_stage",
            "horsies_settle_first_line",
            "horsies_request_line_advance",
            "horsies_live_workers_below_line",
            "horsies_begin_line_migration",
            "horsies_settle_line_advance",
            "horsies_withdraw_line_advance",
            "horsies_end_worker_liveness",
        ],
        dropped_functions: &[],
    },
    // The installation id of the database and its reset.
    MigrationObjects {
        version: INSTALLATION_MIGRATION_VERSION,
        added_tables: &["horsies_installation"],
        dropped_tables: &[],
        added_functions: &["horsies_reset_installation"],
        dropped_functions: &[],
    },
    // The key horizon: horsies_key_reservation_claim is replaced in place
    // and the window CHECK is replaced; no object is added or dropped.
    MigrationObjects {
        version: KEY_HORIZON_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The validation of the window CHECK of 1014.
    MigrationObjects {
        version: KEY_HORIZON_VALIDATE_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The release of an attempt whose child ran no task code.
    MigrationObjects {
        version: RELEASE_UNSTARTED_ATTEMPT_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_release_unstarted_attempt"],
        dropped_functions: &[],
    },
    // The settle of a RUNNING node of an ended workflow.
    MigrationObjects {
        version: WORKFLOW_SETTLE_ENDED_NODE_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_workflow_settle_ended_node"],
        dropped_functions: &[],
    },
    // The charge of a start refused for good: horsies_charge_refused_start
    // is added; horsies_finish_failed_attempt is replaced in place, and
    // horsies_release_unstarted_attempt is dropped and created again with
    // its reclaim delay (the same name).
    MigrationObjects {
        version: START_REFUSAL_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_charge_refused_start"],
        dropped_functions: &[],
    },
    // The send of a task in the caller's transaction and the answers of
    // commands; horsies_key_reservation_claim is replaced in place (its read
    // of a found reservation is FOR KEY SHARE).
    MigrationObjects {
        version: SEND_IN_MIGRATION_VERSION,
        added_tables: &["horsies_command_answers"],
        dropped_tables: &[],
        added_functions: &[
            "horsies_send_in",
            "horsies_command_result",
            "horsies_command_answer_cleanup",
        ],
        dropped_functions: &[],
    },
    // The capability of each live worker, its drain flag, and the return of
    // unregistered claims. The take and the sweep of ended workers are
    // replaced under their names.
    MigrationObjects {
        version: WORKER_CAPABILITIES_MIGRATION_VERSION,
        added_tables: &["horsies_worker_capabilities"],
        dropped_tables: &[],
        added_functions: &[
            "horsies_mark_worker_draining",
            "horsies_release_unregistered_claims",
        ],
        dropped_functions: &[],
    },
    // The rerun in the caller's transaction: the read, the new task, the
    // recorded refusal and the read of a rerun's answer. The column
    // answer_detail and the answer shape CHECK change no table list.
    MigrationObjects {
        version: RERUN_IN_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[
            "horsies_rerun_in_read",
            "horsies_rerun_in",
            "horsies_rerun_in_refusal",
            "horsies_rerun_command_result",
        ],
        dropped_functions: &[],
    },
    // The validation of the answer shape CHECK of migration 1021.
    MigrationObjects {
        version: RERUN_IN_VALIDATE_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The leaf check of a move to history refuses a detached leaf:
    // horsies_require_history_leaf is replaced under its name.
    MigrationObjects {
        version: HISTORY_LEAF_DETACHED_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The advance that recovers by itself: the read of the two records, the
    // withdraw after the abandonment grace and the record of a refused
    // advance migration. Four functions of the line are replaced in place;
    // the columns and the CHECK change no table list.
    MigrationObjects {
        version: ADVANCE_SELF_HEALING_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[
            "horsies_release_line_records",
            "horsies_withdraw_abandoned_line_advance",
            "horsies_record_line_migration_failure",
        ],
        dropped_functions: &[],
    },
    // The validation of the CHECK of migration 1024.
    MigrationObjects {
        version: ADVANCE_SELF_HEALING_VALIDATE_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // What is taken on the claiming worker, in the claim: horsies_claim,
    // horsies_claim_plan and horsies_claim_candidates are dropped and
    // created again under their names.
    MigrationObjects {
        version: CLAIM_LOCAL_TAKEN_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The commit of an answer that reports an earlier commit waits for
    // synchronous replication: horsies_commit_waits_for_replication is new,
    // and ten functions are replaced in place under their names.
    MigrationObjects {
        version: COMMIT_WAITS_FOR_REPLICATION_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_commit_waits_for_replication"],
        dropped_functions: &[],
    },
    // The count of the refused fires of a schedule slot: two nullable columns
    // on horsies_schedule_state; no table and no function changes.
    MigrationObjects {
        version: SCHEDULE_REFUSED_FIRES_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // A command read waits for synchronous replication only when it found a
    // commit: the two command reads are replaced in place under their names.
    MigrationObjects {
        version: COMMAND_READ_WAITS_FOR_A_FOUND_COMMIT_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // A cataloged leaf whose relation is gone is created again: the record
    // of each loss is a new table, and horsies_create_partition_leaf is
    // replaced in place under its name.
    MigrationObjects {
        version: HISTORY_LEAF_LOSSES_MIGRATION_VERSION,
        added_tables: &["horsies_task_history_leaf_losses"],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The renderer of the history readers and the reader stamp are replaced
    // in place under their names; the migration publishes the readers.
    MigrationObjects {
        version: HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The deferral of owed child starts to a later unit.
    MigrationObjects {
        version: WORKFLOW_CHILD_STARTS_DEFER_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_workflow_child_starts_defer"],
        dropped_functions: &[],
    },
    // A claimed row that no live worker can run waits for one for a declared
    // grace: one nullable column on horsies_tasks;
    // horsies_release_unregistered_claims is dropped and created again under
    // its name, and horsies_start_attempt is replaced in place.
    MigrationObjects {
        version: NO_CAPABLE_WORKER_GRACE_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // A write owes its notices, and a drain sends them after the commit: the
    // two UNLOGGED tables and the two functions are new, and eleven
    // functions are replaced in place under their names.
    MigrationObjects {
        version: NOTICES_AFTER_THE_COMMIT_MIGRATION_VERSION,
        added_tables: &["horsies_notice_outbox", "horsies_notice_overflow"],
        dropped_tables: &[],
        added_functions: &["horsies_owe_notice", "horsies_send_owed_notices"],
        dropped_functions: &[],
    },
    // The run tables: six tables take their run names (a rename drops the old
    // name and adds the new one); every function keeps its name.
    MigrationObjects {
        version: RUN_TABLES_MIGRATION_VERSION,
        added_tables: &[
            "horsies_graph_nodes",
            "horsies_run_events",
            "horsies_run_phase2_pending",
            "horsies_run_phase2_quarantine",
            "horsies_run_recovery_failures",
            "horsies_runs",
        ],
        dropped_tables: &[
            "horsies_workflow_events",
            "horsies_workflow_phase2_pending",
            "horsies_workflow_phase2_quarantine",
            "horsies_workflow_recovery_failures",
            "horsies_workflow_tasks",
            "horsies_workflows",
        ],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The run function names: each renamed function drops its old name and
    // adds its new one; a function created again under its name is in
    // neither list.
    MigrationObjects {
        version: RUN_FUNCTION_NAMES_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[
            "horsies_abandon_nodes_of_paused_runs",
            "horsies_cancel_nodes_of_cancelled_run",
            "horsies_cancelled_claims",
            "horsies_claim_states",
            "horsies_find_non_runnable_graph_node_tasks",
            "horsies_finish_graph_node_task_success",
            "horsies_monitoring_graph_node",
            "horsies_monitoring_run",
            "horsies_monitoring_runs",
            "horsies_node_downstream_child_graph",
            "horsies_notify_run_status_change",
            "horsies_run_apply_recovery_limit",
            "horsies_run_args_from_entries",
            "horsies_run_args_from_index",
            "horsies_run_audit_claim_renew",
            "horsies_run_cancel",
            "horsies_run_child_finish",
            "horsies_run_child_node_result",
            "horsies_run_child_start",
            "horsies_run_child_start_rows",
            "horsies_run_child_starts_defer",
            "horsies_run_claimed_tasks_settle",
            "horsies_run_err_slot",
            "horsies_run_execution_refusal",
            "horsies_run_expire_paused",
            "horsies_run_explicit_output",
            "horsies_run_fail_orphaned",
            "horsies_run_fail_unbuildable",
            "horsies_run_failure_error",
            "horsies_run_json_breaks_strict_rules",
            "horsies_run_json_int",
            "horsies_run_json_or_null",
            "horsies_run_json_type_name",
            "horsies_run_move_descendants",
            "horsies_run_node_apply",
            "horsies_run_node_finish",
            "horsies_run_node_reevaluate",
            "horsies_run_node_tasks_insert",
            "horsies_run_nodes_enqueue_ready",
            "horsies_run_options_json",
            "horsies_run_outcome_row",
            "horsies_run_output_error_data",
            "horsies_run_pause",
            "horsies_run_phase2_record_raise",
            "horsies_run_phase2_recover",
            "horsies_run_phase2_source",
            "horsies_run_policy_indices_cause",
            "horsies_run_progress",
            "horsies_run_promote",
            "horsies_run_promote_and_complete",
            "horsies_run_promote_level",
            "horsies_run_python_str_list",
            "horsies_run_record_failure",
            "horsies_run_recover_completion",
            "horsies_run_recovery_audit_page",
            "horsies_run_recovery_record_raise",
            "horsies_run_require",
            "horsies_run_result_kind",
            "horsies_run_resume",
            "horsies_run_retry_code_entries",
            "horsies_run_retry_codes_plain",
            "horsies_run_retry_interval_entries",
            "horsies_run_retry_policy_entries",
            "horsies_run_retry_policy_refusal",
            "horsies_run_retry_policy_value_error",
            "horsies_run_settle_ended_node",
            "horsies_run_source_value",
            "horsies_run_start",
            "horsies_run_start_advance",
            "horsies_run_start_check",
            "horsies_run_start_child_row",
            "horsies_run_start_failed_node",
            "horsies_run_start_nodes",
            "horsies_run_start_top_row",
            "horsies_run_start_tree",
            "horsies_run_success_cases",
            "horsies_run_task_input",
            "horsies_run_task_node_refusal",
            "horsies_run_task_options_refusal",
            "horsies_run_task_stop_before_start",
            "horsies_run_tree_check",
            "horsies_run_try_complete",
            "horsies_run_unbuildable_nodes",
            "horsies_run_unreadable_result_cause",
        ],
        dropped_functions: &[
            "horsies_abandon_nodes_of_paused_workflows",
            "horsies_cancel_nodes_of_cancelled_workflow",
            "horsies_cancelled_runs",
            "horsies_find_non_runnable_workflow_tasks",
            "horsies_finish_workflow_success",
            "horsies_monitoring_workflow_node",
            "horsies_monitoring_workflow_run",
            "horsies_monitoring_workflow_runs",
            "horsies_node_downstream_subworkflow",
            "horsies_notify_workflow_status_change",
            "horsies_run_claim_states",
            "horsies_workflow_apply_recovery_limit",
            "horsies_workflow_args_from_entries",
            "horsies_workflow_args_from_index",
            "horsies_workflow_audit_claim_renew",
            "horsies_workflow_cancel",
            "horsies_workflow_child_finish",
            "horsies_workflow_child_node_result",
            "horsies_workflow_child_start",
            "horsies_workflow_child_start_rows",
            "horsies_workflow_child_starts_defer",
            "horsies_workflow_claimed_tasks_settle",
            "horsies_workflow_err_slot",
            "horsies_workflow_execution_refusal",
            "horsies_workflow_expire_paused",
            "horsies_workflow_explicit_output",
            "horsies_workflow_fail_orphaned",
            "horsies_workflow_fail_unbuildable",
            "horsies_workflow_failure_error",
            "horsies_workflow_json_breaks_strict_rules",
            "horsies_workflow_json_int",
            "horsies_workflow_json_or_null",
            "horsies_workflow_json_type_name",
            "horsies_workflow_move_descendants",
            "horsies_workflow_node_apply",
            "horsies_workflow_node_finish",
            "horsies_workflow_node_reevaluate",
            "horsies_workflow_node_tasks_insert",
            "horsies_workflow_nodes_enqueue_ready",
            "horsies_workflow_options_json",
            "horsies_workflow_outcome_row",
            "horsies_workflow_output_error_data",
            "horsies_workflow_pause",
            "horsies_workflow_phase2_record_raise",
            "horsies_workflow_phase2_recover",
            "horsies_workflow_phase2_source",
            "horsies_workflow_policy_indices_cause",
            "horsies_workflow_progress",
            "horsies_workflow_promote",
            "horsies_workflow_promote_and_complete",
            "horsies_workflow_promote_level",
            "horsies_workflow_python_str_list",
            "horsies_workflow_record_failure",
            "horsies_workflow_recover_completion",
            "horsies_workflow_recovery_audit_page",
            "horsies_workflow_recovery_record_raise",
            "horsies_workflow_require",
            "horsies_workflow_result_kind",
            "horsies_workflow_resume",
            "horsies_workflow_retry_code_entries",
            "horsies_workflow_retry_codes_plain",
            "horsies_workflow_retry_interval_entries",
            "horsies_workflow_retry_policy_entries",
            "horsies_workflow_retry_policy_refusal",
            "horsies_workflow_retry_policy_value_error",
            "horsies_workflow_settle_ended_node",
            "horsies_workflow_source_value",
            "horsies_workflow_start",
            "horsies_workflow_start_advance",
            "horsies_workflow_start_check",
            "horsies_workflow_start_child_row",
            "horsies_workflow_start_failed_node",
            "horsies_workflow_start_nodes",
            "horsies_workflow_start_top_row",
            "horsies_workflow_start_tree",
            "horsies_workflow_success_cases",
            "horsies_workflow_task_input",
            "horsies_workflow_task_node_refusal",
            "horsies_workflow_task_options_refusal",
            "horsies_workflow_task_stop_before_start",
            "horsies_workflow_tree_check",
            "horsies_workflow_try_complete",
            "horsies_workflow_unbuildable_nodes",
            "horsies_workflow_unreadable_result_cause",
        ],
    },
    // The task origin: each function whose result columns or parameters
    // change is dropped and created again under its name, and the functions
    // of the stored-code and stored-key rewrites are created and dropped
    // inside the migration, so none is in either list.
    MigrationObjects {
        version: TASK_ORIGIN_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
    // The failure tolerance ONLY: the start functions and the monitoring run
    // read are dropped and created again under their names; the list check
    // of the tree check is new.
    MigrationObjects {
        version: ALLOW_FAILED_ONLY_MIGRATION_VERSION,
        added_tables: &[],
        dropped_tables: &[],
        added_functions: &["horsies_run_is_ascending_index_list"],
        dropped_functions: &[],
    },
    // The run action records: the action entries of a run and the action
    // declarations of the nodes are new tables; horsies_run_cancel is
    // replaced in place under its name, and the start functions are dropped
    // and created again under their names.
    MigrationObjects {
        version: RUN_ACTION_RECORDS_MIGRATION_VERSION,
        added_tables: &["horsies_graph_node_actions", "horsies_run_actions"],
        dropped_tables: &[],
        added_functions: &[],
        dropped_functions: &[],
    },
];

/// The kind of object that [`chain_names`] collects.
#[derive(Clone, Copy)]
enum ObjectKind {
    Table,
    Function,
}

/// The names of `kind` in force after the whole chain: migration 1000, then
/// each later migration in order.
///
/// # Panics
///
/// When an entry adds a name that is already in force or drops one that is
/// not: the entry is wrong.
fn chain_names(kind: ObjectKind) -> HashSet<String> {
    let mut names: HashSet<String> = HashSet::new();
    for migration in std::iter::once(&BASELINE_OBJECTS).chain(LATER_MIGRATION_OBJECTS.iter()) {
        let (added, dropped): (&[&str], &[&str]) = match kind {
            ObjectKind::Table => (migration.added_tables, migration.dropped_tables),
            ObjectKind::Function => (migration.added_functions, migration.dropped_functions),
        };
        for name in dropped {
            assert!(
                names.remove(*name),
                "migration {} drops {name}, which is not in force",
                migration.version,
            );
        }
        for name in added {
            assert!(
                names.insert((*name).to_owned()),
                "migration {} adds {name}, which is already in force",
                migration.version,
            );
        }
    }
    names
}

const TABLES_SQL: &str = r"
    SELECT c.relname
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = current_schema()
      AND c.relkind IN ('r', 'p')
      AND c.relname LIKE 'horsies\_%'
";

const FUNCTIONS_SQL: &str = r"
    SELECT p.proname
    FROM pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = current_schema()
      AND p.proname LIKE 'horsies\_%'
";

const MOVE_SIGNATURES_SQL: &str = "
    SELECT p.oid::regprocedure::text
    FROM pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = current_schema()
      AND p.proname = 'horsies_move_task_to_history'
";

const SEED_ROWS_SQL: &str = "
    SELECT
        (SELECT array_agg(version) FROM horsies_schema_version),
        (SELECT array_agg(class_key || ':' || class_kind) FROM horsies_retention_classes),
        (SELECT array_agg(leaf_name) FROM horsies_task_history_leaf_catalog),
        (SELECT array_agg(scan_name ORDER BY scan_name) FROM horsies_recovery_scan_cursors),
        (SELECT count(*) FROM horsies_migrations),
        (SELECT count(*) FROM horsies_client_family)
";

const LEAF_ROW_SQL: &str = "
    INSERT INTO horsies_task_history_leaf_catalog (
        leaf_name, class_key, lower_bound_kind, lower_anchor, upper_anchor, index_schema_version,
        created_at, detached_at, dropped_at
    ) VALUES ($1, 'forever', $2, $3, $4, 1, now(), NULL, NULL)
";

const MANIFEST_ROW_SQL: &str = "
    INSERT INTO horsies_task_lookup_manifest (
        leaf_name, probe_position, lower_bound_kind, lower_anchor, upper_anchor, published_at
    ) VALUES ($1, $2, $3, $4, $5, now())
";

const UPPER: &str = "2030-01-01T00:00:00+00:00";
const LOWER: &str = "2029-12-31T00:00:00+00:00";

const WORKFLOW_ROW_SQL: &str = "
    INSERT INTO horsies_runs (
        id, name, status, on_error, depth, root_run_id, sent_at, created_at, updated_at, form, build_stage
    ) VALUES (
        '0193e5c4-0000-7000-8000-000000000001', 'params_case', 'ACTIVE', 'fail', 0,
        '0193e5c4-0000-7000-8000-000000000001', now(), now(), now(), 'GRAPH', 'BUILT'
    )
";

/// Parameters: `$1` max_retries, `$2` execution, `$3` retention_class_key,
/// `$4` is_subworkflow, `$5` sub_workflow_params.
const NODE_ROW_SQL: &str = "
    INSERT INTO horsies_graph_nodes (downstream_child_graph,
        id, run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies,
        allow_failed_dependencies, join_type, max_retries, execution, retention_class_key, status,
        node_kind, child_input_given, created_at
    ) VALUES ('NONE',
        '0193e5c4-0000-7000-8000-000000000002', '0193e5c4-0000-7000-8000-000000000001', 0, 'node_0',
        'params.case', '{}', 'default', 100, '{}', 'NONE', 'all', $1, $2,
        $3, 'PENDING', CASE WHEN $4 THEN 'CHILD_GRAPH' ELSE 'TASK' END, $5, now()
    )
";

/// Parameter: `$1` downstream_subworkflow.
const DOWNSTREAM_NODE_SQL: &str = "
    INSERT INTO horsies_graph_nodes (
        id, run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies,
        allow_failed_dependencies, join_type, max_retries, execution, retention_class_key, downstream_child_graph,
        status, node_kind, created_at
    ) VALUES (
        '0193e5c4-0000-7000-8000-000000000002', '0193e5c4-0000-7000-8000-000000000001', 0, 'node_0',
        'downstream.case', '{}', 'default', 100, '{}', 'NONE', 'all', 0, 'ISOLATED', 'forever',
        $1, 'PENDING', 'TASK', now()
    )
";

const FOREVER_LEAF_SQL: &str = "
    SELECT pg_get_expr(c.relpartbound, c.oid), l.lower_bound_kind, l.lower_anchor IS NULL
    FROM pg_class c
    JOIN horsies_task_history_leaf_catalog l ON l.leaf_name = c.relname
    WHERE c.relname = 'horsies_task_history_forever_open'
";

/// Parameters: `$1` id, `$2` status.
const TASK_ROW_SQL: &str = "
    INSERT INTO horsies_tasks (
        id, task_name, queue_name, priority, input, task_options, execution, retention_class_key,
        sent_at, created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest,
        status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at,
        finalizing_at, finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name,
        retry_count, max_retries, next_retry_at, good_until, task_origin, updated_at,
        retain_rerun_input, rerun_of_task_id, rerun_root_task_id
    ) VALUES (
        $1, 'notify.task', 'default', 100, '{}', NULL, 'ISOLATED', 'forever',
        now(), now(), 1, sha256('x'::bytea), NULL,
        CAST($2 AS varchar), now(),
        CASE WHEN CAST($2 AS varchar) = 'PENDING' THEN NULL ELSE now() END,
        CASE WHEN CAST($2 AS varchar) = 'PENDING' THEN NULL ELSE 'w1' END,
        CASE WHEN CAST($2 AS varchar) = 'CLAIMED' THEN now() + interval '1 minute' END,
        CASE WHEN CAST($2 AS varchar) = 'RUNNING' THEN now() END,
        NULL, NULL,
        CASE WHEN CAST($2 AS varchar) = 'RUNNING' THEN 1 END,
        CASE WHEN CAST($2 AS varchar) = 'RUNNING' THEN 'host' END,
        CASE WHEN CAST($2 AS varchar) = 'RUNNING' THEN 'proc' END,
        0, 0, NULL, NULL, 'PLAIN', now(), FALSE, NULL, NULL
    )
";

const INSERT_CHANNELS: [&str; 3] = ["task_new", "task_queue_default", "horsies_task_status"];

/// The time the session waits for the notifications of the insert.
const NOTIFY_WAIT: Duration = Duration::from_millis(500);

const TASK_ID: &str = "00000000-0000-7000-8000-0000000000c1";

/// The first column of each row of `query`, as a set.
async fn names(client: &Client, query: &str) -> HashSet<String> {
    client
        .query(query, &[])
        .await
        .unwrap_or_else(|error| panic!("{query}: {}", describe(&error)))
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect()
}

fn expected(names: &[&str]) -> HashSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

fn timestamp(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .expect("a fixed RFC 3339 time")
        .with_timezone(&Utc)
}

async fn run(client: &Client, statement: &str) {
    client
        .batch_execute(statement)
        .await
        .unwrap_or_else(|error| panic!("{statement}: {}", describe(&error)));
}

/// Asserts that `outcome` failed with `state` and, when one is named, on
/// `constraint`.
fn assert_refused(
    outcome: Result<u64, tokio_postgres::Error>,
    state: &SqlState,
    constraint: Option<&str>,
    case: &str,
) {
    let error = outcome.expect_err(case);
    let database_error = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{case}: not a server error: {error}"));
    assert_eq!(database_error.code(), state, "{case}: {}", describe(&error));
    match constraint {
        Some(name) => assert_eq!(database_error.constraint(), Some(name), "{case}"),
        None => {}
    }
}

#[test]
fn later_migration_objects_follow_the_migration_list() {
    let listed: Vec<i64> = LATER_MIGRATION_OBJECTS
        .iter()
        .map(|migration| migration.version)
        .collect();
    let chain: Vec<i64> = LATER_MIGRATION_FILES
        .iter()
        .map(|(version, _, _)| *version)
        .collect();
    assert_eq!(listed, chain);
}

#[tokio::test]
async fn migration_creates_the_baseline_tables() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    assert_eq!(
        names(session.client(), TABLES_SQL).await,
        chain_names(ObjectKind::Table)
    );
}

#[tokio::test]
async fn migration_creates_the_baseline_functions() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    assert_eq!(
        names(session.client(), FUNCTIONS_SQL).await,
        chain_names(ObjectKind::Function)
    );
}

#[tokio::test]
async fn the_single_move_has_one_signature_that_takes_the_locked_row() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    assert_eq!(
        names(session.client(), MOVE_SIGNATURES_SQL).await,
        expected(&["horsies_move_task_to_history(horsies_tasks,text,text,\
                    timestamp with time zone,text,text,text)"])
    );
}

#[tokio::test]
async fn migration_writes_the_seed_rows() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let row = session
        .client()
        .query_one(SEED_ROWS_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the seed rows: {}", describe(&error)));
    assert_eq!(row.get::<_, Vec<i32>>(0), vec![1000]);
    assert_eq!(row.get::<_, Vec<String>>(1), vec!["forever:FOREVER"]);
    assert_eq!(
        row.get::<_, Vec<String>>(2),
        vec!["horsies_task_history_forever_open"]
    );
    assert_eq!(
        row.get::<_, Vec<String>>(3),
        vec!["orphan_workflow_tasks", "running_workflows"]
    );
    assert_eq!(row.get::<_, i64>(4), 0);
    assert_eq!(row.get::<_, i64>(5), 0);
}

#[tokio::test]
async fn every_interim_function_runs_on_the_baseline_tables() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("baseline_function_calls.sql", FUNCTION_CALLS_SQL)
        .await;
}

/// One insert of a lower bound: its kind, its anchor, and the check it
/// violates, or `None` when the row is accepted.
struct LowerBoundCase {
    kind: &'static str,
    lower: Option<&'static str>,
    violated: Option<&'static str>,
}

/// The lower bound cases of a table whose pair check is `pair` and whose
/// order check is `ordered`.
fn lower_bound_cases(pair: &'static str, ordered: &'static str) -> [LowerBoundCase; 6] {
    [
        LowerBoundCase {
            kind: "OPEN",
            lower: None,
            violated: None,
        },
        LowerBoundCase {
            kind: "AT",
            lower: Some(LOWER),
            violated: None,
        },
        LowerBoundCase {
            kind: "OPEN",
            lower: Some(LOWER),
            violated: Some(pair),
        },
        LowerBoundCase {
            kind: "AT",
            lower: None,
            violated: Some(pair),
        },
        LowerBoundCase {
            kind: "ON",
            lower: None,
            violated: Some(pair),
        },
        LowerBoundCase {
            kind: "AT",
            lower: Some(UPPER),
            violated: Some(ordered),
        },
    ]
}

#[tokio::test]
async fn leaf_catalog_lower_bound_is_typed() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let upper = timestamp(UPPER);
    for case in lower_bound_cases(
        "horsies_task_history_leaf_catalog_lower_bound_pair",
        "horsies_task_history_leaf_catalog_bounds_ordered",
    ) {
        let label = format!("{} {:?}", case.kind, case.lower);
        let lower = case.lower.map(timestamp);
        run(client, "BEGIN").await;
        let inserted = client
            .execute(LEAF_ROW_SQL, &[&"leaf_case", &case.kind, &lower, &upper])
            .await;
        match case.violated {
            None => {
                let _rows =
                    inserted.unwrap_or_else(|error| panic!("{label}: {}", describe(&error)));
            }
            Some(constraint) => assert_refused(
                inserted,
                &SqlState::CHECK_VIOLATION,
                Some(constraint),
                &label,
            ),
        }
        run(client, "ROLLBACK").await;
    }
}

#[tokio::test]
async fn leaf_catalog_holds_one_open_leaf_per_class_and_upper_anchor() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let upper = timestamp(UPPER);
    let no_lower: Option<DateTime<Utc>> = None;
    run(client, "BEGIN").await;
    let _rows = client
        .execute(LEAF_ROW_SQL, &[&"leaf_first", &"OPEN", &no_lower, &upper])
        .await
        .unwrap_or_else(|error| panic!("insert the first leaf: {}", describe(&error)));
    let second = client
        .execute(LEAF_ROW_SQL, &[&"leaf_second", &"OPEN", &no_lower, &upper])
        .await;
    assert_refused(
        second,
        &SqlState::UNIQUE_VIOLATION,
        Some("horsies_task_history_leaf_catalog_open_interval_unique"),
        "a second open leaf",
    );
    run(client, "ROLLBACK").await;
}

#[tokio::test]
async fn manifest_lower_bound_is_typed() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let upper = timestamp(UPPER);
    for case in lower_bound_cases(
        "horsies_task_lookup_manifest_lower_bound_pair",
        "horsies_task_lookup_manifest_bounds_ordered",
    ) {
        let label = format!("{} {:?}", case.kind, case.lower);
        let lower = case.lower.map(timestamp);
        run(client, "BEGIN").await;
        let inserted = client
            .execute(
                MANIFEST_ROW_SQL,
                &[&"leaf_case", &0_i32, &case.kind, &lower, &upper],
            )
            .await;
        match case.violated {
            None => {
                let _rows =
                    inserted.unwrap_or_else(|error| panic!("{label}: {}", describe(&error)));
            }
            Some(constraint) => assert_refused(
                inserted,
                &SqlState::CHECK_VIOLATION,
                Some(constraint),
                &label,
            ),
        }
        run(client, "ROLLBACK").await;
    }
}

#[tokio::test]
async fn sub_workflow_params_are_set_exactly_on_sub_workflow_nodes() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let violated = Some("horsies_graph_nodes_child_input_given_by_kind");
    let cases: [(bool, Option<&str>, Option<&str>); 7] = [
        (false, None, None),
        (true, Some("NOT_GIVEN"), None),
        (true, Some("GIVEN"), None),
        (true, None, violated),
        (true, Some("SOME"), violated),
        (false, Some("NOT_GIVEN"), violated),
        (false, Some("GIVEN"), violated),
    ];
    for (is_subworkflow, sub_workflow_params, violated) in cases {
        let label = format!("{is_subworkflow} {sub_workflow_params:?}");
        // The task facts follow the node kind, so only the params CHECK decides.
        let (max_retries, execution, retention_class_key) = match is_subworkflow {
            true => (None, None, None),
            false => (Some(0_i32), Some("ISOLATED"), Some("forever")),
        };
        run(client, "BEGIN").await;
        run(client, WORKFLOW_ROW_SQL).await;
        let inserted = client
            .execute(
                NODE_ROW_SQL,
                &[
                    &max_retries,
                    &execution,
                    &retention_class_key,
                    &is_subworkflow,
                    &sub_workflow_params,
                ],
            )
            .await;
        match violated {
            None => {
                let _rows =
                    inserted.unwrap_or_else(|error| panic!("{label}: {}", describe(&error)));
            }
            Some(constraint) => assert_refused(
                inserted,
                &SqlState::CHECK_VIOLATION,
                Some(constraint),
                &label,
            ),
        }
        run(client, "ROLLBACK").await;
    }
}

#[tokio::test]
async fn downstream_subworkflow_is_one_of_two_named_values() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let cases: [(Option<&str>, Option<SqlState>); 4] = [
        (Some("NONE"), None),
        (Some("REACHABLE"), None),
        (Some("SOME"), Some(SqlState::CHECK_VIOLATION)),
        (None, Some(SqlState::NOT_NULL_VIOLATION)),
    ];
    for (downstream_subworkflow, violation) in cases {
        let label = format!("{downstream_subworkflow:?}");
        run(client, "BEGIN").await;
        run(client, WORKFLOW_ROW_SQL).await;
        let inserted = client
            .execute(DOWNSTREAM_NODE_SQL, &[&downstream_subworkflow])
            .await;
        match violation {
            None => {
                let _rows =
                    inserted.unwrap_or_else(|error| panic!("{label}: {}", describe(&error)));
            }
            Some(state) => assert_refused(inserted, &state, None, &label),
        }
        run(client, "ROLLBACK").await;
    }
}

#[tokio::test]
async fn forever_leaf_starts_at_minvalue_with_an_open_catalog_bound() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    run(client, "SET TimeZone = 'UTC'").await;
    let row = client
        .query_one(FOREVER_LEAF_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the forever leaf: {}", describe(&error)));
    assert_eq!(
        row.get::<_, String>(0),
        "FOR VALUES FROM (MINVALUE) TO ('9999-01-01 00:00:00+00')"
    );
    assert_eq!(row.get::<_, String>(1), "OPEN");
    assert!(row.get::<_, bool>(2));
}

/// The rows that the shape cases need: a GRAPH run and its TASK node 0.
const SHAPE_SETUP: [&str; 2] = [
    r#"INSERT INTO horsies_runs (id, name, status, on_error, depth, root_run_id, sent_at, created_at,
            updated_at, form, build_stage) VALUES ('00000000-0000-4000-8000-00000000d001', 'shape.run',
            'ACTIVE', 'fail', 0, '00000000-0000-4000-8000-00000000d001', now(), now(), now(), 'GRAPH',
            'BUILT')"#,
    r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 0, 'n0', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, 0, 'ISOLATED', 'forever', 'NONE',
            'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
];

/// One statement per forbidden combination of the run table shapes, with the CHECK that refuses it.
const SHAPE_REFUSALS: [(&str, &str, &str); 45] = [
    (
        "a blocked reason on a run that is not BLOCKED",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT',
            'RECORD_UNREADABLE', NULL, NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_blocked_reason_by_state",
    ),
    (
        "a BLOCKED run with no reason",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'BLOCKED', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, '{}',
            NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_blocked_reason_by_state",
    ),
    (
        "an unknown blocked reason",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'BLOCKED', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT',
            'NO_SUCH_REASON', '{}', NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_blocked_reason_known",
    ),
    (
        "a blocked detail on a run that is not BLOCKED",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, '{}',
            NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_blocked_detail_by_state",
    ),
    (
        "a BLOCKED run with no detail",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'BLOCKED', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT',
            'RECORD_UNREADABLE', NULL, NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_blocked_detail_by_state",
    ),
    (
        "an intended end on an ACTIVE run",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, NULL,
            'FAILED', NULL, NULL, NULL, NULL)"#,
        "horsies_runs_intended_end_by_state",
    ),
    (
        "the actions phase with no intended end",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'RUNNING_IF_NOT_COMPLETE_ACTIONS', 'fail', NULL, 0, now(), now(), now(), 'GRAPH',
            'BUILT', NULL, NULL, NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_intended_end_by_state",
    ),
    (
        "a failed action block with no intended end",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'BLOCKED', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT',
            'IF_NOT_COMPLETE_ACTION_FAILED', '{}', NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_intended_end_by_state",
    ),
    (
        "an intended end on a block of another reason",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'BLOCKED', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT',
            'RECORD_UNREADABLE', '{}', 'FAILED', NULL, NULL, NULL, NULL)"#,
        "horsies_runs_intended_end_by_state",
    ),
    (
        "an unknown intended end",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'RUNNING_IF_NOT_COMPLETE_ACTIONS', 'fail', NULL, 0, now(), now(), now(), 'GRAPH',
            'BUILT', NULL, NULL, 'COMPLETED', NULL, NULL, NULL, NULL)"#,
        "horsies_runs_intended_end_known",
    ),
    (
        "an unknown form",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'TREE', 'BUILT', NULL, NULL, NULL,
            NULL, NULL, NULL, NULL)"#,
        "horsies_runs_form_known",
    ),
    (
        "a build stage on a run whose form is not GRAPH",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'DURABLE', 'BUILT', NULL, NULL,
            NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_graph_facts_by_form",
    ),
    (
        "a success policy on a run whose form is not GRAPH",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', '{}', 0, now(), now(), now(), 'DURABLE', NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL)"#,
        "horsies_runs_graph_facts_by_form",
    ),
    (
        "a GRAPH run with no build stage",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL)"#,
        "horsies_runs_graph_facts_by_form",
    ),
    (
        "an unknown build stage",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILDING', NULL, NULL,
            NULL, NULL, NULL, NULL, NULL)"#,
        "horsies_runs_build_stage_known",
    ),
    (
        "a run key over RUN_KEY_MAX_BYTES",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, NULL,
            NULL, repeat('k', 1281), NULL, NULL, NULL)"#,
        "horsies_runs_run_key_length",
    ),
    (
        "a concurrency scope over RUN_KEY_MAX_BYTES",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, NULL,
            NULL, NULL, repeat(chr(233), 641), NULL, NULL)"#,
        "horsies_runs_concurrency_scope_length",
    ),
    (
        "a start input with no digest",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, NULL,
            NULL, NULL, NULL, '{}', NULL)"#,
        "horsies_runs_start_input_pair",
    ),
    (
        "a start input digest that is not 32 bytes",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, NULL,
            NULL, NULL, NULL, '{}', '\x00'::bytea)"#,
        "horsies_runs_start_input_pair",
    ),
    (
        "an unknown node kind",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'WAIT', NULL,
            NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_node_kind_known",
    ),
    (
        "task facts on a SLEEP node",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, 0, 'ISOLATED', 'forever', 'NONE', 'PENDING',
            'SLEEP', NULL, NULL, interval '1 hour', NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_task_facts_by_kind",
    ),
    (
        "a task name on a SLEEP node",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING',
            'SLEEP', NULL, NULL, interval '1 hour', NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_task_columns_by_kind",
    ),
    (
        "a TASK node with no task name",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, 0, 'ISOLATED', 'forever', 'NONE', 'PENDING',
            'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_task_columns_by_kind",
    ),
    (
        "a SLEEP node with a duration and an instant",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SLEEP', NULL,
            NULL, interval '1 hour', now(), NULL, NULL, now())"#,
        "horsies_graph_nodes_sleep_facts_by_kind",
    ),
    (
        "a SLEEP node with neither a duration nor an instant",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SLEEP', NULL,
            NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_sleep_facts_by_kind",
    ),
    (
        "a sleep duration on a TASK node",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, 0, 'ISOLATED', 'forever', 'NONE',
            'PENDING', 'TASK', NULL, NULL, interval '1 hour', NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_sleep_facts_by_kind",
    ),
    (
        "a SIGNAL_WAIT node with no timeout",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SIGNAL_WAIT',
            NULL, NULL, NULL, NULL, 'approval', NULL, now())"#,
        "horsies_graph_nodes_signal_facts_by_kind",
    ),
    (
        "a signal type on a TASK node",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, 0, 'ISOLATED', 'forever', 'NONE',
            'PENDING', 'TASK', NULL, NULL, NULL, NULL, 'approval', NULL, now())"#,
        "horsies_graph_nodes_signal_facts_by_kind",
    ),
    (
        "a publish status key on a SLEEP node",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SLEEP', NULL,
            'progress', interval '1 hour', NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_publish_status_key_by_kind",
    ),
    (
        "an unknown failure tolerance",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'SOME', NULL, 'all', NULL, 0, 'ISOLATED', 'forever', 'NONE',
            'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_allow_failed_dependencies_known",
    ),
    (
        "ONLY with no list",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'ONLY', NULL, 'all', NULL, 0, 'ISOLATED', 'forever', 'NONE',
            'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_failed_dependency_indices_by_tolerance",
    ),
    (
        "ONLY with an empty list",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'ONLY', '{}'::integer[], 'all', NULL, 0, 'ISOLATED', 'forever',
            'NONE', 'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_failed_dependency_indices_by_tolerance",
    ),
    (
        "a list on ALL",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'ALL', '{0}'::integer[], 'all', NULL, 0, 'ISOLATED', 'forever',
            'NONE', 'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_failed_dependency_indices_by_tolerance",
    ),
    (
        "an ONLY list on join any",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{0}', NULL, NULL, 'ONLY', '{0}'::integer[], 'any', NULL, 0, 'ISOLATED',
            'forever', 'NONE', 'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_allow_failed_only_on_join_all",
    ),
    (
        "an ONLY list that names a node outside the dependencies",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{0}', NULL, NULL, 'ONLY', '{1}'::integer[], 'all', NULL, 0, 'ISOLATED',
            'forever', 'NONE', 'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_failed_dependency_indices_by_tolerance",
    ),
    (
        "an ONLY list of two dimensions",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', 'line.task', '{}',
            'default', 50, '{0}', NULL, NULL, 'ONLY', '{{0}}'::integer[], 'all', NULL, 0, 'ISOLATED',
            'forever', 'NONE', 'PENDING', 'TASK', NULL, NULL, NULL, NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_failed_dependency_indices_by_tolerance",
    ),
    (
        "an args_from map on a SLEEP node",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', '{"count": 0}'::jsonb, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE',
            'PENDING', 'SLEEP', NULL, NULL, interval '1 hour', NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_task_columns_by_kind",
    ),
    (
        "a context_from list on a SIGNAL_WAIT node",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, ARRAY['n0'], 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING',
            'SIGNAL_WAIT', NULL, NULL, NULL, NULL, 'approval', interval '1 day', now())"#,
        "horsies_graph_nodes_task_columns_by_kind",
    ),
    (
        "a SLEEP node with a duration of zero",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SLEEP', NULL,
            NULL, interval '0', NULL, NULL, NULL, now())"#,
        "horsies_graph_nodes_sleep_facts_by_kind",
    ),
    (
        "a SIGNAL_WAIT node with a timeout of zero",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SIGNAL_WAIT',
            NULL, NULL, NULL, NULL, 'approval', interval '0', now())"#,
        "horsies_graph_nodes_signal_facts_by_kind",
    ),
    (
        "a pending record of origin RUN_ACTION with a node row",
        r#"INSERT INTO horsies_run_phase2_pending (task_id, run_id, graph_node_row_id,
            terminalization_kind, recovery_source, history_class, history_anchor, history_schema_version,
            result_digest, quarantine_task_id, created_at, attempt_count, last_attempt_at,
            last_failure_class, task_origin) VALUES (gen_random_uuid(),
            '00000000-0000-4000-8000-00000000d001', (SELECT id FROM horsies_graph_nodes WHERE run_id =
            '00000000-0000-4000-8000-00000000d001' AND node_index = 0), 'COMPLETE_LOCKED', 'HISTORY',
            'forever', now(), 1, sha256(convert_to('{}', 'UTF8')), NULL, now(), 0, NULL, NULL, 'RUN_ACTION')"#,
        "horsies_run_phase2_pending_node_by_origin",
    ),
    (
        "a pending record of origin GRAPH_NODE with no node row",
        r#"INSERT INTO horsies_run_phase2_pending (task_id, run_id, graph_node_row_id,
            terminalization_kind, recovery_source, history_class, history_anchor, history_schema_version,
            result_digest, quarantine_task_id, created_at, attempt_count, last_attempt_at,
            last_failure_class, task_origin) VALUES (gen_random_uuid(),
            '00000000-0000-4000-8000-00000000d001', NULL, 'COMPLETE_LOCKED', 'HISTORY', 'forever', now(), 1,
            sha256(convert_to('{}', 'UTF8')), NULL, now(), 0, NULL, NULL, 'GRAPH_NODE')"#,
        "horsies_run_phase2_pending_node_by_origin",
    ),
    (
        "a pending record of an unknown origin",
        r#"INSERT INTO horsies_run_phase2_pending (task_id, run_id, graph_node_row_id,
            terminalization_kind, recovery_source, history_class, history_anchor, history_schema_version,
            result_digest, quarantine_task_id, created_at, attempt_count, last_attempt_at,
            last_failure_class, task_origin) VALUES (gen_random_uuid(),
            '00000000-0000-4000-8000-00000000d001', NULL, 'COMPLETE_LOCKED', 'HISTORY', 'forever', now(), 1,
            sha256(convert_to('{}', 'UTF8')), NULL, now(), 0, NULL, NULL, 'RUN_REACTION')"#,
        "horsies_run_phase2_pending_task_origin_known",
    ),
    (
        "a quarantine record of origin RUN_ACTION with a node row",
        r#"INSERT INTO horsies_run_phase2_quarantine (task_id, run_id, graph_node_row_id,
            terminalization_kind, terminal_at, retention_class_key, history_schema_version,
            result_envelope_version, result_payload, result_digest, quarantined_at, task_origin) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', (SELECT id FROM horsies_graph_nodes
            WHERE run_id = '00000000-0000-4000-8000-00000000d001' AND node_index = 0), 'FAIL_RUNNING',
            now(), 'forever', 1, 1, convert_to('{}', 'UTF8'), sha256(convert_to('{}', 'UTF8')), now(),
            'RUN_ACTION')"#,
        "horsies_run_phase2_quarantine_node_by_origin",
    ),
    (
        "a quarantine record of an unknown origin",
        r#"INSERT INTO horsies_run_phase2_quarantine (task_id, run_id, graph_node_row_id,
            terminalization_kind, terminal_at, retention_class_key, history_schema_version,
            result_envelope_version, result_payload, result_digest, quarantined_at, task_origin) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', NULL, 'FAIL_RUNNING', now(),
            'forever', 1, 1, convert_to('{}', 'UTF8'), sha256(convert_to('{}', 'UTF8')), now(),
            'RUN_REACTION')"#,
        "horsies_run_phase2_quarantine_task_origin_known",
    ),
];

/// Rows in the shape of each new state, form, kind and origin, which the CHECKs accept.
const SHAPE_ACCEPTED: [(&str, &str); 15] = [
    (
        "a BLOCKED run with its reason and its detail",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'BLOCKED', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT',
            'GRAPH_BUILDER_NOT_REGISTERED', '{}', NULL, NULL, NULL, NULL, NULL)"#,
    ),
    (
        "a failed action block with its intended end",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest, cancel_task_policy,
            cancel_actions) VALUES (gen_random_uuid(),
            'shape.case', 'BLOCKED', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT',
            'IF_NOT_COMPLETE_ACTION_FAILED', '{}', 'CANCELLED', NULL, NULL, NULL, NULL,
            'PENDING_OR_CLAIMED_ONLY', 'RUN_IF_NOT_COMPLETE_ACTIONS')"#,
    ),
    (
        "the actions phase with its intended end",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'RUNNING_IF_NOT_COMPLETE_ACTIONS', 'fail', NULL, 0, now(), now(), now(), 'GRAPH',
            'BUILT', NULL, NULL, 'EXPIRED', NULL, NULL, NULL, NULL)"#,
    ),
    (
        "a GRAPH run that awaits its build",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'AWAITING_BUILD', NULL,
            NULL, NULL, NULL, NULL, NULL, NULL)"#,
    ),
    (
        "a DURABLE run with no graph fact",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'DURABLE', NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL)"#,
    ),
    (
        "a run key and a concurrency scope of RUN_KEY_MAX_BYTES",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, NULL,
            NULL, repeat('k', 1280), repeat(chr(233), 640), NULL, NULL)"#,
    ),
    (
        "a start input with its digest",
        r#"INSERT INTO horsies_runs (id, name, status, on_error, success_policy, depth, sent_at,
            created_at, updated_at, form, build_stage, blocked_reason, blocked_detail, intended_end,
            run_key, concurrency_scope, start_input, start_input_digest) VALUES (gen_random_uuid(),
            'shape.case', 'ACTIVE', 'fail', NULL, 0, now(), now(), now(), 'GRAPH', 'BUILT', NULL, NULL,
            NULL, NULL, NULL, '{}', sha256(convert_to('{}', 'UTF8')))"#,
    ),
    (
        "a SLEEP node with a duration",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 1, 'n1', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SLEEP', NULL,
            NULL, interval '1 hour', NULL, NULL, NULL, now())"#,
    ),
    (
        "a SLEEP node with an instant",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 2, 'n2', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SLEEP', NULL,
            NULL, NULL, now(), NULL, NULL, now())"#,
    ),
    (
        "a SIGNAL_WAIT node with its type and its timeout",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 3, 'n3', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SIGNAL_WAIT',
            NULL, NULL, NULL, NULL, 'approval', interval '1 day', now())"#,
    ),
    (
        "a TASK node with ONLY and its list on join all",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 4, 'n4', 'line.task', '{}',
            'default', 50, '{0}', NULL, NULL, 'ONLY', '{0}'::integer[], 'all', NULL, 0, 'ISOLATED',
            'forever', 'NONE', 'PENDING', 'TASK', NULL, 'progress', NULL, NULL, NULL, NULL, now())"#,
    ),
    (
        "a CHILD_GRAPH node with a publish status key",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 5, 'n5', 'line.task', '{}',
            'default', 50, '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING',
            'CHILD_GRAPH', 'NOT_GIVEN', 'progress', NULL, NULL, NULL, NULL, now())"#,
    ),
    (
        "a SIGNAL_WAIT node with a publish status key",
        r#"INSERT INTO horsies_graph_nodes (id, run_id, node_index, node_id, task_name, input, queue_name,
            priority, dependencies, args_from, context_from, allow_failed_dependencies,
            allow_failed_dependency_indices, join_type, min_success, max_retries, execution,
            retention_class_key, downstream_child_graph, status, node_kind, child_input_given,
            publish_status_key, sleep_duration, sleep_until, signal_type, signal_timeout, created_at) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', 6, 'n6', NULL, NULL, NULL, NULL,
            '{}', NULL, NULL, 'NONE', NULL, 'all', NULL, NULL, NULL, NULL, 'NONE', 'PENDING', 'SIGNAL_WAIT',
            NULL, 'progress', NULL, NULL, 'approval', interval '1 day', now())"#,
    ),
    (
        "a pending record of origin RUN_ACTION with no node row",
        r#"INSERT INTO horsies_run_phase2_pending (task_id, run_id, graph_node_row_id,
            terminalization_kind, recovery_source, history_class, history_anchor, history_schema_version,
            result_digest, quarantine_task_id, created_at, attempt_count, last_attempt_at,
            last_failure_class, task_origin) VALUES (gen_random_uuid(),
            '00000000-0000-4000-8000-00000000d001', NULL, 'COMPLETE_LOCKED', 'HISTORY', 'forever', now(), 1,
            sha256(convert_to('{}', 'UTF8')), NULL, now(), 0, NULL, NULL, 'RUN_ACTION')"#,
    ),
    (
        "a quarantine record of origin QUEUED_STEP with no node row",
        r#"INSERT INTO horsies_run_phase2_quarantine (task_id, run_id, graph_node_row_id,
            terminalization_kind, terminal_at, retention_class_key, history_schema_version,
            result_envelope_version, result_payload, result_digest, quarantined_at, task_origin) VALUES
            (gen_random_uuid(), '00000000-0000-4000-8000-00000000d001', NULL, 'FAIL_RUNNING', now(),
            'forever', 1, 1, convert_to('{}', 'UTF8'), sha256(convert_to('{}', 'UTF8')), now(),
            'QUEUED_STEP')"#,
    ),
];

/// The longest run key and the longest concurrency scope, in bytes. The refusal cases go one byte over it; the
/// accepted case holds it exactly, the scope in two-byte characters.
const RUN_KEY_MAX_BYTES: usize = 1_280;

/// Each forbidden combination of the run facts, the node facts and the phase-2 records is refused by its own CHECK,
/// and a row in the shape of each new state, form, node kind and record origin is accepted.
#[tokio::test]
async fn the_run_tables_refuse_each_forbidden_combination_by_its_own_check() {
    let database = BaselineDatabase::create(&SHAPE_SETUP).await;
    let session = database.session().await;
    let client = session.client();
    for (case, statement, constraint) in SHAPE_REFUSALS {
        run(client, "BEGIN").await;
        let outcome = client.execute(statement, &[]).await;
        assert_refused(outcome, &SqlState::CHECK_VIOLATION, Some(constraint), case);
        run(client, "ROLLBACK").await;
    }
    for (case, statement) in SHAPE_ACCEPTED {
        run(client, "BEGIN").await;
        let _rows = client
            .execute(statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{case}: {}", describe(&error)));
        run(client, "ROLLBACK").await;
    }
}

/// The CHECKs of the run key and of the concurrency scope bound each at [`RUN_KEY_MAX_BYTES`] bytes.
#[tokio::test]
async fn the_run_key_and_the_concurrency_scope_are_bound_at_run_key_max_bytes() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    for (constraint, column) in [
        ("horsies_runs_run_key_length", "run_key"),
        ("horsies_runs_concurrency_scope_length", "concurrency_scope"),
    ] {
        let definition: String = client
            .query_one(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint
                 WHERE conrelid = 'horsies_runs'::regclass AND conname = $1",
                &[&constraint],
            )
            .await
            .unwrap_or_else(|error| panic!("{constraint}: {}", describe(&error)))
            .get(0);
        assert_eq!(
            definition,
            format!("CHECK ((octet_length({column}) <= {RUN_KEY_MAX_BYTES}))"),
        );
    }
}

/// An ACTIVE GRAPH run with the given id, as the start writes it.
pub(super) const ACTIVE_RUN_SQL: &str = "
    INSERT INTO horsies_runs (
        id, name, status, on_error, depth, root_run_id, sent_at, created_at, updated_at, form, build_stage
    ) VALUES ($1, 'notice.run', 'ACTIVE', 'fail', 0, $1, now(), now(), now(), 'GRAPH', 'BUILT')
";

/// The run states that a status update can enter, each with the facts that the state needs and whether it is in
/// the done set of the `horsies_run_done` notice. BLOCKED is in the done set: a wait for the end of a run returns on
/// it. RUNNING_IF_NOT_COMPLETE_ACTIONS is not: the run has not reached its end.
const RUN_STATE_UPDATES: [(&str, &str, bool); 7] = [
    ("PAUSED", "status = 'PAUSED'", true),
    (
        "BLOCKED",
        "status = 'BLOCKED', blocked_reason = 'RECORD_UNREADABLE', blocked_detail = '{}'",
        true,
    ),
    (
        "RUNNING_IF_NOT_COMPLETE_ACTIONS",
        "status = 'RUNNING_IF_NOT_COMPLETE_ACTIONS', intended_end = 'FAILED'",
        false,
    ),
    (
        "COMPLETED",
        "status = 'COMPLETED', completed_at = now()",
        true,
    ),
    ("FAILED", "status = 'FAILED', completed_at = now()", true),
    (
        "CANCELLED",
        "status = 'CANCELLED', completed_at = now(), cancel_task_policy = 'PENDING_OR_CLAIMED_ONLY', \
         cancel_actions = 'SKIP_IF_NOT_COMPLETE_ACTIONS'",
        true,
    ),
    ("EXPIRED", "status = 'EXPIRED', completed_at = now()", true),
];

/// A status update of a run owes `horsies_run_done` with the run id when the new state is in the done set (the four
/// ends, PAUSED and BLOCKED), and no `horsies_run_done` for RUNNING_IF_NOT_COMPLETE_ACTIONS. The drain sends them.
#[tokio::test]
async fn a_run_status_update_sends_the_done_notice_for_blocked_and_each_end() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let runs: Vec<(Uuid, &str, bool)> = RUN_STATE_UPDATES
        .iter()
        .map(|(_, set, done)| (Uuid::new_v4(), *set, *done))
        .collect();
    for (id, _, _) in &runs {
        let _rows = client
            .execute(ACTIVE_RUN_SQL, &[id])
            .await
            .unwrap_or_else(|error| panic!("insert the run {id}: {}", describe(&error)));
    }
    run(client, &format!("LISTEN {RUN_DONE_CHANNEL}")).await;
    for ((state, _, _), (id, set, _)) in RUN_STATE_UPDATES.iter().zip(&runs) {
        let _rows = client
            .execute(
                &format!("UPDATE horsies_runs SET {set} WHERE id = $1"),
                &[id],
            )
            .await
            .unwrap_or_else(|error| panic!("{state}: {}", describe(&error)));
    }
    let _taken = session.drain_owed_notices().await;
    tokio::time::sleep(NOTIFY_WAIT).await;
    let expected: Vec<(String, String)> = runs
        .iter()
        .filter(|(_, _, done)| *done)
        .map(|(id, _, _)| (RUN_DONE_CHANNEL.to_owned(), id.to_string()))
        .collect();
    assert_eq!(session.take_notifications(), expected);
}

/// Every insert owes the status event; only a PENDING insert owes the
/// task_new and task_queue_<queue> wake. The drain sends them.
#[tokio::test]
async fn a_task_insert_wakes_its_queue_only_when_pending() {
    let pending = vec![
        ("task_new", TASK_ID),
        ("task_queue_default", "new"),
        ("horsies_task_status", TASK_ID),
    ];
    let status_only = vec![("horsies_task_status", TASK_ID)];
    let cases = [
        ("PENDING", pending),
        ("CLAIMED", status_only.clone()),
        ("RUNNING", status_only),
    ];
    let task_id = Uuid::parse_str(TASK_ID).expect("a fixed task id");
    for (status, expected) in cases {
        let database = BaselineDatabase::create(&[]).await;
        let session = database.session().await;
        let client = session.client();
        for channel in INSERT_CHANNELS {
            run(client, &format!("LISTEN {channel}")).await;
        }
        let _rows = client
            .execute(TASK_ROW_SQL, &[&task_id, &status])
            .await
            .unwrap_or_else(|error| panic!("{status}: {}", describe(&error)));
        let _taken = session.drain_owed_notices().await;
        tokio::time::sleep(NOTIFY_WAIT).await;
        let expected: Vec<(String, String)> = expected
            .into_iter()
            .map(|(channel, payload)| (channel.to_owned(), payload.to_owned()))
            .collect();
        assert_eq!(session.take_notifications(), expected, "{status}");
    }
}
