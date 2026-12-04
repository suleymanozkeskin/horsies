---
title: Database Schema
section: shared
summary: PostgreSQL tables for live tasks, the task-history archive, workflows, heartbeats, worker states, and schedules (migration chain 1000 to 1039).
related: [../../configuration/broker-config]
tags: [internals, database, schema, PostgreSQL, task-history]
---

## Schema Creation

The schema is a chain of migrations. Each migration runs in its own transaction, with its bookkeeping row. A first
install into an empty database runs migrations 1000 through 1012 in one transaction (step 2 below):

| Version | Files | Holds |
| ------- | ----- | ----- |
| 1000 | `core/baseline/*.sql`, run in name order as one text | The baseline schema (the files below) |
| 1001 | `core/migrations/1001_lifecycle_record.sql` | The phase record of each attempt: two columns on `horsies_tasks`, nine columns on `horsies_task_attempts`, the attempt writers that fill them, and attempt archive version 2. The events of each workflow run: the table `horsies_workflow_events` and the moves and workflow steps that write it |
| 1002 | `core/migrations/1002_workflow_start_command_fingerprint.sql` | The start command fingerprint of each top-level workflow: two columns and one `CHECK` on `horsies_workflows`, and the workflow start functions that write and compare it (`horsies_workflow_start`, `horsies_workflow_start_top_row`, `horsies_workflow_start_child_row`, `horsies_workflow_child_start`) |
| 1003 | `core/migrations/1003_attempt_cancelled.sql` | The cancel of a running task: the attempt outcome `CANCELLED` and the writer `CANCEL` in the two `CHECK`s of `horsies_task_attempts`, `horsies_cancel_task` (it writes the `CANCELLED` attempt of a `RUNNING` task and sends the cancel notice), and `horsies_cancelled_runs` (the read of a worker after a lost notice) |
| 1004 | `core/migrations/1004_worker_profile_name.sql` | The name of the worker profile in each worker snapshot: the column `profile_name` and one `CHECK` on `horsies_worker_states` |
| 1005 | `core/migrations/1005_claim_generation_by_status.sql` | The claim generation of a held task row: one `CHECK` on `horsies_tasks` (`horsies_tasks_claim_generation_by_status`) |
| 1006 | `core/migrations/1006_typescript_client_family.sql` | The client family `TYPESCRIPT`: the `CHECK` `horsies_client_family_family_known` admits `PYTHON`, `RUST` and `TYPESCRIPT` |
| 1007 | `core/migrations/1007_sub_workflow_failed_code.sql` | The code text `SUB_WORKFLOW_FAILED` in the two functions that write the error of a failed sub-workflow node (`horsies_task_error_envelope`, `horsies_workflow_child_node_result`) |
| 1008 | `core/migrations/1008_retry_policy_keys_and_custom_category.sql` | The retry policy keys `intervals_seconds` and `retry_for`: the four validation functions of the retry policy of a workflow node (`horsies_workflow_retry_interval_entries`, `horsies_workflow_retry_code_entries`, `horsies_workflow_retry_policy_entries`, `horsies_workflow_retry_policy_value_error`). The code category `CUSTOM`: the five monitoring functions that hold the category text (`horsies_monitoring_check_scope`, `horsies_monitoring_task_list`, `horsies_monitoring_task_facets`, `horsies_monitoring_task_stats`, `horsies_monitoring_task_breakdown`) |
| 1009 | `core/migrations/1009_outputless_plain_result.sql` | The stored result of a `COMPLETED` workflow with no output node: the plain envelope `{"__h_task_result__":true,"ok":null,"err":null}` (`horsies_workflow_try_complete`). The function `horsies_workflow_outputless_result` is dropped, and the result kind `OUTPUTLESS` is removed from `horsies_workflow_result_kind`, `horsies_workflow_err_slot` and `horsies_workflow_child_node_result` |
| 1010 | `core/migrations/1010_terminalization_miss_claim_generation.sql` | The miss classification of a terminal write fenced on its claim generation: `horsies_terminalization_miss` answers `LOST_CLAIM` when history holds an end of the same class from another claim generation or another worker. The function is replaced in place; no row is written |
| 1011 | `core/migrations/1011_run_claim_states.sql` | The claim state of each run that a worker holds: `horsies_run_claim_states` returns `HELD` (`NOT_STARTED`, `RUNNING` or `FINALIZING`), `ENDED_BY_THIS_CLAIM` (`IN_HISTORY`), `CANCELLED_BY_OPERATOR` (`CANCEL_ADMIN`) or `CLAIM_LOST` (`LIVE_AT_OTHER_CLAIM`, `IN_HISTORY` or `NOT_FOUND`) for each task id and claim generation. It writes nothing |
| 1012 | `core/migrations/1012_release_line.sql` | The release line: the table `horsies_release_line` (one row, with the record of a refused advance migration; the install writes it, settled at the line of the installing build, with the last migration it applies: `horsies_settle_first_line`), its write fence (`horsies_release_line_fence`; `horsies_release_line_fence_stage` reads the stage that the fence answers from) and its transitions (`horsies_request_line_advance`, `horsies_begin_line_migration`, `horsies_settle_line_advance`, `horsies_withdraw_line_advance`). Four nullable columns on `horsies_worker_liveness` (the worker's release line and bounds), written by `horsies_take_worker_liveness`, which now takes them and answers a closed text. `horsies_unheld_worker_owners` returns each owner's recorded regain bound. The producer functions `horsies_enqueue_task`, `horsies_fire_schedule`, `horsies_workflow_start`, `horsies_cancel_task`, `horsies_workflow_pause`, `horsies_workflow_resume` and `horsies_workflow_cancel` take the writer's release line as their last argument and refuse a line that the database does not admit (SQLSTATE `HR001` or `55H02`). `horsies_release_line_state` reads the stored line and whether an advance holds its holder lock; `horsies_release_line_stage` reads the stored line only (no `pg_locks` read), for the liveness probe of each worker. `horsies_end_worker_liveness` deletes the liveness row of a worker that holds its lock and owns no CLAIMED or RUNNING row (`ENDED`), and keeps it otherwise (`OWNS_ROWS`, `NOT_HELD`) |
| 1013 | `core/migrations/1013_installation.sql` | The installation id: the table `horsies_installation` (one row, an id from `gen_random_uuid()`) and its reset (`horsies_reset_installation`) |
| 1014 | `core/migrations/1014_key_horizon.sql` | The key horizon: `horsies_key_reservation_claim` and the CHECK `horsies_key_reservations_window_range` admit a reservation window up to 1825 days (the CHECK added `NOT VALID`) |
| 1015 | `core/migrations/1015_key_horizon_validate.sql` | Validates the CHECK `horsies_key_reservations_window_range` of 1014, in its own transaction |
| 1016 | `core/migrations/1016_release_unstarted_attempt.sql` | The release of an attempt whose child ran no task code: `horsies_release_unstarted_attempt` returns the row to `PENDING` in its class from `CLAIMED` (`RELEASED_CLAIMED`) or from `RUNNING` with no finalizing marker (`RELEASED_STARTED`) at the caller's owner and claim generation, with no attempt row and the retry count kept; any other row is `NOT_HELD` |
| 1017 | `core/migrations/1017_workflow_settle_ended_node.sql` | The settle of a `RUNNING` node of a `CANCELLED` or `EXPIRED` workflow: `horsies_workflow_settle_ended_node` writes the node `SKIPPED` when its task ended with a workflow-cancel kind (`SKIPPED_TASK_CANCELLED`, at the task's terminal time), its task's record is past retention (`SKIPPED_TASK_RECORD_ABSENT`), or its child workflow was `CANCELLED` or `EXPIRED` (`SKIPPED_CHILD_ENDED`); a `COMPLETED` or `FAILED` child gives the node the row of the parent advance (`CHILD_RESULT_APPLIED`); a live task, a live child or a phase-2 record leaves it unchanged. Replaced in place, same arguments and results: `horsies_workflow_phase2_record_raise` fails the node of a record at the attempt bound when its workflow has ended (limit outcome `WORKFLOW_ENDED`); `horsies_start_attempt` misses a task of an `EXPIRED` workflow with `WORKFLOW_EXPIRED`; `horsies_workflow_claimed_tasks_settle` and `horsies_workflow_task_stop_before_start` cancel a task of an `EXPIRED` workflow as one of a `CANCELLED` workflow |
| 1018 | `core/migrations/1018_start_refusal.sql` | The charge of a start refused for good: `horsies_finish_failed_attempt` gains the claimed-row rule `CHARGE` (a `CLAIMED` row of the caller's claim is charged as a `RUNNING` row is), and the new `horsies_charge_refused_start` records the identity of the worker that holds the claim on a `CLAIMED` row, then writes the attempt with the retry or the terminal failure. `horsies_release_unstarted_attempt` takes a fourth argument, the reclaim wait (the worker sends 1 s to 1.25 s): the released row gets `next_retry_at` = now + the wait and is not claimed before it; `enqueued_at` and the retry count are kept |
| 1019 | `core/migrations/1019_send_in.sql` | The send of a task in the caller's transaction: `horsies_send_in` (the release-line fence, then the installation id of the caller's handle, then the refusal of a command id that a task or an answer holds already with `23505`, then the retention class, then the send, each answer a returned row), the table `horsies_command_answers` (the answer of a key replay or a key conflict; it expires after the retention period of the send's class), `horsies_command_result` (the answer of a command: its answer row, else its task, else `NOT_RECORDED`) and `horsies_command_answer_cleanup`; `horsies_key_reservation_claim` reads a found reservation `FOR KEY SHARE` (it read it `FOR UPDATE`), so the end of the key's task does not wait for a transaction that replayed the key or was refused by it |
| 1020 | `core/migrations/1020_worker_capabilities.sql` | The capability of each live worker: the table `horsies_worker_capabilities` (one row per distinct set of registered task names, claimed queues and served execution classes, keyed by its SHA-256), and three columns on `horsies_worker_liveness` (`capability_hash`, `draining`, `lock_free_seen_at`). `horsies_take_worker_liveness` takes the capability and writes it with the generation. `horsies_mark_worker_draining` sets the drain flag. `horsies_release_unregistered_claims` returns claims of task names that the claiming worker does not register to the queue, with a reclaim delay, while a live worker that is not draining can run them, and answers `NO_CAPABLE_WORKER` otherwise. `horsies_claim`, `horsies_claim_plan` and `horsies_claim_candidates` take `p_skip_task_names`, the task names whose rows the pass neither plans nor takes. `horsies_forget_ended_worker_liveness` marks an ended worker at its first sweep, deletes its row after its regain bound, and deletes capabilities that no worker names |
| 1021 | `core/migrations/1021_rerun_in.sql` | The rerun of a terminal task in the caller's transaction, as a command whose id is the id of the new task: `horsies_rerun_in_read` (the release-line fence, then the installation id of the caller's handle, then the source read of `horsies_rerun_source_read`; it writes nothing), `horsies_rerun_in` (the new task with the lineage `RERUN` for an eligible source), `horsies_rerun_in_refusal` (the recorded refusal of a source) and `horsies_rerun_command_result` (the recorded answer of one rerun command, with the lineage of its task); each answer is a returned row. `horsies_command_answers` gets the nullable columns `answer_detail` and `source_task_id`, and its CHECK `horsies_command_answers_answer_shape` admits the answers of the kind `TASK_RERUN` (dropped and added again `NOT VALID`) |
| 1022 | `core/migrations/1022_rerun_in_validate.sql` | Validates the CHECK `horsies_command_answers_answer_shape` of 1021, in its own transaction |
| 1023 | `core/migrations/1023_history_leaf_detached.sql` | The leaf check of a move to history: `horsies_require_history_leaf` also refuses a leaf that is detached from its class partition, or whose detach is pending, with `55H01` (history leaf missing, retryable) before the insert, in place of the `23514` of partition routing. The function is replaced in place; no row is written |
| 1024 | `core/migrations/1024_advance_self_healing.sql` | An advance of the release line that recovers by itself: the nullable column `holder_free_seen_at` on `horsies_release_line` (the first read of a worker that found the advance request with no holder) and the CHECK `horsies_release_line_advance_records` (added `NOT VALID`). The record of the advance migration that the server refused with a permanent SQLSTATE (`migration_failed_at`, `migration_failed_version`, `migration_failed_sqlstate`, `migration_failure`) is part of the table of migration 1012. `horsies_release_line_records` reads both records. `horsies_withdraw_abandoned_line_advance` records the first read with no holder (`FIRST_SEEN_ABANDONED`), answers `WITHIN_GRACE` until the grace passed from it, then withdraws (`WITHDRAWN`); a live holder clears the record (`HOLDER_LIVE`). `horsies_record_line_migration_failure` records a refused migration while the advance migrates. Replaced in place, same arguments and results: `horsies_request_line_advance` (a request again clears the first read), `horsies_begin_line_migration` and `horsies_withdraw_line_advance` (clear it), `horsies_settle_line_advance` (clears the failure record) |
| 1025 | `core/migrations/1025_advance_self_healing_validate.sql` | Validates the CHECK `horsies_release_line_advance_records` of 1024, in its own transaction |
| 1026 | `core/migrations/1026_claim_local_taken.sql` | What is taken on the claiming worker, in the claim: `horsies_claim` takes `p_local_taken`, the slots or seats of each budget that are taken on the worker, and counts a budget as taken by the greater of it and the worker's rows in flight; `horsies_claim`, `horsies_claim_plan` and `horsies_claim_candidates` take `p_live_task_ids`, the tasks that a child of the worker runs or may still run, whose rows the pass neither plans nor takes |
| 1027 | `core/migrations/1027_commit_waits_for_replication.sql` | Each answer that reports an earlier commit and writes no row commits with a wait for synchronous replication: `horsies_commit_waits_for_replication` (new) writes one WAL record, a transactional logical decoding message with the prefix `horsies`, which takes the transaction id. PostgreSQL waits for the synchronous standbys at a commit only when the transaction wrote WAL, and WAL is one sequence, so that wait covers the earlier commit. It is called by `horsies_terminalization_miss` and `horsies_cancel_task` (a task with no live row), `horsies_workflow_node_apply` (no phase-2 record), `horsies_enqueue_task` (a repeated send found in history), `horsies_insert_task_rows` (an id that a live row holds), `horsies_command_result` and `horsies_rerun_command_result` (every answer; both are `VOLATILE` now), `horsies_settle_first_line` (`LINE_RECORDED` before the lock), `horsies_workflow_pause` and `horsies_workflow_resume` (the refusal that reports the status) |
| 1028 | `core/migrations/1028_schedule_refused_fires.sql` | `horsies_schedule_state` gets the nullable columns `refused_slot_at` (the `next_run_at` of the slot whose fires the database refused last) and `refused_fires` (how many fires of that slot were refused). The scheduler moves a row past a slot at the third refused fire |
| 1029 | `core/migrations/1029_command_read_waits_for_a_found_commit.sql` | `horsies_command_result` and `horsies_rerun_command_result` call `horsies_commit_waits_for_replication` only in the answers that found a commit (`ANSWER`, `TASK`), after the read that found it. `NOT_RECORDED` reports no commit: it takes no transaction id and writes no WAL. Both stay `VOLATILE`. Replaced in place, same arguments and results |
| 1030 | `core/migrations/1030_history_leaf_losses.sql` | A cataloged leaf whose relation is gone is created again. New table `horsies_task_history_leaf_losses`: one row per leaf relation that a leaf creation found gone (`leaf_name`, `class_key`, `lower_anchor`, `upper_anchor`, `index_schema_version`, `leaf_created_at` from the catalog row, and `found_at`); no function of the library deletes or changes a row. `horsies_create_partition_leaf` is replaced in place, same arguments and result: the leaf state `CATALOG_CONFLICT` / `CATALOG_WITHOUT_RELATION` takes the locks of a creation, then the catalog row moves to the loss table and the leaf, its catalog row and its indexes are created in the same subtransaction; a history leaf is analyzed and the readers are published. New outcome `RECREATED_AFTER_LOSS` of `horsies_create_history_leaf` and `horsies_create_heartbeat_leaf`. A lost leaf whose canonical index name another relation holds answers `CATALOG_CONFLICT` / `FOREIGN_INDEX` and changes nothing; every other conflict kind is answered as before. The first migration of release line 3. It runs in the advance to release line 3. |
| 1031 | `core/migrations/1031_history_readers_refuse_a_missing_leaf.sql` | A published history reader refuses a leaf whose relation is gone with SQLSTATE `55H01` (history leaf missing, class 55, retryable), in place of `42P01`. `horsies_render_history_reader` is replaced in place, same arguments and result: the history section of each reader (its leaf probes) runs in one block whose handler turns `undefined_table` into `55H01`; the message names the reader, the DETAIL names the relation, the HINT names the next coverage pass. The live probe of the detail and result readers and the clock-exception read of the duplicate guard stay outside the block. `horsies_history_reader_stamp` is replaced in place with renderer version 3 (`horsies:manifest:3:<sha256>`). The migration publishes the readers in its transaction. Each caller of a reader (the moves to history, a repeat send, a send or rerun in the caller's transaction, a cancel, the command and history reads, the monitoring detail) gains this refusal; nothing of the refused statement commits. It runs in the advance to release line 3. |
| 1032 | `core/migrations/1032_workflow_child_starts_defer.sql` | `horsies_workflow_child_starts_defer` (new): in the caller's transaction, each given node of one workflow that is an `ENQUEUED` sub-workflow node with no child goes back to `READY` with `started_at` NULL; returns the indexes written. A unit of work takes at most 32 owed child starts, and a later one only while more than half of its deadline is left; the core writes the rest back to `READY` with this function before the `COMMIT` and starts them in later units. Workflow recovery (case 1.5) or a resume starts the nodes that those units leave. It runs in the advance to release line 3. |
| 1033 | `core/migrations/1033_no_capable_worker_grace.sql` | `horsies_tasks` gets the nullable column `no_capable_worker_since`. `horsies_release_unregistered_claims` takes the grace (`p_no_capable_worker_grace_ms`, 0 to 86,400,000) and the cap of the wait (`p_awaiting_delay_cap_ms`), and answers `AWAITING_CAPABLE_WORKER` with `awaiting_since` for a row that no live worker can run while the grace from its first such return runs: the row goes back to its queue with a wait that grows with the time waited, up to the cap. After the grace the answer is `NO_CAPABLE_WORKER`, as before. `horsies_start_attempt` clears the column. Dropped and created again with two more arguments and one more result column; the start is replaced in place. It runs in the advance to release line 3. |
| 1034 | `core/migrations/1034_notices_after_the_commit.sql` | A write owes its notices, and a drain sends them after the commit: the `UNLOGGED` tables `horsies_notice_outbox` (one owed notice per row, its id from the sequence `horsies_notice_outbox_id`) and `horsies_notice_overflow` (one row per channel whose notice was not stored at the bound), `horsies_owe_notice` (stores one owed notice in the writing transaction) and `horsies_send_owed_notices` (the drain; see [Notifications](#notifications)). Replaced in place, same arguments and results, with `pg_notify(` replaced by `horsies_owe_notice(` and no other change: the triggers `horsies_notify_task_changes`, `horsies_notify_task_status_change`, `horsies_notify_worker_state_change` and `horsies_notify_workflow_status_change`, and `horsies_complete_task_fused`, `horsies_finish_failed_attempt`, `horsies_release_claims`, `horsies_workflow_node_apply`, `horsies_move_task_to_history`, `horsies_move_tasks_to_history` and `horsies_cancel_task`. It runs in the advance to release line 3. |
| 1035 | `core/migrations/1035_run_tables.sql` | The run tables, in the advance to release line 3: `horsies_workflows`, `horsies_workflow_tasks`, `horsies_workflow_events`, `horsies_workflow_phase2_pending`, `horsies_workflow_phase2_quarantine` and `horsies_workflow_recovery_failures` are `horsies_runs`, `horsies_graph_nodes`, `horsies_run_events`, `horsies_run_phase2_pending`, `horsies_run_phase2_quarantine` and `horsies_run_recovery_failures`, with their columns (`workflow_id` is `run_id`, `task_index` is `node_index`), constraints, indexes and triggers. A `PENDING` or `RUNNING` run is `ACTIVE`; the run state CHECK lists `ACTIVE`, `PAUSED`, `BLOCKED`, `RUNNING_IF_NOT_COMPLETE_ACTIONS`, `COMPLETED`, `FAILED`, `CANCELLED` and `EXPIRED`. New run columns, each with its CHECK: the form (`GRAPH` or `DURABLE`), the graph build stage, the blocked reason and detail, the intended end, the run key, the start input and its digest, the concurrency scope. `is_subworkflow` is `node_kind` (`TASK`, `CHILD_GRAPH`, `SLEEP`, `SIGNAL_WAIT`); `allow_failed_deps` is `allow_failed_dependencies` (`NONE`, `ALL`, `ONLY`). The event kinds `WORKFLOW_PAUSED` and `WORKFLOW_RESUMED` are `RUN_PAUSED` and `RUN_RESUMED`. The 14 renamed built-in codes and the renamed stored keys take their new text in the run tables, with the digests; the migration first refuses a stored custom code that has a new code text. Each function that reads a renamed table, column, run state or node kind is created again under its own name |
| 1036 | `core/migrations/1036_run_function_names.sql` | The run names of the SQL functions, in the advance to release line 3: each function `horsies_workflow_<rest>` is `horsies_run_<rest>`, another function name with the word "workflow" takes the run words (`horsies_notify_workflow_status_change` is `horsies_notify_run_status_change`, `horsies_finish_workflow_success` is `horsies_finish_graph_node_task_success`), and `horsies_cancelled_runs` and `horsies_run_claim_states` are `horsies_cancelled_claims` and `horsies_claim_states`; `horsies_monitoring_workflow_names` keeps its name. The row type `horsies_workflow_step_row` is `horsies_run_advance_row`. The channels `workflow_done` and `horsies_workflow_status` are `horsies_run_done` and `horsies_run_status`. The lineage kind `FIRST_RUN` of `horsies_enqueue_task` is `ORIGINAL`. `ALTER ... RENAME` keeps each object id; each function whose text names a renamed object is created again with the new names, with no other change |
| 1037 | `core/migrations/1037_task_origin.sql` | The task origin, in the advance to release line 3: `is_workflow_task` of `horsies_tasks` and `horsies_task_history` is the text `task_origin` (`PLAIN` or `GRAPH_NODE`; the CHECK also admits `RUN_ACTION`, `RUN_REACTION`, `QUEUED_STEP`, and `DURABLE_TURN` on the live table only). `horsies_tasks` gets the run link `run_id` (foreign key to `horsies_runs`, `ON DELETE NO ACTION`) and the schedule slot `schedule_name` and `scheduled_for`; the history column `workflow_id` is `run_id`. The terminalization kinds `PAUSE_ABANDON_WORKFLOW`, `WORKFLOW_CANCEL_CLAIM`, `WORKFLOW_CANCEL_CLAIM_BATCH` and `WORKFLOW_CANCEL_WORKFLOW` are `PAUSE_ABANDON_SWEEP`, `RUN_CANCEL_CLAIM`, `RUN_CANCEL_CLAIM_BATCH` and `RUN_CANCEL_SWEEP`; the answer detail `WORKFLOW_TASK` is `NOT_A_PLAIN_TASK`. The rerun input CHECK admits a stored rerun input on `PLAIN` and `RUN_REACTION` records; every other origin is `NEVER_ELIGIBLE`. The renamed built-in codes and stored keys take their new text in the task tables and in history, with the digests. Each function that reads the origin, the history run link, a renamed kind or the old answer detail is created again; the functions whose result or arguments change are dropped and created again. The migration publishes the history readers in its transaction |
| 1038 | `core/migrations/1038_allow_failed_only.sql` | The failure tolerance `ONLY`, in the advance to release line 3. `horsies_run_promote_level` skips a join `ALL` node whose dependencies all ended when a dependency that it does not tolerate ended `FAILED` or `SKIPPED`: `NONE` tolerates no dependency, `ALL` every dependency, `ONLY` the node indexes in `allow_failed_dependency_indices`. The start functions `horsies_run_start`, `horsies_run_child_start`, `horsies_run_start_tree`, `horsies_run_start_nodes` and `horsies_run_tree_check` take the kind (`text[]`) and the list (`text[]`, the JSON array text of the tolerated node indexes on `ONLY`) in place of the boolean; the old forms are dropped. `horsies_run_tree_check` refuses a list text that is not a JSON array of node indexes in strictly ascending order (`horsies_run_is_ascending_index_list`, new). `horsies_monitoring_run` gives `allow_failed_dependencies` and `allow_failed_dependency_indices` in place of `allow_failed_deps`. No table changes |
| 1039 | `core/migrations/1039_run_action_records.sql` | The run action records, in the advance to release line 3. New table `horsies_run_actions`: one row per registered action of a run (an entry), with the task insert fields and the node output copied at registration, its place in the run (`completion_seq`), its kind (`OWN` or `ATTACHED`), its state (`REGISTERED`, `RUNNING`, `RETRY_WAIT`, `FAILED`, `DONE`, `SKIPPED`, `NOT_RUN`) and its retry facts, each with its CHECK. New table `horsies_graph_node_actions`: one row per task node that declares an action, with the task name, the output parameter, the bound arguments, the queue, the priority, the execution, the retry count, the task options and the retention class; `horsies_run_start_nodes` writes one row per declaring node. No function writes `horsies_run_actions` yet, and no column of either table has a default. The start functions `horsies_run_start`, `horsies_run_child_start`, `horsies_run_start_tree`, `horsies_run_start_nodes` and `horsies_run_tree_check` take the slot `p_node_actions` (per node NULL or the JSON object of its declaration) after the last node array, and their old forms are dropped; `horsies_run_tree_check` refuses a declaration on a child graph node and one that is not a JSON object. The kind CHECK of `horsies_run_events` admits `BLOCK_RETRIED` (with the cleared blocked reason), `ATTACHED_ACTIONS_STARTED` and `ATTACHED_ACTIONS_ENDED`, an operator reason on `RUN_ENDED` and an `ACTION_SKIPPED` row with no task, and bounds `operator_reason` to 1 to 1,024 bytes and `signal_dedup_key` to 1 to 255 bytes. `horsies_runs` gets the index `idx_horsies_runs_actions_phase` and the columns `cancel_task_policy` (`PENDING_OR_CLAIMED_ONLY`, `INCLUDE_RUNNING`) and `cancel_actions` (`RUN_IF_NOT_COMPLETE_ACTIONS`, `SKIP_IF_NOT_COMPLETE_ACTIONS`): both set exactly on a run whose status or intended end is `CANCELLED`, and `RUN_IF_NOT_COMPLETE_ACTIONS` on a run whose intended end is `CANCELLED`. Each `CANCELLED` run gets `PENDING_OR_CLAIMED_ONLY` and `SKIP_IF_NOT_COMPLETE_ACTIONS`, and `horsies_run_cancel` writes the same two values |

The files of migration 1000:

| File | Holds |
| ---- | ----- |
| `0001_tables.sql` | Tables, constraints, the liveness generation sequence, seed rows, `horsies_uuidv7()`, the notification triggers |
| `0002_indexes.sql` | The indexes that no constraint creates |
| `0003_interim_functions.sql` | The SQL functions the client calls, and their composite types |
| `0004_lifecycle_functions.sql` | The task lifecycle functions: enqueue, claim, start, attempt finish, stale recovery, requeue, release, cancel |
| `0005_workflow_functions.sql` | The workflow engine functions: start, child start, phase 2, child completion, pause, resume, cancel, paused expiry, the claim-time check and the stop before start, recovery |
| `0006_history_functions.sql` | The history and retention functions: the move to history, the absence reason, the rerun source read, the prune candidates, the leaf detach and drop |
| `0007_scheduler_monitoring_functions.sql` | The schedule fire and slot id functions, and the monitoring reads: task detail, list, facets, status counts and breakdown, stale and expired lists, workflow names, runs, run and node, schedules |
| `0008_history_maintenance_functions.sql` | The history maintenance functions: the coverage probe, retention class registration, leaf creation, the reader publication and the miss classifier |

The broker installs the schema at its first initialization (`Horsies.install_schema`, or the first
enqueue, result wait, task info read, workflow start or scheduler start):

1. It reads the state of the current schema, with no lock.
2. A database with no `horsies_` table: it takes the schema advisory lock on a direct connection to the
   session URL, reads the state again, and runs migrations 1000 through 1012 in one transaction, each with its
   bookkeeping row in `horsies_migrations`. After migration 1000, the same transaction writes the row `PYTHON`
   in `horsies_client_family` and publishes the history readers (`horsies_task_lookup_staged`,
   `horsies_task_provenance_staged`, `horsies_task_detail_staged`, `horsies_task_result_staged`,
   `horsies_task_history_duplicate_staged`) from the leaf catalog. Then it runs each later migration in its own
   transaction, with its bookkeeping row. The family row is written after the text of the first migration whose
   `CHECK` `horsies_client_family_family_known` admits the value: migration 1000 for `PYTHON` and `RUST`,
   migration 1006 for `TYPESCRIPT`. A first install that stops before its first transaction commits (the process
   dies, its connection is cut, or a statement fails) leaves the database empty. A first install that stops after
   it leaves the release line table with no row (see [horsies_release_line](#horsies_release_line)). In both cases
   the next process whose schema mode installs completes the install by itself. A first install never leaves
   the bookkeeping table without the release line table: that state is a schema of a build before the release
   line, or of a first `horsies upgrade` from such a build that stopped, and only `horsies upgrade` installs into
   it. One case is not: when the newest migration recorded as succeeded is 1010 or 1011, which no release before
   the release line applies, the next process whose schema mode installs completes the chain under the lock and
   settles its line, unless a worker of a build before the release line holds its liveness lock (see
   [A First Upgrade That Stops](/horsies/operations/upgrading-the-release-line/#a-first-upgrade-that-stops)).
3. A database that holds the whole chain with this build's checksums, the `PYTHON` family row and every
   history reader: nothing to do, no lock. A database that holds the start of the chain gets the rest of the
   chain under the lock, each migration in its own transaction. An install that stopped after its first
   transaction leaves the database to the family that started it: the install of another family is refused. A
   database of a build before the release line whose install stopped before the migration that admits a family
   (a `TYPESCRIPT` install of 0.8.2 that stopped before migration 1006) has no family row. No handle writes into
   a database with no family row; the next `horsies upgrade`, of any client family, applies the rest of the chain
   and records its own family. A database that holds the whole chain with no family row or a missing reader (removed
   out of band, or an install that stopped before the publication): it takes the lock, publishes the readers and
   writes the family row.
4. A database whose bookkeeping records versions above this build's chain: it reads the stored release line.
   When the line is this build's line and does not migrate (`SETTLED` at it, or an advance requested from it),
   and the rows up to this build's newest version are the whole chain with this build's checksums, the newer
   versions are migrations of a later build of the same line. A migration that keeps the line is `Online` and
   keeps the contract of the line, so an older build of the line starts beside it, as in step 3. The install does
   not apply or change the newer migrations, and does not compare their checksums. A newer migration recorded as
   failed is refused as a migration recorded as failed (step 5), as the build that ships it refuses it. Under any
   other stored line (no line, another line, an advance from another line, or an advance that migrates), the
   database is refused as a newer version (step 5).
5. Any other database is refused with `SCHEMA_INIT_FAILED`, and nothing is changed. The refusal names what the
   database holds: a horsies 0.x schema, `horsies_` tables with no bookkeeping, a newer version, a migration
   recorded as failed, a migration applied from another text (checksum), migration versions this build does not
   ship, or another client family (`RUST` or `TYPESCRIPT`).
6. A family row whose value is not `PYTHON`, `RUST` or `TYPESCRIPT` is corrupt stored data: the CHECK
   `horsies_client_family_family_known` refuses such a value. The install, every write and a rerun are refused
   with `CoreContractViolation`, whose message names the stored value, and nothing is changed.

There is no upgrade from a 0.x database. Drain it and point the fleet at a new database.

Upgrade from 0.8.0 (version 1000) to version 1001:

- Stop every 0.8.0 process (workers, schedulers, producers, the monitoring server) before the first start of
  this build. The first start applies migration 1001. A 0.8.0 process that runs on after it calls functions whose
  argument list changed and gets SQLSTATE 42883; a 0.8.0 process that starts after it is refused, because the
  database holds a newer version.
- A database at version 1001 does not go back to a 0.8.0 build.
- The migration adds nullable columns with no default, so it rewrites no table. It takes `ACCESS EXCLUSIVE` on
  `horsies_tasks` and `horsies_task_attempts` until it commits, and each new `CHECK` reads its table once. The
  foreign keys of the new table `horsies_workflow_events` take `SHARE ROW EXCLUSIVE` on `horsies_workflows` and
  `horsies_workflow_tasks` until it commits.
- The migration writes no value into old rows. A live row of an attempt that began before it has
  `attempt_claims` NULL (claims not counted); an attempt row written before it has `phase_record_version` NULL
  (no phase record). It writes no workflow event: a run that began before it has the events of the steps after
  it only.

Upgrade from version 1001 to version 1002 (also from 0.8.0, after migration 1001):

- Stop every process of an earlier build before the first start of this build, and upgrade every process
  together. The first start applies migration 1002. A process of an earlier build that runs on after it fails
  every workflow start: the 38-argument `horsies_workflow_start` no longer exists (SQLSTATE 42883). A process
  of an earlier build that starts after it is refused, because the database holds a newer version.
- A database at version 1002 does not go back to an earlier build.
- The migration adds two nullable columns with no default to `horsies_workflows`, so it rewrites no table. The
  new `CHECK` reads the table once.
- The migration writes no value into old rows. A workflow row written before it has no start command
  fingerprint: a start with its id and its name returns that workflow with no compare.

Upgrade from version 1002 to version 1003 (also from an earlier version, after the migrations before it):

- Stop every process of an earlier build before the first start of this build, and upgrade every process
  together. The first start applies migration 1003. A process of an earlier build that starts after it is
  refused, because the database holds a newer version. A process of an earlier build that runs on after it fails
  when it reads an attempt with the outcome `CANCELLED`, and its workers do not get the cancel of a running task.
- A database at version 1003 does not go back to an earlier build.
- The migration replaces two `CHECK`s of `horsies_task_attempts`; each new `CHECK` reads the table once, under
  `ACCESS EXCLUSIVE` until the migration commits. The table holds the attempts of live tasks only. It rewrites
  no table and writes no value into old rows.

Upgrade from version 1003 to version 1004 (also from an earlier version, after the migrations before it):

- Stop every process of an earlier build before the first start of this build, and upgrade every process
  together. The first start applies migration 1004. A process of an earlier build that starts after it is
  refused, because the database holds a newer version. A worker of an earlier build that runs on after it writes
  its snapshots with no profile name.
- A database at version 1004 does not go back to an earlier build.
- The migration adds one nullable column with no default to `horsies_worker_states`, so it rewrites no table. The
  new `CHECK` reads the table once, under `ACCESS EXCLUSIVE` until the migration commits.
- The migration writes no value into old rows. A snapshot written before it has `profile_name` NULL: the reads
  give its profile as not recorded.

Upgrade from version 1004 to version 1005 (also from an earlier version, after the migrations before it):

- Stop every process of an earlier build before the first start of this build, and upgrade every process
  together. The first start applies migration 1005. A process of an earlier build that starts after it is
  refused, because the database holds a newer version.
- A database at version 1005 does not go back to an earlier build.
- The migration adds one `CHECK` to `horsies_tasks`. The `CHECK` reads the table once, under `ACCESS EXCLUSIVE`
  until the migration commits. It rewrites no table and writes no value into old rows.
- A `CLAIMED` or `RUNNING` row with `claimed_at` NULL stops the migration. No horsies writer makes such a row; a
  statement written by hand can. The migration fails with SQLSTATE 23514, and its message names the table, the
  `CHECK`, the row count and the query that finds the rows. The database stays at version 1004 and the process
  does not start. Correct or delete each row, then start again:

  ```sql
  SELECT id, status, claimed_by_worker_id FROM horsies_tasks
  WHERE status IN ('CLAIMED', 'RUNNING') AND claimed_at IS NULL;
  ```

Upgrade from version 1005 to version 1006 (also from an earlier version, after the migrations before it):

- Stop every process of an earlier build before the first start of this build, and upgrade every process
  together. The first start applies migration 1006. A process of an earlier build that starts after it is
  refused, because the database holds a newer version. A process of an earlier build that runs on after it keeps
  writing: the migration changes only the `CHECK` of `horsies_client_family`.
- A database at version 1006 does not go back to an earlier build.
- The migration replaces the `CHECK` `horsies_client_family_family_known`. After it, the `CHECK` admits `PYTHON`,
  `RUST` and `TYPESCRIPT`, also when the database held no `CHECK` of that name or one with another predicate. The
  new `CHECK` reads the one family row, under `ACCESS EXCLUSIVE` until the migration commits. A family row that
  the new `CHECK` refuses stops the migration, and nothing changes.
- The text of the migration does not change the family row. In the install of a `TYPESCRIPT` client, its
  transaction writes the row `TYPESCRIPT` when the database has none. `TYPESCRIPT` is reserved for a TypeScript
  client; the Python and Rust clients never write it, and refuse a database that records it.

Upgrade from version 1006 to version 1007 (also from an earlier version, after the migrations before it):

- Drain the workflows before the upgrade: let every workflow end, and start no workflow until every process runs
  this build.
- Stop every process of an earlier build before the first start of this build, and upgrade every process
  together. The first start applies migration 1007. A process of an earlier build that starts after it is
  refused, because the database holds a newer version.
- A database at version 1007 does not go back to an earlier build.
- The migration replaces `horsies_task_error_envelope` and `horsies_workflow_child_node_result` in place. It takes
  no table lock, rewrites no table and writes no row.
- A row that holds the text `SUBWORKFLOW_FAILED` from before the upgrade keeps it. A read of such a stored result,
  node result or workflow error fails closed (`RESULT_DESERIALIZATION_ERROR`; the monitoring node detail gives
  `HISTORY_CONTRACT_VIOLATION`). Lists, counts and facets show the old text as a `CUSTOM` code.

Upgrade from version 1007 to version 1008 (also from an earlier version, after the migrations before it):

- Drain the tasks and the workflows, stop every process of an earlier build before the first start of this build,
  and upgrade every process together. The first start applies migration 1008. A process of an earlier build that
  starts after it is refused, because the database holds a newer version.
- A database at version 1008 does not go back to an earlier build.
- The migration replaces nine functions in place. It adds no column, builds no index, changes no `CHECK` and writes
  no row.
- A stored retry policy keeps the keys that its writer wrote. A live task or a workflow node whose stored
  `task_options` hold the keys `intervals` or `auto_retry_for` does not validate after the upgrade: the worker
  refuses the task before its body runs (`WORKER_SERIALIZATION_ERROR`), and a node with such options fails at its
  promotion.
- A monitoring call with the code category `DOMAIN` is refused (`22023` from `horsies_monitoring_check_scope`); the
  category of a custom code is `CUSTOM`.

Upgrade from version 1008 to version 1009 (also from an earlier version, after the migrations before it):

- Drain the workflows that have no output node before the upgrade: let every such workflow end, and start none
  until every process runs this build.
- Stop every process of an earlier build before the first start of this build, and upgrade every process
  together. The first start applies migration 1009. A process of an earlier build that starts after it is
  refused, because the database holds a newer version.
- A database at version 1009 does not go back to an earlier build.
- The migration replaces four functions in place and drops `horsies_workflow_outputless_result`. It adds no
  column, builds no index, changes no `CHECK` and writes no row.
- A `COMPLETED` workflow with no output node that was written before the upgrade keeps its old result: an object
  with the extra key `__h_outputless_terminals__` and a map of the terminal nodes in its `ok` slot. Such a result
  is not a valid envelope. A parent node that takes it as the result of a child fails with
  `RESULT_DESERIALIZATION_ERROR`, and a handle read of it gives `ResultDeserializationError` in every client. The
  node rows of that workflow still read with `results()`, `nodes()` and `result_for()`.

`horsies_migrations` has the sqlx form: `version`, `description`, `installed_on`, `success`, `checksum`
(SHA-384 of the migration text) and `execution_time` (nanoseconds). The text of a released migration never
changes: a database that holds another checksum for a version is refused. `horsies_schema_version` holds one row with
version 1000 only so that a 0.x process that runs migrations stops with "database schema is newer than this build
supports".

A broker of `SchemaMode.OBSERVE_ONLY` or `SchemaMode.ASSUME_INITIALIZED` runs no schema statement. It reads the
stored release line only, so the newer migrations of its own line do not refuse it. The monitoring tool never runs
one; it reads the highest successful version in `horsies_migrations`.

The schema has no database defaults: every insert names every value.

## The live/history split

A task that reaches a terminal status leaves `horsies_tasks` in the same transaction that terminalizes it, into
the `horsies_task_history` archive. A `CHECK` on the live table admits only `PENDING`, `CLAIMED` and `RUNNING`.

Task and workflow identity columns are native `uuid`; task ids are UUIDv7, so id order follows creation time.

## horsies_tasks

Live task storage.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `id` | `uuid` PK | UUIDv7 task identifier |
| `task_name` | `varchar(255)` | Registered task name |
| `queue_name` | `varchar(100)` | Queue; at most 52 bytes, so the channel `task_queue_<name>` fits PostgreSQL's 63-byte limit |
| `priority` | `integer` | 1-100, lower runs first |
| `input` | `text` | The encoded task input, one JSON value |
| `task_options` | `text` | Serialized task options |
| `execution` | `text` | `ISOLATED`, `SHARED_ASYNC` or `SHARED_THREAD` |
| `retention_class_key` | `varchar(64)` | `forever` or `standard_<days>d`, days 1-1825 |
| `sent_at` | `timestamptz` | Call time of the send (the slot time for a schedule, the start call time for a workflow task) |
| `created_at` | `timestamptz` | Row creation |
| `command_fingerprint_version`, `command_fingerprint` | `smallint`, `bytea` | The command fingerprint; set on a `PLAIN` task, empty on every other origin |
| `idempotency_key_digest` | `bytea` | Scoped idempotency key digest, 32 bytes |
| `status` | `varchar(9)` | `PENDING`, `CLAIMED` or `RUNNING`; `claim_expires_at` is set exactly when `CLAIMED` |
| `enqueued_at` | `timestamptz` | Dispatch time (moves on retry) |
| `claimed_at`, `claimed_by_worker_id`, `claim_expires_at` | | Claim lease |
| `started_at`, `finalizing_at`, `finalizing_by_worker_id` | | Start and finalization markers |
| `worker_pid`, `worker_hostname`, `worker_process_name` | | Executing process identity |
| `retry_count`, `max_retries`, `next_retry_at` | | Automatic retry state; `max_retries` 0-20. `next_retry_at` is the time before which no claim takes the row: a scheduled retry (`retry_count` + 1), or the reclaim wait after the release of an unstarted attempt (`retry_count` unchanged). A claim does not clear it |
| `good_until` | `timestamptz` | Expiry deadline |
| `task_origin` | `text` | What created the row. The core writes `PLAIN` (a sent task) and `GRAPH_NODE` (a task of a workflow node). A `CHECK` also admits `RUN_ACTION`, `RUN_REACTION`, `DURABLE_TURN` and `QUEUED_STEP`; the core writes none of them yet |
| `run_id` | `uuid` | The run link, with a foreign key to `horsies_runs`. Set exactly on `RUN_ACTION`, `RUN_REACTION`, `DURABLE_TURN` and `QUEUED_STEP`; empty on `PLAIN` and `GRAPH_NODE` (a graph node task reaches its run through its node) |
| `schedule_name`, `scheduled_for` | `varchar(255)`, `timestamptz` | Both set or both empty. The core writes neither yet |
| `updated_at` | `timestamptz` | Last write |
| `retain_rerun_input` | `boolean` | Whether history keeps the input for a rerun |
| `rerun_of_task_id`, `rerun_root_task_id` | `uuid` | Rerun lineage, both set or both empty |
| `trace_carrier`, `trace_id` | `text`, `bytea` | The trace carrier of the send span, as one JSON text, and its 16-byte trace id; both set or both empty. Empty for a send with no trace, a carrier over a bound, and a schedule run. A workflow task copies the pair of its workflow. See [The Trace Carrier](/horsies/observability/tracing/#the-trace-carrier) |
| `attempt_claims` | `integer` | Claims of the current attempt (`retry_count + 1`). 0 before its first claim; each claim adds 1; a release and a stale claim requeue keep it; a retry sets 0. NULL: the attempt began before migration 1001, so its claims are not counted (a claim keeps NULL) |
| `first_claimed_at` | `timestamptz` | Time of the first claim of the current attempt. NULL when `attempt_claims` is 0 or NULL |
| `no_capable_worker_since` | `timestamptz` | The first return of an unregistered claim, in the current wait of the row, that found no live worker that is not draining and can run it (it registers the task name, claims the queue and serves the class). A return that finds such a worker, and the start of the row, clear it. NULL: the row waits for no such worker (migration 1033) |

The `CHECK` `horsies_tasks_attempt_claims_shape` admits three pairs: both NULL; `attempt_claims` 0 with no
`first_claimed_at` on a `PENDING` row; `attempt_claims` 1 or more with `first_claimed_at` set.

The `CHECK` `horsies_tasks_claim_generation_by_status` (migration 1005) refuses a `CLAIMED` or `RUNNING` row with
`claimed_at` NULL. `claimed_at` is the claim generation: the claim writes it with `CLAIMED`, the start keeps it, and
each writer that clears it sets `PENDING` in the same statement. The attempt writers copy it into the phase record
of the attempt row. The `CHECK` does not read a `PENDING` row.

The claim reads `horsies_tasks_claim_pending` and `horsies_tasks_claim_expired_order`, keyed `(queue_name,
execution, priority, enqueued_at, id)` over `PENDING` and `CLAIMED` rows, and `horsies_tasks_claim_expired_at`,
keyed `(queue_name, claim_expires_at)` over `CLAIMED` rows.

## horsies_task_history

The terminal archive. Partitioned `LIST (retention_class_key)`; each retention class is partitioned
`RANGE (terminal_at)` into daily leaves. The `forever` class has one static leaf,
`horsies_task_history_forever_open`, from `-infinity`. A record is immutable once written; retention drops
whole partitions and never deletes rows.

A record holds `task_origin` (`PLAIN`, `GRAPH_NODE`, `RUN_ACTION`, `RUN_REACTION` or `QUEUED_STEP`) and `run_id`, the run link. `run_id` is empty on `PLAIN`, set on `RUN_ACTION`, `RUN_REACTION` and `QUEUED_STEP`, and copied from the node on `GRAPH_NODE` (empty when the node row was gone at the move). Only a `PLAIN` or a `RUN_REACTION` record can keep a rerun input; the core writes no `RUN_REACTION` row yet.

A record holds the task's terminal projection (status, `terminalization_kind`, `terminal_at`, the final error
code and failed reason, the last worker), the result envelope (`result_envelope_version`, `result_payload`,
`result_digest`), the attempt archive (`attempt_archive_version`, `attempt_snapshot` and its digest), and the rerun input envelope
(`rerun_input_disposition`: `INLINE`, `OVER_BOUND`, `DECLINED_BY_POLICY` or `NEVER_ELIGIBLE`). The move builds the
rerun envelope from the live row's `input` and `task_options`. It copies `trace_id` of the live row; the carrier is not
kept. The format version of each envelope implies its
codec (JSON, UTF-8).

The attempt archive has two versions; the core reads both:

- Version 1 (rows moved before migration 1001): a JSON array of attempts, each an array of 12 values (`attempt`,
  `outcome`, `will_retry`, `started_at`, `finished_at`, `error_code`, `error_message`, `failed_reason`,
  `worker_id`, `worker_hostname`, `worker_pid`, `worker_process_name`).
- Version 2 (`horsies_encode_attempt_archive`, every move from migration 1001): `[attempts, open]`. Each attempt
  is an array of 21 values: the 12 values of version 1, then the phase record (`phase_record_version`,
  `enqueued_at`, `claimed_at`, `attempt_claims`, `first_claimed_at`, `placed_at`, `finalizing_at`, `recorded_by`,
  `last_seen_at`). `open` is `null` when the last attempt ended with its row, else `[attempt_claims,
  first_claimed_at, finalizing_at]` of the attempt that has no row: a cancel of a task that did not run, an expiry
  or a pause abandon ended it. A cancel of a `RUNNING` task writes its attempt row first, so its `open` is `null`. Times are epoch microseconds; a missing value is `null`.

Every leaf carries two indexes: `(task_id)` for point lookups and `(enqueued_at)` for the monitoring list's
default sort.

Supporting tables: `horsies_retention_classes` (`class_kind` `FOREVER`, `PERIOD` with `retention_days`, or
`HEARTBEAT` with `heartbeat_horizon_hours`), `horsies_task_history_leaf_catalog` (which leaves exist, their
bounds, when they were detached and dropped), `horsies_task_history_leaf_losses` (the leaves whose relation was
found gone while their catalog row recorded them as attached, and that coverage created again; one row per loss,
kept until an operator deletes it), `horsies_task_lookup_manifest` (the leaves the published readers
probe), `horsies_key_reservations` (the scoped idempotency-key registry) and
`horsies_task_history_clock_exceptions` (task ids whose UUIDv7 time is later than their terminal time).

## Workflows

`horsies_workflows` holds one row per run: status (`PENDING`, `RUNNING`, `PAUSED`, `COMPLETED`, `FAILED`,
`CANCELLED`, `EXPIRED`), `on_error` (`fail` or `pause`), the result or error, and the parent link of a
sub-workflow (depth 0-32; a root has depth 0 and no parent). `trace_carrier` and `trace_id` hold the pair of the start
span: every workflow row of a started tree holds it, and a sub-workflow that starts later copies the pair of its parent.

| Column | Type | Description |
|--------|------|-------------|
| `command_fingerprint_version` | `smallint` | The version of the start command form; 1 from migration 1002 |
| `command_fingerprint` | `bytea` | SHA-256 of the start command, 32 bytes. The start compares it on a start with the same id ([Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/)) |

The `CHECK` `horsies_workflows_command_fingerprint_by_origin` allows two forms:

- Both columns NULL: a sub-workflow row, or a top-level row written before migration 1002.
- Both columns set: a top-level row (no parent), a 32-byte digest, a version above 0.

`horsies_workflow_start` refuses a NULL or malformed fingerprint (SQLSTATE 22023) before any write. A conflict on
the id locks the existing row (`ON CONFLICT (id) DO UPDATE ... WHERE false`) and reads it in the same statement.

`horsies_workflow_tasks` holds one row per node: `input`, the dependencies and join (`all`, `any`, or `quorum`
with `min_success`), status, the linked task id, the sub-workflow fields of a sub-workflow node, and the typed
facts of a task node (`max_retries`, `execution`, `good_until`, `retention_class_key`). A sub-workflow node also
stores `sub_workflow_params`: `GIVEN` when the node was given params for the child's `build_with`, `NOT_GIVEN`
when it was given none; a task node stores NULL. Every node stores `downstream_subworkflow`, written at start from
the dependency graph: `REACHABLE` when a sub-workflow node depends on it directly or through other nodes, `NONE`
otherwise.

## Workflow progression outbox and quarantine

`horsies_workflow_phase2_pending` records the workflow progression a terminal task's move owes its node. The
phase 2 of the worker that advances the node deletes the row in the same transaction; a row is left only when
that phase 2 did not commit, and the crashed-worker recovery path consumes it. Its locator is either `HISTORY`
(`history_class`, `history_anchor`) or `QUARANTINE` (`quarantine_task_id`). A row that keeps refusing to resolve
moves to `horsies_workflow_phase2_quarantine` after a bounded attempt count. Both tables refer to their node
with `ON DELETE CASCADE`.

`horsies_workflow_recovery_failures` holds the count of the workflow recovery limit: one row for each workflow
whose recovery raised a persistent error, deleted with its workflow (`ON DELETE CASCADE`), and deleted at the end
of a reaper pass that recovered the workflow with no persistent raise. See
[Workflow recovery limit](../../configuration/recovery-config#workflow-recovery-limit).

| Column | Type | Description |
|--------|------|-------------|
| `workflow_id` | `uuid` | Primary key; the workflow that failed recovery |
| `failed_passes` | `integer` | Count of failed passes, at least 1 |
| `last_pass_id` | `uuid` | The last pass that counted |
| `first_failed_at` | `timestamptz` | First failed pass |
| `last_failed_at` | `timestamptz` | Last failed pass |
| `last_case` | `varchar(40)` | Recovery case of the last failure |
| `last_task_index` | `integer` | Task index of the last failure, when the case names a node |
| `last_error_type` | `varchar(255)` | Exception type of the last failure |

## horsies_workflow_events

The facts of a workflow run that no task row or node row holds, one row per event (migration 1001). The
statement that changes the state writes the event in the same transaction. No trigger writes an event.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `workflow_id` | `uuid` | The workflow of the event |
| `event_id` | `bigint` | The next value of the sequence `horsies_workflow_event_id`. It orders the events of one run: one statement can write several events at one `occurred_at` |
| `event_kind` | `varchar(16)` | `WORKFLOW_PAUSED`, `WORKFLOW_RESUMED`, `NODE_READY`, `NODE_ENQUEUED` or `TASK_MOVED` |
| `occurred_at` | `timestamptz` | The transaction time of the statement. For `TASK_MOVED`: the `terminal_at` of the history row |
| `workflow_node_row_id` | `uuid` | The node of a node event. NULL: a run event (`WORKFLOW_PAUSED`, `WORKFLOW_RESUMED`) |
| `task_id` | `uuid` | `TASK_MOVED` only: the task that moved |
| `history_class` | `varchar(64)` | `TASK_MOVED` only: the retention class of the history row |
| `terminalization_kind` | `varchar(32)` | `TASK_MOVED` only: the kind of the move |
| `run_workflow_id` | `uuid` | Generated: `workflow_id` on a run event, NULL on a node event |

The kinds and the statements that write them:

<!-- members: WorkflowEventKind -->
| Kind | Written by |
| ---- | ---------- |
| `WORKFLOW_PAUSED` | `horsies_workflow_pause` and the failure policy `pause` (`horsies_workflow_record_failure`): one event for the workflow, then one for each descendant that it paused |
| `WORKFLOW_RESUMED` | `horsies_workflow_resume`: one event for the workflow, then one for each descendant that it resumed |
| `NODE_READY` | A node that goes back to `READY` with no work: the abandon of a claimed task of a paused run (`horsies_workflow_pause`, `horsies_workflow_claimed_tasks_settle`, `horsies_workflow_task_stop_before_start`), the pause gate of a promotion (`horsies_workflow_promote`), a child start that finds its workflow not `RUNNING` (`horsies_workflow_child_start`) |
| `NODE_ENQUEUED` | A sub-workflow node that goes `ENQUEUED` and waits for its child start (`horsies_workflow_promote`, `horsies_workflow_promote_level`) |
| `TASK_MOVED` | The move to history of a task that a node links (`horsies_move_task_to_history`, `horsies_move_tasks_to_history`) |

No event is written for a node insert, a task node that goes `ENQUEUED` (its task row holds the time), a node that
goes `RUNNING`, or a node that goes terminal: the rows hold those times. A pause that a cancel or a paused expiry
ends has no end event: the `completed_at` of the run ends it. A plain task and a workflow task that no node links
have no event.

`history_class`, `occurred_at` and `task_id` of `TASK_MOVED` are the locator of the history row: the read of the
row probes one leaf, as the phase-2 read of a pending row does.

The `CHECK` `horsies_workflow_events_kind_shape` admits three shapes: a run event with no node, task, class or
move kind; a node event (`NODE_READY`, `NODE_ENQUEUED`) with a node and no task, class or move kind; `TASK_MOVED`
with a node, a task, a class (`forever` or `standard_<days>d`) and a move kind. The move kinds are the kinds of
`horsies_task_history` less `COMPLETE_FUSED` and `CANCEL_ADMIN`, which the move refuses for a workflow task.

Keys and indexes: the primary key `(workflow_id, event_id)` serves the read of one run and the retention delete.
A node event refers to its node (`(workflow_node_row_id, workflow_id)` to `horsies_workflow_tasks`, `ON DELETE
CASCADE`); a run event refers to its workflow through `run_workflow_id` (`ON DELETE CASCADE`). A node event does
not refer to the workflow row, so the move of a task, which holds the task row, takes no lock on the workflow row:
workflow steps lock workflow rows before task rows. Two partial indexes, on `workflow_node_row_id` and on
`run_workflow_id`, serve the two foreign keys.

## horsies_task_attempts

Per-attempt execution history for live tasks. One row per finished attempt, written with the task state
transition. At terminalization the attempts are archived into the history record's snapshot and the live rows
are deleted.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `task_id` | `uuid` | References `horsies_tasks(id)` with no delete action: the move deletes the attempts first |
| `attempt` | `integer` | 1-based attempt number, 1-21 |
| `outcome` | `varchar(14)` | `COMPLETED`, `FAILED`, `WORKER_FAILURE` or `CANCELLED` (an operator cancelled the running task, migration 1003); a `COMPLETED` or `CANCELLED` attempt never retries |
| `will_retry` | `boolean` | Whether a retry was scheduled after this attempt |
| `started_at`, `finished_at` | `timestamptz` | Attempt window |
| `error_code`, `error_message`, `failed_reason` | `text` | Per-attempt failure detail |
| `worker_id`, `worker_hostname`, `worker_pid`, `worker_process_name` | | Executing process identity |
| `phase_record_version` | `smallint` | 1: the attempt row has the phase record of migration 1001. NULL: written before it; every phase column below is NULL |
| `enqueued_at` | `timestamptz` | Due time of the attempt (the send's due time, or `next_retry_at` after a retry) |
| `claimed_at` | `timestamptz` | The claim generation that ran the attempt |
| `attempt_claims`, `first_claimed_at` | `integer`, `timestamptz` | Claims of the attempt (1 or more) and the time of its first claim. Both NULL: the claims were not counted (the attempt began before migration 1001) |
| `placed_at` | `timestamptz` | When a child of the worker took the task: `claimed_at` plus the slot wait that the worker measured on its monotonic clock. NULL: no placement observed (always for `RECOVERY` and `CANCEL`) |
| `finalizing_at` | `timestamptz` | The finalizing marker of the claim. NULL: no marker |
| `recorded_by` | `varchar(8)` | `WORKER` (the worker wrote the end), `RECOVERY` (stale `RUNNING` recovery wrote it) or `CANCEL` (the cancel of the running task wrote it, migration 1003) |
| `last_seen_at` | `timestamptz` | `RECOVERY` only: the last time the attempt was known alive, the greatest of `started_at`, `finalizing_at` and the newest runner heartbeat of the attempt |

The statement that writes the attempt row writes the phase record from the locked live row:
`horsies_complete_task_fused`, `horsies_finish_workflow_success` and `horsies_finish_failed_attempt` (each with the
placement pair `p_placement_kind` `PLACED` or `NOT_OBSERVED` and `p_slot_wait_us`), and
`horsies_finish_stale_attempt`, and `horsies_cancel_task` for a `RUNNING` task (outcome `CANCELLED`, `will_retry`
false, error code `TASK_CANCELLED`, `recorded_by` `CANCEL`). `finished_at` is the time the attempt was recorded;
for a `CANCELLED` attempt, the time of the cancel, not the time when the task code stopped. The `CHECK`
`horsies_task_attempts_outcome_known` admits `FAILED` and `WORKER_FAILURE`, and `COMPLETED` and `CANCELLED` with
`will_retry` false. The `CHECK` `horsies_task_attempts_phase_record_shape` admits a row with no phase record, or a
version-1 record with `enqueued_at` and `claimed_at` set, both claim columns set or both NULL, `recorded_by`
`WORKER` with no `last_seen_at`, `recorded_by` `RECOVERY` with `last_seen_at` and no `placed_at`, or
`recorded_by` `CANCEL` with no `last_seen_at` and no `placed_at`. No `CHECK` orders the times:
a step of the database clock can break the order, and a write is never refused for it.

Primary key: `(task_id, attempt)`. Pre-execution aborts (`CLAIM_LOST`, `OWNERSHIP_UNCONFIRMED`,
`WORKFLOW_CHECK_FAILED`, `WORKFLOW_STOPPED`) do not create attempt rows. A start refused for good
(`START_REFUSED`) creates one: the attempt is charged with the code `START_REFUSED`, and a row that was
still `CLAIMED` records the worker that held the claim as its host and process. Such a row has
`started_at` = `finished_at` (the database time of the charge, a run of zero length); the history row
of a terminal failure has `terminalization_kind` `FAIL_RUNNING` and `started_at` NULL.

## horsies_heartbeats

Task liveness, partitioned by hour on `sent_at`. Workers create partitions ahead of writes; old partitions drop
whole.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `task_id` | `uuid` | Associated task |
| `role` | `varchar(7)` | `claimer` or `runner` |
| `sent_at` | `timestamptz` | Heartbeat time |
| `sender_id` | `varchar(255)` | Worker or process id |
| `hostname`, `pid` | | Sender identity |

## horsies_worker_states

Worker monitoring snapshots (timeseries). Each worker inserts one row per `worker_state_snapshot_interval_ms`
(default 30 s). The unique index `(worker_id, snapshot_at DESC)` is the row identity.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `worker_id` | `varchar(255)` | Worker identifier |
| `snapshot_at` | `timestamptz` | Snapshot time |
| `hostname`, `pid` | | Main process identity |
| `processes` | `integer` | Worker process count |
| `max_claim_batch`, `max_claim_per_worker`, `cluster_wide_cap` | `integer` | Claim limits of the profile; 0 is no limit. `max_claim_per_worker` is 0 when the profile sets no claimed limit |
| `queues` | `varchar(100)[]` | Subscribed queues |
| `queue_priorities`, `queue_max_concurrency`, `recovery_config` | `jsonb` | Configuration snapshot |
| `tasks_running`, `tasks_claimed` | `integer` | Current counts |
| `memory_usage_mb`, `memory_percent`, `cpu_percent`, `children_memory_mb` | `double precision` | Resource use |
| `worker_started_at` | `timestamptz` | Worker start time |
| `slots_down` | `jsonb` | Each slot that is down for a cause that can clear: `{slot, cause, detail, down_since, failed_boots}`; an empty array when none is |
| `class_capacity` | `jsonb` | Each claim budget class to `{"capacity": N, "serves": [classes]}` |
| `telemetry` | `jsonb` | The state of the telemetry parts of the worker: `{"endpoint": {"state": ...}, "handler_child": {"state": ...}}`. The endpoint state is `off`, `binding`, `serving` (with the bound address) or `down` (with the cause and `down_since`); the handler child state is `off`, `starting`, `up` (with its pid) or `down` (with the cause, `down_since` and what follows). The fleet collector counts the live workers whose latest snapshot has a part `down` |
| `profile_name` | `varchar(64)` | The name of the worker profile that the worker runs (migration 1004). NULL in a row that a worker of an earlier build wrote. The `CHECK` `horsies_worker_states_profile_name_shape` holds the name rule: 1 to 64 characters, letters, digits, `_`, `.` and `-`, and the first character is not `.` or `-` |

## horsies_worker_liveness

The generation of the last acquisition of each worker's liveness lock: one row per worker id, written in the
transaction of each acquisition (`horsies_take_worker_liveness`). The values come from the sequence
`horsies_worker_liveness_generation`, so no value is used twice. A reaper judges a worker gone only when its passes
see one generation; see [Worker Liveness Lock](/horsies/workers/heartbeats-recovery/#worker-liveness-lock).

| Column | Type | Description |
| ------ | ---- | ----------- |
| `worker_id` | `text` PK | Worker identifier |
| `generation` | `bigint` | Generation of the last acquisition |
| `release_line` | `integer` | The release line of the worker's build, 1 to 65535 (migration 1012) |
| `regain_bound_ms` | `bigint` | The worker's liveness regain bound in milliseconds: the longest it runs a task without a confirmed hold of its lock |
| `outage_tolerance_ms` | `bigint` | The duration of the app's declared outage tolerance in milliseconds, 0 to 3600000 (0 for none) |
| `lock_release_bound_ms` | `bigint` | The longest time from the worker's stop until its lock is free, in milliseconds |
| `capability_hash` | `bytea` | The worker's row of `horsies_worker_capabilities`, written by each acquisition (migration 1020). NULL in a row that a worker of an earlier build wrote: such a worker counts as able to run nothing |
| `draining` | `boolean` | `true` from the start of the worker's stop (`horsies_mark_worker_draining`); an acquisition during the stop keeps it (migration 1020) |
| `lock_free_seen_at` | `timestamptz` | The first time a return of an unregistered claim, or a sweep of ended workers, found this worker's lock free at this generation; each acquisition clears it (migration 1020) |

The four columns of migration 1012 are written by each acquisition, all four or none: a row that a worker of an
earlier build wrote holds none of them.

## horsies_worker_capabilities

What a live worker can run, stored once per distinct capability (migration 1020). Workers of one build and one
config share one row; each acquisition of a liveness lock writes or touches the row of its worker in the same
transaction, so a worker is never live without its capability.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `capability_hash` | `bytea` PK | SHA-256 of the jsonb text of `[task_names, queues, classes]`, 32 bytes |
| `task_names` | `text[]` | The task names that the worker registers, sorted, each once |
| `queues` | `text[]` | The queues that the worker claims, sorted, each once |
| `classes` | `text[]` | The execution classes whose rows the worker claims (`ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD`), sorted, each once |
| `last_taken_at` | `timestamptz` | The latest acquisition that named this row |

A worker that claims a row of a task name that it does not register returns the row to its queue, with a reclaim
delay of one to two seconds and no attempt charged, while a worker can run it: its liveness row is not draining, its
capability holds the task name, the queue and the class of the row, and its lock is held, or its lock is free and
was first found free less than its regain bound ago (the grace of a brief lock loss). The returning worker then skips
the task name in its claims for 30 seconds (`p_skip_task_names` of `horsies_claim`). Otherwise the claiming worker
runs the row, and it fails with `WORKER_RESOLUTION_ERROR`. The return matches each row once per distinct capability
that a live or graced worker names, not once per worker.

## horsies_release_line

The release line of the database: the number of the cluster contract that it admits. One row. Migration 1012 writes
no row: the install writes it, settled at the line of the installing build, in the transaction of the last migration
that it applies. A database whose install stopped between migration 1012 and the end of the chain holds no row, and
the fence admits no line, until the next install ends the chain. The next process whose schema mode installs does
that at its first operation. A first install commits migration 1012 in one transaction with migrations 1000 to
1011, so it never stops with the bookkeeping table and no release line table. A first `horsies upgrade` from a
build before the release line runs each migration in its own transaction: a stop after migration 1010 or 1011
leaves no table, and the next process whose schema mode installs completes the chain and writes the row.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `only_row` | `boolean` PK | Always `true` |
| `state` | `text` | `SETTLED`, `ADVANCE_REQUESTED` (the workers of the settled line drain; its writers are still admitted) or `MIGRATING` (the advance migrations run; no line is admitted for writes) |
| `settled_line` | `integer` | The settled line, 1 to 65535 |
| `settled_at` | `timestamptz` | When the line settled |
| `target_line` | `integer` | The line of the advance, above `settled_line`; set exactly when `state` is not `SETTLED` |
| `requested_at` | `timestamptz` | When the advance was requested; set exactly when `state` is not `SETTLED` |
| `requested_by` | `text` | The run that requested the advance, 1 to 512 characters; set exactly when `state` is not `SETTLED` |
| `migrating_at` | `timestamptz` | When the advance migrations started; set exactly when `state` is `MIGRATING` |
| `holder_free_seen_at` | `timestamptz` | The first read of a worker of the settled line that found the request with no holder (the database clock); only while `state` is `ADVANCE_REQUESTED`. A request again by `horsies upgrade` and a read that finds a live holder clear it |
| `migration_failed_at` | `timestamptz` | When an advance migration was refused with a permanent SQLSTATE; only while `state` is `MIGRATING`. The four failure columns are all set or all `NULL`; the settle clears them |
| `migration_failed_version` | `bigint` | The version of that migration |
| `migration_failed_sqlstate` | `text` | Its SQLSTATE, five characters |
| `migration_failure` | `text` | The text of the refusal, 1 to 1024 characters |

A producer write calls `horsies_release_line_fence` first: the writer's line is admitted only when it is the settled
line and no advance migrates. An older line is refused with SQLSTATE `HR001`, a newer one (or any line while the
advance migrates) with `55H02`; nothing of the write commits. The fence reads the admitted line from the body of
`horsies_release_line_fence_answer`, which only the first settle and the two transitions replace, under ACCESS
EXCLUSIVE on this table. They replace the body of `horsies_release_line_fence_stage` with it
(`horsies_release_line_fence_admitting` for a settled line, `horsies_release_line_fence_migrating` for a migrating
advance), so that a refusal of `horsies_send_in`, `horsies_rerun_in_read`, `horsies_rerun_in` and
`horsies_rerun_in_refusal` names the stage that the fence answered from, also in a `REPEATABLE READ` transaction whose
snapshot is older than the transition. `horsies_release_line_fence_admitting` and `horsies_release_line_fence_migrating` take ACCESS EXCLUSIVE on this table themselves, so a call outside the first settle and the two transitions cannot replace the body without the lock. The same four functions return the columns `migration_failed_at`, `migration_failed_version`, `migration_failed_sqlstate` and `migration_failure` of the stored row on a refusal as `NOT_YET_ADVANCED`, read in the same statement as the stage; they are filled only when the stage is `MIGRATING` from a line below the line of the caller and the row belongs to that stage. `horsies_begin_line_migration` answers `WORKERS_LIVE` and changes nothing while a worker
whose recorded line is below the target (or not recorded) holds its liveness lock; it runs only in a `READ COMMITTED`
transaction, and it and `horsies_settle_line_advance` refuse `lock_timeout = 0` (SQLSTATE `25000`): while a
transition waits for its lock, every fence call waits behind it.

A worker of the settled line withdraws a request with no holder only through
`horsies_withdraw_abandoned_line_advance(p_expected_to_line, p_grace_ms)`, with a grace of 10 minutes counted from
`holder_free_seen_at`; `horsies upgrade --withdraw` calls `horsies_withdraw_line_advance`, which withdraws a request
with no holder at once. A worker of the target line that finds `MIGRATING` with no holder finishes the advance, unless
a refused migration is recorded.

## horsies_installation

The installation id of the database. One row. Migration 1013 writes it; no later migration changes it.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `only_row` | `boolean` PK | Always `true` |
| `installation_id` | `uuid` | The id of the database |
| `recorded_at` | `timestamptz` | When the id was written: by the migration, or by the last reset |

A handle reads the id once and keeps it; `check --live` prints it. When a send in a caller's transaction finds
another id, the handle reads its id again and keeps the new one if its own database stores it.
`horsies_reset_installation(p_current)` writes a new id only when the stored id is `p_current` (`RESET`); it
answers `CURRENT_DIFFERS` with the stored id, or `NOT_RECORDED` for a table with no row, and writes nothing. The
command `installation reset` calls it. The row replicates, so a promoted standby keeps the id; a database restored
from a dump keeps it too, until it is reset.

## horsies_command_answers

The answer of a command that a statement answered with something other than its own new row. One row per command.
Migration 1019 adds it; migration 1021 adds the answers of a rerun (`TASK_RERUN`) and the columns `answer_detail` and
`source_task_id`.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `command_id` | `uuid` PK | The id of the command; for a task send, the id of the task that the send would create |
| `command_kind` | `varchar(16)` | `TASK_SEND` or `TASK_RERUN` |
| `answer` | `varchar(32)` | `KEY_REPLAYED` (the key holds the task `subject_task_id` with the same command), `KEY_CONFLICT` (with another command); for `TASK_RERUN` also a refusal of the source: `SOURCE_LIVE`, `SOURCE_ABSENT`, `NOT_ELIGIBLE`, `INPUT_UNAVAILABLE`, `SOURCE_CORRUPT`, `INPUT_CORRUPT` |
| `subject_task_id` | `uuid` | The task that holds the key; `NULL` for a refusal of the source |
| `answer_detail` | `text` | The detail of a refusal of the source (at most 1024 bytes): the absence reason, the reason it is not eligible, the stored input disposition, or why it is corrupt; `NULL` for the key answers and for `SOURCE_LIVE` |
| `source_task_id` | `uuid` | The source task of a `TASK_RERUN` answer; `NULL` for `TASK_SEND` |
| `recorded_at` | `timestamptz` | The time of the answering statement |
| `expires_at` | `timestamptz` | `recorded_at` plus the retention period of the send's class; `NULL` for `forever` |

`horsies_send_in` writes a row in the caller's transaction, so a rollback removes it. A send that enqueued writes no
row: its task is the answer. A send whose retention class is not registered writes no row: the command id stays
unused, and a new transaction can send it once the class is registered. `horsies_command_result(p_command_id)`
answers `ANSWER` (an unexpired row), else `TASK` (a live or history task holds the id), else `NOT_RECORDED`. An answer
past `expires_at` reads as not recorded; the reaper's key reservation cleanup deletes it
(`horsies_command_answer_cleanup`). `horsies_rerun_in` and `horsies_rerun_in_refusal` write the rows of a rerun in the
same way; `horsies_rerun_command_result(p_command_id)` reads them, and for a task it also returns the task's rerun
lineage.

## horsies_schedule_state

Scheduler execution tracking.

| Column | Type | Description |
| ------ | ---- | ----------- |
| `schedule_name` | `varchar(255)` PK | Schedule identifier |
| `next_run_at` | `timestamptz` | Next scheduled time |
| `last_run_at` | `timestamptz` | Last execution time |
| `last_task_id` | `uuid` | Most recent task id; set exactly when `last_run_at` is |
| `run_count` | `integer` | Total executions |
| `config_hash` | `bytea` | Configuration hash, 32 bytes |
| `updated_at` | `timestamptz` | Last state update |
| `refused_slot_at` | `timestamptz` | `next_run_at` of the slot whose fires the database refused last; `NULL` until the first refused fire |
| `refused_fires` | `integer` | How many fires of that slot were refused (1 or more); `NULL` until the first refused fire. At the third refused fire the scheduler moves the row past the slot |

## Notifications

A task insert owes `task_new` (the task id), `task_queue_<queue>` (the payload `new`) and
`horsies_task_status` (the task id). A status change other than the change to `RUNNING` owes
`horsies_task_status`. The terminalization move owes `task_done` and `horsies_task_status` itself, because the
move deletes the live row. A run insert and each run status change owe `horsies_run_status`; a change to a
terminal status, `PAUSED` or `BLOCKED` also owes `horsies_run_done` first. A worker snapshot owes
`horsies_worker_state`. The cancel of a `RUNNING` task owes `horsies_task_cancel` (the task id and the claim
generation); a worker that holds that run gives the cancel to its child. Notifications are internal wake-up
signals, not a public schema.

### Owed notices

A write calls no `pg_notify`. It calls `horsies_owe_notice(channel, payload)`, which stores one row in
`horsies_notice_outbox` in the writing transaction. A drain, `horsies_send_owed_notices(limit)`, sends the rows after
the commit:

- The drain runs in a transaction of its own. It takes at most `limit` committed rows in id order
  (`FOR UPDATE SKIP LOCKED`), deletes them, calls `pg_notify` for each, and commits with `synchronous_commit` off.
  A drain in a transaction that already wrote is refused with `55000`; a `limit` below 1 with `22023`.
- The drain deletes only `UNLOGGED` rows, so it writes no WAL before its commit record, and its commit does not wait
  for a synchronous standby. PostgreSQL holds its notify lock (one for the whole server) only for the queue insert and
  the commit record of the drain, not across a replication round trip.
- A write that rolls back owes nothing. Two drains never send one row twice.
- `horsies_owe_notice` refuses (`22023`) what `pg_notify` refuses: a `NULL` or empty channel, a channel of 64 bytes or
  more, a payload of 8000 bytes or more. It also refuses a `NULL` or empty payload: the empty payload is the gap
  notice (below). A refusal fails the write.

Each horsies process drains with the main pool of its handle. A drain runs when a write of the process ends, at each
turn of a worker's claim loop, when the handle reads the commit of a send in the caller's transaction (see
[Send in your transaction](/horsies/operations/send-in-your-transaction/)), and once at the close of a handle on
which a write ended or a commit was read. One drain takes at most 1048 rows (8 MiB of payloads of the largest size);
a drain that takes 1048 rows is followed by one more. At most one drain runs at a time on one handle.

### What a listener reads

For every channel above:

- **After the commit.** A notice comes after the commit of its write, about one client round trip later: the process
  that wrote drains when its write ends. A write that no running process ends (for example a row that another
  program inserts) is sent by the next drain of any horsies process: at most `notify_poll_interval_ms` later while a
  worker runs.
- **No order across tasks.** Two drains can send at the same time and commit in either order. Do not read an order
  of tasks from the order of the notices.
- **The empty payload is a gap.** A notice with an empty payload means: notices of this channel were not sent, so
  read the state again. This holds on `task_new` too, where the gap notice carries no task id. The outbox holds at most
  65,536 rows. `horsies_owe_notice` reads the bound at each id that is a multiple of 1024 (the oldest owed id, through
  the primary key): when the new id is 65,536 or more above the oldest owed id, the notice is not stored, and
  `horsies_notice_overflow` gets one row for its channel. While that table holds a row, every owed notice is not
  stored, and its channel gets a row. The next drain deletes the overflow rows and sends one notice with an empty
  payload on each of their channels.
- **The bound.** With no drain, the outbox holds at most 65,536 rows plus the ids that writes take after the last
  check (up to 1023), plus the rows of the transactions that were open at that check. The largest single write, a
  workflow start of 10,000 ready nodes, owes 30,002 rows, so one write does not reach the bound alone.
- **A crash or a failover.** Both tables are `UNLOGGED`: a crash restart or a promoted standby starts with them empty.
  The owed notices are lost; each listener reads a gap at its reconnect.

### horsies_notice_outbox

| Column | Type | Description |
| ------ | ---- | ----------- |
| `id` | `bigint` PK | From the sequence `horsies_notice_outbox_id`, in the order the writes owe the notices |
| `channel` | `text` | The channel; fewer than 64 bytes |
| `payload` | `text` | The payload; 1 to 7999 bytes |

### horsies_notice_overflow

| Column | Type | Description |
| ------ | ---- | ----------- |
| `channel` | `text` | A channel whose notice was not stored. At most one row per channel and per transaction that was open when the first row of the channel committed |

## Trust Boundary

Treat **database write access as task-execution privilege**: anyone who can INSERT into `horsies_tasks` can run
any registered task with any input that passes its typed signature, and can read stored results and tracebacks.
There is no separate authentication layer between the tables and the workers. Task names resolve only against
the in-process registry, so rows cannot trigger arbitrary imports or code loading, but scope DB credentials
accordingly.

The worker role also needs `CREATE` on the partition parents: workers create heartbeat and history partitions
ahead of writes. A deployment that withholds it must run an external coverage job.

## Automatic Retention Cleanup

| Data | Mechanism | Config |
|------|-----------|--------|
| Terminal task records | Partition drop by retention class (assigned at enqueue; default 30-day class, explicit `None` = forever) | none — per-task class |
| Heartbeats | Hourly partition drop, `heartbeat_leaf_horizon_hours` after the hour ends | `heartbeat_leaf_horizon_hours` |
| Terminal workflow records (`horsies_workflows`, `horsies_workflow_tasks`, `horsies_workflow_events`) | Batched row delete by the reaper sweep | `terminal_record_retention_hours` |
| Worker states | Batched row delete, same sweep | `worker_state_retention_hours` |
| Worker liveness generations (`horsies_worker_liveness`) | Batched row delete, same sweep: rows of workers that own no CLAIMED or RUNNING row and whose lock no session holds. The first sweep that finds such a row marks it (`lock_free_seen_at`) and keeps it; a sweep after the mark is the row's regain bound old deletes it. A row with no recorded regain bound is deleted at once | none |
| Worker capabilities (`horsies_worker_capabilities`) | Batched row delete, same sweep: rows that no liveness row names and that no acquisition named for a day | none |

Workflow-record deletes run in batches of `retention_delete_batch_size` rows (default 500), one transaction per
batch. A batch counts the node rows and the event rows of its workflows, and always takes its first workflow, so a
workflow with more rows than the batch size is deleted alone. A batch deletes the events and the nodes of its
workflows with them; deleting a workflow also removes its unconsumed progression evidence and its recovery count
(the cascades above). A history class that is shorter than `terminal_record_retention_hours` drops the history
row of a moved task before the workflow retention deletes its `TASK_MOVED` event, so the locator of that event
then finds no row. See [Retention Config](../../configuration/retention-config#row-delete-sweep).

The partition-drop mechanism's cost character, measured with the
mechanism as the only variable (the delete arm reproducing the
pre-0.5.0 retention statement shape): **deleting scales with the
retired population; dropping does not**. Net of round trips, retiring
100,000 rows cost ~8.2 s by batched delete against ~111 ms by drop;
300,000 rows cost ~25.8 s against ~112 ms. A delete also reclaims no
space at the moment it runs — tuples are marked dead, vacuum later
returns most of the space to reuse, and roughly a quarter of the
original file stays allocated unless `VACUUM FULL` takes an exclusive
lock. A drop unlinks the partition's files: the full size returns
immediately, with no vacuum debt. (The comparison's arms are
shape-faithful to what each version actually retires, not
byte-identical.)

## File Location

`core/baseline/` (migration 1000); `core/migrations/` (each later migration); `core/src/broker/migrations.rs` (the
install).
