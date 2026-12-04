-- horsies schema migration 1039: the run action records.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1039 is refused by the checksum. The migration changes the contract, so it runs only
-- inside the advance to release line 3.
--
-- Changes:
-- - horsies_run_actions (new): one row per registered action of a run (an entry), with the task insert fields and the
--   node output copied at registration, its place in the run (completion_seq), its state and its retry facts. No
--   function writes it in this migration.
-- - horsies_graph_node_actions (new): one row per task node that declares an action, with the nine stored facts of
--   the declaration. No row: the node declares no action. horsies_run_start_nodes writes it.
-- - horsies_run_events: the kind CHECK horsies_run_events_kind_shape is replaced and validated. RUN_ENDED may carry an
--   operator reason; ACTION_SKIPPED may have no task; the run-level kinds BLOCK_RETRIED (with the blocked reason that
--   was cleared), ATTACHED_ACTIONS_STARTED and ATTACHED_ACTIONS_ENDED are new; operator_reason is 1 to 1,024 bytes and
--   signal_dedup_key 1 to 255 bytes when set. Every other arm is the arm of migration 1037.
-- - horsies_runs: the index idx_horsies_runs_actions_phase of the runs in RUNNING_IF_NOT_COMPLETE_ACTIONS or BLOCKED;
--   the nullable columns cancel_task_policy (PENDING_OR_CLAIMED_ONLY, INCLUDE_RUNNING) and cancel_actions
--   (RUN_IF_NOT_COMPLETE_ACTIONS, SKIP_IF_NOT_COMPLETE_ACTIONS), both set exactly on a run that a cancel ended
--   (status CANCELLED, or intended_end CANCELLED), and RUN_IF_NOT_COMPLETE_ACTIONS on a run whose intended end is
--   CANCELLED. Each CANCELLED run gets (PENDING_OR_CLAIMED_ONLY, SKIP_IF_NOT_COMPLETE_ACTIONS): the cancel before this
--   migration skipped the pending nodes, cancelled the enqueued and claimed tasks and let the running tasks finish,
--   and no action existed.
-- - horsies_run_cancel (same arguments and result): writes (PENDING_OR_CLAIMED_ONLY, SKIP_IF_NOT_COMPLETE_ACTIONS) on
--   each run that it cancels.
-- - The start functions horsies_run_start, horsies_run_child_start, horsies_run_start_tree, horsies_run_start_nodes
--   and horsies_run_tree_check take the slot p_node_actions text[] after the last node array: per node NULL or the
--   JSON object of its action declaration. horsies_run_tree_check refuses (22023), before any write, a declaration
--   on a sub-workflow node and a declaration that is not a JSON object. Each form of migration 1038 is dropped by
--   its argument types, and the new form is created.
--
-- Labels: Exclusive (CHECKs validated on horsies_runs and horsies_run_events, an index built on horsies_runs without
-- CONCURRENTLY, and a write of the CANCELLED runs), NeedsAdvance (constraints added to existing tables, and a build
-- before this migration calls the old start forms).
--
-- Rules of the file: objects in the current schema, no transaction control.

------------------------------------------------------------------------------------------------------------------------
-- The action entries of a run (horsies_run_actions)
------------------------------------------------------------------------------------------------------------------------

-- run_id is the run that owns the entry; a purge of the run removes its entries. The run that registered an ATTACHED
-- entry (attached_from_run_id) can be purged first, so it has no foreign key. task_id names the latest action task of
-- the entry; the task row moves to history, so it has no foreign key. failed_attempts counts the failed ends of the
-- current series; its ceiling is the ceiling of horsies_tasks.max_retries. No column has a default: every insert
-- names every value.
CREATE TABLE horsies_run_actions (
    id                   uuid PRIMARY KEY,
    run_id               uuid NOT NULL REFERENCES horsies_runs (id) ON DELETE CASCADE,
    completion_seq       integer NOT NULL,
    entry_kind           text NOT NULL,
    attached_from_run_id uuid,
    source_node_index    integer NOT NULL,
    task_name            character varying(255) NOT NULL,
    queue_name           character varying(100) NOT NULL,
    priority             integer NOT NULL,
    execution            text NOT NULL,
    max_retries          integer NOT NULL,
    task_options         text,
    retention_class_key  text NOT NULL,
    output_parameter     text NOT NULL,
    node_output          text NOT NULL,
    bound_arguments      text NOT NULL,
    input_bound          bigint NOT NULL,
    state                text NOT NULL,
    failed_attempts      smallint NOT NULL,
    next_due_at          timestamp with time zone,
    task_id              uuid,
    last_error           text,
    registered_at        timestamp with time zone NOT NULL,
    state_changed_at     timestamp with time zone NOT NULL,
    CONSTRAINT horsies_run_actions_seq_positive CHECK (completion_seq >= 1),
    CONSTRAINT horsies_run_actions_seq_unique UNIQUE (run_id, completion_seq),
    CONSTRAINT horsies_run_actions_kind_known CHECK (entry_kind IN ('OWN', 'ATTACHED')),
    CONSTRAINT horsies_run_actions_attached_by_kind CHECK (
        (entry_kind = 'ATTACHED') = (attached_from_run_id IS NOT NULL)
    ),
    CONSTRAINT horsies_run_actions_state_known CHECK (
        state IN ('REGISTERED', 'RUNNING', 'RETRY_WAIT', 'FAILED', 'DONE', 'SKIPPED', 'NOT_RUN')
    ),
    CONSTRAINT horsies_run_actions_attempts_bounded CHECK (failed_attempts BETWEEN 0 AND 20),
    CONSTRAINT horsies_run_actions_due_by_state CHECK ((next_due_at IS NOT NULL) = (state = 'RETRY_WAIT')),
    CONSTRAINT horsies_run_actions_task_by_state CHECK (
        (state = 'REGISTERED' AND task_id IS NULL AND failed_attempts = 0)
        OR (state IN ('RUNNING', 'RETRY_WAIT', 'DONE') AND task_id IS NOT NULL)
        OR state IN ('FAILED', 'SKIPPED', 'NOT_RUN')
    ),
    CONSTRAINT horsies_run_actions_failed_by_state CHECK (
        state NOT IN ('RETRY_WAIT', 'FAILED') OR failed_attempts >= 1
    ),
    CONSTRAINT horsies_run_actions_error_by_attempts CHECK ((last_error IS NOT NULL) = (failed_attempts >= 1)),
    CONSTRAINT horsies_run_actions_max_retries_bounded CHECK (max_retries BETWEEN 0 AND 20),
    CONSTRAINT horsies_run_actions_priority_range CHECK (priority BETWEEN 1 AND 100),
    CONSTRAINT horsies_run_actions_queue_name_length CHECK (octet_length(queue_name) <= 52),
    CONSTRAINT horsies_run_actions_output_parameter_length CHECK (octet_length(output_parameter) BETWEEN 1 AND 255),
    CONSTRAINT horsies_run_actions_input_bound_positive CHECK (input_bound >= 1)
);
-- The entry of an action task: the end of the task finds its entry by the task id.
CREATE UNIQUE INDEX horsies_run_actions_task_idx ON horsies_run_actions (task_id) WHERE task_id IS NOT NULL;
-- The entries whose retry is due.
CREATE INDEX horsies_run_actions_due_retry_idx ON horsies_run_actions (next_due_at) WHERE state = 'RETRY_WAIT';

------------------------------------------------------------------------------------------------------------------------
-- The action declaration of a node (horsies_graph_node_actions)
------------------------------------------------------------------------------------------------------------------------

-- A task node only. The execution and retention CHECKs are those of the task facts of a node
-- (horsies_graph_nodes_task_facts_by_kind).
CREATE TABLE horsies_graph_node_actions (
    node_row_id         uuid PRIMARY KEY REFERENCES horsies_graph_nodes (id) ON DELETE CASCADE,
    task_name           character varying(255) NOT NULL,
    output_parameter    text NOT NULL,
    bound_arguments     text NOT NULL,
    queue_name          character varying(100) NOT NULL,
    priority            integer NOT NULL,
    execution           text NOT NULL,
    max_retries         integer NOT NULL,
    task_options        text,
    retention_class_key text NOT NULL,
    CONSTRAINT horsies_graph_node_actions_priority_range CHECK (priority BETWEEN 1 AND 100),
    CONSTRAINT horsies_graph_node_actions_max_retries_bounded CHECK (max_retries BETWEEN 0 AND 20),
    CONSTRAINT horsies_graph_node_actions_queue_name_length CHECK (octet_length(queue_name) <= 52),
    CONSTRAINT horsies_graph_node_actions_execution_known CHECK (
        execution IN ('ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD')
    ),
    CONSTRAINT horsies_graph_node_actions_output_parameter_length CHECK (
        octet_length(output_parameter) BETWEEN 1 AND 255
    ),
    CONSTRAINT horsies_graph_node_actions_retention_class_known CHECK (
        retention_class_key = 'forever'
        OR retention_class_key ~ '^standard_([1-9][0-9]{0,2}|1[0-7][0-9]{2}|18[01][0-9]|182[0-5])d$'
    )
);

------------------------------------------------------------------------------------------------------------------------
-- Run events (horsies_run_events)
------------------------------------------------------------------------------------------------------------------------

-- Each change widens an arm or adds a kind, and both length columns are NULL on every row that a build before this
-- migration wrote, so the validation refuses no stored row. RUN_ENDED leaves the plain arm: an operator end may carry
-- a reason. ACTION_SKIPPED of an entry that never started has no task. BLOCK_RETRIED carries the reason that the retry
-- cleared and no operator reason.
ALTER TABLE horsies_run_events DROP CONSTRAINT horsies_run_events_kind_shape;
ALTER TABLE horsies_run_events
    ADD CONSTRAINT horsies_run_events_kind_shape CHECK (
        (
            (
                event_kind IN (
                    'RUN_STARTED', 'RUN_ENDED', 'RUN_PAUSED', 'RUN_RESUMED', 'RUN_BLOCKED', 'ACTIONS_STARTED',
                    'ACTIONS_ENDED', 'ACTION_SKIPPED', 'ACTION_RETRYING', 'SIGNAL_RECEIVED', 'STATUS_VALUE_SET',
                    'BLOCK_RETRIED', 'ATTACHED_ACTIONS_STARTED', 'ATTACHED_ACTIONS_ENDED'
                )
                AND run_level_run_id IS NOT NULL AND run_level_run_id = run_id
                AND graph_node_row_id IS NULL AND history_class IS NULL AND terminalization_kind IS NULL
                AND (
                    (
                        event_kind IN (
                            'RUN_STARTED', 'RUN_PAUSED', 'RUN_RESUMED', 'ACTIONS_STARTED', 'ACTIONS_ENDED',
                            'ATTACHED_ACTIONS_STARTED', 'ATTACHED_ACTIONS_ENDED'
                        )
                        AND task_id IS NULL AND blocked_reason IS NULL AND operator_reason IS NULL
                        AND signal_dedup_key IS NULL AND status_key IS NULL
                    )
                    OR (
                        event_kind = 'RUN_ENDED'
                        AND task_id IS NULL AND blocked_reason IS NULL AND signal_dedup_key IS NULL
                        AND status_key IS NULL
                    )
                    OR (
                        event_kind = 'RUN_BLOCKED'
                        AND blocked_reason IS NOT NULL
                        AND blocked_reason IN (
                            'IF_NOT_COMPLETE_ACTION_FAILED', 'GRAPH_BUILDER_NOT_REGISTERED', 'RECORD_UNREADABLE',
                            'UNHANDLED_EXCEPTION', 'JOURNAL_MISMATCH', 'INPUT_CHANGED', 'STEP_NOT_IN_USES',
                            'SEGMENT_FULL', 'CONSECUTIVE_TURN_CRASH_LIMIT_REACHED'
                        )
                        AND task_id IS NULL AND operator_reason IS NULL AND signal_dedup_key IS NULL
                        AND status_key IS NULL
                    )
                    OR (
                        event_kind = 'BLOCK_RETRIED'
                        AND blocked_reason IS NOT NULL
                        AND blocked_reason IN (
                            'IF_NOT_COMPLETE_ACTION_FAILED', 'GRAPH_BUILDER_NOT_REGISTERED', 'RECORD_UNREADABLE',
                            'UNHANDLED_EXCEPTION', 'JOURNAL_MISMATCH', 'INPUT_CHANGED', 'STEP_NOT_IN_USES',
                            'SEGMENT_FULL', 'CONSECUTIVE_TURN_CRASH_LIMIT_REACHED'
                        )
                        AND task_id IS NULL AND operator_reason IS NULL AND signal_dedup_key IS NULL
                        AND status_key IS NULL
                    )
                    OR (
                        event_kind = 'ACTION_SKIPPED'
                        AND operator_reason IS NOT NULL
                        AND blocked_reason IS NULL AND signal_dedup_key IS NULL AND status_key IS NULL
                    )
                    OR (
                        event_kind = 'ACTION_RETRYING'
                        AND task_id IS NOT NULL
                        AND blocked_reason IS NULL AND operator_reason IS NULL AND signal_dedup_key IS NULL
                        AND status_key IS NULL
                    )
                    OR (
                        event_kind = 'SIGNAL_RECEIVED'
                        AND signal_dedup_key IS NOT NULL
                        AND task_id IS NULL AND blocked_reason IS NULL AND operator_reason IS NULL
                        AND status_key IS NULL
                    )
                    OR (
                        event_kind = 'STATUS_VALUE_SET'
                        AND status_key IS NOT NULL
                        AND task_id IS NULL AND blocked_reason IS NULL AND operator_reason IS NULL
                        AND signal_dedup_key IS NULL
                    )
                )
            )
            OR (
                event_kind IN ('NODE_READY', 'NODE_ENQUEUED', 'WAIT_OPENED', 'WAIT_RESOLVED')
                AND graph_node_row_id IS NOT NULL AND run_level_run_id IS NULL AND task_id IS NULL
                AND history_class IS NULL AND terminalization_kind IS NULL AND blocked_reason IS NULL
                AND operator_reason IS NULL AND signal_dedup_key IS NULL AND status_key IS NULL
            )
            OR (
                event_kind = 'TASK_MOVED'
                AND graph_node_row_id IS NOT NULL AND run_level_run_id IS NULL AND task_id IS NOT NULL
                AND blocked_reason IS NULL AND operator_reason IS NULL AND signal_dedup_key IS NULL
                AND status_key IS NULL
                AND history_class IS NOT NULL
                AND (
                    history_class = 'forever'
                    OR history_class ~ '^standard_([1-9][0-9]{0,2}|1[0-7][0-9]{2}|18[01][0-9]|182[0-5])d$'
                )
                -- The kinds of horsies_task_history less COMPLETE_FUSED and CANCEL_ADMIN, which the move refuses for
                -- a workflow task, and RUN_CANCEL_RUNNING, the kind of a running task that a run cancel stops.
                AND terminalization_kind IS NOT NULL
                AND terminalization_kind IN (
                    'COMPLETE_LOCKED', 'FAIL_RUNNING', 'FAIL_STALE', 'EXPIRE_CLAIMED', 'EXPIRE_PENDING',
                    'CANCEL_ORPHAN', 'CANCEL_ORPHAN_SWEEP', 'PAUSE_ABANDON_CLAIM', 'PAUSE_ABANDON_CLAIM_BATCH',
                    'PAUSE_ABANDON_SWEEP', 'RUN_CANCEL_CLAIM', 'RUN_CANCEL_CLAIM_BATCH',
                    'RUN_CANCEL_SWEEP', 'RUN_CANCEL_RUNNING'
                )
            )
        )
        -- An empty reason or key is no reason or key: NULL.
        AND (operator_reason IS NULL OR octet_length(operator_reason) BETWEEN 1 AND 1024)
        AND (signal_dedup_key IS NULL OR octet_length(signal_dedup_key) BETWEEN 1 AND 255)
    );

------------------------------------------------------------------------------------------------------------------------
-- Runs (horsies_runs): the index of the runs that run their actions or are blocked, and the cancel policy
------------------------------------------------------------------------------------------------------------------------

-- Readers: the recovery case of a run that runs its actions, and the fleet gauge.
CREATE INDEX idx_horsies_runs_actions_phase ON horsies_runs (status)
    WHERE status IN ('RUNNING_IF_NOT_COMPLETE_ACTIONS', 'BLOCKED');

-- Nullable with no default: a catalog change that reads no row.
ALTER TABLE horsies_runs
    ADD COLUMN cancel_task_policy text,
    ADD COLUMN cancel_actions text;

-- The cancel before this migration skipped the PENDING and READY nodes, cancelled the tasks of the ENQUEUED nodes
-- (enqueued and claimed) and let the running tasks finish: PENDING_OR_CLAIMED_ONLY. No action existed:
-- SKIP_IF_NOT_COMPLETE_ACTIONS. No stored run has intended_end CANCELLED.
UPDATE horsies_runs
SET cancel_task_policy = 'PENDING_OR_CLAIMED_ONLY', cancel_actions = 'SKIP_IF_NOT_COMPLETE_ACTIONS'
WHERE status = 'CANCELLED';

-- One ALTER TABLE: the four CHECKs are validated in one scan. The policy is a fact of how a cancel ended the run, so
-- it is set exactly on a run whose status or intended end is CANCELLED. A run whose intended end is CANCELLED runs its
-- actions, so its actions policy is RUN_IF_NOT_COMPLETE_ACTIONS; the end write clears intended_end, so a terminal
-- CANCELLED run holds either value. Each comparison with intended_end is NULL-safe: a NULL arm passes a CHECK.
ALTER TABLE horsies_runs
    ADD CONSTRAINT horsies_runs_cancel_task_policy_known CHECK (
        cancel_task_policy IN ('PENDING_OR_CLAIMED_ONLY', 'INCLUDE_RUNNING')
    ),
    ADD CONSTRAINT horsies_runs_cancel_actions_known CHECK (
        cancel_actions IN ('RUN_IF_NOT_COMPLETE_ACTIONS', 'SKIP_IF_NOT_COMPLETE_ACTIONS')
    ),
    ADD CONSTRAINT horsies_runs_cancel_policy_by_state CHECK (
        (cancel_task_policy IS NOT NULL) = (status = 'CANCELLED' OR intended_end IS NOT DISTINCT FROM 'CANCELLED')
        AND (cancel_actions IS NOT NULL) = (status = 'CANCELLED' OR intended_end IS NOT DISTINCT FROM 'CANCELLED')
    ),
    ADD CONSTRAINT horsies_runs_cancel_actions_by_intended_end CHECK (
        intended_end IS DISTINCT FROM 'CANCELLED'
        OR cancel_actions IS NOT DISTINCT FROM 'RUN_IF_NOT_COMPLETE_ACTIONS'
    );

------------------------------------------------------------------------------------------------------------------------
-- The user cancel writes the policy
------------------------------------------------------------------------------------------------------------------------

-- horsies_run_cancel: newest text core/migrations/1036_run_function_names.sql:4820
CREATE OR REPLACE FUNCTION horsies_run_cancel(p_workflow_id uuid, p_release_line integer)
    RETURNS TABLE (outcome text, observed_status text, cancelled_workflow_ids uuid[], cancelled_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_status text;
    v_level uuid[] := ARRAY[p_workflow_id];
    v_tree uuid[] := ARRAY[p_workflow_id];
    v_locked uuid[];
    v_cancelled_tasks uuid[];
    v_levels integer := 0;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_run_cancel');
    PERFORM horsies_run_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::text, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    IF v_status NOT IN ('ACTIVE', 'PAUSED') THEN
        RETURN QUERY SELECT 'NOT_CANCELLABLE'::text, v_status, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    LOOP
        v_levels := v_levels + 1;
        IF v_levels > c_max_levels THEN
            RAISE EXCEPTION 'workflow % has descendants deeper than the depth limit', p_workflow_id
                USING ERRCODE = 'data_corrupted';
        END IF;
        v_level := ARRAY(SELECT w.id FROM horsies_runs w WHERE w.parent_run_id = ANY(v_level) ORDER BY w.id);
        EXIT WHEN cardinality(v_level) = 0;
        v_locked := ARRAY(
            SELECT w.id FROM horsies_runs w
            WHERE w.id = ANY(v_level) AND w.status IN ('ACTIVE', 'PAUSED')
            ORDER BY w.id
            FOR UPDATE
        );
        v_tree := v_tree || v_locked;
    END LOOP;

    PERFORM 1 FROM horsies_tasks t
    JOIN horsies_graph_nodes n ON n.task_id = t.id
    WHERE n.run_id = ANY(v_tree) AND n.status IN ('ENQUEUED', 'RUNNING')
    ORDER BY t.id
    FOR UPDATE OF t;
    PERFORM 1 FROM horsies_graph_nodes n
    WHERE n.run_id = ANY(v_tree) AND n.status IN ('PENDING', 'READY', 'ENQUEUED', 'RUNNING')
    ORDER BY n.id
    FOR UPDATE;

    -- The user cancel: pending and claimed tasks only, and no action runs.
    UPDATE horsies_runs w
    SET status = 'CANCELLED', completed_at = now(), updated_at = now(),
        cancel_task_policy = 'PENDING_OR_CLAIMED_ONLY', cancel_actions = 'SKIP_IF_NOT_COMPLETE_ACTIONS'
    WHERE w.id = ANY(v_tree) AND w.status IN ('ACTIVE', 'PAUSED');
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_cancelled_tasks
    FROM horsies_cancel_nodes_of_cancelled_run(v_tree) AS o
    WHERE o.outcome = 'APPLIED';
    UPDATE horsies_graph_nodes n
    SET status = 'SKIPPED', completed_at = now()
    WHERE n.run_id = ANY(v_tree)
      AND (
          n.status IN ('PENDING', 'READY')
          OR (n.status = 'ENQUEUED' AND n.task_id = ANY(v_cancelled_tasks))
          OR (n.status = 'ENQUEUED' AND n.node_kind = 'CHILD_GRAPH' AND n.child_run_id IS NULL)
      );
    RETURN QUERY SELECT 'CANCELLED'::text, 'CANCELLED'::text, v_tree, v_cancelled_tasks;
END;
$$;

------------------------------------------------------------------------------------------------------------------------
-- The start functions carry the action declaration of each node
------------------------------------------------------------------------------------------------------------------------

-- Each start function takes one slot more after the last node array: p_node_actions text[], per node NULL (the node
-- declares no action) or one JSON object with the nine stored facts of its declaration (task_name, output_parameter,
-- bound_arguments, queue_name, priority, execution, max_retries, task_options, retention_class_key). The slot text is
-- not stored. horsies_run_tree_check refuses, before any write, a declaration on a sub-workflow node and a
-- declaration that is not a JSON object; horsies_run_start_nodes writes one horsies_graph_node_actions row per
-- declaration. Each form of migration 1038 is dropped by its argument types, and the new form is created.
DROP FUNCTION horsies_run_tree_check(
    uuid, integer, integer, uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[], uuid[],
    integer[], text[], text[], text[], text[], integer[], text[], text[], text[], text[], text[], text[], integer[],
    text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[], uuid[],
    integer[], text[]
);

DROP FUNCTION horsies_run_start_nodes(
    uuid[], uuid[], integer[], text[], text[], text[], text[], integer[], text[], text[], text[], text[], text[],
    text[], integer[], text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[]
);

DROP FUNCTION horsies_run_start_tree(
    uuid, integer, uuid, uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[],
    timestamp with time zone, uuid, text, bytea, uuid[], integer[], text[], text[], text[], text[], integer[], text[],
    text[], text[], text[], text[], text[], integer[], text[], integer[], text[], timestamp with time zone[], text[],
    boolean[], text[], text[], text[], uuid[], integer[], text[]
);

DROP FUNCTION horsies_run_child_start(
    uuid, integer, text, text, timestamp with time zone, uuid[], text[], text[], text[], integer[], text[], uuid[],
    integer[], integer[], uuid[], integer[], text[], text[], text[], text[], integer[], text[], text[], text[], text[],
    text[], text[], integer[], text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[],
    text[], text[], uuid[], integer[], text[]
);

DROP FUNCTION horsies_run_start(
    uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[], timestamp with time zone, uuid[],
    integer[], text[], text[], text[], text[], integer[], text[], text[], text[], text[], text[], text[], integer[],
    text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[], uuid[],
    integer[], text[], text, text, bytea, smallint, bytea, integer
);

-- horsies_run_tree_check: newest text core/migrations/1038_allow_failed_only.sql:188
CREATE FUNCTION horsies_run_tree_check(
    p_top_parent_workflow_id uuid,
    p_top_parent_task_index integer,
    p_top_depth integer,
    p_workflow_ids uuid[],
    p_names text[],
    p_definition_keys text[],
    p_on_errors text[],
    p_output_task_indexes integer[],
    p_success_policies text[],
    p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[],
    p_depths integer[],
    p_node_workflow_ids uuid[],
    p_node_task_indexes integer[],
    p_node_ids text[],
    p_node_task_names text[],
    p_node_inputs text[],
    p_node_queue_names text[],
    p_node_priorities integer[],
    p_node_dependencies text[],
    p_node_args_from text[],
    p_node_workflow_ctx_from text[],
    p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[],
    p_node_join_types text[],
    p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[],
    p_node_executions text[],
    p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[],
    p_node_is_subworkflow boolean[],
    p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[],
    p_node_sub_workflow_params text[],
    p_node_actions text[],
    p_failed_workflow_ids uuid[],
    p_failed_task_indexes integer[],
    p_failed_results text[]
) RETURNS void
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    PERFORM horsies_run_start_check(
        p_workflow_ids, p_names, p_on_errors, p_parent_workflow_ids, p_parent_task_indexes, p_depths,
        p_top_parent_workflow_id, p_top_parent_task_index, p_top_depth,
        ARRAY[cardinality(p_definition_keys), cardinality(p_output_task_indexes), cardinality(p_success_policies)],
        p_node_workflow_ids, p_node_task_indexes,
        ARRAY[cardinality(p_node_task_indexes), cardinality(p_node_ids), cardinality(p_node_task_names),
              cardinality(p_node_inputs), cardinality(p_node_queue_names), cardinality(p_node_priorities),
              cardinality(p_node_dependencies), cardinality(p_node_args_from),
              cardinality(p_node_workflow_ctx_from), cardinality(p_node_allow_failed_dependencies),
              cardinality(p_node_allow_failed_dependency_indices),
              cardinality(p_node_join_types), cardinality(p_node_min_successes), cardinality(p_node_task_options),
              cardinality(p_node_max_retries), cardinality(p_node_executions), cardinality(p_node_good_untils),
              cardinality(p_node_retention_class_keys), cardinality(p_node_is_subworkflow),
              cardinality(p_node_sub_workflow_names), cardinality(p_node_sub_definition_keys),
              cardinality(p_node_sub_workflow_params), cardinality(p_node_actions)],
        array_position(p_node_workflow_ids, NULL) IS NOT NULL OR array_position(p_node_task_indexes, NULL) IS NOT NULL
        OR array_position(p_node_task_names, NULL) IS NOT NULL OR array_position(p_node_inputs, NULL) IS NOT NULL
        OR array_position(p_node_queue_names, NULL) IS NOT NULL OR array_position(p_node_priorities, NULL) IS NOT NULL
        OR array_position(p_node_dependencies, NULL) IS NOT NULL
        OR array_position(p_node_allow_failed_dependencies, NULL) IS NOT NULL
        OR array_position(p_node_join_types, NULL) IS NOT NULL
        OR array_position(p_node_is_subworkflow, NULL) IS NOT NULL,
        coalesce(p_failed_workflow_ids, ARRAY[]::uuid[]), coalesce(p_failed_task_indexes, ARRAY[]::integer[]),
        coalesce(p_failed_results, ARRAY[]::text[])
    );
    PERFORM horsies_run_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_node_allow_failed_dependency_indices) AS l(list_text)
            WHERE l.list_text IS NOT NULL AND NOT horsies_run_is_ascending_index_list(l.list_text)
        ),
        'p_node_allow_failed_dependency_indices: a list is not a JSON array of node indexes in strictly '
        'ascending order'
    );
    -- The action declaration of a node is on a task node only, and it is a JSON object. The core builds the text, so
    -- a text that is not JSON is a defect of the core: its cast fails (22P02), and the start rolls back.
    PERFORM horsies_run_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_node_actions, p_node_is_subworkflow) AS a(action_text, is_subworkflow)
            WHERE a.action_text IS NOT NULL AND a.is_subworkflow
        ),
        'p_node_actions: a sub-workflow node declares an action'
    );
    PERFORM horsies_run_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_node_actions) AS a(action_text)
            WHERE a.action_text IS NOT NULL AND jsonb_typeof(a.action_text::jsonb) <> 'object'
        ),
        'p_node_actions: an action declaration is not a JSON object'
    );
    PERFORM horsies_run_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                 WITH ORDINALITY AS c(parent_id, parent_index, position)
            WHERE c.position > 1
              AND NOT EXISTS (
                  SELECT 1
                  FROM unnest(p_node_workflow_ids, p_node_task_indexes, p_node_is_subworkflow, p_node_dependencies)
                       AS n(run_id, node_index, is_subworkflow, dependencies)
                  WHERE n.run_id = c.parent_id AND n.node_index = c.parent_index
                    AND n.is_subworkflow AND n.dependencies::jsonb = '[]'::jsonb
              )
        )
        AND cardinality(p_workflow_ids) - 1 = (
            SELECT count(DISTINCT (c.parent_id, c.parent_index))
            FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                 WITH ORDINALITY AS c(parent_id, parent_index, position)
            WHERE c.position > 1
        ),
        'a child workflow row names no sub-workflow root node of its parent, or a node that another child row names'
    );
    PERFORM horsies_run_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_failed_workflow_ids, p_failed_task_indexes) AS f(run_id, node_index)
            WHERE NOT EXISTS (
                      SELECT 1
                      FROM unnest(p_node_workflow_ids, p_node_task_indexes, p_node_is_subworkflow, p_node_dependencies)
                           AS n(run_id, node_index, is_subworkflow, dependencies)
                      WHERE n.run_id = f.run_id AND n.node_index = f.node_index
                        AND n.is_subworkflow AND n.dependencies::jsonb = '[]'::jsonb
                  )
               OR EXISTS (
                      SELECT 1
                      FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                           WITH ORDINALITY AS c(parent_id, parent_index, position)
                      WHERE c.position > 1 AND c.parent_id = f.run_id AND c.parent_index = f.node_index
                  )
        ),
        'a failed-node record names no sub-workflow root of the tree without a child'
    );
END;
$$;

-- horsies_run_start_nodes: newest text core/migrations/1038_allow_failed_only.sql:310
CREATE FUNCTION horsies_run_start_nodes(
    p_level uuid[],
    p_node_workflow_ids uuid[], p_node_task_indexes integer[], p_node_ids text[], p_node_task_names text[],
    p_node_inputs text[], p_node_queue_names text[], p_node_priorities integer[], p_node_dependencies text[],
    p_node_args_from text[], p_node_workflow_ctx_from text[], p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[], p_node_join_types text[], p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[], p_node_executions text[], p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[], p_node_is_subworkflow boolean[], p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[], p_node_sub_workflow_params text[], p_node_actions text[]
) RETURNS void
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    WITH RECURSIVE n AS MATERIALIZED (
        SELECT u.*, ARRAY(
            SELECT e.value::integer
            FROM jsonb_array_elements_text(u.dependencies_json::jsonb) WITH ORDINALITY AS e(value, position)
            ORDER BY e.position
        ) AS dependencies,
        CASE WHEN u.tolerated_json IS NULL THEN NULL ELSE ARRAY(
            SELECT t.value::integer
            FROM jsonb_array_elements_text(u.tolerated_json::jsonb) WITH ORDINALITY AS t(value, position)
            ORDER BY t.position
        ) END AS tolerated_indices
        FROM unnest(
                p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
                p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from,
                p_node_workflow_ctx_from, p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices,
                p_node_join_types, p_node_min_successes, p_node_task_options, p_node_max_retries,
                p_node_executions, p_node_good_untils,
                p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params
             ) AS u(run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies_json,
                    args_from, ctx_from, allow_failed_dependencies, tolerated_json, join_type, min_success,
                    task_options, max_retries,
                    execution, good_until, retention_class_key, is_subworkflow, child_workflow_name,
                    child_builder_name, child_input_given)
        WHERE u.run_id = ANY(p_level)
    ),
    edge AS MATERIALIZED (
        SELECT n.run_id, n.node_index, d.dependency
        FROM n, unnest(n.dependencies) AS d(dependency)
    ),
    upstream(run_id, node_index) AS (
        SELECT e.run_id, e.dependency
        FROM edge e
        JOIN n ON n.run_id = e.run_id AND n.node_index = e.node_index
        WHERE n.is_subworkflow
        UNION
        SELECT e.run_id, e.dependency
        FROM upstream r
        JOIN edge e ON e.run_id = r.run_id AND e.node_index = r.node_index
    )
    INSERT INTO horsies_graph_nodes (
        id, run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
        context_from, allow_failed_dependencies, allow_failed_dependency_indices, join_type, min_success,
        task_options, max_retries, execution,
        good_until, retention_class_key, downstream_child_graph, status, task_id, node_kind, child_run_id,
        child_workflow_name, child_builder_name, child_input_given, child_run_summary, result, error,
        created_at, started_at, completed_at
    )
    SELECT horsies_uuidv7(), n.run_id, n.node_index, n.node_id, n.task_name, n.input, n.queue_name, n.priority,
           n.dependencies, n.args_from::jsonb,
           CASE WHEN n.ctx_from IS NULL THEN NULL ELSE ARRAY(
               SELECT x.value FROM jsonb_array_elements_text(n.ctx_from::jsonb) WITH ORDINALITY AS x(value, position)
               ORDER BY x.position
           ) END,
           n.allow_failed_dependencies, n.tolerated_indices,
           n.join_type, n.min_success, n.task_options, n.max_retries, n.execution,
           n.good_until, n.retention_class_key,
           CASE WHEN EXISTS (
               SELECT 1 FROM upstream r WHERE r.run_id = n.run_id AND r.node_index = n.node_index
           ) THEN 'REACHABLE' ELSE 'NONE' END,
           CASE WHEN cardinality(n.dependencies) = 0 THEN 'READY' ELSE 'PENDING' END,
           NULL, CASE WHEN n.is_subworkflow THEN 'CHILD_GRAPH' ELSE 'TASK' END, NULL, n.child_workflow_name, n.child_builder_name, n.child_input_given,
           NULL, NULL, NULL, now(), NULL, NULL
    FROM n
    ORDER BY n.run_id, n.node_index;

    -- The action declaration of each node that declares one, in the nine columns of its slot text. The node insert
    -- returns no id, so the node row is found by its run and its index. A member that does not cast is a defect of
    -- the core, and the start rolls back.
    INSERT INTO horsies_graph_node_actions (
        node_row_id, task_name, output_parameter, bound_arguments, queue_name, priority, execution, max_retries,
        task_options, retention_class_key
    )
    SELECT g.id, d.declaration->>'task_name', d.declaration->>'output_parameter',
           d.declaration->>'bound_arguments', d.declaration->>'queue_name', (d.declaration->>'priority')::integer,
           d.declaration->>'execution', (d.declaration->>'max_retries')::integer, d.declaration->>'task_options',
           d.declaration->>'retention_class_key'
    FROM unnest(p_node_workflow_ids, p_node_task_indexes, p_node_actions) AS u(run_id, node_index, action_text)
    CROSS JOIN LATERAL (SELECT u.action_text::jsonb AS declaration) AS d
    JOIN horsies_graph_nodes g ON g.run_id = u.run_id AND g.node_index = u.node_index
    WHERE u.run_id = ANY(p_level) AND u.action_text IS NOT NULL
    ORDER BY g.id;
END;
$$;

-- horsies_run_start_tree: newest text core/migrations/1038_allow_failed_only.sql:393
CREATE FUNCTION horsies_run_start_tree(
    p_workflow_id uuid, p_level integer, p_top_workflow_id uuid,
    p_workflow_ids uuid[], p_names text[], p_definition_keys text[], p_on_errors text[],
    p_output_task_indexes integer[], p_success_policies text[], p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[], p_depths integer[], p_sent_at timestamp with time zone,
    p_root_workflow_id uuid, p_trace_carrier text, p_trace_id bytea,
    p_node_workflow_ids uuid[], p_node_task_indexes integer[], p_node_ids text[], p_node_task_names text[],
    p_node_inputs text[], p_node_queue_names text[], p_node_priorities integer[], p_node_dependencies text[],
    p_node_args_from text[], p_node_workflow_ctx_from text[], p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[], p_node_join_types text[], p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[], p_node_executions text[], p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[], p_node_is_subworkflow boolean[], p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[], p_node_sub_workflow_params text[], p_node_actions text[],
    p_failed_workflow_ids uuid[], p_failed_task_indexes integer[], p_failed_results text[]
) RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_root record;
    v_child uuid;
BEGIN
    IF p_level > c_max_levels THEN
        RAISE EXCEPTION 'the start of workflow % passed % levels', p_top_workflow_id, c_max_levels
            USING ERRCODE = 'internal_error';
    END IF;
    PERFORM horsies_run_start_nodes(
        ARRAY[p_workflow_id], p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
        p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from,
        p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices, p_node_join_types,
        p_node_min_successes, p_node_task_options,
        p_node_max_retries, p_node_executions, p_node_good_untils, p_node_retention_class_keys,
        p_node_is_subworkflow, p_node_sub_workflow_names, p_node_sub_definition_keys, p_node_sub_workflow_params,
        p_node_actions
    );

    FOR v_root IN
        SELECT n.node_index,
               (SELECT f.result
                FROM unnest(p_failed_workflow_ids, p_failed_task_indexes, p_failed_results) AS f(run_id, node_index,
                                                                                                 result)
                WHERE f.run_id = p_workflow_id AND f.node_index = n.node_index) AS failed_result,
               (SELECT c.position
                FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                     WITH ORDINALITY AS c(parent_id, parent_index, position)
                WHERE c.position > 1 AND c.parent_id = p_workflow_id AND c.parent_index = n.node_index) AS child_position
        FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id AND n.node_kind = 'CHILD_GRAPH' AND cardinality(n.dependencies) = 0
        ORDER BY n.node_index
    LOOP
        EXIT WHEN NOT EXISTS (
            SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE'
        );
        CASE
            WHEN v_root.failed_result IS NOT NULL THEN
                RETURN QUERY SELECT * FROM horsies_run_start_failed_node(
                    p_workflow_id, v_root.node_index, v_root.failed_result
                );
            WHEN v_root.child_position IS NOT NULL THEN
                v_child := horsies_run_start_child_row(
                    v_root.child_position::integer, p_workflow_ids, p_names, p_definition_keys, p_on_errors,
                    p_output_task_indexes, p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths,
                    p_sent_at, p_root_workflow_id, p_trace_carrier, p_trace_id
                );
                RETURN QUERY SELECT * FROM horsies_run_start_tree(
                    v_child, p_level + 1, p_top_workflow_id,
                    p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes,
                    p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at,
                    p_root_workflow_id, p_trace_carrier, p_trace_id,
                    p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
                    p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from,
                    p_node_workflow_ctx_from, p_node_allow_failed_dependencies,
                    p_node_allow_failed_dependency_indices, p_node_join_types, p_node_min_successes,
                    p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
                    p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                    p_node_sub_definition_keys, p_node_sub_workflow_params, p_node_actions,
                    p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
                );
            ELSE
                NULL;
        END CASE;
    END LOOP;

    RETURN QUERY SELECT * FROM horsies_run_start_advance(p_workflow_id, p_top_workflow_id);

    IF EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE') THEN
        RETURN QUERY SELECT * FROM horsies_run_promote(
            p_workflow_id, NULL, NULL,
            ARRAY(SELECT n.node_index FROM horsies_graph_nodes n
                  WHERE n.run_id = p_workflow_id AND n.status = 'READY' ORDER BY n.node_index)
        );
    END IF;
END;
$$;

-- horsies_run_child_start: newest text core/migrations/1038_allow_failed_only.sql:489
CREATE FUNCTION horsies_run_child_start(
    p_parent_workflow_id uuid,
    p_parent_task_index integer,
    p_outcome_kind text,
    p_failure_result text,
    p_sent_at timestamp with time zone,
    p_workflow_ids uuid[],
    p_names text[],
    p_definition_keys text[],
    p_on_errors text[],
    p_output_task_indexes integer[],
    p_success_policies text[],
    p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[],
    p_depths integer[],
    p_node_workflow_ids uuid[],
    p_node_task_indexes integer[],
    p_node_ids text[],
    p_node_task_names text[],
    p_node_inputs text[],
    p_node_queue_names text[],
    p_node_priorities integer[],
    p_node_dependencies text[],
    p_node_args_from text[],
    p_node_workflow_ctx_from text[],
    p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[],
    p_node_join_types text[],
    p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[],
    p_node_executions text[],
    p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[],
    p_node_is_subworkflow boolean[],
    p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[],
    p_node_sub_workflow_params text[],
    p_node_actions text[],
    p_failed_workflow_ids uuid[],
    p_failed_task_indexes integer[],
    p_failed_results text[]
) RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_parent record;
    v_node record;
    v_child uuid := p_workflow_ids[1];
BEGIN
    PERFORM horsies_run_require(
        p_parent_workflow_id IS NOT NULL AND p_parent_task_index IS NOT NULL,
        'the parent workflow id and task index must not be NULL'
    );
    PERFORM horsies_run_require(
        p_outcome_kind IN ('TREE', 'FAILURE'), 'the outcome kind must be TREE or FAILURE'
    );
    CASE p_outcome_kind
        WHEN 'TREE' THEN
            PERFORM horsies_run_require(
                p_failure_result IS NULL AND p_sent_at IS NOT NULL,
                'a TREE child start takes sent_at and no failure result'
            );
            PERFORM horsies_run_tree_check(
                p_parent_workflow_id, p_parent_task_index, p_depths[1],
                p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids, p_node_task_indexes,
                p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
                p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_dependencies,
                p_node_allow_failed_dependency_indices, p_node_join_types, p_node_min_successes,
                p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
                p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params,
                p_node_actions, p_failed_workflow_ids, p_failed_task_indexes,
                p_failed_results
            );
        WHEN 'FAILURE' THEN
            PERFORM horsies_run_require(
                p_sent_at IS NULL AND num_nonnulls(
                    p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                    p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids, p_node_task_indexes,
                    p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
                    p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from,
                    p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices, p_node_join_types,
                    p_node_min_successes, p_node_task_options, p_node_max_retries, p_node_executions,
                    p_node_good_untils, p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                    p_node_sub_definition_keys, p_node_sub_workflow_params, p_node_actions, p_failed_workflow_ids,
                    p_failed_task_indexes, p_failed_results
                ) = 0,
                'a FAILURE child start takes the failure result alone'
            );
            PERFORM horsies_run_require(
                horsies_run_result_kind(p_failure_result) = 'ERROR',
                'the failure result of a child start must be an error envelope'
            );
    END CASE;

    SELECT w.status, w.depth, coalesce(w.root_run_id, w.id) AS root_run_id, w.trace_carrier, w.trace_id
    INTO v_parent
    FROM horsies_runs w
    WHERE w.id = p_parent_workflow_id
    FOR UPDATE;
    SELECT n.id, n.status, n.node_kind, n.child_run_id INTO v_node
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_parent_workflow_id AND n.node_index = p_parent_task_index
    FOR UPDATE;
    IF v_node.id IS NULL OR v_node.node_kind <> 'CHILD_GRAPH' OR v_node.status <> 'ENQUEUED'
       OR v_node.child_run_id IS NOT NULL THEN
        RETURN NEXT horsies_run_outcome_row('STALE', p_parent_workflow_id, FALSE, v_node.status::text);
        RETURN;
    END IF;
    IF v_parent.status <> 'ACTIVE' THEN
        UPDATE horsies_graph_nodes n SET status = 'READY', started_at = NULL WHERE n.id = v_node.id;
        INSERT INTO horsies_run_events (
            run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
            terminalization_kind
        )
        VALUES (
            p_parent_workflow_id, nextval('horsies_run_event_id'), 'NODE_READY', now(), v_node.id, NULL, NULL,
            NULL
        );
        RETURN NEXT horsies_run_outcome_row(
            'WORKFLOW_NOT_RUNNING', p_parent_workflow_id, FALSE, v_parent.status::text
        );
        RETURN;
    END IF;

    CASE p_outcome_kind
        WHEN 'TREE' THEN
            PERFORM horsies_run_require(
                p_depths[1] = v_parent.depth + 1,
                'the child row must have the depth of its parent workflow plus one'
            );
            IF NOT horsies_run_start_top_row(
                p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_parent.root_run_id,
                v_parent.trace_carrier, v_parent.trace_id, NULL, NULL
            ) THEN
                RAISE EXCEPTION 'child workflow % of workflow % node % exists already', v_child, p_parent_workflow_id,
                    p_parent_task_index USING ERRCODE = 'unique_violation';
            END IF;
            UPDATE horsies_graph_nodes n SET status = 'RUNNING', child_run_id = v_child WHERE n.id = v_node.id;
            RETURN QUERY SELECT * FROM horsies_run_start_tree(
                v_child, 1, v_child,
                p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_parent.root_run_id,
                v_parent.trace_carrier, v_parent.trace_id,
                p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
                p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from,
                p_node_workflow_ctx_from, p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices,
                p_node_join_types, p_node_min_successes,
                p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
                p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params,
                p_node_actions, p_failed_workflow_ids, p_failed_task_indexes,
                p_failed_results
            );
            IF EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = v_child AND w.status IN ('COMPLETED', 'FAILED'))
            THEN
                RETURN QUERY SELECT * FROM horsies_run_child_finish(v_child) AS r WHERE r.row_kind <> 'OUTCOME';
            END IF;
            RETURN NEXT horsies_run_outcome_row('STARTED', p_parent_workflow_id, TRUE, NULL);
        WHEN 'FAILURE' THEN
            UPDATE horsies_graph_nodes n
            SET status = 'FAILED', result = p_failure_result, completed_at = now()
            WHERE n.id = v_node.id;
            RETURN QUERY SELECT * FROM horsies_run_progress(p_parent_workflow_id, p_parent_task_index, 'READ');
            RETURN NEXT horsies_run_outcome_row('NODE_FAILED', p_parent_workflow_id, TRUE, NULL);
    END CASE;
END;
$$;

-- horsies_run_start: newest text core/migrations/1038_allow_failed_only.sql:659
CREATE FUNCTION horsies_run_start(
    p_workflow_ids uuid[],
    p_names text[],
    p_definition_keys text[],
    p_on_errors text[],
    p_output_task_indexes integer[],
    p_success_policies text[],
    p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[],
    p_depths integer[],
    p_sent_at timestamp with time zone,
    p_node_workflow_ids uuid[],
    p_node_task_indexes integer[],
    p_node_ids text[],
    p_node_task_names text[],
    p_node_inputs text[],
    p_node_queue_names text[],
    p_node_priorities integer[],
    p_node_dependencies text[],
    p_node_args_from text[],
    p_node_workflow_ctx_from text[],
    p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[],
    p_node_join_types text[],
    p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[],
    p_node_executions text[],
    p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[],
    p_node_is_subworkflow boolean[],
    p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[],
    p_node_sub_workflow_params text[],
    p_node_actions text[],
    p_failed_workflow_ids uuid[],
    p_failed_task_indexes integer[],
    p_failed_results text[],
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea,
    p_command_fingerprint_version smallint,
    p_command_fingerprint bytea,
    p_release_line integer
) RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_top uuid := p_workflow_ids[1];
    v_stored record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_run_start');
    PERFORM horsies_run_require(p_sent_at IS NOT NULL, 'sent_at must not be NULL');
    PERFORM horsies_run_require(
        p_trace_kind IN ('NO_CARRIER', 'CARRIER'), 'the trace kind must be NO_CARRIER or CARRIER'
    );
    CASE p_trace_kind
        WHEN 'NO_CARRIER' THEN
            PERFORM horsies_run_require(
                num_nulls(p_trace_carrier, p_trace_id) = 2, 'a start with no carrier has no trace values'
            );
        WHEN 'CARRIER' THEN
            PERFORM horsies_run_require(
                num_nulls(p_trace_carrier, p_trace_id) = 0 AND octet_length(p_trace_id) = 16,
                'a start with a carrier names its text and its 16-byte trace id'
            );
    END CASE;
    PERFORM horsies_run_require(
        p_command_fingerprint_version IS NOT NULL AND p_command_fingerprint_version > 0
        AND p_command_fingerprint IS NOT NULL AND octet_length(p_command_fingerprint) = 32,
        'a top-level start names its start command: a version above 0 and a 32-byte fingerprint'
    );
    PERFORM horsies_run_tree_check(
        NULL, NULL, 0, p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes,
        p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids,
        p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
        p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_dependencies,
        p_node_allow_failed_dependency_indices, p_node_join_types, p_node_min_successes, p_node_task_options,
        p_node_max_retries, p_node_executions, p_node_good_untils,
        p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names, p_node_sub_definition_keys,
        p_node_sub_workflow_params, p_node_actions, p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );

    IF NOT horsies_run_start_top_row(
        p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
        p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_top, p_trace_carrier, p_trace_id,
        p_command_fingerprint_version, p_command_fingerprint
    ) THEN
        -- The conflict locked the row, so it is still there.
        SELECT w.name, w.parent_run_id, w.command_fingerprint_version, w.command_fingerprint
        INTO STRICT v_stored
        FROM horsies_runs w
        WHERE w.id = v_top;
        RETURN NEXT horsies_run_outcome_row(
            CASE
                WHEN v_stored.command_fingerprint_version = p_command_fingerprint_version
                     AND v_stored.command_fingerprint = p_command_fingerprint THEN 'EXISTS'
                WHEN v_stored.name <> p_names[1] THEN 'OTHER_NAME'
                WHEN v_stored.parent_run_id IS NOT NULL THEN 'SUB_WORKFLOW'
                WHEN v_stored.command_fingerprint IS NULL THEN 'FINGERPRINT_NOT_STORED'
                ELSE 'OTHER_COMMAND'
            END,
            v_top, FALSE, v_stored.name
        );
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_run_start_tree(
        v_top, 1, v_top,
        p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
        p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_top, p_trace_carrier, p_trace_id,
        p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names,
        p_node_priorities, p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from,
        p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices, p_node_join_types,
        p_node_min_successes, p_node_task_options, p_node_max_retries,
        p_node_executions, p_node_good_untils, p_node_retention_class_keys, p_node_is_subworkflow,
        p_node_sub_workflow_names, p_node_sub_definition_keys, p_node_sub_workflow_params, p_node_actions,
        p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );
    RETURN NEXT horsies_run_outcome_row('STARTED', v_top, FALSE, NULL);
END;
$$;
