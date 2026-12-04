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
--   the declaration. No row: the node declares no action. No function writes it in this migration.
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
--
-- Labels: Exclusive (CHECKs validated on horsies_runs and horsies_run_events, an index built on horsies_runs without
-- CONCURRENTLY, and a write of the CANCELLED runs), NeedsAdvance (constraints added to existing tables).
--
-- Rules of the file: objects in the current schema, no transaction control.

------------------------------------------------------------------------------------------------------------------------
-- The action entries of a run (horsies_run_actions)
------------------------------------------------------------------------------------------------------------------------

-- run_id is the run that owns the entry; a purge of the run removes its entries. The run that registered an ATTACHED
-- entry (attached_from_run_id) can be purged first, so it has no foreign key. task_id names the latest action task of
-- the entry; the task row moves to history, so it has no foreign key. failed_attempts counts the failed ends of the
-- current series; its ceiling is the ceiling of horsies_tasks.max_retries.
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
    failed_attempts      smallint NOT NULL DEFAULT 0,
    next_due_at          timestamp with time zone,
    task_id              uuid,
    last_error           text,
    registered_at        timestamp with time zone NOT NULL DEFAULT now(),
    state_changed_at     timestamp with time zone NOT NULL DEFAULT now(),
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
