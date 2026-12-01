-- horsies schema migration 1017: the settle of a RUNNING node of an ended workflow.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1017 is refused by the checksum.
--
-- A workflow cancel leaves a RUNNING node RUNNING while its task runs. When the task's attempt fails and the retry
-- policy retries it, the claim of the retry (horsies_workflow_claimed_tasks_settle) or the stop before its start
-- (horsies_workflow_task_stop_before_start) cancels the task with a workflow-cancel kind, which writes no phase-2
-- record, and skips the node only when it is PENDING, READY or ENQUEUED. The node then stays RUNNING, and no
-- recovery case reads it: each selects RUNNING workflows only. A sub-workflow node of a cancelled parent stays RUNNING
-- the same way: the cancel ends the child workflow and does not advance the parent node, and the parent advance
-- (horsies_workflow_child_finish, recovery case 1.6) selects RUNNING parents only. The reaper's global workflow pass
-- calls this function for each such node.
--
-- Two more paths left a node of an ended workflow RUNNING. Phase-2 recovery at its attempt bound wrote nothing for a
-- workflow that is not RUNNING, so the record was read again on every pass. The claim of a retry, the stop before its
-- start and the start itself did not stop a task of an EXPIRED workflow, so the retry ran.
--
-- Changes:
-- - horsies_workflow_settle_ended_node: new. Writes one RUNNING node of a CANCELLED or EXPIRED workflow when its work
--   has ended and nothing else will write it: SKIPPED, or the result of its COMPLETED or FAILED child workflow.
-- - horsies_workflow_phase2_record_raise: replaced, same arguments and result. At the attempt bound with a COMPLETED,
--   FAILED, CANCELLED or EXPIRED workflow, the node goes FAILED with the limit node result, the attempt is added and
--   the evidence is quarantined (LIMIT_REACHED, limit outcome WORKFLOW_ENDED). PENDING and PAUSED stay NOT_RECORDED.
-- - horsies_start_attempt: replaced, same arguments and result. A task of an EXPIRED workflow misses with
--   WORKFLOW_EXPIRED.
-- - horsies_workflow_claimed_tasks_settle: replaced, same arguments and result. A claimed task of an EXPIRED workflow
--   is cancelled and its node skipped, as for a CANCELLED workflow.
-- - horsies_workflow_task_stop_before_start: replaced, same arguments and result. A task of an EXPIRED workflow is
--   cancelled, as for a CANCELLED workflow.
-- The text of each replaced function is the text of the migration before it with the change above.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above
-- each function is its contract.
--
-- Locks: none on a table. CREATE FUNCTION and CREATE OR REPLACE FUNCTION lock only the function rows of the catalog.
-- The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Settle of a RUNNING node of an ended workflow
------------------------------------------------------------------------------------------------------------------------

-- horsies_workflow_settle_ended_node(p_workflow_id uuid, p_task_index integer): write one RUNNING node of a CANCELLED
-- or EXPIRED workflow when its work has ended, in one statement in autocommit.
--
-- Steps:
-- 1. Lock the workflow row FOR UPDATE (every node writer of a workflow takes this row lock first). Absent: NOT_FOUND.
--    Status not CANCELLED or EXPIRED: NOT_ENDED.
-- 2. Lock the node row by (workflow, task index) FOR UPDATE. Absent: NOT_FOUND. Not RUNNING: STALE.
-- 3. A sub-workflow node, by the status of its child:
--    - no linked child (sub_workflow_id NULL, or no workflow row for it): STALE;
--    - PENDING, RUNNING or PAUSED: CHILD_LIVE;
--    - COMPLETED or FAILED: the node gets the row that horsies_workflow_child_finish writes (status, result and
--      sub_workflow_summary of horsies_workflow_child_node_result), with completed_at = the child's completed_at
--      (the statement time when the child stores none): CHILD_RESULT_APPLIED. The parent advance writes the same
--      status, result and summary when it runs before this call; on an ended parent it applies no failure policy
--      and promotes nothing, and neither does this call;
--    - CANCELLED or EXPIRED: the node goes SKIPPED with completed_at = the child's completed_at (the statement time
--      when the child stores none): SKIPPED_CHILD_ENDED. Only this call writes such a node: the cancel cascade and
--      the expiry do not advance the parent.
-- 4. A task node:
--    - no task_id: STALE;
--    - a live row of the task: TASK_LIVE. The node drains; the end of the task writes it, or a later call settles it;
--    - a phase-2 record of the task: PHASE2_OWED. Phase 2 or phase-2 recovery writes the node;
--    - the task's history row (read through horsies_task_provenance_staged, the published reader):
--      - kind of the WORKFLOW_CANCEL family (WORKFLOW_CANCEL_CLAIM, WORKFLOW_CANCEL_CLAIM_BATCH,
--        WORKFLOW_CANCEL_WORKFLOW): the node goes SKIPPED with completed_at = the history terminal_at:
--        SKIPPED_TASK_CANCELLED. This is the rule the claim-time check applies to an ENQUEUED node whose task it
--        cancels;
--      - no history row (past its retention): the node goes SKIPPED with completed_at = the statement time:
--        SKIPPED_TASK_RECORD_ABSENT;
--      - any other kind: RAISE data_corrupted (XX001) naming the workflow, the task index, the task id and the kind;
--        nothing is written. The state is impossible: a kind with a phase-2 record writes the node in the transaction
--        that deletes the record, and no other kind ends the task of a RUNNING node. One installed function can make
--        the state: horsies_phase2_consume deletes a record of an ended workflow and writes no node. No production
--        path of this release calls it.
--
-- Guarantee:
-- - The function writes at most one row: the node row of the arguments. It never writes a task row, a workflow row,
--   a node of a workflow that is not CANCELLED or EXPIRED, a node whose task is live, or a node whose phase-2 record
--   exists. It sends no wake and writes no workflow event: the workflow has ended, so nothing is promoted and no
--   completion runs.
-- - A second call on a settled node answers STALE and writes nothing.
-- Arguments: every argument is required. Refused (22023): a NULL argument.
-- Lock order: workflow row, node row (the order of horsies_workflow_node_apply and the cancel). The live task row, the
-- phase-2 record, the history row, the child workflow row and the child's node rows are read with no lock (a
-- terminal child does not change).
-- Returns one row: outcome SKIPPED_TASK_CANCELLED, SKIPPED_TASK_RECORD_ABSENT, SKIPPED_CHILD_ENDED,
-- CHILD_RESULT_APPLIED, TASK_LIVE, CHILD_LIVE, PHASE2_OWED, STALE, NOT_ENDED or NOT_FOUND.
CREATE FUNCTION horsies_workflow_settle_ended_node(
    p_workflow_id uuid,
    p_task_index integer
) RETURNS TABLE(outcome text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
#variable_conflict use_column
DECLARE
    v_workflow_status text;
    v_node record;
    v_child record;
    v_child_node record;
    v_provenance record;
BEGIN
    IF num_nulls(p_workflow_id, p_task_index) <> 0 THEN
        RAISE EXCEPTION 'horsies_workflow_settle_ended_node: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT w.status INTO v_workflow_status FROM horsies_workflows w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text;
        RETURN;
    END IF;
    IF v_workflow_status NOT IN ('CANCELLED', 'EXPIRED') THEN
        RETURN QUERY SELECT 'NOT_ENDED'::text;
        RETURN;
    END IF;

    SELECT n.id, n.status, n.is_subworkflow, n.task_id, n.sub_workflow_id INTO v_node
    FROM horsies_workflow_tasks n
    WHERE n.workflow_id = p_workflow_id AND n.task_index = p_task_index
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text;
        RETURN;
    END IF;
    IF v_node.status <> 'RUNNING' THEN
        RETURN QUERY SELECT 'STALE'::text;
        RETURN;
    END IF;

    IF v_node.is_subworkflow THEN
        SELECT cw.status, cw.completed_at INTO v_child
        FROM horsies_workflows cw
        WHERE cw.id = v_node.sub_workflow_id;
        IF NOT FOUND THEN
            RETURN QUERY SELECT 'STALE'::text;
            RETURN;
        END IF;
        CASE v_child.status
            WHEN 'PENDING', 'RUNNING', 'PAUSED' THEN
                RETURN QUERY SELECT 'CHILD_LIVE'::text;
            WHEN 'COMPLETED', 'FAILED' THEN
                SELECT * INTO v_child_node FROM horsies_workflow_child_node_result(v_node.sub_workflow_id);
                UPDATE horsies_workflow_tasks n
                SET status = v_child_node.node_status, result = v_child_node.node_result,
                    sub_workflow_summary = v_child_node.summary,
                    completed_at = coalesce(v_child.completed_at, statement_timestamp())
                WHERE n.id = v_node.id;
                RETURN QUERY SELECT 'CHILD_RESULT_APPLIED'::text;
            WHEN 'CANCELLED', 'EXPIRED' THEN
                UPDATE horsies_workflow_tasks n
                SET status = 'SKIPPED', completed_at = coalesce(v_child.completed_at, statement_timestamp())
                WHERE n.id = v_node.id;
                RETURN QUERY SELECT 'SKIPPED_CHILD_ENDED'::text;
        END CASE;
        RETURN;
    END IF;

    IF v_node.task_id IS NULL THEN
        RETURN QUERY SELECT 'STALE'::text;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = v_node.task_id) THEN
        RETURN QUERY SELECT 'TASK_LIVE'::text;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_workflow_phase2_pending p WHERE p.task_id = v_node.task_id) THEN
        RETURN QUERY SELECT 'PHASE2_OWED'::text;
        RETURN;
    END IF;

    SELECT p.terminal_at, p.terminalization_kind INTO v_provenance
    FROM horsies_task_provenance_staged(v_node.task_id) AS p;
    IF NOT FOUND THEN
        UPDATE horsies_workflow_tasks n
        SET status = 'SKIPPED', completed_at = statement_timestamp()
        WHERE n.id = v_node.id;
        RETURN QUERY SELECT 'SKIPPED_TASK_RECORD_ABSENT'::text;
        RETURN;
    END IF;
    IF horsies_terminalization_family(v_provenance.terminalization_kind) IS DISTINCT FROM 'WORKFLOW_CANCEL' THEN
        RAISE EXCEPTION 'workflow % node % is RUNNING with no phase-2 record, and its task % ended with kind %',
            p_workflow_id, p_task_index, v_node.task_id, v_provenance.terminalization_kind
            USING ERRCODE = 'data_corrupted';
    END IF;
    UPDATE horsies_workflow_tasks n
    SET status = 'SKIPPED', completed_at = v_provenance.terminal_at
    WHERE n.id = v_node.id;
    RETURN QUERY SELECT 'SKIPPED_TASK_CANCELLED'::text;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Phase-2 raise at the attempt bound
------------------------------------------------------------------------------------------------------------------------

-- Counts one persistent raise of a phase-2 recovery record, in one statement in autocommit after the record's own
-- transaction rolled back. Lock order: the pending row read with no lock, then the workflow row FOR UPDATE, the node
-- row, the pending row (the phase-2 order). Outcomes:
-- - PENDING_ABSENT: the record is gone; nothing written.
-- - COUNTED: under p_attempt_bound; the attempt is added (last_failure_class RAISED).
-- - LIMIT_REACHED: at the bound with a RUNNING, COMPLETED, FAILED, CANCELLED or EXPIRED workflow; the attempt is added
--   and the evidence is quarantined. limit_outcome and the quarantine verdict are returned. limit_outcome:
--   - RUNNING: the recovery limit is written (horsies_workflow_apply_recovery_limit with p_limit_error and
--     p_limit_node_result): LIMIT_REACHED_FAILED or LIMIT_REACHED_LIVE_NODES;
--   - COMPLETED, FAILED, CANCELLED or EXPIRED: WORKFLOW_ENDED. The node of the record goes FAILED with
--     p_limit_node_result and completed_at where it is not terminal. The workflow row is not written (its status,
--     error and completed_at stay), nothing is promoted and no workflow event is written.
-- - NOT_RECORDED: at the bound with a PENDING or PAUSED workflow; nothing written (a later pass after a resume
--   tries again; a PAUSED workflow that expires reaches WORKFLOW_ENDED).
-- The workflow status is matched with no ELSE: a status outside the CHECK of horsies_workflows raises case_not_found.
-- The pending row exists at the match, so its workflow row exists (the foreign keys cascade).
-- Python 0.7.0 (`v0.7.0` package): _record_raised_row (core/workflows/phase2_recovery.py:533-608), which locked the
-- pending row before the workflow row.
CREATE OR REPLACE FUNCTION horsies_workflow_phase2_record_raise(
    p_task_id uuid, p_attempt_bound integer, p_limit_error text, p_limit_node_result text
) RETURNS TABLE (outcome text, attempt_count integer, limit_outcome text, quarantine_verdict text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_pending record;
    v_workflow_status text;
    v_task_index integer;
    v_attempts integer;
    v_limit text;
    v_verdict horsies_phase2_quarantine_verdict;
BEGIN
    PERFORM horsies_workflow_require(p_attempt_bound BETWEEN 3 AND 1000, 'attempt bound must be 3..1000');
    PERFORM horsies_workflow_require(
        p_limit_error IS NOT NULL AND p_limit_node_result IS NOT NULL,
        'the recovery limit error and node result must not be NULL'
    );
    SELECT p.workflow_id, p.workflow_node_row_id INTO v_pending
    FROM horsies_workflow_phase2_pending p WHERE p.task_id = p_task_id;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'PENDING_ABSENT'::text, NULL::integer, NULL::text, NULL::text;
        RETURN;
    END IF;
    SELECT w.status INTO v_workflow_status FROM horsies_workflows w WHERE w.id = v_pending.workflow_id FOR UPDATE;
    SELECT n.task_index INTO v_task_index FROM horsies_workflow_tasks n
    WHERE n.id = v_pending.workflow_node_row_id FOR UPDATE;
    SELECT p.attempt_count INTO v_attempts FROM horsies_workflow_phase2_pending p
    WHERE p.task_id = p_task_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'PENDING_ABSENT'::text, NULL::integer, NULL::text, NULL::text;
        RETURN;
    END IF;
    IF v_attempts + 1 >= p_attempt_bound THEN
        CASE v_workflow_status
            WHEN 'RUNNING' THEN
                v_limit := horsies_workflow_apply_recovery_limit(
                    v_pending.workflow_id, v_task_index, p_limit_error, p_limit_node_result
                );
            WHEN 'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED' THEN
                UPDATE horsies_workflow_tasks n
                SET status = 'FAILED', result = p_limit_node_result, completed_at = statement_timestamp()
                WHERE n.id = v_pending.workflow_node_row_id
                  AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
                v_limit := 'WORKFLOW_ENDED';
            WHEN 'PENDING', 'PAUSED' THEN
                RETURN QUERY SELECT 'NOT_RECORDED'::text, v_attempts, NULL::text, NULL::text;
                RETURN;
        END CASE;
    END IF;
    UPDATE horsies_workflow_phase2_pending p
    SET attempt_count = p.attempt_count + 1, last_attempt_at = statement_timestamp(), last_failure_class = 'RAISED'
    WHERE p.task_id = p_task_id
    RETURNING p.attempt_count INTO v_attempts;
    IF v_limit IS NULL THEN
        RETURN QUERY SELECT 'COUNTED'::text, v_attempts, NULL::text, NULL::text;
        RETURN;
    END IF;
    v_verdict := horsies_phase2_quarantine_one(p_task_id);
    RETURN QUERY SELECT 'LIMIT_REACHED'::text, v_attempts, v_limit,
        v_verdict.verdict || coalesce(': ' || v_verdict.detail, '');
END;
$$;

------------------------------------------------------------------------------------------------------------------------
-- Start
------------------------------------------------------------------------------------------------------------------------

-- horsies_start_attempt: the RUNNING write of one claimed task, plain or workflow.
--
-- Guarantee:
-- - The row becomes RUNNING only when it is CLAIMED by p_worker_id at the claim generation p_claimed_at, its lease
--   has not expired, its good_until has not passed, and, for a workflow task, its workflow is not PAUSED, CANCELLED
--   or EXPIRED and its node is linked (node status ENQUEUED, READY, PENDING or RUNNING). is_workflow_task comes from
--   the locked row.
-- - For a workflow task, the node's RUNNING write commits with the start. A node that is RUNNING already (a retried
--   attempt) keeps its first started_at. A start that does not apply writes nothing.
-- - The start writes no runner beat. started_at is the start of this attempt: the stale RUNNING probes
--   (horsies_stale_running_scan, horsies_finish_stale_attempt) read only the runner beats sent at or after it, so a
--   beat of an earlier attempt of the task never counts for this attempt, and an attempt with no such beat is judged
--   from started_at.
-- - The start sends no status event (the update trigger skips RUNNING).
-- - A miss ends its row lock with the statement, so the miss path that follows (expiry, or the stop of a workflow
--   task) never runs while this lock is held.
-- - The miss reason is the first that holds, in this order: DEADLINE_PASSED (CLAIMED by this worker at any claim
--   generation, good_until passed: the expiry applies), NOT_HELD (absent, or the status, owner or claim generation
--   differs), LEASE_EXPIRED, WORKFLOW_PAUSED, WORKFLOW_CANCELLED, WORKFLOW_EXPIRED, NODE_NOT_LINKED. A claim check
--   that read the workflow RUNNING does not keep it RUNNING until the start: a pause and then the expiry can commit
--   between them, so the start reads the status again.
--
-- Arguments: every argument is required (22023): the task, the worker, the claim generation and the process facts
-- of the row (pid, host, process name).
-- Locks: the task row (FOR NO KEY UPDATE, read by id alone so only the primary key serves it), then the linked node
-- row (FOR UPDATE), the order that the move uses. The workflow row is read with the node, unlocked. No task advisory
-- lock and no workflow lock: nothing moves.
-- Returns one row: outcome STARTED with started_at, or MISSED with miss_reason. A STARTED workflow task also returns
-- the workflow id and the task index of its node (read with the node row the start locks) and the root workflow id
-- of its tree (root_workflow_id of the workflow row that the PAUSED, CANCELLED and EXPIRED guards read, or the
-- workflow id when that is NULL); the three are NULL for a plain task and for a miss.
-- Python 0.7.0 (`v0.7.0` package): the RUNNING write (core/worker/child_runner.py:711-761, set_running_params
-- :899-925), the workflow guard (:740-748), the node write (:763-781), _confirm_ownership_and_set_running
-- (:1141-1257). Its RUNNING write also inserted a runner beat (first_beat, :753-759).
CREATE OR REPLACE FUNCTION horsies_start_attempt(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_worker_pid integer,
    p_worker_hostname text,
    p_worker_process_name text
) RETURNS TABLE(
    outcome text,
    miss_reason text,
    started_at timestamp with time zone,
    workflow_id uuid,
    workflow_task_index integer,
    root_workflow_id uuid
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_link record;
    v_workflow_id uuid;
    v_workflow_task_index integer;
    v_root_workflow_id uuid;
BEGIN
    IF num_nulls(
        p_task_id, p_worker_id, p_claimed_at, p_worker_pid, p_worker_hostname, p_worker_process_name
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_start_attempt: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.claim_expires_at, t.good_until, t.is_workflow_task
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR NO KEY UPDATE;

    IF NOT FOUND THEN
        RETURN QUERY SELECT 'MISSED'::text, 'NOT_HELD'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF v_task.status = 'CLAIMED'
       AND v_task.claimed_by_worker_id = p_worker_id
       AND v_task.good_until <= NOW() THEN
        RETURN QUERY
        SELECT 'MISSED'::text, 'DEADLINE_PASSED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF (
        v_task.status = 'CLAIMED'
        AND v_task.claimed_by_worker_id = p_worker_id
        AND v_task.claimed_at = p_claimed_at
    ) IS NOT TRUE THEN
        RETURN QUERY SELECT 'MISSED'::text, 'NOT_HELD'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF v_task.claim_expires_at <= NOW() THEN
        RETURN QUERY
        SELECT 'MISSED'::text, 'LEASE_EXPIRED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;

    IF v_task.is_workflow_task THEN
        -- The node by task_id (ix_horsies_workflow_tasks_task_id), its workflow by primary key, unlocked: one probe of
        -- each, which the status guards and the root workflow id share.
        SELECT n.id AS node_id, n.status AS node_status, n.workflow_id, n.task_index,
               w.status AS workflow_status, coalesce(w.root_workflow_id, w.id) AS root_workflow_id
        INTO v_link
        FROM horsies_workflow_tasks n
        LEFT JOIN horsies_workflows w ON w.id = n.workflow_id
        WHERE n.task_id = p_task_id
        FOR UPDATE OF n;
        IF FOUND AND v_link.workflow_status = 'PAUSED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'WORKFLOW_PAUSED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF FOUND AND v_link.workflow_status = 'CANCELLED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'WORKFLOW_CANCELLED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF FOUND AND v_link.workflow_status = 'EXPIRED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'WORKFLOW_EXPIRED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF NOT FOUND OR v_link.node_status NOT IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING') THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'NODE_NOT_LINKED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        v_workflow_id := v_link.workflow_id;
        v_workflow_task_index := v_link.task_index;
        v_root_workflow_id := v_link.root_workflow_id;
    END IF;

    UPDATE horsies_tasks t
    SET status = 'RUNNING',
        claim_expires_at = NULL,
        started_at = NOW(),
        worker_pid = p_worker_pid,
        worker_hostname = p_worker_hostname,
        worker_process_name = p_worker_process_name,
        updated_at = NOW()
    WHERE t.id = p_task_id;

    IF v_task.is_workflow_task THEN
        IF v_link.node_status <> 'RUNNING' THEN
            UPDATE horsies_workflow_tasks n
            SET status = 'RUNNING',
                started_at = NOW()
            WHERE n.id = v_link.node_id;
        END IF;
    END IF;

    RETURN QUERY SELECT 'STARTED'::text, NULL::text, NOW(), v_workflow_id, v_workflow_task_index, v_root_workflow_id;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Claim-time workflow check
------------------------------------------------------------------------------------------------------------------------

-- The claim-time workflow check of one claim pass, in one statement in autocommit after the claim committed.
-- Arguments: the claimed task ids, the claim generation of each (claimed_at), the worker. Refused (22023): a NULL
-- array, element or worker id, arrays of different lengths, a repeated id, more than 1000 ids (the bound of one
-- claim pass, as horsies_release_claims).
-- Steps:
-- 1. The lookup: the workflow of each claimed task (the node by task_id, the workflow by id), unlocked. Two index
--    probes per task, bounded by the claim pass. A task with no node, or whose workflow is not PAUSED, CANCELLED or
--    EXPIRED, is dispatched; when there is none of the other kind, the statement ends here.
-- 2. The PAUSED, CANCELLED or EXPIRED workflows of the batch, locked FOR SHARE in (depth, id) order, and their status
--    read again under the lock: a resume, a pause or an expiry cannot commit meanwhile. A workflow that a resume made
--    RUNNING since the lookup has its tasks dispatched; one that an expiry made EXPIRED since the lookup counts as
--    ended.
-- 3. The task rows of the blocked tasks, locked FOR UPDATE in id order in one pass (the batch rule).
-- 4. Tasks of a PAUSED workflow: abandoned (horsies_abandon_owned_nodes, PAUSE_ABANDON_CLAIM_BATCH, fenced to this
--    worker and each claim generation; the move writes the TASK_MOVED event of each); the node of each abandoned
--    task goes back to READY with no task, with one NODE_READY event (horsies_workflow_events, at now()).
-- 5. Tasks of a CANCELLED or EXPIRED workflow: cancelled (horsies_cancel_owned_nodes, WORKFLOW_CANCEL_CLAIM_BATCH,
--    same fence); the node of each cancelled task goes SKIPPED with completed_at. The expiry is the cancel of a paused
--    workflow by its age, so its tasks take the same move (horsies_cancel_nodes_of_cancelled_workflow treats both
--    statuses the same).
-- A blocked task is never dispatched, whether its move applied or found the row moved on (a lost claim, a task
-- already terminal): that row belongs to its current owner.
-- The guard of v61 (no workflow PAUSED or CANCELLED at all) is not used: it needs an index on the workflow status,
-- which the baseline does not have, and any CANCELLED workflow kept by retention makes it pass.
-- Returns one row per input id, in input order: DISPATCH or BLOCKED.
-- Lock order: workflow rows FOR SHARE in (depth, id) order, task rows in id order (no task advisory lock), node rows,
-- event rows.
-- Python 0.7.0 (`v0.7.0` package): _filter_nonrunnable_workflow_tasks (core/worker/claiming.py:503-620) with
-- horsies_find_non_runnable_workflow_tasks, horsies_abandon_owned_nodes, RESET_PAUSED_WORKFLOW_TASKS_SQL,
-- horsies_cancel_owned_nodes and SKIP_CANCELLED_WORKFLOW_TASKS_SQL (core/worker/sql.py:228-233, :284-297).
CREATE OR REPLACE FUNCTION horsies_workflow_claimed_tasks_settle(
    p_task_ids uuid[], p_claimed_ats timestamp with time zone[], p_worker_id text
) RETURNS TABLE (task_id uuid, disposition text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    c_max_tasks CONSTANT integer := 1000;
    v_lookup_workflows uuid[];
    v_paused_workflows uuid[];
    v_ended_workflows uuid[];
    v_paused_ids uuid[];
    v_paused_ats timestamp with time zone[];
    v_cancelled_ids uuid[];
    v_cancelled_ats timestamp with time zone[];
    v_abandoned uuid[];
    v_cancelled uuid[];
BEGIN
    PERFORM horsies_workflow_require(
        p_task_ids IS NOT NULL AND p_claimed_ats IS NOT NULL AND p_worker_id IS NOT NULL,
        'the task ids, claim generations and worker id must not be NULL'
    );
    PERFORM horsies_workflow_require(
        cardinality(p_task_ids) = cardinality(p_claimed_ats)
        AND array_position(p_task_ids, NULL) IS NULL AND array_position(p_claimed_ats, NULL) IS NULL,
        'the task id and claim generation arrays differ in length or hold NULL'
    );
    PERFORM horsies_workflow_require(cardinality(p_task_ids) <= c_max_tasks, 'at most 1000 task ids per call');
    PERFORM horsies_workflow_require(
        cardinality(p_task_ids) = (SELECT count(DISTINCT u.id) FROM unnest(p_task_ids) AS u(id)),
        'a task id repeats'
    );

    -- One probe of the node by task_id and one of its workflow by primary key per task: the LATERAL with OFFSET 0
    -- keeps each workflow read tied to its node, so no plan reads the workflows by status.
    SELECT array_agg(DISTINCT w.id) INTO v_lookup_workflows
    FROM horsies_workflow_tasks n
    CROSS JOIN LATERAL (
        SELECT workflow.id, workflow.status
        FROM horsies_workflows workflow
        WHERE workflow.id = n.workflow_id
        OFFSET 0
    ) AS w
    WHERE n.task_id = ANY(p_task_ids)
      AND w.status IN ('PAUSED', 'CANCELLED', 'EXPIRED');
    IF v_lookup_workflows IS NULL THEN
        RETURN QUERY
        SELECT u.id, 'DISPATCH'::text FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position) ORDER BY u.position;
        RETURN;
    END IF;

    WITH locked AS (
        SELECT w.id, w.status
        FROM horsies_workflows w
        WHERE w.id = ANY(v_lookup_workflows)
        ORDER BY w.depth, w.id
        FOR SHARE
    )
    SELECT array_agg(l.id) FILTER (WHERE l.status = 'PAUSED'),
           array_agg(l.id) FILTER (WHERE l.status IN ('CANCELLED', 'EXPIRED'))
    INTO v_paused_workflows, v_ended_workflows
    FROM locked l;

    SELECT array_agg(u.id ORDER BY u.id) FILTER (WHERE n.workflow_id = ANY(v_paused_workflows)),
           array_agg(u.claimed_at ORDER BY u.id) FILTER (WHERE n.workflow_id = ANY(v_paused_workflows)),
           array_agg(u.id ORDER BY u.id) FILTER (WHERE n.workflow_id = ANY(v_ended_workflows)),
           array_agg(u.claimed_at ORDER BY u.id) FILTER (WHERE n.workflow_id = ANY(v_ended_workflows))
    INTO v_paused_ids, v_paused_ats, v_cancelled_ids, v_cancelled_ats
    FROM unnest(p_task_ids, p_claimed_ats) AS u(id, claimed_at)
    JOIN horsies_workflow_tasks n ON n.task_id = u.id;

    PERFORM 1 FROM horsies_tasks t
    WHERE t.id = ANY(coalesce(v_paused_ids, ARRAY[]::uuid[]) || coalesce(v_cancelled_ids, ARRAY[]::uuid[]))
    ORDER BY t.id
    FOR UPDATE;

    IF v_paused_ids IS NOT NULL THEN
        SELECT coalesce(array_agg(o.task_id), ARRAY[]::uuid[]) INTO v_abandoned
        FROM horsies_abandon_owned_nodes(v_paused_ids, v_paused_ats, p_worker_id) AS o
        WHERE o.outcome = 'APPLIED';
        WITH back_to_ready AS (
            UPDATE horsies_workflow_tasks n
            SET status = 'READY', task_id = NULL, started_at = NULL
            WHERE n.task_id = ANY(v_abandoned) AND n.status IN ('ENQUEUED', 'RUNNING')
            RETURNING n.id, n.workflow_id
        )
        INSERT INTO horsies_workflow_events (
            workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
            terminalization_kind
        )
        SELECT back_to_ready.workflow_id, nextval('horsies_workflow_event_id'), 'NODE_READY', now(),
               back_to_ready.id, NULL, NULL, NULL
        FROM back_to_ready
        ORDER BY back_to_ready.id;
    END IF;
    IF v_cancelled_ids IS NOT NULL THEN
        SELECT coalesce(array_agg(o.task_id), ARRAY[]::uuid[]) INTO v_cancelled
        FROM horsies_cancel_owned_nodes(v_cancelled_ids, v_cancelled_ats, p_worker_id) AS o
        WHERE o.outcome = 'APPLIED';
        UPDATE horsies_workflow_tasks n
        SET status = 'SKIPPED', completed_at = now()
        WHERE n.task_id = ANY(v_cancelled) AND n.status IN ('PENDING', 'READY', 'ENQUEUED');
    END IF;

    RETURN QUERY
    SELECT u.id,
           CASE
               WHEN u.id = ANY(coalesce(v_paused_ids, ARRAY[]::uuid[]) || coalesce(v_cancelled_ids, ARRAY[]::uuid[]))
                   THEN 'BLOCKED'
               ELSE 'DISPATCH'
           END::text
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
END;
$$;

------------------------------------------------------------------------------------------------------------------------
-- Stop before start
------------------------------------------------------------------------------------------------------------------------

-- The stop of a workflow task whose start (horsies_start_attempt) missed, in one statement in autocommit sent after
-- the start statement ended, so no row lock of the start is held. The reason of the start's miss only chooses that
-- this call runs: the function judges again under its own locks, in Python's order.
-- Arguments: the task, the worker, the claim generation of the start, p_expiry_result (the TASK_EXPIRED envelope
-- built by the core) and p_orphan_self_heal. Every argument is required (22023).
-- Steps:
-- 1. The workflow row of the task's node (the node by task_id) locked FOR SHARE: a resume, a pause, a cancel or an
--    expiry of that workflow cannot commit until this statement ends.
-- 2. The deadline (horsies_expire_owned_claim: the task advisory lock, the row lock, the owner fence, good_until
--    passed): when the expiry applies, or was applied already, EXPIRED. Phase 2 of the node is owed, in its long
--    form.
-- 3. The node of the task, locked, and the workflow status read under the lock of step 1:
--    - PAUSED: ABANDONED. The abandon runs (horsies_abandon_owned_node, PAUSE_ABANDON_CLAIM, fenced to the claim
--      generation); when it applies or was applied, the node goes back to READY with no task and no started_at,
--      with one NODE_READY event (horsies_workflow_events, at now()) when this call moves the node.
--    - CANCELLED or EXPIRED: CANCELLED. The cancel runs (horsies_cancel_owned_node, WORKFLOW_CANCEL_CLAIM, with the
--      carve-out for a row requeued to PENDING); when it applies or was applied, the node goes SKIPPED with
--      completed_at. The outcome names the move, which is the same for both statuses: the expiry is the cancel of a
--      paused workflow by its age.
--    - the claim is still startable (CLAIMED by this worker at this generation, lease and deadline not passed) and
--      the node is linked live (ENQUEUED, READY, PENDING or RUNNING) in a RUNNING workflow: RESUMED, nothing
--      written. A resume committed after the start read PAUSED; the worker runs the start once more.
-- 4. The claim is held by this worker at this generation and no node links the task live:
--    - p_orphan_self_heal: ORPHAN_CANCELLED. The orphan cancel runs (horsies_cancel_owned_orphan, CANCEL_ORPHAN).
--    - else NODE_NOT_LINKED, nothing written (the worker reports WORKFLOW_CHECK_FAILED).
-- 5. Anything else: NOT_HELD, with the classification of horsies_terminalization_miss.
-- Returns one row: outcome (the step that ran), and move_outcome, the outcome of the move it ran (APPLIED,
-- ALREADY_APPLIED, LOST_CLAIM, SOURCE_STATE_CONFLICT, TASK_ABSENT), NULL for RESUMED and NODE_NOT_LINKED.
-- Lock order: workflow row FOR SHARE, task advisory lock, task row, node row, event row.
-- Python 0.7.0 (`v0.7.0` package): the miss path of _confirm_ownership_and_set_running
-- (core/worker/child_runner.py:1195-1235) with _expire_claimed_task_before_start (:1063-1096) and
-- _handle_workflow_stop_before_start (:963-1060), and the orphan cancel of the finalize classification
-- (core/lifecycle/classify.py:281-297).
CREATE OR REPLACE FUNCTION horsies_workflow_task_stop_before_start(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_expiry_result text,
    p_orphan_self_heal boolean
) RETURNS TABLE (outcome text, move_outcome text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_workflow_id uuid;
    v_workflow_status text;
    v_move text;
    v_task record;
    v_node record;
    v_held boolean;
BEGIN
    PERFORM horsies_workflow_require(
        num_nulls(p_task_id, p_worker_id, p_claimed_at, p_expiry_result, p_orphan_self_heal) = 0,
        'every argument of the stop before start is required'
    );
    SELECT n.workflow_id INTO v_workflow_id FROM horsies_workflow_tasks n WHERE n.task_id = p_task_id;
    IF v_workflow_id IS NOT NULL THEN
        SELECT w.status INTO v_workflow_status FROM horsies_workflows w WHERE w.id = v_workflow_id FOR SHARE;
    END IF;

    SELECT o.outcome INTO v_move
    FROM horsies_expire_owned_claim(p_task_id, p_worker_id, p_expiry_result, 'TASK_EXPIRED') AS o;
    IF v_move IN ('APPLIED', 'ALREADY_APPLIED') THEN
        RETURN QUERY SELECT 'EXPIRED'::text, v_move;
        RETURN;
    END IF;

    -- The task row is locked by the expiry call (its fence or its miss classifier); the node row last.
    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.claim_expires_at, t.good_until INTO v_task
    FROM horsies_tasks t WHERE t.id = p_task_id;
    SELECT n.id, n.workflow_id, n.status INTO v_node
    FROM horsies_workflow_tasks n WHERE n.task_id = p_task_id
    FOR UPDATE;
    v_held := v_task.status = 'CLAIMED' AND v_task.claimed_by_worker_id = p_worker_id
              AND v_task.claimed_at = p_claimed_at;

    IF v_node.workflow_id IS NOT DISTINCT FROM v_workflow_id AND v_workflow_status = 'PAUSED' THEN
        SELECT o.outcome INTO v_move FROM horsies_abandon_owned_node(p_task_id, p_worker_id, p_claimed_at) AS o;
        IF v_move IN ('APPLIED', 'ALREADY_APPLIED') THEN
            WITH back_to_ready AS (
                UPDATE horsies_workflow_tasks n
                SET status = 'READY', task_id = NULL, started_at = NULL
                WHERE n.task_id = p_task_id AND n.status IN ('ENQUEUED', 'RUNNING')
                RETURNING n.id, n.workflow_id
            )
            INSERT INTO horsies_workflow_events (
                workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
                terminalization_kind
            )
            SELECT back_to_ready.workflow_id, nextval('horsies_workflow_event_id'), 'NODE_READY', now(),
                   back_to_ready.id, NULL, NULL, NULL
            FROM back_to_ready;
        END IF;
        RETURN QUERY SELECT 'ABANDONED'::text, v_move;
        RETURN;
    END IF;
    IF v_node.workflow_id IS NOT DISTINCT FROM v_workflow_id AND v_workflow_status IN ('CANCELLED', 'EXPIRED') THEN
        SELECT o.outcome INTO v_move
        FROM horsies_cancel_owned_node(p_task_id, p_worker_id, p_claimed_at, TRUE) AS o;
        IF v_move IN ('APPLIED', 'ALREADY_APPLIED') THEN
            UPDATE horsies_workflow_tasks n
            SET status = 'SKIPPED', completed_at = now()
            WHERE n.task_id = p_task_id AND n.status IN ('ENQUEUED', 'READY');
        END IF;
        RETURN QUERY SELECT 'CANCELLED'::text, v_move;
        RETURN;
    END IF;
    IF v_held
       AND v_task.claim_expires_at > now()
       AND (v_task.good_until IS NULL OR v_task.good_until > now())
       AND v_workflow_status = 'RUNNING'
       AND v_node.status IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING') THEN
        RETURN QUERY SELECT 'RESUMED'::text, NULL::text;
        RETURN;
    END IF;
    IF v_held AND v_node.status IS DISTINCT FROM 'ENQUEUED' AND v_node.status IS DISTINCT FROM 'READY'
       AND v_node.status IS DISTINCT FROM 'PENDING' AND v_node.status IS DISTINCT FROM 'RUNNING' THEN
        IF NOT p_orphan_self_heal THEN
            RETURN QUERY SELECT 'NODE_NOT_LINKED'::text, NULL::text;
            RETURN;
        END IF;
        SELECT o.outcome INTO v_move FROM horsies_cancel_owned_orphan(p_task_id, p_worker_id, p_claimed_at) AS o;
        RETURN QUERY SELECT 'ORPHAN_CANCELLED'::text, v_move;
        RETURN;
    END IF;
    -- The classifier takes one kind. EXPIRE_CLAIMED answers as an empty class would: a history row of the expire
    -- family ended this call at the expiry above (ALREADY_APPLIED there), and the task advisory lock that the expiry
    -- took keeps history unchanged until the transaction ends. Every other history row is FOREIGN_TERMINALIZATION.
    SELECT o.outcome INTO v_move
    FROM horsies_terminalization_miss(
        p_task_id, 'EXPIRE_CLAIMED', 'OWNER_AND_GENERATION', p_worker_id, p_claimed_at
    ) AS o;
    RETURN QUERY SELECT 'NOT_HELD'::text, v_move;
END;
$$;
