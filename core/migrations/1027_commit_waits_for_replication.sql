-- horsies schema migration 1027: an answer that reports an earlier commit makes its own commit wait for synchronous
-- replication.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1027 is refused by the checksum.
--
-- PostgreSQL flushes the commit of a transaction and waits for the synchronous standbys (synchronous_commit,
-- synchronous_standby_names) only when the transaction has a transaction id and wrote WAL before its commit record. A
-- transaction id alone (pg_current_xact_id()) commits with neither. A write that finds its work done by an earlier
-- commit (a terminal write sent again after a lost reply finds the task in history, a send sent again finds its task,
-- a command read finds its answer) wrote no row, so its commit returned at once. When that earlier commit was on the
-- primary only (a cancel request ended its wait for replication, and the server sent the warning "canceling wait for
-- synchronous replication"), the caller took the answer as durable, and a failover to the standby lost the commit.
--
-- Changes:
-- - horsies_commit_waits_for_replication (new): writes one WAL record and takes the transaction id, so the commit of
--   the calling transaction waits for synchronous replication. WAL is one sequence, so that wait covers every commit
--   before it, the earlier commit that the answer reports included.
-- - Each answer below calls it before it returns. Each function keeps its argument list, its result and every other
--   statement:
--   - horsies_terminalization_miss: every answer for a task with no live row (TASK_ABSENT, LOST_CLAIM from history,
--     ALREADY_APPLIED, SOURCE_STATE_CONFLICT with FOREIGN_TERMINALIZATION). Its callers are the terminal writes of a
--     worker, the reaper and the owned-node writes (migration 1010 lists them). An answer for a live row locks that
--     row (FOR UPDATE), and a row lock writes WAL.
--   - horsies_cancel_task: every answer for a task with no live row (TASK_ABSENT, ALREADY_APPLIED,
--     SOURCE_STATE_CONFLICT).
--   - horsies_workflow_node_apply: an answer with no phase-2 record before the locks (ALREADY_APPLIED,
--     PENDING_ABSENT), for horsies_workflow_node_finish and horsies_workflow_phase2_recover.
--   - horsies_enqueue_task: a repeated send whose task history holds (SAME_COMMAND, PAYLOAD_MISMATCH).
--   - horsies_insert_task_rows: a batch with an id that a live row holds (SAME_COMMAND, PAYLOAD_MISMATCH,
--     CONFLICT_UNVERIFIABLE), for horsies_enqueue_task, the schedule fire and the node task insert.
--   - horsies_command_result and horsies_rerun_command_result: every answer. Both are VOLATILE from this migration on
--     (STABLE before): they write WAL.
--   - horsies_settle_first_line: LINE_RECORDED before the table lock.
--   - horsies_workflow_pause and horsies_workflow_resume: NOT_FOUND and the refusal that reports the observed status
--     (NOT_RUNNING, NOT_PAUSED): a pause sent again after a lost reply reads its own earlier pause there.
--     horsies_workflow_cancel locks the found row (FOR UPDATE) for the same answer and does not change.
-- - The answers that write WAL before they return do not change: a found row locked FOR UPDATE, FOR SHARE or FOR KEY
--   SHARE (the key reservation REPLAY of a keyed send, the workflow node finish after its locks, the workflow child
--   finish, the release-line steps), a row inserted or updated (the command answer of a KEY_REPLAYED send), the
--   conflict of INSERT ... ON CONFLICT DO UPDATE, which locks the found row (the workflow start), or an ACCESS
--   EXCLUSIVE table lock, which PostgreSQL logs for the standbys.
--
-- Rows written before this migration do not change, and the migration writes no row.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control. The comment above each function in this file, with the comment of the migration that
-- it names, is the contract of that function from this migration on.
--
-- Locks: none on a table. CREATE FUNCTION and CREATE OR REPLACE FUNCTION lock only the function rows of the catalog.


------------------------------------------------------------------------------------------------------------------------
-- The commit of an answer waits for synchronous replication
------------------------------------------------------------------------------------------------------------------------

-- horsies_commit_waits_for_replication(): makes the commit of the calling transaction wait for synchronous
-- replication, also when the transaction writes no row. Internal: the answers that report an earlier commit call it.
--
-- Guarantee:
-- - Writes one WAL record: a transactional logical decoding message (pg_logical_emit_message) with the prefix
--   'horsies' and an empty content. A transactional message takes the transaction id.
-- - So the commit of the calling transaction flushes its WAL and waits for the synchronous standbys, as the commit of
--   a row write does. WAL is one sequence: the wait for the commit record of the caller covers every commit before
--   it. An answer that reports an earlier commit is on the synchronous standbys when its own commit returns without
--   the warning "canceling wait for synchronous replication"; with that warning, the client reads the answer as an
--   unknown outcome and sends it again.
-- - Writes no row, takes no lock and reads no table. A logical decoding consumer that asks for messages receives one
--   message with the prefix 'horsies' per call. Every role may call pg_logical_emit_message (no ACL), on every
--   wal_level.
-- Callers (migration 1027): horsies_terminalization_miss, horsies_cancel_task, horsies_workflow_node_apply,
-- horsies_enqueue_task, horsies_insert_task_rows, horsies_command_result, horsies_rerun_command_result,
-- horsies_settle_first_line, horsies_workflow_pause and horsies_workflow_resume, each in the answers that its comment
-- names.
-- Returns: nothing.
CREATE FUNCTION horsies_commit_waits_for_replication() RETURNS void
    LANGUAGE plpgsql VOLATILE
    AS $$
BEGIN
    PERFORM pg_logical_emit_message(true, 'horsies', ''::text);
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The answers that report an earlier commit
------------------------------------------------------------------------------------------------------------------------

-- horsies_terminalization_miss: the contract of the comment above its definition in
-- core/migrations/1010_terminalization_miss_claim_generation.sql,
-- and: when the task has no live row, the function calls horsies_commit_waits_for_replication before it
-- reads history, so each answer from history (TASK_ABSENT, LOST_CLAIM, ALREADY_APPLIED, SOURCE_STATE_CONFLICT with
-- FOREIGN_TERMINALIZATION) commits with a wait for synchronous replication. An answer for a live row holds the
-- row lock FOR UPDATE, which writes WAL.
CREATE OR REPLACE FUNCTION horsies_terminalization_miss(p_task_id uuid, p_kind text, p_fence_kind text, p_worker_id text, p_claimed_at timestamp with time zone) RETURNS SETOF horsies_terminalization_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_family text;
    v_row horsies_tasks%ROWTYPE;
    v_provenance record;
    v_history_claimed_at timestamptz;
    v_history_worker_id varchar;
    v_held boolean;
BEGIN
    v_family := horsies_terminalization_family(p_kind);
    IF p_task_id IS NULL OR v_family IS NULL THEN
        RAISE EXCEPTION 'horsies_terminalization_miss needs a task id and one of the 15 kinds, got % and %',
            p_task_id, p_kind
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_fence_kind
        WHEN 'NONE' THEN
            IF num_nulls(p_worker_id, p_claimed_at) <> 2 THEN
                RAISE EXCEPTION 'fence NONE takes no worker and no claim generation'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'OWNER' THEN
            IF p_worker_id IS NULL OR p_claimed_at IS NOT NULL THEN
                RAISE EXCEPTION 'fence OWNER takes a worker and no claim generation'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'OWNER_AND_GENERATION' THEN
            IF num_nulls(p_worker_id, p_claimed_at) <> 0 THEN
                RAISE EXCEPTION 'fence OWNER_AND_GENERATION takes a worker and a claim generation'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'unknown fence kind %', p_fence_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    SELECT * INTO v_row
    FROM horsies_tasks AS t
    WHERE t.id = p_task_id
    FOR UPDATE;

    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF NOT FOUND THEN
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'TASK_ABSENT'::text,
                NULL::timestamptz, NULL::text,
                NULL::text, NULL::varchar, NULL::timestamptz,
                NULL::text, NULL::jsonb;
            RETURN;
        END IF;
        IF horsies_terminalization_family(v_provenance.terminalization_kind) IS NOT DISTINCT FROM v_family THEN
            IF p_fence_kind = 'OWNER_AND_GENERATION' THEN
                SELECT (d.task_row).claimed_at, (d.task_row).last_claimed_worker_id
                INTO v_history_claimed_at, v_history_worker_id
                FROM horsies_task_detail_staged(p_task_id) AS d
                WHERE d.location = 'HISTORY';
                IF NOT FOUND THEN
                    RETURN QUERY SELECT
                        p_task_id, NULL::bigint, 'TASK_ABSENT'::text,
                        NULL::timestamptz, NULL::text,
                        NULL::text, NULL::varchar, NULL::timestamptz,
                        NULL::text, NULL::jsonb;
                    RETURN;
                END IF;
                IF v_history_claimed_at IS NOT NULL
                   AND (v_history_claimed_at <> p_claimed_at
                        OR v_history_worker_id IS DISTINCT FROM p_worker_id::varchar) THEN
                    RETURN QUERY SELECT
                        p_task_id, NULL::bigint, 'LOST_CLAIM'::text,
                        NULL::timestamptz, NULL::text,
                        v_provenance.status::text, v_history_worker_id, v_history_claimed_at,
                        NULL::text, NULL::jsonb;
                    RETURN;
                END IF;
            END IF;
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'ALREADY_APPLIED'::text,
                v_provenance.terminal_at, v_provenance.terminalization_kind,
                v_provenance.status, NULL::varchar, NULL::timestamptz,
                NULL::text, NULL::jsonb;
            RETURN;
        END IF;
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text,
            v_provenance.terminal_at, v_provenance.terminalization_kind,
            v_provenance.status, NULL::varchar, NULL::timestamptz,
            'FOREIGN_TERMINALIZATION'::text, NULL::jsonb;
        RETURN;
    END IF;

    v_held := CASE p_fence_kind
        WHEN 'NONE' THEN TRUE
        WHEN 'OWNER' THEN v_row.claimed_by_worker_id IS NOT DISTINCT FROM p_worker_id::varchar
        WHEN 'OWNER_AND_GENERATION' THEN
            v_row.claimed_by_worker_id IS NOT DISTINCT FROM p_worker_id::varchar
            AND v_row.claimed_at IS NOT DISTINCT FROM p_claimed_at
    END;
    IF NOT v_held THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'LOST_CLAIM'::text,
            NULL::timestamptz, NULL::text,
            v_row.status::text, v_row.claimed_by_worker_id, v_row.claimed_at,
            NULL::text, NULL::jsonb;
        RETURN;
    END IF;

    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text,
        NULL::timestamptz, NULL::text,
        v_row.status::text, v_row.claimed_by_worker_id, v_row.claimed_at,
        NULL::text, NULL::jsonb;
END
$$;

-- horsies_cancel_task: the contract of the comment above its definition in
-- core/migrations/1012_release_line.sql,
-- and: when the task has no live row, the function calls horsies_commit_waits_for_replication before it reads
-- history, so each answer from history (TASK_ABSENT, ALREADY_APPLIED, SOURCE_STATE_CONFLICT) commits with a wait
-- for synchronous replication. An answer for a live row holds the row lock FOR UPDATE, which writes WAL.
CREATE OR REPLACE FUNCTION horsies_cancel_task(p_task_id uuid, p_include_running boolean, p_release_line integer)
RETURNS TABLE(
    task_id uuid,
    ordinality bigint,
    outcome text,
    terminal_at timestamp with time zone,
    terminalization_kind text,
    observed_status text,
    observed_worker_id text,
    observed_claimed_at timestamp with time zone,
    guard_kind text,
    observed_guard jsonb
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_row horsies_tasks;
    v_provenance record;
    v_terminal_at timestamptz;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_cancel_task');
    IF num_nulls(p_task_id, p_include_running) <> 0 THEN
        RAISE EXCEPTION 'horsies_cancel_task: the task and the running choice are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.is_workflow_task, t AS task
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE;

    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF NOT FOUND THEN
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'TASK_ABSENT'::text, NULL::timestamptz, NULL::text,
                NULL::text, NULL::text, NULL::timestamptz, NULL::text, NULL::jsonb;
            RETURN;
        END IF;
        RETURN QUERY SELECT
            p_task_id, NULL::bigint,
            CASE
                WHEN NOT v_provenance.is_workflow_task AND v_provenance.terminalization_kind = 'CANCEL_ADMIN'
                THEN 'ALREADY_APPLIED'
                ELSE 'SOURCE_STATE_CONFLICT'
            END::text,
            v_provenance.terminal_at, v_provenance.terminalization_kind::text,
            v_provenance.status::text, NULL::text, NULL::timestamptz,
            CASE
                WHEN v_provenance.is_workflow_task THEN 'WORKFLOW_TASK'
                WHEN v_provenance.terminalization_kind = 'CANCEL_ADMIN' THEN NULL
                ELSE 'FOREIGN_TERMINALIZATION'
            END::text,
            NULL::jsonb;
        RETURN;
    END IF;

    IF v_task.is_workflow_task THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, 'WORKFLOW_TASK'::text,
            NULL::jsonb;
        RETURN;
    END IF;
    IF NOT (v_task.status IN ('PENDING', 'CLAIMED') OR (p_include_running AND v_task.status = 'RUNNING')) THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
        RETURN;
    END IF;

    v_terminal_at := NOW();
    v_row := v_task.task;
    IF v_row.status = 'RUNNING' THEN
        INSERT INTO horsies_task_attempts (
            task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message, failed_reason,
            worker_id, worker_hostname, worker_pid, worker_process_name,
            phase_record_version, enqueued_at, claimed_at, attempt_claims, first_claimed_at, placed_at,
            finalizing_at, recorded_by, last_seen_at
        )
        VALUES (
            v_row.id, v_row.retry_count + 1, 'CANCELLED', FALSE, COALESCE(v_row.started_at, v_terminal_at),
            v_terminal_at, 'TASK_CANCELLED', 'Cancelled via monitoring API', NULL,
            v_row.claimed_by_worker_id, v_row.worker_hostname, v_row.worker_pid, v_row.worker_process_name,
            -- Phase record version 1, from the locked row. The cancel observed no placement and records no last
            -- sign of life: the attempt ended at the cancel.
            1, v_row.enqueued_at, v_row.claimed_at, v_row.attempt_claims, v_row.first_claimed_at, NULL,
            v_row.finalizing_at, 'CANCEL', NULL
        );
    END IF;
    PERFORM horsies_move_task_to_history(
        v_row, 'CANCELLED', 'CANCEL_ADMIN', v_terminal_at, NULL, 'TASK_CANCELLED', 'Cancelled via monitoring API'
    );
    IF v_row.status = 'RUNNING' THEN
        PERFORM pg_notify(
            'horsies_task_cancel',
            p_task_id::text || ' ' || floor(extract(epoch FROM v_row.claimed_at) * 1000000)::bigint::text
        );
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'CANCEL_ADMIN'::text,
        v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
END
$$;

-- horsies_workflow_node_apply: the contract of the comment above its definition in
-- core/baseline/0005_workflow_functions.sql,
-- and: when the task has no phase-2 record at the first read, the function calls
-- horsies_commit_waits_for_replication before it reads the node, so that answer (ALREADY_APPLIED, PENDING_ABSENT)
-- commits with a wait for synchronous replication. Every later answer holds the row locks FOR UPDATE of the
-- workflow and the node, which write WAL.
CREATE OR REPLACE FUNCTION horsies_workflow_node_apply(p_task_id uuid, p_wake boolean)
    RETURNS TABLE (disposition text, workflow_id uuid, task_index integer, workflow_status text, node_status text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_pending horsies_workflow_phase2_pending%ROWTYPE;
    v_workflow_status text;
    v_node record;
    v_source record;
    v_status text;
BEGIN
    PERFORM horsies_workflow_require(p_wake IS NOT NULL, 'wake must not be NULL');
    SELECT * INTO v_pending FROM horsies_workflow_phase2_pending p WHERE p.task_id = p_task_id;
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT n.workflow_id, n.task_index, n.status, w.status AS workflow_status INTO v_node
        FROM horsies_workflow_tasks n
        JOIN horsies_workflows w ON w.id = n.workflow_id
        WHERE n.task_id = p_task_id;
        RETURN QUERY SELECT
            CASE WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN 'ALREADY_APPLIED'
                 ELSE 'PENDING_ABSENT' END,
            v_node.workflow_id, v_node.task_index, v_node.workflow_status::text, v_node.status::text;
        RETURN;
    END IF;

    SELECT w.status INTO v_workflow_status FROM horsies_workflows w WHERE w.id = v_pending.workflow_id FOR UPDATE;
    SELECT n.id, n.task_index, n.status, n.queue_name INTO v_node
    FROM horsies_workflow_tasks n
    WHERE n.id = v_pending.workflow_node_row_id AND n.workflow_id = v_pending.workflow_id
    FOR UPDATE;
    PERFORM 1 FROM horsies_workflow_phase2_pending p WHERE p.task_id = p_task_id FOR UPDATE;
    IF NOT FOUND THEN
        -- A concurrent phase 2 of the same record committed while this call waited for the workflow row.
        RETURN QUERY SELECT
            CASE WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN 'ALREADY_APPLIED'
                 ELSE 'PENDING_ABSENT' END,
            v_pending.workflow_id, v_node.task_index, v_workflow_status, v_node.status::text;
        RETURN;
    END IF;
    IF p_wake THEN
        PERFORM pg_notify('task_queue_' || v_node.queue_name, 'capacity');
    END IF;

    SELECT * INTO v_source FROM horsies_workflow_phase2_source(v_pending);
    IF v_source.failure IS NOT NULL THEN
        RETURN QUERY SELECT v_source.failure, v_pending.workflow_id, v_node.task_index, v_workflow_status,
            v_node.status::text;
        RETURN;
    END IF;

    v_status := CASE WHEN v_pending.terminalization_kind = 'COMPLETE_LOCKED' THEN 'COMPLETED' ELSE 'FAILED' END;
    UPDATE horsies_workflow_tasks n
    SET status = v_status, result = convert_from(v_source.payload, 'UTF8'), completed_at = now()
    WHERE n.id = v_node.id AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
    DELETE FROM horsies_workflow_phase2_pending p WHERE p.task_id = p_task_id;
    IF v_pending.recovery_source = 'QUARANTINE' THEN
        DELETE FROM horsies_workflow_phase2_quarantine q WHERE q.task_id = v_pending.quarantine_task_id;
    END IF;
    RETURN QUERY SELECT
        CASE
            WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN 'ALREADY_APPLIED'
            WHEN v_workflow_status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN 'APPLIED_WORKFLOW_ENDED'
            ELSE 'APPLIED'
        END,
        v_pending.workflow_id, v_node.task_index, v_workflow_status,
        CASE WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN v_node.status::text ELSE v_status END;
END;
$$;

-- horsies_enqueue_task: the contract of the comment above its definition in
-- core/migrations/1012_release_line.sql,
-- and: a repeated send (p_send_kind REPEAT) whose task history holds calls horsies_commit_waits_for_replication
-- before it answers SAME_COMMAND or PAYLOAD_MISMATCH, so that answer commits with a wait for synchronous
-- replication. A keyed send writes its key reservation, and a new task row is an insert: both write WAL.
CREATE OR REPLACE FUNCTION horsies_enqueue_task(
    p_task_id uuid,
    p_task_name text,
    p_queue_name text,
    p_priority integer,
    p_input text,
    p_task_options text,
    p_execution text,
    p_retention_class_key text,
    p_retain_rerun_input boolean,
    p_max_retries integer,
    p_good_until timestamp with time zone,
    p_sent_at timestamp with time zone,
    p_start_kind text,
    p_start_at timestamp with time zone,
    p_start_delay_s integer,
    p_fingerprint_version smallint,
    p_fingerprint bytea,
    p_lineage_kind text,
    p_rerun_of_task_id uuid,
    p_rerun_root_task_id uuid,
    p_key_kind text,
    p_key_digest bytea,
    p_key_scope_version smallint,
    p_key_window interval,
    p_send_kind text,
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea,
    p_release_line integer
) RETURNS TABLE(outcome text, task_id uuid)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_enqueued_at timestamptz;
    v_keyed boolean;
    v_claim horsies_key_reservation_outcome;
    v_provenance record;
    v_outcome text;
    v_bound_digest bytea;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_enqueue_task');
    IF num_nulls(
        p_task_id, p_task_name, p_queue_name, p_priority, p_input, p_execution, p_retention_class_key,
        p_retain_rerun_input, p_max_retries, p_sent_at, p_start_kind, p_fingerprint_version, p_fingerprint,
        p_lineage_kind, p_key_kind, p_send_kind, p_trace_kind
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_enqueue_task: a required argument is NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(p_fingerprint) <> 32 OR p_fingerprint_version <= 0 THEN
        RAISE EXCEPTION 'horsies_enqueue_task: the fingerprint must be 32 bytes with a positive version'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_start_kind
        WHEN 'NOW' THEN
            IF num_nulls(p_start_at, p_start_delay_s) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start NOW takes no time and no delay'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := statement_timestamp();
        WHEN 'AT' THEN
            IF p_start_at IS NULL OR p_start_delay_s IS NOT NULL THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start AT takes a time and no delay'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := p_start_at;
        WHEN 'AFTER_DELAY' THEN
            IF p_start_delay_s IS NULL OR p_start_at IS NOT NULL OR p_start_delay_s < 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start AFTER_DELAY takes a delay of 0 s or more and no time'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := statement_timestamp() + make_interval(secs => p_start_delay_s);
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown start kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    CASE p_lineage_kind
        WHEN 'FIRST_RUN' THEN
            IF num_nulls(p_rerun_of_task_id, p_rerun_root_task_id) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a first run has no lineage'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'RERUN' THEN
            IF num_nulls(p_rerun_of_task_id, p_rerun_root_task_id) <> 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a rerun names its source and its root'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown lineage kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    CASE p_key_kind
        WHEN 'UNKEYED' THEN
            IF num_nulls(p_key_digest, p_key_scope_version, p_key_window) <> 3 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: an unkeyed send has no key values'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_keyed := FALSE;
        WHEN 'KEYED' THEN
            IF num_nulls(p_key_digest, p_key_scope_version, p_key_window) <> 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a keyed send names its digest, scope version and window'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_keyed := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown key kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    IF p_send_kind NOT IN ('FIRST', 'REPEAT') THEN
        RAISE EXCEPTION 'horsies_enqueue_task: unknown send kind'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_trace_kind
        WHEN 'NO_CARRIER' THEN
            IF num_nulls(p_trace_carrier, p_trace_id) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a send with no carrier has no trace values'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'CARRIER' THEN
            IF num_nulls(p_trace_carrier, p_trace_id) <> 0 OR octet_length(p_trace_id) <> 16 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a send with a carrier names its text and its 16-byte trace id'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown trace kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    -- 1. The key reservation. The claim refuses a digest that is not 32 bytes and a window outside 0..30 days.
    IF v_keyed THEN
        SELECT * INTO STRICT v_claim
        FROM horsies_key_reservation_claim(
            p_key_digest, p_key_scope_version, p_key_window,
            p_fingerprint_version, p_fingerprint, p_task_id
        );
        CASE v_claim.outcome
            WHEN 'REPLAY' THEN
                RETURN QUERY SELECT 'KEY_REPLAY'::text, v_claim.task_id;
                RETURN;
            WHEN 'CONFLICT' THEN
                RETURN QUERY SELECT 'KEY_CONFLICT'::text, v_claim.task_id;
                RETURN;
            WHEN 'APPLIED' THEN
                NULL;
        END CASE;
    END IF;

    -- 2. A repeat probes history under the task advisory lock.
    IF p_send_kind = 'REPEAT' THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF FOUND THEN
            PERFORM horsies_commit_waits_for_replication();
            v_outcome := CASE
                WHEN v_provenance.command_fingerprint_version = p_fingerprint_version
                     AND v_provenance.command_fingerprint = p_fingerprint
                     AND v_provenance.sent_at = p_sent_at THEN 'SAME_COMMAND'
                ELSE 'PAYLOAD_MISMATCH'
            END;
            IF v_keyed THEN
                DELETE FROM horsies_key_reservations r
                WHERE r.idempotency_key_digest = p_key_digest
                  AND r.task_id = p_task_id
                  AND r.disposition = 'LIVE';
            END IF;
            RETURN QUERY SELECT v_outcome, p_task_id;
            RETURN;
        END IF;
    END IF;

    -- 3. The insert, or the classified conflict.
    SELECT i.outcome INTO STRICT v_outcome
    FROM horsies_insert_task_rows(
        ARRAY[p_task_id], ARRAY[p_task_name], ARRAY[p_queue_name], ARRAY[p_priority], ARRAY[p_input],
        ARRAY[p_task_options], ARRAY[p_execution], ARRAY[p_retention_class_key], ARRAY[p_retain_rerun_input],
        ARRAY[p_max_retries], ARRAY[p_good_until], ARRAY[p_sent_at], ARRAY[v_enqueued_at], ARRAY[FALSE],
        ARRAY[p_fingerprint_version], ARRAY[p_fingerprint],
        ARRAY[CASE WHEN v_keyed THEN p_key_digest END], ARRAY[p_rerun_of_task_id], ARRAY[p_rerun_root_task_id],
        ARRAY[p_trace_carrier], ARRAY[p_trace_id], statement_timestamp(),
        CASE WHEN v_keyed THEN 'FOR_UPDATE' ELSE 'NONE' END
    ) AS i;

    -- 4. A keyed send on a live row of the same command binds its key; the row is locked by the read in step 3.
    IF v_keyed AND v_outcome = 'SAME_COMMAND' THEN
        SELECT t.idempotency_key_digest INTO STRICT v_bound_digest
        FROM horsies_tasks t
        WHERE t.id = p_task_id;
        IF v_bound_digest IS NULL THEN
            UPDATE horsies_tasks t
            SET idempotency_key_digest = p_key_digest
            WHERE t.id = p_task_id;
        ELSIF v_bound_digest <> p_key_digest THEN
            v_outcome := 'PAYLOAD_MISMATCH';
        END IF;
    END IF;

    -- 5. A keyed send that wrote no row and bound no key leaves no reservation.
    IF v_keyed AND v_outcome NOT IN ('INSERTED', 'SAME_COMMAND') THEN
        DELETE FROM horsies_key_reservations r
        WHERE r.idempotency_key_digest = p_key_digest
          AND r.task_id = p_task_id
          AND r.disposition = 'LIVE';
    END IF;

    RETURN QUERY SELECT v_outcome, p_task_id;
END
$$;

-- horsies_insert_task_rows: the contract of the comment above its definition in
-- core/migrations/1001_lifecycle_record.sql,
-- and: a batch with an id that a live row holds calls horsies_commit_waits_for_replication before it reads the
-- conflicting rows, so each answer of that batch (SAME_COMMAND, PAYLOAD_MISMATCH, CONFLICT_UNVERIFIABLE) commits
-- with a wait for synchronous replication, also when p_conflict_lock is NONE and no row was inserted.
CREATE OR REPLACE FUNCTION horsies_insert_task_rows(
    p_ids uuid[],
    p_task_names text[],
    p_queue_names text[],
    p_priorities integer[],
    p_inputs text[],
    p_task_options text[],
    p_executions text[],
    p_retention_class_keys text[],
    p_retain_rerun_inputs boolean[],
    p_max_retries integer[],
    p_good_untils timestamp with time zone[],
    p_sent_ats timestamp with time zone[],
    p_enqueued_ats timestamp with time zone[],
    p_is_workflow_tasks boolean[],
    p_fingerprint_versions smallint[],
    p_fingerprints bytea[],
    p_key_digests bytea[],
    p_rerun_of_task_ids uuid[],
    p_rerun_root_task_ids uuid[],
    p_trace_carriers text[],
    p_trace_ids bytea[],
    p_row_time timestamp with time zone,
    p_conflict_lock text
) RETURNS TABLE(ordinality bigint, task_id uuid, outcome text)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_count integer;
    v_inserted uuid[];
    v_conflicts uuid[];
BEGIN
    IF p_conflict_lock IS NULL OR p_conflict_lock NOT IN ('NONE', 'FOR_UPDATE') THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: unknown conflict lock'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_row_time IS NULL THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: the row time must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF num_nulls(
        p_ids, p_task_names, p_queue_names, p_priorities, p_inputs, p_task_options, p_executions,
        p_retention_class_keys, p_retain_rerun_inputs, p_max_retries, p_good_untils, p_sent_ats, p_enqueued_ats,
        p_is_workflow_tasks, p_fingerprint_versions, p_fingerprints, p_key_digests, p_rerun_of_task_ids,
        p_rerun_root_task_ids, p_trace_carriers, p_trace_ids
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: row arrays must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_count := cardinality(p_ids);
    IF cardinality(p_task_names) <> v_count OR cardinality(p_queue_names) <> v_count
       OR cardinality(p_priorities) <> v_count OR cardinality(p_inputs) <> v_count
       OR cardinality(p_task_options) <> v_count OR cardinality(p_executions) <> v_count
       OR cardinality(p_retention_class_keys) <> v_count OR cardinality(p_retain_rerun_inputs) <> v_count
       OR cardinality(p_max_retries) <> v_count OR cardinality(p_good_untils) <> v_count
       OR cardinality(p_sent_ats) <> v_count OR cardinality(p_enqueued_ats) <> v_count
       OR cardinality(p_is_workflow_tasks) <> v_count OR cardinality(p_fingerprint_versions) <> v_count
       OR cardinality(p_fingerprints) <> v_count OR cardinality(p_key_digests) <> v_count
       OR cardinality(p_rerun_of_task_ids) <> v_count OR cardinality(p_rerun_root_task_ids) <> v_count
       OR cardinality(p_trace_carriers) <> v_count OR cardinality(p_trace_ids) <> v_count THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: row array lengths differ'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF array_position(p_task_names, NULL) IS NOT NULL OR array_position(p_queue_names, NULL) IS NOT NULL
       OR array_position(p_priorities, NULL) IS NOT NULL OR array_position(p_inputs, NULL) IS NOT NULL
       OR array_position(p_executions, NULL) IS NOT NULL
       OR array_position(p_retention_class_keys, NULL) IS NOT NULL
       OR array_position(p_retain_rerun_inputs, NULL) IS NOT NULL
       OR array_position(p_max_retries, NULL) IS NOT NULL OR array_position(p_sent_ats, NULL) IS NOT NULL
       OR array_position(p_enqueued_ats, NULL) IS NOT NULL
       OR array_position(p_is_workflow_tasks, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: a required row value is NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- count(DISTINCT) skips NULL, so a NULL id fails this check too.
    IF v_count <> (SELECT count(DISTINCT u.id) FROM unnest(p_ids) AS u(id)) THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: task ids must be distinct and non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_count = 0 THEN
        RETURN;
    END IF;

    WITH inserted AS (
        INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
            created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
            enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
            finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
            next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
            rerun_root_task_id, trace_carrier, trace_id, attempt_claims, first_claimed_at
        )
        SELECT
            r.id, r.task_name, r.queue_name, r.priority, r.input, r.task_options, r.execution,
            r.retention_class_key, r.sent_at,
            p_row_time, r.fingerprint_version, r.fingerprint, r.key_digest, 'PENDING',
            r.enqueued_at, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, 0, r.max_retries,
            NULL, r.good_until, r.is_workflow_task, p_row_time, r.retain_rerun_input, r.rerun_of_task_id,
            r.rerun_root_task_id, r.trace_carrier, r.trace_id, 0, NULL
        FROM unnest(
            p_ids, p_task_names, p_queue_names, p_priorities, p_inputs, p_task_options, p_executions,
            p_retention_class_keys, p_retain_rerun_inputs, p_max_retries, p_good_untils, p_sent_ats,
            p_enqueued_ats, p_is_workflow_tasks, p_fingerprint_versions, p_fingerprints, p_key_digests,
            p_rerun_of_task_ids, p_rerun_root_task_ids, p_trace_carriers, p_trace_ids
        ) AS r(
            id, task_name, queue_name, priority, input, task_options, execution, retention_class_key,
            retain_rerun_input, max_retries, good_until, sent_at, enqueued_at, is_workflow_task,
            fingerprint_version, fingerprint, key_digest, rerun_of_task_id, rerun_root_task_id, trace_carrier,
            trace_id
        )
        ORDER BY r.id
        ON CONFLICT (id) DO NOTHING
        RETURNING horsies_tasks.id
    )
    SELECT COALESCE(array_agg(i.id), ARRAY[]::uuid[]) INTO v_inserted FROM inserted i;

    IF cardinality(v_inserted) = v_count THEN
        RETURN QUERY
        SELECT u.position, u.id, 'INSERTED'::text
        FROM unnest(p_ids) WITH ORDINALITY AS u(id, position)
        ORDER BY u.position;
        RETURN;
    END IF;

    PERFORM horsies_commit_waits_for_replication();
    SELECT array_agg(u.id ORDER BY u.id) INTO v_conflicts
    FROM unnest(p_ids) AS u(id)
    WHERE u.id <> ALL (v_inserted);

    -- New statements, so their snapshots see a row whose insert committed while the insert above waited on it.
    -- FOR_UPDATE locks the conflicting rows in id order first; a row that a move deleted meanwhile is skipped by
    -- the lock and absent from the read that follows.
    IF p_conflict_lock = 'FOR_UPDATE' THEN
        PERFORM 1
        FROM horsies_tasks t
        WHERE t.id = ANY (v_conflicts)
        ORDER BY t.id
        FOR UPDATE;
    END IF;

    RETURN QUERY
    WITH requested AS (
        SELECT r.id, r.position, r.fingerprint_version, r.fingerprint, r.sent_at
        FROM unnest(p_ids, p_fingerprint_versions, p_fingerprints, p_sent_ats) WITH ORDINALITY
            AS r(id, fingerprint_version, fingerprint, sent_at, position)
    ),
    stored AS (
        SELECT t.id, t.command_fingerprint_version, t.command_fingerprint, t.sent_at
        FROM horsies_tasks t
        WHERE t.id = ANY (v_conflicts)
    )
    SELECT q.position, q.id,
        CASE
            WHEN q.id = ANY (v_inserted) THEN 'INSERTED'
            WHEN s.id IS NULL THEN 'CONFLICT_UNVERIFIABLE'
            WHEN q.fingerprint IS NULL OR s.command_fingerprint IS NULL THEN 'PAYLOAD_MISMATCH'
            WHEN s.command_fingerprint_version = q.fingerprint_version
                 AND s.command_fingerprint = q.fingerprint
                 AND s.sent_at = q.sent_at THEN 'SAME_COMMAND'
            ELSE 'PAYLOAD_MISMATCH'
        END::text
    FROM requested q
    LEFT JOIN stored s ON s.id = q.id
    ORDER BY q.position;
END
$$;

-- horsies_command_result: the contract of the comment above its definition in
-- core/migrations/1019_send_in.sql,
-- with these changes: the function is VOLATILE (STABLE before), and it calls horsies_commit_waits_for_replication
-- before its first read, so each answer (ANSWER, TASK, NOT_RECORDED) commits with a wait for synchronous
-- replication. It writes one WAL record and no row; "Reads only" no longer holds.
CREATE OR REPLACE FUNCTION horsies_command_result(p_command_id uuid)
RETURNS TABLE(source text, command_kind text, answer text, subject_task_id uuid)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_answer horsies_command_answers;
BEGIN
    IF p_command_id IS NULL THEN
        RAISE EXCEPTION 'horsies_command_result: the command id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM horsies_commit_waits_for_replication();
    SELECT a.* INTO v_answer
    FROM horsies_command_answers a
    WHERE a.command_id = p_command_id
      AND (a.expires_at IS NULL OR a.expires_at > statement_timestamp());
    IF FOUND THEN
        RETURN QUERY SELECT 'ANSWER'::text, v_answer.command_kind::text, v_answer.answer::text,
            v_answer.subject_task_id;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_task_provenance_staged(p_command_id)) THEN
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::text, NULL::text, NULL::uuid;
END
$$;

-- horsies_rerun_command_result: the contract of the comment above its definition in
-- core/migrations/1021_rerun_in.sql,
-- with these changes: the function is VOLATILE (STABLE before), and it calls
-- horsies_commit_waits_for_replication before its first read, so each answer (ANSWER, TASK, NOT_RECORDED) commits
-- with a wait for synchronous replication. It writes one WAL record and no row.
CREATE OR REPLACE FUNCTION horsies_rerun_command_result(p_command_id uuid)
RETURNS TABLE(
    source text,
    command_kind text,
    answer text,
    subject_task_id uuid,
    answer_detail text,
    source_task_id uuid,
    rerun_of_task_id uuid,
    rerun_root_task_id uuid
)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_answer horsies_command_answers;
    v_rerun_of uuid;
    v_rerun_root uuid;
    v_detail record;
BEGIN
    IF p_command_id IS NULL THEN
        RAISE EXCEPTION 'horsies_rerun_command_result: the command id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM horsies_commit_waits_for_replication();
    SELECT a.* INTO v_answer
    FROM horsies_command_answers a
    WHERE a.command_id = p_command_id
      AND (a.expires_at IS NULL OR a.expires_at > statement_timestamp());
    IF FOUND THEN
        RETURN QUERY SELECT 'ANSWER'::text, v_answer.command_kind::text, v_answer.answer::text,
            v_answer.subject_task_id, v_answer.answer_detail, v_answer.source_task_id, NULL::uuid, NULL::uuid;
        RETURN;
    END IF;
    SELECT t.rerun_of_task_id, t.rerun_root_task_id INTO v_rerun_of, v_rerun_root
    FROM horsies_tasks t
    WHERE t.id = p_command_id;
    IF FOUND THEN
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid, v_rerun_of,
            v_rerun_root;
        RETURN;
    END IF;
    SELECT d.location, d.task_row INTO v_detail FROM horsies_task_detail_staged(p_command_id) AS d;
    IF FOUND AND v_detail.location = 'HISTORY' THEN
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid,
            (v_detail.task_row).rerun_of_task_id, (v_detail.task_row).rerun_root_task_id;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid, NULL::uuid,
        NULL::uuid;
END
$$;

-- horsies_settle_first_line: the contract of the comment above its definition in
-- core/migrations/1012_release_line.sql,
-- and: the answer LINE_RECORDED before the table lock calls horsies_commit_waits_for_replication, so it commits
-- with a wait for synchronous replication. The answers after the ACCESS EXCLUSIVE lock write WAL: PostgreSQL logs
-- that lock for the standbys.
CREATE OR REPLACE FUNCTION horsies_settle_first_line(p_line integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_line IS NULL OR p_line < 1 OR p_line > 65535 THEN
        RAISE EXCEPTION 'horsies_settle_first_line: the release line must be 1 to 65535, got %', p_line
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_release_line r WHERE r.only_row) THEN
        PERFORM horsies_commit_waits_for_replication();
        RETURN 'LINE_RECORDED';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT 1 FROM horsies_release_line r WHERE r.only_row) THEN
        RETURN 'LINE_RECORDED';
    END IF;
    INSERT INTO horsies_release_line (only_row, state, settled_line, settled_at)
    VALUES (true, 'SETTLED', p_line, statement_timestamp());
    PERFORM horsies_release_line_fence_admitting(p_line);
    RETURN 'SETTLED';
END
$$;

-- horsies_workflow_pause: the contract of the comment above its definition in
-- core/migrations/1012_release_line.sql,
-- and: when its UPDATE changes no row, the function calls horsies_commit_waits_for_replication before it reads
-- the workflow status, so that answer (NOT_FOUND, NOT_RUNNING) commits with a wait for synchronous replication.
CREATE OR REPLACE FUNCTION horsies_workflow_pause(p_workflow_id uuid, p_release_line integer)
    RETURNS TABLE (outcome text, observed_status text, paused_workflow_ids uuid[], abandoned_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_paused uuid[];
    v_abandoned uuid[];
    v_status text;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_pause');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_workflows w SET status = 'PAUSED', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'RUNNING';
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT w.status INTO v_status FROM horsies_workflows w WHERE w.id = p_workflow_id;
        RETURN QUERY SELECT CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_RUNNING' END,
            v_status, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    v_paused := ARRAY[p_workflow_id] || horsies_workflow_move_descendants(p_workflow_id, 'RUNNING', 'PAUSED');
    INSERT INTO horsies_workflow_events (
        workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT p.id, nextval('horsies_workflow_event_id'), 'WORKFLOW_PAUSED', now(), NULL, NULL, NULL, NULL
    FROM unnest(v_paused) WITH ORDINALITY AS p(id, position)
    ORDER BY p.position;
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_abandoned
    FROM horsies_abandon_nodes_of_paused_workflows(v_paused) AS o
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
    SELECT back_to_ready.workflow_id, nextval('horsies_workflow_event_id'), 'NODE_READY', now(), back_to_ready.id,
           NULL, NULL, NULL
    FROM back_to_ready
    ORDER BY back_to_ready.id;
    RETURN QUERY SELECT 'PAUSED'::text, 'PAUSED'::text, v_paused, v_abandoned;
END;
$$;

-- horsies_workflow_resume: the contract of the comment above its definition in
-- core/migrations/1012_release_line.sql,
-- and: when its UPDATE changes no row, the function calls horsies_commit_waits_for_replication before it reads
-- the workflow status, so that answer (NOT_FOUND, NOT_PAUSED) commits with a wait for synchronous replication.
CREATE OR REPLACE FUNCTION horsies_workflow_resume(p_workflow_id uuid, p_release_line integer) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_resumed uuid[];
    v_status text;
    v_workflow record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_resume');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_workflows w SET status = 'RUNNING', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'PAUSED';
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT w.status INTO v_status FROM horsies_workflows w WHERE w.id = p_workflow_id;
        RETURN NEXT horsies_workflow_outcome_row(
            CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_PAUSED' END, p_workflow_id, FALSE, v_status
        );
        RETURN;
    END IF;
    v_resumed := ARRAY[p_workflow_id] || horsies_workflow_move_descendants(p_workflow_id, 'PAUSED', 'RUNNING');
    INSERT INTO horsies_workflow_events (
        workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT p.id, nextval('horsies_workflow_event_id'), 'WORKFLOW_RESUMED', now(), NULL, NULL, NULL, NULL
    FROM unnest(v_resumed) WITH ORDINALITY AS p(id, position)
    ORDER BY p.position;

    FOR v_workflow IN
        SELECT w.id FROM horsies_workflows w WHERE w.id = ANY(v_resumed) ORDER BY w.depth, w.id
    LOOP
        RETURN QUERY SELECT * FROM horsies_workflow_promote(
            v_workflow.id,
            NULL,
            ARRAY(SELECT n.task_index FROM horsies_workflow_tasks n
                  WHERE n.workflow_id = v_workflow.id AND n.status = 'PENDING' ORDER BY n.task_index),
            ARRAY(SELECT n.task_index FROM horsies_workflow_tasks n
                  WHERE n.workflow_id = v_workflow.id AND n.status = 'READY' ORDER BY n.task_index)
        );
    END LOOP;

    -- Deepest first. A workflow of the set that is COMPLETED or FAILED here ended in this statement (each was PAUSED
    -- before it), by its own check or by a deeper child's advance: its parent node is advanced.
    FOR v_workflow IN
        SELECT w.id FROM horsies_workflows w
        WHERE w.id = ANY(v_resumed) AND w.id <> p_workflow_id
        ORDER BY w.depth DESC, w.id
    LOOP
        PERFORM horsies_workflow_try_complete(v_workflow.id);
        IF EXISTS (
            SELECT 1 FROM horsies_workflows w WHERE w.id = v_workflow.id AND w.status IN ('COMPLETED', 'FAILED')
        ) THEN
            RETURN QUERY SELECT * FROM horsies_workflow_child_finish(v_workflow.id) AS r WHERE r.row_kind <> 'OUTCOME';
        END IF;
    END LOOP;
    PERFORM horsies_workflow_try_complete(p_workflow_id);
    RETURN NEXT horsies_workflow_outcome_row('RESUMED', p_workflow_id, TRUE, NULL);
END;
$$;
