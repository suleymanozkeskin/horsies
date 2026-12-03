-- horsies schema migration 1034: a write owes its notices; a drain sends them after the commit.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1034 is refused by the checksum.
--
-- PostgreSQL takes one lock for each transaction that calls pg_notify (PreCommit_Notify: LockSharedObject on
-- "database 0", AccessExclusiveLock) and holds it until the end of the commit: the WAL flush and the wait for the
-- synchronous standbys. The lock tag names no database, so the notifying commits of every database of the server
-- complete one at a time: at most one per replication round trip with a synchronous standby, one per local WAL flush
-- without one. Before this migration a send, a claim, a task end, a workflow advance, a worker snapshot and a cancel
-- each called pg_notify in its own transaction.
--
-- A transaction that calls only pg_notify takes a transaction id at PreCommit_Notify but writes no WAL before its
-- commit record, so its commit neither flushes nor waits for the standbys (migration 1027 states the rule). One
-- exception: the transaction id that starts a new CLOG page writes a WAL record. synchronous_commit = off for that
-- transaction removes the exception.
--
-- Changes:
-- - horsies_notice_outbox (new, UNLOGGED): the owed notices, one row each. horsies_notice_outbox_id (new sequence):
--   their ids, in the order the writes owe them.
-- - horsies_notice_overflow (new, UNLOGGED): one row per channel whose notice was not stored because the outbox was
--   at its bound, until a drain sends the gap notice of that channel.
-- - horsies_owe_notice (new): stores one owed notice in the writing transaction, or records the overflow of its
--   channel.
-- - horsies_send_owed_notices (new): the drain. In a transaction of its own it takes committed owed rows, deletes
--   them, calls pg_notify for each, sends the gap notice (an empty payload) of each overflowed channel, and commits
--   with synchronous_commit off.
-- - Each function below calls horsies_owe_notice where it called pg_notify. Each keeps its arguments, its result and
--   every other statement: the text is the text of its last definition with `pg_notify(` replaced by
--   `horsies_owe_notice(` (the pairing test, core/src/sql_tests/notices_after_the_commit.rs).
--
-- A notice is sent after the commit of its write, by the next drain of any horsies process. A write that rolls back
-- owes nothing. A crash or a failover empties both UNLOGGED tables; every listener reads a gap at its reconnect.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control. The comment above each function in this file, with the comment of the migration that
-- it names, is the contract of that function from this migration on.
--
-- Locks: none on an existing table. CREATE TABLE and CREATE SEQUENCE make new objects; CREATE OR REPLACE FUNCTION
-- locks only the function rows of the catalog. The migration writes no row.


------------------------------------------------------------------------------------------------------------------------
-- The owed notices
------------------------------------------------------------------------------------------------------------------------

CREATE SEQUENCE horsies_notice_outbox_id AS bigint NO CYCLE;

-- One owed notice. channel and payload pass the checks of horsies_owe_notice, so pg_notify accepts each row.
CREATE UNLOGGED TABLE horsies_notice_outbox (
    id bigint NOT NULL,
    channel text NOT NULL,
    payload text NOT NULL,
    CONSTRAINT horsies_notice_outbox_pkey PRIMARY KEY (id)
);

-- A channel whose notice was not stored: the outbox was at its bound. A channel has at most one row per transaction
-- that was open when its first row committed; the drain sends one gap notice per channel and deletes the rows.
CREATE UNLOGGED TABLE horsies_notice_overflow (
    channel text NOT NULL
);

-- horsies_owe_notice(p_channel, p_payload): owe one notice in the calling transaction.
--
-- Guarantee:
-- - Refused (22023, invalid_parameter_value, as pg_notify): a NULL or empty channel; a channel of 64 bytes or more; a
--   payload of 8000 bytes or more. Refused (22023): a NULL or empty payload. The empty payload is the gap notice of
--   horsies_send_owed_notices, so no owed notice has one. A refusal fails the write, as pg_notify did.
-- - While horsies_notice_overflow holds a row: the notice is not stored. The function adds a row for its channel when
--   it sees none for that channel.
-- - Otherwise it takes the next id of horsies_notice_outbox_id. When the id is a multiple of the stride (1024), it
--   reads the oldest owed id that it sees. When the new id is the bound (65536) or more above it, the notice is not
--   stored and the function adds a row for its channel to horsies_notice_overflow. Otherwise it stores the row.
-- - The bound: the outbox holds at most 65536 rows plus the ids taken after the last stride check, plus the owed
--   rows of the transactions that were open at that check. A gap of the sequence (a rolled-back write) only makes the
--   check find the bound earlier.
-- - Sends nothing. A row is visible to a drain only after the commit of the calling transaction.
-- Returns: nothing.
CREATE FUNCTION horsies_owe_notice(p_channel text, p_payload text) RETURNS void
    LANGUAGE plpgsql VOLATILE
    AS $$
DECLARE
    -- The most owed rows. The largest single write, a workflow start of 10000 ready nodes (MAX_WORKFLOW_NODES), owes
    -- 3 rows per node and 2 for the workflow (30002), so one write never reaches the bound alone.
    c_bound CONSTANT bigint := 65536;
    -- The bound is read at one id in each stride: the read of the oldest owed id walks the dead index entries at the
    -- head of the outbox, so it runs once per 1024 owed notices, not for each one.
    c_stride CONSTANT bigint := 1024;
    -- pg_notify refuses a channel of NAMEDATALEN (64) bytes or more and a payload of 8000 bytes or more.
    c_channel_limit_bytes CONSTANT integer := 64;
    c_payload_limit_bytes CONSTANT integer := 8000;
    v_id bigint;
    v_oldest bigint;
BEGIN
    IF p_channel IS NULL OR p_channel = '' THEN
        RAISE EXCEPTION 'horsies_owe_notice needs a channel name'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(p_channel) >= c_channel_limit_bytes THEN
        RAISE EXCEPTION 'horsies_owe_notice: the channel name % is % bytes; pg_notify takes fewer than %',
            p_channel, octet_length(p_channel), c_channel_limit_bytes
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_payload IS NULL OR p_payload = '' THEN
        RAISE EXCEPTION 'horsies_owe_notice needs a payload on channel %: the empty payload is the gap notice',
            p_channel
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(p_payload) >= c_payload_limit_bytes THEN
        RAISE EXCEPTION 'horsies_owe_notice: the payload on channel % is % bytes; pg_notify takes fewer than %',
            p_channel, octet_length(p_payload), c_payload_limit_bytes
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    IF EXISTS (SELECT 1 FROM horsies_notice_overflow) THEN
        IF NOT EXISTS (SELECT 1 FROM horsies_notice_overflow AS f WHERE f.channel = p_channel) THEN
            INSERT INTO horsies_notice_overflow (channel) VALUES (p_channel);
        END IF;
        RETURN;
    END IF;

    v_id := nextval('horsies_notice_outbox_id');
    IF v_id % c_stride = 0 THEN
        SELECT o.id INTO v_oldest FROM horsies_notice_outbox AS o ORDER BY o.id LIMIT 1;
        IF v_id - v_oldest >= c_bound THEN
            INSERT INTO horsies_notice_overflow (channel) VALUES (p_channel);
            RETURN;
        END IF;
    END IF;
    INSERT INTO horsies_notice_outbox (id, channel, payload) VALUES (v_id, p_channel, p_payload);
END
$$;

-- horsies_send_owed_notices(p_limit): the drain. Send owed notices after the commit of their writes.
--
-- Guarantee:
-- - Refused (22023): a NULL limit or a limit below 1. Refused (55000, object_not_in_prerequisite_state): a call in a
--   transaction that already has a transaction id. The function turns off synchronous commit for its transaction, and
--   a transaction that wrote data must never commit that way. Each refusal changes nothing.
-- - Sets synchronous_commit to off for its transaction (set_config, local). Its commit then neither flushes WAL nor
--   waits for the synchronous standbys, so it holds the notify lock of PostgreSQL only for its queue insert and its
--   commit record. The rows it deletes are UNLOGGED: it writes no WAL before its commit record.
-- - Takes at most p_limit rows of horsies_notice_outbox in id order, FOR UPDATE SKIP LOCKED: a row of a transaction
--   that has not committed is not seen, and a row that another drain holds is skipped. Deletes them and calls
--   pg_notify(channel, payload) for each, in id order. PostgreSQL sends equal notices of one transaction once.
-- - Then takes at most p_limit rows of horsies_notice_overflow, FOR UPDATE SKIP LOCKED, deletes them, and calls
--   pg_notify(channel, '') once per channel: the gap notice. A listener of horsies reads it as a gap: notices of the
--   channel were not sent, so it reads its state again.
-- - The notices go out at the commit of the drain. A drain that fails or rolls back deletes nothing and sends nothing.
-- Returns one row: notices_sent (the outbox rows taken) and gap_rows_taken (the overflow rows taken). A caller drains
-- again when either equals p_limit.
CREATE FUNCTION horsies_send_owed_notices(p_limit integer)
    RETURNS TABLE(notices_sent integer, gap_rows_taken integer)
    LANGUAGE plpgsql VOLATILE
    AS $$
DECLARE
    v_notice record;
    v_gap record;
    v_notices integer := 0;
    v_gap_rows integer := 0;
BEGIN
    IF p_limit IS NULL OR p_limit < 1 THEN
        RAISE EXCEPTION 'horsies_send_owed_notices needs a row limit of 1 or more, got %', p_limit
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_send_owed_notices runs in a transaction of its own; this one has the id %',
            pg_current_xact_id_if_assigned()
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    PERFORM set_config('synchronous_commit', 'off', true);

    FOR v_notice IN
        WITH taken AS (
            DELETE FROM horsies_notice_outbox AS o
            WHERE o.id = ANY (ARRAY(
                SELECT h.id FROM horsies_notice_outbox AS h ORDER BY h.id LIMIT p_limit FOR UPDATE SKIP LOCKED
            ))
            RETURNING o.id, o.channel, o.payload
        )
        SELECT t.channel, t.payload FROM taken AS t ORDER BY t.id
    LOOP
        PERFORM pg_notify(v_notice.channel, v_notice.payload);
        v_notices := v_notices + 1;
    END LOOP;

    FOR v_gap IN
        WITH taken AS (
            DELETE FROM horsies_notice_overflow AS f
            WHERE f.ctid = ANY (ARRAY(
                SELECT g.ctid FROM horsies_notice_overflow AS g LIMIT p_limit FOR UPDATE SKIP LOCKED
            ))
            RETURNING f.channel
        )
        SELECT t.channel, count(*)::integer AS row_count FROM taken AS t GROUP BY t.channel ORDER BY t.channel
    LOOP
        PERFORM pg_notify(v_gap.channel, '');
        v_gap_rows := v_gap_rows + v_gap.row_count;
    END LOOP;

    RETURN QUERY SELECT v_notices, v_gap_rows;
END
$$;


------------------------------------------------------------------------------------------------------------------------
-- The writes owe their notices
------------------------------------------------------------------------------------------------------------------------

-- horsies_notify_task_changes: the contract of the comment above its definition in
-- core/baseline/0001_tables.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_notify_task_changes() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.status = 'PENDING' THEN
        PERFORM horsies_owe_notice('task_new', NEW.id::text);
        PERFORM horsies_owe_notice('task_queue_' || NEW.queue_name, 'new');
    END IF;
    PERFORM horsies_owe_notice('horsies_task_status', NEW.id::text);
    RETURN NULL;
END;
$$;

-- horsies_notify_task_status_change: the contract of the comment above its definition in
-- core/baseline/0001_tables.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_notify_task_status_change() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM horsies_owe_notice('horsies_task_status', NEW.id::text);
    RETURN NULL;
END;
$$;

-- horsies_notify_worker_state_change: the contract of the comment above its definition in
-- core/baseline/0001_tables.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_notify_worker_state_change() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM horsies_owe_notice('horsies_worker_state', NEW.worker_id);
    RETURN NULL;
END;
$$;

-- horsies_notify_workflow_status_change: the contract of the comment above its definition in
-- core/baseline/0001_tables.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_notify_workflow_status_change() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'PAUSED', 'EXPIRED') THEN
        PERFORM horsies_owe_notice('workflow_done', NEW.id::text);
    END IF;
    PERFORM horsies_owe_notice('horsies_workflow_status', NEW.id::text);
    RETURN NULL;
END;
$$;

-- horsies_complete_task_fused: the contract of the comment above its definition in
-- core/migrations/1001_lifecycle_record.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_complete_task_fused(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_result text,
    p_wake boolean,
    p_placement_kind text,
    p_slot_wait_us bigint
) RETURNS TABLE(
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
    v_ctx record;
    v_terminal_at timestamptz;
BEGIN
    IF num_nulls(p_task_id, p_worker_id, p_claimed_at, p_wake) <> 0 THEN
        RAISE EXCEPTION 'horsies_complete_task_fused: the task, worker, claim generation and wake are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM horsies_require_attempt_placement('horsies_complete_task_fused', p_placement_kind, p_slot_wait_us);
    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    -- The whole locked row (task): the move takes it as read here.
    SELECT t.id, t.status, t.retry_count, t.started_at, t.claimed_by_worker_id, t.claimed_at,
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.queue_name,
           t.enqueued_at, t.attempt_claims, t.first_claimed_at, t.finalizing_at,
           clock_timestamp() AS db_now, t AS task
    INTO v_ctx
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE;
    IF NOT FOUND OR (
        v_ctx.status = 'RUNNING'
        AND v_ctx.claimed_by_worker_id = p_worker_id
        AND v_ctx.claimed_at = p_claimed_at
    ) IS NOT TRUE THEN
        RETURN QUERY
        SELECT m.task_id, m.ordinality, m.outcome, m.terminal_at, m.terminalization_kind, m.observed_status,
               m.observed_worker_id::text, m.observed_claimed_at, m.guard_kind, m.observed_guard
        FROM horsies_terminalization_miss(
            p_task_id, 'COMPLETE_FUSED', 'OWNER_AND_GENERATION', p_worker_id, p_claimed_at
        ) AS m;
        RETURN;
    END IF;

    INSERT INTO horsies_task_attempts (
        task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message, failed_reason,
        worker_id, worker_hostname, worker_pid, worker_process_name,
        phase_record_version, enqueued_at, claimed_at, attempt_claims, first_claimed_at, placed_at, finalizing_at,
        recorded_by, last_seen_at
    )
    VALUES (
        v_ctx.id, v_ctx.retry_count + 1, 'COMPLETED', FALSE, COALESCE(v_ctx.started_at, v_ctx.db_now),
        v_ctx.db_now, NULL, NULL, NULL,
        v_ctx.claimed_by_worker_id, v_ctx.worker_hostname, v_ctx.worker_pid, v_ctx.worker_process_name,
        -- Phase record version 1, from the locked row and the placement that the worker observed.
        1, v_ctx.enqueued_at, v_ctx.claimed_at, v_ctx.attempt_claims, v_ctx.first_claimed_at,
        CASE WHEN p_placement_kind = 'PLACED' THEN v_ctx.claimed_at + p_slot_wait_us * INTERVAL '1 microsecond' END,
        v_ctx.finalizing_at, 'WORKER', NULL
    )
    ON CONFLICT (task_id, attempt) DO UPDATE SET
        outcome = EXCLUDED.outcome,
        will_retry = EXCLUDED.will_retry,
        started_at = EXCLUDED.started_at,
        finished_at = EXCLUDED.finished_at,
        error_code = EXCLUDED.error_code,
        error_message = EXCLUDED.error_message,
        failed_reason = EXCLUDED.failed_reason,
        worker_id = EXCLUDED.worker_id,
        worker_hostname = EXCLUDED.worker_hostname,
        worker_pid = EXCLUDED.worker_pid,
        worker_process_name = EXCLUDED.worker_process_name,
        phase_record_version = EXCLUDED.phase_record_version,
        enqueued_at = EXCLUDED.enqueued_at,
        claimed_at = EXCLUDED.claimed_at,
        attempt_claims = EXCLUDED.attempt_claims,
        first_claimed_at = EXCLUDED.first_claimed_at,
        placed_at = EXCLUDED.placed_at,
        finalizing_at = EXCLUDED.finalizing_at,
        recorded_by = EXCLUDED.recorded_by,
        last_seen_at = EXCLUDED.last_seen_at;

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_ctx.task, 'COMPLETED', 'COMPLETE_FUSED', v_terminal_at, p_result, NULL, NULL
    );
    IF p_wake THEN
        PERFORM horsies_owe_notice('task_queue_' || v_ctx.queue_name, 'capacity');
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'COMPLETE_FUSED'::text,
        'RUNNING'::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb;
END
$$;

-- horsies_finish_failed_attempt: the contract of the comment above its definition in
-- core/migrations/1018_start_refusal.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_finish_failed_attempt(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_retry_kind text,
    p_expected_retry_count integer,
    p_retry_delay_s double precision,
    p_retry_placement text,
    p_result text,
    p_error_code text,
    p_failed_reason text,
    p_attempt_outcome text,
    p_attempt_message text,
    p_attempt_reason text,
    p_claimed_row_rule text,
    p_wake boolean,
    p_placement_kind text,
    p_slot_wait_us bigint
) RETURNS TABLE(
    task_id uuid,
    ordinality bigint,
    outcome text,
    terminal_at timestamp with time zone,
    terminalization_kind text,
    observed_status text,
    observed_worker_id text,
    observed_claimed_at timestamp with time zone,
    guard_kind text,
    observed_guard jsonb,
    retry_disposition text,
    retry_count integer,
    next_retry_at timestamp with time zone,
    good_until timestamp with time zone,
    is_workflow_task boolean,
    queue_name text,
    task_name text,
    node_has_dependents boolean,
    downstream_subworkflow text
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_ctx record;
    v_retry boolean;
    v_will_retry boolean := FALSE;
    v_retry_disposition text;
    v_next_retry_at timestamptz;
    v_good_until timestamptz;
    v_terminal_at timestamptz;
BEGIN
    IF num_nulls(p_task_id, p_worker_id, p_claimed_at, p_retry_kind, p_claimed_row_rule, p_wake) <> 0 THEN
        RAISE EXCEPTION
            'horsies_finish_failed_attempt: the task, worker, claim generation, retry kind, rule and wake are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_retry_kind
        WHEN 'NONE' THEN
            IF num_nulls(p_expected_retry_count, p_retry_delay_s, p_retry_placement) <> 3 THEN
                RAISE EXCEPTION 'horsies_finish_failed_attempt: no retry takes no retry count, delay or placement'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_retry := FALSE;
        WHEN 'RETRY' THEN
            IF num_nulls(p_expected_retry_count, p_retry_delay_s, p_retry_placement) <> 0 THEN
                RAISE EXCEPTION
                    'horsies_finish_failed_attempt: a retry needs the retry count, the delay and the placement'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            IF NOT (p_retry_delay_s >= 0 AND p_retry_delay_s < 'Infinity'::double precision) THEN
                RAISE EXCEPTION 'horsies_finish_failed_attempt: the retry delay is not a finite, non-negative value'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            IF p_retry_placement NOT IN ('SAME_CLASS', 'ISOLATED') THEN
                RAISE EXCEPTION 'horsies_finish_failed_attempt: unknown retry placement'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_retry := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_finish_failed_attempt: unknown retry kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    IF p_attempt_outcome IS NULL OR p_attempt_outcome NOT IN ('FAILED', 'WORKER_FAILURE') THEN
        RAISE EXCEPTION 'horsies_finish_failed_attempt: the attempt outcome is not a failure'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_claimed_row_rule NOT IN ('REFUSE', 'RELEASE', 'CHARGE') THEN
        RAISE EXCEPTION 'horsies_finish_failed_attempt: unknown claimed-row rule'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_result IS NULL THEN
        RAISE EXCEPTION 'horsies_finish_failed_attempt: a failed attempt needs a result payload'
            USING ERRCODE = 'not_null_violation';
    END IF;
    PERFORM horsies_require_attempt_placement('horsies_finish_failed_attempt', p_placement_kind, p_slot_wait_us);

    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    -- The whole locked row (task): the move takes it as read here.
    SELECT t.id, t.status, t.retry_count, t.started_at, t.claimed_by_worker_id, t.claimed_at,
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.good_until, t.is_workflow_task,
           t.queue_name, t.task_name, t.enqueued_at, t.attempt_claims, t.first_claimed_at, t.finalizing_at,
           clock_timestamp() AS db_now, t AS task
    INTO v_ctx
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE;

    -- A killed child that never started the task: the row goes back to the queue with no attempt.
    IF FOUND
       AND p_claimed_row_rule = 'RELEASE'
       AND v_ctx.status = 'CLAIMED'
       AND v_ctx.claimed_by_worker_id = p_worker_id
       AND v_ctx.claimed_at = p_claimed_at THEN
        UPDATE horsies_tasks t
        SET status = 'PENDING',
            claimed_at = NULL,
            claimed_by_worker_id = NULL,
            claim_expires_at = NULL,
            started_at = NULL,
            worker_pid = NULL,
            worker_hostname = NULL,
            worker_process_name = NULL,
            finalizing_at = NULL,
            finalizing_by_worker_id = NULL,
            updated_at = NOW()
        WHERE t.id = p_task_id;
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'RELEASED'::text, NULL::timestamptz, NULL::text,
            'CLAIMED'::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
            NULL::text, NULL::integer, NULL::timestamptz, NULL::timestamptz,
            NULL::boolean, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
        RETURN;
    END IF;

    -- A CLAIMED row that CHARGE charges needs the identity of a worker process: no start wrote one. At another
    -- retry count the row is not charged, and the fence below answers its miss.
    IF FOUND
       AND p_claimed_row_rule = 'CHARGE'
       AND v_ctx.status = 'CLAIMED'
       AND v_ctx.claimed_by_worker_id = p_worker_id
       AND v_ctx.claimed_at = p_claimed_at
       AND (NOT v_retry OR v_ctx.retry_count = p_expected_retry_count)
       AND num_nulls(v_ctx.worker_hostname, v_ctx.worker_pid, v_ctx.worker_process_name) <> 0 THEN
        RAISE EXCEPTION
            'horsies_finish_failed_attempt: task % is CLAIMED with no worker identity; a CLAIMED row is charged '
            'through horsies_charge_refused_start, which records the identity of the worker that holds the claim',
            p_task_id
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    IF NOT FOUND OR (
        (v_ctx.status = 'RUNNING' OR (p_claimed_row_rule = 'CHARGE' AND v_ctx.status = 'CLAIMED'))
        AND v_ctx.claimed_by_worker_id = p_worker_id
        AND v_ctx.claimed_at = p_claimed_at
        AND (NOT v_retry OR v_ctx.retry_count = p_expected_retry_count)
    ) IS NOT TRUE THEN
        RETURN QUERY
        SELECT m.task_id, m.ordinality, m.outcome, m.terminal_at, m.terminalization_kind, m.observed_status,
               m.observed_worker_id::text, m.observed_claimed_at, m.guard_kind, m.observed_guard,
               NULL::text, NULL::integer, NULL::timestamptz, NULL::timestamptz,
               NULL::boolean, NULL::text, NULL::text, NULL::boolean, NULL::text
        FROM horsies_terminalization_miss(
            p_task_id, 'FAIL_RUNNING', 'OWNER_AND_GENERATION', p_worker_id, p_claimed_at
        ) AS m;
        RETURN;
    END IF;

    IF NOT v_retry THEN
        v_retry_disposition := 'NOT_REQUESTED';
    ELSE
        v_next_retry_at := v_ctx.db_now + make_interval(secs => p_retry_delay_s);
        IF v_ctx.good_until IS NULL OR v_next_retry_at < v_ctx.good_until THEN
            v_will_retry := TRUE;
        ELSE
            v_retry_disposition := 'PAST_DEADLINE';
            v_good_until := v_ctx.good_until;
        END IF;
    END IF;

    INSERT INTO horsies_task_attempts (
        task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message, failed_reason,
        worker_id, worker_hostname, worker_pid, worker_process_name,
        phase_record_version, enqueued_at, claimed_at, attempt_claims, first_claimed_at, placed_at, finalizing_at,
        recorded_by, last_seen_at
    )
    VALUES (
        v_ctx.id, v_ctx.retry_count + 1, p_attempt_outcome, v_will_retry, COALESCE(v_ctx.started_at, v_ctx.db_now),
        v_ctx.db_now, p_error_code, p_attempt_message, p_attempt_reason,
        v_ctx.claimed_by_worker_id, v_ctx.worker_hostname, v_ctx.worker_pid, v_ctx.worker_process_name,
        -- Phase record version 1, from the locked row and the placement that the worker observed.
        1, v_ctx.enqueued_at, v_ctx.claimed_at, v_ctx.attempt_claims, v_ctx.first_claimed_at,
        CASE WHEN p_placement_kind = 'PLACED' THEN v_ctx.claimed_at + p_slot_wait_us * INTERVAL '1 microsecond' END,
        v_ctx.finalizing_at, 'WORKER', NULL
    )
    ON CONFLICT (task_id, attempt) DO UPDATE SET
        outcome = EXCLUDED.outcome,
        will_retry = EXCLUDED.will_retry,
        started_at = EXCLUDED.started_at,
        finished_at = EXCLUDED.finished_at,
        error_code = EXCLUDED.error_code,
        error_message = EXCLUDED.error_message,
        failed_reason = EXCLUDED.failed_reason,
        worker_id = EXCLUDED.worker_id,
        worker_hostname = EXCLUDED.worker_hostname,
        worker_pid = EXCLUDED.worker_pid,
        worker_process_name = EXCLUDED.worker_process_name,
        phase_record_version = EXCLUDED.phase_record_version,
        enqueued_at = EXCLUDED.enqueued_at,
        claimed_at = EXCLUDED.claimed_at,
        attempt_claims = EXCLUDED.attempt_claims,
        first_claimed_at = EXCLUDED.first_claimed_at,
        placed_at = EXCLUDED.placed_at,
        finalizing_at = EXCLUDED.finalizing_at,
        recorded_by = EXCLUDED.recorded_by,
        last_seen_at = EXCLUDED.last_seen_at;

    IF v_will_retry THEN
        UPDATE horsies_tasks t
        SET status = 'PENDING',
            execution = CASE WHEN p_retry_placement = 'ISOLATED' THEN 'ISOLATED' ELSE t.execution END,
            retry_count = v_ctx.retry_count + 1,
            next_retry_at = v_next_retry_at,
            enqueued_at = v_next_retry_at,
            claimed_at = NULL,
            claimed_by_worker_id = NULL,
            claim_expires_at = NULL,
            started_at = NULL,
            worker_pid = NULL,
            worker_hostname = NULL,
            worker_process_name = NULL,
            finalizing_at = NULL,
            finalizing_by_worker_id = NULL,
            attempt_claims = 0,
            first_claimed_at = NULL,
            updated_at = NOW()
        WHERE t.id = p_task_id;
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'RETRY_SCHEDULED'::text, NULL::timestamptz, NULL::text,
            v_ctx.status::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
            NULL::text, v_ctx.retry_count + 1, v_next_retry_at, NULL::timestamptz,
            NULL::boolean, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
        RETURN;
    END IF;

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_ctx.task, 'FAILED', 'FAIL_RUNNING', v_terminal_at, p_result, p_error_code, p_failed_reason
    );
    IF NOT v_ctx.is_workflow_task AND p_wake THEN
        PERFORM horsies_owe_notice('task_queue_' || v_ctx.queue_name, 'capacity');
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'FAIL_RUNNING'::text,
        v_ctx.status::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
        v_retry_disposition, NULL::integer, v_next_retry_at, v_good_until,
        v_ctx.is_workflow_task, v_ctx.queue_name::text, v_ctx.task_name::text,
        CASE WHEN v_ctx.is_workflow_task THEN horsies_node_has_dependents(p_task_id) END,
        CASE WHEN v_ctx.is_workflow_task THEN horsies_node_downstream_subworkflow(p_task_id) END;
END
$$;

-- horsies_release_claims: the contract of the comment above its definition in
-- core/baseline/0004_lifecycle_functions.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_release_claims(
    p_task_ids uuid[],
    p_claimed_ats timestamp with time zone[],
    p_worker_id text,
    p_placement text
) RETURNS TABLE(ordinality bigint, task_id uuid, outcome text)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_released uuid[];
    v_queues text[];
    v_queue text;
BEGIN
    IF num_nulls(p_task_ids, p_claimed_ats, p_worker_id, p_placement) <> 0 THEN
        RAISE EXCEPTION 'horsies_release_claims: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_placement NOT IN ('SAME_CLASS', 'ISOLATED') THEN
        RAISE EXCEPTION 'horsies_release_claims: unknown placement'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_claimed_ats) <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'horsies_release_claims: array lengths differ'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_task_ids) > 1000 THEN
        RAISE EXCEPTION 'horsies_release_claims: at most 1000 rows per call'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- count(DISTINCT) skips NULL, so a NULL id fails this check too.
    IF cardinality(p_task_ids) <> (SELECT count(DISTINCT u.id) FROM unnest(p_task_ids) AS u(id))
       OR array_position(p_claimed_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_release_claims: task ids must be distinct, and no element may be NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    WITH target AS MATERIALIZED (
        SELECT t.id,
               (
                   t.status = 'CLAIMED'
                   AND t.claimed_by_worker_id = p_worker_id
                   AND t.claimed_at = r.claimed_at
               ) IS TRUE AS held
        FROM unnest(p_task_ids, p_claimed_ats) AS r(id, claimed_at)
        JOIN horsies_tasks t ON t.id = r.id
        ORDER BY t.id
        FOR NO KEY UPDATE OF t
    ),
    released AS (
        UPDATE horsies_tasks t
        SET status = 'PENDING',
            execution = CASE WHEN p_placement = 'ISOLATED' THEN 'ISOLATED' ELSE t.execution END,
            claimed_at = NULL,
            claimed_by_worker_id = NULL,
            claim_expires_at = NULL,
            started_at = NULL,
            worker_pid = NULL,
            worker_hostname = NULL,
            worker_process_name = NULL,
            finalizing_at = NULL,
            finalizing_by_worker_id = NULL,
            updated_at = NOW()
        FROM target g
        WHERE t.id = g.id
          AND g.held
        RETURNING t.id, t.queue_name::text AS queue_name
    )
    SELECT COALESCE(array_agg(x.id), ARRAY[]::uuid[]),
           COALESCE(array_agg(DISTINCT x.queue_name), ARRAY[]::text[])
    INTO v_released, v_queues
    FROM released x;

    IF p_placement = 'ISOLATED' THEN
        FOREACH v_queue IN ARRAY v_queues LOOP
            PERFORM horsies_owe_notice('task_queue_' || v_queue, 'class');
        END LOOP;
    END IF;

    RETURN QUERY
    SELECT u.position, u.id,
           CASE WHEN u.id = ANY (v_released) THEN 'RELEASED' ELSE 'NOT_HELD' END::text
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
END
$$;

-- horsies_workflow_node_apply: the contract of the comment above its definition in
-- core/migrations/1027_commit_waits_for_replication.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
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
        PERFORM horsies_owe_notice('task_queue_' || v_node.queue_name, 'capacity');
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

-- horsies_move_task_to_history: the contract of the comment above its definition in
-- core/migrations/1001_lifecycle_record.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_move_task_to_history(p_task horsies_tasks, p_terminal_status text, p_terminalization_kind text, p_terminal_at timestamp with time zone, p_result text, p_error_code text, p_failed_reason text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_requires_deferred_phase2 boolean;
    v_workflow_id uuid;
    v_workflow_node_row_id uuid;
    v_rerun_disposition varchar(32);
    v_rerun_version smallint;
    v_rerun_digest bytea;
    v_rerun_inline bytea;
    v_rerun_envelope bytea;
    v_attempt_snapshot bytea;
    v_result_payload bytea;
    v_result_digest bytea;
    v_history_rows bigint;
    v_deleted_rows bigint;
BEGIN
    CASE p_terminalization_kind
        WHEN 'COMPLETE_LOCKED' THEN
            IF p_terminal_status <> 'COMPLETED' THEN
                RAISE EXCEPTION 'completion-locked projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'COMPLETE_FUSED' THEN
            IF p_terminal_status <> 'COMPLETED' THEN
                RAISE EXCEPTION 'completion-fused projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'FAIL_RUNNING' THEN
            IF p_terminal_status <> 'FAILED' THEN
                RAISE EXCEPTION 'running-failure projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'FAIL_STALE' THEN
            IF p_terminal_status <> 'FAILED' THEN
                RAISE EXCEPTION 'stale-failure projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'EXPIRE_CLAIMED' THEN
            IF p_terminal_status <> 'EXPIRED' THEN
                RAISE EXCEPTION 'claimed-expiry projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'CANCEL_ADMIN' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'administrative-cancel projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'CANCEL_ORPHAN' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'orphan-cancel projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_CLAIM' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'pause-abandon projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'pause-abandon-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_WORKFLOW' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'paused-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_CLAIM' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_WORKFLOW' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'cancelled-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        ELSE
            RAISE EXCEPTION 'terminalization kind % has no single-row move', p_terminalization_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    IF p_task.id IS NULL THEN
        RAISE EXCEPTION 'the move needs the live row that the caller locked; got a NULL row';
    END IF;
    IF p_task.status NOT IN ('PENDING', 'CLAIMED', 'RUNNING') THEN
        RAISE EXCEPTION 'live task % has non-live status %', p_task.id, p_task.status;
    END IF;
    IF p_terminal_at IS NULL THEN
        RAISE EXCEPTION 'terminal timestamp is required to move task %', p_task.id;
    END IF;
    -- The leaf lock of the row's leaf, shared, before the first read of history: see "Retention" above.
    PERFORM pg_advisory_xact_lock_shared(horsies_task_history_leaf_lock_key(p_task.retention_class_key, p_terminal_at));
    IF horsies_task_history_duplicate_staged(p_task.id) THEN
        RAISE EXCEPTION 'task identity % exists in multiple locations', p_task.id
            USING ERRCODE = 'data_corrupted';
    END IF;

    -- The node link: one probe of the unique task_id index. A second link cannot be stored.
    IF p_task.is_workflow_task THEN
        IF p_terminalization_kind IN ('COMPLETE_FUSED', 'CANCEL_ADMIN') THEN
            RAISE EXCEPTION 'operation % cannot terminalize workflow task %', p_terminalization_kind, p_task.id
                USING ERRCODE = 'invalid_parameter_value';
        END IF;
        IF v_requires_deferred_phase2 THEN
            -- A deferred kind needs the node row: STRICT raises no_data_found when it is gone.
            SELECT n.id, n.workflow_id
            INTO STRICT v_workflow_node_row_id, v_workflow_id
            FROM horsies_workflow_tasks AS n
            WHERE n.task_id = p_task.id
            FOR UPDATE;
            IF p_result IS NULL THEN
                RAISE EXCEPTION 'deferred workflow terminalization of task % requires a result payload', p_task.id
                    USING ERRCODE = 'not_null_violation';
            END IF;
        ELSE
            -- An orphan kind is defined by a missing node row, so zero rows is a valid answer.
            SELECT n.id, n.workflow_id
            INTO v_workflow_node_row_id, v_workflow_id
            FROM horsies_workflow_tasks AS n
            WHERE n.task_id = p_task.id
            FOR UPDATE;
        END IF;
    END IF;

    IF p_task.is_workflow_task OR p_terminal_status = 'COMPLETED' THEN
        v_rerun_disposition := 'NEVER_ELIGIBLE';
    ELSIF NOT p_task.retain_rerun_input THEN
        v_rerun_disposition := 'DECLINED_BY_POLICY';
    ELSE
        v_rerun_envelope := horsies_encode_rerun_input(p_task.input, p_task.task_options);
        IF octet_length(v_rerun_envelope) > 65536 THEN
            v_rerun_disposition := 'OVER_BOUND';
        ELSE
            v_rerun_disposition := 'INLINE';
            v_rerun_version := 1;
            v_rerun_digest := sha256(v_rerun_envelope);
            v_rerun_inline := v_rerun_envelope;
        END IF;
    END IF;

    v_attempt_snapshot := horsies_encode_attempt_archive(p_task);

    -- An administrative cancel stores no result. One digest serves the history row and the deferred record.
    IF p_terminalization_kind = 'CANCEL_ADMIN' OR p_result IS NULL THEN
        v_result_payload := NULL;
        v_result_digest := NULL;
    ELSE
        v_result_payload := convert_to(p_result, 'UTF8');
        v_result_digest := sha256(v_result_payload);
    END IF;

    -- The leaf that takes the row exists: else 55H01, which names the class and the missing range.
    PERFORM horsies_require_history_leaf(p_task.retention_class_key, p_terminal_at);
    INSERT INTO horsies_task_history (
        task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
        status, terminalization_kind, terminal_at, retention_class_key,
        sent_at, enqueued_at, claimed_at, started_at, created_at, good_until,
        result_envelope_version, result_payload, result_digest, error_code, final_failed_reason,
        retry_count, max_retries, last_claimed_worker_id, last_worker_hostname, last_worker_pid,
        last_worker_process_name, rerun_of_task_id, rerun_root_task_id, workflow_id, is_workflow_task,
        history_schema_version, attempt_archive_version, attempt_snapshot, attempt_snapshot_digest,
        rerun_input_disposition, rerun_input_version, rerun_input_digest, rerun_input_inline, trace_id
    ) VALUES (
        p_task.id, p_task.task_name, p_task.queue_name, p_task.priority, p_task.command_fingerprint_version,
        p_task.command_fingerprint,
        p_terminal_status, p_terminalization_kind, p_terminal_at, p_task.retention_class_key,
        p_task.sent_at, p_task.enqueued_at, p_task.claimed_at, p_task.started_at, p_task.created_at,
        p_task.good_until,
        1, v_result_payload, v_result_digest, p_error_code, p_failed_reason,
        p_task.retry_count, p_task.max_retries, p_task.claimed_by_worker_id, p_task.worker_hostname,
        p_task.worker_pid, p_task.worker_process_name, p_task.rerun_of_task_id, p_task.rerun_root_task_id,
        v_workflow_id, p_task.is_workflow_task,
        1, 2, v_attempt_snapshot, sha256(v_attempt_snapshot),
        v_rerun_disposition, v_rerun_version, v_rerun_digest, v_rerun_inline, p_task.trace_id
    );
    GET DIAGNOSTICS v_history_rows = ROW_COUNT;
    IF v_history_rows <> 1 THEN
        RAISE EXCEPTION 'history insert of task % affected % rows', p_task.id, v_history_rows;
    END IF;

    -- A producer clock more than 5 s fast places the id's birth after its terminal time; the guard then finds
    -- the id through this table, because the birth-pruned leaf probes skip the leaf that holds it.
    IF horsies_uuid7_birth(p_task.id) - interval '5 seconds' > p_terminal_at THEN
        INSERT INTO horsies_task_history_clock_exceptions (task_id, retention_class_key, terminal_at)
        VALUES (p_task.id, p_task.retention_class_key, p_terminal_at)
        ON CONFLICT (task_id) DO NOTHING;
    END IF;

    IF v_requires_deferred_phase2 AND p_task.is_workflow_task THEN
        INSERT INTO horsies_workflow_phase2_pending (
            task_id, workflow_id, workflow_node_row_id, terminalization_kind,
            recovery_source, history_class, history_anchor, history_schema_version, result_digest,
            quarantine_task_id, created_at, attempt_count, last_attempt_at, last_failure_class
        ) VALUES (
            p_task.id, v_workflow_id, v_workflow_node_row_id, p_terminalization_kind,
            'HISTORY', p_task.retention_class_key, p_terminal_at, 1, v_result_digest,
            NULL, statement_timestamp(), 0, NULL, NULL
        );
    END IF;

    -- The node probe above found the node that links the task: its TASK_MOVED event, with the locator of the
    -- history row (class, terminal time, task id).
    IF v_workflow_node_row_id IS NOT NULL THEN
        INSERT INTO horsies_workflow_events (
            workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
            terminalization_kind
        ) VALUES (
            v_workflow_id, nextval('horsies_workflow_event_id'), 'TASK_MOVED', p_terminal_at, v_workflow_node_row_id,
            p_task.id, p_task.retention_class_key, p_terminalization_kind
        );
    END IF;

    IF p_task.idempotency_key_digest IS NOT NULL THEN
        -- Explicit discard: a keyed live row owns the LIVE reservation that its enqueue transaction wrote, and only
        -- this move ends it, so the update always applies; the boolean adds no information here.
        PERFORM horsies_key_reservation_terminalize(p_task.idempotency_key_digest, p_task.id, p_terminal_at);
    END IF;

    DELETE FROM horsies_task_attempts AS a WHERE a.task_id = p_task.id;
    -- The row comparison makes a caller that passed a row it did not lock fail closed.
    DELETE FROM horsies_tasks AS t WHERE t.id = p_task.id AND t IS NOT DISTINCT FROM p_task;
    GET DIAGNOSTICS v_deleted_rows = ROW_COUNT;
    IF v_deleted_rows <> 1 THEN
        RAISE EXCEPTION 'live task % is gone or differs from the row the caller locked', p_task.id;
    END IF;
    PERFORM horsies_owe_notice('task_done', p_task.id::text);
    PERFORM horsies_owe_notice('horsies_task_status', p_task.id::text);
END
$$;

-- horsies_move_tasks_to_history: the contract of the comment above its definition in
-- core/migrations/1001_lifecycle_record.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
CREATE OR REPLACE FUNCTION horsies_move_tasks_to_history(p_task_ids uuid[], p_terminal_status text, p_terminalization_kind text, p_terminal_at timestamp with time zone, p_result text, p_error_code text, p_failed_reason text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_requires_deferred_phase2 boolean;
    v_result_payload bytea;
    v_result_digest bytea;
    v_moved bigint;
    v_deleted bigint;
BEGIN
    CASE p_terminalization_kind
        WHEN 'EXPIRE_PENDING' THEN
            IF p_terminal_status <> 'EXPIRED' THEN
                RAISE EXCEPTION 'pending-expiry projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'PAUSE_ABANDON_WORKFLOW' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'paused-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'pause-abandon-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_WORKFLOW' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'cancelled-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'CANCEL_ORPHAN_SWEEP' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'orphan-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        ELSE
            RAISE EXCEPTION 'terminalization kind % has no batch move', p_terminalization_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    IF p_task_ids IS NULL THEN
        RAISE EXCEPTION 'the batch move needs an id array; got NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_task_ids) = 0 THEN
        RETURN;
    END IF;
    IF (SELECT count(DISTINCT u.id) FROM unnest(p_task_ids) AS u(id)) <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'the batch move lists a task id more than once'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_terminal_at IS NULL THEN
        RAISE EXCEPTION 'terminal timestamp is required for a batch move';
    END IF;

    -- The shared leaf lock of each class in the batch, in key order, before the first read of history (as the single
    -- move).
    PERFORM pg_advisory_xact_lock_shared(k.key)
    FROM (
        SELECT DISTINCT horsies_task_history_leaf_lock_key(t.retention_class_key, p_terminal_at) AS key
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids)
    ) AS k
    ORDER BY k.key;

    IF v_requires_deferred_phase2 THEN
        IF p_result IS NULL AND EXISTS (
            SELECT 1 FROM horsies_tasks AS t WHERE t.id = ANY(p_task_ids) AND t.is_workflow_task
        ) THEN
            RAISE EXCEPTION 'deferred workflow terminalization requires a result payload'
                USING ERRCODE = 'not_null_violation';
        END IF;
        IF EXISTS (
            SELECT 1
            FROM horsies_tasks AS t
            WHERE t.id = ANY(p_task_ids)
              AND t.is_workflow_task
              AND NOT EXISTS (SELECT 1 FROM horsies_workflow_tasks AS n WHERE n.task_id = t.id)
        ) THEN
            RAISE EXCEPTION 'workflow-backing task lacks exactly one node row'
                USING ERRCODE = 'foreign_key_violation';
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM unnest(p_task_ids) AS u(id) WHERE horsies_task_history_duplicate_staged(u.id)) THEN
        RAISE EXCEPTION 'task identity exists in multiple locations'
            USING ERRCODE = 'data_corrupted';
    END IF;

    -- One payload for the whole batch: hash it once for the history rows and the deferred records.
    IF p_result IS NULL THEN
        v_result_payload := NULL;
        v_result_digest := NULL;
    ELSE
        v_result_payload := convert_to(p_result, 'UTF8');
        v_result_digest := sha256(v_result_payload);
    END IF;

    -- The leaf of each class in the batch exists: else 55H01, which names a class that has none and its range.
    PERFORM horsies_require_history_leaf(c.class_key, p_terminal_at)
    FROM (
        SELECT DISTINCT t.retention_class_key::text AS class_key
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids)
    ) AS c
    ORDER BY c.class_key;

    WITH attempt_data AS MATERIALIZED (
        SELECT t.id, horsies_encode_attempt_archive(t) AS snapshot
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids)
    )
    INSERT INTO horsies_task_history (
        task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
        status, terminalization_kind, terminal_at, retention_class_key,
        sent_at, enqueued_at, claimed_at, started_at, created_at, good_until,
        result_envelope_version, result_payload, result_digest, error_code, final_failed_reason,
        retry_count, max_retries, last_claimed_worker_id, last_worker_hostname, last_worker_pid,
        last_worker_process_name, rerun_of_task_id, rerun_root_task_id, workflow_id, is_workflow_task,
        history_schema_version, attempt_archive_version, attempt_snapshot, attempt_snapshot_digest,
        rerun_input_disposition, rerun_input_version, rerun_input_digest, rerun_input_inline, trace_id
    )
    SELECT
        t.id, t.task_name, t.queue_name, t.priority, t.command_fingerprint_version, t.command_fingerprint,
        p_terminal_status, p_terminalization_kind, p_terminal_at, t.retention_class_key,
        t.sent_at, t.enqueued_at, t.claimed_at, t.started_at, t.created_at, t.good_until,
        1, v_result_payload, v_result_digest, p_error_code, p_failed_reason,
        t.retry_count, t.max_retries, t.claimed_by_worker_id, t.worker_hostname, t.worker_pid,
        t.worker_process_name, t.rerun_of_task_id, t.rerun_root_task_id,
        CASE WHEN t.is_workflow_task THEN n.workflow_id END, t.is_workflow_task,
        1, 2, attempt_data.snapshot, sha256(attempt_data.snapshot),
        d.disposition,
        CASE WHEN d.disposition = 'INLINE' THEN 1::smallint END,
        CASE WHEN d.disposition = 'INLINE' THEN sha256(e.envelope) END,
        CASE WHEN d.disposition = 'INLINE' THEN e.envelope END,
        t.trace_id
    FROM horsies_tasks AS t
    JOIN attempt_data ON attempt_data.id = t.id
    LEFT JOIN horsies_workflow_tasks AS n ON n.task_id = t.id
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN t.is_workflow_task OR p_terminal_status = 'COMPLETED' THEN NULL::bytea
            WHEN NOT t.retain_rerun_input THEN NULL::bytea
            ELSE horsies_encode_rerun_input(t.input, t.task_options)
        END AS envelope
    ) AS e
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN t.is_workflow_task OR p_terminal_status = 'COMPLETED' THEN 'NEVER_ELIGIBLE'
            WHEN NOT t.retain_rerun_input THEN 'DECLINED_BY_POLICY'
            WHEN octet_length(e.envelope) > 65536 THEN 'OVER_BOUND'
            ELSE 'INLINE'
        END AS disposition
    ) AS d
    WHERE t.id = ANY(p_task_ids);
    GET DIAGNOSTICS v_moved = ROW_COUNT;
    IF v_moved <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'batch history insert moved % of % rows: a listed id is not a live row',
            v_moved, cardinality(p_task_ids);
    END IF;

    INSERT INTO horsies_task_history_clock_exceptions (task_id, retention_class_key, terminal_at)
    SELECT t.id, t.retention_class_key, p_terminal_at
    FROM horsies_tasks AS t
    WHERE t.id = ANY(p_task_ids)
      AND horsies_uuid7_birth(t.id) - interval '5 seconds' > p_terminal_at
    ON CONFLICT (task_id) DO NOTHING;

    IF v_requires_deferred_phase2 THEN
        INSERT INTO horsies_workflow_phase2_pending (
            task_id, workflow_id, workflow_node_row_id, terminalization_kind,
            recovery_source, history_class, history_anchor, history_schema_version, result_digest,
            quarantine_task_id, created_at, attempt_count, last_attempt_at, last_failure_class
        )
        SELECT
            t.id, n.workflow_id, n.id, p_terminalization_kind,
            'HISTORY', t.retention_class_key, p_terminal_at, 1, v_result_digest,
            NULL, statement_timestamp(), 0, NULL, NULL
        FROM horsies_tasks AS t
        JOIN horsies_workflow_tasks AS n ON n.task_id = t.id
        WHERE t.id = ANY(p_task_ids) AND t.is_workflow_task;
    END IF;

    -- The TASK_MOVED event of each moved task that a node links, with the locator of its history row.
    INSERT INTO horsies_workflow_events (
        workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT n.workflow_id, nextval('horsies_workflow_event_id'), 'TASK_MOVED', p_terminal_at, n.id, t.id,
           t.retention_class_key, p_terminalization_kind
    FROM horsies_tasks AS t
    JOIN horsies_workflow_tasks AS n ON n.task_id = t.id
    WHERE t.id = ANY(p_task_ids) AND t.is_workflow_task
    ORDER BY t.id;

    -- Explicit discard: every keyed row owns a LIVE reservation that only its move ends (see the single move).
    PERFORM horsies_key_reservation_terminalize_batch(
        keyed.digests, keyed.ids, p_terminal_at
    )
    FROM (
        SELECT COALESCE(array_agg(t.idempotency_key_digest ORDER BY t.id), '{}') AS digests,
               COALESCE(array_agg(t.id ORDER BY t.id), '{}') AS ids
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids) AND t.idempotency_key_digest IS NOT NULL
    ) AS keyed;

    DELETE FROM horsies_task_attempts AS a WHERE a.task_id = ANY(p_task_ids);
    DELETE FROM horsies_tasks AS t WHERE t.id = ANY(p_task_ids);
    GET DIAGNOSTICS v_deleted = ROW_COUNT;
    IF v_deleted <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'batch live delete removed % of % rows', v_deleted, cardinality(p_task_ids);
    END IF;

    PERFORM horsies_owe_notice('task_done', u.id::text)
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
    PERFORM horsies_owe_notice('horsies_task_status', u.id::text)
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
END
$$;

-- horsies_cancel_task: the contract of the comment above its definition in
-- core/migrations/1027_commit_waits_for_replication.sql,
-- and: each notice that the comment names is owed with horsies_owe_notice in the same transaction, in place of
-- pg_notify. A drain sends it after the commit (horsies_send_owed_notices).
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
        PERFORM horsies_owe_notice(
            'horsies_task_cancel',
            p_task_id::text || ' ' || floor(extract(epoch FROM v_row.claimed_at) * 1000000)::bigint::text
        );
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'CANCEL_ADMIN'::text,
        v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
END
$$;
