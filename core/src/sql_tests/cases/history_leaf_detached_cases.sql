-- Cases for core/migrations/1023_history_leaf_detached.sql, one session.
--
-- Run on a database that holds the migration chain, in one transaction that the caller rolls back. Each case prints
-- "ok: <case>"; a failed case raises and stops the script.
--
-- A move to history whose leaf is detached from its class partition is refused with 55H01 (retryable) before its
-- insert, by the single move and by the batch move, and the live rows stay. A plain DETACH PARTITION runs in this
-- transaction; a pending detach (DETACH ... CONCURRENTLY) cannot run in a transaction block, so the Rust test
-- core::history::partitions::tests::the_leaf_check_refuses_a_leaf_whose_detach_is_pending_with_55h01 covers it.

SET TimeZone = 'UTC';
SET client_min_messages = notice;

-- The published history readers, as stand-ins that probe the history parent.
CREATE FUNCTION horsies_task_provenance_staged(p_task_id uuid)
RETURNS TABLE (
    task_id uuid, status text, terminal_at timestamptz, terminalization_kind text, is_workflow_task boolean,
    command_fingerprint_version smallint, command_fingerprint bytea, sent_at timestamptz
)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN QUERY SELECT h.task_id, h.status::text, h.terminal_at, h.terminalization_kind::text, h.is_workflow_task,
        h.command_fingerprint_version, h.command_fingerprint, h.sent_at
    FROM horsies_task_history AS h WHERE h.task_id = p_task_id LIMIT 1;
END
$$;

CREATE FUNCTION horsies_task_history_duplicate_staged(p_task_id uuid)
RETURNS boolean LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN EXISTS (SELECT 1 FROM horsies_task_provenance_staged(p_task_id))
        OR EXISTS (SELECT 1 FROM horsies_task_history_clock_exceptions AS e WHERE e.task_id = p_task_id);
END
$$;

-- Assertions.

CREATE FUNCTION fixture_check(p_case text, p_ok boolean) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF p_ok IS NOT TRUE THEN
        RAISE EXCEPTION 'case failed: %', p_case;
    END IF;
    RAISE NOTICE 'ok: %', p_case;
END
$$;

-- The SQLSTATE, the message and the DETAIL of a refused statement, or 'succeeded'. The statement runs in a
-- subtransaction, so a refused one leaves nothing behind.
CREATE FUNCTION fixture_refusal_text(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_state text;
    v_message text;
    v_detail text;
BEGIN
    BEGIN
        EXECUTE p_sql;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_state = RETURNED_SQLSTATE, v_message = MESSAGE_TEXT,
            v_detail = PG_EXCEPTION_DETAIL;
        RETURN v_state || ' ' || v_message || ' / ' || v_detail;
    END;
    RETURN 'succeeded';
END
$$;

-- Fixtures.

-- A UUIDv7 whose embedded birth is p_at (millisecond precision).
CREATE FUNCTION fixture_uuid7(p_at timestamptz) RETURNS uuid LANGUAGE sql VOLATILE AS $$
    SELECT encode(
        set_byte(
            overlay(
                uuid_send(gen_random_uuid())
                PLACING substring(int8send(floor(extract(epoch FROM p_at) * 1000)::bigint) FROM 3 FOR 6)
                FROM 1 FOR 6
            ),
            6, 112 | (get_byte(uuid_send(gen_random_uuid()), 6) & 15)
        ),
        'hex'
    )::uuid
$$;

CREATE FUNCTION fixture_task(p_id uuid, p_status text, p_class text) RETURNS void LANGUAGE sql AS $$
    INSERT INTO horsies_tasks (
        id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
        created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status, enqueued_at,
        claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at, finalizing_by_worker_id,
        worker_pid, worker_hostname, worker_process_name, retry_count, max_retries, next_retry_at, good_until,
        is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
    ) VALUES (
        p_id, 'fixture.task', 'default', 50, '{"a":1}', NULL, 'ISOLATED', p_class, now(),
        now(), 1::smallint, sha256(convert_to(p_id::text, 'UTF8')), NULL, p_status, now(),
        CASE WHEN p_status = 'PENDING' THEN NULL ELSE now() - interval '2 seconds' END,
        CASE WHEN p_status = 'PENDING' THEN NULL ELSE 'w1' END,
        NULL,
        CASE WHEN p_status = 'RUNNING' THEN now() - interval '1 second' END,
        NULL, NULL,
        CASE WHEN p_status = 'RUNNING' THEN 7 END,
        CASE WHEN p_status = 'RUNNING' THEN 'host' END,
        CASE WHEN p_status = 'RUNNING' THEN 'proc' END,
        0, 3, NULL, now() + interval '1 hour',
        FALSE, now(), TRUE, NULL, NULL
    )
$$;

-- The caller side of a single move: the task advisory lock, the live row FOR UPDATE, then the move.
CREATE FUNCTION fixture_move(p_id uuid) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    v_task horsies_tasks;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_id::text, 731));
    SELECT * INTO STRICT v_task FROM horsies_tasks WHERE id = p_id FOR UPDATE;
    PERFORM horsies_move_task_to_history(v_task, 'FAILED', 'FAIL_RUNNING', now(), '{}', 'E', 'r');
END
$$;

-- The period class standard_9d with its class partition, and its daily leaf of the current UTC day with its two
-- indexes and its catalog row.
INSERT INTO horsies_retention_classes (class_key, class_kind, retention_days, heartbeat_horizon_hours, created_at)
VALUES ('standard_9d', 'PERIOD', 9, NULL, now());
CREATE TABLE horsies_task_history_standard_9d PARTITION OF horsies_task_history FOR VALUES IN ('standard_9d')
    PARTITION BY RANGE (terminal_at);
CREATE TEMP TABLE leaf AS
    SELECT horsies_history_leaf_name('standard_9d', date_trunc('day', now(), 'UTC')) AS name,
        date_trunc('day', now(), 'UTC') AS lower_anchor;
DO $$
DECLARE
    v_leaf text := (SELECT name FROM leaf);
    v_lower timestamptz := (SELECT lower_anchor FROM leaf);
BEGIN
    EXECUTE format(
        'CREATE TABLE %I PARTITION OF horsies_task_history_standard_9d FOR VALUES FROM (%L) TO (%L)',
        v_leaf, v_lower, v_lower + interval '1 day'
    );
    EXECUTE format('CREATE INDEX %I ON %I USING btree (task_id)', v_leaf || '_task_idx', v_leaf);
    EXECUTE format('CREATE INDEX %I ON %I USING btree (enqueued_at)', v_leaf || '_enqueued_idx', v_leaf);
    INSERT INTO horsies_task_history_leaf_catalog (
        leaf_name, class_key, lower_bound_kind, lower_anchor, upper_anchor, index_schema_version, created_at,
        detached_at, dropped_at
    ) VALUES (v_leaf, 'standard_9d', 'AT', v_lower, v_lower + interval '1 day', 1, now(), NULL, NULL);
END
$$;

CREATE TEMP TABLE ids (name text PRIMARY KEY, id uuid NOT NULL);
INSERT INTO ids VALUES
    ('single', fixture_uuid7(now() - interval '1 minute')),
    ('batch', fixture_uuid7(now() - interval '1 minute'));
SELECT fixture_task((SELECT id FROM ids WHERE name = 'single'), 'RUNNING', 'standard_9d');
SELECT fixture_task((SELECT id FROM ids WHERE name = 'batch'), 'PENDING', 'standard_9d');

------------------------------------------------------------------------------------------------------------------------
-- An attached leaf takes the row
------------------------------------------------------------------------------------------------------------------------

SELECT fixture_check(
    'leaf check: an attached leaf of the day passes',
    fixture_refusal_text($q$SELECT horsies_require_history_leaf('standard_9d', now())$q$) = 'succeeded'
);

------------------------------------------------------------------------------------------------------------------------
-- A detached leaf: 55H01 before the insert
------------------------------------------------------------------------------------------------------------------------

DO $$
BEGIN
    EXECUTE format('ALTER TABLE horsies_task_history_standard_9d DETACH PARTITION %I', (SELECT name FROM leaf));
END
$$;

SELECT fixture_check(
    'single move: a detached leaf is refused with 55H01 (retryable), which names the class, the day and the leaf',
    fixture_refusal_text(format($q$SELECT fixture_move(%L)$q$, (SELECT id FROM ids WHERE name = 'single')))
    = format(
        '55H01 no task-history leaf of class standard_9d covers [%s, %s) / '
        'the leaf %s is not attached to horsies_task_history_standard_9d: it was detached',
        to_char((SELECT lower_anchor FROM leaf) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
        to_char(((SELECT lower_anchor FROM leaf) + interval '1 day') AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
        (SELECT name FROM leaf)
    )
);
SELECT fixture_check(
    'batch move: a detached leaf is refused with 55H01 (retryable)',
    fixture_refusal_text(format(
        $q$SELECT horsies_move_tasks_to_history(ARRAY[%L]::uuid[], 'EXPIRED', 'EXPIRE_PENDING', now(), '{}', 'E', NULL)$q$,
        (SELECT id FROM ids WHERE name = 'batch'))) LIKE '55H01 no task-history leaf of class standard_9d covers [%'
);
SELECT fixture_check(
    'refused moves leave both live rows in place and write no history row',
    (SELECT count(*) = 2 FROM horsies_tasks WHERE id IN (SELECT id FROM ids))
    AND NOT EXISTS (SELECT 1 FROM horsies_task_history WHERE task_id IN (SELECT id FROM ids))
);

------------------------------------------------------------------------------------------------------------------------
-- The leaf attached again: the check passes again
------------------------------------------------------------------------------------------------------------------------

DO $$
DECLARE
    v_lower timestamptz := (SELECT lower_anchor FROM leaf);
BEGIN
    EXECUTE format(
        'ALTER TABLE horsies_task_history_standard_9d ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)',
        (SELECT name FROM leaf), v_lower, v_lower + interval '1 day'
    );
END
$$;

SELECT fixture_check(
    'leaf check: the leaf attached again passes',
    fixture_refusal_text($q$SELECT horsies_require_history_leaf('standard_9d', now())$q$) = 'succeeded'
);
