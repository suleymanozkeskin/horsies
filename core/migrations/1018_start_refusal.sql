-- horsies schema migration 1018: a start refused for good charges an attempt; an unstarted release waits before the
-- next claim.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1018 is refused by the checksum.
--
-- A child whose start statement fails with a cause that no resend clears (a refusal of the server, or an answer that
-- does not decode) runs no task code and reports the stop START_REFUSED. Before this migration the worker released
-- such a row with no attempt charged (the crash path, claimed-row rule RELEASE), and the next claim took it again at
-- once: a refusal that holds gave a loop with no bound.
--
-- Changes:
-- - horsies_finish_failed_attempt: the claimed-row rule CHARGE. A row CLAIMED by the caller at its claim generation is
--   charged as a RUNNING row is (the attempt row, then the retry or the terminal failure). The argument list is
--   unchanged, so the function is replaced in place.
-- - horsies_charge_refused_start: new. The charge of a start refused for good: it records the identity of the worker
--   that holds the claim on a CLAIMED row, then calls horsies_finish_failed_attempt with CHARGE.
-- - horsies_release_unstarted_attempt: a fourth argument, the reclaim delay. The released row is not claimed before
--   next_retry_at = clock_timestamp() + the delay. The function of migration 1016 is dropped.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract from this migration on.
--
-- Locks: none on a table. CREATE FUNCTION, CREATE OR REPLACE FUNCTION and DROP FUNCTION lock only the function rows of
-- the catalog. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Failed attempt: the claimed-row rule CHARGE
------------------------------------------------------------------------------------------------------------------------

-- horsies_finish_failed_attempt: one failed attempt of a task this worker holds: retry, terminal failure, the charge of
-- a start refused for good, or the release of a row whose child never started it.
--
-- Guarantee: as migration 1001, with these changes.
-- - p_claimed_row_rule CHARGE (the child reported START_REFUSED: no task code ran): a row CLAIMED by this worker at
--   this claim generation is charged as a RUNNING row is: the attempt row (started_at and finished_at the database
--   clock of the statement), then the retry or the terminal failure (FAIL_RUNNING). A RUNNING row (the start
--   committed, and its answer did not decode) is charged as under the other rules. Any other row is a miss, as under
--   REFUSE.
-- - A CLAIMED row that CHARGE charges (this worker, this claim generation and, for a retry, the expected retry count)
--   must hold the worker identity (worker_hostname, worker_pid, worker_process_name) that the attempt row records;
--   horsies_charge_refused_start writes it. One with no identity is refused (22023) and nothing is written. A CLAIMED
--   row of this claim at another retry count is a miss, with or without an identity, as a RUNNING row is.
-- - The row of RETRY_SCHEDULED and APPLIED names the status that the statement locked (observed_status): CLAIMED or
--   RUNNING.
-- - RELEASE and REFUSE are unchanged.
-- Arguments, locks and the returned row: as migration 1001; the rule is REFUSE, RELEASE or CHARGE (else 22023).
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
        PERFORM pg_notify('task_queue_' || v_ctx.queue_name, 'capacity');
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

------------------------------------------------------------------------------------------------------------------------
-- The charge of a start refused for good
------------------------------------------------------------------------------------------------------------------------

-- horsies_charge_refused_start: the failed attempt of a start that the database refused for good. No task code ran.
--
-- Guarantee:
-- - Takes the task advisory lock, then, when the row is CLAIMED by p_worker_id at the claim generation p_claimed_at
--   and, for a retry (p_retry_kind RETRY), at the retry count p_expected_retry_count, writes p_worker_hostname,
--   p_worker_pid and p_worker_process_name into it: no start wrote the identity of a child, and the attempt row needs
--   one. The identity is the worker process that holds the claim. The conditions are the fence of the charge, so the
--   identity is written only on a row that the charge then charges.
-- - Then calls horsies_finish_failed_attempt with the claimed-row rule CHARGE, the attempt outcome FAILED and the wake
--   TRUE, and returns its row: APPLIED (terminal), RETRY_SCHEDULED, or a miss. The caller computes the retry request
--   from the task's retry policy for the code p_error_code, as for every failed attempt.
-- - A row in any other state, or at another retry count for a retry, is not touched by the identity write, and
--   horsies_finish_failed_attempt answers its miss: the charge writes nothing.
-- - After a lost reply the same call sent again answers as horsies_finish_failed_attempt does: ALREADY_APPLIED for a
--   terminal failure that committed, LOST_CLAIM for a retry that committed.
-- Arguments: the arguments of horsies_finish_failed_attempt less the attempt outcome, the rule and the wake, then the
-- identity. Refused (22023): a NULL identity; every refusal of horsies_finish_failed_attempt.
-- Locks: the task advisory lock, then the row (FOR UPDATE by the identity write; the call takes both again), then
-- what horsies_finish_failed_attempt takes. The advisory lock comes first, as in every attempt writer.
-- Returns one row: the columns of horsies_finish_failed_attempt.
CREATE FUNCTION horsies_charge_refused_start(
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
    p_attempt_message text,
    p_attempt_reason text,
    p_placement_kind text,
    p_slot_wait_us bigint,
    p_worker_hostname text,
    p_worker_pid integer,
    p_worker_process_name text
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
BEGIN
    IF num_nulls(p_task_id, p_worker_id, p_claimed_at, p_worker_hostname, p_worker_pid, p_worker_process_name) <> 0 THEN
        RAISE EXCEPTION
            'horsies_charge_refused_start: the task, worker, claim generation and worker identity are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    UPDATE horsies_tasks t
    SET worker_hostname = p_worker_hostname,
        worker_pid = p_worker_pid,
        worker_process_name = p_worker_process_name
    WHERE t.id = p_task_id
      AND t.status = 'CLAIMED'
      AND t.claimed_by_worker_id = p_worker_id
      AND t.claimed_at = p_claimed_at
      AND (p_retry_kind <> 'RETRY' OR t.retry_count = p_expected_retry_count);
    RETURN QUERY
    SELECT f.task_id, f.ordinality, f.outcome, f.terminal_at, f.terminalization_kind, f.observed_status,
           f.observed_worker_id, f.observed_claimed_at, f.guard_kind, f.observed_guard, f.retry_disposition,
           f.retry_count, f.next_retry_at, f.good_until, f.is_workflow_task, f.queue_name, f.task_name,
           f.node_has_dependents, f.downstream_subworkflow
    FROM horsies_finish_failed_attempt(
        p_task_id, p_worker_id, p_claimed_at, p_retry_kind, p_expected_retry_count, p_retry_delay_s,
        p_retry_placement, p_result, p_error_code, p_failed_reason, 'FAILED', p_attempt_message, p_attempt_reason,
        'CHARGE', TRUE, p_placement_kind, p_slot_wait_us
    ) AS f;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Release of an unstarted attempt, with the reclaim delay
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_release_unstarted_attempt(uuid, timestamp with time zone, text);

-- horsies_release_unstarted_attempt(p_task_id uuid, p_claimed_at timestamptz, p_worker_id text,
-- p_reclaim_delay_s double precision): return the row of an attempt whose child ran no task code to the queue.
-- Replaces the three-argument function of migration 1016.
--
-- Guarantee: as migration 1016, with this change:
-- - The released row gets next_retry_at = clock_timestamp() + p_reclaim_delay_s. A claim takes a PENDING row only when
--   next_retry_at is NULL or past (horsies_claim_candidates), so the row is not claimed again before the delay.
--   enqueued_at is kept: the row keeps its place in the queue order. retry_count is kept: no attempt is charged.
-- Arguments: every argument is required; p_reclaim_delay_s is finite and >= 0. Refused (22023): a NULL argument, a
-- delay that is negative, infinite or NaN.
-- Locks and the returned row: as migration 1016.
CREATE FUNCTION horsies_release_unstarted_attempt(
    p_task_id uuid,
    p_claimed_at timestamp with time zone,
    p_worker_id text,
    p_reclaim_delay_s double precision
) RETURNS TABLE(outcome text)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_outcome text;
BEGIN
    IF num_nulls(p_task_id, p_claimed_at, p_worker_id, p_reclaim_delay_s) <> 0 THEN
        RAISE EXCEPTION 'horsies_release_unstarted_attempt: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF NOT (p_reclaim_delay_s >= 0 AND p_reclaim_delay_s < 'Infinity'::double precision) THEN
        RAISE EXCEPTION 'horsies_release_unstarted_attempt: the reclaim delay is not a finite, non-negative value'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.finalizing_at
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR NO KEY UPDATE;

    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_HELD'::text;
        RETURN;
    END IF;

    v_outcome := CASE
        WHEN (v_task.claimed_by_worker_id = p_worker_id AND v_task.claimed_at = p_claimed_at) IS NOT TRUE
            THEN 'NOT_HELD'
        WHEN v_task.status = 'CLAIMED' THEN 'RELEASED_CLAIMED'
        WHEN v_task.status = 'RUNNING' AND v_task.finalizing_at IS NULL THEN 'RELEASED_STARTED'
        ELSE 'NOT_HELD'
    END;

    IF v_outcome <> 'NOT_HELD' THEN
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
            next_retry_at = clock_timestamp() + make_interval(secs => p_reclaim_delay_s),
            updated_at = NOW()
        WHERE t.id = p_task_id;
    END IF;

    RETURN QUERY SELECT v_outcome;
END
$$;
