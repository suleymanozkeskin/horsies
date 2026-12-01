-- horsies schema migration 1011: the claim state of each run that a worker holds.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1011 is refused by the checksum.
--
-- Changes:
-- - horsies_run_claim_states: new. One closed claim state per run of a worker: held (not started, running,
--   finalizing), ended by the claim itself, cancelled by an operator, or lost (with its evidence).
-- - horsies_cancelled_runs (migration 1003) stays unchanged: a worker of an earlier build calls it.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above the
-- function is its contract.
--
-- Locks: none on a table. CREATE FUNCTION locks only the function rows of the catalog. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Claim states of the runs of a worker
------------------------------------------------------------------------------------------------------------------------

-- horsies_run_claim_states(p_worker_id text, p_task_ids uuid[], p_claimed_ats timestamptz[]): the claim state of each
-- run that the worker p_worker_id holds. The pair at each position is one run: a task id and the claim generation
-- (claimed_at) of the claim that runs it.
--
-- Guarantee: returns one row per distinct input pair (task_id, claimed_at), in the order of its first position, with
-- one state and one evidence:
-- - HELD / NOT_STARTED: the live row is CLAIMED, owned by p_worker_id, at the claim generation of the pair.
-- - HELD / RUNNING: the live row is RUNNING, owned by p_worker_id, at the claim generation of the pair, with no
--   finalizing marker.
-- - HELD / FINALIZING: as RUNNING, with the finalizing marker (finalizing_at). A held run is never reported as lost
--   because its marker is set.
-- - ENDED_BY_THIS_CLAIM / IN_HISTORY: no live row; the history row is an end that only the claim itself writes (a
--   terminal write fenced on the owner and the claim generation: COMPLETE_LOCKED, COMPLETE_FUSED, FAIL_RUNNING,
--   EXPIRE_CLAIMED, CANCEL_ORPHAN, PAUSE_ABANDON_CLAIM, WORKFLOW_CANCEL_CLAIM), and its last claimed worker and claim
--   generation are p_worker_id and the pair's. The run ended itself; its claim was not lost.
-- - CANCELLED_BY_OPERATOR / CANCEL_ADMIN: no live row; the history row has the kind CANCEL_ADMIN and the claim
--   generation of the pair (the cancel statement moved the task while that claim ran it).
-- - CLAIM_LOST / LIVE_AT_OTHER_CLAIM: a live row of any other status, owner or claim generation (recovery put it back
--   to PENDING, or another claim took it).
-- - CLAIM_LOST / IN_HISTORY: no live row; a history row of another kind (recovery, a batch or a sweep), an end of the
--   kinds above at another worker or claim generation, or a CANCEL_ADMIN row of another claim generation.
-- - CLAIM_LOST / NOT_FOUND: no live row and no history row (never sent, or pruned). A history row that is gone at the
--   read of its worker and claim generation (its leaf dropped between the two reads) is NOT_FOUND too.
-- A lost claim stays lost: a claim generation is the time of one claim, a PENDING row holds none, and a moved row never
-- returns to the live table. Every state but HELD is final for the pair.
-- Arguments: p_worker_id not NULL and not empty; two arrays of the same length, at most 1000 pairs; a longer list is
-- sent in parts. Refused (22023): a NULL or empty worker id, a NULL array, arrays of different lengths, a NULL element,
-- more than 1000 pairs. Empty arrays return no row.
-- Reads: the live row by horsies_tasks_pkey; for a task with no live row, the published readers
-- horsies_task_provenance_staged (the kind) and, only for a CANCEL_ADMIN row or an end of the claim's own kinds,
-- horsies_task_detail_staged (the last claimed worker and the claim generation), each through its leaf task_id
-- indexes. Locks nothing; writes nothing.
-- Returns: task_id, claimed_at, state, evidence (text).
CREATE FUNCTION horsies_run_claim_states(
    p_worker_id text,
    p_task_ids uuid[],
    p_claimed_ats timestamp with time zone[]
) RETURNS TABLE(task_id uuid, claimed_at timestamp with time zone, state text, evidence text)
    LANGUAGE plpgsql STABLE
    AS $$
#variable_conflict use_column
DECLARE
    v_count integer;
    v_pair record;
    v_live record;
    v_kind text;
    v_history_claimed_at timestamptz;
    v_history_worker_id text;
BEGIN
    IF p_worker_id IS NULL OR p_worker_id = '' THEN
        RAISE EXCEPTION 'horsies_run_claim_states: the worker id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_task_ids IS NULL OR p_claimed_ats IS NULL THEN
        RAISE EXCEPTION 'horsies_run_claim_states: the task ids and the claim generations are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_count := COALESCE(cardinality(p_task_ids), 0);
    IF v_count <> COALESCE(cardinality(p_claimed_ats), 0) THEN
        RAISE EXCEPTION 'horsies_run_claim_states: % task ids and % claim generations', v_count,
            COALESCE(cardinality(p_claimed_ats), 0)
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_count > 1000 THEN
        RAISE EXCEPTION 'horsies_run_claim_states: % pairs; at most 1000 in one call', v_count
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF array_position(p_task_ids, NULL) IS NOT NULL OR array_position(p_claimed_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_run_claim_states: a task id or a claim generation is NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    FOR v_pair IN
        SELECT first_seen.pair_task_id, first_seen.pair_claimed_at
        FROM (
            SELECT DISTINCT ON (p.pair_task_id, p.pair_claimed_at)
                p.pair_task_id, p.pair_claimed_at, p.input_position
            FROM unnest(p_task_ids, p_claimed_ats) WITH ORDINALITY
                AS p(pair_task_id, pair_claimed_at, input_position)
            ORDER BY p.pair_task_id, p.pair_claimed_at, p.input_position
        ) AS first_seen
        ORDER BY first_seen.input_position
    LOOP
        SELECT t.status::text AS status, t.claimed_by_worker_id AS owner, t.claimed_at AS generation,
               t.finalizing_at AS finalizing_at
        INTO v_live
        FROM horsies_tasks AS t
        WHERE t.id = v_pair.pair_task_id;
        IF FOUND THEN
            IF v_live.owner IS DISTINCT FROM p_worker_id
                OR v_live.generation IS DISTINCT FROM v_pair.pair_claimed_at
                OR v_live.status NOT IN ('CLAIMED', 'RUNNING') THEN
                RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'CLAIM_LOST'::text,
                    'LIVE_AT_OTHER_CLAIM'::text;
            ELSIF v_live.status = 'CLAIMED' THEN
                RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'HELD'::text, 'NOT_STARTED'::text;
            ELSIF v_live.finalizing_at IS NULL THEN
                RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'HELD'::text, 'RUNNING'::text;
            ELSE
                RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'HELD'::text, 'FINALIZING'::text;
            END IF;
            CONTINUE;
        END IF;

        SELECT p.terminalization_kind INTO v_kind FROM horsies_task_provenance_staged(v_pair.pair_task_id) AS p;
        IF NOT FOUND THEN
            RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'CLAIM_LOST'::text, 'NOT_FOUND'::text;
            CONTINUE;
        END IF;
        IF v_kind IS NULL OR v_kind NOT IN (
            'CANCEL_ADMIN', 'COMPLETE_LOCKED', 'COMPLETE_FUSED', 'FAIL_RUNNING', 'EXPIRE_CLAIMED', 'CANCEL_ORPHAN',
            'PAUSE_ABANDON_CLAIM', 'WORKFLOW_CANCEL_CLAIM'
        ) THEN
            RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'CLAIM_LOST'::text, 'IN_HISTORY'::text;
            CONTINUE;
        END IF;

        SELECT (d.task_row).claimed_at, (d.task_row).last_claimed_worker_id
        INTO v_history_claimed_at, v_history_worker_id
        FROM horsies_task_detail_staged(v_pair.pair_task_id) AS d
        WHERE d.location = 'HISTORY';
        IF NOT FOUND THEN
            RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'CLAIM_LOST'::text, 'NOT_FOUND'::text;
        ELSIF v_history_claimed_at IS DISTINCT FROM v_pair.pair_claimed_at THEN
            RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'CLAIM_LOST'::text, 'IN_HISTORY'::text;
        ELSIF v_kind = 'CANCEL_ADMIN' THEN
            RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'CANCELLED_BY_OPERATOR'::text,
                'CANCEL_ADMIN'::text;
        ELSIF v_history_worker_id IS DISTINCT FROM p_worker_id THEN
            RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'CLAIM_LOST'::text, 'IN_HISTORY'::text;
        ELSE
            RETURN QUERY SELECT v_pair.pair_task_id, v_pair.pair_claimed_at, 'ENDED_BY_THIS_CLAIM'::text,
                'IN_HISTORY'::text;
        END IF;
    END LOOP;
END
$$;
