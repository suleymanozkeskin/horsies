-- test suite: perennial_end_task_run_batch ends one direct step attempt that asks for no retry in an early branch, and
-- a batch of more than one item in the statements of a batch. The suite gives the same item to both, and compares
-- what each one answered and wrote. Run in a database with the baseline, one period retention class whose leaves
-- hold an id of now, and one task name; then read the lines with `SELECT line FROM dep.lines()`. The text has no
-- psql command, so a test sends it as it is.
--
-- A case is one set of facts of a direct item (dep.cases). For each case the suite makes three task run ids of the
-- case's day, and one time T: the claim is at T - 2 s, the begin at T - 1 s (or as the case says), and a case with a
-- time of the caller gives T (or a time before it) as that time:
--   - the call ALONE ends the first id as the only item (the early branch can take it);
--   - the call IN A BATCH ends the two other ids in one call (the statements of a batch).
-- It then compares the first id with the second one:
--   1. the answer row, or the SQLSTATE and the message of the error;
--   2. the end row (every column but the id and the transaction id);
--   3. the feed events of the id (every byte but the id);
--   4. the notices owed with the id as payload, and the notices owed on perennial_waiting_runs by the call;
--   5. the change notices of the id.
-- A case with no time of the caller reads the clock in each call, so its end times are left out of 1, 2, 3 and 5,
-- and the suite checks that each end is not before its begin.
-- DIRECTEND: one line for a case. `queue_reads_alone` tells whether the call ALONE scanned perennial_attempt_queue
-- (`none` or `some`), and `queue_reads_in_a_batch` tells it for the call IN A BATCH: an item that the early branch
-- ends reads no queue entry, and the statements of a batch read the queue.
-- DIRECTENDAGAIN: for a case that wrote an end, both calls are sent again with the same facts. The answers are
-- compared again, and nothing more is written.
CREATE SCHEMA dep;

-- An id with the time `p_at` in its first 48 bits and random bits after it (the layout of a UUIDv7).
CREATE FUNCTION dep.id_at(p_at timestamptz) RETURNS uuid
    LANGUAGE sql VOLATILE AS $$
    SELECT (
        lpad(to_hex((extract(epoch FROM p_at) * 1000)::bigint), 12, '0')
        || '7' || substr(r.hex, 1, 3) || '8' || substr(r.hex, 4, 15)
    )::uuid
    FROM (SELECT md5(random()::text || clock_timestamp()::text) AS hex) r
$$;

-- Where the items of the suite are: the first period class whose leaf of the ends holds an id of now, the first
-- task name, and an error code that the suite registers.
CREATE TABLE dep.place (
    retention_class_id smallint NOT NULL,
    task_name_id integer NOT NULL,
    error_code text NOT NULL
);
INSERT INTO perennial.perennial_error_codes (error_code_id, code)
SELECT coalesce(max(ec.error_code_id), 0) + 1, 'DIRECT_END_PROOF_FAILED' FROM perennial.perennial_error_codes ec;
INSERT INTO dep.place
SELECT
    (
        SELECT rc.retention_class_id
        FROM perennial.perennial_retention_classes rc
        WHERE rc.kind = 1
          AND to_regclass(
                  'perennial.' || perennial.perennial_task_fact_leaf_name(
                      'perennial_task_run_ends', rc.retention_class_id, dep.id_at(perennial.perennial_clock_timestamp())
                  )
              ) IS NOT NULL
        ORDER BY rc.retention_class_id
        LIMIT 1
    ),
    (SELECT tn.task_name_id FROM perennial.perennial_task_names tn ORDER BY tn.task_name_id LIMIT 1),
    'DIRECT_END_PROOF_FAILED';

CREATE TABLE dep.cases (
    ord integer PRIMARY KEY,
    name text NOT NULL UNIQUE,
    ended_by smallint,
    outcome smallint,
    attempt smallint,             -- NULL: the call names no attempt
    ended_how smallint,
    exit_kind smallint,
    exit_value integer,
    error_code text,              -- 'registered': the code of dep.place
    invocation smallint NOT NULL,
    id_age interval NOT NULL,     -- how long before now the ids of the case were made
    caller_time_lag interval,     -- the call gives p_run_locked_at, this long before T; NULL: it gives none
    begin_lag interval NOT NULL,  -- the begin that the call gives is this long before T (the claim is 2 s before T)
    null_arrays boolean NOT NULL, -- the arguments of an attempt are NULL arrays, not arrays with a NULL
    waiter boolean NOT NULL,      -- a run waits for the end of the task run
    superseded boolean NOT NULL DEFAULT false -- the attempt of the call has a superseded row already
);
INSERT INTO dep.cases VALUES
    (1, 'an inline step that succeeds', 1, 1, 1, 19, NULL, NULL, NULL, 2, '0', NULL, '1 s', false, false),
    (2, 'a database step that succeeds', 1, 1, 1, 19, NULL, NULL, NULL, 3, '0', NULL, '1 s', false, false),
    (3, 'an inline step that fails for good', 1, 2, 1, 19, NULL, NULL, 'registered', 2, '0', NULL, '1 s', false,
        false),
    (4, 'a third attempt that fails for good', 1, 2, 3, 19, NULL, NULL, 'registered', 2, '0', NULL, '1 s', false,
        false),
    (5, 'a success with the time of the caller', 1, 1, 1, 19, NULL, NULL, NULL, 2, '0', '0', '1 s', false, false),
    (6, 'a time of the caller before the begin', 1, 1, 1, 19, NULL, NULL, NULL, 2, '0', '5 s', '1 s', false, false),
    (7, 'a begin time before the claim', 1, 1, 1, 19, NULL, NULL, NULL, 2, '0', '0', '3 s', false, false),
    (8, 'a lost attempt that the recovery ends', 2, 2, 1, 7, 1, 9, 'registered', 2, '0', '0', '1 s', false, false),
    (9, 'an attempt that the stop of the run ends', 4, 3, 1, 20, NULL, NULL, 'registered', 2, '0', NULL, '1 s', false,
        false),
    (10, 'a step that ends between two attempts', 4, 3, NULL, NULL, NULL, NULL, 'registered', 2, '0', '0', '1 s', true,
        false),
    (11, 'no attempt named beside the facts of an attempt', 4, 3, NULL, 20, NULL, NULL, 'registered', 2, '0', '0',
        '1 s', false, false),
    (12, 'a success that names an error code', 1, 1, 1, 19, NULL, NULL, 'registered', 2, '0', NULL, '1 s', false,
        false),
    (13, 'a step whose end a run waits for', 1, 1, 1, 19, NULL, NULL, NULL, 2, '0', '0', '1 s', false, true),
    (15, 'an error code that is not registered', 1, 2, 1, 19, NULL, NULL, 'NO_SUCH_CODE_OF_THIS_SUITE', 2, '0', NULL,
        '1 s', false, false),
    (16, 'a failure with no error code', 1, 2, 1, 19, NULL, NULL, NULL, 2, '0', NULL, '1 s', false, false),
    (17, 'an ended_by code out of range', 0, 1, 1, 19, NULL, NULL, NULL, 2, '0', NULL, '1 s', false, false),
    (18, 'a direct invocation out of range', 1, 1, 1, 19, NULL, NULL, NULL, 5, '0', NULL, '1 s', false, false),
    (19, 'an id of a day with no leaf', 1, 1, 1, 19, NULL, NULL, NULL, 2, '3000 days', NULL, '1 s', false, false),
    (20, 'no outcome', 1, NULL, 1, 19, NULL, NULL, NULL, 2, '0', NULL, '1 s', false, false),
    (21, 'a seat end that the rules of the row refuse', 1, 1, 1, 7, NULL, NULL, NULL, 2, '0', NULL, '1 s', false,
        false);
-- the one case whose attempt has a superseded row before the calls
INSERT INTO dep.cases VALUES
    (14, 'an attempt that is superseded already', 1, 2, 1, 19, NULL, NULL, 'registered', 2, '0', '0', '1 s', false,
        false, true);

-- One call of the end function for the items `p_ids`, each with the facts of `p_case`. Gives the answer rows in the
-- order of `p_ids`, or the SQLSTATE and the message of the error. An error takes back what the call wrote.
CREATE FUNCTION dep.end_call(p_ids uuid[], p_case dep.cases, p_workflow_run_id uuid, p_at timestamptz) RETURNS jsonb
    LANGUAGE plpgsql AS $$
DECLARE
    v_n integer := cardinality(p_ids);
    v_place dep.place;
    v_error_code text;
    v_answers jsonb;
    v_state text;
    v_message text;
BEGIN
    SELECT p.* INTO STRICT v_place FROM dep.place p;
    v_error_code := CASE WHEN p_case.error_code = 'registered' THEN v_place.error_code ELSE p_case.error_code END;
    SELECT jsonb_agg(
               jsonb_build_object(
                   'write_status', e.write_status,
                   'ended_at', e.ended_at,
                   'next_attempt', e.next_attempt,
                   'retry_due_at', e.retry_due_at,
                   'missing_leaf', e.missing_leaf
               )
               ORDER BY array_position(p_ids, e.task_run_id)
           )
    INTO v_answers
    FROM perennial.perennial_end_task_run_batch(
        p_task_run_ids => p_ids,
        p_retention_class_ids => array_fill(v_place.retention_class_id, ARRAY[v_n]),
        p_ended_bys => array_fill(p_case.ended_by, ARRAY[v_n]),
        p_outcomes => array_fill(p_case.outcome, ARRAY[v_n]),
        p_worker_ids => CASE WHEN p_case.null_arrays THEN NULL ELSE array_fill(7, ARRAY[v_n]) END,
        p_claim_generations => CASE WHEN p_case.null_arrays THEN NULL ELSE array_fill(5::bigint, ARRAY[v_n]) END,
        p_attempts => CASE WHEN p_case.null_arrays THEN NULL ELSE array_fill(p_case.attempt, ARRAY[v_n]) END,
        p_ended_hows => CASE WHEN p_case.null_arrays THEN NULL ELSE array_fill(p_case.ended_how, ARRAY[v_n]) END,
        p_exit_kinds => array_fill(p_case.exit_kind, ARRAY[v_n]),
        p_exit_values => array_fill(p_case.exit_value, ARRAY[v_n]),
        p_error_codes => array_fill(v_error_code, ARRAY[v_n]),
        p_error_messages => array_fill('a message, which only a failed step stores'::text, ARRAY[v_n]),
        p_results => array_fill(NULL::bytea, ARRAY[v_n]),
        p_error_datas => array_fill('\x0102'::bytea, ARRAY[v_n]),
        p_retries => CASE WHEN p_case.null_arrays THEN NULL ELSE array_fill(false, ARRAY[v_n]) END,
        p_retry_delay_us => array_fill(NULL::bigint, ARRAY[v_n]),
        p_retry_route_ids => array_fill(NULL::integer, ARRAY[v_n]),
        p_next_suspect_counts => array_fill(NULL::smallint, ARRAY[v_n]),
        p_key_digests => array_fill(NULL::uuid, ARRAY[v_n]),
        p_lookup_key_digests => array_fill(false, ARRAY[v_n]),
        p_direct_invocations => array_fill(p_case.invocation, ARRAY[v_n]),
        p_direct_claimed_ats => CASE
            WHEN p_case.null_arrays THEN NULL
            ELSE array_fill(p_at - interval '2 seconds', ARRAY[v_n])
        END,
        p_direct_began_ats => CASE
            WHEN p_case.null_arrays THEN NULL
            ELSE array_fill(p_at - p_case.begin_lag, ARRAY[v_n])
        END,
        p_direct_task_name_ids => array_fill(v_place.task_name_id, ARRAY[v_n]),
        p_direct_workflow_run_ids => array_fill(p_workflow_run_id, ARRAY[v_n]),
        p_run_locked_at => p_at - p_case.caller_time_lag
    ) e;
    RETURN jsonb_build_object('answers', v_answers);
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS v_state = RETURNED_SQLSTATE, v_message = MESSAGE_TEXT;
    RETURN jsonb_build_object('error', jsonb_build_object('sqlstate', v_state, 'message', v_message));
END $$;

-- The packed events of the pending feed groups that name `p_id` as their subject, each without the 16 bytes of the
-- id, and without the 8 bytes of its time when `p_without_times`. In the order of the groups.
CREATE FUNCTION dep.events_of(p_id uuid, p_without_times boolean) RETURNS text[]
    LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_group record;
    v_at integer;
    v_length integer;
    v_event bytea;
    v_events text[] := '{}';
BEGIN
    FOR v_group IN SELECT f.events, f.event_count FROM perennial.perennial_feed_pending f ORDER BY f.xact_id, f.seq LOOP
        v_at := 1;
        FOR i IN 1..v_group.event_count LOOP
            -- the head is 54 bytes; then the length of the data, the data, the length of the reason, the reason
            v_length := 56 + (get_byte(v_group.events, v_at + 53) << 8) + get_byte(v_group.events, v_at + 54);
            v_length := v_length + 2
                + (get_byte(v_group.events, v_at + v_length - 1) << 8)
                + get_byte(v_group.events, v_at + v_length);
            v_event := substring(v_group.events FROM v_at FOR v_length);
            IF substring(v_event FROM 3 FOR 16) = uuid_send(p_id) THEN
                v_events := v_events || encode(
                    substring(v_event FROM 1 FOR 2)
                    || substring(v_event FROM 19 FOR 28)
                    || CASE WHEN p_without_times THEN ''::bytea ELSE substring(v_event FROM 47 FOR 8) END
                    || substring(v_event FROM 55),
                    'hex'
                );
            END IF;
            v_at := v_at + v_length;
        END LOOP;
    END LOOP;
    RETURN v_events;
END $$;

-- What the database holds of the task run `p_id`: its end row, its feed events, the notices owed with its id as
-- payload, and its change notices. Without the id, the transaction id and, when `p_without_times`, the end time.
CREATE FUNCTION dep.seen(p_id uuid, p_without_times boolean) RETURNS jsonb
    LANGUAGE sql STABLE AS $$
    SELECT jsonb_build_object(
        'end', (
            SELECT to_jsonb(e) - 'task_run_id' - 'xact_id'
                   - CASE WHEN p_without_times THEN 'ended_at' ELSE '' END
            FROM perennial.perennial_task_run_ends e
            WHERE e.task_run_id = p_id AND e.retention_class_id = (SELECT p.retention_class_id FROM dep.place p)
        ),
        'events', dep.events_of(p_id, p_without_times),
        'notices', (
            SELECT coalesce(jsonb_agg(o.channel ORDER BY o.id), '[]'::jsonb)
            FROM perennial.perennial_notice_outbox o
            WHERE o.payload = p_id::text
        ),
        'change_notices', (
            SELECT coalesce(
                jsonb_agg(
                    to_jsonb(n) - 'target_id' - CASE WHEN p_without_times THEN 'noticed_at' ELSE '' END
                    ORDER BY n.fact_kind, n.value_name_id
                ),
                '[]'::jsonb
            )
            FROM perennial.perennial_run_change_notices n
            WHERE n.target_id = p_id
        )
    )
$$;

-- The scans of the attempt queue by the current transaction.
CREATE FUNCTION dep.queue_reads() RETURNS bigint
    LANGUAGE sql VOLATILE AS $$
    SELECT coalesce(sum(coalesce(s.seq_scan, 0) + coalesce(s.idx_scan, 0)), 0)::bigint
    FROM pg_stat_xact_all_tables s
    WHERE s.schemaname = 'perennial' AND s.relname LIKE 'perennial\_attempt\_queue%'
$$;

-- The notices owed on perennial_waiting_runs.
CREATE FUNCTION dep.waiting_run_notices() RETURNS bigint
    LANGUAGE sql VOLATILE AS $$
    SELECT count(*) FROM perennial.perennial_notice_outbox o WHERE o.channel = 'perennial_waiting_runs'
$$;

-- The first word of the answer of an item: its write status, or ERROR_ with the SQLSTATE.
CREATE FUNCTION dep.word_of(p_call jsonb, p_item integer) RETURNS text
    LANGUAGE sql IMMUTABLE AS $$
    SELECT coalesce(
        p_call -> 'answers' -> p_item ->> 'write_status',
        'ERROR_' || (p_call -> 'error' ->> 'sqlstate')
    )
$$;

-- The answer of an item, without its end time when `p_without_times`; or the error of the call.
CREATE FUNCTION dep.answer_of(p_call jsonb, p_item integer, p_without_times boolean) RETURNS jsonb
    LANGUAGE sql IMMUTABLE AS $$
    SELECT coalesce(
        (p_call -> 'answers' -> p_item) - CASE WHEN p_without_times THEN 'ended_at' ELSE '' END,
        p_call -> 'error'
    )
$$;

-- Runs the case `p_name`: the call alone, the call in a batch, and both again. Gives the lines of the case.
CREATE FUNCTION dep.run_case(p_name text) RETURNS SETOF text
    LANGUAGE plpgsql AS $$
DECLARE
    v_case dep.cases;
    v_class smallint;
    v_at timestamptz := date_trunc('milliseconds', perennial.perennial_clock_timestamp());
    v_alone uuid;
    v_first uuid;
    v_second uuid;
    v_workflow_run_id uuid;
    v_without_times boolean;
    v_call_alone jsonb;
    v_call_in_a_batch jsonb;
    v_queue bigint[] := '{}';
    v_waiting bigint[] := '{}';
    v_seen_alone jsonb;
    v_seen_in_a_batch jsonb;
    v_ends_after_begin boolean;
BEGIN
    SELECT c.* INTO STRICT v_case FROM dep.cases c WHERE c.name = p_name;
    SELECT p.retention_class_id INTO STRICT v_class FROM dep.place p;
    v_alone := dep.id_at(v_at - v_case.id_age);
    v_first := dep.id_at(v_at - v_case.id_age);
    v_second := dep.id_at(v_at - v_case.id_age);
    v_workflow_run_id := dep.id_at(v_at);
    v_without_times := v_case.caller_time_lag IS NULL;
    IF v_case.superseded THEN
        -- a retry ended the attempt of the call before: the claim and the worker are the ones of dep.end_call
        INSERT INTO perennial.perennial_task_run_superseded_attempts (
            task_run_id, claimed_at, began_at, ended_at, retry_due_at, claim_generation, worker_id, error_code_id,
            exit_value, attempt, claims, ended_how, exit_kind, ended_by, retention_class_id, error_message,
            error_data
        )
        SELECT ids.id, v_at - interval '2 seconds', v_at - interval '1 second', v_at, v_at + interval '1 minute',
               5, 7, ec.error_code_id, NULL, v_case.attempt, 1, 19, NULL, 1, v_class, NULL, NULL
        FROM unnest(ARRAY[v_alone, v_first, v_second]) AS ids(id)
        CROSS JOIN dep.place p
        JOIN perennial.perennial_error_codes ec ON ec.code = p.error_code;
    END IF;
    IF v_case.waiter THEN
        INSERT INTO perennial.perennial_run_change_waiters (
            target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_state_change_seq, seen_publish_count,
            waiter_retention_class_id, target_kind, fact_kind
        )
        VALUES
            (v_alone, dep.id_at(v_at), 1, 0, NULL, NULL, v_class, 1, 1),
            (v_first, dep.id_at(v_at), 1, 0, NULL, NULL, v_class, 1, 1);
    END IF;

    v_queue := v_queue || dep.queue_reads();
    v_waiting := v_waiting || dep.waiting_run_notices();
    v_call_alone := dep.end_call(ARRAY[v_alone], v_case, v_workflow_run_id, v_at);
    v_queue := v_queue || dep.queue_reads();
    v_waiting := v_waiting || dep.waiting_run_notices();
    v_call_in_a_batch := dep.end_call(ARRAY[v_first, v_second], v_case, v_workflow_run_id, v_at);
    v_queue := v_queue || dep.queue_reads();
    v_waiting := v_waiting || dep.waiting_run_notices();

    v_seen_alone := dep.seen(v_alone, v_without_times);
    v_seen_in_a_batch := dep.seen(v_first, v_without_times);
    SELECT coalesce(bool_and(e.began_at IS NULL OR e.began_at <= e.ended_at), true)
    INTO v_ends_after_begin
    FROM perennial.perennial_task_run_ends e
    WHERE e.task_run_id IN (v_alone, v_first) AND e.retention_class_id = v_class;

    RETURN NEXT format(
        'DIRECTEND case=%s answer=%s same_answer=%s same_end_row=%s same_events=%s same_notices=%s '
        'same_change_notices=%s same_waiting_run_notices=%s end_rows=%s events=%s notices=%s change_notices=%s '
        'ends_after_begin=%s queue_reads_alone=%s queue_reads_in_a_batch=%s',
        replace(p_name, ' ', '_'),
        dep.word_of(v_call_alone, 0),
        dep.answer_of(v_call_alone, 0, v_without_times) = dep.answer_of(v_call_in_a_batch, 0, v_without_times),
        (v_seen_alone -> 'end') = (v_seen_in_a_batch -> 'end'),
        (v_seen_alone -> 'events') = (v_seen_in_a_batch -> 'events'),
        (v_seen_alone -> 'notices') = (v_seen_in_a_batch -> 'notices'),
        (v_seen_alone -> 'change_notices') = (v_seen_in_a_batch -> 'change_notices'),
        (v_waiting[2] - v_waiting[1]) = (v_waiting[3] - v_waiting[2]),
        CASE WHEN jsonb_typeof(v_seen_alone -> 'end') = 'object' THEN 1 ELSE 0 END,
        jsonb_array_length(v_seen_alone -> 'events'),
        jsonb_array_length(v_seen_alone -> 'notices'),
        jsonb_array_length(v_seen_alone -> 'change_notices'),
        v_ends_after_begin,
        CASE WHEN v_queue[2] - v_queue[1] > 0 THEN 'some' ELSE 'none' END,
        CASE WHEN v_queue[3] - v_queue[2] > 0 THEN 'some' ELSE 'none' END
    );

    IF dep.word_of(v_call_alone, 0) <> 'APPLIED' THEN
        RETURN;
    END IF;
    v_queue := ARRAY[dep.queue_reads()];
    v_call_alone := dep.end_call(ARRAY[v_alone], v_case, v_workflow_run_id, v_at);
    v_queue := v_queue || dep.queue_reads();
    v_call_in_a_batch := dep.end_call(ARRAY[v_first, v_second], v_case, v_workflow_run_id, v_at);
    RETURN NEXT format(
        'DIRECTENDAGAIN case=%s answer=%s same_answer=%s answers_the_stored_end_time=%s nothing_more_written=%s '
        'queue_reads_alone=%s',
        replace(p_name, ' ', '_'),
        dep.word_of(v_call_alone, 0),
        dep.answer_of(v_call_alone, 0, v_without_times) = dep.answer_of(v_call_in_a_batch, 0, v_without_times),
        (v_call_alone -> 'answers' -> 0 ->> 'ended_at')::timestamptz = (
            SELECT e.ended_at FROM perennial.perennial_task_run_ends e
            WHERE e.task_run_id = v_alone AND e.retention_class_id = v_class
        ),
        dep.seen(v_alone, v_without_times) = v_seen_alone
            AND dep.seen(v_first, v_without_times) = v_seen_in_a_batch,
        CASE WHEN v_queue[2] - v_queue[1] > 0 THEN 'some' ELSE 'none' END
    );
END $$;

-- The lines of every case, in the order of the cases, and for a case in the order of its calls (the order of the
-- text of two lines depends on the collation of the database). One statement, so one transaction: the scans of the
-- queue are counted in it.
CREATE FUNCTION dep.lines() RETURNS TABLE (line text)
    LANGUAGE sql VOLATILE AS $$
    SELECT l.line
    FROM dep.cases c
    CROSS JOIN LATERAL dep.run_case(c.name) WITH ORDINALITY AS l(line, place)
    ORDER BY c.ord, l.place
$$;
