-- copy of alternatives_v56.sql: run on in an empty schema. The
-- alternatives of the items that decided are removed and listed as ALTREMOVED lines:
-- and and, and,,. The kept
-- deltas name the tables and codes; the schedule pause alternative removes the firing state of the state row
-- . alternatives_v56.sql:
-- copy of alternatives_v55.sql: run on in an empty schema. What
-- changes in it: the released form of names the two windows of (released: one window, so the two are equal
-- and above 0); every positional insert has its columns (an idempotency key: two windows and the end kind; an
-- operator command: the issuer columns of ); the run helper names no end request column; the alternative
-- reads the change waiter tables. After the alternatives come the alternatives of the
-- (alternatives_v56_part.sql).
-- copy of alternatives_v54.sql: run on, unchanged: its cluster settings
-- rows are positional, and the eighth value (30), the fire record window of, is batches_at_once in (
-- ), a legal value. writes alternatives_v55.sql: this file, then the alternatives.
-- The released alternatives of the four of, as DDL deltas on
-- . Run after
-- in an empty schema: it makes the leaf partitions it needs. Each case prints
-- "CHECK ok <label>" or stops. Every case rolls its row back, so the cases do not see each other.
-- the corrected released form (released G5, G8, G10; verified in the main branch code):
-- - on_error is a field of the workflow definition, `on_error: OnError = OnError.FAIL`: a column of the workflow
-- version (1 fail, the default; 2 pause), part of the version's definition; NULL for a durable function version.
-- - the pause expiry is `paused_workflow_auto_cancel_after: timedelta | None` of the retention configuration (default
-- off; a positive duration of at most 365,000 days); a pass of the reaper ends paused runs older than the age as
-- EXPIRED with WORKFLOW_EXPIRED, oldest first; a resume that commits first wins. The age is a fact of the cluster
-- (perennial_cluster_settings); the run stores the time of its pause (paused_at, exactly with pause_reason), and a
-- partial index serves the pass. ('s alternative stored a per-run pause_expires_at with no stored length and
-- named the setting paused_workflow_cancel_after: not the released form.)
-- - pause reason 2 (paused after a node failure, graphs only) and the state change causes 2 and 12.
-- the corrected released form (released S8; `idempotency_reservation_window` on PostgresBroker): one window of the
-- app, 24 hours by default, more than 0 and at most 30 days, with no reuse choice. The delta is the window CHECK; no
-- choice column exists.
-- Schedule pause by command (released a disabled schedule never fires; the control is in code): no pause table,
-- no resumed_at, no operator command kinds 14 and 15.
-- End join (released G11, G12: the success policy of the shape): no join node (step kind 17).
\set ON_ERROR_STOP on
\pset tuples_only on

CREATE TABLE perennial_workflow_runs_c3 PARTITION OF perennial_workflow_runs FOR VALUES IN (3);
CREATE TABLE perennial_workflow_run_steps_c3 PARTITION OF perennial_workflow_run_steps FOR VALUES IN (3);
CREATE TABLE perennial_workflow_run_events_c3 PARTITION OF perennial_workflow_run_events FOR VALUES IN (3);

-- removed: the alternative of (DDL delta); 0 cases
SELECT 'ALTREMOVED (DDL delta) | no pause expiry, no graph pause after a node failure | cases=0';
-- removed: the alternative of (DDL delta); 0 cases
SELECT 'ALTREMOVED (DDL delta) | one key window, keep, zero allowed | cases=0';
-- ---- schedule pause by command: the released form (firing in code) ----
-- the pause is the firing state of the state row; the released form has no firing state, no pause
-- facts, no resumed_at and no operator command kinds 14 and 15 (the kinds: 6 version move, 7 and 8 schedule change
-- and remove, 17 to 20 the queue, limit and schedule commands)
ALTER TABLE perennial_schedule_state DROP CONSTRAINT perennial_schedule_state_pause_by_state,
    DROP COLUMN firing_state, DROP COLUMN paused_at, DROP COLUMN pause_command_id, DROP COLUMN resumed_at;
ALTER TABLE perennial_operator_commands
    DROP CONSTRAINT perennial_operator_commands_answer_by_kind,
    DROP CONSTRAINT perennial_operator_commands_subject_by_kind;
ALTER TABLE perennial_operator_commands
    ADD CONSTRAINT perennial_operator_commands_answer_by_kind CHECK (
        (kind BETWEEN 1 AND 5 AND answer = 1)
        OR (kind = 9 AND answer IN (1, 2))
        OR (kind IN (10, 12, 16) AND answer = 3 AND answer_detail IS NOT NULL)
        OR (kind IN (6, 7, 8, 11, 13, 17, 18, 19, 20) AND answer = 1)
    ),
    ADD CONSTRAINT perennial_operator_commands_subject_by_kind CHECK (
        (kind IN (7, 8, 13, 16, 17, 18, 19, 20)) = (subject_number IS NOT NULL)
        AND (kind IN (7, 8, 13, 16, 17, 18, 19, 20)) = (subject_id IS NULL)
    );
-- ---- end join: the released form (the success policy in the shape; no join node) ----
ALTER TABLE perennial_workflow_run_steps
    DROP CONSTRAINT perennial_workflow_run_steps_join_node_shape,
    DROP CONSTRAINT perennial_workflow_run_steps_kind_known;
ALTER TABLE perennial_workflow_run_steps ADD CONSTRAINT perennial_workflow_run_steps_kind_known CHECK (
    kind BETWEEN 1 AND 16 OR kind IN (18, 19)  -- kinds, with no join node (17)
);

CREATE FUNCTION alt_case(p_label text, p_expected text, p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_got text := 'ACCEPT';
BEGIN
    BEGIN
        EXECUTE p_sql;
        RAISE EXCEPTION 'roll back' USING ERRCODE = 'P0001';
    EXCEPTION WHEN check_violation THEN
        GET STACKED DIAGNOSTICS v_got = CONSTRAINT_NAME;
        v_got := 'REFUSE ' || v_got;
    WHEN undefined_table OR undefined_column THEN
        GET STACKED DIAGNOSTICS v_got = MESSAGE_TEXT;
        v_got := 'REFUSE undefined:' || coalesce(substring(v_got FROM '"([^"]+)"'), v_got);
    WHEN raise_exception THEN
        NULL;
    END;
    IF v_got <> p_expected THEN RAISE EXCEPTION 'CHECK FAILED % (got %)', p_label, v_got; END IF;
    RETURN 'CHECK ok ' || p_label;
END $$;

-- the run helper of the alternative (alt_run) is removed with it.

-- removed: the alternative of 17 cases
SELECT 'ALTREMOVED | | cases=17';
-- removed: the alternative of 5 cases
SELECT 'ALTREMOVED | | cases=5';
-- schedule pause by command, the released form (6)
SELECT alt_case('pause-alt: no firing state on the state row (firing is in code)', 'REFUSE undefined:firing_state',
    $q$INSERT INTO perennial_schedule_state (firing_state) VALUES (2)$q$);
SELECT alt_case('pause-alt: no resumed_at on the schedule state', 'REFUSE undefined:resumed_at',
    $q$INSERT INTO perennial_schedule_state (resumed_at, firing_state, paused_at, pause_command_id) VALUES (now(), 1, NULL, NULL)$q$);
SELECT alt_case('pause-alt: operator command kind 14 (schedule pause) is refused', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 14, 1, NULL, 'holiday')$q$);
SELECT alt_case('pause-alt: operator command kind 15 (schedule resume) is refused', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 15, 1, NULL, 'back')$q$);
SELECT alt_case('pause-alt: a worker drain request (kind 13) stays', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 7, NULL, 13, 1, NULL, 'deploy')$q$);
SELECT alt_case('pause-alt: a fire_slot (kind 16) stays', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 16, 3, '\x01'::bytea, 'by hand')$q$);
-- end join, the released form (3)
SELECT alt_case('join-alt: step kind 17 (a join node) is refused', 'REFUSE perennial_workflow_run_steps_kind_known',
    $q$INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, retention_class_id, kind, state, remaining_dependencies, succeeded_dependencies, failed_dependencies, span_id, wake_up_span_id)
       VALUES (uuidv7(), 1, 3, 17, 1, 0, 0, 0, perennial_mint_span_id(), perennial_mint_span_id())$q$);
SELECT alt_case('join-alt: a pending graph task step stays', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, retention_class_id, kind, state, remaining_dependencies, succeeded_dependencies, failed_dependencies, span_id, wake_up_span_id)
       VALUES (uuidv7(), 1, 3, 1, 1, 0, 0, 0, perennial_mint_span_id(), perennial_mint_span_id())$q$);
SELECT alt_case('join-alt: the join node CHECK is gone', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'perennial_workflow_run_steps_join_node_shape'
                   AND connamespace = current_schema()::regnamespace) THEN
            RAISE check_violation USING CONSTRAINT = 'join_node_shape_still_present';
        END IF;
    END $d$$q$);
-- The alternatives of the of, as DDL deltas on (test suite;
-- of prints the same statements). appends this file to
-- alternatives_v55_base.sql. Each alternative runs in its own transaction that rolls back, so the alternatives do not
-- see each other; each case also rolls its row back. A decision whose alternative changes no DDL (,,
-- ,) has no case here.

-- ---- the arrival at the due time; the alternative is the arrival in the creating transaction with ----
-- (no state 7; a limited send, a limited send batch and a limited workflow run rerun in a caller's transaction are
-- held calls, caller command kinds 3, 7 and 8 as in a limited task run rerun is a held call too, kind 4)
BEGIN;
-- the two queue tables
DROP INDEX perennial_attempt_queue_arrival_due, perennial_attempt_queue_arrival_by_key,
    perennial_wake_up_queue_arrival_due, perennial_wake_up_queue_arrival_by_key;
ALTER TABLE perennial_attempt_queue DROP CONSTRAINT perennial_attempt_queue_arrival_by_state,
    DROP COLUMN arrives_at,
    DROP CONSTRAINT perennial_attempt_queue_state_known,
    ADD CONSTRAINT perennial_attempt_queue_state_known CHECK (state IN (1, 2, 3, 4, 5, 6)),
    DROP CONSTRAINT perennial_attempt_queue_parked_by_state,
    ADD CONSTRAINT perennial_attempt_queue_parked_by_state CHECK ((state IN (4, 6)) = (parked_at IS NOT NULL)),
    DROP CONSTRAINT perennial_attempt_queue_limit_pair,
    ADD CONSTRAINT perennial_attempt_queue_limit_pair CHECK (
        (run_limit_id IS NULL) = (limit_key_digest IS NULL) AND (state <> 6 OR run_limit_id IS NOT NULL));
ALTER TABLE perennial_wake_up_queue DROP CONSTRAINT perennial_wake_up_queue_arrival_by_state,
    DROP COLUMN arrives_at,
    DROP CONSTRAINT perennial_wake_up_queue_state_known,
    ADD CONSTRAINT perennial_wake_up_queue_state_known CHECK (state IN (1, 2, 6)),
    DROP CONSTRAINT perennial_wake_up_queue_parked_by_state,
    ADD CONSTRAINT perennial_wake_up_queue_parked_by_state CHECK ((state = 6) = (parked_at IS NOT NULL)),
    DROP CONSTRAINT perennial_wake_up_queue_limit_pair,
    ADD CONSTRAINT perennial_wake_up_queue_limit_pair CHECK (
        (run_limit_id IS NULL) = (limit_key_digest IS NULL) AND (state <> 6 OR run_limit_id IS NOT NULL));
SELECT alt_case('no state 7 (the attempt queue)', 'REFUSE perennial_attempt_queue_state_known',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, parked_at, route_id, task_name_id,
        run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id)
       VALUES (uuidv7(), uuidv7(), now(), NULL, 1, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT alt_case('no arrival time (the attempt queue)', 'REFUSE undefined:arrives_at',
    $q$INSERT INTO perennial_attempt_queue (arrives_at) VALUES (now())$q$);
SELECT alt_case('a limited send queued in a caller''s transaction (caller command kind 3) and a limited rerun queued (kind 4)', 'ACCEPT',
    $q$INSERT INTO perennial_caller_commands (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail)
       VALUES (uuidv7(), now(), NULL, 3, 1, NULL, '\x00', NULL), (uuidv7(), now(), NULL, 4, 1, NULL, '\x00', NULL)$q$);
ROLLBACK;

-- ---- the run limit order; the alternative is the narrow rule (no scope 3, no wait edges, no cycle function) ----
BEGIN;
DROP FUNCTION perennial_limit_wait_cycle();
DROP TABLE perennial_workflow_version_waits;
ALTER TABLE perennial_task_names DROP CONSTRAINT perennial_task_names_run_limit_shape,
    ADD CONSTRAINT perennial_task_names_run_limit_shape CHECK (
        (run_limit_id IS NULL) = (run_limit_scope IS NULL) AND (run_limit_scope IS NULL OR (run_limit_scope IN (1, 2) AND kind = 1)));
ALTER TABLE perennial_workflow_versions DROP CONSTRAINT perennial_workflow_versions_run_limit_shape,
    ADD CONSTRAINT perennial_workflow_versions_run_limit_shape CHECK (
        (run_limit_id IS NULL) = (run_limit_scope IS NULL) AND (run_limit_scope IS NULL OR run_limit_scope IN (1, 2)));
SELECT alt_case('no creating-run scope', 'REFUSE perennial_task_names_run_limit_shape',
    $q$INSERT INTO perennial_task_names VALUES (901, 1, 1, 1, 1, 1, 1, 3, 'alt.scope3', 1)$q$);
SELECT alt_case('no wait edges', 'REFUSE undefined:perennial_workflow_version_waits',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (1, 1, 1, 1)$q$);
ROLLBACK;

-- removed: the alternative of 1 cases
SELECT 'ALTREMOVED | the exclusive lease is out of the core | cases=1';
-- ---- no client lock bound, three class-53 causes, batches_at_once; the alternative keeps a client bound ----
-- (the client bound and the merged cause are client constants: the only data delta is the declared value)
BEGIN;
ALTER TABLE perennial_cluster_settings DROP CONSTRAINT perennial_cluster_settings_batches_range, DROP COLUMN batches_at_once;
SELECT alt_case('no batches_at_once', 'REFUSE undefined:batches_at_once',
    $q$INSERT INTO perennial_cluster_settings (batches_at_once) VALUES (1)$q$);
ROLLBACK;

-- ---- the run limit facts of a task name are fixed; the alternative changes them in place, with a history ----
BEGIN;
CREATE TABLE perennial_task_name_limit_history (
    task_name_id integer NOT NULL,
    registered_at timestamptz NOT NULL,   -- the registration that wrote these facts
    run_limit_id integer NULL,
    run_limit_scope smallint NULL,
    CONSTRAINT perennial_task_name_limit_history_pkey PRIMARY KEY (task_name_id, registered_at),
    CONSTRAINT perennial_task_name_limit_history_shape CHECK (
        (run_limit_id IS NULL) = (run_limit_scope IS NULL) AND (run_limit_scope IS NULL OR run_limit_scope IN (1, 2, 3)))
);
SELECT alt_case('a history row of an earlier limit of a task name (kept in the cycle check while a run can carry it)', 'ACCEPT',
    $q$INSERT INTO perennial_task_name_limit_history VALUES (1, now(), 1, 1)$q$);
SELECT alt_case('a history row with a limit and no scope', 'REFUSE perennial_task_name_limit_history_shape',
    $q$INSERT INTO perennial_task_name_limit_history VALUES (1, now(), 1, NULL)$q$);
ROLLBACK;

-- ---- one quarantine reason for a deployment cause; the alternative has one reason per cause (14 to 19) and moves
-- the end-wait reason to 20 ----
BEGIN;
ALTER TABLE perennial_workflow_runs DROP CONSTRAINT perennial_workflow_runs_quarantine_by_state,
    ADD CONSTRAINT perennial_workflow_runs_quarantine_by_state CHECK (
        ((state = 3 AND quarantine_reason IS NOT NULL AND quarantine_reason BETWEEN 1 AND 20)
         OR (state IN (5, 11) AND quarantine_reason IS NOT NULL AND quarantine_reason IN (4, 7, 9))
         OR (state NOT IN (3, 5, 11) AND quarantine_reason IS NULL))
        AND (quarantine_reason IS NULL) = (quarantine_detail IS NULL)
        AND (quarantine_reason IS NULL) = (quarantine_event_seq IS NULL)
        AND (quarantine_reason IS NULL) = (quarantined_at IS NULL));
ALTER TABLE perennial_workflow_run_quarantines DROP CONSTRAINT perennial_workflow_run_quarantines_reason_known,
    ADD CONSTRAINT perennial_workflow_run_quarantines_reason_known CHECK (quarantine_reason BETWEEN 1 AND 20);
ALTER TABLE perennial_workflow_run_events DROP CONSTRAINT perennial_workflow_run_events_code_by_kind,
    ADD CONSTRAINT perennial_workflow_run_events_code_by_kind CHECK (
        (kind <> 1 OR (code IS NOT NULL AND code IN (1, 3, 4, 5, 7, 8, 9, 10, 11, 13, 18, 19, 20, 21, 22)))
        AND (kind <> 2 OR (code IS NOT NULL AND code BETWEEN 1 AND 20)));
SELECT alt_case('a quarantine row of reason 19 (one reason per deployment cause)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:01+00', 1, 1, 19, 3)$q$);
SELECT alt_case('reason 21 (unknown)', 'REFUSE perennial_workflow_run_quarantines_reason_known',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:01+00', 1, 1, 21, 3)$q$);
ROLLBACK;

-- ---- three sibling codes; the alternative keeps one code per timer with a "waited for a limit place" fact ----
BEGIN;
ALTER TABLE perennial_task_run_ends ADD COLUMN waited_for_limit_place boolean NULL,
    ADD CONSTRAINT perennial_task_run_ends_waited_by_expiry CHECK ((ended_by = 5) = (waited_for_limit_place IS NOT NULL));
ALTER TABLE perennial_workflow_run_events DROP CONSTRAINT perennial_workflow_run_events_code_by_kind,
    ADD CONSTRAINT perennial_workflow_run_events_code_by_kind CHECK (
        (kind <> 1 OR (code IS NOT NULL AND code BETWEEN 1 AND 20))  -- the causes with no 21 and 22
        AND (kind <> 2 OR (code IS NOT NULL AND code BETWEEN 1 AND 16)));
SELECT alt_case('no cause 21 (the run deadline while waiting has the cause 13 and a fact in its data)', 'REFUSE perennial_workflow_run_events_code_by_kind',
    $q$INSERT INTO perennial_workflow_run_events VALUES (uuidv7(), 1, now(), NULL, 1, 21, 3, NULL, NULL)$q$);
ROLLBACK;

-- ---- change waits on task runs and workflow runs; the
-- alternative names workflow runs only (the end batch writes no notice) ----
BEGIN;
ALTER TABLE perennial_run_change_waiters DROP CONSTRAINT perennial_run_change_waiters_kind,
    ADD CONSTRAINT perennial_run_change_waiters_kind CHECK (target_kind = 2);
ALTER TABLE perennial_run_change_notices DROP CONSTRAINT perennial_run_change_notices_kind,
    ADD CONSTRAINT perennial_run_change_notices_kind CHECK (target_kind = 2);
SELECT alt_case('no waiter of a task run', 'REFUSE perennial_run_change_waiters_kind',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 1, 0, NULL, NULL, 3, 1, 1)$q$);
SELECT alt_case('a waiter of a workflow run', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 1, 0, NULL, NULL, 3, 2, 1)$q$);
ROLLBACK;

-- ---- the reply record; the alternative is the composed request run (no reply table, no sender of a signal,
-- no step kind 23, no inbox kind 6) ----
BEGIN;
DROP TABLE perennial_workflow_run_signal_replies;
ALTER TABLE perennial_workflow_run_signals DROP CONSTRAINT perennial_workflow_run_signals_sent_by_pair,
    DROP COLUMN sent_by_workflow_run_id, DROP COLUMN sent_by_step_seq;
ALTER TABLE perennial_workflow_run_steps DROP CONSTRAINT perennial_workflow_run_steps_kind_known,
    ADD CONSTRAINT perennial_workflow_run_steps_kind_known CHECK (
        kind BETWEEN 1 AND 9 OR kind BETWEEN 11 AND 19);  -- kinds with no reply step (10)
SELECT alt_case('no reply table', 'REFUSE undefined:perennial_workflow_run_signal_replies',
    $q$INSERT INTO perennial_workflow_run_signal_replies (workflow_run_id) VALUES (uuidv7())$q$);
SELECT alt_case('no reply step (kind 10; 23)', 'REFUSE perennial_workflow_run_steps_kind_known',
    $q$INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, retention_class_id, kind, state, segment, started_at, ended_at, ended_rank, span_id, wake_up_span_id) VALUES (uuidv7(), 1, 3, 10, 4, 1, now(), now(), 1, perennial_mint_span_id(), perennial_mint_span_id())$q$);
ROLLBACK;

-- ---- the claim gate with the snapshot rule; alternative A: an exact gate (every claim locks the queue's gate
-- row FOR SHARE; a pause takes it FOR UPDATE and waits for the claims in flight); alternative B: no gate ----
BEGIN;
DROP TABLE perennial_queue_pauses;
CREATE TABLE perennial_queue_gates (
    queue_id smallint NOT NULL,
    paused_command_id uuid NULL,          -- the pause command; NULL: open
    CONSTRAINT perennial_queue_gates_pkey PRIMARY KEY (queue_id)
) WITH (fillfactor = 50);
SELECT alt_case('A: the gate row of a queue (locked FOR SHARE by every claim statement)', 'ACCEPT',
    $q$INSERT INTO perennial_queue_gates VALUES (1, NULL)$q$);
ROLLBACK;
BEGIN;
DROP TABLE perennial_queue_pauses;
ALTER TABLE perennial_operator_commands DROP CONSTRAINT perennial_operator_commands_answer_by_kind,
    ADD CONSTRAINT perennial_operator_commands_answer_by_kind CHECK (
        (kind BETWEEN 1 AND 5 AND answer = 1) OR (kind = 9 AND answer IN (1, 2))
        OR (kind IN (10, 12, 16) AND answer = 3 AND answer_detail IS NOT NULL)
        OR (kind IN (11, 13, 14, 15, 19, 20, 21, 22) AND answer = 1));
SELECT alt_case('B: no queue pause command (kind 17)', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 17, 1, NULL, 'r')$q$);
ROLLBACK;

-- ---- max_open is an operational fact changed by a command; alternative B: fixed in the limit's definition (no
-- growth rows, no command kind 19); alternative A (the newest registration wins) keeps the growth rows and drops kind 19 --
BEGIN;
DROP TABLE perennial_run_limit_growths;
ALTER TABLE perennial_operator_commands DROP CONSTRAINT perennial_operator_commands_answer_by_kind,
    ADD CONSTRAINT perennial_operator_commands_answer_by_kind CHECK (
        (kind BETWEEN 1 AND 5 AND answer = 1) OR (kind = 9 AND answer IN (1, 2))
        OR (kind IN (10, 12, 16) AND answer = 3 AND answer_detail IS NOT NULL)
        OR (kind IN (11, 13, 14, 15, 17, 18, 20, 21, 22) AND answer = 1));
SELECT alt_case('B: no growth rows', 'REFUSE undefined:perennial_run_limit_growths',
    $q$INSERT INTO perennial_run_limit_growths (run_limit_id) VALUES (1)$q$);
SELECT alt_case('B: no run limit change command (kind 19)', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 19, 1, NULL, 'r')$q$);
ROLLBACK;

-- removed: the alternative of and 3 cases
SELECT 'ALTREMOVED and | schedules owned by the code or by data | cases=3';
-- ---- retention up to 18,250 days with wider leaves; the released form: 1 to 1,825 days, 1-day leaves ----
BEGIN;
ALTER TABLE perennial_retention_classes DROP CONSTRAINT perennial_retention_classes_shape_by_kind, DROP COLUMN leaf_days,
    ADD CONSTRAINT perennial_retention_classes_shape_by_kind CHECK (
        (kind = 1 AND period_days IS NOT NULL AND period_days BETWEEN 1 AND 1825) OR (kind = 2 AND period_days IS NULL));
SELECT alt_case('1,826 days refused (released MAX_RETENTION_DAYS 1,825)', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (71, 2, 1, 1826)$q$);
SELECT alt_case('1,825 days accepted', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (72, 2, 1, 1825)$q$);
ROLLBACK;

-- ---- match keys on signals and signal waits; the alternative has no routing (no match key columns; the
-- buffered index) ----
BEGIN;
DROP INDEX perennial_workflow_run_signals_buffered;
ALTER TABLE perennial_workflow_run_signals DROP CONSTRAINT perennial_workflow_run_signals_match_key_pair,
    DROP COLUMN match_key_digest, DROP COLUMN match_key_text;
CREATE INDEX perennial_workflow_run_signals_buffered ON perennial_workflow_run_signals
    (workflow_run_id, signal_name_id, signal_seq) WHERE consumed_by_step_seq IS NULL;
ALTER TABLE perennial_workflow_run_steps DROP CONSTRAINT perennial_workflow_run_steps_match_keys,
    DROP COLUMN signal_match_key_digests;
SELECT alt_case('no match key on a signal', 'REFUSE undefined:match_key_text',
    $q$INSERT INTO perennial_workflow_run_signals (match_key_text) VALUES ('k')$q$);
ROLLBACK;

-- removed: the alternative of 2 cases
SELECT 'ALTREMOVED | live output kept as ordered history | cases=2';
-- The alternatives of the with a DDL delta ( of prints the same
-- statements), each in a transaction that rolls back, on (test suite; appended by
-- to the alternatives on ). Each case prints "CHECK ok <label>" or stops.
CREATE TABLE perennial_task_runs_c1 PARTITION OF perennial_task_runs FOR VALUES IN (1);
-- A workflow run with its NOT NULL columns: a durable function (form 2) or a graph (form 1); limited or not; a deadline
-- and an end window as SQL literals. The paused_at of the alternative above stays NULL (state 1).
CREATE FUNCTION alt56_run(p_form int, p_limited boolean, p_deadline text DEFAULT 'NULL', p_window text DEFAULT 'NULL')
RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, started_at, due_at, deadline, end_window_ends_at, workflow_version_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, retention_class_id, input, run_trace_id, run_span_id, run_limit_id, limit_key_digest, state_change_seq)
    SELECT u, u, u, now(), now(), %s, %s, 2, 0, 0, 1, %s, %s, 1, %s, 0, 1, 0, 0, 1, %s, 1, 3, '\x00', perennial_mint_trace_id(), perennial_mint_span_id(), %s, %s, 1
    FROM (SELECT uuidv7() AS u) s$f$,
    p_deadline, p_window, CASE WHEN p_form = 2 THEN '1' ELSE 'NULL' END, CASE WHEN p_form = 2 THEN '0' ELSE 'NULL' END,
    p_form, CASE WHEN p_form = 1 THEN '2' ELSE 'NULL' END, CASE WHEN p_limited THEN '1' ELSE 'NULL' END,
    CASE WHEN p_limited THEN 'uuidv7()' ELSE 'NULL' END)
$$;
-- A durable wait step (kind 13 or 14, started) with extra columns.
CREATE FUNCTION alt56_wait(p_cols text, p_vals text) RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, retention_class_id, kind, state, segment,
    started_at, %s, span_id, wake_up_span_id) VALUES (uuidv7(), 1, 3, 13, 3, 1, now(), %s, perennial_mint_span_id(), perennial_mint_span_id())$f$, p_cols, p_vals)
$$;
-- A plain task run with extra columns.
CREATE FUNCTION alt56_task_run(p_cols text, p_vals text) RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input, %s) VALUES (uuidv7(), uuidv7(), now(), now(), 1, 1, 1, 50, 3, 1, 1, 1, '\x00', %s)$f$, p_cols, p_vals)
$$;

-- ---- a required until on every wait that names a signal or another run; the alternative is a required finite
-- run deadline for every limited workflow run (open-ended limited runs go; the cycle still forms and then expires) ----
BEGIN;
ALTER TABLE perennial_workflow_run_steps DROP CONSTRAINT perennial_workflow_run_steps_outside_wait_bounded;
ALTER TABLE perennial_workflow_runs ADD CONSTRAINT perennial_workflow_runs_limited_deadline CHECK (
    run_limit_id IS NULL OR deadline IS NOT NULL);
SELECT alt_case('a wait on a signal with no until', 'ACCEPT', alt56_wait('signal_name_ids', $x$'{7}'$x$));
SELECT alt_case('a limited run with no deadline', 'REFUSE perennial_workflow_runs_limited_deadline', alt56_run(2, true));
SELECT alt_case('a limited run with a deadline', 'ACCEPT', alt56_run(2, true, $x$now() + interval '1 day'$x$));
ROLLBACK;

-- ---- the code seeds max_open (initial_max_open) and the command changes it; the alternative: the
-- newest registration wins and the command goes (the growth rows stay for a registration that raises it) ----
BEGIN;
ALTER TABLE perennial_operator_commands DROP CONSTRAINT perennial_operator_commands_answer_by_kind,
    ADD CONSTRAINT perennial_operator_commands_answer_by_kind CHECK (
        (kind BETWEEN 1 AND 5 AND answer = 1) OR (kind = 9 AND answer IN (1, 2))
        OR (kind IN (10, 12, 16) AND answer = 3 AND answer_detail IS NOT NULL)
        OR (kind IN (6, 7, 8, 11, 13, 14, 15, 17, 18, 20) AND answer = 1));  -- kinds
SELECT alt_case('no run limit change command (kind 19)', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 19, 1, NULL, 'r')$q$);
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, when_full, name, initial_max_open) VALUES (1, 1, NULL, 1, 'alt.limit', 1);  -- the run limit of the growth row (registry foreign key)
SELECT alt_case('the growth row of a registration that raises max_open stays', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_growths VALUES (1, uuidv7(), NULL)$q$);
ROLLBACK;

-- ---- the ChangeOf family (end, state, one published value, reply); the alternative: end and reply only (a read
-- loop, now an edge, for the rest) ----
BEGIN;
ALTER TABLE perennial_run_change_waiters DROP CONSTRAINT perennial_run_change_waiters_fact_shape,
    ADD CONSTRAINT perennial_run_change_waiters_fact_shape CHECK (
        fact_kind = 1 AND value_name_id = 0 AND seen_state_change_seq IS NULL
        AND seen_publish_count IS NULL);  -- the token of a task run's published value
ALTER TABLE perennial_run_change_notices DROP CONSTRAINT perennial_run_change_notices_fact,
    ADD CONSTRAINT perennial_run_change_notices_fact CHECK (fact_kind = 1 AND value_name_id = 0);
ALTER TABLE perennial_workflow_run_steps DROP CONSTRAINT perennial_workflow_run_steps_change_members,
    DROP COLUMN change_fact_kinds, DROP COLUMN change_value_name_ids;
ALTER TABLE perennial_workflow_run_steps ADD CONSTRAINT perennial_workflow_run_steps_change_members CHECK (
    change_target_ids IS NULL
    OR (kind IN (13, 14) AND array_ndims(change_target_ids) = 1 AND array_lower(change_target_ids, 1) = 1
        AND cardinality(change_target_ids) BETWEEN 1 AND 10000 AND array_position(change_target_ids, NULL) IS NULL));
SELECT alt_case('no waiter of a state change (fact 2)', 'REFUSE perennial_run_change_waiters_fact_shape',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 0, 1, NULL, 3, 2, 2)$q$);
SELECT alt_case('an end waiter (fact 1)', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 0, NULL, NULL, 3, 2, 1)$q$);
SELECT alt_case('no fact list on a wait', 'REFUSE undefined:change_fact_kinds',
    $q$INSERT INTO perennial_workflow_run_steps (change_fact_kinds) VALUES ('{1}')$q$);
ROLLBACK;

-- ---- recorded commands from durable code and commands on the no-wait app; the alternative closes the full-app
-- path only (no command from a run: no issuer columns, no step kind 24, no ended_by 7, no pause reason 4) ----
BEGIN;
ALTER TABLE perennial_operator_commands DROP CONSTRAINT perennial_operator_commands_issuer,
    DROP COLUMN issued_by_run_id, DROP COLUMN issued_by_step_seq;
ALTER TABLE perennial_workflow_run_steps DROP CONSTRAINT perennial_workflow_run_steps_kind_known,
    ADD CONSTRAINT perennial_workflow_run_steps_kind_known CHECK (
        kind BETWEEN 1 AND 6 OR kind BETWEEN 8 AND 19);  -- kinds with no recorded command (7)
CREATE TABLE perennial_task_run_ends_c1 PARTITION OF perennial_task_run_ends FOR VALUES IN (1);
ALTER TABLE perennial_task_run_ends DROP CONSTRAINT perennial_task_run_ends_ended_by_known,
    ADD CONSTRAINT perennial_task_run_ends_ended_by_known CHECK (ended_by IN (1, 2, 3, 4, 5, 6, 8));  -- no 7
SELECT alt_case('no issuing run on a command row', 'REFUSE undefined:issued_by_run_id',
    $q$INSERT INTO perennial_operator_commands (issued_by_run_id) VALUES (uuidv7())$q$);
SELECT alt_case('no recorded command step (kind 7; 24)', 'REFUSE perennial_workflow_run_steps_kind_known',
    $q$INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, retention_class_id, kind, state, segment,
       started_at, ended_at, ended_rank, target_workflow_run_id, span_id, wake_up_span_id) VALUES (uuidv7(), 1, 3, 7, 4, 1, now(), now(), 1, uuidv7(), perennial_mint_span_id(), perennial_mint_span_id())$q$);
SELECT alt_case('no task run end cancelled by a run (ended_by 7)', 'REFUSE perennial_task_run_ends_ended_by_known',
    $q$INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, error_code_id, task_name_id, outcome, ended_by,
       retention_class_id, origin) VALUES (uuidv7(), 1, now(), 1, 1, 3, 7, 1, 1)$q$);
ROLLBACK;

-- removed: the alternative of 1 cases
SELECT 'ALTREMOVED | no index of LiveTaskRuns | cases=1';
-- ---- "never used" and "expired" are one fact (NoKeyRow); the alternative keeps a tombstone for a declared
-- period, inside which the two answers differ (one more table and sweep) ----
BEGIN;
CREATE TABLE perennial_idempotency_key_tombstones (
    key_digest uuid NOT NULL,
    deleted_at timestamptz NOT NULL,
    CONSTRAINT perennial_idempotency_key_tombstones_pkey PRIMARY KEY (key_digest)
) WITH (fillfactor = 100);
CREATE INDEX perennial_idempotency_key_tombstones_expiry ON perennial_idempotency_key_tombstones (deleted_at);
SELECT alt_case('a tombstone of a swept key', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_key_tombstones VALUES (uuidv7(), now())$q$);
ROLLBACK;

-- removed: the alternative of 3 cases
SELECT 'ALTREMOVED | one key window | cases=3';
-- removed: the alternative of 2 cases
SELECT 'ALTREMOVED | one key window | cases=2';
-- ---- the replay-checked move_to_version command; the alternative is composition only (a signal and a seam in
-- the old code: no pending move, no command kind 23, no inbox command 12) ----
BEGIN;
ALTER TABLE perennial_workflow_runs DROP CONSTRAINT perennial_workflow_runs_pending_move, DROP COLUMN pending_version_id;
ALTER TABLE perennial_workflow_run_inbox DROP CONSTRAINT perennial_workflow_run_inbox_shape_by_kind,
    ADD CONSTRAINT perennial_workflow_run_inbox_shape_by_kind CHECK (
        (kind = 1 AND step_seq IS NOT NULL AND outcome_kind IS NOT NULL AND outcome_kind IN (1, 2, 3)
            AND signal_seq IS NULL AND command IS NULL AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 2 AND signal_seq IS NOT NULL AND step_seq IS NULL AND outcome_kind IS NULL AND command IS NULL
            AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 3 AND step_seq IS NOT NULL AND outcome_kind IS NOT NULL AND outcome_kind IN (1, 2)
            AND signal_seq IS NULL AND command IS NULL AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 4 AND command IS NOT NULL AND command IN (1, 2, 3, 4, 5, 7, 8) AND step_seq IS NULL
            AND outcome_kind IS NULL AND signal_seq IS NULL AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 5 AND other_run_id IS NOT NULL AND fact_kind IS NOT NULL AND fact_kind IN (1, 2, 3)
            AND step_seq IS NULL AND outcome_kind IS NULL AND signal_seq IS NULL AND command IS NULL)
        OR (kind = 6 AND other_run_id IS NOT NULL AND signal_seq IS NOT NULL AND step_seq IS NULL
            AND outcome_kind IS NULL AND command IS NULL AND fact_kind IS NULL));
SELECT alt_case('no pending move on a run', 'REFUSE undefined:pending_version_id',
    $q$INSERT INTO perennial_workflow_runs (pending_version_id) VALUES (3)$q$);
SELECT alt_case('no inbox command 6', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 6, NULL, NULL)$q$);
ROLLBACK;

-- ---- erasure by key destruction in the codec (no DDL); the alternative is a native erase command with an erase
-- pass: erased_at on task runs and workflow runs, and an update of every value column of the tree by its id range ----
BEGIN;
ALTER TABLE perennial_task_runs ADD COLUMN erased_at timestamptz NULL;
ALTER TABLE perennial_workflow_runs ADD COLUMN erased_at timestamptz NULL;
SELECT alt_case('an erased task run (its input set to the erased marker)', 'ACCEPT',
    alt56_task_run('erased_at', 'now()'));
SELECT alt_case('an erased workflow run', 'ACCEPT',
    replace(replace(alt56_run(2, false), 'limit_key_digest, state_change_seq)', 'limit_key_digest, state_change_seq, erased_at)'),
            ' FROM (SELECT uuidv7() AS u) s', ', now() FROM (SELECT uuidv7() AS u) s'));
ROLLBACK;

-- ---- every statement reads time through perennial_now and perennial_clock_timestamp; the alternative is a test
-- runtime with no clock control (the functions go; statements read now and clock_timestamp) ----
BEGIN;
DROP FUNCTION perennial_now();
DROP FUNCTION perennial_clock_timestamp();
SELECT alt_case('no clock function', 'ACCEPT',
    $q$DO $d$ BEGIN IF to_regprocedure('perennial_now()') IS NOT NULL OR to_regprocedure('perennial_clock_timestamp()') IS NOT NULL
        THEN RAISE check_violation USING CONSTRAINT = 'clock_function_left'; END IF; END $d$$q$);
ROLLBACK;

-- removed: the alternative of 3 cases
SELECT 'ALTREMOVED | the end request is one built-in signal | cases=3';
-- ---- a task run deadline has a scope; the alternative is one deadline before every attempt (released) ----
BEGIN;
ALTER TABLE perennial_task_runs DROP CONSTRAINT perennial_task_runs_deadline_scope, DROP COLUMN deadline_scope;
SELECT alt_case('no deadline scope', 'REFUSE undefined:deadline_scope',
    alt56_task_run('deadline_scope', '1'));
SELECT alt_case('a deadline alone', 'ACCEPT', alt56_task_run('deadline', $x$now() + interval '1 hour'$x$));
ROLLBACK;

-- ---- key texts and match key texts are the codec's bytes (bytea, 1 to 1,024 stored bytes); the alternative:
-- text of 1 to 255 bytes, outside the codec (a key text is then not erased with its run tree) ----
BEGIN;
ALTER TABLE perennial_task_runs DROP CONSTRAINT perennial_task_runs_key_text_pair;
ALTER TABLE perennial_task_runs ALTER COLUMN key_text TYPE text USING convert_from(key_text, 'UTF8');
ALTER TABLE perennial_task_runs ADD CONSTRAINT perennial_task_runs_key_text_pair CHECK (
    (key_text IS NULL) = (key_digest IS NULL) AND (key_text IS NULL OR octet_length(key_text) BETWEEN 1 AND 255));
SELECT alt_case('a key text of 256 bytes', 'REFUSE perennial_task_runs_key_text_pair',
    alt56_task_run('key_digest, key_text', $x$uuidv7(), repeat('k', 256)$x$));
SELECT alt_case('a key text of 255 bytes of text', 'ACCEPT',
    alt56_task_run('key_digest, key_text', $x$uuidv7(), repeat('k', 255)$x$));
ROLLBACK;
\echo 'ALTERNATIVES baseline DONE'
