-- The perennial_now proof on the statements (test suite, written by from
-- plans_equiv_v56.sql with the statement edits of plans_v57.sql; plan_56 holds the form, plan_55 the form
-- with now and clock_timestamp). plans_equiv_v56.sql:
-- The perennial_now proof (attack item test suite).
-- Every statement of plans_v56.sql is planned twice in one session, on one schema with one set of statistics: as
-- written (it reads perennial_now and perennial_clock_timestamp) and in its form (now and
-- clock_timestamp). EXPLAIN (GENERIC_PLAN, COSTS OFF) gives the plan text that a worker session with
-- plan_cache_mode = force_generic_plan builds. With the production bodies the planner inlines both functions, so the
-- two texts must be byte-equal. Both phases of plans_v56.sql run (empty tables, the mix after ANALYZE). After them, the
-- test body of the clock ( form: now plus the offset of perennial_test_clock) is
-- installed and four due scans are planned again: each keeps an index condition. Lines: PLANEQUIV equal|DIFF...;
-- PLANEQUIVSUM statements=N equal=M; TESTCLOCK <label> index_cond=<condition>.
CREATE TABLE plan_results (n serial, phase text, label text, expected text, got text, ok boolean);
CREATE TABLE plan_removed (n serial, phase text, label text, decision text);
CREATE FUNCTION bench_removed(p_phase text, p_label text, p_decision text) RETURNS void LANGUAGE sql AS $r$
INSERT INTO plan_removed (phase, label, decision) VALUES (p_phase, p_label, p_decision)
$r$;
CREATE TABLE plan_equiv (n serial, phase text, label text, equal boolean, plan_56 text, plan_55 text);
CREATE FUNCTION bench_plan_text(p_sql text) RETURNS text LANGUAGE plpgsql AS $t$
DECLARE r record; v text := '';
BEGIN
    FOR r IN EXECUTE 'EXPLAIN (GENERIC_PLAN, COSTS OFF) ' || p_sql LOOP
        v := v || r."QUERY PLAN" || E'\n';
    END LOOP;
    RETURN v;
END $t$;
CREATE FUNCTION bench_plan(p_phase text, p_label text, p_expected text, p_sql text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v56 text; v55 text; s55 text;
BEGIN
    p_sql := replace(p_sql, '_@D', '_' || to_char((now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD') || '');
    s55 := replace(replace(p_sql, 'perennial_now()', 'now()'), 'perennial_clock_timestamp()', 'clock_timestamp()');
    v56 := bench_plan_text(p_sql);
    v55 := bench_plan_text(s55);
    INSERT INTO plan_equiv (phase, label, equal, plan_56, plan_55) VALUES (p_phase, p_label, v56 = v55, v56, v55);
END $$;

CREATE FUNCTION bench_plan_custom(p_phase text, p_label text, p_expected text, p_sql text) RETURNS void
LANGUAGE plpgsql AS $c$ BEGIN PERFORM bench_plan(p_phase, p_label || ' (custom-plan statement, generic text)', p_expected, p_sql); END $c$;
CREATE FUNCTION bench_all_plans(p_phase text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM bench_plan(p_phase, 'attempt take with the claim gate', 'perennial_attempt_queue_claim',
        $q$SELECT e.task_run_id FROM perennial_attempt_queue e
           WHERE e.route_id = $1 AND e.priority = $2
             AND NOT EXISTS (SELECT 1 FROM perennial_queue_pauses qp WHERE qp.queue_id = $3::smallint)
             AND e.claimed_at IS NULL AND e.parked_at IS NULL AND e.due_at <= perennial_now()
             AND (e.deadline IS NULL OR e.deadline > perennial_now())
           ORDER BY e.due_at, e.task_run_id LIMIT 10 FOR UPDATE SKIP LOCKED$q$);
    PERFORM bench_plan(p_phase, 'attempt begin (fence, with due_at)', 'perennial_attempt_queue_pkey',
        $q$UPDATE perennial_attempt_queue e SET state = 3, begun_at = greatest(perennial_now(), e.claimed_at)
           WHERE e.task_run_id = ANY ($1::uuid[]) AND e.claim_generation = $2 AND e.worker_id = $3
             AND e.state = 2 AND e.lease_until > perennial_now() AND e.due_at <= perennial_now()
             AND (e.deadline IS NULL OR e.deadline > perennial_clock_timestamp())$q$);
    PERFORM bench_plan(p_phase, 'attempt end (fenced delete)', 'perennial_attempt_queue_pkey',
        $q$DELETE FROM perennial_attempt_queue e
           WHERE e.task_run_id = ANY ($1::uuid[]) AND e.claim_generation = $2 AND e.worker_id = $3
             AND e.state = 3$q$);
    PERFORM bench_plan(p_phase, 'attempt release (fence)', 'perennial_attempt_queue_pkey',
        $q$SELECT task_run_id FROM perennial_attempt_queue
           WHERE task_run_id = $1 AND claim_generation = $2 AND state = 2 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'lease renewal of probation work (fence)', 'perennial_attempt_queue_pkey',
        $q$UPDATE perennial_attempt_queue e SET lease_until = greatest(perennial_now(), e.claimed_at) + interval '60 seconds'
           WHERE e.task_run_id = ANY ($1::uuid[]) AND e.claim_generation = $2 AND e.worker_id = $3
             AND e.state = 2 AND e.lease_until > perennial_now()$q$);
    PERFORM bench_plan(p_phase, 'the publish fence of a begun entry', 'perennial_attempt_queue_pkey',
        $q$SELECT 1 FROM perennial_attempt_queue WHERE task_run_id = $1 AND claim_generation = $2
           AND state = 3 FOR NO KEY UPDATE$q$);
    PERFORM bench_plan(p_phase, 'lease expiry pass read', 'perennial_attempt_queue_lease',
        $q$SELECT e.task_run_id, e.lease_until, e.state FROM perennial_attempt_queue e
           WHERE e.claimed_at IS NOT NULL AND e.lease_until >= $1::timestamptz AND e.lease_until <= perennial_now()
             AND (e.lease_until, e.task_run_id) > ($1::timestamptz, $2::uuid)
           ORDER BY e.lease_until, e.task_run_id LIMIT 1000$q$);
    PERFORM bench_plan(p_phase, 'deadline pass read', 'perennial_attempt_queue_deadline',
        $q$SELECT task_run_id FROM perennial_attempt_queue
           WHERE deadline IS NOT NULL AND claimed_at IS NULL AND deadline <= perennial_now()
           ORDER BY deadline LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'lease expiry pass, the keys of its retry list', 'perennial_attempt_queue_pkey',
        $q$SELECT e.task_run_id FROM perennial_attempt_queue e
           WHERE e.task_run_id = ANY ($1::uuid[]) AND e.state = 2 AND e.lease_until <= perennial_now()
           FOR UPDATE SKIP LOCKED$q$);
    PERFORM bench_plan(p_phase, 'reaper read of a dead worker (no upper bound on the lease end)', 'perennial_attempt_queue_lease',
        $q$SELECT e.task_run_id, e.state FROM perennial_attempt_queue e
           WHERE e.claimed_at IS NOT NULL AND e.worker_id = $1
             AND e.lease_until >= $2::timestamptz AND e.lease_until <= 'infinity'::timestamptz
             AND (e.lease_until, e.task_run_id) > ($2::timestamptz, $3::uuid)
           ORDER BY e.lease_until, e.task_run_id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'reaper: dead workers not yet reaped', 'perennial_workers_unreaped',
        $q$SELECT worker_id FROM perennial_workers WHERE dead_at IS NOT NULL AND reaped_at IS NULL
           ORDER BY worker_id LIMIT 10$q$);
    PERFORM bench_plan(p_phase, 'reaper: the reaped mark (key; leads with worker_id)', 'perennial_workers_',
        $q$UPDATE perennial_workers SET reaped_at = greatest(perennial_now(), dead_at)
           WHERE worker_id = $1 AND dead_at IS NOT NULL AND reaped_at IS NULL$q$);
    PERFORM bench_plan(p_phase, 'worker beat (key; leads with worker_id)', 'perennial_workers_',
        $q$UPDATE perennial_workers SET beat_count = $2, alive_at = perennial_now() WHERE worker_id = $1 AND dead_at IS NULL$q$);
    PERFORM bench_plan(p_phase, 'claim: the worker row FOR SHARE (key)', 'perennial_workers_',
        $q$SELECT worker_id FROM perennial_workers WHERE worker_id = $1 AND dead_at IS NULL FOR SHARE$q$);
    PERFORM bench_plan(p_phase, 'wake-up take with the claim gate (claimed_at IS NULL AND parked_at IS NULL)', 'perennial_wake_up_queue_claim',
        $q$SELECT e.workflow_run_id FROM perennial_wake_up_queue e
           WHERE e.route_id = $1 AND e.priority = $2 AND e.claimed_at IS NULL AND e.parked_at IS NULL
             AND NOT EXISTS (SELECT 1 FROM perennial_queue_pauses qp WHERE qp.queue_id = $3::smallint)
             AND e.due_at <= perennial_now()
           ORDER BY e.due_at, e.workflow_run_id LIMIT 4 FOR UPDATE SKIP LOCKED$q$);
    PERFORM bench_plan(p_phase, 'wake-up entry fence', 'perennial_wake_up_queue_pkey',
        $q$SELECT queue_stripe FROM perennial_wake_up_queue
           WHERE workflow_run_id = $1 AND claim_generation = $2 AND state = 2 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'waker pull-forward read', 'perennial_wake_up_queue_pkey',
        $q$SELECT workflow_run_id FROM perennial_wake_up_queue
           WHERE workflow_run_id = $1 AND state = 1 AND due_at > perennial_now() FOR UPDATE SKIP LOCKED$q$);
    PERFORM bench_plan(p_phase, 'reconciliation: claimed wake-ups of a worker', 'perennial_wake_up_queue_claimed_by_worker',
        $q$SELECT workflow_run_id FROM perennial_wake_up_queue WHERE worker_id = $1$q$);
    PERFORM bench_plan(p_phase, 'workflow run fence', 'pkey',
        $q$SELECT state FROM perennial_workflow_runs_c3_@D
           WHERE id = $1 AND retention_class_id = 3 AND wake_up_generation = $2 AND wake_up_state = 2 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'workflow run command CAS', 'pkey',
        $q$UPDATE perennial_workflow_runs_c3_@D SET state = 1, pause_reason = NULL
           WHERE id = $1 AND retention_class_id = 3 AND state = ANY ($2::smallint[])$q$);
    PERFORM bench_plan(p_phase, 'end E1 CAS', 'pkey',
        $q$UPDATE perennial_workflow_runs_c3_@D SET state = 7, ended_at = perennial_now(), wake_up_state = 1, wake_up_span_id = NULL, wake_up_began_at = NULL,
               wake_up_worker_id = NULL
           WHERE id = $1 AND retention_class_id = 3 AND wake_up_generation = $2 AND state IN (1, 4)$q$);
    PERFORM bench_plan(p_phase, 'lease pass read, the row comparison only (rejected form; recorded, not checked)', '',
        $q$SELECT e.task_run_id, e.lease_until, e.state FROM perennial_attempt_queue e
           WHERE e.claimed_at IS NOT NULL AND (e.lease_until, e.task_run_id) > ($1::timestamptz, $2::uuid)
             AND e.lease_until <= perennial_now()
           ORDER BY e.lease_until, e.task_run_id LIMIT 1000$q$);
    PERFORM bench_plan(p_phase, 'unblock compare-and-swap (key, state, quarantine_event_seq)', 'pkey',
        $q$UPDATE perennial_workflow_runs_c3_@D SET state = 1, quarantine_reason = NULL, quarantine_detail = NULL,
               quarantine_event_seq = NULL, wake_up_crash_count = 0
           WHERE id = $1 AND retention_class_id = 3 AND state = 3 AND quarantine_event_seq = $2$q$);
    PERFORM bench_plan(p_phase, 'command row lock and the release statement''s run read (key)', 'pkey',
        $q$SELECT state, ended_at, wake_up_state, wake_up_generation, wake_up_placement FROM perennial_workflow_runs_c3_@D
           WHERE id = $1 AND retention_class_id = 3 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'close probe of a day leaf (ended_at IS NULL)', 'workflow_version_id_id_idx',
        format('SELECT EXISTS (SELECT 1 FROM %I WHERE ended_at IS NULL)',
               'perennial_workflow_runs_c3_' || to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')));
    PERFORM bench_plan(p_phase, 'attempt end (fenced delete, state 3 or 5)', 'perennial_attempt_queue_pkey',
        $q$DELETE FROM perennial_attempt_queue e
           WHERE e.task_run_id = ANY ($1::uuid[]) AND e.claim_generation = $2 AND e.worker_id = $3
             AND e.state IN (3, 5)$q$);
    PERFORM bench_plan(p_phase, 'stop request 3 -> 5 (key and state)', 'perennial_attempt_queue_pkey',
        $q$UPDATE perennial_attempt_queue e
           SET state = 5, stop_cause = 3, stop_requested_at = greatest(perennial_clock_timestamp(), e.begun_at)
           WHERE e.task_run_id = $1 AND e.state = 3$q$);
    PERFORM bench_plan(p_phase, 'stop poll of a worker (its begun attempts by key)', 'perennial_attempt_queue_pkey',
        $q$SELECT e.task_run_id, e.stop_cause, e.stop_requested_at FROM perennial_attempt_queue e
           WHERE e.task_run_id = ANY ($1::uuid[]) AND e.claim_generation = ANY ($2::bigint[])
             AND e.worker_id = $3 AND e.state = 5$q$);
    PERFORM bench_plan(p_phase, 'the publish fence of a begun or stop-requested entry', 'perennial_attempt_queue_pkey',
        $q$SELECT 1 FROM perennial_attempt_queue WHERE task_run_id = $1 AND claim_generation = $2
           AND state IN (3, 5) FOR NO KEY UPDATE$q$);
    PERFORM bench_plan(p_phase, 'reaper re-check under the row lock (key; state 2, 3 or 5)', 'perennial_attempt_queue_pkey',
        $q$SELECT task_run_id, state, stop_cause FROM perennial_attempt_queue
           WHERE task_run_id = ANY ($1::uuid[]) AND worker_id = $2 AND state IN (2, 3, 5)
           ORDER BY task_run_id FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'operator command probe (command id)', 'perennial_operator_commands_pkey',
        $q$SELECT kind, subject_id, answer, answer_detail FROM perennial_operator_commands WHERE command_id = $1$q$);
    PERFORM bench_plan(p_phase, 'operator command sweep read (oldest first, two-ended range)', 'perennial_operator_commands_applied',
        $q$SELECT command_id FROM perennial_operator_commands
           WHERE applied_at >= '-infinity' AND applied_at < $1::timestamptz ORDER BY applied_at LIMIT 1000$q$);
    PERFORM bench_plan(p_phase, 'feed reader unregister (a registry of one page; recorded, not checked)', '',
        $q$DELETE FROM perennial_feed_readers WHERE reader_id = $1$q$);
    -- the leaf of today (the one with rows in the mix) must use its primary key; the class and the day bounds are
    -- parameters, as in the input read (4.8)
    PERFORM bench_plan(p_phase, 'no-body release of a claim (fence)', 'perennial_attempt_queue_pkey',
        $q$UPDATE perennial_attempt_queue e
           SET state = 1, worker_id = NULL, claim_generation = NULL, lease_until = NULL, claimed_at = NULL,
               queue_stripe = NULL, cluster_stripe = NULL, due_at = greatest(e.due_at, perennial_now() + interval '5 seconds')
           WHERE e.task_run_id = ANY ($1::uuid[]) AND e.claim_generation = $2 AND e.worker_id = $3
             AND e.state = 2$q$);
    PERFORM bench_plan(p_phase, 'attempt take with the skip list (claim index; finding )', 'perennial_attempt_queue_claim',
        $q$SELECT e.task_run_id, e.task_name_id FROM perennial_attempt_queue e
           WHERE e.route_id = $1 AND e.priority = $2
             AND e.claimed_at IS NULL AND e.parked_at IS NULL AND e.due_at <= perennial_now()
             AND (e.deadline IS NULL OR e.deadline > perennial_now()) AND NOT coalesce(e.task_name_id = ANY ($3::integer[]), false)
           ORDER BY e.due_at, e.task_run_id LIMIT 10 FOR UPDATE SKIP LOCKED$q$);
    PERFORM bench_plan(p_phase, 'form of the skip list, task_name_id <> ALL ($3) (rejected form, finding recorded, not checked)', '',
        $q$SELECT e.task_run_id, e.task_name_id FROM perennial_attempt_queue e
           WHERE e.route_id = $1 AND e.priority = $2
             AND e.claimed_at IS NULL AND e.parked_at IS NULL AND e.due_at <= perennial_now()
             AND (e.deadline IS NULL OR e.deadline > perennial_now()) AND e.task_name_id <> ALL ($3::integer[])
           ORDER BY e.due_at, e.task_run_id LIMIT 10 FOR UPDATE SKIP LOCKED$q$);
    PERFORM bench_plan(p_phase, 'the stopped selection page (no sort)', 'workflow_version_id_state_id_idx',
        $q$SELECT id FROM perennial_workflow_runs
           WHERE workflow_version_id = $1 AND state = $2
             AND (pause_reason IS NOT NULL OR quarantine_reason IS NOT NULL)
             AND id > $3::uuid AND id < $4::uuid
           ORDER BY id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the pause facts of a paused run (event by pause_event_seq)',
        format('perennial_workflow_run_events_c3_%s_pkey', to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')),
        $q$SELECT e.kind, e.code, e.step_seq, e.data FROM perennial_workflow_run_events e
           WHERE e.retention_class_id = 3 AND e.workflow_run_id = $1 AND e.seq = $2
             AND e.workflow_run_id >= $3::uuid AND e.workflow_run_id < $4::uuid$q$);
    PERFORM bench_plan(p_phase, 'the answer read of a queued call with the sweep mark', 'perennial_caller_commands_pkey',
        $q$SELECT m.deleted_below, c.state, c.answer, c.answer_detail
           FROM perennial_sweep_marks m LEFT JOIN perennial_caller_commands c ON c.command_id = $1
           WHERE m.record_kind = 1$q$);
    PERFORM bench_plan(p_phase, 'the send''s registry read (task name row and its route; registries of one page; recorded, not checked)', '',
        $q$SELECT t.task_name_id, t.options_id, r.route_id FROM perennial_task_names t
           JOIN perennial_claim_routes r ON r.kind = 1 AND r.queue_id = coalesce($2::smallint, t.queue_id)
                AND r.execution_mode = t.execution_mode
           WHERE t.task_name_id = ANY ($1::integer[])$q$);
    PERFORM bench_plan(p_phase, 'the registry rewrite after a dead registrant (one page; recorded, not checked)', '',
        $q$UPDATE perennial_task_names SET queue_id = $2, options_id = $3, execution_mode = $4, registered_by = $5
           WHERE task_name_id = $1 AND registered_by = $6$q$);
    PERFORM bench_plan(p_phase, 'the caller command sweep with its window read in the statement (applied index)', 'perennial_caller_commands_applied',
        $q$SELECT command_id FROM perennial_caller_commands
           WHERE applied_at >= '-infinity' AND applied_at < perennial_now() - make_interval(days =>
                 (SELECT request_record_days FROM perennial_cluster_settings))
           ORDER BY applied_at LIMIT 1000$q$);
    -- the keyed statements and the list statements of the primitives turn (plans_v53_part.sql, inserted by
    -- at the end of bench_all_plans)
    PERFORM bench_plan(p_phase, 'run list OpenWorkflowRuns(AllVersionsOf) page (open index, sets and cursor)', 'workflow_version_id_id_idx',
        $q$SELECT id FROM perennial_workflow_runs
           WHERE workflow_version_id = ANY ($1::integer[]) AND ended_at IS NULL
             AND (workflow_version_id, id) > ($2::integer, $3::uuid)
           ORDER BY workflow_version_id, id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'run list StoppedWorkflowRuns page (stopped index with the predicate)', 'workflow_version_id_state_id_idx',
        $q$SELECT id, state FROM perennial_workflow_runs
           WHERE workflow_version_id = ANY ($1::integer[]) AND state = ANY ($2::smallint[])
             AND (pause_reason IS NOT NULL OR quarantine_reason IS NOT NULL)
             AND (workflow_version_id, state, id) > ($3::integer, $4::smallint, $5::uuid)
           ORDER BY workflow_version_id, state, id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'run list QuarantinedWorkflowRuns page, recorded before a position (the side table)', 'perennial_workflow_run_quarantines_pkey',
        $q$SELECT workflow_run_id, quarantine_event_seq FROM perennial_workflow_run_quarantines
           WHERE quarantine_reason = ANY ($1::smallint[]) AND workflow_version_id = ANY ($2::integer[])
             AND quarantined_at < $3::timestamptz
             AND (quarantine_reason, workflow_version_id, quarantined_at, workflow_run_id) > ($4::smallint, $5::integer, $6::timestamptz, $7::uuid)
           ORDER BY quarantine_reason, workflow_version_id, quarantined_at, workflow_run_id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the delete of a lifted quarantine (the side table, by its key)', 'perennial_workflow_run_quarantines_pkey',
        $q$DELETE FROM perennial_workflow_run_quarantines
           WHERE quarantine_reason = $1 AND workflow_version_id = $2 AND quarantined_at = $3 AND workflow_run_id = $4$q$);
    PERFORM bench_plan(p_phase, 'the per-run unblock by quarantine id (primary key; loop)', 'perennial_workflow_runs_c3',
        $q$UPDATE perennial_workflow_runs_c3_@D SET state = 1, quarantine_reason = NULL, quarantine_detail = NULL,
               quarantine_event_seq = NULL, quarantined_at = NULL, wake_up_crash_count = 0
           WHERE id = $1 AND retention_class_id = 3 AND state = ANY ('{3,5,11}'::smallint[]) AND quarantine_event_seq = $2
             AND id >= $3::uuid AND id < $4::uuid$q$);
    PERFORM bench_plan(p_phase, 'request_end, the end window of either form (primary key)', 'perennial_workflow_runs_c3',
        $q$UPDATE perennial_workflow_runs_c3_@D SET end_window_ends_at = $2
           WHERE id = $1 AND retention_class_id = 3 AND state = 1
             AND id >= $3::uuid AND id < $4::uuid$q$);
    PERFORM bench_plan(p_phase, 'the frontier fence with the end window and the pending move (primary key)', 'perennial_workflow_runs_c3',
        $q$SELECT state, open_steps, segment, end_window_ends_at, pending_version_id
           FROM perennial_workflow_runs_c3_@D
           WHERE id = $1 AND retention_class_id = 3 AND wake_up_generation = $2 AND wake_up_state = 2
             AND id >= $3::uuid AND id < $4::uuid FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'the repeat probe of an operator command with its sweep mark', 'perennial_operator_commands_pkey',
        $q$SELECT m.deleted_below, c.kind, c.subject_id, c.answer, c.answer_detail
           FROM perennial_sweep_marks m LEFT JOIN perennial_operator_commands c ON c.command_id = $1
           WHERE m.record_kind = 2$q$);
    PERFORM bench_plan(p_phase, 'the operator command sweep with request_record_days (applied index)', 'perennial_operator_commands_applied',
        $q$SELECT command_id FROM perennial_operator_commands
           WHERE applied_at >= '-infinity' AND applied_at < perennial_now() - make_interval(days =>
                 (SELECT request_record_days FROM perennial_cluster_settings))
           ORDER BY applied_at LIMIT 1000$q$);
    PERFORM bench_plan(p_phase, 'the signal matching probe of a mixed wait (inbox primary key prefix; attack )', 'perennial_workflow_run_inbox_pkey',
        $q$SELECT EXISTS (SELECT 1 FROM perennial_workflow_run_inbox
                         WHERE workflow_run_id = $1 AND kind IN (1, 3) AND step_seq = ANY ($2::integer[]))$q$);
    PERFORM bench_plan(p_phase, 'the open wait of a durable run (open waits primary key)', 'perennial_workflow_run_open_waits_pkey',
        $q$SELECT step_seq, kind, due_at FROM perennial_workflow_run_open_waits WHERE workflow_run_id = $1$q$);
    PERFORM bench_plan(p_phase, 'run list ChildWorkflowRunsOf (the parent''s steps by primary key)',
        format('perennial_workflow_run_steps_c3_%s_pkey', to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')),
        $q$SELECT step_seq, child_workflow_run_id FROM perennial_workflow_run_steps
           WHERE retention_class_id = 3 AND workflow_run_id = $1 AND kind = 4 AND step_seq > $2
             AND workflow_run_id >= $3::uuid AND workflow_run_id < $4::uuid
           ORDER BY step_seq LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'run list WaitingTaskRuns(queue) page (claim index)', 'perennial_attempt_queue_claim',
        $q$SELECT e.task_run_id FROM perennial_attempt_queue e
           WHERE e.route_id = ANY ($1::integer[]) AND e.claimed_at IS NULL AND e.parked_at IS NULL
             AND (e.route_id, e.priority, e.due_at, e.task_run_id) > ($2::integer, $3::smallint, $4::timestamptz, $5::uuid)
           ORDER BY e.route_id, e.priority, e.due_at, e.task_run_id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the probe of a hook task run by its fixed id (task runs primary key)',
        format('perennial_task_runs_c3_%s_pkey', to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')),
        $q$SELECT workflow_run_id, origin, step_seq, hook_index FROM perennial_task_runs
           WHERE retention_class_id = 3 AND id = $1 AND id >= $2::uuid AND id < $3::uuid$q$);
    PERFORM bench_plan(p_phase, 'the run hooks of a version, read by E1 (hook target ids; a registry of one page; recorded, not checked)', '',
        $q$SELECT hook_target_ids FROM perennial_workflow_versions WHERE workflow_version_id = $1$q$);
    -- the statements of the model amendments and of the data needs of API (plans_v55_part.sql,
    -- inserted by at the end of bench_all_plans, before the part)
    PERFORM bench_plan(p_phase, 'the arrival pass of attempts, due state-7 entries oldest first, a range with both ends (arrival_due index)', 'perennial_attempt_queue_arrival_due',
        $q$SELECT task_run_id, run_limit_id, limit_key_digest FROM perennial_attempt_queue
           WHERE arrives_at IS NOT NULL AND arrives_at >= $1::timestamptz AND arrives_at <= perennial_now()
           ORDER BY arrives_at, task_run_id LIMIT 64$q$);
    PERFORM bench_plan(p_phase, 'the arrival pass of wake-ups (arrival_due index)', 'perennial_wake_up_queue_arrival_due',
        $q$SELECT workflow_run_id, run_limit_id, limit_key_digest FROM perennial_wake_up_queue
           WHERE arrives_at IS NOT NULL AND arrives_at >= $1::timestamptz AND arrives_at <= perennial_now()
           ORDER BY arrives_at, workflow_run_id LIMIT 64$q$);
    PERFORM bench_plan(p_phase, 'a direct arrival probes the due state-7 attempts of its own key, under its key lock (arrival_by_key index)', 'perennial_attempt_queue_arrival_by_key',
        $q$SELECT task_run_id FROM perennial_attempt_queue
           WHERE run_limit_id = $1 AND limit_key_digest = $2 AND arrives_at IS NOT NULL
             AND arrives_at >= $3::timestamptz AND arrives_at <= perennial_now()
           ORDER BY arrives_at, task_run_id LIMIT 64 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'the change notice probe of an end batch, fact 1 (change waiters primary key)', 'perennial_run_change_waiters_pkey',
        $q$SELECT DISTINCT target_id FROM perennial_run_change_waiters WHERE target_id = ANY ($1::uuid[]) AND fact_kind = 1$q$);
    PERFORM bench_plan(p_phase, 'the change-waiter pass: the oldest notices, a range with both ends (a table of a few pages: a sequential scan at 20 rows; the oldest index at a backlog; recorded, not checked)', '',
        $q$SELECT target_id, fact_kind, value_name_id, target_kind FROM perennial_run_change_notices
           WHERE noticed_at >= $1::timestamptz AND noticed_at <= perennial_now() ORDER BY noticed_at, target_id LIMIT 16$q$);
    PERFORM bench_plan(p_phase, 'the change-waiter pass: the waiters of one target and fact, by key order (change waiters primary key)', 'perennial_run_change_waiters_pkey',
        $q$SELECT waiter_run_id, waiter_step_seq, waiter_retention_class_id, seen_state_change_seq, seen_publish_count
           FROM perennial_run_change_waiters
           WHERE target_id = $1 AND fact_kind = $2 AND value_name_id = $3 AND waiter_run_id > $4
           ORDER BY waiter_run_id LIMIT 64$q$);
    PERFORM bench_plan(p_phase, 'the waiter''s E1 deletes its own waiter rows (waiter index)', 'perennial_run_change_waiters_waiter',
        $q$DELETE FROM perennial_run_change_waiters WHERE waiter_run_id = $1$q$);
    PERFORM bench_plan(p_phase, 'the reply of one signal, the caller''s wait (replies primary key of the leaf)',
        format('perennial_workflow_run_signal_replies_c3_%s_pkey', to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')),
        $q$SELECT signal_seq, replied_at, step_seq FROM perennial_workflow_run_signal_replies
           WHERE retention_class_id = 3 AND workflow_run_id = $1 AND dedup_digest = $2
             AND workflow_run_id >= $3::uuid AND workflow_run_id < $4::uuid$q$);
    PERFORM bench_plan(p_phase, 'the pause row of a claim route''s queue (one page; recorded, not checked)', '',
        $q$SELECT 1 FROM perennial_queue_pauses WHERE queue_id = $1$q$);
    PERFORM bench_plan(p_phase, 'the grow pass: the next key of a limit that has waiters (waiters primary key)', 'perennial_run_limit_waiters_pkey',
        $q$SELECT key_digest FROM perennial_run_limit_waiters WHERE run_limit_id = $1 AND key_digest > $2
           ORDER BY key_digest LIMIT 1$q$);
    PERFORM bench_plan(p_phase, 'the due scan of a scheduler tick, a range with both ends (schedule state due index)', 'perennial_schedule_state_due',
        $q$SELECT schedule_name_id, next_fire_at FROM perennial_schedule_state
           WHERE next_fire_at >= $1::timestamptz AND next_fire_at <= perennial_now() ORDER BY next_fire_at, schedule_name_id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the oldest buffered signal of a name and a match key (buffered index, ordered by match key and seq)', 'workflow_run_id_signal_name',
        $q$SELECT signal_seq FROM perennial_workflow_run_signals
           WHERE retention_class_id = 3 AND workflow_run_id = $1 AND signal_name_id = $2 AND match_key_digest = $3
             AND consumed_by_step_seq IS NULL AND workflow_run_id >= $4::uuid AND workflow_run_id < $5::uuid
           ORDER BY match_key_digest, signal_seq LIMIT 1$q$);
    PERFORM bench_plan(p_phase, 'the oldest buffered signal of a name with no match key (buffered index, ordered by match key and seq)', 'workflow_run_id_signal_name',
        $q$SELECT signal_seq FROM perennial_workflow_run_signals
           WHERE retention_class_id = 3 AND workflow_run_id = $1 AND signal_name_id = $2 AND match_key_digest IS NULL
             AND consumed_by_step_seq IS NULL AND workflow_run_id >= $3::uuid AND workflow_run_id < $4::uuid
           ORDER BY match_key_digest, signal_seq LIMIT 1$q$);
    PERFORM bench_plan(p_phase, 'the output read: chunks after a position, a range with both ends, and the end facts in one snapshot (output primary key of the leaf)',
        format('perennial_task_run_output_c1_%s_pkey', to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')),
        $q$SELECT o.seq, o.kind, o.written_at, o.data, NULL::smallint AS ended
           FROM (SELECT seq, kind, written_at, data FROM perennial_task_run_output
                 WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = $3 AND seq > $4 AND seq <= $4 + 100
                   AND task_run_id >= $5::uuid AND task_run_id < $6::uuid
                 ORDER BY seq LIMIT 100) o
           UNION ALL
           SELECT NULL, NULL, NULL, NULL,
                  CASE WHEN EXISTS (SELECT 1 FROM perennial_task_run_superseded_attempts s
                                    WHERE s.task_run_id = $1 AND s.retention_class_id = $2 AND s.attempt = $3
                                      AND s.task_run_id >= $5::uuid AND s.task_run_id < $6::uuid) THEN 1::smallint
                       WHEN EXISTS (SELECT 1 FROM perennial_task_run_ends e
                                    WHERE e.task_run_id = $1 AND e.retention_class_id = $2
                                      AND e.task_run_id >= $5::uuid AND e.task_run_id < $6::uuid) THEN 2::smallint END$q$);
    PERFORM bench_plan(p_phase, 'the output write: the previous chunk of the attempt (output primary key of the leaf)',
        format('perennial_task_run_output_c1_%s_pkey', to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')),
        $q$SELECT bytes_through, kind FROM perennial_task_run_output
           WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = $3 AND seq = $4
             AND task_run_id >= $5::uuid AND task_run_id < $6::uuid$q$);
    PERFORM bench_plan(p_phase, 'read_steps: one page of a run''s steps in step order, a range with both ends (steps primary key of the leaf)',
        format('perennial_workflow_run_steps_c3_%s_pkey', to_char((perennial_now() AT TIME ZONE 'UTC')::date, 'YYYYMMDD')),
        $q$SELECT step_seq, kind, state, started_at, ended_at FROM perennial_workflow_run_steps
           WHERE retention_class_id = 3 AND workflow_run_id = $1 AND step_seq > $2 AND step_seq <= $2 + 100
             AND workflow_run_id >= $3::uuid AND workflow_run_id < $4::uuid
           ORDER BY step_seq LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the refused-fire sweep, oldest first, a range with both ends (refused_at index;: the feed holds the events)', 'perennial_schedule_fire_refusals_refused_at',
        $q$SELECT schedule_name_id, fire_time FROM perennial_schedule_fire_refusals
           WHERE refused_at >= '-infinity' AND refused_at < perennial_now() - $1::interval ORDER BY refused_at LIMIT 1000$q$);
    PERFORM bench_plan(p_phase, 'the stored definition of one schedule (primary key; a registry of a few pages; recorded, not checked)', '',
        $q$SELECT owner, target_kind, task_name_id, workflow_id, pattern, time_zone, catch_up, priority, deadline_after,
                  retention_class_id, input FROM perennial_schedule_definitions WHERE schedule_name_id = $1$q$);
    PERFORM bench_plan(p_phase, 'the wait edges of a version, written once at its registration (registry; recorded, not checked)', '',
        $q$SELECT edge_kind, target_kind, target_id FROM perennial_workflow_version_waits WHERE workflow_version_id = $1$q$);
    PERFORM bench_plan(p_phase, 'the answer read of a caller transaction''s call: the range state of its call id (partition ranges primary key; a catalog of a few pages; recorded, not checked)', '',
        $q$SELECT state FROM perennial_partition_ranges WHERE range_id = $1$q$);
    PERFORM bench_plan(p_phase, 'the place probe of a waiting workflow run''s begin at its ending (unique holder index)', 'perennial_run_limit_places_holder',
        $q$SELECT 1 FROM perennial_run_limit_places WHERE holder_id = $1$q$);
    -- the keyed statements and the list statements of the durable reach and operations turn (plans_v54_part.sql,
    -- inserted by at the end of bench_all_plans)
    PERFORM bench_plan(p_phase, 'EndedTaskRuns page, generic plan (the index by end time)', 'task_name_id_outcome',
        $q$SELECT task_run_id, xact_id, ended_at, error_code_id FROM perennial_task_run_ends
           WHERE task_name_id = $1 AND outcome = $2 AND origin <> 4
             AND (ended_at, xact_id, task_run_id) < ($3::timestamptz, $4::bigint, $5::uuid)
           ORDER BY ended_at DESC, xact_id DESC, task_run_id DESC LIMIT 100$q$);
    PERFORM bench_plan_custom(p_phase, 'EndedTaskRuns page, custom plan (the index by end time)', 'task_name_id_outcome',
        $q$SELECT task_run_id, xact_id, ended_at, error_code_id FROM perennial_task_run_ends
           WHERE task_name_id = 1 AND outcome = 2 AND origin <> 4
             AND ended_at < 'infinity'::timestamptz
           ORDER BY ended_at DESC, xact_id DESC, task_run_id DESC LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'EndedWorkflowRuns page (one version, one state, child runs or the others)', 'workflow_version_id_state_expr',
        $q$SELECT id, ended_xact_id FROM perennial_workflow_runs
           WHERE workflow_version_id = $1::integer AND state = $2 AND ended_xact_id IS NOT NULL
             AND (origin = 3) = $3::boolean
             AND (ended_at, ended_xact_id, id) < ($4::timestamptz, $5::bigint, $6::uuid)
           ORDER BY ended_at DESC, ended_xact_id DESC, id DESC LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the key row of a run by its key (task_run_for_key, workflow_run_for_key)', 'perennial_idempotency_keys_pkey',
        $q$SELECT subject_id, subject_kind, state, expires_at FROM perennial_idempotency_keys WHERE key_digest = $1$q$);
    PERFORM bench_plan(p_phase, 'a task run by id, its class not known (one probe per class leaf;)', 'pkey',
        $q$SELECT id, retention_class_id, task_name_id FROM perennial_task_runs
           WHERE id = $1 AND retention_class_id = ANY ('{1,2}'::smallint[]) AND id >= $2::uuid AND id < $3::uuid$q$);
    PERFORM bench_removed(p_phase, 'the pause probe of a fire', 'the pause is the firing state of the state row; the fire reads it from its locked row (the plan below)');
    PERFORM bench_plan(p_phase, 'the beat with the drain request (key; leads with worker_id)', 'perennial_workers_',
        $q$UPDATE perennial_workers SET beat_count = $2, alive_at = perennial_now() WHERE worker_id = $1 AND dead_at IS NULL
           RETURNING drain_requested_at$q$);
    PERFORM bench_plan(p_phase, 'the drain request compare-and-swap (key)', 'perennial_workers_',
        $q$UPDATE perennial_workers SET drain_requested_at = perennial_now(), drain_command_id = $2
           WHERE worker_id = $1 AND dead_at IS NULL AND drain_requested_at IS NULL$q$);
    PERFORM bench_plan(p_phase, 'the limit key row under the key lock (primary key)', 'perennial_run_limit_keys_pkey',
        $q$SELECT places, holders, waiters, idle_from FROM perennial_run_limit_keys
           WHERE run_limit_id = $1 AND key_digest = $2 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'the place of an ending member, by its holder (unique holder index)', 'perennial_run_limit_places_holder',
        $q$SELECT run_limit_id, key_digest, place, taken_from FROM perennial_run_limit_places WHERE holder_id = $1 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'a free place of a key, earliest reuse first (free index)', 'perennial_run_limit_places_free',
        $q$SELECT place, reuse_from FROM perennial_run_limit_places
           WHERE run_limit_id = $1 AND key_digest = $2 AND holder_id IS NULL
           ORDER BY reuse_from LIMIT 1 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'the oldest waiter of a key (the wait line''s key)', 'perennial_run_limit_waiters_pkey',
        $q$SELECT arrival_seq, subject_id, subject_kind FROM perennial_run_limit_waiters
           WHERE run_limit_id = $1 AND key_digest = $2 ORDER BY arrival_seq LIMIT 1 FOR UPDATE$q$);
    PERFORM bench_plan(p_phase, 'a waiter leaves the line, by its subject (unique subject key)', 'perennial_run_limit_waiters_subject_key',
        $q$DELETE FROM perennial_run_limit_waiters WHERE subject_id = $1$q$);
    PERFORM bench_plan(p_phase, 'the idle key sweep (idle index)', 'perennial_run_limit_keys_idle',
        $q$SELECT run_limit_id, key_digest FROM perennial_run_limit_keys
           WHERE idle_from IS NOT NULL AND idle_from <= perennial_now() ORDER BY idle_from LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the deadline pass of waiting workflow runs, one-ended range (rejected form; recorded, not checked)', '',
        $q$SELECT workflow_run_id, deadline FROM perennial_wake_up_queue
           WHERE deadline IS NOT NULL AND deadline <= perennial_now() ORDER BY deadline LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the deadline pass of waiting workflow runs, a range with both ends (wake-up deadline index; rule 1 of 4.8)', 'perennial_wake_up_queue_deadline',
        $q$SELECT workflow_run_id, deadline FROM perennial_wake_up_queue
           WHERE deadline IS NOT NULL AND deadline >= '-infinity'::timestamptz AND deadline <= perennial_now()
           ORDER BY deadline LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'run list RunsHoldingLimitPlaces(limit, key) page (places primary key)', 'perennial_run_limit_places_pkey',
        $q$SELECT place, holder_id, holder_kind, taken_from FROM perennial_run_limit_places
           WHERE run_limit_id = $1 AND key_digest = $2 AND holder_id IS NOT NULL AND place > $3
           ORDER BY place LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'run list RunsWaitingForLimitPlace(limit, key) page (waiters primary key)', 'perennial_run_limit_waiters_pkey',
        $q$SELECT arrival_seq, subject_id, subject_kind FROM perennial_run_limit_waiters
           WHERE run_limit_id = $1 AND key_digest = $2 AND arrival_seq > $3 ORDER BY arrival_seq LIMIT 100$q$);
    PERFORM bench_removed(p_phase, 'the exclusive lease of a name under its row lock (primary key)', 'the exclusive lease is out of the core');
    PERFORM bench_removed(p_phase, 'the renew of an exclusive lease, by its token and take request id (primary key)', 'the exclusive lease is out of the core');
    PERFORM bench_removed(p_phase, 'the fenced progress save with its save count (primary key)', 'the progress row is replaced by the published values of a task run (the publish plan below)');
    PERFORM bench_removed(p_phase, 'LiveTaskRuns page of one task, in subject id order (live_by_task index)', 'the index is dropped; a cheaper path is work');
    PERFORM bench_plan(p_phase, 'FiresOf page of a task schedule in one leaf, by fire id (fires index)', 'schedule_name_id_id_idx',
        $q$SELECT id, fired_by, skipped_before FROM perennial_task_runs
           WHERE retention_class_id = 1 AND origin = 2 AND schedule_name_id = $1 AND id >= $2::uuid AND id < $3::uuid
           ORDER BY id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'FiresOf page of a workflow schedule in one leaf, by fire id (fires index)', 'schedule_name_id_id_idx',
        $q$SELECT id, state, fired_by, skipped_before FROM perennial_workflow_runs
           WHERE retention_class_id = 3 AND origin = 2 AND schedule_name_id = $1 AND id >= $2::uuid AND id < $3::uuid
           ORDER BY id LIMIT 100$q$);
    PERFORM bench_plan(p_phase, 'the reruns of a task run in one leaf (reruns index)', 'rerun_of_task_run_id_idx',
        $q$SELECT id FROM perennial_task_runs
           WHERE retention_class_id = 1 AND rerun_of_task_run_id = $1 AND id >= $2::uuid AND id < $3::uuid$q$);
    PERFORM bench_plan(p_phase, 'the reruns of a workflow run in one leaf (reruns index)', 'rerun_of_workflow_run_id_idx',
        $q$SELECT id FROM perennial_workflow_runs
           WHERE retention_class_id = 3 AND rerun_of_workflow_run_id = $1 AND id >= $2::uuid AND id < $3::uuid$q$);
    PERFORM bench_plan(p_phase, 'the change notice probe of a state change of R, every fact (change waiters primary key)', 'perennial_run_change_waiters_pkey',
        $q$SELECT DISTINCT target_id, fact_kind, value_name_id FROM perennial_run_change_waiters WHERE target_id = $1$q$);
    PERFORM bench_plan(p_phase, 'the change notice probe of a publish of one value (change waiters primary key)', 'perennial_run_change_waiters_pkey',
        $q$SELECT 1 FROM perennial_run_change_waiters WHERE target_id = $1 AND fact_kind = 3 AND value_name_id = $2 LIMIT 1$q$);
    PERFORM bench_plan(p_phase, 'the change-waiter pass deletes a notice when no waiter of its fact is left (the waiter probe by the change waiters primary key; the notice by its key, or by a scan of its few pages at 20 rows)', 'perennial_run_change_waiters_pkey',
        $q$DELETE FROM perennial_run_change_notices n
           WHERE n.target_id = $1 AND n.fact_kind = $2 AND n.value_name_id = $3
             AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters x
                             WHERE x.target_id = $1 AND x.fact_kind = $2 AND x.value_name_id = $3)$q$);
    PERFORM bench_removed(p_phase, 'the key replay probe of a keyed call of another request (key replays primary key)', 'one key window; the key replay table is gone');
    PERFORM bench_removed(p_phase, 'the sweep of key replays past their window, oldest first (expiry index)', 'one key window; the key replay table is gone');
    PERFORM bench_plan(p_phase, 'the dedup probe of an end request, the fixed digest of the run (dedup index)', 'dedup_digest_idx',
        $q$SELECT request_id, accept_answer FROM perennial_workflow_run_signals_c3_@D
           WHERE retention_class_id = 3 AND workflow_run_id = $1 AND dedup_digest = $2
             AND workflow_run_id >= $3::uuid AND workflow_run_id < $4::uuid$q$);
    PERFORM bench_plan(p_phase, 'the move command reads the run and its pending move (primary key)', 'perennial_workflow_runs_c3',
        $q$SELECT state, form, workflow_version_id, pending_version_id FROM perennial_workflow_runs_c3_@D
           WHERE id = $1 AND retention_class_id = 3 AND id >= $2::uuid AND id < $3::uuid FOR UPDATE$q$);
    -- the sequenced event feed
    PERFORM bench_plan(p_phase, 'the sequencer: whole writing transactions of the pending groups, oldest first (a table with no index: a sequential scan; recorded, not checked)', '',
        $q$SELECT xact_id FROM perennial_feed_pending GROUP BY xact_id ORDER BY xact_id LIMIT 1000$q$);
    PERFORM bench_plan(p_phase, 'the sequencer: the counter row (one row: a sequential scan or its unique index; recorded, not checked)', '',
        $q$UPDATE perennial_feed_counter SET next_position = next_position + $1::bigint WHERE $1::bigint > 0
           RETURNING next_position - $1::bigint$q$);
    PERFORM bench_plan(p_phase, 'the reader: the groups from a position, ordered, a page (feed events primary key of the leaves)', 'perennial_feed_events_p',
        $q$WITH c AS MATERIALIZED (SELECT dropped_below, next_position FROM perennial_feed_counter)
           SELECT c.dropped_below > $1::bigint AS gap, c.next_position AS readable_below, e.*
           FROM c LEFT JOIN LATERAL (
               SELECT * FROM perennial_feed_events WHERE position >= $1::bigint AND NOT (c.dropped_below > $1::bigint)
               ORDER BY position LIMIT 1000) e ON true$q$);
    PERFORM bench_plan(p_phase, 'the leaf drop decision: the newest group of the oldest leaf (feed events primary key)', 'perennial_feed_events_p',
        $q$SELECT sequenced_at FROM perennial_feed_events WHERE position = $1::bigint$q$);
    -- the published values of a task run
    PERFORM bench_plan(p_phase, 'the publish of a task run''s value: the upsert of the value row of today''s leaf (an insert with its arbiter, the primary key: no scan node; recorded, not checked)', '',
        $q$INSERT INTO perennial_task_run_published_values_c1_@D (task_run_id, published_at, claim_generation, value_name_id,
               publish_count, attempt, retention_class_id, value)
           VALUES ($1, perennial_now(), $2, $3, 1, $4, 1, $5)
           ON CONFLICT (task_run_id, value_name_id, retention_class_id) DO UPDATE
           SET value = EXCLUDED.value, published_at = EXCLUDED.published_at, claim_generation = EXCLUDED.claim_generation,
               attempt = EXCLUDED.attempt, publish_count = perennial_task_run_published_values_c1_@D.publish_count + 1$q$);
    PERFORM bench_plan(p_phase, 'the read of a task run''s published value by the run and the name (published values primary key of the leaf)', 'perennial_task_run_published_values_c1',
        $q$SELECT value, publish_count, published_at FROM perennial_task_run_published_values_c1_@D
           WHERE task_run_id = $1 AND value_name_id = $2 AND retention_class_id = 1$q$);
    PERFORM bench_plan(p_phase, 'the change notice probe of a task run''s publish (change waiters primary key)', 'perennial_run_change_waiters_pkey',
        $q$SELECT 1 FROM perennial_run_change_waiters WHERE target_id = $1 AND fact_kind = 3 AND value_name_id = $2 LIMIT 1$q$);
    -- the fire's locked state read
    PERFORM bench_plan(p_phase, 'the fire locks its state row and reads its firing state (state primary key)', 'perennial_schedule_state_pkey',
        $q$SELECT firing_state, next_fire_at, skipped_since_fire FROM perennial_schedule_state WHERE schedule_name_id = $1
           FOR UPDATE$q$);
    -- the source read of perennial_limit_wait_cycle: every served version (no open-run seed, no hook closure, no join to
    -- the live workers)
    PERFORM bench_plan(p_phase, 'the cycle check sources: every served version (a few pages; recorded, not checked)', '',
        $q$SELECT workflow_version_id FROM perennial_worker_workflow_versions$q$);
    PERFORM bench_plan(p_phase, 'the reaper deletes the served versions of a reaped worker (a few pages; recorded, not checked)', '',
        $q$DELETE FROM perennial_worker_workflow_versions WHERE worker_id = $1$q$);
    -- a REFUSE limit reads its key row and refuses at a full key
    PERFORM bench_plan(p_phase, 'the arrival of a REFUSE limit: the key row and the limit''s choice (key primary key)', 'perennial_run_limit_keys_pkey',
        $q$SELECT k.places, k.holders, l.when_full FROM perennial_run_limit_keys k
           JOIN perennial_run_limits l ON l.run_limit_id = k.run_limit_id
           WHERE k.run_limit_id = $1 AND k.key_digest = $2 FOR UPDATE OF k$q$);
    -- a by-id read names the leaf
    PERFORM bench_plan(p_phase, 'the begin''s input read of a claim batch names today''s leaf (task runs primary key of the leaf)', 'perennial_task_runs_c1',
        $q$SELECT id, input FROM perennial_task_runs_c1_@D WHERE id = ANY ($1::uuid[])$q$);
    PERFORM bench_plan(p_phase, 'the deadline pass read with the pause of each entry''s queue (deadline index)', 'perennial_attempt_queue_deadline',
        $q$SELECT e.task_run_id, EXISTS (SELECT 1 FROM perennial_queue_pauses qp JOIN perennial_claim_routes r ON r.queue_id = qp.queue_id
                                        WHERE r.route_id = e.route_id) AS paused
           FROM perennial_attempt_queue e
           WHERE e.deadline IS NOT NULL AND e.claimed_at IS NULL AND e.deadline <= perennial_now()
           ORDER BY e.deadline LIMIT 100 FOR UPDATE SKIP LOCKED$q$);
END $$;

SET plan_cache_mode = force_generic_plan;
SELECT bench_all_plans('empty');
-- the registry rows that the registry foreign keys need for the mix
INSERT INTO perennial_queues VALUES (101, 50, 1, 'paused-a'), (102, 50, 1, 'paused-b');
INSERT INTO perennial_schedule_names (schedule_name_id, name) SELECT k, 'schedule-' || k FROM generate_series(1, 2000) k;
INSERT INTO perennial_schedule_names (schedule_name_id, name)
SELECT 5000 + k, 'schedule-def-' || k FROM generate_series(1, 100) k;

-- The mix: 15,000 waiting attempts, 5,000 begun, 20 claimed; 1,000 waiting wake-ups, 10 claimed; 2,000 ended
-- workflow runs and 20 quarantined ones in today's leaf of class 3.
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe)
SELECT uuidv7(), NULL, perennial_now() - interval '1 minute',
       CASE WHEN k <= 5020 THEN perennial_now() + interval '1 minute' END, CASE WHEN k <= 5020 THEN perennial_now() - interval '1 minute' END,
       NULL, CASE WHEN k <= 5020 THEN k END, CASE WHEN k <= 5000 THEN perennial_now() - interval '1 minute' END, NULL, 1,
       CASE WHEN k <= 5020 THEN 1 + k % 50 END, 1, 50, CASE WHEN k <= 5000 THEN 3 WHEN k <= 5020 THEN 2 ELSE 1 END,
       1, CASE WHEN k <= 5020 THEN 1 ELSE 0 END, 1, 0, 1, NULL, NULL
FROM generate_series(1, 20020) k;
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe)
SELECT uuidv7(), perennial_now() - interval '1 minute', CASE WHEN k <= 10 THEN perennial_now() END, NULL,
       CASE WHEN k <= 10 THEN k END, NULL, 3, CASE WHEN k <= 10 THEN 1 END, 50,
       CASE WHEN k <= 10 THEN 2 ELSE 1 END, 3, NULL, NULL
FROM generate_series(1, 1010) k;
INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, started_at, ended_at, ending_started_at, deadline, quarantine_event_seq, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, state_change_seq, run_trace_id, run_span_id)
SELECT u, u, NULL, u, NULL, perennial_now(), CASE WHEN k > 20 THEN perennial_now() END, NULL, NULL, CASE WHEN k <= 20 THEN k END, 1, NULL, 2, NULL, NULL, 0, 0, 1, 1, 0, NULL, CASE WHEN k <= 20 THEN 3 ELSE 7 END, NULL, CASE WHEN k <= 20 THEN 2 END, NULL, 2, 0, 1, 0, 0, 1, NULL, NULL, 3, '\x00', CASE WHEN k > 20 THEN '\x01'::bytea END, NULL, CASE WHEN k <= 20 THEN '\x00'::bytea END, 1, perennial_mint_trace_id(), perennial_mint_span_id()
FROM (SELECT uuidv7() AS u, k FROM generate_series(1, 2020) k) s;
-- 200 stopped workflow runs (paused, with their pause event) of one version, in the forever class (4),
-- so the close probe of today's leaf of class 3 meets the rows of 20,000 events in today's leaf of class 3;
-- 20,000 applied caller commands
INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, started_at, ended_at, ending_started_at, deadline, pause_event_seq, quarantine_event_seq, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, state_change_seq, run_trace_id, run_span_id)
SELECT u, u, NULL, u, NULL, perennial_now(), NULL, NULL, NULL, k, NULL, NULL, NULL, 2, NULL, NULL, 0, 0, 1, 1, 0, NULL, 2, 1, NULL, NULL, 2, 0, 1, 0, 0, 1, NULL, 1, NULL, 4, '\x00', NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id()
FROM (SELECT uuidv7() AS u, k FROM generate_series(1, 200) k) s;
INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason)
SELECT uuidv7(), nextval('perennial_workflow_run_event_seq'), perennial_now(), NULL, 1, 1, 3, NULL, NULL
FROM generate_series(1, 20000);
INSERT INTO perennial_caller_commands (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail)
SELECT uuidv7(), perennial_now() - k * interval '1 second', perennial_now() - k * interval '1 second', 3, 2, 1, NULL, NULL
FROM generate_series(1, 20000) k;
-- 50 stop-requested entries (begun attempts that a task run cancel reached)
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe)
SELECT uuidv7(), NULL, perennial_now() - interval '1 minute', perennial_now() + interval '1 minute', perennial_now() - interval '1 minute',
       NULL, 100000 + k, perennial_now() - interval '1 minute', perennial_now(), NULL, 1, 1 + k % 50, 1, 50, 5, 1, 1, 1, 0, 3, 1,
       NULL, NULL
FROM generate_series(1, 50) k;
INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
    answer_detail, operator_reason)
SELECT uuidv7(), uuidv7(), perennial_now() - k * interval '1 second', NULL, 9, 1, NULL, 'operator reason'
FROM generate_series(1, 20000) k;
-- step task run ends and superseded attempts of class 3 in today's leaf, so that ANALYZE gives the leaf
-- rows (the ANALYZE rule of 6.1 never analyzes an empty leaf)
INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation,
    worker_id, error_code_id, final_attempt, claims, ended_how, outcome, ended_by, retention_class_id,
    error_message, result, error_data)
SELECT uuidv7(), 1, perennial_now(), perennial_now(), perennial_now(), k, 1, NULL, 1, 1, 19, 1, 1, 3, NULL, NULL, NULL
FROM generate_series(1, 20000) k;
INSERT INTO perennial_task_run_superseded_attempts (task_run_id, claimed_at, began_at, ended_at, retry_due_at, claim_generation, worker_id, error_code_id, attempt, claims, ended_how, ended_by, retention_class_id, error_message, error_data)
SELECT uuidv7(), perennial_now(), perennial_now(), perennial_now(), perennial_now(), k, 1, 4, 1, 1, 19, 1, 3, NULL, NULL
FROM generate_series(1, 20000) k;
INSERT INTO perennial_feed_readers VALUES (1, 0, perennial_now(), interval '30 days', 'reader-1');
-- workers: the 200 live workers of v5_setup.sql, 2,000 dead and reaped ones (rows are kept), 2 dead, not yet reaped
INSERT INTO perennial_workers (worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, drain_requested_at,
    drain_command_id, pid, hostname, process_name, capabilities, schema_version, death_span, settle_span, claim_lease)
SELECT w, 0, perennial_now(), perennial_now(), perennial_now(), CASE WHEN w <= 2200 THEN perennial_now() END, NULL, NULL, 1, 'h', 'p', '\x00', 1, interval '185 seconds', interval '35 seconds', interval '60 seconds'
FROM generate_series(201, 2202) w;
-- (plans_v53_mix.sql, inserted by before the ANALYZE of the mix): 20,000 durable steps and 20,000 step
-- task runs in today's leaf of class 3, 20,000 inbox items of 1,000 runs, 2,000 open waits, 5,000 current quarantines
INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, target_workflow_run_id, hook_target_ids, span_id, wake_up_span_id)
SELECT r, uuidv7(), NULL, md5(k::text)::uuid, NULL, perennial_now(), perennial_now(), NULL, NULL, NULL, 1 + (k % 20), 1 + (k % 20), NULL, 1, NULL, NULL, NULL, NULL, 1, 4, 3, NULL, (CASE WHEN CASE WHEN (1) IN (13, 14) THEN false END IS TRUE THEN coalesce(NULL, '{}'::integer[]) || (SELECT n.signal_name_id FROM perennial_signal_names n JOIN perennial_workflow_versions v ON v.workflow_id = n.workflow_id JOIN perennial_workflow_runs r ON r.workflow_version_id = v.workflow_version_id WHERE r.id = r AND r.retention_class_id = 3 AND n.name = 'perennial.end_request') ELSE NULL END), NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id()
FROM (SELECT k, (lpad(to_hex(floor(extract(epoch FROM perennial_now()) * 1000)::bigint), 12, '0')) AS h FROM generate_series(1, 20000) k) s,
     LATERAL (SELECT (substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-7000-8000-' || lpad(to_hex(k / 20), 12, '0'))::uuid AS r) rr;
INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text)
SELECT uuidv7(), uuidv7(), NULL, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 2, 1, 1, 1 + (k % 20), NULL, 50, 3, 3, 4, NULL, 1, '\x00', NULL, NULL
FROM generate_series(1, 20000) k;
INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy, fact_kind)
SELECT md5((k % 1000)::text)::uuid, nextval('perennial_workflow_run_inbox_seq'), NULL, k, 1, 1, NULL, NULL, NULL
FROM generate_series(1, 20000) k;
INSERT INTO perennial_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind)
SELECT md5(k::text)::uuid, NULL, 7, 13 FROM generate_series(1, 2000) k;
INSERT INTO perennial_workflow_run_quarantines (workflow_run_id, quarantined_at, quarantine_event_seq,
    workflow_version_id, quarantine_reason, retention_class_id)
SELECT uuidv7(), timestamptz '2026-01-01 00:00:00+00' + k * interval '1 second', k, 1 + k % 50, 1 + k % 6, 3
FROM generate_series(1, 5000) k;
-- (plans_v54_mix.sql, inserted by before the ANALYZE of the mix): rows in the tables that the plans
-- read, so that ANALYZE sees rows. 5,000 plain task run ends in today's leaf of class 1 (task 1 holds 70 %; 10 % not
-- completed); 200 failed workflow runs in today's leaf of class 3; 50
-- paused schedules; 500 limit keys with 1,000 held places, 500 free places and 2,000 waiters; 100
-- waiting workflow runs (wake-ups in state 6); 100 exclusive leases; 100 progress rows.
INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, worker_id,
    error_code_id, exit_value, final_attempt, claims, ended_how, exit_kind, outcome, ended_by, retention_class_id,
    error_message, result, error_data, task_name_id, origin)
SELECT u, 100000 + k, perennial_now(), perennial_now(), perennial_now(), k, 1, CASE WHEN k % 10 = 0 THEN 4 END, NULL, 1, 1, 19, NULL,
       CASE WHEN k % 10 = 0 THEN 2 ELSE 1 END, 1, 1, NULL, NULL, NULL, CASE WHEN k % 10 < 7 THEN 1 ELSE 2 + k % 2 END,
       CASE WHEN k % 50 = 0 THEN 7 ELSE 1 END
FROM (SELECT uuidv7() AS u, k FROM generate_series(1, 5000) k) s;
INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, started_at, due_at, ended_at, ended_xact_id, ending_started_at, deadline, workflow_version_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, origin, retention_class_id, input, state_change_seq, run_trace_id, run_span_id)
SELECT u, u, NULL, u, NULL, perennial_now(), perennial_now(), perennial_now(), 200000 + k, NULL, NULL, 2, 0, 0, 1, 1, 0, 8, 2, 0, 1, 0, 0, 1, 1, 3, '\x00', 1, perennial_mint_trace_id(), perennial_mint_span_id()
FROM (SELECT uuidv7() AS u, k FROM generate_series(1, 200) k) s;
-- the 50 paused schedules are state rows in firing state 2 (written after the state rows below)
INSERT INTO perennial_run_limit_keys (key_digest, idle_from, run_limit_id, places, holders, waiters)
SELECT md5('key|' || k)::uuid, CASE WHEN k > 450 THEN perennial_now() END, 1, 3, CASE WHEN k > 450 THEN 0 ELSE 2 END,
       0
FROM generate_series(1, 500) k;
INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place, holder_kind)
SELECT md5('key|' || k)::uuid, CASE WHEN p <= 2 AND k <= 450 THEN uuidv7() END,
       CASE WHEN p <= 2 AND k <= 450 THEN perennial_now() END, CASE WHEN p <= 2 AND k <= 450 THEN NULL ELSE perennial_now() END, 1, p,
       CASE WHEN p <= 2 AND k <= 450 THEN 1 END
FROM generate_series(1, 500) k, generate_series(1, 3) p;
INSERT INTO perennial_run_limit_waiters (subject_id, key_digest, arrival_seq, run_limit_id, subject_kind,
    retention_class_id)
SELECT uuidv7(), md5('key|' || (1 + k % 10))::uuid, nextval('perennial_run_limit_arrival_seq'), 2, 1, 1
FROM generate_series(1, 2000) k;
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe, run_limit_id, limit_key_digest, limit_wait_seq)
SELECT uuidv7(), perennial_now(), NULL, perennial_now(), NULL, perennial_now() + k * interval '1 minute', 4, NULL, 50, 6, 3, NULL, NULL, 3, md5('wkey|' || k)::uuid, nextval('perennial_run_limit_arrival_seq')
FROM generate_series(1, 100) k;
-- no exclusive lease rows
-- no progress rows (the published values of task runs are in the mix)
-- keys and plain task runs (class 1 today, class 2) for the reads by key of B3
INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind)
SELECT md5('k' || k)::uuid, uuidv7(), md5('r' || k)::uuid, NULL, interval '1 day', 1, 1, NULL FROM generate_series(1, 2000) k;
INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, sent_by_workflow_run_id, sent_by_step_seq, run_limit_id, limit_key_digest)
SELECT uuidv7(), NULL, md5(k::text)::uuid, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, NULL, 50, 3, 1 + k % 2, 1, NULL, 1, '\x00', NULL, NULL, NULL, NULL, NULL, NULL
FROM generate_series(1, 4000) k;
-- (plans_v55_mix.sql, inserted by before the ANALYZE of the mix): rows in the tables that the plans
-- read. 300 attempts and 50 wake-ups in state 7; 20,000 end waiter rows on 1,000
-- targets and 20 notices; 5,000 signal replies in today's leaf of class 3; 2 paused queues; 2,000
-- schedule state rows and 100 schedule definitions; 2,000 signals in today's leaf of class 3, a third with a
-- match key; 10,000 output chunks of one task run and 2,000 of others in today's leaf of class 1; 500 refused
-- fires.
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, arrives_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, run_limit_id, limit_key_digest, limit_wait_seq)
SELECT uuidv7(), NULL, perennial_now() + (k - 150) * interval '1 minute', perennial_now() + (k - 150) * interval '1 minute', NULL, NULL,
       perennial_now(), NULL, NULL, NULL, 1, NULL, 1, 50, 7, 1, 0, 1, 0, 1, NULL, NULL, 4,
       md5('akey|' || CASE WHEN k <= 200 THEN 1 ELSE k END)::uuid, NULL
FROM generate_series(1, 300) k;
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, arrives_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe, run_limit_id, limit_key_digest, limit_wait_seq)
SELECT uuidv7(), perennial_now() + (k - 25) * interval '1 minute', perennial_now() + (k - 25) * interval '1 minute', NULL,
       perennial_now(), NULL, NULL, 4, NULL, 50, 7, 3, NULL, NULL, 5,
       md5('wakey|' || k)::uuid, NULL
FROM generate_series(1, 50) k;
INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_state_change_seq,
    seen_publish_count, waiter_retention_class_id, target_kind, fact_kind)
SELECT md5('target|' || (k % 1000))::uuid, uuidv7(), 3, CASE WHEN k % 3 = 2 THEN 5 ELSE 0 END,
       CASE WHEN k % 3 = 1 THEN 1 END, CASE WHEN k % 3 = 2 THEN 0 END,
       3, CASE WHEN k % 3 = 0 THEN 1 ELSE 2 END, 1 + k % 3
FROM generate_series(1, 20000) k;
INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
SELECT md5('target|' || k)::uuid, perennial_now() - k * interval '1 second', 0, 1 + k % 2, 1 FROM generate_series(1, 20) k;
INSERT INTO perennial_workflow_run_signal_replies (workflow_run_id, dedup_digest, signal_seq, replied_at, step_seq,
    retention_class_id)
SELECT uuidv7(), md5('reply|' || k)::uuid, k, perennial_now(), 5, 3 FROM generate_series(1, 5000) k;
INSERT INTO perennial_queue_pauses (command_id, paused_at, queue_id) VALUES (uuidv7(), perennial_now(), 101), (uuidv7(), perennial_now(), 102);
INSERT INTO perennial_schedule_state (schedule_name_id, next_fire_at, last_fire_at, resumed_at, paused_at, last_fire_subject_id, pause_command_id, fire_count, skipped_since_fire, firing_state, config_hash, updated_at, fire_deferred)
SELECT k, perennial_now() + (k - 50) * interval '1 minute', NULL, NULL, CASE WHEN k > 1950 THEN perennial_now() END,
       NULL, CASE WHEN k > 1950 THEN uuidv7() END, 0, 0, CASE WHEN k > 1950 THEN 2 ELSE 1 END,
       decode(repeat('00', 32), 'hex'), perennial_now(), false
FROM generate_series(1, 2000) k;
INSERT INTO perennial_schedule_definitions (schedule_name_id, command_id, request_digest, created_at, deadline_after, task_name_id, workflow_id, catch_up, priority, retention_class_id, owner, target_kind, input, pattern, time_zone, schedule_set)
SELECT 5000 + k, CASE WHEN k % 2 = 0 THEN uuidv7() END, md5('\x00')::uuid, perennial_now(), NULL, 1, NULL, 1, 50, 1, 2 - k % 2, 1, '\x00', '*/5 * * * *', 'UTC', CASE WHEN k % 2 = 1 THEN 'set' END
FROM generate_series(1, 100) k;
INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, sent_by_workflow_run_id, match_key_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, sent_by_step_seq, retention_class_id, accept_answer, buffered_count, payload, match_key_text)
SELECT uuidv7(), md5('sig|' || k)::uuid, uuidv7(), md5('\x00')::uuid, NULL, CASE WHEN k % 3 = 0 THEN md5('mk|' || k)::uuid END, nextval('perennial_workflow_run_signal_seq'), perennial_now(), 1, CASE WHEN k % 2 = 0 THEN 4 END, NULL, 3, 2, 1, '\x00', CASE WHEN k % 3 = 0 THEN convert_to('mk' || k, 'UTF8') END
FROM generate_series(1, 2000) k;
INSERT INTO perennial_task_run_output (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, kind, data)
SELECT o, perennial_now(), 1024 * k, k, 1, 1, 1, decode(repeat('ab', 1024), 'hex')
FROM (SELECT uuidv7() AS o) t, generate_series(1, 10000) k;
INSERT INTO perennial_task_run_output (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, kind, data)
SELECT r.o, perennial_now(), 64 * k, k, 1, 1, 1, decode(repeat('cd', 64), 'hex')
FROM (SELECT uuidv7() AS o FROM generate_series(1, 400)) r, generate_series(1, 5) k;
-- the causes 1 to 4 of these mix rows are valid causes; cause 2 now means
-- RUN_LIMIT_FULL; the rows are plan data, so the meaning does not change a plan
INSERT INTO perennial_schedule_fire_refusals (fire_time, refused_at, schedule_name_id, skipped_before, refusal_cause)
SELECT perennial_now() - k * interval '1 minute', perennial_now(), 1 + k % 20, 0, 1 + k % 4 FROM generate_series(1, 500) k;
-- the rows of the new indexes and tables: 2,000 fires of 20 task schedules and 200 of 10 workflow schedules in
-- today's leaves, 300 task reruns and 100 workflow reruns, 5,000 key replays.
INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input, schedule_name_id, fired_by, skipped_before)
SELECT uuidv7(), uuidv7(), perennial_now(), perennial_now(), 1, 1, 1, 50, 3, 1, 2, 1, '\x00', 1 + k % 20, 1, 0
FROM generate_series(1, 2000) k;
INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input, rerun_of_task_run_id, rerun_root_task_run_id, rerun_epoch)
SELECT uuidv7(), uuidv7(), perennial_now(), perennial_now(), 1, 1, 1, 50, 3, 1, 3, 1, '\x00', md5('src|' || k)::uuid, md5('src|' || k)::uuid, k
FROM generate_series(1, 300) k;
-- no key replay rows
-- the registry rows that the registry foreign keys need for the mix (two queues of the pause rows, the schedule
-- names of the state, definition and refused-fire rows), 50 paused state rows, 3,000 published values of task
-- runs in today's leaf of class 1, 2,000 pending feed groups and 5,000 sequenced groups in the feed's first
-- leaf, and 500 served versions of 200 workers.
INSERT INTO perennial_task_run_published_values (task_run_id, published_at, claim_generation, value_name_id, publish_count,
    attempt, retention_class_id, value)
SELECT uuidv7(), perennial_now(), k, 1 + k % 3, 1, 1, 1, '\x00' FROM generate_series(1, 3000) k;
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
SELECT 1000 + k / 2, k, 1, perennial_feed_event(1::smallint, uuidv7(), NULL, 1::smallint, 1::smallint, 0::bigint, perennial_now(), NULL, NULL)
FROM generate_series(1, 2000) k;
INSERT INTO perennial_feed_events (position, xact_id, sequenced_at, event_count, events)
SELECT k, 100 + k, perennial_now(), 1, perennial_feed_event(2::smallint, uuidv7(), NULL, 1::smallint, 1::smallint, 0::bigint, perennial_now(), NULL, NULL)
FROM generate_series(1, 5000) k;
UPDATE perennial_feed_counter SET next_position = 5001;
INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id)
SELECT 1 + k % 2, 1 + k % 200 FROM generate_series(0, 399) k ON CONFLICT DO NOTHING;
ANALYZE;
SELECT bench_all_plans('analyzed');


SELECT 'PLANEQUIV ' || CASE WHEN equal THEN 'equal' ELSE 'DIFF' END || ' ' || phase || ' | ' || label AS line
FROM plan_equiv ORDER BY n;
SELECT 'PLANEQUIV DIFF DETAIL ' || phase || ' | ' || label || E'\n-- clock-helper form:\n' || plan_56 || '-- direct-clock form:\n' || plan_55
FROM plan_equiv WHERE NOT equal ORDER BY n;
SELECT 'PLANEQUIVSUM statements=' || count(*) || ' equal=' || count(*) FILTER (WHERE equal)
       || ' differ=' || count(*) FILTER (WHERE NOT equal)
       || ' plans_that_name_a_clock_function=' || count(*) FILTER (WHERE strpos(plan_56, 'perennial_now(') > 0
                                                                  OR strpos(plan_56, 'perennial_clock_timestamp(') > 0)
       || ' plans_that_read_the_clock=' || count(*) FILTER (WHERE strpos(plan_56, 'now()') > 0 OR strpos(plan_56, 'clock_timestamp()') > 0)
FROM plan_equiv;
-- The test body (never in production): the real time plus a monotonic offset. It holds a sub-select, so the planner
-- does not inline it; a STABLE function call can still be an index condition.
CREATE TABLE perennial_test_clock (only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    offset_by interval NOT NULL CHECK (offset_by >= interval '0'));
INSERT INTO perennial_test_clock VALUES (true, interval '0');
CREATE OR REPLACE FUNCTION perennial_now() RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE
    AS 'SELECT now() + (SELECT offset_by FROM perennial_test_clock)';
CREATE OR REPLACE FUNCTION perennial_clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE PARALLEL SAFE
    AS 'SELECT clock_timestamp() + (SELECT offset_by FROM perennial_test_clock)';
CREATE FUNCTION bench_index_cond(p_label text, p_sql text) RETURNS text LANGUAGE plpgsql AS $i$
DECLARE j json; v text;
BEGIN
    EXECUTE 'EXPLAIN (GENERIC_PLAN, FORMAT JSON) ' || p_sql INTO j;
    SELECT string_agg(coalesce(n ->> 'Index Name', '') || ': ' || (n ->> 'Index Cond'), '; ') INTO v
    FROM jsonb_path_query(j::jsonb, 'strict $.**') AS n
    WHERE jsonb_typeof(n) = 'object' AND n ? 'Index Cond';
    RETURN 'TESTCLOCK ' || p_label || ' index_cond=' || coalesce(v, 'NONE');
END $i$;
SELECT bench_index_cond('attempt take (claim index)',
    $q$SELECT e.task_run_id FROM perennial_attempt_queue e WHERE e.route_id = $1 AND e.priority = $2
       AND e.claimed_at IS NULL AND e.parked_at IS NULL AND e.due_at <= perennial_now()
       ORDER BY e.due_at, e.task_run_id LIMIT 10 FOR UPDATE SKIP LOCKED$q$);
SELECT bench_index_cond('deadline pass (deadline index)',
    $q$SELECT e.task_run_id FROM perennial_attempt_queue e WHERE e.deadline IS NOT NULL
       AND e.claimed_at IS NULL AND e.deadline <= perennial_now() ORDER BY e.deadline LIMIT 100$q$);
SELECT bench_index_cond('arrival pass (arrival_due index)',
    $q$SELECT task_run_id FROM perennial_attempt_queue WHERE arrives_at IS NOT NULL
       AND arrives_at >= $1::timestamptz AND arrives_at <= perennial_now() ORDER BY arrives_at, task_run_id LIMIT 64$q$);
SELECT bench_index_cond('lease expiry pass (lease index)',
    $q$SELECT task_run_id FROM perennial_attempt_queue WHERE claimed_at IS NOT NULL
       AND lease_until >= $1::timestamptz AND lease_until < perennial_now() ORDER BY lease_until, task_run_id LIMIT 100$q$);
UPDATE perennial_test_clock SET offset_by = offset_by + interval '2 hours';
SELECT 'TESTCLOCK after an advance of 2 hours: perennial_now() - now() = ' || (perennial_now() - now())::text;
TRUNCATE perennial_attempt_queue, perennial_wake_up_queue;
