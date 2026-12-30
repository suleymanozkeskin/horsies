-- test suite. Run after in the same search_path. Written by
-- from v56_setup.sql: 14-day period classes, the leaves of the task run
-- published values, the registry inserts in foreign key order, RUN_LIMIT_FULL, the sweep marks, the feed counter
-- and its first leaves, no xact_id_max. v56_setup.sql was: the error codes of (DEADLINE_PASSED_WHILE_QUEUE_PAUSED; and
-- CANCELLED_BY_RUN, the code of a task run that a run cancelled; WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP).
-- v55_setup.sql was: the leaf width of each period class, the cluster settings row with
-- batches_at_once and no schedule_fire_record_days, the error codes of and the leaves of the
-- output chunks and of the signal replies. v54_setup.sql was written by
-- from v53_setup.sql: the registries (the run limit columns of task names and versions, the
-- hook target list of a version, the drain request columns of a worker), the error code of and
-- the cluster settings row with schedule_fire_record_days. v53_setup.sql was written by
-- from v52_setup.sql: the cluster settings row, the operator command sweep mark
-- , the error code of. v52_setup.sql was: task names with their kind, queue, options and registrant; the
-- code names of; the row of cluster settings and the sweep mark (amendment
-- 38). v51_setup.sql was: the engine error codes carry their public names (, 9, 10, 11
-- and 16). v5_setup.sql was has reaped_at. A copy of
-- with the registries (declared execution modes, wake-up routes with their mode) and the
-- table name perennial_workflow_run_wake_ups.
-- Retention classes, leaf partitions (UTC yesterday, today, tomorrow by default), registries. Same layout as
-- v2_setup.sql, so the two designs differ only in their own DDL. Classes: 1 task 14 days, 2 task forever, 3 workflow
-- 14 days, 4 workflow forever. psql variables: leaf_days (default 3), steps_ff (the steps leaf fillfactor, default 80).
\set ON_ERROR_STOP on
\if :{?leaf_days}
\else
\set leaf_days 3
\endif
\if :{?steps_ff}
\else
\set steps_ff 80
\endif
SELECT set_config('bench.leaf_days', :'leaf_days', false);
SELECT set_config('bench.steps_ff', :'steps_ff', false);

INSERT INTO perennial_retention_classes (retention_class_id, family, kind, period_days, leaf_days) VALUES
    (1, 1, 1, 14, 1), (2, 1, 2, NULL, NULL), (3, 2, 1, 14, 1), (4, 2, 2, NULL, NULL);

CREATE FUNCTION bench_day_uuid(p_day date) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
    SELECT (substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-0000-0000-000000000000')::uuid
    FROM (SELECT lpad(to_hex((extract(epoch FROM (p_day::timestamp AT TIME ZONE 'UTC')) * 1000)::bigint), 12, '0') AS h) s
$$;

DO $$
DECLARE
    v_task_tables text[] := ARRAY['perennial_task_runs', 'perennial_task_run_ends', 'perennial_task_run_superseded_attempts',
        'perennial_task_run_output', 'perennial_task_run_published_values', 'perennial_attempt_drain_releases'];
    v_flow_tables text[] := ARRAY['perennial_workflow_runs', 'perennial_workflow_run_steps',
        'perennial_workflow_run_step_outcomes', 'perennial_workflow_run_signals', 'perennial_workflow_run_published_values',
        'perennial_workflow_run_wake_ups', 'perennial_workflow_run_events', 'perennial_workflow_run_signal_replies'];
    v_id_column jsonb := '{"perennial_task_runs": "id", "perennial_task_run_ends": "task_run_id",
        "perennial_task_run_superseded_attempts": "task_run_id", "perennial_workflow_runs": "id",
        "perennial_workflow_run_steps": "workflow_run_id", "perennial_workflow_run_step_outcomes": "workflow_run_id",
        "perennial_workflow_run_signals": "workflow_run_id", "perennial_workflow_run_published_values": "workflow_run_id",
        "perennial_workflow_run_wake_ups": "workflow_run_id", "perennial_workflow_run_events": "workflow_run_id",
        "perennial_task_run_output": "task_run_id", "perennial_workflow_run_signal_replies": "workflow_run_id",
        "perennial_task_run_published_values": "task_run_id", "perennial_attempt_drain_releases": "task_run_id"}';
    v_table text;
    v_class int;
    v_day date;
    v_today date := (now() AT TIME ZONE 'UTC')::date;
    v_settings text := 'fillfactor = 100, autovacuum_vacuum_insert_scale_factor = 0, '
        || 'autovacuum_vacuum_insert_threshold = 100000, autovacuum_freeze_min_age = 0';
BEGIN
    FOREACH v_table IN ARRAY v_task_tables || v_flow_tables LOOP
        FOR v_class IN 1..4 LOOP
            CONTINUE WHEN v_class IN (1, 2) AND NOT (v_table = ANY (v_task_tables));
            IF v_class IN (2, 4) THEN
                EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES IN (%s) WITH (%s)',
                    v_table || '_c' || v_class, v_table, v_class, v_settings);
            ELSE
                EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES IN (%s) PARTITION BY RANGE (%I)',
                    v_table || '_c' || v_class, v_table, v_class, v_id_column ->> v_table);
                FOR v_day IN SELECT v_today + k FROM generate_series(2 - current_setting('bench.leaf_days')::int, 1) k LOOP
                    EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L) WITH (%s)',
                        v_table || '_c' || v_class || '_' || to_char(v_day, 'YYYYMMDD'),
                        v_table || '_c' || v_class, bench_day_uuid(v_day), bench_day_uuid(v_day + 1),
                        CASE WHEN v_table IN ('perennial_workflow_runs') THEN
                            'fillfactor = 70, autovacuum_vacuum_insert_scale_factor = 0'
                        WHEN v_table IN ('perennial_workflow_run_steps') THEN
                            'fillfactor = ' || current_setting('bench.steps_ff') || ', autovacuum_vacuum_insert_scale_factor = 0'
                        WHEN v_table IN ('perennial_workflow_run_signals') THEN
                            'fillfactor = 90, autovacuum_vacuum_insert_scale_factor = 0'
                        ELSE v_settings END);
                END LOOP;
            END IF;
        END LOOP;
    END LOOP;
END $$;

-- One catalog row per class and day; range_id is the second key of the id range lock.
INSERT INTO perennial_partition_ranges (lower_id, upper_id, closed_at, dropped_at, range_id, retention_class_id, state)
SELECT bench_day_uuid(d), bench_day_uuid(d + 1), NULL, NULL, row_number() OVER (ORDER BY l, d), l, 1
FROM (VALUES (1), (3)) classes(l),
     (SELECT ((now() AT TIME ZONE 'UTC')::date + k) AS d
      FROM generate_series(2 - current_setting('bench.leaf_days')::int, 1) k) days;

CREATE FUNCTION bench_range_id(p_class smallint, p_id uuid) RETURNS integer LANGUAGE sql STABLE AS $$
    SELECT range_id FROM perennial_partition_ranges
    WHERE retention_class_id = p_class AND lower_id <= p_id AND upper_id > p_id
$$;

-- Registries
-- the referenced registry rows first (the registry foreign keys)
INSERT INTO perennial_queues VALUES (1, 50, 1, 'default'), (2, 50, 1, 'wakeups');
INSERT INTO perennial_task_options VALUES (1, '00000000-0000-0000-0000-000000000001', decode(repeat('0a', 60), 'hex'));
INSERT INTO perennial_workers (worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, drain_requested_at,
    drain_command_id, pid, hostname, process_name, capabilities, schema_version, death_span, settle_span, claim_lease)
SELECT w, 0, now(), now(), NULL, NULL, NULL, NULL, 4000 + w, 'bench-host', 'bench-worker', decode(repeat('04', 64), 'hex'), 1, interval '185 seconds', interval '35 seconds', interval '60 seconds'
FROM generate_series(1, 200) w;
INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, run_limit_id, queue_id, kind,
    execution_mode, run_limit_scope, name, retention_class_id)
VALUES (1, 1, 1, NULL, 1, 1, 1, NULL, 'bench.task', 1), (2, 1, 1, NULL, 1, 1, 2, NULL, 'bench.step', 1),
    (3, 1, 1, NULL, 1, 1, 2, NULL, 'bench.join', 1);
INSERT INTO perennial_workflows VALUES (1, 1, 'bench.graph'), (2, 2, 'bench.durable');
INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
    wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids,
    run_deadline_kind, registered_at, retention_class_id)
VALUES (1, 1, NULL, 2, 50, 1, 2, NULL, NULL, 2, perennial_now(), 3), (2, 2, NULL, 2, 50, 1, 2, NULL, NULL, 2, perennial_now(), 3);
-- attempt routes (queue 1, isolated) and (queue 1, shared async); per workflow version a declared wake-up route
-- (shared async) and its ISOLATED wake-up route
INSERT INTO perennial_claim_routes VALUES (1, NULL, 1, 1, 1), (2, NULL, 1, 1, 2), (3, 1, 2, 2, 2), (4, 2, 2, 2, 2),
    (5, 1, 2, 2, 1), (6, 2, 2, 2, 1);
INSERT INTO perennial_route_priorities VALUES (3, 50), (4, 50), (5, 50), (6, 50);
INSERT INTO perennial_error_codes VALUES (1, 'TASK_CANCELLED'), (2, 'ATTEMPT_LOST_WITH_WORKER'),
    (3, 'DEADLINE_PASSED_BEFORE_ATTEMPT'), (4, 'BENCH_FAILED'), (5, 'ATTEMPT_LOST_AT_WORKER_SHUTDOWN'),
    (6, 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS'), (7, 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS'),
    (8, 'ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED'), (10, 'ATTEMPT_LOST_SEAT_LEASE_EXPIRED'),
    (11, 'ATTEMPT_LOST_SEAT_DEFECT'),
    (12, 'NEIGHBOUR_BLOCKED_LOOP'), (13, 'NEIGHBOUR_STUCK'), (14, 'TASK_BLOCKED_EVENT_LOOP'), (15, 'TASK_STUCK'),
    (16, 'TASK_TIMEOUT'), (17, 'INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT'), (18, 'STORED_INPUT_UNREADABLE'),
    (20, 'CHILD_DEPTH_LIMIT_REACHED'), (21, 'WORKFLOW_VERSION_NOT_REGISTERED'),
    (22, 'STEP_INPUT_REFUSED'), (23, 'VALUE_TOO_LARGE_TO_PUBLISH'), (24, 'RESULT_TOO_LARGE'),
    (25, 'VALUE_TOO_LARGE_TO_RECORD'), (26, 'DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE'),
    (27, 'WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE'), (28, 'END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE'),
    (29, 'SIGNAL_ALREADY_REPLIED'), (30, 'RUN_NOT_FOUND'), (31, 'DEADLINE_PASSED_WHILE_QUEUE_PAUSED'),
    (32, 'CANCELLED_BY_RUN'), (33, 'WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP'), (34, 'RUN_LIMIT_FULL'),
    (35, 'REFUSED_BY_RUN_LIMIT'), (36, 'INLINE_STEP_STOPPED_BY_DATABASE_FAILURE');
INSERT INTO perennial_cluster_settings (registered_at, stored_value_limit_kind, stored_value_limit, registered_by, cluster_cap,
    worker_snapshot_days, incident_record_days, request_record_days, batches_at_once)
VALUES (now(), 1, 267386880, 1, NULL, 30, 30, 30, 0);
INSERT INTO perennial_sweep_marks (deleted_below, record_kind) VALUES ('-infinity', 1), ('-infinity', 2);
-- the feed counter and two leaves ahead of it (one leaf per call, as the partition manager makes them)
INSERT INTO perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at) VALUES (1, 1, pg_current_xact_id()::text::bigint, '{}', '-infinity') ON CONFLICT ((true)) DO NOTHING;
SELECT perennial_feed_make_leaf(67108864, 2);
SELECT perennial_feed_make_leaf(67108864, 2);
SELECT perennial_feed_make_leaf(67108864, 2);

-- The partition manager pass of the summary of complete BRIN ranges, and one ANALYZE of each
-- open leaf at the first pass that finds a complete BRIN range in it (the leaf then holds 32 or more heap pages).
-- bench_summary_log records each pass; bench_analyzed records each ANALYZE.
CREATE TABLE bench_summary_log (s0 numeric, s1 numeric, p1 bigint, p2 bigint, p3 bigint, n1 bigint, n2 bigint, n3 bigint);
CREATE TABLE bench_analyzed (leaf regclass PRIMARY KEY, at timestamptz NOT NULL);
CREATE FUNCTION bench_analyze_once(p_leaf regclass, p_pos bigint) RETURNS int LANGUAGE plpgsql AS $$
BEGIN
    IF p_pos > 0 AND NOT EXISTS (SELECT 1 FROM bench_analyzed WHERE leaf = p_leaf) THEN
        EXECUTE 'ANALYZE ' || p_leaf::text;
        INSERT INTO bench_analyzed VALUES (p_leaf, clock_timestamp());
        RETURN 1;
    END IF;
    RETURN 0;
END $$;
