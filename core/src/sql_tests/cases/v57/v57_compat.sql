-- test suite: with the
-- facts at its end; it runs on v56_compat.sql:
-- test suite: with the
-- facts at its end; it runs on v55_compat.sql:
-- test suite: with the facts at
-- its end; it runs on v54_compat.sql:
-- test suite: with the facts at
-- its end; it runs on v53_compat.sql:
-- test suite: with the facts
-- at its end; it runs on v52_compat.sql: a trigger of the scratch schema that lets an insert
-- or an update written for run on It fills the two facts of a workflow run that adds and that such a
-- statement does not name: origin and pause_event_seq (0 in
-- a paused state, NULL in the others). It is used only by the replays of and by the checks
-- derived from inputs (correctness_v52.sql, plans_v52.sql), none of which tests these two facts. The DDL check
-- (ddl_check_v52.sql) and the cases (amendments_v52.sql) run without it, and name every value.
CREATE FUNCTION bench_v52_compat() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.origin IS NULL THEN
        NEW.origin := CASE WHEN NEW.parent_workflow_run_id IS NULL THEN 1 ELSE 3 END;
    END IF;
    IF NEW.pause_reason IS NULL THEN
        NEW.pause_event_seq := NULL;
    ELSIF NEW.pause_event_seq IS NULL THEN
        NEW.pause_event_seq := 0;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v52_compat BEFORE INSERT OR UPDATE ON perennial_workflow_runs
    FOR EACH ROW EXECUTE FUNCTION bench_v52_compat();
-- The release statement, the reaper and the end batch of name no child process exit. For a seat
-- end code that follows a child process exit, the trigger writes exit_kind 5 (not seen), the one value that needs no
-- exit value; the replays test no exit fact.
CREATE FUNCTION bench_v52_compat_exit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.exit_kind IS NULL AND NEW.ended_how IN (7, 8, 11, 12, 13, 14, 16, 21, 24, 25) THEN
        NEW.exit_kind := 5;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v52_compat_exit BEFORE INSERT ON perennial_workflow_run_wake_ups
    FOR EACH ROW EXECUTE FUNCTION bench_v52_compat_exit();
CREATE TRIGGER bench_v52_compat_exit BEFORE INSERT ON perennial_task_run_ends
    FOR EACH ROW EXECUTE FUNCTION bench_v52_compat_exit();
CREATE TRIGGER bench_v52_compat_exit BEFORE INSERT ON perennial_task_run_superseded_attempts
    FOR EACH ROW EXECUTE FUNCTION bench_v52_compat_exit();
-- a quarantine carries its feed position; a statement
-- written for sets or clears the reason only.
CREATE FUNCTION bench_v53_compat_quarantine() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.quarantine_reason IS NULL THEN
        NEW.quarantined_at := NULL;
    ELSIF NEW.quarantined_at IS NULL THEN
        NEW.quarantined_at := perennial_now();
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v53_compat_quarantine BEFORE INSERT OR UPDATE ON perennial_workflow_runs
    FOR EACH ROW EXECUTE FUNCTION bench_v53_compat_quarantine();
-- a signal stores its request id and its first answer, and always a dedup digest; a statement
-- written for names neither the first two and can leave the third NULL.
CREATE FUNCTION bench_v53_compat_signal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.request_id := coalesce(NEW.request_id, uuidv7());
    NEW.dedup_digest := coalesce(NEW.dedup_digest, md5('request|' || NEW.request_id)::uuid);
    NEW.accept_answer := coalesce(NEW.accept_answer, CASE WHEN NEW.consumed_by_step_seq IS NULL THEN 2 ELSE 1 END);
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v53_compat_signal BEFORE INSERT ON perennial_workflow_run_signals
    FOR EACH ROW EXECUTE FUNCTION bench_v53_compat_signal();
-- a workflow run has a due time and an end position exactly with
-- its end; a statement written for names neither.
CREATE FUNCTION bench_v54_compat_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.due_at := coalesce(NEW.due_at, NEW.started_at);
    IF NEW.ended_at IS NULL THEN
        NEW.ended_xact_id := NULL;
    ELSIF NEW.ended_xact_id IS NULL THEN
        NEW.ended_xact_id := pg_current_xact_id()::text::bigint;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v54_compat_run BEFORE INSERT OR UPDATE ON perennial_workflow_runs
    FOR EACH ROW EXECUTE FUNCTION bench_v54_compat_run();
-- a task run end names its task and its origin; a statement written for names neither. The values come
-- from the task run, or from its queue entry when the check wrote no task run row; else task 1, origin 1.
CREATE FUNCTION bench_v54_compat_end() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.task_name_id IS NULL OR NEW.origin IS NULL THEN
        SELECT coalesce(NEW.task_name_id, t.task_name_id), coalesce(NEW.origin, t.origin)
        INTO NEW.task_name_id, NEW.origin
        FROM perennial_task_runs t WHERE t.id = NEW.task_run_id AND t.retention_class_id = NEW.retention_class_id;
    END IF;
    IF NEW.task_name_id IS NULL OR NEW.origin IS NULL THEN
        SELECT coalesce(NEW.task_name_id, e.task_name_id), coalesce(NEW.origin, e.origin)
        INTO NEW.task_name_id, NEW.origin
        FROM perennial_attempt_queue e WHERE e.task_run_id = NEW.task_run_id;
    END IF;
    NEW.task_name_id := coalesce(NEW.task_name_id, 1);
    NEW.origin := coalesce(NEW.origin, 1);
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v54_compat_end BEFORE INSERT ON perennial_task_run_ends
    FOR EACH ROW EXECUTE FUNCTION bench_v54_compat_end();
-- a wait for first or a wait for all named whether the end request is a member. the end
-- request is a signal of the reserved name; the column names_end_request is gone, so this trigger is gone.
-- a run of origin 2 names the fire that made it; a statement written for names a scheduler fire
-- with no skipped fire time.
CREATE FUNCTION bench_v55_compat_fire() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.origin = 2 THEN
        NEW.fired_by := coalesce(NEW.fired_by, 1);
        NEW.skipped_before := coalesce(NEW.skipped_before, 0);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v55_compat_fire BEFORE INSERT ON perennial_task_runs
    FOR EACH ROW EXECUTE FUNCTION bench_v55_compat_fire();
CREATE TRIGGER bench_v55_compat_fire BEFORE INSERT ON perennial_workflow_runs
    FOR EACH ROW EXECUTE FUNCTION bench_v55_compat_fire();
-- a period class has its leaf width; a statement written for names none.
CREATE FUNCTION bench_v55_compat_class() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.kind = 1 AND NEW.leaf_days IS NULL THEN
        NEW.leaf_days := greatest(1, ceil(NEW.period_days / 16.0))::smallint;  -- the leaf width rule
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v55_compat_class BEFORE INSERT ON perennial_retention_classes
    FOR EACH ROW EXECUTE FUNCTION bench_v55_compat_class();
-- a signal stores the digest of its plain payload (payload_digest NOT NULL); a statement written for
-- names none. The check payloads are plain, so the trigger writes the md5 of the stored bytes.
CREATE FUNCTION bench_v56_compat_signal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.payload_digest := coalesce(NEW.payload_digest, md5(NEW.payload)::uuid);
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v56_compat_signal BEFORE INSERT ON perennial_workflow_run_signals
    FOR EACH ROW EXECUTE FUNCTION bench_v56_compat_signal();
-- a key stores the end kind of its run; a statement written for names no end kind: an ended key
-- ended completed. one window, keep (the generator writes keep where a statement named
-- replays_for).
CREATE FUNCTION bench_v56_compat_key() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state = 2 THEN
        NEW.end_kind := coalesce(NEW.end_kind, 1);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v56_compat_key BEFORE INSERT ON perennial_idempotency_keys
    FOR EACH ROW EXECUTE FUNCTION bench_v56_compat_key();
-- a schedule definition stores the request digest of its target and plain input; a statement written
-- for names none: the md5 of the stored input.
CREATE FUNCTION bench_v56_compat_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.request_digest := coalesce(NEW.request_digest, md5(NEW.input)::uuid);
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v56_compat_schedule BEFORE INSERT ON perennial_schedule_definitions
    FOR EACH ROW EXECUTE FUNCTION bench_v56_compat_schedule();
-- a task run deadline has its scope; a statement written for names a deadline with no scope: the
-- released deadline, before every attempt (2).
CREATE FUNCTION bench_v56_compat_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.deadline IS NOT NULL THEN
        NEW.deadline_scope := coalesce(NEW.deadline_scope, 2);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v56_compat_deadline BEFORE INSERT ON perennial_task_runs
    FOR EACH ROW EXECUTE FUNCTION bench_v56_compat_deadline();
-- a run limit declares WAIT (1) or REFUSE (2); a statement written for names none: WAIT, the
-- behaviour.
CREATE FUNCTION bench_v57_compat_run_limit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.when_full := coalesce(NEW.when_full, 1);
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v57_compat_run_limit BEFORE INSERT ON perennial_run_limits
    FOR EACH ROW EXECUTE FUNCTION bench_v57_compat_run_limit();
-- a value name is owned by a task or a workflow; a statement written for names a workflow.
CREATE FUNCTION bench_v57_compat_value_name() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.owner_kind := coalesce(NEW.owner_kind, CASE WHEN NEW.task_name_id IS NOT NULL THEN 1 ELSE 2 END);
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v57_compat_value_name BEFORE INSERT ON perennial_value_names
    FOR EACH ROW EXECUTE FUNCTION bench_v57_compat_value_name();
-- a schedule's state row holds its firing state; a statement written for names none: firing.
CREATE FUNCTION bench_v57_compat_schedule_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.firing_state := coalesce(NEW.firing_state, 1);
    RETURN NEW;
END $$;
CREATE TRIGGER bench_v57_compat_schedule_state BEFORE INSERT ON perennial_schedule_state
    FOR EACH ROW EXECUTE FUNCTION bench_v57_compat_schedule_state();
-- a test view of the entries of both queue tables, read by the check expressions of the earlier cases
-- that name an entry by its run id alone (never by a path statement: every path statement names its table).
CREATE VIEW bench_entries AS
SELECT task_run_id AS subject_id, 1::smallint AS kind, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until,
       claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, stop_requested_at, deadline, route_id, worker_id,
       task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id,
       queue_stripe, cluster_stripe
FROM perennial_attempt_queue
UNION ALL
SELECT workflow_run_id, 2::smallint, NULL::uuid, limit_key_digest, due_at, arrives_at, NULL::timestamptz, claimed_at,
       parked_at, claim_generation, limit_wait_seq, NULL::timestamptz, NULL::timestamptz, deadline, route_id, worker_id,
       NULL::integer, run_limit_id, priority, state, NULL::smallint, NULL::smallint, NULL::smallint, NULL::smallint,
       NULL::smallint, retention_class_id, queue_stripe, cluster_stripe
FROM perennial_wake_up_queue;
