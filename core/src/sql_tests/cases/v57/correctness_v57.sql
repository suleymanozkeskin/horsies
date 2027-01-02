-- test suite,: the attempt entries are rows of
-- perennial_attempt_queue (key task_run_id) and the wake-up entries rows of perennial_wake_up_queue (key
-- workflow_run_id); a statement that named both kinds or none names both tables, one part per table in
-- one statement; the inserts of the feed facts write their group rows into perennial_feed_pending in the same
-- statement; no xact_id where removed it; the progress lock is the publish fence of a task run's
-- published value; the cases whose answer changes are marked ''. Run after,
-- v57_setup.sql and v57_compat.sql. correctness_v56.sql:
-- test suite,: every insert names its columns
-- (the end request columns of a run are gone, a signal names its payload digest, a key its two windows
-- and its end kind); every time read is perennial_now or perennial_clock_timestamp. Run after
-- , v56_setup.sql and v56_compat.sql. correctness_v55.sql:
-- test suite,: the checks of queue entry state 7,
-- the claim gate and the output fence are at the end. Run after
-- , v55_setup.sql and v55_compat.sql (run.sh item ddl). correctness_v54.sql:
-- test suite,: the workflow run insert names the
-- columns; the checks of queue
-- entry state 6 are at the end. Run after,
-- v54_setup.sql and v54_compat.sql (run.sh item ddl). correctness_v53.sql:
-- test suite,: the workflow run insert names the
-- columns; run after
-- , v53_setup.sql and v53_compat.sql (run.sh item ddl). correctness_v52.sql:
-- test suite: every path of that touches an attempt entry, on claim shape,
-- with the stop requested state (5) of and the release of a claim with no body,
-- checked step by step on ( gives the argument; this file checks
-- its claims on rows). Run in a schema after, v52_setup.sql and v52_compat.sql (run.sh item
-- ddl). with (correctness_v52_part4.sql). (itself written by
-- from ): the end, the reaper and the progress lock take state 3 or 5;
-- are the checks; (correctness_v51_part3.sql) checks the stop requested state.
-- Each check prints "CHECK ok: <name>"; a failed check raises and stops the script (ON_ERROR_STOP).
-- The statements are the statements of with the batch size, the lease and the route as parameters.
-- Index membership is checked through the predicate columns: by the CHECKs, the claim index holds exactly the waiting
-- attempts (claimed_at IS NULL AND parked_at IS NULL), the lease index exactly the claimed and begun attempts
-- (claimed_at IS NOT NULL), the deadline index exactly the waiting and parked attempts with a deadline.
\set ON_ERROR_STOP on
\pset pager off

CREATE FUNCTION bench_check(p_name text, p_ok boolean) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    IF p_ok IS NOT TRUE THEN
        RAISE EXCEPTION 'CHECK FAILED: %', p_name;
    END IF;
    RETURN 'CHECK ok: ' || p_name;
END $$;

INSERT INTO perennial_route_priorities (route_id, priority) VALUES (1, 50), (2, 50) ON CONFLICT DO NOTHING;
CREATE TABLE perennial_workflow_runs_c3x PARTITION OF perennial_workflow_runs FOR VALUES IN (5);
INSERT INTO perennial_retention_classes VALUES (5, 2, 1, 7);

-- Which index of the attempts partition holds the entry (by its predicate columns): claim, lease, parked or none.
CREATE FUNCTION bench_place(p_id uuid) RETURNS text LANGUAGE sql AS $f$
SELECT coalesce((SELECT CASE WHEN claimed_at IS NULL AND parked_at IS NULL THEN 'claim'
                             WHEN claimed_at IS NOT NULL THEN 'lease'
                             ELSE 'parked' END
                 FROM perennial_attempt_queue WHERE task_run_id = p_id), 'none')
$f$;
CREATE FUNCTION bench_hot() RETURNS TABLE (upd bigint, hot bigint) LANGUAGE sql AS $f$
SELECT pg_stat_get_xact_tuples_updated('perennial_attempt_queue'::regclass),
       pg_stat_get_xact_tuples_hot_updated('perennial_attempt_queue'::regclass)
$f$;

-- The send: one waiting entry (origin 1, or origin 4 with its workflow run), suspect count 0, claims 0.
CREATE FUNCTION bench_send(p_id uuid, p_due timestamptz, p_origin int DEFAULT 1, p_run uuid DEFAULT NULL,
                           p_deadline timestamptz DEFAULT NULL, p_route int DEFAULT 1) RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, step_seq) VALUES (p_id, p_run, p_due, NULL, NULL, NULL, NULL, NULL, p_deadline, p_route, NULL, 1, 50, 1, 1, 0, p_origin, 0, 1,
        NULL, NULL, CASE WHEN p_origin = 4 THEN 1 END)
$f$;

-- The claim (2.1.2): its worker row FOR SHARE with dead_at IS NULL first (no row: the worker was declared dead;
-- claim nothing); the take reads only the claim index; one generation per statement; the claim count stops at
-- 32,767.
CREATE FUNCTION bench_claim(p_worker int, p_n int, p_lease interval, p_route int DEFAULT 1)
RETURNS TABLE (subject_id uuid, gen bigint) LANGUAGE sql AS $f$
WITH w AS MATERIALIZED (SELECT worker_id FROM perennial_workers WHERE worker_id = p_worker AND dead_at IS NULL
                        FOR SHARE),
g AS MATERIALIZED (SELECT nextval('perennial_claim_generation') AS gen),
c AS (SELECT e.task_run_id FROM perennial_attempt_queue e, w
      WHERE e.route_id = p_route AND e.priority = 50
        AND e.claimed_at IS NULL AND e.parked_at IS NULL AND e.due_at <= perennial_now()
        AND (e.deadline IS NULL OR e.deadline > perennial_now())
      ORDER BY e.due_at, e.task_run_id LIMIT p_n FOR UPDATE OF e SKIP LOCKED)
UPDATE perennial_attempt_queue e
SET state = 2, worker_id = p_worker, claim_generation = g.gen, lease_until = perennial_now() + p_lease,
    claimed_at = perennial_now(), claims = least(e.claims + 1, 32767)
FROM c, g WHERE e.task_run_id = c.task_run_id
RETURNING e.task_run_id, e.claim_generation
$f$;

-- The begin of origins 1, 2, 3, 6 (2.1.3): HOT; it keeps lease_until.
CREATE FUNCTION bench_begin(p_worker int, p_ids uuid[], p_gen bigint) RETURNS bigint LANGUAGE sql AS $f$
WITH u AS (UPDATE perennial_attempt_queue e
    SET state = 3, begun_at = greatest(perennial_now(), e.claimed_at)
    WHERE e.task_run_id = ANY (p_ids) AND e.claim_generation = p_gen AND e.worker_id = p_worker
      AND e.state = 2 AND e.lease_until > perennial_now() AND e.due_at <= perennial_now()
      AND (e.deadline IS NULL OR e.deadline > perennial_clock_timestamp())
      AND e.origin IN (1, 2, 3, 6)
    RETURNING 1)
SELECT count(*) FROM u
$f$;

-- The begin of a step attempt (origin 4): its run's state read in the same statement (the lock S is not needed in a
-- single-session check). It begins only in an active run.
CREATE FUNCTION bench_begin_step(p_worker int, p_id uuid, p_gen bigint, p_run uuid) RETURNS bigint LANGUAGE sql AS $f$
WITH r AS MATERIALIZED (SELECT id, state FROM perennial_workflow_runs WHERE retention_class_id = 5 AND id = p_run),
u AS (UPDATE perennial_attempt_queue e
    SET state = 3, begun_at = greatest(perennial_now(), e.claimed_at)
    FROM r
    WHERE e.task_run_id = p_id AND e.claim_generation = p_gen AND e.worker_id = p_worker
      AND e.state = 2 AND e.lease_until > perennial_now() AND e.due_at <= perennial_now()
      AND (e.deadline IS NULL OR e.deadline > perennial_clock_timestamp())
      AND e.origin = 4 AND r.id = e.workflow_run_id AND r.state = 1
    RETURNING 1)
SELECT count(*) FROM u
$f$;

-- The begin's park (RUN_PAUSED, RUN_QUARANTINED): state 4, parked_at; the claim facts and the lease cleared.
CREATE FUNCTION bench_park(p_id uuid) RETURNS bigint LANGUAGE sql AS $f$
WITH old AS (SELECT task_run_id FROM perennial_attempt_queue WHERE task_run_id = p_id AND state IN (1, 2)
             FOR UPDATE),
u AS (UPDATE perennial_attempt_queue e
      SET state = 4, parked_at = perennial_now(), worker_id = NULL, claim_generation = NULL, lease_until = NULL,
          claimed_at = NULL, queue_stripe = NULL, cluster_stripe = NULL
      FROM old WHERE e.task_run_id = old.task_run_id RETURNING 1)
SELECT count(*) FROM u
$f$;
-- The restore of resume or unblock: parked -> waiting, due_at unchanged.
CREATE FUNCTION bench_restore(p_id uuid) RETURNS bigint LANGUAGE sql AS $f$
WITH u AS (UPDATE perennial_attempt_queue e SET state = 1, parked_at = NULL
           WHERE e.task_run_id = p_id AND e.state = 4 RETURNING 1)
SELECT count(*) FROM u
$f$;

-- The end (2.1.4): the fenced delete.
CREATE FUNCTION bench_end(p_worker int, p_ids uuid[], p_gen bigint) RETURNS bigint LANGUAGE sql AS $f$
WITH d AS (DELETE FROM perennial_attempt_queue e
    WHERE e.task_run_id = ANY (p_ids) AND e.claim_generation = p_gen AND e.worker_id = p_worker
      AND e.state IN (3, 5)
    RETURNING 1)
SELECT count(*) FROM d
$f$;

-- The end with a retry: the fenced delete and the new entry of attempt + 1, waiting, due after the
-- backoff, on p_route (the route of the entry it replaces, or the ISOLATED route of its queue for a culprit or a solo
-- suspect), with the suspect count p_suspects.
CREATE FUNCTION bench_retry(p_worker int, p_id uuid, p_gen bigint, p_backoff interval, p_route int, p_suspects int)
RETURNS bigint LANGUAGE sql AS $f$
WITH d AS (DELETE FROM perennial_attempt_queue e
    WHERE e.task_run_id = p_id AND e.claim_generation = p_gen AND e.worker_id = p_worker AND e.state = 3
    RETURNING e.task_run_id, e.attempt, e.origin, e.workflow_run_id, e.deadline, e.task_name_id, e.priority,
              e.retention_class_id),
i AS (INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, step_seq)
      SELECT d.task_run_id, d.workflow_run_id, perennial_now() + p_backoff, NULL, NULL, NULL, NULL, NULL, d.deadline, p_route,
             NULL, d.task_name_id, d.priority, 1, d.attempt + 1, 0, d.origin, p_suspects, d.retention_class_id,
             NULL, NULL, CASE WHEN d.origin = 4 THEN 1 END
      FROM d RETURNING 1)
SELECT count(*) FROM i
$f$;

-- Local probation (4.9): the end of an attempt lost in an unexplained shared-child death writes its retry already
-- claimed by the same worker: a new generation (taken after the delete), a lease, the claim time, claims 1, the
-- suspect count + 1. The entry is in the lease index, never in the claim index, so no other worker takes it.
CREATE FUNCTION bench_retry_held(p_worker int, p_id uuid, p_gen bigint, p_backoff interval, p_lease interval,
                                 p_route int) RETURNS bigint LANGUAGE sql AS $f$
WITH d AS (DELETE FROM perennial_attempt_queue e
    WHERE e.task_run_id = p_id AND e.claim_generation = p_gen AND e.worker_id = p_worker AND e.state = 3
    RETURNING e.task_run_id, e.attempt, e.origin, e.workflow_run_id, e.deadline, e.task_name_id, e.priority,
              e.retention_class_id, e.suspect_count, e.queue_stripe, e.cluster_stripe),
i AS (INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, step_seq)
      SELECT d.task_run_id, d.workflow_run_id, perennial_now() + p_backoff, perennial_now() + p_lease, perennial_now(), NULL,
             nextval('perennial_claim_generation'), NULL, d.deadline, p_route, p_worker, d.task_name_id, d.priority, 2, d.attempt + 1, 1, d.origin, d.suspect_count + 1, d.retention_class_id, d.queue_stripe,
             d.cluster_stripe, CASE WHEN d.origin = 4 THEN 1 END
      FROM d RETURNING claim_generation)
SELECT claim_generation FROM i
$f$;
-- The lease renewal of probation work (4.9): fenced like a begin; not HOT (lease_until is in the lease index).
CREATE FUNCTION bench_renew(p_worker int, p_id uuid, p_gen bigint, p_lease interval) RETURNS bigint LANGUAGE sql AS $f$
WITH u AS (UPDATE perennial_attempt_queue e SET lease_until = greatest(perennial_now(), e.claimed_at) + p_lease
           WHERE e.task_run_id = p_id AND e.claim_generation = p_gen AND e.worker_id = p_worker
             AND e.state = 2 AND e.lease_until > perennial_now()
           RETURNING 1)
SELECT count(*) FROM u
$f$;

-- The release (2.1.5: the worker, LEASE_ENDED): fence on the generation and state 2; due time and claims kept.
CREATE FUNCTION bench_release(p_id uuid, p_gen bigint) RETURNS bigint LANGUAGE sql AS $f$
WITH old AS (SELECT task_run_id FROM perennial_attempt_queue
             WHERE task_run_id = p_id AND claim_generation = p_gen AND state = 2 FOR UPDATE),
u AS (UPDATE perennial_attempt_queue e
      SET state = 1, worker_id = NULL, claim_generation = NULL, lease_until = NULL,
          claimed_at = NULL, queue_stripe = NULL, cluster_stripe = NULL
      FROM old WHERE e.task_run_id = old.task_run_id RETURNING 1)
SELECT count(*) FROM u
$f$;

-- The lease expiry pass (2.1.5): reads the lease index from the cursor, at most p_scan entries, up to perennial_now, and the
-- keys of its retry list p_sk by key; returns the claimed ones whose lease ended. Returns the released count, the
-- next cursor, and the next retry list: the candidates that a plain read still shows claimed with an ended lease
-- and that this call did not return (a holder had the row locked), at most p_scan keys.
CREATE FUNCTION bench_lease_pass(p_cl timestamptz, p_cs uuid, p_scan int, p_sk uuid[] DEFAULT '{}',
                                 OUT scanned bigint, OUT released bigint, OUT cl timestamptz, OUT cs uuid,
                                 OUT sk uuid[])
LANGUAGE sql AS $f$
WITH scan AS MATERIALIZED (
    SELECT e.task_run_id, e.lease_until, e.state FROM perennial_attempt_queue e
    WHERE e.claimed_at IS NOT NULL AND e.lease_until >= p_cl AND e.lease_until <= perennial_now()
      AND (e.lease_until, e.task_run_id) > (p_cl, p_cs)
    ORDER BY e.lease_until, e.task_run_id LIMIT p_scan),
cand AS MATERIALIZED (SELECT s.task_run_id FROM scan s WHERE s.state = 2 UNION SELECT unnest(p_sk)),
ended AS (SELECT e.task_run_id FROM perennial_attempt_queue e
          WHERE e.task_run_id = ANY (ARRAY(SELECT c.task_run_id FROM cand c))
            AND e.state = 2 AND e.lease_until <= perennial_now() FOR UPDATE SKIP LOCKED),
r AS (UPDATE perennial_attempt_queue e
      SET state = 1, worker_id = NULL, claim_generation = NULL, lease_until = NULL, claimed_at = NULL,
          queue_stripe = NULL, cluster_stripe = NULL
      FROM ended WHERE e.task_run_id = ended.task_run_id RETURNING e.task_run_id),
kept AS (SELECT e.task_run_id FROM perennial_attempt_queue e
         WHERE e.task_run_id = ANY (ARRAY(SELECT c.task_run_id FROM cand c))
           AND e.state = 2 AND e.lease_until <= perennial_now()
           AND e.task_run_id <> ALL (ARRAY(SELECT r.task_run_id FROM r))
         ORDER BY e.task_run_id LIMIT p_scan),
last AS (SELECT s.lease_until, s.task_run_id FROM scan s ORDER BY s.lease_until DESC, s.task_run_id DESC LIMIT 1)
SELECT (SELECT count(*) FROM scan), (SELECT count(*) FROM r),
       CASE WHEN (SELECT count(*) FROM scan) = p_scan THEN (SELECT lease_until FROM last) ELSE perennial_now() - interval '1 second' END,
       CASE WHEN (SELECT count(*) FROM scan) = p_scan THEN (SELECT task_run_id FROM last)
            ELSE '00000000-0000-0000-0000-000000000000'::uuid END,
       coalesce((SELECT array_agg(k.task_run_id ORDER BY k.task_run_id) FROM kept k), '{}')
$f$;

-- The deadline pass (2.1.5): waiting and parked attempts whose deadline passed (the deadline index); deleted.
CREATE FUNCTION bench_deadline_pass() RETURNS bigint LANGUAGE sql AS $f$
WITH c AS (SELECT task_run_id FROM perennial_attempt_queue
           WHERE deadline IS NOT NULL AND claimed_at IS NULL AND deadline <= perennial_clock_timestamp()
           ORDER BY deadline LIMIT 100 FOR UPDATE SKIP LOCKED),
d AS (DELETE FROM perennial_attempt_queue e USING c WHERE e.task_run_id = c.task_run_id RETURNING 1)
SELECT count(*) FROM d
$f$;

-- The task run cancel (2.8.1), policy pending or claimed only: waiting, claimed or parked: delete; begun: unchanged.
CREATE FUNCTION bench_cancel(p_id uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_state smallint;
BEGIN
    SELECT state INTO v_state FROM perennial_attempt_queue WHERE task_run_id = p_id FOR UPDATE;
    IF v_state IS NULL THEN RETURN 'absent'; END IF;
    IF v_state = 3 THEN RETURN 'unchanged'; END IF;
    DELETE FROM perennial_attempt_queue WHERE task_run_id = p_id;
    RETURN 'cancelled';
END $f$;

-- The reaper (4.5): the attempts of a dead worker from the lease index (heap filter worker_id): a begun attempt ends
-- (WORKER_CRASHED: deleted here), a claimed attempt is released. Keyset over (lease_until, subject_id).
CREATE FUNCTION bench_reaper(p_worker int) RETURNS TABLE (ended bigint, released bigint) LANGUAGE sql AS $f$
WITH mine AS MATERIALIZED (
    SELECT e.task_run_id, e.state FROM perennial_attempt_queue e
    WHERE e.claimed_at IS NOT NULL AND e.worker_id = p_worker
      AND e.lease_until >= '-infinity' AND e.lease_until <= 'infinity'   -- no upper bound (4.5)
    ORDER BY e.lease_until, e.task_run_id LIMIT 100 FOR UPDATE),
d AS (DELETE FROM perennial_attempt_queue e USING mine m
      WHERE e.task_run_id = m.task_run_id AND m.state IN (3, 5) RETURNING 1),
r AS (UPDATE perennial_attempt_queue e
      SET state = 1, worker_id = NULL, claim_generation = NULL, lease_until = NULL, claimed_at = NULL,
          queue_stripe = NULL, cluster_stripe = NULL
      FROM mine m WHERE e.task_run_id = m.task_run_id AND m.state = 2 RETURNING 1)
SELECT (SELECT count(*) FROM d), (SELECT count(*) FROM r)
$f$;

------------------------------------------------------------------------------------------------------------------------
\echo '1. send, claim (not HOT; leaves the claim index), begin (HOT; stays in the lease index), end'
SELECT '00000000-0000-7000-8000-000000000001'::uuid AS e1 \gset
SELECT bench_send(:'e1', perennial_now() - interval '10 seconds');
SELECT bench_check('send: the waiting entry is in the claim index', bench_place(:'e1') = 'claim');
BEGIN;
SELECT upd AS u0, hot AS h0 FROM bench_hot() \gset
SELECT gen AS g1 FROM bench_claim(1, 10, interval '1 second') \gset
SELECT bench_check('claim: one row updated, not HOT', (SELECT hot - :h0 = 0 AND upd - :u0 = 1 FROM bench_hot()));
COMMIT;
SELECT bench_check('claim: the entry left the claim index and is in the lease index', bench_place(:'e1') = 'lease');
SELECT bench_check('one live claim: a second claim while the lease is live takes nothing',
    (SELECT count(*) = 0 FROM bench_claim(2, 10, interval '60 seconds')));
SELECT pg_sleep(1.2);
SELECT bench_check('the take does not see a claimed entry whose lease ended',
    (SELECT count(*) = 0 FROM bench_claim(2, 10, interval '60 seconds')));
SELECT scanned AS s1, released AS r1, cl AS cl1, cs AS cs1 FROM bench_lease_pass('-infinity', '00000000-0000-0000-0000-000000000000', 1000) \gset
SELECT bench_check('the bounded lease pass returns it to waiting', :r1 = 1);
SELECT bench_check('after the lease pass: waiting, due time and claim count kept, back in the claim index',
    (SELECT state = 1 AND claimed_at IS NULL AND lease_until IS NULL AND claims = 1 AND due_at < perennial_now() - interval '9 seconds'
     FROM perennial_attempt_queue WHERE task_run_id = :'e1') AND bench_place(:'e1') = 'claim');
SELECT bench_check('the next lease pass from the cursor reads nothing new',
    (SELECT released = 0 FROM bench_lease_pass(:'cl1', :'cs1', 1000)));
SELECT gen AS g2 FROM bench_claim(2, 10, interval '60 seconds') \gset
SELECT bench_check('re-claim: a new, larger generation, claims = 2',
    (SELECT :g2 > :g1 AND claims = 2 AND worker_id = 2 FROM perennial_attempt_queue WHERE task_run_id = :'e1'));
SELECT bench_check('begin of the old generation is refused (LOST_CLAIM)', bench_begin(1, ARRAY[:'e1'::uuid], :g1) = 0);
BEGIN;
SELECT upd AS u0, hot AS h0 FROM bench_hot() \gset
SELECT bench_check('begin of the new generation succeeds', bench_begin(2, ARRAY[:'e1'::uuid], :g2) = 1);
SELECT bench_check('begin: HOT', (SELECT hot - :h0 = 1 AND upd - :u0 = 1 FROM bench_hot()));
COMMIT;
SELECT bench_check('begin: the entry keeps its lease end and stays in the lease index',
    (SELECT lease_until IS NOT NULL AND state = 3 FROM perennial_attempt_queue WHERE task_run_id = :'e1')
    AND bench_place(:'e1') = 'lease');
SELECT bench_check('a repeated begin writes nothing (ALREADY_BEGUN is classified by a read)',
    bench_begin(2, ARRAY[:'e1'::uuid], :g2) = 0);
SELECT bench_check('end of the old generation is refused', bench_end(1, ARRAY[:'e1'::uuid], :g1) = 0);
SELECT bench_check('end of the new generation deletes the entry', bench_end(2, ARRAY[:'e1'::uuid], :g2) = 1);

\echo '2. a begun attempt whose lease end passed: the lease pass reads it and leaves it alone'
SELECT '00000000-0000-7000-8000-000000000002'::uuid AS e2 \gset
SELECT bench_send(:'e2', perennial_now() - interval '1 second');
SELECT gen AS g3 FROM bench_claim(3, 10, interval '1 second') \gset
SELECT bench_check('begin within the lease', bench_begin(3, ARRAY[:'e2'::uuid], :g3) = 1);
SELECT pg_sleep(1.2);
SELECT bench_check('the lease pass reads the begun attempt and returns nothing',
    (SELECT scanned = 1 AND released = 0 FROM bench_lease_pass('-infinity', '00000000-0000-0000-0000-000000000000', 1000)));
SELECT bench_check('the begun attempt is still begun with its generation',
    (SELECT state = 3 AND claim_generation = :g3 FROM perennial_attempt_queue WHERE task_run_id = :'e2'));
SELECT bench_check('a stale claimer cannot take it (not in the claim index)',
    (SELECT count(*) = 0 FROM bench_claim(4, 10, interval '60 seconds')));
SELECT bench_check('its worker ends it', bench_end(3, ARRAY[:'e2'::uuid], :g3) = 1);

\echo '3. the lease pass and a late begin by the owner: the first to commit wins'
SELECT '00000000-0000-7000-8000-000000000003'::uuid AS e3 \gset
SELECT bench_send(:'e3', perennial_now() - interval '1 second');
SELECT gen AS g4 FROM bench_claim(5, 10, interval '1 second') \gset
SELECT pg_sleep(1.2);
SELECT bench_check('the begin after the lease ended is refused (LEASE_ENDED)', bench_begin(5, ARRAY[:'e3'::uuid], :g4) = 0);
SELECT bench_check('LEASE_ENDED: the owner releases its own claim', bench_release(:'e3', :g4) = 1);
SELECT bench_check('the lease pass then finds nothing to return',
    (SELECT released = 0 FROM bench_lease_pass('-infinity', '00000000-0000-0000-0000-000000000000', 1000)));
SELECT gen AS g5 FROM bench_claim(6, 10, interval '60 seconds') \gset
SELECT bench_check('a later claim takes it and begins', :g5 > :g4 AND bench_begin(6, ARRAY[:'e3'::uuid], :g5) = 1);
SELECT bench_check('end', bench_end(6, ARRAY[:'e3'::uuid], :g5) = 1);

\echo '4. the bounded lease pass walks in key order, at most p_scan entries per call'
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe)
SELECT ('00000000-0000-7000-8000-0000000001' || lpad(k::text, 2, '0'))::uuid, NULL, perennial_now() - interval '1 minute',
       perennial_now() - interval '30 seconds' + k * interval '1 millisecond', perennial_now() - interval '1 minute', NULL, 900 + k,
       CASE WHEN k % 2 = 0 THEN perennial_now() - interval '1 minute' END, NULL, 1, 7, 1, 50,
       CASE WHEN k % 2 = 0 THEN 3 ELSE 2 END, 1, 1, 1, 0, 1, NULL, NULL
FROM generate_series(1, 25) k;
SELECT scanned AS s4a, released AS r4a, cl AS cl4, cs AS cs4 FROM bench_lease_pass('-infinity', '00000000-0000-0000-0000-000000000000', 10) \gset
SELECT bench_check('call 1 reads 10 entries and returns the 5 claimed ones among them', :s4a = 10 AND :r4a = 5);
SELECT scanned AS s4b, released AS r4b, cl AS cl4b, cs AS cs4b FROM bench_lease_pass(:'cl4', :'cs4', 10) \gset
SELECT bench_check('call 2 continues from the last key', :s4b = 10 AND :r4b = 5);
SELECT scanned AS s4c, released AS r4c FROM bench_lease_pass(:'cl4b', :'cs4b', 10) \gset
SELECT bench_check('call 3 reads the last 5 and returns the 3 claimed ones', :s4c = 5 AND :r4c = 3);
SELECT bench_check('every claimed entry with an ended lease is back to waiting; every begun one is still begun',
    (SELECT count(*) FILTER (WHERE state = 2) = 0 AND count(*) FILTER (WHERE state = 1) = 13
            AND count(*) FILTER (WHERE state = 3) = 12
     FROM perennial_attempt_queue WHERE task_run_id::text LIKE '00000000-0000-7000-8000-0000000001%'));
DELETE FROM perennial_attempt_queue ;

\echo '5. park and restore (a paused run): the parked entry is in no claim or lease index'
SELECT '00000000-0000-7000-8000-000000000005'::uuid AS e5, '00000000-0000-7000-8000-0000000000a5'::uuid AS r5 \gset
WITH feed_w AS (INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, started_at, ended_at, ending_started_at, deadline, quarantine_event_seq, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, state_change_seq, run_trace_id, run_span_id) VALUES (:'r5', :'r5', NULL, :'r5', NULL, perennial_now(), NULL, NULL, NULL, NULL, NULL, NULL, 2, NULL, NULL, 1, 0, 1, 1, 0, NULL, 2, 1, NULL, NULL, 2, 0, 1, 0, 0, 1, NULL, NULL, 5, '\x00', NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id()) RETURNING id AS feed_subject, started_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(4::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT bench_send(:'e5', perennial_now() - interval '1 second', 4, :'r5');
SELECT gen AS g6 FROM bench_claim(7, 10, interval '60 seconds') \gset
SELECT bench_check('the begin of a step of a paused run does not begin it', bench_begin_step(7, :'e5', :g6, :'r5') = 0);
SELECT bench_check('RUN_PAUSED parks the entry: out of the lease index and out of the claim index',
    bench_park(:'e5') = 1 AND bench_place(:'e5') = 'parked');
SELECT bench_check('the claim does not take a parked entry', (SELECT count(*) = 0 FROM bench_claim(8, 10, interval '60 seconds')));
UPDATE perennial_workflow_runs SET state = 1, pause_reason = NULL WHERE id = :'r5' AND retention_class_id = 5;
SELECT bench_check('the restore puts it back into the claim index', bench_restore(:'e5') = 1 AND bench_place(:'e5') = 'claim');
SELECT gen AS g7 FROM bench_claim(8, 10, interval '60 seconds') \gset
SELECT bench_check('claimed and begun in the active run', bench_begin_step(8, :'e5', :g7, :'r5') = 1);
SELECT bench_check('end', bench_end(8, ARRAY[:'e5'::uuid], :g7) = 1);

\echo '6. the deadline pass reads waiting and parked attempts; a claimed one is ended by its begin'
SELECT bench_send('00000000-0000-7000-8000-000000000061', perennial_now() - interval '2 seconds', 1, NULL, perennial_now() + interval '1 second');
SELECT bench_send('00000000-0000-7000-8000-000000000062', perennial_now() - interval '2 seconds', 1, NULL, perennial_now() + interval '1 second');
SELECT gen AS g8 FROM bench_claim(9, 1, interval '60 seconds') \gset
SELECT pg_sleep(1.2);
SELECT bench_check('the deadline pass deletes the waiting one only', bench_deadline_pass() = 1);
SELECT bench_check('the claimed one is refused at its begin (DEADLINE_PASSED)',
    bench_begin(9, ARRAY['00000000-0000-7000-8000-000000000062'::uuid], :g8) = 0);
DELETE FROM perennial_attempt_queue ;

\echo '7. the task run cancel: waiting and claimed are cancelled; begun is unchanged (pending or claimed only)'
SELECT bench_send('00000000-0000-7000-8000-000000000071', perennial_now() - interval '1 second');
SELECT bench_check('cancel of a waiting entry', bench_cancel('00000000-0000-7000-8000-000000000071') = 'cancelled');
SELECT bench_send('00000000-0000-7000-8000-000000000072', perennial_now() - interval '1 second');
SELECT gen AS g9 FROM bench_claim(10, 10, interval '60 seconds') \gset
SELECT bench_check('cancel of a claimed entry', bench_cancel('00000000-0000-7000-8000-000000000072') = 'cancelled');
SELECT bench_check('the owner''s later begin finds no entry (LOST_CLAIM)',
    bench_begin(10, ARRAY['00000000-0000-7000-8000-000000000072'::uuid], :g9) = 0);
SELECT bench_send('00000000-0000-7000-8000-000000000073', perennial_now() - interval '1 second');
SELECT gen AS g10 FROM bench_claim(10, 10, interval '60 seconds') \gset
SELECT bench_check('begin', bench_begin(10, ARRAY['00000000-0000-7000-8000-000000000073'::uuid], :g10) = 1);
SELECT bench_check('cancel of a begun entry answers unchanged', bench_cancel('00000000-0000-7000-8000-000000000073') = 'unchanged');
DELETE FROM perennial_attempt_queue ;

\echo '8. the reaper: the claimed and begun attempts of a dead worker come from the lease index'
SELECT bench_send(('00000000-0000-7000-8000-00000000008' || k)::uuid, perennial_now() - interval '1 second') FROM generate_series(1, 4) k;
SELECT max(gen) AS g11 FROM bench_claim(11, 4, interval '60 seconds') \gset
SELECT bench_check('two of the four begin',
    bench_begin(11, ARRAY['00000000-0000-7000-8000-000000000081'::uuid, '00000000-0000-7000-8000-000000000082'::uuid], :g11) = 2);
SELECT bench_check('the reaper ends the 2 begun and releases the 2 claimed',
    (SELECT ended = 2 AND released = 2 FROM bench_reaper(11)));
SELECT bench_check('the dead worker owns no entry', (SELECT count(*) = 0 FROM (SELECT worker_id FROM perennial_attempt_queue UNION ALL
    SELECT worker_id FROM perennial_wake_up_queue) e WHERE worker_id = 11));
SELECT bench_check('the released ones are claimable again', (SELECT count(*) = 2 FROM bench_claim(12, 10, interval '60 seconds')));
DELETE FROM perennial_attempt_queue ;

\echo '9. retry: the new entry carries the suspect count; a culprit or solo retry goes to the ISOLATED route'
-- Bench routes (v4_setup.sql): route 1 = (queue 1, ISOLATED), route 2 = (queue 1, shared async).
SELECT '00000000-0000-7000-8000-000000000009'::uuid AS e9 \gset
SELECT bench_send(:'e9', perennial_now() - interval '1 second', 1, NULL, NULL, 2);
SELECT gen AS g12 FROM bench_claim(13, 10, interval '60 seconds', 2) \gset
SELECT bench_check('begin on the shared async route', bench_begin(13, ARRAY[:'e9'::uuid], :g12) = 1);
SELECT bench_check('the retry of a solo suspect (suspect count 2) is written on the ISOLATED route',
    bench_retry(13, :'e9', :g12, interval '0', 1, 2) = 1);
SELECT bench_check('the retry entry: attempt 2, waiting, ISOLATED route, suspect count 2, claims 0, claim index',
    (SELECT attempt = 2 AND state = 1 AND route_id = 1 AND suspect_count = 2 AND claims = 0
     FROM perennial_attempt_queue WHERE task_run_id = :'e9') AND bench_place(:'e9') = 'claim');
SELECT bench_check('a claim of the shared async route does not take it',
    (SELECT count(*) = 0 FROM bench_claim(14, 10, interval '60 seconds', 2)));
SELECT bench_check('a claim of the ISOLATED route takes it',
    (SELECT count(*) = 1 FROM bench_claim(14, 10, interval '60 seconds', 1)));
DELETE FROM perennial_attempt_queue ;

\echo '10. local probation: probation work (the retry kept claimed by its worker); renewals; a lease that still ends returns it to the queue'
SELECT '00000000-0000-7000-8000-000000000010'::uuid AS e10 \gset
SELECT bench_send(:'e10', perennial_now() - interval '1 second');
SELECT gen AS g13 FROM bench_claim(15, 10, interval '60 seconds') \gset
SELECT bench_check('begin', bench_begin(15, ARRAY[:'e10'::uuid], :g13) = 1);
SELECT bench_retry_held(15, :'e10', :g13, interval '0', interval '1 second', 1) AS g14 \gset
SELECT bench_check('probation work: claimed by the same worker, new larger generation, suspect count 1, lease index',
    (SELECT state = 2 AND worker_id = 15 AND claim_generation = :g14 AND :g14 > :g13 AND suspect_count = 1
            AND attempt = 2 AND claims = 1
     FROM perennial_attempt_queue WHERE task_run_id = :'e10') AND bench_place(:'e10') = 'lease');
SELECT bench_check('another worker''s claim cannot take the probation work', (SELECT count(*) = 0 FROM bench_claim(16, 10, interval '60 seconds')));
SELECT bench_check('the old generation cannot begin it', bench_begin(15, ARRAY[:'e10'::uuid], :g13) = 0);
SELECT bench_check('a renewal by its worker extends the lease', bench_renew(15, :'e10', :g14, interval '1 second') = 1);
SELECT bench_check('a renewal with the old generation writes nothing', bench_renew(15, :'e10', :g13, interval '1 second') = 0);
SELECT pg_sleep(1.2);
SELECT bench_check('no renewal: the lease ended; the renewal is refused', bench_renew(15, :'e10', :g14, interval '1 second') = 0);
SELECT bench_check('the lease pass returns it to the queue (it leaves local probation)',
    (SELECT released = 1 FROM bench_lease_pass('-infinity', '00000000-0000-0000-0000-000000000000', 1000)));
SELECT bench_check('back to waiting; the suspect count stays',
    (SELECT state = 1 AND suspect_count = 1 FROM perennial_attempt_queue WHERE task_run_id = :'e10'));
SELECT gen AS g15 FROM bench_claim(16, 10, interval '60 seconds') \gset
SELECT bench_check('another worker claims and begins it', :g15 > :g14 AND bench_begin(16, ARRAY[:'e10'::uuid], :g15) = 1);
SELECT bench_check('the generation of the probation work cannot begin or end it',
    bench_begin(15, ARRAY[:'e10'::uuid], :g14) = 0 AND bench_end(15, ARRAY[:'e10'::uuid], :g14) = 0);
SELECT bench_check('end', bench_end(16, ARRAY[:'e10'::uuid], :g15) = 1);

\echo '11. order: an older due entry first; a batch takes only due entries'
SELECT bench_send('00000000-0000-7000-8000-000000000111', perennial_now() - interval '5 seconds');
SELECT bench_send('00000000-0000-7000-8000-000000000112', perennial_now() - interval '6 seconds');
SELECT bench_send('00000000-0000-7000-8000-000000000113', perennial_now() + interval '1 hour');
SELECT bench_check('a batch of 1 takes the oldest due entry',
    (SELECT subject_id = '00000000-0000-7000-8000-000000000112' FROM bench_claim(17, 1, interval '60 seconds')));
SELECT bench_check('a batch of 10 takes only the due entries that remain',
    (SELECT count(*) = 1 FROM bench_claim(18, 10, interval '60 seconds')));
DELETE FROM perennial_attempt_queue ;
\echo '12. the begin does not begin probation work before its due time (NOT_DUE: the retry delay)'
SELECT '00000000-0000-7000-8000-000000000012'::uuid AS e12 \gset
SELECT bench_send(:'e12', perennial_now() - interval '1 second');
SELECT gen AS g20 FROM bench_claim(15, 10, interval '60 seconds') \gset
SELECT bench_check('begin', bench_begin(15, ARRAY[:'e12'::uuid], :g20) = 1);
SELECT bench_retry_held(15, :'e12', :g20, interval '2 seconds', interval '30 seconds', 1) AS g21 \gset
SELECT bench_check('probation work is claimed before its due time (the backoff of 2 s)',
    (SELECT state = 2 AND due_at > perennial_now() FROM perennial_attempt_queue WHERE task_run_id = :'e12'));
SELECT bench_check('its begin before the due time writes nothing (NOT_DUE)', bench_begin(15, ARRAY[:'e12'::uuid], :g21) = 0);
SELECT bench_check('NOT_DUE is classified by a read: claimed, this generation, lease live, not due',
    (SELECT state = 2 AND claim_generation = :g21 AND lease_until > perennial_now() AND due_at > perennial_now()
     FROM perennial_attempt_queue WHERE task_run_id = :'e12'));
SELECT pg_sleep(2.1);
SELECT bench_check('its begin after the due time begins it', bench_begin(15, ARRAY[:'e12'::uuid], :g21) = 1);
SELECT bench_check('end', bench_end(15, ARRAY[:'e12'::uuid], :g21) = 1);

\echo '13. a claim of a worker that was declared dead takes nothing; the claim count stops at 32,767'
SELECT '00000000-0000-7000-8000-000000000013'::uuid AS e13 \gset
SELECT bench_send(:'e13', perennial_now() - interval '1 second');
UPDATE perennial_workers SET dead_at = greatest(perennial_now(), alive_at) WHERE worker_id = 19 AND dead_at IS NULL;
SELECT bench_check('the claim of dead worker 19 takes nothing (its worker row has dead_at)',
    (SELECT count(*) = 0 FROM bench_claim(19, 10, interval '60 seconds')));
SELECT bench_check('the entry is still waiting, in the claim index', bench_place(:'e13') = 'claim');
UPDATE perennial_attempt_queue SET claims = 32767 WHERE task_run_id = :'e13';
SELECT gen AS g22 FROM bench_claim(20, 10, interval '60 seconds') \gset
SELECT bench_check('a live worker claims it; the claim count stays at 32,767 and the claim raises no error',
    (SELECT state = 2 AND worker_id = 20 AND claims = 32767 FROM perennial_attempt_queue WHERE task_run_id = :'e13'));
DELETE FROM perennial_attempt_queue ;

\echo '14. the lease expiry pass reads the keys of its retry list by key'
SELECT '00000000-0000-7000-8000-000000000141'::uuid AS e141, '00000000-0000-7000-8000-000000000142'::uuid AS e142 \gset
SELECT bench_send(:'e141', perennial_now() - interval '1 second');
SELECT bench_send(:'e142', perennial_now() - interval '1 second');
SELECT max(gen) AS g23 FROM bench_claim(21, 10, interval '1 second') \gset
SELECT bench_check('begin of one of the two', bench_begin(21, ARRAY[:'e142'::uuid], :g23) = 1);
SELECT pg_sleep(1.2);
-- the cursor is past both lease ends (a call that skipped them while a holder had them locked)
SELECT released AS r14, sk AS sk14 FROM bench_lease_pass(perennial_now() + interval '1 hour', '00000000-0000-0000-0000-000000000000', 1000,
    ARRAY[:'e141'::uuid, :'e142'::uuid]) \gset
SELECT bench_check('the call returns the claimed key of its retry list, whose lease ended', :r14 = 1
    AND (SELECT state = 1 FROM perennial_attempt_queue WHERE task_run_id = :'e141'));
SELECT bench_check('the begun key and the returned key leave the retry list', :'sk14' = '{}');
DELETE FROM perennial_attempt_queue ;

\echo '15. the reaper reads with no upper bound on the lease end; reaped_at is set when the worker owns no entry'
SELECT '00000000-0000-7000-8000-000000000151'::uuid AS e151, '00000000-0000-7000-8000-000000000152'::uuid AS e152 \gset
SELECT bench_send(:'e151', perennial_now() - interval '1 second');
SELECT bench_send(:'e152', perennial_now() - interval '1 second');
-- a worker whose claim lease (2 hours) is longer than the reaper's (a config change in a rolling deploy)
SELECT max(gen) AS g24 FROM bench_claim(22, 10, interval '2 hours') \gset
SELECT bench_check('begin of one of the two', bench_begin(22, ARRAY[:'e151'::uuid], :g24) = 1);
UPDATE perennial_workers SET dead_at = greatest(perennial_now(), alive_at) WHERE worker_id = 22 AND dead_at IS NULL;
SELECT bench_check('worker 22 is in the list of dead workers not yet reaped',
    (SELECT count(*) = 1 FROM perennial_workers WHERE dead_at IS NOT NULL AND reaped_at IS NULL AND worker_id = 22));
SELECT bench_check('the reaper ends the begun attempt and releases the claimed one, both 2 hours ahead of perennial_now',
    (SELECT ended = 1 AND released = 1 FROM bench_reaper(22)));
UPDATE perennial_workers w SET reaped_at = greatest(perennial_now(), w.dead_at)
WHERE w.worker_id = 22 AND w.dead_at IS NOT NULL AND w.reaped_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM perennial_attempt_queue e WHERE e.claimed_at IS NOT NULL AND e.worker_id = 22
                  AND e.lease_until >= '-infinity' AND e.lease_until <= 'infinity')
  AND NOT EXISTS (SELECT 1 FROM perennial_wake_up_queue e WHERE e.worker_id = 22);
SELECT bench_check('reaped_at is set; worker 22 leaves the list of dead workers not yet reaped',
    (SELECT reaped_at IS NOT NULL FROM perennial_workers WHERE worker_id = 22)
    AND (SELECT count(*) = 0 FROM perennial_workers WHERE dead_at IS NOT NULL AND reaped_at IS NULL AND worker_id = 22));
DELETE FROM perennial_attempt_queue ;
\echo '16. the stop requested state (5) on every path that touches an attempt entry'
-- The stop request (2.8.1 with STOP_IF_RUNNING; the ending cleanup with include running; a group wait cancel): the
-- entry is locked by key; a begun entry goes 3 -> 5 with its cause and its time and gets no task run end; a waiting,
-- claimed or parked entry is deleted at once; an entry already in state 5
-- stays as it is (the first stop request and its cause stay; F9).
CREATE FUNCTION bench_stop_request(p_id uuid, p_cause smallint) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_state smallint;
BEGIN
    SELECT state INTO v_state FROM perennial_attempt_queue WHERE task_run_id = p_id FOR UPDATE;
    IF v_state IS NULL THEN RETURN 'absent'; END IF;
    IF v_state = 5 THEN RETURN 'already stop requested'; END IF;
    IF v_state = 3 THEN
        UPDATE perennial_attempt_queue e
        SET state = 5, stop_cause = p_cause, stop_requested_at = greatest(perennial_clock_timestamp(), e.begun_at)
        WHERE e.task_run_id = p_id AND e.state = 3;
        RETURN 'stop requested';
    END IF;
    DELETE FROM perennial_attempt_queue WHERE task_run_id = p_id;
    RETURN 'cancelled';
END $f$;

-- The end of one attempt: the fenced delete accepts state 3 or 5 and returns the state and the stop
-- cause that it met; the task run end takes its outcome from that state: state 5: cancelled,
-- ended_by = stop_cause, TASK_CANCELLED (code 1), no result, no error data, and no retry; state 3: the worker's report
-- p_outcome (1 completed with a result, 2 failed with a message and error data), ended_by 1. p_how is the seat end
-- code that the worker reports. Returns the outcome written, or 0 when the fence refused the end.
CREATE FUNCTION bench_end_v51(p_worker int, p_id uuid, p_gen bigint, p_how smallint, p_outcome smallint)
RETURNS smallint LANGUAGE sql AS $f$
WITH d AS (DELETE FROM perennial_attempt_queue e
    WHERE e.task_run_id = p_id AND e.claim_generation = p_gen AND e.worker_id = p_worker
      AND e.state IN (3, 5)
    RETURNING e.task_run_id, e.attempt, e.retention_class_id, e.begun_at, e.claim_generation, e.worker_id,
              e.claimed_at, e.claims, e.state, e.stop_cause),
i AS (INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation,
          worker_id, error_code_id, final_attempt, claims, ended_how, outcome, ended_by, retention_class_id,
          error_message, result, error_data)
      SELECT d.task_run_id, pg_current_xact_id()::text::bigint, greatest(perennial_now(), d.begun_at), d.claimed_at, d.begun_at,
             d.claim_generation, d.worker_id,
             CASE WHEN d.state = 5 THEN 1 WHEN p_outcome = 1 THEN NULL ELSE 4 END,
             d.attempt, d.claims, p_how,
             CASE WHEN d.state = 5 THEN 3 ELSE p_outcome END,
             coalesce(d.stop_cause, 1), d.retention_class_id,
             CASE WHEN d.state = 3 AND p_outcome = 2 THEN 'failed' END,
             CASE WHEN d.state = 3 AND p_outcome = 1 THEN '\x01'::bytea END,
             CASE WHEN d.state = 3 AND p_outcome = 2 THEN '\x02'::bytea END
      FROM d RETURNING outcome, task_run_id AS feed_subject, ended_at AS feed_at),
i_feed AS (INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(2::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM i HAVING count(*) > 0)
SELECT coalesce((SELECT outcome FROM i), 0::smallint)
$f$;

-- The reaper: a begun attempt of the dead worker ends ATTEMPT_LOST_WITH_WORKER (code 2, failed, ended_by
-- 2, seat end code 10; no retry in this check); a stop-requested one ends cancelled with ended_by = stop_cause and
-- seat end code 10, never a retry; a claimed one is released. Returns the ends written and the releases.
CREATE FUNCTION bench_reaper_v51(p_worker int) RETURNS TABLE (ended bigint, released bigint) LANGUAGE sql AS $f$
WITH mine AS MATERIALIZED (
    SELECT e.task_run_id, e.state FROM perennial_attempt_queue e
    WHERE e.claimed_at IS NOT NULL AND e.worker_id = p_worker
      AND e.lease_until >= '-infinity' AND e.lease_until <= 'infinity'
    ORDER BY e.lease_until, e.task_run_id LIMIT 100 FOR UPDATE),
d AS (DELETE FROM perennial_attempt_queue e USING mine m
      WHERE e.task_run_id = m.task_run_id AND m.state IN (3, 5)
      RETURNING e.task_run_id, e.attempt, e.retention_class_id, e.begun_at, e.claim_generation, e.worker_id,
                e.claimed_at, e.claims, e.state, e.stop_cause),
i AS (INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation,
          worker_id, error_code_id, final_attempt, claims, ended_how, outcome, ended_by, retention_class_id,
          error_message, result, error_data)
      SELECT d.task_run_id, pg_current_xact_id()::text::bigint, greatest(perennial_now(), d.begun_at), d.claimed_at, d.begun_at,
             d.claim_generation, d.worker_id, CASE WHEN d.state = 5 THEN 1 ELSE 2 END, d.attempt, d.claims, 10,
             CASE WHEN d.state = 5 THEN 3 ELSE 2 END, coalesce(d.stop_cause, 2), d.retention_class_id, NULL, NULL, NULL
      FROM d RETURNING 1, task_run_id AS feed_subject, ended_at AS feed_at),
i_feed AS (INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(2::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM i HAVING count(*) > 0),
r AS (UPDATE perennial_attempt_queue e
      SET state = 1, worker_id = NULL, claim_generation = NULL, lease_until = NULL, claimed_at = NULL,
          queue_stripe = NULL, cluster_stripe = NULL
      FROM mine m WHERE e.task_run_id = m.task_run_id AND m.state = 2 RETURNING 1)
SELECT (SELECT count(*) FROM i), (SELECT count(*) FROM r)
$f$;

-- The answer to a refused end: ALREADY_APPLIED when the task run end holds the
-- caller's generation and worker and was written by the worker's own end: ended_by 1, or the stopper's code with a
-- seat end code that the reaper never writes (the reaper writes 10). The superseded attempt probe is left out here.
CREATE FUNCTION bench_classify_end(p_worker int, p_id uuid, p_gen bigint) RETURNS text LANGUAGE sql AS $f$
SELECT CASE
    WHEN EXISTS (SELECT 1 FROM perennial_attempt_queue e WHERE e.task_run_id = p_id
                 AND (e.claim_generation IS DISTINCT FROM p_gen OR e.worker_id IS DISTINCT FROM p_worker))
        THEN 'LOST_CLAIM'
    WHEN EXISTS (SELECT 1 FROM perennial_attempt_queue e WHERE e.task_run_id = p_id)
        THEN 'SOURCE_STATE_CONFLICT'
    WHEN EXISTS (SELECT 1 FROM perennial_task_run_ends t WHERE t.task_run_id = p_id AND t.claim_generation = p_gen
                 AND t.worker_id = p_worker AND (t.ended_by = 1 OR (t.ended_by IN (3, 4, 6) AND t.ended_how <> 10)))
        THEN 'ALREADY_APPLIED'
    WHEN EXISTS (SELECT 1 FROM perennial_task_run_ends t WHERE t.task_run_id = p_id) THEN 'LOST_CLAIM'
    ELSE 'TASK_ABSENT' END
$f$;

-- the publish fence of a task run's published value (the progress lock; 1.2.8;
-- F6): a begun or stop-requested entry, by its generation, FOR NO KEY UPDATE (it serializes with a change waiter's
-- registration, FOR SHARE).
CREATE FUNCTION bench_progress_lock(p_id uuid, p_gen bigint) RETURNS bigint LANGUAGE sql AS $f$
WITH l AS (SELECT 1 FROM perennial_attempt_queue WHERE task_run_id = p_id AND claim_generation = p_gen
           AND state IN (3, 5) FOR NO KEY UPDATE)
SELECT count(*) FROM l
$f$;

-- The stop poll of a worker: its begun attempts, by key, that a stop request reached.
CREATE FUNCTION bench_stop_poll(p_worker int, p_ids uuid[], p_gens bigint[]) RETURNS bigint LANGUAGE sql AS $f$
SELECT count(*) FROM perennial_attempt_queue e
WHERE e.task_run_id = ANY (p_ids) AND e.claim_generation = ANY (p_gens) AND e.worker_id = p_worker
  AND e.state = 5
$f$;

\echo '16a. a stop request of a begun attempt: 3 -> 5, HOT, its cause and time, no task run end; it stays in the lease index'
SELECT uuidv7() AS e161 \gset
SELECT bench_send(:'e161', perennial_now() - interval '1 second', 1, NULL, perennial_now() + interval '10 seconds');
SELECT gen AS g161 FROM bench_claim(30, 10, interval '60 seconds') \gset
SELECT bench_check('begin', bench_begin(30, ARRAY[:'e161'::uuid], :g161) = 1);
BEGIN;
SELECT upd AS u0, hot AS h0 FROM bench_hot() \gset
SELECT bench_check('the stop request of a begun entry answers stop requested', bench_stop_request(:'e161', 3::smallint) = 'stop requested');
SELECT bench_check('the update 3 -> 5 is HOT (it changes no indexed column)', (SELECT hot - :h0 = 1 AND upd - :u0 = 1 FROM bench_hot()));
COMMIT;
SELECT bench_check('state 5 with cause 3 (task run cancel), its time after the begin, the claim facts kept',
    (SELECT state = 5 AND stop_cause = 3 AND stop_requested_at >= begun_at AND worker_id = 30
            AND claim_generation = :g161 AND lease_until IS NOT NULL
     FROM perennial_attempt_queue WHERE task_run_id = :'e161'));
SELECT bench_check('no task run end is written at the stop request',
    (SELECT count(*) = 0 FROM perennial_task_run_ends WHERE task_run_id = :'e161'));
SELECT bench_check('it stays in the lease index (the reaper finds it), not in the claim or the deadline index',
    bench_place(:'e161') = 'lease'
    AND (SELECT claimed_at IS NOT NULL FROM perennial_attempt_queue WHERE task_run_id = :'e161'));
SELECT bench_check('a second stop request finds state 5 and changes nothing (the first cause stays)',
    bench_stop_request(:'e161', 3::smallint) = 'already stop requested'
    AND (SELECT stop_cause = 3 FROM perennial_attempt_queue WHERE task_run_id = :'e161'));
SELECT bench_check('a claim does not take it', (SELECT count(*) = 0 FROM bench_claim(31, 10, interval '60 seconds')));
SELECT bench_check('a begin of its generation writes nothing', bench_begin(30, ARRAY[:'e161'::uuid], :g161) = 0);
SELECT bench_check('the stop poll of its worker finds it by key',
    bench_stop_poll(30, ARRAY[:'e161'::uuid], ARRAY[:g161::bigint]) = 1);
SELECT bench_check('the publish fence of its generation holds it (the body may still publish a value)',
    bench_progress_lock(:'e161', :g161) = 1);

\echo '16b. the passes leave a stop-requested entry alone: the lease expiry pass, the deadline pass'
UPDATE perennial_attempt_queue SET deadline = perennial_now() - interval '1 second' WHERE task_run_id = :'e161';
SELECT bench_check('the deadline pass does not end it (claimed_at is set: not in the deadline index)', bench_deadline_pass() = 0);
UPDATE perennial_attempt_queue SET claimed_at = perennial_now() - interval '2 minutes', begun_at = perennial_now() - interval '2 minutes',
    stop_requested_at = perennial_now() - interval '1 minute', lease_until = perennial_now() - interval '90 seconds'
WHERE task_run_id = :'e161';
SELECT bench_check('the lease expiry pass reads its expired lease end and returns nothing (it returns only claimed ones)',
    (SELECT released = 0 FROM bench_lease_pass('-infinity', '00000000-0000-0000-0000-000000000000', 1000)));
SELECT bench_check('it is still in state 5', (SELECT state = 5 FROM perennial_attempt_queue WHERE task_run_id = :'e161'));

\echo '16c. the owner''s end: the fenced delete accepts state 5; the end is cancelled whatever the worker reports'
SELECT bench_check('an end of another generation is refused (the fence keeps the generation and the worker)',
    bench_end_v51(30, :'e161', :g161 + 1000, 19::smallint, 1::smallint) = 0
    AND bench_end_v51(31, :'e161', :g161, 19::smallint, 1::smallint) = 0);
SELECT bench_check('the owner reports completed (the body returned before it saw the request, 19): the end is cancelled',
    bench_end_v51(30, :'e161', :g161, 19::smallint, 1::smallint) = 3);
SELECT bench_check('the task run end: cancelled, ended_by 3, seat end code 19, TASK_CANCELLED, no result, no error data, the attempt group',
    (SELECT outcome = 3 AND ended_by = 3 AND ended_how = 19 AND error_code_id = 1 AND result IS NULL AND error_data IS NULL
            AND final_attempt = 1 AND claim_generation = :g161 AND worker_id = 30
     FROM perennial_task_run_ends WHERE task_run_id = :'e161'));
SELECT bench_check('no retry and no superseded attempt: the entry is gone',
    (SELECT count(*) = 0 FROM perennial_attempt_queue WHERE task_run_id = :'e161')
    AND (SELECT count(*) = 0 FROM perennial_task_run_superseded_attempts WHERE task_run_id = :'e161'));
SELECT bench_check('the repeated end after a lost reply answers ALREADY_APPLIED (ended_by 3 with a worker seat end code)',
    bench_end_v51(30, :'e161', :g161, 19::smallint, 1::smallint) = 0
    AND bench_classify_end(30, :'e161', :g161) = 'ALREADY_APPLIED');
SELECT bench_check('a stop request after the end finds no entry (the cancel then answers from the task run end)',
    bench_stop_request(:'e161', 3::smallint) = 'absent');

\echo '16d. a body that stopped at the request (20) and a failure report in state 5: both end cancelled'
SELECT uuidv7() AS e162, uuidv7() AS e163 \gset
SELECT bench_send(:'e162', perennial_now() - interval '1 second', 4, '00000000-0000-7000-8000-0000000001aa');
SELECT bench_send(:'e163', perennial_now() - interval '1 second', 4, '00000000-0000-7000-8000-0000000001aa');
SELECT max(gen) AS g162 FROM bench_claim(32, 10, interval '60 seconds') \gset
-- the begin of two step attempts in an active workflow run (2.1.3; the run state read under lock S is not needed in a
-- single-session check)
WITH b AS (UPDATE perennial_attempt_queue e SET state = 3, begun_at = greatest(perennial_now(), e.claimed_at)
           WHERE e.task_run_id IN (:'e162', :'e163') AND e.claim_generation = :g162 AND e.worker_id = 32
             AND e.state = 2 RETURNING 1)
SELECT bench_check('begin of both step attempts', (SELECT count(*) = 2 FROM b));
SELECT bench_check('the ending cleanup (cause 4) and a group wait cancel (cause 6) request stops of the begun steps',
    bench_stop_request(:'e162', 4::smallint) = 'stop requested' AND bench_stop_request(:'e163', 6::smallint) = 'stop requested');
-- (a statement does not see the rows that a function in it wrote: each end and its read are two statements)
SELECT bench_check('the body stopped at the request (seat end code 20): the end is cancelled',
    bench_end_v51(32, :'e162', :g162, 20::smallint, 2::smallint) = 3);
SELECT bench_check('its task run end: ended_by 4 (workflow run ending), seat end code 20',
    (SELECT ended_by = 4 AND ended_how = 20 AND outcome = 3 FROM perennial_task_run_ends WHERE task_run_id = :'e162'));
SELECT bench_check('a failure report on a stop-requested step: the end is cancelled',
    bench_end_v51(32, :'e163', :g162, 19::smallint, 2::smallint) = 3);
SELECT bench_check('its task run end: ended_by 6 (group wait cancel), no message, no error data, no retry',
    (SELECT ended_by = 6 AND outcome = 3 AND error_data IS NULL AND error_message IS NULL
     FROM perennial_task_run_ends WHERE task_run_id = :'e163')
    AND (SELECT count(*) = 0 FROM perennial_attempt_queue WHERE task_run_id = :'e163'));

\echo '16e. a worker defect: seat end code 20 on an entry that no stop request reached fails loud (F3)'
SELECT uuidv7() AS e164 \gset
SELECT bench_send(:'e164', perennial_now() - interval '1 second');
SELECT gen AS g164 FROM bench_claim(33, 10, interval '60 seconds') \gset
SELECT bench_check('begin', bench_begin(33, ARRAY[:'e164'::uuid], :g164) = 1);
CREATE FUNCTION bench_refused(p_sql text) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
    EXECUTE p_sql;
    RETURN 'accepted';
EXCEPTION WHEN check_violation THEN
    RETURN 'refused';
END $f$;
SELECT bench_check('the end with seat end code 20 on a state 3 entry is refused by the CHECK; nothing is written',
    bench_refused(format('SELECT bench_end_v51(33, %L, %s, 20::smallint, 2::smallint)', :'e164', :g164)) = 'refused'
    AND (SELECT state = 3 FROM perennial_attempt_queue WHERE task_run_id = :'e164'));
SELECT bench_check('the same attempt ends with its own report (19, failed)',
    bench_end_v51(33, :'e164', :g164, 19::smallint, 2::smallint) = 2);
SELECT bench_check('its task run end: ended_by 1, its error data kept',
    (SELECT ended_by = 1 AND error_data = '\x02'::bytea FROM perennial_task_run_ends WHERE task_run_id = :'e164'));

\echo '16f. a worker loss: the reaper ends a stop-requested entry cancelled (seat end code 10), never a retry'
SELECT uuidv7() AS e165, uuidv7() AS e166, uuidv7() AS e167 \gset
SELECT bench_send(:'e165', perennial_now() - interval '1 second');
SELECT bench_send(:'e166', perennial_now() - interval '1 second');
SELECT bench_send(:'e167', perennial_now() - interval '1 second');
SELECT max(gen) AS g165 FROM bench_claim(34, 10, interval '60 seconds') \gset
SELECT bench_check('begin of two of the three', bench_begin(34, ARRAY[:'e165'::uuid, :'e166'::uuid], :g165) = 2);
SELECT bench_check('a stop request reaches one begun entry', bench_stop_request(:'e165', 3::smallint) = 'stop requested');
UPDATE perennial_workers SET dead_at = greatest(perennial_now(), alive_at) WHERE worker_id = 34 AND dead_at IS NULL;
SELECT bench_check('the reaper ends the stop-requested and the begun entry and releases the claimed one',
    (SELECT ended = 2 AND released = 1 FROM bench_reaper_v51(34)));
SELECT bench_check('the stop-requested one: cancelled, ended_by 3, seat end code 10, TASK_CANCELLED',
    (SELECT outcome = 3 AND ended_by = 3 AND ended_how = 10 AND error_code_id = 1 FROM perennial_task_run_ends WHERE task_run_id = :'e165'));
SELECT bench_check('the begun one: failed, ended_by 2, seat end code 10, ATTEMPT_LOST_WITH_WORKER',
    (SELECT outcome = 2 AND ended_by = 2 AND ended_how = 10 AND error_code_id = 2 FROM perennial_task_run_ends WHERE task_run_id = :'e166'));
SELECT bench_check('the dead worker''s late end of the stop-requested one is refused and answers LOST_CLAIM (the reaper wrote it)',
    bench_end_v51(34, :'e165', :g165, 20::smallint, 2::smallint) = 0
    AND bench_classify_end(34, :'e165', :g165) = 'LOST_CLAIM');
SELECT bench_check('the dead worker owns no entry', (SELECT count(*) = 0 FROM (SELECT worker_id FROM perennial_attempt_queue UNION ALL
    SELECT worker_id FROM perennial_wake_up_queue) e WHERE worker_id = 34));
DELETE FROM perennial_attempt_queue ;

\echo '16g. the stop request of a waiting, claimed or parked entry deletes it at once'
SELECT uuidv7() AS e168, uuidv7() AS e169 \gset
SELECT bench_send(:'e168', perennial_now() - interval '1 second');
SELECT bench_check('waiting: cancelled at once', bench_stop_request(:'e168', 3::smallint) = 'cancelled');
SELECT bench_send(:'e169', perennial_now() - interval '1 second');
SELECT gen AS g169 FROM bench_claim(35, 10, interval '60 seconds') \gset
SELECT bench_check('claimed: cancelled at once; its begin finds no entry (LOST_CLAIM)',
    bench_stop_request(:'e169', 3::smallint) = 'cancelled' AND bench_begin(35, ARRAY[:'e169'::uuid], :g169) = 0);
DELETE FROM perennial_attempt_queue ;
-- 17.,: a claim keeps its skip list (the task names that the worker
-- knows it lacks) and returns the task name; a worker that claims an entry of a task name it did not register
-- releases the claim with the release path of 2.1.5 and due_at = greatest(due_at, perennial_now + NO_BODY_RELEASE_DELAY);
-- no attempt is used; no attempt row and no task run end are written; the worker then adds the name to its skip list.
\echo '== 17 the release of a claim with no body'
CREATE FUNCTION bench_send_named(p_id uuid, p_task int, p_due timestamptz, p_deadline timestamptz DEFAULT NULL)
RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_id, NULL, p_due, NULL, NULL, NULL, NULL, NULL, NULL, p_deadline, 2, NULL, p_task, 50, 1, 1, 0, 1, 0,
        NULL, 1, NULL, NULL)
$f$;
-- the claim of 2.1.2: the skip list, the task name returned
CREATE FUNCTION bench_claim_skip(p_worker int, p_n int, p_skip int[])
RETURNS TABLE (subject_id uuid, gen bigint, task_name_id int) LANGUAGE sql AS $f$
WITH w AS MATERIALIZED (SELECT worker_id FROM perennial_workers WHERE worker_id = p_worker AND dead_at IS NULL FOR SHARE),
g AS MATERIALIZED (SELECT nextval('perennial_claim_generation') AS gen),
c AS (SELECT e.task_run_id FROM perennial_attempt_queue e, w
      WHERE e.route_id = 2 AND e.priority = 50
        AND e.claimed_at IS NULL AND e.parked_at IS NULL AND e.due_at <= perennial_now()
        AND (e.deadline IS NULL OR e.deadline > perennial_now()) AND NOT coalesce(e.task_name_id = ANY (p_skip), false)
      ORDER BY e.due_at, e.task_run_id LIMIT p_n FOR UPDATE OF e SKIP LOCKED)
UPDATE perennial_attempt_queue e
SET state = 2, worker_id = p_worker, claim_generation = g.gen, lease_until = perennial_now() + interval '60 seconds',
    claimed_at = perennial_now(), claims = least(e.claims + 1, 32767)
FROM c, g WHERE e.task_run_id = c.task_run_id
RETURNING e.task_run_id, e.claim_generation, e.task_name_id
$f$;
-- the release with no body: the fence of the release, and the delay on due_at
CREATE FUNCTION bench_release_no_body(p_worker int, p_id uuid, p_gen bigint, p_delay interval) RETURNS bigint
LANGUAGE sql AS $f$
WITH old AS (SELECT task_run_id FROM perennial_attempt_queue
             WHERE task_run_id = p_id AND claim_generation = p_gen AND worker_id = p_worker AND state = 2
             FOR UPDATE),
u AS (UPDATE perennial_attempt_queue e
      SET state = 1, worker_id = NULL, claim_generation = NULL, lease_until = NULL, claimed_at = NULL,
          queue_stripe = NULL, cluster_stripe = NULL, due_at = greatest(e.due_at, perennial_now() + p_delay)
      FROM old WHERE e.task_run_id = old.task_run_id RETURNING 1)
SELECT count(*) FROM u
$f$;
INSERT INTO perennial_route_priorities (route_id, priority) VALUES (2, 50) ON CONFLICT DO NOTHING;
DELETE FROM perennial_attempt_queue ;
SELECT '00000000-0000-7000-8000-00000000a181'::uuid AS nb1, '00000000-0000-7000-8000-00000000a182'::uuid AS nb2,
       '00000000-0000-7000-8000-00000000a183'::uuid AS nb3 \gset
SELECT bench_send_named(:'nb1', 3, perennial_now() - interval '1 second');
-- 17a: a worker whose skip list does not hold task name 3 claims the entry; the claim returns the task name
SELECT subject_id AS c1, gen AS g1, task_name_id AS t1 FROM bench_claim_skip(11, 1, '{}') \gset
SELECT bench_check('17a the claim takes an entry of a task name that the worker did not register, and returns it',
    :'c1' = :'nb1' AND :t1 = 3);
-- 17b: the release with no body
SELECT due_at AS due0, claims AS claims0 FROM perennial_attempt_queue WHERE task_run_id = :'nb1' \gset
SELECT bench_check('17b the release with no body changes one row', bench_release_no_body(11, :'nb1', :g1, interval '5 seconds') = 1);
SELECT bench_check('17b the entry is waiting, with no claim facts, no lease and no queue permit',
    (SELECT state = 1 AND worker_id IS NULL AND claim_generation IS NULL AND lease_until IS NULL AND claimed_at IS NULL
            AND queue_stripe IS NULL AND cluster_stripe IS NULL
     FROM perennial_attempt_queue WHERE task_run_id = :'nb1'));
SELECT bench_check('17b due_at moved to at least perennial_now + 5 s; the claim count stays (the claim counted it)',
    (SELECT due_at > perennial_now() + interval '4 seconds' AND claims = :claims0 AND attempt = 1
     FROM perennial_attempt_queue WHERE task_run_id = :'nb1'));
SELECT bench_check('17b no attempt row and no task run end (no attempt is used)',
    NOT EXISTS (SELECT 1 FROM perennial_task_run_ends WHERE task_run_id = :'nb1')
    AND NOT EXISTS (SELECT 1 FROM perennial_task_run_superseded_attempts WHERE task_run_id = :'nb1'));
SELECT bench_check('17b the entry is back in the claim index', bench_place(:'nb1') = 'claim');
-- 17c: within the delay no claim takes it, with or without a skip list
SELECT bench_check('17c within the delay no worker claims it (a worker with the body included)',
    (SELECT count(*) FROM bench_claim_skip(12, 10, '{}')) = 0);
-- 17d: the worker adds the name to its skip list; after the delay, it does not claim it again; a worker with the body
-- claims it
UPDATE perennial_attempt_queue SET due_at = perennial_now() - interval '1 second' WHERE task_run_id = :'nb1';
SELECT bench_check('17d after the delay, the worker with task name 3 in its skip list does not claim it',
    (SELECT count(*) FROM bench_claim_skip(11, 10, '{3}')) = 0);
SELECT subject_id AS c2, gen AS g2 FROM bench_claim_skip(12, 1, '{}') \gset
SELECT bench_check('17d a worker with the body claims it; the claim count is 2', :'c2' = :'nb1'
    AND (SELECT claims = 2 AND worker_id = 12 FROM perennial_attempt_queue WHERE task_run_id = :'nb1'));
-- 17e: a stale release (an older generation, another worker) changes nothing
SELECT bench_check('17e a release of an older generation changes nothing', bench_release_no_body(11, :'nb1', :g1, interval '5 seconds') = 0
    AND (SELECT state = 2 AND worker_id = 12 FROM perennial_attempt_queue WHERE task_run_id = :'nb1'));
-- 17f: a due time already later than the delay stays (greatest)
SELECT bench_send_named(:'nb2', 3, perennial_now() - interval '1 second');
SELECT subject_id AS c3, gen AS g3 FROM bench_claim_skip(13, 1, '{}') \gset
UPDATE perennial_attempt_queue SET due_at = perennial_now() + interval '1 hour' WHERE task_run_id = :'nb2';
SELECT bench_release_no_body(13, :'nb2', :g3, interval '5 seconds');
SELECT bench_check('17f a later due time stays (greatest)',
    (SELECT due_at > perennial_now() + interval '59 minutes' FROM perennial_attempt_queue WHERE task_run_id = :'nb2'));
-- 17g: a release past the deadline: the claim never takes it again; the deadline pass ends it expired, no attempt
SELECT bench_send_named(:'nb3', 3, perennial_now() - interval '1 second', perennial_now() + interval '2 seconds');
SELECT subject_id AS c4, gen AS g4 FROM bench_claim_skip(14, 1, '{1, 2}') \gset
SELECT bench_check('17g the entry with a deadline is claimed by a worker that lacks task 3', :'c4' = :'nb3');
SELECT bench_release_no_body(14, :'nb3', :g4, interval '5 seconds');
UPDATE perennial_attempt_queue SET deadline = perennial_now() - interval '1 millisecond' WHERE task_run_id = :'nb3';
SELECT bench_check('17g past its deadline, no claim takes it (the claim states the deadline)',
    (SELECT count(*) FROM bench_claim_skip(15, 10, '{}') WHERE subject_id = :'nb3') = 0);
SELECT bench_check('17g the deadline pass reads it (waiting, deadline passed: the deadline index)',
    (SELECT count(*) = 1 FROM perennial_attempt_queue
     WHERE deadline IS NOT NULL AND claimed_at IS NULL AND deadline <= perennial_now() AND task_run_id = :'nb3'));
-- 17h: the release is not HOT (it puts the entry back into the claim index). Both reads of the counts stand in one
-- transaction: PostgreSQL moves the counts of a session to the shared statistics between two transactions, when the last
-- move is a second old, and then they start at zero again.
SELECT bench_send_named('00000000-0000-7000-8000-00000000a184', 3, perennial_now() - interval '1 second');
SELECT subject_id AS c5, gen AS g5 FROM bench_claim_skip(16, 1, '{}') \gset
BEGIN;
SELECT upd AS u17, hot AS h17 FROM bench_hot() \gset
SELECT bench_release_no_body(16, :'c5', :g5, interval '5 seconds');
SELECT bench_check('17h the release with no body is one update, not HOT',
    (SELECT hot - :h17 = 0 AND upd - :u17 = 1 FROM bench_hot()));
COMMIT;
DELETE FROM perennial_attempt_queue ;

\echo '== 18 queue entry state 6, waits for a limit place'
-- An entry in state 6 has parked_at and limit_wait_seq set and claimed_at NULL (the CHECKs). So it is in neither claim
-- index (claimed_at IS NULL AND parked_at IS NULL), in no lease index (claimed_at IS NOT NULL), and, with a deadline,
-- in the deadline index of its kind (attempts: deadline IS NOT NULL AND claimed_at IS NULL; wake-ups: deadline IS NOT
-- NULL). The move of a place to it (the promotion) sets state 1, clears parked_at and limit_wait_seq (and, for a
-- wake-up, deadline), so the claim takes it. The rows of the limit (key, place, waiter) are written by
-- amendments_v54.sql; this section checks the entry alone.
CREATE FUNCTION bench_send_waiter(p_id uuid, p_due timestamptz, p_deadline timestamptz) RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, run_limit_id, limit_key_digest, limit_wait_seq) VALUES (p_id, NULL, p_due, NULL, NULL, perennial_now(), NULL, NULL, p_deadline, 1, NULL, 1, 50, 6, 1, 0, 1, 0, 1, NULL, NULL,
        1, md5('limit key')::uuid, nextval('perennial_run_limit_arrival_seq'))
$f$;
-- The promotion of one waiter (2.19): under the limit key lock, state 6 -> 1, due at the next take time.
CREATE FUNCTION bench_promote(p_id uuid, p_due timestamptz) RETURNS bigint LANGUAGE sql AS $f$
WITH a AS (UPDATE perennial_attempt_queue e SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = p_due
           WHERE e.task_run_id = p_id AND e.state = 6 RETURNING 1),
w AS (UPDATE perennial_wake_up_queue e SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = p_due,
          deadline = NULL
      WHERE e.workflow_run_id = p_id AND e.state = 6 RETURNING 1)
SELECT (SELECT count(*) FROM a) + (SELECT count(*) FROM w)
$f$;
-- The wake-up take of (2.2.2): the claim index of wake-ups names parked_at IS NULL too.
CREATE FUNCTION bench_wake_take(p_route int) RETURNS bigint LANGUAGE sql AS $f$
WITH c AS (SELECT e.workflow_run_id FROM perennial_wake_up_queue e
           WHERE e.route_id = p_route AND e.priority = 50 AND e.claimed_at IS NULL AND e.parked_at IS NULL
             AND e.due_at <= perennial_now()
           ORDER BY e.due_at, e.workflow_run_id LIMIT 4 FOR UPDATE SKIP LOCKED),
u AS (UPDATE perennial_wake_up_queue e SET state = 2, worker_id = 7, claim_generation = nextval('perennial_claim_generation'),
          claimed_at = perennial_now()
      FROM c WHERE e.workflow_run_id = c.workflow_run_id RETURNING 1)
SELECT count(*) FROM u
$f$;
SELECT '00000000-0000-7000-8000-000000001801'::uuid AS w1, '00000000-0000-7000-8000-000000001802'::uuid AS w2,
       '00000000-0000-7000-8000-000000001803'::uuid AS w3 \gset
SELECT bench_send_waiter(:'w1', perennial_now() - interval '1 second', perennial_now() + interval '1 hour');
SELECT bench_send_waiter(:'w2', perennial_now() - interval '1 second', perennial_now() + interval '1 second');
SELECT bench_check('18a a waiter (state 6) is out of the claim index and out of the lease index (parked_at set, claimed_at NULL)',
    bench_place(:'w1') = 'parked' AND bench_place(:'w2') = 'parked');
SELECT bench_check('18b the claim takes no waiter', (SELECT count(*) = 0 FROM bench_claim(7, 10, interval '60 seconds')));
SELECT bench_check('18c the lease expiry pass reads no waiter (it reads the lease index only)',
    (SELECT count(*) = 0 FROM perennial_attempt_queue e
     WHERE e.claimed_at IS NOT NULL AND e.lease_until >= '-infinity' AND e.lease_until <= perennial_now()));
SELECT bench_check('18d the reaper reads no waiter of a worker (the lease index; a waiter has no worker)',
    (SELECT count(*) = 0 FROM perennial_attempt_queue e WHERE e.claimed_at IS NOT NULL AND e.worker_id = 7));
SELECT pg_sleep(1.2);
SELECT bench_check('18e the deadline pass reads a waiter whose deadline passed (the deadline index has claimed_at IS NULL); the other waiter stays',
    (SELECT array_agg(task_run_id) = ARRAY[:'w2'::uuid] FROM perennial_attempt_queue
     WHERE deadline IS NOT NULL AND claimed_at IS NULL AND deadline <= perennial_clock_timestamp()));
DELETE FROM perennial_attempt_queue WHERE task_run_id = :'w2';
BEGIN;
SELECT upd AS u18, hot AS h18 FROM bench_hot() \gset
SELECT bench_promote(:'w1', perennial_now() - interval '1 second') AS n18 \gset
SELECT bench_check('18f the promotion (state 6 -> 1, due now) is one update, not HOT (parked_at is a predicate column of the claim index)',
    :n18 = 1 AND (SELECT hot - :h18 = 0 AND upd - :u18 = 1 FROM bench_hot()));
COMMIT;
SELECT bench_check('18f2 the promoted entry is in the claim index', bench_place(:'w1') = 'claim');
SELECT count(*) AS n18g FROM bench_claim(7, 10, interval '60 seconds') \gset
SELECT bench_check('18g the claim takes the promoted entry; it keeps its limit facts (the claim returns them)',
    :n18g = 1 AND (SELECT state = 2 AND run_limit_id = 1 AND limit_key_digest IS NOT NULL FROM perennial_attempt_queue
                   WHERE task_run_id = :'w1'));
DELETE FROM perennial_attempt_queue ;
-- A waiting workflow run: its wake-up entry in state 6 holds the run's next timer in deadline.
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe, run_limit_id, limit_key_digest, limit_wait_seq) VALUES (:'w3', perennial_now() - interval '1 second', NULL, perennial_now(), NULL, perennial_now() + interval '1 day', 4, NULL,
        50, 6, 5, NULL, NULL, 1, md5('limit key')::uuid, nextval('perennial_run_limit_arrival_seq'));
SELECT bench_check('18h a waiting workflow run: the wake-up take does not take its entry (parked_at set)', bench_wake_take(4) = 0);
SELECT bench_check('18i the deadline pass of wake-ups reads it on the new index (deadline IS NOT NULL holds only in state 6)',
    (SELECT count(*) = 1 FROM perennial_wake_up_queue WHERE deadline IS NOT NULL AND deadline <= perennial_now() + interval '2 days'));
SELECT bench_promote(:'w3', perennial_now() - interval '1 second') AS n18j \gset
SELECT bench_wake_take(4) AS t18j \gset
SELECT bench_check('18j the promotion clears the timer and the wait facts; the wake-up take then takes it',
    :n18j = 1 AND :t18j = 1
    AND (SELECT deadline IS NULL AND parked_at IS NULL AND limit_wait_seq IS NULL AND state = 2 FROM perennial_wake_up_queue
         WHERE workflow_run_id = :'w3'));
DELETE FROM perennial_wake_up_queue ;
\echo '== 19 queue entry state 7 (arrives when due), the claim gate, the output fence'
-- An entry in state 7 has parked_at and arrives_at set (arrives_at = due_at) and claimed_at NULL (the CHECKs). So it is
-- in neither claim index, in no lease index, in the deadline index of attempts when it has a deadline, and in the
-- arrival indexes. The arrival (the arrival pass, or a direct arrival of its key; both under the key lock, which a
-- single-session check does not need) moves it to state 1 (a place: claimable) or to state 6 (the wait line), and
-- clears arrives_at. The rows of the limit (key, place, waiter) are written by amendments_v55.sql.
CREATE FUNCTION bench_send_arriving(p_id uuid, p_due timestamptz, p_deadline timestamptz, p_kind int DEFAULT 1)
RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, arrives_at, lease_until, claimed_at, parked_at,
    claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims,
    origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, run_limit_id, limit_key_digest,
    limit_wait_seq)
SELECT p_id, NULL, p_due, p_due, NULL, NULL, perennial_now(), NULL, NULL, p_deadline, 1, NULL, 1, 50, 7, 1, 0, 1, 0, 1,
       NULL, NULL, 1, md5('arrival key')::uuid, NULL WHERE p_kind = 1;
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, arrives_at, claimed_at, parked_at, claim_generation,
    deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe, run_limit_id,
    limit_key_digest, limit_wait_seq)
SELECT p_id, p_due, p_due, NULL, perennial_now(), NULL, NULL, 4, NULL, 50, 7, 5, NULL, NULL, 1,
       md5('arrival key')::uuid, NULL WHERE p_kind = 2
$f$;
-- The arrival with a place: state 7 -> 1, due at the take time; parked_at and arrives_at cleared.
CREATE FUNCTION bench_arrive_place(p_id uuid, p_due timestamptz) RETURNS bigint LANGUAGE sql AS $f$
WITH a AS (UPDATE perennial_attempt_queue e SET state = 1, parked_at = NULL, arrives_at = NULL, due_at = p_due
           WHERE e.task_run_id = p_id AND e.state = 7 RETURNING 1),
w AS (UPDATE perennial_wake_up_queue e SET state = 1, parked_at = NULL, arrives_at = NULL, due_at = p_due
      WHERE e.workflow_run_id = p_id AND e.state = 7 RETURNING 1)
SELECT (SELECT count(*) FROM a) + (SELECT count(*) FROM w)
$f$;
-- The arrival into the wait line: state 7 -> 6 with the arrival number; parked_at kept, arrives_at cleared.
CREATE FUNCTION bench_arrive_wait(p_id uuid) RETURNS bigint LANGUAGE sql AS $f$
WITH a AS (UPDATE perennial_attempt_queue e SET state = 6, arrives_at = NULL,
               limit_wait_seq = nextval('perennial_run_limit_arrival_seq')
           WHERE e.task_run_id = p_id AND e.state = 7 RETURNING 1),
w AS (UPDATE perennial_wake_up_queue e SET state = 6, arrives_at = NULL,
          limit_wait_seq = nextval('perennial_run_limit_arrival_seq')
      WHERE e.workflow_run_id = p_id AND e.state = 7 RETURNING 1)
SELECT (SELECT count(*) FROM a) + (SELECT count(*) FROM w)
$f$;
-- The arrival pass read: the due state-7 entries of one kind, oldest first, a range with both ends.
CREATE FUNCTION bench_arrival_read(p_kind int) RETURNS uuid[] LANGUAGE sql AS $f$
SELECT coalesce(array_agg(subject_id ORDER BY arrives_at, subject_id), '{}') FROM (
    SELECT task_run_id AS subject_id, arrives_at FROM perennial_attempt_queue
    WHERE p_kind = 1 AND arrives_at IS NOT NULL AND arrives_at >= '-infinity' AND arrives_at <= perennial_now()
    UNION ALL
    SELECT workflow_run_id, arrives_at FROM perennial_wake_up_queue
    WHERE p_kind = 2 AND arrives_at IS NOT NULL AND arrives_at >= '-infinity' AND arrives_at <= perennial_now()
    ORDER BY 2, 1 LIMIT 100) s
$f$;
SELECT '00000000-0000-7000-8000-000000001901'::uuid AS a1, '00000000-0000-7000-8000-000000001902'::uuid AS a2,
       '00000000-0000-7000-8000-000000001903'::uuid AS a3, '00000000-0000-7000-8000-000000001904'::uuid AS a4 \gset
SELECT bench_send_arriving(:'a1', perennial_now() - interval '1 second', perennial_now() + interval '1 hour');
SELECT bench_send_arriving(:'a2', perennial_now() + interval '1 hour', perennial_now() + interval '2 hours');
SELECT bench_check('19a an entry that arrives when due (state 7) is out of the claim index and out of the lease index',
    bench_place(:'a1') = 'parked' AND bench_place(:'a2') = 'parked');
SELECT bench_check('19b the claim takes no entry in state 7, also when its due time passed',
    (SELECT count(*) = 0 FROM bench_claim(7, 10, interval '60 seconds')));
SELECT bench_check('19c the arrival pass reads only the due state-7 entry (a range with both ends on arrives_at)',
    bench_arrival_read(1) = ARRAY[:'a1'::uuid]);
SELECT bench_check('19d the lease expiry pass and the reaper read no state-7 entry (it has no claim and no worker)',
    (SELECT count(*) = 0 FROM perennial_attempt_queue e WHERE e.claimed_at IS NOT NULL));
BEGIN;
SELECT upd AS u19, hot AS h19 FROM bench_hot() \gset
SELECT bench_arrive_place(:'a1', perennial_now() - interval '1 second') AS n19e \gset
SELECT bench_check('19e the arrival with a place (state 7 -> 1) is one update, not HOT (parked_at and arrives_at are predicate columns)',
    :n19e = 1 AND (SELECT hot - :h19 = 0 AND upd - :u19 = 1 FROM bench_hot()));
COMMIT;
SELECT bench_check('19f the arrived entry is in the claim index; it left the arrival indexes',
    bench_place(:'a1') = 'claim' AND bench_arrival_read(1) = '{}'::uuid[]);
SELECT count(*) AS n19g FROM bench_claim(7, 10, interval '60 seconds') \gset
SELECT bench_check('19g the claim takes the arrived entry with its limit facts',
    :n19g = 1 AND (SELECT state = 2 AND run_limit_id = 1 AND limit_key_digest IS NOT NULL FROM perennial_attempt_queue
                   WHERE task_run_id = :'a1'));
UPDATE perennial_attempt_queue SET due_at = perennial_now() - interval '1 second', arrives_at = perennial_now() - interval '1 second'
WHERE task_run_id = :'a2';
SELECT bench_arrive_wait(:'a2') AS n19h \gset
SELECT bench_check('19h the arrival into the wait line (state 7 -> 6) keeps the entry out of the claim index',
    :n19h = 1 AND bench_place(:'a2') = 'parked' AND (SELECT count(*) = 0 FROM bench_claim(8, 10, interval '60 seconds')));
DELETE FROM perennial_attempt_queue ;
SELECT bench_send_arriving(:'a3', perennial_now() - interval '2 seconds', perennial_now() - interval '1 second');
SELECT bench_check('19i a state-7 attempt whose deadline passed is read by the deadline pass (DEADLINE_PASSED_BEFORE_ATTEMPT)',
    (SELECT array_agg(task_run_id) = ARRAY[:'a3'::uuid] FROM perennial_attempt_queue
     WHERE deadline IS NOT NULL AND claimed_at IS NULL AND deadline <= perennial_clock_timestamp()));
DELETE FROM perennial_attempt_queue ;
-- A delayed limited workflow run: its first wake-up entry in state 7, no deadline (the run's deadline counts from
-- its due time, which is after its arrival).
SELECT bench_send_arriving(:'a4', perennial_now() - interval '1 second', NULL, 2);
SELECT bench_check('19j a state-7 wake-up: the wake-up take does not take it; the arrival pass of wake-ups reads it',
    bench_wake_take(4) = 0 AND bench_arrival_read(2) = ARRAY[:'a4'::uuid]);
SELECT bench_arrive_place(:'a4', perennial_now() - interval '1 second') AS n19k \gset
SELECT bench_check('19k after the arrival the wake-up take takes it', :n19k = 1 AND bench_wake_take(4) = 1);
DELETE FROM perennial_wake_up_queue ;
DO $$
BEGIN
    BEGIN
        INSERT INTO perennial_attempt_queue (task_run_id, due_at, arrives_at, parked_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, run_limit_id, limit_key_digest) VALUES (uuidv7(), perennial_now(), perennial_now(), perennial_now(), 1, 1, 50, 7, 1, 0, 1, 0, 1, NULL, NULL);
        RAISE EXCEPTION 'CHECK FAILED: 19l an unlimited entry in state 7 was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;
SELECT bench_check('19l an entry in state 7 needs its limit facts (the CHECK limit_pair refuses an unlimited one)', true);

-- The claim gate: a paused queue gives no new claim to a claim statement that starts after the pause; waiting
-- entries keep their order and due times; a claimed entry whose lease expired goes back to waiting and is not
-- claimed again until the resume.
CREATE FUNCTION bench_claim_gated(p_worker int, p_n int, p_lease interval, p_queue smallint)
RETURNS TABLE (subject_id uuid, gen bigint) LANGUAGE sql AS $f$
WITH w AS MATERIALIZED (SELECT worker_id FROM perennial_workers WHERE worker_id = p_worker AND dead_at IS NULL
                        FOR SHARE),
gate AS MATERIALIZED (SELECT 1 AS open WHERE NOT EXISTS (SELECT 1 FROM perennial_queue_pauses qp
                                                          WHERE qp.queue_id = p_queue)),
g AS MATERIALIZED (SELECT nextval('perennial_claim_generation') AS gen),
c AS (SELECT e.task_run_id FROM perennial_attempt_queue e, w, gate
      WHERE e.route_id = 1 AND e.priority = 50
        AND e.claimed_at IS NULL AND e.parked_at IS NULL AND e.due_at <= perennial_now()
        AND (e.deadline IS NULL OR e.deadline > perennial_now())
      ORDER BY e.due_at, e.task_run_id LIMIT p_n FOR UPDATE OF e SKIP LOCKED)
UPDATE perennial_attempt_queue e
SET state = 2, worker_id = p_worker, claim_generation = g.gen, lease_until = perennial_now() + p_lease,
    claimed_at = perennial_now(), claims = least(e.claims + 1, 32767)
FROM c, g WHERE e.task_run_id = c.task_run_id
RETURNING e.task_run_id, e.claim_generation
$f$;
SELECT bench_send('00000000-0000-7000-8000-000000001911', perennial_now() - interval '3 seconds');
SELECT bench_send('00000000-0000-7000-8000-000000001912', perennial_now() - interval '2 seconds');
SELECT bench_send('00000000-0000-7000-8000-000000001913', perennial_now() - interval '1 second');
SELECT count(*) AS n19m FROM bench_claim_gated(7, 1, interval '1 millisecond', 1::smallint) \gset
INSERT INTO perennial_queue_pauses (command_id, paused_at, queue_id) VALUES (uuidv7(), perennial_now(), 1);
SELECT bench_check('19m an open queue gives a claim; a paused queue gives none',
    :n19m = 1 AND (SELECT count(*) = 0 FROM bench_claim_gated(8, 10, interval '60 seconds', 1::smallint)));
SELECT pg_sleep(0.01);
SELECT released AS r19n FROM bench_lease_pass('-infinity', '00000000-0000-0000-0000-000000000000', 1000) \gset
SELECT bench_check('19n while paused, a claimed entry whose lease expired goes back to waiting and is not claimed again',
    :r19n = 1 AND (SELECT count(*) = 0 FROM bench_claim_gated(9, 10, interval '60 seconds', 1::smallint))
    AND (SELECT count(*) = 3 FROM perennial_attempt_queue WHERE state = 1));
DELETE FROM perennial_queue_pauses WHERE queue_id = 1;
SELECT bench_check('19o after the resume the claim takes the waiting entries in their order (due time, id)',
    (SELECT array_agg(subject_id ORDER BY subject_id) = ARRAY['00000000-0000-7000-8000-000000001911'::uuid,
            '00000000-0000-7000-8000-000000001912'::uuid]
     FROM bench_claim_gated(10, 2, interval '60 seconds', 1::smallint)));
DELETE FROM perennial_attempt_queue ;

-- The output fence: the chunk write locks the attempt entry FOR KEY SHARE by the task run, the attempt, the
-- claim generation and the state begun or stop requested; a stale generation, a claimed (not begun) attempt and an
-- ended attempt (no entry) write nothing; the write changes no column of the entry, so it is no update.
CREATE FUNCTION bench_output_write(p_id uuid, p_attempt int, p_gen bigint, p_seq int, p_data bytea) RETURNS smallint
LANGUAGE sql AS $f$
WITH fence AS (
    SELECT 1 AS ok FROM perennial_attempt_queue
    WHERE task_run_id = p_id AND attempt = p_attempt AND claim_generation = p_gen AND state IN (3, 5)
    FOR KEY SHARE),
prev AS (
    SELECT bytes_through, kind FROM perennial_task_run_output
    WHERE task_run_id = p_id AND retention_class_id = 1 AND attempt = p_attempt AND seq = p_seq - 1),
c AS (
    SELECT coalesce((SELECT bytes_through FROM prev), 0) AS before,
           (p_seq = 1 AND NOT EXISTS (SELECT 1 FROM prev)) OR (SELECT kind FROM prev) = 1 AS continues
    FROM fence),
w AS (
    INSERT INTO perennial_task_run_output (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id,
        kind, data)
    SELECT p_id, perennial_now(), CASE WHEN over THEN before ELSE before + octet_length(p_data) END, p_seq, p_attempt, 1,
           CASE WHEN over THEN 2 ELSE 1 END, CASE WHEN over THEN NULL ELSE p_data END
    FROM (SELECT before, continues, (p_seq > 10000 OR before + octet_length(p_data) > 16777216) AS over FROM c) x
    WHERE continues
    ON CONFLICT DO NOTHING
    RETURNING kind)
SELECT kind FROM w
$f$;
SELECT uuidv7() AS o19 \gset
SELECT bench_send(:'o19', perennial_now() - interval '1 second');
SELECT gen AS g19 FROM bench_claim(7, 1, interval '60 seconds') \gset
SELECT bench_check('19p a claimed attempt that has not begun writes no chunk (the fence names states 3 and 5)',
    bench_output_write(:'o19', 1, :g19, 1, '\x01') IS NULL);
SELECT bench_begin(7, ARRAY[:'o19'::uuid], :g19) AS b19 \gset
BEGIN;
SELECT upd AS u19q FROM bench_hot() \gset
SELECT bench_check('19q the begun attempt writes chunk 1; the write is no update of the entry',
    bench_output_write(:'o19', 1, :g19, 1, '\x0102') = 1
    AND (SELECT upd - :u19q = 0 FROM bench_hot()));
COMMIT;
SELECT bench_check('19r a stale generation, a gap (chunk 3 after 1) and a repeat of chunk 1 write nothing',
    bench_output_write(:'o19', 1, :g19 - 1, 2, '\x03') IS NULL
    AND bench_output_write(:'o19', 1, :g19, 3, '\x03') IS NULL
    AND bench_output_write(:'o19', 1, :g19, 1, '\x0102') IS NULL);
SELECT bench_end(7, ARRAY[:'o19'::uuid], :g19) AS e19 \gset
SELECT bench_check('19s after the end (the entry deleted) the attempt writes nothing',
    :e19 = 1 AND bench_output_write(:'o19', 1, :g19, 2, '\x03') IS NULL
    AND (SELECT count(*) = 1 FROM perennial_task_run_output WHERE task_run_id = :'o19'));
DELETE FROM perennial_attempt_queue ;
\echo 'CORRECTNESS DONE'
