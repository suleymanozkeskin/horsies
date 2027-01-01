-- Perennial baseline PostgreSQL schema.
-- Target: PostgreSQL 16 to 18.
--
-- Named constants represented as literals in CHECK constraints:
--   HOOKS_PER_SUBJECT_MAXIMUM          = 8
--   WAIT_MEMBER_MAXIMUM                = 10000
--   RUN_LIMIT_MAXIMUM                  = 10000
--   TRACE_CARRIER_MAXIMUM              = 4096 bytes
--   RETENTION_PERIOD_MAXIMUM           = 18250 days
--   MATCH_KEY_PLAIN_MAXIMUM            = 255 bytes (stored encoded bytes <= 1024)
--   KEY_TEXT_PLAIN_MAXIMUM             = 255 bytes (stored encoded bytes <= 1024)
--   OUTPUT_CHUNK_BYTES_MAXIMUM         = 65536 bytes (stored: 65537 with the codec header)
--   BATCHES_AT_ONCE_MAXIMUM            = 10000
--   MONITORING_LIST_CAP                = 64
--   FEED_REASON_MAXIMUM                = 1024 bytes
--   STORED_VALUE_MAXIMUM               = 267386880 bytes (255 MiB)
--   STORED_VALUE_WRAPPER_MARGIN        = 1048576 bytes (1 MiB)
--
-- Database clock helpers:
--   Every statement reads the database clock through perennial_now() and
--   perennial_clock_timestamp(). In production these are SQL wrappers over now()
--   and clock_timestamp() that the planner inlines with zero plan overhead.
--   Test databases may replace their bodies with an offset clock table.
--   The run-locked time: an operation that takes a workflow run lock reads its
--   time with perennial_clock_timestamp() after it holds the lock, once, and
--   writes it in every row. The times of one run then follow the order in which
--   its writers held the lock. perennial_now() is the start of the transaction,
--   before its wait for the lock.
--
-- Stored user values:
--   Every user value column stores encoded bytes with a one-byte codec header.
--   Engine paths never decode or compare stored value bytes directly; equality
--   checks compare client-computed digests over canonical plain bytes
--   (request_digest, step input_digest, signal payload_digest, schedule
--   request_digest). Raw value columns check octet_length <= STORED_VALUE_MAXIMUM;
--   engine wrapper columns (outcome envelopes, result_or_error, error_data,
--   caller command payloads) check octet_length <= STORED_VALUE_MAXIMUM +
--   STORED_VALUE_WRAPPER_MARGIN.
--
-- Registry reads:
--   No correctness-critical write reads a process cache: routes, options, sweep
--   windows, and queued call answer reads load registry rows in the deciding
--   statement. Process caches of registry rows serve only claim skip lists and
--   client-side stored-value limit checks.
--
-- Schema rules:
-- - Two database column defaults, for a row that is inserted by hand: the scope
--   of a run limit and the recorded_at of a step. Every INSERT of the engine
--   supplies every column value.
-- - Closed sets are smallint codes constrained by CHECKs with contiguous codes.
-- - Every conditional CHECK conjunct guards nullable columns with IS NOT NULL
--   so SQL NULL propagation never accidentally passes a CHECK.
-- - Columns are ordered from widest fixed alignment (16-byte, 8-byte, 4-byte,
--   2-byte) to variable-width types to eliminate tuple padding.
-- - Foreign keys exist only between registry tables (written on registration,
--   create, or operator command; never on hot paths). In-flight and fact tables
--   enforce referential integrity by construction without hot-path FK overhead.
-- - Fact tables are partitioned by LIST (retention_class_id), then by RANGE of
--   their UUIDv7 id. This file creates the partitioned parents; the partition
--   manager creates class partitions and aligned leaf partitions. Period classes
--   use leaf_days = ceil(period_days / 16) aligned to 1970-01-01 UTC and named
--   perennial_<table>_c<class>_<YYYYMMDD>. Forever classes keep one leaf. Leaf
--   creation attaches pre-validated plain tables (SHARE UPDATE EXCLUSIVE) and
--   drop uses DETACH PARTITION ... CONCURRENTLY.
-- - Storage settings (fillfactor, autovacuum) apply to plain tables and leaf
--   partitions; the partition manager copies table storage parameters to each
--   new leaf.
-- - Indexes on hot-updated tables avoid indexing hot-updated columns so updates
--   remain HOT-eligible.
-- - Partial index predicates never name `state`; predicates reference columns
--   that CHECK constraints populate exclusively in the indexed states
--   (claimed_at, parked_at, ended_at, worker_id, etc.) so key-lookup plans never
--   pick a partial queue index as a secondary access path.
-- - Terminology:
--   * "wake-up": one short turn in which a waiting workflow run processes new
--     inbox items, records next actions, and suspends or ends.
--   * "seat": an execution slot (isolated, shared async, or shared thread).
--   * "seat occupant": one attempt or wake-up occupying a seat.
--   * "queue permit": one concurrency unit of a capped queue or cluster cap.
--   * "probation": fresh-process confirmation after an unexplained shared child
--     process death ("blame" routes the culprit to ISOLATED for the rest of its
--     run; a "neighbour" in the same shared child process is never blamed).
--   * "lease expiry pass": background pass returning expired claimed entries.
--   * "child process": a worker subprocess; "child" alone means a child workflow.
-- - Error codes: perennial_error_codes holds engine-written public names for loss
--   causes, neighbour kills, timeouts, inline-step wake-up limit stops,
--   unreadable stored inputs, deadline expirations, run-limit refusals, and
--   cancellation causes.
--
-- Advisory lock namespaces (first key of two-integer pg_advisory_xact_lock*;
-- all advisory locks are transaction-scoped):
--   1213354823 (0x48525347) workflow run lock    key2: perennial_workflow_run_lock_key(workflow_run_id)
--   1213354824 (0x48525348) shape lock           key2: shape_id
--   1213354825 (0x48525349) id range lock        key2: range_id (shared by creators; try-exclusive by close)
--   1213354826 (0x4852534A) root start id lock   key2: perennial_workflow_run_lock_key(workflow_run_id)
--   1213354827 (0x4852534B) feed registry lock   key2: 0 (feed leaf drop decision and reader unregister)
--   1213354828 (0x4852534C) limit key lock       key2: perennial_run_limit_lock_key(run_limit_id, key_digest)
--   1213354829 (0x4852534D) registry order lock  key2: 0 (exclusive; registration transactions only)
--   1213354830 (0x4852534E) call lock            key2: hashtext(command_id::text) (app database only)
--   1213354831 (0x4852534F) feed sequencer lock  key2: 0 (try-exclusive by sequencer; writers never take it)
--   1213354832 (0x48525350) app outbox relay lock key2: hashtext(app database name) (try-exclusive, first, by the
--                                                apply of an outbox row of a separate app database; never waited for)
--
-- Transaction lock order:
--   At most one first row (a workflow run row or a schedule state row), then
--   all advisory locks before the first write to or lock of an in-flight row,
--   in ascending namespace order (and ascending second key within each
--   namespace; registry order lock is sole advisory lock in registration txns),
--   then in-flight rows in table and key order. Newly inserted rows with fresh
--   ids and shared id-range locks (never waited on by writers) do not contend.
--   A tried lock never waits (the close's id range lock, the feed sequencer
--   lock, the app outbox relay lock, and the claim of an attempt that a call
--   of the attempt holds as its last lock before COMMIT), so it stays outside
--   this order.
------------------------------------------------------------------------------------------------------------------------
-- Trace hierarchy identity helpers
------------------------------------------------------------------------------------------------------------------------

-- One nonzero 8-byte span id from a stable text. The hash makes step span ids stable for one step row, so a task
-- row written for the step can carry the step span before the step row is read back.
CREATE FUNCTION perennial_span_id_from_text(p_text text) RETURNS bigint
    LANGUAGE sql IMMUTABLE STRICT
    SET search_path = perennial, pg_temp
    AS $$
        SELECT CASE WHEN (h & 9223372036854775807::bigint) = 0
                    THEN 1 ELSE (h & 9223372036854775807::bigint) END
        FROM (SELECT hashtextextended(p_text, 0) AS h) s
    $$;

-- A new nonzero span id. Used where a new run or wake-up opens; production writers set the stored fact explicitly.
CREATE FUNCTION perennial_mint_span_id() RETURNS bigint
    LANGUAGE sql VOLATILE
    SET search_path = perennial, pg_temp
    AS $$
        SELECT CASE WHEN (h & 9223372036854775807::bigint) = 0
                    THEN 1 ELSE (h & 9223372036854775807::bigint) END
        FROM (SELECT hashtextextended(gen_random_uuid()::text, 0) AS h) s
    $$;

-- A new nonzero trace id for a run with no caller trace.
CREATE FUNCTION perennial_mint_trace_id() RETURNS uuid
    LANGUAGE sql VOLATILE
    SET search_path = perennial, pg_temp
    AS $$
        SELECT CASE WHEN g = '00000000-0000-0000-0000-000000000000'::uuid
                    THEN '00000000-0000-0000-0000-000000000001'::uuid
                    ELSE g END
        FROM (SELECT gen_random_uuid() AS g) s
    $$;

-- The span id of a step row: stable for the run and its 1-based step number.
CREATE FUNCTION perennial_step_span_id(p_workflow_run_id uuid, p_step_seq integer) RETURNS bigint
    LANGUAGE sql IMMUTABLE STRICT
    SET search_path = perennial, pg_temp
    AS $$
        SELECT perennial_span_id_from_text(
            'step|' || p_workflow_run_id::text || '|' || p_step_seq::text
        )
    $$;

-- The canonical W3C traceparent carrier text of the span (trace id, span id). The stored caller carrier keeps its
-- own form; this text is built for the parent of a task attempt or a child run.
CREATE FUNCTION perennial_span_carrier(p_trace_id uuid, p_span_id bigint) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    SET search_path = perennial, pg_temp
    AS $$
        SELECT '{"traceparent":"00-' || replace(p_trace_id::text, '-', '')
               || '-' || lpad(to_hex(p_span_id), 16, '0') || '-01"}'
    $$;

------------------------------------------------------------------------------------------------------------------------
-- Sequences
------------------------------------------------------------------------------------------------------------------------

-- Claim generations. CACHE 1: a later call always returns a larger value. An attempt claim takes one value per claim
-- statement (uniqueness is enough for its fence). A wake-up claim takes one value per entry, in the UPDATE that
-- writes the locked row, so the value is taken after the row lock by construction.
CREATE SEQUENCE perennial_claim_generation AS bigint NO CYCLE CACHE 1;
-- CACHE 1 on the three order sequences: with a cache, a session that took its block earlier gives lower values later,
-- and the order of one workflow run's rows no longer follows the order of their writes.
CREATE SEQUENCE perennial_workflow_run_inbox_seq AS bigint NO CYCLE CACHE 1;
CREATE SEQUENCE perennial_workflow_run_signal_seq AS bigint NO CYCLE CACHE 1;
CREATE SEQUENCE perennial_workflow_run_event_seq AS bigint NO CYCLE CACHE 1;
-- A new worker id at each process start.
CREATE SEQUENCE perennial_worker_id AS integer NO CYCLE CACHE 1;
-- The fencing epoch of a task rerun. Only the insert of a rerun takes a value, so a run that is not a rerun pays no
-- call. CACHE 1: a later rerun always holds a greater epoch than an earlier one, from any session.
CREATE SEQUENCE perennial_rerun_epoch AS integer NO CYCLE CACHE 1;
-- One value per unexplained death of a shared child process.
CREATE SEQUENCE perennial_child_process_incident_id AS bigint NO CYCLE CACHE 1;
-- the arrival order of the members of a limit key. CACHE 1, taken under the limit key lock, so the numbers of one key
-- follow the order of the transactions that created its members.
CREATE SEQUENCE perennial_run_limit_arrival_seq AS bigint NO CYCLE CACHE 1;
-- The ids of hook targets. Registration and the first use of a step's end hook both take ids from it; an insert
-- whose identity exists already uses no row, and its value is not reused.
CREATE SEQUENCE perennial_hook_target_id AS integer NO CYCLE CACHE 1;

------------------------------------------------------------------------------------------------------------------------
-- Registries (small; read through a client cache; written at registration)
------------------------------------------------------------------------------------------------------------------------

-- One registered task name with its kind, its options and, for a queued task, its declared execution mode and queue.
-- The mode has no default: the task declares it. A seat occupant's placement can give more isolation than the
-- declared mode, never less. every registration writes the kind, the queue, the options and the mode together; the
-- newest registration wins. A database step task (kind 2) has no queue and no mode. A schedule fire, a rerun, a step
-- start and a hook start read the route and the options of the new task run from this row in their own statement, never
-- from a process cache. A send takes the ids that its process read, and only while the registry has the digest that they
-- were read with (perennial_cluster_settings.registry_digest). Registration creates the attempt route of each (queue,
-- mode) pair that a registered task names, in the transaction that writes the row. When the worker of registered_by is
-- dead or stopped, a live worker that declares the task writes the row again at its registry refresh, under the registry
-- order lock.
CREATE TABLE perennial_task_names (
    task_name_id integer NOT NULL,
    options_id integer NOT NULL,          -- the stored options of the newest registration (timeout, cancel grace,
                                          -- retry policy; perennial_task_options)
    registered_by integer NOT NULL,       -- the worker that wrote the row (perennial_workers.worker_id)
    run_limit_id integer NULL,            -- the run limit that the task names (perennial_run_limits)
    queue_id smallint NULL,               -- kind 1: the queue of the newest registration
    kind smallint NOT NULL,               -- 1 queued task (a queue and a mode), 2 database step task
    execution_mode smallint NULL,         -- kind 1: the declared mode: 1 isolated, 2 shared async, 3 shared thread
    run_limit_scope smallint NULL,        -- with run_limit_id: 1 one key for the whole limit, 2 the value of one
                                          -- top-level field of the input; 3 the creating run (the key is the id of
                                          -- the run that created the limited run, computed by the engine). Always
                                          -- the scope of the limit (perennial_run_limits.scope): the composite key of the
                                          -- limit refuses another, and so does the registration. The column is a copy
                                          -- that the send, start and step statements read from the binding row
                                          -- without a join
    name text NOT NULL,
    retention_class_id smallint NULL,     -- kind 1: the task's registered retention class (its own value, or the
                                          -- app's default_retention as registered); kind 2: NULL
    -- Where the attempts of a shared task run. No registration names these columns, so a finding outlives a restart.
    -- The claim reads placement, tests_owed and tests_open from the row that it reads for the name.
    placement smallint NOT NULL DEFAULT 1,          -- 1 shares a process; 2 on test: the next tests_owed attempts run
                                                    -- alone; 3 runs alone, found as a culprit; 4 runs alone, by an
                                                    -- operator
    tests_owed smallint NOT NULL DEFAULT 0,         -- placement 2: the attempts that still have to be sent alone
    tests_open integer NOT NULL DEFAULT 0,          -- the live queue entries of the task with sent_alone
    incident_streak smallint NOT NULL DEFAULT 0,    -- the incidents that the task stood in since it last proved itself,
                                                    -- counted up to 6
    runs_without_crash smallint NOT NULL DEFAULT 0, -- placement 3: the attempts alone in sequence that ended no process
    found_by smallint NULL,                         -- placement 3: 1 it crashed alone, 2 it blocked the event loop, 3
                                                    -- its body was stuck, 4 it passed the memory limit of its child
                                                    -- alone
    found_in_task_run_id uuid NULL,                 -- placement 3: the task run that proved it
    placed_at timestamptz NULL,                     -- placements 2, 3 and 4: since when
    placed_reason text NULL,                        -- placement 4: the reason of the operator
    CONSTRAINT perennial_task_names_pkey PRIMARY KEY (task_name_id),
    CONSTRAINT perennial_task_names_name_key UNIQUE (name),
    CONSTRAINT perennial_task_names_mode_known CHECK (execution_mode IN (1, 2, 3)),
    CONSTRAINT perennial_task_names_shape_by_kind CHECK (
        kind IN (1, 2)
        AND (kind = 1) = (queue_id IS NOT NULL)
        AND (kind = 1) = (execution_mode IS NOT NULL)
        AND (kind = 1) = (retention_class_id IS NOT NULL)
    ),
    CONSTRAINT perennial_task_names_name_length CHECK (octet_length(name) BETWEEN 1 AND 255),
    CONSTRAINT perennial_task_names_placement_facts CHECK (
        placement IN (1, 2, 3, 4) AND (placement = 1 OR kind = 1) AND (placement = 1) = (placed_at IS NULL)
        AND (placement = 3) = (found_by IS NOT NULL) AND (placement = 3) = (found_in_task_run_id IS NOT NULL)
        AND (found_by IS NULL OR found_by IN (1, 2, 3, 4))
        AND (placement = 4) = (placed_reason IS NOT NULL) AND (placed_reason IS NULL OR octet_length(placed_reason) BETWEEN 1 AND 1024)
    ),
    CONSTRAINT perennial_task_names_placement_counts CHECK (
        tests_owed BETWEEN 0 AND 32 AND (placement = 2 OR tests_owed = 0) AND tests_open >= 0
        AND incident_streak BETWEEN 0 AND 6 AND runs_without_crash >= 0
        AND (placement = 3 OR runs_without_crash = 0)
    ),
    -- a queued task names at most one run limit, with its scope; a database step task names none. the limit facts of
    -- a task name never change: a registration that finds other facts is refused (TASK_RUN_LIMIT_CONFLICT); a change
    -- is a new task name. scope 3
    CONSTRAINT perennial_task_names_run_limit_shape CHECK (
        (run_limit_id IS NULL) = (run_limit_scope IS NULL)
        AND (run_limit_scope IS NULL OR (run_limit_scope IN (1, 2, 3) AND kind = 1))
    )
);

CREATE TABLE perennial_queues (
    queue_id smallint NOT NULL,
    priority smallint NOT NULL,           -- queue priority; lower is claimed first
    permit_cap_kind smallint NOT NULL,    -- 1 uncapped, 2 capped (a capped queue has one queue permit pool)
    name text NOT NULL,
    CONSTRAINT perennial_queues_pkey PRIMARY KEY (queue_id),
    CONSTRAINT perennial_queues_name_key UNIQUE (name),
    CONSTRAINT perennial_queues_priority_range CHECK (priority BETWEEN 1 AND 100),
    CONSTRAINT perennial_queues_permit_cap_kind_known CHECK (permit_cap_kind IN (1, 2)),
    -- The doorbell channel perennial_route_<route_id> and all notification channel names stay below 64 bytes.
    CONSTRAINT perennial_queues_name_length CHECK (octet_length(name) BETWEEN 1 AND 255)
);

CREATE TABLE perennial_workflows (
    workflow_id integer NOT NULL,
    form smallint NOT NULL,               -- 1 graph, 2 durable function
    name text NOT NULL,
    CONSTRAINT perennial_workflows_pkey PRIMARY KEY (workflow_id),
    CONSTRAINT perennial_workflows_name_key UNIQUE (name),
    CONSTRAINT perennial_workflows_form_known CHECK (form IN (1, 2)),
    CONSTRAINT perennial_workflows_name_length CHECK (octet_length(name) BETWEEN 1 AND 255)
);

-- One row per workflow name + version (decided identity). The execution mode of its wake-ups is part of the version's
-- definition and has no default; a client may declare only a mode that it can run.
CREATE TABLE perennial_workflow_versions (
    workflow_version_id integer NOT NULL,
    workflow_id integer NOT NULL,
    run_deadline_length interval NULL,    -- run deadline kind 1: the workflow run deadline is the run's due time plus
                                          -- this length
    run_limit_id integer NULL,            -- the run limit that the workflow names (perennial_run_limits)
    wake_up_queue_id smallint NOT NULL,   -- the queue of the wake-ups, for both forms
    wake_up_priority smallint NOT NULL,   -- orders wake-ups in the claim
    version smallint NOT NULL,
    execution_mode smallint NOT NULL,     -- the declared mode of the wake-ups: 1 isolated, 2 shared async, 3 shared
                                          -- thread
    run_limit_scope smallint NULL,        -- with run_limit_id: 1 one key for the whole limit, 2 the value of one
                                          -- top-level field of the input; 3 the creating run. Always the scope of
                                          -- the limit (perennial_run_limits.scope), as for a task name (the composite
                                          -- key of the limit refuses another)
    run_deadline_kind smallint NOT NULL,  -- the run deadline of the definition: 1 after a length, 2 none. A run that
                                          -- the engine starts (a child, a hook workflow run) and a start with no
                                          -- deadline of its own take it. Part of the version's definition
    hook_target_ids integer[] NULL,       -- the run hooks of the version: one hook target per hook
                                          -- (perennial_hook_targets: a task with its written deadline, or a workflow),
                                          -- in hook index order (1 to HOOKS_PER_SUBJECT_MAXIMUM); NULL: no run hook.
                                          -- A version is immutable, so a change of run hooks is a new version
    signal_name_ids integer[] NULL,       -- the signals that the version accepts (perennial_signal_names), ascending:
                                          -- its declared signals (at most 1,000, the maximum of a version's
                                          -- definition list) and, for a durable function, the end request; NULL:
                                          -- no signal. Written once with the version; a registration that names
                                          -- other signals for it is refused. A version move of a run that buffers
                                          -- a signal that the new version does not accept is refused
    registered_at timestamptz NOT NULL,   -- perennial_now() of the registration that wrote the version; never changed
                                          -- (no default: every insert names the value)
    retention_class_id smallint NOT NULL, -- the version's registered retention class (its own value, or the app's
                                          -- default_retention as registered)
    CONSTRAINT perennial_workflow_versions_pkey PRIMARY KEY (workflow_version_id),
    CONSTRAINT perennial_workflow_versions_identity UNIQUE (workflow_id, version),
    CONSTRAINT perennial_workflow_versions_version_positive CHECK (version >= 1),
    CONSTRAINT perennial_workflow_versions_mode_known CHECK (execution_mode IN (1, 2, 3)),
    CONSTRAINT perennial_workflow_versions_wake_up_priority_range CHECK (wake_up_priority BETWEEN 1 AND 100),
    -- at most one run limit, with its scope; scope 3, the creating run
    CONSTRAINT perennial_workflow_versions_run_limit_shape CHECK (
        (run_limit_id IS NULL) = (run_limit_scope IS NULL) AND (run_limit_scope IS NULL OR run_limit_scope IN (1, 2, 3))
    ),
    -- the run deadline: a positive length exactly with kind 1
    CONSTRAINT perennial_workflow_versions_run_deadline_shape CHECK (
        run_deadline_kind IN (1, 2)
        AND (run_deadline_kind = 1) = (run_deadline_length IS NOT NULL)
        AND (run_deadline_length IS NULL OR run_deadline_length > interval '0')
    ),
    -- the run hook list: one dimension from 1, 1 to HOOKS_PER_SUBJECT_MAXIMUM elements, no NULL
    CONSTRAINT perennial_workflow_versions_hooks_shape CHECK (
        hook_target_ids IS NULL
        OR (array_ndims(hook_target_ids) = 1 AND array_lower(hook_target_ids, 1) = 1
            AND cardinality(hook_target_ids) BETWEEN 1 AND 8
            AND array_position(hook_target_ids, NULL) IS NULL)
    ),
    -- the accepted signal list: one dimension from 1, 1 to 1,001 elements (the declared signals and the end
    -- request), no NULL
    CONSTRAINT perennial_workflow_versions_signals_shape CHECK (
        signal_name_ids IS NULL
        OR (array_ndims(signal_name_ids) = 1 AND array_lower(signal_name_ids, 1) = 1
            AND cardinality(signal_name_ids) BETWEEN 1 AND 1001
            AND array_position(signal_name_ids, NULL) IS NULL)
    )
);

-- one declared run limit. A limited run is a task run or a workflow run of a definition that names the limit
-- (perennial_task_names.run_limit_id, perennial_workflow_versions.run_limit_id), by every path that creates it. At most
-- max_open limited runs of one limit key hold a place at once; the others wait in arrival order. max_open is an
-- operational fact. The first registration of the limit writes the code's value; a later registration never changes
-- it; only the operator command set_max_open (kind 19) changes it, and the grow pass (perennial_run_limit_growths)
-- gives new places to the oldest waiters. the code's value is the seed and has that name, initial_max_open; a
-- registration that finds a live value other than its seed refuses nothing; perennial check --live reports it as
-- RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL. An
-- arrival takes a place only when its key's wait line is empty, so no value of max_open lets an arrival pass a
-- waiter. place_reuse_after and place_reuse_from stay part of the limit's definition: a registration that finds the
-- limit with another value is refused (RUN_LIMIT_DEFINITION_CONFLICT); a change is a new limit name. when_full is the declared choice of
-- the limit at a full key: 1 WAIT (the run waits in arrival order, as ), 2 REFUSE (the path that would make the run
-- refuses it with RUN_LIMIT_FULL and writes nothing for it: a send, a start, a rerun, a held call at its apply, a
-- fire (refused-fire cause 2), a step or a child start (a recorded refusal on the step), a recorded send or start; a
-- hook start writes no hook run and the event 'hook not started' with code 2, and its end goes on). A run that
-- arrives later (a delayed creation, a run that a caller's transaction made) is stored in state 7 as for WAIT and
-- decides at its arrival: a free place, or, at a full key, its end: a task run ends cancelled with ended_by 8
-- (REFUSED_BY_RUN_LIMIT), a workflow run ends cancelled with the state change cause 23. A REFUSE limit has no wait
-- line: the waiter rows belong to WAIT limits only. when_full is part of the definition: a registration that finds
-- another value is refused (RUN_LIMIT_DEFINITION_CONFLICT).
CREATE TABLE perennial_run_limits (
    run_limit_id integer NOT NULL,
    max_open integer NOT NULL,            -- the most limited runs of one key that hold a place at once
    place_reuse_after interval NULL,      -- NULL: a place is free again at its holder's end; else this length after
                                          -- the point that place_reuse_from names, and not before its holder's end; a
                                          -- holder that ends before it may use its place leaves the place free from
                                          -- that same time
    when_full smallint NOT NULL,          -- 1 WAIT, 2 REFUSE
    name text NOT NULL,
    key_field text NULL,                  -- the top-level input field that keys the limit (a binding of scope 2 reads its
                                          -- value); NULL: no field keys the limit. Part of the limit's definition: a
                                          -- registration that finds another value is refused
                                          -- (RUN_LIMIT_DEFINITION_CONFLICT). A caller of list_runs gives the key
                                          -- value only; the core makes the key digest from this field
    scope smallint NOT NULL DEFAULT 1,    -- the keying scope of the limit, one for every binding of it: 1 one key for the
                                          -- whole limit, 2 the value of the key field, 3 the creating run. Part of the
                                          -- limit's definition: a registration that finds another value is refused
                                          -- (RUN_LIMIT_DEFINITION_CONFLICT), and so is a binding of another scope. The
                                          -- default is for a row inserted by hand; the registration writes it
    initial_max_open integer NOT NULL, -- the value of max_open that the first registration wrote: the seed of
                                          -- the limit. Written once and never changed (set_max_open changes max_open
                                          -- only), so every reader of the limit sees the one seed. It has no default:
                                          -- every writer of a row names the seed
    place_reuse_from smallint NULL,       -- the point from which place_reuse_after counts: 1 the take of the place (a
                                          -- rate), 2 the end of its holder (a gap); NULL exactly when
                                          -- place_reuse_after is
    CONSTRAINT perennial_run_limits_pkey PRIMARY KEY (run_limit_id),
    -- the target of the composite keys of the bindings: a binding stores a copy of its limit's scope, and the key
    -- makes a copy that differs from the limit's scope unrepresentable
    CONSTRAINT perennial_run_limits_id_scope_key UNIQUE (run_limit_id, scope),
    CONSTRAINT perennial_run_limits_when_full_known CHECK (when_full IN (1, 2)),
    CONSTRAINT perennial_run_limits_name_key UNIQUE (name),
    CONSTRAINT perennial_run_limits_name_length CHECK (octet_length(name) BETWEEN 1 AND 255),
    CONSTRAINT perennial_run_limits_key_field_length CHECK (key_field IS NULL OR octet_length(key_field) BETWEEN 1 AND 255),
    CONSTRAINT perennial_run_limits_scope_matches_key_field CHECK (scope IN (1, 2, 3) AND ((scope = 2) = (key_field IS NOT NULL))),
    CONSTRAINT perennial_run_limits_max_open_range CHECK (max_open BETWEEN 1 AND 10000),
    CONSTRAINT perennial_run_limits_initial_max_open_range CHECK (initial_max_open BETWEEN 1 AND 10000),
    CONSTRAINT perennial_run_limits_reuse_range CHECK (
        place_reuse_after IS NULL OR place_reuse_after > interval '0'
    ),
    CONSTRAINT perennial_run_limits_reuse_from_matches_reuse CHECK (
        (place_reuse_after IS NULL) = (place_reuse_from IS NULL)
        AND (place_reuse_from IS NULL OR place_reuse_from IN (1, 2))
    )
);

-- one hook target: a queued task with its written deadline, or a workflow version, in the subject's run tree at depth
-- + 1, bounded by its own workflow run deadline. Steps and versions name hook targets by id (hook_target_ids). Rows
-- are never changed or deleted. Registration writes the targets of the run hooks; the first step that declares an end
-- hook writes its target in a short transaction of its own, before the transaction that writes the step (or builds
-- the graph). Both take ids from perennial_hook_target_id, insert on the identity with ON CONFLICT DO NOTHING and read
-- the id, and insert several targets in ascending (kind, task_name_id, workflow_version_id, deadline_kind,
-- deadline_length).
CREATE TABLE perennial_hook_targets (
    hook_target_id integer NOT NULL,
    task_name_id integer NULL,            -- kind 1
    workflow_version_id integer NULL,     -- kind 2
    deadline_length interval NULL,        -- deadline kind 1: the hook task run's deadline is its subject's end time
                                          -- plus this length
    kind smallint NOT NULL,               -- 1 a queued task, 2 a workflow version
    deadline_kind smallint NULL,          -- kind 1: 1 after a length (EndHookDeadline.after_end), 2 none
    CONSTRAINT perennial_hook_targets_pkey PRIMARY KEY (hook_target_id),
    CONSTRAINT perennial_hook_targets_identity UNIQUE NULLS NOT DISTINCT
        (kind, task_name_id, workflow_version_id, deadline_kind, deadline_length),
    CONSTRAINT perennial_hook_targets_shape CHECK (
        kind IN (1, 2)
        AND (kind = 1) = (task_name_id IS NOT NULL)
        AND (kind = 2) = (workflow_version_id IS NOT NULL)
        AND (kind = 1) = (deadline_kind IS NOT NULL)
        AND (deadline_kind IS NULL OR deadline_kind IN (1, 2))
        AND (deadline_kind IS NOT NULL AND deadline_kind = 1) = (deadline_length IS NOT NULL)
        AND (deadline_length IS NULL OR deadline_length > interval '0')
    )
);

-- one wait edge of a workflow version. Written once, in the registration transaction that writes the version (a
-- version is immutable), under the registry order lock. a version lists its definitions by role in three lists, and
-- the registration writes edges by role: edge kind 1 for each entry of step_definitions (the run creates the target
-- run and waits for it: a step, a child, a graph node); edge kind 2 for each entry of observed_definitions (the run
-- reads or waits on a run that it names by a ref: a ChangeOf member, a recorded read); nothing for sent_definitions
-- (a sent run is not waited for) and nothing for an end hook target (its subject ended before it starts). A graph has
-- step_definitions only. The registration then reads perennial_limit_wait_cycle and refuses a result that is not NULL
-- (RUN_LIMIT_WAIT_CYCLE). an edge of kind 1 to a workflow stores lowest_target_version, the newest version of the
-- target when this version registered (1 if the target had no version then): a start runs the version it names
-- (a child may run a version at or above the lowest known at registration) and a version is never deleted. perennial_limit_wait_cycle resolves a workflow target of kind 1 to the versions at or above it and of kind
-- 2 to every version, and it reads the edges of the source versions only.
CREATE TABLE perennial_workflow_version_waits (
    workflow_version_id integer NOT NULL,
    target_id integer NOT NULL,           -- target_kind 1: task_name_id; 2: workflow_id
    edge_kind smallint NOT NULL,          -- 1 an entry of step_definitions: the run creates the target run and waits
                                          -- for it; 2 an entry of observed_definitions: the run reads or waits on a
                                          -- run that it did not create
    target_kind smallint NOT NULL,        -- 1 a task name, 2 a workflow
    lowest_target_version smallint NULL,  -- edge kind 1 to a workflow only: the newest version of the target at this
                                          -- version's registration (1: it had none then)
    CONSTRAINT perennial_workflow_version_waits_pkey PRIMARY KEY (workflow_version_id, edge_kind, target_kind, target_id),
    CONSTRAINT perennial_workflow_version_waits_kinds CHECK (edge_kind IN (1, 2) AND target_kind IN (1, 2)),
    CONSTRAINT perennial_workflow_version_waits_lowest_version_shape CHECK (
        (edge_kind = 1 AND target_kind = 2) = (lowest_target_version IS NOT NULL)
        AND (lowest_target_version IS NULL OR lowest_target_version >= 1))
);

-- the workflow versions that a worker serves, from its registration. Written in the registration transaction of the
-- worker (one row per version that its definitions list), never updated; the reaper deletes the rows of a dead worker
-- when it writes reaped_at (4.5), in the transaction that releases its claims, and a worker deletes its own rows in the
-- statement that writes its stopped_at. perennial_limit_wait_cycle reads it: a worker takes only the wake-ups of the
-- versions that it serves (wake-up routes per version), so a run of a served version can make waits. Bounded by the
-- workers that are neither stopped nor reaped times their versions.
CREATE TABLE perennial_worker_workflow_versions (
    workflow_version_id integer NOT NULL,
    worker_id integer NOT NULL,
    CONSTRAINT perennial_worker_workflow_versions_pkey PRIMARY KEY (workflow_version_id, worker_id)
);
-- The reaper's delete by worker.
CREATE INDEX perennial_worker_workflow_versions_worker ON perennial_worker_workflow_versions (worker_id);

-- A claim route is one claim scan: (queue, execution mode) for attempts, (queue, workflow version, execution mode)
-- for wake-ups. The route is the placement of an entry: a worker claims a route only into seats of its mode. A worker
-- claims each attempt route of its declared queues that its seats serve, also a route that no task of its build names:
-- a task run keeps the route that it was sent to when a later build gives its task another mode or queue. The
-- ISOLATED route means "alone in a process": an isolated seat, or a fresh child process of the declared mode that
-- holds only that seat occupant. A culprit and a solo suspect are moved to the ISOLATED route of their queue or
-- version for the rest of their task run or workflow run. A workflow version whose mode is not isolated has two
-- wake-up routes: its declared route and its ISOLATED route.
CREATE TABLE perennial_claim_routes (
    route_id integer NOT NULL,
    workflow_version_id integer NULL,     -- wake-up routes only
    queue_id smallint NOT NULL,
    kind smallint NOT NULL,               -- 1 attempt, 2 wake-up
    execution_mode smallint NOT NULL,     -- 1 isolated, 2 shared async, 3 shared thread
    CONSTRAINT perennial_claim_routes_pkey PRIMARY KEY (route_id),
    CONSTRAINT perennial_claim_routes_kind_known CHECK (kind IN (1, 2)),
    CONSTRAINT perennial_claim_routes_mode_known CHECK (execution_mode IN (1, 2, 3)),
    CONSTRAINT perennial_claim_routes_shape_by_kind CHECK (
        (kind = 1 AND workflow_version_id IS NULL) OR (kind = 2 AND workflow_version_id IS NOT NULL)
    )
);
CREATE UNIQUE INDEX perennial_claim_routes_attempt_identity ON perennial_claim_routes (queue_id, execution_mode)
    WHERE kind = 1;
CREATE UNIQUE INDEX perennial_claim_routes_wake_up_identity ON perennial_claim_routes
    (queue_id, workflow_version_id, execution_mode) WHERE kind = 2;

-- The priorities present on a claim route. Every writer of an attempt entry makes its (route, priority) pair exist
-- before its entry insert: from its process cache of pairs, or with an insert ON CONFLICT DO NOTHING in (route_id,
-- priority) order. Registration inserts the wake-up priority of each wake-up route, and the priority of the queue for
-- the route of every registered task, also of a task that another declaration registered. So a send with the priority of
-- the queue of its task looks for no pair. Rows are never updated or deleted. At most 100 rows per route (the priority
-- CHECK). The claim reads these rows instead of a probe of the claim index that has no due_at bound.
CREATE TABLE perennial_route_priorities (
    route_id integer NOT NULL,
    priority smallint NOT NULL,
    CONSTRAINT perennial_route_priorities_pkey PRIMARY KEY (route_id, priority),
    CONSTRAINT perennial_route_priorities_priority_range CHECK (priority BETWEEN 1 AND 100)
);

-- A retention class: how long the facts of one family are kept. Its id is the first partition key of every fact
-- table. the period bound is RETENTION_PERIOD_MAXIMUM (18,250 days). a period class has leaves leaf_days wide,
-- greatest(1, ceil(period_days / 16)) (LEAVES_PER_PERIOD), so it keeps at most 16 leaves per period and fact table. A
-- record lives at least its period and at most its period plus leaf_days (at most 1/16 of the period longer, or one
-- day for a class of up to 16 days). The width is fixed when the class is written and never changes.
-- One class per (family, period) and one forever class per family.
CREATE TABLE perennial_retention_classes (
    retention_class_id smallint NOT NULL,
    family smallint NOT NULL,             -- 1 task (plain task runs), 2 workflow (workflow runs and all they own)
    kind smallint NOT NULL,               -- 1 a period of whole days, 2 forever
    period_days smallint NULL,            -- set exactly for kind 1
    leaf_days smallint NULL,              -- kind 1: the width of one leaf in days, greatest(1, ceil(period_days /
                                          -- 16))
    CONSTRAINT perennial_retention_classes_pkey PRIMARY KEY (retention_class_id),
    CONSTRAINT perennial_retention_classes_family_known CHECK (family IN (1, 2)),
    CONSTRAINT perennial_retention_classes_shape_by_kind CHECK (
        (kind = 1 AND period_days IS NOT NULL AND period_days BETWEEN 1 AND 18250
             AND leaf_days IS NOT NULL AND leaf_days = greatest(1, ceil(period_days::numeric / 16.0))::smallint)
        OR (kind = 2 AND period_days IS NULL AND leaf_days IS NULL)
    ),
    CONSTRAINT perennial_retention_classes_identity UNIQUE NULLS NOT DISTINCT (family, period_days)
);

-- One error code text. The engine writes the public names of its own codes; the declared codes of the app are
-- registered beside them. A code is 1 to 64 bytes of A-Z, 0-9 and _ (API v9), so the wire form of a feed event
-- (a text of at most 64 characters) holds every registered code.
CREATE TABLE perennial_error_codes (
    error_code_id integer NOT NULL,
    code text NOT NULL,
    CONSTRAINT perennial_error_codes_pkey PRIMARY KEY (error_code_id),
    CONSTRAINT perennial_error_codes_code_key UNIQUE (code),
    CONSTRAINT perennial_error_codes_code_shape CHECK (code ~ '^[A-Z0-9_]{1,64}$')
);

-- every durable function workflow has the reserved name 'perennial.end_request' (the built-in signal END_REQUEST,
-- buffer_limit 1), written by every registration of the workflow beside its declared signals with ON CONFLICT
-- (workflow_id, name) DO NOTHING; the upgrade writes it for every registered durable function workflow. The client
-- refuses a declared signal of that name (SIGNAL_NAME_RESERVED) before any registration write. a graph workflow has
-- no row of the reserved name, so no graph signal wait can name END_REQUEST (the build refuses a shape that names it,
-- and perennial check refuses the definition), and request_end on a graph run is refused
-- (RUN_OF_ANOTHER_DEFINITION) with nothing written.
CREATE TABLE perennial_signal_names (
    signal_name_id integer NOT NULL,
    workflow_id integer NOT NULL,
    buffer_limit integer NOT NULL,        -- buffered signals of this name per workflow run; 1 for the reserved name
                                          -- of the end request
    match_key_rule smallint NOT NULL,     -- whether each send and each wait gives a match key: 1 no, 2 yes
    name text NOT NULL,
    CONSTRAINT perennial_signal_names_pkey PRIMARY KEY (signal_name_id),
    CONSTRAINT perennial_signal_names_identity UNIQUE (workflow_id, name),
    CONSTRAINT perennial_signal_names_buffer_range CHECK (buffer_limit BETWEEN 1 AND 10000),
    CONSTRAINT perennial_signal_names_match_key_rule_known CHECK (match_key_rule IN (1, 2)),
    CONSTRAINT perennial_signal_names_name_length CHECK (octet_length(name) BETWEEN 1 AND 255)
);

-- One published value name of a workflow or of a task: a published value is one primitive for both run kinds.
CREATE TABLE perennial_value_names (
    value_name_id integer NOT NULL,
    workflow_id integer NULL,             -- owner kind 2
    task_name_id integer NULL,            -- owner kind 1
    owner_kind smallint NOT NULL,         -- 1 a task, 2 a workflow
    name text NOT NULL,
    CONSTRAINT perennial_value_names_pkey PRIMARY KEY (value_name_id),
    CONSTRAINT perennial_value_names_identity UNIQUE NULLS NOT DISTINCT (owner_kind, workflow_id, task_name_id, name),
    CONSTRAINT perennial_value_names_owner CHECK (
        owner_kind IN (1, 2) AND (owner_kind = 1) = (task_name_id IS NOT NULL)
        AND (owner_kind = 2) = (workflow_id IS NOT NULL)
    ),
    CONSTRAINT perennial_value_names_name_length CHECK (octet_length(name) BETWEEN 1 AND 255)
);

-- Stored task options (timeout, cancel grace, retry policy), stored once per distinct value.
CREATE TABLE perennial_task_options (
    options_id integer NOT NULL,
    options_digest uuid NOT NULL,         -- 128-bit digest of the encoded options
    options bytea NOT NULL,
    CONSTRAINT perennial_task_options_pkey PRIMARY KEY (options_id),
    CONSTRAINT perennial_task_options_digest_key UNIQUE (options_digest)
);

-- one registered schedule name. Registration writes a row for each schedule that it lists; no path deletes a row. A
-- schedule fire writes its id on the run (schedule_name_id, origin 2), so the run names the schedule of its fire also
-- after the app renamed, dropped or removed the schedule. a removed data schedule keeps its name row with no
-- definition row, so a command that names it refuses SCHEDULE_WAS_REMOVED (a name with no name row refuses
-- SCHEDULE_NOT_REGISTERED).
CREATE TABLE perennial_schedule_names (
    schedule_name_id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT perennial_schedule_names_pkey PRIMARY KEY (schedule_name_id),
    CONSTRAINT perennial_schedule_names_name_length CHECK (octet_length(name) BETWEEN 1 AND 255)
);
CREATE UNIQUE INDEX perennial_schedule_names_name ON perennial_schedule_names (name);

-- one stored schedule definition, with one owner: the code or data (owner 2: create writes it; only change and remove
-- change it; a registration that lists a name that data holds is refused, SCHEDULE_NAME_OWNED_BY_DATA). A row of the
-- code belongs to one named schedule set: a registration deletes only rows of its own set, and a registration that lists
-- a name of another set is refused, SCHEDULE_NAME_OWNED_BY_OTHER_SET. One scheduler
-- fires every row and runs no user code: the target's input is stored, encoded at the registration or at the create.
-- Every create, change and remove takes the schedule's state row first, as a fire does. A remove deletes the row; the
-- schedule name row, the runs and the refused-fire events stay. The fire options are the options of a send: a task
-- target's priority and deadline after its fire time; every target's retention class. request_digest is the digest of
-- the target and the plain canonical input, made by the client at the registration or the create; a fire writes it as
-- its run's request_digest, and the content check of a fire time compares it with the found run's. The scheduler
-- never decodes the input.
CREATE TABLE perennial_schedule_definitions (
    schedule_name_id integer NOT NULL,
    command_id uuid NULL,                 -- owner 2: the create command row (kind 20)
    request_digest uuid NOT NULL,         -- the digest of the target and the plain input
    created_at timestamptz NOT NULL,
    deadline_after interval NULL,         -- task targets: the task run deadline after its fire time
    task_name_id integer NULL,            -- target_kind 1
    workflow_id integer NULL,             -- target_kind 2: the workflow of the runs that a fire starts
    workflow_version smallint NULL,       -- target_kind 2: the version that every fire starts (the declared one)
    catch_up integer NOT NULL,            -- the newest missed fire times that a fire sends (>= 1)
    priority smallint NULL,               -- task targets: 1 to 100
    retention_class_id smallint NOT NULL, -- the class of every run that a fire makes
    owner smallint NOT NULL,              -- 1 the code, 2 data
    target_kind smallint NOT NULL,        -- 1 a task, 2 a workflow
    input bytea NOT NULL,                 -- the encoded input of the target (the constant input)
    pattern text NOT NULL,                -- the pattern, canonical JSON text; each cron expression of 255 bytes fits
    time_zone text NOT NULL,              -- an IANA zone name
    schedule_set text NULL,               -- owner 1: the name of the schedule set that owns the row
    CONSTRAINT perennial_schedule_definitions_pkey PRIMARY KEY (schedule_name_id),
    CONSTRAINT perennial_schedule_definitions_shape CHECK (
        owner IN (1, 2) AND target_kind IN (1, 2)
        AND (owner = 2) = (command_id IS NOT NULL)
        AND (owner = 1) = (schedule_set IS NOT NULL)
        AND (schedule_set IS NULL OR octet_length(schedule_set) BETWEEN 1 AND 255)
        AND (target_kind = 1) = (task_name_id IS NOT NULL) AND (target_kind = 2) = (workflow_id IS NOT NULL)
        AND (target_kind = 2) = (workflow_version IS NOT NULL) AND (workflow_version IS NULL OR workflow_version >= 1)
        AND (priority IS NULL OR (target_kind = 1 AND priority BETWEEN 1 AND 100))
        AND (deadline_after IS NULL OR (target_kind = 1 AND deadline_after > interval '0'))
        AND catch_up >= 1
        AND octet_length(pattern) BETWEEN 1 AND 8192 AND octet_length(time_zone) BETWEEN 1 AND 64
        AND octet_length(input) <= 267386880
    )
) WITH (fillfactor = 100);

-- one row for each schedule set that a worker registered, also for a set with no schedule. A registration of a worker
-- with a set writes the row in the transaction that writes the schedules of the set. When the worker of registered_by
-- is dead or stopped, or older than another live worker with the set, that live worker writes its schedules of the set
-- again. perennial check --live compares the schedules of the set with those of its build when that worker is live.
-- A row is kept, as a task name is: a set that no app declares any more keeps its row and its schedules.
CREATE TABLE perennial_schedule_sets (
    registered_by integer NOT NULL,       -- the worker that wrote the set last (perennial_workers.worker_id)
    name text NOT NULL,
    CONSTRAINT perennial_schedule_sets_pkey PRIMARY KEY (name),
    CONSTRAINT perennial_schedule_sets_name_length CHECK (octet_length(name) BETWEEN 1 AND 255)
);

-- One built graph, shared by every graph workflow run with the same digest. Immutable. gives the encoding and the
-- lock order of a start (find or insert by digest, then lock the id that was found).
CREATE TABLE perennial_graph_shapes (
    shape_id integer NOT NULL,
    shape_digest uuid NOT NULL,
    created_at timestamptz NOT NULL,
    node_count smallint NOT NULL,
    nodes bytea NOT NULL,                 -- per node: kind, the node id text (checked at the build), task name,
                                          -- route, priority, join rule, the node's hook list, the input sources, the
                                          -- match key digest of a signal-wait node,...
    edges bytea NOT NULL,                 -- successors per node with the edge tolerance
    policy bytea NOT NULL,                -- the end join (members: node indexes, plain or outcome; the join kind; the
                                          -- quorum count) and the output node
    CONSTRAINT perennial_graph_shapes_pkey PRIMARY KEY (shape_id),
    CONSTRAINT perennial_graph_shapes_digest_key UNIQUE (shape_digest),
    CONSTRAINT perennial_graph_shapes_node_count_range CHECK (node_count BETWEEN 1 AND 10000)
);

-- One worker process. Rows are kept: fact rows name worker_id.
CREATE TABLE perennial_workers (
    worker_id integer NOT NULL,
    beat_count bigint NOT NULL,           -- the worker's own beat counter: each beat writes the next value of a
                                          -- counter in the worker's memory, so no value repeats after a lost commit;
                                          -- the reaper judges death by this count
    death_span interval NOT NULL,         -- the time that beat_count may stand still before another worker declares this
                                          -- one dead: its own self_stop_after + beat_interval + the kill wait of its
                                          -- children + liveness_margin, written at its registration. Each reaper counts
                                          -- it on its own monotonic clock
    settle_span interval NOT NULL,        -- the time from the declaration of the death to the settlement of the begun
                                          -- work: a worker that still runs learns of its death at its next beat and
                                          -- then kills its children, so its own beat_interval + the kill wait of its
                                          -- children, written at its registration. Each reaper counts it on its own
                                          -- monotonic clock, from its first read of the dead worker
    claim_lease interval NOT NULL,        -- the time after which a wake-up that this worker claimed and never began
                                          -- goes back to waiting, counted from the later of the claim and the last beat
                                          -- (alive_at): the worker's own claim_lease, written at its registration
    booted_at timestamptz NOT NULL,
    alive_at timestamptz NOT NULL,        -- the database time of the last beat (display, and the lease of the claimed
                                          -- wake-ups; not used to judge death)
    dead_at timestamptz NULL,             -- written once, by the reaper, as greatest(perennial_now, alive_at)
    reaped_at timestamptz NULL,           -- written once, by a reaper that found no claimed or begun entry of this
                                          -- dead worker, as greatest(perennial_now, dead_at); after it no entry of the
                                          -- worker can exist
    drain_requested_at timestamptz NULL,  -- a drain request (the operator command drain_worker; "stop request"
                                          -- names the request to a running attempt);
                                          -- the beat returns it, and the worker runs the drain of SIGTERM
    drain_command_id uuid NULL,           -- its operator command row (kind 13)
    pid integer NOT NULL,
    hostname text NOT NULL,
    process_name text NOT NULL,
    capabilities bytea NOT NULL,          -- registered task names, workflow versions, execution modes
    schema_version bigint NOT NULL,       -- the schema version (the newest migration version) of the build that
                                          -- registered the worker; an installer refuses a migration whose
                                          -- min_compatible_version is above this value while the worker is live
    stopped_at timestamptz NULL,          -- written once, by the worker itself at the end of a clean drain, as
                                          -- greatest(perennial_now, alive_at), in one statement that matches only while the
                                          -- worker holds no claimed or begun entry; a stopped worker is not live, and the
                                          -- reaper never declares it dead
    -- What the worker started with, as it resolved its settings: written once, by the registration, for the operator.
    -- No rule reads it. All NULL for the owner of the runs of a test runtime, which has no profile.
    beat_interval interval NULL,
    self_stop_after interval NULL,        -- the worker stops itself after this time without a beat that arrived
    drain_timeout interval NULL,          -- how long a stopping worker waits for its running work
    turn_linger interval NULL,            -- the limits of one workflow turn; NULL for an app with no workflow
    turn_time_slice interval NULL,
    turn_time_limit interval NULL,
    turn_crash_limit smallint NULL,
    claims_past_seats integer NULL,       -- the tasks that the worker claims past its free seats
    connections integer NULL,             -- the most database connections of the worker process
    isolated_children integer NULL,       -- the isolated children; NULL when the profile starts none
    isolated_connections integer NULL,    -- the most database connections of one child
    isolated_replaced_after_tasks integer NULL, -- the tasks after which a child is replaced; NULL for no limit
    isolated_replaced_above_bytes bigint NULL, -- the memory at which a child is replaced; NULL for no limit
    shared_async_children integer NULL,   -- the shared async children; NULL when the profile starts none
    shared_async_seats integer NULL,      -- the seats of one child
    shared_async_connections integer NULL, -- the most database connections of one child
    shared_async_replaced_after_tasks integer NULL, -- the tasks after which a child is replaced; NULL for no limit
    shared_async_replaced_above_bytes bigint NULL, -- the memory at which a child is replaced; NULL for no limit
    shared_thread_children integer NULL,  -- the shared thread children; NULL when the profile starts none
    shared_thread_seats integer NULL,     -- the seats of one child
    shared_thread_connections integer NULL, -- the most database connections of one child
    shared_thread_replaced_after_tasks integer NULL, -- the tasks after which a child is replaced; NULL for no limit
    shared_thread_replaced_above_bytes bigint NULL, -- the memory at which a child is replaced; NULL for no limit
    CONSTRAINT perennial_workers_pkey PRIMARY KEY (worker_id),
    CONSTRAINT perennial_workers_beat_count_nonnegative CHECK (beat_count >= 0),
    CONSTRAINT perennial_workers_death_span_positive CHECK (death_span > interval '0'),
    CONSTRAINT perennial_workers_settle_span_positive CHECK (settle_span > interval '0'),
    CONSTRAINT perennial_workers_claim_lease_positive CHECK (claim_lease > interval '0'),
    CONSTRAINT perennial_workers_dead_after_alive CHECK (dead_at IS NULL OR dead_at >= alive_at),
    CONSTRAINT perennial_workers_stopped_after_alive CHECK (stopped_at IS NULL OR stopped_at >= alive_at),
    CONSTRAINT perennial_workers_not_stopped_and_dead CHECK (stopped_at IS NULL OR dead_at IS NULL),
    CONSTRAINT perennial_workers_reaped_after_dead CHECK (
        reaped_at IS NULL OR (dead_at IS NOT NULL AND reaped_at >= dead_at)
    ),
    CONSTRAINT perennial_workers_drain_pair CHECK ((drain_requested_at IS NULL) = (drain_command_id IS NULL)),
    CONSTRAINT perennial_workers_configuration_whole CHECK (
        num_nulls(beat_interval, self_stop_after, drain_timeout, claims_past_seats, connections) IN (0, 5)
    ),
    CONSTRAINT perennial_workers_configuration_positive CHECK (
        least(beat_interval, self_stop_after, drain_timeout) > interval '0' AND claims_past_seats >= 0 AND connections >= 1
    ),
    CONSTRAINT perennial_workers_turns_whole CHECK (
        num_nulls(turn_linger, turn_time_slice, turn_time_limit, turn_crash_limit) IN (0, 4)
        AND (turn_crash_limit IS NULL OR beat_interval IS NOT NULL)
    ),
    CONSTRAINT perennial_workers_turns_positive CHECK (
        turn_linger >= interval '0' AND least(turn_time_slice, turn_time_limit) > interval '0' AND turn_crash_limit >= 1
    ),
    CONSTRAINT perennial_workers_isolated_whole CHECK (
        num_nulls(isolated_children, isolated_connections) IN (0, 2)
        AND (isolated_children IS NOT NULL OR num_nonnulls(isolated_replaced_after_tasks, isolated_replaced_above_bytes) = 0)
        AND (isolated_children IS NULL OR beat_interval IS NOT NULL)
    ),
    CONSTRAINT perennial_workers_isolated_positive CHECK (
        least(isolated_children, isolated_connections, isolated_replaced_after_tasks) >= 1 AND isolated_replaced_above_bytes >= 1
    ),
    CONSTRAINT perennial_workers_shared_async_whole CHECK (
        num_nulls(shared_async_children, shared_async_connections, shared_async_seats) IN (0, 3)
        AND (shared_async_children IS NOT NULL OR num_nonnulls(shared_async_replaced_after_tasks, shared_async_replaced_above_bytes) = 0)
        AND (shared_async_children IS NULL OR beat_interval IS NOT NULL)
    ),
    CONSTRAINT perennial_workers_shared_async_positive CHECK (
        least(shared_async_children, shared_async_connections, shared_async_seats, shared_async_replaced_after_tasks) >= 1 AND shared_async_replaced_above_bytes >= 1
    ),
    CONSTRAINT perennial_workers_shared_thread_whole CHECK (
        num_nulls(shared_thread_children, shared_thread_connections, shared_thread_seats) IN (0, 3)
        AND (shared_thread_children IS NOT NULL OR num_nonnulls(shared_thread_replaced_after_tasks, shared_thread_replaced_above_bytes) = 0)
        AND (shared_thread_children IS NULL OR beat_interval IS NOT NULL)
    ),
    CONSTRAINT perennial_workers_shared_thread_positive CHECK (
        least(shared_thread_children, shared_thread_connections, shared_thread_seats, shared_thread_replaced_after_tasks) >= 1 AND shared_thread_replaced_above_bytes >= 1
    )
) WITH (fillfactor = 50);
-- The reaper reads the live workers: neither dead nor stopped. A beat changes no key and no predicate column, so it
-- stays HOT; a stop request changes no indexed column either.
CREATE INDEX perennial_workers_live ON perennial_workers (worker_id) WHERE dead_at IS NULL AND stopped_at IS NULL;
-- Every reaper pass works on the dead workers that no reaper finished. The beat and the death compare-and-swap state
-- dead_at IS NULL AND stopped_at IS NULL, which does not imply this predicate.
CREATE INDEX perennial_workers_unreaped ON perennial_workers (worker_id) WHERE dead_at IS NOT NULL AND reaped_at IS NULL;

-- The cap of one capped queue, or of the cluster, in queue permits.
CREATE TABLE perennial_queue_permit_pools (
    pool_id smallint NOT NULL,
    permit_limit integer NOT NULL,
    queue_id smallint NULL,               -- kind 1 only
    kind smallint NOT NULL,               -- 1 queue, 2 cluster
    stripe_count smallint NOT NULL,
    CONSTRAINT perennial_queue_permit_pools_pkey PRIMARY KEY (pool_id),
    CONSTRAINT perennial_queue_permit_pools_kind_known CHECK (kind IN (1, 2)),
    CONSTRAINT perennial_queue_permit_pools_queue_by_kind CHECK ((kind = 1) = (queue_id IS NOT NULL)),
    CONSTRAINT perennial_queue_permit_pools_limit_positive CHECK (permit_limit >= 1),
    CONSTRAINT perennial_queue_permit_pools_stripes_range CHECK (
        stripe_count BETWEEN 1 AND 64 AND stripe_count <= permit_limit
    )
);
CREATE UNIQUE INDEX perennial_queue_permit_pools_one_per_queue ON perennial_queue_permit_pools (queue_id)
    WHERE kind = 1;
CREATE UNIQUE INDEX perennial_queue_permit_pools_one_cluster ON perennial_queue_permit_pools (kind) WHERE kind = 2;

-- the settings that act on the whole cluster, one registered row. Each worker writes its declared values at its
-- registration (the newest registration wins, as for task names; when that worker is not live, the newest live worker
-- writes its declaration again). A process that finds no row refuses CLUSTER_SETTINGS_NOT_REGISTERED. A sweep
-- reads its window in its own statement; the stored-value check reads the row through the registry cache. one window
-- for every side record of a request; the cluster cap is a fact of the cluster. batches_at_once, the batches that the
-- app runs at once over the cluster, which perennial check --live uses (SHARED_LOCK_TABLE_SMALL_FOR_BATCHES); no
-- built-in value.
CREATE TABLE perennial_cluster_settings (
    registered_at timestamptz NOT NULL,
    stored_value_limit_kind smallint NOT NULL,    -- 1 at most stored_value_limit bytes, 2 the largest storable value:
                                          -- STORED_VALUE_MAXIMUM of the build that reads the row
    stored_value_limit bigint NULL,       -- set exactly with kind 1; bytes: the largest stored value that a writer
                                          -- accepts (1 KiB to STORED_VALUE_MAXIMUM); it acts at a write only
    registered_by integer NOT NULL,       -- the worker that wrote the registry last: each write of a whole declaration
                                          -- writes this row. When that worker is not live, the newest live worker
                                          -- writes its declaration again
    cluster_cap integer NULL,             -- the cluster cap in queue permits; NULL: no cluster cap
    worker_snapshot_days smallint NOT NULL,       -- the window of perennial_worker_states
    incident_record_days smallint NOT NULL,       -- the window of perennial_child_process_incidents
    request_record_days smallint NOT NULL,        -- the window of every side record of a request:
                                                  -- perennial_operator_commands, applied perennial_caller_commands and
                                                  -- perennial_idempotency_keys whose keep window passed
    batches_at_once integer NOT NULL,             -- 0 to 10,000
    registry_digest uuid NOT NULL,        -- perennial_registry_digest() at the end of the last write of the registry. A
                                          -- send writes the ids that its process read with this digest, and nothing
                                          -- when the row holds another one
    suspected_tasks smallint NOT NULL DEFAULT 1,  -- a task that stood in a child process incident: 1 its next attempts
                                                  -- are tested alone, 2 it keeps sharing a process
    CONSTRAINT perennial_cluster_settings_stored_value_limit_kind_known CHECK (stored_value_limit_kind IN (1, 2)),
    CONSTRAINT perennial_cluster_settings_stored_value_limit_with_its_kind CHECK (
        (stored_value_limit_kind = 1) = (stored_value_limit IS NOT NULL)
    ),
    CONSTRAINT perennial_cluster_settings_stored_value_limit_range CHECK (
        stored_value_limit BETWEEN 1024 AND 267386880
    ),
    CONSTRAINT perennial_cluster_settings_windows_range CHECK (
        request_record_days BETWEEN 1 AND 1825 AND worker_snapshot_days BETWEEN 1 AND 1825
        AND incident_record_days BETWEEN 1 AND 1825
    ),
    CONSTRAINT perennial_cluster_settings_cluster_cap_range CHECK (cluster_cap IS NULL OR cluster_cap >= 1),
    CONSTRAINT perennial_cluster_settings_batches_range CHECK (batches_at_once BETWEEN 0 AND 10000),
    CONSTRAINT perennial_cluster_settings_suspected_tasks_known CHECK (suspected_tasks IN (1, 2))
);
-- At most one row: a unique index on a constant. A registration writes it with INSERT... ON CONFLICT ((true)) DO
-- UPDATE.
CREATE UNIQUE INDEX perennial_cluster_settings_one_row ON perennial_cluster_settings ((true));

-- how far each sweep of the side records of a request has deleted, one row per record kind. record_kind 1: the
-- applied caller commands: every applied caller command with applied_at below deleted_below may be gone; every one at
-- or above it is kept. The answer read of a queued call reads it in the statement of its probe: no row, and the
-- call's id time minus MAX_CLIENT_CLOCK_SKEW at or above deleted_below, proves that the call did not commit, whatever
-- the window was and however it changed. the mark applies to held calls only (an inline call's record is its run row,
-- kept by its retention class); an id whose range is detaching or dropped (state 3 or 4) answers
-- that retention deleted the request record, before this test; on the separate app database the outbox call lock proves "not
-- committed" first. record_kind 2: the operator commands: every command record with applied_at below deleted_below
-- may be gone; a repeated command that finds no record reads it in the statement of its probe: the command id's time
-- minus MAX_CLIENT_CLOCK_SKEW_SECS below the mark answers that its record is deleted; at or above it, the first call
-- did not commit, and the repeat applies the command now. Each sweep (request_record_days, read in its statement)
-- raises its own row, never lowers it, in the transaction of its delete. The two rows are written once, by the first
-- registration.
CREATE TABLE perennial_sweep_marks (
    deleted_below timestamptz NOT NULL,
    record_kind smallint NOT NULL,        -- 1 applied caller commands, 2 operator commands
    CONSTRAINT perennial_sweep_marks_pkey PRIMARY KEY (record_kind),
    CONSTRAINT perennial_sweep_marks_kind_known CHECK (record_kind IN (1, 2)),
    CONSTRAINT perennial_sweep_marks_not_plus_infinity CHECK (deleted_below <> 'infinity'::timestamptz)
);

------------------------------------------------------------------------------------------------------------------------
-- In flight (small rows that change and are deleted)
------------------------------------------------------------------------------------------------------------------------

-- two queue tables, one per thing that a worker can claim: perennial_attempt_queue (the next attempt of a task run;
-- queue entry kind 1) and perennial_wake_up_queue (the next wake-up of a workflow run; kind 2). kept both in one
-- parent, partitioned by LIST (kind), with one set of CHECKs for both kinds. Every statement of the design names one
-- kind as a constant, so each one now names one table: the same rows, the same locks, the same lock order and the
-- same plans. A rule that holds for both kinds (the state, claim, park, limit and permit rules) is written once in
-- each table, with the same text where the rule is the same. State codes (one code, one meaning, in both tables): 1
-- waiting, 2 claimed, 3 begun (attempts), 4 parked (attempts), 5 stop requested (attempts), 6 waits for a limit
-- place, 7 arrives when due. The wake-up table admits 1, 2, 6 and 7. state 6, waits for a limit place (attempts and
-- wake-ups): the member of a full limit key of a WAIT limit waits in its key's wait line (perennial_run_limit_waiters).
-- parked_at is set in states 4, 6 and 7, so the claim indexes leave the entry out. A wake-up in state 6 holds the
-- next timer of its run in deadline (the least of the workflow run deadline and the end window end) for the deadline
-- pass. Every entry carries the limit facts of its subject (run_limit_id, limit_key_digest), so every path that may
-- end a limited run takes its limit key lock before its first in-flight row. state 7, arrives when due (attempts and
-- wake-ups): a limited run that a delay or a caller's transaction made is stored with its limit facts, no place and
-- no waiter row, so it holds nothing of its key. parked_at is set and arrives_at holds its due time, the column of
-- the arrival indexes. The arrival pass, an engine transaction, takes the key lock after the due time and moves the
-- entry to waiting (a place) or to state 6 (the wait line); a direct arrival of the same key first arrives the due
-- state-7 entries of its key, so the arrivals of one key are in due order. No caller's transaction takes a limit key
-- lock.

-- One attempt entry: the next attempt of a live task run. States 1 to 7: 4 parked (origin 4: nothing new may start in
-- its workflow run: the run is paused, quarantined or quarantined while paused;. A hook task run, origins 5 and 6, is
-- never parked: it is not part of its run's lifecycle), 5 stop requested. The update 3 -> 5 changes state, stop_cause
-- and stop_requested_at, which no index names, so it can be HOT; a state 5 entry keeps claimed_at, so it stays in the
-- lease index (the reaper finds it) and out of the claim and deadline indexes. The claim shape of attempts: the claim
-- moves the attempt out of the claim index and into the lease index (not HOT; its new index entries land in indexes
-- that the take does not read). The begin changes only state and begun_at, which no index names, so the begin is HOT.
-- A claimed attempt whose claim lease expired goes back to waiting by the lease expiry pass. Solo-at-once probation:
-- every suspect of an unexplained shared child process death retries waiting on the shared ISOLATED route (no local
-- split phase, no held probation claims for splits); only a fresh-process confirmation (seat end code 16, death in a
-- reused isolated process) runs once in a fresh process. Fillfactor 80: the claim is not HOT by design, so it needs
-- no free room on its page; the begin is HOT when its page has room for the 8 bytes of begun_at.
CREATE TABLE perennial_attempt_queue (
    task_run_id uuid NOT NULL,            -- the task run
    workflow_run_id uuid NULL,            -- origins 4, 5, 6: the workflow run that owns the task run (for origins 5
                                          -- and 6: for retention only). Origin 7 has no owner
    limit_key_digest uuid NULL,           -- the limit key of a limited task run, copied from it; never changed
    due_at timestamptz NOT NULL,          -- claimable from this time; a claim does not change it
    arrives_at timestamptz NULL,          -- state 7 only: equal to due_at; the arrival indexes read it
    lease_until timestamptz NULL,         -- claimed and begun: the end of the latest claim lease (database clock);
                                          -- the begin keeps it (the lease that the begin met)
    claimed_at timestamptz NULL,          -- claimed, begun and stop requested: the time of the latest claim
    parked_at timestamptz NULL,           -- states 4, 6 and 7: when the entry left the claim index
    claim_generation bigint NULL,         -- claimed and begun: the fence, from perennial_claim_generation
    limit_wait_seq bigint NULL,           -- state 6 only: the arrival number of the entry's waiter row
    begun_at timestamptz NULL,            -- begun and stop requested: greatest(the time of the begin, claimed_at); the
                                          -- time is perennial_now, and for a workflow step the run-locked time
    stop_requested_at timestamptz NULL,   -- state 5 only: when the stop request reached the begun attempt,
                                          -- greatest(perennial_clock_timestamp, begun_at)
    deadline timestamptz NULL,            -- the task run deadline (good_until); NULL from the begin of attempt 1 of a
                                          -- deadline before the first attempt (scope 1), and on its retry entries
    route_id integer NOT NULL,            -- the placement: a worker claims a route only into seats of its mode
    worker_id integer NULL,               -- claimed, begun and stop requested
    task_name_id integer NOT NULL,        -- the claim filters the task names that the worker knows it lacks, and
                                          -- returns it; a worker that claims a task name it did not register releases
                                          -- the claim with a delay
    run_limit_id integer NULL,            -- the run limit of a limited task run, with limit_key_digest; the claim
                                          -- returns both
    step_seq integer NULL,                -- origin 4: the step of the task run, copied from it; never changed. The end
                                          -- of an attempt tells the workflow run which step ended
    priority smallint NOT NULL,
    state smallint NOT NULL,              -- 1 waiting, 2 claimed, 3 begun, 4 parked, 5 stop requested, 6 waits for a
                                          -- limit place, 7 arrives when due
    attempt smallint NOT NULL,            -- the attempt number
    claims smallint NOT NULL,             -- claims of this attempt so far, counted up to 32,767 (a lease that ended
                                          -- and a release leave the count; the next claim adds 1 below the bound;
                                          -- 32,767 reads "32,767 or more")
    origin smallint NOT NULL,             -- the task run origin (1 send, 2 schedule fire, 3 rerun, 4 workflow step, 5
                                          -- step hook, 6 run hook; 7 sent by a durable function;)
    suspect_count smallint NOT NULL,      -- the unexplained shared child process deaths that took an attempt of this
                                          -- task run (0, 1, 2). Under solo-at-once probation, at 1 the retry goes
                                          -- straight to the ISOLATED route of its queue (no split); at 2 the run
                                          -- stays on the ISOLATED route for the rest of its life. A retry entry
                                          -- carries it from the entry it replaces
    failed_begins smallint NOT NULL DEFAULT 0, -- the claims of this task run whose begin failed because the stored
                                          -- record of the run could not be read, or because the database refused
                                          -- it for a value of the run's own row. At the max_attempts of the run
                                          -- the claim ends it (ended_by 9 or 10). No other release counts, and a begin
                                          -- that works keeps the count. A retry entry carries it from the entry
                                          -- it replaces
    stop_cause smallint NULL,             -- state 5 only: the ended_by code of the stopper, which its task run end
                                          -- takes: 3 task run cancel (origins 1, 2, 3, 5, 6, 7), 4 workflow run
                                          -- ending (origin 4), 6 stopped by its workflow's code; 7 task run cancel by
                                          -- a run
    retention_class_id smallint NOT NULL, -- the retention class of the task run
    queue_stripe smallint NULL,           -- the stripe of the queue permit (queue pool) this entry holds
    cluster_stripe smallint NULL,         -- the stripe of the queue permit (cluster pool) this entry holds
    sent_alone smallint NULL,             -- the claim moved this attempt to the ISOLATED route because of its task: 1 a
                                          -- test (placement 2), 2 a counted attempt (placement 3). The end of the
                                          -- attempt settles it on the row of the task name, and a parked attempt gives
                                          -- it back. A retry entry starts with NULL
    CONSTRAINT perennial_attempt_queue_pkey PRIMARY KEY (task_run_id),
    CONSTRAINT perennial_attempt_queue_state_known CHECK (state IN (1, 2, 3, 4, 5, 6, 7)),
    CONSTRAINT perennial_attempt_queue_worker_by_state CHECK ((state IN (2, 3, 5)) = (worker_id IS NOT NULL)),
    CONSTRAINT perennial_attempt_queue_generation_by_state CHECK ((state IN (2, 3, 5)) = (claim_generation IS NOT NULL)),
    CONSTRAINT perennial_attempt_queue_begun_at_by_state CHECK ((state IN (3, 5)) = (begun_at IS NOT NULL)),
    -- the lease is set for claimed, begun and stop-requested attempts
    CONSTRAINT perennial_attempt_queue_lease_by_state CHECK (
        (state IN (2, 3, 5)) = (lease_until IS NOT NULL) AND (lease_until IS NULL OR lease_until > claimed_at)
    ),
    -- The claim time. It is also the column of the claim index predicate: claimed_at IS NULL holds exactly for a
    -- waiting, parked, limit-waiting or arriving entry.
    CONSTRAINT perennial_attempt_queue_claimed_at_by_state CHECK (
        (state IN (2, 3, 5)) = (claimed_at IS NOT NULL) AND (begun_at IS NULL OR begun_at >= claimed_at)
    ),
    -- the stop facts exist exactly in state 5; the stopper fits the origin (a task run cancel for every task run that
    -- is not a step: plain task runs, hook task runs and task runs sent by a durable function, an ending and the
    -- code's stop only for steps: a run's ending never stops a hook or a task run that the run sent); the stop
    -- request comes after the begin.
    CONSTRAINT perennial_attempt_queue_stop_by_state CHECK (
        (state = 5) = (stop_cause IS NOT NULL) AND (state = 5) = (stop_requested_at IS NOT NULL)
        AND (stop_cause IS NULL
             OR (stop_cause IN (3, 7) AND origin IN (1, 2, 3, 5, 6, 7, 8))
             OR (stop_cause IN (4, 6) AND origin = 4))
        AND (stop_requested_at IS NULL OR stop_requested_at >= begun_at)
    ),
    CONSTRAINT perennial_attempt_queue_parked_by_state CHECK ((state IN (4, 6, 7)) = (parked_at IS NOT NULL)),
    CONSTRAINT perennial_attempt_queue_limit_wait_by_state CHECK ((state = 6) = (limit_wait_seq IS NOT NULL)),
    CONSTRAINT perennial_attempt_queue_arrival_by_state CHECK (
        (state = 7) = (arrives_at IS NOT NULL) AND (arrives_at IS NULL OR arrives_at = due_at)
    ),
    -- the limit facts: both or neither; only a limited entry waits or arrives later
    CONSTRAINT perennial_attempt_queue_limit_pair CHECK (
        (run_limit_id IS NULL) = (limit_key_digest IS NULL) AND (state NOT IN (6, 7) OR run_limit_id IS NOT NULL)
    ),
    -- origin 7 (sent by a durable function) has no owner
    CONSTRAINT perennial_attempt_queue_attempt_shape CHECK (
        attempt BETWEEN 1 AND 32767 AND origin BETWEEN 1 AND 8 AND suspect_count BETWEEN 0 AND 2
        AND claims >= 0 AND (state IN (1, 4, 6, 7) OR claims >= 1)
        AND (origin IN (4, 5, 6)) = (workflow_run_id IS NOT NULL)
    ),
    CONSTRAINT perennial_attempt_queue_failed_begins_range CHECK (failed_begins >= 0),
    CONSTRAINT perennial_attempt_queue_sent_alone_known CHECK (sent_alone IN (1, 2)),
    -- the entry of a workflow step names the step, and no other entry does
    CONSTRAINT perennial_attempt_queue_step_by_origin CHECK ((origin = 4) = (step_seq IS NOT NULL)),
    CONSTRAINT perennial_attempt_queue_priority_range CHECK (priority BETWEEN 1 AND 100),
    CONSTRAINT perennial_attempt_queue_permits_only_when_claimed_or_begun CHECK (
        state IN (2, 3, 5) OR (queue_stripe IS NULL AND cluster_stripe IS NULL)
    )
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
        autovacuum_vacuum_cost_delay = 0, autovacuum_vacuum_insert_scale_factor = 0,
        autovacuum_vacuum_insert_threshold = 10000);
-- The claim scan: one bounded scan per (route, priority) with due_at <= perennial_now. Waiting attempts only: by the
-- CHECKs, claimed_at IS NULL AND parked_at IS NULL holds exactly in state 1. the claim statement of a route also
-- states that the route's queue has no row in perennial_queue_pauses (one read of one page per statement; the snapshot
-- rule of ).
CREATE INDEX perennial_attempt_queue_claim ON perennial_attempt_queue
    (route_id, priority, due_at, task_run_id) WHERE claimed_at IS NULL AND parked_at IS NULL;
-- Claimed, begun and stop-requested attempts by lease end. The lease expiry pass reads it in key order from its
-- cursor and returns only claimed ones; the reaper reads it with the heap filter worker_id = $w and no upper bound on
-- the lease end. A begun attempt keeps the lease end that its begin met, so the begin and the stop request (3 -> 5)
-- change no column of this index.
CREATE INDEX perennial_attempt_queue_lease ON perennial_attempt_queue (lease_until, task_run_id)
    WHERE claimed_at IS NOT NULL;
-- The deadline pass: waiting, parked and limit-waiting attempts whose deadline passed. A claimed attempt reaches the
-- pass after the lease expiry pass returned it to waiting, or its begin ends it (DEADLINE_PASSED).
CREATE INDEX perennial_attempt_queue_deadline ON perennial_attempt_queue (deadline)
    WHERE deadline IS NOT NULL AND claimed_at IS NULL;
-- the arrival pass: attempts in state 7 whose due time passed, oldest first (a range with both ends); and a direct
-- arrival's probe of the due state-7 attempts of its own key, under its key lock. Only state 7 rows. The key index
-- states run_limit_id IS NOT NULL too (every state-7 entry has it): the arrival pass does not
-- name run_limit_id, so no plan of the pass can take the key index.
CREATE INDEX perennial_attempt_queue_arrival_due ON perennial_attempt_queue (arrives_at, task_run_id)
    WHERE arrives_at IS NOT NULL;
CREATE INDEX perennial_attempt_queue_arrival_by_key ON perennial_attempt_queue
    (run_limit_id, limit_key_digest, arrives_at, task_run_id) WHERE arrives_at IS NOT NULL AND run_limit_id IS NOT NULL;
-- The parked, limit-waiting and arriving attempts by route: the fleet metrics count them. A park writes one entry here.
-- The state is not in it: a begin changes the state of its entry, and it stays a HOT update only while no index of the
-- table names a column that it changes, also an index whose predicate leaves the entry out.
CREATE INDEX perennial_attempt_queue_parked ON perennial_attempt_queue (route_id)
    WHERE parked_at IS NOT NULL;
-- no index serves the list of the live runs of one task. The list reads the live attempts by a bounded scan.

-- One wake-up entry: the next wake-up of a live workflow run. States 1 waiting, 2 claimed, 6 waits for a limit place,
-- 7 arrives when due. A claimed wake-up that never began goes back when the claim lease of its worker ended; a begun one
-- stays while its worker lives. The claim moves the
-- entry out of the claim scan (claimed_at set), into the index of claimed wake-ups by worker. A claimed wake-up holds
-- queue permits (the suspend, the end, the re-arm and the yield give them back). Fillfactor 70.
CREATE TABLE perennial_wake_up_queue (
    workflow_run_id uuid NOT NULL,        -- the workflow run
    limit_key_digest uuid NULL,           -- the limit key of a limited workflow run; never changed
    due_at timestamptz NOT NULL,          -- claimable from this time; a claim does not change it
    arrives_at timestamptz NULL,          -- state 7 only: equal to due_at
    claimed_at timestamptz NULL,          -- state 2: the time of the latest claim
    parked_at timestamptz NULL,           -- states 6 and 7: when the entry left the claim index
    claim_generation bigint NULL,         -- state 2: the claim generation, taken in the UPDATE that writes the row
    limit_wait_seq bigint NULL,           -- state 6 only: the arrival number of the entry's waiter row
    deadline timestamptz NULL,            -- state 6 only: the next timer of the waiting workflow run
    route_id integer NOT NULL,            -- the placement: the declared or the ISOLATED wake-up route of the version
    worker_id integer NULL,               -- state 2
    run_limit_id integer NULL,            -- the run limit of a limited workflow run
    priority smallint NOT NULL,
    state smallint NOT NULL,              -- 1 waiting, 2 claimed, 6 waits for a limit place, 7 arrives when due
    retention_class_id smallint NOT NULL, -- the retention class of the workflow run
    queue_stripe smallint NULL,           -- the stripe of the queue permit (queue pool) this entry holds
    cluster_stripe smallint NULL,         -- the stripe of the queue permit (cluster pool) this entry holds
    CONSTRAINT perennial_wake_up_queue_pkey PRIMARY KEY (workflow_run_id),
    CONSTRAINT perennial_wake_up_queue_state_known CHECK (state IN (1, 2, 6, 7)),
    CONSTRAINT perennial_wake_up_queue_worker_by_state CHECK ((state = 2) = (worker_id IS NOT NULL)),
    CONSTRAINT perennial_wake_up_queue_generation_by_state CHECK ((state = 2) = (claim_generation IS NOT NULL)),
    -- the column of the claim index predicate
    CONSTRAINT perennial_wake_up_queue_claimed_at_by_state CHECK ((state = 2) = (claimed_at IS NOT NULL)),
    CONSTRAINT perennial_wake_up_queue_parked_by_state CHECK ((state IN (6, 7)) = (parked_at IS NOT NULL)),
    CONSTRAINT perennial_wake_up_queue_limit_wait_by_state CHECK ((state = 6) = (limit_wait_seq IS NOT NULL)),
    CONSTRAINT perennial_wake_up_queue_arrival_by_state CHECK (
        (state = 7) = (arrives_at IS NOT NULL) AND (arrives_at IS NULL OR arrives_at = due_at)
    ),
    CONSTRAINT perennial_wake_up_queue_limit_pair CHECK (
        (run_limit_id IS NULL) = (limit_key_digest IS NULL) AND (state NOT IN (6, 7) OR run_limit_id IS NOT NULL)
    ),
    CONSTRAINT perennial_wake_up_queue_deadline_by_state CHECK (deadline IS NULL OR state = 6),
    CONSTRAINT perennial_wake_up_queue_priority_range CHECK (priority BETWEEN 1 AND 100),
    CONSTRAINT perennial_wake_up_queue_permits_only_when_claimed CHECK (
        state = 2 OR (queue_stripe IS NULL AND cluster_stripe IS NULL)
    )
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
        autovacuum_vacuum_cost_delay = 0, autovacuum_vacuum_insert_scale_factor = 0,
        autovacuum_vacuum_insert_threshold = 10000);
-- The claim scan of wake-ups; a wake-up in state 6 or 7 (parked_at set) is out of it.
CREATE INDEX perennial_wake_up_queue_claim ON perennial_wake_up_queue
    (route_id, priority, due_at, workflow_run_id) WHERE claimed_at IS NULL AND parked_at IS NULL;
CREATE INDEX perennial_wake_up_queue_claimed_by_worker ON perennial_wake_up_queue (worker_id)
    WHERE worker_id IS NOT NULL;
-- the deadline pass of waiting workflow runs: a wake-up has a deadline only in state 6 (the CHECK), so the index
-- holds only waiters.
CREATE INDEX perennial_wake_up_queue_deadline ON perennial_wake_up_queue (deadline) WHERE deadline IS NOT NULL;
-- the arrival pass of delayed limited workflow runs and limited workflow runs of a caller's transaction (a rerun), as
-- for attempts.
CREATE INDEX perennial_wake_up_queue_arrival_due ON perennial_wake_up_queue (arrives_at, workflow_run_id)
    WHERE arrives_at IS NOT NULL;
CREATE INDEX perennial_wake_up_queue_arrival_by_key ON perennial_wake_up_queue
    (run_limit_id, limit_key_digest, arrives_at, workflow_run_id)
    WHERE arrives_at IS NOT NULL AND run_limit_id IS NOT NULL;

-- One inbox item: an input that waits for the next wake-up of its workflow run. Deleted by the wake-up that consumes
-- it, or by the end of the workflow run (signals not consumed at the end).
CREATE TABLE perennial_workflow_run_inbox (
    workflow_run_id uuid NOT NULL,
    seq bigint NOT NULL,                  -- from perennial_workflow_run_inbox_seq (CACHE 1)
    other_run_id uuid NULL,               -- kind 5: the run whose change a wait names; kind 6: the run that replied
                                          -- to a signal that this run sent
    signal_seq bigint NULL,               -- kind 2; kind 6: the seq of the replied signal in the replying run
    step_seq integer NULL,                -- kinds 1, 3
    kind smallint NOT NULL,               -- 1 step ended, 2 signal arrived, 3 child ended, 4 command; 5 another run
                                          -- changed, 6 a reply arrived
    outcome_kind smallint NULL,           -- kind 1: 1 succeeded, 2 failed, 3 cancelled; kind 3: 1 succeeded, 2 failed
    command smallint NULL,                -- kind 4: 1 pause, 2 resume, 3 cancel, 4 unblock, 5 fail (1 to 5: the
                                          -- follow-up of an operator command or, of a run's command that changed the
                                          -- state); 6 version move pending; 7 the parent's resume, 8 the parent's
                                          -- pause (a parent's cascade: the child's wake-up applies it, and keeps it
                                          -- as 2 or 1 until it passed it on to its own children; codes 10 and 9).
                                          -- no gap (the cleanup)
    fact_kind smallint NULL,              -- kind 5: the fact that changed: 1 end, 2 state, 3 one published value (the
                                          -- waiter's wake-up reads the target's fact once and records it)
    ending_task_policy smallint NULL,     -- commands 3 and 5 (cancel, fail: the operator gives the policy): 1 waiting
                                          -- or claimed only, 2 include running
    CONSTRAINT perennial_workflow_run_inbox_pkey PRIMARY KEY (workflow_run_id, seq),
    -- kind 5 names its fact; the commands 1 to 8 with no gap
    CONSTRAINT perennial_workflow_run_inbox_shape_by_kind CHECK (
        (kind = 1 AND step_seq IS NOT NULL AND outcome_kind IS NOT NULL AND outcome_kind IN (1, 2, 3)
            AND signal_seq IS NULL AND command IS NULL AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 2 AND signal_seq IS NOT NULL AND step_seq IS NULL AND outcome_kind IS NULL AND command IS NULL
            AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 3 AND step_seq IS NOT NULL AND outcome_kind IS NOT NULL AND outcome_kind IN (1, 2)
            AND signal_seq IS NULL AND command IS NULL AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 4 AND command IS NOT NULL AND command BETWEEN 1 AND 8 AND step_seq IS NULL
            AND outcome_kind IS NULL AND signal_seq IS NULL AND other_run_id IS NULL AND fact_kind IS NULL)
        OR (kind = 5 AND other_run_id IS NOT NULL AND fact_kind IS NOT NULL AND fact_kind IN (1, 2, 3)
            AND step_seq IS NULL AND outcome_kind IS NULL AND signal_seq IS NULL AND command IS NULL)
        OR (kind = 6 AND other_run_id IS NOT NULL AND signal_seq IS NOT NULL AND step_seq IS NULL
            AND outcome_kind IS NULL AND command IS NULL AND fact_kind IS NULL)
    ),
    CONSTRAINT perennial_workflow_run_inbox_policy_by_command CHECK (
        (command IS NOT NULL AND command IN (3, 5)) = (ending_task_policy IS NOT NULL)
        AND (ending_task_policy IS NULL OR ending_task_policy IN (1, 2))
    )
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
        autovacuum_vacuum_cost_delay = 0, autovacuum_vacuum_insert_scale_factor = 0,
        autovacuum_vacuum_insert_threshold = 10000);

-- One open wait of a workflow run: a graph sleep or signal wait, a durable sleep, or a durable wait for first, wait
-- for all or stop steps: a wake-up-maintained index of open waits. A durable run has at most one open wait (its body
-- is sequential). The wake-up inserts the row when the step starts and deletes it when the step ends, in the same
-- transaction as the step change. The step row keeps due_at as its fact; this row is the lookup.
CREATE TABLE perennial_workflow_run_open_waits (
    workflow_run_id uuid NOT NULL,
    due_at timestamptz NULL,              -- the sleep end, the wait deadline or the wait's until; NULL: a wait with
                                          -- no time
    step_seq integer NOT NULL,
    kind smallint NOT NULL,               -- the step kinds: 5 sleep, 6 signal wait (graph), 13 wait for first, 14
                                          -- wait for all, 15 stop steps
    CONSTRAINT perennial_workflow_run_open_waits_pkey PRIMARY KEY (workflow_run_id, step_seq),
    CONSTRAINT perennial_workflow_run_open_waits_kind_known CHECK (kind IN (5, 6, 13, 14, 15)),
    CONSTRAINT perennial_workflow_run_open_waits_due_by_kind CHECK (
        (kind <> 5 OR due_at IS NOT NULL) AND (kind <> 15 OR due_at IS NULL)
    )
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
-- The next timer of a workflow run, and its due waits: one probe.
CREATE INDEX perennial_workflow_run_open_waits_due ON perennial_workflow_run_open_waits (workflow_run_id, due_at)
    WHERE due_at IS NOT NULL;

-- One answered other-run member (ChangeOf) of the open durable wait for all of a workflow run: the member's answer,
-- stored when it arrives, so a change that a later change undoes is not lost. A row exists only while the wait is
-- open. The transaction that answers the member inserts it: the frontier that records the wait (the fact is past
-- the member's token at the registration), or the wake-up that consumes the member's change notice. The
-- transaction that ends the wait step writes the outcome from the rows and deletes them, with the open wait row;
-- the end of the run deletes the rows of an open wait. Phase 1 loads the answered members of the run's one open
-- wait by the primary key prefix, and never reads a member with a row again.
CREATE TABLE perennial_workflow_run_wait_answers (
    workflow_run_id uuid NOT NULL,
    answered_at timestamptz NOT NULL,
    step_seq integer NOT NULL,            -- the wait step (kind 14)
    member smallint NOT NULL,             -- the member's position in the wait call, 0 to WAIT_MEMBER_MAXIMUM - 1
    answer bytea NOT NULL,                -- the member's recorded answer (the target's fact or its refusal)
    CONSTRAINT perennial_workflow_run_wait_answers_pkey PRIMARY KEY (workflow_run_id, step_seq, member),
    CONSTRAINT perennial_workflow_run_wait_answers_member CHECK (member BETWEEN 0 AND 9999)
) WITH (fillfactor = 100);

-- one current quarantine of a workflow run (states 3, 5 and 6): the lookup of the run list QuarantinedWorkflowRuns,
-- as the open waits are the lookup of open timed steps. The run row keeps the facts (quarantine_reason,
-- quarantine_event_seq, quarantined_at); this row copies the keys. The transaction that quarantines a run inserts
-- it; the transaction that lifts the quarantine (unblock to active, paused or ending; the move to ending) deletes it
-- by its primary key, under the run row lock and lock X(R); resume from 6 to 3 keeps the quarantine and the row. Not
-- partitioned and with no nullable column, so a page is one ordered scan of one index whatever the statistics (5
-- buffers per page; the partial index of on the partitioned workflow runs sorted every matching run).
CREATE TABLE perennial_workflow_run_quarantines (
    workflow_run_id uuid NOT NULL,
    quarantined_at timestamptz NOT NULL,  -- the run-locked time of the quarantine: the order of the quarantine
                                          -- list, which a list call compares with its time bound
    quarantine_event_seq bigint NOT NULL, -- the quarantine id that the per-run unblock names
    workflow_version_id integer NOT NULL,
    quarantine_reason smallint NOT NULL,
    retention_class_id smallint NOT NULL,
    CONSTRAINT perennial_workflow_run_quarantines_pkey PRIMARY KEY (quarantine_reason, workflow_version_id,
        quarantined_at, workflow_run_id),
    -- the reasons of perennial_workflow_runs.quarantine_reason
    CONSTRAINT perennial_workflow_run_quarantines_reason_known CHECK (quarantine_reason BETWEEN 1 AND 25)
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

-- One graph step whose join rule is met and that has not started: its workflow run is paused or quarantined, or the
-- wake-up reached its start bound. Inserted in the transaction that finds the rule met; deleted by the start, the
-- skip or the cancel of the step. graph runs only.
CREATE TABLE perennial_workflow_run_ready_steps (
    workflow_run_id uuid NOT NULL,
    step_seq integer NOT NULL,
    CONSTRAINT perennial_workflow_run_ready_steps_pkey PRIMARY KEY (workflow_run_id, step_seq)
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

-- one paused queue. The operator command pause (kind 17) inserts it (ON CONFLICT DO NOTHING: already paused); resume
-- (kind 18) deletes it. Every claim statement of a route of the queue (attempts and wake-ups) states NOT EXISTS of
-- this row: a claim statement that starts after the pause commit claims nothing from the queue; one that started
-- before can still claim (its snapshot). No lock: the claim never waits. Waiting entries keep their order and due
-- times; deadlines keep counting; limit places stay held.
CREATE TABLE perennial_queue_pauses (
    command_id uuid NOT NULL,             -- the operator command row of the pause (kind 17)
    paused_at timestamptz NOT NULL,
    queue_id smallint NOT NULL,
    CONSTRAINT perennial_queue_pauses_pkey PRIMARY KEY (queue_id)
) WITH (fillfactor = 100);

-- K counter stripes per queue permit pool. A capped queue has one pool; the cluster cap is one more pool.
CREATE TABLE perennial_queue_permit_stripes (
    pool_id smallint NOT NULL,
    stripe smallint NOT NULL,
    capacity integer NOT NULL,
    free integer NOT NULL,
    CONSTRAINT perennial_queue_permit_stripes_pkey PRIMARY KEY (pool_id, stripe),
    -- A second return of one permit breaks this CHECK: a defect fails loud instead of raising the cap.
    CONSTRAINT perennial_queue_permit_stripes_free_range CHECK (free BETWEEN 0 AND capacity)
) WITH (fillfactor = 50);

-- the in-flight rows of the run limits. Every transaction that changes the rows of one limit key holds that key's
-- limit key lock first (advisory, 1213354828, after its other advisory locks and before any in-flight row). The key
-- lock owns the key row, its places, its waiters and the entries of its waiters, so their row order inside the lock
-- is free. One key of a limit that has a holder or a waiter, or, with a reuse delay, a place that is not free yet.
CREATE TABLE perennial_run_limit_keys (
    key_digest uuid NOT NULL,             -- the digest of the scope value; one fixed value for the whole limit
    idle_from timestamptz NULL,           -- exactly when no holder and no waiter: the last reuse time of its places
    run_limit_id integer NOT NULL,
    places integer NOT NULL,              -- the place rows of the key
    holders integer NOT NULL,             -- the places that have a holder
    waiters integer NOT NULL,             -- the limited runs in the wait line
    CONSTRAINT perennial_run_limit_keys_pkey PRIMARY KEY (run_limit_id, key_digest),
    CONSTRAINT perennial_run_limit_keys_counts CHECK (
        places BETWEEN 1 AND 10000 AND holders BETWEEN 0 AND places AND waiters >= 0
        AND (waiters = 0 OR holders = places)
        AND (idle_from IS NOT NULL) = (holders = 0 AND waiters = 0)
    )
) WITH (fillfactor = 70);
-- The bounded sweep of idle keys (a reuse delay that passed), oldest first.
CREATE INDEX perennial_run_limit_keys_idle ON perennial_run_limit_keys (idle_from) WHERE idle_from IS NOT NULL;

-- One place of a limit key: held by one member from its take to its end, or free from reuse_from.
CREATE TABLE perennial_run_limit_places (
    key_digest uuid NOT NULL,
    holder_id uuid NULL,                  -- the task run or workflow run that holds the place
    taken_from timestamptz NULL,          -- with a holder: the time from which the holder may run
    reuse_from timestamptz NULL,          -- with no holder: the time from which the place may be taken again
    run_limit_id integer NOT NULL,
    place integer NOT NULL,
    holder_kind smallint NULL,            -- 1 task run, 2 workflow run
    CONSTRAINT perennial_run_limit_places_pkey PRIMARY KEY (run_limit_id, key_digest, place),
    CONSTRAINT perennial_run_limit_places_place_range CHECK (place BETWEEN 1 AND 10000),
    CONSTRAINT perennial_run_limit_places_holder_shape CHECK (
        (holder_id IS NULL) = (holder_kind IS NULL)
        AND (holder_id IS NULL) = (taken_from IS NULL)
        AND (holder_id IS NULL) = (reuse_from IS NOT NULL)
        AND (holder_kind IS NULL OR holder_kind IN (1, 2))
    )
) WITH (fillfactor = 70);
-- One member holds at most one place; a place is found by its holder at the member's end.
CREATE UNIQUE INDEX perennial_run_limit_places_holder ON perennial_run_limit_places (holder_id)
    WHERE holder_id IS NOT NULL;
CREATE INDEX perennial_run_limit_places_free ON perennial_run_limit_places (run_limit_id, key_digest, reuse_from)
    WHERE holder_id IS NULL;

-- One member in the wait line of a limit key, in arrival order. Its entry (in the attempt queue or the wake-up queue,
-- by subject_kind) is in state 6. only a run of a WAIT limit has a waiter row; a REFUSE limit refuses at a full key.
CREATE TABLE perennial_run_limit_waiters (
    subject_id uuid NOT NULL,             -- the task run or workflow run that waits
    key_digest uuid NOT NULL,
    arrival_seq bigint NOT NULL,          -- perennial_run_limit_arrival_seq, taken under the limit key lock
    run_limit_id integer NOT NULL,
    subject_kind smallint NOT NULL,       -- 1 task run, 2 workflow run
    retention_class_id smallint NOT NULL,
    CONSTRAINT perennial_run_limit_waiters_pkey PRIMARY KEY (run_limit_id, key_digest, arrival_seq),
    CONSTRAINT perennial_run_limit_waiters_subject_key UNIQUE (subject_id),
    CONSTRAINT perennial_run_limit_waiters_kind_known CHECK (subject_kind IN (1, 2))
) WITH (fillfactor = 100);

-- the grow pass of one limit whose max_open a command raised. The command (kind 19) updates
-- perennial_run_limits.max_open and writes this row; the pass walks the keys of the limit that have waiters, in key
-- order, GROW_BATCH keys per transaction, each under its key lock (the oldest waiters take the new places), and moves
-- grown_below; when no key is left, it deletes the row. Arrivals and place moves grow their own key too, so the row
-- only bounds the time until every key grew.
CREATE TABLE perennial_run_limit_growths (
    run_limit_id integer NOT NULL,
    command_id uuid NOT NULL,             -- the operator command row of the change (kind 19)
    grown_below uuid NULL,                -- the pass has grown every key below this digest; NULL: no key yet
    CONSTRAINT perennial_run_limit_growths_pkey PRIMARY KEY (run_limit_id)
) WITH (fillfactor = 90);

-- one durable function run that waits for a change of another run, a ChangeOf member of a wait for first or a wait
-- for all: its end (fact 1; a task run or a workflow run), its state (fact 2; a workflow run) or one published value
-- (fact 3; a workflow run or a task run). A reply wait (ChangeOf.reply) registers fact 1 on the receiving run, so
-- the receiver's end wakes it when no reply came (the end writes no inbox item per unreplied signal). The frontier that
-- records the wait inserts it (ON CONFLICT updates waiter_step_seq and the token) under the lock of the target:
-- S(target) for a workflow run, in the frontier's ascending order of workflow run locks; the target's attempt entry
-- FOR SHARE for a task run of invocation 1. A task run of invocation 2 or 3 (an inline or a database step) is the
-- member's recorded refusal WAIT_TARGET_RUNS_INSIDE_WAKE_UP, by its invocation, ended or not. The change-waiter
-- pass deletes a row when it writes the waiter's inbox item (kind 5); the waiter's end and the frontier that records
-- the answer of the wait delete the waiter's own rows (the index waiter). Only a durable function run registers a
-- row: a caller's wait (app.wait_change, app.wait_published) writes none; it listens for the notice run_change.
CREATE TABLE perennial_run_change_waiters (
    target_id uuid NOT NULL,              -- the task run or workflow run whose change a durable function run waits
                                          -- for
    waiter_run_id uuid NOT NULL,          -- the waiting durable function run
    waiter_step_seq integer NOT NULL,     -- the wait step (kind 13 or 14) that registered the row last
    value_name_id integer NOT NULL,       -- fact 3: the published value name (perennial_value_names); 0 for facts 1 and
                                          -- 2 (a key column holds no NULL)
    seen_state_change_seq integer NULL,   -- fact 2: the token: the state_change_seq of the run that the waiter saw
    seen_publish_count integer NULL,      -- fact 3: the token: the publish_count of the value that the waiter saw
                                          -- (a workflow run or a task run); 0: no publish seen
    waiter_retention_class_id smallint NOT NULL,
    target_kind smallint NOT NULL,        -- 1 task run, 2 workflow run
    fact_kind smallint NOT NULL,          -- 1 end, 2 state, 3 one published value
    CONSTRAINT perennial_run_change_waiters_pkey PRIMARY KEY (target_id, fact_kind, value_name_id, waiter_run_id),
    CONSTRAINT perennial_run_change_waiters_kind CHECK (target_kind IN (1, 2)),
    CONSTRAINT perennial_run_change_waiters_step CHECK (waiter_step_seq >= 1),
    -- a state token is a state change count; a published-value token is a publish count; a task run takes the end
    -- and its published values
    CONSTRAINT perennial_run_change_waiters_fact_shape CHECK (
        (fact_kind = 1 AND value_name_id = 0 AND seen_state_change_seq IS NULL AND seen_publish_count IS NULL)
        OR (fact_kind = 2 AND target_kind = 2 AND value_name_id = 0 AND seen_state_change_seq IS NOT NULL
            AND seen_state_change_seq >= 1 AND seen_publish_count IS NULL)
        OR (fact_kind = 3 AND value_name_id > 0 AND seen_state_change_seq IS NULL
            AND seen_publish_count IS NOT NULL AND seen_publish_count >= 0)
    )
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
CREATE INDEX perennial_run_change_waiters_waiter ON perennial_run_change_waiters (waiter_run_id);
-- one fact of a target that changed and still owes its waiters an inbox item. The transaction that writes the change
-- inserts it, in a statement after its write (a new snapshot), when a waiter row of that fact exists, with ON
-- CONFLICT DO NOTHING (a second change before the pass adds no row): workflow run end (under under X(target), for
-- every fact that has a waiter; the end function of a task run, which holds its entry FOR UPDATE), a state change of
-- a workflow run (under X(target)), a write of a published value (its transaction holds X of its own run,: a task
-- run's publish holds its attempt entry FOR NO KEY UPDATE). The transaction then owes the notice 'change' on the
-- channel perennial_waiting_runs, which wakes the pass. The change-waiter pass takes the oldest notices that no other
-- pass holds (CHANGE_NOTICE_BATCH per transaction, FOR UPDATE SKIP LOCKED), deletes at most CHANGE_WAITER_BATCH of
-- their waiter rows with one inbox item each, and deletes, last, each notice whose fact has no waiter row left. A
-- writer that finds the notice still live adds none, and the delete statement does not see a waiter that committed
-- after its snapshot; so a statement after the delete (a new snapshot) inserts the notice again for a fact that has a
-- waiter row. A writer that comes after the delete waits for the pass (ON CONFLICT) and inserts its own notice.
CREATE TABLE perennial_run_change_notices (
    target_id uuid NOT NULL,
    noticed_at timestamptz NOT NULL,      -- the first change that the notice owes (a later change adds no row)
    value_name_id integer NOT NULL,       -- fact 3: the published value name; 0 for facts 1 and 2
    target_kind smallint NOT NULL,        -- 1 task run, 2 workflow run
    fact_kind smallint NOT NULL,          -- 1 end, 2 state, 3 one published value
    CONSTRAINT perennial_run_change_notices_pkey PRIMARY KEY (target_id, fact_kind, value_name_id),
    CONSTRAINT perennial_run_change_notices_kind CHECK (target_kind IN (1, 2)),
    -- the fact shape of the waiter rows that the notice owes; fact 3 of a task run too
    CONSTRAINT perennial_run_change_notices_fact CHECK (
        (fact_kind = 1 AND value_name_id = 0)
        OR (fact_kind = 2 AND target_kind = 2 AND value_name_id = 0)
        OR (fact_kind = 3 AND value_name_id > 0)
    )
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
CREATE INDEX perennial_run_change_notices_oldest ON perennial_run_change_notices (noticed_at, target_id);

-- One idempotency key: of a task run send or of a workflow run start. one window after the end, keep (each call gives
-- its own, and zero is allowed): inside it the same request is answered with the ended run and another request is
-- refused KEY_CONFLICT; after it a keyed call makes a new run and moves the key to it.
CREATE TABLE perennial_idempotency_keys (
    key_digest uuid NOT NULL,             -- 128-bit digest of (subject kind, scope name, key text)
    subject_id uuid NOT NULL,             -- the newest task run or workflow run of the key (a key moves to a new run
                                          -- after the end of its run and its keep window)
    request_digest uuid NOT NULL,         -- tells the same request from another request:
                                          -- the target, the plain input and the options that the caller gave
    expires_at timestamptz NULL,          -- set when the subject ends: end + keep, or 'infinity' when keep IS NULL
    keep interval NULL,                   -- post-end window (>= 0), or NULL for indefinite retention (Once.forever)
    subject_kind smallint NOT NULL,       -- 1 task run, 2 workflow run
    state smallint NOT NULL,              -- 1 open, 2 ended
    end_kind smallint NULL,               -- state 2: the end of the key's run: 1 completed, 2 failed, 3 cancelled, 4
                                          -- expired; a replay and find-run-by-key answer from the key row alone, also
                                          -- after the run's record was dropped by its retention
    CONSTRAINT perennial_idempotency_keys_pkey PRIMARY KEY (key_digest),
    CONSTRAINT perennial_idempotency_keys_subject_kind_known CHECK (subject_kind IN (1, 2)),
    CONSTRAINT perennial_idempotency_keys_state_known CHECK (state IN (1, 2)),
    -- non-negative finite keep window, or NULL for indefinite retention
    CONSTRAINT perennial_idempotency_keys_keep_range CHECK (keep IS NULL OR keep >= interval '0'),
    -- the end kind exactly for an ended key
    CONSTRAINT perennial_idempotency_keys_end_by_state CHECK (
        (state = 2) = (end_kind IS NOT NULL) AND (end_kind IS NULL OR end_kind BETWEEN 1 AND 4)
    ),
    CONSTRAINT perennial_idempotency_keys_expiry_by_state CHECK ((state = 2) = (expires_at IS NOT NULL))
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 10000);
-- The sweep deletes ended keys whose window passed longer ago than request_record_days (a repeat of a keyed batch
-- reads the row of a key that its first call met), oldest first, in bounded batches.
CREATE INDEX perennial_idempotency_keys_expiry ON perennial_idempotency_keys (expires_at) WHERE expires_at IS NOT NULL;

------------------------------------------------------------------------------------------------------------------------
-- Facts of task runs (written once; partitioned; dropped by partition)
------------------------------------------------------------------------------------------------------------------------

-- One sent task run. Written once at send (plain), at step start (workflow), at hook start, at fire, at rerun. its
-- insert writes the feed event "task run sent" (kind 1) in the same statement. a task run that a fire made is the one
-- record of that fire: its origin facts name the schedule, who fired it and the fire times skipped before it; the
-- fire time is the time part of its fixed fire id.
CREATE TABLE perennial_task_runs (
    id uuid NOT NULL,
    workflow_run_id uuid NULL,            -- origins 4, 5, 6: the owning workflow run
    sent_by_workflow_run_id uuid NULL,    -- origin 7: the durable function run that sent it; origin 8: the task run
                                          -- whose attempt sent it (lineage, not ownership: its own family and class;
                                          -- a run's end never stops it)
    limit_key_digest uuid NULL,           -- a limited task run: its limit key
    request_digest uuid NULL,             -- origins 1, 2, 3, 8: the request fingerprint
    key_digest uuid NULL,                 -- a keyed send or rerun: its idempotency key
    rerun_of_task_run_id uuid NULL,       -- origin 3: the source of a rerun (the lineage)
    rerun_root_task_run_id uuid NULL,     -- origin 3: the first task run of its operation chain; the operation key is
                                          -- made from coalesce(rerun_root_task_run_id, id). A rerun always takes the
                                          -- source's chain root
    fire_command_id uuid NULL,            -- origin 2, fired_by 2: the fire_slot command row (kind 16)
    trace_id uuid NULL,                   -- the 16-byte trace id of the producer span
    sent_at timestamptz NOT NULL,         -- the send call time, compared by an exact-id resend
    due_at timestamptz NOT NULL,          -- when the first attempt became claimable (a delayed send: later than
                                          -- sent_at); the queue wait of attempt 1 starts here
    deadline timestamptz NULL,            -- good_until
    task_name_id integer NOT NULL,
    route_id integer NULL,                -- invocation 1 only
    options_id integer NOT NULL,
    step_seq integer NULL,                -- origin 4: the owning step; origin 5: the step whose end started this hook
    sent_by_step_seq integer NULL,        -- origin 7: the step that recorded the send (kind 18)
    run_limit_id integer NULL,            -- a limited task run: its run limit
    schedule_name_id integer NULL,        -- origin 2: the schedule of the fire (perennial_schedule_names)
    skipped_before integer NULL,          -- origin 2: the fire times that the schedule skipped since its previous
                                          -- fire (the catch-up bound, a pause, a fire time before the last resume)
    rerun_epoch integer NULL,             -- origin 3: the value of perennial_rerun_epoch taken by the insert of the rerun; the
                                          -- fencing token of an attempt is (rerun_epoch << 16) | attempt, and
                                          -- NULL (no rerun) gives the attempt number
    priority smallint NOT NULL,
    max_attempts smallint NOT NULL,
    retention_class_id smallint NOT NULL,
    origin smallint NOT NULL,             -- 1 send, 2 schedule fire, 3 rerun, 4 workflow step, 5 step hook, 6 run
                                          -- hook, 7 sent by a durable function, 8 sent by a task run
    hook_index smallint NULL,             -- origins 5 and 6: which hook of its subject (1 to
                                          -- HOOKS_PER_SUBJECT_MAXIMUM)
    fired_by smallint NULL,               -- origin 2: 1 the scheduler, 2 a fire_slot command
    deadline_scope smallint NULL,         -- with deadline: 1 before the first attempt (the begin of attempt 1 clears
                                          -- the entry's deadline), 2 before every attempt
    answer_due_at timestamptz NULL,       -- the first `Sent` answer of the send that made the run: its due_at
    answer_limit_kind smallint NULL,      -- the first `Sent` answer of the send that made the run: 1 unlimited,
                                          -- 2 holds place, 3 waiting for place, 4 arrives when due
    answer_limit_wait_seq bigint NULL,    -- answer_limit_kind 3: the wait place sequence of the first answer
    answer_limit_arrives_at timestamptz NULL, -- answer_limit_kind 4: the arrival time of the first answer
    invocation smallint NOT NULL,         -- how the body is invoked: 1 queued (its own queue entry and seat), 2
                                          -- inline (on the wake-up's seat), 3 database step (inside a wake-up
                                          -- transaction); called this column placement
    input bytea NOT NULL,                 -- origins 5 and 6: the reference of the hook input (subject kind, owner
                                          -- run, class, step number), core-encoded; the attempt's begin reads the
                                          -- referenced rows by primary key
    trace_carrier text NULL,              -- the carrier of the producer propagator, canonical JSON text
    key_text bytea NULL,                  -- the idempotency key text, set exactly with key_digest: 1 to 255
                                          -- bytes of plain text from the caller; the stored bytes of the
                                          -- value codec (role key text), 1 to 1,024 bytes, so bytea
    CONSTRAINT perennial_task_runs_pkey PRIMARY KEY (id, retention_class_id),
    CONSTRAINT perennial_task_runs_origin_known CHECK (origin BETWEEN 1 AND 8),
    CONSTRAINT perennial_task_runs_invocation_known CHECK (invocation IN (1, 2, 3)),
    CONSTRAINT perennial_task_runs_route_by_invocation CHECK ((invocation = 1) = (route_id IS NOT NULL)),
    -- a step task run and a step hook name a step; a run hook names none
    CONSTRAINT perennial_task_runs_step_by_origin CHECK ((step_seq IS NOT NULL) = (origin IN (4, 5))),
    CONSTRAINT perennial_task_runs_hook_index_by_origin CHECK (
        (hook_index IS NOT NULL) = (origin IN (5, 6)) AND (hook_index IS NULL OR hook_index BETWEEN 1 AND 8)
    ),
    CONSTRAINT perennial_task_runs_schedule_by_origin CHECK ((schedule_name_id IS NOT NULL) = (origin = 2)),
    -- the facts of the fire that made the run (the fire records are removed)
    CONSTRAINT perennial_task_runs_fire_by_origin CHECK (
        (origin = 2) = (fired_by IS NOT NULL) AND (origin = 2) = (skipped_before IS NOT NULL)
        AND (fired_by IS NULL OR fired_by IN (1, 2))
        AND (fired_by IS NOT NULL AND fired_by = 2) = (fire_command_id IS NOT NULL)
        AND (skipped_before IS NULL OR skipped_before >= 0)
    ),
    CONSTRAINT perennial_task_runs_owner_by_origin CHECK ((origin IN (4, 5, 6)) = (workflow_run_id IS NOT NULL)),
    CONSTRAINT perennial_task_runs_invocation_by_origin CHECK (invocation = 1 OR origin = 4),
    CONSTRAINT perennial_task_runs_request_by_origin CHECK ((origin IN (1, 2, 3, 8)) = (request_digest IS NOT NULL)),
    CONSTRAINT perennial_task_runs_key_by_origin CHECK (key_digest IS NULL OR origin IN (1, 3, 7, 8)),
    -- a task run sent by a durable function names its sender run and step; one sent by a task run names its sender
    -- run; a rerun by a database step names its sender run and step
    CONSTRAINT perennial_task_runs_sent_by_shape CHECK (
        (origin = 7 AND sent_by_workflow_run_id IS NOT NULL AND sent_by_step_seq IS NOT NULL)
        OR (origin = 8 AND sent_by_workflow_run_id IS NOT NULL AND sent_by_step_seq IS NULL)
        OR (origin = 3 AND (sent_by_workflow_run_id IS NULL) = (sent_by_step_seq IS NULL))
        OR (origin IN (1, 2, 4, 5, 6) AND sent_by_workflow_run_id IS NULL AND sent_by_step_seq IS NULL)
    ),
    -- the limit facts of a member: both or neither
    CONSTRAINT perennial_task_runs_limit_pair CHECK ((run_limit_id IS NULL) = (limit_key_digest IS NULL)),
    -- the first answer's limit disposition, when the run was made by a send
    CONSTRAINT perennial_task_runs_answer_limit_shape CHECK (
        answer_limit_kind IS NULL
        OR (answer_limit_kind IN (1, 2, 3, 4)
            AND (answer_limit_kind = 1) = (run_limit_id IS NULL)
            AND (answer_limit_kind = 3) = (answer_limit_wait_seq IS NOT NULL)
            AND (answer_limit_kind = 4) = (answer_limit_arrives_at IS NOT NULL))
    ),
    CONSTRAINT perennial_task_runs_rerun_pair CHECK (
        (origin = 3) = (rerun_of_task_run_id IS NOT NULL)
        AND (rerun_of_task_run_id IS NULL) = (rerun_root_task_run_id IS NULL)
        AND (origin = 3) = (rerun_epoch IS NOT NULL)
        AND (rerun_epoch IS NULL OR rerun_epoch >= 1)
    ),
    CONSTRAINT perennial_task_runs_trace_pair CHECK ((trace_carrier IS NULL) = (trace_id IS NULL)),
    -- TRACE_CARRIER_MAXIMUM; a larger carrier is not stored, and the run has no trace of its sender
    CONSTRAINT perennial_task_runs_trace_carrier_length CHECK (octet_length(trace_carrier) <= 4096),
    CONSTRAINT perennial_task_runs_priority_range CHECK (priority BETWEEN 1 AND 100),
    CONSTRAINT perennial_task_runs_max_attempts_range CHECK (max_attempts BETWEEN 1 AND 32767),
    CONSTRAINT perennial_task_runs_deadline_after_due CHECK (deadline IS NULL OR deadline > due_at),
    -- the scope exactly with the deadline
    CONSTRAINT perennial_task_runs_deadline_scope CHECK (
        (deadline IS NULL) = (deadline_scope IS NULL) AND (deadline_scope IS NULL OR deadline_scope IN (1, 2))
    ),
    -- the stored bytes of the key text, after the value codec
    CONSTRAINT perennial_task_runs_key_text_pair CHECK (
        (key_text IS NULL) = (key_digest IS NULL) AND (key_text IS NULL OR octet_length(key_text) BETWEEN 1 AND 1024)
    ),
    CONSTRAINT perennial_task_runs_input_length CHECK (octet_length(input) <= 267386880)
) PARTITION BY LIST (retention_class_id);
-- the list of the fires of one schedule by fire time. A fire id is a uuid of its fire
-- time, so a fire time window is an id window: one index range per leaf of the window. Only scheduled runs have
-- entries.
CREATE INDEX perennial_task_runs_fires ON perennial_task_runs (schedule_name_id, id) WHERE origin = 2;
-- the reruns of a task run (follow-links-between-records); only reruns have entries. A rerun's id is later than its
-- source's, so the read names only the leaves whose range starts at or after the source's id.
CREATE INDEX perennial_task_runs_reruns ON perennial_task_runs (rerun_of_task_run_id)
    WHERE rerun_of_task_run_id IS NOT NULL;

-- One task run end: written once by the one end function, for every end path. When an attempt ended the task run,
-- this row is also that attempt's record (claimed_at, claims, began_at, worker, generation). For an inline step
-- (invocation 2) and a database step (invocation 3) these are the facts of the wake-up that ran the attempt: its
-- worker, the claim generation and the claim time of its wake-up entry, the begin of the attempt, claims 1. The row
-- is the "ended" event. Times: every writer writes ended_at = greatest(the time of the write, began_at), and the begin
-- wrote began_at = greatest(the time of the begin, claimed_at), so a backward step of the database clock cannot break
-- the time CHECKs. The time is perennial_now, and for a workflow step the run-locked time.
CREATE TABLE perennial_task_run_ends (
    task_run_id uuid NOT NULL,
    xact_id bigint NOT NULL,              -- pg_current_xact_id of the writing transaction: the end order of the
                                          -- list of the runs that ended without completing
    ended_at timestamptz NOT NULL,
    claimed_at timestamptz NULL,          -- the latest claim of the final attempt
    began_at timestamptz NULL,            -- the final attempt began; NULL exactly when no attempt ended it
    claim_generation bigint NULL,         -- the fence of the final attempt
    worker_id integer NULL,               -- the worker of the final attempt
    error_code_id integer NULL,           -- set exactly when the outcome is not completed
    exit_value integer NULL,              -- exit_kind 1: the signal number; 2, 3: the exit code (any value)
    task_name_id integer NOT NULL,        -- the task of the task run (from its entry or its step)
    final_attempt smallint NULL,          -- the attempt that ended the task run; NULL when another path ended it
    claims smallint NULL,                 -- the claims of the final attempt (more than 1: a lease expired or a
                                          -- release)
    ended_how smallint NULL,              -- how the final attempt ended on its seat: the seat end code list of the
                                          -- wake-up record, attempt codes 7-14, 16, 19-25, 27, 31, 32 (22: an inline
                                          -- step stopped by its wake-up's time limit; 23: the stored input does not
                                          -- decode; 24, 25: the split of code 7; 27: the end of an inline step was
                                          -- not written, because a database call of its wake-up failed; 32: alone in
                                          -- a fresh child process that passed its memory limit, blamed as 8)
    exit_kind smallint NULL,              -- how the child process ended, by the list of
                                          -- perennial_child_process_incidents.exit_kind: 1 an OS signal, 2 the core
                                          -- stopped (exit 80), 3 another exit code, 4 a protocol violation; and 5 not
                                          -- seen (the worker killed it and saw no exit in CHILD_KILL_WAIT)
    outcome smallint NOT NULL,            -- 1 completed, 2 failed, 3 cancelled, 4 expired
    ended_by smallint NOT NULL,           -- 1 worker, 2 recovery (the reaper; the next wake-up for a lost inline
                                          -- attempt), 3 task run cancel, 4 workflow run ending, 5 deadline expiry, 6
                                          -- stopped by its workflow's code, 7 task run cancel by a run, 8 refused by
                                          -- its run limit at its arrival, 9 its stored record could not be read:
                                          -- its last claim ended it before a begin. An attempt that a stop request
                                          -- reached (queue entry state 5) ends with the stopper's code (3, 4, 6, 7),
                                          -- outcome cancelled, whoever writes the end; its seat end code tells how
                                          -- its body ended
    retention_class_id smallint NOT NULL,
    origin smallint NOT NULL,             -- the task run origin (1 send, 2 schedule fire, 3 rerun, 4 workflow step, 5
                                          -- step hook, 6 run hook, 7 sent by a durable function)
    error_message text NULL,              -- an end with an error: its message, when it has one
    result bytea NULL,                    -- a completed end: its result. A step (origin 4) always has one here: a result
                                          -- of no value is the stored null
    error_data bytea NULL,                -- a failed end: the encoded facts of the task error
                                          -- other than its message (the declared data value, retry_after, the
                                          -- expected and the actual type of RETURN_TYPE_MISMATCH). Data over the stored
                                          -- value limit ends the attempt with RESULT_TOO_LARGE; written by the end batch only; NULL on every other end path. Not
                                          -- a feed column
    CONSTRAINT perennial_task_run_ends_pkey PRIMARY KEY (task_run_id, retention_class_id),
    CONSTRAINT perennial_task_run_ends_outcome_known CHECK (outcome IN (1, 2, 3, 4)),
    CONSTRAINT perennial_task_run_ends_ended_by_known CHECK (ended_by BETWEEN 1 AND 10),
    -- a refusal at the arrival names no attempt (the run never began)
    CONSTRAINT perennial_task_run_ends_refused_never_began CHECK (ended_by <> 8 OR final_attempt IS NULL),
    -- a run whose stored record could not be read (9), or whose begin the database refused for a value of its row
    -- (10), ends failed and names no attempt (its last claim never began)
    CONSTRAINT perennial_task_run_ends_unbegun_never_began CHECK (
        ended_by NOT IN (9, 10) OR (outcome = 2 AND final_attempt IS NULL)
    ),
    CONSTRAINT perennial_task_run_ends_origin_known CHECK (origin BETWEEN 1 AND 8),
    CONSTRAINT perennial_task_run_ends_attempt_group CHECK (
        (final_attempt IS NULL) = (began_at IS NULL)
        AND (final_attempt IS NULL) = (claim_generation IS NULL)
        AND (final_attempt IS NULL) = (worker_id IS NULL)
        AND (final_attempt IS NULL) = (claimed_at IS NULL)
        AND (final_attempt IS NULL) = (claims IS NULL)
        AND (final_attempt IS NULL) = (ended_how IS NULL)
    ),
    CONSTRAINT perennial_task_run_ends_ended_how_known CHECK (
        ended_how IN (7, 8, 9, 10, 11, 12, 13, 14, 16, 19, 20, 21, 22, 23, 24, 25, 27, 31, 32)
    ),
    CONSTRAINT perennial_task_run_ends_attempt_range CHECK (final_attempt BETWEEN 1 AND 32767 AND claims >= 1),
    CONSTRAINT perennial_task_run_ends_began_before_end CHECK (began_at <= ended_at AND claimed_at <= began_at),
    CONSTRAINT perennial_task_run_ends_code_by_outcome CHECK ((outcome = 1) = (error_code_id IS NULL)),
    CONSTRAINT perennial_task_run_ends_result_by_outcome CHECK (result IS NULL OR outcome = 1),
    CONSTRAINT perennial_task_run_ends_message_by_outcome CHECK (error_message IS NULL OR outcome <> 1),
    CONSTRAINT perennial_task_run_ends_worker_end_names_attempt CHECK (ended_by NOT IN (1, 2) OR final_attempt IS NOT NULL),
    CONSTRAINT perennial_task_run_ends_expiry_never_began CHECK ((ended_by = 5) = (outcome = 4) AND (outcome <> 4 OR final_attempt IS NULL)),
    CONSTRAINT perennial_task_run_ends_message_length CHECK (octet_length(error_message) <= 65536),
    -- error data only on a failed end; error data wraps the declared data value (STORED_VALUE_MAXIMUM +
    -- STORED_VALUE_WRAPPER_MARGIN); the result is one stored value
    CONSTRAINT perennial_task_run_ends_error_data_by_outcome CHECK (error_data IS NULL OR outcome = 2),
    CONSTRAINT perennial_task_run_ends_error_data_length CHECK (octet_length(error_data) <= 268435456),
    CONSTRAINT perennial_task_run_ends_result_length CHECK (octet_length(result) <= 267386880),
    -- a stopper's end is cancelled, and seat end code 20 (stopped at the stop request) occurs only on a stopper's
    -- end; the cancel by a run (7) is a stopper; a refusal at the arrival (8) ends cancelled too, with no attempt
    CONSTRAINT perennial_task_run_ends_stop_ends_cancelled CHECK (
        (ended_by NOT IN (3, 4, 6, 7, 8) OR outcome = 3)
        AND (ended_how IS NULL OR ended_how <> 20 OR ended_by IN (3, 4, 6, 7))
    ),
    -- how the child process of the seat occupant ended, exactly for the seat ends that follow a child process exit (a
    -- kill whose exit the worker did not see: exit_kind 5); admitted on 9 and 17 (an occupant past its own time limit or
    -- timeout when its child was killed) and on 20 (an isolated seat killed after its cancel grace)
    CONSTRAINT perennial_task_run_ends_exit_by_seat_end CHECK (
        (exit_kind IS NULL OR (exit_kind BETWEEN 1 AND 5 AND (exit_kind IN (1, 2, 3)) = (exit_value IS NOT NULL)))
        AND (exit_kind IS NOT NULL OR exit_value IS NULL)
        AND (ended_how IS NULL OR ended_how NOT IN (7, 8, 11, 12, 13, 14, 16, 21, 24, 25, 32) OR exit_kind IS NOT NULL)
        AND (exit_kind IS NULL OR (ended_how IS NOT NULL AND ended_how IN (7, 8, 9, 11, 12, 13, 14, 16, 17, 20, 21, 24, 25, 32)))
    )
) PARTITION BY LIST (retention_class_id);
-- the run list EndedTaskRuns: the ended task runs of one task and one outcome by end time, the order in which the list
-- shows them and that its time bound compares; the end position and the run part equal times. Step task runs (origin 4)
-- are listed by their workflow run, so they are not here. The predicate names origin only (it never changes).
CREATE INDEX perennial_task_run_ends_by_end_time
    ON perennial_task_run_ends (task_name_id, outcome, ended_at, xact_id, task_run_id) WHERE origin <> 4;

-- the ordered output chunks of a queued attempt. A fact table: written once, partitioned by LIST (retention_class_id)
-- then RANGE (task_run_id), as perennial_task_run_ends; kept with its task run's record and dropped with the partition.
-- The write is one fenced statement with a synchronous commit: it locks the attempt entry FOR KEY SHARE by the task
-- run, the attempt, the claim generation and the state begun or stop requested; reads the last chunk of the attempt by
-- the primary key; and inserts the chunk with the number after it (no gap), or the end marker (kind 2). Two writes that
-- take one number: the later one waits for the commit of the other and takes the next number. Every
-- end path deletes the entry, so every chunk of an attempt commits before its end; a read is one snapshot, so "ended"
-- never hides a late chunk. No notice is sent: a reader polls by position. An inline or a database step has no entry
-- to fence and no output writer.
CREATE TABLE perennial_task_run_output (
    task_run_id uuid NOT NULL,
    written_at timestamptz NOT NULL,
    bytes_through bigint NOT NULL,        -- cumulative bytes of this attempt's chunks up to and including this one
    seq integer NOT NULL,                 -- 1, 2, 3,... per attempt, with no gap
    attempt smallint NOT NULL,
    retention_class_id smallint NOT NULL, -- the class of the task run
    kind smallint NOT NULL,               -- 1 a chunk, 2 the end of the output
    data bytea NULL,                      -- kind 1: the stored chunk: at most 65536 chunk bytes and the 1 byte codec header
    CONSTRAINT perennial_task_run_output_pkey PRIMARY KEY (task_run_id, attempt, seq, retention_class_id),
    CONSTRAINT perennial_task_run_output_shape CHECK (
        kind IN (1, 2) AND attempt BETWEEN 1 AND 32767 AND seq >= 1
        AND (kind = 1) = (data IS NOT NULL)
        AND (data IS NULL OR octet_length(data) BETWEEN 1 AND 65537)
        AND bytes_through >= 0
    )
) PARTITION BY LIST (retention_class_id);

-- the published values of a task run, one row per task run and value name: the latest value of a named slot, as
-- perennial_workflow_run_published_values is for a workflow run. A fact table of the task run's family and class: it lives as long as the task run's record
-- and drops with its partition. The publish is one statement fenced by the attempt: it locks the attempt entry FOR NO
-- KEY UPDATE by the task run, the attempt and the claim generation, in state begun or stop requested (no stale
-- attempt writes; the lock conflicts with a change waiter's registration, FOR SHARE, so no wake is lost), then
-- INSERT... ON CONFLICT (task_run_id, value_name_id, retention_class_id) DO UPDATE, then, in a later statement, the
-- change notice of fact 3 when a waiter row of the value exists. publish_count is the token of a reader: 1 at the
-- first publish of the name, + 1 at each publish of any attempt (a reader's skipped changes are the difference of two
-- counts). An inline or a database step has no entry to fence and publishes no value.
CREATE TABLE perennial_task_run_published_values (
    task_run_id uuid NOT NULL,
    published_at timestamptz NOT NULL,
    claim_generation bigint NOT NULL,     -- the fence of the attempt that wrote the value
    value_name_id integer NOT NULL,       -- perennial_value_names of the task (owner kind 1)
    publish_count integer NOT NULL,       -- the token: 1 at the first publish of the name, + 1 at each publish
    attempt smallint NOT NULL,            -- the attempt that wrote the value
    retention_class_id smallint NOT NULL, -- the class of the task run
    value bytea NOT NULL,                 -- one stored value of the app
    CONSTRAINT perennial_task_run_published_values_pkey PRIMARY KEY (task_run_id, value_name_id, retention_class_id),
    CONSTRAINT perennial_task_run_published_values_shape CHECK (
        publish_count >= 1 AND attempt BETWEEN 1 AND 32767 AND value_name_id > 0
        AND octet_length(value) <= 267386880
    )
) PARTITION BY LIST (retention_class_id);

-- One superseded attempt: an attempt that began and was followed by a retry, so a later attempt replaced it. The
-- final attempt is on the task run end. Times: ended_at as on the task run end; retry_due_at = ended_at +
-- greatest(the backoff, the error's retry_after), computed in SQL.
CREATE TABLE perennial_task_run_superseded_attempts (
    task_run_id uuid NOT NULL,
    claimed_at timestamptz NOT NULL,      -- the latest claim of this attempt
    began_at timestamptz NOT NULL,
    ended_at timestamptz NOT NULL,
    retry_due_at timestamptz NOT NULL,    -- when the next attempt became claimable (backoff applied)
    claim_generation bigint NOT NULL,
    worker_id integer NOT NULL,
    error_code_id integer NOT NULL,
    exit_value integer NULL,              -- exit_kind 1: the signal number; 2, 3: the exit code (any value)
    attempt smallint NOT NULL,
    claims smallint NOT NULL,             -- the claims of this attempt
    ended_how smallint NOT NULL,          -- how this attempt ended on its seat: attempt codes 7-14, 16, 19, 21, 22,
                                          -- 24, 25, 27, 31, 32 (20 ends the task run, so it is never superseded; 23 is
                                          -- never retried)
    exit_kind smallint NULL,              -- how the child process ended, by the list of
                                          -- perennial_child_process_incidents.exit_kind: 1 an OS signal, 2 the core
                                          -- stopped (exit 80), 3 another exit code, 4 a protocol violation; and 5 not
                                          -- seen (the worker killed it and saw no exit in CHILD_KILL_WAIT)
    ended_by smallint NOT NULL,           -- 1 worker, 2 recovery (the reaper; the next wake-up for a lost inline
                                          -- attempt)
    retention_class_id smallint NOT NULL,
    error_message text NULL,
    error_data bytea NULL,                -- the encoded data of the task error of this attempt (as on the task run
                                          -- end); NULL for a loss and a recovery
    CONSTRAINT perennial_task_run_superseded_attempts_pkey PRIMARY KEY (task_run_id, attempt, retention_class_id),
    CONSTRAINT perennial_task_run_superseded_attempts_attempt_range CHECK (attempt BETWEEN 1 AND 32766 AND claims >= 1),
    CONSTRAINT perennial_task_run_superseded_attempts_ended_by_known CHECK (ended_by IN (1, 2)),
    CONSTRAINT perennial_task_run_superseded_attempts_ended_how_known CHECK (
        ended_how IN (7, 8, 9, 10, 11, 12, 13, 14, 16, 19, 21, 22, 24, 25, 27, 31, 32)
    ),
    CONSTRAINT perennial_task_run_superseded_attempts_times CHECK (
        claimed_at <= began_at AND began_at <= ended_at AND ended_at <= retry_due_at
    ),
    CONSTRAINT perennial_task_run_superseded_attempts_message_length CHECK (octet_length(error_message) <= 65536),
    CONSTRAINT perennial_task_run_superseded_attempts_error_data_length CHECK (octet_length(error_data) <= 268435456),
    -- how the child process of the seat occupant ended, exactly for the seat ends that follow a child process exit (a
    -- kill whose exit the worker did not see: exit_kind 5); admitted on 9 and 17 (an occupant past its own time limit or
    -- timeout when its child was killed) and on 20 (an isolated seat killed after its cancel grace)
    CONSTRAINT perennial_task_run_superseded_attempts_exit_by_seat_end CHECK (
        (exit_kind IS NULL OR (exit_kind BETWEEN 1 AND 5 AND (exit_kind IN (1, 2, 3)) = (exit_value IS NOT NULL)))
        AND (exit_kind IS NOT NULL OR exit_value IS NULL)
        AND (ended_how NOT IN (7, 8, 11, 12, 13, 14, 16, 21, 24, 25, 32) OR exit_kind IS NOT NULL)
        AND (exit_kind IS NULL OR (ended_how IS NOT NULL AND ended_how IN (7, 8, 9, 11, 12, 13, 14, 16, 17, 20, 21, 24, 25, 32)))
    )
) PARTITION BY LIST (retention_class_id);

-- One release of a begun attempt at a worker drain. The attempt goes back to waiting: the same attempt number, no
-- retry, no end row. This row is the record that the attempt began and that worker W released it. One row per claim
-- (claim_generation), so the same attempt can be released more than once. released_at = greatest(perennial_now,
-- began_at). The history read orders these rows before the later entry of the same attempt.
CREATE TABLE perennial_attempt_drain_releases (
    task_run_id uuid NOT NULL,
    claimed_at timestamptz NOT NULL,
    began_at timestamptz NOT NULL,
    released_at timestamptz NOT NULL,
    claim_generation bigint NOT NULL,
    worker_id integer NOT NULL,
    attempt smallint NOT NULL,
    claims smallint NOT NULL,
    retention_class_id smallint NOT NULL,
    CONSTRAINT perennial_attempt_drain_releases_pkey PRIMARY KEY (task_run_id, retention_class_id, claim_generation),
    CONSTRAINT perennial_attempt_drain_releases_attempt_range CHECK (attempt BETWEEN 1 AND 32767 AND claims >= 1),
    CONSTRAINT perennial_attempt_drain_releases_times CHECK (
        claimed_at <= began_at AND began_at <= released_at
    )
) PARTITION BY LIST (retention_class_id);

------------------------------------------------------------------------------------------------------------------------
-- Workflow runs and what they own (one writer per workflow run: its wake-up; partitioned by the root's birth)
------------------------------------------------------------------------------------------------------------------------

-- States
--   1 active; 2 paused (an operator, a run or the parent's pause stopped it; resume continues it
--   no pause after a node failure, no pause expiry)
--   3 quarantined (the engine stopped it because it cannot go on; unblock continues it after the cause is fixed)
--   4 ending (it stops its open steps before its intended end); 5 quarantined while ending (the engine stopped the
--   ending; unblock continues the ending)
--   6 quarantined while paused (the engine stopped a paused run: the crash limit, an unreadable record, a wake-up end
--   not recorded, a refused statement; unblock returns it to paused, resume moves it to quarantined, cancel ends it;
--   cleanup
--   code 11 takes the place of the code that retired)
--   7 completed, 8 failed, 9 cancelled, 10 expired (ended).
CREATE TABLE perennial_workflow_runs (
    id uuid NOT NULL,
    root_workflow_run_id uuid NOT NULL,
    parent_workflow_run_id uuid NULL,
    request_digest uuid NOT NULL,         -- the workflow, the typed input and the options that the caller gave
    key_digest uuid NULL,                 -- the idempotency key of the workflow run
    limit_key_digest uuid NULL,           -- a limited workflow run: its limit key
    rerun_of_workflow_run_id uuid NULL,   -- origin 4: the source of a rerun (the lineage)
    rerun_root_workflow_run_id uuid NULL, -- origin 4: the first run of its rerun chain
    started_by_workflow_run_id uuid NULL, -- origin 5: the durable function run that started it (a root of its own
                                          -- tree)
    fire_command_id uuid NULL,            -- origin 2, fired_by 2: the fire_slot command row (kind 16)
    hook_of_workflow_run_id uuid NULL,    -- origin 6: the subject run of the end hook (this run is in the subject's
                                          -- tree at depth + 1, with no parent)
    trace_id uuid NULL,                   -- the 16-byte trace id of the caller span that started the run
    run_trace_id uuid NOT NULL, -- the trace of this run's span tree
    started_at timestamptz NOT NULL,
    due_at timestamptz NOT NULL,          -- when the first wake-up may run (the start time with no delay); the
                                          -- workflow run deadline counts from it
    ended_at timestamptz NULL,
    ending_started_at timestamptz NULL,   -- set when the run entered ending; kept after the end
    deadline timestamptz NULL,            -- the workflow run deadline; applies in states 1, 2, 3 and 6
    end_window_ends_at timestamptz NULL,  -- with an end request: the end of its end window (never shortened); a timer
                                          -- in states 1, 2, 3 and 6; kept after the end. durable function runs only;
                                          -- the request itself is the signal row of the reserved name (who, when, why
                                          -- in its payload) and its operator command row (kind 11, with the reason)
    limit_place_taken_at timestamptz NULL, -- an ended run that held a place of its run limit: the time from which it held
                                          -- it (perennial_run_limit_places.taken_from). While the run is open, the place
                                          -- has the time. NULL for an ended run that got no place, or whose place was
                                          -- not usable yet at its end
    pause_event_seq bigint NULL,          -- states 2 and 6: the seq of the event that paused the run (an operator
                                          -- pause or the parent's pause), so the read of the pause facts is one
                                          -- primary-key probe
    quarantine_event_seq bigint NULL,     -- states 3, 5 and 6: the seq of the typed "quarantined" event of the
                                          -- current quarantine (perennial_workflow_run_event_seq never repeats a
                                          -- value): the identity that a compare-and-swap unblock names. No index
                                          -- predicate names it
    quarantined_at timestamptz NULL,      -- states 3, 5 and 6: the run-locked time of the current quarantine: the
                                          -- order of the quarantine list
    ended_xact_id bigint NULL,            -- pg_current_xact_id of the transaction that wrote the end: the end order
                                          -- of the list of the runs that ended without completing
    wake_up_generation bigint NULL,       -- the claim generation of the last wake-up that began (the workflow run
                                          -- fence)
    wake_up_began_at timestamptz NULL,    -- set exactly while a wake-up runs
    workflow_version_id integer NOT NULL,
    shape_id integer NULL,                -- graph, once built
    parent_step_seq integer NULL,
    open_steps integer NOT NULL,          -- steps not ended that have no live inline attempt (released child steps
                                          -- count as ended). A reader adds the last step when its inline attempt is
                                          -- live: the begin of an inline step does not write this row
    failed_steps integer NOT NULL,
    next_ended_rank integer NOT NULL,     -- a lower bound of the rank that the next ended step gets: the end of an inline
                                          -- step that succeeds does not write this row. The rank is the greatest of
                                          -- this value and the ended rank plus 1 of each of the last two steps
    segment integer NULL,                 -- durable: the current segment
    segment_first_seq integer NULL,       -- durable: the first step_seq of the current segment
    wake_up_worker_id integer NULL,       -- set exactly while a wake-up runs
    wake_up_span_id bigint NULL, -- the active wake-up span id, set exactly while a wake-up runs
    run_span_id bigint NOT NULL, -- the span id of this run's own span
    pending_version_id integer NULL,      -- a durable function run: the version that move_to_version named; the next
                                          -- wake-up replays the current segment with its code; a match moves the run,
                                          -- a mismatch clears it (kept in states 1, 2, 3 and 6; cleared by the move
                                          -- to ending and by every end)
    run_limit_id integer NULL,            -- a limited workflow run: its run limit
    started_by_step_seq integer NULL,     -- origin 5: the step that recorded the start (kind 19 or 21)
    hook_of_step_seq integer NULL,        -- origin 6, a step end hook: the step; NULL for a run end hook
    schedule_name_id integer NULL,        -- origin 2: the schedule of the fire (perennial_schedule_names)
    skipped_before integer NULL,          -- origin 2: the fire times that the schedule skipped since its previous
                                          -- fire
    answer_due_at timestamptz NULL,       -- the first `Started` answer of the start that made the run: its due_at
    answer_route_id integer NULL,         -- the first `Started` answer of the start that made the run: its route id
    answer_limit_kind smallint NULL,      -- the first `Started` answer of the start that made the run: 1 unlimited,
                                          -- 2 holds place, 3 waiting for place, 4 arrives when due
    answer_limit_wait_seq bigint NULL,    -- answer_limit_kind 3: the wait place sequence of the first answer
    answer_limit_arrives_at timestamptz NULL, -- answer_limit_kind 4: the arrival time of the first answer
    state smallint NOT NULL,
    state_change_seq integer NOT NULL, -- 1 at the start (each insert names it); + 1 in the statement of each state change
                                          -- (and in no other statement): the token of a state wait
    pause_reason smallint NULL,           -- states 2 and 6: 1 operator pause, 2 a run's pause, 3 the parent's pause
                                          -- reached this child (the pause event names the parent in its data)
    quarantine_reason smallint NULL,      -- states 3, 5 and 6, by the API name: 1 WORKFLOW_CODE_RAISED (the durable
                                          -- function body or the graph builder raised), 2 JOURNAL_MISMATCH, 3
                                          -- STEP_INPUT_CHANGED, 4 WAKE_UP_CRASH_LIMIT_REACHED, 5
                                          -- STEP_NOT_IN_DEFINITIONS, 6 SEGMENT_FULL, 7 RECORD_UNREADABLE, 8 unused, 9
                                          -- WAKE_UP_END_NOT_RECORDED, 10 NEW_SEGMENT_VERSION_NOT_REGISTERED, 11
                                          -- GRAPH_BUILD_REFUSED, 12 DURABLE_SUSPEND_SWALLOWED, 13
                                          -- END_HOOK_TARGET_NOT_IN_DEFINITIONS, 14 STEP_START_DEPLOYMENT_PROBLEM, 15
                                          -- OBSERVED_RUN_NOT_IN_DEFINITIONS, 16 SENT_RUN_NOT_IN_DEFINITIONS, 17
                                          -- DATABASE_STATEMENT_REFUSED (the database refused a statement of Perennial
                                          -- for this run, in the wake-up that reached the crash limit), 18
                                          -- NEW_SEGMENT_DROPS_BUFFERED_SIGNAL, 19 NEW_SEGMENT_CHANGES_RUN_LIMIT, 20
                                          -- RETURN_TYPE_MISMATCH, 21 RETURN_NOT_A_TASK_RESULT, 22
                                          -- RETURN_VALUE_NOT_STORABLE, 23 RETURN_TEXT_NOT_JSON, 24
                                          -- RESULT_DOES_NOT_READ_BACK, 25 RESULT_REFUSED_BY_VALUE_CODEC.
                                          -- States 5 and 6: 4, 7, 9 and 17 only
    intended_end smallint NULL,           -- states 4, 5: 7 completed (a durable Ok that waits for its cleanup), 8
                                          -- failed, 9 cancelled, 10 expired
    form smallint NOT NULL,               -- 1 graph, 2 durable function
    depth smallint NOT NULL,
    wake_up_state smallint NOT NULL,      -- 1 idle, 2 running
    wake_up_crash_count smallint NOT NULL, -- the ends of wake-ups that count toward the crash limit (8, 9, 13, 14, 28,
                                          -- 29, 30, 32) since the last end that ran well (1, 2, 3, 6); at most the crash limit.
                                          -- A wake-up whose begin the database refused has no end, and counts too when
                                          -- the same claim pass began another wake-up
    wake_up_suspect_count smallint NOT NULL, -- the unexplained shared child process deaths that took a wake-up of
                                             -- this
                                          -- workflow run (0, 1, 2). Under solo-at-once probation, at 1 the next
                                          -- wake-up runs once alone on the ISOLATED wake-up route; at 2
                                          -- wake_up_placement becomes 2 for the rest of the run
    wake_up_placement smallint NOT NULL,  -- the route of every new wake-up entry of the run, and the route that a
                                          -- clean wake-up end writes back: 1 the declared route of the version, 2 the
                                          -- ISOLATED route of the version for the rest of the run (set at the first
                                          -- blamed wake-up or when the suspect count reaches 2; never cleared; the
                                          -- placement rule). A wake-up that runs no code of the run (an ending, or
                                          -- the deadline of a quarantined run) takes the declared route
    build_stage smallint NULL,            -- graph: 1 built (shape_id set), 2 awaiting build (no shape, no step):
                                          -- every graph run starts in stage 2; the first wake-up of an active run in
                                          -- stage 2 builds it
    origin smallint NOT NULL,             -- how the run started: 1 a caller's start, 2 a schedule fire (its fixed
                                          -- fire id; no key), 3 a child start; 4 a rerun, 5 a start by a durable
                                          -- function, 6 an end hook
    hook_index smallint NULL,             -- origin 6: which end hook of its subject (1 to HOOKS_PER_SUBJECT_MAXIMUM)
    fired_by smallint NULL,               -- origin 2: 1 the scheduler, 2 a fire_slot command
    start_priority smallint NULL,         -- the priority that the start gave, for every wake-up of the run (NULL: the
                                          -- wake-up priority of the version that the wake-up runs)
    segment_step_limit smallint NULL,     -- durable: the step limit that the code declared when the body of the current
                                          -- segment ran first (NULL: it did not run yet). A deploy with a lower limit
                                          -- does not cut the segment, and the count of the steps left is the same in
                                          -- each replay
    ending_task_policy smallint NULL,     -- set with ending_started_at: 1 waiting or claimed only, 2 include running
                                          -- (a stop request to each running step; its late result is dropped). Every
                                          -- end with no caller-given policy uses 2
    ending_cause smallint NULL,           -- set with ending_started_at: the cause code of the state change event that
                                          -- entered ending (a run that ended with no ending: the cause of its end,
                                          -- 8 by default); the end event of the run carries it. It is never changed
                                          -- by a command on a run in ending. One of the ending causes of
                                          -- perennial_workflow_runs_ending_cause_shape, paired with the end
    retention_class_id smallint NOT NULL,
    input bytea NOT NULL,
    result_or_error bytea NULL,           -- durable: the return value or the error; graph: an error no step holds
    key_text bytea NULL,                  -- the idempotency key text, set exactly with key_digest; the codec's stored
                                          -- bytes, 1 to 1,024 bytes
    quarantine_detail bytea NULL,         -- with quarantine_reason: one variant per reason (tagged JSON, encoded by
                                          -- the core)
    trace_carrier text NULL,              -- the carrier of that span, canonical JSON text
    CONSTRAINT perennial_workflow_runs_pkey PRIMARY KEY (id, retention_class_id),
    CONSTRAINT perennial_workflow_runs_state_known CHECK (state BETWEEN 1 AND 10),
    CONSTRAINT perennial_workflow_runs_state_change_seq_positive CHECK (state_change_seq >= 1),
    CONSTRAINT perennial_workflow_runs_form_known CHECK (form IN (1, 2)),
    CONSTRAINT perennial_workflow_runs_end_time_by_state CHECK ((ended_at IS NOT NULL) = (state BETWEEN 7 AND 10)),
    -- no pause after a node failure, no pause expiry; a run's pause
    CONSTRAINT perennial_workflow_runs_pause_by_state CHECK (
        (state IN (2, 6)) = (pause_reason IS NOT NULL) AND (pause_reason IS NULL OR pause_reason IN (1, 2, 3))
        AND (pause_reason IS NULL) = (pause_event_seq IS NULL)
    ),
    -- the reasons that stop a paused or an ending run: the crash limit (4), an unreadable record (7), a wake-up end not
    -- recorded (9) and a refused statement (17); every other reason stops an active run only
    CONSTRAINT perennial_workflow_runs_quarantine_by_state CHECK (
        ((state = 3 AND quarantine_reason IS NOT NULL AND quarantine_reason BETWEEN 1 AND 25)
         OR (state IN (5, 6) AND quarantine_reason IS NOT NULL AND quarantine_reason IN (4, 7, 9, 17))
         OR (state NOT IN (3, 5, 6) AND quarantine_reason IS NULL))
        AND (quarantine_reason IS NULL) = (quarantine_detail IS NULL)
        AND (quarantine_reason IS NULL) = (quarantine_event_seq IS NULL)
        AND (quarantine_reason IS NULL) = (quarantined_at IS NULL)
    ),
    -- Gate: bound quarantine_detail encoded length to QUARANTINE_DETAIL_MAXIMUM (65,536 bytes)
    CONSTRAINT perennial_workflow_runs_quarantine_detail_length CHECK (
        quarantine_detail IS NULL OR octet_length(quarantine_detail) BETWEEN 1 AND 65536
    ),
    CONSTRAINT perennial_workflow_runs_intended_end_by_state CHECK (
        (state IN (4, 5) AND intended_end IS NOT NULL AND intended_end BETWEEN 7 AND 10)
        OR (state NOT IN (4, 5) AND intended_end IS NULL)
    ),
    -- the ending facts carry no hook choice
    CONSTRAINT perennial_workflow_runs_ending_shape CHECK (
        (ending_started_at IS NULL) = (ending_task_policy IS NULL)
        AND (state NOT IN (4, 5) OR ending_started_at IS NOT NULL)
        AND (state NOT IN (1, 2, 3, 6) OR ending_started_at IS NULL)
        AND (ending_task_policy IS NULL OR ending_task_policy IN (1, 2))
    ),
    -- the cause that entered ending is stored with the ending facts, and it names the end that the run goes to. The
    -- closed set is every state change cause that names an ending: all of 1..25 except the pauses (1, 3, 14), the
    -- resumes (4, 5, 12), the unblocks (6, 7), 'ended' (18) and the two quarantine lifts of a cancel (24, 25). The end
    -- is the intended end of a run in ending (states 4 and 5) and the state of an ended run (7 to 10):
    -- completed 8 (the return); failed 8, 9, 15 (the return, an operator fail, a run's fail); cancelled 2, 10, 11, 16,
    -- 19, 20, 22, 23 (an operator, parent or run cancel, an end window in its forms, the code after an end request,
    -- the refusal of a run limit); expired 13, 17, 21 (the workflow run deadline in its forms)
    CONSTRAINT perennial_workflow_runs_ending_cause_shape CHECK (
        (ending_started_at IS NULL) = (ending_cause IS NULL)
        AND (ending_cause IS NULL
             OR (coalesce(intended_end, state) = 7 AND ending_cause = 8)
             OR (coalesce(intended_end, state) = 8 AND ending_cause IN (8, 9, 15))
             OR (coalesce(intended_end, state) = 9 AND ending_cause IN (2, 10, 11, 16, 19, 20, 22, 23))
             OR (coalesce(intended_end, state) = 10 AND ending_cause IN (13, 17, 21)))
    ),
    -- a child and an end hook run live in another run's tree (depth > 0); an end hook run has no parent
    CONSTRAINT perennial_workflow_runs_parent_shape CHECK (
        (parent_workflow_run_id IS NULL) = (parent_step_seq IS NULL)
        AND (origin IN (3, 6)) = (depth > 0)
        AND (depth > 0 OR root_workflow_run_id = id)
        AND (origin <> 6 OR root_workflow_run_id <> id)
    ),
    CONSTRAINT perennial_workflow_runs_depth_range CHECK (depth BETWEEN 0 AND 32),
    CONSTRAINT perennial_workflow_runs_wake_up_shape CHECK (
        wake_up_state IN (1, 2)
        AND (wake_up_state = 2) = (wake_up_began_at IS NOT NULL)
        AND (wake_up_state = 2) = (wake_up_worker_id IS NOT NULL)
        AND (wake_up_state = 1 OR wake_up_generation IS NOT NULL)
    ),
    CONSTRAINT perennial_workflow_runs_counters CHECK (
        open_steps >= 0 AND failed_steps >= 0 AND next_ended_rank >= 1 AND wake_up_crash_count >= 0
        AND wake_up_suspect_count BETWEEN 0 AND 2
    ),
    -- The placement rule: a blamed wake-up and a suspect count of 2 move the run to the ISOLATED route for the rest of
    -- the run. A suspect count of 2 and a quarantine at the crash limit (4) show it, so they have wake_up_placement 2. The
    -- crash count does not show it: it counts the ends 28, 29 and 30 too, which keep the route.
    CONSTRAINT perennial_workflow_runs_placement CHECK (
        wake_up_placement IN (1, 2)
        AND (wake_up_placement = 2 OR (wake_up_suspect_count < 2 AND quarantine_reason IS DISTINCT FROM 4))
    ),
    CONSTRAINT perennial_workflow_runs_start_priority CHECK (start_priority IS NULL OR start_priority BETWEEN 1 AND 100),
    CONSTRAINT perennial_workflow_runs_segment_step_limit CHECK (
        segment_step_limit IS NULL OR (form = 2 AND segment_step_limit BETWEEN 1 AND 10000)
    ),
    CONSTRAINT perennial_workflow_runs_graph_facts_by_form CHECK (
        (form = 1 AND build_stage IS NOT NULL AND build_stage IN (1, 2)
            AND (build_stage = 1) = (shape_id IS NOT NULL)
            AND segment IS NULL AND segment_first_seq IS NULL)
        OR (form = 2 AND build_stage IS NULL AND shape_id IS NULL
            AND segment IS NOT NULL AND segment_first_seq IS NOT NULL AND segment >= 1 AND segment_first_seq >= 0)
    ),
    -- The Err of a durable function (or a graph error that no step holds) is kept from the moment the run enters
    -- ending, so the end needs no replay to find it. A cancel of an ending run keeps its intended end, so this CHECK
    -- never meets a cancel of a run whose outcome is stored.
    CONSTRAINT perennial_workflow_runs_outcome_by_state CHECK (
        result_or_error IS NULL OR state IN (7, 8) OR (state IN (4, 5) AND intended_end IN (7, 8))
    ),
    -- the end request is a signal; the window is a timer of the run. durable function runs only; a graph refuses
    -- request_end.: a run that ended cancelled with no ending (no ending_started_at: a direct end from active with no
    -- open step) had an end request: only a received end request signal lets the code end its run cancelled
    -- (end_run_cancelled on the received signal, EndRequestAcceptedByCode).
    CONSTRAINT perennial_workflow_runs_end_window_shape CHECK (
        (state <> 9 OR ending_started_at IS NOT NULL OR end_window_ends_at IS NOT NULL)
        AND (end_window_ends_at IS NULL OR form = 2)
    ),
    -- a pending move of a durable function run to another version, in the states in which its code can run again
    CONSTRAINT perennial_workflow_runs_pending_move CHECK (
        pending_version_id IS NULL
        OR (form = 2 AND pending_version_id <> workflow_version_id AND state IN (1, 2, 3, 6))
    ),
    CONSTRAINT perennial_workflow_runs_schedule_by_origin CHECK ((schedule_name_id IS NOT NULL) = (origin = 2)),
    -- the facts of the fire that made the run (the fire records are removed)
    CONSTRAINT perennial_workflow_runs_fire_by_origin CHECK (
        (origin = 2) = (fired_by IS NOT NULL) AND (origin = 2) = (skipped_before IS NOT NULL)
        AND (fired_by IS NULL OR fired_by IN (1, 2))
        AND (fired_by IS NOT NULL AND fired_by = 2) = (fire_command_id IS NOT NULL)
        AND (skipped_before IS NULL OR skipped_before >= 0)
    ),
    CONSTRAINT perennial_workflow_runs_key_text_pair CHECK (
        (key_text IS NULL) = (key_digest IS NULL) AND (key_text IS NULL OR octet_length(key_text) BETWEEN 1 AND 1024)
    ),
    -- the lineage of each origin: a rerun names its source and its chain root; a start by a durable function names
    -- its run and step; an end hook names its subject run and its index (and its step for a step end hook)
    CONSTRAINT perennial_workflow_runs_origin_shape CHECK (
        origin IN (1, 2, 3, 4, 5, 6, 7)
        AND (origin = 3) = (parent_workflow_run_id IS NOT NULL)
        AND (origin <> 2 OR key_digest IS NULL)
        AND (origin = 4) = (rerun_of_workflow_run_id IS NOT NULL)
        AND (rerun_of_workflow_run_id IS NULL) = (rerun_root_workflow_run_id IS NULL)
        AND ((origin = 5 AND started_by_workflow_run_id IS NOT NULL AND started_by_step_seq IS NOT NULL)
             OR (origin = 4 AND (started_by_workflow_run_id IS NULL) = (started_by_step_seq IS NULL))
             OR (origin = 7 AND started_by_workflow_run_id IS NOT NULL AND started_by_step_seq IS NULL)
             OR (origin NOT IN (4, 5, 7) AND started_by_workflow_run_id IS NULL AND started_by_step_seq IS NULL))
        AND (origin = 6) = (hook_of_workflow_run_id IS NOT NULL)
        AND (origin = 6) = (hook_index IS NOT NULL)
        AND (hook_of_step_seq IS NULL OR origin = 6)
        AND (hook_index IS NULL OR hook_index BETWEEN 1 AND 8)
    ),
    -- the due time of a delayed start; the workflow run deadline counts from it
    CONSTRAINT perennial_workflow_runs_due_shape CHECK (
        due_at >= started_at AND (deadline IS NULL OR deadline > due_at)
    ),
    -- the limit facts of a member: both or neither
    CONSTRAINT perennial_workflow_runs_limit_pair CHECK ((run_limit_id IS NULL) = (limit_key_digest IS NULL)),
    CONSTRAINT perennial_workflow_runs_limit_place_taken CHECK (
        limit_place_taken_at IS NULL OR (run_limit_id IS NOT NULL AND ended_at IS NOT NULL AND limit_place_taken_at <= ended_at)
    ),
    -- the first answer's limit disposition, when the run was made by a root start
    CONSTRAINT perennial_workflow_runs_answer_limit_shape CHECK (
        answer_limit_kind IS NULL
        OR (answer_limit_kind IN (1, 2, 3, 4)
            AND (answer_limit_kind = 1) = (run_limit_id IS NULL)
            AND (answer_limit_kind = 3) = (answer_limit_wait_seq IS NOT NULL)
            AND (answer_limit_kind = 4) = (answer_limit_arrives_at IS NOT NULL))
    ),
    -- the trace facts of the span that started the run; TRACE_CARRIER_MAXIMUM
    CONSTRAINT perennial_workflow_runs_trace_pair CHECK ((trace_carrier IS NULL) = (trace_id IS NULL)),
    CONSTRAINT perennial_workflow_runs_trace_carrier_length CHECK (octet_length(trace_carrier) <= 4096),
    -- the run span facts: nonzero ids, and an active wake-up span id exactly while a wake-up runs
    CONSTRAINT perennial_workflow_runs_run_trace_nonzero CHECK (run_trace_id <> '00000000-0000-0000-0000-000000000000'::uuid),
    CONSTRAINT perennial_workflow_runs_run_span_nonzero CHECK (run_span_id <> 0),
    CONSTRAINT perennial_workflow_runs_wake_up_span_shape CHECK (
        (wake_up_state = 2) = (wake_up_span_id IS NOT NULL)
        AND (wake_up_span_id IS NULL OR wake_up_span_id <> 0)
    ),
    -- the end position exactly with the end
    CONSTRAINT perennial_workflow_runs_ended_xact_by_end CHECK ((ended_xact_id IS NULL) = (ended_at IS NULL)),
    CONSTRAINT perennial_workflow_runs_input_length CHECK (octet_length(input) <= 267386880),
    CONSTRAINT perennial_workflow_runs_result_or_error_length CHECK (octet_length(result_or_error) <= 268435456)
) PARTITION BY LIST (retention_class_id);
-- Open workflow runs: the run list and the partition closing test. By the CHECK, ended_at IS NULL holds exactly in
-- states 1 to 6.
CREATE INDEX perennial_workflow_runs_open ON perennial_workflow_runs (workflow_version_id, id) WHERE ended_at IS NULL;
-- Stopped workflow runs by state (paused, quarantined, quarantined while paused, quarantined while ending): the run
-- list, the UI. By the CHECKs, the predicate holds exactly in states 2, 3, 5 and 6. the index ends with id, so a page
-- goes by id with no sort.
CREATE INDEX perennial_workflow_runs_stopped ON perennial_workflow_runs (workflow_version_id, state, id)
    WHERE pause_reason IS NOT NULL OR quarantine_reason IS NOT NULL;
-- no partial index for quarantined runs. The run list reads the side table perennial_workflow_run_quarantines: across
-- the leaves of the family, with skewed statistics, the plan of the partial index sorted every matching run (1,172
-- buffers per page for 5,334 matching runs; measured). The shape sweeper: a shape that no workflow run row names is
-- deleted.
CREATE INDEX perennial_workflow_runs_shape ON perennial_workflow_runs (shape_id) WHERE shape_id IS NOT NULL;
-- ended runs by version, end state, child or not, and end time: the run list EndedWorkflowRuns. A page reads one range
-- for each state, and one more when it holds the child runs too (origin 3; origin never changes after the insert). The
-- end time is the order of the list and of its time bound; the end position and the run part equal times. The end update
-- is not HOT already (it changes ended_at, a predicate column of open), so this index costs one entry per run end.
CREATE INDEX perennial_workflow_runs_ended
    ON perennial_workflow_runs (workflow_version_id, state, (origin = 3), ended_at, ended_xact_id, id)
    WHERE ended_xact_id IS NOT NULL;
-- the fires of one schedule by fire time, as for task runs; only scheduled runs have entries.
CREATE INDEX perennial_workflow_runs_fires ON perennial_workflow_runs (schedule_name_id, id) WHERE origin = 2;
-- the reruns of a workflow run; only reruns have entries.
CREATE INDEX perennial_workflow_runs_reruns ON perennial_workflow_runs (rerun_of_workflow_run_id)
    WHERE rerun_of_workflow_run_id IS NOT NULL;

-- One step of a workflow run: one graph node in one workflow run, or one recorded call of a durable function. Step
-- states: 1 pending, 2 ready, 3 started, 4 succeeded, 5 failed, 6 skipped, 7 cancelled, 8 released (a
-- LET_CHILD_FINISH child step whose parent no longer waits for it). The table has its primary key and no other index,
-- so every step update can be HOT. The lookups that served with partial indexes live in the open waits and ready
-- steps tables. Leaves: fillfactor 63 (the partition manager sets it on every new leaf). A graph step grows from
-- about 68 bytes (pending) to about 108 bytes (ended); at 63 % the rows of a page still fit after they grow. Every
-- statement that names steps by step_seq states step_seq = ANY ($step_seqs) on the steps themselves.
CREATE TABLE perennial_workflow_run_steps (
    workflow_run_id uuid NOT NULL,
    task_run_id uuid NULL,                -- task kinds: the step's task run (engine-minted)
    child_workflow_run_id uuid NULL,      -- kind 4: the child workflow run (engine-minted, fixed)
    input_digest uuid NULL,               -- durable: the 128-bit digest of the call input
    target_workflow_run_id uuid NULL,     -- kinds 19, 16, 12: the run that the call started or signalled; kind 7: the
                                          -- workflow run that the command names
    limit_key_digest uuid NULL,           -- graph kinds 1 and 4 whose target names a run limit keyed by an input field:
                                          -- the limit key of the step's run (the digest of the limit name, the key field
                                          -- of the limit and the plain canonical JSON of the key value that the graph
                                          -- gives for the node, as a send makes it); written by the build, never changed;
                                          -- the step's start copies it to its task run or child run
    due_at timestamptz NULL,              -- kinds 5, 6, 13, 14: the sleep end, the wait deadline or the wait's until
    started_at timestamptz NULL,
    ended_at timestamptz NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(), -- when the step row was first written: the run-locked time of the
                                          -- operation that recorded the step. Every insert of the engine names it;
                                          -- an update never changes it
    -- The live facts of an inline attempt (kind 2, state 3, an attempt in flight), as a queue entry holds those of a
    -- queued attempt. Written by the begin of the attempt (a synchronous transaction just before its body; for
    -- attempt 1 the frontier record), cleared by the transaction that writes the attempt's row. A wake-up that finds
    -- them with an older generation records the lost attempt with them (ended_by 2).
    inline_attempt_claimed_at timestamptz NULL,  -- the claim time of the wake-up entry of the wake-up that began it
    inline_attempt_began_at timestamptz NULL,    -- greatest(the run-locked time, the claim time) of the begin
    inline_attempt_claim_generation bigint NULL, -- the wake-up generation that began it
    outcome_signal_seq bigint NULL,       -- the value of the step is a signal: kind 6 resolved by it, or kind 13 or 14
                                          -- answered by a signal arrival member; the signal row holds the payload
    step_seq integer NOT NULL,            -- 1-based step number (graph: node index + 1; durable: call order)
    span_id bigint NOT NULL, -- the span id of this step or wait span
    wake_up_span_id bigint NOT NULL, -- the wake-up span that opened this step
    ended_rank integer NULL,              -- the order in which the wake-up recorded the end (every ended step)
    outcome_error_code_id integer NULL,   -- set exactly when the envelope holds an error
    input_rank_bound integer NULL,        -- a started graph task step: its input uses only dependencies with a lower
                                          -- ended rank (the next_ended_rank at the start)
    segment integer NULL,                 -- durable: the segment of the call
    remaining_members integer NULL,       -- kinds 14, 15: the work members not ended yet; kind 14 also counts its
                                          -- other-run members that have not answered
    remaining_dependencies smallint NULL, -- graph: dependencies not ended
    succeeded_dependencies smallint NULL, -- graph
    failed_dependencies smallint NULL,    -- graph: failed or skipped on an edge that does not allow failure
    kind smallint NOT NULL,               -- 1 queued task, 2 inline task, 3 database task, 4 child workflow, 5 sleep,
                                          -- 6 signal wait (graph only), 7 a recorded command to another run, 8
                                          -- published value, 9 recorded value, 10 a reply to a received signal, 11 a
                                          -- recorded read of another run, 12 signal or start, 13 wait for first, 14
                                          -- wait for all, 15 stop steps, 16 signal, 17 join node, 18 send, 19 start.
                                          -- no gap (the cleanup)
    state smallint NOT NULL,
    retention_class_id smallint NOT NULL,
    static_input bytea NULL,              -- graph: per-run static arguments of the node (one stored value of the
                                          -- app;)
    signal_name_ids integer[] NULL,       -- kind 6 (graph): the name it waits for, from the shape; kind 13: the names
                                          -- of its signal arrival members; kind 14: the names of its early signal
                                          -- members; the reserved name of the end request is one of them when a
                                          -- durable wait names END_REQUEST
    wait_member_step_seqs integer[] NULL, -- kinds 13, 14, 15: the step numbers of the work members, in input order
    hook_target_ids integer[] NULL,       -- a durable task or child step: its end hooks, one hook target per hook
                                          -- (perennial_hook_targets), in hook index order; written with the step, never
                                          -- changed. A graph step has none here: its node's hooks are in the shape. A
                                          -- task target's written deadline is in its registry row
    change_target_ids uuid[] NULL,        -- kinds 13 and 14: the runs that the wait's other-run members (ChangeOf)
                                          -- name, in member order
    change_fact_kinds smallint[] NULL,    -- the fact of each other-run member, by position: 1 end, 2 state, 3 one
                                          -- published value
    change_value_name_ids integer[] NULL, -- the published value name of each other-run member, by position; 0 for
                                          -- facts 1 and 2
    signal_match_key_digests uuid[] NULL, -- kinds 6, 13 and 14: the match key digest of each signal member, by
                                          -- position of signal_name_ids; a NULL element: the member has no match key
    envelope bytea NULL,                  -- the value of the ended step, byte for byte: a result, an answer or an error.
                                          -- A step of kind 1, 2 or 3 with a task run of its own has it on the end row of
                                          -- that task run, and the three value columns are NULL here
    CONSTRAINT perennial_workflow_run_steps_pkey PRIMARY KEY (workflow_run_id, step_seq, retention_class_id),
    CONSTRAINT perennial_workflow_run_steps_step_seq_positive CHECK (step_seq >= 1),
    CONSTRAINT perennial_workflow_run_steps_span_ids_nonzero CHECK (span_id <> 0 AND wake_up_span_id <> 0),
    CONSTRAINT perennial_workflow_run_steps_kind_known CHECK (kind BETWEEN 1 AND 19),
    CONSTRAINT perennial_workflow_run_steps_state_known CHECK (state BETWEEN 1 AND 8),
    CONSTRAINT perennial_workflow_run_steps_released_only_children CHECK (state <> 8 OR kind = 4),
    -- a recorded command (kind 7) names its target: a task run (a task run cancel) or a workflow run
    CONSTRAINT perennial_workflow_run_steps_task_by_kind CHECK (task_run_id IS NULL OR kind IN (1, 2, 3, 7, 18)),
    CONSTRAINT perennial_workflow_run_steps_target_by_kind CHECK (
        target_workflow_run_id IS NULL OR kind IN (7, 12, 16, 19)
    ),
    -- the value of an ended step: one store, with a code exactly for an error, and never beside the end row of the
    -- step's own task run. A recorded command (7) and a send (18) name a task run that is not their work, so they keep
    -- their value here
    CONSTRAINT perennial_workflow_run_steps_value_home CHECK (
        (envelope IS NULL AND outcome_signal_seq IS NULL AND outcome_error_code_id IS NULL)
        OR (state IN (4, 5, 7)
            AND (kind NOT IN (1, 2, 3) OR task_run_id IS NULL)
            AND (envelope IS NULL) = (outcome_signal_seq IS NOT NULL)
            AND (outcome_signal_seq IS NULL OR state = 4)
            AND (outcome_error_code_id IS NOT NULL) = (state <> 4))
    ),
    -- a failed step has its error: here, or on the end row of its own task run
    CONSTRAINT perennial_workflow_run_steps_failed_has_error CHECK (
        state <> 5 OR envelope IS NOT NULL OR (kind IN (1, 2, 3) AND task_run_id IS NOT NULL)
    ),
    -- a succeeded step has its value: here, in the signal that it names, or on the end row of its own task run. A stop of
    -- steps (15) and a join (17) have none, and neither has the sleep of a durable function (5 with a segment)
    CONSTRAINT perennial_workflow_run_steps_succeeded_has_value CHECK (
        state <> 4 OR envelope IS NOT NULL OR outcome_signal_seq IS NOT NULL
        OR (kind IN (1, 2, 3) AND task_run_id IS NOT NULL)
        OR kind IN (15, 17) OR (kind = 5 AND segment IS NOT NULL)
    ),
    -- a cancelled step has an error only when its work is a child run: the error of the child
    CONSTRAINT perennial_workflow_run_steps_cancelled_error_of_child CHECK (
        state <> 7 OR envelope IS NULL OR kind = 4
    ),
    CONSTRAINT perennial_workflow_run_steps_envelope_length CHECK (octet_length(envelope) <= 268435456),
    CONSTRAINT perennial_workflow_run_steps_child_by_kind CHECK (child_workflow_run_id IS NULL OR kind = 4),
    -- a stored limit key belongs to a graph task step or a graph child step (a durable step's run holds its own key)
    CONSTRAINT perennial_workflow_run_steps_limit_key_by_kind CHECK (
        limit_key_digest IS NULL OR (kind IN (1, 4) AND segment IS NULL)
    ),
    CONSTRAINT perennial_workflow_run_steps_due_by_kind CHECK (due_at IS NULL OR kind IN (5, 6, 13, 14)),
    CONSTRAINT perennial_workflow_run_steps_signals_by_kind CHECK (signal_name_ids IS NULL OR kind IN (6, 13, 14)),
    -- the waits and the stop are durable calls; so are the calls to other runs (12, 16, 18, 19); so are a recorded
    -- read (11) and a reply (10); so is a recorded command (7); a signal wait step is a graph node
    CONSTRAINT perennial_workflow_run_steps_durable_wait_kinds CHECK (
        kind NOT IN (7, 10, 11, 12, 13, 14, 15, 16, 18, 19) OR segment IS NOT NULL
    ),
    CONSTRAINT perennial_workflow_run_steps_signal_wait_graph_only CHECK (kind <> 6 OR segment IS NULL),
    CONSTRAINT perennial_workflow_run_steps_started_by_state CHECK (
        (state IN (1, 2) AND started_at IS NULL) OR (state = 3 AND started_at IS NOT NULL) OR state >= 4
    ),
    -- An ended step has its end time and its rank.
    CONSTRAINT perennial_workflow_run_steps_ended_by_state CHECK (
        (state >= 4) = (ended_at IS NOT NULL) AND (state >= 4) = (ended_rank IS NOT NULL)
    ),
    CONSTRAINT perennial_workflow_run_steps_work_by_state CHECK (
        state <> 3 OR kind NOT IN (1, 2, 3) OR task_run_id IS NOT NULL
    ),
    CONSTRAINT perennial_workflow_run_steps_graph_counters CHECK (
        (remaining_dependencies IS NULL) = (succeeded_dependencies IS NULL)
        AND (remaining_dependencies IS NULL) = (failed_dependencies IS NULL)
        AND (remaining_dependencies IS NULL OR (remaining_dependencies >= 0 AND succeeded_dependencies >= 0
            AND failed_dependencies >= 0))
    ),
    -- The input bound is set exactly when a graph task step has started.
    CONSTRAINT perennial_workflow_run_steps_input_bound_shape CHECK (
        (input_rank_bound IS NOT NULL) = (remaining_dependencies IS NOT NULL AND kind IN (1, 2, 3)
                                           AND started_at IS NOT NULL)
        AND (input_rank_bound IS NULL OR input_rank_bound >= 1)
    ),
    -- The live facts of an inline attempt: all three or none; only on an inline step in state 3; the claim before the
    -- begin.
    CONSTRAINT perennial_workflow_run_steps_inline_attempt_shape CHECK (
        (inline_attempt_claim_generation IS NULL) = (inline_attempt_claimed_at IS NULL)
        AND (inline_attempt_claim_generation IS NULL) = (inline_attempt_began_at IS NULL)
        AND (inline_attempt_claim_generation IS NULL
             OR (kind = 2 AND state = 3 AND inline_attempt_claimed_at <= inline_attempt_began_at))
    ),
    CONSTRAINT perennial_workflow_run_steps_static_input_length CHECK (octet_length(static_input) <= 267386880),
    -- a wait for first has work members, signal arrival members or other-run members; a wait for all has work members
    -- or other-run members and counts the members that have not answered, with optional early signal members; a stop
    -- steps has work members only.
    CONSTRAINT perennial_workflow_run_steps_wait_shape CHECK (
        (kind = 13
            AND (wait_member_step_seqs IS NOT NULL OR signal_name_ids IS NOT NULL OR change_target_ids IS NOT NULL)
            AND remaining_members IS NULL)
        OR (kind = 14 AND (wait_member_step_seqs IS NOT NULL OR change_target_ids IS NOT NULL)
            AND remaining_members IS NOT NULL AND remaining_members >= 0
            AND remaining_members <= coalesce(cardinality(wait_member_step_seqs), 0)
                                     + coalesce(cardinality(change_target_ids), 0))
        OR (kind = 15 AND wait_member_step_seqs IS NOT NULL AND signal_name_ids IS NULL AND change_target_ids IS NULL
            AND remaining_members IS NOT NULL AND remaining_members >= 0
            AND remaining_members <= cardinality(wait_member_step_seqs))
        OR (kind NOT IN (13, 14, 15) AND wait_member_step_seqs IS NULL AND remaining_members IS NULL)
    ),
    -- a wait that names a signal (the end request too) or another run has a time bound (its until in due_at); a wait
    -- of work members only needs none (a kind 1 edge)
    CONSTRAINT perennial_workflow_run_steps_outside_wait_bounded CHECK (
        kind NOT IN (13, 14) OR (signal_name_ids IS NULL AND change_target_ids IS NULL) OR due_at IS NOT NULL
    ),
    -- the member list: one dimension from 1, 1 to WAIT_MEMBER_MAXIMUM (10000 here: the value is open) elements, no
    -- NULL
    CONSTRAINT perennial_workflow_run_steps_wait_members_list CHECK (
        wait_member_step_seqs IS NULL
        OR (array_ndims(wait_member_step_seqs) = 1 AND array_lower(wait_member_step_seqs, 1) = 1
            AND cardinality(wait_member_step_seqs) BETWEEN 1 AND 10000
            AND array_position(wait_member_step_seqs, NULL) IS NULL)
    ),
    -- the end hooks of a durable task or child step: one dimension from 1, 1 to HOOKS_PER_SUBJECT_MAXIMUM (8 here:
    -- the value is open) hook targets, no NULL. The written deadline of a task target is in its registry row
    CONSTRAINT perennial_workflow_run_steps_hooks_shape CHECK (
        hook_target_ids IS NULL
        OR (kind IN (1, 2, 3, 4) AND segment IS NOT NULL
            AND array_ndims(hook_target_ids) = 1 AND array_lower(hook_target_ids, 1) = 1
            AND cardinality(hook_target_ids) BETWEEN 1 AND 8
            AND array_position(hook_target_ids, NULL) IS NULL)
    ),
    -- a call to another run is recorded ended in its frontier: completed (4) with its answer, or failed (5) with its
    -- recorded refusal; a completed send names its task run, a completed start or signal or start its run, and a
    -- signal always names its target. A recorded read (11) is written ended too: completed with the read value in the
    -- outcome, or failed with a recorded refusal (RUN_NOT_FOUND,...); a recorded command (7) too, with its answer or
    -- its refusal. A reply (10) is written completed, with the reply value in the outcome: a second reply writes no
    -- step
    CONSTRAINT perennial_workflow_run_steps_read_reply_shape CHECK (kind NOT IN (7, 10, 11) OR state IN (4, 5)),
    CONSTRAINT perennial_workflow_run_steps_reach_record_shape CHECK (
        kind NOT IN (7, 12, 16, 18, 19)
        OR (state IN (4, 5)
            AND (kind <> 18 OR (state = 4) = (task_run_id IS NOT NULL))
            AND (kind NOT IN (12, 19) OR (state = 4) = (target_workflow_run_id IS NOT NULL))
            AND (kind <> 16 OR target_workflow_run_id IS NOT NULL)
            AND (kind <> 7 OR (task_run_id IS NULL) <> (target_workflow_run_id IS NULL)))
    ),
    -- the other-run members of a wait: three lists by position, each one dimension from 1, 1 to WAIT_MEMBER_MAXIMUM
    -- elements, no NULL; the facts 1 to 3; a value name 0 or above (the waiter row checks each pair)
    CONSTRAINT perennial_workflow_run_steps_change_members CHECK (
        (change_target_ids IS NULL) = (change_fact_kinds IS NULL)
        AND (change_target_ids IS NULL) = (change_value_name_ids IS NULL)
        AND (change_target_ids IS NULL
             OR (kind IN (13, 14)
                 AND array_ndims(change_target_ids) = 1 AND array_lower(change_target_ids, 1) = 1
                 AND cardinality(change_target_ids) BETWEEN 1 AND 10000
                 AND array_position(change_target_ids, NULL) IS NULL
                 AND array_ndims(change_fact_kinds) = 1 AND array_lower(change_fact_kinds, 1) = 1
                 AND cardinality(change_fact_kinds) = cardinality(change_target_ids)
                 AND change_fact_kinds OPERATOR(pg_catalog.<@) ARRAY[1, 2, 3]::smallint[]
                 AND array_position(change_fact_kinds, NULL) IS NULL
                 AND array_ndims(change_value_name_ids) = 1 AND array_lower(change_value_name_ids, 1) = 1
                 AND cardinality(change_value_name_ids) = cardinality(change_target_ids)
                 AND array_position(change_value_name_ids, NULL) IS NULL
                 AND 0 <= ALL (change_value_name_ids)))
    ),
    -- one element per signal member, one dimension from 1
    CONSTRAINT perennial_workflow_run_steps_match_keys CHECK (
        signal_match_key_digests IS NULL
        OR (signal_name_ids IS NOT NULL AND array_ndims(signal_match_key_digests) = 1
            AND array_lower(signal_match_key_digests, 1) = 1
            AND cardinality(signal_match_key_digests) = cardinality(signal_name_ids))
    ),
    -- a join node (graph only) has no work and no input; pending, then succeeded or skipped (or cancelled by the
    -- run's ending); it uses the three dependency counters
    CONSTRAINT perennial_workflow_run_steps_join_node_shape CHECK (
        kind <> 17 OR (segment IS NULL AND state IN (1, 4, 6, 7) AND remaining_dependencies IS NOT NULL
                       AND static_input IS NULL)
    )
) PARTITION BY LIST (retention_class_id);

-- One accepted signal. The row is the dedup record (until its partition drops), the record of its request and the
-- payload store. arrived_at is perennial_clock_timestamp taken while the sender holds the workflow run lock in
-- exclusive mode. an end request is one signal of the reserved name 'perennial.end_request': its dedup digest is the
-- digest of the domain "end request" and the run id (one per run: a second request finds it and is
-- answered with the window of the first), its payload the canonical EndRequest (requested_at, window_ends_at, command_id, reason), its
-- request id the command id.
CREATE TABLE perennial_workflow_run_signals (
    workflow_run_id uuid NOT NULL,
    dedup_digest uuid NOT NULL,           -- 128-bit digest of the dedup key (key at most 255 bytes); with no
                                          -- dedup key, the digest of the request id, so every signal has one (NOT
                                          -- NULL). The digest input carries its domain (dedup key or request id), so
                                          -- a dedup key never meets a request id
    request_id uuid NOT NULL,             -- the request id of the accepted send
    payload_digest uuid NOT NULL,         -- the 128-bit digest of the plain canonical payload, made by the client
                                          -- before the value codec; a send of the same dedup digest compares it with
                                          -- the name and the match key digest (a duplicate, or
                                          -- SIGNAL_DEDUP_KEY_CONFLICT), never the stored bytes
    sent_by_workflow_run_id uuid NULL,    -- a recorded signal: the durable function run that sent it
    match_key_digest uuid NULL,           -- the digest of the signal's match key; NULL: no match key
    signal_seq bigint NOT NULL,           -- from perennial_workflow_run_signal_seq (CACHE 1): the arrival order
    arrived_at timestamptz NOT NULL,
    signal_name_id integer NOT NULL,
    consumed_by_step_seq integer NULL,    -- which wait it resolved
    sent_by_step_seq integer NULL,        -- a signal that a durable function sent (a recorded signal): its step; the
                                          -- reply frontier wakes that run (inbox kind 6)
    retention_class_id smallint NOT NULL,
    accept_answer smallint NOT NULL,      -- the first answer: 1 delivered, 2 buffered
    buffered_count smallint NULL,         -- accept_answer 2: buffered signals of this name after this one
    payload bytea NOT NULL,               -- the canonical encoding of the signal value, passed through the value
                                          -- codec
    match_key_text bytea NULL,            -- the match key, 1 to 255 bytes of plain text; set exactly with its digest;
                                          -- the codec's stored bytes, 1 to 1,024
    CONSTRAINT perennial_workflow_run_signals_pkey PRIMARY KEY (workflow_run_id, signal_seq, retention_class_id),
    CONSTRAINT perennial_workflow_run_signals_payload_length CHECK (octet_length(payload) <= 267386880),
    CONSTRAINT perennial_workflow_run_signals_accept_answer_known CHECK (accept_answer IN (1, 2)),
    CONSTRAINT perennial_workflow_run_signals_buffered_count_by_answer CHECK (
        (accept_answer = 2) = (buffered_count IS NOT NULL)
        AND (buffered_count IS NULL OR buffered_count BETWEEN 1 AND 10000)
    ),
    CONSTRAINT perennial_workflow_run_signals_sent_by_pair CHECK (
        (sent_by_workflow_run_id IS NULL) = (sent_by_step_seq IS NULL)
    ),
    CONSTRAINT perennial_workflow_run_signals_match_key_pair CHECK (
        (match_key_digest IS NULL) = (match_key_text IS NULL)
        AND (match_key_text IS NULL OR octet_length(match_key_text) BETWEEN 1 AND 1024)
    )
) PARTITION BY LIST (retention_class_id);
-- every signal has its dedup digest, so the index has no predicate: one entry per signal. A repeat finds its own row
-- here.
CREATE UNIQUE INDEX perennial_workflow_run_signals_dedup ON perennial_workflow_run_signals
    (workflow_run_id, dedup_digest, retention_class_id);
-- Buffered signals per name, oldest first: first in, first out. per name and match key: a
-- signal with key K matches only a wait of the same name with key K, a signal with no key only a wait with no key;
-- the matching statement names match_key_digest = $k or match_key_digest IS NULL (both index conditions). The buffer
-- limit counts per name, over every key. IS NULL makes no equivalence class, so a statement that orders by signal_seq
-- alone cannot read this index in order and its generic plan takes the primary key (every signal of the run, consumed
-- ones too); the matcher orders by (match_key_digest, signal_seq), which is the index order for both forms.
CREATE INDEX perennial_workflow_run_signals_buffered ON perennial_workflow_run_signals
    (workflow_run_id, signal_name_id, match_key_digest, signal_seq) WHERE consumed_by_step_seq IS NULL;

-- one reply to a received signal: "the run that received signal S answered it with value V". Written once, by the
-- reply frontier (step kind 10, a synchronous commit), with INSERT... ON CONFLICT DO NOTHING RETURNING: a second
-- reply finds the key and writes nothing, and the run is quarantined with SIGNAL_ALREADY_REPLIED. The value is the outcome
-- of step_seq (stored once). The caller's wait reads it by the primary key. A fact: dropped with its partition, in
-- the retention class of the replying run.
CREATE TABLE perennial_workflow_run_signal_replies (
    workflow_run_id uuid NOT NULL,        -- the run that received the signal and replied
    dedup_digest uuid NOT NULL,           -- the identity of the signal (its dedup key, or its request id)
    signal_seq bigint NOT NULL,
    replied_at timestamptz NOT NULL,
    step_seq integer NOT NULL,            -- the reply step (kind 10): its outcome holds the value
    retention_class_id smallint NOT NULL,
    CONSTRAINT perennial_workflow_run_signal_replies_pkey PRIMARY KEY (workflow_run_id, dedup_digest, retention_class_id)
) PARTITION BY LIST (retention_class_id);

-- The latest published value per workflow run and name. The value is the outcome of step_seq (stored once).
-- publish_count is the token of a reader, as on a task run's published value: 1 at the first publish of the name, + 1
-- at each later publish (a reader's skipped publishes are the difference of two counts, less 1).
CREATE TABLE perennial_workflow_run_published_values (
    workflow_run_id uuid NOT NULL,
    set_at timestamptz NOT NULL,
    value_name_id integer NOT NULL,
    step_seq integer NOT NULL,
    publish_count integer NOT NULL,
    retention_class_id smallint NOT NULL,
    CONSTRAINT perennial_workflow_run_published_values_pkey PRIMARY KEY (workflow_run_id, value_name_id,
        retention_class_id),
    CONSTRAINT perennial_workflow_run_published_values_count CHECK (publish_count >= 1)
) PARTITION BY LIST (retention_class_id);

-- One wake-up of a workflow run. Written once, only for a wake-up that began: in the wake-up's last
-- transaction; by the release statement of its worker (written only after the wake-up ended, the exit of its child
-- process was seen, or the seat occupant lease bound of that process passed); by the same release statement in the
-- reaper after a worker death; or by the begin of the next wake-up, which reports a defect when no release recorded
-- the wake-up (then ended_how 15 and ended_at = greatest(the run-locked time, began_at) of that begin). ended_how and the
-- crash count: two kinds of ends count. A crash counts only with a certain culprit (8, 9, 13, 14, 32: blamed), and it moves
-- the run to the ISOLATED route. A failure that the next wake-up can meet again counts too (28, 29, 30): a refused
-- statement, an unreadable record, or a value codec that failed on the end of the run. Its culprit is no child process, so
-- the run keeps its route. A death of a reused child process
-- that held only this wake-up is not a certain culprit (16): the next wake-up runs alone in a fresh child process,
-- and only a crash there counts (the fresh-process confirmation). A time limit is blamed only on a seat alone and
-- outside a Perennial database call (9); else 17 or 18. A Perennial database call that failed for a cause that can clear is
-- no time limit and does not count (26, not blamed). A neighbour is never blamed (12, 21).
CREATE TABLE perennial_workflow_run_wake_ups (
    workflow_run_id uuid NOT NULL,
    wake_up_generation bigint NOT NULL,
    began_at timestamptz NOT NULL,
    ended_at timestamptz NOT NULL,
    worker_id integer NOT NULL,
    steps_recorded integer NOT NULL,
    exit_value integer NULL,              -- exit_kind 1: the signal number; 2, 3: the exit code (any value)
    ended_how smallint NOT NULL,          -- 1 suspended, 2 re-armed, 3 yielded, 4 workflow run ended, 5 quarantined
                                          -- its run (states 3, 5 or 6), 6 new segment, 7 ended at its worker's
                                          -- shutdown drain bound (not blamed; narrows it: exit 83 and a seat defect
                                          -- are 24, 25; exit 71 is a worker loss, 10), 8 crashed alone in a fresh
                                          -- child process: the child process died while it held only this seat
                                          -- occupant and had run no other before (blamed), 9 time limit, alone, in
                                          -- its own code: it stopped after its cancel (blamed), 10 worker lost
                                          -- (released by the reaper; not blamed), 11 lost with its shared child
                                          -- process: it died and named no culprit, 12 killed as a neighbour of a
                                          -- blocked event loop: another seat occupant held the event loop of its
                                          -- shared child process, which was killed (never blamed; the attempt code
                                          -- NEIGHBOUR_BLOCKED_LOOP,), 13 held the event loop of its shared child
                                          -- process (blamed; the attempt code TASK_BLOCKED_EVENT_LOOP), 14 stuck: it
                                          -- did not stop after its cancel rounds; its child process was killed (a
                                          -- stuck seat occupant) (blamed; the attempt code TASK_STUCK), 15 end not
                                          -- recorded: a defect that the next begin reports (not blamed), 16 lost in a
                                          -- reused child process: it held only this seat occupant but had run another
                                          -- before (not blamed; the next runs alone in a fresh child process), 17
                                          -- time limit on a shared seat: it stopped after its cancel, in its own code
                                          -- (not blamed; the next wake-up runs alone on the ISOLATED route, where a
                                          -- time limit is blamed), 18 time limit inside a Perennial database call: a
                                          -- wait for a pooled connection, a lock wait, or a Perennial statement (not
                                          -- blamed), 21 killed as a neighbour of a stuck seat occupant: its
                                          -- child process was killed at the maximum drain time (never blamed; the
                                          -- attempt code NEIGHBOUR_STUCK), 24 its child process's seat occupant lease
                                          -- expired (exit 83; not blamed), 25 a seat defect: the seat failed and the
                                          -- worker killed its child process (not blamed), 26 a Perennial database call
                                          -- of the wake-up failed for a cause that can clear: a lost connection, a
                                          -- deadlock, a lock timeout, a server shutdown (not blamed; the wake-up is
                                          -- due again at once, and after more such ends in a row 1 s to 30 s later),
                                          -- 28 the database refused a statement of the wake-up for a cause that stays,
                                          -- 29 a stored record of the run or an answer of the database broke the
                                          -- contract of its reader (28 and 29: the transaction that met the cause
                                          -- writes nothing; not blamed, but the end counts toward the crash limit; the
                                          -- wake-up is due again after the delay of 26; the wake-up that reaches the
                                          -- limit quarantines the run with the reason of the same name), 30
                                          -- RESULT_REFUSED_BY_VALUE_CODEC: the value codec of the app failed on the value
                                          -- that ends the run (as 28 and 29, but the wake-up is due again after the
                                          -- longest delay of 26, from the first such end on), 32 alone in a fresh
                                          -- child process that went above its memory limit and ended itself (exit 81;
                                          -- blamed, as 8).
                                          -- When the worker process is gone, the reaper writes 10
    exit_kind smallint NULL,              -- how the child process ended, by the list of
                                          -- perennial_child_process_incidents.exit_kind: 1 an OS signal, 2 the core
                                          -- stopped (exit 80), 3 another exit code, 4 a protocol violation; and 5 not
                                          -- seen (the worker killed it and saw no exit in CHILD_KILL_WAIT)
    retention_class_id smallint NOT NULL,
    span_id bigint NOT NULL, -- the span id of this wake-up
    CONSTRAINT perennial_workflow_run_wake_ups_pkey PRIMARY KEY (workflow_run_id, wake_up_generation, retention_class_id),
    CONSTRAINT perennial_workflow_run_wake_ups_span_id_nonzero CHECK (span_id <> 0),
    CONSTRAINT perennial_workflow_run_wake_ups_how_known CHECK (
        ended_how BETWEEN 1 AND 18 OR ended_how IN (21, 24, 25, 26, 28, 29, 30, 31, 32)
    ),
    -- Codes 19, 20, 22, 23 and 27 of the seat end list are attempt codes (22: an inline step stopped by its wake-up's
    -- time limit; 23: the stored input of an attempt does not decode; 27: the end of an inline step was not written,
    -- because a database call of its wake-up failed); codes 21, 24 and 25 are for attempts and wake-ups; codes 26, 28,
    -- 29 and 30 are for wake-ups only.
    CONSTRAINT perennial_workflow_run_wake_ups_times CHECK (began_at <= ended_at AND steps_recorded >= 0),
    -- how the child process of the seat occupant ended, exactly for the seat ends that follow a child process exit (a
    -- kill whose exit the worker did not see: exit_kind 5); admitted on 9 and 17 (an occupant past its own time limit or
    -- timeout when its child was killed) and on 20 (an isolated seat killed after its cancel grace)
    CONSTRAINT perennial_workflow_run_wake_ups_exit_by_seat_end CHECK (
        (exit_kind IS NULL OR (exit_kind BETWEEN 1 AND 5 AND (exit_kind IN (1, 2, 3)) = (exit_value IS NOT NULL)))
        AND (exit_kind IS NOT NULL OR exit_value IS NULL)
        AND (ended_how NOT IN (7, 8, 11, 12, 13, 14, 16, 21, 24, 25, 32) OR exit_kind IS NOT NULL)
        AND (exit_kind IS NULL OR (ended_how IS NOT NULL AND ended_how IN (7, 8, 9, 11, 12, 13, 14, 16, 17, 20, 21, 24, 25, 32)))
    )
) PARTITION BY LIST (retention_class_id);

-- kind 1 state change, code = the cause: 1 paused by operator, 2 ending by the end window while the due wake-up
-- waited on a paused queue, 3 paused by parent, 4 resumed by operator, 5 resumed by parent, 6 unblocked by a run, 7
-- unblocked by operator, 8 ending by the return, 9 ending by an operator fail, 10 ending by an operator cancel, 11
-- ending by a parent cancel, 12 resumed by a run, 13 ending by the deadline, 14 paused by a run, 15 ending by a run's
-- fail, 16 ending by a run's cancel, 17 ending by the run deadline while its due wake-up waited on a paused queue, 18
-- ended, 19 ending by the end window, 20 ending by the code after an end request, 21 ending by the run deadline while
-- it waited for a limit place, 22 ending by the end window while it waited for a limit place, 23 ending by its run
-- limit's refusal at its arrival (the data of 6, 12, 14, 15 and 16 names the issuing run, its step and the command
-- id); kind 2 quarantined, code = the quarantine reason (it is the state change of a quarantine); kind 3 a step
-- change of a step with no task run (code: the step state); kind 4 a signal not consumed at the end; kind 5 an inbox
-- item dropped as a duplicate (code: the inbox kind); kind 6 a released child step; kind 7 an operator command that
-- changed no state (a cancel that widens the policy of an ending); kind 8 version move refused; kind 9 version moved;
-- kind 10 an end hook not started; kind 11 a signal consumed. The kinds are 1 to 11 with no gap. One workflow fact
-- with no row of its own: a state change, a non-task step change, an operator command, a dropped duplicate inbox
-- item, a released child step. A quarantine (states 3, 5 and 6) writes one typed event: kind "quarantined", code =
-- the quarantine reason, data = the ids and codes of the reason's detail with a count for each list, never a message,
-- a stack or a list that can pass 1,018 bytes; its seq is the quarantine id (quarantine_event_seq), and the feed form
-- carries it. The full detail is quarantine_detail on the run row. A pause writes one event whose seq is
-- pause_event_seq: by the parent it names the parent in data. An operator command that changes a state writes the
-- state change event of its cause with the command id in data; a cancel that changes only the policy of an ending
-- writes kind 7, code 5 (the operator command kind), with the command id in code and data; its operator reason stays
-- in operator_reason. A command answered unchanged writes no event.
CREATE TABLE perennial_workflow_run_events (
    workflow_run_id uuid NOT NULL,
    seq bigint NOT NULL,                  -- from perennial_workflow_run_event_seq (CACHE 1)
    at timestamptz NOT NULL,              -- the run-locked time of the operation that wrote the event; the event of a
                                          -- signal that left the buffer is at least 1 microsecond after its arrival
    step_seq integer NULL,
    kind smallint NOT NULL,               -- lists the kinds
    code smallint NULL,                   -- a state, reason or command code, by kind
    retention_class_id smallint NOT NULL,
    data bytea NULL,                      -- ids, codes, numbers and times only; bounded
    operator_reason text NULL,            -- at most 1,024 bytes
    CONSTRAINT perennial_workflow_run_events_pkey PRIMARY KEY (workflow_run_id, seq, retention_class_id),
    -- the kinds 1 to 11 with no gap
    CONSTRAINT perennial_workflow_run_events_kind_known CHECK (kind BETWEEN 1 AND 11),
    -- the code of a state change is a cause; of a quarantine, a reason; the causes 1 to 25 with no gap; reasons 1 to
    -- 22; of an end hook that started nothing, its cause: 1 the depth limit, 2 a full REFUSE run limit, 3 a task
    -- target that a later deploy made a database step task
    CONSTRAINT perennial_workflow_run_events_code_by_kind CHECK (
        (kind <> 1 OR (code IS NOT NULL AND code BETWEEN 1 AND 25))
        AND (kind <> 2 OR (code IS NOT NULL AND code BETWEEN 1 AND 25))
        AND (kind <> 10 OR (code IS NOT NULL AND code IN (1, 2, 3)))
        AND (kind <> 11 OR (code IS NULL AND step_seq IS NOT NULL))
    ),
    CONSTRAINT perennial_workflow_run_events_data_length CHECK (octet_length(data) <= 1018),
    CONSTRAINT perennial_workflow_run_events_reason_length CHECK (octet_length(operator_reason) <= 1024)
) PARTITION BY LIST (retention_class_id);

------------------------------------------------------------------------------------------------------------------------
-- Retention catalog and the feed readers
------------------------------------------------------------------------------------------------------------------------

-- One id range of one retention class. A range covers one leaf partition in each fact table of the class's family.
-- Rows are kept after the drop (state 4): they name the dropped ranges for absence reasons. A range drops by
-- its period alone (the fact tables are not feed sources).
CREATE TABLE perennial_partition_ranges (
    lower_id uuid NOT NULL,
    upper_id uuid NOT NULL,
    closed_at timestamptz NULL,           -- perennial_clock_timestamp after the id range lock: no live work can write
                                          -- into the range while it is set. NULL again when the range opens again
                                          -- (state 1)
    purged_at timestamptz NULL,           -- set when sealed for pinned-leaf purge (state 5) or marked
                                          -- for purge on a long-closed range (state 2); monotonic once set
    dropped_at timestamptz NULL,          -- set when the last leaf of the range was dropped
    run_rows_lost_at timestamptz NULL,    -- the latest loss of run rows that retention did not make: the partition
                                          -- pass found the leaf missing and made an empty one, or retention found
                                          -- it missing at the start of its drop. Never cleared
    range_id integer NOT NULL,            -- the second key of the id range lock
    retention_class_id smallint NOT NULL,
    state smallint NOT NULL,              -- 1 open, 2 closed, 3 detaching, 4 dropped, 5 pinned (admission sealed,
                                          -- purge active)
    CONSTRAINT perennial_partition_ranges_pkey PRIMARY KEY (range_id),
    CONSTRAINT perennial_partition_ranges_identity UNIQUE (retention_class_id, lower_id),
    CONSTRAINT perennial_partition_ranges_state_known CHECK (state IN (1, 2, 3, 4, 5)),
    CONSTRAINT perennial_partition_ranges_bounds CHECK (lower_id < upper_id),
    CONSTRAINT perennial_partition_ranges_closed_by_state CHECK (
        (state IN (1, 5)) = (closed_at IS NULL)
        AND (state <> 1 OR purged_at IS NULL)
        AND (state <> 5 OR purged_at IS NOT NULL)
        AND (state = 4) = (dropped_at IS NOT NULL)
    )
);

-- The clock of retention, one row. Retention counts only time that a pass of a worker saw go by, so a step of the
-- server clock ahead does not age a record. Each purge pass and each drop pass writes the row, with the gap that it
-- found, in one statement. With no row, no cutoff exists and nothing is dropped or purged.
CREATE TABLE perennial_retention_clock (
    seen_at timestamptz NOT NULL,         -- perennial_now of the last pass. It goes back with the clock: a record written
                                          -- while the clock is back must not age when the clock steps ahead again
    trusted_for interval NOT NULL,        -- the longest time between two passes that counts as time
    last_gap interval NOT NULL,           -- the time between the last two passes; below zero when the clock stepped back
    CONSTRAINT perennial_retention_clock_trusted_for_above_zero CHECK (trusted_for > interval '0')
) WITH (fillfactor = 50);
-- At most one row: a unique index on a constant.
CREATE UNIQUE INDEX perennial_retention_clock_one_row ON perennial_retention_clock ((true));

-- One gap between two passes that was longer than trusted_for: the server clock stepped ahead, or no worker ran.
-- Retention does not count it. A pass deletes the row when it lies before the cutoff of the longest period, so it
-- changes no cutoff any more.
CREATE TABLE perennial_retention_clock_gaps (
    ended_at timestamptz NOT NULL,        -- perennial_now of the pass that found the gap
    length interval NOT NULL,
    CONSTRAINT perennial_retention_clock_gaps_pkey PRIMARY KEY (ended_at),
    CONSTRAINT perennial_retention_clock_gaps_length_above_zero CHECK (length > interval '0')
);

-- One registered reader of the feed. a feed leaf is dropped only when every reader passed it, or when that reader's
-- declared maximum lag passed since the leaf's newest group, and never before FEED_KEEP_DAYS: a reader that falls behind
-- its own lag gets FEED_GAP at its next read, never a silent loss. Unregister deletes the row under the feed registry
-- lock in exclusive mode.
CREATE TABLE perennial_feed_readers (
    reader_id integer NOT NULL,
    position bigint NOT NULL,             -- the reader's next feed position (it has processed every group below it);
                                          -- saved at most every FEED_POSITION_SAVE_INTERVAL_SECS
    moved_at timestamptz NOT NULL,
    max_lag interval NOT NULL,            -- declared at registration, at least 1 minute
    name text NOT NULL,
    CONSTRAINT perennial_feed_readers_pkey PRIMARY KEY (reader_id),
    CONSTRAINT perennial_feed_readers_name_key UNIQUE (name),
    CONSTRAINT perennial_feed_readers_name_length CHECK (octet_length(name) BETWEEN 1 AND 255),
    CONSTRAINT perennial_feed_readers_max_lag_range CHECK (max_lag >= interval '1 minute')
) WITH (fillfactor = 50);

------------------------------------------------------------------------------------------------------------------------
-- the sequenced event feed. A statement that writes a feed fact also writes one group row into perennial_feed_pending,
-- in the same statement, from the RETURNING of its write: the feed events of that statement packed into one bytea by
-- perennial_feed_event(...) and decoded by the client (-41% feed WAL at batch 1 and 2.5x faster 1,000-event polls
-- against parallel arrays). The sequencer, one engine transaction at a time, moves whole writing transactions of
-- pending rows into perennial_feed_events and gives each moved row the next dense position from the one-row counter. A
-- reader reads by position, read only. No reader depends on pg_snapshot_xmin, so no unrelated transaction stops the
-- feed; a read touches the leaves of one small table; a poll writes nothing. The fact tables are no longer feed
-- sources: their feed indexes, the BRIN summary pass and the xact_id columns that only the feed read are gone, and a
-- range of a retention class drops by its period alone. Named constants: FEED_GROUP_EVENTS_MAXIMUM 1,000 events in
-- one group row, FEED_EVENT_DATA_MAXIMUM 1,024 bytes per event data element, FEED_REASON_MAXIMUM 1,024 bytes,
-- FEED_SEQUENCE_BATCH 100,000 writing transactions and FEED_SEQUENCE_BYTES 32 MiB of packed events per sequencer
-- transaction, FEED_SEQUENCE_INTERVAL_MS 100,
-- FEED_LEAF_POSITIONS 67,108,864, FEED_LEAVES_AHEAD 2, FEED_PAGE_ROWS 1,000, FEED_POSITION_SAVE_INTERVAL_SECS 10,
-- FEED_KEEP_DAYS 7.
------------------------------------------------------------------------------------------------------------------------

-- The place of a group row inside its transaction. A session takes its values in increasing order (a cache only gives
-- a block of higher values), and one transaction runs in one session, so the later statement of a transaction has the
-- higher value. Values of different transactions are never compared (the order key starts with xact_id).
CREATE SEQUENCE perennial_feed_pending_seq AS bigint NO CYCLE CACHE 100;

-- One packed event. Binary layout of one event: kind int2 (2) | subject uuid (16; zero UUID: none) | other uuid (16;
-- zero UUID: none) | code int2 (2) | detail int2 (2) | number int8 (8) | at timestamptz (8) | data length int2 (2) |
-- data (0..1024) | reason length int2 (2) | reason UTF-8 (0..1024). Fixed head 58 bytes; total 58..2,106 bytes per
-- event.
CREATE FUNCTION perennial_feed_event(p_kind smallint, p_subject uuid, p_other uuid, p_code smallint, p_detail smallint,
                                   p_number bigint, p_at timestamptz, p_data bytea, p_reason text) RETURNS bytea
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT pg_catalog.int2send(p_kind) || pg_catalog.uuid_send(coalesce(p_subject, '00000000-0000-0000-0000-000000000000'))
              || pg_catalog.uuid_send(coalesce(p_other, '00000000-0000-0000-0000-000000000000'))
              || pg_catalog.int2send(coalesce(p_code, 0::smallint)) || pg_catalog.int2send(coalesce(p_detail, 0::smallint))
              || pg_catalog.int8send(coalesce(p_number, 0)) || pg_catalog.timestamptz_send(p_at)
              || pg_catalog.int2send(coalesce(pg_catalog.octet_length(p_data), 0)::smallint) || coalesce(p_data, ''::bytea)
              || pg_catalog.int2send(coalesce(pg_catalog.octet_length(p_reason), 0)::smallint)
              || coalesce(pg_catalog.convert_to(p_reason, 'UTF8'), ''::bytea) $$;

-- The data of a kind 8 packed event: the data of the stored workflow run event (up to 1,018 bytes), then a trailer of
-- 6 bytes: the step present (1 byte, 0 or 1), the step (int4; 0 when absent), the workflow run state after the event
-- (1 byte: the stored state 1 to 10 for a state change event, 0 for every other event). Every writer of a kind 8
-- event passes its data through this function.
CREATE FUNCTION perennial_feed_workflow_event_data(p_data bytea, p_step_seq integer, p_state_after smallint) RETURNS bytea
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT coalesce(p_data, ''::bytea)
              || CASE WHEN p_step_seq IS NULL THEN '\x00'::bytea ELSE '\x01'::bytea END
              || pg_catalog.int4send(coalesce(p_step_seq, 0))
              || pg_catalog.set_byte('\x00'::bytea, 0, coalesce(p_state_after, 0::smallint)::integer) $$;

-- One group of feed events: the events that one statement of one transaction wrote, packed into one bytea in the
-- writing statement's order. Feed event kinds (the closed list; one per fact of 's feed sources, and )
--   1 task run sent (subject the task run; other the owning or sending workflow run; code the origin; detail the
--     invocation; number the task name id; at sent_at); 2 task run ended (code the outcome; detail ended_by; number the
--     error code id; at ended_at); 3 attempt superseded (code ended_how; detail ended_by; number the attempt)
--   4 workflow run started (subject the run; other its parent, rerun source, starting run or hook subject; code the
--     origin; detail the form; number the workflow version id); 5 signal received (other the sending run; code the
--     accept answer; number signal_seq; the end request's reason); 6 signal consumed (number signal_seq
--     data the step number); 7 wake-up ended (code ended_how; detail exit_kind; number the generation; data
--     began_at, worker, steps recorded, exit value); 8 workflow run event (code the event kind; detail the event code
--     number the event seq; data the event data; reason the operator reason of a command event);
--     9 child process incident (no subject; code the execution mode; detail exit_kind; number the
--     incident id); 10 schedule fire refused (no subject; code the refusal cause; number the schedule name id; at the
--     fire time); 11 held call refused (subject the call, the command_id; other the run that the call would have made or
--     the receiving run of a signal, none for a batch; code the kind of the caller command; detail the refusal tag of its
--     answer; number the refused item of a batch, -1 for the whole call; data the definition of the call, then the text
--     of its code; at applied_at); 12 task placement changed (subject the task run that proved the culprit, for the
--     causes 1 to 3 and 7; code the placement after the change: 1 shares a process, 3 runs alone, found, 4 runs alone,
--     by an operator; detail the cause: 1 crashed alone, 2 blocked the event loop, 3 stuck, 4 run_alone of an operator,
--     5 100 attempts alone without a crash, 6 share_again of an operator, 7 passed the memory limit of its child alone;
--     number the task name id; reason the operator reason).
CREATE TABLE perennial_feed_pending (
    xact_id bigint NOT NULL,              -- pg_current_xact_id of the writing transaction
    seq bigint NOT NULL,                  -- from perennial_feed_pending_seq: the place of the row in its transaction
    event_count smallint NOT NULL,        -- 1 to FEED_GROUP_EVENTS_MAXIMUM
    events bytea NOT NULL,                -- packed events in the writing statement's order (58..2,106 bytes each)
    CONSTRAINT perennial_feed_pending_shape CHECK (
        event_count BETWEEN 1 AND 1000 AND octet_length(events) BETWEEN 58 * event_count AND 2106 * event_count
    )
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
        autovacuum_vacuum_cost_delay = 0, autovacuum_vacuum_insert_scale_factor = 0,
        autovacuum_vacuum_insert_threshold = 10000);
-- A summary of the pages and no B-tree. The sequencer skips the pages whose rows are all moved, also while an old snapshot
-- keeps vacuum from removing them. The sequencer (perennial_feed_summarise_pages) and vacuum summarise new pages; a page
-- with no summary yet is read. A writer to a page
-- with a summary updates it when its value is outside, and transaction ids only rise, so an index of xact_id itself would
-- cost each writer one more WAL record. The index holds xact_id >> 13: of the writers to a range, only the first of each
-- 8,192 transaction ids updates it. The sequencer compares both that value, for the index, and xact_id.
CREATE INDEX perennial_feed_pending_pages ON perennial_feed_pending USING brin ((xact_id >> 13)) WITH (pages_per_range = 8);

-- One row, written by the first registration: next_position is the position that the next sequenced group gets
-- (dense: every moved group takes exactly one); dropped_below: every position below it may be gone (a reader whose
-- next position is below it gets FEED_GAP); raised by the leaf drop decision, never lowered; pending_from: every row of
-- perennial_feed_pending with a lower xact_id is moved, but for the ids of open_xact_ids, whose transactions were open at the
-- last pass (perennial_feed_sequence says when pending_from can stand too high).
CREATE TABLE perennial_feed_counter (
    next_position bigint NOT NULL,
    dropped_below bigint NOT NULL,
    pending_from bigint NOT NULL,
    open_xact_ids bigint[] NOT NULL,
    whole_look_at timestamptz NOT NULL,
    CONSTRAINT perennial_feed_counter_positions CHECK (next_position >= 1 AND dropped_below BETWEEN 1 AND next_position)
) WITH (fillfactor = 50);
CREATE UNIQUE INDEX perennial_feed_counter_one_row ON perennial_feed_counter ((true));
-- The install writes the one row: the first group takes position 1, and no group written before a registration is
-- lost to a missing row. No group has a lower transaction id than the install.
INSERT INTO perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at)
VALUES (1, 1, pg_current_xact_id()::text::bigint, '{}', '-infinity');

-- One sequenced group: the pending row with its position. Partitioned by RANGE (position); the partition manager
-- keeps FEED_LEAVES_AHEAD empty leaves ahead of the counter (plain tables with their range CHECK, then attached, as
-- fact table leaf partitions). No CHECK: the sequencer copies rows that passed the pending CHECK.
CREATE TABLE perennial_feed_events (
    position bigint NOT NULL,             -- dense, from perennial_feed_counter, in sequencer order
    xact_id bigint NOT NULL,              -- the writing transaction: its rows have consecutive positions
    sequenced_at timestamptz NOT NULL,    -- perennial_clock_timestamp of the sequencer transaction
    event_count smallint NOT NULL,
    events bytea NOT NULL,
    CONSTRAINT perennial_feed_events_pkey PRIMARY KEY (position)
) PARTITION BY RANGE (position);

-- One leaf of perennial_feed_events. Rows are kept after the drop (state 3), as perennial_partition_ranges.
CREATE TABLE perennial_feed_leaves (
    lower_position bigint NOT NULL,
    upper_position bigint NOT NULL,
    dropped_at timestamptz NULL,
    state smallint NOT NULL,              -- 1 attached, 2 detaching, 3 dropped
    CONSTRAINT perennial_feed_leaves_pkey PRIMARY KEY (lower_position),
    CONSTRAINT perennial_feed_leaves_shape CHECK (
        lower_position >= 1 AND upper_position > lower_position AND state IN (1, 2, 3)
        AND (state = 3) = (dropped_at IS NOT NULL)
    )
);

------------------------------------------------------------------------------------------------------------------------
-- Commands that a caller's transaction queued
------------------------------------------------------------------------------------------------------------------------

-- One command that Perennial applies after the caller's commit: a workflow run start or a signal written in the
-- caller's transaction, or a send or rerun that a relay carried from a separate app database. one rule: a call in a caller's transaction is written inline only when it writes rows that no other writer
-- can name (an unkeyed send or send batch, an unkeyed rerun: new rows with fresh client ids); every other call is
-- held here and applied after the caller's commit: a keyed send, a keyed send batch, a keyed rerun (kinds 3, 4, 7, 8
-- with an idempotency key), a start, a start batch, a signal, a signal or start. The relay applies each in its own
-- engine transaction under the key row, and stores its answer (KeyReplayed, the new run, or the refusal
-- KEY_CONFLICT). The relay of a separate app database writes the same kinds. a limited run that a caller's
-- transaction makes is stored in entry state 7 and arrives in the arrival pass, so no caller's transaction holds a
-- limit key lock. every call of a caller's transaction admits the id range of its call id (shared id range lock, held
-- to the caller's commit; the close tries it and never waits), so its answer read tells "not committed yet" (the
-- range is open) from "not committed" (the range is closed); an id whose range is detaching or dropped answers
-- that retention deleted the record. States: 1 queued (written in the caller's transaction; same database only), 2
-- applied (the answer is stored). A relayed command is inserted already applied, in the transaction that applies it.
CREATE TABLE perennial_caller_commands (
    command_id uuid NOT NULL,             -- client-minted uuid; for a start, a send and a rerun also the id of the
                                          -- workflow run or task run that the command creates
    queued_at timestamptz NOT NULL,       -- the start of the caller's transaction (state 1; one time for all its
                                          -- commands, whose ids ascend in the order of the calls) or the relay's
                                          -- read time
    applied_at timestamptz NULL,          -- state 2
    kind smallint NOT NULL,               -- 1 workflow run start, 2 signal, 3 send, 4 rerun; 5 signal or start, 6
                                          -- start batch, 7 send batch (one row per batch, applied in one
                                          -- transaction), 8 workflow run rerun; 3, 4, 7 and 8 are a keyed call of a
                                          -- caller's transaction or a row of the relay from a separate app database
    state smallint NOT NULL,              -- 1 queued, 2 applied
    answer smallint NULL,                 -- state 2: the closed answer of the apply, by kind
    payload bytea NULL,                   -- state 1: the typed command; cleared when applied (the created rows hold
                                          -- it)
    answer_detail bytea NULL,             -- state 2: the answer's ids and codes only; at most 32,768 bytes (a 1,000-item batch is 17,014)
    CONSTRAINT perennial_caller_commands_pkey PRIMARY KEY (command_id),
    CONSTRAINT perennial_caller_commands_kind_known CHECK (kind BETWEEN 1 AND 8),
    CONSTRAINT perennial_caller_commands_shape_by_state CHECK (
        (state = 1 AND payload IS NOT NULL AND applied_at IS NULL AND answer IS NULL AND answer_detail IS NULL)
        OR (state = 2 AND payload IS NULL AND applied_at IS NOT NULL AND answer IS NOT NULL)
    ),
    CONSTRAINT perennial_caller_commands_detail_length CHECK (octet_length(answer_detail) <= 32768),
    -- the payload wraps the call's input with its options and ids
    CONSTRAINT perennial_caller_commands_payload_length CHECK (octet_length(payload) <= 268435456)
) WITH (fillfactor = 90, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
-- The relay takes queued commands oldest first (FOR UPDATE SKIP LOCKED, bounded batches). It passes over a caller's
-- transaction while another relay holds its oldest queued command, so the commands of one transaction are applied in
-- the order of the calls. By the CHECK, applied_at IS NULL holds exactly in state 1.
CREATE INDEX perennial_caller_commands_queued ON perennial_caller_commands (queued_at) WHERE applied_at IS NULL;
-- The sweep deletes applied commands past the answer window, oldest first, in bounded batches.
CREATE INDEX perennial_caller_commands_applied ON perennial_caller_commands (applied_at) WHERE applied_at IS NOT NULL;
-- The refused calls of a recent window, newest first, for the health report and the live check. Only a refusal
-- (answer 3) has an entry, so an applied call writes none here, and the read passes no applied call.
CREATE INDEX perennial_caller_commands_refused ON perennial_caller_commands (applied_at) WHERE answer = 3;

-- One operator command that changed a state or created a rerun. The command's transaction inserts it after its
-- compare-and-swap, under the locks that the command already holds, so the row commits exactly when the command did.
-- the same commands from a run are rows here too, with the issuing run: a recorded command of a durable function run
-- (issued_by_run_id and issued_by_step_seq; the command id is made by the engine from the run id and the step number,
-- so a lost frontier made again writes no second effect) or a call of a task body's no-wait app (issued_by_run_id:
-- the task run; its command id is the client's, with its lost reply and repeat). A repeat of the same command id
-- finds the row by primary key and answers AlreadyApplied with the stored answer; a found row with another kind or
-- subject is a defect (the client never reuses an id) and crashes loud. A command that changes nothing writes no row.
-- Not partitioned: the sweep deletes rows older than request_record_days, oldest first, in bounded batches, and
-- raises its row of perennial_sweep_marks.
CREATE TABLE perennial_operator_commands (
    command_id uuid NOT NULL,             -- client-minted uuid
    subject_id uuid NULL,                 -- kinds 1-6, 11, 12: the workflow run; kinds 9, 10: the task run
    issued_by_run_id uuid NULL,           -- NULL: an operator (an app call); a durable function run (with
                                          -- issued_by_step_seq): a recorded command; a task run (no step): a call of
                                          -- its body's no-wait app
    applied_at timestamptz NOT NULL,
    subject_number integer NULL,          -- kinds 13 to 16: the worker id (13) or the schedule name id (14 to 16);
                                          -- the queue id (17, 18), the run limit id (19), the schedule name id (20,
                                          -- 7, 8), the task name id (21, 22)
    issued_by_step_seq integer NULL,      -- a recorded command: its step (step kind 7) in the issuing run
    kind smallint NOT NULL,               -- 1 pause, 2 resume, 3 unblock, 4 fail, 5 workflow run cancel, 6 version
                                          -- move, 7 schedule change, 8 schedule remove, 9 task run cancel, 10 rerun
                                          -- of a task run, 11 end request, 12 rerun of a workflow run, 13 worker
                                          -- drain request, 14 schedule pause, 15 schedule resume, 16 schedule
                                          -- fire_slot; 17 queue pause, 18 queue resume, 19 run limit change of
                                          -- max_open, 20 schedule create, 21 a task runs alone, 22 a task shares a
                                          -- process again. no gap (the cleanup)
    answer smallint NOT NULL,             -- the closed answer, by kind: 1 applied (the compare-and-swap changed the
                                          -- state; a task run cancel of a waiting, claimed or parked task run; a end
                                          -- request recorded), 2 stop requested (a task run cancel of a running task
                                          -- run), 3 a run created (answer_detail names the new task run or workflow
                                          -- run: a rerun, a fire_slot). Answer 4 is retired, not reused
    answer_detail bytea NULL,             -- the answer's ids and codes only; at most 1,024 bytes
    operator_reason text NOT NULL,        -- 1 to 1,024 bytes
    CONSTRAINT perennial_operator_commands_pkey PRIMARY KEY (command_id),
    CONSTRAINT perennial_operator_commands_answer_by_kind CHECK (
        (kind BETWEEN 1 AND 5 AND answer = 1)
        OR (kind = 9 AND answer IN (1, 2))
        OR (kind IN (10, 12, 16) AND answer = 3 AND answer_detail IS NOT NULL)
        OR (kind IN (6, 7, 8, 11, 13, 14, 15, 17, 18, 19, 20, 21, 22) AND answer = 1)
    ),
    -- a step only with an issuing run; a command from a run names a run subject (a task run cancel, a workflow run
    -- command), never a worker, a schedule, a queue or a limit
    CONSTRAINT perennial_operator_commands_issuer CHECK (
        (issued_by_step_seq IS NULL OR issued_by_run_id IS NOT NULL)
        AND (issued_by_run_id IS NULL OR kind IN (1, 2, 3, 4, 5, 6, 9, 11))
    ),
    -- a worker or a schedule is named by its integer id; every other subject by its uuid; a queue, a run limit, a
    -- schedule and a task name of kinds 17 to 22, 7 and 8 by their integer ids
    CONSTRAINT perennial_operator_commands_subject_by_kind CHECK (
        (kind IN (7, 8) OR kind BETWEEN 13 AND 22) = (subject_number IS NOT NULL)
        AND (kind IN (7, 8) OR kind BETWEEN 13 AND 22) = (subject_id IS NULL)
    ),
    CONSTRAINT perennial_operator_commands_detail_length CHECK (octet_length(answer_detail) <= 1024),
    CONSTRAINT perennial_operator_commands_reason_length CHECK (octet_length(operator_reason) BETWEEN 1 AND 1024)
) WITH (fillfactor = 100, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
-- The sweep deletes rows past request_record_days, oldest first, in bounded batches.
CREATE INDEX perennial_operator_commands_applied ON perennial_operator_commands (applied_at);

------------------------------------------------------------------------------------------------------------------------
-- Child process incidents: one event per unexplained shared child process death
------------------------------------------------------------------------------------------------------------------------

-- One incident: a shared child process died with 2 or more seat occupants in it and named no certain culprit. Each
-- seat occupant in it is a suspect. suspects lists the task runs and workflow runs that died in it, grouped by task
-- name (attempts) and by workflow name + version (wake-ups): per group the task_name_id or workflow_version_id, the
-- count, already_suspects (the occupants of the group whose run was a suspect before this death: suspect count 1) and
-- the ids. The culprit search itself stays internal. the insert writes its feed event (kind 9) in the same statement.
-- Retention: the sweep deletes rows older than the declared incident record window (incident_record_days), oldest
-- first, in bounded batches by the time index.
CREATE TABLE perennial_child_process_incidents (
    incident_id bigint NOT NULL,          -- from perennial_child_process_incident_id
    at timestamptz NOT NULL,
    worker_id integer NOT NULL,           -- the worker that saw the death and sent each suspect solo to ISOLATED
    exit_value integer NULL,              -- exit_kind 1: the signal number; exit_kind 2, 3: the exit code
    execution_mode smallint NOT NULL,     -- the mode of the child process that died: 2 shared async, 3 shared thread
    exit_kind smallint NOT NULL,          -- how the child process that died ended: 1 an OS signal, 2 the core stopped
                                          -- (exit 80), 3 another exit code, 4 a protocol violation (the list that
                                          -- task run ends, superseded attempts and wake-up records use, their code 5,
                                          -- not seen, never names a death that opens an incident)
    suspect_count smallint NOT NULL,      -- the seat occupants that died in the child process
    suspects bytea NOT NULL,              -- the task runs and workflow runs that died in it, grouped, each group with
                                          -- already_suspects (encoded by the core; ids, codes, counts)
    CONSTRAINT perennial_child_process_incidents_pkey PRIMARY KEY (incident_id),
    CONSTRAINT perennial_child_process_incidents_mode_shared CHECK (execution_mode IN (2, 3)),
    CONSTRAINT perennial_child_process_incidents_exit_shape CHECK (
        exit_kind IN (1, 2, 3, 4) AND (exit_kind = 4) = (exit_value IS NULL)
    ),
    -- Bounds: a shared child process holds at most 1,000 seat occupants. An unexplained death needs 2 or more: a lone
    -- seat occupant in a fresh child process is a certain culprit.
    CONSTRAINT perennial_child_process_incidents_suspect_bounds CHECK (suspect_count BETWEEN 2 AND 1000),
    CONSTRAINT perennial_child_process_incidents_suspects_length CHECK (octet_length(suspects) BETWEEN 1 AND 65536)
) WITH (fillfactor = 100);
CREATE INDEX perennial_child_process_incidents_at ON perennial_child_process_incidents (at);

------------------------------------------------------------------------------------------------------------------------
-- Monitoring, schedule state, and notice outbox
------------------------------------------------------------------------------------------------------------------------

-- One snapshot of one worker process. typed columns only. a snapshot states facts of the worker in closed codes,
-- counts with units in their names, and bounded typed lists. The queues, their priorities and permit caps, and the
-- cluster settings are registry rows, so a snapshot does not copy them. Not on a hot path: one insert per snapshot
-- interval per worker; no statement updates a snapshot; the worker-state retention statement deletes the rows older
-- than its cutoff (worker_snapshot_days). A list holds its first MONITORING_LIST_CAP items
-- (64 here) and its total count. The child process list has one element per child process, in parallel arrays: its
-- pid, its execution mode, its state (1 serving, 2 draining with stuck seat occupants, 3 killed with its exit not
-- seen, 4 closing with healthy occupants), its seat occupants and its stuck seat occupants. The drain clock list has
-- one element per draining child process (state 2), in the order of the child process list: when its drain clock
-- started and its deadline (the worker kills the child then at the latest). No primary key constraint: the unique
-- index perennial_worker_states_identity is the identity.
CREATE TABLE perennial_worker_states (
    worker_id integer NOT NULL,           -- perennial_workers.worker_id
    snapshot_at timestamptz NOT NULL,
    worker_started_at timestamptz NOT NULL,
    memory_bytes bigint NULL,             -- the resident memory of the worker process; NULL: not measured
    children_memory_bytes bigint NULL,    -- the resident memory of its child processes; NULL: not measured
    pid integer NOT NULL,
    cpu_millicores integer NULL,          -- CPU use since the last snapshot, 1,000 per core; NULL: not measured
    children_cpu_millicores integer NULL, -- the CPU use of its child processes together; NULL: not measured
    attempts_running integer NOT NULL,    -- begun attempts on its seats
    attempts_claimed integer NOT NULL,    -- claimed attempts not begun yet
    wake_ups_running integer NOT NULL,    -- wake-ups on its seats
    seats_isolated integer NOT NULL,      -- seats of each execution mode that the worker declared
    seats_shared_async integer NOT NULL,
    seats_shared_thread integer NOT NULL,
    seats_down integer NOT NULL,          -- seats out of service (a seat defect, a draining child process)
    child_process_count integer NOT NULL, -- the total of the child process list
    tasks_without_body_count integer NOT NULL, -- the total of tasks_without_body
    telemetry_state smallint NOT NULL,    -- the metrics endpoint: 1 off, 2 binding, 3 serving, 4 down
    handler_child_state smallint NOT NULL, -- the handler child process of the event handlers: 1 off, 2 starting, 3 up,
                                           -- 4 down
    queue_ids smallint[] NOT NULL,        -- the queues that it serves (perennial_queues)
    child_pids integer[] NOT NULL,        -- the child process list, by position (at most MONITORING_LIST_CAP)
    child_modes smallint[] NOT NULL,      -- 2 shared async, 3 shared thread (1 isolated)
    child_states smallint[] NOT NULL,     -- 1 serving, 2 draining, 3 killed exit not seen, 4 closing
    child_occupants smallint[] NOT NULL,  -- seat occupants in it
    child_stuck smallint[] NOT NULL,      -- stuck seat occupants in it
    child_drain_started_at timestamptz[] NOT NULL, -- one per draining child process (state 2), in list order: when
                                                   -- its drain clock started
    child_drain_deadline timestamptz[] NOT NULL,   -- the same children: when the worker kills it at the latest
    tasks_without_body integer[] NOT NULL, -- the task names whose entries it claimed and released since its start
                                           -- because it registered no body for them (the health read lists their
                                           -- names), at most MONITORING_LIST_CAP
    hostname text NOT NULL,
    profile_name text NULL,               -- the name of the worker, a free text with no control character (the check
                                          -- and the start of the worker refuse one); NULL: none
    app_databases_without_listen text[] NOT NULL, -- the app databases whose relay should listen and has no LISTEN now:
                                                  -- it polls (at most MAX_APP_DATABASES)
    app_databases_without_listen_since timestamptz[] NOT NULL, -- the same databases: since when the relay has no LISTEN
                                                               -- (the start of the worker, or the lost connection)
    CONSTRAINT perennial_worker_states_counts CHECK (
        attempts_running >= 0 AND attempts_claimed >= 0 AND wake_ups_running >= 0
        AND seats_isolated >= 0 AND seats_shared_async >= 0 AND seats_shared_thread >= 0 AND seats_down >= 0
        AND child_process_count >= 0 AND tasks_without_body_count >= 0
        AND (memory_bytes IS NULL OR memory_bytes >= 0) AND (children_memory_bytes IS NULL OR children_memory_bytes >= 0)
        AND (cpu_millicores IS NULL OR cpu_millicores >= 0)
        AND (children_cpu_millicores IS NULL OR children_cpu_millicores >= 0)
    ),
    CONSTRAINT perennial_worker_states_telemetry_known CHECK (telemetry_state BETWEEN 1 AND 4),
    CONSTRAINT perennial_worker_states_handler_child_known CHECK (handler_child_state BETWEEN 1 AND 4),
    CONSTRAINT perennial_worker_states_names CHECK (
        octet_length(hostname) BETWEEN 1 AND 255
        AND (profile_name IS NULL OR octet_length(profile_name) BETWEEN 1 AND 255)
    ),
    -- the lists: one dimension from 1 or empty, no NULL element, at most MONITORING_LIST_CAP elements, each list at
    -- most its total
    CONSTRAINT perennial_worker_states_queues_list CHECK (
        array_ndims(queue_ids) IS NOT DISTINCT FROM (CASE WHEN cardinality(queue_ids) = 0 THEN NULL ELSE 1 END)
        AND cardinality(queue_ids) <= 100 AND array_position(queue_ids, NULL) IS NULL
    ),
    CONSTRAINT perennial_worker_states_tasks_without_body_list CHECK (
        array_ndims(tasks_without_body) IS NOT DISTINCT FROM
            (CASE WHEN cardinality(tasks_without_body) = 0 THEN NULL ELSE 1 END)
        AND cardinality(tasks_without_body) <= 64 AND cardinality(tasks_without_body) <= tasks_without_body_count
        AND array_position(tasks_without_body, NULL) IS NULL
    ),
    CONSTRAINT perennial_worker_states_app_databases_list CHECK (
        array_ndims(app_databases_without_listen) IS NOT DISTINCT FROM
            (CASE WHEN cardinality(app_databases_without_listen) = 0 THEN NULL ELSE 1 END)
        AND cardinality(app_databases_without_listen) <= 64 AND array_position(app_databases_without_listen, NULL) IS NULL
        AND array_ndims(app_databases_without_listen_since) IS NOT DISTINCT FROM
            (CASE WHEN cardinality(app_databases_without_listen_since) = 0 THEN NULL ELSE 1 END)
        AND cardinality(app_databases_without_listen_since) = cardinality(app_databases_without_listen)
        AND array_position(app_databases_without_listen_since, NULL) IS NULL
    ),
    CONSTRAINT perennial_worker_states_child_list CHECK (
        array_ndims(child_pids) IS NOT DISTINCT FROM (CASE WHEN cardinality(child_pids) = 0 THEN NULL ELSE 1 END)
        AND cardinality(child_pids) <= 64 AND cardinality(child_pids) <= child_process_count
        AND cardinality(child_modes) = cardinality(child_pids) AND cardinality(child_states) = cardinality(child_pids)
        AND cardinality(child_occupants) = cardinality(child_pids) AND cardinality(child_stuck) = cardinality(child_pids)
        AND array_position(child_pids, NULL) IS NULL AND array_position(child_modes, NULL) IS NULL
        AND array_position(child_states, NULL) IS NULL AND array_position(child_occupants, NULL) IS NULL
        AND array_position(child_stuck, NULL) IS NULL
        AND child_modes OPERATOR(pg_catalog.<@) ARRAY[1, 2, 3]::smallint[]
        AND child_states OPERATOR(pg_catalog.<@) ARRAY[1, 2, 3, 4]::smallint[]
        AND 0 <= ALL (child_occupants) AND 1000 >= ALL (child_occupants) AND 0 <= ALL (child_stuck)
    ),
    -- the drain clocks: one dimension from 1 or empty, no NULL element, one per child process in state 2
    CONSTRAINT perennial_worker_states_child_drain_clocks CHECK (
        array_ndims(child_drain_started_at) IS NOT DISTINCT FROM
            (CASE WHEN cardinality(child_drain_started_at) = 0 THEN NULL ELSE 1 END)
        AND array_ndims(child_drain_deadline) IS NOT DISTINCT FROM
            (CASE WHEN cardinality(child_drain_deadline) = 0 THEN NULL ELSE 1 END)
        AND cardinality(child_drain_started_at) = cardinality(array_positions(child_states, 2::smallint))
        AND cardinality(child_drain_deadline) = cardinality(child_drain_started_at)
        AND array_position(child_drain_started_at, NULL) IS NULL
        AND array_position(child_drain_deadline, NULL) IS NULL
    )
);
-- The row identity: the latest snapshot per worker, the latest of one worker, the history of one worker, and the
-- retention statement's delete by key. A unique index, not a constraint, because a constraint index cannot hold the
-- DESC order that the skip scan reads.
CREATE UNIQUE INDEX perennial_worker_states_identity ON perennial_worker_states USING btree (worker_id, snapshot_at DESC);
-- The retention statement (the pick of snapshot_at < cutoff).
CREATE INDEX perennial_worker_states_snapshot_at ON perennial_worker_states USING btree (snapshot_at);

-- skipped_since_fire counts the fire times skipped since the last fire that made a run or was refused (the catch-up
-- bound, a pause); the next fire writes it into its run (skipped_before) or into its refused-fire row, and sets it to
-- 0. resumed_at is the time of the last resume; a fire never fires a fire time before it (each such fire time counts
-- as skipped), so a resume that comes when no fire ran during the pause starts no backlog. the state row is the first
-- row of every fire, pause, resume, fire_slot, create, change and remove of its schedule. keyed by schedule_name_id,
-- as every other schedule table; the pause is a state of this row: pause sets firing_state 2 with the pause facts,
-- resume sets 1 and resumed_at, each under the row lock with its operator command row (kinds 14 and 15). The fire
-- locks the row FOR UPDATE as its first row and reads firing_state from the locked version (a row that another
-- transaction changed is read again in its newest version after the wait), so a pause that committed while the fire
-- waited is seen ( needed a second statement for the separate pause row). The row of a code schedule outlives its
-- definition: a registration that does not list the schedule deletes the definition only, so the pause (a fact of the
-- operator, not of the definition) and the counts are there when a later one lists it again. A row with no definition
-- never fires. At most one row for each schedule name.
CREATE TABLE perennial_schedule_state (
    schedule_name_id integer NOT NULL,    -- perennial_schedule_names
    next_fire_at timestamptz NOT NULL,
    last_fire_at timestamptz NULL,
    resumed_at timestamptz NULL,          -- the last resume; NULL: never resumed
    paused_at timestamptz NULL,           -- firing state 2: when the pause applied
    last_fire_subject_id uuid NULL,       -- the task run or workflow run that the last fire created (its fixed fire
                                          -- id, from the schedule name and the fire time;: also for a workflow
                                          -- target, with no idempotency key)
    pause_command_id uuid NULL,           -- firing state 2: the operator command row of the pause (kind 14)
    fire_count integer NOT NULL,
    skipped_since_fire integer NOT NULL,  -- fire times skipped since the last fire
    firing_state smallint NOT NULL,       -- 1 firing, 2 paused
    config_hash bytea NOT NULL,
    updated_at timestamptz NOT NULL,
    fire_deferred boolean NOT NULL,       -- the fire at next_fire_at was deferred: its id range is not open yet. It is
                                          -- tried again until it fires, is refused, or the schedule changes
    CONSTRAINT perennial_schedule_state_pkey PRIMARY KEY (schedule_name_id),
    CONSTRAINT perennial_schedule_state_fire_count_nonnegative CHECK (fire_count >= 0),
    CONSTRAINT perennial_schedule_state_last_fire_fields CHECK (
        (last_fire_at IS NULL) = (last_fire_subject_id IS NULL) AND (last_fire_at IS NULL) = (fire_count = 0)
    ),
    CONSTRAINT perennial_schedule_state_config_hash_length CHECK (octet_length(config_hash) = 32),
    CONSTRAINT perennial_schedule_state_skipped_nonnegative CHECK (skipped_since_fire >= 0),
    -- the pause facts exactly in firing state 2
    CONSTRAINT perennial_schedule_state_pause_by_state CHECK (
        firing_state IN (1, 2) AND (firing_state = 2) = (paused_at IS NOT NULL)
        AND (firing_state = 2) = (pause_command_id IS NOT NULL)
    )
);
-- the due scan of a scheduler tick: the state rows by next_fire_at, at most MAX_DUE_SCAN_BATCH rows per read (a fire changes
-- next_fire_at, so the fire's update is not HOT: one index entry per fire).
CREATE INDEX perennial_schedule_state_due ON perennial_schedule_state (next_fire_at, schedule_name_id);

-- one refused fire: a fire of the scheduler that made no run. It is the one record of that fire (a fire that made a
-- run is that run, origin 2); its insert writes the feed event ScheduleFireRefusedEvent (kind 10) in the same
-- statement. The fire's transaction writes it under the schedule's state row lock; the scheduler never fires a
-- refused fire time again, so the key is the schedule and the fire time. A fire_slot that is refused answers
-- its caller and writes no row. The sweep deletes a row older than SCHEDULE_REFUSAL_KEEP_DAYS, oldest first, in bounded
-- batches by the time index.
CREATE TABLE perennial_schedule_fire_refusals (
    fire_time timestamptz NOT NULL,
    refused_at timestamptz NOT NULL,
    schedule_name_id integer NOT NULL,
    skipped_before integer NOT NULL,      -- fire times skipped since the previous fire (catch-up bound, pause, a fire
                                          -- time before the last resume)
    refusal_cause smallint NOT NULL,      -- 1 id range closed, 2 RUN_LIMIT_FULL, 3 queue not served for the task's
                                          -- mode, 4 value over the registered limit, 5 FIRE_TIME_TAKEN_BY_ANOTHER_RUN,
                                          -- 6 LIMIT_KEY_INVALID, 7 STORED_INPUT_UNREADABLE,
                                          -- 8 TARGET_IS_NOT_A_QUEUED_TASK (a database step task now)
    CONSTRAINT perennial_schedule_fire_refusals_pkey PRIMARY KEY (schedule_name_id, fire_time),
    CONSTRAINT perennial_schedule_fire_refusals_shape CHECK (refusal_cause BETWEEN 1 AND 8 AND skipped_before >= 0)
) WITH (fillfactor = 100);
CREATE INDEX perennial_schedule_fire_refusals_refused_at ON perennial_schedule_fire_refusals (refused_at);

CREATE SEQUENCE perennial_notice_outbox_id AS bigint NO CYCLE;
CREATE UNLOGGED TABLE perennial_notice_outbox (
    id bigint NOT NULL,
    channel text NOT NULL,
    payload text NOT NULL,
    CONSTRAINT perennial_notice_outbox_pkey PRIMARY KEY (id)
);
CREATE UNLOGGED TABLE perennial_notice_overflow (
    channel text NOT NULL
);

------------------------------------------------------------------------------------------------------------------------
-- references between registry tables (rule of this file). Each referencing row is written by a registration, a
-- create, an operator command, the partition manager or a refused fire, never by a hot path; no referenced row is
-- ever deleted (registry rows are kept: task names, versions, workflows, queues, run limits, schedule names,
-- retention classes, claim routes, task options, workers, permit pools), so no check runs at a delete and the
-- referencing columns need no index. An update that does not change a referencing column (a claim's permit stripe
-- update, a fire's state row update, a beat) runs no check.
------------------------------------------------------------------------------------------------------------------------

ALTER TABLE perennial_task_names
    ADD CONSTRAINT perennial_task_names_options_fkey FOREIGN KEY (options_id) REFERENCES perennial_task_options,
    ADD CONSTRAINT perennial_task_names_registered_by_fkey FOREIGN KEY (registered_by) REFERENCES perennial_workers,
    ADD CONSTRAINT perennial_task_names_run_limit_fkey FOREIGN KEY (run_limit_id, run_limit_scope)
        REFERENCES perennial_run_limits (run_limit_id, scope),
    ADD CONSTRAINT perennial_task_names_queue_fkey FOREIGN KEY (queue_id) REFERENCES perennial_queues,
    ADD CONSTRAINT perennial_task_names_retention_class_fkey FOREIGN KEY (retention_class_id)
        REFERENCES perennial_retention_classes;
ALTER TABLE perennial_workflow_versions
    ADD CONSTRAINT perennial_workflow_versions_workflow_fkey FOREIGN KEY (workflow_id) REFERENCES perennial_workflows,
    ADD CONSTRAINT perennial_workflow_versions_run_limit_fkey FOREIGN KEY (run_limit_id, run_limit_scope)
        REFERENCES perennial_run_limits (run_limit_id, scope),
    ADD CONSTRAINT perennial_workflow_versions_queue_fkey FOREIGN KEY (wake_up_queue_id) REFERENCES perennial_queues,
    ADD CONSTRAINT perennial_workflow_versions_retention_class_fkey FOREIGN KEY (retention_class_id)
        REFERENCES perennial_retention_classes;
ALTER TABLE perennial_hook_targets
    ADD CONSTRAINT perennial_hook_targets_task_fkey FOREIGN KEY (task_name_id) REFERENCES perennial_task_names,
    ADD CONSTRAINT perennial_hook_targets_version_fkey FOREIGN KEY (workflow_version_id)
        REFERENCES perennial_workflow_versions;
ALTER TABLE perennial_workflow_version_waits
    ADD CONSTRAINT perennial_workflow_version_waits_version_fkey FOREIGN KEY (workflow_version_id)
        REFERENCES perennial_workflow_versions;
ALTER TABLE perennial_worker_workflow_versions
    ADD CONSTRAINT perennial_worker_workflow_versions_version_fkey FOREIGN KEY (workflow_version_id)
        REFERENCES perennial_workflow_versions,
    ADD CONSTRAINT perennial_worker_workflow_versions_worker_fkey FOREIGN KEY (worker_id) REFERENCES perennial_workers;
ALTER TABLE perennial_claim_routes
    ADD CONSTRAINT perennial_claim_routes_queue_fkey FOREIGN KEY (queue_id) REFERENCES perennial_queues,
    ADD CONSTRAINT perennial_claim_routes_version_fkey FOREIGN KEY (workflow_version_id)
        REFERENCES perennial_workflow_versions;
-- a new (route, priority) pair is rare (a process cache holds the pairs), and its check reads one claim route row
ALTER TABLE perennial_route_priorities
    ADD CONSTRAINT perennial_route_priorities_route_fkey FOREIGN KEY (route_id) REFERENCES perennial_claim_routes;
ALTER TABLE perennial_signal_names
    ADD CONSTRAINT perennial_signal_names_workflow_fkey FOREIGN KEY (workflow_id) REFERENCES perennial_workflows;
ALTER TABLE perennial_value_names
    ADD CONSTRAINT perennial_value_names_workflow_fkey FOREIGN KEY (workflow_id) REFERENCES perennial_workflows,
    ADD CONSTRAINT perennial_value_names_task_fkey FOREIGN KEY (task_name_id) REFERENCES perennial_task_names;
ALTER TABLE perennial_schedule_definitions
    ADD CONSTRAINT perennial_schedule_definitions_name_fkey FOREIGN KEY (schedule_name_id)
        REFERENCES perennial_schedule_names,
    ADD CONSTRAINT perennial_schedule_definitions_task_fkey FOREIGN KEY (task_name_id) REFERENCES perennial_task_names,
    ADD CONSTRAINT perennial_schedule_definitions_workflow_fkey FOREIGN KEY (workflow_id) REFERENCES perennial_workflows,
    ADD CONSTRAINT perennial_schedule_definitions_class_fkey FOREIGN KEY (retention_class_id)
        REFERENCES perennial_retention_classes;
ALTER TABLE perennial_schedule_sets
    ADD CONSTRAINT perennial_schedule_sets_registered_by_fkey FOREIGN KEY (registered_by) REFERENCES perennial_workers;
ALTER TABLE perennial_schedule_state
    ADD CONSTRAINT perennial_schedule_state_name_fkey FOREIGN KEY (schedule_name_id) REFERENCES perennial_schedule_names;
ALTER TABLE perennial_schedule_fire_refusals
    ADD CONSTRAINT perennial_schedule_fire_refusals_name_fkey FOREIGN KEY (schedule_name_id)
        REFERENCES perennial_schedule_names;
ALTER TABLE perennial_queue_permit_pools
    ADD CONSTRAINT perennial_queue_permit_pools_queue_fkey FOREIGN KEY (queue_id) REFERENCES perennial_queues;
ALTER TABLE perennial_queue_permit_stripes
    ADD CONSTRAINT perennial_queue_permit_stripes_pool_fkey FOREIGN KEY (pool_id) REFERENCES perennial_queue_permit_pools;
ALTER TABLE perennial_queue_pauses
    ADD CONSTRAINT perennial_queue_pauses_queue_fkey FOREIGN KEY (queue_id) REFERENCES perennial_queues;
ALTER TABLE perennial_run_limit_growths
    ADD CONSTRAINT perennial_run_limit_growths_limit_fkey FOREIGN KEY (run_limit_id) REFERENCES perennial_run_limits;
ALTER TABLE perennial_cluster_settings
    ADD CONSTRAINT perennial_cluster_settings_registered_by_fkey FOREIGN KEY (registered_by) REFERENCES perennial_workers;
ALTER TABLE perennial_partition_ranges
    ADD CONSTRAINT perennial_partition_ranges_class_fkey FOREIGN KEY (retention_class_id)
        REFERENCES perennial_retention_classes;

------------------------------------------------------------------------------------------------------------------------
-- Helpers
------------------------------------------------------------------------------------------------------------------------

-- the database clock of every Perennial statement. Production bodies: SQL functions of one SELECT with no FROM and no
-- sub-select, so the planner inlines them; a plan reads "now" and "clock_timestamp" as before (every generic plan of
-- the check is the same text). statement_timeout, lock_timeout and idle_in_transaction_session_timeout stay on the
-- real clock: they are not domain timers. The test runtime (never in production) replaces both bodies with the real
-- time plus the offset of its one-row table perennial_test_clock (offset_by interval NOT NULL CHECK (offset_by >=
-- interval '0')); its advance only raises the offset. The marker of a test schema is the comment "Perennial test
-- runtime schema" on the schema perennial, set by the test runtime before it installs: the test runtime refuses a
-- database whose schema perennial has relations and no such comment (a production schema), and drops a schema that has
-- the comment when no runtime holds the database.
CREATE FUNCTION perennial_now() RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE AS 'SELECT pg_catalog.now()';
CREATE FUNCTION perennial_clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE PARALLEL SAFE
    AS 'SELECT pg_catalog.clock_timestamp()';

-- Pure-SQL 48-bit UTC millisecond extractor for boundary UUIDs (v0), client UUID v7, and engine UUID v8.
-- PostgreSQL 16 and 17 have no UUID timestamp extractor, and PostgreSQL 18's uuid_extract_timestamp returns NULL
-- for the v0 boundary UUIDs and v8 engine UUIDs, so this form holds on every supported server (16 to 18).
CREATE FUNCTION perennial_uuid_time(p_id uuid) RETURNS timestamptz
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$
    SELECT pg_catalog.to_timestamp(
        (  (pg_catalog.get_byte(b, 0)::bigint << 40)
         | (pg_catalog.get_byte(b, 1)::bigint << 32)
         | (pg_catalog.get_byte(b, 2)::bigint << 24)
         | (pg_catalog.get_byte(b, 3)::bigint << 16)
         | (pg_catalog.get_byte(b, 4)::bigint << 8)
         |  pg_catalog.get_byte(b, 5)::bigint
        )::double precision / 1000.0::double precision
    )
    FROM (SELECT pg_catalog.uuid_send(p_id) AS b) s
    $$;

-- The second key of the workflow run lock: pg_advisory_xact_lock(1213354823,
-- perennial_workflow_run_lock_key(workflow_run_id)). 1213354823 is 0x48525347 ("HRSG"), the Perennial namespace of the
-- two-integer advisory lock form.
CREATE FUNCTION perennial_workflow_run_lock_key(p_workflow_run_id uuid) RETURNS integer
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$ SELECT pg_catalog.hashtext(p_workflow_run_id::text) $$;

-- the second key of the limit key lock: pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(run_limit_id,
-- key_digest)). Two keys that share a hash share a lock: more waits, never a wrong result.
CREATE FUNCTION perennial_run_limit_lock_key(p_run_limit_id integer, p_key_digest uuid) RETURNS integer
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$ SELECT pg_catalog.hashtext(p_run_limit_id::text || '|' || p_key_digest::text) $$;

-- one cycle of run limits with an edge that is not tree-safe, or NULL. Limit A has an edge to limit B when a
-- definition that names limit A reaches a definition that names limit B over one or more wait edges
-- (perennial_workflow_version_waits), through any definitions; the edge is tree-safe when limit B has scope 3 (the
-- creating run) and every wait edge of every path that makes it is of kind 1. the registration writes kind 1 for
-- step_definitions and kind 2 for observed_definitions. A registration reads it under the registry order lock, after
-- it wrote its rows, and refuses a result that is not NULL
-- (RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD). The recursion is finite: reach is
-- a set of (limit, definition, flag) rows and lreach of (limit, limit) rows, with UNION. It reads registry rows only.
-- it follows the edges of the source versions only, the versions whose runs can make a wait now: the versions that a
-- worker serves (a row of perennial_worker_workflow_versions, kept to the worker's stop or reap). A worker takes only the
-- wake-ups of the versions that it serves, and a run creates runs and waits only in its wake-ups. The newest version of
-- a workflow that no worker serves is no source: a removed workflow refuses no later build.
-- A run of any other version makes no new wait: it holds what it holds until a worker serves its version again (that
-- registration runs this check with the version as a source) or until its deadline or a cancel ends it. An edge
-- reaches target definitions, whose limits count; the edges of a target count only when it is a source too. An edge
-- of kind 1 to a workflow reaches each version at or above its lowest_target_version (a run of the source creates
-- runs of those only); an edge of kind 2 reaches every version (an observed run can be of any version). The sources
-- change only at a registration (under this lock), at a reap (a reaped worker's claims are released, so its versions
-- make no new wait) and at the own stop of a worker (it holds no claim then), and the reach of an edge only grows, so a
-- start in flight across a registration cannot bring back a cycle.
CREATE FUNCTION perennial_limit_wait_cycle() RETURNS text LANGUAGE sql STABLE SET search_path = perennial, pg_temp AS $$
WITH RECURSIVE
sources AS (
    SELECT DISTINCT workflow_version_id FROM perennial_worker_workflow_versions),
defs AS (
    SELECT 1 AS dk, task_name_id AS did, run_limit_id, run_limit_scope FROM perennial_task_names
    UNION ALL
    SELECT 2, workflow_version_id, run_limit_id, run_limit_scope FROM perennial_workflow_versions),
edges AS (
    SELECT 2 AS fk, w.workflow_version_id AS fid, 1 AS tk, w.target_id AS tid, w.edge_kind
    FROM perennial_workflow_version_waits w JOIN sources s ON s.workflow_version_id = w.workflow_version_id
    WHERE w.target_kind = 1
    UNION ALL
    SELECT 2, w.workflow_version_id, 2, t.workflow_version_id, w.edge_kind
    FROM perennial_workflow_version_waits w JOIN sources s ON s.workflow_version_id = w.workflow_version_id
    JOIN perennial_workflow_versions t ON t.workflow_id = w.target_id AND t.version >= w.lowest_target_version
    WHERE w.target_kind = 2 AND w.edge_kind = 1
    UNION ALL
    SELECT 2, w.workflow_version_id, 2, t.workflow_version_id, w.edge_kind
    FROM perennial_workflow_version_waits w JOIN sources s ON s.workflow_version_id = w.workflow_version_id
    JOIN perennial_workflow_versions t ON t.workflow_id = w.target_id
    WHERE w.target_kind = 2 AND w.edge_kind = 2),
reach AS (
    SELECT d.run_limit_id AS from_limit, e.tk, e.tid, (e.edge_kind = 1) AS all_create
    FROM defs d JOIN edges e ON e.fk = d.dk AND e.fid = d.did WHERE d.run_limit_id IS NOT NULL
    UNION
    SELECT r.from_limit, e.tk, e.tid, (r.all_create AND e.edge_kind = 1)
    FROM reach r JOIN edges e ON e.fk = r.tk AND e.fid = r.tid),
limit_edges AS (
    SELECT r.from_limit AS a, d.run_limit_id AS b, bool_and(r.all_create AND d.run_limit_scope = 3) AS safe
    FROM reach r JOIN defs d ON d.dk = r.tk AND d.did = r.tid
    WHERE d.run_limit_id IS NOT NULL GROUP BY 1, 2),
lreach AS (
    SELECT b AS start_limit, b AS node FROM limit_edges WHERE NOT safe
    UNION
    SELECT l.start_limit, e.b FROM lreach l JOIN limit_edges e ON e.a = l.node)
SELECT string_agg(format('%s -> %s', la.name, lb.name), '; ' ORDER BY la.name, lb.name)
FROM limit_edges e JOIN lreach l ON l.start_limit = e.b AND l.node = e.a
JOIN perennial_run_limits la ON la.run_limit_id = e.a JOIN perennial_run_limits lb ON lb.run_limit_id = e.b
WHERE NOT e.safe
$$;

-- The rule of the admission of a creator into one id range, for perennial_id_range_admit and for a statement that has
-- one range only. It takes the id range lock of the range in shared mode, up to the end of the caller's transaction,
-- and then reads the state with a snapshot that is taken after the lock (a VOLATILE function runs each query with a
-- new snapshot in READ COMMITTED). It returns true when the range is open, and false when it is not open, when no
-- range has the id, and for NULL (no range holds the id of the run); the caller refuses the run on false.
-- At another isolation level every query of the transaction has the snapshot of its first one, so the read cannot see
-- a close that committed while the lock was awaited. There the rule also locks the row of the range: PostgreSQL then
-- fails the transaction with 40001 when the row changed after the snapshot. READ COMMITTED takes no row lock.
CREATE FUNCTION perennial_id_range_admit_one(p_range_id integer) RETURNS boolean
    LANGUAGE plpgsql VOLATILE
    SET search_path = perennial, pg_temp
    AS $$
BEGIN
    IF p_range_id IS NULL THEN
        RETURN false;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(1213354825, p_range_id);
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        PERFORM 1 FROM perennial_partition_ranges p WHERE p.range_id = p_range_id FOR SHARE;
    END IF;
    RETURN EXISTS (SELECT 1 FROM perennial_partition_ranges p WHERE p.range_id = p_range_id AND p.state = 1);
END $$;

-- Admission of a creator of new live work into id ranges: a send, a root workflow run start, a schedule fire, a
-- rerun; every call of a caller's transaction, for the range of its call id. It admits the creator
-- into each named range by perennial_id_range_admit_one, in ascending range_id order, and returns the ranges that are
-- not open; the caller refuses the ids in them. The locks are held to the end of the caller's transaction. the
-- close tries the lock in exclusive mode (pg_try_advisory_xact_lock) and never waits: while an admitted creator is
-- open the try answers false, the close writes nothing and the next close pass tries again, so no exclusive request
-- queues and no admission waits behind one; when the try succeeds, no creator of the range is open and none can
-- commit into it later.
CREATE FUNCTION perennial_id_range_admit(p_range_ids integer[]) RETURNS integer[]
    LANGUAGE plpgsql VOLATILE STRICT
    SET search_path = perennial, pg_temp
    AS $$
DECLARE
    v_range_id integer;
    v_not_open integer[] := '{}';
BEGIN
    FOR v_range_id IN SELECT DISTINCT r FROM unnest(p_range_ids) AS r ORDER BY r LOOP
        IF NOT perennial_id_range_admit_one(v_range_id) THEN
            v_not_open := v_not_open || v_range_id;
        END IF;
    END LOOP;
    RETURN v_not_open;
END $$;

-- The hold of one leaf for a transaction that reads the facts of a run by leaf name, in more than one statement. It
-- takes ACCESS SHARE on the leaf p_leaf up to the end of the caller's transaction and returns true, or returns false
-- when no table has that name: the id range was dropped, or its leaves were never made. The drop of an id range takes
-- ACCESS EXCLUSIVE on every leaf of the range in one transaction, so it waits for the holder, and no later statement of
-- the holder finds a leaf of the range gone. The drop takes the leaf of perennial_task_runs first, in a range of task runs
-- and in one of workflow runs: a caller holds that leaf before it holds or reads another leaf of the range. With another
-- leaf first, the caller and the drop can wait for each other.
-- While a drop is open the call waits for it, as the read of the leaf would, and then returns false.
CREATE FUNCTION perennial_hold_leaf(p_leaf text) RETURNS boolean
    LANGUAGE plpgsql VOLATILE STRICT
    SET search_path = perennial, pg_temp
    AS $$
BEGIN
    IF to_regclass(format('%I', p_leaf)) IS NULL THEN
        RETURN false;
    END IF;
    EXECUTE format('LOCK TABLE %I IN ACCESS SHARE MODE', p_leaf);
    RETURN true;
EXCEPTION WHEN undefined_table THEN
    -- the drop committed between the look at the catalog and the lock
    RETURN false;
END $$;

-- one sequencer transaction. The caller runs it alone in its transaction with synchronous_commit on and commits.
-- moved: -1 when another sequencer holds the lock (nothing written), -2 when the counter row does not exist yet
-- (nothing written: every group stays pending until the first registration seeds the row), else the count of moved
-- group rows. groups_left: 0, it took every group of its snapshot; 1, it reached a bound, and the next pass goes on; 2, a
-- pass over the whole table reached a bound among ids that this server has not given yet (groups that came with the dump of
-- another server), which only the next pass over the whole table finds. After 1 and 2 the caller runs the next one at once.
--
-- It takes whole writing transactions (all pending rows of an xact_id commit together, so one snapshot holds all or none
-- of them), oldest xact_id first: at most p_batch of them (FEED_SEQUENCE_BATCH), and none more after the packed events
-- of the taken ones have p_bytes (FEED_SEQUENCE_BYTES), but always one.
--
-- Where it looks: from pending_from on, over 100,000 transaction ids, and at the ids of open_xact_ids. So the dead
-- versions of moved rows cost nothing here, and a long backlog is read in parts. The next pending_from is the end of what
-- it took, or the next waiting row when it found none, and never above the xmax of its snapshot. The next open_xact_ids are
-- the transactions below it that were open in the snapshot: only their rows can still appear there, so a transaction that
-- stays open for long does not hold the feed back. With p_whole_table it looks at every row. The caller does that
-- when perennial_feed_claim_whole_look says so, because transaction ids belong to one server: in a database that was restored on another server, a new row
-- can stand below pending_from. Such a row comes with the next pass over the whole table, and is not lost.
--
-- It deletes the rows, adds their count to the counter, and inserts them with the positions base.. base + n - 1 in
-- (xact_id, seq) order. If an insert finds no leaf, the statement fails, the transaction rolls back, and every row stays
-- pending. Locks: the tried feed sequencer lock (no writer takes it); the counter row (no writer takes it; it is the
-- serializer of two sequencers); pending rows that no writer locks (writers only insert). So a sequencer never makes a
-- writer wait, and a writer never makes it wait.
CREATE FUNCTION perennial_feed_sequence(
    p_batch integer, p_bytes bigint, p_whole_table boolean, OUT moved integer, OUT groups_left smallint)
    LANGUAGE plpgsql VOLATILE STRICT
    SET search_path = perennial, pg_temp
    -- The sessions of the engine turn bitmap scans off, and a BRIN index has no other scan.
    SET enable_bitmapscan = on
    AS $$
DECLARE
    v_low bigint;
    v_end bigint;
    v_open bigint[];
BEGIN
    groups_left := 0;
    IF NOT pg_try_advisory_xact_lock(1213354831, 0) THEN
        moved := -1;
        RETURN;
    END IF;
    -- A second round only when the first one found nothing where it looked and set pending_from to a waiting row.
    FOR v_round IN 1..2 LOOP
        SELECT CASE WHEN p_whole_table THEN 0 ELSE pending_from END,
               CASE WHEN p_whole_table THEN 9223372036854775807 ELSE pending_from + 100000 END,
               open_xact_ids
        INTO v_low, v_end, v_open FROM perennial_feed_counter;
        IF NOT FOUND THEN
            moved := -2;
            RETURN;
        END IF;
        WITH w AS MATERIALIZED (
            SELECT xact_id, sum(octet_length(events)::bigint) AS bytes FROM perennial_feed_pending
            WHERE ((xact_id >> 13) >= (v_low >> 13) AND (xact_id >> 13) <= (v_end >> 13) AND xact_id >= v_low AND xact_id < v_end)
               OR ((xact_id >> 13) = ANY (ARRAY(SELECT o >> 13 FROM unnest(v_open) o)) AND xact_id = ANY (v_open))
            GROUP BY xact_id ORDER BY xact_id LIMIT p_batch),
        x AS MATERIALIZED (
            SELECT s.xact_id FROM (SELECT w.xact_id, sum(w.bytes) OVER (ORDER BY w.xact_id) - w.bytes AS before FROM w) s
            WHERE s.before < p_bytes),
        t AS MATERIALIZED (
            SELECT (SELECT max(x.xact_id) FROM x) AS last,
                   (SELECT count(*) FROM w) = p_batch OR (SELECT count(*) FROM x) < (SELECT count(*) FROM w) AS is_full,
                   pg_snapshot_xmax(pg_current_snapshot())::text::bigint AS next_id),
        f AS MATERIALIZED (
            SELECT t.last, t.is_full, t.next_id, least(t.next_id,
                CASE WHEN t.is_full THEN t.last + 1
                     WHEN t.last IS NULL THEN (SELECT min(r.xact_id) FROM perennial_feed_pending r
                                              WHERE (r.xact_id >> 13) >= (v_end >> 13) AND r.xact_id >= v_end)
                     ELSE v_end END) AS next_from,
                ARRAY(SELECT x.xact_id FROM x WHERE x.xact_id = ANY (v_open)) AS taken_open,
                ARRAY(SELECT x.xact_id >> 13 FROM x WHERE x.xact_id = ANY (v_open)) AS taken_open_indexed
            FROM t),
        m AS MATERIALIZED (
            -- Each side of the OR has its own lower and upper bound. A condition that both sides share, such as an upper bound
            -- alone, is one that the planner can scan by, and that scan reads the pages of every moved row.
            DELETE FROM perennial_feed_pending p
            WHERE ((p.xact_id >> 13) >= (v_low >> 13) AND (p.xact_id >> 13) <= (SELECT f.last >> 13 FROM f)
                   AND p.xact_id >= v_low AND p.xact_id <= (SELECT f.last FROM f))
               OR ((p.xact_id >> 13) = ANY ((SELECT f.taken_open_indexed FROM f)::bigint[])
                   AND p.xact_id = ANY ((SELECT f.taken_open FROM f)::bigint[]))
            RETURNING p.xact_id, p.seq, p.event_count, p.events),
        n AS MATERIALIZED (SELECT count(*)::bigint AS n FROM m),
        c AS MATERIALIZED (
            -- A pass that moves nothing writes only when the next one must begin at another place.
            UPDATE perennial_feed_counter SET next_position = next_position + n.n, pending_from = f.next_from,
                open_xact_ids = ARRAY(SELECT o::text::bigint FROM pg_snapshot_xip(pg_current_snapshot()) o
                                      WHERE o::text::bigint < f.next_from)
            FROM n, f
            WHERE n.n > 0 OR f.next_from < f.next_id OR f.next_from < pending_from OR f.next_from > pending_from + 100000
            RETURNING next_position - n.n AS base),
        i AS (
            INSERT INTO perennial_feed_events (position, xact_id, sequenced_at, event_count, events)
            SELECT c.base + row_number() OVER (ORDER BY m.xact_id, m.seq) - 1, m.xact_id, perennial_clock_timestamp(),
                m.event_count, m.events
            FROM m, c
            RETURNING 1)
        SELECT (SELECT count(*) FROM i),
               CASE WHEN p_whole_table AND f.is_full AND f.last >= f.next_id THEN 2 WHEN f.next_from < f.next_id THEN 1 ELSE 0 END
        INTO moved, groups_left FROM f;
        EXIT WHEN moved > 0 OR groups_left = 0;
    END LOOP;
END $$;

-- Gives the caller the whole look of this moment: true for one caller of the cluster in p_whole_look_seconds, who then runs
-- perennial_feed_sequence with p_whole_table. So the number of workers does not change how often the whole table is read.
-- The time is written before the look, in the transaction of the caller: a look that fails is not tried again before the
-- next time, and the passes from pending_from on go on. false when it is not due, when a sequencer runs now (nobody waits
-- for its transaction), or when the counter row does not exist.
CREATE FUNCTION perennial_feed_claim_whole_look(p_whole_look_seconds integer) RETURNS boolean
    LANGUAGE plpgsql VOLATILE STRICT
    SET search_path = perennial, pg_temp
    AS $$
BEGIN
    IF NOT pg_try_advisory_xact_lock(1213354831, 0) THEN
        RETURN false;
    END IF;
    UPDATE perennial_feed_counter SET whole_look_at = perennial_clock_timestamp()
    WHERE whole_look_at <= perennial_clock_timestamp() - make_interval(secs => p_whole_look_seconds);
    RETURN FOUND;
END $$;

-- Summarises the new pages of perennial_feed_pending, so that the next passes skip the ones whose rows are moved, also when
-- no vacuum runs. true: every full page range has a summary. false: another session holds a lock of this kind on the table
-- (a vacuum, which summarises them itself, or another worker), and nothing was done. It never waits for that lock:
-- PostgreSQL cancels an autovacuum that another session waits for. The lock stays until the caller commits, so the caller
-- runs this alone in its transaction; no reader and no writer waits for it. It takes no argument, so it can summarise this
-- index only. It has the rights of its caller: PostgreSQL lets only the owner of an index summarise it, and the workers
-- connect as the role that installed the schema, because they also create and drop partitions.
CREATE FUNCTION perennial_feed_summarise_pages() RETURNS boolean
    LANGUAGE plpgsql VOLATILE
    SET search_path = perennial, pg_temp
    AS $$
BEGIN
    BEGIN
        LOCK TABLE perennial_feed_pending IN SHARE UPDATE EXCLUSIVE MODE NOWAIT;
    EXCEPTION WHEN lock_not_available THEN
        RETURN false;
    END;
    PERFORM brin_summarize_new_values('perennial_feed_pending_pages');
    RETURN true;
END $$;

-- What waits for the sequencer: groups, at most p_count_cap of them; oldest_xact_id, the oldest writing transaction with
-- a waiting group, NULL when none waits; next_xact_id, an id above every transaction that wrote before this read;
-- open_xact_ids, the ids below it whose transactions were still open. A group with another id below next_xact_id waits
-- since this read or longer; whole_look_due, whether perennial_feed_claim_whole_look can give a look at the whole table.
-- It looks where a pass does: from pending_from on, and at the open_xact_ids of the counter
-- row. The oldest id is exact while a group stands in the first p_count_cap ids from there; after a longer pause it is the
-- id of one waiting group. Writes nothing and takes no lock.
CREATE FUNCTION perennial_feed_waiting(
    p_count_cap integer, p_whole_look_seconds integer, OUT groups bigint, OUT oldest_xact_id bigint,
    OUT next_xact_id bigint, OUT open_xact_ids bigint[], OUT whole_look_due boolean)
    LANGUAGE plpgsql STABLE STRICT
    SET search_path = perennial, pg_temp
    SET enable_bitmapscan = on
    AS $$
DECLARE
    v_from bigint;
    v_open bigint[];
    v_open_indexed bigint[];
BEGIN
    SELECT pending_from, c.open_xact_ids, c.whole_look_at <= perennial_clock_timestamp() - make_interval(secs => p_whole_look_seconds)
    INTO v_from, v_open, whole_look_due FROM perennial_feed_counter c;
    IF NOT FOUND THEN
        v_from := 0;
        v_open := '{}';
        whole_look_due := false;
    END IF;
    v_open_indexed := ARRAY(SELECT o >> 13 FROM unnest(v_open) o);
    SELECT (SELECT count(*) FROM (SELECT 1 FROM perennial_feed_pending
                                  WHERE ((xact_id >> 13) >= (v_from >> 13) AND xact_id >= v_from)
                                     OR ((xact_id >> 13) = ANY (v_open_indexed) AND xact_id = ANY (v_open))
                                  LIMIT p_count_cap) g),
           coalesce(
               (SELECT min(xact_id) FROM perennial_feed_pending
                WHERE ((xact_id >> 13) >= (v_from >> 13) AND (xact_id >> 13) <= ((v_from + p_count_cap) >> 13)
                       AND xact_id >= v_from AND xact_id < v_from + p_count_cap)
                   OR ((xact_id >> 13) = ANY (v_open_indexed) AND xact_id = ANY (v_open))),
               (SELECT xact_id FROM perennial_feed_pending
                WHERE (xact_id >> 13) >= (v_from >> 13) AND xact_id >= v_from LIMIT 1)),
           pg_snapshot_xmax(pg_current_snapshot())::text::bigint,
           ARRAY(SELECT x::text::bigint FROM pg_snapshot_xip(pg_current_snapshot()) x)
    INTO groups, oldest_xact_id, next_xact_id, open_xact_ids;
END $$;

-- the partition manager's feed pass makes one leaf per call (the caller commits each leaf in its own transaction)
-- until FEED_LEAVES_AHEAD whole empty leaves lie above the counter. Each leaf is a plain table with its range CHECK,
-- then attached (SHARE UPDATE EXCLUSIVE on the parent: the sequencer's ROW EXCLUSIVE does not wait). The CHECK lets
-- the attach skip its scan; it is dropped after the attach, because the partition bound then holds the range, and a
-- statement that writes the leaf reads the stored text of each of its CHECKs. Returns the lower position of the leaf
-- it made, or NULL when enough leaves exist.
CREATE FUNCTION perennial_feed_make_leaf(p_leaf_positions bigint, p_leaves_ahead integer) RETURNS bigint
    LANGUAGE plpgsql VOLATILE STRICT
    SET search_path = perennial, pg_temp
    AS $$
DECLARE
    v_next bigint;
    v_top bigint;
    v_name text;
BEGIN
    SELECT next_position INTO v_next FROM perennial_feed_counter;
    SELECT coalesce(max(upper_position), 1) INTO v_top FROM perennial_feed_leaves WHERE state = 1;
    IF v_top >= v_next + p_leaf_positions * (p_leaves_ahead + 1) THEN
        RETURN NULL;
    END IF;
    v_name := 'perennial_feed_events_p' || v_top;
    EXECUTE format('CREATE TABLE %I (LIKE perennial_feed_events INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMPRESSION) '
                   'WITH (fillfactor = 100, autovacuum_vacuum_insert_scale_factor = 0, '
                   'autovacuum_vacuum_insert_threshold = 100000)', v_name);
    EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK (position >= %s AND position < %s)',
                   v_name, v_name || '_range', v_top, v_top + p_leaf_positions);
    EXECUTE format('ALTER TABLE perennial_feed_events ATTACH PARTITION %I FOR VALUES FROM (%s) TO (%s)',
                   v_name, v_top, v_top + p_leaf_positions);
    EXECUTE format('ALTER TABLE %I DROP CONSTRAINT %I', v_name, v_name || '_range');
    INSERT INTO perennial_feed_leaves (lower_position, upper_position, dropped_at, state)
    VALUES (v_top, v_top + p_leaf_positions, NULL, 1);
    RETURN v_top;
END $$;

-- The latest end of a record whose period has passed in the time that retention counts: p_period before the clock, and
-- before that by the length of each gap that lies after the cutoff. The clock is trusted only up to trusted_for after
-- the last pass. NULL with no row in perennial_retention_clock: a comparison with it selects no record.
CREATE FUNCTION perennial_retention_cutoff(p_period interval) RETURNS timestamptz
    LANGUAGE sql STABLE PARALLEL SAFE
    SET search_path = perennial, pg_temp
    AS $$
    WITH counted AS (
        SELECT least(perennial_now(), c.seen_at + c.trusted_for) - p_period AS up_to FROM perennial_retention_clock c
    ), gaps AS (
        SELECT g.ended_at, g.length, sum(g.length) OVER (ORDER BY g.ended_at DESC) AS with_later_ones
        FROM perennial_retention_clock_gaps g
    ), marked AS (
        SELECT g.with_later_ones,
               bool_and(g.ended_at > c.up_to - (g.with_later_ones - g.length)) OVER (ORDER BY g.ended_at DESC) AS after_cutoff
        FROM gaps g CROSS JOIN counted c
    )
    SELECT c.up_to - coalesce((SELECT max(m.with_later_ones) FROM marked m WHERE m.after_cutoff), interval '0')
    FROM counted c
$$;

-- the drop decision of the oldest attached feed leaf, under the feed registry lock in exclusive mode. A leaf drops
-- when it is full (its upper position is at or below the counter), its newest group was sequenced at least p_keep
-- (FEED_KEEP_DAYS) ago in the time that retention counts (perennial_retention_cutoff), and every registered reader
-- passed it (its next position is at or above the upper position) or
-- that reader's max_lag has passed since the leaf's newest group. The decision raises dropped_below to the upper
-- position and sets the leaf to detaching in the same transaction; the caller then runs DETACH PARTITION...
-- CONCURRENTLY (with a session lock_timeout; a timeout is finished by DETACH... FINALIZE at the next pass) and DROP
-- TABLE, and sets the leaf to dropped. A reader below dropped_below gets FEED_GAP from the moment of the decision,
-- also while the rows still exist (the safe side). Returns the lower position of the leaf to detach, or NULL.
CREATE FUNCTION perennial_feed_drop_decision(p_keep interval) RETURNS bigint
    LANGUAGE plpgsql VOLATILE STRICT
    SET search_path = perennial, pg_temp
    AS $$
DECLARE
    v_lower bigint;
    v_upper bigint;
    v_newest timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354827, 0);
    SELECT lower_position, upper_position INTO v_lower, v_upper
    FROM perennial_feed_leaves WHERE state = 1 ORDER BY lower_position LIMIT 1;
    IF v_lower IS NULL OR v_upper > (SELECT next_position FROM perennial_feed_counter) THEN
        RETURN NULL;
    END IF;
    SELECT sequenced_at INTO v_newest FROM perennial_feed_events WHERE position = v_upper - 1;
    IF (v_newest <= perennial_retention_cutoff(p_keep)) IS NOT TRUE THEN
        RETURN NULL;
    END IF;
    IF EXISTS (SELECT 1 FROM perennial_feed_readers r
               WHERE r.position < v_upper AND (v_newest <= perennial_retention_cutoff(r.max_lag)) IS NOT TRUE) THEN
        RETURN NULL;
    END IF;
    UPDATE perennial_feed_counter SET dropped_below = greatest(dropped_below, v_upper);
    UPDATE perennial_feed_leaves SET state = 2 WHERE lower_position = v_lower;
    RETURN v_lower;
END $$;

-- the reader is one prepared statement, read only (no xid, no WAL, no fsync); $1 is the reader's next position; one
-- snapshot holds the gap test and the rows
--   WITH c AS MATERIALIZED (SELECT dropped_below, next_position FROM perennial_feed_counter)
--   SELECT c.dropped_below > $1 AS gap, c.next_position AS readable_below, e.*
--   FROM c LEFT JOIN LATERAL (
--       SELECT * FROM perennial_feed_events WHERE position >= $1 AND NOT (c.dropped_below > $1)
--       ORDER BY position LIMIT 1000) e ON true
-- A registered reader saves its next position at most every FEED_POSITION_SAVE_INTERVAL_SECS, with an asynchronous commit
-- (a lost save leaves an older position: a drop waits longer and the reader reads some groups again)
--   UPDATE perennial_feed_readers SET position = $2, moved_at = perennial_now WHERE reader_id = $1 AND position < $2

------------------------------------------------------------------------------------------------------------------------
-- COMPRESSION OF THE STORED VALUES
------------------------------------------------------------------------------------------------------------------------

-- Each bytea column of the schema compresses its long values with lz4 when the server is built with it. A server
-- without lz4 refuses the setting, so its columns keep the default of PostgreSQL (pglz). The method of a value is in
-- the value itself: a reader needs no setting, and one column can hold values of both methods.
-- The setting of a column is the record of the choice (pg_attribute.attcompression); nothing else stores it.
-- A partition does not take the setting of its parent: the statements that make one name INCLUDING COMPRESSION.
DO $$
DECLARE
    v_column record;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_settings s
                   WHERE s.name = 'default_toast_compression' AND 'lz4' = ANY (s.enumvals)) THEN
        RETURN;
    END IF;
    FOR v_column IN
        SELECT c.relname, a.attname
        FROM pg_class c
        JOIN pg_attribute a ON a.attrelid = c.oid
        WHERE c.relnamespace = current_schema()::regnamespace
          AND c.relkind IN ('r', 'p')
          AND a.attnum > 0
          AND NOT a.attisdropped
          AND a.atttypid = 'bytea'::regtype
        ORDER BY c.relname, a.attnum
    LOOP
        EXECUTE format('ALTER TABLE %I ALTER COLUMN %I SET COMPRESSION lz4', v_column.relname, v_column.attname);
    END LOOP;
END $$;
