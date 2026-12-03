-- horsies schema migration 1037: the task origin.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1037 is refused by the checksum. The migration changes the contract, so it belongs to
-- release line 3, after the run tables and the run function names. The transaction publishes the history readers
-- again (their provenance reader returns the origin).
--
-- Changes (tools/run-tables-migration/task_origin.py holds the edits; generate.py writes the function section):
-- - Task origin: horsies_tasks.is_workflow_task and horsies_task_history.is_workflow_task (boolean) become task_origin
--   (text): true is GRAPH_NODE, false is PLAIN. The live CHECK admits PLAIN, GRAPH_NODE, RUN_ACTION, RUN_REACTION,
--   DURABLE_TURN and QUEUED_STEP; the history CHECK admits the same values except DURABLE_TURN (a driver row does not
--   reach history).
-- - The send fingerprint is set exactly on a PLAIN row.
-- - Live run link: horsies_tasks.run_id, set exactly on RUN_ACTION, RUN_REACTION, DURABLE_TURN and QUEUED_STEP. A
--   graph node task keeps its link through its node. Foreign key to horsies_runs with ON DELETE NO ACTION, and a
--   partial index on the set links. Every insert of a linked row holds the run row; a delete or an update of a task
--   row with the link unchanged runs no check of the run row.
-- - Driver input: horsies_tasks.input is NULL exactly on DURABLE_TURN.
-- - Schedule slot: horsies_tasks.schedule_name and scheduled_for, both set or both NULL.
-- - History run link: horsies_task_history.workflow_id is run_id. NULL on PLAIN; set on RUN_ACTION, RUN_REACTION and
--   QUEUED_STEP; on GRAPH_NODE it is copied from the node, and is NULL when the move found no node row (the orphan
--   kinds). No foreign key: a history row outlives its run by its own retention class.
-- - Rerun input (INLINE, OVER_BOUND, DECLINED_BY_POLICY) is admitted on PLAIN and RUN_REACTION; every other origin is
--   NEVER_ELIGIBLE.
-- - Terminalization kinds: PAUSE_ABANDON_WORKFLOW is PAUSE_ABANDON_SWEEP, WORKFLOW_CANCEL_CLAIM is RUN_CANCEL_CLAIM,
--   WORKFLOW_CANCEL_CLAIM_BATCH is RUN_CANCEL_CLAIM_BATCH, WORKFLOW_CANCEL_WORKFLOW is RUN_CANCEL_SWEEP, in every
--   history row and every TASK_MOVED event. The history kind CHECK also admits RUN_CANCEL_RUNNING (a running task that
--   a run cancel stops), which has no result, as CANCEL_ADMIN.
-- - The answer detail WORKFLOW_TASK of a refused rerun is NOT_A_PLAIN_TASK, in every stored answer.
-- - The orphan scan index idx_horsies_tasks_orphan_recovery_scan reads task_origin = 'GRAPH_NODE'.
-- - Stored built-in codes (the 14 codes that migration 1035 renamed; tools/run-tables-migration/stored_codes.py writes
--   their map from edits.CODE_RENAMES): the code objects of horsies_tasks.input and of the history result_payload,
--   each retry_for element of horsies_tasks.task_options and of the options of the history rerun_input_inline, the
--   code of each horsies_task_attempts row, the code of each attempt of the history attempt_snapshot, and the history
--   error_code take the new texts. The history error_code WORKFLOW_CHECK_FAILED of the two orphan kinds is
--   RUN_CHECK_FAILED, and the two orphan cancels write RUN_CHECK_FAILED. Each digest of a rewritten value (result,
--   attempt archive, rerun input) is the digest of the new value when it was the digest of the old value; a pending
--   record that held the digest of a rewritten history result holds the new digest. A value in a form that no writer
--   writes, where the rewrite would leave an old code, stops the migration (22000). The send fingerprints are not
--   rewritten.
-- - Stored keys (the map of tools/run-tables-migration/edits.py, KEY_RENAMES; the functions of stored_keys.py): after
--   its codes, each live task input and each history result takes the new keys, with the rules of migration 1035; a
--   history result digest and a pending record digest follow as for the codes. These are the only places of this
--   migration that hold a renamed key: the engine keys (__h_workflow_ctx__, __h_workflow_meta__) are in the input of a
--   graph node task, and the error keys and data keys are in an engine error of a task result (a history result, a
--   dependency result in a task input). A rerun input holds neither: only a PLAIN record keeps one, and a user value
--   holds no engine key and no code object at any depth (each client refuses them). A form check before the first write
--   of a table stops the migration (22000) with each place and its row count when a value must change and is not in the
--   form of the writers. An old engine key that the rewrite leaves stops the migration (22000) with the task.
-- - Every function that reads the origin, the history run link, a renamed kind or the value WORKFLOW_TASK is created
--   again from its newest text. A test of the old boolean names the origin that it means: a test that reads the node
--   of the task is task_origin = 'GRAPH_NODE' (or <> 'GRAPH_NODE'); a test for a plain task (the rerun input, the
--   cancel of a task, the queue capacity wake) is task_origin = 'PLAIN' (or <> 'PLAIN'). The stale requeue reads the
--   node only for GRAPH_NODE, so a stale claimed row of any other origin is requeued. Each result column
--   is_workflow_task boolean is task_origin text, and horsies_insert_task_rows takes p_task_origins text[]: these
--   functions are dropped and created again. The phase-2 records copy the origin of the task.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control.
--
-- Locks: ACCESS EXCLUSIVE on horsies_tasks, every history leaf, horsies_run_events and horsies_command_answers until
-- the migration commits. The foreign key takes SHARE ROW EXCLUSIVE on horsies_runs until the migration commits: reads
-- of horsies_runs continue, and writes wait. One statement rewrites horsies_tasks and its indexes;
-- one statement rewrites every history leaf and its indexes; the new CHECKs and the stored-code and stored-key
-- rewrites are part of the same pass. The UPDATEs write one row version per attempt row with a renamed code, per
-- pending record whose digest changes, per TASK_MOVED event with a renamed kind and per answer WORKFLOW_TASK; they take
-- ROW EXCLUSIVE on horsies_task_attempts and horsies_run_phase2_pending. The new CHECKs of horsies_run_events and
-- horsies_command_answers read every row of their table. The key form check reads every row of horsies_tasks and of
-- the history once, before the locks of the rewrites, and takes ACCESS SHARE; it parses a text only when it holds an
-- old engine or error key, or a code object.

------------------------------------------------------------------------------------------------------------------------
-- Functions whose parameters or result columns change: dropped here, created again in the function section
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_charge_refused_start(
    uuid, text, timestamp with time zone, text, integer, double precision, text, text, text, text, text, text, text,
    bigint, text, integer, text
);
DROP FUNCTION horsies_claim(
    text, jsonb, jsonb, jsonb, boolean, jsonb, jsonb, integer, integer, integer, integer, bigint, jsonb, text[],
    jsonb, uuid[]
);
DROP FUNCTION horsies_claim_candidates(
    integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, integer, text, bigint, text[], uuid[]
);
DROP FUNCTION horsies_finish_failed_attempt(
    uuid, text, timestamp with time zone, text, integer, double precision, text, text, text, text, text, text, text,
    text, boolean, text, bigint
);
DROP FUNCTION horsies_finish_stale_attempt(
    uuid, text, integer, integer, text, timestamp with time zone, text, integer, double precision, text, text, text,
    text, text
);
DROP FUNCTION horsies_insert_task_rows(
    uuid[], text[], text[], integer[], text[], text[], text[], text[], boolean[], integer[], timestamp with time
    zone[], timestamp with time zone[], timestamp with time zone[], boolean[], smallint[], bytea[], bytea[], uuid[],
    uuid[], text[], bytea[], timestamp with time zone, text
);
DROP FUNCTION horsies_monitoring_graph_node(uuid, integer);
DROP FUNCTION horsies_monitoring_task_detail(uuid, boolean, boolean);
DROP FUNCTION horsies_monitoring_task_list(
    timestamp with time zone, timestamp with time zone, text[], text[], text[], text[], text[], text[], boolean,
    text[], text[], text, text, integer, integer
);
DROP FUNCTION horsies_rerun_in_read(integer, uuid, uuid, text);
DROP FUNCTION horsies_rerun_source_read(uuid, text);
-- The staged provenance reader is published by the install, not by a migration text: a chain applied as text
-- alone has none.
DROP FUNCTION IF EXISTS horsies_task_provenance_staged(uuid);

------------------------------------------------------------------------------------------------------------------------
-- Stored built-in codes: the map and the rewrite functions
------------------------------------------------------------------------------------------------------------------------

-- Migration 1035 renamed 14 built-in codes and rewrote their stored texts in the run tables. This migration rewrites
-- them in the task tables: the code objects of the live task inputs and of the history results, each retry_for
-- element of the live task options and of the history rerun inputs, the code of each attempt row and of each attempt
-- of a history archive, the history error codes, and the digests of the rewritten values. The rewrite changes a code
-- only at its place; it never replaces text in a free value. The functions below are dropped at the end of the
-- rewrite.

-- BEGIN STORED CODES made by tools/run-tables-migration/stored_codes.py
-- horsies_stored_code_renames(): the built-in codes whose text this migration changes, with the old and the new
-- text. The rewrite statements below read it; the migration drops it at its end.
CREATE FUNCTION horsies_stored_code_renames() RETURNS TABLE(old_code text, new_code text)
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
        ('WORKFLOW_ENQUEUE_FAILED', 'RUN_ENQUEUE_FAILED'),
        ('SUBWORKFLOW_LOAD_FAILED', 'CHILD_GRAPH_LOAD_FAILED'),
        ('WORKFLOW_RECOVERY_LIMIT_REACHED', 'RUN_RECOVERY_LIMIT_REACHED'),
        ('SUBWORKFLOW_DEPTH_LIMIT_REACHED', 'CHILD_GRAPH_DEPTH_LIMIT_REACHED'),
        ('WORKFLOW_START_INCOMPLETE', 'RUN_START_INCOMPLETE'),
        ('WORKFLOW_CONTEXT_MISSING_ID', 'GRAPH_CONTEXT_MISSING_ID'),
        ('WORKFLOW_NOT_FOUND', 'RUN_NOT_FOUND'),
        ('WORKFLOW_PAUSED', 'RUN_PAUSED'),
        ('WORKFLOW_EXPIRED', 'RUN_EXPIRED'),
        ('WORKFLOW_FAILED', 'RUN_FAILED'),
        ('WORKFLOW_CANCELLED', 'RUN_CANCELLED'),
        ('SUB_WORKFLOW_FAILED', 'CHILD_RUN_FAILED'),
        ('WORKFLOW_SUCCESS_CASE_NOT_MET', 'RUN_SUCCESS_CASE_NOT_MET'),
        ('WORKFLOW_OUTPUT_SKIPPED', 'RUN_OUTPUT_SKIPPED')
$$;
-- END STORED CODES made by tools/run-tables-migration/stored_codes.py

-- horsies_stored_code_tags_renamed(p_text, p_subject): p_text with each code object of a renamed built-in code, in
-- the form that every writer writes ({"__builtin_task_code__":"<old text>"}, no white space), replaced by the object
-- of its new text. Every other byte stays. The object is anchored at its "{": a user value cannot hold the key
-- __builtin_task_code__ (each client refuses it), and a quote that follows "{" opens a key or closes a string that
-- ends in "{", and then the next byte is never "_". After the replace, a code object with an old text in any form
-- (white space between its parts) fails closed with 22000 (data_exception), naming p_subject. A text with no code
-- key is returned as it is. NULL gives NULL.
CREATE FUNCTION horsies_stored_code_tags_renamed(p_text text, p_subject text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_text text := p_text;
    v_code record;
    v_old_object text;
BEGIN
    IF p_text IS NULL OR strpos(p_text, '"__builtin_task_code__"') = 0 THEN
        RETURN p_text;
    END IF;
    FOR v_code IN SELECT r.old_code, r.new_code FROM horsies_stored_code_renames() AS r LOOP
        v_text := replace(
            v_text,
            '{"__builtin_task_code__":"' || v_code.old_code || '"}',
            '{"__builtin_task_code__":"' || v_code.new_code || '"}'
        );
    END LOOP;
    SELECT '\{\s*"__builtin_task_code__"\s*:\s*"(' || string_agg(r.old_code, '|') || ')"'
    INTO v_old_object
    FROM horsies_stored_code_renames() AS r;
    IF v_text ~ v_old_object THEN
        RAISE EXCEPTION 'a stored built-in code with its old text is left after the code rewrite: %', p_subject
            USING ERRCODE = 'data_exception';
    END IF;
    RETURN v_text;
END;
$$;

-- horsies_stored_code_payload_renamed(p_payload, p_subject): the UTF-8 JSON text p_payload with its code objects
-- renamed by horsies_stored_code_tags_renamed. A payload with no code key is returned as it is. NULL gives NULL.
CREATE FUNCTION horsies_stored_code_payload_renamed(p_payload bytea, p_subject text) RETURNS bytea
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    IF p_payload IS NULL OR position('"__builtin_task_code__"'::bytea IN p_payload) = 0 THEN
        RETURN p_payload;
    END IF;
    RETURN convert_to(horsies_stored_code_tags_renamed(convert_from(p_payload, 'UTF8'), p_subject), 'UTF8');
END;
$$;

-- horsies_stored_retry_codes_renamed(p_options, p_subject): the task options text p_options with each element of its
-- retry_policy.retry_for list that is a renamed built-in code replaced by the new text. The list is built again
-- element by element. Every other byte stays. Fails closed with 22000 (data_exception), naming p_subject and the list,
-- when the list holds a renamed code and is not in the form that every writer writes (the rebuild with no change
-- differs from the stored list), or when the text holds the list after "retry_for": more than once. NULL gives NULL.
CREATE FUNCTION horsies_stored_retry_codes_renamed(p_options text, p_subject text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_list json;
    v_stored text;
    v_kept text;
    v_renamed text;
    v_has_renamed boolean;
    v_needle text;
BEGIN
    IF p_options IS NULL OR NOT EXISTS (
        SELECT 1 FROM horsies_stored_code_renames() AS r WHERE strpos(p_options, '"' || r.old_code || '"') > 0
    ) THEN
        RETURN p_options;
    END IF;
    v_list := p_options::json -> 'retry_policy' -> 'retry_for';
    IF v_list IS NULL OR json_typeof(v_list) <> 'array' THEN
        RETURN p_options;
    END IF;
    v_stored := v_list::text;
    SELECT
        '[' || COALESCE(string_agg(e.value::text, ',' ORDER BY e.position), '') || ']',
        '[' || COALESCE(
            string_agg(COALESCE(to_json(r.new_code)::text, e.value::text), ',' ORDER BY e.position), ''
        ) || ']',
        COALESCE(bool_or(r.new_code IS NOT NULL), FALSE)
    INTO v_kept, v_renamed, v_has_renamed
    FROM json_array_elements(v_list) WITH ORDINALITY AS e(value, position)
    LEFT JOIN horsies_stored_code_renames() AS r
        ON json_typeof(e.value) = 'string' AND to_json(r.old_code)::text = e.value::text;
    IF NOT v_has_renamed THEN
        RETURN p_options;
    END IF;
    v_needle := '"retry_for":' || v_stored;
    IF v_kept <> v_stored
       OR (length(p_options) - length(replace(p_options, v_needle, ''))) / length(v_needle) <> 1 THEN
        RAISE EXCEPTION 'the retry_for list of % is not in the compact form that the code rewrite reads: %',
            p_subject, v_stored
            USING ERRCODE = 'data_exception';
    END IF;
    RETURN replace(p_options, v_needle, '"retry_for":' || v_renamed);
END;
$$;

-- horsies_stored_code_words_in(p_value): TRUE when the UTF-8 bytes p_value hold a quote followed by the first word
-- and the "_" of an old code text (for example "WORKFLOW_): a cheap test that p_value may hold an old code as a JSON
-- string. FALSE for NULL.
CREATE FUNCTION horsies_stored_code_words_in(p_value bytea) RETURNS boolean
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT p_value IS NOT NULL AND EXISTS (
        SELECT 1
        FROM (SELECT DISTINCT split_part(r.old_code, '_', 1) AS word FROM horsies_stored_code_renames() AS r) AS w
        WHERE position(convert_to('"' || w.word || '_', 'UTF8') IN p_value) > 0
    )
$$;

-- horsies_stored_archive_codes_renamed(p_snapshot, p_version, p_subject): the attempt archive p_snapshot (UTF-8 JSON)
-- with the code of each attempt (element 5 of each attempt array) that is a renamed built-in code replaced by the new
-- text. Version 1 is the array of the attempts; version 2 is [attempts, open] (horsies_encode_attempt_archive). The
-- archive is parsed (json keeps the text of each value) and built again, so every other byte stays. Fails closed
-- with 22000 (data_exception), naming p_subject: a version other than 1 and 2, or a rebuild with no change that
-- differs from the stored bytes (the archive is not in the form of its writer). An archive with no old code word is
-- returned as it is. NULL gives NULL.
CREATE FUNCTION horsies_stored_archive_codes_renamed(p_snapshot bytea, p_version smallint, p_subject text)
    RETURNS bytea
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_text text;
    v_archive json;
    v_attempts json;
    v_kept text;
    v_renamed text;
    v_has_renamed boolean;
BEGIN
    IF NOT horsies_stored_code_words_in(p_snapshot) THEN
        RETURN p_snapshot;
    END IF;
    v_text := convert_from(p_snapshot, 'UTF8');
    v_archive := v_text::json;
    CASE p_version
        WHEN 1 THEN
            v_attempts := v_archive;
        WHEN 2 THEN
            v_attempts := v_archive -> 0;
        ELSE
            RAISE EXCEPTION 'the attempt archive of % has version %, which the code rewrite does not read',
                p_subject, COALESCE(p_version::text, 'NULL')
                USING ERRCODE = 'data_exception';
    END CASE;
    SELECT
        '[' || COALESCE(string_agg(a.kept, ',' ORDER BY a.position), '') || ']',
        '[' || COALESCE(string_agg(a.renamed, ',' ORDER BY a.position), '') || ']',
        COALESCE(bool_or(a.has_renamed), FALSE)
    INTO v_kept, v_renamed, v_has_renamed
    FROM (
        SELECT
            o.position,
            '[' || COALESCE(string_agg(e.value::text, ',' ORDER BY e.position), '') || ']' AS kept,
            '[' || COALESCE(
                string_agg(COALESCE(to_json(r.new_code)::text, e.value::text), ',' ORDER BY e.position), ''
            ) || ']' AS renamed,
            bool_or(r.new_code IS NOT NULL) AS has_renamed
        FROM json_array_elements(
            CASE json_typeof(v_attempts) WHEN 'array' THEN v_attempts ELSE '[]'::json END
        ) WITH ORDINALITY AS o(attempt, position)
        LEFT JOIN LATERAL json_array_elements(
            CASE json_typeof(o.attempt) WHEN 'array' THEN o.attempt ELSE '[]'::json END
        ) WITH ORDINALITY AS e(value, position) ON TRUE
        LEFT JOIN horsies_stored_code_renames() AS r
            ON e.position = 6 AND json_typeof(e.value) = 'string' AND to_json(r.old_code)::text = e.value::text
        GROUP BY o.position
    ) AS a;
    IF p_version = 2 THEN
        v_kept := '[' || v_kept || ',' || (v_archive -> 1)::text || ']';
        v_renamed := '[' || v_renamed || ',' || (v_archive -> 1)::text || ']';
    END IF;
    IF v_kept IS DISTINCT FROM v_text THEN
        RAISE EXCEPTION 'the attempt archive of % (version %) is not in the form that the code rewrite reads',
            p_subject, p_version
            USING ERRCODE = 'data_exception';
    END IF;
    IF NOT v_has_renamed THEN
        RETURN p_snapshot;
    END IF;
    RETURN convert_to(v_renamed, 'UTF8');
END;
$$;

-- horsies_stored_rerun_codes_renamed(p_inline, p_version, p_subject): the rerun envelope p_inline (version 1:
-- {"input":<input>,"options":<task options>}, horsies_encode_rerun_input) with the retry_for list of its options
-- renamed by horsies_stored_retry_codes_renamed. The input is never read. Fails closed with 22000 (data_exception),
-- naming p_subject: a version other than 1, or an envelope that is not in the form of its writer. An envelope with
-- no old code word is returned as it is. NULL gives NULL.
CREATE FUNCTION horsies_stored_rerun_codes_renamed(p_inline bytea, p_version smallint, p_subject text)
    RETURNS bytea
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_text text;
    v_envelope json;
    v_input text;
    v_options text;
    v_renamed text;
BEGIN
    IF NOT horsies_stored_code_words_in(p_inline) THEN
        RETURN p_inline;
    END IF;
    IF p_version IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'the rerun input of % has version %, which the code rewrite does not read',
            p_subject, COALESCE(p_version::text, 'NULL')
            USING ERRCODE = 'data_exception';
    END IF;
    v_text := convert_from(p_inline, 'UTF8');
    v_envelope := v_text::json;
    v_input := (v_envelope -> 'input')::text;
    v_options := (v_envelope -> 'options')::text;
    IF ('{"input":' || v_input || ',"options":' || v_options || '}') IS DISTINCT FROM v_text THEN
        RAISE EXCEPTION 'the rerun input of % (version 1) is not in the form that the code rewrite reads', p_subject
            USING ERRCODE = 'data_exception';
    END IF;
    v_renamed := CASE json_typeof(v_envelope -> 'options')
        WHEN 'object' THEN horsies_stored_retry_codes_renamed(v_options, 'the rerun input of ' || p_subject)
        ELSE v_options
    END;
    IF v_renamed = v_options THEN
        RETURN p_inline;
    END IF;
    RETURN convert_to('{"input":' || v_input || ',"options":' || v_renamed || '}', 'UTF8');
END;
$$;

-- horsies_stored_digest_renamed(p_old, p_new, p_digest): the digest of a value that the code rewrite changed from
-- p_old to p_new. sha256(p_new) when p_digest is sha256(p_old); p_digest when the value did not change, or when
-- p_digest is not the digest of p_old (a digest mismatch stays a mismatch).
CREATE FUNCTION horsies_stored_digest_renamed(p_old bytea, p_new bytea, p_digest bytea) RETURNS bytea
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT CASE
        WHEN p_new IS NOT DISTINCT FROM p_old THEN p_digest
        WHEN p_digest IS DISTINCT FROM sha256(p_old) THEN p_digest
        ELSE sha256(p_new)
    END
$$;

-- horsies_stored_history_code_renamed(p_code, p_kind): the error code of a history row with its new text. A renamed
-- built-in code takes its new text. WORKFLOW_CHECK_FAILED takes RUN_CHECK_FAILED on the two orphan kinds
-- (CANCEL_ORPHAN, CANCEL_ORPHAN_SWEEP), whose writers store it; on another kind it is a custom code and stays. NULL
-- gives NULL.
CREATE FUNCTION horsies_stored_history_code_renamed(p_code text, p_kind text) RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT CASE
        WHEN p_code = 'WORKFLOW_CHECK_FAILED' AND p_kind IN ('CANCEL_ORPHAN', 'CANCEL_ORPHAN_SWEEP')
            THEN 'RUN_CHECK_FAILED'
        ELSE COALESCE((SELECT r.new_code FROM horsies_stored_code_renames() AS r WHERE r.old_code = p_code), p_code)
    END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Stored keys: the map and the rewrite functions
------------------------------------------------------------------------------------------------------------------------

-- Migration 1035 renamed the stored keys of the run tables. This migration renames them in the live task inputs and
-- in the history results, after the code rewrite of the same value: a data form names the new text of its code.

-- BEGIN STORED KEYS made by tools/run-tables-migration/stored_codes.py
-- The stored keys and key values with a run word (tools/run-tables-migration/edits.py, KEY_RENAMES) take their new
-- text. The functions below hold the map and rewrite one stored text; the rewrite statements read them, and the
-- migration drops them at its end.
-- horsies_stored_key_renames(): every stored key whose text this migration changes, with the old and the new
-- text.
CREATE FUNCTION horsies_stored_key_renames() RETURNS TABLE(old_key text, new_key text)
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
        ('__h_workflow_ctx__', '__h_graph_context__'),
        ('__h_workflow_meta__', '__h_graph_meta__'),
        ('workflow_id', 'run_id'),
        ('task_index', 'node_index'),
        ('output_task_index', 'output_node_index'),
        ('sub_workflow_id', 'child_run_id'),
        ('sub_workflow_summary', 'child_run_summary')
$$;

-- horsies_stored_engine_keys(): the reserved engine keys (prefix __h_) of horsies_stored_key_renames(). Each
-- is renamed where it opens a member; the keys at the top level of the object under it are renamed too.
CREATE FUNCTION horsies_stored_engine_keys() RETURNS TABLE(old_key text, new_key text)
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
        ('__h_workflow_ctx__', '__h_graph_context__'),
        ('__h_workflow_meta__', '__h_graph_meta__')
$$;

-- horsies_stored_error_keys(): the keys of horsies_stored_key_renames() at the top level of a stored error
-- object, renamed in every error object of a result envelope and of a run error.
CREATE FUNCTION horsies_stored_error_keys() RETURNS TABLE(old_key text, new_key text)
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
        ('sub_workflow_id', 'child_run_id'),
        ('sub_workflow_summary', 'child_run_summary')
$$;

-- horsies_stored_error_data_forms(): the data that the engine writes with a built-in code (its new text), as
-- the old keys in writer order. The keys and values of a data object are renamed only when its error has the
-- code and its members are these, in this order: a user value can hold a key with an old text.
CREATE FUNCTION horsies_stored_error_data_forms() RETURNS TABLE(code text, members text[])
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
        ('RUN_OUTPUT_SKIPPED', ARRAY['workflow_id', 'output_node_id', 'output_task_index', 'output_task_name']),
        ('RESULT_DESERIALIZATION_ERROR', ARRAY['workflow_id', 'output_node_id', 'output_task_index', 'output_task_name']),
        ('RESULT_DESERIALIZATION_ERROR', ARRAY['workflow_id']),
        ('CHILD_GRAPH_DEPTH_LIMIT_REACHED', ARRAY['workflow_id', 'task_index']),
        ('RUN_ENQUEUE_FAILED', ARRAY['workflow_id', 'task_index']),
        ('WORKER_SERIALIZATION_ERROR', ARRAY['workflow_id', 'task_index']),
        ('RUN_RECOVERY_LIMIT_REACHED', ARRAY['workflow_id', 'case', 'task_index', 'failed_passes', 'exception_type']),
        ('RUN_START_INCOMPLETE', ARRAY['workflow_id', 'recovery']),
        ('RUN_EXPIRED', ARRAY['policy', 'older_than_seconds'])
$$;

-- horsies_stored_key_value_renames(): the string values of a data key (its old text) that take a new text,
-- inside the data forms of horsies_stored_error_data_forms() only.
CREATE FUNCTION horsies_stored_key_value_renames() RETURNS TABLE(data_key text, old_value text, new_value text)
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
        ('case', 'ready_subworkflow_not_started', 'ready_child_graph_not_started'),
        ('case', 'terminal_workflow_running', 'all_nodes_terminal_run_active'),
        ('policy', 'paused_workflow_cancel_after', 'paused_run_cancel_after')
$$;

-- horsies_stored_old_engine_key_pattern(): the pattern of an old engine key that opens a member, anchored at "{" or
-- ",", with white space allowed. The end check of a migration reads it.
CREATE FUNCTION horsies_stored_old_engine_key_pattern() RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT '[{,]\s*"(' || string_agg(k.old_key, '|' ORDER BY k.old_key) || ')"\s*:' FROM horsies_stored_engine_keys() AS k
$$;

-- horsies_stored_object_text(p_object): the JSON object p_object built again from its members, in their order, each
-- value with its stored text, with no white space: the form that every writer writes. NULL gives NULL.
CREATE FUNCTION horsies_stored_object_text(p_object json) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
AS $$
    SELECT '{' || coalesce(string_agg(to_json(e.key)::text || ':' || e.value::text, ',' ORDER BY e.position), '') || '}'
    FROM json_each(p_object) WITH ORDINALITY AS e(key, value, position)
$$;

-- horsies_stored_key_candidate(p_text): whether p_text holds a text that the key rewrite reads: an old engine key or
-- error key in quotes, or the code object of a code with a data form. A text with none needs no parse.
CREATE FUNCTION horsies_stored_key_candidate(p_text text) RETURNS boolean
    LANGUAGE sql IMMUTABLE STRICT
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM (SELECT k.old_key FROM horsies_stored_engine_keys() AS k
              UNION ALL
              SELECT k.old_key FROM horsies_stored_error_keys() AS k) AS k
        WHERE strpos(p_text, to_json(k.old_key)::text) > 0
    ) OR EXISTS (
        SELECT 1
        FROM (SELECT DISTINCT f.code FROM horsies_stored_error_data_forms() AS f) AS f
        WHERE strpos(p_text, '{"__builtin_task_code__":' || to_json(f.code)::text || '}') > 0
    )
$$;

-- horsies_stored_data_renamed(p_code, p_data): the data object p_data of an error with the built-in code p_code (NULL
-- for a custom code) with the keys of horsies_stored_key_renames() and the values of
-- horsies_stored_key_value_renames() in their new text, when p_code and the members of p_data, in order, are a form
-- of horsies_stored_error_data_forms(). Any other data keeps its text. form_broken: the data must change and is not
-- in the compact form (then it keeps its text).
CREATE FUNCTION horsies_stored_data_renamed(p_code text, p_data json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_data::text;
    form_broken := FALSE;
    IF p_code IS NULL OR p_data IS NULL OR json_typeof(p_data) <> 'object' THEN
        RETURN;
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM horsies_stored_error_data_forms() AS f
        WHERE f.code = p_code
          AND f.members = ARRAY(
              SELECT e.key FROM json_each(p_data) WITH ORDINALITY AS e(key, value, position) ORDER BY e.position
          )
    ) THEN
        RETURN;
    END IF;
    SELECT horsies_stored_object_text(p_data),
           '{' || string_agg(
               to_json(coalesce(k.new_key, e.key))::text || ':' || coalesce(to_json(v.new_value)::text, e.value::text),
               ',' ORDER BY e.position
           ) || '}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_data) WITH ORDINALITY AS e(key, value, position)
    LEFT JOIN horsies_stored_key_renames() AS k ON k.old_key = e.key
    LEFT JOIN horsies_stored_key_value_renames() AS v
        ON v.data_key = e.key AND to_json(v.old_value)::text = e.value::text;
    IF v_rebuilt = v_kept THEN
        RETURN;
    END IF;
    IF v_kept <> p_data::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_error_renamed(p_error): the error object p_error with each key of horsies_stored_error_keys() in
-- its new text and its data renamed by horsies_stored_data_renamed. Every other member keeps its text. form_broken:
-- the error or its data must change and is not in the compact form (then the error keeps its text).
CREATE FUNCTION horsies_stored_error_renamed(p_error json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_code text;
    v_data record;
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_error::text;
    form_broken := FALSE;
    IF json_typeof(p_error) <> 'object' THEN
        RETURN;
    END IF;
    IF json_typeof(p_error -> 'error_code') = 'object' THEN
        v_code := p_error -> 'error_code' ->> '__builtin_task_code__';
    END IF;
    SELECT d.renamed, d.form_broken INTO v_data FROM horsies_stored_data_renamed(v_code, p_error -> 'data') AS d;
    SELECT horsies_stored_object_text(p_error),
           '{' || string_agg(
               to_json(coalesce(k.new_key, e.key))::text || ':'
                   || CASE WHEN e.key = 'data' THEN coalesce(v_data.renamed, e.value::text) ELSE e.value::text END,
               ',' ORDER BY e.position
           ) || '}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_error) WITH ORDINALITY AS e(key, value, position)
    LEFT JOIN horsies_stored_error_keys() AS k ON k.old_key = e.key;
    IF v_data.form_broken THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    IF v_rebuilt = v_kept THEN
        RETURN;
    END IF;
    IF v_kept <> p_error::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_envelope_renamed(p_envelope): the task result envelope p_envelope with its err renamed by
-- horsies_stored_error_renamed. Every other member keeps its text. form_broken: as horsies_stored_error_renamed, or
-- the envelope must change and is not in the compact form (then it keeps its text).
CREATE FUNCTION horsies_stored_envelope_renamed(p_envelope json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_error record;
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_envelope::text;
    form_broken := FALSE;
    IF json_typeof(p_envelope -> 'err') IS DISTINCT FROM 'object' THEN
        RETURN;
    END IF;
    SELECT r.renamed, r.form_broken INTO v_error FROM horsies_stored_error_renamed(p_envelope -> 'err') AS r;
    form_broken := v_error.form_broken;
    IF v_error.renamed = (p_envelope -> 'err')::text THEN
        RETURN;
    END IF;
    SELECT horsies_stored_object_text(p_envelope),
           '{' || string_agg(
               to_json(e.key)::text || ':' || CASE WHEN e.key = 'err' THEN v_error.renamed ELSE e.value::text END,
               ',' ORDER BY e.position
           ) || '}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_envelope) WITH ORDINALITY AS e(key, value, position);
    IF v_kept <> p_envelope::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_engine_object_renamed(p_object): the value p_object of an engine key. An object takes each key of
-- horsies_stored_key_renames() at its top level in the new text; every value keeps its text. Another value keeps
-- its text. form_broken: the object must change and is not in the compact form (then it keeps its text).
CREATE FUNCTION horsies_stored_engine_object_renamed(p_object json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_object::text;
    form_broken := FALSE;
    IF json_typeof(p_object) <> 'object' THEN
        RETURN;
    END IF;
    SELECT horsies_stored_object_text(p_object),
           '{' || coalesce(string_agg(
               to_json(coalesce(k.new_key, e.key))::text || ':' || e.value::text, ',' ORDER BY e.position
           ), '') || '}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_object) WITH ORDINALITY AS e(key, value, position)
    LEFT JOIN horsies_stored_key_renames() AS k ON k.old_key = e.key;
    IF v_rebuilt = v_kept THEN
        RETURN;
    END IF;
    IF v_kept <> p_object::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_key_parts(p_value, p_depth): the parts of the JSON value p_value that the key rewrite reads, in text
-- order: each task result envelope (an object with the member __h_task_result__; ENVELOPE) and each member of an
-- object whose key is an old engine key (ENGINE_MEMBER, with the key). The walk reads into a value only when its text
-- holds "__h_, and it does not read into an envelope; it reads into an engine member. p_depth is the level of
-- p_value (1 for a document); a level above 300 raises 54000 (program_limit_exceeded): the strict
-- read rule of the writers bounds a stored value below it.
CREATE FUNCTION horsies_stored_key_parts(p_value json, p_depth integer)
    RETURNS TABLE(part_kind text, engine_key text, part_text text)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_member record;
BEGIN
    IF p_depth > 300 THEN
        RAISE EXCEPTION 'a stored JSON value is deeper than % levels at the key rewrite', 300
            USING ERRCODE = 'program_limit_exceeded';
    END IF;
    CASE json_typeof(p_value)
        WHEN 'object' THEN
            IF (p_value -> '__h_task_result__') IS NOT NULL THEN
                RETURN QUERY SELECT 'ENVELOPE'::text, NULL::text, p_value::text;
                RETURN;
            END IF;
            FOR v_member IN SELECT e.key, e.value FROM json_each(p_value) AS e LOOP
                IF EXISTS (SELECT 1 FROM horsies_stored_engine_keys() AS k WHERE k.old_key = v_member.key) THEN
                    RETURN QUERY SELECT 'ENGINE_MEMBER'::text, v_member.key, v_member.value::text;
                END IF;
                IF strpos(v_member.value::text, '"__h_') > 0 THEN
                    RETURN QUERY SELECT * FROM horsies_stored_key_parts(v_member.value, p_depth + 1);
                END IF;
            END LOOP;
        WHEN 'array' THEN
            FOR v_member IN SELECT e.value FROM json_array_elements(p_value) AS e LOOP
                IF strpos(v_member.value::text, '"__h_') > 0 THEN
                    RETURN QUERY SELECT * FROM horsies_stored_key_parts(v_member.value, p_depth + 1);
                END IF;
            END LOOP;
        ELSE
            NULL;
    END CASE;
END;
$$;

-- horsies_stored_nul_free(p_text): p_text with each \u0000 escape replaced by the escape of a private-use character
-- that p_text does not hold (marker), and the marker; marker is NULL when p_text holds no \u0000. PostgreSQL does not
-- read \u0000 into text, and the walk reads keys and values; the marker goes back to \u0000 after the rewrite. The
-- marker has one backslash, at its start, so each marker in the result stands where a \u0000 stood. form_broken: the
-- text holds \u0000 and each of the 4096 markers. NULL gives NULL.
CREATE FUNCTION horsies_stored_nul_free(p_text text, OUT nul_free text, OUT marker text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
BEGIN
    nul_free := p_text;
    form_broken := FALSE;
    IF strpos(p_text, '\u0000') = 0 THEN
        RETURN;
    END IF;
    SELECT m.text INTO marker
    FROM generate_series(0, 4095) AS g(n),
         LATERAL (SELECT '\ue' || lpad(to_hex(g.n), 3, '0')) AS m(text)
    WHERE strpos(p_text, m.text) = 0
    ORDER BY g.n
    LIMIT 1;
    IF marker IS NULL THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    nul_free := replace(p_text, '\u0000', marker);
END;
$$;

-- horsies_stored_parts_renamed(p_document): the document p_document, with no \u0000 escape, with each engine member
-- renamed (its key, anchored at "{" or ",", and the keys of its object) and each envelope renamed by
-- horsies_stored_envelope_renamed. The engine members go first: the rebuild of a member keeps the text of the
-- envelopes inside it. Every other byte stays. form_broken: a part must change and is not in the compact form.
-- Raises the error of the JSON read when p_document is not JSON, and 54000 above 300 levels.
CREATE FUNCTION horsies_stored_parts_renamed(p_document text, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_part record;
    v_new record;
    v_new_key text;
    v_before text;
BEGIN
    renamed := p_document;
    form_broken := FALSE;
    FOR v_part IN
        SELECT DISTINCT p.part_kind, p.engine_key, p.part_text,
               CASE p.part_kind WHEN 'ENGINE_MEMBER' THEN 1 WHEN 'ENVELOPE' THEN 2 END AS step
        FROM horsies_stored_key_parts(p_document::json, 1) AS p
        ORDER BY step, p.part_text
    LOOP
        v_before := renamed;
        CASE v_part.part_kind
            WHEN 'ENGINE_MEMBER' THEN
                SELECT r.renamed, r.form_broken INTO v_new
                FROM horsies_stored_engine_object_renamed(v_part.part_text::json) AS r;
                SELECT k.new_key INTO v_new_key FROM horsies_stored_engine_keys() AS k WHERE k.old_key = v_part.engine_key;
                renamed := replace(
                    renamed,
                    '{' || to_json(v_part.engine_key)::text || ':' || v_part.part_text,
                    '{' || to_json(v_new_key)::text || ':' || v_new.renamed
                );
                renamed := replace(
                    renamed,
                    ',' || to_json(v_part.engine_key)::text || ':' || v_part.part_text,
                    ',' || to_json(v_new_key)::text || ':' || v_new.renamed
                );
                -- The key always changes, so an unchanged text means that the member is not in the compact form: its
                -- key does not stand right after "{" or "," or right before its value.
                form_broken := form_broken OR v_new.form_broken OR renamed = v_before;
            WHEN 'ENVELOPE' THEN
                SELECT r.renamed, r.form_broken INTO v_new
                FROM horsies_stored_envelope_renamed(v_part.part_text::json) AS r;
                renamed := replace(renamed, v_part.part_text, v_new.renamed);
                form_broken := form_broken OR v_new.form_broken
                    OR (v_new.renamed <> v_part.part_text AND renamed = v_before);
        END CASE;
    END LOOP;
END;
$$;

-- horsies_stored_document_keys_renamed(p_document): the stored document p_document (a task result or a task input)
-- renamed by horsies_stored_parts_renamed, read through horsies_stored_nul_free. form_broken: the text does not read
-- as JSON, is deeper than 300 levels, or a part must change and is not in the compact form; then the
-- text stays. NULL gives NULL.
CREATE FUNCTION horsies_stored_document_keys_renamed(p_document text, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_read record;
BEGIN
    renamed := p_document;
    form_broken := FALSE;
    IF NOT horsies_stored_key_candidate(p_document) THEN
        RETURN;
    END IF;
    SELECT f.nul_free, f.marker, f.form_broken INTO v_read FROM horsies_stored_nul_free(p_document) AS f;
    IF v_read.form_broken THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    BEGIN
        SELECT r.renamed, r.form_broken INTO renamed, form_broken
        FROM horsies_stored_parts_renamed(v_read.nul_free) AS r;
    EXCEPTION
        WHEN data_exception OR program_limit_exceeded THEN
            form_broken := TRUE;
    END;
    IF form_broken THEN
        renamed := p_document;
    ELSIF v_read.marker IS NOT NULL THEN
        renamed := replace(renamed, v_read.marker, '\u0000');
    END IF;
END;
$$;

-- horsies_stored_error_keys_renamed(p_error): the stored error object p_error (a run error) renamed by
-- horsies_stored_error_renamed, read through horsies_stored_nul_free. form_broken: the text does not read as JSON,
-- or as there; then the text stays. NULL gives NULL.
CREATE FUNCTION horsies_stored_error_keys_renamed(p_error text, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_read record;
BEGIN
    renamed := p_error;
    form_broken := FALSE;
    IF NOT horsies_stored_key_candidate(p_error) THEN
        RETURN;
    END IF;
    SELECT f.nul_free, f.marker, f.form_broken INTO v_read FROM horsies_stored_nul_free(p_error) AS f;
    IF v_read.form_broken THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    BEGIN
        SELECT r.renamed, r.form_broken INTO renamed, form_broken
        FROM horsies_stored_error_renamed(v_read.nul_free::json) AS r;
    EXCEPTION
        WHEN data_exception THEN
            form_broken := TRUE;
    END;
    IF form_broken THEN
        renamed := p_error;
    ELSIF v_read.marker IS NOT NULL THEN
        renamed := replace(renamed, v_read.marker, '\u0000');
    END IF;
END;
$$;
-- END STORED KEYS made by tools/run-tables-migration/stored_codes.py

-- horsies_stored_document_renamed(p_document, p_subject): the stored document p_document (a task input or a task
-- result) with its keys renamed by horsies_stored_document_keys_renamed. A text that holds no text of the key map is
-- returned as it is. Fails closed with 22000 (data_exception), naming p_subject:
-- - when the document must change and is not in the form of the writers. The form check below refuses such a
--   document before the first write, so here it is a defect of that check;
-- - when, after the rewrite, an old engine key opens a member (white space allowed), or the rewrite run again would
--   change the text or cannot read it (the end check of migration 1035, here for each row: it finds a defect of the
--   rewrite, so it stops at the first row).
-- NULL gives NULL.
CREATE FUNCTION horsies_stored_document_renamed(p_document text, p_subject text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_first record;
    v_again record;
BEGIN
    IF p_document IS NULL OR NOT horsies_stored_key_candidate(p_document) THEN
        RETURN p_document;
    END IF;
    SELECT k.renamed, k.form_broken INTO v_first FROM horsies_stored_document_keys_renamed(p_document) AS k;
    IF v_first.form_broken THEN
        RAISE EXCEPTION 'stored values that the key rewrite cannot read in the form of the writers: %', p_subject
            USING ERRCODE = 'data_exception';
    END IF;
    SELECT k.renamed, k.form_broken INTO v_again FROM horsies_stored_document_keys_renamed(v_first.renamed) AS k;
    IF v_first.renamed ~ horsies_stored_old_engine_key_pattern()
       OR v_again.form_broken
       OR v_again.renamed <> v_first.renamed THEN
        RAISE EXCEPTION 'a stored key with its old text is left after the key rewrite: %', p_subject
            USING ERRCODE = 'data_exception';
    END IF;
    RETURN v_first.renamed;
END;
$$;

-- horsies_stored_result_renamed(p_payload, p_subject): the UTF-8 JSON text p_payload (a history result) with its code
-- objects renamed by horsies_stored_code_payload_renamed and then its keys by horsies_stored_document_renamed. Fails
-- closed as those two. NULL gives NULL.
CREATE FUNCTION horsies_stored_result_renamed(p_payload bytea, p_subject text) RETURNS bytea
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_coded bytea := horsies_stored_code_payload_renamed(p_payload, p_subject);
    v_text text;
BEGIN
    IF v_coded IS NULL THEN
        RETURN NULL;
    END IF;
    v_text := convert_from(v_coded, 'UTF8');
    IF NOT horsies_stored_key_candidate(v_text) THEN
        RETURN v_coded;
    END IF;
    RETURN convert_to(horsies_stored_document_renamed(v_text, p_subject), 'UTF8');
END;
$$;

-- The form check, before the first write of horsies_tasks and of the history. The key rewrite rebuilds each object
-- that it changes from its parsed members, and keeps every value text; it reads the form that every writer writes
-- (compact JSON, keys in writer order). A stored text that does not read as JSON, or an object that must change and
-- is not in that form, would be left or changed in another way: the check refuses the migration with 22000
-- (data_exception) and each place with its row count, and nothing of this migration is written. The check reads each
-- text after the code rewrite, as the rewrite statements below do: a data form names the new text of its code. It
-- parses only a text that holds an old engine or error key, or a code object (the code rewrite can make a code object
-- one of a data form); any other text holds nothing that the key rewrite changes.
DO $stored_key_form_check$
DECLARE
    v_refused text;
BEGIN
    SELECT string_agg(format('%s (%s rows)', b.place, b.row_count), '; ' ORDER BY b.place COLLATE "C")
    INTO v_refused
    FROM (
        SELECT 'horsies_tasks.input' AS place, count(*) AS row_count
        FROM horsies_tasks AS t
        WHERE CASE
            WHEN horsies_stored_key_candidate(t.input) OR strpos(t.input, '"__builtin_task_code__"') > 0
                THEN (horsies_stored_document_keys_renamed(
                    horsies_stored_code_tags_renamed(t.input, 'horsies_tasks.input of the task ' || t.id::text)
                )).form_broken
            ELSE FALSE
        END
        UNION ALL
        SELECT 'horsies_task_history.result_payload', count(*)
        FROM horsies_task_history AS h, convert_from(h.result_payload, 'UTF8') AS r(payload)
        WHERE CASE
            WHEN horsies_stored_key_candidate(r.payload) OR strpos(r.payload, '"__builtin_task_code__"') > 0
                THEN (horsies_stored_document_keys_renamed(
                    horsies_stored_code_tags_renamed(
                        r.payload, 'horsies_task_history.result_payload of the task ' || h.task_id::text
                    )
                )).form_broken
            ELSE FALSE
        END
    ) AS b
    WHERE b.row_count > 0;
    IF v_refused IS NOT NULL THEN
        RAISE EXCEPTION 'stored values that the key rewrite cannot read in the form of the writers: %', v_refused
            USING ERRCODE = 'data_exception';
    END IF;
END
$stored_key_form_check$;

------------------------------------------------------------------------------------------------------------------------
-- Task origin, run link, driver input and schedule slot (horsies_tasks)
------------------------------------------------------------------------------------------------------------------------

-- The fingerprint CHECK and the orphan scan index read the boolean: they go before the type change and come back on
-- task_origin. One statement changes the column, adds the new ones, rewrites the stored codes of the input and of the
-- retry_for list of the options, and reads the new CHECKs, so the table is rewritten once.
ALTER TABLE horsies_tasks DROP CONSTRAINT horsies_tasks_command_fingerprint_by_origin;
DROP INDEX idx_horsies_tasks_orphan_recovery_scan;
ALTER TABLE horsies_tasks RENAME COLUMN is_workflow_task TO task_origin;
ALTER TABLE horsies_tasks
    ALTER COLUMN task_origin TYPE text USING CASE WHEN task_origin THEN 'GRAPH_NODE' ELSE 'PLAIN' END,
    ALTER COLUMN input DROP NOT NULL,
    ALTER COLUMN input TYPE text USING horsies_stored_document_renamed(
        horsies_stored_code_tags_renamed(input, 'horsies_tasks.input of the task ' || id::text),
        'horsies_tasks.input of the task ' || id::text
    ),
    ALTER COLUMN task_options TYPE text USING horsies_stored_retry_codes_renamed(
        task_options, 'the task ' || id::text
    ),
    ADD COLUMN run_id uuid,
    ADD COLUMN schedule_name character varying(255),
    ADD COLUMN scheduled_for timestamp with time zone,
    ADD CONSTRAINT horsies_tasks_task_origin_known CHECK (
        task_origin IN ('PLAIN', 'GRAPH_NODE', 'RUN_ACTION', 'RUN_REACTION', 'DURABLE_TURN', 'QUEUED_STEP')
    ),
    -- Each arm names IS NOT NULL: without it a NULL makes the arm NULL and the CHECK passes.
    ADD CONSTRAINT horsies_tasks_command_fingerprint_by_origin CHECK (
        (
            task_origin <> 'PLAIN'
            AND command_fingerprint IS NULL
            AND command_fingerprint_version IS NULL
        )
        OR (
            task_origin = 'PLAIN'
            AND command_fingerprint IS NOT NULL
            AND command_fingerprint_version IS NOT NULL
            AND octet_length(command_fingerprint) = 32
            AND command_fingerprint_version > 0
        )
    ),
    ADD CONSTRAINT horsies_tasks_run_link_by_origin CHECK (
        (task_origin IN ('RUN_ACTION', 'RUN_REACTION', 'DURABLE_TURN', 'QUEUED_STEP')) = (run_id IS NOT NULL)
    ),
    ADD CONSTRAINT horsies_tasks_input_by_origin CHECK ((task_origin = 'DURABLE_TURN') = (input IS NULL)),
    ADD CONSTRAINT horsies_tasks_schedule_slot_pair CHECK ((schedule_name IS NULL) = (scheduled_for IS NULL));

-- Every row of the rewritten table has no link, so the check of the new foreign key finds no row to read in
-- horsies_runs.
ALTER TABLE horsies_tasks
    ADD CONSTRAINT horsies_tasks_run_id_fkey FOREIGN KEY (run_id) REFERENCES horsies_runs (id) ON DELETE NO ACTION;

CREATE INDEX idx_horsies_tasks_orphan_recovery_scan
    ON horsies_tasks USING btree (created_at, id)
    WHERE task_origin = 'GRAPH_NODE' AND status IN ('CLAIMED', 'PENDING');

-- The live-task guard of a run reads the linked tasks of one run.
CREATE INDEX idx_horsies_tasks_run_id
    ON horsies_tasks USING btree (run_id)
    WHERE run_id IS NOT NULL;

------------------------------------------------------------------------------------------------------------------------
-- Stored built-in codes of the attempt rows (horsies_task_attempts)
------------------------------------------------------------------------------------------------------------------------

-- The code of an attempt row is a plain text. A custom code cannot have the text of a built-in code, so the code is
-- read by value.
UPDATE horsies_task_attempts AS a
SET error_code = r.new_code
FROM horsies_stored_code_renames() AS r
WHERE a.error_code = r.old_code;

------------------------------------------------------------------------------------------------------------------------
-- Task origin, history run link and kinds (horsies_task_history and every leaf)
------------------------------------------------------------------------------------------------------------------------

-- A pending record whose result is in history (recovery_source HISTORY) holds the digest of that history payload,
-- and phase 2 compares the two (SOURCE_DIGEST_MISMATCH). A pending record whose digest is the digest of a history
-- payload that the code and key rewrite below changes takes the digest of the new payload. This statement reads the
-- history rows before the rewrite and computes the new digest with the functions of the rewrite, so after the rewrite
-- the pending digest and the history digest are equal. It runs before the rewrite because it matches the pending
-- digest with the history digest of the old payload: after the rewrite the history holds the new digest, and a
-- pending digest that differed from the old one could not be told from one that was equal. A pending digest that
-- differs from the history digest stays: the mismatch stays.
UPDATE horsies_run_phase2_pending AS p
SET result_digest = c.new_digest
FROM horsies_task_history AS h
CROSS JOIN LATERAL (
    SELECT horsies_stored_digest_renamed(
        h.result_payload,
        horsies_stored_result_renamed(
            h.result_payload, 'horsies_task_history.result_payload of the task ' || h.task_id::text
        ),
        h.result_digest
    ) AS new_digest
) AS c
WHERE p.recovery_source = 'HISTORY'
  AND h.task_id = p.task_id
  AND h.retention_class_key = p.history_class
  AND h.terminal_at = p.history_anchor
  AND p.result_digest = h.result_digest
  AND c.new_digest <> h.result_digest;

-- The rerun input CHECK reads the boolean and the kind CHECKs list the old kind names: they go before the type
-- changes and come back in the new form. One statement changes both columns on every leaf, rewrites the stored codes
-- (the error code, the result, the attempt archive and the rerun input, each with its digest), and reads the new
-- CHECKs. A digest takes the digest of its new value only when it was the digest of the old value.
ALTER TABLE horsies_task_history
    DROP CONSTRAINT horsies_task_history_rerun_input_shape,
    DROP CONSTRAINT horsies_task_history_kind_known,
    DROP CONSTRAINT horsies_task_history_result_domain;
ALTER TABLE horsies_task_history RENAME COLUMN is_workflow_task TO task_origin;
ALTER TABLE horsies_task_history RENAME COLUMN workflow_id TO run_id;
ALTER TABLE horsies_task_history
    ALTER COLUMN task_origin TYPE text USING CASE WHEN task_origin THEN 'GRAPH_NODE' ELSE 'PLAIN' END,
    ALTER COLUMN terminalization_kind TYPE character varying(32) USING CASE terminalization_kind
            WHEN 'PAUSE_ABANDON_WORKFLOW' THEN 'PAUSE_ABANDON_SWEEP'
            WHEN 'WORKFLOW_CANCEL_CLAIM' THEN 'RUN_CANCEL_CLAIM'
            WHEN 'WORKFLOW_CANCEL_CLAIM_BATCH' THEN 'RUN_CANCEL_CLAIM_BATCH'
            WHEN 'WORKFLOW_CANCEL_WORKFLOW' THEN 'RUN_CANCEL_SWEEP'
            ELSE terminalization_kind
        END,
    ALTER COLUMN error_code TYPE text USING horsies_stored_history_code_renamed(error_code, terminalization_kind),
    ALTER COLUMN result_payload TYPE bytea USING horsies_stored_result_renamed(
        result_payload, 'horsies_task_history.result_payload of the task ' || task_id::text
    ),
    ALTER COLUMN result_digest TYPE bytea USING horsies_stored_digest_renamed(
        result_payload,
        horsies_stored_result_renamed(
            result_payload, 'horsies_task_history.result_payload of the task ' || task_id::text
        ),
        result_digest
    ),
    ALTER COLUMN attempt_snapshot TYPE bytea USING horsies_stored_archive_codes_renamed(
        attempt_snapshot, attempt_archive_version, 'the task ' || task_id::text
    ),
    ALTER COLUMN attempt_snapshot_digest TYPE bytea USING horsies_stored_digest_renamed(
        attempt_snapshot,
        horsies_stored_archive_codes_renamed(attempt_snapshot, attempt_archive_version, 'the task ' || task_id::text),
        attempt_snapshot_digest
    ),
    ALTER COLUMN rerun_input_inline TYPE bytea USING horsies_stored_rerun_codes_renamed(
        rerun_input_inline, rerun_input_version, 'the task ' || task_id::text
    ),
    ALTER COLUMN rerun_input_digest TYPE bytea USING horsies_stored_digest_renamed(
        rerun_input_inline,
        horsies_stored_rerun_codes_renamed(rerun_input_inline, rerun_input_version, 'the task ' || task_id::text),
        rerun_input_digest
    ),
    ADD CONSTRAINT horsies_task_history_task_origin_known CHECK (
        task_origin IN ('PLAIN', 'GRAPH_NODE', 'RUN_ACTION', 'RUN_REACTION', 'QUEUED_STEP')
    ),
    ADD CONSTRAINT horsies_task_history_run_link_by_origin CHECK (
        (task_origin = 'PLAIN' AND run_id IS NULL)
        OR task_origin = 'GRAPH_NODE'
        OR (task_origin IN ('RUN_ACTION', 'RUN_REACTION', 'QUEUED_STEP') AND run_id IS NOT NULL)
    ),
    -- The 16 terminalization kinds. Every leaf is a PARTITION OF this table and inherits the CHECK.
    ADD CONSTRAINT horsies_task_history_kind_known CHECK (
        terminalization_kind IN (
            'COMPLETE_LOCKED', 'COMPLETE_FUSED', 'FAIL_RUNNING', 'FAIL_STALE',
            'EXPIRE_CLAIMED', 'EXPIRE_PENDING', 'CANCEL_ADMIN', 'CANCEL_ORPHAN',
            'CANCEL_ORPHAN_SWEEP', 'PAUSE_ABANDON_CLAIM', 'PAUSE_ABANDON_CLAIM_BATCH',
            'PAUSE_ABANDON_SWEEP', 'RUN_CANCEL_CLAIM', 'RUN_CANCEL_CLAIM_BATCH',
            'RUN_CANCEL_SWEEP', 'RUN_CANCEL_RUNNING'
        )
    ),
    ADD CONSTRAINT horsies_task_history_result_domain CHECK (
        terminalization_kind NOT IN ('CANCEL_ADMIN', 'RUN_CANCEL_RUNNING')
        OR (result_payload IS NULL AND result_digest IS NULL)
    ),
    ADD CONSTRAINT horsies_task_history_rerun_input_shape CHECK (
        (
            rerun_input_disposition = 'INLINE'
            AND status <> 'COMPLETED'
            AND task_origin IN ('PLAIN', 'RUN_REACTION')
            AND rerun_input_version IS NOT NULL
            AND rerun_input_digest IS NOT NULL
            AND rerun_input_inline IS NOT NULL
        )
        OR (
            rerun_input_disposition IN ('OVER_BOUND', 'DECLINED_BY_POLICY')
            AND status <> 'COMPLETED'
            AND task_origin IN ('PLAIN', 'RUN_REACTION')
            AND rerun_input_version IS NULL
            AND rerun_input_digest IS NULL
            AND rerun_input_inline IS NULL
        )
        OR (
            rerun_input_disposition = 'NEVER_ELIGIBLE'
            AND rerun_input_version IS NULL
            AND rerun_input_digest IS NULL
            AND rerun_input_inline IS NULL
        )
    );

DROP FUNCTION horsies_stored_result_renamed(bytea, text);
DROP FUNCTION horsies_stored_document_renamed(text, text);
-- BEGIN STORED KEY DROPS made by tools/run-tables-migration/stored_codes.py
DROP FUNCTION horsies_stored_document_keys_renamed(text);
DROP FUNCTION horsies_stored_error_keys_renamed(text);
DROP FUNCTION horsies_stored_parts_renamed(text);
DROP FUNCTION horsies_stored_nul_free(text);
DROP FUNCTION horsies_stored_key_parts(json, integer);
DROP FUNCTION horsies_stored_envelope_renamed(json);
DROP FUNCTION horsies_stored_engine_object_renamed(json);
DROP FUNCTION horsies_stored_error_renamed(json);
DROP FUNCTION horsies_stored_data_renamed(text, json);
DROP FUNCTION horsies_stored_key_candidate(text);
DROP FUNCTION horsies_stored_object_text(json);
DROP FUNCTION horsies_stored_old_engine_key_pattern();
DROP FUNCTION horsies_stored_key_value_renames();
DROP FUNCTION horsies_stored_error_data_forms();
DROP FUNCTION horsies_stored_error_keys();
DROP FUNCTION horsies_stored_engine_keys();
DROP FUNCTION horsies_stored_key_renames();
-- END STORED KEY DROPS made by tools/run-tables-migration/stored_codes.py
DROP FUNCTION horsies_stored_history_code_renamed(text, text);
DROP FUNCTION horsies_stored_digest_renamed(bytea, bytea, bytea);
DROP FUNCTION horsies_stored_rerun_codes_renamed(bytea, smallint, text);
DROP FUNCTION horsies_stored_archive_codes_renamed(bytea, smallint, text);
DROP FUNCTION horsies_stored_code_words_in(bytea);
DROP FUNCTION horsies_stored_retry_codes_renamed(text, text);
DROP FUNCTION horsies_stored_code_payload_renamed(bytea, text);
DROP FUNCTION horsies_stored_code_tags_renamed(text, text);
DROP FUNCTION horsies_stored_code_renames();

------------------------------------------------------------------------------------------------------------------------
-- Kinds of the TASK_MOVED events (horsies_run_events)
------------------------------------------------------------------------------------------------------------------------

-- The kind CHECK lists the old kind names, so it goes before the UPDATE and comes back with the new names.
ALTER TABLE horsies_run_events DROP CONSTRAINT horsies_run_events_kind_shape;
UPDATE horsies_run_events
SET terminalization_kind = CASE terminalization_kind
        WHEN 'PAUSE_ABANDON_WORKFLOW' THEN 'PAUSE_ABANDON_SWEEP'
        WHEN 'WORKFLOW_CANCEL_CLAIM' THEN 'RUN_CANCEL_CLAIM'
        WHEN 'WORKFLOW_CANCEL_CLAIM_BATCH' THEN 'RUN_CANCEL_CLAIM_BATCH'
        WHEN 'WORKFLOW_CANCEL_WORKFLOW' THEN 'RUN_CANCEL_SWEEP'
        ELSE terminalization_kind
    END
WHERE event_kind = 'TASK_MOVED'
  AND terminalization_kind IN (
      'PAUSE_ABANDON_WORKFLOW', 'WORKFLOW_CANCEL_CLAIM', 'WORKFLOW_CANCEL_CLAIM_BATCH', 'WORKFLOW_CANCEL_WORKFLOW'
  );

-- The CHECK of migration 1035 with the new kind names in the TASK_MOVED arm.
ALTER TABLE horsies_run_events
    ADD CONSTRAINT horsies_run_events_kind_shape CHECK (
        (
            event_kind IN (
                'RUN_STARTED', 'RUN_ENDED', 'RUN_PAUSED', 'RUN_RESUMED', 'RUN_BLOCKED', 'ACTIONS_STARTED',
                'ACTIONS_ENDED', 'ACTION_SKIPPED', 'ACTION_RETRYING', 'SIGNAL_RECEIVED', 'STATUS_VALUE_SET'
            )
            AND run_level_run_id IS NOT NULL AND run_level_run_id = run_id
            AND graph_node_row_id IS NULL AND history_class IS NULL AND terminalization_kind IS NULL
            AND (
                (
                    event_kind IN (
                        'RUN_STARTED', 'RUN_ENDED', 'RUN_PAUSED', 'RUN_RESUMED', 'ACTIONS_STARTED', 'ACTIONS_ENDED'
                    )
                    AND task_id IS NULL AND blocked_reason IS NULL AND operator_reason IS NULL
                    AND signal_dedup_key IS NULL AND status_key IS NULL
                )
                OR (
                    event_kind = 'RUN_BLOCKED'
                    AND blocked_reason IS NOT NULL
                    AND blocked_reason IN (
                        'IF_NOT_COMPLETE_ACTION_FAILED', 'GRAPH_BUILDER_NOT_REGISTERED', 'RECORD_UNREADABLE',
                        'UNHANDLED_EXCEPTION', 'JOURNAL_MISMATCH', 'INPUT_CHANGED', 'STEP_NOT_IN_USES',
                        'SEGMENT_FULL', 'CONSECUTIVE_TURN_CRASH_LIMIT_REACHED'
                    )
                    AND task_id IS NULL AND operator_reason IS NULL AND signal_dedup_key IS NULL
                    AND status_key IS NULL
                )
                OR (
                    event_kind = 'ACTION_SKIPPED'
                    AND task_id IS NOT NULL AND operator_reason IS NOT NULL
                    AND blocked_reason IS NULL AND signal_dedup_key IS NULL AND status_key IS NULL
                )
                OR (
                    event_kind = 'ACTION_RETRYING'
                    AND task_id IS NOT NULL
                    AND blocked_reason IS NULL AND operator_reason IS NULL AND signal_dedup_key IS NULL
                    AND status_key IS NULL
                )
                OR (
                    event_kind = 'SIGNAL_RECEIVED'
                    AND signal_dedup_key IS NOT NULL
                    AND task_id IS NULL AND blocked_reason IS NULL AND operator_reason IS NULL
                    AND status_key IS NULL
                )
                OR (
                    event_kind = 'STATUS_VALUE_SET'
                    AND status_key IS NOT NULL
                    AND task_id IS NULL AND blocked_reason IS NULL AND operator_reason IS NULL
                    AND signal_dedup_key IS NULL
                )
            )
        )
        OR (
            event_kind IN ('NODE_READY', 'NODE_ENQUEUED', 'WAIT_OPENED', 'WAIT_RESOLVED')
            AND graph_node_row_id IS NOT NULL AND run_level_run_id IS NULL AND task_id IS NULL
            AND history_class IS NULL AND terminalization_kind IS NULL AND blocked_reason IS NULL
            AND operator_reason IS NULL AND signal_dedup_key IS NULL AND status_key IS NULL
        )
        OR (
            event_kind = 'TASK_MOVED'
            AND graph_node_row_id IS NOT NULL AND run_level_run_id IS NULL AND task_id IS NOT NULL
            AND blocked_reason IS NULL AND operator_reason IS NULL AND signal_dedup_key IS NULL
            AND status_key IS NULL
            AND history_class IS NOT NULL
            AND (
                history_class = 'forever'
                OR history_class ~ '^standard_([1-9][0-9]{0,2}|1[0-7][0-9]{2}|18[01][0-9]|182[0-5])d$'
            )
            -- The kinds of horsies_task_history less COMPLETE_FUSED and CANCEL_ADMIN, which the move refuses for a
            -- workflow task, and RUN_CANCEL_RUNNING, the kind of a running task that a run cancel stops.
            AND terminalization_kind IS NOT NULL
            AND terminalization_kind IN (
                'COMPLETE_LOCKED', 'FAIL_RUNNING', 'FAIL_STALE', 'EXPIRE_CLAIMED', 'EXPIRE_PENDING',
                'CANCEL_ORPHAN', 'CANCEL_ORPHAN_SWEEP', 'PAUSE_ABANDON_CLAIM', 'PAUSE_ABANDON_CLAIM_BATCH',
                'PAUSE_ABANDON_SWEEP', 'RUN_CANCEL_CLAIM', 'RUN_CANCEL_CLAIM_BATCH',
                'RUN_CANCEL_SWEEP', 'RUN_CANCEL_RUNNING'
            )
        )
    );

------------------------------------------------------------------------------------------------------------------------
-- The answer of a rerun of a task that is not a plain task (horsies_command_answers)
------------------------------------------------------------------------------------------------------------------------

ALTER TABLE horsies_command_answers DROP CONSTRAINT horsies_command_answers_answer_shape;
UPDATE horsies_command_answers
SET answer_detail = 'NOT_A_PLAIN_TASK'
WHERE answer = 'NOT_ELIGIBLE' AND answer_detail = 'WORKFLOW_TASK';
ALTER TABLE horsies_command_answers ADD CONSTRAINT horsies_command_answers_answer_shape CHECK (
    (answer_detail IS NULL OR octet_length(answer_detail) <= 1024)
    AND (
        (
            command_kind = 'TASK_SEND'
            AND answer IN ('KEY_REPLAYED', 'KEY_CONFLICT')
            AND subject_task_id IS NOT NULL
            AND answer_detail IS NULL
            AND source_task_id IS NULL
        )
        OR (
            command_kind = 'TASK_RERUN'
            AND source_task_id IS NOT NULL
            AND (
                (answer IN ('KEY_REPLAYED', 'KEY_CONFLICT') AND subject_task_id IS NOT NULL AND answer_detail IS NULL)
                OR (
                    subject_task_id IS NULL
                    AND (
                        (answer = 'SOURCE_LIVE' AND answer_detail IS NULL)
                        OR (
                            answer = 'SOURCE_ABSENT'
                            AND answer_detail IN (
                                'PREDATES_RETAINED_HISTORY', 'WITHIN_RETAINED_HISTORY', 'NOT_CLASSIFIED'
                            )
                        )
                        OR (answer = 'NOT_ELIGIBLE' AND answer_detail IN ('COMPLETED_SOURCE', 'NOT_A_PLAIN_TASK'))
                        OR (
                            answer = 'INPUT_UNAVAILABLE'
                            AND answer_detail IN ('OVER_BOUND', 'DECLINED_BY_POLICY', 'NEVER_ELIGIBLE')
                        )
                        OR (answer IN ('SOURCE_CORRUPT', 'INPUT_CORRUPT') AND answer_detail IS NOT NULL)
                    )
                )
            )
        )
    )
);

------------------------------------------------------------------------------------------------------------------------
-- Functions created again
------------------------------------------------------------------------------------------------------------------------

-- BEGIN FUNCTIONS made by tools/run-tables-migration/generate.py

-- horsies_cancel_owned_node: newest text core/baseline/0003_interim_functions.sql:397
CREATE OR REPLACE FUNCTION horsies_cancel_owned_node(p_task_id uuid, p_worker_id text, p_claimed_at timestamp with time zone, p_accepts_requeued_pending boolean) RETURNS SETOF horsies_terminalization_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_task horsies_tasks;
    v_terminal_at timestamptz;
BEGIN
    IF p_claimed_at IS NULL THEN
        RAISE EXCEPTION 'claim generation must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM pg_advisory_xact_lock(
        hashtextextended(p_task_id::text, 731)
    );
    -- Full ownership fence, with the explicit carve-out for a task this
    -- same child observed as requeued to PENDING, where no claim remains
    -- to fence; the carve-out is a property of this variant only. The
    -- whole locked row: the move takes it as read here.
    SELECT t.*
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
      AND (
          (
              t.status = 'CLAIMED'
              AND t.claimed_by_worker_id = CAST(p_worker_id AS VARCHAR)
              AND t.claimed_at = p_claimed_at
          )
          OR (p_accepts_requeued_pending AND t.status = 'PENDING')
      )
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT * FROM horsies_terminalization_miss(
            p_task_id, 'RUN_CANCEL_CLAIM', 'OWNER_AND_GENERATION',
            p_worker_id, p_claimed_at
        );
        RETURN;
    END IF;

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_task, 'CANCELLED', 'RUN_CANCEL_CLAIM', v_terminal_at,
        NULL, NULL, NULL
    );
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text,
        v_terminal_at, 'RUN_CANCEL_CLAIM'::text,
        v_task.status::text, v_task.claimed_by_worker_id, v_task.claimed_at,
        NULL::text, NULL::jsonb;
END
$$;

-- horsies_cancel_owned_nodes: newest text core/baseline/0003_interim_functions.sql:449
CREATE OR REPLACE FUNCTION horsies_cancel_owned_nodes(p_ids uuid[], p_claimed_ats timestamp with time zone[], p_worker_id text) RETURNS SETOF horsies_terminalization_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_applied_ids uuid[];
    v_refused_ids uuid[] := '{}';
    v_terminal_at timestamptz;
BEGIN
    IF p_ids IS NULL OR p_claimed_ats IS NULL THEN
        RAISE EXCEPTION 'batch arrays must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_ids) <> cardinality(p_claimed_ats) THEN
        RAISE EXCEPTION
            'batch array lengths differ: ids=%, claimed_ats=%',
            cardinality(p_ids), cardinality(p_claimed_ats)
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF array_position(p_ids, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'batch task ids must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF array_position(p_claimed_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'batch claim generations must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_ids) <> (
        SELECT COUNT(DISTINCT item.id)
        FROM unnest(p_ids) AS item(id)
    ) THEN
        RAISE EXCEPTION 'batch task ids must be distinct'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- Waits-in-global-order: lock every present input row in sorted id
    -- order before anything is judged.
    PERFORM 1 FROM (
        SELECT t.id FROM horsies_tasks t
        WHERE t.id = ANY(p_ids)
        ORDER BY t.id
        FOR UPDATE
    ) locked;

    SELECT COALESCE(array_agg(t.id), '{}') INTO v_applied_ids
    FROM unnest(p_ids, p_claimed_ats)
        AS input(task_id, expected_claimed_at)
    JOIN horsies_tasks t ON t.id = input.task_id
    WHERE t.status = 'CLAIMED'
      AND t.claimed_by_worker_id = CAST(p_worker_id AS VARCHAR)
      AND t.claimed_at = input.expected_claimed_at;

    IF cardinality(v_applied_ids) > 0 THEN

    v_terminal_at := NOW();
    -- Outcome rows stream from the locked live rows before the move
    -- stage deletes them: reading them back through the partitioned
    -- parent by task id would be the rejected fan-out mechanism.
    -- RETURN QUERY materializes immediately; it does not end the
    -- function.
    RETURN QUERY SELECT
        t.id, input.ordinality, 'APPLIED'::text,
        v_terminal_at, 'RUN_CANCEL_CLAIM_BATCH'::text,
        t.status::text, t.claimed_by_worker_id::varchar, t.claimed_at,
        NULL::text, NULL::jsonb
    FROM horsies_tasks t
    JOIN unnest(p_ids) WITH ORDINALITY AS input(task_id, ordinality)
        ON input.task_id = t.id
    WHERE t.id = ANY(v_applied_ids);

    -- The batch move stage (0006_history_functions.sql) at the same
    -- terminal time.
    PERFORM horsies_move_tasks_to_history(
        v_applied_ids, 'CANCELLED', 'RUN_CANCEL_CLAIM_BATCH', v_terminal_at,
        NULL, NULL, NULL
    );
    END IF;

    -- Every other input gets its answer through the ONE miss
    -- classifier, at its own ordinality.
    RETURN QUERY
    SELECT input.task_id, input.ordinality,
           m.outcome, m.terminal_at, m.terminalization_kind,
           m.observed_status, m.observed_worker_id, m.observed_claimed_at,
           m.guard_kind, m.observed_guard
    FROM unnest(p_ids, p_claimed_ats) WITH ORDINALITY
        AS input(task_id, expected_claimed_at, ordinality)
    CROSS JOIN LATERAL horsies_terminalization_miss(
        input.task_id, 'RUN_CANCEL_CLAIM_BATCH', 'OWNER_AND_GENERATION',
        p_worker_id, input.expected_claimed_at
    ) m
    WHERE NOT (input.task_id = ANY(v_applied_ids))
      AND NOT (input.task_id = ANY(v_refused_ids));
END
$$;

-- horsies_rerun_source_read: newest text core/baseline/0006_history_functions.sql:675
CREATE OR REPLACE FUNCTION horsies_rerun_source_read(p_source_task_id uuid, p_retention_class_key text) RETURNS TABLE(class_registered boolean, client_family text, location text, absence_reason text, task_id uuid, task_name text, queue_name text, priority integer, max_retries integer, status text, terminalization_kind text, terminal_at timestamp with time zone, task_origin text, rerun_root_task_id uuid, attempt_archive_version smallint, attempt_snapshot bytea, attempt_snapshot_digest bytea, rerun_input_disposition text, rerun_input_version smallint, rerun_input_digest bytea, rerun_input_inline bytea)
    LANGUAGE plpgsql STABLE
    AS $$
#variable_conflict use_column
DECLARE
    v_registered boolean;
    v_family text;
    v_detail record;
    v_location text;
    v_row horsies_task_history;
BEGIN
    IF p_source_task_id IS NULL OR p_retention_class_key IS NULL THEN
        RAISE EXCEPTION 'the rerun read needs a source task id and a retention class key'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_registered := EXISTS (
        SELECT 1 FROM horsies_retention_classes AS r WHERE r.class_key = p_retention_class_key
    );
    SELECT f.family INTO v_family FROM horsies_client_family AS f WHERE f.only_row;

    SELECT d.* INTO v_detail FROM horsies_task_detail_staged(p_source_task_id) AS d;
    IF NOT FOUND THEN
        RETURN QUERY SELECT
            v_registered, v_family, 'ABSENT'::text, horsies_task_absence_reason(p_source_task_id),
            NULL::uuid, NULL::text, NULL::text, NULL::integer, NULL::integer, NULL::text, NULL::text,
            NULL::timestamptz, NULL::text, NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,
            NULL::smallint, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;
    v_location := v_detail.location;
    IF v_location IS DISTINCT FROM 'HISTORY' THEN
        RETURN QUERY SELECT
            v_registered, v_family, v_location, NULL::text,
            NULL::uuid, NULL::text, NULL::text, NULL::integer, NULL::integer, NULL::text, NULL::text,
            NULL::timestamptz, NULL::text, NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,
            NULL::smallint, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;
    v_row := v_detail.task_row;
    RETURN QUERY SELECT
        v_registered, v_family, v_location, NULL::text,
        v_row.task_id, v_row.task_name::text, v_row.queue_name::text, v_row.priority, v_row.max_retries,
        v_row.status::text, v_row.terminalization_kind::text, v_row.terminal_at, v_row.task_origin,
        v_row.rerun_root_task_id, v_row.attempt_archive_version, v_row.attempt_snapshot,
        v_row.attempt_snapshot_digest, v_row.rerun_input_disposition::text, v_row.rerun_input_version,
        v_row.rerun_input_digest, v_row.rerun_input_inline;
END
$$;

-- horsies_terminalization_family: newest text core/baseline/0008_history_maintenance_functions.sql:1131
CREATE OR REPLACE FUNCTION horsies_terminalization_family(p_kind text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT CASE p_kind
        WHEN 'COMPLETE_LOCKED' THEN 'COMPLETE'
        WHEN 'COMPLETE_FUSED' THEN 'COMPLETE'
        WHEN 'FAIL_RUNNING' THEN 'FAIL_RUNNING'
        WHEN 'FAIL_STALE' THEN 'FAIL_STALE'
        WHEN 'EXPIRE_CLAIMED' THEN 'EXPIRE'
        WHEN 'EXPIRE_PENDING' THEN 'EXPIRE'
        WHEN 'CANCEL_ADMIN' THEN 'CANCEL_ADMIN'
        WHEN 'CANCEL_ORPHAN' THEN 'CANCEL_ORPHAN'
        WHEN 'CANCEL_ORPHAN_SWEEP' THEN 'CANCEL_ORPHAN'
        WHEN 'PAUSE_ABANDON_CLAIM' THEN 'PAUSE_ABANDON'
        WHEN 'PAUSE_ABANDON_CLAIM_BATCH' THEN 'PAUSE_ABANDON'
        WHEN 'PAUSE_ABANDON_SWEEP' THEN 'PAUSE_ABANDON'
        WHEN 'RUN_CANCEL_CLAIM' THEN 'WORKFLOW_CANCEL'
        WHEN 'RUN_CANCEL_CLAIM_BATCH' THEN 'WORKFLOW_CANCEL'
        WHEN 'RUN_CANCEL_SWEEP' THEN 'WORKFLOW_CANCEL'
    END
$$;

-- horsies_monitoring_task_list: newest text core/migrations/1008_retry_policy_keys_and_custom_category.sql:342
CREATE OR REPLACE FUNCTION horsies_monitoring_task_list(
    p_window_lower timestamp with time zone,
    p_window_upper timestamp with time zone,
    p_statuses text[],
    p_task_names text[],
    p_queue_names text[],
    p_worker_ids text[],
    p_error_codes text[],
    p_error_categories text[],
    p_retried_only boolean,
    p_builtin_codes text[],
    p_builtin_categories text[],
    p_sort_key text,
    p_sort_direction text,
    p_offset integer,
    p_limit integer
) RETURNS TABLE (
    row_kind text,
    row_position integer,
    total_kind text,
    live_total bigint,
    history_total bigint,
    history_estimate_plan text,
    location text,
    task_id uuid,
    task_name character varying,
    queue_name character varying,
    priority integer,
    status text,
    retry_count integer,
    max_retries integer,
    task_origin text,
    error_code text,
    worker_id character varying,
    worker_hostname character varying,
    enqueued_at timestamp with time zone,
    started_at timestamp with time zone,
    terminal_at timestamp with time zone
)
    LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    c_max_limit CONSTANT integer := 200;
    c_max_reach CONSTANT integer := 500;
    v_live_key text;
    v_history_key text;
    v_nullable boolean;
    v_direction text;
    v_live_order text;
    v_history_order text;
    v_live_where text[] := ARRAY[]::text[];
    v_history_where text[] := ARRAY['h.terminal_at >= $1', 'h.terminal_at < $2'];
    v_category_arms text[] := ARRAY[]::text[];
    v_category_codes text[];
    v_filtered boolean;
    v_total_kind text;
    v_history_total bigint;
    v_plan text;
    v_totals text;
    v_live_where_sql text;
    v_history_where_sql text;
BEGIN
    PERFORM horsies_monitoring_check_scope(
        p_window_lower, p_window_upper, p_statuses, p_error_categories, p_builtin_codes, p_builtin_categories
    );
    IF p_task_names IS NULL OR p_queue_names IS NULL OR p_worker_ids IS NULL OR p_error_codes IS NULL
       OR p_retried_only IS NULL OR p_sort_key IS NULL OR p_sort_direction IS NULL
       OR p_offset IS NULL OR p_limit IS NULL THEN
        RAISE EXCEPTION 'horsies_monitoring_task_list: every argument is required'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    IF p_limit < 1 OR p_limit > c_max_limit OR p_offset < 0 OR p_offset > c_max_reach - p_limit THEN
        RAISE EXCEPTION 'horsies_monitoring_task_list: offset % and limit % are outside the page bounds',
            p_offset, p_limit
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_sort_direction
        WHEN 'ASC' THEN v_direction := 'ASC';
        WHEN 'DESC' THEN v_direction := 'DESC';
        ELSE
            RAISE EXCEPTION 'horsies_monitoring_task_list: sort direction % is not ASC or DESC', p_sort_direction
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    -- (live expression, history expression, nullable). Only these fixed texts reach the statement.
    CASE p_sort_key
        WHEN 'enqueued_at' THEN
            v_live_key := 't.enqueued_at'; v_history_key := 'h.enqueued_at'; v_nullable := FALSE;
        WHEN 'started_at' THEN
            v_live_key := 't.started_at'; v_history_key := 'h.started_at'; v_nullable := TRUE;
        WHEN 'completed_at' THEN
            v_live_key := 'NULL::timestamptz';
            v_history_key := $k$CASE WHEN h.status = 'COMPLETED' THEN h.terminal_at END$k$;
            v_nullable := TRUE;
        WHEN 'failed_at' THEN
            v_live_key := 'NULL::timestamptz';
            v_history_key := $k$CASE WHEN h.status <> 'COMPLETED' THEN h.terminal_at END$k$;
            v_nullable := TRUE;
        WHEN 'status' THEN
            v_live_key := 't.status'; v_history_key := 'h.status'; v_nullable := FALSE;
        WHEN 'task_name' THEN
            v_live_key := 't.task_name'; v_history_key := 'h.task_name'; v_nullable := FALSE;
        WHEN 'queue_name' THEN
            v_live_key := 't.queue_name'; v_history_key := 'h.queue_name'; v_nullable := FALSE;
        WHEN 'priority' THEN
            v_live_key := 't.priority'; v_history_key := 'h.priority'; v_nullable := FALSE;
        WHEN 'retry_count' THEN
            v_live_key := 't.retry_count'; v_history_key := 'h.retry_count'; v_nullable := FALSE;
        WHEN 'queue_s' THEN
            v_live_key := '(t.started_at - t.enqueued_at)';
            v_history_key := '(h.started_at - h.enqueued_at)';
            v_nullable := TRUE;
        WHEN 'exec_s' THEN
            v_live_key := 'NULL::interval';
            v_history_key := '(h.terminal_at - h.started_at)';
            v_nullable := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_monitoring_task_list: % is not a sort key', p_sort_key
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    v_live_order := v_live_key || ' ' || v_direction || CASE WHEN v_nullable THEN ' NULLS LAST' ELSE '' END;
    v_history_order := v_history_key || ' ' || v_direction || CASE WHEN v_nullable THEN ' NULLS LAST' ELSE '' END;

    -- Filters. Values travel as parameters; only fixed texts are concatenated.
    IF cardinality(p_statuses) > 0 THEN
        v_live_where := v_live_where || 't.status = ANY($3)'::text;
        v_history_where := v_history_where || 'h.status = ANY($3)'::text;
    END IF;
    IF cardinality(p_task_names) > 0 THEN
        v_live_where := v_live_where || 't.task_name = ANY($4)'::text;
        v_history_where := v_history_where || 'h.task_name = ANY($4)'::text;
    END IF;
    IF cardinality(p_queue_names) > 0 THEN
        v_live_where := v_live_where || 't.queue_name = ANY($5)'::text;
        v_history_where := v_history_where || 'h.queue_name = ANY($5)'::text;
    END IF;
    IF cardinality(p_worker_ids) > 0 THEN
        v_live_where := v_live_where || 't.claimed_by_worker_id = ANY($6)'::text;
        v_history_where := v_history_where || 'h.last_claimed_worker_id = ANY($6)'::text;
    END IF;
    IF cardinality(p_error_codes) > 0 THEN
        v_history_where := v_history_where || 'h.error_code = ANY($7)'::text;
    END IF;
    IF cardinality(p_error_categories) > 0 THEN
        v_category_codes := ARRAY(
            SELECT m.code
            FROM unnest(p_builtin_codes, p_builtin_categories) AS m(code, category)
            WHERE m.category = ANY(p_error_categories)
        );
        IF cardinality(v_category_codes) > 0 THEN
            v_category_arms := v_category_arms || 'h.error_code = ANY($8)'::text;
        END IF;
        IF 'CUSTOM' = ANY(p_error_categories) THEN
            v_category_arms := v_category_arms || $c$(h.error_code <> '' AND h.error_code <> ALL($9))$c$::text;
        END IF;
        IF cardinality(v_category_arms) = 0 THEN
            v_category_arms := ARRAY['FALSE'];
        END IF;
        v_history_where := v_history_where || ('(' || array_to_string(v_category_arms, ' OR ') || ')');
    END IF;
    IF cardinality(p_error_codes) > 0 OR cardinality(p_error_categories) > 0 THEN
        v_live_where := v_live_where || 'FALSE'::text;
    END IF;
    IF p_retried_only THEN
        v_live_where := v_live_where || 't.retry_count > 0'::text;
        v_history_where := v_history_where || 'h.retry_count > 0'::text;
    END IF;
    v_filtered := cardinality(p_statuses) > 0 OR cardinality(p_task_names) > 0 OR cardinality(p_queue_names) > 0
        OR cardinality(p_worker_ids) > 0 OR cardinality(p_error_codes) > 0 OR cardinality(p_error_categories) > 0
        OR p_retried_only;
    v_live_where_sql := CASE WHEN cardinality(v_live_where) = 0 THEN 'TRUE'
                             ELSE array_to_string(v_live_where, ' AND ') END;
    v_history_where_sql := array_to_string(v_history_where, ' AND ');

    IF v_filtered THEN
        v_totals := format(
            $t$'EXACT'::text,
               (SELECT count(*) FROM horsies_tasks AS t WHERE %1$s),
               (SELECT count(*) FROM horsies_task_history AS h WHERE %2$s),
               NULL::text$t$,
            v_live_where_sql, v_history_where_sql
        );
    ELSE
        IF EXISTS (SELECT 1 FROM horsies_task_history) THEN
            EXECUTE 'EXPLAIN (FORMAT JSON) SELECT 1 FROM horsies_task_history AS h '
                    'WHERE h.terminal_at >= $1 AND h.terminal_at < $2'
                INTO v_plan
                USING p_window_lower, p_window_upper;
            v_total_kind := 'ESTIMATE_HISTORY_PLAN';
            v_history_total := NULL;
        ELSE
            v_total_kind := 'ESTIMATE_HISTORY_EMPTY';
            v_history_total := 0;
        END IF;
        v_totals := $t$ $13::text,
               (SELECT CASE WHEN c.reltuples < 0 THEN (SELECT count(*) FROM horsies_tasks)
                            ELSE c.reltuples::bigint END
                FROM pg_class AS c WHERE c.oid = 'horsies_tasks'::regclass),
               $14::bigint,
               $15::text$t$;
    END IF;

    RETURN QUERY EXECUTE format(
        $q$
        WITH live AS (
            SELECT 'LIVE'::text AS location, t.id AS task_id, t.task_name, t.queue_name, t.priority,
                   t.status::text AS status, t.retry_count, t.max_retries, t.task_origin,
                   NULL::text AS error_code, t.claimed_by_worker_id AS worker_id, t.worker_hostname,
                   t.enqueued_at, t.started_at, NULL::timestamptz AS terminal_at, %1$s AS sort_value,
                   0 AS location_rank
            FROM horsies_tasks AS t
            WHERE %3$s
            ORDER BY %5$s, t.id
            LIMIT $10
        ), history AS (
            SELECT 'HISTORY'::text, h.task_id, h.task_name, h.queue_name, h.priority,
                   h.status::text, h.retry_count, h.max_retries, h.task_origin,
                   h.error_code, h.last_claimed_worker_id, h.last_worker_hostname,
                   h.enqueued_at, h.started_at, h.terminal_at, %2$s, 1
            FROM horsies_task_history AS h
            WHERE %4$s
            ORDER BY %6$s, h.task_id
            LIMIT $10
        ), page AS (
            SELECT u.*,
                   row_number() OVER (
                       ORDER BY u.sort_value %7$s NULLS LAST, u.location_rank, u.task_id
                   ) AS list_position
            FROM (SELECT * FROM live UNION ALL SELECT * FROM history) AS u
        )
        SELECT 'TOTALS'::text, 0, %8$s,
               NULL::text, NULL::uuid, NULL::character varying, NULL::character varying, NULL::integer,
               NULL::text, NULL::integer, NULL::integer, NULL::text, NULL::text, NULL::character varying,
               NULL::character varying, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz
        UNION ALL
        SELECT 'TASK'::text, (p.list_position - $12)::integer, NULL::text, NULL::bigint, NULL::bigint, NULL::text,
               p.location, p.task_id, p.task_name, p.queue_name, p.priority, p.status, p.retry_count,
               p.max_retries, p.task_origin, p.error_code, p.worker_id, p.worker_hostname, p.enqueued_at,
               p.started_at, p.terminal_at
        FROM page AS p
        WHERE p.list_position > $12 AND p.list_position <= $12 + $11
        ORDER BY 2
        $q$,
        v_live_key, v_history_key, v_live_where_sql, v_history_where_sql, v_live_order, v_history_order,
        v_direction, v_totals
    )
    USING p_window_lower, p_window_upper, p_statuses, p_task_names, p_queue_names, p_worker_ids, p_error_codes,
          v_category_codes, p_builtin_codes, p_offset + p_limit, p_limit, p_offset, v_total_kind, v_history_total,
          v_plan;
END;
$$;

-- horsies_fire_schedule: newest text core/migrations/1012_release_line.sql:1332
CREATE OR REPLACE FUNCTION horsies_fire_schedule(
    p_schedule_name text,
    p_expected_next_run_at timestamp with time zone,
    p_next_run_at timestamp with time zone,
    p_slot_ats timestamp with time zone[],
    p_task_name text,
    p_queue_name text,
    p_priority integer,
    p_input text,
    p_task_options text,
    p_execution text,
    p_max_retries integer,
    p_retention_class_key text,
    p_retain_rerun_input boolean,
    p_fingerprint_version smallint,
    p_fingerprint bytea,
    p_release_line integer
) RETURNS TABLE (
    row_kind text,
    slot_at timestamp with time zone,
    task_id uuid,
    slot_outcome text
)
    LANGUAGE plpgsql VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    c_max_slots CONSTANT integer := 10000;
    v_now timestamp with time zone := now();
    v_slot_count integer;
    v_current_next_run_at timestamp with time zone;
    v_ids uuid[] := ARRAY[]::uuid[];
    v_outcomes text[] := ARRAY[]::text[];
    v_last_recorded uuid;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_fire_schedule');
    IF num_nulls(
        p_schedule_name, p_expected_next_run_at, p_next_run_at, p_slot_ats, p_task_name, p_queue_name, p_priority,
        p_input, p_execution, p_max_retries, p_retention_class_key, p_retain_rerun_input, p_fingerprint_version,
        p_fingerprint
    ) <> 0 OR array_position(p_slot_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_fire_schedule: every argument except p_task_options is required, and no slot time '
            'is NULL'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    v_slot_count := cardinality(p_slot_ats);
    IF v_slot_count > c_max_slots THEN
        RAISE EXCEPTION 'horsies_fire_schedule: % slots for schedule %, more than %', v_slot_count,
            p_schedule_name, c_max_slots
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_next_run_at <= p_expected_next_run_at THEN
        RAISE EXCEPTION 'horsies_fire_schedule: next run % of schedule % is not after the expected next run %',
            p_next_run_at, p_schedule_name, p_expected_next_run_at
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_slot_count > 0 AND (
        p_slot_ats[1] < p_expected_next_run_at
        OR p_slot_ats[v_slot_count] >= p_next_run_at
        OR p_slot_ats[v_slot_count] > v_now
        OR EXISTS (
            SELECT 1 FROM generate_subscripts(p_slot_ats, 1) AS i
            WHERE i > 1 AND p_slot_ats[i] <= p_slot_ats[i - 1]
        )
    ) THEN
        RAISE EXCEPTION 'horsies_fire_schedule: slot times of schedule % do not increase from the expected next run % '
            'to before the next run % and now', p_schedule_name, p_expected_next_run_at, p_next_run_at
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT s.next_run_at INTO v_current_next_run_at
    FROM horsies_schedule_state AS s
    WHERE s.schedule_name = p_schedule_name
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'STATE_MISSING'::text, NULL::timestamptz, NULL::uuid, NULL::text;
        RETURN;
    END IF;
    IF v_current_next_run_at <> p_expected_next_run_at THEN
        RETURN QUERY SELECT 'STATE_MOVED'::text, NULL::timestamptz, NULL::uuid, NULL::text;
        RETURN;
    END IF;

    IF v_slot_count > 0 THEN
        v_ids := ARRAY(
            SELECT horsies_schedule_slot_task_id(p_schedule_name, u.slot_at)
            FROM unnest(p_slot_ats) WITH ORDINALITY AS u(slot_at, position)
            ORDER BY u.position
        );
        SELECT array_agg(r.outcome ORDER BY r.ordinality) INTO v_outcomes
        FROM horsies_insert_task_rows(
            v_ids,
            array_fill(p_task_name, ARRAY[v_slot_count]),
            array_fill(p_queue_name, ARRAY[v_slot_count]),
            array_fill(p_priority, ARRAY[v_slot_count]),
            array_fill(p_input, ARRAY[v_slot_count]),
            array_fill(p_task_options, ARRAY[v_slot_count]),
            array_fill(p_execution, ARRAY[v_slot_count]),
            array_fill(p_retention_class_key, ARRAY[v_slot_count]),
            array_fill(p_retain_rerun_input, ARRAY[v_slot_count]),
            array_fill(p_max_retries, ARRAY[v_slot_count]),
            array_fill(NULL::timestamptz, ARRAY[v_slot_count]),
            p_slot_ats,
            array_fill(v_now, ARRAY[v_slot_count]),
            array_fill('PLAIN'::text, ARRAY[v_slot_count]),
            array_fill(p_fingerprint_version, ARRAY[v_slot_count]),
            array_fill(p_fingerprint, ARRAY[v_slot_count]),
            array_fill(NULL::bytea, ARRAY[v_slot_count]),
            array_fill(NULL::uuid, ARRAY[v_slot_count]),
            array_fill(NULL::uuid, ARRAY[v_slot_count]),
            -- No trace: a fire has no producer span.
            array_fill(NULL::text, ARRAY[v_slot_count]),
            array_fill(NULL::bytea, ARRAY[v_slot_count]),
            v_now,
            'NONE'
        ) AS r;
        IF cardinality(v_outcomes) IS DISTINCT FROM v_slot_count THEN
            RAISE EXCEPTION 'horsies_fire_schedule: the insert helper answered % outcomes for % slots',
                cardinality(v_outcomes), v_slot_count
                USING ERRCODE = 'internal_error';
        END IF;
        SELECT u.id INTO v_last_recorded
        FROM unnest(v_ids, v_outcomes) WITH ORDINALITY AS u(id, outcome, position)
        WHERE u.outcome <> 'CONFLICT_UNVERIFIABLE'
        ORDER BY u.position DESC
        LIMIT 1;
    END IF;

    UPDATE horsies_schedule_state AS s
    SET next_run_at = p_next_run_at,
        updated_at = v_now,
        last_run_at = CASE WHEN v_last_recorded IS NULL THEN s.last_run_at ELSE v_now END,
        last_task_id = COALESCE(v_last_recorded, s.last_task_id),
        run_count = s.run_count + CASE WHEN v_last_recorded IS NULL THEN 0 ELSE 1 END
    WHERE s.schedule_name = p_schedule_name;

    RETURN QUERY SELECT 'ADVANCED'::text, NULL::timestamptz, NULL::uuid, NULL::text;
    RETURN QUERY
    SELECT 'SLOT'::text, u.slot_at, u.id, u.outcome
    FROM unnest(p_slot_ats, v_ids, v_outcomes) WITH ORDINALITY AS u(slot_at, id, outcome, position)
    ORDER BY u.position;
END;
$$;

-- horsies_charge_refused_start: newest text core/migrations/1018_start_refusal.sql:334
CREATE OR REPLACE FUNCTION horsies_charge_refused_start(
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
    task_origin text,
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
           f.retry_count, f.next_retry_at, f.good_until, f.task_origin, f.queue_name, f.task_name,
           f.node_has_dependents, f.downstream_subworkflow
    FROM horsies_finish_failed_attempt(
        p_task_id, p_worker_id, p_claimed_at, p_retry_kind, p_expected_retry_count, p_retry_delay_s,
        p_retry_placement, p_result, p_error_code, p_failed_reason, 'FAILED', p_attempt_message, p_attempt_reason,
        'CHARGE', TRUE, p_placement_kind, p_slot_wait_us
    ) AS f;
END
$$;

-- horsies_rerun_in_read: newest text core/migrations/1021_rerun_in.sql:147
CREATE OR REPLACE FUNCTION horsies_rerun_in_read(
    p_release_line integer,
    p_installation_id uuid,
    p_source_task_id uuid,
    p_retention_class_key text
) RETURNS TABLE(
    outcome text,
    found_installation_id uuid,
    stored_state text,
    stored_settled_line integer,
    stored_target_line integer,
    migration_failed_at timestamp with time zone,
    migration_failed_version bigint,
    migration_failed_sqlstate text,
    migration_failure text,
    class_registered boolean,
    client_family text,
    location text,
    absence_reason text,
    task_id uuid,
    task_name text,
    queue_name text,
    priority integer,
    max_retries integer,
    status text,
    task_origin text,
    rerun_root_task_id uuid,
    attempt_archive_version smallint,
    attempt_snapshot bytea,
    attempt_snapshot_digest bytea,
    rerun_input_disposition text,
    rerun_input_version smallint,
    rerun_input_digest bytea,
    rerun_input_inline bytea
)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_fence text;
    v_stage_state text;
    v_stage_settled integer;
    v_stage_target integer;
    v_failed_at timestamptz;
    v_failed_version bigint;
    v_failed_sqlstate text;
    v_failure text;
    v_stored_installation uuid;
BEGIN
    -- 1. The write fence, before any other check.
    v_fence := horsies_release_line_fence(p_release_line);
    IF v_fence IN ('LINE_ADVANCED', 'LINE_NOT_YET_ADVANCED') THEN
        SELECT f.state, f.settled_line, f.target_line,
            r.migration_failed_at, r.migration_failed_version, r.migration_failed_sqlstate, r.migration_failure
        INTO v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure
        FROM horsies_release_line_fence_stage() f
        LEFT JOIN horsies_release_line r
            ON f.state = 'MIGRATING' AND f.settled_line < p_release_line
            AND r.only_row AND r.state = 'MIGRATING'
            AND r.settled_line = f.settled_line AND r.target_line = f.target_line;
        RETURN QUERY SELECT
            CASE
                WHEN v_fence = 'LINE_ADVANCED' AND v_stage_state = 'MIGRATING'
                     AND v_stage_settled = p_release_line THEN 'RELEASE_LINE_SUPERSEDED'
                WHEN v_fence = 'LINE_ADVANCED' THEN 'RELEASE_LINE_NEWER'
                ELSE 'RELEASE_LINE_NOT_YET_ADVANCED'
            END::text,
            NULL::uuid, v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure,
            NULL::boolean, NULL::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::text, NULL::integer,
            NULL::integer, NULL::text, NULL::text, NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,
            NULL::smallint, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;
    IF num_nulls(p_installation_id, p_source_task_id, p_retention_class_key) <> 0 THEN
        RAISE EXCEPTION 'horsies_rerun_in_read: the installation id, the source and the class key are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 2. The installation of the caller's handle.
    SELECT i.installation_id INTO v_stored_installation FROM horsies_installation i WHERE i.only_row;
    IF v_stored_installation IS DISTINCT FROM p_installation_id THEN
        RETURN QUERY SELECT 'OTHER_INSTALLATION'::text, v_stored_installation, NULL::text, NULL::integer,
            NULL::integer, NULL::timestamptz, NULL::bigint, NULL::text, NULL::text,
            NULL::boolean, NULL::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::text, NULL::integer,
            NULL::integer, NULL::text, NULL::text, NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,
            NULL::smallint, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;

    -- 3. The source read.
    RETURN QUERY SELECT 'SOURCE_READ'::text, NULL::uuid, NULL::text, NULL::integer, NULL::integer,
        NULL::timestamptz, NULL::bigint, NULL::text, NULL::text,
        s.class_registered, s.client_family, s.location, s.absence_reason, s.task_id, s.task_name, s.queue_name,
        s.priority, s.max_retries, s.status, s.task_origin, s.rerun_root_task_id, s.attempt_archive_version,
        s.attempt_snapshot, s.attempt_snapshot_digest, s.rerun_input_disposition, s.rerun_input_version,
        s.rerun_input_digest, s.rerun_input_inline
    FROM horsies_rerun_source_read(p_source_task_id, p_retention_class_key) AS s;
END
$$;

-- horsies_claim_candidates: newest text core/migrations/1026_claim_local_taken.sql:156
CREATE OR REPLACE FUNCTION horsies_claim_candidates(
    p_total integer,
    p_available jsonb,
    p_routes jsonb,
    p_queues jsonb,
    p_queue_priority jsonb,
    p_queue_max_concurrency jsonb,
    p_queue_counts jsonb,
    p_max_claim_batch integer,
    p_worker_id text,
    p_lease_ms bigint,
    p_skip_task_names text[],
    p_live_task_ids uuid[]
) RETURNS TABLE(
    row_kind text,
    id uuid,
    task_name text,
    queue_name text,
    input text,
    task_options text,
    execution text,
    task_origin text,
    claimed_at timestamp with time zone,
    retry_count integer,
    max_retries integer,
    priority integer,
    enqueued_at timestamp with time zone,
    trace_carrier text,
    trace_id bytea,
    short_by integer
)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    SET jit TO 'off'
    AS $$
#variable_conflict use_column
DECLARE
    v_queue text[];
    v_class text[];
    v_arm text[];
    v_take int[];
    v_planned int;
    v_taken int;
BEGIN
    SELECT COALESCE(array_agg(p.queue_name), ARRAY[]::text[]),
           COALESCE(array_agg(p.row_class), ARRAY[]::text[]),
           COALESCE(array_agg(p.arm), ARRAY[]::text[]),
           COALESCE(array_agg(p.take), ARRAY[]::int[]),
           COALESCE(sum(p.take), 0)::int
    INTO v_queue, v_class, v_arm, v_take, v_planned
    FROM horsies_claim_plan(
        p_total, p_available, p_routes, p_queues, p_queue_priority,
        p_queue_max_concurrency, p_queue_counts, p_max_claim_batch, p_skip_task_names,
        p_live_task_ids
    ) AS p;
    IF v_planned = 0 THEN
        RETURN;
    END IF;

    RETURN QUERY
    WITH planned AS (
        SELECT p.queue_name, p.row_class, p.arm, p.take
        FROM unnest(v_queue, v_class, v_arm, v_take) AS p(queue_name, row_class, arm, take)
    ),
    -- FOR UPDATE is not allowed on UNION operands, so each arm locks in its own CTE.
    locked_pending AS (
        SELECT l.id
        FROM planned p
        CROSS JOIN LATERAL (
            SELECT t.id
            FROM horsies_tasks t
            WHERE t.queue_name = p.queue_name
              AND t.execution = p.row_class
              AND t.status = 'PENDING'
              AND t.enqueued_at <= now()
              AND (t.next_retry_at IS NULL OR t.next_retry_at <= now())
              AND (t.good_until IS NULL OR t.good_until > now())
              AND NOT (t.task_name = ANY (p_skip_task_names))
              AND t.id NOT IN (SELECT s.id FROM unnest(p_live_task_ids) AS s(id))
            ORDER BY t.priority ASC, t.enqueued_at ASC, t.id ASC
            FOR UPDATE SKIP LOCKED
            LIMIT p.take
        ) l
        WHERE p.arm = 'PENDING'
    ),
    locked_expired AS (
        SELECT l.id
        FROM planned p
        CROSS JOIN LATERAL (
            SELECT t.id
            FROM horsies_tasks t
            WHERE t.queue_name = p.queue_name
              AND t.execution = p.row_class
              AND t.status = 'CLAIMED'
              AND t.claim_expires_at < now()
              AND t.enqueued_at <= now()
              AND (t.next_retry_at IS NULL OR t.next_retry_at <= now())
              AND (t.good_until IS NULL OR t.good_until > now())
              AND NOT (t.task_name = ANY (p_skip_task_names))
              AND t.id NOT IN (SELECT s.id FROM unnest(p_live_task_ids) AS s(id))
            ORDER BY t.priority ASC, t.enqueued_at ASC, t.id ASC
            FOR UPDATE SKIP LOCKED
            LIMIT p.take
        ) l
        WHERE p.arm = 'EXPIRED'
    ),
    -- Targets are looked up by id; the selected batch never drives a scan of the live table.
    updated AS (
        UPDATE horsies_tasks t
        SET status = 'CLAIMED',
            claimed_at = now(),
            claimed_by_worker_id = p_worker_id,
            claim_expires_at = now() + p_lease_ms * INTERVAL '1 millisecond',
            finalizing_at = NULL,
            finalizing_by_worker_id = NULL,
            -- NULL + 1 stays NULL: a count that began before migration 1001 stays not counted.
            attempt_claims = t.attempt_claims + 1,
            first_claimed_at = CASE WHEN t.attempt_claims = 0 THEN now() ELSE t.first_claimed_at END,
            updated_at = now()
        WHERE t.id = ANY(ARRAY(
            SELECT locked_pending.id FROM locked_pending
            UNION ALL
            SELECT locked_expired.id FROM locked_expired
        ))
        RETURNING t.id, t.task_name, t.queue_name, t.input, t.task_options, t.execution,
                  t.task_origin, t.claimed_at, t.retry_count, t.max_retries, t.priority, t.enqueued_at,
                  t.trace_carrier, t.trace_id
    )
    SELECT 'CLAIMED'::text, u.id, u.task_name::text, u.queue_name::text, u.input, u.task_options,
           u.execution, u.task_origin, u.claimed_at, u.retry_count, u.max_retries, u.priority, u.enqueued_at,
           u.trace_carrier, u.trace_id, NULL::integer
    FROM updated u
    ORDER BY COALESCE((p_queue_priority ->> u.queue_name)::int, 100) ASC,
             u.priority ASC, u.enqueued_at ASC, u.id ASC;

    GET DIAGNOSTICS v_taken = ROW_COUNT;
    IF v_taken < v_planned THEN
        RETURN QUERY
        SELECT 'SHORT'::text, NULL::uuid, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
               NULL::text, NULL::timestamptz, NULL::integer, NULL::integer, NULL::integer, NULL::timestamptz,
               NULL::text, NULL::bytea, v_planned - v_taken;
    END IF;
END;
$$;

-- horsies_claim: newest text core/migrations/1026_claim_local_taken.sql:324
CREATE OR REPLACE FUNCTION horsies_claim(
    p_worker_id text,
    p_queues jsonb,
    p_queue_priority jsonb,
    p_queue_max_concurrency jsonb,
    p_hard_cap_mode boolean,
    p_budgets jsonb,
    p_routes jsonb,
    p_prefetch_buffer integer,
    p_max_claim_per_worker integer,
    p_max_claim_batch integer,
    p_cluster_wide_cap integer,
    p_lease_ms bigint,
    p_lock_keys jsonb,
    p_skip_task_names text[],
    p_local_taken jsonb,
    p_live_task_ids uuid[]
) RETURNS TABLE(
    row_kind text,
    id uuid,
    task_name text,
    queue_name text,
    input text,
    task_options text,
    execution text,
    task_origin text,
    claimed_at timestamp with time zone,
    retry_count integer,
    max_retries integer,
    priority integer,
    enqueued_at timestamp with time zone,
    trace_carrier text,
    trace_id bytea,
    short_by integer
)
    LANGUAGE plpgsql
    SET jit TO 'off'
    AS $$
#variable_conflict use_column
DECLARE
    v_key bigint;
    v_capped text[];
    v_my_claimed int;
    v_my_in_flight int;
    v_global_in_flight int;
    v_queue_counts jsonb;
    v_budget_counts jsonb;
    v_capacity int;
    v_local_taken bigint;
    v_extra int;
    v_max_claimed int;
    v_local_available int;
    v_global_remaining int;
    v_total int;
    v_available jsonb;
BEGIN
    -- 0. A claim always carries a lease: the status CHECK requires one on every CLAIMED row, and a claim with no
    --    lease would never return to the queue.
    IF p_lease_ms IS NULL OR p_lease_ms <= 0 THEN
        RAISE EXCEPTION 'horsies_claim: the lease must be greater than 0 ms'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The skipped task names: the names that the worker learned another worker runs, bounded per pass.
    IF p_skip_task_names IS NULL OR array_position(p_skip_task_names, NULL) IS NOT NULL
        OR cardinality(p_skip_task_names) > 256 THEN
        RAISE EXCEPTION 'horsies_claim: p_skip_task_names is required, with at most 256 names and no NULL element'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The worker builds both maps from one claim plan, so a route to a budget that p_budgets does not hold is a
    -- defect of the caller.
    IF EXISTS (
        SELECT 1
        FROM jsonb_each_text(p_routes) AS r(row_class, budget_class)
        WHERE NOT (p_budgets ? r.budget_class)
    ) THEN
        RAISE EXCEPTION
            'horsies_claim: p_routes names a budget class that p_budgets does not hold'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The taken slots or seats: one count per budget of the pass. The CASE reads a count as a number only after its
    -- type test.
    IF p_local_taken IS NULL OR jsonb_typeof(p_local_taken) <> 'object' OR EXISTS (
        SELECT 1
        FROM jsonb_each(p_local_taken) AS l(budget_class, taken)
        WHERE NOT (p_budgets ? l.budget_class)
           OR CASE WHEN jsonb_typeof(l.taken) = 'number'
                   THEN (l.taken)::numeric NOT BETWEEN 0 AND 2147483647
                        OR (l.taken)::numeric <> trunc((l.taken)::numeric)
                   ELSE true END
    ) THEN
        RAISE EXCEPTION
            'horsies_claim: p_local_taken is required, one integer count of 0 to 2147483647 per budget of p_budgets'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The live tasks: bounded by the most seats of one worker profile.
    IF p_live_task_ids IS NULL OR array_position(p_live_task_ids, NULL) IS NOT NULL
        OR cardinality(p_live_task_ids) > 1287168 THEN
        RAISE EXCEPTION 'horsies_claim: p_live_task_ids is required, with at most 1287168 ids and no NULL element'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 1. The advisory cap locks, in ascending key order.
    FOR v_key IN
        SELECT elem::bigint AS k
        FROM jsonb_array_elements_text(p_lock_keys) AS elem
        ORDER BY 1
    LOOP
        PERFORM pg_advisory_xact_lock(v_key);
    END LOOP;

    SELECT COALESCE(array_agg(key), ARRAY[]::text[])
    INTO v_capped
    FROM jsonb_object_keys(p_queue_max_concurrency) AS key;

    -- 2. Counts under the cap locks. Per queue: hard mode counts RUNNING and CLAIMED, soft mode RUNNING. Per budget:
    --    this worker's in-flight rows, by the budget that their class routes to.
    SELECT c.my_claimed, c.my_in_flight, c.global_in_flight, c.queue_counts, c.budget_counts
    INTO v_my_claimed, v_my_in_flight, v_global_in_flight, v_queue_counts, v_budget_counts
    FROM horsies_claim_in_flight(p_worker_id, v_capped, p_hard_cap_mode, p_routes) AS c;

    -- 3. Budget math. The capacity of the worker is the sum over budgets; its local taken count the sum of
    --    p_local_taken.
    SELECT COALESCE(SUM(b.capacity::int), 0)
    INTO v_capacity
    FROM jsonb_each_text(p_budgets) AS b(budget_class, capacity);
    SELECT COALESCE(SUM(((l.taken)::numeric)::bigint), 0)
    INTO v_local_taken
    FROM jsonb_each(p_local_taken) AS l(budget_class, taken);
    v_extra := CASE WHEN p_hard_cap_mode THEN 0 ELSE p_prefetch_buffer END;
    v_max_claimed := CASE
        WHEN p_max_claim_per_worker > 0 THEN p_max_claim_per_worker
        WHEN p_prefetch_buffer > 0 THEN v_capacity + p_prefetch_buffer
        ELSE v_capacity END;
    IF v_my_claimed >= v_max_claimed THEN
        RETURN;
    END IF;

    -- A worker with no capacity in service gets no prefetch. The worker is taken by the greater of its rows in flight
    -- and its local taken count: a run whose row moved still takes its slot or seat.
    v_local_available := CASE
        WHEN v_capacity = 0 THEN 0
        ELSE GREATEST(0, v_capacity + v_extra - GREATEST(v_my_in_flight, v_local_taken)) END;

    IF p_cluster_wide_cap IS NOT NULL THEN
        v_global_remaining := GREATEST(0, p_cluster_wide_cap - v_global_in_flight);
    ELSE
        v_global_remaining := 2147483647;
    END IF;

    v_total := LEAST(v_local_available, v_max_claimed - v_my_claimed, v_global_remaining);
    IF v_total <= 0 THEN
        RETURN;
    END IF;

    -- A budget with no capacity in service gets no prefetch. A budget is taken by the greater of its rows in flight and
    -- its p_local_taken.
    SELECT COALESCE(jsonb_object_agg(
               b.budget_class,
               CASE WHEN b.capacity::int = 0 THEN 0
                   ELSE GREATEST(0, b.capacity::int + v_extra
                       - GREATEST(COALESCE((v_budget_counts ->> b.budget_class)::int, 0),
                                  COALESCE(((p_local_taken -> b.budget_class)::numeric)::int, 0)))
                   END
           ), '{}'::jsonb)
    INTO v_available
    FROM jsonb_each_text(p_budgets) AS b(budget_class, capacity);

    -- 4. Candidate selection runs in horsies_claim_candidates, which reuses one generic plan; the accounting above
    --    keeps parameter-specific plans. Everything stays in this transaction.
    RETURN QUERY
    SELECT * FROM horsies_claim_candidates(
        v_total, v_available, p_routes, p_queues, p_queue_priority,
        p_queue_max_concurrency, v_queue_counts, p_max_claim_batch,
        p_worker_id, p_lease_ms, p_skip_task_names, p_live_task_ids
    );
END;
$$;

-- horsies_insert_task_rows: newest text core/migrations/1027_commit_waits_for_replication.sql:624
CREATE OR REPLACE FUNCTION horsies_insert_task_rows(
    p_ids uuid[],
    p_task_names text[],
    p_queue_names text[],
    p_priorities integer[],
    p_inputs text[],
    p_task_options text[],
    p_executions text[],
    p_retention_class_keys text[],
    p_retain_rerun_inputs boolean[],
    p_max_retries integer[],
    p_good_untils timestamp with time zone[],
    p_sent_ats timestamp with time zone[],
    p_enqueued_ats timestamp with time zone[],
    p_task_origins text[],
    p_fingerprint_versions smallint[],
    p_fingerprints bytea[],
    p_key_digests bytea[],
    p_rerun_of_task_ids uuid[],
    p_rerun_root_task_ids uuid[],
    p_trace_carriers text[],
    p_trace_ids bytea[],
    p_row_time timestamp with time zone,
    p_conflict_lock text
) RETURNS TABLE(ordinality bigint, task_id uuid, outcome text)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_count integer;
    v_inserted uuid[];
    v_conflicts uuid[];
BEGIN
    IF p_conflict_lock IS NULL OR p_conflict_lock NOT IN ('NONE', 'FOR_UPDATE') THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: unknown conflict lock'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_row_time IS NULL THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: the row time must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF num_nulls(
        p_ids, p_task_names, p_queue_names, p_priorities, p_inputs, p_task_options, p_executions,
        p_retention_class_keys, p_retain_rerun_inputs, p_max_retries, p_good_untils, p_sent_ats, p_enqueued_ats,
        p_task_origins, p_fingerprint_versions, p_fingerprints, p_key_digests, p_rerun_of_task_ids,
        p_rerun_root_task_ids, p_trace_carriers, p_trace_ids
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: row arrays must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_count := cardinality(p_ids);
    IF cardinality(p_task_names) <> v_count OR cardinality(p_queue_names) <> v_count
       OR cardinality(p_priorities) <> v_count OR cardinality(p_inputs) <> v_count
       OR cardinality(p_task_options) <> v_count OR cardinality(p_executions) <> v_count
       OR cardinality(p_retention_class_keys) <> v_count OR cardinality(p_retain_rerun_inputs) <> v_count
       OR cardinality(p_max_retries) <> v_count OR cardinality(p_good_untils) <> v_count
       OR cardinality(p_sent_ats) <> v_count OR cardinality(p_enqueued_ats) <> v_count
       OR cardinality(p_task_origins) <> v_count OR cardinality(p_fingerprint_versions) <> v_count
       OR cardinality(p_fingerprints) <> v_count OR cardinality(p_key_digests) <> v_count
       OR cardinality(p_rerun_of_task_ids) <> v_count OR cardinality(p_rerun_root_task_ids) <> v_count
       OR cardinality(p_trace_carriers) <> v_count OR cardinality(p_trace_ids) <> v_count THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: row array lengths differ'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF array_position(p_task_names, NULL) IS NOT NULL OR array_position(p_queue_names, NULL) IS NOT NULL
       OR array_position(p_priorities, NULL) IS NOT NULL OR array_position(p_inputs, NULL) IS NOT NULL
       OR array_position(p_executions, NULL) IS NOT NULL
       OR array_position(p_retention_class_keys, NULL) IS NOT NULL
       OR array_position(p_retain_rerun_inputs, NULL) IS NOT NULL
       OR array_position(p_max_retries, NULL) IS NOT NULL OR array_position(p_sent_ats, NULL) IS NOT NULL
       OR array_position(p_enqueued_ats, NULL) IS NOT NULL
       OR array_position(p_task_origins, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: a required row value is NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- count(DISTINCT) skips NULL, so a NULL id fails this check too.
    IF v_count <> (SELECT count(DISTINCT u.id) FROM unnest(p_ids) AS u(id)) THEN
        RAISE EXCEPTION 'horsies_insert_task_rows: task ids must be distinct and non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_count = 0 THEN
        RETURN;
    END IF;

    WITH inserted AS (
        INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
            created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
            enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
            finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
            next_retry_at, good_until, task_origin, updated_at, retain_rerun_input, rerun_of_task_id,
            rerun_root_task_id, trace_carrier, trace_id, attempt_claims, first_claimed_at
        )
        SELECT
            r.id, r.task_name, r.queue_name, r.priority, r.input, r.task_options, r.execution,
            r.retention_class_key, r.sent_at,
            p_row_time, r.fingerprint_version, r.fingerprint, r.key_digest, 'PENDING',
            r.enqueued_at, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, 0, r.max_retries,
            NULL, r.good_until, r.task_origin, p_row_time, r.retain_rerun_input, r.rerun_of_task_id,
            r.rerun_root_task_id, r.trace_carrier, r.trace_id, 0, NULL
        FROM unnest(
            p_ids, p_task_names, p_queue_names, p_priorities, p_inputs, p_task_options, p_executions,
            p_retention_class_keys, p_retain_rerun_inputs, p_max_retries, p_good_untils, p_sent_ats,
            p_enqueued_ats, p_task_origins, p_fingerprint_versions, p_fingerprints, p_key_digests,
            p_rerun_of_task_ids, p_rerun_root_task_ids, p_trace_carriers, p_trace_ids
        ) AS r(
            id, task_name, queue_name, priority, input, task_options, execution, retention_class_key,
            retain_rerun_input, max_retries, good_until, sent_at, enqueued_at, task_origin,
            fingerprint_version, fingerprint, key_digest, rerun_of_task_id, rerun_root_task_id, trace_carrier,
            trace_id
        )
        ORDER BY r.id
        ON CONFLICT (id) DO NOTHING
        RETURNING horsies_tasks.id
    )
    SELECT COALESCE(array_agg(i.id), ARRAY[]::uuid[]) INTO v_inserted FROM inserted i;

    IF cardinality(v_inserted) = v_count THEN
        RETURN QUERY
        SELECT u.position, u.id, 'INSERTED'::text
        FROM unnest(p_ids) WITH ORDINALITY AS u(id, position)
        ORDER BY u.position;
        RETURN;
    END IF;

    PERFORM horsies_commit_waits_for_replication();
    SELECT array_agg(u.id ORDER BY u.id) INTO v_conflicts
    FROM unnest(p_ids) AS u(id)
    WHERE u.id <> ALL (v_inserted);

    -- New statements, so their snapshots see a row whose insert committed while the insert above waited on it.
    -- FOR_UPDATE locks the conflicting rows in id order first; a row that a move deleted meanwhile is skipped by
    -- the lock and absent from the read that follows.
    IF p_conflict_lock = 'FOR_UPDATE' THEN
        PERFORM 1
        FROM horsies_tasks t
        WHERE t.id = ANY (v_conflicts)
        ORDER BY t.id
        FOR UPDATE;
    END IF;

    RETURN QUERY
    WITH requested AS (
        SELECT r.id, r.position, r.fingerprint_version, r.fingerprint, r.sent_at
        FROM unnest(p_ids, p_fingerprint_versions, p_fingerprints, p_sent_ats) WITH ORDINALITY
            AS r(id, fingerprint_version, fingerprint, sent_at, position)
    ),
    stored AS (
        SELECT t.id, t.command_fingerprint_version, t.command_fingerprint, t.sent_at
        FROM horsies_tasks t
        WHERE t.id = ANY (v_conflicts)
    )
    SELECT q.position, q.id,
        CASE
            WHEN q.id = ANY (v_inserted) THEN 'INSERTED'
            WHEN s.id IS NULL THEN 'CONFLICT_UNVERIFIABLE'
            WHEN q.fingerprint IS NULL OR s.command_fingerprint IS NULL THEN 'PAYLOAD_MISMATCH'
            WHEN s.command_fingerprint_version = q.fingerprint_version
                 AND s.command_fingerprint = q.fingerprint
                 AND s.sent_at = q.sent_at THEN 'SAME_COMMAND'
            ELSE 'PAYLOAD_MISMATCH'
        END::text
    FROM requested q
    LEFT JOIN stored s ON s.id = q.id
    ORDER BY q.position;
END
$$;

-- horsies_render_history_reader: newest text core/migrations/1031_history_readers_refuse_a_missing_leaf.sql:85
CREATE OR REPLACE FUNCTION horsies_render_history_reader(p_reader text) RETURNS text
    LANGUAGE plpgsql STABLE
    SET "TimeZone" TO 'UTC'
    AS $renderer$
DECLARE
    v_header text;
    v_declare text := '';
    v_live_probe text := '';
    v_probe text;
    v_absence text;
    v_with_fallback boolean;
    v_pruned text;
    v_fallback text := '';
    v_any_id text;
    v_history_section text := '';
BEGIN
    CASE p_reader
        WHEN 'DUPLICATE_GUARD' THEN
            v_header := 'horsies_task_history_duplicate_staged(p_task_id uuid) RETURNS boolean';
            v_probe := $probe$
            PERFORM 1 FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN TRUE;
            END IF;$probe$;
            v_absence := 'RETURN EXISTS (SELECT 1 FROM horsies_task_history_clock_exceptions AS e '
                || 'WHERE e.task_id = p_task_id);';
            v_with_fallback := FALSE;
        WHEN 'PROVENANCE' THEN
            v_header := 'horsies_task_provenance_staged(p_task_id uuid) RETURNS TABLE(task_id uuid, status text, '
                || 'terminal_at timestamp with time zone, terminalization_kind text, task_origin text, '
                || 'command_fingerprint_version smallint, command_fingerprint bytea, '
                || 'sent_at timestamp with time zone)';
            v_probe := $probe$
            RETURN QUERY SELECT h.task_id, h.status::text, h.terminal_at, h.terminalization_kind::text,
                h.task_origin, h.command_fingerprint_version, h.command_fingerprint, h.sent_at
            FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN;
            END IF;$probe$;
            v_absence := 'RETURN;';
            v_with_fallback := TRUE;
        WHEN 'DETAIL' THEN
            v_header := 'horsies_task_detail_staged(p_task_id uuid) RETURNS TABLE(location text, '
                || 'task_row horsies_task_history)';
            v_declare := E'\n    v_row horsies_task_history;';
            v_live_probe := $probe$
    IF EXISTS (SELECT 1 FROM horsies_tasks AS t WHERE t.id = p_task_id) THEN
        RETURN QUERY SELECT 'LIVE'::text, NULL::horsies_task_history;
        RETURN;
    END IF;$probe$;
            v_probe := $probe$
            SELECT h.* INTO v_row FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN QUERY SELECT 'HISTORY'::text, v_row;
                RETURN;
            END IF;$probe$;
            v_absence := 'RETURN;';
            v_with_fallback := TRUE;
        WHEN 'RESULT' THEN
            v_header := 'horsies_task_result_staged(p_task_id uuid) RETURNS TABLE(location text, status text, '
                || 'failed_reason text, result_envelope_version smallint, result_payload bytea, '
                || 'result_digest bytea, task_name text)';
            v_live_probe := $probe$
    RETURN QUERY SELECT 'LIVE'::text, t.status::text, NULL::text, NULL::smallint, NULL::bytea, NULL::bytea,
        t.task_name::text
    FROM horsies_tasks AS t WHERE t.id = p_task_id;
    IF FOUND THEN
        RETURN;
    END IF;$probe$;
            v_probe := $probe$
            RETURN QUERY SELECT 'HISTORY'::text, h.status::text, h.final_failed_reason,
                h.result_envelope_version, h.result_payload, h.result_digest, h.task_name::text
            FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN;
            END IF;$probe$;
            v_absence := 'RETURN;';
            v_with_fallback := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_render_history_reader: unknown reader %', p_reader
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    SELECT
        string_agg(
            format(E'\n        IF v_effective_birth < %L::timestamptz THEN%s\n        END IF;', m.upper_anchor,
                   format(v_probe, m.leaf_name)),
            '' ORDER BY m.probe_position
        ),
        string_agg(format(v_probe, m.leaf_name), '' ORDER BY m.probe_position DESC)
    INTO v_pruned, v_any_id
    FROM horsies_task_lookup_manifest AS m;

    IF v_with_fallback THEN
        SELECT string_agg(
            format(E'\n        IF v_effective_birth >= %L::timestamptz THEN%s\n        END IF;', m.upper_anchor,
                   format(v_probe, m.leaf_name)),
            '' ORDER BY m.probe_position DESC
        )
        INTO v_fallback
        FROM horsies_task_lookup_manifest AS m;
    END IF;

    IF v_pruned IS NOT NULL THEN
        v_history_section := format(
            $section$
    BEGIN
    v_birth_at := horsies_uuid7_birth(p_task_id);
    IF v_birth_at IS NOT NULL THEN
        v_effective_birth := v_birth_at - interval '5 seconds';%s%s
    ELSE%s
    END IF;
    EXCEPTION WHEN undefined_table THEN
        RAISE EXCEPTION 'history leaf missing: %s probes a leaf whose relation does not exist'
            USING ERRCODE = '55H01', DETAIL = SQLERRM,
                HINT = 'The next coverage pass creates the leaf again or publishes the readers without it.';
    END;$section$,
            v_pruned, COALESCE(v_fallback, ''), v_any_id,
            (SELECT s.signature FROM horsies_history_reader_signatures() AS s WHERE s.reader = p_reader)
        );
    END IF;

    RETURN format(
        $function$CREATE OR REPLACE FUNCTION %s
    LANGUAGE plpgsql STABLE STRICT
    SET enable_seqscan TO 'off'
    AS $reader$
#variable_conflict use_column
DECLARE%s
    v_birth_at timestamp with time zone;
    v_effective_birth timestamp with time zone;
BEGIN%s%s
    %s
END
$reader$$function$,
        v_header, v_declare, v_live_probe, v_history_section, v_absence
    );
END
$renderer$;

-- horsies_cancel_task: newest text core/migrations/1034_notices_after_the_commit.sql:1289
CREATE OR REPLACE FUNCTION horsies_cancel_task(p_task_id uuid, p_include_running boolean, p_release_line integer)
RETURNS TABLE(
    task_id uuid,
    ordinality bigint,
    outcome text,
    terminal_at timestamp with time zone,
    terminalization_kind text,
    observed_status text,
    observed_worker_id text,
    observed_claimed_at timestamp with time zone,
    guard_kind text,
    observed_guard jsonb
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_row horsies_tasks;
    v_provenance record;
    v_terminal_at timestamptz;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_cancel_task');
    IF num_nulls(p_task_id, p_include_running) <> 0 THEN
        RAISE EXCEPTION 'horsies_cancel_task: the task and the running choice are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.task_origin, t AS task
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE;

    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF NOT FOUND THEN
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'TASK_ABSENT'::text, NULL::timestamptz, NULL::text,
                NULL::text, NULL::text, NULL::timestamptz, NULL::text, NULL::jsonb;
            RETURN;
        END IF;
        RETURN QUERY SELECT
            p_task_id, NULL::bigint,
            CASE
                WHEN v_provenance.task_origin = 'PLAIN' AND v_provenance.terminalization_kind = 'CANCEL_ADMIN'
                THEN 'ALREADY_APPLIED'
                ELSE 'SOURCE_STATE_CONFLICT'
            END::text,
            v_provenance.terminal_at, v_provenance.terminalization_kind::text,
            v_provenance.status::text, NULL::text, NULL::timestamptz,
            CASE
                WHEN v_provenance.task_origin <> 'PLAIN' THEN 'NOT_A_PLAIN_TASK'
                WHEN v_provenance.terminalization_kind = 'CANCEL_ADMIN' THEN NULL
                ELSE 'FOREIGN_TERMINALIZATION'
            END::text,
            NULL::jsonb;
        RETURN;
    END IF;

    IF v_task.task_origin <> 'PLAIN' THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, 'NOT_A_PLAIN_TASK'::text,
            NULL::jsonb;
        RETURN;
    END IF;
    IF NOT (v_task.status IN ('PENDING', 'CLAIMED') OR (p_include_running AND v_task.status = 'RUNNING')) THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
        RETURN;
    END IF;

    v_terminal_at := NOW();
    v_row := v_task.task;
    IF v_row.status = 'RUNNING' THEN
        INSERT INTO horsies_task_attempts (
            task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message, failed_reason,
            worker_id, worker_hostname, worker_pid, worker_process_name,
            phase_record_version, enqueued_at, claimed_at, attempt_claims, first_claimed_at, placed_at,
            finalizing_at, recorded_by, last_seen_at
        )
        VALUES (
            v_row.id, v_row.retry_count + 1, 'CANCELLED', FALSE, COALESCE(v_row.started_at, v_terminal_at),
            v_terminal_at, 'TASK_CANCELLED', 'Cancelled via monitoring API', NULL,
            v_row.claimed_by_worker_id, v_row.worker_hostname, v_row.worker_pid, v_row.worker_process_name,
            -- Phase record version 1, from the locked row. The cancel observed no placement and records no last
            -- sign of life: the attempt ended at the cancel.
            1, v_row.enqueued_at, v_row.claimed_at, v_row.attempt_claims, v_row.first_claimed_at, NULL,
            v_row.finalizing_at, 'CANCEL', NULL
        );
    END IF;
    PERFORM horsies_move_task_to_history(
        v_row, 'CANCELLED', 'CANCEL_ADMIN', v_terminal_at, NULL, 'TASK_CANCELLED', 'Cancelled via monitoring API'
    );
    IF v_row.status = 'RUNNING' THEN
        PERFORM horsies_owe_notice(
            'horsies_task_cancel',
            p_task_id::text || ' ' || floor(extract(epoch FROM v_row.claimed_at) * 1000000)::bigint::text
        );
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'CANCEL_ADMIN'::text,
        v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
END
$$;

-- horsies_requeue_stale_claims: newest text core/migrations/1035_run_tables.sql:2315
CREATE OR REPLACE FUNCTION horsies_requeue_stale_claims(
    p_evidence text,
    p_stale_after_ms integer,
    p_owner_worker_id text,
    p_claimed_before timestamp with time zone,
    p_batch_size integer
) RETURNS TABLE(
    task_id uuid,
    task_name text,
    queue_name text
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_stale uuid[];
BEGIN
    CASE p_evidence
        WHEN 'BEAT_AGE' THEN
            IF p_stale_after_ms IS NULL OR p_stale_after_ms < 0
               OR num_nulls(p_owner_worker_id, p_claimed_before) <> 2 THEN
                RAISE EXCEPTION 'horsies_requeue_stale_claims: BEAT_AGE takes a threshold of 0 ms or more and no owner'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'OWNER_GONE' THEN
            IF p_stale_after_ms IS NOT NULL OR num_nulls(p_owner_worker_id, p_claimed_before) <> 0 THEN
                RAISE EXCEPTION
                    'horsies_requeue_stale_claims: OWNER_GONE takes an owner and a claim bound and no threshold'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_requeue_stale_claims: unknown evidence'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    IF p_batch_size IS NULL OR p_batch_size < 1 OR p_batch_size > 10000 THEN
        RAISE EXCEPTION 'horsies_requeue_stale_claims: the batch size must be 1 to 10000'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The probes are scalar subqueries, so each candidate reads the heartbeat leaf index and the node index once,
    -- whatever the size of those tables; the update finds its targets by id.
    CASE p_evidence
        WHEN 'BEAT_AGE' THEN
            v_stale := ARRAY(
                SELECT t.id
                FROM horsies_tasks t
                WHERE t.status = 'CLAIMED'
                  AND t.claimed_at < NOW() - make_interval(secs => p_stale_after_ms / 1000.0)
                  AND (
                      SELECT h.sent_at
                      FROM horsies_heartbeats h
                      WHERE h.task_id = t.id
                        AND h.role = 'claimer'
                        AND h.sent_at >= NOW() - make_interval(secs => p_stale_after_ms / 1000.0)
                      ORDER BY h.sent_at DESC
                      LIMIT 1
                  ) IS NULL
                  AND (
                      t.task_origin <> 'GRAPH_NODE'
                      OR (
                          SELECT wt.status
                          FROM horsies_graph_nodes wt
                          WHERE wt.task_id = t.id
                      ) IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING')
                  )
                LIMIT p_batch_size
                FOR UPDATE OF t SKIP LOCKED
            );
        WHEN 'OWNER_GONE' THEN
            v_stale := ARRAY(
                SELECT t.id
                FROM horsies_tasks t
                WHERE t.status = 'CLAIMED'
                  AND t.claimed_by_worker_id = p_owner_worker_id
                  AND t.claimed_at < p_claimed_before
                  AND (
                      t.task_origin <> 'GRAPH_NODE'
                      OR (
                          SELECT wt.status
                          FROM horsies_graph_nodes wt
                          WHERE wt.task_id = t.id
                      ) IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING')
                  )
                LIMIT p_batch_size
                FOR UPDATE OF t SKIP LOCKED
            );
    END CASE;
    RETURN QUERY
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
    WHERE t.id = ANY (v_stale)
    RETURNING t.id, t.task_name::text, t.queue_name::text;
END
$$;

-- horsies_cancel_owned_orphan: newest text core/migrations/1035_run_tables.sql:2420
CREATE OR REPLACE FUNCTION horsies_cancel_owned_orphan(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone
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
    observed_guard jsonb
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_capture record;
    v_task horsies_tasks;
    v_terminal_at timestamptz;
BEGIN
    IF num_nulls(p_task_id, p_worker_id, p_claimed_at) <> 0 THEN
        RAISE EXCEPTION 'horsies_cancel_owned_orphan: the task, the worker and the claim generation are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    -- One capture: the whole row locked (the move takes it as read here), and the runnable node link read beside
    -- it. A node in a final status does not count as runnable and leaves the task orphaned.
    SELECT t AS task,
           (
               SELECT wt.status
               FROM horsies_graph_nodes wt
               WHERE wt.task_id = t.id
                 AND wt.status IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING')
               ORDER BY wt.id
               LIMIT 1
           ) AS node_status
    INTO v_capture
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE;

    IF FOUND THEN
        v_task := v_capture.task;
    END IF;
    IF FOUND
       AND v_task.status = 'CLAIMED'
       AND v_task.claimed_by_worker_id = p_worker_id
       AND v_task.claimed_at = p_claimed_at
       AND v_task.task_origin = 'GRAPH_NODE' THEN
        IF v_capture.node_status IS NULL THEN
            v_terminal_at := NOW();
            PERFORM horsies_move_task_to_history(
                v_task, 'CANCELLED', 'CANCEL_ORPHAN', v_terminal_at,
                NULL, 'RUN_CHECK_FAILED',
                'Workflow task orphaned: no live workflow_task linkage'
            );
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'CANCEL_ORPHAN'::text,
                v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
            RETURN;
        END IF;

        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, 'WORKFLOW_LINK_STATE'::text,
            jsonb_build_object('node_status', v_capture.node_status);
        RETURN;
    END IF;

    RETURN QUERY
    SELECT m.task_id, m.ordinality, m.outcome, m.terminal_at, m.terminalization_kind, m.observed_status,
           m.observed_worker_id::text, m.observed_claimed_at, m.guard_kind, m.observed_guard
    FROM horsies_terminalization_miss(
        p_task_id, 'CANCEL_ORPHAN', 'OWNER_AND_GENERATION', p_worker_id, p_claimed_at
    ) AS m;
END
$$;

-- horsies_cancel_orphaned_tasks: newest text core/migrations/1035_run_tables.sql:2503
CREATE OR REPLACE FUNCTION horsies_cancel_orphaned_tasks(p_batch_size integer) RETURNS TABLE(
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
    task_name text,
    queue_name text
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_cursor_created_at timestamptz;
    v_cursor_id uuid;
    v_upper_created_at timestamptz;
    v_upper_id uuid;
    v_scan_created_at timestamptz[];
    v_scan_ids uuid[];
    v_ids uuid[];
    v_scan_count integer;
    v_cycle_complete boolean;
    v_terminal_at timestamptz;
BEGIN
    IF p_batch_size IS NULL OR p_batch_size <= 0 THEN
        RAISE EXCEPTION 'horsies_cancel_orphaned_tasks: p_batch_size must be a positive integer'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT c.last_created_at, c.last_id, c.cycle_upper_created_at, c.cycle_upper_id
    INTO v_cursor_created_at, v_cursor_id, v_upper_created_at, v_upper_id
    FROM horsies_recovery_scan_cursors c
    WHERE c.scan_name = 'orphan_workflow_tasks'
    FOR UPDATE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'orphan workflow-task scan cursor is absent'
            USING ERRCODE = 'data_corrupted';
    END IF;

    IF v_upper_id IS NULL THEN
        SELECT t.created_at, t.id
        INTO v_upper_created_at, v_upper_id
        FROM horsies_tasks t
        WHERE t.task_origin = 'GRAPH_NODE'
          AND t.status IN ('CLAIMED', 'PENDING')
        ORDER BY t.created_at DESC, t.id DESC
        LIMIT 1;
    END IF;

    IF v_cursor_id IS NULL THEN
        SELECT array_agg(s.created_at ORDER BY s.created_at, s.id),
               array_agg(s.id ORDER BY s.created_at, s.id)
        INTO v_scan_created_at, v_scan_ids
        FROM (
            SELECT t.created_at, t.id
            FROM horsies_tasks t
            WHERE t.task_origin = 'GRAPH_NODE'
              AND t.status IN ('CLAIMED', 'PENDING')
              AND v_upper_id IS NOT NULL
              AND (t.created_at, t.id) <= (v_upper_created_at, v_upper_id)
            ORDER BY t.created_at, t.id
            LIMIT p_batch_size
        ) s;
    ELSE
        SELECT array_agg(s.created_at ORDER BY s.created_at, s.id),
               array_agg(s.id ORDER BY s.created_at, s.id)
        INTO v_scan_created_at, v_scan_ids
        FROM (
            SELECT t.created_at, t.id
            FROM horsies_tasks t
            WHERE t.task_origin = 'GRAPH_NODE'
              AND t.status IN ('CLAIMED', 'PENDING')
              AND v_upper_id IS NOT NULL
              AND (t.created_at, t.id) > (v_cursor_created_at, v_cursor_id)
              AND (t.created_at, t.id) <= (v_upper_created_at, v_upper_id)
            ORDER BY t.created_at, t.id
            LIMIT p_batch_size
        ) s;
    END IF;
    v_scan_count := COALESCE(cardinality(v_scan_ids), 0);
    v_cycle_complete := v_scan_count < p_batch_size
        OR (
            v_scan_count > 0
            AND (v_scan_created_at[v_scan_count], v_scan_ids[v_scan_count]) = (v_upper_created_at, v_upper_id)
        );

    SELECT array_agg(s.id ORDER BY s.id) INTO v_ids
    FROM (
        SELECT candidate.id
        FROM unnest(COALESCE(v_scan_ids, '{}'::uuid[])) AS scanned(id)
        CROSS JOIN LATERAL (
            SELECT t.id
            FROM horsies_tasks t
            LEFT JOIN LATERAL (
                SELECT TRUE AS found
                FROM horsies_graph_nodes wt
                WHERE wt.task_id = t.id
                  AND wt.status IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING')
                LIMIT 1
            ) runnable_link ON TRUE
            WHERE t.id = scanned.id
              AND t.task_origin = 'GRAPH_NODE'
              AND t.status IN ('CLAIMED', 'PENDING')
              AND runnable_link.found IS NULL
            LIMIT 1
            FOR UPDATE OF t SKIP LOCKED
        ) candidate
    ) s;

    UPDATE horsies_recovery_scan_cursors c
    SET last_created_at = CASE WHEN v_cycle_complete THEN NULL ELSE v_scan_created_at[v_scan_count] END,
        last_id = CASE WHEN v_cycle_complete THEN NULL ELSE v_scan_ids[v_scan_count] END,
        cycle_upper_created_at = CASE WHEN v_cycle_complete THEN NULL ELSE v_upper_created_at END,
        cycle_upper_id = CASE WHEN v_cycle_complete THEN NULL ELSE v_upper_id END,
        completed_cycles = c.completed_cycles + CASE WHEN v_cycle_complete THEN 1 ELSE 0 END,
        last_scan_rows = v_scan_count,
        last_candidate_rows = COALESCE(cardinality(v_ids), 0),
        last_scan_at = statement_timestamp()
    WHERE c.scan_name = 'orphan_workflow_tasks';

    IF v_ids IS NULL THEN
        RETURN;
    END IF;

    v_terminal_at := NOW();
    -- The outcome rows come from the locked live rows before the batch move deletes them. RETURN QUERY materializes
    -- at once; it does not end the function.
    RETURN QUERY SELECT
        t.id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'CANCEL_ORPHAN_SWEEP'::text,
        t.status::text, t.claimed_by_worker_id::text, t.claimed_at, NULL::text, NULL::jsonb,
        t.task_name::text, t.queue_name::text
    FROM horsies_tasks t
    WHERE t.id = ANY(v_ids);

    PERFORM horsies_move_tasks_to_history(
        v_ids, 'CANCELLED', 'CANCEL_ORPHAN_SWEEP', v_terminal_at,
        NULL, 'RUN_CHECK_FAILED',
        'Workflow task orphaned: no live workflow_task linkage'
    );
END
$$;

-- horsies_monitoring_task_detail: newest text core/migrations/1035_run_tables.sql:4485
CREATE OR REPLACE FUNCTION horsies_monitoring_task_detail(
    p_task_id uuid,
    p_with_result boolean,
    p_with_attempts boolean
) RETURNS TABLE (
    location text,
    task_id uuid,
    task_name character varying,
    queue_name character varying,
    priority integer,
    status text,
    task_origin text,
    retry_count integer,
    max_retries integer,
    sent_at timestamp with time zone,
    enqueued_at timestamp with time zone,
    claimed_at timestamp with time zone,
    started_at timestamp with time zone,
    good_until timestamp with time zone,
    worker_id character varying,
    worker_hostname character varying,
    worker_pid integer,
    worker_process_name character varying,
    next_retry_at timestamp with time zone,
    execution text,
    terminal_at timestamp with time zone,
    terminalization_kind text,
    error_code text,
    final_failed_reason text,
    result_envelope_version smallint,
    result_payload bytea,
    result_digest bytea,
    attempt_archive_version smallint,
    attempt_snapshot bytea,
    attempt_snapshot_digest bytea,
    workflow_id uuid,
    workflow_task_index integer,
    absence_reason text,
    trace_id bytea
)
    LANGUAGE plpgsql STABLE
AS $$
#variable_conflict use_column
DECLARE
    v_detail record;
    v_location text;
    v_row horsies_task_history;
BEGIN
    IF p_task_id IS NULL OR p_with_result IS NULL OR p_with_attempts IS NULL THEN
        RAISE EXCEPTION 'horsies_monitoring_task_detail: task id and both part flags are required'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;

    RETURN QUERY
    SELECT 'LIVE'::text, t.id, t.task_name, t.queue_name, t.priority, t.status::text, t.task_origin,
           t.retry_count, t.max_retries, t.sent_at, t.enqueued_at, t.claimed_at, t.started_at, t.good_until,
           t.claimed_by_worker_id, t.worker_hostname, t.worker_pid, t.worker_process_name, t.next_retry_at,
           t.execution, NULL::timestamptz, NULL::text, NULL::text, NULL::text,
           NULL::smallint, NULL::bytea, NULL::bytea,
           CASE WHEN p_with_attempts THEN 2::smallint END,
           CASE WHEN p_with_attempts THEN horsies_encode_attempt_archive(t) END,
           NULL::bytea,
           link.run_id, link.node_index, NULL::text, t.trace_id
    FROM horsies_tasks AS t
    LEFT JOIN horsies_graph_nodes AS link ON link.task_id = t.id
    WHERE t.id = p_task_id;
    IF FOUND THEN
        RETURN;
    END IF;

    SELECT d.location, d.task_row INTO v_detail
    FROM horsies_task_detail_staged(p_task_id) AS d;
    IF FOUND THEN
        v_location := v_detail.location;
        v_row := v_detail.task_row;
        IF v_location IS DISTINCT FROM 'HISTORY' THEN
            RAISE EXCEPTION 'horsies_monitoring_task_detail: the published reader reports task % at location % after '
                'a live miss in the same snapshot', p_task_id, v_location
                USING ERRCODE = 'data_corrupted';
        END IF;
        RETURN QUERY
        SELECT 'HISTORY'::text, v_row.task_id, v_row.task_name, v_row.queue_name, v_row.priority,
               v_row.status::text, v_row.task_origin, v_row.retry_count, v_row.max_retries, v_row.sent_at,
               v_row.enqueued_at, v_row.claimed_at, v_row.started_at, v_row.good_until,
               v_row.last_claimed_worker_id, v_row.last_worker_hostname, v_row.last_worker_pid,
               v_row.last_worker_process_name, NULL::timestamptz, NULL::text,
               v_row.terminal_at, v_row.terminalization_kind::text, v_row.error_code, v_row.final_failed_reason,
               CASE WHEN p_with_result THEN v_row.result_envelope_version END,
               CASE WHEN p_with_result THEN v_row.result_payload END,
               CASE WHEN p_with_result THEN v_row.result_digest END,
               CASE WHEN p_with_attempts THEN v_row.attempt_archive_version END,
               CASE WHEN p_with_attempts THEN v_row.attempt_snapshot END,
               CASE WHEN p_with_attempts THEN v_row.attempt_snapshot_digest END,
               link.run_id, link.node_index, NULL::text, v_row.trace_id
        FROM (SELECT 1) AS one
        LEFT JOIN horsies_graph_nodes AS link ON link.task_id = p_task_id;
        RETURN;
    END IF;

    RETURN QUERY
    SELECT 'ABSENT'::text, p_task_id, NULL::character varying, NULL::character varying, NULL::integer, NULL::text,
           NULL::text, NULL::integer, NULL::integer, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
           NULL::timestamptz, NULL::timestamptz, NULL::character varying, NULL::character varying, NULL::integer,
           NULL::character varying, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::text, NULL::text,
           NULL::text, NULL::smallint, NULL::bytea, NULL::bytea, NULL::smallint, NULL::bytea, NULL::bytea,
           NULL::uuid, NULL::integer,
           horsies_task_absence_reason(p_task_id), NULL::bytea;
END;
$$;

-- horsies_start_attempt: newest text core/migrations/1035_run_tables.sql:6144
CREATE OR REPLACE FUNCTION horsies_start_attempt(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_worker_pid integer,
    p_worker_hostname text,
    p_worker_process_name text
) RETURNS TABLE(
    outcome text,
    miss_reason text,
    started_at timestamp with time zone,
    workflow_id uuid,
    workflow_task_index integer,
    root_workflow_id uuid
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_link record;
    v_workflow_id uuid;
    v_workflow_task_index integer;
    v_root_workflow_id uuid;
BEGIN
    IF num_nulls(
        p_task_id, p_worker_id, p_claimed_at, p_worker_pid, p_worker_hostname, p_worker_process_name
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_start_attempt: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.claim_expires_at, t.good_until, t.task_origin
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR NO KEY UPDATE;

    IF NOT FOUND THEN
        RETURN QUERY SELECT 'MISSED'::text, 'NOT_HELD'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF v_task.status = 'CLAIMED'
       AND v_task.claimed_by_worker_id = p_worker_id
       AND v_task.good_until <= NOW() THEN
        RETURN QUERY
        SELECT 'MISSED'::text, 'DEADLINE_PASSED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF (
        v_task.status = 'CLAIMED'
        AND v_task.claimed_by_worker_id = p_worker_id
        AND v_task.claimed_at = p_claimed_at
    ) IS NOT TRUE THEN
        RETURN QUERY SELECT 'MISSED'::text, 'NOT_HELD'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF v_task.claim_expires_at <= NOW() THEN
        RETURN QUERY
        SELECT 'MISSED'::text, 'LEASE_EXPIRED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;

    IF v_task.task_origin = 'GRAPH_NODE' THEN
        -- The node by task_id (ix_horsies_workflow_tasks_task_id), its workflow by primary key, unlocked: one probe of
        -- each, which the status guards and the root workflow id share.
        SELECT n.id AS node_id, n.status AS node_status, n.run_id, n.node_index,
               w.status AS workflow_status, coalesce(w.root_run_id, w.id) AS root_run_id
        INTO v_link
        FROM horsies_graph_nodes n
        LEFT JOIN horsies_runs w ON w.id = n.run_id
        WHERE n.task_id = p_task_id
        FOR UPDATE OF n;
        IF FOUND AND v_link.workflow_status = 'PAUSED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'RUN_PAUSED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF FOUND AND v_link.workflow_status = 'CANCELLED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'RUN_CANCELLED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF FOUND AND v_link.workflow_status = 'EXPIRED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'RUN_EXPIRED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF NOT FOUND OR v_link.node_status NOT IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING') THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'NODE_NOT_LINKED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        v_workflow_id := v_link.run_id;
        v_workflow_task_index := v_link.node_index;
        v_root_workflow_id := v_link.root_run_id;
    END IF;

    UPDATE horsies_tasks t
    SET status = 'RUNNING',
        claim_expires_at = NULL,
        started_at = NOW(),
        worker_pid = p_worker_pid,
        worker_hostname = p_worker_hostname,
        worker_process_name = p_worker_process_name,
        no_capable_worker_since = NULL,
        updated_at = NOW()
    WHERE t.id = p_task_id;

    IF v_task.task_origin = 'GRAPH_NODE' THEN
        IF v_link.node_status <> 'RUNNING' THEN
            UPDATE horsies_graph_nodes n
            SET status = 'RUNNING',
                started_at = NOW()
            WHERE n.id = v_link.node_id;
        END IF;
    END IF;

    RETURN QUERY SELECT 'STARTED'::text, NULL::text, NOW(), v_workflow_id, v_workflow_task_index, v_root_workflow_id;
END
$$;

-- horsies_move_task_to_history: newest text core/migrations/1035_run_tables.sql:6352
CREATE OR REPLACE FUNCTION horsies_move_task_to_history(p_task horsies_tasks, p_terminal_status text, p_terminalization_kind text, p_terminal_at timestamp with time zone, p_result text, p_error_code text, p_failed_reason text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_requires_deferred_phase2 boolean;
    v_workflow_id uuid;
    v_workflow_node_row_id uuid;
    v_rerun_disposition varchar(32);
    v_rerun_version smallint;
    v_rerun_digest bytea;
    v_rerun_inline bytea;
    v_rerun_envelope bytea;
    v_attempt_snapshot bytea;
    v_result_payload bytea;
    v_result_digest bytea;
    v_history_rows bigint;
    v_deleted_rows bigint;
BEGIN
    CASE p_terminalization_kind
        WHEN 'COMPLETE_LOCKED' THEN
            IF p_terminal_status <> 'COMPLETED' THEN
                RAISE EXCEPTION 'completion-locked projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'COMPLETE_FUSED' THEN
            IF p_terminal_status <> 'COMPLETED' THEN
                RAISE EXCEPTION 'completion-fused projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'FAIL_RUNNING' THEN
            IF p_terminal_status <> 'FAILED' THEN
                RAISE EXCEPTION 'running-failure projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'FAIL_STALE' THEN
            IF p_terminal_status <> 'FAILED' THEN
                RAISE EXCEPTION 'stale-failure projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'EXPIRE_CLAIMED' THEN
            IF p_terminal_status <> 'EXPIRED' THEN
                RAISE EXCEPTION 'claimed-expiry projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'CANCEL_ADMIN' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'administrative-cancel projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'CANCEL_ORPHAN' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'orphan-cancel projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_CLAIM' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'pause-abandon projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'pause-abandon-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_SWEEP' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'paused-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'RUN_CANCEL_CLAIM' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'RUN_CANCEL_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'RUN_CANCEL_SWEEP' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'cancelled-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        ELSE
            RAISE EXCEPTION 'terminalization kind % has no single-row move', p_terminalization_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    IF p_task.id IS NULL THEN
        RAISE EXCEPTION 'the move needs the live row that the caller locked; got a NULL row';
    END IF;
    IF p_task.status NOT IN ('PENDING', 'CLAIMED', 'RUNNING') THEN
        RAISE EXCEPTION 'live task % has non-live status %', p_task.id, p_task.status;
    END IF;
    IF p_terminal_at IS NULL THEN
        RAISE EXCEPTION 'terminal timestamp is required to move task %', p_task.id;
    END IF;
    -- The leaf lock of the row's leaf, shared, before the first read of history: see "Retention" above.
    PERFORM pg_advisory_xact_lock_shared(horsies_task_history_leaf_lock_key(p_task.retention_class_key, p_terminal_at));
    IF horsies_task_history_duplicate_staged(p_task.id) THEN
        RAISE EXCEPTION 'task identity % exists in multiple locations', p_task.id
            USING ERRCODE = 'data_corrupted';
    END IF;

    -- The node link: one probe of the unique task_id index. A second link cannot be stored.
    IF p_task.task_origin = 'GRAPH_NODE' THEN
        IF p_terminalization_kind IN ('COMPLETE_FUSED', 'CANCEL_ADMIN') THEN
            RAISE EXCEPTION 'operation % cannot terminalize workflow task %', p_terminalization_kind, p_task.id
                USING ERRCODE = 'invalid_parameter_value';
        END IF;
        IF v_requires_deferred_phase2 THEN
            -- A deferred kind needs the node row: STRICT raises no_data_found when it is gone.
            SELECT n.id, n.run_id
            INTO STRICT v_workflow_node_row_id, v_workflow_id
            FROM horsies_graph_nodes AS n
            WHERE n.task_id = p_task.id
            FOR UPDATE;
            IF p_result IS NULL THEN
                RAISE EXCEPTION 'deferred workflow terminalization of task % requires a result payload', p_task.id
                    USING ERRCODE = 'not_null_violation';
            END IF;
        ELSE
            -- An orphan kind is defined by a missing node row, so zero rows is a valid answer.
            SELECT n.id, n.run_id
            INTO v_workflow_node_row_id, v_workflow_id
            FROM horsies_graph_nodes AS n
            WHERE n.task_id = p_task.id
            FOR UPDATE;
        END IF;
    END IF;

    IF p_task.task_origin <> 'PLAIN' OR p_terminal_status = 'COMPLETED' THEN
        v_rerun_disposition := 'NEVER_ELIGIBLE';
    ELSIF NOT p_task.retain_rerun_input THEN
        v_rerun_disposition := 'DECLINED_BY_POLICY';
    ELSE
        v_rerun_envelope := horsies_encode_rerun_input(p_task.input, p_task.task_options);
        IF octet_length(v_rerun_envelope) > 65536 THEN
            v_rerun_disposition := 'OVER_BOUND';
        ELSE
            v_rerun_disposition := 'INLINE';
            v_rerun_version := 1;
            v_rerun_digest := sha256(v_rerun_envelope);
            v_rerun_inline := v_rerun_envelope;
        END IF;
    END IF;

    v_attempt_snapshot := horsies_encode_attempt_archive(p_task);

    -- An administrative cancel stores no result. One digest serves the history row and the deferred record.
    IF p_terminalization_kind = 'CANCEL_ADMIN' OR p_result IS NULL THEN
        v_result_payload := NULL;
        v_result_digest := NULL;
    ELSE
        v_result_payload := convert_to(p_result, 'UTF8');
        v_result_digest := sha256(v_result_payload);
    END IF;

    -- The leaf that takes the row exists: else 55H01, which names the class and the missing range.
    PERFORM horsies_require_history_leaf(p_task.retention_class_key, p_terminal_at);
    INSERT INTO horsies_task_history (
        task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
        status, terminalization_kind, terminal_at, retention_class_key,
        sent_at, enqueued_at, claimed_at, started_at, created_at, good_until,
        result_envelope_version, result_payload, result_digest, error_code, final_failed_reason,
        retry_count, max_retries, last_claimed_worker_id, last_worker_hostname, last_worker_pid,
        last_worker_process_name, rerun_of_task_id, rerun_root_task_id, run_id, task_origin,
        history_schema_version, attempt_archive_version, attempt_snapshot, attempt_snapshot_digest,
        rerun_input_disposition, rerun_input_version, rerun_input_digest, rerun_input_inline, trace_id
    ) VALUES (
        p_task.id, p_task.task_name, p_task.queue_name, p_task.priority, p_task.command_fingerprint_version,
        p_task.command_fingerprint,
        p_terminal_status, p_terminalization_kind, p_terminal_at, p_task.retention_class_key,
        p_task.sent_at, p_task.enqueued_at, p_task.claimed_at, p_task.started_at, p_task.created_at,
        p_task.good_until,
        1, v_result_payload, v_result_digest, p_error_code, p_failed_reason,
        p_task.retry_count, p_task.max_retries, p_task.claimed_by_worker_id, p_task.worker_hostname,
        p_task.worker_pid, p_task.worker_process_name, p_task.rerun_of_task_id, p_task.rerun_root_task_id,
        CASE WHEN p_task.task_origin = 'GRAPH_NODE' THEN v_workflow_id ELSE p_task.run_id END, p_task.task_origin,
        1, 2, v_attempt_snapshot, sha256(v_attempt_snapshot),
        v_rerun_disposition, v_rerun_version, v_rerun_digest, v_rerun_inline, p_task.trace_id
    );
    GET DIAGNOSTICS v_history_rows = ROW_COUNT;
    IF v_history_rows <> 1 THEN
        RAISE EXCEPTION 'history insert of task % affected % rows', p_task.id, v_history_rows;
    END IF;

    -- A producer clock more than 5 s fast places the id's birth after its terminal time; the guard then finds
    -- the id through this table, because the birth-pruned leaf probes skip the leaf that holds it.
    IF horsies_uuid7_birth(p_task.id) - interval '5 seconds' > p_terminal_at THEN
        INSERT INTO horsies_task_history_clock_exceptions (task_id, retention_class_key, terminal_at)
        VALUES (p_task.id, p_task.retention_class_key, p_terminal_at)
        ON CONFLICT (task_id) DO NOTHING;
    END IF;

    IF v_requires_deferred_phase2 AND p_task.task_origin = 'GRAPH_NODE' THEN
        INSERT INTO horsies_run_phase2_pending (
            task_id, run_id, graph_node_row_id, terminalization_kind,
            recovery_source, history_class, history_anchor, history_schema_version, result_digest,
            quarantine_task_id, created_at, attempt_count, last_attempt_at, last_failure_class, task_origin
        ) VALUES (
            p_task.id, v_workflow_id, v_workflow_node_row_id, p_terminalization_kind,
            'HISTORY', p_task.retention_class_key, p_terminal_at, 1, v_result_digest,
            NULL, statement_timestamp(), 0, NULL, NULL, p_task.task_origin
        );
    END IF;

    -- The node probe above found the node that links the task: its TASK_MOVED event, with the locator of the
    -- history row (class, terminal time, task id).
    IF v_workflow_node_row_id IS NOT NULL THEN
        INSERT INTO horsies_run_events (
            run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
            terminalization_kind
        ) VALUES (
            v_workflow_id, nextval('horsies_run_event_id'), 'TASK_MOVED', p_terminal_at, v_workflow_node_row_id,
            p_task.id, p_task.retention_class_key, p_terminalization_kind
        );
    END IF;

    IF p_task.idempotency_key_digest IS NOT NULL THEN
        -- Explicit discard: a keyed live row owns the LIVE reservation that its enqueue transaction wrote, and only
        -- this move ends it, so the update always applies; the boolean adds no information here.
        PERFORM horsies_key_reservation_terminalize(p_task.idempotency_key_digest, p_task.id, p_terminal_at);
    END IF;

    DELETE FROM horsies_task_attempts AS a WHERE a.task_id = p_task.id;
    -- The row comparison makes a caller that passed a row it did not lock fail closed.
    DELETE FROM horsies_tasks AS t WHERE t.id = p_task.id AND t IS NOT DISTINCT FROM p_task;
    GET DIAGNOSTICS v_deleted_rows = ROW_COUNT;
    IF v_deleted_rows <> 1 THEN
        RAISE EXCEPTION 'live task % is gone or differs from the row the caller locked', p_task.id;
    END IF;
    PERFORM horsies_owe_notice('task_done', p_task.id::text);
    PERFORM horsies_owe_notice('horsies_task_status', p_task.id::text);
END
$$;

-- horsies_move_tasks_to_history: newest text core/migrations/1035_run_tables.sql:6591
CREATE OR REPLACE FUNCTION horsies_move_tasks_to_history(p_task_ids uuid[], p_terminal_status text, p_terminalization_kind text, p_terminal_at timestamp with time zone, p_result text, p_error_code text, p_failed_reason text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_requires_deferred_phase2 boolean;
    v_result_payload bytea;
    v_result_digest bytea;
    v_moved bigint;
    v_deleted bigint;
BEGIN
    CASE p_terminalization_kind
        WHEN 'EXPIRE_PENDING' THEN
            IF p_terminal_status <> 'EXPIRED' THEN
                RAISE EXCEPTION 'pending-expiry projection disagrees';
            END IF;
            v_requires_deferred_phase2 := TRUE;
        WHEN 'PAUSE_ABANDON_SWEEP' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'paused-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'pause-abandon-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'RUN_CANCEL_SWEEP' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'cancelled-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'RUN_CANCEL_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'CANCEL_ORPHAN_SWEEP' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'orphan-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        ELSE
            RAISE EXCEPTION 'terminalization kind % has no batch move', p_terminalization_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    IF p_task_ids IS NULL THEN
        RAISE EXCEPTION 'the batch move needs an id array; got NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_task_ids) = 0 THEN
        RETURN;
    END IF;
    IF (SELECT count(DISTINCT u.id) FROM unnest(p_task_ids) AS u(id)) <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'the batch move lists a task id more than once'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_terminal_at IS NULL THEN
        RAISE EXCEPTION 'terminal timestamp is required for a batch move';
    END IF;

    -- The shared leaf lock of each class in the batch, in key order, before the first read of history (as the single
    -- move).
    PERFORM pg_advisory_xact_lock_shared(k.key)
    FROM (
        SELECT DISTINCT horsies_task_history_leaf_lock_key(t.retention_class_key, p_terminal_at) AS key
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids)
    ) AS k
    ORDER BY k.key;

    IF v_requires_deferred_phase2 THEN
        IF p_result IS NULL AND EXISTS (
            SELECT 1 FROM horsies_tasks AS t WHERE t.id = ANY(p_task_ids) AND t.task_origin = 'GRAPH_NODE'
        ) THEN
            RAISE EXCEPTION 'deferred workflow terminalization requires a result payload'
                USING ERRCODE = 'not_null_violation';
        END IF;
        IF EXISTS (
            SELECT 1
            FROM horsies_tasks AS t
            WHERE t.id = ANY(p_task_ids)
              AND t.task_origin = 'GRAPH_NODE'
              AND NOT EXISTS (SELECT 1 FROM horsies_graph_nodes AS n WHERE n.task_id = t.id)
        ) THEN
            RAISE EXCEPTION 'workflow-backing task lacks exactly one node row'
                USING ERRCODE = 'foreign_key_violation';
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM unnest(p_task_ids) AS u(id) WHERE horsies_task_history_duplicate_staged(u.id)) THEN
        RAISE EXCEPTION 'task identity exists in multiple locations'
            USING ERRCODE = 'data_corrupted';
    END IF;

    -- One payload for the whole batch: hash it once for the history rows and the deferred records.
    IF p_result IS NULL THEN
        v_result_payload := NULL;
        v_result_digest := NULL;
    ELSE
        v_result_payload := convert_to(p_result, 'UTF8');
        v_result_digest := sha256(v_result_payload);
    END IF;

    -- The leaf of each class in the batch exists: else 55H01, which names a class that has none and its range.
    PERFORM horsies_require_history_leaf(c.class_key, p_terminal_at)
    FROM (
        SELECT DISTINCT t.retention_class_key::text AS class_key
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids)
    ) AS c
    ORDER BY c.class_key;

    WITH attempt_data AS MATERIALIZED (
        SELECT t.id, horsies_encode_attempt_archive(t) AS snapshot
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids)
    )
    INSERT INTO horsies_task_history (
        task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
        status, terminalization_kind, terminal_at, retention_class_key,
        sent_at, enqueued_at, claimed_at, started_at, created_at, good_until,
        result_envelope_version, result_payload, result_digest, error_code, final_failed_reason,
        retry_count, max_retries, last_claimed_worker_id, last_worker_hostname, last_worker_pid,
        last_worker_process_name, rerun_of_task_id, rerun_root_task_id, run_id, task_origin,
        history_schema_version, attempt_archive_version, attempt_snapshot, attempt_snapshot_digest,
        rerun_input_disposition, rerun_input_version, rerun_input_digest, rerun_input_inline, trace_id
    )
    SELECT
        t.id, t.task_name, t.queue_name, t.priority, t.command_fingerprint_version, t.command_fingerprint,
        p_terminal_status, p_terminalization_kind, p_terminal_at, t.retention_class_key,
        t.sent_at, t.enqueued_at, t.claimed_at, t.started_at, t.created_at, t.good_until,
        1, v_result_payload, v_result_digest, p_error_code, p_failed_reason,
        t.retry_count, t.max_retries, t.claimed_by_worker_id, t.worker_hostname, t.worker_pid,
        t.worker_process_name, t.rerun_of_task_id, t.rerun_root_task_id,
        CASE WHEN t.task_origin = 'GRAPH_NODE' THEN n.run_id ELSE t.run_id END, t.task_origin,
        1, 2, attempt_data.snapshot, sha256(attempt_data.snapshot),
        d.disposition,
        CASE WHEN d.disposition = 'INLINE' THEN 1::smallint END,
        CASE WHEN d.disposition = 'INLINE' THEN sha256(e.envelope) END,
        CASE WHEN d.disposition = 'INLINE' THEN e.envelope END,
        t.trace_id
    FROM horsies_tasks AS t
    JOIN attempt_data ON attempt_data.id = t.id
    LEFT JOIN horsies_graph_nodes AS n ON n.task_id = t.id
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN t.task_origin <> 'PLAIN' OR p_terminal_status = 'COMPLETED' THEN NULL::bytea
            WHEN NOT t.retain_rerun_input THEN NULL::bytea
            ELSE horsies_encode_rerun_input(t.input, t.task_options)
        END AS envelope
    ) AS e
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN t.task_origin <> 'PLAIN' OR p_terminal_status = 'COMPLETED' THEN 'NEVER_ELIGIBLE'
            WHEN NOT t.retain_rerun_input THEN 'DECLINED_BY_POLICY'
            WHEN octet_length(e.envelope) > 65536 THEN 'OVER_BOUND'
            ELSE 'INLINE'
        END AS disposition
    ) AS d
    WHERE t.id = ANY(p_task_ids);
    GET DIAGNOSTICS v_moved = ROW_COUNT;
    IF v_moved <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'batch history insert moved % of % rows: a listed id is not a live row',
            v_moved, cardinality(p_task_ids);
    END IF;

    INSERT INTO horsies_task_history_clock_exceptions (task_id, retention_class_key, terminal_at)
    SELECT t.id, t.retention_class_key, p_terminal_at
    FROM horsies_tasks AS t
    WHERE t.id = ANY(p_task_ids)
      AND horsies_uuid7_birth(t.id) - interval '5 seconds' > p_terminal_at
    ON CONFLICT (task_id) DO NOTHING;

    IF v_requires_deferred_phase2 THEN
        INSERT INTO horsies_run_phase2_pending (
            task_id, run_id, graph_node_row_id, terminalization_kind,
            recovery_source, history_class, history_anchor, history_schema_version, result_digest,
            quarantine_task_id, created_at, attempt_count, last_attempt_at, last_failure_class, task_origin
        )
        SELECT
            t.id, n.run_id, n.id, p_terminalization_kind,
            'HISTORY', t.retention_class_key, p_terminal_at, 1, v_result_digest,
            NULL, statement_timestamp(), 0, NULL, NULL, t.task_origin
        FROM horsies_tasks AS t
        JOIN horsies_graph_nodes AS n ON n.task_id = t.id
        WHERE t.id = ANY(p_task_ids) AND t.task_origin = 'GRAPH_NODE';
    END IF;

    -- The TASK_MOVED event of each moved task that a node links, with the locator of its history row.
    INSERT INTO horsies_run_events (
        run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT n.run_id, nextval('horsies_run_event_id'), 'TASK_MOVED', p_terminal_at, n.id, t.id,
           t.retention_class_key, p_terminalization_kind
    FROM horsies_tasks AS t
    JOIN horsies_graph_nodes AS n ON n.task_id = t.id
    WHERE t.id = ANY(p_task_ids) AND t.task_origin = 'GRAPH_NODE'
    ORDER BY t.id;

    -- Explicit discard: every keyed row owns a LIVE reservation that only its move ends (see the single move).
    PERFORM horsies_key_reservation_terminalize_batch(
        keyed.digests, keyed.ids, p_terminal_at
    )
    FROM (
        SELECT COALESCE(array_agg(t.idempotency_key_digest ORDER BY t.id), '{}') AS digests,
               COALESCE(array_agg(t.id ORDER BY t.id), '{}') AS ids
        FROM horsies_tasks AS t
        WHERE t.id = ANY(p_task_ids) AND t.idempotency_key_digest IS NOT NULL
    ) AS keyed;

    DELETE FROM horsies_task_attempts AS a WHERE a.task_id = ANY(p_task_ids);
    DELETE FROM horsies_tasks AS t WHERE t.id = ANY(p_task_ids);
    GET DIAGNOSTICS v_deleted = ROW_COUNT;
    IF v_deleted <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'batch live delete removed % of % rows', v_deleted, cardinality(p_task_ids);
    END IF;

    PERFORM horsies_owe_notice('task_done', u.id::text)
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
    PERFORM horsies_owe_notice('horsies_task_status', u.id::text)
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
END
$$;

-- horsies_finish_graph_node_task_success: newest text core/migrations/1036_run_function_names.sql:651
CREATE OR REPLACE FUNCTION horsies_finish_graph_node_task_success(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_result text,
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
    v_terminal_at timestamptz;
BEGIN
    IF num_nulls(p_task_id, p_worker_id, p_claimed_at) <> 0 THEN
        RAISE EXCEPTION 'horsies_finish_graph_node_task_success: the task, worker and claim generation are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_result IS NULL THEN
        RAISE EXCEPTION 'horsies_finish_graph_node_task_success: a workflow task success needs a result payload'
            USING ERRCODE = 'not_null_violation';
    END IF;
    PERFORM horsies_require_attempt_placement('horsies_finish_graph_node_task_success', p_placement_kind, p_slot_wait_us);
    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    -- The whole locked row (task): the move takes it as read here.
    SELECT t.id, t.status, t.retry_count, t.started_at, t.claimed_by_worker_id, t.claimed_at,
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.task_origin, t.queue_name, t.task_name,
           t.enqueued_at, t.attempt_claims, t.first_claimed_at, t.finalizing_at,
           clock_timestamp() AS db_now, t AS task
    INTO v_ctx
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE;
    IF NOT FOUND OR (
        v_ctx.status = 'RUNNING'
        AND v_ctx.claimed_by_worker_id = p_worker_id
        AND v_ctx.claimed_at = p_claimed_at
    ) IS NOT TRUE THEN
        RETURN QUERY
        SELECT m.task_id, m.ordinality, m.outcome, m.terminal_at, m.terminalization_kind, m.observed_status,
               m.observed_worker_id::text, m.observed_claimed_at, m.guard_kind, m.observed_guard,
               NULL::text, NULL::text, NULL::boolean, NULL::text
        FROM horsies_terminalization_miss(
            p_task_id, 'COMPLETE_LOCKED', 'OWNER_AND_GENERATION', p_worker_id, p_claimed_at
        ) AS m;
        RETURN;
    END IF;
    IF v_ctx.task_origin <> 'GRAPH_NODE' THEN
        RAISE EXCEPTION
            'horsies_finish_graph_node_task_success: the task is not a workflow task; its success is the fused completion'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    INSERT INTO horsies_task_attempts (
        task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message, failed_reason,
        worker_id, worker_hostname, worker_pid, worker_process_name,
        phase_record_version, enqueued_at, claimed_at, attempt_claims, first_claimed_at, placed_at, finalizing_at,
        recorded_by, last_seen_at
    )
    VALUES (
        v_ctx.id, v_ctx.retry_count + 1, 'COMPLETED', FALSE, COALESCE(v_ctx.started_at, v_ctx.db_now),
        v_ctx.db_now, NULL, NULL, NULL,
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

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_ctx.task, 'COMPLETED', 'COMPLETE_LOCKED', v_terminal_at, p_result, NULL, NULL
    );
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'COMPLETE_LOCKED'::text,
        'RUNNING'::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
        v_ctx.queue_name::text, v_ctx.task_name::text, horsies_node_has_dependents(p_task_id),
        horsies_node_downstream_child_graph(p_task_id);
END
$$;

-- horsies_finish_stale_attempt: newest text core/migrations/1036_run_function_names.sql:770
CREATE OR REPLACE FUNCTION horsies_finish_stale_attempt(
    p_task_id uuid,
    p_evidence text,
    p_stale_after_ms integer,
    p_finalizing_stale_after_ms integer,
    p_owner_worker_id text,
    p_owner_claimed_at timestamp with time zone,
    p_retry_kind text,
    p_expected_retry_count integer,
    p_retry_delay_s double precision,
    p_result text,
    p_error_code text,
    p_failed_reason text,
    p_attempt_message text,
    p_attempt_reason text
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
    task_origin text,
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
    v_last_heartbeat timestamptz;
BEGIN
    IF num_nulls(p_task_id, p_retry_kind, p_error_code) <> 0 THEN
        RAISE EXCEPTION 'horsies_finish_stale_attempt: the task, retry kind and error code are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_evidence
        WHEN 'BEAT_AGE' THEN
            IF p_stale_after_ms IS NULL OR p_stale_after_ms < 0
               OR p_finalizing_stale_after_ms IS NULL OR p_finalizing_stale_after_ms < 0
               OR num_nulls(p_owner_worker_id, p_owner_claimed_at) <> 2 THEN
                RAISE EXCEPTION
                    'horsies_finish_stale_attempt: BEAT_AGE takes two thresholds of 0 ms or more and no owner'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'OWNER_GONE' THEN
            IF num_nulls(p_stale_after_ms, p_finalizing_stale_after_ms) <> 2
               OR num_nulls(p_owner_worker_id, p_owner_claimed_at) <> 0 THEN
                RAISE EXCEPTION
                    'horsies_finish_stale_attempt: OWNER_GONE takes an owner and its claim generation and no threshold'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_finish_stale_attempt: unknown evidence'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    CASE p_retry_kind
        WHEN 'NONE' THEN
            IF num_nulls(p_expected_retry_count, p_retry_delay_s) <> 2 THEN
                RAISE EXCEPTION 'horsies_finish_stale_attempt: no retry takes no retry count and no delay'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_retry := FALSE;
        WHEN 'RETRY' THEN
            IF num_nulls(p_expected_retry_count, p_retry_delay_s) <> 0
               OR NOT (p_retry_delay_s >= 0 AND p_retry_delay_s < 'Infinity'::double precision) THEN
                RAISE EXCEPTION
                    'horsies_finish_stale_attempt: a retry needs the retry count and a finite delay of 0 s or more'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_retry := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_finish_stale_attempt: unknown retry kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    IF p_result IS NULL THEN
        RAISE EXCEPTION 'horsies_finish_stale_attempt: a stale attempt needs a result payload'
            USING ERRCODE = 'not_null_violation';
    END IF;

    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    -- One capture: the locked row, the newest runner beat read beside it, and the instant both thresholds are judged
    -- at. Nothing is read again after a refusal, so the evidence cannot show a beat that the judgement did not see.
    -- The whole locked row (task) is the row that the move takes.
    SELECT t.id, t.status, t.retry_count, t.started_at, t.finalizing_at, t.claimed_by_worker_id, t.claimed_at,
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.good_until, t.task_origin,
           t.queue_name, t.task_name, t.enqueued_at, t.attempt_claims, t.first_claimed_at,
           (
               SELECT h.sent_at
               FROM horsies_heartbeats h
               WHERE h.task_id = t.id
                 AND h.role = 'runner'
                 AND h.sent_at >= t.started_at
               ORDER BY h.sent_at DESC
               LIMIT 1
           ) AS newest_runner_beat,
           NOW() AS evaluated_at,
           clock_timestamp() AS db_now,
           t AS task
    INTO v_ctx
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE OF t;

    -- OWNER_GONE fences on the owner and the claim generation that the scan read; BEAT_AGE on no claim. A NOT FOUND
    -- capture leaves every field NULL, so the first test decides it.
    IF NOT FOUND OR v_ctx.status <> 'RUNNING' OR (
        p_evidence = 'OWNER_GONE' AND NOT (
            v_ctx.claimed_by_worker_id IS NOT DISTINCT FROM p_owner_worker_id::varchar
            AND v_ctx.claimed_at IS NOT DISTINCT FROM p_owner_claimed_at
            AND v_ctx.started_at IS NOT NULL
        )
    ) THEN
        RETURN QUERY
        SELECT m.task_id, m.ordinality, m.outcome, m.terminal_at, m.terminalization_kind, m.observed_status,
               m.observed_worker_id::text, m.observed_claimed_at, m.guard_kind, m.observed_guard,
               NULL::text, NULL::integer, NULL::timestamptz, NULL::timestamptz,
               NULL::text, NULL::text, NULL::text, NULL::boolean, NULL::text
        FROM horsies_terminalization_miss(
            p_task_id, 'FAIL_STALE',
            CASE p_evidence WHEN 'OWNER_GONE' THEN 'OWNER_AND_GENERATION' ELSE 'NONE' END,
            p_owner_worker_id, p_owner_claimed_at
        ) AS m;
        RETURN;
    END IF;

    -- The beat that BEAT_AGE judges: the newest runner beat when it is inside the recency bound of
    -- horsies_stale_running_scan, else NULL. Every other beat of the attempt is older than the newest one, so no beat
    -- inside the bound is left out.
    v_last_heartbeat := CASE
        WHEN p_evidence = 'BEAT_AGE'
             AND v_ctx.newest_runner_beat >= v_ctx.evaluated_at - make_interval(
                 secs => GREATEST(p_stale_after_ms, p_finalizing_stale_after_ms) / 1000.0
             )
        THEN v_ctx.newest_runner_beat
    END;

    IF p_evidence = 'BEAT_AGE' AND NOT (
        v_ctx.started_at IS NOT NULL
        AND (
            v_ctx.finalizing_at IS NULL
            OR v_ctx.finalizing_at < v_ctx.evaluated_at - make_interval(secs => p_finalizing_stale_after_ms / 1000.0)
        )
        AND COALESCE(v_last_heartbeat, v_ctx.started_at)
            < v_ctx.evaluated_at - make_interval(secs => p_stale_after_ms / 1000.0)
    ) THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_ctx.status::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, 'STALENESS'::text,
            jsonb_build_object(
                'last_heartbeat_at', v_last_heartbeat,
                'started_at', v_ctx.started_at,
                'finalizing_at', v_ctx.finalizing_at,
                'stale_after_ms', p_stale_after_ms,
                'finalizing_stale_after_ms', p_finalizing_stale_after_ms,
                'evaluated_at', v_ctx.evaluated_at
            ),
            NULL::text, NULL::integer, NULL::timestamptz, NULL::timestamptz,
            NULL::text, NULL::text, NULL::text, NULL::boolean, NULL::text;
        RETURN;
    END IF;

    IF v_retry AND v_ctx.retry_count <> p_expected_retry_count THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_ctx.status::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, 'RETRY_COUNT'::text,
            jsonb_build_object(
                'expected_retry_count', p_expected_retry_count,
                'retry_count', v_ctx.retry_count
            ),
            NULL::text, NULL::integer, NULL::timestamptz, NULL::timestamptz,
            NULL::text, NULL::text, NULL::text, NULL::boolean, NULL::text;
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
        v_ctx.id, v_ctx.retry_count + 1, 'FAILED', v_will_retry, v_ctx.started_at, v_ctx.db_now,
        p_error_code, p_attempt_message, p_attempt_reason,
        v_ctx.claimed_by_worker_id, v_ctx.worker_hostname, v_ctx.worker_pid, v_ctx.worker_process_name,
        -- Phase record version 1, from the locked row. Recovery observed no placement; last_seen_at is the
        -- newest of the start, the finalizing marker and the newest runner beat of this attempt.
        1, v_ctx.enqueued_at, v_ctx.claimed_at, v_ctx.attempt_claims, v_ctx.first_claimed_at, NULL,
        v_ctx.finalizing_at, 'RECOVERY', GREATEST(v_ctx.started_at, v_ctx.finalizing_at, v_ctx.newest_runner_beat)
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
            'RUNNING'::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
            NULL::text, v_ctx.retry_count + 1, v_next_retry_at, NULL::timestamptz,
            NULL::text, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
        RETURN;
    END IF;

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_ctx.task, 'FAILED', 'FAIL_STALE', v_terminal_at, p_result, p_error_code, p_failed_reason
    );
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'FAIL_STALE'::text,
        'RUNNING'::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
        v_retry_disposition, NULL::integer, v_next_retry_at, v_good_until,
        v_ctx.task_origin, v_ctx.queue_name::text, v_ctx.task_name::text,
        CASE WHEN v_ctx.task_origin = 'GRAPH_NODE' THEN horsies_node_has_dependents(p_task_id) END,
        CASE WHEN v_ctx.task_origin = 'GRAPH_NODE' THEN horsies_node_downstream_child_graph(p_task_id) END;
END
$$;

-- horsies_claim_states: newest text core/migrations/1036_run_function_names.sql:1339
CREATE OR REPLACE FUNCTION horsies_claim_states(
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
        RAISE EXCEPTION 'horsies_claim_states: the worker id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_task_ids IS NULL OR p_claimed_ats IS NULL THEN
        RAISE EXCEPTION 'horsies_claim_states: the task ids and the claim generations are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_count := COALESCE(cardinality(p_task_ids), 0);
    IF v_count <> COALESCE(cardinality(p_claimed_ats), 0) THEN
        RAISE EXCEPTION 'horsies_claim_states: % task ids and % claim generations', v_count,
            COALESCE(cardinality(p_claimed_ats), 0)
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_count > 1000 THEN
        RAISE EXCEPTION 'horsies_claim_states: % pairs; at most 1000 in one call', v_count
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF array_position(p_task_ids, NULL) IS NOT NULL OR array_position(p_claimed_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_claim_states: a task id or a claim generation is NULL'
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
            'PAUSE_ABANDON_CLAIM', 'RUN_CANCEL_CLAIM'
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

-- horsies_enqueue_task: newest text core/migrations/1036_run_function_names.sql:1617
CREATE OR REPLACE FUNCTION horsies_enqueue_task(
    p_task_id uuid,
    p_task_name text,
    p_queue_name text,
    p_priority integer,
    p_input text,
    p_task_options text,
    p_execution text,
    p_retention_class_key text,
    p_retain_rerun_input boolean,
    p_max_retries integer,
    p_good_until timestamp with time zone,
    p_sent_at timestamp with time zone,
    p_start_kind text,
    p_start_at timestamp with time zone,
    p_start_delay_s integer,
    p_fingerprint_version smallint,
    p_fingerprint bytea,
    p_lineage_kind text,
    p_rerun_of_task_id uuid,
    p_rerun_root_task_id uuid,
    p_key_kind text,
    p_key_digest bytea,
    p_key_scope_version smallint,
    p_key_window interval,
    p_send_kind text,
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea,
    p_release_line integer
) RETURNS TABLE(outcome text, task_id uuid)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_enqueued_at timestamptz;
    v_keyed boolean;
    v_claim horsies_key_reservation_outcome;
    v_provenance record;
    v_outcome text;
    v_bound_digest bytea;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_enqueue_task');
    IF num_nulls(
        p_task_id, p_task_name, p_queue_name, p_priority, p_input, p_execution, p_retention_class_key,
        p_retain_rerun_input, p_max_retries, p_sent_at, p_start_kind, p_fingerprint_version, p_fingerprint,
        p_lineage_kind, p_key_kind, p_send_kind, p_trace_kind
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_enqueue_task: a required argument is NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(p_fingerprint) <> 32 OR p_fingerprint_version <= 0 THEN
        RAISE EXCEPTION 'horsies_enqueue_task: the fingerprint must be 32 bytes with a positive version'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_start_kind
        WHEN 'NOW' THEN
            IF num_nulls(p_start_at, p_start_delay_s) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start NOW takes no time and no delay'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := statement_timestamp();
        WHEN 'AT' THEN
            IF p_start_at IS NULL OR p_start_delay_s IS NOT NULL THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start AT takes a time and no delay'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := p_start_at;
        WHEN 'AFTER_DELAY' THEN
            IF p_start_delay_s IS NULL OR p_start_at IS NOT NULL OR p_start_delay_s < 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start AFTER_DELAY takes a delay of 0 s or more and no time'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := statement_timestamp() + make_interval(secs => p_start_delay_s);
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown start kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    CASE p_lineage_kind
        WHEN 'ORIGINAL' THEN
            IF num_nulls(p_rerun_of_task_id, p_rerun_root_task_id) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a first run has no lineage'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'RERUN' THEN
            IF num_nulls(p_rerun_of_task_id, p_rerun_root_task_id) <> 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a rerun names its source and its root'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown lineage kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    CASE p_key_kind
        WHEN 'UNKEYED' THEN
            IF num_nulls(p_key_digest, p_key_scope_version, p_key_window) <> 3 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: an unkeyed send has no key values'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_keyed := FALSE;
        WHEN 'KEYED' THEN
            IF num_nulls(p_key_digest, p_key_scope_version, p_key_window) <> 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a keyed send names its digest, scope version and window'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_keyed := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown key kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    IF p_send_kind NOT IN ('FIRST', 'REPEAT') THEN
        RAISE EXCEPTION 'horsies_enqueue_task: unknown send kind'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_trace_kind
        WHEN 'NO_CARRIER' THEN
            IF num_nulls(p_trace_carrier, p_trace_id) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a send with no carrier has no trace values'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'CARRIER' THEN
            IF num_nulls(p_trace_carrier, p_trace_id) <> 0 OR octet_length(p_trace_id) <> 16 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a send with a carrier names its text and its 16-byte trace id'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown trace kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    -- 1. The key reservation. The claim refuses a digest that is not 32 bytes and a window outside 0..30 days.
    IF v_keyed THEN
        SELECT * INTO STRICT v_claim
        FROM horsies_key_reservation_claim(
            p_key_digest, p_key_scope_version, p_key_window,
            p_fingerprint_version, p_fingerprint, p_task_id
        );
        CASE v_claim.outcome
            WHEN 'REPLAY' THEN
                RETURN QUERY SELECT 'KEY_REPLAY'::text, v_claim.task_id;
                RETURN;
            WHEN 'CONFLICT' THEN
                RETURN QUERY SELECT 'KEY_CONFLICT'::text, v_claim.task_id;
                RETURN;
            WHEN 'APPLIED' THEN
                NULL;
        END CASE;
    END IF;

    -- 2. A repeat probes history under the task advisory lock.
    IF p_send_kind = 'REPEAT' THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF FOUND THEN
            PERFORM horsies_commit_waits_for_replication();
            v_outcome := CASE
                WHEN v_provenance.command_fingerprint_version = p_fingerprint_version
                     AND v_provenance.command_fingerprint = p_fingerprint
                     AND v_provenance.sent_at = p_sent_at THEN 'SAME_COMMAND'
                ELSE 'PAYLOAD_MISMATCH'
            END;
            IF v_keyed THEN
                DELETE FROM horsies_key_reservations r
                WHERE r.idempotency_key_digest = p_key_digest
                  AND r.task_id = p_task_id
                  AND r.disposition = 'LIVE';
            END IF;
            RETURN QUERY SELECT v_outcome, p_task_id;
            RETURN;
        END IF;
    END IF;

    -- 3. The insert, or the classified conflict.
    SELECT i.outcome INTO STRICT v_outcome
    FROM horsies_insert_task_rows(
        ARRAY[p_task_id], ARRAY[p_task_name], ARRAY[p_queue_name], ARRAY[p_priority], ARRAY[p_input],
        ARRAY[p_task_options], ARRAY[p_execution], ARRAY[p_retention_class_key], ARRAY[p_retain_rerun_input],
        ARRAY[p_max_retries], ARRAY[p_good_until], ARRAY[p_sent_at], ARRAY[v_enqueued_at], ARRAY['PLAIN'],
        ARRAY[p_fingerprint_version], ARRAY[p_fingerprint],
        ARRAY[CASE WHEN v_keyed THEN p_key_digest END], ARRAY[p_rerun_of_task_id], ARRAY[p_rerun_root_task_id],
        ARRAY[p_trace_carrier], ARRAY[p_trace_id], statement_timestamp(),
        CASE WHEN v_keyed THEN 'FOR_UPDATE' ELSE 'NONE' END
    ) AS i;

    -- 4. A keyed send on a live row of the same command binds its key; the row is locked by the read in step 3.
    IF v_keyed AND v_outcome = 'SAME_COMMAND' THEN
        SELECT t.idempotency_key_digest INTO STRICT v_bound_digest
        FROM horsies_tasks t
        WHERE t.id = p_task_id;
        IF v_bound_digest IS NULL THEN
            UPDATE horsies_tasks t
            SET idempotency_key_digest = p_key_digest
            WHERE t.id = p_task_id;
        ELSIF v_bound_digest <> p_key_digest THEN
            v_outcome := 'PAYLOAD_MISMATCH';
        END IF;
    END IF;

    -- 5. A keyed send that wrote no row and bound no key leaves no reservation.
    IF v_keyed AND v_outcome NOT IN ('INSERTED', 'SAME_COMMAND') THEN
        DELETE FROM horsies_key_reservations r
        WHERE r.idempotency_key_digest = p_key_digest
          AND r.task_id = p_task_id
          AND r.disposition = 'LIVE';
    END IF;

    RETURN QUERY SELECT v_outcome, p_task_id;
END
$$;

-- horsies_finish_failed_attempt: newest text core/migrations/1036_run_function_names.sql:1828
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
    task_origin text,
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
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.good_until, t.task_origin,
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
            NULL::text, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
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
               NULL::text, NULL::text, NULL::text, NULL::boolean, NULL::text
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
            NULL::text, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
        RETURN;
    END IF;

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_ctx.task, 'FAILED', 'FAIL_RUNNING', v_terminal_at, p_result, p_error_code, p_failed_reason
    );
    IF v_ctx.task_origin = 'PLAIN' AND p_wake THEN
        PERFORM horsies_owe_notice('task_queue_' || v_ctx.queue_name, 'capacity');
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'FAIL_RUNNING'::text,
        v_ctx.status::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
        v_retry_disposition, NULL::integer, v_next_retry_at, v_good_until,
        v_ctx.task_origin, v_ctx.queue_name::text, v_ctx.task_name::text,
        CASE WHEN v_ctx.task_origin = 'GRAPH_NODE' THEN horsies_node_has_dependents(p_task_id) END,
        CASE WHEN v_ctx.task_origin = 'GRAPH_NODE' THEN horsies_node_downstream_child_graph(p_task_id) END;
END
$$;

-- horsies_abandon_nodes_of_paused_runs: newest text core/migrations/1036_run_function_names.sql:2090
CREATE OR REPLACE FUNCTION horsies_abandon_nodes_of_paused_runs(p_workflow_ids uuid[]) RETURNS SETOF horsies_terminalization_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_ids uuid[];
    v_terminal_at timestamptz;
BEGIN

    -- Discovery under the batch locking rule: SKIP LOCKED never waits on
    -- a row lock, so this batch cannot join any deadlock cycle; rows held
    -- by advisory-first singles are skipped and caught next sweep.
    SELECT array_agg(s.id) INTO v_ids
    FROM (
        SELECT t2.id FROM horsies_tasks t2
        WHERE t2.status = 'CLAIMED'
          AND EXISTS (
              SELECT 1
              FROM horsies_graph_nodes wt
              JOIN horsies_runs w ON w.id = wt.run_id
              WHERE wt.task_id = t2.id
                AND wt.run_id = ANY(p_workflow_ids)
                AND w.status = 'PAUSED'
                AND wt.status IN ('ENQUEUED', 'RUNNING')
          )
        FOR UPDATE OF t2 SKIP LOCKED
    ) s;
    IF v_ids IS NULL THEN
        RETURN;
    END IF;

    v_terminal_at := NOW();
    -- Outcome rows stream from the locked live rows before the move
    -- stage deletes them: reading them back through the partitioned
    -- parent by task id would be the rejected fan-out mechanism.
    -- RETURN QUERY materializes immediately; it does not end the
    -- function.
    RETURN QUERY SELECT
        t.id, NULL::bigint, 'APPLIED'::text,
        v_terminal_at, 'PAUSE_ABANDON_SWEEP'::text,
        t.status::text, t.claimed_by_worker_id::varchar, t.claimed_at,
        NULL::text, NULL::jsonb
    FROM horsies_tasks t
    WHERE t.id = ANY(v_ids);

    -- The batch move stage (0006_history_functions.sql) at the same
    -- terminal time.
    PERFORM horsies_move_tasks_to_history(
        v_ids, 'CANCELLED', 'PAUSE_ABANDON_SWEEP', v_terminal_at,
        NULL, 'TASK_CANCELLED', 'Workflow paused before task start'
    );
END
$$;

-- horsies_cancel_nodes_of_cancelled_run: newest text core/migrations/1036_run_function_names.sql:2144
CREATE OR REPLACE FUNCTION horsies_cancel_nodes_of_cancelled_run(p_workflow_ids uuid[]) RETURNS SETOF horsies_terminalization_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_ids uuid[];
    v_terminal_at timestamptz;
BEGIN

    -- Discovery under the batch locking rule: SKIP LOCKED never waits on
    -- a row lock, so this batch cannot join any deadlock cycle; rows held
    -- by advisory-first singles are skipped and caught next sweep.
    SELECT array_agg(s.id) INTO v_ids
    FROM (
        SELECT t2.id FROM horsies_tasks t2
        WHERE t2.status IN ('PENDING', 'CLAIMED', 'RUNNING')
          AND EXISTS (
              SELECT 1
              FROM horsies_graph_nodes wt
              JOIN horsies_runs w ON w.id = wt.run_id
              WHERE wt.task_id = t2.id
                AND wt.run_id = ANY(p_workflow_ids)
                -- EXPIRED propagates exactly as CANCELLED: one batch
                -- serves both, and the backing row carries the
                -- workflow-cancel kind either way.
                AND w.status IN ('CANCELLED', 'EXPIRED')
                AND wt.status = 'ENQUEUED'
          )
        FOR UPDATE OF t2 SKIP LOCKED
    ) s;
    IF v_ids IS NULL THEN
        RETURN;
    END IF;

    v_terminal_at := NOW();
    -- Outcome rows stream from the locked live rows before the move
    -- stage deletes them: reading them back through the partitioned
    -- parent by task id would be the rejected fan-out mechanism.
    -- RETURN QUERY materializes immediately; it does not end the
    -- function.
    RETURN QUERY SELECT
        t.id, NULL::bigint, 'APPLIED'::text,
        v_terminal_at, 'RUN_CANCEL_SWEEP'::text,
        t.status::text, t.claimed_by_worker_id::varchar, t.claimed_at,
        NULL::text, NULL::jsonb
    FROM horsies_tasks t
    WHERE t.id = ANY(v_ids);

    -- The batch move stage (0006_history_functions.sql) at the same
    -- terminal time.
    PERFORM horsies_move_tasks_to_history(
        v_ids, 'CANCELLED', 'RUN_CANCEL_SWEEP', v_terminal_at,
        NULL, NULL, NULL
    );
END
$$;

-- horsies_run_node_tasks_insert: newest text core/migrations/1036_run_function_names.sql:2316
CREATE OR REPLACE FUNCTION horsies_run_node_tasks_insert(
    p_workflow_id uuid, p_task_indexes integer[], p_row_time timestamp with time zone
) RETURNS integer
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_minted bigint;
    v_refused bigint;
BEGIN
    IF p_task_indexes IS NULL OR cardinality(p_task_indexes) = 0 THEN
        RETURN 0;
    END IF;
    -- One statement: build, insert through the helper, link. The ORDER BY of the materialized build runs before its
    -- volatile target list, so the ids are minted in index order (horsies_uuidv7 strictly increases within one
    -- transaction). The aggregates of built_rows read the build in one scan, so their arrays are aligned element by
    -- element.
    -- The link has no foreign key to the task row, so its order against the insert does not matter.
    WITH built AS MATERIALIZED (
        SELECT n.id AS node_row_id,
               horsies_uuidv7() AS task_id,
               n.node_index, n.task_name, n.queue_name, n.priority,
               horsies_run_task_input(n) AS input,
               n.task_options, n.execution, n.retention_class_key, n.max_retries,
               (nullif(n.task_options, '')::jsonb ->> 'good_until')::timestamptz AS good_until
        FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id
          AND n.node_index = ANY(p_task_indexes)
          AND n.status = 'ENQUEUED'
          AND n.node_kind = 'TASK'
          AND n.task_id IS NULL
        ORDER BY n.node_index
    ),
    workflow_row AS MATERIALIZED (
        SELECT w.sent_at, w.trace_carrier, w.trace_id
        FROM horsies_runs w
        WHERE w.id = p_workflow_id
    ),
    built_rows AS (
        SELECT array_agg(b.task_id) AS task_ids,
               array_agg(b.task_name::text) AS task_names,
               array_agg(b.queue_name::text) AS queue_names,
               array_agg(b.priority) AS priorities,
               array_agg(b.input) AS inputs,
               array_agg(b.task_options) AS task_options,
               array_agg(b.execution) AS executions,
               array_agg(b.retention_class_key::text) AS retention_class_keys,
               array_agg(b.max_retries) AS max_retries,
               array_agg(b.good_until) AS good_untils,
               count(*)::integer AS row_count,
               (SELECT w.sent_at FROM workflow_row w) AS sent_at,
               (SELECT w.trace_carrier FROM workflow_row w) AS trace_carrier,
               (SELECT w.trace_id FROM workflow_row w) AS trace_id
        FROM built b
    ),
    inserted AS (
        SELECT r.outcome
        FROM built_rows b
        CROSS JOIN LATERAL horsies_insert_task_rows(
            b.task_ids, b.task_names, b.queue_names, b.priorities, b.inputs, b.task_options, b.executions,
            b.retention_class_keys, array_fill(FALSE, ARRAY[b.row_count]), b.max_retries, b.good_untils,
            array_fill(b.sent_at, ARRAY[b.row_count]), array_fill(p_row_time, ARRAY[b.row_count]),
            array_fill('GRAPH_NODE'::text, ARRAY[b.row_count]), array_fill(NULL::smallint, ARRAY[b.row_count]),
            array_fill(NULL::bytea, ARRAY[b.row_count]), array_fill(NULL::bytea, ARRAY[b.row_count]),
            array_fill(NULL::uuid, ARRAY[b.row_count]), array_fill(NULL::uuid, ARRAY[b.row_count]),
            array_fill(b.trace_carrier, ARRAY[b.row_count]), array_fill(b.trace_id, ARRAY[b.row_count]), p_row_time,
            'NONE'
        ) AS r
        WHERE b.row_count > 0
    ),
    linked AS (
        UPDATE horsies_graph_nodes wt
        SET task_id = b.task_id
        FROM built b
        WHERE wt.id = b.node_row_id
        RETURNING wt.id
    )
    SELECT (SELECT count(*) FROM linked), (SELECT count(*) FROM inserted i WHERE i.outcome <> 'INSERTED')
    INTO v_minted, v_refused;
    IF v_refused > 0 THEN
        RAISE EXCEPTION 'workflow % minted % task ids that are already taken', p_workflow_id, v_refused
            USING ERRCODE = 'unique_violation';
    END IF;
    RETURN v_minted;
END;
$$;

-- horsies_monitoring_graph_node: newest text core/migrations/1036_run_function_names.sql:3785
CREATE OR REPLACE FUNCTION horsies_monitoring_graph_node(
    p_workflow_id uuid,
    p_task_index integer
) RETURNS TABLE (
    row_kind text,
    node_task_index integer,
    node_id character varying,
    node_task_name character varying,
    node_status text,
    node_is_subworkflow boolean,
    node_task_id uuid,
    node_result text,
    location text,
    task_id uuid,
    task_name character varying,
    queue_name character varying,
    priority integer,
    status text,
    task_origin text,
    retry_count integer,
    max_retries integer,
    sent_at timestamp with time zone,
    enqueued_at timestamp with time zone,
    claimed_at timestamp with time zone,
    started_at timestamp with time zone,
    good_until timestamp with time zone,
    worker_id character varying,
    worker_hostname character varying,
    worker_pid integer,
    worker_process_name character varying,
    next_retry_at timestamp with time zone,
    execution text,
    terminal_at timestamp with time zone,
    terminalization_kind text,
    error_code text,
    final_failed_reason text,
    result_envelope_version smallint,
    result_payload bytea,
    result_digest bytea,
    attempt_archive_version smallint,
    attempt_snapshot bytea,
    attempt_snapshot_digest bytea,
    workflow_id uuid,
    workflow_task_index integer,
    absence_reason text,
    trace_id bytea
)
    LANGUAGE plpgsql STABLE
AS $$
#variable_conflict use_column
DECLARE
    v_node record;
BEGIN
    IF p_workflow_id IS NULL OR p_task_index IS NULL THEN
        RAISE EXCEPTION 'horsies_monitoring_graph_node: the workflow id and the task index are required'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    SELECT n.node_index, n.node_id, n.task_name, n.status::text AS status, n.node_kind, n.task_id, n.result
    INTO v_node
    FROM horsies_graph_nodes AS n
    WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index;
    IF NOT FOUND THEN
        RETURN QUERY
        SELECT 'ABSENT'::text, NULL::integer, NULL::character varying, NULL::character varying, NULL::text,
               NULL::boolean, NULL::uuid, NULL::text,
               NULL::text, NULL::uuid, NULL::character varying, NULL::character varying, NULL::integer, NULL::text,
               NULL::text, NULL::integer, NULL::integer, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
               NULL::timestamptz, NULL::timestamptz, NULL::character varying, NULL::character varying,
               NULL::integer, NULL::character varying, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::text,
               NULL::text, NULL::text, NULL::smallint, NULL::bytea, NULL::bytea, NULL::smallint, NULL::bytea,
               NULL::bytea, NULL::uuid, NULL::integer, NULL::text, NULL::bytea;
        RETURN;
    END IF;
    IF v_node.task_id IS NULL THEN
        RETURN QUERY
        SELECT 'NODE'::text, v_node.node_index, v_node.node_id, v_node.task_name, v_node.status,
               v_node.node_kind = 'CHILD_GRAPH', v_node.task_id, v_node.result,
               NULL::text, NULL::uuid, NULL::character varying, NULL::character varying, NULL::integer, NULL::text,
               NULL::text, NULL::integer, NULL::integer, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
               NULL::timestamptz, NULL::timestamptz, NULL::character varying, NULL::character varying,
               NULL::integer, NULL::character varying, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::text,
               NULL::text, NULL::text, NULL::smallint, NULL::bytea, NULL::bytea, NULL::smallint, NULL::bytea,
               NULL::bytea, NULL::uuid, NULL::integer, NULL::text, NULL::bytea;
        RETURN;
    END IF;
    RETURN QUERY
    SELECT 'NODE'::text, v_node.node_index, v_node.node_id, v_node.task_name, v_node.status,
           v_node.node_kind = 'CHILD_GRAPH', v_node.task_id, v_node.result,
           d.location, d.task_id, d.task_name, d.queue_name, d.priority, d.status, d.task_origin,
           d.retry_count, d.max_retries, d.sent_at, d.enqueued_at, d.claimed_at, d.started_at, d.good_until,
           d.worker_id, d.worker_hostname, d.worker_pid, d.worker_process_name, d.next_retry_at, d.execution,
           d.terminal_at, d.terminalization_kind, d.error_code, d.final_failed_reason, d.result_envelope_version,
           d.result_payload, d.result_digest, d.attempt_archive_version, d.attempt_snapshot,
           d.attempt_snapshot_digest, d.workflow_id, d.workflow_task_index, d.absence_reason, d.trace_id
    FROM horsies_monitoring_task_detail(v_node.task_id, FALSE, TRUE) AS d;
END;
$$;

-- END FUNCTIONS made by tools/run-tables-migration/generate.py
