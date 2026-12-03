-- horsies schema migration 1035: the run tables.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1035 is refused by the checksum. The migration changes the contract, so it belongs to
-- release line 3: a database settled at line 2 runs it only through an advance to line 3.
--
-- Changes:
-- - The six workflow tables take their run names, with their columns, constraints, indexes, statistics object,
--   event sequence and notify triggers (the list in each section below). A rename keeps every row, value, index and
--   constraint.
-- - Run state: horsies_runs.status is text. A PENDING or RUNNING run is ACTIVE. The state CHECK lists ACTIVE, PAUSED,
--   BLOCKED, RUNNING_IF_NOT_COMPLETE_ACTIONS, COMPLETED, FAILED, CANCELLED and EXPIRED. on_error, the node status and
--   join_type are text; their CHECKs stay.
-- - Run facts: the form (GRAPH or DURABLE; every migrated run is GRAPH), the graph build stage (BUILT or
--   AWAITING_BUILD; every migrated run is BUILT), the blocked reason and detail, the intended end, the run key, the
--   start input and its digest, and the concurrency scope, each with its CHECK.
-- - Node kind: horsies_graph_nodes.is_subworkflow (boolean) becomes node_kind (text): true is CHILD_GRAPH, false is
--   TASK. The CHECK lists TASK, CHILD_GRAPH, SLEEP and SIGNAL_WAIT, and a CHECK by kind holds the facts of each kind.
-- - Failure tolerance: allow_failed_deps (boolean) becomes allow_failed_dependencies (text): true is ALL, false is
--   NONE. ONLY holds its list of dependency indices.
-- - Run events: event_kind is text, the run-level link run_level_run_id is a plain column that the writer sets, the
--   kinds WORKFLOW_PAUSED and WORKFLOW_RESUMED are RUN_PAUSED and RUN_RESUMED, and the kind CHECK holds every kind
--   with its columns.
-- - Phase-2 records: task_origin (GRAPH_NODE on every migrated record); the node row is set exactly on GRAPH_NODE.
-- - Every function whose body names a renamed table or column, reads a run state or reads is_subworkflow is created
--   again from its newest text (the section at the end, made by tools/run-tables-migration/generate.py). The names,
--   parameters and result columns of the functions stay.
-- - Stored built-in codes: the built-in codes of tools/run-tables-migration/edits.py (CODE_RENAMES) take their new
--   text. The first step refuses the migration when a stored custom code has a new text (the custom-code check).
--   Each stored code of a run, a node and a quarantine record gets its new text at its place: in the code object
--   of a result or an error, and in each element of a retry_for list. The digest of a rewritten quarantine record
--   and of the pending record that names it are computed again. A check at the end refuses a code object or a
--   retry_for element with an old text that is left. The send and start fingerprints are not computed again.
-- - Stored keys: the keys and key values of tools/run-tables-migration/edits.py (KEY_RENAMES) take their new text at
--   the same places (the result and the error of a run, the result of a node, the result of a quarantine record, with
--   the digests). The engine keys __h_workflow_ctx__ and __h_workflow_meta__ become __h_graph_context__ and
--   __h_graph_meta__. The keys sub_workflow_id and sub_workflow_summary of a stored error become child_run_id and
--   child_run_summary. The data keys workflow_id, task_index and output_task_index become run_id, node_index and
--   output_node_index, and the values of the keys case and policy take their run text, only in the data that the
--   engine writes with its code (each form of KEY_RENAMES.error_data): a user value keeps its keys, except a user value
--   under a built-in engine code in the engine data form, which takes the new keys too (the rewrite cannot tell it from
--   engine data). The recovery
--   cases ready_subworkflow_not_started and terminal_workflow_running become ready_child_graph_not_started and
--   all_nodes_terminal_run_active, also in horsies_run_recovery_failures.last_case and its CHECKs. A form check
--   before the first write refuses a text that the rewrite cannot read in the form of the writers; a check at the
--   end refuses an old key that is left.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control.
--
-- Locks: the renames, the type changes and the new CHECKs take ACCESS EXCLUSIVE on the six tables until the migration
-- commits. The type changes of node_kind and allow_failed_deps rewrite horsies_graph_nodes and its indexes, in one
-- statement. The changes from character varying to text, the dropped generation expression and the new columns do
-- not rewrite a table: a new column with a constant default stores the default in the catalog, and the default is
-- dropped in the same migration. The state UPDATE writes one row version per PENDING or RUNNING run; the event kind
-- UPDATE writes one row version per WORKFLOW_PAUSED or WORKFLOW_RESUMED event. The code rewrite of the node result and
-- task options and the key rewrite of the node result are part of the rewrite of horsies_graph_nodes. The code and key
-- UPDATE of the runs writes one row version per run with a renamed code or key; the quarantine UPDATE one per
-- rewritten record, and the pending UPDATE one per record that names it; the recovery case UPDATE one per failure
-- record with a renamed case. The custom-code check reads every row of the six tables, of horsies_tasks, of
-- horsies_task_attempts and of horsies_task_history once, and locks nothing. The key form check and the key end check
-- each read every row of the runs, the nodes and the quarantine records once; a text is parsed only when it holds
-- an old engine or error key, or the code object of a code with a data form.

------------------------------------------------------------------------------------------------------------------------
-- Stored built-in codes: the custom-code check and the rewrite functions
------------------------------------------------------------------------------------------------------------------------

-- BEGIN STORED CODES made by tools/run-tables-migration/stored_codes.py
-- The custom-code check, the first step of this migration. A custom code is any text that is not a built-in or a
-- reserved code. A stored custom code whose text is the new text of a renamed built-in code would read as that
-- built-in code after this migration. The check reads each code at its place, never by a text search: the plain
-- error_code of each task result envelope and of each run error, the flat code columns, each retry_for element,
-- and the code of each attempt of an attempt archive (versions 1 and 2, the versions of the writers). It also finds
-- each attempt archive of another version, which it cannot read. On a finding it raises 23514 with each code or
-- archive version, its place and its row count, and nothing of this migration is written.
-- `horsies upgrade` runs the same query read-only before the first pending migration; it reads the query between
-- the two query marker lines.
DO $custom_code_check$
DECLARE
    v_held text;
BEGIN
    SELECT string_agg(
        CASE
            WHEN held.code IS NULL THEN format(
                'attempt archive version %s, which the check does not read, in %s (%s rows)',
                held.archive_version, held.place, held.row_count
            )
            ELSE format('%s in %s (%s rows)', held.code, held.place, held.row_count)
        END,
        '; '
        ORDER BY held.place COLLATE "C", held.code COLLATE "C", held.archive_version
    )
    INTO v_held
    FROM (
-- BEGIN CUSTOM CODE QUERY
WITH built_in(code) AS (
    VALUES
        ('RUN_ENQUEUE_FAILED'),
        ('CHILD_GRAPH_LOAD_FAILED'),
        ('RUN_RECOVERY_LIMIT_REACHED'),
        ('CHILD_GRAPH_DEPTH_LIMIT_REACHED'),
        ('RUN_START_INCOMPLETE'),
        ('GRAPH_CONTEXT_MISSING_ID'),
        ('RUN_NOT_FOUND'),
        ('RUN_PAUSED'),
        ('RUN_EXPIRED'),
        ('RUN_FAILED'),
        ('RUN_CANCELLED'),
        ('CHILD_RUN_FAILED'),
        ('RUN_SUCCESS_CASE_NOT_MET'),
        ('RUN_OUTPUT_SKIPPED')
),
held(place, row_key, code) AS (
    SELECT p.place, w.id::text, p.code
    FROM horsies_workflows AS w
    CROSS JOIN LATERAL (
        SELECT 'horsies_workflows.result', c #>> '{}'
        FROM jsonb_path_query(
            replace(w.result, '\u0000', '\ufffd')::jsonb,
            'lax $.** ? (@."__h_task_result__" == true).err.error_code ? (@.type() == "string")'
        ) AS c
        WHERE strpos(w.result, '"RUN_') > 0
           OR strpos(w.result, '"CHILD_') > 0
           OR strpos(w.result, '"GRAPH_') > 0
        UNION ALL
        SELECT 'horsies_workflows.error', c #>> '{}'
        FROM jsonb_path_query(
            replace(w.error, '\u0000', '\ufffd')::jsonb,
            'lax $.error_code ? (@.type() == "string")'
        ) AS c
        WHERE strpos(w.error, '"RUN_') > 0
           OR strpos(w.error, '"CHILD_') > 0
           OR strpos(w.error, '"GRAPH_') > 0
    ) AS p(place, code)
    UNION ALL
    SELECT p.place, t.id::text, p.code
    FROM horsies_workflow_tasks AS t
    CROSS JOIN LATERAL (
        SELECT 'horsies_workflow_tasks.result', c #>> '{}'
        FROM jsonb_path_query(
            replace(t.result, '\u0000', '\ufffd')::jsonb,
            'lax $.** ? (@."__h_task_result__" == true).err.error_code ? (@.type() == "string")'
        ) AS c
        WHERE strpos(t.result, '"RUN_') > 0
           OR strpos(t.result, '"CHILD_') > 0
           OR strpos(t.result, '"GRAPH_') > 0
        UNION ALL
        SELECT 'horsies_workflow_tasks.task_options', c #>> '{}'
        FROM jsonb_path_query(
            replace(t.task_options, '\u0000', '\ufffd')::jsonb,
            'lax $.retry_policy.retry_for[*] ? (@.type() == "string")'
        ) AS c
        WHERE strpos(t.task_options, '"RUN_') > 0
           OR strpos(t.task_options, '"CHILD_') > 0
           OR strpos(t.task_options, '"GRAPH_') > 0
    ) AS p(place, code)
    UNION ALL
    SELECT p.place, t.id::text, p.code
    FROM horsies_tasks AS t
    CROSS JOIN LATERAL (
        SELECT 'horsies_tasks.input', c #>> '{}'
        FROM jsonb_path_query(
            replace(t.input, '\u0000', '\ufffd')::jsonb,
            'lax $.** ? (@."__h_task_result__" == true).err.error_code ? (@.type() == "string")'
        ) AS c
        WHERE strpos(t.input, '"RUN_') > 0
           OR strpos(t.input, '"CHILD_') > 0
           OR strpos(t.input, '"GRAPH_') > 0
        UNION ALL
        SELECT 'horsies_tasks.task_options', c #>> '{}'
        FROM jsonb_path_query(
            replace(t.task_options, '\u0000', '\ufffd')::jsonb,
            'lax $.retry_policy.retry_for[*] ? (@.type() == "string")'
        ) AS c
        WHERE strpos(t.task_options, '"RUN_') > 0
           OR strpos(t.task_options, '"CHILD_') > 0
           OR strpos(t.task_options, '"GRAPH_') > 0
    ) AS p(place, code)
    UNION ALL
    SELECT 'horsies_task_attempts.error_code', a.task_id::text || ' ' || a.attempt::text, a.error_code
    FROM horsies_task_attempts AS a
    WHERE a.error_code IN (SELECT b.code FROM built_in AS b)
    UNION ALL
    SELECT 'horsies_workflow_phase2_quarantine.result_payload', q.task_id::text, c #>> '{}'
    FROM horsies_workflow_phase2_quarantine AS q
    CROSS JOIN LATERAL jsonb_path_query(
        replace(convert_from(q.result_payload, 'UTF8'), '\u0000', '\ufffd')::jsonb,
        'lax $.** ? (@."__h_task_result__" == true).err.error_code ? (@.type() == "string")'
    ) AS c
    WHERE position('"RUN_'::bytea IN q.result_payload) > 0
       OR position('"CHILD_'::bytea IN q.result_payload) > 0
       OR position('"GRAPH_'::bytea IN q.result_payload) > 0
    UNION ALL
    SELECT p.place, h.task_id::text, p.code
    FROM horsies_task_history AS h
    CROSS JOIN LATERAL (
        SELECT 'horsies_task_history.error_code', h.error_code
        WHERE h.error_code IN (SELECT b.code FROM built_in AS b)
        UNION ALL
        SELECT 'horsies_task_history.result_payload', c #>> '{}'
        FROM jsonb_path_query(
            replace(convert_from(h.result_payload, 'UTF8'), '\u0000', '\ufffd')::jsonb,
            'lax $.** ? (@."__h_task_result__" == true).err.error_code ? (@.type() == "string")'
        ) AS c
        WHERE position('"RUN_'::bytea IN h.result_payload) > 0
           OR position('"CHILD_'::bytea IN h.result_payload) > 0
           OR position('"GRAPH_'::bytea IN h.result_payload) > 0
        UNION ALL
        SELECT 'horsies_task_history.attempt_snapshot', c #>> '{}'
        FROM jsonb_path_query(
            replace(convert_from(h.attempt_snapshot, 'UTF8'), '\u0000', '\ufffd')::jsonb,
            CASE h.attempt_archive_version
                WHEN 1 THEN 'lax $[*][5] ? (@.type() == "string")'
                WHEN 2 THEN 'lax $[0][*][5] ? (@.type() == "string")'
            END::jsonpath
        ) AS c
        WHERE position('"RUN_'::bytea IN h.attempt_snapshot) > 0
           OR position('"CHILD_'::bytea IN h.attempt_snapshot) > 0
           OR position('"GRAPH_'::bytea IN h.attempt_snapshot) > 0
        UNION ALL
        SELECT 'horsies_task_history.rerun_input_inline', c #>> '{}'
        FROM jsonb_path_query(
            replace(convert_from(h.rerun_input_inline, 'UTF8'), '\u0000', '\ufffd')::jsonb,
            'lax $.options.retry_policy.retry_for[*] ? (@.type() == "string")'
        ) AS c
        WHERE position('"RUN_'::bytea IN h.rerun_input_inline) > 0
           OR position('"CHILD_'::bytea IN h.rerun_input_inline) > 0
           OR position('"GRAPH_'::bytea IN h.rerun_input_inline) > 0
    ) AS p(place, code)
)
SELECT found.place, found.code, found.archive_version, found.row_count
FROM (
    SELECT held.place, held.code, NULL::smallint AS archive_version, count(DISTINCT held.row_key) AS row_count
    FROM held
    JOIN built_in USING (code)
    GROUP BY held.place, held.code
    UNION ALL
    SELECT 'horsies_task_history.attempt_snapshot', NULL::text, h.attempt_archive_version, count(*)
    FROM horsies_task_history AS h
    WHERE h.attempt_archive_version NOT IN (1, 2)
    GROUP BY h.attempt_archive_version
) AS found
ORDER BY found.place COLLATE "C", found.code COLLATE "C", found.archive_version
-- END CUSTOM CODE QUERY
    ) AS held;
    IF v_held IS NOT NULL THEN
        RAISE EXCEPTION 'custom error codes have the text of a built-in code of this release, or the check cannot read their place: %',
            v_held
            USING ERRCODE = 'check_violation';
    END IF;
END
$custom_code_check$;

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

-- horsies_stored_code_tags_renamed(p_text): p_text with each code object of a renamed built-in code, in the form that
-- every writer writes ({"__builtin_task_code__":"<old text>"}, no white space), replaced by the object of its new
-- text. Every other byte stays. The object is anchored at its "{": a user value cannot hold the key
-- __builtin_task_code__ (each client refuses it), and a quote that follows "{" opens a key or closes a string that
-- ends in "{", and then the next byte is never "_". NULL gives NULL. Dropped at the end of this migration.
CREATE FUNCTION horsies_stored_code_tags_renamed(p_text text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_text text := p_text;
    v_code record;
BEGIN
    IF strpos(p_text, '{"__builtin_task_code__":"') = 0 THEN
        RETURN p_text;
    END IF;
    FOR v_code IN SELECT r.old_code, r.new_code FROM horsies_stored_code_renames() AS r LOOP
        v_text := replace(
            v_text,
            '{"__builtin_task_code__":"' || v_code.old_code || '"}',
            '{"__builtin_task_code__":"' || v_code.new_code || '"}'
        );
    END LOOP;
    RETURN v_text;
END;
$$;

-- horsies_stored_retry_codes_renamed(p_options, p_subject): the task options text p_options with each element of its
-- retry_policy.retry_for list that is a renamed built-in code replaced by the new text. The list is built again
-- element by element. Every other byte stays. Fails closed with 22000 (data_exception), naming p_subject and the list,
-- when the list holds a renamed code and is not in the form that every writer writes (the rebuild with no change
-- differs from the stored list), or when the text holds the list after "retry_for": more than once. NULL gives NULL.
-- Dropped at the end of this migration.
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

------------------------------------------------------------------------------------------------------------------------
-- Stored keys: the rewrite functions and the form check
------------------------------------------------------------------------------------------------------------------------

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

-- The form check, before the first write of this migration. The key rewrite rebuilds each object that it changes
-- from its parsed members, and keeps every value text; it reads the form that every writer writes (compact JSON,
-- keys in writer order). A stored text that does not read as JSON, or an object that must change and is not in that
-- form, would be left or changed in another way: the check refuses the migration with 22000 (data_exception) and
-- each place with its row count, and nothing of this migration is written. The check reads each text after the code
-- rewrite, as the rewrite statements below do: a data form names the new text of its code.
DO $stored_key_form_check$
DECLARE
    v_refused text;
BEGIN
    SELECT string_agg(format('%s (%s rows)', b.place, b.row_count), '; ' ORDER BY b.place COLLATE "C")
    INTO v_refused
    FROM (
        SELECT 'horsies_runs.result' AS place, count(*) AS row_count
        FROM horsies_workflows
        WHERE (horsies_stored_document_keys_renamed(horsies_stored_code_tags_renamed(result))).form_broken
        UNION ALL
        SELECT 'horsies_runs.error', count(*)
        FROM horsies_workflows
        WHERE (horsies_stored_error_keys_renamed(horsies_stored_code_tags_renamed(error))).form_broken
        UNION ALL
        SELECT 'horsies_graph_nodes.result', count(*)
        FROM horsies_workflow_tasks
        WHERE (horsies_stored_document_keys_renamed(horsies_stored_code_tags_renamed(result))).form_broken
        UNION ALL
        SELECT 'horsies_run_phase2_quarantine.result_payload', count(*)
        FROM horsies_workflow_phase2_quarantine
        WHERE (horsies_stored_document_keys_renamed(
            horsies_stored_code_tags_renamed(convert_from(result_payload, 'UTF8'))
        )).form_broken
    ) AS b
    WHERE b.row_count > 0;
    IF v_refused IS NOT NULL THEN
        RAISE EXCEPTION 'stored values that the key rewrite cannot read in the form of the writers: %', v_refused
            USING ERRCODE = 'data_exception';
    END IF;
END
$stored_key_form_check$;

------------------------------------------------------------------------------------------------------------------------
-- Notify triggers of the run table
------------------------------------------------------------------------------------------------------------------------

-- PostgreSQL refuses a type change of a column that a trigger WHEN clause reads (status). The triggers are created
-- again under their new names after the state change, so the state UPDATE sends no notice.
DROP TRIGGER horsies_workflow_status_notify_insert_trigger ON horsies_workflows;
DROP TRIGGER horsies_workflow_status_notify_update_trigger ON horsies_workflows;

------------------------------------------------------------------------------------------------------------------------
-- Tables
------------------------------------------------------------------------------------------------------------------------

ALTER TABLE horsies_workflows RENAME TO horsies_runs;
ALTER TABLE horsies_workflow_tasks RENAME TO horsies_graph_nodes;
ALTER TABLE horsies_workflow_events RENAME TO horsies_run_events;
ALTER TABLE horsies_workflow_phase2_pending RENAME TO horsies_run_phase2_pending;
ALTER TABLE horsies_workflow_phase2_quarantine RENAME TO horsies_run_phase2_quarantine;
ALTER TABLE horsies_workflow_recovery_failures RENAME TO horsies_run_recovery_failures;

------------------------------------------------------------------------------------------------------------------------
-- Columns
------------------------------------------------------------------------------------------------------------------------

ALTER TABLE horsies_runs RENAME COLUMN output_task_index TO output_node_index;
ALTER TABLE horsies_runs RENAME COLUMN parent_workflow_id TO parent_run_id;
ALTER TABLE horsies_runs RENAME COLUMN parent_task_index TO parent_node_index;
ALTER TABLE horsies_runs RENAME COLUMN root_workflow_id TO root_run_id;

ALTER TABLE horsies_graph_nodes RENAME COLUMN workflow_id TO run_id;
ALTER TABLE horsies_graph_nodes RENAME COLUMN task_index TO node_index;
ALTER TABLE horsies_graph_nodes RENAME COLUMN workflow_ctx_from TO context_from;
ALTER TABLE horsies_graph_nodes RENAME COLUMN downstream_subworkflow TO downstream_child_graph;
ALTER TABLE horsies_graph_nodes RENAME COLUMN sub_workflow_id TO child_run_id;
ALTER TABLE horsies_graph_nodes RENAME COLUMN sub_workflow_name TO child_workflow_name;
ALTER TABLE horsies_graph_nodes RENAME COLUMN sub_definition_key TO child_builder_name;
ALTER TABLE horsies_graph_nodes RENAME COLUMN sub_workflow_params TO child_input_given;
ALTER TABLE horsies_graph_nodes RENAME COLUMN sub_workflow_summary TO child_run_summary;

ALTER TABLE horsies_run_events RENAME COLUMN workflow_id TO run_id;
ALTER TABLE horsies_run_events RENAME COLUMN workflow_node_row_id TO graph_node_row_id;

ALTER TABLE horsies_run_phase2_pending RENAME COLUMN workflow_id TO run_id;
ALTER TABLE horsies_run_phase2_pending RENAME COLUMN workflow_node_row_id TO graph_node_row_id;

ALTER TABLE horsies_run_phase2_quarantine RENAME COLUMN workflow_id TO run_id;
ALTER TABLE horsies_run_phase2_quarantine RENAME COLUMN workflow_node_row_id TO graph_node_row_id;

ALTER TABLE horsies_run_recovery_failures RENAME COLUMN workflow_id TO run_id;
ALTER TABLE horsies_run_recovery_failures RENAME COLUMN last_task_index TO last_node_index;

------------------------------------------------------------------------------------------------------------------------
-- Constraints
------------------------------------------------------------------------------------------------------------------------

ALTER TABLE horsies_runs RENAME CONSTRAINT horsies_workflows_pkey TO horsies_runs_pkey;
ALTER TABLE horsies_runs RENAME CONSTRAINT horsies_workflows_on_error_known TO horsies_runs_on_error_known;
ALTER TABLE horsies_runs RENAME CONSTRAINT horsies_workflows_depth_range TO horsies_runs_depth_range;
ALTER TABLE horsies_runs RENAME CONSTRAINT horsies_workflows_parent_pair TO horsies_runs_parent_pair;
ALTER TABLE horsies_runs RENAME CONSTRAINT horsies_workflows_root_depth TO horsies_runs_root_depth;
ALTER TABLE horsies_runs RENAME CONSTRAINT horsies_workflows_trace_pair TO horsies_runs_trace_pair;
ALTER TABLE horsies_runs
    RENAME CONSTRAINT horsies_workflows_parent_workflow_id_fkey TO horsies_runs_parent_run_id_fkey;
ALTER TABLE horsies_runs
    RENAME CONSTRAINT horsies_workflows_command_fingerprint_by_origin TO horsies_runs_command_fingerprint_by_origin;

ALTER TABLE horsies_graph_nodes RENAME CONSTRAINT horsies_workflow_tasks_pkey TO horsies_graph_nodes_pkey;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_node_workflow_key TO horsies_graph_nodes_id_run_id_key;
ALTER TABLE horsies_graph_nodes RENAME CONSTRAINT uq_horsies_workflow_task_index TO uq_horsies_graph_node_index;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_status_known TO horsies_graph_nodes_status_known;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_queue_name_length TO horsies_graph_nodes_queue_name_length;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_join_known TO horsies_graph_nodes_join_known;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_quorum_pair TO horsies_graph_nodes_quorum_pair;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_priority_range TO horsies_graph_nodes_priority_range;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_downstream_subworkflow_known
    TO horsies_graph_nodes_downstream_child_graph_known;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_workflow_id_fkey TO horsies_graph_nodes_run_id_fkey;
ALTER TABLE horsies_graph_nodes
    RENAME CONSTRAINT horsies_workflow_tasks_sub_workflow_id_fkey TO horsies_graph_nodes_child_run_id_fkey;

ALTER TABLE horsies_run_events RENAME CONSTRAINT horsies_workflow_events_pkey TO horsies_run_events_pkey;
ALTER TABLE horsies_run_events RENAME CONSTRAINT horsies_workflow_events_kind_shape TO horsies_run_events_kind_shape;
ALTER TABLE horsies_run_events RENAME CONSTRAINT horsies_workflow_events_run_fkey TO horsies_run_events_run_fkey;
ALTER TABLE horsies_run_events RENAME CONSTRAINT horsies_workflow_events_node_fkey TO horsies_run_events_node_fkey;

ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_pkey TO horsies_run_phase2_pending_pkey;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_kind_known TO horsies_run_phase2_pending_kind_known;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_locator TO horsies_run_phase2_pending_locator;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_history_class_form
    TO horsies_run_phase2_pending_history_class_form;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_history_version_positive
    TO horsies_run_phase2_pending_history_version_positive;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_digest_length TO horsies_run_phase2_pending_digest_length;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_attempts TO horsies_run_phase2_pending_attempts;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_failure_known TO horsies_run_phase2_pending_failure_known;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_node_fkey TO horsies_run_phase2_pending_node_fkey;
ALTER TABLE horsies_run_phase2_pending
    RENAME CONSTRAINT horsies_workflow_phase2_pending_quarantine_fkey TO horsies_run_phase2_pending_quarantine_fkey;

ALTER TABLE horsies_run_phase2_quarantine
    RENAME CONSTRAINT horsies_workflow_phase2_quarantine_pkey TO horsies_run_phase2_quarantine_pkey;
ALTER TABLE horsies_run_phase2_quarantine
    RENAME CONSTRAINT horsies_workflow_phase2_quarantine_kind_known TO horsies_run_phase2_quarantine_kind_known;
ALTER TABLE horsies_run_phase2_quarantine
    RENAME CONSTRAINT horsies_workflow_phase2_quarantine_class_form TO horsies_run_phase2_quarantine_class_form;
ALTER TABLE horsies_run_phase2_quarantine
    RENAME CONSTRAINT horsies_workflow_phase2_quarantine_versions_positive
    TO horsies_run_phase2_quarantine_versions_positive;
ALTER TABLE horsies_run_phase2_quarantine
    RENAME CONSTRAINT horsies_workflow_phase2_quarantine_digest_matches
    TO horsies_run_phase2_quarantine_digest_matches;
ALTER TABLE horsies_run_phase2_quarantine
    RENAME CONSTRAINT horsies_workflow_phase2_quarantine_node_fkey TO horsies_run_phase2_quarantine_node_fkey;

ALTER TABLE horsies_run_recovery_failures
    RENAME CONSTRAINT horsies_workflow_recovery_failures_pkey TO horsies_run_recovery_failures_pkey;
ALTER TABLE horsies_run_recovery_failures
    RENAME CONSTRAINT horsies_workflow_recovery_failures_passes_positive
    TO horsies_run_recovery_failures_passes_positive;
ALTER TABLE horsies_run_recovery_failures
    RENAME CONSTRAINT horsies_workflow_recovery_failures_time_order TO horsies_run_recovery_failures_time_order;
ALTER TABLE horsies_run_recovery_failures
    RENAME CONSTRAINT horsies_workflow_recovery_failures_case_known TO horsies_run_recovery_failures_case_known;
ALTER TABLE horsies_run_recovery_failures
    RENAME CONSTRAINT horsies_workflow_recovery_failures_case_node TO horsies_run_recovery_failures_case_node;
ALTER TABLE horsies_run_recovery_failures
    RENAME CONSTRAINT horsies_workflow_recovery_failures_workflow_fkey TO horsies_run_recovery_failures_run_fkey;

-- The recovery cases with a run word take their run text (the RUN_RECOVERY_LIMIT_REACHED data names the same case).
-- The two CHECKs list the case texts, so they go before the UPDATE and come back with the new texts.
ALTER TABLE horsies_run_recovery_failures
    DROP CONSTRAINT horsies_run_recovery_failures_case_known,
    DROP CONSTRAINT horsies_run_recovery_failures_case_node;
UPDATE horsies_run_recovery_failures AS f
SET last_case = v.new_value
FROM horsies_stored_key_value_renames() AS v
WHERE v.data_key = 'case'
  AND f.last_case = v.old_value;
ALTER TABLE horsies_run_recovery_failures
    ADD CONSTRAINT horsies_run_recovery_failures_case_known CHECK (
        last_case IN (
            'pending_terminal_deps',
            'ready_not_enqueued',
            'ready_child_graph_not_started',
            'completed_child_parent_not_updated',
            'all_nodes_terminal_run_active'
        )
    ),
    ADD CONSTRAINT horsies_run_recovery_failures_case_node CHECK (
        (last_case = 'all_nodes_terminal_run_active') = (last_node_index IS NULL)
        AND (last_node_index IS NULL OR last_node_index >= 0)
    );

------------------------------------------------------------------------------------------------------------------------
-- Indexes, statistics and the event sequence
------------------------------------------------------------------------------------------------------------------------

-- idx_horsies_workflows_running_recovery_scan reads RUNNING, a state that this migration removes: it is created again
-- below under its new name, after the state change.
DROP INDEX idx_horsies_workflows_running_recovery_scan;
ALTER INDEX idx_horsies_workflows_retention RENAME TO idx_horsies_runs_retention;
ALTER INDEX idx_horsies_workflows_parent RENAME TO idx_horsies_runs_parent;
ALTER INDEX idx_horsies_workflows_paused_age RENAME TO idx_horsies_runs_paused_age;
ALTER INDEX idx_horsies_workflows_root_runs RENAME TO idx_horsies_runs_root_runs;
ALTER INDEX idx_horsies_workflow_tasks_workflow_status RENAME TO idx_horsies_graph_nodes_run_status;
ALTER INDEX idx_horsies_workflow_tasks_nonterminal RENAME TO idx_horsies_graph_nodes_nonterminal;
ALTER INDEX ix_horsies_workflow_tasks_task_id RENAME TO ix_horsies_graph_nodes_task_id;
ALTER INDEX idx_horsies_workflow_tasks_sub_workflow RENAME TO idx_horsies_graph_nodes_child_run;
ALTER INDEX horsies_workflow_phase2_pending_age_idx RENAME TO horsies_run_phase2_pending_age_idx;
ALTER INDEX horsies_workflow_phase2_pending_node_idx RENAME TO horsies_run_phase2_pending_node_idx;
ALTER INDEX horsies_workflow_phase2_pending_locator_idx RENAME TO horsies_run_phase2_pending_locator_idx;
ALTER INDEX horsies_workflow_phase2_pending_quarantine_idx RENAME TO horsies_run_phase2_pending_quarantine_idx;
ALTER INDEX horsies_workflow_phase2_quarantine_node_idx RENAME TO horsies_run_phase2_quarantine_node_idx;
ALTER INDEX horsies_workflow_events_node_idx RENAME TO horsies_run_events_node_idx;
ALTER INDEX horsies_workflow_events_run_idx RENAME TO horsies_run_events_run_idx;

ALTER STATISTICS stx_horsies_workflows_retention RENAME TO stx_horsies_runs_retention;
ALTER SEQUENCE horsies_workflow_event_id RENAME TO horsies_run_event_id;

------------------------------------------------------------------------------------------------------------------------
-- Run state (horsies_runs)
------------------------------------------------------------------------------------------------------------------------

-- ACTIVE: the run is in progress (it was PENDING or RUNNING). "Has started a node" stays a fact: started_at.
-- BLOCKED and RUNNING_IF_NOT_COMPLETE_ACTIONS have no writer in this migration.
ALTER TABLE horsies_runs DROP CONSTRAINT horsies_workflows_status_known;
ALTER TABLE horsies_runs
    ALTER COLUMN status TYPE text,
    ALTER COLUMN on_error TYPE text;
UPDATE horsies_runs SET status = 'ACTIVE' WHERE status IN ('PENDING', 'RUNNING');
-- The stored codes and keys of a run: result (the output node's result copy, or the RUN_OUTPUT_SKIPPED error) and
-- error (the error of the run).
UPDATE horsies_runs AS r
SET result = c.new_result,
    error = c.new_error
FROM (
    SELECT id,
           (horsies_stored_document_keys_renamed(horsies_stored_code_tags_renamed(result))).renamed AS new_result,
           (horsies_stored_error_keys_renamed(horsies_stored_code_tags_renamed(error))).renamed AS new_error
    FROM horsies_runs
) AS c
WHERE r.id = c.id
  AND (c.new_result IS DISTINCT FROM r.result OR c.new_error IS DISTINCT FROM r.error);
ALTER TABLE horsies_runs
    ADD CONSTRAINT horsies_runs_status_known CHECK (
        status IN (
            'ACTIVE', 'PAUSED', 'BLOCKED', 'RUNNING_IF_NOT_COMPLETE_ACTIONS', 'COMPLETED', 'FAILED', 'CANCELLED',
            'EXPIRED'
        )
    );

CREATE TRIGGER horsies_run_status_notify_insert_trigger
    AFTER INSERT ON horsies_runs
    FOR EACH ROW EXECUTE FUNCTION horsies_notify_workflow_status_change();

CREATE TRIGGER horsies_run_status_notify_update_trigger
    AFTER UPDATE ON horsies_runs
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION horsies_notify_workflow_status_change();

------------------------------------------------------------------------------------------------------------------------
-- Run facts (horsies_runs)
------------------------------------------------------------------------------------------------------------------------

-- form and build_stage take their value for the stored rows from the catalog default; the defaults are dropped at
-- once, so every insert names both. The other columns are NULL on every stored row: a migrated run holds no run key
-- and no start input.
ALTER TABLE horsies_runs
    ADD COLUMN form text NOT NULL DEFAULT 'GRAPH',
    ADD COLUMN build_stage text DEFAULT 'BUILT',
    ADD COLUMN blocked_reason text,
    ADD COLUMN blocked_detail text,
    ADD COLUMN intended_end text,
    ADD COLUMN run_key text,
    ADD COLUMN start_input text,
    ADD COLUMN start_input_digest bytea,
    ADD COLUMN concurrency_scope text;
ALTER TABLE horsies_runs
    ALTER COLUMN form DROP DEFAULT,
    ALTER COLUMN build_stage DROP DEFAULT;

ALTER TABLE horsies_runs
    ADD CONSTRAINT horsies_runs_form_known CHECK (form IN ('GRAPH', 'DURABLE')),
    -- The graph facts of the run row: set on a GRAPH run (build_stage) or allowed on it (output_node_index,
    -- success_policy), absent on a run of another form. The CHECK holds no fact of another form.
    ADD CONSTRAINT horsies_runs_graph_facts_by_form CHECK (
        (form = 'GRAPH' AND build_stage IS NOT NULL)
        OR (form <> 'GRAPH' AND build_stage IS NULL AND output_node_index IS NULL AND success_policy IS NULL)
    ),
    -- AWAITING_BUILD: the run has no node row until its graph is built. The stage stays in every state.
    ADD CONSTRAINT horsies_runs_build_stage_known CHECK (build_stage IN ('BUILT', 'AWAITING_BUILD')),
    ADD CONSTRAINT horsies_runs_blocked_reason_known CHECK (
        blocked_reason IN (
            'IF_NOT_COMPLETE_ACTION_FAILED', 'GRAPH_BUILDER_NOT_REGISTERED', 'RECORD_UNREADABLE',
            'UNHANDLED_EXCEPTION', 'JOURNAL_MISMATCH', 'INPUT_CHANGED', 'STEP_NOT_IN_USES', 'SEGMENT_FULL',
            'CONSECUTIVE_TURN_CRASH_LIMIT_REACHED'
        )
    ),
    ADD CONSTRAINT horsies_runs_blocked_reason_by_state CHECK ((status = 'BLOCKED') = (blocked_reason IS NOT NULL)),
    -- The core encodes the detail (one variant per reason) and decodes it at its read; SQL checks presence only.
    ADD CONSTRAINT horsies_runs_blocked_detail_by_state CHECK ((status = 'BLOCKED') = (blocked_detail IS NOT NULL)),
    ADD CONSTRAINT horsies_runs_intended_end_known CHECK (intended_end IN ('FAILED', 'CANCELLED', 'EXPIRED')),
    -- The intended end: set in the actions phase, and on the block of a failed action of that phase.
    ADD CONSTRAINT horsies_runs_intended_end_by_state CHECK (
        (intended_end IS NOT NULL) = (
            status = 'RUNNING_IF_NOT_COMPLETE_ACTIONS'
            OR (status = 'BLOCKED' AND blocked_reason IS NOT DISTINCT FROM 'IF_NOT_COMPLETE_ACTION_FAILED')
        )
    ),
    -- RUN_KEY_MAX_BYTES (1,280) bounds the run key and the concurrency scope value, each a key of an index with the
    -- run name (character varying(255): up to 1,020 bytes in UTF-8). With the tuple and length headers the entry is
    -- about 2,320 bytes, below the B-tree entry limit of 2,704 bytes.
    ADD CONSTRAINT horsies_runs_run_key_length CHECK (octet_length(run_key) <= 1280),
    ADD CONSTRAINT horsies_runs_concurrency_scope_length CHECK (octet_length(concurrency_scope) <= 1280),
    ADD CONSTRAINT horsies_runs_start_input_pair CHECK (
        (start_input IS NULL AND start_input_digest IS NULL)
        OR (start_input IS NOT NULL AND start_input_digest IS NOT NULL AND octet_length(start_input_digest) = 32)
    );

-- horsies_workflow_recovery_audit_page and the fleet gauge of ACTIVE runs. Graph recovery reads GRAPH runs only. The
-- audit page reads build_stage of each run, so the index holds it.
CREATE INDEX idx_horsies_runs_active_graph_recovery_scan
    ON horsies_runs USING btree (created_at, id) INCLUDE (name, build_stage)
    WHERE status = 'ACTIVE' AND form = 'GRAPH';

------------------------------------------------------------------------------------------------------------------------
-- Node kind and node state (horsies_graph_nodes)
------------------------------------------------------------------------------------------------------------------------

-- The four CHECKs read is_subworkflow as a boolean: they go before its type change and come back on node_kind. One
-- statement changes both boolean columns, the stored codes of the node (result: the task result copy, the child
-- result copy or an engine error; task_options: the retry_for list) and the stored keys of its result, so the table
-- is rewritten once.
ALTER TABLE horsies_graph_nodes
    DROP CONSTRAINT horsies_workflow_tasks_task_node_fields,
    DROP CONSTRAINT horsies_workflow_tasks_subworkflow_fields,
    DROP CONSTRAINT horsies_workflow_tasks_sub_workflow_params_by_kind,
    DROP CONSTRAINT horsies_workflow_tasks_task_facts_by_kind;
ALTER TABLE horsies_graph_nodes
    ALTER COLUMN status TYPE text,
    ALTER COLUMN join_type TYPE text,
    ALTER COLUMN result TYPE text
        USING (horsies_stored_document_keys_renamed(horsies_stored_code_tags_renamed(result))).renamed,
    ALTER COLUMN task_options TYPE text
        USING horsies_stored_retry_codes_renamed(task_options, 'the node ' || id::text),
    ALTER COLUMN is_subworkflow TYPE text USING CASE WHEN is_subworkflow THEN 'CHILD_GRAPH' ELSE 'TASK' END,
    ALTER COLUMN allow_failed_deps TYPE text USING CASE WHEN allow_failed_deps THEN 'ALL' ELSE 'NONE' END;
ALTER TABLE horsies_graph_nodes RENAME COLUMN is_subworkflow TO node_kind;
ALTER TABLE horsies_graph_nodes RENAME COLUMN allow_failed_deps TO allow_failed_dependencies;

-- A SLEEP or SIGNAL_WAIT node runs no task and starts no child: the task columns are set on TASK and CHILD_GRAPH nodes
-- only.
ALTER TABLE horsies_graph_nodes
    ALTER COLUMN task_name DROP NOT NULL,
    ALTER COLUMN input DROP NOT NULL,
    ALTER COLUMN queue_name DROP NOT NULL,
    ALTER COLUMN priority DROP NOT NULL,
    ADD COLUMN allow_failed_dependency_indices integer[],
    ADD COLUMN publish_status_key text,
    ADD COLUMN sleep_duration interval,
    ADD COLUMN sleep_until timestamp with time zone,
    ADD COLUMN signal_type text,
    ADD COLUMN signal_timeout interval;

-- node_kind: TASK (the node runs one task), CHILD_GRAPH (the node starts a child run), SLEEP (the node waits for a
-- duration or until an instant), SIGNAL_WAIT (the node waits for a signal, up to its timeout). SLEEP and
-- SIGNAL_WAIT have no writer in this migration.
ALTER TABLE horsies_graph_nodes
    ADD CONSTRAINT horsies_graph_nodes_node_kind_known CHECK (
        node_kind IN ('TASK', 'CHILD_GRAPH', 'SLEEP', 'SIGNAL_WAIT')
    ),
    ADD CONSTRAINT horsies_graph_nodes_task_node_fields CHECK (
        node_kind = 'CHILD_GRAPH'
        OR (
            child_run_id IS NULL
            AND child_workflow_name IS NULL
            AND child_builder_name IS NULL
            AND child_run_summary IS NULL
        )
    ),
    ADD CONSTRAINT horsies_graph_nodes_child_graph_fields CHECK (node_kind <> 'CHILD_GRAPH' OR task_id IS NULL),
    ADD CONSTRAINT horsies_graph_nodes_child_input_given_by_kind CHECK (
        (
            node_kind = 'CHILD_GRAPH'
            AND child_input_given IS NOT NULL
            AND child_input_given IN ('NOT_GIVEN', 'GIVEN')
        )
        OR (
            node_kind <> 'CHILD_GRAPH'
            AND child_input_given IS NULL
        )
    ),
    -- The bounds are those of horsies_tasks.
    ADD CONSTRAINT horsies_graph_nodes_task_facts_by_kind CHECK (
        (
            node_kind = 'TASK'
            AND max_retries IS NOT NULL
            AND max_retries BETWEEN 0 AND 20
            AND execution IS NOT NULL
            AND execution IN ('ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD')
            AND retention_class_key IS NOT NULL
            AND (
                retention_class_key = 'forever'
                OR retention_class_key ~ '^standard_([1-9][0-9]{0,2}|1[0-7][0-9]{2}|18[01][0-9]|182[0-5])d$'
            )
        )
        OR (
            node_kind <> 'TASK'
            AND max_retries IS NULL
            AND execution IS NULL
            AND good_until IS NULL
            AND retention_class_key IS NULL
        )
    ),
    ADD CONSTRAINT horsies_graph_nodes_task_columns_by_kind CHECK (
        (
            node_kind IN ('TASK', 'CHILD_GRAPH')
            AND task_name IS NOT NULL
            AND input IS NOT NULL
            AND queue_name IS NOT NULL
            AND priority IS NOT NULL
        )
        OR (
            node_kind IN ('SLEEP', 'SIGNAL_WAIT')
            AND task_name IS NULL
            AND input IS NULL
            AND queue_name IS NULL
            AND priority IS NULL
            AND task_options IS NULL
            AND task_id IS NULL
            AND args_from IS NULL
            AND context_from IS NULL
        )
    ),
    -- A sleep has a duration or an instant, never both. A duration and a signal timeout are above zero; the core
    -- holds the lower bound of each (the timer pass interval).
    ADD CONSTRAINT horsies_graph_nodes_sleep_facts_by_kind CHECK (
        (
            node_kind = 'SLEEP'
            AND num_nonnulls(sleep_duration, sleep_until) = 1
            AND (sleep_duration IS NULL OR sleep_duration > interval '0')
        )
        OR (node_kind <> 'SLEEP' AND sleep_duration IS NULL AND sleep_until IS NULL)
    ),
    ADD CONSTRAINT horsies_graph_nodes_signal_facts_by_kind CHECK (
        (
            node_kind = 'SIGNAL_WAIT'
            AND signal_type IS NOT NULL
            AND signal_timeout IS NOT NULL
            AND signal_timeout > interval '0'
        )
        OR (node_kind <> 'SIGNAL_WAIT' AND signal_type IS NULL AND signal_timeout IS NULL)
    ),
    -- The status key that the node's output is published to: only a node kind with an output holds one (a SLEEP node
    -- has no output).
    ADD CONSTRAINT horsies_graph_nodes_publish_status_key_by_kind CHECK (
        publish_status_key IS NULL OR node_kind IN ('TASK', 'CHILD_GRAPH', 'SIGNAL_WAIT')
    ),
    -- allow_failed_dependencies: NONE (a failed dependency skips the node), ALL (every failed dependency is given to
    -- the node), ONLY (the failed dependencies whose node_index the list holds are given to the node).
    ADD CONSTRAINT horsies_graph_nodes_allow_failed_dependencies_known CHECK (
        allow_failed_dependencies IN ('NONE', 'ALL', 'ONLY')
    ),
    ADD CONSTRAINT horsies_graph_nodes_failed_dependency_indices_by_tolerance CHECK (
        (
            allow_failed_dependencies = 'ONLY'
            AND allow_failed_dependency_indices IS NOT NULL
            AND array_ndims(allow_failed_dependency_indices) = 1
            AND cardinality(allow_failed_dependency_indices) >= 1
            AND array_position(allow_failed_dependency_indices, NULL) IS NULL
            AND allow_failed_dependency_indices <@ dependencies
        )
        OR (allow_failed_dependencies <> 'ONLY' AND allow_failed_dependency_indices IS NULL)
    ),
    ADD CONSTRAINT horsies_graph_nodes_allow_failed_only_on_join_all CHECK (
        allow_failed_dependencies <> 'ONLY' OR join_type = 'all'
    );

------------------------------------------------------------------------------------------------------------------------
-- Run events (horsies_run_events)
------------------------------------------------------------------------------------------------------------------------

-- The old kind CHECK lists the old kind names, so it goes before the UPDATE. The run-level link stops being generated
-- (its values, its foreign key and its partial index stay; the table is not rewritten) before the kind type change,
-- which PostgreSQL refuses on a column that a generated column reads.
ALTER TABLE horsies_run_events DROP CONSTRAINT horsies_run_events_kind_shape;
ALTER TABLE horsies_run_events ALTER COLUMN run_workflow_id DROP EXPRESSION;
ALTER TABLE horsies_run_events ALTER COLUMN event_kind TYPE text;
UPDATE horsies_run_events
SET event_kind = CASE event_kind WHEN 'WORKFLOW_PAUSED' THEN 'RUN_PAUSED' ELSE 'RUN_RESUMED' END
WHERE event_kind IN ('WORKFLOW_PAUSED', 'WORKFLOW_RESUMED');
ALTER TABLE horsies_run_events RENAME COLUMN run_workflow_id TO run_level_run_id;
ALTER TABLE horsies_run_events
    ADD COLUMN blocked_reason text,
    ADD COLUMN operator_reason text,
    ADD COLUMN signal_dedup_key text,
    ADD COLUMN status_key text;

-- One arm per kind group. A run-level kind sets run_level_run_id to its run and has no node row; a node kind has a
-- node row and no run-level link. Each arm names IS NOT NULL: without it a NULL makes the arm NULL and the CHECK
-- passes. TASK_MOVED keeps the history kinds that the move writes.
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
                'PAUSE_ABANDON_WORKFLOW', 'WORKFLOW_CANCEL_CLAIM', 'WORKFLOW_CANCEL_CLAIM_BATCH',
                'WORKFLOW_CANCEL_WORKFLOW', 'RUN_CANCEL_RUNNING'
            )
        )
    );

------------------------------------------------------------------------------------------------------------------------
-- Phase-2 records (horsies_run_phase2_pending, horsies_run_phase2_quarantine)
------------------------------------------------------------------------------------------------------------------------

-- task_origin: the origin of the record's task. GRAPH_NODE (the task of a graph node: the record names its node row),
-- RUN_ACTION, QUEUED_STEP (no node row). Every stored record is GRAPH_NODE, from the catalog default, which is
-- dropped at once. A record has no foreign key to horsies_runs: phase 1 of a task end writes it while it holds the
-- task row.
ALTER TABLE horsies_run_phase2_pending
    ADD COLUMN task_origin text NOT NULL DEFAULT 'GRAPH_NODE',
    ALTER COLUMN graph_node_row_id DROP NOT NULL;
ALTER TABLE horsies_run_phase2_pending ALTER COLUMN task_origin DROP DEFAULT;
ALTER TABLE horsies_run_phase2_pending
    ADD CONSTRAINT horsies_run_phase2_pending_task_origin_known CHECK (
        task_origin IN ('GRAPH_NODE', 'RUN_ACTION', 'QUEUED_STEP')
    ),
    ADD CONSTRAINT horsies_run_phase2_pending_node_by_origin CHECK (
        (task_origin = 'GRAPH_NODE') = (graph_node_row_id IS NOT NULL)
    );

ALTER TABLE horsies_run_phase2_quarantine
    ADD COLUMN task_origin text NOT NULL DEFAULT 'GRAPH_NODE',
    ALTER COLUMN graph_node_row_id DROP NOT NULL;
ALTER TABLE horsies_run_phase2_quarantine ALTER COLUMN task_origin DROP DEFAULT;
ALTER TABLE horsies_run_phase2_quarantine
    ADD CONSTRAINT horsies_run_phase2_quarantine_task_origin_known CHECK (
        task_origin IN ('GRAPH_NODE', 'RUN_ACTION', 'QUEUED_STEP')
    ),
    ADD CONSTRAINT horsies_run_phase2_quarantine_node_by_origin CHECK (
        (task_origin = 'GRAPH_NODE') = (graph_node_row_id IS NOT NULL)
    );

-- The run retention deletes the records with no node row by run.
CREATE INDEX horsies_run_phase2_pending_run_idx
    ON horsies_run_phase2_pending USING btree (run_id)
    WHERE graph_node_row_id IS NULL;
CREATE INDEX horsies_run_phase2_quarantine_run_idx
    ON horsies_run_phase2_quarantine USING btree (run_id)
    WHERE graph_node_row_id IS NULL;

-- The stored codes and keys of a quarantine record: its result gets the new code and key texts and its digest again.
-- Phase 2 compares the digest of a pending record with the digest of the quarantine record that it names
-- (SOURCE_DIGEST_MISMATCH), so in the same statement a pending record that names a rewritten record and holds its old
-- digest takes the new digest. A pending digest that differs from the old one stays: the mismatch stays. The digest
-- of a pending record whose result is in the history changes with the history.
WITH rewritten AS (
    UPDATE horsies_run_phase2_quarantine AS q
    SET result_payload = c.new_payload,
        result_digest = sha256(c.new_payload)
    FROM (
        SELECT r.task_id, r.result_digest AS old_digest,
               convert_to(
                   (horsies_stored_document_keys_renamed(
                       horsies_stored_code_tags_renamed(convert_from(r.result_payload, 'UTF8'))
                   )).renamed,
                   'UTF8'
               ) AS new_payload
        FROM horsies_run_phase2_quarantine AS r
    ) AS c
    WHERE q.task_id = c.task_id
      AND q.result_payload <> c.new_payload
    RETURNING q.task_id, c.old_digest, q.result_digest AS new_digest
)
UPDATE horsies_run_phase2_pending AS p
SET result_digest = rewritten.new_digest
FROM rewritten
WHERE p.quarantine_task_id = rewritten.task_id
  AND p.result_digest = rewritten.old_digest;

------------------------------------------------------------------------------------------------------------------------
-- Stored built-in codes: the end check
------------------------------------------------------------------------------------------------------------------------

-- No place that this migration rewrites holds a renamed code by its old text. The match of a code object allows white
-- space between its parts, so it also finds an object that a writer wrote in another form, which the rewrite left;
-- then the migration fails (fails closed) with each place and its row count.
DO $stored_code_end_check$
DECLARE
    v_object text;
    v_quoted text;
    v_left text;
BEGIN
    SELECT '\{\s*"__builtin_task_code__"\s*:\s*"(' || string_agg(r.old_code, '|') || ')"',
           '"(' || string_agg(r.old_code, '|') || ')"'
    INTO v_object, v_quoted
    FROM horsies_stored_code_renames() AS r;
    SELECT string_agg(format('%s (%s rows)', l.place, l.row_count), '; ' ORDER BY l.place COLLATE "C")
    INTO v_left
    FROM (
        SELECT 'horsies_runs.result' AS place, count(*) AS row_count FROM horsies_runs WHERE result ~ v_object
        UNION ALL
        SELECT 'horsies_runs.error', count(*) FROM horsies_runs WHERE error ~ v_object
        UNION ALL
        SELECT 'horsies_graph_nodes.result', count(*) FROM horsies_graph_nodes WHERE result ~ v_object
        UNION ALL
        SELECT 'horsies_graph_nodes.task_options', count(*)
        FROM horsies_graph_nodes AS n
        WHERE n.task_options ~ v_quoted
          AND EXISTS (
              SELECT 1
              FROM json_array_elements(
                  CASE
                      WHEN json_typeof(n.task_options::json -> 'retry_policy' -> 'retry_for') = 'array'
                          THEN n.task_options::json -> 'retry_policy' -> 'retry_for'
                  END
              ) AS e(value)
              JOIN horsies_stored_code_renames() AS r ON to_json(r.old_code)::text = e.value::text
          )
        UNION ALL
        SELECT 'horsies_run_phase2_quarantine.result_payload', count(*)
        FROM horsies_run_phase2_quarantine
        WHERE convert_from(result_payload, 'UTF8') ~ v_object
    ) AS l
    WHERE l.row_count > 0;
    IF v_left IS NOT NULL THEN
        RAISE EXCEPTION 'a stored built-in code with its old text is left after the code rewrite: %', v_left
            USING ERRCODE = 'data_exception';
    END IF;
END
$stored_code_end_check$;

------------------------------------------------------------------------------------------------------------------------
-- Stored keys: the end check
------------------------------------------------------------------------------------------------------------------------

-- No place that this migration rewrites holds a renamed key by its old text: the key rewrite run again changes
-- nothing and reads every text, and no old engine key opens a member, with white space allowed (a user key cannot
-- start with __h_). Else the migration fails (fails closed) with each place and its row count.
DO $stored_key_end_check$
DECLARE
    v_engine_key text := horsies_stored_old_engine_key_pattern();
    v_left text;
BEGIN
    SELECT string_agg(format('%s (%s rows)', l.place, l.row_count), '; ' ORDER BY l.place COLLATE "C")
    INTO v_left
    FROM (
        SELECT 'horsies_runs.result' AS place, count(*) AS row_count
        FROM horsies_runs AS r, horsies_stored_document_keys_renamed(r.result) AS k
        WHERE r.result ~ v_engine_key OR k.form_broken OR k.renamed <> r.result
        UNION ALL
        SELECT 'horsies_runs.error', count(*)
        FROM horsies_runs AS r, horsies_stored_error_keys_renamed(r.error) AS k
        WHERE r.error ~ v_engine_key OR k.form_broken OR k.renamed <> r.error
        UNION ALL
        SELECT 'horsies_graph_nodes.result', count(*)
        FROM horsies_graph_nodes AS n, horsies_stored_document_keys_renamed(n.result) AS k
        WHERE n.result ~ v_engine_key OR k.form_broken OR k.renamed <> n.result
        UNION ALL
        SELECT 'horsies_run_phase2_quarantine.result_payload', count(*)
        FROM horsies_run_phase2_quarantine AS q,
             convert_from(q.result_payload, 'UTF8') AS t(payload),
             horsies_stored_document_keys_renamed(t.payload) AS k
        WHERE t.payload ~ v_engine_key OR k.form_broken OR k.renamed <> t.payload
    ) AS l
    WHERE l.row_count > 0;
    IF v_left IS NOT NULL THEN
        RAISE EXCEPTION 'a stored key with its old text is left after the key rewrite: %', v_left
            USING ERRCODE = 'data_exception';
    END IF;
END
$stored_key_end_check$;

DROP FUNCTION horsies_stored_retry_codes_renamed(text, text);
DROP FUNCTION horsies_stored_code_tags_renamed(text);
DROP FUNCTION horsies_stored_code_renames();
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

------------------------------------------------------------------------------------------------------------------------
-- Functions created again
------------------------------------------------------------------------------------------------------------------------

-- BEGIN FUNCTIONS made by tools/run-tables-migration/generate.py

-- horsies_abandon_nodes_of_paused_workflows: newest text core/baseline/0003_interim_functions.sql:69
CREATE OR REPLACE FUNCTION horsies_abandon_nodes_of_paused_workflows(p_workflow_ids uuid[]) RETURNS SETOF horsies_terminalization_outcome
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
        v_terminal_at, 'PAUSE_ABANDON_WORKFLOW'::text,
        t.status::text, t.claimed_by_worker_id::varchar, t.claimed_at,
        NULL::text, NULL::jsonb
    FROM horsies_tasks t
    WHERE t.id = ANY(v_ids);

    -- The batch move stage (0006_history_functions.sql) at the same
    -- terminal time.
    PERFORM horsies_move_tasks_to_history(
        v_ids, 'CANCELLED', 'PAUSE_ABANDON_WORKFLOW', v_terminal_at,
        NULL, 'TASK_CANCELLED', 'Workflow paused before task start'
    );
END
$$;

-- horsies_abandon_owned_node: newest text core/baseline/0003_interim_functions.sql:122
CREATE OR REPLACE FUNCTION horsies_abandon_owned_node(p_task_id uuid, p_worker_id text, p_claimed_at timestamp with time zone) RETURNS SETOF horsies_terminalization_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_task horsies_tasks;
    v_terminal_at timestamptz;
    v_workflow_id uuid;
    v_workflow_status text;
BEGIN
    IF p_claimed_at IS NULL THEN
        RAISE EXCEPTION 'claim generation must be non-NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The workflow row first, in the workflow-then-task lock order. The
    -- caller read PAUSED before this call; a resume that committed since
    -- then shows here, and its status update waits for this lock.
    SELECT w.id, w.status
    INTO v_workflow_id, v_workflow_status
    FROM horsies_graph_nodes wt
    JOIN horsies_runs w ON w.id = wt.run_id
    WHERE wt.task_id = p_task_id
    ORDER BY w.id
    LIMIT 1
    FOR SHARE OF w;
    PERFORM pg_advisory_xact_lock(
        hashtextextended(p_task_id::text, 731)
    );
    -- The whole locked row: the move takes it as read here.
    SELECT t.*
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
      AND t.status = 'CLAIMED'
      AND t.claimed_by_worker_id = CAST(p_worker_id AS VARCHAR)
      AND t.claimed_at = p_claimed_at
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT * FROM horsies_terminalization_miss(
            p_task_id, 'PAUSE_ABANDON_CLAIM', 'OWNER_AND_GENERATION',
            p_worker_id, p_claimed_at
        );
        RETURN;
    END IF;

    -- Fence classified before guard: the claim is this caller's, and the
    -- workflow is no longer paused, so the task is runnable again.
    IF v_workflow_id IS NOT NULL AND v_workflow_status <> 'PAUSED' THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text,
            NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id, v_task.claimed_at,
            'WORKFLOW_STATUS'::text,
            jsonb_build_object(
                'workflow_id', v_workflow_id::text,
                'workflow_status', v_workflow_status
            );
        RETURN;
    END IF;

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_task, 'CANCELLED', 'PAUSE_ABANDON_CLAIM', v_terminal_at,
        NULL, 'TASK_CANCELLED', 'Workflow paused before task start'
    );
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text,
        v_terminal_at, 'PAUSE_ABANDON_CLAIM'::text,
        v_task.status::text, v_task.claimed_by_worker_id, v_task.claimed_at,
        NULL::text, NULL::jsonb;
END
$$;

-- horsies_abandon_owned_nodes: newest text core/baseline/0003_interim_functions.sql:194
CREATE OR REPLACE FUNCTION horsies_abandon_owned_nodes(p_ids uuid[], p_claimed_ats timestamp with time zone[], p_worker_id text) RETURNS SETOF horsies_terminalization_outcome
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

    -- Linked workflow rows first, in sorted id order.
    PERFORM 1 FROM (
        SELECT w.id FROM horsies_runs w
        WHERE w.id IN (
            SELECT wt.run_id FROM horsies_graph_nodes wt
            WHERE wt.task_id = ANY(p_ids)
        )
        ORDER BY w.id
        FOR SHARE
    ) locked_workflows;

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
      AND t.claimed_at = input.expected_claimed_at
      AND NOT EXISTS (
          SELECT 1
          FROM horsies_graph_nodes wt
          JOIN horsies_runs w ON w.id = wt.run_id
          WHERE wt.task_id = t.id
            AND w.status <> 'PAUSED'
      );

    -- Fence classified before guard: claim-matched rows whose workflow
    -- is no longer PAUSED are refused with the workflow's evidence.
    SELECT COALESCE(array_agg(input.task_id), '{}') INTO v_refused_ids
    FROM unnest(p_ids, p_claimed_ats)
        AS input(task_id, expected_claimed_at)
    JOIN horsies_tasks t ON t.id = input.task_id
    WHERE t.status = 'CLAIMED'
      AND t.claimed_by_worker_id = CAST(p_worker_id AS VARCHAR)
      AND t.claimed_at = input.expected_claimed_at
      AND NOT (t.id = ANY(v_applied_ids));

    RETURN QUERY
    SELECT t.id, input.ordinality, 'SOURCE_STATE_CONFLICT'::text,
           NULL::timestamptz, NULL::text,
           t.status::text, t.claimed_by_worker_id::varchar, t.claimed_at,
           'WORKFLOW_STATUS'::text,
           jsonb_build_object(
               'workflow_id', moved_on.run_id::text,
               'workflow_status', moved_on.workflow_status
           )
    FROM horsies_tasks t
    JOIN unnest(p_ids) WITH ORDINALITY AS input(task_id, ordinality)
        ON input.task_id = t.id
    CROSS JOIN LATERAL (
        SELECT w.id AS run_id, w.status AS workflow_status
        FROM horsies_graph_nodes wt
        JOIN horsies_runs w ON w.id = wt.run_id
        WHERE wt.task_id = t.id
          AND w.status <> 'PAUSED'
        ORDER BY w.id
        LIMIT 1
    ) moved_on
    WHERE t.id = ANY(v_refused_ids);

    IF cardinality(v_applied_ids) > 0 THEN

    v_terminal_at := NOW();
    -- Outcome rows stream from the locked live rows before the move
    -- stage deletes them: reading them back through the partitioned
    -- parent by task id would be the rejected fan-out mechanism.
    -- RETURN QUERY materializes immediately; it does not end the
    -- function.
    RETURN QUERY SELECT
        t.id, input.ordinality, 'APPLIED'::text,
        v_terminal_at, 'PAUSE_ABANDON_CLAIM_BATCH'::text,
        t.status::text, t.claimed_by_worker_id::varchar, t.claimed_at,
        NULL::text, NULL::jsonb
    FROM horsies_tasks t
    JOIN unnest(p_ids) WITH ORDINALITY AS input(task_id, ordinality)
        ON input.task_id = t.id
    WHERE t.id = ANY(v_applied_ids);

    -- The batch move stage (0006_history_functions.sql) at the same
    -- terminal time.
    PERFORM horsies_move_tasks_to_history(
        v_applied_ids, 'CANCELLED', 'PAUSE_ABANDON_CLAIM_BATCH', v_terminal_at,
        NULL, 'TASK_CANCELLED', 'Workflow paused before task start'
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
        input.task_id, 'PAUSE_ABANDON_CLAIM_BATCH', 'OWNER_AND_GENERATION',
        p_worker_id, input.expected_claimed_at
    ) m
    WHERE NOT (input.task_id = ANY(v_applied_ids))
      AND NOT (input.task_id = ANY(v_refused_ids));
END
$$;

-- horsies_cancel_nodes_of_cancelled_workflow: newest text core/baseline/0003_interim_functions.sql:341
CREATE OR REPLACE FUNCTION horsies_cancel_nodes_of_cancelled_workflow(p_workflow_ids uuid[]) RETURNS SETOF horsies_terminalization_outcome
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
        v_terminal_at, 'WORKFLOW_CANCEL_WORKFLOW'::text,
        t.status::text, t.claimed_by_worker_id::varchar, t.claimed_at,
        NULL::text, NULL::jsonb
    FROM horsies_tasks t
    WHERE t.id = ANY(v_ids);

    -- The batch move stage (0006_history_functions.sql) at the same
    -- terminal time.
    PERFORM horsies_move_tasks_to_history(
        v_ids, 'CANCELLED', 'WORKFLOW_CANCEL_WORKFLOW', v_terminal_at,
        NULL, NULL, NULL
    );
END
$$;

-- horsies_find_non_runnable_workflow_tasks: newest text core/baseline/0003_interim_functions.sql:698
CREATE OR REPLACE FUNCTION horsies_find_non_runnable_workflow_tasks(p_task_ids uuid[]) RETURNS TABLE(id uuid, status character varying)
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
BEGIN
    RETURN QUERY
    WITH claimed_nodes AS MATERIALIZED (
        SELECT t.id, wt.run_id
        FROM horsies_tasks t
        JOIN horsies_graph_nodes wt ON wt.task_id = t.id
        WHERE t.id = ANY(p_task_ids)
    )
    SELECT n.id, w.status::character varying
    FROM claimed_nodes n
    JOIN LATERAL (
        SELECT workflow.status
        FROM horsies_runs workflow
        WHERE workflow.id = n.run_id
        -- Keep each workflow lookup tied to its claimed node before the
        -- status filter.
        OFFSET 0
    ) w ON w.status IN ('PAUSED', 'CANCELLED')
    WHERE EXISTS (
        SELECT 1 FROM horsies_runs guard_workflow
        WHERE guard_workflow.status IN ('PAUSED', 'CANCELLED')
    );
END
$$;

-- horsies_phase2_consume: newest text core/baseline/0003_interim_functions.sql:886
CREATE OR REPLACE FUNCTION horsies_phase2_consume(p_task_id uuid, p_terminal_node_status text) RETURNS horsies_phase2_disposition
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
DECLARE
    v_pending horsies_run_phase2_pending%ROWTYPE;
    v_wf record;
    v_node record;
    v_payload bytea;
    v_digest bytea;
    v_version smallint;
    v_envelope_version smallint;
    v_source_task uuid;
    v_cas_won boolean;
BEGIN
    IF p_terminal_node_status IS NULL OR p_terminal_node_status NOT IN ('COMPLETED', 'FAILED') THEN
        RAISE EXCEPTION
            'terminal node status must be COMPLETED or FAILED'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT * INTO v_pending
    FROM horsies_run_phase2_pending
    WHERE task_id = p_task_id;

    IF NOT FOUND THEN
        -- Idempotent replay after an uncertain commit: the first commit
        -- deleted pending. Classify from the node the task backs.
        SELECT wt.id, wt.run_id, wt.node_index, wt.status
        INTO v_node
        FROM horsies_graph_nodes wt
        WHERE wt.task_id = p_task_id
        ORDER BY wt.id
        LIMIT 1;
        IF NOT FOUND THEN
            RETURN ROW('PENDING_ABSENT', NULL, NULL, NULL, NULL, NULL,
                       NULL, NULL, NULL,
                       'no pending row and no node linkage')
                ::horsies_phase2_disposition;
        END IF;
        SELECT w.status, w.depth, w.root_run_id, w.on_error
        INTO v_wf
        FROM horsies_runs w
        WHERE w.id = v_node.run_id;
        IF v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED')
        THEN
            RETURN ROW('ALREADY_APPLIED', v_node.run_id, v_node.id,
                       v_node.node_index, v_wf.status, v_wf.depth,
                       v_wf.root_run_id, v_wf.on_error,
                       v_node.status, NULL)
                ::horsies_phase2_disposition;
        END IF;
        RETURN ROW('PENDING_ABSENT', v_node.run_id, v_node.id,
                   v_node.node_index, v_wf.status, v_wf.depth,
                   v_wf.root_run_id, v_wf.on_error,
                   v_node.status,
                   'no pending row; node not terminal')
            ::horsies_phase2_disposition;
    END IF;

    -- Lock order: workflow row first, node row second, pending third.
    SELECT w.status, w.depth, w.root_run_id, w.on_error
    INTO v_wf
    FROM horsies_runs w
    WHERE w.id = v_pending.run_id
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN ROW('SOURCE_STATE_CONFLICT', v_pending.run_id,
                   v_pending.graph_node_row_id, NULL, NULL, NULL,
                   NULL, NULL, NULL,
                   'workflow row absent while pending exists')
            ::horsies_phase2_disposition;
    END IF;

    SELECT wt.id, wt.run_id, wt.node_index, wt.status
    INTO v_node
    FROM horsies_graph_nodes wt
    WHERE wt.id = v_pending.graph_node_row_id
      AND wt.run_id = v_pending.run_id
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN ROW('SOURCE_STATE_CONFLICT', v_pending.run_id,
                   v_pending.graph_node_row_id, NULL, v_wf.status,
                   v_wf.depth, v_wf.root_run_id, v_wf.on_error,
                   NULL,
                   'node row absent while pending exists')
            ::horsies_phase2_disposition;
    END IF;

    PERFORM 1 FROM horsies_run_phase2_pending
    WHERE task_id = p_task_id
    FOR UPDATE;

    IF v_wf.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN
        DELETE FROM horsies_run_phase2_pending WHERE task_id = p_task_id;
        IF v_pending.recovery_source = 'QUARANTINE' THEN
            DELETE FROM horsies_run_phase2_quarantine
            WHERE task_id = v_pending.quarantine_task_id;
        END IF;
        RETURN ROW('SUPERSEDED_BY_WORKFLOW_TERMINAL',
                   v_pending.run_id, v_node.id, v_node.node_index,
                   v_wf.status, v_wf.depth, v_wf.root_run_id,
                   v_wf.on_error, v_node.status, NULL)
            ::horsies_phase2_disposition;
    END IF;

    IF v_pending.recovery_source = 'HISTORY' THEN
        -- One-leaf parent probe, NOT the rejected fan-out: the locator
        -- supplies both partition keys, so LIST (class) and RANGE
        -- (anchor) prune to exactly one leaf at plan time. The rejected
        -- mechanism carried a task-id predicate alone and planned every
        -- leaf; this read exists because the locator makes pruning
        -- possible.
        SELECT h.task_id, h.result_payload, h.result_digest,
               h.history_schema_version, h.result_envelope_version
        INTO v_source_task, v_payload, v_digest, v_version, v_envelope_version
        FROM horsies_task_history h
        WHERE h.retention_class_key = v_pending.history_class
          AND h.terminal_at = v_pending.history_anchor
          AND h.task_id = p_task_id;
        IF NOT FOUND THEN
            RETURN ROW('SOURCE_ABSENT', v_pending.run_id, v_node.id,
                       v_node.node_index, v_wf.status, v_wf.depth,
                       v_wf.root_run_id, v_wf.on_error, v_node.status,
                       'history row absent at locator')
                ::horsies_phase2_disposition;
        END IF;
    ELSE
        SELECT q.task_id, q.result_payload, q.result_digest,
               q.history_schema_version, q.result_envelope_version
        INTO v_source_task, v_payload, v_digest, v_version, v_envelope_version
        FROM horsies_run_phase2_quarantine q
        WHERE q.task_id = v_pending.quarantine_task_id;
        IF NOT FOUND THEN
            RETURN ROW('SOURCE_ABSENT', v_pending.run_id, v_node.id,
                       v_node.node_index, v_wf.status, v_wf.depth,
                       v_wf.root_run_id, v_wf.on_error, v_node.status,
                       'quarantine row absent at locator')
                ::horsies_phase2_disposition;
        END IF;
    END IF;

    IF v_source_task <> p_task_id THEN
        RETURN ROW('SOURCE_STATE_CONFLICT', v_pending.run_id,
                   v_node.id, v_node.node_index, v_wf.status, v_wf.depth,
                   v_wf.root_run_id, v_wf.on_error, v_node.status,
                   'source row carries a different task identity')
            ::horsies_phase2_disposition;
    END IF;
    IF v_version IS DISTINCT FROM v_pending.history_schema_version
       OR v_version <> 1 THEN
        RETURN ROW('SOURCE_VERSION_CONFLICT', v_pending.run_id,
                   v_node.id, v_node.node_index, v_wf.status, v_wf.depth,
                   v_wf.root_run_id, v_wf.on_error, v_node.status,
                   'source schema version disagrees with locator')
            ::horsies_phase2_disposition;
    END IF;
    -- Result envelope version 1 is the only format this reader knows; the source keeps its row, and the recovery
    -- pass records SOURCE_VERSION_CONFLICT as the failure class, as for an unknown history schema version.
    IF v_envelope_version <> 1 THEN
        RETURN ROW('SOURCE_VERSION_CONFLICT', v_pending.run_id,
                   v_node.id, v_node.node_index, v_wf.status, v_wf.depth,
                   v_wf.root_run_id, v_wf.on_error, v_node.status,
                   format('source result envelope version %s is not known to this reader',
                          v_envelope_version))
            ::horsies_phase2_disposition;
    END IF;
    IF v_digest IS DISTINCT FROM v_pending.result_digest
       OR v_payload IS NULL
       OR sha256(v_payload) <> v_pending.result_digest THEN
        RETURN ROW('SOURCE_DIGEST_MISMATCH', v_pending.run_id,
                   v_node.id, v_node.node_index, v_wf.status, v_wf.depth,
                   v_wf.root_run_id, v_wf.on_error, v_node.status,
                   'result digest disagrees with locator or payload')
            ::horsies_phase2_disposition;
    END IF;

    UPDATE horsies_graph_nodes wt
    SET status = p_terminal_node_status,
        result = convert_from(v_payload, 'UTF8'),
        completed_at = NOW()
    WHERE wt.id = v_node.id
      AND wt.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
    v_cas_won := FOUND;

    DELETE FROM horsies_run_phase2_pending WHERE task_id = p_task_id;
    IF v_pending.recovery_source = 'QUARANTINE' THEN
        DELETE FROM horsies_run_phase2_quarantine
        WHERE task_id = v_pending.quarantine_task_id;
    END IF;

    IF v_cas_won THEN
        RETURN ROW('APPLIED_TO_NODE', v_pending.run_id, v_node.id,
                   v_node.node_index, v_wf.status, v_wf.depth,
                   v_wf.root_run_id, v_wf.on_error,
                   p_terminal_node_status, NULL)
            ::horsies_phase2_disposition;
    END IF;
    RETURN ROW('ALREADY_APPLIED', v_pending.run_id, v_node.id,
               v_node.node_index, v_wf.status, v_wf.depth,
               v_wf.root_run_id, v_wf.on_error, v_node.status, NULL)
        ::horsies_phase2_disposition;
END
$$;

-- horsies_phase2_quarantine_one: newest text core/baseline/0003_interim_functions.sql:1091
CREATE OR REPLACE FUNCTION horsies_phase2_quarantine_one(p_task_id uuid) RETURNS horsies_phase2_quarantine_verdict
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_pending horsies_run_phase2_pending%ROWTYPE;
    v_hist record;
    v_copy record;
BEGIN
    -- The only lock this function takes: the pending row. Single-tier;
    -- consumption acquiring workflow -> node -> pending can wait on it
    -- but no cycle can form because nothing else is held here.
    SELECT * INTO v_pending
    FROM horsies_run_phase2_pending
    WHERE task_id = p_task_id
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN ROW('PENDING_GONE', 'no pending row; locator drained')
            ::horsies_phase2_quarantine_verdict;
    END IF;
    IF v_pending.recovery_source <> 'HISTORY' THEN
        RETURN ROW('ALREADY_QUARANTINED',
                   'pending already repointed at quarantine')
            ::horsies_phase2_quarantine_verdict;
    END IF;

    PERFORM 1
    FROM horsies_graph_nodes wt
    WHERE wt.id = v_pending.graph_node_row_id
      AND wt.run_id = v_pending.run_id;
    IF NOT FOUND THEN
        RETURN ROW('NODE_ROW_ABSENT',
                   'node row absent while pending exists')
            ::horsies_phase2_quarantine_verdict;
    END IF;

    -- One-leaf parent probe, NOT the rejected fan-out: the locator
    -- supplies both partition keys, so LIST (class) and RANGE (anchor)
    -- prune to exactly one leaf at plan time.
    SELECT h.task_id, h.terminalization_kind,
           h.terminal_at, h.history_schema_version,
           h.result_envelope_version, h.result_payload, h.result_digest
    INTO v_hist
    FROM horsies_task_history h
    WHERE h.retention_class_key = v_pending.history_class
      AND h.terminal_at = v_pending.history_anchor
      AND h.task_id = p_task_id;
    IF NOT FOUND THEN
        RETURN ROW('SOURCE_ABSENT', 'history row absent at locator')
            ::horsies_phase2_quarantine_verdict;
    END IF;

    BEGIN
        INSERT INTO horsies_run_phase2_quarantine (
            task_id, run_id, graph_node_row_id,
            terminalization_kind, terminal_at,
            retention_class_key,
            history_schema_version, result_envelope_version,
            result_payload, result_digest,
            quarantined_at, task_origin
        ) VALUES (
            v_hist.task_id, v_pending.run_id,
            v_pending.graph_node_row_id,
            v_hist.terminalization_kind, v_hist.terminal_at,
            v_pending.history_class,
            v_hist.history_schema_version, v_hist.result_envelope_version,
            v_hist.result_payload, v_hist.result_digest,
            statement_timestamp(), 'GRAPH_NODE'
        );

        -- Verification on the copy itself: read the row back and hold
        -- it against the pending locator, so a projection defect is a
        -- refusal, not a corrupt quarantine row.
        SELECT q.task_id, q.result_payload, q.result_digest,
               q.history_schema_version, q.result_envelope_version
        INTO STRICT v_copy
        FROM horsies_run_phase2_quarantine q
        WHERE q.task_id = p_task_id;
        IF v_copy.task_id IS DISTINCT FROM p_task_id
           OR v_copy.result_digest IS DISTINCT FROM v_pending.result_digest
           OR v_copy.result_payload IS NULL
           OR sha256(v_copy.result_payload) <> v_copy.result_digest
           OR v_copy.history_schema_version
              IS DISTINCT FROM v_pending.history_schema_version
        THEN
            RAISE EXCEPTION 'quarantine copy disagrees with locator'
                USING ERRCODE = 'HQ001';
        END IF;
        -- Result envelope version 1 is the only format this reader knows: a copy of another version is refused
        -- like a copy whose history schema version disagrees.
        IF v_copy.result_envelope_version <> 1 THEN
            RAISE EXCEPTION
                'quarantine source result envelope version % is not known to this reader',
                v_copy.result_envelope_version
                USING ERRCODE = 'HQ001';
        END IF;
    EXCEPTION
        WHEN SQLSTATE 'HQ001' OR unique_violation OR not_null_violation
             OR check_violation THEN
            -- The sub-transaction rolls the copy back; pending keeps its
            -- history locator and the leaf stays pinned.
            RETURN ROW('COPY_VERIFICATION_FAILED', SQLERRM)
                ::horsies_phase2_quarantine_verdict;
    END;

    UPDATE horsies_run_phase2_pending
    SET recovery_source = 'QUARANTINE',
        quarantine_task_id = p_task_id,
        history_class = NULL,
        history_anchor = NULL
    WHERE task_id = p_task_id;

    RETURN ROW('REPOINTED', NULL)::horsies_phase2_quarantine_verdict;
END
$$;

-- horsies_node_has_dependents: newest text core/baseline/0004_lifecycle_functions.sql:1079
CREATE OR REPLACE FUNCTION horsies_node_has_dependents(p_task_id uuid) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (
        SELECT 1
        FROM horsies_graph_nodes n
        JOIN horsies_graph_nodes d ON d.run_id = n.run_id
        WHERE n.task_id = p_task_id
          AND n.node_index = ANY (d.dependencies)
    )
$$;

-- horsies_node_downstream_subworkflow: newest text core/baseline/0004_lifecycle_functions.sql:1098
CREATE OR REPLACE FUNCTION horsies_node_downstream_subworkflow(p_task_id uuid) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT n.downstream_child_graph::text
    FROM horsies_graph_nodes n
    WHERE n.task_id = p_task_id
$$;

-- horsies_requeue_stale_claims: newest text core/baseline/0004_lifecycle_functions.sql:2308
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
                      NOT t.is_workflow_task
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
                      NOT t.is_workflow_task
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

-- horsies_cancel_owned_orphan: newest text core/baseline/0004_lifecycle_functions.sql:2810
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
       AND v_task.is_workflow_task THEN
        IF v_capture.node_status IS NULL THEN
            v_terminal_at := NOW();
            PERFORM horsies_move_task_to_history(
                v_task, 'CANCELLED', 'CANCEL_ORPHAN', v_terminal_at,
                NULL, 'WORKFLOW_CHECK_FAILED',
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

-- horsies_cancel_orphaned_tasks: newest text core/baseline/0004_lifecycle_functions.sql:2912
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
        WHERE t.is_workflow_task = TRUE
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
            WHERE t.is_workflow_task = TRUE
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
            WHERE t.is_workflow_task = TRUE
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
              AND t.is_workflow_task = TRUE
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
        NULL, 'WORKFLOW_CHECK_FAILED',
        'Workflow task orphaned: no live workflow_task linkage'
    );
END
$$;

-- horsies_workflow_task_input: newest text core/baseline/0005_workflow_functions.sql:407
CREATE OR REPLACE FUNCTION horsies_workflow_task_input(p_node horsies_graph_nodes) RETURNS text
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_members text[] := ARRAY[]::text[];
    v_member text;
    v_static text := btrim(p_node.input, E' \t\n\r');
    v_body text := '';
BEGIN
    IF p_node.args_from IS NOT NULL THEN
        SELECT coalesce(array_agg(
            to_json(a.entry_key)::text
            || ':{"__h_taskresult_envelope__":true,"source_task_name":' || to_json(s.task_name)::text
            || ',"source_definition_key":' || coalesce(to_json(s.child_builder_name)::text, 'null')
            || ',"inner":' || horsies_workflow_source_value(s.status, s.result, s.node_index, s.node_id, s.task_name)
            || '}'
            ORDER BY a.entry_position
        ), ARRAY[]::text[])
        INTO v_members
        FROM horsies_workflow_args_from_entries(p_node.args_from) AS a
        -- One point read per key on (workflow_id, task_index): LATERAL keeps the plan a parameterized index probe
        -- whatever the statistics say, so a large workflow is never read whole per minted node.
        CROSS JOIN LATERAL (
            SELECT src.task_name, src.child_builder_name, src.status, src.result, src.node_index, src.node_id
            FROM horsies_graph_nodes src
            WHERE src.run_id = p_node.run_id
              AND src.node_index = horsies_workflow_args_from_index(a.entry_value)
              AND src.status IN ('COMPLETED', 'FAILED', 'SKIPPED')
        ) AS s;
    END IF;

    IF p_node.context_from IS NOT NULL THEN
        SELECT '"__h_graph_context__":{"run_id":' || to_json(p_node.run_id::text)::text
            || ',"node_index":' || p_node.node_index
            || ',"task_name":' || to_json(p_node.task_name)::text
            || ',"results_by_id":{' || coalesce(string_agg(
                to_json(s.node_id)::text || ':'
                || horsies_workflow_source_value(s.status, s.result, s.node_index, s.node_id, s.task_name),
                ',' ORDER BY s.node_index) FILTER (WHERE s.status IN ('COMPLETED', 'FAILED', 'SKIPPED')), '')
            || '},"task_name_by_id":{' || coalesce(string_agg(
                to_json(s.node_id)::text || ':' || to_json(s.task_name)::text,
                ',' ORDER BY s.node_index) FILTER (WHERE s.status IN ('COMPLETED', 'FAILED', 'SKIPPED')), '')
            || '},"definition_key_by_id":{' || coalesce(string_agg(
                to_json(s.node_id)::text || ':' || coalesce(to_json(s.child_builder_name)::text, 'null'),
                ',' ORDER BY s.node_index) FILTER (WHERE s.status IN ('COMPLETED', 'FAILED', 'SKIPPED')), '')
            || '},"summaries_by_id":{' || coalesce(string_agg(
                to_json(s.node_id)::text || ':' || to_json(s.child_run_summary)::text,
                ',' ORDER BY s.node_index) FILTER (WHERE s.node_kind = 'CHILD_GRAPH' AND s.child_run_summary IS NOT NULL), '')
            || '}}'
        INTO v_member
        FROM horsies_graph_nodes s
        WHERE s.run_id = p_node.run_id
          AND s.node_index = ANY(p_node.dependencies)
          AND s.node_id = ANY(p_node.context_from);
        v_members := v_members || v_member;
    END IF;

    v_members := v_members || (
        '"__h_graph_meta__":{"run_id":' || to_json(p_node.run_id::text)::text
        || ',"node_index":' || p_node.node_index
        || ',"task_name":' || to_json(p_node.task_name)::text || '}'
    );

    IF left(v_static, 1) = '{' THEN
        IF right(v_static, 1) <> '}' THEN
            RAISE EXCEPTION 'workflow % node % input starts an object and does not end it', p_node.run_id,
                p_node.node_index USING ERRCODE = 'data_corrupted';
        END IF;
        v_body := btrim(substr(v_static, 2, length(v_static) - 2), E' \t\n\r');
    END IF;
    RETURN '{' || v_body || CASE WHEN v_body = '' THEN '' ELSE ',' END || array_to_string(v_members, ',') || '}';
END;
$$;

-- horsies_workflow_node_tasks_insert: newest text core/baseline/0005_workflow_functions.sql:504
CREATE OR REPLACE FUNCTION horsies_workflow_node_tasks_insert(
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
               horsies_workflow_task_input(n) AS input,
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
            array_fill(TRUE, ARRAY[b.row_count]), array_fill(NULL::smallint, ARRAY[b.row_count]),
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

-- horsies_workflow_move_descendants: newest text core/baseline/0005_workflow_functions.sql:1050
CREATE OR REPLACE FUNCTION horsies_workflow_move_descendants(p_workflow_id uuid, p_from_status text, p_to_status text)
    RETURNS uuid[]
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_level uuid[] := ARRAY[p_workflow_id];
    v_next uuid[];
    v_all uuid[] := ARRAY[]::uuid[];
    v_levels integer := 0;
BEGIN
    PERFORM horsies_workflow_require(
        (p_from_status, p_to_status) IN (('ACTIVE', 'PAUSED'), ('PAUSED', 'ACTIVE')),
        format('descendant move %s to %s is not a workflow transition', p_from_status, p_to_status)
    );
    LOOP
        v_levels := v_levels + 1;
        IF v_levels > c_max_levels THEN
            RAISE EXCEPTION 'workflow % has descendants deeper than the depth limit', p_workflow_id
                USING ERRCODE = 'data_corrupted';
        END IF;
        WITH locked AS (
            SELECT w.id
            FROM horsies_runs w
            WHERE w.parent_run_id = ANY(v_level)
              AND w.status = p_from_status
            ORDER BY w.id
            FOR UPDATE
        ),
        moved AS (
            UPDATE horsies_runs w
            SET status = p_to_status, updated_at = now()
            FROM locked
            WHERE w.id = locked.id
              AND w.status = p_from_status
            RETURNING w.id
        )
        SELECT coalesce(array_agg(moved.id ORDER BY moved.id), ARRAY[]::uuid[]) INTO v_next FROM moved;
        EXIT WHEN cardinality(v_next) = 0;
        v_all := v_all || v_next;
        v_level := v_next;
    END LOOP;
    RETURN v_all;
END;
$$;

-- horsies_workflow_task_node_refusal: newest text core/baseline/0005_workflow_functions.sql:1205
CREATE OR REPLACE FUNCTION horsies_workflow_task_node_refusal(
    p_node horsies_graph_nodes, OUT error_code text, OUT message text
)
    LANGUAGE plpgsql STABLE
AS $$
DECLARE
    v_node text := 'task ' || p_node.node_index;
    v_input json;
    v_args_from json;
    v_static_keys text[] := ARRAY[]::text[];
    v_key text;
BEGIN
    IF p_node.node_kind = 'CHILD_GRAPH' THEN
        RETURN;
    END IF;
    message := horsies_workflow_task_options_refusal(p_node.task_options, p_node.node_index);
    IF message IS NOT NULL THEN
        error_code := 'WORKER_SERIALIZATION_ERROR';
        RETURN;
    END IF;
    -- horsies_workflow_options_json takes no empty text: an empty input stays NULL here and is refused.
    IF p_node.input <> '' THEN
        v_input := horsies_workflow_options_json(p_node.input);
    END IF;
    IF coalesce(json_typeof(v_input), 'null') = 'null' THEN
        error_code := 'WORKER_SERIALIZATION_ERROR';
        message := 'Corrupt kwargs JSON for ' || v_node;
        RETURN;
    END IF;
    IF jsonb_typeof(p_node.args_from) = 'string' THEN
        IF (p_node.args_from #>> '{}') <> '' THEN
            v_args_from := horsies_workflow_options_json(p_node.args_from #>> '{}');
        END IF;
        IF coalesce(json_typeof(v_args_from), 'null') = 'null' THEN
            error_code := 'WORKER_SERIALIZATION_ERROR';
            message := 'Corrupt args_from JSON for ' || v_node;
            RETURN;
        END IF;
    END IF;
    IF EXISTS (
        SELECT 1 FROM horsies_workflow_args_from_entries(p_node.args_from) AS e
        WHERE horsies_workflow_json_type_name(e.entry_value) <> 'int'
    ) THEN
        error_code := 'WORKER_SERIALIZATION_ERROR';
        message := 'args_from has non-int values for ' || v_node;
        RETURN;
    END IF;
    IF json_typeof(v_input) = 'object' THEN
        v_static_keys := ARRAY(SELECT json_object_keys(v_input));
    END IF;
    SELECT e.entry_key INTO v_key
    FROM horsies_workflow_args_from_entries(p_node.args_from) AS e
    WHERE e.entry_key = ANY(v_static_keys)
    ORDER BY e.entry_position
    LIMIT 1;
    IF v_key IS NOT NULL THEN
        error_code := 'RUN_ENQUEUE_FAILED';
        message := format('args_from key ''%s'' conflicts with static kwarg (%s)', v_key, v_node);
    END IF;
END;
$$;

-- horsies_workflow_unbuildable_nodes: newest text core/baseline/0005_workflow_functions.sql:1274
CREATE OR REPLACE FUNCTION horsies_workflow_unbuildable_nodes(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS TABLE (task_index integer, error_result text)
    LANGUAGE sql STABLE
AS $$
    SELECT n.node_index,
           horsies_task_error_envelope(
               CASE WHEN n.node_kind = 'CHILD_GRAPH' THEN 'CHILD_GRAPH_DEPTH_LIMIT_REACHED' ELSE r.error_code END,
               CASE
                   WHEN n.node_kind = 'CHILD_GRAPH' THEN format(
                       'Subworkflow not started: the child workflow would have depth %s, and the limit is 32 '
                       '(workflow %s:%s)', w.depth + 1, w.name, n.node_index)
                   ELSE r.message
               END,
               '{"run_id":' || to_json(p_workflow_id::text)::text || ',"node_index":' || n.node_index || '}',
               NULL, NULL
           )
    FROM horsies_graph_nodes n
    JOIN horsies_runs w ON w.id = n.run_id
    -- OFFSET 0 keeps the subquery apart, so the stored data are read once per node.
    CROSS JOIN LATERAL (
        SELECT refusal.error_code, refusal.message
        FROM horsies_workflow_task_node_refusal(n) AS refusal
        OFFSET 0
    ) AS r
    WHERE n.run_id = p_workflow_id
      AND n.node_index = ANY(p_task_indexes)
      AND n.status = 'ENQUEUED'
      AND ((n.node_kind = 'CHILD_GRAPH' AND w.depth >= 32) OR r.error_code IS NOT NULL)
    ORDER BY n.node_index
$$;

-- horsies_workflow_fail_unbuildable: newest text core/baseline/0005_workflow_functions.sql:1388
CREATE OR REPLACE FUNCTION horsies_workflow_fail_unbuildable(p_workflow_id uuid, p_task_indexes integer[], p_on_error text)
    RETURNS integer[]
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_failed integer[];
BEGIN
    WITH unbuildable AS (
        SELECT u.task_index, u.error_result
        FROM horsies_workflow_unbuildable_nodes(p_workflow_id, p_task_indexes) AS u
        ORDER BY u.task_index
        LIMIT CASE WHEN p_on_error = 'pause' THEN 1 END
    ),
    failed AS (
        UPDATE horsies_graph_nodes n
        SET status = 'FAILED', result = u.error_result, completed_at = now()
        FROM unbuildable u
        WHERE n.run_id = p_workflow_id AND n.node_index = u.task_index AND n.status = 'ENQUEUED'
        RETURNING n.node_index
    )
    SELECT coalesce(array_agg(failed.node_index ORDER BY failed.node_index), ARRAY[]::integer[])
    INTO v_failed FROM failed;
    RETURN v_failed;
END;
$$;

-- horsies_workflow_child_start_rows: newest text core/baseline/0005_workflow_functions.sql:1422
CREATE OR REPLACE FUNCTION horsies_workflow_child_start_rows(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE sql STABLE
AS $$
    SELECT 'CHILD_START'::text, NULL::text, p_workflow_id, w.name::text, NULL::text, NULL::uuid, NULL::text,
           n.node_index, n.input, n.args_from #>> '{}', n.child_workflow_name::text, n.child_builder_name::text,
           n.child_input_given::text, w.depth, coalesce(w.root_run_id, w.id),
           NULL::integer, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text
    FROM horsies_graph_nodes n
    JOIN horsies_runs w ON w.id = n.run_id
    WHERE n.run_id = p_workflow_id
      AND n.node_index = ANY(p_task_indexes)
      AND n.status = 'ENQUEUED'
      AND n.node_kind = 'CHILD_GRAPH'
      AND n.child_run_id IS NULL
    UNION ALL
    SELECT 'SOURCE'::text, NULL::text, p_workflow_id, NULL::text, NULL::text, NULL::uuid, NULL::text,
           n.node_index, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::integer, NULL::uuid,
           s.node_index, s.node_id::text, s.status::text, s.task_name::text, s.child_builder_name::text,
           s.result, s.child_run_summary
    FROM horsies_graph_nodes n
    JOIN horsies_graph_nodes s
      ON s.run_id = n.run_id
     AND s.node_index = ANY(n.dependencies)
     AND s.status IN ('COMPLETED', 'FAILED', 'SKIPPED')
    WHERE n.run_id = p_workflow_id
      AND n.node_index = ANY(p_task_indexes)
      AND n.status = 'ENQUEUED'
      AND n.node_kind = 'CHILD_GRAPH'
      AND n.child_run_id IS NULL
$$;

-- horsies_workflow_output_error_data: newest text core/baseline/0005_workflow_functions.sql:1558
CREATE OR REPLACE FUNCTION horsies_workflow_output_error_data(
    p_workflow_id uuid, p_node_id text, p_task_index integer, p_task_name text
) RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT '{"run_id":' || to_json(p_workflow_id::text)::text
        || ',"output_node_id":' || coalesce(to_json(p_node_id)::text, 'null')
        || ',"output_node_index":' || p_task_index
        || ',"output_task_name":' || to_json(p_task_name)::text || '}'
$$;

-- horsies_workflow_explicit_output: newest text core/baseline/0005_workflow_functions.sql:1578
CREATE OR REPLACE FUNCTION horsies_workflow_explicit_output(p_workflow_id uuid, p_output_task_index integer) RETURNS text
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_node record;
BEGIN
    SELECT n.node_id, n.task_name, n.status, n.result INTO v_node
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_workflow_id AND n.node_index = p_output_task_index;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'workflow % has output_task_index % and no node at that index',
            p_workflow_id, p_output_task_index USING ERRCODE = 'data_corrupted';
    END IF;
    CASE v_node.status
        WHEN 'SKIPPED' THEN
            RETURN horsies_task_error_envelope(
                'RUN_OUTPUT_SKIPPED',
                format('Workflow %s is COMPLETED and has no output: its output node %L is SKIPPED',
                       p_workflow_id, v_node.node_id),
                horsies_workflow_output_error_data(p_workflow_id, v_node.node_id, p_output_task_index, v_node.task_name),
                NULL, NULL
            );
        WHEN 'COMPLETED', 'FAILED' THEN
            IF v_node.result IS NOT NULL AND v_node.result <> '' THEN
                RETURN v_node.result;
            END IF;
            RETURN horsies_task_error_envelope(
                'RESULT_DESERIALIZATION_ERROR',
                format('Workflow %s is COMPLETED and its output node %L is %s with no stored result',
                       p_workflow_id, v_node.node_id, v_node.status),
                horsies_workflow_output_error_data(p_workflow_id, v_node.node_id, p_output_task_index, v_node.task_name),
                NULL, NULL
            );
        ELSE
            RAISE EXCEPTION 'workflow % output node % is % at completion', p_workflow_id, p_output_task_index,
                v_node.status USING ERRCODE = 'data_corrupted';
    END CASE;
END;
$$;

-- horsies_workflow_failure_error: newest text core/baseline/0005_workflow_functions.sql:1784
CREATE OR REPLACE FUNCTION horsies_workflow_failure_error(p_workflow_id uuid, p_success_policy jsonb) RETURNS text
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_cases jsonb := horsies_workflow_success_cases(p_workflow_id, p_success_policy);
    v_required jsonb;
    v_error text;
BEGIN
    IF v_cases IS NULL THEN
        SELECT horsies_workflow_err_slot(n.result) INTO v_error
        FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id AND n.status = 'FAILED'
        ORDER BY n.node_index
        LIMIT 1;
        RETURN v_error;
    END IF;
    SELECT coalesce(jsonb_agg(r.value), '[]'::jsonb) INTO v_required
    FROM jsonb_array_elements(v_cases) AS c(success_case)
    CROSS JOIN LATERAL jsonb_array_elements(c.success_case -> 'required_indices') AS r(value);
    SELECT horsies_workflow_err_slot(n.result) INTO v_error
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_workflow_id AND n.status = 'FAILED' AND v_required @> to_jsonb(n.node_index)
    ORDER BY n.node_index
    LIMIT 1;
    RETURN coalesce(
        v_error,
        horsies_task_error_object('RUN_SUCCESS_CASE_NOT_MET', 'No success case was satisfied', NULL)
    );
END;
$$;

-- horsies_workflow_promote_and_complete: newest text core/baseline/0005_workflow_functions.sql:1902
CREATE OR REPLACE FUNCTION horsies_workflow_promote_and_complete(p_workflow_id uuid, p_task_index integer, p_dependents text)
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    PERFORM horsies_workflow_require(p_dependents IN ('NONE', 'READ'), 'dependents must be NONE or READ');
    IF NOT EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE') THEN
        RETURN;
    END IF;
    IF p_dependents = 'READ' THEN
        RETURN QUERY SELECT * FROM horsies_workflow_promote(p_workflow_id, ARRAY[p_task_index], NULL, NULL);
    END IF;
    PERFORM horsies_workflow_try_complete(p_workflow_id);
END;
$$;

-- horsies_workflow_progress: newest text core/baseline/0005_workflow_functions.sql:1926
CREATE OR REPLACE FUNCTION horsies_workflow_progress(p_workflow_id uuid, p_task_index integer, p_dependents text)
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_node record;
BEGIN
    PERFORM horsies_workflow_require(p_dependents IN ('NONE', 'READ'), 'dependents must be NONE or READ');
    SELECT n.status, n.result INTO v_node
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index;
    IF v_node.status = 'FAILED'
       AND NOT horsies_workflow_record_failure(p_workflow_id, horsies_workflow_err_slot(v_node.result)) THEN
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_workflow_promote_and_complete(p_workflow_id, p_task_index, p_dependents);
END;
$$;

-- horsies_workflow_outcome_row: newest text core/baseline/0005_workflow_functions.sql:1950
CREATE OR REPLACE FUNCTION horsies_workflow_outcome_row(
    p_disposition text, p_workflow_id uuid, p_ended_check boolean, p_detail text
) RETURNS horsies_workflow_step_row
    LANGUAGE sql STABLE
AS $$
    SELECT ROW(
        'OUTCOME', p_disposition, p_workflow_id, NULL, w.status::text,
        CASE WHEN p_ended_check AND w.status IN ('COMPLETED', 'FAILED') AND w.parent_run_id IS NOT NULL
             THEN w.id END,
        p_detail,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    )::horsies_workflow_step_row
    FROM (SELECT 1) AS one
    LEFT JOIN horsies_runs w ON w.id = p_workflow_id
$$;

-- horsies_workflow_child_finish: newest text core/baseline/0005_workflow_functions.sql:2080
CREATE OR REPLACE FUNCTION horsies_workflow_child_finish(p_child_workflow_id uuid) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_child record;
    v_node record;
BEGIN
    SELECT w.status, w.parent_run_id, w.parent_node_index INTO v_child
    FROM horsies_runs w
    WHERE w.id = p_child_workflow_id;
    IF NOT FOUND THEN
        RETURN NEXT horsies_workflow_outcome_row('CHILD_ABSENT', p_child_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_child.parent_run_id IS NULL THEN
        RETURN NEXT horsies_workflow_outcome_row('NOT_A_CHILD', p_child_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_child.status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN
        RETURN NEXT horsies_workflow_outcome_row('CHILD_NOT_TERMINAL', p_child_workflow_id, FALSE, v_child.status);
        RETURN;
    END IF;
    PERFORM 1 FROM horsies_runs w WHERE w.id = v_child.parent_run_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NEXT horsies_workflow_outcome_row('PARENT_ABSENT', v_child.parent_run_id, FALSE, NULL);
        RETURN;
    END IF;
    SELECT * INTO v_node FROM horsies_workflow_child_node_result(p_child_workflow_id);
    UPDATE horsies_graph_nodes n
    SET status = v_node.node_status, result = v_node.node_result, child_run_summary = v_node.summary,
        completed_at = now()
    WHERE n.run_id = v_child.parent_run_id
      AND n.node_index = v_child.parent_node_index
      AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
    IF NOT FOUND THEN
        RETURN NEXT horsies_workflow_outcome_row('ALREADY_APPLIED', v_child.parent_run_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_node.node_status = 'FAILED'
       AND NOT horsies_workflow_record_failure(v_child.parent_run_id, v_node.failure_error) THEN
        RETURN NEXT horsies_workflow_outcome_row('APPLIED', v_child.parent_run_id, TRUE, NULL);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_workflow_promote_and_complete(
        v_child.parent_run_id, v_child.parent_node_index, 'READ'
    );
    RETURN NEXT horsies_workflow_outcome_row('APPLIED', v_child.parent_run_id, TRUE, NULL);
END;
$$;

-- horsies_workflow_phase2_source: newest text core/baseline/0005_workflow_functions.sql:2143
CREATE OR REPLACE FUNCTION horsies_workflow_phase2_source(
    p_pending horsies_run_phase2_pending, OUT failure text, OUT payload bytea
)
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_source record;
BEGIN
    IF p_pending.recovery_source = 'HISTORY' THEN
        SELECT h.task_id, h.result_payload AS payload, h.result_digest AS digest, h.history_schema_version AS version,
               h.result_envelope_version AS envelope_version
        INTO v_source
        FROM horsies_task_history h
        WHERE h.retention_class_key = p_pending.history_class
          AND h.terminal_at = p_pending.history_anchor
          AND h.task_id = p_pending.task_id;
    ELSE
        SELECT q.task_id, q.result_payload AS payload, q.result_digest AS digest, q.history_schema_version AS version,
               q.result_envelope_version AS envelope_version
        INTO v_source
        FROM horsies_run_phase2_quarantine q
        WHERE q.task_id = p_pending.quarantine_task_id;
    END IF;
    failure := CASE
        WHEN NOT FOUND THEN 'SOURCE_ABSENT'
        WHEN v_source.task_id <> p_pending.task_id THEN 'SOURCE_STATE_CONFLICT'
        WHEN v_source.version IS DISTINCT FROM p_pending.history_schema_version OR v_source.version <> 1
             OR v_source.envelope_version <> 1 THEN 'SOURCE_VERSION_CONFLICT'
        WHEN v_source.digest IS DISTINCT FROM p_pending.result_digest OR v_source.payload IS NULL
             OR sha256(v_source.payload) <> p_pending.result_digest THEN 'SOURCE_DIGEST_MISMATCH'
    END;
    payload := CASE WHEN failure IS NULL THEN v_source.payload END;
END;
$$;

-- horsies_workflow_node_finish: newest text core/baseline/0005_workflow_functions.sql:2284
CREATE OR REPLACE FUNCTION horsies_workflow_node_finish(p_task_id uuid, p_wake boolean, p_dependents text)
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_apply record;
    v_row horsies_workflow_step_row;
    v_owes_child_start boolean := FALSE;
BEGIN
    PERFORM horsies_workflow_require(p_task_id IS NOT NULL, 'task id must not be NULL');
    PERFORM horsies_workflow_require(p_dependents IN ('NONE', 'READ'), 'dependents must be NONE or READ');
    SELECT * INTO v_apply FROM horsies_workflow_node_apply(p_task_id, p_wake);
    IF v_apply.disposition <> 'APPLIED' THEN
        RETURN NEXT horsies_workflow_outcome_row(v_apply.disposition, v_apply.workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    FOR v_row IN SELECT * FROM horsies_workflow_progress(v_apply.workflow_id, v_apply.task_index, p_dependents) LOOP
        v_owes_child_start := v_owes_child_start OR v_row.row_kind = 'CHILD_START';
        RETURN NEXT v_row;
    END LOOP;
    IF v_owes_child_start AND EXISTS (
        SELECT 1 FROM horsies_graph_nodes n
        WHERE n.run_id = v_apply.workflow_id AND n.node_index = v_apply.task_index
          AND n.downstream_child_graph = 'NONE'
    ) THEN
        RAISE EXCEPTION 'workflow % node % has downstream_subworkflow NONE and its phase 2 owes a child start',
            v_apply.workflow_id, v_apply.task_index USING ERRCODE = 'data_corrupted';
    END IF;
    RETURN NEXT horsies_workflow_outcome_row('APPLIED', v_apply.workflow_id, TRUE, NULL);
END;
$$;

-- horsies_workflow_apply_recovery_limit: newest text core/baseline/0005_workflow_functions.sql:2329
CREATE OR REPLACE FUNCTION horsies_workflow_apply_recovery_limit(
    p_workflow_id uuid, p_task_index integer, p_limit_error text, p_limit_node_result text
) RETURNS text
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    PERFORM horsies_workflow_require(
        p_limit_error IS NOT NULL AND p_limit_node_result IS NOT NULL,
        'the recovery limit error and node result must not be NULL'
    );
    IF NOT EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE') THEN
        RETURN 'REFUSED';
    END IF;
    IF p_task_index IS NOT NULL THEN
        UPDATE horsies_graph_nodes n
        SET status = 'FAILED', result = p_limit_node_result, completed_at = now()
        WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index
          AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
    END IF;
    UPDATE horsies_graph_nodes n
    SET status = 'SKIPPED', completed_at = now()
    WHERE n.run_id = p_workflow_id AND n.status IN ('PENDING', 'READY');
    UPDATE horsies_runs
    SET error = coalesce(error, p_limit_error), updated_at = now()
    WHERE id = p_workflow_id AND status = 'ACTIVE';
    IF EXISTS (
        SELECT 1 FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id AND n.status IN ('ENQUEUED', 'RUNNING')
    ) THEN
        RETURN 'LIMIT_REACHED_LIVE_NODES';
    END IF;
    UPDATE horsies_runs
    SET status = 'FAILED', result = NULL, completed_at = now(), updated_at = now()
    WHERE id = p_workflow_id AND status = 'ACTIVE';
    RETURN 'LIMIT_REACHED_FAILED';
END;
$$;

-- horsies_workflow_phase2_recover: newest text core/baseline/0005_workflow_functions.sql:2376
CREATE OR REPLACE FUNCTION horsies_workflow_phase2_recover(p_task_id uuid, p_attempt_bound integer)
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_apply record;
    v_attempts integer;
    v_verdict horsies_phase2_quarantine_verdict;
BEGIN
    PERFORM horsies_workflow_require(p_task_id IS NOT NULL, 'task id must not be NULL');
    PERFORM horsies_workflow_require(p_attempt_bound BETWEEN 3 AND 1000, 'attempt bound must be 3..1000');
    SELECT * INTO v_apply FROM horsies_workflow_node_apply(p_task_id, FALSE);
    CASE v_apply.disposition
        WHEN 'APPLIED' THEN
            RETURN QUERY SELECT * FROM horsies_workflow_progress(v_apply.workflow_id, v_apply.task_index, 'READ');
            RETURN NEXT horsies_workflow_outcome_row('APPLIED', v_apply.workflow_id, TRUE, NULL);
        WHEN 'SOURCE_ABSENT', 'SOURCE_STATE_CONFLICT', 'SOURCE_VERSION_CONFLICT', 'SOURCE_DIGEST_MISMATCH' THEN
            UPDATE horsies_run_phase2_pending p
            SET attempt_count = p.attempt_count + 1,
                last_attempt_at = statement_timestamp(),
                last_failure_class = v_apply.disposition
            WHERE p.task_id = p_task_id
            RETURNING p.attempt_count INTO v_attempts;
            IF v_attempts >= p_attempt_bound THEN
                v_verdict := horsies_phase2_quarantine_one(p_task_id);
            END IF;
            RETURN NEXT horsies_workflow_outcome_row(
                v_apply.disposition, v_apply.workflow_id, FALSE,
                CASE WHEN v_verdict IS NULL THEN NULL
                     ELSE v_verdict.verdict || coalesce(': ' || v_verdict.detail, '') END
            );
        ELSE
            RETURN NEXT horsies_workflow_outcome_row(v_apply.disposition, v_apply.workflow_id, FALSE, NULL);
    END CASE;
END;
$$;

-- horsies_workflow_start_nodes: newest text core/baseline/0005_workflow_functions.sql:2777
CREATE OR REPLACE FUNCTION horsies_workflow_start_nodes(
    p_level uuid[],
    p_node_workflow_ids uuid[], p_node_task_indexes integer[], p_node_ids text[], p_node_task_names text[],
    p_node_inputs text[], p_node_queue_names text[], p_node_priorities integer[], p_node_dependencies text[],
    p_node_args_from text[], p_node_workflow_ctx_from text[], p_node_allow_failed_deps boolean[],
    p_node_join_types text[], p_node_min_successes integer[], p_node_task_options text[],
    p_node_max_retries integer[], p_node_executions text[], p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[], p_node_is_subworkflow boolean[], p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[], p_node_sub_workflow_params text[]
) RETURNS void
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    WITH RECURSIVE n AS MATERIALIZED (
        SELECT u.*, ARRAY(
            SELECT e.value::integer
            FROM jsonb_array_elements_text(u.dependencies_json::jsonb) WITH ORDINALITY AS e(value, position)
            ORDER BY e.position
        ) AS dependencies
        FROM unnest(
                p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
                p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from,
                p_node_workflow_ctx_from, p_node_allow_failed_deps, p_node_join_types, p_node_min_successes,
                p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
                p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params
             ) AS u(run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies_json,
                    args_from, ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries,
                    execution, good_until, retention_class_key, is_subworkflow, child_workflow_name,
                    child_builder_name, child_input_given)
        WHERE u.run_id = ANY(p_level)
    ),
    edge AS MATERIALIZED (
        SELECT n.run_id, n.node_index, d.dependency
        FROM n, unnest(n.dependencies) AS d(dependency)
    ),
    upstream(run_id, node_index) AS (
        SELECT e.run_id, e.dependency
        FROM edge e
        JOIN n ON n.run_id = e.run_id AND n.node_index = e.node_index
        WHERE n.is_subworkflow
        UNION
        SELECT e.run_id, e.dependency
        FROM upstream r
        JOIN edge e ON e.run_id = r.run_id AND e.node_index = r.node_index
    )
    INSERT INTO horsies_graph_nodes (
        id, run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
        context_from, allow_failed_dependencies, join_type, min_success, task_options, max_retries, execution,
        good_until, retention_class_key, downstream_child_graph, status, task_id, node_kind, child_run_id,
        child_workflow_name, child_builder_name, child_input_given, child_run_summary, result, error,
        created_at, started_at, completed_at
    )
    SELECT horsies_uuidv7(), n.run_id, n.node_index, n.node_id, n.task_name, n.input, n.queue_name, n.priority,
           n.dependencies, n.args_from::jsonb,
           CASE WHEN n.ctx_from IS NULL THEN NULL ELSE ARRAY(
               SELECT x.value FROM jsonb_array_elements_text(n.ctx_from::jsonb) WITH ORDINALITY AS x(value, position)
               ORDER BY x.position
           ) END,
           CASE WHEN n.allow_failed_deps THEN 'ALL' ELSE 'NONE' END, n.join_type, n.min_success, n.task_options, n.max_retries, n.execution,
           n.good_until, n.retention_class_key,
           CASE WHEN EXISTS (
               SELECT 1 FROM upstream r WHERE r.run_id = n.run_id AND r.node_index = n.node_index
           ) THEN 'REACHABLE' ELSE 'NONE' END,
           CASE WHEN cardinality(n.dependencies) = 0 THEN 'READY' ELSE 'PENDING' END,
           NULL, CASE WHEN n.is_subworkflow THEN 'CHILD_GRAPH' ELSE 'TASK' END, NULL, n.child_workflow_name, n.child_builder_name, n.child_input_given,
           NULL, NULL, NULL, now(), NULL, NULL
    FROM n
    ORDER BY n.run_id, n.node_index;
END;
$$;

-- horsies_workflow_start_failed_node: newest text core/baseline/0005_workflow_functions.sql:2938
CREATE OR REPLACE FUNCTION horsies_workflow_start_failed_node(p_workflow_id uuid, p_task_index integer, p_result text)
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_failed integer;
BEGIN
    UPDATE horsies_graph_nodes n
    SET status = 'FAILED', result = p_result, started_at = now(), completed_at = now()
    WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index AND n.status = 'READY'
      AND n.node_kind = 'CHILD_GRAPH' AND n.child_run_id IS NULL AND cardinality(n.dependencies) = 0;
    GET DIAGNOSTICS v_failed = ROW_COUNT;
    IF v_failed <> 1 THEN
        RAISE EXCEPTION 'the start failed % nodes for the record of workflow % node %', v_failed, p_workflow_id,
            p_task_index USING ERRCODE = 'internal_error';
    END IF;
    RETURN QUERY SELECT * FROM horsies_workflow_progress(p_workflow_id, p_task_index, 'READ');
END;
$$;

-- horsies_workflow_start_advance: newest text core/baseline/0005_workflow_functions.sql:2966
CREATE OR REPLACE FUNCTION horsies_workflow_start_advance(p_workflow_id uuid, p_top_workflow_id uuid)
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_child uuid := p_workflow_id;
    v_next uuid;
    v_levels integer := 0;
    v_row horsies_workflow_step_row;
BEGIN
    WHILE v_child IS NOT NULL AND v_child <> p_top_workflow_id AND EXISTS (
        SELECT 1
        FROM horsies_runs w
        JOIN horsies_graph_nodes n ON n.run_id = w.parent_run_id AND n.node_index = w.parent_node_index
        WHERE w.id = v_child AND w.status IN ('COMPLETED', 'FAILED')
          AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED')
    ) LOOP
        v_levels := v_levels + 1;
        IF v_levels > c_max_levels THEN
            RAISE EXCEPTION 'the parent advance of workflow % passed % levels', p_workflow_id, c_max_levels
                USING ERRCODE = 'internal_error';
        END IF;
        v_next := NULL;
        FOR v_row IN SELECT * FROM horsies_workflow_child_finish(v_child) LOOP
            CASE v_row.row_kind
                WHEN 'OUTCOME' THEN
                    v_next := v_row.advance_child_workflow_id;
                ELSE
                    RETURN NEXT v_row;
            END CASE;
        END LOOP;
        v_child := v_next;
    END LOOP;
END;
$$;

-- horsies_workflow_start_tree: newest text core/baseline/0005_workflow_functions.sql:3028
CREATE OR REPLACE FUNCTION horsies_workflow_start_tree(
    p_workflow_id uuid, p_level integer, p_top_workflow_id uuid,
    p_workflow_ids uuid[], p_names text[], p_definition_keys text[], p_on_errors text[],
    p_output_task_indexes integer[], p_success_policies text[], p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[], p_depths integer[], p_sent_at timestamp with time zone,
    p_root_workflow_id uuid, p_trace_carrier text, p_trace_id bytea,
    p_node_workflow_ids uuid[], p_node_task_indexes integer[], p_node_ids text[], p_node_task_names text[],
    p_node_inputs text[], p_node_queue_names text[], p_node_priorities integer[], p_node_dependencies text[],
    p_node_args_from text[], p_node_workflow_ctx_from text[], p_node_allow_failed_deps boolean[],
    p_node_join_types text[], p_node_min_successes integer[], p_node_task_options text[],
    p_node_max_retries integer[], p_node_executions text[], p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[], p_node_is_subworkflow boolean[], p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[], p_node_sub_workflow_params text[],
    p_failed_workflow_ids uuid[], p_failed_task_indexes integer[], p_failed_results text[]
) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_root record;
    v_child uuid;
BEGIN
    IF p_level > c_max_levels THEN
        RAISE EXCEPTION 'the start of workflow % passed % levels', p_top_workflow_id, c_max_levels
            USING ERRCODE = 'internal_error';
    END IF;
    PERFORM horsies_workflow_start_nodes(
        ARRAY[p_workflow_id], p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
        p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from,
        p_node_allow_failed_deps, p_node_join_types, p_node_min_successes, p_node_task_options,
        p_node_max_retries, p_node_executions, p_node_good_untils, p_node_retention_class_keys,
        p_node_is_subworkflow, p_node_sub_workflow_names, p_node_sub_definition_keys, p_node_sub_workflow_params
    );

    FOR v_root IN
        SELECT n.node_index,
               (SELECT f.result
                FROM unnest(p_failed_workflow_ids, p_failed_task_indexes, p_failed_results) AS f(run_id, node_index,
                                                                                                 result)
                WHERE f.run_id = p_workflow_id AND f.node_index = n.node_index) AS failed_result,
               (SELECT c.position
                FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                     WITH ORDINALITY AS c(parent_id, parent_index, position)
                WHERE c.position > 1 AND c.parent_id = p_workflow_id AND c.parent_index = n.node_index) AS child_position
        FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id AND n.node_kind = 'CHILD_GRAPH' AND cardinality(n.dependencies) = 0
        ORDER BY n.node_index
    LOOP
        EXIT WHEN NOT EXISTS (
            SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE'
        );
        CASE
            WHEN v_root.failed_result IS NOT NULL THEN
                RETURN QUERY SELECT * FROM horsies_workflow_start_failed_node(
                    p_workflow_id, v_root.node_index, v_root.failed_result
                );
            WHEN v_root.child_position IS NOT NULL THEN
                v_child := horsies_workflow_start_child_row(
                    v_root.child_position::integer, p_workflow_ids, p_names, p_definition_keys, p_on_errors,
                    p_output_task_indexes, p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths,
                    p_sent_at, p_root_workflow_id, p_trace_carrier, p_trace_id
                );
                RETURN QUERY SELECT * FROM horsies_workflow_start_tree(
                    v_child, p_level + 1, p_top_workflow_id,
                    p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes,
                    p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at,
                    p_root_workflow_id, p_trace_carrier, p_trace_id,
                    p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
                    p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from,
                    p_node_workflow_ctx_from, p_node_allow_failed_deps, p_node_join_types, p_node_min_successes,
                    p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
                    p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                    p_node_sub_definition_keys, p_node_sub_workflow_params,
                    p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
                );
            ELSE
                NULL;
        END CASE;
    END LOOP;

    RETURN QUERY SELECT * FROM horsies_workflow_start_advance(p_workflow_id, p_top_workflow_id);

    IF EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE') THEN
        RETURN QUERY SELECT * FROM horsies_workflow_promote(
            p_workflow_id, NULL, NULL,
            ARRAY(SELECT n.node_index FROM horsies_graph_nodes n
                  WHERE n.run_id = p_workflow_id AND n.status = 'READY' ORDER BY n.node_index)
        );
    END IF;
END;
$$;

-- horsies_workflow_tree_check: newest text core/baseline/0005_workflow_functions.sql:3130
CREATE OR REPLACE FUNCTION horsies_workflow_tree_check(
    p_top_parent_workflow_id uuid,
    p_top_parent_task_index integer,
    p_top_depth integer,
    p_workflow_ids uuid[],
    p_names text[],
    p_definition_keys text[],
    p_on_errors text[],
    p_output_task_indexes integer[],
    p_success_policies text[],
    p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[],
    p_depths integer[],
    p_node_workflow_ids uuid[],
    p_node_task_indexes integer[],
    p_node_ids text[],
    p_node_task_names text[],
    p_node_inputs text[],
    p_node_queue_names text[],
    p_node_priorities integer[],
    p_node_dependencies text[],
    p_node_args_from text[],
    p_node_workflow_ctx_from text[],
    p_node_allow_failed_deps boolean[],
    p_node_join_types text[],
    p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[],
    p_node_executions text[],
    p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[],
    p_node_is_subworkflow boolean[],
    p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[],
    p_node_sub_workflow_params text[],
    p_failed_workflow_ids uuid[],
    p_failed_task_indexes integer[],
    p_failed_results text[]
) RETURNS void
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    PERFORM horsies_workflow_start_check(
        p_workflow_ids, p_names, p_on_errors, p_parent_workflow_ids, p_parent_task_indexes, p_depths,
        p_top_parent_workflow_id, p_top_parent_task_index, p_top_depth,
        ARRAY[cardinality(p_definition_keys), cardinality(p_output_task_indexes), cardinality(p_success_policies)],
        p_node_workflow_ids, p_node_task_indexes,
        ARRAY[cardinality(p_node_task_indexes), cardinality(p_node_ids), cardinality(p_node_task_names),
              cardinality(p_node_inputs), cardinality(p_node_queue_names), cardinality(p_node_priorities),
              cardinality(p_node_dependencies), cardinality(p_node_args_from),
              cardinality(p_node_workflow_ctx_from), cardinality(p_node_allow_failed_deps),
              cardinality(p_node_join_types), cardinality(p_node_min_successes), cardinality(p_node_task_options),
              cardinality(p_node_max_retries), cardinality(p_node_executions), cardinality(p_node_good_untils),
              cardinality(p_node_retention_class_keys), cardinality(p_node_is_subworkflow),
              cardinality(p_node_sub_workflow_names), cardinality(p_node_sub_definition_keys),
              cardinality(p_node_sub_workflow_params)],
        array_position(p_node_workflow_ids, NULL) IS NOT NULL OR array_position(p_node_task_indexes, NULL) IS NOT NULL
        OR array_position(p_node_task_names, NULL) IS NOT NULL OR array_position(p_node_inputs, NULL) IS NOT NULL
        OR array_position(p_node_queue_names, NULL) IS NOT NULL OR array_position(p_node_priorities, NULL) IS NOT NULL
        OR array_position(p_node_dependencies, NULL) IS NOT NULL
        OR array_position(p_node_allow_failed_deps, NULL) IS NOT NULL
        OR array_position(p_node_join_types, NULL) IS NOT NULL
        OR array_position(p_node_is_subworkflow, NULL) IS NOT NULL,
        coalesce(p_failed_workflow_ids, ARRAY[]::uuid[]), coalesce(p_failed_task_indexes, ARRAY[]::integer[]),
        coalesce(p_failed_results, ARRAY[]::text[])
    );
    PERFORM horsies_workflow_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                 WITH ORDINALITY AS c(parent_id, parent_index, position)
            WHERE c.position > 1
              AND NOT EXISTS (
                  SELECT 1
                  FROM unnest(p_node_workflow_ids, p_node_task_indexes, p_node_is_subworkflow, p_node_dependencies)
                       AS n(run_id, node_index, is_subworkflow, dependencies)
                  WHERE n.run_id = c.parent_id AND n.node_index = c.parent_index
                    AND n.is_subworkflow AND n.dependencies::jsonb = '[]'::jsonb
              )
        )
        AND cardinality(p_workflow_ids) - 1 = (
            SELECT count(DISTINCT (c.parent_id, c.parent_index))
            FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                 WITH ORDINALITY AS c(parent_id, parent_index, position)
            WHERE c.position > 1
        ),
        'a child workflow row names no sub-workflow root node of its parent, or a node that another child row names'
    );
    PERFORM horsies_workflow_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_failed_workflow_ids, p_failed_task_indexes) AS f(run_id, node_index)
            WHERE NOT EXISTS (
                      SELECT 1
                      FROM unnest(p_node_workflow_ids, p_node_task_indexes, p_node_is_subworkflow, p_node_dependencies)
                           AS n(run_id, node_index, is_subworkflow, dependencies)
                      WHERE n.run_id = f.run_id AND n.node_index = f.node_index
                        AND n.is_subworkflow AND n.dependencies::jsonb = '[]'::jsonb
                  )
               OR EXISTS (
                      SELECT 1
                      FROM unnest(p_parent_workflow_ids, p_parent_task_indexes)
                           WITH ORDINALITY AS c(parent_id, parent_index, position)
                      WHERE c.position > 1 AND c.parent_id = f.run_id AND c.parent_index = f.node_index
                  )
        ),
        'a failed-node record names no sub-workflow root of the tree without a child'
    );
END;
$$;

-- horsies_workflow_expire_paused: newest text core/baseline/0005_workflow_functions.sql:3848
CREATE OR REPLACE FUNCTION horsies_workflow_expire_paused(p_workflow_id uuid, p_older_than_us bigint, p_error text)
    RETURNS TABLE (outcome text, observed_status text, expired_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_workflow record;
    v_moved uuid[];
BEGIN
    PERFORM horsies_workflow_require(
        p_workflow_id IS NOT NULL AND p_error IS NOT NULL AND p_older_than_us >= 0,
        'the workflow id and error must not be NULL, and the age must be 0 or more microseconds'
    );
    SELECT w.status, w.updated_at INTO v_workflow FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::text, NULL::uuid[];
        RETURN;
    END IF;
    IF v_workflow.status <> 'PAUSED'
       OR v_workflow.updated_at >= now() - p_older_than_us * interval '1 microsecond' THEN
        RETURN QUERY SELECT 'NOT_EXPIRED'::text, v_workflow.status::text, NULL::uuid[];
        RETURN;
    END IF;

    PERFORM 1 FROM horsies_tasks t
    JOIN horsies_graph_nodes n ON n.task_id = t.id
    WHERE n.run_id = p_workflow_id AND n.status IN ('ENQUEUED', 'RUNNING')
    ORDER BY t.id
    FOR UPDATE OF t;
    PERFORM 1 FROM horsies_graph_nodes n
    WHERE n.run_id = p_workflow_id AND n.status IN ('PENDING', 'READY', 'ENQUEUED', 'RUNNING')
    ORDER BY n.id
    FOR UPDATE;

    UPDATE horsies_runs w
    SET status = 'EXPIRED', error = p_error, completed_at = now(), updated_at = now()
    WHERE w.id = p_workflow_id;
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_moved
    FROM horsies_cancel_nodes_of_cancelled_workflow(ARRAY[p_workflow_id]) AS o
    WHERE o.outcome = 'APPLIED';
    UPDATE horsies_graph_nodes n
    SET status = 'SKIPPED', completed_at = now()
    WHERE n.run_id = p_workflow_id
      AND (
          n.status IN ('PENDING', 'READY')
          OR (n.status = 'ENQUEUED' AND n.task_id = ANY(v_moved))
          OR (n.status = 'ENQUEUED' AND n.node_kind = 'CHILD_GRAPH' AND n.child_run_id IS NULL)
      );
    RETURN QUERY SELECT 'EXPIRED'::text, 'EXPIRED'::text, v_moved;
END;
$$;

-- horsies_workflow_node_reevaluate: newest text core/baseline/0005_workflow_functions.sql:3918
CREATE OR REPLACE FUNCTION horsies_workflow_node_reevaluate(p_workflow_id uuid, p_task_index integer)
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_status text;
    v_node_status text;
BEGIN
    PERFORM horsies_workflow_require(
        p_workflow_id IS NOT NULL AND p_task_index IS NOT NULL, 'the workflow id and task index must not be NULL'
    );
    SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NEXT horsies_workflow_outcome_row('NOT_FOUND', p_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_status <> 'ACTIVE' THEN
        RETURN NEXT horsies_workflow_outcome_row('NOT_RUNNING', p_workflow_id, FALSE, v_status);
        RETURN;
    END IF;
    SELECT n.status INTO v_node_status
    FROM horsies_graph_nodes n WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index;
    IF v_node_status IS DISTINCT FROM 'PENDING' THEN
        RETURN NEXT horsies_workflow_outcome_row('STALE', p_workflow_id, FALSE, v_node_status);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_workflow_promote(p_workflow_id, NULL, ARRAY[p_task_index], NULL);
    PERFORM horsies_workflow_try_complete(p_workflow_id);
    SELECT n.status INTO v_node_status
    FROM horsies_graph_nodes n WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index;
    RETURN NEXT horsies_workflow_outcome_row(
        CASE WHEN v_node_status = 'PENDING' THEN 'WAITING' ELSE 'APPLIED' END, p_workflow_id, TRUE, v_node_status
    );
END;
$$;

-- horsies_workflow_nodes_enqueue_ready: newest text core/baseline/0005_workflow_functions.sql:3970
CREATE OR REPLACE FUNCTION horsies_workflow_nodes_enqueue_ready(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_status text;
    v_ready integer[];
BEGIN
    PERFORM horsies_workflow_require(
        p_workflow_id IS NOT NULL AND cardinality(p_task_indexes) >= 1
        AND array_position(p_task_indexes, NULL) IS NULL
        AND cardinality(p_task_indexes) = (SELECT count(DISTINCT i) FROM unnest(p_task_indexes) AS i),
        'the workflow id must not be NULL, and the task indexes must be one or more distinct non-NULL values'
    );
    SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NEXT horsies_workflow_outcome_row('NOT_FOUND', p_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_status <> 'ACTIVE' THEN
        RETURN NEXT horsies_workflow_outcome_row('NOT_RUNNING', p_workflow_id, FALSE, v_status);
        RETURN;
    END IF;
    v_ready := ARRAY(
        SELECT n.node_index
        FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id
          AND n.node_index = ANY(p_task_indexes)
          AND n.status = 'READY'
          AND ((n.node_kind = 'TASK' AND n.task_id IS NULL) OR (n.node_kind = 'CHILD_GRAPH' AND n.child_run_id IS NULL))
        ORDER BY n.node_index
    );
    IF cardinality(v_ready) = 0 THEN
        RETURN NEXT horsies_workflow_outcome_row('STALE', p_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_workflow_promote(p_workflow_id, NULL, NULL, v_ready);
    PERFORM horsies_workflow_try_complete(p_workflow_id);
    RETURN NEXT horsies_workflow_outcome_row('APPLIED', p_workflow_id, TRUE, to_json(v_ready)::text);
END;
$$;

-- horsies_workflow_recovery_audit_page: newest text core/baseline/0005_workflow_functions.sql:4027
CREATE OR REPLACE FUNCTION horsies_workflow_recovery_audit_page(p_max_rows integer, p_claim_token uuid, p_claim_ttl_ms integer)
    RETURNS TABLE (
        outcome text, scanned_count bigint, completion_ids uuid[], orphan_ids uuid[], orphan_names text[],
        claim_token uuid
    )
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_page record;
BEGIN
    PERFORM horsies_workflow_require(p_max_rows BETWEEN 1 AND 1000, 'the page size must be 1 to 1000');
    PERFORM horsies_workflow_require(p_claim_token IS NOT NULL, 'the claim token must not be NULL');
    PERFORM horsies_workflow_require(
        p_claim_ttl_ms BETWEEN 1 AND 3600000, 'the claim time to live must be 1 to 3,600,000 ms'
    );
    WITH cursor_row AS MATERIALIZED (
        SELECT c.last_created_at, c.last_id, c.cycle_upper_created_at, c.cycle_upper_id
        FROM horsies_recovery_scan_cursors c
        WHERE c.scan_name = 'running_workflows'
          AND (c.claim_token IS NULL OR c.claim_expires_at <= statement_timestamp())
        FOR UPDATE SKIP LOCKED
    ),
    upper_bound AS MATERIALIZED (
        SELECT coalesce(c.cycle_upper_created_at, latest.created_at) AS created_at,
               coalesce(c.cycle_upper_id, latest.id) AS id
        FROM cursor_row c
        LEFT JOIN LATERAL (
            SELECT w.created_at, w.id
            FROM horsies_runs w
            WHERE c.cycle_upper_id IS NULL
              AND w.status = 'ACTIVE'
              AND w.form = 'GRAPH'
            ORDER BY w.created_at DESC, w.id DESC
            LIMIT 1
        ) latest ON TRUE
    ),
    scanned AS MATERIALIZED (
        SELECT page.created_at, page.id, page.name, page.build_stage
        FROM cursor_row c
        CROSS JOIN upper_bound u
        CROSS JOIN LATERAL (
            SELECT bounded.created_at, bounded.id, bounded.name, bounded.build_stage
            FROM (
                (
                    SELECT w.created_at, w.id, w.name, w.build_stage
                    FROM horsies_runs w
                    WHERE c.last_id IS NULL
                      AND w.status = 'ACTIVE'
                      AND w.form = 'GRAPH'
                      AND u.id IS NOT NULL
                      AND (w.created_at, w.id) <= (u.created_at, u.id)
                    ORDER BY w.created_at, w.id
                    LIMIT p_max_rows
                )
                UNION ALL
                (
                    SELECT w.created_at, w.id, w.name, w.build_stage
                    FROM horsies_runs w
                    WHERE c.last_id IS NOT NULL
                      AND w.status = 'ACTIVE'
                      AND w.form = 'GRAPH'
                      AND u.id IS NOT NULL
                      AND (w.created_at, w.id) > (c.last_created_at, c.last_id)
                      AND (w.created_at, w.id) <= (u.created_at, u.id)
                    ORDER BY w.created_at, w.id
                    LIMIT p_max_rows
                )
            ) bounded
            ORDER BY bounded.created_at, bounded.id
            LIMIT p_max_rows
        ) page
    ),
    classified AS MATERIALIZED (
        SELECT s.created_at, s.id, s.name, s.build_stage,
               nonterminal_task.found IS NOT NULL OR any_task.found IS NOT NULL AS has_tasks,
               nonterminal_task.found IS NULL AS all_tasks_terminal
        FROM scanned s
        LEFT JOIN LATERAL (
            SELECT TRUE AS found
            FROM horsies_graph_nodes wt
            WHERE wt.run_id = s.id
              AND wt.status IN ('PENDING', 'READY', 'ENQUEUED', 'RUNNING')
            LIMIT 1
        ) nonterminal_task ON TRUE
        -- A live node already proves the workflow has nodes; the any-node probe runs only when the live probe found
        -- none.
        LEFT JOIN LATERAL (
            SELECT TRUE AS found
            FROM horsies_graph_nodes wt
            WHERE nonterminal_task.found IS NULL
              AND wt.run_id = s.id
            LIMIT 1
        ) any_task ON TRUE
    ),
    summary AS MATERIALIZED (
        SELECT count(*)::bigint AS scanned_count,
               coalesce(array_agg(k.id ORDER BY k.created_at, k.id) FILTER (WHERE k.has_tasks AND k.all_tasks_terminal),
                        ARRAY[]::uuid[]) AS completion_ids,
               coalesce(array_agg(k.id ORDER BY k.created_at, k.id) FILTER (WHERE NOT k.has_tasks AND k.build_stage = 'BUILT'),
                        ARRAY[]::uuid[]) AS orphan_ids,
               coalesce(array_agg(k.name::text ORDER BY k.created_at, k.id) FILTER (WHERE NOT k.has_tasks AND k.build_stage = 'BUILT'),
                        ARRAY[]::text[]) AS orphan_names
        FROM classified k
    ),
    progress AS MATERIALIZED (
        SELECT s.scanned_count,
               last_row.created_at AS last_created_at,
               last_row.id AS last_id,
               s.scanned_count < p_max_rows OR (last_row.created_at, last_row.id) = (u.created_at, u.id)
                   AS cycle_complete
        FROM summary s
        CROSS JOIN upper_bound u
        LEFT JOIN LATERAL (
            SELECT scanned.created_at, scanned.id
            FROM scanned
            ORDER BY scanned.created_at DESC, scanned.id DESC
            LIMIT 1
        ) last_row ON TRUE
    ),
    advance AS (
        UPDATE horsies_recovery_scan_cursors c
        SET last_created_at = CASE WHEN progress.cycle_complete THEN NULL ELSE progress.last_created_at END,
            last_id = CASE WHEN progress.cycle_complete THEN NULL ELSE progress.last_id END,
            cycle_upper_created_at = CASE WHEN progress.cycle_complete THEN NULL ELSE upper_bound.created_at END,
            cycle_upper_id = CASE WHEN progress.cycle_complete THEN NULL ELSE upper_bound.id END,
            claim_token = CASE
                WHEN cardinality(summary.completion_ids) + cardinality(summary.orphan_ids) > 0 THEN p_claim_token
            END,
            claim_expires_at = CASE
                WHEN cardinality(summary.completion_ids) + cardinality(summary.orphan_ids) > 0
                    THEN statement_timestamp() + p_claim_ttl_ms * interval '1 millisecond'
            END,
            completed_cycles = c.completed_cycles + CASE WHEN progress.cycle_complete THEN 1 ELSE 0 END,
            last_scan_rows = summary.scanned_count::integer,
            last_candidate_rows = cardinality(summary.completion_ids) + cardinality(summary.orphan_ids),
            last_scan_at = statement_timestamp()
        FROM summary, progress, upper_bound
        WHERE c.scan_name = 'running_workflows'
          AND EXISTS (SELECT 1 FROM cursor_row)
        RETURNING c.claim_token
    )
    SELECT summary.scanned_count, summary.completion_ids, summary.orphan_ids, summary.orphan_names,
           (SELECT a.claim_token FROM advance a) AS claim_token
    INTO v_page
    FROM summary
    WHERE EXISTS (SELECT 1 FROM advance);
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'CURSOR_HELD'::text, NULL::bigint, NULL::uuid[], NULL::uuid[], NULL::text[], NULL::uuid;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'PAGE'::text, v_page.scanned_count, v_page.completion_ids, v_page.orphan_ids,
        v_page.orphan_names, v_page.claim_token;
END;
$$;

-- horsies_workflow_recover_completion: newest text core/baseline/0005_workflow_functions.sql:4215
CREATE OR REPLACE FUNCTION horsies_workflow_recover_completion(p_workflow_id uuid, p_claim_token uuid, p_claim_ttl_ms integer)
    RETURNS TABLE (outcome text, workflow_status text, advance_child_workflow_id uuid)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_written text;
    v_workflow record;
BEGIN
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'the workflow id must not be NULL');
    IF NOT horsies_workflow_audit_claim_renew(p_claim_token, p_claim_ttl_ms) THEN
        RETURN QUERY SELECT 'AUDIT_CLAIM_LOST'::text, NULL::text, NULL::uuid;
        RETURN;
    END IF;
    PERFORM 1 FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    v_written := horsies_workflow_try_complete(p_workflow_id);
    SELECT w.status, w.parent_run_id INTO v_workflow FROM horsies_runs w WHERE w.id = p_workflow_id;
    RETURN QUERY SELECT coalesce(v_written, 'UNCHANGED'), v_workflow.status::text,
        CASE WHEN v_written IS NOT NULL AND v_workflow.parent_run_id IS NOT NULL THEN p_workflow_id END;
END;
$$;

-- horsies_workflow_fail_orphaned: newest text core/baseline/0005_workflow_functions.sql:4248
CREATE OR REPLACE FUNCTION horsies_workflow_fail_orphaned(
    p_workflow_id uuid, p_claim_token uuid, p_claim_ttl_ms integer, p_error text
) RETURNS TABLE (outcome text, workflow_status text, advance_child_workflow_id uuid)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_workflow record;
BEGIN
    PERFORM horsies_workflow_require(
        p_workflow_id IS NOT NULL AND p_error IS NOT NULL, 'the workflow id and error must not be NULL'
    );
    IF NOT horsies_workflow_audit_claim_renew(p_claim_token, p_claim_ttl_ms) THEN
        RETURN QUERY SELECT 'AUDIT_CLAIM_LOST'::text, NULL::text, NULL::uuid;
        RETURN;
    END IF;
    UPDATE horsies_runs w
    SET status = 'FAILED', error = p_error, completed_at = now(), updated_at = now()
    WHERE w.id = p_workflow_id
      AND w.status = 'ACTIVE'
      AND w.form = 'GRAPH'
      AND w.build_stage = 'BUILT'
      AND NOT EXISTS (SELECT 1 FROM horsies_graph_nodes n WHERE n.run_id = w.id)
    RETURNING w.status, w.parent_run_id INTO v_workflow;
    IF FOUND THEN
        RETURN QUERY SELECT 'FAILED'::text, 'FAILED'::text,
            CASE WHEN v_workflow.parent_run_id IS NOT NULL THEN p_workflow_id END;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'UNCHANGED'::text, (SELECT w.status::text FROM horsies_runs w WHERE w.id = p_workflow_id),
        NULL::uuid;
END;
$$;

-- horsies_workflow_recovery_record_raise: newest text core/baseline/0005_workflow_functions.sql:4308
CREATE OR REPLACE FUNCTION horsies_workflow_recovery_record_raise(
    p_workflow_id uuid,
    p_pass_id uuid,
    p_case text,
    p_task_index integer,
    p_error_type text,
    p_error_detail text,
    p_limit integer
) RETURNS TABLE (outcome text, failed_passes integer, limit_write_error text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_status text;
    v_failed_passes integer;
    v_node_result text;
    v_outcome text;
BEGIN
    PERFORM horsies_workflow_require(
        p_workflow_id IS NOT NULL AND p_pass_id IS NOT NULL, 'the workflow id and pass id must not be NULL'
    );
    PERFORM horsies_workflow_require(
        p_case IN ('pending_terminal_deps', 'ready_not_enqueued', 'ready_child_graph_not_started',
                   'completed_child_parent_not_updated', 'all_nodes_terminal_run_active')
        AND (p_case = 'all_nodes_terminal_run_active') = (p_task_index IS NULL)
        AND (p_task_index IS NULL OR p_task_index >= 0),
        'the case must be a counted recovery case, with a node index exactly when it names a node'
    );
    PERFORM horsies_workflow_require(
        char_length(p_error_type) BETWEEN 1 AND 255 AND char_length(p_error_detail) BETWEEN 0 AND 500,
        'the error type must be 1 to 255 characters and the detail 0 to 500'
    );
    PERFORM horsies_workflow_require(p_limit BETWEEN 3 AND 1000, 'the failure limit must be 3 to 1000');

    SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'WORKFLOW_ABSENT'::text, NULL::integer, NULL::text;
        RETURN;
    END IF;
    INSERT INTO horsies_run_recovery_failures AS f (
        run_id, failed_passes, last_pass_id, first_failed_at, last_failed_at, last_case, last_node_index,
        last_error_type
    ) VALUES (
        p_workflow_id, 1, p_pass_id, statement_timestamp(), statement_timestamp(), p_case, p_task_index,
        p_error_type
    )
    ON CONFLICT (run_id) DO UPDATE
    SET failed_passes = f.failed_passes + 1,
        last_pass_id = EXCLUDED.last_pass_id,
        last_failed_at = EXCLUDED.last_failed_at,
        last_case = EXCLUDED.last_case,
        last_node_index = EXCLUDED.last_node_index,
        last_error_type = EXCLUDED.last_error_type
    WHERE f.last_pass_id <> EXCLUDED.last_pass_id
    RETURNING f.failed_passes INTO v_failed_passes;
    IF v_failed_passes IS NULL THEN
        RETURN QUERY SELECT 'ALREADY_COUNTED'::text, NULL::integer, NULL::text;
        RETURN;
    END IF;
    IF v_failed_passes < p_limit THEN
        RETURN QUERY SELECT 'COUNTED'::text, v_failed_passes, NULL::text;
        RETURN;
    END IF;
    IF v_status <> 'ACTIVE' THEN
        RETURN QUERY SELECT 'REFUSED'::text, v_failed_passes, NULL::text;
        RETURN;
    END IF;

    v_node_result := horsies_task_error_envelope(
        'RUN_RECOVERY_LIMIT_REACHED',
        format('Workflow recovery raised a persistent error in %s passes. Last case: %s. Last raise: %s: %s',
               v_failed_passes, p_case, p_error_type, p_error_detail),
        '{"run_id":' || to_json(p_workflow_id::text)::text
            || ',"case":' || to_json(p_case)::text
            || ',"node_index":' || coalesce(p_task_index::text, 'null')
            || ',"failed_passes":' || v_failed_passes
            || ',"exception_type":' || to_json(p_error_type)::text || '}',
        NULL, NULL
    );
    BEGIN
        v_outcome := horsies_workflow_apply_recovery_limit(
            p_workflow_id, p_task_index, (v_node_result::json -> 'err')::text, v_node_result
        );
    EXCEPTION
        WHEN OTHERS THEN
            RETURN QUERY SELECT 'LIMIT_WRITE_FAILED'::text, v_failed_passes, SQLSTATE || ': ' || SQLERRM;
            RETURN;
    END;
    RETURN QUERY SELECT v_outcome, v_failed_passes, NULL::text;
END;
$$;

-- horsies_inspect_history_leaf: newest text core/baseline/0006_history_functions.sql:825
CREATE OR REPLACE FUNCTION horsies_inspect_history_leaf(p_leaf_name text) RETURNS TABLE(state text, class_key text, class_kind text, parent_name text, lower_anchor timestamp with time zone, upper_anchor timestamp with time zone, expires_at timestamp with time zone, blocker_count bigint, attachment text, conflict_kind text)
    LANGUAGE plpgsql STABLE
    SET "TimeZone" TO 'UTC'
    AS $$
#variable_conflict use_column
DECLARE
    v_catalog horsies_task_history_leaf_catalog;
    v_class horsies_retention_classes;
    v_parent_name text;
    v_expires_at timestamptz;
    v_leaf_oid oid;
    v_parent_oid oid;
    v_attached_parent oid;
    v_detach_pending boolean;
    v_attachment text;
    v_index_kind text;
    v_index_name text;
    v_conformant boolean;
    v_blockers bigint;
BEGIN
    SELECT * INTO v_catalog FROM horsies_task_history_leaf_catalog AS c WHERE c.leaf_name = p_leaf_name;
    v_leaf_oid := to_regclass(quote_ident(p_leaf_name));
    IF v_catalog.leaf_name IS NULL THEN
        IF v_leaf_oid IS NULL THEN
            RETURN QUERY SELECT 'NOT_CATALOGED'::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz,
                NULL::timestamptz, NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        ELSE
            RETURN QUERY SELECT 'CATALOG_CONFLICT'::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz,
                NULL::timestamptz, NULL::timestamptz, NULL::bigint, NULL::text, 'RELATION_WITHOUT_CATALOG'::text;
        END IF;
        RETURN;
    END IF;

    -- The catalog's foreign key to the classes makes the class row exist.
    SELECT * INTO STRICT v_class FROM horsies_retention_classes AS r WHERE r.class_key = v_catalog.class_key;
    CASE v_class.class_kind
        WHEN 'PERIOD' THEN
            v_parent_name := 'horsies_task_history_' || v_class.class_key;
            v_index_kind := 'HISTORY';
            v_index_name := p_leaf_name || '_task_idx';
            v_expires_at := v_catalog.upper_anchor + make_interval(days => v_class.retention_days);
        WHEN 'HEARTBEAT' THEN
            v_parent_name := 'horsies_heartbeats';
            v_index_kind := 'HEARTBEAT';
            v_index_name := p_leaf_name || '_probe_idx';
            v_expires_at := v_catalog.upper_anchor + make_interval(hours => v_class.heartbeat_horizon_hours);
        WHEN 'FOREVER' THEN
            RAISE EXCEPTION 'leaf % belongs to the forever class, which retention never detaches', p_leaf_name
                USING ERRCODE = 'invalid_parameter_value';
        ELSE
            RAISE EXCEPTION 'class % of leaf % has unknown kind %', v_class.class_key, p_leaf_name,
                v_class.class_kind;
    END CASE;

    IF v_catalog.lower_bound_kind <> 'AT' THEN
        RETURN QUERY SELECT 'CATALOG_CONFLICT'::text, v_class.class_key::text, v_class.class_kind::text,
            v_parent_name, v_catalog.lower_anchor, v_catalog.upper_anchor, v_expires_at, NULL::bigint,
            NULL::text, 'OPEN_LOWER_BOUND'::text;
        RETURN;
    END IF;

    IF v_leaf_oid IS NULL THEN
        RETURN QUERY SELECT
            CASE WHEN v_catalog.dropped_at IS NOT NULL THEN 'ALREADY_DROPPED' ELSE 'MISSING' END,
            v_class.class_key::text, v_class.class_kind::text, v_parent_name, v_catalog.lower_anchor,
            v_catalog.upper_anchor, v_expires_at, NULL::bigint, NULL::text, NULL::text;
        RETURN;
    END IF;
    IF v_catalog.dropped_at IS NOT NULL THEN
        RETURN QUERY SELECT 'CATALOG_CONFLICT'::text, v_class.class_key::text, v_class.class_kind::text,
            v_parent_name, v_catalog.lower_anchor, v_catalog.upper_anchor, v_expires_at, NULL::bigint,
            NULL::text, 'DROPPED_RELATION_EXISTS'::text;
        RETURN;
    END IF;

    v_parent_oid := to_regclass(quote_ident(v_parent_name));
    IF v_parent_oid IS NULL THEN
        RAISE EXCEPTION 'parent % of leaf % does not exist', v_parent_name, p_leaf_name;
    END IF;
    SELECT i.inhparent, i.inhdetachpending INTO v_attached_parent, v_detach_pending
    FROM pg_inherits AS i
    WHERE i.inhrelid = v_leaf_oid;
    IF NOT FOUND THEN
        v_attachment := 'DETACHED';
    ELSIF v_attached_parent <> v_parent_oid THEN
        RETURN QUERY SELECT 'CATALOG_CONFLICT'::text, v_class.class_key::text, v_class.class_kind::text,
            v_parent_name, v_catalog.lower_anchor, v_catalog.upper_anchor, v_expires_at, NULL::bigint,
            NULL::text, 'FOREIGN_PARENT'::text;
        RETURN;
    ELSIF v_detach_pending THEN
        v_attachment := 'DETACH_PENDING';
    ELSE
        v_attachment := 'ATTACHED';
    END IF;

    IF v_attachment = 'ATTACHED' AND v_catalog.detached_at IS NOT NULL THEN
        RETURN QUERY SELECT 'CATALOG_CONFLICT'::text, v_class.class_key::text, v_class.class_kind::text,
            v_parent_name, v_catalog.lower_anchor, v_catalog.upper_anchor, v_expires_at, NULL::bigint,
            NULL::text, 'DETACH_RECORDED_WHILE_ATTACHED'::text;
        RETURN;
    END IF;

    IF v_attachment <> 'DETACHED' THEN
        -- The bound renders under TimeZone UTC (set on this function), as pg_get_expr renders it.
        SELECT
            pg_get_expr(leaf.relpartbound, leaf.oid) = format(
                'FOR VALUES FROM (%L) TO (%L)', v_catalog.lower_anchor, v_catalog.upper_anchor
            )
            AND EXISTS (
                SELECT 1
                FROM horsies_history_leaf_indexes(v_index_kind, p_leaf_name) AS i
                WHERE i.index_name = v_index_name AND i.conformant
            )
        INTO v_conformant
        FROM pg_class AS leaf
        WHERE leaf.oid = v_leaf_oid;
        IF v_conformant IS NOT TRUE THEN
            RETURN QUERY SELECT 'CATALOG_CONFLICT'::text, v_class.class_key::text, v_class.class_kind::text,
                v_parent_name, v_catalog.lower_anchor, v_catalog.upper_anchor, v_expires_at, NULL::bigint,
                NULL::text, 'PHYSICAL_NONCONFORMANT'::text;
            RETURN;
        END IF;
    END IF;

    IF v_class.class_kind = 'PERIOD' THEN
        SELECT count(*) INTO v_blockers
        FROM horsies_run_phase2_pending AS p
        WHERE p.recovery_source = 'HISTORY'
          AND p.history_class = v_class.class_key
          AND p.history_anchor >= v_catalog.lower_anchor
          AND p.history_anchor < v_catalog.upper_anchor;
    ELSE
        v_blockers := 0;
    END IF;
    IF v_blockers > 0 THEN
        RETURN QUERY SELECT 'PENDING_BLOCKED'::text, v_class.class_key::text, v_class.class_kind::text,
            v_parent_name, v_catalog.lower_anchor, v_catalog.upper_anchor, v_expires_at, v_blockers,
            v_attachment, NULL::text;
        RETURN;
    END IF;

    RETURN QUERY SELECT
        CASE v_attachment
            WHEN 'DETACHED' THEN 'DETACHED'
            WHEN 'DETACH_PENDING' THEN 'DETACH_INTERRUPTED'
            ELSE CASE WHEN v_expires_at > statement_timestamp() THEN 'NOT_EXPIRED' ELSE 'DETACHABLE' END
        END,
        v_class.class_key::text, v_class.class_kind::text, v_parent_name, v_catalog.lower_anchor,
        v_catalog.upper_anchor, v_expires_at, NULL::bigint, NULL::text, NULL::text;
END
$$;

-- horsies_monitoring_workflow_names: newest text core/baseline/0007_scheduler_monitoring_functions.sql:1320
CREATE OR REPLACE FUNCTION horsies_monitoring_workflow_names()
RETURNS TABLE (
    row_kind text,
    row_position integer,
    workflow_name character varying,
    list_state text,
    row_bound integer
)
    LANGUAGE plpgsql STABLE
AS $$
#variable_conflict use_column
DECLARE
    c_row_bound CONSTANT integer := 10000;
BEGIN
    RETURN QUERY
    WITH page AS MATERIALIZED (
        SELECT DISTINCT w.name
        FROM horsies_runs AS w
        WHERE w.parent_run_id IS NULL
        ORDER BY w.name
        LIMIT c_row_bound + 1
    ), numbered AS (
        SELECT p.name, (row_number() OVER (ORDER BY p.name))::integer AS list_position
        FROM page AS p
    )
    SELECT 'NAME'::text, n.list_position, n.name, NULL::text, NULL::integer
    FROM numbered AS n
    WHERE n.list_position <= c_row_bound
    UNION ALL
    SELECT 'LIST_END'::text, NULL::integer, NULL::character varying,
           CASE WHEN (SELECT count(*) FROM page) > c_row_bound THEN 'TRUNCATED' ELSE 'COMPLETE' END,
           c_row_bound
    ORDER BY 2 NULLS LAST;
END;
$$;

-- horsies_monitoring_workflow_runs: newest text core/baseline/0007_scheduler_monitoring_functions.sql:1368
CREATE OR REPLACE FUNCTION horsies_monitoring_workflow_runs(
    p_name text,
    p_status text,
    p_limit integer
) RETURNS TABLE (
    row_position integer,
    workflow_id uuid,
    workflow_name character varying,
    definition_key character varying,
    status text,
    created_at timestamp with time zone,
    completed_at timestamp with time zone
)
    LANGUAGE plpgsql STABLE
AS $$
#variable_conflict use_column
DECLARE
    c_max_limit CONSTANT integer := 200;
BEGIN
    IF p_limit IS NULL THEN
        RAISE EXCEPTION 'horsies_monitoring_workflow_runs: the limit is required'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    IF p_limit < 1 OR p_limit > c_max_limit THEN
        RAISE EXCEPTION 'horsies_monitoring_workflow_runs: limit % is outside 1..%', p_limit, c_max_limit
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    RETURN QUERY
    SELECT (row_number() OVER (ORDER BY r.created_at DESC, r.id DESC))::integer, r.id, r.name, r.definition_key,
           r.status, r.created_at, r.completed_at
    FROM (
        SELECT w.id, w.name, w.definition_key, w.status::text AS status, w.created_at, w.completed_at
        FROM horsies_runs AS w
        WHERE w.parent_run_id IS NULL
          AND (p_name IS NULL OR w.name = p_name)
          AND (p_status IS NULL OR w.status = p_status)
        ORDER BY w.created_at DESC, w.id DESC
        LIMIT p_limit
    ) AS r
    ORDER BY 1;
END;
$$;

-- horsies_monitoring_workflow_node: newest text core/baseline/0007_scheduler_monitoring_functions.sql:1520
CREATE OR REPLACE FUNCTION horsies_monitoring_workflow_node(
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
    is_workflow_task boolean,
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
        RAISE EXCEPTION 'horsies_monitoring_workflow_node: the workflow id and the task index are required'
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
               NULL::boolean, NULL::integer, NULL::integer, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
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
               NULL::boolean, NULL::integer, NULL::integer, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
               NULL::timestamptz, NULL::timestamptz, NULL::character varying, NULL::character varying,
               NULL::integer, NULL::character varying, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::text,
               NULL::text, NULL::text, NULL::smallint, NULL::bytea, NULL::bytea, NULL::smallint, NULL::bytea,
               NULL::bytea, NULL::uuid, NULL::integer, NULL::text, NULL::bytea;
        RETURN;
    END IF;
    RETURN QUERY
    SELECT 'NODE'::text, v_node.node_index, v_node.node_id, v_node.task_name, v_node.status,
           v_node.node_kind = 'CHILD_GRAPH', v_node.task_id, v_node.result,
           d.location, d.task_id, d.task_name, d.queue_name, d.priority, d.status, d.is_workflow_task,
           d.retry_count, d.max_retries, d.sent_at, d.enqueued_at, d.claimed_at, d.started_at, d.good_until,
           d.worker_id, d.worker_hostname, d.worker_pid, d.worker_process_name, d.next_retry_at, d.execution,
           d.terminal_at, d.terminalization_kind, d.error_code, d.final_failed_reason, d.result_envelope_version,
           d.result_payload, d.result_digest, d.attempt_archive_version, d.attempt_snapshot,
           d.attempt_snapshot_digest, d.workflow_id, d.workflow_task_index, d.absence_reason, d.trace_id
    FROM horsies_monitoring_task_detail(v_node.task_id, FALSE, TRUE) AS d;
END;
$$;

-- horsies_monitoring_task_detail: newest text core/migrations/1001_lifecycle_record.sql:2246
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
    is_workflow_task boolean,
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
    SELECT 'LIVE'::text, t.id, t.task_name, t.queue_name, t.priority, t.status::text, t.is_workflow_task,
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
               v_row.status::text, v_row.is_workflow_task, v_row.retry_count, v_row.max_retries, v_row.sent_at,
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
           NULL::boolean, NULL::integer, NULL::integer, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
           NULL::timestamptz, NULL::timestamptz, NULL::character varying, NULL::character varying, NULL::integer,
           NULL::character varying, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::text, NULL::text,
           NULL::text, NULL::smallint, NULL::bytea, NULL::bytea, NULL::smallint, NULL::bytea, NULL::bytea,
           NULL::uuid, NULL::integer,
           horsies_task_absence_reason(p_task_id), NULL::bytea;
END;
$$;

-- horsies_workflow_record_failure: newest text core/migrations/1001_lifecycle_record.sql:2380
CREATE OR REPLACE FUNCTION horsies_workflow_record_failure(p_workflow_id uuid, p_error text) RETURNS boolean
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_on_error text;
    v_error text;
    v_paused uuid[];
BEGIN
    SELECT w.on_error INTO v_on_error FROM horsies_runs w WHERE w.id = p_workflow_id;
    CASE v_on_error
        WHEN 'fail' THEN
            SELECT horsies_workflow_err_slot(n.result) INTO v_error
            FROM horsies_graph_nodes n
            WHERE n.run_id = p_workflow_id AND n.status = 'FAILED'
            ORDER BY n.node_index
            LIMIT 1;
            UPDATE horsies_runs
            SET error = coalesce(v_error, error), updated_at = now()
            WHERE id = p_workflow_id AND status = 'ACTIVE';
            RETURN TRUE;
        WHEN 'pause' THEN
            UPDATE horsies_runs
            SET status = 'PAUSED', error = coalesce(p_error, error), updated_at = now()
            WHERE id = p_workflow_id AND status = 'ACTIVE';
            IF FOUND THEN
                v_paused := ARRAY[p_workflow_id]
                    || horsies_workflow_move_descendants(p_workflow_id, 'ACTIVE', 'PAUSED');
                INSERT INTO horsies_run_events (
                    run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
                    terminalization_kind, run_level_run_id
                )
                SELECT p.id, nextval('horsies_run_event_id'), 'RUN_PAUSED', now(), NULL, NULL, NULL, NULL, p.id
                FROM unnest(v_paused) WITH ORDINALITY AS p(id, position)
                ORDER BY p.position;
            END IF;
            RETURN FALSE;
    END CASE;
END;
$$;

-- horsies_workflow_promote_level: newest text core/migrations/1001_lifecycle_record.sql:2435
CREATE OR REPLACE FUNCTION horsies_workflow_promote_level(
    p_workflow_id uuid, p_sources integer[], p_candidates integer[],
    OUT skipped integer[], OUT enqueued integer[]
)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    WITH evaluated AS (
        SELECT d.id,
               CASE d.join_type
                   WHEN 'all' THEN CASE WHEN c.terminal = c.total THEN 'MET' ELSE 'WAIT' END
                   WHEN 'any' THEN CASE
                       WHEN c.completed >= 1 THEN 'MET'
                       WHEN c.terminal = c.total THEN 'IMPOSSIBLE'
                       ELSE 'WAIT'
                   END
                   WHEN 'quorum' THEN CASE
                       WHEN c.completed >= d.min_success THEN 'MET'
                       WHEN c.completed + (c.total - c.terminal) < d.min_success THEN 'IMPOSSIBLE'
                       ELSE 'WAIT'
                   END
               END AS join_verdict,
               d.join_type = 'all' AND c.failed_or_skipped > 0 AND d.allow_failed_dependencies <> 'ALL' AS skip_after_ready,
               d.context_from IS NOT NULL
                   AND c.ctx_terminal < cardinality(d.context_from) AS ctx_waiting
        FROM horsies_graph_nodes d
        CROSS JOIN LATERAL (
            SELECT cardinality(d.dependencies) AS total,
                   count(*) FILTER (WHERE s.status IN ('COMPLETED', 'FAILED', 'SKIPPED')) AS terminal,
                   count(*) FILTER (WHERE s.status = 'COMPLETED') AS completed,
                   count(*) FILTER (WHERE s.status IN ('FAILED', 'SKIPPED')) AS failed_or_skipped,
                   count(*) FILTER (
                       WHERE s.status IN ('COMPLETED', 'FAILED', 'SKIPPED')
                         AND s.node_id = ANY(d.context_from)
                   ) AS ctx_terminal
            FROM horsies_graph_nodes s
            WHERE s.run_id = d.run_id
              AND s.node_index = ANY(d.dependencies)
        ) c
        WHERE d.run_id = p_workflow_id
          AND d.status = 'PENDING'
          AND (d.dependencies && p_sources OR d.node_index = ANY(p_candidates))
    ),
    skip_write AS (
        UPDATE horsies_graph_nodes n
        SET status = 'SKIPPED', completed_at = now()
        FROM evaluated e
        WHERE n.id = e.id
          AND n.status = 'PENDING'
          AND (e.join_verdict = 'IMPOSSIBLE' OR (e.join_verdict = 'MET' AND NOT e.ctx_waiting AND e.skip_after_ready))
        RETURNING n.node_index
    ),
    enqueue_write AS (
        UPDATE horsies_graph_nodes n
        SET status = 'ENQUEUED', started_at = now()
        FROM evaluated e
        WHERE n.id = e.id
          AND n.status = 'PENDING'
          AND e.join_verdict = 'MET' AND NOT e.ctx_waiting AND NOT e.skip_after_ready
        RETURNING n.id, n.node_index, n.node_kind
    ),
    enqueue_event AS (
        INSERT INTO horsies_run_events (
            run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
            terminalization_kind
        )
        SELECT p_workflow_id, nextval('horsies_run_event_id'), 'NODE_ENQUEUED', now(), q.id, NULL, NULL, NULL
        FROM enqueue_write q
        WHERE q.node_kind = 'CHILD_GRAPH'
        ORDER BY q.node_index
    )
    SELECT (SELECT coalesce(array_agg(s.node_index ORDER BY s.node_index), ARRAY[]::integer[]) FROM skip_write s),
           (SELECT coalesce(array_agg(q.node_index ORDER BY q.node_index), ARRAY[]::integer[]) FROM enqueue_write q)
    INTO skipped, enqueued;
END;
$$;

-- horsies_workflow_promote: newest text core/migrations/1001_lifecycle_record.sql:2538
CREATE OR REPLACE FUNCTION horsies_workflow_promote(
    p_workflow_id uuid,
    p_source_indexes integer[],
    p_candidate_indexes integer[],
    p_ready_indexes integer[]
) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 10002;
    v_wf record;
    v_sources integer[] := coalesce(p_source_indexes, ARRAY[]::integer[]);
    v_candidates integer[] := coalesce(p_candidate_indexes, ARRAY[]::integer[]);
    v_new integer[] := ARRAY[]::integer[];
    v_enqueued integer[] := ARRAY[]::integer[];
    v_failed integer[];
    v_level record;
    v_levels integer := 0;
BEGIN
    SELECT w.status, w.on_error
    INTO v_wf
    FROM horsies_runs w
    WHERE w.id = p_workflow_id;
    IF NOT FOUND OR v_wf.status <> 'ACTIVE' THEN
        RETURN;
    END IF;

    IF cardinality(p_ready_indexes) > 0 THEN
        WITH moved AS (
            UPDATE horsies_graph_nodes n
            SET status = 'ENQUEUED', started_at = now()
            WHERE n.run_id = p_workflow_id AND n.node_index = ANY(p_ready_indexes) AND n.status = 'READY'
            RETURNING n.id, n.node_index, n.node_kind
        ),
        moved_event AS (
            INSERT INTO horsies_run_events (
                run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
                terminalization_kind
            )
            SELECT p_workflow_id, nextval('horsies_run_event_id'), 'NODE_ENQUEUED', now(), moved.id, NULL,
                   NULL, NULL
            FROM moved
            WHERE moved.node_kind = 'CHILD_GRAPH'
            ORDER BY moved.node_index
        )
        SELECT coalesce(array_agg(moved.node_index ORDER BY moved.node_index), ARRAY[]::integer[])
        INTO v_new FROM moved;
    END IF;

    LOOP
        v_levels := v_levels + 1;
        IF v_levels > c_max_levels THEN
            RAISE EXCEPTION 'workflow % promotion passed % levels', p_workflow_id, c_max_levels
                USING ERRCODE = 'program_limit_exceeded';
        END IF;
        IF cardinality(v_new) > 0 THEN
            v_enqueued := v_enqueued || v_new;
            v_failed := horsies_workflow_fail_unbuildable(p_workflow_id, v_new, v_wf.on_error);
            IF cardinality(v_failed) > 0 THEN
                IF NOT horsies_workflow_record_failure(
                    p_workflow_id,
                    (SELECT horsies_workflow_err_slot(n.result) FROM horsies_graph_nodes n
                     WHERE n.run_id = p_workflow_id AND n.node_index = v_failed[1])
                ) THEN
                    WITH back_to_ready AS (
                        UPDATE horsies_graph_nodes n
                        SET status = 'READY', started_at = NULL
                        WHERE n.run_id = p_workflow_id
                          AND n.node_index = ANY(v_enqueued)
                          AND n.status = 'ENQUEUED'
                          AND n.task_id IS NULL
                          AND n.child_run_id IS NULL
                        RETURNING n.id, n.node_index
                    )
                    INSERT INTO horsies_run_events (
                        run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
                        terminalization_kind
                    )
                    SELECT p_workflow_id, nextval('horsies_run_event_id'), 'NODE_READY', now(),
                           back_to_ready.id, NULL, NULL, NULL
                    FROM back_to_ready
                    ORDER BY back_to_ready.node_index;
                    RETURN;
                END IF;
                v_sources := v_sources || v_failed;
            END IF;
        END IF;
        EXIT WHEN cardinality(v_sources) = 0 AND cardinality(v_candidates) = 0;
        SELECT * INTO v_level FROM horsies_workflow_promote_level(p_workflow_id, v_sources, v_candidates);
        v_new := v_level.enqueued;
        v_sources := v_level.skipped;
        v_candidates := ARRAY[]::integer[];
    END LOOP;

    PERFORM horsies_workflow_node_tasks_insert(p_workflow_id, v_enqueued, now());
    RETURN QUERY SELECT * FROM horsies_workflow_child_start_rows(p_workflow_id, v_enqueued);
END;
$$;

-- horsies_monitoring_workflow_run: newest text core/migrations/1001_lifecycle_record.sql:3307
CREATE OR REPLACE FUNCTION horsies_monitoring_workflow_run(p_workflow_id uuid)
RETURNS TABLE (
    row_kind text,
    row_position integer,
    workflow_id uuid,
    workflow_name character varying,
    definition_key character varying,
    status text,
    created_at timestamp with time zone,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    task_index integer,
    node_id character varying,
    task_name character varying,
    dependencies integer[],
    allow_failed_deps boolean,
    is_subworkflow boolean,
    sub_workflow_id uuid,
    child_total bigint,
    child_failed bigint,
    trace_id bytea,
    as_of timestamp with time zone,
    captured_since timestamp with time zone,
    timing_rows text,
    node_created_at timestamp with time zone,
    node_task_id uuid,
    child_created_at timestamp with time zone,
    child_completed_at timestamp with time zone,
    event_id bigint,
    event_kind text,
    occurred_at timestamp with time zone,
    terminalization_kind text,
    location text,
    task_id uuid,
    enqueued_at timestamp with time zone,
    claimed_at timestamp with time zone,
    attempt_archive_version smallint,
    attempt_snapshot bytea,
    attempt_snapshot_digest bytea
)
    LANGUAGE plpgsql STABLE
AS $$
#variable_conflict use_column
DECLARE
    c_max_nodes CONSTANT integer := 10000;
    c_max_events CONSTANT integer := 100000;
    c_capture_version CONSTANT bigint := 1001;
    v_as_of timestamp with time zone;
    v_created_at timestamp with time zone;
    v_captured_since timestamp with time zone;
    v_event_rows bigint;
    v_timing_rows text;
    v_node_rows bigint;
BEGIN
    IF p_workflow_id IS NULL THEN
        RAISE EXCEPTION 'horsies_monitoring_workflow_run: the workflow id is required'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    v_as_of := clock_timestamp();
    SELECT w.created_at INTO v_created_at FROM horsies_runs AS w WHERE w.id = p_workflow_id;
    IF NOT FOUND THEN
        RETURN QUERY
        SELECT 'ABSENT'::text, NULL::integer, p_workflow_id, NULL::character varying, NULL::character varying,
               NULL::text, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz, NULL::integer,
               NULL::character varying, NULL::character varying, NULL::integer[], NULL::boolean, NULL::boolean,
               NULL::uuid, NULL::bigint, NULL::bigint, NULL::bytea,
               NULL::timestamptz, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::uuid, NULL::timestamptz,
               NULL::timestamptz, NULL::bigint, NULL::text, NULL::timestamptz, NULL::text, NULL::text, NULL::uuid,
               NULL::timestamptz, NULL::timestamptz, NULL::smallint, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;
    SELECT m.installed_on INTO v_captured_since FROM horsies_migrations AS m WHERE m.version = c_capture_version;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'horsies_monitoring_workflow_run: no bookkeeping row of migration % records the start of '
            'the lifecycle record', c_capture_version
            USING ERRCODE = 'data_corrupted';
    END IF;
    IF v_created_at < v_captured_since THEN
        v_timing_rows := 'BEFORE_CAPTURE';
    ELSE
        SELECT count(*) INTO v_event_rows
        FROM (
            SELECT 1 FROM horsies_run_events AS e WHERE e.run_id = p_workflow_id LIMIT c_max_events + 1
        ) AS bounded;
        v_timing_rows := CASE WHEN v_event_rows > c_max_events THEN 'BOUND_EXCEEDED' ELSE 'INCLUDED' END;
    END IF;

    RETURN QUERY
    SELECT 'RUN'::text, 0, w.id, w.name, w.definition_key, w.status::text, w.created_at, NULL::timestamptz,
           w.completed_at, NULL::integer, NULL::character varying, NULL::character varying, NULL::integer[],
           NULL::boolean, NULL::boolean, NULL::uuid, NULL::bigint, NULL::bigint, w.trace_id,
           v_as_of, v_captured_since, v_timing_rows, NULL::timestamptz, NULL::uuid, NULL::timestamptz,
           NULL::timestamptz, NULL::bigint, NULL::text, NULL::timestamptz, NULL::text, NULL::text, NULL::uuid,
           NULL::timestamptz, NULL::timestamptz, NULL::smallint, NULL::bytea, NULL::bytea
    FROM horsies_runs AS w
    WHERE w.id = p_workflow_id;

    RETURN QUERY
    SELECT 'NODE'::text, (row_number() OVER (ORDER BY n.node_index))::integer, NULL::uuid,
           NULL::character varying, NULL::character varying, n.status::text, NULL::timestamptz, n.started_at,
           n.completed_at, n.node_index, n.node_id, n.task_name, n.dependencies, (n.allow_failed_dependencies = 'ALL'),
           n.node_kind = 'CHILD_GRAPH', n.child_run_id, child.node_total, child.failed_total, NULL::bytea,
           NULL::timestamptz, NULL::timestamptz, NULL::text, n.created_at, n.task_id, child_run.created_at,
           child_run.completed_at, NULL::bigint, NULL::text, NULL::timestamptz, NULL::text, NULL::text, NULL::uuid,
           NULL::timestamptz, NULL::timestamptz, NULL::smallint, NULL::bytea, NULL::bytea
    FROM horsies_graph_nodes AS n
    LEFT JOIN LATERAL (
        SELECT count(*) AS node_total, count(*) FILTER (WHERE c.status = 'FAILED') AS failed_total
        FROM horsies_graph_nodes AS c
        WHERE n.node_kind = 'CHILD_GRAPH' AND c.run_id = n.child_run_id
        HAVING count(*) > 0
    ) AS child ON TRUE
    LEFT JOIN horsies_runs AS child_run ON child_run.id = n.child_run_id
    WHERE n.run_id = p_workflow_id
    ORDER BY n.node_index
    LIMIT c_max_nodes + 1;
    GET DIAGNOSTICS v_node_rows = ROW_COUNT;
    IF v_node_rows > c_max_nodes THEN
        RAISE EXCEPTION 'horsies_monitoring_workflow_run: run % has more than % nodes', p_workflow_id, c_max_nodes
            USING ERRCODE = 'data_corrupted';
    END IF;
    IF v_timing_rows <> 'INCLUDED' THEN
        RETURN;
    END IF;

    RETURN QUERY
    SELECT 'EVENT'::text, (v_node_rows + row_number() OVER (ORDER BY e.event_id))::integer, NULL::uuid,
           NULL::character varying, NULL::character varying, NULL::text, NULL::timestamptz, NULL::timestamptz,
           NULL::timestamptz, event_node.node_index, NULL::character varying, NULL::character varying, NULL::integer[],
           NULL::boolean, NULL::boolean, NULL::uuid, NULL::bigint, NULL::bigint, NULL::bytea,
           NULL::timestamptz, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::uuid, NULL::timestamptz,
           NULL::timestamptz, e.event_id, e.event_kind::text, e.occurred_at, e.terminalization_kind::text,
           NULL::text, e.task_id, NULL::timestamptz, NULL::timestamptz, NULL::smallint, NULL::bytea, NULL::bytea
    FROM horsies_run_events AS e
    LEFT JOIN horsies_graph_nodes AS event_node ON event_node.id = e.graph_node_row_id
    WHERE e.run_id = p_workflow_id
    ORDER BY e.event_id;
    GET DIAGNOSTICS v_event_rows = ROW_COUNT;

    -- The live tasks in node order, then the moved tasks in event order. The live row and its attempt rows are read
    -- in this snapshot, so a task is LIVE here or has its TASK_MOVED event, never both.
    RETURN QUERY
    SELECT 'TASK'::text,
           (v_node_rows + v_event_rows + row_number() OVER (ORDER BY t.source_order, t.item_order))::integer,
           NULL::uuid, NULL::character varying, NULL::character varying, t.task_status, t.task_created_at,
           t.task_started_at, NULL::timestamptz, NULL::integer, NULL::character varying, NULL::character varying,
           NULL::integer[], NULL::boolean, NULL::boolean, NULL::uuid, NULL::bigint, NULL::bigint, NULL::bytea,
           NULL::timestamptz, NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::uuid, NULL::timestamptz,
           NULL::timestamptz, NULL::bigint, NULL::text, NULL::timestamptz, NULL::text, t.task_location, t.item_task_id,
           t.task_enqueued_at, t.task_claimed_at, t.archive_version, t.archive_payload, t.archive_digest
    FROM (
        SELECT 1 AS source_order, n.node_index::bigint AS item_order, 'LIVE'::text AS task_location,
               live.id AS item_task_id, live.status::text AS task_status, live.created_at AS task_created_at,
               live.enqueued_at AS task_enqueued_at, live.claimed_at AS task_claimed_at,
               live.started_at AS task_started_at, 2::smallint AS archive_version,
               horsies_encode_attempt_archive(live) AS archive_payload, NULL::bytea AS archive_digest
        FROM horsies_graph_nodes AS n
        JOIN horsies_tasks AS live ON live.id = n.task_id
        WHERE n.run_id = p_workflow_id
        UNION ALL
        SELECT 2, moved.event_id, CASE WHEN h.task_id IS NULL THEN 'PRUNED' ELSE 'HISTORY' END, moved.task_id,
               NULL::text, h.created_at, h.enqueued_at, h.claimed_at, h.started_at, h.attempt_archive_version,
               h.attempt_snapshot, h.attempt_snapshot_digest
        FROM horsies_run_events AS moved
        LEFT JOIN LATERAL (
            SELECT hr.task_id, hr.created_at, hr.enqueued_at, hr.claimed_at, hr.started_at,
                   hr.attempt_archive_version, hr.attempt_snapshot, hr.attempt_snapshot_digest
            FROM horsies_task_history AS hr
            WHERE hr.retention_class_key = moved.history_class
              AND hr.terminal_at = moved.occurred_at
              AND hr.task_id = moved.task_id
        ) AS h ON TRUE
        WHERE moved.run_id = p_workflow_id AND moved.event_kind = 'TASK_MOVED'
    ) AS t
    ORDER BY t.source_order, t.item_order;
END;
$$;

-- horsies_workflow_start_top_row: newest text core/migrations/1002_workflow_start_command_fingerprint.sql:87
CREATE OR REPLACE FUNCTION horsies_workflow_start_top_row(
    p_workflow_ids uuid[], p_names text[], p_definition_keys text[], p_on_errors text[],
    p_output_task_indexes integer[], p_success_policies text[], p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[], p_depths integer[], p_sent_at timestamp with time zone,
    p_root_workflow_id uuid, p_trace_carrier text, p_trace_id bytea,
    p_command_fingerprint_version smallint, p_command_fingerprint bytea
) RETURNS boolean
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_inserted uuid;
BEGIN
    INSERT INTO horsies_runs (
        id, name, definition_key, status, on_error, output_node_index, success_policy, result, error,
        parent_run_id, parent_node_index, root_run_id, depth, sent_at, created_at, started_at,
        completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint, form, build_stage
    ) VALUES (
        p_workflow_ids[1], p_names[1], p_definition_keys[1], 'ACTIVE', p_on_errors[1], p_output_task_indexes[1],
        p_success_policies[1]::jsonb, NULL, NULL, p_parent_workflow_ids[1], p_parent_task_indexes[1],
        p_root_workflow_id, p_depths[1], p_sent_at, now(), now(), NULL, now(), p_trace_carrier, p_trace_id,
        p_command_fingerprint_version, p_command_fingerprint, 'GRAPH', 'BUILT'
    )
    ON CONFLICT (id) DO UPDATE SET updated_at = horsies_runs.updated_at WHERE false
    RETURNING id INTO v_inserted;
    RETURN v_inserted IS NOT NULL;
END;
$$;

-- horsies_workflow_start_child_row: newest text core/migrations/1002_workflow_start_command_fingerprint.sql:126
CREATE OR REPLACE FUNCTION horsies_workflow_start_child_row(
    p_position integer, p_workflow_ids uuid[], p_names text[], p_definition_keys text[], p_on_errors text[],
    p_output_task_indexes integer[], p_success_policies text[], p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[], p_depths integer[], p_sent_at timestamp with time zone,
    p_root_workflow_id uuid, p_trace_carrier text, p_trace_id bytea
) RETURNS uuid
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_child uuid := p_workflow_ids[p_position];
    v_linked integer;
BEGIN
    INSERT INTO horsies_runs (
        id, name, definition_key, status, on_error, output_node_index, success_policy, result, error,
        parent_run_id, parent_node_index, root_run_id, depth, sent_at, created_at, started_at,
        completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint, form, build_stage
    ) VALUES (
        v_child, p_names[p_position], p_definition_keys[p_position], 'ACTIVE', p_on_errors[p_position],
        p_output_task_indexes[p_position], p_success_policies[p_position]::jsonb, NULL, NULL,
        p_parent_workflow_ids[p_position], p_parent_task_indexes[p_position], p_root_workflow_id,
        p_depths[p_position], p_sent_at, now(), now(), NULL, now(), p_trace_carrier, p_trace_id, NULL, NULL, 'GRAPH', 'BUILT'
    );
    UPDATE horsies_graph_nodes n
    SET status = 'RUNNING', child_run_id = v_child, started_at = now()
    WHERE n.run_id = p_parent_workflow_ids[p_position] AND n.node_index = p_parent_task_indexes[p_position]
      AND n.status = 'READY' AND n.node_kind = 'CHILD_GRAPH' AND n.child_run_id IS NULL AND cardinality(n.dependencies) = 0;
    GET DIAGNOSTICS v_linked = ROW_COUNT;
    IF v_linked <> 1 THEN
        RAISE EXCEPTION 'the start linked % nodes to child workflow %', v_linked, v_child
            USING ERRCODE = 'internal_error';
    END IF;
    RETURN v_child;
END;
$$;

-- horsies_workflow_child_start: newest text core/migrations/1002_workflow_start_command_fingerprint.sql:369
CREATE OR REPLACE FUNCTION horsies_workflow_child_start(
    p_parent_workflow_id uuid,
    p_parent_task_index integer,
    p_outcome_kind text,
    p_failure_result text,
    p_sent_at timestamp with time zone,
    p_workflow_ids uuid[],
    p_names text[],
    p_definition_keys text[],
    p_on_errors text[],
    p_output_task_indexes integer[],
    p_success_policies text[],
    p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[],
    p_depths integer[],
    p_node_workflow_ids uuid[],
    p_node_task_indexes integer[],
    p_node_ids text[],
    p_node_task_names text[],
    p_node_inputs text[],
    p_node_queue_names text[],
    p_node_priorities integer[],
    p_node_dependencies text[],
    p_node_args_from text[],
    p_node_workflow_ctx_from text[],
    p_node_allow_failed_deps boolean[],
    p_node_join_types text[],
    p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[],
    p_node_executions text[],
    p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[],
    p_node_is_subworkflow boolean[],
    p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[],
    p_node_sub_workflow_params text[],
    p_failed_workflow_ids uuid[],
    p_failed_task_indexes integer[],
    p_failed_results text[]
) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_parent record;
    v_node record;
    v_child uuid := p_workflow_ids[1];
BEGIN
    PERFORM horsies_workflow_require(
        p_parent_workflow_id IS NOT NULL AND p_parent_task_index IS NOT NULL,
        'the parent workflow id and task index must not be NULL'
    );
    PERFORM horsies_workflow_require(
        p_outcome_kind IN ('TREE', 'FAILURE'), 'the outcome kind must be TREE or FAILURE'
    );
    CASE p_outcome_kind
        WHEN 'TREE' THEN
            PERFORM horsies_workflow_require(
                p_failure_result IS NULL AND p_sent_at IS NOT NULL,
                'a TREE child start takes sent_at and no failure result'
            );
            PERFORM horsies_workflow_tree_check(
                p_parent_workflow_id, p_parent_task_index, p_depths[1],
                p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids, p_node_task_indexes,
                p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
                p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_deps,
                p_node_join_types, p_node_min_successes, p_node_task_options, p_node_max_retries, p_node_executions,
                p_node_good_untils, p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params, p_failed_workflow_ids, p_failed_task_indexes,
                p_failed_results
            );
        WHEN 'FAILURE' THEN
            PERFORM horsies_workflow_require(
                p_sent_at IS NULL AND num_nonnulls(
                    p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                    p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids, p_node_task_indexes,
                    p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
                    p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_deps,
                    p_node_join_types, p_node_min_successes, p_node_task_options, p_node_max_retries, p_node_executions,
                    p_node_good_untils, p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                    p_node_sub_definition_keys, p_node_sub_workflow_params, p_failed_workflow_ids,
                    p_failed_task_indexes, p_failed_results
                ) = 0,
                'a FAILURE child start takes the failure result alone'
            );
            PERFORM horsies_workflow_require(
                horsies_workflow_result_kind(p_failure_result) = 'ERROR',
                'the failure result of a child start must be an error envelope'
            );
    END CASE;

    SELECT w.status, w.depth, coalesce(w.root_run_id, w.id) AS root_run_id, w.trace_carrier, w.trace_id
    INTO v_parent
    FROM horsies_runs w
    WHERE w.id = p_parent_workflow_id
    FOR UPDATE;
    SELECT n.id, n.status, n.node_kind, n.child_run_id INTO v_node
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_parent_workflow_id AND n.node_index = p_parent_task_index
    FOR UPDATE;
    IF v_node.id IS NULL OR v_node.node_kind <> 'CHILD_GRAPH' OR v_node.status <> 'ENQUEUED'
       OR v_node.child_run_id IS NOT NULL THEN
        RETURN NEXT horsies_workflow_outcome_row('STALE', p_parent_workflow_id, FALSE, v_node.status::text);
        RETURN;
    END IF;
    IF v_parent.status <> 'ACTIVE' THEN
        UPDATE horsies_graph_nodes n SET status = 'READY', started_at = NULL WHERE n.id = v_node.id;
        INSERT INTO horsies_run_events (
            run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
            terminalization_kind
        )
        VALUES (
            p_parent_workflow_id, nextval('horsies_run_event_id'), 'NODE_READY', now(), v_node.id, NULL, NULL,
            NULL
        );
        RETURN NEXT horsies_workflow_outcome_row(
            'WORKFLOW_NOT_RUNNING', p_parent_workflow_id, FALSE, v_parent.status::text
        );
        RETURN;
    END IF;

    CASE p_outcome_kind
        WHEN 'TREE' THEN
            PERFORM horsies_workflow_require(
                p_depths[1] = v_parent.depth + 1,
                'the child row must have the depth of its parent workflow plus one'
            );
            IF NOT horsies_workflow_start_top_row(
                p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_parent.root_run_id,
                v_parent.trace_carrier, v_parent.trace_id, NULL, NULL
            ) THEN
                RAISE EXCEPTION 'child workflow % of workflow % node % exists already', v_child, p_parent_workflow_id,
                    p_parent_task_index USING ERRCODE = 'unique_violation';
            END IF;
            UPDATE horsies_graph_nodes n SET status = 'RUNNING', child_run_id = v_child WHERE n.id = v_node.id;
            RETURN QUERY SELECT * FROM horsies_workflow_start_tree(
                v_child, 1, v_child,
                p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_parent.root_run_id,
                v_parent.trace_carrier, v_parent.trace_id,
                p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
                p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from,
                p_node_workflow_ctx_from, p_node_allow_failed_deps, p_node_join_types, p_node_min_successes,
                p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
                p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params, p_failed_workflow_ids, p_failed_task_indexes,
                p_failed_results
            );
            IF EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = v_child AND w.status IN ('COMPLETED', 'FAILED'))
            THEN
                RETURN QUERY SELECT * FROM horsies_workflow_child_finish(v_child) AS r WHERE r.row_kind <> 'OUTCOME';
            END IF;
            RETURN NEXT horsies_workflow_outcome_row('STARTED', p_parent_workflow_id, TRUE, NULL);
        WHEN 'FAILURE' THEN
            UPDATE horsies_graph_nodes n
            SET status = 'FAILED', result = p_failure_result, completed_at = now()
            WHERE n.id = v_node.id;
            RETURN QUERY SELECT * FROM horsies_workflow_progress(p_parent_workflow_id, p_parent_task_index, 'READ');
            RETURN NEXT horsies_workflow_outcome_row('NODE_FAILED', p_parent_workflow_id, TRUE, NULL);
    END CASE;
END;
$$;

-- horsies_task_error_envelope: newest text core/migrations/1007_sub_workflow_failed_code.sql:40
CREATE OR REPLACE FUNCTION horsies_task_error_envelope(
    p_error_code text,
    p_message text,
    p_data text,
    p_sub_workflow_id uuid,
    p_sub_workflow_summary text
) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    PERFORM horsies_workflow_require(
        p_error_code IN (
            'UPSTREAM_SKIPPED', 'RUN_OUTPUT_SKIPPED', 'RUN_SUCCESS_CASE_NOT_MET',
            'RESULT_DESERIALIZATION_ERROR', 'CHILD_RUN_FAILED', 'CHILD_GRAPH_DEPTH_LIMIT_REACHED',
            'RUN_ENQUEUE_FAILED', 'RUN_RECOVERY_LIMIT_REACHED', 'WORKER_SERIALIZATION_ERROR'
        ),
        format('engine error code %L is not in the engine catalog', p_error_code)
    );
    PERFORM horsies_workflow_require(p_message IS NOT NULL, 'engine error message is NULL');
    PERFORM horsies_workflow_require(
        (p_sub_workflow_id IS NULL) = (p_sub_workflow_summary IS NULL)
        AND ((p_sub_workflow_id IS NOT NULL) = (p_error_code = 'CHILD_RUN_FAILED')),
        'sub_workflow_id and sub_workflow_summary are set together, only for CHILD_RUN_FAILED'
    );
    RETURN '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":'
        || to_json(p_error_code)::text
        || '},"data":' || coalesce(p_data, 'null')
        || ',"message":' || to_json(p_message)::text
        || CASE
            WHEN p_sub_workflow_id IS NULL THEN ''
            ELSE ',"child_run_id":' || to_json(p_sub_workflow_id::text)::text
                || ',"child_run_summary":' || p_sub_workflow_summary
        END
        || '}}';
END;
$$;

-- horsies_workflow_try_complete: newest text core/migrations/1009_outputless_plain_result.sql:121
CREATE OR REPLACE FUNCTION horsies_workflow_try_complete(p_workflow_id uuid) RETURNS text
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_wf record;
    v_live bigint;
    v_failed bigint;
    v_cases jsonb;
    v_completed jsonb;
    v_succeeded boolean;
BEGIN
    SELECT w.status, w.success_policy, w.output_node_index, w.error INTO v_wf
    FROM horsies_runs w
    WHERE w.id = p_workflow_id;
    IF NOT FOUND OR v_wf.status <> 'ACTIVE' THEN
        RETURN NULL;
    END IF;
    SELECT count(*) FILTER (WHERE n.status IN ('PENDING', 'READY', 'ENQUEUED', 'RUNNING')),
           count(*) FILTER (WHERE n.status = 'FAILED')
    INTO v_live, v_failed
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_workflow_id;
    IF v_live > 0 THEN
        RETURN NULL;
    END IF;

    v_cases := horsies_workflow_success_cases(p_workflow_id, v_wf.success_policy);
    IF v_cases IS NULL THEN
        v_succeeded := v_wf.error IS NULL AND v_failed = 0;
    ELSE
        -- The COMPLETED node indexes as one jsonb array; a case is met when it contains the case's indexes.
        SELECT coalesce(jsonb_agg(n.node_index), '[]'::jsonb) INTO v_completed
        FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id AND n.status = 'COMPLETED';
        v_succeeded := EXISTS (
            SELECT 1
            FROM jsonb_array_elements(v_cases) AS c(success_case)
            WHERE jsonb_array_length(c.success_case -> 'required_indices') > 0
              AND (c.success_case -> 'required_indices') <@ v_completed
        );
    END IF;

    IF v_succeeded THEN
        UPDATE horsies_runs
        SET status = 'COMPLETED',
            result = CASE
                WHEN v_wf.output_node_index IS NULL THEN '{"__h_task_result__":true,"ok":null,"err":null}'
                ELSE horsies_workflow_explicit_output(p_workflow_id, v_wf.output_node_index)
            END,
            completed_at = now(),
            updated_at = now()
        WHERE id = p_workflow_id AND status = 'ACTIVE';
        RETURN 'COMPLETED';
    END IF;
    UPDATE horsies_runs
    SET status = 'FAILED',
        result = NULL,
        error = coalesce(horsies_workflow_failure_error(p_workflow_id, v_wf.success_policy), error),
        completed_at = now(),
        updated_at = now()
    WHERE id = p_workflow_id AND status = 'ACTIVE';
    RETURN 'FAILED';
END;
$$;

-- horsies_workflow_child_node_result: newest text core/migrations/1009_outputless_plain_result.sql:212
CREATE OR REPLACE FUNCTION horsies_workflow_child_node_result(
    p_child_workflow_id uuid,
    OUT node_status text, OUT node_result text, OUT summary text, OUT failure_error text
)
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_child record;
    v_kind text;
    v_error json;
    v_error_summary text;
BEGIN
    SELECT w.status, w.result, w.error,
           count(n.id) AS total,
           count(n.id) FILTER (WHERE n.status = 'COMPLETED') AS completed,
           count(n.id) FILTER (WHERE n.status = 'FAILED') AS failed,
           count(n.id) FILTER (WHERE n.status = 'SKIPPED') AS skipped
    INTO v_child
    FROM horsies_runs w
    LEFT JOIN horsies_graph_nodes n ON n.run_id = w.id
    WHERE w.id = p_child_workflow_id
    GROUP BY w.id;
    v_kind := horsies_workflow_result_kind(v_child.result);
    v_error := horsies_workflow_json_or_null(v_child.error);
    v_error_summary := CASE
        WHEN v_child.error IS NULL THEN NULL
        WHEN v_error IS NULL OR json_typeof(v_error) = 'null' THEN left(v_child.error, 200)
        WHEN json_typeof(v_error) = 'object' AND json_typeof(v_error -> 'message') = 'string'
            THEN v_error ->> 'message'
        ELSE NULL
    END;
    summary := '{"status":' || to_json(v_child.status::text)::text
        || ',"output":' || CASE
            WHEN v_child.status = 'COMPLETED' AND v_kind = 'VALUE' THEN (v_child.result::json -> 'ok')::text
            ELSE 'null'
        END
        || ',"total_nodes":' || v_child.total
        || ',"completed_nodes":' || v_child.completed
        || ',"failed_nodes":' || v_child.failed
        || ',"skipped_nodes":' || v_child.skipped
        || ',"error_summary":' || coalesce(to_json(v_error_summary)::text, 'null') || '}';
    IF v_child.status <> 'COMPLETED' THEN
        node_status := 'FAILED';
        node_result := horsies_task_error_envelope(
            'CHILD_RUN_FAILED',
            format('Subworkflow %s failed with status %s', p_child_workflow_id, v_child.status),
            NULL, p_child_workflow_id, summary
        );
        failure_error := (horsies_task_error_envelope(
            'CHILD_RUN_FAILED', format('Subworkflow %s failed', p_child_workflow_id), NULL, p_child_workflow_id,
            summary
        )::json -> 'err')::text;
        RETURN;
    END IF;
    CASE v_kind
        WHEN 'VALUE' THEN
            node_status := 'COMPLETED';
            node_result := v_child.result;
        WHEN 'ERROR' THEN
            node_status := 'FAILED';
            node_result := v_child.result;
        WHEN 'ABSENT', 'UNREADABLE' THEN
            node_status := 'FAILED';
            node_result := horsies_task_error_envelope(
                'RESULT_DESERIALIZATION_ERROR',
                format('Child workflow %s is COMPLETED and its stored result does not parse', p_child_workflow_id),
                '{"run_id":' || to_json(p_child_workflow_id::text)::text || '}',
                NULL, NULL
            );
    END CASE;
    failure_error := horsies_workflow_err_slot(node_result);
END;
$$;

-- horsies_workflow_start: newest text core/migrations/1012_release_line.sql:1537
CREATE OR REPLACE FUNCTION horsies_workflow_start(
    p_workflow_ids uuid[],
    p_names text[],
    p_definition_keys text[],
    p_on_errors text[],
    p_output_task_indexes integer[],
    p_success_policies text[],
    p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[],
    p_depths integer[],
    p_sent_at timestamp with time zone,
    p_node_workflow_ids uuid[],
    p_node_task_indexes integer[],
    p_node_ids text[],
    p_node_task_names text[],
    p_node_inputs text[],
    p_node_queue_names text[],
    p_node_priorities integer[],
    p_node_dependencies text[],
    p_node_args_from text[],
    p_node_workflow_ctx_from text[],
    p_node_allow_failed_deps boolean[],
    p_node_join_types text[],
    p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[],
    p_node_executions text[],
    p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[],
    p_node_is_subworkflow boolean[],
    p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[],
    p_node_sub_workflow_params text[],
    p_failed_workflow_ids uuid[],
    p_failed_task_indexes integer[],
    p_failed_results text[],
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea,
    p_command_fingerprint_version smallint,
    p_command_fingerprint bytea,
    p_release_line integer
) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_top uuid := p_workflow_ids[1];
    v_stored record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_start');
    PERFORM horsies_workflow_require(p_sent_at IS NOT NULL, 'sent_at must not be NULL');
    PERFORM horsies_workflow_require(
        p_trace_kind IN ('NO_CARRIER', 'CARRIER'), 'the trace kind must be NO_CARRIER or CARRIER'
    );
    CASE p_trace_kind
        WHEN 'NO_CARRIER' THEN
            PERFORM horsies_workflow_require(
                num_nulls(p_trace_carrier, p_trace_id) = 2, 'a start with no carrier has no trace values'
            );
        WHEN 'CARRIER' THEN
            PERFORM horsies_workflow_require(
                num_nulls(p_trace_carrier, p_trace_id) = 0 AND octet_length(p_trace_id) = 16,
                'a start with a carrier names its text and its 16-byte trace id'
            );
    END CASE;
    PERFORM horsies_workflow_require(
        p_command_fingerprint_version IS NOT NULL AND p_command_fingerprint_version > 0
        AND p_command_fingerprint IS NOT NULL AND octet_length(p_command_fingerprint) = 32,
        'a top-level start names its start command: a version above 0 and a 32-byte fingerprint'
    );
    PERFORM horsies_workflow_tree_check(
        NULL, NULL, 0, p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes,
        p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids,
        p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
        p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_deps, p_node_join_types,
        p_node_min_successes, p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
        p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names, p_node_sub_definition_keys,
        p_node_sub_workflow_params, p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );

    IF NOT horsies_workflow_start_top_row(
        p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
        p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_top, p_trace_carrier, p_trace_id,
        p_command_fingerprint_version, p_command_fingerprint
    ) THEN
        -- The conflict locked the row, so it is still there.
        SELECT w.name, w.parent_run_id, w.command_fingerprint_version, w.command_fingerprint
        INTO STRICT v_stored
        FROM horsies_runs w
        WHERE w.id = v_top;
        RETURN NEXT horsies_workflow_outcome_row(
            CASE
                WHEN v_stored.command_fingerprint_version = p_command_fingerprint_version
                     AND v_stored.command_fingerprint = p_command_fingerprint THEN 'EXISTS'
                WHEN v_stored.name <> p_names[1] THEN 'OTHER_NAME'
                WHEN v_stored.parent_run_id IS NOT NULL THEN 'SUB_WORKFLOW'
                WHEN v_stored.command_fingerprint IS NULL THEN 'FINGERPRINT_NOT_STORED'
                ELSE 'OTHER_COMMAND'
            END,
            v_top, FALSE, v_stored.name
        );
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_workflow_start_tree(
        v_top, 1, v_top,
        p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
        p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_top, p_trace_carrier, p_trace_id,
        p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names,
        p_node_priorities, p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from,
        p_node_allow_failed_deps, p_node_join_types, p_node_min_successes, p_node_task_options, p_node_max_retries,
        p_node_executions, p_node_good_untils, p_node_retention_class_keys, p_node_is_subworkflow,
        p_node_sub_workflow_names, p_node_sub_definition_keys, p_node_sub_workflow_params,
        p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );
    RETURN NEXT horsies_workflow_outcome_row('STARTED', v_top, FALSE, NULL);
END;
$$;

-- horsies_workflow_cancel: newest text core/migrations/1012_release_line.sql:1980
CREATE OR REPLACE FUNCTION horsies_workflow_cancel(p_workflow_id uuid, p_release_line integer)
    RETURNS TABLE (outcome text, observed_status text, cancelled_workflow_ids uuid[], cancelled_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_status text;
    v_level uuid[] := ARRAY[p_workflow_id];
    v_tree uuid[] := ARRAY[p_workflow_id];
    v_locked uuid[];
    v_cancelled_tasks uuid[];
    v_levels integer := 0;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_cancel');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::text, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    IF v_status NOT IN ('ACTIVE', 'PAUSED') THEN
        RETURN QUERY SELECT 'NOT_CANCELLABLE'::text, v_status, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    LOOP
        v_levels := v_levels + 1;
        IF v_levels > c_max_levels THEN
            RAISE EXCEPTION 'workflow % has descendants deeper than the depth limit', p_workflow_id
                USING ERRCODE = 'data_corrupted';
        END IF;
        v_level := ARRAY(SELECT w.id FROM horsies_runs w WHERE w.parent_run_id = ANY(v_level) ORDER BY w.id);
        EXIT WHEN cardinality(v_level) = 0;
        v_locked := ARRAY(
            SELECT w.id FROM horsies_runs w
            WHERE w.id = ANY(v_level) AND w.status IN ('ACTIVE', 'PAUSED')
            ORDER BY w.id
            FOR UPDATE
        );
        v_tree := v_tree || v_locked;
    END LOOP;

    PERFORM 1 FROM horsies_tasks t
    JOIN horsies_graph_nodes n ON n.task_id = t.id
    WHERE n.run_id = ANY(v_tree) AND n.status IN ('ENQUEUED', 'RUNNING')
    ORDER BY t.id
    FOR UPDATE OF t;
    PERFORM 1 FROM horsies_graph_nodes n
    WHERE n.run_id = ANY(v_tree) AND n.status IN ('PENDING', 'READY', 'ENQUEUED', 'RUNNING')
    ORDER BY n.id
    FOR UPDATE;

    UPDATE horsies_runs w
    SET status = 'CANCELLED', completed_at = now(), updated_at = now()
    WHERE w.id = ANY(v_tree) AND w.status IN ('ACTIVE', 'PAUSED');
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_cancelled_tasks
    FROM horsies_cancel_nodes_of_cancelled_workflow(v_tree) AS o
    WHERE o.outcome = 'APPLIED';
    UPDATE horsies_graph_nodes n
    SET status = 'SKIPPED', completed_at = now()
    WHERE n.run_id = ANY(v_tree)
      AND (
          n.status IN ('PENDING', 'READY')
          OR (n.status = 'ENQUEUED' AND n.task_id = ANY(v_cancelled_tasks))
          OR (n.status = 'ENQUEUED' AND n.node_kind = 'CHILD_GRAPH' AND n.child_run_id IS NULL)
      );
    RETURN QUERY SELECT 'CANCELLED'::text, 'CANCELLED'::text, v_tree, v_cancelled_tasks;
END;
$$;

-- horsies_workflow_settle_ended_node: newest text core/migrations/1017_workflow_settle_ended_node.sql:91
CREATE OR REPLACE FUNCTION horsies_workflow_settle_ended_node(
    p_workflow_id uuid,
    p_task_index integer
) RETURNS TABLE(outcome text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
#variable_conflict use_column
DECLARE
    v_workflow_status text;
    v_node record;
    v_child record;
    v_child_node record;
    v_provenance record;
BEGIN
    IF num_nulls(p_workflow_id, p_task_index) <> 0 THEN
        RAISE EXCEPTION 'horsies_workflow_settle_ended_node: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT w.status INTO v_workflow_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text;
        RETURN;
    END IF;
    IF v_workflow_status NOT IN ('CANCELLED', 'EXPIRED') THEN
        RETURN QUERY SELECT 'NOT_ENDED'::text;
        RETURN;
    END IF;

    SELECT n.id, n.status, n.node_kind, n.task_id, n.child_run_id INTO v_node
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text;
        RETURN;
    END IF;
    IF v_node.status <> 'RUNNING' THEN
        RETURN QUERY SELECT 'STALE'::text;
        RETURN;
    END IF;

    IF v_node.node_kind = 'CHILD_GRAPH' THEN
        SELECT cw.status, cw.completed_at INTO v_child
        FROM horsies_runs cw
        WHERE cw.id = v_node.child_run_id;
        IF NOT FOUND THEN
            RETURN QUERY SELECT 'STALE'::text;
            RETURN;
        END IF;
        CASE v_child.status
            WHEN 'ACTIVE', 'PAUSED' THEN
                RETURN QUERY SELECT 'CHILD_LIVE'::text;
            WHEN 'COMPLETED', 'FAILED' THEN
                SELECT * INTO v_child_node FROM horsies_workflow_child_node_result(v_node.child_run_id);
                UPDATE horsies_graph_nodes n
                SET status = v_child_node.node_status, result = v_child_node.node_result,
                    child_run_summary = v_child_node.summary,
                    completed_at = coalesce(v_child.completed_at, statement_timestamp())
                WHERE n.id = v_node.id;
                RETURN QUERY SELECT 'CHILD_RESULT_APPLIED'::text;
            WHEN 'CANCELLED', 'EXPIRED' THEN
                UPDATE horsies_graph_nodes n
                SET status = 'SKIPPED', completed_at = coalesce(v_child.completed_at, statement_timestamp())
                WHERE n.id = v_node.id;
                RETURN QUERY SELECT 'SKIPPED_CHILD_ENDED'::text;
        END CASE;
        RETURN;
    END IF;

    IF v_node.task_id IS NULL THEN
        RETURN QUERY SELECT 'STALE'::text;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = v_node.task_id) THEN
        RETURN QUERY SELECT 'TASK_LIVE'::text;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_run_phase2_pending p WHERE p.task_id = v_node.task_id) THEN
        RETURN QUERY SELECT 'PHASE2_OWED'::text;
        RETURN;
    END IF;

    SELECT p.terminal_at, p.terminalization_kind INTO v_provenance
    FROM horsies_task_provenance_staged(v_node.task_id) AS p;
    IF NOT FOUND THEN
        UPDATE horsies_graph_nodes n
        SET status = 'SKIPPED', completed_at = statement_timestamp()
        WHERE n.id = v_node.id;
        RETURN QUERY SELECT 'SKIPPED_TASK_RECORD_ABSENT'::text;
        RETURN;
    END IF;
    IF horsies_terminalization_family(v_provenance.terminalization_kind) IS DISTINCT FROM 'WORKFLOW_CANCEL' THEN
        RAISE EXCEPTION 'workflow % node % is RUNNING with no phase-2 record, and its task % ended with kind %',
            p_workflow_id, p_task_index, v_node.task_id, v_provenance.terminalization_kind
            USING ERRCODE = 'data_corrupted';
    END IF;
    UPDATE horsies_graph_nodes n
    SET status = 'SKIPPED', completed_at = v_provenance.terminal_at
    WHERE n.id = v_node.id;
    RETURN QUERY SELECT 'SKIPPED_TASK_CANCELLED'::text;
END
$$;

-- horsies_workflow_phase2_record_raise: newest text core/migrations/1017_workflow_settle_ended_node.sql:218
CREATE OR REPLACE FUNCTION horsies_workflow_phase2_record_raise(
    p_task_id uuid, p_attempt_bound integer, p_limit_error text, p_limit_node_result text
) RETURNS TABLE (outcome text, attempt_count integer, limit_outcome text, quarantine_verdict text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_pending record;
    v_workflow_status text;
    v_task_index integer;
    v_attempts integer;
    v_limit text;
    v_verdict horsies_phase2_quarantine_verdict;
BEGIN
    PERFORM horsies_workflow_require(p_attempt_bound BETWEEN 3 AND 1000, 'attempt bound must be 3..1000');
    PERFORM horsies_workflow_require(
        p_limit_error IS NOT NULL AND p_limit_node_result IS NOT NULL,
        'the recovery limit error and node result must not be NULL'
    );
    SELECT p.run_id, p.graph_node_row_id INTO v_pending
    FROM horsies_run_phase2_pending p WHERE p.task_id = p_task_id;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'PENDING_ABSENT'::text, NULL::integer, NULL::text, NULL::text;
        RETURN;
    END IF;
    SELECT w.status INTO v_workflow_status FROM horsies_runs w WHERE w.id = v_pending.run_id FOR UPDATE;
    SELECT n.node_index INTO v_task_index FROM horsies_graph_nodes n
    WHERE n.id = v_pending.graph_node_row_id FOR UPDATE;
    SELECT p.attempt_count INTO v_attempts FROM horsies_run_phase2_pending p
    WHERE p.task_id = p_task_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'PENDING_ABSENT'::text, NULL::integer, NULL::text, NULL::text;
        RETURN;
    END IF;
    IF v_attempts + 1 >= p_attempt_bound THEN
        CASE v_workflow_status
            WHEN 'ACTIVE' THEN
                v_limit := horsies_workflow_apply_recovery_limit(
                    v_pending.run_id, v_task_index, p_limit_error, p_limit_node_result
                );
            WHEN 'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED' THEN
                UPDATE horsies_graph_nodes n
                SET status = 'FAILED', result = p_limit_node_result, completed_at = statement_timestamp()
                WHERE n.id = v_pending.graph_node_row_id
                  AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
                v_limit := 'WORKFLOW_ENDED';
            WHEN 'PAUSED' THEN
                RETURN QUERY SELECT 'NOT_RECORDED'::text, v_attempts, NULL::text, NULL::text;
                RETURN;
        END CASE;
    END IF;
    UPDATE horsies_run_phase2_pending p
    SET attempt_count = p.attempt_count + 1, last_attempt_at = statement_timestamp(), last_failure_class = 'RAISED'
    WHERE p.task_id = p_task_id
    RETURNING p.attempt_count INTO v_attempts;
    IF v_limit IS NULL THEN
        RETURN QUERY SELECT 'COUNTED'::text, v_attempts, NULL::text, NULL::text;
        RETURN;
    END IF;
    v_verdict := horsies_phase2_quarantine_one(p_task_id);
    RETURN QUERY SELECT 'LIMIT_REACHED'::text, v_attempts, v_limit,
        v_verdict.verdict || coalesce(': ' || v_verdict.detail, '');
END;
$$;

-- horsies_workflow_claimed_tasks_settle: newest text core/migrations/1017_workflow_settle_ended_node.sql:476
CREATE OR REPLACE FUNCTION horsies_workflow_claimed_tasks_settle(
    p_task_ids uuid[], p_claimed_ats timestamp with time zone[], p_worker_id text
) RETURNS TABLE (task_id uuid, disposition text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    c_max_tasks CONSTANT integer := 1000;
    v_lookup_workflows uuid[];
    v_paused_workflows uuid[];
    v_ended_workflows uuid[];
    v_paused_ids uuid[];
    v_paused_ats timestamp with time zone[];
    v_cancelled_ids uuid[];
    v_cancelled_ats timestamp with time zone[];
    v_abandoned uuid[];
    v_cancelled uuid[];
BEGIN
    PERFORM horsies_workflow_require(
        p_task_ids IS NOT NULL AND p_claimed_ats IS NOT NULL AND p_worker_id IS NOT NULL,
        'the task ids, claim generations and worker id must not be NULL'
    );
    PERFORM horsies_workflow_require(
        cardinality(p_task_ids) = cardinality(p_claimed_ats)
        AND array_position(p_task_ids, NULL) IS NULL AND array_position(p_claimed_ats, NULL) IS NULL,
        'the task id and claim generation arrays differ in length or hold NULL'
    );
    PERFORM horsies_workflow_require(cardinality(p_task_ids) <= c_max_tasks, 'at most 1000 task ids per call');
    PERFORM horsies_workflow_require(
        cardinality(p_task_ids) = (SELECT count(DISTINCT u.id) FROM unnest(p_task_ids) AS u(id)),
        'a task id repeats'
    );

    -- One probe of the node by task_id and one of its workflow by primary key per task: the LATERAL with OFFSET 0
    -- keeps each workflow read tied to its node, so no plan reads the workflows by status.
    SELECT array_agg(DISTINCT w.id) INTO v_lookup_workflows
    FROM horsies_graph_nodes n
    CROSS JOIN LATERAL (
        SELECT workflow.id, workflow.status
        FROM horsies_runs workflow
        WHERE workflow.id = n.run_id
        OFFSET 0
    ) AS w
    WHERE n.task_id = ANY(p_task_ids)
      AND w.status IN ('PAUSED', 'CANCELLED', 'EXPIRED');
    IF v_lookup_workflows IS NULL THEN
        RETURN QUERY
        SELECT u.id, 'DISPATCH'::text FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position) ORDER BY u.position;
        RETURN;
    END IF;

    WITH locked AS (
        SELECT w.id, w.status
        FROM horsies_runs w
        WHERE w.id = ANY(v_lookup_workflows)
        ORDER BY w.depth, w.id
        FOR SHARE
    )
    SELECT array_agg(l.id) FILTER (WHERE l.status = 'PAUSED'),
           array_agg(l.id) FILTER (WHERE l.status IN ('CANCELLED', 'EXPIRED'))
    INTO v_paused_workflows, v_ended_workflows
    FROM locked l;

    SELECT array_agg(u.id ORDER BY u.id) FILTER (WHERE n.run_id = ANY(v_paused_workflows)),
           array_agg(u.claimed_at ORDER BY u.id) FILTER (WHERE n.run_id = ANY(v_paused_workflows)),
           array_agg(u.id ORDER BY u.id) FILTER (WHERE n.run_id = ANY(v_ended_workflows)),
           array_agg(u.claimed_at ORDER BY u.id) FILTER (WHERE n.run_id = ANY(v_ended_workflows))
    INTO v_paused_ids, v_paused_ats, v_cancelled_ids, v_cancelled_ats
    FROM unnest(p_task_ids, p_claimed_ats) AS u(id, claimed_at)
    JOIN horsies_graph_nodes n ON n.task_id = u.id;

    PERFORM 1 FROM horsies_tasks t
    WHERE t.id = ANY(coalesce(v_paused_ids, ARRAY[]::uuid[]) || coalesce(v_cancelled_ids, ARRAY[]::uuid[]))
    ORDER BY t.id
    FOR UPDATE;

    IF v_paused_ids IS NOT NULL THEN
        SELECT coalesce(array_agg(o.task_id), ARRAY[]::uuid[]) INTO v_abandoned
        FROM horsies_abandon_owned_nodes(v_paused_ids, v_paused_ats, p_worker_id) AS o
        WHERE o.outcome = 'APPLIED';
        WITH back_to_ready AS (
            UPDATE horsies_graph_nodes n
            SET status = 'READY', task_id = NULL, started_at = NULL
            WHERE n.task_id = ANY(v_abandoned) AND n.status IN ('ENQUEUED', 'RUNNING')
            RETURNING n.id, n.run_id
        )
        INSERT INTO horsies_run_events (
            run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
            terminalization_kind
        )
        SELECT back_to_ready.run_id, nextval('horsies_run_event_id'), 'NODE_READY', now(),
               back_to_ready.id, NULL, NULL, NULL
        FROM back_to_ready
        ORDER BY back_to_ready.id;
    END IF;
    IF v_cancelled_ids IS NOT NULL THEN
        SELECT coalesce(array_agg(o.task_id), ARRAY[]::uuid[]) INTO v_cancelled
        FROM horsies_cancel_owned_nodes(v_cancelled_ids, v_cancelled_ats, p_worker_id) AS o
        WHERE o.outcome = 'APPLIED';
        UPDATE horsies_graph_nodes n
        SET status = 'SKIPPED', completed_at = now()
        WHERE n.task_id = ANY(v_cancelled) AND n.status IN ('PENDING', 'READY', 'ENQUEUED');
    END IF;

    RETURN QUERY
    SELECT u.id,
           CASE
               WHEN u.id = ANY(coalesce(v_paused_ids, ARRAY[]::uuid[]) || coalesce(v_cancelled_ids, ARRAY[]::uuid[]))
                   THEN 'BLOCKED'
               ELSE 'DISPATCH'
           END::text
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
END;
$$;

-- horsies_workflow_task_stop_before_start: newest text core/migrations/1017_workflow_settle_ended_node.sql:630
CREATE OR REPLACE FUNCTION horsies_workflow_task_stop_before_start(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_expiry_result text,
    p_orphan_self_heal boolean
) RETURNS TABLE (outcome text, move_outcome text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_workflow_id uuid;
    v_workflow_status text;
    v_move text;
    v_task record;
    v_node record;
    v_held boolean;
BEGIN
    PERFORM horsies_workflow_require(
        num_nulls(p_task_id, p_worker_id, p_claimed_at, p_expiry_result, p_orphan_self_heal) = 0,
        'every argument of the stop before start is required'
    );
    SELECT n.run_id INTO v_workflow_id FROM horsies_graph_nodes n WHERE n.task_id = p_task_id;
    IF v_workflow_id IS NOT NULL THEN
        SELECT w.status INTO v_workflow_status FROM horsies_runs w WHERE w.id = v_workflow_id FOR SHARE;
    END IF;

    SELECT o.outcome INTO v_move
    FROM horsies_expire_owned_claim(p_task_id, p_worker_id, p_expiry_result, 'TASK_EXPIRED') AS o;
    IF v_move IN ('APPLIED', 'ALREADY_APPLIED') THEN
        RETURN QUERY SELECT 'EXPIRED'::text, v_move;
        RETURN;
    END IF;

    -- The task row is locked by the expiry call (its fence or its miss classifier); the node row last.
    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.claim_expires_at, t.good_until INTO v_task
    FROM horsies_tasks t WHERE t.id = p_task_id;
    SELECT n.id, n.run_id, n.status INTO v_node
    FROM horsies_graph_nodes n WHERE n.task_id = p_task_id
    FOR UPDATE;
    v_held := v_task.status = 'CLAIMED' AND v_task.claimed_by_worker_id = p_worker_id
              AND v_task.claimed_at = p_claimed_at;

    IF v_node.run_id IS NOT DISTINCT FROM v_workflow_id AND v_workflow_status = 'PAUSED' THEN
        SELECT o.outcome INTO v_move FROM horsies_abandon_owned_node(p_task_id, p_worker_id, p_claimed_at) AS o;
        IF v_move IN ('APPLIED', 'ALREADY_APPLIED') THEN
            WITH back_to_ready AS (
                UPDATE horsies_graph_nodes n
                SET status = 'READY', task_id = NULL, started_at = NULL
                WHERE n.task_id = p_task_id AND n.status IN ('ENQUEUED', 'RUNNING')
                RETURNING n.id, n.run_id
            )
            INSERT INTO horsies_run_events (
                run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
                terminalization_kind
            )
            SELECT back_to_ready.run_id, nextval('horsies_run_event_id'), 'NODE_READY', now(),
                   back_to_ready.id, NULL, NULL, NULL
            FROM back_to_ready;
        END IF;
        RETURN QUERY SELECT 'ABANDONED'::text, v_move;
        RETURN;
    END IF;
    IF v_node.run_id IS NOT DISTINCT FROM v_workflow_id AND v_workflow_status IN ('CANCELLED', 'EXPIRED') THEN
        SELECT o.outcome INTO v_move
        FROM horsies_cancel_owned_node(p_task_id, p_worker_id, p_claimed_at, TRUE) AS o;
        IF v_move IN ('APPLIED', 'ALREADY_APPLIED') THEN
            UPDATE horsies_graph_nodes n
            SET status = 'SKIPPED', completed_at = now()
            WHERE n.task_id = p_task_id AND n.status IN ('ENQUEUED', 'READY');
        END IF;
        RETURN QUERY SELECT 'CANCELLED'::text, v_move;
        RETURN;
    END IF;
    IF v_held
       AND v_task.claim_expires_at > now()
       AND (v_task.good_until IS NULL OR v_task.good_until > now())
       AND v_workflow_status = 'ACTIVE'
       AND v_node.status IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING') THEN
        RETURN QUERY SELECT 'RESUMED'::text, NULL::text;
        RETURN;
    END IF;
    IF v_held AND v_node.status IS DISTINCT FROM 'ENQUEUED' AND v_node.status IS DISTINCT FROM 'READY'
       AND v_node.status IS DISTINCT FROM 'PENDING' AND v_node.status IS DISTINCT FROM 'RUNNING' THEN
        IF NOT p_orphan_self_heal THEN
            RETURN QUERY SELECT 'NODE_NOT_LINKED'::text, NULL::text;
            RETURN;
        END IF;
        SELECT o.outcome INTO v_move FROM horsies_cancel_owned_orphan(p_task_id, p_worker_id, p_claimed_at) AS o;
        RETURN QUERY SELECT 'ORPHAN_CANCELLED'::text, v_move;
        RETURN;
    END IF;
    -- The classifier takes one kind. EXPIRE_CLAIMED answers as an empty class would: a history row of the expire
    -- family ended this call at the expiry above (ALREADY_APPLIED there), and the task advisory lock that the expiry
    -- took keeps history unchanged until the transaction ends. Every other history row is FOREIGN_TERMINALIZATION.
    SELECT o.outcome INTO v_move
    FROM horsies_terminalization_miss(
        p_task_id, 'EXPIRE_CLAIMED', 'OWNER_AND_GENERATION', p_worker_id, p_claimed_at
    ) AS o;
    RETURN QUERY SELECT 'NOT_HELD'::text, v_move;
END;
$$;

-- horsies_workflow_pause: newest text core/migrations/1027_commit_waits_for_replication.sql:919
CREATE OR REPLACE FUNCTION horsies_workflow_pause(p_workflow_id uuid, p_release_line integer)
    RETURNS TABLE (outcome text, observed_status text, paused_workflow_ids uuid[], abandoned_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_paused uuid[];
    v_abandoned uuid[];
    v_status text;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_pause');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_runs w SET status = 'PAUSED', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'ACTIVE';
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id;
        RETURN QUERY SELECT CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_RUNNING' END,
            v_status, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    v_paused := ARRAY[p_workflow_id] || horsies_workflow_move_descendants(p_workflow_id, 'ACTIVE', 'PAUSED');
    INSERT INTO horsies_run_events (
        run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
        terminalization_kind, run_level_run_id
    )
    SELECT p.id, nextval('horsies_run_event_id'), 'RUN_PAUSED', now(), NULL, NULL, NULL, NULL, p.id
    FROM unnest(v_paused) WITH ORDINALITY AS p(id, position)
    ORDER BY p.position;
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_abandoned
    FROM horsies_abandon_nodes_of_paused_workflows(v_paused) AS o
    WHERE o.outcome = 'APPLIED';
    WITH back_to_ready AS (
        UPDATE horsies_graph_nodes n
        SET status = 'READY', task_id = NULL, started_at = NULL
        WHERE n.task_id = ANY(v_abandoned) AND n.status IN ('ENQUEUED', 'RUNNING')
        RETURNING n.id, n.run_id
    )
    INSERT INTO horsies_run_events (
        run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT back_to_ready.run_id, nextval('horsies_run_event_id'), 'NODE_READY', now(), back_to_ready.id,
           NULL, NULL, NULL
    FROM back_to_ready
    ORDER BY back_to_ready.id;
    RETURN QUERY SELECT 'PAUSED'::text, 'PAUSED'::text, v_paused, v_abandoned;
END;
$$;

-- horsies_workflow_resume: newest text core/migrations/1027_commit_waits_for_replication.sql:973
CREATE OR REPLACE FUNCTION horsies_workflow_resume(p_workflow_id uuid, p_release_line integer) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_resumed uuid[];
    v_status text;
    v_workflow record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_resume');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_runs w SET status = 'ACTIVE', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'PAUSED';
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id;
        RETURN NEXT horsies_workflow_outcome_row(
            CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_PAUSED' END, p_workflow_id, FALSE, v_status
        );
        RETURN;
    END IF;
    v_resumed := ARRAY[p_workflow_id] || horsies_workflow_move_descendants(p_workflow_id, 'PAUSED', 'ACTIVE');
    INSERT INTO horsies_run_events (
        run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
        terminalization_kind, run_level_run_id
    )
    SELECT p.id, nextval('horsies_run_event_id'), 'RUN_RESUMED', now(), NULL, NULL, NULL, NULL, p.id
    FROM unnest(v_resumed) WITH ORDINALITY AS p(id, position)
    ORDER BY p.position;

    FOR v_workflow IN
        SELECT w.id FROM horsies_runs w WHERE w.id = ANY(v_resumed) ORDER BY w.depth, w.id
    LOOP
        RETURN QUERY SELECT * FROM horsies_workflow_promote(
            v_workflow.id,
            NULL,
            ARRAY(SELECT n.node_index FROM horsies_graph_nodes n
                  WHERE n.run_id = v_workflow.id AND n.status = 'PENDING' ORDER BY n.node_index),
            ARRAY(SELECT n.node_index FROM horsies_graph_nodes n
                  WHERE n.run_id = v_workflow.id AND n.status = 'READY' ORDER BY n.node_index)
        );
    END LOOP;

    -- Deepest first. A workflow of the set that is COMPLETED or FAILED here ended in this statement (each was PAUSED
    -- before it), by its own check or by a deeper child's advance: its parent node is advanced.
    FOR v_workflow IN
        SELECT w.id FROM horsies_runs w
        WHERE w.id = ANY(v_resumed) AND w.id <> p_workflow_id
        ORDER BY w.depth DESC, w.id
    LOOP
        PERFORM horsies_workflow_try_complete(v_workflow.id);
        IF EXISTS (
            SELECT 1 FROM horsies_runs w WHERE w.id = v_workflow.id AND w.status IN ('COMPLETED', 'FAILED')
        ) THEN
            RETURN QUERY SELECT * FROM horsies_workflow_child_finish(v_workflow.id) AS r WHERE r.row_kind <> 'OUTCOME';
        END IF;
    END LOOP;
    PERFORM horsies_workflow_try_complete(p_workflow_id);
    RETURN NEXT horsies_workflow_outcome_row('RESUMED', p_workflow_id, TRUE, NULL);
END;
$$;

-- horsies_workflow_child_starts_defer: newest text core/migrations/1032_workflow_child_starts_defer.sql:43
CREATE OR REPLACE FUNCTION horsies_workflow_child_starts_defer(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS integer[]
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_written integer[];
BEGIN
    PERFORM horsies_workflow_require(
        p_workflow_id IS NOT NULL AND cardinality(p_task_indexes) >= 1
        AND array_position(p_task_indexes, NULL) IS NULL
        AND cardinality(p_task_indexes) = (SELECT count(DISTINCT i) FROM unnest(p_task_indexes) AS i),
        'the workflow id must not be NULL, and the task indexes must be one or more distinct non-NULL values'
    );
    PERFORM 1 FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    WITH deferred AS (
        UPDATE horsies_graph_nodes n
        SET status = 'READY', started_at = NULL
        WHERE n.run_id = p_workflow_id
          AND n.node_index = ANY(p_task_indexes)
          AND n.status = 'ENQUEUED'
          AND n.node_kind = 'CHILD_GRAPH'
          AND n.child_run_id IS NULL
        RETURNING n.node_index
    )
    SELECT coalesce(array_agg(deferred.node_index ORDER BY deferred.node_index), ARRAY[]::integer[])
    INTO v_written FROM deferred;
    RETURN v_written;
END;
$$;

-- horsies_start_attempt: newest text core/migrations/1033_no_capable_worker_grace.sql:376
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

    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.claim_expires_at, t.good_until, t.is_workflow_task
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

    IF v_task.is_workflow_task THEN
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

    IF v_task.is_workflow_task THEN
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

-- horsies_notify_workflow_status_change: newest text core/migrations/1034_notices_after_the_commit.sql:258
CREATE OR REPLACE FUNCTION horsies_notify_workflow_status_change() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'PAUSED', 'EXPIRED', 'BLOCKED') THEN
        PERFORM horsies_owe_notice('workflow_done', NEW.id::text);
    END IF;
    PERFORM horsies_owe_notice('horsies_workflow_status', NEW.id::text);
    RETURN NULL;
END;
$$;

-- horsies_workflow_node_apply: newest text core/migrations/1034_notices_after_the_commit.sql:740
CREATE OR REPLACE FUNCTION horsies_workflow_node_apply(p_task_id uuid, p_wake boolean)
    RETURNS TABLE (disposition text, workflow_id uuid, task_index integer, workflow_status text, node_status text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_pending horsies_run_phase2_pending%ROWTYPE;
    v_workflow_status text;
    v_node record;
    v_source record;
    v_status text;
BEGIN
    PERFORM horsies_workflow_require(p_wake IS NOT NULL, 'wake must not be NULL');
    SELECT * INTO v_pending FROM horsies_run_phase2_pending p WHERE p.task_id = p_task_id;
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT n.run_id, n.node_index, n.status, w.status AS workflow_status INTO v_node
        FROM horsies_graph_nodes n
        JOIN horsies_runs w ON w.id = n.run_id
        WHERE n.task_id = p_task_id;
        RETURN QUERY SELECT
            CASE WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN 'ALREADY_APPLIED'
                 ELSE 'PENDING_ABSENT' END,
            v_node.run_id, v_node.node_index, v_node.workflow_status::text, v_node.status::text;
        RETURN;
    END IF;

    SELECT w.status INTO v_workflow_status FROM horsies_runs w WHERE w.id = v_pending.run_id FOR UPDATE;
    SELECT n.id, n.node_index, n.status, n.queue_name INTO v_node
    FROM horsies_graph_nodes n
    WHERE n.id = v_pending.graph_node_row_id AND n.run_id = v_pending.run_id
    FOR UPDATE;
    PERFORM 1 FROM horsies_run_phase2_pending p WHERE p.task_id = p_task_id FOR UPDATE;
    IF NOT FOUND THEN
        -- A concurrent phase 2 of the same record committed while this call waited for the workflow row.
        RETURN QUERY SELECT
            CASE WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN 'ALREADY_APPLIED'
                 ELSE 'PENDING_ABSENT' END,
            v_pending.run_id, v_node.node_index, v_workflow_status, v_node.status::text;
        RETURN;
    END IF;
    IF p_wake THEN
        PERFORM horsies_owe_notice('task_queue_' || v_node.queue_name, 'capacity');
    END IF;

    SELECT * INTO v_source FROM horsies_workflow_phase2_source(v_pending);
    IF v_source.failure IS NOT NULL THEN
        RETURN QUERY SELECT v_source.failure, v_pending.run_id, v_node.node_index, v_workflow_status,
            v_node.status::text;
        RETURN;
    END IF;

    v_status := CASE WHEN v_pending.terminalization_kind = 'COMPLETE_LOCKED' THEN 'COMPLETED' ELSE 'FAILED' END;
    UPDATE horsies_graph_nodes n
    SET status = v_status, result = convert_from(v_source.payload, 'UTF8'), completed_at = now()
    WHERE n.id = v_node.id AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
    DELETE FROM horsies_run_phase2_pending p WHERE p.task_id = p_task_id;
    IF v_pending.recovery_source = 'QUARANTINE' THEN
        DELETE FROM horsies_run_phase2_quarantine q WHERE q.task_id = v_pending.quarantine_task_id;
    END IF;
    RETURN QUERY SELECT
        CASE
            WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN 'ALREADY_APPLIED'
            WHEN v_workflow_status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN 'APPLIED_WORKFLOW_ENDED'
            ELSE 'APPLIED'
        END,
        v_pending.run_id, v_node.node_index, v_workflow_status,
        CASE WHEN v_node.status IN ('COMPLETED', 'FAILED', 'SKIPPED') THEN v_node.status::text ELSE v_status END;
END;
$$;

-- horsies_move_task_to_history: newest text core/migrations/1034_notices_after_the_commit.sql:815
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
        WHEN 'PAUSE_ABANDON_WORKFLOW' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'paused-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_CLAIM' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'workflow-cancel-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_WORKFLOW' THEN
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
    IF p_task.is_workflow_task THEN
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

    IF p_task.is_workflow_task OR p_terminal_status = 'COMPLETED' THEN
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
        last_worker_process_name, rerun_of_task_id, rerun_root_task_id, workflow_id, is_workflow_task,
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
        v_workflow_id, p_task.is_workflow_task,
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

    IF v_requires_deferred_phase2 AND p_task.is_workflow_task THEN
        INSERT INTO horsies_run_phase2_pending (
            task_id, run_id, graph_node_row_id, terminalization_kind,
            recovery_source, history_class, history_anchor, history_schema_version, result_digest,
            quarantine_task_id, created_at, attempt_count, last_attempt_at, last_failure_class, task_origin
        ) VALUES (
            p_task.id, v_workflow_id, v_workflow_node_row_id, p_terminalization_kind,
            'HISTORY', p_task.retention_class_key, p_terminal_at, 1, v_result_digest,
            NULL, statement_timestamp(), 0, NULL, NULL, 'GRAPH_NODE'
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

-- horsies_move_tasks_to_history: newest text core/migrations/1034_notices_after_the_commit.sql:1057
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
        WHEN 'PAUSE_ABANDON_WORKFLOW' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'paused-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'PAUSE_ABANDON_CLAIM_BATCH' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'pause-abandon-batch projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_WORKFLOW' THEN
            IF p_terminal_status <> 'CANCELLED' THEN
                RAISE EXCEPTION 'cancelled-workflow-sweep projection disagrees';
            END IF;
            v_requires_deferred_phase2 := FALSE;
        WHEN 'WORKFLOW_CANCEL_CLAIM_BATCH' THEN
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
            SELECT 1 FROM horsies_tasks AS t WHERE t.id = ANY(p_task_ids) AND t.is_workflow_task
        ) THEN
            RAISE EXCEPTION 'deferred workflow terminalization requires a result payload'
                USING ERRCODE = 'not_null_violation';
        END IF;
        IF EXISTS (
            SELECT 1
            FROM horsies_tasks AS t
            WHERE t.id = ANY(p_task_ids)
              AND t.is_workflow_task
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
        last_worker_process_name, rerun_of_task_id, rerun_root_task_id, workflow_id, is_workflow_task,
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
        CASE WHEN t.is_workflow_task THEN n.run_id END, t.is_workflow_task,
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
            WHEN t.is_workflow_task OR p_terminal_status = 'COMPLETED' THEN NULL::bytea
            WHEN NOT t.retain_rerun_input THEN NULL::bytea
            ELSE horsies_encode_rerun_input(t.input, t.task_options)
        END AS envelope
    ) AS e
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN t.is_workflow_task OR p_terminal_status = 'COMPLETED' THEN 'NEVER_ELIGIBLE'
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
            NULL, statement_timestamp(), 0, NULL, NULL, 'GRAPH_NODE'
        FROM horsies_tasks AS t
        JOIN horsies_graph_nodes AS n ON n.task_id = t.id
        WHERE t.id = ANY(p_task_ids) AND t.is_workflow_task;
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
    WHERE t.id = ANY(p_task_ids) AND t.is_workflow_task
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

-- END FUNCTIONS made by tools/run-tables-migration/generate.py
