-- horsies schema migration 1036: the run names of the SQL functions and the notify channels.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1036 is refused by the checksum. The migration changes the contract (function names,
-- notify channels and one call value), so it belongs to release line 3, after the run tables.
--
-- Changes (tools/run-tables-migration/function_names.py holds the names; generate.py writes the section below):
-- - The row type horsies_workflow_step_row is horsies_run_advance_row.
-- - Each function horsies_workflow_<rest> is horsies_run_<rest>. Other function names with the word "workflow" take
--   the run words (for example horsies_notify_workflow_status_change is horsies_notify_run_status_change);
--   horsies_finish_workflow_success is horsies_finish_graph_node_task_success. Two functions whose "run" is a claim
--   of a task take the word "claim": horsies_cancelled_runs is horsies_cancelled_claims, horsies_run_claim_states is
--   horsies_claim_states. horsies_monitoring_workflow_names keeps its name.
-- - ALTER ... RENAME keeps the object id of each type and function: the triggers of horsies_runs call the renamed
--   notify function, and every signature that names the row type follows it.
-- - The notify channels: workflow_done is horsies_run_done, horsies_workflow_status is horsies_run_status.
-- - The lineage kind of a send that is not a rerun (p_lineage_kind of horsies_enqueue_task): FIRST_RUN is ORIGINAL.
--   No column stores the value: horsies_enqueue_task reads it and horsies_send_in passes it.
-- - Each renamed function, and each function whose text calls a renamed function, names the row type, sends a
--   renamed channel, passes a function name to the release line fence or names the lineage value, is created again
--   from its newest text with the new names. No other text of a body changes: parameters, result columns, other
--   values and logic stay.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control.
--
-- Locks: Online. A rename and CREATE OR REPLACE FUNCTION change the catalog only; no table is read or written.

------------------------------------------------------------------------------------------------------------------------
-- Renames and functions created again
------------------------------------------------------------------------------------------------------------------------

-- BEGIN RENAMES AND FUNCTIONS made by tools/run-tables-migration/generate.py

ALTER TYPE horsies_workflow_step_row RENAME TO horsies_run_advance_row;
ALTER FUNCTION horsies_abandon_nodes_of_paused_workflows RENAME TO horsies_abandon_nodes_of_paused_runs;
ALTER FUNCTION horsies_cancel_nodes_of_cancelled_workflow RENAME TO horsies_cancel_nodes_of_cancelled_run;
ALTER FUNCTION horsies_cancelled_runs RENAME TO horsies_cancelled_claims;
ALTER FUNCTION horsies_find_non_runnable_workflow_tasks RENAME TO horsies_find_non_runnable_graph_node_tasks;
ALTER FUNCTION horsies_finish_workflow_success RENAME TO horsies_finish_graph_node_task_success;
ALTER FUNCTION horsies_monitoring_workflow_node RENAME TO horsies_monitoring_graph_node;
ALTER FUNCTION horsies_monitoring_workflow_run RENAME TO horsies_monitoring_run;
ALTER FUNCTION horsies_monitoring_workflow_runs RENAME TO horsies_monitoring_runs;
ALTER FUNCTION horsies_node_downstream_subworkflow RENAME TO horsies_node_downstream_child_graph;
ALTER FUNCTION horsies_notify_workflow_status_change RENAME TO horsies_notify_run_status_change;
ALTER FUNCTION horsies_run_claim_states RENAME TO horsies_claim_states;
ALTER FUNCTION horsies_workflow_apply_recovery_limit RENAME TO horsies_run_apply_recovery_limit;
ALTER FUNCTION horsies_workflow_args_from_entries RENAME TO horsies_run_args_from_entries;
ALTER FUNCTION horsies_workflow_args_from_index RENAME TO horsies_run_args_from_index;
ALTER FUNCTION horsies_workflow_audit_claim_renew RENAME TO horsies_run_audit_claim_renew;
ALTER FUNCTION horsies_workflow_cancel RENAME TO horsies_run_cancel;
ALTER FUNCTION horsies_workflow_child_finish RENAME TO horsies_run_child_finish;
ALTER FUNCTION horsies_workflow_child_node_result RENAME TO horsies_run_child_node_result;
ALTER FUNCTION horsies_workflow_child_start RENAME TO horsies_run_child_start;
ALTER FUNCTION horsies_workflow_child_start_rows RENAME TO horsies_run_child_start_rows;
ALTER FUNCTION horsies_workflow_child_starts_defer RENAME TO horsies_run_child_starts_defer;
ALTER FUNCTION horsies_workflow_claimed_tasks_settle RENAME TO horsies_run_claimed_tasks_settle;
ALTER FUNCTION horsies_workflow_err_slot RENAME TO horsies_run_err_slot;
ALTER FUNCTION horsies_workflow_execution_refusal RENAME TO horsies_run_execution_refusal;
ALTER FUNCTION horsies_workflow_expire_paused RENAME TO horsies_run_expire_paused;
ALTER FUNCTION horsies_workflow_explicit_output RENAME TO horsies_run_explicit_output;
ALTER FUNCTION horsies_workflow_fail_orphaned RENAME TO horsies_run_fail_orphaned;
ALTER FUNCTION horsies_workflow_fail_unbuildable RENAME TO horsies_run_fail_unbuildable;
ALTER FUNCTION horsies_workflow_failure_error RENAME TO horsies_run_failure_error;
ALTER FUNCTION horsies_workflow_json_breaks_strict_rules RENAME TO horsies_run_json_breaks_strict_rules;
ALTER FUNCTION horsies_workflow_json_int RENAME TO horsies_run_json_int;
ALTER FUNCTION horsies_workflow_json_or_null RENAME TO horsies_run_json_or_null;
ALTER FUNCTION horsies_workflow_json_type_name RENAME TO horsies_run_json_type_name;
ALTER FUNCTION horsies_workflow_move_descendants RENAME TO horsies_run_move_descendants;
ALTER FUNCTION horsies_workflow_node_apply RENAME TO horsies_run_node_apply;
ALTER FUNCTION horsies_workflow_node_finish RENAME TO horsies_run_node_finish;
ALTER FUNCTION horsies_workflow_node_reevaluate RENAME TO horsies_run_node_reevaluate;
ALTER FUNCTION horsies_workflow_node_tasks_insert RENAME TO horsies_run_node_tasks_insert;
ALTER FUNCTION horsies_workflow_nodes_enqueue_ready RENAME TO horsies_run_nodes_enqueue_ready;
ALTER FUNCTION horsies_workflow_options_json RENAME TO horsies_run_options_json;
ALTER FUNCTION horsies_workflow_outcome_row RENAME TO horsies_run_outcome_row;
ALTER FUNCTION horsies_workflow_output_error_data RENAME TO horsies_run_output_error_data;
ALTER FUNCTION horsies_workflow_pause RENAME TO horsies_run_pause;
ALTER FUNCTION horsies_workflow_phase2_record_raise RENAME TO horsies_run_phase2_record_raise;
ALTER FUNCTION horsies_workflow_phase2_recover RENAME TO horsies_run_phase2_recover;
ALTER FUNCTION horsies_workflow_phase2_source RENAME TO horsies_run_phase2_source;
ALTER FUNCTION horsies_workflow_policy_indices_cause RENAME TO horsies_run_policy_indices_cause;
ALTER FUNCTION horsies_workflow_progress RENAME TO horsies_run_progress;
ALTER FUNCTION horsies_workflow_promote RENAME TO horsies_run_promote;
ALTER FUNCTION horsies_workflow_promote_and_complete RENAME TO horsies_run_promote_and_complete;
ALTER FUNCTION horsies_workflow_promote_level RENAME TO horsies_run_promote_level;
ALTER FUNCTION horsies_workflow_python_str_list RENAME TO horsies_run_python_str_list;
ALTER FUNCTION horsies_workflow_record_failure RENAME TO horsies_run_record_failure;
ALTER FUNCTION horsies_workflow_recover_completion RENAME TO horsies_run_recover_completion;
ALTER FUNCTION horsies_workflow_recovery_audit_page RENAME TO horsies_run_recovery_audit_page;
ALTER FUNCTION horsies_workflow_recovery_record_raise RENAME TO horsies_run_recovery_record_raise;
ALTER FUNCTION horsies_workflow_require RENAME TO horsies_run_require;
ALTER FUNCTION horsies_workflow_result_kind RENAME TO horsies_run_result_kind;
ALTER FUNCTION horsies_workflow_resume RENAME TO horsies_run_resume;
ALTER FUNCTION horsies_workflow_retry_code_entries RENAME TO horsies_run_retry_code_entries;
ALTER FUNCTION horsies_workflow_retry_codes_plain RENAME TO horsies_run_retry_codes_plain;
ALTER FUNCTION horsies_workflow_retry_interval_entries RENAME TO horsies_run_retry_interval_entries;
ALTER FUNCTION horsies_workflow_retry_policy_entries RENAME TO horsies_run_retry_policy_entries;
ALTER FUNCTION horsies_workflow_retry_policy_refusal RENAME TO horsies_run_retry_policy_refusal;
ALTER FUNCTION horsies_workflow_retry_policy_value_error RENAME TO horsies_run_retry_policy_value_error;
ALTER FUNCTION horsies_workflow_settle_ended_node RENAME TO horsies_run_settle_ended_node;
ALTER FUNCTION horsies_workflow_source_value RENAME TO horsies_run_source_value;
ALTER FUNCTION horsies_workflow_start RENAME TO horsies_run_start;
ALTER FUNCTION horsies_workflow_start_advance RENAME TO horsies_run_start_advance;
ALTER FUNCTION horsies_workflow_start_check RENAME TO horsies_run_start_check;
ALTER FUNCTION horsies_workflow_start_child_row RENAME TO horsies_run_start_child_row;
ALTER FUNCTION horsies_workflow_start_failed_node RENAME TO horsies_run_start_failed_node;
ALTER FUNCTION horsies_workflow_start_nodes RENAME TO horsies_run_start_nodes;
ALTER FUNCTION horsies_workflow_start_top_row RENAME TO horsies_run_start_top_row;
ALTER FUNCTION horsies_workflow_start_tree RENAME TO horsies_run_start_tree;
ALTER FUNCTION horsies_workflow_success_cases RENAME TO horsies_run_success_cases;
ALTER FUNCTION horsies_workflow_task_input RENAME TO horsies_run_task_input;
ALTER FUNCTION horsies_workflow_task_node_refusal RENAME TO horsies_run_task_node_refusal;
ALTER FUNCTION horsies_workflow_task_options_refusal RENAME TO horsies_run_task_options_refusal;
ALTER FUNCTION horsies_workflow_task_stop_before_start RENAME TO horsies_run_task_stop_before_start;
ALTER FUNCTION horsies_workflow_tree_check RENAME TO horsies_run_tree_check;
ALTER FUNCTION horsies_workflow_try_complete RENAME TO horsies_run_try_complete;
ALTER FUNCTION horsies_workflow_unbuildable_nodes RENAME TO horsies_run_unbuildable_nodes;
ALTER FUNCTION horsies_workflow_unreadable_result_cause RENAME TO horsies_run_unreadable_result_cause;

-- horsies_workflow_require: newest text core/baseline/0005_workflow_functions.sql:82
CREATE OR REPLACE FUNCTION horsies_run_require(p_condition boolean, p_message text) RETURNS void
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    IF p_condition IS NOT TRUE THEN
        RAISE EXCEPTION '%', p_message USING ERRCODE = 'invalid_parameter_value';
    END IF;
END;
$$;

-- horsies_workflow_json_or_null: newest text core/baseline/0005_workflow_functions.sql:150
CREATE OR REPLACE FUNCTION horsies_run_json_or_null(p_text text) RETURNS json
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    IF p_text IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN p_text::json;
EXCEPTION
    WHEN invalid_text_representation THEN
        RETURN NULL;
END;
$$;

-- horsies_workflow_python_str_list: newest text core/baseline/0005_workflow_functions.sql:219
CREATE OR REPLACE FUNCTION horsies_run_python_str_list(p_keys text[]) RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT '[' || coalesce(string_agg(quoted.item_text, ', ' ORDER BY item.item_position), '') || ']'
    FROM unnest(p_keys) WITH ORDINALITY AS item(value, item_position)
    CROSS JOIN LATERAL (
        SELECT CASE
            WHEN strpos(item.value, chr(39)) > 0 AND strpos(item.value, chr(34)) = 0 THEN chr(34)
            ELSE chr(39)
        END AS mark
    ) AS quote
    CROSS JOIN LATERAL (
        SELECT quote.mark || coalesce(string_agg(
            CASE
                WHEN c.ch = chr(92) THEN chr(92) || chr(92)
                WHEN c.ch = chr(39) AND quote.mark = chr(39) THEN chr(92) || chr(39)
                WHEN c.ch = chr(9) THEN chr(92) || 't'
                WHEN c.ch = chr(10) THEN chr(92) || 'n'
                WHEN c.ch = chr(13) THEN chr(92) || 'r'
                WHEN ascii(c.ch) < 32 OR ascii(c.ch) BETWEEN 127 AND 159
                    THEN chr(92) || 'x' || lpad(to_hex(ascii(c.ch)), 2, '0')
                ELSE c.ch
            END,
            '' ORDER BY c.char_position
        ), '') || quote.mark AS item_text
        FROM regexp_split_to_table(item.value, '') WITH ORDINALITY AS c(ch, char_position)
        WHERE c.ch <> ''
    ) AS quoted
$$;

-- horsies_workflow_unreadable_result_cause: newest text core/baseline/0005_workflow_functions.sql:273
CREATE OR REPLACE FUNCTION horsies_run_unreadable_result_cause(p_result text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    c_shape_prefix CONSTANT text := 'Stored task result does not decode: ';
    v_value json;
    v_keys text[];
    v_missing text[];
    v_extra text[];
BEGIN
    IF p_result = '' THEN
        RETURN 'Stored task result is not JSON: JSON parse failed: the text is empty';
    END IF;
    BEGIN
        v_value := p_result::json;
    EXCEPTION
        WHEN invalid_text_representation THEN
            RETURN 'Stored task result is not JSON: JSON parse failed: ' || SQLERRM;
    END;
    IF json_typeof(v_value) <> 'object' THEN
        RETURN c_shape_prefix || 'TaskResult envelope must be a JSON object; got '
            || horsies_run_json_type_name(v_value);
    END IF;
    v_keys := ARRAY(
        SELECT DISTINCT k.key COLLATE "C" FROM json_object_keys(v_value) AS k(key) ORDER BY 1
    );
    IF (SELECT count(*) FROM json_object_keys(v_value)) <> cardinality(v_keys) THEN
        RETURN 'Stored task result is not JSON: JSON parse failed: JSON object repeats a key';
    END IF;
    IF json_typeof(v_value -> '__h_task_result__') IS DISTINCT FROM 'boolean'
        OR (v_value ->> '__h_task_result__') <> 'true' THEN
        RETURN c_shape_prefix || 'TaskResult envelope missing ''__h_task_result__'' marker (or marker is not True); '
            || 'got keys ' || horsies_run_python_str_list(v_keys);
    END IF;
    v_missing := ARRAY(
        SELECT e.key FROM unnest(ARRAY['__h_task_result__', 'err', 'ok']) AS e(key)
        WHERE e.key <> ALL (v_keys) ORDER BY e.key COLLATE "C"
    );
    IF cardinality(v_missing) > 0 THEN
        RETURN c_shape_prefix || 'TaskResult envelope missing required keys '
            || horsies_run_python_str_list(v_missing) || '; got ' || horsies_run_python_str_list(v_keys);
    END IF;
    v_extra := ARRAY(
        SELECT k.key FROM unnest(v_keys) AS k(key)
        WHERE k.key NOT IN ('__h_task_result__', 'err', 'ok') ORDER BY k.key COLLATE "C"
    );
    IF cardinality(v_extra) > 0 THEN
        RETURN c_shape_prefix || 'unexpected keys in TaskResult envelope: '
            || horsies_run_python_str_list(v_extra);
    END IF;
    IF json_typeof(v_value -> 'ok') <> 'null' AND json_typeof(v_value -> 'err') <> 'null' THEN
        RETURN c_shape_prefix || 'TaskResult envelope has both ok and err populated; exactly one must be set';
    END IF;
    RETURN 'Stored task error does not decode: the err slot is not an object with an error_code';
END;
$$;

-- horsies_workflow_source_value: newest text core/baseline/0005_workflow_functions.sql:362
CREATE OR REPLACE FUNCTION horsies_run_source_value(
    p_status text, p_result text, p_task_index integer, p_node_id text, p_task_name text
) RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT CASE
        WHEN p_status = 'SKIPPED' THEN horsies_task_error_envelope(
            'UPSTREAM_SKIPPED', 'Upstream dependency was SKIPPED',
            '{"dependency_index":' || p_task_index || '}', NULL, NULL
        )
        WHEN p_result IS NOT NULL AND p_result <> '' THEN p_result
        ELSE horsies_task_error_envelope(
            'RESULT_DESERIALIZATION_ERROR',
            format(
                'Dependency node %s (index %s, task %s) is %s with no stored result',
                coalesce(p_node_id, '-'), p_task_index, p_task_name, p_status
            ),
            '{"dependency_index":' || p_task_index || '}', NULL, NULL
        )
    END
$$;

-- horsies_workflow_json_type_name: newest text core/baseline/0005_workflow_functions.sql:599
CREATE OR REPLACE FUNCTION horsies_run_json_type_name(p_value json) RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT CASE json_typeof(p_value)
        WHEN 'object' THEN 'dict'
        WHEN 'array' THEN 'list'
        WHEN 'string' THEN 'str'
        WHEN 'boolean' THEN 'bool'
        WHEN 'null' THEN 'NoneType'
        WHEN 'number' THEN CASE WHEN p_value::text ~ '[.eE]' THEN 'float' ELSE 'int' END
    END
$$;

-- horsies_workflow_json_int: newest text core/baseline/0005_workflow_functions.sql:614
CREATE OR REPLACE FUNCTION horsies_run_json_int(p_value json) RETURNS numeric
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT CASE WHEN horsies_run_json_type_name(p_value) = 'int' THEN p_value::text::numeric END
$$;

-- horsies_workflow_json_breaks_strict_rules: newest text core/baseline/0005_workflow_functions.sql:630
CREATE OR REPLACE FUNCTION horsies_run_json_breaks_strict_rules(p_doc json) RETURNS boolean
    LANGUAGE sql IMMUTABLE
AS $$
    WITH RECURSIVE walk (value, kind, depth) AS (
        SELECT p_doc, json_typeof(p_doc), 1
        UNION ALL
        SELECT c.value, json_typeof(c.value), w.depth + 1
        FROM walk w
        CROSS JOIN LATERAL (
            SELECT e.value FROM json_each(CASE WHEN w.kind = 'object' THEN w.value END) AS e
            UNION ALL
            SELECT a.value FROM json_array_elements(CASE WHEN w.kind = 'array' THEN w.value END) AS a
        ) AS c
        WHERE w.kind IN ('object', 'array') AND w.depth <= 300
    )
    SELECT EXISTS (
        SELECT 1
        FROM walk w
        WHERE CASE w.kind
            WHEN 'object' THEN w.depth > 300
                OR (SELECT count(*) <> count(DISTINCT k) FROM json_object_keys(w.value) AS k)
            WHEN 'array' THEN w.depth > 300
            WHEN 'number' THEN CASE
                WHEN w.value::text ~ '[.eE]' THEN abs(w.value::text::numeric) >= '1797693134862315807937289714053034'
                    '1507993413271003782693617377898044496829276475094664901797758720709633028641669288791094655554'
                    '7851940402630657488671505820681908902000708383676273854845817711531764475730270069855571366959'
                    '622842914819860834936475292719074168444365510704342711559699508093042880177904174497792'::numeric
                ELSE length(regexp_replace(w.value::text, '[^0-9]', '', 'g')) > 4300
            END
            ELSE FALSE
        END
    )
$$;

-- horsies_workflow_options_json: newest text core/baseline/0005_workflow_functions.sql:675
CREATE OR REPLACE FUNCTION horsies_run_options_json(p_text text) RETURNS json
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    c_max_depth CONSTANT integer := 300;
    c_max_int_digits CONSTANT integer := 4300;
    v_doc json;
    v_distinct_members integer;
    v_bare text;
BEGIN
    v_doc := p_text::json;
    v_distinct_members := jsonb_array_length(
        jsonb_path_query_array(p_text::jsonb, 'strict $.** ? (@.type() == "object").keyvalue()')
    );
    -- The E'' literal keeps its backslashes whatever standard_conforming_strings is.
    v_bare := regexp_replace(p_text, E'"(\\\\.|[^"\\\\])*"', '', 'g');
    IF length(v_bare) - length(replace(v_bare, ':', '')) <> v_distinct_members
       OR length(v_bare) - length(translate(v_bare, '[{', '')) > c_max_depth
       OR v_bare ~ '[0-9][.eE]'
       OR length(v_bare) > c_max_int_digits
    THEN
        IF horsies_run_json_breaks_strict_rules(v_doc) THEN
            RETURN NULL;
        END IF;
    END IF;
    RETURN v_doc;
EXCEPTION
    WHEN data_exception OR statement_too_complex THEN
        RETURN NULL;
END;
$$;

-- horsies_workflow_retry_codes_plain: newest text core/baseline/0005_workflow_functions.sql:755
CREATE OR REPLACE FUNCTION horsies_run_retry_codes_plain(p_codes json) RETURNS boolean
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT p_codes::text ~ (
        '^[[][[:space:]]*"[A-Z][A-Z0-9_]*"([[:space:]]*,[[:space:]]*"[A-Z][A-Z0-9_]*")*[[:space:]]*[]]$'
    )
$$;

-- horsies_workflow_retry_policy_refusal: newest text core/baseline/0005_workflow_functions.sql:928
CREATE OR REPLACE FUNCTION horsies_run_retry_policy_refusal(p_policy json) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    c_max_entries CONSTANT integer := 10;
    v_entries text[];
BEGIN
    IF p_policy IS NULL OR json_typeof(p_policy) = 'null' THEN
        RETURN NULL;
    END IF;
    IF json_typeof(p_policy) <> 'object' THEN
        RETURN 'retry_policy is not an object: ' || horsies_run_json_type_name(p_policy);
    END IF;
    v_entries := horsies_run_retry_policy_entries(p_policy);
    IF cardinality(v_entries) = 0 THEN
        RETURN horsies_run_retry_policy_value_error(p_policy);
    END IF;
    RETURN array_to_string(v_entries[1:c_max_entries], '; ')
        || CASE
            WHEN cardinality(v_entries) > c_max_entries
                THEN format('; (+%s more)', cardinality(v_entries) - c_max_entries)
            ELSE ''
        END;
END;
$$;

-- horsies_workflow_execution_refusal: newest text core/baseline/0005_workflow_functions.sql:959
CREATE OR REPLACE FUNCTION horsies_run_execution_refusal(p_options json) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    c_min_grace_ms CONSTANT integer := 100;
    c_max_grace_ms CONSTANT integer := 10000;
    v_execution json := p_options -> 'execution';
    v_grace json := coalesce(p_options -> 'cancel_grace_ms', 'null');
    v_class text;
BEGIN
    IF v_execution IS NOT NULL AND json_typeof(v_execution) <> 'string' THEN
        RETURN format('execution is a JSON %s, not a string', horsies_run_json_type_name(v_execution));
    END IF;
    v_class := coalesce(v_execution #>> '{}', 'ISOLATED');
    CASE v_class
        WHEN 'ISOLATED', 'SHARED_THREAD' THEN
            RETURN CASE
                WHEN json_typeof(v_grace) = 'null' THEN NULL
                ELSE format('cancel_grace_ms is set for execution %s; only SHARED_ASYNC has one', v_class)
            END;
        WHEN 'SHARED_ASYNC' THEN
            RETURN CASE
                WHEN json_typeof(v_grace) = 'null' THEN 'cancel_grace_ms is absent for execution SHARED_ASYNC'
                WHEN json_typeof(v_grace) = 'boolean' THEN 'cancel_grace_ms is a bool, not an int'
                WHEN horsies_run_json_int(v_grace) IS NULL
                    THEN format('cancel_grace_ms is a JSON %s, not an int', horsies_run_json_type_name(v_grace))
                WHEN horsies_run_json_int(v_grace) < c_min_grace_ms
                    THEN format('cancel_grace_ms is below %s ms', c_min_grace_ms)
                WHEN horsies_run_json_int(v_grace) > c_max_grace_ms
                    THEN format('cancel_grace_ms is above %s ms', c_max_grace_ms)
            END;
        ELSE
            RETURN 'execution is not one of ISOLATED, SHARED_ASYNC, SHARED_THREAD';
    END CASE;
END;
$$;

-- horsies_workflow_task_options_refusal: newest text core/baseline/0005_workflow_functions.sql:1007
CREATE OR REPLACE FUNCTION horsies_run_task_options_refusal(p_task_options text, p_task_index integer) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_options json;
    v_detail text;
BEGIN
    IF p_task_options IS NULL THEN
        RETURN NULL;
    END IF;
    -- horsies_run_options_json takes no empty text: empty options stay NULL here and are refused.
    IF p_task_options <> '' THEN
        v_options := horsies_run_options_json(p_task_options);
    END IF;
    IF v_options IS NULL OR json_typeof(v_options) = 'null' THEN
        RETURN format('Corrupt task_options JSON for task %s', p_task_index);
    END IF;
    IF json_typeof(v_options) <> 'object' THEN
        RETURN format('Invalid task_options payload for task %s: expected object', p_task_index);
    END IF;
    v_detail := horsies_run_retry_policy_refusal(v_options -> 'retry_policy');
    IF v_detail IS NOT NULL THEN
        RETURN format('Invalid retry_policy for task %s: %s', p_task_index, v_detail);
    END IF;
    v_detail := horsies_run_execution_refusal(v_options);
    IF v_detail IS NOT NULL THEN
        RETURN format('Invalid execution for task %s: %s', p_task_index, v_detail);
    END IF;
    RETURN NULL;
END;
$$;

-- horsies_workflow_args_from_entries: newest text core/baseline/0005_workflow_functions.sql:1153
CREATE OR REPLACE FUNCTION horsies_run_args_from_entries(p_args_from jsonb)
    RETURNS TABLE (entry_position bigint, entry_key text, entry_value json)
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT e.entry_position, e.entry_key, e.entry_value::json
    FROM jsonb_each(CASE WHEN jsonb_typeof(p_args_from) = 'object' THEN p_args_from END)
        WITH ORDINALITY AS e(entry_key, entry_value, entry_position)
    UNION ALL
    SELECT e.entry_position, e.entry_key, e.entry_value
    FROM (
        SELECT horsies_run_options_json(p_args_from #>> '{}') AS doc
        WHERE jsonb_typeof(p_args_from) = 'string' AND (p_args_from #>> '{}') <> ''
    ) AS parsed
    CROSS JOIN LATERAL json_each(CASE WHEN json_typeof(parsed.doc) = 'object' THEN parsed.doc END)
        WITH ORDINALITY AS e(entry_key, entry_value, entry_position)
$$;

-- horsies_workflow_args_from_index: newest text core/baseline/0005_workflow_functions.sql:1174
CREATE OR REPLACE FUNCTION horsies_run_args_from_index(p_value json) RETURNS integer
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT CASE
        WHEN horsies_run_json_type_name(p_value) = 'int' AND p_value::text ~ '^-?[0-9]{1,10}$' THEN
            CASE
                WHEN p_value::text::bigint BETWEEN -2147483648 AND 2147483647 THEN p_value::text::integer
            END
    END
$$;

-- horsies_workflow_policy_indices_cause: newest text core/baseline/0005_workflow_functions.sql:1700
CREATE OR REPLACE FUNCTION horsies_run_policy_indices_cause(p_indices jsonb) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_cause text;
BEGIN
    IF jsonb_typeof(p_indices) <> 'array' THEN
        RETURN format('a JSON %s, not an array', jsonb_typeof(p_indices));
    END IF;
    SELECT format('item %s %s', i.position - 1, CASE
               WHEN jsonb_typeof(i.item) = 'number' AND (i.item #>> '{}') ~ '^-[0-9]+$' THEN 'is below 0'
               ELSE format('is a JSON %s, not an index', jsonb_typeof(i.item))
           END)
    INTO v_cause
    FROM jsonb_array_elements(p_indices) WITH ORDINALITY AS i(item, position)
    WHERE jsonb_typeof(i.item) <> 'number' OR (i.item #>> '{}') !~ '^[0-9]+$'
    ORDER BY i.position
    LIMIT 1;
    RETURN v_cause;
END;
$$;

-- horsies_workflow_success_cases: newest text core/baseline/0005_workflow_functions.sql:1732
CREATE OR REPLACE FUNCTION horsies_run_success_cases(p_workflow_id uuid, p_success_policy jsonb) RETURNS jsonb
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_cause text;
BEGIN
    CASE
        WHEN p_success_policy IS NULL OR jsonb_typeof(p_success_policy) = 'null' THEN
            RETURN NULL;
        WHEN jsonb_typeof(p_success_policy) <> 'object' THEN
            v_cause := format('the policy is a JSON %s, not an object', jsonb_typeof(p_success_policy));
        WHEN NOT p_success_policy ? 'cases' THEN
            v_cause := 'the policy has no cases';
        WHEN jsonb_typeof(p_success_policy -> 'cases') <> 'array' THEN
            v_cause := format('cases is a JSON %s, not an array', jsonb_typeof(p_success_policy -> 'cases'));
        ELSE
            SELECT format('cases[%s]: %s', c.position - 1, CASE
                       WHEN jsonb_typeof(c.success_case) <> 'object'
                           THEN format('the case is a JSON %s, not an object', jsonb_typeof(c.success_case))
                       WHEN NOT c.success_case ? 'required_indices' THEN 'the case has no required_indices'
                       ELSE 'required_indices: '
                           || horsies_run_policy_indices_cause(c.success_case -> 'required_indices')
                   END)
            INTO v_cause
            FROM jsonb_array_elements(p_success_policy -> 'cases') WITH ORDINALITY AS c(success_case, position)
            WHERE jsonb_typeof(c.success_case) <> 'object'
               OR NOT c.success_case ? 'required_indices'
               OR horsies_run_policy_indices_cause(c.success_case -> 'required_indices') IS NOT NULL
            ORDER BY c.position
            LIMIT 1;
            IF v_cause IS NULL
               AND coalesce(jsonb_typeof(p_success_policy -> 'optional_indices'), 'null') <> 'null' THEN
                v_cause := 'optional_indices: '
                    || horsies_run_policy_indices_cause(p_success_policy -> 'optional_indices');
            END IF;
    END CASE;
    IF v_cause IS NOT NULL THEN
        RAISE EXCEPTION 'stored success_policy of workflow % does not parse: %', p_workflow_id, v_cause
            USING ERRCODE = 'data_corrupted';
    END IF;
    RETURN p_success_policy -> 'cases';
END;
$$;

-- horsies_workflow_start_check: newest text core/baseline/0005_workflow_functions.sql:2689
CREATE OR REPLACE FUNCTION horsies_run_start_check(
    p_workflow_ids uuid[], p_names text[], p_on_errors text[], p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[], p_depths integer[], p_top_parent_workflow_id uuid,
    p_top_parent_task_index integer, p_top_depth integer, p_other_workflow_lengths integer[],
    p_node_workflow_ids uuid[], p_node_task_indexes integer[], p_node_required_lengths integer[],
    p_node_has_null boolean,
    p_failed_workflow_ids uuid[], p_failed_task_indexes integer[], p_failed_results text[]
) RETURNS void
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_workflows integer := cardinality(p_workflow_ids);
    v_nodes integer := cardinality(p_node_workflow_ids);
BEGIN
    PERFORM horsies_run_require(v_workflows >= 1, 'the workflow arrays must hold the top-level row');
    PERFORM horsies_run_require(
        cardinality(p_names) = v_workflows AND cardinality(p_on_errors) = v_workflows
        AND cardinality(p_parent_workflow_ids) = v_workflows AND cardinality(p_parent_task_indexes) = v_workflows
        AND cardinality(p_depths) = v_workflows
        AND (SELECT bool_and(l = v_workflows) FROM unnest(p_other_workflow_lengths) AS l),
        'the workflow arrays differ in length'
    );
    PERFORM horsies_run_require(
        array_position(p_workflow_ids, NULL) IS NULL AND array_position(p_names, NULL) IS NULL
        AND array_position(p_on_errors, NULL) IS NULL AND array_position(p_depths, NULL) IS NULL,
        'a workflow id, name, on_error or depth is NULL'
    );
    PERFORM horsies_run_require(
        (SELECT count(DISTINCT id) FROM unnest(p_workflow_ids) AS id) = v_workflows,
        'a workflow id repeats'
    );
    PERFORM horsies_run_require(
        p_parent_workflow_ids[1] IS NOT DISTINCT FROM p_top_parent_workflow_id
        AND p_parent_task_indexes[1] IS NOT DISTINCT FROM p_top_parent_task_index
        AND p_depths[1] = p_top_depth,
        'the first workflow row must be the top row of the tree (its parent pair and depth)'
    );
    PERFORM horsies_run_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_workflow_ids, p_parent_workflow_ids, p_parent_task_indexes, p_depths)
                 WITH ORDINALITY AS c(id, parent_id, parent_index, depth, position)
            WHERE c.position > 1
              AND (
                  c.parent_index IS NULL
                  OR NOT EXISTS (
                      SELECT 1 FROM unnest(p_workflow_ids, p_depths) AS p(id, depth)
                      WHERE p.id = c.parent_id AND p.depth + 1 = c.depth
                  )
              )
        ),
        'a child workflow row has no parent in the tree, or a depth that is not its parent''s plus one'
    );
    PERFORM horsies_run_require(
        (SELECT bool_and(l = v_nodes) FROM unnest(p_node_required_lengths) AS l) AND NOT p_node_has_null,
        'the node arrays differ in length, or a required node value is NULL'
    );
    PERFORM horsies_run_require(
        v_nodes = (SELECT count(DISTINCT (w, i)) FROM unnest(p_node_workflow_ids, p_node_task_indexes) AS n(w, i))
        AND NOT EXISTS (SELECT 1 FROM unnest(p_node_workflow_ids) AS w WHERE w <> ALL(p_workflow_ids)),
        'a node (workflow, index) pair repeats, or a node belongs to no workflow of the tree'
    );
    PERFORM horsies_run_require(
        cardinality(p_failed_task_indexes) = cardinality(p_failed_workflow_ids)
        AND cardinality(p_failed_results) = cardinality(p_failed_workflow_ids)
        AND array_position(p_failed_workflow_ids, NULL) IS NULL
        AND array_position(p_failed_task_indexes, NULL) IS NULL
        AND array_position(p_failed_results, NULL) IS NULL
        AND cardinality(p_failed_workflow_ids) = (
            SELECT count(DISTINCT (w, i)) FROM unnest(p_failed_workflow_ids, p_failed_task_indexes) AS f(w, i)
        ),
        'the failed-node arrays differ in length, hold NULL, or repeat a node'
    );
END;
$$;

-- horsies_workflow_audit_claim_renew: newest text core/baseline/0005_workflow_functions.sql:4187
CREATE OR REPLACE FUNCTION horsies_run_audit_claim_renew(p_claim_token uuid, p_claim_ttl_ms integer) RETURNS boolean
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    PERFORM horsies_run_require(p_claim_token IS NOT NULL, 'the claim token must not be NULL');
    PERFORM horsies_run_require(
        p_claim_ttl_ms BETWEEN 1 AND 3600000, 'the claim time to live must be 1 to 3,600,000 ms'
    );
    UPDATE horsies_recovery_scan_cursors c
    SET claim_expires_at = statement_timestamp() + p_claim_ttl_ms * interval '1 millisecond'
    WHERE c.scan_name = 'running_workflows'
      AND c.claim_token = p_claim_token
      AND c.claim_expires_at > statement_timestamp();
    RETURN FOUND;
END;
$$;

-- horsies_finish_workflow_success: newest text core/migrations/1001_lifecycle_record.sql:559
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
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.is_workflow_task, t.queue_name, t.task_name,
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
    IF NOT v_ctx.is_workflow_task THEN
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

-- horsies_finish_stale_attempt: newest text core/migrations/1001_lifecycle_record.sql:1359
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
    is_workflow_task boolean,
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
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.good_until, t.is_workflow_task,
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
               NULL::boolean, NULL::text, NULL::text, NULL::boolean, NULL::text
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
            NULL::boolean, NULL::text, NULL::text, NULL::boolean, NULL::text;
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
            NULL::boolean, NULL::text, NULL::text, NULL::boolean, NULL::text;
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
            NULL::boolean, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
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
        v_ctx.is_workflow_task, v_ctx.queue_name::text, v_ctx.task_name::text,
        CASE WHEN v_ctx.is_workflow_task THEN horsies_node_has_dependents(p_task_id) END,
        CASE WHEN v_ctx.is_workflow_task THEN horsies_node_downstream_child_graph(p_task_id) END;
END
$$;

-- horsies_cancelled_runs: newest text core/migrations/1003_attempt_cancelled.sql:223
CREATE OR REPLACE FUNCTION horsies_cancelled_claims(
    p_task_ids uuid[],
    p_claimed_ats timestamp with time zone[]
) RETURNS TABLE(task_id uuid, claimed_at timestamp with time zone)
    LANGUAGE plpgsql STABLE
    AS $$
#variable_conflict use_column
DECLARE
    v_count integer;
    v_index integer;
    v_task_id uuid;
    v_claimed_at timestamptz;
    v_kind text;
    v_history_claimed_at timestamptz;
    v_seen text[] := ARRAY[]::text[];
    v_pair text;
BEGIN
    IF p_task_ids IS NULL OR p_claimed_ats IS NULL THEN
        RAISE EXCEPTION 'horsies_cancelled_claims: the task ids and the claim generations are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_count := COALESCE(cardinality(p_task_ids), 0);
    IF v_count <> COALESCE(cardinality(p_claimed_ats), 0) THEN
        RAISE EXCEPTION 'horsies_cancelled_claims: % task ids and % claim generations', v_count,
            COALESCE(cardinality(p_claimed_ats), 0)
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_count > 1000 THEN
        RAISE EXCEPTION 'horsies_cancelled_claims: % pairs; at most 1000 in one call', v_count
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF array_position(p_task_ids, NULL) IS NOT NULL OR array_position(p_claimed_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_cancelled_claims: a task id or a claim generation is NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    FOR v_index IN 1..v_count LOOP
        v_task_id := p_task_ids[v_index];
        v_claimed_at := p_claimed_ats[v_index];
        v_pair := v_task_id::text || ' ' || floor(extract(epoch FROM v_claimed_at) * 1000000)::bigint::text;
        CONTINUE WHEN v_pair = ANY (v_seen);
        v_seen := v_seen || v_pair;
        CONTINUE WHEN EXISTS (SELECT 1 FROM horsies_tasks AS t WHERE t.id = v_task_id);
        SELECT p.terminalization_kind INTO v_kind FROM horsies_task_provenance_staged(v_task_id) AS p;
        CONTINUE WHEN NOT FOUND OR v_kind IS DISTINCT FROM 'CANCEL_ADMIN';
        SELECT (d.task_row).claimed_at INTO v_history_claimed_at
        FROM horsies_task_detail_staged(v_task_id) AS d
        WHERE d.location = 'HISTORY';
        CONTINUE WHEN NOT FOUND OR v_history_claimed_at IS DISTINCT FROM v_claimed_at;
        RETURN QUERY SELECT v_task_id, v_claimed_at;
    END LOOP;
END
$$;

-- horsies_workflow_retry_interval_entries: newest text core/migrations/1008_retry_policy_keys_and_custom_category.sql:40
CREATE OR REPLACE FUNCTION horsies_run_retry_interval_entries(p_intervals json) RETURNS text[]
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    CASE
        WHEN p_intervals IS NULL THEN
            RETURN ARRAY[]::text[];
        WHEN json_typeof(p_intervals) <> 'array' THEN
            RETURN ARRAY['intervals_seconds: Input should be a valid list [list_type]'];
        WHEN json_array_length(p_intervals) > 20 THEN
            RETURN ARRAY[format(
                'intervals_seconds: List should have at most 20 items after validation, not %s [too_long]',
                json_array_length(p_intervals)
            )];
        WHEN json_array_length(p_intervals) = 0 THEN
            RETURN ARRAY['intervals_seconds: List should have at least 1 item after validation, not 0 [too_short]'];
        -- An int literal from 1 to 86400 is one of 1-9999, 10000-79999, 80000-85999, 86000-86399 and 86400.
        WHEN p_intervals::text ~ (
            '^[[][[:space:]]*([1-9][0-9]{0,3}|[1-7][0-9]{4}|8[0-5][0-9]{3}|86[0-3][0-9]{2}|86400)'
            '([[:space:]]*,[[:space:]]*([1-9][0-9]{0,3}|[1-7][0-9]{4}|8[0-5][0-9]{3}|86[0-3][0-9]{2}|86400))*'
            '[[:space:]]*[]]$'
        ) THEN
            RETURN ARRAY[]::text[];
        ELSE
            RETURN ARRAY(
                SELECT format('intervals_seconds.%s: %s', i.position - 1, CASE
                    WHEN horsies_run_json_int(i.value) IS NULL THEN 'Input should be a valid integer [int_type]'
                    WHEN horsies_run_json_int(i.value) < 1 THEN 'Input should be greater than 0 [greater_than]'
                    ELSE 'Input should be less than or equal to 86400 [less_than_equal]'
                END)
                FROM json_array_elements(p_intervals) WITH ORDINALITY AS i(value, position)
                WHERE horsies_run_json_int(i.value) IS NULL
                   OR horsies_run_json_int(i.value) NOT BETWEEN 1 AND 86400
                ORDER BY i.position
            );
    END CASE;
END;
$$;

-- horsies_workflow_retry_code_entries: newest text core/migrations/1008_retry_policy_keys_and_custom_category.sql:85
CREATE OR REPLACE FUNCTION horsies_run_retry_code_entries(p_codes json) RETURNS text[]
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    CASE
        WHEN p_codes IS NULL THEN
            RETURN ARRAY['retry_for: Field required [missing]'];
        WHEN json_typeof(p_codes) <> 'array' THEN
            RETURN ARRAY['retry_for: Input should be a valid list [list_type]'];
        WHEN json_array_length(p_codes) = 0 THEN
            RETURN ARRAY['retry_for: List should have at least 1 item after validation, not 0 [too_short]'];
        WHEN horsies_run_retry_codes_plain(p_codes) THEN
            RETURN ARRAY[]::text[];
        ELSE
            RETURN ARRAY(
                SELECT format('retry_for.%s.%s', c.position - 1, m.entry)
                FROM json_array_elements(p_codes) WITH ORDINALITY AS c(value, position)
                CROSS JOIN (
                    SELECT 0 AS member, 'str: Input should be a valid string [string_type]' AS entry
                    UNION ALL
                    SELECT e.member, format(
                        'union[str-enum[OperationalErrorCode],str-enum[ContractCode],str-enum[RetrievalCode],'
                        'str-enum[OutcomeCode]].str-enum[%1$s]: Input should be an instance of %1$s [is_instance_of]',
                        e.enum_name
                    )
                    FROM unnest(ARRAY['OperationalErrorCode', 'ContractCode', 'RetrievalCode', 'OutcomeCode'])
                        WITH ORDINALITY AS e(enum_name, member)
                ) AS m
                WHERE json_typeof(c.value) <> 'string'
                ORDER BY c.position, m.member
            );
    END CASE;
END;
$$;

-- horsies_workflow_retry_policy_entries: newest text core/migrations/1008_retry_policy_keys_and_custom_category.sql:127
CREATE OR REPLACE FUNCTION horsies_run_retry_policy_entries(p_policy json) RETURNS text[]
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    c_fields CONSTANT text[] := ARRAY[
        'max_retries', 'intervals_seconds', 'backoff_strategy', 'jitter', 'max_delay_seconds', 'retry_for'
    ];
    v_max_retries json := p_policy -> 'max_retries';
    v_backoff_strategy json := p_policy -> 'backoff_strategy';
    v_jitter json := p_policy -> 'jitter';
    v_max_delay_seconds json := p_policy -> 'max_delay_seconds';
    v_extras text[] := ARRAY[]::text[];
BEGIN
    IF p_policy::jsonb - c_fields <> '{}'::jsonb THEN
        v_extras := ARRAY(
            SELECT CASE WHEN e.key = '' THEN '' ELSE e.key || ': ' END
                || 'Extra inputs are not permitted [extra_forbidden]'
            FROM json_each(p_policy) WITH ORDINALITY AS e(key, value, position)
            WHERE e.key <> ALL (c_fields)
            ORDER BY e.position
        );
    END IF;
    RETURN array_remove(ARRAY[
               CASE
                   WHEN v_max_retries IS NULL THEN NULL
                   WHEN horsies_run_json_int(v_max_retries) IS NULL
                       THEN 'max_retries: Input should be a valid integer [int_type]'
                   WHEN horsies_run_json_int(v_max_retries) < 1
                       THEN 'max_retries: Input should be greater than or equal to 1 [greater_than_equal]'
                   WHEN horsies_run_json_int(v_max_retries) > 20
                       THEN 'max_retries: Input should be less than or equal to 20 [less_than_equal]'
               END
           ], NULL)
        || horsies_run_retry_interval_entries(p_policy -> 'intervals_seconds')
        || array_remove(ARRAY[
               CASE
                   WHEN v_backoff_strategy IS NULL THEN NULL
                   WHEN json_typeof(v_backoff_strategy) = 'string'
                        AND (v_backoff_strategy #>> '{}') IN ('fixed', 'exponential') THEN NULL
                   ELSE 'backoff_strategy: Input should be ''fixed'' or ''exponential'' [literal_error]'
               END,
               CASE
                   WHEN v_jitter IS NULL OR json_typeof(v_jitter) = 'boolean' THEN NULL
                   ELSE 'jitter: Input should be a valid boolean [bool_type]'
               END,
               CASE
                   WHEN v_max_delay_seconds IS NULL OR json_typeof(v_max_delay_seconds) = 'null' THEN NULL
                   WHEN horsies_run_json_int(v_max_delay_seconds) IS NULL
                       THEN 'max_delay_seconds: Input should be a valid integer [int_type]'
                   WHEN horsies_run_json_int(v_max_delay_seconds) < 1
                       THEN 'max_delay_seconds: Input should be greater than 0 [greater_than]'
               END
           ], NULL)
        || horsies_run_retry_code_entries(p_policy -> 'retry_for')
        || v_extras;
END;
$$;

-- horsies_workflow_retry_policy_value_error: newest text core/migrations/1008_retry_policy_keys_and_custom_category.sql:197
CREATE OR REPLACE FUNCTION horsies_run_retry_policy_value_error(p_policy json) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_backoff_strategy text := coalesce(p_policy ->> 'backoff_strategy', 'fixed');
    v_max_retries integer := coalesce((p_policy ->> 'max_retries')::integer, 3);
    v_interval_count integer := coalesce(json_array_length(p_policy -> 'intervals_seconds'), 3);
    v_codes json := p_policy -> 'retry_for';
    v_error text;
BEGIN
    v_error := CASE v_backoff_strategy
        WHEN 'fixed' THEN CASE WHEN v_interval_count <> v_max_retries THEN format(
            'Fixed backoff strategy requires intervals_seconds length (%s) to match max_retries (%s). '
            'Either adjust intervals_seconds list or use exponential strategy.', v_interval_count, v_max_retries) END
        WHEN 'exponential' THEN CASE WHEN v_interval_count <> 1 THEN format(
            'Exponential backoff strategy requires exactly one base interval, got %s intervals. '
            'Use intervals_seconds=[base_seconds] for exponential backoff.', v_interval_count) END
    END;
    IF v_error IS NULL AND NOT (
        horsies_run_retry_codes_plain(v_codes) AND strpos(v_codes::text, '"WORKFLOW_STOPPED"') = 0
    ) THEN
        SELECT CASE
            WHEN c.code = '' THEN 'retry_for must be a non-empty string, got '''''
            WHEN c.code ~ '^[A-Z][A-Za-z0-9_]*(Error|Exception)$' THEN format(
                'retry_for ''%s'' looks like an exception class name; retry matching is '
                'error-code-only, use UPPER_SNAKE_CASE code names', c.code)
            WHEN c.code !~ '^[A-Z][A-Z0-9_]*$' THEN format(
                'retry_for ''%s'' is invalid; expected UPPER_SNAKE_CASE (e.g. RATE_LIMITED)', c.code)
            ELSE format(
                'retry_for ''%s'' is a reserved error code name and is not a task code; '
                'use another UPPER_SNAKE_CASE code', c.code)
        END
        INTO v_error
        FROM json_array_elements_text(v_codes) WITH ORDINALITY AS c(code, position)
        WHERE c.code = '' OR c.code ~ '^[A-Z][A-Za-z0-9_]*(Error|Exception)$' OR c.code !~ '^[A-Z][A-Z0-9_]*$'
           OR c.code = 'WORKFLOW_STOPPED'
        ORDER BY c.position
        LIMIT 1;
    END IF;
    RETURN 'Value error, ' || v_error || ' [value_error]';
END;
$$;

-- horsies_workflow_result_kind: newest text core/migrations/1009_outputless_plain_result.sql:46
CREATE OR REPLACE FUNCTION horsies_run_result_kind(p_text text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_value json := horsies_run_json_or_null(p_text);
    v_keys text[];
BEGIN
    IF p_text IS NULL THEN
        RETURN 'ABSENT';
    END IF;
    IF v_value IS NULL OR json_typeof(v_value) <> 'object' THEN
        RETURN 'UNREADABLE';
    END IF;
    IF json_typeof(v_value -> '__h_task_result__') IS DISTINCT FROM 'boolean'
        OR (v_value ->> '__h_task_result__') <> 'true' THEN
        RETURN 'UNREADABLE';
    END IF;
    v_keys := ARRAY(SELECT k FROM json_object_keys(v_value) AS k ORDER BY k COLLATE "C");
    IF v_keys IS DISTINCT FROM ARRAY['__h_task_result__', 'err', 'ok'] THEN
        RETURN 'UNREADABLE';
    END IF;
    IF json_typeof(v_value -> 'err') = 'null' THEN
        RETURN 'VALUE';
    END IF;
    IF json_typeof(v_value -> 'ok') <> 'null'
        OR json_typeof(v_value -> 'err') <> 'object'
        OR (v_value -> 'err' -> 'error_code') IS NULL THEN
        RETURN 'UNREADABLE';
    END IF;
    RETURN 'ERROR';
END;
$$;

-- horsies_workflow_err_slot: newest text core/migrations/1009_outputless_plain_result.sql:86
CREATE OR REPLACE FUNCTION horsies_run_err_slot(p_result text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
    CASE horsies_run_result_kind(p_result)
        WHEN 'ERROR' THEN
            RETURN (p_result::json -> 'err')::text;
        WHEN 'UNREADABLE' THEN
            RETURN horsies_task_error_object(
                'RESULT_DESERIALIZATION_ERROR', horsies_run_unreadable_result_cause(p_result), NULL
            );
        WHEN 'VALUE', 'ABSENT' THEN
            RETURN NULL;
    END CASE;
END;
$$;

-- horsies_run_claim_states: newest text core/migrations/1011_run_claim_states.sql:54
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

-- horsies_send_in: newest text core/migrations/1019_send_in.sql:146
CREATE OR REPLACE FUNCTION horsies_send_in(
    p_release_line integer,
    p_installation_id uuid,
    p_command_id uuid,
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
    p_key_kind text,
    p_key_digest bytea,
    p_key_scope_version smallint,
    p_key_window interval,
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea
) RETURNS TABLE(
    outcome text,
    holder_task_id uuid,
    class_key text,
    found_installation_id uuid,
    stored_state text,
    stored_settled_line integer,
    stored_target_line integer,
    migration_failed_at timestamp with time zone,
    migration_failed_version bigint,
    migration_failed_sqlstate text,
    migration_failure text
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
    v_class_kind text;
    v_class_days integer;
    v_expires_at timestamptz;
    v_send_outcome text;
    v_send_task_id uuid;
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
            NULL::uuid, NULL::text, NULL::uuid,
            v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure;
        RETURN;
    END IF;
    IF num_nulls(p_installation_id, p_command_id, p_retention_class_key) <> 0 THEN
        RAISE EXCEPTION 'horsies_send_in: the installation id, the command id and the retention class key are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 2. The installation of the caller's handle.
    SELECT i.installation_id INTO v_stored_installation FROM horsies_installation i WHERE i.only_row;
    IF v_stored_installation IS DISTINCT FROM p_installation_id THEN
        RETURN QUERY SELECT 'OTHER_INSTALLATION'::text, NULL::uuid, NULL::text, v_stored_installation,
            NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        RETURN;
    END IF;

    -- 3. The command id is new.
    IF EXISTS (SELECT 1 FROM horsies_command_answers a WHERE a.command_id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_task_provenance_staged(p_command_id)) THEN
        RAISE EXCEPTION 'horsies_send_in: the command id % is used already', p_command_id
            USING ERRCODE = 'unique_violation',
                HINT = 'Mint a new command id for every send.';
    END IF;

    -- 4. The retention class, and the expiry of an answer of this send.
    SELECT c.class_kind, c.retention_days INTO v_class_kind, v_class_days
    FROM horsies_retention_classes c
    WHERE c.class_key = p_retention_class_key;
    IF NOT FOUND THEN
        IF p_retention_class_key <> 'forever'
           AND p_retention_class_key !~ '^standard_([1-9][0-9]{0,2}|1[0-7][0-9]{2}|18[01][0-9]|182[0-5])d$' THEN
            RAISE EXCEPTION 'horsies_send_in: the retention class key has no form of a task class'
                USING ERRCODE = 'invalid_parameter_value';
        END IF;
        RETURN QUERY SELECT 'REFUSED_RETENTION_CLASS_NOT_REGISTERED'::text, NULL::uuid, p_retention_class_key,
            NULL::uuid, NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        RETURN;
    END IF;
    CASE v_class_kind
        WHEN 'FOREVER' THEN
            v_expires_at := NULL;
        WHEN 'PERIOD' THEN
            v_expires_at := statement_timestamp() + make_interval(hours => 24 * v_class_days);
        ELSE
            RAISE EXCEPTION 'horsies_send_in: the retention class is of kind %, not a task class', v_class_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    -- 5. The send. horsies_enqueue_task calls the fence again: this transaction holds ACCESS SHARE on
    -- horsies_release_line since step 1, so no transition committed in between and the answer is ADMITTED again.
    SELECT e.outcome, e.task_id INTO STRICT v_send_outcome, v_send_task_id
    FROM horsies_enqueue_task(
        p_command_id, p_task_name, p_queue_name, p_priority, p_input, p_task_options, p_execution,
        p_retention_class_key, p_retain_rerun_input, p_max_retries, p_good_until, p_sent_at, p_start_kind,
        p_start_at, p_start_delay_s, p_fingerprint_version, p_fingerprint, 'ORIGINAL', NULL, NULL, p_key_kind,
        p_key_digest, p_key_scope_version, p_key_window, 'FIRST', p_trace_kind, p_trace_carrier, p_trace_id,
        p_release_line
    ) AS e;
    CASE v_send_outcome
        WHEN 'INSERTED' THEN
            RETURN QUERY SELECT 'ENQUEUED'::text, NULL::uuid, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        WHEN 'KEY_REPLAY' THEN
            INSERT INTO horsies_command_answers (
                command_id, command_kind, answer, subject_task_id, recorded_at, expires_at
            ) VALUES (
                p_command_id, 'TASK_SEND', 'KEY_REPLAYED', v_send_task_id, statement_timestamp(), v_expires_at
            );
            RETURN QUERY SELECT 'KEY_REPLAYED'::text, v_send_task_id, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        WHEN 'KEY_CONFLICT' THEN
            INSERT INTO horsies_command_answers (
                command_id, command_kind, answer, subject_task_id, recorded_at, expires_at
            ) VALUES (
                p_command_id, 'TASK_SEND', 'KEY_CONFLICT', v_send_task_id, statement_timestamp(), v_expires_at
            );
            RETURN QUERY SELECT 'REFUSED_KEY_CONFLICT'::text, v_send_task_id, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        ELSE
            RAISE EXCEPTION 'horsies_send_in: a task already holds the command id (send outcome %)', v_send_outcome
                USING ERRCODE = 'unique_violation';
    END CASE;
END
$$;

-- horsies_enqueue_task: newest text core/migrations/1027_commit_waits_for_replication.sql:409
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
        ARRAY[p_max_retries], ARRAY[p_good_until], ARRAY[p_sent_at], ARRAY[v_enqueued_at], ARRAY[FALSE],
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

-- horsies_finish_failed_attempt: newest text core/migrations/1034_notices_after_the_commit.sql:384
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
    is_workflow_task boolean,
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
           t.worker_hostname, t.worker_pid, t.worker_process_name, t.good_until, t.is_workflow_task,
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
            NULL::boolean, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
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
               NULL::boolean, NULL::text, NULL::text, NULL::boolean, NULL::text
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
            NULL::boolean, v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text;
        RETURN;
    END IF;

    v_terminal_at := NOW();
    PERFORM horsies_move_task_to_history(
        v_ctx.task, 'FAILED', 'FAIL_RUNNING', v_terminal_at, p_result, p_error_code, p_failed_reason
    );
    IF NOT v_ctx.is_workflow_task AND p_wake THEN
        PERFORM horsies_owe_notice('task_queue_' || v_ctx.queue_name, 'capacity');
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'FAIL_RUNNING'::text,
        v_ctx.status::text, v_ctx.claimed_by_worker_id::text, v_ctx.claimed_at, NULL::text, NULL::jsonb,
        v_retry_disposition, NULL::integer, v_next_retry_at, v_good_until,
        v_ctx.is_workflow_task, v_ctx.queue_name::text, v_ctx.task_name::text,
        CASE WHEN v_ctx.is_workflow_task THEN horsies_node_has_dependents(p_task_id) END,
        CASE WHEN v_ctx.is_workflow_task THEN horsies_node_downstream_child_graph(p_task_id) END;
END
$$;

-- horsies_abandon_nodes_of_paused_workflows: newest text core/migrations/1035_run_tables.sql:1609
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

-- horsies_cancel_nodes_of_cancelled_workflow: newest text core/migrations/1035_run_tables.sql:1884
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

-- horsies_find_non_runnable_workflow_tasks: newest text core/migrations/1035_run_tables.sql:1941
CREATE OR REPLACE FUNCTION horsies_find_non_runnable_graph_node_tasks(p_task_ids uuid[]) RETURNS TABLE(id uuid, status character varying)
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

-- horsies_node_downstream_subworkflow: newest text core/migrations/1035_run_tables.sql:2306
CREATE OR REPLACE FUNCTION horsies_node_downstream_child_graph(p_task_id uuid) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT n.downstream_child_graph::text
    FROM horsies_graph_nodes n
    WHERE n.task_id = p_task_id
$$;

-- horsies_workflow_task_input: newest text core/migrations/1035_run_tables.sql:2651
CREATE OR REPLACE FUNCTION horsies_run_task_input(p_node horsies_graph_nodes) RETURNS text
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
            || ',"inner":' || horsies_run_source_value(s.status, s.result, s.node_index, s.node_id, s.task_name)
            || '}'
            ORDER BY a.entry_position
        ), ARRAY[]::text[])
        INTO v_members
        FROM horsies_run_args_from_entries(p_node.args_from) AS a
        -- One point read per key on (workflow_id, task_index): LATERAL keeps the plan a parameterized index probe
        -- whatever the statistics say, so a large workflow is never read whole per minted node.
        CROSS JOIN LATERAL (
            SELECT src.task_name, src.child_builder_name, src.status, src.result, src.node_index, src.node_id
            FROM horsies_graph_nodes src
            WHERE src.run_id = p_node.run_id
              AND src.node_index = horsies_run_args_from_index(a.entry_value)
              AND src.status IN ('COMPLETED', 'FAILED', 'SKIPPED')
        ) AS s;
    END IF;

    IF p_node.context_from IS NOT NULL THEN
        SELECT '"__h_graph_context__":{"run_id":' || to_json(p_node.run_id::text)::text
            || ',"node_index":' || p_node.node_index
            || ',"task_name":' || to_json(p_node.task_name)::text
            || ',"results_by_id":{' || coalesce(string_agg(
                to_json(s.node_id)::text || ':'
                || horsies_run_source_value(s.status, s.result, s.node_index, s.node_id, s.task_name),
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

-- horsies_workflow_node_tasks_insert: newest text core/migrations/1035_run_tables.sql:2727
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

-- horsies_workflow_move_descendants: newest text core/migrations/1035_run_tables.sql:2815
CREATE OR REPLACE FUNCTION horsies_run_move_descendants(p_workflow_id uuid, p_from_status text, p_to_status text)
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
    PERFORM horsies_run_require(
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

-- horsies_workflow_task_node_refusal: newest text core/migrations/1035_run_tables.sql:2863
CREATE OR REPLACE FUNCTION horsies_run_task_node_refusal(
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
    message := horsies_run_task_options_refusal(p_node.task_options, p_node.node_index);
    IF message IS NOT NULL THEN
        error_code := 'WORKER_SERIALIZATION_ERROR';
        RETURN;
    END IF;
    -- horsies_run_options_json takes no empty text: an empty input stays NULL here and is refused.
    IF p_node.input <> '' THEN
        v_input := horsies_run_options_json(p_node.input);
    END IF;
    IF coalesce(json_typeof(v_input), 'null') = 'null' THEN
        error_code := 'WORKER_SERIALIZATION_ERROR';
        message := 'Corrupt kwargs JSON for ' || v_node;
        RETURN;
    END IF;
    IF jsonb_typeof(p_node.args_from) = 'string' THEN
        IF (p_node.args_from #>> '{}') <> '' THEN
            v_args_from := horsies_run_options_json(p_node.args_from #>> '{}');
        END IF;
        IF coalesce(json_typeof(v_args_from), 'null') = 'null' THEN
            error_code := 'WORKER_SERIALIZATION_ERROR';
            message := 'Corrupt args_from JSON for ' || v_node;
            RETURN;
        END IF;
    END IF;
    IF EXISTS (
        SELECT 1 FROM horsies_run_args_from_entries(p_node.args_from) AS e
        WHERE horsies_run_json_type_name(e.entry_value) <> 'int'
    ) THEN
        error_code := 'WORKER_SERIALIZATION_ERROR';
        message := 'args_from has non-int values for ' || v_node;
        RETURN;
    END IF;
    IF json_typeof(v_input) = 'object' THEN
        v_static_keys := ARRAY(SELECT json_object_keys(v_input));
    END IF;
    SELECT e.entry_key INTO v_key
    FROM horsies_run_args_from_entries(p_node.args_from) AS e
    WHERE e.entry_key = ANY(v_static_keys)
    ORDER BY e.entry_position
    LIMIT 1;
    IF v_key IS NOT NULL THEN
        error_code := 'RUN_ENQUEUE_FAILED';
        message := format('args_from key ''%s'' conflicts with static kwarg (%s)', v_key, v_node);
    END IF;
END;
$$;

-- horsies_workflow_unbuildable_nodes: newest text core/migrations/1035_run_tables.sql:2926
CREATE OR REPLACE FUNCTION horsies_run_unbuildable_nodes(p_workflow_id uuid, p_task_indexes integer[])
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
        FROM horsies_run_task_node_refusal(n) AS refusal
        OFFSET 0
    ) AS r
    WHERE n.run_id = p_workflow_id
      AND n.node_index = ANY(p_task_indexes)
      AND n.status = 'ENQUEUED'
      AND ((n.node_kind = 'CHILD_GRAPH' AND w.depth >= 32) OR r.error_code IS NOT NULL)
    ORDER BY n.node_index
$$;

-- horsies_workflow_fail_unbuildable: newest text core/migrations/1035_run_tables.sql:2958
CREATE OR REPLACE FUNCTION horsies_run_fail_unbuildable(p_workflow_id uuid, p_task_indexes integer[], p_on_error text)
    RETURNS integer[]
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_failed integer[];
BEGIN
    WITH unbuildable AS (
        SELECT u.task_index, u.error_result
        FROM horsies_run_unbuildable_nodes(p_workflow_id, p_task_indexes) AS u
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

-- horsies_workflow_child_start_rows: newest text core/migrations/1035_run_tables.sql:2986
CREATE OR REPLACE FUNCTION horsies_run_child_start_rows(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS SETOF horsies_run_advance_row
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

-- horsies_workflow_output_error_data: newest text core/migrations/1035_run_tables.sql:3019
CREATE OR REPLACE FUNCTION horsies_run_output_error_data(
    p_workflow_id uuid, p_node_id text, p_task_index integer, p_task_name text
) RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT '{"run_id":' || to_json(p_workflow_id::text)::text
        || ',"output_node_id":' || coalesce(to_json(p_node_id)::text, 'null')
        || ',"output_node_index":' || p_task_index
        || ',"output_task_name":' || to_json(p_task_name)::text || '}'
$$;

-- horsies_workflow_explicit_output: newest text core/migrations/1035_run_tables.sql:3031
CREATE OR REPLACE FUNCTION horsies_run_explicit_output(p_workflow_id uuid, p_output_task_index integer) RETURNS text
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
                horsies_run_output_error_data(p_workflow_id, v_node.node_id, p_output_task_index, v_node.task_name),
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
                horsies_run_output_error_data(p_workflow_id, v_node.node_id, p_output_task_index, v_node.task_name),
                NULL, NULL
            );
        ELSE
            RAISE EXCEPTION 'workflow % output node % is % at completion', p_workflow_id, p_output_task_index,
                v_node.status USING ERRCODE = 'data_corrupted';
    END CASE;
END;
$$;

-- horsies_workflow_failure_error: newest text core/migrations/1035_run_tables.sql:3073
CREATE OR REPLACE FUNCTION horsies_run_failure_error(p_workflow_id uuid, p_success_policy jsonb) RETURNS text
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_cases jsonb := horsies_run_success_cases(p_workflow_id, p_success_policy);
    v_required jsonb;
    v_error text;
BEGIN
    IF v_cases IS NULL THEN
        SELECT horsies_run_err_slot(n.result) INTO v_error
        FROM horsies_graph_nodes n
        WHERE n.run_id = p_workflow_id AND n.status = 'FAILED'
        ORDER BY n.node_index
        LIMIT 1;
        RETURN v_error;
    END IF;
    SELECT coalesce(jsonb_agg(r.value), '[]'::jsonb) INTO v_required
    FROM jsonb_array_elements(v_cases) AS c(success_case)
    CROSS JOIN LATERAL jsonb_array_elements(c.success_case -> 'required_indices') AS r(value);
    SELECT horsies_run_err_slot(n.result) INTO v_error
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

-- horsies_workflow_promote_and_complete: newest text core/migrations/1035_run_tables.sql:3106
CREATE OR REPLACE FUNCTION horsies_run_promote_and_complete(p_workflow_id uuid, p_task_index integer, p_dependents text)
    RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    PERFORM horsies_run_require(p_dependents IN ('NONE', 'READ'), 'dependents must be NONE or READ');
    IF NOT EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE') THEN
        RETURN;
    END IF;
    IF p_dependents = 'READ' THEN
        RETURN QUERY SELECT * FROM horsies_run_promote(p_workflow_id, ARRAY[p_task_index], NULL, NULL);
    END IF;
    PERFORM horsies_run_try_complete(p_workflow_id);
END;
$$;

-- horsies_workflow_progress: newest text core/migrations/1035_run_tables.sql:3124
CREATE OR REPLACE FUNCTION horsies_run_progress(p_workflow_id uuid, p_task_index integer, p_dependents text)
    RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_node record;
BEGIN
    PERFORM horsies_run_require(p_dependents IN ('NONE', 'READ'), 'dependents must be NONE or READ');
    SELECT n.status, n.result INTO v_node
    FROM horsies_graph_nodes n
    WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index;
    IF v_node.status = 'FAILED'
       AND NOT horsies_run_record_failure(p_workflow_id, horsies_run_err_slot(v_node.result)) THEN
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_run_promote_and_complete(p_workflow_id, p_task_index, p_dependents);
END;
$$;

-- horsies_workflow_outcome_row: newest text core/migrations/1035_run_tables.sql:3145
CREATE OR REPLACE FUNCTION horsies_run_outcome_row(
    p_disposition text, p_workflow_id uuid, p_ended_check boolean, p_detail text
) RETURNS horsies_run_advance_row
    LANGUAGE sql STABLE
AS $$
    SELECT ROW(
        'OUTCOME', p_disposition, p_workflow_id, NULL, w.status::text,
        CASE WHEN p_ended_check AND w.status IN ('COMPLETED', 'FAILED') AND w.parent_run_id IS NOT NULL
             THEN w.id END,
        p_detail,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    )::horsies_run_advance_row
    FROM (SELECT 1) AS one
    LEFT JOIN horsies_runs w ON w.id = p_workflow_id
$$;

-- horsies_workflow_child_finish: newest text core/migrations/1035_run_tables.sql:3162
CREATE OR REPLACE FUNCTION horsies_run_child_finish(p_child_workflow_id uuid) RETURNS SETOF horsies_run_advance_row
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
        RETURN NEXT horsies_run_outcome_row('CHILD_ABSENT', p_child_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_child.parent_run_id IS NULL THEN
        RETURN NEXT horsies_run_outcome_row('NOT_A_CHILD', p_child_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_child.status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN
        RETURN NEXT horsies_run_outcome_row('CHILD_NOT_TERMINAL', p_child_workflow_id, FALSE, v_child.status);
        RETURN;
    END IF;
    PERFORM 1 FROM horsies_runs w WHERE w.id = v_child.parent_run_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NEXT horsies_run_outcome_row('PARENT_ABSENT', v_child.parent_run_id, FALSE, NULL);
        RETURN;
    END IF;
    SELECT * INTO v_node FROM horsies_run_child_node_result(p_child_workflow_id);
    UPDATE horsies_graph_nodes n
    SET status = v_node.node_status, result = v_node.node_result, child_run_summary = v_node.summary,
        completed_at = now()
    WHERE n.run_id = v_child.parent_run_id
      AND n.node_index = v_child.parent_node_index
      AND n.status NOT IN ('COMPLETED', 'FAILED', 'SKIPPED');
    IF NOT FOUND THEN
        RETURN NEXT horsies_run_outcome_row('ALREADY_APPLIED', v_child.parent_run_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_node.node_status = 'FAILED'
       AND NOT horsies_run_record_failure(v_child.parent_run_id, v_node.failure_error) THEN
        RETURN NEXT horsies_run_outcome_row('APPLIED', v_child.parent_run_id, TRUE, NULL);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_run_promote_and_complete(
        v_child.parent_run_id, v_child.parent_node_index, 'READ'
    );
    RETURN NEXT horsies_run_outcome_row('APPLIED', v_child.parent_run_id, TRUE, NULL);
END;
$$;

-- horsies_workflow_phase2_source: newest text core/migrations/1035_run_tables.sql:3214
CREATE OR REPLACE FUNCTION horsies_run_phase2_source(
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

-- horsies_workflow_node_finish: newest text core/migrations/1035_run_tables.sql:3251
CREATE OR REPLACE FUNCTION horsies_run_node_finish(p_task_id uuid, p_wake boolean, p_dependents text)
    RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_apply record;
    v_row horsies_run_advance_row;
    v_owes_child_start boolean := FALSE;
BEGIN
    PERFORM horsies_run_require(p_task_id IS NOT NULL, 'task id must not be NULL');
    PERFORM horsies_run_require(p_dependents IN ('NONE', 'READ'), 'dependents must be NONE or READ');
    SELECT * INTO v_apply FROM horsies_run_node_apply(p_task_id, p_wake);
    IF v_apply.disposition <> 'APPLIED' THEN
        RETURN NEXT horsies_run_outcome_row(v_apply.disposition, v_apply.workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    FOR v_row IN SELECT * FROM horsies_run_progress(v_apply.workflow_id, v_apply.task_index, p_dependents) LOOP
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
    RETURN NEXT horsies_run_outcome_row('APPLIED', v_apply.workflow_id, TRUE, NULL);
END;
$$;

-- horsies_workflow_apply_recovery_limit: newest text core/migrations/1035_run_tables.sql:3285
CREATE OR REPLACE FUNCTION horsies_run_apply_recovery_limit(
    p_workflow_id uuid, p_task_index integer, p_limit_error text, p_limit_node_result text
) RETURNS text
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
BEGIN
    PERFORM horsies_run_require(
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

-- horsies_workflow_phase2_recover: newest text core/migrations/1035_run_tables.sql:3325
CREATE OR REPLACE FUNCTION horsies_run_phase2_recover(p_task_id uuid, p_attempt_bound integer)
    RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_apply record;
    v_attempts integer;
    v_verdict horsies_phase2_quarantine_verdict;
BEGIN
    PERFORM horsies_run_require(p_task_id IS NOT NULL, 'task id must not be NULL');
    PERFORM horsies_run_require(p_attempt_bound BETWEEN 3 AND 1000, 'attempt bound must be 3..1000');
    SELECT * INTO v_apply FROM horsies_run_node_apply(p_task_id, FALSE);
    CASE v_apply.disposition
        WHEN 'APPLIED' THEN
            RETURN QUERY SELECT * FROM horsies_run_progress(v_apply.workflow_id, v_apply.task_index, 'READ');
            RETURN NEXT horsies_run_outcome_row('APPLIED', v_apply.workflow_id, TRUE, NULL);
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
            RETURN NEXT horsies_run_outcome_row(
                v_apply.disposition, v_apply.workflow_id, FALSE,
                CASE WHEN v_verdict IS NULL THEN NULL
                     ELSE v_verdict.verdict || coalesce(': ' || v_verdict.detail, '') END
            );
        ELSE
            RETURN NEXT horsies_run_outcome_row(v_apply.disposition, v_apply.workflow_id, FALSE, NULL);
    END CASE;
END;
$$;

-- horsies_workflow_start_nodes: newest text core/migrations/1035_run_tables.sql:3364
CREATE OR REPLACE FUNCTION horsies_run_start_nodes(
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

-- horsies_workflow_start_failed_node: newest text core/migrations/1035_run_tables.sql:3438
CREATE OR REPLACE FUNCTION horsies_run_start_failed_node(p_workflow_id uuid, p_task_index integer, p_result text)
    RETURNS SETOF horsies_run_advance_row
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
    RETURN QUERY SELECT * FROM horsies_run_progress(p_workflow_id, p_task_index, 'READ');
END;
$$;

-- horsies_workflow_start_advance: newest text core/migrations/1035_run_tables.sql:3460
CREATE OR REPLACE FUNCTION horsies_run_start_advance(p_workflow_id uuid, p_top_workflow_id uuid)
    RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_child uuid := p_workflow_id;
    v_next uuid;
    v_levels integer := 0;
    v_row horsies_run_advance_row;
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
        FOR v_row IN SELECT * FROM horsies_run_child_finish(v_child) LOOP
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

-- horsies_workflow_start_tree: newest text core/migrations/1035_run_tables.sql:3499
CREATE OR REPLACE FUNCTION horsies_run_start_tree(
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
) RETURNS SETOF horsies_run_advance_row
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
    PERFORM horsies_run_start_nodes(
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
                RETURN QUERY SELECT * FROM horsies_run_start_failed_node(
                    p_workflow_id, v_root.node_index, v_root.failed_result
                );
            WHEN v_root.child_position IS NOT NULL THEN
                v_child := horsies_run_start_child_row(
                    v_root.child_position::integer, p_workflow_ids, p_names, p_definition_keys, p_on_errors,
                    p_output_task_indexes, p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths,
                    p_sent_at, p_root_workflow_id, p_trace_carrier, p_trace_id
                );
                RETURN QUERY SELECT * FROM horsies_run_start_tree(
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

    RETURN QUERY SELECT * FROM horsies_run_start_advance(p_workflow_id, p_top_workflow_id);

    IF EXISTS (SELECT 1 FROM horsies_runs w WHERE w.id = p_workflow_id AND w.status = 'ACTIVE') THEN
        RETURN QUERY SELECT * FROM horsies_run_promote(
            p_workflow_id, NULL, NULL,
            ARRAY(SELECT n.node_index FROM horsies_graph_nodes n
                  WHERE n.run_id = p_workflow_id AND n.status = 'READY' ORDER BY n.node_index)
        );
    END IF;
END;
$$;

-- horsies_workflow_tree_check: newest text core/migrations/1035_run_tables.sql:3593
CREATE OR REPLACE FUNCTION horsies_run_tree_check(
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
    PERFORM horsies_run_start_check(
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
    PERFORM horsies_run_require(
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
    PERFORM horsies_run_require(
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

-- horsies_workflow_expire_paused: newest text core/migrations/1035_run_tables.sql:3705
CREATE OR REPLACE FUNCTION horsies_run_expire_paused(p_workflow_id uuid, p_older_than_us bigint, p_error text)
    RETURNS TABLE (outcome text, observed_status text, expired_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_workflow record;
    v_moved uuid[];
BEGIN
    PERFORM horsies_run_require(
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
    FROM horsies_cancel_nodes_of_cancelled_run(ARRAY[p_workflow_id]) AS o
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

-- horsies_workflow_node_reevaluate: newest text core/migrations/1035_run_tables.sql:3758
CREATE OR REPLACE FUNCTION horsies_run_node_reevaluate(p_workflow_id uuid, p_task_index integer)
    RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_status text;
    v_node_status text;
BEGIN
    PERFORM horsies_run_require(
        p_workflow_id IS NOT NULL AND p_task_index IS NOT NULL, 'the workflow id and task index must not be NULL'
    );
    SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NEXT horsies_run_outcome_row('NOT_FOUND', p_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_status <> 'ACTIVE' THEN
        RETURN NEXT horsies_run_outcome_row('NOT_RUNNING', p_workflow_id, FALSE, v_status);
        RETURN;
    END IF;
    SELECT n.status INTO v_node_status
    FROM horsies_graph_nodes n WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index;
    IF v_node_status IS DISTINCT FROM 'PENDING' THEN
        RETURN NEXT horsies_run_outcome_row('STALE', p_workflow_id, FALSE, v_node_status);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_run_promote(p_workflow_id, NULL, ARRAY[p_task_index], NULL);
    PERFORM horsies_run_try_complete(p_workflow_id);
    SELECT n.status INTO v_node_status
    FROM horsies_graph_nodes n WHERE n.run_id = p_workflow_id AND n.node_index = p_task_index;
    RETURN NEXT horsies_run_outcome_row(
        CASE WHEN v_node_status = 'PENDING' THEN 'WAITING' ELSE 'APPLIED' END, p_workflow_id, TRUE, v_node_status
    );
END;
$$;

-- horsies_workflow_nodes_enqueue_ready: newest text core/migrations/1035_run_tables.sql:3796
CREATE OR REPLACE FUNCTION horsies_run_nodes_enqueue_ready(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_status text;
    v_ready integer[];
BEGIN
    PERFORM horsies_run_require(
        p_workflow_id IS NOT NULL AND cardinality(p_task_indexes) >= 1
        AND array_position(p_task_indexes, NULL) IS NULL
        AND cardinality(p_task_indexes) = (SELECT count(DISTINCT i) FROM unnest(p_task_indexes) AS i),
        'the workflow id must not be NULL, and the task indexes must be one or more distinct non-NULL values'
    );
    SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NEXT horsies_run_outcome_row('NOT_FOUND', p_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    IF v_status <> 'ACTIVE' THEN
        RETURN NEXT horsies_run_outcome_row('NOT_RUNNING', p_workflow_id, FALSE, v_status);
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
        RETURN NEXT horsies_run_outcome_row('STALE', p_workflow_id, FALSE, NULL);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_run_promote(p_workflow_id, NULL, NULL, v_ready);
    PERFORM horsies_run_try_complete(p_workflow_id);
    RETURN NEXT horsies_run_outcome_row('APPLIED', p_workflow_id, TRUE, to_json(v_ready)::text);
END;
$$;

-- horsies_workflow_recovery_audit_page: newest text core/migrations/1035_run_tables.sql:3840
CREATE OR REPLACE FUNCTION horsies_run_recovery_audit_page(p_max_rows integer, p_claim_token uuid, p_claim_ttl_ms integer)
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
    PERFORM horsies_run_require(p_max_rows BETWEEN 1 AND 1000, 'the page size must be 1 to 1000');
    PERFORM horsies_run_require(p_claim_token IS NOT NULL, 'the claim token must not be NULL');
    PERFORM horsies_run_require(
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

-- horsies_workflow_recover_completion: newest text core/migrations/1035_run_tables.sql:3998
CREATE OR REPLACE FUNCTION horsies_run_recover_completion(p_workflow_id uuid, p_claim_token uuid, p_claim_ttl_ms integer)
    RETURNS TABLE (outcome text, workflow_status text, advance_child_workflow_id uuid)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_written text;
    v_workflow record;
BEGIN
    PERFORM horsies_run_require(p_workflow_id IS NOT NULL, 'the workflow id must not be NULL');
    IF NOT horsies_run_audit_claim_renew(p_claim_token, p_claim_ttl_ms) THEN
        RETURN QUERY SELECT 'AUDIT_CLAIM_LOST'::text, NULL::text, NULL::uuid;
        RETURN;
    END IF;
    PERFORM 1 FROM horsies_runs w WHERE w.id = p_workflow_id FOR UPDATE;
    v_written := horsies_run_try_complete(p_workflow_id);
    SELECT w.status, w.parent_run_id INTO v_workflow FROM horsies_runs w WHERE w.id = p_workflow_id;
    RETURN QUERY SELECT coalesce(v_written, 'UNCHANGED'), v_workflow.status::text,
        CASE WHEN v_written IS NOT NULL AND v_workflow.parent_run_id IS NOT NULL THEN p_workflow_id END;
END;
$$;

-- horsies_workflow_fail_orphaned: newest text core/migrations/1035_run_tables.sql:4022
CREATE OR REPLACE FUNCTION horsies_run_fail_orphaned(
    p_workflow_id uuid, p_claim_token uuid, p_claim_ttl_ms integer, p_error text
) RETURNS TABLE (outcome text, workflow_status text, advance_child_workflow_id uuid)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
#variable_conflict use_column
DECLARE
    v_workflow record;
BEGIN
    PERFORM horsies_run_require(
        p_workflow_id IS NOT NULL AND p_error IS NOT NULL, 'the workflow id and error must not be NULL'
    );
    IF NOT horsies_run_audit_claim_renew(p_claim_token, p_claim_ttl_ms) THEN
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

-- horsies_workflow_recovery_record_raise: newest text core/migrations/1035_run_tables.sql:4058
CREATE OR REPLACE FUNCTION horsies_run_recovery_record_raise(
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
    PERFORM horsies_run_require(
        p_workflow_id IS NOT NULL AND p_pass_id IS NOT NULL, 'the workflow id and pass id must not be NULL'
    );
    PERFORM horsies_run_require(
        p_case IN ('pending_terminal_deps', 'ready_not_enqueued', 'ready_child_graph_not_started',
                   'completed_child_parent_not_updated', 'all_nodes_terminal_run_active')
        AND (p_case = 'all_nodes_terminal_run_active') = (p_task_index IS NULL)
        AND (p_task_index IS NULL OR p_task_index >= 0),
        'the case must be a counted recovery case, with a node index exactly when it names a node'
    );
    PERFORM horsies_run_require(
        char_length(p_error_type) BETWEEN 1 AND 255 AND char_length(p_error_detail) BETWEEN 0 AND 500,
        'the error type must be 1 to 255 characters and the detail 0 to 500'
    );
    PERFORM horsies_run_require(p_limit BETWEEN 3 AND 1000, 'the failure limit must be 3 to 1000');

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
        v_outcome := horsies_run_apply_recovery_limit(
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

-- horsies_monitoring_workflow_runs: newest text core/migrations/1035_run_tables.sql:4342
CREATE OR REPLACE FUNCTION horsies_monitoring_runs(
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
        RAISE EXCEPTION 'horsies_monitoring_runs: the limit is required'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    IF p_limit < 1 OR p_limit > c_max_limit THEN
        RAISE EXCEPTION 'horsies_monitoring_runs: limit % is outside 1..%', p_limit, c_max_limit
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

-- horsies_monitoring_workflow_node: newest text core/migrations/1035_run_tables.sql:4386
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

-- horsies_workflow_record_failure: newest text core/migrations/1035_run_tables.sql:4596
CREATE OR REPLACE FUNCTION horsies_run_record_failure(p_workflow_id uuid, p_error text) RETURNS boolean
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
            SELECT horsies_run_err_slot(n.result) INTO v_error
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
                    || horsies_run_move_descendants(p_workflow_id, 'ACTIVE', 'PAUSED');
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

-- horsies_workflow_promote_level: newest text core/migrations/1035_run_tables.sql:4638
CREATE OR REPLACE FUNCTION horsies_run_promote_level(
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

-- horsies_workflow_promote: newest text core/migrations/1035_run_tables.sql:4717
CREATE OR REPLACE FUNCTION horsies_run_promote(
    p_workflow_id uuid,
    p_source_indexes integer[],
    p_candidate_indexes integer[],
    p_ready_indexes integer[]
) RETURNS SETOF horsies_run_advance_row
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
            v_failed := horsies_run_fail_unbuildable(p_workflow_id, v_new, v_wf.on_error);
            IF cardinality(v_failed) > 0 THEN
                IF NOT horsies_run_record_failure(
                    p_workflow_id,
                    (SELECT horsies_run_err_slot(n.result) FROM horsies_graph_nodes n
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
        SELECT * INTO v_level FROM horsies_run_promote_level(p_workflow_id, v_sources, v_candidates);
        v_new := v_level.enqueued;
        v_sources := v_level.skipped;
        v_candidates := ARRAY[]::integer[];
    END LOOP;

    PERFORM horsies_run_node_tasks_insert(p_workflow_id, v_enqueued, now());
    RETURN QUERY SELECT * FROM horsies_run_child_start_rows(p_workflow_id, v_enqueued);
END;
$$;

-- horsies_monitoring_workflow_run: newest text core/migrations/1035_run_tables.sql:4818
CREATE OR REPLACE FUNCTION horsies_monitoring_run(p_workflow_id uuid)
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
        RAISE EXCEPTION 'horsies_monitoring_run: the workflow id is required'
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
        RAISE EXCEPTION 'horsies_monitoring_run: no bookkeeping row of migration % records the start of '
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
        RAISE EXCEPTION 'horsies_monitoring_run: run % has more than % nodes', p_workflow_id, c_max_nodes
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

-- horsies_workflow_start_top_row: newest text core/migrations/1035_run_tables.sql:4997
CREATE OR REPLACE FUNCTION horsies_run_start_top_row(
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

-- horsies_workflow_start_child_row: newest text core/migrations/1035_run_tables.sql:5027
CREATE OR REPLACE FUNCTION horsies_run_start_child_row(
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

-- horsies_workflow_child_start: newest text core/migrations/1035_run_tables.sql:5064
CREATE OR REPLACE FUNCTION horsies_run_child_start(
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
) RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_parent record;
    v_node record;
    v_child uuid := p_workflow_ids[1];
BEGIN
    PERFORM horsies_run_require(
        p_parent_workflow_id IS NOT NULL AND p_parent_task_index IS NOT NULL,
        'the parent workflow id and task index must not be NULL'
    );
    PERFORM horsies_run_require(
        p_outcome_kind IN ('TREE', 'FAILURE'), 'the outcome kind must be TREE or FAILURE'
    );
    CASE p_outcome_kind
        WHEN 'TREE' THEN
            PERFORM horsies_run_require(
                p_failure_result IS NULL AND p_sent_at IS NOT NULL,
                'a TREE child start takes sent_at and no failure result'
            );
            PERFORM horsies_run_tree_check(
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
            PERFORM horsies_run_require(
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
            PERFORM horsies_run_require(
                horsies_run_result_kind(p_failure_result) = 'ERROR',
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
        RETURN NEXT horsies_run_outcome_row('STALE', p_parent_workflow_id, FALSE, v_node.status::text);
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
        RETURN NEXT horsies_run_outcome_row(
            'WORKFLOW_NOT_RUNNING', p_parent_workflow_id, FALSE, v_parent.status::text
        );
        RETURN;
    END IF;

    CASE p_outcome_kind
        WHEN 'TREE' THEN
            PERFORM horsies_run_require(
                p_depths[1] = v_parent.depth + 1,
                'the child row must have the depth of its parent workflow plus one'
            );
            IF NOT horsies_run_start_top_row(
                p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_parent.root_run_id,
                v_parent.trace_carrier, v_parent.trace_id, NULL, NULL
            ) THEN
                RAISE EXCEPTION 'child workflow % of workflow % node % exists already', v_child, p_parent_workflow_id,
                    p_parent_task_index USING ERRCODE = 'unique_violation';
            END IF;
            UPDATE horsies_graph_nodes n SET status = 'RUNNING', child_run_id = v_child WHERE n.id = v_node.id;
            RETURN QUERY SELECT * FROM horsies_run_start_tree(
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
                RETURN QUERY SELECT * FROM horsies_run_child_finish(v_child) AS r WHERE r.row_kind <> 'OUTCOME';
            END IF;
            RETURN NEXT horsies_run_outcome_row('STARTED', p_parent_workflow_id, TRUE, NULL);
        WHEN 'FAILURE' THEN
            UPDATE horsies_graph_nodes n
            SET status = 'FAILED', result = p_failure_result, completed_at = now()
            WHERE n.id = v_node.id;
            RETURN QUERY SELECT * FROM horsies_run_progress(p_parent_workflow_id, p_parent_task_index, 'READ');
            RETURN NEXT horsies_run_outcome_row('NODE_FAILED', p_parent_workflow_id, TRUE, NULL);
    END CASE;
END;
$$;

-- horsies_task_error_envelope: newest text core/migrations/1035_run_tables.sql:5231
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
    PERFORM horsies_run_require(
        p_error_code IN (
            'UPSTREAM_SKIPPED', 'RUN_OUTPUT_SKIPPED', 'RUN_SUCCESS_CASE_NOT_MET',
            'RESULT_DESERIALIZATION_ERROR', 'CHILD_RUN_FAILED', 'CHILD_GRAPH_DEPTH_LIMIT_REACHED',
            'RUN_ENQUEUE_FAILED', 'RUN_RECOVERY_LIMIT_REACHED', 'WORKER_SERIALIZATION_ERROR'
        ),
        format('engine error code %L is not in the engine catalog', p_error_code)
    );
    PERFORM horsies_run_require(p_message IS NOT NULL, 'engine error message is NULL');
    PERFORM horsies_run_require(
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

-- horsies_workflow_try_complete: newest text core/migrations/1035_run_tables.sql:5269
CREATE OR REPLACE FUNCTION horsies_run_try_complete(p_workflow_id uuid) RETURNS text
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

    v_cases := horsies_run_success_cases(p_workflow_id, v_wf.success_policy);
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
                ELSE horsies_run_explicit_output(p_workflow_id, v_wf.output_node_index)
            END,
            completed_at = now(),
            updated_at = now()
        WHERE id = p_workflow_id AND status = 'ACTIVE';
        RETURN 'COMPLETED';
    END IF;
    UPDATE horsies_runs
    SET status = 'FAILED',
        result = NULL,
        error = coalesce(horsies_run_failure_error(p_workflow_id, v_wf.success_policy), error),
        completed_at = now(),
        updated_at = now()
    WHERE id = p_workflow_id AND status = 'ACTIVE';
    RETURN 'FAILED';
END;
$$;

-- horsies_workflow_child_node_result: newest text core/migrations/1035_run_tables.sql:5336
CREATE OR REPLACE FUNCTION horsies_run_child_node_result(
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
    v_kind := horsies_run_result_kind(v_child.result);
    v_error := horsies_run_json_or_null(v_child.error);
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
    failure_error := horsies_run_err_slot(node_result);
END;
$$;

-- horsies_workflow_start: newest text core/migrations/1035_run_tables.sql:5412
CREATE OR REPLACE FUNCTION horsies_run_start(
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
) RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_top uuid := p_workflow_ids[1];
    v_stored record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_run_start');
    PERFORM horsies_run_require(p_sent_at IS NOT NULL, 'sent_at must not be NULL');
    PERFORM horsies_run_require(
        p_trace_kind IN ('NO_CARRIER', 'CARRIER'), 'the trace kind must be NO_CARRIER or CARRIER'
    );
    CASE p_trace_kind
        WHEN 'NO_CARRIER' THEN
            PERFORM horsies_run_require(
                num_nulls(p_trace_carrier, p_trace_id) = 2, 'a start with no carrier has no trace values'
            );
        WHEN 'CARRIER' THEN
            PERFORM horsies_run_require(
                num_nulls(p_trace_carrier, p_trace_id) = 0 AND octet_length(p_trace_id) = 16,
                'a start with a carrier names its text and its 16-byte trace id'
            );
    END CASE;
    PERFORM horsies_run_require(
        p_command_fingerprint_version IS NOT NULL AND p_command_fingerprint_version > 0
        AND p_command_fingerprint IS NOT NULL AND octet_length(p_command_fingerprint) = 32,
        'a top-level start names its start command: a version above 0 and a 32-byte fingerprint'
    );
    PERFORM horsies_run_tree_check(
        NULL, NULL, 0, p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes,
        p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids,
        p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
        p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_deps, p_node_join_types,
        p_node_min_successes, p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
        p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names, p_node_sub_definition_keys,
        p_node_sub_workflow_params, p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );

    IF NOT horsies_run_start_top_row(
        p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
        p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_top, p_trace_carrier, p_trace_id,
        p_command_fingerprint_version, p_command_fingerprint
    ) THEN
        -- The conflict locked the row, so it is still there.
        SELECT w.name, w.parent_run_id, w.command_fingerprint_version, w.command_fingerprint
        INTO STRICT v_stored
        FROM horsies_runs w
        WHERE w.id = v_top;
        RETURN NEXT horsies_run_outcome_row(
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
    RETURN QUERY SELECT * FROM horsies_run_start_tree(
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
    RETURN NEXT horsies_run_outcome_row('STARTED', v_top, FALSE, NULL);
END;
$$;

-- horsies_workflow_cancel: newest text core/migrations/1035_run_tables.sql:5532
CREATE OR REPLACE FUNCTION horsies_run_cancel(p_workflow_id uuid, p_release_line integer)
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
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_run_cancel');
    PERFORM horsies_run_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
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
    FROM horsies_cancel_nodes_of_cancelled_run(v_tree) AS o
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

-- horsies_workflow_settle_ended_node: newest text core/migrations/1035_run_tables.sql:5603
CREATE OR REPLACE FUNCTION horsies_run_settle_ended_node(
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
        RAISE EXCEPTION 'horsies_run_settle_ended_node: every argument is required'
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
                SELECT * INTO v_child_node FROM horsies_run_child_node_result(v_node.child_run_id);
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

-- horsies_workflow_phase2_record_raise: newest text core/migrations/1035_run_tables.sql:5709
CREATE OR REPLACE FUNCTION horsies_run_phase2_record_raise(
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
    PERFORM horsies_run_require(p_attempt_bound BETWEEN 3 AND 1000, 'attempt bound must be 3..1000');
    PERFORM horsies_run_require(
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
                v_limit := horsies_run_apply_recovery_limit(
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

-- horsies_workflow_claimed_tasks_settle: newest text core/migrations/1035_run_tables.sql:5775
CREATE OR REPLACE FUNCTION horsies_run_claimed_tasks_settle(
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
    PERFORM horsies_run_require(
        p_task_ids IS NOT NULL AND p_claimed_ats IS NOT NULL AND p_worker_id IS NOT NULL,
        'the task ids, claim generations and worker id must not be NULL'
    );
    PERFORM horsies_run_require(
        cardinality(p_task_ids) = cardinality(p_claimed_ats)
        AND array_position(p_task_ids, NULL) IS NULL AND array_position(p_claimed_ats, NULL) IS NULL,
        'the task id and claim generation arrays differ in length or hold NULL'
    );
    PERFORM horsies_run_require(cardinality(p_task_ids) <= c_max_tasks, 'at most 1000 task ids per call');
    PERFORM horsies_run_require(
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

-- horsies_workflow_task_stop_before_start: newest text core/migrations/1035_run_tables.sql:5893
CREATE OR REPLACE FUNCTION horsies_run_task_stop_before_start(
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
    PERFORM horsies_run_require(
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

-- horsies_workflow_pause: newest text core/migrations/1035_run_tables.sql:5998
CREATE OR REPLACE FUNCTION horsies_run_pause(p_workflow_id uuid, p_release_line integer)
    RETURNS TABLE (outcome text, observed_status text, paused_workflow_ids uuid[], abandoned_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_paused uuid[];
    v_abandoned uuid[];
    v_status text;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_run_pause');
    PERFORM horsies_run_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_runs w SET status = 'PAUSED', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'ACTIVE';
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id;
        RETURN QUERY SELECT CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_RUNNING' END,
            v_status, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    v_paused := ARRAY[p_workflow_id] || horsies_run_move_descendants(p_workflow_id, 'ACTIVE', 'PAUSED');
    INSERT INTO horsies_run_events (
        run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class,
        terminalization_kind, run_level_run_id
    )
    SELECT p.id, nextval('horsies_run_event_id'), 'RUN_PAUSED', now(), NULL, NULL, NULL, NULL, p.id
    FROM unnest(v_paused) WITH ORDINALITY AS p(id, position)
    ORDER BY p.position;
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_abandoned
    FROM horsies_abandon_nodes_of_paused_runs(v_paused) AS o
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

-- horsies_workflow_resume: newest text core/migrations/1035_run_tables.sql:6049
CREATE OR REPLACE FUNCTION horsies_run_resume(p_workflow_id uuid, p_release_line integer) RETURNS SETOF horsies_run_advance_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_resumed uuid[];
    v_status text;
    v_workflow record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_run_resume');
    PERFORM horsies_run_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_runs w SET status = 'ACTIVE', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'PAUSED';
    IF NOT FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        SELECT w.status INTO v_status FROM horsies_runs w WHERE w.id = p_workflow_id;
        RETURN NEXT horsies_run_outcome_row(
            CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_PAUSED' END, p_workflow_id, FALSE, v_status
        );
        RETURN;
    END IF;
    v_resumed := ARRAY[p_workflow_id] || horsies_run_move_descendants(p_workflow_id, 'PAUSED', 'ACTIVE');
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
        RETURN QUERY SELECT * FROM horsies_run_promote(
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
        PERFORM horsies_run_try_complete(v_workflow.id);
        IF EXISTS (
            SELECT 1 FROM horsies_runs w WHERE w.id = v_workflow.id AND w.status IN ('COMPLETED', 'FAILED')
        ) THEN
            RETURN QUERY SELECT * FROM horsies_run_child_finish(v_workflow.id) AS r WHERE r.row_kind <> 'OUTCOME';
        END IF;
    END LOOP;
    PERFORM horsies_run_try_complete(p_workflow_id);
    RETURN NEXT horsies_run_outcome_row('RESUMED', p_workflow_id, TRUE, NULL);
END;
$$;

-- horsies_workflow_child_starts_defer: newest text core/migrations/1035_run_tables.sql:6112
CREATE OR REPLACE FUNCTION horsies_run_child_starts_defer(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS integer[]
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_written integer[];
BEGIN
    PERFORM horsies_run_require(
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

-- horsies_notify_workflow_status_change: newest text core/migrations/1035_run_tables.sql:6267
CREATE OR REPLACE FUNCTION horsies_notify_run_status_change() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'PAUSED', 'EXPIRED', 'BLOCKED') THEN
        PERFORM horsies_owe_notice('horsies_run_done', NEW.id::text);
    END IF;
    PERFORM horsies_owe_notice('horsies_run_status', NEW.id::text);
    RETURN NULL;
END;
$$;

-- horsies_workflow_node_apply: newest text core/migrations/1035_run_tables.sql:6280
CREATE OR REPLACE FUNCTION horsies_run_node_apply(p_task_id uuid, p_wake boolean)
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
    PERFORM horsies_run_require(p_wake IS NOT NULL, 'wake must not be NULL');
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

    SELECT * INTO v_source FROM horsies_run_phase2_source(v_pending);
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

-- END RENAMES AND FUNCTIONS made by tools/run-tables-migration/generate.py
