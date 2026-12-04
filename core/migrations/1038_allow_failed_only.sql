-- horsies schema migration 1038: the failure tolerance ONLY.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1038 is refused by the checksum. The migration changes the contract, so it runs only
-- inside the advance to release line 3.
--
-- Changes:
-- - Readiness (horsies_run_promote_level, same arguments and result): a join ALL node whose dependencies all ended is
--   skipped when a dependency that it does not tolerate ended FAILED or SKIPPED. NONE tolerates no dependency, ALL
--   tolerates every dependency, ONLY tolerates the dependencies whose node_index allow_failed_dependency_indices holds.
--   NONE and ALL give the result of the text before. Joins ANY and QUORUM do not read the tolerance.
-- - The start functions horsies_run_start, horsies_run_child_start, horsies_run_start_tree, horsies_run_start_nodes
--   and horsies_run_tree_check: the slot p_node_allow_failed_deps boolean[] is two slots at its place,
--   p_node_allow_failed_dependencies text[] (NONE, ALL or ONLY per node) and p_node_allow_failed_dependency_indices
--   text[] (per node, the JSON array text of the tolerated node indexes on ONLY, NULL otherwise). Each old form is
--   dropped by its argument types, and the new form is created. horsies_run_tree_check refuses (22023), before any
--   write, a kind array or a list array of another length, a NULL kind, and a list text that is not a JSON array of
--   node indexes in strictly ascending order (horsies_run_is_ascending_index_list, new). The CHECKs of migration 1035
--   refuse (23514) at the node insert: a list on NONE or ALL, no list on ONLY, an empty list, a list item that is not a
--   dependency of the node, and ONLY on a join other than ALL.
-- - horsies_monitoring_run: the result column allow_failed_deps boolean is two columns at its place,
--   allow_failed_dependencies text and allow_failed_dependency_indices integer[]; the NODE row reads them from the
--   node. The function is dropped and created.
--
-- Labels: Online (functions replaced, dropped and created; no table is read or rewritten), NeedsAdvance (a build
-- before this migration calls the old start forms and selects allow_failed_deps from the monitoring read). One
-- migration: the first writer of ONLY (the start forms) and its first reader (readiness) commit in one transaction, so
-- no database holds a start that writes ONLY beside a readiness that reads ONLY as NONE.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control.

-- Readiness: the tolerance of each join ALL node, per dependency.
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
               d.join_type = 'all' AND CASE d.allow_failed_dependencies
                   WHEN 'NONE' THEN c.failed_or_skipped > 0
                   WHEN 'ALL' THEN FALSE
                   WHEN 'ONLY' THEN c.strict_failed_or_skipped > 0
               END AS skip_after_ready,
               d.context_from IS NOT NULL
                   AND c.ctx_terminal < cardinality(d.context_from) AS ctx_waiting
        FROM horsies_graph_nodes d
        CROSS JOIN LATERAL (
            SELECT cardinality(d.dependencies) AS total,
                   count(*) FILTER (WHERE s.status IN ('COMPLETED', 'FAILED', 'SKIPPED')) AS terminal,
                   count(*) FILTER (WHERE s.status = 'COMPLETED') AS completed,
                   count(*) FILTER (WHERE s.status IN ('FAILED', 'SKIPPED')) AS failed_or_skipped,
                   count(*) FILTER (
                       WHERE s.status IN ('FAILED', 'SKIPPED')
                         AND s.node_index <> ALL (coalesce(d.allow_failed_dependency_indices, ARRAY[]::integer[]))
                   ) AS strict_failed_or_skipped,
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

-- The start functions: the boolean slot p_node_allow_failed_deps is two slots, the kind and the list text.
DROP FUNCTION horsies_run_start(
    uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[], timestamp with time zone,
    uuid[], integer[], text[], text[], text[], text[], integer[], text[], text[], text[], boolean[], text[], integer[],
    text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[],
    uuid[], integer[], text[], text, text, bytea, smallint, bytea, integer
);
DROP FUNCTION horsies_run_child_start(
    uuid, integer, text, text, timestamp with time zone,
    uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[],
    uuid[], integer[], text[], text[], text[], text[], integer[], text[], text[], text[], boolean[], text[], integer[],
    text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[],
    uuid[], integer[], text[]
);
DROP FUNCTION horsies_run_start_tree(
    uuid, integer, uuid,
    uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[], timestamp with time zone,
    uuid, text, bytea,
    uuid[], integer[], text[], text[], text[], text[], integer[], text[], text[], text[], boolean[], text[], integer[],
    text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[],
    uuid[], integer[], text[]
);
DROP FUNCTION horsies_run_start_nodes(
    uuid[],
    uuid[], integer[], text[], text[], text[], text[], integer[], text[], text[], text[], boolean[], text[], integer[],
    text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[]
);
DROP FUNCTION horsies_run_tree_check(
    uuid, integer, integer,
    uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[],
    uuid[], integer[], text[], text[], text[], text[], integer[], text[], text[], text[], boolean[], text[], integer[],
    text[], integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[],
    uuid[], integer[], text[]
);
DROP FUNCTION horsies_monitoring_run(uuid);

-- Whether p_list_text is a JSON array of node indexes (integers from 0 to 999999999) in strictly ascending order. An
-- empty array is: the CHECK horsies_graph_nodes_failed_dependency_indices_by_tolerance refuses it at the node
-- insert. Reads no table; the walk reads each item once and stops at the first item that fails.
CREATE FUNCTION horsies_run_is_ascending_index_list(p_list_text text) RETURNS boolean
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_list json := horsies_run_json_or_null(p_list_text);
    v_item json;
    v_index integer;
    v_previous integer;
BEGIN
    IF v_list IS NULL OR json_typeof(v_list) <> 'array' THEN
        RETURN FALSE;
    END IF;
    FOR v_item IN
        SELECT e.item FROM json_array_elements(v_list) WITH ORDINALITY AS e(item, position) ORDER BY e.position
    LOOP
        IF json_typeof(v_item) <> 'number' OR v_item::text !~ '^(0|[1-9][0-9]{0,8})$' THEN
            RETURN FALSE;
        END IF;
        v_index := v_item::text::integer;
        IF v_previous IS NOT NULL AND v_index <= v_previous THEN
            RETURN FALSE;
        END IF;
        v_previous := v_index;
    END LOOP;
    RETURN TRUE;
END;
$$;

CREATE FUNCTION horsies_run_tree_check(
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
    p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[],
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
              cardinality(p_node_workflow_ctx_from), cardinality(p_node_allow_failed_dependencies),
              cardinality(p_node_allow_failed_dependency_indices),
              cardinality(p_node_join_types), cardinality(p_node_min_successes), cardinality(p_node_task_options),
              cardinality(p_node_max_retries), cardinality(p_node_executions), cardinality(p_node_good_untils),
              cardinality(p_node_retention_class_keys), cardinality(p_node_is_subworkflow),
              cardinality(p_node_sub_workflow_names), cardinality(p_node_sub_definition_keys),
              cardinality(p_node_sub_workflow_params)],
        array_position(p_node_workflow_ids, NULL) IS NOT NULL OR array_position(p_node_task_indexes, NULL) IS NOT NULL
        OR array_position(p_node_task_names, NULL) IS NOT NULL OR array_position(p_node_inputs, NULL) IS NOT NULL
        OR array_position(p_node_queue_names, NULL) IS NOT NULL OR array_position(p_node_priorities, NULL) IS NOT NULL
        OR array_position(p_node_dependencies, NULL) IS NOT NULL
        OR array_position(p_node_allow_failed_dependencies, NULL) IS NOT NULL
        OR array_position(p_node_join_types, NULL) IS NOT NULL
        OR array_position(p_node_is_subworkflow, NULL) IS NOT NULL,
        coalesce(p_failed_workflow_ids, ARRAY[]::uuid[]), coalesce(p_failed_task_indexes, ARRAY[]::integer[]),
        coalesce(p_failed_results, ARRAY[]::text[])
    );
    PERFORM horsies_run_require(
        NOT EXISTS (
            SELECT 1
            FROM unnest(p_node_allow_failed_dependency_indices) AS l(list_text)
            WHERE l.list_text IS NOT NULL AND NOT horsies_run_is_ascending_index_list(l.list_text)
        ),
        'p_node_allow_failed_dependency_indices: a list is not a JSON array of node indexes in strictly '
        'ascending order'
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

CREATE FUNCTION horsies_run_start_nodes(
    p_level uuid[],
    p_node_workflow_ids uuid[], p_node_task_indexes integer[], p_node_ids text[], p_node_task_names text[],
    p_node_inputs text[], p_node_queue_names text[], p_node_priorities integer[], p_node_dependencies text[],
    p_node_args_from text[], p_node_workflow_ctx_from text[], p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[], p_node_join_types text[], p_node_min_successes integer[],
    p_node_task_options text[],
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
        ) AS dependencies,
        CASE WHEN u.tolerated_json IS NULL THEN NULL ELSE ARRAY(
            SELECT t.value::integer
            FROM jsonb_array_elements_text(u.tolerated_json::jsonb) WITH ORDINALITY AS t(value, position)
            ORDER BY t.position
        ) END AS tolerated_indices
        FROM unnest(
                p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs,
                p_node_queue_names, p_node_priorities, p_node_dependencies, p_node_args_from,
                p_node_workflow_ctx_from, p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices,
                p_node_join_types, p_node_min_successes, p_node_task_options, p_node_max_retries,
                p_node_executions, p_node_good_untils,
                p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params
             ) AS u(run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies_json,
                    args_from, ctx_from, allow_failed_dependencies, tolerated_json, join_type, min_success,
                    task_options, max_retries,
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
        context_from, allow_failed_dependencies, allow_failed_dependency_indices, join_type, min_success,
        task_options, max_retries, execution,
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
           n.allow_failed_dependencies, n.tolerated_indices,
           n.join_type, n.min_success, n.task_options, n.max_retries, n.execution,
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

CREATE FUNCTION horsies_run_start_tree(
    p_workflow_id uuid, p_level integer, p_top_workflow_id uuid,
    p_workflow_ids uuid[], p_names text[], p_definition_keys text[], p_on_errors text[],
    p_output_task_indexes integer[], p_success_policies text[], p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[], p_depths integer[], p_sent_at timestamp with time zone,
    p_root_workflow_id uuid, p_trace_carrier text, p_trace_id bytea,
    p_node_workflow_ids uuid[], p_node_task_indexes integer[], p_node_ids text[], p_node_task_names text[],
    p_node_inputs text[], p_node_queue_names text[], p_node_priorities integer[], p_node_dependencies text[],
    p_node_args_from text[], p_node_workflow_ctx_from text[], p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[], p_node_join_types text[], p_node_min_successes integer[],
    p_node_task_options text[],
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
        p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices, p_node_join_types,
        p_node_min_successes, p_node_task_options,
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
                    p_node_workflow_ctx_from, p_node_allow_failed_dependencies,
                    p_node_allow_failed_dependency_indices, p_node_join_types, p_node_min_successes,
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

CREATE FUNCTION horsies_run_child_start(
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
    p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[],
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
                p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_dependencies,
                p_node_allow_failed_dependency_indices, p_node_join_types, p_node_min_successes,
                p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
                p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names,
                p_node_sub_definition_keys, p_node_sub_workflow_params, p_failed_workflow_ids, p_failed_task_indexes,
                p_failed_results
            );
        WHEN 'FAILURE' THEN
            PERFORM horsies_run_require(
                p_sent_at IS NULL AND num_nonnulls(
                    p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
                    p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids, p_node_task_indexes,
                    p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
                    p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from,
                    p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices, p_node_join_types,
                    p_node_min_successes, p_node_task_options, p_node_max_retries, p_node_executions,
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
                p_node_workflow_ctx_from, p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices,
                p_node_join_types, p_node_min_successes,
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

CREATE FUNCTION horsies_run_start(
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
    p_node_allow_failed_dependencies text[],
    p_node_allow_failed_dependency_indices text[],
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
        p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_dependencies,
        p_node_allow_failed_dependency_indices, p_node_join_types, p_node_min_successes, p_node_task_options,
        p_node_max_retries, p_node_executions, p_node_good_untils,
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
        p_node_allow_failed_dependencies, p_node_allow_failed_dependency_indices, p_node_join_types,
        p_node_min_successes, p_node_task_options, p_node_max_retries,
        p_node_executions, p_node_good_untils, p_node_retention_class_keys, p_node_is_subworkflow,
        p_node_sub_workflow_names, p_node_sub_definition_keys, p_node_sub_workflow_params,
        p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );
    RETURN NEXT horsies_run_outcome_row('STARTED', v_top, FALSE, NULL);
END;
$$;

-- The monitoring run read: the kind and the list of each node in place of the boolean.
CREATE FUNCTION horsies_monitoring_run(p_workflow_id uuid)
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
    allow_failed_dependencies text,
    allow_failed_dependency_indices integer[],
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
               NULL::character varying, NULL::character varying, NULL::integer[], NULL::text, NULL::integer[],
               NULL::boolean,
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
           NULL::text, NULL::integer[], NULL::boolean, NULL::uuid, NULL::bigint, NULL::bigint, w.trace_id,
           v_as_of, v_captured_since, v_timing_rows, NULL::timestamptz, NULL::uuid, NULL::timestamptz,
           NULL::timestamptz, NULL::bigint, NULL::text, NULL::timestamptz, NULL::text, NULL::text, NULL::uuid,
           NULL::timestamptz, NULL::timestamptz, NULL::smallint, NULL::bytea, NULL::bytea
    FROM horsies_runs AS w
    WHERE w.id = p_workflow_id;

    RETURN QUERY
    SELECT 'NODE'::text, (row_number() OVER (ORDER BY n.node_index))::integer, NULL::uuid,
           NULL::character varying, NULL::character varying, n.status::text, NULL::timestamptz, n.started_at,
           n.completed_at, n.node_index, n.node_id, n.task_name, n.dependencies,
           n.allow_failed_dependencies, n.allow_failed_dependency_indices,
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
           NULL::text, NULL::integer[], NULL::boolean, NULL::uuid, NULL::bigint, NULL::bigint, NULL::bytea,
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
           NULL::integer[], NULL::text, NULL::integer[], NULL::boolean, NULL::uuid, NULL::bigint, NULL::bigint,
           NULL::bytea,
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
