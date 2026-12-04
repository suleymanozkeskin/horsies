-- The failure tolerance ONLY (core/migrations/1038_allow_failed_only.sql): readiness per dependency, the start of the
-- kind and the list, and the refusals of the start. The helpers of baseline_workflow_fixtures.sql are installed
-- first; the file runs in one transaction that is rolled back.
--
-- Rows 1 to 10: a join ALL node N with the dependencies a and b and the tolerance ONLY({a}), unless the row says
-- otherwise. N takes the result of a as its input member x.

-- Runs p_sql and requires that it fails with p_sqlstate, and that the failure names p_detail as its message or as its
-- constraint.
CREATE FUNCTION afo_refused(p_sql text, p_sqlstate text, p_detail text, p_case text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    v_message text;
    v_constraint text;
BEGIN
    BEGIN
        EXECUTE p_sql;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_message = MESSAGE_TEXT, v_constraint = CONSTRAINT_NAME;
        IF SQLSTATE <> p_sqlstate
           OR (p_detail IS DISTINCT FROM v_message AND p_detail IS DISTINCT FROM v_constraint) THEN
            RAISE EXCEPTION 'allow failed only case failed: % (SQLSTATE % instead of %: %, constraint %)',
                p_case, SQLSTATE, p_sqlstate, v_message, v_constraint;
        END IF;
        RETURN;
    END;
    RAISE EXCEPTION 'allow failed only case failed: % (no error)', p_case;
END;
$$;

-- Starts the one-workflow tree p_id of p_nodes (wft_tree) with the tolerance arrays p_kinds and p_lists in place of
-- the arrays of the description.
CREATE FUNCTION afo_start_with(p_id uuid, p_nodes jsonb, p_kinds text[], p_lists text[])
RETURNS SETOF horsies_run_advance_row LANGUAGE sql AS $$
    SELECT s.* FROM wft_tree(
        jsonb_build_array(jsonb_build_object('id', p_id, 'on_error', 'fail')), p_nodes, '[]'
    ) AS a
    CROSS JOIN LATERAL horsies_run_start(
        a.workflow_ids, a.names, a.definition_keys, a.on_errors, a.output_task_indexes, a.success_policies,
        a.parent_workflow_ids, a.parent_task_indexes, a.depths, '2030-01-01 00:00:00+00',
        a.node_workflow_ids, a.node_task_indexes, a.node_ids, a.node_task_names, a.node_inputs, a.node_queue_names,
        a.node_priorities, a.node_dependencies, a.node_args_from, a.node_workflow_ctx_from, p_kinds, p_lists,
        a.node_join_types, a.node_min_successes, a.node_task_options, a.node_max_retries, a.node_executions,
        a.node_good_untils, a.node_retention_class_keys, a.node_is_subworkflow, a.node_sub_workflow_names,
        a.node_sub_definition_keys, a.node_sub_workflow_params, a.node_actions, a.failed_workflow_ids,
        a.failed_task_indexes, a.failed_results, 'NO_CARRIER', NULL, NULL, 1::smallint,
        sha256(convert_to(p_id::text, 'UTF8')), build_release_line()
    ) AS s
$$;

-- The stored input of the task of node p_index of p_workflow.
CREATE FUNCTION afo_input(p_workflow uuid, p_index integer) RETURNS jsonb LANGUAGE sql AS $$
    SELECT input::jsonb FROM horsies_tasks WHERE id = wft_task_of(p_workflow, p_index)
$$;

-- The built-in code of the error that input member p_member of node p_index holds.
CREATE FUNCTION afo_member_code(p_workflow uuid, p_index integer, p_member text) RETURNS text LANGUAGE sql AS $$
    SELECT afo_input(p_workflow, p_index) -> p_member -> 'inner' -> 'err' -> 'error_code' ->> '__builtin_task_code__'
$$;

-- Row 1: a COMPLETED, b COMPLETED: N is ENQUEUED with the value of a.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f101';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_ok('1'));
    PERFORM wft_finish(v_wf, 1, wft_ok('2'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'ENQUEUED'
                      AND afo_input(v_wf, 2) -> 'x' -> 'inner' = (wft_ok('1'))::jsonb,
                      'row 1: both dependencies COMPLETED, N ENQUEUED with the value of a');
END $$;

-- Row 2: a FAILED, b COMPLETED: N is ENQUEUED with the error of a.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f102';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_finish(v_wf, 1, wft_ok('2'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'ENQUEUED'
                      AND afo_input(v_wf, 2) -> 'x' -> 'inner' = (wft_err('USER'))::jsonb,
                      'row 2: the tolerated dependency FAILED, N ENQUEUED with its error');
END $$;

-- Row 3: a SKIPPED (its own dependency failed), b COMPLETED: N is ENQUEUED with UPSTREAM_SKIPPED for a.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f103';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1,"deps":[0]},{"idx":2},
        {"idx":3,"deps":[1,2],"args_from":{"x":1},"allow":"ONLY","tolerated":[1]}
    ]');
    PERFORM wft_finish(v_wf, 2, wft_ok('2'));
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 1)).status = 'SKIPPED', 'row 3: a NONE node after a FAILED node is SKIPPED');
    PERFORM wft_check((wft_node(v_wf, 3)).status = 'ENQUEUED'
                      AND afo_member_code(v_wf, 3, 'x') = 'UPSTREAM_SKIPPED',
                      'row 3: the tolerated dependency SKIPPED, N ENQUEUED with UPSTREAM_SKIPPED');
END $$;

-- Row 4: a COMPLETED, b FAILED: N is SKIPPED.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f104';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_ok('1'));
    PERFORM wft_finish(v_wf, 1, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'SKIPPED' AND wft_task_of(v_wf, 2) IS NULL,
                      'row 4: a strict dependency FAILED, N SKIPPED with no task');
END $$;

-- Row 5: a COMPLETED, b SKIPPED: N is SKIPPED.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f105';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},{"idx":2,"deps":[0]},
        {"idx":3,"deps":[1,2],"args_from":{"x":1},"allow":"ONLY","tolerated":[1]}
    ]');
    PERFORM wft_finish(v_wf, 1, wft_ok('1'));
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'SKIPPED', 'row 5: the strict dependency is SKIPPED');
    PERFORM wft_check((wft_node(v_wf, 3)).status = 'SKIPPED' AND wft_task_of(v_wf, 3) IS NULL,
                      'row 5: a strict dependency SKIPPED, N SKIPPED with no task');
END $$;

-- Row 6: a FAILED, b FAILED: N is SKIPPED.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f106';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_finish(v_wf, 1, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'SKIPPED',
                      'row 6: both dependencies FAILED, the strict one skips N');
END $$;

-- Row 7: a FAILED, b not ended: N waits; then b COMPLETED: N is ENQUEUED (row 2).
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f107';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'PENDING', 'row 7: the strict dependency not ended, N PENDING');
    PERFORM wft_finish(v_wf, 1, wft_ok('2'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'ENQUEUED',
                      'row 7: the strict dependency COMPLETED, N ENQUEUED');
END $$;

-- Row 8: a not ended, b FAILED: N waits; then a COMPLETED: N is SKIPPED.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f108';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 1, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'PENDING', 'row 8: the tolerated dependency not ended, N PENDING');
    PERFORM wft_finish(v_wf, 0, wft_ok('1'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'SKIPPED',
                      'row 8: the strict dependency FAILED, N SKIPPED once a ends');
END $$;

-- Row 9: ONLY({a, b}), both FAILED: N is ENQUEUED with both errors, as under ALL.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f109';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0,"y":1},"allow":"ONLY","tolerated":[0,1]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_finish(v_wf, 1, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'ENQUEUED'
                      AND afo_input(v_wf, 2) -> 'x' -> 'inner' = (wft_err('USER'))::jsonb
                      AND afo_input(v_wf, 2) -> 'y' -> 'inner' = (wft_err('USER'))::jsonb,
                      'row 9: every dependency tolerated and FAILED, N ENQUEUED with both errors');
END $$;

-- Row 10: row 2 with the context member b (under join ALL a context member is a dependency): N waits while b is not
-- ended, then is ENQUEUED with its context in the input.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f110';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"ctx":["n1"],"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'PENDING', 'row 10: the context member not ended, N PENDING');
    PERFORM wft_finish(v_wf, 1, wft_ok('2'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'ENQUEUED'
                      AND afo_input(v_wf, 2) -> '__h_graph_context__' -> 'results_by_id' -> 'n1'
                          = (wft_ok('2'))::jsonb,
                      'row 10: the context member COMPLETED, N ENQUEUED with its context');
END $$;

-- Case 11: the SKIPPED cascade per edge. After the SKIPPED node s: a NONE node is SKIPPED, an ONLY node that lists s
-- runs with UPSTREAM_SKIPPED, an ONLY node that lists another dependency is SKIPPED, and an ALL node after the
-- skipped NONE node runs.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f111';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1,"deps":[0]},{"idx":2},
        {"idx":3,"deps":[1]},
        {"idx":4,"deps":[1],"args_from":{"x":1},"allow":"ONLY","tolerated":[1]},
        {"idx":5,"deps":[1,2],"allow":"ONLY","tolerated":[2]},
        {"idx":6,"deps":[3],"allow":"ALL"}
    ]');
    PERFORM wft_finish(v_wf, 2, wft_ok('2'));
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_check((wft_node(v_wf, 1)).status = 'SKIPPED', 'cascade: s SKIPPED');
    PERFORM wft_check((wft_node(v_wf, 3)).status = 'SKIPPED', 'cascade: the NONE node after s SKIPPED');
    PERFORM wft_check((wft_node(v_wf, 4)).status = 'ENQUEUED' AND afo_member_code(v_wf, 4, 'x') = 'UPSTREAM_SKIPPED',
                      'cascade: the ONLY node that lists s ENQUEUED with UPSTREAM_SKIPPED');
    PERFORM wft_check((wft_node(v_wf, 5)).status = 'SKIPPED',
                      'cascade: the ONLY node that lists another dependency SKIPPED');
    PERFORM wft_check((wft_node(v_wf, 6)).status = 'ENQUEUED',
                      'cascade: the ALL node after the skipped NONE node ENQUEUED in the same advance');
END $$;

-- Case 12: a sub-workflow node with ONLY, row 2: the node is ENQUEUED and its child starts.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f112';
    v_child uuid := '00000000-0000-7000-8000-00000000f113';
    v_disposition text;
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"sub":true,"allow":"ONLY","tolerated":[0]}
    ]');
    PERFORM wft_finish(v_wf, 0, wft_err('USER'));
    PERFORM wft_finish(v_wf, 1, wft_ok('2'));
    PERFORM wft_check((wft_node(v_wf, 2)).status = 'ENQUEUED' AND (wft_node(v_wf, 2)).node_kind = 'CHILD_GRAPH',
                      'sub-workflow node: ONLY, row 2, the node ENQUEUED');
    SELECT s.disposition INTO v_disposition
    FROM wft_child_start(v_wf, 2,
        jsonb_build_array(jsonb_build_object('id', v_child, 'on_error', 'fail', 'parent', v_wf, 'parent_index', 2,
                                             'depth', 1)),
        jsonb_build_array(jsonb_build_object('wf', v_child, 'idx', 0))) AS s
    WHERE s.row_kind = 'OUTCOME';
    PERFORM wft_check(v_disposition = 'STARTED' AND (wft_node(v_wf, 2)).status = 'RUNNING'
                      AND (wft_node(v_wf, 2)).child_run_id = v_child,
                      'sub-workflow node: ONLY, row 2, the child starts');
END $$;

-- Case 13: the start writes ONLY with its list, and NONE and ALL with no list.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f114';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"allow":"ALL"},
        {"idx":3,"deps":[0,1],"allow":"ONLY","tolerated":[1]}
    ]');
    PERFORM wft_check((wft_node(v_wf, 0)).allow_failed_dependencies = 'NONE'
                      AND (wft_node(v_wf, 0)).allow_failed_dependency_indices IS NULL,
                      'start: NONE with no list');
    PERFORM wft_check((wft_node(v_wf, 2)).allow_failed_dependencies = 'ALL'
                      AND (wft_node(v_wf, 2)).allow_failed_dependency_indices IS NULL,
                      'start: ALL with no list');
    PERFORM wft_check((wft_node(v_wf, 3)).allow_failed_dependencies = 'ONLY'
                      AND (wft_node(v_wf, 3)).allow_failed_dependency_indices = '{1}'::integer[],
                      'start: ONLY with its list');
END $$;

-- Case 14: the run end of row 2 under on_error fail equals the run end of the same graph under ALL.
DO $$
DECLARE
    v_only uuid := '00000000-0000-7000-8000-00000000f115';
    v_all uuid := '00000000-0000-7000-8000-00000000f116';
    v_only_run horsies_runs;
    v_all_run horsies_runs;
BEGIN
    PERFORM * FROM wft_start1(v_only, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ONLY","tolerated":[0]}
    ]', 2);
    PERFORM * FROM wft_start1(v_all, 'fail', '[
        {"idx":0},{"idx":1},
        {"idx":2,"deps":[0,1],"args_from":{"x":0},"allow":"ALL"}
    ]', 2);
    PERFORM wft_finish(v_only, 0, wft_err('USER'));
    PERFORM wft_finish(v_all, 0, wft_err('USER'));
    PERFORM wft_finish(v_only, 1, wft_ok('2'));
    PERFORM wft_finish(v_all, 1, wft_ok('2'));
    PERFORM wft_finish(v_only, 2, wft_ok('3'));
    PERFORM wft_finish(v_all, 2, wft_ok('3'));
    v_only_run := wft_workflow(v_only);
    v_all_run := wft_workflow(v_all);
    PERFORM wft_check(v_only_run.status IN ('COMPLETED', 'FAILED')
                      AND v_only_run.status = v_all_run.status
                      AND v_only_run.result IS NOT DISTINCT FROM v_all_run.result
                      AND v_only_run.error IS NOT DISTINCT FROM v_all_run.error,
                      'run end: ONLY with a tolerated failure ends as ALL: ' || v_only_run.status || ' / '
                          || v_all_run.status);
END $$;

-- The defensive refusals: ONLY on join any (the table CHECK, with no run row left), the tolerance arrays of another
-- length, a NULL kind, and a list text that is not a JSON array of node indexes in strictly ascending order.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000f117';
BEGIN
    PERFORM afo_refused(format($q$
        SELECT * FROM wft_start1(%L, 'fail', '[
            {"idx":0},{"idx":1},
            {"idx":2,"deps":[0,1],"join":"any","allow":"ONLY","tolerated":[0]}
        ]')
    $q$, v_wf), '23514', 'horsies_graph_nodes_allow_failed_only_on_join_all', 'start refuses ONLY on join any');
    PERFORM wft_check(NOT EXISTS (SELECT 1 FROM horsies_runs WHERE id = v_wf)
                      AND NOT EXISTS (SELECT 1 FROM horsies_graph_nodes WHERE run_id = v_wf),
                      'start refuses ONLY on join any: no run row and no node row');
    PERFORM afo_refused(format($q$
        SELECT * FROM afo_start_with(%L, '[{"idx":0},{"idx":1}]', ARRAY['NONE', 'NONE'], ARRAY[NULL::text])
    $q$, v_wf), '22023', 'the node arrays differ in length, or a required node value is NULL',
        'start refuses a list array of another length');
    PERFORM afo_refused(format($q$
        SELECT * FROM afo_start_with(%L, '[{"idx":0},{"idx":1}]', ARRAY['NONE'], ARRAY[NULL::text, NULL::text])
    $q$, v_wf), '22023', 'the node arrays differ in length, or a required node value is NULL',
        'start refuses a kind array of another length');
    PERFORM afo_refused(format($q$
        SELECT * FROM afo_start_with(%L, '[{"idx":0},{"idx":1}]', ARRAY['NONE', NULL], ARRAY[NULL::text, NULL::text])
    $q$, v_wf), '22023', 'the node arrays differ in length, or a required node value is NULL',
        'start refuses a NULL kind');
    PERFORM afo_refused(format($q$
        SELECT * FROM afo_start_with(%L, '[{"idx":0},{"idx":1},{"idx":2,"deps":[0,1]}]',
                                     ARRAY['NONE', 'NONE', 'ONLY'], ARRAY[NULL, NULL, %L])
    $q$, v_wf, list_text), '22023',
        'p_node_allow_failed_dependency_indices: a list is not a JSON array of node indexes in strictly ascending '
        || 'order',
        'start refuses the list text ' || list_text)
    FROM unnest(ARRAY['[1,0]', '[0,0]', 'not json', '{"0":1}', '[-1]', '["0"]', '[0.5]', '[1e0]', '[null]'])
         AS l(list_text);
    PERFORM wft_check(NOT EXISTS (SELECT 1 FROM horsies_runs WHERE id = v_wf),
                      'the refused starts leave no run row');
END $$;
