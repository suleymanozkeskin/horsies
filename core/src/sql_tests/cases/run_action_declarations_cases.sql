-- The action declarations of the start functions (core/migrations/1039_run_action_records.sql): the start and the
-- TREE child start write one horsies_graph_node_actions row per declaring node and none for the others, and the tree
-- check refuses a declaration on a sub-workflow node and a declaration that is not a JSON object. The helpers of
-- baseline_workflow_fixtures.sql are installed first; the file runs in one transaction that is rolled back.

-- A declaration as the slot of p_node_actions holds it: the nine stored facts of the action p_task_name.
CREATE FUNCTION rad_action(p_task_name text) RETURNS jsonb LANGUAGE sql AS $$
    SELECT jsonb_build_object(
        'task_name', p_task_name, 'output_parameter', 'charge', 'bound_arguments', '{"reason":"run did not complete"}',
        'queue_name', 'refunds', 'priority', 10, 'execution', 'SHARED_ASYNC', 'max_retries', 3,
        'task_options', '{"max_retries":3}', 'retention_class_key', 'standard_7d'
    )
$$;

-- The stored declaration of node p_index of p_workflow as the JSON object of its nine facts; NULL for no row.
CREATE FUNCTION rad_stored(p_workflow uuid, p_index integer) RETURNS jsonb LANGUAGE sql AS $$
    SELECT jsonb_build_object(
        'task_name', a.task_name, 'output_parameter', a.output_parameter, 'bound_arguments', a.bound_arguments,
        'queue_name', a.queue_name, 'priority', a.priority, 'execution', a.execution, 'max_retries', a.max_retries,
        'task_options', a.task_options, 'retention_class_key', a.retention_class_key
    )
    FROM horsies_graph_node_actions a
    JOIN horsies_graph_nodes n ON n.id = a.node_row_id
    WHERE n.run_id = p_workflow AND n.node_index = p_index
$$;

-- The count of the stored declarations of the nodes of p_workflow.
CREATE FUNCTION rad_count(p_workflow uuid) RETURNS bigint LANGUAGE sql AS $$
    SELECT count(*)
    FROM horsies_graph_node_actions a
    JOIN horsies_graph_nodes n ON n.id = a.node_row_id
    WHERE n.run_id = p_workflow
$$;

-- A top-level start writes the declaration of node 0 with its nine facts, and none for nodes 1 and 2.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000a101';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', jsonb_build_array(
        jsonb_build_object('idx', 0, 'action', rad_action('refund_charge')),
        jsonb_build_object('idx', 1, 'deps', jsonb_build_array(0)),
        jsonb_build_object('idx', 2)
    ));
    PERFORM wft_check(rad_stored(v_wf, 0) = rad_action('refund_charge'),
                      'start: the declaring node stores its nine facts');
    PERFORM wft_check(rad_count(v_wf) = 1, 'start: the nodes that declare no action store no row');
END $$;

-- A declaration with no task options stores NULL options.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000a102';
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', jsonb_build_array(
        jsonb_build_object('idx', 0, 'action', rad_action('refund_charge') || '{"task_options":null}')
    ));
    PERFORM wft_check(
        (SELECT a.task_options IS NULL FROM horsies_graph_node_actions a
         JOIN horsies_graph_nodes n ON n.id = a.node_row_id WHERE n.run_id = v_wf),
        'start: a declaration with no task options stores NULL options');
END $$;

-- A TREE child start writes the declarations of the nodes of the child.
DO $$
DECLARE
    v_wf uuid := '00000000-0000-7000-8000-00000000a111';
    v_child uuid := '00000000-0000-7000-8000-00000000a112';
    v_owed bigint;
    v_row horsies_run_advance_row;
BEGIN
    PERFORM * FROM wft_start1(v_wf, 'fail', '[{"idx":0},{"idx":1,"deps":[0],"sub":true}]');
    PERFORM wft_phase1(wft_task_of(v_wf, 0), wft_ok('5'));
    SELECT count(*) FILTER (WHERE row_kind = 'CHILD_START' AND task_index = 1) INTO v_owed
    FROM horsies_run_node_finish(wft_task_of(v_wf, 0), FALSE, 'READ');
    PERFORM wft_check(v_owed = 1, 'child start setup: the step owes the child start of node 1');
    SELECT * INTO v_row FROM wft_child_start(v_wf, 1,
        jsonb_build_array(jsonb_build_object('id', v_child, 'name', 'child', 'on_error', 'fail', 'parent', v_wf,
                                             'parent_index', 1, 'depth', 1)),
        jsonb_build_array(
            jsonb_build_object('wf', v_child, 'idx', 0),
            jsonb_build_object('wf', v_child, 'idx', 1, 'deps', jsonb_build_array(0),
                               'action', rad_action('refund_child')))
    ) WHERE row_kind = 'OUTCOME';
    PERFORM wft_check(v_row.disposition = 'STARTED', 'child start: STARTED');
    PERFORM wft_check(rad_stored(v_child, 1) = rad_action('refund_child') AND rad_count(v_child) = 1,
                      'child start: the declaring child node stores its nine facts, the other node none');
    PERFORM wft_check(rad_count(v_wf) = 0, 'child start: the parent nodes store no declaration');
END $$;

-- The tree check refuses a declaration on a sub-workflow node and a declaration that is not a JSON object, before any
-- write.
DO $$
BEGIN
    PERFORM wft_refused($q$
        SELECT * FROM wft_start1('00000000-0000-7000-8000-00000000a121', 'fail',
                                 jsonb_build_array(jsonb_build_object('idx', 0, 'sub', true,
                                                                      'action', rad_action('refund_sub'))))
    $q$, '22023', 'tree check refuses a declaration on a sub-workflow node');
    PERFORM wft_refused($q$
        SELECT * FROM wft_start1('00000000-0000-7000-8000-00000000a122', 'fail',
                                 '[{"idx":0,"action":["refund_charge"]}]')
    $q$, '22023', 'tree check refuses a declaration that is not a JSON object');
    PERFORM wft_check(wft_workflow('00000000-0000-7000-8000-00000000a121') IS NULL
                      AND wft_workflow('00000000-0000-7000-8000-00000000a122') IS NULL,
                      'tree check: a refused start writes no run');
END $$;
