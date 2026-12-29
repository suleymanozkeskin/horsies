"""The wait edges that the client sends for a program, and what `check` answers.

The edges are the same in every client for the same program: a durable function lists the targets of its call sites
and its `other_targets`; a graph lists the targets of its nodes and its `other_targets`.
"""

from __future__ import annotations

from typing import Any, cast

import perennial
from perennial.core.compile import compile_check_inputs
from tests.wait_edge_programs import (
    LIMIT_CYCLE,
    LIMIT_CYCLE_THROUGH_UNLIMITED,
    UNLIMITED_DURABLE_PARENT,
    UNLIMITED_GRAPH_PARENT,
)


def _sent_edges(definitions: perennial.Definitions) -> dict[str, dict[str, list[str]]]:
    # SAFETY: `compile_check_inputs` returns a bridge dict whose `definitions` entry is the dict of the app definitions
    app_definitions = cast('dict[str, Any]', compile_check_inputs(definitions)['definitions'])
    # SAFETY: the `workflow_versions` entry of the app definitions is the list of workflow version dicts
    versions = cast('list[dict[str, Any]]', app_definitions['workflow_versions'])
    return {
        str(version['workflow_name']): {
            'step': [str(target['name']) for target in version['step_definitions']],
            'observed': [str(target['name']) for target in version.get('observed_definitions', [])],
        }
        for version in versions
    }


def _problem_codes(definitions: perennial.Definitions) -> list[str]:
    result = perennial.check(definitions)
    if isinstance(result, perennial.Ok):
        return []
    assert isinstance(result.error, perennial.InvalidConfig), result.error
    return [problem.code.value for problem in result.error.problems]


def test_a_durable_parent_with_no_limit_that_runs_a_limited_durable_child_lists_the_child_and_no_observed_edge() -> None:
    assert _sent_edges(UNLIMITED_DURABLE_PARENT) == {
        'we_parent': {'step': ['we_limited_child'], 'observed': []},
        'we_limited_child': {'step': ['we_task'], 'observed': []},
    }


def test_a_durable_parent_with_no_limit_that_runs_a_limited_durable_child_passes_the_check() -> None:
    assert _problem_codes(UNLIMITED_DURABLE_PARENT) == []


def test_a_graph_parent_with_no_limit_that_starts_a_limited_durable_child_lists_the_child_and_no_observed_edge() -> None:
    assert _sent_edges(UNLIMITED_GRAPH_PARENT) == {
        'we_graph_parent': {'step': ['we_limited_child'], 'observed': []},
        'we_limited_child': {'step': ['we_task'], 'observed': []},
    }


def test_a_graph_parent_with_no_limit_that_starts_a_limited_durable_child_passes_the_check() -> None:
    assert _problem_codes(UNLIMITED_GRAPH_PARENT) == []


def test_two_limited_durable_functions_that_run_each_other_list_the_other() -> None:
    assert _sent_edges(LIMIT_CYCLE) == {
        'we_cycle_a': {'step': ['we_cycle_b'], 'observed': []},
        'we_cycle_b': {'step': ['we_cycle_a'], 'observed': []},
    }


def test_two_limited_durable_functions_that_run_each_other_fail_the_check_with_run_limit_wait_cycle_for_each_limit() -> None:
    assert _problem_codes(LIMIT_CYCLE) == ['RUN_LIMIT_WAIT_CYCLE', 'RUN_LIMIT_WAIT_CYCLE']


def test_a_limited_durable_function_that_runs_an_unlimited_one_that_runs_it_back_lists_each_for_the_other() -> None:
    assert _sent_edges(LIMIT_CYCLE_THROUGH_UNLIMITED) == {
        'we_through_a': {'step': ['we_through_unlimited'], 'observed': []},
        'we_through_unlimited': {'step': ['we_through_a'], 'observed': []},
    }


def test_a_limited_durable_function_that_runs_an_unlimited_one_that_runs_it_back_fails_the_check() -> None:
    assert _problem_codes(LIMIT_CYCLE_THROUGH_UNLIMITED) == ['RUN_LIMIT_WAIT_CYCLE']
