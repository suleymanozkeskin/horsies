"""The body scan of the host checks: names by identity (D1), comprehension and tuple-`except` forms (D2), a walk with
no recursion on the depth of the tree (D4), and typed builder mistakes (D5)."""

from __future__ import annotations

import importlib.util
import sys
import textwrap
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from types import ModuleType

import pytest

import horsies
from horsies import AllOf, Execution, GraphBuilder, GraphEnd, outcomes_of
from horsies._reasons import HorsiesDefect
from horsies.core.client_checks.graph_check import check_graph_workflow
from horsies.core.client_checks.durable_scan import scan_durable_body

_HEADER = '''
import datetime
import os
import time
import time as t
from datetime import datetime as dt
from time import time as seconds_now
import horsies
from horsies import Ok, Execution

Q = horsies.Queue('scan_q', priority=1)

'''


def _module_with_body(tmp_path: Path, name: str, body: str) -> ModuleType:
    """A real module file, so that `inspect.getsource` can read the body."""
    source = _HEADER + textwrap.dedent(
        f'''
        @horsies.durable_function('{name}', version=1, execution=Execution.SHARED, queue=Q, deadline=None,
                                  retention=horsies.Retention.days(1))
        async def wf(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
        '''
    ) + textwrap.indent(textwrap.dedent(body), '    ') + '    return Ok(x)\n'
    path = tmp_path / f'{name}.py'
    path.write_text(source, encoding='utf-8')
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _codes(tmp_path: Path, name: str, body: str) -> list[str]:
    module = _module_with_body(tmp_path, name, body)
    _scan, problems = scan_durable_body(module.wf)
    return [str(problem['code']) for problem in problems]


@pytest.mark.parametrize(
    ('call', 'code'),
    [
        pytest.param('t.time()', 'DURABLE_BODY_READS_CLOCK', id='module_alias'),
        pytest.param('seconds_now()', 'DURABLE_BODY_READS_CLOCK', id='from_import_with_alias'),
        pytest.param('datetime.datetime.now()', 'DURABLE_BODY_READS_CLOCK', id='module_then_class_method'),
        pytest.param('dt.now()', 'DURABLE_BODY_READS_CLOCK', id='class_alias_method'),
        pytest.param('os.urandom(4)', 'DURABLE_BODY_READS_RANDOMNESS', id='module_function'),
    ],
)
def test_a_call_is_found_by_the_identity_of_its_head_name_however_it_is_written(
    tmp_path: Path, call: str, code: str
) -> None:
    assert code in _codes(tmp_path, 'd1_found', f'_ = {call}\n')


def test_a_name_that_the_body_binds_itself_never_matches(tmp_path: Path) -> None:
    body = '''
        class _Fake:
            def time(self) -> int:
                return 1
        time = _Fake()
        _ = time.time()
        '''
    assert _codes(tmp_path, 'd1_local', body) == []


def test_a_parameter_named_like_a_module_never_matches(tmp_path: Path) -> None:
    module = _module_with_body(tmp_path, 'd1_param', '_ = 1\n')
    assert scan_durable_body(module.wf)[1] == []


@pytest.mark.parametrize(
    ('statement', 'code'),
    [
        pytest.param('_ = [item for item in {1, 2, 3}]\n', 'DURABLE_BODY_UNORDERED_ITERATION', id='list_comprehension_over_a_set'),
        pytest.param('_ = {item: 1 for item in set([1, 2])}\n', 'DURABLE_BODY_UNORDERED_ITERATION', id='dict_comprehension_over_set_call'),
        pytest.param('for item in {1, 2}:\n    _ = item\n', 'DURABLE_BODY_UNORDERED_ITERATION', id='for_statement_over_a_set'),
        pytest.param(
            'try:\n    _ = 1\nexcept (ValueError, BaseException):\n    _ = 2\n',
            'DURABLE_BODY_SWALLOWS_SUSPEND',
            id='tuple_except_with_base_exception',
        ),
        pytest.param('try:\n    _ = 1\nexcept BaseException:\n    _ = 2\n', 'DURABLE_BODY_SWALLOWS_SUSPEND', id='plain_except'),
    ],
)
def test_comprehensions_and_tuple_except_clauses_are_visited(tmp_path: Path, statement: str, code: str) -> None:
    assert _codes(tmp_path, 'd2_form', statement) == [code]


def test_a_tuple_except_without_base_exception_is_no_problem(tmp_path: Path) -> None:
    assert _codes(tmp_path, 'd2_clean', 'try:\n    _ = 1\nexcept (ValueError, KeyError):\n    _ = 2\n') == []


def test_the_walk_does_not_recurse_on_the_depth_of_the_tree(tmp_path: Path) -> None:
    """A left-nested sum of 180 terms is 180 levels deep. The scan must go through it with a recursion limit that a
    recursive visitor (two or more frames per level) cannot stay under."""
    module = _module_with_body(tmp_path, 'd4_deep', '_ = ' + ' + '.join(['1'] * 180) + '\n_ = t.time()\n')
    limit = sys.getrecursionlimit()
    sys.setrecursionlimit(len(__import__('inspect').stack()) + 120)
    try:
        _scan, problems = scan_durable_body(module.wf)
    finally:
        sys.setrecursionlimit(limit)
    assert [str(problem['code']) for problem in problems] == ['DURABLE_BODY_READS_CLOCK']


_Q = horsies.Queue('scan_graph_q', priority=1)


@horsies.task('scan_step', execution=Execution.SHARED, queue=_Q, timeout=timedelta(seconds=5), retry=horsies.Retry.none(), retention=horsies.Retention.days(1))
async def _step(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(x)


def _graph(builder_name: str, builder: Callable[[GraphBuilder, int], GraphEnd[int]]) -> horsies.Graph[int, int]:
    return horsies.graph(
        builder_name,
        version=1,
        execution=Execution.SHARED,
        queue=_Q,
        deadline=timedelta(minutes=5),
        retention=horsies.Retention.days(1),
        check_inputs=(1,),
    )(builder)


def test_a_node_of_another_builder_is_named_by_its_typed_code() -> None:
    foreign_builder = GraphBuilder(__import__('horsies.core.graph', fromlist=['GraphBuildState']).GraphBuildState())
    foreign_node = foreign_builder.task('foreign', _step, 1)

    def build(g: GraphBuilder, x: int) -> GraphEnd[int]:
        own = g.task('own', _step, x)
        _ = outcomes_of([own, foreign_node])
        return g.end(output=own, completes_when=AllOf(own))

    _blueprints, problems = check_graph_workflow(_graph('d5_mistake', build), {})
    assert [str(problem['code']) for problem in problems] == ['NODE_OF_ANOTHER_BUILDER']


def test_a_defect_that_only_names_a_code_in_its_text_is_a_builder_error_not_that_code() -> None:
    def build(g: GraphBuilder, x: int) -> GraphEnd[int]:
        raise HorsiesDefect('GraphBuilder', 'NODE_OF_ANOTHER_BUILDER: written in the text of a defect only')

    _blueprints, problems = check_graph_workflow(_graph('d5_text', build), {})
    assert [str(problem['code']) for problem in problems] == ['GRAPH_BUILDER_RAISED_ON_CHECK_INPUT']
