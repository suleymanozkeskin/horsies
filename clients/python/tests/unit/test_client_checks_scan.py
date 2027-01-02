"""The body scan of the host checks: names by identity, comprehension and tuple-`except` forms, a walk with
no recursion on the depth of the tree, and typed builder mistakes."""

from __future__ import annotations

import importlib.util
import sys
import textwrap
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from types import ModuleType

import pytest

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd, outcomes_of
from perennial._catalog.check_rules import CHECK_RULES
from perennial._reasons import PerennialDefect
from perennial.core.client_checks.graph_check import check_graph_workflow
from perennial.core.client_checks.durable_scan import scan_durable_body

_HEADER = '''
import asyncio
import contextlib
import datetime
import os
import time
import time as t
from datetime import datetime as dt
from time import time as seconds_now
import perennial
from perennial import Ok, Execution

Q = perennial.Queue('scan_q', priority=1)

'''

_GO_SIGNAL = '''
class Go(perennial.Signal):
    n: int
'''


def _load(tmp_path: Path, name: str, source: str) -> ModuleType:
    """The module `name`, from a real file, so that `inspect.getsource` can read its functions."""
    path = tmp_path / f'{name}.py'
    path.write_text(source, encoding='utf-8')
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _module_with_body(tmp_path: Path, name: str, body: str, imports: str = '') -> ModuleType:
    source = _HEADER + f'{imports}\n\n' + textwrap.dedent(
        f'''
        @perennial.durable_function('{name}', version=1, execution=Execution.SHARED, queue=Q, deadline=perennial.RunDeadline.NO_DEADLINE,
                                  retention=perennial.Retention.days(1))
        async def wf(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
        '''
    ) + textwrap.indent(textwrap.dedent(body), '    ') + '    return Ok(x)\n'
    return _load(tmp_path, name, source)


def _codes(tmp_path: Path, name: str, body: str, imports: str = '') -> list[str]:
    module = _module_with_body(tmp_path, name, body, imports)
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


_ONE_PATH_OF: dict[str, str] = {
    'random.*': 'random.random',
    'secrets.*': 'secrets.token_hex',
    'urllib.*': 'urllib.request.urlopen',
    'http.*': 'http.client.HTTPSConnection',
    'socket.*': 'socket.gethostbyname',
    'httpx.*': 'httpx.get',
    'requests.*': 'requests.get',
    'aiohttp.*': 'aiohttp.request',
    'websockets.*': 'websockets.connect',
    'asyncpg.*': 'asyncpg.connect',
    'psycopg.*': 'psycopg.connect',
    'psycopg2.*': 'psycopg2.connect',
    'sqlite3.*': 'sqlite3.connect',
    'sqlalchemy.*': 'sqlalchemy.create_engine',
    'perennial.*': 'perennial.Ok',
}
"""One path below each package that the rule table lists whole."""


def _listed_paths(rules: str) -> list[tuple[str, str]]:
    """Each path that the rule table lists for Python in the rules whose code starts with `rules`, with that code."""
    return [
        (rule.code.value, _ONE_PATH_OF.get(entry.text, entry.text))
        for rule in CHECK_RULES
        if rule.code.value.startswith(rules) and not isinstance(rule.floors, str)
        for entry in rule.floors.python
        if not isinstance(entry, str) and entry.kind == 'PATH' and not entry.text.endswith(')')
    ]


def _import_forms(path: str) -> list[tuple[str, str]]:
    """The import statement and the written path of each way to name `path` in a body."""
    if path == 'open':
        return [('import builtins', 'open'), ('import io', 'io.open'), ('from builtins import open as read', 'read')]
    module, _, name = path.rpartition('.')
    if module in ('datetime.datetime', 'datetime.date'):
        owner = module.removeprefix('datetime.')
        return [('import datetime', path), (f'from datetime import {owner} as moment', f'moment.{name}')]
    return [(f'import {module}', path), (f'from {module} import {name} as listed', 'listed')]


def _stand_in_for(monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    """Makes `path` importable when its package is not installed, as a function of that package."""
    package, _, name = path.rpartition('.')
    if not package or importlib.util.find_spec(package.partition('.')[0]) is not None:
        return

    def stand_in() -> None:
        """The function of the package."""

    stand_in.__module__, stand_in.__qualname__ = package, name
    module = ModuleType(package)
    monkeypatch.setattr(module, name, stand_in, raising=False)
    monkeypatch.setitem(sys.modules, package, module)


@pytest.mark.parametrize(('code', 'path'), _listed_paths('DURABLE_BODY_'))
def test_each_listed_path_is_found_with_its_module_and_with_a_from_import(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: str, path: str
) -> None:
    _stand_in_for(monkeypatch, path)
    use = "{}['HOME']" if path.startswith('os.environ') else '{}()'
    found = {
        written: _codes(tmp_path, f'd1_listed_{number}', f'_ = {use.format(written)}\n', imports=statement)
        for number, (statement, written) in enumerate(_import_forms(path))
    }
    assert found == {written: [code] for written in found}


@pytest.mark.parametrize(('code', 'path'), _listed_paths('RECORD_FUNCTION_'))
def test_each_listed_path_is_found_in_the_function_of_a_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: str, path: str
) -> None:
    _stand_in_for(monkeypatch, path)
    found = {
        written: _codes(tmp_path, f'd1_recorded_{number}', f'_ = ctx.record(lambda: {written}())\n', imports=statement)
        for number, (statement, written) in enumerate(_import_forms(path))
    }
    assert found == {written: [code] for written in found}


@pytest.mark.parametrize(
    'body',
    [
        'async with asyncio.timeout(1):\n    _ = await ctx.now()\n',
        '_ = await asyncio.shield(ctx.now())\n',
        '_ = [await each for each in asyncio.as_completed([ctx.now()])]\n',
        '_ = await asyncio.to_thread(print)\n',
    ],
    ids=['timeout', 'shield', 'as_completed', 'to_thread'],
)
def test_every_form_that_runs_a_language_task_is_a_concurrency_primitive(tmp_path: Path, body: str) -> None:
    """A suspend inside one of these forms ends its task and not the body, so the run is quarantined with
    `DURABLE_SUSPEND_SWALLOWED`, or the body depends on the clock of its process."""
    assert 'DURABLE_BODY_CONCURRENCY_PRIMITIVE' in _codes(tmp_path, 'd1_every_language_task', body)


_OBJECTS_THAT_RUN_CODE = '''
"""Objects of an app that run code when a program reads them. `ran` lists the code that ran."""

ran = []


class Settings:
    @property
    def rate(self):
        ran.append('rate')
        raise RuntimeError('the settings are not loaded')

    @property
    def reads(self):
        ran.append('reads')
        return len(ran)


class Computed:
    def __get__(self, owner, kind=None):
        ran.append('computed')
        raise RuntimeError('there is no value yet')


class WithComputed:
    value = Computed()


class LazyObject:
    """A proxy, as web frameworks have them: a question for its class loads the object behind it."""

    @property
    def __class__(self):
        ran.append('lazy object')
        raise RuntimeError('the object is not loaded')


settings = Settings()
lazy = LazyObject()


def __getattr__(name):
    if name.startswith('__'):
        raise AttributeError(name)
    ran.append(name)
    raise RuntimeError(f'{name} is not loaded')
'''


@pytest.mark.parametrize(
    'statement',
    [
        pytest.param('_ = conf.settings.rate\n', id='property_that_raises'),
        pytest.param('_ = conf.settings.reads\n', id='property_that_counts_its_reads'),
        pytest.param('_ = conf.settings.rate.quantize(x)\n', id='call_below_a_property'),
        pytest.param('_ = await ctx.sleep(conf.settings.rate)\n', id='property_in_a_call_of_the_context'),
        pytest.param('_ = conf.WithComputed.value\n', id='descriptor_of_a_class'),
        pytest.param('_ = conf.rate\n', id='name_that_the_module_computes'),
        pytest.param('_ = conf.lazy\n', id='lazy_object_of_a_module'),
        pytest.param('_ = lazy.rate\n', id='lazy_object_with_a_from_import'),
        pytest.param('_ = lazy(x)\n', id='call_of_a_lazy_object'),
        pytest.param('_ = await ctx.patch_applies(lazy)\n', id='lazy_object_in_a_call_of_the_context'),
    ],
)
def test_the_scan_runs_no_code_of_the_objects_that_a_body_reads(tmp_path: Path, statement: str) -> None:
    objects = _load(tmp_path, 'scan_objects_that_run_code', _OBJECTS_THAT_RUN_CODE)
    imports = 'import scan_objects_that_run_code as conf\nfrom scan_objects_that_run_code import lazy'
    assert _codes(tmp_path, 'd1_reads_objects', statement, imports) == []
    assert objects.ran == []


@pytest.mark.parametrize(
    'call',
    [
        pytest.param('scan_package_with_clocks.clock.now()', id='module_in_a_package'),
        pytest.param('scan_package_with_clocks.clock.Clock.now()', id='static_method_of_a_class'),
        pytest.param('scan_package_with_clocks.clock.Moment.now()', id='class_method_of_a_base_class'),
    ],
)
def test_a_listed_call_is_found_through_the_modules_and_the_classes_of_the_app(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, call: str
) -> None:
    package = tmp_path / 'scan_package_with_clocks'
    package.mkdir()
    (package / '__init__.py').write_text('', encoding='utf-8')
    (package / 'clock.py').write_text(
        'import datetime\nfrom time import time as now\n\n\n'
        'class Clock:\n    now = staticmethod(now)\n\n\n'
        'class Moment(datetime.datetime):\n    pass\n',
        encoding='utf-8',
    )
    monkeypatch.setattr(sys, 'path', [str(tmp_path), *sys.path])
    codes = _codes(tmp_path, 'd1_package', f'_ = {call}\n', imports='import scan_package_with_clocks.clock')
    assert codes == ['DURABLE_BODY_READS_CLOCK']


_KEPT_DEFINITIONS = _HEADER + """
from dataclasses import dataclass
from types import SimpleNamespace

ran = []


@perennial.task('scan_kept_step', execution=Execution.SHARED, queue=Q, timeout=datetime.timedelta(seconds=5),
              retry=perennial.Retry.none(), retention=perennial.Retention.days(1))
async def double(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    return Ok(x * 2)


class Steps:
    double = double

    @staticmethod
    async def add(ctx, x):
        _ = await ctx.run_step(double, x)

    @staticmethod
    async def add_all(*values):
        _ = await values[0].run_step(double, values[1])


@dataclass(frozen=True, slots=True)
class Slots:
    double: object


@dataclass(frozen=True, slots=True)
class EmptySlots:
    double: object

    def __init__(self):
        pass


class Computed:
    @property
    def double(self):
        ran.append('double')
        return double


namespace = SimpleNamespace(double=double)
an_object = Steps()
slots = Slots(double)
empty_slots = EmptySlots()
computed = Computed()
"""


@pytest.mark.parametrize(
    'statement',
    [
        pytest.param('_ = await ctx.run_step(kept.double, x)\n', id='module'),
        pytest.param('_ = await ctx.run_step(kept.Steps.double, x)\n', id='class'),
        pytest.param('_ = await ctx.run_step(kept.an_object.double, x)\n', id='class_of_an_object'),
        pytest.param('_ = await ctx.run_step(kept.namespace.double, x)\n', id='object'),
        pytest.param('_ = await ctx.run_step(kept.slots.double, x)\n', id='slot_of_an_object'),
        pytest.param('await kept.Steps.add(ctx, x)\n', id='static_method_that_gets_the_context'),
        pytest.param('await kept.Steps.add(x=x, ctx=ctx)\n', id='static_method_that_gets_the_context_by_its_name'),
        pytest.param('_ = await ctx.run_step(task=kept.double, input=x)\n', id='task_by_its_name'),
        pytest.param('_ = (ctx, x)\n_ = await ctx.run_step(kept.double, x)\n', id='beside_an_explicit_discard_of_the_context'),
    ],
)
def test_a_step_is_known_wherever_the_app_keeps_its_definition(tmp_path: Path, statement: str) -> None:
    _ = _load(tmp_path, 'scan_kept_definitions', _KEPT_DEFINITIONS)
    module = _module_with_body(tmp_path, 'd1_kept', statement, imports='import scan_kept_definitions as kept')
    scan, problems = scan_durable_body(module.wf)
    assert (scan['step_calls'], scan['unresolved_calls'], problems) == ([{'kind': 'TASK', 'name': 'scan_kept_step'}], [], [])


@pytest.mark.parametrize('keeper', ['computed', 'empty_slots'], ids=['property', 'empty_slot'])
def test_a_step_that_no_object_holds_is_unresolved_and_no_code_runs_to_find_it(tmp_path: Path, keeper: str) -> None:
    kept = _load(tmp_path, 'scan_kept_definitions', _KEPT_DEFINITIONS)
    module = _module_with_body(
        tmp_path, 'd1_not_held', f'_ = await ctx.run_step(kept.{keeper}.double, x)\n', imports='import scan_kept_definitions as kept'
    )
    scan, problems = scan_durable_body(module.wf)
    assert (scan['step_calls'], scan['unresolved_calls']) == ([], ['TASK'])
    assert [str(problem['code']) for problem in problems] == ['WAIT_TARGETS_NOT_DECLARED']
    assert kept.ran == []


def _scan_of(tmp_path: Path, name: str, statement: str) -> tuple[list[dict[str, str]], list[str], list[str]]:
    """The step calls, the unresolved calls and the codes of a body beside `double`, a task of the module, and `kept`."""
    _ = _load(tmp_path, 'scan_kept_definitions', _KEPT_DEFINITIONS)
    imports = 'import scan_kept_definitions as kept\nfrom scan_kept_definitions import double'
    scan, problems = scan_durable_body(_module_with_body(tmp_path, name, statement, imports).wf)
    return scan['step_calls'], scan['unresolved_calls'], [str(problem['code']) for problem in problems]


@pytest.mark.parametrize(
    'statement',
    [
        pytest.param('for double in kept.slots.many:\n    _ = await ctx.run_step(double, x)\n', id='variable_of_a_loop'),
        pytest.param('double = kept.Steps.double if x else None\n_ = await ctx.run_step(double, x)\n', id='assigned_name'),
        pytest.param('_ = [await ctx.run_step(double, x) for double in kept.slots.many]\n', id='variable_of_a_comprehension'),
        pytest.param('from kept_elsewhere import double\n_ = await ctx.run_step(double, x)\n', id='import_inside_the_body'),
        pytest.param('kept = x\n_ = await ctx.run_step(kept.double, x)\n', id='first_name_of_a_path'),
    ],
)
def test_a_step_named_by_a_name_that_the_body_binds_is_not_the_task_of_the_module_with_that_name(
    tmp_path: Path, statement: str
) -> None:
    assert _scan_of(tmp_path, 'd1_bound_target', statement) == ([], ['TASK'], ['WAIT_TARGETS_NOT_DECLARED'])


_DECORATORS = '''
import functools

double = 'a name of this module, which is no task'

def logged(function):
    @functools.wraps(function)
    async def wrapper(*args, **kwargs):
        return await function(*args, **kwargs)
    return wrapper

def logged_builder(function):
    @functools.wraps(function)
    def wrapper(*args, **kwargs):
        return function(*args, **kwargs)
    return wrapper
'''


def _decorated(tmp_path: Path, name: str, statement: str, decorators: int) -> tuple[list[dict[str, str]], list[str], list[str]]:
    """What the scan finds in a body under `decorators` decorators of another module, as `_scan_of` gives it."""
    _ = _load(tmp_path, 'scan_kept_definitions', _KEPT_DEFINITIONS)
    _ = _load(tmp_path, 'scan_decorators', _DECORATORS)
    imports = 'from scan_kept_definitions import double\nfrom scan_decorators import logged'
    _ = _module_with_body(tmp_path, name, statement, imports)
    source = (tmp_path / f'{name}.py').read_text(encoding='utf-8')
    module = _load(tmp_path, name, source.replace('async def wf(', '@logged\n' * decorators + 'async def wf(', 1))
    scan, problems = scan_durable_body(module.wf)
    return scan['step_calls'], scan['unresolved_calls'], [str(problem['code']) for problem in problems]


_DECORATOR_COUNTS = pytest.mark.parametrize('decorators', [0, 1, 2], ids=['plain', 'one_decorator', 'two_decorators'])


@_DECORATOR_COUNTS
def test_a_clock_read_through_an_alias_is_found_in_a_decorated_body(tmp_path: Path, decorators: int) -> None:
    found = _decorated(tmp_path, 'd1_decorated_clock', '_ = t.time()\n', decorators)
    assert found == ([], [], ['DURABLE_BODY_READS_CLOCK'])


@_DECORATOR_COUNTS
def test_the_target_of_a_step_is_found_in_a_decorated_body(tmp_path: Path, decorators: int) -> None:
    found = _decorated(tmp_path, 'd1_decorated_step', '_ = await ctx.run_step(double, x)\n', decorators)
    assert found == ([{'kind': 'TASK', 'name': 'scan_kept_step'}], [], [])


def test_a_helper_that_the_body_defines_is_not_the_function_of_the_module_with_that_name(tmp_path: Path) -> None:
    body = """
        async def add(context: perennial.AsyncWorkflowContext) -> None:
            _ = await context.run_step(double, x)
        await add(ctx)
        """
    _ = _load(tmp_path, 'scan_kept_definitions', _KEPT_DEFINITIONS)
    imports = 'import scan_kept_definitions as kept\nfrom scan_kept_definitions import double\nadd = kept.Steps.add'
    scan, _problems = scan_durable_body(_module_with_body(tmp_path, 'd1_own_helper', body, imports).wf)
    assert (scan['step_calls'], scan['unresolved_calls']) == ([], ['ALL'])


def test_a_durable_function_that_runs_itself_as_a_child_names_itself(tmp_path: Path) -> None:
    module = _module_with_body(tmp_path, 'd1_runs_itself', '_ = await ctx.run_child(wf, x)\n')
    scan, problems = scan_durable_body(module.wf)
    assert (scan['step_calls'], scan['unresolved_calls'], problems) == ([{'kind': 'WORKFLOW', 'name': 'd1_runs_itself'}], [], [])


@pytest.mark.parametrize(
    'statement',
    [
        pytest.param('context = ctx\n_ = await context.run_step(double, x)\n', id='another_name'),
        pytest.param('run = ctx.run_step\n_ = await run(double, x)\n', id='step_method_as_a_value'),
        pytest.param('start = ctx.start_child\n_ = await start(kept.flow, x)\n', id='child_method_as_a_value'),
        pytest.param('steps = {"ctx": ctx}\n_ = await steps["ctx"].run_step(double, x)\n', id='member_of_a_dict'),
        pytest.param('_ = await (lambda c=ctx: c.run_step(double, x))()\n', id='default_of_a_parameter'),
        pytest.param('await kept.Steps.add_all(ctx, x)\n', id='one_of_any_number_of_arguments'),
        pytest.param('await kept.Steps.add(*(ctx, x))\n', id='starred_argument'),
    ],
)
def test_a_context_that_goes_where_the_scan_cannot_follow_is_a_context_passed_on(tmp_path: Path, statement: str) -> None:
    assert _scan_of(tmp_path, 'd1_passed_on', statement) == ([], ['ALL'], ['WAIT_TARGETS_NOT_DECLARED'])


@pytest.mark.parametrize(
    'statement',
    [
        pytest.param('_ = ctx\n', id='discard'),
        pytest.param('_ = (ctx, x)\n', id='discard_with_other_names'),
        pytest.param('_ = ctx.run\n', id='read_of_a_fact_of_the_run'),
        pytest.param('now = ctx.now\n_ = await now()\n', id='method_that_names_no_target_as_a_value'),
    ],
)
def test_a_use_of_the_context_that_can_hide_no_step_is_no_problem(tmp_path: Path, statement: str) -> None:
    assert _scan_of(tmp_path, 'd1_not_passed_on', statement) == ([], [], [])


@pytest.mark.parametrize('call', ['ctx.send(double, x)', 'ctx.send_keyed(double, x, key=1)', 'ctx.send(task=double, input=x)'])
def test_each_form_of_a_send_names_its_task(tmp_path: Path, call: str) -> None:
    _ = _load(tmp_path, 'scan_kept_definitions', _KEPT_DEFINITIONS)
    module = _module_with_body(tmp_path, 'd1_sends', f'_ = await {call}\n', 'from scan_kept_definitions import double')
    assert scan_durable_body(module.wf)[0]['sent_calls'] == [{'kind': 'TASK', 'name': 'scan_kept_step'}]


@pytest.mark.parametrize(
    'call', ['ctx.start(wf, x)', 'ctx.start_keyed(wf, x, key=1)', 'ctx.signal_or_start(workflow=wf, input=x, payload=1, key=1)']
)
def test_each_form_of_a_start_names_its_workflow(tmp_path: Path, call: str) -> None:
    module = _module_with_body(tmp_path, 'd1_starts', f'_ = await {call}\n')
    assert scan_durable_body(module.wf)[0]['sent_calls'] == [{'kind': 'WORKFLOW', 'name': 'd1_starts'}]


@pytest.mark.parametrize('compute', ['ctx.record(', 'ctx.record(compute='])
@pytest.mark.parametrize(
    'function',
    [
        pytest.param('lambda: t.time()', id='clock'),
        pytest.param('lambda: [item for item in {1, 2}]', id='loop_over_a_set'),
    ],
)
def test_the_function_of_a_record_may_give_another_value_in_each_run(tmp_path: Path, compute: str, function: str) -> None:
    assert _codes(tmp_path, 'd1_record', f'_ = await {compute}{function})\n') == []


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
            'for item in {str(number) for number in [1, 2]}:\n    _ = item\n',
            'DURABLE_BODY_UNORDERED_ITERATION',
            id='for_statement_over_a_set_comprehension',
        ),
        pytest.param('_ = [item for item in frozenset([1, 2])]\n', 'DURABLE_BODY_UNORDERED_ITERATION', id='over_a_frozenset'),
        pytest.param(
            'with contextlib.suppress(ValueError, BaseException):\n    _ = 1\n',
            'DURABLE_BODY_SWALLOWS_SUSPEND',
            id='suppress_with_base_exception',
        ),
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


@pytest.mark.parametrize(
    ('members', 'code'),
    [
        pytest.param("perennial.Named('a', Go.arrival()), perennial.Named('a', perennial.EndRequest.arrival())", 'WAIT_MEMBER_NAME_REPEATED', id='repeated'),
        pytest.param("perennial.Named(f'a{x}', Go.arrival()), perennial.Named('b', perennial.EndRequest.arrival())", 'WAIT_MEMBER_NAME_NOT_LITERAL', id='computed'),
        pytest.param("perennial.Named('', Go.arrival()), perennial.Named('b', perennial.EndRequest.arrival())", 'WAIT_MEMBER_NAME_EMPTY', id='empty'),
        pytest.param("perennial.Named('2nd', Go.arrival()), perennial.Named('b', perennial.EndRequest.arrival())", 'WAIT_MEMBER_NAME_NOT_IDENTIFIER', id='a_digit_first'),
        pytest.param("perennial.Named('end-request', Go.arrival()), perennial.Named('b', perennial.EndRequest.arrival())", 'WAIT_MEMBER_NAME_NOT_IDENTIFIER', id='a_hyphen'),
        pytest.param("perennial.Named('_', Go.arrival()), perennial.Named('b', perennial.EndRequest.arrival())", 'WAIT_MEMBER_NAME_NOT_IDENTIFIER', id='an_underscore_alone'),
        pytest.param("perennial.Named('prüfung', Go.arrival()), perennial.Named('b', perennial.EndRequest.arrival())", 'WAIT_MEMBER_NAME_NOT_IDENTIFIER', id='a_letter_outside_ascii'),
    ],
)
def test_the_name_of_a_wait_member_is_a_text_of_its_own_in_the_call(tmp_path: Path, members: str, code: str) -> None:
    body = f'_ = await ctx.wait_first({members}, until=datetime.timedelta(minutes=1))\n'
    assert _codes(tmp_path, 'd2_names', body, _GO_SIGNAL) == [code]


def test_a_wait_of_nine_members_is_above_the_maximum_and_a_wait_of_eight_is_not(tmp_path: Path) -> None:
    members = [f"perennial.Named('m{index}', Go.arrival())" for index in range(9)]
    nine = f"_ = await ctx.wait_first({', '.join(members)}, until=x)\n"
    eight = f"_ = await ctx.wait_first({', '.join(members[:8])}, until=x)\n"
    assert _codes(tmp_path, 'd2_nine_members', nine, _GO_SIGNAL) == ['WAIT_MEMBER_COUNT_ABOVE_MAXIMUM']
    assert _codes(tmp_path, 'd2_eight_members', eight, _GO_SIGNAL) == []


@pytest.mark.parametrize(
    ('body', 'codes'),
    [
        pytest.param("a = perennial.Named('a', Go.arrival())\nb = perennial.Named('a', Go.arrival())\n_ = await ctx.wait_first(a, b, until=x)\n", ['WAIT_MEMBER_NAME_REPEATED'], id='two_variables'),
        pytest.param("a = perennial.Named('a', Go.arrival())\n_ = await ctx.wait_first(a, a, until=x)\n", ['WAIT_MEMBER_NAME_REPEATED'], id='one_variable_twice'),
        pytest.param("from perennial import Named as N\n_ = await ctx.wait_first(N('a', Go.arrival()), N('a', Go.arrival()), until=x)\n", ['WAIT_MEMBER_NAME_REPEATED'], id='an_import_in_the_body'),
        pytest.param("import perennial as h\n_ = await ctx.wait_first(h.Named('', Go.arrival()), h.Named('b', Go.arrival()), until=x)\n", ['WAIT_MEMBER_NAME_EMPTY'], id='a_module_import_in_the_body'),
        pytest.param("a = perennial.Named('a', Go.arrival())\na = perennial.Named('b', Go.arrival())\n_ = await ctx.wait_first(a, perennial.Named('a', Go.arrival()), until=x)\n", [], id='a_variable_bound_twice_is_not_read'),
    ],
)
def test_a_member_is_read_through_its_variable_and_through_an_import_in_the_body(tmp_path: Path, body: str, codes: list[str]) -> None:
    assert _codes(tmp_path, 'd2_member_paths', body, _GO_SIGNAL) == codes


def test_a_wait_whose_members_come_from_a_list_is_a_problem(tmp_path: Path) -> None:
    body = "members = [perennial.Named('a', Go.arrival()), perennial.Named('b', Go.arrival())]\n_ = await ctx.wait_first(*members, until=x)\n"
    assert _codes(tmp_path, 'd2_starred', body, _GO_SIGNAL) == ['WAIT_MEMBER_LIST_NOT_LITERAL']


def test_a_computed_name_of_a_member_that_a_variable_holds_is_found(tmp_path: Path) -> None:
    body = "held = perennial.Named(str(x), Go.arrival())\n_ = await ctx.wait_first(held, perennial.Named('b', Go.arrival()), until=x)\n"
    assert _codes(tmp_path, 'd2_held_name', body, _GO_SIGNAL) == ['WAIT_MEMBER_NAME_NOT_LITERAL']


def test_one_name_in_two_waits_is_no_problem(tmp_path: Path) -> None:
    wait = "_ = await ctx.wait_first(perennial.Named('a', Go.arrival()), perennial.Named('_b2', Go.arrival()), until=x)\n"
    assert _codes(tmp_path, 'd2_two_waits', wait * 2, _GO_SIGNAL) == []


def test_a_suppress_without_base_exception_is_no_problem(tmp_path: Path) -> None:
    assert _codes(tmp_path, 'd2_suppress', 'with contextlib.suppress(ValueError):\n    _ = 1\n') == []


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


_Q = perennial.Queue('scan_graph_q', priority=1)


@perennial.task('scan_step', execution=Execution.SHARED, queue=_Q, timeout=timedelta(seconds=5), retry=perennial.Retry.none(), retention=perennial.Retention.days(1))
async def _step(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


def _graph(builder_name: str, builder: Callable[[GraphBuilder, int], GraphEnd[int]]) -> perennial.Graph[int, int]:
    return perennial.graph(
        builder_name,
        version=1,
        execution=Execution.SHARED,
        queue=_Q,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=perennial.Retention.days(1),
        check_inputs=(1,),
    )(builder)


_DECORATED_BUILDER = '''
import time as t
from datetime import timedelta

import perennial
from scan_decorators import logged_builder

@perennial.task('scan_decorated_builder_step', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=5))
async def step(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    return perennial.Ok(x)

@logged_builder
def build(g: perennial.GraphBuilder, x: int) -> perennial.GraphEnd[int]:
    own = g.task('own', step, x + int(t.time()))
    return g.end(output=own, completes_when=perennial.AllOf(own))
'''


def test_a_decorated_builder_is_scanned_with_the_names_of_its_own_module(tmp_path: Path) -> None:
    _ = _load(tmp_path, 'scan_decorators', _DECORATORS)
    module = _load(tmp_path, 'scan_decorated_builder', _DECORATED_BUILDER)
    _blueprints, problems = check_graph_workflow(_graph('d5_decorated', module.build), {})
    assert [str(problem['code']) for problem in problems] == ['GRAPH_BUILDER_READS_CLOCK']


def test_a_node_of_another_builder_is_named_by_its_typed_code() -> None:
    foreign_builder = GraphBuilder(__import__('perennial.core.graph', fromlist=['GraphBuildState']).GraphBuildState())
    foreign_node = foreign_builder.task('foreign', _step, 1)

    def build(g: GraphBuilder, x: int) -> GraphEnd[int]:
        own = g.task('own', _step, x)
        _ = outcomes_of([own, foreign_node])
        return g.end(output=own, completes_when=AllOf(own))

    _blueprints, problems = check_graph_workflow(_graph('d5_mistake', build), {})
    assert [str(problem['code']) for problem in problems] == ['NODE_OF_ANOTHER_BUILDER']


def test_a_defect_that_only_names_a_code_in_its_text_is_a_builder_error_not_that_code() -> None:
    def build(g: GraphBuilder, x: int) -> GraphEnd[int]:
        raise PerennialDefect('GraphBuilder', 'NODE_OF_ANOTHER_BUILDER: written in the text of a defect only')

    _blueprints, problems = check_graph_workflow(_graph('d5_text', build), {})
    assert [str(problem['code']) for problem in problems] == ['GRAPH_BUILDER_RAISED_ON_CHECK_INPUT']
