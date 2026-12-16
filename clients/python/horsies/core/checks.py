"""Host-side static checks for definitions, durable bodies, and graph builders."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import inspect
import textwrap
import typing
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, cast, get_origin

import horsies._core as _core
from horsies._catalog.defaults import CHILD_NESTING_WALK_DEPTH_MAXIMUM
from horsies._catalog.catalog import CheckProblemCode
from horsies._reasons import HorsiesDefect
from horsies.core.codec import (
    CodecError,
    check_wire_type,
    decode_bytes,
    encode_value,
    unwrap_type,
)
from horsies.core.graph import GraphBuildState

if TYPE_CHECKING:
    from horsies._definitions import (
        DatabaseStepTask,
        Definitions,
        DurableFunction,
        EndHook,
        Graph,
        Schedule,
        Task,
    )

_MAX_NESTING_WALK_DEPTH: Final[int] = CHILD_NESTING_WALK_DEPTH_MAXIMUM
_MAX_HELPER_SCAN_DEPTH: Final[int] = 8
"""How many plain functions deep the body scan follows a function that is given the context of the body."""

_CLOCK_CALLS: Final[frozenset[str]] = frozenset(
    {
        'time.time',
        'time.monotonic',
        'time.perf_counter',
        'time.time_ns',
        'time.monotonic_ns',
        'time.perf_counter_ns',
        'datetime.now',
        'datetime.utcnow',
        'datetime.today',
        'date.today',
    }
)
_RANDOM_PREFIXES: Final[tuple[str, ...]] = ('random.', 'secrets.', 'os.urandom')
_RANDOM_EXACT: Final[frozenset[str]] = frozenset({'uuid.uuid1', 'uuid.uuid4', 'uuid4', 'uuid1', 'urandom'})
_ENV_NAMES: Final[frozenset[str]] = frozenset({'os.environ', 'os.getenv', 'getenv'})
_FILE_CALLS: Final[frozenset[str]] = frozenset(
    {'open', 'os.listdir', 'os.scandir', 'os.remove', 'os.unlink', 'os.mkdir', 'os.makedirs'}
)
_FILE_METHODS: Final[frozenset[str]] = frozenset({'read_text', 'read_bytes', 'write_text', 'write_bytes', 'open'})
_NETWORK_PREFIXES: Final[tuple[str, ...]] = (
    'urllib.',
    'http.',
    'socket.',
    'httpx.',
    'requests.',
    'aiohttp.',
    'websockets.',
)
_DB_PREFIXES: Final[tuple[str, ...]] = ('asyncpg.', 'psycopg.', 'psycopg2.', 'sqlite3.', 'sqlalchemy.')
_CONCURRENCY_CALLS: Final[frozenset[str]] = frozenset(
    {
        'asyncio.create_task',
        'asyncio.gather',
        'asyncio.wait',
        'asyncio.wait_for',
        'asyncio.sleep',
        'asyncio.ensure_future',
        'threading.Thread',
        'concurrent.futures.ThreadPoolExecutor',
        'concurrent.futures.ProcessPoolExecutor',
    }
)


@dataclasses.dataclass(frozen=True)
class CheckSubject:
    """What a client problem is about. The core renders the subject text, so the three clients print the same one."""

    kind: Literal['TASK', 'WORKFLOW_VERSION', 'CHECK_INPUT', 'SCHEDULE', 'APP_MODULE', 'PROGRAM']
    name: str = ''
    version: int | None = None
    index: int | None = None

    def wire(self) -> dict[str, object]:
        """The subject as the bridge takes it."""
        wire: dict[str, object] = {'kind': self.kind}
        if self.kind != 'PROGRAM':
            wire['name'] = self.name
        if self.version is not None:
            wire['version'] = self.version
        if self.index is not None:
            wire['index'] = self.index
        return wire

    def __str__(self) -> str:
        match self.kind:
            case 'TASK':
                return f'task {self.name}'
            case 'WORKFLOW_VERSION':
                return f'workflow {self.name} version {self.version}'
            case 'CHECK_INPUT':
                return f'workflow {self.name} version {self.version} check input {self.index}'
            case 'SCHEDULE':
                return f'schedule {self.name}'
            case 'APP_MODULE':
                return f'app module {self.name}'
            case 'PROGRAM':
                return 'program'


def _workflow_subject(name: str, version: int) -> CheckSubject:
    return CheckSubject('WORKFLOW_VERSION', name=name, version=version)


def _problem(code: CheckProblemCode, subject: CheckSubject, detail: str) -> dict[str, object]:
    return {'code': code.value, 'subject': subject.wire(), 'detail': detail}


def _dotted_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _dotted_name(node.value)
        if parent is not None:
            return f'{parent}.{node.attr}'
    return None


BODY_SCAN_SOURCE_MAXIMUM_BYTES: Final[int] = 1_048_576
"""The largest body source that one scan reads (the memory and time of one scan)."""

BODY_SCAN_DEPTH_MAXIMUM: Final[int] = 256
"""The deepest nesting of the syntax tree that one scan walks."""


@dataclasses.dataclass(frozen=True, slots=True)
class BodyParsed:
    """The source of a body was read and parsed."""

    tree: ast.FunctionDef | ast.AsyncFunctionDef


@dataclasses.dataclass(frozen=True, slots=True)
class BodySourceNotAvailable:
    """The source of a body cannot be read (no `.py` file, a built-in, a body made at run time) or does not parse."""

    cause: str


@dataclasses.dataclass(frozen=True, slots=True)
class BodyScanBoundReached:
    """The source of a body is above `BODY_SCAN_SOURCE_MAXIMUM_BYTES`, or its tree is deeper than `BODY_SCAN_DEPTH_MAXIMUM`."""

    bound: str
    detail: str


type BodyRead = BodyParsed | BodySourceNotAvailable | BodyScanBoundReached


def _tree_depth_above(tree: ast.AST, limit: int) -> bool:
    """True when the tree is deeper than `limit`. The walk is iterative and stops at the first node above the limit."""
    pending: list[tuple[ast.AST, int]] = [(tree, 1)]
    while pending:
        node, depth = pending.pop()
        if depth > limit:
            return True
        pending.extend((child, depth + 1) for child in ast.iter_child_nodes(node))
    return False


def read_body(fn: Callable[..., Any]) -> BodyRead:
    """Reads the source of `fn` and parses it. Does not scan it. Pure."""
    try:
        src = inspect.getsource(fn)
    except (OSError, TypeError) as exc:
        return BodySourceNotAvailable(cause=f'{type(exc).__name__}: {exc}')
    size = len(src.encode('utf-8'))
    if size > BODY_SCAN_SOURCE_MAXIMUM_BYTES:
        return BodyScanBoundReached(
            bound='BODY_SCAN_SOURCE_MAXIMUM_BYTES', detail=f'the source is {size} bytes; the maximum is {BODY_SCAN_SOURCE_MAXIMUM_BYTES}'
        )
    try:
        tree = ast.parse(textwrap.dedent(src))
    except SyntaxError as exc:
        return BodySourceNotAvailable(cause=f'SyntaxError: {exc}')
    if _tree_depth_above(tree, BODY_SCAN_DEPTH_MAXIMUM):
        return BodyScanBoundReached(
            bound='BODY_SCAN_DEPTH_MAXIMUM', detail=f'the syntax tree is deeper than {BODY_SCAN_DEPTH_MAXIMUM}'
        )
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return BodyParsed(tree=stmt)
    return BodySourceNotAvailable(cause='the source holds no function definition')


def _parse_fn_ast(fn: Callable[..., Any]) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
    match read_body(fn):
        case BodyParsed(tree=tree):
            return tree
        case BodySourceNotAvailable() | BodyScanBoundReached():
            return None


def _resolve_name(name: str, fn: Callable[..., Any]) -> object:
    try:
        closure = inspect.getclosurevars(fn)
        if name in closure.nonlocals:
            return closure.nonlocals[name]
        if name in closure.globals:
            return closure.globals[name]
    except Exception:
        pass
    globs = getattr(fn, '__globals__', None)
    if isinstance(globs, Mapping):
        return cast('Mapping[str, object]', globs).get(name)
    return None


def _resolve_dotted_name(dotted: str | None, fn: Callable[..., Any]) -> object | None:
    if not dotted:
        return None
    parts = dotted.split('.')
    obj = _resolve_name(parts[0], fn)
    for part in parts[1:]:
        if obj is None:
            return None
        obj = getattr(obj, part, None)
    return obj


def scan_durable_body(
    wf: DurableFunction[Any, Any, Any],
) -> tuple[dict[str, object], list[dict[str, object]]]:
    """Scan a durable function body AST for forbidden operations and collect `DurableBodyScan` data."""
    subject = _workflow_subject(wf.name, wf.version)
    problems: list[dict[str, object]] = []
    step_calls: list[dict[str, str]] = []
    observed_calls: list[dict[str, str]] = []
    sent_calls: list[dict[str, str]] = []
    inline_step_tasks: list[str] = []
    fn_ast = _parse_fn_ast(wf._body)
    if fn_ast is not None:
        _DurableBodyScanner(
            wf=wf,
            subject=subject,
            problems=problems,
            step_calls=step_calls,
            observed_calls=observed_calls,
            sent_calls=sent_calls,
            inline_step_tasks=inline_step_tasks,
        ).visit(fn_ast)
    scan_dict: dict[str, object] = {
        'workflow_name': wf.name,
        'version': wf.version,
        'body_kind': 'ASYNC' if wf._is_async else 'BLOCKING',
        'step_calls': step_calls,
        'observed_calls': observed_calls,
        'sent_calls': sent_calls,
        'inline_step_tasks': inline_step_tasks,
    }
    return scan_dict, problems


class _DurableBodyScanner(ast.NodeVisitor):
    def __init__(
        self,
        *,
        wf: DurableFunction[Any, Any, Any],
        subject: CheckSubject,
        problems: list[dict[str, object]],
        step_calls: list[dict[str, str]],
        observed_calls: list[dict[str, str]],
        sent_calls: list[dict[str, str]],
        inline_step_tasks: list[str],
        function: Callable[..., Any] | None = None,
        depth: int = 0,
        visited: set[int] | None = None,
    ) -> None:
        self._wf = wf
        self._function: Callable[..., Any] = function if function is not None else wf._body
        self._depth = depth
        self._visited: set[int] = visited if visited is not None else {id(self._function)}
        self._subject = subject
        self._problems = problems
        self._step_calls = step_calls
        self._observed_calls = observed_calls
        self._sent_calls = sent_calls
        self._inline_step_tasks = inline_step_tasks
        self._ctx_param = self._find_ctx_param()
        self._in_record_fn = False
        self._lists = (problems, step_calls, observed_calls, sent_calls, inline_step_tasks)

    def _find_ctx_param(self) -> str:
        try:
            params = list(inspect.signature(self._function).parameters)
            return params[0] if params else 'ctx'
        except (TypeError, ValueError):
            return 'ctx'

    def visit_ExceptHandler(self, node: ast.ExceptHandler) -> None:
        if node.type is None:
            self._problems.append(
                _problem(
                    CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND,
                    self._subject,
                    'bare except: in durable body would swallow suspension',
                )
            )
        elif isinstance(node.type, ast.Name) and node.type.id == 'BaseException':
            self._problems.append(
                _problem(
                    CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND,
                    self._subject,
                    'except BaseException: in durable body would swallow suspension',
                )
            )
        self.generic_visit(node)

    def visit_For(self, node: ast.For) -> None:
        if isinstance(node.iter, ast.Set):
            self._problems.append(
                _problem(
                    CheckProblemCode.DURABLE_BODY_UNORDERED_ITERATION,
                    self._subject,
                    'iterating over a set literal in a durable body is non-deterministic',
                )
            )
        elif isinstance(node.iter, ast.Call) and _dotted_name(node.iter.func) == 'set':
            self._problems.append(
                _problem(
                    CheckProblemCode.DURABLE_BODY_UNORDERED_ITERATION,
                    self._subject,
                    'iterating over set(...) in a durable body is non-deterministic',
                )
            )
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        dotted = _dotted_name(node)
        if dotted in _ENV_NAMES and not self._in_record_fn:
            self._problems.append(
                _problem(
                    CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT,
                    self._subject,
                    f'durable body reads environment via {dotted}',
                )
            )
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        dotted = _dotted_name(node.func)
        if dotted is not None:
            self._check_call_name(node, dotted)
        if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name):
            if node.func.value.id == self._ctx_param:
                if self._in_record_fn:
                    self._problems.append(
                        _problem(
                            CheckProblemCode.RECORD_FUNCTION_CALLS_HORSIES,
                            self._subject,
                            f'record() function calls {self._ctx_param}.{node.func.attr}',
                        )
                    )
                else:
                    self._inspect_ctx_call(node, node.func.attr)
                    if node.func.attr == 'record' and node.args:
                        self._scan_record_compute(node.args[0])
                        return
        elif not self._in_record_fn:
            self._follow_helper(node, dotted)
        self.generic_visit(node)

    def _follow_helper(self, node: ast.Call, dotted: str | None) -> None:
        """A plain function that the body gives its context runs inside the body: its steps are steps of the workflow.

        The callee is found by identity (`dotted` resolves through the closure and the globals of the function that
        calls it). A callee that is no plain function, or has no readable source, or lies deeper than the bound, adds
        nothing: the scan is exact for what it finds, and a step that it cannot see goes in `waits_on`.
        """
        callee = _resolve_dotted_name(dotted, self._function)
        if not inspect.isfunction(callee) or id(callee) in self._visited or self._depth >= _MAX_HELPER_SCAN_DEPTH:
            return
        position = next(
            (i for i, arg in enumerate(node.args) if isinstance(arg, ast.Name) and arg.id == self._ctx_param), None
        )
        if position is None:
            return
        callee_ast = _parse_fn_ast(callee)
        parameters = list(inspect.signature(callee).parameters)
        if callee_ast is None or position >= len(parameters):
            return
        self._visited.add(id(callee))
        problems, step_calls, observed_calls, sent_calls, inline_step_tasks = self._lists
        child = _DurableBodyScanner(
            wf=self._wf,
            subject=self._subject,
            problems=problems,
            step_calls=step_calls,
            observed_calls=observed_calls,
            sent_calls=sent_calls,
            inline_step_tasks=inline_step_tasks,
            function=callee,
            depth=self._depth + 1,
            visited=self._visited,
        )
        child._ctx_param = parameters[position]
        child.visit(callee_ast)

    def _scan_record_compute(self, arg: ast.AST) -> None:
        prev = self._in_record_fn
        self._in_record_fn = True
        try:
            self.visit(arg)
        finally:
            self._in_record_fn = prev

    def _check_call_name(self, node: ast.Call, dotted: str) -> None:
        if self._in_record_fn:
            if dotted.startswith('horsies.'):
                self._problems.append(
                    _problem(CheckProblemCode.RECORD_FUNCTION_CALLS_HORSIES, self._subject, f'record() calls {dotted}')
                )
            if (
                dotted in _FILE_CALLS
                or dotted.startswith(_NETWORK_PREFIXES)
                or dotted.startswith(_DB_PREFIXES)
            ):
                self._problems.append(
                    _problem(CheckProblemCode.RECORD_FUNCTION_DOES_IO, self._subject, f'record() performs I/O via {dotted}')
                )
            return
        if dotted in _CLOCK_CALLS:
            self._problems.append(
                _problem(CheckProblemCode.DURABLE_BODY_READS_CLOCK, self._subject, f'durable body calls {dotted}')
            )
        elif dotted in _RANDOM_EXACT or dotted.startswith(_RANDOM_PREFIXES):
            self._problems.append(
                _problem(CheckProblemCode.DURABLE_BODY_READS_RANDOMNESS, self._subject, f'durable body calls {dotted}')
            )
        elif dotted in _ENV_NAMES:
            self._problems.append(
                _problem(CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT, self._subject, f'durable body calls {dotted}')
            )
        elif dotted in _FILE_CALLS or (
            isinstance(node.func, ast.Attribute) and node.func.attr in _FILE_METHODS and dotted.endswith(f'.{node.func.attr}')
        ):
            if dotted in _FILE_CALLS or 'path' in dotted.lower():
                self._problems.append(
                    _problem(CheckProblemCode.DURABLE_BODY_READS_FILE, self._subject, f'durable body accesses files via {dotted}')
                )
        elif dotted.startswith(_NETWORK_PREFIXES):
            self._problems.append(
                _problem(CheckProblemCode.DURABLE_BODY_CALLS_NETWORK, self._subject, f'durable body calls network {dotted}')
            )
        elif dotted.startswith(_DB_PREFIXES):
            self._problems.append(
                _problem(CheckProblemCode.DURABLE_BODY_CALLS_DATABASE, self._subject, f'durable body calls database {dotted}')
            )
        elif dotted in _CONCURRENCY_CALLS:
            self._problems.append(
                _problem(
                    CheckProblemCode.DURABLE_BODY_CONCURRENCY_PRIMITIVE,
                    self._subject,
                    f'durable body calls concurrency primitive {dotted}',
                )
            )

    def _inspect_ctx_call(self, node: ast.Call, method: str) -> None:
        from horsies._definitions import AnyTask, AnyWorkflow, DurableFunction, Patch

        if not node.args:
            return
        first_name = _dotted_name(node.args[0])
        resolved = _resolve_dotted_name(first_name, self._function)
        if method in ('run_step', 'start_step', 'run_inline_step', 'run_database_step') and isinstance(resolved, AnyTask):
            self._step_calls.append({'kind': 'TASK', 'name': resolved.name})
            if method == 'run_inline_step':
                self._inline_step_tasks.append(resolved.name)
        elif method in ('run_child', 'start_child') and isinstance(resolved, AnyWorkflow):
            self._step_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
        elif method == 'send' and isinstance(resolved, AnyTask):
            self._sent_calls.append({'kind': 'TASK', 'name': resolved.name})
        elif method in ('start', 'signal_or_start') and isinstance(resolved, AnyWorkflow):
            self._sent_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
        elif method == 'patch_applies' and isinstance(resolved, Patch):
            if resolved not in self._wf._patches:
                self._problems.append(
                    _problem(
                        CheckProblemCode.PATCH_NOT_DECLARED,
                        self._subject,
                        f'patch {resolved._name!r} is not listed in patches=',
                    )
                )
        elif method == 'new_segment' and isinstance(resolved, DurableFunction):
            if resolved.name != self._wf.name:
                self._problems.append(
                    _problem(
                        CheckProblemCode.NEW_SEGMENT_OF_ANOTHER_WORKFLOW,
                        self._subject,
                        f'new_segment targets workflow {resolved.name!r}, expected {self._wf.name!r}',
                    )
                )


def scan_discarded_outcomes(function: Callable[..., Any], subject: str) -> list[dict[str, str]]:
    """`OUTCOME_DISCARDED_WITHOUT_IGNORE`: a statement `_ = <call of horsies>` in the function.

    `_ = ...` is not a discard that horsies can see: `ignore(outcome)` is the one deliberate discard. A call is a call of
    horsies when its path starts at the first parameter of the function (the context, the attempt or the transaction) or
    at a name that resolves by identity to an app of horsies. A function with no readable source gives no finding
    (`BODY_SOURCE_NOT_AVAILABLE` WAITS FOR the check contracts of the core).

    The code is in the public `CheckProblemCode` and not yet in the core catalog, so `check` does not send these findings
    to the core: the caller decides (WAITS FOR the check contracts package).
    """
    from horsies._app import AsyncNoWaitApp
    from horsies._blocking import NoWaitApp
    from horsies._reasons import CheckProblemCode as PublicCheckProblemCode

    fn_ast = _parse_fn_ast(function)
    if fn_ast is None:
        return []
    parameters = list(inspect.signature(function).parameters)
    roots: set[str] = {parameters[0]} if parameters else set[str]()
    findings: list[dict[str, str]] = []
    pending: list[ast.AST] = [fn_ast]
    while pending:
        node = pending.pop()
        pending.extend(ast.iter_child_nodes(node))
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if not (isinstance(target, ast.Name) and target.id == '_'):
            continue
        value = node.value.value if isinstance(node.value, ast.Await) else node.value
        if not isinstance(value, ast.Call):
            continue
        path = _dotted_name(value.func)
        if path is None or '.' not in path:
            continue
        root = path.split('.', 1)[0]
        resolved = _resolve_name(root, function)
        if root in roots or isinstance(resolved, (AsyncNoWaitApp, NoWaitApp)):
            findings.append(
                {
                    'code': PublicCheckProblemCode.OUTCOME_DISCARDED_WITHOUT_IGNORE.value,
                    'severity': 'FINDING',
                    'subject': subject,
                    'detail': f'line {node.lineno}: `_ = {path}(...)` drops the outcome; use `ignore(...)` to discard it on purpose',
                }
            )
    return findings


def check_graph_workflow(
    wf: Graph[Any, Any],
    graphs_by_key: Mapping[tuple[str, int], Graph[Any, Any]],
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Run static AST scan, `check_inputs` execution, and nesting walk for one `Graph`."""
    from horsies._context import GraphBuilder

    subject = _workflow_subject(wf.name, wf.version)
    problems: list[dict[str, object]] = []
    blueprints: list[dict[str, object]] = []

    fn_ast = _parse_fn_ast(wf._builder)
    if fn_ast is not None:
        for node in ast.walk(fn_ast):
            if isinstance(node, ast.Call):
                dotted = _dotted_name(node.func)
                if dotted in _CLOCK_CALLS:
                    problems.append(
                        _problem(
                            CheckProblemCode.GRAPH_BUILDER_READS_CLOCK,
                            subject,
                            f'graph builder reads clock via {dotted}',
                        )
                    )

    for idx, check_in in enumerate(wf._check_inputs):
        try:
            _ = encode_value(check_in)
        except (HorsiesDefect, CodecError):
            continue  # reported by `scan_graph_check_inputs_encode` as GRAPH_CHECK_INPUT_DOES_NOT_ENCODE
        state = GraphBuildState()
        builder = GraphBuilder(state)
        input_subject = CheckSubject('CHECK_INPUT', name=wf.name, version=wf.version, index=idx)
        try:
            in_bytes = encode_value(check_in)
        except Exception as exc:
            problems.append(
                _problem(
                    CheckProblemCode.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE,
                    input_subject,
                    f'{type(exc).__name__}: {exc}',
                )
            )
            continue
        try:
            end_obj = wf._builder(builder, check_in)
            bp_json = state.to_blueprint_json(end_obj)
            _core.parse_graph_blueprint_data(bp_json)
        except HorsiesDefect as defect:
            code = _defect_to_graph_problem_code(defect.cause)
            problems.append(_problem(code, input_subject, defect.cause))
            continue
        except Exception as exc:
            problems.append(
                _problem(
                    CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT,
                    input_subject,
                    f'{type(exc).__name__}: {exc}',
                )
            )
            continue
        blueprints.append(
            {
                'workflow_name': wf.name,
                'version': wf.version,
                'check_input': _PLAIN_STORED_HEADER + in_bytes,
                'blueprint_json': bp_json,
            }
        )
        _walk_child_nesting(
            wf_name=wf.name,
            version=wf.version,
            input_bytes=in_bytes,
            node_targets=state.node_targets,
            graphs_by_key=graphs_by_key,
            visited={(wf.name, wf.version, in_bytes)},
            depth=0,
            subject=subject,
            problems=problems,
        )

    return blueprints, problems


# The core compares `check_input` with the static input of a child start, which is held in the stored form: one
# header byte (`0x00`, plain JSON) before the JSON text.
_PLAIN_STORED_HEADER: Final[bytes] = b'\x00'


def _defect_to_graph_problem_code(cause: str) -> CheckProblemCode:
    if 'NODE_OF_ANOTHER_BUILDER' in cause:
        return CheckProblemCode.NODE_OF_ANOTHER_BUILDER
    if 'NODE_VALUE_USED_OUTSIDE_INPUT' in cause:
        return CheckProblemCode.NODE_VALUE_USED_OUTSIDE_INPUT
    return CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT


def _walk_child_nesting(
    *,
    wf_name: str,
    version: int,
    input_bytes: bytes,
    node_targets: Sequence[tuple[str, str, int | None, bool, bool, object]],
    graphs_by_key: Mapping[tuple[str, int], Graph[Any, Any]],
    visited: set[tuple[str, int, bytes]],
    depth: int,
    subject: CheckSubject,
    problems: list[dict[str, object]],
) -> None:
    from horsies._context import GraphBuilder

    for kind, target_name, target_ver, has_waits, has_bindings, child_input in node_targets:
        if kind != 'WORKFLOW' or has_waits or has_bindings or target_ver is None:
            continue
        child_graph = graphs_by_key.get((target_name, target_ver))
        if child_graph is None:
            continue
        try:
            child_bytes = encode_value(child_input)
        except Exception:
            continue
        if target_name == wf_name and target_ver == version and child_bytes == input_bytes:
            # The core answers GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR for this node; the walk reports no second code.
            continue
        key = (target_name, target_ver, child_bytes)
        if key in visited or depth + 1 > _MAX_NESTING_WALK_DEPTH:
            problems.append(
                _problem(
                    CheckProblemCode.CHILD_NESTING_CANNOT_END,
                    subject,
                    f'unbounded child graph nesting at {target_name} v{target_ver}',
                )
            )
            return
        child_state = GraphBuildState()
        try:
            child_graph._builder(GraphBuilder(child_state), child_input)
        except Exception:
            continue
        _walk_child_nesting(
            wf_name=target_name,
            version=target_ver,
            input_bytes=child_bytes,
            node_targets=child_state.node_targets,
            graphs_by_key=graphs_by_key,
            visited=visited | {key},
            depth=depth + 1,
            subject=subject,
            problems=problems,
        )


def check_definitions_host(definitions: Definitions) -> tuple[list[dict[str, object]], list[dict[str, object]], list[dict[str, object]]]:
    """Run all Python-host static checks on `definitions`.

    Returns `(blueprints, body_scans, host_problems)`.
    """
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

    problems: list[dict[str, object]] = []
    blueprints: list[dict[str, object]] = []
    body_scans: list[dict[str, object]] = []

    graphs_by_key: dict[tuple[str, int], Graph[Any, Any]] = {}
    for wf in definitions._workflows:
        if isinstance(wf, Graph):
            graphs_by_key[(wf.name, wf.version)] = wf

    for t in definitions._tasks:
        if isinstance(t, Task):
            _check_task_host(cast('Task[Any, Any, Any]', t), problems)
        elif isinstance(t, DatabaseStepTask):
            _check_db_step_host(cast('DatabaseStepTask[Any, Any, Any]', t), problems)

    for wf in definitions._workflows:
        if isinstance(wf, DurableFunction):
            df = cast('DurableFunction[Any, Any, Any]', wf)
            _check_durable_host(df, problems)
            scan, scan_probs = scan_durable_body(df)
            body_scans.append(scan)
            problems.extend(scan_probs)
        elif isinstance(wf, Graph):
            gr = cast('Graph[Any, Any]', wf)
            _check_graph_host_types(gr, problems)
            bps, bp_probs = check_graph_workflow(gr, graphs_by_key)
            blueprints.extend(bps)
            problems.extend(bp_probs)

    for sched in definitions._schedules:
        _check_schedule_host(sched, problems)

    return blueprints, body_scans, problems


def _check_wire_types_for(subject: CheckSubject, types_list: Sequence[tuple[str, object]], problems: list[dict[str, object]]) -> None:
    for label, tp in types_list:
        for sub, detail in check_wire_type(tp, subject=f'{subject}.{label}'):
            problems.append(_problem(CheckProblemCode.TYPE_CANNOT_CROSS_WIRE, subject, f'{sub}: {detail}'))


def _check_run_limit_key(subject: CheckSubject, run_limit: object, input_type: object, problems: list[dict[str, object]]) -> None:
    from horsies._definitions import KeyedRunLimit

    if not isinstance(run_limit, KeyedRunLimit) or run_limit._scope != 'INPUT_FIELD':
        return
    field = run_limit._field or ''
    u = unwrap_type(input_type)
    if isinstance(u, type) and dataclasses.is_dataclass(u):
        names = {f.name for f in dataclasses.fields(u)}
        if field not in names:
            problems.append(
                _problem(
                    CheckProblemCode.RUN_LIMIT_KEY_OF_ANOTHER_INPUT,
                    subject,
                    f'run_limit field {field!r} does not exist on input type {u.__name__}',
                )
            )
    if run_limit._key_fn is not None:
        try:
            hints = typing.get_type_hints(run_limit._key_fn)
            params = list(inspect.signature(run_limit._key_fn).parameters)
            if params and params[0] in hints:
                fn_in = unwrap_type(hints[params[0]])
                if (
                    isinstance(fn_in, type)
                    and isinstance(u, type)
                    and u is not object
                    and fn_in is not object
                    and not issubclass(u, fn_in)
                ):
                    problems.append(
                        _problem(
                            CheckProblemCode.RUN_LIMIT_KEY_OF_ANOTHER_INPUT,
                            subject,
                            f'key function expects {fn_in.__name__}, but definition input is {u.__name__}',
                        )
                    )
        except Exception:
            pass


def _check_end_hooks_host(
    subject: CheckSubject, hooks: Sequence[EndHook], *, is_run_hook: bool, problems: list[dict[str, object]]
) -> None:
    from horsies._context import RunEndHookInput, StepEndHookInput

    expected_origin = RunEndHookInput if is_run_hook else StepEndHookInput
    for hook in hooks:
        target_in = unwrap_type(getattr(hook._target, '_input_type', object))
        if target_in is object or target_in is Any:
            continue
        origin = get_origin(target_in)
        if target_in is not expected_origin and origin is not expected_origin:
            problems.append(
                _problem(
                    CheckProblemCode.END_HOOK_INPUT_TYPE_MISMATCH,
                    subject,
                    f'end hook target {hook._target.name!r} expects {target_in!r}, not {expected_origin.__name__}',
                )
            )


def _check_task_host(task: Task[Any, Any, Any], problems: list[dict[str, object]]) -> None:
    subject = CheckSubject('TASK', name=task.name)
    _check_wire_types_for(
        subject,
        [
            ('input', task._input_type),
            ('output', task._ok_type),
            ('error', task._err_type),
            *((f'published:{p.name}', p._value_type) for p in task._published),
        ],
        problems,
    )
    _check_run_limit_key(subject, task._run_limit, task._input_type, problems)


def _check_db_step_host(task: DatabaseStepTask[Any, Any, Any], problems: list[dict[str, object]]) -> None:
    subject = CheckSubject('TASK', name=task.name)
    _check_wire_types_for(
        subject,
        [('input', task._input_type), ('output', task._ok_type), ('error', task._err_type)],
        problems,
    )


def _check_durable_host(wf: DurableFunction[Any, Any, Any], problems: list[dict[str, object]]) -> None:
    subject = _workflow_subject(wf.name, wf.version)
    _check_wire_types_for(
        subject,
        [
            ('input', wf._input_type),
            ('output', wf._ok_type),
            ('error', wf._err_type),
            *((f'published:{p.name}', p._value_type) for p in wf._published),
            *((f'signal:{s.__name__}', s) for s in wf._signals),
        ],
        problems,
    )
    _check_run_limit_key(subject, wf._run_limit, wf._input_type, problems)
    _check_end_hooks_host(subject, wf._end_hooks, is_run_hook=True, problems=problems)


def _check_graph_host_types(wf: Graph[Any, Any], problems: list[dict[str, object]]) -> None:
    subject = _workflow_subject(wf.name, wf.version)
    _check_wire_types_for(
        subject,
        [
            ('input', wf._input_type),
            ('output', wf._ok_type),
            *((f'published:{p.name}', p._value_type) for p in wf._published),
            *((f'signal:{s.__name__}', s) for s in wf._signals),
        ],
        problems,
    )
    _check_run_limit_key(subject, wf._run_limit, wf._input_type, problems)
    _check_end_hooks_host(subject, wf._end_hooks, is_run_hook=True, problems=problems)


def _check_schedule_host(sched: Schedule, problems: list[dict[str, object]]) -> None:
    subject = CheckSubject('SCHEDULE', name=sched._name)
    try:
        raw = encode_value(sched._input)
        decode_bytes(raw, sched._target._input_type)
    except (CodecError, ValueError, TypeError) as err:
        problems.append(
            _problem(
                CheckProblemCode.SCHEDULE_INPUT_DOES_NOT_FIT,
                subject,
                f'schedule input does not fit target {sched._target.name!r}: {err}',
            )
        )


# --- Findings that the core does not know yet (the check-contracts package adds the codes)


def _client_only_problem(code_name: str, severity: str, subject: str, detail: str) -> dict[str, str]:
    from horsies._reasons import CheckProblemCode as PublicCheckProblemCode

    return {'code': PublicCheckProblemCode[code_name].value, 'severity': severity, 'subject': subject, 'detail': detail}


def scan_body_readable(function: Callable[..., Any], subject: str) -> list[dict[str, str]]:
    """`BODY_SOURCE_NOT_AVAILABLE` and `BODY_SCAN_BOUND_REACHED`: a body (or a graph builder) that the check cannot
    read is a finding (the stubs: a finding never refuses `create`); the check says what it did not scan."""
    match read_body(function):
        case BodyParsed():
            return []
        case BodySourceNotAvailable(cause=cause):
            return [_client_only_problem('BODY_SOURCE_NOT_AVAILABLE', 'FINDING', subject, f'the body cannot be read: {cause}')]
        case BodyScanBoundReached(bound=bound, detail=detail):
            return [_client_only_problem('BODY_SCAN_BOUND_REACHED', 'FINDING', subject, f'{bound}: {detail}')]


def scan_declared_errors_final(
    error_map: Mapping[str, type], subject: str
) -> list[dict[str, str]]:
    """`DECLARED_ERROR_IS_FINAL`: a declared error class marked `@final`. horsies gives the body an instance of a
    hidden subclass, to see whether the code looked at it; a final class has no subclass."""
    return [
        _client_only_problem(
            'DECLARED_ERROR_IS_FINAL',
            'PROBLEM',
            subject,
            f'declared error {error_class.__name__} (code {code}) is marked final; remove `@final`',
        )
        for code, error_class in sorted(error_map.items())
        if getattr(error_class, '__final__', False) is True
    ]


def scan_cancel_grace_on_blocking_shared_task(task: Task[Any, Any, Any]) -> list[dict[str, str]]:
    """`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`: a shared task with a `def` body takes no `cancel_grace`: a thread seat
    cannot be cancelled."""
    from horsies._definitions import ExecutionKind

    execution = task._execution
    if execution.kind is ExecutionKind.SHARED_THREAD and execution._cancel_grace is not None:
        return [
            _client_only_problem(
                'CANCEL_GRACE_ON_BLOCKING_SHARED_TASK',
                'PROBLEM',
                f'task:{task.name}',
                'a shared task with a `def` body runs on a thread seat that cannot be cancelled; remove `cancel_grace`',
            )
        ]
    return []


def scan_graph_check_inputs_encode(graph: Graph[Any, Any]) -> list[dict[str, str]]:
    """`GRAPH_CHECK_INPUT_DOES_NOT_ENCODE`: a check input that is not a wire value. Its own code: it is not a builder
    that raised."""
    subject = f'workflow:{graph.name}:v{graph.version}'
    findings: list[dict[str, str]] = []
    for index, check_input in enumerate(graph._check_inputs):
        try:
            _ = encode_value(check_input)
        except (HorsiesDefect, CodecError) as exc:
            cause = exc.cause if isinstance(exc, HorsiesDefect) else str(exc)
            findings.append(
                _client_only_problem(
                    'GRAPH_CHECK_INPUT_DOES_NOT_ENCODE', 'PROBLEM', f'{subject}:check_input[{index}]', cause
                )
            )
    return findings


def client_only_findings(definitions: Definitions) -> list[dict[str, str]]:
    """The findings of the codes that only the client knows until the core catalog has them: `check` adds them after
    the answer of the core.

    WAITS FOR the check-contracts core package: it adds `OUTCOME_DISCARDED_WITHOUT_IGNORE`, `DECLARED_ERROR_IS_FINAL`
    and `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK` as client codes (a client may then pass these as host problems to the
    core, and this function goes into `check_definitions_host`). `BODY_SOURCE_NOT_AVAILABLE`,
    `BODY_SCAN_BOUND_REACHED` and `GRAPH_CHECK_INPUT_DOES_NOT_ENCODE` come with the same package (they are on its branch).
    """
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

    findings: list[dict[str, str]] = []
    for task in definitions._tasks:
        if isinstance(task, Task):
            typed_task = cast('Task[Any, Any, Any]', task)
            subject = f'task:{typed_task.name}'
            findings.extend(scan_discarded_outcomes(typed_task._body, subject))
            findings.extend(scan_declared_errors_final(typed_task._error_map, subject))
            findings.extend(scan_cancel_grace_on_blocking_shared_task(typed_task))
        elif isinstance(task, DatabaseStepTask):
            typed_step = cast('DatabaseStepTask[Any, Any, Any]', task)
            subject = f'task:{typed_step.name}'
            findings.extend(scan_discarded_outcomes(typed_step._body, subject))
            findings.extend(scan_declared_errors_final(typed_step._error_map, subject))
    for workflow in definitions._workflows:
        subject = f'workflow:{workflow.name}:v{workflow.version}'
        if isinstance(workflow, DurableFunction):
            durable = cast('DurableFunction[Any, Any, Any]', workflow)
            findings.extend(scan_declared_errors_final(durable._error_map, subject))
            findings.extend(scan_body_readable(durable._body, subject))
            findings.extend(scan_discarded_outcomes(durable._body, subject))
        elif isinstance(workflow, Graph):
            graph = cast('Graph[Any, Any]', workflow)
            findings.extend(scan_body_readable(graph._builder, subject))
            findings.extend(scan_graph_check_inputs_encode(graph))
    return findings
