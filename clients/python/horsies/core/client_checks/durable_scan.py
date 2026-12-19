"""The body scan of a durable function: forbidden forms, and the steps, children and sends that the body names.

The scan reads the syntax tree of the body with an explicit stack (no recursion on the depth of the tree) and finds a
call or a member by the identity of its head name (`names.canonical_path`). The lists of forms are floors: a form that
is on a list is found, written how it may.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import inspect
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Final, Literal, TypedDict

from horsies._catalog.catalog import CheckProblemCode
from horsies.core.client_checks.body_read import parse_function_tree
from horsies.core.client_checks.names import (
    canonical_path,
    dotted_name,
    matching_text,
    names_bound_in,
    resolve_dotted_name,
)
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject

if TYPE_CHECKING:
    from horsies._definitions import DurableFunction

_MAX_HELPER_SCAN_DEPTH: Final[int] = 8
"""How many plain functions deep the body scan follows a function that is given the context of the body."""
_INPUT_POSITION: Final[int] = 1
"""The position of the run input: the second parameter of a durable body (the first is its context) and the second
argument of a child call (the first is the workflow)."""

CLOCK_CALLS: Final[frozenset[str]] = frozenset(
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
        'datetime.datetime.now',
        'datetime.datetime.utcnow',
        'datetime.datetime.today',
        'datetime.date.today',
    }
)
_RANDOM_PREFIXES: Final[tuple[str, ...]] = ('random.', 'secrets.', 'os.urandom')
_RANDOM_EXACT: Final[frozenset[str]] = frozenset(
    {'uuid.uuid1', 'uuid.uuid4', 'uuid4', 'uuid1', 'urandom', 'posix.urandom'}
)
_ENV_NAMES: Final[frozenset[str]] = frozenset({'os.environ', 'os.getenv', 'getenv'})
_FILE_CALLS: Final[frozenset[str]] = frozenset(
    {'open', '_io.open', 'io.open', 'builtins.open', 'os.listdir', 'os.scandir', 'os.remove', 'os.unlink', 'os.mkdir', 'os.makedirs'}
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
        'asyncio.tasks.create_task',
        'asyncio.tasks.gather',
        'asyncio.tasks.wait',
        'asyncio.tasks.wait_for',
        'asyncio.tasks.sleep',
        'asyncio.tasks.ensure_future',
        'threading.Thread',
        'concurrent.futures.ThreadPoolExecutor',
        'concurrent.futures.ProcessPoolExecutor',
        'concurrent.futures.thread.ThreadPoolExecutor',
        'concurrent.futures.process.ProcessPoolExecutor',
    }
)


class DurableBodyScan(TypedDict):
    """What the scan of one durable body found, as the bridge takes it."""

    workflow_name: str
    version: int
    body_kind: Literal['ASYNC', 'BLOCKING']
    step_calls: list[dict[str, str]]
    observed_calls: list[dict[str, str]]
    sent_calls: list[dict[str, str]]
    inline_step_tasks: list[str]
    unresolved_calls: list[str]


def scan_durable_body(
    wf: DurableFunction[Any, Any, Any],
) -> tuple[DurableBodyScan, list[HostProblem]]:
    """Scan a durable function body AST for forbidden operations and collect `DurableBodyScan` data."""
    subject = workflow_subject(wf.name, wf.version)
    problems: list[HostProblem] = []
    step_calls: list[dict[str, str]] = []
    observed_calls: list[dict[str, str]] = []
    sent_calls: list[dict[str, str]] = []
    inline_step_tasks: list[str] = []
    unresolved_calls: list[str] = []
    fn_ast = parse_function_tree(wf._body)
    if fn_ast is None:
        unresolved_calls.append(UNREADABLE_BODY)
    else:
        _DurableBodyScanner(
            wf=wf,
            subject=subject,
            problems=problems,
            step_calls=step_calls,
            observed_calls=observed_calls,
            sent_calls=sent_calls,
            inline_step_tasks=inline_step_tasks,
            unresolved_calls=unresolved_calls,
            function_tree=fn_ast,
        ).scan(fn_ast)
    scan_dict: DurableBodyScan = {
        'workflow_name': wf.name,
        'version': wf.version,
        'body_kind': 'ASYNC' if wf._is_async else 'BLOCKING',
        'step_calls': step_calls,
        'observed_calls': observed_calls,
        'sent_calls': sent_calls,
        'inline_step_tasks': inline_step_tasks,
        'unresolved_calls': unresolved_calls,
    }
    return scan_dict, problems


UNRESOLVED_STEP: Final[str] = 'TASK'
"""An entry of `unresolved_calls`: a step call whose task the scan cannot name. It lists every task."""

UNRESOLVED_CHILD: Final[str] = 'WORKFLOW'
"""An entry of `unresolved_calls`: a child call whose workflow the scan cannot name. It lists every other workflow."""

UNREADABLE_BODY: Final[str] = 'ALL'
"""An entry of `unresolved_calls`: a body that the scan cannot read, or a context that goes to code that the scan cannot
follow. It lists every definition."""

_STEP_METHODS: Final[frozenset[str]] = frozenset({'run_step', 'start_step', 'run_inline_step', 'run_database_step'})
_CHILD_METHODS: Final[frozenset[str]] = frozenset({'run_child', 'start_child'})

type _Pending = tuple[ast.AST, bool]
"""A node to visit, and whether it lies inside the compute function of a `record(...)` call."""


class _DurableBodyScanner:
    """One scan of one function of a durable body (the body, or a plain function that is given its context)."""

    def __init__(
        self,
        *,
        wf: DurableFunction[Any, Any, Any],
        subject: HostSubject,
        problems: list[HostProblem],
        step_calls: list[dict[str, str]],
        observed_calls: list[dict[str, str]],
        sent_calls: list[dict[str, str]],
        inline_step_tasks: list[str],
        unresolved_calls: list[str],
        function_tree: ast.AST,
        function: Callable[..., object] | None = None,
        depth: int = 0,
        visited: set[int] | None = None,
    ) -> None:
        self._wf = wf
        self._function: Callable[..., object] = function if function is not None else wf._body
        self._depth = depth
        self._visited: set[int] = visited if visited is not None else {id(self._function)}
        self._subject = subject
        self._problems = problems
        self._step_calls = step_calls
        self._observed_calls = observed_calls
        self._sent_calls = sent_calls
        self._inline_step_tasks = inline_step_tasks
        self._unresolved_calls = unresolved_calls
        self._ctx_param = self._find_ctx_param()
        self._local_names = names_bound_in(function_tree)
        self._fixed_input_name = self._find_fixed_input_name(function_tree)

    def _find_ctx_param(self) -> str | None:
        """The name of the first parameter, or `None` when the function has none or its signature cannot be read."""
        try:
            params = list(inspect.signature(self._function).parameters)
        # kein-slop: ignore[no-swallowed-failure] -- `None` is the named state "no readable first parameter": a builtin or extension function has no signature
        except (TypeError, ValueError):
            return None
        return params[0] if params else None

    def _find_fixed_input_name(self, function_tree: ast.AST) -> str | None:
        """The name of the input parameter of the durable body when the body never binds that name again: a child call
        that passes this name passes the input of this run unchanged. `None` for a helper function (its parameters are
        not the input of the run), a body with no input parameter, or a body that binds the name again."""
        if self._depth != 0:
            return None
        try:
            params = list(inspect.signature(self._function).parameters)
        # kein-slop: ignore[no-swallowed-failure] -- `None` is the named state "no readable input parameter": a builtin or extension function has no signature
        except (TypeError, ValueError):
            return None
        if len(params) <= _INPUT_POSITION:
            return None
        input_name = params[_INPUT_POSITION]
        for node in ast.walk(function_tree):
            match node:
                case ast.Name(id=name, ctx=ast.Store() | ast.Del()) if name == input_name:
                    return None
                case _:
                    pass
        return input_name

    def _passes_fixed_input(self, node: ast.Call) -> bool:
        """`True` when the input argument of a child call is the input of this run, unchanged."""
        if self._fixed_input_name is None or len(node.args) <= _INPUT_POSITION:
            return False
        input_argument = node.args[_INPUT_POSITION]
        return isinstance(input_argument, ast.Name) and input_argument.id == self._fixed_input_name

    def _path_text(self, dotted: str) -> str | None:
        """The text of a path to match against the lists: by identity, or `None` for a name that the body binds."""
        return matching_text(canonical_path(dotted, self._function, self._local_names))

    def scan(self, root: ast.AST) -> None:
        """Visits `root` and everything below it, in source order, with an explicit stack."""
        pending: list[_Pending] = [(root, False)]
        while pending:
            node, in_record = pending.pop()
            children = self._visit(node, in_record)
            pending.extend(reversed(children))

    def _visit(self, node: ast.AST, in_record: bool) -> list[_Pending]:
        """Checks one node. Gives the nodes to visit next (the children, unless a form says otherwise)."""
        match node:
            case ast.ExceptHandler():
                self._check_except_handler(node)
            case ast.For(iter=iterated) | ast.comprehension(iter=iterated):
                self._check_unordered_iteration(iterated)
            case ast.Attribute():
                self._check_environment_member(node, in_record)
            case ast.Call():
                return self._visit_call(node, in_record)
            case _:
                pass
        return [(child, in_record) for child in ast.iter_child_nodes(node)]

    def _check_except_handler(self, node: ast.ExceptHandler) -> None:
        if node.type is None:
            self._add(CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND, 'bare except: in durable body would swallow suspension')
            return
        caught = node.type.elts if isinstance(node.type, ast.Tuple) else [node.type]
        for member in caught:
            if isinstance(member, ast.Name) and member.id == 'BaseException' and member.id not in self._local_names:
                self._add(
                    CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND,
                    'except BaseException: in durable body would swallow suspension',
                )
                return

    def _check_unordered_iteration(self, iterated: ast.AST) -> None:
        if isinstance(iterated, ast.Set):
            self._add(
                CheckProblemCode.DURABLE_BODY_UNORDERED_ITERATION,
                'iterating over a set literal in a durable body is non-deterministic',
            )
        elif isinstance(iterated, ast.Call) and dotted_name(iterated.func) == 'set' and 'set' not in self._local_names:
            self._add(
                CheckProblemCode.DURABLE_BODY_UNORDERED_ITERATION,
                'iterating over set(...) in a durable body is non-deterministic',
            )

    def _check_environment_member(self, node: ast.Attribute, in_record: bool) -> None:
        dotted = dotted_name(node)
        if dotted is None or in_record:
            return
        text = self._path_text(dotted)
        if text in _ENV_NAMES:
            self._add(CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT, f'durable body reads environment via {text}')

    def _add(self, code: CheckProblemCode, detail: str) -> None:
        self._problems.append(host_problem(code, self._subject, detail))

    def _visit_call(self, node: ast.Call, in_record: bool) -> list[_Pending]:
        dotted = dotted_name(node.func)
        if dotted is not None:
            self._check_call_name(node, dotted, in_record)
        elif isinstance(node.func, ast.Attribute) and node.func.attr in _FILE_METHODS:
            text = f'{self._receiver_text(node.func.value)}.{node.func.attr}'
            if in_record:
                self._add(CheckProblemCode.RECORD_FUNCTION_DOES_IO, f'record() performs I/O via {text}')
            else:
                self._add(CheckProblemCode.DURABLE_BODY_READS_FILE, f'durable body accesses files via {text}')
        if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name):
            if node.func.value.id == self._ctx_param:
                if in_record:
                    self._add(
                        CheckProblemCode.RECORD_FUNCTION_CALLS_HORSIES,
                        f'record() function calls {self._ctx_param}.{node.func.attr}',
                    )
                else:
                    self._inspect_ctx_call(node, node.func.attr)
                    if node.func.attr == 'record' and node.args:
                        return [(node.args[0], True)]
        elif not in_record:
            self._follow_helper(node, dotted)
        return [(child, in_record) for child in ast.iter_child_nodes(node)]

    def _follow_helper(self, node: ast.Call, dotted: str | None) -> None:
        """A plain function that the body gives its context runs inside the body: its steps are steps of the workflow.

        The callee is found by identity (`dotted` resolves through the closure and the globals of the function that
        calls it). A callee that is no plain function, or has no readable source, or lies deeper than the bound, adds
        nothing: the scan is exact for what it finds, and a step that it cannot see goes in `waits_on`.
        """
        position = next(
            (i for i, arg in enumerate(node.args) if isinstance(arg, ast.Name) and arg.id == self._ctx_param), None
        )
        passes_by_keyword = any(
            isinstance(keyword.value, ast.Name) and keyword.value.id == self._ctx_param for keyword in node.keywords
        )
        callee = resolve_dotted_name(dotted, self._function)
        if not inspect.isfunction(callee):
            if position is not None or passes_by_keyword:
                self._unresolved_calls.append(UNREADABLE_BODY)
            return
        if id(callee) in self._visited:
            return
        if position is None:
            if passes_by_keyword:
                self._unresolved_calls.append(UNREADABLE_BODY)
            return
        if self._depth >= _MAX_HELPER_SCAN_DEPTH:
            self._unresolved_calls.append(UNREADABLE_BODY)
            return
        callee_ast = parse_function_tree(callee)
        parameters = list(inspect.signature(callee).parameters)
        if callee_ast is None or position >= len(parameters):
            self._unresolved_calls.append(UNREADABLE_BODY)
            return
        self._visited.add(id(callee))
        child = _DurableBodyScanner(
            wf=self._wf,
            subject=self._subject,
            problems=self._problems,
            step_calls=self._step_calls,
            observed_calls=self._observed_calls,
            sent_calls=self._sent_calls,
            inline_step_tasks=self._inline_step_tasks,
            unresolved_calls=self._unresolved_calls,
            function_tree=callee_ast,
            function=callee,
            depth=self._depth + 1,
            visited=self._visited,
        )
        child._ctx_param = parameters[position]
        child.scan(callee_ast)

    def _check_call_name(self, node: ast.Call, dotted: str, in_record: bool) -> None:
        text = self._path_text(dotted)
        if text is None:
            return
        if in_record:
            self._check_call_in_record(text)
            return
        if text in CLOCK_CALLS:
            self._add(CheckProblemCode.DURABLE_BODY_READS_CLOCK, f'durable body calls {text}')
        elif text in _RANDOM_EXACT or text.startswith(_RANDOM_PREFIXES):
            self._add(CheckProblemCode.DURABLE_BODY_READS_RANDOMNESS, f'durable body calls {text}')
        elif text in _ENV_NAMES:
            self._add(CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT, f'durable body calls {text}')
        elif text in _FILE_CALLS or (
            isinstance(node.func, ast.Attribute) and node.func.attr in _FILE_METHODS and dotted.endswith(f'.{node.func.attr}')
        ):
            self._add(CheckProblemCode.DURABLE_BODY_READS_FILE, f'durable body accesses files via {text}')
        elif text.startswith(_NETWORK_PREFIXES):
            self._add(CheckProblemCode.DURABLE_BODY_CALLS_NETWORK, f'durable body calls network {text}')
        elif text.startswith(_DB_PREFIXES):
            self._add(CheckProblemCode.DURABLE_BODY_CALLS_DATABASE, f'durable body calls database {text}')
        elif text in _CONCURRENCY_CALLS:
            self._add(CheckProblemCode.DURABLE_BODY_CONCURRENCY_PRIMITIVE, f'durable body calls concurrency primitive {text}')

    def _receiver_text(self, receiver: ast.AST) -> str:
        dotted = dotted_name(receiver.func) if isinstance(receiver, ast.Call) else dotted_name(receiver)
        if dotted is None:
            return ast.unparse(receiver)
        return self._path_text(dotted) or dotted

    def _check_call_in_record(self, text: str) -> None:
        if text.startswith('horsies.'):
            self._add(CheckProblemCode.RECORD_FUNCTION_CALLS_HORSIES, f'record() calls {text}')
        if text in _FILE_CALLS or text.startswith(_NETWORK_PREFIXES) or text.startswith(_DB_PREFIXES):
            self._add(CheckProblemCode.RECORD_FUNCTION_DOES_IO, f'record() performs I/O via {text}')

    def _inspect_ctx_call(self, node: ast.Call, method: str) -> None:
        from horsies._definitions import AnyTask, AnyWorkflow, DurableFunction, Patch

        if not node.args:
            if method in _STEP_METHODS:
                self._unresolved_calls.append(UNRESOLVED_STEP)
            elif method in _CHILD_METHODS:
                self._unresolved_calls.append(UNRESOLVED_CHILD)
            return
        first_name = dotted_name(node.args[0])
        resolved = resolve_dotted_name(first_name, self._function)
        if method in ('run_step', 'start_step', 'run_inline_step', 'run_database_step') and isinstance(resolved, AnyTask):
            self._step_calls.append({'kind': 'TASK', 'name': resolved.name})
            if method == 'run_inline_step':
                self._inline_step_tasks.append(resolved.name)
        elif method in _STEP_METHODS:
            self._unresolved_calls.append(UNRESOLVED_STEP)
        elif method in ('run_child', 'start_child') and isinstance(resolved, AnyWorkflow):
            self._step_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
            if (
                resolved.name == self._wf.name
                and resolved.version == self._wf.version
                and self._passes_fixed_input(node)
            ):
                self._problems.append(
                    host_problem(
                        CheckProblemCode.CHILD_NESTING_CANNOT_END,
                        self._subject,
                        f'{resolved.name} version {resolved.version} runs itself as a child with the input of its own '
                        'run: the nesting repeats without end; give the child a computed input, or end the nesting',
                    )
                )
        elif method in _CHILD_METHODS:
            self._unresolved_calls.append(UNRESOLVED_CHILD)
        elif method == 'send' and isinstance(resolved, AnyTask):
            self._sent_calls.append({'kind': 'TASK', 'name': resolved.name})
        elif method in ('start', 'signal_or_start') and isinstance(resolved, AnyWorkflow):
            self._sent_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
        elif method == 'patch_applies' and isinstance(resolved, Patch):
            if resolved not in self._wf._patches:
                self._problems.append(
                    host_problem(
                        CheckProblemCode.PATCH_NOT_DECLARED,
                        self._subject,
                        f'patch {resolved._name!r} is not listed in patches=',
                    )
                )
        elif method == 'new_segment' and isinstance(resolved, DurableFunction):
            if resolved.name != self._wf.name:
                self._problems.append(
                    host_problem(
                        CheckProblemCode.NEW_SEGMENT_OF_ANOTHER_WORKFLOW,
                        self._subject,
                        f'new_segment targets workflow {resolved.name!r}, expected {self._wf.name!r}',
                    )
                )
