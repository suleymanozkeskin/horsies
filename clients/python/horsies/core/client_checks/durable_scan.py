"""The body scan of a durable function: forbidden forms, and the steps, children and sends that the body names.

The scan reads the syntax tree of the body with an explicit stack (no recursion on the depth of the tree) and finds a
call or a member by the object that its path names (`names.names_of_path`). The lists of forms are floors (`listed_paths`
reads them from the rule table): a form that is on a list is found, written how it may.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import inspect
import types
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Final, Literal, TypedDict

from horsies._catalog.catalog import CheckProblemCode
from horsies.core.client_checks.body_read import parse_function_tree
from horsies.core.client_checks.listed_paths import listed_paths
from horsies.core.client_checks.names import dotted_name, is_of_type, names_bound_in, names_of_path, resolve_dotted_name
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject

if TYPE_CHECKING:
    from horsies._definitions import DurableFunction


_FILE_METHODS: Final[frozenset[str]] = frozenset({'read_text', 'read_bytes', 'write_text', 'write_bytes', 'open'})

_LISTED_CALLS: Final[tuple[tuple[CheckProblemCode, str], ...]] = (
    (CheckProblemCode.DURABLE_BODY_READS_CLOCK, 'durable body calls'),
    (CheckProblemCode.DURABLE_BODY_READS_RANDOMNESS, 'durable body calls'),
    (CheckProblemCode.DURABLE_BODY_READS_FILE, 'durable body accesses files via'),
    (CheckProblemCode.DURABLE_BODY_CALLS_NETWORK, 'durable body calls network'),
    (CheckProblemCode.DURABLE_BODY_CALLS_DATABASE, 'durable body calls database'),
    (CheckProblemCode.DURABLE_BODY_CONCURRENCY_PRIMITIVE, 'durable body calls concurrency primitive'),
)
"""The rules for a call of a durable body, with the words of their problems. The first rule that lists a call reports it."""

_LISTED_CALLS_IN_RECORD: Final[tuple[tuple[CheckProblemCode, str], ...]] = (
    (CheckProblemCode.RECORD_FUNCTION_CALLS_HORSIES, 'record() calls'),
    (CheckProblemCode.RECORD_FUNCTION_DOES_IO, 'record() performs I/O via'),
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
    if unresolved_calls and not wf._waits_on:
        kinds = ', '.join(sorted(set(unresolved_calls)))
        problems.append(
            host_problem(
                CheckProblemCode.WAIT_TARGETS_NOT_DECLARED,
                subject,
                f'the body has unresolved step or child targets ({kinds}) and declares no waits_on; '
                'name every target directly at its call site or list the possible targets in waits_on',
            )
        )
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
"""An entry of `unresolved_calls`: a step call whose task the scan cannot name."""

UNRESOLVED_CHILD: Final[str] = 'WORKFLOW'
"""An entry of `unresolved_calls`: a child call whose workflow the scan cannot name."""

UNREADABLE_BODY: Final[str] = 'ALL'
"""An entry of `unresolved_calls`: a body that the scan cannot read, or a context that goes to code that the scan cannot
follow."""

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
        visited: set[int] | None = None,
        helper_queue: list[tuple[_DurableBodyScanner, ast.AST]] | None = None,
    ) -> None:
        self._wf = wf
        self._function: Callable[..., object] = function if function is not None else wf._body
        self._visited: set[int] = visited if visited is not None else {id(self._function)}
        self._helper_queue: list[tuple[_DurableBodyScanner, ast.AST]] = helper_queue if helper_queue is not None else []
        self._subject = subject
        self._problems = problems
        self._step_calls = step_calls
        self._observed_calls = observed_calls
        self._sent_calls = sent_calls
        self._inline_step_tasks = inline_step_tasks
        self._unresolved_calls = unresolved_calls
        self._ctx_param = self._find_ctx_param()
        self._local_names = names_bound_in(function_tree)
        self._names_by_path: dict[str, tuple[str, ...]] = {}

    def _find_ctx_param(self) -> str | None:
        """The name of the first parameter, or `None` when the function has none or its signature cannot be read."""
        try:
            params = list(inspect.signature(self._function).parameters)
        # kein-slop: ignore[no-swallowed-failure] -- `None` is the named state "no readable first parameter": a builtin or extension function has no signature
        except (TypeError, ValueError):
            return None
        return params[0] if params else None

    def _names_of(self, dotted: str) -> tuple[str, ...]:
        """The names of a written path for the lists. A body writes one path many times: each path is resolved once."""
        if dotted not in self._names_by_path:
            self._names_by_path[dotted] = names_of_path(dotted, self._function, self._local_names)
        return self._names_by_path[dotted]

    def scan(self, root: ast.AST) -> None:
        """Visits `root`, every helper that it gives the context to, and everything below them, in source order, with
        explicit stacks: a function is visited once, and no recursion follows the depth of the tree or of the helpers."""
        pending_scanners: list[tuple[_DurableBodyScanner, ast.AST]] = [(self, root)]
        while pending_scanners:
            scanner, tree_root = pending_scanners.pop()
            scanner._scan_tree(tree_root)
            pending_scanners.extend(scanner._helper_queue)
            scanner._helper_queue.clear()

    def _scan_tree(self, root: ast.AST) -> None:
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
            case ast.Attribute() | ast.Name(ctx=ast.Load()):
                self._check_environment_read(node, in_record)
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
        if any(self._is_base_exception(member) for member in caught):
            self._add(
                CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND,
                'except BaseException: in durable body would swallow suspension',
            )

    def _is_base_exception(self, node: ast.AST) -> bool:
        return isinstance(node, ast.Name) and node.id == 'BaseException' and node.id not in self._local_names

    def _check_unordered_iteration(self, iterated: ast.AST) -> None:
        called = dotted_name(iterated.func) if isinstance(iterated, ast.Call) else None
        if isinstance(iterated, ast.Set):
            form = 'a set literal'
        elif isinstance(iterated, ast.SetComp):
            form = 'a set comprehension'
        elif called in ('set', 'frozenset') and called not in self._local_names:
            form = f'{called}(...)'
        else:
            return
        self._add(
            CheckProblemCode.DURABLE_BODY_UNORDERED_ITERATION,
            f'iterating over {form} in a durable body is non-deterministic',
        )

    def _check_environment_read(self, node: ast.Attribute | ast.Name, in_record: bool) -> None:
        dotted = dotted_name(node)
        if dotted is None or in_record:
            return
        found = listed_paths(CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT).first_of(self._names_of(dotted))
        if found is not None:
            self._add(CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT, f'durable body reads environment via {found}')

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
        calls it). Each function is visited once (`_visited`), so a cycle ends; there is no depth limit. A callee that
        is no plain function or has no readable source adds nothing: the scan is exact for what it finds, and a step
        that it cannot see goes in `waits_on`.
        """
        position = next(
            (i for i, arg in enumerate(node.args) if isinstance(arg, ast.Name) and arg.id == self._ctx_param), None
        )
        passes_by_keyword = any(
            isinstance(keyword.value, ast.Name) and keyword.value.id == self._ctx_param for keyword in node.keywords
        )
        callee = resolve_dotted_name(dotted, self._function)
        if not is_of_type(callee, types.FunctionType):
            if position is not None or passes_by_keyword:
                self._unresolved_calls.append(UNREADABLE_BODY)
            return
        if id(callee) in self._visited:
            return
        if position is None:
            if passes_by_keyword:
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
            visited=self._visited,
            helper_queue=self._helper_queue,
        )
        child._ctx_param = parameters[position]
        self._helper_queue.append((child, callee_ast))

    def _check_call_name(self, node: ast.Call, dotted: str, in_record: bool) -> None:
        names = self._names_of(dotted)
        for code, words in _LISTED_CALLS_IN_RECORD if in_record else ():
            found = listed_paths(code).first_of(names)
            if found is not None:
                self._add(code, f'{words} {found}')
        if in_record or not names:
            return
        if 'contextlib.suppress' in names and any(self._is_base_exception(argument) for argument in node.args):
            self._add(
                CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND,
                'contextlib.suppress(BaseException) in durable body would swallow suspension',
            )
        is_file_method = isinstance(node.func, ast.Attribute) and node.func.attr in _FILE_METHODS
        for code, words in _LISTED_CALLS:
            found = listed_paths(code).first_of(names)
            if found is None and is_file_method and code is CheckProblemCode.DURABLE_BODY_READS_FILE:
                found = names[0]
            if found is not None:
                self._add(code, f'{words} {found}')
                return

    def _receiver_text(self, receiver: ast.AST) -> str:
        dotted = dotted_name(receiver.func) if isinstance(receiver, ast.Call) else dotted_name(receiver)
        if dotted is None:
            return ast.unparse(receiver)
        names = self._names_of(dotted)
        return names[0] if names else dotted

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
        if method in ('run_step', 'start_step', 'run_inline_step', 'run_database_step') and is_of_type(resolved, AnyTask):
            self._step_calls.append({'kind': 'TASK', 'name': resolved.name})
            if method == 'run_inline_step':
                self._inline_step_tasks.append(resolved.name)
        elif method in _STEP_METHODS:
            self._unresolved_calls.append(UNRESOLVED_STEP)
        elif method in ('run_child', 'start_child') and is_of_type(resolved, AnyWorkflow):
            self._step_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
        elif method in _CHILD_METHODS:
            self._unresolved_calls.append(UNRESOLVED_CHILD)
        elif method == 'send' and is_of_type(resolved, AnyTask):
            self._sent_calls.append({'kind': 'TASK', 'name': resolved.name})
        elif method in ('start', 'signal_or_start') and is_of_type(resolved, AnyWorkflow):
            self._sent_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
        elif method == 'patch_applies' and is_of_type(resolved, Patch):
            if resolved not in self._wf._patches:
                self._problems.append(
                    host_problem(
                        CheckProblemCode.PATCH_NOT_DECLARED,
                        self._subject,
                        f'patch {resolved._name!r} is not listed in patches=',
                    )
                )
        elif method == 'new_segment' and is_of_type(resolved, DurableFunction):
            if resolved.name != self._wf.name:
                self._problems.append(
                    host_problem(
                        CheckProblemCode.NEW_SEGMENT_OF_ANOTHER_WORKFLOW,
                        self._subject,
                        f'new_segment targets workflow {resolved.name!r}, expected {self._wf.name!r}',
                    )
                )
