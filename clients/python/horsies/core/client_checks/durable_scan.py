"""The body scan of a durable function: forbidden forms, and the steps, children and sends that the body names.

The scan reads the syntax tree of the body with an explicit stack (no recursion on the depth of the tree) and finds a
call or a member by the object that its path names (`names.names_of_path`). The lists of forms are floors (`listed_paths`
reads them from the rule table): a form that is on a list is found, written how it may.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import inspect
import types
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, TypedDict

from horsies._catalog.catalog import CheckProblemCode
from horsies._sites import SourceSite, site_dict, source_site_of
from horsies.core.bridge_dict import BridgeDict
from horsies.core.client_checks.body_read import body_place, parse_function_tree
from horsies.core.client_checks.listed_paths import listed_paths
from horsies.core.client_checks.names import dotted_name, is_of_type, names_bound_in, names_of_path, resolve_dotted_name
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject

if TYPE_CHECKING:
    from horsies._definitions import AnyTask, AnyWorkflow, DurableFunction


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
    """What the scan of one durable body found, as the bridge takes it. Each list of calls has a list of their places."""

    workflow_name: str
    version: int
    body_kind: Literal['ASYNC', 'BLOCKING']
    step_calls: list[dict[str, str]]
    observed_calls: list[dict[str, str]]
    sent_calls: list[dict[str, str]]
    inline_step_tasks: list[str]
    step_call_sites: list[BridgeDict | None]
    observed_call_sites: list[BridgeDict | None]
    sent_call_sites: list[BridgeDict | None]
    inline_step_sites: list[BridgeDict | None]
    unresolved_calls: list[str]


@dataclasses.dataclass(frozen=True, slots=True)
class _ObservedCall:
    """A call of the body that waits on another run or reads it. `target`: the definition of that run, or `None` when the
    call does not write it (a ref out of the input, a run of a step)."""

    text: str
    target: AnyTask | AnyWorkflow | None
    site: SourceSite | None


@dataclasses.dataclass(frozen=True, slots=True)
class _CallPlaces:
    """The place of each entry of the lists of a scan, in the order of the list."""

    step_calls: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])
    sent_calls: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])
    observed_calls: list[_ObservedCall] = dataclasses.field(default_factory=lambda: [])
    inline_steps: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])
    unresolved_calls: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])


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
    places = _CallPlaces()
    fn_ast = parse_function_tree(wf._body)
    if fn_ast is None:
        unresolved_calls.append(UNREADABLE_BODY)
        places.unresolved_calls.append(source_site_of(wf))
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
            places=places,
            function_tree=fn_ast,
        ).scan(fn_ast)
    problems.extend(_undeclared_observed_runs(wf, subject, places.observed_calls))
    if unresolved_calls and not wf._waits_on:
        kinds = ', '.join(sorted(set(unresolved_calls)))
        problems.append(
            host_problem(
                CheckProblemCode.WAIT_TARGETS_NOT_DECLARED,
                subject,
                f'the body has unresolved step or child targets ({kinds}) and declares no waits_on; '
                'name every target directly at its call site or list the possible targets in waits_on',
                places.unresolved_calls[0] or source_site_of(wf),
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
        'step_call_sites': [site_dict(site) for site in places.step_calls],
        'observed_call_sites': [None for _ in observed_calls],
        'sent_call_sites': [site_dict(site) for site in places.sent_calls],
        'inline_step_sites': [site_dict(site) for site in places.inline_steps],
        'unresolved_calls': unresolved_calls,
    }
    return scan_dict, problems


def _undeclared_observed_runs(
    wf: DurableFunction[Any, Any, Any], subject: HostSubject, calls: list[_ObservedCall]
) -> list[HostProblem]:
    """`WAIT_TARGETS_NOT_DECLARED` for each call that observes a run whose definition `waits_on` cannot list: the core
    quarantines a run that observes such a run, also one that the body started itself. A call whose target the scan cannot
    name is a problem only when `waits_on` is empty: another entry may be its definition."""
    from horsies._definitions import AnyTask

    listed = {(is_of_type(target, AnyTask), target.name) for target in wf._waits_on}
    found: list[HostProblem] = []
    for call in calls:
        target = call.target
        if target is None and listed:
            continue
        if target is not None and (is_of_type(target, AnyTask), target.name) in listed:
            continue
        which = 'the definition of the run is not written at the call' if target is None else f'waits_on does not list {target.name!r}'
        detail = f'the body observes another run ({call.text}), and {which}; list its definition in waits_on'
        found.append(host_problem(CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, subject, detail, call.site or source_site_of(wf)))
    return found


UNRESOLVED_STEP: Final[str] = 'TASK'
"""An entry of `unresolved_calls`: a step call whose task the scan cannot name."""

UNRESOLVED_CHILD: Final[str] = 'WORKFLOW'
"""An entry of `unresolved_calls`: a child call whose workflow the scan cannot name."""

UNREADABLE_BODY: Final[str] = 'ALL'
"""An entry of `unresolved_calls`: a body that the scan cannot read, or a context that goes to code that the scan cannot
follow."""

_STEP_METHODS: Final[frozenset[str]] = frozenset({'run_step', 'start_step', 'start_steps', 'run_inline_step', 'run_database_step'})
_CHILD_METHODS: Final[frozenset[str]] = frozenset({'run_child', 'start_child'})

_OBSERVING_METHODS: Final[frozenset[str]] = frozenset({'state', 'published'})
"""The context methods that read another run. The members of `ChangeOf` wait on one."""

_FIRST_PARAMETER: Final[Mapping[str, str]] = {
    **dict.fromkeys(_OBSERVING_METHODS, 'run'),
    **dict.fromkeys((*_STEP_METHODS, 'send', 'send_keyed'), 'task'),
    **dict.fromkeys((*_CHILD_METHODS, 'start', 'start_keyed', 'signal_or_start', 'new_segment'), 'workflow'),
    'patch_applies': 'patch',
    'record': 'compute',
}
"""The context methods whose first argument the scan reads, each with the name of that parameter: a call gives the
argument by its position or by this name."""


def _first_argument(call: ast.Call, method: str) -> ast.expr | None:
    """The argument of the first parameter of the context method, or `None` when the call does not write it (`*args`)."""
    if call.args:
        return call.args[0]
    name = _FIRST_PARAMETER.get(method)
    return next((keyword.value for keyword in call.keywords if name is not None and keyword.arg == name), None)


def _keyword(call: ast.Call, name: str) -> ast.expr | None:
    """The argument that the call gives by the name `name`."""
    return next((keyword.value for keyword in call.keywords if keyword.arg == name), None)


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
        places: _CallPlaces,
        function_tree: ast.AST,
        function: Callable[..., object] | None = None,
        ctx_param: str | None = None,
        visited: set[tuple[int, str | None]] | None = None,
        helper_queue: list[tuple[_DurableBodyScanner, ast.AST]] | None = None,
    ) -> None:
        self._wf = wf
        self._function: Callable[..., object] = function if function is not None else wf._body
        self._ctx_param = ctx_param if ctx_param is not None else self._find_ctx_param()
        # Each function with the parameter that holds the context: a cycle of helpers ends.
        self._visited = visited if visited is not None else {(id(self._function), self._ctx_param)}
        self._helper_queue: list[tuple[_DurableBodyScanner, ast.AST]] = helper_queue if helper_queue is not None else []
        self._subject = subject
        self._problems = problems
        self._step_calls = step_calls
        self._observed_calls = observed_calls
        self._sent_calls = sent_calls
        self._inline_step_tasks = inline_step_tasks
        self._unresolved_calls = unresolved_calls
        self._places = places
        self._source = body_place(self._function)
        self._called_members: set[int] = set()
        self._followed_names: set[int] = set()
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
        """Checks one node. Gives the nodes to visit next (the children, unless a form says otherwise). A `record`
        function may loop over a set: the run records its value. It does not suspend, so it may catch every exception."""
        match node:
            case ast.ExceptHandler() if not in_record:
                self._check_except_handler(node)
            case (ast.For(iter=iterated) | ast.comprehension(iter=iterated)) if not in_record:
                self._check_unordered_iteration(iterated)
            case ast.Assign(targets=[ast.Name(id='_')], value=value):
                discarded = value.elts if isinstance(value, ast.Tuple) else [value]
                self._followed_names.update(id(member) for member in discarded if self._is_context(member))
            case ast.Attribute() | ast.Name(ctx=ast.Load()):
                self._check_environment_read(node, in_record)
                self._check_context_use(node)
            case ast.Call():
                return self._visit_call(node, in_record)
            case _:
                pass
        return [(child, in_record) for child in ast.iter_child_nodes(node)]

    def _is_context(self, node: ast.AST) -> bool:
        return isinstance(node, ast.Name) and node.id == self._ctx_param

    def _check_context_use(self, node: ast.Attribute | ast.Name) -> None:
        """A use of the context that is no method call, no read of a fact and no argument that the scan follows: a step
        that the scan cannot see may exist (`context = ctx`, `run = ctx.run_step`, `{'ctx': ctx}`)."""
        if isinstance(node, ast.Attribute):
            takes_target_method = node.attr in _STEP_METHODS | _CHILD_METHODS and id(node) not in self._called_members
            if self._is_context(node.value) and not takes_target_method:
                self._followed_names.add(id(node.value))
        elif self._is_context(node) and id(node) not in self._followed_names:
            self._add_unresolved(UNREADABLE_BODY, node)

    def _check_except_handler(self, node: ast.ExceptHandler) -> None:
        if node.type is None:
            self._add(CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND, 'bare except: in durable body would swallow suspension', node)
            return
        caught = node.type.elts if isinstance(node.type, ast.Tuple) else [node.type]
        if any(self._is_base_exception(member) for member in caught):
            self._add(
                CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND,
                'except BaseException: in durable body would swallow suspension',
                node,
            )

    def _is_base_exception(self, node: ast.AST) -> bool:
        return isinstance(node, ast.Name) and node.id == 'BaseException' and node.id not in self._local_names

    def _check_unordered_iteration(self, iterated: ast.expr) -> None:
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
            iterated,
        )

    def _check_environment_read(self, node: ast.Attribute | ast.Name, in_record: bool) -> None:
        dotted = dotted_name(node)
        if dotted is None or in_record:
            return
        found = listed_paths(CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT).first_of(self._names_of(dotted))
        if found is not None:
            self._add(CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT, f'durable body reads environment via {found}', node)

    def _site_of(self, node: ast.expr | ast.ExceptHandler) -> SourceSite | None:
        return None if self._source is None else self._source.site_of(node)

    def _add(self, code: CheckProblemCode, detail: str, node: ast.expr | ast.ExceptHandler) -> None:
        self._problems.append(host_problem(code, self._subject, detail, self._site_of(node)))

    def _add_unresolved(self, kind: str, node: ast.expr) -> None:
        self._unresolved_calls.append(kind)
        self._places.unresolved_calls.append(self._site_of(node))

    def _is_change_of(self, node: ast.expr) -> bool:
        """Whether the written path `node` is `horsies.ChangeOf`, whose members wait for a change of another run."""
        from horsies._context import ChangeOf

        return self._object_named(dotted_name(node)) is ChangeOf

    def _add_observed(self, node: ast.Call, text: str, run: ast.expr | None) -> None:
        """Adds a call that observes the run `run`. `task.ref(run_id)` writes the definition of the run."""
        from horsies._definitions import AnyTask, AnyWorkflow

        named = run.func.value if isinstance(run, ast.Call) and isinstance(run.func, ast.Attribute) and run.func.attr == 'ref' else None
        target = None if named is None else self._object_named(dotted_name(named))
        written = target if is_of_type(target, AnyTask) or is_of_type(target, AnyWorkflow) else None
        self._places.observed_calls.append(_ObservedCall(text, written, self._site_of(node)))

    def _visit_call(self, node: ast.Call, in_record: bool) -> list[_Pending]:
        self._called_members.add(id(node.func))
        dotted = dotted_name(node.func)
        if dotted is not None:
            self._check_call_name(node, dotted, in_record)
        elif isinstance(node.func, ast.Attribute) and node.func.attr in _FILE_METHODS:
            text = f'{self._receiver_text(node.func.value)}.{node.func.attr}'
            if in_record:
                self._add(CheckProblemCode.RECORD_FUNCTION_DOES_IO, f'record() performs I/O via {text}', node)
            else:
                self._add(CheckProblemCode.DURABLE_BODY_READS_FILE, f'durable body accesses files via {text}', node)
        if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name):
            if node.func.value.id == self._ctx_param:
                if in_record:
                    self._add(
                        CheckProblemCode.RECORD_FUNCTION_CALLS_HORSIES,
                        f'record() function calls {self._ctx_param}.{node.func.attr}',
                        node,
                    )
                else:
                    self._inspect_ctx_call(node, node.func.attr)
                    if node.func.attr in _OBSERVING_METHODS:
                        self._add_observed(node, f'{self._ctx_param}.{node.func.attr}', _first_argument(node, node.func.attr))
                    if node.func.attr == 'record':
                        compute = _first_argument(node, 'record')
                        arguments = [*node.args, *(keyword.value for keyword in node.keywords)]
                        return [(argument, argument is compute) for argument in arguments]
        elif not in_record:
            self._follow_helper(node, dotted)
        if not in_record and isinstance(node.func, ast.Attribute) and self._is_change_of(node.func.value):
            self._add_observed(node, f'ChangeOf.{node.func.attr}', node.args[0] if node.args else _keyword(node, 'run'))
        return [(child, in_record) for child in ast.iter_child_nodes(node)]

    def _object_named(self, dotted: str | None) -> object | None:
        """The object that a written path means, or `None` when the scan cannot tell: a path from a name that the body
        binds itself, or a path that no object holds."""
        if dotted is None or dotted.partition('.')[0] in self._local_names:
            return None
        return resolve_dotted_name(dotted, self._function)

    def _context_argument(self, node: ast.Call, callee: types.FunctionType) -> tuple[ast.expr, str] | None:
        """The argument that gives the context to `callee`, with the parameter that takes it. `None` when the call gives
        no context, or gives it to no one parameter (`*args`, an argument after a starred one)."""
        parameters = inspect.signature(callee).parameters
        by_position = [
            name
            for name, parameter in parameters.items()
            if parameter.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        for argument, name in zip(node.args, by_position, strict=False):
            if isinstance(argument, ast.Starred):
                return None
            if self._is_context(argument):
                return argument, name
        for keyword in node.keywords:
            if self._is_context(keyword.value) and keyword.arg is not None and keyword.arg in parameters:
                return keyword.value, keyword.arg
        return None

    def _follow_helper(self, node: ast.Call, dotted: str | None) -> None:
        """A plain function that the body gives its context runs inside the body: its steps are steps of the workflow.

        The callee is found by identity (`_object_named`). Each function is visited once for each parameter that takes
        the context (`_visited`), so a cycle ends; there is no depth limit. A callee that is no plain function or has no
        readable source is not followed: its argument stays a context passed on (`_check_context_use`).
        """
        callee = self._object_named(dotted)
        if not is_of_type(callee, types.FunctionType):
            return
        given = self._context_argument(node, callee)
        if given is None:
            return
        argument, parameter = given
        if (id(callee), parameter) in self._visited:
            self._followed_names.add(id(argument))
            return
        callee_ast = parse_function_tree(callee)
        if callee_ast is None:
            return
        self._followed_names.add(id(argument))
        self._visited.add((id(callee), parameter))
        child = _DurableBodyScanner(
            wf=self._wf,
            subject=self._subject,
            problems=self._problems,
            step_calls=self._step_calls,
            observed_calls=self._observed_calls,
            sent_calls=self._sent_calls,
            inline_step_tasks=self._inline_step_tasks,
            unresolved_calls=self._unresolved_calls,
            places=self._places,
            function_tree=callee_ast,
            function=callee,
            ctx_param=parameter,
            visited=self._visited,
            helper_queue=self._helper_queue,
        )
        self._helper_queue.append((child, callee_ast))

    def _check_call_name(self, node: ast.Call, dotted: str, in_record: bool) -> None:
        names = self._names_of(dotted)
        for code, words in _LISTED_CALLS_IN_RECORD if in_record else ():
            found = listed_paths(code).first_of(names)
            if found is not None:
                self._add(code, f'{words} {found}', node)
        if in_record or not names:
            return
        if 'contextlib.suppress' in names and any(self._is_base_exception(argument) for argument in node.args):
            self._add(
                CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND,
                'contextlib.suppress(BaseException) in durable body would swallow suspension',
                node,
            )
        is_file_method = isinstance(node.func, ast.Attribute) and node.func.attr in _FILE_METHODS
        for code, words in _LISTED_CALLS:
            found = listed_paths(code).first_of(names)
            if found is None and is_file_method and code is CheckProblemCode.DURABLE_BODY_READS_FILE:
                found = names[0]
            if found is not None:
                self._add(code, f'{words} {found}', node)
                return

    def _receiver_text(self, receiver: ast.AST) -> str:
        dotted = dotted_name(receiver.func) if isinstance(receiver, ast.Call) else dotted_name(receiver)
        if dotted is None:
            return ast.unparse(receiver)
        names = self._names_of(dotted)
        return names[0] if names else dotted

    def _inspect_ctx_call(self, node: ast.Call, method: str) -> None:
        from horsies._definitions import AnyTask, AnyWorkflow, DurableFunction, Patch

        argument = _first_argument(node, method)
        resolved = None if argument is None else self._object_named(dotted_name(argument))
        if method in _STEP_METHODS and is_of_type(resolved, AnyTask):
            self._step_calls.append({'kind': 'TASK', 'name': resolved.name})
            self._places.step_calls.append(self._site_of(node))
            if method == 'run_inline_step':
                self._inline_step_tasks.append(resolved.name)
                self._places.inline_steps.append(self._site_of(node))
        elif method in _STEP_METHODS:
            self._add_unresolved(UNRESOLVED_STEP, node)
        elif method in _CHILD_METHODS and is_of_type(resolved, AnyWorkflow):
            self._step_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
            self._places.step_calls.append(self._site_of(node))
        elif method in _CHILD_METHODS:
            self._add_unresolved(UNRESOLVED_CHILD, node)
        elif method in ('send', 'send_keyed') and is_of_type(resolved, AnyTask):
            self._sent_calls.append({'kind': 'TASK', 'name': resolved.name})
            self._places.sent_calls.append(self._site_of(node))
        elif method in ('start', 'start_keyed', 'signal_or_start') and is_of_type(resolved, AnyWorkflow):
            self._sent_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
            self._places.sent_calls.append(self._site_of(node))
        elif method == 'patch_applies' and is_of_type(resolved, Patch):
            if resolved not in self._wf._patches:
                self._problems.append(
                    host_problem(
                        CheckProblemCode.PATCH_NOT_DECLARED,
                        self._subject,
                        f'patch {resolved._name!r} is not listed in patches=',
                        self._site_of(node),
                    )
                )
        elif method == 'new_segment' and is_of_type(resolved, DurableFunction):
            if resolved.name != self._wf.name:
                self._problems.append(
                    host_problem(
                        CheckProblemCode.NEW_SEGMENT_OF_ANOTHER_WORKFLOW,
                        self._subject,
                        f'new_segment targets workflow {resolved.name!r}, expected {self._wf.name!r}',
                        self._site_of(node),
                    )
                )
