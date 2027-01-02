"""The body scan of a durable function: forbidden forms, and the steps, children and sends that the body names.

The walk over the body and over the functions that get its context is `handle_scan`. The scan finds a call or a member by
the object that its path names (`names.names_of_path`). The lists of forms are floors (`listed_paths` reads them from the
rule table): a form that is on a list is found, written how it may.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, Self, TypedDict

from perennial._catalog.catalog import CheckProblemCode
from perennial._sites import SourceSite, site_dict, source_site_of
from perennial.core.bridge_dict import BridgeDict
from perennial.core.client_checks.body_read import parse_function_tree
from perennial.core.client_checks.handle_scan import HandleScanner
from perennial.core.client_checks.listed_paths import listed_paths
from perennial.core.client_checks.names import dotted_name, is_of_type, names_of_path
from perennial.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject
from perennial.core.client_checks.wait_member_scan import local_paths_of_named, members_in_variables
from perennial.core.client_checks.wait_targets import (
    HandlePassedOn,
    SourceNotRead,
    TargetKind,
    UnnamedTarget,
    UnresolvedTargets,
    kind_word,
    wait_target_problems,
)
from perennial.core.client_checks.written_calls import argument_of, written_call
from perennial.core.wait_member_names import WAIT_MEMBERS_MAXIMUM, is_wait_member_identifier

if TYPE_CHECKING:
    from perennial._definitions import AnyTask, AnyWorkflow, DurableFunction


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
    (CheckProblemCode.RECORD_FUNCTION_CALLS_ENGINE, 'record() calls'),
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
class _Found:
    """What the scan of one body collects: the calls, the place of each entry in the order of its list, and the
    problems."""

    problems: list[HostProblem] = dataclasses.field(default_factory=list[HostProblem])
    step_calls: list[dict[str, str]] = dataclasses.field(default_factory=list[dict[str, str]])
    step_call_places: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])
    observed_calls: list[_ObservedCall] = dataclasses.field(default_factory=lambda: [])
    sent_calls: list[dict[str, str]] = dataclasses.field(default_factory=list[dict[str, str]])
    sent_call_places: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])
    inline_step_tasks: list[str] = dataclasses.field(default_factory=list[str])
    inline_step_places: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])
    unresolved: list[UnresolvedTargets] = dataclasses.field(default_factory=list[UnresolvedTargets])


def scan_durable_body(
    wf: DurableFunction[Any, Any, Any],
) -> tuple[DurableBodyScan, list[HostProblem]]:
    """Scan a durable function body AST for forbidden operations and collect `DurableBodyScan` data."""
    subject = workflow_subject(wf.name, wf.version)
    found = _Found()
    fn_ast = parse_function_tree(wf._body)
    if fn_ast is None:
        found.unresolved.append(SourceNotRead(source_site_of(wf)))
    else:
        _DurableBodyScanner(wf, subject, found, wf._body, fn_ast).scan(fn_ast)
    found.problems.extend(_undeclared_observed_runs(wf, subject, found.observed_calls))
    found.problems.extend(
        wait_target_problems(
            subject,
            found.unresolved,
            declares_other_targets=bool(wf._other_targets),
            function_word='body',
            site=source_site_of(wf),
        )
    )
    scan_dict: DurableBodyScan = {
        'workflow_name': wf.name,
        'version': wf.version,
        'body_kind': 'ASYNC' if wf._is_async else 'BLOCKING',
        'step_calls': found.step_calls,
        'observed_calls': [],
        'sent_calls': found.sent_calls,
        'inline_step_tasks': found.inline_step_tasks,
        'step_call_sites': [site_dict(site) for site in found.step_call_places],
        'observed_call_sites': [],
        'sent_call_sites': [site_dict(site) for site in found.sent_call_places],
        'inline_step_sites': [site_dict(site) for site in found.inline_step_places],
        'unresolved_calls': [kind_word(entry) for entry in found.unresolved],
    }
    return scan_dict, found.problems


def _undeclared_observed_runs(
    wf: DurableFunction[Any, Any, Any], subject: HostSubject, calls: list[_ObservedCall]
) -> list[HostProblem]:
    """`WAIT_TARGETS_NOT_DECLARED` for each call that observes a run whose definition `other_targets` cannot list: the core
    quarantines a run that observes such a run, also one that the body started itself. A call whose target the scan cannot
    name is a problem only when `other_targets` is empty: another entry may be its definition."""
    from perennial._definitions import AnyTask

    listed = {(is_of_type(target, AnyTask), target.name) for target in wf._other_targets}
    found: list[HostProblem] = []
    for call in calls:
        target = call.target
        if target is None and listed:
            continue
        if target is not None and (is_of_type(target, AnyTask), target.name) in listed:
            continue
        which = 'the definition of the run is not written at the call' if target is None else f'other_targets does not list {target.name!r}'
        detail = f'the body observes another run ({call.text}), and {which}; list its definition in other_targets'
        found.append(host_problem(CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, subject, detail, call.site or source_site_of(wf)))
    return found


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
    name = _FIRST_PARAMETER.get(method)
    return None if name is None else argument_of(call, 0, name)


type _Pending = tuple[ast.AST, bool]
"""A node to visit, and whether it lies inside the compute function of a `record(...)` call."""


class _DurableBodyScanner(HandleScanner):
    """The scan of one function of a durable body (the body, or a plain function that is given its context)."""

    __slots__ = ('_found', '_local_paths_of_named', '_members_in_variables', '_names_by_path', '_subject', '_wf')

    def __init__(
        self,
        wf: DurableFunction[Any, Any, Any],
        subject: HostSubject,
        found: _Found,
        function: Callable[..., object],
        function_tree: ast.AST,
    ) -> None:
        super().__init__(function, function_tree)
        self._wf = wf
        self._subject = subject
        self._found = found
        self._names_by_path: dict[str, tuple[str, ...]] = {}
        self._local_paths_of_named = local_paths_of_named(function_tree)
        self._members_in_variables = members_in_variables(function_tree, self._names_a_wait_member)

    def _scanner_of_helper(self, function: Callable[..., object], function_tree: ast.AST) -> Self:
        return type(self)(self._wf, self._subject, self._found, function, function_tree)

    def _is_read_by_its_call(self, method: str) -> bool:
        return method in _STEP_METHODS or method in _CHILD_METHODS

    def _handle_passed_on(self, node: ast.expr) -> None:
        self._found.unresolved.append(HandlePassedOn(str(self._handle), self._site_of(node)))

    def _names_of(self, dotted: str) -> tuple[str, ...]:
        """The names of a written path for the lists. A body writes one path many times: each path is resolved once."""
        if dotted not in self._names_by_path:
            self._names_by_path[dotted] = names_of_path(dotted, self._function, self._local_names)
        return self._names_by_path[dotted]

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
                self._note_discard(value)
            case ast.Attribute() | ast.Name(ctx=ast.Load()):
                self._check_environment_read(node, in_record)
                self._check_handle_use(node)
            case ast.Call():
                return self._visit_call(node, in_record)
            case _:
                pass
        return [(child, in_record) for child in ast.iter_child_nodes(node)]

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

    def _add(self, code: CheckProblemCode, detail: str, node: ast.expr | ast.ExceptHandler) -> None:
        self._found.problems.append(host_problem(code, self._subject, detail, self._site_of(node)))

    def _add_unnamed(self, kind: TargetKind, node: ast.Call, argument: ast.expr | None) -> None:
        self._found.unresolved.append(UnnamedTarget(kind, written_call(node, argument), self._site_of(node)))

    def _is_change_of(self, node: ast.expr) -> bool:
        """Whether the written path `node` is `perennial.ChangeOf`, whose members wait for a change of another run."""
        from perennial._context import ChangeOf

        return self._object_named(dotted_name(node)) is ChangeOf

    def _names_a_wait_member(self, node: ast.expr) -> bool:
        """Whether `node` is a call of `perennial.Named`, also through an import inside the body."""
        from perennial._context import Named

        if not isinstance(node, ast.Call):
            return False
        written = dotted_name(node.func)
        return written in self._local_paths_of_named or self._object_named(written) is Named

    def _written_member(self, argument: ast.expr) -> ast.Call | None:
        """The `Named(...)` call of a member: the argument itself, or the one value of the variable that it names."""
        if isinstance(argument, ast.Name):
            return self._members_in_variables.get(argument.id)
        return argument if isinstance(argument, ast.Call) and self._names_a_wait_member(argument) else None

    def _check_member_name(self, node: ast.Call) -> None:
        """The name of a wait member is a text in the call that is an identifier."""
        name = argument_of(node, 0, 'name')
        match name:
            case ast.Constant(value=str() as text):
                if text == '':
                    self._add(CheckProblemCode.WAIT_MEMBER_NAME_EMPTY, 'the name of a wait member is an empty text', node)
                elif not is_wait_member_identifier(text):
                    detail = f'the name {text!r} of a wait member is no identifier'
                    self._add(CheckProblemCode.WAIT_MEMBER_NAME_NOT_IDENTIFIER, detail, node)
            case _:
                detail = f'the name of a wait member is no written text: {written_call(node, name)}'
                self._add(CheckProblemCode.WAIT_MEMBER_NAME_NOT_LITERAL, detail, node)

    def _check_member_list(self, wait: ast.Call) -> None:
        """The call writes each member, and at most as many as a `wait_first` takes."""
        starred = next((argument for argument in wait.args if isinstance(argument, ast.Starred)), None)
        if starred is not None:
            detail = f'the members of the wait_first come from a list: {ast.unparse(starred)}'
            self._add(CheckProblemCode.WAIT_MEMBER_LIST_NOT_LITERAL, detail, wait)
        elif len(wait.args) > WAIT_MEMBERS_MAXIMUM:
            detail = f'the wait_first has {len(wait.args)} members, and it takes at most {WAIT_MEMBERS_MAXIMUM}'
            self._add(CheckProblemCode.WAIT_MEMBER_COUNT_ABOVE_MAXIMUM, detail, wait)

    def _check_repeated_member_names(self, wait: ast.Call) -> None:
        """Two members of one `wait_first` have the same name. A member that a helper gives is not read here: the call
        itself refuses a repeated name when it runs."""
        seen: set[str] = set()
        for argument in wait.args:
            member = self._written_member(argument)
            name = None if member is None else argument_of(member, 0, 'name')
            match name:
                case ast.Constant(value=str() as text) if text in seen:
                    detail = f'two members of one wait_first have the name {text!r}'
                    self._add(CheckProblemCode.WAIT_MEMBER_NAME_REPEATED, detail, argument)
                case ast.Constant(value=str() as text):
                    seen.add(text)
                case _:
                    pass

    def _add_observed(self, node: ast.Call, text: str, run: ast.expr | None) -> None:
        """Adds a call that observes the run `run`. `task.ref(run_id)` writes the definition of the run."""
        from perennial._definitions import AnyTask, AnyWorkflow

        named = run.func.value if isinstance(run, ast.Call) and isinstance(run.func, ast.Attribute) and run.func.attr == 'ref' else None
        target = None if named is None else self._object_named(dotted_name(named))
        written = target if is_of_type(target, AnyTask) or is_of_type(target, AnyWorkflow) else None
        self._found.observed_calls.append(_ObservedCall(text, written, self._site_of(node)))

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
        method = self._method_of_handle(node)
        if method is not None and in_record:
            self._add(CheckProblemCode.RECORD_FUNCTION_CALLS_ENGINE, f'record() function calls {self._handle}.{method}', node)
        elif method is not None:
            self._inspect_ctx_call(node, method)
            if method == 'wait_first':
                self._check_member_list(node)
                self._check_repeated_member_names(node)
            if method in _OBSERVING_METHODS:
                self._add_observed(node, f'{self._handle}.{method}', _first_argument(node, method))
            if method == 'record':
                compute = _first_argument(node, 'record')
                arguments = [*node.args, *(keyword.value for keyword in node.keywords)]
                return [(argument, argument is compute) for argument in arguments]
        elif self._names_a_wait_member(node):
            self._check_member_name(node)
        elif not in_record:
            self._follow_helper(node)
        if not in_record and isinstance(node.func, ast.Attribute) and self._is_change_of(node.func.value):
            self._add_observed(node, f'ChangeOf.{node.func.attr}', argument_of(node, 0, 'run'))
        return [(child, in_record) for child in ast.iter_child_nodes(node)]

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
        from perennial._definitions import AnyTask, AnyWorkflow, DurableFunction, Patch

        argument = _first_argument(node, method)
        resolved = None if argument is None else self._object_named(dotted_name(argument))
        site = self._site_of(node)
        if method in _STEP_METHODS:
            tasks = self._targets_of(node, argument, AnyTask)
            if not tasks:
                self._add_unnamed('TASK', node, argument)
            for task in tasks:
                self._found.step_calls.append({'kind': 'TASK', 'name': task.name})
                self._found.step_call_places.append(site)
                if method == 'run_inline_step':
                    self._found.inline_step_tasks.append(task.name)
                    self._found.inline_step_places.append(site)
        elif method in _CHILD_METHODS:
            workflows = self._targets_of(node, argument, AnyWorkflow)
            if not workflows:
                self._add_unnamed('WORKFLOW', node, argument)
            for workflow in workflows:
                self._found.step_calls.append({'kind': 'WORKFLOW', 'name': workflow.name})
                self._found.step_call_places.append(site)
        elif method in ('send', 'send_keyed') and is_of_type(resolved, AnyTask):
            self._found.sent_calls.append({'kind': 'TASK', 'name': resolved.name})
            self._found.sent_call_places.append(site)
        elif method in ('start', 'start_keyed', 'signal_or_start') and is_of_type(resolved, AnyWorkflow):
            self._found.sent_calls.append({'kind': 'WORKFLOW', 'name': resolved.name})
            self._found.sent_call_places.append(site)
        elif method == 'patch_applies' and is_of_type(resolved, Patch):
            if resolved not in self._wf._patches:
                self._found.problems.append(
                    host_problem(
                        CheckProblemCode.PATCH_NOT_DECLARED,
                        self._subject,
                        f'patch {resolved._name!r} is not listed in patches=',
                        site,
                    )
                )
        elif method == 'new_segment' and is_of_type(resolved, DurableFunction):
            if resolved.name != self._wf.name:
                self._found.problems.append(
                    host_problem(
                        CheckProblemCode.NEW_SEGMENT_OF_ANOTHER_WORKFLOW,
                        self._subject,
                        f'new_segment targets workflow {resolved.name!r}, expected {self._wf.name!r}',
                        site,
                    )
                )
