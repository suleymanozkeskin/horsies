"""Library code raises one class: `PerennialDefect` (or a subclass of it).

A fallible function returns a result. Only a defect raises, and a defect crashes loud with a subject and a cause.
This test walks the syntax tree of every library module and fails on any `raise` of another class, except the
named boundary functions in `BOUNDARY_RAISES`. Each entry states why that function must raise.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path
from typing import Final

LIBRARY_ROOT: Final[Path] = Path(__file__).resolve().parents[2] / 'perennial'

# The classes that library code may raise. Each is `PerennialDefect` or a class that extends it.
DEFECT_CLASS_NAMES: Final[frozenset[str]] = frozenset({'PerennialDefect', 'GraphBuildMistake', 'WireDecodeError', 'WireEncodeError'})


@dataclass(frozen=True, slots=True)
class RaiseSite:
    """One `raise` statement: where it is and what it raises."""

    module: str
    function: str
    line: int
    raised: str


@dataclass(frozen=True, slots=True)
class Boundary:
    """A function that may raise something other than a defect, and the reason."""

    module: str
    function: str
    reason: str


BOUNDARY_RAISES: Final[tuple[Boundary, ...]] = (
    Boundary(
        'core/durable.py',
        '_handle_unanswered',
        'raises `_PerennialSuspend`: it unwinds the durable body of the user at a wait that the core has not answered '
        'yet. A value cannot return through the frames of user code.',
    ),
    Boundary(
        'core/durable.py',
        '_unreadable',
        'raises `_UnreadableRecord`: it unwinds the durable body to the wrapper, which reports the unreadable recorded '
        'value through the wake-up end as RECORD_UNREADABLE. A value cannot return through the frames of user code.',
    ),
    Boundary(
        'core/durable.py',
        'DurableContextEngine._require_open_wake_up',
        'raises the kept `_UnreadableRecord` or `PerennialDefect` again: a body that took it ends at its next call.',
    ),
    Boundary(
        'core/durable.py',
        'DurableContextEngine.reading',
        'a bare `raise` forwards the `_UnreadableRecord` that the engine kept.',
    ),
    Boundary(
        '_context_calls.py',
        'AsyncWorkflowContext.cancel',
        'raises the `PerennialDefect` that `DurableContextEngine.refused` keeps as the end of the wake-up and returns.',
    ),
    Boundary(
        '_context_calls.py',
        'WorkflowContext.cancel',
        'raises the `PerennialDefect` that `DurableContextEngine.refused` keeps as the end of the wake-up and returns.',
    ),
    Boundary(
        'core/durable.py',
        'DurableContextEngine.request',
        'a bare `raise` forwards the `PerennialDefect` that the engine kept, and the variable of the other `raise` holds one.',
    ),
    Boundary(
        'core/codec.py',
        'NodeBindingPlaceholder.__getattr__',
        'raises `AttributeError` for a dunder name: `hasattr`, `copy` and `pickle` probe objects and need it.',
    ),
    Boundary(
        'core/codec.py',
        'ValueCodecBridgeAdapter.encode',
        'the bridge calls it: the exception of the codec of the user, and a `TypeError` for an answer that is no `bytes`, '
        'go on to the bridge, which gives the core their type. The core answers VALUE_CODEC_REFUSED.',
    ),
    Boundary(
        'core/codec.py',
        'ValueCodecBridgeAdapter.decode',
        'the bridge calls it: the exception of the codec of the user, and a `TypeError` for an answer that is no `bytes`, '
        'go on to the bridge, which gives the core their type. The core answers VALUE_CODEC_REFUSED.',
    ),
    Boundary(
        'core/compile.py',
        '_wrap_graph_builder._run_builder',
        'a bare `raise` forwards the exception of the builder of the user to the bridge after it is in the log.',
    ),
    Boundary(
        'core/worker/serve_end.py',
        'end_of_the_worker',
        'raises the `CancelledError` that `serve` got: asyncio needs it after the worker stopped.',
    ),
    Boundary(
        '_outcome_support.py',
        '_FieldOfTheInstanceDict.__get__',
        'raises `AttributeError` for a field that the instance does not have, as Python does: `hasattr` and `getattr` need it.',
    ),
    Boundary(
        '_outcome_support.py',
        '_MarkingCode.__set__',
        'raises `FrozenInstanceError` for a write to the code of a declared error, as the frozen class of the error does.',
    ),
    Boundary(
        '_context_calls.py',
        'AsyncWorkflowContext.record',
        'a bare `raise` forwards the exception of the user function `compute` after the failure is recorded.',
    ),
    Boundary(
        '_context_calls.py',
        'WorkflowContext.record',
        'a bare `raise` forwards the exception of the user function `compute` after the failure is recorded.',
    ),
    Boundary(
        'core/caller_tx.py',
        'make_async_driver_runner._run',
        'a bare `raise` forwards `KeyboardInterrupt` and `SystemExit`: they stop the process, not a statement. It '
        'forwards the cancel of the caller too: the caller leaves the call.',
    ),
    Boundary(
        'core/caller_tx.py',
        'make_blocking_driver_runner._run',
        'a bare `raise` forwards `KeyboardInterrupt` and `SystemExit`: they stop the process, not a statement.',
    ),
    Boundary(
        'core/caller_tx.py',
        '_unwrap_step_outcome',
        'the connection of a database step gives the statement failure to the user code as the driver of that '
        'connection does: `raise err` carries the driver error with its `sqlstate`.',
    ),
    Boundary(
        'core/caller_tx.py',
        '_encode_step_param',
        'the connection of a database step refuses a parameter that the driver would refuse, with the error '
        'class of a driver.',
    ),
    Boundary(
        'core/docs_fetcher.py',
        '_run_git',
        'raises `DocsFetchError`: the fetcher of `perennial get-docs` ends a failed git, network or copy step with it; '
        '`fetch_docs` catches it to fall back from git to the tarball and `get_docs_command` prints it. '
        'OPEN: the fetcher returns no result yet.',
    ),
    Boundary(
        'core/docs_fetcher.py',
        '_fetch_via_tarball',
        'raises `DocsFetchError`: the fetcher of `perennial get-docs` ends a failed git, network or copy step with it; '
        '`fetch_docs` catches it to fall back from git to the tarball and `get_docs_command` prints it. '
        'OPEN: the fetcher returns no result yet.',
    ),
    Boundary(
        'core/docs_fetcher.py',
        '_refuse_entries_of_others',
        'raises `DocsFetchError`: get-docs may not write to the output folder; `get_docs_command` prints it. '
        'OPEN: the fetcher returns no result yet.',
    ),
    Boundary(
        'core/docs_fetcher.py',
        '_assemble_output',
        'raises `DocsFetchError`: the fetcher of `perennial get-docs` ends a failed git, network or copy step with it; '
        '`fetch_docs` catches it to fall back from git to the tarball and `get_docs_command` prints it. '
        'OPEN: the fetcher returns no result yet.',
    ),
    Boundary(
        'core/docs_fetcher.py',
        '_move_back',
        'raises the `OSError` of the failed move with the place of the old copy; `get_docs_command` prints it.',
    ),
    Boundary(
        'core/docs_fetcher.py',
        '_refuse_link',
        'raises `DocsFetchError`: the downloaded docs hold a symbolic link; `fetch_docs` catches it to fall back from '
        'git to the tarball and `get_docs_command` prints it. OPEN: the fetcher returns no result yet.',
    ),
    Boundary(
        'core/docs_fetcher.py',
        '_raise',
        'raises the `OSError` of a folder that `os.walk` cannot read, which it would leave out; '
        '`get_docs_command` prints it.',
    ),
)


def _library_modules() -> list[Path]:
    return sorted(path for path in LIBRARY_ROOT.rglob('*.py') if '__pycache__' not in path.parts)


def _factory_names(tree: ast.Module) -> frozenset[str]:
    """The functions of a module whose declared return type is a defect class: `raise factory(...)` raises a defect."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.returns is not None:
            if isinstance(node.returns, ast.Name) and node.returns.id in DEFECT_CLASS_NAMES:
                names.add(node.name)
    return frozenset(names)


def _raised_text(exc: ast.expr | None) -> str:
    """The class or factory name that a `raise` names: `X` in `raise X(...)`, the variable in `raise err`."""
    match exc:
        case None:
            return '<bare raise>'
        case ast.Call(func=ast.Name(id=name)):
            return name
        case ast.Call(func=ast.Attribute(attr=name)):
            return name
        case ast.Name(id=name):
            return f'<variable {name}>'
        case _:
            return f'<expression {ast.unparse(exc)}>'


class _RaiseCollector(ast.NodeVisitor):
    def __init__(self, module: str) -> None:
        self.module = module
        self.scope: list[str] = []
        self.sites: list[RaiseSite] = []

    def _enter(self, name: str, node: ast.AST) -> None:
        self.scope.append(name)
        self.generic_visit(node)
        self.scope.pop()

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._enter(node.name, node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._enter(node.name, node)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self._enter(node.name, node)

    def visit_Raise(self, node: ast.Raise) -> None:
        function = '.'.join(self.scope) if self.scope else '<module>'
        self.sites.append(RaiseSite(self.module, function, node.lineno, _raised_text(node.exc)))
        self.generic_visit(node)


def _imported_factory_names(tree: ast.Module) -> frozenset[str]:
    """The names that a module imports from another library module and that are factories of a defect there."""
    names: set[str] = set()
    for node in ast.walk(tree):
        match node:
            case ast.ImportFrom(module=str(source), names=imported, level=0) if source.startswith('perennial.'):
                path = LIBRARY_ROOT.joinpath(*source.split('.')[1:]).with_suffix('.py')
                if path.is_file():
                    factories = _factory_names(ast.parse(path.read_text()))
                    names.update(alias.asname or alias.name for alias in imported if alias.name in factories)
            case _:
                pass
    return frozenset(names)


def collect_raise_sites(path: Path, module: str) -> tuple[list[RaiseSite], frozenset[str]]:
    tree = ast.parse(path.read_text())
    collector = _RaiseCollector(module)
    collector.visit(tree)
    return collector.sites, _factory_names(tree) | _imported_factory_names(tree)


def library_violations(boundaries: tuple[Boundary, ...] = BOUNDARY_RAISES) -> list[RaiseSite]:
    """Every `raise` of a library module that raises a class other than a defect and is no named boundary."""
    allowed = {(b.module, b.function) for b in boundaries}
    violations: list[RaiseSite] = []
    for path in _library_modules():
        module = path.relative_to(LIBRARY_ROOT).as_posix()
        sites, factories = collect_raise_sites(path, module)
        for site in sites:
            if site.raised in DEFECT_CLASS_NAMES or site.raised in factories:
                continue
            if (site.module, site.function) in allowed:
                continue
            violations.append(site)
    return violations


def test_library_raises_only_defects_outside_the_named_boundaries() -> None:
    violations = library_violations()
    lines = [f'{v.module}:{v.line} in {v.function}: raises {v.raised}' for v in violations]
    assert not violations, 'library code raises a class that is not a defect:\n' + '\n'.join(lines)


def test_every_boundary_names_a_function_that_still_raises() -> None:
    """A boundary entry with no matching `raise` is stale: delete it, so that the list stays short and true."""
    raising: set[tuple[str, str]] = set()
    for path in _library_modules():
        module = path.relative_to(LIBRARY_ROOT).as_posix()
        sites, factories = collect_raise_sites(path, module)
        for site in sites:
            if site.raised not in DEFECT_CLASS_NAMES and site.raised not in factories:
                raising.add((site.module, site.function))
    stale = [b for b in BOUNDARY_RAISES if (b.module, b.function) not in raising]
    assert not stale, f'boundary entries with no raise of a non-defect class: {stale}'


def test_the_check_fails_on_a_raise_of_another_class(tmp_path: Path) -> None:
    """One wrong `raise` in a module is a violation; the same `raise` of a defect is not."""
    wrong = tmp_path / 'wrong.py'
    wrong.write_text('def f() -> None:\n    raise ValueError("no")\n')
    sites, factories = collect_raise_sites(wrong, 'wrong.py')
    assert [s.raised for s in sites if s.raised not in DEFECT_CLASS_NAMES and s.raised not in factories] == ['ValueError']
    right = tmp_path / 'right.py'
    right.write_text('def f() -> None:\n    raise PerennialDefect("subject", "cause")\n')
    right_sites, right_factories = collect_raise_sites(right, 'right.py')
    assert [s.raised for s in right_sites if s.raised not in DEFECT_CLASS_NAMES and s.raised not in right_factories] == []


def test_a_bare_raise_and_a_variable_raise_are_violations_outside_a_boundary(tmp_path: Path) -> None:
    code = tmp_path / 'code.py'
    code.write_text(
        'def f() -> None:\n    try:\n        pass\n    except OSError as err:\n        raise err\n'
        'def g() -> None:\n    try:\n        pass\n    except OSError:\n        raise\n'
    )
    sites, factories = collect_raise_sites(code, 'code.py')
    flagged = sorted(s.raised for s in sites if s.raised not in DEFECT_CLASS_NAMES and s.raised not in factories)
    assert flagged == ['<bare raise>', '<variable err>']


def test_a_factory_that_returns_a_defect_is_allowed(tmp_path: Path) -> None:
    code = tmp_path / 'code.py'
    code.write_text(
        'def _why() -> PerennialDefect:\n    return PerennialDefect("s", "c")\n'
        'def f() -> None:\n    raise _why()\n'
    )
    sites, factories = collect_raise_sites(code, 'code.py')
    assert [s.raised for s in sites if s.raised not in DEFECT_CLASS_NAMES and s.raised not in factories] == []


def test_a_factory_of_another_library_module_raises_a_defect_and_another_import_does_not(tmp_path: Path) -> None:
    code = tmp_path / 'code.py'
    code.write_text(
        'from perennial.core.wire_sends import repaired_of_other_call, decode_send_batch_reply\n'
        'def f() -> None:\n    raise repaired_of_other_call("send", None)\n'
        'def g() -> None:\n    raise decode_send_batch_reply()\n'
    )
    sites, factories = collect_raise_sites(code, 'code.py')
    assert [s.raised for s in sites if s.raised not in factories] == ['decode_send_batch_reply']
