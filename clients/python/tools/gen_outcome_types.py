"""Writes horsies/_outcomes.py, horsies/_codes.py and the two modules of the caller transaction sets from the spec stubs.

The stubs name every outcome class as properties plus `__match_args__`. This tool turns each of them into a frozen
dataclass with the same fields, gives the dataclasses of the stubs slots, and copies the type aliases and enums unchanged. The methods that carry behaviour
(`to_text`, `parse`, `passed_up`, `_answer`, `_sent_type`) and the functions come from `tools/outcome_methods.py` by name.

Usage: python tools/gen_outcome_types.py <stub directory> <package directory>
Exit 0: files written. Exit 2: a stub construct that the tool does not know (it never skips one).
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path
from typing import NoReturn

sys.path.insert(0, str(Path(__file__).resolve().parent))
import doc_texts  # noqa: E402  (a module beside this one)
import outcome_methods  # noqa: E402  (a module beside this one)

RUNTIME_IMPORTS_OUTCOMES = """\
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Never, Self, cast, final

from horsies._outcome_support import FailedOutcomeKind, MaybeOutcomeKind, discard_outcome
from horsies._reasons import HorsiesDefect
"""


FAILURE_NAMES: set[str] = set()


def collect_failure_names(tree: ast.Module) -> None:
    """The classes in the two aliases of failed outcomes that a body may return."""
    for node in tree.body:
        if isinstance(node, ast.TypeAlias) and node.name.id in ('AttemptCallFailure', 'WorkflowCallFailure'):
            for part in ast.walk(node.value):
                if isinstance(part, ast.Name):
                    FAILURE_NAMES.add(part.id)
    FAILURE_NAMES.discard('EndRunCancelled')
    FAILURE_NAMES.discard('NewSegment')
    # `MaybeApplied` and the unkeyed `Maybe...` outcomes are made by body calls (they are not in the return aliases: a
    # body may not return them), and a forgotten one still ends `UNHANDLED_MAYBE_OUTCOME`.
    FAILURE_NAMES.update((
        'MaybeApplied',
        'MaybeSent',
        'MaybeBatchSent',
        'MaybeStarted',
        'MaybeBatchStarted',
        'MaybeSignaled',
    ))


def quote_docstring(doc: str) -> str:
    """The class docstring as a triple-quoted block."""
    if '"""' in doc or doc.endswith('"') or '\\' in doc:
        fail(f'a docstring has a quote or a backslash that the tool cannot quote: {doc[:40]!r}')
    return f'    """{doc}"""'


def is_property(function: ast.FunctionDef) -> bool:
    return any(isinstance(d, ast.Name) and d.id == 'property' for d in function.decorator_list)


def fail(message: str) -> NoReturn:
    print(f'gen_outcome_types: {message}', file=sys.stderr)
    raise SystemExit(2)


def unparse_or(node: ast.expr | None, default: str) -> str:
    """The source text of an annotation, or `default` when the stub has none."""
    return default if node is None else ast.unparse(node)


def unparse_required(node: ast.expr | None, owner: str) -> str:
    """The source text of a return annotation that the stub must have."""
    if node is None:
        fail(f'{owner} has no return annotation')
    return ast.unparse(node)


def match_args_of(cls: ast.ClassDef) -> tuple[str, ...] | None:
    for item in cls.body:
        if isinstance(item, ast.Assign) and any(isinstance(t, ast.Name) and t.id == '__match_args__' for t in item.targets):
            value = ast.literal_eval(item.value)
            if not isinstance(value, tuple) or not all(isinstance(v, str) for v in value):  # pyright: ignore[reportUnknownVariableType]
                fail(f'{cls.name}: __match_args__ is not a tuple of names')
            return tuple(value)  # pyright: ignore[reportUnknownArgumentType, reportUnknownVariableType]
    return None


def is_enum(cls: ast.ClassDef) -> bool:
    return any(isinstance(b, ast.Name) and b.id in ('Enum', 'StrEnum') for b in cls.bases)


def type_params_text(cls: ast.ClassDef) -> str:
    if not cls.type_params:
        return ''
    return '[' + ', '.join(ast.unparse(p) for p in cls.type_params) + ']'


def docstring_of(cls: ast.ClassDef) -> str | None:
    return ast.get_docstring(cls, clean=False)


def render_held_subclass(cls: ast.ClassDef) -> str:
    """A per-verb held call: the base keeps the text and the decoder; the subclass names the run type."""
    lines = ['@final', f'class {cls.name}{type_params_text(cls)}(HeldCall):']
    doc = docstring_of(cls)
    if doc is not None:
        lines.append(quote_docstring(doc))
    lines.append('    __slots__ = ()')
    for item in cls.body:
        if isinstance(item, ast.FunctionDef) and item.name == '_run_type':
            lines.append(f'    def _run_type(self) -> {unparse_required(item.returns, "_run_type")}:')
            lines.append("        raise HorsiesDefect('_run_type', 'a marker for the type checker; it has no value to give')")
    return '\n'.join(lines)


def render_data_class(cls: ast.ClassDef) -> str:
    properties: dict[str, str] = {}
    methods: list[ast.FunctionDef] = []
    for item in cls.body:
        match item:
            case ast.Expr() | ast.Assign():
                continue
            case ast.FunctionDef() if is_property(item):
                properties[item.name] = ast.unparse(item.returns) if item.returns else 'Any'
            case ast.FunctionDef():
                methods.append(item)
            case _:
                fail(f'{cls.name}: unknown member {type(item).__name__}')
    declared = match_args_of(cls)
    order = list(declared or ())
    for name in properties:
        if name not in order:
            order.append(name)
    for name in order:
        if name not in properties:
            fail(f'{cls.name}: __match_args__ names {name}, which is not a property')
    # A generic class writes its own `__init__` (`init=False`): the `__init__` that a dataclass makes puts the type
    # parameters in an argument that the type checker reads as a write, so that a frozen dataclass stays invariant. With
    # a written `__init__` the checker infers the covariance that the stub's read-only properties have.
    generic = bool(cls.type_params)
    dataclass_line = '@dataclass(frozen=True, slots=True, match_args=False, eq=True' + (', init=False)' if generic else ')')
    lines = ['@final', dataclass_line]
    bases = ''
    meta = ''
    if cls.name in FAILURE_NAMES:
        # The stubs name every Maybe outcome `Maybe...`; a Maybe outcome that a body forgets ends the run with its own code.
        meta = 'metaclass=MaybeOutcomeKind' if cls.name.startswith('Maybe') else 'metaclass=FailedOutcomeKind'
    header = f'class {cls.name}{type_params_text(cls)}'
    if meta:
        header += f'({meta})'
    lines.append(header + ':')
    doc = docstring_of(cls)
    if doc is not None:
        lines.append(quote_docstring(doc))
    lines.append(f'    __match_args__ = {tuple(declared or ())!r}')
    for name in order:
        lines.append(f'    {name}: {properties[name]}')
    for extra in outcome_methods.EXTRA_FIELDS.get(cls.name, ()):
        lines.append(f'    {extra}')
    if generic:
        parameters = [f'{name}: {properties[name]}' for name in order]
        assignments = [f"        object.__setattr__(self, '{name}', {name})" for name in order]
        for extra in outcome_methods.EXTRA_FIELDS.get(cls.name, ()):
            extra_name, _, rest = extra.partition(':')
            extra_type = rest.split(' = ')[0].strip()
            parameters.append(f"{extra_name}: {extra_type} = {'None' if 'None' in extra_type else repr('')}")
            assignments.append(f"        object.__setattr__(self, '{extra_name}', {extra_name})")
        lines.append(f"    def __init__(self, {', '.join(parameters)}) -> None:")
        lines.extend(assignments or ['        pass'])
    for method in methods:
        source = outcome_methods.METHODS.get((cls.name, method.name))
        if source is None:
            fail(f'{cls.name}.{method.name} has no implementation in outcome_methods.METHODS')
        lines.append(source)
    del bases
    return '\n'.join(lines)


RETRY_BASES: dict[str, str] = {
    '_RetryAfterCallChange': 'AFTER_CALL_CHANGE',
    '_RetryNever': 'NEVER',
    '_RetryAfterDeploymentChange': 'AFTER_DEPLOYMENT_CHANGE',
    '_RetryLater': 'LATER',
    '_RetryAfterTargetStateChange': 'AFTER_TARGET_STATE_CHANGE',
    '_RetryReconcileByIds': 'RECONCILE_BY_IDS',
    '_RetryAfterCallerTransactionRestart': 'AFTER_CALLER_TRANSACTION_RESTART',
}
REASON_FIELDS = ('code', 'retry', 'subject', 'detail')


REASON_BASES = frozenset({'Reason', '_ReasonWithDetail', '_RetryNeverNoMessage', *RETRY_BASES})


def is_reason_class(cls: ast.ClassDef) -> bool:
    names = [b.id for b in cls.bases if isinstance(b, ast.Name)]
    return bool(names) and all(n in REASON_BASES for n in names)


def fixed_code_of(function: ast.FunctionDef) -> str | None:
    """`ReasonCode.X` when the property says `Literal[ReasonCode.X]`, else None (the code is an argument)."""
    returns = function.returns
    if isinstance(returns, ast.Subscript) and isinstance(returns.value, ast.Name) and returns.value.id == 'Literal':
        return ast.unparse(returns.slice)
    return None


def render_reason_class(cls: ast.ClassDef) -> str:
    properties: dict[str, ast.FunctionDef] = {}
    for item in cls.body:
        match item:
            case ast.Expr() | ast.Assign():
                continue
            case ast.FunctionDef() if is_property(item):
                properties[item.name] = item
            case _:
                fail(f'{cls.name}: unknown member in a reason class')
    base = cls.bases[0]
    base_name = ast.unparse(base)
    extras = [n for n in properties if n not in REASON_FIELDS]
    code_property = properties.get('code')
    fixed = fixed_code_of(code_property) if code_property is not None else None
    retry_property = properties.get('retry')
    lines = ['@final', f'class {cls.name}{type_params_text(cls)}({base_name}):']
    doc = docstring_of(cls)
    if doc is not None:
        lines.append(quote_docstring(doc))
    lines.append('')
    lines.append(f'    __slots__ = {tuple("_" + e for e in extras)!r}')
    arguments: list[str] = []
    if code_property is not None and fixed is None:
        arguments.append(f'code: {ast.unparse(code_property.returns)}' if code_property.returns else 'code: AnyCode')
    if retry_property is not None:
        arguments.append(f'retry: {unparse_required(retry_property.returns, "retry")}')
    for name in extras:
        arguments.append(f'{name}: {unparse_or(properties[name].returns, "Any")}')
    detail_type = 'str | None' if base_name == '_RetryNeverNoMessage' else 'str'
    arguments += ['subject: ReasonSubject', f'detail: {detail_type}']
    lines.append(f"    def __init__(self, *, {', '.join(arguments)}) -> None:")
    code_value = fixed if fixed is not None else 'code'
    if retry_property is not None:
        retry_value = 'retry'
        lines.append(f'        super().__init__(code={code_value}, retry={retry_value}, subject=subject, detail=detail)')
    else:
        lines.append(f'        super().__init__(code={code_value}, subject=subject, detail=detail)')
    for name in extras:
        lines.append(f'        self._{name} = {name}')
    if code_property is not None:
        returns = ast.unparse(code_property.returns) if code_property.returns else 'AnyCode'
        lines += ['', '    @property', f'    def code(self) -> {returns}:']
        if fixed is None:
            lines.append(f'        # SAFETY: the constructor takes `code: {returns}` and stores it in `_code`; nothing else writes it.')
        lines.append(f'        return {fixed}' if fixed is not None else f"        return cast({returns!r}, self._code)")
    if retry_property is not None:
        returns = unparse_required(retry_property.returns, 'retry')
        lines += [
            '',
            '    @property',
            f'    def retry(self) -> {returns}:',
            f'        # SAFETY: the base class stores the `retry` that its subclass declares as `{returns}`; nothing else writes it.',
            f"        return cast({returns!r}, self._retry)",
        ]
    for name in extras:
        returns = unparse_or(properties[name].returns, 'Any')
        lines += ['', '    @property', f'    def {name}(self) -> {returns}:', f'        return self._{name}']
    return '\n'.join(lines)


def render_enum_of(stub: Path, name: str) -> str:
    """The source of one enum class of a stub (the check codes live in `_app.pyi`, and the reasons need them)."""
    for node in ast.parse(stub.read_text()).body:
        if isinstance(node, ast.ClassDef) and node.name == name and is_enum(node):
            return ast.unparse(node)
    fail(f'{stub.name} has no enum {name}')
    raise SystemExit(2)


def render_module(stub: Path, header: str, runtime_imports: str) -> str:
    tree = ast.parse(stub.read_text())
    collect_failure_names(tree)
    out: list[str] = [header, runtime_imports]
    type_checking: list[str] = []
    body: list[str] = []
    for node in tree.body:
        match node:
            case ast.ImportFrom() if node.module == '_definitions' and any(a.name == 'Error' for a in node.names):
                # `Error` lives in a leaf module so that the outcomes do not import the definitions (an import cycle)
                type_checking.append('from ._errors import Error')
                rest = [a for a in node.names if a.name != 'Error']
                if rest:
                    node.names = rest
                    type_checking.append(ast.unparse(node))
            case ast.ImportFrom() | ast.Import():
                type_checking.append(ast.unparse(node))
            case ast.ClassDef() if is_enum(node):
                body.append(ast.unparse(node))
            case ast.ClassDef() if any(isinstance(b, ast.Name) and b.id == 'HeldCall' for b in node.bases):
                body.append(render_held_subclass(node))
            case ast.ClassDef() if node.name not in outcome_methods.WHOLE_CLASSES and is_reason_class(node):
                body.append(render_reason_class(node))
            case ast.ClassDef(decorator_list=[*_, ast.Call(func=ast.Name(id='dataclass')) as dataclass_call]):
                dataclass_call.keywords.append(ast.keyword('slots', ast.Constant(True)))
                body.append(ast.unparse(node))
            case ast.ClassDef():
                override = outcome_methods.WHOLE_CLASSES.get(node.name)
                body.append(override if override is not None else render_data_class(node))
            case ast.FunctionDef():
                source = outcome_methods.FUNCTIONS.get(node.name)
                if source is None:
                    fail(f'function {node.name} has no implementation in outcome_methods.FUNCTIONS')
                body.append(source)
            case ast.TypeAlias() | ast.Assign() | ast.AnnAssign() | ast.Expr():
                body.append(ast.unparse(node))
            case _:
                fail(f'unknown top-level node {type(node).__name__} at line {node.lineno}')
    if stub.name == '_outcomes.pyi':
        # the held call keeps how its apply is read (`HeldCall._decoder`), a type of `horsies.core.held_calls`
        type_checking.append('from horsies.core.held_calls import HeldApply')
    out.append('if TYPE_CHECKING:\n' + '\n'.join('    ' + line for line in '\n'.join(type_checking).splitlines()))
    out.append('\n\n'.join(body))
    return '\n\n'.join(out) + '\n'


def runtime_names_of_aliases(module_text: str, sources: tuple[str, ...], late_sources: tuple[str, ...] = ()) -> str:
    """Gives the names that the type aliases of a module read when `alias.__value__` is read at run time (the codec
    expands a generic alias).

    The names of `sources` are imported at the end of the module (those modules do not import this one at run time, so
    the block makes no import cycle). The names of `late_sources` come from modules that import this one: the function
    `bind_runtime_names` binds them, and `horsies/__init__.py` calls it once all modules are loaded."""
    lines: list[str] = ['', '', '# The names that the type aliases above read when the codec expands them at run time.']
    late: dict[str, list[str]] = {}
    for line in module_text.splitlines():
        stripped = line.strip()
        for source in sources:
            if stripped.startswith(f'from .{source} import '):
                lines.append(stripped.replace(f'from .{source} import ', f'from horsies.{source} import ', 1) + '  # noqa: E402')
        for source in late_sources:
            if stripped.startswith(f'from .{source} import '):
                names = stripped.removeprefix(f'from .{source} import ').split(', ')
                late.setdefault(f'horsies.{source}', []).extend(n.strip() for n in names)
    if late:
        lines += ['', '', '_LATE_NAMES: tuple[tuple[str, tuple[str, ...]], ...] = (']
        lines += [f'    ({module!r}, {tuple(sorted(set(names)))!r}),' for module, names in sorted(late.items())]
        lines += [
            ')',
            '',
            '',
            'def bind_runtime_names() -> None:',
            '    """Binds the names of the late modules for the type aliases (called once by `horsies/__init__.py`)."""',
            '    import importlib',
            '',
            '    namespace = globals()',
            '    for module_name, names in _LATE_NAMES:',
            '        module = importlib.import_module(module_name)',
            '        for name in names:',
            '            # kein-slop: ignore[no-dynamic-getattr] -- `_LATE_NAMES` lists the names that each late module must export',
            '            namespace[name] = getattr(module, name)',
        ]
    return '\n'.join(lines) + '\n'


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    stubs, package = Path(argv[1]), Path(argv[2])
    header = '"""Generated by tools/gen_outcome_types.py from the spec projection stub of the same name. Do not edit."""\n'
    outcomes = render_module(stubs / '_outcomes.pyi', header, RUNTIME_IMPORTS_OUTCOMES)
    codes_imports = 'from __future__ import annotations\n\nfrom enum import StrEnum\nfrom typing import TYPE_CHECKING, Literal\n'
    codes = render_module(stubs / '_codes.pyi', header, codes_imports)
    alias_imports = 'from __future__ import annotations\n\nfrom typing import TYPE_CHECKING, Literal\n'
    transaction_codes = render_module(stubs / '_transaction_codes.pyi', header, alias_imports)
    # The stub has the same line: `_SignalTarget` and `_RerunSource` are parts of the outcomes that no module exports.
    private_parts = header + '# pyright: reportPrivateUsage=false\n'
    transaction_outcomes = render_module(stubs / '_transaction_outcomes.pyi', private_parts, 'from __future__ import annotations\n\nfrom typing import TYPE_CHECKING\n')
    reasons_imports = (
        'from __future__ import annotations\n\nfrom dataclasses import dataclass\n'
        'from enum import Enum, StrEnum\nfrom typing import TYPE_CHECKING, Literal, cast, final\n'
    )
    reasons = render_module(stubs / '_reasons.pyi', header, reasons_imports)
    reasons += '\n\n' + render_enum_of(stubs / '_app.pyi', 'CheckProblemCode') + '\n'
    (package / '_reasons.py').write_text(reasons)
    (package / '_outcomes.py').write_text(outcomes + runtime_names_of_aliases(outcomes, ('_reasons', '_codes'), ('_app', '_context', '_errors', '_runs')))
    (package / '_codes.py').write_text(codes + runtime_names_of_aliases(codes, ('_reasons',)))
    (package / '_transaction_codes.py').write_text(transaction_codes + runtime_names_of_aliases(transaction_codes, ('_reasons',)))
    (package / '_transaction_outcomes.py').write_text(
        transaction_outcomes + runtime_names_of_aliases(transaction_outcomes, ('_reasons', '_transaction_codes', '_outcomes'))
    )
    for name in ('_reasons.py', '_outcomes.py', '_codes.py', '_transaction_codes.py', '_transaction_outcomes.py'):
        doc_texts.apply_texts(package / name, stubs)
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
