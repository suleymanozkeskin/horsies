"""Compare a language projection of API v10 with the model, and report every difference.

The model (model/*.toml) is the master. For each call it checks, in the language's own names:
- the call exists on each surface of the model (async and blocking forms where the model says `blocking`), and the
  surface has no call that the model lacks;
- the parameter names, and which are required;
- the outcome set (names), per target kind of an overloaded call;
- the reason set of each failure outcome;
- the retry value of each reason (LostReply: the value of this call, by its key input);
- the exact code set of each coded reason class (and of CallerTransactionFailed.cause);
and, once: the outcome and reason types (names, retry, code), the code catalogs, and the held-call answers.

And, per language: the record fields, the closed unions (by variant), the per-verb held calls, and repeat per
Maybe kind (each Maybe that the model repeats, with its own retry).

Adapters: Python reads the stubs with `ast` (below). TypeScript runs `tests/typescript/parity/facts.ts` (the
TypeScript compiler API, through bun) and Rust imports `rust/tools/parity_facts.py`; each gives a facts object that
`parity_facts.py` compares with the model (the same facts as the Python adapter).

Usage: python3 -I tools/check_parity.py --language python|typescript|rust [--path <surface>]
Exit 0: no difference. Exit 1: differences (each printed). Exit 2: the adapter failed to read its projection.
"""

from __future__ import annotations

import argparse
import ast
import importlib.util
import json
import re
import subprocess
import sys
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import model as model_module  # noqa: E402
import parity_facts  # noqa: E402
import set_names  # noqa: E402

API_DIR = Path(__file__).resolve().parent.parent
TYPESCRIPT_FACTS = API_DIR / "tests" / "typescript" / "parity" / "facts.ts"
RUST_FACTS = API_DIR / "rust" / "tools" / "parity_facts.py"
# The surface each adapter reads when --path is not given: the spec's own projections. A client passes its own folder
# (Python), entry file (TypeScript) or crate folder (Rust).
DEFAULT_PATHS = {
    "python": API_DIR / "python" / "perennial",
    "typescript": API_DIR / "typescript" / "perennial.d.ts",
    "rust": API_DIR / "rust" / "perennial",
}
# The deepest chain of relative imports the Python adapter follows from the package's __init__.
PYTHON_IMPORT_DEPTH = 16
# The longest time the TypeScript facts script may take (it type-checks the d.ts once).
TYPESCRIPT_FACTS_TIMEOUT_SECONDS = 600
CODED = {"TransientError", "DeployError", "InvalidCall", "BuiltInFailure", "Cancelled", "DeadlinePassed"}
CATALOG_OF = {
    "TransientError": ("TransientCode",),
    "DeployError": ("DeployCode",),
    "InvalidCall": ("InvalidCallCode",),
    "BuiltInFailure": ("BuiltInCode", "WorkflowFailureCause"),
    "Cancelled": ("CancelCause",),
    "DeadlinePassed": ("DeadlineCause",),
    "CallerTransactionFailed": ("TransientCode", "DeployCode", "CallerTransactionCode"),
}
ENUM_CATALOGS = (
    "TransientCode", "DeployCode", "CallerTransactionCode", "InvalidCallCode", "ReasonCode", "BuiltInCode", "WorkflowFailureCause",
    "CancelCause", "DeadlineCause", "QuarantineReason", "CheckProblemCode",
)


@dataclass
class Report:
    differences: list[str] = field(default_factory=lambda: [])
    checked: dict[str, int] = field(default_factory=lambda: {})

    def add(self, kind: str, subject: str, text: str) -> None:
        self.differences.append(f"[{kind}] {subject}: {text}")

    def count(self, kind: str) -> None:
        self.checked[kind] = self.checked.get(kind, 0) + 1


# --- The Python projection, read with ast


@dataclass
class PyClass:
    name: str
    bases: list[str]
    type_params: list[tuple[str, str]]  # (name, bound text)
    methods: dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]]
    node: ast.ClassDef
    module: str


@dataclass
class PyPackage:
    classes: dict[str, PyClass]
    aliases: dict[str, tuple[list[str], ast.expr]]
    functions: dict[str, list[ast.FunctionDef]]

    def method(self, class_name: str, name: str) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
        """The overloads of a method, from the class or the first base that has it."""
        seen: set[str] = set()
        queue = [class_name]
        while queue:
            current = queue.pop(0)
            if current in seen or current not in self.classes:
                continue
            seen.add(current)
            found = self.classes[current].methods.get(name)
            if found:
                return found
            queue.extend(self.classes[current].bases)
        return []

    def public_methods(self, class_name: str) -> set[str]:
        names: set[str] = set()
        seen: set[str] = set()
        queue = [class_name]
        while queue:
            current = queue.pop(0)
            if current in seen or current not in self.classes:
                continue
            seen.add(current)
            names |= {n for n, defs in self.classes[current].methods.items()
                      if not n.startswith("_") and not any(_is_property(d) for d in defs)}
            queue.extend(self.classes[current].bases)
        return names


def _type_param_name(param: ast.type_param) -> str:
    if isinstance(param, (ast.TypeVar, ast.ParamSpec, ast.TypeVarTuple)):
        return param.name
    raise SystemExit(f"unknown type parameter form {ast.dump(param)}")


def _base_name(node: ast.expr) -> str:
    if isinstance(node, ast.Subscript):
        return _base_name(node.value)
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    return ast.unparse(node)


def _module_file(package_dir: Path, dotted: str) -> Path | None:
    """The file of a module of the package (`_app` -> `_app.pyi`, else `_app.py`, else `_app/__init__.py[i]`)."""
    base = package_dir.joinpath(*dotted.split(".")) if dotted else package_dir
    for candidate in (base.with_suffix(".pyi"), base.with_suffix(".py"), base / "__init__.pyi", base / "__init__.py"):
        if dotted and candidate.is_file():
            return candidate
    if not dotted:
        for candidate in (base / "__init__.pyi", base / "__init__.py"):
            if candidate.is_file():
                return candidate
    return None


# The modules that a program imports beside the package: the root does not import them.
PUBLIC_SUBMODULES = ("sets",)


def package_modules(package_dir: Path) -> list[Path]:
    """The files of the package's module tree in Python's execution order: a module's imports (relative `from .x import
    ...`, `from . import x`, absolute `<package>.x`) run depth first, in the order of the import statements, before the
    rest of the module's body, so the module comes after the modules it imports and the package __init__ comes last (after
    the PUBLIC_SUBMODULES too); a
    module that was reached once keeps its first place (a cycle does not run a module twice). At most PYTHON_IMPORT_DEPTH imports deep. No file is chosen by
    name."""
    start = _module_file(package_dir, "")
    if start is None:
        raise AdapterFailed(f"{package_dir} has no __init__.py or __init__.pyi")
    reached: list[Path] = []
    started: set[Path] = set()

    def visit(path: Path, dotted: str, depth: int) -> None:
        if path in started:
            return
        if depth > PYTHON_IMPORT_DEPTH:
            raise AdapterFailed(f"import depth bound reached at {path}")
        started.add(path)
        package = dotted if path.name.startswith("__init__") else dotted.rpartition(".")[0]
        for target in _imported_modules(ast.parse(path.read_text()), package, package_dir.name):
            found = _module_file(package_dir, target)
            if found is not None:
                visit(found, target, depth + 1)
        reached.append(path)

    visit(start, "", 0)
    for name in PUBLIC_SUBMODULES:
        found = _module_file(package_dir, name)
        if found is not None:
            visit(found, name, 0)
    return [path for path in reached if path != start] + [start]


def _imported_modules(tree: ast.Module, package: str, package_name: str) -> list[str]:
    """The modules of the package that one module imports, relative to the package root: relative imports, and
    absolute imports of `<package_name>.x` (`from perennial._app import X`, `import perennial._outcomes`)."""
    targets: list[str] = []
    prefix = package_name + "."
    for node in tree.body:
        match node:
            case ast.ImportFrom(level=0, module=str(module)) if module == package_name or module.startswith(prefix):
                inner = module[len(prefix):] if module.startswith(prefix) else ""
                targets.extend([inner] if inner else [alias.name for alias in node.names])
            case ast.ImportFrom(level=level, module=module) if level > 0:
                parts = package.split(".") if package else []
                parts = parts[: len(parts) - (level - 1)] if level > 1 else parts
                names = [module] if module else [alias.name for alias in node.names]
                targets.extend(".".join([*parts, *name.split(".")]) for name in names)
            case ast.Import(names=names):
                targets.extend(alias.name[len(prefix):] for alias in names if alias.name.startswith(prefix))
            case _:
                pass
    return targets


def _is_overload(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(
        (isinstance(d, ast.Name) and d.id == "overload") or (isinstance(d, ast.Attribute) and d.attr == "overload")
        for d in node.decorator_list
    )


def public_signatures(defs: list[ast.FunctionDef | ast.AsyncFunctionDef]) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    """The public signatures of one name, as pyright reads them: the last binding wins; an `@overload` group is its
    overloads, and the implementation that closes the group is no public signature."""
    kept: list[ast.FunctionDef | ast.AsyncFunctionDef] = []
    closed = True
    for node in defs:
        if _is_overload(node):
            kept = [] if closed else kept
            kept.append(node)
            closed = False
        elif kept and not closed:
            closed = True  # the implementation of the group
        else:
            kept = [node]
            closed = True
    return kept


def _is_property(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(isinstance(d, ast.Name) and d.id == "property" for d in node.decorator_list)


Binding = PyClass | tuple[list[str], ast.expr] | list[ast.FunctionDef]


def _py_class(node: ast.ClassDef, module: str) -> PyClass:
    methods: dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]] = {}
    for item in node.body:
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
            methods.setdefault(item.name, []).append(item)
    methods = {name: public_signatures(defs) for name, defs in methods.items()}
    params = [
        (_type_param_name(p), ast.unparse(p.bound) if isinstance(p, ast.TypeVar) and p.bound is not None else "")
        for p in node.type_params
    ]
    return PyClass(node.name, [_base_name(b) for b in node.bases], params, methods, node, module)


def _import_sources(node: ast.stmt, package: str, package_name: str) -> list[tuple[str, list[tuple[str, str]] | None]]:
    """The module of the package that one import statement reads, with the (name, bound as) pairs it binds from that
    module's namespace (None for `*`). A module that is only named (`import x`, `from . import x`) binds no class."""
    prefix = package_name + "."
    match node:
        case ast.ImportFrom(level=0, module=str(module)) if module == package_name or module.startswith(prefix):
            inner = module[len(prefix):] if module.startswith(prefix) else ""
            return [(inner, _alias_pairs(node))]
        case ast.ImportFrom(level=level, module=str(module)) if level > 0:
            parts = package.split(".") if package else []
            parts = parts[: len(parts) - (level - 1)] if level > 1 else parts
            return [(".".join([*parts, *module.split(".")]), _alias_pairs(node))]
        case _:
            return []


def _alias_pairs(node: ast.ImportFrom) -> list[tuple[str, str]] | None:
    if any(alias.name == "*" for alias in node.names):
        return None
    return [(alias.name, alias.asname or alias.name) for alias in node.names]


def _module_namespace(path: Path, dotted: str, package_dir: Path, done: dict[Path, dict[str, Binding]]) -> dict[str, Binding]:
    """What the module binds when it runs: imported names (from the namespaces of the modules it imports, which ran
    before), then its own classes, type aliases and functions, in statement order; the last binding of a name wins."""
    package = dotted if path.name.startswith("__init__") else dotted.rpartition(".")[0]
    namespace: dict[str, Binding] = {}
    functions: dict[str, list[ast.FunctionDef]] = {}
    for node in ast.parse(path.read_text()).body:
        for target, pairs in _import_sources(node, package, package_dir.name):
            source_file = _module_file(package_dir, target)
            source = done.get(source_file) if source_file is not None else None
            if source is None:
                continue
            if pairs is None:
                namespace.update({n: b for n, b in source.items() if not n.startswith("_")})
            else:
                namespace.update({bound: source[name] for name, bound in pairs if name in source})
        match node:
            case ast.ClassDef():
                namespace[node.name] = _py_class(node, path.name)
            case ast.TypeAlias():
                namespace[node.name.id] = ([_type_param_name(p) for p in node.type_params], node.value)
            case ast.FunctionDef():
                functions.setdefault(node.name, []).append(node)
                namespace[node.name] = [f for f in public_signatures(list(functions[node.name])) if isinstance(f, ast.FunctionDef)]
            case _:
                pass
    return namespace


def load_python(package_dir: Path) -> PyPackage:
    """The package's classes, aliases and functions. Every module is read in execution order (the last binding of a
    name wins); a name that the package __init__ binds is the binding Python gives it there, through its imports."""
    modules = package_modules(package_dir)
    done: dict[Path, dict[str, Binding]] = {}
    classes: dict[str, PyClass] = {}
    aliases: dict[str, tuple[list[str], ast.expr]] = {}
    functions: dict[str, list[ast.FunctionDef]] = {}
    for path in modules:
        dotted = ".".join(path.relative_to(package_dir).with_suffix("").parts)
        dotted = dotted.removesuffix("__init__").rstrip(".") if dotted.endswith("__init__") else dotted
        done[path] = _module_namespace(path, dotted, package_dir, done)
    for path in modules:
        for name, binding in done[path].items():
            match binding:
                case PyClass():
                    classes[name] = binding
                case tuple():
                    aliases[name] = binding
                case list():
                    functions[name] = binding
    init_namespace = done[modules[-1]]
    for name, binding in init_namespace.items():
        match binding:
            case PyClass():
                classes[name] = binding
            case tuple():
                aliases[name] = binding
            case list():
                functions[name] = binding
    return PyPackage(classes, aliases, functions)


# --- Resolving a return annotation into outcomes, reasons, retry values and codes


@dataclass(frozen=True)
class Use:
    """One member of a resolved union: a class name and its type arguments (as expressions)."""
    name: str
    args: tuple[ast.expr, ...]


def _union_members(node: ast.expr) -> list[ast.expr]:
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
        return _union_members(node.left) + _union_members(node.right)
    return [node]


def _subscript_args(node: ast.Subscript) -> tuple[ast.expr, ...]:
    if isinstance(node.slice, ast.Tuple):
        return tuple(node.slice.elts)
    return (node.slice,)


class Resolver:
    def __init__(self, package: PyPackage) -> None:
        self.package = package

    def flatten(self, node: ast.expr, depth: int = 0) -> list[Use]:
        """The union members of a type, through type aliases (substituting their parameters)."""
        if depth > 40:
            raise SystemExit(f"alias depth bound reached at {ast.unparse(node)}")
        out: list[Use] = []
        for member in _union_members(node):
            if isinstance(member, ast.Subscript):
                name = _base_name(member.value)
                args = _subscript_args(member)
            elif isinstance(member, (ast.Name, ast.Attribute)):
                name = _base_name(member)
                args = ()
            elif isinstance(member, ast.Constant) and member.value is None:
                out.append(Use("None", ()))
                continue
            else:
                out.append(Use(ast.unparse(member), ()))
                continue
            alias = self.package.aliases.get(name)
            if alias is not None and name != "Literal":
                params, value = alias
                substituted = _substitute(value, dict(zip(params, args)))
                out.extend(self.flatten(substituted, depth + 1))
            else:
                out.append(Use(name, args))
        return out

    def literal_members(self, node: ast.expr) -> set[str]:
        """The member names of a Literal type (through aliases): `Literal[TransientCode.X, ...]` -> {"TransientCode.X"}."""
        names: set[str] = set()
        for use in self.flatten(node):
            if use.name == "Literal":
                for arg in use.args:
                    names.add(ast.unparse(arg))
            elif use.name in CATALOG_TO_ALL:
                names |= {f"{use.name}.{m}" for m in CATALOG_TO_ALL[use.name]}
            else:
                names.add(use.name)
        return names

    def reason_arg_index(self, class_name: str) -> int | None:
        cls = self.package.classes.get(class_name)
        if cls is None:
            return None
        for index, (_, bound) in enumerate(cls.type_params):
            if "Reason" in bound:
                return index
        return None

    def reasons_of(self, use: Use) -> list[Use]:
        """The reason uses carried by one outcome use (empty for an outcome with no reason)."""
        if use.name == "Err":
            return self.flatten(use.args[0]) if use.args else []
        index = self.reason_arg_index(use.name)
        if index is not None:
            if index < len(use.args):
                return self.flatten(use.args[index])
            cls = self.package.classes[use.name]
            return [Use(f"<default {cls.type_params[index][1]}>", ())]
        cls = self.package.classes.get(use.name)
        if cls is None:
            return []
        if "reason" in cls.methods:
            returns = cls.methods["reason"][0].returns
            if returns is not None:
                return self.flatten(returns)
        # A dataclass field `reason: X` is the same public attribute as a read-only property (rule 3).
        for item in cls.node.body:
            match item:
                case ast.AnnAssign(target=ast.Name(id="reason"), annotation=annotation):
                    return self.flatten(annotation)
                case _:
                    pass
        return []

    def retry_of_class(self, class_name: str) -> str | None:
        """The fixed retry value of a reason class (through its bases), or None when it is generic."""
        seen: set[str] = set()
        queue = [class_name]
        while queue:
            current = queue.pop(0)
            cls = self.package.classes.get(current)
            if cls is None or current in seen:
                continue
            seen.add(current)
            for item in cls.methods.get("retry", []):
                if item.returns is not None:
                    text = ast.unparse(item.returns)
                    match = re.fullmatch(r"Literal\[RetryCondition\.([A-Z_]+)\]", text)
                    if match:
                        return match.group(1)
                    if current == class_name and text in {p for p, _ in cls.type_params}:
                        return "BY_CALL"
            queue.extend(cls.bases)
        return None

    def code_of_class(self, class_name: str) -> str | None:
        cls = self.package.classes.get(class_name)
        if cls is None:
            return None
        for item in cls.methods.get("code", []):
            if item.returns is not None:
                match = re.fullmatch(r"Literal\[ReasonCode\.([A-Z_]+)\]", ast.unparse(item.returns))
                if match:
                    return match.group(1)
        return None


CATALOG_TO_ALL: dict[str, tuple[str, ...]] = {}


def _substitute(node: ast.expr, mapping: dict[str, ast.expr]) -> ast.expr:
    class Sub(ast.NodeTransformer):
        def visit_Name(self, node: ast.Name) -> ast.AST:
            return mapping.get(node.id, node)

    return Sub().visit(ast.parse(ast.unparse(node), mode="eval").body)


# --- Checks


TARGET_MARKERS = {
    "task": ("TaskRunRef", "AnyTaskRunRef", "Task[", "DatabaseStepTask"),
    "durable": ("DurableRunRef", "AnyDurableRunRef", "DurableFunction["),
    "graph": ("GraphRunRef", "AnyGraphRunRef", "Graph["),
    "workflow": ("AnyWorkflowRunRef",),
}
NEUTRAL_TO_ANNOTATION = {"none": "None", "ChangeToken": "ChangeToken", "step number": "int", "node id": "str"}


def _params(func: ast.FunctionDef | ast.AsyncFunctionDef) -> list[tuple[str, ast.expr | None, bool]]:
    """(name, annotation, required) of the parameters, without self and cls."""
    args = func.args
    out: list[tuple[str, ast.expr | None, bool]] = []
    positional = args.posonlyargs + args.args
    first_default = len(positional) - len(args.defaults)
    for index, arg in enumerate(positional):
        if arg.arg in ("self", "cls"):
            continue
        out.append((arg.arg, arg.annotation, index < first_default))
    if args.vararg is not None:
        out.append((args.vararg.arg, args.vararg.annotation, False))
    for arg, default in zip(args.kwonlyargs, args.kw_defaults):
        out.append((arg.arg, arg.annotation, default is None))
    return out


def _target_of(func: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    params = _params(func)
    if not params or params[0][1] is None:
        return set()
    text = ast.unparse(params[0][1])
    found = {target for target, marks in TARGET_MARKERS.items() if any(mark in text for mark in marks)}
    if "workflow" in found:
        found |= {"durable", "graph"}
    return found


def select_overloads(call: model_module.Call, overloads: list[ast.FunctionDef | ast.AsyncFunctionDef]
                     ) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    chosen = list(overloads)
    if call.repeat_of is not None:
        chosen = [f for f in chosen if _params(f) and call.repeat_of + "[" in ast.unparse(_params(f)[0][1] or ast.Name("x"))]
    wanted: set[str] = set(call.targets) - {"workflow"} if call.targets else set()
    if "workflow" in call.targets:
        wanted |= {"durable", "graph"}
    if wanted and len(chosen) > 1:
        by_target = [f for f in chosen if _target_of(f) and _target_of(f) <= wanted | {"workflow"}]
        if by_target:
            chosen = by_target
    for item in call.inputs:
        annotation = NEUTRAL_TO_ANNOTATION.get(str(item.get("type")))
        if annotation is None or len(chosen) <= 1:
            continue
        narrowed: list[ast.FunctionDef | ast.AsyncFunctionDef] = []
        for func in chosen:
            for name, node, _ in _params(func):
                if name == item["name"] and node is not None and ast.unparse(node) == annotation:
                    narrowed.append(func)
        if narrowed:
            chosen = narrowed
    return chosen


def expected_lost_retry(call: model_module.Call, func: ast.FunctionDef | ast.AsyncFunctionDef) -> str | None:
    rule = call.lost_reply
    if rule is None:
        return None
    if rule.fixed is not None:
        return rule.fixed
    for name, node, _ in _params(func):
        if name == rule.key_input and node is not None:
            return rule.without_key if ast.unparse(node) == "None" else rule.with_key
    return None


def _is_keyed_form(call: model_module.Call, func: ast.FunctionDef | ast.AsyncFunctionDef) -> bool | None:
    """Whether `func` is the overload with the key input of the call; `None` for a call whose lost reply has one rule."""
    rule = call.lost_reply
    if rule is None or rule.fixed is not None:
        return None
    return expected_lost_retry(call, func) == rule.with_key


def _return_node(func: ast.FunctionDef | ast.AsyncFunctionDef, family: str) -> ast.expr | None:
    node = func.returns
    if node is None:
        return None
    if family == "member" and isinstance(node, ast.Subscript) and _base_name(node.value) in ("WaitAllMember", "WaitMember"):
        return _subscript_args(node)[0]
    return node


def check_call_surface(call: model_module.Call, class_name: str, overloads: list[ast.FunctionDef | ast.AsyncFunctionDef],
                       model: model_module.Model, resolver: Resolver, report: Report) -> None:
    subject = f"{call.id} @ {class_name}.{call.name}"
    chosen = select_overloads(call, overloads)
    if not chosen:
        report.add("call", subject, f"no overload for targets {list(call.targets)} / {call.repeat_of}")
        return
    _check_inputs(call, chosen, subject, report)
    if call.family in ("value", "builder"):
        return
    if call.family in ("progress", "lifecycle"):
        for func in chosen:
            returned = ast.unparse(func.returns) if func.returns is not None else "?"
            if returned != (call.plain_answer or "None"):
                report.add("outcome", subject, f"the model gives the answer {call.plain_answer or 'nothing'}; it returns {returned}")
        report.count("call")
        return
    if call.per_verb:
        _check_per_verb(call, overloads, model, resolver, report, subject)
        report.count("call")
        return
    if call.family == "durable_wait":
        named = {use.name for use in call.outcomes if not use.name.startswith("@")}
        if named and named != {"TimeReached"}:
            found_names: set[str] = set()
            for func in chosen:
                if func.returns is not None:
                    type_params = {_type_param_name(p) for p in func.type_params}
                    found_names |= {u.name for u in resolver.flatten(func.returns) if u.name not in type_params}
            for name in sorted(named - found_names):
                report.add("outcome", subject, f"missing answer {name}")
            for name in sorted(found_names - named):
                report.add("outcome", subject, f"extra answer {name}")
        elif not any(func.returns is not None and "TimeReached" in ast.unparse(func.returns) for func in chosen):
            report.add("outcome", subject, "no overload gives TimeReached")
        report.count("call")
        return
    expected = _expected_outcomes(call, model)
    for func in chosen:
        node = _return_node(func, call.family)
        if node is None:
            report.add("outcome", subject, "no return annotation")
            continue
        type_params = {_type_param_name(p) for p in func.type_params}
        uses = resolver.flatten(node)
        _compare_outcomes(call, expected, uses, type_params, subject, resolver, report, func, model)
    report.count("call")


def _check_per_verb(call: model_module.Call, overloads: list[ast.FunctionDef | ast.AsyncFunctionDef],
                    model: model_module.Model, resolver: Resolver, report: Report, subject: str) -> None:
    """app.held_answer: one overload per held verb, chosen by its held type, gives that verb's answers."""
    for verb, held in sorted(model.held_answers.items()):
        type_name = model.held_calls[verb]
        chosen = [f for f in overloads if _params(f) and re.match(rf"{type_name}\b(?!\w)",
                  ast.unparse(_params(f)[0][1] or ast.Name("x")))]
        if not chosen:
            report.add("call", f"{subject} [{verb}]", f"no overload for {type_name}")
            continue
        expected = _expected_outcomes(call, model)
        _ = expected.pop("@held_answer", None)
        for use in held:
            expected.setdefault(use.name, set()).update(use.reasons)
        for func in chosen:
            if func.returns is None:
                report.add("outcome", f"{subject} [{verb}]", "no return annotation")
                continue
            type_params = {_type_param_name(p) for p in func.type_params}
            _compare_outcomes(call, expected, resolver.flatten(func.returns), type_params, f"{subject} [{verb}]",
                              resolver, report, func, model)


def _expected_outcomes(call: model_module.Call, model: model_module.Model) -> dict[str, set[str]]:
    expected: dict[str, set[str]] = {}
    for use in call.outcomes:
        if use.name == "@held_answer":
            continue
        expected.setdefault(use.name, set()).update(use.reasons)
    return expected


def _compare_outcomes(call: model_module.Call, expected: dict[str, set[str]], uses: list[Use], type_params: set[str],
                      subject: str, resolver: Resolver, report: Report, func: ast.FunctionDef | ast.AsyncFunctionDef,
                      model: model_module.Model) -> None:
    found: dict[str, set[str]] = {}
    found_codes: dict[str, set[str]] = {}
    lost_retries: set[str] = set()
    for use in uses:
        if use.name == "Never":
            continue
        if use.name in type_params or (use.name not in resolver.package.classes and len(use.name) <= 2):
            pseudo = "@declared" if "@declared" in expected else use.name
            found[pseudo] = found.get(pseudo, set())
            continue
        found[use.name] = found.get(use.name, set())
        for reason in resolver.reasons_of(use):
            found[use.name].add(reason.name)
            if reason.name in CODED or reason.name == "CallerTransactionFailed":
                codes = resolver.literal_members(reason.args[0]) if reason.args else {
                    f"{cat}.{m}" for cat in CATALOG_OF[reason.name] for m in model.catalogs[cat]}
                found_codes.setdefault(reason.name, set()).update(codes)
            if reason.name == "LostReply":
                if reason.args:
                    lost_retries |= {m.split(".")[-1] for m in resolver.literal_members(reason.args[0])}
                else:
                    lost_retries |= {"SAME_CALL_AGAIN", "ONLY_AS_REPEAT", "SAME_CALL_READS_THE_STATE"}
    form = model_module.outcomes_of_form(call.outcomes, model.outcomes, _is_keyed_form(call, func))
    of_the_other_form = {use.name for use in call.outcomes} - {use.name for use in form}
    expected = {name: reasons for name, reasons in expected.items() if name not in of_the_other_form}
    expected_names = set(expected)
    found_names = set(found)
    for name in sorted(expected_names - found_names):
        report.add("outcome", subject, f"missing outcome {name}")
    for name in sorted(found_names - expected_names):
        report.add("outcome", subject, f"extra outcome {name}")
    for name in sorted(expected_names & found_names):
        want = expected.get(name, set())
        have = found.get(name, set())
        for reason in sorted(want - have):
            report.add("reason", subject, f"{name} lacks reason {reason}")
        for reason in sorted(have - want):
            report.add("reason", subject, f"{name} has extra reason {reason}")
        report.count("outcome")
    for reason, model_codes in call.codes.items():
        if reason not in found_codes:
            continue
        want = {code for code in model_codes}
        have = {member.split(".")[-1] for member in found_codes[reason]}
        for code in sorted(want - have):
            report.add("code", subject, f"{reason} lacks code {code}")
        for code in sorted(have - want):
            report.add("code", subject, f"{reason} has extra code {code}")
        report.count("code set")
    for reason in found_codes:
        if reason not in call.codes:
            report.add("code", subject, f"{reason} has codes and the model gives the call no codes for it")
    if "LostReply" in {r for rs in expected.values() for r in rs}:
        want_retry = expected_lost_retry(call, func)
        if want_retry is not None and lost_retries != {want_retry}:
            report.add("retry", subject, f"LostReply retry {sorted(lost_retries)}, model {want_retry}")
        report.count("lost reply retry")


def _check_inputs(call: model_module.Call, chosen: list[ast.FunctionDef | ast.AsyncFunctionDef], subject: str,
                  report: Report) -> None:
    """The parameter names of the chosen overloads together, and which are required in every overload. A parameter
    that selects an overload (a key input, `after`, `step`) and a variadic parameter keep the model's choice."""
    model_names = [str(item["name"]) for item in call.inputs]
    if not model_names:
        return
    selectors = {str(i["name"]) for i in call.inputs if str(i.get("type")) in NEUTRAL_TO_ANNOTATION}
    if call.lost_reply is not None and call.lost_reply.key_input is not None:
        selectors.add(call.lost_reply.key_input)
    names: dict[str, bool] = {}
    variadic: set[str] = set()
    for func in chosen:
        if func.args.vararg is not None:
            variadic.add(func.args.vararg.arg)
        for name, _, required in _params(func):
            names[name] = names.get(name, True) and required
    for func in chosen:
        present = {name for name, _, _ in _params(func)}
        for name in names:
            if name not in present:
                names[name] = False
    for name in model_names:
        if name not in names and call.family != "durable_wait":
            report.add("input", subject, f"missing parameter {name}")
    for name, required in names.items():
        if name not in model_names:
            if call.family != "durable_wait":
                report.add("input", subject, f"extra parameter {name}")
            continue
        if name in selectors or name in variadic:
            continue
        item = next(i for i in call.inputs if i["name"] == name)
        model_required = "default" not in item
        if model_required != required:
            report.add("input", subject, f"parameter {name}: required {required}, model {model_required}")
    report.count("input list")


def check_types(model: model_module.Model, package: PyPackage, resolver: Resolver, report: Report) -> None:
    for name, reason in model.reasons.items():
        cls = package.classes.get(name)
        if cls is None:
            report.add("reason", name, "no class")
            continue
        retry = resolver.retry_of_class(name)
        if retry != reason["retry"]:
            report.add("retry", name, f"retry {retry}, model {reason['retry']}")
        code = reason.get("code")
        if code is not None and resolver.code_of_class(name) != code:
            report.add("reason", name, f"code {resolver.code_of_class(name)}, model {code}")
        report.count("reason type")
    reason_classes = {n for n in package.classes if _is_reason(package, n)}
    for name in sorted(reason_classes - set(model.reasons)):
        if not name.startswith("_"):
            report.add("reason", name, "a Reason class that the model lacks")
    # Every model outcome has its class (found by name in the module tree). An outcome class that no call gives is not
    # a parity difference; the call checks report every outcome a call gives that the model lacks.
    python_outcomes = {name for name in model.outcomes if "python" in model.outcome_languages(name)}
    outcome_classes = set(package.classes) & python_outcomes
    for name in sorted(python_outcomes - outcome_classes):
        report.add("outcome", name, "no class")
    report.checked["outcome type"] = len(python_outcomes & outcome_classes)


def _is_reason(package: PyPackage, name: str) -> bool:
    seen: set[str] = set()
    queue = list(package.classes[name].bases)
    while queue:
        current = queue.pop(0)
        if current == "Reason":
            return True
        if current in seen or current not in package.classes:
            continue
        seen.add(current)
        queue.extend(package.classes[current].bases)
    return False


def check_catalogs(model: model_module.Model, package: PyPackage, report: Report) -> None:
    for name in ENUM_CATALOGS + ("RetryCondition",):
        cls = package.classes.get(name)
        if cls is None:
            report.add("catalog", name, "no enum")
            continue
        members = [
            t.id for item in cls.node.body if isinstance(item, ast.Assign) for t in item.targets
            if isinstance(t, ast.Name)
        ]
        match name:
            case "RetryCondition":
                want = list(model.retry)
            case "CheckProblemCode":
                want = sorted(parity_facts.language_check_codes(model, "python"))
            case _:
                want = list(model.catalogs[name])
        for code in sorted(set(want) - set(members)):
            report.add("catalog", name, f"lacks {code}")
        for code in sorted(set(members) - set(want)):
            report.add("catalog", name, f"has extra {code}")
        if "StrEnum" not in cls.bases:
            report.add("catalog", name, "is not a StrEnum")
        report.count("catalog")


def check_records(model: model_module.Model, package: PyPackage, report: Report) -> None:
    """The fields of each model record and the members of each model enum, and the outcome kinds."""
    for name, record in model.records.items():
        cls = package.classes.get(name)
        if cls is None:
            report.add("record", name, "no class")
            continue
        fields = {
            item.target.id for item in cls.node.body if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name)
        }
        fields |= {
            item.name for item in cls.node.body if isinstance(item, ast.FunctionDef)
            and any(isinstance(d, ast.Name) and d.id == "property" for d in item.decorator_list)
        }
        for field_name in record["fields"]:
            if field_name not in fields:
                report.add("record", name, f"lacks field {field_name}")
        for field_name in sorted(fields - set(record["fields"])):
            report.add("record", name, f"has extra field {field_name}")
        annotations = {
            item.target.id: ast.unparse(item.annotation) for item in cls.node.body
            if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name)
        }
        for field_name, type_name in record.get("types", {}).items():
            expected = "str" if type_name == "text" else type_name
            if re.fullmatch(r"\w+", type_name) and annotations.get(field_name) != expected:
                report.add("record", name, f"field {field_name}: {annotations.get(field_name)}, model {type_name}")
        report.count("record")
    for name, union in model.unions.items():
        alias_name = union.get("python", name)
        alias = package.aliases.get(alias_name)
        if alias is None:
            report.add("union", name, f"no alias {alias_name}")
            continue
        members = {_base_name(member) for member in _union_members(alias[1])}
        want = {variant["name"] for variant in union["variants"]}
        for member in sorted(want - members):
            report.add("union", name, f"lacks {member}")
        for member in sorted(members - want):
            report.add("union", name, f"has extra {member}")
        report.count("union")
    for name, enum in model.enums.items():
        _compare_enum(package, name, tuple(enum["members"]), report)
    _compare_enum(package, "OutcomeKind", model.outcome_kinds(), report)


RAW_RUN_IDS = frozenset({"TaskRunId", "WorkflowRunId"})


def check_run_fields(package: PyPackage, report: Report) -> None:
    """A public attribute `run` is a run ref or a fact about a run. An attribute that is a raw run id is `run_id`."""
    for name, cls in sorted(package.classes.items()):
        for item in cls.node.body:
            annotation: ast.expr | None = None
            if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name) and item.target.id == "run":
                annotation = item.annotation
            elif isinstance(item, ast.FunctionDef) and item.name == "run" and _is_property(item):
                annotation = item.returns
            if annotation is None:
                continue
            report.count("run field")
            if any(_base_name(member) in RAW_RUN_IDS for member in _union_members(annotation)):
                report.add("run field", name, f"`run` is {ast.unparse(annotation)}: a raw run id is `run_id`")


def check_text_forms(model: model_module.Model, package: PyPackage, report: Report) -> None:
    """Every variant class of a union with a text form has `__str__` (the one Python spelling of the text form)."""
    for name, union in model.unions.items():
        for variant in union["variants"]:
            if "text" not in variant:
                continue
            cls = package.classes.get(variant["name"])
            if cls is None or "__str__" not in cls.methods:
                report.add("text form", f"{name}.{variant['name']}", "has no __str__")
            report.count("text form")


def _definition_words(definition: str) -> set[str]:
    """The definition type names of a model found value (`Task or DatabaseStepTask`)."""
    return {word for word in re.split(r"\s+or\s+|,\s*", definition) if word}


def _definition_names(resolver: Resolver, annotation: ast.expr | None) -> set[str]:
    """The definition type names of the `definition` parameter of an overload (none: no such parameter). A signal is
    declared as a class, so its annotation is `type[S]`."""
    if annotation is None:
        return set()
    return {"Signal" if use.name == "type" else use.name for use in resolver.flatten(annotation)}


def check_found_values(model: model_module.Model, package: PyPackage, resolver: Resolver, report: Report) -> None:
    """The end reasons inside the Found value of `app.step`: for each overload by its definition kind, the reasons of the
    `NotCompleted` ends of the `StepState` and the exact codes of each coded reason."""
    state_class = package.classes.get("StepState")
    if state_class is None:
        report.add("found value", "StepState", "no class")
        return
    defaults = [getattr(param, "default_value", None) for param in state_class.node.type_params]
    for class_name in python_surface_classes(model, "app"):
        for key, value in model.found_values.items():
            seen = 0
            for func in package.method(class_name, "step"):
                definition = {name: note for name, note, _ in _params(func)}.get("definition")
                if _definition_names(resolver, definition) != _definition_words(value.definition):
                    continue
                seen += 1
                subject = f"{class_name}.step({value.definition})"
                end_node = _step_end_argument(resolver, func, defaults)
                if end_node is None:
                    report.add("found value", subject, "the return type has no StepState")
                    continue
                _compare_found_value(value, resolver, end_node, subject, report)
            if seen == 0:
                report.add("found value", f"{class_name}.step", f"no overload for {value.definition} ({key})")


def _step_end_argument(resolver: Resolver, func: ast.FunctionDef | ast.AsyncFunctionDef, defaults: list[ast.expr | None]
                       ) -> ast.expr | None:
    """The `End` type argument of the `StepState` that an overload returns (its default when the overload gives none)."""
    if func.returns is None:
        return None
    for found in resolver.flatten(func.returns):
        if found.name != "Found" or not found.args:
            continue
        for use in resolver.flatten(found.args[0]):
            if use.name == "StepState":
                return use.args[2] if len(use.args) > 2 else defaults[2]
    return None


def _compare_found_value(value: model_module.FoundValue, resolver: Resolver, end_node: ast.expr, subject: str,
                         report: Report) -> None:
    have: dict[str, set[str] | None] = {}
    for end in resolver.flatten(end_node):
        if end.name != "NotCompleted" or not end.args:
            report.add("found value", subject, f"an end that is no NotCompleted: {end.name}")
            continue
        for reason in resolver.flatten(end.args[0]):
            have[reason.name] = ({code.split(".")[-1] for code in resolver.literal_members(reason.args[0])}
                                 if reason.args else None)
    for name in sorted(set(value.reasons) - set(have)):
        report.add("found value", subject, f"lacks the reason {name}")
    for name in sorted(set(have) - set(value.reasons)):
        report.add("found value", subject, f"has the reason {name} that the model lacks")
    for name, codes in value.codes.items():
        got = have.get(name)
        if got is None:
            report.add("found value", subject, f"{name} has no exact codes (model: {len(codes)})")
            continue
        for code in sorted(set(codes) - got):
            report.add("found value", subject, f"{name} lacks the code {code}")
        for code in sorted(got - set(codes)):
            report.add("found value", subject, f"{name} has the code {code} that the model lacks")
    report.count("found value")


def _compare_enum(package: PyPackage, name: str, want: tuple[str, ...], report: Report) -> None:
    cls = package.classes.get(name)
    if cls is None:
        report.add("catalog", name, "no enum")
        return
    members = {t.id for item in cls.node.body if isinstance(item, ast.Assign) for t in item.targets if isinstance(t, ast.Name)}
    for member in sorted(set(want) - members):
        report.add("catalog", name, f"lacks {member}")
    for member in sorted(members - set(want)):
        report.add("catalog", name, f"has extra {member}")
    report.count("catalog")


def check_repeat(model: model_module.Model, package: PyPackage, report: Report) -> None:
    """Repeat per Maybe kind: app.repeat takes the Maybe outcomes that the model repeats, each with its own retry."""
    taken: dict[str, set[str]] = {}
    for class_name in ("AsyncPerennial", "Perennial"):
        for func in package.method(class_name, "repeat"):
            params = _params(func)
            if not params or params[0][1] is None:
                continue
            node = params[0][1]
            maybe = _base_name(node)
            args = _subscript_args(node) if isinstance(node, ast.Subscript) else ()
            retry = ast.unparse(args[-1]) if args else "any"
            taken.setdefault(maybe, set()).add({"LostReplyOnlyAsRepeat": "ONLY_AS_REPEAT",
                                                "LostReplyCallAgain": "SAME_CALL_AGAIN"}.get(retry, retry))
    for (maybe, retry), want in sorted(parity_facts.expected_repeat(model).items()):
        have = retry in taken.get(maybe, set())
        if have != want:
            report.add("repeat", f"{maybe} {retry}", f"repeatable {have}, model {want}")
        report.count("repeat per Maybe kind")


def check_held_answers(model: model_module.Model, package: PyPackage, resolver: Resolver, report: Report) -> None:
    for verb, type_name in model.held_calls.items():
        if type_name not in package.classes:
            report.add("held answer", verb, f"no held call class {type_name}")
    facts = {
        item.name for item in package.classes["HeldCall"].node.body if isinstance(item, ast.FunctionDef)
        and any(isinstance(d, ast.Name) and d.id == "property" for d in item.decorator_list)
    }
    want = model_module.shared_fields(model, "HeldCall")
    if facts != want:
        report.add("held call", "HeldCall", f"properties {sorted(facts)}, model {sorted(want)}")
    report.count("held call")
    for name, uses in model.held_answers.items():
        alias = set_names.ruled_name(set_names.load(), "Held", name, "Answer")
        if alias not in package.aliases:
            report.add("held answer", name, f"no alias {alias}")
            continue
        params, _ = package.aliases[alias]
        node = ast.parse(f"{alias}[{', '.join('X' + p for p in params)}]", mode="eval").body
        found: dict[str, set[str]] = {}
        for use in resolver.flatten(node):
            found.setdefault(use.name, set()).update(r.name for r in resolver.reasons_of(use))
        expected = {use.name: set(use.reasons) for use in uses}
        if set(found) != set(expected):
            report.add("held answer", name, f"outcomes {sorted(found)}, model {sorted(expected)}")
        for outcome in set(found) & set(expected):
            if found[outcome] != expected[outcome]:
                report.add("held answer", name, f"{outcome} reasons {sorted(found[outcome])}, model {sorted(expected[outcome])}")
        report.count("held answer")


def python_surface_classes(model: model_module.Model, surface: str) -> list[str]:
    names = model.surfaces[surface]["python"]
    out: list[str] = []
    for key in ("async", "blocking", "plain"):
        value = names.get(key)
        if value is not None:
            out.extend(value.split())
    return out


def run_python(model: model_module.Model, package_dir: Path) -> Report:
    report = Report()
    package = load_python(package_dir)
    for catalog in ENUM_CATALOGS:
        CATALOG_TO_ALL[catalog] = model.catalogs[catalog]
    resolver = Resolver(package)
    check_catalogs(model, package, report)
    check_types(model, package, resolver, report)
    check_held_answers(model, package, resolver, report)
    check_records(model, package, report)
    check_run_fields(package, report)
    check_text_forms(model, package, report)
    check_found_values(model, package, resolver, report)
    check_repeat(model, package, report)
    model_calls_by_class: dict[str, set[str]] = {}
    for call in model.calls:
        if "python" not in call.languages:
            report.checked["skipped (another language)"] = report.checked.get("skipped (another language)", 0) + 1
            continue
        for surface in call.surfaces:
            if surface == "module":
                if call.name not in package.functions:
                    report.add("call", call.id, f"no module function {call.name}")
                else:
                    check_call_surface(call, "perennial", list(package.functions[call.name]), model, resolver, report)
                continue
            if surface == "lost_call":
                continue
            names = model.surfaces[surface]["python"]
            targets = [names["async"]] + ([names["blocking"]] if call.blocking and "blocking" in names else []) \
                if "async" in names else names["plain"].split()
            for class_name in targets:
                model_calls_by_class.setdefault(class_name, set()).add(call.name)
                if class_name not in package.classes:
                    report.add("call", call.id, f"no class {class_name}")
                    continue
                overloads = package.method(class_name, call.name)
                if not overloads:
                    report.add("call", call.id, f"no method {class_name}.{call.name}")
                    continue
                check_call_surface(call, class_name, overloads, model, resolver, report)
    # A recorded form of a call (model/forms-python.toml) names a member of its owners.
    for form in model.forms.get("python", {}).get("form", []):
        if form["kind"] == "owner":
            continue
        for owner in form.get("owners", []):
            if owner in model_calls_by_class:
                names = set(form.get("names", []))
                for missing in sorted(names - package.public_methods(owner)):
                    report.add("surface", owner, f"method {missing} of a recorded form is not there")
                model_calls_by_class[owner].update(names)
    for class_name, names in sorted(model_calls_by_class.items()):
        for method in sorted(package.public_methods(class_name) - names):
            report.add("surface", class_name, f"method {method} is not in the model")
    return report


def run_typescript(model: model_module.Model, entry: Path) -> Report:
    """The TypeScript facts of the package whose entry file is `entry` (tests/typescript/parity/facts.ts reads the
    exported names of that entry through the TypeScript compiler, under bun) compared with the model."""
    report = Report()
    try:
        done = subprocess.run(["bun", str(TYPESCRIPT_FACTS), str(entry)], cwd=TYPESCRIPT_FACTS.parent, capture_output=True,
                              text=True, timeout=TYPESCRIPT_FACTS_TIMEOUT_SECONDS, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise AdapterFailed(f"bun {TYPESCRIPT_FACTS.name}: {error}") from error
    if done.returncode != 0:
        raise AdapterFailed(f"bun {TYPESCRIPT_FACTS.name} exit {done.returncode}: {done.stderr.strip()[-2000:]}")
    try:
        facts: dict[str, Any] = json.loads(done.stdout)
    except json.JSONDecodeError as error:
        raise AdapterFailed(f"{TYPESCRIPT_FACTS.name} printed no JSON: {error}") from error
    parity_facts.compare(model, "typescript", facts, report)
    return report


def run_rust(model: model_module.Model, crate_dir: Path) -> Report:
    """The Rust facts of the crate in `crate_dir` (rust/tools/parity_facts.py reads its public surface through the
    module tree from src/lib.rs) compared with the model."""
    report = Report()
    spec = importlib.util.spec_from_file_location("rust_parity_facts", RUST_FACTS)
    if spec is None or spec.loader is None:
        raise AdapterFailed(f"cannot load {RUST_FACTS}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    facts: dict[str, Any] = module.facts(model, crate_dir)
    parity_facts.compare(model, "rust", facts, report)
    return report


class AdapterFailed(Exception):
    """A language adapter could not read its projection (exit 2)."""


def check_set_names(language: str, path: Path, report: Report) -> None:
    """The names of the exact sets have the word order of `model/set-names.toml`, and in the projection each public type
    stands in the module that the same table gives it. `path` is a folder, or the entry file of a TypeScript surface: the
    types of that surface stand in the files beside it."""
    folder = path.parent if path.is_file() else path
    for name, problem in set_names.refused_names(language, folder):
        report.add("set name", name, problem)
    if folder.resolve() == (set_names.API_DIR / set_names.PROJECTIONS[language]).resolve():
        for name, problem in set_names.misplaced_names(language):
            report.add("set name", name, problem)
    report.count("set name")


def of_language(model: model_module.Model, language: str) -> model_module.Model:
    """The model with the `InvalidCall` code sets that the client of `language` can give: a client-only code of other
    languages (model `catalog_client_only`) is in no code set of this one."""
    only = model.client_only.get("InvalidCallCode", {})

    def kept(codes: dict[str, tuple[str, ...]]) -> dict[str, tuple[str, ...]]:
        return {
            key: tuple(code for code in values if key != "InvalidCall" or language in only.get(code, model_module.LANGUAGES))
            for key, values in codes.items()
        }

    return replace(
        model,
        catalogs={
            **model.catalogs,
            "InvalidCallCode": tuple(c for c in model.catalogs["InvalidCallCode"] if language in only.get(c, model_module.LANGUAGES)),
        },
        calls=type(model.calls)(replace(call, codes=kept(call.codes)) for call in model.calls),
        found_values={key: replace(value, codes=kept(value.codes)) for key, value in model.found_values.items()},
    )

def main() -> int:
    parser = argparse.ArgumentParser()
    _ = parser.add_argument("--language", required=True, choices=("python", "typescript", "rust"))
    _ = parser.add_argument("--path", type=Path, default=None,
                            help="the surface to check: a Python package folder, a TypeScript entry file, or a Rust "
                                 "crate folder (default: the v10 projection of the language)")
    args = parser.parse_args()
    model = model_module.load()
    if model.problems:
        for problem in model.problems:
            print(f"model problem: {problem}")
        return 1
    model = of_language(model, args.language)
    try:
        path: Path = (args.path or DEFAULT_PATHS[args.language]).resolve()
        if not path.exists():
            raise AdapterFailed(f"no such path {path}")
        match args.language:
            case "python":
                report = run_python(model, path)
            case "typescript":
                report = run_typescript(model, path)
            case "rust":
                report = run_rust(model, path)
            case other:
                raise AdapterFailed(f"no adapter for {other}")
    except AdapterFailed as error:
        print(f"adapter failed: {error}")
        return 2
    check_set_names(args.language, path, report)
    for line in report.differences:
        print(line)
    checked = ", ".join(f"{kind}: {count}" for kind, count in sorted(report.checked.items()))
    print(f"{args.language}: {len(model.calls)} model calls; checked {checked}; {len(report.differences)} differences")
    return 1 if report.differences else 0


if __name__ == "__main__":
    sys.exit(main())
