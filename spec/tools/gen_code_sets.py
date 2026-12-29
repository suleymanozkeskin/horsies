"""Generate the exact code sets of API v10 from the core catalog and the model.

1. Reads the closed code lists of the core (core/src/catalog/closed_codes.rs and core/src/check/problem_code.rs in
   the repository core crate) and compares them with model/catalog.toml. Every difference must be a listed v10
   change ([catalog_changes]); any other difference is a problem.
2. Checks that every code of TransientCode, DeployCode, InvalidCallCode, BuiltInCode, WorkflowFailureCause,
   CancelCause and DeadlineCause is in at least one family, and reports the codes that no call can give.
   Compares the remedy text of each CheckProblemCode member with [remedy.CheckProblemCode].
3. Writes model/generated/code-sets.toml (the reasons and the exact code sets of each call) and
   python/perennial/_codes.pyi (one Literal alias per profile and class), __init__.pyi and sets.pyi (which public names the
   root and `perennial.sets` export).

Usage: python3 -I tools/gen_code_sets.py [--repository <root of another checkout>] [--check]
`--check` writes nothing and fails when a generated file differs from what it would write. Exit 0: no problem.
"""

from __future__ import annotations

import argparse
import ast
import re
import sys
import tomllib
from collections.abc import Iterable, Mapping
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import model as model_module  # noqa: E402  (the loader sits next to this file)
import set_names  # noqa: E402

API_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = API_DIR.parent
CORE_ENUMS = {
    "TransientCode": "core/src/catalog/closed_codes.rs",
    "DeployCode": "core/src/catalog/closed_codes.rs",
    "InvalidCallCode": "core/src/catalog/closed_codes.rs",
    "BuiltInCode": "core/src/catalog/closed_codes.rs",
    "WorkflowFailureCause": "core/src/catalog/closed_codes.rs",
    "CancelCause": "core/src/catalog/closed_codes.rs",
    "DeadlineCause": "core/src/catalog/closed_codes.rs",
    "QuarantineReason": "core/src/catalog/closed_codes.rs",
    "CheckProblemCode": "core/src/check/problem_code.rs",
}
COVERED_CATALOGS = (
    "TransientCode", "DeployCode", "InvalidCallCode", "BuiltInCode", "WorkflowFailureCause", "CancelCause",
    "DeadlineCause",
)
# The Python alias suffix of each profile key.
ALIAS_KIND = {
    "TransientError": ("Transient", "TransientCode"),
    "DeployError": ("Deploy", "DeployCode"),
    "InvalidCall": ("Invalid", "InvalidCallCode"),
    "CallerTransactionFailed": ("CallerCause", None),
    "BuiltInFailure": ("Failure", None),
    "Cancelled": ("Cancel", "CancelCause"),
    "DeadlinePassed": ("Deadline", "DeadlineCause"),
}


def enum_in_file(path: Path, name: str) -> tuple[str, ...] | None:
    if not path.is_file():
        return None
    match = re.search(r"pub enum " + name + r" \{(.*?)\n\}", path.read_text(), re.S)
    if match is None:
        return None
    variants = re.findall(r"^\s+([A-Z][A-Za-z0-9]*),", match.group(1), re.M)
    return tuple(re.sub(r"(?<!^)(?=[A-Z])", "_", variant).upper() for variant in variants)


def core_builtin_end_members(repository: Path) -> tuple[str, ...] | None:
    """Every code that an end record can carry as a built-in failure: the BuiltInCode catalog,
    the three built-in task code families, the durable step limit codes and TASK_CANCELLED."""
    catalog = repository / "core/src/catalog/closed_codes.rs"
    task = repository / "core/src/core/task/error.rs"
    durable = repository / "core/src/workflow_engine/durable/mod.rs"
    built_in = enum_in_file(catalog, "BuiltInCode")
    if built_in is None:
        return None
    out: list[str] = list(built_in)
    for family in ("OperationalCode", "ContractCode", "OutcomeCode"):
        members = enum_in_file(task, family)
        if members is None:
            return None
        out.extend(members)
    if durable.is_file():
        text = durable.read_text()
        for constant in ("ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD", "ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH"):
            found = re.search(r"pub const " + constant + r': &str = "([A-Z0-9_]+)";', text)
            if found is None:
                return None
            out.append(found.group(1))
    cancelled = re.search(r'pub const TASK_CANCELLED_CODE: &str = "([A-Z0-9_]+)";', catalog.read_text())
    if cancelled is None:
        return None
    out.append(cancelled.group(1))
    return tuple(dict.fromkeys(out))


def core_enum(repository: Path, name: str) -> tuple[str, ...] | None:
    if name == "BuiltInCode":
        return core_builtin_end_members(repository)
    path = repository / CORE_ENUMS[name]
    return enum_in_file(path, name)


def _rust_text(text: str) -> str:
    """The value of a Rust string literal, for the escapes that a remedy text uses."""
    return re.sub(r"\\(.)", lambda match: {"n": "\n", "t": "\t", "r": "\r"}.get(match.group(1), match.group(1)), text)


def core_remedies(repository: Path) -> dict[str, str] | None:
    """The remedy text of each CheckProblemCode member, from `#[code_catalog(remedy = "...")]` in the core."""
    path = repository / CORE_ENUMS["CheckProblemCode"]
    if not path.is_file():
        return None
    match = re.search(r"pub enum CheckProblemCode \{(.*?)\n\}", path.read_text(), re.S)
    if match is None:
        return None
    out: dict[str, str] = {}
    for remedy, variant in re.findall(
        r'#\[code_catalog\(\s*remedy\s*=\s*"((?:[^"\\]|\\.)*)"\s*,?\s*\)\]\s*([A-Za-z0-9]+),',
        match.group(1),
    ):
        out[re.sub(r"(?<!^)(?=[A-Z])", "_", variant).upper()] = _rust_text(remedy)
    return out


def compare_remedies(model: model_module.Model, repository: Path) -> list[str]:
    """Every difference between the core remedy texts and [remedy.CheckProblemCode]."""
    problems: list[str] = []
    core_table = core_remedies(repository)
    if core_table is None:
        return [f"CheckProblemCode remedies: not found in the core of {repository}"]
    model_table = model.remedies
    members = model.catalogs["CheckProblemCode"]
    for code in members:
        if code not in model_table:
            problems.append(f"remedy CheckProblemCode: {code} is in the model catalog and has no [remedy.CheckProblemCode] text")
        if code not in core_table:
            problems.append(f"remedy CheckProblemCode: {code} is in the model catalog and the core has no remedy for it")
        if code in model_table and code in core_table and model_table[code] != core_table[code]:
            problems.append(f"remedy CheckProblemCode: {code} differs from the core remedy text")
        if code in model_table and len(model_table[code].encode("utf-8")) > 240:
            problems.append(f"remedy CheckProblemCode: {code} is above 240 bytes")
    for code in sorted(set(model_table) - set(members)):
        problems.append(f"remedy CheckProblemCode: {code} is in [remedy.CheckProblemCode], not in the catalog")
    for code in sorted(set(core_table) - set(members)):
        problems.append(f"remedy CheckProblemCode: {code} is in the core, not in the model catalog")
    return problems


def compare_core(model: model_module.Model, repository: Path) -> tuple[list[str], list[str]]:
    """The planned differences (listed v10 changes) and the problems (unlisted differences)."""
    planned: list[str] = []
    problems: list[str] = []
    for name in CORE_ENUMS:
        core_members = core_enum(repository, name)
        if core_members is None:
            problems.append(f"{name}: not found in the core of {repository}")
            continue
        model_members = model.catalogs[name]
        changes = model.catalog_changes.get(name, [])
        added = {change["add"] for change in changes if "add" in change}
        removed = {change["remove"] for change in changes if "remove" in change}
        for code in model_members:
            if code not in core_members:
                if code in added:
                    planned.append(f"{name}: the core gains {code}")
                else:
                    problems.append(f"{name}: {code} is in the model, not in the core, and no change lists it")
        for code in core_members:
            if code not in model_members:
                if code in removed:
                    planned.append(f"{name}: the core drops {code}")
                else:
                    problems.append(f"{name}: {code} is in the core, not in the model, and no change lists it")
        for code in added:
            if code in core_members:
                planned.append(f"{name}: {code} is listed as added and the core has it already")
    return planned, problems


def coverage(model: model_module.Model) -> tuple[list[str], list[str]]:
    """Codes in no family (problems) and codes that no call gives (findings)."""
    problems: list[str] = []
    findings: list[str] = []
    given: dict[str, set[str]] = {name: set() for name in COVERED_CATALOGS}
    for call in model.calls:
        for key, codes in call.codes.items():
            for code in codes:
                for catalog in COVERED_CATALOGS:
                    if code in model.catalogs[catalog] and _key_takes(key, catalog):
                        given[catalog].add(code)
    for name in COVERED_CATALOGS:
        in_family = {code for family in model.families.values() if family["catalog"] == name for code in family["codes"]}
        for code in model.catalogs[name]:
            if code not in in_family:
                problems.append(f"{name}: {code} is in no family")
            elif code not in given[name]:
                findings.append(f"{name}: no call gives {code}")
    return problems, findings


def _key_takes(key: str, catalog: str) -> bool:
    return {
        "TransientError": catalog == "TransientCode",
        "DeployError": catalog == "DeployCode",
        "InvalidCall": catalog == "InvalidCallCode",
        "CallerTransactionFailed": catalog in ("TransientCode", "DeployCode", "CallerTransactionCode"),
        "BuiltInFailure": catalog in ("BuiltInCode", "WorkflowFailureCause"),
        "Cancelled": catalog == "CancelCause",
        "DeadlinePassed": catalog == "DeadlineCause",
    }[key]


def ordered(model: model_module.Model, key: str, codes: tuple[str, ...]) -> list[tuple[str, str]]:
    """(catalog, code) pairs of a code set, in catalog order."""
    out: list[tuple[str, str]] = []
    for catalog in ("TransientCode", "DeployCode", "CallerTransactionCode", "InvalidCallCode", "BuiltInCode",
                    "WorkflowFailureCause", "CancelCause", "DeadlineCause"):
        if not _key_takes(key, catalog):
            continue
        members = model.catalogs[catalog]
        out.extend((catalog, code) for code in members if code in codes)
    return out


def camel(name: str) -> str:
    return "".join(part.capitalize() for part in name.split("_"))


def list_line(key: str, texts: Iterable[str]) -> str:
    return f"{key} = [" + ", ".join(f'"{text}"' for text in texts) + "]"


def code_lines(model: model_module.Model, codes: Mapping[str, tuple[str, ...]]) -> list[str]:
    """One line for each coded reason class of `codes`, with its codes in catalog order."""
    return [
        list_line(key, (code for _, code in ordered(model, key, codes[key])))
        for key in model_module.PROFILE_KEYS
        if codes.get(key)
    ]


def answer_lines(uses: tuple[model_module.OutcomeUse, ...]) -> list[str]:
    """The outcomes in `uses` and all their reasons, by kind (`NotSent` -> `NOT_SENT`). An outcome that stands for the
    outcomes of another part of the model (`@held_answer`) keeps its name."""
    outcomes = [use.name if use.name.startswith("@") else model_module.kind_of(use.name) for use in uses]
    reasons = dict.fromkeys(model_module.kind_of(reason) for use in uses for reason in use.reasons)
    return [list_line(key, texts) for key, texts in (("outcomes", outcomes), ("reasons", reasons)) if texts]


def render_code_sets(model: model_module.Model) -> str:
    lines = [
        "# Generated by tools/gen_code_sets.py from model/catalog.toml and the calls. Do not edit.",
        "# The outcomes and the reasons of each call that has codes, with the exact code set of each coded reason class",
        "# (catalog order); the same for the answer of each held call; the codes in the cause of ApplyRefused; the code",
        "# sets of each found value of a read.",
        "",
    ]
    for call in sorted(model.calls, key=lambda c: c.id):
        if call.codes:
            lines += [f'[call."{call.id}"]', *answer_lines(call.outcomes), *code_lines(model, call.codes), ""]
    for verb in sorted(model.held_answers):
        lines += [f'[held_answer."{verb}"]', *answer_lines(model.held_answers[verb]), ""]
    lines += ["[apply_refused]", *code_lines(model, model.profiles["apply_refused"]), ""]
    for key in sorted(model.found_values):
        lines += [f'[found_value."{key}"]', *code_lines(model, model.found_values[key].codes), ""]
    return "\n".join(lines)


def _is_its_parent_in_python(profile: str, model: model_module.Model) -> bool:
    """Whether `profile` adds to its `from` parent only codes that the Python client cannot give. Python then has the
    aliases of the parent alone: one code set has one name."""
    parent = model_module._read("catalog.toml")["profile"].get(profile, {}).get("from")
    if not isinstance(parent, str):
        return False
    own, inherited = model.profiles[profile], model.profiles[parent]
    added = {
        (key, code) for key in model_module.PROFILE_KEYS for code in set(own.get(key, ())) - set(inherited.get(key, ()))
    }
    python_can_give = [
        (key, code)
        for key, code in added
        for catalog, _ in ordered(model, key, [code])
        if "python" in model.client_only.get(catalog, {}).get(code, model_module.LANGUAGES)
    ]
    return bool(added) and not python_can_give


def render_python_types(model: model_module.Model, profiles: list[str]) -> list[str]:
    """One Literal alias for each coded reason class of each profile."""
    lines: list[str] = []
    for profile_name in profiles:
        profile = model.profiles[profile_name]
        if _is_its_parent_in_python(profile_name, model):
            continue
        for key in model_module.PROFILE_KEYS:
            codes = profile.get(key)
            if not codes:
                continue
            kind, _ = ALIAS_KIND[key]
            # A code that the Python client cannot give (model `catalog_client_only`) is in no Python alias.
            members = ", ".join(
                f"{catalog}.{code}"
                for catalog, code in ordered(model, key, codes)
                if "python" in model.client_only.get(catalog, {}).get(code, model_module.LANGUAGES)
            )
            if not members:
                continue
            lines.append(f"type {camel(profile_name)}{kind} = Literal[{members}]")
    return lines


PYTHON_STUBS = API_DIR / "python" / "perennial"
# The modules of the public names, in the order of the root.
PYTHON_MODULES = (
    "_app", "_blocking", "_codes", "_context", "_definitions", "_outcomes", "_transaction_outcomes", "_reasons", "_runs", "_testing",
)
PYTHON_ROOT_HEAD = """# Generated by tools/gen_code_sets.py from the modules and `[sets_module]` of model/set-names.toml. Do not edit.
# Perennial API v10, Python projection: the root of the package. The exact sets of the calls are in `perennial.sets`.
from . import sets as sets
"""
PYTHON_SETS_HEAD = """# Generated by tools/gen_code_sets.py from the modules and `[sets_module]` of model/set-names.toml. Do not edit.
# Perennial API v10, Python projection: the exact sets of the calls. The outcomes of each call (`SendOutcome`), its reasons,
# the answers of held calls (`HeldSendAnswer`) and the codes of each reason (`SendDeploy`). A program names one of them to
# type a value that it passes on. The classes that it matches (`Sent`, `NotSent`) are in the root.
"""


def public_names_of_stub(text: str) -> list[str]:
    """The public classes, functions, aliases and constants that a stub declares, sorted."""
    names: set[str] = set()
    for node in ast.parse(text).body:
        match node:
            case ast.ClassDef(name=name) | ast.FunctionDef(name=name) | ast.AsyncFunctionDef(name=name):
                names.add(name)
            case ast.TypeAlias(name=ast.Name(id=name)) | ast.AnnAssign(target=ast.Name(id=name)):
                names.add(name)
            case ast.Assign(targets=[ast.Name(id=name)]):
                names.add(name)
            case _:
                pass
    return sorted(name for name in names if not name.startswith("_"))


def render_python_exports(codes: str, in_sets: bool) -> str:
    """The stub of the root, or of `perennial.sets`: the public names of each module that belong there. `codes` is the
    text of `_codes.pyi` of this run."""
    table = set_names.load()
    lines = [PYTHON_SETS_HEAD if in_sets else PYTHON_ROOT_HEAD]
    for module in PYTHON_MODULES:
        text = codes if module == "_codes" else (PYTHON_STUBS / f"{module}.pyi").read_text(encoding="utf-8")
        names = [name for name in public_names_of_stub(text) if set_names.is_in_sets_module(table, name) == in_sets]
        if names:
            lines += [f"from .{module} import (", *(f"    {name} as {name}," for name in names), ")"]
    return "\n".join(lines) + "\n"


def render_python(model: model_module.Model) -> str:
    lines = [
        "# Generated by tools/gen_code_sets.py from model/catalog.toml. Do not edit.",
        "# One Literal alias per code profile and coded reason class: the exact codes that the calls of the profile",
        "# can give. A coded reason class takes one of them as its type argument (`TransientError[SendTransient]`).",
        "",
        "from enum import StrEnum",
        "from typing import Literal",
        "",
        "from ._reasons import (",
        "    BuiltInCode, CallerTransactionCode, CancelCause, DeadlineCause, DeployCode, InvalidCallCode, TransientCode,",
        "    WorkflowFailureCause,",
        ")",
        "",
    ]
    lines.append("class OutcomeKind(StrEnum):")
    lines.append('    """The kind of every outcome: a declared error code may not take one of them (`ERROR_CODE_RESERVED`)."""')
    for kind in model.outcome_kinds():
        lines.append(f'    {kind} = "{kind}"')
    lines.append("")
    lines += render_python_types(model, sorted(model.profiles))
    lines.append("")
    return "\n".join(lines)


def spec_default_retention_days() -> int:
    """The default retention period in days from `spec/model/definitions.toml`."""
    path = API_DIR / "model" / "definitions.toml"
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    inputs = data["definition"]["definitions"]["inputs"]
    for entry in inputs:
        if entry.get("name") == "default_retention":
            raw = entry.get("default", "")
            found = re.fullmatch(r"Retention\.days\((\d+)\)", raw)
            if found is None:
                raise ValueError(f"default_retention default must be Retention.days(<int>), got {raw!r}")
            return int(found.group(1))
    raise ValueError("definition.definitions.inputs lacks default_retention")


def render_default_retention_files(days: int) -> dict[Path, str]:
    header = "Generated by spec/tools/gen_code_sets.py from spec/model/definitions.toml. Do not edit."
    return {
        REPO_ROOT / "core/src/check/generated_defaults.rs": (
            f"//! {header}\n"
            "\n"
            "/// The default retention of a definition when neither the definition nor\n"
            "/// `Definitions::default_retention` names one.\n"
            f"pub const DEFAULT_DEFINITION_RETENTION_DAYS: i64 = {days};\n"
        ),
        REPO_ROOT / "clients/python/perennial/_generated_defaults.py": (
            f"# {header}\n"
            "\n"
            "from typing import Final\n"
            "\n"
            f"DEFAULT_RETENTION_DAYS: Final[int] = {days}\n"
        ),
        REPO_ROOT / "clients/typescript/perennial/src/engine/generated_defaults.ts": (
            f"// {header}\n"
            "\n"
            f"export const DEFAULT_RETENTION_DAYS = {days};\n"
        ),
        REPO_ROOT / "clients/rust/perennial/src/generated_defaults.rs": (
            f"//! {header}\n"
            "\n"
            "/// The default retention of a definition when neither the definition nor\n"
            "/// `Definitions::default_retention` names one.\n"
            f"pub(crate) const DEFAULT_RETENTION_DAYS: u32 = {days};\n"
        ),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    _ = parser.add_argument("--repository", type=Path, default=REPO_ROOT)
    _ = parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    model = model_module.load()
    problems = list(model.problems)
    planned, core_problems = compare_core(model, args.repository)
    problems.extend(core_problems)
    problems.extend(compare_remedies(model, args.repository))
    coverage_problems, findings = coverage(model)
    problems.extend(coverage_problems)
    outputs = {
        API_DIR / "model" / "generated" / "code-sets.toml": render_code_sets(model),
        PYTHON_STUBS / "_codes.pyi": render_python(model),
        PYTHON_STUBS / "__init__.pyi": render_python_exports(render_python(model), in_sets=False),
        PYTHON_STUBS / "sets.pyi": render_python_exports(render_python(model), in_sets=True),
    }
    if args.repository == REPO_ROOT:
        outputs.update(render_default_retention_files(spec_default_retention_days()))
    for path, text in outputs.items():
        if args.check:
            if not path.is_file() or path.read_text() != text:
                label = path.relative_to(API_DIR) if path.is_relative_to(API_DIR) else path.relative_to(REPO_ROOT)
                problems.append(f"{label}: differs from the generated text")
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            _ = path.write_text(text)
    for line in planned:
        print(f"planned core change: {line}")
    for line in findings:
        print(f"finding: {line}")
    for line in problems:
        print(f"problem: {line}")
    print(f"core of {args.repository}: {len(planned)} planned changes, {len(findings)} codes no call gives, "
          f"{len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
