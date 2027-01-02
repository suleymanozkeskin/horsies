"""Generate the Rust outcome, reason-set, Maybe and repair table in SKILL.md from spec/model and outcomes.rs.

Writes the table between two markers in `clients/rust/perennial/.agents/skills/perennial/SKILL.md`:
  <!-- generated: rust-names-table (clients/rust/scripts/gen_skill_table.py) -->
  ...
  <!-- generated end -->

Every cell is derived from `spec/model/`, `spec/model/forms-rust.toml`, `clients/rust/scripts/gen_code_sets.py`,
and cross-checked against `clients/rust/perennial/src/outcomes.rs`. Any missing input or disagreement fails closed.

Usage:
  python3 -I clients/rust/scripts/gen_skill_table.py [--api-dir <path>] [--outcomes <path>] [--skill <path>] [--check]

`--check` writes nothing and exits 1 when the committed file differs from the generated text.
"""

from __future__ import annotations

import argparse
import importlib.util
import re
import sys
import tomllib
from pathlib import Path

RUST_DIR = Path(__file__).resolve().parent.parent
DEFAULT_SKILL = RUST_DIR / "perennial" / ".agents" / "skills" / "perennial" / "SKILL.md"
DEFAULT_API_DIR = Path(__file__).resolve().parents[3] / "spec"
DEFAULT_OUTCOMES = RUST_DIR / "perennial" / "src" / "outcomes.rs"

START_MARKER = "<!-- generated: rust-names-table (clients/rust/scripts/gen_skill_table.py) -->"
END_MARKER = "<!-- generated end -->"
BLOCK_PATTERN = re.compile(re.escape(START_MARKER) + r"\n(?:.*?\n)?" + re.escape(END_MARKER), re.DOTALL)

RECEIVER_LEGEND = (
    "Receivers: `app.*` = `Client`, `no_wait_app.*` = `attempt.app()` (`NoWaitApp`), "
    "`schedules.*` = `app.schedules()`, `queues.*` = `app.queues()`, `tasks.*` = `app.tasks()`, "
    "`limits.*` = `app.limits()`, `feed.*` = `app.feed()`, `ops.*` = `app.ops()`."
)
SPECIAL_OUTCOME_ENUMS: dict[str, str] = {
    "ops.install_outbox": "OutboxInstallOutcome",
}
EXPECTED_FIXED_REPAIR: dict[str, str] = {
    "ONLY_AS_REPEAT": "LostReply",
    "SAME_CALL_AGAIN": "LostReply<RepairBySameCall>",
    "SAME_CALL_READS_THE_STATE": "LostReply<RepairByReadingTheState>",
}
_MAYBE_STRUCT_PATTERN = re.compile(
    r"pub struct (Maybe[A-Za-z0-9_]*)(?:<([^{]*?)>)?\s*\{(.*?)\n\}",
    re.DOTALL,
)
_REASON_FIELD_PATTERN = re.compile(r"pub reason:\s*([^,\n]+),")
_GENERIC_DEFAULT_PATTERN = re.compile(r"\b([A-Z])\s*=\s*([^,]+?)(?:\s*,|\s*$)")
_REPEATABLE_PATTERN = re.compile(
    r"impl<[^>]+>\s+(NoWaitRepeatable|Repeatable)\s+for\s+(Maybe[A-Za-z0-9_]*)<([^\n{]+)>\s*\{",
)


def _load_python_module(name: str, path: Path):
    if not path.is_file():
        raise SystemExit(f"missing module file: {path}")
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise SystemExit(f"cannot load module from: {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _load_modules(api_dir: Path):
    sys.path.insert(0, str(api_dir / "tools"))
    model_module = _load_python_module("skill_table_model", api_dir / "tools" / "model.py")
    rust_gen_code_sets = _load_python_module("rust_gen_code_sets", RUST_DIR / "scripts" / "gen_code_sets.py")
    rust_gen_code_sets.API_DIR = api_dir
    rust_gen_code_sets.model_module = model_module
    return model_module, rust_gen_code_sets


def _parse_outcomes_rs(path: Path) -> tuple[dict[str, str], dict[str, set[tuple[str, str]]]]:
    """Return (maybe_name -> default reason type, trait -> {(maybe_name, reason_arg)})."""
    if not path.is_file():
        raise SystemExit(f"missing Rust outcomes source: {path}")
    text = path.read_text(encoding="utf-8")
    maybe_reasons: dict[str, str] = {}
    for match in _MAYBE_STRUCT_PATTERN.finditer(text):
        name, generics, body = match.group(1), match.group(2) or "", match.group(3)
        field = _REASON_FIELD_PATTERN.search(body)
        if field is None:
            raise SystemExit(f"outcomes.rs: struct {name} has no `pub reason:` field")
        reason_type = field.group(1).strip()
        defaults = {param: default.strip() for param, default in _GENERIC_DEFAULT_PATTERN.findall(generics)}
        maybe_reasons[name] = defaults.get(reason_type, reason_type)
    repeatable: dict[str, set[tuple[str, str]]] = {"Repeatable": set(), "NoWaitRepeatable": set()}
    for trait, maybe_name, args in _REPEATABLE_PATTERN.findall(text):
        last = args.split(",")[-1].strip()
        repeatable[trait].add((maybe_name, last))
    return maybe_reasons, repeatable


def _outcome_enums_from_forms(api_dir: Path) -> dict[str, str]:
    forms_path = api_dir / "model" / "forms-rust.toml"
    if not forms_path.is_file():
        raise SystemExit(f"missing forms-rust.toml: {forms_path}")
    forms = tomllib.loads(forms_path.read_text(encoding="utf-8"))
    mapping: dict[str, str] = dict(SPECIAL_OUTCOME_ENUMS)
    for entry in forms.get("outcome_enum", []):
        enum_name = entry["enum"]
        for call_id in entry["calls"]:
            mapping[call_id] = enum_name
    return mapping


def _failure_outcome_names(api_dir: Path) -> frozenset[str]:
    outcomes_path = api_dir / "model" / "outcomes.toml"
    if not outcomes_path.is_file():
        raise SystemExit(f"missing outcomes.toml: {outcomes_path}")
    data = tomllib.loads(outcomes_path.read_text(encoding="utf-8"))
    return frozenset(name for name, spec in data["outcome"].items() if spec["fact"] in ("not", "not_read"))


def _selected_calls(model, outcome_enums: dict[str, str]) -> list:
    by_id = {call.id: call for call in model.calls}
    missing = sorted(call_id for call_id in outcome_enums if call_id not in by_id)
    if missing:
        raise SystemExit(f"forms-rust.toml outcome_enum references missing model calls: {missing}")
    selected: list = []
    for call in model.calls:
        if "rust" not in call.languages:
            continue
        has_maybe = any(outcome.name.startswith("Maybe") for outcome in call.outcomes)
        if call.id in outcome_enums or has_maybe:
            selected.append(call)
    return selected


def _outcome_enum(call, outcome_enums: dict[str, str]) -> str:
    enum_name = outcome_enums.get(call.id)
    if enum_name is None:
        raise SystemExit(f"cannot determine Rust outcome enum for {call.id}: add an [[outcome_enum]] entry in forms-rust.toml")
    names = {outcome.name for outcome in call.outcomes}
    if enum_name == "SignalOutcome" and "MaybeKeyedSignaled" in names:
        return "`SignalOutcome` / `KeyedSignalOutcome`"
    return f"`{enum_name}`"


def _reason_set(call, failure_names: frozenset[str], key_to_rset: dict[str, str]) -> str:
    failures = [outcome for outcome in call.outcomes if outcome.name in failure_names]
    if not failures:
        raise SystemExit(f"{call.id}: call has no failure outcome in outcomes.toml")
    for outcome in failures:
        if outcome.reasons:
            found = key_to_rset.get(f"{call.id}:{outcome.name}")
            if found is None:
                raise SystemExit(f"{call.id}:{outcome.name}: missing reason set in gen_code_sets")
            return f"`{found}`"
    raise SystemExit(f"{call.id}: failure outcome carries no reasons")


def _expected_maybe_reason(call, maybe: str) -> str:
    rule = call.lost_reply
    if rule is None:
        raise SystemExit(f"{call.id}: has {maybe} with no lost_reply rule")
    if rule.key_input is not None:
        if rule.with_key != "SAME_CALL_AGAIN" or rule.without_key != "ONLY_AS_REPEAT":
            raise SystemExit(f"{call.id}: unexpected keyed lost_reply rule {rule!r}")
        return EXPECTED_FIXED_REPAIR["SAME_CALL_AGAIN"] if maybe.startswith("MaybeKeyed") else EXPECTED_FIXED_REPAIR["ONLY_AS_REPEAT"]
    if rule.fixed not in EXPECTED_FIXED_REPAIR:
        raise SystemExit(f"{call.id}: unknown lost_reply.fixed {rule.fixed!r}")
    return EXPECTED_FIXED_REPAIR[rule.fixed]


def _maybe_cell(call, key_to_rset: dict[str, str], rust_maybes: dict[str, str]) -> str:
    maybes = [outcome.name for outcome in call.outcomes if outcome.name.startswith("Maybe")]
    if not maybes:
        if call.lost_reply is not None:
            raise SystemExit(f"{call.id}: has lost_reply rule but no Maybe outcome")
        return "none"
    parts: list[str] = []
    for maybe in maybes:
        if maybe not in rust_maybes:
            raise SystemExit(f"{call.id}: Maybe struct {maybe} not found in outcomes.rs")
        rset = key_to_rset.get(f"{call.id}:{maybe}")
        if rset is not None:
            parts.append(f"`{maybe}` (`{rset}`)")
            continue
        expected = _expected_maybe_reason(call, maybe)
        actual = rust_maybes[maybe]
        if actual != expected:
            raise SystemExit(f"{call.id}: {maybe} has {actual} in outcomes.rs, expected {expected} from model")
        if maybe == "MaybeSignaledOrStarted" and call.lost_reply and call.lost_reply.key_input is not None:
            parts.append("`MaybeSignaledOrStarted` (`LostReply` / `LostReply<RepairBySameCall>`)")
        else:
            parts.append(f"`{maybe}` (`{actual}`)")
    return " / ".join(parts)


def _repeat_surface(call) -> str:
    return "`attempt.app().repeat`" if call.id.startswith("no_wait_app.") else "`app.repeat`"


def _is_repeatable(call, maybe: str, rust_repeatable: dict[str, set[tuple[str, str]]]) -> bool:
    trait = "NoWaitRepeatable" if call.id.startswith("no_wait_app.") else "Repeatable"
    reason_arg = _expected_maybe_reason(call, maybe)
    return (maybe, reason_arg) in rust_repeatable[trait]


def _repair_cell(call, rust_repeatable: dict[str, set[tuple[str, str]]]) -> str:
    maybes = [outcome.name for outcome in call.outcomes if outcome.name.startswith("Maybe")]
    rule = call.lost_reply
    if not maybes:
        if rule is not None:
            raise SystemExit(f"{call.id}: has lost_reply rule but no Maybe outcome")
        return "none (no `Maybe`)"
    if rule is None:
        raise SystemExit(f"{call.id}: has Maybe outcome(s) {maybes} but no lost_reply rule")
    surface = _repeat_surface(call)
    if call.repeat_of is not None:
        if rule.fixed == "SAME_CALL_AGAIN":
            return f"on `LostReply`, repeat original `Maybe` via {surface} or call again; on `OutcomeUnknowable`, cannot repeat"
        if rule.fixed == "ONLY_AS_REPEAT":
            return f"on `LostReply`, repeat original `Maybe` via {surface}; on `OutcomeUnknowable`, cannot repeat"
        raise SystemExit(f"{call.id}: unexpected repeat lost_reply rule {rule!r}")
    if rule.key_input is not None:
        if rule.with_key != "SAME_CALL_AGAIN" or rule.without_key != "ONLY_AS_REPEAT":
            raise SystemExit(f"{call.id}: unexpected keyed lost_reply rule {rule!r}")
        trait = "NoWaitRepeatable" if call.id.startswith("no_wait_app.") else "Repeatable"
        if len(maybes) == 1:
            unkeyed_maybes, keyed_maybes = maybes, maybes
        else:
            unkeyed_maybes = [m for m in maybes if not m.startswith("MaybeKeyed")]
            keyed_maybes = [m for m in maybes if m.startswith("MaybeKeyed")]
            if not unkeyed_maybes or not keyed_maybes:
                raise SystemExit(f"{call.id}: keyed lost_reply rule needs both unkeyed and keyed Maybe outcomes, got {maybes}")
        if not all((m, "LostReply") in rust_repeatable[trait] for m in unkeyed_maybes):
            raise SystemExit(f"{call.id}: model says without_key=ONLY_AS_REPEAT but outcomes.rs lacks {trait} impl for {unkeyed_maybes}")
        if all((m, "LostReply<RepairBySameCall>") in rust_repeatable[trait] for m in keyed_maybes):
            return f"no dedup key: {surface}; dedup key: same call again, or {surface}"
        return f"no dedup key: {surface}; dedup key: same call again only"
    if rule.fixed == "ONLY_AS_REPEAT":
        if not all(_is_repeatable(call, m, rust_repeatable) for m in maybes):
            raise SystemExit(f"{call.id}: model says ONLY_AS_REPEAT but outcomes.rs lacks Repeatable impl for {maybes}")
        return surface
    if rule.fixed == "SAME_CALL_READS_THE_STATE":
        return "same command again (reads state)"
    if rule.fixed == "SAME_CALL_AGAIN":
        if all(_is_repeatable(call, m, rust_repeatable) for m in maybes):
            return f"same call again, or {surface}"
        return "same call again"
    raise SystemExit(f"{call.id}: unknown lost_reply rule {rule!r}")


def render_table(model, gen_code_sets, api_dir: Path, outcomes_path: Path) -> str:
    _, reason_sets = gen_code_sets.collect(model)
    outcome_enums = _outcome_enums_from_forms(api_dir)
    failure_names = _failure_outcome_names(api_dir)
    rust_maybes, rust_repeatable = _parse_outcomes_rs(outcomes_path)
    key_to_rset: dict[str, str] = {}
    for group in reason_sets:
        for use in group.uses:
            key_to_rset[use] = group.name
    lines = [
        RECEIVER_LEGEND,
        "",
        "| Call | Outcome enum | Reason set | Maybe type and reason | Repair |",
        "| --- | --- | --- | --- | --- |",
    ]
    for call in _selected_calls(model, outcome_enums):
        lines.append(
            f"| `{call.id}` | {_outcome_enum(call, outcome_enums)} | {_reason_set(call, failure_names, key_to_rset)} "
            f"| {_maybe_cell(call, key_to_rset, rust_maybes)} | {_repair_cell(call, rust_repeatable)} |",
        )
    return "\n".join(lines)


def replace_block(text: str, table: str) -> str:
    matches = list(BLOCK_PATTERN.finditer(text))
    if len(matches) != 1:
        raise SystemExit(f"expected exactly 1 rust-names-table marker block, found {len(matches)}")
    replacement = f"{START_MARKER}\n\n{table}\n\n{END_MARKER}"
    return BLOCK_PATTERN.sub(lambda _: replacement, text)


def main() -> int:
    parser = argparse.ArgumentParser()
    _ = parser.add_argument("--check", action="store_true")
    _ = parser.add_argument("--api-dir", type=Path, default=DEFAULT_API_DIR)
    _ = parser.add_argument("--outcomes", type=Path, default=DEFAULT_OUTCOMES)
    _ = parser.add_argument("--skill", type=Path, default=DEFAULT_SKILL)
    args = parser.parse_args()
    model_module, gen_code_sets = _load_modules(args.api_dir)
    model = model_module.load()
    if model.problems:
        print(f"the model has {len(model.problems)} problems: run spec/tools/model.py")
        return 1
    current = args.skill.read_text(encoding="utf-8")
    updated = replace_block(current, render_table(model, gen_code_sets, args.api_dir, args.outcomes))
    if args.check:
        if current != updated:
            print(f"{args.skill} differs from the generated Rust names table")
            return 1
        print(f"{args.skill} Rust names table is current")
        return 0
    _ = args.skill.write_text(updated, encoding="utf-8")
    print(f"wrote Rust names table in {args.skill}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
