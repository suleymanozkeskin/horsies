"""Generate the Rust outcome, reason-set, Maybe and repair table in SKILL.md from spec/model.

Writes the table between two markers in `clients/rust/perennial/.agents/skills/perennial/SKILL.md`:
  <!-- generated: rust-names-table (clients/rust/scripts/gen_skill_table.py) -->
  ...
  <!-- generated end -->

Usage:
  python3 -I clients/rust/scripts/gen_skill_table.py [--api-dir <path to spec>] [--skill <path to SKILL.md>] [--check]

`--check` writes nothing and exits 1 when the committed file differs from the generated text.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

RUST_DIR = Path(__file__).resolve().parent.parent
DEFAULT_SKILL = RUST_DIR / "perennial" / ".agents" / "skills" / "perennial" / "SKILL.md"
DEFAULT_API_DIR = Path(__file__).resolve().parents[3] / "spec"

START_MARKER = "<!-- generated: rust-names-table (clients/rust/scripts/gen_skill_table.py) -->"
END_MARKER = "<!-- generated end -->"
BLOCK_PATTERN = re.compile(re.escape(START_MARKER) + r"\n(?:.*?\n)?" + re.escape(END_MARKER), re.DOTALL)

INCLUDED_PREFIXES = (
    "app.",
    "no_wait_app.",
    "schedules.",
    "queues.",
    "tasks.",
    "limits.",
    "feed.",
    "ops.",
)
EXCLUDED_CALLS = frozenset(("app.in_transaction",))
FAILURE_OUTCOMES = ("NotSent", "NotStarted", "NotSignaled", "NotSignaledOrStarted", "NotRerun", "NotApplied",
                    "ScheduleNotCreated", "NotFired", "ReaderNotRegistered", "ReaderNotRemoved", "OutboxNotInstalled")
REPEATABLE_MAYBES = frozenset((
    "MaybeSent", "MaybeBatchSent", "MaybeStarted", "MaybeBatchStarted", "MaybeSignaled", "MaybeSignaledOrStarted",
    "MaybeRerun", "MaybeKeyedSent", "MaybeKeyedBatchSent", "MaybeKeyedStarted", "MaybeKeyedBatchStarted",
    "MaybeKeyedSignaled", "MaybeKeyedRerun",
))
SPECIAL_OUTCOME_ENUMS: dict[str, str] = {
    "ops.install_outbox": "OutboxInstallOutcome",
}


def _outcome_enums_from_forms(api_dir: Path) -> dict[str, str]:
    import tomllib

    forms = tomllib.loads((api_dir / "model" / "forms-rust.toml").read_text(encoding="utf-8"))
    mapping: dict[str, str] = dict(SPECIAL_OUTCOME_ENUMS)
    for entry in forms.get("outcome_enum", []):
        enum_name = entry["enum"]
        for call_id in entry["calls"]:
            mapping[call_id] = enum_name
    return mapping


def _api_dir() -> Path:
    for index, argument in enumerate(sys.argv):
        if argument == "--api-dir" and index + 1 < len(sys.argv):
            return Path(sys.argv[index + 1])
    return DEFAULT_API_DIR


def _load_modules(api_dir: Path):
    import importlib.util

    sys.path.insert(0, str(api_dir / "tools"))
    import model as model_module  # noqa: E402

    gcs_path = RUST_DIR / "scripts" / "gen_code_sets.py"
    spec = importlib.util.spec_from_file_location("rust_gen_code_sets", gcs_path)
    assert spec is not None and spec.loader is not None
    rust_gen_code_sets = importlib.util.module_from_spec(spec)
    sys.modules["rust_gen_code_sets"] = rust_gen_code_sets
    spec.loader.exec_module(rust_gen_code_sets)
    return model_module, rust_gen_code_sets


def _outcome_enum(call, outcome_enums: dict[str, str]) -> str:
    enum_name = outcome_enums.get(call.id)
    if enum_name is None:
        raise SystemExit(f"cannot determine Rust outcome enum for {call.id}: add an [[outcome_enum]] entry in forms-rust.toml")
    names = {outcome.name for outcome in call.outcomes}
    if enum_name == "SignalOutcome" and "MaybeKeyedSignaled" in names:
        return "`SignalOutcome` / `KeyedSignalOutcome`"
    return f"`{enum_name}`"


def _reason_set(call, key_to_rset: dict[str, str]) -> str:
    for outcome in call.outcomes:
        if outcome.name in FAILURE_OUTCOMES:
            found = key_to_rset.get(f"{call.id}:{outcome.name}")
            if found is not None:
                return f"`{found}`"
    return "-"


def _maybe_cell(call, key_to_rset: dict[str, str]) -> str:
    maybes = [outcome.name for outcome in call.outcomes if outcome.name.startswith("Maybe")]
    if not maybes:
        return "-"
    parts: list[str] = []
    for maybe in maybes:
        reason = key_to_rset.get(f"{call.id}:{maybe}")
        if reason is not None:
            parts.append(f"`{maybe}` (`{reason}`)")
        elif maybe == "MaybeSignaledOrStarted" and call.lost_reply and call.lost_reply.key_input is not None:
            parts.append("`MaybeSignaledOrStarted` (`LostReply` / `LostReply<RepairBySameCall>`)")
        elif maybe.startswith("MaybeKeyed"):
            parts.append(f"`{maybe}` (`LostReply<RepairBySameCall>`)")
        else:
            parts.append(f"`{maybe}` (`LostReply`)")
    return " / ".join(parts)


def _repair_cell(call) -> str:
    rule = call.lost_reply
    if rule is None:
        return "none (no `Maybe`)"
    maybes = {outcome.name for outcome in call.outcomes if outcome.name.startswith("Maybe")}
    can_repeat = bool(maybes & REPEATABLE_MAYBES)
    if rule.key_input is not None:
        if "MaybeSignaledOrStarted" in maybes:
            return "no dedup key: `app.repeat`; dedup key: same call again only"
        return "no dedup key: `app.repeat`; dedup key: same call again, or `app.repeat`"
    if rule.fixed == "ONLY_AS_REPEAT":
        return "`app.repeat`"
    if rule.fixed == "SAME_CALL_READS_THE_STATE":
        return "same command again (reads state)"
    if rule.fixed == "SAME_CALL_AGAIN":
        if can_repeat:
            return "same call again, or `app.repeat`"
        return "same call again"
    raise SystemExit(f"unknown lost_reply rule for {call.id}: {rule!r}")


def _selected_calls(model) -> list:
    return [
        call
        for call in model.calls
        if call.family in ("write", "command")
        and call.id.startswith(INCLUDED_PREFIXES)
        and call.id not in EXCLUDED_CALLS
    ]


def render_table(model, gen_code_sets, api_dir: Path) -> str:
    _, reason_sets = gen_code_sets.collect(model)
    outcome_enums = _outcome_enums_from_forms(api_dir)
    key_to_rset: dict[str, str] = {}
    for group in reason_sets:
        for use in group.uses:
            key_to_rset[use] = group.name
    lines = [
        "| Call | Outcome enum | Reason set | Maybe type and reason | Repair |",
        "| --- | --- | --- | --- | --- |",
    ]
    for call in _selected_calls(model):
        lines.append(
            f"| `{call.id}` | {_outcome_enum(call, outcome_enums)} | {_reason_set(call, key_to_rset)} "
            f"| {_maybe_cell(call, key_to_rset)} | {_repair_cell(call)} |",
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
    _ = parser.add_argument("--skill", type=Path, default=DEFAULT_SKILL)
    args = parser.parse_args()
    model_module, gen_code_sets = _load_modules(args.api_dir)
    model = model_module.load()
    if model.problems:
        print(f"the model has {len(model.problems)} problems: run spec/tools/model.py")
        return 1
    current = args.skill.read_text(encoding="utf-8")
    updated = replace_block(current, render_table(model, gen_code_sets, args.api_dir))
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
