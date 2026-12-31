"""Generate capability-table.md from the model: one row per capability id.

Each capability id comes from the calls of the model that name it (model/calls-*.toml) or from
model/capability-forms.toml (a definition, a value or a rule, or a removal with its reason). The Rust and TypeScript
cells follow the language rules: TypeScript names a method in camelCase and an
outcome by its `kind` (`"SENT"`); Rust keeps snake_case and puts every answer on `Ok` and every failure on `Err`.
The tool fails when a capability id ends with no form and no removal.

Usage: python3 -I tools/gen_capability_table.py [--check]
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import model as model_module  # noqa: E402

API_DIR = Path(__file__).resolve().parent.parent
TARGET = API_DIR / "capability-table.md"
PREFIX = {
    "app": "app", "no_wait_app": "attempt.app", "caller_transaction": "tx", "outbox_transaction": "tx (app database)",
    "calls_now": "tx.now", "calls_after_commit": "tx.after_commit",
    "outbox_calls_after_commit": "tx (app database).after_commit",
    "schedules": "app.schedules", "queues": "app.queues", "tasks": "app.tasks", "limits": "app.limits", "feed": "app.feed", "ops": "app.ops",
    "attempt": "attempt", "output_writer": "attempt.output", "workflow_context": "ctx", "change_of": "ChangeOf",
    "graph_builder": "g", "test_runtime": "rt", "test_clock": "rt.clock", "module": "perennial", "task": "task",
    "durable_function": "workflow", "graph": "workflow", "task_run_id": "TaskRunId", "workflow_run_id": "WorkflowRunId",
    "quarantine_id": "QuarantineId", "worker_id": "WorkerId", "child_process_incident_id": "ChildProcessIncidentId", "feed_position": "FeedPosition",
    "change_token": "ChangeToken", "page_cursor": "PageCursor", "trace_link": "TraceLink", "held_call": "HeldCall",
    "schedule_pattern": "SchedulePattern", "work_node": "node", "graph_child_node": "node",
}
ANSWER_FACTS = {"happened", "other", "held", "answer", "ok"}
# The language of each cell: a call with `languages` in the model has a form only in the cells of those languages.
CELL_LANGUAGE = {"py": "python", "rs": "rust", "ts": "typescript"}
NO_FORM = "no form in this language"


def camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(part.capitalize() for part in rest)


def kind(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).upper()


def capability_key(cid: str) -> tuple[str, int]:
    """The sort key of a capability id: prefix, then number (`DEF-2` before `DEF-10`)."""
    prefix, _, number = cid.partition("-")
    return (prefix, int(number))


def outcome_text(call: model_module.Call, model: model_module.Model, language: str) -> str:
    answers: list[str] = []
    failures: list[str] = []
    for use in call.outcomes:
        if use.name.startswith("@"):
            label = {"@declared": "declared errors", "@held_answer": "the answer of the held call",
                     "@member_answers": "the member answers", "@signal_answers": "the signal answers"}[use.name]
            (answers if use.name != "@declared" else failures).append(label)
            continue
        fact = model.outcomes[use.name]["fact"]
        shown = f'"{kind(use.name)}"' if language == "ts" else use.name
        if use.reasons:
            shown += f"({len(use.reasons)})"
        (answers if fact in ANSWER_FACTS else failures).append(shown)
    if language == "rs":
        ok = " / ".join(answers) or "()"
        return f"Ok({ok})" + (f", Err({' / '.join(failures)})" if failures else "")
    return " | ".join(answers + failures)


def call_form(call: model_module.Call, model: model_module.Model, language: str) -> str:
    shown = {s: camel(p) if language == "ts" else p for s, p in PREFIX.items()}
    surfaces = sorted({shown.get(s, s) for s in call.surfaces})
    name = camel(call.name) if language == "ts" else call.name
    required = [str(i["name"]) for i in call.inputs if "default" not in i]
    optional = [str(i["name"]) for i in call.inputs if "default" in i]
    if language == "ts":
        args = ", ".join([camel(n) for n in required] + ([f"{{ {', '.join(camel(n) + '?' for n in optional)} }}"] if optional else []))
    else:
        args = ", ".join(required + [f"{n}=" for n in optional])
    head = " / ".join(f"{s}.{name}" for s in surfaces)
    form = f"`{head}({args})`"
    if call.targets:
        form += f" [{', '.join(call.targets)}]"
    if call.outcomes:
        form += f" → {outcome_text(call, model, language)}"
    elif call.family == "progress":
        form += " → nothing"
    if call.lost_reply is not None:
        rule = call.lost_reply
        retry = rule.fixed or f"{rule.with_key} with {rule.key_input}, else {rule.without_key}"
        form += f"; lost reply: {retry}"
    return form


def render() -> tuple[str, list[str]]:
    model = model_module.load()
    forms = tomllib.loads((API_DIR / "model" / "capability-forms.toml").read_text())["row"]
    by_id: dict[str, list[model_module.Call]] = {}
    for call in model.calls:
        for capability in call.capability:
            by_id.setdefault(capability, []).append(call)
    problems: list[str] = []
    row_ids = sorted(set(by_id) | set(forms), key=capability_key)
    lines = [
        "# API v10: the capability table",
        "",
        "Generated by `tools/gen_capability_table.py` from the model (`model/calls-*.toml` and",
        "`model/capability-forms.toml`). Do not edit: change the model and run the tool. The Python cells are the forms",
        "of `python/perennial/*.pyi`. The TypeScript and Rust cells follow the language rules: TypeScript names a method in",
        "camelCase and an outcome by its `kind` (`\"SENT\"`; `Ok`/`Err` carry `kind: \"OK\"`/`\"ERR\"`); Rust keeps",
        "snake_case, puts every answer on `Ok` (`#[must_use]` answer enums) and every failure on `Err` (one enum per",
        "exact set).",
        "",
        "An outcome with a number in brackets carries that many reasons; the exact reason and code sets of each call are in",
        "the model and `model/generated/code-sets.toml`.",
        "",
        f"Rows: {len(row_ids)}.",
        "",
        "| ID | v10 Py | v10 Rs | v10 Ts |",
        "|---|---|---|---|",
    ]
    removed = 0
    for cid in row_ids:
        calls = by_id.get(cid, [])
        form = forms.get(cid)
        if form is not None and "removed" in form:
            removed += 1
            cells = [f"removed: {form['removed']}"] * 3
        elif calls:
            cells = [
                "; ".join(call_form(c, model, lang) for c in calls if CELL_LANGUAGE[lang] in c.languages)
                for lang in ("py", "rs", "ts")
            ]
            if form is not None:
                cells = ["; ".join(part for part in (form[lang], cell) if part) for lang, cell in zip(("py", "rs", "ts"), cells)]
            cells = [cell or NO_FORM for cell in cells]
        elif form is not None:
            cells = [form["py"], form["rs"], form["ts"]]
            if "note" in form:
                cells[0] += f" ({form['note']})"
        else:
            problems.append(f"{cid}: no v10 form and no removal")
            cells = ["UNPLACED"] * 3
        cells = [cell.replace("|", "\\|") for cell in cells]
        lines.append(f"| {cid} | {cells[0]} | {cells[1]} | {cells[2]} |")
    lines.append("")
    lines.append(f"Removed rows: {removed} (each names its reason). Unplaced rows: {len(problems)}.")
    lines.append("")
    return "\n".join(lines), problems


def main() -> int:
    parser = argparse.ArgumentParser()
    _ = parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    text, problems = render()
    for problem in problems:
        print(f"problem: {problem}")
    if args.check:
        same = TARGET.is_file() and TARGET.read_text() == text
        print("capability-table.md is current" if same else "capability-table.md differs from the generated text")
        return 0 if same and not problems else 1
    _ = TARGET.write_text(text)
    print(f"wrote {TARGET} ({text.count(chr(10))} lines); unplaced rows: {len(problems)}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
