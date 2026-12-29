"""Print, for each row of capability-table.md, where the capability is in the Rust crate, as a Markdown table.

For a row that model calls carry: the Rust type and method of each call (the forms of tools/parity_facts.py).
For a row of a definition, value or rule: the table's "v10 Rs" cell. For every row: the names in the "v10 Rs" cell
(`Type::item`, `.method(`) that the crate does not have, so a reader sees where the table and the crate differ.

Usage: python3 -I tools/capability_rows.py   (run from spec/rust)
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

RUST_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RUST_DIR / "tools"))
import parity_facts  # noqa: E402
from rust_source import read_crate  # noqa: E402

TABLE = parity_facts.API_DIR / "capability-table.md"
# Words of a "v10 Rs" cell that are Rust or prose, not crate names.
NOT_CRATE_NAMES = {"new", "into", "to_string", "parse", "await", "ok", "err", "unwrap", "map", "clone", "iter",
                   "collect", "as_str", "len", "from", "default", "Ok", "Err", "Some", "None", "Result", "Option",
                   "Vec", "String", "Duration", "Box", "Self", "std", "chrono", "serde"}


def crate_names() -> set[str]:
    """Every type, method, variant and field name of the crate (its module tree)."""
    crate = read_crate(parity_facts.DEFAULT_CRATE)
    names: set[str] = set(crate.types) | set(crate.functions) | set(crate.macros)
    for items in crate.types.values():
        for item in items:
            names |= set(item.methods) | set(item.fields) | {v.name for v in item.variants}
    for impl in crate.impls:
        names |= set(impl.methods)
    names |= {"PerennialError", "workflow"}
    return names


def cell_names(cell: str) -> set[str]:
    code = " ".join(re.findall(r"`([^`]*)`", cell)) or cell
    found = set(re.findall(r"\b\w+::(\w+)", code)) | set(re.findall(r"\.(\w+)\(", code))
    found |= set(re.findall(r"\b([A-Z][A-Za-z]+)::", code))
    return {name for name in found if name not in NOT_CRATE_NAMES and not name.isupper()}


def rust_forms(model: parity_facts.model_module.Model) -> dict[str, list[str]]:
    by_call: dict[str, list[str]] = {}
    for form in parity_facts.facts(model)["forms"]:
        owner = form["owner"]
        text = f"{owner}::{form['member']}" if owner != "<module>" else f"perennial::{form['member']}"
        entry = by_call.setdefault(form["call"], [])
        if text not in entry and not owner.startswith("blocking::"):
            entry.append(text)
    forms: dict[str, list[str]] = {}
    for call in model.calls:
        if "rust" not in call.languages:
            continue
        for row in call.capability:
            entry = forms.setdefault(row, [])
            for text in by_call.get(call.id, [f"{call.id}: a Rust language form"]):
                if text not in entry:
                    entry.append(text)
    return forms


def main() -> int:
    model = parity_facts.model_module.load()
    forms = rust_forms(model)
    names = crate_names()
    print("| ID | Where in the Rust crate | Names of the table's Rust cell that the crate does not have |")
    print("|---|---|---|")
    for line in TABLE.read_text().splitlines():
        cells = [c.strip() for c in line.split(" | ")]
        if not re.match(r"^\| [A-Z]+-\d+", line) or len(cells) < 5:
            continue
        row = cells[0].lstrip("| ").strip()
        rs_cell = cells[4]
        where = ", ".join(f"`{f}`" for f in forms.get(row, [])) or rs_cell.replace("|", "\\|")
        missing = sorted(n for n in cell_names(rs_cell) if n not in names)
        print(f"| {row} | {where} | {', '.join(f'`{m}`' for m in missing)} |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
