"""Check each negative case of negative_cases.py alone, and print one line per case.

A case is a line marked `# pyright: ignore[<rules>]  # NEG <id>: <rule text>`. The script writes a copy of the file
with the ignore comments removed (in a temporary folder), runs pyright strict on it with the project configuration,
and reports for each case the rules that pyright gave on its line. A case is refused when every rule of its ignore
comment is among them. A line with an error and no NEG mark is a problem. Exit 0: every case is refused and no other
line has an error.

Usage (from the repository root): uv run python spec/tests/python/run_negatives.py
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONFIG = HERE.parent.parent / "pyrightconfig.json"
SOURCE = HERE / "negative_cases.py"
MARK = re.compile(r"  # pyright: ignore\[([A-Za-z, ]+)\]  # NEG (\w+): (.*)$")


def main() -> int:
    lines = SOURCE.read_text().split("\n")
    cases: dict[int, tuple[str, set[str], str]] = {}
    stripped: list[str] = []
    for number, line in enumerate(lines, 1):
        match = MARK.search(line)
        if match is None:
            stripped.append(line)
            continue
        rules = {rule.strip() for rule in match.group(1).split(",")}
        cases[number] = (match.group(2), rules, match.group(3))
        stripped.append(line[: match.start()] + f"  # NEG {match.group(2)}: {match.group(3)}")
    with tempfile.TemporaryDirectory() as folder:
        probe = Path(folder) / "negative_cases.py"
        text = "\n".join(stripped).replace("# pyright: reportUnnecessaryTypeIgnoreComment=true", "#")
        _ = probe.write_text(text)
        result = subprocess.run(
            ["pyright", "-p", str(CONFIG), "--outputjson", str(probe)], capture_output=True, text=True, check=False
        )
    report = json.loads(result.stdout)
    found: dict[int, set[str]] = {}
    for item in report["generalDiagnostics"]:
        if item["severity"] == "error":
            found.setdefault(item["range"]["start"]["line"] + 1, set()).add(item.get("rule", "?"))
    failures = 0
    for number, (case_id, rules, text) in cases.items():
        given = found.get(number, set())
        refused = rules <= given
        failures += 0 if refused else 1
        verdict = "refused" if refused else "NOT REFUSED"
        print(f"{case_id}\tline {number}\t{verdict}\t{', '.join(sorted(given)) or '-'}\t{text}")
    for number, rules in sorted(found.items()):
        if number not in cases:
            failures += 1
            print(f"UNMARKED\tline {number}\t{', '.join(sorted(rules))}")
    print(f"cases {len(cases)}, not as expected {failures}, pyright exit {result.returncode}")
    return 0 if failures == 0 and result.returncode == 1 else 1


if __name__ == "__main__":
    sys.exit(main())
