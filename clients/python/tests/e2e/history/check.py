"""The history checker command.

Usage: python -m tests.e2e.history.check <history.jsonl>

Exit 0 when no violation is found; 1 when a violation is printed; 2 for a usage or read error.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from tests.e2e.history.form import parse_history_text
from tests.e2e.history.predicates import check_history


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Check one whole history file against the history predicates.')
    parser.add_argument('history', type=Path)
    args = parser.parse_args(argv)
    text = ''
    failure: str | None = None
    try:
        text = args.history.read_text(encoding='utf-8')
    except OSError as error:
        failure = str(error)
    if failure is not None:
        print(f'check: {failure}', file=sys.stderr)
        return 2
    records, bad_lines = parse_history_text(text)
    report = check_history(tuple(records))
    for violation in bad_lines:
        print(f'form: {args.history}:{violation.line}: {violation.detail}')
    for line in report.lines():
        print(line)
    if bad_lines or not report.clean:
        return 1
    print(f'check: clean: {report.records} records, {report.scenarios} scenarios, 6 predicates')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
