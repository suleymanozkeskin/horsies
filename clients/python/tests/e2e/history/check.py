"""The history checker command.

Usage: python -m tests.e2e.history.check <history.jsonl> [--slices <folder>]

It runs every predicate over the whole history and prints each finding with its promise ids and its evidence, then the
number of subjects of each predicate; a predicate with none is "not exercised", never a pass. With `--slices`, it writes
the slice of each finding (`findings.slice_of`) as a history file of its own: `<n>-<predicate>.jsonl`.

Each long-run scenario of the history (`form.long_run_scenarios`) is complete only with its own closing record
(`HistoryClosed`); an incomplete one is refused, because its missing answers would read as lost calls. A history with no
record is refused too: a driver that died before its first line leaves one.

Exit 0 when no violation is found; 1 when a violation is printed; 2 for a usage or read error, an empty history or an
incomplete long run.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from tests.e2e.history.findings import CheckReport, slice_of
from tests.e2e.history.form import HistoryClosed, Record, long_run_scenarios, parse_history_text, write_history_file
from tests.e2e.history.predicates import PREDICATE_NAMES, check_history


def incomplete_long_runs(records: tuple[Record, ...]) -> list[str]:
    """The long-run scenarios of the history that have no closing record of their own."""
    closed = {record.scenario for record in records if isinstance(record.detail, HistoryClosed)}
    return sorted(long_run_scenarios(records) - closed)


def write_slices(report: CheckReport, records: tuple[Record, ...], folder: Path) -> list[Path]:
    """Writes the slice of each finding of `report` into `folder`; gives the paths in finding order."""
    folder.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for number, finding in enumerate(report.findings, start=1):
        path = folder / f'{number}-{finding.predicate}.jsonl'
        write_history_file(path, slice_of(finding, records))
        paths.append(path)
    return paths


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Check one whole history file against the history predicates.')
    parser.add_argument('history', type=Path)
    parser.add_argument('--slices', type=Path, default=None, help='write the slice of each finding into this folder')
    args = parser.parse_args(argv)
    text = ''
    failure: str | None = None
    try:
        text = args.history.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError) as error:
        failure = str(error)
    if failure is not None:
        print(f'check: {failure}', file=sys.stderr)
        return 2
    parsed, bad_lines = parse_history_text(text)
    records = tuple(parsed)
    if not records:
        print(f'check: {args.history}: no record: refused as empty', file=sys.stderr)
        return 2
    incomplete = incomplete_long_runs(records)
    if incomplete:
        print(f'check: {args.history}: long runs with no closing record: {incomplete}: refused as incomplete', file=sys.stderr)
        return 2
    report = check_history(records)
    for violation in bad_lines:
        print(f'form: {args.history}:{violation.line}: {violation.detail}')
    for line in report.lines():
        print(line)
    for count in report.subjects:
        state = 'not exercised' if count.subjects == 0 else f'{count.subjects} subjects'
        print(f'subjects: {count.predicate}: {state}')
    if args.slices is not None and report.findings:
        for path in write_slices(report, records, args.slices):
            print(f'slice: {path}')
    if bad_lines or not report.clean:
        return 1
    print(f'check: clean: {report.records} records, {report.scenarios} scenarios, {len(PREDICATE_NAMES)} predicates')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
