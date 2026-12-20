# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Runs a range of seeds and writes their coverage records, then merges records into the report (design 8 package 11).

    python -m tests.e2e.generated.coverage_run shard --catalog CATALOG.toml --first 1 --count 2000 --shard 0/4 --out part0.json
    python -m tests.e2e.generated.coverage_run merge --catalog CATALOG.toml --out report.md part0.json part1.json ...

`shard` runs the seeds `first .. first + count - 1` whose position is `INDEX` modulo `COUNT`, each on the test runtime in a
database of its own (`case_runner.run_case`), and writes one record per seed. It judges nothing: a case that fails a check is
still a case that reached its cells. A seed that the harness could not observe is recorded as not observed, with its cause.
`merge` adds the records of the parts and writes the report as Markdown.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from tests.e2e.generated.case_runner import CaseNotObserved, run_case
from tests.e2e.generated.coverage import (
    PRODUCIBLE,
    CaseCoverage,
    Catalog,
    CatalogReadError,
    CoverageGaps,
    CoverageReport,
    Pair,
    build_report,
    coverage_gaps,
    load_catalog,
    not_observed,
    record_of,
)
from tests.e2e.generated.generate import generate
from tests.e2e.generated.palette_spec import CRASH_POINTS
from tests.e2e.generated.sets import ShardTextError, parse_shard


def _record_json(record: CaseCoverage) -> dict[str, Any]:  # SAFETY: a coverage record in its JSON form: text keys, values of any JSON type
    return {
        'seed': record.seed,
        'observed': record.observed,
        'note': record.note,
        'values': [list(p) for p in record.values],
        'cells': list(record.cells),
        'armed': list(record.armed),
        'fired': list(record.fired),
    }


def _record_of_json(data: dict[str, Any]) -> CaseCoverage:  # SAFETY: a coverage record in its JSON form: text keys, values of any JSON type
    pairs: tuple[Pair, ...] = tuple((str(d), str(v)) for d, v in data['values'])
    return CaseCoverage(int(data['seed']), bool(data['observed']), str(data['note']), pairs, tuple(data['cells']), tuple(data['armed']), tuple(data['fired']))


async def run_seeds(catalog: Catalog, seeds: list[int]) -> tuple[list[CaseCoverage], float]:
    """The records of `seeds`, in order, and the seconds that the run took."""
    started = time.monotonic()
    records: list[CaseCoverage] = []
    for seed in seeds:
        case = generate(seed)
        ran = await run_case(case)
        if isinstance(ran, CaseNotObserved):
            records.append(not_observed(seed, repr(ran.failure)))
        else:
            records.append(record_of(seed, case, ran.observation, catalog))
    return records, time.monotonic() - started


def render(catalog: Catalog, report: CoverageReport, gaps: CoverageGaps, conditions: str) -> str:
    """The Markdown report."""
    reached = sum(1 for c in catalog.cells if report.cell_cases.get(c.id, 0) > 0)
    lines = ['# Coverage of the generated programs over the end-to-end catalog', '', conditions, '']
    lines += [
        f'- Seeds run: {report.seeds}; observed: {report.observed}; not observed: {len(report.not_observed)}.',
        f'- Catalog cells: {len(catalog.cells)}; reached by at least one case: {reached}; '
        f'unreached with every value producible: {len(gaps.unreached)}; unreached because the grammar lacks a value: {len(gaps.grammar)}.',
        '',
        '## Crash points',
        '',
        '| Crash point | Armed (faults) | Fired (faults) |',
        '|---|---|---|',
    ]
    lines += [f'| `{p}` | {report.armed.get(p, 0)} | {report.fired.get(p, 0)} |' for p in CRASH_POINTS]
    lines += ['', f'Crash points never fired: {", ".join(gaps.crash_points_unfired) or "none"}.', '']
    lines += ['## Cases per dimension value', '', 'Cases that reached the value (one case counts once). `0`: a producible value that no case reached.', '']
    lines += ['| Dimension | Value | Cases |', '|---|---|---|']
    for dimension in sorted(PRODUCIBLE):
        for value in sorted(PRODUCIBLE[dimension]):
            lines.append(f'| {dimension} | `{value}` | {report.value_cases.get((dimension, value), 0)} |')
    lines += ['', '## Cases per reached cell', '', '| Cell | Cases |', '|---|---|']
    lines += [f'| `{c.id}` | {report.cell_cases[c.id]} |' for c in catalog.cells if report.cell_cases.get(c.id, 0) > 0]
    lines += ['', '## Gap list: cells no case reached, every value producible', '', 'The cells to act on: add a production, or a scenario owns them.', '']
    lines += [f'- `{cell}`' for cell in gaps.unreached] or ['- none']
    lines += ['', '## Gap list: cells that need a value the grammar cannot make', '', '| Cell | Values the grammar lacks |', '|---|---|']
    lines += [f'| `{g.cell}` | {", ".join(f"{d}={v}" for d, v in g.missing)} |' for g in gaps.grammar]
    if report.not_observed:
        lines += ['', '## Seeds not observed', '']
        lines += [f'- seed {seed}: {note}' for seed, note in report.not_observed]
    return '\n'.join(lines) + '\n'


def _shard(arguments: argparse.Namespace) -> int:
    catalog = load_catalog(Path(arguments.catalog))
    shard = parse_shard(arguments.shard)
    seeds = [s for position, s in enumerate(range(arguments.first, arguments.first + arguments.count)) if shard.holds(position)]
    records, seconds = asyncio.run(run_seeds(catalog, seeds))
    payload = {'seconds': seconds, 'shard': arguments.shard, 'records': [_record_json(r) for r in records]}
    Path(arguments.out).write_text(json.dumps(payload, sort_keys=True), encoding='utf-8')
    print(f'{len(records)} seeds in {seconds:.0f} s -> {arguments.out}')
    return 0


def _merge(arguments: argparse.Namespace) -> int:
    catalog = load_catalog(Path(arguments.catalog))
    records: list[CaseCoverage] = []
    seconds: list[float] = []
    for name in arguments.parts:
        part = json.loads(Path(name).read_text(encoding='utf-8'))
        seconds.append(float(part['seconds']))
        records += [_record_of_json(r) for r in part['records']]
    records.sort(key=lambda r: r.seed)
    report = build_report(records)
    conditions = f'Conditions: {len(arguments.parts)} parts, seeds {records[0].seed} to {records[-1].seed}; part wall seconds {", ".join(f"{s:.0f}" for s in seconds)}.'
    Path(arguments.out).write_text(render(catalog, report, coverage_gaps(catalog, report), conditions), encoding='utf-8')
    print(arguments.out)
    return 0


@dataclass(frozen=True)
class _CommandFailed:
    message: str


def _run_command(arguments: argparse.Namespace) -> int | _CommandFailed:
    try:
        return _shard(arguments) if arguments.command == 'shard' else _merge(arguments)
    except (CatalogReadError, ShardTextError) as failure:
        return _CommandFailed(message=str(failure))


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog='coverage_run')
    commands = parser.add_subparsers(dest='command', required=True)
    shard = commands.add_parser('shard')
    shard.add_argument('--catalog', required=True)
    shard.add_argument('--first', type=int, required=True)
    shard.add_argument('--count', type=int, required=True)
    shard.add_argument('--shard', default='0/1')
    shard.add_argument('--out', required=True)
    merge = commands.add_parser('merge')
    merge.add_argument('--catalog', required=True)
    merge.add_argument('--out', required=True)
    merge.add_argument('parts', nargs='+')
    arguments = parser.parse_args(argv)
    result = _run_command(arguments)
    if isinstance(result, _CommandFailed):
        print(f'coverage_run: {result.message}', file=sys.stderr)
        return 2
    return result


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
