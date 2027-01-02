#!/usr/bin/env python3
"""The groups of .github/workflows/evidence.yml: the proofs that spec/model/guarantees.toml claims, split into jobs.

    evidence_plan.py matrix --proofs <proofs>
    evidence_plan.py group --proofs <proofs> --name <group> --out <folder>
    evidence_plan.py judge --manifest <manifest of a group> --report <report.json of its run>

<proofs> is `all`, or names joined by `,` for a trial. The name of a fault row selects that row. The name of a requirement of
the manifest (`pgbouncer`) selects the tests that have it. Any other name selects the tests whose id has it as a part.

`matrix` prints one line, `matrix=<JSON>`, for $GITHUB_OUTPUT. `group` writes the manifest of one group for `faults/run`, and
compile.sh, which compiles its Rust tests: `faults/run` gives each test a time limit, and a compile must not use it.
`judge` asks for a passed result of each proof: `faults/run` also ends with 0 for a proof that it could not run.
Exit codes: 0 done, 1 a proof that did not pass, a claimed proof or a name that no entry of the manifest has, 2 a wrong call.
"""

from __future__ import annotations

import argparse
import json
import shlex
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPOSITORY))

from faults.evidence.claims import Claims, load_claims  # noqa: E402
from faults.runner.execute import cargo_package_selector, parse_cargo_entry_id  # noqa: E402
from faults.runner.manifest import load_manifest  # noqa: E402
from faults.runner.model import Err, ManifestEntry, RunnerKind, Verdict  # noqa: E402
from faults.runner.resolve import _extract_fault_row_markers  # noqa: E402

ALL_PROOFS: Final = 'all'
TESTS_OF_A_GROUP: Final = 20
"""Engine tuning: the most Python or TypeScript tests of one job. More makes fewer and longer jobs. It changes no result."""


class PlanError(Exception):
    """A claimed proof or a given name that no entry of the manifest has."""


@dataclass(frozen=True, slots=True)
class Proof:
    """One entry of the manifest and its text there."""

    entry: ManifestEntry
    text: str


def claimed_ids(claims: Claims) -> set[str]:
    """Every proof that the page names: the tests and rows of the claims and the rows of the fault tables. Pure."""
    of_claims = {proof_id for claim in claims.claims for proof in claim.proofs.values() for proof_id in (*proof.tests, *proof.rows)}
    return of_claims | {row for fault in claims.faults for row in fault.rows}


def read_claimed_proofs(repository: Path) -> tuple[Proof, ...]:
    """The manifest entries of the claimed proofs, each once. Raises PlanError."""
    manifest_path = repository / 'faults/manifest.toml'
    manifest = load_manifest(manifest_path)
    if isinstance(manifest, Err):
        raise PlanError(manifest.error.message)
    claims = load_claims(repository / 'spec/model/guarantees.toml', manifest.value)
    if isinstance(claims, Err):
        raise PlanError(str(claims.error))
    texts = manifest_path.read_text(encoding='utf-8').split('[[entry]]')[1:]
    wanted = claimed_ids(claims.value)
    found: dict[tuple[object, ...], Proof] = {}
    for entry, text in zip(manifest.value.entries, texts, strict=True):
        if entry.id in wanted:
            # One proof can stand in several cells. With another requirement (the pooler) it is another run.
            found.setdefault((entry.runner, entry.client, entry.id, entry.requires), Proof(entry, text))
    if missing := wanted - {proof.entry.id for proof in found.values()}:
        raise PlanError(f'claimed and not in the manifest: {sorted(missing)}')
    return tuple(found.values())


def _selects(name: str, entry: ManifestEntry) -> bool:
    if entry.runner is RunnerKind.HARNESS_ROW:
        return entry.id == name
    return name in entry.id or name in {requirement.value for requirement in entry.requires}


def selected(proofs: Sequence[Proof], names: str) -> tuple[Proof, ...]:
    """The proofs that `names` selects. Raises PlanError for a name that selects none. Pure."""
    if names == ALL_PROOFS:
        return tuple(proofs)
    wanted = [name.strip() for name in names.split(',') if name.strip()]
    unknown = [name for name in wanted if not any(_selects(name, proof.entry) for proof in proofs)]
    if unknown or not wanted:
        raise PlanError(f'these names select no claimed proof: {unknown or [names]}')
    return tuple(proof for proof in proofs if any(_selects(name, proof.entry) for name in wanted))


def _group_of(entry: ManifestEntry, file_of_row: Mapping[str, str]) -> str:
    match entry.runner:
        case RunnerKind.HARNESS_ROW:
            return f'row-{file_of_row[entry.id]}'
        case RunnerKind.CARGO:
            return f'rust-{parse_cargo_entry_id(entry.id)[0]}'
        case RunnerKind.PYTEST:
            return 'python'
        case RunnerKind.TS_E2E | RunnerKind.TS_UNIT:
            return 'typescript'
        case RunnerKind.MISSING:
            raise PlanError(f'{entry.id} is claimed and not built')


def files_of_rows(repository: Path) -> dict[str, str]:
    """The name of the test file of each fault row: the rows of one file run in one job."""
    return {
        row: Path(min(nodes).split('::')[0]).stem.removeprefix('test_')
        for row, nodes in _extract_fault_row_markers(repository).items()
    }


def groups_of(proofs: Sequence[Proof], file_of_row: Mapping[str, str]) -> dict[str, tuple[Proof, ...]]:
    """The proofs of each job by its name. Raises PlanError. Pure."""
    found: dict[str, list[Proof]] = {}
    for proof in proofs:
        found.setdefault(_group_of(proof.entry, file_of_row), []).append(proof)
    groups: dict[str, tuple[Proof, ...]] = {}
    for name, members in found.items():
        members.sort(key=lambda proof: proof.entry.id)
        if name not in ('python', 'typescript'):
            groups[name] = tuple(members)
            continue
        for start in range(0, len(members), TESTS_OF_A_GROUP):
            groups[f'{name}-{start // TESTS_OF_A_GROUP + 1}'] = tuple(members[start : start + TESTS_OF_A_GROUP])
    return dict(sorted(groups.items()))


def matrix_of(groups: Mapping[str, Sequence[Proof]]) -> dict[str, list[dict[str, str]]]:
    """The matrix: the name of each group and its kind, which decides what the job sets up. Pure."""
    return {'include': [{'group': name, 'kind': name.split('-')[0]} for name in groups]}


def manifest_text(proofs: Sequence[Proof]) -> str:
    """A manifest of these proofs alone. Pure."""
    guarantees = sorted({proof.entry.guarantee for proof in proofs})
    entries = ''.join(f'[[entry]]{proof.text.rstrip()}\n\n' for proof in proofs)
    return f'version = 1\nguarantees = {json.dumps(guarantees)}\n\n{entries}'


def compile_text(proofs: Sequence[Proof]) -> str:
    """A script that compiles the Rust tests of these proofs, each program once. Pure."""
    commands: dict[str, None] = {}
    for entry in (proof.entry for proof in proofs if proof.entry.runner is RunnerKind.CARGO):
        command = ['cargo', 'test', *cargo_package_selector(parse_cargo_entry_id(entry.id)[0], entry.cargo_manifest)]
        if entry.cargo_features:
            command += ['--features', ','.join(entry.cargo_features)]
        if entry.cargo_target is not None:
            command += ['--lib'] if entry.cargo_target == 'lib' else ['--test', entry.cargo_target]
        commands[shlex.join([*command, '--no-run'])] = None
    return '\n'.join(['#!/usr/bin/env bash', 'set -euxo pipefail', *commands, ''])


def not_passed(entries: Sequence[ManifestEntry], results: Sequence[Mapping[str, str]]) -> list[str]:
    """One line for each entry with no passed result. AMBER passes where the manifest allows it. Pure."""
    verdicts: dict[tuple[str, str, str], list[Verdict]] = {}
    for result in results:
        verdicts.setdefault((result['client'], result['cell'], result['id']), []).append(Verdict(result['verdict']))
    lines: list[str] = []
    for entry in entries:
        found = verdicts.get((entry.client.value, entry.cell, entry.id), [])
        passing = {Verdict.GREEN, Verdict.AMBER} if entry.amber_allowed else {Verdict.GREEN}
        if not found or not set(found) <= passing:
            lines.append(f'{entry.id}: {", ".join(verdict.value for verdict in found) or "no result"}')
    return lines


def _judge(manifest_path: Path, report: Path) -> int:
    manifest = load_manifest(manifest_path)
    if isinstance(manifest, Err):
        raise PlanError(manifest.error.message)
    if not report.is_file():
        raise PlanError(f'{report} does not exist: the run wrote no report')
    lines = not_passed(manifest.value.entries, json.loads(report.read_text(encoding='utf-8'))['entries'])
    for line in lines:
        print(f'::error::{line}')
    print(f'{len(manifest.value.entries) - len(lines)} of {len(manifest.value.entries)} proofs passed')
    return 1 if lines else 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    steps = parser.add_subparsers(dest='step', required=True)
    matrix, group = steps.add_parser('matrix'), steps.add_parser('group')
    for step in (matrix, group):
        step.add_argument('--proofs', required=True)
    group.add_argument('--name', required=True)
    group.add_argument('--out', type=Path, required=True)
    judge = steps.add_parser('judge')
    judge.add_argument('--manifest', type=Path, required=True)
    judge.add_argument('--report', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.step == 'judge':
            return _judge(args.manifest, args.report)
        groups = groups_of(selected(read_claimed_proofs(REPOSITORY), args.proofs), files_of_rows(REPOSITORY))
        if args.step == 'matrix':
            print(f'matrix={json.dumps(matrix_of(groups))}')
            return 0
        if args.name not in groups:
            raise PlanError(f'no group {args.name}')
    except PlanError as error:
        print(f'::error::{error}', file=sys.stderr)
        return 1
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / 'manifest.toml').write_text(manifest_text(groups[args.name]), encoding='utf-8')
    (args.out / 'compile.sh').write_text(compile_text(groups[args.name]), encoding='utf-8')
    print(f'{args.name}: {len(groups[args.name])} proofs')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
