# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Python bridge for the TypeScript generated-case runner.

`select` turns the runner options into the items of a run: the Python runner's items, the generated case text of each
seed, and the corpus entry metadata. `judge` runs the Python checker once over a batch manifest of observations and
writes one verdict per item. The script reads the Python generated worktree (its `PYTHONPATH`); it writes only the
output JSON file named by the caller.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import importlib.abc
import importlib.util
import io
import json
import os
import pathlib
import subprocess
import sys
from typing import Any, cast


class GitSnapshotLoader(importlib.abc.Loader):
    """Loads one Python module from the text of a git commit (no file is written)."""

    def __init__(self, source: str, origin: str) -> None:
        self.source = source
        self.origin = origin

    def create_module(self, spec: importlib.abc.ModuleSpec) -> None:
        return None

    def exec_module(self, module: Any) -> None:
        module.__file__ = self.origin
        exec(compile(self.source, self.origin, 'exec'), module.__dict__)


class GitSnapshotFinder(importlib.abc.MetaPathFinder):
    """Reads `tests.e2e.generated` modules from `commit` of the repository instead of the working tree."""

    def __init__(self, git_root: str, commit: str) -> None:
        self.git_root = git_root
        self.commit = commit

    def find_spec(
        self, fullname: str, path: Any, target: Any = None
    ) -> importlib.abc.ModuleSpec | None:
        if fullname != 'tests.e2e.generated' and not fullname.startswith('tests.e2e.generated.'):
            return None
        is_package = fullname == 'tests.e2e.generated'
        module_path = 'clients/python/' + fullname.replace('.', '/')
        repo_path = module_path + '/__init__.py' if is_package else module_path + '.py'
        result = subprocess.run(
            ['git', '-C', self.git_root, 'show', f'{self.commit}:{repo_path}'],
            capture_output=True,
            check=False,
        )
        if result.returncode != 0:
            raise ImportError(f'cannot read {repo_path} at {self.commit}: {result.stderr.decode("utf-8", "replace").strip()}')
        source = result.stdout.decode('utf-8')
        origin = f'git:{self.commit}:{repo_path}'
        loader = GitSnapshotLoader(source, origin)
        spec = importlib.util.spec_from_loader(fullname, loader, origin=origin, is_package=is_package)
        if spec is None:
            raise ImportError(f'cannot make a module spec for {fullname} at {self.commit}')
        if is_package:
            spec.submodule_search_locations = []
        return spec


def install_python_snapshot() -> None:
    """When PERENNIAL_GEN_PYTHON_COMMIT is set, import the generated layer from that git commit of PERENNIAL_GEN_GIT_ROOT."""
    commit = os.environ.get('PERENNIAL_GEN_PYTHON_COMMIT', '').strip()
    if commit == '':
        return
    git_root = os.environ.get('PERENNIAL_GEN_GIT_ROOT', '').strip()
    if git_root == '':
        raise RuntimeError('PERENNIAL_GEN_PYTHON_COMMIT needs PERENNIAL_GEN_GIT_ROOT')
    verified = subprocess.run(
        ['git', '-C', git_root, 'rev-parse', '--verify', f'{commit}^{{commit}}'],
        capture_output=True,
        check=False,
    )
    if verified.returncode != 0:
        raise RuntimeError(f'the Python generated commit {commit!r} is not in {git_root}')
    sys.meta_path.insert(0, GitSnapshotFinder(git_root, commit))


install_python_snapshot()

from tests.e2e.generated.bounds import REPORT_SHRINK_RUNS_MAXIMUM
from tests.e2e.generated.bulk import repeat_difference
from tests.e2e.generated.case import Case, canonical_json, parse_case
from tests.e2e.generated.checks import CheckReport, format_report, judge
from tests.e2e.generated.corpus import CorpusEntry, known_open_signatures, load_corpus, parse_entry, signature_from, signature_json
from tests.e2e.generated.failure import draft_entry, format_failure, target_of
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.live_filter import LivePlan, NotLive, plan_live
from tests.e2e.generated.live_pins import read_pinned_seeds
from tests.e2e.generated.moves import candidates as case_candidates, case_size
from tests.e2e.generated.runner import KnownFindings, classify
from tests.e2e.generated.selection import CorpusItem, FileItem, Item, RepeatItem, SeedItem, item_id, select_items
from tests.e2e.generated.sets import SetName, load_sets, parse_shard
from tests.e2e.generated.shrink import Shrunk
from tests.e2e.generated.signature import Signature, signatures_of

JsonObject = dict[str, Any]
PYTHON_CORPUS_REPO_PATH = 'clients/python/tests/e2e/generated/corpus'
PYTHON_SETS_REPO_PATH = 'clients/python/tests/e2e/generated/sets.toml'


class SnapshotEntryPath:
    """The path read that `corpus.parse_entry` uses, over the text of one file at the Python snapshot commit."""

    def __init__(self, name: str, source: str) -> None:
        self.name = name
        self.stem = pathlib.PurePosixPath(name).stem
        self.source = source

    def read_text(self, encoding: str = 'utf-8') -> str:
        return self.source

    def open(self, mode: str = 'r', encoding: str = 'utf-8') -> io.BytesIO | io.StringIO:
        if 'b' in mode:
            return io.BytesIO(self.source.encode('utf-8'))
        return io.StringIO(self.source)


def git_output(git_root: str, args: list[str]) -> str:
    result = subprocess.run(['git', '-C', git_root, *args], capture_output=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(f'git {" ".join(args)} failed: {result.stderr.decode("utf-8", "replace").strip()}')
    return result.stdout.decode('utf-8')


def load_python_corpus(python_corpus: pathlib.Path) -> tuple[CorpusEntry, ...]:
    """The Python corpus from the snapshot commit when one is named, else from the worktree folder."""
    commit = os.environ.get('PERENNIAL_GEN_PYTHON_COMMIT', '').strip()
    if commit == '':
        return load_corpus(python_corpus)
    git_root = os.environ.get('PERENNIAL_GEN_GIT_ROOT', '').strip()
    names_text = git_output(git_root, ['ls-tree', '-r', '--name-only', commit, '--', PYTHON_CORPUS_REPO_PATH])
    names = sorted(name for name in names_text.splitlines() if name.endswith('.json'))
    entries = []
    for repo_path in names:
        source = git_output(git_root, ['show', f'{commit}:{repo_path}'])
        entries.append(parse_entry(cast('pathlib.Path', SnapshotEntryPath(pathlib.PurePosixPath(repo_path).name, source))))
    return tuple(entries)


def load_python_sets() -> dict[str, Any]:
    """The sets file from the snapshot commit when one is named, else from the working tree."""
    commit = os.environ.get('PERENNIAL_GEN_PYTHON_COMMIT', '').strip()
    if commit == '':
        return load_sets()
    git_root = os.environ.get('PERENNIAL_GEN_GIT_ROOT', '').strip()
    source = git_output(git_root, ['show', f'{commit}:{PYTHON_SETS_REPO_PATH}'])
    path = SnapshotEntryPath('sets.toml', source)
    return load_sets(cast('pathlib.Path', path))


def load_both_corpora(python_corpus: pathlib.Path, ts_corpus: pathlib.Path) -> tuple[CorpusEntry, ...]:
    """Every entry of the Python corpus and the TypeScript corpus, by name. Raises ValueError on a repeated name."""
    entries = (*load_python_corpus(python_corpus), *load_corpus(ts_corpus))
    names = [entry.name for entry in entries]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise ValueError(f'the corpus folders repeat entry names: {", ".join(repeated)}')
    return tuple(sorted(entries, key=lambda entry: entry.name))


def corpus_metadata(entry: CorpusEntry, python_names: frozenset[str]) -> JsonObject:
    return {
        'name': entry.name,
        'status': entry.status,
        'reason': entry.reason,
        'target': signature_json(entry.target),
        'known': [signature_json(signature) for signature in entry.known],
        'source': 'python' if entry.name in python_names else 'typescript',
    }


def item_plan(item: Item, python_names: frozenset[str]) -> JsonObject:
    """One selected item with its case text, listing and corpus metadata."""
    match item:
        case SeedItem(seed=seed):
            case: Case = generate(seed)
            kind, seed_value, metadata = 'seed', seed, None
        case FileItem(case=case):
            kind, seed_value, metadata = 'file', None, None
        case CorpusItem(entry=entry):
            case = entry.case
            kind, seed_value, metadata = 'corpus', None, corpus_metadata(entry, python_names)
        case RepeatItem(seed=seed):
            case = generate(seed)
            kind, seed_value, metadata = 'twice', seed, None
    return {
        'id': item_id(item),
        'kind': kind,
        'seed': seed_value,
        'case_text': canonical_json(case),
        'listing': listing(case),
        'corpus': metadata,
    }


def select_command(args: argparse.Namespace) -> int:
    python_entries = load_python_corpus(pathlib.Path(args.python_corpus))
    python_names = frozenset(entry.name for entry in python_entries)
    corpus = load_both_corpora(pathlib.Path(args.python_corpus), pathlib.Path(args.ts_corpus))
    files = tuple(FileItem(pathlib.Path(path).name, parse_case(pathlib.Path(path).read_text(encoding='utf-8'))) for path in args.case)
    spec = None if args.set_name is None else load_python_sets()[cast('SetName', args.set_name)]
    if args.date is None:
        day = datetime.datetime.now(datetime.timezone.utc).date()
    else:
        day = datetime.date.fromisoformat(args.date)
    items = select_items(tuple(args.seed), files, spec, corpus, day, parse_shard(args.shard))
    payload = {'items': [item_plan(item, python_names) for item in items]}
    pathlib.Path(args.out).write_text(json.dumps(payload, sort_keys=True, ensure_ascii=True), encoding='utf-8')
    return 0


def passed_verdict(item: JsonObject) -> JsonObject:
    return {'id': item['id'], 'outcome': 'passed', 'names': [], 'broken': [], 'signatures': [], 'target': None, 'message': ''}


def failed_verdict(item: JsonObject, report: CheckReport, message: str, target: Signature | None = None) -> JsonObject:
    signatures = signatures_of(report)
    return {
        'id': item['id'],
        'outcome': 'failed',
        'names': [],
        'broken': list(report.broken),
        'signatures': [signature.text() for signature in signatures],
        'target': None if target is None else {'signature': signature_json(target), 'text': target.text()},
        'message': message,
    }


def known_verdict(item: JsonObject, names: tuple[str, ...], report: CheckReport) -> JsonObject:
    broken = ', '.join(report.broken)
    signatures = signatures_of(report)
    return {
        'id': item['id'],
        'outcome': 'known',
        'names': list(names),
        'broken': list(report.broken),
        'signatures': [signature.text() for signature in signatures],
        'message': f'known finding of this build (corpus {", ".join(names)}): {broken}',
    }


def not_observed_verdict(item: JsonObject, case: Case, text: str) -> JsonObject:
    metadata = item['corpus']
    if isinstance(metadata, dict):
        message = f'corpus {metadata["name"]}: the case was not observed: {text}'
    else:
        message = f'seed {case.seed}: the case was not observed: {text}'
    return {
        'id': item['id'],
        'outcome': 'not_observed',
        'names': [],
        'broken': [],
        'signatures': [],
        'message': f'{message}\n{listing(case)}',
    }


def corpus_name(item: JsonObject) -> str:
    return cast('str', cast('JsonObject', item['corpus'])['name'])


def corpus_target(item: JsonObject) -> Signature:
    return signature_from(cast('JsonObject', item['corpus'])['target'], 'target')


def judge_report(item: JsonObject, case: Case, report: CheckReport, corpus: tuple[CorpusEntry, ...]) -> JsonObject:
    """The verdict on one observed run: fixed corpus entries must pass; unknown findings fail."""
    metadata = item['corpus']
    if isinstance(metadata, dict) and metadata['status'] == 'fixed':
        if report.passed:
            return passed_verdict(item)
        return failed_verdict(
            item,
            report,
            f'corpus {metadata["name"]} is fixed but fails:\n{format_report(report)}\n{listing(case)}',
            target_of(signatures_of(report), corpus),
        )
    if report.passed:
        return passed_verdict(item)
    signatures = signatures_of(report)
    known = known_open_signatures(corpus)
    new = tuple(signature for signature in signatures if signature not in known)
    if isinstance(metadata, dict) and metadata['status'] == 'open':
        target = corpus_target(item)
        if target not in signatures:
            return failed_verdict(
                item,
                report,
                f'corpus {corpus_name(item)}: the target {target.text()} is gone:\n{format_report(report)}\n{listing(case)}',
            )
        if new:
            new_text = ', '.join(signature.text() for signature in new)
            return failed_verdict(
                item,
                report,
                f'corpus {corpus_name(item)}: a new finding [{new_text}]:\n{format_report(report)}\n{listing(case)}',
                target_of(new, corpus),
            )
    match classify(signatures, corpus):
        case KnownFindings(names=names):
            return known_verdict(item, names, report)
        case _:
            return failed_verdict(item, report, f'{format_report(report)}\n{listing(case)}', target_of(signatures, corpus))


def observation_of(run: JsonObject) -> JsonObject:
    return cast('JsonObject', json.loads(pathlib.Path(cast('str', run['observation'])).read_text(encoding='utf-8')))


def judge_item(item: JsonObject, corpus: tuple[CorpusEntry, ...]) -> JsonObject:
    case = parse_case(cast('str', item['case_text']))
    runs = cast('list[JsonObject]', item['runs'])
    if item['kind'] == 'twice':
        failures = [run['failure'] for run in runs if run['kind'] == 'not_observed']
        if failures:
            text = ' / '.join(json.dumps(failure, sort_keys=True) for failure in failures)
            return {
                'id': item['id'],
                'outcome': 'not_observed',
                'names': [],
                'broken': [],
                'signatures': [],
                'message': f'seed {case.seed}: a run was not observed: {text}\n{listing(case)}',
            }
        reports = [judge(case, observation_of(run)) for run in runs]
        difference = repeat_difference(reports[0], reports[1])
        if difference is not None:
            return failed_verdict(item, reports[0], f'seed {case.seed}: two runs disagree: {difference}\n{listing(case)}')
        return judge_report(item, case, reports[0], corpus)
    run = runs[0]
    if run['kind'] == 'not_observed':
        return not_observed_verdict(item, case, json.dumps(run['failure'], sort_keys=True))
    report = judge(case, observation_of(run))
    return judge_report(item, case, report, corpus)


def judge_command(args: argparse.Namespace) -> int:
    corpus = load_both_corpora(pathlib.Path(args.python_corpus), pathlib.Path(args.ts_corpus))
    manifest = json.loads(pathlib.Path(args.manifest).read_text(encoding='utf-8'))
    results = [judge_item(item, corpus) for item in cast('list[JsonObject]', manifest['items'])]
    payload = {'results': results}
    pathlib.Path(args.out).write_text(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=True) + '\n', encoding='utf-8')
    return 0


def live_pins_command(args: argparse.Namespace) -> int:
    pins = [{'mode': mode, 'seed': seed} for mode, seed in read_pinned_seeds()]
    pathlib.Path(args.out).write_text(json.dumps({'pins': pins}, sort_keys=True, ensure_ascii=True), encoding='utf-8')
    return 0


def moves_command(args: argparse.Namespace) -> int:
    case = parse_case(pathlib.Path(args.case).read_text(encoding='utf-8'))
    candidates = [canonical_json(candidate) for candidate in case_candidates(case)]
    pathlib.Path(args.out).write_text(
        json.dumps({'candidates': candidates, 'runs_limit': REPORT_SHRINK_RUNS_MAXIMUM}, sort_keys=True, ensure_ascii=True),
        encoding='utf-8',
    )
    return 0


def signatures_command(args: argparse.Namespace) -> int:
    case = parse_case(pathlib.Path(args.case).read_text(encoding='utf-8'))
    observation = cast('JsonObject', json.loads(pathlib.Path(args.observation).read_text(encoding='utf-8')))
    report = judge(case, observation)
    payload = {'passed': report.passed, 'signatures': [signature_json(signature) for signature in signatures_of(report)]}
    pathlib.Path(args.out).write_text(json.dumps(payload, sort_keys=True, ensure_ascii=True), encoding='utf-8')
    return 0


def describe_failure_command(args: argparse.Namespace) -> int:
    original_case = parse_case(pathlib.Path(args.original_case).read_text(encoding='utf-8'))
    original_observation = cast('JsonObject', json.loads(pathlib.Path(args.original_observation).read_text(encoding='utf-8')))
    original_report = judge(original_case, original_observation)
    target = next((signature for signature in signatures_of(original_report) if signature.text() == args.target_text), None)
    if target is None:
        print(f'describe-failure: no signature {args.target_text!r} in the report of {args.original_case}', file=sys.stderr)
        return 1
    shrunk_case = parse_case(pathlib.Path(args.shrunk_case).read_text(encoding='utf-8'))
    shrunk_observation = cast('JsonObject', json.loads(pathlib.Path(args.shrunk_observation).read_text(encoding='utf-8')))
    known = signatures_of(judge(shrunk_case, shrunk_observation))
    saved_on = datetime.datetime.now(datetime.timezone.utc).date()
    entry = draft_entry(shrunk_case, target, known, saved_on)
    result = Shrunk(
        case=shrunk_case,
        size_before=case_size(original_case),
        size_after=case_size(shrunk_case),
        runs=args.runs,
        rounds=args.rounds,
        stop=args.stop,
    )
    text = format_failure(original_case, original_report, result, target, entry)
    pathlib.Path(args.out).write_text(text, encoding='utf-8')
    return 0


def live_plan_command(args: argparse.Namespace) -> int:
    plans: list[JsonObject] = []
    for seed in args.seed:
        case = dataclasses.replace(generate(seed), runtime='live')
        plan = plan_live(case)
        if isinstance(plan, NotLive):
            plans.append({'seed': seed, 'live': False, 'reason': plan.reason, 'detail': plan.detail})
            continue
        assert isinstance(plan, LivePlan)
        plans.append(
            {
                'seed': seed,
                'live': True,
                'mode': case.mode,
                'case_text': canonical_json(case),
                'faults': [
                    {
                        'case_index': fault.case_index,
                        'point': fault.point,
                        'path': fault.path,
                        'form': fault.form,
                        'stage': fault.stage,
                    }
                    for fault in plan.faults
                ],
                'held_gates': sorted([stage, path] for stage, path in plan.held_gates),
            }
        )
    pathlib.Path(args.out).write_text(json.dumps({'plans': plans}, sort_keys=True, ensure_ascii=True), encoding='utf-8')
    return 0


def parse_arguments(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Select and judge TypeScript generated cases with the Python runner.')
    commands = parser.add_subparsers(dest='command', required=True)
    select = commands.add_parser('select')
    select.add_argument('--python-corpus', required=True)
    select.add_argument('--ts-corpus', required=True)
    select.add_argument('--seed', action='append', type=int, default=[])
    select.add_argument('--case', action='append', default=[])
    select.add_argument('--set', dest='set_name', default=None)
    select.add_argument('--shard', default='0/1')
    select.add_argument('--date', default=None)
    select.add_argument('--out', required=True)
    select.set_defaults(handler=select_command)
    judge_parser = commands.add_parser('judge')
    judge_parser.add_argument('--manifest', required=True)
    judge_parser.add_argument('--python-corpus', required=True)
    judge_parser.add_argument('--ts-corpus', required=True)
    judge_parser.add_argument('--out', required=True)
    judge_parser.set_defaults(handler=judge_command)
    live_parser = commands.add_parser('live-plan')
    live_parser.add_argument('--seed', action='append', type=int, default=[])
    live_parser.add_argument('--out', required=True)
    live_parser.set_defaults(handler=live_plan_command)
    pins_parser = commands.add_parser('live-pins')
    pins_parser.add_argument('--out', required=True)
    pins_parser.set_defaults(handler=live_pins_command)
    moves_parser = commands.add_parser('moves')
    moves_parser.add_argument('--case', required=True)
    moves_parser.add_argument('--out', required=True)
    moves_parser.set_defaults(handler=moves_command)
    signatures_parser = commands.add_parser('signatures')
    signatures_parser.add_argument('--case', required=True)
    signatures_parser.add_argument('--observation', required=True)
    signatures_parser.add_argument('--out', required=True)
    signatures_parser.set_defaults(handler=signatures_command)
    describe_parser = commands.add_parser('describe-failure')
    describe_parser.add_argument('--original-case', required=True)
    describe_parser.add_argument('--original-observation', required=True)
    describe_parser.add_argument('--shrunk-case', required=True)
    describe_parser.add_argument('--shrunk-observation', required=True)
    describe_parser.add_argument('--target-text', required=True)
    describe_parser.add_argument('--runs', type=int, required=True)
    describe_parser.add_argument('--rounds', type=int, required=True)
    describe_parser.add_argument('--stop', choices=['fixed_point', 'runs_limit'], required=True)
    describe_parser.add_argument('--out', required=True)
    describe_parser.set_defaults(handler=describe_failure_command)
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_arguments(argv)
    return cast('int', args.handler(args))


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
