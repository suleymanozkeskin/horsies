#!/usr/bin/env python3
"""Does the evidence of a proven commit still hold for a later commit? Run it before a release tag, in a clone with both commits:

    git show <proven>:.github/scripts/evidence_still_holds.py | python3 -I - <proven> <commit to tag> --run <id of the evidence run>

The guarantees page rests on a run that proved one commit. The page and its results come after that run, and so can a text. Every file
of the repository is an input of every proof, except the files of a part of scripts/repository_graph.toml that says `read_by_no_proof`.
The evidence holds when:
- the proven commit is in the history of the commit to tag;
- each path that differs between the two belongs to such a part, or is an output of the evidence: the results file and the page;
- the run on GitHub is green, ran the workflow of the proven commit on that commit, and its results file is the committed one;
- the marked blocks of the page are what its program writes from these results.

A change cannot approve itself: this program, the graph and its reasons are the ones of the proven commit. That is why the call above
reads the program with `git show`. A copy that differs from it refuses to run.

It needs git, cargo and gh, and writes nothing to the repository. Exit 0: the evidence holds. 1: it does not, with each cause.
2: no answer: a wrong call, or git, cargo or GitHub gave none.
"""
from __future__ import annotations

import argparse
import importlib.util
import io
import json
import subprocess
import sys
import tarfile
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any, Final, NoReturn

PROGRAM: Final = '.github/scripts/evidence_still_holds.py'
GRAPH: Final = 'scripts/repository_graph.py'
WORKFLOW: Final = '.github/workflows/group-verify.yml'
RESULTS: Final = 'faults/evidence/results.json'
PAGE: Final = 'website/src/content/docs/concepts/guarantees.md'
ARTIFACT: Final = 'evidence-page'
# What the program of the page reads.
PAGE_INPUTS: Final = ('faults', 'spec/model', PAGE)
ENDS_AFTER_S: Final = 120
"""Engine tuning: a program that hangs ends the check with no answer. Each call takes a few seconds."""


@dataclass(frozen=True, slots=True)
class Kept:
    """A changed path that no proof reads, or that the evidence itself writes."""

    path: str
    reason: str


@dataclass(frozen=True, slots=True)
class Refused:
    path: str
    cause: str


def no_answer(cause: str) -> NoReturn:
    print(f'NO ANSWER: {cause}', file=sys.stderr)
    raise SystemExit(2)


def run(*command: str, folder: Path | None = None) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(command, cwd=folder, capture_output=True, timeout=ENDS_AFTER_S, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        no_answer(f'{command[0]}: {type(error).__name__}: {error}')


def answer_of(*command: str, folder: Path | None = None) -> bytes:
    done = run(*command, folder=folder)
    if done.returncode != 0:
        no_answer(f'{" ".join(command[:4])}: {done.stderr.decode(errors="replace").strip()[-400:]}')
    return done.stdout


def commit_of(repository: Path, name: str) -> str:
    return answer_of('git', 'rev-parse', '--verify', '--quiet', f'{name}^{{commit}}', folder=repository).decode().strip() or no_answer(f'not a commit: {name}')


def changed_paths(repository: Path, proven: str, tagged: str) -> tuple[str, ...]:
    """Each path whose content, file mode or presence differs. A moved file is two of them."""
    named = answer_of('git', 'diff', '--raw', '--no-renames', '--no-ext-diff', '--ignore-submodules=none', '-z', proven, tagged, folder=repository).decode()
    return tuple(named.split('\0')[1::2])


def graph_program(repository: Path, proven: str, folder: Path) -> ModuleType:
    """The graph program of the proven commit."""
    file = folder / Path(GRAPH).name
    file.write_bytes(answer_of('git', 'show', f'{proven}:{GRAPH}', folder=repository))
    spec = importlib.util.spec_from_file_location('repository_graph_of_the_proven_commit', file)
    if spec is None or spec.loader is None:
        no_answer(f'{GRAPH} of {proven} is no Python module')
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def sort_paths(graph: Any, paths: Sequence[str]) -> tuple[list[Kept], list[Refused]]:
    """Which changed paths leave the evidence as it is. Pure. Raises GraphRefused for a graph with a mark that cannot be true."""
    marked = graph.read_by_no_proof
    kept: list[Kept] = []
    refused: list[Refused] = []
    for path in paths:
        owner = graph.owner_of(path)
        if path in (RESULTS, PAGE):
            kept.append(Kept(path, 'The evidence run writes it, and it is checked below.'))
        elif owner in marked:
            kept.append(Kept(path, marked[owner]))
        else:
            refused.append(Refused(path, f'an input of the proofs ({owner})' if owner else 'no part of the graph owns it, so it counts as an input'))
    return kept, refused


def check_the_run(repository: Path, run_id: str, proven: str, committed: bytes, folder: Path) -> list[str]:
    """Why the run on GitHub does not prove the commit with these results."""
    facts = json.loads(answer_of('gh', 'run', 'view', run_id, '--json', 'headSha,conclusion,status', folder=repository))
    workflow = answer_of('gh', 'api', f'repos/{{owner}}/{{repo}}/actions/runs/{run_id}', '--jq', '.path', folder=repository).decode().strip()
    causes: list[str] = []
    if facts['headSha'] != proven:
        causes.append(f'the run {run_id} is of the commit {facts["headSha"]}, not of {proven}')
    if workflow.partition('@')[0] != WORKFLOW:
        causes.append(f'the run {run_id} is one of {workflow}, not of {WORKFLOW}')
    if (facts['status'], facts['conclusion']) != ('completed', 'success'):
        causes.append(f'the run {run_id} is not green: {facts["status"]} {facts["conclusion"]}')
    if causes:
        return causes
    answer_of('gh', 'run', 'download', run_id, '--name', ARTIFACT, '--dir', str(folder), folder=repository)
    given = folder / Path(RESULTS).name
    if not given.is_file():
        return [f'the artifact {ARTIFACT} of the run {run_id} has no {given.name}']
    if given.read_bytes() != committed:
        return [f'{RESULTS} is not the file that the run {run_id} gave']
    named = json.loads(committed)['commit']
    return [] if len(named) >= 7 and proven.startswith(named) else [f'{RESULTS} names the commit {named}, not {proven}']


def check_the_page(repository: Path, tagged: str, folder: Path) -> list[str]:
    """Why the page is not what its program writes. The caller knows that the program and the claims are the proven ones."""
    packed = answer_of('git', 'archive', tagged, '--', *PAGE_INPUTS, folder=repository)
    with tarfile.open(fileobj=io.BytesIO(packed)) as archive:
        archive.extractall(folder, filter='data')
    done = run(sys.executable, '-I', str(folder / 'faults/evidence_page'), 'write', '--check', folder=folder)
    return [] if done.returncode == 0 else [f'the page: {done.stderr.decode(errors="replace").strip()[-400:]}']


def main(arguments: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog='evidence_still_holds.py')
    parser.add_argument('proven')
    parser.add_argument('tagged')
    parser.add_argument('--run', required=True, help='the id of the evidence run on GitHub')
    given = parser.parse_args(arguments)
    if not given.run.isdecimal():
        no_answer(f'not the id of a run: {given.run}')
    repository = Path(answer_of('git', 'rev-parse', '--show-toplevel').decode().strip())
    proven, tagged = commit_of(repository, given.proven), commit_of(repository, given.tagged)
    own = globals().get('__file__')
    if own and Path(own).is_file() and Path(own).read_bytes() != answer_of('git', 'show', f'{proven}:{PROGRAM}', folder=repository):
        no_answer(f'this is not the program of the proven commit. Call it with: git show {given.proven}:{PROGRAM} | python3 -I - {given.proven} {given.tagged} --run {given.run}')
    causes: list[str] = []
    if run('git', 'merge-base', '--is-ancestor', proven, tagged, folder=repository).returncode != 0:
        causes.append('the proven commit is not in the history of the commit to tag')
    with tempfile.TemporaryDirectory() as place:
        folder = Path(place)
        module = graph_program(repository, proven, folder)
        try:
            with module.tree_of(repository, proven) as tree:
                kept, refused = sort_paths(module.read_graph(tree), changed_paths(repository, proven, tagged))
        except module.GraphRefused as error:
            no_answer(f'the graph of the proven commit: {error}')
        causes += [f'{one.path}: {one.cause}' for one in refused]
        committed = run('git', 'show', f'{tagged}:{RESULTS}', folder=repository)
        if committed.returncode != 0:
            causes.append(f'the commit to tag has no {RESULTS}')
        else:
            causes += check_the_run(repository, given.run, proven, committed.stdout, folder / 'artifact')
        # Only then the program of the page and the claims are the proven ones.
        if not causes:
            (folder / 'tagged').mkdir()
            causes += check_the_page(repository, tagged, folder / 'tagged')
    if causes:
        print(f'NO: the evidence of {proven} does not hold for {tagged}:')
        print('\n'.join(f'    {cause}' for cause in causes))
        return 1
    print(f'YES: the evidence of {proven} (run {given.run}) holds for {tagged}. {len(kept)} files differ, and no proof reads them:')
    print('\n'.join(f'    {one.path}: {one.reason}' for one in kept))
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
