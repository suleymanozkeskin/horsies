"""The suites that a fast rehearsal runs: those whose inputs changed since the last green one (tests-full.yml, the job `choose`).

    python3 -I .github/scripts/rehearsal_suites.py --head <commit> [--since <commit>]

It writes `suites`, the names with spaces between them, to $GITHUB_OUTPUT, and says why to $GITHUB_STEP_SUMMARY. With no `--since`, with one
that is not an ancestor of the head, and for a path that SUITES_OF_PATHS does not name, it gives every suite.

A green rehearsal of some suites is a base as good as one of all: what it left out had no changed input since the green one before it.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from typing import Final

ALL: Final = ('core', 'python', 'rust', 'typescript')

# The suites that read a path, by the beginning of the path; the longest beginning counts. Name here only a path whose change cannot
# turn a test of another suite red. Everything else, such as core/, spec/, scripts/, the workflows and the lock file, starts every suite.
# The job `unit` of the Python client reads files of every client, so it runs with each suite (tests.yml, run_unit).
SUITES_OF_PATHS: Final[dict[str, tuple[str, ...]]] = {
    'clients/python/': ('python',),
    'clients/rust/': ('rust',),
    'clients/typescript/': ('typescript',),
    # Tests of the Python and of the TypeScript client read the pages and the changelog.
    'website/': ('python', 'typescript'),
    'CHANGELOG.md': ('python', 'typescript'),
    # The fault rows are in no fast rehearsal. Tests of the Python client read their lock files and their manifest.
    'faults/': ('python',),
}


def suites_of(path: str) -> tuple[str, ...]:
    named = [beginning for beginning in SUITES_OF_PATHS if path.startswith(beginning)]
    return SUITES_OF_PATHS[max(named, key=len)] if named else ALL


def chosen(paths: list[str]) -> dict[str, str]:
    """Each suite that `paths` start, with the first path that starts it."""
    because: dict[str, str] = {}
    for path in paths:
        for suite in suites_of(path):
            because.setdefault(suite, path)
    return {suite: because[suite] for suite in ALL if suite in because}


def git(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(['git', *arguments], capture_output=True, text=True, check=False)


def choose(head: str, since: str) -> dict[str, str]:
    """The suites for the change from `since` to `head`, with the reason of each."""
    if not since:
        return dict.fromkeys(ALL, 'no green fast rehearsal of this branch is known')
    if git('merge-base', '--is-ancestor', since, head).returncode != 0:
        return dict.fromkeys(ALL, f'{since} is no ancestor of {head}')
    changed = git('diff', '--name-only', '--no-renames', '-z', since, head)
    if changed.returncode != 0:
        return dict.fromkeys(ALL, f'git diff gave {changed.returncode}: {changed.stderr.strip()}')
    return chosen([path for path in changed.stdout.split('\0') if path])


def main() -> None:
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--head', required=True)
    parser.add_argument('--since', default='')
    arguments = parser.parse_args()
    suites = choose(arguments.head, arguments.since)
    lines = [f'Suites of this fast rehearsal: **{" ".join(suites) or "none, no input changed"}** (since {arguments.since or "nothing"})', '']
    lines += [f'- {suite}: {reason}' for suite, reason in suites.items()]
    print('\n'.join(lines))
    for variable, text in (('GITHUB_OUTPUT', f'suites={" ".join(suites)}'), ('GITHUB_STEP_SUMMARY', '\n'.join(lines))):
        if name := os.environ.get(variable):
            with open(name, 'a', encoding='utf-8') as file:
                print(text, file=file)


if __name__ == '__main__':
    sys.exit(main())
