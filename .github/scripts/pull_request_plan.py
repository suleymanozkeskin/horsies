"""Plans the jobs of tests.yml for an event: a pull request that changes only the website runs the checks that read it.

    python3 -I .github/scripts/pull_request_plan.py --event pull_request --base <commit of the base>
    python3 -I .github/scripts/pull_request_plan.py --event push

Every other event runs every job, and so does every other pull request, apart from the TypeScript jobs: they run when a path
that they read changes. The build of the site, its links and the tests of its scripts are in deploy-docs.yml.

It prints the plan, and writes it to $GITHUB_OUTPUT.
Exit codes: 0 the plan is written, 2 a pull request has no base, or git finds no merge base with it.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping, Sequence
from enum import StrEnum
from pathlib import Path
from typing import Final

# `python3 -I` leaves the folder of the script out.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from landing_plan import EXIT_REFUSED, changed_paths, covers


class JobGroup(StrEnum):
    """Jobs of tests.yml that run together. The value is the output of the job `scope` that starts them."""

    RUST = 'run_rust'
    # The crates outside the workspace. One of them builds the code blocks of the Rust pages.
    OUTSIDE_CRATES = 'run_outside_crates'
    PYTHON = 'run_python'
    # The dev wheel and the job `unit`, which type-checks the Python blocks of every page. `unit` is the check that main
    # requires, and GitHub counts a skipped job as passed, so it runs for every pull request.
    PYTHON_UNIT = 'run_python_unit'
    GENERATED = 'run_generated'
    TYPESCRIPT = 'run_typescript'
    # The dev addon and the job `typescript`, which type-checks the code blocks of the TypeScript pages.
    TYPESCRIPT_UNIT = 'run_typescript_unit'


WEBSITE: Final[str] = 'website/'
# What each group reads of the website. A group that is not here reads nothing of it.
WEBSITE_READERS: Final[Mapping[JobGroup, tuple[str, ...]]] = {
    JobGroup.PYTHON_UNIT: (WEBSITE,),
    JobGroup.OUTSIDE_CRATES: ('website/src/content/docs/rust/',),
    JobGroup.TYPESCRIPT_UNIT: ('website/src/content/docs/typescript/',),
    JobGroup.GENERATED: ('website/scripts/', 'website/src/content/docs/typescript/tasks/errors.md'),
}
TYPESCRIPT_GROUPS: Final[frozenset[JobGroup]] = frozenset({JobGroup.TYPESCRIPT, JobGroup.TYPESCRIPT_UNIT})
# The TypeScript client loads an addon that is built from the core. The type check of its jobs covers two programs outside the
# folder of the client (clients/typescript/tests/outside-programs), and tests.yml holds the versions of its runtimes.
TYPESCRIPT_READS: Final[tuple[str, ...]] = (
    '.github/workflows/tests.yml', 'Cargo.lock', 'Cargo.toml', 'clients/typescript/', 'core/', 'crossclient/cross_language/',
    'faults/tier1/clients/typescript/', 'rust-toolchain.toml', 'website/src/content/docs/typescript/',
)


def reads_one_of(patterns: Sequence[str], paths: Sequence[str]) -> bool:
    return any(covers(pattern, path) for pattern in patterns for path in paths)


def groups_of(paths: Sequence[str]) -> frozenset[JobGroup]:
    """The groups that a pull request with these changed paths runs. One with no changed path runs every group."""
    if not paths:
        return frozenset(JobGroup)
    if all(covers(WEBSITE, path) for path in paths):
        return frozenset(group for group, patterns in WEBSITE_READERS.items() if reads_one_of(patterns, paths))
    if reads_one_of(TYPESCRIPT_READS, paths):
        return frozenset(JobGroup)
    return frozenset(JobGroup) - TYPESCRIPT_GROUPS


def outputs_of(groups: frozenset[JobGroup]) -> dict[str, str]:
    """The lines for $GITHUB_OUTPUT."""
    return {group.value: str(group in groups).lower() for group in JobGroup}


def main() -> int:
    parser = argparse.ArgumentParser(description='Plan the jobs of tests.yml for an event.')
    parser.add_argument('--event', required=True, help='the name of the event that started the run')
    parser.add_argument('--base', default='', help='the commit of the base of a pull request')
    arguments = parser.parse_args()
    if arguments.event != 'pull_request':
        groups = frozenset(JobGroup)
        print(f'Every job, because the event is {arguments.event}.')
    else:
        # Without a base, git would compare with an empty name.
        paths = changed_paths(arguments.base) if arguments.base else None
        if paths is None:
            print(f'::error::git finds no merge base of HEAD and the base {arguments.base!r}', file=sys.stderr)
            return EXIT_REFUSED
        groups = groups_of(paths)
        print(f'{len(paths)} changed paths against {arguments.base}')
    outputs = outputs_of(groups)
    for name, runs in outputs.items():
        print(f'- {name}: {runs}')
    written = os.environ.get('GITHUB_OUTPUT')
    if written:
        with open(written, 'a', encoding='utf-8') as handle:
            handle.writelines(f'{name}={runs}\n' for name, runs in outputs.items())
    return 0


if __name__ == '__main__':
    sys.exit(main())
