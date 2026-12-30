"""The crates that a release publishes to crates.io, in the order that crates.io accepts.

    python3 -I .github/scripts/release_crates.py order                 one name in each line
    python3 -I .github/scripts/release_crates.py outputs               crates=<JSON list>, for $GITHUB_OUTPUT
    python3 -I .github/scripts/release_crates.py check <crate> ...     refuses a list that is not a valid order of all of them
    python3 -I .github/scripts/release_crates.py dry-run               prints the order and runs `cargo publish --dry-run`
    python3 -I .github/scripts/release_crates.py names [--auth trusted|token] [<crate> ...]
                                                                       reads on crates.io whether each name is free or ours

The set comes from `cargo metadata`: every member of the root workspace, but for those with `publish = false`. The order comes from
their dependencies. `names` only reads; no command of this program publishes anything.

Exit codes: 0 done, 1 refused (each line names the crate and the cause), 2 a wrong call, 3 crates.io gave no usable answer.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Final, Literal

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
REGISTRY: Final[str] = 'https://crates.io/api/v1/crates'
# crates.io refuses a request with no name of its client.
CLIENT: Final[str] = 'release-crate-names'
# Engine tuning: a longer wait only shows a dead connection later.
ANSWER_SECONDS: Final[int] = 30
# A dependency with a path and no version. Cargo leaves it out of the package when it is a dev-dependency.
NO_VERSION: Final[str] = '*'

Auth = Literal['trusted', 'token']


@dataclass(frozen=True, slots=True)
class Need:
    """A dependency on another member of the workspace that the published manifest holds."""

    crate: str
    requirement: str


@dataclass(frozen=True, slots=True)
class Crate:
    name: str
    version: str
    repository: str
    needs: tuple[Need, ...]


@dataclass(frozen=True, slots=True)
class Refused:
    causes: tuple[str, ...]


def crates_of(metadata: dict[str, Any]) -> dict[str, Crate] | Refused:  # SAFETY: a JSON document has values of many types
    """The published members of the workspace, by name. Refuses a crate that no user could install. Pure."""
    members = {package['name']: package for package in metadata['packages']}
    # `publish` is null with no limit, and a list of the permitted registries otherwise; `publish = false` is the empty list.
    published = {name: package for name, package in members.items() if package['publish'] != []}
    crates: dict[str, Crate] = {}
    causes: list[str] = []
    for name, package in published.items():
        needs = tuple(
            Need(dependency['name'], dependency['req'])
            for dependency in package['dependencies']
            if dependency['name'] in members and not (dependency['kind'] == 'dev' and dependency['req'] == NO_VERSION)
        )
        for need in needs:
            if need.crate not in published:
                causes.append(f'{name} needs {need.crate}, which has publish = false')
            elif need.requirement != f'^{members[need.crate]["version"]}':
                causes.append(f'{name} needs {need.crate} {need.requirement}, and this release has {members[need.crate]["version"]}')
        crates[name] = Crate(name, package['version'], package['repository'] or '', needs)
    versions = sorted({crate.version for crate in crates.values()})
    if len(versions) > 1:
        causes.append(f'the published crates have more than one version: {", ".join(versions)}')
    if not crates:
        causes.append('the workspace has no published crate')
    return Refused(tuple(causes)) if causes else crates


def order_of(crates: dict[str, Crate]) -> tuple[str, ...] | Refused:
    """Each crate after every crate that it needs. Of two that could come next, the first by name, so the order is one. Pure."""
    order: list[str] = []
    left = set(crates)
    while left:
        ready = sorted(name for name in left if not any(need.crate in left for need in crates[name].needs))
        if not ready:
            return Refused((f'these crates need each other: {", ".join(sorted(left))}',))
        order.append(ready[0])
        left.remove(ready[0])
    return tuple(order)


def faults_of(order: Sequence[str], crates: dict[str, Crate]) -> tuple[str, ...]:
    """Why `order` is no valid order of all of `crates`; empty when it is one. Pure."""
    faults = [f'{name} stands {order.count(name)} times in the list' for name in sorted(set(order)) if order.count(name) > 1]
    faults += [f'{name} is not a published crate of the workspace' for name in sorted(set(order) - crates.keys())]
    faults += [f'{name} is missing' for name in sorted(crates.keys() - set(order))]
    for position, name in enumerate(order):
        if name in crates:
            faults += [f'{name} stands before {need.crate}, which it needs' for need in crates[name].needs if need.crate not in order[:position]]
    return tuple(faults)


class Name(Enum):
    FREE = 'free'
    OURS = 'ours'
    TAKEN = 'taken by someone else'


@dataclass(frozen=True, slots=True)
class NoAnswer:
    cause: str


def read_registry(path: str) -> dict[str, Any] | None | NoAnswer:  # SAFETY: a JSON document has values of many types
    """The document of crates.io below `path`, or None when crates.io does not know it."""
    request = urllib.request.Request(f'{REGISTRY}/{path}', headers={'User-Agent': CLIENT})
    try:
        with urllib.request.urlopen(request, timeout=ANSWER_SECONDS) as answer:
            document = json.load(answer)
    except urllib.error.HTTPError as error:
        return None if error.code == 404 else NoAnswer(f'{path}: HTTP {error.code}')
    except (OSError, ValueError) as error:
        return NoAnswer(f'{path}: {error}')
    return document if isinstance(document, dict) else NoAnswer(f'{path}: the answer is no JSON object')


def state_of_name(name: str, owner: str, read: Callable[[str], dict[str, Any] | None | NoAnswer]) -> Name | NoAnswer:
    """Whether `name` is free on crates.io, or belongs to the GitHub login `owner`."""
    match read(f'{name}/owners'):
        case None:
            return Name.FREE
        case NoAnswer() as failed:
            return failed
        case {'users': list(users)}:
            logins = {str(user.get('login', '')).lower() for user in users if isinstance(user, dict)}
            return Name.OURS if owner.lower() in logins else Name.TAKEN
        case _:
            return NoAnswer(f'{name}/owners: the answer has no list of users')


def fault_of_name(name: str, state: Name, auth: Auth) -> str | None:
    """Why a release with `auth` cannot publish `name`. Pure."""
    match state, auth:
        case Name.TAKEN, _:
            return f'{name} belongs to someone else on crates.io'
        case Name.FREE, 'trusted':
            return f'{name} is not on crates.io yet, and trusted publishing cannot make a new crate: use crates_auth=token'
        case (Name.FREE, 'token') | (Name.OURS, _):
            return None


def read_workspace() -> dict[str, Crate] | Refused:
    done = subprocess.run(
        ['cargo', 'metadata', '--no-deps', '--offline', '--format-version', '1'], cwd=REPOSITORY, capture_output=True, text=True, check=False,
    )
    if done.returncode != 0:
        return Refused((f'cargo metadata: {done.stderr.strip()}',))
    return crates_of(json.loads(done.stdout))


def refuse(causes: Sequence[str], code: int = 1) -> int:
    for cause in causes:
        print(f'::error::{cause}', file=sys.stderr)
    return code


def dry_run(order: Sequence[str]) -> int:
    """One command for all of them: cargo builds each package against the packages that it made before it."""
    command = ['cargo', 'publish', '--dry-run', *(part for name in order for part in ('-p', name))]
    print(' '.join(command), flush=True)
    return 1 if subprocess.run(command, cwd=REPOSITORY, check=False).returncode != 0 else 0


def names(wanted: Sequence[str], owner: str, auth: Auth) -> int:
    faults: list[str] = []
    for name in wanted:
        state = state_of_name(name, owner, read_registry)
        if isinstance(state, NoAnswer):
            return refuse([f'crates.io: {state.cause}'], 3)
        print(f'{name}: {state.value}')
        fault = fault_of_name(name, state, auth)
        if fault is not None:
            faults.append(fault)
    return refuse(faults) if faults else 0


def main(arguments: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description='The crates of a release, in order.')
    commands = parser.add_subparsers(dest='command', required=True)
    for command in ('order', 'outputs', 'dry-run'):
        commands.add_parser(command)
    commands.add_parser('check').add_argument('crates', nargs='+')
    of_names = commands.add_parser('names')
    of_names.add_argument('--auth', choices=('trusted', 'token'), default='token')
    of_names.add_argument('crates', nargs='*')
    called = parser.parse_args(arguments)

    crates = read_workspace()
    if isinstance(crates, Refused):
        return refuse(crates.causes)
    order = order_of(crates)
    if isinstance(order, Refused):
        return refuse(order.causes)
    match called.command:
        case 'order':
            print('\n'.join(order))
            return 0
        case 'outputs':
            print(f'crates={json.dumps(order)}')
            return 0
        case 'check':
            faults = faults_of(called.crates, crates)
            print(f'{len(called.crates)} crates' if not faults else 'the list is refused')
            return refuse(faults) if faults else 0
        case 'dry-run':
            return dry_run(order)
        case _:
            # https://github.com/<owner>/<repository>: a login of crates.io is a login of GitHub.
            owner = crates[order[0]].repository.removeprefix('https://github.com/').split('/')[0]
            return names(called.crates or order, owner, called.auth)


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
