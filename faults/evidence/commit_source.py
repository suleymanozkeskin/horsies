"""Compares the source that a run recorded with the tree of a commit."""

from __future__ import annotations

import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from faults.runner.model import Err, Ok, Outcome
from faults.runner.source import SOURCE_FILES, SOURCE_FOLDERS

GIT_TIMEOUT_S: Final = 30
"""Engine tuning: a git that hangs ends the program. Reading one tree takes under a second."""

GIT_IGNORES_NONE: Final = 1
"""The exit code of ``git check-ignore`` when it ignores none of the paths."""


@dataclass(frozen=True, slots=True)
class GitFailed:
    command: str
    cause: str


@dataclass(frozen=True, slots=True)
class SourceDiffers:
    """The run did not run the tree of its commit."""

    changed: tuple[str, ...]
    missing: tuple[str, ...]
    added: tuple[str, ...]


def _git(repo_root: Path, arguments: Sequence[str], text: str = '', good: tuple[int, ...] = (0,)) -> Outcome[str, GitFailed]:
    command = f'git {" ".join(arguments)}'
    try:
        ended = subprocess.run(
            ['git', '-c', 'core.quotePath=false', *arguments],
            cwd=repo_root, input=text, capture_output=True, text=True, timeout=GIT_TIMEOUT_S, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return Err(GitFailed(command=command, cause=f'{type(error).__name__}: {error}'))
    if ended.returncode not in good:
        return Err(GitFailed(command=command, cause=ended.stderr.strip()))
    return Ok(ended.stdout)


def compare_source(repo_root: Path, commit: str, recorded: Mapping[str, str]) -> Outcome[None, GitFailed | SourceDiffers]:
    """``Ok`` when the recorded files are the files of ``commit``. A file that git ignores, such as a build output, may be there too."""
    listed = _git(repo_root, ['ls-tree', '-r', '-z', commit, '--', *SOURCE_FOLDERS, *SOURCE_FILES])
    if isinstance(listed, Err):
        return Err(listed.error)
    committed: dict[str, str] = {}
    for line in listed.value.split('\0'):
        if line:
            facts, _, path = line.partition('\t')
            committed[path] = facts.split(' ')[2]
    extra = sorted(set(recorded) - set(committed))
    ignored: set[str] = set()
    if extra:
        checked = _git(repo_root, ['check-ignore', '-z', '--stdin'], '\0'.join(extra), good=(0, GIT_IGNORES_NONE))
        if isinstance(checked, Err):
            return Err(checked.error)
        ignored = set(checked.value.split('\0'))
    changed = tuple(sorted(path for path, blob in committed.items() if path in recorded and recorded[path] != blob))
    missing = tuple(sorted(set(committed) - set(recorded)))
    added = tuple(path for path in extra if path not in ignored)
    if changed or missing or added:
        return Err(SourceDiffers(changed=changed, missing=missing, added=added))
    return Ok(None)
