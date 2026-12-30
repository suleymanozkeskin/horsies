"""The source that a run ran: the git blob id of each file that its builds and its tests read.

A tree without git can compute it, and git can compare it with a commit, file by file.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Final

SOURCE_FOLDERS: Final = ('.cargo', 'clients', 'core', 'faults', 'spec', 'webui')
"""The core has the built web UI inside, and tests run the programs of ``spec``."""

SOURCE_FILES: Final = ('Cargo.lock', 'Cargo.toml', 'rust-toolchain.toml')

BUILD_FOLDERS: Final = frozenset({'node_modules', 'target', '.venv', '__pycache__', '.pytest_cache', '.ruff_cache', 'out'})
"""Folders that a build, a test tool or a run fills: the rows write their reports into ``faults/tier1/out`` and ``faults/tier2/out``. A committed file inside one is not recorded, and the comparison then refuses the run."""


def blob_id(content: bytes) -> str:
    """The id that git gives to a file with this content."""
    return hashlib.sha1(b'blob %d\0' % len(content) + content, usedforsecurity=False).hexdigest()


def read_source(repo_root: Path) -> Mapping[str, str]:
    """The blob id of each source file, by its path from the root. Raises ``OSError`` for an unreadable file."""
    found = {name: blob_id((repo_root / name).read_bytes()) for name in SOURCE_FILES if (repo_root / name).is_file()}
    for top in SOURCE_FOLDERS:
        for folder, folders, files in os.walk(repo_root / top):
            links = [name for name in folders if os.path.islink(os.path.join(folder, name))]
            folders[:] = [name for name in folders if name not in BUILD_FOLDERS and name not in links]
            for name in (*files, *links):
                path = Path(folder, name)
                content = os.fsencode(os.readlink(path)) if path.is_symlink() else path.read_bytes() if path.is_file() else None
                if content is not None:
                    found[path.relative_to(repo_root).as_posix()] = blob_id(content)
    return found
