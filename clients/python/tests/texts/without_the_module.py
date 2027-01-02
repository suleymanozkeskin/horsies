"""A pytest plugin for the tests that read texts: they use enums of the client and need no compiled module, so no build.

The stand-in for the module is the one of website/scripts/errors_reference_alone.py. It serves the import of a few modules of the client
and is closed then: a test that reads, calls or prints anything of the compiled module stops with `StandInRead`.

With `--record-opened-files=<path>` the plugin also writes the files of the repository that the tests opened, one in each line. So
.github/scripts/test_jobs_of_a_pull_request.py finds a file that a test reads and that does not start it.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPOSITORY / 'website/scripts'))

import errors_reference_alone  # noqa: E402

opened: set[str] = set()


def record(event: str, arguments: tuple[object, ...]) -> None:
    """Notes each path that is opened or listed."""
    if event in ('open', 'os.listdir', 'os.scandir') and arguments and isinstance(arguments[0], (str, bytes, os.PathLike)):
        opened.add(os.path.abspath(os.fsdecode(arguments[0])))


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption('--record-opened-files', type=Path, default=None, metavar='PATH', help='write the files of the repository that the tests opened')


def pytest_configure(config: pytest.Config) -> None:
    if config.getoption('--record-opened-files') is not None:
        sys.addaudithook(record)
    errors_reference_alone.load_the_client()


def pytest_unconfigure(config: pytest.Config) -> None:
    wanted: Path | None = config.getoption('--record-opened-files')
    if wanted is not None:
        inside = sorted(os.path.realpath(path) for path in opened if path.startswith(f'{REPOSITORY}{os.sep}') and os.path.isfile(path))
        wanted.write_text(''.join(f'{os.path.relpath(path, REPOSITORY)}\n' for path in inside), encoding='utf-8')
