"""Options of the generated-case runner: which cases to run.

`--gen-seed N` (repeatable), `--gen-case FILE` (a case text file, repeatable), `--gen-set landing|nightly|gate` (the seeds of
the set and the corpus), `--gen-shard INDEX/COUNT`, `--gen-date YYYY-MM-DD` (the day of the fresh seeds; default: today, UTC).
Without any of the first three, the runner collects no case.
"""

from __future__ import annotations

import pytest
from tests.e2e.generated.sets import SET_NAMES


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup('generated cases')
    group.addoption('--gen-seed', action='append', type=int, default=[], help='run the case of this seed')
    group.addoption('--gen-case', action='append', default=[], help='run the case in this file (case text)')
    group.addoption('--gen-set', action='store', choices=SET_NAMES, default=None, help='run a set and the corpus')
    group.addoption('--gen-shard', action='store', default='0/1', help='INDEX/COUNT: run every COUNT-th case')
    group.addoption('--gen-date', action='store', default=None, help='the day of the fresh seeds, YYYY-MM-DD')
