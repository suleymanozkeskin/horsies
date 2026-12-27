"""Options of the generated-case runner: which cases to run.

`--gen-seed N` (repeatable), `--gen-case FILE` (a case text file, repeatable), `--gen-set landing|nightly|gate` (the seeds of
the set and the corpus), `--gen-shard INDEX/COUNT`, `--gen-date YYYY-MM-DD` (the day of the fresh seeds; default: today, UTC).
Without any of the first three, the runner collects no case.

`--test-shard INDEX/COUNT` runs every COUNT-th test of the collected tests of any file, the generated cases included. The
shards of one COUNT run each test once.
"""

from __future__ import annotations

import pytest
from tests.e2e.generated.selection import ids_of_shard
from tests.e2e.generated.sets import SET_NAMES, ShardTextError, parse_shard


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup('generated cases')
    group.addoption('--gen-seed', action='append', type=int, default=[], help='run the case of this seed')
    group.addoption('--gen-case', action='append', default=[], help='run the case in this file (case text)')
    group.addoption('--gen-set', action='store', choices=SET_NAMES, default=None, help='run a set and the corpus')
    group.addoption('--gen-shard', action='store', default='0/1', help='INDEX/COUNT: run every COUNT-th case')
    group.addoption('--gen-date', action='store', default=None, help='the day of the fresh seeds, YYYY-MM-DD')
    group.addoption('--test-shard', action='store', default='0/1', help='INDEX/COUNT: run every COUNT-th collected test')


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    try:
        shard = parse_shard(str(config.getoption('--test-shard')))
    except ShardTextError as failure:
        raise pytest.UsageError(f'--test-shard: {failure}') from failure
    chosen = ids_of_shard([item.nodeid for item in items], shard)
    config.hook.pytest_deselected(items=[item for item in items if item.nodeid not in chosen])
    items[:] = [item for item in items if item.nodeid in chosen]
