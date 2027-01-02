"""The writer of the history of a long run: one JSON line per record, written and flushed as the record is made.

The callers, the observers, the injector and the watch of the workers are tasks of one driver process, on one event
loop, so one writer serves them all and no two writes mix. A record is in the file once its line is flushed: a driver
that dies leaves every record before its death, and no closing record, so the checker refuses the history as incomplete.
Each source has its own order, counted from 0 in the order of the writes.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from pathlib import Path
from typing import IO, Final

from tests.e2e.history.form import (
    Answer,
    AnswerDetail,
    Call,
    CallDetail,
    Record,
    Setting,
    SettingDetail,
    Source,
    record_json,
)

SETTING_SOURCES: Final[frozenset[Source]] = frozenset({Source.LONG_RUN_FAULTS, Source.LONG_RUN_WORKERS, Source.LONG_RUN_PROGRAM})


def now_ns() -> int:
    """The monotonic clock of the driver, the one clock of every `at_ns` of a long run."""
    return time.monotonic_ns()


class HistoryWriter:
    """Writes the records of one long run to a new file: a file that exists is refused (`FileExistsError`), so a run
    never adds to the history of another. `close` closes the file; the closing record is a record like the others
    (`HistoryClosed`), written by the driver before it."""

    __slots__ = ('_file', '_orders', 'scenario', 'written')

    def __init__(self, path: Path, scenario: str) -> None:
        self._file: IO[str] = path.open('x', encoding='utf-8')
        self._orders: Counter[Source] = Counter()
        self.scenario = scenario
        self.written = 0

    def _write(self, record: Record) -> None:
        self._file.write(json.dumps(record_json(record), sort_keys=True, separators=(',', ':'), ensure_ascii=True) + '\n')
        self._file.flush()
        self.written += 1

    def _order(self, source: Source) -> int:
        order = self._orders[source]
        self._orders[source] += 1
        return order

    def call(self, source: Source, detail: CallDetail) -> None:
        self._write(Call(self.scenario, source, self._order(source), detail))

    def answer(self, source: Source, detail: AnswerDetail) -> None:
        self._write(Answer(self.scenario, source, self._order(source), detail))

    def setting(self, source: Source, detail: SettingDetail) -> None:
        assert source in SETTING_SOURCES, source
        self._write(Setting(self.scenario, source, self._order(source), detail))

    def records(self, records: list[Record]) -> None:
        """Writes records that another reader made (the engine reads and the ledger), as they are."""
        for record in records:
            self._write(record)

    def close(self) -> None:
        self._file.close()
