"""Times of the product that the harness reads from the sources of the core.

Each time stands once, as a named constant of the core. The harness does not copy it. A read needs the sources
below ``core/``: the checkout and the containers of the runner have them. A container with only a worker or a client
does not, so a time is read at its first use, not at the import.
"""

from __future__ import annotations

import re
from enum import Enum
from functools import cache
from pathlib import Path
from typing import Final

REPOSITORY_ROOT: Final = Path(__file__).resolve().parents[3]

# The two forms of a time in the core: `const NAME: Duration = Duration::from_secs(10);` (or `from_millis`), and
# `const NAME_MICROS: u64 = 5_000_000;`.
_DURATION_FORM: Final = r'\bconst {name}: Duration = Duration::from_(?P<unit>secs|millis)\((?P<value>[0-9_]+)\);'
_MICROS_FORM: Final = r'\bconst {name}: u64 = (?P<value>[0-9_]+);'


class CoreDuration(Enum):
    """A named time of the core: the name of its constant and the file that defines it."""

    CHILD_KILL_WAIT = ('CHILD_KILL_WAIT_MICROS', 'core/model/src/core/defaults.rs')
    SPAWNER_STOP = ('SPAWNER_STOP_BOUND', 'core/worker/src/worker/from_manifest/boot.rs')
    CLOSE_WRITE = ('CLOSE_WRITE_BOUND', 'core/store/src/broker/pools.rs')
    CLOSE_NOTICE_DRAIN = ('CLOSE_NOTICE_DRAIN_BOUND', 'core/store/src/broker/pools.rs')
    LIVENESS_WATCH_INTERVAL = ('DEFAULT_WATCH_INTERVAL', 'core/worker/src/worker/liveness.rs')

    @property
    def constant(self) -> str:
        return self.value[0]

    @property
    def source(self) -> str:
        return self.value[1]


class CoreDurationNotFound(ValueError):
    """The file of the core has no constant of that name in a form that the harness reads."""


def parse_core_duration_ms(text: str, duration: CoreDuration) -> int:
    """The time in ms of ``duration`` in ``text``, the content of its source file. Pure.

    Raises ``CoreDurationNotFound`` when the constant is not there, or is no whole number of ms.
    """
    constant = duration.constant
    micros = re.search(_MICROS_FORM.format(name=constant), text)
    if micros is not None:
        whole_ms, rest = divmod(int(micros['value'].replace('_', '')), 1_000)
        if rest != 0:
            raise CoreDurationNotFound(f'{constant} of {duration.source} is no whole number of ms')
        return whole_ms
    found = re.search(_DURATION_FORM.format(name=constant), text)
    if found is None:
        raise CoreDurationNotFound(f'{duration.source} has no constant {constant} with a literal time')
    value = int(found['value'].replace('_', ''))
    return value * 1_000 if found['unit'] == 'secs' else value


@cache
def core_duration_ms(duration: CoreDuration) -> int:
    """The time of ``duration`` in ms, read once from the sources of the core.

    Raises ``FileNotFoundError`` where the sources are not mounted, and ``CoreDurationNotFound`` as
    :func:`parse_core_duration_ms`.
    """
    return parse_core_duration_ms((REPOSITORY_ROOT / duration.source).read_text(encoding='utf-8'), duration)
