"""The cases of how a body ends, from the list that the suites of the three clients share."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Final, assert_never

LIST_OF_CASES: Final[Path] = (
    Path(__file__).resolve().parents[4] / 'core' / 'tests' / 'fixtures' / 'body_ends' / 'cases.toml'
)
"""The head of this file says what each word of a case means."""

THIS_CLIENT: Final[str] = 'python'


class BodyKind(Enum):
    """What the body of a case is, and the seat that it runs on."""

    SHARED_ASYNC_TASK = 'SHARED_ASYNC_TASK'
    SHARED_THREAD_TASK = 'SHARED_THREAD_TASK'
    ISOLATED_TASK = 'ISOLATED_TASK'
    INLINE_STEP = 'INLINE_STEP'
    BLOCKING_INLINE_STEP = 'BLOCKING_INLINE_STEP'
    DATABASE_STEP = 'DATABASE_STEP'
    DURABLE_BODY = 'DURABLE_BODY'
    BLOCKING_DURABLE_BODY = 'BLOCKING_DURABLE_BODY'


class SeatKind(Enum):
    """The kinds of seats that a worker has."""

    ASYNC = 'async'
    THREAD = 'thread'
    ISOLATED = 'isolated'


def seat_of(body: BodyKind) -> SeatKind:
    """The seat that holds a body of this kind. A step that runs in a wake-up is on the seat of its durable function."""
    match body:
        case BodyKind.SHARED_ASYNC_TASK | BodyKind.INLINE_STEP | BodyKind.DATABASE_STEP | BodyKind.DURABLE_BODY:
            return SeatKind.ASYNC
        case BodyKind.SHARED_THREAD_TASK | BodyKind.BLOCKING_INLINE_STEP | BodyKind.BLOCKING_DURABLE_BODY:
            return SeatKind.THREAD
        case BodyKind.ISOLATED_TASK:
            return SeatKind.ISOLATED
        case _:
            assert_never(body)


class Stop(Enum):
    """What asks the first body of a case to stop, or the call at which a durable body leaves its wake-up."""

    NOTHING = 'NOTHING'
    TIMEOUT = 'TIMEOUT'
    OPERATOR_CANCEL = 'OPERATOR_CANCEL'
    WAKE_UP_TIME_LIMIT = 'WAKE_UP_TIME_LIMIT'
    WORKER_DRAIN = 'WORKER_DRAIN'
    SUSPEND = 'SUSPEND'
    WAIT_FOR_A_STEP = 'WAIT_FOR_A_STEP'
    NEW_SEGMENT = 'NEW_SEGMENT'


class Does(Enum):
    """What the first body of a case does."""

    RETURNS = 'RETURNS'
    RAISES = 'RAISES'
    ENDS_ITS_PROCESS = 'ENDS_ITS_PROCESS'
    STOPS_AT_THE_REQUEST = 'STOPS_AT_THE_REQUEST'
    ENDS_AT_THE_CANCEL = 'ENDS_AT_THE_CANCEL'
    GOES_ON_FOR_A_TIME = 'GOES_ON_FOR_A_TIME'
    NEVER_ENDS = 'NEVER_ENDS'
    BLOCKS_ITS_LOOP = 'BLOCKS_ITS_LOOP'
    LEAVES_WORK = 'LEAVES_WORK'
    LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL = 'LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL'
    LEAVES_WORK_THAT_NEVER_ENDS = 'LEAVES_WORK_THAT_NEVER_ENDS'


class Beside(Enum):
    """What else runs in the child of the first body."""

    NOTHING = 'NOTHING'
    A_RUN_WITH_TIME = 'A_RUN_WITH_TIME'


class Then(Enum):
    """What follows the first body."""

    NOTHING = 'NOTHING'
    RETRY = 'RETRY'
    NEXT_WAKE_UP = 'NEXT_WAKE_UP'
    NEXT_WAKE_UP_WITH_NO_BODY = 'NEXT_WAKE_UP_WITH_NO_BODY'
    SAME_WAKE_UP = 'SAME_WAKE_UP'


class ChildAfter(Enum):
    """What becomes of the child process that the first body ran in."""

    STAYS = 'STAYS'
    REPLACED = 'REPLACED'


@dataclass(frozen=True)
class Case:
    """One case of the list. `end` is the code of the first attempt or of the first wake-up; a wake-up that ends its run has
    the end of the run. `without` names the clients that do not have the case."""

    id: str
    body: BodyKind
    stop: Stop
    does: Does
    beside: Beside
    end: str
    then: Then
    child: ChildAfter
    without: frozenset[str]


# SAFETY: `entry` is one table of a TOML file; each member that a case needs is read by its name and checked by its enum.
def _case_of(entry: dict[str, Any]) -> Case:
    known = {'id', 'body', 'stop', 'does', 'beside', 'end', 'then', 'child', 'not_in'}
    assert entry.keys() <= known, f'{LIST_OF_CASES}: the case {entry.get("id")} has unknown members {sorted(entry.keys() - known)}'
    return Case(
        id=entry['id'],
        body=BodyKind(entry['body']),
        stop=Stop(entry['stop']),
        does=Does(entry['does']),
        beside=Beside(entry['beside']),
        end=entry['end'],
        then=Then(entry['then']),
        child=ChildAfter(entry['child']),
        without=frozenset(entry.get('not_in', {})),
    )


def cases_of_this_client() -> tuple[Case, ...]:
    """The cases of the list that this client has, in the order of the list. A word that no enum here knows fails the read."""
    listed = tomllib.loads(LIST_OF_CASES.read_text(encoding='utf-8'))['case']
    return tuple(case for case in map(_case_of, listed) if THIS_CLIENT not in case.without)
