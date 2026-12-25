"""A core client whose calls name their own `give_up_after` (`app.with_give_up_after`). It adds the bound to the metadata
of each app call; every other method is the client's. The connections are the client's: nothing new is opened."""
from __future__ import annotations

from collections.abc import Awaitable
from datetime import timedelta
from typing import Any, cast, final

from horsies import _core
from horsies._reasons import HorsiesDefect
from horsies.core.compile import give_up_after_problem, td_us


def give_up_micros(give_up_after: timedelta) -> int:
    """The bound in whole microseconds. A negative bound, or one above what the core stores, is a defect."""
    problem = give_up_after_problem(give_up_after)
    if problem is not None:
        raise HorsiesDefect('app.with_give_up_after', problem.detail)
    return td_us(give_up_after)


def _with_bound(meta: bytes, micros: int) -> bytes:
    """`meta`, the text of a JSON object with members, with the member `give_up_after` added. Pure."""
    return b'%s,"give_up_after":%d}' % (meta[:-1], micros)


@final
class _BoundedClient:
    __slots__ = ('_client', '_micros')

    def __init__(self, client: _core.CoreClient, micros: int) -> None:
        self._client = client
        self._micros = micros

    def run_wire_async(self, meta: bytes, values: bytes) -> Awaitable[tuple[bool, bytes, bytes]]:
        return self._client.run_wire_async(_with_bound(meta, self._micros), values)

    def run_wire_blocking(self, meta: bytes, values: bytes, host_loop_running: bool) -> tuple[bool, bytes, bytes]:
        return self._client.run_wire_blocking(_with_bound(meta, self._micros), values, host_loop_running)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


def bounded_client(client: _core.CoreClient, give_up_after: timedelta) -> _core.CoreClient:
    """`client` with `give_up_after` as the bound of its app calls. A bound of a bounded client replaces its bound."""
    micros = give_up_micros(give_up_after)
    inner = unbounded_client(client)
    # SAFETY: `_BoundedClient` has each method of `CoreClient`: the two wire calls here, the others by `__getattr__`.
    return cast('_core.CoreClient', _BoundedClient(inner, micros))


def unbounded_client(client: _core.CoreClient) -> _core.CoreClient:
    """The client of the core behind `client`, for code of the core that takes the client object itself (the web UI, the
    command line)."""
    return client._client if isinstance(client, _BoundedClient) else client
