# The smallest declarations of psycopg 3 that acme-billing uses (third-party stand-in for the typing test).
# Real psycopg: `AsyncConnection[Row]` and `AsyncCursor[Row]` are generic in the row type (default: a tuple);
# `transaction()` is an `asynccontextmanager`, so its `__aexit__` gives `bool | None` (it swallows no exception).

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager

class AsyncCursor:
    @property
    def rowcount(self) -> int: ...

class AsyncTransaction: ...

class AsyncConnection:
    async def execute(
        self, query: str, params: Sequence[object] | Mapping[str, object] | None = None, *,
        prepare: bool | None = None, binary: bool = False,
    ) -> AsyncCursor: ...
    def transaction(
        self, savepoint_name: str | None = None, force_rollback: bool = False
    ) -> AbstractAsyncContextManager[AsyncTransaction]: ...
