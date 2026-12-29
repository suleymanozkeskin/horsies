"""What the tests of the caller transactions share: the state of a connection, and the unkeyed calls of both databases."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.rows import TupleRow

import perennial


@dataclass(frozen=True)
class ConnectionStillUsable:
    """The connection ran a statement: its transaction is not aborted."""


@dataclass(frozen=True)
class ConnectionCanOnlyRollBack:
    """The server refused a statement because the transaction on the connection is aborted."""

    server_message: str


type ConnectionState = ConnectionStillUsable | ConnectionCanOnlyRollBack


async def connection_state(connection: psycopg.AsyncConnection[TupleRow]) -> ConnectionState:
    """Runs `SELECT 1` on the connection. It does not commit or roll back."""
    try:
        await connection.execute('SELECT 1')
    except psycopg.errors.InFailedSqlTransaction as refused:
        return ConnectionCanOnlyRollBack(server_message=str(refused))
    return ConnectionStillUsable()


type AnyCallerTransaction = perennial.AsyncCallerTransaction[Any] | perennial.AsyncOutboxTransaction[Any]


def unkeyed_calls(tx: AnyCallerTransaction) -> perennial.AsyncCallsNow | perennial.AsyncOutboxCallsAfterCommit:
    """The object that has the unkeyed `send`, `start`, their batches and `rerun`: `tx.now` on the Perennial database, which
    writes them, and `tx.after_commit` on an app database, which holds them."""
    match tx:
        case perennial.AsyncCallerTransaction():
            return tx.now
        case perennial.AsyncOutboxTransaction():
            return tx.after_commit
