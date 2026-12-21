"""What a test reads from a caller connection after a call failed on it."""

from __future__ import annotations

from dataclasses import dataclass

import psycopg
from psycopg.rows import TupleRow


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
