"""Worker profile and task constants of Tier 2 fault row L49, shared by the worker app and the harness.

Pure: imports no ``horsies`` code beyond the pinned product mirrors of ``faults.tier1.app.config``.
"""

from __future__ import annotations

from typing import Final

from faults.tier1.app.config import (
    RUNNER_HEARTBEAT_POOL_CONNECTIONS,
    finalize_flusher_bound,
    shared_async_pool_connections,
)

L49_WORKER_COUNT: Final = 4
L49_SEATS_PER_WORKER: Final = 16
L49_PARENT_POOL_CONNECTIONS: Final = 8
L49_CHILD_POOL_CONNECTIONS: Final = shared_async_pool_connections(L49_SEATS_PER_WORKER)
L49_FLUSHER_BOUND: Final = finalize_flusher_bound(L49_PARENT_POOL_CONNECTIONS)
# Client connections one worker opens on its main URL, through the wire tap to PgBouncer: its parent
# pool, its runner heartbeat pool, and the pool of its one shared async child. The session pool,
# the liveness lock and the listener use the session URL, which goes to the database directly.
L49_PGBOUNCER_CLIENTS_PER_WORKER: Final = (
    L49_PARENT_POOL_CONNECTIONS + RUNNER_HEARTBEAT_POOL_CONNECTIONS + L49_CHILD_POOL_CONNECTIONS
)
L49_PGBOUNCER_MAX_CLIENTS: Final = L49_WORKER_COUNT * L49_PGBOUNCER_CLIENTS_PER_WORKER

L49_PAYLOAD_TASK_TIMEOUT_MS: Final = 600_000
L49_ECHO_TASK_TIMEOUT_MS: Final = 60_000
L49_DEFAULT_HOLD_TIMEOUT_S: Final = 300.0
