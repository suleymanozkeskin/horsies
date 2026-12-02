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
L49_SHARED_CHILDREN_PER_WORKER: Final = 1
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
# Mirrors of faults/tier2/pgbouncer/pgbouncer-l49.ini: a server login waits at most
# server_connect_timeout, and after a failed one PgBouncer refuses client logins for
# server_login_retry.
L49_PGBOUNCER_SERVER_CONNECT_TIMEOUT_S: Final = 3
L49_PGBOUNCER_SERVER_LOGIN_RETRY_S: Final = 1

# The parent memory log (faults.tier2.app.l49_parent_memory): the worker app starts the sampler when
# this variable is "1" (only the L49 worker services of faults/tier2/compose.yaml set it), in the
# worker parent only. The log of one worker container is <events dir>/<prefix><hostname>.jsonl.
L49_PARENT_MEMORY_SAMPLER_ENV: Final = 'FAULT_L49_PARENT_MEMORY_SAMPLER'
L49_PARENT_MEMORY_LOG_PREFIX: Final = 'l49_parent_memory_'
L49_PARENT_MEMORY_SAMPLE_INTERVAL_S: Final = 0.1
# One hour of samples at the interval; one sub-case ends within minutes.
L49_PARENT_MEMORY_SAMPLE_LIMIT: Final = 36_000

L49_PAYLOAD_TASK_TIMEOUT_MS: Final = 600_000
L49_ECHO_TASK_TIMEOUT_MS: Final = 60_000
L49_DEFAULT_HOLD_TIMEOUT_S: Final = 300.0


def l49_parent_memory_log_name(hostname: str) -> str:
    """The file name of the parent memory log of the worker container ``hostname``. Pure."""
    return f'{L49_PARENT_MEMORY_LOG_PREFIX}{hostname}.jsonl'
