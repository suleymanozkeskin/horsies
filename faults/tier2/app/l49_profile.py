"""Worker profile and task constants of Tier 2 fault row L49, shared by the worker app and the harness.

Pure: imports no ``perennial`` code beyond the pinned product mirrors of ``faults.tier1.app.config``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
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


_HELD_ENDS_MIB_RE: Final = re.compile(
    r'pub const HELD_ENDS_BYTE_BOUND:\s*ByteSize\s*=\s*ByteSize::from_mebibytes\((\d+)\);',
)
_STORED_VALUE_MAX_RE: Final = re.compile(
    r'pub const STORED_VALUE_MAXIMUM:\s*usize\s*=\s*([0-9_]+);',
)
_STORED_VALUE_WRAPPER_RE: Final = re.compile(
    r'pub const STORED_VALUE_WRAPPER_MARGIN:\s*u64\s*=\s*([0-9_]+);',
)


@dataclass(frozen=True, slots=True)
class CoreHeldEndByteBounds:
    """Real 0.9.0 held-end and stored-value byte bounds read directly from ``core/src``.

    No literal sizes are duplicated here: ``ends_to_exceed`` and ``per_end_payload_bytes`` are
    derived so that ``(ends_to_exceed - 1) * per_end_payload_bytes < held_ends_byte_bound`` while
    ``ends_to_exceed * per_end_payload_bytes > held_ends_byte_bound``, and every single end stays
    strictly below ``stored_value_maximum - stored_value_wrapper_margin``.
    """

    held_ends_byte_bound: int
    stored_value_maximum: int
    stored_value_wrapper_margin: int
    ends_to_exceed: int
    per_end_payload_bytes: int


def _parse_rust_int(pattern: re.Pattern[str], text: str, *, label: str, path: Path) -> int:
    match = pattern.search(text)
    if match is None:
        raise ValueError(f'{label} not found in {path}')
    return int(match.group(1).replace('_', ''))


def read_core_held_end_byte_bounds(repo_root: Path | None = None) -> CoreHeldEndByteBounds:
    """Parse ``HELD_ENDS_BYTE_BOUND``, ``STORED_VALUE_MAXIMUM``, and ``STORED_VALUE_WRAPPER_MARGIN`` from ``core/src``."""
    root = repo_root if repo_root is not None else Path(__file__).resolve().parents[3]
    held_ends_rs = root / 'core' / 'src' / 'worker' / 'held_ends.rs'
    defaults_rs = root / 'core' / 'src' / 'core' / 'defaults.rs'

    held_mib = _parse_rust_int(
        _HELD_ENDS_MIB_RE,
        held_ends_rs.read_text(encoding='utf-8'),
        label='HELD_ENDS_BYTE_BOUND',
        path=held_ends_rs,
    )
    held_ends_byte_bound = held_mib * 1024 * 1024
    defaults_text = defaults_rs.read_text(encoding='utf-8')
    stored_value_maximum = _parse_rust_int(
        _STORED_VALUE_MAX_RE,
        defaults_text,
        label='STORED_VALUE_MAXIMUM',
        path=defaults_rs,
    )
    stored_value_wrapper_margin = _parse_rust_int(
        _STORED_VALUE_WRAPPER_RE,
        defaults_text,
        label='STORED_VALUE_WRAPPER_MARGIN',
        path=defaults_rs,
    )

    ends_to_exceed = (held_ends_byte_bound // stored_value_maximum) + 1
    floor_per_end = (held_ends_byte_bound // ends_to_exceed) + 1
    ceil_per_end = stored_value_maximum - stored_value_wrapper_margin
    if ends_to_exceed < 2 or floor_per_end > ceil_per_end:
        raise ValueError(
            f'cannot derive per-end payload from HELD_ENDS_BYTE_BOUND={held_ends_byte_bound}, '
            f'STORED_VALUE_MAXIMUM={stored_value_maximum}, margin={stored_value_wrapper_margin}',
        )
    per_end_payload_bytes = (floor_per_end + ceil_per_end) // 2
    if (
        (ends_to_exceed - 1) * per_end_payload_bytes >= held_ends_byte_bound
        or ends_to_exceed * per_end_payload_bytes <= held_ends_byte_bound
        or per_end_payload_bytes >= stored_value_maximum - stored_value_wrapper_margin + 1
    ):
        raise ValueError(
            f'derived per_end_payload_bytes={per_end_payload_bytes} (ends={ends_to_exceed}) '
            f'violates held bound {held_ends_byte_bound} or stored max {stored_value_maximum}',
        )
    return CoreHeldEndByteBounds(
        held_ends_byte_bound=held_ends_byte_bound,
        stored_value_maximum=stored_value_maximum,
        stored_value_wrapper_margin=stored_value_wrapper_margin,
        ends_to_exceed=ends_to_exceed,
        per_end_payload_bytes=per_end_payload_bytes,
    )
