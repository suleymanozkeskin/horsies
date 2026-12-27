#!/usr/bin/env python3
"""The driver of the end-path lab bench. Stdlib only; it runs on the lab host.

It runs each cell of the matrix in a fresh worker container, then reads what
the cell recorded and writes one table per pass-rule line.

- ``bench.py run --out DIR [--only REGEX]``: run the cells (one directory per
  cell under ``DIR``), then write the tables.
- ``bench.py tables --out DIR``: write the tables of the cells in ``DIR``.

- ``bench.py run --matrix sweep ...``: the size sweep of the result-size
  study: one large text result of 64 to 512 MiB (``sNNN``), two or four large
  results at once (``c2s128``, ``c4s64``), one large task input (``inNNN``)
  and the result columns at ``SET STORAGE EXTERNAL`` (``extNNN``), with the
  memory of each container polled every ``MEMORY_POLL_S`` seconds.
- ``bench.py sweep-tables --out DIR``: the memory multiples of the sweep.
- ``bench.py bisect --out DIR --client C --size-mib N --side worker|postgres``:
  the lowest cap of one container, in steps of ``--step-mib``, with no
  ``oom_kill`` and the result stored.

The sweep is an out-of-memory probe: it runs only on the Linux lab host,
inside containers with ``--memory`` equal to ``--memory-swap``. The driver
refuses to start elsewhere, and stops the run when ``/proc/vmstat`` records
an ``oom_kill`` outside the containers' own cgroup caps.

Environment: ``BENCH_WORKER_MEMORY`` and ``BENCH_PG_MEMORY`` set the memory
caps (default 4 GiB and 2,816 MiB: their sum stays below the 7.5 GiB of the
lab host). ``BENCH_KEEP_VALUES=1`` makes the Python child keep each value
after its last task, so the end path never drops the last reference.

A cell is one client (``py``, ``rs``, ``ts``), one execution class
(``async``, ``thread``, ``isolated``), one load and one scenario. The worker
has one child (16 seats in a shared class). The big tasks of the scenario
return values that the child start hook built, at a set time. In a shared
class, short tasks with a 1,000 ms timeout run on the other seats during the
ends. The images ``end-path-bench-py``, ``end-path-bench-rs`` and
``end-path-bench-ts`` must exist (``lab.sh`` builds them).
"""

import argparse
import base64
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from collections.abc import Callable, Sequence
from typing import Any, Final, cast

MIB: Final = 1 << 20
KIB: Final = 1 << 10
BOUND_TEXT_BYTES: Final = (1 << 30) - KIB
SEATS: Final = 16
NETWORK: Final = 'end-path-bench-net'
PG: Final = 'end-path-bench-pg'
BURN: Final = 'end-path-bench-burn'
SENDER: Final = 'end-path-bench-sender'
WORKER: Final = 'end-path-bench-worker'
PG_IMAGE: Final = 'docker.io/library/postgres:18'
PG_MEMORY: Final = os.environ.get('BENCH_PG_MEMORY', '2816m')
WORKER_MEMORY: Final = os.environ.get('BENCH_WORKER_MEMORY', '4g')
BURN_MEMORY: Final = '64m'
SENDER_MEMORY: Final = os.environ.get('BENCH_SENDER_MEMORY', '3g')
SENDER_BOUND_S: Final = 300.0
MEMORY_POLL_S: Final = 0.05
SWEEP_SIZES_MIB: Final = (64, 128, 256, 512)
TS_THREAD_EXTRA_SIZES_MIB: Final = (192,)
WIDE_SIZES_MIB: Final = (64, 128)
INCOMP_SIZE_MIB: Final = 128
CGROUP_CONTROLLERS: Final = Path('/sys/fs/cgroup/cgroup.controllers')
VMSTAT_PATH: Final = Path('/proc/vmstat')
# With the worker, 2 runnable processes per vCPU on the 2-vCPU lab host:
# 3 busy loops plus the worker process.
BURNERS_WITH_WORKER_AT_TWO_PER_VCPU: Final = 3
NODE_HEAP_MB: Final = 3584
TS_PRELOAD: Final = '/workspace/tools/end-path-bench/typescript/dev_addon_preload.ts'
# The clients with a bench app, and the image of each.
IMAGES: Final = {
    'py': 'end-path-bench-py:bench',
    'rs': 'end-path-bench-rs:bench',
    'ts': 'end-path-bench-ts:bench',
}
CELL_DB: Final = 'bench_cell'
LEAD_S: Final = 4.0
RETURN_AFTER_SEND_S: Final = 6.0
SHORT_TIMEOUT_S: Final = 1.0
ASYNC_SHORT_FIRST_S: Final = -0.95
ASYNC_SHORT_LAST_S: Final = 5.0
ASYNC_SHORT_EVERY_S: Final = 0.2
THREAD_SHORT_BURST: Final = 8
OBSERVE_MIN_S: Final = 6.0
READY_BOUND_S: Final = 120.0
END_BOUND_S: Final = 300.0
KEEPER_BOUND_S: Final = 60.0
POLL_S: Final = 0.5
LATE_MS: Final = 50.0
CAP_STALL_S: Final = 60.0
RSS_ALLOWANCE_MIB: Final = 64.0
IDLE_SLICE_BOUND_MS: Final = 20.0
EXPECTED_REPLACE: Final = {'ATDEADLINE', 'TASKCOUNT'}
RUST_READ_BACK: Final = {'rows', 'rows_at', 'wrapper', 'tagged', 'page'}
ROWS: Final = 1_000_000
INTS: Final = 10_000_000
RECEPTION_ROWS: Final = 200_000
KILL_MESSAGE: Final = re.compile(r'killing|its child is killed')
DEADLINE_MESSAGE: Final = 'a task reached its timeout_micros'


@dataclass(frozen=True)
class Caps:
    """The memory caps of the worker and Postgres containers (docker syntax: ``4g``, ``2816m``)."""
    worker: str
    postgres: str


DEFAULT_CAPS: Final = Caps(worker=WORKER_MEMORY, postgres=PG_MEMORY)


@dataclass(frozen=True)
class Big:
    kind: str
    size: int
    offset_s: float


@dataclass(frozen=True)
class Cell:
    client: str
    mode: str
    load: str
    scenario: str
    bigs: tuple[Big, ...]
    shorts: bool
    inputs: bool = False
    storage: str = 'default'

    @property
    def name(self) -> str:
        return f'{self.client}-{self.mode}-{self.load}-{self.scenario}'


def one(kind: str, size: int) -> tuple[Big, ...]:
    return (Big(kind, size, 0.0),)


def shared_scenarios(client: str, load: str) -> list[tuple[str, tuple[Big, ...], bool]]:
    """The scenarios of a shared class: (name, bigs, short tasks)."""
    waves = tuple(Big('str', 32 * MIB, 0.25 * (index // 2)) for index in range(8))
    scenarios: list[tuple[str, tuple[Big, ...], bool]] = [
        ('base1', one('str', KIB), True),
        ('base2', one('str', KIB), True),
        ('waves', waves, True),
        ('s900', one('str', 900 * MIB), True),
        ('rows', one('rows', ROWS), True),
        ('rows_at', one('rows_at', ROWS), True),
        ('wrapper', one('wrapper', ROWS), True),
        ('tagged', one('tagged', ROWS), True),
        ('ints', one('ints', INTS), True),
    ]
    match client:
        case 'py':
            scenarios.append(('dict', one('dict', ROWS), True))
        case 'rs':
            scenarios.append(('page', one('page', ROWS), True))
        case 'ts':
            scenarios.append(('record', one('record', ROWS), True))
        case _:
            raise ValueError(f'unknown client {client!r}')
    reception16 = (Big('str', 900 * MIB, 0.0),) + tuple(Big('rows_at', RECEPTION_ROWS, 0.0) for _ in range(15))
    scenarios.append(('recep16', reception16, False))
    if load == 'idle':
        scenarios.append(('bound', one('str', BOUND_TEXT_BYTES), True))
        reception2 = (Big('str', 900 * MIB, 0.0), Big('str', 900 * MIB, 0.0), Big('rows_at', ROWS, 0.0))
        scenarios.append(('recep2', reception2, True))
    return scenarios


def isolated_scenarios(client: str, load: str) -> list[tuple[str, tuple[Big, ...], bool]]:
    scenarios = [('s900', one('str', 900 * MIB), False), ('rows', one('rows', ROWS), False)]
    match client:
        case 'rs':
            scenarios.append(('page', one('page', ROWS), False))
        case 'py' | 'ts':
            pass
        case _:
            raise ValueError(f'unknown client {client!r}')
    if load == 'idle':
        scenarios.append(('bound', one('str', BOUND_TEXT_BYTES), False))
    return scenarios


def matrix() -> list[Cell]:
    cells: list[Cell] = []
    for client in IMAGES:
        for load in ('idle', 'busy'):
            for mode in ('async', 'thread'):
                for scenario, bigs, shorts in shared_scenarios(client, load):
                    cells.append(Cell(client, mode, load, scenario, bigs, shorts))
            for scenario, bigs, shorts in isolated_scenarios(client, load):
                cells.append(Cell(client, 'isolated', load, scenario, bigs, shorts))
    return cells


def value_specs(cell: Cell) -> list[dict[str, Any]]:
    if cell.inputs:
        return []
    counts: dict[tuple[str, int], int] = {}
    for big in cell.bigs:
        counts[(big.kind, big.size)] = counts.get((big.kind, big.size), 0) + 1
    return [{'kind': kind, 'size': size, 'count': count} for (kind, size), count in counts.items()]


def send_plan(cell: Cell, now: float) -> list[dict[str, Any]]:
    """The tasks to send, each at its time (epoch seconds)."""
    if cell.inputs:
        return [
            {'at': now, 'task': f'in_str_{cell.mode}', 'role': 'big', 'args': {'size': big.size}}
            for big in cell.bigs
        ]
    start = now + LEAD_S
    return_at = start + RETURN_AFTER_SEND_S
    plan: list[dict[str, Any]] = []
    slots: dict[str, int] = {}
    for big in cell.bigs:
        slot = slots.get(big.kind, 0)
        slots[big.kind] = slot + 1
        plan.append({
            'at': start, 'task': f'big_{big.kind}_{cell.mode}', 'role': 'big',
            'args': {'return_at': return_at + big.offset_s, 'slot': slot},
        })
    if not cell.shorts:
        return plan
    match cell.mode:
        case 'async':
            count = int(round((ASYNC_SHORT_LAST_S - ASYNC_SHORT_FIRST_S) / ASYNC_SHORT_EVERY_S)) + 1
            for seq in range(count):
                at = return_at + ASYNC_SHORT_FIRST_S + seq * ASYNC_SHORT_EVERY_S
                plan.append({'at': at, 'task': 'short_async', 'role': 'short', 'args': {'seq': seq}})
        case 'thread':
            plan.append({'at': start, 'task': 'keeper_thread', 'role': 'keeper', 'args': {'seq': 0}})
            burst = min(THREAD_SHORT_BURST, SEATS - len(cell.bigs) - 1)
            for seq in range(burst):
                plan.append({
                    'at': return_at + ASYNC_SHORT_FIRST_S, 'task': 'short_thread', 'role': 'short',
                    'args': {'seq': seq},
                })
        case _:
            raise ValueError(f'no short tasks in mode {cell.mode!r}')
    return sorted(plan, key=lambda item: item['at'])


# ---------------------------------------------------------------- docker


def sh(args: list[str], check: bool = True, timeout: float = 600.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, check=check, timeout=timeout)


def psql(sql: str, database: str = 'postgres') -> str:
    done = sh(['docker', 'exec', PG, 'psql', '-U', 'postgres', '-d', database, '-At', '-F', '\t', '-c', sql])
    return done.stdout


def running(name: str) -> bool:
    done = sh(['docker', 'inspect', '-f', '{{.State.Running}}', name], check=False)
    return done.stdout.strip() == 'true'


def cgroup_dir(name: str) -> Path:
    container_id = sh(['docker', 'inspect', '-f', '{{.Id}}', name]).stdout.strip()
    return Path(f'/sys/fs/cgroup/system.slice/docker-{container_id}.scope')


def cgroup_file(name: str, file_name: str) -> Path:
    return cgroup_dir(name) / file_name


def oom_kills(name: str) -> int:
    """The ``oom_kill`` count of the cgroup of container ``name``; 0 once the
    container ended (its cgroup is gone: ``State.OOMKilled`` tells then)."""
    events = cgroup_file(name, 'memory.events')
    if not events.exists():
        return 0
    for line in events.read_text().splitlines():
        key, value = line.split()
        if key == 'oom_kill':
            return int(value)
    raise RuntimeError(f'no oom_kill line in {events}')


def memory_peak_mib(name: str) -> float | None:
    """The peak memory of the cgroup of container ``name`` since it started;
    None once the container ended."""
    peak = cgroup_file(name, 'memory.peak')
    return int(peak.read_text()) / MIB if peak.exists() else None


def database_url(database: str) -> str:
    return f'postgresql://postgres@{PG}:5432/{database}'


def wait_postgres() -> None:
    for _ in range(120):
        if sh(['docker', 'exec', PG, 'pg_isready', '-U', 'postgres'], check=False).returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError('postgres did not start')


def restart_postgres(caps: Caps) -> None:
    """A fresh Postgres process per cell: its memory peak counts that cell only."""
    if not running(PG):
        start_postgres(caps)
    sh(['docker', 'update', '--memory', caps.postgres, '--memory-swap', caps.postgres, PG])
    sh(['docker', 'restart', '-t', '10', PG])
    wait_postgres()
    time.sleep(1.0)
    wait_postgres()


def start_postgres(caps: Caps) -> None:
    if running(PG):
        return
    sh(['docker', 'rm', '-f', '-v', PG], check=False)
    sh(['docker', 'network', 'create', NETWORK], check=False)
    sh([
        'docker', 'run', '-d', '--name', PG, '--network', NETWORK, '--memory', caps.postgres,
        '--memory-swap', caps.postgres, '-e', 'POSTGRES_HOST_AUTH_METHOD=trust', '--shm-size', '256m',
        PG_IMAGE, '-c', 'max_connections=200',
    ])
    wait_postgres()
    time.sleep(2.0)
    wait_postgres()
    for client in IMAGES:
        install_template(client)


def install_template(client: str) -> None:
    template = f'tpl_{client}'
    psql(f'DROP DATABASE IF EXISTS {template}')
    psql(f'CREATE DATABASE {template}')
    command = {
        'py': ['python', '/app/bench_app.py', 'install'],
        'rs': ['end-path-bench', 'install'],
        'ts': ['node', 'bench.ts', 'install'],
    }[client]
    done = sh([
        'docker', 'run', '--rm', '--network', NETWORK, '--memory', '1g',
        '-e', f'BENCH_DB_URL={database_url(template)}', IMAGES[client], *command,
    ], check=False)
    if done.returncode != 0:
        raise RuntimeError(f'schema install of {client} failed: {done.stderr[-2000:]}')


def set_load(load: str) -> None:
    sh(['docker', 'rm', '-f', '-v', BURN], check=False)
    match load:
        case 'idle':
            return
        case 'busy':
            loops = ' '.join(['(while :; do :; done) &'] * BURNERS_WITH_WORKER_AT_TWO_PER_VCPU)
            sh([
                'docker', 'run', '-d', '--name', BURN, '--memory', BURN_MEMORY, '--entrypoint', 'sh',
                PG_IMAGE, '-c', f'{loops} wait',
            ])
        case _:
            raise ValueError(f'unknown load {load!r}')


def worker_command(cell: Cell) -> list[str]:
    match cell.client:
        case 'py':
            return ['python', '/app/bench_app.py', 'worker', '--profile', cell.mode]
        case 'rs':
            return ['end-path-bench', 'worker', '--profile', cell.mode]
        case 'ts':
            return ['node', 'bench.ts', 'worker', '--profile', cell.mode]
        case _:
            raise ValueError(f'unknown client {cell.client!r}')


def sender_command(cell: Cell) -> list[str]:
    match cell.client:
        case 'py':
            return ['python', '/app/bench_app.py', 'send', '/out/plan.json']
        case 'rs':
            return ['end-path-bench', 'send', '/out/plan.json']
        case 'ts':
            return ['node', 'bench.ts', 'send', '/out/plan.json']
        case _:
            raise ValueError(f'unknown client {cell.client!r}')


# ---------------------------------------------------------------- one cell


def ready_lines(cell_dir: Path) -> list[dict[str, Any]]:
    lines: list[dict[str, Any]] = []
    for path in cell_dir.glob('child-*.jsonl'):
        for line in read_jsonl(path):
            if line.get('ev') == 'ready':
                lines.append(line)
    return lines


TEXT_FORM_VERSION: Final = 1
TEXT_FORM_KIND_TASK_RUN: Final = 1
TEXT_FORM_CHECKSUM_DOMAIN: Final = b'perennial.text_form.v1\0'


def _b64url_nopad_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode('ascii').rstrip('=')


def _b64url_nopad_decode(text: str) -> bytes:
    padding = '=' * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + padding)


def task_run_text(uuid_text: str) -> str:
    """The opaque text form `tr_...` of the task run with the UUID `uuid_text`."""
    parsed = uuid.UUID(uuid_text)
    body = bytes([TEXT_FORM_VERSION, TEXT_FORM_KIND_TASK_RUN]) + parsed.bytes
    checksum = hashlib.sha256(TEXT_FORM_CHECKSUM_DOMAIN + body).digest()[:4]
    return 'tr_' + _b64url_nopad_encode(body + checksum)


def task_run_uuid(task_id: str) -> str:
    """The canonical UUID text of a task id: a `tr_...` text form or a UUID text."""
    if task_id.startswith('tr_'):
        try:
            raw = _b64url_nopad_decode(task_id[3:])
        except ValueError as error:
            raise ValueError(f'malformed task run id text form: {task_id!r}') from error
        if (_b64url_nopad_encode(raw) != task_id[3:] or len(raw) != 22
                or raw[0] != TEXT_FORM_VERSION or raw[1] != TEXT_FORM_KIND_TASK_RUN):
            raise ValueError(f'malformed task run id text form: {task_id!r}')
        body, checksum = raw[:18], raw[18:]
        expected = hashlib.sha256(TEXT_FORM_CHECKSUM_DOMAIN + body).digest()[:4]
        if checksum != expected:
            raise ValueError(f'task run id text form checksum mismatch: {task_id!r}')
        return str(uuid.UUID(bytes=body[2:]))
    return str(uuid.UUID(task_id))


def terminal_rows(task_ids: list[str]) -> dict[str, dict[str, Any]]:
    if not task_ids:
        return {}
    uuid_by_task_id = {task_id: task_run_uuid(task_id) for task_id in task_ids}
    quoted = ','.join(f"'{task_uuid}'" for task_uuid in dict.fromkeys(uuid_by_task_id.values()))
    try:
        text = psql(
            "SELECT e.task_run_id::text, CASE e.outcome WHEN 1 THEN 'COMPLETED' WHEN 2 THEN 'FAILED' "
            "WHEN 3 THEN 'CANCELLED' WHEN 4 THEN 'DEADLINE_PASSED' END, coalesce(c.code, ''), "
            'coalesce(octet_length(e.result), -1), extract(epoch from e.ended_at) '
            'FROM perennial.perennial_task_runs r '
            'JOIN perennial.perennial_task_run_ends e '
            'ON e.task_run_id = r.id AND e.retention_class_id = r.retention_class_id '
            'LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id '
            f'WHERE r.id IN ({quoted})',
            CELL_DB,
        )
    except subprocess.CalledProcessError:
        # Postgres restarts after an out-of-memory kill of a backend; the next poll reads again.
        return {}
    by_uuid: dict[str, dict[str, Any]] = {}
    for line in text.splitlines():
        task_uuid, status, error_code, payload_bytes, terminal_at = line.split('\t')
        by_uuid[task_uuid] = {
            'status': status, 'error_code': error_code, 'payload_bytes': int(payload_bytes),
            'terminal_at': float(terminal_at),
        }
    return {
        task_id: by_uuid[task_uuid]
        for task_id, task_uuid in uuid_by_task_id.items()
        if task_uuid in by_uuid
    }


def wait_for(task_ids: list[str], bound_s: float, cap_hit: Callable[[], bool]) -> dict[str, dict[str, Any]]:
    """The terminal rows of ``task_ids``, read until each has one, until
    ``bound_s`` passed, or until ``CAP_STALL_S`` passed with no new row after
    a cap hit (a task whose end write was lost waits for stale recovery)."""
    deadline = time.time() + bound_s
    rows = terminal_rows(task_ids)
    progress_at = time.time()
    while len(rows) < len(task_ids) and time.time() < deadline and running(WORKER):
        time.sleep(POLL_S)
        new_rows = terminal_rows([task_id for task_id in task_ids if task_id not in rows])
        if new_rows:
            rows.update(new_rows)
            progress_at = time.time()
        elif time.time() - progress_at > CAP_STALL_S and cap_hit():
            break
    return rows


class HostOutOfMemory(RuntimeError):
    """The host kernel killed a process by a global out-of-memory kill: a
    process outside every container cap. The sweep stops."""


def require_capped_linux_host() -> None:
    """The sweep is an out-of-memory probe: refuse to run without the cgroup v2
    hierarchy of a Linux host (the lab host), so it never runs as a bare
    process on another machine."""
    if sys.platform != 'linux' or not CGROUP_CONTROLLERS.exists():
        raise SystemExit('bench.py: the sweep runs only on the Linux lab host (cgroup v2 not found)')


def vmstat_oom_kills(path: Path = VMSTAT_PATH) -> int:
    """The host-wide ``oom_kill`` counter from ``/proc/vmstat``."""
    for line in path.read_text().splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == 'oom_kill':
            return int(parts[1])
    raise RuntimeError(f'no oom_kill line in {path}')


def outside_cap_oom_kills(host_delta: int, container_deltas: Sequence[int]) -> int:
    """Host-wide ``oom_kill`` delta less the containers' own cgroup ``oom_kill`` counts."""
    return max(0, host_delta - sum(container_deltas))


def read_memory_stat(cgroup: Path) -> dict[str, int] | None:
    """``memory.current`` (as ``current``), ``anon``, ``file``, ``shmem`` from
    ``memory.stat``, and ``oom_kill`` from ``memory.events`` of ``cgroup`` in
    bytes/counts; None once the cgroup is gone."""
    try:
        stat_text = (cgroup / 'memory.stat').read_text()
        current_text = (cgroup / 'memory.current').read_text()
        events_text = (cgroup / 'memory.events').read_text()
    except FileNotFoundError:
        return None
    wanted = {'anon', 'file', 'shmem'}
    values = {key: int(value) for key, value in (line.split() for line in stat_text.splitlines()) if key in wanted}
    oom_kill = 0
    for line in events_text.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == 'oom_kill':
            oom_kill = int(parts[1])
            break
    return {**values, 'current': int(current_text), 'oom_kill': oom_kill}


@dataclass
class ContainerMemory:
    """The polled maxima of one container, in bytes."""
    path_name: str
    cgroup: Path
    samples: int = 0
    current_max: int = 0
    anon_max: int = 0
    file_max: int = 0
    shmem_max: int = 0
    anon_plus_shmem_max: int = 0
    anon_plus_file_max: int = 0
    oom_kill_max: int = 0
    last_at: float = 0.0
    max_gap_s: float = 0.0
    last: dict[str, int] = field(default_factory=dict[str, int])
    idle: dict[str, int] | None = None


class MemorySampler:
    """Polls ``memory.stat`` of the watched containers every
    ``MEMORY_POLL_S`` seconds in a thread, and keeps the maxima. cgroup v2
    has no peak of ``anon``: the true peak can exceed the polled maximum by
    what the container allocates in one poll gap (``max_gap_s`` is the
    longest gap that was seen)."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.containers: dict[str, ContainerMemory] = {}
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.loop, name='memory-sampler', daemon=True)

    def watch(self, label: str, container: str) -> None:
        cgroup = cgroup_dir(container)
        with self.lock:
            self.containers[container] = ContainerMemory(path_name=label, cgroup=cgroup)

    def start(self) -> None:
        self.thread.start()

    def finish(self) -> None:
        self.stop.set()
        self.thread.join(timeout=10.0)

    def mark_idle(self) -> None:
        """Keep the last sample of each container as its idle level."""
        with self.lock:
            for memory in self.containers.values():
                memory.idle = dict(memory.last) or None

    def loop(self) -> None:
        while not self.stop.is_set():
            with self.lock:
                names = list(self.containers)
            for name in names:
                sample = read_memory_stat(self.containers[name].cgroup)
                now = time.time()
                if sample is None:
                    continue
                with self.lock:
                    memory = self.containers[name]
                    if memory.last_at:
                        memory.max_gap_s = max(memory.max_gap_s, now - memory.last_at)
                    memory.last_at = now
                    memory.samples += 1
                    memory.last = sample
                    memory.current_max = max(memory.current_max, sample['current'])
                    memory.anon_max = max(memory.anon_max, sample.get('anon', 0))
                    memory.file_max = max(memory.file_max, sample.get('file', 0))
                    memory.shmem_max = max(memory.shmem_max, sample.get('shmem', 0))
                    memory.anon_plus_shmem_max = max(
                        memory.anon_plus_shmem_max, sample.get('anon', 0) + sample.get('shmem', 0))
                    memory.anon_plus_file_max = max(
                        memory.anon_plus_file_max, sample.get('anon', 0) + sample.get('file', 0))
                    memory.oom_kill_max = max(memory.oom_kill_max, sample.get('oom_kill', 0))
            self.stop.wait(MEMORY_POLL_S)

    def oom_kill_max(self, container: str) -> int:
        with self.lock:
            memory = self.containers.get(container)
            return memory.oom_kill_max if memory is not None else 0

    def report(self) -> dict[str, Any]:
        """Per container label: the maxima and the idle level, in MiB."""
        out: dict[str, Any] = {'poll_s': MEMORY_POLL_S}
        with self.lock:
            for memory in self.containers.values():
                idle = memory.idle or {}
                out[memory.path_name] = {
                    'samples': memory.samples, 'max_gap_s': memory.max_gap_s,
                    'current_max_mib': memory.current_max / MIB, 'anon_max_mib': memory.anon_max / MIB,
                    'file_max_mib': memory.file_max / MIB, 'shmem_max_mib': memory.shmem_max / MIB,
                    'anon_plus_shmem_max_mib': memory.anon_plus_shmem_max / MIB,
                    'anon_plus_file_max_mib': memory.anon_plus_file_max / MIB,
                    'idle_anon_mib': idle.get('anon', 0) / MIB, 'idle_shmem_mib': idle.get('shmem', 0) / MIB,
                    'idle_file_mib': idle.get('file', 0) / MIB,
                }
        return out


EXTERNAL_STORAGE_SQL: Final = """
DO $$
DECLARE target record;
BEGIN
    FOR target IN
        SELECT c.oid::regclass AS relation, a.attname AS column_name
        FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('public', 'perennial') AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
          AND a.attname IN ('result', 'result_payload')
    LOOP
        EXECUTE format('ALTER TABLE %s ALTER COLUMN %I SET STORAGE EXTERNAL', target.relation, target.column_name);
    END LOOP;
END $$;
"""

STORAGE_CHECK_SQL: Final = """
SELECT c.oid::regclass::text, a.attname, a.attstorage
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname IN ('public', 'perennial') AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
  AND a.attname IN ('result', 'result_payload') ORDER BY 1, 2
"""


def storage_columns() -> list[list[str]]:
    """The (table, column, ``attstorage``) rows of the result columns of the cell database."""
    return [line.split('\t') for line in psql(STORAGE_CHECK_SQL, CELL_DB).splitlines()]


def client_environment(client: str) -> list[str]:
    match client:
        case 'py':
            return ['-e', f"BENCH_KEEP_VALUES={os.environ.get('BENCH_KEEP_VALUES', '0')}"]
        case 'ts':
            return ['-e', f'NODE_OPTIONS=--max-old-space-size={NODE_HEAP_MB} --import={TS_PRELOAD}']
        case 'rs':
            return []
        case _:
            raise ValueError(f'unknown client {client!r}')


def start_worker(cell: Cell, cell_dir: Path, caps: Caps) -> None:
    environment = [
        '-e', f'BENCH_MODE={cell.mode}', '-e', f'BENCH_VALUES={json.dumps(value_specs(cell))}',
        '-e', 'BENCH_OUT=/out', '-e', f'BENCH_DB_URL={database_url(CELL_DB)}',
        *client_environment(cell.client),
    ]
    sh([
        'docker', 'run', '-d', '--name', WORKER, '--network', NETWORK, '--memory', caps.worker,
        '--memory-swap', caps.worker, '-v', f'{cell_dir.resolve()}:/out', *environment,
        IMAGES[cell.client], *worker_command(cell),
    ])


def run_separate_sender(cell: Cell, cell_dir: Path) -> dict[str, Any]:
    """Send the plan from a container of its own (the input arm): the memory of
    the sender is not in the worker cgroup. The container ends before the
    worker starts."""
    sh(['docker', 'rm', '-f', '-v', SENDER], check=False)
    environment = ['-e', 'BENCH_OUT=/out', '-e', f'BENCH_DB_URL={database_url(CELL_DB)}',
                   '-e', f'BENCH_MODE={cell.mode}', *client_environment(cell.client)]
    sent = sh([
        'docker', 'run', '--name', SENDER, '--network', NETWORK, '--memory', SENDER_MEMORY,
        '--memory-swap', SENDER_MEMORY, '-v', f'{cell_dir.resolve()}:/out', *environment,
        IMAGES[cell.client], *sender_command(cell),
    ], check=False, timeout=SENDER_BOUND_S)
    state = sh(['docker', 'inspect', '-f', '{{json .State}}', SENDER], check=False).stdout
    sh(['docker', 'rm', '-f', '-v', SENDER], check=False)
    return {'code': sent.returncode, 'stderr': sent.stderr[-4000:], 'state': state}


def run_cell(cell: Cell, cell_dir: Path, caps: Caps = DEFAULT_CAPS) -> None:
    """Run one cell and leave its records in ``cell_dir``."""
    cell_dir.mkdir(parents=True, exist_ok=True)
    for stale in cell_dir.iterdir():
        stale.unlink()
    meta: dict[str, Any] = {'cell': asdict(cell), 'name': cell.name, 'started': time.time()}
    host_oom_before = vmstat_oom_kills() if VMSTAT_PATH.exists() else 0
    start_postgres(caps)
    restart_postgres(caps)
    meta['caps'] = {'worker': caps.worker, 'postgres': caps.postgres}
    pg_oom_before = oom_kills(PG)
    psql(f'DROP DATABASE IF EXISTS {CELL_DB}')
    psql(f'CREATE DATABASE {CELL_DB} TEMPLATE tpl_{cell.client}')
    if cell.storage == 'external':
        psql(EXTERNAL_STORAGE_SQL, CELL_DB)
    meta['storage_columns'] = storage_columns()
    set_load(cell.load)
    burn_oom_before = oom_kills(BURN) if cell.load == 'busy' else 0
    sampler = MemorySampler()
    sampler.watch('postgres', PG)
    sampler.start()
    sh(['docker', 'rm', '-f', '-v', WORKER], check=False)
    sent_before_worker = False
    sender_oom_kills = 0
    if cell.inputs:
        plan = send_plan(cell, time.time())
        (cell_dir / 'plan.json').write_text(json.dumps(plan))
        sampler.mark_idle()
        meta['sender'] = run_separate_sender(cell, cell_dir)
        sender_state: dict[str, Any] = json.loads(meta['sender']['state']) if meta['sender'].get('state') else {}
        sender_oom_kills = 1 if sender_state.get('OOMKilled') else 0
        sent_before_worker = True
    start_worker(cell, cell_dir, caps)
    sampler.watch('worker', WORKER)
    worker_oom_before = oom_kills(WORKER)
    ready_by = time.time() + READY_BOUND_S
    while not ready_lines(cell_dir) and time.time() < ready_by and running(WORKER):
        time.sleep(POLL_S)
    meta['ready'] = bool(ready_lines(cell_dir))
    if meta['ready']:
        if not sent_before_worker:
            plan = send_plan(cell, time.time())
            (cell_dir / 'plan.json').write_text(json.dumps(plan))
            sampler.mark_idle()
            sent = sh(['docker', 'exec', WORKER, *sender_command(cell)], check=False, timeout=120.0)
            meta['sender'] = {'code': sent.returncode, 'stderr': sent.stderr[-4000:]}
        sent_path = cell_dir / 'sent.json'
        sent_items: list[dict[str, Any]] = json.loads(sent_path.read_text()) if sent_path.exists() else []
        others = [item['task_id'] for item in sent_items if item['role'] != 'keeper']
        keepers = [item['task_id'] for item in sent_items if item['role'] == 'keeper']
        def cap_hit() -> bool:
            return (not running(WORKER) or oom_kills(WORKER) > worker_oom_before or not running(PG)
                    or oom_kills(PG) > pg_oom_before)

        rows = wait_for(others, END_BOUND_S, cap_hit)
        meta['others_ended'] = time.time()
        (cell_dir / 'keeper-release').write_text('release')
        meta['keeper_released'] = time.time()
        rows.update(wait_for(keepers, KEEPER_BOUND_S, cap_hit))
        (cell_dir / 'outcomes.json').write_text(json.dumps(rows))
    sampler.finish()
    meta['memory'] = sampler.report()
    worker_running_now = running(WORKER)
    pg_running_now = running(PG)
    meta['worker_state'] = sh(['docker', 'inspect', '-f', '{{json .State}}', WORKER], check=False).stdout
    worker_state_parsed: dict[str, Any] = json.loads(meta['worker_state']) if meta['worker_state'] else {}
    pg_state_raw = sh(['docker', 'inspect', '-f', '{{json .State}}', PG], check=False).stdout
    pg_state_parsed: dict[str, Any] = json.loads(pg_state_raw) if pg_state_raw else {}
    worker_oom_delta = max(oom_kills(WORKER) if worker_running_now else 0, sampler.oom_kill_max(WORKER)) - worker_oom_before
    if worker_oom_delta <= 0 and worker_state_parsed.get('OOMKilled'):
        worker_oom_delta = 1
    pg_oom_delta = max(oom_kills(PG) if pg_running_now else 0, sampler.oom_kill_max(PG)) - pg_oom_before
    if pg_oom_delta <= 0 and pg_state_parsed.get('OOMKilled'):
        pg_oom_delta = 1
    burn_oom_delta = max(0, (oom_kills(BURN) - burn_oom_before)) if cell.load == 'busy' else 0
    meta['worker_oom_kills'] = worker_oom_delta if worker_running_now or worker_oom_delta > 0 else None
    meta['worker_peak_mib'] = memory_peak_mib(WORKER) if worker_running_now else None
    meta['pg_peak_mib'] = memory_peak_mib(PG) if pg_running_now else None
    meta['worker_running'] = worker_running_now
    meta['pg_oom_kills'] = pg_oom_delta if pg_running_now or pg_oom_delta > 0 else None
    meta['pg_running'] = pg_running_now
    meta['stopped'] = time.time()
    sh(['docker', 'stop', '-t', '30', WORKER], check=False, timeout=60.0)
    logs = sh(['docker', 'logs', WORKER], check=False)
    (cell_dir / 'worker.log').write_text(logs.stdout + logs.stderr)
    sh(['docker', 'rm', '-f', '-v', WORKER], check=False)
    sh(['docker', 'rm', '-f', '-v', BURN], check=False)
    if running(PG):
        wait_postgres()
        sh(['docker', 'exec', PG, 'psql', '-U', 'postgres', '-c', f'DROP DATABASE IF EXISTS {CELL_DB} WITH (FORCE)'],
           check=False)
    host_oom_delta = (vmstat_oom_kills() - host_oom_before) if VMSTAT_PATH.exists() else 0
    container_oom_deltas = [max(0, worker_oom_delta), max(0, pg_oom_delta), sender_oom_kills, burn_oom_delta]
    meta['host_oom_kills'] = host_oom_delta
    meta['container_oom_kills'] = sum(container_oom_deltas)
    meta['global_oom_kills'] = outside_cap_oom_kills(host_oom_delta, container_oom_deltas)
    (cell_dir / 'meta.json').write_text(json.dumps(meta, indent=1))
    (cell_dir / 'result.json').write_text(json.dumps(analyze(cell_dir), indent=1))
    if meta['global_oom_kills'] > 0:
        raise HostOutOfMemory(
            f"{cell.name}: {meta['global_oom_kills']} out-of-memory kill(s) outside container caps "
            f"(vmstat delta {host_oom_delta}, container cgroups {sum(container_oom_deltas)})"
        )


# ---------------------------------------------------------------- analysis


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    lines: list[dict[str, Any]] = []
    if not path.exists():
        return lines
    for text in path.read_text(errors='replace').splitlines():
        try:
            lines.append(json.loads(text))
        except json.JSONDecodeError:
            continue
    return lines


def log_records(path: Path) -> list[dict[str, Any]]:
    """The JSON log records of the worker with ``t`` (epoch seconds),
    ``message`` and ``task_run_id``."""
    records: list[dict[str, Any]] = []
    for record in read_jsonl(path):
        fields: Any = record.get('fields')
        if isinstance(fields, dict):
            record = {**record, **cast('dict[str, Any]', fields)}
        stamp = record.get('ts') or record.get('timestamp')
        if not isinstance(stamp, str):
            continue
        records.append({
            't': datetime.fromisoformat(stamp.replace('Z', '+00:00')).timestamp(),
            'message': str(record.get('message', '')),
            'task_run_id': record.get('task_run_id'),
            'level': record.get('level'),
        })
    return records


def normalized_reason(reason: str) -> str:
    return re.sub(r'[^A-Z]', '', reason.upper())


def rss_limit_mib(client: str, bigs: list[dict[str, Any]]) -> float:
    """``RSS_ALLOWANCE_MIB`` plus, per big task: S; V + S for a Rust read-back type."""
    limit = RSS_ALLOWANCE_MIB
    for big in bigs:
        s_mib = big['s_mib']
        v = big['v_mib']
        match client:
            case 'rs' if big['kind'] in RUST_READ_BACK:
                limit += v + s_mib
            case _:
                limit += s_mib
    return limit


def worker_decided(end: str) -> bool:
    """Whether an ``AttemptEnded.end`` text is an end that the worker decided
    (a kill or a lost child), in the spelling of any client."""
    return 'decidedbyworker' in re.sub(r'[^a-z]', '', end.lower())


def analyze(cell_dir: Path) -> dict[str, Any]:
    meta: dict[str, Any] = json.loads((cell_dir / 'meta.json').read_text())
    cell_fields: dict[str, Any] = meta['cell']
    bigs_fields: list[dict[str, Any]] = cell_fields['bigs']
    cell = Cell(
        client=cell_fields['client'], mode=cell_fields['mode'], load=cell_fields['load'],
        scenario=cell_fields['scenario'], bigs=tuple(Big(**big) for big in bigs_fields), shorts=cell_fields['shorts'],
        inputs=cell_fields.get('inputs', False), storage=cell_fields.get('storage', 'default'),
    )
    result: dict[str, Any] = {'name': cell.name, 'client': cell.client, 'mode': cell.mode, 'load': cell.load,
                              'scenario': cell.scenario, 'ready': meta['ready']}
    children: list[dict[str, Any]] = []
    for path in sorted(cell_dir.glob('child-*.jsonl')):
        children.extend(read_jsonl(path))
    events = read_jsonl(cell_dir / 'events.jsonl')
    sent_path = cell_dir / 'sent.json'
    sent: list[dict[str, Any]] = json.loads(sent_path.read_text()) if sent_path.exists() else []
    outcomes_path = cell_dir / 'outcomes.json'
    outcomes: dict[str, dict[str, Any]] = json.loads(outcomes_path.read_text()) if outcomes_path.exists() else {}
    logs = log_records(cell_dir / 'worker.log')
    role = {item['task_id']: item['role'] for item in sent}
    big_ids = [item['task_id'] for item in sent if item['role'] == 'big']
    returns = sorted((line for line in children if line.get('ev') == 'return'), key=lambda line: line['t'])
    ended = {event['task_id']: event for event in events if event.get('ev') == 'ended'}
    cutoff = meta.get('keeper_released', meta['stopped'])

    kill_lines = [record for record in logs if KILL_MESSAGE.search(record['message']) and record['t'] < cutoff]
    replaced = [event for event in events if event.get('ev') == 'replaced' and event['at'] < cutoff]
    bad_replaced = [event for event in replaced if normalized_reason(str(event['reason'])) not in EXPECTED_REPLACE]
    worker_state: dict[str, Any] = json.loads(meta['worker_state']) if meta.get('worker_state') else {}
    result['kills'] = {
        'log_lines': [record['message'][:200] for record in kill_lines],
        'replaced': [event['reason'] for event in bad_replaced],
        'replaced_all': [event['reason'] for event in replaced],
        'worker_oom_kills': meta.get('worker_oom_kills'),
        'worker_oom_killed': worker_state.get('OOMKilled'),
        'pg_oom_kills': meta.get('pg_oom_kills'),
        'pg_running': meta.get('pg_running'),
    }
    result['caps'] = meta.get('caps')
    result['memory'] = meta.get('memory')
    result['global_oom_kills'] = meta.get('global_oom_kills')
    result['inputs'] = cell.inputs
    result['storage'] = cell.storage
    result['bigs_planned'] = [{'kind': big.kind, 'size': big.size} for big in cell.bigs]
    result['storage_columns'] = meta.get('storage_columns')
    result['worker_peak_mib'] = meta.get('worker_peak_mib')
    result['pg_peak_mib'] = meta.get('pg_peak_mib')
    memory_report: dict[str, Any] = meta.get('memory') or {}
    result['worker_residual_mib'] = peak_residual_mib(result['worker_peak_mib'], memory_report.get('worker') or {})
    result['pg_residual_mib'] = peak_residual_mib(result['pg_peak_mib'], memory_report.get('postgres') or {})
    worker_cap_hit = bool(meta.get('worker_oom_kills')) or bool(worker_state.get('OOMKilled'))
    pg_cap_hit = bool(meta.get('pg_oom_kills')) or not meta.get('pg_running', True)
    caps: dict[str, Any] = meta.get('caps') or {}
    result['cap_hits'] = ([f"worker {caps.get('worker')}"] if worker_cap_hit else []) + (
        [f"postgres {caps.get('postgres')}"] if pg_cap_hit else [])
    # A child that the kernel killed at the worker's cap is replaced as a lost child: that replacement is the cap
    # hit, reported as such, and not a kill by the worker.
    decided = [task_id for task_id in ended if role.get(task_id) in ('big', 'keeper')
               and worker_decided(str(ended[task_id].get('end', ''))) and ended[task_id]['at'] < cutoff + 1.0]
    result['kills']['ends_decided_by_worker'] = [ended[task_id]['end'][:120] for task_id in decided]
    result['worker_cap_hit'] = worker_cap_hit
    result['kill_count'] = 0 if worker_cap_hit else len(kill_lines) + len(bad_replaced) + len(decided)
    result['outcomes'] = {
        'big': [outcomes.get(task_id, {'status': 'NOT_ENDED'}) for task_id in big_ids],
        'short_status': sorted({f"{row['status']}/{row['error_code']}" for task_id, row in outcomes.items()
                                if role.get(task_id) == 'short'}),
        'sent': len(sent), 'ended': len(outcomes), 'sender_code': meta.get('sender', {}).get('code'),
    }
    result['bigs_completed'] = bool(big_ids) and all(
        outcomes.get(task_id, {}).get('status') == 'COMPLETED' and outcomes[task_id]['payload_bytes'] > 0
        for task_id in big_ids
    )
    if not returns:
        result['observed'] = False
        return result
    result['observed'] = True
    first_return = returns[0]['t']
    last_end = max((ended[task_id]['at'] for task_id in ended if role.get(task_id) in ('big', 'short')),
                   default=first_return)
    window_end = max(last_end, first_return + OBSERVE_MIN_S)
    windows = [line for line in children if line.get('ev') == 'win']
    in_window = [line for line in windows if first_return <= line['t'] <= window_end + 0.2]
    result['gap_ms'] = max((line['gap_ms'] for line in in_window), default=None)
    result['slice_ms'] = max((line['slice_ms'] for line in windows), default=0.0)
    result['slices'] = sum(line['slices'] for line in windows)
    keys = [line['ms'] for line in children if line.get('ev') == 'keys']
    result['keys_ms'] = max(keys, default=None)
    result['l_ms'] = max([result['slice_ms'], *(keys or [0.0])])

    by_task_return = {line['task_id']: line for line in returns}
    result['end_wall_s'] = max(
        (ended[task_id]['at'] - by_task_return[task_id]['t'] for task_id in big_ids
         if task_id in ended and task_id in by_task_return),
        default=None,
    )
    deadline_at: dict[str, float] = {}
    for record in logs:
        run_id = record.get('task_run_id')
        if record['message'] == DEADLINE_MESSAGE and isinstance(run_id, str):
            deadline_at.setdefault(task_run_uuid(run_id), record['t'])
    latencies: list[float] = []
    short_starts = [(task_run_uuid(str(line['task_id'])), line['t'])
                    for line in children if line.get('ev') == 'short']
    for task_uuid, started in short_starts:
        if task_uuid in deadline_at:
            latencies.append(deadline_at[task_uuid] - (started + SHORT_TIMEOUT_S))
    shorts_started = len(short_starts)
    result['shorts'] = {'started': shorts_started, 'with_deadline_line': len(latencies)}
    result['latency_ms'] = max(latencies) * 1000 if latencies else None
    big_end_times = [ended[task_id]['at'] for task_id in big_ids if task_id in ended]
    late = [(task_uuid, deadline_at[task_uuid]) for task_uuid, started in short_starts
            if task_uuid in deadline_at and deadline_at[task_uuid] - (started + SHORT_TIMEOUT_S) > LATE_MS / 1000]
    result['late_reports'] = {
        'count': len(late),
        'at_a_big_end': sum(1 for _, at in late if any(0 <= at - end <= LATE_MS / 1000 for end in big_end_times)),
    }

    ready_lines_all = [line for line in children if line.get('ev') == 'ready']
    growth_mib = None
    if ready_lines_all:
        pid_windows: dict[int, list[dict[str, Any]]] = {}
        for path in cell_dir.glob('child-*.jsonl'):
            pid = int(path.stem.split('-')[1])
            pid_windows[pid] = read_jsonl(path)
        for pid, lines in pid_windows.items():
            pid_returns = [line for line in lines if line.get('ev') == 'return']
            if not pid_returns:
                continue
            before = pid_returns[0]
            peaks = [line['hwm_kb'] for line in lines
                     if line.get('ev') == 'win' and before['t'] < line['t'] <= window_end + 1.0]
            if peaks:
                growth = (max(peaks) - before['rss_kb']) / KIB
                growth_mib = growth if growth_mib is None else max(growth_mib, growth)
            cpu_after = [line['cpu_s'] for line in lines if line.get('ev') == 'win' and line['t'] <= window_end]
            if cpu_after:
                result['cpu_per_end_s'] = (cpu_after[-1] - before['cpu_s']) / max(1, len(cell.bigs))
            result['rss_before_mib'] = before['rss_kb'] / KIB
    result['rss_growth_mib'] = growth_mib
    payload_mib: dict[int, float] = {}
    for index, task_id in enumerate(big_ids):
        row = outcomes.get(task_id)
        if row and row['status'] == 'COMPLETED' and row['payload_bytes'] > 0:
            payload_mib[index] = row['payload_bytes'] / MIB
    v_by_kind: dict[str, float] = {}
    for line in ready_lines_all:
        v_kb_by_kind: dict[str, float] = line.get('v_kb_by_kind') or {}
        for kind, kb in v_kb_by_kind.items():
            v_by_kind[kind] = max(v_by_kind.get(kind, 0.0), kb / KIB)
    counts: dict[str, int] = {}
    for big in cell.bigs:
        counts[big.kind] = counts.get(big.kind, 0) + 1
    v_mib: dict[int, float] = {}
    for index, big in enumerate(cell.bigs):
        match cell.client:
            case 'rs':
                v_mib[index] = v_by_kind.get(big.kind, 0.0) / counts[big.kind]
            case _:
                v_mib[index] = v_by_kind.get(big.kind, 0.0)
    if cell.client == 'ts' and cell.mode == 'thread':
        for index, task_id in enumerate(big_ids):
            line = by_task_return.get(task_id)
            if line is not None:
                v_mib[index] = line.get('v_kb', 0) / KIB
    result['bigs'] = [
        {'kind': big.kind, 'size': big.size, 'stored_mib': payload_mib.get(index), 'v_mib': v_mib.get(index, 0.0)}
        for index, big in enumerate(cell.bigs)
    ]
    return result


def fill_sizes(results: list[dict[str, Any]]) -> None:
    """Set ``s_mib``, ``s_estimated`` and ``rss_limit_mib`` of each result.
    S is the stored size of the result. A result that was not stored (its
    write failed at the Postgres cap, or its task was killed) takes: the
    planned text size for ``str``; else the stored size of the same client,
    kind and size in another cell; else that of 1,000,000 items, scaled."""
    stored: dict[tuple[str, str, int], float] = {}
    for result in results:
        for big in result.get('bigs', []):
            if big['stored_mib'] is not None:
                stored[(result['client'], big['kind'], big['size'])] = big['stored_mib']
    for result in results:
        bigs: list[dict[str, Any]] = []
        estimated = False
        for big in result.get('bigs', []):
            s_mib = big['stored_mib']
            if s_mib is None:
                estimated = True
                key = (result['client'], big['kind'], big['size'])
                match big['kind']:
                    case 'str':
                        s_mib = big['size'] / MIB
                    case _ if key in stored:
                        s_mib = stored[key]
                    case _:
                        full = stored.get((result['client'], big['kind'], ROWS), 0.0)
                        s_mib = full * big['size'] / ROWS
            bigs.append({**big, 's_mib': s_mib})
        result['s_mib'] = sum(big['s_mib'] for big in bigs)
        result['v_mib'] = sum(big['v_mib'] for big in bigs)
        result['s_estimated'] = estimated
        result['rss_limit_mib'] = rss_limit_mib(result['client'], bigs) if bigs else None


# ---------------------------------------------------------------- tables


def fmt(value: Any, digits: int = 1) -> str:
    match value:
        case None:
            return 'n/r'
        case bool():
            return 'yes' if value else 'no'
        case float():
            return f'{value:.{digits}f}'
        case _:
            return str(value)


def verdict(passed: bool) -> str:
    return 'PASS' if passed else 'FAIL'


def group_key(result: dict[str, Any]) -> tuple[str, str, str]:
    return (result['client'], result['mode'], result['load'])


def baselines(results: list[dict[str, Any]]) -> dict[tuple[str, str, str], dict[str, Any]]:
    out: dict[tuple[str, str, str], dict[str, Any]] = {}
    for result in results:
        if result['scenario'] not in ('base1', 'base2'):
            continue
        entry = out.setdefault(group_key(result), {'gap': [], 'latency': []})
        entry['gap'].append(result.get('gap_ms'))
        entry['latency'].append(result.get('latency_ms'))
    for entry in out.values():
        gaps = [gap for gap in entry['gap'] if gap is not None]
        latencies = [latency for latency in entry['latency'] if latency is not None]
        entry['gap_max'] = max(gaps, default=None)
        entry['gap_noise'] = (max(gaps) - min(gaps)) if len(gaps) == 2 else None
        entry['latency_max'] = max(latencies, default=None)
        entry['latency_noise'] = (max(latencies) - min(latencies)) if len(latencies) == 2 else None
    return out


def gap_limit(result: dict[str, Any], base: dict[str, Any]) -> float | None:
    if base.get('gap_max') is None:
        return None
    match result['client']:
        case 'rs':
            return base['gap_max'] + (base['gap_noise'] or 0.0)
        case _:
            return base['gap_max'] + result.get('l_ms', 0.0)


def load_results(out: Path) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = [json.loads(path.read_text()) for path in sorted(out.glob('*/result.json'))]
    fill_sizes(results)
    return results


def judged(result: dict[str, Any]) -> bool:
    """A cell in which the kernel killed a process at the worker's memory cap
    is reported as a cap hit, and its loop, latency and RSS lines are not
    judged: the kill cut its records."""
    return not result.get('worker_cap_hit') and result.get('observed', False)


def tables(out: Path) -> str:
    results = load_results(out)
    base = baselines(results)
    lines: list[str] = []
    shared = [result for result in results if result['mode'] != 'isolated' and judged(result)]
    isolated = [result for result in results if result['mode'] == 'isolated']

    lines += ['### Kills by the worker (every cell, every load); memory cap hits reported apart', '',
              '| client | mode | load | cells | cells with a kill | failing cells | cells with a cap hit | verdict |',
              '| --- | --- | --- | --- | --- | --- | --- | --- |']
    for key in sorted({group_key(result) for result in results}):
        group = [result for result in results if group_key(result) == key]
        failing = [f"{r['scenario']} ({r['kill_count']})" for r in group if r.get('kill_count', 1) > 0 or not r['ready']]
        capped = [f"{r['scenario']} ({', '.join(r['cap_hits'])})" for r in group if r.get('cap_hits')]
        lines.append(f'| {key[0]} | {key[1]} | {key[2]} | {len(group)} | {len(failing)} | '
                     f"{', '.join(failing) or '-'} | {', '.join(capped) or '-'} | {verdict(not failing)} |")

    lines += ['', '### Largest raw loop gap ≤ baseline gap + L', '',
              '| client | mode | load | baseline max (b1, b2) ms | allowance ms | worst cell | its gap ms | its L ms '
              '| its limit ms | cells over | verdict |',
              '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |']
    for key in sorted({group_key(result) for result in shared}):
        reference = base.get(key, {})
        group = [r for r in shared if group_key(r) == key and r['scenario'] not in ('base1', 'base2')]
        rated: list[tuple[float | None, dict[str, Any], float | None]] = []
        for r in group:
            limit = gap_limit(r, reference)
            gap = r.get('gap_ms')
            margin = None if limit is None or gap is None else gap - limit
            rated.append((margin, r, limit))
        over = [r['scenario'] for margin, r, _ in rated if margin is None or margin > 0]
        worst = max(rated, key=lambda item: -1e18 if item[0] is None else item[0], default=None)
        allowance = fmt(reference.get('gap_noise')) if key[0] == 'rs' else 'L'
        if worst is None:
            continue
        _, r, limit = worst
        pair = ', '.join(fmt(gap) for gap in reference.get('gap', []))
        lines.append(f"| {key[0]} | {key[1]} | {key[2]} | {fmt(reference.get('gap_max'))} ({pair}) | {allowance} | "
                     f"{r['scenario']} | {fmt(r.get('gap_ms'))} | {fmt(r.get('l_ms'))} | {fmt(limit)} | "
                     f"{', '.join(over) or '-'} | {verdict(not over)} |")

    lines += ['', '### Idle: longest slice ≤ 20 ms; dict entry read ≤ 20 ms; map keys pass recorded', '',
              '| client | mode | longest slice ms (cell) | cells over 20 ms | dict cell longest slice ms '
              '| keys of 1,000,000 entries ms (hook; record cell bracket) | verdict |',
              '| --- | --- | --- | --- | --- | --- | --- |']
    for client in IMAGES:
        for mode in ('async', 'thread'):
            group = [r for r in results if r['client'] == client and r['mode'] == mode and r['load'] == 'idle']
            if not group:
                continue
            sliced = [r for r in group if r['scenario'] != 'record'] or group
            worst = max(sliced, key=lambda r: r.get('slice_ms') or 0.0)
            over = [f"{r['scenario']} ({fmt(r.get('slice_ms'), 1)})" for r in sliced
                    if (r.get('slice_ms') or 0.0) > IDLE_SLICE_BOUND_MS]
            dict_cell = next((r for r in group if r['scenario'] == 'dict'), None)
            keys_cell = next((r for r in group if r['scenario'] == 'record'), None)
            passed = not over and (
                dict_cell is None or (dict_cell.get('slice_ms') or 0.0) <= IDLE_SLICE_BOUND_MS)
            slice_text = 'no slices (L = 0)' if client == 'rs' else f"{fmt(worst.get('slice_ms'), 2)} ({worst['scenario']})"
            keys_text = (f"{fmt(keys_cell.get('keys_ms'), 1)}; {fmt(keys_cell.get('slice_ms'), 1)}"
                         if keys_cell else '-')
            lines.append(f"| {client} | {mode} | {slice_text} | {', '.join(over) or '-'} | "
                         f"{fmt(dict_cell.get('slice_ms'), 2) if dict_cell else '-'} | {keys_text} | {verdict(passed)} |")

    lines += ['', '### DeadlineFired latency of each short task ≤ baseline latency + L', '',
              '| client | mode | load | baseline max (b1, b2) ms | worst cell | its latency ms | its L ms | its limit ms '
              '| cells over | reports over 50 ms (at a big end ≤ 50 ms) | verdict |',
              '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |']
    for key in sorted({group_key(result) for result in shared}):
        reference = base.get(key, {})
        group = [r for r in shared if group_key(r) == key and r['scenario'] not in ('base1', 'base2')
                 and r.get('latency_ms') is not None]
        if not group or reference.get('latency_max') is None:
            continue
        latency_rated: list[tuple[float, dict[str, Any]]] = [
            (r['latency_ms'] - (reference['latency_max'] + r.get('l_ms', 0.0)), r) for r in group]
        over = [r['scenario'] for margin, r in latency_rated if margin > 0]
        _, r = max(latency_rated, key=lambda item: item[0])
        pair = ', '.join(fmt(latency) for latency in reference.get('latency', []))
        late = sum(g['late_reports']['count'] for g in group)
        at_end = sum(g['late_reports']['at_a_big_end'] for g in group)
        lines.append(f"| {key[0]} | {key[1]} | {key[2]} | {fmt(reference['latency_max'])} ({pair}) | {r['scenario']} | "
                     f"{fmt(r['latency_ms'])} | {fmt(r.get('l_ms'))} | "
                     f"{fmt(reference['latency_max'] + r.get('l_ms', 0.0))} | {', '.join(over) or '-'} | "
                     f'{late} ({at_end}) | {verdict(not over)} |')

    lines += ['', '### RSS growth during the end ≤ limit (S + 64 MiB; V + S + 64 MiB for Rust read-back types)', '',
              '| client | mode | load | cells | worst cell | growth MiB | limit MiB | cells over | verdict |',
              '| --- | --- | --- | --- | --- | --- | --- | --- | --- |']
    for key in sorted({group_key(result) for result in shared}):
        group = [r for r in shared if group_key(r) == key and r.get('rss_growth_mib') is not None]
        if not group:
            continue
        rss_rated: list[tuple[float, dict[str, Any]]] = [(r['rss_growth_mib'] - r['rss_limit_mib'], r) for r in group]
        over = [r['scenario'] for margin, r in rss_rated if margin > 0]
        _, r = max(rss_rated, key=lambda item: item[0])
        lines.append(f"| {key[0]} | {key[1]} | {key[2]} | {len(group)} | {r['scenario']} | {fmt(r['rss_growth_mib'])} | "
                     f"{fmt(r['rss_limit_mib'])} | {', '.join(over) or '-'} | {verdict(not over)} |")

    lines += ['', '### Isolated rows: 0 kills, COMPLETED with the result, RSS rule', '',
              '| client | load | cell | kills | COMPLETED with result | growth MiB | limit MiB | end wall s '
              '| longest slice ms (not gated) | verdict |',
              '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |']
    for r in sorted(isolated, key=lambda r: (r['client'], r['load'], r['scenario'])):
        rss_ok = (r.get('rss_growth_mib') is not None and r.get('rss_limit_mib') is not None
                  and r['rss_growth_mib'] <= r['rss_limit_mib'])
        passed = r.get('kill_count', 1) == 0 and r['bigs_completed'] and rss_ok
        capped = f" (cap hit: {', '.join(r['cap_hits'])})" if r.get('cap_hits') else ''
        # A cap hit is reported with its cap. A Postgres cap hit stops the write of the result only, so the kill
        # and RSS lines of the child are still judged; a worker cap hit cut the records of the child too.
        match (r.get('kill_count', 1) > 0, bool(r.get('worker_cap_hit')), bool(r.get('cap_hits')), rss_ok):
            case (True, _, _, _):
                outcome = 'FAIL'
            case (False, True, _, _):
                outcome = 'CAP HIT'
            case (False, False, True, True):
                outcome = 'CAP HIT'
            case (False, False, True, False):
                outcome = 'FAIL (RSS)'
            case _:
                outcome = verdict(passed)
        lines.append(f"| {r['client']} | {r['load']} | {r['scenario']}{capped} | {r.get('kill_count')} | "
                     f"{fmt(r['bigs_completed'])} | {fmt(r.get('rss_growth_mib'))} | {fmt(r.get('rss_limit_mib'))} | "
                     f"{fmt(r.get('end_wall_s'), 2)} | {fmt(r.get('slice_ms'), 2)} | {outcome} |")
    unjudged = [r['name'] for r in results if not judged(r)]
    lines += ['', f"Not judged on the loop, latency and RSS lines (a process killed at the worker's memory cap): "
                  f"{', '.join(unjudged) or 'none'}."]
    return '\n'.join(lines) + '\n'


def cell_table(out: Path) -> str:
    """Every cell, one row: the records of the cell."""
    results = load_results(out)
    header = ('| cell | kills | cap hits | bigs COMPLETED | gap ms | slice ms | keys ms | L ms | latency ms | end wall s '
              '| RSS before MiB | growth MiB | limit MiB | S MiB | CPU per end s | worker peak MiB | postgres peak MiB |')
    lines = [header, '|' + ' --- |' * 17]
    for r in results:
        lines.append(f"| {r['name']} | {r.get('kill_count')} | {', '.join(r.get('cap_hits') or []) or '-'} | "
                     f"{fmt(r.get('bigs_completed'))} | {fmt(r.get('gap_ms'))} | "
                     f"{fmt(r.get('slice_ms'), 2)} | {fmt(r.get('keys_ms'))} | {fmt(r.get('l_ms'), 2)} | "
                     f"{fmt(r.get('latency_ms'))} | {fmt(r.get('end_wall_s'), 2)} | {fmt(r.get('rss_before_mib'))} | "
                     f"{fmt(r.get('rss_growth_mib'))} | {fmt(r.get('rss_limit_mib'))} | {fmt(r.get('s_mib'))} | "
                     f"{fmt(r.get('cpu_per_end_s'), 2)} | {fmt(r.get('worker_peak_mib'), 0)} | "
                     f"{fmt(r.get('pg_peak_mib'), 0)} |")
    return '\n'.join(lines) + '\n'


def write_tables(out: Path) -> None:
    (out / 'tables.md').write_text(tables(out))
    (out / 'cells.md').write_text(cell_table(out))


# ---------------------------------------------------------------- the size sweep


def sweep_matrix() -> list[Cell]:
    """The cells of the size sweep, idle load, no short tasks: per client, per class a base cell (1 KiB) and one
    large text result of each size (plus 192 MiB for ``ts`` thread); the shared classes also two and four large
    results at once; the input arm (one large task input, from a sender container that ends before the worker
    starts); the storage arm (the result columns at ``SET STORAGE EXTERNAL``, async class); wide text (one emoji
    outside the BMP, per client and class); and incompressible text (one cell per class per client)."""
    cells: list[Cell] = []
    for client in IMAGES:
        for mode in ('async', 'thread', 'isolated'):
            cells.append(Cell(client, mode, 'idle', 'base', one('str', KIB), False))
            sizes = (
                (*SWEEP_SIZES_MIB, *TS_THREAD_EXTRA_SIZES_MIB)
                if (client == 'ts' and mode == 'thread')
                else SWEEP_SIZES_MIB
            )
            for size in sorted(sizes):
                cells.append(Cell(client, mode, 'idle', f's{size}', one('str', size * MIB), False))
        for mode in ('async', 'thread'):
            cells.append(Cell(client, mode, 'idle', 'c2s128', (Big('str', 128 * MIB, 0.0),) * 2, False))
            cells.append(Cell(client, mode, 'idle', 'c4s64', (Big('str', 64 * MIB, 0.0),) * 4, False))
        for mode in ('async', 'thread', 'isolated'):
            cells.append(Cell(client, mode, 'idle', 'in1k', one('in_str', KIB), False, inputs=True))
            for size in SWEEP_SIZES_MIB:
                cells.append(Cell(client, mode, 'idle', f'in{size}', one('in_str', size * MIB), False, inputs=True))
        for size in SWEEP_SIZES_MIB:
            cells.append(Cell(client, 'async', 'idle', f'ext{size}', one('str', size * MIB), False, storage='external'))
        for mode in ('async', 'thread', 'isolated'):
            for size in WIDE_SIZES_MIB:
                cells.append(Cell(client, mode, 'idle', f'wide{size}', one('wide', size * MIB), False))
            cells.append(Cell(client, mode, 'idle', f'incomp{INCOMP_SIZE_MIB}', one('incomp', INCOMP_SIZE_MIB * MIB), False))
    return cells


def planned_mib(result: dict[str, Any]) -> float:
    """The planned size of all large values of the cell, in MiB."""
    return sum(big['size'] for big in result['bigs_planned']) / MIB


def sweep_base(results: list[dict[str, Any]], result: dict[str, Any]) -> dict[str, Any] | None:
    """The base cell of ``result``: the input arm has its own (``in1k``); the others take ``base`` of the same
    client and class, the storage arm that of the async class."""
    wanted = 'in1k' if result['inputs'] else 'base'
    for other in results:
        if (other['client'], other['mode'], other['scenario']) == (result['client'], result['mode'], wanted):
            return other
    return None


def cell_complete(result: dict[str, Any]) -> bool:
    """Every large value stored, no container at its cap."""
    return bool(result.get('bigs_completed')) and not result.get('cap_hits')


def multiple(result: dict[str, Any], base: dict[str, Any], label: str, key: str) -> float | None:
    """``(maximum of the cell - maximum of the base) / S`` of container ``label``; None without a poll."""
    memory: dict[str, Any] = result.get('memory') or {}
    base_memory: dict[str, Any] = base.get('memory') or {}
    if label not in memory or label not in base_memory:
        return None
    return (memory[label][key] - base_memory[label][key]) / planned_mib(result)


def line_fit(points: list[tuple[float, float]]) -> tuple[float, float] | None:
    """The least squares (slope, intercept) of ``points``; None with fewer than two distinct x."""
    xs = {x for x, _ in points}
    if len(xs) < 2:
        return None
    count = len(points)
    mean_x = sum(x for x, _ in points) / count
    mean_y = sum(y for _, y in points) / count
    slope = sum((x - mean_x) * (y - mean_y) for x, y in points) / sum((x - mean_x) ** 2 for x, _ in points)
    return slope, mean_y - slope * mean_x


def round_down_power_of_two(value_mib: float) -> int:
    """The largest power of two (MiB) not above ``value_mib``; 0 below 1 MiB."""
    power = 1
    if value_mib < power:
        return 0
    while power * 2 <= value_mib:
        power *= 2
    return power


Predicate = Callable[[dict[str, Any]], bool]


def is_result_arm_row(result: dict[str, Any]) -> bool:
    return not result['inputs'] and result['storage'] == 'default' and result['scenario'].startswith(('base', 's'))


def is_result_cell(result: dict[str, Any]) -> bool:
    return not result['inputs'] and result['storage'] == 'default' and result['scenario'].startswith('s')


def is_at_once_row(result: dict[str, Any]) -> bool:
    return result['scenario'].startswith('c')


def is_input_row(result: dict[str, Any]) -> bool:
    return bool(result['inputs'])


def is_input_cell(result: dict[str, Any]) -> bool:
    return bool(result['inputs']) and result['scenario'] != 'in1k'


def is_storage_row(result: dict[str, Any]) -> bool:
    return result['storage'] == 'external'


def is_wide_row(result: dict[str, Any]) -> bool:
    return result['scenario'].startswith('wide')


def is_incomp_row(result: dict[str, Any]) -> bool:
    return result['scenario'].startswith('incomp')


def peak_residual_mib(peak_mib: float | None, memory_entry: dict[str, Any]) -> float | None:
    """``memory.peak`` minus the largest polled ``anon + file`` sample, in MiB;
    None when either value is absent."""
    polled = memory_entry.get('anon_plus_file_max_mib')
    if peak_mib is None or polled is None:
        return None
    return peak_mib - polled


def fmt_residual(peak_mib: float | None, memory_entry: dict[str, Any]) -> str:
    resid = peak_residual_mib(peak_mib, memory_entry)
    if resid is None or peak_mib is None:
        return 'n/r'
    if peak_mib > 0:
        return f'{resid:.0f} ({100.0 * resid / peak_mib:.1f}%)'
    return f'{resid:.0f}'


def sweep_row(results: list[dict[str, Any]], result: dict[str, Any]) -> str:
    base = sweep_base(results, result)
    memory: dict[str, Any] = result.get('memory') or {}
    worker: dict[str, Any] = memory.get('worker') or {}
    postgres: dict[str, Any] = memory.get('postgres') or {}
    bound = '' if cell_complete(result) else '>'
    m_w = multiple(result, base, 'worker', 'anon_max_mib') if base else None
    m_pg = multiple(result, base, 'postgres', 'anon_plus_shmem_max_mib') if base else None
    hits = ', '.join(result.get('cap_hits') or []) or '-'
    caps: dict[str, Any] = result.get('caps') or {}
    caps_text = f"{caps.get('worker', 'n/r')} / {caps.get('postgres', 'n/r')}"
    flag = fmt(m_w, 2) if m_w is None else f'{bound}{m_w:.2f}'
    flag_pg = fmt(m_pg, 2) if m_pg is None else f'{bound}{m_pg:.2f}'
    worker_resid = fmt_residual(result.get('worker_peak_mib'), worker)
    pg_resid = fmt_residual(result.get('pg_peak_mib'), postgres)
    return (f"| {result['name']} | {planned_mib(result):.0f} | {caps_text} | {fmt(result.get('bigs_completed'))} | {hits} | "
            f"{fmt(worker.get('anon_max_mib'), 0)} | {fmt(worker.get('file_max_mib'), 0)} | "
            f"{fmt(worker.get('shmem_max_mib'), 0)} | {fmt(result.get('worker_peak_mib'), 0)} | {worker_resid} | {flag} | "
            f"{fmt(postgres.get('anon_max_mib'), 0)} | {fmt(postgres.get('file_max_mib'), 0)} | "
            f"{fmt(postgres.get('shmem_max_mib'), 0)} | {fmt(postgres.get('anon_plus_shmem_max_mib'), 0)} | "
            f"{fmt(result.get('pg_peak_mib'), 0)} | {pg_resid} | {flag_pg} | "
            f"{fmt(max(worker.get('max_gap_s', 0.0), postgres.get('max_gap_s', 0.0)), 2)} |")


SWEEP_HEADER: Final = (
    '| cell | S MiB | caps worker / pg | stored | cap hits | worker anon | worker file | worker shmem '
    '| worker memory.peak | worker residual | m_w | pg anon | pg file | pg shmem | pg anon+shmem '
    '| pg memory.peak | pg residual | m_pg | longest poll gap s |\n'
    '|' + ' --- |' * 19
)

REFERENCE_PG_MIB: Final = 2816 - 105
REFERENCE_WORKER_MIB: Final = 4096 - 955
REFERENCE_C: Final = 2
CEILING_MIB: Final = 1023


def sweep_tables(out: Path) -> str:
    results = load_results(out)
    sweep = [r for r in results if r.get('memory')]
    lines: list[str] = [f'Polled every {MEMORY_POLL_S} s; "longest poll gap" is the largest time between two samples '
                        'of one container (the bound of the error of every polled maximum). "residual" is '
                        '`memory.peak` minus the largest polled `anon + file` sample (MiB and % of peak). `>` marks '
                        'a lower bound (a container reached its cap, or a value was not stored).', '']
    arms: list[tuple[str, Predicate]] = [
        ('Result arm: one large text result', is_result_arm_row),
        ('Several large results at once', is_at_once_row),
        ('Input arm: one large task input', is_input_row),
        ('Storage arm: result columns at STORAGE EXTERNAL', is_storage_row),
        ('Wide text arm: one emoji outside the BMP', is_wide_row),
        ('Incompressible text arm: high-entropy ASCII', is_incomp_row),
    ]
    for title, keep in arms:
        lines += [f'### {title}', '', SWEEP_HEADER]
        lines += [sweep_row(sweep, r) for r in sorted(sweep, key=lambda r: (r['client'], r['mode'], planned_mib(r)))
                  if keep(r)]
        lines.append('')
    lines += ['### Fitted multiples (completed cells; value minus the base cell, per MiB of S)', '',
              '| client | class | arm | side | cells | largest point multiple | slope | intercept MiB |',
              '| --- | --- | --- | --- | --- | --- | --- | --- |']
    largest: dict[tuple[str, str, str], float] = {}
    for client in IMAGES:
        for mode in ('async', 'thread', 'isolated'):
            fit_arms: list[tuple[str, Predicate]] = [
                ('result', is_result_cell),
                ('input', is_input_cell),
                ('storage', is_storage_row),
                ('wide', is_wide_row),
                ('incomp', is_incomp_row),
            ]
            for arm, keep in fit_arms:
                group = [r for r in sweep if (r['client'], r['mode']) == (client, mode) and keep(r)
                         and cell_complete(r)]
                for side, label, key in (('worker anon', 'worker', 'anon_max_mib'),
                                         ('pg anon+shmem', 'postgres', 'anon_plus_shmem_max_mib')):
                    points: list[tuple[float, float]] = []
                    for r in group:
                        base = sweep_base(sweep, r)
                        if base and label in (r['memory'] or {}) and label in (base['memory'] or {}):
                            points.append((planned_mib(r), r['memory'][label][key] - base['memory'][label][key]))
                    if not points:
                        continue
                    fit = line_fit(points)
                    point_max = max(y / x for x, y in points)
                    largest[(client, arm, side)] = max(largest.get((client, arm, side), 0.0), point_max)
                    slope = f'{fit[0]:.2f}' if fit else 'n/r'
                    intercept = f'{fit[1]:.0f}' if fit else 'n/r'
                    lines.append(f'| {client} | {mode} | {arm} | {side} | {len(points)} | {point_max:.2f} | '
                                 f'{slope} | {intercept} |')
    lines += ['', '### Largest point multiple per client (completed cells, over classes)', '',
              '| client | arm | worker anon | pg anon+shmem |', '| --- | --- | --- | --- |']
    for client in IMAGES:
        for arm in ('result', 'input', 'storage', 'wide', 'incomp'):
            worker = largest.get((client, arm, 'worker anon'))
            postgres = largest.get((client, arm, 'pg anon+shmem'))
            lines.append(f'| {client} | {arm} | {fmt(worker, 2)} | {fmt(postgres, 2)} |')
    m_w = max((v for (_, arm, side), v in largest.items() if arm == 'result' and side == 'worker anon'), default=None)
    m_pg = max((v for (_, arm, side), v in largest.items() if arm == 'result' and side == 'pg anon+shmem'),
               default=None)
    lines += ['', '### Default of the formula', '',
              f'`S_default = min(S_ceiling, round_down(M_pg / (c_pg x m_pg)), round_down(M_w / (c_w x m_w)))` with '
              f'M_pg = {REFERENCE_PG_MIB} MiB, M_w = {REFERENCE_WORKER_MIB} MiB, c_pg = c_w = {REFERENCE_C}, '
              f'S_ceiling = {CEILING_MIB} MiB.', '']
    if m_w is not None and m_pg is not None:
        pg_term = REFERENCE_PG_MIB / (REFERENCE_C * m_pg)
        worker_term = REFERENCE_WORKER_MIB / (REFERENCE_C * m_w)
        lines += [f'- m_pg = {m_pg:.2f}: PostgreSQL term {pg_term:.0f} MiB -> {round_down_power_of_two(pg_term)} MiB',
                  f'- m_w = {m_w:.2f}: worker term {worker_term:.0f} MiB -> {round_down_power_of_two(worker_term)} MiB',
                  f'- S_default = {min(CEILING_MIB, round_down_power_of_two(pg_term), round_down_power_of_two(worker_term))} MiB']
    return '\n'.join(lines) + '\n'


# ---------------------------------------------------------------- the cap bisection


def bisect_caps(out: Path, client: str, mode: str, size_mib: int, side: str, low_mib: int, high_mib: int,
                step_mib: int, fixed_cap: str) -> list[dict[str, Any]]:
    """Find the lowest cap of ``side`` (``worker`` or ``postgres``) in steps of ``step_mib`` at which one text
    result of ``size_mib`` is stored with no ``oom_kill`` and no container at its cap; the other container keeps
    ``fixed_cap``. It assumes that a cap which passes keeps passing at every higher cap. Each trial is one cell
    under ``out``. Returns the trials in order."""
    cell = Cell(client, mode, 'idle', f's{size_mib}', one('str', size_mib * MIB), False)
    trials: list[dict[str, Any]] = []

    def trial(cap_mib: int) -> bool:
        caps = Caps(worker=f'{cap_mib}m', postgres=fixed_cap) if side == 'worker' else Caps(worker=fixed_cap,
                                                                                         postgres=f'{cap_mib}m')
        cell_dir = out / f'bisect-{client}-{mode}-s{size_mib}-{side}-{cap_mib}'
        run_cell(cell, cell_dir, caps)
        result: dict[str, Any] = json.loads((cell_dir / 'result.json').read_text())
        passed = cell_complete(result)
        trials.append({'cap_mib': cap_mib, 'passed': passed, 'cap_hits': result.get('cap_hits'),
                       'worker_oom_kills': result.get('kills', {}).get('worker_oom_kills'),
                       'pg_oom_kills': result.get('kills', {}).get('pg_oom_kills'),
                       'memory': result.get('memory')})
        print(f'bisect {client} {side} cap {cap_mib} MiB: {"pass" if passed else "FAIL"}', flush=True)
        return passed

    if not trial(high_mib):
        return trials
    if trial(low_mib):
        return trials
    low, high = low_mib, high_mib
    while high - low > step_mib:
        middle = (low + high) // 2
        if trial(middle):
            high = middle
        else:
            low = middle
    return trials


def bisect_summary(trials: list[dict[str, Any]], step_mib: int) -> str:
    passed = sorted(t['cap_mib'] for t in trials if t['passed'])
    failed = sorted(t['cap_mib'] for t in trials if not t['passed'])
    if not passed:
        return f'no pass up to {max(failed)} MiB'
    lowest = passed[0]
    below = [cap for cap in failed if cap < lowest]
    bound = f'highest failing cap {max(below)} MiB' if below else 'no failing cap below it (the lowest cap tried)'
    return f'lowest passing cap {lowest} MiB ({bound}; resolution {step_mib} MiB)'


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or 'The end-path lab bench.').splitlines()[0])
    parser.add_argument('command', choices=['run', 'tables', 'list', 'sweep-tables', 'bisect'])
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--only', default=None, help='a regular expression on the cell names')
    parser.add_argument('--resume', action='store_true', help='skip the cells that have a result')
    parser.add_argument('--matrix', choices=['end-path', 'sweep'], default='end-path')
    parser.add_argument('--client', choices=sorted(IMAGES), default=None)
    parser.add_argument('--mode', choices=['async', 'thread', 'isolated'], default='async')
    parser.add_argument('--size-mib', type=int, default=256)
    parser.add_argument('--side', choices=['worker', 'postgres'], default='worker')
    parser.add_argument('--low-mib', type=int, default=256)
    parser.add_argument('--high-mib', type=int, default=3500)
    parser.add_argument('--step-mib', type=int, default=64)
    parser.add_argument('--fixed-cap', default='3072m', help='the cap of the container that is not bisected')
    args = parser.parse_args()
    source = sweep_matrix() if args.matrix == 'sweep' else matrix()
    cells = [cell for cell in source if args.only is None or re.search(args.only, cell.name)]
    match args.command:
        case 'list':
            for cell in cells:
                print(cell.name)
            print(f'{len(cells)} cells', file=sys.stderr)
            return 0
        case 'run':
            require_capped_linux_host()
            args.out.mkdir(parents=True, exist_ok=True)
            for index, cell in enumerate(cells, start=1):
                if args.resume and (args.out / cell.name / 'result.json').exists():
                    continue
                began = time.time()
                try:
                    run_cell(cell, args.out / cell.name)
                except HostOutOfMemory as error:
                    print(f'STOP: {error}', file=sys.stderr, flush=True)
                    return 3
                result: dict[str, Any] = json.loads((args.out / cell.name / 'result.json').read_text())
                print(f"[{index}/{len(cells)}] {cell.name}: kills={result.get('kill_count')} "
                      f"completed={result.get('bigs_completed')} gap={fmt(result.get('gap_ms'))} "
                      f"slice={fmt(result.get('slice_ms'), 2)} latency={fmt(result.get('latency_ms'))} "
                      f"growth={fmt(result.get('rss_growth_mib'))}/{fmt(result.get('rss_limit_mib'))} "
                      f"({time.time() - began:.0f} s)", flush=True)
            write_tables(args.out)
            return 0
        case 'tables':
            write_tables(args.out)
            return 0
        case 'sweep-tables':
            (args.out / 'sweep.md').write_text(sweep_tables(args.out))
            return 0
        case 'bisect':
            require_capped_linux_host()
            if args.client is None:
                raise SystemExit('bench.py: bisect needs --client')
            try:
                trials = bisect_caps(args.out, args.client, args.mode, args.size_mib, args.side, args.low_mib,
                                     args.high_mib, args.step_mib, args.fixed_cap)
            except HostOutOfMemory as error:
                print(f'STOP: {error}', file=sys.stderr, flush=True)
                return 3
            summary = bisect_summary(trials, args.step_mib)
            print(f'bisect result {args.client} {args.mode} s{args.size_mib} {args.side}: {summary}', flush=True)
            name = f'bisect-{args.client}-{args.mode}-s{args.size_mib}-{args.side}.json'
            (args.out / name).write_text(json.dumps({'summary': summary, 'trials': trials}, indent=1))
            return 0
        case _:
            raise ValueError(args.command)


if __name__ == '__main__':
    sys.exit(main())
