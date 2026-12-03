#!/usr/bin/env python3
"""The driver of the end-path lab bench. Stdlib only; it runs on the lab host.

It runs each cell of the matrix in a fresh worker container, then reads what
the cell recorded and writes one table per pass-rule line.

- ``bench.py run --out DIR [--only REGEX]``: run the cells (one directory per
  cell under ``DIR``), then write the tables.
- ``bench.py tables --out DIR``: write the tables of the cells in ``DIR``.

Environment: ``BENCH_WORKER_MEMORY`` and ``BENCH_PG_MEMORY`` set the memory
caps (default 4 GiB and 2,816 MiB: their sum stays below the 7.5 GiB of the
lab host). ``BENCH_KEEP_VALUES=1`` makes the Python child keep each value
after its last task, so the end path never drops the last reference.

A cell is one client (``py``, ``rs``, ``ts``), one execution class
(``async``, ``thread``, ``isolated``), one load and one scenario. The worker
has one child (16 seats in a shared class). The big tasks of the scenario
return values that the child start hook built, at a set time. In a shared
class, short tasks with a 1,000 ms timeout run on the other seats during the
ends. The images ``end-path-bench-py``, ``end-path-bench-rs`` and ``end-path-bench-ts`` must exist
(``lab.sh`` builds them).
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from collections.abc import Callable
from typing import Any, Final, cast

MIB: Final = 1 << 20
KIB: Final = 1 << 10
BOUND_TEXT_BYTES: Final = (1 << 30) - KIB
SEATS: Final = 16
NETWORK: Final = 'end-path-bench-net'
PG: Final = 'end-path-bench-pg'
BURN: Final = 'end-path-bench-burn'
WORKER: Final = 'end-path-bench-worker'
PG_IMAGE: Final = 'docker.io/library/postgres:18'
PG_MEMORY: Final = os.environ.get('BENCH_PG_MEMORY', '2816m')
WORKER_MEMORY: Final = os.environ.get('BENCH_WORKER_MEMORY', '4g')
BURN_MEMORY: Final = '64m'
# With the worker, 2 runnable processes per vCPU on the 2-vCPU lab host:
# 3 busy loops plus the worker process.
BURNERS_WITH_WORKER_AT_TWO_PER_VCPU: Final = 3
NODE_HEAP_MB: Final = 3584
IMAGES: Final = {'py': 'end-path-bench-py:bench', 'rs': 'end-path-bench-rs:bench', 'ts': 'end-path-bench-ts:bench'}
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
TS_ROOT_UNITS: Final = {'tagged', 'checked'}
ROWS: Final = 1_000_000
INTS: Final = 10_000_000
RECEPTION_ROWS: Final = 200_000
KILL_MESSAGE: Final = re.compile(r'killing|its child is killed')
DEADLINE_MESSAGE: Final = 'a task reached its timeout_ms'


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
        case 'ts':
            scenarios.append(('record', one('record', ROWS), True))
            scenarios.append(('checked', one('checked', ROWS), True))
        case 'rs':
            scenarios.append(('page', one('page', ROWS), True))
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
        case 'ts':
            scenarios.append(('checked', one('checked', ROWS), False))
        case 'py':
            pass
        case _:
            raise ValueError(f'unknown client {client!r}')
    if load == 'idle':
        scenarios.append(('bound', one('str', BOUND_TEXT_BYTES), False))
    return scenarios


def matrix() -> list[Cell]:
    cells: list[Cell] = []
    for client in ('py', 'rs', 'ts'):
        for load in ('idle', 'busy'):
            for mode in ('async', 'thread'):
                for scenario, bigs, shorts in shared_scenarios(client, load):
                    cells.append(Cell(client, mode, load, scenario, bigs, shorts))
            for scenario, bigs, shorts in isolated_scenarios(client, load):
                cells.append(Cell(client, 'isolated', load, scenario, bigs, shorts))
    return cells


def value_specs(cell: Cell) -> list[dict[str, Any]]:
    counts: dict[tuple[str, int], int] = {}
    for big in cell.bigs:
        counts[(big.kind, big.size)] = counts.get((big.kind, big.size), 0) + 1
    return [{'kind': kind, 'size': size, 'count': count} for (kind, size), count in counts.items()]


def send_plan(cell: Cell, now: float) -> list[dict[str, Any]]:
    """The tasks to send, each at its time (epoch seconds)."""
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


def cgroup_file(name: str, file_name: str) -> Path:
    container_id = sh(['docker', 'inspect', '-f', '{{.Id}}', name]).stdout.strip()
    return Path(f'/sys/fs/cgroup/system.slice/docker-{container_id}.scope/{file_name}')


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


def restart_postgres() -> None:
    """A fresh Postgres process per cell: its memory peak counts that cell only."""
    if not running(PG):
        start_postgres()
    sh(['docker', 'update', '--memory', PG_MEMORY, '--memory-swap', PG_MEMORY, PG])
    sh(['docker', 'restart', '-t', '10', PG])
    wait_postgres()
    time.sleep(1.0)
    wait_postgres()


def start_postgres() -> None:
    if running(PG):
        return
    sh(['docker', 'rm', '-f', '-v', PG], check=False)
    sh(['docker', 'network', 'create', NETWORK], check=False)
    sh([
        'docker', 'run', '-d', '--name', PG, '--network', NETWORK, '--memory', PG_MEMORY,
        '--memory-swap', PG_MEMORY, '-e', 'POSTGRES_HOST_AUTH_METHOD=trust', '--shm-size', '256m',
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
            return ['horsies', 'worker', 'bench_app:app', '--profile', cell.mode]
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


def terminal_rows(task_ids: list[str]) -> dict[str, dict[str, Any]]:
    if not task_ids:
        return {}
    quoted = ','.join(f"'{task_id}'" for task_id in task_ids)
    try:
        text = psql(
            'SELECT task_id, status, coalesce(error_code, \'\'), coalesce(octet_length(result_payload), -1), '
            f"extract(epoch from terminal_at) FROM horsies_task_history WHERE task_id IN ({quoted})",
            CELL_DB,
        )
    except subprocess.CalledProcessError:
        # Postgres restarts after an out-of-memory kill of a backend; the next poll reads again.
        return {}
    rows: dict[str, dict[str, Any]] = {}
    for line in text.splitlines():
        task_id, status, error_code, payload_bytes, terminal_at = line.split('\t')
        rows[task_id] = {
            'status': status, 'error_code': error_code, 'payload_bytes': int(payload_bytes),
            'terminal_at': float(terminal_at),
        }
    return rows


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


def run_cell(cell: Cell, cell_dir: Path) -> None:
    """Run one cell and leave its records in ``cell_dir``."""
    cell_dir.mkdir(parents=True, exist_ok=True)
    for stale in cell_dir.iterdir():
        stale.unlink()
    meta: dict[str, Any] = {'cell': asdict(cell), 'name': cell.name, 'started': time.time()}
    start_postgres()
    restart_postgres()
    meta['caps'] = {'worker': WORKER_MEMORY, 'postgres': PG_MEMORY}
    pg_oom_before = oom_kills(PG)
    psql(f'DROP DATABASE IF EXISTS {CELL_DB}')
    psql(f'CREATE DATABASE {CELL_DB} TEMPLATE tpl_{cell.client}')
    set_load(cell.load)
    sh(['docker', 'rm', '-f', '-v', WORKER], check=False)
    environment = [
        '-e', f'BENCH_MODE={cell.mode}', '-e', f'BENCH_VALUES={json.dumps(value_specs(cell))}',
        '-e', 'BENCH_OUT=/out', '-e', f'BENCH_DB_URL={database_url(CELL_DB)}',
        '-e', f'NODE_OPTIONS=--max-old-space-size={NODE_HEAP_MB}',
        '-e', f"BENCH_KEEP_VALUES={os.environ.get('BENCH_KEEP_VALUES', '0')}",
    ]
    sh([
        'docker', 'run', '-d', '--name', WORKER, '--network', NETWORK, '--memory', WORKER_MEMORY,
        '--memory-swap', WORKER_MEMORY, '-v', f'{cell_dir.resolve()}:/out', *environment,
        IMAGES[cell.client], *worker_command(cell),
    ])
    worker_oom_before = oom_kills(WORKER)
    ready_by = time.time() + READY_BOUND_S
    while not ready_lines(cell_dir) and time.time() < ready_by and running(WORKER):
        time.sleep(POLL_S)
    meta['ready'] = bool(ready_lines(cell_dir))
    if meta['ready']:
        plan = send_plan(cell, time.time())
        (cell_dir / 'plan.json').write_text(json.dumps(plan))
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
    meta['worker_oom_kills'] = oom_kills(WORKER) - worker_oom_before if running(WORKER) else None
    meta['worker_peak_mib'] = memory_peak_mib(WORKER) if running(WORKER) else None
    meta['pg_peak_mib'] = memory_peak_mib(PG) if running(PG) else None
    meta['worker_running'] = running(WORKER)
    meta['worker_state'] = sh(['docker', 'inspect', '-f', '{{json .State}}', WORKER], check=False).stdout
    meta['pg_oom_kills'] = oom_kills(PG) - pg_oom_before if running(PG) else None
    meta['pg_running'] = running(PG)
    meta['stopped'] = time.time()
    sh(['docker', 'stop', '-t', '30', WORKER], check=False, timeout=60.0)
    logs = sh(['docker', 'logs', WORKER], check=False)
    (cell_dir / 'worker.log').write_text(logs.stdout + logs.stderr)
    sh(['docker', 'rm', '-f', '-v', WORKER], check=False)
    sh(['docker', 'rm', '-f', '-v', BURN], check=False)
    (cell_dir / 'meta.json').write_text(json.dumps(meta, indent=1))
    (cell_dir / 'result.json').write_text(json.dumps(analyze(cell_dir), indent=1))
    if running(PG):
        wait_postgres()
        sh(['docker', 'exec', PG, 'psql', '-U', 'postgres', '-c', f'DROP DATABASE IF EXISTS {CELL_DB} WITH (FORCE)'],
           check=False)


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
    ``message`` and ``task_id``."""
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
            'task_id': record.get('task_id'),
            'level': record.get('level'),
        })
    return records


def normalized_reason(reason: str) -> str:
    return re.sub(r'[^A-Z]', '', reason.upper())


def rss_limit_mib(client: str, bigs: list[dict[str, Any]]) -> float:
    """``RSS_ALLOWANCE_MIB`` plus, per big task: S; V + S for a Rust read-back
    type; 2 × (V + S) for a TypeScript root unit."""
    limit = RSS_ALLOWANCE_MIB
    for big in bigs:
        s_mib = big['s_mib']
        v = big['v_mib']
        match client:
            case 'rs' if big['kind'] in RUST_READ_BACK:
                limit += v + s_mib
            case 'ts' if big['kind'] in TS_ROOT_UNITS:
                limit += 2 * (v + s_mib)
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
    result['worker_peak_mib'] = meta.get('worker_peak_mib')
    result['pg_peak_mib'] = meta.get('pg_peak_mib')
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
    deadline_at = {record['task_id']: record['t'] for record in logs if record['message'] == DEADLINE_MESSAGE}
    latencies: list[float] = []
    for line in children:
        if line.get('ev') == 'short' and line['task_id'] in deadline_at:
            latencies.append(deadline_at[line['task_id']] - (line['t'] + SHORT_TIMEOUT_S))
    shorts_started = sum(1 for line in children if line.get('ev') == 'short')
    result['shorts'] = {'started': shorts_started, 'with_deadline_line': len(latencies)}
    result['latency_ms'] = max(latencies) * 1000 if latencies else None
    big_end_times = [ended[task_id]['at'] for task_id in big_ids if task_id in ended]
    late = [(task_id, deadline_at[task_id]) for task_id, line in
            ((line['task_id'], line) for line in children if line.get('ev') == 'short' and line['task_id'] in deadline_at)
            if deadline_at[task_id] - (line['t'] + SHORT_TIMEOUT_S) > LATE_MS / 1000]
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

    lines += ['', '### Idle: longest slice ≤ 20 ms; dict entry read ≤ 20 ms; Object.keys recorded', '',
              '| client | mode | longest slice ms (cell) | cells over 20 ms | dict cell longest slice ms '
              '| Object.keys of 1,000,000 keys ms (hook; record cell bracket) | verdict |',
              '| --- | --- | --- | --- | --- | --- | --- |']
    for client in ('py', 'ts', 'rs'):
        for mode in ('async', 'thread'):
            group = [r for r in results if r['client'] == client and r['mode'] == mode and r['load'] == 'idle']
            if not group:
                continue
            # The bracket of the record cell holds the one Object.keys call: it is reported in its own column.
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

    lines += ['', '### RSS growth during the end ≤ limit (S + 64 MiB; V + S + 64 MiB for Rust read-back types; '
              '2 × (V + S) + 64 MiB for a TypeScript root unit)', '',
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


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or 'The end-path lab bench.').splitlines()[0])
    parser.add_argument('command', choices=['run', 'tables', 'list'])
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--only', default=None, help='a regular expression on the cell names')
    parser.add_argument('--resume', action='store_true', help='skip the cells that have a result')
    args = parser.parse_args()
    cells = [cell for cell in matrix() if args.only is None or re.search(args.only, cell.name)]
    match args.command:
        case 'list':
            for cell in cells:
                print(cell.name)
            print(f'{len(cells)} cells', file=sys.stderr)
            return 0
        case 'run':
            args.out.mkdir(parents=True, exist_ok=True)
            for index, cell in enumerate(cells, start=1):
                if args.resume and (args.out / cell.name / 'result.json').exists():
                    continue
                began = time.time()
                run_cell(cell, args.out / cell.name)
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
        case _:
            raise ValueError(args.command)


if __name__ == '__main__':
    sys.exit(main())
