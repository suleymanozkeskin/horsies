"""Docker cluster orchestrator for silent-cut PostgreSQL failover measurements.

Runs on the Linux test host using Python stdlib and the Docker CLI. Every PostgreSQL and
worker container stays on a private Docker bridge network (no host ports opened).
"""

from __future__ import annotations

import json
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from failover_bench.analyze import analyze_run_dir
from failover_bench.types import (
    BENCH_IMAGE,
    POSTGRES_IMAGE,
    WORKER_COUNT,
    CpuLayout,
    RunReport,
    ScenarioKind,
    ScenarioTimings,
    WorkloadKind,
)

DB_USER: Final[str] = 'horsies'
DB_PASSWORD: Final[str] = 'horsies'
DB_NAME: Final[str] = 'horsies_failover'
REPL_USER: Final[str] = 'replicator'
REPL_PASSWORD: Final[str] = 'replicator'
INITIAL_REPL_SLOT: Final[str] = 'standby_slot'
REJOIN_REPL_SLOT: Final[str] = 'primary_rejoin_slot'
INITIAL_STANDBY_APP: Final[str] = 'pg_standby'
REJOIN_STANDBY_APP: Final[str] = 'pg_primary_standby'
PG_MAX_CONNECTIONS: Final[int] = 400
PG_WAL_KEEP_SIZE: Final[str] = '512MB'
WORKER_INSPECT_POLL_S: Final[float] = 1.0
DOCKER_CMD_TIMEOUT_S: Final[float] = 180.0
PRIMARY_EXIT_WAIT_S: Final[float] = 15.0
PROMOTE_WAIT_S: Final[int] = 30
POSTGRES_READY_TIMEOUT_S: Final[float] = 90.0
BENCH_ROOT: Final[Path] = Path(__file__).resolve().parent.parent


@dataclass(frozen=True, slots=True)
class RunSpec:
    """Complete input specification for one cluster run."""

    run_name: str
    workload: WorkloadKind
    scenario: ScenarioKind
    durable_rps: float
    task_rps: float
    timings: ScenarioTimings
    cpu_layout: CpuLayout
    out_dir: Path
    seed: int = 42
    connect_timeout_s: int | None = None
    tcp_user_timeout_s: float | None = None
    measure_warmup_s: float = 0.0
    skip_invariants: bool = False


def build_multi_host_url(*, app_name: str, connect_timeout_s: int | None = None) -> str:
    """Build the direct two-host PostgreSQL URL with ``target_session_attrs=read-write``. Pure."""
    params = [
        'target_session_attrs=read-write',
        'sslmode=disable',
        f'application_name={app_name}',
    ]
    if connect_timeout_s is not None:
        params.append(f'connect_timeout={connect_timeout_s}')
    return f'postgresql://{DB_USER}:{DB_PASSWORD}@pg-primary:5432,pg-standby:5432/{DB_NAME}?{"&".join(params)}'


def build_single_host_url(host: str, *, app_name: str) -> str:
    """Build a direct single-host PostgreSQL URL for admin checks and promotion. Pure."""
    return f'postgresql://{DB_USER}:{DB_PASSWORD}@{host}:5432/{DB_NAME}?sslmode=disable&application_name={app_name}'


def _docker(args: list[str], *, timeout_s: float = DOCKER_CMD_TIMEOUT_S, check: bool = True) -> subprocess.CompletedProcess[str]:
    done = subprocess.run(
        ['docker', *args],
        capture_output=True,
        text=True,
        timeout=timeout_s,
        check=False,
    )
    if check and done.returncode != 0:
        raise RuntimeError(f'docker {" ".join(args)} failed (rc={done.returncode}): {done.stderr.strip()}')
    return done


def _docker_json(container: str, *cmd: str, timeout_s: float = DOCKER_CMD_TIMEOUT_S) -> dict[str, Any]:
    done = _docker(['exec', container, *cmd], timeout_s=timeout_s)
    lines = [line.strip() for line in done.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f'docker exec {container} {" ".join(cmd)} produced no JSON output')
    return dict(json.loads(lines[-1]))


def _wait_pg_ready(container: str, *, timeout_s: float = POSTGRES_READY_TIMEOUT_S) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        done = _docker(
            ['exec', container, 'pg_isready', '-h', '127.0.0.1', '-p', '5432', '-U', DB_USER, '-d', DB_NAME],
            timeout_s=10.0,
            check=False,
        )
        if done.returncode == 0:
            return
        time.sleep(0.5)
    logs = _docker(['logs', '--tail', '60', container], check=False).stdout
    raise TimeoutError(f'{container} did not pass pg_isready within {timeout_s}s:\n{logs}')


def _inspect_container(container: str) -> dict[str, Any]:
    done = _docker(['inspect', container], timeout_s=15.0)
    data = json.loads(done.stdout)
    return dict(data[0])


def _wait_container_stopped(container: str, *, timeout_s: float = PRIMARY_EXIT_WAIT_S) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    state: dict[str, Any] = {}
    while time.monotonic() < deadline:
        info = _inspect_container(container)
        state = dict(info.get('State', {}))
        if not bool(state.get('Running', False)):
            return state
        time.sleep(0.2)
    return state


def _sleep_until(target_mono: float, *, stop: threading.Event | None = None) -> None:
    while True:
        remaining = target_mono - time.monotonic()
        if remaining <= 0.0:
            return
        if stop is not None and stop.is_set():
            return
        time.sleep(min(0.25, remaining))


class _WorkerRestartSampler:
    """Polls Docker inspect on worker containers to track restart counts and timestamps."""

    __slots__ = ('_workers', '_stop', '_thread', 'events', 'final_restarts')

    def __init__(self, workers: tuple[tuple[str, str], ...]) -> None:
        self._workers = workers
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self.events: list[dict[str, Any]] = []
        self.final_restarts: dict[str, int] = {label: 0 for label, _ in workers}

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10.0)
        self._sample_once()

    def _sample_once(self) -> None:
        now_mono = time.monotonic()
        for label, cname in self._workers:
            done = _docker(['inspect', cname], timeout_s=10.0, check=False)
            if done.returncode != 0:
                continue
            info = json.loads(done.stdout)[0]
            restarts = int(info.get('RestartCount', 0))
            state = info.get('State', {})
            prev = self.final_restarts.get(label, 0)
            if restarts > prev:
                self.events.append(
                    {
                        'worker': label,
                        'ts_mono': round(now_mono, 3),
                        'restart_count': restarts,
                        'exit_code': int(state.get('ExitCode', 0)),
                        'started_at': str(state.get('StartedAt', '')),
                    },
                )
            self.final_restarts[label] = max(prev, restarts)

    def _run(self) -> None:
        while not self._stop.is_set():
            self._sample_once()
            self._stop.wait(WORKER_INSPECT_POLL_S)


def run_failover_experiment(spec: RunSpec) -> RunReport:
    """Provision a fresh sync-replicated cluster, run ``spec``, collect DB outcomes, and analyze."""
    spec.out_dir.mkdir(parents=True, exist_ok=True)
    tag = f'fb-{uuid.uuid4().hex[:8]}'
    net_name = f'{tag}-net'
    c_net_holder = f'{tag}-pg-primary-net'
    c_primary = f'{tag}-pg-primary'
    c_primary_rebuilt = f'{tag}-pg-primary-rebuilt'
    c_standby = f'{tag}-pg-standby'
    c_admin = f'{tag}-admin'
    c_generator = f'{tag}-generator'
    workers = tuple((f'worker-{idx}', f'{tag}-worker-{idx}') for idx in range(1, WORKER_COUNT + 1))

    created_containers: list[str] = []
    primary_direct_url = build_single_host_url('pg-primary', app_name='failover_admin_primary')
    standby_direct_url = build_single_host_url('pg-standby', app_name='failover_admin_standby')
    pg_scripts_dir = BENCH_ROOT / 'postgres'
    sampler = _WorkerRestartSampler(workers)

    t_cut_mono: float | None = None
    t_cut_wall: float | None = None
    t_promote_start_mono: float | None = None
    t_promote_end_mono: float | None = None
    t_standby_rejoined_mono: float | None = None
    blackhole_backend = ''
    primary_fenced = False
    silent_cut_proven = False
    silent_cut_probe: dict[str, Any] = {}
    pre_timeline = 0
    post_timeline = 0

    try:
        _docker(['network', 'create', '--driver', 'bridge', net_name])

        # 1. Start primary network-namespace holder (keeps IP, ARP, and DNS alive across SIGKILL).
        _docker(
            [
                'run', '-d',
                '--name', c_net_holder,
                '--network', net_name,
                '--network-alias', 'pg-primary',
                '--cap-add', 'NET_ADMIN',
                '--cpuset-cpus', spec.cpu_layout.primary,
                BENCH_IMAGE,
                'python', '-m', 'failover_bench.net_holder',
            ],
        )
        created_containers.append(c_net_holder)

        # 2. Start pg-primary sharing pg-primary-net's network namespace.
        _docker(
            [
                'run', '-d',
                '--name', c_primary,
                '--network', f'container:{c_net_holder}',
                '--cpuset-cpus', spec.cpu_layout.primary,
                '-e', 'PGDATA=/var/lib/postgresql/data',
                '-e', f'POSTGRES_USER={DB_USER}',
                '-e', f'POSTGRES_PASSWORD={DB_PASSWORD}',
                '-e', f'POSTGRES_DB={DB_NAME}',
                '-v', f'{pg_scripts_dir / "primary-init.sh"}:/docker-entrypoint-initdb.d/01-replication.sh:ro',
                POSTGRES_IMAGE,
                'postgres',
                '-c', f'max_connections={PG_MAX_CONNECTIONS}',
                '-c', 'fsync=on',
                '-c', 'synchronous_commit=on',
                '-c', 'wal_level=replica',
                '-c', 'max_wal_senders=10',
                '-c', 'max_replication_slots=10',
                '-c', 'hot_standby=on',
                '-c', f'wal_keep_size={PG_WAL_KEEP_SIZE}',
                '-c', 'log_min_messages=warning',
            ],
        )
        created_containers.append(c_primary)
        _wait_pg_ready(c_primary)

        # 3. Start pg-standby connected directly to pg-primary:5432.
        _docker(
            [
                'run', '-d',
                '--name', c_standby,
                '--network', net_name,
                '--network-alias', 'pg-standby',
                '--cpuset-cpus', spec.cpu_layout.standby,
                '--entrypoint', 'bash',
                '-e', 'PGDATA=/var/lib/postgresql/data',
                '-e', f'POSTGRES_USER={DB_USER}',
                '-e', f'POSTGRES_PASSWORD={DB_PASSWORD}',
                '-e', f'POSTGRES_DB={DB_NAME}',
                '-e', 'REPL_HOST=pg-primary',
                '-e', 'REPL_PORT=5432',
                '-e', f'REPL_USER={REPL_USER}',
                '-e', f'REPL_PASSWORD={REPL_PASSWORD}',
                '-e', f'REPL_SLOT={INITIAL_REPL_SLOT}',
                '-e', f'STANDBY_APP_NAME={INITIAL_STANDBY_APP}',
                '-v', f'{pg_scripts_dir / "standby-entrypoint.sh"}:/etc/failover-postgres/standby-entrypoint.sh:ro',
                POSTGRES_IMAGE,
                '/etc/failover-postgres/standby-entrypoint.sh',
                'postgres',
                '-c', f'max_connections={PG_MAX_CONNECTIONS}',
                '-c', 'fsync=on',
                '-c', 'synchronous_commit=on',
                '-c', 'synchronous_standby_names=',
                '-c', 'wal_level=replica',
                '-c', 'max_wal_senders=10',
                '-c', 'max_replication_slots=10',
                '-c', 'hot_standby=on',
                '-c', f'wal_keep_size={PG_WAL_KEEP_SIZE}',
                '-c', 'log_min_messages=warning',
            ],
        )
        created_containers.append(c_standby)
        _wait_pg_ready(c_standby)

        # 4. Start in-network admin helper container and verify synchronous replication.
        _docker(
            [
                'run', '-d',
                '--name', c_admin,
                '--network', net_name,
                '--cpuset-cpus', spec.cpu_layout.generator,
                '-v', f'{spec.out_dir.resolve()}:/run-out',
                BENCH_IMAGE,
                'python', '-m', 'failover_bench.net_holder',
            ],
        )
        created_containers.append(c_admin)

        sync_info = _docker_json(
            c_admin,
            'python', '-m', 'failover_bench.db_ops', 'wait-sync-ready',
            '--db-url', primary_direct_url,
            '--timeout-s', '90',
        )
        if not bool(sync_info.get('ready')):
            raise RuntimeError(f'synchronous replication precondition failed: {sync_info}')
        pre_timeline = int(sync_info['timeline_id'])

        # 5. Start 4 workers with restart=always; boot worker-1 first so schema installs once cleanly.
        for idx, (label, cname) in enumerate(workers):
            worker_url = build_multi_host_url(
                app_name=f'failover_{label}',
                connect_timeout_s=spec.connect_timeout_s,
            )
            env_args = [
                '-e', f'FAILOVER_DB_URL={worker_url}',
                '-e', f'FAILOVER_WORKER_NAME={label}',
            ]
            if spec.tcp_user_timeout_s is not None:
                env_args.extend(['-e', f'FAILOVER_TCP_USER_TIMEOUT_S={spec.tcp_user_timeout_s}'])
            _docker(
                [
                    'run', '-d',
                    '--name', cname,
                    '--network', net_name,
                    '--restart', 'always',
                    '--init',
                    '--cpuset-cpus', spec.cpu_layout.workers[idx],
                    *env_args,
                    BENCH_IMAGE,
                    'horsies', 'worker', 'failover_bench.workload:worker_app',
                ],
            )
            created_containers.append(cname)
            if idx == 0:
                _ = _docker_json(
                    c_admin,
                    'python', '-m', 'failover_bench.db_ops', 'wait-schema-and-workers',
                    '--db-url', primary_direct_url,
                    '--min-workers', '1',
                    '--timeout-s', '90',
                )

        _ = _docker_json(
            c_admin,
            'python', '-m', 'failover_bench.db_ops', 'wait-schema-and-workers',
            '--db-url', primary_direct_url,
            '--min-workers', str(WORKER_COUNT),
            '--timeout-s', '90',
        )
        _ = _docker_json(
            c_admin,
            'python', '-m', 'failover_bench.db_ops', 'warmup',
            '--db-url', build_multi_host_url(app_name='failover_warmup', connect_timeout_s=spec.connect_timeout_s),
        )

        # 6. Start open-loop generator container on its own CPUs.
        sampler.start()
        gen_url = build_multi_host_url(
            app_name='failover_generator',
            connect_timeout_s=spec.connect_timeout_s,
        )
        gen_cmd = [
            'run', '-d',
            '--name', c_generator,
            '--network', net_name,
            '--cpuset-cpus', spec.cpu_layout.generator,
            '-v', f'{spec.out_dir.resolve()}:/run-out',
            BENCH_IMAGE,
            'python', '-m', 'failover_bench.generator',
            '--db-url', gen_url,
            '--workload', spec.workload.value,
            '--durable-rps', str(spec.durable_rps),
            '--task-rps', str(spec.task_rps),
            '--duration-s', str(spec.timings.total_load_s),
            '--seed', str(spec.seed),
            '--run-tag', tag,
            '--out-dir', '/run-out',
            '--cpu-count', str(spec.cpu_layout.generator_cpu_count()),
        ]
        if spec.tcp_user_timeout_s is not None:
            gen_cmd.extend(['--tcp-user-timeout-s', str(spec.tcp_user_timeout_s)])

        t_gen_launch = time.monotonic()
        _docker(gen_cmd)
        created_containers.append(c_generator)

        # Wait up to 30 s for generator_started.json so pre_cut_s counts from exact t_start_mono.
        t_gen_start_mono = t_gen_launch
        started_marker = spec.out_dir / 'generator_started.json'
        marker_deadline = time.monotonic() + 30.0
        while time.monotonic() < marker_deadline:
            if started_marker.exists():
                try:
                    t_gen_start_mono = float(json.loads(started_marker.read_text(encoding='utf-8'))['t_start_mono'])
                    break
                except (OSError, ValueError, KeyError):
                    pass
            time.sleep(0.1)

        # 7. Run failover timeline while the generator runs open-loop.
        active_db_url = primary_direct_url
        if spec.scenario in (ScenarioKind.SHORT_CUT, ScenarioKind.PERMANENT_CUT):
            _sleep_until(t_gen_start_mono + spec.timings.pre_cut_s)
            t_cut_mono = time.monotonic()
            t_cut_wall = time.time()

            # Step 7a: silently drop all IPv4 packets in pg-primary's network namespace.
            bh = _docker_json(c_net_holder, 'python', '-m', 'failover_bench.net_blackhole', 'cut')
            if not bool(bh.get('ok')) or not bool(bh.get('active')):
                raise RuntimeError(f'failed to install silent drop rules: {bh}')
            blackhole_backend = str(bh.get('backend', ''))

            # Step 7b: SIGKILL pg-primary while its network namespace swallows FIN/RST.
            _docker(['kill', '--signal', 'SIGKILL', c_primary], timeout_s=15.0)
            dead_state = _wait_container_stopped(c_primary, timeout_s=PRIMARY_EXIT_WAIT_S)
            primary_fenced = not bool(dead_state.get('Running', True))
            if not primary_fenced:
                raise RuntimeError(f'pg-primary did not exit after SIGKILL: {dead_state}')

            # Step 7c: wait promotion_delay_s (30 s main, 0 s floor), then promote pg-standby.
            _sleep_until(t_cut_mono + spec.timings.promotion_delay_s)
            promo = _docker_json(
                c_admin,
                'python', '-m', 'failover_bench.db_ops', 'promote',
                '--db-url', standby_direct_url,
                '--wait-s', str(PROMOTE_WAIT_S),
            )
            t_promote_start_mono = float(promo['t_promote_start_mono'])
            t_promote_end_mono = float(promo['t_promote_end_mono'])
            post_timeline = int(promo['timeline_id'])
            if post_timeline <= pre_timeline:
                raise RuntimeError(f'promoted timeline {post_timeline} did not advance past {pre_timeline}')
            active_db_url = standby_direct_url

            # Step 7c-verify: actively prove pg-primary:5432 drops new SYNs silently (zero delay to promotion).
            silent_cut_probe = _docker_json(
                c_admin,
                'python', '-m', 'failover_bench.db_ops', 'probe-silent',
                '--host', 'pg-primary',
                '--port', '5432',
                '--timeout-s', '1.5',
            )
            silent_cut_proven = bool(silent_cut_probe.get('silent'))
            if not silent_cut_proven:
                raise RuntimeError(f'cut on pg-primary:5432 was not silent: {silent_cut_probe}')

            # Step 7d (short cut): rebuild old primary as synchronous standby after rejoin_delay_s.
            if spec.scenario is ScenarioKind.SHORT_CUT and spec.timings.rejoin_delay_s is not None:
                _sleep_until(t_cut_mono + spec.timings.rejoin_delay_s)
                _ = _docker_json(
                    c_admin,
                    'python', '-m', 'failover_bench.db_ops', 'create-slot',
                    '--db-url', standby_direct_url,
                    '--slot', REJOIN_REPL_SLOT,
                )
                restored = _docker_json(c_net_holder, 'python', '-m', 'failover_bench.net_blackhole', 'restore')
                if not bool(restored.get('ok')) or bool(restored.get('active')):
                    raise RuntimeError(f'failed to lift silent drop rules before standby rebuild: {restored}')

                _docker(
                    [
                        'run', '-d',
                        '--name', c_primary_rebuilt,
                        '--network', f'container:{c_net_holder}',
                        '--cpuset-cpus', spec.cpu_layout.primary,
                        '--entrypoint', 'bash',
                        '-e', 'PGDATA=/var/lib/postgresql/data',
                        '-e', f'POSTGRES_USER={DB_USER}',
                        '-e', f'POSTGRES_PASSWORD={DB_PASSWORD}',
                        '-e', f'POSTGRES_DB={DB_NAME}',
                        '-e', 'REPL_HOST=pg-standby',
                        '-e', 'REPL_PORT=5432',
                        '-e', f'REPL_USER={REPL_USER}',
                        '-e', f'REPL_PASSWORD={REPL_PASSWORD}',
                        '-e', f'REPL_SLOT={REJOIN_REPL_SLOT}',
                        '-e', f'STANDBY_APP_NAME={REJOIN_STANDBY_APP}',
                        '-v', f'{pg_scripts_dir / "standby-entrypoint.sh"}:/etc/failover-postgres/standby-entrypoint.sh:ro',
                        POSTGRES_IMAGE,
                        '/etc/failover-postgres/standby-entrypoint.sh',
                        'postgres',
                        '-c', f'max_connections={PG_MAX_CONNECTIONS}',
                        '-c', 'fsync=on',
                        '-c', 'synchronous_commit=on',
                        '-c', 'synchronous_standby_names=',
                        '-c', 'wal_level=replica',
                        '-c', 'max_wal_senders=10',
                        '-c', 'max_replication_slots=10',
                        '-c', 'hot_standby=on',
                        '-c', f'wal_keep_size={PG_WAL_KEEP_SIZE}',
                        '-c', 'log_min_messages=warning',
                    ],
                )
                created_containers.append(c_primary_rebuilt)
                _wait_pg_ready(c_primary_rebuilt)
                rejoined = _docker_json(
                    c_admin,
                    'python', '-m', 'failover_bench.db_ops', 'enable-sync-rejoined',
                    '--db-url', standby_direct_url,
                    '--standby-app', REJOIN_STANDBY_APP,
                    '--timeout-s', '120',
                )
                t_standby_rejoined_mono = float(rejoined['t_rejoined_mono'])

        # 8. Wait for open-loop generator container to exit cleanly.
        gen_wait_timeout = max(300.0, spec.timings.total_load_s + 180.0)
        wait_done = _docker(['wait', c_generator], timeout_s=gen_wait_timeout)
        gen_rc = int(wait_done.stdout.strip().splitlines()[-1])
        gen_logs = _docker(['logs', '--tail', '200', c_generator], check=False)
        (spec.out_dir / 'generator.log').write_text(gen_logs.stdout + gen_logs.stderr, encoding='utf-8')
        if gen_rc != 0:
            raise RuntimeError(f'generator exited with code {gen_rc}; see {spec.out_dir / "generator.log"}')

        # 9. Wait for all runs to finish (up to collection_timeout_s) and verify post-failover invariants.
        collect_cmd = [
            'python', '-m', 'failover_bench.db_ops', 'collect',
            '--db-url', active_db_url,
            '--out-dir', '/run-out',
            '--collection-timeout-s', str(spec.timings.collection_timeout_s),
        ]
        if spec.skip_invariants:
            collect_cmd.append('--skip-invariants')
        collect_timeout = spec.timings.collection_timeout_s + 180.0
        collected = _docker_json(c_admin, *collect_cmd, timeout_s=collect_timeout)
        post_timeline = int(collected['post_timeline'])

        sampler.stop()

        # Capture worker logs for post-run inspection.
        for label, cname in workers:
            wlog = _docker(['logs', '--tail', '400', cname], check=False)
            (spec.out_dir / f'{label}.log').write_text(wlog.stdout + wlog.stderr, encoding='utf-8')

        meta: dict[str, Any] = {
            'run_name': spec.run_name,
            'run_tag': tag,
            'workload': spec.workload.value,
            'scenario': spec.scenario.value,
            'durable_rps': spec.durable_rps,
            'task_rps': spec.task_rps,
            'promotion_delay_s': spec.timings.promotion_delay_s,
            'pre_cut_s': spec.timings.pre_cut_s,
            'rejoin_delay_s': spec.timings.rejoin_delay_s,
            'post_cut_total_s': spec.timings.post_cut_total_s,
            'collection_timeout_s': spec.timings.collection_timeout_s,
            'connect_timeout_s': spec.connect_timeout_s,
            'tcp_user_timeout_s': spec.tcp_user_timeout_s,
            'cpu_layout': {
                'primary': spec.cpu_layout.primary,
                'standby': spec.cpu_layout.standby,
                'workers': list(spec.cpu_layout.workers),
                'generator': spec.cpu_layout.generator,
            },
            'blackhole_backend': blackhole_backend,
            'primary_fenced': primary_fenced,
            'silent_cut_proven': silent_cut_proven,
            'silent_cut_probe': silent_cut_probe,
            'pre_timeline': pre_timeline,
            'post_timeline': post_timeline,
            't_cut_mono': round(t_cut_mono, 6) if t_cut_mono is not None else None,
            't_cut_wall': round(t_cut_wall, 6) if t_cut_wall is not None else None,
            't_promote_start_mono': round(t_promote_start_mono, 6) if t_promote_start_mono is not None else None,
            't_promote_end_mono': round(t_promote_end_mono, 6) if t_promote_end_mono is not None else None,
            't_standby_rejoined_mono': (
                round(t_standby_rejoined_mono, 6) if t_standby_rejoined_mono is not None else None
            ),
            'worker_restarts_by_service': sampler.final_restarts,
            'worker_restart_events': sampler.events,
            'open_durable_at_collect': int(collected['open_durable_at_collect']),
            'open_task_at_collect': int(collected['open_task_at_collect']),
            'pg_clock_skew_s': float(collected['pg_clock_skew_s']),
            'db_facts': collected['db_facts'],
            'invariants_ok': bool(collected['invariants_ok']),
            'invariant_violations': list(collected['invariant_violations']),
        }
        (spec.out_dir / 'meta.json').write_text(
            json.dumps(meta, indent=2, sort_keys=True) + '\n',
            encoding='utf-8',
        )
        return analyze_run_dir(spec.out_dir, measure_warmup_s=spec.measure_warmup_s)
    finally:
        sampler.stop()
        # Disable restart policies before removing workers so Docker never respawns during teardown.
        for _, cname in workers:
            _ = _docker(['update', '--restart=no', cname], timeout_s=15.0, check=False)
        for cname in reversed(created_containers):
            _ = _docker(['container', 'rm', '-f', '-v', cname], timeout_s=30.0, check=False)
        _ = _docker(['network', 'rm', net_name], timeout_s=15.0, check=False)
