"""Minimal pure-stdlib Docker Engine API client over ``/var/run/docker.sock``.

Controls sibling Compose containers (``worker``, ``reaper``, ``postgres``)
without requiring the ``docker`` CLI binary or third-party SDK inside the
runner container.
"""

from __future__ import annotations

import http.client
import json
import os
import socket
import struct
import time
import urllib.parse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, assert_never


class _UnixHTTPConnection(http.client.HTTPConnection):
    """``http.client.HTTPConnection`` bound to a local Unix domain socket."""

    def __init__(self, socket_path: str, timeout: float = 30.0) -> None:
        super().__init__('localhost', timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


@dataclass(frozen=True, slots=True)
class ContainerState:
    container_id: str
    name: str
    hostname: str
    status: str
    running: bool
    paused: bool
    exit_code: int
    pid: int
    started_at: str
    finished_at: str
    restart_count: int = 0


@dataclass(frozen=True, slots=True)
class CpuQuotaInfo:
    """Container CFS CPU quota settings from Docker ``HostConfig``."""

    cpu_period: int
    cpu_quota: int


class ChildProcState(str, Enum):
    """Closed classification of a child process sample from ``/proc/<pid>/status``."""

    RUNNING = 'RUNNING'
    STOPPED_OR_ZOMBIE = 'STOPPED_OR_ZOMBIE'
    GONE = 'GONE'
    NOT_SAMPLED = 'NOT_SAMPLED'
    PROBE_FAILED = 'PROBE_FAILED'


_PROC_STAT_EXIT_CODE_FIELD_INDEX = 49
DOCKER_PROBE_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    http.client.HTTPException,
    RuntimeError,
    TimeoutError,
    json.JSONDecodeError,
)


@dataclass(frozen=True, slots=True)
class ProcStatSample:
    """Closed result of sampling Linux ``/proc/<pid>/stat``.

    Unlike :func:`classify_proc_state_sample`, this distinguishes stopped
    (``T``/``t`` -> ``STOPPED_OR_ZOMBIE``) from terminated/zombie
    (``Z``/``X``/``x`` or absent ``/proc/<pid>/stat`` -> ``GONE``) and decodes
    Linux field 52 (``waitpid(2)`` exit status) when present on a zombie/dead
    entry so run-lease exits can be attributed to exit code 83.
    """

    state: ChildProcState
    raw_code: str | None = None
    exit_code: int | None = None
    term_signal: int | None = None


def parse_proc_stat_sample(rc: int, stdout: str) -> ProcStatSample:
    """Parse ``/proc/<pid>/stat`` probe ``(rc, stdout)`` into a closed ``ProcStatSample``. Pure."""
    if rc != 0:
        return ProcStatSample(state=ChildProcState.PROBE_FAILED)
    text = stdout.strip()
    if not text or text == 'GONE':
        return ProcStatSample(state=ChildProcState.GONE)
    if ')' not in text:
        return ProcStatSample(state=ChildProcState.PROBE_FAILED)
    fields = text.rsplit(')', 1)[1].split()
    if not fields:
        return ProcStatSample(state=ChildProcState.PROBE_FAILED)
    raw_code = fields[0]
    if len(raw_code) != 1 or not raw_code.isalpha():
        return ProcStatSample(state=ChildProcState.PROBE_FAILED)
    if raw_code in ('Z', 'X', 'x'):
        exit_code: int | None = None
        term_signal: int | None = None
        if len(fields) > _PROC_STAT_EXIT_CODE_FIELD_INDEX:
            try:
                raw_wait = int(fields[_PROC_STAT_EXIT_CODE_FIELD_INDEX])
            except ValueError:
                raw_wait = None
            if raw_wait is not None:
                sig = raw_wait & 0x7F
                if sig == 0:
                    exit_code = (raw_wait >> 8) & 0xFF
                elif sig != 0x7F:
                    term_signal = sig
        return ProcStatSample(
            state=ChildProcState.GONE,
            raw_code=raw_code,
            exit_code=exit_code,
            term_signal=term_signal,
        )
    if raw_code in ('T', 't'):
        return ProcStatSample(state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code=raw_code)
    return ProcStatSample(state=ChildProcState.RUNNING, raw_code=raw_code)


def classify_proc_state_sample(rc: int, stdout: str) -> ChildProcState:
    """Classify ``proc_state`` shell probe ``(rc, stdout)`` into a closed ``ChildProcState``. Pure."""
    if rc != 0:
        return ChildProcState.PROBE_FAILED
    val = stdout.strip()
    if not val or val == 'GONE':
        return ChildProcState.GONE
    if val in ('Z', 'T', 't', 'X', 'x'):
        return ChildProcState.STOPPED_OR_ZOMBIE
    return ChildProcState.RUNNING


def is_child_running(state: ChildProcState) -> bool:
    """Return True only when a sampled child process state is ``RUNNING``. Pure."""
    match state:
        case ChildProcState.RUNNING:
            return True
        case ChildProcState.STOPPED_OR_ZOMBIE:
            return False
        case ChildProcState.GONE:
            return False
        case ChildProcState.NOT_SAMPLED:
            return False
        case ChildProcState.PROBE_FAILED:
            return False
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class CgroupCpuStat:
    """Linux cgroup CPU throttling counters (cgroup v2 ``cpu.stat`` or v1 fallback)."""

    nr_periods: int
    nr_throttled: int
    throttled_usec: int


def parse_cgroup_cpu_stat(content: str) -> CgroupCpuStat:
    """Parse Linux cgroup v2 or v1 ``cpu.stat`` content into counters. Pure."""
    values: dict[str, int] = {}
    for line in content.splitlines():
        parts = line.split()
        if len(parts) != 2:
            continue
        key, raw_val = parts[0], parts[1]
        if raw_val.isdigit():
            values[key] = int(raw_val)
    throttled_usec = values.get('throttled_usec')
    if throttled_usec is None and 'throttled_time' in values:
        # cgroup v1 reports throttled_time in nanoseconds.
        throttled_usec = values['throttled_time'] // 1_000
    return CgroupCpuStat(
        nr_periods=values.get('nr_periods', 0),
        nr_throttled=values.get('nr_throttled', 0),
        throttled_usec=throttled_usec or 0,
    )


@dataclass(frozen=True, slots=True)
class ContainerMemoryLimits:
    """Docker ``HostConfig`` memory/swap limits and ``State.OOMKilled`` flag."""

    memory_bytes: int
    memory_swap_bytes: int
    oom_killed: bool


@dataclass(frozen=True, slots=True)
class CgroupMemorySnapshot:
    """Linux cgroup v2 memory limits and kernel OOM counters."""

    memory_max_bytes: int | None
    swap_max_bytes: int | None
    oom_group: int | None
    memory_current_bytes: int | None
    oom_events: int
    oom_kill_events: int
    oom_group_kill_events: int


@dataclass(frozen=True, slots=True)
class CgroupV2Absent:
    """Typed outcome when Linux cgroup v2 ``memory.events`` is absent (e.g., cgroup v1 host)."""

    reason: str


type CgroupMemoryRead = CgroupMemorySnapshot | CgroupV2Absent


def _parse_cgroup_limit_int(raw: str | None) -> int | None:
    if raw is None:
        return None
    val = raw.strip()
    if not val or val == 'max':
        return None
    if val.isdigit():
        return int(val)
    return None


def parse_cgroup_memory_snapshot(content: str) -> CgroupMemoryRead:
    """Parse structured Linux cgroup v2 memory limits and ``memory.events`` output. Pure.

    Returns ``CgroupV2Absent`` when the ``---EVENTS---`` section or required ``oom_kill``
    counter is missing (for example a cgroup v1 host or empty ``memory.events``).
    """
    scalars: dict[str, str] = {}
    events: dict[str, int] = {}
    in_events = False
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line == '---EVENTS---':
            in_events = True
            continue
        if in_events:
            parts = line.split()
            if len(parts) == 2 and parts[1].isdigit():
                events[parts[0]] = int(parts[1])
        elif '=' in line:
            key, val = line.split('=', 1)
            scalars[key.strip()] = val.strip()
    if not in_events or 'oom_kill' not in events:
        return CgroupV2Absent(
            reason='cgroup v2 memory.events missing required oom_kill counter',
        )
    return CgroupMemorySnapshot(
        memory_max_bytes=_parse_cgroup_limit_int(scalars.get('memory.max')),
        swap_max_bytes=_parse_cgroup_limit_int(scalars.get('memory.swap.max')),
        oom_group=_parse_cgroup_limit_int(scalars.get('memory.oom.group')),
        memory_current_bytes=_parse_cgroup_limit_int(scalars.get('memory.current')),
        oom_events=events.get('oom', 0),
        oom_kill_events=events['oom_kill'],
        oom_group_kill_events=events.get('oom_group_kill', 0),
    )


class DockerCtl:
    """Docker Engine Unix-socket controller scoped to one Compose project."""

    def __init__(
        self,
        *,
        socket_path: str = '/var/run/docker.sock',
        project: str | None = None,
        host_cgroup_root: str = '/host-cgroup',
    ) -> None:
        self._socket_path = socket_path
        self._host_cgroup_root = Path(host_cgroup_root)
        self._api_prefix = self._discover_api_prefix()
        self._project = project or self._discover_compose_project()

    @property
    def project(self) -> str:
        return self._project

    def _raw_request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> tuple[int, bytes]:
        conn = _UnixHTTPConnection(self._socket_path, timeout=timeout)
        try:
            headers: dict[str, str] = {}
            payload: bytes | None = None
            if body is not None:
                payload = json.dumps(body).encode('utf-8')
                headers['Content-Type'] = 'application/json'
            conn.request(method, path, body=payload, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, data
        finally:
            conn.close()

    def _discover_api_prefix(self) -> str:
        status, data = self._raw_request('GET', '/version', timeout=10.0)
        if status == 200:
            info = json.loads(data.decode('utf-8'))
            api_version = info.get('ApiVersion')
            if isinstance(api_version, str) and api_version:
                return f'/v{api_version}'
        return ''

    def _discover_compose_project(self) -> str:
        env_project = os.environ.get('FAULT_COMPOSE_PROJECT', '').strip()
        if env_project:
            return env_project
        hostname = socket.gethostname()
        status, data = self._raw_request('GET', f'{self._api_prefix}/containers/{hostname}/json')
        if status == 200:
            info = json.loads(data.decode('utf-8'))
            labels = info.get('Config', {}).get('Labels', {}) or {}
            project = labels.get('com.docker.compose.project')
            if isinstance(project, str) and project:
                return project
        raise RuntimeError(
            'Could not determine Docker Compose project name; set FAULT_COMPOSE_PROJECT'
        )

    def _request_json(
        self,
        method: str,
        endpoint: str,
        *,
        body: dict[str, Any] | None = None,
        allowed_statuses: tuple[int, ...] = (200,),
        timeout: float = 30.0,
    ) -> Any:
        status, data = self._raw_request(
            method,
            f'{self._api_prefix}{endpoint}',
            body=body,
            timeout=timeout,
        )
        if status not in allowed_statuses:
            detail = data.decode('utf-8', errors='replace')
            raise RuntimeError(
                f'Docker API {method} {endpoint} returned HTTP {status}: {detail}'
            )
        if not data:
            return None
        return json.loads(data.decode('utf-8'))

    def has_service(self, service: str) -> bool:
        """Return whether a container exists for Compose ``service`` in this project."""
        filters = json.dumps(
            {
                'label': [
                    f'com.docker.compose.project={self._project}',
                    f'com.docker.compose.service={service}',
                ]
            }
        )
        qs = urllib.parse.urlencode({'all': '1', 'filters': filters})
        containers = self._request_json('GET', f'/containers/json?{qs}')
        return bool(containers)

    def find_service(self, service: str) -> str:
        """Return the container ID for Compose service ``service`` in this project."""
        filters = json.dumps(
            {
                'label': [
                    f'com.docker.compose.project={self._project}',
                    f'com.docker.compose.service={service}',
                ]
            }
        )
        qs = urllib.parse.urlencode({'all': '1', 'filters': filters})
        containers = self._request_json('GET', f'/containers/json?{qs}')
        if not containers:
            raise RuntimeError(
                f'No container found for service={service!r} in project={self._project!r}'
            )
        # Prefer a non-oneoff container if multiple exist.
        containers.sort(
            key=lambda c: (
                c.get('Labels', {}).get('com.docker.compose.oneoff', 'False') == 'True',
                c.get('Created', 0),
            )
        )
        return str(containers[0]['Id'])

    def inspect(self, service: str) -> ContainerState:
        cid = self.find_service(service)
        info = self._request_json('GET', f'/containers/{cid}/json')
        state = info.get('State', {})
        config = info.get('Config', {})
        return ContainerState(
            container_id=cid,
            name=str(info.get('Name', '')).lstrip('/'),
            hostname=str(config.get('Hostname', cid[:12])),
            status=str(state.get('Status', '')),
            running=bool(state.get('Running', False)),
            paused=bool(state.get('Paused', False)),
            exit_code=int(state.get('ExitCode', 0)),
            pid=int(state.get('Pid', 0)),
            started_at=str(state.get('StartedAt', '')),
            finished_at=str(state.get('FinishedAt', '')),
            restart_count=int(info.get('RestartCount', 0)),
        )

    def service_ip_addresses(self, service: str) -> frozenset[str]:
        """The IP addresses of ``service`` on its Docker networks (``NetworkSettings.Networks``).
        Empty when the container has no network address."""
        cid = self.find_service(service)
        info = self._request_json('GET', f'/containers/{cid}/json')
        networks = info.get('NetworkSettings', {}).get('Networks') or {}
        return frozenset(
            str(network['IPAddress'])
            for network in networks.values()
            if isinstance(network, dict) and network.get('IPAddress')
        )

    def container_env(self, service: str) -> dict[str, str]:
        """Return the ``Config.Env`` mapping for ``service``."""
        cid = self.find_service(service)
        info = self._request_json('GET', f'/containers/{cid}/json')
        raw_env = info.get('Config', {}).get('Env') or []
        parsed: dict[str, str] = {}
        for item in raw_env:
            if not isinstance(item, str) or '=' not in item:
                continue
            key, _, value = item.partition('=')
            parsed[key] = value
        return parsed

    def start(self, service: str) -> None:
        cid = self.find_service(service)
        self._request_json('POST', f'/containers/{cid}/start', allowed_statuses=(204, 304))

    def stop(self, service: str, *, timeout_s: int = 10) -> None:
        cid = self.find_service(service)
        state = self.inspect(service)
        if state.paused:
            self.unpause(service)
        self._request_json(
            'POST',
            f'/containers/{cid}/stop?t={timeout_s}',
            allowed_statuses=(204, 304),
            timeout=float(timeout_s) + 15.0,
        )

    def kill(
        self,
        service: str,
        *,
        signal_name: str = 'SIGKILL',
        allow_not_running: bool = False,
    ) -> None:
        cid = self.find_service(service)
        qs = urllib.parse.urlencode({'signal': signal_name})
        allowed = (204, 409) if allow_not_running else (204,)
        self._request_json(
            'POST',
            f'/containers/{cid}/kill?{qs}',
            allowed_statuses=allowed,
        )

    def pause(self, service: str) -> None:
        cid = self.find_service(service)
        self._request_json('POST', f'/containers/{cid}/pause', allowed_statuses=(204,))

    def unpause(self, service: str) -> None:
        cid = self.find_service(service)
        self._request_json('POST', f'/containers/{cid}/unpause', allowed_statuses=(204,))

    def restart(self, service: str, *, timeout_s: int = 3) -> None:
        cid = self.find_service(service)
        state = self.inspect(service)
        if state.paused:
            self.unpause(service)
        self._request_json(
            'POST',
            f'/containers/{cid}/restart?t={timeout_s}',
            allowed_statuses=(204,),
            timeout=float(timeout_s) + 25.0,
        )

    def ensure_stopped(self, service: str) -> None:
        state = self.inspect(service)
        if state.paused:
            self.unpause(service)
        if state.running:
            self.stop(service, timeout_s=5)

    def ensure_running_fresh(self, service: str) -> None:
        """Stop ``service`` if running/paused, then start it cleanly."""
        self.ensure_stopped(service)
        self.start(service)

    def wait_exit(self, service: str, *, timeout_s: float, poll_s: float = 0.2) -> ContainerState | None:
        """Wait until ``service`` is no longer running; returns ``None`` on timeout."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            state = self.inspect(service)
            if not state.running:
                return state
            time.sleep(poll_s)
        state = self.inspect(service)
        return None if state.running else state

    def diagnostic_logs(
        self,
        service: str,
        *,
        tail: int | str = 300,
        since: int | None = None,
        timestamps: bool = False,
    ) -> str:
        """Fetch container logs for failure-artifact capture only (never for verdicts)."""
        """Fetch stdout+stderr logs for ``service``, demultiplexing Docker frames.

        ``timestamps`` prefixes each line with its RFC 3339 time, as ``docker logs -t``.
        """
        cid = self.find_service(service)
        params: dict[str, str] = {'stdout': '1', 'stderr': '1', 'tail': str(tail)}
        if since is not None:
            params['since'] = str(since)
        if timestamps:
            params['timestamps'] = '1'
        qs = urllib.parse.urlencode(params)
        status, raw = self._raw_request(
            'GET',
            f'{self._api_prefix}/containers/{cid}/logs?{qs}',
            timeout=15.0,
        )
        if status != 200:
            return f'<failed to fetch logs: HTTP {status}>'
        return _demux_docker_logs(raw)

    def exec_run(
        self,
        service: str,
        cmd: list[str],
        *,
        timeout: float = 15.0,
    ) -> tuple[int, str]:
        """Run a short command inside a running ``service`` container via Docker Exec API."""
        exit_code, stdout, stderr = self.exec_run_split(service, cmd, timeout=timeout)
        return exit_code, stdout + stderr

    def exec_run_split(
        self,
        service: str,
        cmd: list[str],
        *,
        timeout: float = 30.0,
        env: Mapping[str, str] | None = None,
    ) -> tuple[int, str, str]:
        """Run ``cmd`` inside ``service`` and return ``(exit_code, stdout, stderr)``."""
        cid = self.find_service(service)
        exec_body: dict[str, Any] = {
            'AttachStdout': True,
            'AttachStderr': True,
            'Tty': False,
            'Cmd': cmd,
        }
        if env:
            exec_body['Env'] = [f'{k}={v}' for k, v in env.items()]
        created = self._request_json(
            'POST',
            f'/containers/{cid}/exec',
            body=exec_body,
            allowed_statuses=(201,),
            timeout=timeout,
        )
        exec_id = str(created['Id'])
        status, raw = self._raw_request(
            'POST',
            f'{self._api_prefix}/exec/{exec_id}/start',
            body={'Detach': False, 'Tty': False},
            timeout=timeout,
        )
        if status != 200:
            detail = raw.decode('utf-8', errors='replace')
            raise RuntimeError(f'Docker exec start {exec_id} failed HTTP {status}: {detail}')
        stdout, stderr = _demux_docker_streams(raw)
        inspected = self._request_json(
            'GET',
            f'/exec/{exec_id}/json',
            allowed_statuses=(200,),
            timeout=timeout,
        )
        exit_code = int(inspected.get('ExitCode', 0))
        return exit_code, stdout, stderr

    def signal_pid(self, service: str, pid: int, signal_name: str) -> None:
        """Send a POSIX signal (e.g. ``SIGSTOP``, ``SIGCONT``) to one PID inside ``service``."""
        sig = signal_name[3:] if signal_name.startswith('SIG') else signal_name
        rc, out = self.exec_run(
            service,
            ['/bin/sh', '-c', 'kill -s "$1" "$2"', '--', sig, str(pid)],
        )
        if rc != 0:
            raise RuntimeError(
                f'Failed to send {signal_name} to pid {pid} in {service!r} (rc={rc}): {out}'
            )

    def proc_state(self, service: str, pid: int) -> str | None:
        """Read the Linux ``/proc/<pid>/status`` State code (e.g. 'R', 'S', 'T', 'Z') or None."""
        script = (
            'p="/proc/$1/status"; '
            'if [ ! -f "$p" ]; then echo GONE; exit 0; fi; '
            'while IFS= read -r line; do '
            'case "$line" in State:*) set -- $line; echo "$2"; exit 0;; esac; '
            'done < "$p"; echo GONE'
        )
        rc, out = self.exec_run(
            service,
            ['/bin/sh', '-c', script, '--', str(pid)],
        )
        if rc != 0:
            return None
        val = out.strip()
        return None if (not val or val == 'GONE') else val

    def sample_proc_state(self, service: str, pid: int) -> ChildProcState:
        """Sample ``/proc/<pid>/status`` and distinguish gone from probe failure."""
        script = (
            'p="/proc/$1/status"; '
            'if [ ! -f "$p" ]; then echo GONE; exit 0; fi; '
            'while IFS= read -r line; do '
            'case "$line" in State:*) set -- $line; echo "$2"; exit 0;; esac; '
            'done < "$p"; echo GONE'
        )
        try:
            rc, out = self.exec_run(
                service,
                ['/bin/sh', '-c', script, '--', str(pid)],
            )
        except DOCKER_PROBE_ERRORS:
            return ChildProcState.PROBE_FAILED
        return classify_proc_state_sample(rc, out)

    def sample_proc_stat(self, service: str, pid: int) -> ProcStatSample:
        """Sample ``/proc/<pid>/stat``, distinguishing stopped, gone/zombie (+ exit code), and probe failure."""
        script = (
            'p="/proc/$1/stat"; '
            'if [ ! -e "$p" ]; then echo GONE; exit 0; fi; '
            'out=$(cat "$p" 2>/dev/null) || { '
            'if [ ! -e "$p" ]; then echo GONE; exit 0; else exit 2; fi; }; '
            'printf "%s\\n" "$out"'
        )
        try:
            rc, out = self.exec_run(
                service,
                ['/bin/sh', '-c', script, '--', str(pid)],
            )
        except DOCKER_PROBE_ERRORS:
            return ProcStatSample(state=ChildProcState.PROBE_FAILED)
        return parse_proc_stat_sample(rc, out)

    def inspect_cpu_quota(self, service: str) -> CpuQuotaInfo:
        """Return ``HostConfig.CpuPeriod`` and ``HostConfig.CpuQuota`` for ``service``."""
        cid = self.find_service(service)
        info = self._request_json('GET', f'/containers/{cid}/json')
        host_cfg = info.get('HostConfig') or {}
        return CpuQuotaInfo(
            cpu_period=int(host_cfg.get('CpuPeriod', 0) or 0),
            cpu_quota=int(host_cfg.get('CpuQuota', 0) or 0),
        )

    def update_cpu_quota(
        self,
        service: str,
        *,
        cpu_period: int,
        cpu_quota: int,
    ) -> CpuQuotaInfo:
        """Update container CFS CPU period/quota via Docker Engine API and verify."""
        cid = self.find_service(service)
        self._request_json(
            'POST',
            f'/containers/{cid}/update',
            body={'CpuPeriod': int(cpu_period), 'CpuQuota': int(cpu_quota)},
            allowed_statuses=(200,),
        )
        return self.inspect_cpu_quota(service)

    def reset_cpu_quota(self, service: str) -> CpuQuotaInfo:
        """Remove any CFS CPU quota on ``service`` (Docker Engine uses ``CpuQuota=-1``)."""
        cid = self.find_service(service)
        self._request_json(
            'POST',
            f'/containers/{cid}/update',
            body={'CpuQuota': -1},
            allowed_statuses=(200,),
        )
        return self.inspect_cpu_quota(service)

    def read_cgroup_cpu_stat(self, service: str) -> CgroupCpuStat:
        """Read cgroup v2 (or v1 fallback) ``cpu.stat`` inside a running container."""
        script = (
            'if [ -f /sys/fs/cgroup/cpu.stat ]; then cat /sys/fs/cgroup/cpu.stat; '
            'elif [ -f /sys/fs/cgroup/cpu/cpu.stat ]; then cat /sys/fs/cgroup/cpu/cpu.stat; '
            'else exit 1; fi'
        )
        rc, out = self.exec_run(service, ['/bin/sh', '-c', script])
        if rc != 0:
            raise RuntimeError(f'Failed to read cgroup cpu.stat in {service!r} (rc={rc}): {out}')
        return parse_cgroup_cpu_stat(out)

    def inspect_memory_limits(self, service: str) -> ContainerMemoryLimits:
        """Return ``HostConfig.Memory``, ``HostConfig.MemorySwap``, and ``State.OOMKilled``."""
        cid = self.find_service(service)
        info = self._request_json('GET', f'/containers/{cid}/json')
        host_cfg = info.get('HostConfig') or {}
        state = info.get('State') or {}
        return ContainerMemoryLimits(
            memory_bytes=int(host_cfg.get('Memory', 0) or 0),
            memory_swap_bytes=int(host_cfg.get('MemorySwap', 0) or 0),
            oom_killed=bool(state.get('OOMKilled', False)),
        )

    def update_memory_limit(self, service: str, *, memory_bytes: int) -> ContainerMemoryLimits:
        """Set ``HostConfig.Memory`` and ``MemorySwap`` (no swap) of ``service``; return the limits read back."""
        cid = self.find_service(service)
        self._request_json(
            'POST',
            f'/containers/{cid}/update',
            body={'Memory': int(memory_bytes), 'MemorySwap': int(memory_bytes)},
            allowed_statuses=(200,),
        )
        return self.inspect_memory_limits(service)

    def read_cgroup_memory(self, service: str) -> CgroupMemoryRead:
        """Read cgroup v2 memory limits and kernel OOM counters of ``service`` from the host cgroup tree.

        No process starts inside the container: at its memory limit, the start of one made the kernel kill a second
        process. Returns ``CgroupV2Absent`` (never raises) when the host tree holds no ``memory.events`` for the
        container: cgroup v1, another cgroup driver, or a stopped container.
        """
        cid = self.find_service(service)
        # The folder of a container: with the systemd cgroup driver, then with the cgroupfs driver.
        folders = (self._host_cgroup_root / 'system.slice' / f'docker-{cid}.scope', self._host_cgroup_root / 'docker' / cid)
        for folder in folders:
            try:
                events = (folder / 'memory.events').read_text(encoding='utf-8')
                scalars = ''.join(
                    f"{name}={(folder / name).read_text(encoding='utf-8').strip()}\n"
                    for name in ('memory.max', 'memory.swap.max', 'memory.oom.group', 'memory.current')
                )
            except OSError:
                continue
            return parse_cgroup_memory_snapshot(f'{scalars}---EVENTS---\n{events}')
        return CgroupV2Absent(
            reason=f'no memory.events of {service!r} below {self._host_cgroup_root} (cgroup v1 or a stopped container)',
        )

    def list_running_services(self) -> tuple[str, ...]:
        """Return sorted Compose service names currently in ``running`` state in this project."""
        filters = json.dumps(
            {
                'label': [f'com.docker.compose.project={self._project}'],
                'status': ['running'],
            }
        )
        qs = urllib.parse.urlencode({'filters': filters})
        containers = self._request_json('GET', f'/containers/json?{qs}')
        services: set[str] = set()
        for entry in containers:
            labels = entry.get('Labels') or {}
            svc = labels.get('com.docker.compose.service')
            if isinstance(svc, str) and svc:
                services.add(svc)
        return tuple(sorted(services))

    def find_network_info(self, network: str = 'fault_net') -> tuple[str, str]:
        """Return ``(network_id, network_name)`` for Compose ``network`` in this project."""
        filters = json.dumps(
            {
                'label': [
                    f'com.docker.compose.project={self._project}',
                    f'com.docker.compose.network={network}',
                ]
            }
        )
        qs = urllib.parse.urlencode({'filters': filters})
        networks = self._request_json('GET', f'/networks?{qs}')
        if not networks:
            raise RuntimeError(
                f'No Docker network found for network={network!r} in project={self._project!r}'
            )
        entry = networks[0]
        return str(entry['Id']), str(entry.get('Name', ''))

    def find_network(self, network: str = 'fault_net') -> str:
        """Return the Docker network ID for Compose ``network`` in this project."""
        net_id, _ = self.find_network_info(network)
        return net_id

    def _container_network_refs(self, service: str) -> tuple[set[str], set[str]]:
        """Return ``(network_ids, network_names)`` attached to ``service`` (running or stopped)."""
        cid = self.find_service(service)
        info = self._request_json('GET', f'/containers/{cid}/json')
        nets = (info.get('NetworkSettings') or {}).get('Networks') or {}
        ids: set[str] = set()
        names: set[str] = set()
        for net_name, entry in nets.items():
            if net_name:
                names.add(str(net_name))
            if isinstance(entry, dict):
                net_id = str(entry.get('NetworkID', '')).strip()
                if net_id:
                    ids.add(net_id)
        return ids, names

    def container_network_ids(self, service: str) -> set[str]:
        """Return the set of Docker network IDs currently attached to ``service``."""
        ids, _ = self._container_network_refs(service)
        return ids

    def is_connected_to_network(
        self,
        service: str,
        network_id: str,
        *,
        network_name: str | None = None,
    ) -> bool:
        """Return whether ``service`` is attached to ``network_id`` (running or stopped).

        Docker populates ``NetworkID`` only while a container is running; for a
        stopped container attached to a network, ``NetworkSettings.Networks``
        holds the network name key with ``NetworkID == ''``. Passing
        ``network_name`` (from :meth:`find_network_info`) verifies attachment in
        both states.
        """
        ids, names = self._container_network_refs(service)
        if network_id in ids:
            return True
        return bool(network_name and network_name in names)

    def disconnect_network(
        self,
        service: str,
        *,
        network: str = 'fault_net',
        force: bool = False,
    ) -> str:
        """Disconnect ``service`` from Compose ``network`` (returning the network ID)."""
        net_id = self.find_network(network)
        cid = self.find_service(service)
        self._request_json(
            'POST',
            f'/networks/{net_id}/disconnect',
            body={'Container': cid, 'Force': force},
            allowed_statuses=(200,),
        )
        return net_id

    def connect_network(
        self,
        service: str,
        *,
        network: str = 'fault_net',
        aliases: Sequence[str] | None = None,
    ) -> str:
        """Connect ``service`` to Compose ``network`` if not already connected.

        Restores ``aliases`` (defaulting to ``[service]`` only, not arbitrary
        Compose-assigned secondary aliases or static IP addresses).
        """
        net_id, net_name = self.find_network_info(network)
        if self.is_connected_to_network(service, net_id, network_name=net_name):
            return net_id
        cid = self.find_service(service)
        endpoint_aliases = list(aliases) if aliases is not None else [service]
        self._request_json(
            'POST',
            f'/networks/{net_id}/connect',
            body={
                'Container': cid,
                'EndpointConfig': {'Aliases': endpoint_aliases},
            },
            allowed_statuses=(200,),
        )
        return net_id

    def ensure_connected_to_network(
        self,
        service: str,
        *,
        network: str = 'fault_net',
    ) -> bool:
        """Reconnect ``service`` to ``network`` if detached; returns ``True`` if reconnected."""
        net_id, net_name = self.find_network_info(network)
        if self.is_connected_to_network(service, net_id, network_name=net_name):
            return False
        self.connect_network(service, network=network)
        return True


def _demux_docker_streams(raw: bytes) -> tuple[str, str]:
    """Demultiplex Docker non-TTY multiplexed frames into ``(stdout, stderr)``."""
    if not raw:
        return ('', '')
    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []
    pos = 0
    total = len(raw)
    while pos + 8 <= total:
        stream_type = raw[pos]
        if stream_type not in (0, 1, 2) or raw[pos + 1 : pos + 4] != b'\x00\x00\x00':
            # Fallback: plain unframed stream
            return (raw.decode('utf-8', errors='replace'), '')
        size = struct.unpack('>I', raw[pos + 4 : pos + 8])[0]
        pos += 8
        chunk = raw[pos : min(pos + size, total)]
        if stream_type == 2:
            stderr_chunks.append(chunk)
        else:
            stdout_chunks.append(chunk)
        if pos + size > total:
            break
        pos += size
    return (
        b''.join(stdout_chunks).decode('utf-8', errors='replace'),
        b''.join(stderr_chunks).decode('utf-8', errors='replace'),
    )


def _demux_docker_logs(raw: bytes) -> str:
    """Demultiplex Docker non-TTY multiplexed log stream (8-byte frame headers)."""
    if not raw:
        return ''
    out: list[bytes] = []
    pos = 0
    total = len(raw)
    while pos + 8 <= total:
        stream_type = raw[pos]
        if stream_type not in (0, 1, 2) or raw[pos + 1 : pos + 4] != b'\x00\x00\x00':
            # Fallback: plain unframed stream
            return raw.decode('utf-8', errors='replace')
        size = struct.unpack('>I', raw[pos + 4 : pos + 8])[0]
        pos += 8
        if pos + size > total:
            out.append(raw[pos:])
            break
        out.append(raw[pos : pos + size])
        pos += size
    return b''.join(out).decode('utf-8', errors='replace')
