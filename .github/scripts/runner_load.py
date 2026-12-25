"""Writes one line of the load of this machine each 10 s, until it is stopped (a probe; it is not part of the tests).

CPU in percent of all cores: user (with nice), system, idle, iowait, steal. Then the share of the PostgreSQL processes and of
the test processes, the load average, and the memory available.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

PERIOD_SECONDS = 10.0


def cpu() -> list[int]:
    return [int(field) for field in Path('/proc/stat').read_text().splitlines()[0].split()[1:9]]


def ticks_by_kind() -> dict[str, dict[int, int]]:
    """The CPU ticks of each living process, by kind."""
    found: dict[str, dict[int, int]] = {'postgres': {}, 'tests': {}}
    for entry in os.listdir('/proc'):
        if not entry.isdigit():
            continue
        try:
            name, _, rest = Path(f'/proc/{entry}/stat').read_text().partition('(')[2].rpartition(')')
        except OSError:
            continue  # it ended meanwhile
        fields = rest.split()
        kind = 'postgres' if name.startswith('postgres') else 'tests' if name.startswith('horsies') else None
        if kind is not None:
            found[kind][int(entry)] = int(fields[11]) + int(fields[12])
    return found


def main() -> None:
    began = time.monotonic()
    before, kinds_before = cpu(), ticks_by_kind()
    while True:
        time.sleep(PERIOD_SECONDS)
        now, kinds = cpu(), ticks_by_kind()
        spent = [new - old for new, old in zip(now, before, strict=True)]
        total = sum(spent) or 1
        user, nice, system, idle, iowait, irq, softirq, steal = (100 * value / total for value in spent)
        # A process that ended inside the period is missing here, so these two shares are lower bounds.
        shares = {
            kind: 100 * sum(ticks - kinds_before[kind].get(pid, 0) for pid, ticks in living.items()) / total
            for kind, living in kinds.items()
        }
        load = ' '.join(Path('/proc/loadavg').read_text().split()[:4])
        available = next(int(line.split()[1]) // 1024 for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemAvailable'))
        print(
            f'LOAD {time.monotonic() - began:5.0f} s  user {user + nice:3.0f}  system {system + irq + softirq:3.0f}  idle {idle:3.0f}  iowait {iowait:3.0f}  '
            f'steal {steal:3.0f}  postgres {shares["postgres"]:3.0f}  tests {shares["tests"]:3.0f}  load {load}  available {available} MiB',
            flush=True,
        )
        before, kinds_before = now, kinds


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
