#!/usr/bin/env python3
"""Run the live scenarios of one client: each file in a process of its own, several at the same time.

    scripts/run_scenarios.py python|typescript|typescript-live|rust [--part K/N] [--at-once M] [--logs FOLDER]

`typescript-live` runs the live files of the TypeScript client beside its scenarios (clients/typescript/tests/e2e).

A scenario waits for most of its time (a lease, a beat, the start of a worker) and has a database of its own, so files can
run beside each other. The list of files comes from the folder of the scenarios. `--part K/N` takes the K-th of N parts that
take about the same time by scenario_seconds.json, and N parts run each file once. The exit code is 1 when a file failed, passed its time limit or passed no test, and
also when the part holds no file.

Needs: PERENNIAL_TEST_DATABASE_URL; the built client (Python: the installed extension; TypeScript: the addon of
PERENNIAL_NATIVE_ADDON_PATH; Rust: this script builds the test programs of the part).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import json
import os
import pathlib
import re
import signal
import statistics
import subprocess
import sys
import time
from typing import Literal, get_args

Client = Literal['python', 'typescript', 'typescript-live', 'rust']
ROOT = pathlib.Path(__file__).resolve().parent.parent
RUST_MANIFEST = ROOT / 'clients/rust/tests/e2e/Cargo.toml'
FILE_SECONDS_MOST = 1_800
"""The longest run of one file. The longest file took 421 s with six files at a time on a 16-core host; a file that needs
this long hangs."""
FILES_AT_ONCE = 2
"""Engine tuning, for a runner with four cores. A scenario checks times (a beat, a deadline, a cancel grace) and starts several
worker processes. With four files at a time six of 362 files missed a time; 16 cores held six files at a time. A higher number
ends the suite sooner and starves the workers; it changes no rule of a scenario."""
TIMED_OUT = 124
"""The exit code that the output shows for a file that was stopped, as the program `timeout` gives it."""
NO_TEST_PASSED = 125
"""The exit code that the output shows for a file whose program ended well and passed no test: `bun test` and `cargo test`
end with 0 when a file holds none. No program of a suite ends with this code."""
PASSED = re.compile(
    r'^(?:test result: ok\. (\d+) passed;| (\d+) pass$|(?:=+ )?(?:\d+ \w+, )*(\d+) passed(?:, \d+ \w+)* in \d)', re.MULTILINE
)
"""The count of the passed tests, one group for each program: `test result: ok. 3 passed; ...` (Rust), ` 3 pass` (Bun), and
`3 passed in 2.51s` (pytest; without `-q` the line stands between `=` characters)."""
TAIL_LINES = 80
"""The lines of the log of a red file that the output shows; the whole log is in the folder of the logs."""
TYPESCRIPT_LIVE_ELSEWHERE = frozenset({'pooler_smoke_live', 'spec_programs_live'})
"""Live files that need more than a server and the addon: a pooler, or a preload module. Jobs of their own run them."""


@dataclasses.dataclass(frozen=True)
class ScenarioFile:
    name: str
    command: tuple[str, ...]
    folder: pathlib.Path


@dataclasses.dataclass(frozen=True)
class Ended:
    file: ScenarioFile
    exit_code: int
    seconds: float
    log: pathlib.Path


@dataclasses.dataclass(frozen=True)
class Part:
    """Part `number` of `count` parts. `number` begins at 1."""

    number: int
    count: int

    def of(self, names: list[str], seconds: dict[str, float]) -> list[str]:
        """The names of this part, the longest first. The longest name that is left goes to the part with the least time, so each
        name is in one part, and every part computes the same division. A name with no time counts as the median of the others: a
        new file needs no entry, and a wrong time only makes the parts uneven."""
        known = [seconds[name] for name in names if name in seconds]
        unknown = statistics.median(known) if known else 1.0
        times = {name: seconds.get(name, unknown) for name in names}
        parts: list[list[str]] = [[] for _ in range(self.count)]
        for name in sorted(names, key=lambda name: (-times[name], name)):
            min(parts, key=lambda part: sum(times[one] for one in part)).append(name)
        return parts[self.number - 1]


def seconds_of(client: Client) -> dict[str, float]:
    """How long each file of `client` took in a run on a GitHub runner, as scenario_seconds.json holds it."""
    return json.loads((ROOT / 'scripts/scenario_seconds.json').read_text(encoding='utf-8')).get(client, {})


def python_files() -> list[ScenarioFile]:
    folder = ROOT / 'clients/python'
    pytest = ('uv', 'run', '--no-sync', 'pytest', '-q', '--tb=short', '-p', 'no:cacheprovider')
    found = sorted((folder / 'tests/e2e/scenarios').glob('test_*.py'))
    return [ScenarioFile(file.stem, (*pytest, str(file.relative_to(folder))), folder) for file in found]


def bun_files(tests: str, elsewhere: frozenset[str]) -> list[ScenarioFile]:
    """One entry for each test file directly in the folder `tests` of the TypeScript client, without `elsewhere`."""
    folder = ROOT / 'clients/typescript'
    limit = str(FILE_SECONDS_MOST * 1_000)
    names = {file.name.removesuffix('.test.ts'): file for file in sorted((folder / tests).glob('*.test.ts'))}
    return [
        ScenarioFile(name, ('bun', 'test', f'./{file.relative_to(folder)}', '--timeout', limit), folder)
        for name, file in names.items()
        if name not in elsewhere
    ]


def typescript_files() -> list[ScenarioFile]:
    return bun_files('tests/e2e/scenarios', frozenset())


def typescript_live_files() -> list[ScenarioFile]:
    return bun_files('tests/e2e', TYPESCRIPT_LIVE_ELSEWHERE)


def rust_names() -> list[str]:
    """The name of each test program of the crate: one for each file of its `tests` folder."""
    return sorted(file.stem for file in (RUST_MANIFEST.parent / 'tests').glob('*.rs'))


def rust_build(names: list[str]) -> tuple[str, ...]:
    """The command that builds the test programs `names` and no other one, with the worker programs that they start."""
    chosen = (argument for name in names for argument in ('--test', name))
    return ('cargo', 'test', '--locked', '--no-run', '--message-format', 'json', '--manifest-path', str(RUST_MANIFEST), *chosen)


def rust_files(names: list[str]) -> list[ScenarioFile]:
    """Builds the test programs `names` and gives one entry for each. `names` is not empty: with no name cargo builds all."""
    built = subprocess.run(rust_build(names), cwd=ROOT, stdout=subprocess.PIPE, text=True, check=True)
    programs: dict[str, str] = {}
    for line in built.stdout.splitlines():
        message = json.loads(line)
        if message.get('reason') == 'compiler-artifact' and message.get('executable') and message['target']['kind'] == ['test']:
            programs[message['target']['name']] = message['executable']
    return [ScenarioFile(name, (programs[name], '--test-threads', '1'), RUST_MANIFEST.parent) for name in names]


def in_part(files: list[ScenarioFile], part: Part, client: Client) -> list[ScenarioFile]:
    by_name = {file.name: file for file in files}
    return [by_name[name] for name in part.of(list(by_name), seconds_of(client))]


def files_of(client: Client, part: Part) -> list[ScenarioFile]:
    """The files of `client` in `part`, ready to run."""
    match client:
        case 'python':
            return in_part(python_files(), part, client)
        case 'typescript':
            return in_part(typescript_files(), part, client)
        case 'typescript-live':
            return in_part(typescript_live_files(), part, client)
        case 'rust':
            names = part.of(rust_names(), seconds_of(client))
            return rust_files(names) if names else []


def passed_tests(output: str) -> int:
    """How many tests the program of a file passed, by its output."""
    return sum(int(count) for counts in PASSED.findall(output) for count in counts if count)


def database_prefix(client: Client, part: Part) -> str:
    """The begin of the names of the databases of a part; the number of the file and `_` follow it. A scenario adds its own words,
    and a name has 63 bytes at most: with a number of three digits a longer begin makes the names of some scenarios too long."""
    return f'perennial_s{client[0]}{part.number}x'


def run_file(file: ScenarioFile, slot: int, prefix: str, logs: pathlib.Path) -> Ended:
    """Run `file`. Its databases have a prefix of their own, so no other file sees or drops them."""
    log = logs / f'{file.name}.log'
    environment = os.environ | {'PERENNIAL_TEST_DATABASE_PREFIX': f'{prefix}{slot}_'}
    began = time.monotonic()
    with open(log, 'w', encoding='utf-8') as handle:
        process = subprocess.Popen(
            file.command, cwd=file.folder, env=environment, stdout=handle, stderr=subprocess.STDOUT, start_new_session=True
        )
        try:
            exit_code = process.wait(timeout=FILE_SECONDS_MOST)
        except subprocess.TimeoutExpired:
            # The whole group: `uv run` and `cargo` start the test program as a child. A worker has a group of its own and
            # ends with the runner of the job.
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            handle.write(f'\nstopped after {FILE_SECONDS_MOST} s\n')
            exit_code = TIMED_OUT
    if exit_code == 0 and passed_tests(log.read_text(encoding='utf-8', errors='replace')) == 0:
        with open(log, 'a', encoding='utf-8') as handle:
            handle.write('\nthe file passed no test\n')
        exit_code = NO_TEST_PASSED
    return Ended(file, exit_code, time.monotonic() - began, log)


def part_of(text: str) -> Part:
    number, _, count = text.partition('/')
    if not (number.isdigit() and count.isdigit() and 1 <= int(number) <= int(count)):
        raise argparse.ArgumentTypeError(f'{text!r} is not a part such as 1/3')
    return Part(int(number), int(count))


def main() -> int:
    parser = argparse.ArgumentParser(description='Run the live scenarios of one client.')
    parser.add_argument('client', choices=sorted(get_args(Client)))
    parser.add_argument('--part', type=part_of, default=Part(1, 1), help='K/N: the K-th of N parts that take about the same time')
    parser.add_argument('--at-once', type=int, default=FILES_AT_ONCE, help='how many files run at the same time')
    parser.add_argument('--logs', type=pathlib.Path, default=ROOT / 'target/scenario-logs')
    arguments = parser.parse_args()
    part: Part = arguments.part
    files = files_of(arguments.client, part)
    if not files:
        print(f'part {part.number}/{part.count} of {arguments.client} holds no scenario file', file=sys.stderr)
        return 1
    logs = arguments.logs / arguments.client
    logs.mkdir(parents=True, exist_ok=True)
    prefix = database_prefix(arguments.client, part)
    red: list[Ended] = []
    began = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(arguments.at_once) as pool:
        running = [pool.submit(run_file, file, slot, prefix, logs) for slot, file in enumerate(files)]
        for done in concurrent.futures.as_completed(running):
            ended = done.result()
            print(f'{"ok " if ended.exit_code == 0 else "RED"} {ended.seconds:6.0f} s  {ended.file.name}', flush=True)
            if ended.exit_code != 0:
                red.append(ended)
    for ended in red:
        print(f'\n===== {ended.file.name}: exit code {ended.exit_code}, the last {TAIL_LINES} lines of {ended.log}')
        print('\n'.join(ended.log.read_text(encoding='utf-8', errors='replace').splitlines()[-TAIL_LINES:]))
    print(f'\n{len(files)} files in {time.monotonic() - began:.0f} s, {len(red)} red: {[ended.file.name for ended in red]}')
    return 1 if red else 0


if __name__ == '__main__':
    sys.exit(main())
