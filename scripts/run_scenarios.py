#!/usr/bin/env python3
"""Run the live scenarios of one client: each file in a process of its own, several at the same time.

    scripts/run_scenarios.py python|typescript|typescript-live|rust [--part K/N] [--at-once M] [--logs FOLDER]

`typescript-live` runs the live files of the TypeScript client beside its scenarios (clients/typescript/tests/e2e).

A scenario waits for most of its time (a lease, a beat, the start of a worker) and has a database of its own, so files can
run beside each other. The list of files comes from the folder of the scenarios. `--part K/N` takes every N-th file from the
K-th on, so N parts run each file once.

A scenario also checks times: a beat, a deadline, a cancel grace. Files beside each other can starve it of the processor, so
each red file runs once more alone, after all the others. The exit code is 1 when a file is red alone too, and when the part
holds no file. A file that is red beside others and green alone is a warning with its name: it needs a look, because a race
can hide there.

Needs: HORSIES_TEST_DATABASE_URL; the built client (Python: the installed extension; TypeScript: the addon of
HORSIES_NATIVE_ADDON_PATH; Rust: this script builds the test programs).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import json
import os
import pathlib
import signal
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
RUST_MANIFEST = ROOT / 'clients/rust/tests/e2e/Cargo.toml'
FILE_SECONDS_MOST = 1_800
"""The longest run of one file. The longest file took 421 s with six files at a time on a 16-core host; a file that needs
this long hangs."""
TIMED_OUT = 124
"""The exit code that the output shows for a file that was stopped, as the program `timeout` gives it."""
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


def rust_files() -> list[ScenarioFile]:
    """Builds the test programs of the crate and gives one entry for each file of its `tests` folder."""
    build = ('cargo', 'test', '--locked', '--no-run', '--message-format', 'json', '--manifest-path', str(RUST_MANIFEST))
    built = subprocess.run(build, cwd=ROOT, stdout=subprocess.PIPE, text=True, check=True)
    programs: dict[str, str] = {}
    for line in built.stdout.splitlines():
        message = json.loads(line)
        if message.get('reason') == 'compiler-artifact' and message.get('executable') and message['target']['kind'] == ['test']:
            programs[message['target']['name']] = message['executable']
    return [
        ScenarioFile(name, (program, '--test-threads', '1'), RUST_MANIFEST.parent) for name, program in sorted(programs.items())
    ]


def run_file(file: ScenarioFile, slot: int, prefix: str, log: pathlib.Path) -> Ended:
    """Run `file`. Its databases have a prefix of their own, so no other file sees or drops them."""
    environment = os.environ | {'HORSIES_TEST_DATABASE_PREFIX': f'{prefix}{slot}_'}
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
    return Ended(file, exit_code, time.monotonic() - began, log)


def show_tail(ended: Ended) -> None:
    print(f'\n===== {ended.file.name}: exit code {ended.exit_code}, the last {TAIL_LINES} lines of {ended.log}')
    print('\n'.join(ended.log.read_text(encoding='utf-8', errors='replace').splitlines()[-TAIL_LINES:]), flush=True)


def part_of(text: str) -> tuple[int, int]:
    number, _, count = text.partition('/')
    if not (number.isdigit() and count.isdigit() and 1 <= int(number) <= int(count)):
        raise argparse.ArgumentTypeError(f'{text!r} is not a part such as 1/3')
    return int(number), int(count)


def main() -> int:
    files_of = {
        'python': python_files,
        'typescript': typescript_files,
        'typescript-live': typescript_live_files,
        'rust': rust_files,
    }
    parser = argparse.ArgumentParser(description='Run the live scenarios of one client.')
    parser.add_argument('client', choices=sorted(files_of))
    parser.add_argument('--part', type=part_of, default=(1, 1), help='K/N: every N-th file from the K-th on')
    parser.add_argument('--at-once', type=int, default=4, help='how many files run at the same time')
    parser.add_argument('--logs', type=pathlib.Path, default=ROOT / 'target/scenario-logs')
    arguments = parser.parse_args()
    number, count = arguments.part
    files = files_of[arguments.client]()[number - 1 :: count]
    if not files:
        print(f'part {number}/{count} of {arguments.client} holds no scenario file', file=sys.stderr)
        return 1
    logs = arguments.logs / arguments.client
    logs.mkdir(parents=True, exist_ok=True)
    prefix = f'horsies_sc{arguments.client[0]}{number}x'
    red: list[Ended] = []
    began = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(arguments.at_once) as pool:
        running = [pool.submit(run_file, file, slot, prefix, logs / f'{file.name}.log') for slot, file in enumerate(files)]
        for done in concurrent.futures.as_completed(running):
            ended = done.result()
            print(f'{"ok " if ended.exit_code == 0 else "RED"} {ended.seconds:6.0f} s  {ended.file.name}', flush=True)
            if ended.exit_code != 0:
                red.append(ended)
    red_alone: list[Ended] = []
    for slot, first in enumerate(red, start=len(files)):
        show_tail(first)
        alone = run_file(first.file, slot, prefix, logs / f'{first.file.name}.alone.log')
        print(f'{"ok " if alone.exit_code == 0 else "RED"} {alone.seconds:6.0f} s  {first.file.name}, alone', flush=True)
        if alone.exit_code == 0:
            print(f'::warning::{first.file.name} was red beside other files and is green alone')
        else:
            show_tail(alone)
            red_alone.append(alone)
    print(
        f'\n{len(files)} files in {time.monotonic() - began:.0f} s, red beside others: '
        f'{[ended.file.name for ended in red]}, red alone too: {[ended.file.name for ended in red_alone]}'
    )
    return 1 if red_alone else 0


if __name__ == '__main__':
    sys.exit(main())
