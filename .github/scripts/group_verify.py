#!/usr/bin/env python3
"""The revert checks and the result summary of .github/workflows/group-verify.yml.

    group_verify.py plan --file <checks.toml>
        Reads and checks the revert-check file. Writes `ids` (a JSON list) and
        `count` to $GITHUB_OUTPUT. Exit 0, or 1 with every entry error printed.
    group_verify.py run --file <checks.toml> --id <id> --out <dir>
        Runs one revert check (below). Writes <dir>/result.json, baseline.log
        and mutated.log. Exit 0 only for the outcome CAUGHT.
    group_verify.py summary --artifacts <dir> --out <file>
        Reads NEEDS_JSON (the `needs` context) and PLANNED_IDS (the JSON list
        of the plan), the step tables and the revert results under <dir>.
        Writes a Markdown table of every job and every revert check to <file>.

One revert check: the mutation (`find` -> `replace`, literal) must match its
file exactly once. The command runs on the unchanged tree and must pass (the
baseline). The mutation is then written, the command runs again and must
fail. The file is written back in every case. A cargo failure whose output
says `could not compile` is MUTANT_DID_NOT_COMPILE, not CAUGHT: a mutation
that does not compile proves nothing about a test.

The script needs Python 3.11 or newer (tomllib) and no other package.
"""

from __future__ import annotations

import argparse
import enum
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import IO, Any, Generic, TypeVar

import tomllib

# The bounds of the revert-check file. The matrix of the workflow has at most
# 256 jobs; MAX_CHECKS keeps one run within what 8 parallel runners finish.
MAX_CHECKS = 64
MAX_CHECK_FILE_BYTES = 1024 * 1024
MAX_MUTATED_FILE_BYTES = 8 * 1024 * 1024
MAX_COMMAND_CHARS = 4000
MAX_ENV_ENTRIES = 16
# Each of the two runs of a check gets this time. The workflow job timeout
# (150 minutes) holds two runs of MAX_TIMEOUT plus the setup.
DEFAULT_TIMEOUT = timedelta(minutes=40)
MAX_TIMEOUT = timedelta(minutes=60)
# Time for the output reader to drain after the process group is killed.
READER_DRAIN_TIMEOUT = timedelta(seconds=30)
ID_PATTERN = re.compile(r'[a-z0-9][a-z0-9_-]{0,62}')
ENV_NAME_PATTERN = re.compile(r'[A-Z_][A-Z0-9_]{0,63}')
# The line cargo prints when a crate fails to build.
CARGO_COMPILE_FAILURE_MARKER = 'error: could not compile `'
EXPECT_FAIL = 'fail'
# The job of the workflow that plans the revert checks.
PLAN_JOB = 'revert-plan'
ENTRY_KEYS = frozenset(
    {'id', 'file', 'find', 'replace', 'command', 'expect', 'timeout_minutes', 'env'}
)

T = TypeVar('T')
E = TypeVar('E')


@dataclass(frozen=True)
class Ok(Generic[T]):
    value: T


@dataclass(frozen=True)
class Err(Generic[E]):
    error: E


Result = Ok[T] | Err[E]


@dataclass(frozen=True)
class RevertCheck:
    """One entry of the revert-check file, checked."""

    id: str
    file: Path
    find: str
    replace: str
    command: str
    timeout: timedelta
    env: Mapping[str, str]


@dataclass(frozen=True)
class CheckFileError:
    """The revert-check file cannot be used. `subject` names the file or the entry."""

    subject: str
    cause: str


class Outcome(enum.Enum):
    """The outcome of one revert check. Only CAUGHT passes."""

    CAUGHT = 'CAUGHT'
    SURVIVED = 'SURVIVED'
    MUTANT_DID_NOT_COMPILE = 'MUTANT_DID_NOT_COMPILE'
    MUTATED_TIMED_OUT = 'MUTATED_TIMED_OUT'
    BASELINE_FAILED = 'BASELINE_FAILED'
    BASELINE_TIMED_OUT = 'BASELINE_TIMED_OUT'
    FIND_NOT_FOUND = 'FIND_NOT_FOUND'
    FIND_AMBIGUOUS = 'FIND_AMBIGUOUS'
    MUTATION_FILE_UNREADABLE = 'MUTATION_FILE_UNREADABLE'
    CHECK_FILE_INVALID = 'CHECK_FILE_INVALID'


@dataclass(frozen=True)
class CheckResult:
    """The record of one revert check, written as result.json."""

    id: str
    outcome: Outcome
    detail: str
    seconds: float


class Finished(enum.Enum):
    EXITED = 'EXITED'
    TIMED_OUT = 'TIMED_OUT'


@dataclass(frozen=True)
class CommandRun:
    """How one run of a command ended. `exit_status` is set only for EXITED."""

    finished: Finished
    exit_status: int
    compile_failure_seen: bool


# ---------------------------------------------------------------- the check file


def load_checks(check_file: Path) -> Result[list[RevertCheck], list[CheckFileError]]:
    """Reads and checks every entry of `check_file`. Collects every entry error.
    Does not read the files that the entries name."""
    subject = str(check_file)
    if not check_file.is_file():
        return Err([CheckFileError(subject, 'the file does not exist')])
    size = check_file.stat().st_size
    if size > MAX_CHECK_FILE_BYTES:
        return Err(
            [
                CheckFileError(
                    subject,
                    f'the file has {size} bytes; the bound is {MAX_CHECK_FILE_BYTES}',
                )
            ]
        )
    try:
        document = tomllib.loads(check_file.read_text(encoding='utf-8'))
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as error:
        return Err([CheckFileError(subject, f'not valid UTF-8 TOML: {error}')])
    unknown_tables = sorted(set(document) - {'check'})
    if unknown_tables:
        return Err(
            [
                CheckFileError(
                    subject,
                    f'unknown top-level keys {unknown_tables}; only [[check]] tables are read',
                )
            ]
        )
    raw_entries: Any = document.get('check', [])
    if not isinstance(raw_entries, list):
        return Err(
            [CheckFileError(subject, '`check` must be an array of tables ([[check]])')]
        )
    entries: list[Any] = raw_entries
    if len(entries) > MAX_CHECKS:
        return Err(
            [
                CheckFileError(
                    subject, f'{len(entries)} entries; the bound is {MAX_CHECKS}'
                )
            ]
        )
    checks: list[RevertCheck] = []
    errors: list[CheckFileError] = []
    seen_ids: set[str] = set()
    for position, raw_entry in enumerate(entries, start=1):
        match parse_entry(raw_entry, f'{subject} entry {position}'):
            case Ok(value=check):
                if check.id in seen_ids:
                    errors.append(
                        CheckFileError(
                            f'{subject} entry {position}',
                            f'the id {check.id!r} is used twice',
                        )
                    )
                seen_ids.add(check.id)
                checks.append(check)
            case Err(error=entry_errors):
                errors.extend(entry_errors)
    if errors:
        return Err(errors)
    return Ok(checks)


def parse_entry(
    raw_entry: Any, subject: str
) -> Result[RevertCheck, list[CheckFileError]]:
    """Checks one [[check]] table and builds its RevertCheck."""
    if not isinstance(raw_entry, dict):
        return Err([CheckFileError(subject, 'an entry must be a table')])
    entry: dict[str, Any] = raw_entry
    errors: list[CheckFileError] = []
    unknown_keys = sorted(set(entry) - ENTRY_KEYS)
    if unknown_keys:
        errors.append(CheckFileError(subject, f'unknown keys {unknown_keys}'))
    identifier = _required_string(entry, 'id', subject, errors)
    if identifier is not None:
        subject = f'{subject} ({identifier})'
        if ID_PATTERN.fullmatch(identifier) is None:
            errors.append(
                CheckFileError(subject, f'id must match {ID_PATTERN.pattern}')
            )
    file_text = _required_string(entry, 'file', subject, errors)
    find = _required_string(entry, 'find', subject, errors)
    replace = _required_string(entry, 'replace', subject, errors)
    command = _required_string(entry, 'command', subject, errors)
    expect = _required_string(entry, 'expect', subject, errors)
    if expect is not None and expect != EXPECT_FAIL:
        errors.append(
            CheckFileError(subject, f'expect must be {EXPECT_FAIL!r}, not {expect!r}')
        )
    if find is not None and find == '':
        errors.append(CheckFileError(subject, 'find must not be empty'))
    if find is not None and replace is not None and find == replace:
        errors.append(
            CheckFileError(
                subject, 'find and replace are equal: the entry changes nothing'
            )
        )
    if command is not None and (
        command.strip() == '' or len(command) > MAX_COMMAND_CHARS
    ):
        errors.append(
            CheckFileError(
                subject,
                f'command must be non-empty and at most {MAX_COMMAND_CHARS} characters',
            )
        )
    file_path = _relative_path(file_text, subject, errors)
    timeout = _timeout(entry.get('timeout_minutes'), subject, errors)
    env = _env(entry.get('env', {}), subject, errors)
    if errors:
        return Err(errors)
    assert identifier is not None and file_path is not None and find is not None
    assert (
        replace is not None
        and command is not None
        and timeout is not None
        and env is not None
    )
    return Ok(RevertCheck(identifier, file_path, find, replace, command, timeout, env))


def _required_string(
    entry: dict[str, Any], key: str, subject: str, errors: list[CheckFileError]
) -> str | None:
    value = entry.get(key)
    if not isinstance(value, str):
        errors.append(CheckFileError(subject, f'`{key}` must be a string'))
        return None
    return value


def _relative_path(
    file_text: str | None, subject: str, errors: list[CheckFileError]
) -> Path | None:
    if file_text is None:
        return None
    path = Path(file_text)
    if file_text == '' or path.is_absolute() or '..' in path.parts:
        errors.append(
            CheckFileError(
                subject, f'file must be a path inside the repository, not {file_text!r}'
            )
        )
        return None
    return path


def _timeout(
    value: Any, subject: str, errors: list[CheckFileError]
) -> timedelta | None:
    if value is None:
        return DEFAULT_TIMEOUT
    max_minutes = int(MAX_TIMEOUT.total_seconds() // 60)
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= max_minutes
    ):
        errors.append(
            CheckFileError(
                subject, f'timeout_minutes must be an integer from 1 to {max_minutes}'
            )
        )
        return None
    return timedelta(minutes=value)


def _env(
    value: Any, subject: str, errors: list[CheckFileError]
) -> Mapping[str, str] | None:
    if not isinstance(value, dict):
        errors.append(CheckFileError(subject, '`env` must be a table of strings'))
        return None
    table: dict[str, Any] = value
    if len(table) > MAX_ENV_ENTRIES:
        errors.append(
            CheckFileError(
                subject,
                f'`env` has {len(table)} entries; the bound is {MAX_ENV_ENTRIES}',
            )
        )
        return None
    env: dict[str, str] = {}
    for name, text in table.items():
        if ENV_NAME_PATTERN.fullmatch(name) is None or not isinstance(text, str):
            errors.append(
                CheckFileError(
                    subject,
                    f'env {name!r} must match {ENV_NAME_PATTERN.pattern} and hold a string',
                )
            )
            continue
        env[name] = text
    return env


# ---------------------------------------------------------------- the mutation


@dataclass(frozen=True)
class Mutation:
    """The original and the mutated text of one file."""

    path: Path
    original: str
    mutated: str


def prepare_mutation(
    repository: Path, check: RevertCheck
) -> Result[Mutation, tuple[Outcome, str]]:
    """Reads the file of `check` and builds its mutated text. Writes nothing."""
    path = repository / check.file
    subject = f'{check.file}'
    if not path.is_file():
        return Err(
            (
                Outcome.MUTATION_FILE_UNREADABLE,
                f'{subject}: not a file in the tested tree',
            )
        )
    size = path.stat().st_size
    if size > MAX_MUTATED_FILE_BYTES:
        return Err(
            (
                Outcome.MUTATION_FILE_UNREADABLE,
                f'{subject}: {size} bytes; the bound is {MAX_MUTATED_FILE_BYTES}',
            )
        )
    try:
        original = path.read_bytes().decode('utf-8')
    except UnicodeDecodeError as error:
        return Err((Outcome.MUTATION_FILE_UNREADABLE, f'{subject}: not UTF-8: {error}'))
    starts = match_starts(original, check.find)
    match len(starts):
        case 0:
            return Err((Outcome.FIND_NOT_FOUND, f'{subject}: `find` matches nowhere'))
        case 1:
            start = starts[0]
            mutated = (
                original[:start] + check.replace + original[start + len(check.find) :]
            )
            return Ok(Mutation(path, original, mutated))
        case count:
            lines = [original.count('\n', 0, start) + 1 for start in starts]
            return Err(
                (
                    Outcome.FIND_AMBIGUOUS,
                    f'{subject}: `find` matches {count} times, at lines {lines}',
                )
            )


def match_starts(text: str, find: str) -> list[int]:
    """Every start offset of `find` in `text`, overlapping matches included."""
    starts: list[int] = []
    position = text.find(find)
    # Each step moves `position` forward by at least one character, so the
    # loop ends within len(text) steps.
    while position != -1:
        starts.append(position)
        position = text.find(find, position + 1)
    return starts


def write_text(path: Path, text: str) -> None:
    """Writes `text` as UTF-8 with no newline translation."""
    path.write_bytes(text.encode('utf-8'))


# ---------------------------------------------------------------- running a command


def run_command(
    command: str,
    repository: Path,
    env: Mapping[str, str],
    timeout: timedelta,
    log_path: Path,
) -> CommandRun:
    """Runs `command` with bash in `repository`. Copies its output to stdout and
    to `log_path`. Kills its whole process group at `timeout`."""
    process_env = {**os.environ, **env}
    with log_path.open('wb') as log_file:
        process = subprocess.Popen(
            ['bash', '-euo', 'pipefail', '-c', command],
            cwd=repository,
            env=process_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        assert process.stdout is not None
        compile_failure = threading.Event()
        reader = threading.Thread(
            target=_copy_output,
            args=(process.stdout, log_file, compile_failure),
            daemon=True,
        )
        reader.start()
        try:
            exit_status = process.wait(timeout=timeout.total_seconds())
            finished = Finished.EXITED
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            exit_status = process.wait()
            finished = Finished.TIMED_OUT
        reader.join(timeout=READER_DRAIN_TIMEOUT.total_seconds())
    return CommandRun(finished, exit_status, compile_failure.is_set())


def _copy_output(
    source: IO[bytes], log_file: IO[bytes], compile_failure: threading.Event
) -> None:
    marker = CARGO_COMPILE_FAILURE_MARKER.encode('utf-8')
    for line in source:
        log_file.write(line)
        sys.stdout.buffer.write(line)
        if marker in line:
            compile_failure.set()
    log_file.flush()
    sys.stdout.buffer.flush()


def judge_baseline(run: CommandRun) -> Outcome | None:
    """The outcome that ends the check after the baseline run, or None to go on."""
    match run.finished:
        case Finished.TIMED_OUT:
            return Outcome.BASELINE_TIMED_OUT
        case Finished.EXITED if run.exit_status != 0:
            return Outcome.BASELINE_FAILED
        case Finished.EXITED:
            return None


def judge_mutated(run: CommandRun) -> Outcome:
    """The outcome of the run on the mutated tree."""
    match run.finished:
        case Finished.TIMED_OUT:
            return Outcome.MUTATED_TIMED_OUT
        case Finished.EXITED if run.exit_status == 0:
            return Outcome.SURVIVED
        case Finished.EXITED if run.compile_failure_seen:
            return Outcome.MUTANT_DID_NOT_COMPILE
        case Finished.EXITED:
            return Outcome.CAUGHT


def run_check(repository: Path, check: RevertCheck, out_dir: Path) -> CheckResult:
    """Runs one revert check (module docstring). The mutated file is written
    back before this returns."""
    started = time.monotonic()

    def finish(outcome: Outcome, detail: str) -> CheckResult:
        return CheckResult(
            check.id, outcome, detail, round(time.monotonic() - started, 1)
        )

    match prepare_mutation(repository, check):
        case Err(error=(outcome, detail)):
            return finish(outcome, detail)
        case Ok(value=mutation):
            pass
    _group_start(f'baseline: {check.command}')
    baseline = run_command(
        check.command, repository, check.env, check.timeout, out_dir / 'baseline.log'
    )
    _group_end()
    baseline_outcome = judge_baseline(baseline)
    if baseline_outcome is not None:
        return finish(
            baseline_outcome,
            _run_detail('the command on the unchanged tree', baseline, check.timeout),
        )
    write_text(mutation.path, mutation.mutated)
    try:
        _group_start(f'mutated {check.file}: {check.command}')
        mutated = run_command(
            check.command, repository, check.env, check.timeout, out_dir / 'mutated.log'
        )
        _group_end()
    finally:
        write_text(mutation.path, mutation.original)
    return finish(
        judge_mutated(mutated),
        _run_detail('the command on the mutated tree', mutated, check.timeout),
    )


def _run_detail(subject: str, run: CommandRun, timeout: timedelta) -> str:
    match run.finished:
        case Finished.TIMED_OUT:
            return f'{subject} ran past {timeout} and was killed'
        case Finished.EXITED:
            compile_note = (
                '; cargo printed `could not compile`'
                if run.compile_failure_seen
                else ''
            )
            return f'{subject} exited with status {run.exit_status}{compile_note}'


def _group_start(title: str) -> None:
    print(f'::group::{title}', flush=True)


def _group_end() -> None:
    print('::endgroup::', flush=True)


# ---------------------------------------------------------------- the summary


class JobResult(enum.Enum):
    """The `result` of a job in the `needs` context."""

    SUCCESS = 'success'
    FAILURE = 'failure'
    CANCELLED = 'cancelled'
    SKIPPED = 'skipped'


@dataclass(frozen=True)
class StepRecord:
    step_id: str
    passed: bool
    exit_status: str


def read_job_results(needs_json: str) -> Result[dict[str, JobResult], str]:
    """Parses the `needs` context (toJSON(needs))."""
    try:
        needs: Any = json.loads(needs_json)
    except json.JSONDecodeError as error:
        return Err(f'NEEDS_JSON is not JSON: {error}')
    if not isinstance(needs, dict):
        return Err('NEEDS_JSON is not an object')
    results: dict[str, JobResult] = {}
    jobs: dict[str, Any] = needs
    for job, record in jobs.items():
        text = record.get('result') if isinstance(record, dict) else None
        try:
            results[job] = JobResult(text)
        except ValueError:
            return Err(
                f'NEEDS_JSON: job {job!r} has the result {text!r}, not one of {[r.value for r in JobResult]}'
            )
    return Ok(results)


def read_step_records(artifacts: Path) -> dict[str, list[StepRecord]]:
    """The steps.tsv of each job, by job id (the folder name)."""
    records: dict[str, list[StepRecord]] = {}
    for table in sorted(artifacts.glob('group-verify-*/*/steps.tsv')):
        job = table.parent.name
        for line in table.read_text(encoding='utf-8').splitlines():
            fields = line.split('\t')
            if len(fields) >= 3:
                records.setdefault(job, []).append(
                    StepRecord(fields[0], fields[1] == 'pass', fields[2])
                )
    return records


def read_check_results(
    artifacts: Path, planned_ids: Sequence[str]
) -> dict[str, CheckResult | None]:
    """The result.json of each planned check; None when a check wrote none."""
    found: dict[str, CheckResult | None] = {
        identifier: None for identifier in planned_ids
    }
    for result_file in sorted(artifacts.glob('group-verify-revert-*/result.json')):
        record: Any = json.loads(result_file.read_text(encoding='utf-8'))
        result = CheckResult(
            record['id'],
            Outcome(record['outcome']),
            record['detail'],
            float(record['seconds']),
        )
        found[result.id] = result
    return found


def render_summary(
    jobs: Mapping[str, JobResult],
    steps: Mapping[str, list[StepRecord]],
    checks: Mapping[str, CheckResult | None],
    ref: str,
    sha: str,
) -> str:
    """The Markdown summary of the run. `checks` holds the planned checks; it
    is empty when the plan lists none and when the plan job did not succeed."""
    lines = [
        f'# Group verify: `{ref}` at `{sha}`',
        '',
        '| Job | Result | Failed steps |',
        '|---|---|---|',
    ]
    for job, result in jobs.items():
        failed = [
            f'`{step.step_id}` (exit {step.exit_status})'
            for step in steps.get(job, [])
            if not step.passed
        ]
        lines.append(f'| {job} | {result.value} | {", ".join(failed) or "-"} |')
    lines += ['', f'## Revert checks ({len(checks)})', '']
    if not checks:
        match jobs.get(PLAN_JOB):
            case JobResult.SUCCESS:
                lines.append('The revert-check file lists no check.')
            case None:
                lines.append(f'The run has no job {PLAN_JOB}: no revert check ran.')
            case plan_result:
                lines.append(
                    f'The job {PLAN_JOB} ended {plan_result.value}: no revert check ran.'
                )
        return '\n'.join(lines) + '\n'
    lines += ['| Id | Outcome | Verdict | Detail |', '|---|---|---|---|']
    failing: list[str] = []
    for identifier, result in checks.items():
        match result:
            case None:
                failing.append(identifier)
                lines.append(
                    f'| `{identifier}` | NO_RESULT | fail | the job wrote no result (cancelled or timed out) |'
                )
            case CheckResult(outcome=outcome, detail=detail):
                verdict = 'pass' if outcome is Outcome.CAUGHT else 'fail'
                if outcome is not Outcome.CAUGHT:
                    failing.append(identifier)
                lines.append(
                    f'| `{identifier}` | {outcome.value} | {verdict} | {detail.replace("|", "/")} |'
                )
    lines += [
        '',
        f'Failing revert ids: {", ".join(f"`{i}`" for i in failing) if failing else "none"}',
    ]
    return '\n'.join(lines) + '\n'


# ---------------------------------------------------------------- commands


def command_plan(check_file: Path) -> int:
    match load_checks(check_file):
        case Err(error=errors):
            for error in errors:
                print(f'::error::{error.subject}: {error.cause}', flush=True)
            return 1
        case Ok(value=checks):
            ids = [check.id for check in checks]
            _write_github_output({'ids': json.dumps(ids), 'count': str(len(ids))})
            print(f'{len(ids)} revert checks: {ids}')
            return 0


def command_run(
    repository: Path, check_file: Path, identifier: str, out_dir: Path
) -> int:
    out_dir.mkdir(parents=True, exist_ok=True)
    match load_checks(repository / check_file):
        case Err(error=errors):
            detail = '; '.join(f'{error.subject}: {error.cause}' for error in errors)
            result = CheckResult(identifier, Outcome.CHECK_FILE_INVALID, detail, 0.0)
        case Ok(value=checks):
            chosen = [check for check in checks if check.id == identifier]
            match chosen:
                case [check]:
                    result = run_check(repository, check, out_dir)
                case _:
                    result = CheckResult(
                        identifier,
                        Outcome.CHECK_FILE_INVALID,
                        f'no entry has the id {identifier!r}',
                        0.0,
                    )
    record = {
        'id': result.id,
        'outcome': result.outcome.value,
        'detail': result.detail,
        'seconds': result.seconds,
    }
    (out_dir / 'result.json').write_text(
        json.dumps(record, indent=2) + '\n', encoding='utf-8'
    )
    print(
        f'revert check {result.id}: {result.outcome.value}: {result.detail}', flush=True
    )
    if result.outcome is not Outcome.CAUGHT:
        print(
            f'::error::revert check {result.id}: {result.outcome.value}: {result.detail}',
            flush=True,
        )
        return 1
    return 0


def command_summary(artifacts: Path, out_file: Path) -> int:
    match read_job_results(os.environ.get('NEEDS_JSON', '')):
        case Err(error=cause):
            print(f'::error::summary: {cause}', flush=True)
            return 1
        case Ok(value=jobs):
            pass
    planned: Any = json.loads(os.environ.get('PLANNED_IDS') or '[]')
    planned_ids = (
        [str(identifier) for identifier in planned] if isinstance(planned, list) else []
    )
    text = render_summary(
        jobs,
        read_step_records(artifacts),
        read_check_results(artifacts, planned_ids),
        os.environ.get('TESTED_REF', ''),
        os.environ.get('TESTED_SHA', ''),
    )
    out_file.write_text(text, encoding='utf-8')
    step_summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if step_summary:
        with open(step_summary, 'a', encoding='utf-8') as summary_file:
            summary_file.write(text)
    print(text)
    return 0


def _write_github_output(values: Mapping[str, str]) -> None:
    output_path = os.environ.get('GITHUB_OUTPUT')
    if not output_path:
        return
    with open(output_path, 'a', encoding='utf-8') as output_file:
        for key, value in values.items():
            output_file.write(f'{key}={value}\n')


def main(arguments: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest='command', required=True)
    plan = commands.add_parser('plan')
    plan.add_argument('--file', type=Path, required=True)
    run = commands.add_parser('run')
    run.add_argument('--file', type=Path, required=True)
    run.add_argument('--id', required=True)
    run.add_argument('--out', type=Path, required=True)
    run.add_argument('--repository', type=Path, default=Path.cwd())
    summary = commands.add_parser('summary')
    summary.add_argument('--artifacts', type=Path, required=True)
    summary.add_argument('--out', type=Path, required=True)
    parsed = parser.parse_args(arguments)
    match parsed.command:
        case 'plan':
            return command_plan(parsed.file)
        case 'run':
            return command_run(
                parsed.repository.resolve(), parsed.file, parsed.id, parsed.out
            )
        case 'summary':
            return command_summary(parsed.artifacts, parsed.out)
        case other:
            raise AssertionError(f'argparse accepted an unknown command {other!r}')


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
