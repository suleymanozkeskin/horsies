#!/usr/bin/env python3
"""The revert checks, the fault planner and judge, and the result summary of
.github/workflows/group-verify.yml.

    group_verify.py plan --file <checks.toml> [--matches] [--repository <dir>]
        Reads and checks the revert-check file. Writes `ids` (a JSON list) and
        `count` to $GITHUB_OUTPUT, and the same split into parts of at most 256
        ids, the earlier parts full first: `ids_1`..`ids_4` and `count_1`..
        `count_4` (an empty part is `[]` and `0`). Exit 0, or 1 with every
        entry error printed.
        With --matches it also reads the file of each check in the repository
        (default: the current directory) and requires that `find` matches
        exactly once. Each failing check prints `::error::<id>: <file>: <cause>`;
        every failure is printed and nothing is written to $GITHUB_OUTPUT.
        A check of a file of the migration chain (the baseline, then
        LATER_MIGRATIONS of the core) also fails when its `find` lies inside a
        SQL function body that a later file of the chain creates again
        (also under a new name after ALTER FUNCTION ... RENAME TO).
        The CI plan job runs without --matches: a failing plan there would
        skip every revert job, while a broken check otherwise fails only its
        own job.
        With --scope changed --base <commit> --sha <commit> it keeps only the
        checks of the scope (below): `ids` and the parts hold those ids; the
        default --scope full keeps every check.
    group_verify.py scope --scope <changed|full> --since <ref> --sha <commit>
            --only-faults <true|false> --fault-rows <selector> [--repository <dir>]
        Maps the paths that changed since `since` (empty: the merge base of
        --sha and origin/0.11.0) to the jobs of the run
        (below). Writes `scope_mode`, `scope_base` (the merge base commit),
        `changed_count`, `scope_jobs` (a JSON list), `unmatched_paths` (a JSON
        list) and one `run_<job>` (`true` or `false`, dashes as underscores)
        for each job of SCOPED_JOBS to $GITHUB_OUTPUT. Exit 1 when `since`
        does not resolve. Scope `full` reads no git data.
    group_verify.py run --file <checks.toml> --id <id> --out <dir>
        Runs one revert check (below). Writes <dir>/result.json, baseline.log
        and mutated.log. Exit 0 only for the outcome CAUGHT.
    group_verify.py fault-plan --rows <selector> --profile <fast|default-bounds|both> [--repository <dir>]
        Resolves a fault selector (`all`, `tier1`, `tier2`, or tokens separated
        by `,` or ` or `: row ids, row id prefixes, row numbers such as `l5`,
        test function names, test file names or paths) across
        faults/tier1/tests and faults/tier2/tests, into one matrix job per
        selected file and profile. Writes `matrix`, `count`,
        `needs_rust_worker` and `needs_ts_addon`
        to $GITHUB_OUTPUT. Exit 1 when
        the selector holds no token or a token selects no test.
    group_verify.py fault-judge --report <report.json> --key <key> --profile <profile>
            --sha <sha> --rows <rows> --fast-inconclusive-reasons <row=reason ...>
            --amber-limits <row=doc_limit_ref ...>
        Judges the report.json of one fault job (the fault judge, below).
        Exit 0 only when the job passes.
    group_verify.py summary --artifacts <dir> --out <file>
        Reads NEEDS_JSON (the `needs` context), PLANNED_IDS, ONLY_FAULTS,
        FAULT_ROWS, PLANNED_FAULT_MATRIX, SCOPE_JOBS, SCOPE_MODE, SCOPE_BASE
        and SCOPE_CHANGED_COUNT, the step tables, the revert
        results and the fault reports under <dir>. Writes a Markdown table of
        every job, revert check and fault row to <file>. Exit 1 when the run
        fails a gate: a failed or cancelled job, a skipped job that the run
        requires, a revert check that is not CAUGHT, a fault job that the
        judge fails.

The scope. Scope `changed` puts a job in scope when a changed path is in
PATH_RULES for it, and every job in scope when no rule names a changed path.
A job in scope pulls in the jobs that it needs (SCOPED_JOB_NEEDS). A revert
check is in scope when its `file` is a changed path, or when its entry is new
or differs from the entry of the same id at the base. Scope `full` puts every
job and every check in scope. A job that is out of scope is skipped and is
not a gate failure; a job in scope that is skipped fails the run.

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
import ast
import enum
import json
import math
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import IO, Any, Generic, TypeVar, cast

import tomllib

# The bounds of the revert-check file. GitHub runs at most 256 jobs from one
# matrix (MATRIX_JOB_BOUND). The workflow runs the revert checks as
# REVERT_MATRIX_PARTS matrices, one job `revert-<n>` per part, so one run holds
# every revert check of a group up to the product of the two.
MATRIX_JOB_BOUND = 256
REVERT_MATRIX_PARTS = 4
MAX_CHECKS = MATRIX_JOB_BOUND * REVERT_MATRIX_PARTS
MAX_CHECK_FILE_BYTES = 1024 * 1024
MAX_MUTATED_FILE_BYTES = 8 * 1024 * 1024
# Bounds of the migration reading in `stale_function_of`.
MAX_MIGRATION_FILES = 4096
MAX_FUNCTIONS_PER_MIGRATION = 4096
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
# The name prefix of the test databases of the core, client and fault suites.
# Each suite refuses a value that is not a lowercase identifier of at most 24
# bytes that ends in `_`: the longest generated name then stays inside
# PostgreSQL's 63-byte identifier limit. The plan refuses such an entry
# before a job runs.
TEST_DATABASE_PREFIX_ENV = 'PERENNIAL_TEST_DATABASE_PREFIX'
MAX_TEST_DATABASE_PREFIX_BYTES = 24
TEST_DATABASE_PREFIX_PATTERN = re.compile(
    rf'[a-z][a-z0-9_]{{0,{MAX_TEST_DATABASE_PREFIX_BYTES - 2}}}_'
)
# The line cargo prints when a crate fails to build.
CARGO_COMPILE_FAILURE_MARKER = 'error: could not compile `'
EXPECT_FAIL = 'fail'
# The job of the workflow that plans the revert checks.
PLAN_JOB = 'revert-plan'
# The fault planner and judge. GitHub runs at most 256 jobs from one matrix.
MAX_FAULT_JOBS = 256
MAX_FAULT_SELECTOR_TOKENS = 256
MAX_FAULT_SOURCE_BYTES = 8 * 1024 * 1024
MAX_FAULT_MANIFEST_BYTES = 8 * 1024 * 1024
MAX_FAULT_REPORT_BYTES = 16 * 1024 * 1024
MAX_FAULT_REPORT_ROWS = 1024
# A selector token of the form l<number><letter>, for example `l1`, `L05`, `l39b`.
FAULT_ROW_NUM_PATTERN = re.compile(r'l0*(\d+)([a-z])?', re.IGNORECASE)
# The number part of a row id: `L1-refuse` -> 1, `L39B` -> 39 and `b`.
FAULT_ROW_PREFIX_PATTERN = re.compile(r'l0*(\d+)([a-z])?(?:-|$)', re.IGNORECASE)
FAULT_SLUG_CLEAN_PATTERN = re.compile(r'[^a-z0-9-]+')
FAULT_SELECTOR_SPLIT_PATTERN = re.compile(r'(?:,|\s+\bor\b\s+)', re.IGNORECASE)
# faults/manifest.toml: the runner of a fault row, and the requirement of a
# row that can prove its claim only on the default-bounds profile.
HARNESS_ROW_RUNNER = 'harness-row'
DEFAULT_BOUNDS_REQUIREMENT = 'profile=default-bounds'
# faults/manifest.toml keys of the judge policy of a harness row: the verdict
# reasons of an INCONCLUSIVE on fast that a default-bounds row declares, and
# the documented limit of a row whose AMBER passes.
FAST_INCONCLUSIVE_REASONS_KEY = 'fast_inconclusive_reasons'
AMBER_ALLOWED_KEY = 'amber_allowed'
DOC_LIMIT_REF_KEY = 'doc_limit_ref'
MAX_FAST_INCONCLUSIVE_REASONS = 16
# A verdict reason code: `metrics.verdict_reason` of a report row.
VERDICT_REASON_PATTERN = re.compile(r'[a-z][a-z0-9_]{0,63}')
# A documented limit: <path>#<heading anchor> (DOC_LIMIT_REF_RE of faults/tier1/harness/report.py).
DOC_LIMIT_REF_PATTERN = re.compile(r'[^\s:#]+#[a-z0-9][a-z0-9_-]*')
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
        if (
            name == TEST_DATABASE_PREFIX_ENV
            and TEST_DATABASE_PREFIX_PATTERN.fullmatch(text) is None
        ):
            errors.append(
                CheckFileError(
                    subject,
                    f'env {name}={text!r} must match '
                    f'{TEST_DATABASE_PREFIX_PATTERN.pattern} (a lowercase identifier '
                    f'of at most {MAX_TEST_DATABASE_PREFIX_BYTES} bytes that ends in _)',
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


# ---------------------------------------------------------------- the fault planner


class FaultTier(enum.Enum):
    """A fault harness folder under faults/."""

    TIER1 = 'tier1'
    TIER2 = 'tier2'


FAULT_TIER_DIRS: tuple[tuple[FaultTier, str], ...] = (
    (FaultTier.TIER1, 'faults/tier1/tests'),
    (FaultTier.TIER2, 'faults/tier2/tests'),
)


class FaultProfile(enum.Enum):
    """The timing profile of one fault job (FAULT_PROFILE of the harness)."""

    FAST = 'fast'
    DEFAULT_BOUNDS = 'default-bounds'


class FaultProfileChoice(enum.Enum):
    """The `fault_profile` input. BOTH runs every selected file once per profile."""

    FAST = 'fast'
    DEFAULT_BOUNDS = 'default-bounds'
    BOTH = 'both'


class RowWorker(enum.Enum):
    """The worker image a fault row starts, from the `client` of its manifest entry."""

    PYTHON = 'python'
    RUST = 'rust'
    TYPESCRIPT = 'typescript'


@dataclass(frozen=True)
class AnyProfile:
    """The row proves its claim on every profile: INCONCLUSIVE fails it."""


@dataclass(frozen=True)
class DefaultBoundsOnly:
    """The manifest requirement `profile=default-bounds`: the row proves its
    claim only on default-bounds. On fast, an INCONCLUSIVE whose recorded
    verdict reason is one of `fast_inconclusive_reasons` passes; any other
    INCONCLUSIVE fails. Never empty."""

    fast_inconclusive_reasons: frozenset[str]


type ProvableOn = AnyProfile | DefaultBoundsOnly


@dataclass(frozen=True)
class AmberRefused:
    """AMBER fails the row: no documented limit of the row allows it."""


@dataclass(frozen=True)
class AmberAllowed:
    """AMBER passes the row only when the report cites `doc_limit_ref`."""

    doc_limit_ref: str


type AmberPolicy = AmberRefused | AmberAllowed


@dataclass(frozen=True)
class RowJudgePolicy:
    """How the judge reads the INCONCLUSIVE and AMBER verdicts of one row."""

    provable_on: ProvableOn
    amber: AmberPolicy


# The judge policy of a row whose manifest entries declare no default-bounds
# requirement and no AMBER limit: INCONCLUSIVE and AMBER fail it.
UNDECLARED_ROW_JUDGE = RowJudgePolicy(AnyProfile(), AmberRefused())


@dataclass(frozen=True)
class FaultRowPolicy:
    """The facts of one row id that its harness-row manifest entries state."""

    worker: RowWorker
    judge: RowJudgePolicy


# The policy of a fault_row marker that has no harness-row manifest entry (the
# rows whose cells moved to the suites): the Python worker, the undeclared judge.
UNLISTED_ROW_POLICY = FaultRowPolicy(RowWorker.PYTHON, UNDECLARED_ROW_JUDGE)


@dataclass(frozen=True)
class FaultTestFunction:
    """One pytest test function under faults/<tier>/tests/, with the row ids of
    its fault_row markers."""

    tier: FaultTier
    rel_path: str
    file_stem: str
    func_name: str
    rows: tuple[str, ...]

    @property
    def node_id(self) -> str:
        return f'{self.rel_path}::{self.func_name}'


# The Tier 2 files whose rows need the libfaketime PostgreSQL image (pg-faketime).
FAKETIME_FAULT_FILES = frozenset(
    {
        'faults/tier2/tests/test_l8_clock_skew.py',
        'faults/tier2/tests/test_l12_partition_lapse.py',
        'faults/tier2/tests/test_l19_db_clock_forward.py',
        'faults/tier2/tests/test_l42_db_clock_backward.py',
        'faults/tier2/tests/test_partition_lifetimes.py',
    },
)


@dataclass(frozen=True)
class FaultMatrixEntry:
    """One job of the `fault` matrix: the selected tests of one file, on one profile.

    `rows` are the fault_row markers of the selected tests: the rows that the
    job's report.json must hold. `row_judges` holds the judge policy of each
    row whose manifest entries declare one; every other row of `rows` has
    UNDECLARED_ROW_JUDGE."""

    id: str
    profile: FaultProfile
    tier: FaultTier
    targets: tuple[str, ...]
    rows: tuple[str, ...]
    row_judges: Mapping[str, RowJudgePolicy]
    needs_rust: bool
    needs_ts: bool

    @property
    def needs_faketime(self) -> bool:
        """True when a target is one of the libfaketime DB clock-jump / skew files."""
        return any(target.split('::', 1)[0] in FAKETIME_FAULT_FILES for target in self.targets)

    @property
    def key(self) -> str:
        """The name part of the job's artifact, group-verify-fault-<key>."""
        return f'{self.profile.value}-{self.id}'

    def to_matrix_dict(self) -> dict[str, str | bool]:
        fast_inconclusive_reasons, amber_limits = render_row_judges(self.rows, self.row_judges)
        return {
            'key': self.key,
            'id': self.id,
            'profile': self.profile.value,
            'tier': self.tier.value,
            'targets': ' '.join(self.targets),
            'rows': ' '.join(self.rows),
            'fast_inconclusive_reasons': fast_inconclusive_reasons,
            'amber_limits': amber_limits,
            'needs_rust': self.needs_rust,
            'needs_ts': self.needs_ts,
            'needs_faketime': self.needs_faketime,
        }


@dataclass(frozen=True)
class FaultPlan:
    """The resolved fault matrix. `unlisted_rows` are selected rows with no
    harness-row manifest entry; they get UNLISTED_ROW_POLICY."""

    entries: tuple[FaultMatrixEntry, ...]
    unlisted_rows: tuple[str, ...]

    @property
    def needs_rust_worker(self) -> bool:
        return any(entry.needs_rust for entry in self.entries)

    @property
    def needs_ts_addon(self) -> bool:
        return any(entry.needs_ts for entry in self.entries)

    @property
    def needs_faketime_image(self) -> bool:
        return any(entry.needs_faketime for entry in self.entries)


@dataclass(frozen=True)
class SelectEveryRow:
    """The token `all`."""


@dataclass(frozen=True)
class SelectTier:
    """The token `tier1` or `tier2`."""

    tier: FaultTier


@dataclass(frozen=True)
class SelectRowNumber:
    """A token such as `l1`, `L05` or `l39b`: every row of that number."""

    number: int
    suffix: str


@dataclass(frozen=True)
class SelectName:
    """Any other token, lower case: a row id or row id prefix, a test function
    name, a test file name or path, or a pytest node id."""

    name: str


type FaultToken = SelectEveryRow | SelectTier | SelectRowNumber | SelectName


def parse_fault_selector(selector: str) -> Result[tuple[tuple[str, FaultToken], ...], str]:
    """Splits the `fault_rows` input at `,` and ` or ` and parses each token.
    A selector with no token is refused: it would plan zero jobs."""
    texts = [
        text.strip()
        for text in FAULT_SELECTOR_SPLIT_PATTERN.split(selector)
        if text.strip()
    ]
    if not texts:
        return Err(f'the fault selector {selector!r} holds no row token')
    if len(texts) > MAX_FAULT_SELECTOR_TOKENS:
        return Err(
            f'the fault selector holds {len(texts)} tokens; the bound is {MAX_FAULT_SELECTOR_TOKENS}'
        )
    return Ok(tuple((text, parse_fault_token(text)) for text in texts))


def parse_fault_token(text: str) -> FaultToken:
    """Parses one non-empty selector token. Pure."""
    lowered = text.lower()
    match lowered:
        case 'all':
            return SelectEveryRow()
        case 'tier1':
            return SelectTier(FaultTier.TIER1)
        case 'tier2':
            return SelectTier(FaultTier.TIER2)
        case _:
            pass
    number_match = FAULT_ROW_NUM_PATTERN.fullmatch(lowered)
    if number_match is not None:
        return SelectRowNumber(int(number_match.group(1)), number_match.group(2) or '')
    return SelectName(lowered.removesuffix('.py'))


def token_selects(token: FaultToken, test: FaultTestFunction) -> bool:
    """Whether `token` selects `test`. Pure."""
    match token:
        case SelectEveryRow():
            return True
        case SelectTier(tier=tier):
            return test.tier is tier
        case SelectRowNumber(number=number, suffix=suffix):
            return any(
                _row_has_number(row, number, suffix) for row in test.rows
            ) or _function_has_number(test.func_name, number, suffix)
        case SelectName(name=name):
            return name in _names_of(test) or any(
                row.lower().startswith(f'{name}-') for row in test.rows
            )


def _row_has_number(row: str, number: int, suffix: str) -> bool:
    """Whether the row id starts with L<number><suffix> followed by `-` or its end."""
    row_match = FAULT_ROW_PREFIX_PATTERN.match(row)
    if row_match is None:
        return False
    return (
        int(row_match.group(1)) == number
        and (row_match.group(2) or '').lower() == suffix
    )


def _function_has_number(func_name: str, number: int, suffix: str) -> bool:
    """Whether the function name starts with test_l<number><suffix> followed by `_` or its end."""
    pattern = rf'test_l0*{number}{re.escape(suffix)}(?:_|$)'
    return re.match(pattern, func_name, re.IGNORECASE) is not None


def _names_of(test: FaultTestFunction) -> frozenset[str]:
    """The exact names that a SelectName token may give for `test`, lower case."""
    function = test.func_name.lower()
    stem = test.file_stem.lower()
    path = test.rel_path.lower()
    return frozenset(
        {
            *(row.lower() for row in test.rows),
            function,
            function.removeprefix('test_'),
            stem,
            stem.removeprefix('test_'),
            path,
            path.removesuffix('.py'),
            test.node_id.lower(),
        }
    )


def _fault_row_markers(decorators: Sequence[ast.expr]) -> tuple[str, ...]:
    """The string arguments of every `@pytest.mark.fault_row(...)` decorator."""
    rows: list[str] = []
    for decorator in decorators:
        match decorator:
            case ast.Call(func=ast.Attribute(attr='fault_row'), args=arguments):
                rows.extend(
                    argument.value
                    for argument in arguments
                    if isinstance(argument, ast.Constant)
                    and isinstance(argument.value, str)
                )
            case _:
                pass
    return tuple(rows)


def discover_fault_tests(repository: Path) -> Result[list[FaultTestFunction], str]:
    """Every top-level test function of faults/tier1/tests and faults/tier2/tests,
    read through the AST (no module is imported). A tier folder that does not
    exist adds nothing."""
    found: list[FaultTestFunction] = []
    for tier, rel_dir in FAULT_TIER_DIRS:
        tests_dir = repository / rel_dir
        if not tests_dir.is_dir():
            continue
        for test_file in sorted(tests_dir.glob('test_*.py')):
            match _parse_python_file(test_file):
                case Err(error=cause):
                    return Err(cause)
                case Ok(value=tree):
                    pass
            rel_path = test_file.relative_to(repository).as_posix()
            for node in tree.body:
                match node:
                    case ast.FunctionDef() | ast.AsyncFunctionDef() if node.name.startswith(
                        'test_'
                    ):
                        found.append(
                            FaultTestFunction(
                                tier=tier,
                                rel_path=rel_path,
                                file_stem=test_file.stem,
                                func_name=node.name,
                                rows=_fault_row_markers(node.decorator_list),
                            )
                        )
                    case _:
                        pass
    return Ok(found)


def _parse_python_file(path: Path) -> Result[ast.Module, str]:
    try:
        size = path.stat().st_size
        if size > MAX_FAULT_SOURCE_BYTES:
            return Err(f'{path}: {size} bytes; the bound is {MAX_FAULT_SOURCE_BYTES}')
        return Ok(ast.parse(path.read_text(encoding='utf-8'), filename=str(path)))
    except (OSError, UnicodeDecodeError, SyntaxError) as error:
        return Err(f'{path}: cannot be parsed as Python: {error}')


def load_fault_row_policies(repository: Path) -> Result[dict[str, FaultRowPolicy], str]:
    """Reads faults/manifest.toml and returns the policy of every harness-row id."""
    path = repository / 'faults' / 'manifest.toml'
    if not path.is_file():
        return Err(f'{path}: the fault manifest does not exist')
    try:
        size = path.stat().st_size
        if size > MAX_FAULT_MANIFEST_BYTES:
            return Err(f'{path}: {size} bytes; the bound is {MAX_FAULT_MANIFEST_BYTES}')
        document = tomllib.loads(path.read_text(encoding='utf-8'))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        return Err(f'{path}: not valid UTF-8 TOML: {error}')
    return parse_fault_row_policies(document, str(path))


def parse_fault_row_policies(
    document: Mapping[str, Any], subject: str
) -> Result[dict[str, FaultRowPolicy], str]:
    """The policy of every id of a `runner = "harness-row"` entry. Entries of
    one id that state different policies are refused. Pure."""
    raw_entries: Any = document.get('entry')
    if not isinstance(raw_entries, list):
        return Err(f'{subject}: `entry` must be an array of tables ([[entry]])')
    entries = cast(list[Any], raw_entries)
    policies: dict[str, FaultRowPolicy] = {}
    for position, raw_entry in enumerate(entries, start=1):
        if not isinstance(raw_entry, dict):
            return Err(f'{subject} entry {position}: an entry must be a table')
        entry = cast(dict[str, Any], raw_entry)
        if entry.get('runner') != HARNESS_ROW_RUNNER:
            continue
        match _parse_row_policy(entry, f'{subject} entry {position}'):
            case Err(error=cause):
                return Err(cause)
            case Ok(value=(row, policy)):
                pass
        earlier = policies.get(row)
        if earlier is not None and earlier != policy:
            return Err(
                f'{subject} entry {position} ({row}): states {policy}, an earlier entry of the same id states {earlier}'
            )
        policies[row] = policy
    return Ok(policies)


def _parse_row_policy(
    entry: Mapping[str, Any], context: str
) -> Result[tuple[str, FaultRowPolicy], str]:
    """The row id and policy of one harness-row entry. Pure."""
    row = entry.get('id')
    client = entry.get('client')
    raw_requires: Any = entry.get('requires', [])
    if not isinstance(row, str) or not isinstance(client, str):
        return Err(f'{context}: `id` and `client` must be strings')
    subject = f'{context} ({row})'
    if not isinstance(raw_requires, list):
        return Err(f'{subject}: `requires` must be a list of strings')
    requires = cast(list[Any], raw_requires)
    if not all(isinstance(item, str) for item in requires):
        return Err(f'{subject}: `requires` must be a list of strings')
    match _parse_provable_on(entry, DEFAULT_BOUNDS_REQUIREMENT in requires, subject):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=provable_on):
            pass
    match _parse_amber_policy(entry, subject):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=amber):
            pass
    return Ok((row, FaultRowPolicy(_row_worker(client), RowJudgePolicy(provable_on, amber))))


def _parse_provable_on(
    entry: Mapping[str, Any], requires_default_bounds: bool, subject: str
) -> Result[ProvableOn, str]:
    """`fast_inconclusive_reasons` is required with `profile=default-bounds`
    and refused without it. Pure."""
    raw_reasons: Any = entry.get(FAST_INCONCLUSIVE_REASONS_KEY)
    if raw_reasons is None:
        if requires_default_bounds:
            return Err(
                f'{subject}: requires {DEFAULT_BOUNDS_REQUIREMENT} and states no '
                f'`{FAST_INCONCLUSIVE_REASONS_KEY}`'
            )
        return Ok(AnyProfile())
    if not requires_default_bounds:
        return Err(
            f'{subject}: `{FAST_INCONCLUSIVE_REASONS_KEY}` needs `requires` to hold '
            f'{DEFAULT_BOUNDS_REQUIREMENT}'
        )
    if not isinstance(raw_reasons, list):
        return Err(f'{subject}: `{FAST_INCONCLUSIVE_REASONS_KEY}` must be a list of reason codes')
    return _reason_set(cast(list[Any], raw_reasons), subject)


def _reason_set(reasons: Sequence[Any], subject: str) -> Result[ProvableOn, str]:
    """A non-empty set of verdict reason codes, each at most once. Pure."""
    if not reasons or len(reasons) > MAX_FAST_INCONCLUSIVE_REASONS:
        return Err(
            f'{subject}: {len(reasons)} fast INCONCLUSIVE reasons; 1 to '
            f'{MAX_FAST_INCONCLUSIVE_REASONS} are allowed'
        )
    texts = [reason for reason in reasons if isinstance(reason, str)]
    invalid = [
        reason for reason in reasons
        if not isinstance(reason, str) or VERDICT_REASON_PATTERN.fullmatch(reason) is None
    ]
    if invalid:
        return Err(f'{subject}: {invalid} are not verdict reason codes ([a-z][a-z0-9_]*)')
    if len(set(texts)) != len(texts):
        return Err(f'{subject}: a fast INCONCLUSIVE reason is listed twice: {texts}')
    return Ok(DefaultBoundsOnly(frozenset(texts)))


def _parse_amber_policy(entry: Mapping[str, Any], subject: str) -> Result[AmberPolicy, str]:
    """`amber_allowed = true` needs `doc_limit_ref`; `doc_limit_ref` needs
    `amber_allowed = true`. Pure."""
    allowed: Any = entry.get(AMBER_ALLOWED_KEY, False)
    doc_limit_ref: Any = entry.get(DOC_LIMIT_REF_KEY)
    if not isinstance(allowed, bool):
        return Err(f'{subject}: `{AMBER_ALLOWED_KEY}` must be a boolean')
    match allowed:
        case True:
            if not isinstance(doc_limit_ref, str) or DOC_LIMIT_REF_PATTERN.fullmatch(doc_limit_ref) is None:
                return Err(
                    f'{subject}: `{AMBER_ALLOWED_KEY} = true` needs `{DOC_LIMIT_REF_KEY}` '
                    f'as <path>#<heading anchor>, got {doc_limit_ref!r}'
                )
            return Ok(AmberAllowed(doc_limit_ref))
        case False:
            if doc_limit_ref is not None:
                return Err(f'{subject}: `{DOC_LIMIT_REF_KEY}` needs `{AMBER_ALLOWED_KEY} = true`')
            return Ok(AmberRefused())


def _row_worker(client: str) -> RowWorker:
    match client:
        case 'rust':
            return RowWorker.RUST
        case 'typescript':
            return RowWorker.TYPESCRIPT
        case _:
            return RowWorker.PYTHON


def _profiles(choice: FaultProfileChoice) -> tuple[FaultProfile, ...]:
    """The profiles of a choice. BOTH lists default-bounds first: its jobs are
    the longer ones, so they start first."""
    match choice:
        case FaultProfileChoice.FAST:
            return (FaultProfile.FAST,)
        case FaultProfileChoice.DEFAULT_BOUNDS:
            return (FaultProfile.DEFAULT_BOUNDS,)
        case FaultProfileChoice.BOTH:
            return (FaultProfile.DEFAULT_BOUNDS, FaultProfile.FAST)


def _slug_for_fault_file(tier: FaultTier, file_stem: str) -> str:
    body = file_stem.removeprefix('test_').replace('_', '-').lower()
    slug = FAULT_SLUG_CLEAN_PATTERN.sub('-', f'{tier.value}-{body}').strip('-')
    return slug[:63]


def plan_fault_rows(
    repository: Path,
    rows_selector: str,
    profile_choice: FaultProfileChoice,
) -> Result[FaultPlan, str]:
    """Resolves `rows_selector` into one matrix entry per selected test file and
    profile. Every token must select at least one test."""
    match parse_fault_selector(rows_selector):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=tokens):
            pass
    match discover_fault_tests(repository):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=all_tests):
            pass
    if not all_tests:
        return Err('no fault test function under faults/tier1/tests or faults/tier2/tests')
    match load_fault_row_policies(repository):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=policies):
            pass
    selected: set[str] = set()
    for text, token in tokens:
        hits = [test for test in all_tests if token_selects(token, test)]
        if not hits:
            return Err(f'fault selector token {text!r} matched no fault test')
        selected.update(test.node_id for test in hits)
    by_file: dict[tuple[FaultTier, str], list[FaultTestFunction]] = {}
    for test in all_tests:
        by_file.setdefault((test.tier, test.rel_path), []).append(test)
    files: list[tuple[FaultTier, str, list[FaultTestFunction], list[FaultTestFunction]]] = []
    for (tier, rel_path), tests in by_file.items():
        chosen = [test for test in tests if test.node_id in selected]
        if chosen:
            files.append((tier, rel_path, tests, chosen))
    chosen_tests = [test for _, _, _, chosen in files for test in chosen]
    unmarked = [test.node_id for test in chosen_tests if not test.rows]
    if unmarked:
        return Err(f'selected tests with no fault_row marker, so no row can judge them: {unmarked}')
    all_rows = [row for test in chosen_tests for row in test.rows]
    repeated = sorted({row for row in all_rows if all_rows.count(row) > 1})
    if repeated:
        return Err(f'rows marked on more than one selected test: {repeated}')
    entries: list[FaultMatrixEntry] = []
    unlisted: list[str] = []
    for profile in _profiles(profile_choice):
        for tier, rel_path, tests, chosen in files:
            rows = tuple(row for test in chosen for row in test.rows)
            row_policies = [policies.get(row, UNLISTED_ROW_POLICY) for row in rows]
            unlisted.extend(row for row in rows if row not in policies)
            entries.append(
                FaultMatrixEntry(
                    id=_slug_for_fault_file(tier, chosen[0].file_stem),
                    profile=profile,
                    tier=tier,
                    targets=(rel_path,)
                    if len(chosen) == len(tests)
                    else tuple(test.node_id for test in chosen),
                    rows=rows,
                    row_judges={
                        row: policy.judge
                        for row, policy in zip(rows, row_policies, strict=True)
                        if policy.judge != UNDECLARED_ROW_JUDGE
                    },
                    needs_rust=any(p.worker is RowWorker.RUST for p in row_policies),
                    needs_ts=any(p.worker is RowWorker.TYPESCRIPT for p in row_policies),
                )
            )
    keys = [entry.key for entry in entries]
    if len(set(keys)) != len(keys):
        return Err(f'two test files give the same fault job key: {sorted(keys)}')
    if len(entries) > MAX_FAULT_JOBS:
        return Err(f'{len(entries)} fault jobs planned; the bound is {MAX_FAULT_JOBS}')
    return Ok(FaultPlan(tuple(entries), tuple(sorted(set(unlisted)))))


def parse_fault_matrix(text: str) -> Result[tuple[FaultMatrixEntry, ...], str]:
    """Reads the `matrix` output of fault-plan back into its entries. Pure."""
    try:
        payload: Any = json.loads(text)
    except json.JSONDecodeError as error:
        return Err(f'the fault matrix is not JSON: {error}')
    include: Any = cast(dict[str, Any], payload).get('include') if isinstance(payload, dict) else None
    if not isinstance(include, list):
        return Err('the fault matrix has no `include` list')
    items = cast(list[Any], include)
    if len(items) > MAX_FAULT_JOBS:
        return Err(f'the fault matrix has {len(items)} entries; the bound is {MAX_FAULT_JOBS}')
    entries: list[FaultMatrixEntry] = []
    for position, item in enumerate(items, start=1):
        match _parse_matrix_entry(item):
            case Err(error=cause):
                return Err(f'fault matrix entry {position}: {cause}')
            case Ok(value=entry):
                entries.append(entry)
    return Ok(tuple(entries))


def _parse_matrix_entry(item: Any) -> Result[FaultMatrixEntry, str]:
    if not isinstance(item, dict):
        return Err('not an object')
    fields = cast(dict[str, Any], item)
    texts = {
        name: fields.get(name)
        for name in (
            'key', 'id', 'profile', 'tier', 'targets', 'rows',
            'fast_inconclusive_reasons', 'amber_limits',
        )
    }
    flags = {name: fields.get(name) for name in ('needs_rust', 'needs_ts')}
    if not all(isinstance(value, str) for value in texts.values()) or not all(
        isinstance(value, bool) for value in flags.values()
    ):
        return Err('a field is missing or has the wrong type')
    try:
        profile = FaultProfile(texts['profile'])
        tier = FaultTier(texts['tier'])
    except ValueError as error:
        return Err(str(error))
    rows = tuple(str(texts['rows']).split())
    if not rows:
        return Err('`rows` is empty')
    match parse_row_judges(
        rows, str(texts['fast_inconclusive_reasons']), str(texts['amber_limits'])
    ):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=row_judges):
            pass
    entry = FaultMatrixEntry(
        id=str(texts['id']),
        profile=profile,
        tier=tier,
        targets=tuple(str(texts['targets']).split()),
        rows=rows,
        row_judges=row_judges,
        needs_rust=bool(flags['needs_rust']),
        needs_ts=bool(flags['needs_ts']),
    )
    if entry.key != texts['key']:
        return Err(f'`key` {texts["key"]!r} is not `<profile>-<id>`')
    return Ok(entry)


# ------------------------------------------------- the judge policies on the wire
#
# The matrix and the fault-judge command carry the judge policy of each row in
# two texts of space-separated tokens: `fast_inconclusive_reasons` holds one
# `<row>=<reason>` token per declared reason of a default-bounds row, and
# `amber_limits` one `<row>=<doc_limit_ref>` token per row whose AMBER passes.
# A row with no token has UNDECLARED_ROW_JUDGE.


def render_row_judges(
    rows: Sequence[str], row_judges: Mapping[str, RowJudgePolicy]
) -> tuple[str, str]:
    """The `fast_inconclusive_reasons` and `amber_limits` texts of `rows`. Pure."""
    reasons: list[str] = []
    limits: list[str] = []
    for row in rows:
        judge = row_judges.get(row, UNDECLARED_ROW_JUDGE)
        match judge.provable_on:
            case DefaultBoundsOnly(fast_inconclusive_reasons=declared):
                reasons.extend(f'{row}={reason}' for reason in sorted(declared))
            case AnyProfile():
                pass
        match judge.amber:
            case AmberAllowed(doc_limit_ref=doc_limit_ref):
                limits.append(f'{row}={doc_limit_ref}')
            case AmberRefused():
                pass
    return ' '.join(reasons), ' '.join(limits)


def parse_row_judges(
    rows: Sequence[str], fast_inconclusive_reasons: str, amber_limits: str
) -> Result[dict[str, RowJudgePolicy], str]:
    """Reads the two texts of render_row_judges back. Every token must name a
    row of `rows`; a reason or a row's limit is refused when given twice. Pure."""
    match _row_tokens(rows, fast_inconclusive_reasons, FAST_INCONCLUSIVE_REASONS_KEY, VERDICT_REASON_PATTERN):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=reason_tokens):
            pass
    match _row_tokens(rows, amber_limits, 'amber_limits', DOC_LIMIT_REF_PATTERN):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=limit_tokens):
            pass
    reasons: dict[str, list[str]] = {}
    for row, reason in reason_tokens:
        reasons.setdefault(row, []).append(reason)
    limits: dict[str, str] = {}
    for row, doc_limit_ref in limit_tokens:
        if row in limits:
            return Err(f'`amber_limits` names the row {row!r} twice')
        limits[row] = doc_limit_ref
    judges: dict[str, RowJudgePolicy] = {}
    for row in rows:
        provable_on: ProvableOn = AnyProfile()
        if row in reasons:
            match _reason_set(reasons[row], f'`{FAST_INCONCLUSIVE_REASONS_KEY}` of {row}'):
                case Err(error=cause):
                    return Err(cause)
                case Ok(value=provable_on):
                    pass
        amber: AmberPolicy = AmberAllowed(limits[row]) if row in limits else AmberRefused()
        judge = RowJudgePolicy(provable_on, amber)
        if judge != UNDECLARED_ROW_JUDGE:
            judges[row] = judge
    return Ok(judges)


def _row_tokens(
    rows: Sequence[str], text: str, name: str, value_pattern: re.Pattern[str]
) -> Result[list[tuple[str, str]], str]:
    """The `<row>=<value>` tokens of `text`. Pure."""
    planned = set(rows)
    tokens: list[tuple[str, str]] = []
    for token in text.split():
        row, separator, value = token.partition('=')
        if not separator or row not in planned:
            return Err(f'`{name}` token {token!r} is not <row>=<value> of a row in `rows`')
        if value_pattern.fullmatch(value) is None:
            return Err(f'`{name}` token {token!r}: {value!r} is not a valid value')
        tokens.append((row, value))
    return Ok(tokens)


# ---------------------------------------------------------------- the fault judge
#
# One fault job passes only when its report.json is from the requested profile
# and commit, holds every expected row (the fault_row markers of the selected
# tests) and no other row, and every row passes:
#   GREEN                                                          pass
#   AMBER, the row allows AMBER and the report cites its limit     pass
#   INCONCLUSIVE on fast, the row requires default-bounds, and the
#     report's verdict reason is one the row declares              pass
#   AMBER or INCONCLUSIVE in any other case                        fail
#   RED, SETUP_FAILED, NOT_EXERCISED                               fail
#   any passing verdict with invariants_ok false                   fail


class Verdict(enum.Enum):
    """The verdict of one fault row (faults/tier1/harness/report.py)."""

    GREEN = 'GREEN'
    AMBER = 'AMBER'
    RED = 'RED'
    INCONCLUSIVE = 'INCONCLUSIVE'
    SETUP_FAILED = 'SETUP_FAILED'
    NOT_EXERCISED = 'NOT_EXERCISED'


VERDICT_NAMES = frozenset(verdict.value for verdict in Verdict)
# The verdicts that need a fault proof (validate_row_record of the harness).
PROOF_VERDICTS = frozenset({Verdict.GREEN, Verdict.AMBER, Verdict.RED})


@dataclass(frozen=True)
class ReasonRecorded:
    """`metrics.verdict_reason` of the row: the reason code of its verdict."""

    reason: str


@dataclass(frozen=True)
class NoReasonRecorded:
    """The row records no `metrics.verdict_reason`."""


type RecordedReason = ReasonRecorded | NoReasonRecorded


@dataclass(frozen=True)
class DocLimitCited:
    """`doc_limit_ref` of the row: the documented limit it cites."""

    doc_limit_ref: str


@dataclass(frozen=True)
class NoDocLimitCited:
    """The row cites no documented limit."""


type CitedDocLimit = DocLimitCited | NoDocLimitCited


@dataclass(frozen=True)
class FaultReportRow:
    """One row of report.json."""

    row: str
    verdict: Verdict
    calibrated: bool
    duration: timedelta
    invariants_ok: bool
    summary: str
    reason: RecordedReason
    doc_limit: CitedDocLimit


@dataclass(frozen=True)
class FaultReport:
    """report.json of one fault job. `profile` and `git_sha` are the recorded text."""

    profile: str
    git_sha: str
    rows: tuple[FaultReportRow, ...]


@dataclass(frozen=True)
class ReportFileMissing:
    path: str


@dataclass(frozen=True)
class ReportInvalid:
    path: str
    cause: str


@dataclass(frozen=True)
class ReportProfileMismatch:
    requested: FaultProfile
    recorded: str


@dataclass(frozen=True)
class ReportCommitMismatch:
    requested: str
    recorded: str


type ReportError = (
    ReportFileMissing | ReportInvalid | ReportProfileMismatch | ReportCommitMismatch
)


class RowOutcome(enum.Enum):
    """The judgement of one recorded row.

    AMBER: the row allows AMBER and the report cites its documented limit.
    INCONCLUSIVE_NEEDS_DEFAULT_BOUNDS: INCONCLUSIVE on fast with a verdict
    reason that the default-bounds row declares.
    AMBER_NOT_ALLOWED: AMBER on a row that allows no AMBER.
    AMBER_LIMIT_MISMATCH: AMBER that cites another limit than the row allows.
    INCONCLUSIVE_UNDECLARED_REASON: INCONCLUSIVE on fast on a default-bounds
    row, with a verdict reason that the row does not declare, or none.
    INCONCLUSIVE: INCONCLUSIVE on default-bounds, or on a row that proves on
    every profile."""

    GREEN = 'GREEN'
    AMBER = 'AMBER'
    INCONCLUSIVE_NEEDS_DEFAULT_BOUNDS = 'INCONCLUSIVE_NEEDS_DEFAULT_BOUNDS'
    RED = 'RED'
    SETUP_FAILED = 'SETUP_FAILED'
    NOT_EXERCISED = 'NOT_EXERCISED'
    AMBER_NOT_ALLOWED = 'AMBER_NOT_ALLOWED'
    AMBER_LIMIT_MISMATCH = 'AMBER_LIMIT_MISMATCH'
    INCONCLUSIVE_UNDECLARED_REASON = 'INCONCLUSIVE_UNDECLARED_REASON'
    INCONCLUSIVE = 'INCONCLUSIVE'
    INVARIANTS_FAILED = 'INVARIANTS_FAILED'
    UNEXPECTED_ROW = 'UNEXPECTED_ROW'


def row_outcome_passes(outcome: RowOutcome) -> bool:
    match outcome:
        case (
            RowOutcome.GREEN
            | RowOutcome.AMBER
            | RowOutcome.INCONCLUSIVE_NEEDS_DEFAULT_BOUNDS
        ):
            return True
        case (
            RowOutcome.RED
            | RowOutcome.SETUP_FAILED
            | RowOutcome.NOT_EXERCISED
            | RowOutcome.AMBER_NOT_ALLOWED
            | RowOutcome.AMBER_LIMIT_MISMATCH
            | RowOutcome.INCONCLUSIVE_UNDECLARED_REASON
            | RowOutcome.INCONCLUSIVE
            | RowOutcome.INVARIANTS_FAILED
            | RowOutcome.UNEXPECTED_ROW
        ):
            return False


@dataclass(frozen=True)
class JudgedRow:
    record: FaultReportRow
    outcome: RowOutcome


@dataclass(frozen=True)
class MissingRow:
    """An expected row that report.json does not hold (NO_RESULT)."""

    row: str


type RowJudgement = JudgedRow | MissingRow


@dataclass(frozen=True)
class FaultJobExpectation:
    """What one fault job must report: from its matrix entry and the run."""

    key: str
    profile: FaultProfile
    sha: str
    rows: tuple[str, ...]
    row_judges: Mapping[str, RowJudgePolicy]

    @classmethod
    def of_entry(cls, entry: FaultMatrixEntry, sha: str) -> FaultJobExpectation:
        return cls(entry.key, entry.profile, sha, entry.rows, entry.row_judges)


@dataclass(frozen=True)
class ReportRejected:
    expectation: FaultJobExpectation
    error: ReportError


@dataclass(frozen=True)
class ReportJudged:
    expectation: FaultJobExpectation
    rows: tuple[RowJudgement, ...]


type FaultJobJudgement = ReportRejected | ReportJudged


def judge_row(
    record: FaultReportRow, profile: FaultProfile, judge: RowJudgePolicy
) -> RowOutcome:
    """The outcome of one recorded expected row. Pure."""
    outcome = _verdict_outcome(record, profile, judge)
    if row_outcome_passes(outcome) and not record.invariants_ok:
        return RowOutcome.INVARIANTS_FAILED
    return outcome


def _verdict_outcome(
    record: FaultReportRow, profile: FaultProfile, judge: RowJudgePolicy
) -> RowOutcome:
    match record.verdict:
        case Verdict.GREEN:
            return RowOutcome.GREEN
        case Verdict.AMBER:
            return _amber_outcome(record.doc_limit, judge.amber)
        case Verdict.RED:
            return RowOutcome.RED
        case Verdict.SETUP_FAILED:
            return RowOutcome.SETUP_FAILED
        case Verdict.NOT_EXERCISED:
            return RowOutcome.NOT_EXERCISED
        case Verdict.INCONCLUSIVE:
            return _inconclusive_outcome(record.reason, profile, judge.provable_on)


def _amber_outcome(cited: CitedDocLimit, amber: AmberPolicy) -> RowOutcome:
    match amber:
        case AmberRefused():
            return RowOutcome.AMBER_NOT_ALLOWED
        case AmberAllowed(doc_limit_ref=allowed):
            match cited:
                case DocLimitCited(doc_limit_ref=doc_limit_ref) if doc_limit_ref == allowed:
                    return RowOutcome.AMBER
                case DocLimitCited() | NoDocLimitCited():
                    return RowOutcome.AMBER_LIMIT_MISMATCH


def _inconclusive_outcome(
    reason: RecordedReason, profile: FaultProfile, provable_on: ProvableOn
) -> RowOutcome:
    match profile:
        case FaultProfile.DEFAULT_BOUNDS:
            return RowOutcome.INCONCLUSIVE
        case FaultProfile.FAST:
            pass
    match provable_on:
        case AnyProfile():
            return RowOutcome.INCONCLUSIVE
        case DefaultBoundsOnly(fast_inconclusive_reasons=declared):
            match reason:
                case ReasonRecorded(reason=text) if text in declared:
                    return RowOutcome.INCONCLUSIVE_NEEDS_DEFAULT_BOUNDS
                case ReasonRecorded() | NoReasonRecorded():
                    return RowOutcome.INCONCLUSIVE_UNDECLARED_REASON


def judge_fault_job(
    expectation: FaultJobExpectation, report: Result[FaultReport, ReportError]
) -> FaultJobJudgement:
    """Judges one fault job's report against what the job must report. Pure."""
    match report:
        case Err(error=error):
            return ReportRejected(expectation, error)
        case Ok(value=parsed):
            pass
    if parsed.profile != expectation.profile.value:
        return ReportRejected(
            expectation, ReportProfileMismatch(expectation.profile, parsed.profile)
        )
    if parsed.git_sha != expectation.sha:
        return ReportRejected(
            expectation, ReportCommitMismatch(expectation.sha, parsed.git_sha)
        )
    recorded = {record.row: record for record in parsed.rows}
    judged: list[RowJudgement] = []
    for row in expectation.rows:
        record = recorded.get(row)
        if record is None:
            judged.append(MissingRow(row))
            continue
        judge = expectation.row_judges.get(row, UNDECLARED_ROW_JUDGE)
        judged.append(JudgedRow(record, judge_row(record, expectation.profile, judge)))
    expected = set(expectation.rows)
    judged.extend(
        JudgedRow(record, RowOutcome.UNEXPECTED_ROW)
        for record in parsed.rows
        if record.row not in expected
    )
    return ReportJudged(expectation, tuple(judged))


def fault_job_failures(judgement: FaultJobJudgement) -> list[str]:
    """One cause per failing row, or the cause of a rejected report. Empty: the job passes."""
    match judgement:
        case ReportRejected(error=error):
            return [describe_report_error(error)]
        case ReportJudged(rows=rows):
            failures: list[str] = []
            for row in rows:
                match row:
                    case MissingRow(row=row_id):
                        failures.append(f'{row_id}: NO_RESULT (not in report.json)')
                    case JudgedRow(record=record, outcome=outcome):
                        if not row_outcome_passes(outcome):
                            failures.append(
                                f'{record.row}: {outcome.value}{_recorded_detail(record)}'
                            )
            return failures


def _recorded_detail(record: FaultReportRow) -> str:
    """The verdict reason of an INCONCLUSIVE row and the cited limit of an AMBER row."""
    match record.verdict:
        case Verdict.INCONCLUSIVE:
            match record.reason:
                case ReasonRecorded(reason=reason):
                    return f' (verdict reason {reason})'
                case NoReasonRecorded():
                    return ' (no verdict reason recorded)'
        case Verdict.AMBER:
            match record.doc_limit:
                case DocLimitCited(doc_limit_ref=doc_limit_ref):
                    return f' (cites {doc_limit_ref})'
                case NoDocLimitCited():
                    return ' (cites no doc limit)'
        case Verdict.GREEN | Verdict.RED | Verdict.SETUP_FAILED | Verdict.NOT_EXERCISED:
            return ''


def describe_report_error(error: ReportError) -> str:
    match error:
        case ReportFileMissing(path=path):
            return f'NO_RESULT: {path} does not exist (the job was cancelled, timed out, or failed before pytest wrote it)'
        case ReportInvalid(path=path, cause=cause):
            return f'REPORT_INVALID: {path}: {cause}'
        case ReportProfileMismatch(requested=requested, recorded=recorded):
            return f'PROFILE_MISMATCH: the run requested {requested.value}, report.json records {recorded!r}'
        case ReportCommitMismatch(requested=requested, recorded=recorded):
            return f'COMMIT_MISMATCH: the run tests {requested}, report.json records {recorded!r}'


def read_fault_report(path: Path) -> Result[FaultReport, ReportError]:
    """Reads and parses one report.json. A missing file is ReportFileMissing."""
    subject = str(path)
    if not path.is_file():
        return Err(ReportFileMissing(subject))
    try:
        size = path.stat().st_size
        if size > MAX_FAULT_REPORT_BYTES:
            return Err(
                ReportInvalid(subject, f'{size} bytes; the bound is {MAX_FAULT_REPORT_BYTES}')
            )
        text = path.read_bytes().decode('utf-8')
    except (OSError, UnicodeDecodeError) as error:
        return Err(ReportInvalid(subject, f'cannot be read as UTF-8: {error}'))
    return parse_fault_report(text, subject)


def parse_fault_report(text: str, subject: str) -> Result[FaultReport, ReportError]:
    """Parses the text of report.json. Every field the judge reads is checked. Pure."""
    try:
        payload: Any = json.loads(text)
    except json.JSONDecodeError as error:
        return Err(ReportInvalid(subject, f'not JSON: {error}'))
    if not isinstance(payload, dict):
        return Err(ReportInvalid(subject, 'the top level is not an object'))
    document = cast(dict[str, Any], payload)
    profile = document.get('profile')
    git_sha = document.get('git_sha')
    raw_rows: Any = document.get('rows')
    if not isinstance(profile, str) or not isinstance(git_sha, str):
        return Err(ReportInvalid(subject, '`profile` and `git_sha` must be strings'))
    if not isinstance(raw_rows, list):
        return Err(ReportInvalid(subject, '`rows` must be a list'))
    items = cast(list[Any], raw_rows)
    if len(items) > MAX_FAULT_REPORT_ROWS:
        return Err(
            ReportInvalid(subject, f'{len(items)} rows; the bound is {MAX_FAULT_REPORT_ROWS}')
        )
    rows: list[FaultReportRow] = []
    seen: set[str] = set()
    for position, item in enumerate(items, start=1):
        match _parse_report_row(item):
            case Err(error=cause):
                return Err(ReportInvalid(subject, f'row {position}: {cause}'))
            case Ok(value=row):
                pass
        if row.row in seen:
            return Err(ReportInvalid(subject, f'row {position}: the row {row.row!r} occurs twice'))
        seen.add(row.row)
        rows.append(row)
    return Ok(FaultReport(profile, git_sha, tuple(rows)))


def _parse_report_row(item: Any) -> Result[FaultReportRow, str]:
    """One entry of `rows`. The proof rules of validate_row_record are checked
    again: GREEN, AMBER and RED name a fault proof; AMBER cites a doc limit."""
    if not isinstance(item, dict):
        return Err('not an object')
    fields = cast(dict[str, Any], item)
    row = fields.get('row')
    verdict_text = fields.get('verdict')
    duration = fields.get('duration_s')
    if not isinstance(row, str) or row == '':
        return Err('`row` must be a non-empty string')
    if not isinstance(verdict_text, str) or verdict_text not in VERDICT_NAMES:
        return Err(f'{row}: `verdict` {verdict_text!r} is not one of {sorted(VERDICT_NAMES)}')
    verdict = Verdict(verdict_text)
    for name in ('calibrated', 'invariants_ok'):
        if not isinstance(fields.get(name), bool):
            return Err(f'{row}: `{name}` must be a boolean')
    if not isinstance(fields.get('summary'), str):
        return Err(f'{row}: `summary` must be a string')
    if (
        isinstance(duration, bool)
        or not isinstance(duration, (int, float))
        or not math.isfinite(duration)
        or duration < 0
    ):
        return Err(f'{row}: `duration_s` must be a finite number, zero or more')
    proof = fields.get('fault_proof')
    doc_limit = fields.get('doc_limit_ref')
    if verdict in PROOF_VERDICTS and not (isinstance(proof, str) and proof.strip()):
        return Err(f'{row}: {verdict.value} needs a non-empty `fault_proof`')
    if verdict is Verdict.AMBER and not (isinstance(doc_limit, str) and doc_limit.strip()):
        return Err(f'{row}: AMBER needs a non-empty `doc_limit_ref`')
    match _cited_doc_limit(doc_limit):
        case Err(error=cause):
            return Err(f'{row}: {cause}')
        case Ok(value=cited):
            pass
    match _recorded_reason(fields.get('metrics')):
        case Err(error=cause):
            return Err(f'{row}: {cause}')
        case Ok(value=reason):
            pass
    return Ok(
        FaultReportRow(
            row=row,
            verdict=verdict,
            calibrated=bool(fields['calibrated']),
            duration=timedelta(seconds=float(duration)),
            invariants_ok=bool(fields['invariants_ok']),
            summary=str(fields['summary']),
            reason=reason,
            doc_limit=cited,
        )
    )


def _cited_doc_limit(doc_limit: Any) -> Result[CitedDocLimit, str]:
    """`doc_limit_ref`: null or blank cites nothing. Pure."""
    match doc_limit:
        case None:
            return Ok(NoDocLimitCited())
        case str() if doc_limit.strip():
            return Ok(DocLimitCited(doc_limit))
        case str():
            return Ok(NoDocLimitCited())
        case _:
            return Err('`doc_limit_ref` must be a string or null')


def _recorded_reason(metrics: Any) -> Result[RecordedReason, str]:
    """`metrics.verdict_reason`: absent or null records no reason. Pure."""
    if not isinstance(metrics, dict):
        return Err('`metrics` must be an object')
    reason = cast(dict[str, Any], metrics).get('verdict_reason')
    match reason:
        case None:
            return Ok(NoReasonRecorded())
        case str():
            return Ok(ReasonRecorded(reason))
        case _:
            return Err('`metrics.verdict_reason` must be a string or null')


def render_fault_judgements(judgements: Sequence[FaultJobJudgement]) -> list[str]:
    """Markdown tables of the fault jobs, one per profile, in plan order."""
    lines: list[str] = []
    for profile in FaultProfile:
        of_profile = [j for j in judgements if j.expectation.profile is profile]
        if not of_profile:
            continue
        lines += [
            '',
            f'## Fault rows: `{profile.value}` ({len(of_profile)} jobs)',
            '',
            '| Job | Row | Verdict | Judge | Calibrated | Duration | Invariants | Summary |',
            '|---|---|---|---|---|---|---|---|',
        ]
        for judgement in of_profile:
            lines += _fault_job_lines(judgement)
    return lines


def _fault_job_lines(judgement: FaultJobJudgement) -> list[str]:
    key = judgement.expectation.key
    match judgement:
        case ReportRejected(error=error):
            cause = _table_text(describe_report_error(error))
            return [f'| `{key}` | - | - | **fail** | - | - | - | {cause} |']
        case ReportJudged(rows=rows):
            lines: list[str] = []
            for row in rows:
                match row:
                    case MissingRow(row=row_id):
                        lines.append(
                            f'| `{key}` | `{row_id}` | NO_RESULT | **fail** | - | - | - | not in report.json |'
                        )
                    case JudgedRow(record=record, outcome=outcome):
                        verdict = 'pass' if row_outcome_passes(outcome) else '**fail**'
                        detail = _table_text(_recorded_detail(record))
                        lines.append(
                            f'| `{key}` | `{record.row}` | **{record.verdict.value}** '
                            f'| {verdict} ({outcome.value}){detail} '
                            f'| {"yes" if record.calibrated else "no"} '
                            f'| {record.duration.total_seconds():.1f}s '
                            f'| {"ok" if record.invariants_ok else "FAIL"} '
                            f'| {_table_text(record.summary)} |'
                        )
            return lines


def _table_text(text: str) -> str:
    return text.replace('|', '/').replace('\n', ' ')


# ---------------------------------------------------------------- the scope


class ScopeMode(enum.Enum):
    """The `scope` input of the workflow."""

    CHANGED = 'changed'
    FULL = 'full'


@dataclass(frozen=True)
class EveryPath:
    """Scope `full`: every job and every revert check is in scope."""


@dataclass(frozen=True)
class ChangedSince:
    """Scope `changed`: the paths that differ between `base` and the tested
    commit. `base` is a commit id."""

    base: str
    paths: tuple[str, ...]


type ScopeBasis = EveryPath | ChangedSince


@dataclass(frozen=True)
class ScopeError:
    """The changed paths cannot be read. `subject` names the ref or command."""

    subject: str
    cause: str


# The jobs that the scope selects, in workflow order. A job that needs
# another job comes after it.
SCOPED_JOBS = (
    'static-checks',
    'rust-core',
    'rust-client',
    'rust-e2e',
    'python-wheel',
    'python',
    'typescript-addon',
    'typescript-unit',
    'typescript-native',
    'crossclient',
    'docs-website',
    'fault-unit',
)

# The scoped jobs that a scoped job downloads from or waits for. The job graph
# test holds this table equal to the `needs` of the workflow.
SCOPED_JOB_NEEDS: Mapping[str, tuple[str, ...]] = {
    'python': ('python-wheel',),
    'typescript-unit': ('typescript-addon',),
    'typescript-native': ('typescript-addon',),
    'crossclient': ('python-wheel', 'typescript-addon'),
    'fault-unit': ('python-wheel',),
}

BASE_REF = 'origin/0.11.0'
MAX_CHANGED_PATHS = 100_000
GIT_TIMEOUT = timedelta(minutes=2)


@dataclass(frozen=True)
class PathRule:
    """`pattern` ends in `/` for a folder, or is the exact path of a file."""

    pattern: str
    jobs: tuple[str, ...]

    def matches(self, path: str) -> bool:
        if self.pattern.endswith('/'):
            return path.startswith(self.pattern)
        return path == self.pattern


# The first rule that matches a path decides. A folder rule names the jobs
# that read the folder; the jobs are listed in full, never added to a rule
# below.
PATH_RULES: tuple[PathRule, ...] = (
    # Only the revert-check plan reads these two files.
    PathRule('ci/revert-checks.toml', ()),
    PathRule('ci/revert-checks-merged.toml', ()),
    # A change of the CI or of the toolchain proves itself on every job. The
    # core feeds every client.
    PathRule('.github/', SCOPED_JOBS),
    PathRule('ci/', SCOPED_JOBS),
    PathRule('core/', SCOPED_JOBS),
    PathRule('Cargo.toml', SCOPED_JOBS),
    PathRule('Cargo.lock', SCOPED_JOBS),
    PathRule('rust-toolchain', SCOPED_JOBS),
    PathRule('rust-toolchain.toml', SCOPED_JOBS),
    # The Rust client: the workspace checks and its suites.
    PathRule(
        'clients/rust/',
        ('static-checks', 'rust-client', 'rust-e2e', 'crossclient'),
    ),
    # The bridge and the generator are workspace crates: static-checks and
    # rust-core build and test them, and the wheel or the addon builds them.
    PathRule(
        'clients/python/bridge/',
        ('static-checks', 'rust-core', 'python-wheel', 'python', 'crossclient', 'fault-unit'),
    ),
    PathRule(
        'clients/python/codegen/',
        ('static-checks', 'rust-core', 'python-wheel', 'python', 'crossclient', 'fault-unit'),
    ),
    PathRule(
        'clients/python/',
        ('static-checks', 'python-wheel', 'python', 'crossclient', 'fault-unit'),
    ),
    PathRule(
        'clients/typescript/bridge/',
        (
            'static-checks',
            'rust-core',
            'typescript-unit',
            'typescript-addon',
            'typescript-native',
            'crossclient',
        ),
    ),
    PathRule(
        'clients/typescript/codegen/',
        (
            'static-checks',
            'rust-core',
            'typescript-unit',
            'typescript-addon',
            'typescript-native',
            'crossclient',
        ),
    ),
    PathRule(
        'clients/typescript/',
        (
            'static-checks',
            'typescript-unit',
            'typescript-addon',
            'typescript-native',
            'crossclient',
        ),
    ),
    PathRule('crossclient/', ('crossclient',)),
    PathRule('faults/', ('fault-unit',)),
    # The code blocks of a docs page are built by the job of its language:
    # the Rust blocks by static-checks, the TypeScript blocks by
    # typescript-unit, the Python blocks of every page by python.
    PathRule('website/src/content/docs/rust/', ('docs-website', 'static-checks', 'python')),
    PathRule(
        'website/src/content/docs/typescript/',
        ('docs-website', 'typescript-unit', 'python'),
    ),
    PathRule('website/src/content/docs/', ('docs-website', 'python')),
    PathRule('website/', ('docs-website',)),
    # static-checks builds and tests the contract tool.
    PathRule('tools/', ('static-checks',)),
    PathRule('rustfmt.toml', ('static-checks',)),
    PathRule('clippy.toml', ('static-checks',)),
    # No job reads these root files; the site build is the nearest check of a
    # text that the site shows.
    PathRule('CHANGELOG.md', ('docs-website',)),
    PathRule('CONTRIBUTING.md', ('docs-website',)),
    PathRule('README.md', ('docs-website',)),
    # The pictures of the README.
    PathRule('docs/', ('docs-website',)),
    PathRule('LICENSE', ('docs-website',)),
    # The licences that the notices accept: static-checks builds the crates that they name.
    PathRule('licences/', ('static-checks',)),
    PathRule('.gitignore', ('docs-website',)),
)


@dataclass(frozen=True)
class ScopedJobs:
    """The jobs that a scope selects, with their needs, in workflow order.
    `unmatched`: the paths that no rule names; they select every job."""

    jobs: tuple[str, ...]
    unmatched: tuple[str, ...]


def close_over_needs(jobs: Sequence[str]) -> tuple[str, ...]:
    """`jobs` and every scoped job that they need, in workflow order. Pure."""
    selected = set(jobs)
    for _ in range(len(SCOPED_JOBS)):
        needed = {need for job in selected for need in SCOPED_JOB_NEEDS.get(job, ())}
        if needed <= selected:
            break
        selected |= needed
    assert selected <= set(SCOPED_JOBS), f'unknown scoped jobs {sorted(selected - set(SCOPED_JOBS))}'
    return tuple(job for job in SCOPED_JOBS if job in selected)


def select_jobs(basis: ScopeBasis) -> ScopedJobs:
    """The jobs that the basis puts in scope. A path that no rule matches
    selects every job and is named in `unmatched`. Pure."""
    match basis:
        case EveryPath():
            return ScopedJobs(SCOPED_JOBS, ())
        case ChangedSince(paths=paths):
            pass
    selected: set[str] = set()
    unmatched: list[str] = []
    for path in paths:
        rule = next((rule for rule in PATH_RULES if rule.matches(path)), None)
        if rule is None:
            unmatched.append(path)
            selected.update(SCOPED_JOBS)
        else:
            selected.update(rule.jobs)
    return ScopedJobs(close_over_needs(tuple(selected)), tuple(unmatched))


def jobs_of_run(selection: ScopedJobs, only_faults: bool, has_fault_rows: bool) -> tuple[str, ...]:
    """The scoped jobs that the run starts. `only_faults` runs the fault-unit
    job and its needs only; a run with fault rows also needs the wheel, which
    the `fault` jobs install. Pure."""
    if only_faults:
        return close_over_needs(('fault-unit',))
    if has_fault_rows:
        return close_over_needs((*selection.jobs, 'python-wheel'))
    return selection.jobs


REVERT_CHECK_FILES = frozenset({'ci/revert-checks.toml', 'ci/revert-checks-merged.toml'})


def changes_how_a_revert_check_runs(path: str) -> bool:
    """True for a path under `.github/` or `ci/` other than the two
    revert-check files: the workflows, the plan and run script, and the CI
    scripts that a check command calls. Pure."""
    return path.startswith(('.github/', 'ci/')) and path not in REVERT_CHECK_FILES


def select_revert_checks(
    checks: Sequence[RevertCheck],
    basis: ScopeBasis,
    base_checks: Mapping[str, RevertCheck],
) -> list[RevertCheck]:
    """The checks to run, in file order. Scope `full` selects every check.
    Scope `changed` selects every check when a changed path is under
    `.github/` or `ci/` (other than the two revert-check files), because such
    a change can change how a check runs. Otherwise it selects a check whose
    `file` is a changed path, and a check whose entry is new or differs from
    the entry of the same id in `base_checks`. Pure."""
    match basis:
        case EveryPath():
            return list(checks)
        case ChangedSince(paths=paths):
            changed = frozenset(paths)
    if any(changes_how_a_revert_check_runs(path) for path in changed):
        return list(checks)
    return [
        check
        for check in checks
        if check.file.as_posix() in changed or base_checks.get(check.id) != check
    ]


def _git(repository: Path, arguments: Sequence[str]) -> Result[str, ScopeError]:
    command = ['git', '-C', str(repository), *arguments]
    subject = ' '.join(command[3:])
    try:
        finished = subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding='utf-8',
            errors='replace',
            timeout=GIT_TIMEOUT.total_seconds(),
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return Err(ScopeError(f'git {subject}', f'did not finish: {error}'))
    if finished.returncode != 0:
        return Err(
            ScopeError(f'git {subject}', f'exit {finished.returncode}: {finished.stderr.strip()}')
        )
    return Ok(finished.stdout)


def resolve_base(repository: Path, since: str, sha: str) -> Result[str, ScopeError]:
    """The commit that the changed paths start from: the merge base of the
    tested commit `sha` and `since`. An empty `since` means BASE_REF. A
    `since` that is not a commit is tried as a remote branch of origin."""
    candidates = (BASE_REF,) if since == '' else (since, f'origin/{since}')
    failures: list[str] = []
    for candidate in candidates:
        match _git(repository, ['rev-parse', '--verify', '--quiet', f'{candidate}^{{commit}}']):
            case Err(error=error):
                failures.append(error.cause)
                continue
            case Ok(value=resolved):
                pass
        match _git(repository, ['merge-base', resolved.strip(), sha]):
            case Err(error=error):
                return Err(
                    ScopeError(
                        f'since {candidate}',
                        f'no merge base with the tested commit {sha}: {error.cause}',
                    )
                )
            case Ok(value=base):
                return Ok(base.strip())
    shown = BASE_REF if since == '' else since
    return Err(
        ScopeError(
            f'since {shown}',
            'does not resolve to a commit in this checkout; pass a commit id or a branch of the repository',
        )
    )


def changed_paths(repository: Path, base: str, sha: str) -> Result[ChangedSince, ScopeError]:
    """The paths that differ between `base` and `sha`, both sides of a rename
    included. Reads the repository; writes nothing."""
    match _git(repository, ['diff', '--name-only', '--no-renames', '-z', base, sha]):
        case Err(error=error):
            return Err(error)
        case Ok(value=output):
            pass
    paths = sorted({path for path in output.split('\0') if path})
    if len(paths) > MAX_CHANGED_PATHS:
        return Err(
            ScopeError(
                f'git diff {base} {sha}',
                f'{len(paths)} changed paths; the bound is {MAX_CHANGED_PATHS}; run scope full',
            )
        )
    return Ok(ChangedSince(base, tuple(paths)))


def read_scope_basis(
    repository: Path, mode: ScopeMode, since: str, sha: str
) -> Result[ScopeBasis, ScopeError]:
    """The basis of the scope. Scope `full` reads no git data."""
    match mode:
        case ScopeMode.FULL:
            return Ok(EveryPath())
        case ScopeMode.CHANGED:
            pass
    match resolve_base(repository, since, sha):
        case Err(error=error):
            return Err(error)
        case Ok(value=base):
            return changed_paths(repository, base, sha)


def read_base_checks(
    repository: Path, base: str, check_file: Path
) -> Mapping[str, RevertCheck]:
    """The entries of the revert-check file at `base`, by id. A file that is
    missing or invalid at `base` yields no entry: every entry then counts as
    new and is selected."""
    shown = _git(repository, ['show', f'{base}:{check_file.as_posix()}'])
    match shown:
        case Err():
            return {}
        case Ok(value=text):
            pass
    with tempfile.TemporaryDirectory() as folder:
        base_file = Path(folder) / 'revert-checks.toml'
        base_file.write_text(text, encoding='utf-8')
        match load_checks(base_file):
            case Err():
                return {}
            case Ok(value=checks):
                return {check.id: check for check in checks}


def scope_output_name(job: str) -> str:
    return 'run_' + job.replace('-', '_')


def scope_outputs(
    mode: ScopeMode, basis: ScopeBasis, selection: ScopedJobs, run_jobs: Sequence[str]
) -> dict[str, str]:
    """The $GITHUB_OUTPUT entries of the scope command. Pure."""
    match basis:
        case EveryPath():
            base, count = '', 0
        case ChangedSince(base=base, paths=paths):
            count = len(paths)
    outputs = {
        'scope_mode': mode.value,
        'scope_base': base,
        'changed_count': str(count),
        'scope_jobs': json.dumps(list(run_jobs)),
        'unmatched_paths': json.dumps(list(selection.unmatched)),
    }
    for job in SCOPED_JOBS:
        outputs[scope_output_name(job)] = 'true' if job in run_jobs else 'false'
    return outputs


def command_scope(
    repository: Path,
    mode: ScopeMode,
    since: str,
    sha: str,
    only_faults: bool,
    fault_rows: str,
) -> int:
    match read_scope_basis(repository, mode, since, sha):
        case Err(error=error):
            print(f'::error::scope: {error.subject}: {error.cause}', flush=True)
            return 1
        case Ok(value=basis):
            pass
    selection = select_jobs(basis)
    run_jobs = jobs_of_run(selection, only_faults, fault_rows != '')
    _write_github_output(scope_outputs(mode, basis, selection, run_jobs))
    match basis:
        case EveryPath():
            print('scope full: every job and every revert check')
        case ChangedSince(base=base, paths=paths):
            print(f'scope changed since {base}: {len(paths)} changed paths')
            for path in paths:
                print(f'  {path}')
    for path in selection.unmatched:
        print(
            f'::notice::scope: no rule names the path {path}; every job is in scope',
            flush=True,
        )
    print(f'jobs in scope: {list(run_jobs)}')
    print(f'jobs out of scope: {[job for job in SCOPED_JOBS if job not in run_jobs]}')
    return 0


# ---------------------------------------------------------------- the summary


class JobResult(enum.Enum):
    """The `result` of a job in the `needs` context."""

    SUCCESS = 'success'
    FAILURE = 'failure'
    CANCELLED = 'cancelled'
    SKIPPED = 'skipped'


class StepStatus(enum.Enum):
    """The second column of steps.tsv (group-verify-step.sh). UNREADABLE: a
    line that the summary cannot read."""

    PASS = 'pass'
    FAIL = 'fail'
    SKIPPED = 'skipped'
    UNREADABLE = 'unreadable'


@dataclass(frozen=True)
class StepRecord:
    step_id: str
    status: StepStatus
    detail: str


class SuiteScope(enum.Enum):
    """Whether the run holds the suites and revert checks (`only_faults`)."""

    ALL_SUITES = 'all-suites'
    FAULTS_ONLY = 'faults-only'


@dataclass(frozen=True)
class NoFaultRows:
    """`fault_rows` is empty: no fault job runs."""


@dataclass(frozen=True)
class FaultRowsPlanned:
    entries: tuple[FaultMatrixEntry, ...]


@dataclass(frozen=True)
class FaultRowsNotPlanned:
    """`fault_rows` is set, and no usable matrix exists (fault-plan failed)."""

    cause: str


type FaultScope = NoFaultRows | FaultRowsPlanned | FaultRowsNotPlanned


@dataclass(frozen=True)
class RunScope:
    """`scoped_jobs`: the scoped jobs that this run starts (SCOPED_JOBS)."""

    suites: SuiteScope
    faults: FaultScope
    scoped_jobs: tuple[str, ...]


@dataclass(frozen=True)
class FullScopeNote:
    """The summary note of a run with scope `full`."""


@dataclass(frozen=True)
class ChangedScopeNote:
    """The summary note of a run with scope `changed`."""

    base: str
    changed_count: int


type ScopeNote = FullScopeNote | ChangedScopeNote


@dataclass(frozen=True)
class GateFailure:
    """One reason that the run fails. `subject` names the job, check or fault job."""

    subject: str
    cause: str


# The job that every run needs, and the job of the suites (not only_faults)
# that no scope removes. The other jobs of the suites are SCOPED_JOBS.
ALWAYS_REQUIRED_JOBS = ('resolve',)
SUITE_JOBS = ('revert-plan',)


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


def read_scoped_jobs(scope_jobs: str) -> Result[tuple[str, ...], str]:
    """The jobs of SCOPE_JOBS (a JSON list of SCOPED_JOBS names). Pure."""
    try:
        listed: Any = json.loads(scope_jobs)
    except json.JSONDecodeError as error:
        return Err(f'SCOPE_JOBS is not JSON: {error}')
    if not isinstance(listed, list) or not all(isinstance(job, str) for job in listed):
        return Err('SCOPE_JOBS is not a list of job names')
    names: list[str] = listed
    unknown = sorted(set(names) - set(SCOPED_JOBS))
    if unknown:
        return Err(f'SCOPE_JOBS names unknown jobs {unknown}')
    return Ok(tuple(job for job in SCOPED_JOBS if job in names))


def read_scope_note(mode: str, base: str, changed_count: str) -> Result[ScopeNote, str]:
    """The summary note from SCOPE_MODE, SCOPE_BASE and SCOPE_CHANGED_COUNT. Pure."""
    match mode:
        case ScopeMode.FULL.value:
            return Ok(FullScopeNote())
        case ScopeMode.CHANGED.value:
            pass
        case other:
            return Err(f'SCOPE_MODE is {other!r}, not changed or full')
    if not changed_count.isdecimal():
        return Err(f'SCOPE_CHANGED_COUNT is {changed_count!r}, not a count')
    return Ok(ChangedScopeNote(base, int(changed_count)))


def read_run_scope(
    only_faults: str, fault_rows: str, fault_matrix: str, scope_jobs: str
) -> Result[RunScope, str]:
    """The scope of the run from its inputs and the fault-plan matrix. Pure.
    An empty `fault_rows` skips fault-plan, as the workflow's `if` does."""
    match read_scoped_jobs(scope_jobs):
        case Err(error=cause):
            return Err(cause)
        case Ok(value=scoped_jobs):
            pass
    match only_faults:
        case 'true':
            suites = SuiteScope.FAULTS_ONLY
        case 'false':
            suites = SuiteScope.ALL_SUITES
        case other:
            return Err(f'ONLY_FAULTS is {other!r}, not true or false')
    if fault_rows == '':
        return Ok(RunScope(suites, NoFaultRows(), scoped_jobs))
    if fault_matrix == '':
        return Ok(
            RunScope(
                suites,
                FaultRowsNotPlanned('fault-plan wrote no matrix for the selector'),
                scoped_jobs,
            )
        )
    match parse_fault_matrix(fault_matrix):
        case Err(error=cause):
            return Ok(RunScope(suites, FaultRowsNotPlanned(cause), scoped_jobs))
        case Ok(value=entries):
            return Ok(RunScope(suites, FaultRowsPlanned(entries), scoped_jobs))


def out_of_scope_jobs(scope: RunScope, required: Sequence[str]) -> frozenset[str]:
    """The scoped jobs that the scope leaves out of a run with suites. Pure."""
    match scope.suites:
        case SuiteScope.ALL_SUITES:
            return frozenset(SCOPED_JOBS) - frozenset(required)
        case SuiteScope.FAULTS_ONLY:
            return frozenset()


def required_jobs(scope: RunScope, planned_revert_ids: Sequence[str]) -> tuple[str, ...]:
    """The jobs that must end `success` in a run of this scope. Pure."""
    match scope.suites:
        case SuiteScope.ALL_SUITES:
            suites = SUITE_JOBS + tuple(
                f'revert-{number}'
                for number, part in enumerate(split_revert_ids(planned_revert_ids), start=1)
                if part
            )
        case SuiteScope.FAULTS_ONLY:
            suites = ()
    match scope.faults:
        case NoFaultRows():
            faults: tuple[str, ...] = ()
        case FaultRowsNotPlanned():
            faults = ('fault-plan',)
        case FaultRowsPlanned(entries=entries):
            faults = (
                ('fault-plan', 'fault')
                + (('rust-fault-worker',) if any(e.needs_rust for e in entries) else ())
                + (('typescript-addon',) if any(e.needs_ts for e in entries) else ())
            )
    return tuple(dict.fromkeys(ALWAYS_REQUIRED_JOBS + scope.scoped_jobs + suites + faults))


def gate_failures(
    jobs: Mapping[str, JobResult],
    required: Sequence[str],
    scope: RunScope,
    checks: Mapping[str, CheckResult | None],
    fault_judgements: Sequence[FaultJobJudgement],
) -> list[GateFailure]:
    """Every reason that the run fails. Empty: the run passes. Pure."""
    failures: list[GateFailure] = []
    for job, result in jobs.items():
        match result:
            case JobResult.FAILURE | JobResult.CANCELLED:
                failures.append(GateFailure(job, f'the job ended {result.value}'))
            case JobResult.SUCCESS | JobResult.SKIPPED:
                pass
    for job in required:
        match jobs.get(job):
            case None:
                failures.append(
                    GateFailure(job, 'this run requires the job, and it is not in the needs of summary')
                )
            case JobResult.SKIPPED:
                failures.append(GateFailure(job, 'this run requires the job, and it was skipped'))
            case JobResult.SUCCESS | JobResult.FAILURE | JobResult.CANCELLED:
                pass
    for identifier, check in checks.items():
        match check:
            case None:
                failures.append(GateFailure(f'revert {identifier}', 'NO_RESULT'))
            case CheckResult(outcome=Outcome.CAUGHT):
                pass
            case CheckResult(outcome=outcome):
                failures.append(GateFailure(f'revert {identifier}', outcome.value))
    match scope.faults:
        case FaultRowsNotPlanned(cause=cause):
            failures.append(GateFailure('fault-plan', cause))
        case NoFaultRows() | FaultRowsPlanned():
            pass
    for judgement in fault_judgements:
        failures.extend(
            GateFailure(f'fault {judgement.expectation.key}', cause)
            for cause in fault_job_failures(judgement)
        )
    return failures


def read_step_records(artifacts: Path) -> dict[str, list[StepRecord]]:
    """The steps.tsv of each job, by job id (the folder name)."""
    records: dict[str, list[StepRecord]] = {}
    for table in sorted(artifacts.glob('group-verify-*/*/steps.tsv')):
        job = table.parent.name
        for line in table.read_text(encoding='utf-8').splitlines():
            fields = line.split('\t')
            if len(fields) < 3:
                records.setdefault(job, []).append(
                    StepRecord(fields[0], StepStatus.UNREADABLE, line)
                )
                continue
            try:
                status = StepStatus(fields[1])
            except ValueError:
                status = StepStatus.UNREADABLE
            records.setdefault(job, []).append(StepRecord(fields[0], status, fields[2]))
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


def judge_fault_artifacts(
    artifacts: Path, scope: RunScope, sha: str
) -> list[FaultJobJudgement]:
    """Judges the report.json of every planned fault job, in plan order."""
    match scope.faults:
        case NoFaultRows() | FaultRowsNotPlanned():
            return []
        case FaultRowsPlanned(entries=entries):
            return [
                judge_fault_job(
                    FaultJobExpectation.of_entry(entry, sha),
                    read_fault_report(
                        artifacts / f'group-verify-fault-{entry.key}' / 'report.json'
                    ),
                )
                for entry in entries
            ]


def _step_cell(steps: Sequence[StepRecord]) -> str:
    cells: list[str] = []
    for step in steps:
        match step.status:
            case StepStatus.PASS:
                pass
            case StepStatus.FAIL:
                cells.append(f'`{step.step_id}` (exit {step.detail})')
            case StepStatus.SKIPPED:
                cells.append(f'`{step.step_id}` (skipped: {_table_text(step.detail)})')
            case StepStatus.UNREADABLE:
                cells.append(f'`{step.step_id}` (unreadable line: {_table_text(step.detail)})')
    return ', '.join(cells) or '-'


def render_summary(
    jobs: Mapping[str, JobResult],
    steps: Mapping[str, list[StepRecord]],
    checks: Mapping[str, CheckResult | None],
    ref: str,
    sha: str,
    *,
    fault_judgements: Sequence[FaultJobJudgement] = (),
    failures: Sequence[GateFailure] = (),
    scope_note: ScopeNote = FullScopeNote(),
    out_of_scope: frozenset[str] = frozenset(),
) -> str:
    """The Markdown summary of the run. `checks` holds the planned checks; it
    is empty when the plan lists none and when the plan job did not succeed.
    A skipped job of `out_of_scope` shows `out of scope` as its result."""
    lines = [f'# Group verify: `{ref}` at `{sha}`', '']
    match scope_note:
        case FullScopeNote():
            lines.append('Scope: full')
        case ChangedScopeNote(base=base, changed_count=count):
            lines += [
                'Scope: changed',
                f'Since: `{base}`',
                f'Changed paths: {count}',
            ]
    lines += ['', '| Job | Result | Steps not passed |', '|---|---|---|']
    for job, result in jobs.items():
        shown = (
            'out of scope'
            if result is JobResult.SKIPPED and job in out_of_scope
            else result.value
        )
        lines.append(f'| {job} | {shown} | {_step_cell(steps.get(job, []))} |')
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
    else:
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
    lines += render_fault_judgements(fault_judgements)
    lines += ['', '## Gate', '']
    if failures:
        lines += [f'The run fails ({len(failures)}):', '']
        lines += [f'- `{f.subject}`: {_table_text(f.cause)}' for f in failures]
    else:
        lines.append('The run passes.')
    return '\n'.join(lines) + '\n'


# ---------------------------------------------------------------- stale functions

# The baseline files run first, in the order of their numbers.
BASELINE_DIRECTORY = Path('core/store/baseline')
# The source that says which migrations run after the baseline, and in which
# order: the constant LATER_MIGRATIONS names the file of each text.
MIGRATIONS_SOURCE = Path('core/store/src/broker/migrations.rs')
LATER_MIGRATIONS = re.compile(
    r'const LATER_MIGRATIONS: &\[LaterMigration\] = &\[(.*?)\];', re.DOTALL
)
MIGRATION_TEXT = re.compile(r'\bsql: include_str!\(\s*"([^"]+)"\s*\)')
MIGRATION_NUMBER = re.compile(r'^(\d+)_.*\.sql$')
_NAME = r'(?:"?\w+"?\s*\.\s*)?"?(\w+)"?'
CREATE_FUNCTION = re.compile(
    rf'\bCREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+{_NAME}\s*\(', re.IGNORECASE
)
# The argument list is optional: PostgreSQL accepts the name alone when it is
# not overloaded.
RENAME_FUNCTION = re.compile(
    rf'\bALTER\s+FUNCTION\s+{_NAME}\s*(?:\([^)]*\))?\s+RENAME\s+TO\s+"?(\w+)"?',
    re.IGNORECASE,
)
DOLLAR_QUOTE = re.compile(r'\$(?:[A-Za-z_]\w*)?\$')
# One top-level `DROP FUNCTION` statement, at the start of a line; group 1 is
# its target list, for example `a(int), s.b(text) CASCADE`. A drop in a
# comment or inside an indented block (a `DO` block) is not matched.
DROP_FUNCTION = re.compile(
    r'^DROP\s+FUNCTION\s+(?:IF\s+EXISTS\s+)?([^;]*);', re.IGNORECASE | re.MULTILINE
)
DROPPED_NAME = re.compile(rf'\s*{_NAME}')


@dataclass(frozen=True)
class FunctionBody:
    """A function that a migration creates: its lowercase name without schema,
    and the offsets of its body between the dollar quotes."""

    name: str
    start: int
    end: int


@dataclass(frozen=True)
class RenamedFunction:
    """An `ALTER FUNCTION ... RENAME TO ...` statement at offset `position`."""

    old_name: str
    new_name: str
    position: int


@dataclass(frozen=True)
class NotStale:
    """The `find` text is outside any function body, in the newest definition,
    or in a function that its own migration drops after its body."""


@dataclass(frozen=True)
class StaleFunction:
    """A later migration creates `function_name` again, so a change of the
    body in the checked migration has no effect on an installed database."""

    function_name: str
    newer_file: str


@dataclass(frozen=True)
class MigrationChainUnreadable:
    """A later migration cannot be read; the check cannot be judged."""

    file: str
    cause: str


@dataclass(frozen=True)
class MigrationChainOverBound:
    """A bound of the migration reading is hit in `file`; the check cannot be
    judged. `bound_name` is the name of the constant."""

    file: str
    bound_name: str


@dataclass(frozen=True)
class OverBound:
    """A parser bound is hit. `bound_name` is the name of the constant."""

    bound_name: str


StaleVerdict = (
    NotStale | StaleFunction | MigrationChainUnreadable | MigrationChainOverBound
)


def function_bodies(text: str) -> Result[list[FunctionBody], OverBound]:
    """The functions that `text` creates, in file order. A body is the text
    between the dollar quotes (`$$` or `$tag$`) that follow the header. A
    header without a closed body ends the list. More than
    MAX_FUNCTIONS_PER_MIGRATION functions is OverBound. Pure."""
    bodies: list[FunctionBody] = []
    position = 0
    for _ in range(MAX_FUNCTIONS_PER_MIGRATION + 1):
        header = CREATE_FUNCTION.search(text, position)
        if header is None:
            return Ok(bodies)
        opener = DOLLAR_QUOTE.search(text, header.end())
        if opener is None:
            return Ok(bodies)
        start = opener.end()
        end = text.find(opener.group(0), start)
        if end == -1:
            return Ok(bodies)
        if len(bodies) == MAX_FUNCTIONS_PER_MIGRATION:
            return Err(OverBound('MAX_FUNCTIONS_PER_MIGRATION'))
        bodies.append(FunctionBody(header.group(1).lower(), start, end))
        position = end + len(opener.group(0))
    return Err(OverBound('MAX_FUNCTIONS_PER_MIGRATION'))


def renamed_functions(text: str) -> list[RenamedFunction]:
    """The function renames of `text`, in file order. Pure."""
    return [
        RenamedFunction(match.group(1).lower(), match.group(2).lower(), match.start())
        for match in RENAME_FUNCTION.finditer(text)
    ]


def migration_number(file_name: str) -> int | None:
    """The numeric prefix of a migration file name, or None for another name."""
    match = MIGRATION_NUMBER.match(file_name)
    return None if match is None else int(match.group(1))


def function_holding(bodies: Sequence[FunctionBody], start: int, end: int) -> str | None:
    """The name of the function whose body holds the span, or None. Pure."""
    for body in bodies:
        if body.start <= start and end <= body.end:
            return body.name
    return None


def dropped_names(targets: str) -> frozenset[str]:
    """The lowercase function names of the target list of one `DROP FUNCTION`
    statement. The argument lists are left out, so a comma inside them does not
    split a target. Pure."""
    outside: list[str] = []
    depth = 0
    for character in targets:
        match character:
            case '(':
                depth += 1
            case ')':
                depth -= 1
            case _ if depth == 0:
                outside.append(character)
            case _:
                pass
    names: set[str] = set()
    for part in ''.join(outside).split(','):
        found = DROPPED_NAME.match(part)
        if found is not None:
            names.add(found.group(1).lower())
    return frozenset(names)


@dataclass(frozen=True)
class DroppedFunctions:
    """A top-level `DROP FUNCTION` statement at offset `position` and the names
    that it drops."""

    names: frozenset[str]
    position: int


def top_level_drops(text: str, bodies: Sequence[FunctionBody]) -> list[DroppedFunctions]:
    """The `DROP FUNCTION` statements of `text` that are outside every function
    body, in file order. Pure."""
    return [
        DroppedFunctions(dropped_names(statement.group(1)), statement.start())
        for statement in DROP_FUNCTION.finditer(text)
        if function_holding(bodies, statement.start(), statement.end()) is None
    ]


def drops_after(
    text: str, bodies: Sequence[FunctionBody], name: str, position: int
) -> bool:
    """Whether a top-level statement of `text` after `position` drops function
    `name`. Names are compared without argument types. Pure."""
    return any(
        drop.position > position and name in drop.names
        for drop in top_level_drops(text, bodies)
    )


def names_live_after(names: frozenset[str], text: str) -> Result[frozenset[str], OverBound]:
    """The function names that are live after `text` runs, when `names` are
    live before it: a CREATE adds its name, a top-level DROP removes its
    targets, a rename moves a live name. Pure."""
    match function_bodies(text):
        case Err(error=over):
            return Err(over)
        case Ok(value=bodies):
            pass
    events: list[tuple[int, FunctionBody | RenamedFunction | DroppedFunctions]] = [
        (body.start, body) for body in bodies
    ]
    events += [(rename.position, rename) for rename in renamed_functions(text)]
    events += [(drop.position, drop) for drop in top_level_drops(text, bodies)]
    live = names
    for _, event in sorted(events, key=lambda event: event[0]):
        match event:
            case FunctionBody(name=name):
                live = live | {name}
            case RenamedFunction(old_name=old_name, new_name=new_name):
                if old_name in live:
                    live = (live - {old_name}) | {new_name}
            case DroppedFunctions(names=dropped):
                live = live - dropped
    return Ok(live)


def read_migration(path: Path) -> Result[str, MigrationChainUnreadable]:
    """The text of one chain file, at most MAX_MUTATED_FILE_BYTES. Reads the
    file; writes nothing."""
    try:
        if path.stat().st_size > MAX_MUTATED_FILE_BYTES:
            return Err(MigrationChainUnreadable(path.name, 'larger than the bound'))
        return Ok(path.read_bytes().decode('utf-8'))
    except (OSError, UnicodeDecodeError) as error:
        return Err(MigrationChainUnreadable(path.name, str(error)))


def read_chain(
    repository: Path,
) -> Result[tuple[Path, ...], MigrationChainUnreadable | MigrationChainOverBound]:
    """The files of the migration chain in the order in which an install runs
    them, as paths from the repository root. A migration with its text in the
    source has no file, so the chain cannot be judged: MigrationChainUnreadable.
    Reads MIGRATIONS_SOURCE and the names in BASELINE_DIRECTORY; writes nothing."""
    match read_migration(repository / MIGRATIONS_SOURCE):
        case Err(error=unreadable):
            return Err(unreadable)
        case Ok(value=source):
            pass
    listed = LATER_MIGRATIONS.search(source)
    if listed is None:
        return Err(MigrationChainUnreadable(MIGRATIONS_SOURCE.name, 'it has no constant LATER_MIGRATIONS'))
    texts = MIGRATION_TEXT.findall(listed.group(1))
    if len(texts) != listed.group(1).count('LaterMigration {'):
        cause = 'a migration of LATER_MIGRATIONS has no `sql: include_str!("...")`'
        return Err(MigrationChainUnreadable(MIGRATIONS_SOURCE.name, cause))
    baseline = sorted(
        (found, path.name)
        for path in (repository / BASELINE_DIRECTORY).glob('*.sql')
        if (found := migration_number(path.name)) is not None
    )
    later = (os.path.normpath(MIGRATIONS_SOURCE.parent / text) for text in texts)
    chain = (*(BASELINE_DIRECTORY / name for _, name in baseline), *(Path(file) for file in later))
    if len(chain) > MAX_MIGRATION_FILES:
        return Err(MigrationChainOverBound(MIGRATIONS_SOURCE.name, 'MAX_MIGRATION_FILES'))
    return Ok(chain)


def live_before(
    repository: Path, earlier: Sequence[Path], name: str
) -> Result[bool, MigrationChainUnreadable | MigrationChainOverBound]:
    """Whether function `name` is live after the files `earlier` of the chain
    ran in their order. Reads those files; writes nothing."""
    live: frozenset[str] = frozenset()
    for path in earlier:
        match read_migration(repository / path):
            case Err(error=unreadable):
                return Err(unreadable)
            case Ok(value=text):
                pass
        match names_live_after(live, text):
            case Err(error=over):
                return Err(MigrationChainOverBound(path.name, over.bound_name))
            case Ok(value=after):
                live = after
    return Ok(name in live)


def names_after_migration(
    names: frozenset[str], text: str
) -> Result[tuple[frozenset[str], str | None], OverBound]:
    """Follows `names` through one later migration, in statement order. Returns
    the names after it and the name that the migration creates again (or None).
    A rename replaces the old name by the new one. Pure."""
    match function_bodies(text):
        case Err(error=over):
            return Err(over)
        case Ok(value=bodies):
            pass
    events: list[tuple[int, FunctionBody | RenamedFunction]] = [
        (body.start, body) for body in bodies
    ]
    events += [(rename.position, rename) for rename in renamed_functions(text)]
    current = names
    for _, event in sorted(events, key=lambda event: event[0]):
        match event:
            case FunctionBody(name=name):
                if name in current:
                    return Ok((current, name))
            case RenamedFunction(old_name=old_name, new_name=new_name):
                if old_name in current:
                    current = (current - {old_name}) | {new_name}
    return Ok((current, None))


def stale_function_of(
    repository: Path, file: Path, original: str, start: int, end: int
) -> StaleVerdict:
    """Judges a `find` span of `original` (the text of `file`). Stale when the
    span lies inside a function body that a later file of the migration chain
    creates again, directly or after renames. A helper of the file is NotStale:
    a function that no earlier file leaves live and that `original` drops in a
    top-level statement after its body; the later function of the same name is
    another function. A file that is not of the chain is NotStale. Reads the
    chain files; writes nothing."""
    if file.suffix != '.sql':
        return NotStale()
    match read_chain(repository):
        case Err(error=verdict):
            return verdict
        case Ok(value=chain):
            pass
    if file not in chain:
        return NotStale()
    place = chain.index(file)
    match function_bodies(original):
        case Err(error=over):
            return MigrationChainOverBound(file.name, over.bound_name)
        case Ok(value=bodies):
            pass
    holder = function_holding(bodies, start, end)
    if holder is None:
        return NotStale()
    if drops_after(original, bodies, holder, end):
        match live_before(repository, chain[:place], holder):
            case Err(error=verdict):
                return verdict
            case Ok(value=was_live):
                if not was_live:
                    return NotStale()
    names = frozenset({holder})
    for path in chain[place + 1 :]:
        match read_migration(repository / path):
            case Err(error=unreadable):
                return unreadable
            case Ok(value=text):
                pass
        match names_after_migration(names, text):
            case Err(error=over):
                return MigrationChainOverBound(path.name, over.bound_name)
            case Ok(value=(names, created)):
                pass
        if created is not None:
            return StaleFunction(holder, path.name)
    return NotStale()


# ---------------------------------------------------------------- commands


def match_failures(repository: Path, checks: Sequence[RevertCheck]) -> list[str]:
    """One `<id>: <file>: <cause>` line per check whose `find` does not match
    exactly once in its file. Reads files; writes nothing."""
    failures: list[str] = []
    for check in checks:
        match prepare_mutation(repository, check):
            case Err(error=(_, cause)):
                # `cause` already starts with `<file>: `.
                failures.append(f'{check.id}: {cause}')
            case Ok(value=mutation):
                failures.extend(_stale_failures(repository, check, mutation))
    return failures


def _stale_failures(
    repository: Path, check: RevertCheck, mutation: Mutation
) -> list[str]:
    """The failure line of `check` when its `find` lies in a function that a
    later migration creates again, or when the later migrations cannot be read."""
    start = match_starts(mutation.original, check.find)[0]
    match stale_function_of(
        repository, check.file, mutation.original, start, start + len(check.find)
    ):
        case NotStale():
            return []
        case StaleFunction(function_name=name, newer_file=newer):
            return [
                f'{check.id}: {check.file}: `find` lies in function `{name}`, '
                f'which the newer migration {newer} creates again; '
                'move the check to the newest definition'
            ]
        case MigrationChainOverBound(file=name, bound_name=bound_name):
            return [f'{check.id}: {check.file}: {name} is over the bound {bound_name}']
        case MigrationChainUnreadable(file=name, cause=cause):
            return [f'{check.id}: {check.file}: later migration {name} is unreadable: {cause}']


def split_revert_ids(ids: Sequence[str]) -> tuple[tuple[str, ...], ...]:
    """The ids in file order as REVERT_MATRIX_PARTS parts of at most
    MATRIX_JOB_BOUND ids; the earlier parts are full first. Pure. The caller
    holds at most MAX_CHECKS ids (load_checks enforces it)."""
    assert len(ids) <= MAX_CHECKS, f'{len(ids)} ids; the bound is {MAX_CHECKS}'
    return tuple(
        tuple(ids[part * MATRIX_JOB_BOUND : (part + 1) * MATRIX_JOB_BOUND])
        for part in range(REVERT_MATRIX_PARTS)
    )


def revert_plan_outputs(ids: Sequence[str]) -> dict[str, str]:
    """The $GITHUB_OUTPUT entries of the plan: the whole list and each part. Pure."""
    outputs = {'ids': json.dumps(list(ids)), 'count': str(len(ids))}
    for number, part in enumerate(split_revert_ids(ids), start=1):
        outputs[f'ids_{number}'] = json.dumps(list(part))
        outputs[f'count_{number}'] = str(len(part))
    return outputs


def command_plan(
    check_file: Path,
    repository: Path = Path('.'),
    matches: bool = False,
    mode: ScopeMode = ScopeMode.FULL,
    base: str = '',
    sha: str = 'HEAD',
) -> int:
    match load_checks(check_file):
        case Err(error=errors):
            for error in errors:
                print(f'::error::{error.subject}: {error.cause}', flush=True)
            return 1
        case Ok(value=checks):
            pass
    if matches:
        failures = match_failures(repository, checks)
        for failure in failures:
            print(f'::error::{failure}', flush=True)
        if failures:
            return 1
    match _plan_basis(repository, mode, base, sha):
        case Err(error=error):
            print(f'::error::plan: {error.subject}: {error.cause}', flush=True)
            return 1
        case Ok(value=basis):
            pass
    base_checks = _base_checks_of(repository, basis, check_file)
    chosen = select_revert_checks(checks, basis, base_checks)
    ids = [check.id for check in chosen]
    _write_github_output(revert_plan_outputs(ids))
    print(f'{len(ids)} of {len(checks)} revert checks: {ids}')
    return 0


def _base_checks_of(
    repository: Path, basis: ScopeBasis, check_file: Path
) -> Mapping[str, RevertCheck]:
    """The entries of `check_file` at the base of a `changed` basis. Scope
    `full` and a file outside the repository yield none: every entry is then
    selected."""
    match basis:
        case EveryPath():
            return {}
        case ChangedSince(base=base):
            pass
    resolved = check_file.resolve()
    if repository not in resolved.parents:
        return {}
    return read_base_checks(repository, base, resolved.relative_to(repository))


def _plan_basis(
    repository: Path, mode: ScopeMode, base: str, sha: str
) -> Result[ScopeBasis, ScopeError]:
    """The basis of the plan. Scope `changed` needs the commit `base` that
    the scope command resolved."""
    match mode:
        case ScopeMode.FULL:
            return Ok(EveryPath())
        case ScopeMode.CHANGED:
            if base == '':
                return Err(ScopeError('plan --scope changed', '--base is empty'))
            return changed_paths(repository, base, sha)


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


def command_fault_plan(
    repository: Path, rows_selector: str, profile_choice: FaultProfileChoice
) -> int:
    match plan_fault_rows(repository, rows_selector, profile_choice):
        case Err(error=cause):
            print(f'::error::fault-plan: {cause}', flush=True)
            return 1
        case Ok(value=plan):
            pass
    _write_github_output(
        {
            'matrix': json.dumps({'include': [e.to_matrix_dict() for e in plan.entries]}),
            'count': str(len(plan.entries)),
            'needs_rust_worker': 'true' if plan.needs_rust_worker else 'false',
            'needs_ts_addon': 'true' if plan.needs_ts_addon else 'false',
        }
    )
    if plan.unlisted_rows:
        print(
            f'::notice::fault-plan: rows with no harness-row manifest entry run on the '
            f'Python worker, and INCONCLUSIVE fails them on every profile: {list(plan.unlisted_rows)}',
            flush=True,
        )
    print(
        f'{len(plan.entries)} fault jobs planned (rust={plan.needs_rust_worker}, '
        f'ts={plan.needs_ts_addon}):'
    )
    for entry in plan.entries:
        print(f'  {entry.key}: {" ".join(entry.rows)}')
    return 0


def command_fault_judge(
    report: Path,
    key: str,
    profile: FaultProfile,
    sha: str,
    rows_text: str,
    fast_inconclusive_reasons_text: str,
    amber_limits_text: str,
) -> int:
    rows = tuple(rows_text.split())
    if not rows:
        print(f'::error::fault-judge {key}: --rows is empty', flush=True)
        return 1
    match parse_row_judges(rows, fast_inconclusive_reasons_text, amber_limits_text):
        case Err(error=cause):
            print(f'::error::fault-judge {key}: {cause}', flush=True)
            return 1
        case Ok(value=row_judges):
            pass
    judgement = judge_fault_job(
        FaultJobExpectation(key, profile, sha, rows, row_judges),
        read_fault_report(report),
    )
    text = '\n'.join(render_fault_judgements([judgement])) + '\n'
    print(text, flush=True)
    _append_step_summary(text)
    failures = fault_job_failures(judgement)
    for cause in failures:
        print(f'::error::fault {key}: {cause}', flush=True)
    return 1 if failures else 0


def command_summary(artifacts: Path, out_file: Path) -> int:
    match read_job_results(os.environ.get('NEEDS_JSON', '')):
        case Err(error=cause):
            print(f'::error::summary: {cause}', flush=True)
            return 1
        case Ok(value=jobs):
            pass
    match read_run_scope(
        os.environ.get('ONLY_FAULTS', ''),
        os.environ.get('FAULT_ROWS', ''),
        os.environ.get('PLANNED_FAULT_MATRIX', ''),
        os.environ.get('SCOPE_JOBS', ''),
    ):
        case Err(error=cause):
            print(f'::error::summary: {cause}', flush=True)
            return 1
        case Ok(value=scope):
            pass
    match read_scope_note(
        os.environ.get('SCOPE_MODE', ''),
        os.environ.get('SCOPE_BASE', ''),
        os.environ.get('SCOPE_CHANGED_COUNT', ''),
    ):
        case Err(error=cause):
            print(f'::error::summary: {cause}', flush=True)
            return 1
        case Ok(value=scope_note):
            pass
    planned: Any = json.loads(os.environ.get('PLANNED_IDS') or '[]')
    planned_ids = (
        [str(identifier) for identifier in planned] if isinstance(planned, list) else []
    )
    sha = os.environ.get('TESTED_SHA', '')
    checks = read_check_results(artifacts, planned_ids)
    judgements = judge_fault_artifacts(artifacts, scope, sha)
    required = required_jobs(scope, planned_ids)
    failures = gate_failures(jobs, required, scope, checks, judgements)
    text = render_summary(
        jobs,
        read_step_records(artifacts),
        checks,
        os.environ.get('TESTED_REF', ''),
        sha,
        fault_judgements=judgements,
        failures=failures,
        scope_note=scope_note,
        out_of_scope=out_of_scope_jobs(scope, required),
    )
    out_file.write_text(text, encoding='utf-8')
    _append_step_summary(text)
    print(text)
    for failure in failures:
        print(f'::error::{failure.subject}: {failure.cause}', flush=True)
    return 1 if failures else 0


def _append_step_summary(text: str) -> None:
    step_summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if not step_summary:
        return
    with open(step_summary, 'a', encoding='utf-8') as summary_file:
        summary_file.write(text)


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
    plan.add_argument(
        '--matches',
        action='store_true',
        help='also require that each check`s `find` matches exactly once in its file',
    )
    plan.add_argument('--repository', type=Path, default=Path.cwd())
    plan.add_argument(
        '--scope', type=ScopeMode, choices=list(ScopeMode), default=ScopeMode.FULL
    )
    plan.add_argument('--base', default='')
    plan.add_argument('--sha', default='HEAD')
    scope = commands.add_parser('scope')
    scope.add_argument('--repository', type=Path, default=Path.cwd())
    scope.add_argument('--scope', type=ScopeMode, choices=list(ScopeMode), required=True)
    scope.add_argument('--since', default='')
    scope.add_argument('--sha', required=True)
    scope.add_argument('--only-faults', choices=['true', 'false'], required=True)
    scope.add_argument('--fault-rows', default='')
    run = commands.add_parser('run')
    run.add_argument('--file', type=Path, required=True)
    run.add_argument('--id', required=True)
    run.add_argument('--out', type=Path, required=True)
    run.add_argument('--repository', type=Path, default=Path.cwd())
    fault_plan = commands.add_parser('fault-plan')
    fault_plan.add_argument('--rows', required=True)
    fault_plan.add_argument(
        '--profile',
        required=True,
        type=FaultProfileChoice,
        choices=list(FaultProfileChoice),
    )
    fault_plan.add_argument('--repository', type=Path, default=Path.cwd())
    fault_judge = commands.add_parser('fault-judge')
    fault_judge.add_argument('--report', type=Path, required=True)
    fault_judge.add_argument('--key', required=True)
    fault_judge.add_argument(
        '--profile', required=True, type=FaultProfile, choices=list(FaultProfile)
    )
    fault_judge.add_argument('--sha', required=True)
    fault_judge.add_argument('--rows', required=True)
    fault_judge.add_argument('--fast-inconclusive-reasons', required=True)
    fault_judge.add_argument('--amber-limits', required=True)
    summary = commands.add_parser('summary')
    summary.add_argument('--artifacts', type=Path, required=True)
    summary.add_argument('--out', type=Path, required=True)
    parsed = parser.parse_args(arguments)
    match parsed.command:
        case 'plan':
            return command_plan(
                parsed.file,
                parsed.repository.resolve(),
                parsed.matches,
                parsed.scope,
                parsed.base,
                parsed.sha,
            )
        case 'scope':
            return command_scope(
                parsed.repository.resolve(),
                parsed.scope,
                parsed.since,
                parsed.sha,
                parsed.only_faults == 'true',
                parsed.fault_rows,
            )
        case 'run':
            return command_run(
                parsed.repository.resolve(), parsed.file, parsed.id, parsed.out
            )
        case 'fault-plan':
            return command_fault_plan(
                parsed.repository.resolve(), parsed.rows, parsed.profile
            )
        case 'fault-judge':
            return command_fault_judge(
                parsed.report,
                parsed.key,
                parsed.profile,
                parsed.sha,
                parsed.rows,
                parsed.fast_inconclusive_reasons,
                parsed.amber_limits,
            )
        case 'summary':
            return command_summary(parsed.artifacts, parsed.out)
        case other:
            raise AssertionError(f'argparse accepted an unknown command {other!r}')


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
