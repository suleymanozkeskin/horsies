"""Tests of group_verify.py: one per outcome of the revert plan and run, the
fault planner and judge, and the summary gate; and the job graph of
.github/workflows/group-verify.yml.

    uvx --with pyyaml pytest .github/scripts/test_group_verify.py

The commands are small shell commands on a file in a temporary folder; no
build runs.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Mapping, Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any

import evidence_plan
import group_verify
import pytest
import yaml
from group_verify import (
    AmberAllowed,
    AmberRefused,
    AnyProfile,
    CheckResult,
    DefaultBoundsOnly,
    Err,
    FaultJobExpectation,
    FaultMatrixEntry,
    FaultPlan,
    FaultProfile,
    FaultProfileChoice,
    JobResult,
    JudgedRow,
    Ok,
    Outcome,
    ReportCommitMismatch,
    ReportFileMissing,
    ReportInvalid,
    ReportJudged,
    ReportProfileMismatch,
    ReportRejected,
    RevertCheck,
    RowJudgePolicy,
    RowOutcome,
    RunScope,
    StepStatus,
)

GUARDED_TEXT = 'guard = on\n'
SHORT_TIMEOUT = timedelta(seconds=2)
# Exits non-zero when the guard line is gone: the stand-in for a test.
GUARD_TEST = "grep -q 'guard = on' guarded.txt"


def make_check(
    command: str, find: str = 'guard = on', timeout: timedelta = SHORT_TIMEOUT
) -> RevertCheck:
    return RevertCheck(
        'guard', Path('guarded.txt'), find, 'guard = off', command, timeout, {}
    )


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    (tmp_path / 'guarded.txt').write_text(GUARDED_TEXT, encoding='utf-8')
    return tmp_path


def run(repository: Path, check: RevertCheck) -> CheckResult:
    out_dir = repository / 'out'
    out_dir.mkdir(exist_ok=True)
    return group_verify.run_check(repository, check, out_dir)


# ---------------------------------------------------------------- the run


def test_a_test_that_fails_on_the_mutation_is_caught(repository: Path) -> None:
    result = run(repository, make_check(GUARD_TEST))
    assert result.outcome is Outcome.CAUGHT
    assert (repository / 'guarded.txt').read_text(encoding='utf-8') == GUARDED_TEXT


def test_a_test_that_passes_on_the_mutation_survives(repository: Path) -> None:
    result = run(repository, make_check('true'))
    assert result.outcome is Outcome.SURVIVED
    assert (repository / 'guarded.txt').read_text(encoding='utf-8') == GUARDED_TEXT


def test_a_mutation_that_does_not_compile_is_not_caught(repository: Path) -> None:
    command = f"{GUARD_TEST} || {{ echo 'error: could not compile `perennial-core` (lib test)'; exit 101; }}"
    result = run(repository, make_check(command))
    assert result.outcome is Outcome.MUTANT_DID_NOT_COMPILE


def test_a_mutated_run_past_its_timeout_is_killed(repository: Path) -> None:
    result = run(repository, make_check(f'{GUARD_TEST} || sleep 30'))
    assert result.outcome is Outcome.MUTATED_TIMED_OUT
    assert result.seconds < 20
    assert (repository / 'guarded.txt').read_text(encoding='utf-8') == GUARDED_TEXT


def test_a_command_that_fails_on_the_unchanged_tree_is_a_baseline_failure(
    repository: Path,
) -> None:
    result = run(repository, make_check('exit 3'))
    assert result.outcome is Outcome.BASELINE_FAILED
    assert 'status 3' in result.detail


def test_a_baseline_run_past_its_timeout_is_killed(repository: Path) -> None:
    result = run(repository, make_check('sleep 30'))
    assert result.outcome is Outcome.BASELINE_TIMED_OUT


def test_a_find_text_that_is_absent_is_an_error(repository: Path) -> None:
    result = run(repository, make_check(GUARD_TEST, find='guard = maybe'))
    assert result.outcome is Outcome.FIND_NOT_FOUND


def test_a_find_text_that_matches_twice_is_an_error(repository: Path) -> None:
    (repository / 'guarded.txt').write_text(
        'guard = on\nguard = on\n', encoding='utf-8'
    )
    result = run(repository, make_check(GUARD_TEST))
    assert result.outcome is Outcome.FIND_AMBIGUOUS
    assert 'lines [1, 2]' in result.detail


def test_overlapping_matches_count_as_two() -> None:
    assert group_verify.match_starts('aaa', 'aa') == [0, 1]


def test_a_missing_file_is_unreadable(repository: Path) -> None:
    check = RevertCheck(
        'guard', Path('absent.txt'), 'x', 'y', 'true', SHORT_TIMEOUT, {}
    )
    assert run(repository, check).outcome is Outcome.MUTATION_FILE_UNREADABLE


def test_the_entry_env_reaches_the_command(repository: Path) -> None:
    check = RevertCheck(
        'guard',
        Path('guarded.txt'),
        'guard = on',
        'guard = off',
        f'test "$GUARD_NAME" = guard && {GUARD_TEST}',
        SHORT_TIMEOUT,
        {'GUARD_NAME': 'guard'},
    )
    assert run(repository, check).outcome is Outcome.CAUGHT


def test_an_unknown_id_writes_a_check_file_invalid_result(repository: Path) -> None:
    (repository / 'checks.toml').write_text(VALID_FILE, encoding='utf-8')
    status = group_verify.command_run(
        repository, Path('checks.toml'), 'absent', repository / 'out'
    )
    record = json.loads(
        (repository / 'out' / 'result.json').read_text(encoding='utf-8')
    )
    assert status == 1
    assert record['outcome'] == Outcome.CHECK_FILE_INVALID.value


def test_the_run_command_exits_zero_only_when_caught(repository: Path) -> None:
    (repository / 'checks.toml').write_text(VALID_FILE, encoding='utf-8')
    assert (
        group_verify.command_run(
            repository, Path('checks.toml'), 'guard-line', repository / 'out'
        )
        == 0
    )


# ---------------------------------------------------------------- the plan

VALID_FILE = """
[[check]]
id = "guard-line"
file = "guarded.txt"
find = "guard = on"
replace = "guard = off"
command = "grep -q 'guard = on' guarded.txt"
expect = "fail"
timeout_minutes = 1
"""


def test_a_valid_file_plans_every_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    check_file = tmp_path / 'checks.toml'
    check_file.write_text(
        VALID_FILE + VALID_FILE.replace('guard-line', 'second'), encoding='utf-8'
    )
    output = tmp_path / 'github_output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(output))
    assert group_verify.command_plan(check_file) == 0
    assert output.read_text(encoding='utf-8') == (
        'ids=["guard-line", "second"]\ncount=2\n'
        'ids_1=["guard-line", "second"]\ncount_1=2\n'
        'ids_2=[]\ncount_2=0\n'
        'ids_3=[]\ncount_3=0\n'
        'ids_4=[]\ncount_4=0\n'
    )


def _write_plan_checks(repository: Path, finds: Mapping[str, tuple[str, str]]) -> Path:
    """A check file with one check per id; `finds` maps id -> (file, find)."""
    text = ''
    for identifier, (file, find) in finds.items():
        text += (
            VALID_FILE.replace('guard-line', identifier)
            .replace('guarded.txt', file)
            .replace('find = "guard = on"', f'find = "{find}"')
            .replace('replace = "guard = off"', f'replace = "{find}x"')
        )
    check_file = repository / 'checks.toml'
    check_file.write_text(text, encoding='utf-8')
    return check_file


def test_matches_plans_when_every_find_matches_once(
    repository: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (repository / 'twice.txt').write_text('a\nb\n', encoding='utf-8')
    check_file = _write_plan_checks(
        repository,
        {'one': ('guarded.txt', 'guard = on'), 'two': ('twice.txt', 'a')},
    )
    output = repository / 'github_output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(output))
    assert group_verify.command_plan(check_file, repository, matches=True) == 0
    assert output.read_text(encoding='utf-8').startswith('ids=["one", "two"]\ncount=2\n')


def test_matches_names_a_check_whose_find_matches_nowhere(
    repository: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = repository / 'github_output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(output))
    check_file = _write_plan_checks(
        repository, {'moved': ('guarded.txt', 'absent text')}
    )
    assert group_verify.command_plan(check_file, repository, matches=True) == 1
    assert (
        '::error::moved: guarded.txt: `find` matches nowhere\n'
        in capsys.readouterr().out
    )
    assert not output.exists()


def test_matches_names_a_check_whose_find_matches_twice(
    repository: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (repository / 'twice.txt').write_text('a\nb\na\n', encoding='utf-8')
    check_file = _write_plan_checks(repository, {'dup': ('twice.txt', 'a')})
    assert group_verify.command_plan(check_file, repository, matches=True) == 1
    assert (
        '::error::dup: twice.txt: `find` matches 2 times, at lines [1, 3]\n'
        in capsys.readouterr().out
    )


def test_matches_names_a_check_whose_file_is_missing(
    repository: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    check_file = _write_plan_checks(repository, {'gone': ('missing.txt', 'a')})
    assert group_verify.command_plan(check_file, repository, matches=True) == 1
    assert (
        '::error::gone: missing.txt: not a file in the tested tree\n'
        in capsys.readouterr().out
    )


def test_matches_prints_every_failing_check(
    repository: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    check_file = _write_plan_checks(
        repository,
        {
            'first': ('guarded.txt', 'absent text'),
            'fine': ('guarded.txt', 'guard = on'),
            'second': ('missing.txt', 'a'),
        },
    )
    assert group_verify.command_plan(check_file, repository, matches=True) == 1
    printed = capsys.readouterr().out
    assert '::error::first: guarded.txt:' in printed
    assert '::error::second: missing.txt:' in printed
    assert 'fine' not in printed


def test_without_matches_a_find_that_matches_nowhere_still_plans(
    repository: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = repository / 'github_output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(output))
    check_file = _write_plan_checks(
        repository, {'moved': ('guarded.txt', 'absent text')}
    )
    assert group_verify.command_plan(check_file, repository) == 0
    assert output.read_text(encoding='utf-8').startswith('ids=["moved"]\ncount=1\n')


def _plan_many(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, total: int
) -> tuple[int, dict[str, str]]:
    """Plans a file of `total` entries; returns the exit code and the outputs."""
    check_file = tmp_path / 'checks.toml'
    check_file.write_text(
        ''.join(VALID_FILE.replace('guard-line', f'check-{number}') for number in range(total)),
        encoding='utf-8',
    )
    output = tmp_path / 'github_output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(output))
    code = group_verify.command_plan(check_file)
    written = output.read_text(encoding='utf-8') if output.exists() else ''
    outputs = dict(line.split('=', 1) for line in written.splitlines())
    return code, outputs


def _part_counts(outputs: Mapping[str, str]) -> list[int]:
    return [len(json.loads(outputs[f'ids_{n}'])) for n in range(1, 5)]


@pytest.mark.parametrize(
    ('total', 'counts'),
    [
        (0, [0, 0, 0, 0]),
        (256, [256, 0, 0, 0]),
        (257, [256, 1, 0, 0]),
        (1024, [256, 256, 256, 256]),
    ],
)
def test_the_plan_fills_the_earlier_parts_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, total: int, counts: list[int]
) -> None:
    code, outputs = _plan_many(tmp_path, monkeypatch, total)
    assert code == 0
    assert _part_counts(outputs) == counts
    assert [int(outputs[f'count_{n}']) for n in range(1, 5)] == counts
    assert int(outputs['count']) == total
    assert len(json.loads(outputs['ids'])) == total


def test_the_plan_keeps_the_file_order_across_the_parts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    code, outputs = _plan_many(tmp_path, monkeypatch, 600)
    assert code == 0
    joined = [i for n in range(1, 5) for i in json.loads(outputs[f'ids_{n}'])]
    assert joined == [f'check-{number}' for number in range(600)]
    assert joined == json.loads(outputs['ids'])


def test_the_plan_refuses_more_entries_than_the_parts_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, outputs = _plan_many(tmp_path, monkeypatch, 1025)
    assert code == 1
    assert outputs == {}
    assert '1025 entries; the bound is 1024' in capsys.readouterr().out


def test_an_empty_file_plans_no_check(tmp_path: Path) -> None:
    check_file = tmp_path / 'checks.toml'
    check_file.write_text('', encoding='utf-8')
    assert group_verify.load_checks(check_file) == Ok([])


def test_a_missing_file_fails_the_plan(tmp_path: Path) -> None:
    match group_verify.load_checks(tmp_path / 'absent.toml'):
        case Err(error=[error]):
            assert error.cause == 'the file does not exist'
        case other:
            pytest.fail(f'expected one error, got {other}')


@pytest.mark.parametrize(
    ('change', 'cause_part'),
    [
        (('expect = "fail"', 'expect = "pass"'), "expect must be 'fail'"),
        (('find = "guard = on"', 'find = ""'), 'find must not be empty'),
        (
            ('replace = "guard = off"', 'replace = "guard = on"'),
            'find and replace are equal',
        ),
        (
            ('file = "guarded.txt"', 'file = "../outside.txt"'),
            'file must be a path inside the repository',
        ),
        (('id = "guard-line"', 'id = "Guard Line"'), 'id must match'),
        (
            ('timeout_minutes = 1', 'timeout_minutes = 61'),
            'timeout_minutes must be an integer from 1 to 60',
        ),
        (
            ('timeout_minutes = 1', 'timeout_minutes = 1\nretries = 2'),
            "unknown keys ['retries']",
        ),
        (('command = "grep', 'commands = "grep'), '`command` must be a string'),
    ],
)
def test_an_invalid_entry_fails_the_plan(
    tmp_path: Path, change: tuple[str, str], cause_part: str
) -> None:
    check_file = tmp_path / 'checks.toml'
    check_file.write_text(VALID_FILE.replace(*change), encoding='utf-8')
    match group_verify.load_checks(check_file):
        case Err(error=errors):
            assert any(cause_part in error.cause for error in errors), errors
        case Ok():
            pytest.fail('the entry was accepted')


def _with_database_prefix(prefix: str) -> str:
    """VALID_FILE with `env` setting the test database prefix to `prefix`."""
    return VALID_FILE + f'env = {{ PERENNIAL_TEST_DATABASE_PREFIX = "{prefix}" }}\n'


@pytest.mark.parametrize(
    'prefix',
    [
        'perennial_test_failedlater_',  # 25 bytes
        'perennial_test',  # no `_` at the end
        'Perennial_test_',  # an upper-case letter
        '1perennial_test_',  # a digit first
        'perennial-test_',  # a `-`
        '',  # empty
    ],
)
def test_a_test_database_prefix_outside_its_form_fails_the_plan(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], prefix: str
) -> None:
    check_file = tmp_path / 'checks.toml'
    check_file.write_text(_with_database_prefix(prefix), encoding='utf-8')
    assert group_verify.command_plan(check_file) == 1
    printed = capsys.readouterr().out
    assert f'entry 1 (guard-line): env PERENNIAL_TEST_DATABASE_PREFIX={prefix!r}' in printed


def test_a_test_database_prefix_of_24_bytes_plans(tmp_path: Path) -> None:
    prefix = 'perennial_test_abcdefgh_'
    assert len(prefix.encode('utf-8')) == group_verify.MAX_TEST_DATABASE_PREFIX_BYTES
    check_file = tmp_path / 'checks.toml'
    check_file.write_text(_with_database_prefix(prefix), encoding='utf-8')
    match group_verify.load_checks(check_file):
        case Ok(value=[check]):
            assert check.env == {'PERENNIAL_TEST_DATABASE_PREFIX': prefix}
        case other:
            pytest.fail(f'expected one planned check, got {other}')


def test_a_repeated_id_fails_the_plan(tmp_path: Path) -> None:
    check_file = tmp_path / 'checks.toml'
    check_file.write_text(VALID_FILE + VALID_FILE, encoding='utf-8')
    match group_verify.load_checks(check_file):
        case Err(error=[error]):
            assert 'used twice' in error.cause
        case other:
            pytest.fail(f'expected one error, got {other}')


# ---------------------------------------------------------------- the summary


def test_the_summary_lists_failed_steps_and_failing_ids() -> None:
    jobs = {
        'static-checks': JobResult.FAILURE,
        'revert-plan': JobResult.SUCCESS,
        'revert-1': JobResult.FAILURE,
    }
    steps = {
        'static-checks': [
            group_verify.StepRecord('fmt', StepStatus.PASS, '0'),
            group_verify.StepRecord('clippy', StepStatus.FAIL, '101'),
        ]
    }
    checks: dict[str, CheckResult | None] = {
        'caught': CheckResult('caught', Outcome.CAUGHT, 'exited with status 101', 1.0),
        'survived': CheckResult(
            'survived', Outcome.SURVIVED, 'exited with status 0', 1.0
        ),
        'lost': None,
    }
    text = group_verify.render_summary(
        jobs, steps, checks, 'integration/group-5', 'abc123'
    )
    assert '| static-checks | failure | `clippy` (exit 101) |' in text
    assert '| `lost` | NO_RESULT | fail |' in text
    assert 'Failing revert ids: `survived`, `lost`' in text


def test_the_summary_names_a_failed_plan() -> None:
    text = group_verify.render_summary(
        {'revert-plan': JobResult.FAILURE}, {}, {}, 'r', 's'
    )
    assert 'The job revert-plan ended failure: no revert check ran.' in text


def test_an_unknown_job_result_is_refused() -> None:
    match group_verify.read_job_results(
        '{"static-checks": {"result": "neutral", "outputs": {}}}'
    ):
        case Err(error=cause):
            assert "'neutral'" in cause
        case Ok():
            pytest.fail('the result was accepted')


# ---------------------------------------------------------------- the fault planner

FAST = FaultProfile.FAST
DEFAULT_BOUNDS = FaultProfile.DEFAULT_BOUNDS
SHA = 'a' * 40

DOC_LIMIT = 'website/src/content/docs/workers/heartbeats-recovery.md#limits'
PROFILE_LIMIT = 'outage_exceeds_profile_tolerance'

FAULT_MANIFEST = f"""
[[entry]]
id = "L1-refuse"
client = "python"
runner = "harness-row"
requires = ["docker-toxiproxy", "profile=default-bounds"]
fast_inconclusive_reasons = ["{PROFILE_LIMIT}"]

[[entry]]
id = "L1-refuse"
client = "python"
runner = "harness-row"
requires = ["profile=default-bounds", "docker-toxiproxy"]
fast_inconclusive_reasons = ["{PROFILE_LIMIT}"]

[[entry]]
id = "L1-lock"
client = "python"
runner = "harness-row"
requires = ["docker-toxiproxy"]
amber_allowed = true
doc_limit_ref = "{DOC_LIMIT}"

[[entry]]
id = "L15-python-cold"
client = "python"
runner = "harness-row"

[[entry]]
id = "L15-rust-cold"
client = "rust"
runner = "harness-row"

[[entry]]
id = "L15-ts-cold"
client = "typescript"
runner = "harness-row"

[[entry]]
id = "L24-no-loss"
client = "python"
runner = "harness-row"

[[entry]]
id = "L24-regain"
client = "python"
runner = "harness-row"
requires = ["profile=default-bounds"]
fast_inconclusive_reasons = ["profile_cannot_separate_tolerance_from_overhead", "fault_window_short"]

[[entry]]
id = "L25-no-loss"
client = "python"
runner = "harness-row"

[[entry]]
id = "L25"
client = "python"
runner = "missing"
requires = ["profile=default-bounds"]
"""


def _make_fault_repo(tmp_path: Path) -> Path:
    tier1_dir = tmp_path / 'faults' / 'tier1' / 'tests'
    tier2_dir = tmp_path / 'faults' / 'tier2' / 'tests'
    tier1_dir.mkdir(parents=True)
    tier2_dir.mkdir(parents=True)
    (tier1_dir / 'test_l01_outage.py').write_text(
        'import pytest\n'
        '@pytest.mark.fault_row("L1-refuse")\n'
        'async def test_l01_refuse(): pass\n'
        '@pytest.mark.fault_row("L1-lock")\n'
        'async def test_l01_lock(): pass\n'
        'def helper(): pass\n',
        encoding='utf-8',
    )
    (tier1_dir / 'test_l10_poison.py').write_text(
        'import pytest\n'
        '@pytest.mark.fault_row("L10")\n'
        'async def test_l10_poison(): pass\n',
        encoding='utf-8',
    )
    (tier1_dir / 'test_l15_web.py').write_text(
        'import pytest\n'
        '@pytest.mark.fault_row("L15-python-cold")\n'
        'async def test_l15_python_cold(): pass\n'
        '@pytest.mark.fault_row("L15-rust-cold")\n'
        'async def test_l15_rust_cold(): pass\n'
        '@pytest.mark.fault_row("L15-ts-cold")\n'
        'async def test_l15_ts_cold(): pass\n',
        encoding='utf-8',
    )
    (tier2_dir / 'test_l24_l25_failover.py').write_text(
        'import pytest\n'
        '@pytest.mark.fault_row("L24-no-loss")\n'
        '@pytest.mark.fault_row("L24-regain")\n'
        'async def test_l24_short(): pass\n'
        '@pytest.mark.fault_row("L25-no-loss")\n'
        'async def test_l25_long(): pass\n',
        encoding='utf-8',
    )
    (tmp_path / 'faults' / 'manifest.toml').write_text(FAULT_MANIFEST, encoding='utf-8')
    return tmp_path


def _plan(repo: Path, selector: str, choice: FaultProfileChoice = FaultProfileChoice.FAST) -> FaultPlan:
    match group_verify.plan_fault_rows(repo, selector, choice):
        case Ok(value=plan):
            return plan
        case Err(error=cause):
            pytest.fail(f'the selector {selector!r} was refused: {cause}')


def _plan_error(repo: Path, selector: str) -> str:
    match group_verify.plan_fault_rows(repo, selector, FaultProfileChoice.FAST):
        case Ok(value=plan):
            pytest.fail(f'the selector {selector!r} was accepted: {plan}')
        case Err(error=cause):
            return cause


def test_fault_plan_resolves_all_tiers_rows_and_workers(tmp_path: Path) -> None:
    plan = _plan(_make_fault_repo(tmp_path), 'all')
    by_id = {entry.id: entry for entry in plan.entries}
    assert list(by_id) == [
        'tier1-l01-outage',
        'tier1-l10-poison',
        'tier1-l15-web',
        'tier2-l24-l25-failover',
    ]
    outage = by_id['tier1-l01-outage']
    assert outage.key == 'fast-tier1-l01-outage'
    assert outage.targets == ('faults/tier1/tests/test_l01_outage.py',)
    assert outage.rows == ('L1-refuse', 'L1-lock')
    assert outage.row_judges == {
        'L1-refuse': RowJudgePolicy(DefaultBoundsOnly(frozenset({PROFILE_LIMIT})), AmberRefused()),
        'L1-lock': RowJudgePolicy(AnyProfile(), AmberAllowed(DOC_LIMIT)),
    }
    assert (outage.needs_rust, outage.needs_ts) == (False, False)
    assert (by_id['tier1-l15-web'].needs_rust, by_id['tier1-l15-web'].needs_ts) == (True, True)
    assert by_id['tier2-l24-l25-failover'].rows == ('L24-no-loss', 'L24-regain', 'L25-no-loss')
    assert by_id['tier2-l24-l25-failover'].row_judges == {
        'L24-regain': RowJudgePolicy(
            DefaultBoundsOnly(
                frozenset({'profile_cannot_separate_tolerance_from_overhead', 'fault_window_short'})
            ),
            AmberRefused(),
        )
    }
    assert plan.unlisted_rows == ('L10',)
    assert plan.needs_rust_worker and plan.needs_ts_addon


def test_fault_plan_row_number_selects_only_that_number(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    plan = _plan(repo, 'l1')
    assert [entry.id for entry in plan.entries] == ['tier1-l01-outage']
    narrow = _plan(repo, 'L1-lock, l24')
    by_id = {entry.id: entry for entry in narrow.entries}
    assert by_id['tier1-l01-outage'].targets == (
        'faults/tier1/tests/test_l01_outage.py::test_l01_lock',
    )
    assert by_id['tier1-l01-outage'].rows == ('L1-lock',)
    assert by_id['tier2-l24-l25-failover'].targets == (
        'faults/tier2/tests/test_l24_l25_failover.py::test_l24_short',
    )
    assert not narrow.needs_rust_worker and not narrow.needs_ts_addon
    rust_only = _plan(repo, 'L15-rust-cold')
    assert rust_only.needs_rust_worker and not rust_only.needs_ts_addon


@pytest.mark.parametrize(
    'selector',
    [
        'test_l10_poison',
        'l10_poison',
        'test_l10_poison.py',
        'faults/tier1/tests/test_l10_poison.py',
        'faults/tier1/tests/test_l10_poison.py::test_l10_poison',
        'test_l10_poison or l10',
        'L10',
    ],
)
def test_fault_plan_name_tokens_select_by_exact_name(tmp_path: Path, selector: str) -> None:
    plan = _plan(_make_fault_repo(tmp_path), selector)
    assert [entry.id for entry in plan.entries] == ['tier1-l10-poison']


def test_fault_plan_row_id_prefix_selects_the_rows_under_it(tmp_path: Path) -> None:
    plan = _plan(_make_fault_repo(tmp_path), 'L15-python, l15-ts')
    assert plan.entries[0].rows == ('L15-python-cold', 'L15-ts-cold')


def test_fault_plan_both_profiles_gives_one_job_per_profile_and_file(tmp_path: Path) -> None:
    plan = _plan(_make_fault_repo(tmp_path), 'tier2', FaultProfileChoice.BOTH)
    assert [entry.key for entry in plan.entries] == [
        'default-bounds-tier2-l24-l25-failover',
        'fast-tier2-l24-l25-failover',
    ]


@pytest.mark.parametrize('selector', ['', ',', '   ', ' , or , '])
def test_fault_plan_refuses_a_selector_with_no_token(tmp_path: Path, selector: str) -> None:
    assert 'holds no row token' in _plan_error(_make_fault_repo(tmp_path), selector)


@pytest.mark.parametrize('token', ['l999', 'outage', 'poison', 'lock', 'cold'])
def test_fault_plan_refuses_a_token_that_selects_no_test(tmp_path: Path, token: str) -> None:
    assert f'{token!r} matched no fault test' in _plan_error(_make_fault_repo(tmp_path), token)


def test_fault_plan_refuses_a_missing_manifest(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'manifest.toml').unlink()
    assert 'the fault manifest does not exist' in _plan_error(repo, 'all')


def test_fault_plan_refuses_a_malformed_manifest(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'manifest.toml').write_text('[[entry]\n', encoding='utf-8')
    assert 'not valid UTF-8 TOML' in _plan_error(repo, 'all')


def test_fault_plan_refuses_entries_of_one_row_that_disagree(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'manifest.toml').write_text(
        FAULT_MANIFEST
        + '[[entry]]\nid = "L1-lock"\nclient = "python"\nrunner = "harness-row"\n'
        + 'requires = ["profile=default-bounds"]\nfast_inconclusive_reasons = ["x"]\n',
        encoding='utf-8',
    )
    assert 'an earlier entry of the same id' in _plan_error(repo, 'all')


@pytest.mark.parametrize(
    ('lines', 'cause_part'),
    [
        ('requires = ["profile=default-bounds"]', 'states no `fast_inconclusive_reasons`'),
        ('fast_inconclusive_reasons = ["x"]', 'needs `requires` to hold profile=default-bounds'),
        ('requires = ["profile=default-bounds"]\nfast_inconclusive_reasons = []', '0 fast INCONCLUSIVE reasons'),
        ('requires = ["profile=default-bounds"]\nfast_inconclusive_reasons = "x"', 'must be a list'),
        ('requires = ["profile=default-bounds"]\nfast_inconclusive_reasons = ["Not A Code"]', 'are not verdict reason codes'),
        ('requires = ["profile=default-bounds"]\nfast_inconclusive_reasons = ["x", "x"]', 'listed twice'),
        ('amber_allowed = true', 'needs `doc_limit_ref`'),
        ('amber_allowed = true\ndoc_limit_ref = "no-anchor.md"', 'needs `doc_limit_ref`'),
        (f'doc_limit_ref = "{DOC_LIMIT}"', 'needs `amber_allowed = true`'),
        (f'amber_allowed = false\ndoc_limit_ref = "{DOC_LIMIT}"', 'needs `amber_allowed = true`'),
        ('amber_allowed = "yes"', '`amber_allowed` must be a boolean'),
    ],
)
def test_fault_plan_refuses_a_malformed_judge_policy(
    tmp_path: Path, lines: str, cause_part: str
) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'manifest.toml').write_text(
        FAULT_MANIFEST
        + f'[[entry]]\nid = "L10"\nclient = "python"\nrunner = "harness-row"\n{lines}\n',
        encoding='utf-8',
    )
    cause = _plan_error(repo, 'all')
    assert '(L10)' in cause and cause_part in cause, cause


def test_fault_plan_gives_a_row_with_amber_allowed_false_the_undeclared_judge(
    tmp_path: Path,
) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'manifest.toml').write_text(
        FAULT_MANIFEST
        + '[[entry]]\nid = "L10"\nclient = "python"\nrunner = "harness-row"\namber_allowed = false\n',
        encoding='utf-8',
    )
    (entry,) = _plan(repo, 'l10').entries
    assert entry.row_judges == {}


def test_fault_plan_refuses_a_test_file_that_does_not_parse(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'tier1' / 'tests' / 'test_l99_broken.py').write_text(
        'def test_l99(:\n', encoding='utf-8'
    )
    assert 'cannot be parsed as Python' in _plan_error(repo, 'all')


def test_fault_plan_refuses_a_selected_test_with_no_row_marker(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'tier1' / 'tests' / 'test_l98_bare.py').write_text(
        'async def test_l98_bare(): pass\n', encoding='utf-8'
    )
    assert 'no fault_row marker' in _plan_error(repo, 'l98')


def test_fault_plan_refuses_a_row_marked_on_two_tests(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    (repo / 'faults' / 'tier1' / 'tests' / 'test_l97_twice.py').write_text(
        'import pytest\n'
        '@pytest.mark.fault_row("L1-lock")\n'
        'async def test_l97_twice(): pass\n',
        encoding='utf-8',
    )
    assert "['L1-lock']" in _plan_error(repo, 'all')


def test_the_fault_plan_command_writes_a_matrix_that_reads_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_fault_repo(tmp_path)
    out = tmp_path / 'gh_output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(out))
    assert group_verify.command_fault_plan(repo, 'l24 or l25', FaultProfileChoice.BOTH) == 0
    outputs = dict(
        line.split('=', 1) for line in out.read_text(encoding='utf-8').splitlines()
    )
    assert outputs['count'] == '2'
    assert outputs['needs_rust_worker'] == 'false'
    assert outputs['needs_ts_addon'] == 'false'
    assert group_verify.parse_fault_matrix(outputs['matrix']) == Ok(
        _plan(repo, 'l24 or l25', FaultProfileChoice.BOTH).entries
    )
    out.write_text('', encoding='utf-8')
    assert group_verify.command_fault_plan(repo, 'l1', FaultProfileChoice.FAST) == 0
    outputs = dict(line.split('=', 1) for line in out.read_text(encoding='utf-8').splitlines())
    (written,) = json.loads(outputs['matrix'])['include']
    assert written['fast_inconclusive_reasons'] == f'L1-refuse={PROFILE_LIMIT}'
    assert written['amber_limits'] == f'L1-lock={DOC_LIMIT}'
    assert group_verify.parse_fault_matrix(outputs['matrix']) == Ok(_plan(repo, 'l1').entries)


@pytest.mark.parametrize(
    ('change', 'cause_part'),
    [
        (('"profile": "fast"', '"profile": "slow"'), "'slow' is not a valid FaultProfile"),
        (('"rows": "L1-lock"', '"rows": ""'), '`rows` is empty'),
        (
            ('"fast_inconclusive_reasons": ""', '"fast_inconclusive_reasons": "L7=x"'),
            'not <row>=<value> of a row in `rows`',
        ),
        (
            ('"fast_inconclusive_reasons": ""', '"fast_inconclusive_reasons": "L1-lock"'),
            'not <row>=<value> of a row in `rows`',
        ),
        (
            ('"fast_inconclusive_reasons": ""', '"fast_inconclusive_reasons": "L1-lock=Bad"'),
            'is not a valid value',
        ),
        (
            ('"fast_inconclusive_reasons": ""', '"fast_inconclusive_reasons": "L1-lock=x L1-lock=x"'),
            'listed twice',
        ),
        (('"amber_limits": ""', '"amber_limits": "L1-lock=no-anchor"'), 'is not a valid value'),
        (
            ('"amber_limits": ""', f'"amber_limits": "L1-lock={DOC_LIMIT} L1-lock={DOC_LIMIT}"'),
            'names the row',
        ),
        (('"amber_limits": "",', ''), 'wrong type'),
        (('"key": "fast-tier1-x"', '"key": "x"'), 'is not `<profile>-<id>`'),
        (('"needs_ts": false', '"needs_ts": "no"'), 'wrong type'),
    ],
)
def test_a_malformed_fault_matrix_is_refused(change: tuple[str, str], cause_part: str) -> None:
    matrix = json.dumps(
        {
            'include': [
                {
                    'key': 'fast-tier1-x',
                    'id': 'tier1-x',
                    'profile': 'fast',
                    'tier': 'tier1',
                    'targets': 'faults/tier1/tests/test_x.py',
                    'rows': 'L1-lock',
                    'fast_inconclusive_reasons': '',
                    'amber_limits': '',
                    'needs_rust': False,
                    'needs_ts': False,
                }
            ]
        }
    ).replace(*change)
    match group_verify.parse_fault_matrix(matrix):
        case Err(error=cause):
            assert cause_part in cause, cause
        case Ok():
            pytest.fail('the matrix was accepted')


# ---------------------------------------------------------------- the fault judge


def _row(
    row: str,
    verdict: str,
    *,
    invariants_ok: bool = True,
    reason: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    record: dict[str, Any] = {
        'row': row,
        'verdict': verdict,
        'calibrated': True,
        'duration_s': 12.5,
        'invariants_ok': invariants_ok,
        'summary': f'{row} summary',
        'fault_proof': 'toxiproxy_refuse' if verdict in ('GREEN', 'AMBER', 'RED') else None,
        'doc_limit_ref': DOC_LIMIT if verdict == 'AMBER' else None,
        'metrics': {'profile': 'fast', 'verdict_reason': reason},
    }
    record.update(extra)
    return record


def _report(rows: list[dict[str, Any]], profile: str = 'fast', sha: str = SHA) -> str:
    return json.dumps({'profile': profile, 'git_sha': sha, 'rows': rows})


DEFAULT_BOUNDS_ROW = RowJudgePolicy(DefaultBoundsOnly(frozenset({PROFILE_LIMIT})), AmberRefused())
AMBER_ROW = RowJudgePolicy(AnyProfile(), AmberAllowed(DOC_LIMIT))


def _expect(
    rows: tuple[str, ...],
    profile: FaultProfile = FAST,
    row_judges: Mapping[str, RowJudgePolicy] | None = None,
) -> FaultJobExpectation:
    return FaultJobExpectation('fast-tier1-x', profile, SHA, rows, row_judges or {})


def _judge(expectation: FaultJobExpectation, text: str) -> group_verify.FaultJobJudgement:
    return group_verify.judge_fault_job(
        expectation, group_verify.parse_fault_report(text, 'report.json')
    )


UNDECLARED = group_verify.UNDECLARED_ROW_JUDGE


@pytest.mark.parametrize(
    ('verdict', 'invariants_ok', 'profile', 'judge', 'extra', 'outcome'),
    [
        ('GREEN', True, FAST, UNDECLARED, {}, RowOutcome.GREEN),
        ('AMBER', True, FAST, AMBER_ROW, {}, RowOutcome.AMBER),
        ('AMBER', True, DEFAULT_BOUNDS, AMBER_ROW, {}, RowOutcome.AMBER),
        ('AMBER', True, FAST, UNDECLARED, {}, RowOutcome.AMBER_NOT_ALLOWED),
        ('AMBER', True, DEFAULT_BOUNDS, DEFAULT_BOUNDS_ROW, {}, RowOutcome.AMBER_NOT_ALLOWED),
        (
            'AMBER', True, FAST, AMBER_ROW,
            {'doc_limit_ref': 'website/other.md#limits'}, RowOutcome.AMBER_LIMIT_MISMATCH,
        ),
        (
            'INCONCLUSIVE', True, FAST, DEFAULT_BOUNDS_ROW,
            {'reason': PROFILE_LIMIT}, RowOutcome.INCONCLUSIVE_NEEDS_DEFAULT_BOUNDS,
        ),
        (
            'INCONCLUSIVE', True, FAST, DEFAULT_BOUNDS_ROW,
            {'reason': 'fault_not_proven'}, RowOutcome.INCONCLUSIVE_UNDECLARED_REASON,
        ),
        ('INCONCLUSIVE', True, FAST, DEFAULT_BOUNDS_ROW, {}, RowOutcome.INCONCLUSIVE_UNDECLARED_REASON),
        ('INCONCLUSIVE', True, FAST, UNDECLARED, {'reason': PROFILE_LIMIT}, RowOutcome.INCONCLUSIVE),
        (
            'INCONCLUSIVE', True, DEFAULT_BOUNDS, DEFAULT_BOUNDS_ROW,
            {'reason': PROFILE_LIMIT}, RowOutcome.INCONCLUSIVE,
        ),
        ('RED', True, FAST, UNDECLARED, {}, RowOutcome.RED),
        ('SETUP_FAILED', False, FAST, UNDECLARED, {}, RowOutcome.SETUP_FAILED),
        ('NOT_EXERCISED', True, DEFAULT_BOUNDS, DEFAULT_BOUNDS_ROW, {}, RowOutcome.NOT_EXERCISED),
        ('GREEN', False, FAST, UNDECLARED, {}, RowOutcome.INVARIANTS_FAILED),
        ('AMBER', False, FAST, AMBER_ROW, {}, RowOutcome.INVARIANTS_FAILED),
        (
            'INCONCLUSIVE', False, FAST, DEFAULT_BOUNDS_ROW,
            {'reason': PROFILE_LIMIT}, RowOutcome.INVARIANTS_FAILED,
        ),
    ],
)
def test_the_judge_gives_one_outcome_per_verdict(
    verdict: str,
    invariants_ok: bool,
    profile: FaultProfile,
    judge: RowJudgePolicy,
    extra: dict[str, Any],
    outcome: RowOutcome,
) -> None:
    expectation = _expect(('L1-refuse',), profile, {'L1-refuse': judge})
    report = _report(
        [_row('L1-refuse', verdict, invariants_ok=invariants_ok, **extra)], profile=profile.value
    )
    judgement = _judge(expectation, report)
    match judgement:
        case ReportJudged(rows=(JudgedRow(outcome=found),)):
            assert found is outcome
        case other:
            pytest.fail(f'expected one judged row, got {other}')
    assert (group_verify.fault_job_failures(judgement) == []) is group_verify.row_outcome_passes(
        outcome
    )


def test_the_judge_names_the_reason_and_the_limit_it_fails() -> None:
    judgement = _judge(
        _expect(('L1-refuse', 'L2', 'L45'), FAST, {'L1-refuse': DEFAULT_BOUNDS_ROW}),
        _report(
            [
                _row('L1-refuse', 'INCONCLUSIVE', reason='fault_not_proven'),
                _row('L2', 'INCONCLUSIVE'),
                _row('L45', 'AMBER'),
            ]
        ),
    )
    assert group_verify.fault_job_failures(judgement) == [
        'L1-refuse: INCONCLUSIVE_UNDECLARED_REASON (verdict reason fault_not_proven)',
        'L2: INCONCLUSIVE (no verdict reason recorded)',
        f'L45: AMBER_NOT_ALLOWED (cites {DOC_LIMIT})',
    ]
    text = '\n'.join(group_verify.render_fault_judgements([judgement]))
    assert '| **fail** (INCONCLUSIVE_UNDECLARED_REASON) (verdict reason fault_not_proven) |' in text


def test_the_judge_reads_no_reason_from_a_null_verdict_reason() -> None:
    match group_verify.parse_fault_report(_report([_row('L7', 'INCONCLUSIVE')]), 'report.json'):
        case Ok(value=parsed):
            assert parsed.rows[0].reason == group_verify.NoReasonRecorded()
        case Err(error=error):
            pytest.fail(f'the report was refused: {error}')


def test_the_row_judges_read_back_from_their_wire_text() -> None:
    rows = ('L1-refuse', 'L1-lock', 'L10')
    judges = {
        'L1-refuse': RowJudgePolicy(
            DefaultBoundsOnly(frozenset({PROFILE_LIMIT, 'fault_window_short'})), AmberAllowed(DOC_LIMIT)
        ),
        'L1-lock': AMBER_ROW,
    }
    reasons, limits = group_verify.render_row_judges(rows, judges)
    assert reasons == f'L1-refuse=fault_window_short L1-refuse={PROFILE_LIMIT}'
    assert limits == f'L1-refuse={DOC_LIMIT} L1-lock={DOC_LIMIT}'
    assert group_verify.parse_row_judges(rows, reasons, limits) == Ok(judges)
    no_judges: dict[str, RowJudgePolicy] = {}
    assert group_verify.parse_row_judges(rows, '', '') == Ok(no_judges)


def test_the_judge_fails_an_expected_row_that_the_report_lacks() -> None:
    judgement = _judge(_expect(('L1-refuse', 'L1-lock')), _report([_row('L1-lock', 'GREEN')]))
    assert group_verify.fault_job_failures(judgement) == [
        'L1-refuse: NO_RESULT (not in report.json)'
    ]


def test_the_judge_fails_a_row_that_no_selected_test_marks() -> None:
    judgement = _judge(
        _expect(('L1-lock',)), _report([_row('L1-lock', 'GREEN'), _row('L77', 'GREEN')])
    )
    assert group_verify.fault_job_failures(judgement) == ['L77: UNEXPECTED_ROW']


def test_the_judge_rejects_a_report_of_another_profile() -> None:
    judgement = _judge(
        _expect(('L1-lock',), DEFAULT_BOUNDS), _report([_row('L1-lock', 'GREEN')], 'fast')
    )
    assert judgement == ReportRejected(
        judgement.expectation, ReportProfileMismatch(DEFAULT_BOUNDS, 'fast')
    )


def test_the_judge_rejects_a_report_of_another_commit() -> None:
    judgement = _judge(_expect(('L1-lock',)), _report([_row('L1-lock', 'GREEN')], sha='b' * 40))
    assert judgement == ReportRejected(
        judgement.expectation, ReportCommitMismatch(SHA, 'b' * 40)
    )


def test_the_judge_rejects_a_missing_report(tmp_path: Path) -> None:
    path = tmp_path / 'report.json'
    judgement = group_verify.judge_fault_job(
        _expect(('L1-lock',)), group_verify.read_fault_report(path)
    )
    assert judgement == ReportRejected(judgement.expectation, ReportFileMissing(str(path)))
    assert group_verify.fault_job_failures(judgement)[0].startswith('NO_RESULT')


@pytest.mark.parametrize(
    ('text', 'cause_part'),
    [
        ('{"profile": "fast"', 'not JSON'),
        ('[]', 'the top level is not an object'),
        (json.dumps({'profile': 'fast', 'git_sha': SHA}), '`rows` must be a list'),
        (_report([_row('L1-lock', 'BLUE')]), "`verdict` 'BLUE' is not one of"),
        (_report([_row('L1-lock', 'GREEN'), _row('L1-lock', 'RED')]), 'occurs twice'),
        (_report([_row('L1-lock', 'GREEN', fault_proof=None)]), 'GREEN needs a non-empty `fault_proof`'),
        (_report([_row('L2', 'AMBER', doc_limit_ref='')]), 'AMBER needs a non-empty `doc_limit_ref`'),
        (_report([_row('L1-lock', 'GREEN', duration_s=float('nan'))]), '`duration_s` must be a finite number'),
        (_report([_row('L1-lock', 'GREEN', calibrated='yes')]), '`calibrated` must be a boolean'),
        (_report([_row('L1-lock', 'GREEN', metrics=None)]), '`metrics` must be an object'),
        (
            _report([_row('L1-lock', 'INCONCLUSIVE', metrics={'verdict_reason': 7})]),
            '`metrics.verdict_reason` must be a string or null',
        ),
        (_report([_row('L1-lock', 'GREEN', doc_limit_ref=3)]), '`doc_limit_ref` must be a string or null'),
    ],
)
def test_the_judge_rejects_a_malformed_report(text: str, cause_part: str) -> None:
    match group_verify.parse_fault_report(text, 'report.json'):
        case Err(error=ReportInvalid(cause=cause)):
            assert cause_part in cause, cause
        case other:
            pytest.fail(f'expected ReportInvalid, got {other}')


def test_the_fault_judge_command_exits_by_the_judgement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv('GITHUB_STEP_SUMMARY', raising=False)
    report = tmp_path / 'report.json'
    report.write_text(
        _report(
            [_row('L1-refuse', 'INCONCLUSIVE', reason=PROFILE_LIMIT), _row('L1-lock', 'AMBER')]
        ),
        encoding='utf-8',
    )

    def judge(reasons: str, limits: str) -> int:
        return group_verify.command_fault_judge(
            report, 'fast-tier1-x', FAST, SHA, 'L1-refuse L1-lock', reasons, limits
        )

    declared_limit = f'L1-lock={DOC_LIMIT}'
    assert judge(f'L1-refuse={PROFILE_LIMIT}', declared_limit) == 0
    assert judge('L1-refuse=fault_not_proven', declared_limit) == 1
    assert judge('', declared_limit) == 1
    assert judge(f'L1-refuse={PROFILE_LIMIT}', '') == 1
    assert judge(f'L1-refuse={PROFILE_LIMIT}', 'L1-lock=website/other.md#limits') == 1
    assert judge(f'L7={PROFILE_LIMIT}', declared_limit) == 1


# ---------------------------------------------------------------- the summary gate


def _entry(profile: FaultProfile, rows: tuple[str, ...]) -> FaultMatrixEntry:
    return FaultMatrixEntry(
        id='tier1-l01-outage',
        profile=profile,
        tier=group_verify.FaultTier.TIER1,
        targets=('faults/tier1/tests/test_l01_outage.py',),
        rows=rows,
        row_judges={},
        needs_rust=False,
        needs_ts=False,
    )


FAULTS_ONLY_JOBS = ('python-wheel', 'fault-unit')


def _scope_with(*entries: FaultMatrixEntry) -> RunScope:
    return RunScope(
        group_verify.SuiteScope.FAULTS_ONLY,
        group_verify.FaultRowsPlanned(entries),
        FAULTS_ONLY_JOBS,
    )


PLAIN_DISPATCH = RunScope(
    group_verify.SuiteScope.ALL_SUITES, group_verify.NoFaultRows(), group_verify.SCOPED_JOBS
)


def test_a_plain_dispatch_requires_every_suite_job() -> None:
    required = group_verify.required_jobs(PLAIN_DISPATCH, ['retry-count-fence'])
    assert set(required) == {
        'resolve',
        *group_verify.SCOPED_JOBS,
        *group_verify.SUITE_JOBS,
        'revert-1',
    }


def test_the_gate_fails_a_skipped_required_job() -> None:
    jobs = {job: JobResult.SUCCESS for job in group_verify.required_jobs(PLAIN_DISPATCH, [])}
    jobs['python'] = JobResult.SKIPPED
    failures = group_verify.gate_failures(
        jobs, group_verify.required_jobs(PLAIN_DISPATCH, []), PLAIN_DISPATCH, {}, []
    )
    assert failures == [
        group_verify.GateFailure('python', 'this run requires the job, and it was skipped')
    ]


def test_the_gate_fails_a_filled_revert_part_skipped_by_a_cancelled_run() -> None:
    required = group_verify.required_jobs(PLAIN_DISPATCH, ['a'] * 257)
    assert {'revert-1', 'revert-2'} <= set(required)
    assert not {'revert-3', 'revert-4'} & set(required)
    jobs = {job: JobResult.SUCCESS for job in required}
    jobs['revert-1'] = JobResult.CANCELLED
    jobs['revert-2'] = JobResult.SKIPPED
    failures = group_verify.gate_failures(jobs, required, PLAIN_DISPATCH, {}, [])
    assert group_verify.GateFailure('revert-1', 'the job ended cancelled') in failures
    assert (
        group_verify.GateFailure('revert-2', 'this run requires the job, and it was skipped')
        in failures
    )


def test_the_revert_parts_run_one_after_another() -> None:
    jobs = _workflow_jobs()
    assert _needs(jobs['revert-1']) == ['resolve', 'revert-plan']
    for number in (2, 3, 4):
        assert _needs(jobs[f'revert-{number}']) == [
            'resolve',
            'revert-plan',
            f'revert-{number - 1}',
        ]
        condition = _condition(jobs[f'revert-{number}'])
        assert condition == 'false' or '!cancelled()' in condition


def test_the_gate_passes_a_clean_plain_dispatch_with_skipped_fault_jobs() -> None:
    required = group_verify.required_jobs(PLAIN_DISPATCH, [])
    jobs = {job: JobResult.SUCCESS for job in required}
    jobs.update({'fault-plan': JobResult.SKIPPED, 'fault': JobResult.SKIPPED})
    assert group_verify.gate_failures(jobs, required, PLAIN_DISPATCH, {}, []) == []


def test_the_run_scope_refuses_an_unknown_only_faults_value() -> None:
    assert isinstance(group_verify.read_run_scope('yes', '', '', '[]'), Err)


def test_a_fault_selector_without_a_matrix_fails_the_gate() -> None:
    match group_verify.read_run_scope('true', 'l1', '', '["python-wheel", "fault-unit"]'):
        case Ok(value=scope):
            pass
        case Err(error=cause):
            pytest.fail(cause)
    assert group_verify.required_jobs(scope, []) == ('resolve', 'python-wheel', 'fault-unit', 'fault-plan')
    failures = group_verify.gate_failures({}, (), scope, {}, [])
    assert [failure.subject for failure in failures] == ['fault-plan']


def test_the_summary_judges_every_planned_fault_job_per_profile(tmp_path: Path) -> None:
    fast_entry = _entry(FAST, ('L1-lock',))
    slow_entry = _entry(DEFAULT_BOUNDS, ('L1-lock',))
    fast_dir = tmp_path / f'group-verify-fault-{fast_entry.key}'
    fast_dir.mkdir()
    (fast_dir / 'report.json').write_text(_report([_row('L1-lock', 'GREEN')]), encoding='utf-8')
    scope = _scope_with(slow_entry, fast_entry)
    judgements = group_verify.judge_fault_artifacts(tmp_path, scope, SHA)
    failures = group_verify.gate_failures(
        {'fault': JobResult.FAILURE}, (), scope, {}, judgements
    )
    assert [(f.subject, f.cause.split(':')[0]) for f in failures] == [
        ('fault', 'the job ended failure'),
        (f'fault {slow_entry.key}', 'NO_RESULT'),
    ]
    text = group_verify.render_summary(
        {'fault': JobResult.FAILURE}, {}, {}, 'r', SHA, fault_judgements=judgements, failures=failures
    )
    assert '## Fault rows: `default-bounds` (1 jobs)' in text
    assert '## Fault rows: `fast` (1 jobs)' in text
    assert '| `fast-tier1-l01-outage` | `L1-lock` | **GREEN** | pass (GREEN) | yes | 12.5s | ok |' in text
    assert 'The run fails (2):' in text


def test_the_summary_command_exits_one_on_a_malformed_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = _entry(FAST, ('L1-lock',))
    artifact = tmp_path / f'group-verify-fault-{entry.key}'
    artifact.mkdir()
    (artifact / 'report.json').write_text('{"rows": ', encoding='utf-8')
    matrix = json.dumps({'include': [entry.to_matrix_dict()]})
    needs = {
        job: {'result': 'success', 'outputs': {}}
        for job in ('resolve', 'python-wheel', 'fault-unit', 'fault-plan', 'fault')
    }
    monkeypatch.setenv('NEEDS_JSON', json.dumps(needs))
    monkeypatch.setenv('ONLY_FAULTS', 'true')
    monkeypatch.setenv('FAULT_ROWS', 'l1')
    monkeypatch.setenv('PLANNED_FAULT_MATRIX', matrix)
    monkeypatch.setenv('TESTED_SHA', SHA)
    monkeypatch.setenv('SCOPE_JOBS', json.dumps(list(FAULTS_ONLY_JOBS)))
    monkeypatch.setenv('SCOPE_MODE', 'changed')
    monkeypatch.setenv('SCOPE_BASE', 'abc')
    monkeypatch.setenv('SCOPE_CHANGED_COUNT', '2')
    monkeypatch.delenv('GITHUB_STEP_SUMMARY', raising=False)
    out = tmp_path / 'summary.md'
    assert group_verify.command_summary(tmp_path, out) == 1
    assert 'REPORT_INVALID' in out.read_text(encoding='utf-8')
    (artifact / 'report.json').write_text(_report([_row('L1-lock', 'GREEN')]), encoding='utf-8')
    assert group_verify.command_summary(tmp_path, out) == 0


def test_a_skipped_step_is_listed_beside_failed_steps(tmp_path: Path) -> None:
    job_dir = tmp_path / 'group-verify-fault-unit' / 'fault-unit'
    job_dir.mkdir(parents=True)
    (job_dir / 'steps.tsv').write_text(
        'fault-folders\tskipped\tthe tested commit has no faults/ folder\t0\n'
        'fault-unit-tests\tfail\t1\t9\n'
        'fault-resolve\tpass\t0\t4\n',
        encoding='utf-8',
    )
    steps = group_verify.read_step_records(tmp_path)
    text = group_verify.render_summary({'fault-unit': JobResult.FAILURE}, steps, {}, 'r', 's')
    assert (
        '| fault-unit | failure | `fault-folders` (skipped: the tested commit has no faults/ folder), '
        '`fault-unit-tests` (exit 1) |'
    ) in text


# ---------------------------------------------------------------- the scope


def _changed(*paths: str) -> group_verify.ChangedSince:
    return group_verify.ChangedSince('base', tuple(paths))


def _jobs_of(*paths: str) -> group_verify.ScopedJobs:
    return group_verify.select_jobs(_changed(*paths))


ALL_JOBS = group_verify.SCOPED_JOBS


def test_scope_full_selects_every_job() -> None:
    assert group_verify.select_jobs(group_verify.EveryPath()) == group_verify.ScopedJobs(ALL_JOBS, ())


@pytest.mark.parametrize(
    'path',
    [
        'core/src/lib.rs',
        'Cargo.toml',
        'Cargo.lock',
        'rust-toolchain.toml',
        '.github/workflows/group-verify.yml',
        '.github/scripts/group_verify.py',
        'ci/README.md',
    ],
)
def test_a_core_toolchain_or_ci_path_selects_every_job(path: str) -> None:
    assert _jobs_of(path) == group_verify.ScopedJobs(ALL_JOBS, ())


def test_the_two_revert_check_files_select_no_job() -> None:
    assert _jobs_of('ci/revert-checks.toml', 'ci/revert-checks-merged.toml') == group_verify.ScopedJobs((), ())


def test_a_rust_client_path_selects_the_rust_jobs_and_crossclient() -> None:
    assert _jobs_of('clients/rust/perennial/src/lib.rs').jobs == (
        'static-checks',
        'rust-client',
        'rust-e2e',
        'python-wheel',
        'typescript-addon',
        'crossclient',
    )


def test_a_python_client_path_selects_the_python_jobs() -> None:
    assert _jobs_of('clients/python/perennial/app.py').jobs == (
        'static-checks',
        'python-wheel',
        'python',
        'typescript-addon',
        'crossclient',
        'fault-unit',
    )


def test_a_python_bridge_path_also_selects_rust_core() -> None:
    assert 'rust-core' in _jobs_of('clients/python/bridge/src/lib.rs').jobs
    assert 'rust-core' in _jobs_of('clients/python/codegen/src/main.rs').jobs
    assert 'rust-core' not in _jobs_of('clients/python/tests/unit/test_x.py').jobs


def test_a_typescript_client_path_selects_the_typescript_jobs() -> None:
    assert _jobs_of('clients/typescript/perennial/src/index.ts').jobs == (
        'static-checks',
        'python-wheel',
        'typescript-addon',
        'typescript-unit',
        'typescript-native',
        'crossclient',
    )


def test_a_typescript_bridge_path_also_selects_rust_core() -> None:
    assert 'rust-core' in _jobs_of('clients/typescript/bridge/src/lib.rs').jobs
    assert 'rust-core' in _jobs_of('clients/typescript/codegen/src/main.rs').jobs
    assert 'rust-core' not in _jobs_of('clients/typescript/tests/x.test.ts').jobs


def test_a_crossclient_path_selects_crossclient_and_its_needs() -> None:
    assert _jobs_of('crossclient/perf/run.py').jobs == (
        'python-wheel',
        'typescript-addon',
        'crossclient',
    )


def test_a_faults_path_selects_fault_unit_and_the_wheel() -> None:
    assert _jobs_of('faults/tier1/tests/test_l1_outage.py').jobs == ('python-wheel', 'fault-unit')


def test_a_docs_page_selects_the_site_build_and_the_jobs_that_build_its_code_blocks() -> None:
    assert _jobs_of('website/src/content/docs/rust/tasks.md').jobs == (
        'static-checks',
        'python-wheel',
        'python',
        'docs-website',
    )
    assert _jobs_of('website/src/content/docs/typescript/tasks.md').jobs == (
        'python-wheel',
        'python',
        'typescript-addon',
        'typescript-unit',
        'docs-website',
    )
    assert _jobs_of('website/src/content/docs/tasks/errors.md').jobs == (
        'python-wheel',
        'python',
        'docs-website',
    )


def test_a_website_path_outside_the_docs_selects_the_site_build_only() -> None:
    assert _jobs_of('website/src/components/Header.astro').jobs == ('docs-website',)


def test_a_root_text_file_selects_the_site_build() -> None:
    for path in ('CHANGELOG.md', 'README.md', 'CONTRIBUTING.md', 'LICENSE', '.gitignore', 'docs/assets/readme/hero.png'):
        assert _jobs_of(path).jobs == ('docs-website',), path


def test_a_formatter_or_tool_path_selects_static_checks() -> None:
    for path in ('rustfmt.toml', 'clippy.toml', 'tools/contract-check/src/main.rs'):
        assert _jobs_of(path).jobs == ('static-checks',), path


def test_a_path_that_no_rule_names_selects_every_job_and_is_named() -> None:
    selected = _jobs_of('webui/src/main.ts', 'faults/run')
    assert selected == group_verify.ScopedJobs(ALL_JOBS, ('webui/src/main.ts',))


def test_a_folder_rule_does_not_match_a_file_that_only_starts_with_its_name() -> None:
    assert _jobs_of('core.md').unmatched == ('core.md',)
    assert _jobs_of('faultsx/a.py').unmatched == ('faultsx/a.py',)


def test_the_jobs_of_several_paths_are_joined_in_workflow_order() -> None:
    assert _jobs_of('faults/run', 'website/src/components/a.astro').jobs == (
        'python-wheel',
        'docs-website',
        'fault-unit',
    )


def test_a_selected_job_pulls_in_the_jobs_that_it_needs() -> None:
    assert group_verify.close_over_needs(['crossclient']) == (
        'python-wheel',
        'typescript-addon',
        'crossclient',
    )
    assert group_verify.close_over_needs(['typescript-native']) == (
        'typescript-addon',
        'typescript-native',
    )
    assert group_verify.close_over_needs(['typescript-unit']) == (
        'typescript-addon',
        'typescript-unit',
    )
    assert group_verify.close_over_needs([]) == ()


def test_only_faults_runs_fault_unit_and_the_wheel_whatever_the_paths() -> None:
    assert group_verify.jobs_of_run(_jobs_of('core/src/lib.rs'), True, True) == (
        'python-wheel',
        'fault-unit',
    )


def test_fault_rows_add_the_wheel_to_a_changed_scope() -> None:
    assert group_verify.jobs_of_run(_jobs_of('website/src/components/a.astro'), False, True) == (
        'python-wheel',
        'docs-website',
    )
    assert group_verify.jobs_of_run(_jobs_of('website/src/components/a.astro'), False, False) == (
        'docs-website',
    )


def test_the_scope_outputs_name_each_job_and_the_base() -> None:
    selected = _jobs_of('faults/run')
    outputs = group_verify.scope_outputs(
        group_verify.ScopeMode.CHANGED, _changed('faults/run'), selected, selected.jobs
    )
    assert outputs['scope_mode'] == 'changed'
    assert outputs['scope_base'] == 'base'
    assert outputs['changed_count'] == '1'
    assert json.loads(outputs['scope_jobs']) == ['python-wheel', 'fault-unit']
    assert outputs['run_fault_unit'] == 'true'
    assert outputs['run_static_checks'] == 'false'
    full = group_verify.scope_outputs(
        group_verify.ScopeMode.FULL,
        group_verify.EveryPath(),
        group_verify.select_jobs(group_verify.EveryPath()),
        ALL_JOBS,
    )
    assert full['scope_mode'] == 'full'
    assert set(full[group_verify.scope_output_name(job)] for job in ALL_JOBS) == {'true'}


# The revert selection. One entry of a repository file, changed or not.


def _revert_entry(identifier: str, file: str = 'core/a.rs', find: str = 'x') -> RevertCheck:
    return RevertCheck(
        id=identifier,
        file=Path(file),
        find=find,
        replace='y',
        command='true',
        timeout=SHORT_TIMEOUT,
        env={},
    )


def test_a_revert_check_of_a_changed_file_is_selected() -> None:
    check = _revert_entry('a', 'core/a.rs')
    chosen = group_verify.select_revert_checks([check], _changed('core/a.rs'), {'a': check})
    assert chosen == [check]


def test_a_revert_check_with_a_new_entry_is_selected() -> None:
    check = _revert_entry('new', 'core/b.rs')
    assert group_verify.select_revert_checks([check], _changed('core/a.rs'), {}) == [check]


def test_a_revert_check_with_a_changed_entry_is_selected() -> None:
    before = _revert_entry('a', 'core/b.rs', find='x')
    after = _revert_entry('a', 'core/b.rs', find='z')
    assert group_verify.select_revert_checks([after], _changed('other.rs'), {'a': before}) == [after]


def test_a_revert_check_with_an_unchanged_entry_and_file_is_not_selected() -> None:
    check = _revert_entry('a', 'core/b.rs')
    assert group_verify.select_revert_checks([check], _changed('core/a.rs'), {'a': check}) == []


def test_a_change_under_github_or_ci_selects_every_revert_check() -> None:
    checks = [_revert_entry('a', 'core/a.rs'), _revert_entry('b', 'core/b.rs')]
    base = {check.id: check for check in checks}
    for path in ('.github/workflows/group-verify-revert.yml', '.github/scripts/group_verify.py', 'ci/unit.sh'):
        assert group_verify.select_revert_checks(checks, _changed(path), base) == checks


def test_a_change_of_only_the_revert_check_files_selects_no_unchanged_check() -> None:
    check = _revert_entry('a', 'core/a.rs')
    chosen = group_verify.select_revert_checks(
        [check], _changed('ci/revert-checks.toml', 'ci/revert-checks-merged.toml'), {'a': check}
    )
    assert chosen == []


def test_scope_full_selects_every_revert_check() -> None:
    checks = [_revert_entry('a'), _revert_entry('b', 'core/b.rs')]
    assert group_verify.select_revert_checks(checks, group_verify.EveryPath(), {'a': checks[0]}) == checks


def test_the_selected_revert_checks_keep_the_file_order() -> None:
    checks = [_revert_entry('c', 'core/c.rs'), _revert_entry('a', 'core/a.rs'), _revert_entry('b', 'core/b.rs')]
    chosen = group_verify.select_revert_checks(
        checks, _changed('core/b.rs', 'core/c.rs'), {check.id: check for check in checks}
    )
    assert [check.id for check in chosen] == ['c', 'b']


# The git side of the scope, on a repository in a temporary folder.


def _git(repository: Path, *arguments: str) -> str:
    finished = subprocess.run(
        ['git', '-C', str(repository), *arguments],
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, 'GIT_AUTHOR_NAME': 't', 'GIT_AUTHOR_EMAIL': 't@t', 'GIT_COMMITTER_NAME': 't', 'GIT_COMMITTER_EMAIL': 't@t'},
    )
    return finished.stdout.strip()


def _commit(repository: Path, files: Mapping[str, str | None], message: str) -> str:
    for name, text in files.items():
        path = repository / name
        if text is None:
            path.unlink()
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8')
    _git(repository, 'add', '-A')
    _git(repository, 'commit', '-q', '-m', message)
    return _git(repository, 'rev-parse', 'HEAD')


CHECK_TOML = """[[check]]
id = "a"
file = "core/a.rs"
find = "x"
replace = "y"
command = "true"
expect = "fail"
"""


@pytest.fixture
def scoped_repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, str, str]:
    # Set in the environment, they name another repository than the one of the test.
    monkeypatch.delenv('GIT_DIR', raising=False)
    monkeypatch.delenv('GIT_WORK_TREE', raising=False)
    repository = tmp_path / 'repo'
    repository.mkdir()
    _git(repository, 'init', '-q', '-b', 'main')
    first = _commit(repository, {'core/a.rs': 'x', 'faults/run': '1', 'ci/revert-checks.toml': CHECK_TOML}, 'one')
    second = _commit(
        repository,
        {'core/a.rs': 'xx', 'faults/run': None, 'faults/new': '2'},
        'two',
    )
    return repository, first, second


def test_the_changed_paths_list_both_sides_of_a_delete_and_an_add(
    scoped_repository: tuple[Path, str, str],
) -> None:
    repository, first, second = scoped_repository
    match group_verify.changed_paths(repository, first, second):
        case Ok(value=changed):
            assert changed == group_verify.ChangedSince(first, ('core/a.rs', 'faults/new', 'faults/run'))
        case Err(error=error):
            pytest.fail(error.cause)


def test_the_base_is_the_merge_base_of_since_and_the_tested_commit(
    scoped_repository: tuple[Path, str, str],
) -> None:
    repository, first, second = scoped_repository
    match group_verify.resolve_base(repository, second, first):
        case Ok(value=base):
            assert base == first
        case Err(error=error):
            pytest.fail(error.cause)


def test_a_since_that_is_a_branch_of_origin_resolves(scoped_repository: tuple[Path, str, str]) -> None:
    repository, first, second = scoped_repository
    _git(repository, 'update-ref', 'refs/remotes/origin/integration/g', first)
    match group_verify.resolve_base(repository, 'integration/g', second):
        case Ok(value=base):
            assert base == first
        case Err(error=error):
            pytest.fail(error.cause)


def test_an_empty_since_uses_the_integration_branch(scoped_repository: tuple[Path, str, str]) -> None:
    repository, first, second = scoped_repository
    _git(repository, 'update-ref', 'refs/remotes/origin/0.11.0', first)
    assert group_verify.resolve_base(repository, '', second) == Ok(first)


def test_a_since_that_does_not_resolve_fails_with_its_name(
    scoped_repository: tuple[Path, str, str],
) -> None:
    repository, _, second = scoped_repository
    match group_verify.resolve_base(repository, 'no-such-ref', second):
        case Err(error=error):
            assert error.subject == 'since no-such-ref'
            assert 'does not resolve' in error.cause
        case Ok():
            pytest.fail('an unknown ref resolved')


def test_an_empty_since_without_the_integration_branch_fails(
    scoped_repository: tuple[Path, str, str],
) -> None:
    repository, _, second = scoped_repository
    match group_verify.resolve_base(repository, '', second):
        case Err(error=error):
            assert error.subject == 'since origin/0.11.0'
        case Ok():
            pytest.fail('a missing integration branch resolved')


def test_scope_full_reads_no_git_data(tmp_path: Path) -> None:
    assert group_verify.read_scope_basis(tmp_path, group_verify.ScopeMode.FULL, 'none', 'none') == Ok(
        group_verify.EveryPath()
    )


def test_the_base_entries_are_read_from_the_base_commit(
    scoped_repository: tuple[Path, str, str],
) -> None:
    repository, first, _ = scoped_repository
    entries = group_verify.read_base_checks(repository, first, Path('ci/revert-checks.toml'))
    assert list(entries) == ['a']


def test_a_base_without_the_check_file_has_no_entry(scoped_repository: tuple[Path, str, str]) -> None:
    repository, first, _ = scoped_repository
    assert group_verify.read_base_checks(repository, first, Path('ci/missing.toml')) == {}


def test_the_plan_command_keeps_the_checks_of_the_scope(
    scoped_repository: tuple[Path, str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    repository, first, second = scoped_repository
    output = tmp_path / 'github-output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(output))
    _commit(repository, {'docs/unrelated.md': 'text'}, 'unrelated file')
    third = _git(repository, 'rev-parse', 'HEAD')
    check_file = repository / 'ci' / 'revert-checks.toml'
    arguments = ['plan', '--file', str(check_file), '--repository', str(repository)]
    assert group_verify.main([*arguments, '--scope', 'changed', '--base', first, '--sha', third]) == 0
    assert 'ids=["a"]' in output.read_text(encoding='utf-8')
    output.write_text('', encoding='utf-8')
    assert group_verify.main([*arguments, '--scope', 'changed', '--base', second, '--sha', third]) == 0
    assert 'ids=[]' in output.read_text(encoding='utf-8')
    output.write_text('', encoding='utf-8')
    assert group_verify.main([*arguments, '--scope', 'full']) == 0
    assert 'ids=["a"]' in output.read_text(encoding='utf-8')


def test_the_plan_command_fails_when_the_base_does_not_resolve(
    scoped_repository: tuple[Path, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    repository, _, second = scoped_repository
    monkeypatch.delenv('GITHUB_OUTPUT', raising=False)
    check_file = repository / 'ci' / 'revert-checks.toml'
    exit_code = group_verify.main(
        ['plan', '--file', str(check_file), '--repository', str(repository),
         '--scope', 'changed', '--base', 'deadbeef', '--sha', second]
    )
    assert exit_code == 1


def test_the_scope_command_fails_when_since_does_not_resolve(
    scoped_repository: tuple[Path, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    repository, _, second = scoped_repository
    monkeypatch.delenv('GITHUB_OUTPUT', raising=False)
    exit_code = group_verify.main(
        ['scope', '--repository', str(repository), '--scope', 'changed', '--since', 'nope',
         '--sha', second, '--only-faults', 'false']
    )
    assert exit_code == 1


# The scope in the summary.


def test_the_summary_reads_the_scoped_jobs_and_refuses_an_unknown_job() -> None:
    assert group_verify.read_scoped_jobs('["fault-unit", "python-wheel"]') == Ok(
        ('python-wheel', 'fault-unit')
    )
    assert isinstance(group_verify.read_scoped_jobs('["static-checks", "nope"]'), Err)
    assert isinstance(group_verify.read_scoped_jobs(''), Err)
    assert isinstance(group_verify.read_scoped_jobs('{"a": 1}'), Err)


def test_the_summary_reads_the_scope_note() -> None:
    assert group_verify.read_scope_note('full', '', '0') == Ok(group_verify.FullScopeNote())
    assert group_verify.read_scope_note('changed', 'abc', '7') == Ok(
        group_verify.ChangedScopeNote('abc', 7)
    )
    assert isinstance(group_verify.read_scope_note('changed', 'abc', ''), Err)
    assert isinstance(group_verify.read_scope_note('both', '', ''), Err)


def test_a_skipped_job_that_the_scope_leaves_out_is_not_a_gate_failure() -> None:
    scope = RunScope(group_verify.SuiteScope.ALL_SUITES, group_verify.NoFaultRows(), ('python-wheel', 'fault-unit'))
    required = group_verify.required_jobs(scope, [])
    assert 'python' not in required
    jobs = {job: JobResult.SUCCESS for job in required}
    jobs['python'] = JobResult.SKIPPED
    assert group_verify.gate_failures(jobs, required, scope, {}, []) == []


def test_a_skipped_job_that_the_scope_requires_fails_the_gate() -> None:
    scope = RunScope(group_verify.SuiteScope.ALL_SUITES, group_verify.NoFaultRows(), ('python-wheel', 'python'))
    required = group_verify.required_jobs(scope, [])
    jobs = {job: JobResult.SUCCESS for job in required}
    jobs['python'] = JobResult.SKIPPED
    assert group_verify.gate_failures(jobs, required, scope, {}, []) == [
        group_verify.GateFailure('python', 'this run requires the job, and it was skipped')
    ]


def test_the_summary_table_marks_out_of_scope_jobs_and_prints_the_scope() -> None:
    jobs = {'resolve': JobResult.SUCCESS, 'python': JobResult.SKIPPED, 'fault-plan': JobResult.SKIPPED}
    text = group_verify.render_summary(
        jobs,
        {},
        {},
        'ref',
        'sha',
        scope_note=group_verify.ChangedScopeNote('abc123', 3),
        out_of_scope=frozenset({'python'}),
    )
    assert 'Scope: changed' in text
    assert 'Since: `abc123`' in text
    assert 'Changed paths: 3' in text
    assert '| python | out of scope |' in text
    assert '| fault-plan | skipped |' in text
    assert 'Scope: full' in group_verify.render_summary({}, {}, {}, 'ref', 'sha')


def test_the_out_of_scope_jobs_are_empty_in_a_faults_only_run() -> None:
    scope = RunScope(group_verify.SuiteScope.FAULTS_ONLY, group_verify.NoFaultRows(), FAULTS_ONLY_JOBS)
    assert group_verify.out_of_scope_jobs(scope, group_verify.required_jobs(scope, [])) == frozenset()


# ---------------------------------------------------------------- the workflow graph

WORKFLOW_PATH = Path(__file__).resolve().parents[1] / 'workflows' / 'group-verify.yml'
STATUS_FUNCTIONS = ('always()', '!cancelled()', 'cancelled()', 'failure()')
EXPRESSION_TOKEN = re.compile(
    r"\s*(?:(?P<op>&&|\|\||==|!=|!|\(|\))|(?P<string>'[^']*')|(?P<name>[A-Za-z_][A-Za-z0-9_.-]*))"
)


def _workflow_jobs() -> dict[str, dict[str, Any]]:
    document: Any = yaml.safe_load(WORKFLOW_PATH.read_text(encoding='utf-8'))
    return document['jobs']


def _needs(job: Mapping[str, Any]) -> list[str]:
    needs: Any = job.get('needs', [])
    return [needs] if isinstance(needs, str) else list(needs)


def _ancestors(jobs: Mapping[str, Mapping[str, Any]], name: str) -> set[str]:
    found: set[str] = set()
    pending = _needs(jobs[name])
    while pending:
        parent = pending.pop()
        if parent not in found:
            found.add(parent)
            pending.extend(_needs(jobs[parent]))
    return found


def _condition(job: Mapping[str, Any]) -> str:
    raw: Any = job.get('if', 'success()')
    match raw:
        case bool():
            return 'true' if raw else 'false'
        case str():
            text = raw.strip()
        case _:
            raise AssertionError(f'a job if must be text or a bool, not {raw!r}')
    if text.startswith('${{') and text.endswith('}}'):
        text = text[3:-2]
    return ' '.join(text.split())


def _with_implied_success(condition: str) -> str:
    """GitHub runs a job `if` that calls no status function as `success() && (if)`."""
    if any(function in condition for function in ('success()', *STATUS_FUNCTIONS)):
        return condition
    return f'success() && ({condition})'


class _Expression:
    """Evaluates the subset of GitHub expressions that the jobs' `if` use:
    `!`, `&&`, `||`, `==`, `!=`, parentheses, quoted strings, `true`/`false`,
    `inputs.*`, `needs.<job>.result`, `needs.<job>.outputs.*` and the status
    functions. Any other text fails the test, so the evaluator grows with the
    workflow."""

    def __init__(self, text: str, context: Mapping[str, Any], status: Mapping[str, bool]) -> None:
        self.tokens: list[tuple[str, str]] = []
        position = 0
        while position < len(text):
            found = EXPRESSION_TOKEN.match(text, position)
            assert found is not None and found.end() > position, f'cannot read {text[position:]!r}'
            kind = found.lastgroup
            assert kind is not None
            self.tokens.append((kind, found.group(kind)))
            position = found.end()
        self.position = 0
        self.context = context
        self.status = status

    def value(self) -> Any:
        result = self._or()
        assert self.position == len(self.tokens), f'unread tokens {self.tokens[self.position:]}'
        return result

    def _peek(self) -> str:
        return self.tokens[self.position][1] if self.position < len(self.tokens) else ''

    def _take(self) -> tuple[str, str]:
        token = self.tokens[self.position]
        self.position += 1
        return token

    def _or(self) -> Any:
        left = self._and()
        while self._peek() == '||':
            self._take()
            right = self._and()
            left = left or right
        return left

    def _and(self) -> Any:
        left = self._not()
        while self._peek() == '&&':
            self._take()
            right = self._not()
            left = left and right
        return left

    def _not(self) -> Any:
        if self._peek() == '!':
            self._take()
            return not self._not()
        left = self._primary()
        if self._peek() in ('==', '!='):
            operator = self._take()[1]
            right = self._primary()
            return (left == right) if operator == '==' else (left != right)
        return left

    def _primary(self) -> Any:
        kind, text = self._take()
        match kind, text:
            case 'op', '(':
                inner = self._or()
                assert self._take()[1] == ')'
                return inner
            case 'string', _:
                return text[1:-1]
            case 'name', 'true':
                return True
            case 'name', 'false':
                return False
            case 'name', ('always' | 'cancelled' | 'failure' | 'success'):
                assert (self._take()[1], self._take()[1]) == ('(', ')')
                return self.status[text]
            case 'name', _:
                head, *rest = text.split('.')
                value: Any = self.context[head]
                for part in rest:
                    value = value[part]
                return value
            case _:
                raise AssertionError(f'unexpected token {text!r}')


def _simulate(inputs: Mapping[str, Any], outputs: Mapping[str, Mapping[str, str]]) -> dict[str, str]:
    """The result of every job when every job that starts succeeds. A job-level
    `success()` is true only when every ancestor succeeded (a skipped ancestor
    makes it false, also through a job that ran: actions/runner#491)."""
    jobs = _workflow_jobs()
    results: dict[str, str] = {}
    while len(results) < len(jobs):
        ready = [
            name
            for name in jobs
            if name not in results and all(parent in results for parent in _needs(jobs[name]))
        ]
        assert ready, 'the job graph has a cycle'
        for name in ready:
            ancestors = _ancestors(jobs, name)
            status = {
                'always': True,
                'cancelled': False,
                'failure': any(results[a] == 'failure' for a in ancestors),
                'success': all(results[a] == 'success' for a in ancestors),
            }
            needs = {
                parent: {
                    'result': results[parent],
                    'outputs': _DefaultEmpty(
                        outputs.get(parent, {}) if results[parent] == 'success' else {}
                    ),
                }
                for parent in _needs(jobs[name])
            }
            runs = _Expression(
                _with_implied_success(_condition(jobs[name])),
                {'inputs': {'evidence': '', **inputs}, 'needs': needs},
                status,
            ).value()
            results[name] = 'success' if runs else 'skipped'
    return results


class _DefaultEmpty(dict[str, str]):
    """`needs.<job>.outputs.<name>` of an output that the job did not write is ''."""

    def __missing__(self, key: str) -> str:
        return ''


def _resolve_outputs(run_jobs: tuple[str, ...]) -> dict[str, str]:
    """The `run_<job>` outputs of resolve for a run that starts `run_jobs`."""
    return {
        group_verify.scope_output_name(job): 'true' if job in run_jobs else 'false'
        for job in group_verify.SCOPED_JOBS
    }


PLAN_OUTPUTS: dict[str, dict[str, str]] = {
    'resolve': _resolve_outputs(group_verify.SCOPED_JOBS),
    'revert-plan': {
        'count': '1',
        'ids': '["retry-count-fence"]',
        'count_1': '1',
        'ids_1': '["retry-count-fence"]',
        'count_2': '0',
        'ids_2': '[]',
        'count_3': '0',
        'ids_3': '[]',
        'count_4': '0',
        'ids_4': '[]',
    },
    'fault-plan': {
        'count': '2',
        'needs_rust_worker': 'true',
        'needs_ts_addon': 'true',
    },
}


def test_a_plain_dispatch_runs_every_suite_job_and_no_fault_job() -> None:
    results = _simulate(
        {'ref': 'integration/group-6', 'fault_rows': '', 'fault_profile': 'fast', 'only_faults': False},
        PLAN_OUTPUTS,
    )
    skipped = {name for name, result in results.items() if result == 'skipped'}
    assert skipped == {
        'fault-plan',
        'rust-fault-worker',
        'fault',
        'revert-2',
        'revert-3',
        'revert-4',
        'evidence',
    }
    assert set(group_verify.required_jobs(PLAIN_DISPATCH, ['retry-count-fence'])) <= {
        name for name, result in results.items() if result == 'success'
    }


def test_a_faults_only_dispatch_runs_the_fault_jobs_and_no_suite() -> None:
    results = _simulate(
        {'ref': 'r', 'fault_rows': 'all', 'fault_profile': 'both', 'only_faults': True},
        {**PLAN_OUTPUTS, 'resolve': _resolve_outputs(FAULTS_ONLY_JOBS)},
    )
    ran = {name for name, result in results.items() if result == 'success'}
    assert ran == {
        'resolve',
        'fault-plan',
        'python-wheel',
        'typescript-addon',
        'rust-fault-worker',
        'fault-unit',
        'fault',
        'summary',
    }


def test_a_changed_scope_skips_the_jobs_that_read_no_changed_path() -> None:
    selected = group_verify.select_jobs(
        group_verify.ChangedSince('b', ('faults/tier1/tests/test_l1_outage.py',))
    )
    run_jobs = group_verify.jobs_of_run(selected, only_faults=False, has_fault_rows=False)
    results = _simulate(
        {'ref': 'r', 'fault_rows': '', 'fault_profile': 'fast', 'only_faults': False},
        {**PLAN_OUTPUTS, 'resolve': _resolve_outputs(run_jobs)},
    )
    ran = {name for name, result in results.items() if result == 'success'}
    assert ran == {'resolve', 'python-wheel', 'fault-unit', 'revert-plan', 'revert-1', 'summary'}
    scope = RunScope(group_verify.SuiteScope.ALL_SUITES, group_verify.NoFaultRows(), run_jobs)
    required = group_verify.required_jobs(scope, ['retry-count-fence'])
    assert set(required) <= ran
    assert group_verify.out_of_scope_jobs(scope, required) == set(group_verify.SCOPED_JOBS) - ran


def test_every_scoped_job_of_the_workflow_follows_its_run_output() -> None:
    for job in group_verify.SCOPED_JOBS:
        for selected_jobs in (group_verify.SCOPED_JOBS, ()):
            results = _simulate(
                {'ref': 'r', 'fault_rows': '', 'fault_profile': 'fast', 'only_faults': False},
                {**PLAN_OUTPUTS, 'resolve': _resolve_outputs(selected_jobs)},
            )
            expected = 'success' if job in selected_jobs else 'skipped'
            assert results[job] == expected, f'{job} with the jobs {selected_jobs}'


def test_the_needs_of_the_scoped_jobs_are_the_needs_of_the_workflow() -> None:
    jobs = _workflow_jobs()
    scoped = set(group_verify.SCOPED_JOBS)
    for job in group_verify.SCOPED_JOBS:
        assert set(_needs(jobs[job])) & scoped == set(group_verify.SCOPED_JOB_NEEDS.get(job, ()))
        assert group_verify.SCOPED_JOBS.index(job) > max(
            (group_verify.SCOPED_JOBS.index(need) for need in group_verify.SCOPED_JOB_NEEDS.get(job, ())),
            default=-1,
        )


def test_resolve_publishes_one_output_per_scoped_job_and_the_summary_reads_them() -> None:
    jobs = _workflow_jobs()
    outputs = jobs['resolve']['outputs']
    for job in group_verify.SCOPED_JOBS:
        name = group_verify.scope_output_name(job)
        assert outputs[name] == f'${{{{ steps.scope.outputs.{name} }}}}'
    env = next(s for s in jobs['summary']['steps'] if s.get('name') == 'Write the summary')['env']
    assert env['SCOPE_JOBS'] == '${{ needs.resolve.outputs.scope_jobs }}'
    assert env['SCOPE_MODE'] == '${{ needs.resolve.outputs.scope_mode }}'
    assert env['SCOPE_BASE'] == '${{ needs.resolve.outputs.scope_base }}'
    assert env['SCOPE_CHANGED_COUNT'] == '${{ needs.resolve.outputs.changed_count }}'


def test_revert_plan_runs_the_script_of_the_workflow_commit() -> None:
    steps = _workflow_jobs()['revert-plan']['steps']
    plan = next(step for step in steps if step.get('id') == 'plan')
    assert plan['run'].lstrip().startswith('python workflow-scripts/.github/scripts/group_verify.py plan')
    assert 'tested/ci/revert-checks.toml' in plan['run']


def test_the_scope_inputs_default_to_changed_and_empty() -> None:
    document: Any = yaml.safe_load(WORKFLOW_PATH.read_text(encoding='utf-8'))
    inputs = document[True]['workflow_dispatch']['inputs']
    assert inputs['scope']['default'] == 'changed'
    assert inputs['scope']['options'] == ['changed', 'full']
    assert inputs['since']['default'] == ''


def test_a_full_dispatch_with_fault_rows_runs_every_job() -> None:
    results = _simulate(
        {'ref': 'r', 'fault_rows': 'l1', 'fault_profile': 'fast', 'only_faults': False},
        PLAN_OUTPUTS,
    )
    assert {name for name, result in results.items() if result == 'skipped'} == {
        'revert-2',
        'revert-3',
        'revert-4',
        'evidence',
    }


def test_no_job_and_no_step_of_the_workflow_is_switched_off() -> None:
    for name, job in _workflow_jobs().items():
        assert _condition(job) != 'false', name
        for step in job.get('steps', []):
            assert _condition(step) != 'false', f"{name}: {step.get('name')}"


def test_condition_reads_boolean_false_and_true_literals() -> None:
    assert _condition({'if': False}) == 'false'
    assert _condition({'if': True}) == 'true'
    assert _condition({'if': '${{ false }}'}) == 'false'
    assert _Expression(_with_implied_success(_condition({'if': False})), {}, {'success': True}).value() is False
    assert _Expression(_with_implied_success(_condition({'if': True})), {}, {'success': True}).value() is True


def test_a_job_below_a_conditional_job_states_its_own_status_check() -> None:
    jobs = _workflow_jobs()
    conditional = {name for name, job in jobs.items() if 'if' in job}
    for name, job in jobs.items():
        if _ancestors(jobs, name) & conditional:
            condition = _condition(job)
            if condition == 'false':
                continue
            assert any(function in condition for function in STATUS_FUNCTIONS), (
                f'{name} has a conditional ancestor and no status function in its if: {condition!r}'
            )


def test_the_fault_jobs_judge_reports_and_upload_them_per_profile() -> None:
    jobs = _workflow_jobs()
    fault = jobs['fault']
    assert fault['timeout-minutes'] == 60
    steps = {step.get('name', ''): step for step in fault['steps']}
    judge = steps['Judge the fault rows']
    assert judge['if'] == '${{ always() }}'
    assert 'group_verify.py fault-judge' in judge['run']
    assert judge['env']['FAULT_FAST_INCONCLUSIVE_REASONS'] == '${{ matrix.fast_inconclusive_reasons }}'
    assert judge['env']['FAULT_AMBER_LIMITS'] == '${{ matrix.amber_limits }}'
    assert '--fast-inconclusive-reasons "$FAULT_FAST_INCONCLUSIVE_REASONS"' in judge['run']
    assert '--amber-limits "$FAULT_AMBER_LIMITS"' in judge['run']
    upload = steps['Upload the fault report and logs']
    assert upload['with']['name'] == 'group-verify-fault-${{ matrix.key }}'
    workflow_text = WORKFLOW_PATH.read_text(encoding='utf-8')
    assert ' -k ' not in workflow_text
    assert 'fault_assert_all_green' not in workflow_text
    assert 'FAULT_ASSERT_ALL_GREEN' not in workflow_text
    assert _needs(jobs['python-wheel']) == ['resolve']


def test_fault_unit_checks_its_folders_collects_every_row_module_and_builds_nothing() -> None:
    steps = {step.get('id', step.get('name', '')): step for step in _workflow_jobs()['fault-unit']['steps']}
    assert 'group-verify-step.sh fault-folders --skipped' in steps['fault-folders']['run']
    assert 'faults/run' in steps['fault-folders']['run']
    assert '--collect-only' in steps['fault-collect-tier1']['run']
    assert '--collect-only' in steps['fault-collect-tier2']['run']
    assert 'faults/run --resolve-only' in steps['fault-resolve']['run']
    for step in steps.values():
        assert 'Swatinem/rust-cache' not in str(step.get('uses', ''))
        assert 'rustup' not in str(step.get('run', ''))


def test_every_action_and_service_image_is_pinned() -> None:
    for name, job in _workflow_jobs().items():
        for step in job.get('steps', []):
            uses = step.get('uses')
            if uses is not None:
                assert re.fullmatch(r'[\w.-]+/[\w.-]+@[0-9a-f]{40}', uses), f'{name}: {uses}'
        for service in job.get('services', {}).values():
            assert re.fullmatch(r'[\w./:-]+@sha256:[0-9a-f]{64}', service['image']), (
                f'{name}: {service["image"]}'
            )


def test_the_fault_job_keeps_the_runner_kernel_log_before_the_artifact_upload() -> None:
    steps = _workflow_jobs()['fault']['steps']
    names = [step.get('name', '') for step in steps]
    start = steps[0]
    assert start['name'] == 'Record the job start'
    assert 'FAULT_JOB_START' in start['run']
    assert "date -u" in start['run']
    keep = next(step for step in steps if step.get('name') == 'Keep the runner kernel log of the job')
    assert keep['if'] == '${{ always() }}'
    assert keep['continue-on-error'] is True
    assert keep['timeout-minutes'] == 2
    assert 'journalctl --dmesg --since "${FAULT_JOB_START}" --no-pager' in keep['run']
    assert 'dmesg -T' in keep['run']
    assert 'out/kernel.log' in keep['run']
    assert names.index('Run the fault rows') < names.index(keep['name'])
    assert names.index(keep['name']) < names.index('Upload the fault report and logs')
    assert names.index(keep['name']) < names.index('Tear down the Compose stack')
    upload = next(step for step in steps if step.get('name') == 'Upload the fault report and logs')
    assert upload['with']['path'] == 'faults/${{ matrix.tier }}/out/**'


def test_every_tier2_test_that_runs_the_faketime_server_is_in_the_faketime_files() -> None:
    repository = Path(__file__).resolve().parents[2]
    named = {
        f'faults/tier2/tests/{path.name}'
        for path in (repository / 'faults/tier2/tests').glob('test_*.py')
        if "'pg-faketime'" in path.read_text(encoding='utf-8')
    }
    assert named <= group_verify.FAKETIME_FAULT_FILES, named - group_verify.FAKETIME_FAULT_FILES


def test_fault_plan_needs_faketime_for_libfaketime_files(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    l19_file = repo / 'faults' / 'tier2' / 'tests' / 'test_l19_db_clock_forward.py'
    l19_file.write_text(
        'import pytest\n'
        "@pytest.mark.fault_row('L19-claim-loss')\n"
        "@pytest.mark.fault_row('L19-db-forward')\n"
        "@pytest.mark.fault_row('L19-schedule-slot')\n"
        'async def test_l19_db_clock_forward(): pass\n',
        encoding='utf-8',
    )
    all_plan = _plan(repo, 'all')
    assert all_plan.needs_faketime_image
    by_id = {entry.id: entry for entry in all_plan.entries}
    assert by_id['tier2-l19-db-clock-forward'].needs_faketime
    assert by_id['tier2-l19-db-clock-forward'].to_matrix_dict()['needs_faketime'] is True
    assert not by_id['tier1-l01-outage'].needs_faketime
    assert by_id['tier1-l01-outage'].to_matrix_dict()['needs_faketime'] is False
    assert _plan(repo, 'L19-claim-loss').needs_faketime_image
    assert not _plan(repo, 'l1').needs_faketime_image

    jobs = _workflow_jobs()
    build_step = next(
        s for s in jobs['fault']['steps'] if s.get('name') == 'Build the images and start the Compose stack'
    )
    assert build_step['env']['NEEDS_FAKETIME'] == "${{ matrix.needs_faketime && 'true' || 'false' }}"
    assert 'mapfile -t tier2_services' in build_step['run']
    assert 'grep -qx' not in build_step['run']
    assert 'NEEDS_FAKETIME' in build_step['run']


# ---------------------------------------------------------------- stale functions

OLD_FUNCTION_SQL = (
    'CREATE OR REPLACE FUNCTION perennial.f(a int) RETURNS int AS $body$\n'
    '  SELECT a + 1;\n$body$ LANGUAGE sql;\n'
    'CREATE TABLE t (note text);\n'
)
NEWER_FUNCTION_SQL = (
    'CREATE OR REPLACE FUNCTION f(a int) RETURNS int AS $$ SELECT a + 2; $$ LANGUAGE sql;\n'
)


def write_chain_source(root: Path, later: Sequence[str]) -> None:
    """The source of the core with the entries `later` in its constant LATER_MIGRATIONS."""
    source = root / group_verify.MIGRATIONS_SOURCE
    source.parent.mkdir(parents=True, exist_ok=True)
    entries = ', '.join(f'LaterMigration {{ version: 2, sql: {text} }}' for text in later)
    source.write_text(
        f'pub(crate) const LATER_MIGRATIONS: &[LaterMigration] = &[{entries}];\n', encoding='utf-8'
    )


def migration_repository(tmp_path: Path, files: dict[str, str]) -> Path:
    """A repository with an empty baseline and `files` as its later migrations, in their order."""
    folder = tmp_path / 'core' / 'store' / 'migrations'
    folder.mkdir(parents=True)
    for name, text in files.items():
        (folder / name).write_text(text, encoding='utf-8')
    write_chain_source(tmp_path, [f'include_str!("../../migrations/{name}")' for name in files])
    return tmp_path


def migration_check(file: str, find: str) -> RevertCheck:
    return RevertCheck('stale', Path(file), find, 'X', 'true', SHORT_TIMEOUT, {})


def test_the_newest_definition_is_accepted(tmp_path: Path) -> None:
    root = migration_repository(
        tmp_path, {'1_a.sql': 'SELECT 1;', '2_b.sql': OLD_FUNCTION_SQL}
    )
    check = migration_check('core/store/migrations/2_b.sql', 'SELECT a + 1')
    assert group_verify.match_failures(root, [check]) == []


def test_an_older_definition_is_refused_and_names_the_newer_file(
    tmp_path: Path,
) -> None:
    root = migration_repository(
        tmp_path, {'1_a.sql': OLD_FUNCTION_SQL, '2_b.sql': NEWER_FUNCTION_SQL}
    )
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert 'stale' in failures[0]
    assert '`f`' in failures[0]
    assert '2_b.sql' in failures[0]


def test_a_function_renamed_and_created_again_is_refused(tmp_path: Path) -> None:
    root = migration_repository(
        tmp_path,
        {
            '1_a.sql': OLD_FUNCTION_SQL,
            '2_b.sql': 'ALTER FUNCTION perennial.f(int) RENAME TO g;\n',
            '3_c.sql': 'CREATE FUNCTION g(a int) RETURNS int AS $x$ SELECT 0; $x$ LANGUAGE sql;\n',
        },
    )
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert '`f`' in failures[0]
    assert '3_c.sql' in failures[0]


def test_a_function_renamed_without_an_argument_list_and_created_again_is_refused(
    tmp_path: Path,
) -> None:
    root = migration_repository(
        tmp_path,
        {
            '1_a.sql': OLD_FUNCTION_SQL,
            '2_b.sql': 'ALTER FUNCTION f RENAME TO g;\n',
            '3_c.sql': 'CREATE FUNCTION g(a int) RETURNS int AS $x$ SELECT 0; $x$ LANGUAGE sql;\n',
        },
    )
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert '`f`' in failures[0]
    assert '3_c.sql' in failures[0]


def test_a_find_outside_any_function_is_accepted(tmp_path: Path) -> None:
    root = migration_repository(
        tmp_path, {'1_a.sql': OLD_FUNCTION_SQL, '2_b.sql': NEWER_FUNCTION_SQL}
    )
    check = migration_check('core/store/migrations/1_a.sql', 'CREATE TABLE t')
    assert group_verify.match_failures(root, [check]) == []


def test_a_file_outside_the_migration_folder_is_untouched(tmp_path: Path) -> None:
    root = migration_repository(tmp_path, {'2_b.sql': NEWER_FUNCTION_SQL})
    (tmp_path / 'other').mkdir()
    (tmp_path / 'other' / '1_a.sql').write_text(OLD_FUNCTION_SQL, encoding='utf-8')
    check = migration_check('other/1_a.sql', 'SELECT a + 1')
    assert group_verify.match_failures(root, [check]) == []


def test_a_bound_that_is_hit_fails_the_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = migration_repository(
        tmp_path, {'1_a.sql': OLD_FUNCTION_SQL, '2_b.sql': NEWER_FUNCTION_SQL * 3}
    )
    monkeypatch.setattr(group_verify, 'MAX_FUNCTIONS_PER_MIGRATION', 2)
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert 'MAX_FUNCTIONS_PER_MIGRATION' in failures[0]
    assert '2_b.sql' in failures[0]


def test_too_many_later_migrations_fail_the_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = migration_repository(
        tmp_path,
        {'1_a.sql': OLD_FUNCTION_SQL, '2_b.sql': 'SELECT 1;', '3_c.sql': 'SELECT 2;'},
    )
    monkeypatch.setattr(group_verify, 'MAX_MIGRATION_FILES', 1)
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert 'MAX_MIGRATION_FILES' in failures[0]


HELPER_SQL = (
    'CREATE FUNCTION h(a int) RETURNS int AS $h$ SELECT a + 1; $h$ LANGUAGE sql;\n'
    'UPDATE t SET n = h(n);\n'
    'DROP FUNCTION h(int);\n'
)
LATER_HELPER_SQL = (
    'CREATE FUNCTION h(a int) RETURNS int AS $h$ SELECT a + 9; $h$ LANGUAGE sql;\n'
    'DROP FUNCTION h(int);\n'
)


def test_a_function_dropped_in_its_own_migration_is_accepted(tmp_path: Path) -> None:
    root = migration_repository(
        tmp_path, {'1_a.sql': HELPER_SQL, '2_b.sql': LATER_HELPER_SQL}
    )
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    assert group_verify.match_failures(root, [check]) == []


def test_a_drop_in_a_target_list_is_read_by_name(tmp_path: Path) -> None:
    helper = (
        'CREATE FUNCTION h(a int) RETURNS int AS $h$ SELECT a + 1; $h$ LANGUAGE sql;\n'
        'DROP FUNCTION IF EXISTS other(numeric(10, 2), text), perennial.H(int) CASCADE;\n'
    )
    root = migration_repository(
        tmp_path, {'1_a.sql': helper, '2_b.sql': LATER_HELPER_SQL}
    )
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    assert group_verify.match_failures(root, [check]) == []


def test_a_drop_inside_a_function_body_does_not_count(tmp_path: Path) -> None:
    dropper = (
        'CREATE FUNCTION h(a int) RETURNS int AS $h$ SELECT a + 1; $h$ LANGUAGE sql;\n'
        'CREATE FUNCTION g() RETURNS void AS $g$ BEGIN DROP FUNCTION h(int); END; '
        '$g$ LANGUAGE plpgsql;\n'
    )
    root = migration_repository(
        tmp_path, {'1_a.sql': dropper, '2_b.sql': LATER_HELPER_SQL}
    )
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert '`h`' in failures[0]
    assert '2_b.sql' in failures[0]


def test_a_drop_in_a_later_migration_keeps_the_older_definition_stale(
    tmp_path: Path,
) -> None:
    root = migration_repository(
        tmp_path,
        {
            '1_a.sql': OLD_FUNCTION_SQL,
            '2_b.sql': 'DROP FUNCTION f(int);\n' + NEWER_FUNCTION_SQL,
        },
    )
    check = migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert '`f`' in failures[0]
    assert '2_b.sql' in failures[0]


def test_the_contract_check_of_a_program_commit_checks_the_snapshot_of_the_commit() -> None:
    jobs = _workflow_jobs()
    step = next(s for s in jobs['static-checks']['steps'] if s.get('id') == 'contract-check')
    assert step['run'] == 'group-verify-step.sh contract-check .github/scripts/contract-check.sh'


HELPER_BODY_SQL = 'CREATE FUNCTION h(a int) RETURNS int AS $h$ SELECT a + 1; $h$ LANGUAGE sql;\n'


def _stale_failures_of(tmp_path: Path, files: dict[str, str], checked: str) -> list[str]:
    root = migration_repository(tmp_path, files)
    return group_verify.match_failures(
        root, [migration_check(f'core/store/migrations/{checked}', 'SELECT a + 1')]
    )


def test_a_drop_before_the_body_keeps_the_check_stale(tmp_path: Path) -> None:
    failures = _stale_failures_of(
        tmp_path,
        {'1_a.sql': 'DROP FUNCTION h(int);\n' + HELPER_BODY_SQL, '2_b.sql': LATER_HELPER_SQL},
        '1_a.sql',
    )
    assert len(failures) == 1
    assert '2_b.sql' in failures[0]


def test_a_drop_of_another_name_keeps_the_check_stale(tmp_path: Path) -> None:
    failures = _stale_failures_of(
        tmp_path,
        {'1_a.sql': HELPER_BODY_SQL + 'DROP FUNCTION other(int);\n', '2_b.sql': LATER_HELPER_SQL},
        '1_a.sql',
    )
    assert len(failures) == 1
    assert '2_b.sql' in failures[0]


def test_a_dropped_overload_of_a_live_function_keeps_the_check_stale(tmp_path: Path) -> None:
    new_form = (
        'CREATE FUNCTION h(a text) RETURNS int AS $h$ SELECT a + 1; $h$ LANGUAGE sql;\n'
        'DROP FUNCTION IF EXISTS h(int);\n'
    )
    failures = _stale_failures_of(
        tmp_path,
        {'1_a.sql': NEWER_FUNCTION_SQL.replace('f(', 'h('), '2_b.sql': new_form, '3_c.sql': LATER_HELPER_SQL},
        '2_b.sql',
    )
    assert len(failures) == 1
    assert '3_c.sql' in failures[0]


def test_a_baseline_function_is_live_before_the_first_migration(tmp_path: Path) -> None:
    root = migration_repository(
        tmp_path,
        {
            '1_a.sql': 'CREATE FUNCTION h(a text) RETURNS int AS $h$ SELECT a + 1; $h$ LANGUAGE sql;\n'
            'DROP FUNCTION h(int);\n',
            '2_b.sql': LATER_HELPER_SQL,
        },
    )
    (root / 'core' / 'store' / 'baseline').mkdir()
    (root / 'core' / 'store' / 'baseline' / '0_base.sql').write_text(HELPER_BODY_SQL, encoding='utf-8')
    failures = group_verify.match_failures(
        root, [migration_check('core/store/migrations/1_a.sql', 'SELECT a + 1')]
    )
    assert len(failures) == 1
    assert '2_b.sql' in failures[0]


def baseline_repository(tmp_path: Path, baseline: dict[str, str], later: dict[str, str]) -> Path:
    root = migration_repository(tmp_path, later)
    folder = root / group_verify.BASELINE_DIRECTORY
    folder.mkdir(parents=True)
    for name, text in baseline.items():
        (folder / name).write_text(text, encoding='utf-8')
    return root


@pytest.mark.parametrize(
    ('baseline', 'later', 'newer'),
    [
        ({'0001_a.sql': OLD_FUNCTION_SQL}, {'0002_b.sql': NEWER_FUNCTION_SQL}, '0002_b.sql'),
        ({'0004_a.sql': OLD_FUNCTION_SQL}, {'0002_b.sql': NEWER_FUNCTION_SQL}, '0002_b.sql'),
        ({'0001_a.sql': OLD_FUNCTION_SQL, '0002_c.sql': NEWER_FUNCTION_SQL}, {}, '0002_c.sql'),
    ],
    ids=['by a later migration', 'by a later migration with a lower number', 'by a later file of the baseline'],
)
def test_a_baseline_function_that_is_created_again_is_refused(
    tmp_path: Path, baseline: dict[str, str], later: dict[str, str], newer: str
) -> None:
    root = baseline_repository(tmp_path, baseline, later)
    check = migration_check(f'core/store/baseline/{next(iter(baseline))}', 'SELECT a + 1')
    failures = group_verify.match_failures(root, [check])
    assert len(failures) == 1
    assert newer in failures[0]


@pytest.mark.parametrize(
    ('source', 'cause'),
    [
        ('const OTHER: u8 = 1;\n', 'no constant LATER_MIGRATIONS'),
        ('const LATER_MIGRATIONS: &[LaterMigration] = &[LaterMigration { sql: "SELECT 1;" }];\n', 'has no `sql: include_str!'),
        (None, 'No such file'),
    ],
    ids=['no constant', 'a text in the source', 'no source'],
)
def test_a_chain_that_cannot_be_read_fails_the_check_of_a_sql_file(
    tmp_path: Path, source: str | None, cause: str
) -> None:
    root = baseline_repository(tmp_path, {'0001_a.sql': OLD_FUNCTION_SQL}, {})
    path = root / group_verify.MIGRATIONS_SOURCE
    path.unlink()
    if source is not None:
        path.write_text(source, encoding='utf-8')
    failures = group_verify.match_failures(root, [migration_check('core/store/baseline/0001_a.sql', 'SELECT a + 1')])
    assert len(failures) == 1
    assert cause in failures[0]


def test_the_checks_of_the_repository_are_judged_against_the_chain_of_the_core(tmp_path: Path) -> None:
    """The chain of the real core is read, and a migration that creates one of its functions again is seen."""
    repository = Path(__file__).resolve().parents[2]
    match group_verify.read_chain(repository):
        case Ok(value=chain):
            pass
        case other:
            pytest.fail(f'the chain is not read: {other}')
    assert len(chain) >= 6
    assert all((repository / path).is_file() for path in chain)
    match group_verify.load_checks(repository / 'ci' / 'revert-checks.toml'):
        case Ok(value=checks):
            pass
        case other:
            pytest.fail(f'the checks are not read: {other}')
    of_the_chain = [check for check in checks if check.file in chain]
    assert of_the_chain, 'no check of a file of the chain: this test proves nothing'
    assert group_verify.match_failures(repository, of_the_chain) == []

    texts = {path: (repository / path).read_text(encoding='utf-8') for path in chain}
    for path, text in texts.items():
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_text(text, encoding='utf-8')
    again = ''.join(text for path, text in texts.items() if path in {check.file for check in of_the_chain})
    (tmp_path / 'again.sql').write_text(again, encoding='utf-8')
    names = [f'include_str!("../../../../{path}")' for path in chain if path.parent != group_verify.BASELINE_DIRECTORY]
    write_chain_source(tmp_path, [*names, 'include_str!("../../../../again.sql")'])
    failures = group_verify.match_failures(tmp_path, of_the_chain)
    assert failures
    assert all('again.sql creates again' in failure for failure in failures)


def test_a_drop_in_a_comment_does_not_count(tmp_path: Path) -> None:
    failures = _stale_failures_of(
        tmp_path,
        {'1_a.sql': HELPER_BODY_SQL + '-- DROP FUNCTION h(int);\n', '2_b.sql': LATER_HELPER_SQL},
        '1_a.sql',
    )
    assert len(failures) == 1


def test_a_drop_inside_a_do_block_does_not_count(tmp_path: Path) -> None:
    conditional = (
        HELPER_BODY_SQL
        + 'DO $d$\nBEGIN\n    IF false THEN\n        DROP FUNCTION h(int);\n    END IF;\nEND\n$d$;\n'
    )
    failures = _stale_failures_of(
        tmp_path, {'1_a.sql': conditional, '2_b.sql': LATER_HELPER_SQL}, '1_a.sql'
    )
    assert len(failures) == 1


def test_a_helper_name_created_and_dropped_earlier_is_not_live(tmp_path: Path) -> None:
    failures = _stale_failures_of(
        tmp_path,
        {'1_a.sql': LATER_HELPER_SQL, '2_b.sql': HELPER_SQL, '3_c.sql': LATER_HELPER_SQL},
        '2_b.sql',
    )
    assert failures == []


def test_a_name_renamed_into_earlier_is_live(tmp_path: Path) -> None:
    failures = _stale_failures_of(
        tmp_path,
        {
            '1_a.sql': NEWER_FUNCTION_SQL.replace('f(', 'g('),
            '2_b.sql': 'ALTER FUNCTION g(int) RENAME TO h;\n',
            '3_c.sql': HELPER_SQL,
            '4_d.sql': LATER_HELPER_SQL,
        },
        '3_c.sql',
    )
    assert len(failures) == 1
    assert '4_d.sql' in failures[0]


# ---------------------------------------------------------------- the evidence of the guarantees page

EVIDENCE_PATH = WORKFLOW_PATH.with_name('evidence.yml')


@pytest.mark.parametrize('only_faults', [False, True])
@pytest.mark.parametrize('fault_rows', ['', 'all'])
def test_the_input_evidence_changes_only_the_job_evidence(fault_rows: str, only_faults: bool) -> None:
    inputs = {'ref': 'r', 'fault_rows': fault_rows, 'fault_profile': 'fast', 'only_faults': only_faults}
    without, with_it = (_simulate({**inputs, 'evidence': evidence}, PLAN_OUTPUTS) for evidence in ('', 'all'))
    assert (without.pop('evidence'), with_it.pop('evidence')) == ('skipped', 'success')
    assert without == with_it


def test_no_other_job_reads_the_input_or_the_job_evidence() -> None:
    for name, job in _workflow_jobs().items():
        if name != 'evidence':
            assert 'evidence' not in _needs(job), name
            assert 'evidence' not in json.dumps(job), name


def test_a_run_with_evidence_does_not_cancel_a_run_without_it() -> None:
    document: Any = yaml.safe_load(WORKFLOW_PATH.read_text(encoding='utf-8'))
    assert document[True]['workflow_dispatch']['inputs']['evidence']['default'] == ''
    assert document['concurrency']['group'].endswith("${{ inputs.evidence != '' && '-evidence' || '' }}")


def test_the_evidence_run_cannot_write_to_the_repository() -> None:
    document: Any = yaml.safe_load(EVIDENCE_PATH.read_text(encoding='utf-8'))
    assert document['permissions'] == {}
    for name, job in document['jobs'].items():
        assert job['permissions'] == {'contents': 'read'}, name
    assert _workflow_jobs()['evidence']['permissions'] == {'contents': 'read'}


def test_the_evidence_page_is_judged_also_after_a_failed_job() -> None:
    document: Any = yaml.safe_load(EVIDENCE_PATH.read_text(encoding='utf-8'))
    page = document['jobs']['page']
    assert page['if'] == 'always()'
    assert set(page['needs']) == {'plan', 'proofs'}


def _evidence_groups(names: str = 'all') -> dict[str, tuple[evidence_plan.Proof, ...]]:
    repository = evidence_plan.REPOSITORY
    proofs = evidence_plan.selected(evidence_plan.read_claimed_proofs(repository), names)
    return evidence_plan.groups_of(proofs, evidence_plan.files_of_rows(repository))


def test_each_claimed_proof_is_in_one_group() -> None:
    manifest = evidence_plan.load_manifest(evidence_plan.REPOSITORY / 'faults/manifest.toml')
    assert not isinstance(manifest, evidence_plan.Err)
    claims = evidence_plan.load_claims(evidence_plan.REPOSITORY / 'spec/model/guarantees.toml', manifest.value)
    assert not isinstance(claims, evidence_plan.Err)
    groups = _evidence_groups()
    planned = [proof for members in groups.values() for proof in members]
    assert {proof.entry.id for proof in planned} == evidence_plan.claimed_ids(claims.value)
    assert len({(proof.entry.client, proof.entry.id, proof.entry.requires) for proof in planned}) == len(planned)
    assert len(groups) <= 256, 'a matrix of GitHub has at most 256 jobs'


def test_the_manifest_of_each_group_reads_back_as_its_proofs(tmp_path: Path) -> None:
    for name, members in _evidence_groups().items():
        path = tmp_path / f'{name}.toml'
        path.write_text(evidence_plan.manifest_text(members), encoding='utf-8')
        manifest = evidence_plan.load_manifest(path)
        assert not isinstance(manifest, evidence_plan.Err), manifest
        assert manifest.value.entries == tuple(proof.entry for proof in members)


def test_a_trial_selects_rows_by_name_and_tests_by_requirement_or_part() -> None:
    members = [proof.entry for proofs in _evidence_groups('L2,pgbouncer,death_span_tests').values() for proof in proofs]
    rows = {entry.id for entry in members if entry.runner is evidence_plan.RunnerKind.HARNESS_ROW}
    assert rows == {'L2'}
    pooled = {entry.id for entry in members if 'pgbouncer' in {requirement.value for requirement in entry.requires}}
    others = {entry.id for entry in members} - rows - pooled
    assert pooled and others and all('death_span_tests' in name for name in others)


@pytest.mark.parametrize('names', ['L2,no_such_proof', ',', ''])
def test_a_name_that_selects_nothing_is_refused(names: str) -> None:
    with pytest.raises(evidence_plan.PlanError):
        _evidence_groups(names)


def test_each_rust_program_is_compiled_once() -> None:
    for name, members in _evidence_groups().items():
        lines = [line for line in evidence_plan.compile_text(members).splitlines() if line.startswith('cargo test')]
        assert len(lines) == len(set(lines))
        assert bool(lines) == name.startswith('rust-'), name


@pytest.mark.parametrize(
    ('verdict', 'amber_allowed', 'passes'),
    [
        ('GREEN', False, True),
        ('AMBER', True, True),
        ('AMBER', False, False),
        ('RED', True, False),
        ('INCONCLUSIVE', True, False),
        ('NOT_EXERCISED', True, False),
        ('SETUP_FAILED', True, False),
        (None, True, False),
    ],
)
def test_a_proof_needs_a_passed_result(verdict: str | None, amber_allowed: bool, passes: bool) -> None:
    entry = next(
        proof.entry for proofs in _evidence_groups().values() for proof in proofs if proof.entry.amber_allowed is amber_allowed
    )
    result = {'client': entry.client.value, 'cell': entry.cell, 'id': entry.id, 'verdict': verdict}
    found = evidence_plan.not_passed([entry], [] if verdict is None else [result])  # type: ignore[list-item]
    assert (found == []) is passes


def test_the_judge_is_red_without_a_report(tmp_path: Path) -> None:
    members = next(iter(_evidence_groups('L2').values()))
    (tmp_path / 'manifest.toml').write_text(evidence_plan.manifest_text(members), encoding='utf-8')
    arguments = ['judge', '--manifest', str(tmp_path / 'manifest.toml'), '--report', str(tmp_path / 'report.json')]
    assert evidence_plan.main(arguments) == 1
