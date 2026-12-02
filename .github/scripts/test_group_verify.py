"""Tests of group_verify.py: one per outcome of the plan, the run and the summary.

    uvx pytest .github/scripts/test_group_verify.py

The commands are small shell commands on a file in a temporary folder; no
build runs.
"""

from __future__ import annotations

import json
import re
from datetime import timedelta
from pathlib import Path

import group_verify
import pytest
from group_verify import CheckResult, Err, JobResult, Ok, Outcome, RevertCheck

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
    command = f"{GUARD_TEST} || {{ echo 'error: could not compile `horsies-core` (lib test)'; exit 101; }}"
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
    assert (
        output.read_text(encoding='utf-8') == 'ids=["guard-line", "second"]\ncount=2\n'
    )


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
        'revert': JobResult.FAILURE,
    }
    steps = {
        'static-checks': [
            group_verify.StepRecord('fmt', True, '0'),
            group_verify.StepRecord('clippy', False, '101'),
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
        'async def test_l01_lock(): pass\n',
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
        '@pytest.mark.fault_row("L24-no-loss", "L24-regain")\n'
        'async def test_l24_short(): pass\n'
        '@pytest.mark.fault_row("L25-no-loss", "L25-past-bound")\n'
        'async def test_l25_long(): pass\n',
        encoding='utf-8',
    )
    (tmp_path / 'faults' / 'manifest.toml').write_text(
        '[[entry]]\nid = "L1-refuse"\nclient = "python"\n'
        '[[entry]]\nid = "L1-lock"\nclient = "python"\n'
        '[[entry]]\nid = "L10"\nclient = "python"\n'
        '[[entry]]\nid = "L15-python-cold"\nclient = "python"\n'
        '[[entry]]\nid = "L15-rust-cold"\nclient = "rust"\n'
        '[[entry]]\nid = "L15-ts-cold"\nclient = "typescript"\n'
        '[[entry]]\nid = "L24-no-loss"\nclient = "python"\n'
        '[[entry]]\nid = "L25-no-loss"\nclient = "python"\n',
        encoding='utf-8',
    )
    return tmp_path


def test_fault_plan_resolves_all_tiers_and_client_requirements(tmp_path: Path) -> None:
    repo = _make_fault_repo(tmp_path)
    res = group_verify.plan_fault_rows(repo, 'all')
    assert isinstance(res, Ok), res
    plan = res.value
    assert [e.id for e in plan.entries] == [
        'tier1-l01-outage',
        'tier1-l10-poison',
        'tier1-l15-web',
        'tier2-l24-l25-failover',
    ]
    assert plan.has_tier1 is True
    assert plan.has_tier2 is True
    assert plan.needs_rust_worker is True
    assert plan.needs_ts_addon is True
    by_id = {e.id: e for e in plan.entries}
    assert by_id['tier1-l01-outage'].targets == ('faults/tier1/tests/test_l01_outage.py',)
    assert by_id['tier1-l01-outage'].needs_rust is False
    assert by_id['tier1-l15-web'].needs_rust is True
    assert by_id['tier1-l15-web'].needs_ts is True


def test_fault_plan_row_number_boundary_excludes_l10_and_isolates_node_ids(
    tmp_path: Path,
) -> None:
    repo = _make_fault_repo(tmp_path)

    # "l1" must match L1-* only, never L10 or L15.
    res_l1 = group_verify.plan_fault_rows(repo, 'l1')
    assert isinstance(res_l1, Ok), res_l1
    assert [e.id for e in res_l1.value.entries] == ['tier1-l01-outage']
    assert res_l1.value.entries[0].targets == ('faults/tier1/tests/test_l01_outage.py',)

    # Exact marker + tier2 selector narrows to exact node IDs and skips Rust/TS builds.
    res_narrow = group_verify.plan_fault_rows(repo, 'L1-lock, l24')
    assert isinstance(res_narrow, Ok), res_narrow
    by_id = {e.id: e for e in res_narrow.value.entries}
    assert set(by_id) == {'tier1-l01-outage', 'tier2-l24-l25-failover'}
    assert by_id['tier1-l01-outage'].targets == (
        'faults/tier1/tests/test_l01_outage.py::test_l01_lock',
    )
    assert by_id['tier2-l24-l25-failover'].targets == (
        'faults/tier2/tests/test_l24_l25_failover.py::test_l24_short',
    )
    assert res_narrow.value.needs_rust_worker is False
    assert res_narrow.value.needs_ts_addon is False

    # Selecting only L15-rust-cold requires Rust worker only, not TS addon.
    res_rust = group_verify.plan_fault_rows(repo, 'L15-rust-cold')
    assert isinstance(res_rust, Ok), res_rust
    assert res_rust.value.needs_rust_worker is True
    assert res_rust.value.needs_ts_addon is False


def test_fault_plan_empty_unknown_and_github_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_fault_repo(tmp_path)
    empty = group_verify.plan_fault_rows(repo, '   ')
    assert empty == Ok(group_verify.FaultPlan(entries=()))

    unknown = group_verify.plan_fault_rows(repo, 'l999')
    assert isinstance(unknown, Err)
    assert 'matched no fault test' in unknown.error

    out = tmp_path / 'gh_output'
    monkeypatch.setenv('GITHUB_OUTPUT', str(out))
    assert group_verify.command_fault_plan(repo, 'l24 or l25') == 0
    lines = dict(line.split('=', 1) for line in out.read_text(encoding='utf-8').splitlines())
    assert lines['count'] == '1'
    assert lines['has_tier1'] == 'false'
    assert lines['has_tier2'] == 'true'
    assert lines['needs_rust_worker'] == 'false'
    assert lines['needs_ts_addon'] == 'false'
    assert json.loads(lines['ids']) == ['tier2-l24-l25-failover']


def test_summary_aggregates_fault_reports_and_missing_jobs(tmp_path: Path) -> None:
    art_dir = tmp_path / 'artifacts'
    tier2_artifact_dir = art_dir / 'group-verify-fault-tier2-l24-l25'
    tier2_artifact_dir.mkdir(parents=True)
    (tier2_artifact_dir / 'report.json').write_text(
        json.dumps(
            {
                'profile': 'default-bounds',
                'rows': [
                    {
                        'row': 'L24-no-loss',
                        'verdict': 'GREEN',
                        'calibrated': True,
                        'duration_s': 96.8,
                        'invariants_ok': True,
                        'summary': 'ok|clean',
                    },
                    {
                        'row': 'L24-regain',
                        'verdict': 'INCONCLUSIVE',
                        'calibrated': False,
                        'duration_s': 48.3,
                        'invariants_ok': True,
                        'summary': 'T<=O',
                    },
                ],
            }
        ),
        encoding='utf-8',
    )

    rows, missing = group_verify.read_fault_reports(
        art_dir, ['tier2-l24-l25', 'tier1-l18-peer']
    )
    assert len(rows) == 2
    assert missing == ['tier1-l18-peer']

    text = group_verify.render_summary(
        {'fault-plan': JobResult.SUCCESS, 'fault': JobResult.FAILURE},
        {},
        {},
        'program/durable-execution',
        'deadbeef',
        fault_rows=rows,
        missing_fault_jobs=missing,
    )
    assert '## Fault rows (2)' in text
    assert '| `tier2-l24-l25` | `L24-no-loss` | `default-bounds` | **GREEN** | yes | 96.8s | ok | ok/clean |' in text
    assert '| `tier1-l18-peer` | `-` | `-` | **NO_RESULT** | no | - | FAIL |' in text
    assert 'Non-GREEN fault rows: `L24-regain (INCONCLUSIVE)`, `tier1-l18-peer (NO_RESULT)`' in text


def test_group_verify_workflow_runs_fault_unit_and_resolve_only_on_every_group_run() -> None:
    workflow_path = Path(__file__).resolve().parents[1] / 'workflows' / 'group-verify.yml'
    text = workflow_path.read_text(encoding='utf-8')

    fault_unit_match = re.search(
        r'^  fault-unit:\n(?P<body>(?:^(?:    .*|)\n)+)',
        text,
        flags=re.MULTILINE,
    )
    assert fault_unit_match is not None, 'fault-unit job missing from group-verify.yml'
    fault_unit_body = fault_unit_match.group('body')

    # Runs on every group run (not gated on fault_rows or fault-plan success).
    assert "needs.resolve.result == 'success'" in fault_unit_body
    assert "needs.fault-plan.result != 'failure'" in fault_unit_body
    assert "needs.python-wheel.result == 'success'" in fault_unit_body
    assert "needs.fault-plan.result == 'success'" not in fault_unit_body
    assert "inputs.fault_rows != ''" not in fault_unit_body

    # Runs both fault-harness unit tests and `faults/run --resolve-only` via group-verify-step.sh.
    assert 'faults/tests_unit' in fault_unit_body
    assert 'faults/tier1/tests_unit' in fault_unit_body
    assert 'faults/tier2/tests_unit' in fault_unit_body
    assert 'group-verify-step.sh fault-unit-tests' in fault_unit_body
    assert 'group-verify-step.sh fault-resolve uv run --no-sync python faults/run --resolve-only' in fault_unit_body
    assert 'name: group-verify-${{ github.job }}' in fault_unit_body

    # Live Docker fault matrix remains opt-in via fault_rows.
    fault_plan_match = re.search(
        r'^  fault-plan:\n(?P<body>(?:^(?:    .*|)\n)+)',
        text,
        flags=re.MULTILINE,
    )
    assert fault_plan_match is not None
    assert "if: ${{ inputs.fault_rows != '' }}" in fault_plan_match.group('body')
