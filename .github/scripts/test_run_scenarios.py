"""The rules of scripts/run_scenarios.py: a file that passed no test is red, and the parts run each file once."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / 'scripts' / 'run_scenarios.py'
spec = importlib.util.spec_from_file_location('run_scenarios', SCRIPT)
assert spec is not None and spec.loader is not None
run_scenarios = importlib.util.module_from_spec(spec)
sys.modules['run_scenarios'] = run_scenarios
spec.loader.exec_module(run_scenarios)


@pytest.mark.parametrize(
    ('output', 'passed'),
    [
        ('running 3 tests\n\ntest result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 9.01s\n', 3),
        ('test result: ok. 2 passed; 0 failed\n\n     Running tests/b.rs\ntest result: ok. 1 passed; 0 failed; 0 ignored\n', 3),
        ('test result: ok. 0 passed; 0 failed; 5 ignored; 0 measured; 0 filtered out; finished in 0.00s\n', 0),
        ('bun test v1.4.4\n\n 6 pass\n 1 skip\n 0 fail\nRan 7 tests across 1 file. [35.13s]\n', 6),
        (' 0 pass\n 0 fail\nRan 0 tests across 1 file. [265.00ms]\n', 0),
        ('tests/a.py ....  [100%]\n\n============ 4 passed in 27.42s ============\n', 4),
        ('=========== 1 skipped, 2 passed, 3 warnings in 2.51s ===========\n', 2),
        ('============ 3 skipped in 0.51s ============\n', 0),
        ('....                                                                     [100%]\n4 passed in 26.93s\n', 4),
        ('6 passed in 85.99s (0:01:25)\n', 6),
        ('1 skipped, 2 passed, 3 warnings in 2.51s\n', 2),
        ('3 skipped in 0.51s\n', 0),
        ('a worker says: 5 passed the gate\n', 0),
        ('5 passed the gate\n', 0),
        ('', 0),
    ],
)
def test_the_passed_tests_of_each_kind_of_program_are_counted(output: str, passed: int) -> None:
    assert run_scenarios.passed_tests(output) == passed


@pytest.mark.parametrize(
    ('program', 'exit_code'),
    [
        ('print("test result: ok. 1 passed; 0 failed")', 0),
        ('print("test result: ok. 0 passed; 0 failed")', run_scenarios.NO_TEST_PASSED),
        ('import sys; print(" 1 pass"); sys.exit(3)', 3),
    ],
)
def test_a_file_that_passed_no_test_is_red(tmp_path: Path, program: str, exit_code: int) -> None:
    file = run_scenarios.ScenarioFile('probe', (sys.executable, '-c', program), tmp_path)
    ended = run_scenarios.run_file(file, 0, 'perennial_probe', tmp_path)
    assert ended.exit_code == exit_code
    assert ('passed no test' in ended.log.read_text()) == (exit_code == run_scenarios.NO_TEST_PASSED)


def test_each_file_of_a_suite_is_in_one_part_and_the_parts_take_about_the_same_time() -> None:
    suites = {
        'python': run_scenarios.python_files(), 'typescript': run_scenarios.typescript_files(),
        'typescript-live': run_scenarios.typescript_live_files(),
    }
    for client, files in suites.items():
        names = [file.name for file in files]
        seconds = run_scenarios.seconds_of(client)
        for count in range(1, 9):
            parts = [run_scenarios.Part(number, count).of(names, seconds) for number in range(1, count + 1)]
            assert sorted(name for part in parts for name in part) == sorted(names), (client, count)
        if seconds:
            # A name that no file has is an entry of a file that is gone.
            assert seconds.keys() <= set(names), client
            sums = [sum(seconds.get(name, 0) for name in part) for part in (run_scenarios.Part(k, 6).of(names, seconds) for k in range(1, 7))]
            assert max(sums) - min(sums) <= max(seconds.values()), (client, sums)


def test_the_parts_of_the_rust_scenarios_build_each_test_file_once() -> None:
    names = run_scenarios.rust_names()
    parts = [run_scenarios.Part(number, 3).of(names, {}) for number in (1, 2, 3)]
    assert sorted(name for part in parts for name in part) == names
    files = (SCRIPT.parents[1] / 'clients/rust/tests/e2e/tests').glob('*.rs')
    assert names == sorted(file.stem for file in files)
    command = run_scenarios.rust_build(parts[0])
    assert [command[at + 1] for at, argument in enumerate(command) if argument == '--test'] == parts[0]


@pytest.mark.parametrize('client', ['python', 'typescript', 'typescript-live', 'rust'])
def test_the_prefix_of_a_file_with_a_number_of_three_digits_is_short_enough_for_every_scenario(client: str) -> None:
    # 18 bytes: the longest prefix with which every scenario of the three clients made its databases.
    prefix = run_scenarios.database_prefix(client, run_scenarios.Part(1, 1))
    assert len(f'{prefix}999_'.encode()) <= 18
