"""retry_release.py against a stand-in for the GitHub API: which failures it reruns, and where it stops."""

from __future__ import annotations

import importlib.util
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

SCRIPT = Path(__file__).with_name('retry_release.py')
spec = importlib.util.spec_from_file_location('retry_release', SCRIPT)
assert spec is not None and spec.loader is not None
retry_release = importlib.util.module_from_spec(spec)
sys.modules['retry_release'] = retry_release
spec.loader.exec_module(retry_release)

Job = dict[str, Any]  # SAFETY: a job in the JSON of the GitHub API
GREEN_JOB: Job = {
    'id': 1,
    'name': 'tests',
    'conclusion': 'success',
    'labels': ['ubuntu-latest'],
    'runner_name': 'r',
}
NO_RUNNER = (
    'The job was not acquired by Runner of type hosted even after multiple attempts'
)


def job(
    note: str = NO_RUNNER, **changed: Any
) -> Job:  # SAFETY: the fields of a job have values of many types
    waited = {
        'id': 7,
        'name': 'build-wheels (macos-arm64)',
        'conclusion': 'cancelled',
        'labels': ['macos-15'],
        'runner_name': '',
    }
    return waited | {'note': note} | changed


class GitHub:
    """Attempt n of the run ends with the jobs `attempts[n - 1]`."""

    def __init__(
        self, *attempts: list[Job], path: str = '.github/workflows/release.yml'
    ) -> None:
        self.attempts, self.path = attempts, path
        self.attempt, self.reruns, self.failing_reads = 1, 0, 0
        self.refuses_reruns = False

    def __call__(
        self, method: str, path: str
    ) -> Any:  # SAFETY: Answer or NoAnswer of a module that the test loads by path
        if method == 'POST':
            assert path == 'actions/runs/5/rerun-failed-jobs'
            if self.refuses_reruns:
                return retry_release.NoAnswer('403')
            self.attempt += 1
            self.reruns += 1
            return retry_release.Answer(None)
        if self.failing_reads:
            self.failing_reads -= 1
            return retry_release.NoAnswer('502')
        return retry_release.Answer(self.body(path))

    def body(self, path: str) -> Any:  # SAFETY: the JSON of the GitHub API
        jobs = [GREEN_JOB, *self.attempts[self.attempt - 1]]
        if path == 'actions/runs/5':
            green = all(each['conclusion'] == 'success' for each in jobs)
            conclusion = 'success' if green else 'failure'
            return {
                'path': self.path,
                'status': 'completed',
                'run_attempt': self.attempt,
                'conclusion': conclusion,
            }
        if found := re.fullmatch(r'check-runs/(\d+)/annotations', path):
            return [
                {'message': each['note']}
                for each in jobs
                if each['id'] == int(found[1])
            ]
        page = re.fullmatch(
            rf'actions/runs/5/attempts/{self.attempt}/jobs\?per_page=30&page=(\d+)',
            path,
        )
        assert page is not None, path
        # One job on each page, so that a missed page shows.
        return {'total_count': len(jobs), 'jobs': jobs[int(page[1]) - 1 : int(page[1])]}


def run(github: GitHub, *arguments: str) -> int:
    return retry_release.main(['5', *arguments], github, lambda _seconds: None)


def test_it_reruns_until_a_runner_takes_each_macos_job(
    capsys: pytest.CaptureFixture[str],
) -> None:
    github = GitHub([job(), job(id=8, name='check-npm')], [job()], [])
    assert (run(github), github.reruns) == (0, 2)
    lines = capsys.readouterr().out.splitlines()
    assert all(
        re.match(r'\d{4}-\d\d-\d\d \d\d:\d\d UTC  attempt \d: ', line) for line in lines
    ), lines
    assert [line.split('UTC  ')[1] for line in lines] == [
        'attempt 1: no macOS runner for build-wheels (macos-arm64); check-npm',
        'attempt 2: started, rerun 1 of 8',
        'attempt 2: no macOS runner for build-wheels (macos-arm64)',
        'attempt 3: started, rerun 2 of 8',
        'attempt 3: green',
    ]


@pytest.mark.parametrize(
    'other',
    [
        job(note='The run was canceled by @someone.'),
        job(conclusion='failure', runner_name='GitHub Actions 1'),
        job(runner_name='GitHub Actions 1'),
        job(labels=['ubuntu-latest']),
    ],
    ids=[
        'cancelled by a person',
        'failed on a runner',
        'cancelled on a runner',
        'no runner for Linux',
    ],
)
def test_any_other_failure_stops_it_at_once(
    other: Job, capsys: pytest.CaptureFixture[str]
) -> None:
    github = GitHub([job(), other | {'id': 9, 'name': 'the other job'}])
    assert (run(github), github.reruns) == (1, 0)
    assert 'the other job' in capsys.readouterr().out


def test_it_stops_after_the_given_number_of_reruns() -> None:
    github = GitHub(*[[job()]] * 3)
    assert (run(github, '--attempts', '2'), github.reruns) == (3, 2)


def test_a_run_of_another_workflow_is_refused() -> None:
    github = GitHub([job()], path='.github/workflows/tests.yml')
    assert (run(github), github.reruns) == (2, 0)


@pytest.mark.parametrize(('failing_reads', 'code'), [(9, 0), (10, 4)])
def test_it_repeats_a_read_that_fails_and_gives_up_after_ten(
    failing_reads: int, code: int
) -> None:
    github = GitHub([])
    github.failing_reads = failing_reads
    assert run(github) == code


def test_a_rerun_without_an_answer_is_not_asked_for_again() -> None:
    github = GitHub([job()])
    github.refuses_reruns = True
    assert (run(github), github.reruns) == (4, 0)


@pytest.mark.parametrize(
    ('gh', 'answer'),
    [('echo \'{"a": 1}\'', {'a': 1}), ('exit 1', None), ('echo no', None)],
    ids=['json', 'refused', 'no json'],
)
def test_the_answer_of_gh_is_json_or_no_answer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    gh: str,
    answer: dict[str, int] | None,
) -> None:
    (tmp_path / 'gh').write_text(f'#!/bin/sh\n{gh}\n', encoding='utf-8')
    (tmp_path / 'gh').chmod(0o755)
    monkeypatch.setenv('PATH', f'{tmp_path}:{os.environ["PATH"]}')
    got = retry_release.gh_api('GET', 'actions/runs/5')
    assert (
        isinstance(got, retry_release.NoAnswer)
        if answer is None
        else got == retry_release.Answer(answer)
    )


def test_it_starts_by_the_command_of_its_text() -> None:
    command = [sys.executable, '-I', str(SCRIPT), '--help']
    assert (
        '--attempts'
        in subprocess.run(
            command, capture_output=True, text=True, check=True, timeout=30
        ).stdout
    )
