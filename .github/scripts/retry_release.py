"""Reruns the failed jobs of a release run while GitHub has no macOS runner for them.

    python3 -I .github/scripts/retry_release.py <run id> [--attempts 8]

Start it in a checkout of the repository, after the command that starts release.yml. It waits for the end of the run.
When every failed job is a macOS job that GitHub cancelled because no runner took it, it reruns the failed jobs and
waits again. The annotation of the job decides that, not its conclusion: a job that a person cancelled looks the same
otherwise. Any other failure stops it at once. A rerun keeps the jobs that are green.

It starts no publish job by itself: release.yml starts those when every build is green, in the same run.

Needs: gh with a login that may rerun a workflow of the repository.
Exit codes: 0 the run is green, 1 a job failed for another cause, 2 the arguments are wrong or the run is not one of
release.yml, 3 every rerun is used, 4 GitHub gave no usable answer. After 3 or 4 it can be started again: it goes on
from the state of the run.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

RELEASE_WORKFLOW: Final[str] = '.github/workflows/release.yml'
NO_RUNNER: Final[str] = 'not acquired by Runner'
MACOS_LABEL: Final[str] = 'macos'
# The macOS wheel of 0.9.0 needed 7 reruns; this is one more.
DEFAULT_ATTEMPTS: Final[int] = 8
# Engine tuning: a longer wait only shows the end of the run later.
POLL_SECONDS: Final[int] = 60
# Engine tuning: GitHub answers some reads with 502 for a few minutes. Fewer reads only stop the script earlier.
READS_BEFORE_GIVING_UP: Final[int] = 10
ANSWER_SECONDS: Final[int] = 60
# GitHub answers 502 for 100 jobs of a run with more than 100 of them, and answers for 30.
JOBS_PER_PAGE: Final[int] = 30
GREEN: Final[frozenset[str]] = frozenset({'success', 'skipped', 'neutral'})


@dataclass(frozen=True, slots=True)
class Green:
    pass


@dataclass(frozen=True, slots=True)
class NoMacosRunner:
    """Every failed job is a macOS job that no runner took."""

    jobs: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OtherFailure:
    causes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NoAnswer:
    """GitHub gave no usable answer. A rerun that was asked for can have started."""

    cause: str


@dataclass(frozen=True, slots=True)
class Answer:
    # SAFETY: the JSON of the GitHub API; each reader names the fields that it takes.
    body: Any


@dataclass(frozen=True, slots=True)
class Ended:
    attempt: int
    conclusion: str


Job = dict[str, Any]  # SAFETY: as Answer.body
Verdict = Green | NoMacosRunner | OtherFailure
Api = Callable[[str, str], Answer | NoAnswer]


def gh_api(method: str, path: str) -> Answer | NoAnswer:
    """One request about the repository of the checkout."""
    command = ['gh', 'api', '--method', method, f'repos/{{owner}}/{{repo}}/{path}']
    try:
        ended = subprocess.run(
            command, capture_output=True, text=True, check=False, timeout=ANSWER_SECONDS
        )
    except subprocess.TimeoutExpired:
        return NoAnswer(f'{method} {path}: no answer in {ANSWER_SECONDS} s')
    if ended.returncode != 0:
        return NoAnswer(f'{method} {path}: {ended.stderr.strip()}')
    try:
        return Answer(json.loads(ended.stdout or 'null'))
    except json.JSONDecodeError:
        return NoAnswer(f'{method} {path}: the answer is no JSON')


@dataclass(frozen=True, slots=True)
class Release:
    """One run of release.yml, read through `api`."""

    run_id: int
    api: Api
    sleep: Callable[[float], None]

    def read(self, path: str) -> Answer | NoAnswer:
        """A read has no effect, so it is repeated, up to READS_BEFORE_GIVING_UP times."""
        answer = self.api('GET', path)
        for _ in range(READS_BEFORE_GIVING_UP - 1):
            if isinstance(answer, Answer):
                break
            self.sleep(POLL_SECONDS)
            answer = self.api('GET', path)
        return answer

    def rerun_failed_jobs(self) -> Answer | NoAnswer:
        return self.api('POST', f'actions/runs/{self.run_id}/rerun-failed-jobs')

    def ended(self, attempt: int) -> Ended | NoAnswer:
        """Waits until the run ended in `attempt` or a later one.

        The run bounds the wait: GitHub ends every job, also one that waits for a runner or an approval.
        """
        while True:
            answer = self.read(f'actions/runs/{self.run_id}')
            if isinstance(answer, NoAnswer):
                return answer
            run = answer.body
            if run['status'] == 'completed' and run['run_attempt'] >= attempt:
                return Ended(run['run_attempt'], run['conclusion'])
            self.sleep(POLL_SECONDS)

    def failed_jobs(self, attempt: int) -> list[Job] | NoAnswer:
        jobs: list[Job] = []
        page = 1
        while True:
            answer = self.read(
                f'actions/runs/{self.run_id}/attempts/{attempt}/jobs?per_page={JOBS_PER_PAGE}&page={page}'
            )
            if isinstance(answer, NoAnswer):
                return answer
            jobs += answer.body['jobs']
            total = answer.body['total_count']
            if len(jobs) >= total:
                return [job for job in jobs if job['conclusion'] not in GREEN]
            if not answer.body['jobs']:
                return NoAnswer(f'attempt {attempt}: only {len(jobs)} of {total} jobs')
            page += 1

    def lacked_a_macos_runner(self, job: Job) -> bool | NoAnswer:
        if job['conclusion'] != 'cancelled' or job['runner_name']:
            return False
        if not any(label.startswith(MACOS_LABEL) for label in job['labels']):
            return False
        notes = self.read(f'check-runs/{job["id"]}/annotations')
        if isinstance(notes, NoAnswer):
            return notes
        return any(NO_RUNNER in note['message'] for note in notes.body)

    def verdict(self, ended: Ended) -> Verdict | NoAnswer:
        if ended.conclusion == 'success':
            return Green()
        failed = self.failed_jobs(ended.attempt)
        if isinstance(failed, NoAnswer):
            return failed
        if not failed:
            return OtherFailure(
                (f'the run ended as {ended.conclusion}, and no job of it failed',)
            )
        others: list[str] = []
        for job in failed:
            lacked = self.lacked_a_macos_runner(job)
            if isinstance(lacked, NoAnswer):
                return lacked
            if not lacked:
                others.append(f'{job["name"]}: {job["conclusion"]}')
        return (
            OtherFailure(tuple(others))
            if others
            else NoMacosRunner(tuple(job['name'] for job in failed))
        )


def say(text: str) -> None:
    print(f'{datetime.now(UTC):%Y-%m-%d %H:%M} UTC  {text}', flush=True)


def without_answer(missing: NoAnswer) -> int:
    say(f'stopped: GitHub gave no usable answer: {missing.cause}')
    return 4


def retry(release: Release, reruns: int) -> int:
    """Waits and reruns, at most `reruns` times; the exit code."""
    attempt = 1
    for used in range(reruns + 1):
        ended = release.ended(attempt)
        if isinstance(ended, NoAnswer):
            return without_answer(ended)
        attempt = ended.attempt
        match release.verdict(ended):
            case NoAnswer() as missing:
                return without_answer(missing)
            case Green():
                say(f'attempt {attempt}: green')
                return 0
            case OtherFailure(causes):
                say(
                    f'attempt {attempt}: stopped, another cause than a missing macOS runner: {"; ".join(causes)}'
                )
                return 1
            case NoMacosRunner(jobs):
                say(f'attempt {attempt}: no macOS runner for {"; ".join(jobs)}')
        if used < reruns:
            started = release.rerun_failed_jobs()
            if isinstance(started, NoAnswer):
                return without_answer(started)
            attempt += 1
            say(f'attempt {attempt}: started, rerun {used + 1} of {reruns}')
    say(f'stopped: {reruns} reruns are used')
    return 3


def positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f'{value} is below 1')
    return value


def main(
    arguments: list[str], api: Api = gh_api, sleep: Callable[[float], None] = time.sleep
) -> int:
    parser = argparse.ArgumentParser(
        description='Rerun a release run while GitHub has no macOS runner for its jobs.'
    )
    parser.add_argument(
        'run_id', type=positive, help='the id of the run of release.yml'
    )
    parser.add_argument(
        '--attempts',
        type=positive,
        default=DEFAULT_ATTEMPTS,
        help='the most reruns that it starts (default: %(default)s)',
    )
    given = parser.parse_args(arguments)
    release = Release(given.run_id, api, sleep)
    run = release.read(f'actions/runs/{given.run_id}')
    if isinstance(run, NoAnswer):
        return without_answer(run)
    if run.body['path'] != RELEASE_WORKFLOW:
        say(
            f'run {given.run_id} is a run of {run.body["path"]}, not of {RELEASE_WORKFLOW}'
        )
        return 2
    return retry(release, given.attempts)


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
