"""The crash rule of a task, derived from its retry policy
(`horsies.core.models.crash_rule`), and the `check` line it prints."""

from __future__ import annotations

import pytest
from pydantic import SecretStr

from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.tasks import OperationalCode, RetryPolicy, TaskError
from horsies.core.models.crash_rule import (
    MAX_ATTEMPTS,
    EndsFailed,
    RetriedUpTo,
    StoredOptionsUnreadable,
    crash_rule_of_stored_options,
    crash_rule_text,
)
from horsies.core.types.result import Err, Ok, Result

_DATABASE_URL = 'postgresql://user:pass@localhost/db'


def _app() -> Horsies:
    return Horsies(
        AppConfig(
            queue_mode=QueueMode.DEFAULT,
            database=PostgresConfig(database_url=SecretStr(_DATABASE_URL)),
        ),
    )


def _policy_text(retry_for: str, max_retries: object) -> str:
    return (
        '{"retry_policy": {"max_retries": %s, "intervals_seconds": [1], '
        '"backoff_strategy": "exponential", "jitter": false, "retry_for": [%s]}}'
        % (max_retries, retry_for)
    )


@pytest.mark.unit
class TestCrashRuleOfStoredOptions:
    def test_a_task_with_no_options_ends_failed(self) -> None:
        assert crash_rule_of_stored_options(None) == Ok(EndsFailed())

    def test_options_without_a_retry_policy_end_failed(self) -> None:
        assert crash_rule_of_stored_options('{"retry_policy": null}') == Ok(EndsFailed())

    def test_a_policy_without_worker_crashed_ends_failed(self) -> None:
        text = _policy_text('"TASK_TIMEOUT"', 3)
        assert crash_rule_of_stored_options(text) == Ok(EndsFailed())

    def test_a_policy_with_worker_crashed_retries_up_to_max_retries_plus_one(self) -> None:
        text = _policy_text('"TASK_TIMEOUT", "WORKER_CRASHED"', 3)
        assert crash_rule_of_stored_options(text) == Ok(RetriedUpTo(attempts=4))

    def test_the_most_retries_give_the_most_attempts(self) -> None:
        text = _policy_text('"WORKER_CRASHED"', 20)
        assert crash_rule_of_stored_options(text) == Ok(RetriedUpTo(attempts=MAX_ATTEMPTS))
        assert MAX_ATTEMPTS == 21

    def test_a_max_retries_out_of_range_is_refused(self) -> None:
        for max_retries in (0, 21):
            result = crash_rule_of_stored_options(_policy_text('"WORKER_CRASHED"', max_retries))
            assert isinstance(result, Err)
            assert isinstance(result.err_value, StoredOptionsUnreadable)

    def test_text_that_is_not_a_json_object_is_refused(self) -> None:
        assert isinstance(crash_rule_of_stored_options('[1]'), Err)
        assert isinstance(crash_rule_of_stored_options('{'), Err)


@pytest.mark.unit
class TestCrashRuleText:
    def test_each_rule_has_its_line(self) -> None:
        assert crash_rule_text(EndsFailed()) == 'ends FAILED; the body ran at most once'
        assert crash_rule_text(RetriedUpTo(attempts=4)) == (
            'retried, at most 4 attempts; the body can run more than once'
        )


@pytest.mark.unit
class TestAppCrashRules:
    def test_the_rules_follow_each_task_retry_policy_in_name_order(self) -> None:
        app = _app()

        @app.task('sync_ledger')
        def sync_ledger() -> Result[int, TaskError]:
            return Ok(1)

        @app.task(
            'send_receipt',
            retry_policy=RetryPolicy.fixed(
                [1, 2, 3],
                retry_for=[OperationalCode.TASK_EXCEPTION, OperationalCode.WORKER_CRASHED],
            ),
        )
        def send_receipt() -> Result[int, TaskError]:
            return Ok(1)

        @app.task(
            'charge_card',
            retry_policy=RetryPolicy.fixed([1], retry_for=[OperationalCode.TASK_EXCEPTION]),
        )
        def charge_card() -> Result[int, TaskError]:
            return Ok(1)

        _ = (sync_ledger, send_receipt, charge_card)
        assert list(app.crash_rules().items()) == [
            ('charge_card', EndsFailed()),
            ('send_receipt', RetriedUpTo(attempts=4)),
            ('sync_ledger', EndsFailed()),
        ]
