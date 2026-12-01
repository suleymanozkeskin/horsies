"""The crash rule of a task, read by the core from the stored task options as
the worker reads them (`horsies._core.crash_rule_of_stored_options`), and the
`check` line it carries."""

from __future__ import annotations
from datetime import timedelta

import pytest

from horsies._core import EndsFailed, RetriedUpTo, crash_rule_of_stored_options
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.queues import QueueMode
from horsies.core.models.tasks import OperationalCode, RetryPolicy, TaskError
from horsies.core.types.result import Ok, Result
from pydantic import SecretStr

_DATABASE_URL = 'postgresql://user:pass@localhost/db'
_ENDS_FAILED_LINE = 'ends FAILED on a crash; a crash is never retried'


def _app() -> Horsies:
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            queue_mode=QueueMode.DEFAULT,
            database=PostgresConfig(database_url=SecretStr(_DATABASE_URL)),
        ),
    )


def _policy_text(retry_for: str, max_retries: int) -> str:
    return (
        '{"retry_policy": {"max_retries": %d, "intervals_seconds": [1], '
        '"backoff_strategy": "exponential", "jitter": false, "retry_for": [%s]}}'
        % (max_retries, retry_for)
    )


def _attempts(text: str) -> int:
    rule = crash_rule_of_stored_options(text)
    assert isinstance(rule, RetriedUpTo)
    return rule.attempts.value


@pytest.mark.unit
class TestCrashRuleOfStoredOptions:
    def test_a_task_with_no_options_ends_failed(self) -> None:
        rule = crash_rule_of_stored_options(None)
        assert isinstance(rule, EndsFailed)
        assert rule.line == _ENDS_FAILED_LINE

    def test_options_without_a_retry_policy_end_failed(self) -> None:
        assert isinstance(crash_rule_of_stored_options('{"retry_policy": null}'), EndsFailed)

    def test_a_policy_without_worker_crashed_ends_failed_on_a_crash(self) -> None:
        text = _policy_text('"TASK_TIMEOUT"', 3)
        assert isinstance(crash_rule_of_stored_options(text), EndsFailed)

    def test_a_policy_with_worker_crashed_retries_up_to_max_retries_plus_one(self) -> None:
        text = _policy_text('"TASK_TIMEOUT", "WORKER_CRASHED"', 3)
        rule = crash_rule_of_stored_options(text)
        assert isinstance(rule, RetriedUpTo)
        assert rule.attempts.value == 4
        assert rule.line == 'retried after a crash, at most 4 attempts'

    def test_the_bounds_of_the_attempt_count(self) -> None:
        assert _attempts(_policy_text('"WORKER_CRASHED"', 1)) == 2
        assert _attempts(_policy_text('"WORKER_CRASHED"', 20)) == 21

    def test_a_policy_the_worker_refuses_ends_failed(self) -> None:
        for max_retries in (0, 21):
            text = _policy_text('"WORKER_CRASHED"', max_retries)
            assert isinstance(crash_rule_of_stored_options(text), EndsFailed)

    def test_options_that_do_not_parse_end_failed(self) -> None:
        for text in ('', '[1]', '{'):
            assert isinstance(crash_rule_of_stored_options(text), EndsFailed)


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
        rules = app.crash_rules()
        assert list(rules) == ['charge_card', 'send_receipt', 'sync_ledger']
        assert isinstance(rules['charge_card'], EndsFailed)
        assert isinstance(rules['sync_ledger'], EndsFailed)
        send_receipt_rule = rules['send_receipt']
        assert isinstance(send_receipt_rule, RetriedUpTo)
        assert send_receipt_rule.attempts.value == 4
