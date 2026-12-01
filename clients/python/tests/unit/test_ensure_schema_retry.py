"""Unit tests for _ensure_schema_with_retry in horsies.core.cli: the retry of
``Horsies.install_schema_async`` before the scheduler starts."""

from __future__ import annotations

import logging
from unittest.mock import AsyncMock, patch

import pytest

from psycopg import InterfaceError, OperationalError

from horsies.core.brokers.result_types import (
    DatabaseErrorCode,
    DatabaseOperationError,
    DatabaseOperationFailed,
    DatabaseReleaseLineNewer,
    DatabaseReleaseLineNotYetAdvanced,
)
from horsies.core.cli import _ensure_schema_with_retry
from horsies.core.models.resilience import WorkerResilienceConfig
from horsies.core.models.schema_install import SchemaInstalled
from horsies.core.types.result import Err, Ok

_INSTALLED = Ok(SchemaInstalled(version=1022))
"""The answer of an install that ran."""


def _schema_err(
    message: str,
    *,
    retryable: bool = True,
    cause: BaseException | None = None,
) -> Err[DatabaseOperationError]:
    """Build an Err for schema init failure in tests."""
    return Err(DatabaseOperationFailed(
        code=DatabaseErrorCode.SCHEMA_INIT_FAILED,
        message=message,
        retryable=retryable,
        cause=cause or ConnectionError(message),
    ))


@pytest.mark.unit
@pytest.mark.asyncio(loop_scope='function')
class TestEnsureSchemaWithRetry:
    """Tests for _ensure_schema_with_retry."""

    async def test_succeeds_on_first_attempt(self) -> None:
        app = AsyncMock()
        app.install_schema_async = AsyncMock(return_value=_INSTALLED)
        resilience = WorkerResilienceConfig()
        logger = logging.getLogger('test')

        await _ensure_schema_with_retry(app, resilience, logger)

        app.install_schema_async.assert_awaited_once()

    async def test_retries_on_transient_error_then_succeeds(self) -> None:
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            side_effect=[
                _schema_err('connection refused', cause=OperationalError('connection refused')),
                _schema_err('connection refused', cause=OperationalError('connection refused')),
                _INSTALLED,
            ]
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
        )
        logger = logging.getLogger('test')

        with patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock):
            await _ensure_schema_with_retry(app, resilience, logger)

        assert app.install_schema_async.await_count == 3

    async def test_raises_immediately_on_non_retryable_error(self) -> None:
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            return_value=_schema_err(
                'bad config',
                retryable=False,
                cause=ValueError('bad config'),
            ),
        )
        resilience = WorkerResilienceConfig()
        logger = logging.getLogger('test')

        with pytest.raises(RuntimeError, match='bad config'):
            await _ensure_schema_with_retry(app, resilience, logger)

        app.install_schema_async.assert_awaited_once()

    async def test_exhausts_max_attempts_then_raises(self) -> None:
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            return_value=_schema_err(
                'connection refused',
                cause=OperationalError('connection refused'),
            ),
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
            database_retry_max_attempts=3,
        )
        logger = logging.getLogger('test')

        with (
            patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock),
            pytest.raises(RuntimeError, match='connection refused'),
        ):
            await _ensure_schema_with_retry(app, resilience, logger)

        # Should have tried: 1 initial + 3 retries = 4 calls
        # (attempts counter goes 1,2,3 and on 3 it checks 3 <= 3 → True,
        #  then 4th fail → attempts=4, 4 <= 3 → False → raise)
        assert app.install_schema_async.await_count == 4

    async def test_infinite_retries_when_max_attempts_zero(self) -> None:
        """max_attempts=0 means infinite retries; verify it keeps going."""
        call_count = 0

        def fail_then_succeed() -> Ok[SchemaInstalled] | Err[DatabaseOperationError]:
            nonlocal call_count
            call_count += 1
            if call_count <= 10:
                return _schema_err(
                    'connection refused',
                    cause=OperationalError('connection refused'),
                )
            return _INSTALLED

        app = AsyncMock()
        app.install_schema_async = AsyncMock(side_effect=fail_then_succeed)
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
            database_retry_max_attempts=0,
        )
        logger = logging.getLogger('test')

        with patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock):
            await _ensure_schema_with_retry(app, resilience, logger)

        assert call_count == 11

    async def test_backoff_delays_increase(self) -> None:
        """Verify that sleep delays increase between retries."""
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            side_effect=[
                _schema_err('fail', cause=OperationalError('fail')),
                _schema_err('fail', cause=OperationalError('fail')),
                _schema_err('fail', cause=OperationalError('fail')),
                _INSTALLED,
            ]
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=1000,
            database_retry_max_ms=100_000,
            database_retry_max_attempts=0,
        )
        logger = logging.getLogger('test')

        with (
            patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock) as mock_sleep,
            patch('horsies.core.cli.random.uniform', return_value=0.0),
        ):
            await _ensure_schema_with_retry(app, resilience, logger)

        delays = [call.args[0] for call in mock_sleep.await_args_list]
        assert len(delays) == 3
        # With zero jitter: 1.0s, 2.0s, 4.0s — each exactly doubles
        for i in range(1, len(delays)):
            assert delays[i] > delays[i - 1], (
                f'delay[{i}]={delays[i]:.3f}s should be > delay[{i-1}]={delays[i-1]:.3f}s'
            )

    async def test_backoff_capped_at_max_ms(self) -> None:
        """Delay stops growing once it hits database_retry_max_ms."""
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            side_effect=[
                _schema_err('fail', cause=OperationalError('fail')),
                _schema_err('fail', cause=OperationalError('fail')),
                _schema_err('fail', cause=OperationalError('fail')),
                _schema_err('fail', cause=OperationalError('fail')),
                _INSTALLED,
            ]
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=1000,
            database_retry_max_ms=1500,
            database_retry_max_attempts=0,
        )
        logger = logging.getLogger('test')

        with (
            patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock) as mock_sleep,
            patch('horsies.core.cli.random.uniform', return_value=0.0),
        ):
            await _ensure_schema_with_retry(app, resilience, logger)

        delays = [call.args[0] for call in mock_sleep.await_args_list]
        assert len(delays) == 4
        # attempt 1: min(1500, 1000*1) = 1000 → 1.0s
        # attempt 2: min(1500, 1000*2) = 1500 → 1.5s
        # attempt 3: min(1500, 1000*4) = 1500 → 1.5s (capped)
        # attempt 4: min(1500, 1000*8) = 1500 → 1.5s (capped)
        assert delays[0] == pytest.approx(1.0)
        assert delays[1] == pytest.approx(1.5)
        assert delays[2] == pytest.approx(1.5)
        assert delays[3] == pytest.approx(1.5)

    async def test_delay_floor_at_100ms(self) -> None:
        """Sleep delay never drops below 0.1s even with negative jitter."""
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            side_effect=[
                _schema_err('fail', cause=OperationalError('fail')),
                _INSTALLED,
            ],
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
            database_retry_max_attempts=0,
        )
        logger = logging.getLogger('test')

        # base_ms=100, jitter_range=25 → return -25 makes delay_ms=75 → 0.075s
        with (
            patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock) as mock_sleep,
            patch('horsies.core.cli.random.uniform', return_value=-25.0),
        ):
            await _ensure_schema_with_retry(app, resilience, logger)

        delay = mock_sleep.await_args_list[0].args[0]
        assert delay == pytest.approx(0.1)

    async def test_retries_on_interface_error(self) -> None:
        """InterfaceError is also retryable, not just OperationalError."""
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            side_effect=[
                _schema_err(
                    'server closed connection',
                    cause=InterfaceError('server closed connection'),
                ),
                _INSTALLED,
            ],
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
        )
        logger = logging.getLogger('test')

        with patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock):
            await _ensure_schema_with_retry(app, resilience, logger)

        assert app.install_schema_async.await_count == 2

    async def test_max_attempts_one_boundary(self) -> None:
        """max_attempts=1: initial try + 1 retry = 2 total calls, then raise."""
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            return_value=_schema_err(
                'connection refused',
                cause=OperationalError('connection refused'),
            ),
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
            database_retry_max_attempts=1,
        )
        logger = logging.getLogger('test')

        with (
            patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock),
            pytest.raises(RuntimeError, match='connection refused'),
        ):
            await _ensure_schema_with_retry(app, resilience, logger)

        assert app.install_schema_async.await_count == 2

    async def test_logs_retry_message(self, caplog: pytest.LogCaptureFixture) -> None:
        """Each retry logs an error with attempt count and delay info."""
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            side_effect=[
                _schema_err('connection refused', cause=OperationalError('connection refused')),
                _INSTALLED,
            ],
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
            database_retry_max_attempts=0,
        )
        logger = logging.getLogger('test.retry_msg')

        with (
            caplog.at_level(logging.ERROR, logger='test.retry_msg'),
            patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock),
            patch('horsies.core.cli.random.uniform', return_value=0.0),
        ):
            await _ensure_schema_with_retry(app, resilience, logger)

        retry_logs = [r for r in caplog.records if 'Retrying in' in r.message]
        assert len(retry_logs) == 1
        assert 'attempt 1/inf' in retry_logs[0].message

    async def test_logs_exhaustion_message(self, caplog: pytest.LogCaptureFixture) -> None:
        """Final failure logs error with total attempt count."""
        app = AsyncMock()
        app.install_schema_async = AsyncMock(
            return_value=_schema_err(
                'connection refused',
                cause=OperationalError('connection refused'),
            ),
        )
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
            database_retry_max_attempts=1,
        )
        logger = logging.getLogger('test.exhaust_msg')

        with (
            caplog.at_level(logging.ERROR, logger='test.exhaust_msg'),
            patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock),
            pytest.raises(RuntimeError),
        ):
            await _ensure_schema_with_retry(app, resilience, logger)

        exhaustion_logs = [
            r for r in caplog.records
            if 'failed after' in r.message
        ]
        assert len(exhaustion_logs) == 1
        assert '2 attempts' in exhaustion_logs[0].message

    async def test_retries_a_line_that_is_not_yet_advanced_then_succeeds(self) -> None:
        """``RELEASE_LINE_NOT_YET_ADVANCED`` is retryable: the scheduler
        waits for the advance to this build's line to settle."""
        not_yet = DatabaseReleaseLineNotYetAdvanced(
            message='release line 2 is not yet admitted', stored='SETTLED at 1', own_line=2,
        )
        app = AsyncMock()
        app.install_schema_async = AsyncMock(side_effect=[Err(not_yet), _INSTALLED])
        resilience = WorkerResilienceConfig(
            database_retry_initial_ms=100,
            database_retry_max_ms=500,
        )
        logger = logging.getLogger('test')

        with patch('horsies.core.cli.asyncio.sleep', new_callable=AsyncMock):
            await _ensure_schema_with_retry(app, resilience, logger)

        assert app.install_schema_async.await_count == 2

    async def test_raises_at_once_on_a_newer_line(self) -> None:
        """``RELEASE_LINE_NEWER`` is not retryable: the build is wrong for the
        database, so the command ends at the first answer."""
        newer = DatabaseReleaseLineNewer(
            message='release line 2 is older than the database', stored='SETTLED at 3', own_line=2,
        )
        app = AsyncMock()
        app.install_schema_async = AsyncMock(return_value=Err(newer))
        resilience = WorkerResilienceConfig()
        logger = logging.getLogger('test')

        with pytest.raises(RuntimeError, match='older than the database'):
            await _ensure_schema_with_retry(app, resilience, logger)

        app.install_schema_async.assert_awaited_once()
