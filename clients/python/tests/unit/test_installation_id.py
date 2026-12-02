"""The installation id in the Python client: the live check reads it
(``Horsies.check_live``), ``horsies check --live`` prints it, and
``horsies installation reset`` replaces it.

The core's records (``horsies._core.Installation*``) have no constructor, so
the tests stand in frozen dataclasses for them and patch the names that the
code under test matches on. The database cases are in
``tests/integration/test_installation_id.py``.
"""

from __future__ import annotations
from datetime import timedelta

import argparse
import json
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from unittest import mock

import pytest
from pydantic import SecretStr

from horsies._core import CoreCallTimedOut, RuntimeStartFailed
from horsies.core.app import Horsies, LiveCheckPassed
from horsies.core.cli import (
    check_command,
    installation_id_argument,
    installation_reset_command,
    live_check_passed_text,
    main,
)
from horsies.core.errors import HorsiesErrorCode, ValidationReport
from horsies.core.installation import (
    ResetDone,
    ResetRefused,
    installation_line,
    read_again_line,
    reset_report,
)
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tracing import NoTracing

pytestmark = [pytest.mark.unit]

STORED = uuid.UUID('0193c3f2-7a3b-4c1d-8e9f-0a1b2c3d4e5f')
OTHER = uuid.UUID('11111111-2222-4333-8444-555555555555')

NO_TABLE_LINE = (
    '  installation id: none (no horsies_installation table: the schema is not '
    'installed, or it is older than this build)'
)


@dataclass(frozen=True)
class _Recorded:
    """Stands for ``horsies._core.InstallationRecorded``."""

    installation_id: uuid.UUID


@dataclass(frozen=True)
class _NotRecorded:
    """Stands for ``horsies._core.InstallationNotRecorded``."""


@dataclass(frozen=True)
class _NoTable:
    """Stands for ``horsies._core.NoInstallationTable``."""


@dataclass(frozen=True)
class _QueryFailed:
    """Stands for ``horsies._core.InstallationQueryFailed``."""

    message: str
    retryable: bool


@dataclass(frozen=True)
class _OutcomeUnknown:
    """Stands for ``horsies._core.InstallationResetOutcomeUnknown``."""

    message: str


@dataclass(frozen=True)
class _Reset:
    """Stands for ``horsies._core.InstallationReset``."""

    previous: uuid.UUID
    current: uuid.UUID


@dataclass(frozen=True)
class _Differs:
    """Stands for ``horsies._core.InstallationCurrentDiffers``."""

    stored: uuid.UUID


@dataclass(frozen=True)
class _Passed:
    """Stands for ``horsies._core.ConnectivityPassed``."""


@contextmanager
def _records(module: str) -> Generator[None, None, None]:
    """Patch the core's installation records in ``module`` with the stand-ins."""
    with (
        mock.patch(f'{module}.InstallationRecorded', _Recorded),
        mock.patch(f'{module}.InstallationNotRecorded', _NotRecorded),
        mock.patch(f'{module}.NoInstallationTable', _NoTable),
        mock.patch(f'{module}.InstallationQueryFailed', _QueryFailed),
    ):
        yield


@contextmanager
def _reset_records() -> Generator[None, None, None]:
    module = 'horsies.core.installation'
    with (
        _records(module),
        mock.patch(f'{module}.InstallationReset', _Reset),
        mock.patch(f'{module}.InstallationCurrentDiffers', _Differs),
        mock.patch(f'{module}.InstallationResetOutcomeUnknown', _OutcomeUnknown),
    ):
        yield


# ---------------------------------------------------------------------------
# The check text
# ---------------------------------------------------------------------------


class TestInstallationLine:
    def test_each_recorded_state_has_its_line(self) -> None:
        with _records('horsies.core.installation'):
            assert installation_line(_Recorded(installation_id=STORED)) == (  # pyright: ignore[reportArgumentType]
                f'  installation id: {STORED}'
            )
            assert installation_line(_NotRecorded()) == (  # pyright: ignore[reportArgumentType]
                '  installation id: not recorded (horsies_installation holds no row)'
            )
            assert installation_line(_NoTable()) == NO_TABLE_LINE  # pyright: ignore[reportArgumentType]

    def test_the_live_text_puts_the_installation_line_before_the_tracing_line(
        self,
    ) -> None:
        """The Rust client's ``LiveCheckPassed`` text, line for line, then the
        tracing line."""
        with _records('horsies.core.installation'):
            text = live_check_passed_text(
                task_count=1,
                declared_error_codes={},
                crash_rules={},
                app_key_horizon=timedelta(days=1),
                key_horizons={},
                tracing=NoTracing(),
                installation=_Recorded(installation_id=STORED),  # pyright: ignore[reportArgumentType]
            )
        assert text == (
            'ok: all validations passed\n'
            '  1 task(s) registered\n'
            '  declared error codes: none\n'
            '  idempotency key horizon: 1 d (app)\n'
            f'  installation id: {STORED}\n'
            '  tracing: off'
        )


# ---------------------------------------------------------------------------
# Horsies.check_live
# ---------------------------------------------------------------------------


class _InstallationHandle:
    """A core handle of the live check: passes the connectivity step and the
    worker connection step, answers ``answer`` (or raises it) to the
    installation read, and counts its closes."""

    built: list[_InstallationHandle] = []
    answer: object = _Recorded(installation_id=STORED)

    def __init__(self, manifest_json: str, *, pool_profile: str) -> None:
        self.manifest = json.loads(manifest_json)
        self.pool_profile = pool_profile
        self.closes = 0
        _InstallationHandle.built.append(self)

    def check_connectivity(self) -> object:
        return _Passed()

    def check_worker_connections(self, profiles_json: str) -> list[object]:
        _ = profiles_json
        return []

    def read_installation(self) -> object:
        match _InstallationHandle.answer:
            case BaseException() as raised:
                raise raised
            case answer:
                return answer

    def close(self) -> None:
        self.closes += 1


@contextmanager
def _live_core(answer: object) -> Generator[list[_InstallationHandle], None, None]:
    _InstallationHandle.built = []
    _InstallationHandle.answer = answer
    with (
        mock.patch('horsies.core.app.CoreHandle', _InstallationHandle),
        mock.patch('horsies.core.app.ConnectivityPassed', _Passed),
        _records('horsies.core.app'),
    ):
        yield _InstallationHandle.built


def _app() -> Horsies:
    return Horsies(
        config=AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url=SecretStr('postgresql://test:test@localhost/test')
            ),
        )
    )


class TestCheckLive:
    def test_each_recorded_state_passes_with_its_record(self) -> None:
        for answer in (_Recorded(installation_id=STORED), _NotRecorded(), _NoTable()):
            with _live_core(answer) as built:
                outcome = _app().check_live()
            assert outcome == LiveCheckPassed(installation=answer), answer  # pyright: ignore[reportArgumentType]
            [handle] = built
            assert handle.manifest['schema'] == 'OBSERVE_ONLY'
            assert handle.closes == 1

    def test_check_live_true_passes_with_an_empty_report(self) -> None:
        with _live_core(_Recorded(installation_id=STORED)):
            assert _app().check(live=True).refusals == []

    def test_a_read_with_no_answer_is_the_installation_refusal(self) -> None:
        with _live_core(
            _QueryFailed(message='connection reset', retryable=True)
        ) as built:
            outcome = _app().check_live()
        match outcome:
            case ValidationReport(refusals=[refusal]):
                assert refusal.code == HorsiesErrorCode.CHECK_INSTALLATION_READ_FAILED
                assert refusal.message == 'installation id read failed'
                assert 'database_url' not in (refusal.help_text or '')
                assert refusal.notes == ['connection reset']
            case other:
                pytest.fail(f'expected one refusal, got {other!r}')
        assert built[0].closes == 1

    def test_a_core_that_cannot_run_the_read_is_the_installation_refusal(self) -> None:
        with _live_core(RuntimeStartFailed('the core runtime could not start')):
            report = _app().check(live=True)
        assert [error.message for error in report.refusals] == [
            'installation id read failed'
        ]
        assert report.refusals[0].notes == ['the core runtime could not start']


# ---------------------------------------------------------------------------
# horsies check --live
# ---------------------------------------------------------------------------


def _discovered(app: mock.MagicMock) -> tuple[mock.MagicMock, str, str, None]:
    return (app, 'app', 'my.mod', None)


def _mock_app() -> mock.MagicMock:
    app = mock.MagicMock(spec=Horsies)
    app.registered_task_names = mock.MagicMock(return_value=['resize'])
    app.declared_error_codes = mock.MagicMock(return_value={})
    app.crash_rules = mock.MagicMock(return_value={})
    app.key_horizons = mock.MagicMock(return_value={})
    app.config = mock.MagicMock()
    app.config.idempotency_key_horizon = timedelta(days=1)
    app.config.tracing = NoTracing()
    app.config.log_format = None
    app.config.database = PostgresConfig(
        database_url=SecretStr('postgresql://test:test@localhost/test')
    )
    return app


class TestCheckCommandLive:
    def test_a_passing_live_check_prints_the_installation_line(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        app = _mock_app()
        app.check_live = mock.MagicMock(
            return_value=LiveCheckPassed(installation=_NoTable()),  # pyright: ignore[reportArgumentType]
        )
        args = argparse.Namespace(
            module='my.mod:app', module_positional=None, log_level='WARNING', live=True
        )
        with (
            mock.patch('horsies.core.cli.setup_logging'),
            mock.patch('horsies.core.cli.discover_app', return_value=_discovered(app)),
            _records('horsies.core.installation'),
            pytest.raises(SystemExit) as exit_info,
        ):
            check_command(args)
        assert exit_info.value.code == 0
        app.check.assert_not_called()
        assert capsys.readouterr().out == (
            'ok: all validations passed\n'
            '  1 task(s) registered\n'
            '  declared error codes: none\n'
            '  idempotency key horizon: 1 d (app)\n'
            f'{NO_TABLE_LINE}\n'
            '  tracing: off\n'
        )


# ---------------------------------------------------------------------------
# horsies installation reset
# ---------------------------------------------------------------------------


class TestInstallationIdArgument:
    def test_the_text_of_check_live_parses(self) -> None:
        assert installation_id_argument(str(STORED)) == STORED
        assert installation_id_argument(str(STORED).upper()) == STORED

    def test_a_text_that_is_not_a_uuid_is_an_argument_error(self) -> None:
        for text in ('', 'prod', '0193c3f2-7a3b-4c1d-8e9f'):
            with pytest.raises(
                argparse.ArgumentTypeError, match='is not an installation id'
            ):
                _ = installation_id_argument(text)


class TestInstallationResetParsing:
    def test_reset_routes_with_the_module_and_the_current_id(self) -> None:
        argv = [
            'horsies',
            'installation',
            'reset',
            'my.mod:app',
            '--current',
            str(STORED),
        ]
        with (
            mock.patch('sys.argv', argv),
            mock.patch(
                'horsies.core.cli.installation_reset_command', autospec=True
            ) as command,
        ):
            main()
        [args] = command.call_args[0]
        assert args.module_positional == 'my.mod:app'
        assert args.current == STORED
        assert args.log_level == 'WARNING'

    def test_a_missing_or_malformed_current_id_is_a_usage_error(self) -> None:
        for argv in (
            ['horsies', 'installation', 'reset', 'my.mod:app'],
            ['horsies', 'installation', 'reset', 'my.mod:app', '--current', 'prod'],
            ['horsies', 'installation'],
        ):
            with mock.patch('sys.argv', argv), pytest.raises(SystemExit) as exit_info:
                main()
            assert exit_info.value.code == 2, argv


class TestResetReport:
    def test_a_reset_is_done_with_both_ids(self) -> None:
        with _reset_records():
            report = reset_report(STORED, _Reset(previous=STORED, current=OTHER))  # pyright: ignore[reportArgumentType]
        assert report == ResetDone(
            f'installation id reset: {STORED} -> {OTHER}\n'
            "  a process that read the installation id keeps it until a send in a caller's "
            'transaction finds the new id'
        )

    def test_each_answer_that_writes_nothing_is_refused_and_says_so(self) -> None:
        cases: list[tuple[object, str]] = [
            (
                _Differs(stored=OTHER),
                f'error: the database stores the installation id {OTHER}, not {STORED}; '
                'nothing was changed',
            ),
            (
                _NotRecorded(),
                'error: horsies_installation holds no row; nothing was changed',
            ),
            (
                _NoTable(),
                'error: no horsies_installation table: the schema is not installed, or it '
                'is older than this build; nothing was changed',
            ),
        ]
        for outcome, text in cases:
            with _reset_records():
                assert reset_report(STORED, outcome) == ResetRefused(text)  # pyright: ignore[reportArgumentType]

    def test_a_reset_that_wrote_nothing_says_so(self) -> None:
        with _reset_records():
            failed = reset_report(STORED, _QueryFailed(message='lost', retryable=True))  # pyright: ignore[reportArgumentType]
            not_run = reset_report(STORED, RuntimeStartFailed('no runtime'))
        assert failed == ResetRefused(
            'error: the installation id reset failed: lost; nothing was changed'
        )
        assert not_run == ResetRefused(
            'error: the installation id reset did not run: no runtime; '
            'nothing was changed'
        )

    def test_a_reset_with_an_unknown_outcome_points_at_check_live(self) -> None:
        with _reset_records():
            unknown = reset_report(STORED, _OutcomeUnknown(message='reply lost'))  # pyright: ignore[reportArgumentType]
        text = (
            'error: the installation id reset has an unknown outcome: reply lost\n'
            f'{read_again_line(STORED)}'
        )
        assert unknown == ResetRefused(text)
        assert 'nothing was changed' not in text
        assert f'if it prints an id other than {STORED}, the reset happened' in text

    def test_a_reset_call_that_timed_out_has_an_unknown_outcome(self) -> None:
        with _reset_records():
            timed_out = reset_report(STORED, CoreCallTimedOut('no reply'))
        assert isinstance(timed_out, ResetRefused)
        assert timed_out.text.startswith(
            'error: the installation id reset has an unknown outcome: '
        )
        assert timed_out.text.endswith(read_again_line(STORED))


class TestInstallationResetCommand:
    def _run(
        self, report: ResetDone | ResetRefused
    ) -> tuple[int | str | None, mock.MagicMock]:
        app = _mock_app()
        args = argparse.Namespace(
            module='my.mod:app',
            module_positional=None,
            log_level='WARNING',
            current=STORED,
        )
        with (
            mock.patch('horsies.core.cli.setup_logging'),
            mock.patch('horsies.core.cli.discover_app', return_value=_discovered(app)),
            mock.patch(
                'horsies.core.cli.reset_installation', return_value=None
            ) as reset,
            mock.patch('horsies.core.cli.reset_report', return_value=report),
            pytest.raises(SystemExit) as exit_info,
        ):
            installation_reset_command(args)
        reset.assert_called_once_with(app.config.database, STORED)
        return exit_info.value.code, reset

    def test_a_reset_prints_on_stdout_and_exits_0(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, _reset = self._run(ResetDone('installation id reset: a -> b'))
        assert code == 0
        captured = capsys.readouterr()
        assert captured.out == 'installation id reset: a -> b\n'
        assert captured.err == ''

    def test_a_refusal_prints_on_stderr_and_exits_1(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, _reset = self._run(ResetRefused('error: nothing was changed'))
        assert code == 1
        captured = capsys.readouterr()
        assert captured.err == 'error: nothing was changed\n'
        assert captured.out == ''

    def test_an_app_that_is_not_found_exits_1_and_resets_nothing(self) -> None:
        args = argparse.Namespace(
            module='my.mod:app',
            module_positional=None,
            log_level='WARNING',
            current=STORED,
        )
        with (
            mock.patch('horsies.core.cli.setup_logging'),
            mock.patch(
                'horsies.core.cli.discover_app', side_effect=ValueError('no app')
            ),
            mock.patch('horsies.core.cli.reset_installation') as reset,
            pytest.raises(SystemExit) as exit_info,
        ):
            installation_reset_command(args)
        assert exit_info.value.code == 1
        reset.assert_not_called()
