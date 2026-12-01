"""``horsies upgrade`` in the Python client: the exit of each end of a run
(``horsies.core.upgrade.upgrade_exit``) and the command
(``horsies.core.cli.upgrade_command``).

The core's records (``horsies._core.UpgradeDone``, ``UpgradeRefused``) have
no constructor, so the tests stand in frozen dataclasses for them and patch
the names that the code under test matches on. The steps of the run are
tested in the core (``broker::release_line::upgrade::tests``).
"""

from __future__ import annotations

import argparse
import signal
import sys
from collections.abc import Generator
from typing import Any
from contextlib import contextmanager
from dataclasses import dataclass
from unittest import mock

import pytest
from pydantic import SecretStr

from horsies._core import CoreCallTimedOut
from horsies.core import cli
from horsies.core.app import Horsies
from horsies.core.cli import upgrade_command
from horsies.core.models.broker import PostgresConfig
from horsies.core.upgrade import UpgradeExit, left_exit, upgrade_exit

pytestmark = [pytest.mark.unit]


@dataclass(frozen=True)
class _Done:
    """Stands for ``horsies._core.UpgradeDone``."""

    outcome: str
    text: str


@dataclass(frozen=True)
class _Refused:
    """Stands for ``horsies._core.UpgradeRefused``."""

    outcome: str
    text: str


@contextmanager
def _records() -> Generator[None, None, None]:
    with (
        mock.patch('horsies.core.upgrade.UpgradeDone', _Done),
        mock.patch('horsies.core.upgrade.UpgradeRefused', _Refused),
    ):
        yield


class TestUpgradeExit:
    def test_a_done_run_prints_on_stdout_and_exits_0(self) -> None:
        done = _Done('SETTLED', 'horsies upgrade: SETTLED: advanced')
        with _records():
            ended = upgrade_exit(done)  # pyright: ignore[reportArgumentType]
        assert ended == UpgradeExit(
            text='horsies upgrade: SETTLED: advanced', to_stderr=False, status=0
        )

    def test_a_refused_run_prints_on_stderr_and_exits_1(self) -> None:
        refused = _Refused(
            'INTERRUPTED', 'horsies upgrade: INTERRUPTED: nothing was written'
        )
        with _records():
            ended = upgrade_exit(refused)  # pyright: ignore[reportArgumentType]
        assert ended == UpgradeExit(
            text='horsies upgrade: INTERRUPTED: nothing was written',
            to_stderr=True,
            status=1,
        )

    def test_a_call_that_the_core_refused_exits_1_with_its_name(self) -> None:
        refusal = CoreCallTimedOut('CoreHandle.upgrade', 1800, 'outcome_unknown')
        with _records():
            ended = upgrade_exit(refusal)
        assert ended.status == 1
        assert ended.to_stderr
        assert ended.text.startswith('horsies upgrade: CORE_CALL_REFUSED: ')

    def test_a_run_left_at_a_second_signal_exits_1_and_says_a_rerun_continues(
        self,
    ) -> None:
        ended = left_exit()
        assert ended.status == 1
        assert ended.to_stderr
        assert ended.text.startswith('horsies upgrade: LEFT: ')
        assert 'a rerun continues from the stored state' in ended.text


def _mock_app() -> mock.MagicMock:
    app = mock.MagicMock(spec=Horsies)
    app.config = mock.MagicMock()
    app.config.database = PostgresConfig(
        database_url=SecretStr('postgresql://test:test@localhost/test')
    )
    return app


class TestUpgradeCommand:
    def _run(
        self, ended: UpgradeExit | type[KeyboardInterrupt]
    ) -> tuple[int | str | None, mock.MagicMock]:
        app = _mock_app()
        args = argparse.Namespace(
            module='my.mod:app',
            module_positional=None,
            log_level='INFO',
            withdraw=False,
        )
        upgrade_patch = (
            mock.patch('horsies.core.cli.upgrade_database', side_effect=ended)
            if ended is KeyboardInterrupt
            else mock.patch('horsies.core.cli.upgrade_database', return_value=None)
        )
        exit_patch = mock.patch(
            'horsies.core.cli.upgrade_exit',
            return_value=ended if isinstance(ended, UpgradeExit) else None,
        )
        with (
            mock.patch('horsies.core.cli.setup_logging'),
            mock.patch(
                'horsies.core.cli.discover_app',
                return_value=(app, 'app', 'my.mod', None),
            ),
            mock.patch('horsies.core.cli.signal.signal') as route,
            upgrade_patch as upgrade,
            exit_patch,
            pytest.raises(SystemExit) as exit_info,
        ):
            upgrade_command(args)
        route.assert_called_once_with(signal.SIGTERM, signal.default_int_handler)
        upgrade.assert_called_once_with(app.config.database)
        return exit_info.value.code, upgrade

    def test_a_settled_run_prints_on_stdout_and_exits_0(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, _upgrade = self._run(
            UpgradeExit('settled text', to_stderr=False, status=0)
        )
        assert code == 0
        captured = capsys.readouterr()
        assert captured.out == 'settled text\n'
        assert captured.err == ''

    def test_a_refused_run_prints_on_stderr_and_exits_1(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, _upgrade = self._run(
            UpgradeExit('refused text', to_stderr=True, status=1)
        )
        assert code == 1
        captured = capsys.readouterr()
        assert captured.err == 'refused text\n'
        assert captured.out == ''

    def test_a_second_signal_leaves_the_run_and_exits_1(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, _upgrade = self._run(KeyboardInterrupt)
        assert code == 1
        assert capsys.readouterr().err == f'{left_exit().text}\n'

    def test_an_app_that_is_not_found_exits_1_and_runs_nothing(self) -> None:
        args = argparse.Namespace(
            module='my.mod:app',
            module_positional=None,
            log_level='INFO',
            withdraw=False,
        )
        with (
            mock.patch('horsies.core.cli.setup_logging'),
            mock.patch(
                'horsies.core.cli.discover_app',
                side_effect=ValueError('no such module'),
            ),
            mock.patch('horsies.core.cli.upgrade_database') as upgrade,
            pytest.raises(SystemExit) as exit_info,
        ):
            upgrade_command(args)
        assert exit_info.value.code == 1
        upgrade.assert_not_called()


class TestUpgradeWithdraw:
    """``horsies upgrade --withdraw``: the command runs the withdraw of the
    core (``horsies.core.upgrade.withdraw_advance``) in place of the run of
    the advance, and exits with the report of its end."""

    def _run(
        self, ended: UpgradeExit
    ) -> tuple[int | str | None, mock.MagicMock, mock.MagicMock]:
        app = _mock_app()
        args = argparse.Namespace(
            module='my.mod:app', module_positional=None, log_level='INFO', withdraw=True
        )
        with (
            mock.patch('horsies.core.cli.setup_logging'),
            mock.patch(
                'horsies.core.cli.discover_app',
                return_value=(app, 'app', 'my.mod', None),
            ),
            mock.patch('horsies.core.cli.signal.signal'),
            mock.patch(
                'horsies.core.cli.withdraw_advance', return_value=None
            ) as withdraw,
            mock.patch('horsies.core.cli.upgrade_database') as upgrade,
            mock.patch('horsies.core.cli.upgrade_exit', return_value=ended),
            pytest.raises(SystemExit) as exit_info,
        ):
            upgrade_command(args)
        withdraw.assert_called_once_with(app.config.database)
        return exit_info.value.code, withdraw, upgrade

    def test_a_withdrawn_request_prints_on_stdout_exits_0_and_runs_no_advance(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, _withdraw, upgrade = self._run(
            UpgradeExit('withdrawn text', to_stderr=False, status=0)
        )
        assert code == 0
        assert capsys.readouterr().out == 'withdrawn text\n'
        upgrade.assert_not_called()

    def test_a_refused_withdraw_prints_on_stderr_and_exits_1(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, _withdraw, upgrade = self._run(
            UpgradeExit('not requested text', to_stderr=True, status=1)
        )
        assert code == 1
        assert capsys.readouterr().err == 'not requested text\n'
        upgrade.assert_not_called()


def _parsed_upgrade_args(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> dict[str, Any]:
    """The namespace that `horsies <argv>` hands `upgrade_command`."""
    captured: dict[str, Any] = {}

    def capture(args: argparse.Namespace) -> None:
        captured.update(args.__dict__)

    monkeypatch.setattr(cli, 'upgrade_command', capture)
    monkeypatch.setattr(sys, 'argv', ['horsies', *argv])
    cli.main()
    return captured


class TestUpgradeArguments:
    """``horsies upgrade`` takes ``--withdraw``, off by default."""

    def test_withdraw_is_off_by_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        args = _parsed_upgrade_args(monkeypatch, ['upgrade', 'my.mod:app'])
        assert args['command'] == 'upgrade'
        assert args['withdraw'] is False

    def test_the_withdraw_flag_sets_withdraw(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        args = _parsed_upgrade_args(
            monkeypatch, ['upgrade', 'my.mod:app', '--withdraw']
        )
        assert args['withdraw'] is True
        assert args['module_positional'] == 'my.mod:app'
