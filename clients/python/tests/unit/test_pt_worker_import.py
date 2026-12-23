"""An app module that raises while a worker imports it stops the start with the text of its error."""

from __future__ import annotations

from pathlib import Path

import pytest

from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from horsies.core import cli as cli_mod

_BOOM_MODULE = "raise RuntimeError('boom at import')\n"


def test_the_worker_command_stops_with_the_module_import_failed_exit_code_and_prints_the_text_of_the_import_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / 'pt_boom_cli_app.py').write_text(_BOOM_MODULE)
    monkeypatch.syspath_prepend(str(tmp_path))  # pyright: ignore[reportUnknownMemberType]  # SAFETY: `syspath_prepend` of pytest is untyped
    assert (
        cli_mod.main(['worker', 'pt_boom_cli_app:app']) == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.MODULE_IMPORT_FAILED]
    )
    assert 'APP_IMPORT_RAISED: boom at import' in capsys.readouterr().err
