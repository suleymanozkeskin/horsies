"""The real driver connections that Perennial adapts fit the connection types of `app.transaction`.

The typing programs of the spec use a stand-in stub of psycopg, which can hide a mismatch. This test checks the real
`psycopg.AsyncConnection` and `psycopg.Connection` (the types of the installed driver) against `AsyncDbConnection` and
`DbConnection` under strict pyright, and shows that a connection whose `execute` takes another type is refused.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
import sys

_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]

_FITS = '''\
import psycopg

from perennial import AsyncDbConnection, DbConnection


def async_connection(connection: psycopg.AsyncConnection) -> AsyncDbConnection:
    return connection


def blocking_connection(connection: psycopg.Connection) -> DbConnection:
    return connection
'''

_DOES_NOT_FIT = '''\
from collections.abc import Awaitable, Sequence

from perennial import AsyncDbConnection


class NumberQuery:
    def execute(self, query: int, params: Sequence[object], /) -> Awaitable[object]: ...


def refused(connection: NumberQuery) -> AsyncDbConnection:
    return connection
'''


def _pyright(tmp_path: pathlib.Path, name: str, source: str) -> subprocess.CompletedProcess[str]:
    file = tmp_path / name
    file.write_text(source, encoding='utf-8')
    config = tmp_path / 'pyrightconfig.json'
    config.write_text(
        json.dumps(
            {
                'include': [str(file)],
                'extraPaths': [str(_PY_CLIENT_DIR)],
                'pythonVersion': '3.13',
                'typeCheckingMode': 'strict',
                'reportMissingModuleSource': 'none',
            }
        ),
        encoding='utf-8',
    )
    pyright_bin = pathlib.Path(sys.executable).parent / 'pyright'
    return subprocess.run(
        [str(pyright_bin), '-p', str(config), '--pythonpath', sys.executable],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )


def test_the_real_psycopg_connections_fit_the_connection_types_under_strict_pyright(tmp_path: pathlib.Path) -> None:
    result = _pyright(tmp_path, 'fits.py', _FITS)
    assert result.returncode == 0, f'psycopg does not fit:\n{result.stdout}\n{result.stderr}'


def test_a_connection_whose_execute_takes_another_query_type_is_refused(tmp_path: pathlib.Path) -> None:
    result = _pyright(tmp_path, 'refused.py', _DOES_NOT_FIT)
    assert result.returncode != 0, result.stdout
    assert 'reportReturnType' in result.stdout or 'reportAssignmentType' in result.stdout, result.stdout


_MOUNTS = '''\
from fastapi import FastAPI
from starlette.applications import Starlette
from starlette.routing import Mount

from perennial import AsgiApp


def mount_in_fastapi(web: AsgiApp) -> FastAPI:
    api = FastAPI()
    api.mount('/monitoring', web)
    return api


def mount_in_starlette(web: AsgiApp) -> Starlette:
    return Starlette(routes=[Mount('/monitoring', app=web)])
'''


def test_the_web_ui_app_mounts_in_fastapi_and_in_starlette_under_strict_pyright(tmp_path: pathlib.Path) -> None:
    result = _pyright(tmp_path, 'mounts.py', _MOUNTS)
    assert result.returncode == 0, f'the web ui app does not fit an ASGI mount:\n{result.stdout}\n{result.stderr}'


_WAIT_ALL = '''\
from datetime import timedelta

import perennial


async def without_until(ctx: perennial.AsyncWorkflowContext, a: perennial.Pending[int], b: perennial.Pending[str]) -> None:
    both: tuple[int, str] = await ctx.wait_all(a, b)
    print(both)


async def with_until(ctx: perennial.AsyncWorkflowContext, a: perennial.Pending[int]) -> None:
    result = await ctx.wait_all(a, until=timedelta(seconds=1))
    if isinstance(result, perennial.TimeReached):
        return
    print(result)
'''

_WAIT_ALL_UNTIL_HAS_NO_DEAD_CASE = '''\
from datetime import timedelta

import perennial


async def refused(ctx: perennial.AsyncWorkflowContext, a: perennial.Pending[int]) -> None:
    only: tuple[int] = await ctx.wait_all(a, until=timedelta(seconds=1))
    print(only)
'''


def test_wait_all_without_until_has_no_time_reached_in_its_result(tmp_path: pathlib.Path) -> None:
    result = _pyright(tmp_path, 'wait_all.py', _WAIT_ALL)
    assert result.returncode == 0, f'wait_all typing:\n{result.stdout}\n{result.stderr}'


def test_wait_all_with_until_still_has_time_reached_in_its_result(tmp_path: pathlib.Path) -> None:
    result = _pyright(tmp_path, 'wait_all_until.py', _WAIT_ALL_UNTIL_HAS_NO_DEAD_CASE)
    assert result.returncode != 0, result.stdout
