"""Command-line entry point (`horsies worker`, `horsies check`, `horsies installation reset`)."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import uuid
from typing import Final, assert_never

import horsies._core as _core
from horsies._app import AsyncHorsies, CheckPassed, ConfigProblem, InvalidConfig, WorkerStopped, check
from horsies._blocking import Horsies
from horsies._definitions import Definitions
from horsies._outcomes import Err, LiveCheckFoundProblems, LiveCheckOutcome, LiveCheckPassed, NotChecked, Ok
from horsies._reasons import DeployError, InvalidCall, TransientError
from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from horsies.core.compile import compile_database_config
from horsies.core.worker import load_app_object

EXIT_OK: Final[int] = 0
EXIT_FINDINGS: Final[int] = 1
EXIT_REFUSED: Final[int] = 2
EXIT_TRANSIENT: Final[int] = 3
EXIT_USAGE_INVALID: Final[int] = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.USAGE_INVALID]
"""The command line was called wrong (`EX_USAGE` of sysexits.h): no other cause shares this code."""
EXIT_IMPORT_ERROR: Final[int] = 5


type ServeResult = Ok[WorkerStopped] | Err[InvalidCall | DeployError | TransientError]


def _print_problems(problems: tuple[ConfigProblem, ...]) -> None:
    for p in problems:
        sys.stderr.write(f'[{p.severity}] {p.code.value} ({p.subject.text}): {p.detail}\n')


def _report_static_check(res: Ok[CheckPassed] | Err[InvalidConfig]) -> int:
    """Prints the result of the static check; the exit code says problems (2), findings only (1) or none (0)."""
    match res:
        case Err(error):
            _print_problems(error.problems)
            return EXIT_REFUSED
        case Ok(passed):
            _print_problems(passed.findings)
            sys.stdout.write(f'check passed: {passed.definitions} definitions, {passed.builders_run} builders\n')
            return EXIT_FINDINGS if passed.findings else EXIT_OK


def _report_live_check(res: LiveCheckOutcome) -> int:
    """Prints the result of the live check; the exit code says problems (2), findings only (1), none (0) or a transient
    fault (3)."""
    match res:
        case LiveCheckPassed():
            sys.stdout.write('live check passed\n')
            return EXIT_OK
        case LiveCheckFoundProblems(problems=problems):
            _print_problems(problems)
            return EXIT_REFUSED if any(p.severity == 'PROBLEM' for p in problems) else EXIT_FINDINGS
        case NotChecked(reason=TransientError() as reason):
            sys.stderr.write(f'transient error ({reason.code.value}): {reason.detail}\n')
            return EXIT_TRANSIENT
        case NotChecked(reason=reason):
            sys.stderr.write(f'deploy error ({reason.code.value}): {reason.detail}\n')
            return EXIT_REFUSED
        case _:
            assert_never(res)


def _cmd_check(locator: str, *, live: bool) -> int:
    try:
        obj = load_app_object(locator)
    except BaseException as exc:
        sys.stderr.write(f'APP_IMPORT_RAISED: {exc}\n')
        return EXIT_IMPORT_ERROR

    if isinstance(obj, Definitions):
        if live:
            sys.stderr.write('live check requires an AsyncHorsies or Horsies app, not Definitions\n')
            return EXIT_USAGE_INVALID
        return _report_static_check(check(obj))

    if not isinstance(obj, (AsyncHorsies, Horsies)):
        sys.stderr.write(f'expected AsyncHorsies, Horsies, or Definitions; got {type(obj).__name__}\n')
        return EXIT_USAGE_INVALID

    static_res = check(obj._definitions)
    if not live or isinstance(static_res, Err):
        return _report_static_check(static_res)

    if isinstance(obj, Horsies):
        with obj:
            live_res = obj.ops.check_live()
    else:

        async def _run_live(app: AsyncHorsies) -> LiveCheckOutcome:
            async with app:
                return await app.ops.check_live()

        live_res = asyncio.run(_run_live(obj))
    return _report_live_check(live_res)


def _cmd_worker(locator: str) -> int:
    os.environ['HORSIES_APP_LOCATOR'] = locator
    try:
        obj = load_app_object(locator)
    except BaseException as exc:
        sys.stderr.write(f'APP_IMPORT_RAISED: {exc}\n')
        return EXIT_IMPORT_ERROR

    if isinstance(obj, Horsies):
        with obj:
            res = obj.serve()
    elif isinstance(obj, AsyncHorsies):

        async def _serve(app: AsyncHorsies) -> ServeResult:
            async with app:
                return await app.serve()

        res = asyncio.run(_serve(obj))
    else:
        sys.stderr.write(f'worker requires AsyncHorsies or Horsies app, got {type(obj).__name__}\n')
        return EXIT_USAGE_INVALID

    match res:
        case Ok(stopped):
            sys.stdout.write(f'worker stopped ({stopped.cause.value}) at {stopped.stopped_at.isoformat()}\n')
            return EXIT_OK
        case Err(TransientError() as reason):
            sys.stderr.write(f'worker transient error ({reason.code.value}): {reason.detail}\n')
            return EXIT_TRANSIENT
        case Err(reason):
            sys.stderr.write(f'worker refused ({reason.code.value}): {reason.detail}\n')
            return EXIT_REFUSED
        case _:
            assert_never(res)


def _cmd_installation_reset(locator: str, current_text: str) -> int:
    try:
        current_uuid = uuid.UUID(current_text)
    except ValueError:
        sys.stderr.write(f'invalid installation UUID: {current_text!r}\n')
        return EXIT_USAGE_INVALID
    try:
        obj = load_app_object(locator)
    except BaseException as exc:
        sys.stderr.write(f'APP_IMPORT_RAISED: {exc}\n')
        return EXIT_IMPORT_ERROR
    if not isinstance(obj, (AsyncHorsies, Horsies)):
        sys.stderr.write(f'installation reset requires AsyncHorsies or Horsies app, got {type(obj).__name__}\n')
        return EXIT_USAGE_INVALID
    db_cfg = compile_database_config(obj._database)
    out = _core.reset_installation_blocking(db_cfg, current_uuid, False)
    kind = str(out.get('kind', 'FAILED'))
    if kind == 'RESET':
        sys.stdout.write(f"installation reset: {out.get('previous')} -> {out.get('current')}\n")
        return EXIT_OK
    if kind == 'CURRENT_DIFFERS':
        sys.stderr.write(f"installation id differs: stored {out.get('stored')}\n")
        return EXIT_REFUSED
    if kind in ('NOT_RECORDED', 'NO_INSTALLATION_TABLE'):
        sys.stderr.write(f'installation reset refused: {kind}\n')
        return EXIT_REFUSED
    if kind == 'OUTCOME_UNKNOWN':
        sys.stderr.write(f"installation reset outcome unknown: {out.get('message', '')}\n")
        return EXIT_TRANSIENT
    sys.stderr.write(f"installation reset failed: {out.get('message', '')}\n")
    return EXIT_TRANSIENT


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='horsies', description='horsies task queue and workflow CLI')
    sub = parser.add_subparsers(dest='command', required=True)

    p_worker = sub.add_parser('worker', help='run a worker process for an app')
    p_worker.add_argument('app', help='Python locator (module:attr)')

    p_check = sub.add_parser('check', help='run static or live checks on an app')
    p_check.add_argument('app', help='Python locator (module:attr)')
    p_check.add_argument('--live', action='store_true', help='run live database checks')

    p_inst = sub.add_parser('installation', help='installation management commands')
    inst_sub = p_inst.add_subparsers(dest='inst_command', required=True)
    p_reset = inst_sub.add_parser('reset', help='reset installation id after restoring a database copy')
    p_reset.add_argument('app', help='Python locator (module:attr)')
    p_reset.add_argument('--current', required=True, help='current installation UUID')

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    try:
        ns = parser.parse_args(argv)
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else EXIT_USAGE_INVALID
        return EXIT_OK if code == 0 else EXIT_USAGE_INVALID

    if ns.command == 'worker':
        code = _cmd_worker(ns.app)
    elif ns.command == 'check':
        code = _cmd_check(ns.app, live=bool(ns.live))
    elif ns.command == 'installation' and ns.inst_command == 'reset':
        code = _cmd_installation_reset(ns.app, ns.current)
    else:
        code = EXIT_USAGE_INVALID
    return code


if __name__ == '__main__':
    sys.exit(main())
