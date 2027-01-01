"""Command-line entry point (`perennial worker`, `check`, `installation reset`, `skills install`, `get-docs`, `--version`)."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import argparse
import asyncio
import atexit
import importlib
import os
import sys
import threading
import time
import traceback
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Final, NoReturn, assert_never, cast

import perennial
import perennial._core as _core
from perennial._app import (
    AsyncPerennial,
    CheckPassed,
    ConfigProblem,
    InvalidConfig,
    NoSourceLocation,
    SourceLocation,
    WorkerStopped,
    check,
)
from perennial._blocking import Perennial
from perennial._catalog.catalog import DEPLOY_CODES_THAT_MAY_CLEAR
from perennial._definitions import Definitions
from perennial._outcomes import Err, LiveCheckReport, LiveCheckOutcome, LiveCheckPassed, NotChecked, Ok
from perennial._reasons import DeployError, PerennialDefect, InvalidCall, TransientError
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from perennial.core.bridge_dict import BridgeDict
from perennial.core.compile import compile_database_config, decode_config_problems
from perennial.core.settings import app_locator_of_the_worker_command
from perennial.core.wire_fields import required_field
from perennial.core.worker import AppRefused, LoadedApp, LoadedObject, NoCreateResult, app_of, load_app_object
from perennial.core.worker.stop_signals import end_at_sigterm_until_serve
from perennial.core.docs_fetcher import (
    DEFAULT_OUTPUT_DIR,
    DocsFetchError,
    fetch_docs,
    resolve_docs_ref,
)
from perennial.core.skills_installer import (
    SkillAlreadyCurrent,
    SkillInstalled,
    SkillIoFailed,
    describe_install_error,
    install_skill,
)

CHECK_OPEN_WORK_LIMIT_SECONDS: Final[float] = 0.5
"""The longest time for the threads that the module left running after `perennial check`, which runs no work of the module.
Engine tuning, as in the TypeScript client: a check with no such thread never waits for it, and a longer time only delays
each check of a module that has one."""

EXIT_OK: Final[int] = _core.check_exit_code_named('PASSED')
EXIT_FINDINGS: Final[int] = _core.check_exit_code_named('FINDINGS')
EXIT_PROBLEMS: Final[int] = _core.check_exit_code_named('PROBLEMS')
EXIT_DEPLOYMENT_PROBLEM: Final[int] = _core.check_exit_code_named('DEPLOYMENT_PROBLEM')
EXIT_DEPLOYMENT_PROBLEM_MAY_CLEAR: Final[int] = _core.check_exit_code_named('DEPLOYMENT_PROBLEM_MAY_CLEAR')
EXIT_TRANSIENT: Final[int] = _core.check_exit_code_named('TRANSIENT')
EXIT_USAGE_INVALID: Final[int] = _core.check_exit_code_named('USAGE_INVALID')
"""The command line was called wrong (`EX_USAGE` of sysexits.h): no other cause shares this code. The statuses above
and this one are of the closed `CheckExitCode` set of the core. `worker` has the set `WorkerExitCode`; a number that is in
both sets means the same."""
EXIT_IMPORT_ERROR: Final[int] = _core.check_exit_code_named('APP_IMPORT_RAISED')
EXIT_CHECK_CRASHED: Final[int] = _core.check_exit_code_named('CHECK_CRASHED')
"""The check did not come to an end: an exception went through it. No CI job that accepts findings accepts this status."""
EXIT_TOOL_FAILED: Final[int] = 1
"""`skills install` and `get-docs` give this for every failure: a refused install, no matching tag, a failed download or write."""
WORKER_EXIT_MODULE_IMPORT_FAILED: Final[int] = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.MODULE_IMPORT_FAILED]
"""`perennial worker` exits with this when importing the module of the app raised (the number that `check` gives too)."""


type ServeResult = Ok[WorkerStopped] | Err[InvalidCall | DeployError | TransientError]


def _problem_dicts(problems: tuple[ConfigProblem, ...]) -> list[BridgeDict]:
    out: list[BridgeDict] = []
    for p in problems:
        match p.location:
            case SourceLocation(file=file, line=line, column=column):
                loc: BridgeDict = {'file': file, 'line': line, 'column': column}
            case NoSourceLocation(cause=cause):
                loc = {'cause': cause.value}
        out.append(
            {
                'code': p.code.value,
                'severity': p.severity,
                'subject': p.subject.text,
                'detail': p.detail,
                'location': loc,
            }
        )
    return out


def _default_dicts(passed: CheckPassed) -> list[BridgeDict]:
    return [
        {
            'subject': definition.subject.text,
            'used': [{'option': used.option.value, 'value': used.value} for used in definition.used],
        }
        for definition in passed.defaults
    ]


def _write_check_report(report: BridgeDict) -> int:
    """Writes a core-rendered check report verbatim and returns its exit code."""
    assert isinstance(report['lines'], list)
    # SAFETY: the core renders each line as a `[stream, text]` pair of strings; `isinstance` leaves the list items unknown.
    lines = cast('list[tuple[str, str]]', report['lines'])
    for stream, text in lines:
        if stream == 'STDOUT':
            sys.stdout.write(f'{text}\n')
        else:
            sys.stderr.write(f'{text}\n')
    exit_code = report['exit_code']
    assert isinstance(exit_code, int)
    return exit_code


def _report_static_check(res: Ok[CheckPassed] | Err[InvalidConfig], lost_worker_line: str | None) -> int:
    """Prints the result of the static check via the core renderer; the exit code is the one of the core (`CheckExitCode`).

    `lost_worker_line` is the line of the core about a lost worker; `None` when nothing checked has a worker.
    """
    match res:
        case Err(error):
            return _write_check_report(
                _core.render_static_check_report(False, 0, 0, _problem_dicts(error.problems), [], None)
            )
        case Ok(passed):
            return _write_check_report(
                _core.render_static_check_report(
                    True,
                    passed.definitions,
                    passed.builders_run,
                    _problem_dicts(passed.findings),
                    _default_dicts(passed),
                    lost_worker_line,
                )
            )


def _report_live_check(
    res: LiveCheckOutcome, oldest_transaction_line: str | None, static_findings: tuple[ConfigProblem, ...]
) -> int:
    """Prints the result of the live check via the core renderer, carrying static findings.

    `oldest_transaction_line` is the line of the core about the oldest open transaction of the server; `None` when the live
    check did not run."""
    static_dicts = _problem_dicts(static_findings)
    match res:
        case LiveCheckPassed(installation=installation):
            return _write_check_report(
                _core.render_live_check_report('PASSED', installation, oldest_transaction_line, static_dicts, [])
            )
        case LiveCheckReport(problems=problems, findings=findings, installation=installation):
            return _write_check_report(
                _core.render_live_check_report(
                    'FOUND_PROBLEMS',
                    installation,
                    oldest_transaction_line,
                    static_dicts,
                    _problem_dicts((*problems, *findings)),
                )
            )
        case NotChecked(reason=TransientError() as reason):
            return _write_check_report(
                _core.render_live_check_report(
                    'TRANSIENT_FAULT', None, None, static_dicts, [], reason.code.value, reason.detail
                )
            )
        case NotChecked(reason=reason):
            return _write_check_report(
                _core.render_live_check_report(
                    'DEPLOY_REFUSAL', None, None, static_dicts, [], reason.code.value, reason.detail
                )
            )
        case _:
            assert_never(res)


_FOLDERS_OF_THE_IMPORT: Final[tuple[Path, ...]] = (Path(perennial.__file__).parent, Path(importlib.__file__).parent)
"""The folders of Perennial and of `importlib`: a frame in them before the first frame of the user is a step of the import."""


def _is_step_of_the_import(file_name: str) -> bool:
    return file_name.startswith('<frozen importlib') or any(Path(file_name).is_relative_to(f) for f in _FOLDERS_OF_THE_IMPORT)


def _write_import_error(error: BaseException) -> None:
    """Writes the traceback of `error` from the first frame of the code of the user, then `APP_IMPORT_RAISED: <text>`.

    An error with no place in the code of the user (the module or the variable of the locator does not exist) has only
    the line. Effects: stderr only."""
    first = error.__traceback__
    while first is not None and _is_step_of_the_import(first.tb_frame.f_code.co_filename):
        first = first.tb_next
    if first is not None or isinstance(error, SyntaxError):
        traceback.print_exception(type(error), error, first)
    sys.stderr.write(f'APP_IMPORT_RAISED: {error}\n')


def _write_crash(name: str, error: Exception) -> None:
    """Writes the traceback of `error`, then `<name>: <type>: <text>`. Effects: stderr only."""
    traceback.print_exception(error)
    sys.stderr.write(f'{name}: {type(error).__name__}: {error}\n')


def _cmd_check(locator: str, *, live: bool) -> int:
    try:
        loaded = app_of(load_app_object(locator))
    except BaseException as exc:
        _write_import_error(exc)
        return EXIT_IMPORT_ERROR

    try:
        return _check_of_loaded(loaded, live=live)
    except Exception as crash:
        _write_crash('CHECK_CRASHED', crash)
        return EXIT_CHECK_CRASHED


def _check_of_loaded(loaded: LoadedApp, *, live: bool) -> int:
    match loaded:
        case LoadedObject(value=obj):
            return _check_of_app(obj, live=live)
        case AppRefused(refusal=refusal):
            return _report_static_check(Err(refusal), None)
        case NoCreateResult() as wrong:
            sys.stderr.write(f'{wrong.text}\n')
            return EXIT_USAGE_INVALID
        case _:
            assert_never(loaded)


def _with_config_findings(
    res: Ok[CheckPassed] | Err[InvalidConfig], config_findings: tuple[ConfigProblem, ...]
) -> Ok[CheckPassed] | Err[InvalidConfig]:
    """The answer of the check of the definitions, with the findings of the config of the app after its own. A list of
    problems stays as it is. Pure."""
    match res:
        case Err():
            return res
        case Ok(passed):
            return Ok(replace(passed, findings=(*passed.findings, *config_findings)))


# SAFETY: `obj` is what the locator of the user names, of any type: the function checks its class and refuses another one.
def _check_of_app(obj: object, *, live: bool) -> int:
    if isinstance(obj, Definitions):
        if live:
            sys.stderr.write('live check requires an AsyncPerennial or Perennial app, not Definitions\n')
            return EXIT_USAGE_INVALID
        return _report_static_check(check(obj), None)

    if not isinstance(obj, (AsyncPerennial, Perennial)):
        sys.stderr.write(f'expected AsyncPerennial, Perennial, or Definitions; got {type(obj).__name__}\n')
        return EXIT_USAGE_INVALID

    core = obj._core.client if isinstance(obj, Perennial) else obj._core
    static_res = _with_config_findings(check(obj._definitions), decode_config_problems(core.config_findings()))
    if not live or isinstance(static_res, Err):
        return _report_static_check(static_res, core.lost_worker_line())

    if isinstance(obj, Perennial):
        with obj:
            live_res = obj.ops.check_live()
            line = None if isinstance(live_res, NotChecked) else _oldest_transaction_line(obj)
    else:

        async def _run_live(app: AsyncPerennial) -> tuple[LiveCheckOutcome, str | None]:
            async with app:
                res = await app.ops.check_live()
                return res, None if isinstance(res, NotChecked) else await _oldest_transaction_line_async(app)

        live_res, line = asyncio.run(_run_live(obj))
    return _report_live_check(live_res, line, static_res.value.findings)


def _oldest_transaction_line(app: Perennial) -> str:
    """The line of the core about the oldest open transaction of the server. A failed read gives a line with its cause."""
    return app._core.client.oldest_transaction_line_blocking(False)


async def _oldest_transaction_line_async(app: AsyncPerennial) -> str:
    """As `_oldest_transaction_line`, for an async app."""
    return await app._core.oldest_transaction_line_async()


def _end_the_process_at_a_core_panic() -> None:
    """A panic in a background thread of the core (a defect of Perennial) ends a worker process with `SIGABRT`, after one line
    on stderr, so its supervisor starts it again.

    The first core call fixes the rule of the process, so the command calls this first. A program that made a core call
    and then runs the command in its own process keeps its rule: there the panic ends `serve()` with `CoreStopped`.
    """
    try:
        _core.set_panic_rule('ABORT_PROCESS')
    # kein-slop: ignore[no-swallowed-failure] -- the process belongs to a program that used the core before the command: its rule stays
    except _core.PanicRuleFixed:
        return


def _cmd_worker(locator: str) -> int:
    _end_the_process_at_a_core_panic()
    with app_locator_of_the_worker_command(locator):
        return _import_and_serve(locator)


def _import_and_serve(locator: str) -> int:
    """Imports the app of the locator, runs its worker to its end, and gives the exit status as `WorkerExitCode` names it."""
    try:
        loaded = app_of(load_app_object(locator))
    except BaseException as exc:
        _write_import_error(exc)
        return WORKER_EXIT_MODULE_IMPORT_FAILED

    try:
        return _serve_loaded(loaded)
    except Exception as crash:
        _write_crash('WORKER_DEFECT', crash)
        return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.WORKER_DEFECT]


def _serve_loaded(loaded: LoadedApp) -> int:
    match loaded:
        case LoadedObject(value=obj):
            return _serve_app(obj)
        case AppRefused(refusal=refusal):
            _exit_of_a_check = _report_static_check(Err(refusal), None)
            return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]
        case NoCreateResult() as wrong:
            sys.stderr.write(f'{wrong.text}\n')
            return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]
        case _:
            assert_never(loaded)


# SAFETY: `obj` is what the locator of the user names, of any type: the function checks its class and refuses another one.
def _serve_app(obj: object) -> int:
    if isinstance(obj, Perennial):
        with obj:
            res = obj.serve()
    elif isinstance(obj, AsyncPerennial):

        async def _serve(app: AsyncPerennial) -> ServeResult:
            async with app:
                return await app.serve()

        res = asyncio.run(_serve(obj))
    else:
        sys.stderr.write(f'worker requires AsyncPerennial or Perennial app, got {type(obj).__name__}\n')
        return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]

    match res:
        case Ok(stopped):
            sys.stdout.write(f'worker stopped ({stopped.cause.value}) at {stopped.stopped_at.isoformat()}\n')
            return EXIT_OK
        case Err(reason):
            return _worker_exit_of_refusal(reason)


_DEPLOY_CODES_THAT_MAY_CLEAR: Final[frozenset[str]] = frozenset(code.value for code in DEPLOY_CODES_THAT_MAY_CLEAR)
"""The deployment codes whose cause can pass with no change of the deployment, as the core decides them."""


def _worker_exit_of_refusal(reason: InvalidCall | DeployError | TransientError) -> int:
    """The exit status of `perennial worker` for the refusal of `serve`, as `WorkerExitCode` names it. Writes the
    refusal to stderr."""
    match reason:
        case TransientError():
            sys.stderr.write(f'worker transient error ({reason.code.value}): {reason.detail}\n')
            return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.TRANSIENT_ERROR]
        case DeployError():
            sys.stderr.write(f'worker refused ({reason.code.value}): {reason.detail}\n')
            if reason.code.value in _DEPLOY_CODES_THAT_MAY_CLEAR:
                return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.DEPLOYMENT_PROBLEM_MAY_CLEAR]
            return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.DEPLOYMENT_PROBLEM]
        case InvalidCall():
            sys.stderr.write(f'worker refused ({reason.code.value}): {reason.detail}\n')
            if reason.code.value == 'WORKER_CONFIG_MISSING':
                return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.WORKER_CONFIG_MISSING]
            return WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]
        case _:
            assert_never(reason)


def _cmd_installation_reset(locator: str, current_text: str) -> int:
    try:
        current_uuid = uuid.UUID(current_text)
    except ValueError:
        sys.stderr.write(f'invalid installation UUID: {current_text!r}\n')
        return EXIT_USAGE_INVALID
    try:
        loaded = app_of(load_app_object(locator))
    except BaseException as exc:
        _write_import_error(exc)
        return EXIT_IMPORT_ERROR
    match loaded:
        case LoadedObject(value=obj):
            return _reset_installation_of(obj, current_uuid)
        case AppRefused(refusal=refusal):
            return _report_static_check(Err(refusal), None)
        case NoCreateResult() as wrong:
            sys.stderr.write(f'{wrong.text}\n')
            return EXIT_USAGE_INVALID
        case _:
            assert_never(loaded)


# SAFETY: `obj` is what the locator of the user names, of any type: the function checks its class and refuses another one.
def _reset_installation_of(obj: object, current_uuid: uuid.UUID) -> int:
    if not isinstance(obj, (AsyncPerennial, Perennial)):
        sys.stderr.write(f'installation reset requires AsyncPerennial or Perennial app, got {type(obj).__name__}\n')
        return EXIT_USAGE_INVALID
    db_cfg = compile_database_config(obj._database)
    out = _core.reset_installation_blocking(db_cfg, current_uuid, False)
    kind = str(required_field(out, 'kind', 'cli.installation_reset'))
    match kind:
        case 'RESET':
            sys.stdout.write(f"installation reset: {out.get('previous')} -> {out.get('current')}\n")
            return EXIT_OK
        case 'CURRENT_DIFFERS':
            sys.stderr.write(f"installation id differs: stored {out.get('stored')}\n")
            return EXIT_DEPLOYMENT_PROBLEM
        case 'NOT_RECORDED' | 'NO_INSTALLATION_TABLE':
            sys.stderr.write(f'installation reset refused: {kind}\n')
            return EXIT_DEPLOYMENT_PROBLEM
        case 'OUTCOME_UNKNOWN':
            sys.stderr.write(f"installation reset outcome unknown: {required_field(out, 'message', 'cli.installation_reset')}\n")
            return EXIT_TRANSIENT
        case 'FAILED':
            message = required_field(out, 'message', 'cli.installation_reset')
            code = out.get('code')
            if code is not None:
                sys.stderr.write(f'installation reset refused ({code}): {message}\n')
                if code in _DEPLOY_CODES_THAT_MAY_CLEAR:
                    return EXIT_DEPLOYMENT_PROBLEM_MAY_CLEAR
                return EXIT_DEPLOYMENT_PROBLEM
            sys.stderr.write(f'installation reset failed: {message}\n')
            return EXIT_TRANSIENT
        case _:
            raise PerennialDefect('cli.installation_reset', f'the core named the reset outcome {kind!r}')


def _cmd_skills_install(target: str, *, force: bool) -> int:
    """Copies the packaged skill folder to `<target>/perennial/`. Exit 0: written or already current; 1: any failure."""
    match install_skill(target=Path(target), overwrite_changed=force):
        case Err(SkillIoFailed() as failure):
            sys.stderr.write(f'error: {describe_install_error(failure)}\n')
            return EXIT_TOOL_FAILED
        case Err(refusal):
            sys.stderr.write(f'error: {describe_install_error(refusal)}\n')
            return EXIT_TOOL_FAILED
        case Ok(outcome):
            pass
    match outcome:
        case SkillInstalled(destination=destination, file_count=count):
            sys.stdout.write(f'installed {count} files to {destination}\n')
        case SkillAlreadyCurrent(destination=destination):
            sys.stdout.write(f'{destination} is already current\n')
    return EXIT_OK


def _cmd_get_docs(output: str, *, use_main_branch: bool) -> int:
    """Downloads the docs of the release tag of the installed version (`--ref main`: the main branch). Exit 0: written; 1: no tag matches the version, or the download or a write failed."""
    match resolve_docs_ref(installed_version=_core_version(), use_main_branch=use_main_branch):
        case Err(no_tag):
            sys.stderr.write(f'error: {no_tag.message()}\n')
            return EXIT_TOOL_FAILED
        case Ok(ref):
            pass
    try:
        fetch_docs(ref=ref, output_dir=output)
    except (DocsFetchError, OSError) as exc:
        sys.stderr.write(f'error: {exc}\n')
        return EXIT_TOOL_FAILED
    return EXIT_OK


def _core_version() -> str:
    return str(perennial.__version__)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='perennial', description='Perennial task queue and workflow CLI')
    parser.add_argument('--version', action='version', version=f'perennial {_core_version()}')
    sub = parser.add_subparsers(dest='command', required=True)

    p_worker = sub.add_parser('worker', help='run a worker process for an app')
    p_worker.add_argument('app', help='module:attr of an app, or of a function that returns the result of create')

    p_check = sub.add_parser('check', help='run static or live checks on an app')
    p_check.add_argument('app', help='module:attr of an app, or of a function that returns the result of create')
    p_check.add_argument('--live', action='store_true', help='run live database checks')

    p_inst = sub.add_parser('installation', help='installation management commands')
    inst_sub = p_inst.add_subparsers(dest='inst_command', required=True)
    p_reset = inst_sub.add_parser('reset', help='reset installation id after restoring a database copy')
    p_reset.add_argument('app', help='module:attr of an app, or of a function that returns the result of create')
    p_reset.add_argument('--current', required=True, help='current installation UUID')

    p_skills = sub.add_parser('skills', help='manage the Perennial agent skill folder')
    skills_sub = p_skills.add_subparsers(dest='skills_command', required=True)
    p_skills_install = skills_sub.add_parser('install', help='copy the packaged skill folder to <target>/perennial/')
    p_skills_install.add_argument(
        '--target', required=True, help='skills directory of your agent tool, for example .claude/skills'
    )
    p_skills_install.add_argument(
        '--force', action='store_true', help='replace an existing copy that differs from the packaged skill'
    )

    p_docs = sub.add_parser('get-docs', help='fetch the docs of the installed version for AI agents')
    p_docs.add_argument('--output', default=DEFAULT_OUTPUT_DIR, help=f'output directory (default: {DEFAULT_OUTPUT_DIR})')
    p_docs.add_argument(
        '--ref',
        choices=['main'],
        default=None,
        help='download the main branch docs instead of the release tag of the installed version',
    )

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
    elif ns.command == 'skills' and ns.skills_command == 'install':
        code = _cmd_skills_install(ns.target, force=bool(ns.force))
    elif ns.command == 'get-docs':
        code = _cmd_get_docs(ns.output, use_main_branch=ns.ref == 'main')
    elif ns.command == 'installation' and ns.inst_command == 'reset':
        code = _cmd_installation_reset(ns.app, ns.current)
    else:
        code = EXIT_USAGE_INVALID
    return code


def _threads_that_hold_the_process() -> list[threading.Thread]:
    """The threads that Python waits for at the end of the process: the module of the user started them, and they are no
    daemon threads."""
    main_thread = threading.main_thread()
    return [thread for thread in threading.enumerate() if thread is not main_thread and not thread.daemon]


def _end_of_check(exit_status: int) -> NoReturn:
    """Ends the process of `perennial check`. A thread that the module of the user left running has
    `CHECK_OPEN_WORK_LIMIT_SECONDS` to end, and is then cut: the check has its answer, and Python would wait without a
    bound. The `atexit` handlers run in both cases."""
    last = time.monotonic() + CHECK_OPEN_WORK_LIMIT_SECONDS
    for thread in _threads_that_hold_the_process():
        thread.join(max(0.0, last - time.monotonic()))
    if not _threads_that_hold_the_process():
        sys.exit(exit_status)
    atexit._run_exitfuncs()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(exit_status)


def run_command() -> NoReturn:
    """The `perennial` command: `main`, then the end of the process."""
    end_at_sigterm_until_serve()
    exit_status = main()
    if len(sys.argv) > 1 and sys.argv[1] == 'check':
        _end_of_check(exit_status)
    sys.exit(exit_status)


if __name__ == '__main__':
    run_command()
