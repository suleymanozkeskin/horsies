"""The worker process: replay-test the open workflow runs against this build, then serve."""

import asyncio
import os
import sys

from perennial import (
    AsyncPerennial,
    DeployCode,
    DeployError,
    Err,
    NotTested,
    Ok,
    ReplayClean,
    ReplayFoundProblems,
    ReplayIncomplete,
)

from billing.app import create_worker_app

REPLAY_MAX_RUNS = 1_000_000
EXIT_STOPPED = 0
EXIT_FAILED = 1
# The deploy tool starts the worker again later when it exits with this code (EX_TEMPFAIL).
EXIT_TRY_AGAIN_LATER = 75


async def main() -> int:
    created = create_worker_app(os.environ["DATABASE_URL"])
    if not isinstance(created, Ok):
        print(f"invalid Perennial config of the worker app: {created.error.problems}", file=sys.stderr)
        return EXIT_FAILED

    async with created.value as app:
        # ReplayClean: every open run replays on this build with no problem.
        match await app.ops.replay_test(max_runs=REPLAY_MAX_RUNS):
            case ReplayClean():
                return await serve(app)
            case ReplayFoundProblems(groups):
                print(f"this build would quarantine open runs: {groups}", file=sys.stderr)
                return EXIT_FAILED
            case ReplayIncomplete(report):
                # A run that was not tested can be one that this build would quarantine, so the worker does not serve.
                print(
                    f"replay test incomplete: {len(report.could_not_test)} groups could not be tested, "
                    f"{report.not_tested} runs were above max_runs",
                    file=sys.stderr,
                )
                return EXIT_FAILED
            case NotTested(reason):
                print(f"replay test not run: {reason.code}: {reason.detail}", file=sys.stderr)
                return EXIT_FAILED


async def serve(app: AsyncPerennial) -> int:
    """Serves until the worker stops, and gives the deploy tool an exit code for the end."""
    match await app.serve():
        case Ok(stopped):
            print(f"worker stopped: {stopped.cause.value}")
            return EXIT_STOPPED
        case Err(DeployError(code=DeployCode.SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS) as blocked):
            # Older workers still run (the detail names them). The deploy tool tries again after they stop.
            print(f"schema migration waits for older workers: {blocked.detail}", file=sys.stderr)
            return EXIT_TRY_AGAIN_LATER
        case Err(reason):
            print(f"worker not served: {reason.code}: {reason.detail}", file=sys.stderr)
            return EXIT_FAILED


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
