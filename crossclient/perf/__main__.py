"""Run a measurement and write its artifacts.

Two scales, and the difference is not just sample count. A smoke run proves the
harness still works and is expected on any change to it; a gate run produces
evidence that a phase is allowed to proceed, and refuses to start unless the
conditions that make its numbers meaningful have been stated. Run it from the
repository root, in the environment of the Python client:

    uv run --project clients/python python -m crossclient.perf --scenario send \\
        --dsn postgresql://postgres:testpassword@localhost:15446/perennial \\
        --scale smoke --control

    uv run --project clients/python python -m crossclient.perf --scenario send \\
        --dsn ... --scale gate --demo-quiesced --control

On the baseline schema every scenario has one implementation, so a gate run
is a control run (``--control``). The scenarios of this release call public
operations of the library (``public_calls.py``), or drain sent tasks with a
worker that ``perennial worker`` starts (``worker_drain.py``), and connect with
``--dsn``. The drain runs the ``perennial`` script of the environment that runs
the harness.

``--telemetry LEVEL`` measures the overhead of telemetry: the baseline side
runs with no telemetry and the candidate side with ``LEVEL``
(``telemetry_levels.py``). ``--postgres-cpu-stat PATH`` names the ``cpu.stat``
file of the cgroup of the PostgreSQL server, for its CPU time per operation:

    uv run --project clients/python python -m crossclient.perf --scenario claim-finish \\
        --dsn ... --scale gate --demo-quiesced --telemetry handler \\
        --postgres-cpu-stat /sys/fs/cgroup/system.slice/docker-<id>.scope/cpu.stat
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import assert_never

from sqlalchemy import create_engine

from crossclient.perf.prepare import apply_schema
from crossclient.perf.report import render_raw, render_summary, summary_filename
from crossclient.perf.runner import RunResult, run_scenario, server_setting
from crossclient.perf.scenarios import (
    SCENARIOS,
    BatchScenario,
    PublicCallScenario,
    Scenario,
    SingleRowScenario,
    WorkerDrainScenario,
    scenario_by_name,
)
from crossclient.perf.resources import (
    CgroupCpuStat,
    CpuStatUnreadable,
    CpuUsage,
    NoPostgresCpuSource,
    PostgresCpuSource,
    read_cgroup_cpu,
)
from crossclient.perf.sqlalchemy_url import sqlalchemy_url
from crossclient.perf.statistics import Verdict
from crossclient.perf.telemetry_levels import (
    ProducerLevel,
    TelemetryLevel,
    WorkerOnlyLevel,
    producer_telemetry,
)
from perennial import Err, Ok

RESULTS_DIR = Path(__file__).parent / 'results'
RAW_DIR = RESULTS_DIR / 'raw'

# A gate run has to say something about the tail, and 10,000 observations is
# what makes a p99 interval narrow enough to decide anything. Batches are
# counted in batches rather than rows: a hundred of them at the size the
# runtime issues is the stated requirement, and ten thousand would seed five
# million rows to answer a question a hundred already answers. A smoke run is
# proving the machinery, so it takes the smallest count that still exercises
# every code path. A drain is counted in drains: each one sends its tasks and
# starts a worker, and its sample is the throughput of thousands of tasks.
GATE_OBSERVATIONS = 10_000
GATE_BATCHES = 100
GATE_DRAINS = 10
SMOKE_OBSERVATIONS = 200
SMOKE_BATCHES = 10
SMOKE_DRAINS = 1
GATE_RESAMPLES = 1_000
SMOKE_RESAMPLES = 200

# The server settings a gate run refuses to start without. Each is part of
# the measurement contract with its reason in the compose file; a gate run
# against a server reporting anything else is measuring a different
# environment than the one the budgets were declared for.
GATE_ENVIRONMENT: dict[str, str] = {
    'autovacuum': 'off',
    'fsync': 'off',
    'full_page_writes': 'off',
    'synchronous_commit': 'off',
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog='crossclient.perf')
    parser.add_argument('--dsn', required=True)
    parser.add_argument(
        '--apply-schema',
        action='store_true',
        help='install the schema at --dsn and exit, measuring nothing',
    )
    parser.add_argument(
        '--scenario',
        choices=[s.name for s in SCENARIOS] + ['all', 'candidates'],
    )
    parser.add_argument('--scale', choices=['smoke', 'gate'])
    parser.add_argument('--block-size', type=int, default=100)
    parser.add_argument(
        '--observations',
        type=int,
        help=(
            'per-side operation count, or batch count for batch scenarios; '
            'use a value above the gate minimum when a confidence interval '
            'is inconclusive'
        ),
    )
    parser.add_argument('--seed', type=int, default=20260804)
    parser.add_argument(
        '--demo-quiesced',
        action='store_true',
        help=(
            'the host runs no background workload. Required for a gate run: '
            'the demo units on the showcase host generate constant churn, and '
            'measuring against it relocates the noisy-neighbour problem rather '
            'than solving it.'
        ),
    )
    parser.add_argument('--write-summary', action='store_true')
    parser.add_argument(
        '--control',
        action='store_true',
        help='run every candidate side with its baseline implementation',
    )
    parser.add_argument(
        '--telemetry',
        choices=[level.value for level in TelemetryLevel],
        default=TelemetryLevel.OFF.value,
        help=(
            'the telemetry of the candidate side of a public call or a drain; '
            'the baseline side runs with none. "off" (the default) is a '
            'control run'
        ),
    )
    parser.add_argument(
        '--postgres-cpu-stat',
        type=Path,
        help=(
            'the cpu.stat file of the cgroup v2 group of the PostgreSQL '
            'server: its usage_usec gives the PostgreSQL CPU time of each '
            'block or drain. Without it, that column is not measured'
        ),
    )
    arguments = parser.parse_args(argv)
    telemetry = TelemetryLevel(arguments.telemetry)
    postgres_cpu: PostgresCpuSource = (
        CgroupCpuStat(path=arguments.postgres_cpu_stat)
        if arguments.postgres_cpu_stat is not None
        else NoPostgresCpuSource()
    )

    if arguments.apply_schema:
        target = arguments.dsn.rsplit('@', 1)[-1]
        match apply_schema(arguments.dsn):
            case Ok():
                print(f'schema applied at {target}')
                return 0
            case Err(error=error):
                print(
                    f'schema install failed at {target}: {error.code}: '
                    f'{error.message}',
                    file=sys.stderr,
                )
                return 2

    if arguments.scenario is None or arguments.scale is None:
        parser.error('--scenario and --scale are required unless --apply-schema')

    if arguments.scale == 'gate' and not arguments.demo_quiesced:
        parser.error(
            'a gate run requires --demo-quiesced. Stop the demo units first '
            '(the stop-units-first procedure), then state it here so the '
            'condition is recorded with the result.'
        )

    resamples = GATE_RESAMPLES if arguments.scale == 'gate' else SMOKE_RESAMPLES
    scenarios = _select_scenarios(arguments.scenario)
    if not scenarios:
        parser.error(f'--scenario {arguments.scenario} selects no scenario')
    if arguments.observations is not None and arguments.observations <= 0:
        parser.error('--observations must be positive')
    if arguments.scale == 'gate' and arguments.observations is not None:
        undersized = [
            scenario.name
            for scenario in scenarios
            if arguments.observations < _minimum_observations(scenario, 'gate')
        ]
        if undersized:
            parser.error(
                '--observations cannot lower the gate minimum for: '
                + ', '.join(undersized)
            )
    if telemetry is not TelemetryLevel.OFF and arguments.control:
        parser.error(
            f'--telemetry {telemetry.value} runs telemetry on the candidate side; '
            '--control runs the baseline on both sides'
        )
    refused = _telemetry_refusals(scenarios, telemetry)
    if refused:
        parser.error('; '.join(refused))
    match postgres_cpu:
        case CgroupCpuStat(path=path):
            match read_cgroup_cpu(path):
                case CpuStatUnreadable(cause=cause):
                    parser.error(f'--postgres-cpu-stat {path}: {cause}')
                case CpuUsage():
                    pass
                case _ as unreachable:
                    assert_never(unreachable)
        case NoPostgresCpuSource():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    if (
        arguments.scale == 'gate'
        and not arguments.control
        and telemetry is TelemetryLevel.OFF
    ):
        missing = [
            scenario.name for scenario in scenarios if not _has_candidate(scenario)
        ]
        if missing:
            parser.error(
                'a gate requires a real candidate; missing for: ' + ', '.join(missing)
            )

    engine = create_engine(sqlalchemy_url(arguments.dsn))
    outcomes: list[tuple[Verdict, bool]] = []
    control_failures: list[str] = []
    try:
        if arguments.scale == 'gate':
            with engine.connect() as connection:
                observed = {
                    name: server_setting(connection, name) for name in GATE_ENVIRONMENT
                }
            violations = _gate_environment_violations(observed)
            if violations:
                for violation in violations:
                    print(f'gate run refused: {violation}', file=sys.stderr)
                return 2
        for scenario in scenarios:
            result = run_scenario(
                engine,
                dsn=arguments.dsn,
                scenario=scenario,
                observations=_observations_for(
                    scenario,
                    arguments.scale,
                    arguments.observations,
                ),
                block_size=_block_size_for(scenario, arguments.block_size),
                resamples=resamples,
                seed=arguments.seed,
                demo_quiesced=arguments.demo_quiesced,
                telemetry=telemetry,
                postgres_cpu=postgres_cpu,
                control=arguments.control,
            )
            summary = render_summary(result)
            print(summary)
            outcomes.append(
                (result.verdict, 'control' in result.conditions.comparison),
            )
            control_failures += _control_disagreements(result)

            if arguments.write_summary:
                RESULTS_DIR.mkdir(parents=True, exist_ok=True)
                RAW_DIR.mkdir(parents=True, exist_ok=True)
                name = summary_filename(result)
                (RESULTS_DIR / name).write_text(summary, encoding='utf-8')
                (RAW_DIR / f'{name[:-3]}.json').write_text(
                    render_raw(result),
                    encoding='utf-8',
                )
                print(f'wrote {RESULTS_DIR / name}')
    finally:
        engine.dispose()

    if control_failures:
        for failure in control_failures:
            print(f'control run disagrees with itself: {failure}', file=sys.stderr)
        return 1

    return _exit_status(arguments.scale, outcomes)


def _gate_environment_violations(observed: dict[str, str]) -> list[str]:
    """Contract settings the server does not report as required.

    Verified by SHOW against the live server rather than trusted from the
    compose file, for the same reason --demo-quiesced must be stated: a gate
    number is only evidence under its stated conditions, and the conditions
    are the server's to answer for.
    """
    return [
        f'{name} is {observed.get(name)!r}; '
        f'the measurement contract requires {required!r}'
        for name, required in GATE_ENVIRONMENT.items()
        if observed.get(name) != required
    ]


def _telemetry_refusals(
    scenarios: Sequence[Scenario],
    telemetry: TelemetryLevel,
) -> list[str]:
    """The scenarios that cannot run at ``telemetry``, each with the reason.

    A statement scenario runs no client of the library. A public call
    scenario runs no worker, so it takes only the levels that change its
    producer (``off`` and ``tracing``).
    """
    refusals: list[str] = []
    for scenario in scenarios:
        match scenario:
            case SingleRowScenario() | BatchScenario():
                if telemetry is not TelemetryLevel.OFF:
                    refusals.append(
                        f'{scenario.name} sends one statement and takes no '
                        f'--telemetry level'
                    )
            case PublicCallScenario():
                match producer_telemetry(telemetry):
                    case ProducerLevel():
                        pass
                    case WorkerOnlyLevel(level=level):
                        refusals.append(
                            f'--telemetry {level.value} changes only the worker, and '
                            f'{scenario.name} runs no worker: use off or tracing'
                        )
                    case _ as unreachable:
                        assert_never(unreachable)
            case WorkerDrainScenario():
                pass
            case _ as unreachable:
                assert_never(unreachable)
    return refusals


def _select_scenarios(selector: str) -> tuple[Scenario, ...]:
    """Resolve an explicit scenario or a mechanically complete group."""
    match selector:
        case 'all':
            return SCENARIOS
        case 'candidates':
            return tuple(scenario for scenario in SCENARIOS if _has_candidate(scenario))
        case name:
            return (scenario_by_name(name),)


def _has_candidate(scenario: Scenario) -> bool:
    """The scenario has a second implementation to compare with its baseline.

    A public call scenario and a worker drain have none: both sides run the
    one call or drain of the release.
    """
    match scenario:
        case SingleRowScenario() | BatchScenario():
            return scenario.candidate is not None
        case PublicCallScenario() | WorkerDrainScenario():
            return False
        case _ as unreachable:
            assert_never(unreachable)


def _exit_status(
    scale: str,
    outcomes: Sequence[tuple[Verdict, bool]],
) -> int:
    """The run's exit code, from each scenario's verdict and comparison mode.

    A gate run has to establish something, so anything short of a pass leaves
    the phase blocked. A smoke run proves the machinery: a wide interval at
    200 observations is the expected answer, and a control run's latency
    verdict is not judged at all — p99 rests on a handful of samples there,
    so a neighbour's burst during one side's blocks yields a narrow interval
    around a real difference in the runner, not the code. What a control run
    answers for is the exact-count checks, which fail the run at every scale
    before this decision is reached.
    """
    match scale:
        case 'gate':
            return 0 if all(v is Verdict.PASS for v, _ in outcomes) else 1
        case _:
            judged_failures = [
                verdict
                for verdict, is_control in outcomes
                if verdict is Verdict.FAIL and not is_control
            ]
            return 1 if judged_failures else 0


def _minimum_observations(scenario: Scenario, scale: str) -> int:
    match scenario:
        case BatchScenario():
            return GATE_BATCHES if scale == 'gate' else SMOKE_BATCHES
        case WorkerDrainScenario():
            return GATE_DRAINS if scale == 'gate' else SMOKE_DRAINS
        case SingleRowScenario() | PublicCallScenario():
            return GATE_OBSERVATIONS if scale == 'gate' else SMOKE_OBSERVATIONS
        case _ as unreachable:
            assert_never(unreachable)


def _observations_for(
    scenario: Scenario,
    scale: str,
    override: int | None,
) -> int:
    return override if override is not None else _minimum_observations(scenario, scale)


def _block_size_for(scenario: Scenario, requested: int) -> int:
    """Batches are seeded per block, so a block is a handful, not a hundred.
    A drain is one block of its own: it sends its tasks before it starts."""
    match scenario:
        case BatchScenario():
            return min(requested, 10)
        case WorkerDrainScenario():
            return 1
        case SingleRowScenario() | PublicCallScenario():
            return requested
        case _ as unreachable:
            assert_never(unreachable)


def _control_disagreements(result: RunResult) -> list[str]:
    """Counts a control run has no business disagreeing on.

    When both sides run the same implementation, what the server attributed to
    them must match exactly — statements and affected rows are counted, not
    sampled, and a difference means the two sides are not doing the same work.
    That invalidates every number in the run, including the ones that look
    reasonable.

    Write transactions are held to a bounded environmental allowance rather
    than exact equality, for a stated reason: transaction ids come from a
    server-wide counter, so unattributable activity anywhere on the server
    lands in whichever side's block overlaps it. Routine maintenance is
    disabled in the measurement environment, so the allowance is headroom
    against what cannot be attributed — not tolerance on the operation's own
    commit count, which the per-side lower bound below and the declared
    budgets enforce.

    A public call with tracing on its candidate side is held to the same
    client statement, client row, terminal row and write transaction counts:
    tracing stores the trace carrier in the row that the call writes anyway,
    so it adds no client statement, no client row and no write transaction.
    Nested statements inside PostgreSQL functions are not held to exact
    equality on a public call: ``perennial_owe_notice`` checks outbox depth once
    every 1,024 notices, and workflow start takes a shorter path when the
    caller supplies a trace id.

    A worker drain has no such counts: the claim passes, heartbeats and
    pauses of a worker run on its clocks, so two drains of one release send
    different numbers of statements. Each drain checks its own tasks: it
    fails the run unless every task is terminal and the worker stops clean.
    """
    check_nested = True
    match result.scenario:
        case WorkerDrainScenario():
            return []
        case PublicCallScenario():
            check_nested = False
        case SingleRowScenario() | BatchScenario():
            if 'control' not in result.conditions.comparison:
                return []
        case _ as unreachable:
            assert_never(unreachable)
    baseline, candidate = result.baseline.counts, result.candidate.counts
    operations = result.conditions.observations_per_side
    blocks = -(-operations // result.conditions.block_size)

    pairs: list[tuple[str, int, int]] = [
        (
            'client statements',
            baseline.client_statements,
            candidate.client_statements,
        ),
        (
            'client rows',
            baseline.client_rows,
            candidate.client_rows,
        ),
        (
            'terminal rows',
            baseline.terminal_rows,
            candidate.terminal_rows,
        ),
    ]
    if check_nested:
        pairs.extend(
            (
                (
                    'nested statements',
                    baseline.nested_statements,
                    candidate.nested_statements,
                ),
                (
                    'nested rows',
                    baseline.nested_rows,
                    candidate.nested_rows,
                ),
            )
        )
    disagreements = [
        f'{result.conditions.scenario}: {label} {left} vs {right}'
        for label, left, right in pairs
        if left != right
    ]
    for side, counts in (('baseline', baseline), ('candidate', candidate)):
        if counts.write_transactions < operations:
            disagreements.append(
                f'{result.conditions.scenario}: {side} committed '
                f'{counts.write_transactions} write transactions for '
                f'{operations} operations'
            )
    drift = abs(baseline.write_transactions - candidate.write_transactions)
    if drift > blocks:
        disagreements.append(
            f'{result.conditions.scenario}: write transactions differ by '
            f'{drift}, beyond the {blocks} a background writer could explain'
        )
    return disagreements


if __name__ == '__main__':
    sys.exit(main())
