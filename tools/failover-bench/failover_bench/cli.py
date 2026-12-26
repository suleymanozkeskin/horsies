"""CLI entry point for building, rehearsing, calibrating, running, and analyzing failover runs.

Subcommands:
- ``build``: build the release horsies wheel offline and layer ``horsies-failover-bench:local``.
- ``rehearse``: run 5-minute rehearsals of both short cut and permanent cut (no quiet host needed).
- ``max-search``: find maximum sustainable open-loop rate with synchronous replication on.
- ``run-scenario``: run one failover scenario (short_cut or permanent_cut).
- ``run-suite``: run the full measurement matrix in staged order (first usable result
  written immediately after the 3 x (18 + 25) = 129 min main runs).
- ``analyze``: recompute metrics and Markdown tables from existing run directories.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import subprocess
import sys
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Final

from failover_bench.analyze import analyze_run_dir, format_suite_markdown
from failover_bench.cluster import RunSpec, run_failover_experiment
from failover_bench.types import (
    BENCH_IMAGE,
    DEFAULT_CPU_GENERATOR,
    DEFAULT_CPU_PRIMARY,
    DEFAULT_CPU_STANDBY,
    DEFAULT_CPU_WORKERS,
    DEFAULT_PLAIN_TASK_RATE_RPS,
    EXECUTION_DEADLINE_S,
    FLOOR_PROMOTION_DELAY_S,
    MAIN_PROMOTION_DELAY_S,
    TIER1_BASE_IMAGE,
    CpuLayout,
    RunReport,
    ScenarioKind,
    ScenarioTimings,
    ValidRun,
    WorkloadKind,
    rehearsal_timings,
    standard_timings,
)

BENCH_ROOT: Final[Path] = Path(__file__).resolve().parent.parent
REPO_ROOT: Final[Path] = BENCH_ROOT.parent.parent
FAULT_DOCKER_LOCK: Final[Path] = Path('/srv/horsies/locks/fault-docker.lock')
MAX_SEARCH_STEP_WARMUP_S: Final[float] = 30.0
MAX_SEARCH_STEP_DURATION_S: Final[float] = 120.0
MAX_SEARCH_BASELINE_DURATION_S: Final[float] = 60.0
MAX_SEARCH_MIN_STEP_RATIO: Final[float] = 0.05
MAX_SEARCH_MAX_ITERATIONS: Final[int] = 10
MAX_SEARCH_MAX_RATE_RPS: Final[float] = 2000.0
MAX_SEARCH_COMPLETION_RATIO_FLOOR: Final[float] = 0.95
MAIN_REPEATS: Final[int] = 3


@dataclass(frozen=True, slots=True)
class MaxSearchStep:
    """Outcome of one open-loop rate probe during max-throughput search."""

    rate_rps: float
    passed: bool
    reason: str
    p50_s: float | None
    p99_s: float | None
    p99_limit_s: float
    not_acked: int
    not_executed: int
    valid_generator: bool


@contextmanager
def _docker_stack_lock() -> Generator[None]:
    """Acquire ``/srv/horsies/locks/fault-docker.lock`` when running on the build host."""
    if not FAULT_DOCKER_LOCK.parent.is_dir():
        yield
        return
    with FAULT_DOCKER_LOCK.open('a+', encoding='utf-8') as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def _timestamp_tag() -> str:
    return datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')


def _cpu_layout_from_args(args: argparse.Namespace) -> CpuLayout:
    workers = tuple(w.strip() for w in str(args.cpu_workers).split(';') if w.strip())
    if len(workers) != 4:
        raise SystemExit(f'--cpu-workers must give 4 semicolon-separated cpusets, got {len(workers)}')
    return CpuLayout(
        primary=str(args.cpu_primary),
        standby=str(args.cpu_standby),
        workers=workers,
        generator=str(args.cpu_generator),
    )


def _add_common_cluster_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument('--cpu-primary', default=DEFAULT_CPU_PRIMARY)
    parser.add_argument('--cpu-standby', default=DEFAULT_CPU_STANDBY)
    parser.add_argument('--cpu-workers', default=';'.join(DEFAULT_CPU_WORKERS))
    parser.add_argument('--cpu-generator', default=DEFAULT_CPU_GENERATOR)
    parser.add_argument('--connect-timeout-s', type=int, default=None)
    parser.add_argument('--tcp-user-timeout-s', type=float, default=None)


def _cmd_build(args: argparse.Namespace) -> int:
    """Build the release horsies wheel offline and build ``horsies-failover-bench:local``."""
    base_check = subprocess.run(['docker', 'image', 'inspect', TIER1_BASE_IMAGE], capture_output=True, check=False)
    if base_check.returncode != 0:
        raise SystemExit(
            f'base image {TIER1_BASE_IMAGE} is missing; build faults/tier1/Dockerfile first on the host',
        )
    wheel_dir = BENCH_ROOT / '.build-wheelhouses' / _timestamp_tag()
    wheel_dir.mkdir(parents=True, exist_ok=True)
    if args.wheel is not None:
        wheel_src = Path(args.wheel).resolve()
        if not wheel_src.is_file():
            raise SystemExit(f'wheel not found: {wheel_src}')
        (wheel_dir / wheel_src.name).write_bytes(wheel_src.read_bytes())
    else:
        cmd = [
            'uvx', '--offline', '--python', '3.13', '--from', 'maturin==1.16.0',
            'maturin', 'build', '--release', '--offline',
            '--manifest-path', str(REPO_ROOT / 'clients' / 'python' / 'Cargo.toml'),
            '--out', str(wheel_dir),
        ]
        done = subprocess.run(cmd, cwd=str(REPO_ROOT), check=False)
        if done.returncode != 0:
            raise SystemExit(f'maturin build failed with code {done.returncode}')

    rel_wheel_dir = wheel_dir.relative_to(BENCH_ROOT)
    build_done = subprocess.run(
        [
            'docker', 'build',
            '-f', str(BENCH_ROOT / 'Dockerfile'),
            '--build-arg', f'WHEELHOUSE_REL={rel_wheel_dir}',
            '-t', BENCH_IMAGE,
            str(BENCH_ROOT),
        ],
        cwd=str(REPO_ROOT),
        check=False,
    )
    if build_done.returncode != 0:
        raise SystemExit(f'docker build failed with code {build_done.returncode}')
    print(f'built {BENCH_IMAGE} from {wheel_dir}')
    return 0


def _evaluate_probe_pass(report: RunReport, *, p99_limit_s: float) -> tuple[bool, str]:
    """Judge whether a steady open-loop probe sustained its offered rate. Pure."""
    if not isinstance(report.validity, ValidRun):
        return False, f'generator void: {"; ".join(report.validity.reasons)}'
    d = report.durable
    if d.not_acknowledged_count > 0:
        return False, f'{d.not_acknowledged_count} not acknowledged'
    if d.not_executed_count > 0:
        return False, f'{d.not_executed_count} not executed'
    if d.offered_count == 0:
        return False, '0 offered'
    if d.executed_count / d.offered_count < MAX_SEARCH_COMPLETION_RATIO_FLOOR:
        return False, f'completed ratio {d.executed_count}/{d.offered_count} < {MAX_SEARCH_COMPLETION_RATIO_FLOOR}'
    if d.completion_p99_s is None or d.completion_p99_s > p99_limit_s:
        return False, f'p99 {d.completion_p99_s} s > limit {p99_limit_s:.3f} s'
    if not report.cluster.invariants_ok:
        return False, 'post-run invariants failed'
    return True, 'ok'


def _run_max_search(
    *,
    workload: WorkloadKind,
    out_dir: Path,
    cpu_layout: CpuLayout,
    start_rate: float,
    baseline_rate: float,
    task_rps: float,
    connect_timeout_s: int | None,
    tcp_user_timeout_s: float | None,
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    steps: list[MaxSearchStep] = []

    # Step 0: baseline p50 at low rate to set p99_limit = max(1.0 s, 10 x baseline_p50).
    base_dir = out_dir / f'step-00-baseline-{baseline_rate:g}rps'
    base_report = run_failover_experiment(
        RunSpec(
            run_name=f'{workload.value}-baseline-{baseline_rate:g}rps',
            workload=workload,
            scenario=ScenarioKind.STEADY_PROBE,
            durable_rps=baseline_rate,
            task_rps=task_rps,
            timings=ScenarioTimings(
                pre_cut_s=MAX_SEARCH_BASELINE_DURATION_S,
                promotion_delay_s=0.0,
                rejoin_delay_s=None,
                post_cut_total_s=0.0,
                collection_timeout_s=180.0,
            ),
            cpu_layout=cpu_layout,
            out_dir=base_dir,
            seed=100,
            connect_timeout_s=connect_timeout_s,
            tcp_user_timeout_s=tcp_user_timeout_s,
            measure_warmup_s=15.0,
        ),
    )
    baseline_p50_s = base_report.durable.completion_p50_s or 0.1
    p99_limit_s = max(1.0, 10.0 * baseline_p50_s)
    base_ok, base_reason = _evaluate_probe_pass(base_report, p99_limit_s=p99_limit_s)
    steps.append(
        MaxSearchStep(
            rate_rps=baseline_rate,
            passed=base_ok,
            reason=base_reason,
            p50_s=base_report.durable.completion_p50_s,
            p99_s=base_report.durable.completion_p99_s,
            p99_limit_s=round(p99_limit_s, 3),
            not_acked=base_report.durable.not_acknowledged_count,
            not_executed=base_report.durable.not_executed_count,
            valid_generator=isinstance(base_report.validity, ValidRun),
        ),
    )

    low_pass = baseline_rate if base_ok else 0.0
    high_fail: float | None = None
    probe_rate = max(start_rate, baseline_rate)

    for step_idx in range(1, MAX_SEARCH_MAX_ITERATIONS + 1):
        step_dir = out_dir / f'step-{step_idx:02d}-{probe_rate:.1f}rps'
        report = run_failover_experiment(
            RunSpec(
                run_name=f'{workload.value}-probe-{probe_rate:.1f}rps',
                workload=workload,
                scenario=ScenarioKind.STEADY_PROBE,
                durable_rps=probe_rate,
                task_rps=task_rps,
                timings=ScenarioTimings(
                    pre_cut_s=MAX_SEARCH_STEP_DURATION_S,
                    promotion_delay_s=0.0,
                    rejoin_delay_s=None,
                    post_cut_total_s=0.0,
                    collection_timeout_s=180.0,
                ),
                cpu_layout=cpu_layout,
                out_dir=step_dir,
                seed=100 + step_idx,
                connect_timeout_s=connect_timeout_s,
                tcp_user_timeout_s=tcp_user_timeout_s,
                measure_warmup_s=MAX_SEARCH_STEP_WARMUP_S,
            ),
        )
        passed, reason = _evaluate_probe_pass(report, p99_limit_s=p99_limit_s)
        steps.append(
            MaxSearchStep(
                rate_rps=round(probe_rate, 2),
                passed=passed,
                reason=reason,
                p50_s=report.durable.completion_p50_s,
                p99_s=report.durable.completion_p99_s,
                p99_limit_s=round(p99_limit_s, 3),
                not_acked=report.durable.not_acknowledged_count,
                not_executed=report.durable.not_executed_count,
                valid_generator=isinstance(report.validity, ValidRun),
            ),
        )
        if passed:
            low_pass = max(low_pass, probe_rate)
            if high_fail is None:
                next_rate = min(MAX_SEARCH_MAX_RATE_RPS, probe_rate * 1.5)
                if next_rate <= probe_rate:
                    break
                probe_rate = round(next_rate, 1)
            else:
                if (high_fail - low_pass) / max(low_pass, 1.0) <= MAX_SEARCH_MIN_STEP_RATIO:
                    break
                probe_rate = round((low_pass + high_fail) / 2.0, 1)
        else:
            high_fail = probe_rate if high_fail is None else min(high_fail, probe_rate)
            if low_pass <= 0.0:
                next_rate = round(probe_rate / 2.0, 1)
                if next_rate < 1.0:
                    break
                probe_rate = next_rate
            else:
                if (high_fail - low_pass) / max(low_pass, 1.0) <= MAX_SEARCH_MIN_STEP_RATIO:
                    break
                probe_rate = round((low_pass + high_fail) / 2.0, 1)

    target_50pct = round(low_pass * 0.5, 2)
    summary: dict[str, Any] = {
        'workload': workload.value,
        'baseline_rate_rps': baseline_rate,
        'baseline_p50_s': baseline_p50_s,
        'p99_limit_s': round(p99_limit_s, 3),
        'max_sustainable_rps': round(low_pass, 2),
        'target_50pct_rps': target_50pct,
        'steps': [
            {
                'rate_rps': s.rate_rps,
                'passed': s.passed,
                'reason': s.reason,
                'p50_s': s.p50_s,
                'p99_s': s.p99_s,
                'p99_limit_s': s.p99_limit_s,
                'not_acked': s.not_acked,
                'not_executed': s.not_executed,
                'valid_generator': s.valid_generator,
            }
            for s in steps
        ],
    }
    (out_dir / 'max_search_summary.json').write_text(
        json.dumps(summary, indent=2, sort_keys=True) + '\n',
        encoding='utf-8',
    )
    return summary


def _cmd_max_search(args: argparse.Namespace) -> int:
    workload = WorkloadKind(args.workload)
    cpu_layout = _cpu_layout_from_args(args)
    out_dir = Path(args.out) / f'max-search-{workload.value}-{_timestamp_tag()}'
    with _docker_stack_lock():
        summary = _run_max_search(
            workload=workload,
            out_dir=out_dir,
            cpu_layout=cpu_layout,
            start_rate=args.start_rate,
            baseline_rate=args.baseline_rate,
            task_rps=args.task_rps,
            connect_timeout_s=args.connect_timeout_s,
            tcp_user_timeout_s=args.tcp_user_timeout_s,
        )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def _cmd_rehearse(args: argparse.Namespace) -> int:
    cpu_layout = _cpu_layout_from_args(args)
    session_dir = Path(args.out) / f'rehearsal-{_timestamp_tag()}'
    reports: list[RunReport] = []
    with _docker_stack_lock():
        for idx, scenario in enumerate((ScenarioKind.SHORT_CUT, ScenarioKind.PERMANENT_CUT), start=1):
            run_name = f'rehearse-{scenario.value}'
            report = run_failover_experiment(
                RunSpec(
                    run_name=run_name,
                    workload=WorkloadKind(args.workload),
                    scenario=scenario,
                    durable_rps=args.rate,
                    task_rps=args.task_rps,
                    timings=rehearsal_timings(scenario, promotion_delay_s=args.promotion_delay_s),
                    cpu_layout=cpu_layout,
                    out_dir=session_dir / run_name,
                    seed=200 + idx,
                    connect_timeout_s=args.connect_timeout_s,
                    tcp_user_timeout_s=args.tcp_user_timeout_s,
                ),
            )
            reports.append(report)
    md = format_suite_markdown(reports, title='Failover 5-minute rehearsal')
    (session_dir / 'rehearsal_report.md').write_text(md, encoding='utf-8')
    print(md)
    return 0


def _cmd_run_scenario(args: argparse.Namespace) -> int:
    cpu_layout = _cpu_layout_from_args(args)
    scenario = ScenarioKind(args.scenario)
    workload = WorkloadKind(args.workload)
    timings = standard_timings(
        scenario,
        promotion_delay_s=args.promotion_delay_s,
        collection_timeout_s=args.collection_timeout_s,
    )
    run_name = args.name or f'{workload.value}-{scenario.value}-p{int(args.promotion_delay_s)}s-{_timestamp_tag()}'
    out_dir = Path(args.out) / run_name
    with _docker_stack_lock():
        report = run_failover_experiment(
            RunSpec(
                run_name=run_name,
                workload=workload,
                scenario=scenario,
                durable_rps=args.rate,
                task_rps=args.task_rps,
                timings=timings,
                cpu_layout=cpu_layout,
                out_dir=out_dir,
                seed=args.seed,
                connect_timeout_s=args.connect_timeout_s,
                tcp_user_timeout_s=args.tcp_user_timeout_s,
            ),
        )
    print(format_suite_markdown([report], title=f'Failover run: {run_name}'))
    return 0


def _cmd_run_suite(args: argparse.Namespace) -> int:
    """Run the full quiet-host suite, writing the first usable report right after the 129 min main runs."""
    cpu_layout = _cpu_layout_from_args(args)
    session_dir = Path(args.out) / f'failover-suite-{_timestamp_tag()}'
    session_dir.mkdir(parents=True, exist_ok=True)
    all_reports: list[RunReport] = []

    with _docker_stack_lock():
        if args.seq10_rate is not None:
            rate_seq10 = float(args.seq10_rate)
        else:
            seq_max = _run_max_search(
                workload=WorkloadKind.SEQ_10,
                out_dir=session_dir / 'max-search-seq10',
                cpu_layout=cpu_layout,
                start_rate=50.0,
                baseline_rate=10.0,
                task_rps=args.task_rps,
                connect_timeout_s=args.connect_timeout_s,
                tcp_user_timeout_s=args.tcp_user_timeout_s,
            )
            rate_seq10 = float(seq_max['target_50pct_rps'])
            if rate_seq10 <= 0.0:
                raise SystemExit(f'seq10 max search found no passing rate: {seq_max}')

        # Stage 1 (129 min load): 3 repeats x (short cut 18 min + permanent cut 25 min), promo delay 30 s.
        for rep in range(1, MAIN_REPEATS + 1):
            for scenario in (ScenarioKind.SHORT_CUT, ScenarioKind.PERMANENT_CUT):
                run_name = f'main-r{rep}-seq10-{scenario.value}-p30s'
                report = run_failover_experiment(
                    RunSpec(
                        run_name=run_name,
                        workload=WorkloadKind.SEQ_10,
                        scenario=scenario,
                        durable_rps=rate_seq10,
                        task_rps=args.task_rps,
                        timings=standard_timings(
                            scenario,
                            promotion_delay_s=MAIN_PROMOTION_DELAY_S,
                            collection_timeout_s=args.collection_timeout_s,
                        ),
                        cpu_layout=cpu_layout,
                        out_dir=session_dir / run_name,
                        seed=1000 + rep * 10 + (0 if scenario is ScenarioKind.SHORT_CUT else 1),
                        connect_timeout_s=args.connect_timeout_s,
                        tcp_user_timeout_s=args.tcp_user_timeout_s,
                    ),
                )
                all_reports.append(report)
                # Write running report after every single run so partial results are never lost.
                (session_dir / 'suite_report.md').write_text(
                    format_suite_markdown(all_reports, title='horsies PostgreSQL failover measurement'),
                    encoding='utf-8',
                )

        # Checkpoint the first usable result after the 129-minute main block.
        (session_dir / 'first_usable_report.md').write_text(
            format_suite_markdown(all_reports, title='horsies PostgreSQL failover measurement (main 129 min block)'),
            encoding='utf-8',
        )
        if args.stop_after_main:
            return 0

        # Stage 2 (43 min load): floor runs with 0 s promotion delay.
        for scenario in (ScenarioKind.SHORT_CUT, ScenarioKind.PERMANENT_CUT):
            run_name = f'floor-seq10-{scenario.value}-p0s'
            report = run_failover_experiment(
                RunSpec(
                    run_name=run_name,
                    workload=WorkloadKind.SEQ_10,
                    scenario=scenario,
                    durable_rps=rate_seq10,
                    task_rps=args.task_rps,
                    timings=standard_timings(
                        scenario,
                        promotion_delay_s=FLOOR_PROMOTION_DELAY_S,
                        collection_timeout_s=args.collection_timeout_s,
                    ),
                    cpu_layout=cpu_layout,
                    out_dir=session_dir / run_name,
                    seed=2000 + (0 if scenario is ScenarioKind.SHORT_CUT else 1),
                    connect_timeout_s=args.connect_timeout_s,
                    tcp_user_timeout_s=args.tcp_user_timeout_s,
                ),
            )
            all_reports.append(report)
            (session_dir / 'suite_report.md').write_text(
                format_suite_markdown(all_reports, title='horsies PostgreSQL failover measurement'),
                encoding='utf-8',
            )

        # Stage 3 (43 min load + max search if rate not given): parallel 8x3 sub-workflows, 30 s promo delay.
        if args.par8x3_rate is not None:
            rate_par8x3 = float(args.par8x3_rate)
        else:
            par_max = _run_max_search(
                workload=WorkloadKind.PAR_8X3,
                out_dir=session_dir / 'max-search-par8x3',
                cpu_layout=cpu_layout,
                start_rate=15.0,
                baseline_rate=5.0,
                task_rps=args.task_rps,
                connect_timeout_s=args.connect_timeout_s,
                tcp_user_timeout_s=args.tcp_user_timeout_s,
            )
            rate_par8x3 = float(par_max['target_50pct_rps'])
            if rate_par8x3 <= 0.0:
                raise SystemExit(f'par8x3 max search found no passing rate: {par_max}')

        for scenario in (ScenarioKind.SHORT_CUT, ScenarioKind.PERMANENT_CUT):
            run_name = f'parallel-par8x3-{scenario.value}-p30s'
            report = run_failover_experiment(
                RunSpec(
                    run_name=run_name,
                    workload=WorkloadKind.PAR_8X3,
                    scenario=scenario,
                    durable_rps=rate_par8x3,
                    task_rps=args.task_rps,
                    timings=standard_timings(
                        scenario,
                        promotion_delay_s=MAIN_PROMOTION_DELAY_S,
                        collection_timeout_s=args.collection_timeout_s,
                    ),
                    cpu_layout=cpu_layout,
                    out_dir=session_dir / run_name,
                    seed=3000 + (0 if scenario is ScenarioKind.SHORT_CUT else 1),
                    connect_timeout_s=args.connect_timeout_s,
                    tcp_user_timeout_s=args.tcp_user_timeout_s,
                ),
            )
            all_reports.append(report)
            (session_dir / 'suite_report.md').write_text(
                format_suite_markdown(all_reports, title='horsies PostgreSQL failover measurement'),
                encoding='utf-8',
            )

    print(f'suite complete: {session_dir / "suite_report.md"}')
    return 0


def _cmd_analyze(args: argparse.Namespace) -> int:
    paths = [Path(p) for p in args.dirs]
    reports = [analyze_run_dir(p) for p in paths]
    md = format_suite_markdown(reports, title=args.title)
    if args.out_md is not None:
        Path(args.out_md).write_text(md, encoding='utf-8')
    print(md)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='horsies PostgreSQL silent-cut failover measurement harness.')
    sub = parser.add_subparsers(dest='cmd', required=True)

    p_build = sub.add_parser('build', help='Build release wheel offline and layer the benchmark container image.')
    p_build.add_argument('--wheel', default=None, help='Existing horsies-*.whl to install instead of running maturin.')

    p_reh = sub.add_parser('rehearse', help='Run 5-minute rehearsals of short_cut and permanent_cut.')
    p_reh.add_argument('--out', required=True)
    p_reh.add_argument('--workload', choices=[w.value for w in WorkloadKind], default=WorkloadKind.SEQ_10.value)
    p_reh.add_argument('--rate', type=float, default=15.0)
    p_reh.add_argument('--task-rps', type=float, default=DEFAULT_PLAIN_TASK_RATE_RPS)
    p_reh.add_argument('--promotion-delay-s', type=float, default=MAIN_PROMOTION_DELAY_S)
    _add_common_cluster_args(p_reh)

    p_max = sub.add_parser('max-search', help='Search maximum sustainable open-loop rate with sync replication on.')
    p_max.add_argument('--out', required=True)
    p_max.add_argument('--workload', choices=[w.value for w in WorkloadKind], default=WorkloadKind.SEQ_10.value)
    p_max.add_argument('--start-rate', type=float, default=50.0)
    p_max.add_argument('--baseline-rate', type=float, default=10.0)
    p_max.add_argument('--task-rps', type=float, default=DEFAULT_PLAIN_TASK_RATE_RPS)
    _add_common_cluster_args(p_max)

    p_one = sub.add_parser('run-scenario', help='Run one failover scenario.')
    p_one.add_argument('--out', required=True)
    p_one.add_argument('--name', default=None)
    p_one.add_argument('--workload', choices=[w.value for w in WorkloadKind], default=WorkloadKind.SEQ_10.value)
    p_one.add_argument('--scenario', choices=[ScenarioKind.SHORT_CUT.value, ScenarioKind.PERMANENT_CUT.value], required=True)
    p_one.add_argument('--rate', type=float, required=True)
    p_one.add_argument('--task-rps', type=float, default=DEFAULT_PLAIN_TASK_RATE_RPS)
    p_one.add_argument('--promotion-delay-s', type=float, default=MAIN_PROMOTION_DELAY_S)
    p_one.add_argument('--collection-timeout-s', type=float, default=EXECUTION_DEADLINE_S)
    p_one.add_argument('--seed', type=int, default=42)
    _add_common_cluster_args(p_one)

    p_suite = sub.add_parser('run-suite', help='Run the full quiet-host failover measurement suite.')
    p_suite.add_argument('--out', required=True)
    p_suite.add_argument('--seq10-rate', type=float, default=None, help='Skip seq10 max-search and use this 50%% rate.')
    p_suite.add_argument('--par8x3-rate', type=float, default=None, help='Skip par8x3 max-search and use this 50%% rate.')
    p_suite.add_argument('--task-rps', type=float, default=DEFAULT_PLAIN_TASK_RATE_RPS)
    p_suite.add_argument('--collection-timeout-s', type=float, default=EXECUTION_DEADLINE_S)
    p_suite.add_argument('--stop-after-main', action='store_true')
    _add_common_cluster_args(p_suite)

    p_ana = sub.add_parser('analyze', help='Re-analyze one or more finished run directories.')
    p_ana.add_argument('dirs', nargs='+')
    p_ana.add_argument('--title', default='horsies PostgreSQL failover measurement')
    p_ana.add_argument('--out-md', default=None)

    args = parser.parse_args(argv)
    dispatch = {
        'build': _cmd_build,
        'rehearse': _cmd_rehearse,
        'max-search': _cmd_max_search,
        'run-scenario': _cmd_run_scenario,
        'run-suite': _cmd_run_suite,
        'analyze': _cmd_analyze,
    }
    return dispatch[args.cmd](args)


if __name__ == '__main__':
    sys.exit(main())
