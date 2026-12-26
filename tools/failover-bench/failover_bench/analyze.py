"""Pure metric computation and Markdown report formatting for failover measurements.

Computes the four published benchmark numbers from generator attempt logs and database
outcomes:
1. Accepting again after (t_accept): time from cut to start of first 30 s with no failed
   submission attempt.
2. Not acknowledged: requests not accepted within 60 s of their scheduled time.
3. Not executed: requests, acknowledged or not, with no completed result within 30 min of
   their scheduled time.
4. Completion p99: end of run minus scheduled time across all executed requests.
"""

from __future__ import annotations

import csv
import json
import math
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from failover_bench.types import (
    ACCEPT_CLEAN_WINDOW_S,
    CLIENT_ACK_DEADLINE_S,
    EXECUTION_DEADLINE_S,
    GENERATOR_MAX_CPU_PERCENT,
    GENERATOR_MAX_P99_SEND_LAG_MS,
    AcceptRecovery,
    AttemptOutcomeKind,
    AttemptRecord,
    ClusterPostFailoverFacts,
    DbRunOutcome,
    GeneratorCpuSample,
    NeverRecovered,
    PerSecondPoint,
    RecoveredAt,
    RunReport,
    RunValidity,
    ScenarioKind,
    StreamKind,
    StreamMetrics,
    ValidRun,
    VoidRun,
    WorkloadKind,
)


@dataclass(slots=True)
class _RequestSummary:
    """Aggregated state of one offered request across its 1..3 submission attempts."""

    req_id: str
    scheduled_wall: float
    scheduled_mono: float
    send_lag_ms: float
    accepted_mono: float | None = None
    run_uuid: str = ''


def percentile(values: Sequence[float], pct: float) -> float | None:
    """Compute the nearest-rank percentile ``pct`` in ``[0, 100]``. Pure."""
    if not values:
        return None
    if pct <= 0.0:
        return min(values)
    if pct >= 100.0:
        return max(values)
    ordered = sorted(values)
    rank = max(1, math.ceil((pct / 100.0) * len(ordered)))
    return ordered[rank - 1]


def compute_accepting_again(
    attempts: Sequence[AttemptRecord],
    *,
    t_cut_mono: float | None,
    t_load_end_mono: float,
    clean_window_s: float = ACCEPT_CLEAN_WINDOW_S,
    use_end_time: bool = False,
) -> AcceptRecovery:
    """Find the earliest ``t >= t_cut_mono`` with 0 failed attempts in ``[t, t + clean_window_s)``
    and at least one accepted attempt inside that window. Pure."""
    if t_cut_mono is None:
        return NeverRecovered(reason='no cut timestamp in run metadata')
    if t_load_end_mono < t_cut_mono + clean_window_s:
        return NeverRecovered(reason='load ended before a 30 s window could pass after cut')

    failed_times: list[float] = []
    accepted_times: list[float] = []
    for rec in attempts:
        ts = rec.ended_mono if use_end_time else rec.started_mono
        if ts < t_cut_mono:
            continue
        if rec.outcome is AttemptOutcomeKind.ACCEPTED:
            accepted_times.append(ts)
        else:
            failed_times.append(ts)

    if not accepted_times:
        return NeverRecovered(reason='no accepted submission attempt after cut')

    failed_times.sort()
    accepted_times.sort()

    # The clean window must start at an actual accepted attempt `t_acc >= t_cut_mono`
    # so a silent blackout gap with no completions cannot falsely count as recovered.
    # Scan accepted timestamps against failed timestamps with two pointers in O(N log N).
    fail_idx = 0
    n_fail = len(failed_times)
    for start in accepted_times:
        window_end = start + clean_window_s
        if window_end > t_load_end_mono + 1e-6:
            break
        while fail_idx < n_fail and failed_times[fail_idx] < start:
            fail_idx += 1
        has_failure_in_window = fail_idx < n_fail and failed_times[fail_idx] <= window_end
        if not has_failure_in_window:
            return RecoveredAt(
                seconds_after_cut=round(max(0.0, start - t_cut_mono), 3),
                window_start_mono=start,
            )

    return NeverRecovered(reason='no 30 s failure-free window with accepted attempts after cut')


def _aggregate_requests(attempts: Sequence[AttemptRecord]) -> dict[str, _RequestSummary]:
    """Collapse per-attempt rows into one summary per ``req_id``. Pure."""
    by_req: dict[str, _RequestSummary] = {}
    for rec in attempts:
        entry = by_req.get(rec.req_id)
        if entry is None:
            entry = _RequestSummary(
                req_id=rec.req_id,
                scheduled_wall=rec.scheduled_wall,
                scheduled_mono=rec.scheduled_mono,
                send_lag_ms=rec.send_lag_ms if rec.attempt == 1 else 0.0,
            )
            by_req[rec.req_id] = entry
        elif rec.attempt == 1:
            entry.send_lag_ms = rec.send_lag_ms
        if rec.run_uuid:
            entry.run_uuid = rec.run_uuid
        if rec.outcome is AttemptOutcomeKind.ACCEPTED and entry.accepted_mono is None:
            entry.accepted_mono = rec.ended_mono
    return by_req


def _build_per_second_series(
    *,
    requests: dict[str, _RequestSummary],
    attempts: Sequence[AttemptRecord],
    db_outcomes: dict[str, DbRunOutcome],
    t_start_mono: float,
    t_start_wall: float,
) -> tuple[PerSecondPoint, ...]:
    """Compute per-second offered, accepted, completed, failed attempts, and backlog. Pure."""
    offered_sec: dict[int, int] = defaultdict(int)
    accepted_sec: dict[int, int] = defaultdict(int)
    completed_sec: dict[int, int] = defaultdict(int)
    failed_sec: dict[int, int] = defaultdict(int)
    max_sec = 0

    for req in requests.values():
        s_off = max(0, int(req.scheduled_mono - t_start_mono))
        offered_sec[s_off] += 1
        max_sec = max(max_sec, s_off)
        if req.accepted_mono is not None and (req.accepted_mono - req.scheduled_mono) <= CLIENT_ACK_DEADLINE_S:
            s_acc = max(0, int(req.accepted_mono - t_start_mono))
            accepted_sec[s_acc] += 1
            max_sec = max(max_sec, s_acc)
        if req.run_uuid:
            db_row = db_outcomes.get(req.run_uuid)
            if db_row is not None and db_row.completed and db_row.ended_at_epoch is not None:
                s_comp = max(0, int(db_row.ended_at_epoch - t_start_wall))
                completed_sec[s_comp] += 1
                max_sec = max(max_sec, s_comp)

    for rec in attempts:
        if rec.outcome is not AttemptOutcomeKind.ACCEPTED:
            s_fail = max(0, int(rec.started_mono - t_start_mono))
            failed_sec[s_fail] += 1
            max_sec = max(max_sec, s_fail)

    if not requests and not attempts:
        return ()

    points: list[PerSecondPoint] = []
    cum_offered = 0
    cum_accepted = 0
    cum_completed = 0
    for sec in range(max_sec + 1):
        off = offered_sec.get(sec, 0)
        acc = accepted_sec.get(sec, 0)
        comp = completed_sec.get(sec, 0)
        fail = failed_sec.get(sec, 0)
        cum_offered += off
        cum_accepted += acc
        cum_completed += comp
        points.append(
            PerSecondPoint(
                second=sec,
                offered=off,
                accepted=acc,
                completed=comp,
                failed_attempts=fail,
                accepted_backlog=max(0, cum_accepted - cum_completed),
                offered_backlog=max(0, cum_offered - cum_completed),
            ),
        )
    return tuple(points)


def analyze_stream(
    *,
    stream: StreamKind,
    attempts: Sequence[AttemptRecord],
    db_outcomes: dict[str, DbRunOutcome],
    t_start_mono: float,
    t_start_wall: float,
    t_load_end_mono: float,
    t_cut_mono: float | None,
    t_promote_end_mono: float | None,
    ack_deadline_s: float = CLIENT_ACK_DEADLINE_S,
    exec_deadline_s: float = EXECUTION_DEADLINE_S,
    measure_from_mono: float | None = None,
) -> StreamMetrics:
    """Compute all benchmark metrics for one stream (``durable`` or ``task``). Pure."""
    stream_attempts = [a for a in attempts if a.stream is stream]
    requests = _aggregate_requests(stream_attempts)

    offered_count = len(requests)
    acknowledged_count = 0
    executed_count = 0
    missing_acked = 0
    completion_latencies_s: list[float] = []
    send_lags_ms: list[float] = []

    for req in requests.values():
        send_lags_ms.append(req.send_lag_ms)
        acked = req.accepted_mono is not None and (req.accepted_mono - req.scheduled_mono) <= ack_deadline_s
        if acked:
            acknowledged_count += 1
        db_row = db_outcomes.get(req.run_uuid) if req.run_uuid else None
        if acked and db_row is None:
            missing_acked += 1
        if db_row is not None and db_row.completed and db_row.ended_at_epoch is not None:
            latency_s = max(0.0, db_row.ended_at_epoch - req.scheduled_wall)
            if latency_s <= exec_deadline_s:
                executed_count += 1
                if measure_from_mono is None or req.scheduled_mono >= measure_from_mono:
                    completion_latencies_s.append(latency_s)

    not_acked = offered_count - acknowledged_count
    not_executed = offered_count - executed_count
    not_acked_pct = (100.0 * not_acked / offered_count) if offered_count > 0 else 0.0
    not_executed_pct = (100.0 * not_executed / offered_count) if offered_count > 0 else 0.0

    rec_start = compute_accepting_again(
        stream_attempts,
        t_cut_mono=t_cut_mono,
        t_load_end_mono=t_load_end_mono,
        use_end_time=False,
    )
    rec_end = compute_accepting_again(
        stream_attempts,
        t_cut_mono=t_cut_mono,
        t_load_end_mono=t_load_end_mono,
        use_end_time=True,
    )
    horsies_share_s: float | None = None
    if isinstance(rec_start, RecoveredAt) and t_cut_mono is not None and t_promote_end_mono is not None:
        promo_from_cut = t_promote_end_mono - t_cut_mono
        horsies_share_s = round(rec_start.seconds_after_cut - promo_from_cut, 3)

    p99_lag = percentile(send_lags_ms, 99.0)
    per_second = _build_per_second_series(
        requests=requests,
        attempts=stream_attempts,
        db_outcomes=db_outcomes,
        t_start_mono=t_start_mono,
        t_start_wall=t_start_wall,
    )

    return StreamMetrics(
        stream=stream,
        offered_count=offered_count,
        acknowledged_count=acknowledged_count,
        not_acknowledged_count=not_acked,
        not_acknowledged_pct=round(not_acked_pct, 4),
        executed_count=executed_count,
        not_executed_count=not_executed,
        not_executed_pct=round(not_executed_pct, 4),
        acknowledged_missing_after_failover=missing_acked,
        accepting_again_by_start=rec_start,
        accepting_again_by_end=rec_end,
        horsies_share_s=horsies_share_s,
        completion_p50_s=_round_opt(percentile(completion_latencies_s, 50.0)),
        completion_p90_s=_round_opt(percentile(completion_latencies_s, 90.0)),
        completion_p95_s=_round_opt(percentile(completion_latencies_s, 95.0)),
        completion_p99_s=_round_opt(percentile(completion_latencies_s, 99.0)),
        completion_max_s=_round_opt(max(completion_latencies_s) if completion_latencies_s else None),
        p99_send_lag_ms=round(p99_lag, 3) if p99_lag is not None else 0.0,
        per_second=per_second,
    )


def evaluate_validity(
    *,
    durable_p99_lag_ms: float,
    task_p99_lag_ms: float,
    cpu_samples: Sequence[GeneratorCpuSample],
) -> RunValidity:
    """Apply the published benchmark generator validity rule (<=100 ms lag, <=80% CPU). Pure."""
    p99_lag_ms = max(durable_p99_lag_ms, task_p99_lag_ms)
    max_cpu_pct = max((s.process_cpu_pct for s in cpu_samples), default=0.0)
    reasons: list[str] = []
    if p99_lag_ms > GENERATOR_MAX_P99_SEND_LAG_MS:
        reasons.append(
            f'generator p99 send lag {p99_lag_ms:.2f} ms > {GENERATOR_MAX_P99_SEND_LAG_MS:.0f} ms',
        )
    if max_cpu_pct > GENERATOR_MAX_CPU_PERCENT:
        reasons.append(
            f'generator peak CPU {max_cpu_pct:.1f}% > {GENERATOR_MAX_CPU_PERCENT:.0f}%',
        )
    if reasons:
        return VoidRun(p99_send_lag_ms=round(p99_lag_ms, 3), max_cpu_pct=round(max_cpu_pct, 2), reasons=tuple(reasons))
    return ValidRun(p99_send_lag_ms=round(p99_lag_ms, 3), max_cpu_pct=round(max_cpu_pct, 2))


def _round_opt(value: float | None) -> float | None:
    return round(value, 4) if value is not None else None


def load_attempts(path: Path) -> list[AttemptRecord]:
    """Read ``attempts.jsonl`` into typed ``AttemptRecord`` instances."""
    records: list[AttemptRecord] = []
    if not path.exists():
        return records
    with path.open('r', encoding='utf-8') as fh:
        for line in fh:
            stripped = line.strip()
            if not stripped:
                continue
            row = json.loads(stripped)
            records.append(
                AttemptRecord(
                    stream=StreamKind(row['stream']),
                    req_id=str(row['req_id']),
                    attempt=int(row['attempt']),
                    scheduled_wall=float(row['scheduled_wall']),
                    scheduled_mono=float(row['scheduled_mono']),
                    started_mono=float(row['started_mono']),
                    ended_mono=float(row['ended_mono']),
                    send_lag_ms=float(row['send_lag_ms']),
                    outcome=AttemptOutcomeKind(row['outcome']),
                    reason_code=str(row.get('reason_code', '')),
                    run_uuid=str(row.get('run_uuid', '')),
                ),
            )
    return records


def load_cpu_samples(path: Path) -> list[GeneratorCpuSample]:
    """Read ``cpu_samples.jsonl`` into typed ``GeneratorCpuSample`` instances."""
    samples: list[GeneratorCpuSample] = []
    if not path.exists():
        return samples
    with path.open('r', encoding='utf-8') as fh:
        for line in fh:
            stripped = line.strip()
            if not stripped:
                continue
            row = json.loads(stripped)
            samples.append(
                GeneratorCpuSample(
                    ts_mono=float(row['ts_mono']),
                    process_cpu_pct=float(row['process_cpu_pct']),
                    main_thread_cpu_pct=float(row['main_thread_cpu_pct']),
                    inflight_requests=int(row['inflight_requests']),
                ),
            )
    return samples


def load_db_outcomes(path: Path) -> tuple[dict[str, DbRunOutcome], dict[str, DbRunOutcome]]:
    """Read ``db_outcomes.json`` into ``(durable_by_uuid, task_by_uuid)``."""
    raw = json.loads(path.read_text(encoding='utf-8'))

    def _parse(items: list[dict[str, Any]]) -> dict[str, DbRunOutcome]:
        out: dict[str, DbRunOutcome] = {}
        for item in items:
            uid = str(item['run_uuid'])
            out[uid] = DbRunOutcome(
                run_uuid=uid,
                completed=bool(item['completed']),
                state_label=str(item['state_label']),
                started_at_epoch=float(item['started_at_epoch']) if item.get('started_at_epoch') is not None else None,
                ended_at_epoch=float(item['ended_at_epoch']) if item.get('ended_at_epoch') is not None else None,
            )
        return out

    return _parse(raw.get('durable', [])), _parse(raw.get('task', []))


def analyze_run_dir(run_dir: Path, *, measure_warmup_s: float = 0.0) -> RunReport:
    """Analyze a finished run directory and write ``summary.json``, ``per_second_*.csv``, and ``report.md``."""
    meta = json.loads((run_dir / 'meta.json').read_text(encoding='utf-8'))
    gen_meta = json.loads((run_dir / 'generator_meta.json').read_text(encoding='utf-8'))
    attempts = load_attempts(run_dir / 'attempts.jsonl')
    cpu_samples = load_cpu_samples(run_dir / 'cpu_samples.jsonl')
    durable_db, task_db = load_db_outcomes(run_dir / 'db_outcomes.json')

    t_start_mono = float(gen_meta['t_start_mono'])
    t_start_wall = float(gen_meta['t_start_wall'])
    t_load_end_mono = float(gen_meta['t_offers_done_mono'])
    t_cut_mono = float(meta['t_cut_mono']) if meta.get('t_cut_mono') is not None else None
    t_promote_end_mono = float(meta['t_promote_end_mono']) if meta.get('t_promote_end_mono') is not None else None
    measure_from_mono = (t_start_mono + measure_warmup_s) if measure_warmup_s > 0.0 else None

    durable_metrics = analyze_stream(
        stream=StreamKind.DURABLE,
        attempts=attempts,
        db_outcomes=durable_db,
        t_start_mono=t_start_mono,
        t_start_wall=t_start_wall,
        t_load_end_mono=t_load_end_mono,
        t_cut_mono=t_cut_mono,
        t_promote_end_mono=t_promote_end_mono,
        measure_from_mono=measure_from_mono,
    )
    task_metrics = analyze_stream(
        stream=StreamKind.TASK,
        attempts=attempts,
        db_outcomes=task_db,
        t_start_mono=t_start_mono,
        t_start_wall=t_start_wall,
        t_load_end_mono=t_load_end_mono,
        t_cut_mono=t_cut_mono,
        t_promote_end_mono=t_promote_end_mono,
        measure_from_mono=measure_from_mono,
    )
    validity = evaluate_validity(
        durable_p99_lag_ms=durable_metrics.p99_send_lag_ms,
        task_p99_lag_ms=task_metrics.p99_send_lag_ms,
        cpu_samples=cpu_samples,
    )

    restarts_raw = meta.get('worker_restarts_by_service', {})
    restarts_tuple = tuple(sorted((str(k), int(v)) for k, v in restarts_raw.items()))
    db_facts = meta.get('db_facts', {})
    promo_dur = (
        round(t_promote_end_mono - t_cut_mono, 3)
        if (t_cut_mono is not None and t_promote_end_mono is not None)
        else None
    )
    rejoin_s = (
        round(float(meta['t_standby_rejoined_mono']) - t_cut_mono, 3)
        if (t_cut_mono is not None and meta.get('t_standby_rejoined_mono') is not None)
        else None
    )
    cluster = ClusterPostFailoverFacts(
        pre_timeline=int(meta.get('pre_timeline', 0)),
        post_timeline=int(meta.get('post_timeline', 0)),
        promotion_duration_s=promo_dur,
        standby_rejoined_after_cut_s=rejoin_s,
        worker_restarts_total=sum(v for _, v in restarts_tuple),
        worker_restarts_by_service=restarts_tuple,
        workflow_steps_ran_more_than_once=int(db_facts.get('workflow_steps_retried', 0)),
        workflow_step_superseded_attempts=int(db_facts.get('workflow_step_superseded_attempts', 0)),
        plain_tasks_ran_more_than_once=int(db_facts.get('plain_tasks_retried', 0)),
        plain_task_superseded_attempts=int(db_facts.get('plain_task_superseded_attempts', 0)),
        drain_releases=int(db_facts.get('drain_releases', 0)),
        quarantined_workflows=int(db_facts.get('quarantined_workflows', 0)),
        failed_workflows=int(db_facts.get('failed_workflows', 0)),
        invariants_ok=bool(meta.get('invariants_ok', False)),
        invariant_violations=tuple(str(v) for v in meta.get('invariant_violations', [])),
    )

    report = RunReport(
        run_name=str(meta['run_name']),
        workload=WorkloadKind(meta['workload']),
        scenario=ScenarioKind(meta['scenario']),
        offered_durable_rps=float(meta['durable_rps']),
        offered_task_rps=float(meta['task_rps']),
        promotion_delay_s=float(meta['promotion_delay_s']),
        validity=validity,
        durable=durable_metrics,
        task=task_metrics,
        cluster=cluster,
    )
    _write_outputs(run_dir, report)
    return report


def _format_recovery(rec: AcceptRecovery) -> str:
    match rec:
        case RecoveredAt(seconds_after_cut=s):
            return f'{s:.2f} s'
        case NeverRecovered(reason=reason):
            return f'never ({reason})'


def _recovery_json(rec: AcceptRecovery) -> dict[str, Any]:
    match rec:
        case RecoveredAt(seconds_after_cut=s, window_start_mono=w):
            return {'recovered': True, 'seconds_after_cut': s, 'window_start_mono': round(w, 6)}
        case NeverRecovered(reason=reason):
            return {'recovered': False, 'reason': reason}


def _stream_json(m: StreamMetrics) -> dict[str, Any]:
    return {
        'stream': m.stream.value,
        'offered_count': m.offered_count,
        'acknowledged_count': m.acknowledged_count,
        'not_acknowledged_count': m.not_acknowledged_count,
        'not_acknowledged_pct': m.not_acknowledged_pct,
        'executed_count': m.executed_count,
        'not_executed_count': m.not_executed_count,
        'not_executed_pct': m.not_executed_pct,
        'acknowledged_missing_after_failover': m.acknowledged_missing_after_failover,
        'accepting_again_by_start': _recovery_json(m.accepting_again_by_start),
        'accepting_again_by_end': _recovery_json(m.accepting_again_by_end),
        'horsies_share_s': m.horsies_share_s,
        'completion_p50_s': m.completion_p50_s,
        'completion_p90_s': m.completion_p90_s,
        'completion_p95_s': m.completion_p95_s,
        'completion_p99_s': m.completion_p99_s,
        'completion_max_s': m.completion_max_s,
        'p99_send_lag_ms': m.p99_send_lag_ms,
    }


def report_to_dict(report: RunReport) -> dict[str, Any]:
    """Serialize a ``RunReport`` to a JSON-ready dictionary. Pure."""
    match report.validity:
        case ValidRun(p99_send_lag_ms=lag, max_cpu_pct=cpu):
            validity_dict: dict[str, Any] = {'valid': True, 'p99_send_lag_ms': lag, 'max_cpu_pct': cpu}
        case VoidRun(p99_send_lag_ms=lag, max_cpu_pct=cpu, reasons=reasons):
            validity_dict = {
                'valid': False,
                'p99_send_lag_ms': lag,
                'max_cpu_pct': cpu,
                'reasons': list(reasons),
            }
    return {
        'run_name': report.run_name,
        'workload': report.workload.value,
        'scenario': report.scenario.value,
        'offered_durable_rps': report.offered_durable_rps,
        'offered_task_rps': report.offered_task_rps,
        'promotion_delay_s': report.promotion_delay_s,
        'validity': validity_dict,
        'durable': _stream_json(report.durable),
        'task': _stream_json(report.task),
        'cluster': {
            'pre_timeline': report.cluster.pre_timeline,
            'post_timeline': report.cluster.post_timeline,
            'promotion_duration_s': report.cluster.promotion_duration_s,
            'standby_rejoined_after_cut_s': report.cluster.standby_rejoined_after_cut_s,
            'worker_restarts_total': report.cluster.worker_restarts_total,
            'worker_restarts_by_service': dict(report.cluster.worker_restarts_by_service),
            'workflow_steps_ran_more_than_once': report.cluster.workflow_steps_ran_more_than_once,
            'workflow_step_superseded_attempts': report.cluster.workflow_step_superseded_attempts,
            'plain_tasks_ran_more_than_once': report.cluster.plain_tasks_ran_more_than_once,
            'plain_task_superseded_attempts': report.cluster.plain_task_superseded_attempts,
            'drain_releases': report.cluster.drain_releases,
            'quarantined_workflows': report.cluster.quarantined_workflows,
            'failed_workflows': report.cluster.failed_workflows,
            'invariants_ok': report.cluster.invariants_ok,
            'invariant_violations': list(report.cluster.invariant_violations),
        },
    }


def format_run_markdown(report: RunReport) -> str:
    """Format one ``RunReport`` as a concise Markdown table. Pure."""
    d = report.durable
    t = report.task
    c = report.cluster
    match report.validity:
        case ValidRun(p99_send_lag_ms=lag, max_cpu_pct=cpu):
            validity_line = f'VALID (p99 send lag {lag:.2f} ms, peak CPU {cpu:.1f}%)'
        case VoidRun(reasons=reasons):
            validity_line = f'VOID ({"; ".join(reasons)})'

    promo_str = f'{c.promotion_duration_s:.2f} s' if c.promotion_duration_s is not None else 'n/a'
    share_str = f'{d.horsies_share_s:.2f} s' if d.horsies_share_s is not None else 'n/a'
    p99_d = f'{d.completion_p99_s:.3f} s' if d.completion_p99_s is not None else 'n/a'
    p50_d = f'{d.completion_p50_s:.3f} s' if d.completion_p50_s is not None else 'n/a'
    p99_t = f'{t.completion_p99_s:.3f} s' if t.completion_p99_s is not None else 'n/a'

    lines = [
        f'## Run: `{report.run_name}`',
        '',
        f'- Workload: `{report.workload.value}` at {report.offered_durable_rps:.2f} runs/s '
        f'(plain tasks: {report.offered_task_rps:.2f}/s)',
        f'- Scenario: `{report.scenario.value}`, promotion delay {report.promotion_delay_s:.0f} s',
        f'- Generator check: {validity_line}',
        f'- Timeline: {c.pre_timeline} -> {c.post_timeline}; promotion ended at {promo_str} after cut; '
        f'invariants_ok={c.invariants_ok}',
        '',
        '| Metric | Durable stream | Plain task stream |',
        '|---|---:|---:|',
        f'| Offered | {d.offered_count} | {t.offered_count} |',
        f'| Accepting again after (t_accept, by start) | {_format_recovery(d.accepting_again_by_start)} | {_format_recovery(t.accepting_again_by_start)} |',
        f'| Accepting again after (by end) | {_format_recovery(d.accepting_again_by_end)} | {_format_recovery(t.accepting_again_by_end)} |',
        f'| Share of horsies (t_accept - promotion) | {share_str} | — |',
        f'| Not acknowledged (>60 s) | {d.not_acknowledged_count} ({d.not_acknowledged_pct:.2f}%) | {t.not_acknowledged_count} ({t.not_acknowledged_pct:.2f}%) |',
        f'| Not executed (>30 min) | {d.not_executed_count} ({d.not_executed_pct:.2f}%) | {t.not_executed_count} ({t.not_executed_pct:.2f}%) |',
        f'| Completion p50 / p99 | {p50_d} / {p99_d} | {p99_t} (p99) |',
        f'| Acknowledged missing after failover | {d.acknowledged_missing_after_failover} | {t.acknowledged_missing_after_failover} |',
        '',
        f'- Worker restarts: {c.worker_restarts_total} ({dict(c.worker_restarts_by_service)})',
        f'- Steps run more than once: {c.workflow_steps_ran_more_than_once} '
        f'(superseded attempts: {c.workflow_step_superseded_attempts}); '
        f'plain tasks retried: {c.plain_tasks_ran_more_than_once}; drain releases: {c.drain_releases}',
        f'- Quarantined workflows: {c.quarantined_workflows}; failed workflows: {c.failed_workflows}',
    ]
    if c.standby_rejoined_after_cut_s is not None:
        lines.append(f'- Old primary rebuilt as synchronous standby at +{c.standby_rejoined_after_cut_s:.2f} s after cut')
    if c.invariant_violations:
        lines.append(f'- Invariant violations: {"; ".join(c.invariant_violations)}')
    lines.append('')
    return '\n'.join(lines)


def format_suite_markdown(reports: Sequence[RunReport], *, title: str) -> str:
    """Format a multi-run summary table plus per-run detail sections. Pure."""
    lines = [
        f'# {title}',
        '',
        '| Run | Workload | Scenario | Promo delay | Rate (wf/s) | Valid | t_accept | Promo | horsies share | Not acked | Not exec | p99 | Missing acked | Restarts | Steps >1x | Invariants |',
        '|---|---|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|',
    ]
    for r in reports:
        d = r.durable
        c = r.cluster
        valid_cell = 'yes' if isinstance(r.validity, ValidRun) else 'VOID'
        t_acc = _format_recovery(d.accepting_again_by_start)
        promo = f'{c.promotion_duration_s:.1f} s' if c.promotion_duration_s is not None else 'n/a'
        share = f'{d.horsies_share_s:.1f} s' if d.horsies_share_s is not None else 'n/a'
        p99 = f'{d.completion_p99_s:.2f} s' if d.completion_p99_s is not None else 'n/a'
        inv = 'ok' if c.invariants_ok else 'FAIL'
        lines.append(
            f'| `{r.run_name}` | `{r.workload.value}` | `{r.scenario.value}` | {r.promotion_delay_s:.0f} s '
            f'| {r.offered_durable_rps:.1f} | {valid_cell} | {t_acc} | {promo} | {share} '
            f'| {d.not_acknowledged_count} ({d.not_acknowledged_pct:.2f}%) '
            f'| {d.not_executed_count} ({d.not_executed_pct:.2f}%) | {p99} '
            f'| {d.acknowledged_missing_after_failover} | {c.worker_restarts_total} '
            f'| {c.workflow_steps_ran_more_than_once} | {inv} |',
        )
    lines.append('')
    for r in reports:
        lines.append(format_run_markdown(r))
    return '\n'.join(lines)


def _write_per_second_csv(path: Path, points: Sequence[PerSecondPoint]) -> None:
    with path.open('w', encoding='utf-8', newline='') as fh:
        writer = csv.writer(fh)
        writer.writerow(['second', 'offered', 'accepted', 'completed', 'failed_attempts', 'accepted_backlog', 'offered_backlog'])
        for pt in points:
            writer.writerow(
                [pt.second, pt.offered, pt.accepted, pt.completed, pt.failed_attempts, pt.accepted_backlog, pt.offered_backlog],
            )


def _write_outputs(run_dir: Path, report: RunReport) -> None:
    (run_dir / 'summary.json').write_text(
        json.dumps(report_to_dict(report), indent=2, sort_keys=True) + '\n',
        encoding='utf-8',
    )
    (run_dir / 'report.md').write_text(format_run_markdown(report), encoding='utf-8')
    _write_per_second_csv(run_dir / 'per_second_durable.csv', report.durable.per_second)
    _write_per_second_csv(run_dir / 'per_second_task.csv', report.task.per_second)
