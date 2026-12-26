"""Open-loop Poisson load generator for the PostgreSQL failover measurement.

Dispatches each request at its scheduled Poisson arrival time regardless of how slow
earlier requests are. Each request follows the published benchmark retry rule: attempt
budgets of 10 s, then 20 s, then 30 s, giving up 60 s after its scheduled time. Uses
``app.with_give_up_after`` for each attempt and ``app.repeat(maybe)`` when a reply is
lost so the retry keeps the same run id.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Final, TextIO

import horsies

from failover_bench.types import (
    CLIENT_ACK_DEADLINE_S,
    CLIENT_ATTEMPT_BUDGETS_S,
    DEFAULT_PLAIN_TASK_RATE_RPS,
    AttemptOutcomeKind,
    AttemptRecord,
    StreamKind,
    WorkloadKind,
)
from failover_bench.workload import (
    CLIENT_POOL_SIZE,
    PlainTaskInput,
    WorkflowInput,
    build_client_app,
    failover_par_8x3,
    failover_plain_task,
    failover_seq_10,
)

CPU_SAMPLE_INTERVAL_S: Final[float] = 1.0
# Drain grace after load stops: every in-flight request gives up at 60 s.
INFLIGHT_DRAIN_GRACE_S: Final[float] = CLIENT_ACK_DEADLINE_S + 20.0
LOG_FLUSH_INTERVAL_S: Final[float] = 1.0


@dataclass(frozen=True, slots=True)
class GeneratorConfig:
    """Immutable run parameters for one open-loop generator session."""

    db_url: str
    workload: WorkloadKind
    durable_rps: float
    task_rps: float
    duration_s: float
    seed: int
    run_tag: str
    out_dir: Path
    cpu_count: int
    pool_size: int = CLIENT_POOL_SIZE
    tcp_user_timeout_s: float | None = None


def _run_uuid_str(run_ref: horsies.DurableRunRef[Any, Any, Any] | horsies.TaskRunRef[Any, Any, Any]) -> str:
    # The database UUID of a public run ref is stored on its opaque id object.
    return str(run_ref.id._uuid)  # pyright: ignore[reportPrivateUsage]  # database UUID needed for SQL completion join


def _reason_code_text(reason: object) -> str:
    code = getattr(reason, 'code', None)
    if code is not None:
        return str(getattr(code, 'value', code))
    return type(reason).__name__


class _AttemptWriter:
    """Line-buffered JSONL writer for attempt records."""

    __slots__ = ('_fh', '_last_flush')

    def __init__(self, fh: TextIO) -> None:
        self._fh = fh
        self._last_flush = time.monotonic()

    def write(self, rec: AttemptRecord) -> None:
        line = json.dumps(
            {
                'stream': rec.stream.value,
                'req_id': rec.req_id,
                'attempt': rec.attempt,
                'scheduled_wall': round(rec.scheduled_wall, 6),
                'scheduled_mono': round(rec.scheduled_mono, 6),
                'started_mono': round(rec.started_mono, 6),
                'ended_mono': round(rec.ended_mono, 6),
                'send_lag_ms': round(rec.send_lag_ms, 3),
                'outcome': rec.outcome.value,
                'reason_code': rec.reason_code,
                'run_uuid': rec.run_uuid,
            },
            separators=(',', ':'),
        )
        self._fh.write(line + '\n')
        now = time.monotonic()
        if now - self._last_flush >= LOG_FLUSH_INTERVAL_S:
            self._fh.flush()
            self._last_flush = now


class _AppViews:
    """Pre-built ``with_give_up_after`` views sharing one connection pool."""

    __slots__ = ('base', 'by_budget')

    def __init__(self, base: horsies.AsyncHorsies) -> None:
        self.base = base
        self.by_budget: dict[float, horsies.AsyncHorsies] = {
            budget_s: base.with_give_up_after(timedelta(seconds=budget_s))
            for budget_s in CLIENT_ATTEMPT_BUDGETS_S
        }

    def for_budget(self, budget_s: float) -> horsies.AsyncHorsies:
        existing = self.by_budget.get(budget_s)
        if existing is not None:
            return existing
        return self.base.with_give_up_after(timedelta(seconds=max(0.001, budget_s)))


async def _submit_durable_request(
    views: _AppViews,
    workflow: horsies.DurableFunction[WorkflowInput, str, Any],
    *,
    req_id: str,
    scheduled_wall: float,
    scheduled_mono: float,
    writer: _AttemptWriter,
) -> None:
    """Run one durable-stream request under the 10 s / 20 s / 30 s (60 s cap) retry rule."""
    first_started_mono = time.monotonic()
    first_send_lag_ms = max(0.0, (first_started_mono - scheduled_mono) * 1000.0)
    deadline_mono = scheduled_mono + CLIENT_ACK_DEADLINE_S
    pending_maybe: horsies.MaybeStarted[horsies.DurableRunRef[WorkflowInput, str, Any], horsies.LostReplyOnlyAsRepeat] | None = None
    wf_input = WorkflowInput(req_id=req_id)

    for attempt_idx, base_budget_s in enumerate(CLIENT_ATTEMPT_BUDGETS_S, start=1):
        started_mono = first_started_mono if attempt_idx == 1 else time.monotonic()
        remaining_s = deadline_mono - started_mono
        if remaining_s <= 0.0:
            break
        budget_s = min(base_budget_s, remaining_s)
        call_app = views.for_budget(budget_s)
        send_lag_ms = first_send_lag_ms if attempt_idx == 1 else 0.0

        try:
            outcome = (
                await call_app.start(workflow, wf_input)
                if pending_maybe is None
                else await call_app.repeat(pending_maybe)
            )
        except Exception as exc:
            ended_mono = time.monotonic()
            writer.write(
                AttemptRecord(
                    stream=StreamKind.DURABLE,
                    req_id=req_id,
                    attempt=attempt_idx,
                    scheduled_wall=scheduled_wall,
                    scheduled_mono=scheduled_mono,
                    started_mono=started_mono,
                    ended_mono=ended_mono,
                    send_lag_ms=send_lag_ms,
                    outcome=AttemptOutcomeKind.ERROR,
                    reason_code=f'{type(exc).__name__}',
                    run_uuid='',
                ),
            )
            continue

        ended_mono = time.monotonic()
        match outcome:
            case horsies.Started(run=run):
                writer.write(
                    AttemptRecord(
                        stream=StreamKind.DURABLE,
                        req_id=req_id,
                        attempt=attempt_idx,
                        scheduled_wall=scheduled_wall,
                        scheduled_mono=scheduled_mono,
                        started_mono=started_mono,
                        ended_mono=ended_mono,
                        send_lag_ms=send_lag_ms,
                        outcome=AttemptOutcomeKind.ACCEPTED,
                        reason_code='',
                        run_uuid=_run_uuid_str(run),
                    ),
                )
                return
            case horsies.MaybeStarted(reason=reason, run=run):
                writer.write(
                    AttemptRecord(
                        stream=StreamKind.DURABLE,
                        req_id=req_id,
                        attempt=attempt_idx,
                        scheduled_wall=scheduled_wall,
                        scheduled_mono=scheduled_mono,
                        started_mono=started_mono,
                        ended_mono=ended_mono,
                        send_lag_ms=send_lag_ms,
                        outcome=AttemptOutcomeKind.MAYBE_ACCEPTED,
                        reason_code=_reason_code_text(reason),
                        run_uuid=_run_uuid_str(run),
                    ),
                )
                if isinstance(reason, horsies.LostReply):
                    pending_maybe = outcome  # pyright: ignore[reportAssignmentType]  # narrowed by isinstance(reason, LostReply)
                    continue
                return
            case horsies.NotStarted(reason=reason):
                writer.write(
                    AttemptRecord(
                        stream=StreamKind.DURABLE,
                        req_id=req_id,
                        attempt=attempt_idx,
                        scheduled_wall=scheduled_wall,
                        scheduled_mono=scheduled_mono,
                        started_mono=started_mono,
                        ended_mono=ended_mono,
                        send_lag_ms=send_lag_ms,
                        outcome=AttemptOutcomeKind.NOT_ACCEPTED,
                        reason_code=_reason_code_text(reason),
                        run_uuid='',
                    ),
                )
                if isinstance(reason, (horsies.TransientError, horsies.RepeatRefusedFirstCallNotCommitted)):
                    pending_maybe = None
                    continue
                return


async def _submit_task_request(
    views: _AppViews,
    *,
    req_id: str,
    scheduled_wall: float,
    scheduled_mono: float,
    writer: _AttemptWriter,
) -> None:
    """Run one plain-task request under the 10 s / 20 s / 30 s (60 s cap) retry rule."""
    first_started_mono = time.monotonic()
    first_send_lag_ms = max(0.0, (first_started_mono - scheduled_mono) * 1000.0)
    deadline_mono = scheduled_mono + CLIENT_ACK_DEADLINE_S
    pending_maybe: horsies.MaybeSent[horsies.TaskRunRef[PlainTaskInput, str, Any], horsies.LostReplyOnlyAsRepeat] | None = None
    task_input = PlainTaskInput(req_id=req_id)

    for attempt_idx, base_budget_s in enumerate(CLIENT_ATTEMPT_BUDGETS_S, start=1):
        started_mono = first_started_mono if attempt_idx == 1 else time.monotonic()
        remaining_s = deadline_mono - started_mono
        if remaining_s <= 0.0:
            break
        budget_s = min(base_budget_s, remaining_s)
        call_app = views.for_budget(budget_s)
        send_lag_ms = first_send_lag_ms if attempt_idx == 1 else 0.0

        try:
            outcome = (
                await call_app.send(failover_plain_task, task_input)
                if pending_maybe is None
                else await call_app.repeat(pending_maybe)
            )
        except Exception as exc:
            ended_mono = time.monotonic()
            writer.write(
                AttemptRecord(
                    stream=StreamKind.TASK,
                    req_id=req_id,
                    attempt=attempt_idx,
                    scheduled_wall=scheduled_wall,
                    scheduled_mono=scheduled_mono,
                    started_mono=started_mono,
                    ended_mono=ended_mono,
                    send_lag_ms=send_lag_ms,
                    outcome=AttemptOutcomeKind.ERROR,
                    reason_code=f'{type(exc).__name__}',
                    run_uuid='',
                ),
            )
            continue

        ended_mono = time.monotonic()
        match outcome:
            case horsies.Sent(run=run):
                writer.write(
                    AttemptRecord(
                        stream=StreamKind.TASK,
                        req_id=req_id,
                        attempt=attempt_idx,
                        scheduled_wall=scheduled_wall,
                        scheduled_mono=scheduled_mono,
                        started_mono=started_mono,
                        ended_mono=ended_mono,
                        send_lag_ms=send_lag_ms,
                        outcome=AttemptOutcomeKind.ACCEPTED,
                        reason_code='',
                        run_uuid=_run_uuid_str(run),
                    ),
                )
                return
            case horsies.MaybeSent(reason=reason, run=run):
                writer.write(
                    AttemptRecord(
                        stream=StreamKind.TASK,
                        req_id=req_id,
                        attempt=attempt_idx,
                        scheduled_wall=scheduled_wall,
                        scheduled_mono=scheduled_mono,
                        started_mono=started_mono,
                        ended_mono=ended_mono,
                        send_lag_ms=send_lag_ms,
                        outcome=AttemptOutcomeKind.MAYBE_ACCEPTED,
                        reason_code=_reason_code_text(reason),
                        run_uuid=_run_uuid_str(run),
                    ),
                )
                if isinstance(reason, horsies.LostReply):
                    pending_maybe = outcome  # pyright: ignore[reportAssignmentType]  # narrowed by isinstance(reason, LostReply)
                    continue
                return
            case horsies.NotSent(reason=reason):
                writer.write(
                    AttemptRecord(
                        stream=StreamKind.TASK,
                        req_id=req_id,
                        attempt=attempt_idx,
                        scheduled_wall=scheduled_wall,
                        scheduled_mono=scheduled_mono,
                        started_mono=started_mono,
                        ended_mono=ended_mono,
                        send_lag_ms=send_lag_ms,
                        outcome=AttemptOutcomeKind.NOT_ACCEPTED,
                        reason_code=_reason_code_text(reason),
                        run_uuid='',
                    ),
                )
                if isinstance(reason, (horsies.TransientError, horsies.RepeatRefusedFirstCallNotCommitted)):
                    pending_maybe = None
                    continue
                return


async def _cpu_sampler(
    stop: asyncio.Event,
    *,
    cpu_count: int,
    active_tasks: set[asyncio.Task[None]],
    out_path: Path,
) -> None:
    """Record 1-second process and main-thread CPU percentages until ``stop`` is set."""
    prev_wall = time.monotonic()
    prev_proc = time.process_time()
    prev_thread = time.thread_time()
    with out_path.open('w', encoding='utf-8') as fh:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=CPU_SAMPLE_INTERVAL_S)
            except TimeoutError:
                pass
            now_wall = time.monotonic()
            now_proc = time.process_time()
            now_thread = time.thread_time()
            dt = now_wall - prev_wall
            if dt > 0.0:
                proc_pct = ((now_proc - prev_proc) / (dt * float(cpu_count))) * 100.0
                thread_pct = ((now_thread - prev_thread) / dt) * 100.0
                fh.write(
                    json.dumps(
                        {
                            'ts_mono': round(now_wall, 6),
                            'process_cpu_pct': round(proc_pct, 2),
                            'main_thread_cpu_pct': round(thread_pct, 2),
                            'inflight_requests': len(active_tasks),
                        },
                        separators=(',', ':'),
                    )
                    + '\n',
                )
                fh.flush()
            prev_wall = now_wall
            prev_proc = now_proc
            prev_thread = now_thread


async def _drive_stream(
    *,
    rate_rps: float,
    duration_s: float,
    seed: int,
    t_start_mono: float,
    t_start_wall: float,
    active_tasks: set[asyncio.Task[None]],
    spawn_coro: Any,
) -> int:
    """Emit open-loop Poisson requests over ``duration_s`` and return the offered count."""
    if rate_rps <= 0.0 or duration_s <= 0.0:
        return 0
    rng = random.Random(seed)
    count = 0
    offset_s = 0.0
    while True:
        offset_s += rng.expovariate(rate_rps)
        if offset_s >= duration_s:
            break
        scheduled_mono = t_start_mono + offset_s
        scheduled_wall = t_start_wall + offset_s
        delay = scheduled_mono - time.monotonic()
        if delay > 0.0:
            await asyncio.sleep(delay)
        count += 1
        task = asyncio.create_task(spawn_coro(count, scheduled_wall, scheduled_mono))
        active_tasks.add(task)
        task.add_done_callback(active_tasks.discard)
    return count


async def run_generator(config: GeneratorConfig) -> dict[str, Any]:
    """Execute one open-loop generator run and write all attempt and CPU logs."""
    config.out_dir.mkdir(parents=True, exist_ok=True)
    attempts_path = config.out_dir / 'attempts.jsonl'
    cpu_path = config.out_dir / 'cpu_samples.jsonl'
    meta_path = config.out_dir / 'generator_meta.json'

    app = build_client_app(
        db_url=config.db_url,
        pool_size=config.pool_size,
        tcp_user_timeout_s=config.tcp_user_timeout_s,
    )
    views = _AppViews(app)
    workflow = failover_seq_10 if config.workload is WorkloadKind.SEQ_10 else failover_par_8x3

    active_tasks: set[asyncio.Task[None]] = set()
    stop_sampler = asyncio.Event()
    sampler_task = asyncio.create_task(
        _cpu_sampler(stop_sampler, cpu_count=config.cpu_count, active_tasks=active_tasks, out_path=cpu_path),
    )

    t_start_mono = time.monotonic()
    t_start_wall = time.time()
    (config.out_dir / 'generator_started.json').write_text(
        json.dumps({'t_start_mono': round(t_start_mono, 6), 't_start_wall': round(t_start_wall, 6)}) + '\n',
        encoding='utf-8',
    )
    durable_offered = 0
    task_offered = 0

    try:
        with attempts_path.open('w', encoding='utf-8') as fh:
            writer = _AttemptWriter(fh)

            def _spawn_durable(idx: int, sched_wall: float, sched_mono: float) -> Any:
                return _submit_durable_request(
                    views,
                    workflow,
                    req_id=f'{config.run_tag}-d-{idx:08d}',
                    scheduled_wall=sched_wall,
                    scheduled_mono=sched_mono,
                    writer=writer,
                )

            def _spawn_task(idx: int, sched_wall: float, sched_mono: float) -> Any:
                return _submit_task_request(
                    views,
                    req_id=f'{config.run_tag}-t-{idx:08d}',
                    scheduled_wall=sched_wall,
                    scheduled_mono=sched_mono,
                    writer=writer,
                )

            durable_offered, task_offered = await asyncio.gather(
                _drive_stream(
                    rate_rps=config.durable_rps,
                    duration_s=config.duration_s,
                    seed=config.seed,
                    t_start_mono=t_start_mono,
                    t_start_wall=t_start_wall,
                    active_tasks=active_tasks,
                    spawn_coro=_spawn_durable,
                ),
                _drive_stream(
                    rate_rps=config.task_rps,
                    duration_s=config.duration_s,
                    seed=config.seed + 1,
                    t_start_mono=t_start_mono,
                    t_start_wall=t_start_wall,
                    active_tasks=active_tasks,
                    spawn_coro=_spawn_task,
                ),
            )

            t_offers_done_mono = time.monotonic()
            t_offers_done_wall = time.time()
            if active_tasks:
                pending = list(active_tasks)
                _done, still_running = await asyncio.wait(pending, timeout=INFLIGHT_DRAIN_GRACE_S)
                for hung in still_running:
                    hung.cancel()
                if still_running:
                    await asyncio.gather(*still_running, return_exceptions=True)
            fh.flush()
    finally:
        stop_sampler.set()
        await sampler_task
        await app.close()

    t_end_mono = time.monotonic()
    t_end_wall = time.time()
    meta: dict[str, Any] = {
        'run_tag': config.run_tag,
        'workload': config.workload.value,
        'durable_rps': config.durable_rps,
        'task_rps': config.task_rps,
        'duration_s': config.duration_s,
        'seed': config.seed,
        'cpu_count': config.cpu_count,
        'pool_size': config.pool_size,
        'tcp_user_timeout_s': config.tcp_user_timeout_s,
        't_start_mono': round(t_start_mono, 6),
        't_start_wall': round(t_start_wall, 6),
        't_offers_done_mono': round(t_offers_done_mono, 6),
        't_offers_done_wall': round(t_offers_done_wall, 6),
        't_end_mono': round(t_end_mono, 6),
        't_end_wall': round(t_end_wall, 6),
        'durable_offered': durable_offered,
        'task_offered': task_offered,
    }
    meta_path.write_text(json.dumps(meta, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    return meta


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Run the open-loop failover load generator.')
    parser.add_argument('--db-url', required=True)
    parser.add_argument('--workload', choices=[w.value for w in WorkloadKind], required=True)
    parser.add_argument('--durable-rps', type=float, required=True)
    parser.add_argument('--task-rps', type=float, default=DEFAULT_PLAIN_TASK_RATE_RPS)
    parser.add_argument('--duration-s', type=float, required=True)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--run-tag', required=True)
    parser.add_argument('--out-dir', type=Path, required=True)
    parser.add_argument('--cpu-count', type=int, default=2)
    parser.add_argument('--pool-size', type=int, default=CLIENT_POOL_SIZE)
    parser.add_argument('--tcp-user-timeout-s', type=float, default=None)
    args = parser.parse_args(argv)

    cfg = GeneratorConfig(
        db_url=args.db_url,
        workload=WorkloadKind(args.workload),
        durable_rps=args.durable_rps,
        task_rps=args.task_rps,
        duration_s=args.duration_s,
        seed=args.seed,
        run_tag=args.run_tag,
        out_dir=args.out_dir,
        cpu_count=args.cpu_count,
        pool_size=args.pool_size,
        tcp_user_timeout_s=args.tcp_user_timeout_s,
    )
    meta = asyncio.run(run_generator(cfg))
    print(json.dumps(meta, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
