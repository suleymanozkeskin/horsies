"""Fault Row L5: Worker parent SIGSTOP (child kept running) past stale threshold — CALIBRATED.

Sends ``SIGSTOP`` strictly to the ``horsies worker`` parent PID (via Docker Exec
API; ``compose.yaml`` uses ``init: true`` so the worker parent is not PID 1),
keeping the isolated task child process unfrozen and running in its own session.

Sequence:
1. Attempt 1 enters ``fault_l5_zombie`` on ``worker`` and records both child
   ``pid`` and worker parent ``ppid``.
2. ``reaper`` starts; harness sends ``SIGSTOP`` to ``parent_pid`` only and
   verifies via ``/proc/<pid>/status`` that parent is ``T`` (stopped) while
   child remains alive.
3. Releases ``go_attempt_2`` only; waits via ``TaskHandle.get_async`` for
   ``reaper`` to fail stale attempt 1 as ``WORKER_CRASHED`` and finish attempt 2
   ``COMPLETED`` (committing ``fencing_token=2`` to ``fault_fenced_committed``).
4. **While ``parent_pid`` is still ``SIGSTOP``'d**, releases ``go_attempt_1``
   and observes whether live zombie attempt 1 still executes after claim loss
   (fenced write refused into ``fault_fenced_refusals``; unfenced write
   duplicated into ``fault_unfenced_writes``).
5. Sends ``SIGCONT`` to ``parent_pid`` and verifies the worker fails closed
   without corrupting Horsies task history.
"""

from __future__ import annotations

import time
from typing import Final

import pytest

from horsies import is_ok

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l5_zombie
from faults.tier1.harness.db import fetch_external_write_summary
from faults.tier1.harness.public_api import wait_task_handle_detail
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

HOLD_TIMEOUT_MIN_S: Final = 90.0
HOLD_TIMEOUT_MARGIN_S: Final = 120.0
MARKER_ENTERED_TIMEOUT_S: Final = 30.0
SIGSTOP_SETTLE_S: Final = 0.2
ATTEMPT2_WAIT_MIN_S: Final = 60.0
ATTEMPT2_WAIT_MARGIN_S: Final = 90.0
ZOMBIE_FINISH_TIMEOUT_S: Final = 10.0
EXIT_WAIT_MIN_S: Final = 10.0
EXIT_WAIT_MARGIN_S: Final = 5.0
DOC_LIMIT_REF: Final = 'website/src/content/docs/workers/heartbeats-recovery.md:78'


@pytest.mark.fault_row('L5')
@pytest.mark.asyncio(loop_scope='session')
async def test_l05_worker_sigstop_zombie(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l5')
    await fault_env.start_worker_ready()

    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, fault_env.timing.running_stale_s + HOLD_TIMEOUT_MARGIN_S)
    sent = await fault_l5_zombie.send_async(
        run_id=run_id,
        hold_timeout_s=hold_timeout_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)

    entered = fault_env.wait_marker(
        run_id,
        'attempt_1_entered.json',
        timeout_s=MARKER_ENTERED_TIMEOUT_S,
    )
    child_pid = int(entered['pid'])
    parent_pid = int(entered['ppid'])
    assert parent_pid > 1 and parent_pid != child_pid, (
        f'Expected non-PID-1 worker parent != child_pid, got parent_pid={parent_pid}, '
        f'child_pid={child_pid}'
    )

    await fault_env.start_reaper_ready()

    stopped_parent = False
    t_sigstop = time.monotonic()
    t_attempt2_done = t_sigstop
    t_sigcont = t_sigstop
    parent_state_stopped: str | None = None
    child_state_while_parent_stopped: str | None = None
    parent_state_before_child_release: str | None = None
    attempt1_finished_while_parent_stopped = False
    attempt1_resumed_while_parent_stopped = False

    try:
        fault_env.mark_fault_injected(f'L5 SIGSTOP parent_pid={parent_pid}')
        t_sigstop = time.monotonic()
        fault_env.docker.signal_pid('worker', parent_pid, 'SIGSTOP')
        stopped_parent = True
        time.sleep(SIGSTOP_SETTLE_S)

        parent_state_stopped = fault_env.docker.proc_state('worker', parent_pid)
        child_state_while_parent_stopped = fault_env.docker.proc_state('worker', child_pid)
        assert parent_state_stopped == 'T', (
            f'Worker parent pid {parent_pid} not stopped after SIGSTOP: '
            f'state={parent_state_stopped!r}'
        )
        assert child_state_while_parent_stopped not in (None, 'T'), (
            f'Child pid {child_pid} should remain running while parent is SIGSTOPd: '
            f'state={child_state_while_parent_stopped!r}'
        )

        # Allow attempt 2 on reaper to run and complete while attempt 1 waits at its gate.
        fault_env.write_gate(run_id, 'go_attempt_2')

        wait_bound_s = max(
            ATTEMPT2_WAIT_MIN_S,
            fault_env.timing.running_stale_s + ATTEMPT2_WAIT_MARGIN_S,
        )
        _, detail = await wait_task_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
        t_attempt2_done = time.monotonic()

        # Verify parent is still stopped, then release attempt 1 to observe overlap.
        parent_state_before_child_release = fault_env.docker.proc_state('worker', parent_pid)
        assert parent_state_before_child_release == 'T', (
            f'Parent pid {parent_pid} was no longer stopped before attempt 1 release: '
            f'state={parent_state_before_child_release!r}'
        )

        fault_env.write_gate(run_id, 'go_attempt_1')
        try:
            fault_env.wait_marker(
                run_id,
                'attempt_1_finished.json',
                timeout_s=ZOMBIE_FINISH_TIMEOUT_S,
            )
            attempt1_finished_while_parent_stopped = True
        except TimeoutError:
            attempt1_finished_while_parent_stopped = False
        attempt1_resumed_while_parent_stopped = (
            fault_env.read_marker_if_exists(run_id, 'attempt_1_resumed.json') is not None
        )
    finally:
        if stopped_parent:
            t_sigcont = time.monotonic()
            try:
                fault_env.docker.signal_pid('worker', parent_pid, 'SIGCONT')
            except Exception:
                pass

    exit_wait_s = max(EXIT_WAIT_MIN_S, fault_env.timing.fail_closed_window_s + EXIT_WAIT_MARGIN_S)
    worker_exit = fault_env.docker.wait_exit('worker', timeout_s=exit_wait_s)
    t_worker_exit = time.monotonic()
    worker_state_final = fault_env.docker.inspect('worker')

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    committed_attempts = [c['attempt'] for c in ext['committed']]
    refused_attempts = [r['attempt'] for r in ext['refusals']]
    unfenced_attempts = [u['attempt'] for u in ext['unfenced']]

    attempt_nums = [a.attempt for a in detail.attempts]
    horsies_ok = detail.task_row.status == 'COMPLETED' and attempt_nums == [1, 2]
    fenced_ok = committed_attempts == [2]
    unfenced_duplicated = len(unfenced_attempts) > 1

    doc_limit_ref: str | None = None
    if not (horsies_ok and fenced_ok):
        verdict = Verdict.RED
    elif (
        unfenced_duplicated
        or attempt1_finished_while_parent_stopped
        or attempt1_resumed_while_parent_stopped
    ):
        verdict = Verdict.AMBER
        doc_limit_ref = DOC_LIMIT_REF
    else:
        verdict = Verdict.GREEN

    summary = (
        f'parent_pid={parent_pid} (state={parent_state_stopped}) SIGSTOPd while '
        f'child_pid={child_pid} (state={child_state_while_parent_stopped}) ran; '
        f'status={detail.task_row.status} attempts={attempt_nums}; '
        f'zombie_child_ran_after_claim_loss={attempt1_finished_while_parent_stopped} '
        f'(fenced_commits={committed_attempts}, fenced_refusals={refused_attempts}, '
        f'unfenced_writes={unfenced_attempts}); '
        f'post_SIGCONT worker_exited={not worker_state_final.running} '
        f'(code={worker_state_final.exit_code}, '
        f'after_sigcont={round(t_worker_exit - t_sigcont, 2)}s)'
    )
    record = RowRecord(
        row='L5',
        fault='SIGSTOP worker parent PID only (isolated child kept running) past running_stale_threshold, then SIGCONT',
        invariant='Horsies/fenced writes from stale attempt 1 refused (<= 1 fenced commit); observe stalled-parent overlap',
        clients='Python',
        precondition='External side effects fenced by runtime.fencing_token (unfenced effects duplicate while parent is SIGSTOPd)',
        verdict=verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        doc_limit_ref=doc_limit_ref,
        metrics={
            'task_id': task_id,
            'parent_pid': parent_pid,
            'child_pid': child_pid,
            'parent_state_stopped': parent_state_stopped,
            'child_state_while_parent_stopped': child_state_while_parent_stopped,
            'parent_state_before_child_release': parent_state_before_child_release,
            'status': detail.task_row.status,
            'attempts': attempt_nums,
            'sigstop_to_attempt2_s': round(t_attempt2_done - t_sigstop, 2),
            'committed_attempts': committed_attempts,
            'refused_attempts': refused_attempts,
            'unfenced_attempts': unfenced_attempts,
            'attempt1_resumed_while_parent_stopped': attempt1_resumed_while_parent_stopped,
            'attempt1_finished_while_parent_stopped': attempt1_finished_while_parent_stopped,
            'worker_exited_post_sigcont': worker_exit is not None,
            'worker_exit_code': worker_state_final.exit_code,
            'worker_exit_after_sigcont_s': (
                round(t_worker_exit - t_sigcont, 2) if worker_exit is not None else None
            ),
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=[task_id])
