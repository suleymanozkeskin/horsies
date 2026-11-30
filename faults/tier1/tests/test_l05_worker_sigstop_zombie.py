"""Tier 1 Row L5: Worker pause (SIGSTOP / cgroup freeze) past stale threshold — CALIBRATED.

Freezes the ``worker`` container (parent + isolated child) via ``docker pause``
while attempt 1 is mid-body, past ``running_stale_threshold_ms``. Lets ``reaper``
fail attempt 1 as ``WORKER_CRASHED`` and run attempt 2 to completion (advancing
``fencing_token`` from 1 to 2 and committing to ``fault_fenced_committed``).

Then resumes ``worker`` via ``docker unpause`` and empirically calibrates
audit Risk 3:
- Did Horsies reject late attempt 1's finalize write?
- Did ``fault_fenced_committed`` reject attempt 1's stale token (1 commit total)?
- Did zombie attempt 1 still execute post-resume and duplicate an unfenced write?
- Did ``worker`` fail closed with exit code 77 after resuming?
"""

from __future__ import annotations

import asyncio
import time

import pytest

from horsies import is_ok

from faults.tier1.app.instance import fault_l5_zombie
from faults.tier1.harness.db import fetch_external_write_summary, wait_for_tasks_terminal
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv


@pytest.mark.fault_row('L5')
@pytest.mark.asyncio(loop_scope='session')
async def test_l05_worker_sigstop_zombie(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l5')
    await fault_env.start_worker_ready()

    hold_timeout_s = max(90.0, fault_env.timing.running_stale_s + 60.0)
    sent = await fault_l5_zombie.send_async(
        run_id=run_id,
        hold_timeout_s=hold_timeout_s,
    )
    assert is_ok(sent), sent
    task_id = str(sent.ok_value.task_id)

    fault_env.wait_marker(run_id, 'attempt_1_entered.json', timeout_s=30.0)
    fault_env.start_reaper_ready()

    # Freeze entire worker container (parent + child) past running_stale_threshold_ms.
    t_pause = time.monotonic()
    fault_env.docker.pause('worker')

    # Release gates so attempt 2 completes immediately on reaper, and attempt 1
    # attempts to execute as soon as it is unpaused.
    fault_env.write_gate(run_id, 'go_attempt_2')
    fault_env.write_gate(run_id, 'go_attempt_1')

    wait_bound_s = max(60.0, fault_env.timing.running_stale_s + 45.0)
    [row] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [task_id],
        timeout_s=wait_bound_s,
    )
    t_attempt2_done = time.monotonic()

    # Resume frozen worker (SIGCONT equivalent) and observe zombie behavior.
    t_unpause = time.monotonic()
    fault_env.docker.unpause('worker')

    exit_wait_s = max(6.0, fault_env.timing.fail_closed_window_s + 3.0)
    worker_exit = fault_env.docker.wait_exit('worker', timeout_s=exit_wait_s)
    t_worker_exit = time.monotonic()
    # Give any surviving child a brief window if worker exited quickly or stayed up.
    await asyncio.sleep(1.5)
    worker_state_final = fault_env.docker.inspect('worker')

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    attempt1_resumed = fault_env.read_marker_if_exists(run_id, 'attempt_1_resumed.json') is not None
    attempt1_finished = fault_env.read_marker_if_exists(run_id, 'attempt_1_finished.json') is not None

    committed_attempts = [c['attempt'] for c in ext['committed']]
    refused_attempts = [r['attempt'] for r in ext['refusals']]
    unfenced_attempts = [u['attempt'] for u in ext['unfenced']]

    horsies_ok = row.status == 'COMPLETED' and [a['attempt'] for a in row.attempts] == [1, 2]
    fenced_ok = committed_attempts == [2]
    unfenced_duplicated = len(unfenced_attempts) > 1

    if not (horsies_ok and fenced_ok):
        verdict: Verdict = 'RED'
    elif unfenced_duplicated or attempt1_resumed:
        verdict = 'AMBER'
    else:
        verdict = 'GREEN'

    summary = (
        f'status={row.status} attempts={[a["attempt"] for a in row.attempts]}; '
        f'fenced_commits={committed_attempts} refusals={refused_attempts}; '
        f'unfenced_writes={unfenced_attempts} (zombie_resumed={attempt1_resumed}, '
        f'zombie_finished={attempt1_finished}); '
        f'worker_exited={not worker_state_final.running} '
        f'(code={worker_state_final.exit_code}, '
        f'after_unpause={round(t_worker_exit - t_unpause, 2)}s)'
    )
    record = RowRecord(
        row='L5',
        fault='Worker docker pause (SIGSTOP equivalent) past running_stale_threshold, then unpause',
        invariant='Attempt 1 horsies/fenced writes refused; <= 1 fenced commit; calibrate Risk 3 zombie window',
        clients='Python',
        precondition='External side effects fenced by runtime.fencing_token (unfenced effects can duplicate)',
        verdict=verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_id': task_id,
            'status': row.status,
            'attempts': [a['attempt'] for a in row.attempts],
            'pause_to_attempt2_s': round(t_attempt2_done - t_pause, 2),
            'committed_attempts': committed_attempts,
            'refused_attempts': refused_attempts,
            'unfenced_attempts': unfenced_attempts,
            'attempt1_resumed_post_unpause': attempt1_resumed,
            'attempt1_finished_post_unpause': attempt1_finished,
            'worker_exited_post_unpause': worker_exit is not None,
            'worker_exit_code': worker_state_final.exit_code,
            'worker_exit_after_unpause_s': (
                round(t_worker_exit - t_unpause, 2) if worker_exit is not None else None
            ),
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=[task_id])
