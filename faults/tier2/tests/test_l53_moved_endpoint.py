"""Tier 2 fault row L53: the endpoint moves to the new primary, and nothing closes the connections to the old one.

A client with one connection reaches the primary through a relay of the harness. The primary is paused: its server
answers nothing, and its kernel keeps the connections open. A send ends at its deadline with an unknown outcome, and its
connection keeps its place in the pool, because the core cancels no commit. The standby is promoted.

- ``L53``: the relay leads new connections to the new primary and closes no old one. The client looks at the server of
  its URL while a commit waits, sees another server, and gives the place back. So the next sends reach the new primary.
- ``L53-control``: the relay does not move. For the same time no send gets a place. So a place comes back because of the
  move, and not because of the time.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field, fields
from enum import Enum
from typing import Any, Final
from urllib.parse import urlsplit
from uuid import UUID

import pytest

import perennial

from faults.tier1.app.instance import app, fault_echo
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import db_uuid_of, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.pgbouncer import PgBouncerCancelRouter
from faults.tier2.harness.replication import fetch_node_role_and_timeline, promote_standby
from faults.tier2.harness.verdicts import (
    L26_PROBE_STATEMENT_BOUND_S,
    L53_REACH_BOUND_S,
    L53Observation,
    decide_l53_control_verdict,
    decide_l53_verdict,
)
from faults.tier2.tests.conftest import CLEANUP_OPERATIONAL_ERRORS, STANDBY_UPSTREAM, Tier2FaultEnv
from faults.tier2.tests.test_l26_frozen_old_primary import (
    _OPERATIONAL_ERRORS,
    REPL_PROXY_NAME,
    STANDBY_PROMOTE_WAIT_S,
    _one_connection_app,
    _PreFaultSetupError,
    _relay_to,
)
from faults.tier2.tests.test_l27_standby_lost import PRODUCER_PROXIES, WORKER_PROXIES

ACQUIRE_TIMEOUT_S: Final = 2.0
SEND_SAFETY_S: Final = L26_PROBE_STATEMENT_BOUND_S + 30.0
WATCH_S: Final = L53_REACH_BOUND_S + 5.0
TASK_COMPLETE_TIMEOUT_S: Final = 60.0


class Endpoint(Enum):
    """The two cases of the row."""

    MOVES = 'L53'
    STAYS = 'L53-control'


@dataclass(slots=True)
class _Seen:
    """What the run saw so far; the fields are those of ``L53Observation``."""

    setup_failed: bool = False
    post_fault_error: str | None = None
    primary_paused_proven: bool = False
    primary_remained_paused: bool = False
    standby_promoted_new_timeline: bool = False
    endpoint_moved: bool = False
    first_send_unknown: bool = False
    first_send_elapsed_s: float | None = None
    send_deadline_s: float = L26_PROBE_STATEMENT_BOUND_S
    old_connections_open_after_first_send: int = 0
    connections_opened_after_first_send: int = 0
    other_answers: tuple[str, ...] = ()
    reached_after_s: float | None = None
    watched_s: float = 0.0
    tasks_completed: bool = False
    runs: list[Any] = field(default_factory=list)
    cleanup_errors: list[str] = field(default_factory=list)

    def observation(self) -> L53Observation:
        return L53Observation(**{part.name: getattr(self, part.name) for part in fields(L53Observation)})


def _answer_name(outcome: object) -> str:
    """The code of a transient refusal, else the name of the outcome."""
    if isinstance(outcome, perennial.NotSent) and isinstance(outcome.reason, perennial.TransientError):
        return outcome.reason.code.name
    return type(outcome).__name__


async def _pause_and_promote(tier2_env: Tier2FaultEnv, seen: _Seen) -> None:
    _, old_timeline = await asyncio.to_thread(fetch_node_role_and_timeline, tier2_env.primary_direct_db_url)
    await asyncio.to_thread(tier2_env.docker.pause, 'pg-primary')
    paused = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
    seen.primary_paused_proven = paused.paused and paused.restart_count == 0
    await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, REPL_PROXY_NAME, False)
    promoted, timeline = await asyncio.to_thread(
        promote_standby,
        tier2_env.standby_direct_db_url,
        wait_seconds=STANDBY_PROMOTE_WAIT_S,
    )
    seen.standby_promoted_new_timeline = promoted and timeline > old_timeline
    tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url


async def _send_until_it_reaches(client: perennial.AsyncPerennial, seen: _Seen, *, label: str) -> None:
    """Sends one after the other until one is sent or ``WATCH_S`` passed."""
    began = time.monotonic()
    answers: list[str] = []
    while time.monotonic() - began < WATCH_S:
        outcome = await asyncio.wait_for(client.send(fault_echo, {'label': label}), timeout=SEND_SAFETY_S)
        if isinstance(outcome, perennial.Sent):
            seen.reached_after_s = round(time.monotonic() - began, 3)
            seen.runs.append(outcome.run)
            break
        answers.append(_answer_name(outcome))
    seen.other_answers = tuple(answers)
    seen.watched_s = round(time.monotonic() - began, 3)


async def _complete_on_the_new_primary(tier2_env: Tier2FaultEnv, seen: _Seen) -> None:
    for proxies in (PRODUCER_PROXIES, WORKER_PROXIES):
        repointed = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            proxies,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        if not repointed:
            raise RuntimeError(f'the proxies {proxies} did not take the new primary')
    await tier2_env.start_worker_ready()
    details = [
        await wait_task_detail(app, UUID(db_uuid_of(run)), timeout_s=TASK_COMPLETE_TIMEOUT_S) for run in seen.runs
    ]
    seen.tasks_completed = all(detail.task_row.status == 'COMPLETED' for detail in details)


async def _clean_up(
    tier2_env: Tier2FaultEnv,
    client: perennial.AsyncPerennial | None,
    relay: PgBouncerCancelRouter,
    seen: _Seen,
) -> None:
    if client is not None:
        try:
            await client.close()
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            seen.cleanup_errors.append(f'close the client: {type(exc).__name__}: {exc}')
    await relay.stop()
    try:
        await asyncio.to_thread(
            tier2_env.stop_service_recorded,
            'worker',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        seen.cleanup_errors.append(f'stop worker: {type(exc).__name__}: {exc}')
    # Also after a failure: no later row may meet a paused primary.
    try:
        await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-primary')
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        seen.cleanup_errors.append(f'stop pg-primary: {type(exc).__name__}: {exc}')


def _record(endpoint: Endpoint, tier2_env: Tier2FaultEnv, seen: _Seen, *, duration_s: float) -> RowRecord:
    obs = seen.observation()
    match endpoint:
        case Endpoint.MOVES:
            decision = decide_l53_verdict(obs)
            fault = 'The primary is paused, the standby is promoted, and the endpoint leads new connections there only'
            invariant = 'A client whose only connection waits on the old primary reaches the new one'
        case Endpoint.STAYS:
            decision = decide_l53_control_verdict(obs)
            fault = 'The same, and the endpoint still leads to the paused primary'
            invariant = 'The control of L53: the place stays taken for the same time'
    errors = [text for text in (obs.post_fault_error, *seen.cleanup_errors) if text is not None]
    summary = decision.fault_proof or decision.reason
    return RowRecord(
        row=endpoint.value,
        fault=fault,
        invariant=invariant,
        clients='Python',
        precondition=f'Linux Docker host (Docker socket); profile={tier2_env.timing.name}; pool_size=1',
        verdict=decision.verdict,
        calibrated=True,
        summary=f'{summary} [reason={decision.reason}]' + (f' | {"; ".join(errors)}' if errors else ''),
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'verdict_reason': decision.reason,
            'cleanup_errors': seen.cleanup_errors,
            **{part.name: getattr(obs, part.name) for part in fields(L53Observation)},
        },
    )


async def _run_case(tier2_env: Tier2FaultEnv, endpoint: Endpoint) -> None:
    began = time.monotonic()
    run_id = tier2_env.new_run_id(endpoint.value.lower().replace('-', '_'))
    seen = _Seen()
    relay = _relay_to(tier2_env.primary_direct_db_url)
    client: perennial.AsyncPerennial | None = None
    try:
        try:
            for service in ('worker', 'reaper'):
                tier2_env.stop_service_recorded(
                    service,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            client = await _one_connection_app(
                tier2_env.primary_direct_db_url, relay, acquire_timeout_s=ACQUIRE_TIMEOUT_S
            )
            warm = await client.send(fault_echo, {'label': f'{run_id}_warm'})
            if not isinstance(warm, perennial.Sent):
                raise _PreFaultSetupError(f'the warm-up send failed: {warm!r}')
            seen.runs.append(warm.run)
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            seen.setup_failed = True
            seen.post_fault_error = f'setup: {type(exc).__name__}: {exc}'
        if client is not None and not seen.setup_failed:
            tier2_env.mark_fault_injected(f'{endpoint.value}: docker pause pg-primary, promote pg-standby')
            try:
                await _pause_and_promote(tier2_env, seen)
                sent_at = time.monotonic()
                first = await asyncio.wait_for(
                    client.send(fault_echo, {'label': f'{run_id}_first'}), timeout=SEND_SAFETY_S
                )
                seen.first_send_elapsed_s = round(time.monotonic() - sent_at, 3)
                seen.first_send_unknown = isinstance(first, perennial.MaybeSent)
                seen.old_connections_open_after_first_send = relay.query_connections_open
                opened = relay.query_connections_opened
                match endpoint:
                    case Endpoint.MOVES:
                        new_primary = urlsplit(tier2_env.standby_direct_db_url)
                        if new_primary.hostname is None or new_primary.port is None:
                            raise RuntimeError('the URL of the standby names no host and port')
                        relay.query_host, relay.query_port = new_primary.hostname, new_primary.port
                        seen.endpoint_moved = True
                    case Endpoint.STAYS:
                        pass
                await _send_until_it_reaches(client, seen, label=f'{run_id}_next')
                seen.connections_opened_after_first_send = relay.query_connections_opened - opened
                after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                seen.primary_remained_paused = after.paused and after.restart_count == 0
                await _complete_on_the_new_primary(tier2_env, seen)
            except _OPERATIONAL_ERRORS as exc:
                seen.post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await _clean_up(tier2_env, client, relay, seen)
    record = _record(endpoint, tier2_env, seen, duration_s=round(time.monotonic() - began, 2))
    await tier2_env.verify_and_record_many(
        (record,),
        log_prefix=endpoint.value,
        expected_task_ids=[db_uuid_of(run) for run in seen.runs],
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if seen.cleanup_errors:
        pytest.fail(f'{endpoint.value} cleanup errors beside verdict {record.verdict.value}: {seen.cleanup_errors}')


@pytest.mark.fault_row('L53')
@pytest.mark.asyncio(loop_scope='session')
async def test_l53_a_client_follows_an_endpoint_that_closes_no_old_connection(tier2_env: Tier2FaultEnv) -> None:
    await _run_case(tier2_env, Endpoint.MOVES)


@pytest.mark.fault_row('L53-control')
@pytest.mark.asyncio(loop_scope='session')
async def test_l53_control_the_place_stays_taken_while_the_endpoint_stays(tier2_env: Tier2FaultEnv) -> None:
    await _run_case(tier2_env, Endpoint.STAYS)
