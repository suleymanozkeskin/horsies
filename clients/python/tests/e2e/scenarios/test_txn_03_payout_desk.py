# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TXN-03 (caller transaction, outbox): a keyed task rerun through the relay of an app database.

A held keyed send makes the source run, the relay applies it, and the source refuses. A held keyed rerun of that source
makes one new run with the lineage `RerunOf(source)`; the same rerun key committed again in a second application
transaction names the first rerun and makes no run. The relay resolves the names of the rerun row (the source task and
the key) when it moves the row, so each of these facts is read from the run table, the ledger and the lists, not from
the held answer alone.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final, cast

import psycopg
import pytest

import horsies
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
    WorkerProcess,
    live_worker_id,
    wait_until,
)
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import wait_end
from tests.e2e.scenarios.programs import rerun_desk
from tests.e2e.scenarios.programs.rerun_desk import PayoutIn, PayoutRefused, Paid

REF: Final = 'p1'
SEND_KEY: Final = horsies.Once('payout-p1', keep=timedelta(hours=1))
RERUN_KEY: Final = horsies.Once('payout-p1-rerun', keep=timedelta(hours=1))


def _outbox_count(app_url: str) -> int:
    with psycopg.connect(app_url, autocommit=True) as conn:
        row = conn.execute('SELECT count(*) FROM public.horsies_app_outbox').fetchone()
    # guarantee: O16p
    assert row is not None
    return int(row[0])


async def _outbox_empty(app_url: str) -> bool | None:
    return True if _outbox_count(app_url) == 0 else None


def _payout_rows(app_url: str) -> int:
    with psycopg.connect(app_url, autocommit=True) as conn:
        row = conn.execute('SELECT count(*) FROM e2e_payouts').fetchone()
    # guarantee: O17p
    assert row is not None
    return int(row[0])


async def _answer_of[T](
    app: horsies.AsyncHorsies, call: horsies.DeferredCall, *, wanted: type[T], what: str
) -> T:
    """The answer of a held call once it is of type `wanted` (before that: not committed yet, not applied yet)."""

    async def read() -> T | None:
        # SAFETY: the callers pass a deferred call of the verb whose answer class `wanted` names.
        raw: object = await app.call_answer(cast('horsies.AnyDeferredCall', call))
        # SAFETY: `wanted` is the answer class that the caller named for the held call's verb.
        asked = cast('type[object]', wanted)
        if isinstance(raw, asked):
            # SAFETY: `isinstance` checked the raw answer against the class that the caller named as `wanted`.
            return cast('T', raw)
        return None

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def _commit_send(
    app: horsies.AsyncHorsies, prog: rerun_desk.Program, app_url: str
) -> horsies.SendHeld[horsies.AnyTaskRunRef, horsies.DeferredCall]:
    """One application transaction on the app database: the payout row and a held keyed send of `pay_out`."""
    async with await psycopg.AsyncConnection.connect(app_url) as connection:
        async with connection.transaction():
            tx = app.transaction(connection, database=rerun_desk.PAYOUTS_DATABASE)
            await connection.execute('INSERT INTO e2e_payouts (ref) VALUES (%s)', (REF,))
            held = await tx.after_commit.send_keyed(prog.pay_out, PayoutIn(ref=REF), key=SEND_KEY)
    # guarantee: O18p
    assert isinstance(held, horsies.SendHeld), held
    return held


async def _commit_rerun(
    app: horsies.AsyncHorsies, source: horsies.AnyTaskRunRef, app_url: str
) -> horsies.RerunHeld[horsies.AnyTaskRunRef, horsies.DeferredCall]:
    """One application transaction on the app database: a held keyed rerun of `source` with the one rerun key."""
    async with await psycopg.AsyncConnection.connect(app_url) as connection:
        async with connection.transaction():
            tx = app.transaction(connection, database=rerun_desk.PAYOUTS_DATABASE)
            held = await tx.after_commit.rerun_keyed(source, reason='the payout was refused', key=RERUN_KEY)
    # guarantee: S4
    assert isinstance(held, horsies.RerunHeld), held
    assert isinstance(held.call, horsies.DeferredRerunKeyed), held
    return held


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_03_a_keyed_task_rerun_goes_through_the_outbox_relay(scenario: Scenario) -> None:
    prog = rerun_desk.program()
    app_admin_url, app_db_name, app_db_url = create_temp_database(
        idle_in_transaction_timeout=IDLE_IN_TRANSACTION_SESSION_TIMEOUT
    )
    relay: WorkerProcess | None = None
    try:
        with psycopg.connect(app_db_url, autocommit=True) as setup_connection:
            setup_connection.execute('CREATE TABLE e2e_payouts (ref text NOT NULL)')
        created = horsies.AsyncHorsies.create(
            prog.definitions,
            database=horsies.Database(url=scenario.url),
            app_databases=(
                horsies.AppDatabase(
                    rerun_desk.PAYOUTS_DATABASE, url=app_db_url, relay_wake=horsies.RelayWake.poll(rerun_desk.POLL_EVERY)
                ),
            ),
        )
        assert isinstance(created, horsies.Ok), created
        async with created.value as app:
            # A short worker with no app database installs the horsies schema, so the application can install the
            # outbox table before the relaying worker starts.
            setup = scenario.workers.start(
                'tests.e2e.scenarios.programs.rerun_desk:app_poll',
                name='setup',
                env={rerun_desk.APP_DATABASE_URL_VARIABLE: ''},
            )
            await live_worker_id(app, setup.pid)
            setup.terminate()
            installed = await app.ops.install_outbox(rerun_desk.PAYOUTS_DATABASE)
            assert isinstance(installed, horsies.OutboxInstalled), installed
            relay = scenario.workers.start(
                'tests.e2e.scenarios.programs.rerun_desk:app_poll',
                name='relay',
                env={rerun_desk.APP_DATABASE_URL_VARIABLE: app_db_url},
            )
            await live_worker_id(app, relay.pid)

            # The held keyed send: the relay makes the run with the id that the held call named; the run refuses.
            held_send = await _commit_send(app, prog, app_db_url)
            sent = await _answer_of(app, held_send.call, wanted=horsies.Sent, what='the relay applied the keyed send')
            assert not sent.already_sent and sent.run.id == held_send.run.id, sent
            source = sent.run
            source_end = await wait_end(app, source)
            assert isinstance(source_end, PayoutRefused) and source_end.ref == REF, source_end
            await inv.check_origin(app, source, horsies.SentByCaller())

            # The held keyed rerun: the relay resolves the source task and the key, and makes one new run.
            held_rerun = await _commit_rerun(app, source, app_db_url)
            rerun = await _answer_of(app, held_rerun.call, wanted=horsies.Rerun, what='the relay applied the keyed rerun')
            assert not rerun.already_rerun and rerun.run.id == held_rerun.run.id, rerun
            rerun_end = await wait_end(app, rerun.run)
            assert rerun_end == horsies.Completed(Paid(ref=REF)), rerun_end
            await inv.check_origin(app, rerun.run, horsies.RerunOf(source=source.id))
            rerun_input = await app.input(rerun.run)
            source_input = await app.input(source)
            assert isinstance(rerun_input, horsies.Found) and isinstance(source_input, horsies.Found), (rerun_input, source_input)
            assert rerun_input.value == source_input.value == PayoutIn(ref=REF), (rerun_input, source_input)

            # The same rerun key in a second application transaction names the first rerun and makes no run.
            held_again = await _commit_rerun(app, source, app_db_url)
            assert held_again.run.id != held_rerun.run.id, 'a second held call names a run id of its own'
            again = await _answer_of(app, held_again.call, wanted=horsies.Rerun, what='the relay applied the repeated rerun')
            assert again.already_rerun and again.run.id == rerun.run.id, again
            await wait_until(lambda: _outbox_empty(app_db_url), bound=STEP_BOUND, what='the relay emptied the outbox')

            listed = await app.ops.list_runs(horsies.RunFilter.reruns_of(source), page_size=inv.PAGE_SIZE)
            assert isinstance(listed, horsies.Found), listed
            assert [item.run_id for item in listed.value.items] == [rerun.run.id], listed.value.items
            assert _payout_rows(app_db_url) == 1, 'the application transaction of the send committed its payout row'
            origins = sorted(effect.key for effect in ledger.effects(scenario.url) if effect.effect == 'origin')
            assert origins == [f'{REF}:0:{horsies.SentByCaller()!r}', f'{REF}:1:{horsies.RerunOf(source=source.id)!r}'], origins
            inv.check_effects_once(scenario.url, {'payout': {REF}, 'origin': set(origins)})
            inv.check_body_starts(scenario.url, {('pay_out', REF): 2})
            assert ledger.repeats(scenario.url) == [], ledger.repeats(scenario.url)
            await check_fresh_app_reads(
                prog.definitions, scenario.url, [(source, source_end), (rerun.run, horsies.Completed(Paid(ref=REF)))]
            )
            await inv.check_no_stuck_run(app)
    finally:
        if relay is not None and relay.alive():
            relay.terminate()
        drop_temp_database(app_admin_url, app_db_name)
