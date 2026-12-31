"""Run the six v10 standard programs (`quick_start`, `keyed_send`, `durable_order`, `graph_fanout`, `operator_repair`,
`acme_billing`) against real PostgreSQL on `TestRuntime`, through the real client."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from perennial import (
    AlreadySent,
    CallName,
    Completed,
    Ok,
    Replied,
    Sent,
    Signaled,
    Started,
    WorkflowRunQuarantined,
    WorkflowRunStateCode,
)
from tests.conftest import create_temp_database, drop_temp_database
from tests.spec_programs_support import install_all_fake_clients

MAX_STEPS = 500


async def _idle(rt: perennial.TestRuntime) -> None:
    res = await rt.run_until_idle(max_items=MAX_STEPS)
    assert isinstance(res, perennial.Ok), f'run_until_idle refused: {res}'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_1_quick_start_on_test_runtime(db_url: str) -> None:
    """Program 1 (`quick_start`): send `send_welcome_email` and read `message_id` on `TestRuntime`."""
    install_all_fake_clients(database_url=db_url)
    from quick_start.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from quick_start.domain import WelcomeEmailInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from quick_start.tasks import send_welcome_email  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    created = await perennial.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        sent = await rt.app.send(send_welcome_email, WelcomeEmailInput(user_name='Ada Lovelace', email='ada@example.test'))
        assert isinstance(sent, Sent), sent
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        assert isinstance(out, Completed), out
        assert 'ada@example.test' in out.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_2_keyed_send_lost_reply_is_repaired_by_the_same_call(db_url: str) -> None:
    """Program 2 (`keyed_send`): a reply of a keyed send that is lost once is repaired inside the call, then a replay."""
    install_all_fake_clients(database_url=db_url)
    from keyed_send.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from keyed_send.domain import ReportFormat, ReportInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from keyed_send.tasks import generate_report  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    created = await perennial.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        request = ReportInput(report_id='q4-2026', report_format=ReportFormat.PDF)
        key = perennial.Once('report-q4-2026', keep=timedelta(days=1))

        rt.lose_next_reply(CallName.SEND)
        # The reply of the first copy is lost once: the call runs the same keyed call again inside its bound, and the
        # key holds the run of the first copy.
        repaired = await rt.app.send_keyed(generate_report, request, key=key)
        assert isinstance(repaired, Sent), repaired

        # An arm of its own: a first call that lost no reply leaves one, and the end of the runtime reports it.
        rt.lose_next_reply(CallName.SEND)
        second = await rt.app.send_keyed(generate_report, request, key=key)
        assert isinstance(second, AlreadySent)
        assert second.run.id == repaired.run.id

        await _idle(rt)
        out = await rt.app.wait(repaired.run, max_wait=timedelta(seconds=5))
        assert isinstance(out, Completed), out
        assert 'q4-2026' in out.value.download_url


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_3_durable_order_on_test_runtime(db_url: str) -> None:
    """Program 3 (`durable_order`): keyed start, reserve, payment signal with a reply, 1 h virtual sleep, ship."""
    install_all_fake_clients(database_url=db_url)
    from durable_order.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from durable_order.domain import OrderInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from durable_order.shared import PaymentConfirmed  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from durable_order.workflow import process_order  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    created = await perennial.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        order = OrderInput(
            order_id='ord-1001',
            sku='WIDGET-9',
            quantity=2,
            shipping_address='42 Market St, San Francisco, CA',
            amount_cents=5_900,
        )
        started = await rt.app.start_keyed(process_order, order, key=perennial.Once('order-ord-1001', keep=timedelta(days=7)))
        assert isinstance(started, Started), started
        await _idle(rt)

        signaled = await rt.app.signal(
            started.run,
            PaymentConfirmed(payment_id='pay-7788'),
            match_key='ord-1001',
            dedup_key='payment-ord-1001-pay-7788',
        )
        assert isinstance(signaled, Signaled), signaled
        await _idle(rt)

        ack = await rt.app.wait_reply(signaled.sent, max_wait=timedelta(seconds=5))
        assert isinstance(ack, Replied), ack
        assert ack.value.order_id == 'ord-1001'

        assert isinstance(await rt.clock.advance(timedelta(hours=1, minutes=1)), perennial.Ok)
        await _idle(rt)

        shipped = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(shipped, Completed), shipped
        assert shipped.value.order_id == 'ord-1001'
        assert shipped.value.tracking_number == 'TRK-ord-1001'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_4_graph_fanout_on_test_runtime(db_url: str) -> None:
    """Program 4 (`graph_fanout`): fan-out over good and corrupt files, then the fan-in summary."""
    install_all_fake_clients(database_url=db_url)
    from graph_fanout.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from graph_fanout.domain import BatchInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from graph_fanout.workflow import process_batch  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    created = await perennial.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        batch = BatchInput(file_names=('2026-12-01.csv', 'corrupt-2026-12-02.csv', '2026-12-03.csv'))
        started = await rt.app.start(process_batch, batch)
        assert isinstance(started, Started), started
        await _idle(rt)
        out = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(out, Completed), out
        assert out.value.good_files == 2
        assert out.value.corrupt_files == 1
        assert out.value.unfinished_files == 0
        assert out.value.total_bytes > 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_5_operator_repair_on_test_runtime(db_url: str) -> None:
    """Program 5 (`operator_repair`): a durable run is quarantined, `repair_workflow` unblocks it, and it completes."""
    install_all_fake_clients(database_url=db_url)
    from operator_repair.main import repair_workflow  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    should_crash = {'boom': True}

    @perennial.durable_function('repairable_flow', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)))
    async def repairable_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        if should_crash['boom']:
            raise RuntimeError('simulated workflow code bug')
        return Ok(x + 10)

    created = await perennial.TestRuntime.create(perennial.Definitions(workflows=(repairable_flow,)), url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(repairable_flow, 5)
        assert isinstance(started, Started), started
        await _idle(rt)

        state = await rt.app.state(started.run)
        assert isinstance(state, perennial.Found), state
        assert isinstance(state.value.state, WorkflowRunQuarantined)
        assert state.value.state.code is WorkflowRunStateCode.QUARANTINED

        should_crash['boom'] = False
        await repair_workflow(rt.app, 'repairable_flow')

        await _idle(rt)
        done = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(done, Completed) and done.value == 15


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_6_acme_billing_on_test_runtime(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Program 6 (`acme_billing`): the real tests of `test_invoice_lifecycle.py` and the `nightly_reconcile` graph."""
    install_all_fake_clients(database_url=db_url)
    import test_invoice_lifecycle as acme_tests  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.shared import ReconcileInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.workflows.nightly_reconcile import nightly_reconcile  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    names = [name for name in dir(acme_tests) if name.startswith('test_')]
    databases = [create_temp_database() for _ in names]
    admin3, name3, url3 = create_temp_database()
    try:
        for name, (_admin, _db_name, url) in zip(names, databases, strict=True):
            monkeypatch.setenv('PERENNIAL_TEST_DATABASE_URL', url)
            await getattr(acme_tests, name)()  # kein-slop: ignore[no-dynamic-getattr] -- the test names come from dir() of the frozen module: each one runs by name
        created = await perennial.TestRuntime.create(DEFINITIONS, url=url3)
        assert isinstance(created, perennial.Ok), created
        async with created.value as rt:
            started = await rt.app.start(
                nightly_reconcile, ReconcileInput(tenant_id='acme', account_ids=('acc_1', 'acc_down_2', 'acc_3'))
            )
            assert isinstance(started, Started), started
            await _idle(rt)
            for _ in range(3):
                assert isinstance(await rt.clock.advance(timedelta(minutes=1)), perennial.Ok)
                await _idle(rt)
            summary = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
            assert isinstance(summary, Completed), summary
            assert summary.value.tenant_id == 'acme'
    finally:
        for admin, db_name, _url in databases:
            drop_temp_database(admin, db_name)
        drop_temp_database(admin3, name3)
