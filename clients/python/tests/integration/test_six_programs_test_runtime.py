"""Run all six v9 standard programs (`quick_start`, `keyed_send`, `durable_order`, `graph_fanout`,
`operator_repair`, `acme-billing`) against real PostgreSQL on `TestRuntime`."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies
from tests.conftest import create_temp_database, drop_temp_database
from tests.v9_programs_support import install_all_fake_clients


async def _idle(rt: horsies.TestRuntime) -> None:
    res = await rt.run_until_idle(max_steps=500)
    assert isinstance(res, horsies.Ok), f'run_until_idle refused: {res}'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_1_quick_start_on_test_runtime(db_url: str) -> None:
    """Program 1 (`quick_start`): send `send_welcome_email` and receive `message_id` on `TestRuntime`."""
    install_all_fake_clients(database_url=db_url)
    from quick_start.app import DEFINITIONS  # type: ignore[import-not-found]
    from quick_start.domain import WelcomeEmailInput  # type: ignore[import-not-found]
    from quick_start.tasks import send_welcome_email  # type: ignore[import-not-found]

    rt_res = await horsies.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(rt_res, horsies.Ok), rt_res
    async with rt_res.value as rt:
        sent = await rt.app.send(
            send_welcome_email,
            WelcomeEmailInput(user_name='Ada Lovelace', email='ada@example.test'),
        )
        assert isinstance(sent, horsies.Ok), sent
        await _idle(rt)
        res = await rt.app.wait(sent.value.run, max_wait=timedelta(seconds=5))
        assert isinstance(res, horsies.Ok), res
        assert isinstance(res.value, str) and 'ada@example.test' in res.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_2_keyed_send_on_test_runtime(db_url: str) -> None:
    """Program 2 (`keyed_send`): keyed send with a lost reply repaired inside the call and idempotent replay on `TestRuntime`."""
    install_all_fake_clients(database_url=db_url)
    from keyed_send.app import DEFINITIONS  # type: ignore[import-not-found]
    from keyed_send.domain import ReportFormat, ReportInput  # type: ignore[import-not-found]
    from keyed_send.tasks import generate_report  # type: ignore[import-not-found]

    rt_res = await horsies.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(rt_res, horsies.Ok), rt_res
    async with rt_res.value as rt:
        req = ReportInput(report_id='q4-2026', report_format=ReportFormat.PDF)
        key = horsies.Once('report-q4-2026', keep=timedelta(days=1))

        rt.lose_next_reply(horsies.CallName.SEND)
        # The reply of the first copy is lost once: the in-call repair sends
        # the same keyed call again and the app sees the success.
        first = await rt.app.send(generate_report, req, key=key)
        assert isinstance(first, horsies.Ok), first
        run_ref = first.value.run

        second = await rt.app.send(generate_report, req, key=key)
        assert isinstance(second, horsies.Ok) and second.value.replayed
        assert second.value.run.id == run_ref.id

        await _idle(rt)
        out = await rt.app.wait(run_ref, max_wait=timedelta(seconds=5))
        assert isinstance(out, horsies.Ok), out
        assert 'q4-2026' in out.value.download_url


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_3_durable_order_on_test_runtime(db_url: str) -> None:
    """Program 3 (`durable_order`): keyed start, reserve, payment signal + reply, 1 h virtual sleep, ship."""
    install_all_fake_clients(database_url=db_url)
    from durable_order.app import DEFINITIONS  # type: ignore[import-not-found]
    from durable_order.domain import OrderInput  # type: ignore[import-not-found]
    from durable_order.shared import PaymentConfirmed  # type: ignore[import-not-found]
    from durable_order.workflow import process_order  # type: ignore[import-not-found]

    rt_res = await horsies.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(rt_res, horsies.Ok), rt_res
    async with rt_res.value as rt:
        order = OrderInput(
            order_id='ord-1001',
            sku='WIDGET-9',
            quantity=2,
            shipping_address='42 Market St, San Francisco, CA',
            amount_cents=5_900,
        )
        key = horsies.Once('order-ord-1001', keep=timedelta(days=7))
        started = await rt.app.start(process_order, order, key=key)
        assert isinstance(started, horsies.Ok), started
        wf_ref = started.value.run
        await _idle(rt)

        sig_sent = await rt.app.signal(
            wf_ref,
            PaymentConfirmed(payment_id='pay-7788'),
            match_key='ord-1001',
            dedup_key='payment-ord-1001-pay-7788',
        )
        assert isinstance(sig_sent, horsies.Ok), sig_sent
        await _idle(rt)

        ack = await rt.app.wait_reply(sig_sent.value, max_wait=timedelta(seconds=5))
        assert isinstance(ack, horsies.Ok), ack
        assert ack.value.order_id == 'ord-1001'

        # Advance virtual clock past the 1-hour cool-off sleep.
        assert isinstance(await rt.clock.advance(timedelta(hours=1, minutes=1)), horsies.Ok)
        await _idle(rt)

        shipped = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(shipped, horsies.Ok), shipped
        assert shipped.value.order_id == 'ord-1001'
        assert shipped.value.tracking_number == 'TRK-ord-1001'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_4_graph_fanout_on_test_runtime(db_url: str) -> None:
    """Program 4 (`graph_fanout`): dynamic fan-out over good + corrupt files and fan-in summarize."""
    install_all_fake_clients(database_url=db_url)
    from graph_fanout.app import DEFINITIONS  # type: ignore[import-not-found]
    from graph_fanout.domain import BatchInput  # type: ignore[import-not-found]
    from graph_fanout.workflow import process_batch  # type: ignore[import-not-found]

    rt_res = await horsies.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(rt_res, horsies.Ok), rt_res
    async with rt_res.value as rt:
        batch = BatchInput(file_names=('2026-12-01.csv', 'corrupt-2026-12-02.csv', '2026-12-03.csv'))
        started = await rt.app.start(process_batch, batch)
        assert isinstance(started, horsies.Ok), started
        await _idle(rt)
        res = await rt.app.wait(started.value.run, max_wait=timedelta(seconds=5))
        assert isinstance(res, horsies.Ok), res
        assert res.value.good_files == 2
        assert res.value.corrupt_files == 1
        assert res.value.unfinished_files == 0
        assert res.value.total_bytes > 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_5_operator_repair_on_test_runtime(db_url: str) -> None:
    """Program 5 (`operator_repair`): quarantine a durable run, run `repair_workflow`, verify unblock + completion."""
    install_all_fake_clients(database_url=db_url)
    from operator_repair.domain import RepairAction  # type: ignore[import-not-found]
    from operator_repair.main import repair_workflow  # type: ignore[import-not-found]

    q = horsies.Queue('repair_q', priority=1)
    should_crash = {'boom': True}

    @horsies.durable_function(
        'repairable_flow',
        version=1,
        execution=horsies.WorkflowExecution.shared_async(q),
        deadline=timedelta(hours=1),
        retention=horsies.Retention.days(7),
    )
    async def repairable_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
        _ = ctx
        if should_crash['boom']:
            raise RuntimeError('simulated workflow code bug')
        return horsies.Ok(x + 10)

    defs = horsies.Definitions(workflows=(repairable_flow,))
    rt_res = await horsies.TestRuntime.create(defs, url=db_url)
    assert isinstance(rt_res, horsies.Ok), rt_res
    async with rt_res.value as rt:
        started = await rt.app.start(repairable_flow, 5)
        assert isinstance(started, horsies.Ok), started
        wf_ref = started.value.run
        await _idle(rt)

        st = await rt.app.state(wf_ref)
        assert isinstance(st, horsies.Ok)
        assert st.value.state is horsies.WorkflowRunStateCode.QUARANTINED

        # "Deploy fix", then run the real v9 operator_repair program.
        should_crash['boom'] = False
        reports = await repair_workflow(rt.app, 'repairable_flow')
        assert len(reports) == 1
        assert reports[0].action is RepairAction.UNBLOCKED

        await _idle(rt)
        done = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(done, horsies.Ok) and done.value == 15


@pytest.mark.integration
@pytest.mark.asyncio
async def test_program_6_acme_billing_on_test_runtime(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Program 6 (`acme-billing`): run both real tests in `test_invoice_lifecycle.py` and `nightly_reconcile`."""
    install_all_fake_clients(database_url=db_url)
    import test_invoice_lifecycle as acme_tests  # type: ignore[import-not-found]
    from billing.app import DEFINITIONS  # type: ignore[import-not-found]
    from billing.domain import ReconcileInput  # type: ignore[import-not-found]
    from billing.workflows.nightly_reconcile import nightly_reconcile  # type: ignore[import-not-found]

    # Allocate fresh databases while HORSIES_TEST_DATABASE_URL still points at the admin DB.
    admin2, name2, url2 = create_temp_database()
    admin3, name3, url3 = create_temp_database()
    try:
        # 1. Run test_high_value_invoice_expires_after_24h on db_url.
        monkeypatch.setenv('HORSIES_TEST_DATABASE_URL', db_url)
        await acme_tests.test_high_value_invoice_expires_after_24h()

        # 2. Run test_high_value_invoice_approved_and_charged on url2.
        monkeypatch.setenv('HORSIES_TEST_DATABASE_URL', url2)
        await acme_tests.test_high_value_invoice_approved_and_charged()

        # 3. Also run nightly_reconcile graph workflow from acme-billing on url3.
        rt_res = await horsies.TestRuntime.create(DEFINITIONS, url=url3)
        assert isinstance(rt_res, horsies.Ok), rt_res
        async with rt_res.value as rt:
            started = await rt.app.start(
                nightly_reconcile,
                ReconcileInput(tenant_id='acme', account_ids=('acc_1', 'acc_down_2', 'acc_3')),
            )
            assert isinstance(started, horsies.Ok), started
            await _idle(rt)
            # `verify_ledger_row` retries `LedgerApiUnavailable` up to 3 attempts with exponential backoff.
            for _ in range(3):
                assert isinstance(await rt.clock.advance(timedelta(minutes=1)), horsies.Ok)
                await _idle(rt)
            summary = await rt.app.wait(started.value.run, max_wait=timedelta(seconds=5))
            assert isinstance(summary, horsies.Ok), summary
            assert summary.value.tenant_id == 'acme'
            assert summary.value.checked == 2
            assert summary.value.failed == 1
            assert summary.value.total_discrepancy_cents == 50
    finally:
        drop_temp_database(admin2, name2)
        drop_temp_database(admin3, name3)
