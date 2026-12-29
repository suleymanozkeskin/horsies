from datetime import timedelta

from perennial import (
    AlreadySent,
    AppDatabase,
    AsyncPerennial,
    CallNotCommitted,
    CallNotCommittedYet,
    CallNotYetApplied,
    CallerTransactionFailed,
    Database,
    Err,
    Found,
    HeldCall,
    HeldKeyedSend,
    InvalidConfig,
    IsolatedProcesses,
    KeyConflict,
    MaybeKeyedSent,
    MaybeSent,
    NoRunForKey,
    NotRead,
    NotSent,
    Ok,
    Once,
    OutcomeUnknowable,
    RelayWake,
    RepeatRefusedFirstCallNotCommitted,
    SendHeld,
    Sent,
    SharedAsyncProcesses,
    TransientError,
    Worker,
)

from .clients import AppDbTransaction
from .domain import (
    SaleCheckFailed,
    SaleCommittedDeferred,
    SaleFound,
    SalePending,
    SaleReconcileOutcome,
    SaleRejected,
    SaleRolledBack,
    SaleTransactionRestart,
    TicketSaleInput,
    TxSaleOutcome,
)
from .tasks import DEFINITIONS, fulfill_ticket_sale

APP_DB_NAME = "ticketing_orders_db"
SALE_KEY_KEEP = timedelta(days=14)
# A read that met a passing database fault is tried again. This bounds the tries.
READ_TRIES = 3


def create_resilient_app(
    *,
    perennial_db_url: str,
    app_db_url: str,
    worker_name: str | None = None,
) -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    worker: Worker | None = None
    if worker_name is not None:
        sales_pool = SharedAsyncProcesses(
            count=4,
            seats_per_process=64,
            max_drain_time=timedelta(seconds=45),
        )
        leader_pool = IsolatedProcesses(count=2)
        worker = Worker(
            worker_name,
            shared_async=sales_pool,
            isolated=leader_pool,
            claim_lease=timedelta(seconds=60),
            beat_interval=timedelta(seconds=15),
            self_stop_after=timedelta(seconds=120),
            liveness_margin=timedelta(seconds=30),
        )

    db = Database(
        url=perennial_db_url,
        pool_size=20,
        acquire_timeout=timedelta(seconds=15),
        tcp_user_timeout=timedelta(seconds=20),
    )
    return AsyncPerennial.create(
        DEFINITIONS,
        database=db,
        worker=worker,
        app_databases=(AppDatabase(APP_DB_NAME, url=app_db_url, relay_wake=RelayWake.listen_on_database_url()),),
    )


async def record_sale_in_app_transaction(
    app: AsyncPerennial,
    conn: AppDbTransaction,
    sale: TicketSaleInput,
) -> TxSaleOutcome:
    _ = await conn.execute(
        "INSERT INTO ticket_sales (sale_id, event_id, buyer_email, seat_section, quantity) "
        "VALUES ($1, $2, $3, $4, $5)",
        sale.sale_id,
        sale.event_id,
        sale.buyer_email,
        sale.seat_section,
        sale.quantity,
    )
    tx = app.transaction(conn, database=APP_DB_NAME)
    send_key = Once(f"sale:{sale.sale_id}", keep=SALE_KEY_KEEP)
    # On an app database every call is held: Perennial applies it after the commit. `call` reads the answer later.
    match await tx.after_commit.send_keyed(fulfill_ticket_sale, sale, key=send_key):
        case SendHeld(call=call):
            token = call.to_text()
            await conn.commit()
            return SaleCommittedDeferred(sale_id=sale.sale_id, deferred_token=token)
        case NotSent(CallerTransactionFailed(cause=cause)):
            await conn.rollback()
            return SaleTransactionRestart(sale_id=sale.sale_id, cause=cause.value)
        case NotSent(refused):
            await conn.rollback()
            return SaleRejected(sale_id=sale.sale_id, code=refused.code, detail=refused.detail)


async def _find_sale_by_key(app: AsyncPerennial, sale_id: str) -> SaleReconcileOutcome:
    for _ in range(READ_TRIES):
        match await app.run_for_key(fulfill_ticket_sale, f"sale:{sale_id}"):
            case Found(keyed):
                return SaleFound(sale_id=sale_id, run_id=keyed.run.id.to_text(), replayed=True)
            case NoRunForKey():
                return SaleRolledBack(sale_id=sale_id)
            case NotRead(TransientError()):
                continue
            case NotRead(refused):
                return SaleCheckFailed(sale_id=sale_id, code=refused.code, detail=refused.detail)
    return SalePending(sale_id=sale_id, note="database transiently unavailable during key lookup")


async def reconcile_sale_after_failover(
    app: AsyncPerennial,
    *,
    sale_id: str,
    deferred_token: str,
) -> SaleReconcileOutcome:
    match HeldCall.parse(deferred_token):
        case Ok(HeldKeyedSend() as deferred):
            pass
        case Ok(_):
            return SaleCheckFailed(
                sale_id=sale_id,
                code="ANSWER_OF_ANOTHER_CALL",
                detail="the token holds a call that is not a keyed send",
            )
        case Err():
            return await _find_sale_by_key(app, sale_id)

    for _ in range(READ_TRIES):
        match await app.held_answer(deferred):
            case Sent(run=run):
                return SaleFound(sale_id=sale_id, run_id=run.id.to_text(), replayed=False)
            case AlreadySent(run=run):
                return SaleFound(sale_id=sale_id, run_id=run.id.to_text(), replayed=True)
            case KeyConflict(run=existing):
                return SaleFound(sale_id=sale_id, run_id=existing.id.to_text(), replayed=True)
            case MaybeKeyedSent():
                return await _find_sale_by_key(app, sale_id)  # the first call may or may not have committed
            case CallNotCommittedYet():
                return SalePending(sale_id=sale_id, note="transaction still open")
            case CallNotYetApplied():
                return SalePending(sale_id=sale_id, note="committed; waiting for deferred apply")
            case CallNotCommitted():
                return SaleRolledBack(sale_id=sale_id)
            case NotRead(TransientError()):
                continue
            case NotRead(refused):
                return SaleCheckFailed(sale_id=sale_id, code=refused.code, detail=refused.detail)
            case NotSent(refused):
                return SaleCheckFailed(sale_id=sale_id, code=refused.code, detail=refused.detail)

    return SalePending(sale_id=sale_id, note="database failover in progress; poll again")


async def repair_lost_direct_sale(
    app: AsyncPerennial,
    *,
    sale_id: str,
    lost_send_token: str,
) -> SaleReconcileOutcome:
    """Repairs a direct send of a sale that had no key: `app.repeat` gives the answer of the first call."""
    match fulfill_ticket_sale.parse_lost_send(lost_send_token):
        case Ok(lost):
            pass
        case Err(invalid):
            return SaleCheckFailed(sale_id=sale_id, code=invalid.code, detail=invalid.detail)

    match await app.repeat(lost):
        case Sent(run=run):
            return SaleFound(sale_id=sale_id, run_id=run.id.to_text(), replayed=False)
        case NotSent(RepeatRefusedFirstCallNotCommitted()):
            # The first call never committed, which is the fact SaleRolledBack names.
            return SaleRolledBack(sale_id=sale_id)
        case NotSent(refused):
            return SaleCheckFailed(sale_id=sale_id, code=refused.code, detail=refused.detail)
        case MaybeSent(OutcomeUnknowable(run_ids=run_ids)):
            # A send with no key has no key to look up, so the ids that the first call may have made
            # are the reconcile path that the outcome names.
            ids = ", ".join(run_id.to_text() for run_id in run_ids)
            return SaleCheckFailed(sale_id=sale_id, code="OUTCOME_UNKNOWABLE", detail=f"reconcile ids: {ids}")
        case MaybeSent() as still_lost:
            return SalePending(sale_id=sale_id, note=still_lost.to_text())
