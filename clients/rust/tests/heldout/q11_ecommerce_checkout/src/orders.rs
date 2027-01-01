use std::time::Duration;

use perennial::{
    AnyHeldCall, CallerConnection, CallerStatementError, Client, DriverFailureCause,
    DurableFunction, DurableRunRef, EncodedWorkflowRunRef, HeldAnswer, HeldKeyedStart,
    KeyedStartOutcome, Once, PublishedReadAnswer, Reason, ReasonCode, RetryCondition, StartHeld,
    WorkflowRunId,
};

use super::domain::{
    CheckoutInput, CheckoutOpsError, CheckoutOutput, CheckoutStage, OrderRecord, OrderRunStatus,
    checkout_idempotency_key,
};
use super::workflow::{CHECKOUT_STAGE, CheckoutError, CheckoutWorkflow};

pub const ORDERS_APP_DATABASE: &str = "orders";

/// The code of a saved order handle that is not the held keyed start of a checkout run.
const SAVED_HANDLE_NOT_A_CHECKOUT_START: &str = "SAVED_HANDLE_NOT_A_CHECKOUT_START";

type CheckoutRun = DurableRunRef<CheckoutInput, CheckoutOutput, CheckoutError>;

fn to_ops_error(reason: &impl Reason) -> CheckoutOpsError {
    CheckoutOpsError {
        code: reason.code().text().to_string(),
        retry_guidance: reason.retry().text().to_string(),
        detail: reason.detail().map(str::to_owned),
    }
}

fn statement_error(err: CallerStatementError) -> CheckoutOpsError {
    CheckoutOpsError {
        code: match err.cause {
            DriverFailureCause::RefusedByDatabase { sqlstate } => sqlstate.to_string(),
            DriverFailureCause::ConnectionLost => {
                ReasonCode::DatabaseConnectionLost.text().to_string()
            }
            DriverFailureCause::DriverFailed => ReasonCode::CallerDriverFailed.text().to_string(),
        },
        retry_guidance: RetryCondition::AfterCallerTransactionRestart
            .text()
            .to_string(),
        detail: Some(err.message),
    }
}

fn saved_handle_error(detail: String) -> CheckoutOpsError {
    CheckoutOpsError {
        code: SAVED_HANDLE_NOT_A_CHECKOUT_START.to_string(),
        retry_guidance: RetryCondition::Never.text().to_string(),
        detail: Some(detail),
    }
}

/// The checkout start held in the orders database's outbox: its pre-assigned run, the held call, and the stored
/// text of the held call.
pub struct SavedOrderStart {
    pub held_call_text: String,
    pub held: StartHeld<CheckoutRun, HeldKeyedStart<CheckoutRun>>,
}

/// Inserts the order and holds the checkout start in the caller's open orders-database transaction (one outbox
/// row), so the order and the start commit together or not at all. The text of the held call is saved on the order
/// row, so a dropped network reply can be reconciled later from the order alone.
pub async fn save_order_and_start_checkout<C: CallerConnection>(
    app: &Client,
    conn: &mut C,
    order: &OrderRecord,
) -> Result<SavedOrderStart, CheckoutOpsError> {
    let total_text = order.total_cents.to_string();
    conn.execute(
        "INSERT INTO orders (order_id, customer_id, total_cents) VALUES ($1, $2, $3)",
        &[&order.order_id, &order.customer_id, &total_text],
    )
    .await
    .map_err(statement_error)?;

    let input = CheckoutInput {
        order_id: order.order_id.clone(),
        customer_id: order.customer_id.clone(),
        items: order.items.clone(),
        total_cents: order.total_cents,
        shipping_address: order.shipping_address.clone(),
    };
    let key = Once::keep(
        checkout_idempotency_key(&order.order_id),
        Duration::from_secs(7 * 86_400),
    );

    // On a separate app database every call is held: Perennial applies it after the commit. A failed call leaves the
    // caller transaction able only to roll back.
    let mut tx = app.transaction_in(conn, ORDERS_APP_DATABASE);
    let held = match tx
        .after_commit()
        .start_keyed(CheckoutWorkflow::call(input), key)
        .await
    {
        Ok(held) => held,
        Err(reason) => return Err(to_ops_error(&reason)),
    };

    let held_call_text = held.call.to_string();
    conn.execute(
        "UPDATE orders SET checkout_call_handle = $1 WHERE order_id = $2",
        &[&held_call_text, &order.order_id],
    )
    .await
    .map_err(statement_error)?;

    Ok(SavedOrderStart {
        held_call_text,
        held,
    })
}

/// Reads the typed answer of the held checkout start after the transaction commits.
pub async fn read_typed_start_answer(
    app: &Client,
    held: &StartHeld<CheckoutRun, HeldKeyedStart<CheckoutRun>>,
) -> Result<OrderRunStatus, CheckoutOpsError> {
    match app.held_answer(&held.call).await {
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::Started(started))) => {
            Ok(OrderRunStatus::Exists {
                run_id_text: started.run.id().to_string(),
            })
        }
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::AlreadyStarted(already))) => {
            Ok(OrderRunStatus::Exists {
                run_id_text: already.run.id().to_string(),
            })
        }
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::KeyConflict(conflict))) => {
            Ok(OrderRunStatus::KeyHeldByAnotherRequest {
                run_id_text: conflict.run.id().to_string(),
            })
        }
        Ok(HeldAnswer::CallNotCommittedYet) => Ok(OrderRunStatus::CommitPending),
        Ok(HeldAnswer::CallNotYetApplied) => Ok(OrderRunStatus::ApplyingAfterCommit),
        Ok(HeldAnswer::CallNotCommitted) => Ok(OrderRunStatus::OrderRolledBack),
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::NotStarted(reason))) => {
            Err(to_ops_error(&reason))
        }
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::MaybeKeyedStarted(maybe))) => {
            Err(to_ops_error(&maybe.reason))
        }
        Err(reason) => Err(to_ops_error(&reason)),
    }
}

/// The run id text of a checkout run read back from a saved handle. A graph run is not a checkout run.
fn checkout_run_id_text(run: &EncodedWorkflowRunRef) -> Result<String, CheckoutOpsError> {
    match run {
        EncodedWorkflowRunRef::DurableFunction(durable) => Ok(durable.id().to_string()),
        EncodedWorkflowRunRef::Graph(graph) => Err(saved_handle_error(format!(
            "the saved handle started graph run {}",
            graph.id()
        ))),
    }
}

/// Learns whether the checkout run exists purely from the saved order row after a dropped reply. The stored text
/// reads back as a held keyed start with its values encoded; its answer names the run.
pub async fn reconcile_order_from_saved_row(
    app: &Client,
    saved_call_handle: &str,
) -> Result<OrderRunStatus, CheckoutOpsError> {
    let held_start = match saved_call_handle
        .parse::<AnyHeldCall>()
        .map_err(|err| to_ops_error(&err))?
    {
        AnyHeldCall::StartKeyed(held_start) => held_start,
        other => {
            return Err(saved_handle_error(format!(
                "the saved handle is a held call of another verb: {other:?}"
            )));
        }
    };
    match app.held_answer(&held_start).await {
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::Started(started))) => {
            Ok(OrderRunStatus::Exists {
                run_id_text: checkout_run_id_text(&started.run)?,
            })
        }
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::AlreadyStarted(already))) => {
            Ok(OrderRunStatus::Exists {
                run_id_text: checkout_run_id_text(&already.run)?,
            })
        }
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::KeyConflict(conflict))) => {
            Ok(OrderRunStatus::KeyHeldByAnotherRequest {
                run_id_text: checkout_run_id_text(&conflict.run)?,
            })
        }
        Ok(HeldAnswer::CallNotCommittedYet) => Ok(OrderRunStatus::CommitPending),
        Ok(HeldAnswer::CallNotYetApplied) => Ok(OrderRunStatus::ApplyingAfterCommit),
        Ok(HeldAnswer::CallNotCommitted) => Ok(OrderRunStatus::OrderRolledBack),
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::NotStarted(reason))) => {
            Err(to_ops_error(&reason))
        }
        Ok(HeldAnswer::Resolved(KeyedStartOutcome::MaybeKeyedStarted(maybe))) => {
            Err(to_ops_error(&maybe.reason))
        }
        Err(reason) => Err(to_ops_error(&reason)),
    }
}

/// Reads the current checkout stage for the shop page using a sender-only client (no worker needed). `None`: the
/// run has not published a stage yet.
pub async fn read_shop_page_stage(
    web_app: &Client,
    run_id_text: &str,
) -> Result<Option<CheckoutStage>, CheckoutOpsError> {
    let id: WorkflowRunId = run_id_text.parse().map_err(|err| to_ops_error(&err))?;
    let run_ref = CheckoutWorkflow::ref_of(id);
    match web_app.published(&run_ref, CHECKOUT_STAGE).await {
        Ok(PublishedReadAnswer::Published(stage)) => Ok(Some(stage)),
        Ok(PublishedReadAnswer::NotPublishedYet) => Ok(None),
        Err(reason) => Err(to_ops_error(&reason)),
    }
}
