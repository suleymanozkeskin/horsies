//! HTTP handlers of acme-billing, as plain async functions. Each returns a `Reply`.

use std::time::Duration;

use horsies::{
    CallAnswer, CallAnswerError, CallApplyRefusal, CallerConnection, CallerStatementError, Client,
    Deadline, DurableFunction, KeyedSendError, Once, ReadRefusal, Refusal, ReplyWaitError,
    SignalError, Task, TaskWaitError, WorkflowRunId,
};

use crate::clients::{AppConnection, DbError};
use crate::domain::{ChargeInput, FinanceApproval, InvoiceEmailInput, InvoiceInput, Reply};
use crate::shared::{ChargeError, DAY, FINANCE_APPROVAL, HOUR, INVOICE_STAGE};
use crate::tasks::payments::{ChargeCard, SendInvoiceEmail};
use crate::workflows::invoice_lifecycle::InvoiceLifecycle;

/// The app's driver connection, as horsies writes its rows through it in the caller's transaction.
impl CallerConnection for AppConnection {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        match self.run_statement(statement, params).await {
            Ok(rows) => Ok(rows),
            Err(error) => Err(CallerStatementError {
                sqlstate: error.sqlstate,
                message: error.message,
            }),
        }
    }
    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        match self.run_query(statement, params).await {
            Ok(rows) => Ok(rows),
            Err(error) => Err(CallerStatementError {
                sqlstate: error.sqlstate,
                message: error.message,
            }),
        }
    }
}

fn refused(refusal: &impl Refusal) -> Reply {
    Reply::new(
        503,
        [
            ("code", refusal.code().as_text().to_string()),
            ("retry", refusal.retry().as_text().to_string()),
        ],
    )
}

fn database_failed(error: DbError) -> Reply {
    Reply::new(
        500,
        [(
            "error",
            format!("database: {} {}", error.sqlstate, error.message),
        )],
    )
}

/// One transaction on the caller's connection: the invoice row, the email (written inline) and the keyed start
/// (deferred). After the commit, the answer of the deferred start.
pub async fn create_invoice(
    app: &Client,
    conn: &mut AppConnection,
    invoice: InvoiceInput,
) -> Reply {
    if let Err(error) = conn.run_statement("BEGIN", &[]).await {
        return database_failed(error);
    }
    let amount = invoice.amount_cents.to_string();
    let row = [
        invoice.invoice_id.as_str(),
        invoice.tenant_id.as_str(),
        amount.as_str(),
    ];
    let insert = "INSERT INTO invoices (id, tenant_id, amount_cents) VALUES ($1, $2, $3)";
    if let Err(error) = conn.run_statement(insert, &row).await {
        return database_failed(error);
    }
    let email = SendInvoiceEmail::call(InvoiceEmailInput {
        invoice_id: invoice.invoice_id.clone(),
        to_email: invoice.customer_email.clone(),
        subject: format!("Invoice {} created", invoice.invoice_id),
        body: "Your invoice is now being processed.".to_string(),
    });
    let key = Once::new(
        format!("invoice-{}", invoice.invoice_id),
        Duration::from_secs(7 * DAY),
    );
    let written = {
        let mut tx = app.transaction(&mut *conn);
        match tx.send(email).await {
            Ok(_) => tx.start_keyed(InvoiceLifecycle::call(invoice), key).await,
            Err(refusal) => Err(refusal),
        }
    };
    let call = match written {
        Ok(call) => call,
        Err(refusal) => {
            // A failed ROLLBACK leaves the transaction aborted; the server ends it with the connection.
            let _ = conn.run_statement("ROLLBACK", &[]).await;
            return refused(&refusal);
        }
    };
    if let Err(error) = conn.run_statement("COMMIT", &[]).await {
        return database_failed(error);
    }
    match app.call_answer(&call).await {
        Ok(CallAnswer::Applied(started)) => Reply::new(
            200,
            [
                ("run_id", started.run.id().to_text()),
                ("replayed", started.replayed.to_string()),
            ],
        ),
        Ok(CallAnswer::NotCommittedYet | CallAnswer::NotYetApplied) => {
            Reply::new(202, [("status", "accepted, not applied yet".to_string())])
        }
        Ok(CallAnswer::NotCommitted) => Reply::new(
            500,
            [(
                "error",
                "the transaction rolled back; the workflow did not start".to_string(),
            )],
        ),
        Err(CallAnswerError::Refused(CallApplyRefusal::KeyConflict(conflict))) => Reply::new(
            409,
            [(
                "error",
                format!(
                    "invoice key names another run: {}",
                    conflict.existing.to_text()
                ),
            )],
        ),
        Err(CallAnswerError::ApplyRefused(apply)) => {
            Reply::new(422, [("error", apply.cause.code().as_text().to_string())])
        }
        Err(other) => refused(&other),
    }
}

/// A keyed send, one repair of a lost reply, and a bounded wait.
pub async fn charge_one_off(app: &Client, charge: ChargeInput) -> Reply {
    let key = Once::new(
        format!("charge-{}", charge.invoice_id),
        Duration::from_secs(DAY),
    );
    let call =
        ChargeCard::call(charge).deadline(Deadline::every_attempt(Duration::from_secs(HOUR)));
    let run = match app.send_keyed(call, key).await {
        Ok(sent) => sent.run,
        Err(KeyedSendError::KeyConflict(conflict)) => {
            return Reply::new(
                409,
                [(
                    "error",
                    format!("already charged in run {}", conflict.existing.to_text()),
                )],
            );
        }
        Err(KeyedSendError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(repaired) => repaired.answer.run,
            Err(refusal) => return refused(&refusal),
        },
        Err(other) => return refused(&other),
    };
    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(receipt) => Reply::new(200, [("charge_id", receipt.charge_id)]),
        Err(TaskWaitError::Failed(ChargeError::CardDeclined { decline_code })) => {
            Reply::new(402, [("error", format!("card declined: {decline_code}"))])
        }
        Err(TaskWaitError::Failed(ChargeError::GatewayTimeout { .. })) => {
            Reply::new(504, [("error", "payment gateway timed out".to_string())])
        }
        Err(TaskWaitError::SystemFailure(failure)) => {
            Reply::new(500, [("error", format!("{:?}", failure.code))])
        }
        Err(TaskWaitError::WaitTimedOut(_)) => Reply::new(
            202,
            [
                ("status", "pending".to_string()),
                ("run_id", run.id().to_text()),
            ],
        ),
        Err(TaskWaitError::Cancelled(_) | TaskWaitError::DeadlinePassed(_)) => Reply::new(
            504,
            [(
                "error",
                "charge cancelled or its deadline passed".to_string(),
            )],
        ),
        Err(TaskWaitError::ValueErased(erased)) => refused(&erased),
        Err(TaskWaitError::Refused(refusal)) => refused(&refusal),
    }
}

/// Sends the approval signal to the invoice run and waits for its reply.
pub async fn approve_invoice(
    app: &Client,
    run_id: &str,
    invoice_id: &str,
    approval: FinanceApproval,
) -> Reply {
    let run = match WorkflowRunId::parse(run_id) {
        Ok(id) => InvoiceLifecycle::ref_of(id),
        Err(_invalid) => return Reply::new(400, [("error", "invalid run id".to_string())]),
    };
    let dedup_key = format!("approval-{invoice_id}-{}", approval.reviewer);
    let signal = FINANCE_APPROVAL
        .with(approval)
        .match_key(invoice_id)
        .dedup_key(dedup_key);
    let sent = match app.signal(&run, signal).await {
        Ok(sent) => sent,
        Err(SignalError::RunNotFound(_)) => {
            return Reply::new(404, [("error", "invoice run not found".to_string())])
        }
        Err(other) => return refused(&other),
    };
    match app.wait_reply(&sent, Duration::from_secs(10)).await {
        Ok(ack) => Reply::new(
            200,
            [
                ("accepted", ack.accepted.to_string()),
                ("recorded_by", ack.recorded_by),
            ],
        ),
        Err(ReplyWaitError::WaitTimedOut(_)) => Reply::new(
            202,
            [("status", "buffered, waiting for the workflow".to_string())],
        ),
        Err(ReplyWaitError::ReplyNotComing(not_coming)) => Reply::new(
            409,
            [(
                "error",
                format!("no reply will come: {:?}", not_coming.cause),
            )],
        ),
        Err(ReplyWaitError::ValueErased(erased)) => refused(&erased),
        Err(ReplyWaitError::Refused(refusal)) => refused(&refusal),
    }
}

/// The run state and the latest published stage. "Not published yet" is an answer (`None`), not a refusal.
pub async fn invoice_status(app: &Client, run_id: &str) -> Reply {
    let run = match WorkflowRunId::parse(run_id) {
        Ok(id) => InvoiceLifecycle::ref_of(id),
        Err(_invalid) => return Reply::new(400, [("error", "invalid run id".to_string())]),
    };
    let state = match app.state(&run).await {
        Ok(state) => format!("{:?}", state.state),
        Err(ReadRefusal::RunNotFound(_)) => {
            return Reply::new(404, [("error", "invoice run not found".to_string())])
        }
        Err(other) => return refused(&other),
    };
    match app.published(&run, INVOICE_STAGE).await {
        Ok(Some(stage)) => Reply::new(
            200,
            [("state", state), ("stage", stage.as_text().to_string())],
        ),
        Ok(None) => Reply::new(200, [("state", state), ("stage", "STARTING".to_string())]),
        Err(refusal) => refused(&refusal),
    }
}
