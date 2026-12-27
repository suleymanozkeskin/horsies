//! HTTP handlers of acme-billing, as plain async functions. The web framework calls them; each
//! returns a `Reply`.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    Client, DurableFunction, DurableRunRef, Graph, InvalidCall, KeyedSendOutcome,
    KeyedSignalOutcome, Once, PublishedReadAnswer, Reason, ReasonCode, ReplyWaitAnswer,
    RequestEndOutcome, RetryCondition, RunRef, ScheduleCreateOutcome, SendOutcome, Signaled,
    StartBy, StartOutcome, StartedOnCommit, Task, TaskRunRef, WaitAnswer, WaitError, WorkflowRunId,
    WorkflowRunState,
    sets::{ParseInvalid, StartReason},
};
use tokio_postgres::types::ToSql;

use crate::schedules::enable_tenant_reconcile;
use crate::shared::{
    ApprovalAck, ChargeError, ChargeInput, ChargeReceipt, FINANCE_APPROVAL, FinanceApproval,
    INVOICE_STAGE, InvoiceEmailInput, InvoiceError, InvoiceInput, InvoiceReceipt, ReconcileInput,
};
use crate::tasks::payments::{ChargeCard, SendInvoiceEmail};
use crate::workflows::invoice_lifecycle::InvoiceLifecycle;
use crate::workflows::nightly_reconcile::NightlyReconcile;

// language rule: Rust runs no code when a module loads. So the HTTP server builds its client once
// with `create_api_app` (app.rs), the web framework keeps it as its state, and each handler takes
// it as `app`.

const CHARGE_WAIT: Duration = Duration::from_secs(30);
const REPLY_WAIT: Duration = Duration::from_secs(10);
/// An invoice run that is still open this long after an end request ends cancelled.
const END_WINDOW: Duration = Duration::from_hours(1);

type ChargeRun = TaskRunRef<ChargeInput, ChargeReceipt, ChargeError>;
// A durable-function run and a graph run have their own ref types, DurableRunRef and
// GraphRunRef. request_end takes only a DurableRunRef, so a graph run there fails the build.
type InvoiceRun = DurableRunRef<InvoiceInput, InvoiceReceipt, InvoiceError>;
// Every answer is on the Ok side (a #[must_use] answer enum when a call has more than one), and
// every failure is on the Err side: Err(_) never takes an answer, and `?` never passes one on.

/// The response of an HTTP handler: a status code and text fields.
#[derive(Debug, Clone)]
pub struct Reply {
    pub status: u16,
    pub body: BTreeMap<String, String>,
}

impl Reply {
    pub fn new<const N: usize>(status: u16, fields: [(&str, String); N]) -> Reply {
        let body = fields
            .into_iter()
            .map(|(name, text)| (name.to_string(), text))
            .collect();
        Reply { status, body }
    }

    /// The same reply with one more text field.
    pub fn with(mut self, name: &str, text: String) -> Reply {
        self.body.insert(name.to_string(), text);
        self
    }
}

/// The answer of the service to a reason. It follows what must change before a second try can
/// work, so a new reason gets its answer without a change here.
fn reply_for(reason: &impl Reason) -> Reply {
    let code = reason.code();
    // language rule: a generic reason has no type to match, so the one exact arm reads the code.
    if code == ReasonCode::RunNotFound {
        // This service tells "not found" apart from "gone for good".
        return Reply::new(404, [("error", code.to_string())]);
    }
    match reason.retry() {
        // The call is wrong.
        RetryCondition::AfterCallChange => {
            let reply = Reply::new(400, [("error", code.to_string())]);
            match reason.detail() {
                Some(detail) => reply.with("detail", detail.to_string()),
                None => reply,
            }
        }
        // The target is gone for good.
        RetryCondition::Never => Reply::new(410, [("error", code.to_string())]),
        // Not now: the target must change first.
        RetryCondition::AfterTargetStateChange => Reply::new(409, [("error", code.to_string())]),
        // It may have happened.
        RetryCondition::OnlyAsRepeat | RetryCondition::ReconcileByIds => {
            let status = "not confirmed yet".to_string();
            Reply::new(202, [("status", status), ("error", code.to_string())])
        }
        // The same call later can work.
        RetryCondition::Later
        | RetryCondition::SameCallAgain
        | RetryCondition::SameCallReadsTheState
        | RetryCondition::AfterDeploymentChange
        | RetryCondition::AfterCallerTransactionRestart => {
            Reply::new(503, [("error", code.to_string())])
        }
    }
}

/// The answer of a handler whose only call is a send.
fn reply_for_send<R: RunRef>(outcome: SendOutcome<R>) -> Reply {
    match outcome {
        SendOutcome::Sent(sent) => Reply::new(202, [("run_id", sent.run.id().to_string())]),
        SendOutcome::NotSent(reason) => reply_for(&reason),
        SendOutcome::MaybeSent(maybe) => {
            let status = "not confirmed yet".to_string();
            Reply::new(
                202,
                [("run_id", maybe.run.id().to_string()), ("status", status)],
            )
        }
    }
}

/// The invoice run that a run id text names.
fn invoice_run(run_id: &str) -> Result<InvoiceRun, InvalidCall<ParseInvalid>> {
    let id: WorkflowRunId = run_id.parse()?;
    // language rule: `ref` is a Rust keyword, so the method is ref_of.
    Ok(InvoiceLifecycle::ref_of(id))
}

/// The invoice row, its first email and its run commit together, or not at all.
pub async fn create_invoice(
    app: &Client,
    conn: &mut tokio_postgres::Client,
    invoice: InvoiceInput,
) -> Reply {
    let mut db = match conn.transaction().await {
        Ok(db) => db,
        Err(error) => return database_failed(&error),
    };
    let insert = "INSERT INTO invoices (id, tenant_id, amount_cents) VALUES ($1, $2, $3) \
                  ON CONFLICT (id) DO NOTHING";
    let params: [&(dyn ToSql + Sync); 3] = [
        &invoice.invoice_id,
        &invoice.tenant_id,
        &invoice.amount_cents,
    ];
    let inserted = match db.execute(insert, &params).await {
        Ok(count) => count,
        Err(error) => return database_failed(&error),
    };
    // The primary key stops a second request here, so the start needs no key.
    if inserted == 0 {
        return Reply::new(
            409,
            [("error", format!("invoice {} exists", invoice.invoice_id))],
        );
    }
    // A return from here on drops `db`, and the drop rolls the transaction back. After a failed
    // call, the transaction can only roll back.
    let mut tx = app.transaction(&mut db);
    // A call in a caller transaction has one failed fact (it was not written), so its Err is the
    // reason itself. The send and the start have no key, so both are written in the transaction
    // (SentOnCommit, StartedOnCommit): each run exists if and only if the transaction commits.
    let email = SendInvoiceEmail::call(created_email(&invoice));
    if let Err(reason) = tx.now().send(email).await {
        return reply_for(&reason);
    }
    let StartedOnCommit { run, .. } = match tx.now().start(InvoiceLifecycle::call(invoice)).await {
        Ok(written) => written,
        Err(reason) => return reply_for(&reason),
    };
    match db.commit().await {
        Ok(()) => Reply::new(201, [("run_id", run.id().to_string())]),
        Err(error) => database_failed(&error),
    }
}

// language rule: the Rust driver gives each statement a Result where the Python driver raises, so
// a failed statement answers 500 here.
fn database_failed(error: &tokio_postgres::Error) -> Reply {
    Reply::new(500, [("error", format!("database: {error}"))])
}

/// Sends an invoice email again, when the customer asks for it.
pub async fn resend_invoice_email(app: &Client, email: InvoiceEmailInput) -> Reply {
    reply_for_send(app.send(SendInvoiceEmail::call(email)).await)
}

/// A keyed charge, then a bounded wait for its result.
pub async fn charge_one_off(app: &Client, charge: ChargeInput) -> Reply {
    let key = Once::keep(
        format!("charge-{}", charge.invoice_id),
        Duration::from_hours(24),
    );
    let start_by = StartBy::EveryAttempt(Duration::from_hours(1));
    match app
        .send_keyed(ChargeCard::call(charge).start_by(start_by), key)
        .await
    {
        KeyedSendOutcome::Sent(sent) => charge_result(app, &sent.run).await,
        KeyedSendOutcome::AlreadySent(already) => charge_result(app, &already.run).await,
        KeyedSendOutcome::KeyConflict(other) => {
            let error = "this invoice has a charge with another input".to_string();
            Reply::new(
                409,
                [("error", error), ("run_id", other.run.id().to_string())],
            )
        }
        KeyedSendOutcome::NotSent(reason) => reply_for(&reason),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => {
            reply_for(&maybe.reason).with("run_id", maybe.run.id().to_string())
        }
    }
}

/// Waits a bounded time for the result of a charge run.
async fn charge_result(app: &Client, run: &ChargeRun) -> Reply {
    match app.wait(run, CHARGE_WAIT).await {
        Ok(WaitAnswer::Completed(receipt)) => Reply::new(200, [("charge_id", receipt.charge_id)]),
        Ok(WaitAnswer::StillOpen(_)) => {
            let status = "charging".to_string();
            Reply::new(202, [("run_id", run.id().to_string()), ("status", status)])
        }
        Err(WaitError::Failed(ChargeError::CardDeclined { decline_code })) => {
            Reply::new(402, [("error", format!("card declined: {decline_code}"))])
        }
        Err(WaitError::Failed(ChargeError::GatewayTimeout { .. })) => Reply::new(
            504,
            [("error", "the payment gateway timed out".to_string())],
        ),
        Err(WaitError::NotCompleted(failure)) => {
            Reply::new(500, [("error", failure.reason.code().to_string())])
        }
        Err(WaitError::NotRead(reason)) => reply_for(&reason),
    }
}

/// Sends the finance decision to the invoice run, then waits for its reply.
pub async fn approve_invoice(
    app: &Client,
    run_id: &str,
    invoice_id: &str,
    approval: FinanceApproval,
) -> Reply {
    let run = match invoice_run(run_id) {
        Ok(run) => run,
        Err(invalid) => return reply_for(&invalid),
    };
    let dedup_key = format!("approval-{invoice_id}-{}", approval.reviewer);
    let signal = FINANCE_APPROVAL
        .with_match_key(approval, invoice_id)
        .dedup_key(dedup_key);
    // language rule: the names in one Rust or-pattern bind one type, so NotSignaled(reason) and
    // MaybeKeyedSignaled(maybe) take two arms.
    match app.signal(&run, signal).await {
        KeyedSignalOutcome::Signaled(signaled) => decision_reply(app, &signaled).await,
        KeyedSignalOutcome::NotSignaled(reason) => reply_for(&reason),
        KeyedSignalOutcome::MaybeKeyedSignaled(maybe) => reply_for(&maybe.reason),
    }
}

/// Waits a bounded time for the reply of the invoice run to a finance decision.
async fn decision_reply(app: &Client, signaled: &Signaled<ApprovalAck>) -> Reply {
    match app.wait_reply(signaled, REPLY_WAIT).await {
        Ok(ReplyWaitAnswer::Replied(ack)) => {
            let accepted = ack.accepted.to_string();
            Reply::new(
                200,
                [("accepted", accepted), ("recorded_by", ack.recorded_by)],
            )
        }
        Ok(ReplyWaitAnswer::ReplyNotComing(not_coming)) => Reply::new(
            409,
            [("error", format!("no reply will come: {}", not_coming.cause))],
        ),
        Ok(ReplyWaitAnswer::StillOpen(_)) => {
            let status = "the decision is delivered; no reply yet".to_string();
            Reply::new(202, [("status", status)])
        }
        // One failed fact: the reply could not be read.
        Err(reason) => reply_for(&reason),
    }
}

/// Asks the invoice run to end. At its approval wait the run ends itself; a run still open at the
/// end of the window ends cancelled.
pub async fn cancel_invoice(app: &Client, run_id: &str, note: &str) -> Reply {
    let run = match invoice_run(run_id) {
        Ok(run) => run,
        Err(invalid) => return reply_for(&invalid),
    };
    // A command gives one flat outcome: its answers, NotApplied(N) with the reason set N of that
    // command, and MaybeApplied.
    match app.request_end(&run, END_WINDOW, note).await {
        RequestEndOutcome::EndRequestRecorded { .. }
        | RequestEndOutcome::EarlierEndRequestKept { .. } => {
            Reply::new(202, [("status", "end requested".to_string())])
        }
        RequestEndOutcome::NotApplied(reason) => reply_for(&reason),
        RequestEndOutcome::MaybeApplied(maybe) => reply_for(&maybe.reason),
    }
}

/// The text of a workflow run state for the status reply.
fn run_state_text(status: &WorkflowRunState) -> String {
    match status {
        WorkflowRunState::Open(open) => format!("{:?}", open.code),
        WorkflowRunState::Paused(_) => "Paused".to_string(),
        WorkflowRunState::Quarantined(quarantined) => format!("{:?}", quarantined.code),
        WorkflowRunState::QuarantinedWhilePaused(_) => "QuarantinedWhilePaused".to_string(),
        WorkflowRunState::Ended(ended) => format!("{:?}", ended.end),
    }
}

/// The run state and the latest published stage. "Not published yet" is a fact, not a failure.
pub async fn invoice_status(app: &Client, run_id: &str) -> Reply {
    let run = match invoice_run(run_id) {
        Ok(run) => run,
        Err(invalid) => return reply_for(&invalid),
    };
    // The state read gives Ok(state) or Err(reason). The published read gives
    // Ok(PublishedReadAnswer::Published(v)), Ok(PublishedReadAnswer::NotPublishedYet) or Err(reason).
    let state = match app.state(&run).await {
        Ok(found) => run_state_text(&found.state),
        Err(reason) => return reply_for(&reason),
    };
    match app.published(&run, INVOICE_STAGE).await {
        Ok(PublishedReadAnswer::Published(stage)) => Reply::new(
            200,
            [("state", state), ("stage", stage.as_text().to_string())],
        ),
        Ok(PublishedReadAnswer::NotPublishedYet) => {
            Reply::new(200, [("state", state), ("stage", "STARTING".to_string())])
        }
        Err(reason) => reply_for(&reason),
    }
}

/// Starts a reconciliation of one tenant now, outside the nightly schedule.
pub async fn reconcile_now(app: &Client, tenant_id: &str, account_ids: Vec<String>) -> Reply {
    let input = ReconcileInput {
        tenant_id: tenant_id.to_string(),
        account_ids,
    };
    match app.start(NightlyReconcile::call(input)).await {
        StartOutcome::Started(started) => {
            Reply::new(202, [("run_id", started.run.id().to_string())])
        }
        StartOutcome::NotStarted(StartReason::RunLimitFull(_)) => {
            let error = format!("a reconciliation of tenant {tenant_id} is open; try later");
            Reply::new(429, [("error", error)])
        }
        StartOutcome::NotStarted(reason) => reply_for(&reason),
        StartOutcome::MaybeStarted(maybe) => {
            let status = "not confirmed yet".to_string();
            Reply::new(
                202,
                [("run_id", maybe.run.id().to_string()), ("status", status)],
            )
        }
    }
}

/// Gives one tenant its own nightly reconciliation schedule.
pub async fn enable_nightly_reconcile(
    app: &Client,
    tenant_id: &str,
    account_ids: Vec<String>,
) -> Reply {
    match enable_tenant_reconcile(app, tenant_id, account_ids).await {
        ScheduleCreateOutcome::ScheduleCreated { name, .. } => {
            Reply::new(201, [("schedule", name)])
        }
        ScheduleCreateOutcome::ScheduleAlreadyCreated { name, .. } => {
            Reply::new(200, [("schedule", name)])
        }
        ScheduleCreateOutcome::ScheduleNameTaken => {
            let error = format!("tenant {tenant_id} has another nightly reconciliation");
            Reply::new(409, [("error", error)])
        }
        ScheduleCreateOutcome::ScheduleNotCreated(reason) => reply_for(&reason),
        ScheduleCreateOutcome::MaybeScheduleCreated(maybe) => reply_for(&maybe.reason),
    }
}

fn created_email(invoice: &InvoiceInput) -> InvoiceEmailInput {
    InvoiceEmailInput {
        invoice_id: invoice.invoice_id.clone(),
        to_email: invoice.customer_email.clone(),
        subject: format!("Invoice {} created", invoice.invoice_id),
        body: "Your invoice is now being processed.".to_string(),
    }
}
