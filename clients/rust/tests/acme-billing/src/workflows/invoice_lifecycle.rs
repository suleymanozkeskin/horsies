//! The invoice durable function: finance approval with a reply, an end request, a charge notice
//! and a sleep, the charge, the ledger posting with a refund when the ledger refuses it, and a
//! receipt email.

use std::time::Duration;

use horsies::{
    DurableFunction, DurableFunctionSpec, EndHook, EndRequest, Execution, FirstOf2, Retention,
    RunStop, StepError, Task, WorkflowContext,
};

use crate::shared::{
    ApprovalAck, ChargeError, ChargeInput, ChargeReceipt, FINANCE_APPROVAL, INVOICE_STAGE,
    InvoiceEmailInput, InvoiceError, InvoiceInput, InvoiceReceipt, InvoiceStage, LedgerPostError,
    PaymentPosting, RefundError, RefundInput, WORKFLOWS,
};
use crate::tasks::payments::{
    ChargeCard, EmitInvoiceMetrics, PostPayment, RefundCharge, SendInvoiceEmail,
};

const APPROVAL_THRESHOLD_CENTS: i64 = 100_000;
pub const APPROVAL_WINDOW: Duration = Duration::from_hours(24);
/// The customer gets notice this many days before the card is charged.
const CHARGE_NOTICE_DAYS: u64 = 2;
pub const CHARGE_NOTICE: Duration = Duration::from_hours(CHARGE_NOTICE_DAYS * 24);

pub struct InvoiceLifecycle;

// language rule: #[horsies::workflow] scans the body at compile time (clock, randomness, network,
// files, concurrency) and writes the facts that `horsies check` reads.
#[horsies::workflow]
impl DurableFunction for InvoiceLifecycle {
    const NAME: &'static str = "invoice_lifecycle";
    const VERSION: u16 = 1;
    type Input = InvoiceInput;
    type Output = InvoiceReceipt;
    type Error = InvoiceError;

    // DurableFunctionSpec and GraphSpec take the decisions in new(..), as TaskSpec does; each
    // default is a builder call.
    fn spec() -> DurableFunctionSpec<Self> {
        let on_end = EndHook::task(
            EmitInvoiceMetrics::definition(),
            Some(Duration::from_hours(1)),
        );
        DurableFunctionSpec::new(Execution::Shared, Duration::from_hours(7 * 24))
            .queue(WORKFLOWS)
            .retention(Retention::days(90))
            .signal(FINANCE_APPROVAL)
            .publish(INVOICE_STAGE)
            .end_hook(on_end)
            .other_target(SendInvoiceEmail::definition())
            .other_target(ChargeCard::definition())
            .other_target(PostPayment::definition())
            .other_target(RefundCharge::definition())
    }

    async fn run(
        ctx: WorkflowContext,
        input: InvoiceInput,
    ) -> Result<InvoiceReceipt, RunStop<InvoiceError>> {
        if input.amount_cents >= APPROVAL_THRESHOLD_CENTS {
            finance_approval(&ctx, &input).await?;
        }

        // No charge without a notice. A failed notice ends the run as failed, and its cause names
        // this step. `?` compiles here only because the email task declares no error.
        ctx.run_step(SendInvoiceEmail::step_call(charge_notice(&input)))
            .await?;
        ctx.publish(INVOICE_STAGE, InvoiceStage::ChargeNoticeSent)
            .await;
        ctx.sleep(CHARGE_NOTICE).await;

        ctx.publish(INVOICE_STAGE, InvoiceStage::Charging).await;
        let charge = ChargeInput {
            invoice_id: input.invoice_id.clone(),
            customer_id: input.customer_id.clone(),
            amount_cents: input.amount_cents,
        };
        let receipt = match ctx.run_step(ChargeCard::step_call(charge)).await {
            Ok(receipt) => receipt,
            Err(StepError::Failed(ChargeError::CardDeclined { decline_code })) => {
                ctx.publish(INVOICE_STAGE, InvoiceStage::Declined).await;
                return Err(InvoiceError::PaymentDeclined { decline_code }.into());
            }
            Err(StepError::Failed(ChargeError::GatewayTimeout { provider })) => {
                ctx.publish(INVOICE_STAGE, InvoiceStage::PaymentUnavailable)
                    .await;
                return Err(InvoiceError::PaymentUnavailable { provider }.into());
            }
            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
        };

        let posting = PaymentPosting {
            tenant_id: input.tenant_id.clone(),
            invoice_id: input.invoice_id.clone(),
            charge_id: receipt.charge_id.clone(),
            amount_cents: receipt.amount_cents,
        };
        match ctx.run_step(PostPayment::step_call(posting)).await {
            Ok(_entry) => {}
            Err(StepError::Failed(LedgerPostError::LedgerRejected { reason })) => {
                return Err(refund_unposted_charge(&ctx, &receipt, reason).await);
            }
            // The charge stays. The failed run names this step, and the nightly reconciliation
            // shows the gap.
            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
        }

        // The receipt email is a run of its own: this run does not wait for it, and a failed send
        // changes nothing.
        // language rule: `let _ =` is the deliberate discard, and the compiler sees it, so Rust
        // needs no ignore(..).
        let _ = ctx
            .send(SendInvoiceEmail::call(receipt_email(&input, &receipt)))
            .await;
        ctx.publish(INVOICE_STAGE, InvoiceStage::Paid).await;
        Ok(InvoiceReceipt {
            invoice_id: input.invoice_id,
            charge_id: receipt.charge_id,
        })
    }
}

/// Waits for the finance decision on a high-value invoice, and replies to it. A denial, an end
/// request or the end of the window stops the run.
async fn finance_approval(
    ctx: &WorkflowContext,
    input: &InvoiceInput,
) -> Result<(), RunStop<InvoiceError>> {
    ctx.publish(INVOICE_STAGE, InvoiceStage::AwaitingFinanceApproval)
        .await;
    let approval = FINANCE_APPROVAL.arrival_matching(&input.invoice_id);
    // language rule: Rust has no union of the member types, so the first of two members comes as
    // FirstOf2, with one variant per member in order.
    match ctx
        .wait_first((approval, EndRequest::arrival()), APPROVAL_WINDOW)
        .await
    {
        FirstOf2::First(approval) => {
            let ack = ApprovalAck {
                accepted: true,
                recorded_by: "invoice_lifecycle".to_string(),
            };
            ctx.reply(&approval, ack).await;
            if approval.payload.approved {
                return Ok(());
            }
            ctx.publish(INVOICE_STAGE, InvoiceStage::Denied).await;
            let by = approval.payload.reviewer;
            Err(InvoiceError::ApprovalDenied { by }.into())
        }
        FirstOf2::Second(request) => {
            ctx.publish(INVOICE_STAGE, InvoiceStage::Cancelled).await;
            // end_run_cancelled() gives the RunStop of a cancelled end.
            Err(request.end_run_cancelled())
        }
        FirstOf2::TimeReached(_) => {
            ctx.publish(INVOICE_STAGE, InvoiceStage::ApprovalExpired)
                .await;
            Err(InvoiceError::ApprovalExpired.into())
        }
    }
}

/// The ledger refused the payment, so the charge goes back to the customer. The run ends here in
/// every case.
async fn refund_unposted_charge(
    ctx: &WorkflowContext,
    receipt: &ChargeReceipt,
    ledger_reason: String,
) -> RunStop<InvoiceError> {
    let refund = RefundInput {
        charge_id: receipt.charge_id.clone(),
        reason: format!("the ledger refused the payment: {ledger_reason}"),
    };
    match ctx.run_step(RefundCharge::step_call(refund)).await {
        Ok(_refund) => {
            ctx.publish(INVOICE_STAGE, InvoiceStage::Refunded).await;
            InvoiceError::PaymentReversed {
                reason: ledger_reason,
            }
            .into()
        }
        Err(StepError::Failed(RefundError::RefundRejected { reason })) => {
            ctx.publish(INVOICE_STAGE, InvoiceStage::RefundRejected)
                .await;
            let charge_id = receipt.charge_id.clone();
            InvoiceError::ReversalRejected { charge_id, reason }.into()
        }
        Err(StepError::NotCompleted(failure)) => failure.into(),
    }
}

fn charge_notice(input: &InvoiceInput) -> InvoiceEmailInput {
    InvoiceEmailInput {
        invoice_id: input.invoice_id.clone(),
        to_email: input.customer_email.clone(),
        subject: format!(
            "Invoice {}: your card is charged in {CHARGE_NOTICE_DAYS} days",
            input.invoice_id
        ),
        body: format!("Amount: ${:.2}", input.amount_cents as f64 / 100.0),
    }
}

fn receipt_email(input: &InvoiceInput, receipt: &ChargeReceipt) -> InvoiceEmailInput {
    InvoiceEmailInput {
        invoice_id: input.invoice_id.clone(),
        to_email: input.customer_email.clone(),
        subject: format!("Receipt for invoice {}", input.invoice_id),
        body: format!(
            "Paid ${:.2} (charge {})",
            receipt.amount_cents as f64 / 100.0,
            receipt.charge_id
        ),
    }
}
