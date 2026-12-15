//! The invoice durable function: finance approval with a reply, an end request, a charge step, a receipt email.

use std::time::Duration;

use horsies::{
    DurableFunction, DurableFunctionDefinitionSpec, EndHook, EndRequest, FirstOf2, Retention,
    StepError, Task, WorkflowContext, WorkflowExecution, WorkflowResult,
};

use crate::domain::{
    ApprovalAck, ChargeInput, InvoiceEmailInput, InvoiceInput, InvoiceReceipt, InvoiceStage,
};
use crate::shared::{
    ChargeError, InvoiceError, DAY, FINANCE_APPROVAL, HOUR, INVOICE_STAGE, WORKFLOWS,
};
use crate::tasks::payments::{ChargeCard, EmitInvoiceMetrics, SendInvoiceEmail};

const APPROVAL_THRESHOLD_CENTS: i64 = 100_000;

pub struct InvoiceLifecycle;

impl DurableFunction for InvoiceLifecycle {
    const NAME: &'static str = "invoice_lifecycle";
    const VERSION: u16 = 1;
    type Input = InvoiceInput;
    type Output = InvoiceReceipt;
    type Error = InvoiceError;

    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        let execution = WorkflowExecution::shared_async(WORKFLOWS);
        DurableFunctionDefinitionSpec::new(
            execution,
            Some(Duration::from_secs(7 * DAY)),
            Retention::days(90),
        )
        .signal(FINANCE_APPROVAL)
        .publish(INVOICE_STAGE)
        .end_hook(EndHook::task(
            EmitInvoiceMetrics::definition(),
            Some(Duration::from_secs(HOUR)),
        ))
    }

    async fn run(
        ctx: WorkflowContext,
        input: InvoiceInput,
    ) -> WorkflowResult<InvoiceReceipt, InvoiceError> {
        // A published stage is for dashboards; a refused publish does not change the invoice.
        if input.amount_cents >= APPROVAL_THRESHOLD_CENTS {
            let _ = ctx
                .publish(INVOICE_STAGE, InvoiceStage::AwaitingFinanceApproval)
                .await;
            let members = (
                FINANCE_APPROVAL.arrival_matching(&input.invoice_id),
                EndRequest::arrival(),
            );
            match ctx
                .wait_first(members, Duration::from_secs(24 * HOUR))
                .await
            {
                FirstOf2::First(approval) => {
                    // The first reply stays; this run replies once.
                    let ack = ApprovalAck {
                        accepted: true,
                        recorded_by: "invoice_lifecycle".to_string(),
                    };
                    let _ = ctx.reply(&approval, ack).await;
                    if !approval.payload.approved {
                        let _ = ctx.publish(INVOICE_STAGE, InvoiceStage::Denied).await;
                        return WorkflowResult::Failed(InvoiceError::ApprovalDenied {
                            by: approval.payload.reviewer,
                        });
                    }
                }
                FirstOf2::Second(request) => {
                    let _ = ctx.publish(INVOICE_STAGE, InvoiceStage::Cancelled).await;
                    return request.end_run_cancelled();
                }
                FirstOf2::TimeReached(_) => {
                    let _ = ctx
                        .publish(INVOICE_STAGE, InvoiceStage::ApprovalExpired)
                        .await;
                    return WorkflowResult::Failed(InvoiceError::ApprovalExpired);
                }
            }
        }

        let _ = ctx.publish(INVOICE_STAGE, InvoiceStage::Charging).await;
        let charge = ChargeInput {
            invoice_id: input.invoice_id.clone(),
            customer_id: input.customer_id.clone(),
            amount_cents: input.amount_cents,
        };
        match ctx.run_step(ChargeCard::call(charge)).await {
            Ok(receipt) => {
                // The receipt email lives outside this run; the run does not wait for it, and its refusal changes
                // nothing.
                let email = SendInvoiceEmail::call(InvoiceEmailInput {
                    invoice_id: input.invoice_id.clone(),
                    to_email: input.customer_email.clone(),
                    subject: format!("Receipt for invoice {}", input.invoice_id),
                    body: format!(
                        "Paid ${:.2} (charge {})",
                        receipt.amount_cents as f64 / 100.0,
                        receipt.charge_id
                    ),
                });
                let _ = ctx.send(email).await;
                let _ = ctx.publish(INVOICE_STAGE, InvoiceStage::Paid).await;
                WorkflowResult::Completed(InvoiceReceipt {
                    invoice_id: input.invoice_id,
                    charge_id: receipt.charge_id,
                })
            }
            Err(StepError::Failed(ChargeError::CardDeclined { decline_code })) => {
                let _ = ctx.publish(INVOICE_STAGE, InvoiceStage::Declined).await;
                WorkflowResult::Failed(InvoiceError::PaymentDeclined { code: decline_code })
            }
            Err(
                failure @ (StepError::Failed(ChargeError::GatewayTimeout { .. })
                | StepError::SystemFailure(_)
                | StepError::Cancelled(_)
                | StepError::DeadlinePassed(_)),
            ) => {
                let _ = ctx
                    .publish(INVOICE_STAGE, InvoiceStage::PaymentUnavailable)
                    .await;
                WorkflowResult::Failed(InvoiceError::PaymentUnavailable {
                    detail: format!("{failure:?}"),
                })
            }
        }
    }
}
