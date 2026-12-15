//! Payment, refund, email, dunning sweep and end hook tasks.

use std::time::Duration;

use horsies::{
    Attempt, Execution, KeyedSendError, NoError, Once, Retention, Retry, RunEndHookInput,
    RunEndKind, Task, TaskDefinitionSpec, PROCESS_LOSS_CODES,
};

use crate::clients::{InvoiceEnd, MAILER, METRICS, STRIPE};
use crate::domain::{
    ChargeInput, ChargeReceipt, DunningSummary, DunningSweepInput, InvoiceEmailInput, InvoiceInput,
    InvoiceReceipt, RefundInput, RefundReceipt,
};
use crate::shared::{
    ChargeError, InvoiceError, RefundError, CHARGE_PROGRESS, DAY, NOTIFICATIONS, PAYMENTS,
};

pub struct ChargeCard;

impl Task for ChargeCard {
    const NAME: &'static str = "charge_card";
    type Input = ChargeInput;
    type Output = ChargeReceipt;
    type Error = ChargeError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(1), Duration::from_secs(120), 25)
            .on_error(ChargeError::GATEWAY_TIMEOUT)
            .on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(PAYMENTS, Duration::from_secs(2));
        TaskDefinitionSpec::new(
            execution,
            Duration::from_secs(30),
            retry,
            Retention::days(30),
        )
        .publish(CHARGE_PROGRESS)
    }

    async fn run(attempt: Attempt, input: ChargeInput) -> Result<ChargeReceipt, ChargeError> {
        // Live output and progress are for dashboards; a refused write does not stop the charge.
        let _ = attempt
            .output()
            .write(format!("charging invoice {}\n", input.invoice_id).as_bytes())
            .await;
        let _ = attempt.publish(CHARGE_PROGRESS, 30).await;
        // The operation key alone: the same text in every attempt, so a retry never charges twice.
        let charge = STRIPE
            .charge(
                &input.customer_id,
                input.amount_cents,
                attempt.operation_key(),
            )
            .await;
        if charge.declined {
            return Err(ChargeError::CardDeclined {
                decline_code: charge.decline_code,
            });
        }
        if charge.timed_out {
            return Err(ChargeError::GatewayTimeout {
                provider: "stripe".to_string(),
            });
        }
        let _ = attempt.publish(CHARGE_PROGRESS, 100).await;
        let _ = attempt
            .output()
            .write(format!("charged {}\n", charge.id).as_bytes())
            .await;
        Ok(ChargeReceipt {
            charge_id: charge.id,
            amount_cents: input.amount_cents,
        })
    }
}

pub struct RefundCharge;

impl Task for RefundCharge {
    const NAME: &'static str = "refund_charge";
    type Input = RefundInput;
    type Output = RefundReceipt;
    type Error = RefundError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(2), Duration::from_secs(300), 20)
            .on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(PAYMENTS, Duration::from_secs(2));
        TaskDefinitionSpec::new(
            execution,
            Duration::from_secs(30),
            retry,
            Retention::days(30),
        )
    }

    async fn run(attempt: Attempt, input: RefundInput) -> Result<RefundReceipt, RefundError> {
        let refund = STRIPE
            .refund(&input.charge_id, &input.reason, attempt.operation_key())
            .await;
        if refund.rejected {
            return Err(RefundError::RefundRejected {
                reason: refund.reason,
            });
        }
        Ok(RefundReceipt {
            refund_id: refund.id,
        })
    }
}

pub struct SendInvoiceEmail;

impl Task for SendInvoiceEmail {
    const NAME: &'static str = "send_invoice_email";
    type Input = InvoiceEmailInput;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(NOTIFICATIONS, Duration::from_secs(1));
        TaskDefinitionSpec::new(
            execution,
            Duration::from_secs(15),
            retry,
            Retention::days(14),
        )
    }

    async fn run(_attempt: Attempt, input: InvoiceEmailInput) -> Result<(), NoError> {
        MAILER
            .send(&input.to_email, &input.subject, &input.body)
            .await;
        Ok(())
    }
}

pub struct SweepOverdueInvoices;

impl Task for SweepOverdueInvoices {
    const NAME: &'static str = "sweep_overdue_invoices";
    type Input = DunningSweepInput;
    type Output = DunningSummary;
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(2, Duration::from_secs(10)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(PAYMENTS, Duration::from_secs(2));
        TaskDefinitionSpec::new(
            execution,
            Duration::from_secs(120),
            retry,
            Retention::days(14),
        )
    }

    async fn run(attempt: Attempt, input: DunningSweepInput) -> Result<DunningSummary, NoError> {
        let overdue = STRIPE.list_overdue(input.lookback_hours).await;
        let mut sent = 0;
        for invoice in overdue {
            let reminder = SendInvoiceEmail::call(InvoiceEmailInput {
                invoice_id: invoice.id.clone(),
                to_email: invoice.customer_email.clone(),
                subject: format!("Payment reminder: invoice {}", invoice.id),
                body: format!("Amount due: ${:.2}", invoice.amount_cents as f64 / 100.0),
            });
            // A key from this run's operation key and the invoice id: a retry of the sweep sends no second reminder.
            let key = Once::new(
                format!("dunning-{}-{}", attempt.operation_key(), invoice.id),
                Duration::from_secs(DAY),
            );
            match attempt.app().send_keyed(reminder, key).await {
                Ok(sent_reminder) if !sent_reminder.replayed => sent += 1,
                Ok(_) => {} // an earlier attempt of this sweep sent it
                Err(KeyedSendError::KeyConflict(_)) => {}
                Err(_) => {} // the next hourly sweep sends it
            }
        }
        Ok(DunningSummary {
            reminders_sent: sent,
        })
    }
}

pub struct EmitInvoiceMetrics;

impl Task for EmitInvoiceMetrics {
    const NAME: &'static str = "emit_invoice_metrics";
    type Input = RunEndHookInput<InvoiceInput, InvoiceReceipt, InvoiceError>;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(NOTIFICATIONS, Duration::from_secs(1));
        TaskDefinitionSpec::new(
            execution,
            Duration::from_secs(15),
            retry,
            Retention::days(14),
        )
    }

    async fn run(_attempt: Attempt, hook: Self::Input) -> Result<(), NoError> {
        let end = match hook.end_kind() {
            RunEndKind::Completed => InvoiceEnd::Completed,
            RunEndKind::Failed => InvoiceEnd::Failed,
            RunEndKind::Cancelled => InvoiceEnd::Cancelled,
            RunEndKind::DeadlinePassed => InvoiceEnd::DeadlinePassed,
        };
        METRICS
            .record_invoice_end(&hook.input.invoice_id, &hook.input.tenant_id, end)
            .await;
        Ok(())
    }
}
