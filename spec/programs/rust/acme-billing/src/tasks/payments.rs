//! Payment, refund, ledger posting, email, dunning sweep and end hook tasks.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Execution, KeyedSendOutcome, NoError, Once, PROCESS_LOSS_CODES,
    Retention, Retry, RunEndHookInput, RunEndKind, Sent, Task, TaskSpec,
};

use crate::clients::{InvoiceEnd, LEDGER, MAILER, METRICS, STRIPE};
use crate::shared::{
    CHARGE_PROGRESS, ChargeError, ChargeInput, ChargeReceipt, DunningSummary, DunningSweepInput,
    InvoiceEmailInput, InvoiceError, InvoiceInput, InvoiceReceipt, LedgerEntry, LedgerPostError,
    NOTIFICATIONS, PAYMENTS, PaymentPosting, RefundError, RefundInput, RefundReceipt,
};

// A task runs at most one attempt unless it names a retry. The payment and ledger tasks name one:
// their provider deduplicates by the operation key, and the key is the same in every attempt, so a
// retry never charges, refunds or posts two times.

pub struct ChargeCard;

#[horsies::task]
impl Task for ChargeCard {
    const NAME: &'static str = "charge_card";
    type Input = ChargeInput;
    type Output = ChargeReceipt;
    type Error = ChargeError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(1), Duration::from_mins(2))
            .jitter_pct(25)
            .on(ChargeError::GATEWAY_TIMEOUT)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PAYMENTS)
            .retry(retry)
            .retention(Retention::days(30))
            .publish(CHARGE_PROGRESS)
    }

    async fn run(
        attempt: Attempt,
        input: ChargeInput,
    ) -> Result<ChargeReceipt, AttemptStop<ChargeError>> {
        let charging = format!("charging invoice {}\n", input.invoice_id);
        attempt.output().write(charging.as_bytes()).await;
        attempt.publish(CHARGE_PROGRESS, 30).await;
        let charge = STRIPE
            .charge(
                &input.customer_id,
                input.amount_cents,
                attempt.operation_key(),
            )
            .await;
        if charge.declined {
            return Err(AttemptStop::Failed(ChargeError::CardDeclined {
                decline_code: charge.decline_code,
            }));
        }
        if charge.timed_out {
            return Err(AttemptStop::Failed(ChargeError::GatewayTimeout {
                provider: "stripe".to_string(),
            }));
        }
        attempt.publish(CHARGE_PROGRESS, 100).await;
        attempt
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

#[horsies::task]
impl Task for RefundCharge {
    const NAME: &'static str = "refund_charge";
    type Input = RefundInput;
    type Output = RefundReceipt;
    type Error = RefundError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(2), Duration::from_mins(5))
            .jitter_pct(20)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PAYMENTS)
            .retry(retry)
            .retention(Retention::days(30))
    }

    async fn run(
        attempt: Attempt,
        input: RefundInput,
    ) -> Result<RefundReceipt, AttemptStop<RefundError>> {
        let refund = STRIPE
            .refund(&input.charge_id, &input.reason, attempt.operation_key())
            .await;
        if refund.rejected {
            return Err(AttemptStop::Failed(RefundError::RefundRejected {
                reason: refund.reason,
            }));
        }
        Ok(RefundReceipt {
            refund_id: refund.id,
        })
    }
}

pub struct PostPayment;

#[horsies::task]
impl Task for PostPayment {
    const NAME: &'static str = "post_payment";
    type Input = PaymentPosting;
    type Output = LedgerEntry;
    type Error = LedgerPostError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(1), Duration::from_secs(30))
            .jitter_pct(20)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(20))
            .queue(PAYMENTS)
            .retry(retry)
            .retention(Retention::days(30))
    }

    async fn run(
        attempt: Attempt,
        input: PaymentPosting,
    ) -> Result<LedgerEntry, AttemptStop<LedgerPostError>> {
        let posted = LEDGER
            .post_payment(
                &input.tenant_id,
                &input.invoice_id,
                &input.charge_id,
                input.amount_cents,
                attempt.operation_key(),
            )
            .await;
        if posted.rejected {
            return Err(AttemptStop::Failed(LedgerPostError::LedgerRejected {
                reason: posted.reason,
            }));
        }
        Ok(LedgerEntry {
            entry_id: posted.entry_id,
        })
    }
}

pub struct SendInvoiceEmail;

#[horsies::task]
impl Task for SendInvoiceEmail {
    const NAME: &'static str = "send_invoice_email";
    type Input = InvoiceEmailInput;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(15))
            .queue(NOTIFICATIONS)
            // The mailer does not deduplicate: after a lost process, an email can go out two
            // times. Billing accepts that.
            .retry(Retry::fixed(3, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES))
    }

    async fn run(_attempt: Attempt, input: InvoiceEmailInput) -> Result<(), AttemptStop<NoError>> {
        MAILER
            .send(&input.to_email, &input.subject, &input.body)
            .await;
        Ok(())
    }
}

pub struct SweepOverdueInvoices;

#[horsies::task]
impl Task for SweepOverdueInvoices {
    const NAME: &'static str = "sweep_overdue_invoices";
    type Input = DunningSweepInput;
    type Output = DunningSummary;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_mins(2))
            .queue(PAYMENTS)
            .retry(Retry::fixed(2, Duration::from_secs(10)).on_built_in(PROCESS_LOSS_CODES))
    }

    async fn run(
        attempt: Attempt,
        input: DunningSweepInput,
    ) -> Result<DunningSummary, AttemptStop<NoError>> {
        let mut sent = 0;
        let mut not_confirmed = 0;
        for invoice in STRIPE.list_overdue(input.lookback_hours).await {
            let reminder = InvoiceEmailInput {
                invoice_id: invoice.id.clone(),
                to_email: invoice.customer_email,
                subject: format!("Payment reminder: invoice {}", invoice.id),
                body: format!("Amount due: ${:.2}", invoice.amount_cents as f64 / 100.0),
            };
            // The key names the invoice: one reminder per invoice and day, from every hourly sweep
            // and every retry.
            let key = Once::keep(format!("dunning-{}", invoice.id), Duration::from_hours(24));
            // This match looks at every outcome of the send. An outcome that the code never looks
            // at fails the build.
            match attempt
                .app()
                .send_keyed(SendInvoiceEmail::call(reminder), key)
                .await
            {
                KeyedSendOutcome::Sent(Sent {
                    already_sent: false,
                    ..
                }) => sent += 1,
                // An earlier sweep sent today's reminder.
                KeyedSendOutcome::Sent(Sent {
                    already_sent: true, ..
                })
                | KeyedSendOutcome::KeyConflict(_) => {}
                // The next hourly sweep tries again with the same key.
                KeyedSendOutcome::NotSent(_) | KeyedSendOutcome::MaybeSent(_) => not_confirmed += 1,
            }
        }
        Ok(DunningSummary {
            reminders_sent: sent,
            reminders_not_confirmed: not_confirmed,
        })
    }
}

pub struct EmitInvoiceMetrics;

#[horsies::task]
impl Task for EmitInvoiceMetrics {
    const NAME: &'static str = "emit_invoice_metrics";
    type Input = RunEndHookInput<InvoiceInput, InvoiceReceipt, InvoiceError>;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(15))
            .queue(NOTIFICATIONS)
            .retry(Retry::fixed(3, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES))
    }

    async fn run(_attempt: Attempt, hook: Self::Input) -> Result<(), AttemptStop<NoError>> {
        let end = match hook.end_kind() {
            RunEndKind::Completed => InvoiceEnd::Completed,
            RunEndKind::Failed => InvoiceEnd::Failed,
            RunEndKind::Cancelled => InvoiceEnd::Cancelled,
            RunEndKind::DeadlinePassed => InvoiceEnd::DeadlinePassed,
        };
        let invoice = &hook.input;
        METRICS
            .record_invoice_end(&invoice.invoice_id, &invoice.tenant_id, end)
            .await;
        Ok(())
    }
}
