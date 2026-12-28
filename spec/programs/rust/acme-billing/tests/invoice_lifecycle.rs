//! Real-PostgreSQL tests of invoice_lifecycle with the test runtime: a crash and a lost reply, a
//! 24 h clock jump, an approval with its reply, and the refund when the ledger refuses the payment.
//! Each test returns a Result, so `?` passes a failed call on, and the test fails with its text. A write (start,
//! signal) gives a flat outcome enum: the test matches it.

use std::error::Error;
use std::sync::mpsc;
use std::time::Duration;

use billing::app::definitions;
use billing::shared::{
    ChargeError, ChargeInput, ChargeReceipt, FINANCE_APPROVAL, FinanceApproval, InvoiceEmailInput,
    InvoiceError, InvoiceInput, InvoiceReceipt, LedgerEntry, LedgerPostError, PaymentPosting,
    RefundInput, RefundReceipt,
};
use billing::tasks::payments::{
    ChargeCard, EmitInvoiceMetrics, PostPayment, RefundCharge, SendInvoiceEmail,
};
use billing::workflows::invoice_lifecycle::{APPROVAL_WINDOW, CHARGE_NOTICE, InvoiceLifecycle};
use perennial::{
    Attempt, AttemptStop, CallName, CrashPoint, DurableFunction, DurableRunRef, NoError,
    ReplyWaitAnswer, RunEndHookInput, SignalOutcome, StartOutcome, TestRuntime, TestSettings,
    WaitAnswer, WaitError,
};

type InvoiceRun = DurableRunRef<InvoiceInput, InvoiceReceipt, InvoiceError>;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const MAX_STEPS: u32 = 500;
const WAIT: Duration = Duration::from_secs(5);

fn invoice(invoice_id: &str, amount_cents: i64) -> InvoiceInput {
    InvoiceInput {
        invoice_id: invoice_id.to_string(),
        tenant_id: "acme".to_string(),
        customer_id: "cus_42".to_string(),
        customer_email: "buyer@acme.test".to_string(),
        amount_cents,
    }
}

// Stand-in bodies: a test calls no outside service.

async fn email_sent(
    _attempt: Attempt,
    _input: InvoiceEmailInput,
) -> Result<(), AttemptStop<NoError>> {
    Ok(())
}

async fn metrics_recorded(
    _attempt: Attempt,
    _hook: RunEndHookInput<InvoiceInput, InvoiceReceipt, InvoiceError>,
) -> Result<(), AttemptStop<NoError>> {
    Ok(())
}

async fn card_charged(
    _attempt: Attempt,
    input: ChargeInput,
) -> Result<ChargeReceipt, AttemptStop<ChargeError>> {
    let charge_id = format!("ch_{}", input.invoice_id);
    Ok(ChargeReceipt {
        charge_id,
        amount_cents: input.amount_cents,
    })
}

async fn payment_posted(
    _attempt: Attempt,
    input: PaymentPosting,
) -> Result<LedgerEntry, AttemptStop<LedgerPostError>> {
    Ok(LedgerEntry {
        entry_id: format!("le_{}", input.invoice_id),
    })
}

async fn period_closed(
    _attempt: Attempt,
    _input: PaymentPosting,
) -> Result<LedgerEntry, AttemptStop<LedgerPostError>> {
    let reason = "the accounting period is closed".to_string();
    Err(LedgerPostError::LedgerRejected { reason }.into())
}

/// The settings of a test runtime on the test database that the environment names.
fn settings() -> TestResult<TestSettings> {
    Ok(TestSettings::new(std::env::var(
        "PERENNIAL_TEST_DATABASE_URL",
    )?))
}

/// The stand-in bodies of every test.
fn with_stand_ins(rt: &TestRuntime) {
    rt.with_body::<SendInvoiceEmail, _, _>(email_sent);
    rt.with_body::<EmitInvoiceMetrics, _, _>(metrics_recorded);
    rt.with_body::<ChargeCard, _, _>(card_charged);
    rt.with_body::<PostPayment, _, _>(payment_posted);
}

/// Moves the database clock (perennial_now()) with no real sleep, then runs the work that became
/// due.
async fn advance_clock(rt: &TestRuntime, by: Duration) -> TestResult {
    rt.clock().advance(by).await?;
    rt.run_until_idle(MAX_STEPS).await?;
    Ok(())
}

async fn start_invoice(rt: &TestRuntime, input: InvoiceInput) -> TestResult<InvoiceRun> {
    // A write gives one flat outcome, so `?` does not compile on it: the test names each fact.
    match rt.app().start(InvoiceLifecycle::call(input)).await {
        StartOutcome::Started(started) => Ok(started.run),
        StartOutcome::NotStarted(reason) => Err(reason.into()),
        StartOutcome::MaybeStarted(maybe) => {
            Err(format!("the start is not confirmed: {}", maybe.reason).into())
        }
    }
}

#[test]
fn definitions_pass_the_check() -> TestResult {
    // `perennial check` with no worker and no database. It prints every default that a definition
    // uses.
    let passed = perennial::check(&definitions())?;
    println!("{passed}");
    Ok(())
}

// language rule: the test runtime is a scope: TestRuntime::run makes a fresh schema, runs the
// body, and drops the schema after the body ends, also after an early return by `?`.
#[tokio::test]
async fn high_value_invoice_expires_after_24h() -> TestResult {
    TestRuntime::run(definitions(), settings()?, async |rt| -> TestResult {
        with_stand_ins(rt);
        rt.crash_at(CrashPoint::AfterClaimCommit);
        // The start repeats its lost write inside the call, with the same run id, so the test
        // still gets StartOutcome::Started.
        rt.lose_next_reply(CallName::Start);
        let run = start_invoice(rt, invoice("inv-100", 250_000)).await?;
        rt.run_until_idle(MAX_STEPS).await?;
        advance_clock(rt, APPROVAL_WINDOW).await?;
        let outcome = rt.app().wait(&run, WAIT).await;
        let expired = matches!(
            outcome,
            Err(WaitError::Failed(InvoiceError::ApprovalExpired))
        );
        assert!(expired, "expected ApprovalExpired, got {outcome:?}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn high_value_invoice_approved_and_charged() -> TestResult {
    TestRuntime::run(definitions(), settings()?, async |rt| -> TestResult {
        with_stand_ins(rt);
        let run = start_invoice(rt, invoice("inv-200", 150_000)).await?;
        rt.run_until_idle(MAX_STEPS).await?;
        let approval = FinanceApproval {
            approved: true,
            reviewer: "alice".to_string(),
            note: String::new(),
        };
        let signal = FINANCE_APPROVAL.with_match_key(approval, "inv-200");
        let signaled = match rt.app().signal(&run, signal).await {
            SignalOutcome::Signaled(signaled) => signaled,
            SignalOutcome::NotSignaled(reason) => return Err(reason.into()),
            SignalOutcome::MaybeSignaled(maybe) => {
                return Err(format!("the signal is not confirmed: {}", maybe.reason).into());
            }
        };
        rt.run_until_idle(MAX_STEPS).await?;
        let reply = rt.app().wait_reply(&signaled, WAIT).await?;
        let ReplyWaitAnswer::Replied(ack) = reply else {
            return Err(format!("expected a reply, got {reply:?}").into());
        };
        assert!(ack.accepted);
        advance_clock(rt, CHARGE_NOTICE).await?;
        let ended = rt.app().wait(&run, WAIT).await?;
        let WaitAnswer::Completed(receipt) = ended else {
            return Err(format!("expected a completed run, got {ended:?}").into());
        };
        assert_eq!(receipt.charge_id, "ch_inv-200");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_refused_ledger_posting_refunds_the_charge() -> TestResult {
    TestRuntime::run(definitions(), settings()?, async |rt| -> TestResult {
        with_stand_ins(rt);
        let (refunds, refunded) = mpsc::channel::<String>();
        rt.with_body::<PostPayment, _, _>(period_closed);
        rt.with_body::<RefundCharge, _, _>(move |_attempt: Attempt, input: RefundInput| {
            let refunds = refunds.clone();
            async move {
                let refund_id = format!("re_{}", input.charge_id);
                // The receiver lives to the end of the test, so this send cannot fail.
                let _ = refunds.send(input.charge_id);
                Ok(RefundReceipt { refund_id })
            }
        });
        let run = start_invoice(rt, invoice("inv-300", 4_000)).await?;
        rt.run_until_idle(MAX_STEPS).await?;
        advance_clock(rt, CHARGE_NOTICE).await?;
        let outcome = rt.app().wait(&run, WAIT).await;
        let reversed = matches!(
            &outcome,
            Err(WaitError::Failed(InvoiceError::PaymentReversed { reason }))
                if reason == "the accounting period is closed"
        );
        assert!(reversed, "expected PaymentReversed, got {outcome:?}");
        assert_eq!(refunded.try_iter().collect::<Vec<_>>(), ["ch_inv-300"]);
        Ok(())
    })
    .await
}
