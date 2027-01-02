//! The HTTP handlers of acme-billing on the live billing worker: an invoice row and its run commit together, the
//! finance decision gets its reply from the run, and the status reads the run.

mod common;

use std::time::{Duration, Instant};

use billing::api::{approve_invoice, create_invoice, invoice_status};
use billing::shared::{FinanceApproval, InvoiceEmailInput, InvoiceInput};
use billing::tasks::payments::SendInvoiceEmail;
use billing::workflows::invoice_lifecycle::InvoiceLifecycle;
use perennial::{
    Client, DurableFunction, SendOutcome, StartOutcome, Task,
    sets::{SendReason, SendTransient, StartReason, StartTransient},
};
use tokio_postgres::NoTls;

use common::{TestResult, serve_only_binary, start_billing_worker};

fn high_value_invoice(invoice_id: &str) -> InvoiceInput {
    InvoiceInput {
        invoice_id: invoice_id.to_owned(),
        tenant_id: "acme".to_owned(),
        customer_id: "cus_42".to_owned(),
        customer_email: "buyer@acme.test".to_owned(),
        amount_cents: 250_000,
    }
}

/// The longest wait until a new worker has opened the id range of today.
const ID_RANGE_WAIT: Duration = Duration::from_secs(10);
/// The longest wait until Perennial has applied the held start of a run.
const HELD_START_WAIT: Duration = Duration::from_secs(10);
/// The check interval of the recovery turn of a worker (the core's default `check_interval_micros`,
/// `core/model/src/core/config/recovery.rs`): its first full recovery turn, which relays every queued held command, comes one
/// interval after it serves.
const RECOVERY_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// The longest wait until the commit of a caller's transaction has sent the notices that it owes.
const OWED_NOTICES_WAIT: Duration = Duration::from_secs(10);

/// A send and a start inside a caller transaction have no transient reason: they need the id ranges of today, which
/// a new worker opens a moment after it starts. A send and a start outside a transaction list that reason, so this
/// sends one email and starts one run, each again until its range is open.
async fn wait_for_id_ranges(app: &Client) -> TestResult {
    let deadline = Instant::now() + ID_RANGE_WAIT;
    loop {
        let email = InvoiceEmailInput {
            invoice_id: "probe".to_owned(),
            to_email: "probe@acme.test".to_owned(),
            subject: "probe".to_owned(),
            body: String::new(),
        };
        let email_range_open = match app.send(SendInvoiceEmail::call(email)).await {
            SendOutcome::Sent(_) => true,
            SendOutcome::NotSent(SendReason::TransientError(transient))
                if matches!(transient.code, SendTransient::IdRangeNotOpen) =>
            {
                false
            }
            other => return Err(format!("the probe send did not work: {other:?}").into()),
        };
        let run_range_open = match app
            .start(InvoiceLifecycle::call(high_value_invoice("probe")))
            .await
        {
            StartOutcome::Started(_) => true,
            StartOutcome::NotStarted(StartReason::TransientError(transient))
                if matches!(transient.code, StartTransient::IdRangeNotOpen) =>
            {
                false
            }
            other => return Err(format!("the probe start did not work: {other:?}").into()),
        };
        if email_range_open && run_range_open {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err("the id ranges of today are not open".into());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invoice_is_created_approved_and_read_on_the_live_billing_worker() -> TestResult {
    std::panic::set_hook(Box::new(|info| {
        match info.payload().downcast_ref::<perennial::PerennialDefect>() {
            Some(defect) => eprintln!("defect of {}: {}", defect.subject, defect.cause),
            None => eprintln!("{info}"),
        }
    }));
    let live = start_billing_worker("acme_invoice_live").await?;
    let (mut connection, driver) = tokio_postgres::connect(live.database_url(), NoTls).await?;
    let driver = tokio::spawn(driver);
    connection
        .batch_execute("CREATE TABLE invoices (id text PRIMARY KEY, tenant_id text NOT NULL, amount_cents bigint NOT NULL)")
        .await?;

    wait_for_id_ranges(&live.app).await?;
    let created = create_invoice(&live.app, &mut connection, high_value_invoice("inv-900")).await;
    assert_eq!(created.status, 201, "{created:?}");
    let run_id = created
        .body
        .get("run_id")
        .ok_or("the reply has no run_id")?
        .clone();

    // The primary key of the invoice row refuses a second request for the same invoice.
    let again = create_invoice(&live.app, &mut connection, high_value_invoice("inv-900")).await;
    assert_eq!(again.status, 409, "{again:?}");

    // The start of the invoice run is held in the transaction and applied after the commit: until then the run is
    // not found, and the answer says that it may still commit. The decision carries a dedup key, so it is safe to send
    // again.
    let deadline = Instant::now() + HELD_START_WAIT;
    let approved = loop {
        let approval = FinanceApproval {
            approved: true,
            reviewer: "alice".to_owned(),
            note: String::new(),
        };
        let reply = approve_invoice(&live.app, &run_id, "inv-900", approval).await;
        let not_applied_yet =
            reply.body.get("error").map(String::as_str) == Some("RUN_NOT_FOUND_MAY_STILL_COMMIT");
        if !not_applied_yet || Instant::now() >= deadline {
            break reply;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(approved.status, 200, "{approved:?}");
    assert_eq!(
        approved.body.get("accepted").map(String::as_str),
        Some("true")
    );

    let status = invoice_status(&live.app, &run_id).await;
    assert_eq!(status.status, 200, "{status:?}");

    drop(connection);
    driver.await??;
    live.stop().await?;
    Ok(())
}

/// Waits until the outbox of owed notices is empty: the drain that the commit watch of the client pokes sent them.
async fn until_owed_notices_sent(connection: &tokio_postgres::Client) -> TestResult {
    let deadline = Instant::now() + OWED_NOTICES_WAIT;
    loop {
        let owed: i64 = connection
            .query_one(
                "SELECT count(*) FROM perennial.perennial_notice_outbox",
                &[],
            )
            .await?
            .get(0);
        if owed == 0 {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "{owed} owed notice(s) still not sent after {OWED_NOTICES_WAIT:?}"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The invoice row and its held run commit while no worker runs: the commit sends the relay notice of the held start,
/// and no worker hears it. The next worker LISTENs after that notice, so no notice wakes its relay loop for this start;
/// the loop passes once when it starts. The finance decision gets its reply before the first full recovery turn of the
/// worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invoice_created_while_no_worker_runs_is_approved_after_the_next_worker_starts()
-> TestResult {
    let live = start_billing_worker("acme_inv_no_worker").await?;
    wait_for_id_ranges(&live.app).await?;
    let stopped = live.stop_worker()?;
    let (mut connection, driver) = tokio_postgres::connect(stopped.database_url(), NoTls).await?;
    let driver = tokio::spawn(driver);
    connection
        .batch_execute("CREATE TABLE invoices (id text PRIMARY KEY, tenant_id text NOT NULL, amount_cents bigint NOT NULL)")
        .await?;
    let created =
        create_invoice(&stopped.app, &mut connection, high_value_invoice("inv-901")).await;
    assert_eq!(created.status, 201, "{created:?}");
    let run_id = created
        .body
        .get("run_id")
        .ok_or("the reply has no run_id")?
        .clone();
    until_owed_notices_sent(&connection).await?;

    let started_at = Instant::now();
    let live = stopped.start_worker(serve_only_binary(), &[]).await?;
    let approved = loop {
        let approval = FinanceApproval {
            approved: true,
            reviewer: "bob".to_owned(),
            note: String::new(),
        };
        let reply = approve_invoice(&live.app, &run_id, "inv-901", approval).await;
        let not_applied_yet =
            reply.body.get("error").map(String::as_str) == Some("RUN_NOT_FOUND_MAY_STILL_COMMIT");
        if !not_applied_yet || started_at.elapsed() >= RECOVERY_CHECK_INTERVAL {
            break reply;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        approved.status,
        200,
        "{approved:?} {:?} after the start of the next worker; its relay loop passes when it serves, and its first full \
         recovery turn comes {RECOVERY_CHECK_INTERVAL:?} after that",
        started_at.elapsed()
    );
    assert_eq!(
        approved.body.get("accepted").map(String::as_str),
        Some("true")
    );

    drop(connection);
    driver.await??;
    live.stop().await?;
    Ok(())
}
