//! keyed_send on the test runtime and on a live worker: a keyed send, the replay of an equal send, the conflict of a
//! different request, a lost reply, and the typed failure of a report that has no source.

mod common;

use std::time::Duration;

use perennial::{
    CallName, KeyedSendOutcome, Once, Task, TestRuntime, TestSettings, WaitAnswer, WaitError,
};
use perennial_program_test_support::database::ScratchDatabase;
use standard_programs::keyed_send::app::definitions;
use standard_programs::keyed_send::domain::{ReportFormat, ReportInput};
use standard_programs::keyed_send::main::request_report;
use standard_programs::keyed_send::tasks::{GenerateReport, ReportError};

use common::{TestResult, start_program};

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);
/// The longest wait of a live test for the end of a run.
const LIVE_WAIT: Duration = Duration::from_secs(30);

const KEEP: Duration = Duration::from_secs(24 * 3_600);

fn report(report_id: &str, format: ReportFormat) -> ReportInput {
    ReportInput {
        report_id: report_id.to_owned(),
        format,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_equal_keyed_send_replays_the_run_and_a_different_request_under_the_key_conflicts()
-> TestResult {
    let database = ScratchDatabase::create("keyed_rt").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let key = Once::keep("report-r1", KEEP);
            let first = match rt
                .app()
                .send_keyed(
                    GenerateReport::call(report("r1", ReportFormat::Pdf)),
                    key.clone(),
                )
                .await
            {
                KeyedSendOutcome::Sent(sent) => sent,
                other => return Err(format!("expected Sent, got {other:?}").into()),
            };

            let replay = match rt
                .app()
                .send_keyed(
                    GenerateReport::call(report("r1", ReportFormat::Pdf)),
                    key.clone(),
                )
                .await
            {
                KeyedSendOutcome::AlreadySent(already) => already,
                other => return Err(format!("expected AlreadySent, got {other:?}").into()),
            };
            assert_eq!(replay.run.id(), first.run.id());

            match rt
                .app()
                .send_keyed(GenerateReport::call(report("r1", ReportFormat::Csv)), key)
                .await
            {
                KeyedSendOutcome::KeyConflict(conflict) => {
                    assert_eq!(conflict.run.id(), first.run.id())
                }
                other => return Err(format!("expected KeyConflict, got {other:?}").into()),
            }

            rt.run_until_idle(100).await?;
            let WaitAnswer::Completed(output) = rt.app().wait(&first.run, WAIT).await? else {
                return Err("the report run is still open".into());
            };
            assert_eq!(output.download_url, "https://reports.test/r1.Pdf");
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keyed_send_whose_reply_is_lost_makes_one_run() -> TestResult {
    let database = ScratchDatabase::create("keyed_lost").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let key = Once::keep("report-r2", KEEP);
            rt.lose_next_reply(CallName::Send);
            let sent = match rt
                .app()
                .send_keyed(
                    GenerateReport::call(report("r2", ReportFormat::Json)),
                    key.clone(),
                )
                .await
            {
                KeyedSendOutcome::Sent(sent) => sent,
                // The key makes the same send again safe: it repairs the lost reply.
                KeyedSendOutcome::MaybeKeyedSent(_) => {
                    match rt
                        .app()
                        .send_keyed(
                            GenerateReport::call(report("r2", ReportFormat::Json)),
                            key.clone(),
                        )
                        .await
                    {
                        KeyedSendOutcome::Sent(sent) => sent,
                        other => {
                            return Err(format!(
                                "expected Sent after the same send again, got {other:?}"
                            )
                            .into());
                        }
                    }
                }
                other => {
                    return Err(format!("expected Sent or MaybeKeyedSent, got {other:?}").into());
                }
            };
            // The key names the run that the lost reply made: the same send again is a replay of it.
            // It has a lost reply of its own: a first send that lost none leaves an arm, and the end of the runtime
            // reports it.
            rt.lose_next_reply(CallName::Send);
            let again = match rt
                .app()
                .send_keyed(GenerateReport::call(report("r2", ReportFormat::Json)), key)
                .await
            {
                KeyedSendOutcome::AlreadySent(again) => again,
                other => return Err(format!("expected AlreadySent, got {other:?}").into()),
            };
            assert_eq!(again.run.id(), sent.run.id());
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_is_requested_and_waited_for_on_a_live_worker() -> TestResult {
    let live = start_program("keyed_send", "keyed_live", definitions()).await?;
    // The program function sends with the key, waits, and prints the download address.
    request_report(&live.app, "r3".to_owned(), ReportFormat::Csv).await?;
    // The same request again answers the earlier run.
    request_report(&live.app, "r3".to_owned(), ReportFormat::Csv).await?;
    // A different format under the key of the same report id is a key conflict that the program names.
    let key = Once::keep("report-r3", KEEP);
    match live
        .app
        .send_keyed(GenerateReport::call(report("r3", ReportFormat::Pdf)), key)
        .await
    {
        KeyedSendOutcome::KeyConflict(_) => {}
        other => return Err(format!("expected KeyConflict, got {other:?}").into()),
    }
    live.stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_without_a_source_fails_with_its_declared_error_on_a_live_worker() -> TestResult {
    let live = start_program("keyed_send", "keyed_fail", definitions()).await?;
    let key = Once::keep("report-unavailable-1", KEEP);
    let sent = match live
        .app
        .send_keyed(
            GenerateReport::call(report("unavailable-1", ReportFormat::Pdf)),
            key,
        )
        .await
    {
        KeyedSendOutcome::Sent(sent) => sent,
        other => return Err(format!("expected Sent, got {other:?}").into()),
    };
    // The task retries on SOURCE_UNAVAILABLE (four attempts), then ends failed with the declared error.
    match live.app.wait(&sent.run, LIVE_WAIT).await {
        Err(WaitError::Failed(ReportError::SourceUnavailable { source })) => {
            assert_eq!(source, "warehouse")
        }
        other => return Err(format!("expected the declared failure, got {other:?}").into()),
    }
    live.stop().await?;
    Ok(())
}
