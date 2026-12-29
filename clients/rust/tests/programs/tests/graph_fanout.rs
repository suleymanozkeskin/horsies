//! graph_fanout on the test runtime and on a live worker: the fan-out over the files of a batch, and the fan-in of
//! their outcomes into the summary, with a corrupt file and with no file.

mod common;

use std::time::Duration;

use perennial::{Graph, StartOutcome, TestRuntime, TestSettings, WaitAnswer};
use perennial_program_test_support::database::ScratchDatabase;
use standard_programs::graph_fanout::app::definitions;
use standard_programs::graph_fanout::domain::BatchInput;
use standard_programs::graph_fanout::main::run_batch;
use standard_programs::graph_fanout::workflow::ProcessBatch;

use common::{TestResult, start_program};

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);
/// The longest wait of a live test for the end of a run.
const LIVE_WAIT: Duration = Duration::from_secs(30);

fn files(names: &[&str]) -> BatchInput {
    BatchInput {
        files: names.iter().map(|name| (*name).to_owned()).collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_with_a_corrupt_file_and_an_empty_batch_end_with_their_summaries() -> TestResult {
    let database = ScratchDatabase::create("graph_rt").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let mixed = match rt
                .app()
                .start(ProcessBatch::call(files(&[
                    "good-1.csv",
                    "bad-2.csv",
                    "good-3.csv",
                ])))
                .await
            {
                StartOutcome::Started(started) => started.run,
                other => return Err(format!("expected Started, got {other:?}").into()),
            };
            rt.run_until_idle(200).await?;
            let WaitAnswer::Completed(summary) = rt.app().wait(&mixed, WAIT).await? else {
                return Err("the mixed batch is still open".into());
            };
            assert_eq!(
                (
                    summary.good_files,
                    summary.corrupt_files,
                    summary.unfinished_files
                ),
                (2, 1, 0)
            );
            assert_eq!(summary.total_bytes, 256);

            let empty = match rt.app().start(ProcessBatch::call(files(&[]))).await {
                StartOutcome::Started(started) => started.run,
                other => return Err(format!("expected Started, got {other:?}").into()),
            };
            rt.run_until_idle(200).await?;
            let WaitAnswer::Completed(summary) = rt.app().wait(&empty, WAIT).await? else {
                return Err("the empty batch is still open".into());
            };
            assert_eq!(
                (
                    summary.good_files,
                    summary.corrupt_files,
                    summary.unfinished_files,
                    summary.total_bytes
                ),
                (0, 0, 0, 0)
            );
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_runs_on_a_live_worker() -> TestResult {
    let live = start_program("graph_fanout", "graph_live", definitions()).await?;
    run_batch(
        &live.app,
        vec![
            "a.csv".to_owned(),
            "bad-b.csv".to_owned(),
            "c.csv".to_owned(),
        ],
    )
    .await?;
    let started = match live
        .app
        .start(ProcessBatch::call(files(&["x.csv", "bad-y.csv"])))
        .await
    {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("expected Started, got {other:?}").into()),
    };
    let WaitAnswer::Completed(summary) = live.app.wait(&started, LIVE_WAIT).await? else {
        return Err("the batch is still open".into());
    };
    assert_eq!(
        (
            summary.good_files,
            summary.corrupt_files,
            summary.total_bytes
        ),
        (1, 1, 128)
    );
    live.stop().await?;
    Ok(())
}
