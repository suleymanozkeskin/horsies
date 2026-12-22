//! End-to-end tests of the live output of an attempt (`attempt.output().write`): each chunk is kept once and in
//! order when two writes run at once, and a write that horsies could not keep does not end the attempt at the next
//! write.
//!
//! Each test makes its own database on the server of `HORSIES_TEST_DATABASE_URL`
//! (`horsies_test_support::database::TestDatabase`, named with the prefix of `HORSIES_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Definitions, Execution, NoError, OutputWaitAnswer, Retry, SendOutcome,
    Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings, WaitAnswer,
};
use horsies_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

/// How the body writes its chunks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Writes {
    /// Two writes that run at once, then one more.
    TwoAtOnce,
    /// Three writes; the server refuses the second one.
    SecondRefused,
}

struct Report;

#[horsies::task]
impl Task for Report {
    const NAME: &'static str = "output_report";
    type Input = Writes;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(attempt: Attempt, input: Writes) -> Result<String, AttemptStop<NoError>> {
        let output = attempt.output();
        match input {
            Writes::TwoAtOnce => {
                let ((), ()) = tokio::join!(output.write(b"left"), output.write(b"right"));
                output.write(b"last").await;
            }
            Writes::SecondRefused => {
                output.write(b"one").await;
                output.write(b"two").await;
                output.write(b"three").await;
            }
        }
        Ok("written".to_owned())
    }
}

/// Runs [`Report`] with `writes` on `database`: how its run ended, and the kept chunks as `number:text`.
async fn kept_output(
    database: &TestDatabase,
    writes: Writes,
    before: &str,
) -> (String, Vec<String>) {
    let answer: Result<(String, Vec<String>), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<Report>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            database
                .connect()
                .await
                .batch_execute(before)
                .await
                .expect("the statement before the run");
            let run = match runtime.app().send(Report::call(writes)).await {
                SendOutcome::Sent(sent) => sent.run,
                other => panic!("the send commits: {other:?}"),
            };
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            let end = match runtime.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(text)) => text,
                other => format!("{other:?}"),
            };
            let chunks = match runtime.app().wait_output(&run, None, Duration::ZERO).await {
                Ok(OutputWaitAnswer::OutputRead { chunks, .. }) => chunks
                    .iter()
                    .map(|chunk| {
                        format!("{}:{}", chunk.number, String::from_utf8_lossy(&chunk.data))
                    })
                    .collect(),
                other => vec![format!("{other:?}")],
            };
            Ok((end, chunks))
        },
    )
    .await;
    answer.expect("the test runtime opens and closes")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_writes_at_once_keep_both_chunks_in_the_order_of_the_calls() {
    let database = TestDatabase::create().await;
    let (end, chunks) = kept_output(&database, Writes::TwoAtOnce, "SELECT 1").await;
    assert_eq!(end, "written");
    assert_eq!(chunks, vec!["1:left", "2:right", "3:last"]);
}

/// A trigger on the output table that refuses the chunk `two` with a transient error.
const REFUSE_THE_SECOND_CHUNK: &str = "\
    CREATE FUNCTION public.refuse_two() RETURNS trigger LANGUAGE plpgsql AS $$ \
    BEGIN \
        IF position('two'::bytea IN NEW.data) > 0 THEN \
            RAISE EXCEPTION 'the server is busy' USING ERRCODE = '40001'; \
        END IF; \
        RETURN NEW; \
    END $$; \
    CREATE TRIGGER refuse_two BEFORE INSERT ON horsies.horsies_task_run_output \
        FOR EACH ROW EXECUTE FUNCTION public.refuse_two()";

/// Expected failure: the core reports a refused write as done, so the next write leaves a gap in the chunk numbers,
/// and the gap ends the attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "the end of the attempt after a refused write")]
async fn a_write_that_the_database_refused_does_not_end_the_attempt_at_the_next_write() {
    let database = TestDatabase::create().await;
    let (end, chunks) =
        kept_output(&database, Writes::SecondRefused, REFUSE_THE_SECOND_CHUNK).await;
    assert_eq!(
        end, "written",
        "the end of the attempt after a refused write: {chunks:?}"
    );
    let texts: Vec<&str> = chunks
        .iter()
        .filter_map(|chunk| chunk.split_once(':').map(|(_number, text)| text))
        .collect();
    assert_eq!(texts, vec!["one", "three"], "{chunks:?}");
}
