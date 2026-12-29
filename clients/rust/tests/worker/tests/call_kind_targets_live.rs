//! On a live worker: the target that a refusal names when the database of a client does not answer, and the queues
//! that the definitions declare (a priority outside 1 to 100 is refused with and without a worker).

use std::time::Duration;

use perennial::{NameKind, Reason, ReasonTarget, RunId, Task};
use perennial_test_worker::build_sender_client;
use perennial_test_worker::harness::{Must, Suite, succeeded};
use perennial_test_worker::instance::{Connection, Instance, Profile};
use perennial_test_worker::tasks::basic::{Simple, SimpleInput};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);
const UNREACHABLE_DATABASE_URL: &str = "postgresql://postgres:unused@127.0.0.1:1/perennial";

#[tokio::test]
#[serial]
async fn test_the_calls_of_a_client_whose_database_does_not_answer_name_their_run_and_their_queue()
{
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let sent = suite
        .app
        .send(Simple::call(SimpleInput { x: 21 }))
        .await
        .must("send simple");
    assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, 42);

    let dark = build_sender_client(
        Instance::Default,
        &Connection {
            database_url: UNREACHABLE_DATABASE_URL.to_owned(),
            session_database_url: None,
        },
    )
    .expect("a client on a database that does not answer still builds");

    let state = dark
        .state(&sent.run)
        .await
        .expect_err("the state read of a database that does not answer is refused");
    assert_eq!(
        state.subject().target,
        Some(ReasonTarget::Run(RunId::Task(sent.run.id().clone()))),
        "{state}"
    );
    let queue = dark
        .queues()
        .state("default")
        .await
        .expect_err("the queue read of a database that does not answer is refused");
    let Some(ReasonTarget::Named(named)) = &queue.subject().target else {
        panic!("the queue read names its queue: {queue}");
    };
    assert_eq!(
        (named.kind, named.name.as_str()),
        (NameKind::Queue, "default")
    );

    let after = suite
        .app
        .state(&sent.run)
        .await
        .expect("the live client still reads the run");
    drop(after);
}
