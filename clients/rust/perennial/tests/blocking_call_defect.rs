//! A blocking call on a thread that an async runtime drives is a defect of the caller. The defect names the call.
//! No database is needed: the runtime refuses the call before the future is polled.

use std::panic::{AssertUnwindSafe, catch_unwind};

use perennial::{Config, Database, Definitions, PerennialDefect, blocking};

const UNUSED_DB: &str = "postgresql://postgres@127.0.0.1:1/unused";

fn defect_of(attempt: impl FnOnce()) -> PerennialDefect {
    let payload = catch_unwind(AssertUnwindSafe(attempt))
        .expect_err("a blocking call on a runtime thread must panic");
    payload
        .downcast::<PerennialDefect>()
        .map(|boxed| *boxed)
        .expect("the panic payload is a PerennialDefect")
}

#[tokio::test]
async fn a_blocking_call_on_a_runtime_thread_is_a_defect_that_names_the_call() {
    let client =
        blocking::Client::create(Definitions::new(), Config::new(Database::new(UNUSED_DB)))
            .expect("a client with no definition and a database url is a valid config");
    let defect = defect_of(|| {
        let _ = client.ops().database_time();
    });
    assert_eq!(defect.subject, "blocking Ops::database_time");
    assert!(
        defect.cause.contains("call the async form of the call"),
        "{}",
        defect.cause
    );
}

#[tokio::test]
async fn two_blocking_calls_on_a_runtime_thread_name_their_own_calls() {
    let client =
        blocking::Client::create(Definitions::new(), Config::new(Database::new(UNUSED_DB)))
            .expect("a valid config");
    let queues = defect_of(|| {
        let _ = client.queues().state("default");
    });
    let health = defect_of(|| {
        let _ = client.ops().health();
    });
    assert_eq!(queues.subject, "blocking Queues::state");
    assert_eq!(health.subject, "blocking Ops::health");
}
