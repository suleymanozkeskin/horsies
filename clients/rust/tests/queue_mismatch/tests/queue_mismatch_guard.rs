//! Queue validation scenarios (`horsies::check`, `Client::create`, and the test runtime on a fresh database).

use std::time::Duration;

use horsies::{
    CheckProblemCode, Client, Definitions, SendOutcome, Task, TestRuntime, TestSettings, WaitAnswer,
};
use horsies_program_test_support::database::ScratchDatabase;
use horsies_queue_mismatch_tests::{
    ConflictingFastCompute, FastCompute, OutOfRangeQueueTask, Ping, SlowCompute,
    UNUSED_DATABASE_URL, default_defs, multi_queue_defs, sender_config, worker_config,
};

#[test]
fn valid_single_queue_definitions_pass_check_and_create() {
    let defs = default_defs();
    let passed = horsies::check(&defs).expect("single-queue definitions should pass check");
    assert_eq!(passed.definitions, 1);

    let _client = Client::create(defs, sender_config(UNUSED_DATABASE_URL))
        .expect("single-queue client should create");
}

#[test]
fn valid_multi_queue_definitions_pass_check_and_worker_config() {
    let defs = multi_queue_defs();
    let passed = horsies::check(&defs).expect("multi-queue definitions should pass check");
    assert_eq!(passed.definitions, 2);

    let _client = Client::create(defs, worker_config(UNUSED_DATABASE_URL))
        .expect("worker serving fast and slow queues should create");
}

#[test]
fn worker_with_no_declared_queues_is_refused_at_create() {
    let invalid = Client::create(Definitions::new(), worker_config(UNUSED_DATABASE_URL))
        .expect_err("worker with no queues in definitions must fail create");

    assert!(
        invalid
            .problems
            .iter()
            .any(|p| p.code == CheckProblemCode::WorkerServesNoQueue),
        "expected WorkerServesNoQueue, got: {:?}",
        invalid.problems
    );
}

#[test]
fn conflicting_queue_settings_with_same_name_are_refused() {
    let defs = Definitions::new()
        .task::<FastCompute>()
        .task::<ConflictingFastCompute>();
    let invalid = horsies::check(&defs)
        .expect_err("two tasks declaring same queue name with different priorities must fail");

    assert!(
        invalid
            .problems
            .iter()
            .any(|p| p.code == CheckProblemCode::QueueNameRepeated),
        "expected QueueNameRepeated, got: {:?}",
        invalid.problems
    );
}

#[test]
fn out_of_range_queue_priority_is_refused() {
    let defs = Definitions::new().task::<OutOfRangeQueueTask>();
    let invalid = horsies::check(&defs).expect_err("queue priority 0 must fail check");

    assert!(
        invalid
            .problems
            .iter()
            .any(|p| p.code == CheckProblemCode::ValueOutOfBound),
        "expected ValueOutOfBound, got: {:?}",
        invalid.problems
    );
}

#[test]
fn valid_then_invalid_definition_poisons_client_create() {
    let defs = Definitions::new()
        .task::<FastCompute>()
        .task::<SlowCompute>()
        .task::<ConflictingFastCompute>();
    assert!(horsies::check(&defs).is_err());
    assert!(Client::create(defs, sender_config(UNUSED_DATABASE_URL)).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn valid_definitions_reach_broker_on_test_database() -> Result<(), Box<dyn std::error::Error>>
{
    let database = ScratchDatabase::create("queue_guard").await?;
    TestRuntime::run(
        default_defs(),
        TestSettings::new(database.url()),
        async |rt| -> Result<(), Box<dyn std::error::Error>> {
            let sent = match rt.app().send(Ping::call(())).await {
                SendOutcome::Sent(sent) => sent,
                other => return Err(format!("expected Sent, got {other:?}").into()),
            };
            rt.run_until_idle(50).await?;
            let WaitAnswer::Completed(reply) =
                rt.app().wait(&sent.run, Duration::from_secs(5)).await?
            else {
                return Err("the Ping run is still open".into());
            };
            assert_eq!(reply, "pong");
            Ok(())
        },
    )
    .await
}
