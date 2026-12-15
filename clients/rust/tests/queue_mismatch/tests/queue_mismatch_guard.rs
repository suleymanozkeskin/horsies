//! Queue validation scenarios on the v9 Rust client (`horsies::check`,
//! `Client::create`, and `TestRuntime` broker reachability).

use horsies::{CheckProblemCode, Client, Definitions, Task, TestRuntime};
use horsies_queue_mismatch_tests::{
    default_defs, multi_queue_defs, sender_config, worker_config, ConflictingFastCompute,
    FastCompute, OutOfRangeQueueTask, Ping, SlowCompute, UNUSED_DATABASE_URL,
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
async fn valid_definitions_reach_broker_on_test_database() {
    let database = horsies_test_support::database::TestDatabase::create().await;
    let runtime = TestRuntime::create(default_defs(), database.url())
        .await
        .expect("TestRuntime should reach fresh TestDatabase");
    let now = runtime
        .app()
        .ops()
        .database_time()
        .await
        .expect("app reaches its database");
    assert!(now.timestamp() > 0);
    let sent = runtime
        .app()
        .send(Ping::call(()))
        .await
        .expect("send Ping should succeed");
    runtime.run_until_idle(50).await.expect("run Ping");
    let reply = runtime
        .app()
        .wait(&sent.run, std::time::Duration::from_secs(5))
        .await
        .expect("Ping should return pong");
    assert_eq!(reply, "pong");
    runtime.close().await;
}
