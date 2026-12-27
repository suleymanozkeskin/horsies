//! Attempt lifecycle records on a live v0.9 worker: each ended attempt exposes
//! its attempt number, claim count, and monotonic timestamps through
//! `client.attempts(&run)`, both with notice handlers off and on.

use std::time::Duration;

use perennial::{AttemptEnd, AttemptFacts, Task};
use perennial_test_worker::harness::{Must, Suite, succeeded};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::basic::{Simple, SimpleInput};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(15);
const TASKS: i64 = 3;

async fn each_attempt_records_its_lifecycle(instance: Instance) {
    let suite = Suite::start(BIN, instance).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let mut runs = Vec::new();
    for x in 0..TASKS {
        let sent = suite
            .app
            .send(Simple::call(SimpleInput { x }))
            .await
            .must("send e2e_simple");
        assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, x * 2);
        runs.push(sent.run);
    }

    for run in &runs {
        let attempts = suite
            .app
            .attempts(run)
            .await
            .must("read attempts of completed run");
        assert_eq!(attempts.len(), 1, "expected 1 attempt, got {attempts:?}");
        let AttemptFacts::Ended(attempt) = &attempts[0] else {
            panic!("expected an ended attempt, got {:?}", attempts[0]);
        };
        assert_eq!(attempt.number, 1);
        assert_eq!(attempt.claims, 1);
        let began = attempt
            .began_at
            .must("began_at should be recorded on completed attempt");
        let ended = match &attempt.end {
            AttemptEnd::Completed { ended_at } => *ended_at,
            other => panic!("expected AttemptEnd::Completed, got {other:?}"),
        };
        assert!(attempt.claimed_at <= began, "claimed <= began: {attempt:?}");
        assert!(began <= ended, "began <= ended: {attempt:?}");
    }
}

#[tokio::test]
#[serial]
async fn test_each_attempt_records_its_placement_with_telemetry_off() {
    each_attempt_records_its_lifecycle(Instance::Default).await;
}

#[tokio::test]
#[serial]
async fn test_each_attempt_records_its_placement_with_telemetry_on() {
    each_attempt_records_its_lifecycle(Instance::Handlers).await;
}
