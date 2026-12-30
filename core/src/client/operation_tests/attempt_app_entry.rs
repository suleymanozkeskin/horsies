//! The typed entry of `attempt.app` on a direct attempt: the operation builds
//! from its request with the client of the attempt and runs with the origin of
//! the attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::client::client_core::tests::{checked_on, small_config};
use crate::client::ClientCore;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::refusal::{ContractDefect, DefectCause, RefusalKind, RegisteredName};
use perennial_core_operations::client_calls::attempt::AttemptApp;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::operations::attempts::tests::support::{
    raised_defect, started_attempt, StartedAttempt, XorCodec,
};
use perennial_core_operations::operations::attempts::{
    PublishFromAttempt, PublishedBytes, PublishedValueName,
};
use perennial_core_operations::operations::reads::{
    ExpectedDefinition, PublicTaskRunLifecycle, PublishedRead, ReadTaskPublished, ReadTaskState,
};
use perennial_core_operations::operations::wire::families::attempts::relayed::read_reply;
use perennial_core_operations::operations::wire::run::encode_answer;
use perennial_core_operations::operations::wire::WireReply;

fn codec() -> Arc<XorCodec> {
    Arc::new(XorCodec {
        key: 0x21,
        erased_root: None,
    })
}

fn client_of(attempt: &StartedAttempt) -> ClientCore {
    ClientCore::create(checked_on(
        small_config(attempt.fixture.pool.url()),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ))
}

fn read_request(attempt: &StartedAttempt, name: &str) -> ReadTaskPublished {
    ReadTaskPublished {
        run: attempt.run.run,
        expected: ExpectedDefinition::Any,
        value: RegisteredName::new(name.to_owned()).expect("a name"),
    }
}

#[tokio::test]
async fn a_direct_attempt_runs_an_app_operation_from_its_typed_request() {
    let attempt = started_attempt("app-entry-read", codec()).await;
    attempt.declare_value("progress").await;
    let app = client_of(&attempt).attempt_app();
    let handle = attempt.handle().serving_app(app);
    handle
        .run(PublishFromAttempt {
            run: attempt.run,
            name: PublishedValueName::new("progress".to_owned()).expect("a name"),
            value: PublishedBytes::new(b"40".to_vec()).expect("a value"),
        })
        .await
        .expect("the attempt publishes");
    let answer = handle
        .run_app::<ReadTaskPublished>(read_request(&attempt, "progress"))
        .await
        .expect("the app read answers");
    let PublishedRead::Published(fact) = answer else {
        panic!("the value was published");
    };
    assert_eq!(fact.value.as_bytes(), b"40");
    assert_eq!(fact.publish_count, 1);
}

/// The worker of a client drains on its own connections: a program that closes
/// the client meanwhile does not break the calls of the running attempts.
#[tokio::test]
async fn an_attempt_of_a_worker_calls_its_app_after_the_client_was_closed() {
    let attempt = started_attempt("app-entry-closed", codec()).await;
    let client = client_of(&attempt);
    let handle = attempt.handle().serving_app(client.attempt_app());
    let _closed = client.close().await;
    let refusal = handle
        .run_app::<ReadTaskPublished>(read_request(&attempt, "never_declared"))
        .await
        .expect_err("the task declares no such value");
    assert!(
        matches!(
            refusal.kind,
            RefusalKind::InvalidCall {
                code: InvalidCallCode::PublishedValueNotDeclared,
                ..
            }
        ),
        "{refusal:?}"
    );
}

#[tokio::test]
async fn a_refusal_of_an_app_operation_on_a_direct_attempt_is_a_value() {
    let attempt = started_attempt("app-entry-refused", codec()).await;
    let app = client_of(&attempt).attempt_app();
    let handle = attempt.handle().serving_app(app);
    let refusal = handle
        .run_app::<ReadTaskPublished>(read_request(&attempt, "never_declared"))
        .await
        .expect_err("the task declares no such value");
    assert!(
        matches!(
            refusal.kind,
            RefusalKind::InvalidCall {
                code: InvalidCallCode::PublishedValueNotDeclared,
                ..
            }
        ),
        "{refusal:?}"
    );
}

#[tokio::test]
async fn an_attempt_that_no_client_serves_raises_the_defect_for_an_app_operation() {
    let attempt = started_attempt("app-entry-no-client", codec()).await;
    let handle = attempt.handle().serving_app(AttemptApp::NoClient);
    let defect =
        raised_defect(handle.run_app::<ReadTaskPublished>(read_request(&attempt, "progress")))
            .await;
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::AttemptServesNoApp
        }
    );
}

/// The value that a relayed attempt reads is the answer that the parent wrote
/// from the value that a direct attempt gets: the same value.
#[tokio::test]
async fn a_state_read_gives_one_value_through_a_direct_attempt_and_a_relayed_attempt() {
    let attempt = started_attempt("app-entry-state", codec()).await;
    let app = client_of(&attempt).attempt_app();
    let handle = attempt.handle().serving_app(app);
    let direct = handle
        .run_app::<ReadTaskState>(ReadTaskState {
            run: attempt.run.run,
            expected: ExpectedDefinition::Any,
        })
        .await
        .expect("the state read answers");
    assert_eq!(direct.run.task_run_id, attempt.run.run.uuid());
    assert!(
        matches!(direct.state, PublicTaskRunLifecycle::Live(_)),
        "{direct:?}"
    );
    let written = encode_answer(&direct);
    let reply = WireReply::Answered {
        meta: serde_json::to_vec(&serde_json::json!({ "answer": written.json })).expect("writes"),
        values: written.values,
    };
    let relayed =
        read_reply::<perennial_core_operations::operations::reads::PublicTaskRunState>(reply)
            .expect("the relayed reply reads");
    assert_eq!(relayed, direct);
}
