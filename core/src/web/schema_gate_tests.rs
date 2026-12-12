//! Tests of the schema gate: one answer and one code per cause. The pure
//! mapping first, then the gate on databases.

use std::sync::Arc;

use super::app::{probe_failure, schema_refusal};
use super::schema::{state_of_version, SchemaProbeError, SchemaState, SchemaStatus};
use super::{
    AccessGrant, Actions, Bytes, Method, RequestParts, StatusCode, Verdict, WebHandler,
    WebHandlerConfig, WebUiConfig,
};
use crate::broker::core_rows::RowDecodeError;
use crate::broker::pools::handle_for_test_url;
use crate::broker::{BrokerError, PoolSettingsError};
use crate::db::{CheckoutFailure, NotSentCause, PoolRole, StatementFailure};
use crate::test_support::TestDatabase;

const GRANT: AccessGrant = AccessGrant {
    view: Verdict::Allowed,
    act: Verdict::NotAsked,
};

fn handler_on(url: &str) -> WebHandler {
    WebHandler::new(
        Arc::new(handle_for_test_url(url)),
        WebHandlerConfig {
            actions: Actions::Enabled,
            ui: WebUiConfig::default(),
            client_version: "test".to_owned(),
        },
    )
}

async fn get(handler: &WebHandler, path: &str) -> (StatusCode, serde_json::Value) {
    let request = RequestParts {
        method: Method::GET,
        path: path.to_owned(),
        raw_query: None,
        intent_header: None,
        content_type: None,
        body: Bytes::new(),
        base_path: String::new(),
    };
    let parts = handler.handle(request, GRANT).await;
    let body = serde_json::from_slice(&parts.body).unwrap_or(serde_json::Value::Null);
    (parts.status, body)
}

async fn body_of(error: super::common::ApiError) -> (StatusCode, serde_json::Value) {
    let response = axum::response::IntoResponse::into_response(error);
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read the answer body");
    (status, serde_json::from_slice(&bytes).expect("a JSON body"))
}

fn status_of(state: SchemaState, version: Option<i64>) -> SchemaStatus {
    SchemaStatus {
        state,
        version,
        expected_version: 1,
    }
}

#[test]
fn a_ledger_version_is_classed_against_the_expected_version() {
    assert_eq!(state_of_version(Some(1), 1), SchemaState::Match);
    assert_eq!(state_of_version(Some(2), 1), SchemaState::Newer);
    assert_eq!(state_of_version(Some(0), 1), SchemaState::Older);
    assert_eq!(state_of_version(None, 1), SchemaState::LedgerEmpty);
}

#[test]
fn a_matching_schema_is_not_refused_and_every_other_state_has_its_own_code() {
    assert!(schema_refusal(status_of(SchemaState::Match, Some(1))).is_none());
    for (state, version, code) in [
        (SchemaState::Absent, None, "DATABASE_SCHEMA_OBJECT_MISSING"),
        (
            SchemaState::LedgerEmpty,
            None,
            "DATABASE_SCHEMA_NOT_OWN_CHAIN",
        ),
        (
            SchemaState::Newer,
            Some(2),
            "DATABASE_SCHEMA_NEWER_THAN_CLIENT",
        ),
        (
            SchemaState::Older,
            Some(0),
            "DATABASE_SCHEMA_OLDER_THAN_CLIENT",
        ),
    ] {
        let refusal = schema_refusal(status_of(state, version)).expect("a refusal");
        assert_eq!(refusal.status(), StatusCode::CONFLICT);
        assert_eq!(
            serde_json::to_value(refusal.code()).expect("code JSON"),
            code
        );
    }
}

#[tokio::test]
async fn pools_that_cannot_open_answer_503_database_unavailable() {
    let error = SchemaProbeError::PoolsCannotOpen(PoolSettingsError::Environment(
        crate::db::EnvironmentError::NotUnicode { name: "PGPASSWORD" },
    ));

    let (status, body) = body_of(probe_failure(&error)).await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "DATABASE_UNAVAILABLE");
    assert!(body["detail"]
        .as_str()
        .unwrap()
        .contains("pools cannot open"));
}

#[tokio::test]
async fn a_probe_statement_that_may_clear_answers_503_database_unavailable() {
    let error =
        SchemaProbeError::StatementFailed(BrokerError::Statement(StatementFailure::NotSent {
            statement: "web_schema_ledger_present",
            cause: NotSentCause::ConnectionClosed,
        }));

    let (status, body) = body_of(probe_failure(&error)).await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "DATABASE_UNAVAILABLE");
}

#[tokio::test]
async fn a_probe_statement_that_stays_failed_answers_500_read_failed() {
    let error =
        SchemaProbeError::StatementFailed(BrokerError::Statement(StatementFailure::NotSent {
            statement: "web_schema_ledger_present",
            cause: NotSentCause::Checkout(CheckoutFailure::PoolClosed {
                role: PoolRole::Main,
            }),
        }));

    let (status, body) = body_of(probe_failure(&error)).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["code"], "READ_FAILED");
}

#[tokio::test]
async fn a_probe_row_that_does_not_decode_answers_500_with_its_own_code() {
    let error = SchemaProbeError::RowUndecodable(RowDecodeError::NoRow {
        statement: "web_schema_ledger_version",
    });

    let (status, body) = body_of(probe_failure(&error)).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["code"], "DATABASE_SCHEMA_ROW_UNREADABLE");
}

async fn code_after_ledger_edit(edit: &str) -> (StatusCode, serde_json::Value) {
    let database = TestDatabase::create().await;
    database
        .client()
        .batch_execute(edit)
        .await
        .expect("edit the ledger of the test database");
    let handler = handler_on(database.url());
    get(&handler, "/api/tasks").await
}

#[tokio::test]
async fn a_ledger_above_this_build_answers_409_newer_than_client() {
    let (status, body) =
        code_after_ledger_edit("UPDATE horsies.horsies_migrations SET version = version + 1").await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_NEWER_THAN_CLIENT");
}

#[tokio::test]
async fn a_ledger_below_this_build_answers_409_older_than_client() {
    let (status, body) =
        code_after_ledger_edit("UPDATE horsies.horsies_migrations SET version = version - 1").await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_OLDER_THAN_CLIENT");
}

#[tokio::test]
async fn a_ledger_with_no_row_answers_409_not_own_chain() {
    let (status, body) = code_after_ledger_edit("DELETE FROM horsies.horsies_migrations").await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_NOT_OWN_CHAIN");
}
