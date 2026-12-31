//! Tests of the schema gate: the connect of the client admits the schema or
//! refuses it, and each refusal has one status and one code. The pure
//! mapping first, then the gate on databases.

use std::sync::Arc;

use super::common::ApiCode;
use super::db_tests::{post, ACTION_ROUTES, BOTH};
use super::refusal_answer::{answer_of_panic, api_error_of_kind, DefectSite};
use super::schema::{SchemaState, SchemaStatus};
use super::{
    AccessGrant, Actions, Bytes, Method, RequestParts, ServedHosts, StatusCode, Verdict, WebHandler,
    WebHandlerConfig, WebUiConfig,
};
use crate::client::operation_tests::wire_sends_test_support::client_on;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal,
    RefusalDetail, RefusalKind, RefusalSubject, SchemaVersions, StoredWhat, SubjectTarget,
};
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::migrations::expected_schema_version;
use perennial_core_store::test_support::TestDatabase;

const GRANT: AccessGrant = AccessGrant {
    view: Verdict::Allowed,
    act: Verdict::NotAsked,
};

fn handler_on(url: &str) -> WebHandler {
    WebHandler::new(
        Arc::new(client_on(url)),
        WebHandlerConfig {
            hosts: ServedHosts::Every,
            actions: Actions::Enabled,
            ui: WebUiConfig::default(),
            client_version: "test".to_owned(),
        },
    )
}

async fn get(handler: &WebHandler, path: &str) -> (StatusCode, serde_json::Value) {
    get_as(handler, path, GRANT).await
}

async fn get_as(
    handler: &WebHandler,
    path: &str,
    grant: AccessGrant,
) -> (StatusCode, serde_json::Value) {
    let request = RequestParts {
        method: Method::GET,
        path: path.to_owned(),
        raw_query: None,
        intent_header: None,
        content_type: None,
        host: None,
        body: Bytes::new(),
        base_path: String::new(),
    };
    let parts = handler.handle(request, grant).await;
    let body = serde_json::from_slice(&parts.body).unwrap_or(serde_json::Value::Null);
    (parts.status, body)
}

fn code_text(code: ApiCode) -> serde_json::Value {
    serde_json::to_value(code).expect("a code is JSON")
}

#[test]
fn every_schema_cause_of_the_connect_answers_409_with_its_own_code() {
    for (code, wire) in [
        (
            DeployCode::DatabaseSchemaObjectMissing,
            "DATABASE_SCHEMA_OBJECT_MISSING",
        ),
        (
            DeployCode::DatabaseSchemaNotOwnChain,
            "DATABASE_SCHEMA_NOT_OWN_CHAIN",
        ),
        (
            DeployCode::DatabaseSchemaHasNoUpgradePath,
            "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH",
        ),
        (
            DeployCode::DatabaseSchemaNewerThanClient,
            "DATABASE_SCHEMA_NEWER_THAN_CLIENT",
        ),
        (
            DeployCode::DatabaseSchemaOlderThanClient,
            "DATABASE_SCHEMA_OLDER_THAN_CLIENT",
        ),
        (
            DeployCode::DatabaseSchemaVersionDiffersFromClient,
            "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT",
        ),
        (
            DeployCode::DatabaseOfOtherClientFamily,
            "DATABASE_OF_OTHER_CLIENT_FAMILY",
        ),
    ] {
        let refusal = api_error_of_kind(&RefusalKind::Deploy(code), "the connect refused");
        assert_eq!(refusal.status(), StatusCode::CONFLICT, "{code:?}");
        assert_eq!(code_text(refusal.code()), wire, "{code:?}");
    }
}

#[test]
fn a_database_that_does_not_answer_is_503_and_a_failure_that_stays_is_500() {
    let unreachable = api_error_of_kind(
        &RefusalKind::Transient(TransientCode::DatabaseUnreachable),
        "no answer",
    );
    let lost = api_error_of_kind(
        &RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
        "cut",
    );
    let refused = api_error_of_kind(
        &RefusalKind::Deploy(DeployCode::DatabaseAuthenticationRefused),
        "password",
    );

    for (error, status, code) in [
        (
            unreachable,
            StatusCode::SERVICE_UNAVAILABLE,
            "DATABASE_UNAVAILABLE",
        ),
        (
            lost,
            StatusCode::SERVICE_UNAVAILABLE,
            "DATABASE_UNAVAILABLE",
        ),
        (refused, StatusCode::INTERNAL_SERVER_ERROR, "READ_FAILED"),
    ] {
        assert_eq!(error.status(), status);
        assert_eq!(code_text(error.code()), code);
    }
}

#[test]
fn a_leaf_that_does_not_exist_yet_has_its_own_503_code() {
    let error = api_error_of_kind(
        &RefusalKind::Transient(TransientCode::IdRangeNotOpen),
        "the end leaf is not made",
    );

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error.code(), ApiCode::IdRangeNotOpen);
}

#[test]
fn a_missing_partition_of_an_uncovered_window_has_its_own_409_code() {
    let error = api_error_of_kind(
        &RefusalKind::Deploy(DeployCode::DatabasePartitionMissing),
        "the end partition is missing in an earlier window",
    );

    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.code(), ApiCode::DatabasePartitionMissing);
    assert_eq!(code_text(error.code()), "DATABASE_PARTITION_MISSING");
}

#[test]
fn an_argument_refusal_is_400_and_two_arguments_have_their_own_code() {
    let plain = api_error_of_kind(
        &RefusalKind::InvalidCall {
            code: InvalidCallCode::TextSizeOutOfRange,
            field: CallField::Reason,
        },
        "the reason is empty",
    );
    let no_key_field = api_error_of_kind(
        &RefusalKind::InvalidCall {
            code: InvalidCallCode::RunLimitHasNoKeyField,
            field: CallField::Key,
        },
        "no key field",
    );
    let not_by_creating_run = api_error_of_kind(
        &RefusalKind::InvalidCall {
            code: InvalidCallCode::RunLimitNotKeyedByCreatingRun,
            field: CallField::Key,
        },
        "not by creating run",
    );

    for (error, code) in [
        (plain, ApiCode::InvalidInput),
        (no_key_field, ApiCode::RunLimitHasNoKeyField),
        (not_by_creating_run, ApiCode::RunLimitNotKeyedByCreatingRun),
    ] {
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        assert_eq!(error.code(), code);
    }
}

#[test]
fn a_lost_reply_answers_503_outcome_unknown_and_tells_to_repeat_with_the_command_id() {
    let error = api_error_of_kind(
        &RefusalKind::OutcomeUnknownReadsTheState,
        "the reply was lost",
    );

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error.code(), ApiCode::LostReply);
    assert!(error.detail().contains("command_id"), "{}", error.detail());
}

#[test]
fn a_refusal_that_no_web_operation_produces_is_500_unexpected_refusal() {
    let error = api_error_of_kind(&RefusalKind::RerunRefusedSourceCompleted, "a rerun");

    assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(error.code(), ApiCode::UnexpectedRefusal);
}

#[test]
fn only_the_four_schema_states_of_the_page_come_from_a_refusal() {
    for (code, state) in [
        (DeployCode::DatabaseSchemaObjectMissing, SchemaState::Absent),
        (
            DeployCode::DatabaseSchemaNotOwnChain,
            SchemaState::LedgerEmpty,
        ),
        (
            DeployCode::DatabaseSchemaNewerThanClient,
            SchemaState::Newer,
        ),
        (
            DeployCode::DatabaseSchemaOlderThanClient,
            SchemaState::Older,
        ),
    ] {
        let status = SchemaStatus::of_refusal(&refusal_of(
            RefusalKind::Deploy(code),
            SubjectTarget::NoTarget,
        ))
        .expect("a state");
        assert_eq!(status.state, state, "{code:?}");
        assert_eq!(status.version, None);
    }
    for kind in [
        RefusalKind::Deploy(DeployCode::DatabaseSchemaVersionDiffersFromClient),
        RefusalKind::Deploy(DeployCode::DatabaseOfOtherClientFamily),
        RefusalKind::Deploy(DeployCode::SchemaMigrationBlockedByOlderWorkers),
        RefusalKind::Transient(TransientCode::DatabaseUnreachable),
        RefusalKind::RunNotFound,
    ] {
        let refusal = refusal_of(kind.clone(), SubjectTarget::NoTarget);
        assert!(SchemaStatus::of_refusal(&refusal).is_none(), "{kind:?}");
    }
}

/// A refusal of `kind` for the gate call, with `target`.
fn refusal_of(kind: RefusalKind, target: SubjectTarget) -> Refusal {
    Refusal::new(
        kind,
        RefusalSubject {
            call: CallName::Serve,
            target,
        },
        RefusalDetail::new("the connect refused"),
    )
}

#[test]
fn a_newer_or_older_schema_reports_the_found_and_the_client_version_as_numbers() {
    let newer = refusal_of(
        RefusalKind::Deploy(DeployCode::DatabaseSchemaNewerThanClient),
        SubjectTarget::SchemaVersions(SchemaVersions {
            found: 7,
            build: 3,
            oldest_served: Some(5),
        }),
    );
    let status = SchemaStatus::of_refusal(&newer).expect("a state");
    assert_eq!(status.state, SchemaState::Newer);
    assert_eq!(status.version, Some(7));
    assert_eq!(status.expected_version, 3);

    let older = refusal_of(
        RefusalKind::Deploy(DeployCode::DatabaseSchemaOlderThanClient),
        SubjectTarget::SchemaVersions(SchemaVersions {
            found: 1,
            build: 4,
            oldest_served: None,
        }),
    );
    let status = SchemaStatus::of_refusal(&older).expect("a state");
    assert_eq!(status.state, SchemaState::Older);
    assert_eq!(status.version, Some(1));
    assert_eq!(status.expected_version, 4);
}

fn defect_of(cause: DefectCause) -> Box<dyn std::any::Any + Send> {
    Box::new(PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Conversion),
        cause,
    })
}

#[test]
fn a_stored_row_that_does_not_read_back_answers_500_with_the_code_of_its_site() {
    let cause = || DefectCause::StoredValueCorrupt {
        what: StoredWhat::RowShape,
    };

    let at_gate = answer_of_panic(defect_of(cause()), DefectSite::Gate);
    let in_call = answer_of_panic(defect_of(cause()), DefectSite::Call);

    assert_eq!(at_gate.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(at_gate.code(), ApiCode::DatabaseSchemaRowUnreadable);
    assert_eq!(in_call.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(in_call.code(), ApiCode::StoredRowRefused);
}

#[test]
fn a_command_id_used_for_another_command_answers_409() {
    let answer = super::refusal_answer::api_error_of_kind(
        &perennial_core_model::refusal::RefusalKind::CommandIdReused,
        "the command id was used for another command",
    );

    assert_eq!(answer.status(), StatusCode::CONFLICT);
    assert_eq!(answer.code(), ApiCode::CommandIdReused);
}

#[test]
fn any_other_defect_and_any_other_panic_unwinds_on() {
    let other_defect = std::panic::catch_unwind(|| {
        answer_of_panic(
            defect_of(DefectCause::ClientUsedAfterClose),
            DefectSite::Call,
        )
    });
    let plain_panic =
        std::panic::catch_unwind(|| answer_of_panic(Box::new("a plain panic"), DefectSite::Gate));

    let payload = other_defect.expect_err("a defect of another cause unwinds");
    let defect = payload
        .downcast::<PerennialDefect>()
        .expect("the defect itself unwinds");
    assert_eq!(defect.cause, DefectCause::ClientUsedAfterClose);
    let payload = plain_panic.expect_err("a plain panic unwinds");
    assert_eq!(
        payload.downcast_ref::<&str>(),
        Some(&"a plain panic"),
        "the payload is the one that was raised"
    );
}

/// A row above this build's version, with a minimum above it: no build of
/// this version works on the database.
const NEWER_ROW: &str = "INSERT INTO perennial.perennial_migrations \
    (version, description, installed_on, checksum, execution_time, min_compatible_version) \
    SELECT max(version) + 1, 'later', now(), '\\x00'::bytea, 0, max(version) + 1 \
    FROM perennial.perennial_migrations";

/// A row above this build's version, with a minimum that this build meets: the
/// later migration changed the schema in a way that every build of the line
/// serves.
const LATER_ROW_THIS_BUILD_SERVES: &str = "INSERT INTO perennial.perennial_migrations \
    (version, description, installed_on, checksum, execution_time, min_compatible_version) \
    SELECT max(version) + 1, 'later', now(), '\\x01'::bytea, 0, 1 \
    FROM perennial.perennial_migrations";

/// The baseline row, moved to a version that no release has (the range CHECK that
/// keeps real rows at 1 or above is dropped first).
const VERSION_BELOW_THE_BASELINE: &str = "ALTER TABLE perennial.perennial_migrations \
    DROP CONSTRAINT perennial_migrations_min_compatible_range; \
    UPDATE perennial.perennial_migrations SET version = 0";

async fn code_after_ledger_edit(edit: &str) -> (StatusCode, serde_json::Value) {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .batch_execute(edit)
        .await
        .expect("edit the ledger of the test database");
    let handler = handler_on(database.url());
    get(&handler, "/api/tasks").await
}

/// The schema probe of the web handler admits a database that holds a later migration whose minimum this build
/// meets: the page reports a match with actions enabled, and a read answers 200. A later migration whose minimum is
/// above this build is the case of `a_ledger_above_this_build_answers_409_newer_than_client`.
#[tokio::test]
async fn the_schema_probe_matches_beside_a_later_migration_that_this_build_serves() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .batch_execute(LATER_ROW_THIS_BUILD_SERVES)
        .await
        .expect("add the later migration row");
    let handler = handler_on(database.url());

    let (meta_status, meta) = get_as(&handler, "/api/meta", BOTH).await;
    let (read_status, read) = get(&handler, "/api/tasks").await;

    assert_eq!(meta_status, StatusCode::OK, "{meta}");
    assert_eq!(meta["schema"]["state"], "MATCH", "{meta}");
    assert_eq!(meta["actions"], "ENABLED", "{meta}");
    assert_eq!(read_status, StatusCode::OK, "{read}");
}

#[tokio::test]
async fn a_ledger_above_this_build_answers_409_newer_than_client() {
    let (status, body) = code_after_ledger_edit(NEWER_ROW).await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_NEWER_THAN_CLIENT");
}

/// A ledger with a version below the baseline is not a
/// prefix of the chain: it is not the chain of this build. `OLDER_THAN_CLIENT`
/// is the answer for a prefix of a longer chain; the mapping test above holds
/// its code.
#[tokio::test]
async fn a_ledger_version_the_chain_does_not_ship_answers_409_not_own_chain() {
    let (status, body) = code_after_ledger_edit(VERSION_BELOW_THE_BASELINE).await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_NOT_OWN_CHAIN");
}

#[tokio::test]
async fn a_ledger_with_no_row_answers_409_not_own_chain() {
    let (status, body) = code_after_ledger_edit("DELETE FROM perennial.perennial_migrations").await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_NOT_OWN_CHAIN");
}

#[tokio::test]
async fn a_ledger_row_with_the_text_of_another_build_answers_409_version_differs() {
    let (status, body) = code_after_ledger_edit(
        "UPDATE perennial.perennial_migrations SET checksum = '\\x00'::bytea",
    )
    .await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT");
}

#[tokio::test]
async fn a_database_of_another_client_family_answers_409_other_client_family() {
    let (status, body) =
        code_after_ledger_edit("UPDATE perennial.perennial_client_family SET family = 'PYTHON'")
            .await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_OF_OTHER_CLIENT_FAMILY");
}

#[tokio::test]
async fn the_meta_route_reports_each_schema_state_of_the_page_with_200() {
    for (edit, state, found) in [
        (
            NEWER_ROW,
            "NEWER",
            serde_json::json!(expected_schema_version() + 1),
        ),
        (
            VERSION_BELOW_THE_BASELINE,
            "LEDGER_EMPTY",
            serde_json::Value::Null,
        ),
        (
            "DELETE FROM perennial.perennial_migrations",
            "LEDGER_EMPTY",
            serde_json::Value::Null,
        ),
    ] {
        let database = perennial_core_store::test_support::installed_database().await;
        database
            .client()
            .batch_execute(edit)
            .await
            .expect("edit the ledger");
        let handler = handler_on(database.url());

        let (status, meta) = get_as(&handler, "/api/meta", BOTH).await;

        assert_eq!(status, StatusCode::OK, "{meta}");
        assert_eq!(meta["schema"]["state"], state, "{meta}");
        assert_eq!(meta["schema"]["version"], found, "{meta}");
        assert_eq!(
            meta["schema"]["expected_version"],
            expected_schema_version(),
            "{meta}"
        );
        assert_eq!(meta["actions"], "DISABLED", "{meta}");
        assert_eq!(meta["actions_disabled_reason"], "SCHEMA_INCOMPATIBLE");
    }
}

#[tokio::test]
async fn the_meta_route_of_a_ledger_text_of_another_build_answers_the_refusal() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .batch_execute("UPDATE perennial.perennial_migrations SET checksum = '\\x00'::bytea")
        .await
        .expect("edit the ledger");
    let handler = handler_on(database.url());

    let (status, body) = get_as(&handler, "/api/meta", BOTH).await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT");
}

#[tokio::test]
async fn every_action_route_inherits_the_schema_gate() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .batch_execute(NEWER_ROW)
        .await
        .expect("edit the ledger");
    let handler = handler_on(database.url());

    for (path, body) in ACTION_ROUTES {
        let (status, answer) = post(&handler, path, body).await;

        assert_eq!(status, StatusCode::CONFLICT, "{path}: {answer}");
        assert_eq!(
            answer["code"], "DATABASE_SCHEMA_NEWER_THAN_CLIENT",
            "{path}"
        );
    }
}
