//! Tests of the conversions: the database failure rule on each SQLSTATE
//! classification, each statement access and each repair of a lost reply, and
//! one case for each variant of the shared error enums.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::error::DbError;
use uuid::Uuid;

use super::*;
use crate::client_calls::refusal_of::connect::schema_stop_failure;
use crate::client_calls::refusal_of::database::database_failure;
use crate::operations::{
    CallName, CallSite, LostCallRecord, LostCallText, LostReplyRepair, StatementAccess,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    parse_connection_url, AbortedBy, CancelRequestOutcome, CheckoutFailure, ConnectError,
    ConnectFailure, ConnectPlanError, ConnectionEnvironment, EnvironmentError, NotSentCause,
    PoolRole, PoolSizingError, RefusalCause, StatementFailure, UnknownOutcomeCause, UrlError,
};
use perennial_core_db::process_runtime::{OsErrorCode, ProcessRuntimeRefusal};
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::PostgresConfigError;
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    BoundedRunIds, CallerStatementCause, ContractDefect, CoreComponent, DefectCause, DefectSubject,
    PerennialDefect, RefusalKind, RunId, SchemaVersions, StoredWhat, SubjectTarget, TaskRunId,
    UnclassifiedSqlState,
};
use perennial_core_store::broker::client_family::{
    FamilyCheckFailure, FamilyMismatch, RecordedFamily,
};
use perennial_core_store::broker::connect::{ConnectionSettingsSource, ProcessConnectError};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::error::InstallLockFailure;
use perennial_core_store::broker::installation::InstallationQueryFailure;
use perennial_core_store::broker::migrations::{SchemaContent, SchemaInstallError};
use perennial_core_store::broker::pools::PoolSettingsError;
use perennial_core_store::broker::process_listener::{
    ListenError, ListenerPlanError, SessionCheckFailure,
};
use perennial_core_store::broker::schema_admission::SchemaStop;
use perennial_core_store::broker::BrokerError;
use perennial_core_store::history::enqueue::SendPart;
use perennial_core_store::history::errors::HistoryError;

fn record() -> LostCallRecord {
    LostCallRecord::new(
        CallName::Send,
        BoundedRunIds::new(vec![RunId::Task(TaskRunId::new(Uuid::nil()))]).expect("one id"),
        LostCallText::new("text".to_owned()).expect("a short text"),
        crate::operations::LostCallKeying::Unkeyed,
    )
}

fn site(access: StatementAccess, lost_reply: LostReplyRepair) -> CallSite {
    CallSite {
        call: CallName::Send,
        access,
        lost_reply,
    }
}

fn write_site() -> CallSite {
    site(StatementAccess::Writes, LostReplyRepair::Repeat(record()))
}

async fn server_error(code: &str) -> DbError {
    perennial_core_db::db_test_support::errors::raised_server_error(code, "test refusal").await
}

async fn refused(code: &str) -> StatementFailure {
    StatementFailure::StatementRefused {
        statement: "test_statement",
        cause: RefusalCause::Server(Box::new(server_error(code).await)),
    }
}

fn reply_lost() -> StatementFailure {
    StatementFailure::OutcomeUnknown {
        statement: "test_statement",
        cause: UnknownOutcomeCause::NoReplyWithinBound {
            bound: Duration::from_secs(1),
            grace: Duration::from_secs(1),
            cancel: CancelRequestOutcome::Sent,
        },
    }
}

fn not_sent(cause: NotSentCause) -> StatementFailure {
    StatementFailure::NotSent {
        statement: "test_statement",
        cause,
    }
}

fn kind_of(failure: &Failure) -> &RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("expected a refusal, met {defect:?}"),
    }
}

fn defect_cause(failure: Failure) -> DefectCause {
    match failure {
        Failure::Defect(PerennialDefect { cause, .. }) => cause,
        Failure::Refused { kind, .. } => panic!("expected a defect, met {kind:?}"),
    }
}

fn contract(what: ContractDefect) -> DefectCause {
    DefectCause::ContractBroken { what }
}

#[tokio::test]
async fn a_refused_transient_sqlstate_is_a_transient_refusal_on_a_read_and_on_a_write() {
    let failure = refused("40001").await;
    for access in [StatementAccess::ReadOnly, StatementAccess::Writes] {
        let answer = database_failure(&failure, &site(access, LostReplyRepair::ReadOnly));
        assert_eq!(
            kind_of(&answer),
            &RefusalKind::Transient(TransientCode::DatabaseTransactionConflict)
        );
    }
}

#[tokio::test]
async fn a_server_that_refuses_a_write_with_completion_unknown_has_lost_its_reply() {
    for sqlstate in ["40003", "08007"] {
        let failure = refused(sqlstate).await;
        let keyed = database_failure(&failure, &write_site());
        assert!(
            matches!(kind_of(&keyed), RefusalKind::OutcomeUnknown { .. }),
            "{sqlstate}: {keyed:?}"
        );
        let unkeyed = database_failure(
            &failure,
            &site(StatementAccess::Writes, LostReplyRepair::CallAgain),
        );
        assert_eq!(
            kind_of(&unkeyed),
            &RefusalKind::OutcomeUnknownCallAgain,
            "{sqlstate}"
        );
    }
}

#[tokio::test]
async fn a_server_that_refuses_a_read_with_completion_unknown_answers_a_transient_refusal() {
    let read = site(StatementAccess::ReadOnly, LostReplyRepair::ReadOnly);
    assert_eq!(
        kind_of(&database_failure(&refused("40003").await, &read)),
        &RefusalKind::Transient(TransientCode::DatabaseStatementCompletionUnknown)
    );
    assert_eq!(
        kind_of(&database_failure(&refused("08007").await, &read)),
        &RefusalKind::Transient(TransientCode::DatabaseTransactionResolutionUnknown)
    );
}

#[tokio::test]
async fn a_refused_deploy_sqlstate_is_a_deploy_refusal() {
    let failure = refused("42501").await;
    let answer = database_failure(&failure, &write_site());
    assert_eq!(
        kind_of(&answer),
        &RefusalKind::Deploy(DeployCode::DatabasePermissionDenied)
    );
}

#[tokio::test]
async fn a_failed_statement_on_the_callers_transaction_is_a_failed_caller_transaction_with_its_code(
) {
    let caller = site(
        StatementAccess::CallerTransaction,
        LostReplyRepair::ReadOnly,
    );
    let transient = database_failure(&refused("40001").await, &caller);
    assert_eq!(
        kind_of(&transient),
        &RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::DatabaseTransactionConflict)
        }
    );
    let deploy = database_failure(&refused("42501").await, &caller);
    assert_eq!(
        kind_of(&deploy),
        &RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Deploy(DeployCode::DatabasePermissionDenied)
        }
    );
}

#[tokio::test]
async fn a_classification_has_its_own_form_for_each_statement_access() {
    let accesses = [
        StatementAccess::ReadOnly,
        StatementAccess::Writes,
        StatementAccess::CallerTransaction,
    ];
    let transient = TransientCode::DatabaseTransactionConflict;
    let deploy_code = DeployCode::DatabasePermissionDenied;
    for access in accesses {
        let at = site(access, LostReplyRepair::CallAgain);
        let on_caller = access == StatementAccess::CallerTransaction;
        let answer = database_failure(&refused("40001").await, &at);
        let expected = match on_caller {
            true => RefusalKind::CallerTransactionFailed {
                cause: CallerStatementCause::Transient(transient),
            },
            false => RefusalKind::Transient(transient),
        };
        assert_eq!(kind_of(&answer), &expected, "{access:?}");
        let answer = database_failure(&refused("42501").await, &at);
        let expected = match on_caller {
            true => RefusalKind::CallerTransactionFailed {
                cause: CallerStatementCause::Deploy(deploy_code),
            },
            false => RefusalKind::Deploy(deploy_code),
        };
        assert_eq!(kind_of(&answer), &expected, "{access:?}");
        let answer = database_failure(&refused("P0001").await, &at);
        assert!(
            matches!(
                defect_cause(answer),
                DefectCause::UnrecognizedSqlState { .. }
            ),
            "{access:?}"
        );
    }
}

#[test]
fn a_lost_reply_of_a_write_is_answered_by_how_the_call_is_repaired() {
    let repeat = database_failure(&reply_lost(), &write_site());
    assert_eq!(
        kind_of(&repeat),
        &RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record()
        }
    );
    let again = database_failure(
        &reply_lost(),
        &site(StatementAccess::Writes, LostReplyRepair::CallAgain),
    );
    assert_eq!(kind_of(&again), &RefusalKind::OutcomeUnknownCallAgain);
}

#[test]
fn a_write_that_is_repaired_as_a_read_and_loses_its_reply_is_a_defect() {
    let answer = database_failure(
        &reply_lost(),
        &site(StatementAccess::Writes, LostReplyRepair::ReadOnly),
    );
    assert_eq!(
        defect_cause(answer),
        contract(ContractDefect::ReadAnsweredOutcomeUnknown)
    );
}

#[test]
fn a_lost_reply_of_a_read_is_a_lost_connection() {
    let answer = database_failure(
        &reply_lost(),
        &site(StatementAccess::ReadOnly, LostReplyRepair::ReadOnly),
    );
    assert_eq!(
        kind_of(&answer),
        &RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
}

#[test]
fn a_lost_reply_on_the_callers_transaction_is_a_failed_caller_transaction_with_a_lost_connection() {
    let answer = database_failure(
        &reply_lost(),
        &site(
            StatementAccess::CallerTransaction,
            LostReplyRepair::ReadOnly,
        ),
    );
    assert_eq!(
        kind_of(&answer),
        &RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::DatabaseConnectionLost)
        }
    );
}

/// The core ended its work on the write before it had the answer: the call has a reason of its
/// own, and its repair is that of a lost reply.
#[test]
fn a_write_whose_work_ended_with_no_answer_has_a_reason_of_its_own() {
    let ended = StatementFailure::OutcomeUnknown {
        statement: "test_statement",
        cause: UnknownOutcomeCause::WorkEndedWithNoAnswer,
    };

    let answer = database_failure(&ended, &write_site());

    assert_eq!(
        kind_of(&answer),
        &RefusalKind::OutcomeUnknown {
            why: WhyUnknown::WorkEndedWithNoAnswer,
            lost_call: record()
        }
    );
}

/// One SQLSTATE of each family that the classification reads as transient:
/// a terminated session, a lost connection, a server out of memory.
const SESSION_ENDING_SQLSTATES: [&str; 3] = ["57P01", "08006", "53200"];

async fn session_terminated(code: &str) -> StatementFailure {
    StatementFailure::OutcomeUnknown {
        statement: "test_statement",
        cause: UnknownOutcomeCause::SessionTerminated(Box::new(server_error(code).await)),
    }
}

#[tokio::test]
async fn a_session_that_the_server_ended_during_a_write_is_outcome_unknown_for_every_family() {
    for code in SESSION_ENDING_SQLSTATES {
        let answer = database_failure(&session_terminated(code).await, &write_site());
        assert_eq!(
            kind_of(&answer),
            &RefusalKind::OutcomeUnknown {
                why: WhyUnknown::ReplyLost,
                lost_call: record()
            },
            "SQLSTATE {code}"
        );
        let again = database_failure(
            &session_terminated(code).await,
            &site(StatementAccess::Writes, LostReplyRepair::CallAgain),
        );
        assert_eq!(
            kind_of(&again),
            &RefusalKind::OutcomeUnknownCallAgain,
            "SQLSTATE {code}"
        );
    }
}

#[tokio::test]
async fn a_session_that_the_server_ended_during_a_read_is_classified_by_its_sqlstate() {
    let expected = [
        TransientCode::DatabaseServerAdminShutdown,
        TransientCode::DatabaseConnectionLost,
        TransientCode::DatabaseServerOutOfMemory,
    ];
    for (code, transient) in SESSION_ENDING_SQLSTATES.into_iter().zip(expected) {
        let answer = database_failure(
            &session_terminated(code).await,
            &site(StatementAccess::ReadOnly, LostReplyRepair::ReadOnly),
        );
        assert_eq!(
            kind_of(&answer),
            &RefusalKind::Transient(transient),
            "SQLSTATE {code}"
        );
    }
}

#[tokio::test]
async fn a_sqlstate_that_no_classification_knows_is_a_defect() {
    let answer = database_failure(&refused("P0001").await, &write_site());
    let DefectCause::UnrecognizedSqlState {
        sqlstate: UnclassifiedSqlState::Code(code),
    } = defect_cause(answer)
    else {
        panic!("the cause is an unrecognized SQLSTATE");
    };
    assert_eq!(code.as_str(), "P0001");
}

#[tokio::test]
async fn each_split_sqlstate_has_its_own_transient_or_deploy_code_and_no_class_fallback() {
    let read = site(StatementAccess::ReadOnly, LostReplyRepair::ReadOnly);
    let write = write_site();
    for (sqlstate, expected) in [
        ("08000", TransientCode::DatabaseConnectionException),
        ("08001", TransientCode::DatabaseUnreachable),
        ("08003", TransientCode::DatabaseConnectionClosed),
        ("08004", TransientCode::DatabaseConnectionRejected),
        ("08006", TransientCode::DatabaseConnectionLost),
        ("08P01", TransientCode::DatabaseProtocolViolation),
        (
            "25P03",
            TransientCode::DatabaseIdleInTransactionSessionTimeout,
        ),
        ("40001", TransientCode::DatabaseTransactionConflict),
        ("40000", TransientCode::DatabaseTransactionRolledBack),
        (
            "40002",
            TransientCode::DatabaseTransactionIntegrityViolation,
        ),
        ("40P01", TransientCode::DatabaseDeadlockDetected),
        ("53000", TransientCode::DatabaseServerResourcesExhausted),
        ("58030", TransientCode::DatabaseStorageFailed),
        ("55000", TransientCode::DatabaseObjectNotInPrerequisiteState),
        ("55006", TransientCode::DatabaseObjectInUse),
        ("57P01", TransientCode::DatabaseServerAdminShutdown),
        ("57P02", TransientCode::DatabaseServerCrashShutdown),
        ("57P03", TransientCode::DatabaseServerUnavailable),
    ] {
        assert_eq!(
            kind_of(&database_failure(&refused(sqlstate).await, &read)),
            &RefusalKind::Transient(expected),
            "SQLSTATE {sqlstate}"
        );
    }
    for (sqlstate, expected) in [
        (
            "28000",
            DeployCode::DatabaseAuthorizationSpecificationInvalid,
        ),
        ("28P01", DeployCode::DatabaseAuthenticationRefused),
        ("42P01", DeployCode::DatabaseTableMissing),
        ("42703", DeployCode::DatabaseColumnMissing),
        ("42883", DeployCode::DatabaseFunctionMissing),
        ("3F000", DeployCode::DatabaseSchemaMissing),
    ] {
        assert_eq!(
            kind_of(&database_failure(&refused(sqlstate).await, &read)),
            &RefusalKind::Deploy(expected),
            "SQLSTATE {sqlstate}"
        );
    }
    for sqlstate in ["08999", "40999", "53999", "55999", "57999"] {
        let answer = database_failure(&refused(sqlstate).await, &write);
        let DefectCause::UnrecognizedSqlState {
            sqlstate: UnclassifiedSqlState::Code(code),
        } = defect_cause(answer)
        else {
            panic!("SQLSTATE {sqlstate}: the class prefix chose a known cause");
        };
        assert_eq!(code.as_str(), sqlstate);
    }
}

#[test]
fn a_statement_that_never_reached_the_server_never_answers_outcome_unknown() {
    for (cause, expected) in [
        (
            NotSentCause::ConnectionClosed,
            TransientCode::DatabaseConnectionClosed,
        ),
        (
            NotSentCause::ConnectionDiscarded,
            TransientCode::DatabaseConnectionDiscarded,
        ),
    ] {
        let answer = database_failure(&not_sent(cause), &write_site());
        assert_eq!(kind_of(&answer), &RefusalKind::Transient(expected));
    }
}

fn masked_url() -> perennial_core_db::db::MaskedUrl {
    parse_connection_url(
        "postgresql://user@host.example/db",
        &ConnectionEnvironment::isolated(),
    )
    .expect("a plain URL parses")
    .masked_url()
    .clone()
}

#[test]
fn a_checkout_failure_has_the_cause_that_it_names() {
    let timed_out = database_failure(
        &not_sent(NotSentCause::Checkout(CheckoutFailure::TimedOut {
            role: PoolRole::Main,
            waited: Duration::from_secs(1),
        })),
        &write_site(),
    );
    assert_eq!(
        kind_of(&timed_out),
        &RefusalKind::Transient(TransientCode::DatabasePoolWaitTimedOut)
    );
    let unreachable = database_failure(
        &not_sent(NotSentCause::Checkout(CheckoutFailure::ConnectFailed {
            role: PoolRole::Main,
            cause: Box::new(ConnectError {
                masked_url: masked_url(),
                cause: ConnectFailure::TimedOut {
                    bound: Duration::from_secs(1),
                },
            }),
        })),
        &write_site(),
    );
    assert_eq!(
        kind_of(&unreachable),
        &RefusalKind::Transient(TransientCode::DatabaseUnreachable)
    );
    let closed = database_failure(
        &not_sent(NotSentCause::Checkout(CheckoutFailure::PoolClosed {
            role: PoolRole::Main,
        })),
        &write_site(),
    );
    assert_eq!(defect_cause(closed), DefectCause::ClientUsedAfterClose);
    let pooled = database_failure(
        &not_sent(NotSentCause::Checkout(
            CheckoutFailure::StatementPooledUrl {
                masked_url: masked_url(),
            },
        )),
        &write_site(),
    );
    assert_eq!(
        defect_cause(pooled),
        contract(ContractDefect::StatementPooledUrl)
    );
}

/// The cause of a transaction whose statement the server refused with the
/// SQLSTATE `code`.
fn refused_statement(code: &str) -> AbortedBy {
    AbortedBy::Statement {
        name: "earlier",
        state: SqlStateOf::of_database_error_code(Some(code)),
    }
}

#[test]
fn a_statement_on_an_aborted_transaction_of_the_core_is_a_defect() {
    let answer = database_failure(
        &not_sent(NotSentCause::TransactionAborted {
            by: refused_statement("23505"),
        }),
        &write_site(),
    );
    assert_eq!(
        defect_cause(answer),
        contract(ContractDefect::StatementOnAbortedTransaction)
    );
}

/// The transaction of a database step is a transaction of the core that the
/// body of the step writes in: a call after a failed statement, or after a
/// refused call, answers as a call in the aborted transaction of a caller.
#[test]
fn a_call_in_an_aborted_database_step_transaction_is_a_failed_caller_transaction() {
    let caller = site(
        StatementAccess::CallerTransaction,
        LostReplyRepair::ReadOnly,
    );
    for by in [refused_statement("23505"), AbortedBy::RefusedCall] {
        let answer = database_failure(&not_sent(NotSentCause::TransactionAborted { by }), &caller);
        assert_eq!(
            kind_of(&answer),
            &RefusalKind::CallerTransactionFailed {
                cause: CallerStatementCause::TransactionAlreadyAborted
            },
            "{by}"
        );
    }
}

#[tokio::test]
async fn every_row_decode_error_is_a_corrupt_row() {
    let database = perennial_core_store::test_support::TestDatabase::create_empty().await;
    let row = database
        .client()
        .query_one("SELECT 1::int4 AS a", &[])
        .await
        .expect("read a row");
    let column_error = row.try_get::<_, String>("a").expect_err("a is not text");
    database.drop().await;
    let cases = [
        RowDecodeError::NoRow { statement: "s" },
        RowDecodeError::Shape {
            statement: "s",
            reason: "r".to_owned(),
        },
        RowDecodeError::Column {
            statement: "s",
            column: "a",
            cause: column_error,
        },
    ];
    for case in cases {
        let answer = case.failure(&write_site());
        assert_eq!(
            defect_cause(answer),
            DefectCause::StoredValueCorrupt {
                what: StoredWhat::RowShape
            }
        );
    }
}

#[test]
fn each_install_lock_failure_has_its_own_transient_code() {
    let waited = InstallLockFailure::WaitBoundReached {
        waited: Duration::from_secs(1),
    }
    .failure(&write_site());
    assert_eq!(
        kind_of(&waited),
        &RefusalKind::Transient(TransientCode::DatabaseLockWaitTimedOut)
    );
    let lost = InstallLockFailure::OwnershipLost.failure(&write_site());
    assert_eq!(
        kind_of(&lost),
        &RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
}

#[test]
fn a_pool_setting_is_unreadable_or_a_refused_variable_and_the_rest_is_a_defect() {
    let unreadable = RefusalKind::Deploy(DeployCode::DatabaseConnectionSettingsUnreadable);
    let environment =
        PoolSettingsError::Environment(EnvironmentError::NotUnicode { name: "PGPASSWORD" });
    let plan = PoolSettingsError::Plan {
        role: PoolRole::Main,
        cause: ConnectPlanError::ProcessUser {
            cause: "no user".to_owned(),
        },
    };
    let variable = PoolSettingsError::of_url(
        PoolRole::Main,
        UrlError::EnvironmentDefault {
            name: "PGSSLMODE",
            parameter: "sslmode",
        },
    );
    assert!(
        variable.to_string().contains("unset PGSSLMODE"),
        "{variable}"
    );
    for error in [environment, plan] {
        let answer = error.failure(&write_site());
        assert_eq!(kind_of(&answer), &unreadable);
    }
    assert_eq!(
        kind_of(&variable.failure(&write_site())),
        &RefusalKind::Deploy(DeployCode::DatabaseConnectionVariableRefused)
    );
    let url = PoolSettingsError::of_url(PoolRole::Main, UrlError::NotAUrl);
    let sizing = PoolSettingsError::Sizing {
        role: PoolRole::Main,
        cause: PoolSizingError::SizeZero,
    };
    for error in [url, sizing] {
        let answer = error.failure(&write_site());
        assert_eq!(
            defect_cause(answer),
            contract(ContractDefect::SettingsRefusedAfterCheck)
        );
    }
}

#[test]
fn a_listener_plan_is_refused_for_unreadable_settings_or_for_a_set_variable() {
    let plan = |error| ListenError::PlanRefused(error).failure(&write_site());
    let hidden =
        ListenerPlanError::Environment(EnvironmentError::NotUnicode { name: "PGPASSWORD" });
    assert_eq!(
        kind_of(&plan(hidden)),
        &RefusalKind::Deploy(DeployCode::DatabaseConnectionSettingsUnreadable)
    );
    let variable =
        ListenerPlanError::LibpqVariable(UrlError::EnvironmentNotSupported { name: "PGSERVICE" });
    assert_eq!(
        kind_of(&plan(variable)),
        &RefusalKind::Deploy(DeployCode::DatabaseConnectionVariableRefused)
    );
}

#[test]
fn each_process_runtime_refusal_has_its_own_defect() {
    let forked = ProcessRuntimeRefusal::ForkedAfterStart {
        core_pid: 1,
        this_pid: 2,
    }
    .failure(&write_site());
    assert_eq!(
        defect_cause(forked),
        DefectCause::ProcessForkedAfterRuntimeStart
    );
    let start = ProcessRuntimeRefusal::StartFailed {
        cause: "no threads".to_owned(),
        os_error: OsErrorCode::NotAnOsError,
    }
    .failure(&write_site());
    assert_eq!(defect_cause(start), DefectCause::ProcessRuntimeStartRefused);
}

fn closed_statement() -> StatementFailure {
    not_sent(NotSentCause::ConnectionClosed)
}

type BrokerCase = (BrokerError, Result<RefusalKind, DefectCause>);

fn stored(what: StoredWhat) -> Result<RefusalKind, DefectCause> {
    Err(DefectCause::StoredValueCorrupt { what })
}

fn defect_of(what: ContractDefect) -> Result<RefusalKind, DefectCause> {
    Err(contract(what))
}

fn transient(code: TransientCode) -> Result<RefusalKind, DefectCause> {
    Ok(RefusalKind::Transient(code))
}

fn deploy(code: DeployCode) -> Result<RefusalKind, DefectCause> {
    Ok(RefusalKind::Deploy(code))
}

fn broker_cases_of_the_database() -> Vec<BrokerCase> {
    vec![
        (
            BrokerError::Statement(closed_statement()),
            transient(TransientCode::DatabaseConnectionClosed),
        ),
        (
            BrokerError::ConnectionFailed("down".to_owned()),
            transient(TransientCode::DatabaseUnreachable),
        ),
        (
            BrokerError::InstallLock(InstallLockFailure::OwnershipLost),
            transient(TransientCode::DatabaseConnectionLost),
        ),
        (
            BrokerError::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(ClientFamily::Python),
                own: ClientFamily::Rust,
            },
            deploy(DeployCode::DatabaseOfOtherClientFamily),
        ),
        (
            BrokerError::SchemaRefused(
                perennial_core_store::broker::migrations::SchemaRefusal::SchemaNewer {
                    stored: 2,
                    own: 1,
                    minimum: 2,
                },
            ),
            deploy(DeployCode::DatabaseSchemaNewerThanClient),
        ),
        (
            BrokerError::PoolSettings(PoolSettingsError::Plan {
                role: PoolRole::Main,
                cause: ConnectPlanError::ProcessUser {
                    cause: "no user".to_owned(),
                },
            }),
            deploy(DeployCode::DatabaseConnectionSettingsUnreadable),
        ),
        (
            BrokerError::InvalidConnectionSettings(PostgresConfigError::InvalidUrlScheme(
                "http".to_owned(),
            )),
            defect_of(ContractDefect::SettingsRefusedAfterCheck),
        ),
    ]
}

fn broker_cases_of_stored_data() -> Vec<BrokerCase> {
    let serialization = serde_json::from_str::<u8>("x").expect_err("not a number");
    vec![
        (
            BrokerError::RowDecode(RowDecodeError::NoRow { statement: "s" }),
            stored(StoredWhat::RowShape),
        ),
        (
            BrokerError::Serialization(serialization),
            stored(StoredWhat::SerializedJson),
        ),
        (
            BrokerError::InvalidStatus("x".to_owned()),
            stored(StoredWhat::TaskStatusText),
        ),
        (
            BrokerError::InvalidExecutionClass("x".to_owned()),
            stored(StoredWhat::ExecutionClassText),
        ),
        (
            BrokerError::InvalidWorkflowNodeStatus,
            stored(StoredWhat::WorkflowNodeStatus),
        ),
    ]
}

fn broker_cases_of_contracts_and_the_process() -> Vec<BrokerCase> {
    vec![
        (
            BrokerError::TerminalizationContract(ContractBreach::impossible(
                "the end of task run 7",
                "it answered no row",
            )),
            defect_of(ContractDefect::TerminalizationContract),
        ),
        (
            ContractBreach::fact_missing("task run 7", "end time").into(),
            defect_of(ContractDefect::HistoryReadContract),
        ),
        (
            BrokerError::ClaimContract(ContractBreach::impossible(
                "the release of workflow run 8",
                "it answered DEFECT",
            )),
            defect_of(ContractDefect::ClaimContract),
        ),
        (
            BrokerError::EndingCauseMissing {
                workflow_run_id: uuid::Uuid::nil(),
                end_state: perennial_core_model::catalog::WorkflowRunState::Cancelled,
            },
            defect_of(ContractDefect::EndingCauseMissing),
        ),
        (
            BrokerError::ProcessRuntime(ProcessRuntimeRefusal::ForkedAfterStart {
                core_pid: 1,
                this_pid: 2,
            }),
            Err(DefectCause::ProcessForkedAfterRuntimeStart),
        ),
        (
            BrokerError::ListenerClosed,
            Err(DefectCause::ClientUsedAfterClose),
        ),
    ]
}

#[test]
fn every_broker_error_variant_has_its_failure() {
    let cases: Vec<BrokerCase> = [
        broker_cases_of_the_database(),
        broker_cases_of_stored_data(),
        broker_cases_of_contracts_and_the_process(),
    ]
    .into_iter()
    .flatten()
    .collect();
    assert_eq!(cases.len(), 18);
    for (error, expected) in cases {
        let text = error.to_string();
        let answer = error.failure(&write_site());
        match expected {
            Ok(kind) => assert_eq!(kind_of(&answer), &kind, "{text}"),
            Err(cause) => assert_eq!(defect_cause(answer), cause, "{text}"),
        }
    }
}

type ConnectCase = (ProcessConnectError, Result<RefusalKind, DefectCause>);

fn connect_cases_of_the_settings_and_the_steps() -> Vec<ConnectCase> {
    vec![
        (
            ProcessConnectError::SettingsRefusedAfterCheck(PoolSettingsError::Sizing {
                role: PoolRole::Main,
                cause: PoolSizingError::SizeZero,
            }),
            defect_of(ContractDefect::SettingsRefusedAfterCheck),
        ),
        (
            ProcessConnectError::ConnectionSettingsUnreadable {
                source: ConnectionSettingsSource::Environment(EnvironmentError::NotUnicode {
                    name: "PGPASSWORD",
                }),
            },
            deploy(DeployCode::DatabaseConnectionSettingsUnreadable),
        ),
        (
            ProcessConnectError::ConnectionVariableRefused {
                role: PoolRole::Main,
                cause: UrlError::EnvironmentNotSupported { name: "PGSERVICE" },
            },
            deploy(DeployCode::DatabaseConnectionVariableRefused),
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            }),
            deploy(DeployCode::DatabaseOfOtherClientFamily),
        ),
        (
            ProcessConnectError::SessionCheck(SessionCheckFailure::SessionPool(closed_statement())),
            transient(TransientCode::DatabaseConnectionClosed),
        ),
    ]
}

fn connect_cases_of_the_database() -> Vec<ConnectCase> {
    let family = FamilyMismatch {
        stored: ClientFamily::Python,
        own: ClientFamily::Rust,
    };
    vec![
        (
            ProcessConnectError::FamilyRefused(family),
            deploy(DeployCode::DatabaseOfOtherClientFamily),
        ),
        (
            ProcessConnectError::NoClientFamily,
            deploy(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            ProcessConnectError::SchemaMissing,
            deploy(DeployCode::DatabaseSchemaObjectMissing),
        ),
        (
            ProcessConnectError::SchemaOlder { stored: 1, own: 2 },
            deploy(DeployCode::DatabaseSchemaOlderThanClient),
        ),
        (
            ProcessConnectError::SchemaNewer {
                stored: 3,
                own: 2,
                minimum: 3,
            },
            deploy(DeployCode::DatabaseSchemaNewerThanClient),
        ),
        (
            ProcessConnectError::SchemaEdited { version: 1 },
            deploy(DeployCode::DatabaseSchemaVersionDiffersFromClient),
        ),
        (
            ProcessConnectError::SchemaNotOwnChain {
                content: SchemaContent::NoChainTable,
            },
            deploy(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            ProcessConnectError::InstallLockWaitExpired {
                waited: Duration::from_secs(1),
            },
            transient(TransientCode::DatabaseLockWaitTimedOut),
        ),
        (
            ProcessConnectError::FamilyReadFailed(
                FamilyCheckFailure::Statement(closed_statement()),
            ),
            transient(TransientCode::DatabaseConnectionClosed),
        ),
        (
            ProcessConnectError::InstallationReadFailed(InstallationQueryFailure::Statement(
                closed_statement(),
            )),
            transient(TransientCode::DatabaseConnectionClosed),
        ),
        (
            ProcessConnectError::InstallationNotRecorded,
            deploy(DeployCode::DatabaseInstallationNotRecorded),
        ),
        (
            ProcessConnectError::NoInstallationTable,
            deploy(DeployCode::DatabaseInstallationTableMissing),
        ),
    ]
}

/// The schema-version refusal target of a failure, or `None` when the failure
/// carries no target override.
fn schema_versions_of(failure: &Failure) -> Option<SchemaVersions> {
    match failure {
        Failure::Refused {
            target: Some(SubjectTarget::SchemaVersions(versions)),
            ..
        } => Some(*versions),
        Failure::Refused { target: None, .. } => None,
        Failure::Refused { target, .. } => {
            panic!("expected SchemaVersions or None target, met {target:?}")
        }
        Failure::Defect(defect) => panic!("expected a refusal, met {defect:?}"),
    }
}

#[test]
fn a_schema_refusal_of_the_connect_carries_the_found_and_the_client_versions_as_numbers() {
    let newer = ProcessConnectError::SchemaNewer {
        stored: 7,
        own: 3,
        minimum: 5,
    }
    .failure(&write_site());
    assert_eq!(
        schema_versions_of(&newer),
        Some(SchemaVersions {
            found: 7,
            build: 3,
            oldest_served: Some(5),
        })
    );
    let older = ProcessConnectError::SchemaOlder { stored: 1, own: 4 }.failure(&write_site());
    assert_eq!(
        schema_versions_of(&older),
        Some(SchemaVersions {
            found: 1,
            build: 4,
            oldest_served: None,
        })
    );
    let install = BrokerError::SchemaRefused(
        perennial_core_store::broker::migrations::SchemaRefusal::SchemaNewer {
            stored: 9,
            own: 2,
            minimum: 8,
        },
    )
    .failure(&write_site());
    assert_eq!(
        schema_versions_of(&install),
        Some(SchemaVersions {
            found: 9,
            build: 2,
            oldest_served: Some(8),
        })
    );
    let blocked = BrokerError::SchemaRefused(
        perennial_core_store::broker::migrations::SchemaRefusal::LiveWorkersBelowMinimum {
            stored: 1,
            build: 2,
            version: 2,
            minimum: 2,
            workers: perennial_core_store::broker::migrations::LiveWorkersBelow {
                total: 1,
                named: Vec::new(),
            },
        },
    )
    .failure(&write_site());
    assert_eq!(
        kind_of(&blocked),
        &RefusalKind::Deploy(DeployCode::SchemaMigrationBlockedByOlderWorkers)
    );
    assert_eq!(
        schema_versions_of(&blocked),
        Some(SchemaVersions {
            found: 1,
            build: 2,
            oldest_served: Some(2),
        })
    );
    let not_a_version = ProcessConnectError::SchemaEdited { version: 1 }.failure(&write_site());
    assert_eq!(schema_versions_of(&not_a_version), None);
}

#[test]
fn the_failure_of_a_schema_stop_is_the_newer_than_client_refusal_with_its_versions() {
    let stop = SchemaStop {
        newest_version: 6,
        own_version: 2,
        minimum_compatible: 4,
    };
    let failure = schema_stop_failure(&stop);
    assert_eq!(
        kind_of(&failure),
        &RefusalKind::Deploy(DeployCode::DatabaseSchemaNewerThanClient)
    );
    assert_eq!(
        schema_versions_of(&failure),
        Some(SchemaVersions {
            found: 6,
            build: 2,
            oldest_served: Some(4),
        })
    );
    match failure {
        Failure::Refused { detail, .. } => assert!(
            detail
                .as_str()
                .contains("serves builds of schema version 4 and newer"),
            "{}",
            detail.as_str()
        ),
        Failure::Defect(defect) => panic!("expected a refusal, met {defect:?}"),
    }
}

#[test]
fn every_process_connect_error_variant_has_its_failure() {
    let cases: Vec<ConnectCase> = [
        connect_cases_of_the_settings_and_the_steps(),
        connect_cases_of_the_database(),
    ]
    .into_iter()
    .flatten()
    .collect();
    assert_eq!(cases.len(), 17);
    for (error, expected) in cases {
        let text = error.to_string();
        let answer = error.failure(&write_site());
        match expected {
            Ok(kind) => assert_eq!(kind_of(&answer), &kind, "{text}"),
            Err(cause) => assert_eq!(defect_cause(answer), cause, "{text}"),
        }
    }
}

#[test]
fn the_family_check_and_installation_failures_have_their_own_stored_defects() {
    let family =
        FamilyCheckFailure::FamilyColumnUndecodable(RowDecodeError::NoRow { statement: "s" })
            .failure(&write_site());
    assert_eq!(
        defect_cause(family),
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::ClientFamilyColumn
        }
    );
    let installation =
        InstallationQueryFailure::RowUndecodable(RowDecodeError::NoRow { statement: "s" })
            .failure(&write_site());
    assert_eq!(
        defect_cause(installation),
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::InstallationRow
        }
    );
    let unreadable = FamilyCheckFailure::PoolsNotReopened(PoolSettingsError::Environment(
        EnvironmentError::NotUnicode { name: "PGPASSWORD" },
    ))
    .failure(&write_site());
    assert_eq!(
        kind_of(&unreadable),
        &RefusalKind::Deploy(DeployCode::DatabaseConnectionSettingsUnreadable)
    );
}

#[tokio::test]
async fn a_statement_in_an_aborted_transaction_is_a_failed_caller_transaction_with_its_own_cause() {
    let caller = site(
        StatementAccess::CallerTransaction,
        LostReplyRepair::ReadOnly,
    );
    let answer = database_failure(&refused("25P02").await, &caller);
    assert_eq!(
        kind_of(&answer),
        &RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::TransactionAlreadyAborted
        }
    );
}

#[tokio::test]
async fn a_statement_in_an_aborted_transaction_on_the_own_pool_is_a_defect() {
    for access in [StatementAccess::ReadOnly, StatementAccess::Writes] {
        let at = site(access, LostReplyRepair::CallAgain);
        let answer = database_failure(&refused("25P02").await, &at);
        assert!(
            matches!(
                defect_cause(answer),
                DefectCause::UnrecognizedSqlState { .. }
            ),
            "{access:?}"
        );
    }
}
