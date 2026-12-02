use std::sync::Arc;

use horsies_core::handle::HandleConnection;
use horsies_core::manifest::parse_producer_manifest;
use horsies_core::{
    ClientFamily, CommandId, LineStage, PoolProfile, SqlStateCode, SqlStateOf, TaskSendInError,
};
use uuid::Uuid;

use super::*;
use crate::sends::key_horizon::SendKeyArg;
use crate::sends::send::{DeadlineFact, DelayFact, OptionalText, RetentionRecord};
use crate::values::boundary::bigint_of_i64;

const HOLDER: Uuid = Uuid::from_u128(0x0189_0a5d_ac96_774b_bcce_b302_099a_8057);

/// The command id of the refusals of the tests: a UUIDv7.
const REFUSED_COMMAND: &str = "01890a5d-ac96-774b-bcce-b302099a8058";

fn refused_command() -> CommandId {
    CommandId::parse(REFUSED_COMMAND).expect("a UUIDv7")
}

fn database() -> AppDatabaseName {
    AppDatabaseName::parse("core").expect("core is an app database name")
}

fn state(code: &str) -> SqlStateCode {
    SqlStateCode::parse(code).expect("a SQLSTATE")
}

#[test]
fn a_key_conflict_is_refused_with_its_holder_and_leaves_the_transaction_usable() {
    let record = error_record(TaskSendInError::<KeptByCaller>::Refused {
        command_id: refused_command(),
        refusal: TaskSendRefused::KeyConflict {
            holder_task_id: HOLDER,
        },
    });
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::UsableAnswerWritten
    );
    assert_eq!(record.retry, SendInRetryName::Never);
    assert_eq!(
        record.error,
        SendInErrorDetail::Refused {
            command_id: REFUSED_COMMAND.to_owned(),
            refusal: TaskSendRefusedRecord::TaskKeyConflict {
                holder_task_id: "01890a5d-ac96-774b-bcce-b302099a8057".to_owned()
            }
        }
    );
}

#[test]
fn an_unregistered_class_is_refused_with_its_key_and_writes_nothing() {
    let record = error_record(TaskSendInError::<KeptByCaller>::Refused {
        command_id: refused_command(),
        refusal: TaskSendRefused::RetentionClassNotRegistered {
            class_key: "standard_8d".to_owned(),
        },
    });
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::UsableNothingWritten
    );
    assert_eq!(record.retry, SendInRetryName::InNewTransaction);
    assert_eq!(
        record.error,
        SendInErrorDetail::Refused {
            command_id: REFUSED_COMMAND.to_owned(),
            refusal: TaskSendRefusedRecord::TaskRetentionClassNotRegistered {
                class_key: "standard_8d".to_owned()
            }
        }
    );
}

#[test]
fn a_stage_with_no_settled_line_has_its_record() {
    assert_eq!(
        ReleaseLineStageRecord::from(LineStage::NotSettled),
        ReleaseLineStageRecord::NotSettled
    );
}

#[test]
fn another_installation_names_the_expected_and_the_found_id() {
    let expected = InstallationId::from_uuid(HOLDER);
    let record = error_record(
        TaskSendInError::<KeptByCaller>::TransactionOnOtherDatabase {
            database: database(),
            expected,
            found: FoundInstallation::NotRecorded,
        },
    );
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::UsableNothingWritten
    );
    assert_eq!(
        record.error,
        SendInErrorDetail::TransactionOnOtherDatabase {
            database: "core".to_owned(),
            expected_installation_id: "01890a5d-ac96-774b-bcce-b302099a8057".to_owned(),
            found: FoundInstallationRecord::NotRecorded,
        }
    );
}

#[test]
fn a_missing_schema_aborts_the_transaction_and_names_its_sqlstate() {
    let record = error_record(TaskSendInError::<KeptByCaller>::HorsiesSchemaMissing {
        database: database(),
        sql_state: state("42P01"),
    });
    assert_eq!(record.transaction_after, TransactionAfterName::Aborted);
    assert_eq!(record.retry, SendInRetryName::Never);
    assert_eq!(
        record.error,
        SendInErrorDetail::HorsiesSchemaMissing {
            database: "core".to_owned(),
            sql_state: "42P01".to_owned(),
        }
    );
}

#[test]
fn a_statement_failure_has_the_core_retry_rule_of_its_sqlstate() {
    for (code, retry) in [
        ("40001", SendInRetryName::WholeTransaction),
        ("08006", SendInRetryName::WholeTransaction),
        ("57P01", SendInRetryName::WholeTransaction),
        ("25006", SendInRetryName::WholeTransaction),
        ("57014", SendInRetryName::DriverRule),
        ("23505", SendInRetryName::DriverRule),
    ] {
        let record = error_record(TaskSendInError::<KeptByCaller>::StatementFailed {
            database: database(),
            sql_state: SqlStateOf::Database(state(code)),
            driver_error: KeptByCaller,
        });
        assert_eq!(record.retry, retry, "{code}");
        assert_eq!(record.transaction_after, TransactionAfterName::Aborted);
        assert_eq!(
            record.error,
            SendInErrorDetail::StatementFailed {
                database: "core".to_owned(),
                sql_state: SqlStateRecord::Database {
                    code: code.to_owned()
                },
            }
        );
    }
}

#[test]
fn a_row_outside_the_contract_may_have_written() {
    let record = error_record(TaskSendInError::<KeptByCaller>::RowRefused {
        database: database(),
        detail: "outcome \"LATER\"".to_owned(),
    });
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::MayHaveWritten
    );
    assert_eq!(record.retry, SendInRetryName::Never);
}

#[test]
fn a_sqlstate_record_reads_back_as_the_core_value_and_a_bad_code_is_a_defect() {
    for sql_state in [
        SqlStateOf::Database(state("42883")),
        SqlStateOf::DatabaseCodeAbsent,
        SqlStateOf::DatabaseCodeMalformed,
        SqlStateOf::ConnectionLost,
        SqlStateOf::NotADatabaseError,
    ] {
        assert_eq!(SqlStateRecord::of(sql_state).sql_state(), Ok(sql_state));
    }
    assert!(SqlStateRecord::Database {
        code: "4288".to_owned()
    }
    .sql_state()
    .is_err());
}

#[test]
fn a_found_installation_record_reads_back_as_the_core_value_and_a_bad_text_is_a_defect() {
    let text = "01890a5d-ac96-774b-bcce-b302099a8057";
    let recorded = FoundInstallationRecord::Recorded {
        installation_id: text.to_owned(),
    };
    assert_eq!(
        recorded.found(),
        Ok(FoundInstallation::Recorded(InstallationId::from_uuid(
            Uuid::parse_str(text).expect("a UUID")
        )))
    );
    assert_eq!(
        FoundInstallationRecord::NotRecorded.found(),
        Ok(FoundInstallation::NotRecorded)
    );
    let upper_case = FoundInstallationRecord::Recorded {
        installation_id: text.to_uppercase(),
    };
    assert!(upper_case.found().is_err());
}

#[test]
fn each_command_answer_has_its_record() {
    assert_eq!(
        command_result_record(CommandResult::Applied(TaskSendApplied::KeyReplayed {
            task_id: HOLDER
        })),
        CommandResultRecord::CommandApplied {
            answer: TaskSendAppliedRecord::TaskKeyReplayed {
                task_id: "01890a5d-ac96-774b-bcce-b302099a8057".to_owned()
            }
        }
    );
    assert_eq!(
        command_result_record(CommandResult::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: HOLDER
        })),
        CommandResultRecord::CommandRefused {
            refusal: TaskSendRefusedRecord::TaskKeyConflict {
                holder_task_id: "01890a5d-ac96-774b-bcce-b302099a8057".to_owned()
            }
        }
    );
    assert_eq!(
        command_result_record(CommandResult::Pending),
        CommandResultRecord::CommandPending
    );
    assert_eq!(
        command_result_record(CommandResult::NotRecorded),
        CommandResultRecord::CommandNotRecorded
    );
}

#[test]
fn an_unreadable_answer_names_its_command_and_is_not_retryable() {
    let command_id = CommandId::parse("01890a5d-ac96-774b-bcce-b302099a8057").expect("a UUIDv7");
    let read = command_read_failed(&CommandReadError::AnswerUnreadable {
        command_id,
        detail: "answer \"LATER\"".to_owned(),
    });
    match read {
        CommandRead::Failed {
            code,
            retry,
            error: CommandReadErrorDetail::AnswerUnreadable { command_id, detail },
            ..
        } => {
            assert_eq!(code, CommandReadErrorCodeName::AnswerUnreadable);
            assert_eq!(retry, SendInRetryName::Never);
            assert_eq!(command_id, "01890a5d-ac96-774b-bcce-b302099a8057");
            assert_eq!(detail, "answer \"LATER\"");
        }
        other => panic!("an unreadable answer, got {other:?}"),
    }
}

#[test]
fn a_command_id_is_the_canonical_text_of_a_uuid7() {
    assert!(command_id_of("01890a5d-ac96-774b-bcce-b302099a8057").is_ok());
    assert!(command_id_of("01890A5D-AC96-774B-BCCE-B302099A8057").is_err());
    assert!(command_id_of("6f1c2d3e-4b5a-4c6d-8e7f-0a1b2c3d4e5f").is_err());
}

#[test]
fn an_app_database_name_outside_the_rule_is_a_defect_of_the_package() {
    assert!(app_database_name("core").is_ok());
    assert!(app_database_name("Core").is_err());
}

#[test]
fn a_name_that_the_sending_handle_does_not_declare_names_the_declared_set() {
    let record = error_record(TaskSendInError::<KeptByCaller>::AppDatabaseNotDeclared(
        horsies_core::core::config::app_databases::AppDatabaseNotDeclared {
            database: "billing".to_owned(),
            declared: vec![database()],
        },
    ));
    assert_eq!(record.transaction_after, TransactionAfterName::Unchanged);
    assert_eq!(record.retry, SendInRetryName::Never);
    assert_eq!(
        record.error,
        SendInErrorDetail::AppDatabaseNotDeclared {
            database: "billing".to_owned(),
            declared: vec!["core".to_owned()],
        }
    );
}

#[test]
fn a_handle_whose_open_fails_is_handle_connect_failed_with_the_retry_rule_of_its_cause() {
    let record = error_record(TaskSendInError::<KeptByCaller>::HandleConnectFailed(
        SendInHandleError::Connect(horsies_core::BrokerError::ConnectionFailed(
            "refused".to_owned(),
        )),
    ));
    assert_eq!(record.transaction_after, TransactionAfterName::Unchanged);
    assert!(matches!(
        record.error,
        SendInErrorDetail::HandleConnectFailed { .. }
    ));
    let read = command_read_failed(&CommandReadError::HandleConnectFailed(
        CommandReadHandleError::Open(horsies_core::BrokerError::ConnectionFailed(
            "refused".to_owned(),
        )),
    ));
    assert!(matches!(
        read,
        CommandRead::Failed {
            code: CommandReadErrorCodeName::HandleConnectFailed,
            retry: SendInRetryName::WhenCauseClears,
            error: CommandReadErrorDetail::HandleConnectFailed { .. },
            ..
        }
    ));
}

/// The record of each class that the bridge gives carries the core's code of
/// that class (`TaskSendInError::code`), with the text of the generated
/// catalog.
#[test]
fn each_error_record_carries_the_core_code_of_its_class() {
    for (error, code) in [
        (
            TaskSendInError::<KeptByCaller>::RowRefused {
                database: database(),
                detail: "outcome".to_owned(),
            },
            TaskSendInErrorCodeName::RowRefused,
        ),
        (
            TaskSendInError::<KeptByCaller>::HorsiesSchemaMissing {
                database: database(),
                sql_state: state("42P01"),
            },
            TaskSendInErrorCodeName::HorsiesSchemaMissing,
        ),
        (
            TaskSendInError::<KeptByCaller>::StatementFailed {
                database: database(),
                sql_state: SqlStateOf::ConnectionLost,
                driver_error: KeptByCaller,
            },
            TaskSendInErrorCodeName::StatementFailed,
        ),
        (
            TaskSendInError::<KeptByCaller>::Refused {
                command_id: refused_command(),
                refusal: TaskSendRefused::KeyConflict {
                    holder_task_id: HOLDER,
                },
            },
            TaskSendInErrorCodeName::Refused,
        ),
    ] {
        assert_eq!(error_record(error).code, code);
    }
}

/// A driver error with no SQLSTATE on a connection that the driver reports
/// gone: the core's rule of a lost connection, `ABORTED` and
/// `WHOLE_TRANSACTION`, and the record keeps the variant.
#[test]
fn a_lost_connection_aborts_the_transaction_and_retries_the_whole_transaction() {
    let record = error_record(TaskSendInError::<KeptByCaller>::StatementFailed {
        database: database(),
        sql_state: SqlStateOf::ConnectionLost,
        driver_error: KeptByCaller,
    });
    assert_eq!(record.transaction_after, TransactionAfterName::Aborted);
    assert_eq!(record.retry, SendInRetryName::WholeTransaction);
    assert_eq!(
        record.error,
        SendInErrorDetail::StatementFailed {
            database: "core".to_owned(),
            sql_state: SqlStateRecord::ConnectionLost,
        }
    );
}

/// The names of the rule pass; a name outside it, and more than the bound,
/// are refused with the core's code `HRS-235`, the core's text and the names.
#[test]
fn the_app_database_names_are_checked_by_the_core_rule_with_its_code() {
    assert_eq!(
        app_databases_check(&["core".to_owned(), "reporting".to_owned()]),
        AppDatabasesCheck::Accepted
    );
    match app_databases_check(&["core".to_owned(), "Billing".to_owned()]) {
        AppDatabasesCheck::Refused { refusal } => {
            assert_eq!(refusal.code, "HRS-235");
            assert_eq!(
                refusal.message,
                "invalid app databases: app database entry 1: an app database name starts with a lowercase ASCII letter"
            );
            assert_eq!(
                refusal.notes,
                vec!["the names, in the order given: [\"core\", \"Billing\"]".to_owned()]
            );
        }
        other => panic!("a refused name, got {other:?}"),
    }
    let too_many: Vec<String> = (0..=MAX_APP_DATABASES)
        .map(|index| format!("db_{index}"))
        .collect();
    assert!(matches!(
        app_databases_check(&too_many),
        AppDatabasesCheck::Refused { refusal } if refusal.code == "HRS-235"
    ));
}

/// The producer manifest of a sending handle that declares no app database,
/// on a server that does not answer.
const NO_APP_DATABASE_MANIFEST: &str = r#"{
    "manifest_version": 1,
    "database": {
        "database_url": "postgresql://user:secret@127.0.0.1:1/none",
        "session_database": {"kind": "SAME_AS_DATABASE_URL"},
        "pgbouncer_transaction_mode": false,
        "pool_pre_ping": true,
        "pool_size": 1,
        "max_overflow": 0,
        "pool_timeout_seconds": 1,
        "pool_recycle": {"kind": "AFTER_SECONDS", "seconds": 1800},
        "echo": false,
        "tcp_keepalives": {
            "kind": "ON",
            "idle_seconds": 30,
            "interval_seconds": 10,
            "probes": 3
        },
        "tcp_user_timeout": {"kind": "AFTER", "milliseconds": 30000}
    },
    "schema": "MIGRATE_AND_VALIDATE",
    "send": {
        "retain_rerun_input_default": false
    },
    "app_databases": {}
}"#;

/// A first send of the task `report` with the input `{}`, whose task id is
/// a command id (a UUIDv7).
fn report_command() -> EnqueueCommand {
    send_in_command(
        EnqueueRequest {
            task_id: "01890a5d-ac96-774b-bcce-b302099a8057".to_owned(),
            task_name: "report".to_owned(),
            queue_name: "default".to_owned(),
            priority: 100.0,
            input_json: "{}".to_owned(),
            sent_at_micros: bigint_of_i64(1_786_525_812_654_321),
            deadline: DeadlineFact::NoDeadline,
            delay: DelayFact::NoDelay,
            task_options: OptionalText::None,
            idempotency_key: SendKeyArg::Unkeyed,
            retention: RetentionRecord::ClassKey {
                key: "standard_30d".to_owned(),
            },
        },
        TraceArgument::NoCarrier,
    )
    .expect("the request crosses")
}

/// The sending handle checks the name before its open: a handle that
/// declares no `core` gives `AppDatabaseNotDeclared`, and no connect starts.
/// Without the check, the prepare opens the handle and fails to connect.
#[tokio::test]
async fn a_name_that_the_sending_handle_does_not_declare_fails_the_prepare_before_any_connect() {
    let manifest =
        parse_producer_manifest(NO_APP_DATABASE_MANIFEST).expect("the manifest is complete");
    let handle = Arc::new(LazyHandle::new(
        manifest,
        PoolProfile::Producer,
        ClientFamily::TypeScript,
    ));
    let producer = ProducerHandle::ChildHost(Arc::clone(&handle));
    let prepared = prepare_operation(producer, report_command(), database()).await;
    match prepared {
        SendInPreparation::Failed {
            error:
                SendInErrorRecord {
                    error: SendInErrorDetail::AppDatabaseNotDeclared { database, declared },
                    transaction_after,
                    ..
                },
        } => {
            assert_eq!(database, "core");
            assert!(declared.is_empty());
            assert_eq!(transaction_after, TransactionAfterName::Unchanged);
        }
        other => panic!("the sending handle declares no core, got {other:?}"),
    }
    assert!(matches!(
        handle.connection(),
        HandleConnection::NeverConnected
    ));
}
