use horsies_core::{CommandId, LineStage, SqlStateCode, SqlStateOf, TaskSendInError};
use uuid::Uuid;

use super::*;

const HOLDER: Uuid = Uuid::from_u128(0x0189_0a5d_ac96_774b_bcce_b302_099a_8057);

fn database() -> AppDatabaseName {
    AppDatabaseName::parse("core").expect("core is an app database name")
}

fn state(code: &str) -> SqlStateCode {
    SqlStateCode::parse(code).expect("a SQLSTATE")
}

#[test]
fn a_key_conflict_is_refused_with_its_holder_and_leaves_the_transaction_usable() {
    let record = error_record(TaskSendInError::<KeptByCaller>::Refused(
        TaskSendRefused::KeyConflict {
            holder_task_id: HOLDER,
        },
    ));
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::UsableAnswerWritten
    );
    assert_eq!(record.retry, SendInRetryName::Never);
    assert_eq!(
        record.error,
        SendInErrorDetail::Refused {
            refusal: TaskSendRefusedRecord::TaskKeyConflict {
                holder_task_id: "01890a5d-ac96-774b-bcce-b302099a8057".to_owned()
            }
        }
    );
}

#[test]
fn an_unregistered_class_is_refused_with_its_key_and_writes_nothing() {
    let record = error_record(TaskSendInError::<KeptByCaller>::Refused(
        TaskSendRefused::RetentionClassNotRegistered {
            class_key: "standard_8d".to_owned(),
        },
    ));
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::UsableNothingWritten
    );
    assert_eq!(record.retry, SendInRetryName::InNewTransaction);
    assert_eq!(
        record.error,
        SendInErrorDetail::Refused {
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
fn a_statement_failure_retries_the_whole_transaction_for_classes_40_and_08_only() {
    for (code, retry) in [
        ("40001", SendInRetryName::WholeTransaction),
        ("08006", SendInRetryName::WholeTransaction),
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
            retryable,
            error: CommandReadErrorDetail::AnswerUnreadable { command_id, detail },
            ..
        } => {
            assert!(!retryable);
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
    let read = command_read_failed(&CommandReadError::Connect(
        horsies_core::BrokerError::ConnectionFailed("refused".to_owned()),
    ));
    assert!(matches!(
        read,
        CommandRead::Failed {
            error: CommandReadErrorDetail::HandleConnectFailed { .. },
            ..
        }
    ));
}
