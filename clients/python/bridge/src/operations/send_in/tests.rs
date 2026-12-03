//! The records of the send in the caller's transaction: each core error
//! gives its record with the state of the caller's transaction and the retry
//! rule that the core decides, each recorded answer its record, and the
//! checks of a command id text and of app database names.

use horsies_core::{
    AppDatabaseName, InstallationId, LineReadFailure, SqlStateCode, TaskSendInError,
};

use super::*;

const HOLDER: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_0001);
const EXPECTED: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_0002);
const FOUND: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_0003);

fn core() -> AppDatabaseName {
    AppDatabaseName::parse("core").expect("a name")
}

fn sql_state(text: &str) -> SqlStateCode {
    SqlStateCode::parse(text).expect("a SQLSTATE")
}

#[test]
fn a_key_conflict_is_usable_with_its_answer_written_and_never_retried() {
    let command_id = CommandId::mint().expect("the generator mints");
    match error_record(TaskSendInError::Refused {
        command_id,
        refusal: TaskSendRefused::KeyConflict {
            holder_task_id: HOLDER,
        },
    }) {
        SendInErrorRecord::KeyConflict(record) => {
            assert_eq!(record.command_id, command_id.as_uuid());
            assert_eq!(record.holder_task_id, HOLDER);
            assert!(
                record.message.contains(&command_id.to_string()),
                "{}",
                record.message
            );
            assert_eq!(record.transaction_after, "USABLE_ANSWER_WRITTEN");
            assert_eq!(record.retry, "NEVER");
        }
        other => panic!("a key conflict gave {}", record_name(&other)),
    }
}

#[test]
fn a_class_that_is_not_registered_writes_nothing_and_retries_in_a_new_transaction() {
    let command_id = CommandId::mint().expect("the generator mints");
    match error_record(TaskSendInError::Refused {
        command_id,
        refusal: TaskSendRefused::RetentionClassNotRegistered {
            class_key: "standard_7d".to_owned(),
        },
    }) {
        SendInErrorRecord::ClassNotRegistered(record) => {
            assert_eq!(record.command_id, command_id.as_uuid());
            assert_eq!(record.class_key, "standard_7d");
            assert_eq!(record.transaction_after, "USABLE_NOTHING_WRITTEN");
            assert_eq!(record.retry, "IN_NEW_TRANSACTION");
        }
        other => panic!("a class refusal gave {}", record_name(&other)),
    }
}

#[test]
fn another_installation_names_the_found_id_or_none() {
    for (found, expected_found) in [
        (
            FoundInstallation::Recorded(InstallationId::from_uuid(FOUND)),
            Some(FOUND),
        ),
        (FoundInstallation::NotRecorded, None),
    ] {
        match error_record(TaskSendInError::TransactionOnOtherDatabase {
            database: core(),
            expected: InstallationId::from_uuid(EXPECTED),
            found,
        }) {
            SendInErrorRecord::OtherInstallation(record) => {
                assert_eq!(record.database, "core");
                assert_eq!(record.expected, EXPECTED);
                assert_eq!(record.found, expected_found);
                assert_eq!(record.transaction_after, "USABLE_NOTHING_WRITTEN");
                assert_eq!(record.retry, "NEVER");
            }
            other => panic!("another installation gave {}", record_name(&other)),
        }
    }
}

#[test]
fn a_missing_schema_aborts_the_transaction_and_names_its_sql_state() {
    match error_record(TaskSendInError::HorsiesSchemaMissing {
        database: core(),
        sql_state: sql_state("42883"),
    }) {
        SendInErrorRecord::SchemaMissing(record) => {
            assert_eq!(record.sql_state, "42883");
            assert_eq!(record.transaction_after, "ABORTED");
            assert_eq!(record.retry, "NEVER");
        }
        other => panic!("a missing schema gave {}", record_name(&other)),
    }
}

#[test]
fn an_unread_line_keeps_the_cause_text_and_its_retry_rule() {
    match error_record(TaskSendInError::ReleaseLineNotRead {
        database: core(),
        sql_state: sql_state("42P01"),
        cause: LineReadFailure::LineUnreadable {
            detail: "state X".to_owned(),
        },
    }) {
        SendInErrorRecord::LineNotRead(record) => {
            assert_eq!(record.sql_state, "42P01");
            assert!(record.message.contains("state X"), "{}", record.message);
            assert_eq!(record.transaction_after, "ABORTED");
            assert_eq!(record.retry, "NEVER");
        }
        other => panic!("an unread line gave {}", record_name(&other)),
    }
}

#[test]
fn a_driver_error_retries_the_whole_transaction_for_classes_40_and_08_and_a_lost_connection() {
    use DriverConnection::{Lost, Open};
    for (code, connection, kind, retry) in [
        (Some("40001"), Open, "DATABASE", "WHOLE_TRANSACTION"),
        (Some("40P01"), Open, "DATABASE", "WHOLE_TRANSACTION"),
        (Some("08006"), Open, "DATABASE", "WHOLE_TRANSACTION"),
        (Some("08003"), Lost, "DATABASE", "WHOLE_TRANSACTION"),
        (Some("23505"), Open, "DATABASE", "DRIVER_RULE"),
        (Some("bad"), Open, "DATABASE_CODE_MALFORMED", "DRIVER_RULE"),
        (None, Lost, "CONNECTION_LOST", "WHOLE_TRANSACTION"),
        (None, Open, "NOT_A_DATABASE_ERROR", "DRIVER_RULE"),
    ] {
        match error_record(TaskSendInError::StatementFailed {
            database: core(),
            sql_state: driver_sql_state(code, connection),
            driver_error: CallerDriverError,
        }) {
            SendInErrorRecord::StatementFailed(record) => {
                assert_eq!(record.sql_state_kind, kind, "{code:?} {connection:?}");
                assert_eq!(record.retry, retry, "{code:?} {connection:?}");
                assert_eq!(record.transaction_after, "ABORTED");
            }
            other => panic!("a driver error gave {}", record_name(&other)),
        }
    }
}

#[test]
fn a_failed_handle_has_the_core_retry_rule() {
    let transient = handle_failed(SendInHandleError::Connect(BrokerError::ConnectionFailed(
        "refused".to_owned(),
    )));
    let permanent = handle_failed(SendInHandleError::NoInstallationTable);
    assert_eq!(transient.retry, "WHEN_CAUSE_CLEARS");
    assert_eq!(permanent.retry, "NEVER");
    assert!(!permanent.message.is_empty());
}

#[test]
fn a_row_outside_the_contract_may_have_written() {
    match error_record(TaskSendInError::RowRefused {
        database: core(),
        detail: "outcome \"X\"".to_owned(),
    }) {
        SendInErrorRecord::RowRefused(record) => {
            assert_eq!(record.detail, "outcome \"X\"");
            assert_eq!(record.transaction_after, "MAY_HAVE_WRITTEN");
            assert_eq!(record.retry, "NEVER");
        }
        other => panic!("a refused row gave {}", record_name(&other)),
    }
}

#[test]
#[should_panic(expected = "only a client gives it")]
fn a_client_error_after_a_statement_is_a_defect() {
    let _record = error_record(TaskSendInError::Suppressed);
}

#[test]
fn each_recorded_answer_has_its_record() {
    let task_id = HOLDER;
    let records = [
        command_result_record(Ok(CommandResult::Applied(TaskSendApplied::Enqueued {
            task_id,
        }))),
        command_result_record(Ok(CommandResult::Applied(TaskSendApplied::KeyReplayed {
            task_id,
        }))),
        command_result_record(Ok(CommandResult::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: task_id,
        }))),
        command_result_record(Ok(CommandResult::Refused(
            TaskSendRefused::RetentionClassNotRegistered {
                class_key: "forever".to_owned(),
            },
        ))),
        command_result_record(Ok(CommandResult::Pending)),
        command_result_record(Ok(CommandResult::NotRecorded)),
    ];
    let names: Vec<&str> = records
        .iter()
        .map(|record| match record {
            CommandResultRecord::Enqueued(record) if record.task_id == task_id => "enqueued",
            CommandResultRecord::KeyReplayed(record) if record.task_id == task_id => "replayed",
            CommandResultRecord::KeyConflict(record) if record.holder_task_id == task_id => {
                "conflict"
            }
            CommandResultRecord::ClassNotRegistered(record) if record.class_key == "forever" => {
                "class"
            }
            CommandResultRecord::Pending(_) => "pending",
            CommandResultRecord::NotRecorded(_) => "not recorded",
            CommandResultRecord::Enqueued(_)
            | CommandResultRecord::KeyReplayed(_)
            | CommandResultRecord::KeyConflict(_)
            | CommandResultRecord::ClassNotRegistered(_)
            | CommandResultRecord::HandleFailed(_)
            | CommandResultRecord::ReadFailed(_)
            | CommandResultRecord::AnswerUnreadable(_) => "other",
        })
        .collect();
    assert_eq!(
        names,
        [
            "enqueued",
            "replayed",
            "conflict",
            "class",
            "pending",
            "not recorded"
        ]
    );
}

#[test]
fn an_unreadable_answer_keeps_its_detail() {
    let command_id = CommandId::mint().expect("the generator mints");
    match command_result_record(Err(CommandReadError::AnswerUnreadable {
        command_id,
        detail: "answer \"X\"".to_owned(),
    })) {
        CommandResultRecord::AnswerUnreadable(record) => {
            assert_eq!(record.detail, "answer \"X\"");
            assert!(
                record.message.contains("answer \"X\""),
                "{}",
                record.message
            );
        }
        _ => panic!("an unreadable answer gave another record"),
    }
}

#[test]
fn a_failed_read_has_the_core_retry_rule() {
    let connect = command_result_record(Err(CommandReadError::HandleConnectFailed(
        CommandReadHandleError::Open(BrokerError::ConnectionFailed("refused".to_owned())),
    )));
    match connect {
        CommandResultRecord::HandleFailed(record) => {
            assert_eq!(record.retry, "WHEN_CAUSE_CLEARS");
        }
        _ => panic!("a refused connect gave another record"),
    }
    let settings = command_result_record(Err(CommandReadError::HandleConnectFailed(
        CommandReadHandleError::Open(BrokerError::InvalidStatus("refused".to_owned())),
    )));
    match settings {
        CommandResultRecord::HandleFailed(record) => assert_eq!(record.retry, "NEVER"),
        _ => panic!("a refused setting gave another record"),
    }
}

#[test]
fn a_command_id_text_outside_the_rule_has_its_reason() {
    let upper = CommandId::mint()
        .expect("the generator mints")
        .to_string()
        .to_uppercase();
    let version_4 = "6ba7b810-9dad-41d1-80b4-00c04fd430c8";
    let cases = [
        ("not a uuid", "NOT_A_UUID", None),
        (upper.as_str(), "NOT_CANONICAL", None),
        (version_4, "NOT_VERSION_7", Some(4)),
    ];
    for (text, reason, version) in cases {
        let invalid = CommandId::parse(text).expect_err("the text is refused");
        let refused = command_id_refused(invalid);
        assert_eq!(refused.reason, reason, "{text}");
        assert_eq!(refused.version, version, "{text}");
        assert!(!refused.message.is_empty());
    }
}

#[test]
fn app_database_names_follow_the_core_rule() {
    let accepted = app_databases_check(&["core".to_owned(), "audit_2".to_owned()]);
    assert!(matches!(accepted, AppDatabasesCheck::Accepted(_)));
    for names in [
        vec!["Core".to_owned()],
        vec![String::new()],
        vec!["a".repeat(64)],
        vec!["core".to_owned(), "core".to_owned()],
        (0..65).map(|index| format!("db_{index}")).collect(),
    ] {
        match app_databases_check(&names) {
            AppDatabasesCheck::Refused(record) => {
                assert!(!record.message.is_empty());
                assert_eq!(record.code, "HRS-235");
            }
            AppDatabasesCheck::Accepted(_) => panic!("{names:?} was accepted"),
        }
    }
}

/// The name of a record, for a failure message.
fn record_name(record: &SendInErrorRecord) -> &'static str {
    match record {
        SendInErrorRecord::KeyConflict(_) => "KeyConflict",
        SendInErrorRecord::ClassNotRegistered(_) => "ClassNotRegistered",
        SendInErrorRecord::LineNewer(_) => "LineNewer",
        SendInErrorRecord::LineSuperseded(_) => "LineSuperseded",
        SendInErrorRecord::LineNotYetAdvanced(_) => "LineNotYetAdvanced",
        SendInErrorRecord::LineMigrationFailed(_) => "LineMigrationFailed",
        SendInErrorRecord::OtherInstallation(_) => "OtherInstallation",
        SendInErrorRecord::SchemaMissing(_) => "SchemaMissing",
        SendInErrorRecord::LineNotRead(_) => "LineNotRead",
        SendInErrorRecord::StatementFailed(_) => "StatementFailed",
        SendInErrorRecord::RowRefused(_) => "RowRefused",
    }
}
