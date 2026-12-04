use horsies_core::{
    CommandReadError, CommandResult, FoundInstallation, InputDisposition, InstallationId,
    NotEligibleReason, RecordedFamily, RefusalDetail, RerunApplied, RerunInError, RerunRefused,
    SqlStateCode, TaskAbsenceReason, UnknownStoredFamily,
};
use uuid::Uuid;

use super::*;
use crate::facades::rerun::arguments::{
    DeadlineArg, IdempotencyKeyArg, RegisteredTaskCodesArg, RerunInputArg, RetentionArg,
};
use crate::facades::rerun::caller_values::SqlTextValue;
use crate::facades::rerun::records::FamilyName;
use crate::values::boundary::bigint_of_i64;

const SOURCE: &str = "01890a5d-ac96-774b-bcce-b302099a8057";

/// The command id of the tests: a UUIDv7.
const COMMAND: &str = "01890a5d-ac96-774b-bcce-b302099a8058";

const INSTALLATION: &str = "01890a5d-ac96-774b-bcce-b302099a8059";

const OTHER_INSTALLATION: &str = "01890a5d-ac96-774b-bcce-b302099a805a";

/// One day in microseconds: the key window of the tests.
const DAY_MICROS: i64 = 86_400_000_000;

/// 2026-07-01T00:00:00Z in epoch microseconds: the send instant of the tests.
const SENT_AT_MICROS: i64 = 1_782_864_000_000_000;

fn command_id() -> CommandId {
    CommandId::parse(COMMAND).expect("a UUIDv7")
}

fn database() -> AppDatabaseName {
    AppDatabaseName::parse("core").expect("core is an app database name")
}

fn command() -> RerunCommandArg {
    RerunCommandArg {
        source_task_id: SOURCE.to_owned(),
        good_until: DeadlineArg::NoDeadline,
        idempotency_key: IdempotencyKeyArg::Unkeyed,
    }
}

fn policy() -> RerunPolicyArg {
    RerunPolicyArg {
        retention: RetentionArg::Forever,
        rerun_input: RerunInputArg::KeepInput,
        reservation_window_micros: bigint_of_i64(DAY_MICROS),
    }
}

fn facts() -> RerunInFacts {
    RerunInFacts {
        command_id: COMMAND.to_owned(),
        installation_id: INSTALLATION.to_owned(),
        sent_at_micros: bigint_of_i64(SENT_AT_MICROS),
    }
}

/// The step of the tests with `facts`.
fn step_with(facts: &RerunInFacts) -> Result<RerunInStep, BoundaryRefusal> {
    step_of(StepArguments {
        command: command(),
        policy: &policy(),
        trace: TraceArgument::NoCarrier,
        codes: &RegisteredTaskCodesArg { tasks: vec![] },
        facts,
        database: "core",
    })
}

fn step() -> RerunInStep {
    step_with(&facts()).expect("the values of the tests pass the boundary rules")
}

/// A row of `statement` with the text of each named column; every other
/// cell is SQL NULL.
fn row_of(statement: &CallerStatementRecord, values: &[(&str, &str)]) -> CallerRowArg {
    CallerRowArg {
        cells: statement
            .columns
            .iter()
            .map(|column| {
                values.iter().find(|(name, _)| *name == column.name).map_or(
                    SqlTextValue::Null,
                    |(_, text)| SqlTextValue::Text {
                        text: (*text).to_owned(),
                    },
                )
            })
            .collect(),
    }
}

/// The read row of a live source of a database of this family.
fn live_source_row(step: &RerunInStep) -> CallerRowArg {
    row_of(
        &statement_record(step.read.statement()),
        &[
            ("outcome", "SOURCE_READ"),
            ("class_registered", "t"),
            ("client_family", "TYPESCRIPT"),
            ("location", "LIVE"),
        ],
    )
}

#[test]
fn the_facts_build_the_read_with_the_installation_the_source_and_the_command_id() {
    let step = step();
    let read = statement_record(step.read.statement());
    assert_eq!(read.name, "rerun_in_read");
    assert_eq!(
        read.parameters[1],
        SqlTextValue::Text {
            text: INSTALLATION.to_owned()
        }
    );
    assert_eq!(
        read.parameters[2],
        SqlTextValue::Text {
            text: SOURCE.to_owned()
        }
    );
    assert_eq!(step.read.command_id(), command_id());
    assert_eq!(
        step.sent_at.timestamp_micros(),
        SENT_AT_MICROS,
        "the send instant crosses as epoch microseconds"
    );
}

#[test]
fn facts_that_break_a_boundary_rule_are_refused() {
    let mut not_a_uuid7 = facts();
    not_a_uuid7.command_id = "01890a5d-ac96-474b-bcce-b302099a8058".to_owned();
    assert!(
        step_with(&not_a_uuid7).is_err(),
        "a UUIDv4 is no command id"
    );
    let mut upper_case = facts();
    upper_case.installation_id = INSTALLATION.to_uppercase();
    assert!(
        step_with(&upper_case).is_err(),
        "the package sends one UUID form"
    );
    let mut past_range = facts();
    past_range.sent_at_micros = bigint_of_i64(i64::MAX);
    assert!(step_with(&past_range).is_err(), "an instant past the range");
}

#[test]
fn a_live_source_decides_the_recorded_refusal() {
    let step = step();
    let write = written(&step, live_source_row(&step)).expect("a live source is recorded");
    assert_eq!(statement_record(write.statement()).name, "rerun_in_refusal");
    assert_eq!(write.command_id(), command_id());
}

/// The watch of a test whose rerun is refused: a refusal starts no watch.
fn no_watch(_commit: CallerCommit<RerunApplied>) -> RerunApplied {
    panic!("a refused rerun starts no watch of the caller's commit")
}

#[test]
fn the_recorded_refusal_returns_at_the_call_with_the_command_id() {
    let step = step();
    let write = written(&step, live_source_row(&step)).expect("a live source is recorded");
    let answer = answer_of(
        &step,
        &write,
        no_watch,
        row_of(
            &statement_record(write.statement()),
            &[("outcome", "REFUSAL_RECORDED")],
        ),
    );
    let RerunInAnswerRecord::Failed { error } = answer else {
        panic!("a recorded refusal is no Queued: {answer:?}");
    };
    assert_eq!(error.code, RerunInErrorCodeName::Refused);
    assert_eq!(
        error.transaction_after,
        TransactionAfterName::UsableAnswerWritten
    );
    assert_eq!(error.retry, SendInRetryName::WhenCauseClears);
    assert_eq!(
        error.error,
        RerunInErrorDetail::Refused {
            command_id: COMMAND.to_owned(),
            refusal: RerunRefusedRecord::SourceLive {
                source_task_id: SOURCE.to_owned()
            },
        }
    );
}

#[test]
fn a_write_row_outside_the_contract_may_have_written() {
    let step = step();
    let write = written(&step, live_source_row(&step)).expect("a live source is recorded");
    let answer = answer_of(&step, &write, no_watch, CallerRowArg { cells: vec![] });
    let RerunInAnswerRecord::Failed { error } = answer else {
        panic!("a row of no cells is refused: {answer:?}");
    };
    assert_eq!(error.code, RerunInErrorCodeName::RowRefused);
    assert_eq!(
        error.transaction_after,
        TransactionAfterName::MayHaveWritten
    );
}

#[test]
fn another_installation_ends_the_rerun_after_the_read_with_the_found_id() {
    let step = step();
    let row = row_of(
        &statement_record(step.read.statement()),
        &[
            ("outcome", "OTHER_INSTALLATION"),
            ("found_installation_id", OTHER_INSTALLATION),
        ],
    );
    let error = error_record(written(&step, row).expect_err("another installation stops"));
    assert_eq!(error.code, RerunInErrorCodeName::TransactionOnOtherDatabase);
    assert_eq!(
        error.transaction_after,
        TransactionAfterName::UsableNothingWritten
    );
    assert_eq!(
        error.error,
        RerunInErrorDetail::TransactionOnOtherDatabase {
            database: "core".to_owned(),
            expected_installation_id: INSTALLATION.to_owned(),
            found: FoundInstallationRecord::Recorded {
                installation_id: OTHER_INSTALLATION.to_owned()
            },
        }
    );
}

#[test]
fn a_read_row_of_another_cell_count_is_row_refused() {
    let step = step();
    let error = error_record(
        written(
            &step,
            CallerRowArg {
                cells: vec![SqlTextValue::Null],
            },
        )
        .expect_err("one cell does not fit the read"),
    );
    assert_eq!(error.code, RerunInErrorCodeName::RowRefused);
}

#[test]
fn an_answer_for_a_read_row_that_decides_no_write_is_a_defect_of_the_package() {
    let step = step();
    let row = row_of(
        &statement_record(step.read.statement()),
        &[("outcome", "OTHER_INSTALLATION")],
    );
    assert!(matches!(
        decided_write(&step, row),
        Err(NativeThrown::ClientDefect { ref subject, .. }) if subject == "rerunInAnswer"
    ));
}

#[test]
fn each_refusal_has_its_record_with_its_source() {
    let source = Uuid::parse_str(SOURCE).expect("a UUID");
    let text = || SOURCE.to_owned();
    let cases = [
        (
            RerunRefused::SourceLive {
                source_task_id: source,
            },
            RerunRefusedRecord::SourceLive {
                source_task_id: text(),
            },
        ),
        (
            RerunRefused::SourceAbsent {
                source_task_id: source,
                reason: TaskAbsenceReason::WithinRetainedHistory,
            },
            RerunRefusedRecord::SourceAbsent {
                source_task_id: text(),
                reason: AbsenceReasonName::WithinRetainedHistory,
            },
        ),
        (
            RerunRefused::SourceCorrupt {
                source_task_id: source,
                detail: RefusalDetail::of("d"),
            },
            RerunRefusedRecord::SourceCorrupt {
                source_task_id: text(),
                detail: "d".to_owned(),
            },
        ),
        (
            RerunRefused::NotEligible {
                source_task_id: source,
                reason: NotEligibleReason::NotAPlainTask,
            },
            RerunRefusedRecord::NotEligible {
                source_task_id: text(),
                reason: NotEligibleName::NotAPlainTask,
            },
        ),
        (
            RerunRefused::InputUnavailable {
                source_task_id: source,
                disposition: InputDisposition::DeclinedByPolicy,
            },
            RerunRefusedRecord::InputUnavailable {
                source_task_id: text(),
                disposition: InputDispositionName::DeclinedByPolicy,
            },
        ),
        (
            RerunRefused::InputCorrupt {
                source_task_id: source,
                detail: RefusalDetail::of("d"),
            },
            RerunRefusedRecord::InputCorrupt {
                source_task_id: text(),
                detail: "d".to_owned(),
            },
        ),
        (
            RerunRefused::KeyConflict {
                source_task_id: source,
                owner_task_id: source,
            },
            RerunRefusedRecord::KeyConflict {
                source_task_id: text(),
                owner_task_id: text(),
            },
        ),
        (
            RerunRefused::RetentionClassNotRegistered {
                source_task_id: source,
                class_key: "standard_8d".to_owned(),
            },
            RerunRefusedRecord::RetentionClassNotRegistered {
                source_task_id: text(),
                class_key: "standard_8d".to_owned(),
            },
        ),
    ];
    for (refused, record) in cases {
        assert_eq!(RerunRefusedRecord::from(refused), record);
    }
}

#[test]
fn each_disposition_has_its_wire_name() {
    for (disposition, name) in [
        (InputDisposition::OverBound, InputDispositionName::OverBound),
        (
            InputDisposition::DeclinedByPolicy,
            InputDispositionName::DeclinedByPolicy,
        ),
        (
            InputDisposition::NeverEligible,
            InputDispositionName::NeverEligible,
        ),
    ] {
        assert_eq!(InputDispositionName::from(disposition), name);
    }
}

#[test]
fn a_command_id_that_cannot_be_minted_is_the_send_class_validation_failed() {
    let prepared = mint_refused(BridgeRerunError::of_mint_refused(
        &horsies_core::Uuid7Error::EntropyOutOfRange,
    ));
    let RerunInPreparation::Refused { error } = prepared else {
        panic!("a mint refusal is the refusal of the send catalog: {prepared:?}");
    };
    assert_eq!(error.class, "TaskSendValidationFailed");
}

#[test]
fn each_command_answer_has_its_record() {
    let id = Uuid::parse_str(SOURCE).expect("a UUID");
    assert_eq!(
        command_result_record(CommandResult::Applied(RerunApplied::Enqueued {
            new_task_id: id,
            source_task_id: id,
            rerun_root_task_id: id,
        })),
        RerunCommandResultRecord::CommandApplied {
            answer: RerunAppliedRecord::Enqueued {
                new_task_id: SOURCE.to_owned(),
                source_task_id: SOURCE.to_owned(),
                rerun_root_task_id: SOURCE.to_owned(),
            }
        }
    );
    assert_eq!(
        command_result_record(CommandResult::Applied(RerunApplied::KeyReplayed {
            existing_task_id: id
        })),
        RerunCommandResultRecord::CommandApplied {
            answer: RerunAppliedRecord::KeyReplayed {
                existing_task_id: SOURCE.to_owned()
            }
        }
    );
    assert_eq!(
        command_result_record(CommandResult::Refused(RerunRefused::SourceLive {
            source_task_id: id
        })),
        RerunCommandResultRecord::CommandRefused {
            refusal: RerunRefusedRecord::SourceLive {
                source_task_id: SOURCE.to_owned()
            }
        }
    );
    assert_eq!(
        command_result_record(CommandResult::Pending),
        RerunCommandResultRecord::CommandPending
    );
    assert_eq!(
        command_result_record(CommandResult::NotRecorded),
        RerunCommandResultRecord::CommandNotRecorded
    );
}

#[test]
fn an_unreadable_answer_names_its_command_and_is_not_retryable() {
    let read = read_failed(&CommandReadError::AnswerUnreadable {
        command_id: command_id(),
        detail: "answer \"SENT\" of kind \"TASK_SEND\"".to_owned(),
    });
    assert_eq!(
        read,
        RerunCommandRead::Failed {
            code: CommandReadErrorCodeName::AnswerUnreadable,
            message: format!(
                "the answer of command {COMMAND} does not decode: answer \"SENT\" of kind \"TASK_SEND\""
            ),
            retry: SendInRetryName::Never,
            error: CommandReadErrorDetail::AnswerUnreadable {
                command_id: COMMAND.to_owned(),
                detail: "answer \"SENT\" of kind \"TASK_SEND\"".to_owned(),
            },
        }
    );
}

#[test]
fn an_unregistered_class_is_refused_and_writes_nothing() {
    let record = error_record(RerunInError::Refused {
        command_id: command_id(),
        refusal: RerunRefused::RetentionClassNotRegistered {
            source_task_id: Uuid::parse_str(SOURCE).expect("a UUID"),
            class_key: "standard_8d".to_owned(),
        },
    });
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::UsableNothingWritten
    );
    assert_eq!(record.retry, SendInRetryName::InNewTransaction);
}

/// The errors of the core that the bridge gives, one per class that a
/// rerun meets from its prepare on.
fn bridge_errors() -> Vec<BridgeRerunError> {
    let state = |code: &str| SqlStateCode::parse(code).expect("a SQLSTATE");
    let installation = InstallationId::from_uuid(Uuid::parse_str(INSTALLATION).expect("a UUID"));
    vec![
        RerunInError::TransactionOnOtherDatabase {
            database: database(),
            expected: installation,
            found: FoundInstallation::NotRecorded,
        },
        RerunInError::ClientFamilyMismatch {
            stored: RecordedFamily::Recorded(ClientFamily::Python),
            own: OWN_FAMILY,
        },
        RerunInError::UnknownStoredFamily(UnknownStoredFamily {
            stored: "GO".to_owned(),
        }),
        RerunInError::RetryCodeNotDeclared {
            task_name: "charge".to_owned(),
            retry_code: "CARD_DECLINED".to_owned(),
        },
        RerunInError::TaskNotRegistered {
            task_name: "charge".to_owned(),
        },
        RerunInError::HorsiesSchemaMissing {
            database: database(),
            sql_state: state("42883"),
        },
        RerunInError::StatementFailed {
            database: database(),
            sql_state: SqlStateOf::ConnectionLost,
            driver_error: KeptByCaller,
        },
        RerunInError::RowRefused {
            database: database(),
            detail: "d".to_owned(),
        },
    ]
}

#[test]
fn each_error_record_carries_the_core_code_text_after_state_and_retry_of_its_class() {
    for error in bridge_errors() {
        let (code, message, after, retry) = (
            RerunInErrorCodeName::from(error.code()),
            error.to_string(),
            TransactionAfterName::from(error.transaction_after()),
            SendInRetryName::from(error.retry()),
        );
        let record = error_record(error);
        assert_eq!(
            (
                record.code,
                record.message,
                record.transaction_after,
                record.retry
            ),
            (code, message, after, retry)
        );
    }
}

#[test]
fn a_database_of_another_family_names_the_stored_family() {
    let record = error_record(RerunInError::ClientFamilyMismatch {
        stored: RecordedFamily::Recorded(ClientFamily::Python),
        own: OWN_FAMILY,
    });
    assert_eq!(
        record.error,
        RerunInErrorDetail::ClientFamilyMismatch {
            stored: StoredFamilyRecord::Recorded {
                family: FamilyName::Python
            }
        }
    );
    assert_eq!(
        record.transaction_after,
        TransactionAfterName::UsableNothingWritten
    );
}
