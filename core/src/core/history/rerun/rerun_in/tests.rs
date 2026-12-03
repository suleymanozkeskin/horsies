//! The rerun in the caller's transaction without a database: the read and
//! its row, each decision of the read's row, each answer of the write's
//! row, each error's after-state, retry rule and code, and each answer of
//! the command.

use chrono::Duration;
use sha2::{Digest, Sha256};

use super::*;
use crate::core::config::EnqueueRetention;
use crate::core::history::archive::attempts::encode_attempt_snapshot;
use crate::core::history::identity::uuid7::Uuid7Error;
use crate::core::history::rerun::caller::CallerTransactionId;

const SOURCE: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00e0);
const ROOT: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00d0);
const HOLDER: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00f0);
const COMMAND: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00c0);
const INSTALLATION: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0001);
const OTHER_INSTALLATION: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0002);
const CLASS: &str = "standard_14d";
const INPUT: &str = "{\"k\":\"v\"}";
/// The transaction id of the caller's transaction in each write row.
const TRANSACTION: i64 = 7_002;

fn command_id() -> CommandId {
    CommandId::of_uuid(COMMAND).expect("a UUIDv7")
}

fn installation() -> InstallationId {
    InstallationId::from_uuid(INSTALLATION)
}

fn command() -> RerunCommand {
    RerunCommand::new(SOURCE, None, None)
}

fn policy() -> RerunEnqueuePolicy {
    let retention = EnqueueRetention::from_class_key(CLASS).expect("a class key");
    RerunEnqueuePolicy::new(retention, true, Duration::hours(24)).expect("a valid policy")
}

fn sent_at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_790_000_000, 0).expect("an instant")
}

fn read() -> RerunInRead {
    rerun_in_read(&command(), &policy(), command_id(), installation())
}

fn database() -> AppDatabaseName {
    AppDatabaseName::parse("core").expect("a valid name")
}

/// The source columns of an eligible history source of the `RUST` family: a
/// failed task with an inline input, a decodable attempt snapshot and the
/// root `ROOT`.
fn history_source() -> Vec<StatementValue> {
    let snapshot = encode_attempt_snapshot(&[]).expect("an empty attempt snapshot");
    let payload = format!("{{\"input\":{INPUT},\"options\":null}}").into_bytes();
    let digest = Sha256::digest(&payload).to_vec();
    vec![
        StatementValue::Bool(true),
        StatementValue::Text("RUST".to_owned()),
        StatementValue::Text("HISTORY".to_owned()),
        StatementValue::Null(CallerType::Text),
        StatementValue::Uuid(SOURCE),
        StatementValue::Text("x9.rerun".to_owned()),
        StatementValue::Text("default".to_owned()),
        StatementValue::Int4(50),
        StatementValue::Int4(3),
        StatementValue::Text("FAILED".to_owned()),
        StatementValue::Bool(false),
        StatementValue::Uuid(ROOT),
        StatementValue::Int2(snapshot.version),
        StatementValue::Bytea(snapshot.payload),
        StatementValue::Bytea(snapshot.digest.to_vec()),
        StatementValue::Text("INLINE".to_owned()),
        StatementValue::Int2(1),
        StatementValue::Bytea(digest),
        StatementValue::Bytea(payload),
    ]
}

/// The source columns of a read that found the source at `location`.
fn located(location: &str, absence_reason: Option<&str>) -> Vec<StatementValue> {
    let mut values = vec![
        StatementValue::Bool(true),
        StatementValue::Text("RUST".to_owned()),
        StatementValue::Text(location.to_owned()),
        absence_reason.map_or(StatementValue::Null(CallerType::Text), |reason| {
            StatementValue::Text(reason.to_owned())
        }),
    ];
    values.extend(
        RERUN_READ_COLUMNS[4..]
            .iter()
            .map(|column| StatementValue::Null(column.value_type)),
    );
    values
}

/// `values` with the source column `name` replaced by `value`.
fn with(mut values: Vec<StatementValue>, name: &str, value: StatementValue) -> Vec<StatementValue> {
    let index = RERUN_READ_COLUMNS
        .iter()
        .position(|column| column.name == name)
        .expect("a source column");
    values[index] = value;
    values
}

/// The read row `SOURCE_READ` with the source columns `source`.
fn source_read(source: Vec<StatementValue>) -> CallerRow {
    let mut values = vec![
        StatementValue::Text("SOURCE_READ".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Null(CallerType::Int4),
    ];
    values.extend(source);
    CallerRow::new(values)
}

/// A read row of the fence or the installation check: the answer columns
/// given, every source column NULL.
fn answer_read(answer: [StatementValue; 5]) -> CallerRow {
    let mut values = Vec::from(answer);
    values.extend(
        RERUN_READ_COLUMNS
            .iter()
            .map(|column| StatementValue::Null(column.value_type)),
    );
    CallerRow::new(values)
}

fn decide(row: &CallerRow) -> Result<RerunInWrite, RerunInStop> {
    read().decide(
        row,
        &RegisteredTaskCodes::NONE,
        ClientFamily::Rust,
        sent_at(),
    )
}

/// A write row in a transaction with the id [`TRANSACTION`]: outcome,
/// subject, class key, found installation, then the three line columns
/// NULL.
fn write_row(outcome: &str, subject: Option<Uuid>, class_key: Option<&str>) -> CallerRow {
    write_row_in(
        StatementValue::Int8(TRANSACTION),
        outcome,
        subject,
        class_key,
    )
}

/// [`write_row`] whose transaction column is `transaction`.
fn write_row_in(
    transaction: StatementValue,
    outcome: &str,
    subject: Option<Uuid>,
    class_key: Option<&str>,
) -> CallerRow {
    CallerRow::new(vec![
        StatementValue::Text(outcome.to_owned()),
        subject.map_or(StatementValue::Null(CallerType::Uuid), StatementValue::Uuid),
        class_key.map_or(StatementValue::Null(CallerType::Text), |key| {
            StatementValue::Text(key.to_owned())
        }),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Null(CallerType::Int4),
        transaction,
    ])
}

fn enqueue_write() -> RerunInWrite {
    decide(&source_read(history_source())).expect("an eligible source is written")
}

fn refusal_write() -> RerunInWrite {
    decide(&source_read(located("LIVE", None))).expect("a live source is recorded")
}

#[test]
fn the_read_carries_the_line_the_installation_the_source_and_the_class() {
    let read = read();
    assert_eq!(read.statement().name(), "rerun_in_read");
    assert_eq!(
        read.statement().parameters(),
        [
            StatementValue::Int4(RELEASE_LINE.as_sql()),
            StatementValue::Uuid(INSTALLATION),
            StatementValue::Uuid(SOURCE),
            StatementValue::Text(CLASS.to_owned()),
        ]
    );
    assert_eq!(read.statement().columns().len(), 24);
    assert_eq!(&read.statement().columns()[5..], &RERUN_READ_COLUMNS[..]);
    assert_eq!(read.command_id(), command_id());
}

#[test]
fn an_eligible_source_runs_the_new_task_as_the_command() {
    let write = enqueue_write();
    assert_eq!(write.statement().name(), "rerun_in");
    let values = write.statement().parameters();
    assert_eq!(values.len(), 25);
    assert_eq!(values[0], StatementValue::Int4(RELEASE_LINE.as_sql()));
    assert_eq!(values[1], StatementValue::Uuid(INSTALLATION));
    assert_eq!(values[2], StatementValue::Uuid(COMMAND));
    assert_eq!(values[3], StatementValue::Text("x9.rerun".to_owned()));
    assert_eq!(values[9], StatementValue::Text(CLASS.to_owned()));
    assert_eq!(values[16], StatementValue::Uuid(SOURCE));
    assert_eq!(values[17], StatementValue::Uuid(ROOT));
    assert_eq!(values[18], StatementValue::Text("UNKEYED".to_owned()));
    assert_eq!(write.command_id(), command_id());
}

#[test]
fn each_refusal_of_the_source_is_recorded_with_its_detail() {
    let cases: [(Vec<StatementValue>, &str, Option<&str>); 6] = [
        (located("LIVE", None), "SOURCE_LIVE", None),
        (
            located("ABSENT", Some("NOT_CLASSIFIED")),
            "SOURCE_ABSENT",
            Some("NOT_CLASSIFIED"),
        ),
        (located("ELSEWHERE", None), "SOURCE_CORRUPT", None),
        (
            with(
                history_source(),
                "is_workflow_task",
                StatementValue::Bool(true),
            ),
            "NOT_ELIGIBLE",
            Some("WORKFLOW_TASK"),
        ),
        (
            with(
                history_source(),
                "rerun_input_disposition",
                StatementValue::Text("DECLINED_BY_POLICY".to_owned()),
            ),
            "INPUT_UNAVAILABLE",
            Some("DECLINED_BY_POLICY"),
        ),
        (
            with(
                history_source(),
                "rerun_input_digest",
                StatementValue::Bytea(vec![0; 32]),
            ),
            "INPUT_CORRUPT",
            None,
        ),
    ];
    for (source, answer, detail) in cases {
        let write = decide(&source_read(source)).expect("a refusal is recorded");
        let values = write.statement().parameters();
        assert_eq!(write.statement().name(), "rerun_in_refusal");
        assert_eq!(values[2], StatementValue::Uuid(COMMAND));
        assert_eq!(values[3], StatementValue::Text(CLASS.to_owned()));
        assert_eq!(values[4], StatementValue::Uuid(SOURCE));
        assert_eq!(
            values[5],
            StatementValue::Text(answer.to_owned()),
            "{answer}"
        );
        match (detail, &values[6]) {
            (Some(expected), StatementValue::Text(stored)) => assert_eq!(stored, expected),
            (None, StatementValue::Null(_)) => assert_eq!(answer, "SOURCE_LIVE"),
            (None, StatementValue::Text(stored)) => assert!(!stored.is_empty(), "{answer}"),
            (_, other) => panic!("{answer}: the detail is {other:?}"),
        }
    }
}

#[test]
fn the_checks_of_the_read_row_end_the_rerun_with_nothing_written() {
    let unregistered = with(
        history_source(),
        "class_registered",
        StatementValue::Bool(false),
    );
    assert_eq!(
        decide(&source_read(unregistered)).expect_err("an unregistered class stops"),
        RerunInStop::Refused(RerunRefused::RetentionClassNotRegistered {
            source_task_id: SOURCE,
            class_key: CLASS.to_owned()
        })
    );
    let python = with(
        history_source(),
        "client_family",
        StatementValue::Text("PYTHON".to_owned()),
    );
    assert_eq!(
        decide(&source_read(python)).expect_err("another family stops"),
        RerunInStop::ClientFamilyMismatch {
            stored: RecordedFamily::Recorded(ClientFamily::Python),
            own: ClientFamily::Rust,
        }
    );
    let unknown = with(
        history_source(),
        "client_family",
        StatementValue::Text("GO".to_owned()),
    );
    assert_eq!(
        decide(&source_read(unknown)).expect_err("an unknown family stops"),
        RerunInStop::UnknownStoredFamily(UnknownStoredFamily {
            stored: "GO".to_owned()
        })
    );
    let keyed = RerunCommand::new(SOURCE, None, Some(String::new()));
    let stop = rerun_in_read(&keyed, &policy(), command_id(), installation())
        .decide(
            &source_read(history_source()),
            &RegisteredTaskCodes::NONE,
            ClientFamily::Rust,
            sent_at(),
        )
        .expect_err("an empty key stops");
    assert!(
        matches!(stop, RerunInStop::IdempotencyKeyRefused(_)),
        "{stop:?}"
    );
}

#[test]
fn the_fence_and_the_installation_answers_of_the_read_stop_the_rerun() {
    let newer = answer_read([
        StatementValue::Text("RELEASE_LINE_NEWER".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Text("SETTLED".to_owned()),
        StatementValue::Int4(RELEASE_LINE.as_sql() + 1),
        StatementValue::Null(CallerType::Int4),
    ]);
    assert!(
        matches!(decide(&newer), Err(RerunInStop::ReleaseLineNewer { .. })),
        "{:?}",
        decide(&newer)
    );
    let superseded = answer_read([
        StatementValue::Text("RELEASE_LINE_SUPERSEDED".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Text("MIGRATING".to_owned()),
        StatementValue::Int4(RELEASE_LINE.as_sql()),
        StatementValue::Int4(RELEASE_LINE.as_sql() + 1),
    ]);
    assert!(
        matches!(
            decide(&superseded),
            Err(RerunInStop::ReleaseLineSuperseded { .. })
        ),
        "{:?}",
        decide(&superseded)
    );
    let not_yet = answer_read([
        StatementValue::Text("RELEASE_LINE_NOT_YET_ADVANCED".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Text("SETTLED".to_owned()),
        StatementValue::Int4(RELEASE_LINE.as_sql()),
        StatementValue::Null(CallerType::Int4),
    ]);
    assert!(
        matches!(
            decide(&not_yet),
            Err(RerunInStop::ReleaseLineNotYetAdvanced { .. })
        ),
        "{:?}",
        decide(&not_yet)
    );
    let other = answer_read([
        StatementValue::Text("OTHER_INSTALLATION".to_owned()),
        StatementValue::Uuid(OTHER_INSTALLATION),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Null(CallerType::Int4),
    ]);
    assert_eq!(
        decide(&other).expect_err("another installation stops"),
        RerunInStop::OtherInstallation {
            expected: installation(),
            found: FoundInstallation::Recorded(InstallationId::from_uuid(OTHER_INSTALLATION)),
        }
    );
    let none = answer_read([
        StatementValue::Text("OTHER_INSTALLATION".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Null(CallerType::Int4),
    ]);
    assert_eq!(
        decide(&none).expect_err("no installation row stops"),
        RerunInStop::OtherInstallation {
            expected: installation(),
            found: FoundInstallation::NotRecorded,
        }
    );
}

#[test]
fn a_read_row_outside_the_contract_is_refused() {
    let own = answer_read([
        StatementValue::Text("OTHER_INSTALLATION".to_owned()),
        StatementValue::Uuid(INSTALLATION),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Null(CallerType::Int4),
    ]);
    let unknown = answer_read([
        StatementValue::Text("SOMETHING".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Null(CallerType::Int4),
    ]);
    for row in [
        own,
        unknown,
        CallerRow::new(vec![StatementValue::Bool(true)]),
    ] {
        assert!(
            matches!(decide(&row), Err(RerunInStop::RowRefused { .. })),
            "{:?}",
            decide(&row)
        );
    }
}

#[test]
fn each_answer_of_the_new_task_maps_onto_its_result() {
    let write = enqueue_write();
    assert_eq!(
        write.answer(&write_row("ENQUEUED", None, None)),
        Ok(CallerCommit::new(
            RerunApplied::Enqueued {
                new_task_id: COMMAND,
                source_task_id: SOURCE,
                rerun_root_task_id: ROOT,
            },
            OwedAtCommit::Notices(CallerTransactionId::for_test(TRANSACTION))
        ))
    );
    assert_eq!(
        write.answer(&write_row("KEY_REPLAYED", Some(HOLDER), None)),
        Ok(CallerCommit::new(
            RerunApplied::KeyReplayed {
                existing_task_id: HOLDER
            },
            OwedAtCommit::Nothing
        ))
    );
    assert_eq!(
        write.answer(&write_row("REFUSED_KEY_CONFLICT", Some(HOLDER), None)),
        Err(RerunInStop::Refused(RerunRefused::KeyConflict {
            source_task_id: SOURCE,
            owner_task_id: HOLDER
        }))
    );
    assert_eq!(
        write.answer(&write_row(
            "REFUSED_RETENTION_CLASS_NOT_REGISTERED",
            None,
            Some(CLASS)
        )),
        Err(RerunInStop::Refused(
            RerunRefused::RetentionClassNotRegistered {
                source_task_id: SOURCE,
                class_key: CLASS.to_owned()
            }
        ))
    );
    assert!(matches!(
        write.answer(&write_row("REFUSAL_RECORDED", None, None)),
        Err(RerunInStop::RowRefused { .. })
    ));
}

/// An ENQUEUED row with no transaction id is a defect: the statement wrote
/// the new task, so the transaction has an id. A key replay needs none.
#[test]
fn an_enqueued_write_row_with_no_transaction_id_is_refused() {
    let write = enqueue_write();
    let no_id = || StatementValue::Null(CallerType::Int8);
    assert!(matches!(
        write.answer(&write_row_in(no_id(), "ENQUEUED", None, None)),
        Err(RerunInStop::RowRefused { .. })
    ));
    assert_eq!(
        write.answer(&write_row_in(no_id(), "KEY_REPLAYED", Some(HOLDER), None)),
        Ok(CallerCommit::new(
            RerunApplied::KeyReplayed {
                existing_task_id: HOLDER
            },
            OwedAtCommit::Nothing
        ))
    );
}

#[test]
fn each_answer_of_the_refusal_maps_onto_its_result() {
    let write = refusal_write();
    assert_eq!(
        write.answer(&write_row("REFUSAL_RECORDED", None, None)),
        Err(RerunInStop::Refused(RerunRefused::SourceLive {
            source_task_id: SOURCE
        }))
    );
    assert_eq!(
        write.answer(&write_row(
            "REFUSED_RETENTION_CLASS_NOT_REGISTERED",
            None,
            Some(CLASS)
        )),
        Err(RerunInStop::Refused(
            RerunRefused::RetentionClassNotRegistered {
                source_task_id: SOURCE,
                class_key: CLASS.to_owned()
            }
        ))
    );
    for outcome in ["ENQUEUED", "KEY_REPLAYED", "REFUSED_KEY_CONFLICT"] {
        assert!(
            matches!(
                write.answer(&write_row(outcome, Some(HOLDER), None)),
                Err(RerunInStop::RowRefused { .. })
            ),
            "{outcome}"
        );
    }
}

#[test]
fn the_fence_answers_of_a_write_stop_the_rerun() {
    let write = enqueue_write();
    let row = CallerRow::new(vec![
        StatementValue::Text("RELEASE_LINE_NEWER".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Text("SETTLED".to_owned()),
        StatementValue::Int4(RELEASE_LINE.as_sql() + 1),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Int8(TRANSACTION),
    ]);
    assert!(
        matches!(
            write.answer(&row),
            Err(RerunInStop::ReleaseLineNewer { .. })
        ),
        "{:?}",
        write.answer(&row)
    );
    let superseded = CallerRow::new(vec![
        StatementValue::Text("RELEASE_LINE_SUPERSEDED".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Text("MIGRATING".to_owned()),
        StatementValue::Int4(RELEASE_LINE.as_sql()),
        StatementValue::Int4(RELEASE_LINE.as_sql() + 1),
        StatementValue::Int8(TRANSACTION),
    ]);
    assert!(
        matches!(
            write.answer(&superseded),
            Err(RerunInStop::ReleaseLineSuperseded { .. })
        ),
        "{:?}",
        write.answer(&superseded)
    );
    let other = CallerRow::new(vec![
        StatementValue::Text("OTHER_INSTALLATION".to_owned()),
        StatementValue::Null(CallerType::Uuid),
        StatementValue::Null(CallerType::Text),
        StatementValue::Uuid(OTHER_INSTALLATION),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Null(CallerType::Int4),
        StatementValue::Int8(TRANSACTION),
    ]);
    assert!(
        matches!(
            refusal_write().answer(&other),
            Err(RerunInStop::OtherInstallation { .. })
        ),
        "{:?}",
        refusal_write().answer(&other)
    );
}

/// One error of each variant, with its after-state, its retry rule and its
/// code.
#[test]
fn each_error_states_its_transaction_after_its_retry_and_its_code() {
    type Error = RerunInError<&'static str>;
    let line = LineStage::decode_nullable(Some("SETTLED"), Some(RELEASE_LINE.as_sql() + 1), None)
        .expect("a settled line");
    let refused = |refusal: RerunRefused| Error::Refused {
        command_id: command_id(),
        refusal,
    };
    let cases: Vec<(Error, CallerTransactionAfter, SendInRetry, RerunInErrorCode)> = vec![
        (
            Error::AsyncContext,
            CallerTransactionAfter::Unchanged,
            SendInRetry::UseAsyncForm,
            RerunInErrorCode::AsyncContext,
        ),
        (
            Error::TransactionNotUsable {
                database: database(),
                reason: TransactionNotUsableReason::Autocommit,
            },
            CallerTransactionAfter::Unchanged,
            SendInRetry::Never,
            RerunInErrorCode::TransactionNotUsable,
        ),
        (
            Error::HandleConnectFailed(SendInHandleError::NoInstallationTable),
            CallerTransactionAfter::Unchanged,
            SendInRetry::Never,
            RerunInErrorCode::HandleConnectFailed,
        ),
        (
            Error::of_mint_refused(&Uuid7Error::ClockOutOfRange),
            CallerTransactionAfter::Unchanged,
            SendInRetry::Never,
            RerunInErrorCode::ValidationFailed,
        ),
        (
            Error::ReleaseLineNewer {
                stored: line,
                own_line: RELEASE_LINE,
                seen: LineAdvanceSeen::FenceAnswered,
            },
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::Never,
            RerunInErrorCode::ReleaseLineNewer,
        ),
        (
            Error::ReleaseLineSuperseded {
                own_line: RELEASE_LINE,
                to_line: ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1).expect("a line"),
                seen: LineAdvanceSeen::FenceAnswered,
            },
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::Never,
            RerunInErrorCode::ReleaseLineSuperseded,
        ),
        (
            Error::ReleaseLineNotYetAdvanced {
                stored: line,
                own_line: RELEASE_LINE,
            },
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::AfterLineSettles,
            RerunInErrorCode::ReleaseLineNotYetAdvanced,
        ),
        (
            Error::TransactionOnOtherDatabase {
                database: database(),
                expected: installation(),
                found: FoundInstallation::NotRecorded,
            },
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::Never,
            RerunInErrorCode::TransactionOnOtherDatabase,
        ),
        (
            refused(RerunRefused::SourceLive {
                source_task_id: SOURCE,
            }),
            CallerTransactionAfter::UsableAnswerWritten,
            SendInRetry::WhenCauseClears,
            RerunInErrorCode::Refused,
        ),
        (
            refused(RerunRefused::KeyConflict {
                source_task_id: SOURCE,
                owner_task_id: HOLDER,
            }),
            CallerTransactionAfter::UsableAnswerWritten,
            SendInRetry::Never,
            RerunInErrorCode::Refused,
        ),
        (
            refused(RerunRefused::RetentionClassNotRegistered {
                source_task_id: SOURCE,
                class_key: CLASS.to_owned(),
            }),
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::InNewTransaction,
            RerunInErrorCode::Refused,
        ),
        (
            Error::ClientFamilyMismatch {
                stored: RecordedFamily::NotRecorded,
                own: ClientFamily::Rust,
            },
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::Never,
            RerunInErrorCode::ClientFamilyMismatch,
        ),
        (
            Error::RetryCodeNotDeclared {
                task_name: "t".to_owned(),
                retry_code: "C".to_owned(),
            },
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::Never,
            RerunInErrorCode::RetryCodeNotDeclared,
        ),
        (
            Error::TaskNotRegistered {
                task_name: "t".to_owned(),
            },
            CallerTransactionAfter::UsableNothingWritten,
            SendInRetry::Never,
            RerunInErrorCode::TaskNotRegistered,
        ),
        (
            Error::ReleaseLineNewer {
                stored: line,
                own_line: RELEASE_LINE,
                seen: LineAdvanceSeen::MissingFunction {
                    sql_state: SqlStateCode::parse("42883").expect("a SQLSTATE"),
                },
            },
            CallerTransactionAfter::Aborted,
            SendInRetry::Never,
            RerunInErrorCode::ReleaseLineNewer,
        ),
        (
            Error::HorsiesSchemaMissing {
                database: database(),
                sql_state: SqlStateCode::parse("42P01").expect("a SQLSTATE"),
            },
            CallerTransactionAfter::Aborted,
            SendInRetry::Never,
            RerunInErrorCode::HorsiesSchemaMissing,
        ),
        (
            Error::StatementFailed {
                database: database(),
                sql_state: SqlStateOf::Database(SqlStateCode::parse("40001").expect("a SQLSTATE")),
                driver_error: "serialization failure",
            },
            CallerTransactionAfter::Aborted,
            SendInRetry::WholeTransaction,
            RerunInErrorCode::StatementFailed,
        ),
        (
            Error::RowRefused {
                database: database(),
                detail: "a defect".to_owned(),
            },
            CallerTransactionAfter::MayHaveWritten,
            SendInRetry::Never,
            RerunInErrorCode::RowRefused,
        ),
    ];
    for (error, after, retry, code) in cases {
        assert_eq!(error.transaction_after(), after, "{error:?}");
        assert_eq!(error.retry(), retry, "{error:?}");
        assert_eq!(error.code(), code, "{error:?}");
    }
}

/// A statement of the rerun that meets a server that takes no writes
/// (`25006`, the answer of a standby or a demoted primary during a
/// failover) runs the whole transaction again: the server-state rule of the
/// send in the caller's transaction.
#[test]
fn a_statement_that_meets_a_server_that_takes_no_writes_retries_the_whole_transaction() {
    let error: RerunInError<&'static str> = RerunInError::StatementFailed {
        database: database(),
        sql_state: SqlStateOf::Database(SqlStateCode::parse("25006").expect("a SQLSTATE")),
        driver_error: "cannot execute INSERT in a read-only transaction",
    };
    assert_eq!(error.retry(), SendInRetry::WholeTransaction);
    assert_eq!(error.transaction_after(), CallerTransactionAfter::Aborted);
}

#[test]
fn a_stop_names_the_app_database_and_the_command_id() {
    let error: RerunInError<&str> = RerunInStop::Refused(RerunRefused::SourceLive {
        source_task_id: SOURCE,
    })
    .into_error(database(), command_id());
    assert!(
        matches!(
            &error,
            RerunInError::Refused {
                command_id: id,
                refusal: RerunRefused::SourceLive { source_task_id },
            } if *id == command_id() && *source_task_id == SOURCE
        ),
        "{error:?}"
    );
    let typed = error.map_command_id(CommandId::as_uuid);
    assert!(
        matches!(typed, RerunInError::Refused { command_id, .. } if command_id == COMMAND),
        "{typed:?}"
    );
}

#[test]
fn each_recorded_answer_reads_as_its_rerun_answer() {
    let key = |answer: &str| RecordedRerunCommand::Answer {
        command_kind: "TASK_RERUN".to_owned(),
        answer: answer.to_owned(),
        subject_task_id: Some(HOLDER),
        answer_detail: None,
        source_task_id: Some(SOURCE),
    };
    let answer = |answer: &str, detail: Option<&str>| RecordedRerunCommand::Answer {
        command_kind: "TASK_RERUN".to_owned(),
        answer: answer.to_owned(),
        subject_task_id: None,
        answer_detail: detail.map(str::to_owned),
        source_task_id: Some(SOURCE),
    };
    let cases: Vec<(
        RecordedRerunCommand,
        CommandResult<RerunApplied, RerunRefused>,
    )> = vec![
        (
            RecordedRerunCommand::Task {
                rerun_of_task_id: Some(SOURCE),
                rerun_root_task_id: Some(ROOT),
            },
            CommandResult::Applied(RerunApplied::Enqueued {
                new_task_id: COMMAND,
                source_task_id: SOURCE,
                rerun_root_task_id: ROOT,
            }),
        ),
        (
            key("KEY_REPLAYED"),
            CommandResult::Applied(RerunApplied::KeyReplayed {
                existing_task_id: HOLDER,
            }),
        ),
        (
            key("KEY_CONFLICT"),
            CommandResult::Refused(RerunRefused::KeyConflict {
                source_task_id: SOURCE,
                owner_task_id: HOLDER,
            }),
        ),
        (
            answer("SOURCE_LIVE", None),
            CommandResult::Refused(RerunRefused::SourceLive {
                source_task_id: SOURCE,
            }),
        ),
        (
            answer("SOURCE_ABSENT", Some("PREDATES_RETAINED_HISTORY")),
            CommandResult::Refused(RerunRefused::SourceAbsent {
                source_task_id: SOURCE,
                reason: TaskAbsenceReason::PredatesRetainedHistory,
            }),
        ),
        (
            answer("NOT_ELIGIBLE", Some("COMPLETED_SOURCE")),
            CommandResult::Refused(RerunRefused::NotEligible {
                source_task_id: SOURCE,
                reason: NotEligibleReason::CompletedSource,
            }),
        ),
        (
            answer("SOURCE_CORRUPT", Some("bad row")),
            CommandResult::Refused(RerunRefused::SourceCorrupt {
                source_task_id: SOURCE,
                detail: RefusalDetail::of("bad row"),
            }),
        ),
        (
            answer("INPUT_UNAVAILABLE", Some("OVER_BOUND")),
            CommandResult::Refused(RerunRefused::InputUnavailable {
                source_task_id: SOURCE,
                disposition: InputDisposition::OverBound,
            }),
        ),
        (
            answer("INPUT_CORRUPT", Some("digest")),
            CommandResult::Refused(RerunRefused::InputCorrupt {
                source_task_id: SOURCE,
                detail: RefusalDetail::of("digest"),
            }),
        ),
        (
            RecordedRerunCommand::NotRecorded,
            CommandResult::NotRecorded,
        ),
    ];
    for (recorded, expected) in cases {
        assert_eq!(
            rerun_command_result(command_id(), recorded.clone()).expect("a rerun answer"),
            expected,
            "{recorded:?}"
        );
    }
}

#[test]
fn a_record_that_is_no_rerun_answer_is_unreadable() {
    let unreadable = [
        RecordedRerunCommand::Task {
            rerun_of_task_id: None,
            rerun_root_task_id: None,
        },
        RecordedRerunCommand::Answer {
            command_kind: "TASK_SEND".to_owned(),
            answer: "KEY_REPLAYED".to_owned(),
            subject_task_id: Some(HOLDER),
            answer_detail: None,
            source_task_id: None,
        },
        RecordedRerunCommand::Answer {
            command_kind: "TASK_RERUN".to_owned(),
            answer: "SOURCE_ABSENT".to_owned(),
            subject_task_id: None,
            answer_detail: Some("SOMEWHERE".to_owned()),
            source_task_id: Some(SOURCE),
        },
        RecordedRerunCommand::Answer {
            command_kind: "TASK_RERUN".to_owned(),
            answer: "SOURCE_LIVE".to_owned(),
            subject_task_id: None,
            answer_detail: None,
            source_task_id: None,
        },
        RecordedRerunCommand::Answer {
            command_kind: "TASK_RERUN".to_owned(),
            answer: "INPUT_UNAVAILABLE".to_owned(),
            subject_task_id: None,
            answer_detail: Some("INLINE".to_owned()),
            source_task_id: Some(SOURCE),
        },
        RecordedRerunCommand::Answer {
            command_kind: "TASK_RERUN".to_owned(),
            answer: "SOURCE_CORRUPT".to_owned(),
            subject_task_id: None,
            answer_detail: Some("a\u{0}b".to_owned()),
            source_task_id: Some(SOURCE),
        },
    ];
    for recorded in unreadable {
        assert!(
            matches!(
                rerun_command_result(command_id(), recorded.clone()),
                Err(CommandReadError::AnswerUnreadable { .. })
            ),
            "{recorded:?}"
        );
    }
}

#[test]
fn a_refusal_detail_escapes_control_characters_and_stays_within_its_bound() {
    assert_eq!(RefusalDetail::of("plain").as_str(), "plain");
    assert_eq!(
        RefusalDetail::of("a\u{0}b\nc").as_str(),
        "a\\u{0000}b\\u{000a}c"
    );
    let long = "é".repeat(REFUSAL_DETAIL_MAX_BYTES);
    let detail = RefusalDetail::of(&long);
    assert!(
        detail.as_str().len() <= REFUSAL_DETAIL_MAX_BYTES,
        "{}",
        detail.as_str().len()
    );
    assert!(detail.as_str().ends_with(" [truncated]"));
    let exact = "x".repeat(REFUSAL_DETAIL_MAX_BYTES);
    assert_eq!(RefusalDetail::of(&exact).as_str(), exact);
}

#[test]
fn a_stored_disposition_outside_the_closed_set_is_a_corrupt_source() {
    let unknown = with(
        history_source(),
        "rerun_input_disposition",
        StatementValue::Text("ARCHIVED".to_owned()),
    );
    let write = decide(&source_read(unknown)).expect("a corrupt source is recorded");
    let values = write.statement().parameters();
    assert_eq!(values[5], StatementValue::Text("SOURCE_CORRUPT".to_owned()));
    assert!(
        matches!(&values[6], StatementValue::Text(detail) if detail.contains("ARCHIVED")),
        "{:?}",
        values[6]
    );
    for disposition in [
        InputDisposition::OverBound,
        InputDisposition::DeclinedByPolicy,
        InputDisposition::NeverEligible,
    ] {
        assert_eq!(
            InputDisposition::parse(disposition.as_str()),
            Some(disposition)
        );
    }
    assert_eq!(InputDisposition::parse("INLINE"), None);
}
