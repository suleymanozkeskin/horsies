//! The pure parts of the send in the caller's transaction: the command id,
//! the answer of each row of `horsies_send_in`, the classification of a
//! driver error, the state and retry rule of each error, and the answer of
//! each recorded command.

use super::*;
use crate::core::history::rerun::caller::{positional_sql, CallerRow, CallerTransactionId};

const INSTALLATION: InstallationId = InstallationId::from_uuid(Uuid::from_u128(0x1001));
const OTHER: Uuid = Uuid::from_u128(0x1002);
const HOLDER: Uuid = Uuid::from_u128(0x1003);
/// The transaction id of the caller's transaction in each row.
const TRANSACTION: i64 = 7_001;

fn command_id() -> CommandId {
    CommandId::mint().expect("the generator mints")
}

fn database() -> AppDatabaseName {
    AppDatabaseName::parse("core").expect("a name")
}

/// A statement of [`SEND_IN`] with values of the right types.
fn statement() -> CallerStatement {
    let null = StatementValue::Null;
    let parameters = vec![
        StatementValue::Int4(2),
        StatementValue::Uuid(INSTALLATION.as_uuid()),
        StatementValue::Uuid(command_id().as_uuid()),
        StatementValue::Text("t".to_owned()),
        StatementValue::Text("q".to_owned()),
        StatementValue::Int4(100),
        StatementValue::Text("{}".to_owned()),
        null(CallerType::Text),
        StatementValue::Text("ISOLATED".to_owned()),
        StatementValue::Text("forever".to_owned()),
        StatementValue::Bool(false),
        StatementValue::Int4(3),
        null(CallerType::Timestamptz),
        StatementValue::Timestamptz(chrono::Utc::now()),
        StatementValue::Text("NOW".to_owned()),
        null(CallerType::Timestamptz),
        null(CallerType::Int8),
        StatementValue::Int2(1),
        StatementValue::Bytea(vec![0; 32]),
        StatementValue::Text("UNKEYED".to_owned()),
        null(CallerType::Bytea),
        null(CallerType::Int2),
        null(CallerType::Int8),
        StatementValue::Text("NO_CARRIER".to_owned()),
        null(CallerType::Text),
        null(CallerType::Bytea),
    ];
    CallerStatement::new(&SEND_IN, parameters, &SEND_IN_COLUMNS).expect("the values fit")
}

/// The four failure columns of a line answer, all NULL.
fn no_failure() -> [StatementValue; 4] {
    [
        StatementValue::Null(CallerType::Timestamptz),
        StatementValue::Null(CallerType::Int8),
        StatementValue::Null(CallerType::Text),
        StatementValue::Null(CallerType::Text),
    ]
}

/// The four failure columns of a recorded failed advance migration.
fn recorded_failure() -> [StatementValue; 4] {
    [
        StatementValue::Timestamptz(
            chrono::DateTime::from_timestamp(1_790_000_000, 0).expect("an instant"),
        ),
        StatementValue::Int8(1024),
        StatementValue::Text("23505".to_owned()),
        StatementValue::Text("a test refusal".to_owned()),
    ]
}

/// One row in a transaction with the id [`TRANSACTION`]: the outcome, then
/// the six other columns, no recorded failure.
#[allow(clippy::too_many_arguments)]
fn row(
    outcome: &str,
    holder: Option<Uuid>,
    class_key: Option<&str>,
    found: Option<Uuid>,
    state: Option<&str>,
    settled: Option<i32>,
    target: Option<i32>,
) -> CallerRow {
    row_in(
        StatementValue::Int8(TRANSACTION),
        outcome,
        holder,
        class_key,
        found,
        state,
        settled,
        target,
    )
}

/// One row whose transaction column is `transaction`, no recorded failure.
#[allow(clippy::too_many_arguments)]
fn row_in(
    transaction: StatementValue,
    outcome: &str,
    holder: Option<Uuid>,
    class_key: Option<&str>,
    found: Option<Uuid>,
    state: Option<&str>,
    settled: Option<i32>,
    target: Option<i32>,
) -> CallerRow {
    row_of(
        transaction,
        outcome,
        holder,
        class_key,
        found,
        (state, settled, target),
        no_failure(),
    )
}

/// One row in a transaction with the id [`TRANSACTION`]: the outcome, the
/// three other answer columns, the stored line and the failure columns.
fn row_with_failure(
    outcome: &str,
    holder: Option<Uuid>,
    class_key: Option<&str>,
    found: Option<Uuid>,
    (state, settled, target): (Option<&str>, Option<i32>, Option<i32>),
    failure: [StatementValue; 4],
) -> CallerRow {
    row_of(
        StatementValue::Int8(TRANSACTION),
        outcome,
        holder,
        class_key,
        found,
        (state, settled, target),
        failure,
    )
}

/// One row: the outcome, the three other answer columns, the stored line,
/// the failure columns, then the transaction column `transaction`.
fn row_of(
    transaction: StatementValue,
    outcome: &str,
    holder: Option<Uuid>,
    class_key: Option<&str>,
    found: Option<Uuid>,
    (state, settled, target): (Option<&str>, Option<i32>, Option<i32>),
    failure: [StatementValue; 4],
) -> CallerRow {
    let mut values = vec![
        StatementValue::Text(outcome.to_owned()),
        holder.map_or(StatementValue::Null(CallerType::Uuid), StatementValue::Uuid),
        class_key.map_or(StatementValue::Null(CallerType::Text), |key| {
            StatementValue::Text(key.to_owned())
        }),
        found.map_or(StatementValue::Null(CallerType::Uuid), StatementValue::Uuid),
        state.map_or(StatementValue::Null(CallerType::Text), |state| {
            StatementValue::Text(state.to_owned())
        }),
        settled.map_or(StatementValue::Null(CallerType::Int4), StatementValue::Int4),
        target.map_or(StatementValue::Null(CallerType::Int4), StatementValue::Int4),
    ];
    values.extend(failure);
    values.push(transaction);
    CallerRow::new(values)
}

fn line(value: u16) -> ReleaseLine {
    ReleaseLine::from_stored(i32::from(value)).expect("a line")
}

fn line_before_build() -> ReleaseLine {
    ReleaseLine::from_stored(RELEASE_LINE.as_sql() - 1).expect("a line")
}

fn line_after_build() -> ReleaseLine {
    ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1).expect("a line")
}

fn answer(row: &CallerRow) -> Result<OwedAtCommit, SendInRefusal> {
    send_in_answer(&statement(), row, INSTALLATION)
}

fn row_refused(result: &Result<OwedAtCommit, SendInRefusal>) -> bool {
    matches!(result, Err(SendInRefusal::RowRefused { .. }))
}

// ---------------------------------------------------------------------------
// The command id
// ---------------------------------------------------------------------------

#[test]
fn a_minted_command_id_is_a_uuid7_and_reads_back_from_its_text() {
    let id = command_id();
    assert_eq!(id.as_uuid().get_version(), Some(Version::SortRand));
    let text = id.to_string();
    assert_eq!(text, id.as_uuid().hyphenated().to_string());
    assert_eq!(CommandId::parse(&text), Ok(id));
}

#[test]
fn a_command_id_text_outside_the_rule_has_its_cause() {
    let id = command_id();
    assert_eq!(
        CommandId::parse("not a uuid"),
        Err(CommandIdInvalid::NotAUuid)
    );
    assert_eq!(
        CommandId::parse(&id.to_string().to_uppercase()),
        Err(CommandIdInvalid::NotCanonical)
    );
    assert_eq!(
        CommandId::parse(&id.as_uuid().simple().to_string()),
        Err(CommandIdInvalid::NotCanonical)
    );
    assert_eq!(
        CommandId::parse(&Uuid::new_v4().to_string()),
        Err(CommandIdInvalid::NotVersion7 { version: 4 })
    );
    assert_eq!(
        CommandId::of_uuid(Uuid::nil()),
        Err(CommandIdInvalid::NotVersion7 { version: 0 })
    );
}

// ---------------------------------------------------------------------------
// The statement
// ---------------------------------------------------------------------------

/// The delay and the window keep their declared types in the positional
/// text: a driver that infers a parameter type from its first cast binds
/// them as `bigint`.
#[test]
fn the_send_in_statement_casts_each_parameter_to_its_declared_type() {
    let text = positional_sql(&SEND_IN).expect("the statement declares its parameters");
    assert!(text.starts_with(
        "SELECT outcome, holder_task_id, class_key, found_installation_id, stored_state, \
         stored_settled_line, stored_target_line, migration_failed_at, \
         migration_failed_version, migration_failed_sqlstate, migration_failure, \
         pg_current_xact_id_if_assigned()::text::bigint AS caller_transaction_id \
         FROM horsies_send_in($1::int4, $2::uuid, $3::uuid,"
    ));
    assert!(text.contains("$17::bigint::integer"), "{text}");
    assert!(
        text.contains("$23::bigint * interval '1 microsecond'"),
        "{text}"
    );
    assert!(
        text.ends_with("$24::text, $25::text, $26::bytea)"),
        "{text}"
    );
    assert_eq!(statement().columns(), &SEND_IN_COLUMNS);
}

// ---------------------------------------------------------------------------
// The answer of each row (the outcome map)
// ---------------------------------------------------------------------------

/// A written task owes its notices at the commit of the caller's
/// transaction; a key replay wrote no task and owes none.
#[test]
fn enqueued_and_key_replayed_are_queued() {
    assert_eq!(
        answer(&row("ENQUEUED", None, None, None, None, None, None)),
        Ok(OwedAtCommit::Notices(CallerTransactionId::for_test(
            TRANSACTION
        )))
    );
    assert_eq!(
        answer(&row(
            "KEY_REPLAYED",
            Some(HOLDER),
            None,
            None,
            None,
            None,
            None
        )),
        Ok(OwedAtCommit::Nothing)
    );
}

/// An ENQUEUED row with no transaction id is a defect: the statement wrote
/// the task, so the transaction has an id. A key replay needs none.
#[test]
fn an_enqueued_row_with_no_transaction_id_is_refused() {
    let no_id = || StatementValue::Null(CallerType::Int8);
    assert!(row_refused(&answer(&row_in(
        no_id(),
        "ENQUEUED",
        None,
        None,
        None,
        None,
        None,
        None
    ))));
    assert_eq!(
        answer(&row_in(
            no_id(),
            "KEY_REPLAYED",
            Some(HOLDER),
            None,
            None,
            None,
            None,
            None
        )),
        Ok(OwedAtCommit::Nothing)
    );
    assert!(row_refused(&answer(&row_in(
        StatementValue::Text("7001".to_owned()),
        "ENQUEUED",
        None,
        None,
        None,
        None,
        None,
        None
    ))));
}

#[test]
fn a_key_conflict_is_refused_with_its_holder() {
    assert_eq!(
        answer(&row(
            "REFUSED_KEY_CONFLICT",
            Some(HOLDER),
            None,
            None,
            None,
            None,
            None
        )),
        Err(SendInRefusal::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: HOLDER
        }))
    );
}

#[test]
fn a_retention_class_that_is_not_registered_is_refused_with_its_key() {
    assert_eq!(
        answer(&row(
            "REFUSED_RETENTION_CLASS_NOT_REGISTERED",
            None,
            Some("standard_7d"),
            None,
            None,
            None,
            None
        )),
        Err(SendInRefusal::Refused(
            TaskSendRefused::RetentionClassNotRegistered {
                class_key: "standard_7d".to_owned()
            }
        ))
    );
}

#[test]
fn each_line_answer_carries_the_stored_line() {
    assert_eq!(
        answer(&row(
            "RELEASE_LINE_NEWER",
            None,
            None,
            None,
            Some("SETTLED"),
            Some(RELEASE_LINE.as_sql() + 1),
            None
        )),
        Err(SendInRefusal::ReleaseLineNewer {
            stored: LineStage::Settled {
                line: line_after_build()
            }
        })
    );
    assert_eq!(
        answer(&row(
            "RELEASE_LINE_SUPERSEDED",
            None,
            None,
            None,
            Some("MIGRATING"),
            Some(RELEASE_LINE.as_sql()),
            Some(RELEASE_LINE.as_sql() + 1)
        )),
        Err(SendInRefusal::ReleaseLineSuperseded {
            to_line: line_after_build()
        })
    );
    assert_eq!(
        answer(&row(
            "RELEASE_LINE_NOT_YET_ADVANCED",
            None,
            None,
            None,
            Some("MIGRATING"),
            Some(RELEASE_LINE.as_sql() - 1),
            Some(RELEASE_LINE.as_sql())
        )),
        Err(SendInRefusal::ReleaseLineNotYetAdvanced {
            stored: LineStage::Migrating {
                from: line_before_build(),
                to: RELEASE_LINE
            }
        })
    );
    assert_eq!(
        answer(&row(
            "RELEASE_LINE_NOT_YET_ADVANCED",
            None,
            None,
            None,
            None,
            None,
            None
        )),
        Err(SendInRefusal::ReleaseLineNotYetAdvanced {
            stored: LineStage::NotSettled
        })
    );
}

/// `RELEASE_LINE_NEWER` whose stage is not at a line above this build's
/// line (settled at this build's line, or an advance that migrates away from
/// it) contradicts its outcome: the row is refused, never a newer line with
/// facts that name this build's own line.
#[test]
fn a_newer_line_answer_whose_stage_is_not_above_this_build_is_row_refused() {
    let own = RELEASE_LINE.as_sql();
    for (state, target) in [("SETTLED", None), ("MIGRATING", Some(own + 1))] {
        let refused = answer(&row(
            "RELEASE_LINE_NEWER",
            None,
            None,
            None,
            Some(state),
            Some(own),
            target,
        ));
        assert!(row_refused(&refused), "{state}: {refused:?}");
    }
}

/// `RELEASE_LINE_NOT_YET_ADVANCED` at the advance from the line below this
/// build's line to this build's line, with the failure columns of a recorded
/// failed migration, is the recorded failure with the lines of the advance
/// and of this build.
#[test]
fn a_not_yet_advanced_answer_with_a_recorded_failure_is_the_recorded_failure() {
    let refused = answer(&row_with_failure(
        "RELEASE_LINE_NOT_YET_ADVANCED",
        None,
        None,
        None,
        (
            Some("MIGRATING"),
            Some(RELEASE_LINE.as_sql() - 1),
            Some(RELEASE_LINE.as_sql()),
        ),
        recorded_failure(),
    ));
    match refused {
        Err(SendInRefusal::ReleaseLineMigrationFailed { failed }) => {
            assert_eq!(failed.from, line_before_build());
            assert_eq!(failed.to, RELEASE_LINE);
            assert_eq!(failed.own_line, RELEASE_LINE);
            assert_eq!(failed.version, 1024);
            assert_eq!(failed.sqlstate.as_str(), "23505");
            assert_eq!(failed.failure, "a test refusal");
        }
        other => panic!("expected the recorded failure, got {other:?}"),
    }
}

/// `RELEASE_LINE_NOT_YET_ADVANCED` whose stage is not a line below this
/// build's line, or an advance from one, contradicts its outcome: the row is
/// refused, as `RELEASE_LINE_NEWER` is for a stage that is not above it.
#[test]
fn a_not_yet_advanced_answer_whose_stage_is_not_below_this_build_is_row_refused() {
    let own = RELEASE_LINE.as_sql();
    let stages = [
        (Some("SETTLED"), Some(own), None),
        (Some("SETTLED"), Some(own + 1), None),
        (Some("MIGRATING"), Some(own), Some(own + 1)),
        (Some("ADVANCE_REQUESTED"), Some(own - 1), Some(own)),
    ];
    for stage in stages {
        let refused = answer(&row_with_failure(
            "RELEASE_LINE_NOT_YET_ADVANCED",
            None,
            None,
            None,
            stage,
            no_failure(),
        ));
        assert!(row_refused(&refused), "{stage:?}: {refused:?}");
    }
}

/// A recorded failure on another outcome, at a stage that is not an advance
/// from a line below this build's line, or recorded in part, is outside the
/// function's contract.
#[test]
fn a_recorded_failure_outside_its_outcome_and_stage_is_row_refused() {
    let own = RELEASE_LINE.as_sql();
    let mut partial = recorded_failure();
    partial[3] = StatementValue::Null(CallerType::Text);
    let cases = [
        row_with_failure(
            "RELEASE_LINE_NOT_YET_ADVANCED",
            None,
            None,
            None,
            (Some("SETTLED"), Some(own - 1), None),
            recorded_failure(),
        ),
        row_with_failure(
            "RELEASE_LINE_NOT_YET_ADVANCED",
            None,
            None,
            None,
            (Some("MIGRATING"), Some(own - 1), Some(own)),
            partial,
        ),
        row_with_failure(
            "RELEASE_LINE_NEWER",
            None,
            None,
            None,
            (Some("SETTLED"), Some(own + 1), None),
            recorded_failure(),
        ),
        row_with_failure(
            "ENQUEUED",
            None,
            None,
            None,
            (None, None, None),
            recorded_failure(),
        ),
    ];
    for (index, case) in cases.iter().enumerate() {
        assert!(row_refused(&answer(case)), "case {index}: {case:?}");
    }
}

#[test]
fn another_installation_names_the_found_id_or_no_row() {
    assert_eq!(
        answer(&row(
            "OTHER_INSTALLATION",
            None,
            None,
            Some(OTHER),
            None,
            None,
            None
        )),
        Err(SendInRefusal::OtherInstallation {
            expected: INSTALLATION,
            found: FoundInstallation::Recorded(InstallationId::from_uuid(OTHER)),
        })
    );
    assert_eq!(
        answer(&row(
            "OTHER_INSTALLATION",
            None,
            None,
            None,
            None,
            None,
            None
        )),
        Err(SendInRefusal::OtherInstallation {
            expected: INSTALLATION,
            found: FoundInstallation::NotRecorded,
        })
    );
}

/// Every row outside the function's contract is `RowRefused`: an unknown
/// outcome, a column that its outcome does not set, a missing column that
/// it sets, a found id equal to the sent one, a broken stored line, and a
/// row that does not fit the columns.
#[test]
fn a_row_outside_the_contract_is_refused() {
    let cases = [
        row("INSERTED", None, None, None, None, None, None),
        row("enqueued", None, None, None, None, None, None),
        row("ENQUEUED", Some(HOLDER), None, None, None, None, None),
        row("ENQUEUED", None, None, None, Some("SETTLED"), Some(2), None),
        row("KEY_REPLAYED", None, None, None, None, None, None),
        row("REFUSED_KEY_CONFLICT", None, None, None, None, None, None),
        row(
            "REFUSED_KEY_CONFLICT",
            Some(HOLDER),
            Some("forever"),
            None,
            None,
            None,
            None,
        ),
        row(
            "REFUSED_RETENTION_CLASS_NOT_REGISTERED",
            None,
            None,
            None,
            None,
            None,
            None,
        ),
        row(
            "RELEASE_LINE_NEWER",
            Some(HOLDER),
            None,
            None,
            Some("SETTLED"),
            Some(3),
            None,
        ),
        row(
            "RELEASE_LINE_NEWER",
            None,
            None,
            None,
            Some("SETTLED"),
            None,
            None,
        ),
        row(
            "RELEASE_LINE_NEWER",
            None,
            None,
            None,
            Some("UNKNOWN"),
            Some(3),
            None,
        ),
        row(
            "OTHER_INSTALLATION",
            None,
            None,
            Some(INSTALLATION.as_uuid()),
            None,
            None,
            None,
        ),
        row(
            "OTHER_INSTALLATION",
            None,
            None,
            Some(OTHER),
            Some("SETTLED"),
            Some(2),
            None,
        ),
        CallerRow::new(vec![StatementValue::Text("ENQUEUED".to_owned())]),
        CallerRow::new(vec![
            StatementValue::Int4(1),
            StatementValue::Null(CallerType::Uuid),
            StatementValue::Null(CallerType::Text),
            StatementValue::Null(CallerType::Uuid),
            StatementValue::Null(CallerType::Text),
            StatementValue::Null(CallerType::Int4),
            StatementValue::Null(CallerType::Int4),
            StatementValue::Null(CallerType::Timestamptz),
            StatementValue::Null(CallerType::Int8),
            StatementValue::Null(CallerType::Text),
            StatementValue::Null(CallerType::Text),
            StatementValue::Int8(TRANSACTION),
        ]),
        CallerRow::new(vec![
            StatementValue::Null(CallerType::Text),
            StatementValue::Null(CallerType::Uuid),
            StatementValue::Null(CallerType::Text),
            StatementValue::Null(CallerType::Uuid),
            StatementValue::Null(CallerType::Text),
            StatementValue::Null(CallerType::Int4),
            StatementValue::Null(CallerType::Int4),
            StatementValue::Null(CallerType::Timestamptz),
            StatementValue::Null(CallerType::Int8),
            StatementValue::Null(CallerType::Text),
            StatementValue::Null(CallerType::Text),
            StatementValue::Int8(TRANSACTION),
        ]),
    ];
    for (index, case) in cases.iter().enumerate() {
        assert!(row_refused(&answer(case)), "case {index}: {case:?}");
    }
}

/// Each answer of the row becomes its send error on the named database.
#[test]
fn each_refusal_becomes_its_send_error() {
    let error: TaskSendInError<std::io::Error> = SendInRefusal::ReleaseLineNewer {
        stored: LineStage::Settled { line: line(9) },
    }
    .into_error(database(), command_id());
    assert!(matches!(
        error,
        TaskSendInError::ReleaseLineNewer {
            own_line: own,
            seen: LineAdvanceSeen::FenceAnswered,
            ..
        } if own == RELEASE_LINE
    ));
    let error: TaskSendInError<std::io::Error> =
        SendInRefusal::ReleaseLineSuperseded { to_line: line(9) }
            .into_error(database(), command_id());
    assert!(matches!(
        error,
        TaskSendInError::ReleaseLineSuperseded {
            own_line: own,
            to_line,
            seen: LineAdvanceSeen::FenceAnswered,
        } if own == RELEASE_LINE && to_line == line(9)
    ));
    let error: TaskSendInError<std::io::Error> = SendInRefusal::OtherInstallation {
        expected: INSTALLATION,
        found: FoundInstallation::NotRecorded,
    }
    .into_error(database(), command_id());
    assert!(matches!(
        error,
        TaskSendInError::TransactionOnOtherDatabase { ref database, .. } if database.as_str() == "core"
    ));
    let id = command_id();
    let error: TaskSendInError<std::io::Error> =
        SendInRefusal::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: HOLDER,
        })
        .into_error(database(), id);
    assert!(matches!(
        error,
        TaskSendInError::Refused {
            command_id,
            refusal: TaskSendRefused::KeyConflict { holder_task_id },
        } if command_id == id && holder_task_id == HOLDER
    ));
}

/// A refusal keeps its command id through the map to a client's typed id;
/// every other error moves unchanged.
#[test]
fn a_refusal_keeps_its_command_id_through_the_typed_map() {
    let id = command_id();
    let refused: TaskSendInError<std::io::Error> = TaskSendInError::Refused {
        command_id: id,
        refusal: TaskSendRefused::RetentionClassNotRegistered {
            class_key: "standard_9d".to_owned(),
        },
    };
    let typed: TaskSendInError<std::io::Error, Uuid> = refused.map_command_id(CommandId::as_uuid);
    assert!(matches!(
        typed,
        TaskSendInError::Refused { command_id, .. } if command_id == id.as_uuid()
    ));
    let suppressed: TaskSendInError<std::io::Error> = TaskSendInError::Suppressed;
    assert!(matches!(
        suppressed.map_command_id(CommandId::as_uuid),
        TaskSendInError::<std::io::Error, Uuid>::Suppressed
    ));
}

// ---------------------------------------------------------------------------
// Driver errors
// ---------------------------------------------------------------------------

fn state(code: &str) -> SqlStateOf {
    SqlStateOf::Database(SqlStateCode::parse(code).expect("a SQLSTATE"))
}

#[test]
fn a_missing_function_or_table_is_a_missing_schema_object_and_the_rest_is_a_statement_failure() {
    for code in ["42883", "42P01"] {
        assert_eq!(
            classify_send_in_failure(state(code)),
            SendInFailure::MissingSchemaObject {
                sql_state: SqlStateCode::parse(code).unwrap()
            }
        );
    }
    for sql_state in [
        state("40001"),
        state("23505"),
        state("HR001"),
        SqlStateOf::DatabaseCodeAbsent,
        SqlStateOf::DatabaseCodeMalformed,
        SqlStateOf::ConnectionLost,
        SqlStateOf::NotADatabaseError,
    ] {
        assert_eq!(
            classify_send_in_failure(sql_state),
            SendInFailure::Statement { sql_state }
        );
    }
}

#[test]
fn admin_shutdown_retries_the_whole_transaction() {
    assert_eq!(
        statement_retry(state("57P01")),
        SendInRetry::WholeTransaction
    );
}

#[test]
fn crash_shutdown_retries_the_whole_transaction() {
    assert_eq!(
        statement_retry(state("57P02")),
        SendInRetry::WholeTransaction
    );
}

#[test]
fn cannot_connect_now_retries_the_whole_transaction() {
    assert_eq!(
        statement_retry(state("57P03")),
        SendInRetry::WholeTransaction
    );
}

/// A server that takes no writes during a failover (`25006`), a session
/// ended for an idle transaction (`25P03`) and a failed storage (`58030`)
/// retry the whole transaction, as in every catalog; the other codes of
/// their classes follow the driver.
#[test]
fn a_server_state_answer_retries_the_whole_transaction() {
    for code in ["25006", "25P03", "58030"] {
        assert_eq!(
            statement_retry(state(code)),
            SendInRetry::WholeTransaction,
            "{code}"
        );
    }
    for code in ["25001", "58000"] {
        assert_eq!(
            statement_retry(state(code)),
            SendInRetry::DriverRule,
            "{code}"
        );
    }
}

/// A refusal for a missing history leaf (`55H01`): the send can succeed
/// once the next coverage pass of a worker clears the cause, so it is
/// `WhenCauseClears`, not a retry of the whole transaction at once. It is a
/// statement failure, not a missing schema object (`42P01`).
#[test]
fn a_missing_history_leaf_retries_when_the_cause_clears() {
    assert_eq!(
        statement_retry(state("55H01")),
        SendInRetry::WhenCauseClears
    );
    assert_eq!(
        classify_send_in_failure(state("55H01")),
        SendInFailure::Statement {
            sql_state: state("55H01")
        }
    );
    // The other states of class 55 keep the driver rule.
    assert_eq!(statement_retry(state("55P03")), SendInRetry::DriverRule);
}

#[test]
fn query_canceled_keeps_the_driver_rule() {
    assert_eq!(statement_retry(state("57014")), SendInRetry::DriverRule);
}

#[test]
fn classes_40_and_08_retry_the_whole_transaction_and_the_rest_follow_the_driver() {
    for code in ["40001", "40P01", "08006"] {
        assert_eq!(
            statement_retry(state(code)),
            SendInRetry::WholeTransaction,
            "{code}"
        );
    }
    // A lost connection with no SQLSTATE has the rule of class 08.
    assert_eq!(
        statement_retry(SqlStateOf::ConnectionLost),
        SendInRetry::WholeTransaction
    );
    for sql_state in [
        state("23505"),
        state("57014"),
        SqlStateOf::DatabaseCodeAbsent,
        SqlStateOf::DatabaseCodeMalformed,
        SqlStateOf::NotADatabaseError,
    ] {
        assert_eq!(statement_retry(sql_state), SendInRetry::DriverRule);
    }
}

// ---------------------------------------------------------------------------
// The state after each error, and its retry rule
// ---------------------------------------------------------------------------

/// Each variant of the catalog, with its caller transaction after it and its
/// retry rule (the table of the contract).
#[test]
fn each_error_states_the_transaction_after_it_and_its_retry_rule() {
    use CallerTransactionAfter::UsableNothingWritten;
    use CallerTransactionAfter::{Aborted, MayHaveWritten, Unchanged, UsableAnswerWritten};
    let stage = LineStage::Settled { line: line(9) };
    let cases: Vec<(
        TaskSendInError<std::io::Error>,
        CallerTransactionAfter,
        SendInRetry,
    )> = vec![
        (TaskSendInError::Suppressed, Unchanged, SendInRetry::Never),
        (
            TaskSendInError::AsyncContext,
            Unchanged,
            SendInRetry::UseAsyncForm,
        ),
        (
            TaskSendInError::ValidationFailed {
                message: "m".to_owned(),
                cause: BrokerRefusalCause::Check,
            },
            Unchanged,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::PayloadTooLarge {
                size_bytes: 2,
                limit_bytes: 1,
            },
            Unchanged,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::AppDatabaseNotDeclared(AppDatabaseNotDeclared {
                database: "x".to_owned(),
                declared: vec![],
            }),
            Unchanged,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::TransactionNotUsable {
                database: database(),
                reason: TransactionNotUsableReason::Autocommit,
            },
            Unchanged,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::HandleConnectFailed(SendInHandleError::Connect(
                BrokerError::ConnectionFailed("connection refused".to_owned()),
            )),
            Unchanged,
            SendInRetry::WhenCauseClears,
        ),
        (
            TaskSendInError::HandleConnectFailed(SendInHandleError::Connect(
                BrokerError::InvalidStatus("a refused connect".to_owned()),
            )),
            Unchanged,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::HandleConnectFailed(SendInHandleError::NoInstallationTable),
            Unchanged,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::HandleConnectFailed(SendInHandleError::InstallationRead(
                InstallationQueryFailure::Statement(StatementFailure::NotSent {
                    statement: "read_installation",
                    cause: crate::db::NotSentCause::ConnectionClosed,
                }),
            )),
            Unchanged,
            SendInRetry::WhenCauseClears,
        ),
        (
            TaskSendInError::HandleConnectFailed(SendInHandleError::SchemaInstall(
                BrokerError::ConnectionFailed("connection refused".to_owned()),
            )),
            Unchanged,
            SendInRetry::WhenCauseClears,
        ),
        (
            TaskSendInError::HandleConnectFailed(SendInHandleError::SchemaInstall(
                BrokerError::InvalidStatus("a refused install".to_owned()),
            )),
            Unchanged,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::ReleaseLineNewer {
                stored: stage,
                own_line: RELEASE_LINE,
                seen: LineAdvanceSeen::FenceAnswered,
            },
            UsableNothingWritten,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::ReleaseLineNewer {
                stored: stage,
                own_line: RELEASE_LINE,
                seen: LineAdvanceSeen::MissingFunction {
                    sql_state: SqlStateCode::parse("42883").unwrap(),
                },
            },
            Aborted,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::ReleaseLineSuperseded {
                own_line: RELEASE_LINE,
                to_line: line_after_build(),
                seen: LineAdvanceSeen::FenceAnswered,
            },
            UsableNothingWritten,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::ReleaseLineSuperseded {
                own_line: RELEASE_LINE,
                to_line: line_after_build(),
                seen: LineAdvanceSeen::MissingFunction {
                    sql_state: SqlStateCode::parse("42883").unwrap(),
                },
            },
            Aborted,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::ReleaseLineNotYetAdvanced {
                stored: LineStage::NotSettled,
                own_line: RELEASE_LINE,
            },
            UsableNothingWritten,
            SendInRetry::AfterLineSettles,
        ),
        (
            TaskSendInError::TransactionOnOtherDatabase {
                database: database(),
                expected: INSTALLATION,
                found: FoundInstallation::NotRecorded,
            },
            UsableNothingWritten,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::Refused {
                command_id: command_id(),
                refusal: TaskSendRefused::KeyConflict {
                    holder_task_id: HOLDER,
                },
            },
            UsableAnswerWritten,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::Refused {
                command_id: command_id(),
                refusal: TaskSendRefused::RetentionClassNotRegistered {
                    class_key: "standard_9d".to_owned(),
                },
            },
            UsableNothingWritten,
            SendInRetry::InNewTransaction,
        ),
        (
            TaskSendInError::HorsiesSchemaMissing {
                database: database(),
                sql_state: SqlStateCode::parse("42883").unwrap(),
            },
            Aborted,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::ReleaseLineNotRead {
                database: database(),
                sql_state: SqlStateCode::parse("42883").unwrap(),
                cause: LineReadFailure::ReadFailed(StatementFailure::NotSent {
                    statement: "release_line_stage",
                    cause: crate::db::NotSentCause::ConnectionClosed,
                }),
            },
            Aborted,
            SendInRetry::WhenCauseClears,
        ),
        (
            TaskSendInError::ReleaseLineNotRead {
                database: database(),
                sql_state: SqlStateCode::parse("42P01").unwrap(),
                cause: LineReadFailure::LineUnreadable {
                    detail: "an unknown state".to_owned(),
                },
            },
            Aborted,
            SendInRetry::Never,
        ),
        (
            TaskSendInError::StatementFailed {
                database: database(),
                sql_state: state("40001"),
                driver_error: std::io::Error::other("serialization failure"),
            },
            Aborted,
            SendInRetry::WholeTransaction,
        ),
        (
            TaskSendInError::StatementFailed {
                database: database(),
                sql_state: state("23505"),
                driver_error: std::io::Error::other("unique violation"),
            },
            Aborted,
            SendInRetry::DriverRule,
        ),
        (
            TaskSendInError::StatementFailed {
                database: database(),
                sql_state: SqlStateOf::ConnectionLost,
                driver_error: std::io::Error::other("the connection is closed"),
            },
            Aborted,
            SendInRetry::WholeTransaction,
        ),
        (
            TaskSendInError::RowRefused {
                database: database(),
                detail: "d".to_owned(),
            },
            MayHaveWritten,
            SendInRetry::Never,
        ),
    ];
    for (error, after, retry) in cases {
        assert_eq!(error.transaction_after(), after, "{error}");
        assert_eq!(error.retry(), retry, "{error}");
        assert_eq!(code_name(&error), variant_name(&error), "{error}");
    }
}

/// The member name of the code of `error`; `SendSuppressed` reads as the
/// variant `Suppressed`, as the plain send's code of the same failure.
fn code_name<E: std::fmt::Debug>(error: &TaskSendInError<E>) -> String {
    match error.code() {
        TaskSendInErrorCode::SendSuppressed => "Suppressed".to_owned(),
        code => format!("{code:?}"),
    }
}

/// The variant name of `error`: its Debug text up to the first field.
fn variant_name<E: std::fmt::Debug>(error: &TaskSendInError<E>) -> String {
    format!("{error:?}")
        .split([' ', '(', '{'])
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// A read error has the code of its class, and its retry rule follows its
/// cause: a cause that may clear is `WhenCauseClears`, any other `Never`.
#[test]
fn each_read_error_has_its_code_and_its_retry_rule() {
    let refused_connect = CommandReadError::HandleConnectFailed(CommandReadHandleError::Open(
        BrokerError::ConnectionFailed("refused".to_owned()),
    ));
    let closed_read = CommandReadError::ReadFailed(StatementFailure::NotSent {
        statement: "command_result",
        cause: crate::db::NotSentCause::ConnectionClosed,
    });
    let unreadable = CommandReadError::AnswerUnreadable {
        command_id: command_id(),
        detail: "d".to_owned(),
    };
    assert_eq!(
        (refused_connect.code(), refused_connect.retry()),
        (
            CommandReadErrorCode::HandleConnectFailed,
            SendInRetry::WhenCauseClears
        )
    );
    assert_eq!(
        (closed_read.code(), closed_read.retry()),
        (
            CommandReadErrorCode::ReadFailed,
            SendInRetry::WhenCauseClears
        )
    );
    assert_eq!(
        (unreadable.code(), unreadable.retry()),
        (CommandReadErrorCode::AnswerUnreadable, SendInRetry::Never)
    );
}

#[test]
fn each_transaction_reason_has_its_wire_text() {
    let texts: Vec<&str> = [
        TransactionNotUsableReason::NoOpenTransaction,
        TransactionNotUsableReason::FailedTransaction,
        TransactionNotUsableReason::Autocommit,
        TransactionNotUsableReason::AutocommitNotReadable,
        TransactionNotUsableReason::NotConnected,
        TransactionNotUsableReason::NotPostgresql,
        TransactionNotUsableReason::ResultNotText,
    ]
    .iter()
    .map(|reason| reason.as_str())
    .collect();
    assert_eq!(
        texts,
        [
            "NO_OPEN_TRANSACTION",
            "FAILED_TRANSACTION",
            "AUTOCOMMIT",
            "AUTOCOMMIT_NOT_READABLE",
            "NOT_CONNECTED",
            "NOT_POSTGRESQL",
            "RESULT_NOT_TEXT"
        ]
    );
}

// ---------------------------------------------------------------------------
// The answer of a recorded command
// ---------------------------------------------------------------------------

fn recorded_answer(kind: &str, answer: &str, subject: Option<Uuid>) -> RecordedCommand {
    RecordedCommand::Answer {
        command_kind: kind.to_owned(),
        answer: answer.to_owned(),
        subject_task_id: subject,
    }
}

#[test]
fn each_recorded_task_send_answer_is_its_command_result() {
    let id = command_id();
    assert_eq!(
        task_send_result(id, RecordedCommand::Task).unwrap(),
        CommandResult::Applied(TaskSendApplied::Enqueued {
            task_id: id.as_uuid()
        })
    );
    assert_eq!(
        task_send_result(id, RecordedCommand::NotRecorded).unwrap(),
        CommandResult::NotRecorded
    );
    assert_eq!(
        task_send_result(
            id,
            recorded_answer("TASK_SEND", "KEY_REPLAYED", Some(HOLDER))
        )
        .unwrap(),
        CommandResult::Applied(TaskSendApplied::KeyReplayed { task_id: HOLDER })
    );
    assert_eq!(
        task_send_result(
            id,
            recorded_answer("TASK_SEND", "KEY_CONFLICT", Some(HOLDER))
        )
        .unwrap(),
        CommandResult::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: HOLDER
        })
    );
}

#[test]
fn a_recorded_answer_outside_the_task_send_answers_is_unreadable() {
    let id = command_id();
    for recorded in [
        recorded_answer("TASK_RERUN", "KEY_REPLAYED", Some(HOLDER)),
        recorded_answer("TASK_SEND", "ENQUEUED", None),
        recorded_answer("TASK_SEND", "KEY_REPLAYED", None),
        recorded_answer("TASK_SEND", "KEY_CONFLICT", None),
        recorded_answer("TASK_SEND", "RETENTION_CLASS_NOT_REGISTERED", None),
    ] {
        let refused = task_send_result(id, recorded.clone()).expect_err("unreadable");
        assert!(
            matches!(refused, CommandReadError::AnswerUnreadable { command_id, .. } if command_id == id),
            "{recorded:?}"
        );
        assert_eq!(refused.transience(), Transience::Permanent);
    }
}

/// A failed open of the app's handle before the read is transient by the
/// broker's rule: a refused connection may clear, a refused setting does
/// not. Pools that cannot be opened again never clear.
#[test]
fn a_failed_connect_before_the_read_follows_the_broker_retry_rule() {
    let open = |error: BrokerError| {
        CommandReadError::HandleConnectFailed(CommandReadHandleError::Open(error)).transience()
    };
    assert_eq!(
        open(BrokerError::ConnectionFailed("refused".to_owned())),
        Transience::Transient
    );
    assert_eq!(
        open(BrokerError::InvalidStatus("refused".to_owned())),
        Transience::Permanent
    );
}
