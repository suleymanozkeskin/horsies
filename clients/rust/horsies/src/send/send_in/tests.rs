//! The send in the caller's transaction before its statement, and the
//! typed answers of a command. Every test here ends before the app's handle
//! connects: the config's address has no database, so a defect that lets a
//! send past its checks fails to connect and writes nowhere. The outcomes
//! of the statement run against PostgreSQL in
//! `tests/send_in_caller_transaction.rs`.

use std::convert::Infallible;
use std::future::Future;

use horsies_core::{CallerRow, CallerStatement, SqlStateOf};
use serde::Deserialize;

use super::*;
use crate::{
    AppConfig, AppDatabases, CallerTransactionAfter, IdempotencyKey, KeyHorizon, TaskError,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Receipt {
    order_id: u32,
}

/// Writes a field that it never reads back.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct LossyReceipt {
    order_id: u32,
    #[serde(skip_deserializing)]
    dropped: u32,
}

async fn send_receipt(receipt: Receipt) -> Result<u32, TaskError<Infallible>> {
    Ok(receipt.order_id)
}

async fn lossy_receipt(receipt: LossyReceipt) -> Result<u32, TaskError<Infallible>> {
    Ok(receipt.order_id)
}

/// A task that no app of these tests registers.
#[horsies::task("unregistered_receipt")]
async fn unregistered_receipt(order_id: u32) -> Result<u32, TaskError<Infallible>> {
    Ok(order_id)
}

/// A transaction that records each statement it is asked to run and runs
/// none: every test here expects no statement.
#[derive(Default)]
struct RecordingTransaction {
    ran: Vec<&'static str>,
}

#[derive(Debug, thiserror::Error)]
#[error("the recording transaction runs no statement")]
struct NotRun;

impl CallerTransaction for RecordingTransaction {
    type Error = NotRun;

    fn query_one(
        &mut self,
        statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerRow, NotRun>> + Send {
        self.ran.push(statement.name());
        async { Err(NotRun) }
    }

    fn sql_state(_error: &NotRun) -> SqlStateOf {
        SqlStateOf::NotADatabaseError
    }
}

/// A config whose address has no database, with the app databases
/// `databases`.
fn config_declaring(databases: AppDatabases) -> AppConfig {
    AppConfig {
        app_databases: databases,
        ..AppConfig::from_database_url(
            "postgresql://127.0.0.1:1/nothing",
            crate::OutageTolerance::none(),
            crate::TEST_KEY_HORIZON,
        )
    }
}

fn core_declared() -> AppDatabases {
    AppDatabases::new([("core", AppDatabase::same_as_horsies_database())])
        .expect("core is an app database name")
}

fn app_with(config: AppConfig) -> Horsies {
    let mut app = Horsies::new(config).unwrap();
    app.register("send_receipt", crate::async_task_fn!(send_receipt, Receipt))
        .unwrap();
    app.register(
        "lossy_receipt",
        crate::async_task_fn!(lossy_receipt, LossyReceipt),
    )
    .unwrap();
    app
}

fn function(app: &Horsies) -> TaskFunction<Receipt, u32, Infallible> {
    TaskFunction::__registered(app, "send_receipt").unwrap()
}

fn receipt() -> Receipt {
    Receipt { order_id: 7 }
}

/// Send `receipt()` in a recording transaction on `database`, with
/// `options`, and return the outcome with the statements that ran.
async fn send_in_recorded(
    function: &TaskFunction<Receipt, u32, Infallible>,
    database: &DeclaredAppDatabase,
    options: TaskSendOptions,
) -> (
    Result<
        Queued<TaskSendApplied<u32, Infallible>, TaskSendRefused>,
        TaskSendInFailure<u32, Infallible, NotRun>,
    >,
    Vec<&'static str>,
) {
    let mut caller = RecordingTransaction::default();
    let sent = function
        .send_in_with_options(
            &mut AppTransaction::new(&mut caller, database),
            options,
            receipt(),
        )
        .await;
    (sent, caller.ran)
}

/// The app resolves the names that its config declares; any other name is
/// `AppDatabaseNotDeclared` with the declared names.
#[test]
fn an_app_resolves_only_the_app_databases_that_it_declares() {
    let app = app_with(config_declaring(core_declared()));
    let core = app.app_database("core").expect("core is declared");
    assert_eq!(core.name().as_str(), "core");
    let refused = app.app_database("billing").unwrap_err();
    assert_eq!(refused.database, "billing");
    assert_eq!(
        refused
            .declared
            .iter()
            .map(AppDatabaseName::as_str)
            .collect::<Vec<_>>(),
        vec!["core"]
    );
    let none = app_with(config_declaring(AppDatabases::none()));
    assert!(none.app_database("core").unwrap_err().declared.is_empty());
}

/// The producer manifest that a worker child serves from carries the
/// app's declared set, so a task body's handle resolves the same names.
#[test]
fn the_child_parts_carry_the_app_databases_of_the_config() {
    let app = app_with(config_declaring(core_declared()));
    let parts = app.into_child_parts();
    assert_eq!(
        parts.producer_manifest.app_databases,
        core_declared().manifest()
    );
}

/// A suppressed send runs nothing in the caller's transaction and leaves
/// it as it was.
#[tokio::test]
async fn a_suppressed_send_in_runs_nothing() {
    let app = app_with(config_declaring(core_declared()));
    let core = app.app_database("core").unwrap();
    app.suppress_sends(true);
    let (sent, ran) = send_in_recorded(&function(&app), &core, TaskSendOptions::new()).await;
    let refused = sent.unwrap_err();
    assert!(
        matches!(refused, TaskSendInError::Suppressed),
        "{refused:?}"
    );
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::Unchanged
    );
    assert!(ran.is_empty());
}

/// An input that does not read back as its type is `ValidationFailed`
/// before any statement.
#[tokio::test]
async fn an_input_that_does_not_read_back_is_validation_failed_and_runs_nothing() {
    let app = app_with(config_declaring(core_declared()));
    let core = app.app_database("core").unwrap();
    let lossy: TaskFunction<LossyReceipt, u32, Infallible> =
        TaskFunction::__registered(&app, "lossy_receipt").unwrap();
    let mut caller = RecordingTransaction::default();
    let refused = lossy
        .send_in(
            &mut AppTransaction::new(&mut caller, &core),
            LossyReceipt {
                order_id: 1,
                dropped: 2,
            },
        )
        .await
        .unwrap_err();
    match &refused {
        TaskSendInError::ValidationFailed { message, .. } => {
            assert!(message.contains("LossyReceipt"), "{message}");
        }
        other => panic!("expected ValidationFailed, got {other:?}"),
    }
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::Unchanged
    );
    assert!(caller.ran.is_empty());
}

/// An input over `payload.reject_bytes` is `PayloadTooLarge` with its size
/// and the limit, before any statement.
#[tokio::test]
async fn an_input_over_its_limit_is_payload_too_large_and_runs_nothing() {
    let mut config = config_declaring(core_declared());
    config.payload.reject_bytes = Some(4);
    let app = app_with(config);
    let core = app.app_database("core").unwrap();
    let (sent, ran) = send_in_recorded(&function(&app), &core, TaskSendOptions::new()).await;
    assert!(
        matches!(
            sent,
            Err(TaskSendInError::PayloadTooLarge { limit_bytes: 4, .. })
        ),
        "{sent:?}"
    );
    assert!(ran.is_empty());
}

/// A key whose horizon is over the retention period of the send is refused
/// by the core's check of the send: `ValidationFailed`, before any
/// connect and any statement.
#[tokio::test]
async fn a_key_horizon_over_the_retention_is_validation_failed_and_runs_nothing() {
    let app = app_with(config_declaring(core_declared()));
    let core = app.app_database("core").unwrap();
    let longest =
        KeyHorizon::from_days(u64::from(crate::KEY_HORIZON_MAX_DAYS)).expect("the longest horizon");
    let key = IdempotencyKey::new("receipt-7")
        .unwrap()
        .with_horizon(longest);
    let options = TaskSendOptions::new().idempotency_key(key);
    let (sent, ran) = send_in_recorded(&function(&app), &core, options).await;
    assert!(
        matches!(sent, Err(TaskSendInError::ValidationFailed { .. })),
        "{sent:?}"
    );
    assert!(ran.is_empty());
}

/// A declared database of another app is refused by the app that sends:
/// the name is checked on the handle that sends, before any connect.
#[tokio::test]
async fn a_database_that_the_sending_app_does_not_declare_is_refused_and_runs_nothing() {
    let declaring = app_with(config_declaring(core_declared()));
    let core = declaring.app_database("core").unwrap();
    let other = app_with(config_declaring(AppDatabases::none()));
    let (sent, ran) = send_in_recorded(&function(&other), &core, TaskSendOptions::new()).await;
    match sent {
        Err(TaskSendInError::AppDatabaseNotDeclared(AppDatabaseNotDeclared {
            database,
            declared,
        })) => {
            assert_eq!(database, "core");
            assert!(declared.is_empty());
        }
        other => panic!("expected AppDatabaseNotDeclared, got {other:?}"),
    }
    assert!(ran.is_empty());
}

/// The generated `send_in` through an app that does not register the task
/// is `ValidationFailed` with the cause `Check`, and runs nothing in the
/// caller's transaction.
#[tokio::test]
async fn the_generated_send_in_through_an_app_without_the_task_runs_nothing() {
    let app = Horsies::new(config_declaring(core_declared())).unwrap();
    let core = app.app_database("core").unwrap();
    let mut caller = RecordingTransaction::default();
    let refused =
        unregistered_receipt::send_in(&app, &mut AppTransaction::new(&mut caller, &core), 7)
            .await
            .unwrap_err();
    match &refused {
        TaskSendInError::ValidationFailed { message, cause } => {
            assert_eq!(*cause, horsies_core::BrokerRefusalCause::Check);
            assert!(message.contains("unregistered_receipt"), "{message}");
        }
        other => panic!("expected ValidationFailed, got {other:?}"),
    }
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::Unchanged
    );
    assert!(caller.ran.is_empty());
}

/// A command id reads back from its text; a text outside the rule names
/// the rule.
#[test]
fn a_command_id_reads_back_from_its_text() {
    let app = app_with(config_declaring(core_declared()));
    let function = function(&app);
    let id = horsies_core::CommandId::mint().expect("a command id");
    let typed: CommandId<TaskSendApplied<u32, Infallible>, TaskSendRefused> = CommandId::of(id);
    let text = typed.to_string();
    assert_eq!(function.parse_command_id(&text), Ok(typed));
    assert_eq!(typed.as_uuid(), id.as_uuid());
    assert_eq!(
        function.parse_command_id("receipt-7"),
        Err(CommandIdInvalid::NotAUuid)
    );
    assert_eq!(
        function.parse_command_id(&text.to_uppercase()),
        Err(CommandIdInvalid::NotCanonical)
    );
    assert_eq!(
        function.parse_command_id(&Uuid::new_v4().to_string()),
        Err(CommandIdInvalid::NotVersion7 { version: 4 })
    );
}

fn answer(kind: &str, answer: &str, subject: Option<Uuid>) -> RecordedCommand {
    RecordedCommand::Answer {
        command_kind: kind.to_owned(),
        answer: answer.to_owned(),
        subject_task_id: subject,
    }
}

type ReceiptResult =
    Result<CommandResult<TaskSendApplied<u32, Infallible>, TaskSendRefused>, CommandReadError>;

/// Each record of a task send is its typed answer: the task row is
/// `Enqueued` with the command id's handle; an answer row is `KeyReplayed`
/// with the first task's handle, or `Refused`; no record is `NotRecorded`;
/// an answer of another kind is unreadable.
#[test]
fn each_record_of_a_task_send_is_its_typed_answer() {
    let app = app_with(config_declaring(core_declared()));
    let reads = app.reads_handle();
    let id = horsies_core::CommandId::mint().expect("a command id");
    let holder = Uuid::new_v4();
    let read = |recorded: RecordedCommand| -> ReceiptResult {
        <TaskSendApplied<u32, Infallible> as sealed::Sealed<TaskSendRefused>>::of_recorded(
            id, recorded, &reads,
        )
    };
    match read(RecordedCommand::Task) {
        Ok(CommandResult::Applied(TaskSendApplied::Enqueued(handle))) => {
            assert_eq!(handle.task_id(), id.as_uuid());
        }
        other => panic!("expected Enqueued, got {other:?}"),
    }
    match read(answer("TASK_SEND", "KEY_REPLAYED", Some(holder))) {
        Ok(CommandResult::Applied(TaskSendApplied::KeyReplayed(handle))) => {
            assert_eq!(handle.task_id(), holder);
        }
        other => panic!("expected KeyReplayed, got {other:?}"),
    }
    assert!(matches!(
        read(answer("TASK_SEND", "KEY_CONFLICT", Some(holder))),
        Ok(CommandResult::Refused(TaskSendRefused::KeyConflict { holder_task_id }))
            if holder_task_id == holder
    ));
    assert!(matches!(
        read(RecordedCommand::NotRecorded),
        Ok(CommandResult::NotRecorded)
    ));
    assert!(matches!(
        read(answer("TASK_RERUN", "KEY_REPLAYED", Some(holder))),
        Err(CommandReadError::AnswerUnreadable { command_id, .. }) if command_id == id
    ));
}

/// The location value of a config entry is the one location of this
/// build.
#[test]
fn the_one_location_is_the_horsies_database() {
    assert_eq!(
        AppDatabaseLocation::from(AppDatabase::same_as_horsies_database()),
        AppDatabaseLocation::SameAsHorsiesDatabase
    );
}
