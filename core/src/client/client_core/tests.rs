//! The handle of a client against PostgreSQL: the lazy connect (one attempt
//! for every waiting call, no kept failure, a bound of the call itself), the
//! schema refusals of an app, close in each stage, the guards, the turned-off
//! sends and starts, and the notice handlers.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::join_all;
use futures::FutureExt;

use super::*;
use crate::client::SchedulerSettings;
use crate::client::{
    CallGiveUp, ClientConfig, ClientConfigData, ConnectInputs, Connected, HostLoopOnThread,
    LogFormat, MetricsEndpoint, OtlpEndpoint, SendsAndStarts, TelemetrySettings, WorkerChoice,
};
use perennial_core_durable::host::{with_host_callback_mark, AppCode, AppCodeParts, WorkflowCode};
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::config::app_databases::AppDatabases;
use perennial_core_model::core::declarations::ClusterSettingsDeclaration;
use perennial_core_model::core::declarations::{AppCodec, AppDefinitions};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{Failure, RefusalCode, RefusalKind, SubjectTarget};
use perennial_core_operations::client_calls::calls::app_call::{BuildOfCall, OperationSource};
use perennial_core_operations::operations::operation::EarlierCall;
use perennial_core_operations::operations::wire::operation::DefaultsFrom;
use perennial_core_operations::operations::{
    CallCopy, CallMode, CallOrigin, LostReplyRepair, OperationFuture,
};
use perennial_core_store::broker::migrations::expected_schema_version;
use perennial_core_store::broker::migrations::install_lock_key;
use perennial_core_store::broker::PoolProfile;
use perennial_core_store::history::rerun::caller::OwedAtCommit;
use perennial_core_store::history::rerun::{CallerCommit, CallerResult, CallerStatement};
use perennial_core_store::test_support::TestDatabase;

/// The refusals that the test operations may answer: the refusals of a
/// connect, and the refusal of turned-off sends and starts.
const CONNECT_REFUSALS: &[RefusalCode] = &[
    RefusalCode::DatabaseSchemaObjectMissing,
    RefusalCode::DatabaseOfOtherClientFamily,
    RefusalCode::DatabaseSchemaNewerThanClient,
    RefusalCode::DatabaseLockWaitTimedOut,
    RefusalCode::DatabasePoolWaitTimedOut,
    RefusalCode::DatabaseUnreachable,
    RefusalCode::SendsAndStartsTurnedOff,
];

/// The most connections of a client of [`small_config`]: its pool.
const SMALL_POOL: i64 = 4;

pub(crate) fn small_config(url: &str) -> PostgresConfig {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = 4;
    config.max_overflow = 0;
    config.pool_timeout = perennial_core_model::manifest::WholeMicroseconds::from_secs(5);
    config
}

pub(crate) fn empty_definitions() -> AppDefinitions {
    AppDefinitions {
        queues: Vec::new(),
        retention_classes: Vec::new(),
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks: Vec::new(),
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    8_388_608,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 1,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

pub(crate) fn app_code() -> AppCode {
    AppCode::new(AppCodeParts {
        tasks: perennial_core_model::core::TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows: WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

pub(crate) fn checked_on(
    config: PostgresConfig,
    sends: SendsAndStarts,
    worker: CheckedWorker,
) -> CheckedClient {
    checked_with_definitions(config, sends, worker, empty_definitions())
}

/// The checked inputs of a client that registers `definitions`.
pub(crate) fn checked_with_definitions(
    config: PostgresConfig,
    sends: SendsAndStarts,
    worker: CheckedWorker,
    definitions: AppDefinitions,
) -> CheckedClient {
    checked_giving_up_after(
        config,
        sends,
        worker,
        definitions,
        crate::client::GiveUpAfter::default(),
    )
}

/// The checked inputs of a client with the bound `give_up_after`.
pub(crate) fn checked_giving_up_after(
    config: PostgresConfig,
    sends: SendsAndStarts,
    worker: CheckedWorker,
    definitions: AppDefinitions,
    give_up_after: crate::client::GiveUpAfter,
) -> CheckedClient {
    checked_with_telemetry(
        config,
        sends,
        worker,
        definitions,
        give_up_after,
        OtlpEndpoint::Off,
    )
}

fn checked_with_telemetry(
    config: PostgresConfig,
    sends: SendsAndStarts,
    worker: CheckedWorker,
    definitions: AppDefinitions,
    give_up_after: crate::client::GiveUpAfter,
    otlp_trace: OtlpEndpoint,
) -> CheckedClient {
    let data = ClientConfigData {
        database: crate::client::DatabaseSettings::with_defaults(
            perennial_core_model::manifest::core_database_url(&config.database_url),
        ),
        app_databases: BTreeMap::new(),
        // The check builds the worker of the settings; this test helper
        // gives the checked worker itself.
        worker: WorkerChoice::NoWorker,
        scheduler: SchedulerSettings::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace,
        },
        codec: AppCodec::PlainValues,
        sends_and_starts: sends,
        process_exit: perennial_core_model::process_exit::ProcessExit::default(),
        give_up_after,
        sites: crate::client::ConfigSites::not_captured(),
    };
    let connect = ConnectInputs::parse_config(config, PoolProfile::Producer)
        .expect("the settings of the test parse");
    CheckedClient::for_test(
        ClientFamily::Rust,
        ClientConfig::of_checked(data, connect, AppDatabases::none().manifest(), worker),
        definitions,
        app_code(),
    )
}

/// The test installs a span sink, which is one for the whole process, so it runs in its own.
mod span_sink_tests {
    use super::*;
    use perennial_core_db::db_test_support::own_process::OwnProcess;

    const OWN_PROCESS: OwnProcess =
        OwnProcess::of_module("client::client_core::tests::span_sink_tests", "sc_");

    #[test]
    fn the_test_with_a_span_sink_runs_in_a_process_of_its_own() {
        OWN_PROCESS.run_module();
    }

    #[tokio::test]
    async fn creating_a_client_with_a_trace_endpoint_installs_the_span_sink() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let _captured = perennial_core_telemetry::telemetry::hierarchy::capture_into();
        assert_eq!(
            perennial_core_telemetry::telemetry::hierarchy::installed_endpoint(),
            None
        );
        let endpoint =
            crate::client::OtlpEndpointText::new("http://127.0.0.1:1/v1/traces".to_owned())
                .expect("an endpoint");
        let client = ClientCore::create(checked_with_telemetry(
            small_config("postgresql://postgres@127.0.0.1:1/postgres"),
            SendsAndStarts::Allowed,
            CheckedWorker::NoWorker,
            empty_definitions(),
            crate::client::GiveUpAfter::default(),
            OtlpEndpoint::Endpoint(endpoint.clone()),
        ));
        assert_eq!(
            perennial_core_telemetry::telemetry::hierarchy::installed_endpoint().as_deref(),
            Some(endpoint.as_str())
        );
        let _closed = client.close().await;
    }
}

fn client_on(url: &str) -> ClientCore {
    ClientCore::create(checked_on(
        small_config(url),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ))
}

// ---- Test operations ----

macro_rules! probe_operation {
    ($name:ident, $call:expr) => {
        /// A call that answers the address of the connection that it ran on.
        #[derive(Clone)]
        struct $name;

        impl perennial_core_model::core::operation_form::sealed::Sealed for $name {}

        impl CoreOperation for $name {
            const CALL: CallName = $call;
            const REFUSALS: &'static [RefusalCode] = CONNECT_REFUSALS;
            type Answer = usize;

            fn target(&self) -> SubjectTarget {
                SubjectTarget::NoTarget
            }

            fn lost_reply(&self) -> LostReplyRepair {
                LostReplyRepair::ReadOnly
            }

            fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, usize> {
                let address = std::ptr::from_ref(on) as usize;
                Box::pin(async move { Ok(address) })
            }
        }
    };
}

probe_operation!(ProbeWait, CallName::Wait);
probe_operation!(ProbeSend, CallName::Send);
probe_operation!(ProbeSendBatch, CallName::SendBatch);
probe_operation!(ProbeStart, CallName::Start);
probe_operation!(ProbeStartBatch, CallName::StartBatch);
probe_operation!(ProbeSignalOrStart, CallName::SignalOrStart);
probe_operation!(ProbeRerun, CallName::Rerun);

/// A call that takes a connection of the pool for a statement, as every call of
/// an app does.
#[derive(Clone)]
struct ProbeStatement;

impl perennial_core_model::core::operation_form::sealed::Sealed for ProbeStatement {}

impl CoreOperation for ProbeStatement {
    const CALL: CallName = CallName::Wait;
    const REFUSALS: &'static [RefusalCode] = CONNECT_REFUSALS;
    type Answer = ();

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, ()> {
        Box::pin(async move {
            let pools = on.open_pools().expect("the pools of the client are open");
            let _connection = pools
                .main()
                .checkout(perennial_core_db::db::CheckoutClass::Batch)
                .await
                .expect("the schema check of the call met the full pool first");
            Ok(())
        })
    }
}

macro_rules! probe_caller_operation {
    ($name:ident, $call:expr) => {
        /// A call in the caller's transaction that answers nothing.
        struct $name;

        impl perennial_core_model::core::operation_form::sealed::Sealed for $name {}

        impl CallerOperation for $name {
            const CALL: CallName = $call;
            const REFUSALS: &'static [RefusalCode] = CONNECT_REFUSALS;
            type Answer = ();

            fn target(&self) -> SubjectTarget {
                SubjectTarget::NoTarget
            }

            fn is_outbox_call(&self) -> bool {
                false
            }

            fn apply<'a, T: CallerTransaction>(
                self,
                _on: &'a Connected,
                _caller: &'a mut T,
            ) -> OperationFuture<'a, CallerCommit<()>> {
                Box::pin(async move { Ok(CallerCommit::new((), OwedAtCommit::Nothing)) })
            }
        }
    };
}

probe_caller_operation!(CallerSend, CallName::Send);
probe_caller_operation!(CallerSendBatch, CallName::SendBatch);
probe_caller_operation!(CallerStart, CallName::Start);
probe_caller_operation!(CallerStartBatch, CallName::StartBatch);
probe_caller_operation!(CallerSignalOrStart, CallName::SignalOrStart);
probe_caller_operation!(CallerRerun, CallName::Rerun);
probe_caller_operation!(CallerWait, CallName::Wait);

/// A caller transaction that no statement reaches.
struct NoStatements;

#[derive(Debug, thiserror::Error)]
#[error("no statement runs on this transaction")]
struct NoStatementsRan;

impl CallerTransaction for NoStatements {
    type Error = NoStatementsRan;

    async fn run(&mut self, _statement: &CallerStatement) -> Result<CallerResult, NoStatementsRan> {
        Err(NoStatementsRan)
    }

    fn sql_state(_error: &NoStatementsRan) -> SqlStateOf {
        SqlStateOf::NotADatabaseError
    }
}

/// A wait that ends when `close` cancels the calls of its client, as the
/// waits of the operation families do.
#[derive(Clone)]
struct WaitsForClose;

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitsForClose {}

impl CoreOperation for WaitsForClose {
    const CALL: CallName = CallName::Wait;
    const REFUSALS: &'static [RefusalCode] = CONNECT_REFUSALS;
    type Answer = ();

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, ()> {
        Box::pin(async move {
            on.calls().cancelled().await;
            Err(Failure::Defect(PerennialDefect {
                subject: DefectSubject::Call(CallName::Wait),
                cause: DefectCause::ClientClosedDuringCall,
            }))
        })
    }
}

/// A call that writes: the close of the pools waits until it ends.
#[derive(Clone)]
struct SlowWrite {
    ended: Arc<AtomicBool>,
    lasts: Duration,
}

/// A write that ends within the bound of a close.
const SHORT_WRITE: Duration = Duration::from_millis(400);

impl perennial_core_model::core::operation_form::sealed::Sealed for SlowWrite {}

impl CoreOperation for SlowWrite {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = CONNECT_REFUSALS;
    type Answer = ();

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::CallAgain
    }

    fn apply<'a>(self, _on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, ()> {
        Box::pin(async move {
            tokio::time::sleep(self.lasts).await;
            self.ended.store(true, Ordering::Release);
            Ok(())
        })
    }
}

// ---- Helpers ----

/// The defect that a call raised, or `None` when it did not panic.
async fn defect_of<F, A>(call: F) -> Option<PerennialDefect>
where
    F: std::future::Future<Output = A>,
{
    match AssertUnwindSafe(call).catch_unwind().await {
        Ok(_answered) => None,
        Err(payload) => Some(perennial_core_model::refusal::defect_of_panic(
            payload,
            DefectSubject::Component(CoreComponent::ClientHandle),
        )),
    }
}

/// The server connections to the database of `database` other than the
/// connection of the test itself.
async fn other_backends(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid()",
            &[],
        )
        .await
        .expect("count the backends")
        .get(0)
}

/// A session that holds the install lock in exclusive mode until `release`.
struct InstallLockHolder {
    session: tokio_postgres::Client,
}

impl InstallLockHolder {
    async fn take(database: &TestDatabase) -> InstallLockHolder {
        let session = database.connect().await;
        session
            .query_one("SELECT pg_advisory_lock($1)", &[&install_lock_key()])
            .await
            .expect("hold the install lock");
        InstallLockHolder { session }
    }

    async fn release(self) {
        self.session
            .query_one("SELECT pg_advisory_unlock($1)", &[&install_lock_key()])
            .await
            .expect("release the install lock");
    }
}

fn is_connecting(client: &ClientCore) -> bool {
    matches!(
        &*client.calls.shared.stage.lock(),
        ClientStage::Connecting(_)
    )
}

fn is_connected(client: &ClientCore) -> bool {
    matches!(
        &*client.calls.shared.stage.lock(),
        ClientStage::Connected(_)
    )
}

fn is_not_connected(client: &ClientCore) -> bool {
    matches!(
        &*client.calls.shared.stage.lock(),
        ClientStage::NotConnected
    )
}

/// Polls `reached` every 20 ms until it holds, for at most 20 s.
async fn until(what: &str, mut reached: impl FnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(20), async {
        while !reached() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{what} within 20 s");
}

// ---- The lazy connect ----

#[tokio::test]
async fn a_first_call_connects_and_a_later_call_runs_on_the_same_connection() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());
    assert!(is_not_connected(&client));

    let first = client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("connects");
    let second = client.run(ProbeWait, CallForm::Async).await.expect("runs");

    assert_eq!(first, second);
    assert!(is_connected(&client));
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn fifty_concurrent_first_calls_run_one_connect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = Arc::new(client_on(database.url()));

    let answers = join_all((0..50).map(|_| {
        let client = Arc::clone(&client);
        async move { client.run(ProbeWait, CallForm::Async).await }
    }))
    .await;

    let addresses: Vec<usize> = answers
        .into_iter()
        .map(|answer| answer.expect("every call connects"))
        .collect();
    assert!(addresses.windows(2).all(|pair| pair[0] == pair[1]));
    assert!(
        other_backends(&database).await <= SMALL_POOL,
        "one connect holds the connections of one pool"
    );
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn a_first_caller_that_drops_its_future_does_not_stop_the_connect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let holder = InstallLockHolder::take(&database).await;
    let client = Arc::new(client_on(database.url()));

    let dropped = tokio::time::timeout(
        Duration::from_millis(300),
        client.run(ProbeWait, CallForm::Async),
    )
    .await;
    assert!(dropped.is_err(), "the connect waits for the install lock");
    assert!(is_connecting(&client), "the connect goes on");
    holder.release().await;

    until("the connect ends", || is_connected(&client)).await;
    let answer = client.run(ProbeWait, CallForm::Async).await;
    assert!(answer.is_ok());
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn every_waiter_of_a_failed_attempt_answers_its_refusal_and_the_next_call_connects_again() {
    let database = perennial_core_store::test_support::installed_database().await;
    let holder = InstallLockHolder::take(&database).await;
    let mut config = small_config(database.url());
    config.pool_timeout = perennial_core_model::manifest::WholeMicroseconds::from_secs(1);
    let client = Arc::new(ClientCore::create(checked_on(
        config,
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    )));

    let answers = join_all((0..3).map(|_| {
        let client = Arc::clone(&client);
        async move { client.run(ProbeWait, CallForm::Async).await }
    }))
    .await;

    for answer in answers {
        let refusal = answer.expect_err("the install lock is held past the wait");
        assert_eq!(refusal.code(), RefusalCode::DatabaseLockWaitTimedOut);
        assert_eq!(refusal.subject.call, CallName::Wait);
    }
    assert!(is_not_connected(&client), "a failed connect is not kept");
    holder.release().await;
    let again = client.run(ProbeWait, CallForm::Async).await;
    assert!(again.is_ok(), "{again:?}");
    let _closed = client.close().await;
    database.drop().await;
}

/// The connect panics for a recorded family that the CHECK of its row refuses.
/// The call that waited for this connect gets the defect. A later call connects
/// when the row is right again.
#[tokio::test]
async fn a_connect_that_panicked_is_not_kept() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .batch_execute(
            "ALTER TABLE perennial.perennial_client_family \
                 DROP CONSTRAINT perennial_client_family_family_known; \
             UPDATE perennial.perennial_client_family SET family = 'UNKNOWN'",
        )
        .await
        .expect("break the family row");
    let client = client_on(database.url());

    let lost = defect_of(client.run(ProbeWait, CallForm::Async))
        .await
        .expect("the connect panics");
    let DefectCause::CorePanicked { message } = &lost.cause else {
        panic!("the defect of the connect: {lost:?}");
    };
    assert!(
        message
            .as_str()
            .contains("perennial_client_family.family holds \"UNKNOWN\""),
        "the call gets the cause of the panic: {lost:?}"
    );
    assert!(is_not_connected(&client), "a lost connect is not kept");

    database
        .client()
        .execute(
            "UPDATE perennial.perennial_client_family SET family = 'RUST'",
            &[],
        )
        .await
        .expect("repair the family row");
    let answer = client.run(ProbeWait, CallForm::Async).await;
    assert!(answer.is_ok(), "{answer:?}");
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn a_call_with_its_own_bound_shorter_than_the_connect_answers_pool_wait_timed_out_at_its_bound(
) {
    let database = perennial_core_store::test_support::installed_database().await;
    let holder = InstallLockHolder::take(&database).await;
    let client = client_on(database.url());

    let begun = Instant::now();
    let refused = client
        .run_waiting(
            ProbeWait,
            CallForm::Async,
            ConnectWait::UpTo(Duration::from_millis(300)),
            CallGiveUp::AppDefault,
        )
        .await
        .expect_err("the connect is slower than the bound");

    assert_eq!(refused.code(), RefusalCode::DatabasePoolWaitTimedOut);
    assert!(begun.elapsed() < Duration::from_secs(3));
    assert!(is_connecting(&client), "the connect goes on for the others");
    holder.release().await;
    let answer = client.run(ProbeWait, CallForm::Async).await;
    assert!(answer.is_ok(), "{answer:?}");
    let _closed = client.close().await;
    database.drop().await;
}

// ---- The admission of an app ----

#[tokio::test]
async fn an_app_on_an_empty_database_is_refused_as_a_missing_schema_and_writes_no_schema() {
    let database = TestDatabase::create_empty().await;
    let client = client_on(database.url());

    let refused = client
        .run(ProbeSend, CallForm::Async)
        .await
        .expect_err("an app never installs");

    assert_eq!(refused.code(), RefusalCode::DatabaseSchemaObjectMissing);
    assert_eq!(refused.subject.call, CallName::Send);
    let present: bool = database
        .client()
        .query_one("SELECT to_regnamespace('perennial') IS NOT NULL", &[])
        .await
        .expect("read the catalog")
        .get(0);
    assert!(!present, "the app wrote no schema");
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn an_app_on_a_database_of_another_family_is_refused() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "UPDATE perennial.perennial_client_family SET family = 'PYTHON'",
            &[],
        )
        .await
        .expect("record another family");
    let client = client_on(database.url());

    let refused = client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect_err("another family refuses the app");

    assert_eq!(refused.code(), RefusalCode::DatabaseOfOtherClientFamily);
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn an_app_on_a_newer_chain_is_refused_through_a_call() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'a later version', now(), '\\x00'::bytea, 0, $1)",
            &[&(expected_schema_version() + 1)],
        )
        .await
        .expect("record a later version of the chain");
    let client = client_on(database.url());

    let refused = client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect_err("a newer chain refuses the app");

    assert_eq!(refused.code(), RefusalCode::DatabaseSchemaNewerThanClient);
    let _closed = client.close().await;
    database.drop().await;
}

/// The connected client of `client`, after its first call connected it.
fn connected_of(client: &ClientCore) -> Arc<Connected> {
    client.connected_in_test()
}

/// A migration that commits after the connect, with a minimum above the
/// build, stops the app at its next call after the check interval. The
/// refusal is `DATABASE_SCHEMA_NEWER_THAN_CLIENT` with the versions as
/// numbers, and it stays.
#[tokio::test]
async fn a_breaking_migration_after_the_connect_refuses_the_app_after_the_interval() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("the client connects to the chain of this build");
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'breaking', now(), '\\x00'::bytea, 0, $1)",
            &[&(expected_schema_version() + 1)],
        )
        .await
        .expect("record a breaking version after the connect");

    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("inside the interval the app makes no read and goes on");

    connected_of(&client)
        .age_schema_check(perennial_core_store::broker::connected::SCHEMA_CHECK_INTERVAL);
    let refused = client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect_err("the read after the interval sees the breaking migration");
    assert_eq!(refused.code(), RefusalCode::DatabaseSchemaNewerThanClient);
    assert_eq!(
        refused.subject.target,
        SubjectTarget::SchemaVersions(perennial_core_model::refusal::SchemaVersions {
            found: 3,
            build: 2,
            oldest_served: Some(3),
        })
    );
    let again = client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect_err("the refusal is latched");
    assert_eq!(again.code(), RefusalCode::DatabaseSchemaNewerThanClient);
    let _closed = client.close().await;
    database.drop().await;
}

/// The `acquire_timeout` of the tests with a pool that has no free connection.
const SHORT_ACQUIRE_TIMEOUT_SECONDS: u32 = 1;
const SHORT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(SHORT_ACQUIRE_TIMEOUT_SECONDS as u64);

/// A connected client with a pool of one connection and
/// [`SHORT_ACQUIRE_TIMEOUT`], whose calls get one try and whose schema check is
/// due.
async fn client_of_one_connection_with_a_due_check(url: &str) -> ClientCore {
    let mut config = small_config(url);
    config.pool_size = 1;
    config.pool_timeout =
        perennial_core_model::manifest::WholeMicroseconds::from_secs(SHORT_ACQUIRE_TIMEOUT_SECONDS);
    let client = ClientCore::create(checked_giving_up_after(
        config,
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
        empty_definitions(),
        crate::client::GiveUpAfter::new(Duration::ZERO).expect("one try"),
    ));
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("the client connects");
    connected_of(&client)
        .age_schema_check(perennial_core_store::broker::connected::SCHEMA_CHECK_INTERVAL);
    client
}

/// The one connection of the pool of `client`.
async fn only_connection_of(client: &ClientCore) -> perennial_core_db::db::PooledConnection {
    connected_of(client)
        .open_pools()
        .expect("the pools of the client are open")
        .main()
        .checkout(perennial_core_db::db::CheckoutClass::Batch)
        .await
        .expect("the one connection of the pool")
}

/// A call whose schema read is due waits for a connection one time, as
/// `acquire_timeout` says, and not one time more for its own statement. With a
/// free connection the next call goes on.
#[tokio::test]
async fn a_call_with_a_due_schema_read_waits_one_time_for_a_connection() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_of_one_connection_with_a_due_check(database.url()).await;
    let held = only_connection_of(&client).await;

    let begun = Instant::now();
    let refused = client
        .run(ProbeStatement, CallForm::Async)
        .await
        .expect_err("no connection is free");
    let waited = begun.elapsed();

    assert_eq!(refused.code(), RefusalCode::DatabasePoolWaitTimedOut);
    assert!(
        waited >= SHORT_ACQUIRE_TIMEOUT && waited < SHORT_ACQUIRE_TIMEOUT * 2,
        "the call waited {waited:?} with an acquire_timeout of {SHORT_ACQUIRE_TIMEOUT:?}"
    );
    drop(held);
    let answer = client.run(ProbeStatement, CallForm::Async).await;
    assert!(answer.is_ok(), "{answer:?}");
    let _closed = client.close().await;
    database.drop().await;
}

/// A call that answers on a database that was never installed asks for the
/// connect before its own steps. That question waits for no connection, so this
/// call waits one time too.
#[tokio::test]
async fn a_replay_test_with_a_due_schema_read_waits_one_time_for_a_connection() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_of_one_connection_with_a_due_check(database.url()).await;
    let held = only_connection_of(&client).await;
    let operation = crate::live_check::replay_test::ReplayTest::new(
        Arc::new(app_code()),
        Arc::new(empty_definitions()),
        10,
    );

    let begun = Instant::now();
    let refused = client
        .run(operation, CallForm::Async)
        .await
        .expect_err("no connection is free");
    let waited = begun.elapsed();

    assert_eq!(refused.code(), RefusalCode::DatabasePoolWaitTimedOut);
    assert!(
        waited < SHORT_ACQUIRE_TIMEOUT * 2,
        "the call waited {waited:?} with an acquire_timeout of {SHORT_ACQUIRE_TIMEOUT:?}"
    );
    drop(held);
    let _closed = client.close().await;
    database.drop().await;
}

/// A migration that every build serves does not stop the app.
#[tokio::test]
async fn a_compatible_migration_after_the_connect_does_not_stop_the_app() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("the client connects to the chain of this build");
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'compatible', now(), '\\x00'::bytea, 0, 1)",
            &[&(expected_schema_version() + 1)],
        )
        .await
        .expect("record a compatible version after the connect");

    connected_of(&client)
        .age_schema_check(perennial_core_store::broker::connected::SCHEMA_CHECK_INTERVAL);
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("a minimum at or below the build does not refuse");
    let _closed = client.close().await;
    database.drop().await;
}

/// An app that connects to a database that a newer build migrated with a
/// compatible minimum is admitted at the connect.
#[tokio::test]
async fn an_app_connects_to_a_compatible_newer_chain() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'compatible', now(), '\\x00'::bytea, 0, 1)",
            &[&(expected_schema_version() + 1)],
        )
        .await
        .expect("record a compatible later version");
    let client = client_on(database.url());

    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("the compatible newer chain admits the app");
    let _closed = client.close().await;
    database.drop().await;
}

// ---- Close ----

#[tokio::test]
async fn a_close_of_a_client_that_never_connected_opens_nothing_and_a_second_close_answers_already_closed(
) {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());

    assert_eq!(client.close().await, CloseOutcome::NeverConnected);
    assert_eq!(client.close().await, CloseOutcome::AlreadyClosed);
    assert_eq!(other_backends(&database).await, 0);
    database.drop().await;
}

#[tokio::test]
async fn a_call_after_close_is_the_client_used_after_close_defect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());
    let _closed = client.close().await;

    let defect = defect_of(client.run(ProbeWait, CallForm::Async))
        .await
        .expect("a call after close panics");

    assert_eq!(defect.cause, DefectCause::ClientUsedAfterClose);
    assert_eq!(defect.subject, DefectSubject::Call(CallName::Wait));
    database.drop().await;
}

#[tokio::test]
async fn a_close_of_a_connected_client_closes_its_pools_and_answers_closed() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("connects");

    let outcome = client.close().await;

    assert!(matches!(outcome, CloseOutcome::Closed), "{outcome:?}");
    let mut left = other_backends(&database).await;
    for _ in 0..100 {
        if left == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        left = other_backends(&database).await;
    }
    assert_eq!(left, 0, "the pools of the client are closed");
    assert_eq!(client.close().await, CloseOutcome::AlreadyClosed);
    database.drop().await;
}

#[tokio::test]
async fn a_write_in_flight_ends_before_the_pools_close() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = Arc::new(client_on(database.url()));
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("connects");
    let ended = Arc::new(AtomicBool::new(false));
    let write = tokio::spawn({
        let client = Arc::clone(&client);
        let ended = Arc::clone(&ended);
        async move {
            client
                .run(
                    SlowWrite {
                        ended,
                        lasts: SHORT_WRITE,
                    },
                    CallForm::Async,
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!ended.load(Ordering::Acquire));

    let outcome = client.close().await;

    assert!(
        ended.load(Ordering::Acquire),
        "the write ended before close returned"
    );
    assert!(matches!(outcome, CloseOutcome::Closed));
    write
        .await
        .expect("the write task ends")
        .expect("the write answers");
    database.drop().await;
}

#[tokio::test]
async fn two_closes_at_the_same_time_both_end_after_the_write_with_one_outcome() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = Arc::new(client_on(database.url()));
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("connects");
    let ended = Arc::new(AtomicBool::new(false));
    let write = tokio::spawn({
        let client = Arc::clone(&client);
        let ended = Arc::clone(&ended);
        async move {
            client
                .run(
                    SlowWrite {
                        ended,
                        lasts: SHORT_WRITE,
                    },
                    CallForm::Async,
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let close_and_look = |after: Duration| {
        let (client, ended) = (Arc::clone(&client), Arc::clone(&ended));
        async move {
            tokio::time::sleep(after).await;
            let outcome = client.close().await;
            (outcome, ended.load(Ordering::Acquire))
        }
    };
    let (first, second) = tokio::join!(
        close_and_look(Duration::ZERO),
        close_and_look(Duration::from_millis(50)),
    );

    assert_eq!(first, (CloseOutcome::Closed, true));
    assert_eq!(second, (CloseOutcome::Closed, true));
    assert_eq!(client.close().await, CloseOutcome::AlreadyClosed);
    write
        .await
        .expect("the write task ends")
        .expect("the write answers");
    database.drop().await;
}

#[tokio::test]
async fn a_close_after_a_dropped_one_gives_the_count_of_the_writes_that_did_not_end() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = Arc::new(client_on(database.url()));
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("connects");
    let write = tokio::spawn({
        let client = Arc::clone(&client);
        let endless = SlowWrite {
            ended: Arc::new(AtomicBool::new(false)),
            lasts: Duration::from_secs(60),
        };
        async move { client.run(endless, CallForm::Async).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let dropped = tokio::time::timeout(Duration::from_millis(200), client.close()).await;
    assert!(dropped.is_err(), "the first close still waits: {dropped:?}");

    assert_eq!(
        client.close().await,
        CloseOutcome::ClosedWithWritesUnfinished { unfinished: 1 }
    );
    assert_eq!(client.close().await, CloseOutcome::AlreadyClosed);
    write.abort();
    database.drop().await;
}

/// A write whose build ends only when the test says so: the call is connected
/// then, and it has not told the close that it runs.
struct WriteBuiltLate {
    building: Arc<tokio::sync::Notify>,
    go_on: Arc<tokio::sync::Notify>,
    write: Option<SlowWrite>,
}

impl OperationSource for WriteBuiltLate {
    type Operation = SlowWrite;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn earlier_call(&self) -> EarlierCall {
        EarlierCall::NoneNamed
    }

    fn build_into<'a>(
        &'a mut self,
        _core: &'a ClientCalls,
        _connected: &'a Connected,
        _defaults: DefaultsFrom,
        operation: &'a mut Option<SlowWrite>,
    ) -> BuildOfCall<'a> {
        Box::pin(async move {
            self.building.notify_one();
            self.go_on.notified().await;
            *operation = self.write.take();
            Ok(())
        })
    }
}

#[tokio::test]
async fn a_write_that_was_not_registered_at_the_close_does_not_run_after_it() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = Arc::new(client_on(database.url()));
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("connects");
    let ended = Arc::new(AtomicBool::new(false));
    let (building, go_on) = (Arc::default(), Arc::default());
    let source = WriteBuiltLate {
        building: Arc::clone(&building),
        go_on: Arc::clone(&go_on),
        write: Some(SlowWrite {
            ended: Arc::clone(&ended),
            lasts: Duration::ZERO,
        }),
    };
    let write = tokio::spawn({
        let client = Arc::clone(&client);
        async move {
            let terms = CallTerms {
                form: CallForm::Async,
                wait: ConnectWait::ForConnectBound,
                give_up: CallGiveUp::AppDefault,
                copy: CallCopy::First,
            };
            defect_of(client.calls().run_call(source, terms)).await
        }
    });
    building.notified().await;

    assert_eq!(client.close().await, CloseOutcome::Closed);
    go_on.notify_one();

    let defect = write
        .await
        .expect("the write task ends")
        .expect("the write raises");
    assert_eq!(defect.cause, DefectCause::ClientClosedDuringCall);
    assert!(
        !ended.load(Ordering::Acquire),
        "the write ran after the close answered"
    );
    database.drop().await;
}

#[tokio::test]
async fn a_close_after_one_that_panicked_starts_its_own_work() {
    let close = SharedClose::default();
    let panicked = std::panic::AssertUnwindSafe(
        close.outcome_of(|| Box::pin(async { panic!("planned panic of the close") })),
    )
    .catch_unwind()
    .await;
    assert!(panicked.is_err(), "the panic goes on to its caller");

    let later = close.outcome_of(|| Box::pin(async { CloseOutcome::AlreadyClosed }));

    assert_eq!(later.await, CloseOutcome::AlreadyClosed);
}

#[tokio::test]
async fn a_wait_in_flight_at_close_ends_with_the_client_closed_during_call_defect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = Arc::new(client_on(database.url()));
    client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect("connects");
    let waiting = tokio::spawn({
        let client = Arc::clone(&client);
        async move { defect_of(client.run(WaitsForClose, CallForm::Async)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let _closed = tokio::time::timeout(Duration::from_secs(10), client.close())
        .await
        .expect("close returns");

    let defect = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the wait ends at close")
        .expect("the waiting task ends")
        .expect("the wait raises");
    assert_eq!(defect.cause, DefectCause::ClientClosedDuringCall);
    database.drop().await;
}

#[tokio::test]
async fn a_close_during_a_connect_stops_it_leaves_no_connection_and_ends_the_waiting_call_with_the_defect(
) {
    let database = perennial_core_store::test_support::installed_database().await;
    let holder = InstallLockHolder::take(&database).await;
    let before = other_backends(&database).await;
    let client = Arc::new(client_on(database.url()));
    let waiting = tokio::spawn({
        let client = Arc::clone(&client);
        async move { defect_of(client.run(ProbeWait, CallForm::Async)).await }
    });
    until("the connect runs", || is_connecting(&client)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let outcome = tokio::time::timeout(Duration::from_secs(10), client.close())
        .await
        .expect("close returns while the connect waits for the install lock");

    assert!(matches!(outcome, CloseOutcome::Closed), "{outcome:?}");
    let defect = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the waiting call ends at close")
        .expect("the waiting task ends")
        .expect("the waiting call raises");
    assert_eq!(defect.cause, DefectCause::ClientClosedDuringCall);
    let mut left = other_backends(&database).await;
    for _ in 0..50 {
        if left <= before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        left = other_backends(&database).await;
    }
    assert!(
        left <= before,
        "the connect left {left} connections; {before} before it"
    );
    holder.release().await;
    database.drop().await;
}

// ---- The guards ----

#[tokio::test]
async fn a_blocking_call_where_the_host_loop_runs_is_a_defect_before_any_connect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());

    let defect = defect_of(client.run(ProbeWait, CallForm::Blocking(HostLoopOnThread::LoopRuns)))
        .await
        .expect("the guard raises");

    assert_eq!(defect.cause, DefectCause::BlockingClientOnEventLoop);
    assert_eq!(defect.subject, DefectSubject::Call(CallName::Wait));
    assert!(
        is_not_connected(&client),
        "the guard ran before the connect"
    );
    database.drop().await;
}

#[tokio::test]
async fn a_blocking_call_on_the_own_runtime_of_a_client_runs_where_a_runtime_is_current() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());

    let answer = client
        .run(ProbeWait, CallForm::BlockingOnOwnRuntime)
        .await
        .expect("the call runs: its thread belongs to the runtime of the client");
    assert_ne!(answer, 0, "the probe answers the address of the connection");
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn a_call_inside_a_host_callback_is_a_defect_before_any_connect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());

    let panicked = std::panic::catch_unwind(AssertUnwindSafe(|| {
        with_host_callback_mark(|| client.run(ProbeWait, CallForm::Async).now_or_never())
    }));

    let payload = panicked.expect_err("the guard raises on the first poll");
    let defect = perennial_core_model::refusal::defect_of_panic(
        payload,
        DefectSubject::Component(CoreComponent::ClientHandle),
    );
    assert_eq!(defect.cause, DefectCause::ClientCallInsideHostCallback);
    assert!(is_not_connected(&client));
    database.drop().await;
}

// ---- Turned-off sends and starts ----

macro_rules! turned_off_through_run {
    ($client:expr, $($op:ident => $call:expr),+ $(,)?) => {
        $(
            let refused = $client
                .run($op, CallForm::Async)
                .await
                .expect_err("a creating call is refused");
            assert_eq!(refused.code(), RefusalCode::SendsAndStartsTurnedOff);
            assert_eq!(refused.subject.call, $call);
        )+
    };
}

macro_rules! turned_off_through_run_caller {
    ($client:expr, $($op:ident => $call:expr),+ $(,)?) => {
        $(
            let refused = $client
                .run_caller($op, &mut RecordsStatements::default(), CallForm::Async)
                .await
                .expect_err("a creating call is refused");
            assert_eq!(refused.code(), RefusalCode::SendsAndStartsTurnedOff);
            assert_eq!(refused.subject.call, $call);
        )+
    };
}

#[tokio::test]
async fn each_creating_call_is_refused_through_run_when_sends_and_starts_are_turned_off() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = ClientCore::create(checked_on(
        small_config(database.url()),
        SendsAndStarts::TurnedOff,
        CheckedWorker::NoWorker,
    ));

    turned_off_through_run!(
        client,
        ProbeSend => CallName::Send,
        ProbeSendBatch => CallName::SendBatch,
        ProbeStart => CallName::Start,
        ProbeStartBatch => CallName::StartBatch,
        ProbeSignalOrStart => CallName::SignalOrStart,
        ProbeRerun => CallName::Rerun,
    );
    let answered = client.run(ProbeWait, CallForm::Async).await;
    assert!(answered.is_ok(), "a call that creates no run still runs");
    let _closed = client.close().await;
    database.drop().await;
}

/// An attempt that builds from a client that turned off sends and starts gets
/// the refusal of the client for a creating call, and no refusal for another
/// call. The guards of a client in a task child do not apply to it: the worker
/// parent that runs the call is no task child.
#[test]
fn an_attempt_of_a_client_that_turned_off_sends_and_starts_is_refused_a_creating_call_only() {
    let client = ClientCore::create(checked_on(
        small_config("postgresql://postgres@127.0.0.1:55433/never_connected"),
        SendsAndStarts::TurnedOff,
        CheckedWorker::NoWorker,
    ));
    let crate::client::AttemptApp::OfClient(facts) = client.attempt_app() else {
        panic!("a client gives the facts of its attempts");
    };
    for call in [CallName::Send, CallName::Start, CallName::Rerun] {
        let refused = facts
            .admitted_subject(call, SubjectTarget::NoTarget)
            .expect_err("a creating call is refused");
        assert_eq!(
            refused.code(),
            RefusalCode::SendsAndStartsTurnedOff,
            "{call:?}"
        );
    }
    assert!(facts
        .admitted_subject(CallName::State, SubjectTarget::NoTarget)
        .is_ok());
}

#[tokio::test]
async fn each_creating_call_is_refused_through_run_caller_before_any_connect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = ClientCore::create(checked_on(
        small_config(database.url()),
        SendsAndStarts::TurnedOff,
        CheckedWorker::NoWorker,
    ));

    turned_off_through_run_caller!(
        client,
        CallerSend => CallName::Send,
        CallerSendBatch => CallName::SendBatch,
        CallerStart => CallName::Start,
        CallerStartBatch => CallName::StartBatch,
        CallerSignalOrStart => CallName::SignalOrStart,
        CallerRerun => CallName::Rerun,
    );
    assert!(is_not_connected(&client), "a refused call connects nothing");
    let answered = client
        .run_caller(CallerWait, &mut NoStatements, CallForm::Async)
        .await;
    assert!(answered.is_ok(), "a call that creates no run still runs");
    let _closed = client.close().await;
    database.drop().await;
}

// ---- The call mode of a run ----

#[tokio::test]
async fn a_run_gives_its_operation_the_first_copy_of_a_call_of_the_app() {
    #[derive(Clone)]
    struct ReadsMode;
    impl perennial_core_model::core::operation_form::sealed::Sealed for ReadsMode {}
    impl CoreOperation for ReadsMode {
        const CALL: CallName = CallName::Wait;
        const REFUSALS: &'static [RefusalCode] = CONNECT_REFUSALS;
        type Answer = (CallOrigin, CallCopy);
        fn target(&self) -> SubjectTarget {
            SubjectTarget::NoTarget
        }
        fn lost_reply(&self) -> LostReplyRepair {
            LostReplyRepair::ReadOnly
        }
        fn apply<'a>(
            self,
            _on: &'a Connected,
            mode: CallMode,
        ) -> OperationFuture<'a, (CallOrigin, CallCopy)> {
            Box::pin(async move { Ok((mode.origin, mode.copy)) })
        }
    }
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());

    let (origin, copy) = client.run(ReadsMode, CallForm::Async).await.expect("runs");

    assert_eq!(origin, CallOrigin::App);
    assert_eq!(copy, CallCopy::First);
    let _closed = client.close().await;
    database.drop().await;
}

// ---- The notice handlers ----

fn worker_choice() -> CheckedWorker {
    use perennial_core_model::model_test_support::worker_manifests::{manifest, named, parsed};
    let profile = serde_json::json!({
        "shared_async": {"kind": "NO_CHILDREN"},
        "isolated": {"kind": "NO_CHILDREN"},
        "shared_thread": {"kind": "NO_CHILDREN"},
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": 1},
            "claimed_per_worker": {"kind": "NO_LIMIT"}
        },
        "drain_timeout_micros": 5_000_000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED"
    });
    let document = manifest(&serde_json::json!({ "only": profile }), &named("only"));
    CheckedWorker::Worker(Box::new(parsed(&document)))
}

/// The names of `handlers`, in the order of their registration.
fn names_of(handlers: &EventHandlers) -> Vec<String> {
    match handlers {
        EventHandlers::NoHandlers => Vec::new(),
        EventHandlers::Handlers { handlers } => handlers
            .handlers()
            .iter()
            .map(|handler| handler.name.as_str().to_owned())
            .collect(),
    }
}

#[tokio::test]
async fn a_notice_handler_on_a_client_with_no_worker_is_the_no_worker_defect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());

    let defect = defect_of(async { client.register_notice_handler(|_set| Ok(())) })
        .await
        .expect("the registration raises");

    assert_eq!(defect.cause, DefectCause::NoticeHandlerWithoutWorker);
    database.drop().await;
}

#[tokio::test]
async fn a_notice_handler_after_serve_took_the_handlers_is_the_after_serve_started_defect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = ClientCore::create(checked_on(
        small_config(database.url()),
        SendsAndStarts::Allowed,
        worker_choice(),
    ));
    let registered = client.register_notice_handler(|set| {
        set.add_blocking::<perennial_core_model::events::FeedNotice>("first".to_owned(), |_event| {
            Ok(())
        })
    });
    assert_eq!(registered, Ok(()));
    assert_eq!(names_of(&client.handlers_of_served_worker()), ["first"]);

    let defect = defect_of(async { client.register_notice_handler(|_set| Ok(())) })
        .await
        .expect("the registration raises");

    assert_eq!(defect.cause, DefectCause::NoticeHandlerAfterServeStarted);
    database.drop().await;
}

/// A program calls `serve` again after a refusal that can clear, for example
/// a database that was not reachable. The second worker gets the handlers of
/// the first one.
#[tokio::test]
async fn each_serve_of_a_client_gives_its_worker_the_same_notice_handlers() {
    let client = ClientCore::create(checked_on(
        small_config("postgresql://u@127.0.0.1:1/none"),
        SendsAndStarts::Allowed,
        worker_choice(),
    ));
    let registered = client.register_notice_handler(|set| {
        set.add_blocking::<perennial_core_model::events::FeedNotice>("audit".to_owned(), |_event| {
            Ok(())
        })
    });
    assert_eq!(registered, Ok(()));

    let first = client.handlers_of_served_worker();
    let second = client.handlers_of_served_worker();

    assert_eq!(names_of(&first), ["audit"]);
    assert_eq!(names_of(&second), ["audit"]);
}

#[tokio::test]
async fn the_notice_handler_past_the_most_that_an_app_takes_is_the_limit_defect() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = ClientCore::create(checked_on(
        small_config(database.url()),
        SendsAndStarts::Allowed,
        worker_choice(),
    ));
    for position in 0..MAX_EVENT_HANDLERS {
        let registered = client.register_notice_handler(|set| {
            set.add_blocking::<perennial_core_model::events::FeedNotice>(
                format!("handler_{position}"),
                |_event| Ok(()),
            )
        });
        assert_eq!(registered, Ok(()));
    }

    let defect = defect_of(async { client.register_notice_handler(|_set| Ok(())) })
        .await
        .expect("the registration raises");

    assert_eq!(defect.cause, DefectCause::NoticeHandlerLimitReached);
    let served = names_of(&client.handlers_of_served_worker());
    assert_eq!(served.len(), MAX_EVENT_HANDLERS);
    database.drop().await;
}

#[tokio::test]
async fn a_refused_notice_handler_registers_nothing_and_a_repeated_name_is_refused() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = ClientCore::create(checked_on(
        small_config(database.url()),
        SendsAndStarts::Allowed,
        worker_choice(),
    ));
    let add = |set: &mut EventHandlerSet| {
        set.add_blocking::<perennial_core_model::events::FeedNotice>("same".to_owned(), |_event| {
            Ok(())
        })
    };
    assert_eq!(client.register_notice_handler(add), Ok(()));

    let refused = client.register_notice_handler(add);

    assert!(
        matches!(refused, Err(EventHandlerRefused::RepeatedName { .. })),
        "{refused:?}"
    );
    assert_eq!(names_of(&client.handlers_of_served_worker()), ["same"]);
    database.drop().await;
}

// ---- A failed call in the caller's transaction ----

/// A caller transaction that records the name of each statement that it runs
/// and fails each one with a division by zero, as PostgreSQL fails the abort
/// statement.
#[derive(Default)]
pub(crate) struct RecordsStatements {
    pub(crate) ran: Vec<&'static str>,
}

#[derive(Debug, thiserror::Error)]
#[error("division by zero")]
pub(crate) struct DivisionByZero;

impl CallerTransaction for RecordsStatements {
    type Error = DivisionByZero;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, DivisionByZero> {
        self.ran.push(statement.name());
        Err(DivisionByZero)
    }

    fn sql_state(_error: &DivisionByZero) -> SqlStateOf {
        SqlStateOf::of_database_error_code(Some("22012"))
    }
}

#[tokio::test]
async fn a_refused_call_in_the_callers_transaction_runs_the_abort_statement_once() {
    let client = ClientCore::create(checked_on(
        small_config("postgresql://postgres@127.0.0.1:1/perennial_v10r_unused"),
        SendsAndStarts::TurnedOff,
        CheckedWorker::NoWorker,
    ));
    let mut caller = RecordsStatements::default();
    let refused = client
        .run_caller(CallerSend, &mut caller, CallForm::Async)
        .await
        .expect_err("a creating call is refused");
    assert_eq!(refused.code(), RefusalCode::SendsAndStartsTurnedOff);
    assert_eq!(caller.ran, vec!["caller_transaction_abort"]);
}

#[tokio::test]
async fn a_refused_call_whose_abort_statement_gets_no_server_answer_raises_the_not_aborted_defect()
{
    let client = ClientCore::create(checked_on(
        small_config("postgresql://postgres@127.0.0.1:1/perennial_v10r_unused"),
        SendsAndStarts::TurnedOff,
        CheckedWorker::NoWorker,
    ));
    let defect = defect_of(client.run_caller(CallerSend, &mut NoStatements, CallForm::Async))
        .await
        .expect("an unconfirmed abort raises a defect");
    assert_eq!(defect.subject, DefectSubject::Call(CallName::Send));
    assert_eq!(
        defect.cause,
        perennial_core_model::refusal::DefectCause::CallerTransactionNotAborted {
            cause: perennial_core_model::refusal::AbortNotConfirmed::NoServerAnswer {
                driver: perennial_core_model::refusal::BoundedText::new(
                    "no statement runs on this transaction"
                )
            }
        }
    );
}

#[tokio::test]
async fn an_answered_call_in_the_callers_transaction_leaves_the_transaction_alone() {
    let database = perennial_core_store::test_support::installed_database().await;
    let client = client_on(database.url());
    let mut caller = RecordsStatements::default();
    client
        .run_caller(CallerWait, &mut caller, CallForm::Async)
        .await
        .expect("the call answers");
    assert_eq!(caller.ran, Vec::<&'static str>::new());
    let _closed = client.close().await;
    database.drop().await;
}

/// An outbox call in the caller's transaction that answers the address of the
/// connected value that it ran on.
struct OutboxProbe;

impl perennial_core_model::core::operation_form::sealed::Sealed for OutboxProbe {}

impl CallerOperation for OutboxProbe {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = CONNECT_REFUSALS;
    type Answer = usize;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn is_outbox_call(&self) -> bool {
        true
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        _caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<usize>> {
        let address = std::ptr::from_ref(on) as usize;
        Box::pin(async move { Ok(CallerCommit::new(address, OwedAtCommit::Nothing)) })
    }
}

#[tokio::test]
async fn every_outbox_call_of_a_client_runs_on_its_one_detached_value() {
    let client = client_on("postgresql://postgres@127.0.0.1:1/perennial_v10r_unused");
    // Held for the whole test, so no other value can get its address.
    let detached = client.calls().detached_connected();
    let expected = Arc::as_ptr(&detached) as usize;

    let held_before =
        perennial_core_model::model_test_support::allocator::held_bytes_of_this_thread();
    let again = client.calls().detached_connected();
    let held_after =
        perennial_core_model::model_test_support::allocator::held_bytes_of_this_thread();
    assert!(Arc::ptr_eq(&detached, &again));
    assert_eq!(held_after - held_before, 0, "a later call builds no value");

    for _call in 0..3 {
        let ran_on = client
            .run_caller(OutboxProbe, &mut NoStatements, CallForm::Async)
            .await
            .expect("an outbox call needs no Perennial connection");
        assert_eq!(ran_on, expected);
    }
    assert!(is_not_connected(&client), "an outbox call connects nothing");
}

// ---- The retry and the repair of a call of the app ----

#[tokio::test]
async fn a_call_of_the_app_retries_a_transient_fault_inside_give_up_after() {
    use perennial_core_durable::durable::operation_tests::repair::{FaultScript, Step};
    let database = perennial_core_store::test_support::installed_database().await;
    let script = FaultScript::new(
        vec![Step::TransientBeforeWrite],
        perennial_core_durable::durable::operation_tests::repair::record(),
    );
    let client = ClientCore::create_with(
        checked_on(
            small_config(database.url()),
            SendsAndStarts::Allowed,
            CheckedWorker::NoWorker,
        ),
        FaultSeam::TestRuntime(Arc::clone(&script) as Arc<dyn crate::client::TestFaultHooks>),
        IdClock::Wall,
    );
    let answered = client.run(ProbeSend, CallForm::Async).await;
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!(script.tries(), 2);
    assert_eq!(client.repair_counts().transient_retried, 1);
    let _closed = client.close().await;
    database.drop().await;
}

#[tokio::test]
async fn a_transient_refusal_of_the_lazy_connect_is_retried_until_give_up_after_and_then_answered()
{
    let client = ClientCore::create(checked_giving_up_after(
        small_config("postgresql://postgres@127.0.0.1:1/perennial_v10r_unused"),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
        empty_definitions(),
        crate::client::GiveUpAfter::from_micros(400_000),
    ));
    let refused = client
        .run(ProbeWait, CallForm::Async)
        .await
        .expect_err("no server answers");
    assert_eq!(refused.code(), RefusalCode::DatabaseUnreachable);
    let counts = client.repair_counts();
    assert!(counts.transient_retried >= 1, "{counts:?}");
    assert_eq!(counts.gave_up_nothing_written, 1);
}

/// A client of a server that nobody serves, with the app bound `app_bound`.
fn client_of_an_unreachable_server(app_bound: crate::client::GiveUpAfter) -> ClientCore {
    ClientCore::create(checked_giving_up_after(
        small_config("postgresql://postgres@127.0.0.1:1/perennial_v10r_unused"),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
        empty_definitions(),
        app_bound,
    ))
}

/// The typed form of a repeat: no connect of the call reaches the server, so
/// the call learns nothing about the lost call.
#[tokio::test]
async fn a_repeat_whose_connect_is_refused_until_give_up_after_answers_that_its_lost_call_is_unknown(
) {
    use perennial_core_operations::operations::repeat::Repeat;
    use perennial_core_operations::operations::sends::task_send::SendTask;
    use perennial_core_store::history::enqueue::{PrepareSendConfig, TaskSendItem};
    let item = TaskSendItem::new("plain_task", 1, b"{}".to_vec());
    let send = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("a valid send");
    let LostReplyRepair::Repeat(lost) = send.lost_reply() else {
        panic!("a send is repaired by its record");
    };
    let repeat = Repeat::of_text(lost.text().as_str()).expect("the text of the lost call");
    let client = client_of_an_unreachable_server(crate::client::GiveUpAfter::from_micros(400_000));
    let refused = client
        .run(repeat, CallForm::Async)
        .await
        .expect_err("no server answers");
    assert_eq!(
        refused.kind,
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: lost
        },
        "{}",
        refused.detail.as_str()
    );
    let counts = client.repair_counts();
    assert!(counts.transient_retried >= 1, "{counts:?}");
    assert_eq!(counts.gave_up_outcome_unknown, 1, "{counts:?}");
}

#[tokio::test]
async fn a_call_with_its_own_give_up_after_shorter_than_the_app_bound_gives_up_at_its_own() {
    let client =
        client_of_an_unreachable_server(crate::client::GiveUpAfter::from_micros(60_000_000));
    let begun = Instant::now();
    let refused = client
        .run_waiting(
            ProbeWait,
            CallForm::Async,
            ConnectWait::ForConnectBound,
            CallGiveUp::Own(crate::client::GiveUpAfter::from_micros(400_000)),
        )
        .await
        .expect_err("no server answers");
    assert_eq!(refused.code(), RefusalCode::DatabaseUnreachable);
    assert!(
        begun.elapsed() < Duration::from_secs(10),
        "the call kept the bound of the app: {:?}",
        begun.elapsed()
    );
    assert_eq!(client.repair_counts().gave_up_nothing_written, 1);
}

#[tokio::test]
async fn a_call_with_its_own_give_up_after_longer_than_the_app_bound_keeps_trying_until_its_own() {
    let client = client_of_an_unreachable_server(crate::client::GiveUpAfter::from_micros(100_000));
    let begun = Instant::now();
    let refused = client
        .run_waiting(
            ProbeWait,
            CallForm::Async,
            ConnectWait::ForConnectBound,
            CallGiveUp::Own(crate::client::GiveUpAfter::from_micros(1_500_000)),
        )
        .await
        .expect_err("no server answers");
    assert_eq!(refused.code(), RefusalCode::DatabaseUnreachable);
    assert!(
        begun.elapsed() >= Duration::from_millis(1_000),
        "the call gave up at the bound of the app: {:?}",
        begun.elapsed()
    );
}

#[tokio::test]
async fn a_replay_test_on_a_database_that_was_never_installed_reports_no_run() {
    let database = TestDatabase::create_empty().await;
    let client = client_on(database.url());
    let operation = crate::live_check::replay_test::ReplayTest::new(
        Arc::new(app_code()),
        Arc::new(empty_definitions()),
        10,
    );

    let report = client
        .run(operation, CallForm::Async)
        .await
        .expect("a database with no schema holds no run to replay");

    assert_eq!((report.tested, report.not_tested), (0, 0));
    assert!(report.clean(), "{report:?}");
    let present: bool = database
        .client()
        .query_one("SELECT to_regnamespace('perennial') IS NOT NULL", &[])
        .await
        .expect("read the catalog")
        .get(0);
    assert!(!present, "the replay test wrote no schema");
    let refused = client
        .run(ProbeSend, CallForm::Async)
        .await
        .expect_err("another call on the same database is still refused");
    assert_eq!(refused.code(), RefusalCode::DatabaseSchemaObjectMissing);
    let _closed = client.close().await;
    database.drop().await;
}
