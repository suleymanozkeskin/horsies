//! The fixtures of the database tests of the family.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use crate::operations::{dispatch, CallMode, CoreOperation};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::value_codec::{CodecContext, NoValueCodec, ValueCodec};
use perennial_core_model::refusal::{PerennialDefect, Refusal, RefusalKind, TaskRunId};
use perennial_core_store::broker::connect::{connect_process, ConnectingProcess};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A client scope on the migrated database at `url` with the codec `codec`.
pub(crate) async fn connect_app(url: &str, codec: Arc<dyn ValueCodec>) -> Connected {
    let mut config = perennial_core_model::core::PostgresConfig::from_database_url(url);
    config.pool_size = 4;
    config.max_overflow = 0;
    let inputs = perennial_core_store::broker::connect_inputs::ConnectInputs::parse_config(
        config,
        perennial_core_store::broker::PoolProfile::Producer,
    )
    .expect("the settings of the test database parse");
    let connection = connect_process(&inputs, ClientFamily::Rust, ConnectingProcess::App)
        .await
        .expect("an app connects to the migrated test database");
    Connected::new(ConnectedScope::Client(Box::new(connection)), codec)
}

/// A client scope with plain values.
pub(crate) async fn connect_plain(url: &str) -> Connected {
    connect_app(url, Arc::new(NoValueCodec)).await
}

/// Runs `op` through the shared steps of every call, as the app does.
pub(crate) async fn run<O: CoreOperation>(on: &Connected, op: O) -> Result<O::Answer, Refusal> {
    dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await
}

/// The kind of the refusal that `op` answers.
pub(crate) async fn refusal_of<O: CoreOperation>(on: &Connected, op: O) -> RefusalKind
where
    O::Answer: std::fmt::Debug,
{
    match run(on, op).await {
        Err(refusal) => refusal.kind,
        Ok(answer) => panic!("a refusal was expected, got the answer {answer:?}"),
    }
}

/// A codec of one key that can erase it.
pub(crate) struct ErasableCodec {
    pub(super) erased: AtomicBool,
}

impl ErasableCodec {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            erased: AtomicBool::new(false),
        })
    }

    pub(crate) fn erase(&self) {
        self.erased.store(true, Ordering::SeqCst);
    }
}

impl ValueCodec for ErasableCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte ^ 0x5a).collect()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        match self.erased.load(Ordering::SeqCst) {
            true => None,
            false => Some(data.iter().map(|byte| byte ^ 0x5a).collect()),
        }
    }
}

/// The defect that a call raised: the panic payload of its future.
pub(crate) fn defect_of_panic_payload(payload: Box<dyn std::any::Any + Send>) -> PerennialDefect {
    match payload.downcast::<PerennialDefect>() {
        Ok(defect) => *defect,
        Err(other) => panic!("a PerennialDefect payload was expected, got {other:?}"),
    }
}

/// Sends one run of `task` (plain input `{}`) and gives its id.
pub(crate) async fn send_task_run(fx: &TaskSendFixture, task: &str) -> TaskRunId {
    send_task_run_with(fx, task, b"{}", None).await
}

/// Sends one run of `task` with `input`, encoded by `codec` when one is given.
pub(super) async fn send_task_run_with(
    fx: &TaskSendFixture,
    task: &str,
    input: &[u8],
    codec: Option<&dyn ValueCodec>,
) -> TaskRunId {
    let item = TaskSendItem::new(task, fx.period_14d_class, input.to_vec());
    let config = PrepareSendConfig {
        codec,
        ..PrepareSendConfig::default()
    };
    let prepared = prepare_task_send(&item, &config).expect("prepare the send");
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the task");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => TaskRunId::new(task_run_id),
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// Moves the waiting attempt of `run` to begun, and gives its claim generation.
pub(super) async fn begin_attempt(fx: &TaskSendFixture, run: TaskRunId) -> i64 {
    sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue          SET state = 3, worker_id = $2,              claim_generation = nextval('perennial.perennial_claim_generation'),              claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(),              lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1          WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(run.uuid())
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("begin the attempt")
}

/// Sends the owed notices of the database.
pub(super) async fn send_owed_notices(fx: &TaskSendFixture) {
    let (_sent, _gaps): (i32, i32) = sql::query_as(
        "SELECT notices_sent, gap_rows_taken FROM perennial.perennial_send_owed_notices(1000)",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("send the owed notices");
}

/// A slice far longer than any test: an answer inside the test came from a
/// notice or from the first read, never from a slice.
pub(super) const SLICE_BEYOND_THE_TEST: Duration = Duration::from_secs(3_600);

/// A bound that no wait of a test reaches unless the test means it to.
pub(crate) const LONG_WAIT: Duration = Duration::from_secs(60);

/// An id that no run has: a nil id is no run id of either kind.
pub(crate) const NO_RUN: Uuid = Uuid::nil();
