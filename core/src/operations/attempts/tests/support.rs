//! The shared setup of the tests: a started attempt on the test database, its
//! handle, a fault hook set and the raised defect of a call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures::FutureExt;
use uuid::Uuid;

use crate::client_calls::attempt::AttemptHandle;
use crate::operations::attempts::{AttemptRun, RetentionClassId};
use crate::operations::{CallName, CallOrigin, InlineStepFence, OperationFuture};
use perennial_core_model::core::fault_seam::{
    CrashOr, FaultSeam, LostReplyArm, RecoveryFuture, TestFaultHooks,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::value_codec::{CodecContext, CodecRoot, NoValueCodec, ValueCodec};
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_model::refusal::{
    CoreComponent, DefectSubject, PerennialDefect, TaskRunId, WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::pools::open_pools_for_test_url;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A value codec that flips every byte with `key`; the root `erased_root` reads as erased.
pub(crate) struct XorCodec {
    pub(crate) key: u8,
    pub(crate) erased_root: Option<CodecRoot>,
}

impl ValueCodec for XorCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte ^ self.key).collect()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        match self.erased_root == Some(context.root) {
            true => None,
            false => Some(data.iter().map(|byte| byte ^ self.key).collect()),
        }
    }
}

/// A value codec that doubles the bytes: its stored form is larger than the plain form.
pub(super) struct DoublingCodec;

impl ValueCodec for DoublingCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        [data, data].concat()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data[..data.len() / 2].to_vec())
    }
}

/// The fault hooks of a scripted test runtime: lost replies, no crash.
#[derive(Default)]
pub(super) struct LostReplies {
    armed: Mutex<Vec<CallName>>,
    fired: AtomicBool,
}

impl LostReplies {
    pub(super) fn arm(&self, call: CallName) {
        self.armed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
    }

    pub(super) fn fired(&self) -> bool {
        self.fired.load(Ordering::SeqCst)
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for LostReplies {}

impl TestFaultHooks for LostReplies {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move { apply.await.map(CrashOr::Completed) })
    }

    fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        let mut armed = self.armed.lock().unwrap_or_else(PoisonError::into_inner);
        match armed.iter().position(|candidate| *candidate == call) {
            Some(index) => {
                armed.remove(index);
                self.fired.store(true, Ordering::SeqCst);
                LostReplyArm::ArmedForNextTry
            }
            None => LostReplyArm::NotArmed,
        }
    }

    fn recover_after_crash(
        &self,
        _point: perennial_core_model::core::crash_points::CrashPoint,
    ) -> RecoveryFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// An attempt that runs on the test database: its task run, its fence and its connection.
pub(crate) struct StartedAttempt {
    pub(crate) fixture: TaskSendFixture,
    pub(super) connected: Arc<Connected>,
    pub(super) fence: AttemptFence,
    pub(crate) run: AttemptRun,
}

/// The connection of the wake-up pool kind to the database of `url` with `codec`.
pub(super) fn connected_with(url: &str, codec: Arc<dyn ValueCodec>) -> Arc<Connected> {
    Arc::new(Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(url),
            log: StatementLog::Off,
        },
        codec,
    ))
}

/// Sends one task and begins its first attempt under the worker of the fixture.
pub(crate) async fn started_attempt(tag: &str, codec: Arc<dyn ValueCodec>) -> StartedAttempt {
    let fixture = TaskSendFixture::new().await;
    let item = TaskSendItem::new(
        "plain_task",
        fixture.period_14d_class,
        tag.as_bytes().to_vec(),
    );
    let sent = send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send"),
        SendMode::Fresh,
    )
    .await
    .expect("the send commits");
    let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
        panic!("the send created a new run");
    };
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue          SET state = 3, worker_id = $2,              claim_generation = nextval('perennial.perennial_claim_generation'),              claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(),              lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1          WHERE task_run_id = $1 AND state = 1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fixture.ids.worker_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("the attempt begins");
    let fence = AttemptFence::new(task_run_id, generation, fixture.ids.worker_id, 1)
        .expect("a valid fence");
    let run = AttemptRun {
        run: TaskRunId::new(task_run_id),
        retention_class: RetentionClassId::new(fixture.period_14d_class).expect("a class id"),
    };
    let connected = connected_with(fixture.pool.url(), codec);
    StartedAttempt {
        fixture,
        connected,
        fence,
        run,
    }
}

impl StartedAttempt {
    /// The handle of the queued attempt, with no fault.
    pub(crate) fn handle(&self) -> AttemptHandle {
        AttemptHandle::direct(
            CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(self.fence)),
            Arc::clone(&self.connected),
            FaultSeam::Production,
        )
    }

    /// The handle of the queued attempt under the fault hooks `hooks`.
    pub(super) fn handle_with(&self, hooks: &Arc<LostReplies>) -> AttemptHandle {
        AttemptHandle::direct(
            CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(self.fence)),
            Arc::clone(&self.connected),
            FaultSeam::TestRuntime(Arc::clone(hooks) as Arc<dyn TestFaultHooks>),
        )
    }

    /// The handle of an inline step of a workflow wake-up, on this connection.
    pub(super) fn inline_step_handle(&self) -> AttemptHandle {
        AttemptHandle::direct(
            CallOrigin::InlineStep(InlineStepFence {
                wake_up: WakeUpFence {
                    worker_id: self.fence.worker_id,
                    claim_generation: self.fence.claim_generation,
                },
                workflow_run: WorkflowRunId::new(Uuid::from_u128(7)),
                step_task_run: self.run.run,
            }),
            Arc::clone(&self.connected),
            FaultSeam::Production,
        )
    }

    /// The handle of the app: no attempt.
    pub(super) fn app_handle(&self) -> AttemptHandle {
        AttemptHandle::direct(
            CallOrigin::App,
            Arc::clone(&self.connected),
            FaultSeam::Production,
        )
    }

    /// Gives the task run a newer claim, so the fence of this attempt is stale.
    pub(crate) async fn give_newer_claim(&self) {
        sql::query(
            "UPDATE perennial.perennial_attempt_queue              SET claim_generation = nextval('perennial.perennial_claim_generation')              WHERE task_run_id = $1",
        )
        .bind(self.fence.task_run_id)
        .execute(&self.fixture.pool)
        .await
        .expect("the claim changes");
    }

    /// Gives the task run a newer claim and takes it: a later run of the same
    /// attempt, as after a drain that gave the attempt back.
    pub(super) async fn take_newer_claim(&mut self) {
        self.give_newer_claim().await;
        self.fence.claim_generation = sql::query_scalar(
            "SELECT claim_generation FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(self.fence.task_run_id)
        .fetch_one(&self.fixture.pool)
        .await
        .expect("read the claim");
    }

    /// Declares the published value `name` for the task of the run.
    pub(crate) async fn declare_value(&self, name: &str) -> i32 {
        let next_id: i32 = sql::query_scalar(
            "SELECT coalesce(max(value_name_id), 0) + 1 FROM perennial.perennial_value_names",
        )
        .fetch_one(&self.fixture.pool)
        .await
        .expect("an id");
        sql::query(
            "INSERT INTO perennial.perennial_value_names              (value_name_id, workflow_id, task_name_id, owner_kind, name) VALUES ($1, NULL, $2, 1, $3)",
        )
        .bind(next_id)
        .bind(self.fixture.ids.task_names["plain_task"])
        .bind(name)
        .execute(&self.fixture.pool)
        .await
        .expect("the name is declared");
        next_id
    }
}

/// The defect that `call` raised.
pub(crate) async fn raised_defect<T>(call: impl Future<Output = T>) -> PerennialDefect {
    let outcome = AssertUnwindSafe(call).catch_unwind().await;
    let Err(payload) = outcome else {
        panic!("the call should have raised a defect");
    };
    perennial_core_model::refusal::defect_of_panic(
        payload,
        DefectSubject::Component(CoreComponent::Dispatch),
    )
}

/// A plain codec for the tests that need none.
pub(crate) fn plain_codec() -> Arc<dyn ValueCodec> {
    Arc::new(NoValueCodec)
}
