//! The fixtures of the wire tests: a client on a migrated test database that
//! the tests call by wire form.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use crate::client::client_core::tests::{
    checked_giving_up_after, checked_on, empty_definitions, small_config,
};
use crate::client::ClientCore;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::fault_seam::{FaultSeam, IdClock};
use perennial_core_model::refusal::SubjectTarget;
use perennial_core_model::refusal::TaskRunId;
use perennial_core_operations::client_calls::call_form::CallForm;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::client_calls::connect_stage::ConnectWait;
use perennial_core_operations::client_calls::give_up::GiveUpAfter;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// Connects `client` to its database, waiting as long as the connect bounds
/// of its pools allow. A wait call with a short bound of its own gives up
/// while it waits for a first connect that a loaded host runs slowly; a test
/// of such a bound connects first, so that the bound covers the wait only.
pub(crate) async fn connect(client: &ClientCore) {
    let connected = client
        .calls()
        .connected_for_wire(
            CallName::Wait,
            SubjectTarget::NoTarget,
            &[],
            CallForm::Async,
            ConnectWait::ForConnectBound,
        )
        .await;
    assert!(
        connected.is_ok(),
        "the client connects: {:?}",
        connected.err()
    );
}

/// A migrated database and a client on it.
pub(crate) struct WireFixture {
    pub(crate) fx: TaskSendFixture,
    pub(crate) client: ClientCore,
}

impl WireFixture {
    /// A fresh database and a client with no worker.
    pub(crate) async fn new() -> Self {
        Self::under(FaultSeam::Production).await
    }

    /// A fresh database and a client with no worker under the fault seam
    /// `faults`.
    pub(crate) async fn under(faults: FaultSeam) -> Self {
        let fx = TaskSendFixture::new().await;
        let client = ClientCore::create_with(
            checked_on(
                small_config(fx.pool.url()),
                SendsAndStarts::Allowed,
                CheckedWorker::NoWorker,
            ),
            faults,
            IdClock::Wall,
        );
        Self { fx, client }
    }

    /// [`connect`] for the client of this fixture.
    pub(crate) async fn connect(&self) {
        connect(&self.client).await;
    }

    /// The reply of the call `op` with `args` and the value bytes `values`.
    pub(crate) async fn call(&self, op: &str, args: Value, values: &[u8]) -> WireReply {
        let meta = serde_json::to_vec(&serde_json::json!({ "op": op, "args": args }))
            .expect("the metadata writes");
        let call = WireCall {
            meta,
            values: values.to_vec(),
        };
        self.client.run_wire(call, CallForm::Async).await
    }

    /// Sends one run of `task` with `input` and gives its id.
    pub(crate) async fn send_task_run(&self, task: &str, input: &[u8]) -> TaskRunId {
        let item = TaskSendItem::new(task, self.fx.period_14d_class, input.to_vec());
        let prepared =
            prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare the send");
        let sent = send_task(
            &self.fx.core,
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
}

/// The `give_up_after` of [`unreachable_client`], in microseconds: each of its
/// calls tries to connect that long.
const UNREACHABLE_GIVE_UP_MICROS: u64 = 100_000;

/// A client of the family Rust whose database does not answer: each connect is
/// refused at once. It never opens a connection that works.
pub(crate) fn unreachable_client() -> ClientCore {
    ClientCore::create_with(
        checked_giving_up_after(
            small_config("postgresql://postgres@127.0.0.1:1/perennial_unreachable_for_tests"),
            SendsAndStarts::Allowed,
            CheckedWorker::NoWorker,
            empty_definitions(),
            GiveUpAfter::from_micros(UNREACHABLE_GIVE_UP_MICROS),
        ),
        FaultSeam::Production,
        IdClock::Wall,
    )
}

/// The target of the transient refusal that the call `op` with `args` gets
/// from `client`, as the refusal record writes it (`null`: no target).
pub(crate) async fn refusal_target_of(
    client: &ClientCore,
    op: &str,
    args: Value,
    values: &[u8],
) -> Value {
    let meta = serde_json::to_vec(&serde_json::json!({ "op": op, "args": args }))
        .expect("the metadata writes");
    let call = WireCall {
        meta,
        values: values.to_vec(),
    };
    let record = refused(client.run_wire(call, CallForm::Async).await);
    assert_eq!(record["class"], "Transient", "{op}: {record}");
    record["subject"]["target"].clone()
}

/// The `answer` member and the value bytes of an answered reply.
pub(crate) fn answered(reply: WireReply) -> (Value, Vec<u8>) {
    match reply {
        WireReply::Answered { meta, values } => {
            let document: Value = serde_json::from_slice(&meta).expect("the answer is JSON");
            (document["answer"].clone(), values)
        }
        WireReply::Refused { meta } => panic!(
            "an answer was expected, got the refusal {}",
            String::from_utf8_lossy(&meta)
        ),
    }
}

/// The refusal record of a refused reply.
pub(crate) fn refused(reply: WireReply) -> Value {
    match reply {
        WireReply::Refused { meta } => serde_json::from_slice(&meta).expect("the record is JSON"),
        WireReply::Answered { meta, .. } => panic!(
            "a refusal was expected, got the answer {}",
            String::from_utf8_lossy(&meta)
        ),
    }
}

/// The bytes that the slot `slot` of an answer names in `values`.
pub(crate) fn slot_bytes<'a>(slot: &Value, values: &'a [u8]) -> &'a [u8] {
    let offset = usize::try_from(slot["offset"].as_u64().expect("an offset")).expect("fits");
    let length = usize::try_from(slot["length"].as_u64().expect("a length")).expect("fits");
    &values[offset..offset + length]
}
