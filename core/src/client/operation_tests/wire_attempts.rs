//! The attempt calls through `run_attempt_wire` on an attempt that a test
//! began on a database: one round trip of each, the value refusal of each
//! bounded member with its argument, the raw bytes of an output chunk, the
//! user value of a publish, and the build of an attempt request on the app
//! side.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use serde_json::{json, Value};

use crate::client::operation_tests::wire_support::{answered, refused, slot_bytes, WireFixture};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::wire::read::{ReadWire, Reader, ValueArea};
use perennial_core_operations::client_calls::attempt::AttemptHandle;
use perennial_core_operations::operations::attempts::{
    AttemptRun, ReadPublishedFromAttempt, RetentionClassId,
};
use perennial_core_operations::operations::wire::families::attempts::run_attempt_wire;
use perennial_core_operations::operations::wire::operation::WireOperation;
use perennial_core_operations::operations::wire::run::encode_answer;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_operations::operations::CallOrigin;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::output_chunks::{
    read_output_chunks, OutputChunkData, ReadOutputChunksRequest, ReadOutputOutcome,
};
use perennial_core_store::test_support::sql;

/// An attempt that the worker of the fixture began, and its handle.
struct BegunAttempt {
    fixture: WireFixture,
    connected: Arc<Connected>,
    handle: AttemptHandle,
    run: AttemptRun,
}

/// Sends one task run and begins its first attempt under the worker of the
/// fixture.
async fn begun_attempt() -> BegunAttempt {
    let fixture = WireFixture::new().await;
    let task_run = fixture.send_task_run("plain_task", b"{}").await;
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue SET state = 3, worker_id = $2, \
         claim_generation = nextval('perennial.perennial_claim_generation'), \
         claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
         lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 AND state = 1 RETURNING claim_generation",
    )
    .bind(task_run.uuid())
    .bind(fixture.fx.ids.worker_id)
    .fetch_one(&fixture.fx.pool)
    .await
    .expect("the attempt begins");
    let fence = AttemptFence::new(task_run.uuid(), generation, fixture.fx.ids.worker_id, 1)
        .expect("a valid fence");
    let connected = Arc::new(Connected::for_test_url(fixture.fx.pool.url()).await);
    let handle = AttemptHandle::direct(
        CallOrigin::Attempt(
            perennial_core_operations::operations::QueuedAttempt::of_own_root(fence),
        ),
        Arc::clone(&connected),
        FaultSeam::Production,
    );
    let run = AttemptRun {
        run: task_run,
        retention_class: RetentionClassId::new(fixture.fx.period_14d_class).expect("a class id"),
    };
    BegunAttempt {
        fixture,
        connected,
        handle,
        run,
    }
}

impl BegunAttempt {
    /// The run of the attempt on the wire.
    fn run_json(&self) -> Value {
        json!({
            "id": self.run.run.uuid().to_string(),
            "retention_class": self.run.retention_class.get(),
        })
    }

    /// The reply of the attempt call `op` with `args` and the value bytes
    /// `values`, through the entry of the relay.
    async fn call(&self, op: &str, args: Value, values: &[u8]) -> WireReply {
        let call = WireCall {
            meta: serde_json::to_vec(&json!({"op": op, "args": args}))
                .expect("the metadata writes"),
            values: values.to_vec(),
        };
        run_attempt_wire(call, &self.handle, ClientFamily::Rust).await
    }

    /// Declares the published value `name` for the task of the run.
    async fn declare_value(&self, name: &str) {
        let pool = &self.fixture.fx.pool;
        let next_id: i32 = sql::query_scalar(
            "SELECT coalesce(max(value_name_id), 0) + 1 FROM perennial.perennial_value_names",
        )
        .fetch_one(pool)
        .await
        .expect("an id");
        sql::query(
            "INSERT INTO perennial.perennial_value_names \
             (value_name_id, workflow_id, task_name_id, owner_kind, name) \
             VALUES ($1, NULL, $2, 1, $3)",
        )
        .bind(next_id)
        .bind(self.fixture.fx.ids.task_names["plain_task"])
        .bind(name)
        .execute(pool)
        .await
        .expect("the name is declared");
    }

    /// The stored chunks of the first attempt, decoded.
    async fn stored_chunks(&self) -> Vec<(i32, Vec<u8>)> {
        let request =
            ReadOutputChunksRequest::new(self.run.run.uuid(), self.run.retention_class.get(), 1, 0);
        let outcome = read_output_chunks(
            &self.fixture.fx.core,
            StatementLog::Off,
            &request,
            Some(self.connected.codec().as_ref()),
        )
        .await
        .expect("the chunks read");
        let ReadOutputOutcome::Chunks { chunks, .. } = outcome else {
            panic!("the leaf of the run exists");
        };
        chunks
            .into_iter()
            .map(|row| match row.data {
                OutputChunkData::Decoded(bytes) => (row.seq, bytes),
                OutputChunkData::EndMarker | OutputChunkData::Erased(_) => (row.seq, Vec::new()),
            })
            .collect()
    }
}

/// The slot of the first `length` bytes of the value area.
fn slot_of(length: usize) -> Value {
    json!({"offset": 0, "length": length})
}

fn assert_value_refusal(record: &Value, code: &str, field: &str) {
    assert_eq!(record["class"], "InvalidCall", "{record}");
    assert_eq!(record["code"], code, "{record}");
    assert_eq!(record["field"], field, "{record}");
}

#[tokio::test]
async fn an_output_chunk_crosses_as_raw_bytes_that_no_json_parser_reads_and_is_stored_as_written() {
    let attempt = begun_attempt().await;
    let chunk: Vec<u8> = vec![0xff, 0x00, b'{', 0xfe, b'"'];
    let reply = attempt
        .call(
            "write_output",
            json!({"run": attempt.run_json(), "chunk": slot_of(chunk.len())}),
            &chunk,
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(answer, json!({}));
    assert!(values.is_empty());
    assert_eq!(attempt.stored_chunks().await, vec![(1, chunk)]);
}

#[tokio::test]
async fn an_output_chunk_of_65537_bytes_is_refused_on_chunk_as_a_byte_size() {
    let attempt = begun_attempt().await;
    let chunk = vec![0x80_u8; 65_537];
    let reply = attempt
        .call(
            "write_output",
            json!({"run": attempt.run_json(), "chunk": slot_of(chunk.len())}),
            &chunk,
        )
        .await;
    assert_value_refusal(&refused(reply), "BYTE_SIZE_OUT_OF_RANGE", "chunk");
    assert!(attempt.stored_chunks().await.is_empty());
}

#[tokio::test]
async fn a_published_value_crosses_as_a_user_value_and_the_read_answers_it_in_a_value_slot() {
    let attempt = begun_attempt().await;
    attempt.declare_value("progress").await;
    let value = br#"{"pct":40}"#;
    let (published, _) = answered(
        attempt
            .call(
                "publish_from_attempt",
                json!({"run": attempt.run_json(), "name": "progress", "value": slot_of(value.len())}),
                value,
            )
            .await,
    );
    assert_eq!(published, json!({}));
    let (read, values) = answered(
        attempt
            .call(
                "read_published_from_attempt",
                json!({"run": attempt.run_json(), "name": "progress"}),
                &[],
            )
            .await,
    );
    assert_eq!(read["kind"], "published");
    assert_eq!(slot_bytes(&read["value"], &values), value);
}

#[tokio::test]
async fn a_published_value_that_is_not_json_is_refused_on_value() {
    let attempt = begun_attempt().await;
    attempt.declare_value("progress").await;
    let value = b"{not json";
    let reply = attempt
        .call(
            "publish_from_attempt",
            json!({"run": attempt.run_json(), "name": "progress", "value": slot_of(value.len())}),
            value,
        )
        .await;
    assert_value_refusal(&refused(reply), "INPUT_REFUSED", "value");
}

#[tokio::test]
async fn a_read_of_a_name_that_was_never_published_answers_not_published_yet() {
    let attempt = begun_attempt().await;
    attempt.declare_value("progress").await;
    let (read, values) = answered(
        attempt
            .call(
                "read_published_from_attempt",
                json!({"run": attempt.run_json(), "name": "progress"}),
                &[],
            )
            .await,
    );
    assert_eq!(read, json!({"kind": "not_published_yet"}));
    assert!(values.is_empty());
}

#[tokio::test]
async fn a_read_of_an_empty_name_is_refused_on_published() {
    let attempt = begun_attempt().await;
    let reply = attempt
        .call(
            "read_published_from_attempt",
            json!({"run": attempt.run_json(), "name": ""}),
            &[],
        )
        .await;
    assert_value_refusal(&refused(reply), "NAME_INVALID", "published");
}

#[tokio::test]
async fn an_attempt_request_that_the_app_reads_and_builds_runs_through_the_attempt_handle() {
    let attempt = begun_attempt().await;
    attempt.declare_value("progress").await;
    let args = json!({"run": attempt.run_json(), "name": "progress"});
    let read = ReadPublishedFromAttempt::read(&Reader::root(&args, ValueArea::new(&[])))
        .expect("the request reads");
    let context = attempt
        .fixture
        .client
        .calls()
        .build_context(&attempt.connected);
    let operation = ReadPublishedFromAttempt::build(read, &context)
        .await
        .expect("an attempt request builds with no registry read");
    let answer = attempt
        .handle
        .run(operation)
        .await
        .expect("the read answers");
    assert_eq!(
        encode_answer(&answer).json,
        json!({"kind": "not_published_yet"})
    );
}
