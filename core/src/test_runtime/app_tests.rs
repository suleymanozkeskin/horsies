//! The app of a test runtime: the families of the install, the lost reply of
//! the calls of an attempt, the rules of D8 for a lost reply, and the
//! refusals of the test runtime operations and of `create`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{json, Value};

use super::tests::{
    app_call, app_call_within, definitions, end_outcome, failing_stand_in, idle, runtime_on,
    runtime_with, send_echo, start_flow, workflow_state, ECHO, GRAPH_FLOW, PARENT_FLOW,
    PUBLISHED_VALUE, SHORT_GIVE_UP_MICROS, SLEEP_LENGTH,
};
use super::*;
use crate::check::{DeclaredErrorCode, DefinitionSite};
use crate::client::operation_tests::wire_support::{answered, refused};
use crate::client::AttemptHandle;
use crate::testing::refusal::CreateRefusal;
use crate::testing::wire::{TestOperation, TEST_WIRE_META_MAXIMUM};
use perennial_core_durable::durable_test_support::graph_harness::SealingCodec;
use perennial_core_model::catalog::{CodeEnum, WorkflowRunState};
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::faults_not_met::FaultNotMet;
use perennial_core_model::core::value_codec::{CodecRoot, ValueCodec};
use perennial_core_model::refusal::{
    defect_of_panic, CoreComponent, DefectCause, DefectSubject, RefusalCode,
};
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::output_chunks::{
    read_output_chunks, OutputChunkData, ReadOutputOutcome,
};
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::args_merge::{
    encode_plain_json_bytes, NodeInputBinding,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use uuid::Uuid;

/// A runtime of `family` on a fresh database, and the family that the database
/// stores.
async fn installed_family(family: ClientFamily) -> String {
    let database = TestDatabase::create_empty().await;
    let mut inputs = definitions();
    inputs.family = family;
    let runtime = runtime_with(inputs, &database).await;
    let (answer, _) = answered(app_call(&runtime, "read_database_time", json!({}), &[]).await);
    assert!(
        answer.is_i64() || answer.is_object(),
        "the app of {family:?} answers: {answer}"
    );
    let stored: String = database
        .client()
        .query_one("SELECT family FROM perennial.perennial_client_family", &[])
        .await
        .expect("read the family")
        .get(0);
    runtime.close().await.expect("close");
    stored
}

/// A runtime installs the schema of the family of its client, and its app
/// connects to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runtime_installs_the_schema_of_the_family_of_its_client() {
    for family in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(installed_family(family).await, family.as_str());
    }
}

/// What the stand-in of an attempt saw of its calls.
type Seen = Arc<Mutex<Vec<(String, String)>>>;

fn note(seen: &Seen, op: &str, reply: &WireReply) {
    let class = match reply {
        WireReply::Answered { .. } => "answered".to_owned(),
        WireReply::Refused { meta } => {
            let record: Value = serde_json::from_slice(meta).expect("a record");
            format!(
                "{}:{}",
                record["class"].as_str().unwrap_or(""),
                record["code"].as_str().unwrap_or("")
            )
        }
    };
    seen.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((op.to_owned(), class));
}

/// A stand-in that writes two chunks, publishes a value and reads it back;
/// after the answer `OutcomeUnknownCallAgain` of a write or a publish it calls
/// again with the same value.
fn writing_stand_in(seen: &Seen) -> AsyncStandIn {
    let seen = Arc::clone(seen);
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            let run = json!({"id": view.task_run_id.to_string(), "retention_class": view.retention_class_id});
            for chunk in [b"ab".as_slice(), b"cd".as_slice()] {
                let args = json!({"run": run, "chunk": {"offset": 0, "length": 2}});
                call_until_known(&handle, &seen, "write_output", args, chunk).await;
            }
            let value = br#"{"pct":40}"#;
            let args = json!({"run": run, "name": PUBLISHED_VALUE,
                              "value": {"offset": 0, "length": value.len()}});
            call_until_known(&handle, &seen, "publish_from_attempt", args, value).await;
            let args = json!({"run": run, "name": PUBLISHED_VALUE});
            call_until_known(&handle, &seen, "read_published_from_attempt", args, b"").await;
            StandInResult::Completed(view.input)
        })
    })
}

/// Calls `op` as the attempt of `handle` until the answer is no lost reply that
/// a repeat of the same call repairs.
async fn call_until_known(
    handle: &AttemptHandle,
    seen: &Seen,
    op: &str,
    args: Value,
    values: &[u8],
) {
    for _ in 0..2 {
        let call = WireCall {
            meta: serde_json::to_vec(&json!({"op": op, "args": args})).expect("meta"),
            values: values.to_vec(),
        };
        let reply = handle.run_wire(call, ClientFamily::Rust).await;
        note(seen, op, &reply);
        if matches!(reply, WireReply::Answered { .. }) {
            return;
        }
    }
}

fn seen_of(seen: &Seen) -> Vec<(String, String)> {
    seen.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

/// A lost reply of an output write is recorded and answers success, so a
/// stand-in writes each chunk once, and each chunk is stored once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_writes_output_and_a_lost_write_is_recorded_and_the_chunks_are_stored_once() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let seen = Seen::default();
    runtime
        .with_body(ECHO, writing_stand_in(&seen))
        .expect("declared");
    let run = send_echo(&runtime, b"{}").await;
    runtime.lose_next_reply(CallName::WriteOutput);
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, run).await, Some(1));
    let seen = seen_of(&seen);
    assert!(
        seen.iter().all(|(_, class)| class == "answered"),
        "a lost reply of a progress write is recorded and answers success: {seen:?}"
    );
    assert_eq!(
        seen.iter().filter(|(op, _)| op == "write_output").count(),
        2,
        "the stand-in writes each chunk once: {seen:?}"
    );
    let class = *runtime
        .registered_ids()
        .await
        .retention_classes
        .values()
        .min()
        .expect("a class");
    let request =
        perennial_core_store::broker::output_chunks::ReadOutputChunksRequest::new(run, class, 1, 0);
    let pools = runtime.control_pools().expect("pools");
    let read = read_output_chunks(pools.pools().main(), StatementLog::Off, &request, None)
        .await
        .expect("read the chunks");
    let ReadOutputOutcome::Chunks { chunks, .. } = read else {
        panic!("the leaf of the run exists");
    };
    let stored: Vec<(i32, Vec<u8>)> = chunks
        .into_iter()
        .filter_map(|row| match row.data {
            OutputChunkData::Decoded(bytes) => Some((row.seq, bytes)),
            OutputChunkData::EndMarker | OutputChunkData::Erased(_) => None,
        })
        .collect();
    assert_eq!(stored, vec![(1, b"ab".to_vec()), (2, b"cd".to_vec())]);
    runtime.close().await.expect("close");
}

/// A lost publish answers `OutcomeUnknownCallAgain` and a lost read of a
/// published value answers the lost connection of a read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_publish_is_recorded_and_a_lost_read_answers_the_lost_connection() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let seen = Seen::default();
    runtime
        .with_body(ECHO, writing_stand_in(&seen))
        .expect("declared");
    let _first = send_echo(&runtime, b"{}").await;
    runtime.lose_next_reply(CallName::Publish);
    idle(&runtime).await;
    let published: Vec<_> = seen_of(&seen)
        .into_iter()
        .filter(|(op, _)| op == "publish_from_attempt")
        .collect();
    assert_eq!(
        published.len(),
        1,
        "a lost reply of a publish is recorded and answers success"
    );
    assert_eq!(published[0].1, "answered");
    let seen = Seen::default();
    runtime
        .with_body(ECHO, writing_stand_in(&seen))
        .expect("declared");
    let _second = send_echo(&runtime, b"{}").await;
    runtime.lose_next_reply(CallName::ReadPublished);
    idle(&runtime).await;
    let read: Vec<_> = seen_of(&seen)
        .into_iter()
        .filter(|(op, _)| op == "read_published_from_attempt")
        .collect();
    assert_eq!(read[0].1, "Transient:DATABASE_CONNECTION_LOST", "{read:?}");
    assert_eq!(read[1].1, "answered");
    runtime.close().await.expect("close");
}

/// The text of the defect that `body` raises, when it raises one.
fn defect_cause_of(body: impl FnOnce() + std::panic::UnwindSafe) -> Option<DefectCause> {
    let payload = std::panic::catch_unwind(body).err()?;
    Some(
        defect_of_panic(
            payload,
            DefectSubject::Component(CoreComponent::TestRuntime),
        )
        .cause,
    )
}

/// D8: arming `PARSE`, `TEST_RUNTIME` or `SERVE` is the defect
/// `LostReplyNotArmable`, and nothing is armed. Every other call arms.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_of_parse_test_runtime_or_serve_is_the_defect_not_armable() {
    let database = TestDatabase::create_empty().await;
    let runtime = Arc::new(runtime_on(&database).await);
    for call in [CallName::Parse, CallName::TestRuntime, CallName::Serve] {
        let target = Arc::clone(&runtime);
        let cause = defect_cause_of(std::panic::AssertUnwindSafe(move || {
            target.lose_next_reply(call);
        }));
        assert_eq!(cause, Some(DefectCause::LostReplyNotArmable), "{call:?}");
        assert_eq!(runtime.lost_reply_armed(), None, "{call:?} armed nothing");
    }
    let mut armed = Vec::new();
    for call in CallName::ALL {
        if super::faults::LOST_REPLY_NOT_ARMABLE.contains(&call) {
            continue;
        }
        runtime.lose_next_reply(call);
        armed.push(FaultNotMet::LostReply(call));
        let faults = runtime.faults_not_met().expect("no call lost a reply");
        assert_eq!(faults.faults(), armed, "each arm stays beside {call:?}");
    }
    let owned = Arc::try_unwrap(runtime).unwrap_or_else(|_| panic!("one owner"));
    owned.close().await.expect("close");
}

/// A call of a read answers the lost connection of a read: the lost reply of
/// `read_database_time`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_of_a_read_answers_the_lost_connection_and_the_next_read_answers() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    runtime.lose_reply_until_give_up(CallName::DatabaseTime);
    let record = refused(
        app_call_within(
            &runtime,
            "read_database_time",
            json!({}),
            &[],
            Some(SHORT_GIVE_UP_MICROS),
        )
        .await,
    );
    assert_eq!(record["class"], "Transient", "{record}");
    assert_eq!(record["code"], "DATABASE_CONNECTION_LOST", "{record}");
    let _read = answered(app_call(&runtime, "read_database_time", json!({}), &[]).await);
    runtime.close().await.expect("close");
}

fn wire(op: &str, args: &Value) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(&json!({"op": op, "args": args})).expect("meta"),
        values: Vec::new(),
    }
}

async fn test_call(runtime: &TestRuntime, op: &str, args: Value) -> WireReply {
    runtime.run_wire(wire(op, &args)).await
}

/// The widest legal call of the test runtime wire fits its bound, and every
/// operation has its own name.
#[test]
fn the_widest_test_runtime_call_fits_the_wire_bound_and_the_names_are_distinct() {
    let longest_call = CallName::ALL
        .iter()
        .map(|call| call.wire_value().len())
        .max()
        .expect("a call");
    let widest = serde_json::to_vec(&json!({
        "op": "lose_next_reply", "args": {"call": "X".repeat(longest_call)}
    }))
    .expect("meta")
    .len();
    assert!(widest <= TEST_WIRE_META_MAXIMUM, "{widest}");
    let names: std::collections::BTreeSet<_> = TestOperation::ALL
        .iter()
        .map(|operation| operation.name())
        .collect();
    assert_eq!(names.len(), TestOperation::ALL.len());
    for operation in TestOperation::ALL {
        assert_eq!(TestOperation::of_name(operation.name()), Some(operation));
    }
}

/// The test runtime operations on the wire answer as v9 states.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_test_runtime_operations_answer_their_client_forms_and_refusals() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let (now, _) = answered(test_call(&runtime, "clock_now", json!({})).await);
    let before = now.as_i64().expect("micros");
    let by = i64::try_from(SLEEP_LENGTH.as_micros()).expect("fits");
    let (moved, _) = answered(test_call(&runtime, "clock_advance", json!({"by": by})).await);
    assert!(moved.as_i64().expect("micros") >= before + by);
    let zero = refused(test_call(&runtime, "clock_advance", json!({"by": 0})).await);
    assert_eq!(zero["class"], "InvalidCall", "{zero}");
    assert_eq!(zero["code"], "DURATION_OUT_OF_RANGE", "{zero}");
    assert_eq!(zero["field"], "by", "{zero}");
    assert_eq!(zero["subject"]["call"], "TEST_RUNTIME", "{zero}");
    let (ran, _) = answered(test_call(&runtime, "step", json!({})).await);
    assert_eq!(ran, json!(false));
    let _first = send_echo(&runtime, b"1").await;
    let _second = send_echo(&runtime, b"2").await;
    let limit = refused(test_call(&runtime, "run_until_idle", json!({"max_items": 1})).await);
    assert_eq!(limit["class"], "ItemLimitReached", "{limit}");
    assert_eq!(limit["subject"]["call"], "TEST_RUNTIME", "{limit}");
    let (steps, _) =
        answered(test_call(&runtime, "run_until_idle", json!({"max_items": 100})).await);
    assert!(steps.as_u64().expect("a count") >= 1);
    let old = runtime.registered_ids().await.worker_id;
    let (lost, _) = answered(test_call(&runtime, "lose_worker", json!({})).await);
    assert_eq!(lost, Value::Null);
    assert_ne!(runtime.registered_ids().await.worker_id, old);
    let (armed, _) =
        answered(test_call(&runtime, "crash_at", json!({"point": "AFTER_CLAIM_COMMIT"})).await);
    assert_eq!(armed, Value::Null);
    assert_eq!(runtime.crash_armed(), Some(CrashPoint::AfterClaimCommit));
    let (lose, _) = answered(test_call(&runtime, "lose_next_reply", json!({"call": "SEND"})).await);
    assert_eq!(lose, Value::Null);
    assert_eq!(runtime.lost_reply_armed(), Some(CallName::Send));
    runtime.close().await.expect("close");
}

/// A request outside its type, an unknown name and an unarmable call are
/// defects of the client library, never refusals.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_test_runtime_call_is_a_defect_of_the_client_library() {
    let database = TestDatabase::create_empty().await;
    let runtime = Arc::new(runtime_on(&database).await);
    let cases = [
        wire("run_until_idle", &json!({"max_items": 0})),
        wire("run_until_idle", &json!({"max_items": 1_000_001})),
        wire("crash_at", &json!({"point": "NOT_A_POINT"})),
        wire("lose_next_reply", &json!({"call": "NOT_A_CALL"})),
        wire("clock_advance", &json!({"by": -1})),
        wire("step", &json!({"extra": 1})),
        wire("no_such_operation", &json!({})),
    ];
    for call in cases {
        let target = Arc::clone(&runtime);
        let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async move {
            target.run_wire(call).await
        }))
        .await;
        let payload = outcome.expect_err("a shape error is a defect");
        let defect = defect_of_panic(
            payload,
            DefectSubject::Component(CoreComponent::TestRuntime),
        );
        assert!(
            matches!(defect.cause, DefectCause::CallShapeRefused { .. }),
            "{:?}",
            defect.cause
        );
    }
    let unarmable = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe({
        let target = Arc::clone(&runtime);
        async move {
            target
                .run_wire(wire("lose_next_reply", &json!({"call": "SERVE"})))
                .await
        }
    }))
    .await
    .expect_err("an unarmable call is a defect");
    let defect = defect_of_panic(
        unarmable,
        DefectSubject::Component(CoreComponent::TestRuntime),
    );
    assert_eq!(defect.cause, DefectCause::LostReplyNotArmable);
    let owned = Arc::try_unwrap(runtime).unwrap_or_else(|_| panic!("one owner"));
    owned.close().await.expect("close");
}

/// `create` refuses a production database and a database in use as
/// `InvalidCall` on the `url`, a bad definition as `InvalidConfig` and a
/// crash limit outside its bound as `InvalidCall`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_answers_its_expected_refusals() {
    let production = perennial_core_store::test_support::installed_database().await;
    let Err(error) = TestRuntime::create(definitions(), production.url()).await else {
        panic!("a production schema is refused");
    };
    let CreateRefusal::Refused(refusal) = error.into_refusal() else {
        panic!("a production database is a refusal");
    };
    assert_eq!(refusal.code(), RefusalCode::TestDatabaseIsProduction);

    let database = TestDatabase::create_empty().await;
    let first = runtime_on(&database).await;
    let Err(error) = TestRuntime::create(definitions(), database.url()).await else {
        panic!("a second runtime is refused");
    };
    let CreateRefusal::Refused(refusal) = error.into_refusal() else {
        panic!("a database in use is a refusal");
    };
    assert_eq!(refusal.code(), RefusalCode::TestDatabaseInUse);
    first.close().await.expect("close");

    let Err(error) = TestRuntime::create(definitions(), database.url())
        .wake_up_crash_limit(0)
        .await
    else {
        panic!("a crash limit of 0 is refused");
    };
    let CreateRefusal::Refused(refusal) = error.into_refusal() else {
        panic!("a crash limit outside its bound is a refusal");
    };
    assert_eq!(refusal.code(), RefusalCode::CountOutOfRange);

    let Err(error) = TestRuntime::create(definitions(), database.url())
        .wake_up_crash_limit(1_001)
        .await
    else {
        panic!("a crash limit of 1,001 is refused");
    };
    let CreateRefusal::Refused(refusal) = error.into_refusal() else {
        panic!("a crash limit above 1,000 is a refusal");
    };
    assert_eq!(refusal.code(), RefusalCode::CountOutOfRange);

    let mut invalid = definitions();
    invalid.definitions.error_codes = vec![DeclaredErrorCode {
        code: "not a code".to_owned(),
        site: DefinitionSite::NotCaptured,
    }];
    let Err(error) = TestRuntime::create(invalid, database.url()).await else {
        panic!("a definition that fails the check is refused");
    };
    let CreateRefusal::InvalidConfig(invalid) = error.into_refusal() else {
        panic!("a failed check is InvalidConfig");
    };
    assert!(!invalid.problems.problems().is_empty());
}

/// The definitions of the test app with the graph workflow listed a second
/// time, as a durable function, before the graph: one name under two forms,
/// and the durable form has no body.
fn definitions_with_a_name_under_two_forms() -> TestRuntimeInputs {
    use crate::check::DeclaredWorkflow;
    use perennial_core_model::core::declarations::WorkflowForm;
    let mut inputs = definitions();
    inputs.definitions.workflows.insert(
        0,
        DeclaredWorkflow {
            name: GRAPH_FLOW.to_owned(),
            form: WorkflowForm::DurableFunction,
            signals: Vec::new(),
            published_values: Vec::new(),
            site: DefinitionSite::NotCaptured,
        },
    );
    inputs
}

/// `create` of a workflow name listed under two forms answers the refusal of
/// the check (`InvalidConfig` with the codes of the check); it never reaches
/// the body check, whose missing body is a defect. No database is opened.
#[tokio::test]
async fn create_of_a_name_under_two_forms_answers_the_refusal_of_the_check() {
    let url = "postgresql://postgres@127.0.0.1:55433/perennial_ccc_never_opened";
    let checked = checked_inputs_of(
        definitions_with_a_name_under_two_forms(),
        url,
        &StandIns::new(),
        crate::client::GiveUpAfter::default(),
    );
    let Err(TestRuntimeError::InvalidConfig(of_check)) = checked else {
        panic!("the check refuses a name under two forms");
    };
    use crate::check::CheckProblemCode;
    let codes_of = |invalid: &crate::check::InvalidConfig| -> Vec<CheckProblemCode> {
        invalid
            .problems
            .problems()
            .iter()
            .map(|problem| problem.code)
            .collect()
    };
    assert!(
        codes_of(&of_check).contains(&CheckProblemCode::WorkflowFormMismatch),
        "{:?}",
        codes_of(&of_check)
    );
    let Err(error) = TestRuntime::create(definitions_with_a_name_under_two_forms(), url).await
    else {
        panic!("create refuses a name under two forms");
    };
    let CreateRefusal::InvalidConfig(of_create) = error.into_refusal() else {
        panic!("create answers the refusal of the check");
    };
    assert_eq!(codes_of(&of_create), codes_of(&of_check));
}

/// A step failure that the database may clear is a transient refusal; one that
/// no database condition clears is a defect.
#[test]
fn a_step_failure_is_a_transient_refusal_or_a_defect() {
    use crate::testing::refusal::{lose_worker_refusal, step_refusal};
    use perennial_core_model::catalog::TransientCode;
    use perennial_core_model::refusal::RefusalKind;
    let retryable = StepError::Engine {
        stage: "a stage",
        cause: "a connection".to_owned(),
        retryable: true,
    };
    let refusal = lose_worker_refusal(retryable);
    assert_eq!(
        refusal.kind,
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
    let hard = StepFailure::Engine(StepError::NoWorkflowCode {
        name: "wf".to_owned(),
        version: 1,
    });
    let payload = std::panic::catch_unwind(|| step_refusal(hard)).expect_err("a defect");
    let defect = defect_of_panic(
        payload,
        DefectSubject::Component(CoreComponent::TestRuntime),
    );
    assert!(
        matches!(defect.cause, DefectCause::TestRuntimeStepFailed { .. }),
        "{defect}"
    );
    let recovery = StepFailure::RecoveryFailed {
        point: CrashPoint::AfterSendCommit,
        cause: "a cause".to_owned(),
    };
    let payload = std::panic::catch_unwind(|| step_refusal(recovery)).expect_err("a defect");
    let defect = defect_of_panic(
        payload,
        DefectSubject::Component(CoreComponent::TestRuntime),
    );
    assert_eq!(defect.cause, DefectCause::TestRuntimeRecoveryFailed);
}

/// A codec that frames each value with the root of its run tree, so that a
/// value reads back only under the root that wrote it, and that can erase one
/// root.
struct RootFramedCodec {
    erased: Mutex<Option<CodecRoot>>,
}

impl perennial_core_model::core::value_codec::ValueCodec for RootFramedCodec {
    fn encode(
        &self,
        data: &[u8],
        context: &perennial_core_model::core::value_codec::CodecContext,
    ) -> Vec<u8> {
        let mut framed = format!("{}|", context.root.to_text()).into_bytes();
        framed.extend_from_slice(data);
        framed
    }

    fn decode(
        &self,
        data: &[u8],
        context: &perennial_core_model::core::value_codec::CodecContext,
    ) -> Option<Vec<u8>> {
        let erased = *self.erased.lock().unwrap_or_else(PoisonError::into_inner);
        match erased == Some(context.root) {
            true => None,
            false => {
                let prefix = format!("{}|", context.root.to_text());
                data.strip_prefix(prefix.as_bytes()).map(<[u8]>::to_vec)
            }
        }
    }
}

/// A stand-in that publishes `{"pct":40}` under the retention class of its
/// claim and notes the id of its run.
fn publishing_stand_in(run: &Arc<Mutex<Option<Uuid>>>) -> AsyncStandIn {
    let run = Arc::clone(run);
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let run = Arc::clone(&run);
        Box::pin(async move {
            *run.lock().unwrap_or_else(PoisonError::into_inner) = Some(view.task_run_id);
            let value = br#"{"pct":40}"#;
            let args = json!({
                "run": {
                    "id": view.task_run_id.to_string(),
                    "retention_class": view.retention_class_id,
                },
                "name": PUBLISHED_VALUE,
                "value": {"offset": 0, "length": value.len()},
            });
            let call = WireCall {
                meta: serde_json::to_vec(&json!({"op": "publish_from_attempt", "args": args}))
                    .expect("meta"),
                values: value.to_vec(),
            };
            let reply = handle.run_wire(call, ClientFamily::Rust).await;
            assert!(
                matches!(reply, WireReply::Answered { .. }),
                "the publish answers success: {reply:?}"
            );
            StandInResult::Completed(view.input)
        })
    })
}

/// A stand-in attempt in a child workflow tree writes its values under the
/// root of the tree: its task run is a step of a child workflow, so its root
/// is the root workflow run. The values read back through the app, which
/// decodes under the root of the tree, and read as erased once that root is
/// erased.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_attempt_in_a_child_workflow_tree_writes_its_values_under_the_tree_root() {
    let database = TestDatabase::create_empty().await;
    let codec = Arc::new(RootFramedCodec {
        erased: Mutex::new(None),
    });
    let mut inputs = definitions();
    inputs.code.codec = AppCodec::Codec(Arc::clone(&codec) as Arc<dyn ValueCodec>);
    let runtime = runtime_with(inputs, &database).await;
    let task_run = Arc::new(Mutex::new(None));
    runtime
        .with_body(ECHO, publishing_stand_in(&task_run))
        .expect("declared");
    let tree_root = start_flow(&runtime, PARENT_FLOW).await;
    idle(&runtime).await;
    let task_run = task_run
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .expect("the stand-in ran for the step of the child workflow");
    assert_ne!(
        task_run, tree_root,
        "the task run is not its own tree root: it is a step of a child workflow"
    );

    let read = json!({"run": task_run.to_string(), "expected": null, "value": PUBLISHED_VALUE});
    let (answer, values) =
        answered(app_call(&runtime, "read_task_published", read.clone(), &[]).await);
    assert_eq!(answer["kind"], "published", "{answer}");
    assert_eq!(
        crate::client::operation_tests::wire_support::slot_bytes(&answer["value"], &values),
        br#"{"pct":40}"#,
        "the value reads back under the tree root"
    );

    *codec.erased.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(CodecRoot::workflow_run(tree_root));
    let record = refused(app_call(&runtime, "read_task_published", read, &[]).await);
    assert_eq!(record["class"], "ValueErased", "{record}");
    runtime.close().await.expect("close");
}

/// The graph [`BOUND_FLOW`]: node 2 takes the value of node 1 as its field
/// `earlier`; both run the echo task.
const BOUND_FLOW: &str = "wf.bound_value";

fn bound_value_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    let mut first = GraphTaskNodeSpec::new(ECHO);
    first.static_input = Some(encode_plain_json_bytes(r#"{"n":1}"#));
    let mut second = GraphTaskNodeSpec::new(ECHO);
    second.input_bindings.push(NodeInputBinding::NodeValue {
        field: "earlier".to_owned(),
        source_step_seq: 1,
    });
    Ok(GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", first, vec![]),
            GraphNodeSpec::task(2, "second", second, vec![GraphEdge::succeeded(1)]),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    })
}

/// The definitions of the test app with the graph [`BOUND_FLOW`], declared as
/// [`GRAPH_FLOW`] is, and with the codec `codec`.
fn definitions_with_a_bound_value(codec: Arc<dyn ValueCodec>) -> TestRuntimeInputs {
    let mut inputs = definitions();
    let mut declared = inputs
        .definitions
        .workflow(GRAPH_FLOW)
        .expect("the graph of the test app")
        .clone();
    declared.name = BOUND_FLOW.to_owned();
    inputs.definitions.workflows.push(declared);
    let mut version = inputs
        .definitions
        .workflow_versions
        .iter()
        .find(|version| version.workflow_name == GRAPH_FLOW)
        .expect("the version of the graph")
        .clone();
    version.workflow_name = BOUND_FLOW.to_owned();
    inputs.definitions.workflow_versions.push(version);
    let key = WorkflowCodeKey {
        name: RegisteredName::new(BOUND_FLOW.to_owned()).expect("a name"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(1)
            .expect("a version"),
    };
    inputs
        .code
        .workflows
        .register_graph(&key, Arc::new(bound_value_graph))
        .expect("the graph registers");
    inputs.code.codec = AppCodec::Codec(codec);
    inputs
}

/// A stand-in that notes the input of each attempt and returns it.
fn input_noting_stand_in(inputs: &Arc<Mutex<Vec<String>>>) -> AsyncStandIn {
    let inputs = Arc::clone(inputs);
    Arc::new(move |_handle: AttemptHandle, view: AttemptView| {
        let inputs = Arc::clone(&inputs);
        Box::pin(async move {
            inputs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(String::from_utf8_lossy(&view.input).into_owned());
            StandInResult::Completed(view.input)
        })
    })
}

/// A graph whose node takes the value of an earlier node runs to its end in an
/// app with a value codec: the worker claims the attempt of the node, decodes
/// its input and gives the body the plain fields.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_takes_the_value_of_an_earlier_node_runs_in_an_app_with_a_value_codec() {
    let database = TestDatabase::create_empty().await;
    let inputs = definitions_with_a_bound_value(Arc::new(SealingCodec));
    let runtime = runtime_with(inputs, &database).await;
    let bodies = Arc::new(Mutex::new(Vec::new()));
    runtime
        .with_body(ECHO, input_noting_stand_in(&bodies))
        .expect("declared");
    let run = start_flow(&runtime, BOUND_FLOW).await;
    idle(&runtime).await;

    let bodies = bodies
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(bodies, [r#"{"n":1}"#, r#"{"earlier":{"n":1}}"#]);
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    runtime.close().await.expect("close");
}

/// A stand-in attempt in a tree whose root is not its own run writes its values
/// under the root of the tree. A rerun is in the tree of its chain: the root is
/// the first run of the chain. The values read back through the app, which
/// decodes under the root of the tree, and read as erased once that root is
/// erased.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_attempt_in_a_rerun_chain_writes_its_values_under_the_chain_root() {
    let database = TestDatabase::create_empty().await;
    let codec = Arc::new(RootFramedCodec {
        erased: Mutex::new(None),
    });
    let mut inputs = definitions();
    inputs.code.codec = AppCodec::Codec(Arc::clone(&codec) as Arc<dyn ValueCodec>);
    let runtime = runtime_with(inputs, &database).await;
    runtime
        .with_body(ECHO, failing_stand_in())
        .expect("declared");
    let tree_root = send_echo(&runtime, b"{}").await;
    idle(&runtime).await;
    assert!(
        end_outcome(&database, tree_root).await.is_some(),
        "the source of the rerun ended"
    );

    let task_run = Arc::new(Mutex::new(None));
    runtime
        .with_body(ECHO, publishing_stand_in(&task_run))
        .expect("declared");
    let rerun = json!({
        "source": tree_root.to_string(),
        "reason": "the stand-in publishes",
    });
    let (answer, _) = answered(app_call(&runtime, "rerun_task_run", rerun, &[]).await);
    idle(&runtime).await;
    let task_run = task_run
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .expect("the stand-in ran for the rerun");
    assert_eq!(task_run.to_string(), answer["run"].as_str().expect("a run"));
    assert_ne!(task_run, tree_root, "the rerun is not its own tree root");

    let read = json!({"run": task_run.to_string(), "expected": null, "value": PUBLISHED_VALUE});
    let (answer, values) =
        answered(app_call(&runtime, "read_task_published", read.clone(), &[]).await);
    assert_eq!(answer["kind"], "published", "{answer}");
    assert_eq!(
        crate::client::operation_tests::wire_support::slot_bytes(&answer["value"], &values),
        br#"{"pct":40}"#,
        "the value reads back under the root of the chain"
    );

    *codec.erased.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(CodecRoot::task_run(tree_root));
    let record = refused(app_call(&runtime, "read_task_published", read, &[]).await);
    assert_eq!(record["class"], "ValueErased", "{record}");
    runtime.close().await.expect("close");
}

fn app_reading_stand_in(observed: &Arc<Mutex<Option<(Uuid, String)>>>) -> AsyncStandIn {
    use perennial_core_model::refusal::TaskRunId;
    use perennial_core_operations::operations::reads::{
        ExpectedDefinition, PublicTaskRunLifecycle, ReadTaskState,
    };

    let observed = Arc::clone(observed);
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let observed = Arc::clone(&observed);
        Box::pin(async move {
            let typed = handle
                .run_app::<ReadTaskState>(ReadTaskState {
                    run: TaskRunId::new(view.task_run_id),
                    expected: ExpectedDefinition::Any,
                })
                .await
                .expect("run_app read_task_state answers");
            assert!(
                matches!(typed.state, PublicTaskRunLifecycle::Live(_)),
                "expected Live state inside attempt, got {:?}",
                typed.state
            );
            let call = WireCall {
                meta: serde_json::to_vec(&json!({
                    "op": "read_task_state",
                    "args": {"run": view.task_run_id.to_string(), "expected": null},
                }))
                .expect("meta"),
                values: Vec::new(),
            };
            let (answer, _) = answered(handle.run_wire(call, ClientFamily::Rust).await);
            let wire_name = answer["run"]["task_name"]
                .as_str()
                .expect("task_name")
                .to_owned();
            *observed.lock().unwrap_or_else(PoisonError::into_inner) =
                Some((typed.run.task_run_id, wire_name));
            StandInResult::Completed(b"\"ok\"".to_vec())
        })
    })
}

/// An attempt inside a `TestRuntime` serves `attempt.app.*` through both typed
/// `AttemptHandle::run_app` and wire `AttemptHandle::run_wire`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_in_a_test_runtime_serves_attempt_app_calls() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let observed: Arc<Mutex<Option<(Uuid, String)>>> = Arc::new(Mutex::new(None));
    runtime
        .with_body(ECHO, app_reading_stand_in(&observed))
        .expect("declared");
    let task_run_id = send_echo(&runtime, b"{}").await;
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, task_run_id).await, Some(1));
    assert_eq!(
        observed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone(),
        Some((task_run_id, ECHO.to_owned()))
    );
    runtime.close().await.expect("close");
}

/// A stand-in that notes the view of each attempt it runs, and fails with
/// `FAKE`, so that the run can be rerun.
fn view_noting_failing_stand_in(views: &Arc<Mutex<Vec<AttemptView>>>) -> AsyncStandIn {
    let views = Arc::clone(views);
    Arc::new(move |_handle: AttemptHandle, view: AttemptView| {
        let views = Arc::clone(&views);
        Box::pin(async move {
            views
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(view);
            StandInResult::Failed(StandInFailure {
                error_code: "FAKE".to_owned(),
                error_message: None,
                error_data: None,
            })
        })
    })
}

/// The id of the run that an answer of `rerun_task_run` names.
async fn rerun_of(runtime: &TestRuntime, source: Uuid) -> Uuid {
    let rerun = json!({"source": source.to_string(), "reason": "again"});
    let (answer, _) = answered(app_call(runtime, "rerun_task_run", rerun, &[]).await);
    answer["run"]
        .as_str()
        .and_then(|text| Uuid::parse_str(text).ok())
        .expect("the answer names the run")
}

/// A rerun of a rerun is claimed and runs: the claim reads the first run of its
/// chain from the row of the run, not from its direct source (which is a rerun
/// itself). The view of each attempt names what made it: the caller for the
/// first run, the run it reruns for a rerun. A rerun starts a new tree, so its
/// root origin is its own origin; the operation key is the one of the first run
/// of the chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_of_a_rerun_runs_and_its_attempt_sees_the_run_it_reruns_as_its_origin() {
    use perennial_core_model::core::task::lineage::AttemptOrigin;
    use perennial_core_model::refusal::{RunId, TaskRunId};

    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let views = Arc::new(Mutex::new(Vec::new()));
    runtime
        .with_body(ECHO, view_noting_failing_stand_in(&views))
        .expect("declared");
    let first = send_echo(&runtime, b"{}").await;
    idle(&runtime).await;
    let second = rerun_of(&runtime, first).await;
    idle(&runtime).await;
    let third = rerun_of(&runtime, second).await;
    idle(&runtime).await;

    let origins: Vec<(Uuid, AttemptOrigin, AttemptOrigin, Uuid)> = views
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|view| {
            (
                view.task_run_id,
                view.origin.clone(),
                view.root_origin.clone(),
                view.operation_key,
            )
        })
        .collect();
    let rerun_of_task = |id: Uuid| AttemptOrigin::RerunOf {
        source: RunId::Task(TaskRunId::new(id)),
    };
    let expected = [
        (first, AttemptOrigin::SentByCaller),
        (second, rerun_of_task(first)),
        (third, rerun_of_task(second)),
    ]
    .map(|(run, origin)| (run, origin.clone(), origin, first));
    assert_eq!(origins, expected);
    runtime.close().await.expect("close");
}
