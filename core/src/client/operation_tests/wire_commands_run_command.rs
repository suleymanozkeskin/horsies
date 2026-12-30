//! The commands on one run through `run_wire`: each answers in its wire form,
//! and each bounded argument is refused on its own argument.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::FutureExt;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::client_core::tests::empty_definitions;
use crate::client::operation_tests::wire_commands_test_support::{
    call, client_on, invalid_call_of, quarantine, shape_refused_path, workflow_harness, REASON,
};
use crate::client::operation_tests::wire_sends_test_support::client_with_definitions_and_codec;
use crate::client::operation_tests::wire_support::{answered, refused, WireFixture};
use crate::client::ClientCore;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::config::app_databases::AppDatabasesManifest;
use perennial_core_model::core::defaults::OPERATOR_REASON_MAXIMUM;
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_model::refusal::DefectCause;
use perennial_core_operations::operations::commands::test_kit::defect_of;
use perennial_core_store::test_support::sql;

/// Microseconds in one minute.
const MINUTE_MICROS: i64 = 60_000_000;

#[tokio::test]
async fn a_cancel_of_a_waiting_task_run_answers_command_applied_and_a_second_cancel_is_refused_as_ended(
) {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let args = json!({"run": run.uuid().to_string(), "scope": "STOP_IF_RUNNING", "reason": REASON});
    let (answer, values) = answered(fixture.call("cancel_task_run", args.clone(), &[]).await);
    assert_eq!(answer["effect"], "APPLIED");
    assert!(answer["applied_at"].is_i64(), "{answer}");
    assert!(values.is_empty());
    let record = refused(fixture.call("cancel_task_run", args, &[]).await);
    assert_eq!(record["class"], "RunAlreadyEnded");
    assert_eq!(record["end"], "CANCELLED");
    assert_eq!(record["subject"]["call"], "CANCEL_RUN");
    assert_eq!(
        record["subject"]["target"]["run"]["id"],
        run.uuid().to_string()
    );
}

#[tokio::test]
async fn a_reason_that_is_empty_or_above_its_bound_is_refused_on_the_argument_reason() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    for reason in [String::new(), "x".repeat(OPERATOR_REASON_MAXIMUM + 1)] {
        let args =
            json!({"run": run.uuid().to_string(), "scope": "STOP_IF_RUNNING", "reason": reason});
        let record = refused(fixture.call("cancel_task_run", args, &[]).await);
        assert_eq!(
            invalid_call_of(&record),
            ("TEXT_SIZE_OUT_OF_RANGE", "reason")
        );
    }
}

#[tokio::test]
async fn a_scope_that_the_schema_does_not_list_raises_call_shape_refused_at_the_scope() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let args = json!({"run": run.uuid().to_string(), "scope": "SOMETIMES", "reason": REASON});
    let path = shape_refused_path(&fixture.client, "cancel_task_run", args).await;
    assert!(path.starts_with("args.scope"), "{path}");
}

#[tokio::test]
async fn a_pause_and_a_resume_of_a_workflow_run_answer_the_effect_of_each_copy() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "reason": REASON});
    let (paused, _) = answered(call(&client, "pause_workflow_run", args.clone(), &[]).await);
    assert_eq!(paused["kind"], "applied");
    assert_eq!(paused["effect"], "APPLIED");
    let (again, _) = answered(call(&client, "pause_workflow_run", args.clone(), &[]).await);
    assert_eq!(again["kind"], "already_in_target_state");
    assert!(again.get("applied_at").is_none(), "{again}");
    let (resumed, _) = answered(call(&client, "resume_workflow_run", args, &[]).await);
    assert_eq!(resumed["kind"], "applied");
    assert!(resumed["applied_at"].is_i64(), "{resumed}");
}

#[tokio::test]
async fn a_cancel_of_a_workflow_run_reads_its_running_steps_and_a_later_pause_names_the_state_ending(
) {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let cancel = json!({"form": "ANY", "run": run.to_string(), "running_steps": "LET_RUNNING_STEPS_FINISH", "reason": REASON});
    let (cancelled, _) = answered(call(&client, "cancel_workflow_run", cancel, &[]).await);
    assert_eq!(cancelled["effect"], "APPLIED");
    let pause = json!({"form": "ANY", "run": run.to_string(), "reason": REASON});
    let record = refused(call(&client, "pause_workflow_run", pause, &[]).await);
    assert_eq!(record["class"], "CommandNotAllowedInState");
    assert_eq!(
        record["state"],
        json!({"run_kind": "workflow", "state": "ENDING"})
    );
}

#[tokio::test]
async fn a_fail_of_a_workflow_run_that_stops_its_running_steps_applies() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "running_steps": "STOP_RUNNING_STEPS", "reason": REASON});
    let (failed, _) = answered(call(&client, "fail_workflow_run", args, &[]).await);
    assert_eq!(failed["effect"], "APPLIED");
}

#[tokio::test]
async fn an_unblock_names_the_quarantine_by_the_decimal_text_of_its_seq_and_applies() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let current = quarantine(&harness, run).await;
    let args = json!({ "form": "ANY",
        "run": run.to_string(),
        "quarantine": current.event_seq().to_string(),
        "reason": REASON,
    });
    let (unblocked, _) = answered(call(&client, "unblock_workflow_run", args, &[]).await);
    assert_eq!(unblocked["effect"], "APPLIED");
}

#[tokio::test]
async fn a_quarantine_id_below_one_is_refused_on_the_argument_quarantine() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "quarantine": "0", "reason": REASON});
    let record = refused(call(&client, "unblock_workflow_run", args, &[]).await);
    assert_eq!(
        invalid_call_of(&record),
        ("COUNT_OUT_OF_RANGE", "quarantine")
    );
}

#[tokio::test]
async fn an_end_request_of_a_durable_function_run_answers_the_end_of_its_window() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let args =
        json!({"form": "ANY", "run": run.to_string(), "window": MINUTE_MICROS, "reason": REASON});
    let (recorded, _) = answered(call(&client, "request_workflow_end", args, &[]).await);
    assert_eq!(recorded["effect"], "APPLIED");
    assert_eq!(recorded["earlier_request_kept"], false);
    assert!(recorded["window_ends_at"].is_i64(), "{recorded}");
}

/// The codec of an app whose key service does not answer.
struct CodecWithNoKeyService;

impl ValueCodec for CodecWithNoKeyService {
    fn encode(&self, _data: &[u8], _context: &CodecContext) -> Vec<u8> {
        panic!("the key service does not answer");
    }

    fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        panic!("the key service does not answer");
    }
}

/// The code of the refusal of an end request of `run` with `reason` by
/// `client`, or the cause of the defect that the call raised.
async fn code_of_refused_end_request(
    client: &ClientCore,
    run: Uuid,
    reason: &str,
) -> Result<Value, DefectCause> {
    let args =
        json!({"form": "ANY", "run": run.to_string(), "window": MINUTE_MICROS, "reason": reason});
    let reply = AssertUnwindSafe(call(client, "request_workflow_end", args, &[]))
        .catch_unwind()
        .await;
    reply
        .map(|reply| refused(reply)["code"].clone())
        .map_err(|payload| defect_of(payload).cause)
}

/// The runs that hold an end window.
async fn runs_with_an_end_window(harness: &GraphTestHarness) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE end_window_ends_at IS NOT NULL",
    )
    .fetch_one(harness.db.client())
    .await
    .expect("count the runs with an end window")
}

#[tokio::test]
async fn an_end_request_that_the_value_codec_does_not_encode_is_refused_and_writes_nothing() {
    let harness = workflow_harness().await;
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let client = client_with_definitions_and_codec(
        harness.db.url(),
        AppDatabasesManifest::try_from(BTreeMap::new()).expect("no app database is a valid set"),
        empty_definitions(),
        Arc::new(CodecWithNoKeyService),
    );

    let code = code_of_refused_end_request(&client, run, REASON).await;

    assert_eq!(code, Ok(json!("VALUE_CODEC_REFUSED")));
    assert_eq!(runs_with_an_end_window(&harness).await, 0);
}

#[tokio::test]
async fn an_end_request_whose_reason_passes_the_stored_value_limit_is_refused_and_writes_nothing() {
    let harness = workflow_harness().await;
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let _changed =
        sql::query("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
            .execute(harness.db.client())
            .await
            .expect("register the smallest stored value limit");
    let reason = "x".repeat(OPERATOR_REASON_MAXIMUM);

    let code = code_of_refused_end_request(&client, run, &reason).await;

    assert_eq!(code, Ok(json!("VALUE_OVER_REGISTERED_LIMIT")));
    assert_eq!(runs_with_an_end_window(&harness).await, 0);
}

#[tokio::test]
async fn an_end_window_of_zero_or_below_is_refused_on_the_argument_window() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    for window in [0, -MINUTE_MICROS] {
        let args =
            json!({"form": "ANY", "run": run.to_string(), "window": window, "reason": REASON});
        let record = refused(call(&client, "request_workflow_end", args, &[]).await);
        assert_eq!(
            invalid_call_of(&record),
            ("DURATION_OUT_OF_RANGE", "window")
        );
    }
}

#[tokio::test]
async fn a_version_move_of_a_durable_function_run_answers_the_version_that_it_recorded() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "version": 2, "reason": REASON});
    let (moved, _) = answered(call(&client, "move_workflow_to_version", args, &[]).await);
    assert_eq!(moved["version"], 2);
    assert_eq!(moved["effect"], "APPLIED");
}

#[tokio::test]
async fn a_version_of_zero_or_above_the_signed_sixteen_bit_maximum_is_refused_on_the_argument_version(
) {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    for version in [0, 32_768, 70_000, -1] {
        let args =
            json!({"form": "ANY", "run": run.to_string(), "version": version, "reason": REASON});
        let record = refused(call(&client, "move_workflow_to_version", args, &[]).await);
        assert_eq!(invalid_call_of(&record), ("COUNT_OUT_OF_RANGE", "version"));
    }
}

#[tokio::test]
async fn a_cancel_that_names_another_task_than_the_run_is_refused_with_the_task_found_and_cancels_nothing(
) {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let args = |expected: &str| json!({"run": run.uuid().to_string(), "expected": expected, "scope": "STOP_IF_RUNNING", "reason": REASON});
    let record = refused(
        fixture
            .call("cancel_task_run", args("another_task"), &[])
            .await,
    );
    assert_eq!(record["class"], "RunOfAnotherDefinition");
    assert_eq!(record["found"]["name"], "plain_task");
    assert_eq!(record["found"]["name_kind"], "TASK");
    let (answer, _) = answered(
        fixture
            .call("cancel_task_run", args("plain_task"), &[])
            .await,
    );
    assert_eq!(answer["effect"], "APPLIED");
}

#[tokio::test]
async fn a_command_on_a_workflow_run_that_names_another_workflow_is_refused_and_writes_nothing() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = |expected: &str| json!({"form": "ANY", "run": run.to_string(), "expected": expected, "reason": REASON});
    let record = refused(call(&client, "pause_workflow_run", args("wf.other"), &[]).await);
    assert_eq!(record["class"], "RunOfAnotherDefinition");
    assert_eq!(record["found"]["name"], "wf.main");
    assert_eq!(record["found"]["name_kind"], "WORKFLOW");
    let (paused, _) = answered(call(&client, "pause_workflow_run", args("wf.main"), &[]).await);
    assert_eq!(paused["effect"], "APPLIED");
}

#[tokio::test]
async fn a_command_by_a_ref_of_the_other_workflow_form_is_refused_and_writes_nothing() {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let args = |form: &str, own: Value| {
        let mut args = json!({"run": run.to_string(), "form": form, "reason": REASON});
        let members = own.as_object().expect("an object").clone();
        args.as_object_mut().expect("an object").extend(members);
        args
    };
    let steps = json!({"running_steps": "STOP_RUNNING_STEPS"});
    for (command, own) in [
        ("pause_workflow_run", json!({})),
        ("resume_workflow_run", json!({})),
        ("unblock_workflow_run", json!({"quarantine": "1"})),
        ("request_workflow_end", json!({"window": MINUTE_MICROS})),
        ("move_workflow_to_version", json!({"version": 2})),
        ("fail_workflow_run", steps.clone()),
        ("cancel_workflow_run", steps),
    ] {
        let record = refused(call(&client, command, args("GRAPH", own), &[]).await);
        assert_eq!(record["class"], "RunOfAnotherDefinition", "{command}");
        assert_eq!(record["found"]["name"], "dur.wire", "{command}");
    }
    let own_form = args("DURABLE_FUNCTION", json!({}));
    let (paused, _) = answered(call(&client, "pause_workflow_run", own_form, &[]).await);
    assert_eq!(paused["effect"], "APPLIED");
}

#[tokio::test]
async fn an_end_request_that_names_another_workflow_is_refused_and_one_that_names_its_workflow_applies(
) {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let args = |expected: &str| json!({"form": "ANY", "run": run.to_string(), "expected": expected, "window": MINUTE_MICROS, "reason": REASON});
    let record = refused(call(&client, "request_workflow_end", args("dur.other"), &[]).await);
    assert_eq!(record["class"], "RunOfAnotherDefinition");
    assert_eq!(record["found"]["name"], "dur.wire");
    let (recorded, _) =
        answered(call(&client, "request_workflow_end", args("dur.wire"), &[]).await);
    assert_eq!(recorded["effect"], "APPLIED");
}

/// The stored key text of a value that only a custom codec reads: the header
/// byte `1` and bytes. The client of the tests has no custom codec.
const KEY_TEXT_OF_A_CUSTOM_CODEC: &[u8] = &[1, 0xde, 0xad];

#[tokio::test]
async fn the_definition_check_of_a_task_cancel_reads_no_value_so_an_unreadable_key_does_not_fail_it(
) {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let rows = perennial_core_store::test_support::sql::query(
        "UPDATE perennial.perennial_task_runs SET key_text = $2, key_digest = $3 WHERE id = $1",
    )
    .bind(run.uuid())
    .bind(KEY_TEXT_OF_A_CUSTOM_CODEC)
    .bind(uuid::Uuid::from_u128(5))
    .execute(&fixture.fx.pool)
    .await
    .expect("store a key text that the client codec cannot read")
    .rows_affected();
    assert_eq!(rows, 1);
    let args = json!({
        "run": run.uuid().to_string(),
        "expected": "plain_task",
        "scope": "STOP_IF_RUNNING",
        "reason": REASON,
    });
    let (answer, _) = answered(fixture.call("cancel_task_run", args, &[]).await);
    assert_eq!(answer["effect"], "APPLIED");
}

#[tokio::test]
async fn the_definition_check_of_a_workflow_command_reads_no_value_so_an_unreadable_key_does_not_fail_it(
) {
    let harness = workflow_harness().await;
    let client = client_on(harness.db.url(), IdClock::Wall);
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let stored = perennial_core_store::test_support::connect(harness.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET key_text = $2, key_digest = $3 WHERE id = $1",
            &[&run, &KEY_TEXT_OF_A_CUSTOM_CODEC, &uuid::Uuid::from_u128(5)],
        )
        .await
        .expect("store a key text that the client codec cannot read");
    assert_eq!(stored, 1);
    let args =
        json!({"form": "ANY", "run": run.to_string(), "expected": "wf.main", "reason": REASON});
    let (paused, _) = answered(call(&client, "pause_workflow_run", args, &[]).await);
    assert_eq!(paused["effect"], "APPLIED");
}
