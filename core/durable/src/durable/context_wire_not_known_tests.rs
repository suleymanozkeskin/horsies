//! A context call whose run location names no retention class
//! (`LocationRetentionWire::NotKnown`) finds the run by its id in any class, on
//! the wire of each of the seven calls that carry a location (`read_other_run`,
//! `wait_first`, `wait_all`, `signal`, `request_end`, `command_workflow_run`,
//! `cancel_task_run`). A run that is missing or purged is recorded as absent by
//! the reads and the waits, and the commands are refused.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use super::tests::DurableFixture;
use super::{
    run_hosted_wake_up, DurableBodyResult, DurableRunOptions, DurableSleepRequest,
    DurableTurnOutcome, DurableWakeUpReport,
};
use crate::host::{AppCode, DurableBody, DurableBodyFuture, DurableContextHandle, HostedCode};
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, RetentionClassDeclaration, RetentionFamily, RetentionKind,
};
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::id_texts::ChangeTokenText;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::wire::write::WireOut;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const WAKE_UP_WAIT: Duration = Duration::from_secs(30);

struct NotKnownEnv {
    fx: DurableFixture,
    wf_other_rc_id: i16,
    task_other_rc_id: i16,
}

impl NotKnownEnv {
    async fn new() -> Self {
        let fx = DurableFixture::new().await;
        let wf_30 = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 30 },
        };
        let task_30 = RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 30 },
        };
        let mut client = perennial_core_store::test_support::connect(fx.db.url()).await;
        let ids = register_worker(
            &mut client,
            &RegistrationRequest {
                worker: WorkerIdentity {
                    pid: 7797,
                    hostname: "notknown-test".to_owned(),
                    process_name: "notknown-test-worker".to_owned(),
                    capabilities: vec![1, 2, 3],
                    death_span: TEST_DEATH_SPAN,
                    settle_span: TEST_SETTLE_SPAN,
                    claim_lease: TEST_CLAIM_LEASE,
                    configuration:
                        perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
                },
                prefetch_buffer: 0,
                retention_classes: vec![wf_30, task_30],
                error_codes: vec![],
                queues: vec![],
                run_limits: vec![],
                tasks: vec![],
                workflows: vec![],
                workflow_versions: vec![],
                code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
                cluster_settings: ClusterSettingsDeclaration {
                    stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(8_388_608),
                    cluster_cap: None,
                    worker_snapshot_days: 7,
                    incident_record_days: 30,
                    request_record_days: 1,
                    batches_at_once: 4,
                    lock_entries_for_other_apps:
                        perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
                    suspected_tasks:
                        perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
                },
            },
        )
        .await
        .expect("register 30-day retention classes");
        ensure_partition_coverage(&fx.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("ensure partition coverage for 30-day classes");
        fx.db
            .client()
            .execute(
                "INSERT INTO perennial.perennial_workflow_version_waits \
                    (workflow_version_id, edge_kind, target_kind, target_id) \
                 SELECT $1, 2::smallint, 1::smallint, task_name_id \
                 FROM perennial.perennial_task_names WHERE name = 'work.echo'",
                &[&fx.parent_vid],
            )
            .await
            .expect("register observed_definitions edge for work.echo");
        Self {
            fx,
            wf_other_rc_id: ids.retention_classes[&wf_30],
            task_other_rc_id: ids.retention_classes[&task_30],
        }
    }

    async fn start_child_in_other_class(&self) -> Uuid {
        let item =
            WorkflowStartItem::new("dur.child", Some(1), self.wf_other_rc_id, b"{}".to_vec());
        let prepared =
            prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("prepare");
        let started = start_workflow(
            &self.fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .expect("start child");
        match started.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        }
    }

    async fn send_task_in_other_class(&self) -> Uuid {
        let item = TaskSendItem::new("work.echo", self.task_other_rc_id, b"1".to_vec());
        let prepared =
            prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare task send");
        let out = send_task(
            &self.fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send task");
        match out.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    async fn purge_range_of(&self, retention_class_id: i16, id: Uuid) {
        let row = self
            .fx
            .db
            .client()
            .query_one(
                "SELECT range_id, lower_id FROM perennial.perennial_partition_ranges \
                 WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
                &[&retention_class_id, &id],
            )
            .await
            .expect("find covering range");
        let range_id: i32 = row.get(0);
        let lower_id: Uuid = row.get(1);
        self.fx
            .db
            .client()
            .execute(
                "UPDATE perennial.perennial_partition_ranges \
                 SET state = 2, closed_at = perennial.perennial_now(), purged_at = perennial.perennial_now() \
                 WHERE range_id = $1",
                &[&range_id],
            )
            .await
            .expect("mark range purged");
        if retention_class_id == self.wf_other_rc_id {
            let lower_date =
                perennial_core_store::history::periods::uuid_utc_date(lower_id).expect("date");
            let leaf = perennial_core_store::history::ddl::runtime_names::period_leaf_name(
                "perennial_workflow_runs",
                retention_class_id,
                lower_date,
            )
            .expect("leaf name");
            self.fx
                .db
                .client()
                .batch_execute(&format!("DROP TABLE perennial.{} CASCADE;", leaf.as_str()))
                .await
                .expect("drop purged workflow leaf table");
        }
    }

    async fn run_parent(&self, body: &dyn DurableBody) -> DurableWakeUpReport {
        let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
        let begun: BegunWakeUp = self
            .fx
            .claim_and_begin(self.fx.parent_route_id, self.fx.parent_vid)
            .await;
        let options = DurableRunOptions::for_test_url(self.fx.db.url());
        let run = run_hosted_wake_up(
            Arc::clone(&self.fx.pool),
            StatementLog::Off,
            &begun,
            &options,
            HostedCode::of_test(code),
            body,
        );
        tokio::time::timeout(WAKE_UP_WAIT, run)
            .await
            .expect("wake-up ends in time")
            .expect("wake-up runs")
    }
}

fn plain_call(meta: &Value) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(meta).expect("serialize meta"),
        values: Vec::new(),
    }
}

fn answer_json(reply: WireReply) -> Value {
    match reply {
        WireReply::Answered { meta, .. } => {
            let doc: Value = serde_json::from_slice(&meta).expect("answer JSON");
            doc["answer"].clone()
        }
        WireReply::Refused { meta } => {
            panic!(
                "expected Answered, got Refused: {}",
                String::from_utf8_lossy(&meta)
            );
        }
    }
}

/// What the refs of a set of calls say of the definitions of their runs.
#[derive(Clone, Copy)]
struct Refs {
    workflow: &'static str,
    task: &'static str,
}

/// Refs that name the definitions of the runs of these tests.
const OF_THE_RUNS: Refs = Refs {
    workflow: r#"{"definition": {"kind": "named", "name": "dur.child"}, "form": "DURABLE_FUNCTION"}"#,
    task: r#"{"kind": "named", "name": "work.echo"}"#,
};

/// Refs that were made from an id alone.
const OF_IDS: Refs = Refs {
    workflow: r#"{"definition": {"kind": "not_known"}, "form": "DURABLE_FUNCTION"}"#,
    task: r#"{"kind": "not_known"}"#,
};

/// Refs of other definitions, which the version of the caller lists.
const OF_OTHERS: Refs = Refs {
    workflow: r#"{"definition": {"kind": "named", "name": "dur.parent"}, "form": "DURABLE_FUNCTION"}"#,
    task: r#"{"kind": "named", "name": "work.other"}"#,
};

/// Refs of an id alone whose type names the other workflow form.
const OF_GRAPHS: Refs = Refs {
    workflow: r#"{"definition": {"kind": "not_known"}, "form": "GRAPH"}"#,
    task: r#"{"kind": "not_known"}"#,
};

impl Refs {
    fn workflow(self) -> Value {
        serde_json::from_str(self.workflow).expect("a workflow ref")
    }

    fn task(self) -> Value {
        serde_json::from_str(self.task).expect("a task ref")
    }
}

/// A member that waits on `fact` of the run `wf_id` after `after`.
fn workflow_member(wf_id: Uuid, refs: Refs, fact: &Value, after: &Value) -> Value {
    json!({
        "kind": "change",
        "member": {
            "kind": "observe",
            "watched": {
                "kind": "workflow_run",
                "run": {"workflow_run_id": wf_id, "retention": {"kind": "not_known"}},
                "expected": refs.workflow(),
                "fact": fact,
            },
            "after": after,
        },
    })
}

fn observe_wait_member(wf_id: Uuid, refs: Refs) -> Value {
    let nothing = json!({"kind": "not_seen_yet"});
    workflow_member(wf_id, refs, &json!({"kind": "state"}), &nothing)
}

fn seven_plain_calls(wf_id: Uuid, task_id: Uuid, refs: Refs) -> Vec<(&'static str, Value)> {
    let wf_loc = json!({"workflow_run_id": wf_id, "retention": {"kind": "not_known"}});
    let task_loc = json!({"task_run_id": task_id, "retention": {"kind": "not_known"}});
    let until = json!({"kind": "bound", "target": {"kind": "after_duration", "duration_micros": 60_000_000}});
    let member = observe_wait_member(wf_id, refs);
    let (workflow, task) = (refs.workflow(), refs.task());
    vec![
        (
            "read_wf",
            json!({"call": "read_other_run", "target": {"kind": "workflow_run", "run": wf_loc, "expected": workflow}, "what": {"kind": "state"}}),
        ),
        (
            "read_task",
            json!({"call": "read_other_run", "target": {"kind": "task_run", "run": task_loc, "expected": task}, "what": {"kind": "state"}}),
        ),
        (
            "wait_first_wf",
            json!({"call": "wait_first", "members": [member], "until": until, "others": "LET_RUN"}),
        ),
        (
            "wait_all_wf",
            json!({"call": "wait_all", "members": [member], "early": [], "until": until}),
        ),
        (
            "command_pause",
            json!({"call": "command_workflow_run", "target": wf_loc, "expected": workflow, "action": {"kind": "pause"}, "reason": "not-known-test"}),
        ),
        (
            "command_resume",
            json!({"call": "command_workflow_run", "target": wf_loc, "expected": workflow, "action": {"kind": "resume"}, "reason": "not-known-test"}),
        ),
        (
            "request_end",
            json!({"call": "request_end", "target": wf_loc, "expected": workflow, "window": 60_000_000, "reason": "not-known-test"}),
        ),
        (
            "cancel_task",
            json!({"call": "cancel_task_run", "target": task_loc, "expected": task, "scope": "STOP_IF_RUNNING", "reason": "not-known-test"}),
        ),
    ]
}

async fn call_all_seven(
    ctx: &DurableContextHandle,
    wf_id: Uuid,
    task_id: Uuid,
    refs: Refs,
) -> Vec<(&'static str, Value)> {
    let mut out = Vec::new();
    let mut bytes = WireOut::new();
    let payload = bytes.slot(b"{\"ok\":true}");
    let sig_reply = ctx
        .dispatch_wire_bytes(WireCall {
            meta: serde_json::to_vec(&json!({
                "call": "signal",
                "target": {"workflow_run_id": wf_id, "retention": {"kind": "not_known"}},
                "expected": {"definition": {"kind": "named", "name": "dur.child"}, "form": "DURABLE_FUNCTION"},
                "signal_name": "approval",
                "payload": payload,
                "match_key": {"declared": "NOT_TAKEN", "key": null},
                "dedup": {"kind": "by_request_id"},
                "request_id": mint_task_id().expect("mint request id"),
            }))
            .expect("signal meta"),
            values: bytes.into_values(),
        })
        .await;
    out.push(("signal", answer_json(sig_reply)));
    for (label, meta) in seven_plain_calls(wf_id, task_id, refs) {
        out.push((
            label,
            answer_json(ctx.dispatch_wire_bytes(plain_call(&meta)).await),
        ));
    }
    out
}

fn find<'a>(answers: &'a [(&'static str, Value)], name: &str) -> &'a Value {
    &answers
        .iter()
        .find(|(label, _)| *label == name)
        .unwrap_or_else(|| panic!("missing answer for {name}"))
        .1
}

#[tokio::test]
async fn not_known_locates_runs_in_another_retention_class_across_all_seven_calls() {
    assert_each_call_finds_its_run(OF_THE_RUNS).await;
}

#[tokio::test]
async fn a_ref_of_an_id_alone_finds_its_run_in_each_call_and_reads_its_definition_from_the_row() {
    assert_each_call_finds_its_run(OF_IDS).await;
}

async fn assert_each_call_finds_its_run(refs: Refs) {
    let env = NotKnownEnv::new().await;
    let wf_id = env.start_child_in_other_class().await;
    let task_id = env.send_task_in_other_class().await;
    let _parent = env.fx.start_parent(b"{}").await;
    let answers: Arc<Mutex<Vec<(&'static str, Value)>>> = Arc::default();
    let body = {
        let answers = Arc::clone(&answers);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let answers = Arc::clone(&answers);
            Box::pin(async move {
                let got = call_all_seven(&ctx, wf_id, task_id, refs).await;
                *answers.lock().expect("lock") = got;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        }
    };
    let report = env.run_parent(&body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let got = answers.lock().expect("lock");
    assert_eq!(find(&got, "signal")["kind"], "accepted", "{got:?}");
    assert_eq!(
        find(&got, "signal")["sent"]["receiver"]["retention"],
        json!({"kind": "days", "days": 30}),
        "signal answer carries resolved retention, never not_known"
    );
    assert_eq!(find(&got, "read_wf")["kind"], "workflow_state", "{got:?}");
    assert_eq!(find(&got, "read_task")["kind"], "task_state", "{got:?}");
    assert_eq!(find(&got, "wait_first_wf")["kind"], "changed", "{got:?}");
    assert_eq!(
        find(&got, "wait_first_wf")["answer"]["kind"],
        "observed",
        "{got:?}"
    );
    assert_eq!(find(&got, "wait_all_wf")["kind"], "all_ended", "{got:?}");
    assert_eq!(
        find(&got, "wait_all_wf")["members"][0]["answer"]["kind"],
        "observed",
        "{got:?}"
    );
    assert_eq!(find(&got, "command_pause")["kind"], "answered", "{got:?}");
    assert_eq!(
        find(&got, "command_pause")["answer"]["kind"],
        "applied",
        "{got:?}"
    );
    assert_eq!(find(&got, "command_resume")["kind"], "answered", "{got:?}");
    assert_eq!(
        find(&got, "command_resume")["answer"]["kind"],
        "applied",
        "{got:?}"
    );
    assert_eq!(find(&got, "request_end")["kind"], "answered", "{got:?}");
    assert_eq!(
        find(&got, "request_end")["answer"]["kind"],
        "recorded",
        "{got:?}"
    );
    assert_eq!(find(&got, "cancel_task")["kind"], "applied", "{got:?}");
}

fn assert_absent_answers(got: &[(&'static str, Value)], expected: &str) {
    let upper = expected.to_ascii_uppercase();
    assert_eq!(find(got, "signal")["kind"], "refused", "{got:?}");
    assert_eq!(find(got, "signal")["refusal"]["kind"], "absent", "{got:?}");
    assert_eq!(find(got, "signal")["refusal"]["reason"], upper, "{got:?}");
    assert_eq!(find(got, "read_wf")["kind"], "refused", "{got:?}");
    assert_eq!(find(got, "read_wf")["refusal"]["kind"], expected, "{got:?}");
    assert_eq!(find(got, "read_task")["kind"], "refused", "{got:?}");
    assert_eq!(
        find(got, "read_task")["refusal"]["kind"],
        expected,
        "{got:?}"
    );
    assert_eq!(find(got, "wait_first_wf")["kind"], "changed", "{got:?}");
    assert_eq!(
        find(got, "wait_first_wf")["answer"]["kind"],
        "refused",
        "{got:?}"
    );
    assert_eq!(
        find(got, "wait_first_wf")["answer"]["refusal"]["kind"],
        expected,
        "{got:?}"
    );
    assert_eq!(find(got, "wait_all_wf")["kind"], "all_ended", "{got:?}");
    assert_eq!(
        find(got, "wait_all_wf")["members"][0]["answer"]["kind"],
        "refused",
        "{got:?}"
    );
    assert_eq!(
        find(got, "wait_all_wf")["members"][0]["answer"]["refusal"]["kind"],
        expected,
        "{got:?}"
    );
    assert_eq!(find(got, "command_pause")["kind"], "absent", "{got:?}");
    assert_eq!(find(got, "command_pause")["reason"], upper, "{got:?}");
    assert_eq!(find(got, "request_end")["kind"], "absent", "{got:?}");
    assert_eq!(find(got, "request_end")["reason"], upper, "{got:?}");
    assert_eq!(find(got, "cancel_task")["kind"], "absent", "{got:?}");
    assert_eq!(find(got, "cancel_task")["reason"], upper, "{got:?}");
}

async fn assert_absent_case(purged: bool, expected: &str) {
    let env = NotKnownEnv::new().await;
    let wf_id = if purged {
        let id = mint_task_id().expect("mint purged wf id");
        env.purge_range_of(env.wf_other_rc_id, id).await;
        id
    } else {
        Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0097)
    };
    let task_id = if purged {
        let id = mint_task_id().expect("mint purged task id");
        env.purge_range_of(env.task_other_rc_id, id).await;
        id
    } else {
        Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0098)
    };
    let _parent = env.fx.start_parent(b"{}").await;
    let answers: Arc<Mutex<Vec<(&'static str, Value)>>> = Arc::default();
    let body = {
        let answers = Arc::clone(&answers);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let answers = Arc::clone(&answers);
            Box::pin(async move {
                let got = call_all_seven(&ctx, wf_id, task_id, OF_THE_RUNS).await;
                *answers.lock().expect("lock") = got;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        }
    };
    let report = env.run_parent(&body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let got = answers.lock().expect("lock");
    assert_absent_answers(&got, expected);
}

#[tokio::test]
async fn not_known_on_purged_runs_records_absence_for_reads_and_waits_and_refuses_commands() {
    assert_absent_case(true, "run_dropped_by_retention").await;
}

#[tokio::test]
async fn not_known_on_missing_runs_records_absence_for_reads_and_waits_and_refuses_commands() {
    assert_absent_case(false, "run_not_found").await;
}

#[tokio::test]
async fn not_known_recorded_read_replays_after_target_is_purged() {
    let env = NotKnownEnv::new().await;
    let wf_id = env.start_child_in_other_class().await;
    let _parent = env.fx.start_parent(b"{}").await;
    let recorded: Arc<Mutex<Vec<Value>>> = Arc::default();
    let body = {
        let recorded = Arc::clone(&recorded);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let recorded = Arc::clone(&recorded);
            Box::pin(async move {
                let ans = answer_json(
                    ctx.dispatch_wire_bytes(plain_call(&json!({
                        "call": "read_other_run",
                        "target": {
                            "kind": "workflow_run",
                            "run": {"workflow_run_id": wf_id, "retention": {"kind": "not_known"}},
                            "expected": OF_THE_RUNS.workflow(),
                        },
                        "what": {"kind": "state"},
                    })))
                    .await,
                );
                recorded.lock().expect("lock").push(ans);
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"replayed\"".to_vec()))
            })
        }
    };
    let first = env.run_parent(&body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );
    env.purge_range_of(env.wf_other_rc_id, wf_id).await;
    env.fx
        .db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("advance clock");
    let second = env.run_parent(&body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        second.outcome
    );
    let seen = recorded.lock().expect("lock");
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0]["kind"], "workflow_state", "{seen:?}");
    assert_eq!(seen[1], seen[0], "replay must return the recorded answer");
}

/// The answers that a body gets for `calls`, made one after the other. The run
/// completes.
async fn answers_of(env: &NotKnownEnv, calls: Vec<Value>) -> Vec<Value> {
    let _parent = env.fx.start_parent(b"{}").await;
    let answers: Arc<Mutex<Vec<Value>>> = Arc::default();
    let calls = Arc::new(calls);
    let body = {
        let answers = Arc::clone(&answers);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let (answers, calls) = (Arc::clone(&answers), Arc::clone(&calls));
            Box::pin(async move {
                for call in calls.iter() {
                    let answer = answer_json(ctx.dispatch_wire_bytes(plain_call(call)).await);
                    answers.lock().expect("lock").push(answer);
                }
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        }
    };
    let report = env.run_parent(&body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let answers = answers.lock().expect("lock").clone();
    answers
}

/// Lets the version of the caller wait on the workflow `name`.
async fn list_workflow(env: &NotKnownEnv, name: &str) {
    env.fx
        .db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_workflow_version_waits \
                (workflow_version_id, edge_kind, target_kind, target_id) \
             SELECT $1, 2::smallint, 2::smallint, workflow_id \
             FROM perennial.perennial_workflows WHERE name = $2 \
             ON CONFLICT DO NOTHING",
            &[&env.fx.parent_vid, &name],
        )
        .await
        .expect("list the workflow");
}

/// A command through a ref of another definition is refused and changes
/// nothing: the run is active and the task run waits after the calls.
async fn assert_each_call_on_a_run_is_refused(refs: Refs, found_task: Option<&str>) {
    let env = NotKnownEnv::new().await;
    list_workflow(&env, "dur.parent").await;
    let wf_id = env.start_child_in_other_class().await;
    let task_id = env.send_task_in_other_class().await;
    let named = seven_plain_calls(wf_id, task_id, refs);
    let calls: Vec<(&'static str, Value)> = named
        .into_iter()
        .filter(|(label, _)| match *label {
            // The version of the caller does not list `work.other`.
            "read_task" => false,
            "cancel_task" => found_task.is_some(),
            _ => true,
        })
        .collect();
    let labels: Vec<&'static str> = calls.iter().map(|(label, _)| *label).collect();
    let answers = answers_of(&env, calls.into_iter().map(|(_, call)| call).collect()).await;
    for (label, answer) in labels.into_iter().zip(answers) {
        let (refusal, found) = match label {
            "wait_first_wf" => (answer["answer"]["refusal"].clone(), "dur.child"),
            "wait_all_wf" => (
                answer["members"][0]["answer"]["refusal"].clone(),
                "dur.child",
            ),
            "cancel_task" => (answer.clone(), found_task.unwrap_or_default()),
            _ => (answer["refusal"].clone(), "dur.child"),
        };
        assert_eq!(
            refusal,
            json!({"kind": "run_of_another_definition", "found": found}),
            "{label}: {answer}"
        );
    }
    let state: i16 = env
        .fx
        .db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&wf_id],
        )
        .await
        .expect("the run row")
        .get(0);
    assert_eq!(
        state,
        perennial_core_model::catalog::WorkflowRunState::Active.to_db_code()
    );
    let ended: i64 = env
        .fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&task_id],
        )
        .await
        .expect("the end rows")
        .get(0);
    assert_eq!(ended, 0, "the refused cancel ended the task run");
}

#[tokio::test]
async fn each_call_on_a_run_of_another_definition_than_its_ref_names_is_refused() {
    assert_each_call_on_a_run_is_refused(OF_OTHERS, Some("work.echo")).await;
}

#[tokio::test]
async fn each_call_on_a_run_of_the_other_workflow_form_than_its_ref_names_is_refused() {
    assert_each_call_on_a_run_is_refused(OF_GRAPHS, None).await;
}

/// One wait for the first of `member`, for at most an hour.
fn wait_for(member: &Value) -> Value {
    json!({
        "call": "wait_first",
        "members": [member],
        "until": {
            "kind": "bound",
            "target": {"kind": "after_duration", "duration_micros": 3_600_000_000_i64},
        },
        "others": "LET_RUN",
    })
}

#[tokio::test]
async fn a_wait_on_a_published_value_that_no_build_registers_answers_that_it_is_not_declared() {
    let env = NotKnownEnv::new().await;
    let wf_id = env.start_child_in_other_class().await;
    let task_id = env.send_task_in_other_class().await;
    let (fact, nothing) = (
        json!({"kind": "published_value", "value_name": "no_such_value"}),
        json!({"kind": "not_seen_yet"}),
    );
    let of_task = json!({
        "kind": "change",
        "member": {
            "kind": "observe",
            "watched": {
                "kind": "task_run",
                "run": {"task_run_id": task_id, "retention": {"kind": "not_known"}},
                "expected": OF_IDS.task(),
                "fact": fact,
            },
            "after": nothing,
        },
    });
    let calls = vec![
        wait_for(&workflow_member(wf_id, OF_THE_RUNS, &fact, &nothing)),
        wait_for(&workflow_member(wf_id, OF_IDS, &fact, &nothing)),
        wait_for(&of_task),
    ];
    let answers = answers_of(&env, calls).await;
    for (answer, definition) in answers.iter().zip(["dur.child", "dur.child", "work.echo"]) {
        assert_eq!(
            answer["answer"]["refusal"],
            json!({
                "kind": "published_value_not_declared",
                "value_name": "no_such_value",
                "definition": definition,
            }),
            "{answer}"
        );
    }
}

/// The wire form of `token`.
fn after(token: ChangeToken) -> Value {
    let text = ChangeTokenText(token.to_bytes().to_vec())
        .to_text()
        .expect("the text of a token");
    json!({"kind": "token", "token": text})
}

#[tokio::test]
async fn a_wait_after_a_token_that_is_not_of_its_run_and_fact_is_refused_at_once() {
    let env = NotKnownEnv::new().await;
    let wf_id = env.start_child_in_other_class().await;
    let state = json!({"kind": "state"});
    let cases = [
        (
            after(ChangeToken::of_state_change_seq(Uuid::from_u128(9), 1)),
            "ANOTHER_RUN",
        ),
        (
            after(ChangeToken::of_published(wf_id, 1, 1)),
            "OF_PUBLISHED_VALUE",
        ),
        (json!({"kind": "not_readable"}), "NOT_READABLE"),
    ];
    let calls = cases
        .iter()
        .map(|(after, _)| wait_for(&workflow_member(wf_id, OF_THE_RUNS, &state, after)))
        .collect();
    let answers = answers_of(&env, calls).await;
    for (answer, (_, cause)) in answers.iter().zip(&cases) {
        assert_eq!(
            answer["answer"]["refusal"],
            json!({"kind": "token_of_another_run", "cause": cause}),
            "{answer}"
        );
    }
}

/// The parent is at the nesting depth limit, so its child is refused. The start
/// tells the refusal in the first run of the body and in the replay.
#[tokio::test]
async fn the_start_of_a_refused_child_tells_the_refusal_and_a_replay_tells_the_same() {
    let env = NotKnownEnv::new().await;
    let parent = env.fx.start_parent(b"{}").await;
    perennial_core_store::test_support::set_run_depth(env.fx.db.client(), parent, 32).await;
    let answers: Arc<Mutex<Vec<Value>>> = Arc::default();
    let body = {
        let answers = Arc::clone(&answers);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let answers = Arc::clone(&answers);
            Box::pin(async move {
                let mut bytes = WireOut::new();
                let input = bytes.slot(b"{}");
                let call = WireCall {
                    meta: serde_json::to_vec(&json!({
                        "call": "start_child",
                        "workflow_name": "dur.child",
                        "plain_input": {"kind": "json", "value": input},
                        "when_parent_ends": "CANCEL",
                        "end_hooks": [],
                    }))
                    .expect("the call"),
                    values: bytes.into_values(),
                };
                let answer = answer_json(ctx.dispatch_wire_bytes(call).await);
                answers.lock().expect("lock").push(answer);
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        }
    };
    let first = env.run_parent(&body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );
    env.fx
        .db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("advance clock");
    let second = env.run_parent(&body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        second.outcome
    );
    let answers = answers.lock().expect("lock");
    assert_eq!(answers.len(), 2);
    assert_eq!(answers[0], answers[1]);
    assert_eq!(
        answers[0]["refused"]["error_code"], "CHILD_DEPTH_LIMIT_REACHED",
        "{answers:?}"
    );
    assert!(answers[0]["child_workflow_run_id"].is_string());
}
