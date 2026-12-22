//! Wire tests for item 97: `LocationRetentionWire::NotKnown` on the seven
//! context calls that carry a run location (`read_other_run`, `wait_first`,
//! `wait_all`, `signal`, `request_end`, `command_workflow_run`,
//! `cancel_task_run`).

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
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::registries::{
    register_worker, ClusterSettingsDeclaration, RegistrationRequest, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, WorkerIdentity, TEST_DEATH_SPAN,
};
use crate::broker::workflow_start::{
    prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
    StartWorkflowItemOutcome, WorkflowStartItem,
};
use crate::core::history::commands::CoverageOptions;
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::registry::task::TaskRegistry;
use crate::host::{AppCode, DurableBody, DurableBodyFuture, DurableContextHandle, HostedCode};
use crate::operations::wire::write::WireOut;
use crate::operations::wire::{WireCall, WireReply};
use crate::workflow_engine::wake_up::BegunWakeUp;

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
        let mut client = crate::test_support::connect(fx.db.url()).await;
        let ids = register_worker(
            &mut client,
            &RegistrationRequest {
                worker: WorkerIdentity {
                    pid: 7797,
                    hostname: "notknown-test".to_owned(),
                    process_name: "notknown-test-worker".to_owned(),
                    capabilities: vec![1, 2, 3],
                    death_span: TEST_DEATH_SPAN,
                },
                prefetch_buffer: 0,
                retention_classes: vec![wf_30, task_30],
                error_codes: vec![],
                queues: vec![],
                run_limits: vec![],
                tasks: vec![],
                workflows: vec![],
                workflow_versions: vec![],
                code_schedules: vec![],
                cluster_settings: ClusterSettingsDeclaration {
                    stored_value_limit: 8_388_608,
                    cluster_cap: None,
                    worker_snapshot_days: 7,
                    incident_record_days: 30,
                    request_record_days: 1,
                    batches_at_once: 4,
                    lock_entries_for_other_apps:
                        crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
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
                "INSERT INTO horsies.horsies_workflow_version_waits \
                    (workflow_version_id, edge_kind, target_kind, target_id) \
                 SELECT $1, 2::smallint, 1::smallint, task_name_id \
                 FROM horsies.horsies_task_names WHERE name = 'work.echo'",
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
                "SELECT range_id, lower_id FROM horsies.horsies_partition_ranges \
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
                "UPDATE horsies.horsies_partition_ranges \
                 SET state = 2, closed_at = horsies.horsies_now(), purged_at = horsies.horsies_now() \
                 WHERE range_id = $1",
                &[&range_id],
            )
            .await
            .expect("mark range purged");
        if retention_class_id == self.wf_other_rc_id {
            let lower_date = crate::core::history::periods::uuid_utc_date(lower_id).expect("date");
            let leaf = crate::core::history::ddl::runtime_names::period_leaf_name(
                "horsies_workflow_runs",
                retention_class_id,
                lower_date,
            )
            .expect("leaf name");
            self.fx
                .db
                .client()
                .batch_execute(&format!("DROP TABLE horsies.{} CASCADE;", leaf.as_str()))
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
            HostedCode {
                code,
                database_app: super::database_step_app_database(),
                ids: crate::client::IdClock::Wall,
            },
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

fn observe_wait_member(wf_id: Uuid) -> Value {
    json!({
        "kind": "change",
        "member": {
            "kind": "observe",
            "watched": {
                "kind": "workflow_run",
                "run": {"workflow_run_id": wf_id, "retention": {"kind": "not_known"}},
                "fact": {"kind": "state"},
            },
            "after": {"kind": "not_seen_yet"},
        },
    })
}

fn seven_plain_calls(wf_id: Uuid, task_id: Uuid) -> Vec<(&'static str, Value)> {
    let wf_loc = json!({"workflow_run_id": wf_id, "retention": {"kind": "not_known"}});
    let task_loc = json!({"task_run_id": task_id, "retention": {"kind": "not_known"}});
    let until = json!({"kind": "bound", "target": {"kind": "after_duration", "duration_micros": 60_000_000}});
    let member = observe_wait_member(wf_id);
    vec![
        (
            "read_wf",
            json!({"call": "read_other_run", "target": {"kind": "workflow_run", "run": wf_loc, "workflow_name": "dur.child"}, "what": {"kind": "state"}}),
        ),
        (
            "read_task",
            json!({"call": "read_other_run", "target": {"kind": "task_run", "run": task_loc, "task_name": "work.echo"}, "what": {"kind": "state"}}),
        ),
        (
            "wait_first_wf",
            json!({"call": "wait_first", "members": [member], "until": until}),
        ),
        (
            "wait_all_wf",
            json!({"call": "wait_all", "members": [member], "early": [], "until": until}),
        ),
        (
            "command_pause",
            json!({"call": "command_workflow_run", "target": wf_loc, "action": {"kind": "pause"}, "reason": "not-known-test"}),
        ),
        (
            "command_resume",
            json!({"call": "command_workflow_run", "target": wf_loc, "action": {"kind": "resume"}, "reason": "not-known-test"}),
        ),
        (
            "request_end",
            json!({"call": "request_end", "target": wf_loc, "window": 60_000_000, "reason": "not-known-test"}),
        ),
        (
            "cancel_task",
            json!({"call": "cancel_task_run", "target": task_loc, "scope": "STOP_IF_RUNNING", "reason": "not-known-test"}),
        ),
    ]
}

async fn call_all_seven(
    ctx: &DurableContextHandle,
    wf_id: Uuid,
    task_id: Uuid,
) -> Vec<(&'static str, Value)> {
    let mut out = Vec::new();
    let mut bytes = WireOut::new();
    let payload = bytes.slot(b"{\"ok\":true}");
    let sig_reply = ctx
        .dispatch_wire_bytes(WireCall {
            meta: serde_json::to_vec(&json!({
                "call": "signal",
                "target": {"workflow_run_id": wf_id, "retention": {"kind": "not_known"}},
                "expected_workflow_name": "dur.child",
                "signal_name": "approval",
                "payload": payload,
                "match_key": {"kind": "no_key"},
                "dedup": {"kind": "by_request_id"},
                "request_id": mint_task_id().expect("mint request id"),
            }))
            .expect("signal meta"),
            values: bytes.into_values(),
        })
        .await;
    out.push(("signal", answer_json(sig_reply)));
    for (label, meta) in seven_plain_calls(wf_id, task_id) {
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
                let got = call_all_seven(&ctx, wf_id, task_id).await;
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
        find(got, "wait_first_wf")["answer"]["refusal"],
        upper,
        "{got:?}"
    );
    assert_eq!(find(got, "wait_all_wf")["kind"], "all_ended", "{got:?}");
    assert_eq!(
        find(got, "wait_all_wf")["members"][0]["answer"]["kind"],
        "refused",
        "{got:?}"
    );
    assert_eq!(
        find(got, "wait_all_wf")["members"][0]["answer"]["refusal"],
        upper,
        "{got:?}"
    );
    assert_eq!(find(got, "command_pause")["kind"], "absent", "{got:?}");
    assert_eq!(find(got, "command_pause")["reason"], upper, "{got:?}");
    assert_eq!(find(got, "request_end")["kind"], "absent", "{got:?}");
    assert_eq!(find(got, "request_end")["reason"], upper, "{got:?}");
    assert_eq!(find(got, "cancel_task")["kind"], "absent", "{got:?}");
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
                let got = call_all_seven(&ctx, wf_id, task_id).await;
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
                            "workflow_name": "dur.child",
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
            "SELECT horsies.horsies_test_clock_advance(interval '61 seconds')",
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
