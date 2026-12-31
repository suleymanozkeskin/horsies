//! A generated test over every operation type of the wire: the reply of the
//! call is armed to get lost on a test runtime, the call runs through the one
//! fault seam of `dispatch`, and its answer is the lost reply form of the
//! operation (design 3.5 and D8).
//!
//! - A read answers `TransientError(DATABASE_CONNECTION_LOST)`.
//! - A value-setting call and a feed call answers `OutcomeUnknownCallAgain`.
//! - A creating call answers `OutcomeUnknown`; `app.repeat` with its lost call
//!   text answers the first copy.
//! - A command, a schedule create and a schedule fire answers
//!   `OutcomeUnknownReadsTheState`, with no text for a repeat.
//! - A call in the caller's transaction answers `CallerTransactionFailed`
//!   with a lost connection.
//!
//! The case tables name every operation of
//! [`OPERATION_SCHEMAS`](crate::client::operation_list::OPERATION_SCHEMAS); a test
//! fails for an operation that has no case, so a new operation needs one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use serde_json::{json, Value};
use uuid::Uuid;

use super::tests::{
    app_call, app_call_within, idle, runtime_on, send_args, start_args, start_flow, ECHO,
    FAIL_FLOW, FAIL_TASK, LIMIT, PANIC_FLOW, PUBLISHED_VALUE, SHORT_GIVE_UP_MICROS, SLEEP_FLOW,
    TASK_FLOW,
};
use super::*;
use crate::client::operation_list::OPERATION_SCHEMAS;
use crate::client::operation_tests::wire_sends_test_support::{
    key, run_of, slot, task as task_json, task_item, whole, workflow_item,
};
use crate::client::operation_tests::wire_support::{answered, refused};
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_model::catalog::CodeEnum;
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::id_texts::{ChangeTokenText, FeedPositionText, WorkerIdText};
use perennial_core_operations::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_operations::operations::wire::schema::WireEntry;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};

/// The module runs in a process of its own: a client call is refused in a
/// process that an in-process child host test marked as one that runs task
/// bodies.
const OWN_PROCESS: OwnProcess = OwnProcess::of_module("test_runtime::lost_reply_tests", "lr_");

/// The stack of the thread that runs a case table: the future of a wire call
/// is large in a debug build.
const BIG_STACK_BYTES: usize = 64 * 1024 * 1024;

/// Runs the test future `make` on a thread and a runtime with a big stack.
fn on_big_stack<Fut>(make: impl FnOnce() -> Fut + Send + 'static)
where
    Fut: std::future::Future<Output = ()>,
{
    let joined = std::thread::Builder::new()
        .stack_size(BIG_STACK_BYTES)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(BIG_STACK_BYTES)
                .enable_all()
                .build()
                .expect("the runtime builds");
            runtime.block_on(make());
        })
        .expect("the thread starts")
        .join();
    if let Err(payload) = joined {
        std::panic::resume_unwind(payload);
    }
}

/// The output of `case`, or the text of its panic.
async fn caught<T, F: std::future::Future<Output = T>>(case: F) -> Result<T, String> {
    use futures::FutureExt;
    match std::panic::AssertUnwindSafe(case).catch_unwind().await {
        Ok(output) => Ok(output),
        Err(payload) => Err(
            match payload.downcast_ref::<perennial_core_model::refusal::PerennialDefect>() {
                Some(defect) => format!("a defect: {}", defect.cause.text()),
                None => payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| {
                        payload
                            .downcast_ref::<&str>()
                            .map(|text| (*text).to_owned())
                    })
                    .unwrap_or_else(|| "a panic that is no text".to_owned()),
            },
        ),
    }
}

const REASON: &str = "a lost reply test";
const ONE_SECOND_MICROS: i64 = 1_000_000;
const ONE_HOUR_MICROS: i64 = 3_600_000_000;

/// What the answer of a lost reply is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lost {
    /// The answer of a lost read: `TransientError(DATABASE_CONNECTION_LOST)`.
    Read,
    /// `OutcomeUnknownCallAgain`.
    CallAgain,
    /// `OutcomeUnknown` of a send, a start, a signal or a rerun.
    Repeat,
    /// `OutcomeUnknownReadsTheState` of a command, a schedule create or a
    /// schedule fire: the same call again is its repair.
    ReadsTheState,
}

/// The lost reply form of each operation of the client wire.
fn form_of(op: &str) -> Lost {
    match op {
        "register_feed_reader"
        | "unregister_feed_reader"
        | "read_feed"
        | "write_output"
        | "publish_from_attempt" => Lost::CallAgain,
        "send_task"
        | "send_task_batch"
        | "rerun_task_run"
        | "start_workflow"
        | "start_workflow_batch"
        | "rerun_workflow_run"
        | "signal_workflow"
        | "signal_or_start_workflow"
        | "repeat" => Lost::Repeat,
        "cancel_task_run"
        | "cancel_workflow_run"
        | "pause_workflow_run"
        | "resume_workflow_run"
        | "unblock_workflow_run"
        | "fail_workflow_run"
        | "request_workflow_end"
        | "move_workflow_to_version"
        | "create_schedule"
        | "change_schedule"
        | "remove_schedule"
        | "pause_schedule"
        | "resume_schedule"
        | "fire_schedule"
        | "pause_queue"
        | "resume_queue"
        | "run_task_alone"
        | "share_task_again"
        | "set_max_open"
        | "drain_worker" => Lost::ReadsTheState,
        _ => Lost::Read,
    }
}

/// A runtime with entities that the cases make fresh as they need them.
struct Fx {
    runtime: TestRuntime,
    database: TestDatabase,
}

impl Fx {
    async fn new() -> Fx {
        let database = TestDatabase::create_empty().await;
        let runtime = runtime_on(&database).await;
        database
            .client()
            .batch_execute(
                "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at) \
                 VALUES (1, 1, pg_current_xact_id()::text::bigint, '{}', '-infinity') ON CONFLICT ((true)) DO NOTHING",
            )
            .await
            .expect("seed the feed counter");
        let pools = runtime.control_pools().expect("pools");
        ensure_partition_coverage(
            pools.pools().main(),
            StatementLog::Off,
            &CoverageOptions::default(),
        )
        .await
        .expect("cover the feed leaves");
        Fx { runtime, database }
    }

    async fn call(&self, op: &str, args: Value, values: &[u8]) -> WireReply {
        app_call(&self.runtime, op, args, values).await
    }

    /// The call `op` with the bound `SHORT_GIVE_UP_MICROS` of its own.
    async fn call_giving_up_soon(&self, op: &str, args: Value, values: &[u8]) -> WireReply {
        app_call_within(&self.runtime, op, args, values, Some(SHORT_GIVE_UP_MICROS)).await
    }

    /// A send of `task` with input `{}`: the id of its run.
    async fn send(&self, task: &str) -> Uuid {
        let args = send_args(task, b"{}", None);
        run_of(&answered(self.call("send_task", args, b"{}").await).0["item"])
    }

    /// A task run that ended completed.
    async fn done_task(&self) -> Uuid {
        let run = self.send(ECHO).await;
        idle(&self.runtime).await;
        run
    }

    /// A task run that waits for a worker.
    async fn pending_task(&self) -> Uuid {
        self.send(ECHO).await
    }

    /// A task run that ended failed.
    async fn failed_task(&self) -> Uuid {
        let run = self.send(FAIL_TASK).await;
        idle(&self.runtime).await;
        run
    }

    /// A durable run that went to its sleep and is active.
    async fn sleeper(&self) -> Uuid {
        let run = start_flow(&self.runtime, SLEEP_FLOW).await;
        idle(&self.runtime).await;
        run
    }

    /// A durable run that ended completed.
    async fn done_flow(&self) -> Uuid {
        let run = start_flow(&self.runtime, TASK_FLOW).await;
        idle(&self.runtime).await;
        run
    }

    /// A durable run that ended failed.
    async fn failed_flow(&self) -> Uuid {
        let run = start_flow(&self.runtime, FAIL_FLOW).await;
        idle(&self.runtime).await;
        run
    }

    /// A run that the engine quarantined, and its quarantine id.
    async fn quarantined(&self) -> (Uuid, i64) {
        let run = start_flow(&self.runtime, PANIC_FLOW).await;
        idle(&self.runtime).await;
        let seq: i64 = self
            .database
            .client()
            .query_one(
                "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("read the quarantine")
            .get(0);
        (run, seq)
    }

    /// A schedule `name` that exists: the first fire time.
    async fn schedule(&self, name: &str) -> i64 {
        let (created, _) = answered(
            self.call("create_schedule", schedule_args(name), SCHEDULE_INPUT)
                .await,
        );
        created["first_fire_at"].as_i64().expect("a fire time")
    }

    /// A feed reader `name` that exists.
    async fn feed_reader(&self, name: &str) {
        let args = json!({"name": name, "start": {"kind": "now"}, "max_lag": ONE_HOUR_MICROS});
        let _registered = answered(self.call("register_feed_reader", args, &[]).await);
    }

    /// The text of a keyed send in the caller's transaction that the caller
    /// committed.
    async fn deferred_call_text(&self) -> String {
        let mut item = task_item(slot(0, 2));
        item["key"] = key("deferred-1");
        let args = json!({"database": {"kind": "engine"},
                          "call": {"task": task_json(ECHO), "item": item}});
        let mut caller = TestCallerTransaction::begin(self.database.url()).await;
        let call = WireCall {
            meta: serde_json::to_vec(&json!({"op": "send_task_in_caller", "args": args}))
                .expect("meta"),
            values: b"{}".to_vec(),
        };
        let reply = self
            .runtime
            .app()
            .run_caller_wire(call, &mut caller, CallForm::Async)
            .await;
        let (answer, _) = answered(reply);
        caller.commit().await;
        answer["outcome"]["call"]["text"]
            .as_str()
            .expect("the text form of the held call")
            .to_owned()
    }

    /// A state change token of `run` that saw its first state change.
    fn state_token(run: Uuid) -> String {
        ChangeTokenText(ChangeToken::of_state_change_seq(run, 1).to_bytes().to_vec())
            .to_text()
            .expect("a token text")
    }

    /// A published value token of `run` that saw the first publish of the
    /// value `PUBLISHED_VALUE` of the owner kind `owner_kind` (1 a task, 2 a
    /// workflow).
    async fn published_token(&self, run: Uuid, owner_kind: i16) -> String {
        let id: i32 = self
            .database
            .client()
            .query_one(
                "SELECT value_name_id FROM perennial.perennial_value_names \
                 WHERE name = $1 AND owner_kind = $2 LIMIT 1",
                &[&PUBLISHED_VALUE, &owner_kind],
            )
            .await
            .expect("read the value name")
            .get(0);
        ChangeTokenText(ChangeToken::of_published(run, id, 1).to_bytes().to_vec())
            .to_text()
            .expect("a token text")
    }

    /// The sent signal `ask-1` to `run`, as a reply wait names it.
    async fn sent_signal(&self, run: Uuid) -> Value {
        let class = super::tests::class_of(&self.runtime, RetentionFamily::Workflow).await;
        let receiver = WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: class,
        };
        let request = SignalSendRequest {
            target: receiver,
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    SLEEP_FLOW.to_owned(),
                ),
            signal_name: super::tests::APPROVAL.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByKey("ask-1".to_owned()),
            request_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
                .expect("an id"),
        };
        let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
        let pools = self.runtime.control_pools().expect("pools");
        let _sent = send_signal(
            pools.pools().main(),
            StatementLog::Off,
            None,
            None,
            &prepared,
        )
        .await
        .expect("the signal is sent");
        json!({
            "receiver": {"workflow_run_id": run.to_string(), "retention_class_id": class},
            "dedup_digest": prepared.dedup_digest().to_string(),
        })
    }
}

const SCHEDULE_INPUT: &[u8] = br#"{"k":"v"}"#;

fn schedule_args(name: &str) -> Value {
    json!({
        "name": name,
        "target": {"kind": "task", "name": ECHO, "priority": null, "deadline_after": null},
        "input": whole(SCHEDULE_INPUT),
        "pattern": {"kind": "interval", "every": "PT1H"},
        "timezone": "UTC",
        "catch_up": 3,
        "retention": {"kind": "days", "count": 14},
        "reason": REASON,
    })
}

fn workflow_ref(name: &str) -> Value {
    json!({"name": name, "version": 1, "form": { "kind": "graph" }})
}

fn signal_of(payload: &Value) -> Value {
    json!({"name": super::tests::APPROVAL, "payload": payload, "match_key": { "declared": "NOT_TAKEN", "key": null }, "dedup_key": null})
}

fn read_args(run: Uuid) -> Value {
    json!({"run": run.to_string(), "expected": null})
}

/// The arguments `args` of a read or a wait of a workflow run: they also name
/// the form of the run.
fn of_any_form(mut args: Value) -> Value {
    args["form"] = json!("ANY");
    args
}

fn page() -> Value {
    json!({"size": 10, "after": null})
}

fn run_reason(run: Uuid) -> Value {
    json!({"form": "ANY", "run": run.to_string(), "reason": REASON})
}

fn wait_args(run: Uuid) -> Value {
    json!({"run": run.to_string(), "expected": null, "max_wait": ONE_SECOND_MICROS})
}

fn named(name: &str) -> Value {
    json!({"name": name, "reason": REASON})
}

/// The arguments of the call `op` and its value bytes, with the entities that
/// it needs made fresh. `None` for an operation that is not a call of the
/// client of this table.
async fn args_of(fx: &Fx, op: &str) -> Option<(Value, Vec<u8>)> {
    let sent = |value: Value, bytes: &[u8]| Some((value, bytes.to_vec()));
    match op {
        "send_task" => sent(send_args(ECHO, b"1", None), b"1"),
        "send_task_batch" => sent(
            json!({"task": task_json(ECHO), "items": [task_item(slot(0, 1))]}),
            b"1",
        ),
        "rerun_task_run" => {
            let source = fx.failed_task().await;
            sent(json!({"source": source.to_string(), "reason": REASON}), b"")
        }
        "start_workflow" => sent(start_args(TASK_FLOW, None), b"{}"),
        "start_workflow_batch" => sent(
            json!({"workflow": workflow_ref(TASK_FLOW), "items": [workflow_item(slot(0, 2))]}),
            b"{}",
        ),
        "rerun_workflow_run" => {
            let source = fx.failed_flow().await;
            sent(json!({"source": source.to_string(), "reason": REASON}), b"")
        }
        "signal_workflow" => {
            let run = fx.sleeper().await;
            sent(
                json!({"run": run.to_string(), "workflow": SLEEP_FLOW, "form": "DURABLE_FUNCTION",
                       "signal": signal_of(&slot(0, 2))}),
                b"{}",
            )
        }
        "signal_or_start_workflow" => {
            let mut item = workflow_item(slot(0, 2));
            item["key"] = key("sos-1");
            let mut signal = signal_of(&slot(2, 2));
            signal["dedup_key"] = json!("sos-1-signal");
            sent(
                json!({"workflow": workflow_ref(SLEEP_FLOW), "item": item, "signal": signal}),
                b"{}{}",
            )
        }
        "task_run_for_key" => {
            let args = send_args(ECHO, b"{}", Some("task-key"));
            let _sent = answered(fx.call("send_task", args, b"{}").await);
            sent(json!({"task": ECHO, "key": "task-key"}), b"")
        }
        "workflow_run_for_key" => {
            let args = start_args(TASK_FLOW, Some("workflow-key"));
            let _started = answered(fx.call("start_workflow", args, b"{}").await);
            sent(json!({"workflow": TASK_FLOW, "key": "workflow-key"}), b"")
        }
        _ => match Box::pin(args_of_reads(fx, op)).await {
            Some(found) => Some(found),
            None => Box::pin(args_of_commands(fx, op)).await,
        },
    }
}

/// The arguments of the reads and the waits.
async fn args_of_reads(fx: &Fx, op: &str) -> Option<(Value, Vec<u8>)> {
    let with = |args: Value| Some((args, Vec::new()));
    match op {
        "read_task_state" | "read_task_input" | "read_attempts" => {
            with(read_args(fx.done_task().await))
        }
        "read_workflow_state" | "read_workflow_input" | "read_run_end_hooks" => {
            with(of_any_form(read_args(fx.done_flow().await)))
        }
        "read_workflow_definition" => with(json!({"run": fx.done_flow().await.to_string()})),
        "read_task_published" => {
            let mut args = read_args(fx.done_task().await);
            args["value"] = json!(PUBLISHED_VALUE);
            with(args)
        }
        "read_workflow_published" => {
            let mut args = of_any_form(read_args(fx.sleeper().await));
            args["value"] = json!(PUBLISHED_VALUE);
            with(args)
        }
        "read_steps" | "read_history" => {
            let mut args = of_any_form(read_args(fx.done_flow().await));
            args["page"] = page();
            with(args)
        }
        "read_step" => {
            let mut args = of_any_form(read_args(fx.done_flow().await));
            args["step"] = json!({"kind": "number", "number": 1});
            args["definition"] = json!({"kind": "task", "name": ECHO});
            with(args)
        }
        "read_step_end_hooks" => {
            let mut args = of_any_form(read_args(fx.done_flow().await));
            args["step"] = json!({"kind": "number", "number": 1});
            with(args)
        }
        _ => args_of_waits(fx, op).await,
    }
}

/// The arguments of the waits.
async fn args_of_waits(fx: &Fx, op: &str) -> Option<(Value, Vec<u8>)> {
    let with = |args: Value| Some((args, Vec::new()));
    match op {
        "wait_task_run" => with(wait_args(fx.done_task().await)),
        "wait_workflow_run" => with(of_any_form(wait_args(fx.done_flow().await))),
        "wait_change" => with(of_any_form(wait_args(fx.sleeper().await))),
        "wait_change_after" => {
            let run = fx.sleeper().await;
            let mut args = of_any_form(wait_args(run));
            args["after"] = json!(Fx::state_token(run));
            with(args)
        }
        "wait_task_published" => {
            let mut args = wait_args(fx.done_task().await);
            args["value"] = json!(PUBLISHED_VALUE);
            with(args)
        }
        "wait_workflow_published" => {
            let mut args = of_any_form(wait_args(fx.sleeper().await));
            args["value"] = json!(PUBLISHED_VALUE);
            with(args)
        }
        "wait_task_published_after" => {
            let run = fx.done_task().await;
            let mut args = wait_args(run);
            args["value"] = json!(PUBLISHED_VALUE);
            args["after"] = json!(fx.published_token(run, 1).await);
            with(args)
        }
        "wait_workflow_published_after" => {
            let run = fx.sleeper().await;
            let mut args = of_any_form(wait_args(run));
            args["value"] = json!(PUBLISHED_VALUE);
            args["after"] = json!(fx.published_token(run, 2).await);
            with(args)
        }
        "wait_output" => {
            let mut args = wait_args(fx.done_task().await);
            args["after"] = json!(null);
            with(args)
        }
        "wait_reply" => {
            let run = fx.sleeper().await;
            with(json!({"sent": fx.sent_signal(run).await, "max_wait": ONE_SECOND_MICROS}))
        }
        "call_answer" => Some((json!({"call": fx.deferred_call_text().await}), Vec::new())),
        _ => None,
    }
}

/// The arguments of the calls on the placement of a task. A task shares its
/// process again only after it ran alone.
async fn args_of_task_placement(fx: &Fx, op: &str) -> Value {
    match op {
        "read_task_placement" => json!({"name": ECHO}),
        "share_task_again" => {
            let _alone = answered(fx.call("run_task_alone", named(ECHO), &[]).await);
            named(ECHO)
        }
        _ => named(ECHO),
    }
}

/// The arguments of the commands, the schedules, the queues, the limits, the
/// feed and the ops calls.
async fn args_of_commands(fx: &Fx, op: &str) -> Option<(Value, Vec<u8>)> {
    let with = |args: Value| Some((args, Vec::new()));
    match op {
        "cancel_task_run" => with(json!({"run": fx.pending_task().await.to_string(),
            "scope": "STOP_IF_RUNNING", "reason": REASON})),
        "cancel_workflow_run" | "fail_workflow_run" => with(json!({ "form": "ANY",
            "run": fx.sleeper().await.to_string(),
            "running_steps": "STOP_RUNNING_STEPS", "reason": REASON})),
        "pause_workflow_run" => with(run_reason(fx.sleeper().await)),
        "resume_workflow_run" => {
            let run = fx.sleeper().await;
            let _paused = answered(fx.call("pause_workflow_run", run_reason(run), &[]).await);
            with(run_reason(run))
        }
        "unblock_workflow_run" => {
            let (run, seq) = fx.quarantined().await;
            with(
                json!({"form": "ANY", "run": run.to_string(), "quarantine": seq.to_string(), "reason": REASON}),
            )
        }
        "request_workflow_end" => {
            with(json!({"form": "ANY", "run": fx.sleeper().await.to_string(),
            "window": 60_000_000_i64, "reason": REASON}))
        }
        "move_workflow_to_version" => {
            with(json!({"form": "ANY", "run": fx.sleeper().await.to_string(),
            "version": 2, "reason": REASON}))
        }
        "create_schedule" => Some((schedule_args("s.create"), SCHEDULE_INPUT.to_vec())),
        "change_schedule" => {
            let _first = fx.schedule("s.change").await;
            Some((schedule_args("s.change"), SCHEDULE_INPUT.to_vec()))
        }
        "remove_schedule" | "pause_schedule" | "read_schedule_state" | "list_schedule_fires" => {
            let name = format!("s.{op}");
            let _first = fx.schedule(&name).await;
            match op {
                "read_schedule_state" => with(json!({"name": name})),
                "list_schedule_fires" => with(json!({"name": name, "page_size": 10,
                    "after": null, "from_at": null, "to_at": null})),
                _ => with(named(&name)),
            }
        }
        "resume_schedule" => {
            let _first = fx.schedule("s.resume").await;
            let _paused = answered(fx.call("pause_schedule", named("s.resume"), &[]).await);
            with(named("s.resume"))
        }
        "fire_schedule" => {
            let first = fx.schedule("s.fire").await;
            with(json!({"name": "s.fire", "fire_time": first, "reason": REASON}))
        }
        "read_queue_state" => with(json!({"name": "default"})),
        "pause_queue" => with(named("default")),
        "resume_queue" => {
            let _paused = answered(fx.call("pause_queue", named("default"), &[]).await);
            with(named("default"))
        }
        "read_task_placement" | "run_task_alone" | "share_task_again" => {
            with(args_of_task_placement(fx, op).await)
        }
        "set_max_open" => with(json!({"name": LIMIT, "max_open": 3, "reason": REASON})),
        "read_limit_state" => with(json!({"name": LIMIT})),
        "list_limit_runs" => with(json!({"name": LIMIT, "key": {"kind": "every_key"},
            "role": null, "page_size": 10, "after": null})),
        _ => Box::pin(args_of_feed_and_ops(fx, op)).await,
    }
}

/// The arguments of the feed and the ops calls.
async fn args_of_feed_and_ops(fx: &Fx, op: &str) -> Option<(Value, Vec<u8>)> {
    let with = |args: Value| Some((args, Vec::new()));
    match op {
        "register_feed_reader" => with(json!({"name": "feed.new", "start": {"kind": "now"},
            "max_lag": ONE_HOUR_MICROS})),
        "unregister_feed_reader" => {
            fx.feed_reader("feed.gone").await;
            with(json!({"name": "feed.gone"}))
        }
        "read_feed" => {
            fx.feed_reader("feed.read").await;
            let after = FeedPositionText::end_of_group(0).to_text().expect("a text");
            with(json!({"name": "feed.read", "after": after, "max_wait": ONE_SECOND_MICROS}))
        }
        "read_feed_position" | "read_health" | "read_database_time" | "check_live" => {
            with(json!({}))
        }
        "list_runs" => with(json!({
            "filter": {"kind": "open_task_runs", "target": {"kind": "every_task"},
                       "states": ["WAITING", "CLAIMED"], "before": null},
            "page_size": 10, "after": null})),
        "drain_worker" => {
            let worker = fx.runtime.registered_ids().await.worker_id;
            with(
                json!({"worker": WorkerIdText(worker).to_text().expect("a text"),
                        "reason": REASON}),
            )
        }
        "read_registered_workflow" => with(json!({"name": TASK_FLOW, "version": null})),
        "replay_test" => with(json!({"max_runs": 10})),
        _ => None,
    }
}

/// The class and the code that a lost reply of `form` answers.
fn assert_lost_form(record: &Value, form: Lost, op: &str) {
    match form {
        Lost::Read => {
            assert_eq!(record["class"], "Transient", "{op}: {record}");
            assert_eq!(record["code"], "DATABASE_CONNECTION_LOST", "{op}: {record}");
        }
        Lost::CallAgain => {
            assert_eq!(record["class"], "OutcomeUnknownCallAgain", "{op}: {record}");
        }
        Lost::Repeat => {
            assert_eq!(record["class"], "OutcomeUnknown", "{op}: {record}");
        }
        Lost::ReadsTheState => {
            assert_eq!(
                record["class"], "OutcomeUnknownReadsTheState",
                "{op}: {record}"
            );
            assert_eq!(
                record["retry"], "SAME_CALL_READS_THE_STATE",
                "{op}: {record}"
            );
            assert!(record.get("lost_call").is_none(), "{op}: {record}");
        }
    }
}

/// Arms the lost reply of `call`, runs `op`, checks the lost form and, for a
/// call that a repeat repairs, checks that `app.repeat` answers the first
/// copy.
async fn lose_and_check(fx: &Fx, op: &str, call: CallName, args: Value, values: &[u8]) {
    let form = form_of(op);
    fx.runtime.lose_reply_until_give_up(call);
    let record = refused(fx.call_giving_up_soon(op, args, values).await);
    assert_lost_form(&record, form, op);
    assert_eq!(
        fx.runtime.lost_reply_armed(),
        None,
        "{op}: the lost reply fired"
    );
    assert_eq!(
        record["subject"]["call"],
        call.wire_value(),
        "{op}: {record}"
    );
    if form == Lost::Repeat {
        let text = record["lost_call"]["text"]
            .as_str()
            .expect("the lost call text");
        let repeat_args = json!({"lost": whole(text.as_bytes())});
        let (repaired, _) = answered(fx.call("repeat", repeat_args, text.as_bytes()).await);
        assert_eq!(repaired["repaired"]["call"], op, "{repaired}");
        assert_eq!(repaired["first_call_committed"], true, "{op}: {repaired}");
    }
}

/// The operations of the client wire that run on the app: every schema of the
/// list that the app entry reaches, but the attempt operations and `repeat`
/// (their own tests).
fn client_schemas() -> Vec<(&'static str, CallName)> {
    OPERATION_SCHEMAS
        .iter()
        .filter(|schema| schema.entry == WireEntry::Client)
        .filter(|schema| {
            !matches!(
                schema.name,
                "write_output"
                    | "publish_from_attempt"
                    | "read_published_from_attempt"
                    | "repeat"
                    | "install_outbox"
            )
        })
        .map(|schema| (schema.name, schema.call))
        .collect()
}

/// The lost reply of every operation of the client wire on the app of a test
/// runtime.
#[test]
fn every_operation_of_the_client_wire_answers_its_lost_reply_form() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    on_big_stack(|| async {
        let fx = Fx::new().await;
        let mut covered = BTreeSet::new();
        let mut failures = Vec::new();
        for (op, call) in client_schemas() {
            let (args, values) = match caught(Box::pin(args_of(&fx, op))).await {
                Ok(Some(found)) => found,
                Ok(None) => {
                    failures.push(format!("{op}: no case"));
                    continue;
                }
                Err(text) => {
                    failures.push(format!("{op}: the setup panicked: {text}"));
                    continue;
                }
            };
            let case = lose_and_check(&fx, op, call, args, &values);
            if let Err(text) = caught(Box::pin(case)).await {
                failures.push(format!("{op}: {text}"));
            }
            let _new = covered.insert(op);
            if op == "pause_queue" {
                let _resumed = answered(fx.call("resume_queue", named("default"), &[]).await);
            }
            if op == "run_task_alone" {
                let _shared = answered(fx.call("share_task_again", named(ECHO), &[]).await);
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
        assert_eq!(covered.len(), client_schemas().len());
        fx.runtime.close().await.expect("close");
    });
}

/// The answer of a rerun `op` without the facts of its repeat.
fn rerun_in<'a>(op: &str, answer: &'a Value) -> &'a Value {
    match op {
        "rerun_workflow_run" => &answer["answer"],
        _ => answer,
    }
}

/// The new run that the record of a lost rerun names.
fn new_run_of(op: &str, record: &Value) -> Uuid {
    let runs = record["lost_call"]["new_runs"].as_array();
    let [run] = runs.expect("the new runs").as_slice() else {
        panic!("{op}: a rerun makes one run: {record}");
    };
    Uuid::parse_str(run["id"].as_str().expect("a run id")).expect("a uuid")
}

/// A lost rerun names its new run. With a key its repair is the same call,
/// which finds that run; with no key it is a repeat. A call that loses one
/// reply repairs it itself and answers its own run.
#[test]
fn a_lost_rerun_names_its_new_run_and_the_repair_that_its_key_allows() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    on_big_stack(|| async {
        let fx = Fx::new().await;
        let task = fx.failed_task().await;
        let flow = fx.failed_flow().await;
        for (op, source) in [("rerun_task_run", task), ("rerun_workflow_run", flow)] {
            let unkeyed = json!({"source": source.to_string(), "reason": REASON});
            let with_key = |text: &str| {
                let mut args = unkeyed.clone();
                args["key"] = key(text);
                args
            };
            let keyed = with_key("lost-until-give-up");
            for (args, retry) in [(&unkeyed, "ONLY_AS_REPEAT"), (&keyed, "SAME_CALL_AGAIN")] {
                fx.runtime.lose_reply_until_give_up(CallName::Rerun);
                let record = refused(fx.call_giving_up_soon(op, args.clone(), b"").await);
                assert_eq!(record["class"], "OutcomeUnknown", "{op}: {record}");
                assert_eq!(record["retry"], retry, "{op}: {record}");
                let lost_run = new_run_of(op, &record);
                if retry == "SAME_CALL_AGAIN" {
                    let (again, _) = answered(fx.call(op, args.clone(), b"").await);
                    assert_eq!(run_of(rerun_in(op, &again)), lost_run, "{op}: {again}");
                }
            }
            fx.runtime.lose_next_reply(CallName::Rerun);
            let (repaired, _) = answered(fx.call(op, with_key("lost-once"), b"").await);
            let repaired = rerun_in(op, &repaired);
            assert_eq!(repaired["kind"], "already_applied", "{op}: {repaired}");
            assert_eq!(repaired["replayed"], false, "{op}: {repaired}");
        }
        fx.runtime.close().await.expect("close");
    });
}

/// The lost reply of `install_outbox` on a client with a declared separate
/// app database. The test runtime of `Fx` declares no app database, so this
/// one uses a client of its own and a small hooks seam.
struct InstallOutboxLostReply {
    table: super::faults::LostReplyTable,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for InstallOutboxLostReply {}

impl crate::client::TestFaultHooks for InstallOutboxLostReply {
    fn guard_crash<'a>(
        &'a self,
        apply: perennial_core_operations::operations::OperationFuture<'a, ()>,
    ) -> perennial_core_operations::operations::OperationFuture<'a, crate::client::CrashOr<()>>
    {
        Box::pin(async move { apply.await.map(crate::client::CrashOr::Completed) })
    }

    fn take_lost_reply(&self, call: CallName) -> crate::client::LostReplyArm {
        self.table.take(call)
    }

    fn end_of_call(&self, call: CallName) {
        self.table.end_of_call(call);
    }

    fn recover_after_crash(&self, point: CrashPoint) -> crate::client::RecoveryFuture<'_> {
        Box::pin(async move {
            Err(crate::client::RecoveryFailure {
                point,
                cause: "not used by install_outbox".to_owned(),
            })
        })
    }
}

#[test]
fn a_lost_reply_of_install_outbox_answers_a_lost_connection_and_installs_once() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    use std::collections::BTreeMap;

    use crate::client::operation_tests::wire_sends_test_support::client_giving_up_after;
    use crate::client::GiveUpAfter;
    use perennial_core_model::core::config::app_databases::{
        AppDatabaseManifest, AppDatabasesManifest,
    };
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

    on_big_stack(|| async {
        let main = TaskSendFixture::new().await;
        let app = TestDatabase::create_empty().await;
        let entry: AppDatabaseManifest = serde_json::from_value(json!({
            "kind": "SEPARATE",
            "database_url": app.url(),
            "schema": "public",
            "relay_wake": { "kind": "LISTEN_ON_DATABASE_URL" },
        }))
        .expect("an entry of a separate database");
        let manifest =
            AppDatabasesManifest::try_from(BTreeMap::from([("orders".to_owned(), entry)]))
                .expect("one separate database is a valid set");
        let hooks = std::sync::Arc::new(InstallOutboxLostReply {
            table: super::faults::LostReplyTable::default(),
        });
        hooks.table.arm(
            CallName::InstallOutbox,
            super::faults::LostReplyReach::UntilGiveUp,
        );
        let trait_hooks: std::sync::Arc<dyn crate::client::TestFaultHooks> =
            std::sync::Arc::<InstallOutboxLostReply>::clone(&hooks);
        let client = client_giving_up_after(
            main.pool.url(),
            manifest,
            crate::client::FaultSeam::TestRuntime(trait_hooks),
            GiveUpAfter::from_micros(SHORT_GIVE_UP_MICROS),
        );
        let call = WireCall {
            meta: serde_json::to_vec(&json!({
                "op": "install_outbox",
                "args": {"database": "orders"},
            }))
            .expect("the metadata writes"),
            values: Vec::new(),
        };
        let record = refused(client.run_wire(call, crate::client::CallForm::Async).await);
        assert_lost_form(&record, Lost::Read, "install_outbox");
        assert_eq!(hooks.table.armed(), None, "the lost reply fired");
        let row = app
            .client()
            .query_one(
                "SELECT to_regclass('public.perennial_app_outbox') IS NOT NULL",
                &[],
            )
            .await
            .expect("the outbox table check reads");
        let installed: bool = row.get(0);
        assert!(installed, "the first try installed the outbox table");
        let _closed = client.close().await;
        app.drop().await;
    });
}

/// `app.repeat` itself loses its reply and answers its own lost call text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_of_a_repeat_answers_a_lost_call_that_a_second_repeat_repairs() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = Fx::new().await;
    fx.runtime.lose_reply_until_give_up(CallName::Send);
    let args = send_args(ECHO, b"1", Some("rr-1"));
    let first = refused(fx.call_giving_up_soon("send_task", args, b"1").await);
    let text = first["lost_call"]["text"]
        .as_str()
        .expect("text")
        .to_owned();
    let repeat_args = json!({"lost": whole(text.as_bytes())});
    fx.runtime.lose_reply_until_give_up(CallName::Repeat);
    let lost = refused(
        fx.call_giving_up_soon("repeat", repeat_args.clone(), text.as_bytes())
            .await,
    );
    assert_lost_form(&lost, Lost::Repeat, "repeat");
    let again = lost["lost_call"]["text"].as_str().expect("text").to_owned();
    let (repaired, _) = answered(
        fx.call(
            "repeat",
            json!({"lost": whole(again.as_bytes())}),
            again.as_bytes(),
        )
        .await,
    );
    assert_eq!(
        repaired["repaired"]["call"], "send_task",
        "a repeat of a lost repeat repairs the first call: {repaired}"
    );
    fx.runtime.close().await.expect("close");
}

/// The crash point `AfterSendCommit` fires after each of the six calls that
/// create runs: the call commits, the process crashes, the runtime recovers
/// and the call answers its lost reply form.
#[test]
fn the_crash_after_a_send_commit_fires_after_each_call_that_creates_a_run() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    on_big_stack(|| async {
        let fx = Fx::new().await;
        let creating = [
            "send_task",
            "send_task_batch",
            "start_workflow",
            "start_workflow_batch",
            "signal_or_start_workflow",
            "rerun_task_run",
        ];
        let mut failures = Vec::new();
        for op in creating {
            let Some((args, values)) = args_of(&fx, op).await else {
                failures.push(format!("{op}: no case"));
                continue;
            };
            fx.runtime.crash_at(CrashPoint::AfterSendCommit);
            let record = refused(fx.call(op, args, &values).await);
            if fx.runtime.crash_armed().is_some() {
                failures.push(format!("{op}: the crash point did not fire"));
            }
            let class = record["class"].as_str().unwrap_or_default();
            if !class.starts_with("OutcomeUnknown") {
                failures.push(format!("{op}: answered {record}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
        fx.runtime.close().await.expect("close");
    });
}

/// The caller transaction calls: arm, run in a caller's transaction, and
/// answer `CallerTransactionFailed` with a lost connection.
#[test]
fn every_call_in_a_callers_transaction_answers_a_lost_connection_of_the_caller() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    on_big_stack(every_caller_call);
}

async fn every_caller_call() {
    let fx = Fx::new().await;
    let mut covered = BTreeSet::new();
    for schema in OPERATION_SCHEMAS
        .iter()
        .filter(|schema| schema.entry == WireEntry::CallerTransaction)
    {
        let (args, values) = Box::pin(caller_args_of(&fx, schema.name)).await;
        fx.runtime.lose_next_reply(schema.call);
        let mut caller = TestCallerTransaction::begin(fx.database.url()).await;
        let call = WireCall {
            meta: serde_json::to_vec(&json!({"op": schema.name, "args": args})).expect("meta"),
            values,
        };
        let reply = fx
            .runtime
            .app()
            .run_caller_wire(call, &mut caller, CallForm::Async)
            .await;
        let record = refused(reply);
        assert_eq!(
            record["class"], "CallerTransactionFailed",
            "{}: {record}",
            schema.name
        );
        assert!(
            record["cause"]
                .to_string()
                .contains("DATABASE_CONNECTION_LOST"),
            "{}: {record}",
            schema.name
        );
        assert_eq!(fx.runtime.lost_reply_armed(), None, "{}", schema.name);
        caller.rollback().await;
        let _new = covered.insert(schema.name);
    }
    assert_eq!(
        covered.len(),
        8,
        "the eight calls of the caller transaction: {covered:?}"
    );
    fx.runtime.close().await.expect("close");
}

/// The arguments of the call `op` in the caller's transaction.
async fn caller_args_of(fx: &Fx, op: &str) -> (Value, Vec<u8>) {
    let on_perennial = |call: Value| json!({"database": {"kind": "engine"}, "call": call});
    match op {
        "send_task_in_caller" => {
            let mut call = json!({"task": task_json(ECHO)});
            call["item"] = task_item(slot(0, 2));
            (on_perennial(call), b"{}".to_vec())
        }
        "send_task_batch_in_caller" => (
            on_perennial(json!({"task": task_json(ECHO), "items": [task_item(slot(0, 2))]})),
            b"{}".to_vec(),
        ),
        "rerun_task_run_in_caller" => {
            let source = fx.failed_task().await;
            (
                on_perennial(json!({"source": source.to_string(), "reason": REASON})),
                Vec::new(),
            )
        }
        "start_workflow_in_caller" => (
            on_perennial(json!({"workflow": workflow_ref(TASK_FLOW),
                              "item": workflow_item(slot(0, 2))})),
            b"{}".to_vec(),
        ),
        "start_workflow_batch_in_caller" => (
            on_perennial(json!({"workflow": workflow_ref(TASK_FLOW),
                              "items": [workflow_item(slot(0, 2))]})),
            b"{}".to_vec(),
        ),
        "rerun_workflow_run_in_caller" => {
            let source = fx.failed_flow().await;
            (
                on_perennial(json!({"source": source.to_string(), "reason": REASON})),
                Vec::new(),
            )
        }
        "signal_workflow_in_caller" => {
            let run = fx.sleeper().await;
            (
                on_perennial(
                    json!({"run": run.to_string(), "workflow": SLEEP_FLOW, "form": "DURABLE_FUNCTION",
                                  "signal": signal_of(&slot(0, 2))}),
                ),
                b"{}".to_vec(),
            )
        }
        "signal_or_start_workflow_in_caller" => {
            let mut item = workflow_item(slot(0, 2));
            item["key"] = key("caller-sos");
            (
                on_perennial(json!({"workflow": workflow_ref(SLEEP_FLOW), "item": item,
                                  "signal": signal_of(&slot(2, 2))})),
                b"{}{}".to_vec(),
            )
        }
        other => panic!("no case for the caller operation {other}"),
    }
}

#[test]
fn the_lost_reply_tests_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}
