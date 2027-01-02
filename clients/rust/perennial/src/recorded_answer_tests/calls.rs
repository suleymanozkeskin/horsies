//! Each public call that reads an answer of the core, by the operation and by the name of the record.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use perennial_core::operations::wire::WireReply;
use serde_json::{Value, json};

use super::samples::*;
use crate::*;

const WAIT: Duration = Duration::from_secs(1);

/// The `Debug` text of the outcome of one call of a client.
pub(super) type OutcomeText = Pin<Box<dyn Future<Output = String>>>;

/// One call of the API.
pub(super) struct Call {
    pub(super) operation: &'static str,
    pub(super) name: String,
    pub(super) run: Box<dyn Fn(Client) -> OutcomeText>,
}

/// The texts that a call takes: the core made each of them.
pub(super) struct GivenTexts {
    pub(super) token: String,
    pub(super) cursor: String,
    pub(super) position: String,
    pub(super) worker: String,
    /// The text of a lost call by the name of its call.
    pub(super) lost_calls: Value,
    /// The text of a held call by its verb.
    pub(super) held_calls: BTreeMap<String, String>,
}

fn call<F, O>(operation: &'static str, name: &str, run: impl Fn(Client) -> F + 'static) -> Call
where
    F: Future<Output = O> + 'static,
    O: std::fmt::Debug,
{
    Call {
        operation,
        name: name.to_owned(),
        run: Box::new(move |app| {
            let outcome = run(app);
            Box::pin(async move { format!("{:?}", outcome.await) })
        }),
    }
}

/// The same call in a caller transaction on the Perennial database, by `$part` of it (`now` or `after_commit`), and in one
/// on an app database, which has only calls after the commit. The record has one rerun for each kind of run in the first
/// one, and one for both kinds in the second one.
macro_rules! in_both_transactions {
    ($calls:ident, $operation:literal, $part:ident, $name:literal, |$tx:ident| $body:expr) => {
        $calls.push(call(
            $operation,
            concat!("calls_", stringify!($part), ".", $name),
            |app| async move {
                let mut connection = EmptyConnection;
                let mut transaction = app.transaction(&mut connection);
                let mut $tx = transaction.$part();
                $body.await
            },
        ));
        let outbox_name = $name
            .replace("rerun.task", "rerun")
            .replace("rerun.workflow", "rerun");
        $calls.push(call(
            $operation,
            &format!("outbox_calls_after_commit.{outbox_name}"),
            |app| async move {
                let mut connection = EmptyConnection;
                let mut transaction = app.transaction_in(&mut connection, "orders");
                let mut $tx = transaction.after_commit();
                $body.await
            },
        ));
    };
}

/// `calls_of! { calls; "operation": "name" => |app| future, ... }`
macro_rules! calls_of {
    ($calls:ident; $($operation:literal : $name:literal => |$app:ident| $body:expr),+ $(,)?) => {
        $($calls.push(call($operation, $name, |$app| async move { $body.await }));)+
    };
}

fn numbered() -> Numbered {
    Numbered { n: 1 }
}

fn page() -> PageRequest {
    PageRequest::first(5)
}

fn creating_calls(calls: &mut Vec<Call>) {
    calls_of! { calls;
        "send_task": "app.send" => |app| app.send(SampleTask::call(1)),
        "send_task": "app.send_keyed" => |app| app.send_keyed(SampleTask::call(1), key()),
        "send_task_batch": "app.send_batch" => |app| app.send_batch(vec![SampleTask::call(1)]),
        "send_task_batch": "app.send_batch_keyed" => |app| app.send_batch_keyed(vec![(SampleTask::call(1), key())]),
        "rerun_task_run": "app.rerun.task" => |app| app.rerun(&task_run(), "r"),
        "rerun_task_run": "app.rerun_keyed.task" => |app| app.rerun_keyed(&task_run(), key(), "r"),
        "start_workflow": "app.start" => |app| app.start(SampleFlow::call(1)),
        "start_workflow": "app.start_keyed" => |app| app.start_keyed(SampleGraph::call(1), key()),
        "start_workflow_batch": "app.start_batch" => |app| app.start_batch(vec![SampleFlow::call(1)]),
        "start_workflow_batch": "app.start_batch_keyed" => |app| app.start_batch_keyed(vec![(SampleGraph::call(1), key())]),
        "rerun_workflow_run": "app.rerun.workflow" => |app| app.rerun(&flow_run(), "r"),
        "rerun_workflow_run": "app.rerun_keyed.workflow" => |app| app.rerun_keyed(&graph_run(), key(), "r"),
        "signal_workflow": "app.signal" => |app| app.signal(&flow_run(), QUESTION.with(numbered())),
        "signal_or_start_workflow": "app.signal_or_start" =>
            |app| app.signal_or_start(SampleFlow::call(1), key(), QUESTION.with(numbered()).dedup_key("sample dedup")),
    }
}

fn task_calls_in_a_transaction(calls: &mut Vec<Call>) {
    in_both_transactions!(calls, "send_task_in_caller", now, "send", |tx| tx
        .send(SampleTask::call(1)));
    in_both_transactions!(
        calls,
        "send_task_in_caller",
        after_commit,
        "send_keyed",
        |tx| tx.send_keyed(SampleTask::call(1), key())
    );
    in_both_transactions!(
        calls,
        "send_task_batch_in_caller",
        now,
        "send_batch",
        |tx| tx.send_batch(vec![SampleTask::call(1)])
    );
    in_both_transactions!(
        calls,
        "send_task_batch_in_caller",
        after_commit,
        "send_batch_keyed",
        |tx| tx.send_batch_keyed(vec![(SampleTask::call(1), key())])
    );
    in_both_transactions!(
        calls,
        "rerun_task_run_in_caller",
        now,
        "rerun.task (task)",
        |tx| tx.rerun(&task_run(), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_task_run_in_caller",
        now,
        "rerun.task (task by id)",
        |tx| tx.rerun(&TaskRunRef::of_id(task_id()), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_task_run_in_caller",
        after_commit,
        "rerun_keyed (task)",
        |tx| tx.rerun_keyed(&task_run(), key(), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_task_run_in_caller",
        after_commit,
        "rerun_keyed (task by id)",
        |tx| tx.rerun_keyed(&TaskRunRef::of_id(task_id()), key(), "r")
    );
}

fn starts_in_a_transaction(calls: &mut Vec<Call>) {
    in_both_transactions!(calls, "start_workflow_in_caller", now, "start", |tx| tx
        .start(SampleFlow::call(1)));
    in_both_transactions!(
        calls,
        "start_workflow_in_caller",
        now,
        "start (graph)",
        |tx| tx.start(SampleGraph::call(1))
    );
    in_both_transactions!(
        calls,
        "start_workflow_in_caller",
        after_commit,
        "start_keyed",
        |tx| tx.start_keyed(SampleFlow::call(1), key())
    );
    in_both_transactions!(
        calls,
        "start_workflow_in_caller",
        after_commit,
        "start_keyed (graph)",
        |tx| tx.start_keyed(SampleGraph::call(1), key())
    );
    in_both_transactions!(
        calls,
        "start_workflow_batch_in_caller",
        now,
        "start_batch",
        |tx| tx.start_batch(vec![SampleFlow::call(1)])
    );
    in_both_transactions!(
        calls,
        "start_workflow_batch_in_caller",
        now,
        "start_batch (graph)",
        |tx| tx.start_batch(vec![SampleGraph::call(1)])
    );
    in_both_transactions!(
        calls,
        "start_workflow_batch_in_caller",
        after_commit,
        "start_batch_keyed",
        |tx| tx.start_batch_keyed(vec![(SampleFlow::call(1), key())])
    );
    in_both_transactions!(
        calls,
        "start_workflow_batch_in_caller",
        after_commit,
        "start_batch_keyed (graph)",
        |tx| tx.start_batch_keyed(vec![(SampleGraph::call(1), key())])
    );
}

fn workflow_calls_in_a_transaction(calls: &mut Vec<Call>) {
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        now,
        "rerun.workflow (durable)",
        |tx| tx.rerun(&flow_run(), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        after_commit,
        "rerun_keyed (durable)",
        |tx| tx.rerun_keyed(&flow_run(), key(), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        now,
        "rerun.workflow (graph)",
        |tx| tx.rerun(&graph_run(), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        after_commit,
        "rerun_keyed (graph)",
        |tx| tx.rerun_keyed(&graph_run(), key(), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        now,
        "rerun.workflow (durable by id)",
        |tx| tx.rerun(&DurableRunRef::of_id(workflow_id()), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        after_commit,
        "rerun_keyed (durable by id)",
        |tx| tx.rerun_keyed(&DurableRunRef::of_id(workflow_id()), key(), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        now,
        "rerun.workflow (graph by id)",
        |tx| tx.rerun(&GraphRunRef::of_id(workflow_id()), "r")
    );
    in_both_transactions!(
        calls,
        "rerun_workflow_run_in_caller",
        after_commit,
        "rerun_keyed (graph by id)",
        |tx| tx.rerun_keyed(&GraphRunRef::of_id(workflow_id()), key(), "r")
    );
    in_both_transactions!(
        calls,
        "signal_workflow_in_caller",
        after_commit,
        "signal",
        |tx| tx.signal(&flow_run(), QUESTION.with(numbered()))
    );
    in_both_transactions!(
        calls,
        "signal_or_start_workflow_in_caller",
        after_commit,
        "signal_or_start",
        |tx| tx.signal_or_start(SampleFlow::call(1), key(), QUESTION.with(numbered()))
    );
    in_both_transactions!(
        calls,
        "signal_or_start_workflow_in_caller",
        after_commit,
        "signal_or_start (graph)",
        |tx| tx.signal_or_start(SampleGraph::call(1), key(), SIGNAL.with(numbered()))
    );
}

fn reads(calls: &mut Vec<Call>, given: &GivenTexts) {
    calls_of! { calls;
        "task_run_for_key": "app.run_for_key" => |app| app.run_for_key(SampleTask::definition(), "k"),
        "workflow_run_for_key": "app.run_for_key" => |app| app.run_for_key(SampleFlow::definition(), "k"),
        "read_task_state": "app.state.task" => |app| app.state(&task_run()),
        "read_workflow_state": "app.state.workflow" => |app| app.state(&flow_run()),
        "read_workflow_state": "app.state.workflow (graph)" => |app| app.state(&graph_run()),
        "read_workflow_definition": "app.workflow_run" => |app| app.workflow_run(&workflow_id()),
        "read_task_input": "app.input" => |app| app.input(&task_run()),
        "read_workflow_input": "app.input" => |app| app.input(&flow_run()),
        "read_task_published": "app.published" => |app| app.published(&task_run(), PRICE),
        "read_workflow_published": "app.published" => |app| app.published(&flow_run(), PRICE),
        "read_attempts": "app.attempts" => |app| app.attempts(&task_run()),
        "read_steps": "app.steps.graph" => |app| app.steps(&graph_run(), page()),
        "read_step": "app.step.durable" => |app| app.step(&flow_run(), 1_u32, SampleTask::definition()),
        "read_step": "app.step.graph" => |app| app.step(&graph_run(), "node", SampleFlow::definition()),
        "read_step": "app.step.graph (graph)" => |app| app.step(&graph_run(), "node", SampleGraph::definition()),
        "read_run_end_hooks": "app.end_hooks.run" => |app| app.end_hooks(&flow_run()),
        "read_step_end_hooks": "app.end_hooks.durable_step" => |app| app.step_end_hooks(&flow_run(), 1_u32),
        "read_step_end_hooks": "app.end_hooks.graph_node" => |app| app.step_end_hooks(&graph_run(), "node"),
        "read_history": "app.history" => |app| app.history(&flow_run(), page()),
    }
    let cursor = PageCursor::of_text(given.cursor.clone());
    calls.push(call("read_steps", "app.steps.durable", move |app| {
        let page = PageRequest::after(cursor.clone(), 5);
        async move { app.steps(&flow_run(), page).await }
    }));
}

fn waits(calls: &mut Vec<Call>, given: &GivenTexts) {
    calls_of! { calls;
        "wait_task_run": "app.wait.task" => |app| app.wait(&task_run(), WAIT),
        "wait_workflow_run": "app.wait.durable" => |app| app.wait(&flow_run(), WAIT),
        "wait_workflow_run": "app.wait.graph" => |app| app.wait(&graph_run(), WAIT),
        "wait_change": "app.wait_change" => |app| app.wait_change(&flow_run(), WAIT),
        "wait_change": "app.wait_change (graph)" => |app| app.wait_change(&graph_run(), WAIT),
        "wait_task_published": "app.wait_published" => |app| app.wait_published(&task_run(), PRICE, WAIT),
        "wait_workflow_published": "app.wait_published" => |app| app.wait_published(&flow_run(), PRICE, WAIT),
        "wait_output": "app.wait_output" => |app| app.wait_output(&task_run(), None, WAIT),
    }
    let token: ChangeToken = given.token.parse().expect("the text of a token");
    let after = token.clone();
    calls.push(call(
        "wait_change_after",
        "app.wait_change.after_token",
        move |app| {
            let after = after.clone();
            async move { app.wait_change_after(&flow_run(), &after, WAIT).await }
        },
    ));
    let after = token.clone();
    calls.push(call(
        "wait_change_after",
        "app.wait_change.after_token (graph)",
        move |app| {
            let after = after.clone();
            async move { app.wait_change_after(&graph_run(), &after, WAIT).await }
        },
    ));
    let after = token.clone();
    calls.push(call(
        "wait_task_published_after",
        "app.wait_published.after_token",
        move |app| {
            let after = after.clone();
            async move {
                app.wait_published_after(&task_run(), PRICE, &after, WAIT)
                    .await
            }
        },
    ));
    calls.push(call(
        "wait_workflow_published_after",
        "app.wait_published.after_token",
        move |app| {
            let after = token.clone();
            async move {
                app.wait_published_after(&flow_run(), PRICE, &after, WAIT)
                    .await
            }
        },
    ));
}

fn commands(calls: &mut Vec<Call>) {
    let quarantine = || {
        QuarantineId::of_core(perennial_core::operations::reads::QuarantineId::from_event_seq(1))
    };
    calls_of! { calls;
        "cancel_task_run": "app.cancel.task" => |app| app.cancel(&task_run(), CancelScope::StopIfRunning, "r"),
        "cancel_workflow_run": "app.cancel.workflow" => |app| app.cancel(&flow_run(), RunningSteps::StopRunningSteps, "r"),
        "pause_workflow_run": "app.pause" => |app| app.pause(&flow_run(), "r"),
        "resume_workflow_run": "app.resume" => |app| app.resume(&flow_run(), "r"),
        "fail_workflow_run": "app.fail" => |app| app.fail(&flow_run(), RunningSteps::StopRunningSteps, "r"),
        "request_workflow_end": "app.request_end" => |app| app.request_end(&flow_run(), WAIT, "r"),
        "move_workflow_to_version": "app.move_to_version" => |app| app.move_to_version(&flow_run(), 2, "r"),
        "create_schedule": "schedules.create" => |app| app.schedules().create(schedule(), "r"),
        "change_schedule": "schedules.change" => |app| app.schedules().change(schedule(), "r"),
        "remove_schedule": "schedules.remove" => |app| app.schedules().remove("sample_schedule", "r"),
        "pause_schedule": "schedules.pause" => |app| app.schedules().pause("sample_schedule", "r"),
        "resume_schedule": "schedules.resume" => |app| app.schedules().resume("sample_schedule", "r"),
        "fire_schedule": "schedules.fire" => |app| app.schedules().fire("sample_schedule", chrono::DateTime::UNIX_EPOCH, "r"),
        "read_schedule_state": "schedules.state" => |app| app.schedules().state("sample_schedule"),
        "list_schedule_fires": "schedules.fires" => |app| app.schedules().fires("sample_schedule", None, None, page()),
        "read_queue_state": "queues.state" => |app| app.queues().state("sample_queue"),
        "pause_queue": "queues.pause" => |app| app.queues().pause("sample_queue", "r"),
        "resume_queue": "queues.resume" => |app| app.queues().resume("sample_queue", "r"),
        "read_task_placement": "tasks.state" => |app| app.tasks().state("sample_task"),
        "run_task_alone": "tasks.run_alone" => |app| app.tasks().run_alone("sample_task", "r"),
        "share_task_again": "tasks.share_again" => |app| app.tasks().share_again("sample_task", "r"),
        "set_max_open": "limits.set_max_open" => |app| app.limits().set_max_open("sample_limit", 3, "r"),
        "read_limit_state": "limits.state" => |app| app.limits().state("sample_limit"),
        "list_limit_runs": "limits.list_runs" => |app| app.limits().list_runs("sample_limit", LimitKey::All, None, page()),
    }
    calls.push(call("unblock_workflow_run", "app.unblock", move |app| {
        let quarantine = quarantine();
        async move { app.unblock(&flow_run(), &quarantine, "r").await }
    }));
}

fn feed_and_ops(calls: &mut Vec<Call>, given: &GivenTexts) {
    calls_of! { calls;
        "register_feed_reader": "feed.register" =>
            |app| app.feed().register("sample_reader", FeedStart::Now, Duration::from_secs(300)),
        "unregister_feed_reader": "feed.unregister" => |app| app.feed().unregister("sample_reader"),
        "read_feed_position": "feed.current_position" => |app| app.feed().current_position(),
        "list_runs": "ops.list_runs" => |app| app.ops().list_runs(RunFilter::open_task_runs(), page()),
        "read_health": "ops.health" => |app| app.ops().health(),
        "read_registered_workflow": "ops.registered_workflow" => |app| app.ops().registered_workflow("sample_flow", None),
        "read_database_time": "ops.database_time" => |app| app.ops().database_time(),
        "replay_test": "ops.replay_test" => |app| app.ops().replay_test(5),
        "check_live": "ops.check_live" => |app| app.ops().check_live(),
        "install_outbox": "ops.install_outbox" => |app| app.ops().install_outbox("orders"),
    }
    let position: FeedPosition = given.position.parse().expect("the text of a position");
    calls.push(call("read_feed", "feed.acknowledge_and_read", move |app| {
        let after = position.clone();
        async move {
            app.feed()
                .acknowledge_and_read("sample_reader", &after, WAIT)
                .await
        }
    }));
    let worker: WorkerId = given.worker.parse().expect("the text of a worker");
    calls.push(call("drain_worker", "ops.drain_worker", move |app| {
        let worker = worker.clone();
        async move { app.ops().drain_worker(&worker, "r").await }
    }));
}

/// Every call that reads an answer of the record.
pub(super) fn calls(given: &GivenTexts) -> Vec<Call> {
    let mut calls = Vec::new();
    creating_calls(&mut calls);
    task_calls_in_a_transaction(&mut calls);
    starts_in_a_transaction(&mut calls);
    workflow_calls_in_a_transaction(&mut calls);
    reads(&mut calls, given);
    waits(&mut calls, given);
    commands(&mut calls);
    feed_and_ops(&mut calls, given);
    repeated_calls(&mut calls, given);
    held_calls_of_tasks(&mut calls, given);
    held_calls_of_workflows(&mut calls, given);
    wait_for_a_reply(&mut calls);
    calls
}

/// The key of a lost call, as the core records it: its keying and the retry that this keying allows.
struct Keying {
    name: &'static str,
    retry: &'static str,
}

const UNKEYED: Keying = Keying {
    name: "UNKEYED",
    retry: "ONLY_AS_REPEAT",
};

const KEYED: Keying = Keying {
    name: "KEYED",
    retry: "SAME_CALL_AGAIN",
};

/// The reply of a call whose own reply was lost: the text `text` repeats it. `run`: the run that it may have made.
fn lost_reply(call: &str, text: &str, run: Option<&RunId>, keying: &Keying) -> WireReply {
    let run = run.map(|run| match run {
        RunId::Task(_) => json!({"kind": "task", "id": TASK_UUID}),
        RunId::Workflow(_) => json!({"kind": "workflow", "id": WORKFLOW_UUID}),
    });
    let target = json!({"kind": "run", "run": run.clone().unwrap_or(json!({"kind": "workflow", "id": WORKFLOW_UUID}))});
    let lost_call = json!({
        "call": call,
        "new_runs": run.into_iter().collect::<Vec<Value>>(),
        "text": text,
        "keying": keying.name,
    });
    let record = json!({
        "class": "OutcomeUnknown",
        "code": "OUTCOME_UNKNOWN",
        "retry": keying.retry,
        "subject": {"call": call, "target": target},
        "detail": "the detail",
        "why": {"kind": "REPLY_LOST"},
        "lost_call": lost_call,
    });
    WireReply::Refused {
        meta: record.to_string().into_bytes(),
    }
}

/// `app.repeat` of the `Maybe...` that a call gives when its reply is lost.
macro_rules! repeats {
    ($calls:ident, $given:ident, $keying:ident; $($name:literal, $call:literal, $run:expr, |$app:ident| $body:expr, $maybe:path);+ $(;)?) => {
        $(
            // The recorded text of a call is of its form with no key: the recorded reply stands in for the core, which
            // reads the key.
            let recorded = $name.strip_prefix("keyed_").unwrap_or($name);
            let text = $given.lost_calls[recorded].as_str().expect("a lost call has a text").to_owned();
            $calls.push(call("repeat", concat!("app.repeat.", $name), move |app| {
                let $app = app.with_recorded_reply(lost_reply($call, &text, $run.as_ref(), &$keying));
                async move {
                    let $maybe(maybe) = $body.await else {
                        panic!("a lost {} gives a Maybe", $call);
                    };
                    app.repeat(maybe).await
                }
            }));
        )+
    };
}

fn repeated_calls(calls: &mut Vec<Call>, given: &GivenTexts) {
    let task = || Some(RunId::Task(task_id()));
    let workflow = || Some(RunId::Workflow(workflow_id()));
    repeats! { calls, given, UNKEYED;
        "send", "SEND", task(), |lost| lost.send(SampleTask::call(1)), SendOutcome::MaybeSent;
        "send_batch", "SEND_BATCH", task(), |lost| lost.send_batch(vec![SampleTask::call(1)]),
            BatchSendOutcome::MaybeBatchSent;
        "start", "START", workflow(), |lost| lost.start(SampleFlow::call(1)), StartOutcome::MaybeStarted;
        "start_batch", "START_BATCH", workflow(), |lost| lost.start_batch(vec![SampleFlow::call(1)]),
            BatchStartOutcome::MaybeBatchStarted;
        "signal", "SIGNAL", None::<RunId>, |lost| lost.signal(&flow_run(), QUESTION.with(numbered())),
            SignalOutcome::MaybeSignaled;
        "rerun_task", "RERUN", task(), |lost| lost.rerun(&task_run(), "r"), RerunOutcome::MaybeRerun;
        "rerun_workflow", "RERUN", workflow(), |lost| lost.rerun(&flow_run(), "r"), RerunOutcome::MaybeRerun;
    }
    repeats! { calls, given, KEYED;
        "keyed_send", "SEND", task(), |lost| lost.send_keyed(SampleTask::call(1), key()), KeyedSendOutcome::MaybeKeyedSent;
        "keyed_send_batch", "SEND_BATCH", task(), |lost| lost.send_batch_keyed(vec![(SampleTask::call(1), key())]),
            KeyedBatchSendOutcome::MaybeKeyedBatchSent;
        "keyed_start", "START", workflow(), |lost| lost.start_keyed(SampleFlow::call(1), key()),
            KeyedStartOutcome::MaybeKeyedStarted;
        "keyed_start_batch", "START_BATCH", workflow(), |lost| lost.start_batch_keyed(vec![(SampleFlow::call(1), key())]),
            KeyedBatchStartOutcome::MaybeKeyedBatchStarted;
        "keyed_signal", "SIGNAL", None::<RunId>,
            |lost| lost.signal(&flow_run(), QUESTION.with(numbered()).dedup_key("d")), KeyedSignalOutcome::MaybeKeyedSignaled;
        "keyed_rerun_task", "RERUN", task(), |lost| lost.rerun_keyed(&task_run(), key(), "r"),
            KeyedRerunOutcome::MaybeKeyedRerun;
        "keyed_rerun_workflow", "RERUN", workflow(), |lost| lost.rerun_keyed(&flow_run(), key(), "r"),
            KeyedRerunOutcome::MaybeKeyedRerun;
    }
}

/// `app.held_answer` of a held call of each verb.
macro_rules! held_calls {
    ($calls:ident, $given:ident; $($name:literal, $verb:literal, |$text:ident| $held:expr);+ $(;)?) => {
        $(
            let $text = $given.held_calls[$verb].clone();
            let held = $held;
            $calls.push(call("call_answer", concat!("app.held_answer ", $name), move |app| {
                let held = held.clone();
                async move { app.held_answer(&held).await }
            }));
        )+
    };
}

fn held_calls_of_tasks(calls: &mut Vec<Call>, given: &GivenTexts) {
    held_calls! { calls, given;
        "send", "task_send", |text| HeldSend::of_text(text, Some(task_run()));
        "send_keyed", "task_send_keyed", |text| HeldKeyedSend::of_text(text, Some(task_run()));
        "send_batch", "task_send_batch", |text| HeldBatchSend::of_text(text, Some(task_run()));
        "send_batch_keyed", "task_send_batch_keyed", |text| HeldKeyedBatchSend::of_text(text, Some(task_run()));
        "rerun (task)", "task_rerun", |text| HeldRerun::of_text(text, Some(task_run()));
        "rerun_keyed (task)", "task_rerun_keyed", |text| HeldKeyedRerun::of_text(text, Some(task_run()));
    }
}

fn held_calls_of_workflows(calls: &mut Vec<Call>, given: &GivenTexts) {
    held_calls! { calls, given;
        "start", "workflow_start", |text| HeldStart::of_text(text, Some(flow_run()));
        "start_keyed", "workflow_start_keyed", |text| HeldKeyedStart::of_text(text, Some(flow_run()));
        "start_batch", "workflow_start_batch", |text| HeldBatchStart::of_text(text, Some(flow_run()));
        "start_batch_keyed", "workflow_start_batch_keyed",
            |text| HeldKeyedBatchStart::of_text(text, Some(flow_run()));
        "rerun (workflow)", "workflow_rerun", |text| HeldRerun::of_text(text, Some(flow_run()));
        "rerun_keyed (workflow)", "workflow_rerun_keyed", |text| HeldKeyedRerun::of_text(text, Some(flow_run()));
        "signal", "signal", |text| HeldSignal::<i64>::of_text(text);
        "signal_or_start", "signal_or_start",
            |text| HeldSignalOrStart::<FlowRun, i64>::of_text(text, Some(flow_run()));
    }
}

/// The wait for the reply to a question that a signal of this client sent.
fn wait_for_a_reply(calls: &mut Vec<Call>) {
    let accepted = json!({"answer": {
        "kind": "accepted",
        "signal_seq": "1",
        "delivery": {"kind": "delivered"},
        "buffered": 0,
        "sent": {
            "receiver": {"workflow_run_id": WORKFLOW_UUID, "retention_class_id": 1},
            "dedup_digest": "0192f6b0-0000-7000-8000-0000000000c1",
        },
    }});
    let accepted = WireReply::Answered {
        meta: accepted.to_string().into_bytes(),
        values: Vec::new(),
    };
    calls.push(call("wait_reply", "app.wait_reply", move |app| {
        let asking = app.with_recorded_reply(accepted.clone());
        async move {
            let question = QUESTION.with(numbered());
            let SignalOutcome::Signaled(signaled) = asking.signal(&flow_run(), question).await
            else {
                panic!("the signal of the question was not sent");
            };
            app.wait_reply(&signaled, WAIT).await
        }
    }));
}
