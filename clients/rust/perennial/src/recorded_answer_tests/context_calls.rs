//! Each public call of a durable body that reads an answer of the core, by the operation and by the name of the record.
//! The table of Python (`clients/python/tests/context_answer_calls.py`) made the record.

use std::fmt;
use std::time::Duration;

use serde_json::{Value, json};

use super::calls::OutcomeText;
use super::core_answers::answer_of;
use super::core_context::RecordedAnswer;
use super::samples::*;
use crate::*;

const WAIT: Duration = Duration::from_secs(1);
const WHY: &str = "a reason";

/// An answer of the core as the record writes it: the operation, the answer and the value area.
#[derive(Clone)]
pub(super) struct AnswerText {
    pub(super) operation: &'static str,
    pub(super) answer: Value,
    pub(super) values: Vec<u8>,
}

impl AnswerText {
    fn new(operation: &'static str, answer: Value, values: &[u8]) -> AnswerText {
        AnswerText {
            operation,
            answer,
            values: values.to_vec(),
        }
    }

    fn recorded(&self) -> RecordedAnswer {
        RecordedAnswer::Context(
            answer_of(self.operation, &self.answer, &self.values).expect("an answer with a value"),
        )
    }
}

/// The answer of a wait for the first of two named members. Its `Debug` text has the name of the member that came, as an
/// arm of `wait_first!` gives it.
struct NamedFirst<A, B> {
    names: [&'static str; 2],
    answer: FirstOf2<A, B>,
}

impl<A: fmt::Debug, B: fmt::Debug> fmt::Debug for NamedFirst<A, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [first, second] = self.names;
        let (member, answer): (&str, &dyn fmt::Debug) = match &self.answer {
            FirstOf2::First(answer) => (first, answer),
            FirstOf2::Second(answer) => (second, answer),
            FirstOf2::TimeReached(reached) => {
                return f.debug_tuple("TimeReached").field(reached).finish();
            }
        };
        f.debug_struct("First")
            .field("member", &member)
            .field("answer", answer)
            .finish()
    }
}

/// One call of a durable body.
pub(super) struct ContextCall {
    pub(super) operation: &'static str,
    pub(super) name: String,
    /// The answers of the calls that the body makes before the one under test.
    before: Vec<AnswerText>,
    pub(super) run: Box<dyn Fn(WorkflowContext) -> OutcomeText>,
}

impl ContextCall {
    pub(super) fn answers_before(&self) -> Vec<RecordedAnswer> {
        self.before.iter().map(AnswerText::recorded).collect()
    }
}

/// `body_calls! { calls; "operation": "name", before => |ctx| expression, ... }`. The expression can await.
macro_rules! body_calls {
    ($calls:ident; $($operation:literal : $name:expr, $before:expr => |$ctx:ident| $body:expr),+ $(,)?) => {
        $($calls.push(ContextCall {
            operation: $operation,
            name: $name.to_owned(),
            before: $before.to_vec(),
            run: Box::new(|$ctx: WorkflowContext| -> OutcomeText {
                Box::pin(async move { format!("{:?}", $body) })
            }),
        });)+
    };
}

/// The calls of both waits for each member, by the name of the member.
macro_rules! waits_for {
    ($calls:ident; $($name:literal, $before:expr => |$ctx:ident| $member:expr),+ $(,)?) => {
        $(body_calls! { $calls;
            "wait_first": concat!("ctx.wait_first (", $name, ")"), $before => |$ctx| {
                let member = $member;
                let members = (SIGNAL.arrival(), member);
                let answer = $ctx.first_of_named_members(members, WAIT, Unfinished::LetRun).await;
                NamedFirst { names: ["signal", "waited"], answer }
            },
            "wait_all": concat!("ctx.wait_all (", $name, ")"), $before => |$ctx| {
                let member = $member;
                let early = (SIGNAL.arrival(), EndRequest::arrival());
                $ctx.wait_all_or_signal((member,), early, WAIT).await
            },
        })+
    };
}

fn numbered() -> Numbered {
    Numbered { n: 1 }
}

/// The token of a change that the body saw. Only a wait with a token can get the answer that it is of another run.
fn token() -> ChangeToken {
    super::given_texts()
        .token
        .parse()
        .expect("the text of a token")
}

const NOTHING: [AnswerText; 0] = [];

/// The answers of the calls that a body makes before the one under test.
struct Before {
    task_step: [AnswerText; 1],
    child_step: [AnswerText; 1],
    request_id: [AnswerText; 1],
    question: [AnswerText; 1],
    /// A sent question, whose reply a wait names.
    asked: [AnswerText; 2],
}

impl Before {
    fn new(accepted_signal: AnswerText) -> Before {
        let request_id =
            AnswerText::new("new_id", json!("0192f6b0-0000-7000-8000-0000000000d3"), b"");
        let task = json!({"step_seq": 3, "kind": "QUEUED_TASK", "task_run_id": "0192f6b0-0000-7000-8000-0000000000d1"});
        let child = json!({"step_seq": 3, "kind": "CHILD_WORKFLOW", "child_workflow_run_id": "0192f6b0-0000-7000-8000-0000000000d2"});
        let received = json!({
            "kind": "signal_received",
            "member": 0,
            "signal": {
                "signal_seq": "1",
                "payload": {"offset": 0, "length": 7},
                "sent_at": 1_700_000_000_000_000_i64,
                "dedup_digest": "0192f6b0-0000-7000-8000-0000000000c1",
            },
        });
        Before {
            task_step: [AnswerText::new("start_step", task, b"")],
            child_step: [AnswerText::new("start_child", child, b"")],
            question: [AnswerText::new("wait_first", received, b"{\"n\":1}")],
            asked: [request_id.clone(), accepted_signal],
            request_id: [request_id],
        }
    }
}

/// Every call of the record that this client reads. `accepted_signal`: a recorded answer of an accepted signal.
pub(super) fn context_calls(accepted_signal: AnswerText) -> Vec<ContextCall> {
    let before = Before::new(accepted_signal);
    let mut calls = Vec::new();
    steps(&mut calls, &before);
    values(&mut calls, &before);
    sends_and_starts(&mut calls);
    signals(&mut calls, &before);
    commands_and_reads(&mut calls);
    waits(&mut calls, &before);
    calls
}

fn steps(calls: &mut Vec<ContextCall>, before: &Before) {
    body_calls! { calls;
        "run_step": "ctx.run_step", NOTHING => |ctx| ctx.run_step(SampleTask::step_call(1)).await,
        "start_step": "ctx.start_step", NOTHING => |ctx| ctx.start_step(SampleTask::step_call(1)).await,
        "start_steps": "ctx.start_steps", NOTHING => |ctx| {
            ctx.start_steps(vec![SampleTask::step_call(1), SampleTask::step_call(2)]).await
        },
        "run_inline_step": "ctx.run_inline_step", NOTHING => |ctx| {
            ctx.run_inline_step(SampleTask::inline_call(1)).await
        },
        "run_database_step": "ctx.run_database_step", NOTHING => |ctx| {
            ctx.run_database_step(SampleDatabaseStep::call(1)).await
        },
        "run_child": "ctx.run_child (durable)", NOTHING => |ctx| ctx.run_child(SampleFlow::child_call(1)).await,
        "run_child": "ctx.run_child (graph)", NOTHING => |ctx| ctx.run_child(SampleGraph::child_call(1)).await,
        "start_child": "ctx.start_child (durable)", NOTHING => |ctx| {
            ctx.start_child(SampleFlow::child_call(1), ChildAtParentEnd::Cancel).await.run
        },
        "start_child": "ctx.start_child (graph)", NOTHING => |ctx| {
            ctx.start_child(SampleGraph::child_call(1), ChildAtParentEnd::Cancel).await.run
        },
        "stop_steps": "ctx.stop_steps", before.task_step => |ctx| {
            let started = ctx.start_step(SampleTask::step_call(1)).await;
            ctx.stop_steps((started,)).await;
        },
    }
}

fn values(calls: &mut Vec<ContextCall>, before: &Before) {
    body_calls! { calls;
        "sleep": "ctx.sleep", NOTHING => |ctx| ctx.sleep(WAIT).await,
        "record_begin": "ctx.record (again)", NOTHING => |ctx| ctx.record(|| 1_i64).await,
        "patch_applies": "ctx.patch_applies", NOTHING => |ctx| {
            ctx.patch_applies(Patch::new("sample_patch")).await
        },
        "now": "ctx.now", NOTHING => |ctx| ctx.now().await,
        "new_id": "ctx.new_id", NOTHING => |ctx| ctx.new_id().await,
        "publish": "ctx.publish", NOTHING => |ctx| ctx.publish(PRICE, 1).await,
        "reply": "ctx.reply", before.question => |ctx| {
            let BoundedWaitAnswer::Member(received) = ctx.wait(QUESTION.arrival(), WAIT).await else {
                panic!("the wait did not take the question");
            };
            ctx.reply(&received, 1).await;
        },
        "segment_steps_left": "ctx.segment_steps_left", NOTHING => |ctx| ctx.segment_steps_left(),
    }
}

fn sends_and_starts(calls: &mut Vec<ContextCall>) {
    body_calls! { calls;
        "send": "ctx.send", NOTHING => |ctx| ctx.send(SampleTask::call(1)).await,
        "send": "ctx.send_keyed", NOTHING => |ctx| ctx.send_keyed(SampleTask::call(1), key()).await,
        "send": "ctx.send (limited)", NOTHING => |ctx| ctx.send(SampleLimitedTask::call(1)).await,
        "send": "ctx.send_keyed (limited)", NOTHING => |ctx| {
            ctx.send_keyed(SampleLimitedTask::call(1), key()).await
        },
        "start": "ctx.start (durable)", NOTHING => |ctx| ctx.start(SampleFlow::call(1)).await,
        "start": "ctx.start (graph)", NOTHING => |ctx| ctx.start(SampleGraph::call(1)).await,
        "start": "ctx.start (limited)", NOTHING => |ctx| ctx.start(SampleLimitedFlow::call(1)).await,
        "start": "ctx.start_keyed (durable)", NOTHING => |ctx| {
            ctx.start_keyed(SampleFlow::call(1), key()).await
        },
        "start": "ctx.start_keyed (graph)", NOTHING => |ctx| {
            ctx.start_keyed(SampleGraph::call(1), key()).await
        },
        "start": "ctx.start_keyed (limited)", NOTHING => |ctx| {
            ctx.start_keyed(SampleLimitedFlow::call(1), key()).await
        },
    }
}

fn signals(calls: &mut Vec<ContextCall>, before: &Before) {
    body_calls! { calls;
        "signal": "ctx.signal", before.request_id => |ctx| {
            ctx.signal(&flow_run(), SIGNAL.with(numbered())).await
        },
        "signal": "ctx.signal (question)", before.request_id => |ctx| {
            ctx.signal(&flow_run(), QUESTION.with(numbered())).await
        },
        "signal_or_start": "ctx.signal_or_start (durable)", NOTHING => |ctx| {
            ctx.signal_or_start(SampleFlow::call(1), key(), SIGNAL.with(numbered())).await
        },
        "signal_or_start": "ctx.signal_or_start (graph)", NOTHING => |ctx| {
            ctx.signal_or_start(SampleGraph::call(1), key(), SIGNAL.with(numbered())).await
        },
        "signal_or_start": "ctx.signal_or_start (question)", NOTHING => |ctx| {
            ctx.signal_or_start(SampleFlow::call(1), key(), QUESTION.with(numbered())).await
        },
        "signal_or_start": "ctx.signal_or_start (limited)", NOTHING => |ctx| {
            ctx.signal_or_start(SampleLimitedFlow::call(1), key(), SIGNAL.with(numbered())).await
        },
    }
}

fn commands_and_reads(calls: &mut Vec<ContextCall>) {
    const STOP: RunningSteps = RunningSteps::StopRunningSteps;
    body_calls! { calls;
        "request_end": "ctx.request_end", NOTHING => |ctx| ctx.request_end(&flow_run(), WAIT, WHY).await,
        "command_workflow_run": "ctx.cancel (workflow)", NOTHING => |ctx| {
            ctx.cancel(&flow_run(), STOP, WHY).await
        },
        "command_workflow_run": "ctx.pause", NOTHING => |ctx| ctx.pause(&flow_run(), WHY).await,
        "command_workflow_run": "ctx.resume", NOTHING => |ctx| ctx.resume(&flow_run(), WHY).await,
        "command_workflow_run": "ctx.unblock", NOTHING => |ctx| {
            let quarantine = perennial_core::operations::reads::QuarantineId::from_event_seq(1);
            ctx.unblock(&flow_run(), &QuarantineId::of_core(quarantine), WHY).await
        },
        "command_workflow_run": "ctx.fail", NOTHING => |ctx| ctx.fail(&flow_run(), STOP, WHY).await,
        "command_workflow_run": "ctx.move_to_version", NOTHING => |ctx| {
            ctx.move_to_version(&flow_run(), 1, WHY).await
        },
        "cancel_task_run": "ctx.cancel (task, stop if running)", NOTHING => |ctx| {
            ctx.cancel(&task_run(), CancelScope::StopIfRunning, WHY).await
        },
        "cancel_task_run": "ctx.cancel (task, only if not running)", NOTHING => |ctx| {
            ctx.cancel(&task_run(), CancelScope::OnlyIfNotRunning, WHY).await
        },
        "read_other_run": "ctx.state (task)", NOTHING => |ctx| ctx.state(&task_run()).await,
        "read_other_run": "ctx.state (durable)", NOTHING => |ctx| ctx.state(&flow_run()).await,
        "read_other_run": "ctx.state (graph)", NOTHING => |ctx| ctx.state(&graph_run()).await,
        "read_other_run": "ctx.published (task)", NOTHING => |ctx| ctx.published(&task_run(), PRICE).await,
        "read_other_run": "ctx.published (durable)", NOTHING => |ctx| {
            ctx.published(&flow_run(), PRICE).await
        },
        "read_other_run": "ctx.published (graph)", NOTHING => |ctx| {
            ctx.published(&graph_run(), PRICE).await
        },
    }
}

fn waits(calls: &mut Vec<ContextCall>, before: &Before) {
    body_calls! { calls;
        "wait_first": "ctx.wait (signal)", NOTHING => |ctx| ctx.wait(SIGNAL.arrival(), WAIT).await,
        "wait_first": "ctx.wait (question)", NOTHING => |ctx| ctx.wait(QUESTION.arrival(), WAIT).await,
        "wait_first": "ctx.wait (end request)", NOTHING => |ctx| {
            ctx.wait(EndRequest::arrival(), WAIT).await
        },
        "wait_first": "ctx.wait_first (signal)", NOTHING => |ctx| {
            let members = (SIGNAL.arrival(), ChangeOf::end(&task_run()));
            let answer = ctx.first_of_named_members(members, WAIT, Unfinished::LetRun).await;
            NamedFirst { names: ["waited", "task_end"], answer }
        },
        "wait_first": "ctx.wait_first (question)", NOTHING => |ctx| {
            let members = (QUESTION.arrival(), ChangeOf::end(&task_run()));
            let answer = ctx.first_of_named_members(members, WAIT, Unfinished::LetRun).await;
            NamedFirst { names: ["waited", "task_end"], answer }
        },
        "wait_first": "ctx.wait_first (end request)", NOTHING => |ctx| {
            let members = (EndRequest::arrival(), ChangeOf::end(&task_run()));
            let answer = ctx.first_of_named_members(members, WAIT, Unfinished::LetRun).await;
            NamedFirst { names: ["waited", "task_end"], answer }
        },
        "wait_first": "ctx.wait_first_list (task step)", before.task_step => |ctx| {
            let started = ctx.start_step(SampleTask::step_call(1)).await;
            ctx.wait_first_list(vec![started], WAIT).await
        },
        "wait_all": "ctx.wait_all_list (task step)", before.task_step => |ctx| {
            let started = ctx.start_step(SampleTask::step_call(1)).await;
            ctx.wait_all_list_or_signal(vec![started], SIGNAL.arrival(), WAIT).await
        },
    }
    waits_for! { calls;
        "task step", before.task_step => |ctx| ctx.start_step(SampleTask::step_call(1)).await,
        "durable child", before.child_step => |ctx| {
            ctx.start_child(SampleFlow::child_call(1), ChildAtParentEnd::Cancel).await
        },
        "graph child", before.child_step => |ctx| {
            ctx.start_child(SampleGraph::child_call(1), ChildAtParentEnd::Cancel).await
        },
        "end of a task run", NOTHING => |ctx| ChangeOf::end(&task_run()),
        "end of a durable run", NOTHING => |ctx| ChangeOf::end(&flow_run()),
        "end of a graph run", NOTHING => |ctx| ChangeOf::end(&graph_run()),
        "state of a durable run", NOTHING => |ctx| ChangeOf::state_after(&flow_run(), token()),
        "state of a graph run", NOTHING => |ctx| ChangeOf::state_after(&graph_run(), token()),
        "published by a task run", NOTHING => |ctx| ChangeOf::published_after(&task_run(), PRICE, token()),
        "published by a durable run", NOTHING => |ctx| ChangeOf::published_after(&flow_run(), PRICE, token()),
        "published by a graph run", NOTHING => |ctx| ChangeOf::published_after(&graph_run(), PRICE, token()),
        "reply", before.asked => |ctx| {
            let question = QUESTION.with(numbered());
            let sent = ctx.signal(&flow_run(), question).await.expect("an accepted signal");
            ChangeOf::reply(&sent)
        },
    }
}
