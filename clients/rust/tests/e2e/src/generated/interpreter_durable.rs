use std::collections::BTreeMap;
use std::time::Duration;

use horsies::{ChildAtParentEnd, KeyedSent, RunStop, WorkflowContext};
use serde_json::{Value, json};

use crate::generated::case_model::{Ending, FinalEnding, Member, Run, Stmt, Work, canonical_run};
use crate::generated::logs::{SendRecord, StartRecord, with_logs};
use crate::generated::palette::PaletteOps;
use crate::generated::palette_types::{
    GEN_PATCH, GEN_PUBLISHED, GenError, GenPublished, PaletteNodeValue, RunIn, WorkIn,
};
use crate::generated::views::{
    view_of_durable_child_outcome, view_of_graph_child_outcome, view_of_step_outcome,
};

use super::{
    Flow, Handle, MemberAnswer, Slot, StepPending, StepResult, after_failure_durable,
    after_failure_graph, after_failure_step, hooks_of, once_of, read_record, slot_of_handle,
    stop_step_tuple_async, trail_of, work_input,
};
use crate::generated::wait_dispatch::{wait_all_async, wait_first_async};

struct RunState {
    handles: BTreeMap<String, Handle>,
    entries: Vec<Value>,
}

fn ending_from_final(ending: &FinalEnding) -> Ending {
    match ending {
        FinalEnding::ReturnOk {} => Ending::ReturnOk {},
        FinalEnding::ReturnErr { code } => Ending::ReturnErr { code: code.clone() },
        FinalEnding::BodyRaises {} => Ending::BodyRaises {},
    }
}

fn log_send(sender: &str, work: &Work, run_id: &str) {
    with_logs(|logs| {
        logs.sends.push(SendRecord {
            sender: sender.to_owned(),
            work_path: work.path.clone(),
            task_name: work.palette_task.clone(),
            run_id: run_id.to_owned(),
        })
    });
}

fn log_start(sender: &str, child_path: &str) {
    with_logs(|logs| {
        logs.starts.push(StartRecord {
            sender: sender.to_owned(),
            child_path: child_path.to_owned(),
        })
    });
}

async fn send_call_async(
    ops: &PaletteOps,
    ctx: &WorkflowContext,
    work: &Work,
    step_in: &WorkIn,
    key: Option<&crate::generated::case_model::SendKey>,
    sender: &str,
) -> String {
    let call = (ops.task_call)(&work.palette_task, step_in.clone())
        .unwrap_or_else(|| panic!("{} cannot be sent", work.path));
    if let Some(key) = key {
        match ctx.send_keyed(call, once_of(key)).await {
            Ok(KeyedSent::Sent(sent)) => {
                log_send(sender, work, &sent.run.id().to_string());
                if sent.already_sent {
                    "replayed".to_owned()
                } else {
                    "sent".to_owned()
                }
            }
            Ok(KeyedSent::KeyConflict(_)) => "key_conflict".to_owned(),
            Err(horsies::sets::RecordedKeyedNewRunReason::RunLimitFull(_)) => {
                "run_limit_full".to_owned()
            }
            Err(other) => format!("unmodelled {other:?}"),
        }
    } else {
        match ctx.send(call).await {
            Ok(sent) => {
                log_send(sender, work, &sent.run.id().to_string());
                if sent.already_sent {
                    "replayed".to_owned()
                } else {
                    "sent".to_owned()
                }
            }
            Err(horsies::sets::RecordedNewRunReason::RunLimitFull(_)) => {
                "run_limit_full".to_owned()
            }
            Err(other) => format!("unmodelled {other:?}"),
        }
    }
}

async fn start_call_word_async<S: horsies::StartCall>(
    ctx: &WorkflowContext,
    call: S,
    key: Option<horsies::Once>,
    sender: &str,
    child_path: &str,
) -> String {
    let started = match key {
        Some(key) => match ctx.start_keyed(call, key).await {
            Ok(horsies::KeyedStarted::Started(started)) => Ok(started),
            Ok(horsies::KeyedStarted::KeyConflict(_)) => Err("key_conflict"),
            Err(_) => Err("unmodelled"),
        },
        None => match ctx.start(call).await {
            Ok(started) => Ok(started),
            Err(_) => Err("unmodelled"),
        },
    };
    match started {
        Ok(started) => {
            log_start(sender, child_path);
            if started.already_started {
                "replayed".to_owned()
            } else {
                "started".to_owned()
            }
        }
        Err(word) => word.to_owned(),
    }
}

async fn start_root_call_async(
    ops: &PaletteOps,
    ctx: &WorkflowContext,
    child: &Run,
    key: Option<&crate::generated::case_model::SendKey>,
    sender: &str,
) -> String {
    let key = key.map(once_of);
    let child_path = child.path().to_owned();
    match child {
        Run::Durable { version, .. } => {
            let call = (ops.durable_call)(
                *version,
                RunIn {
                    text: canonical_run(child),
                },
            );
            start_call_word_async(ctx, call, key, sender, &child_path).await
        }
        Run::Graph { .. } => {
            let call = (ops.graph_call)(RunIn {
                text: canonical_run(child),
            });
            start_call_word_async(ctx, call, key, sender, &child_path).await
        }
    }
}

async fn execute_async(
    ops: &PaletteOps,
    ctx: &WorkflowContext,
    state: &mut RunState,
    index: usize,
    stmt: &Stmt,
    path: &str,
) -> Flow {
    match stmt {
        Stmt::RunStep {
            kind,
            work,
            on_fail,
        } => {
            let step_in = work_input(work, kind);
            let hooks = hooks_of(ops, work);
            let outcome: StepResult = match kind.as_str() {
                "queued" => {
                    let call = (ops.task_call)(&work.palette_task, step_in)
                        .unwrap_or_else(|| panic!("{} is no queued task", work.path));
                    if hooks.is_empty() {
                        ctx.run_step(call).await
                    } else {
                        ctx.run_step_with_end_hooks(call, hooks).await
                    }
                }
                "inline" => {
                    let call = (ops.inline_call)(&work.palette_task, step_in)
                        .unwrap_or_else(|| panic!("{} is no inline task", work.path));
                    if hooks.is_empty() {
                        ctx.run_inline_step(call).await
                    } else {
                        ctx.run_inline_step_with_end_hooks(call, hooks).await
                    }
                }
                "database" => {
                    let call = (ops.database_call)(&work.palette_task, step_in)
                        .unwrap_or_else(|| panic!("{} is no database task", work.path));
                    if hooks.is_empty() {
                        ctx.run_database_step(call).await
                    } else {
                        ctx.run_database_step_with_end_hooks(call, hooks).await
                    }
                }
                other => panic!("unknown step kind {other}"),
            };
            state.entries.push(json!({
                "i": index,
                "s": "run_step",
                "view": view_of_step_outcome(&outcome),
            }));
            after_failure_step(on_fail, &outcome, path, &state.entries)
        }
        Stmt::StartStep { label, work } => {
            let step_in = work_input(work, "queued");
            let call = (ops.task_call)(&work.palette_task, step_in)
                .unwrap_or_else(|| panic!("{} is no queued task", work.path));
            let hooks = hooks_of(ops, work);
            let pending = if hooks.is_empty() {
                ctx.start_step(call).await
            } else {
                ctx.start_step_with_end_hooks(call, hooks).await
            };
            state.handles.insert(label.clone(), Handle::Step(pending));
            Flow::Continue
        }
        Stmt::StartStepList { label, works, .. } => {
            let mut pending_list: Vec<StepPending> = Vec::new();
            for work in works {
                let step_in = work_input(work, "queued");
                let call = (ops.task_call)(&work.palette_task, step_in)
                    .unwrap_or_else(|| panic!("{} is no queued task", work.path));
                let hooks = hooks_of(ops, work);
                let pending = if hooks.is_empty() {
                    ctx.start_step(call).await
                } else {
                    ctx.start_step_with_end_hooks(call, hooks).await
                };
                pending_list.push(pending);
            }
            state
                .handles
                .insert(label.clone(), Handle::List(pending_list));
            Flow::Continue
        }
        Stmt::RunChild { child, on_fail } => match child.as_ref() {
            Run::Durable { version, .. } => {
                let call = (ops.durable_call)(
                    *version,
                    RunIn {
                        text: canonical_run(child),
                    },
                );
                let outcome = ctx.run_child(call).await;
                state.entries.push(json!({
                    "i": index,
                    "s": "run_child",
                    "view": view_of_durable_child_outcome(&outcome),
                }));
                after_failure_durable(on_fail, &outcome, path, &state.entries)
            }
            Run::Graph { .. } => {
                let call = (ops.graph_call)(RunIn {
                    text: canonical_run(child),
                });
                let outcome = ctx.run_child(call).await;
                state.entries.push(json!({
                    "i": index,
                    "s": "run_child",
                    "view": view_of_graph_child_outcome(&outcome),
                }));
                after_failure_graph(on_fail, &outcome, path, &state.entries)
            }
        },
        Stmt::StartChild {
            label,
            child,
            at_parent_end,
        } => {
            let when = if at_parent_end == "KEEP_RUNNING" {
                ChildAtParentEnd::KeepRunning
            } else {
                ChildAtParentEnd::Cancel
            };
            match child.as_ref() {
                Run::Durable { version, .. } => {
                    let call = (ops.durable_call)(
                        *version,
                        RunIn {
                            text: canonical_run(child),
                        },
                    );
                    let pending = ctx.start_child(call, when).await;
                    state
                        .handles
                        .insert(label.clone(), Handle::Durable(pending));
                }
                Run::Graph { .. } => {
                    let call = (ops.graph_call)(RunIn {
                        text: canonical_run(child),
                    });
                    let pending = ctx.start_child(call, when).await;
                    state.handles.insert(label.clone(), Handle::Graph(pending));
                }
            }
            Flow::Continue
        }
        Stmt::WaitFirst { members, until } => {
            let mut slots: Vec<Slot> = Vec::new();
            for member in members {
                match member {
                    Member::PendingMember { label } => {
                        let handle = state
                            .handles
                            .get(label)
                            .unwrap_or_else(|| panic!("unknown label {label}"));
                        slots.push(slot_of_handle(handle, label));
                    }
                    Member::ArrivalMember {
                        signal, match_key, ..
                    } => slots.push(Slot::Arrival {
                        signal: signal.clone(),
                        match_key: match_key.clone(),
                    }),
                }
            }
            let bound = Duration::from_secs(3600 * u64::try_from(*until).unwrap_or(0));
            let result = wait_first_async(ctx, &slots, bound).await;
            let mut entry = json!({"i": index, "s": "wait_first"});
            if let Some(winner) = result.winner {
                let member = &members[winner];
                match member {
                    Member::PendingMember { label } => {
                        entry["winner"] = json!(label);
                        match result.answer.expect("a winner has an answer") {
                            MemberAnswer::Signal(_) => panic!("a pending member got a signal"),
                            other => entry["view"] = other.view(),
                        }
                    }
                    Member::ArrivalMember { label, signal, .. } => {
                        entry["winner"] = json!(label);
                        match result.answer.expect("a winner has an answer") {
                            MemberAnswer::Signal(received) => {
                                entry["signal"] = json!(signal);
                                entry["payload"] = json!(received.payload.payload_text());
                            }
                            _ => panic!("an arrival member got a pending outcome"),
                        }
                    }
                }
            } else {
                entry["winner"] = json!("TIME_REACHED");
            }
            state.entries.push(entry);
            Flow::Continue
        }
        Stmt::WaitAll { labels } => {
            let mut slots: Vec<Slot> = Vec::new();
            for label in labels {
                let handle = state
                    .handles
                    .get(label)
                    .unwrap_or_else(|| panic!("unknown label {label}"));
                slots.push(slot_of_handle(handle, label));
            }
            let answers = wait_all_async(ctx, &slots).await;
            let views: Vec<Value> = answers.iter().map(MemberAnswer::view).collect();
            state
                .entries
                .push(json!({"i": index, "s": "wait_all", "views": views}));
            Flow::Continue
        }
        Stmt::WaitAllList { label } => {
            let pending = match state
                .handles
                .get(label)
                .unwrap_or_else(|| panic!("unknown label {label}"))
            {
                Handle::List(items) => items.clone(),
                _ => panic!("label {label} is not a list"),
            };
            let outcomes = ctx.wait_all_list(pending).await;
            let views: Vec<Value> = outcomes.iter().map(view_of_step_outcome).collect();
            state
                .entries
                .push(json!({"i": index, "s": "wait_all_list", "views": views}));
            Flow::Continue
        }
        Stmt::StopSteps { labels } => {
            let mut pending: Vec<StepPending> = Vec::new();
            for label in labels {
                match state
                    .handles
                    .get(label)
                    .unwrap_or_else(|| panic!("unknown label {label}"))
                {
                    Handle::Step(item) => pending.push(item.clone()),
                    _ => panic!("label {label} is not a step"),
                }
            }
            stop_step_tuple_async(ctx, pending).await;
            state.entries.push(json!({"i": index, "s": "stop"}));
            Flow::Continue
        }
        Stmt::Sleep { units } => {
            let duration = Duration::from_secs(3600 * u64::try_from(*units).unwrap_or(0));
            ctx.sleep(duration).await;
            state.entries.push(json!({"i": index, "s": "sleep"}));
            Flow::Continue
        }
        Stmt::Publish { text } => {
            ctx.publish(GEN_PUBLISHED, GenPublished { text: text.clone() })
                .await;
            state.entries.push(json!({"i": index, "s": "publish"}));
            Flow::Continue
        }
        Stmt::Read { kind } => {
            let answer = match kind.as_str() {
                "now" => ctx.now().await.to_rfc3339(),
                "new_id" => ctx.new_id().await.to_string(),
                "origin" => format!("{:?}", ctx.origin()),
                "root_origin" => format!("{:?}", ctx.root_origin()),
                "segment_steps_left" => ctx.segment_steps_left().to_string(),
                "patch_applies" => {
                    let applies = ctx.patch_applies(GEN_PATCH).await;
                    if applies {
                        "True".to_owned()
                    } else {
                        "False".to_owned()
                    }
                }
                other => panic!("unknown read kind {other}"),
            };
            read_record(path, index, kind, answer);
            state.entries.push(json!({
                "i": index,
                "s": "read",
                "kind": kind,
            }));
            Flow::Continue
        }
        Stmt::Record { text } => {
            let answer = ctx
                .record(|| text.clone())
                .await
                .unwrap_or_else(|refused| panic!("{path}: record refused: {refused:?}"));
            read_record(path, index, "record", answer.clone());
            state.entries.push(json!({
                "i": index,
                "s": "record",
                "value": answer,
            }));
            Flow::Continue
        }
        Stmt::Send { work, key } => {
            let step_in = work_input(work, "queued");
            let answer = send_call_async(ops, ctx, work, &step_in, key.as_ref(), path).await;
            state.entries.push(json!({
                "i": index,
                "s": "send",
                "answer": answer,
            }));
            Flow::Continue
        }
        Stmt::StartRun { child, key } => {
            let answer = start_root_call_async(ops, ctx, child, key.as_ref(), path).await;
            state.entries.push(json!({
                "i": index,
                "s": "start_run",
                "answer": answer,
            }));
            Flow::Continue
        }
    }
}

pub async fn interpret_durable_async(
    ops: &PaletteOps,
    ctx: WorkflowContext,
    input: RunIn,
) -> Result<PaletteNodeValue, RunStop<GenError>> {
    let run = crate::generated::case_model::parse_run(&input.text)
        .unwrap_or_else(|cause| panic!("durable input is not a run: {cause}"));
    let Run::Durable {
        path,
        version: _,
        body,
        ending,
    } = run
    else {
        panic!("durable input is not a durable run");
    };
    let mut state = RunState {
        handles: BTreeMap::new(),
        entries: Vec::new(),
    };
    for (index, stmt) in body.iter().enumerate() {
        match execute_async(ops, &ctx, &mut state, index, stmt, &path).await {
            Flow::Continue => {}
            Flow::Stop(stop) => return Err(stop),
        }
    }
    match ending {
        Ending::ReturnOk {} => Ok(PaletteNodeValue::RunSummary {
            path: path.clone(),
            entries: trail_of(&state.entries),
        }),
        Ending::ReturnErr { code } => Err(RunStop::Failed(GenError::new(
            code,
            path.clone(),
            trail_of(&state.entries),
        ))),
        Ending::BodyRaises {} => {
            panic!("{path}: the body raises after its last statement")
        }
        Ending::NewSegment {
            version,
            body: next_body,
            ending: next_ending,
        } => {
            let next_run = Run::Durable {
                path: path.clone(),
                version,
                body: next_body,
                ending: ending_from_final(&next_ending),
            };
            let next_input = RunIn {
                text: canonical_run(&next_run),
            };
            match (ops.async_new_segment)(&ctx, version, next_input) {
                Ok(segment) => Err(RunStop::NewSegment(segment)),
                Err(refused) => panic!("{path}: new_segment refused: {refused:?}"),
            }
        }
    }
}
