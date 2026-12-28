//! The Rust client reads every recorded answer of the core as the record says
//! (`core/tests/fixtures/wire_answers/outcomes.jsonl`), which the Python and the TypeScript client read too.

mod calls;
mod comparison;
mod context_calls;
mod core_answers;
pub(crate) mod core_context;
mod debug_tree;
mod samples;

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::task::Poll;

use perennial_core::operations::wire::WireReply;
use serde_json::Value;

use crate::PerennialDefect;
use crate::WorkflowContext;
use crate::panics::UnreadableRecordDefect;
use calls::{GivenTexts, OutcomeText};
use context_calls::AnswerText;
use core_context::{CoreContext, RecordedAnswer};
use debug_tree::Tree;

fn fixture(file: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../core/tests/fixtures/wire_answers")
        .join(file);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

fn given_texts() -> GivenTexts {
    let shapes: Value = serde_json::from_str(&fixture("shapes.json")).expect("JSON");
    let text = |name: &str| shapes["texts"][name].as_str().expect("a text").to_owned();
    GivenTexts {
        token: text("token"),
        cursor: text("next"),
        position: text("position"),
        worker: text("worker"),
        lost_calls: shapes["lost_calls"].clone(),
        held_calls: held_calls(),
    }
}

/// The text of a held call of each verb, out of the recorded answers: of the sample task or of the sample durable
/// function where the call names its definition.
fn held_calls() -> BTreeMap<String, String> {
    let mut texts = BTreeMap::new();
    for line in fixture("outcomes.jsonl").lines() {
        let line: Value = serde_json::from_str(line).expect("a line is JSON");
        let answer = &line["answer"];
        let call = match &answer["call"] {
            Value::Null => &answer["outcome"]["call"],
            call => call,
        };
        let form = &call["definition"]["form"]["kind"];
        if let (Some(verb), Some(text)) = (call["verb"]["kind"].as_str(), call["text"].as_str())
            && (form.is_null() || form == "durable_function")
        {
            texts.insert(verb.to_owned(), text.to_owned());
        }
    }
    texts
}

fn bytes_of_base64(text: &str) -> Vec<u8> {
    const LETTERS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut bytes = Vec::new();
    let (mut held, mut bits) = (0_u32, 0_u32);
    for letter in text.bytes().filter(|letter| *letter != b'=') {
        let value = LETTERS
            .iter()
            .position(|one| *one == letter)
            .expect("a base64 letter");
        held = (held << 6) | u32::try_from(value).expect("below 64");
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            bytes.push(u8::try_from((held >> bits) & 0xff).expect("a byte"));
        }
    }
    bytes
}

/// The outcome of one call for one recorded answer: what the record says, and the `Debug` text of this client.
struct ReadOutcome {
    operation: &'static str,
    call: String,
    recorded: Value,
    found: String,
}

/// A defect of the client as `Defect("..")`, or a record that the declared type cannot read as the record names it.
/// Another panic goes on.
fn text_of_defect(panic: Box<dyn Any + Send>) -> String {
    let panic = match panic.downcast::<PerennialDefect>() {
        Ok(defect) => {
            return format!(
                "Defect({:?})",
                format!("{}: {}", defect.subject, defect.cause)
            );
        }
        Err(other) => other,
    };
    match panic.downcast::<UnreadableRecordDefect>() {
        Ok(unreadable) => format!("UnreadableRecord {{ record: {:?} }}", unreadable.record),
        Err(other) => std::panic::resume_unwind(other),
    }
}

/// The text of the outcome, or the defect that the call ended with.
async fn text_or_defect(mut outcome: OutcomeText) -> String {
    poll_fn(
        |context| match catch_unwind(AssertUnwindSafe(|| outcome.as_mut().poll(context))) {
            Ok(Poll::Ready(text)) => Poll::Ready(text),
            Ok(Poll::Pending) => Poll::Pending,
            Err(panic) => Poll::Ready(text_of_defect(panic)),
        },
    )
    .await
}

/// Whether `answer` is a check that found a problem with a code that this client never gets: the catalog
/// (`spec/model/catalog.toml`) names the clients of such a code, with the cause.
fn is_of_another_client(answer: &Value) -> bool {
    answer["problems"].as_array().is_some_and(|problems| {
        problems.iter().any(|problem| {
            let code = problem["code"].as_str().expect("a code");
            let code = <perennial_core::check::CheckProblemCode as perennial_core::catalog::CodeEnum>::VARIANTS
                .iter()
                .find(|known| perennial_core::catalog::CodeEnum::wire_value(*known) == code)
                .expect("a check code of the core");
            crate::mirror::check_problem_code_of_core(*code).is_none()
        })
    })
}

/// The outcome of each recorded call that the table of this client has.
async fn read_outcomes() -> Vec<ReadOutcome> {
    let client = samples::sample_client();
    let calls = calls::calls(&given_texts());
    let mut outcomes = Vec::new();
    for line in fixture("outcomes.jsonl").lines() {
        let line: Value = serde_json::from_str(line).expect("a line is JSON");
        let reply = WireReply::Answered {
            meta: serde_json::json!({"answer": line["answer"]})
                .to_string()
                .into_bytes(),
            values: bytes_of_base64(line["values"].as_str().expect("the value bytes")),
        };
        if is_of_another_client(&line["answer"]) {
            continue;
        }
        for outcome in line["outcomes"].as_array().expect("outcomes") {
            for name in outcome["calls"].as_array().expect("names") {
                let name = name.as_str().expect("a name");
                let Some(call) = calls
                    .iter()
                    .find(|call| call.operation == line["operation"] && call.name == name)
                else {
                    continue;
                };
                outcomes.push(ReadOutcome {
                    operation: call.operation,
                    call: name.to_owned(),
                    recorded: outcome["outcome"].clone(),
                    found: text_or_defect((call.run)(client.with_recorded_reply(reply.clone())))
                        .await,
                });
            }
        }
    }
    outcomes
}

/// The operations of the context record that this client does not read from it.
///
/// - `invalid_call`, `unanswered`: the core gives this client the failure itself. The record has only its code and text.
/// - `record_finish`: the slot that the call takes is made by the core only.
/// - `new_segment`: the core gives this client a value of its own type, and only one of its kinds.
const CONTEXT_OPERATIONS_NOT_READ: [&str; 4] =
    ["invalid_call", "unanswered", "record_finish", "new_segment"];

/// The recorded answer of one context call, as the calls of a body take it. `None`: the core alone can make it.
fn recorded_context_answer(
    operation: &str,
    answer: &Value,
    values: &[u8],
) -> Option<RecordedAnswer> {
    Some(match operation {
        "signal_or_start" => {
            let (answer, retention) = core_answers::signal_or_start_of(answer, values);
            RecordedAnswer::SignalOrStart(answer, retention)
        }
        "segment_steps_left" => {
            let left = answer.as_u64().and_then(|left| u32::try_from(left).ok());
            RecordedAnswer::SegmentStepsLeft(left.expect("a count of steps"))
        }
        _ => RecordedAnswer::Context(core_answers::answer_of(operation, answer, values)?),
    })
}

/// The first recorded answer of an accepted signal.
fn accepted_signal(lines: &[Value]) -> AnswerText {
    let line = lines
        .iter()
        .find(|line| line["operation"] == "signal" && line["answer"]["kind"] == "accepted")
        .expect("the record has an accepted signal");
    AnswerText {
        operation: "signal",
        answer: line["answer"].clone(),
        values: bytes_of_base64(line["values"].as_str().expect("the value bytes")),
    }
}

/// The outcome of each recorded call of a durable body.
async fn read_context_outcomes() -> Vec<ReadOutcome> {
    let client = samples::sample_client();
    let lines: Vec<Value> = fixture("context_outcomes.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).expect("a line is JSON"))
        .collect();
    let calls = context_calls::context_calls(accepted_signal(&lines));
    let mut outcomes = Vec::new();
    for line in &lines {
        let operation = line["operation"].as_str().expect("an operation");
        if CONTEXT_OPERATIONS_NOT_READ.contains(&operation) {
            continue;
        }
        let values = bytes_of_base64(line["values"].as_str().expect("the value bytes"));
        for outcome in line["outcomes"].as_array().expect("outcomes") {
            for name in outcome["calls"].as_array().expect("names") {
                let call = calls
                    .iter()
                    .find(|call| call.operation == operation && call.name == *name)
                    .unwrap_or_else(|| panic!("the table has no call {operation}: {name}"));
                let read =
                    catch_unwind(|| recorded_context_answer(operation, &line["answer"], &values));
                let answer = match read {
                    Ok(Some(answer)) => answer,
                    Ok(None) => continue,
                    // The core refuses to read the answer, so the record holds one that the core never gives.
                    Err(_) => {
                        outcomes.push(ReadOutcome {
                            operation: call.operation,
                            call: call.name.clone(),
                            recorded: outcome["outcome"].clone(),
                            found: "NotAnAnswerOfTheCore".to_owned(),
                        });
                        continue;
                    }
                };
                let mut answers = call.answers_before();
                answers.push(answer);
                let context = WorkflowContext::recorded(
                    CoreContext::recorded(answers),
                    client.call_specs(),
                    Arc::new(samples::SampleCodec),
                    "sample_flow",
                );
                outcomes.push(ReadOutcome {
                    operation: call.operation,
                    call: call.name.clone(),
                    recorded: comparison::without_details(&outcome["outcome"]),
                    found: text_or_defect((call.run)(context)).await,
                });
            }
        }
    }
    outcomes
}

/// Writes the `Debug` text of each outcome beside the recorded one.
#[tokio::test]
#[ignore = "writes the outcomes as Debug texts, for a reader of a difference"]
async fn dump_the_outcomes_as_debug_texts() {
    let mut out = String::new();
    let context = read_context_outcomes().await;
    for one in read_outcomes().await.into_iter().chain(context) {
        let row = serde_json::json!({"operation": one.operation, "call": one.call, "recorded": one.recorded, "debug": one.found});
        writeln!(out, "{row}").expect("a text takes text");
    }
    let path =
        std::env::var("RECORDED_ANSWERS_DUMP").expect("RECORDED_ANSWERS_DUMP names the file");
    std::fs::write(path, out).expect("write the dump");
}

#[tokio::test]
async fn each_call_reads_an_answer_of_the_core_as_the_record_says() {
    assert_as_recorded(&read_outcomes().await, |found| found);
}

#[tokio::test]
async fn each_call_of_a_durable_body_reads_an_answer_of_the_core_as_the_record_says() {
    assert_as_recorded(
        &read_context_outcomes().await,
        comparison::tree_without_details,
    );
}

/// `compared`: the part of an outcome that the record is compared with.
fn assert_as_recorded(outcomes: &[ReadOutcome], compared: fn(Tree) -> Tree) {
    let mut differences: BTreeMap<String, u32> = BTreeMap::new();
    for one in outcomes {
        let found = compared(debug_tree::tree_of(&one.found));
        for difference in comparison::differences_between(&one.recorded, &found, "outcome") {
            *differences
                .entry(format!("{} {difference}", one.call))
                .or_default() += 1;
        }
    }
    let report: Vec<String> = differences
        .iter()
        .map(|(difference, count)| format!("{count} x {difference}"))
        .collect();
    assert!(report.is_empty(), "{}", report.join("\n"));
}
