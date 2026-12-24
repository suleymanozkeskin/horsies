//! The Rust client reads every recorded answer of the core as the record says
//! (`core/tests/fixtures/wire_answers/outcomes.jsonl`), which the Python and the TypeScript client read too.

mod calls;
mod comparison;
mod debug_tree;
mod samples;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::Poll;

use horsies_core::operations::wire::WireReply;
use serde_json::Value;

use crate::HorsiesDefect;
use calls::{GivenTexts, OutcomeText};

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

/// The text of the outcome, or the defect that the call ended with as `Defect("..")`.
async fn text_or_defect(mut outcome: OutcomeText) -> String {
    poll_fn(
        |context| match catch_unwind(AssertUnwindSafe(|| outcome.as_mut().poll(context))) {
            Ok(Poll::Ready(text)) => Poll::Ready(text),
            Ok(Poll::Pending) => Poll::Pending,
            Err(panic) => match panic.downcast::<HorsiesDefect>() {
                Ok(defect) => Poll::Ready(format!(
                    "Defect({:?})",
                    format!("{}: {}", defect.subject, defect.cause)
                )),
                Err(other) => std::panic::resume_unwind(other),
            },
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
            let code = <horsies_core::check::CheckProblemCode as horsies_core::catalog::CodeEnum>::VARIANTS
                .iter()
                .find(|known| horsies_core::catalog::CodeEnum::wire_value(*known) == code)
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

/// Writes the `Debug` text of each outcome beside the recorded one.
#[tokio::test]
#[ignore = "writes the outcomes as Debug texts, for a reader of a difference"]
async fn dump_the_outcomes_as_debug_texts() {
    let mut out = String::new();
    for one in read_outcomes().await {
        let row = serde_json::json!({"operation": one.operation, "call": one.call, "recorded": one.recorded, "debug": one.found});
        writeln!(out, "{row}").expect("a text takes text");
    }
    let path =
        std::env::var("RECORDED_ANSWERS_DUMP").expect("RECORDED_ANSWERS_DUMP names the file");
    std::fs::write(path, out).expect("write the dump");
}

#[tokio::test]
async fn each_call_reads_an_answer_of_the_core_as_the_record_says() {
    let mut differences: BTreeMap<String, u32> = BTreeMap::new();
    for one in read_outcomes().await {
        let found = debug_tree::tree_of(&one.found);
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
