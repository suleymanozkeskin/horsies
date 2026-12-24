//! A command through `run_wire`: no repeat runs one. A call that loses one reply
//! repairs it itself with its own command id, and the text of a command that an
//! earlier version wrote is a refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use super::tests::hooks;
use crate::broker::repeat::{encode_text_form, TextFormKind};
use crate::operations::commands::test_kit::seam_of;
use crate::operations::commands::{CreateSchedule, PauseQueue};
use crate::operations::wire::families::commands::test_support::{call, REASON};
use crate::operations::wire::families::sends::test_support::whole;
use crate::operations::wire::test_support::{answered, refused, WireFixture};
use crate::operations::{CallName, CoreOperation};

const INPUT: &[u8] = b"{\"n\":1}";

fn definition(name: &str) -> Value {
    json!({
        "name": name,
        "target": {"kind": "task", "name": "plain_task", "priority": null, "deadline_after": null},
        "input": {"offset": 0, "length": INPUT.len()},
        "pattern": {"kind": "interval", "every": "PT1H"},
        "timezone": "UTC",
        "catch_up": 3,
        "retention": {"kind": "days", "count": 14},
        "reason": REASON,
    })
}

/// The effect that `op` answers after its first reply was lost: the next try of
/// the same call finds the stored answer of its own command id.
async fn effect_after_one_lost_reply(
    lost: CallName,
    op: &str,
    args: Value,
    values: &[u8],
) -> Value {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    hooks.arm(lost);
    let (answer, _) = answered(call(&fixture.client, op, args, values).await);
    answer["effect"].clone()
}

#[tokio::test]
async fn a_queue_pause_that_loses_one_reply_answers_its_own_stored_answer() {
    let args = json!({"name": "default", "reason": REASON});
    let effect = effect_after_one_lost_reply(PauseQueue::CALL, "pause_queue", args, &[]).await;
    assert_eq!(effect, "ALREADY_APPLIED");
}

#[tokio::test]
async fn a_schedule_create_that_loses_one_reply_answers_its_own_stored_answer() {
    let args = definition("lost.create");
    let effect =
        effect_after_one_lost_reply(CreateSchedule::CALL, "create_schedule", args, INPUT).await;
    assert_eq!(effect, "ALREADY_APPLIED");
}

#[tokio::test]
async fn the_text_of_a_lost_command_is_refused_and_names_the_same_call() {
    let fixture = WireFixture::new().await;
    let text = encode_text_form(
        TextFormKind::OutcomeUnknown,
        br#"{"op":"pause_queue","command_id":"01890000-0000-7000-8000-000000000001"}"#,
    )
    .expect("a short payload has a text form");
    let args = json!({ "lost": whole(text.as_bytes()) });

    let record = refused(call(&fixture.client, "repeat", args, text.as_bytes()).await);

    assert_eq!(record["class"], "InvalidCall", "{record}");
    assert_eq!(record["code"], "TEXT_OF_ANOTHER_KIND", "{record}");
    let detail = record["detail"].as_str().expect("a detail");
    assert!(detail.contains("make the same call again"), "{record}");
}
