//! The schedule operations through `run_wire`: the definition read at the
//! boundary (target, input slot, pattern document, time zone, retention),
//! each answer in its wire form, and the fire history page.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use crate::client::operation_tests::wire_commands_test_support::{
    invalid_call_of, shape_refused_path, REASON,
};
use crate::client::operation_tests::wire_support::{answered, refused, WireFixture};
use perennial_core_model::core::schedule_times::parse_schedule_pattern;
use perennial_core_store::test_support::sql;

/// The input of the schedules of the tests, in its value slot.
const INPUT: &[u8] = br#"{"k":"v"}"#;

/// The arguments of a schedule of the task `plain_task` named `name`, every
/// hour, kept 14 days; the input is the first slot of the value area.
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

/// Creates the schedule `name` and gives its first fire time.
async fn create(fixture: &WireFixture, name: &str) -> i64 {
    let (created, _) = answered(
        fixture
            .call("create_schedule", definition(name), INPUT)
            .await,
    );
    assert_eq!(created["effect"], "APPLIED");
    created["first_fire_at"].as_i64().expect("a fire time")
}

fn named(name: &str) -> Value {
    json!({"name": name, "reason": REASON})
}

#[tokio::test]
async fn a_schedule_created_on_the_wire_keeps_the_retention_class_of_its_days_and_target_family() {
    let fixture = WireFixture::new().await;
    create(&fixture, "wire.create").await;
    let stored: i16 = sql::query_scalar(
        "SELECT d.retention_class_id FROM perennial.perennial_schedule_definitions d \
         JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = d.schedule_name_id \
         WHERE n.name = 'wire.create'",
    )
    .fetch_one(&fixture.fx.pool)
    .await
    .expect("the definition is stored");
    assert_eq!(stored, fixture.fx.period_14d_class);
}

/// The database stores the JSON form of a pattern, which is longer than its
/// expression: 282 and 344 bytes for these two.
#[tokio::test]
async fn a_schedule_of_an_ordinary_cron_expression_is_stored_with_its_whole_pattern() {
    let fixture = WireFixture::new().await;
    for (name, expression) in [
        ("wire.cron_days", "0 9 1,15 * 1-5"),
        ("wire.cron_months", "0 7 * 1-6,9-12 1-5"),
    ] {
        let mut args = definition(name);
        args["pattern"] = json!(expression);
        let (created, _) = answered(fixture.call("create_schedule", args, INPUT).await);
        assert_eq!(created["effect"], "APPLIED", "{expression}");
        let stored: String = sql::query_scalar(
            "SELECT d.pattern FROM perennial.perennial_schedule_definitions d \
             JOIN perennial.perennial_schedule_names n USING (schedule_name_id) WHERE n.name = $1",
        )
        .bind(name)
        .fetch_one(&fixture.fx.pool)
        .await
        .expect("the definition is stored");
        assert!(stored.len() > expression.len());
        assert_eq!(
            parse_schedule_pattern(&stored),
            parse_schedule_pattern(expression),
            "{stored}"
        );
    }
}

#[tokio::test]
async fn a_retention_that_no_class_registers_is_refused_with_its_deploy_code_on_the_schedule() {
    let fixture = WireFixture::new().await;
    let mut args = definition("wire.unregistered");
    args["retention"] = json!({"kind": "days", "count": 15});
    let record = refused(fixture.call("create_schedule", args, INPUT).await);
    assert_eq!(record["class"], "Deploy");
    assert_eq!(record["code"], "RETENTION_CLASS_NOT_REGISTERED");
    assert_eq!(
        record["subject"]["target"]["named"]["name"],
        "wire.unregistered"
    );
}

#[tokio::test]
async fn a_pattern_a_time_zone_and_a_retention_outside_their_bounds_are_refused_on_their_arguments()
{
    let fixture = WireFixture::new().await;
    let cases = [
        (
            "pattern",
            json!({"kind": "interval", "every": "soon"}),
            "TEXT_FORM_MALFORMED",
        ),
        (
            "pattern",
            json!({"kind": "hourly", "minute": 60}),
            "TEXT_FORM_MALFORMED",
        ),
        (
            "pattern",
            json!(format!("0 0 * * *{}", " ".repeat(247))),
            "TEXT_SIZE_OUT_OF_RANGE",
        ),
        ("timezone", json!("Mars/Olympus"), "TIME_ZONE_MISSING"),
        (
            "retention",
            json!({"kind": "days", "count": 0}),
            "COUNT_OUT_OF_RANGE",
        ),
        ("catch_up", json!(0), "COUNT_OUT_OF_RANGE"),
    ];
    for (argument, value, code) in cases {
        let mut args = definition("wire.bounds");
        args[argument] = value;
        let record = refused(fixture.call("create_schedule", args, INPUT).await);
        assert_eq!(invalid_call_of(&record), (code, argument), "{record}");
    }
}

#[tokio::test]
async fn the_task_options_are_refused_on_their_own_arguments_inside_the_target() {
    let fixture = WireFixture::new().await;
    let cases = [
        ("priority", json!(101), "COUNT_OUT_OF_RANGE"),
        ("deadline_after", json!(0), "DURATION_OUT_OF_RANGE"),
        ("name", json!(""), "NAME_INVALID"),
    ];
    for (member, value, code) in cases {
        let mut args = definition("wire.options");
        args["target"][member] = value;
        let field = match member {
            "name" => "target",
            "deadline_after" => "start_within",
            other => other,
        };
        let record = refused(fixture.call("create_schedule", args, INPUT).await);
        assert_eq!(invalid_call_of(&record), (code, field), "{record}");
    }
}

#[tokio::test]
async fn a_task_option_on_a_workflow_target_raises_call_shape_refused_at_the_option() {
    let fixture = WireFixture::new().await;
    let mut args = definition("wire.workflow");
    args["target"] = json!({"kind": "workflow", "name": "wf.any", "priority": 5});
    let path = shape_refused_path(&fixture.client, "create_schedule", args).await;
    assert!(path.starts_with("args.target.priority"), "{path}");
}

#[tokio::test]
async fn the_input_of_a_schedule_is_read_from_its_slot_as_a_user_value() {
    let fixture = WireFixture::new().await;
    let not_json = b"{\"k\":";
    let mut args = definition("wire.input");
    args["input"] = json!({"offset": 0, "length": not_json.len()});
    let record = refused(fixture.call("create_schedule", args, not_json).await);
    assert_eq!(invalid_call_of(&record), ("INPUT_NOT_JSON", "input"));
    let padded = [b"xx".as_slice(), INPUT].concat();
    let mut args = definition("wire.input");
    args["input"] = json!({"offset": 2, "length": INPUT.len()});
    let (created, _) = answered(fixture.call("create_schedule", args, &padded).await);
    assert_eq!(created["effect"], "APPLIED");
}

#[tokio::test]
async fn a_change_of_a_data_schedule_answers_command_applied() {
    let fixture = WireFixture::new().await;
    create(&fixture, "wire.change").await;
    let mut args = definition("wire.change");
    args["pattern"] = json!({"kind": "interval", "every": "PT2H"});
    let (changed, _) = answered(fixture.call("change_schedule", args, INPUT).await);
    assert_eq!(changed["effect"], "APPLIED");
}

#[tokio::test]
async fn a_pause_and_a_resume_answer_and_the_state_reads_the_owner_the_target_and_the_next_fire() {
    let fixture = WireFixture::new().await;
    create(&fixture, "wire.pause").await;
    let state = json!({"name": "wire.pause"});
    let (paused, _) = answered(
        fixture
            .call("pause_schedule", named("wire.pause"), &[])
            .await,
    );
    assert_eq!(paused["effect"], "APPLIED");
    let (read, _) = answered(
        fixture
            .call("read_schedule_state", state.clone(), &[])
            .await,
    );
    assert_eq!(
        read,
        json!({"state": "PAUSED", "owner": "DATA", "target": "plain_task", "next_fire_at": null})
    );
    let (resumed, _) = answered(
        fixture
            .call("resume_schedule", named("wire.pause"), &[])
            .await,
    );
    assert_eq!(resumed["effect"], "APPLIED");
    let (read, _) = answered(fixture.call("read_schedule_state", state, &[]).await);
    assert_eq!(read["state"], "FIRING");
    assert!(read["next_fire_at"].is_i64(), "{read}");
}

#[tokio::test]
async fn a_removal_answers_and_a_later_state_read_is_refused_with_schedule_was_removed() {
    let fixture = WireFixture::new().await;
    create(&fixture, "wire.remove").await;
    let (removed, _) = answered(
        fixture
            .call("remove_schedule", named("wire.remove"), &[])
            .await,
    );
    assert_eq!(removed["effect"], "APPLIED");
    let record = refused(
        fixture
            .call("read_schedule_state", json!({"name": "wire.remove"}), &[])
            .await,
    );
    assert_eq!(record["class"], "ScheduleWasRemoved");
}

#[tokio::test]
async fn a_fire_answers_the_run_that_it_made_and_the_fire_list_holds_that_run() {
    let fixture = WireFixture::new().await;
    let first = create(&fixture, "wire.fire").await;
    let fire = json!({"name": "wire.fire", "fire_time": first, "reason": REASON});
    let (fired, _) = answered(fixture.call("fire_schedule", fire, &[]).await);
    assert_eq!(fired["fire_time"], first);
    assert_eq!(fired["run"]["kind"], "task");
    assert_eq!(fired["target"]["kind"], "task");
    assert_eq!(fired["target"]["name"], "plain_task");
    assert_eq!(fired["skipped_before"], 0);
    assert_eq!(fired["already_fired"], false);
    let list = json!({"name": "wire.fire", "page_size": 10, "after": null, "from_at": null, "to_at": null});
    let (page, _) = answered(fixture.call("list_schedule_fires", list, &[]).await);
    let entry = &page["entries"][0];
    assert_eq!(entry["fire_time"], first);
    assert_eq!(entry["kind"]["kind"], "fired_task_run");
    assert_eq!(entry["kind"]["task_run_id"], fired["run"]["id"]);
    assert_eq!(entry["kind"]["fired_by"]["kind"], "command");
    assert_eq!(entry["kind"]["state"]["kind"], "open");
    assert_eq!(page["next_cursor"], Value::Null);
    assert_eq!(page["has_more"], false);
}

#[tokio::test]
async fn a_fire_list_refuses_a_page_size_of_zero_and_a_cursor_that_does_not_parse() {
    let fixture = WireFixture::new().await;
    create(&fixture, "wire.pages").await;
    let mut list = json!({"name": "wire.pages", "page_size": 0, "after": null, "from_at": null, "to_at": null});
    let record = refused(fixture.call("list_schedule_fires", list.clone(), &[]).await);
    assert_eq!(
        invalid_call_of(&record),
        ("COUNT_OUT_OF_RANGE", "page_size")
    );
    list["page_size"] = json!(10);
    list["after"] = json!("pc_not-a-cursor");
    let record = refused(fixture.call("list_schedule_fires", list, &[]).await);
    assert_eq!(invalid_call_of(&record).1, "after");
}

#[tokio::test]
async fn a_pattern_given_as_five_field_crontab_text_creates_the_schedule() {
    let fixture = WireFixture::new().await;
    let mut args = definition("wire.crontab");
    args["pattern"] = json!("0 * * * *");
    let (created, _) = answered(fixture.call("create_schedule", args, INPUT).await);
    assert_eq!(created["effect"], "APPLIED");
    let mut bad = definition("wire.crontab_bad");
    bad["pattern"] = json!("0 * * *");
    let record = refused(fixture.call("create_schedule", bad, INPUT).await);
    assert_eq!(invalid_call_of(&record), ("TEXT_FORM_MALFORMED", "pattern"));
}

#[tokio::test]
async fn a_schedule_without_retention_uses_its_targets_registered_class() {
    let fixture = WireFixture::new().await;
    let mut create_args = definition("wire.default_ret");
    create_args["retention"] = Value::Null;
    let (created, _) = answered(fixture.call("create_schedule", create_args, INPUT).await);
    assert_eq!(created["effect"], "APPLIED");
    let stored: i16 = sql::query_scalar(
        "SELECT d.retention_class_id FROM perennial.perennial_schedule_definitions d \
         JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = d.schedule_name_id \
         WHERE n.name = 'wire.default_ret'",
    )
    .fetch_one(&fixture.fx.pool)
    .await
    .expect("the definition is stored");
    let task_class: i16 = sql::query_scalar(
        "SELECT retention_class_id FROM perennial.perennial_task_names WHERE name = 'plain_task'",
    )
    .fetch_one(&fixture.fx.pool)
    .await
    .expect("the task retention class");
    assert_eq!(stored, task_class);

    let mut change_args = definition("wire.default_ret");
    change_args["retention"] = Value::Null;
    change_args["catch_up"] = json!(5);
    let (changed, _) = answered(fixture.call("change_schedule", change_args, INPUT).await);
    assert_eq!(changed["effect"], "APPLIED");
}

#[tokio::test]
async fn a_schedule_of_an_unregistered_target_has_one_code_with_and_without_a_retention() {
    let fixture = WireFixture::new().await;
    let task =
        json!({"kind": "task", "name": "no_such_task", "priority": null, "deadline_after": null});
    let workflow = json!({"kind": "workflow", "name": "no_such_wf", "version": 1});
    let mut with_a_retention = definition("wire.missing_target");
    with_a_retention["target"] = task.clone();
    let mut calls = vec![("create_schedule", with_a_retention)];
    for target in [task, workflow] {
        let mut args = definition("wire.missing_target");
        args["retention"] = Value::Null;
        args["target"] = target;
        calls.push(("create_schedule", args.clone()));
        calls.push(("change_schedule", args));
    }
    for (operation, args) in calls {
        let record = refused(fixture.call(operation, args.clone(), INPUT).await);
        assert_eq!(record["class"], "Deploy", "{operation} {args}");
        assert_eq!(
            record["code"], "SCHEDULE_TARGET_NOT_REGISTERED",
            "{operation} {args}"
        );
    }
}
