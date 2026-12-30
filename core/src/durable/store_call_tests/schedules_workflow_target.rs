//! The tests of `broker::schedules::workflow_target_tests` that use the layer durable.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::durable_test_support::schedules_workflow_target::{
    create, every_minute, fixture, make_due, past_fire_time, the_fired_run, whole,
    ContextKeyedCodec, PLAIN_INPUT,
};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_now, fire_schedule_slot, fire_schedule_slot_with_codec,
    get_schedule, update_data_schedule, CreateDataScheduleRequest, FireScheduleNowRequest,
    FireScheduleSlotOutcome, FireSlotOutcome, FiredRun, ScheduleError, ScheduleTarget,
    UpdateDataScheduleRequest,
};
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use uuid::Uuid;

#[tokio::test]
async fn a_fire_time_that_another_definitions_run_holds_is_refused_by_both_fires_and_writes_its_refused_fire(
) {
    let h = fixture().await;
    let (schedule, next_fire_at) = create(&h, "held.slot", "dur.sched", PLAIN_INPUT).await;
    let slot = past_fire_time(next_fire_at);
    make_due(&h, schedule, slot).await;
    let (fire_time, run) = the_fired_run(
        &fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule, 32)
            .await
            .expect("fire"),
    );
    let update = UpdateDataScheduleRequest {
        name: "held.slot".to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "another input".to_owned(),
        pattern: every_minute(),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Workflow {
            workflow_name: "dur.sched".to_owned(),
            version: 1,
        },
        plain_input: br#"{"n":6}"#.to_vec(),
        retention_class_id: h.workflow_class_id,
        catch_up: 1,
    };
    let _changed = update_data_schedule(&h.pool, StatementLog::Off, &update, None)
        .await
        .expect("change the input");
    let manual = FireScheduleNowRequest {
        name: "held.slot".to_owned(),
        fire_time: whole(fire_time),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "fire the held slot".to_owned(),
    };
    assert!(matches!(
        fire_schedule_now(&h.pool, StatementLog::Off, None, &manual).await,
        Err(ScheduleError::FireTimeTakenByAnotherRun {
            existing_run: FiredRun::Workflow { workflow_run_id },
            ..
        }) if workflow_run_id == run
    ));
    make_due(&h, schedule, fire_time).await;
    match fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule, 32)
        .await
        .expect("fire")
    {
        FireScheduleSlotOutcome::Processed { slots, .. } => assert!(matches!(
            slots.first(),
            Some(FireSlotOutcome::Refused {
                cause: ScheduleRefusalCause::FireTimeTakenByAnotherRun,
                ..
            })
        )),
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a processed fire, got {other:?}")
        }
    }
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let refusals: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_schedule_fire_refusals \
             WHERE schedule_name_id = $1 AND fire_time = $2 AND refusal_cause = 5",
            &[&schedule, &fire_time],
        )
        .await
        .expect("refusals")
        .get(0);
    assert_eq!(refusals, 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_workflow_schedule_stores_the_version_that_it_declares() {
    let h = fixture().await;
    let (schedule, _next_fire_at) = create(&h, "pinned.graph", "wf.sched", PLAIN_INPUT).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let stored: Option<i16> = client
        .query_one(
            "SELECT workflow_version FROM perennial.perennial_schedule_definitions \
             WHERE schedule_name_id = $1",
            &[&schedule],
        )
        .await
        .expect("read the stored version")
        .get(0);
    assert_eq!(stored, Some(1));
    let record = get_schedule(&h.pool, StatementLog::Off, "pinned.graph")
        .await
        .expect("read the schedule");
    assert_eq!(
        record.target,
        ScheduleTarget::Workflow {
            workflow_name: "wf.sched".to_owned(),
            version: 1,
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_workflow_schedule_of_a_version_that_is_not_registered_is_refused() {
    let h = fixture().await;
    let request = CreateDataScheduleRequest {
        name: "missing.version".to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "a version that no worker registered".to_owned(),
        pattern: every_minute(),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Workflow {
            workflow_name: "wf.sched".to_owned(),
            version: 9,
        },
        plain_input: PLAIN_INPUT.to_vec(),
        retention_class_id: h.workflow_class_id,
        catch_up: 1,
    };
    let refused = create_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect_err("version 9 is not registered");
    assert!(
        matches!(
            refused,
            ScheduleError::ScheduleTargetNotRegistered { ref target_name }
                if target_name == "wf.sched version 9"
        ),
        "{refused:?}"
    );
    h.teardown().await;
}

/// A fixture with one workflow whose version has an input-field run limit
/// keyed by `tenant`.
async fn keyed_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "wf.tenant".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: Some("tenant".to_owned()),
            scope: RunLimitScope::InputField,
        })
        .with_workflow(
            WorkflowSpecConfig::graph("wf.keyed").with_run_limit(RunLimitBinding {
                limit_name: "wf.tenant".to_owned(),
                scope: RunLimitScope::InputField,
            }),
        );
    GraphTestHarness::new(cfg).await
}

/// Fires a workflow schedule whose target has an input-field run limit: the
/// key comes from the stored schedule input decoded with the app codec.
#[tokio::test]
async fn a_scheduler_fire_of_a_workflow_with_an_input_field_limit_takes_the_key_from_the_stored_input(
) {
    let h = keyed_fixture().await;
    let input = br#"{"tenant":"acme"}"#;
    let (schedule, next_fire_at) = create(&h, "keyed.wf.sched", "wf.keyed", input).await;
    make_due(&h, schedule, past_fire_time(next_fire_at)).await;
    let fired = fire_schedule_slot_with_codec(
        &h.pool,
        StatementLog::Off,
        None,
        schedule,
        32,
        Some(&ContextKeyedCodec),
    )
    .await
    .expect("fire the keyed workflow");
    let (_fire_time, run) = the_fired_run(&fired);
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let stored: Option<Uuid> = client
        .query_one(
            "SELECT limit_key_digest FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the workflow run")
        .get(0);
    assert_eq!(
        stored,
        Some(
            DeclaredRunLimitBinding::input_field("wf.tenant", "tenant", br#""acme""#)
                .limit_key_digest
        )
    );
    h.teardown().await;
}
