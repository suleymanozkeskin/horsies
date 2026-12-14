//! Live PostgreSQL test of the rerun of a scheduled task run: the source's
//! stored input is decoded under its schedule's synthetic root, and the rerun
//! stores it again under its own root.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Mutex;
use std::time::Duration;

use uuid::Uuid;

use super::{rerun_task, TaskRerunAnswer, TaskRerunRequest};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::SendMode;
use crate::broker::history_reads::read_task_run_input;
use crate::broker::schedules::{
    create_data_schedule, fire_schedule_now, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    FireScheduleNowOutcome, FireScheduleNowRequest, FiredRun, ScheduleTarget,
};
use crate::broker::task_run_cancel::test_cancels::cancel_of;
use crate::broker::task_run_cancel::CancelScope;
use crate::broker::task_run_cancel::{cancel_task_run, CancelTaskRunCause};
use crate::core::config::{IntervalSchedule, SchedulePattern};
use crate::core::history::enqueue::PrepareSendConfig;
use crate::core::history::identity::fingerprint::schedule_codec_root;
use crate::core::history::reads::{DecodedValue, TaskReadOutcome};
use crate::core::value_codec::{CodecContext, CodecRole, CodecRoot, ValueCodec};
use crate::test_support::task_send_fixture::TaskSendFixture;

const SCHEDULE: &str = "rerun.schedule";
const PLAIN_INPUT: &[u8] = br#"{"scheduled":true}"#;

/// A codec that records the context of each decode; its bytes depend on the
/// role and the root of their context.
#[derive(Default)]
struct RecordingCodec {
    decoded_under: Mutex<Vec<CodecContext>>,
}

impl RecordingCodec {
    fn mask(context: &CodecContext) -> u8 {
        let root = context.root.uuid().into_bytes();
        root[0] ^ root[15] ^ context.role.as_str().as_bytes()[0] ^ 0x69
    }

    fn decoded_under(&self) -> Vec<CodecContext> {
        self.decoded_under.lock().expect("decodes").clone()
    }
}

impl ValueCodec for RecordingCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let mask = Self::mask(context);
        data.iter().map(|byte| byte ^ mask).collect()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        self.decoded_under.lock().expect("decodes").push(*context);
        let mask = Self::mask(context);
        Some(data.iter().map(|byte| byte ^ mask).collect())
    }
}

/// Creates the data schedule of `plain_task` with [`PLAIN_INPUT`] encoded by
/// `codec`, and fires its first fire time by hand: the fired task run.
async fn fired_task_run(fx: &TaskSendFixture, codec: &RecordingCodec) -> Uuid {
    let create = CreateDataScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a scheduled task".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: PLAIN_INPUT.to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };
    let created = create_data_schedule(&fx.core, StatementLog::Off, &create, Some(codec))
        .await
        .expect("create");
    let CreateDataScheduleOutcome::Applied { next_fire_at, .. } = created else {
        panic!("expected a new schedule, got {created:?}")
    };
    let fire = FireScheduleNowRequest {
        name: SCHEDULE.to_owned(),
        fire_time: crate::broker::schedules::ScheduleFireTime::new(next_fire_at)
            .expect("a fire time in whole microseconds"),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "fire by hand".to_owned(),
    };
    match fire_schedule_now(&fx.core, StatementLog::Off, None, &fire)
        .await
        .expect("fire")
    {
        FireScheduleNowOutcome::Fired {
            run: FiredRun::Task { task_run_id },
            ..
        } => task_run_id,
        other @ (FireScheduleNowOutcome::Fired { .. }
        | FireScheduleNowOutcome::AlreadyApplied { .. }
        | FireScheduleNowOutcome::AlreadyFired { .. }) => {
            panic!("expected a fired task run, got {other:?}")
        }
    }
}

/// The rerun packs the task run that it reruns.
async fn assert_the_rerun_packs_its_source(
    fx: &TaskSendFixture,
    new_task_run_id: Uuid,
    source: Uuid,
) {
    let events = crate::feed::support::assert_pending_events_known(fx.pool.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::TaskRun(crate::feed::event::TaskRunEvent::Sent {
                run,
                origin: crate::feed::event::RunOrigin::RerunOf {
                    source: crate::feed::event::FeedField::Known(crate::refusal::RunId::Task(
                        packed_source,
                    )),
                },
                ..
            }) if *run == new_task_run_id && packed_source.uuid() == source
        )),
        "a rerun packs its source: {events:?}"
    );
}

#[tokio::test]
async fn the_rerun_of_a_scheduled_task_run_decodes_its_source_input_under_the_schedules_synthetic_root(
) {
    let fx = TaskSendFixture::new().await;
    let codec = RecordingCodec::default();
    let source = fired_task_run(&fx, &codec).await;
    let cancel = cancel_of(
        source,
        Some(fx.period_14d_class),
        CancelTaskRunCause::Operator,
        CancelScope::StopIfRunning,
    );
    let _cancelled = cancel_task_run(&fx.core, StatementLog::Off, &cancel, None)
        .await
        .expect("cancel the scheduled task run");

    let config = PrepareSendConfig {
        codec: Some(&codec),
        ..PrepareSendConfig::default()
    };
    let request = TaskRerunRequest::new(source, fx.period_14d_class, "rerun the fire");
    let answer = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &request,
        &config,
        SendMode::Fresh,
    )
    .await
    .expect("rerun");
    let TaskRerunAnswer::Enqueued {
        new_task_run_id, ..
    } = answer
    else {
        panic!("expected a new task run, got {answer:?}");
    };
    let schedule_input = CodecContext::new(
        CodecRole::StoredScheduleInput,
        schedule_codec_root(SCHEDULE),
    );
    let decoded_under = codec.decoded_under();
    assert!(
        decoded_under.contains(&schedule_input),
        "the source's input is decoded under the schedule's synthetic root: {decoded_under:?}"
    );
    assert!(
        decoded_under
            .iter()
            .all(|context| context.root != CodecRoot::task_run(source)),
        "nothing is decoded under the source's own root: {decoded_under:?}"
    );

    let read = read_task_run_input(
        &fx.core,
        StatementLog::Off,
        new_task_run_id,
        Some(fx.period_14d_class),
        Some(&codec),
        None,
    )
    .await
    .expect("read the rerun's input");
    let TaskReadOutcome::Found(read) = read else {
        panic!("the rerun is absent: {read:?}");
    };
    assert_eq!(read.input, DecodedValue::Decoded(PLAIN_INPUT.to_vec()));
    assert_eq!(
        codec.decoded_under().last(),
        Some(&CodecContext::new(
            CodecRole::Input,
            CodecRoot::task_run(source),
        )),
        "the rerun stores the input under the root of its chain"
    );
    assert_the_rerun_packs_its_source(&fx, new_task_run_id, source).await;
}
