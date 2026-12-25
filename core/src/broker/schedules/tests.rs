use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Timelike};
use tokio::sync::Barrier;

use super::*;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::broker::history_reads::read_task_run_input;
use crate::broker::partition_maintenance::{close_eligible_ranges, ensure_partition_coverage};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::core::config::{DailySchedule, HourlySchedule, IntervalSchedule};
use crate::core::history::commands::{CloseOptions, CoverageOptions};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::history::reads::{DecodedValue, TaskListCursor, TaskReadOutcome};
use crate::core::value_codec::{
    CodecContext, CodecRoot, ValueCodec, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN,
};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;

struct RootKeyedXorCodec(AtomicU8);

impl RootKeyedXorCodec {
    fn new() -> Self {
        Self(AtomicU8::new(10))
    }

    fn root_mask(root: CodecRoot) -> u8 {
        let bytes = root.uuid().into_bytes();
        bytes[0] ^ bytes[15]
    }
}

impl ValueCodec for RootKeyedXorCodec {
    fn encode(&self, plain: &[u8], ctx: &CodecContext) -> Vec<u8> {
        let nonce = self.0.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        let mask = nonce ^ Self::root_mask(ctx.root);
        let mut out = Vec::with_capacity(plain.len() + 1);
        out.push(nonce);
        out.extend(plain.iter().map(|b| b ^ mask));
        out
    }

    fn decode(&self, stored: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
        let (&nonce, body) = stored.split_first()?;
        let mask = nonce ^ Self::root_mask(ctx.root);
        Some(body.iter().map(|b| b ^ mask).collect())
    }
}

fn interval_pattern(secs: u64) -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(secs),
    })
}

fn task_target(name: &str) -> ScheduleTarget {
    ScheduleTarget::Task {
        task_name: name.to_owned(),
        priority: None,
        deadline_after: None,
    }
}

#[test]
fn schedule_cursors_round_trip_and_reject_cross_list_cursors() {
    let list_cursor = ScheduleListCursor {
        name: "billing.nightly".to_owned(),
        schedule_name_id: 42,
    };
    let text = list_cursor.to_text().unwrap();
    assert!(text.starts_with("pc_"));
    assert_eq!(ScheduleListCursor::parse(&text).unwrap(), list_cursor);

    // Cross-list rejection: TaskListCursor vs ScheduleListCursor vs ScheduleFiresCursor.
    let task_cursor_text = TaskListCursor {
        task_run_id: mint_task_id().unwrap(),
        retention_class_id: 1,
    }
    .to_text()
    .unwrap();
    assert_eq!(
        ScheduleListCursor::parse(&task_cursor_text),
        Err(PageRequestError::CursorOfAnotherList)
    );
    assert_eq!(
        ScheduleFiresCursor::parse(&text),
        Err(PageRequestError::CursorOfAnotherList)
    );

    let fires_cursor = ScheduleFiresCursor {
        fire_time: chrono::NaiveDate::from_ymd_opt(2026, 6, 1)
            .unwrap()
            .and_hms_opt(12, 30, 0)
            .unwrap()
            .and_utc(),
        entry: FireCursorEntry::FiredRun(FiredRun::Task {
            task_run_id: mint_task_id().unwrap(),
        }),
    };
    let fires_text = fires_cursor.to_text().unwrap();
    assert!(fires_text.starts_with("pc_"));
    assert_eq!(
        ScheduleFiresCursor::parse(&fires_text).unwrap(),
        fires_cursor
    );
    assert_eq!(
        ScheduleListCursor::parse(&fires_text),
        Err(PageRequestError::CursorOfAnotherList)
    );
}

/// A schedule write with no cluster settings row is refused as
/// `ClusterSettingsNotRegistered`; it once took the schema maximum as an
/// unlimited value.
#[tokio::test]
async fn a_schedule_write_with_no_cluster_settings_row_is_refused() {
    let fx = TaskSendFixture::new().await;
    sql::query("DELETE FROM horsies.horsies_cluster_settings")
        .execute(&fx.pool)
        .await
        .expect("remove the cluster settings row");
    let error = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.no.settings".to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "no cluster settings".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect_err("no settings row refuses the write");
    assert!(matches!(error, ScheduleError::ClusterSettingsNotRegistered));
    let schedules: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_schedule_state")
        .fetch_one(&fx.pool)
        .await
        .expect("count schedules");
    assert_eq!(schedules, 0);
}

#[tokio::test]
async fn code_owned_sync_digest_update_ownership_rules_and_pause_resume() {
    let fx = TaskSendFixture::new().await;

    // 1. Sync two code-owned schedules.
    let s1 = CodeScheduleInput {
        name: "code.alpha".to_owned(),
        pattern: interval_pattern(60),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: Some(25),
            deadline_after: Some(
                crate::broker::schedules::ScheduleDeadline::new(Duration::from_secs(120))
                    .expect("a deadline in whole microseconds"),
            ),
        },
        plain_input: br#"{"k":"alpha"}"#.to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 5,
    };
    let s2 = CodeScheduleInput {
        name: "code.beta".to_owned(),
        pattern: interval_pattern(300),
        timezone: "UTC".to_owned(),
        target: task_target("plain_task"),
        plain_input: br#"{"k":"beta"}"#.to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };

    let sync1 = sync_code_schedules(
        &fx.core,
        StatementLog::Off,
        "test-set",
        &[s1.clone(), s2.clone()],
        None,
    )
    .await
    .expect("initial code sync succeeds");
    assert_eq!(sync1.upserted.len(), 2);
    assert!(sync1.removed.is_empty());

    let rec_a1 = get_schedule(&fx.core, StatementLog::Off, "code.alpha")
        .await
        .expect("get code.alpha");
    assert_eq!(rec_a1.owner, ScheduleOwner::Code);
    assert_eq!(rec_a1.firing_state, ScheduleFiringState::Firing);
    assert_eq!(rec_a1.catch_up, 5);
    assert_eq!(
        rec_a1.target,
        ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: Some(25),
            deadline_after: Some(
                crate::broker::schedules::ScheduleDeadline::new(Duration::from_secs(120))
                    .expect("a deadline in whole microseconds")
            ),
        }
    );

    // 2. Data-API update and remove MUST refuse code-owned schedules with ScheduleOwnedByCode.
    let upd_cmd = fx.mint_id_at_db_now().await;
    let upd_err = update_data_schedule(
        &fx.core,
        StatementLog::Off,
        &UpdateDataScheduleRequest {
            name: "code.alpha".to_owned(),
            command_id: upd_cmd,
            operator_reason: "try mutate code schedule".to_owned(),
            pattern: interval_pattern(30),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect_err("data update of code schedule refused");
    assert!(matches!(upd_err, ScheduleError::ScheduleOwnedByCode { .. }));

    let rem_cmd = fx.mint_id_at_db_now().await;
    let rem_err = remove_data_schedule(
        &fx.core,
        StatementLog::Off,
        &RemoveDataScheduleRequest {
            name: "code.alpha".to_owned(),
            command_id: rem_cmd,
            operator_reason: "try remove code schedule".to_owned(),
        },
    )
    .await
    .expect_err("data remove of code schedule refused");
    assert!(matches!(rem_err, ScheduleError::ScheduleOwnedByCode { .. }));

    // 3. Pause and resume ARE allowed on code-owned schedules.
    let pause_cmd = fx.mint_id_at_db_now().await;
    let paused = pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "code.alpha".to_owned(),
            command_id: pause_cmd,
            operator_reason: "maintenance pause".to_owned(),
        },
    )
    .await
    .expect("pause code schedule succeeds");
    assert!(matches!(paused, PauseScheduleOutcome::Applied { .. }));

    // Repeat same command_id -> AlreadyApplied.
    let paused_repeat = pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "code.alpha".to_owned(),
            command_id: pause_cmd,
            operator_reason: "maintenance pause".to_owned(),
        },
    )
    .await
    .expect("repeat pause succeeds");
    assert!(matches!(
        paused_repeat,
        PauseScheduleOutcome::AlreadyApplied { .. }
    ));

    // Different command_id while already paused -> AlreadyInTargetState (writes no command row).
    let pause_cmd2 = fx.mint_id_at_db_now().await;
    let paused_noop = pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "code.alpha".to_owned(),
            command_id: pause_cmd2,
            operator_reason: "second pause".to_owned(),
        },
    )
    .await
    .expect("noop pause succeeds");
    assert!(matches!(
        paused_noop,
        PauseScheduleOutcome::AlreadyInTargetState { .. }
    ));
    let cmd2_exists: bool = sql::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM horsies.horsies_operator_commands WHERE command_id = $1)",
    )
    .bind(pause_cmd2)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(
        !cmd2_exists,
        "AlreadyInTargetState must write no operator command row"
    );

    // 4. Advance clock 30s and re-sync with UNCHANGED pattern/tz: next_fire_at and pause state preserved.
    fx.advance_clock(Duration::from_secs(30)).await;
    let sync2 = sync_code_schedules(
        &fx.core,
        StatementLog::Off,
        "test-set",
        &[s1.clone(), s2.clone()],
        None,
    )
    .await
    .expect("re-sync unchanged");
    assert!(sync2.removed.is_empty());
    let rec_a2 = get_schedule(&fx.core, StatementLog::Off, "code.alpha")
        .await
        .unwrap();
    assert_eq!(rec_a2.next_fire_at, rec_a1.next_fire_at);
    assert_eq!(rec_a2.firing_state, ScheduleFiringState::Paused);

    // 5. Re-sync with CHANGED pattern on code.alpha and OMITTING code.beta:
    //    - code.alpha recalculates next_fire_at while staying paused
    //    - code.beta is removed, keeping horsies_schedule_names so get_schedule returns ScheduleWasRemoved
    let mut s1_changed = s1.clone();
    s1_changed.pattern = interval_pattern(120);
    let sync3 = sync_code_schedules(&fx.core, StatementLog::Off, "test-set", &[s1_changed], None)
        .await
        .expect("re-sync changed + omit beta");
    assert_eq!(sync3.removed, vec!["code.beta".to_owned()]);

    let rec_a3 = get_schedule(&fx.core, StatementLog::Off, "code.alpha")
        .await
        .unwrap();
    assert_ne!(rec_a3.config_hash, rec_a1.config_hash);
    assert_ne!(rec_a3.next_fire_at, rec_a1.next_fire_at);
    assert_eq!(rec_a3.firing_state, ScheduleFiringState::Paused);

    let beta_err = get_schedule(&fx.core, StatementLog::Off, "code.beta")
        .await
        .expect_err("removed code schedule returns ScheduleWasRemoved");
    assert!(matches!(beta_err, ScheduleError::ScheduleWasRemoved { .. }));

    // Resume code.alpha.
    let res_cmd = fx.mint_id_at_db_now().await;
    let resumed = resume_schedule(
        &fx.core,
        StatementLog::Off,
        &ResumeScheduleRequest {
            name: "code.alpha".to_owned(),
            command_id: res_cmd,
            operator_reason: "resume after maintenance".to_owned(),
        },
    )
    .await
    .expect("resume code schedule succeeds");
    assert!(matches!(resumed, ResumeScheduleOutcome::Applied { .. }));

    // 6. Create a data schedule, then attempt sync_code_schedules claiming the same name -> ScheduleNameOwnedByData.
    let create_cmd = fx.mint_id_at_db_now().await;
    create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "data.owned".to_owned(),
            command_id: create_cmd,
            operator_reason: "create data schedule".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect("create data.owned");

    let clash = sync_code_schedules(
        &fx.core,
        StatementLog::Off,
        "test-set",
        &[CodeScheduleInput {
            name: "data.owned".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        }],
        None,
    )
    .await
    .expect_err("code sync must refuse data-owned name");
    assert!(matches!(
        clash,
        ScheduleError::ScheduleNameOwnedByData { .. }
    ));
}

#[tokio::test]
async fn data_owned_crud_pagination_idempotency_and_removed_errors() {
    let fx = TaskSendFixture::new().await;

    // Unknown schedule -> ScheduleNotRegistered.
    let missing = get_schedule(&fx.core, StatementLog::Off, "never.existed")
        .await
        .expect_err("unknown schedule");
    assert!(matches!(
        missing,
        ScheduleError::ScheduleNotRegistered { .. }
    ));

    // Create 3 data schedules.
    let mut created_ids = Vec::new();
    for name in ["sched.a", "sched.b", "sched.c"] {
        let cmd = fx.mint_id_at_db_now().await;
        let out = create_data_schedule(
            &fx.core,
            StatementLog::Off,
            &CreateDataScheduleRequest {
                name: name.to_owned(),
                command_id: cmd,
                operator_reason: format!("create {name}"),
                pattern: interval_pattern(60),
                timezone: "UTC".to_owned(),
                target: task_target("plain_task"),
                plain_input: format!(r#"{{"s":"{name}"}}"#).into_bytes(),
                retention_class_id: fx.period_14d_class,
                catch_up: 2,
            },
            None,
        )
        .await
        .expect("create schedule");
        let id = match out {
            CreateDataScheduleOutcome::Applied {
                schedule_name_id, ..
            } => schedule_name_id,
            other => panic!("expected Applied, got {other:?}"),
        };
        created_ids.push((name, id, cmd));
    }

    // Repeat create with same command_id -> AlreadyApplied.
    let repeat_create = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.a".to_owned(),
            command_id: created_ids[0].2,
            operator_reason: "create sched.a".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"s":"sched.a"}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 2,
        },
        None,
    )
    .await
    .expect("repeat create");
    assert!(matches!(
        repeat_create,
        CreateDataScheduleOutcome::AlreadyApplied { .. }
    ));

    // Reuse command_id on a different schedule name -> CommandIdReused.
    let reused_err = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.z".to_owned(),
            command_id: created_ids[0].2,
            operator_reason: "reuse cmd".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect_err("reused command id must fail");
    assert!(matches!(reused_err, ScheduleError::CommandIdReused { .. }));

    // Duplicate create with new command_id -> ScheduleNameTaken.
    let dup_cmd = fx.mint_id_at_db_now().await;
    let dup_err = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.a".to_owned(),
            command_id: dup_cmd,
            operator_reason: "dup".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect_err("duplicate name must fail");
    assert!(matches!(
        dup_err,
        ScheduleError::ScheduleNameTaken {
            existing_owner: ScheduleOwner::Data,
            ..
        }
    ));

    // Paginated list_schedules (page size 2 -> page 1 has a,b; page 2 has c).
    let page1 = list_schedules(
        &fx.core,
        StatementLog::Off,
        &ScheduleListPageRequest::first(2).unwrap(),
    )
    .await
    .expect("list page 1");
    assert_eq!(page1.entries.len(), 2);
    assert_eq!(page1.entries[0].name, "sched.a");
    assert_eq!(page1.entries[1].name, "sched.b");
    assert!(page1.has_more);
    let cursor1 = page1.next_cursor.clone().expect("cursor 1");

    let page2 = list_schedules(
        &fx.core,
        StatementLog::Off,
        &ScheduleListPageRequest::after(cursor1, 2).unwrap(),
    )
    .await
    .expect("list page 2");
    assert_eq!(page2.entries.len(), 1);
    assert_eq!(page2.entries[0].name, "sched.c");
    assert!(!page2.has_more);
    assert!(page2.next_cursor.is_none());

    // Update sched.b (changing input without changing pattern -> next_fire_recalculated == false).
    let upd1_cmd = fx.mint_id_at_db_now().await;
    let upd1 = update_data_schedule(
        &fx.core,
        StatementLog::Off,
        &UpdateDataScheduleRequest {
            name: "sched.b".to_owned(),
            command_id: upd1_cmd,
            operator_reason: "update input".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"s":"sched.b.v2"}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 10,
        },
        None,
    )
    .await
    .expect("update input");
    assert!(matches!(
        upd1,
        UpdateDataScheduleOutcome::Applied {
            next_fire_recalculated: false,
            ..
        }
    ));

    // Update sched.b changing pattern -> next_fire_recalculated == true.
    let upd2_cmd = fx.mint_id_at_db_now().await;
    let upd2 = update_data_schedule(
        &fx.core,
        StatementLog::Off,
        &UpdateDataScheduleRequest {
            name: "sched.b".to_owned(),
            command_id: upd2_cmd,
            operator_reason: "change interval".to_owned(),
            pattern: interval_pattern(180),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"s":"sched.b.v2"}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 10,
        },
        None,
    )
    .await
    .expect("update pattern");
    assert!(matches!(
        upd2,
        UpdateDataScheduleOutcome::Applied {
            next_fire_recalculated: true,
            ..
        }
    ));

    // Remove sched.b, verify repeat returns AlreadyApplied, and subsequent ops return ScheduleWasRemoved.
    let rem_cmd = fx.mint_id_at_db_now().await;
    let removed = remove_data_schedule(
        &fx.core,
        StatementLog::Off,
        &RemoveDataScheduleRequest {
            name: "sched.b".to_owned(),
            command_id: rem_cmd,
            operator_reason: "retire sched.b".to_owned(),
        },
    )
    .await
    .expect("remove sched.b");
    assert!(matches!(removed, RemoveDataScheduleOutcome::Applied { .. }));

    let rem_repeat = remove_data_schedule(
        &fx.core,
        StatementLog::Off,
        &RemoveDataScheduleRequest {
            name: "sched.b".to_owned(),
            command_id: rem_cmd,
            operator_reason: "retire sched.b".to_owned(),
        },
    )
    .await
    .expect("repeat remove returns AlreadyApplied");
    assert!(matches!(
        rem_repeat,
        RemoveDataScheduleOutcome::AlreadyApplied { .. }
    ));

    assert!(matches!(
        get_schedule(&fx.core, StatementLog::Off, "sched.b").await,
        Err(ScheduleError::ScheduleWasRemoved { .. })
    ));
    let pause_after_rem = fx.mint_id_at_db_now().await;
    assert!(matches!(
        pause_schedule(
            &fx.core,
            StatementLog::Off,
            &PauseScheduleRequest {
                name: "sched.b".to_owned(),
                command_id: pause_after_rem,
                operator_reason: "pause removed".to_owned(),
            }
        )
        .await,
        Err(ScheduleError::ScheduleWasRemoved { .. })
    ));
    let rem_again_cmd = fx.mint_id_at_db_now().await;
    assert!(matches!(
        remove_data_schedule(
            &fx.core,
            StatementLog::Off,
            &RemoveDataScheduleRequest {
                name: "sched.b".to_owned(),
                command_id: rem_again_cmd,
                operator_reason: "remove again".to_owned(),
            }
        )
        .await,
        Err(ScheduleError::ScheduleWasRemoved { .. })
    ));

    // Re-creating sched.b reuses the preserved schedule_name_id.
    let recreate_cmd = fx.mint_id_at_db_now().await;
    let recreated = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.b".to_owned(),
            command_id: recreate_cmd,
            operator_reason: "recreate sched.b".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect("recreate sched.b");
    match recreated {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => assert_eq!(schedule_name_id, created_ids[1].1),
        other => panic!("expected Applied reusing id, got {other:?}"),
    }
}

#[tokio::test]
async fn inline_pause_prevents_firing_and_resume_follows_catch_up_for_the_missed_fire_times() {
    let fx = TaskSendFixture::new().await;

    let cmd = fx.mint_id_at_db_now().await;
    let out = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "pause.test".to_owned(),
            command_id: cmd,
            operator_reason: "create".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"job":1}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 4,
        },
        None,
    )
    .await
    .unwrap();
    let (sched_id, first_slot) = match out {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id,
            next_fire_at,
            ..
        } => (schedule_name_id, next_fire_at),
        other => panic!("unexpected {other:?}"),
    };

    // Pause before any slot fires.
    let pause_cmd = fx.mint_id_at_db_now().await;
    pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "pause.test".to_owned(),
            command_id: pause_cmd,
            operator_reason: "pause before slots".to_owned(),
        },
    )
    .await
    .unwrap();

    // Advance 35s (3 slots elapsed: first_slot, +10s, +20s) and fire while paused: nothing fires,
    // nothing moves.
    fx.advance_clock(Duration::from_secs(35)).await;
    let paused_out = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match paused_out {
        FireScheduleSlotOutcome::Paused { next_fire_at } => {
            assert_eq!(next_fire_at, first_slot);
        }
        other => panic!("expected Paused, got {other:?}"),
    }

    // Advance another 25s WITHOUT firing during pause (3 more slots pass: +30s, +40s, +50s), then resume.
    fx.advance_clock(Duration::from_secs(25)).await;
    let res_cmd = fx.mint_id_at_db_now().await;
    let resumed = resume_schedule(
        &fx.core,
        StatementLog::Off,
        &ResumeScheduleRequest {
            name: "pause.test".to_owned(),
            command_id: res_cmd,
            operator_reason: "resume".to_owned(),
        },
    )
    .await
    .unwrap();
    assert!(matches!(resumed, ResumeScheduleOutcome::Applied { .. }));

    // Seven slots are due now (first_slot, +10s ... +60s). The schedule's catch_up is 4: the newest
    // four fire, oldest first; the three older ones, which passed during the pause, are skipped and
    // counted.
    fx.advance_clock(Duration::from_secs(10)).await;
    let after_resume = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match after_resume {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            let fire_times: Vec<_> = slots
                .iter()
                .map(|slot| match slot {
                    FireSlotOutcome::Fired { fire_time, .. } => *fire_time,
                    other => panic!("expected Fired, got {other:?}"),
                })
                .collect();
            assert_eq!(
                fire_times,
                (3..=6)
                    .map(|index| first_slot + ChronoDuration::seconds(10 * index))
                    .collect::<Vec<_>>()
            );
            match slots[0] {
                FireSlotOutcome::Fired { skipped_before, .. } => assert_eq!(skipped_before, 3),
                ref other => panic!("expected Fired, got {other:?}"),
            }
        }
        other => panic!("expected Processed, got {other:?}"),
    }

    let rec = get_schedule(&fx.core, StatementLog::Off, "pause.test")
        .await
        .unwrap();
    assert_eq!(rec.fire_count, 4);
    assert_eq!(rec.skipped_since_fire, 0);
}

#[tokio::test]
async fn multi_scheduler_concurrent_fire_creates_exactly_one_run_per_slot() {
    let fx = TaskSendFixture::new().await;
    let cmd = fx.mint_id_at_db_now().await;
    let out = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "concurrent.sched".to_owned(),
            command_id: cmd,
            operator_reason: "create".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"race":true}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 3,
        },
        None,
    )
    .await
    .unwrap();
    let sched_id = match out {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("unexpected {other:?}"),
    };

    // Make 3 slots due simultaneously.
    fx.advance_clock(Duration::from_secs(35)).await;

    // Launch 4 concurrent callers with independent CorePools racing on the exact same due schedule.
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let pool = session_core_pool_for_test_url(fx.pool.url(), 2);
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let res = fire_schedule_slot(&pool, StatementLog::Off, None, sched_id, 32).await;
            pool.close();
            res
        }));
    }

    let mut total_fired = 0usize;
    let mut not_due_count = 0usize;
    for h in handles {
        let outcome = h.await.unwrap().expect("concurrent fire must not error");
        match outcome {
            FireScheduleSlotOutcome::Processed { slots, .. } => {
                for s in slots {
                    if matches!(s, FireSlotOutcome::Fired { .. }) {
                        total_fired += 1;
                    }
                }
            }
            FireScheduleSlotOutcome::NotDueYet { .. } => {
                not_due_count += 1;
            }
            other => panic!("unexpected outcome {other:?}"),
        }
    }
    assert_eq!(
        total_fired, 3,
        "exactly 3 runs across 4 concurrent schedulers"
    );
    assert_eq!(not_due_count, 3, "3 losers observe NotDueYet");

    let run_count: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_runs WHERE origin = 2 AND schedule_name_id = $1",
    )
    .bind(sched_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(run_count, 3);
}

#[tokio::test]
async fn manual_fire_now_idempotency_paused_fire_and_completed_no_refire() {
    let fx = TaskSendFixture::new().await;
    let create_cmd = fx.mint_id_at_db_now().await;
    let out = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "manual.sched".to_owned(),
            command_id: create_cmd,
            operator_reason: "create".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"manual":1}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let (sched_id, slot1) = match out {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id,
            next_fire_at,
            ..
        } => (schedule_name_id, next_fire_at),
        other => panic!("unexpected {other:?}"),
    };

    // Pause schedule: fire_schedule_now MUST still work while paused.
    let pause_cmd = fx.mint_id_at_db_now().await;
    pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "manual.sched".to_owned(),
            command_id: pause_cmd,
            operator_reason: "pause".to_owned(),
        },
    )
    .await
    .unwrap();

    // Non-pattern timestamp -> NotAFireTimeOfPattern.
    let bad_cmd = fx.mint_id_at_db_now().await;
    let bad_err = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "manual.sched".to_owned(),
            fire_time: crate::broker::schedules::ScheduleFireTime::new(
                slot1 + ChronoDuration::seconds(17),
            )
            .expect("a fire time in whole microseconds"),
            command_id: bad_cmd,
            operator_reason: "invalid slot".to_owned(),
        },
    )
    .await
    .expect_err("off-pattern fire_time refused");
    assert!(matches!(
        bad_err,
        ScheduleError::NotAFireTimeOfPattern { .. }
    ));

    // Valid manual fire while paused -> Fired with fired_by = 2, fire_command_id = fire_cmd.
    let fire_cmd = fx.mint_id_at_db_now().await;
    let fired = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "manual.sched".to_owned(),
            fire_time: crate::broker::schedules::ScheduleFireTime::new(slot1)
                .expect("a fire time in whole microseconds"),
            command_id: fire_cmd,
            operator_reason: "manual backfill".to_owned(),
        },
    )
    .await
    .expect("manual fire succeeds");
    let run_id = match fired {
        FireScheduleNowOutcome::Fired {
            run: FiredRun::Task { task_run_id },
            ..
        } => task_run_id,
        other => panic!("expected Fired, got {other:?}"),
    };

    // Verify horsies_task_runs provenance & horsies_operator_commands (kind=16, answer=3).
    let tr_row = sql::query(
        "SELECT origin, schedule_name_id, fired_by, fire_command_id, skipped_before \
         FROM horsies.horsies_task_runs WHERE id = $1 AND retention_class_id = $2",
    )
    .bind(run_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(tr_row.get::<_, i16>("origin"), 2);
    assert_eq!(
        tr_row.get::<_, Option<i32>>("schedule_name_id"),
        Some(sched_id)
    );
    assert_eq!(tr_row.get::<_, Option<i16>>("fired_by"), Some(2));
    assert_eq!(
        tr_row.get::<_, Option<Uuid>>("fire_command_id"),
        Some(fire_cmd)
    );
    assert_eq!(tr_row.get::<_, Option<i32>>("skipped_before"), Some(0));
    let events = crate::feed::support::assert_pending_events_known(fx.pool.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::TaskRun(crate::feed::event::TaskRunEvent::Sent {
                origin: crate::feed::event::RunOrigin::ScheduledFire {
                    schedule: name,
                    fire_time: packed,
                },
                ..
            }) if name == "manual.sched" && *packed == slot1
        )),
        "a scheduled fire packs its schedule and its fire time: {events:?}"
    );

    let op_row = sql::query(
        "SELECT kind, answer, subject_number, octet_length(answer_detail) AS detail_len \
         FROM horsies.horsies_operator_commands WHERE command_id = $1",
    )
    .bind(fire_cmd)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(op_row.get::<_, i16>("kind"), 16);
    assert_eq!(op_row.get::<_, i16>("answer"), 3);
    assert_eq!(
        op_row.get::<_, Option<i32>>("subject_number"),
        Some(sched_id)
    );
    assert!(op_row.get::<_, i32>("detail_len") > 0);

    // Repeat same command_id -> AlreadyApplied returning the same run_id.
    let repeat_same = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "manual.sched".to_owned(),
            fire_time: crate::broker::schedules::ScheduleFireTime::new(slot1)
                .expect("a fire time in whole microseconds"),
            command_id: fire_cmd,
            operator_reason: "manual backfill".to_owned(),
        },
    )
    .await
    .expect("repeat fire_slot");
    match repeat_same {
        FireScheduleNowOutcome::AlreadyApplied { run, target, .. } => {
            assert_eq!(
                run,
                FiredRun::Task {
                    task_run_id: run_id
                }
            );
            assert_eq!(
                target,
                FiredRunTarget::Task {
                    task_name: "plain_task".to_owned()
                }
            );
        }
        other => panic!("expected AlreadyApplied, got {other:?}"),
    }

    // Complete the run! Even after completion, slot1 MUST NOT refire.
    fx.end_task_run_completed(run_id, fx.period_14d_class).await;

    // New command_id for the same slot + same digest -> AlreadyFired (writes NO operator command row).
    let fire_cmd2 = fx.mint_id_at_db_now().await;
    let already = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "manual.sched".to_owned(),
            fire_time: crate::broker::schedules::ScheduleFireTime::new(slot1)
                .expect("a fire time in whole microseconds"),
            command_id: fire_cmd2,
            operator_reason: "duplicate manual fire".to_owned(),
        },
    )
    .await
    .expect("already fired");
    assert_eq!(
        already,
        FireScheduleNowOutcome::AlreadyFired {
            schedule_name_id: sched_id,
            fire_time: slot1,
            run: FiredRun::Task {
                task_run_id: run_id
            },
            target: FiredRunTarget::Task {
                task_name: "plain_task".to_owned()
            },
        }
    );
    let cmd2_exists: bool = sql::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM horsies.horsies_operator_commands WHERE command_id = $1)",
    )
    .bind(fire_cmd2)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(!cmd2_exists);

    // Resume and let scheduler reach slot1 -> scheduler observes AlreadyFired and makes NO second run.
    let res_cmd = fx.mint_id_at_db_now().await;
    resume_schedule(
        &fx.core,
        StatementLog::Off,
        &ResumeScheduleRequest {
            name: "manual.sched".to_owned(),
            command_id: res_cmd,
            operator_reason: "resume".to_owned(),
        },
    )
    .await
    .unwrap();
    fx.advance_clock(Duration::from_secs(65)).await;
    let sched_out = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match sched_out {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            assert_eq!(slots.len(), 1);
            assert_eq!(
                slots[0],
                FireSlotOutcome::AlreadyFired {
                    fire_time: slot1,
                    run: FiredRun::Task {
                        task_run_id: run_id
                    },
                }
            );
        }
        other => panic!("expected Processed with AlreadyFired, got {other:?}"),
    }
}

#[tokio::test]
async fn all_five_refused_fire_causes_feed_events_and_list_fires_pagination() {
    let fx = TaskSendFixture::new().await;

    // Prepare an unserved queued task on queue `secondary` (which has no claim routes)
    // to exercise refusal cause 3 (`QueueNotServedForTaskMode`).
    let secondary_queue_id = fx.ids.queues["secondary"];
    let worker_id = fx.ids.worker_id;
    let options_id: i32 =
        sql::query_scalar("SELECT MIN(options_id) FROM horsies.horsies_task_options")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    let unserved_task_id: i32 = sql::query_scalar(
        "SELECT COALESCE(MAX(task_name_id), 0) + 1 FROM horsies.horsies_task_names",
    )
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    sql::query(
        "INSERT INTO horsies.horsies_task_names ( \
             task_name_id, options_id, registered_by, queue_id, kind, execution_mode, \
             name, run_limit_id, run_limit_scope, retention_class_id \
         ) VALUES ($1, $2, $3, $4, 1, 2, 'unserved_mode_task', NULL, NULL, $5)",
    )
    .bind(unserved_task_id)
    .bind(options_id)
    .bind(worker_id)
    .bind(secondary_queue_id)
    .bind(fx.period_14d_class)
    .execute(&fx.pool)
    .await
    .unwrap();

    // --- Cause 2: RunLimitFull ---
    // Occupy the single place on `refuse_whole_task`.
    let mut blocker = TaskSendItem::new("refuse_whole_task", fx.period_14d_class, b"{}".to_vec());
    blocker.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    let blocker_prep = prepare_task_send(&blocker, &PrepareSendConfig::default()).unwrap();
    let blocker_ans = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &blocker_prep,
        SendMode::Fresh,
    )
    .await
    .expect("occupy refuse_whole");
    let blocker_id = match blocker_ans.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("unexpected {other:?}"),
    };

    let c2_cmd = fx.mint_id_at_db_now().await;
    let c2_out = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "refusal.multi".to_owned(),
            command_id: c2_cmd,
            operator_reason: "test all 5 causes".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("refuse_whole_task"),
            plain_input: format!("\"{}\"", "a".repeat(2046)).into_bytes(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let (sched_id, slot_c2) = match c2_out {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id,
            next_fire_at,
            ..
        } => (schedule_name_id, next_fire_at),
        other => panic!("unexpected {other:?}"),
    };

    // Fire slot 1 -> Cause 2 (RunLimitFull).
    fx.advance_clock(Duration::from_secs(65)).await;
    let out_c2 = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match out_c2 {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            assert_eq!(slots.len(), 1);
            assert!(matches!(
                slots[0],
                FireSlotOutcome::Refused {
                    cause: ScheduleRefusalCause::RunLimitFull,
                    ..
                }
            ));
        }
        other => panic!("expected RunLimitFull refusal, got {other:?}"),
    }

    // Now release the run limit blocker and manually fire slot_c2 via fire_schedule_now:
    // proves fire_slot succeeds AFTER a prior scheduler refusal AND both entries appear in list_fires!
    fx.end_task_run_completed(blocker_id, fx.period_14d_class)
        .await;
    let manual_after_refusal_cmd = fx.mint_id_at_db_now().await;
    let manual_res = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "refusal.multi".to_owned(),
            fire_time: crate::broker::schedules::ScheduleFireTime::new(slot_c2)
                .expect("a fire time in whole microseconds"),
            command_id: manual_after_refusal_cmd,
            operator_reason: "manual retry after limit cleared".to_owned(),
        },
    )
    .await
    .expect("fire_slot works after scheduler refusal");
    assert!(matches!(manual_res, FireScheduleNowOutcome::Fired { .. }));

    // --- Cause 3: QueueNotServedForTaskMode ---
    let upd_c3 = fx.mint_id_at_db_now().await;
    update_data_schedule(
        &fx.core,
        StatementLog::Off,
        &UpdateDataScheduleRequest {
            name: "refusal.multi".to_owned(),
            command_id: upd_c3,
            operator_reason: "switch to unserved mode".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("unserved_mode_task"),
            plain_input: format!("\"{}\"", "b".repeat(2046)).into_bytes(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    fx.advance_clock(Duration::from_secs(60)).await;
    let out_c3 = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match out_c3 {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            assert_eq!(slots.len(), 1);
            assert!(matches!(
                slots[0],
                FireSlotOutcome::Refused {
                    cause: ScheduleRefusalCause::QueueNotServedForTaskMode,
                    ..
                }
            ));
        }
        other => panic!("expected QueueNotServedForTaskMode, got {other:?}"),
    }

    // --- Cause 4: ValueOverRegisteredLimit ---
    // Switch back to plain_task with 2048B input, then lower cluster stored_value_limit to 1024B.
    let upd_c4 = fx.mint_id_at_db_now().await;
    update_data_schedule(
        &fx.core,
        StatementLog::Off,
        &UpdateDataScheduleRequest {
            name: "refusal.multi".to_owned(),
            command_id: upd_c4,
            operator_reason: "switch to plain_task 2KiB".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: format!("\"{}\"", "c".repeat(2046)).into_bytes(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    sql::query("UPDATE horsies.horsies_cluster_settings SET stored_value_limit = 1024")
        .execute(&fx.pool)
        .await
        .unwrap();
    fx.advance_clock(Duration::from_secs(60)).await;
    let out_c4 = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match out_c4 {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            assert_eq!(slots.len(), 1);
            assert!(matches!(
                slots[0],
                FireSlotOutcome::Refused {
                    cause: ScheduleRefusalCause::ValueOverRegisteredLimit,
                    ..
                }
            ));
        }
        other => panic!("expected ValueOverRegisteredLimit, got {other:?}"),
    }
    // Restore cluster stored_value_limit.
    sql::query("UPDATE horsies.horsies_cluster_settings SET stored_value_limit = 1048576")
        .execute(&fx.pool)
        .await
        .unwrap();

    // --- Cause 5: FireTimeTakenByAnotherRun ---
    // Next slot `slot_c5`: fire manually with input A, then update schedule input to B
    // (same pattern so next_fire_at stays slot_c5), then let scheduler hit slot_c5!
    let rec_before_c5 = get_schedule(&fx.core, StatementLog::Off, "refusal.multi")
        .await
        .unwrap();
    let slot_c5 = rec_before_c5.next_fire_at;
    let pre_fire_cmd = fx.mint_id_at_db_now().await;
    let pre_fired = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "refusal.multi".to_owned(),
            fire_time: crate::broker::schedules::ScheduleFireTime::new(slot_c5)
                .expect("a fire time in whole microseconds"),
            command_id: pre_fire_cmd,
            operator_reason: "pre-occupy slot_c5 with old input".to_owned(),
        },
    )
    .await
    .unwrap();
    assert!(matches!(pre_fired, FireScheduleNowOutcome::Fired { .. }));

    let upd_c5 = fx.mint_id_at_db_now().await;
    update_data_schedule(
        &fx.core,
        StatementLog::Off,
        &UpdateDataScheduleRequest {
            name: "refusal.multi".to_owned(),
            command_id: upd_c5,
            operator_reason: "change input keeping same pattern".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"changed":true}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();

    // Manual fire_schedule_now on slot_c5 now returns Err(FireTimeTakenByAnotherRun).
    let bad_manual_c5 = fx.mint_id_at_db_now().await;
    assert!(matches!(
        fire_schedule_now(
            &fx.core,
            StatementLog::Off,
            None,
            &FireScheduleNowRequest {
                name: "refusal.multi".to_owned(),
                fire_time: crate::broker::schedules::ScheduleFireTime::new(slot_c5)
                    .expect("a fire time in whole microseconds"),
                command_id: bad_manual_c5,
                operator_reason: "expect held refusal".to_owned(),
            },
        )
        .await,
        Err(ScheduleError::FireTimeTakenByAnotherRun { .. })
    ));

    // Automatic scheduler fire on slot_c5 records refusal cause 5 (FireTimeTakenByAnotherRun)!
    fx.advance_clock(Duration::from_secs(60)).await;
    let out_c5 = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match out_c5 {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            assert_eq!(slots.len(), 1);
            assert!(matches!(
                slots[0],
                FireSlotOutcome::Refused {
                    cause: ScheduleRefusalCause::FireTimeTakenByAnotherRun,
                    ..
                }
            ));
        }
        other => panic!("expected FireTimeTakenByAnotherRun, got {other:?}"),
    }

    // --- Deferred: the id range of today is not open yet ---
    // Advance clock 5 days without provisioning new leaves, close eligible ranges,
    // then fire -> Deferred at the fire time, with no refused-fire row.
    fx.advance_clock(Duration::from_secs(5 * 86_400)).await;
    let _closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close old ranges");
    let out_c1 = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    let deferred_time = match out_c1 {
        FireScheduleSlotOutcome::Processed {
            slots,
            has_more_due,
            ..
        } => {
            assert!(!has_more_due, "a deferred fire does not spin");
            match slots.as_slice() {
                [FireSlotOutcome::Deferred { fire_time, .. }] => *fire_time,
                other => panic!("expected one deferred fire, got {other:?}"),
            }
        }
        other => panic!("expected Deferred, got {other:?}"),
    };
    let after_deferred = get_schedule(&fx.core, StatementLog::Off, "refusal.multi")
        .await
        .unwrap();
    assert_eq!(after_deferred.next_fire_at, deferred_time);
    let _covered =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("open the id range");
    let out_c1_open = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .unwrap();
    match out_c1_open {
        FireScheduleSlotOutcome::Processed { slots, .. } => match slots.as_slice() {
            [FireSlotOutcome::Fired { fire_time, .. }] if *fire_time == deferred_time => {}
            other => panic!("expected the deferred fire time fired, got {other:?}"),
        },
        other => panic!("expected Fired after the range opened, got {other:?}"),
    }

    // Verify the 4 refused causes exist in horsies_schedule_fire_refusals.
    let db_causes: Vec<i16> = sql::query_scalar(
        "SELECT refusal_cause FROM horsies.horsies_schedule_fire_refusals \
         WHERE schedule_name_id = $1 ORDER BY refusal_cause ASC",
    )
    .bind(sched_id)
    .fetch_all(&fx.pool)
    .await
    .unwrap();
    assert_eq!(db_causes, vec![2, 3, 4, 5]);

    // Verify packed feed event kind 10 rows were written for the 4 refused fires.
    let feed_rows: Vec<Vec<u8>> = sql::query_scalar(
        "SELECT events FROM horsies.horsies_feed_pending WHERE substring(events FROM 1 FOR 2) = $1",
    )
    .bind(FEED_EVENT_SCHEDULE_FIRE_REFUSED.to_be_bytes().to_vec())
    .fetch_all(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        feed_rows.len(),
        4,
        "every refused fire must emit a feed event kind 10"
    );
    for raw in &feed_rows {
        assert_eq!(
            raw.len(),
            70,
            "58-byte head + 12-byte (refused_at || skipped_before)"
        );
    }

    // Verify list_fires merges all 5 refused fires + 2 manual fired runs = 7 total entries,
    // paginated cleanly across page size 3 without dropping or duplicating same-slot entries!
    let mut all_entries = Vec::new();
    let mut cursor: Option<ScheduleFiresCursor> = None;
    loop {
        let req = match cursor {
            None => ScheduleFiresPageRequest::first("refusal.multi", 3).unwrap(),
            Some(c) => ScheduleFiresPageRequest::after("refusal.multi", c, 3).unwrap(),
        };
        let page = list_fires(&fx.core, StatementLog::Off, &req)
            .await
            .expect("list_fires page");
        all_entries.extend(page.entries);
        if !page.has_more {
            assert!(page.next_cursor.is_none());
            break;
        }
        cursor = page.next_cursor;
        assert!(cursor.is_some());
    }
    assert_eq!(
        all_entries.len(),
        7,
        "expected 4 refused fires + 2 manual fired runs + 1 deferred fired run across pages, got {all_entries:?}"
    );
    // Verify strictly descending fire_time order, with FiredRun before Refused on shared slots.
    for pair in all_entries.windows(2) {
        assert!(pair[0].fire_time >= pair[1].fire_time);
        if pair[0].fire_time == pair[1].fire_time {
            assert!(matches!(
                pair[0].kind,
                ScheduleFireEntryKind::FiredTaskRun { .. }
            ));
            assert!(matches!(
                pair[1].kind,
                ScheduleFireEntryKind::Refused { .. }
            ));
        }
    }
    let listed_causes: BTreeSet<ScheduleRefusalCause> = all_entries
        .iter()
        .filter_map(|e| match &e.kind {
            ScheduleFireEntryKind::Refused { cause, .. } => Some(*cause),
            ScheduleFireEntryKind::FiredTaskRun { .. }
            | ScheduleFireEntryKind::FiredWorkflowRun { .. } => None,
        })
        .collect();
    for expected in [
        ScheduleRefusalCause::RunLimitFull,
        ScheduleRefusalCause::QueueNotServedForTaskMode,
        ScheduleRefusalCause::ValueOverRegisteredLimit,
        ScheduleRefusalCause::FireTimeTakenByAnotherRun,
    ] {
        assert!(
            listed_causes.contains(&expected),
            "list_fires missing refusal cause {expected}"
        );
    }
    assert!(
        !listed_causes.contains(&ScheduleRefusalCause::IdRangeClosed),
        "a deferred fire writes no refusal row"
    );

    // Verify list_fires continues working even AFTER the schedule is removed!
    let rem_cmd = fx.mint_id_at_db_now().await;
    remove_data_schedule(
        &fx.core,
        StatementLog::Off,
        &RemoveDataScheduleRequest {
            name: "refusal.multi".to_owned(),
            command_id: rem_cmd,
            operator_reason: "remove after fires".to_owned(),
        },
    )
    .await
    .unwrap();
    let post_remove_page = list_fires(
        &fx.core,
        StatementLog::Off,
        &ScheduleFiresPageRequest::first("refusal.multi", 10).unwrap(),
    )
    .await
    .expect("list_fires works after removal");
    assert_eq!(post_remove_page.entries.len(), 7);
}

#[tokio::test]
async fn approved_bounds_interval_1s_deadline_400d_catch_up_50000_and_value_codec_roundtrip() {
    let fx = TaskSendFixture::new().await;
    let codec = RootKeyedXorCodec::new();
    let plain_payload = br#"{"secret":"schedule-input-payload","n":99}"#.to_vec();

    let cmd = fx.mint_id_at_db_now().await;
    let deadline_400d = Duration::from_secs(400 * 86_400);
    let out = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "bounds.codec".to_owned(),
            command_id: cmd,
            operator_reason: "test approved bounds and codec".to_owned(),
            pattern: interval_pattern(1),
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Task {
                task_name: "plain_task".to_owned(),
                priority: Some(15),
                deadline_after: Some(
                    crate::broker::schedules::ScheduleDeadline::new(deadline_400d)
                        .expect("a deadline in whole microseconds"),
                ),
            },
            plain_input: plain_payload.clone(),
            retention_class_id: fx.forever_class,
            catch_up: 50_000,
        },
        Some(&codec),
    )
    .await
    .expect("approved bounds accepted");
    let sched_id = match out {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("unexpected {other:?}"),
    };

    let rec = get_schedule(&fx.core, StatementLog::Off, "bounds.codec")
        .await
        .unwrap();
    assert_eq!(rec.catch_up, 50_000);
    assert_eq!(
        rec.target,
        ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: Some(15),
            deadline_after: Some(
                crate::broker::schedules::ScheduleDeadline::new(deadline_400d)
                    .expect("a deadline in whole microseconds")
            ),
        }
    );

    // Stored input in horsies_schedule_definitions must have CODEC_HEADER_CUSTOM (0x01)
    // and must NOT contain plain payload bytes.
    let stored_def_input: Vec<u8> = sql::query_scalar(
        "SELECT input FROM horsies.horsies_schedule_definitions WHERE schedule_name_id = $1",
    )
    .bind(sched_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(stored_def_input[0], CODEC_HEADER_CUSTOM);
    assert!(!stored_def_input.windows(6).any(|w| w == b"secret"));

    // Fire 3 slots without giving the scheduler any ValueCodec!
    fx.advance_clock(Duration::from_secs(4)).await;
    let fired = fire_schedule_slot(&fx.core, StatementLog::Off, None, sched_id, 32)
        .await
        .expect("fire schedule with encrypted input");
    let (first_run_id, first_fire_time) = match fired {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            assert!(slots.len() >= 3);
            match slots[0] {
                FireSlotOutcome::Fired { run, fire_time, .. } => (run.id(), fire_time),
                other => panic!("expected Fired, got {other:?}"),
            }
        }
        other => panic!("unexpected {other:?}"),
    };

    // Verify stored deadline on horsies_task_runs equals first_fire_time + 400 days.
    let db_deadline: DateTime<Utc> = sql::query_scalar(
        "SELECT deadline FROM horsies.horsies_task_runs WHERE id = $1 AND retention_class_id = $2",
    )
    .bind(first_run_id)
    .bind(fx.forever_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(db_deadline, first_fire_time + ChronoDuration::days(400));

    // Decode the fired task run's input via read_task_run_input using the root-keyed codec!
    let input_read = read_task_run_input(
        &fx.core,
        StatementLog::Off,
        first_run_id,
        Some(fx.forever_class),
        Some(&codec),
        None,
    )
    .await
    .expect("read_task_run_input decodes schedule fire input");
    match input_read {
        TaskReadOutcome::Found(read) => {
            assert_eq!(read.input, DecodedValue::Decoded(plain_payload));
        }
        other => panic!("expected Found, got {other:?}"),
    }

    // Verify plain (no codec) also writes CODEC_HEADER_PLAIN (0x00) and decodes cleanly.
    let plain_cmd = fx.mint_id_at_db_now().await;
    let plain_out = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "plain.codec".to_owned(),
            command_id: plain_cmd,
            operator_reason: "plain schedule".to_owned(),
            pattern: SchedulePattern::Hourly(HourlySchedule {
                minute: 0,
                second: 0,
            }),
            timezone: "America/New_York".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"plain":true}"#.to_vec(),
            retention_class_id: fx.forever_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let plain_sched_id = match plain_out {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("unexpected {other:?}"),
    };
    let stored_plain: Vec<u8> = sql::query_scalar(
        "SELECT input FROM horsies.horsies_schedule_definitions WHERE schedule_name_id = $1",
    )
    .bind(plain_sched_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(stored_plain[0], CODEC_HEADER_PLAIN);
    assert_eq!(&stored_plain[1..], br#"{"plain":true}"#);

    // Also verify DailySchedule persists & reloads cleanly.
    let daily_cmd = fx.mint_id_at_db_now().await;
    create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "daily.ny".to_owned(),
            command_id: daily_cmd,
            operator_reason: "daily schedule".to_owned(),
            pattern: SchedulePattern::Daily(DailySchedule {
                time: chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            }),
            timezone: "America/New_York".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.forever_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let daily_rec = get_schedule(&fx.core, StatementLog::Off, "daily.ny")
        .await
        .unwrap();
    assert_eq!(daily_rec.timezone, "America/New_York");
    assert_eq!(daily_rec.next_fire_at.second(), 0);
}

#[test]
fn a_schedule_deadline_is_above_zero_in_whole_microseconds_and_inside_the_database_time() {
    let whole = ScheduleDeadline::new(Duration::new(2, 3_000)).expect("whole microseconds");
    assert_eq!(whole.micros(), 2_000_003);
    assert_eq!(whole.get(), Duration::new(2, 3_000));
    assert_eq!(
        ScheduleDeadline::new(Duration::ZERO),
        Err(ScheduleDeadlineRefused::AtOrBelowZero)
    );
    let split = Duration::new(2, 3_001);
    assert_eq!(
        ScheduleDeadline::new(split),
        Err(ScheduleDeadlineRefused::PartBelowOneMicrosecond { deadline: split })
    );
    let longest = Duration::new(u64::MAX, 0);
    assert_eq!(
        ScheduleDeadline::new(longest),
        Err(ScheduleDeadlineRefused::PastTheDatabaseRange { deadline: longest })
    );
}

#[test]
fn a_fire_time_with_a_part_below_one_microsecond_is_refused() {
    let whole = DateTime::<Utc>::from_timestamp_micros(1_700_000_000_123_456).expect("an instant");
    assert_eq!(
        ScheduleFireTime::new(whole).map(ScheduleFireTime::get),
        Ok(whole)
    );
    let split = whole + ChronoDuration::nanoseconds(1);
    assert_eq!(
        ScheduleFireTime::new(split),
        Err(ScheduleFireTimeRefused::NotWholeMicroseconds { fire_time: split })
    );
}

/// A task with an input-field run limit keyed by `tenant` takes the key from
/// the stored schedule input, decoded with the app codec under the schedule
/// root.
#[tokio::test]
async fn a_scheduler_fire_of_a_task_with_an_input_field_limit_takes_the_key_from_the_stored_input()
{
    let fx = TaskSendFixture::new().await;
    let codec = RootKeyedXorCodec::new();
    let cmd = fx.mint_id_at_db_now().await;
    let input = br#"{"tenant":"acme","n":1}"#;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "task.keyed.limit".to_owned(),
            command_id: cmd,
            operator_reason: "task with input-field limit".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("wait_per_field_task"),
            plain_input: input.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        Some(&codec),
    )
    .await
    .unwrap();
    let schedule = match created {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("unexpected {other:?}"),
    };
    fx.advance_clock(Duration::from_secs(65)).await;
    let fired = fire_schedule_slot_with_codec(
        &fx.core,
        StatementLog::Off,
        None,
        schedule,
        32,
        Some(&codec),
    )
    .await
    .expect("fire the keyed task");
    let FireScheduleSlotOutcome::Processed { slots, .. } = fired else {
        panic!("expected a processed fire, got {fired:?}");
    };
    let [FireSlotOutcome::Fired {
        run: FiredRun::Task { task_run_id },
        ..
    }] = slots.as_slice()
    else {
        panic!("expected one fired task run, got {slots:?}");
    };
    let stored: Option<Uuid> =
        sql::query_scalar("SELECT limit_key_digest FROM horsies.horsies_task_runs WHERE id = $1")
            .bind(task_run_id)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(
        stored,
        Some(
            DeclaredRunLimitBinding::input_field("wait_per_field", "tenant", br#""acme""#)
                .limit_key_digest
        )
    );
}

/// A fire whose id range is not open yet stays due at its fire time with no
/// refused-fire row, and fires that same time once the range opens.
#[tokio::test]
async fn a_deferred_schedule_fire_is_retried_when_the_id_range_opens() {
    let fx = TaskSendFixture::new().await;
    let cmd = fx.mint_id_at_db_now().await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "deferred.range".to_owned(),
            command_id: cmd,
            operator_reason: "deferred fire test".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let schedule = match created {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("unexpected {other:?}"),
    };
    fx.advance_clock(Duration::from_secs(5 * 86_400)).await;
    let _closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close old ranges");
    let deferred = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the deferred fire");
    let FireScheduleSlotOutcome::Processed {
        slots,
        has_more_due,
        next_fire_at,
        ..
    } = deferred
    else {
        panic!("expected a processed fire, got {deferred:?}");
    };
    assert!(!has_more_due, "a deferred fire does not spin");
    let [FireSlotOutcome::Deferred { fire_time, .. }] = slots.as_slice() else {
        panic!("expected one deferred fire, got {slots:?}");
    };
    assert_eq!(next_fire_at, *fire_time);
    let refusals: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_schedule_fire_refusals WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(refusals, 0, "a deferred fire writes no refused-fire row");

    let _covered =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("open the id range");
    // One whole interval passes before the range opens: the deferred fire is
    // still kept and fires at its own fire time, never lost to catch-up.
    fx.advance_clock(Duration::from_secs(60)).await;
    let retried = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the retry");
    let FireScheduleSlotOutcome::Processed {
        slots,
        has_more_due,
        next_fire_at,
        ..
    } = retried
    else {
        panic!("expected a processed retry, got {retried:?}");
    };
    assert!(matches!(
        slots.as_slice(),
        [FireSlotOutcome::Fired { fire_time: fired_at, .. }] if fired_at == fire_time
    ));
    assert!(
        has_more_due,
        "the next due slot follows after the deferred fire"
    );
    assert_eq!(next_fire_at, *fire_time + ChronoDuration::seconds(60));
    let after_retry = get_schedule(&fx.core, StatementLog::Off, "deferred.range")
        .await
        .unwrap();
    assert_eq!(after_retry.skipped_since_fire, 0);
    let refusals: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_schedule_fire_refusals WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(refusals, 0);
    let next = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the next slot");
    assert!(matches!(
        next,
        FireScheduleSlotOutcome::Processed { slots, .. }
            if matches!(slots.as_slice(), [FireSlotOutcome::Fired { fire_time: fired_at, .. }] if *fired_at == *fire_time + ChronoDuration::seconds(60))
    ));
}

#[tokio::test]
async fn a_deferred_fire_is_kept_across_pause_and_resume() {
    let fx = TaskSendFixture::new().await;
    let cmd = fx.mint_id_at_db_now().await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "deferred.pause".to_owned(),
            command_id: cmd,
            operator_reason: "deferred pause test".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let CreateDataScheduleOutcome::Applied {
        schedule_name_id: schedule,
        ..
    } = created
    else {
        panic!("unexpected {created:?}");
    };
    fx.advance_clock(Duration::from_secs(5 * 86_400)).await;
    let _closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close old ranges");
    let deferred = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the deferred fire");
    let FireScheduleSlotOutcome::Processed { slots, .. } = deferred else {
        panic!("expected a processed fire, got {deferred:?}");
    };
    let [FireSlotOutcome::Deferred { fire_time, .. }] = slots.as_slice() else {
        panic!("expected one deferred fire, got {slots:?}");
    };

    let pause_cmd = fx.mint_id_at_db_now().await;
    let _paused = pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "deferred.pause".to_owned(),
            command_id: pause_cmd,
            operator_reason: "pause while deferred".to_owned(),
        },
    )
    .await
    .expect("pause");
    let _covered =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("open the id range");
    fx.advance_clock(Duration::from_secs(120)).await;
    let resume_cmd = fx.mint_id_at_db_now().await;
    let _resumed = resume_schedule(
        &fx.core,
        StatementLog::Off,
        &ResumeScheduleRequest {
            name: "deferred.pause".to_owned(),
            command_id: resume_cmd,
            operator_reason: "resume after range open".to_owned(),
        },
    )
    .await
    .expect("resume");

    let retried = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the retry");
    let FireScheduleSlotOutcome::Processed { slots, .. } = retried else {
        panic!("expected a processed retry, got {retried:?}");
    };
    assert!(matches!(
        slots.as_slice(),
        [FireSlotOutcome::Fired { fire_time: fired_at, .. }] if fired_at == fire_time
    ));
}

#[tokio::test]
async fn a_config_change_clears_a_deferred_fire() {
    let fx = TaskSendFixture::new().await;
    let cmd = fx.mint_id_at_db_now().await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "deferred.edit".to_owned(),
            command_id: cmd,
            operator_reason: "deferred edit test".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let CreateDataScheduleOutcome::Applied {
        schedule_name_id: schedule,
        ..
    } = created
    else {
        panic!("unexpected {created:?}");
    };
    fx.advance_clock(Duration::from_secs(5 * 86_400)).await;
    let _closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close old ranges");
    let deferred = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the deferred fire");
    assert!(matches!(
        deferred,
        FireScheduleSlotOutcome::Processed { slots, .. }
            if matches!(slots.as_slice(), [FireSlotOutcome::Deferred { .. }])
    ));
    let before: bool = sql::query_scalar(
        "SELECT fire_deferred FROM horsies.horsies_schedule_state WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(before, "fire_deferred is set after a deferred fire");

    let edit_cmd = fx.mint_id_at_db_now().await;
    let _updated = update_data_schedule(
        &fx.core,
        StatementLog::Off,
        &UpdateDataScheduleRequest {
            name: "deferred.edit".to_owned(),
            command_id: edit_cmd,
            operator_reason: "change interval".to_owned(),
            pattern: interval_pattern(120),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect("update schedule");
    let after: bool = sql::query_scalar(
        "SELECT fire_deferred FROM horsies.horsies_schedule_state WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(!after, "a config change clears fire_deferred");
}

#[tokio::test]
async fn a_deferred_fire_whose_pattern_has_no_next_time_fires_and_clears_deferred() {
    let fx = TaskSendFixture::new().await;
    let cmd = fx.mint_id_at_db_now().await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "deferred.nonext".to_owned(),
            command_id: cmd,
            operator_reason: "deferred no-next test".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let CreateDataScheduleOutcome::Applied {
        schedule_name_id: schedule,
        ..
    } = created
    else {
        panic!("unexpected {created:?}");
    };
    fx.advance_clock(Duration::from_secs(5 * 86_400)).await;
    let _closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close old ranges");
    let deferred = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the deferred fire");
    let FireScheduleSlotOutcome::Processed { slots, .. } = deferred else {
        panic!("expected processed, got {deferred:?}");
    };
    let [FireSlotOutcome::Deferred { fire_time, .. }] = slots.as_slice() else {
        panic!("expected deferred, got {slots:?}");
    };
    let _covered =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("open the id range");
    // A 999,999,999-day interval overflows chrono's representable date range,
    // so `next_fire_time_after` returns `None`.
    sql::query(
        "UPDATE horsies.horsies_schedule_definitions SET pattern = $2 WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .bind(r#"{"kind":"interval","every":"P999999999D"}"#)
    .execute(&fx.pool)
    .await
    .unwrap();

    let fired = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("the retry");
    let FireScheduleSlotOutcome::Processed {
        slots,
        has_more_due,
        ..
    } = fired
    else {
        panic!("expected the due deferred slot to fire, got {fired:?}");
    };
    assert!(matches!(
        slots.as_slice(),
        [FireSlotOutcome::Fired { fire_time: fired_at, .. }] if fired_at == fire_time
    ));
    assert!(!has_more_due, "no next fire time remains due");
    let still_deferred: bool = sql::query_scalar(
        "SELECT fire_deferred FROM horsies.horsies_schedule_state WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(!still_deferred, "fire_deferred is cleared after firing");
}

#[test]
fn prepare_schedule_definition_refuses_duplicate_object_keys() {
    let refused = prepare_schedule_definition(
        "dup.keys",
        &interval_pattern(60),
        "UTC",
        &task_target("plain_task"),
        br#"{"tenant":"a","tenant":"b"}"#,
        1,
        1,
        None,
    )
    .err()
    .expect("duplicate keys in schedule plain_input must be refused");
    assert!(
        matches!(&refused, ScheduleError::InvalidInput { reason } if reason.contains("repeats the key")),
        "unexpected error: {refused}"
    );
}

#[tokio::test]
async fn a_stored_schedule_whose_target_limit_changed_writes_refused_fire_rows_and_advances() {
    let fx = TaskSendFixture::new().await;
    let cmd = fx.mint_id_at_db_now().await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "task.missing.key".to_owned(),
            command_id: cmd,
            operator_reason: "simulate stored schedule whose target gained a keyed limit"
                .to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("wait_per_field_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 5,
        },
        None,
    )
    .await
    .unwrap();
    let schedule = match created {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("unexpected {other:?}"),
    };

    // First due tick: must NOT return Err (rollback forever); must write a
    // refused-fire row and advance past the slot.
    fx.advance_clock(Duration::from_secs(65)).await;
    let first = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("bad limit key at fire time writes a refused-fire row instead of rolling back");
    let FireScheduleSlotOutcome::Processed {
        slots: first_slots, ..
    } = first
    else {
        panic!("expected Processed, got {first:?}");
    };
    assert!(matches!(
        first_slots.as_slice(),
        [FireSlotOutcome::Refused {
            cause: ScheduleRefusalCause::LimitKeyInvalid,
            ..
        }]
    ));

    // Second due tick: the schedule kept its later ticks and records one
    // refused-fire row per due tick.
    fx.advance_clock(Duration::from_secs(60)).await;
    let second = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("second due tick also writes a refused-fire row");
    let FireScheduleSlotOutcome::Processed {
        slots: second_slots,
        ..
    } = second
    else {
        panic!("expected Processed, got {second:?}");
    };
    assert!(matches!(
        second_slots.as_slice(),
        [FireSlotOutcome::Refused {
            cause: ScheduleRefusalCause::LimitKeyInvalid,
            ..
        }]
    ));

    let causes: Vec<i16> = sql::query_scalar(
        "SELECT refusal_cause FROM horsies.horsies_schedule_fire_refusals \
         WHERE schedule_name_id = $1 ORDER BY fire_time ASC",
    )
    .bind(schedule)
    .fetch_all(&fx.pool)
    .await
    .unwrap();
    assert_eq!(causes, vec![6, 6], "one LIMIT_KEY_INVALID row per due tick");
}

struct RefusingDecodeCodec;

impl ValueCodec for RefusingDecodeCodec {
    fn encode(&self, plain: &[u8], _ctx: &CodecContext) -> Vec<u8> {
        plain.to_vec()
    }

    fn decode(&self, _stored: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        None
    }
}

async fn create_keyed_schedule(
    fx: &TaskSendFixture,
    name: &str,
    codec: Option<&dyn ValueCodec>,
) -> i32 {
    let cmd = fx.mint_id_at_db_now().await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: name.to_owned(),
            command_id: cmd,
            operator_reason: "stored input unreadable test".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("wait_per_field_task"),
            plain_input: br#"{"tenant":"acme"}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 5,
        },
        codec,
    )
    .await
    .unwrap();
    match created {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("unexpected {other:?}"),
    }
}

async fn assert_refused_unreadable_and_advances(
    fx: &TaskSendFixture,
    schedule: i32,
    codec: Option<&dyn ValueCodec>,
) {
    fx.advance_clock(Duration::from_secs(65)).await;
    let first =
        fire_schedule_slot_with_codec(&fx.core, StatementLog::Off, None, schedule, 32, codec)
            .await
            .expect("unreadable stored input writes a refused-fire row instead of rolling back");
    assert!(matches!(
        first,
        FireScheduleSlotOutcome::Processed { ref slots, .. }
            if matches!(slots.as_slice(), [FireSlotOutcome::Refused { .. }])
    ));
    let first_cause: i16 = sql::query_scalar(
        "SELECT refusal_cause FROM horsies.horsies_schedule_fire_refusals \
         WHERE schedule_name_id = $1 ORDER BY fire_time ASC LIMIT 1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        first_cause, 7,
        "expected STORED_INPUT_UNREADABLE (7), got {first_cause}"
    );

    fx.advance_clock(Duration::from_secs(60)).await;
    let second =
        fire_schedule_slot_with_codec(&fx.core, StatementLog::Off, None, schedule, 32, codec)
            .await
            .expect("second due tick also writes a refused-fire row");
    assert!(matches!(
        second,
        FireScheduleSlotOutcome::Processed { ref slots, .. }
            if matches!(slots.as_slice(), [FireSlotOutcome::Refused { .. }])
    ));
    let causes: Vec<i16> = sql::query_scalar(
        "SELECT refusal_cause FROM horsies.horsies_schedule_fire_refusals \
         WHERE schedule_name_id = $1 ORDER BY fire_time ASC",
    )
    .bind(schedule)
    .fetch_all(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        causes,
        vec![7, 7],
        "one STORED_INPUT_UNREADABLE row per due tick"
    );
}

#[tokio::test]
async fn a_stored_schedule_whose_codec_refuses_writes_stored_input_unreadable_and_advances() {
    let fx = TaskSendFixture::new().await;
    let codec = RefusingDecodeCodec;
    let schedule = create_keyed_schedule(&fx, "unreadable.codec", Some(&codec)).await;
    assert_refused_unreadable_and_advances(&fx, schedule, Some(&codec)).await;
}

#[tokio::test]
async fn a_stored_schedule_whose_input_is_not_an_object_writes_stored_input_unreadable_and_advances(
) {
    let fx = TaskSendFixture::new().await;
    let schedule = create_keyed_schedule(&fx, "unreadable.non_object", None).await;
    let mut stored = vec![CODEC_HEADER_PLAIN];
    stored.extend_from_slice(b"42");
    sql::query(
        "UPDATE horsies.horsies_schedule_definitions SET input = $2 WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .bind(stored)
    .execute(&fx.pool)
    .await
    .unwrap();
    assert_refused_unreadable_and_advances(&fx, schedule, None).await;
}

#[tokio::test]
async fn a_stored_schedule_whose_input_is_not_utf8_writes_stored_input_unreadable_and_advances() {
    let fx = TaskSendFixture::new().await;
    let schedule = create_keyed_schedule(&fx, "unreadable.utf8", None).await;
    let stored = vec![CODEC_HEADER_PLAIN, 0xff, 0xfe];
    sql::query(
        "UPDATE horsies.horsies_schedule_definitions SET input = $2 WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .bind(stored)
    .execute(&fx.pool)
    .await
    .unwrap();
    assert_refused_unreadable_and_advances(&fx, schedule, None).await;
}

#[tokio::test]
async fn a_stored_schedule_whose_input_is_not_strict_json_writes_stored_input_unreadable_and_advances(
) {
    let fx = TaskSendFixture::new().await;
    let schedule = create_keyed_schedule(&fx, "unreadable.dupkey", None).await;
    let mut stored = vec![CODEC_HEADER_PLAIN];
    stored.extend_from_slice(br#"{"tenant":"a","tenant":"b"}"#);
    sql::query(
        "UPDATE horsies.horsies_schedule_definitions SET input = $2 WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .bind(stored)
    .execute(&fx.pool)
    .await
    .unwrap();
    assert_refused_unreadable_and_advances(&fx, schedule, None).await;
}

/// A stored owner code outside the two owner codes is a corrupt row: no
/// owner is named for it (a refusal never tells the caller that the schedule
/// belongs to code when the row does not say so).
#[test]
fn a_stored_owner_code_outside_the_two_owners_is_a_shape_error_and_names_no_owner() {
    assert!(matches!(
        owner_of_stored_code(SCHEDULE_OWNER_CODE),
        Ok(ScheduleOwner::Code)
    ));
    assert!(matches!(
        owner_of_stored_code(SCHEDULE_OWNER_DATA),
        Ok(ScheduleOwner::Data)
    ));
    let refused = owner_of_stored_code(0).expect_err("0 is no owner");
    assert!(matches!(
        refused,
        BrokerError::RowDecode(RowDecodeError::Shape { .. })
    ));
}
