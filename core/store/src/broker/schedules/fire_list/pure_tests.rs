//! Pure tests of the fire list: the cursor's text form, the window of a page
//! after each cursor entry, the order and cut of a page, and the errors of a
//! fired run whose stored facts do not fit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, TimeZone, Utc};
use uuid::Uuid;

use super::{
    compare_leaf_span, fire_issuer, fired_task_run_state, fired_workflow_run_state,
    first_fire_id_after, first_fire_id_at, page_of, FireCursorEntry, FireIssuer, FiredRun,
    FiredRunState, LeafSpan, PageWindow, RunLeaf, ScheduleFireEntry, ScheduleFireEntryKind,
    ScheduleFiresCursor, ScheduleFiresPageRequest, TopIdCutoff,
};
use crate::history::reads::PageRequestError;
use perennial_core_model::catalog::{TaskRunStateCode, WorkflowRunStateCode};
use perennial_core_model::core::id_texts::PageCursorText;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;

fn at(second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 10, 8, 0, second)
        .single()
        .expect("a valid time")
}

/// The fire id of `second` with `low` in its random bits.
fn fire_id(second: u32, low: u128) -> Uuid {
    Uuid::from_u128(first_fire_id_at(at(second)).as_u128() | low)
}

fn task_run(second: u32, low: u128) -> ScheduleFireEntry {
    ScheduleFireEntry {
        fire_time: at(second),
        kind: ScheduleFireEntryKind::FiredTaskRun {
            task_run_id: fire_id(second, low),
            retention_class_id: 1,
            task_name_id: 1,
            task_name: "t".to_owned(),
            fired_by: FireIssuer::Scheduler,
            skipped_before: 0,
            sent_at: at(second),
            state: FiredRunState::Open {
                state_code: TaskRunStateCode::Waiting,
            },
        },
    }
}

fn workflow_run(second: u32, low: u128) -> ScheduleFireEntry {
    ScheduleFireEntry {
        fire_time: at(second),
        kind: ScheduleFireEntryKind::FiredWorkflowRun {
            workflow_run_id: fire_id(second, low),
            retention_class_id: 2,
            workflow_version_id: 1,
            workflow_name: "w".to_owned(),
            version: 1,
            fired_by: FireIssuer::Scheduler,
            skipped_before: 0,
            started_at: at(second),
            state: FiredRunState::Open {
                state_code: WorkflowRunStateCode::Active,
            },
        },
    }
}

fn refused(second: u32) -> ScheduleFireEntry {
    ScheduleFireEntry {
        fire_time: at(second),
        kind: ScheduleFireEntryKind::Refused {
            cause: ScheduleRefusalCause::RunLimitFull,
            refused_at: at(second),
            skipped_before: 0,
        },
    }
}

fn cursor_text(entry: u8, run_id: Uuid) -> String {
    let mut payload = vec![1, 3];
    payload.extend_from_slice(&at(5).timestamp_micros().to_be_bytes());
    payload.push(entry);
    payload.extend_from_slice(run_id.as_bytes());
    PageCursorText(payload).to_text().expect("a cursor text")
}

#[test]
fn a_fire_list_cursor_round_trips_each_entry_and_refuses_a_refused_entry_with_a_run() {
    let entries = [
        FireCursorEntry::FiredRun(FiredRun::Task {
            task_run_id: fire_id(5, 7),
        }),
        FireCursorEntry::FiredRun(FiredRun::Workflow {
            workflow_run_id: fire_id(5, 7),
        }),
        FireCursorEntry::Refused,
    ];
    for entry in entries {
        let cursor = ScheduleFiresCursor {
            fire_time: at(5),
            entry,
        };
        let text = cursor.to_text().expect("text");
        assert_eq!(ScheduleFiresCursor::parse(&text), Ok(cursor));
    }
    assert_eq!(
        ScheduleFiresCursor::parse(&cursor_text(0, fire_id(5, 1))),
        Ok(ScheduleFiresCursor {
            fire_time: at(5),
            entry: FireCursorEntry::FiredRun(FiredRun::Task {
                task_run_id: fire_id(5, 1)
            }),
        }),
        "the task run entry byte of the first form"
    );
    for (entry, run_id) in [(1, fire_id(5, 1)), (3, fire_id(5, 1))] {
        assert!(matches!(
            ScheduleFiresCursor::parse(&cursor_text(entry, run_id)),
            Err(PageRequestError::InvalidCursor(_))
        ));
    }
}

fn request(after: Option<ScheduleFiresCursor>) -> ScheduleFiresPageRequest {
    ScheduleFiresPageRequest {
        schedule_name: "s".to_owned(),
        size: 2,
        from: None,
        to: None,
        after,
    }
}

#[test]
fn the_page_after_a_task_run_reads_the_workflow_run_of_its_id_and_after_a_workflow_run_does_not() {
    let id = fire_id(5, 9);
    let after_task = PageWindow::of(&request(Some(ScheduleFiresCursor {
        fire_time: at(5),
        entry: FireCursorEntry::FiredRun(FiredRun::Task { task_run_id: id }),
    })));
    assert_eq!(after_task.task_before, Some(id));
    assert_eq!(
        after_task.workflow_before,
        Some(Uuid::from_u128(id.as_u128() + 1)),
        "a workflow run with the task run's id follows it"
    );
    assert_eq!(after_task.refusals.to_inclusive, Some(at(5)));
    assert_eq!(after_task.refusals.before, None);

    let after_workflow = PageWindow::of(&request(Some(ScheduleFiresCursor {
        fire_time: at(5),
        entry: FireCursorEntry::FiredRun(FiredRun::Workflow {
            workflow_run_id: id,
        }),
    })));
    assert_eq!(after_workflow.task_before, Some(id));
    assert_eq!(after_workflow.workflow_before, Some(id));

    let after_refused = PageWindow::of(&request(Some(ScheduleFiresCursor {
        fire_time: at(5),
        entry: FireCursorEntry::Refused,
    })));
    assert_eq!(after_refused.task_before, Some(first_fire_id_at(at(5))));
    assert_eq!(after_refused.workflow_before, Some(first_fire_id_at(at(5))));
    assert_eq!(after_refused.refusals.before, Some(at(5)));

    let window = PageWindow::of(&request(None).with_window(Some(at(1)), Some(at(9))));
    assert_eq!(window.from_id, Some(first_fire_id_at(at(1))));
    assert_eq!(window.task_before, Some(first_fire_id_after(at(9))));
    assert_eq!(window.workflow_before, window.task_before);
}

#[test]
fn a_page_orders_newest_fire_time_first_fired_runs_before_refusals_and_a_task_run_before_a_workflow_run_of_its_id(
) {
    let merged = vec![
        refused(5),
        workflow_run(5, 3),
        task_run(4, 1),
        task_run(5, 3),
        workflow_run(6, 2),
    ];
    let page = page_of(7, merged, 3);
    let order: Vec<ScheduleFiresCursor> = page.entries.iter().map(|e| e.cursor()).collect();
    assert_eq!(
        order,
        vec![
            workflow_run(6, 2).cursor(),
            task_run(5, 3).cursor(),
            workflow_run(5, 3).cursor()
        ]
    );
    assert!(page.has_more);
    assert_eq!(page.next_cursor, Some(workflow_run(5, 3).cursor()));
    let last = page_of(7, vec![refused(5), task_run(4, 1)], 3);
    assert_eq!(last.entries, vec![refused(5), task_run(4, 1)]);
    assert!(!last.has_more);
    assert_eq!(last.next_cursor, None);
}

#[test]
fn a_from_inside_a_millisecond_bounds_fired_runs_and_refused_fires_from_the_next_millisecond() {
    let inside = at(5) + chrono::Duration::microseconds(400);
    let next_millisecond = at(5) + chrono::Duration::milliseconds(1);
    let mut windowed = request(None);
    windowed.from = Some(inside);
    let window = PageWindow::of(&windowed);
    assert_eq!(window.refusals.from, Some(next_millisecond));
    assert_eq!(window.from_id, Some(first_fire_id_at(next_millisecond)));
}

#[test]
fn a_from_on_a_whole_millisecond_is_kept() {
    let whole = at(5) + chrono::Duration::milliseconds(3);
    let mut windowed = request(None);
    windowed.from = Some(whole);
    let window = PageWindow::of(&windowed);
    assert_eq!(window.refusals.from, Some(whole));
    assert_eq!(window.from_id, Some(first_fire_id_at(whole)));
}

#[test]
fn a_fired_task_run_with_broken_facts_is_an_error_that_names_the_run() {
    let run = fire_id(5, 1);
    for (live_state, end_outcome, ended_at, text) in [
        (
            None,
            Some(9),
            Some(at(6)),
            "has the end outcome 9, outside its CHECK",
        ),
        (
            None,
            Some(1),
            None,
            "breaks its contract: it has the end outcome Some(1) with the end time None",
        ),
        (
            Some(99),
            None,
            None,
            "has the attempt state 99, outside its CHECK",
        ),
    ] {
        let refused = fired_task_run_state(run, live_state, end_outcome, ended_at).expect_err(text);
        assert_eq!(refused.to_string(), format!("task run {run} {text}"));
    }
}

#[test]
fn a_fired_workflow_run_with_broken_facts_is_an_error_that_names_the_run() {
    let run = fire_id(5, 1);
    let unknown = fired_workflow_run_state(run, 99, None).expect_err("no state has this code");
    assert_eq!(
        unknown.to_string(),
        format!("workflow run {run} has the state 99, outside its CHECK")
    );
    let open_and_ended = fired_workflow_run_state(run, 1, Some(at(6)))
        .expect_err("an active run has no end time")
        .to_string();
    assert!(
        open_and_ended.starts_with(&format!(
            "workflow run {run} breaks its contract: it is in the state 1"
        )),
        "{open_and_ended}"
    );
}

#[test]
fn a_fire_with_a_broken_issuer_or_a_class_with_no_leaf_is_an_error_that_names_it() {
    let run = fire_id(5, 1);
    let no_issuer = fire_issuer(run, 9, None).expect_err("no issuer has this code");
    assert_eq!(
        no_issuer.to_string(),
        format!(
            "fired run {run} breaks its contract: it has fired_by 9 (None) with the fire command \
             None"
        )
    );
    let leaf = RunLeaf {
        class_id: 0,
        span: LeafSpan::Forever,
    };
    assert_eq!(
        leaf.name("perennial_task_runs")
            .expect_err("a class id is positive")
            .to_string(),
        "a partition of perennial_task_runs has the retention class 0, outside its CHECK"
    );
}

#[test]
fn fired_run_state_happy_path_makes_zero_heap_allocs() {
    use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    let run = fire_id(5, 1);
    let ended_at = at(6);
    let active_wf = WorkflowRunState::Active.to_db_code();
    let completed_wf = WorkflowRunState::Completed.to_db_code();
    let completed_end = RunEndKind::Completed.to_db_code();
    let before = alloc_count_of_this_thread();
    for _ in 0..100 {
        assert_eq!(
            fired_task_run_state(run, Some(3), None, None).expect("open task"),
            FiredRunState::Open {
                state_code: TaskRunStateCode::Running,
            }
        );
        assert_eq!(
            fired_task_run_state(run, None, Some(completed_end), Some(ended_at))
                .expect("ended task"),
            FiredRunState::Ended {
                end_kind: RunEndKind::Completed,
                ended_at,
            }
        );
        assert_eq!(
            fired_workflow_run_state(run, active_wf, None).expect("open workflow"),
            FiredRunState::Open {
                state_code: WorkflowRunStateCode::Active,
            }
        );
        assert_eq!(
            fired_workflow_run_state(run, completed_wf, Some(ended_at)).expect("ended workflow"),
            FiredRunState::Ended {
                end_kind: RunEndKind::Completed,
                ended_at,
            }
        );
    }
    let allocs = alloc_count_of_this_thread() - before;
    assert_eq!(
        allocs, 0,
        "happy-path fired_task_run_state / fired_workflow_run_state must make 0 heap allocs"
    );
}

#[test]
fn top_id_cutoff_orders_forever_first_and_skips_older_period_leaves() {
    let d1 = at(1).date_naive();
    let d2 = at(2).date_naive();
    let older = LeafSpan::Period {
        lower_date: d1,
        upper_id: fire_id(10, 0),
    };
    let newer = LeafSpan::Period {
        lower_date: d2,
        upper_id: fire_id(20, 0),
    };
    let mut spans = [older, newer, LeafSpan::Forever];
    spans.sort_by(|a, b| compare_leaf_span(*a, *b));
    assert_eq!(spans, [LeafSpan::Forever, newer, older]);

    let mut cutoff = TopIdCutoff::new(3);
    cutoff.record(fire_id(15, 1));
    cutoff.record(fire_id(16, 1));
    assert_eq!(cutoff.cutoff_id(), None);
    assert!(!cutoff.period_leaf_is_below_cutoff(older));

    // Once 3 ids >= fire_id(10, 0) are recorded, any period leaf with
    // upper_id <= fire_id(10, 0) is strictly older and must be skipped.
    cutoff.record(fire_id(10, 0));
    assert_eq!(cutoff.cutoff_id(), Some(fire_id(10, 0)));
    assert!(cutoff.period_leaf_is_below_cutoff(older));
    assert!(!cutoff.period_leaf_is_below_cutoff(newer));
    assert!(!cutoff.period_leaf_is_below_cutoff(LeafSpan::Forever));
}
