//! The run limit lists against PostgreSQL: holders then waiters, the role
//! and key filters, paging, and an unknown limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::limits::{
    list_limit_runs, LimitKeyFilter, LimitRole, LimitRunsRead, LimitRunsRequest, LimitStanding,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::core::history::enqueue::{
    prepare_task_send, DeclaredRunLimit, PrepareSendConfig, TaskSendItem,
};
use crate::test_support::task_send_fixture::TaskSendFixture;

/// Sends four tasks to the limit `wait_whole` (two places): the first two
/// hold, the last two wait. Returns their ids in send order.
async fn four_sends(fixture: &TaskSendFixture) -> Vec<Uuid> {
    let mut sent = Vec::new();
    for index in 0..4 {
        let mut item = TaskSendItem::new(
            "wait_whole_task",
            fixture.period_14d_class,
            format!(r#"{{"i":{index}}}"#).into_bytes(),
        );
        item.declared_run_limit = Some(DeclaredRunLimit::whole("wait_whole"));
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let answer = send_task(
            &fixture.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send");
        match answer.item {
            SendItemOutcome::Sent { task_run_id, .. } => sent.push(task_run_id),
            other => panic!("expected Sent, got {other:?}"),
        }
    }
    sent
}

fn request(role: Option<LimitRole>, size: usize) -> LimitRunsRequest {
    LimitRunsRequest::new("wait_whole", LimitKeyFilter::WholeLimit, role, size, None)
        .expect("a valid request")
}

async fn page(
    fixture: &TaskSendFixture,
    request: &LimitRunsRequest,
) -> super::limits::LimitRunsPage {
    match list_limit_runs(&fixture.core, StatementLog::Off, request)
        .await
        .expect("list the limit runs")
    {
        LimitRunsRead::Page(page) => page,
        LimitRunsRead::NoSuchLimit { name } => panic!("limit {name} not found"),
    }
}

#[tokio::test]
async fn holders_list_first_then_waiters_in_arrival_order() {
    let fixture = TaskSendFixture::new().await;
    let sent = four_sends(&fixture).await;
    let all = page(&fixture, &request(None, 10)).await;
    assert_eq!(all.runs.len(), 4);
    let standings: Vec<bool> = all
        .runs
        .iter()
        .map(|run| matches!(run.standing, LimitStanding::HoldsPlace { .. }))
        .collect();
    assert_eq!(standings, [true, true, false, false]);
    let waiter_ids: Vec<Uuid> = all.runs[2..]
        .iter()
        .map(|run| match run.summary.subject {
            super::list_runs::RunSubject::TaskRun(id)
            | super::list_runs::RunSubject::WorkflowRun(id) => id,
        })
        .collect();
    assert_eq!(waiter_ids, sent[2..], "waiters in the order they arrived");
    assert!(all.next.is_none());
}

#[tokio::test]
async fn the_role_filter_and_the_page_cursor_split_the_list() {
    let fixture = TaskSendFixture::new().await;
    four_sends(&fixture).await;
    let holders = page(&fixture, &request(Some(LimitRole::HoldsPlace), 10)).await;
    assert_eq!(holders.runs.len(), 2);
    let waiters = page(&fixture, &request(Some(LimitRole::WaitsForPlace), 10)).await;
    assert_eq!(waiters.runs.len(), 2);

    let first = page(&fixture, &request(None, 3)).await;
    assert_eq!(first.runs.len(), 3);
    let cursor = first.next.expect("a next page");
    let parsed =
        super::limits::LimitRunsCursor::parse(&cursor.to_text().expect("text")).expect("parse");
    let next_request = LimitRunsRequest::new(
        "wait_whole",
        LimitKeyFilter::WholeLimit,
        None,
        3,
        Some(parsed),
    )
    .expect("request");
    let second = page(&fixture, &next_request).await;
    assert_eq!(second.runs.len(), 1);
    assert!(second.next.is_none());
    assert!(matches!(
        second.runs[0].standing,
        LimitStanding::WaitsForPlace { .. }
    ));
}

#[tokio::test]
async fn another_key_lists_nothing_and_an_unknown_limit_is_named() {
    let fixture = TaskSendFixture::new().await;
    four_sends(&fixture).await;
    let other_key =
        LimitRunsRequest::new("wait_whole", LimitKeyFilter::CreatedByNoRun, None, 10, None)
            .expect("request");
    assert!(page(&fixture, &other_key).await.runs.is_empty());

    let unknown = LimitRunsRequest::new("no_such_limit", LimitKeyFilter::EveryKey, None, 10, None)
        .expect("request");
    let read = list_limit_runs(&fixture.core, StatementLog::Off, &unknown)
        .await
        .expect("read");
    assert!(matches!(read, LimitRunsRead::NoSuchLimit { name } if name == "no_such_limit"));
}
