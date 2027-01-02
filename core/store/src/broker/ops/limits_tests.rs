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
    list_limit_runs, member_standing_of, LimitKeyFilter, LimitKeyValue, LimitRole, LimitRunsRead,
    LimitRunsRequest, MemberStanding,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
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
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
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
    LimitRunsRequest::new("wait_whole", LimitKeyFilter::EveryKey, role, size, None)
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
        LimitRunsRead::LimitHasNoKeyField { name } => panic!("limit {name} has no key field"),
        LimitRunsRead::LimitNotKeyedByCreatingRun { name } => {
            panic!("limit {name} is not keyed by the creating run")
        }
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
        .map(|run| matches!(run.standing, MemberStanding::HoldsPlace { .. }))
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

    // Three keys, each with one holder and one waiter. A page of three holds
    // the three holders and the next page the three waiters: the order
    // applies before the page is cut, not only in the output of the page.
    for key in [&br#""acme""#[..], &br#""globex""#[..], &br#""initech""#[..]] {
        send_keyed(&fixture, key, "holder").await;
    }
    for key in [&br#""acme""#[..], &br#""globex""#[..], &br#""initech""#[..]] {
        send_keyed(&fixture, key, "waiter").await;
    }
    let page_of_three = |cursor| {
        LimitRunsRequest::new("wait_per_field", LimitKeyFilter::EveryKey, None, 3, cursor)
            .expect("a valid request")
    };

    let first = page(&fixture, &page_of_three(None)).await;
    assert_eq!(first.runs.len(), 3);
    assert!(
        first
            .runs
            .iter()
            .all(|run| matches!(run.standing, MemberStanding::HoldsPlace { .. })),
        "the first page holds the three holders"
    );
    let cursor = first.next.expect("a next page");
    let parsed =
        super::limits::LimitRunsCursor::parse(&cursor.to_text().expect("text")).expect("parse");
    let second = page(&fixture, &page_of_three(Some(parsed))).await;
    assert_eq!(second.runs.len(), 3);
    assert!(
        second
            .runs
            .iter()
            .all(|run| matches!(run.standing, MemberStanding::WaitsForPlace { .. })),
        "the second page holds the three waiters"
    );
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
        LimitKeyFilter::EveryKey,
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
        MemberStanding::WaitsForPlace { .. }
    ));
}

#[tokio::test]
async fn another_key_lists_nothing_and_an_unknown_limit_is_named() {
    let fixture = TaskSendFixture::new().await;
    four_sends(&fixture).await;
    let other_key = LimitRunsRequest::new(
        "wait_per_creating_run",
        LimitKeyFilter::CreatedByNoRun,
        None,
        10,
        None,
    )
    .expect("request");
    assert!(page(&fixture, &other_key).await.runs.is_empty());

    let unknown = LimitRunsRequest::new("no_such_limit", LimitKeyFilter::EveryKey, None, 10, None)
        .expect("request");
    let read = list_limit_runs(&fixture.core, StatementLog::Off, &unknown)
        .await
        .expect("read");
    assert!(matches!(read, LimitRunsRead::NoSuchLimit { name } if name == "no_such_limit"));
}

/// Sends one task of `wait_per_field_task` keyed by the canonical bytes
/// `field_bytes` of its `tenant` field.
async fn send_keyed(fixture: &TaskSendFixture, field_bytes: &[u8], tag: &str) -> Uuid {
    let mut item = TaskSendItem::new(
        "wait_per_field_task",
        fixture.period_14d_class,
        format!(r#"{{"tag":"{tag}"}}"#).into_bytes(),
    );
    item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
        "wait_per_field",
        "tenant",
        field_bytes,
    ));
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
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

fn keyed_request(limit: &str, value: LimitKeyValue) -> LimitRunsRequest {
    LimitRunsRequest::new(limit, LimitKeyFilter::InputValue(value), None, 10, None)
        .expect("a valid request")
}

/// The caller gives the key value only: the core reads the declared key
/// field of the limit and makes the digest, for a text and an integer key.
#[tokio::test]
async fn a_key_value_names_the_key_by_the_declared_field_of_the_limit() {
    let fixture = TaskSendFixture::new().await;
    let acme_one = send_keyed(&fixture, br#""acme""#, "a1").await;
    let acme_two = send_keyed(&fixture, br#""acme""#, "a2").await;
    send_keyed(&fixture, br#""globex""#, "g1").await;
    send_keyed(&fixture, b"42", "n1").await;

    let acme = page(
        &fixture,
        &keyed_request("wait_per_field", LimitKeyValue::Text("acme".to_owned())),
    )
    .await;
    let acme_ids: Vec<Uuid> = acme
        .runs
        .iter()
        .map(|run| match run.summary.subject {
            super::list_runs::RunSubject::TaskRun(id)
            | super::list_runs::RunSubject::WorkflowRun(id) => id,
        })
        .collect();
    assert_eq!(
        acme_ids,
        [acme_one, acme_two],
        "the holder, then the waiter"
    );

    let number = page(
        &fixture,
        &keyed_request("wait_per_field", LimitKeyValue::Int(42)),
    )
    .await;
    assert_eq!(number.runs.len(), 1, "the integer key 42");
    let absent = page(
        &fixture,
        &keyed_request("wait_per_field", LimitKeyValue::Text("initech".to_owned())),
    )
    .await;
    assert!(absent.runs.is_empty());
}

#[tokio::test]
async fn a_key_value_of_a_limit_without_a_key_field_or_of_no_limit_is_named() {
    let fixture = TaskSendFixture::new().await;
    let no_field = list_limit_runs(
        &fixture.core,
        StatementLog::Off,
        &keyed_request("wait_whole", LimitKeyValue::Int(1)),
    )
    .await
    .expect("read");
    assert!(matches!(no_field, LimitRunsRead::LimitHasNoKeyField { name } if name == "wait_whole"));
    let unknown = list_limit_runs(
        &fixture.core,
        StatementLog::Off,
        &keyed_request("no_such_limit", LimitKeyValue::Int(1)),
    )
    .await
    .expect("read");
    assert!(matches!(unknown, LimitRunsRead::NoSuchLimit { name } if name == "no_such_limit"));
}

/// One read of `limit` with `key`, as the caller names them.
async fn read_with_key(
    fixture: &TaskSendFixture,
    limit: &str,
    key: LimitKeyFilter,
) -> LimitRunsRead {
    let request = LimitRunsRequest::new(limit, key, None, 10, None).expect("a valid request");
    list_limit_runs(&fixture.core, StatementLog::Off, &request)
        .await
        .expect("read")
}

#[tokio::test]
async fn a_key_value_of_a_limit_keyed_by_the_creating_run_names_no_key_field() {
    let fixture = TaskSendFixture::new().await;
    for value in [
        LimitKeyValue::Text("acme".to_owned()),
        LimitKeyValue::Int(1),
    ] {
        let read = read_with_key(
            &fixture,
            "wait_per_creating_run",
            LimitKeyFilter::InputValue(value),
        )
        .await;
        assert!(
            matches!(read, LimitRunsRead::LimitHasNoKeyField { name } if name == "wait_per_creating_run")
        );
    }
}

#[tokio::test]
async fn a_creating_run_key_of_a_limit_of_another_scope_is_named() {
    let fixture = TaskSendFixture::new().await;
    for limit in ["wait_whole", "wait_per_field"] {
        for key in [
            LimitKeyFilter::CreatingRun(Uuid::from_u128(7)),
            LimitKeyFilter::CreatedByNoRun,
        ] {
            let read = read_with_key(&fixture, limit, key).await;
            assert!(
                matches!(read, LimitRunsRead::LimitNotKeyedByCreatingRun { ref name } if name == limit),
                "{limit}: {read:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_creating_run_key_of_a_limit_keyed_by_the_creating_run_reads_a_page() {
    let fixture = TaskSendFixture::new().await;
    for key in [
        LimitKeyFilter::CreatingRun(Uuid::from_u128(7)),
        LimitKeyFilter::CreatedByNoRun,
    ] {
        let read = read_with_key(&fixture, "wait_per_creating_run", key).await;
        assert!(matches!(read, LimitRunsRead::Page(page) if page.runs.is_empty()));
    }
}

#[tokio::test]
async fn every_key_reads_a_page_of_a_limit_of_each_scope() {
    let fixture = TaskSendFixture::new().await;
    for limit in ["wait_whole", "wait_per_field", "wait_per_creating_run"] {
        let read = read_with_key(&fixture, limit, LimitKeyFilter::EveryKey).await;
        assert!(matches!(read, LimitRunsRead::Page(_)), "{limit}: {read:?}");
    }
}

/// Role 1 holds a place and role 2 waits for one; any other role is a shape
/// error text, never a waiter.
#[test]
fn a_limit_member_role_other_than_holder_or_waiter_is_refused_and_never_a_waiter() {
    let taken_at = chrono::DateTime::UNIX_EPOCH;
    assert_eq!(
        member_standing_of(1, 7, Some(taken_at)),
        Ok(MemberStanding::HoldsPlace { place: 7, taken_at })
    );
    assert_eq!(
        member_standing_of(2, 9, None),
        Ok(MemberStanding::WaitsForPlace { arrival_seq: 9 })
    );
    for role in [0, 3, -1] {
        let refused =
            member_standing_of(role, 1, Some(taken_at)).expect_err("a role outside 1 and 2");
        assert!(refused.contains(&format!("role {role}")), "{refused}");
    }
    let no_time = member_standing_of(1, 7, None).expect_err("a holder with no time");
    assert!(no_time.contains("place 7"), "{no_time}");
}

#[test]
fn a_cursor_of_a_newer_version_is_not_a_malformed_cursor() {
    use perennial_core_model::catalog::InvalidCallCode;
    use perennial_core_model::core::id_texts::PageCursorText;

    let code_of = |version: u8| {
        let text = PageCursorText(vec![version, 1, 0, 0])
            .to_text()
            .expect("text");
        super::limits::LimitRunsCursor::parse(&text)
            .expect_err("no cursor of this version")
            .invalid_call_code()
    };
    assert_eq!(code_of(0), InvalidCallCode::TextFormMalformed);
    assert_eq!(code_of(2), InvalidCallCode::TextFromNewerFormat);
}
