//! The span of an attempt that the worker ended: one killed at its deadline,
//! and one lost with its child. The worker offers the facts of the span when
//! it has a handler child, from the claim, the placement and the end that it
//! read or that the coordinator decided, and offers nothing otherwise.

use std::time::Duration;

use chrono::Utc;
use tokio::time::Instant;

use super::serve::{offer_killed_span, offer_lost_span};
use crate::worker::executor::handler_child::{span_link, WorkerEndedSpans};
use crate::worker::executor::protocol::ProcessId;
use crate::worker::executor::slots::outcome::ReadEnd;
use crate::worker::executor::slots::scripted::claimed_task_for_tests;
use crate::worker::executor::slots::{ChildPlacement, ExitDecision, Placed, RetryPlacement};
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::task::ExecutionMode;

fn placed() -> ChildPlacement {
    ChildPlacement::Placed(Placed {
        child_pid: ProcessId::new(4242).unwrap(),
        child_execution: ExecutionMode::Isolated,
        at: Instant::now(),
        wall: Utc::now(),
    })
}

fn timed_out() -> ReadEnd {
    ReadEnd::Failed {
        seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
        exit_facts: None,
        error_code: BuiltInCode::TaskTimeout.as_str().to_owned(),
        error_message: Some("Task timed out after 100000 microseconds".to_owned()),
        error_data: None,
        retry_delay: Some(Duration::from_secs(1)),
        retry_placement: RetryPlacement::SameClass,
    }
}

fn to_handler_child() -> (
    WorkerEndedSpans,
    crate::worker::executor::handler_child::SpanQueue,
) {
    let (link, queue) = span_link();
    let spans = WorkerEndedSpans::ToHandlerChild {
        link,
        worker_id: BoundedText::new("worker-3".to_owned()).unwrap(),
    };
    (spans, queue)
}

#[test]
fn a_task_killed_at_its_deadline_gets_a_span_frame_with_the_code_of_its_attempt_row() {
    let (spans, queue) = to_handler_child();
    let task = claimed_task_for_tests(11, ExecutionMode::Isolated);

    offer_killed_span(&spans, &task, &placed(), &timed_out());

    let frames = queue.take_waiting();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].task_id, task.task_id);
    assert_eq!(frames[0].error_code, BuiltInCode::TaskTimeout);
    assert_eq!(frames[0].seat_end, SeatEndCode::TimeLimitAloneInOwnCode);
    assert_eq!(frames[0].child_execution, ExecutionMode::Isolated);
    assert_eq!(frames[0].worker_id.as_str(), "worker-3");
}

#[test]
fn a_worker_with_no_handler_child_offers_no_span_frame() {
    let task = claimed_task_for_tests(11, ExecutionMode::Isolated);
    let (_spans, queue) = to_handler_child();

    offer_killed_span(&WorkerEndedSpans::NoSpans, &task, &placed(), &timed_out());

    assert!(queue.take_waiting().is_empty());
}

#[test]
fn an_attempt_that_no_child_took_or_that_did_not_fail_offers_no_span_frame() {
    let (spans, queue) = to_handler_child();
    let task = claimed_task_for_tests(11, ExecutionMode::Isolated);

    offer_killed_span(&spans, &task, &ChildPlacement::NotPlaced, &timed_out());
    offer_killed_span(&spans, &task, &placed(), &ReadEnd::EndUnknown);

    assert!(queue.take_waiting().is_empty());
}

fn lost_with_its_child() -> ExitDecision {
    ExitDecision {
        seat_end: SeatEndCode::LostInReusedChildProcess,
        error_code: BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    }
}

#[test]
fn an_attempt_lost_with_its_child_gets_a_span_frame_with_the_end_that_the_coordinator_decided() {
    let (spans, queue) = to_handler_child();
    let task = claimed_task_for_tests(12, ExecutionMode::Isolated);

    offer_lost_span(&spans, &task, &placed(), lost_with_its_child());

    let frames = queue.take_waiting();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].task_id, task.task_id);
    assert_eq!(frames[0].seat_end, SeatEndCode::LostInReusedChildProcess);
    assert_eq!(
        frames[0].error_code,
        BuiltInCode::AttemptLostWhenReusedChildProcessDied
    );
    assert_eq!(frames[0].child_execution, ExecutionMode::Isolated);
}

#[test]
fn an_attempt_lost_with_its_child_offers_no_span_frame_without_a_handler_child_or_a_placement() {
    let (spans, queue) = to_handler_child();
    let task = claimed_task_for_tests(12, ExecutionMode::Isolated);

    offer_lost_span(
        &WorkerEndedSpans::NoSpans,
        &task,
        &placed(),
        lost_with_its_child(),
    );
    offer_lost_span(
        &spans,
        &task,
        &ChildPlacement::NotPlaced,
        lost_with_its_child(),
    );

    assert!(queue.take_waiting().is_empty());
}
