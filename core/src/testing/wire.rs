//! The wire form of the test runtime operations that a binding calls:
//! `clock_advance`, `clock_now`, `crash_at`, `lose_next_reply`,
//! `lose_reply_until_give_up`, `step`,
//! `run_until_idle` and `lose_worker`.
//!
//! The form is the one of the client operations: JSON metadata
//! `{"op": "<name>", "args": {...}}` and the reply of
//! [`WireReply`](perennial_core_operations::operations::wire::WireReply). `with_body` and `close`
//! take a host stand-in and consume the runtime, so a binding calls them
//! natively. `create` is native too: it takes the code of the host.
//!
//! Answers (the `answer` member):
//! - `clock_advance`, `clock_now`: the new time, as microseconds since the
//!   Unix epoch;
//! - `step`: whether a step ran (a boolean);
//! - `run_until_idle`: the step count (an integer);
//! - `crash_at`, `lose_next_reply`, `lose_reply_until_give_up`, `lose_worker`: `null`.
//!
//! A request member outside its bound is a defect of the client library
//! (`CallShapeRefused`), except `by` of `clock_advance`, whose zero is the
//! refusal `InvalidCall`. `max_items` is 1 to 1,000,000 and `by` is a whole
//! number of microseconds from 0.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use crate::test_runtime::{CrashPoint, TestRuntime, RUN_UNTIL_IDLE_ITEMS_MAXIMUM};
use crate::testing::refusal::{
    clock_refusal, lose_worker_refusal, run_until_idle_refusal, step_refusal,
};
use perennial_core_model::catalog::CodeEnum;
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_model::refusal::Refusal;
use perennial_core_model::wire::read::ShapeRefused;
use perennial_core_operations::operations::wire::run::{parse_meta, raise_shape, reply_of};
use perennial_core_operations::operations::wire::{
    ReadFailure, Reader, ShapeCause, ValueArea, WireAnswer, WireCall, WireReply,
};
use perennial_core_operations::operations::CallName;

/// The most bytes of the metadata of a legal call of a test runtime
/// operation. The widest is `lose_next_reply` with the longest call name; a
/// test states the sum.
pub const TEST_WIRE_META_MAXIMUM: usize = 256;

/// The operations of the test runtime wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestOperation {
    ClockAdvance,
    ClockNow,
    CrashAt,
    LoseNextReply,
    LoseReplyUntilGiveUp,
    Step,
    RunUntilIdle,
    LoseWorker,
}

impl TestOperation {
    /// Every operation, in the order of the v9 test runtime.
    pub const ALL: [TestOperation; 8] = [
        TestOperation::ClockAdvance,
        TestOperation::ClockNow,
        TestOperation::CrashAt,
        TestOperation::LoseNextReply,
        TestOperation::LoseReplyUntilGiveUp,
        TestOperation::Step,
        TestOperation::RunUntilIdle,
        TestOperation::LoseWorker,
    ];

    /// The `op` member of the metadata of the operation. Pure.
    pub const fn name(self) -> &'static str {
        match self {
            TestOperation::ClockAdvance => "clock_advance",
            TestOperation::ClockNow => "clock_now",
            TestOperation::CrashAt => "crash_at",
            TestOperation::LoseNextReply => "lose_next_reply",
            TestOperation::LoseReplyUntilGiveUp => "lose_reply_until_give_up",
            TestOperation::Step => "step",
            TestOperation::RunUntilIdle => "run_until_idle",
            TestOperation::LoseWorker => "lose_worker",
        }
    }

    /// The operation of the wire name `text`. Pure.
    pub fn of_name(text: &str) -> Option<TestOperation> {
        TestOperation::ALL
            .iter()
            .copied()
            .find(|operation| operation.name() == text)
    }
}

/// The call name of the text `text`. Pure.
fn call_of_text(text: &str) -> Option<CallName> {
    <CallName as CodeEnum>::VARIANTS
        .iter()
        .copied()
        .find(|call| call.wire_value() == text)
}

/// The failure of a read of the arguments of `call`: a shape failure is a
/// defect of the client library.
fn raise_read(failure: ReadFailure) -> ! {
    match failure {
        ReadFailure::Shape(shape) => raise_shape(Some(CallName::TestRuntime), &shape),
        ReadFailure::Value(_refused) => raise_shape(
            Some(CallName::TestRuntime),
            &ShapeRefused {
                path: "args".to_owned(),
                cause: ShapeCause::IntegerOutsideWireRange,
            },
        ),
    }
}

fn read_or_raise<T>(read: Result<T, ReadFailure>) -> T {
    match read {
        Ok(value) => value,
        Err(failure) => raise_read(failure),
    }
}

/// The text member `member` of `args`.
fn text_of<'a>(args: &Reader<'a>, member: &str) -> &'a str {
    read_or_raise(args.member(member).and_then(|reader| reader.text()))
}

/// The integer member `member` of `args`, in `low..=high`.
fn integer_of(args: &Reader<'_>, member: &str, low: i64, high: i64) -> i64 {
    let reader = read_or_raise(args.member(member));
    let value = read_or_raise(reader.integer());
    match (low..=high).contains(&value) {
        true => value,
        false => raise_read(reader.shape(ShapeCause::IntegerOutsideWireRange)),
    }
}

/// The answer that holds `json` and no value bytes.
fn answered(json: Value) -> WireAnswer {
    WireAnswer {
        json,
        values: Vec::new(),
    }
}

/// The time as microseconds since the Unix epoch.
fn epoch_micros(time: DateTime<Utc>) -> Value {
    json!(time.timestamp_micros())
}

impl TestRuntime {
    /// Runs one call of a test runtime operation from its wire form. A
    /// refusal is a [`WireReply::Refused`]. A defect panics with a
    /// [`PerennialDefect`](perennial_core_model::refusal::PerennialDefect) payload.
    pub fn run_wire(&self, call: WireCall) -> EntryFuture<'_, WireReply> {
        Box::pin(self.reply_of_test_call(call))
    }

    /// The body of [`Self::run_wire`].
    async fn reply_of_test_call(&self, call: WireCall) -> WireReply {
        let meta = parse_meta(&call.meta, TEST_WIRE_META_MAXIMUM);
        let (op, args) = meta.op_and_args();
        let Some(operation) = TestOperation::of_name(op) else {
            raise_shape(
                None,
                &ShapeRefused {
                    path: "meta.op".to_owned(),
                    cause: ShapeCause::VariantUnknown,
                },
            )
        };
        let area = ValueArea::new(&call.values);
        let reader = Reader::root(args, area);
        let result = Box::pin(self.run_operation(operation, &reader)).await;
        reply_of(result, self.app().family())
    }

    async fn run_operation(
        &self,
        operation: TestOperation,
        args: &Reader<'_>,
    ) -> Result<WireAnswer, Refusal> {
        match operation {
            TestOperation::ClockAdvance => {
                read_or_raise(args.only_members(&["by"]));
                let micros = integer_of(args, "by", 0, i64::MAX);
                let by = Duration::from_micros(u64::try_from(micros).unwrap_or(0));
                let moved = self.clock().advance(by).await.map_err(clock_refusal)?;
                Ok(answered(epoch_micros(moved)))
            }
            TestOperation::ClockNow => {
                read_or_raise(args.only_members(&[]));
                let now = self.clock().now().await.map_err(clock_refusal)?;
                Ok(answered(epoch_micros(now)))
            }
            TestOperation::CrashAt => {
                read_or_raise(args.only_members(&["point"]));
                let text = text_of(args, "point");
                let Some(point) = CrashPoint::of_wire_text(text) else {
                    raise_read(
                        read_or_raise(args.member("point")).shape(ShapeCause::VariantUnknown),
                    )
                };
                self.crash_at(point);
                Ok(answered(Value::Null))
            }
            TestOperation::LoseNextReply => {
                read_or_raise(args.only_members(&["call"]));
                let text = text_of(args, "call");
                let Some(call) = call_of_text(text) else {
                    raise_read(read_or_raise(args.member("call")).shape(ShapeCause::VariantUnknown))
                };
                self.lose_next_reply(call);
                Ok(answered(Value::Null))
            }
            TestOperation::LoseReplyUntilGiveUp => {
                read_or_raise(args.only_members(&["call"]));
                let text = text_of(args, "call");
                let Some(call) = call_of_text(text) else {
                    raise_read(read_or_raise(args.member("call")).shape(ShapeCause::VariantUnknown))
                };
                self.lose_reply_until_give_up(call);
                Ok(answered(Value::Null))
            }
            TestOperation::Step => {
                read_or_raise(args.only_members(&[]));
                let ran = Box::pin(self.step()).await.map_err(step_refusal)?;
                Ok(answered(json!(ran)))
            }
            TestOperation::RunUntilIdle => {
                read_or_raise(args.only_members(&["max_items"]));
                let max_items = integer_of(
                    args,
                    "max_items",
                    1,
                    i64::from(RUN_UNTIL_IDLE_ITEMS_MAXIMUM),
                );
                let steps = Box::pin(self.run_until_idle(u32::try_from(max_items).unwrap_or(1)))
                    .await
                    .map_err(run_until_idle_refusal)?;
                Ok(answered(json!(steps)))
            }
            TestOperation::LoseWorker => {
                read_or_raise(args.only_members(&[]));
                Box::pin(self.lose_worker())
                    .await
                    .map_err(lose_worker_refusal)?;
                Ok(answered(Value::Null))
            }
        }
    }
}
