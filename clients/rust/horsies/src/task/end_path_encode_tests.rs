//! The encode of a returned value in the end path: the latch, the selection
//! of the plain encode, the rules checked while writing, and the work count
//! and the stop check in each pass.
//!
//! The passes are driven with scripted steps (`EndPathSteps`): a test reads
//! the work that each pass added and ends the end path at a chosen count,
//! with no run, no clock and no sleep. The latch is driven with the test run
//! scopes of the core.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};

use horsies_core::core::task::{RawTaskResult, ResultBlocks, ResultOverBound};
use horsies_core::events::{AttemptNumber, MaxRetries};
use horsies_core::{
    CancelCause, EndPathStep, OutcomeCode, TaskResult, TestRunCancel, TestRunFacts,
};
use serde::{Deserialize, Serialize, Serializer};

use super::body::encode_output;
use super::end_path::plain_result;
use super::end_path::{
    async_end_path, blocking_end_path, decode_passes_on_this_thread, encode_first, encode_plain,
    encode_read_back_in_blocks, EncodePlainOutput, EncodeReadBackOutput, EndFailure, EndPath,
    EndPathSteps, OutputProbe, READ_BLOCK_BYTES,
};
use crate::TaskError;

/// Scripted steps: the work added so far, the calls, and the work at which a
/// stop comes.
struct ScriptedSteps {
    work: u64,
    calls: u64,
    stop_at: Option<u64>,
}

impl ScriptedSteps {
    fn counting() -> Self {
        Self {
            work: 0,
            calls: 0,
            stop_at: None,
        }
    }

    fn stopping_at(work: u64) -> Self {
        Self {
            stop_at: Some(work),
            ..Self::counting()
        }
    }
}

impl EndPathSteps for ScriptedSteps {
    fn step(&mut self, work: u64) -> EndPathStep {
        self.work += work;
        self.calls += 1;
        match self.stop_at {
            Some(limit) if self.work >= limit => EndPathStep::Stopped {
                cause: CancelCause::Operator,
            },
            Some(_) | None => EndPathStep::Continue,
        }
    }
}

fn serialization_code() -> horsies_core::TaskErrorCode {
    horsies_core::TaskErrorCode::from(horsies_core::OperationalCode::WorkerSerializationError)
}

/// The bytes of an encode, in one `Vec`.
fn bytes_of(encoded: Result<ResultBlocks, EndFailure>) -> Result<Vec<u8>, EndFailure> {
    encoded.map(ResultBlocks::into_vec)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Row {
    name: String,
    count: u32,
}

fn rows(count: usize) -> Vec<Row> {
    (0..count)
        .map(|index| Row {
            name: format!("row-{index}"),
            count: u32::try_from(index).unwrap_or(u32::MAX),
        })
        .collect()
}

fn decodes_during<T>(encode: impl FnOnce() -> T) -> (T, u64) {
    let before = decode_passes_on_this_thread();
    let output = encode();
    (output, decode_passes_on_this_thread() - before)
}

/// The decode passes that the encode of `$value` ran, through the selection
/// of the macros. A macro and not a function: the selection reads the type at
/// the call site, so a generic function would always take the read-back.
macro_rules! decodes_of_selected {
    ($value:expr) => {{
        let value = $value;
        let path = EndPath::without_run();
        let (_result, decodes) = decodes_during(|| (&OutputProbe::new(&value)).encode_end(path));
        decodes
    }};
}

mod selection {
    use super::*;

    /// Each plain type is encoded with no decode pass; a derived struct keeps
    /// it. (The traits are in scope as the macros bring them: the plain one
    /// wins for a plain type, the read-back one answers for any other.)
    #[test]
    fn a_plain_type_skips_the_decode_and_a_derived_struct_keeps_it() {
        assert_eq!(decodes_of_selected!(true), 0);
        assert_eq!(decodes_of_selected!(-7_i8), 0);
        assert_eq!(decodes_of_selected!(7_u64), 0);
        assert_eq!(decodes_of_selected!(1.5_f64), 0);
        assert_eq!(decodes_of_selected!(1.5_f32), 0);
        assert_eq!(decodes_of_selected!("text".to_owned()), 0);
        assert_eq!(decodes_of_selected!(()), 0);
        assert_eq!(decodes_of_selected!(Some(3_i32)), 0);
        assert_eq!(decodes_of_selected!(vec![Some(1_u8), None]), 0);
        assert_eq!(decodes_of_selected!(Box::new(5_i64)), 0);
        assert_eq!(
            decodes_of_selected!(BTreeMap::from([("a".to_owned(), vec![1_i64])])),
            0
        );
        assert_eq!(decodes_of_selected!(serde_json::json!({"a": [1, 2.5]})), 0);
        assert_eq!(
            decodes_of_selected!(rows(2)),
            1,
            "a Vec of a derived struct"
        );
        assert_eq!(
            decodes_of_selected!(rows(1)[0].clone()),
            1,
            "a derived struct"
        );
    }

    async fn plain_async(_input: Row) -> Result<Vec<i64>, TaskError<Infallible>> {
        Ok(vec![1, 2, 3])
    }

    async fn derived_async(input: Row) -> Result<Row, TaskError<Infallible>> {
        Ok(input)
    }

    #[allow(clippy::needless_pass_by_value)]
    fn plain_blocking(_input: Row) -> Result<Vec<i64>, TaskError<Infallible>> {
        Ok(vec![1, 2, 3])
    }

    #[allow(clippy::needless_pass_by_value)]
    fn derived_blocking(input: Row) -> Result<Row, TaskError<Infallible>> {
        Ok(input)
    }

    #[horsies::task("end_encode_plain_attribute")]
    async fn plain_attribute(a: i64) -> Result<Vec<i64>, TaskError<Infallible>> {
        Ok(vec![a])
    }

    #[horsies::task("end_encode_derived_attribute")]
    async fn derived_attribute(a: i64) -> Result<Row, TaskError<Infallible>> {
        Ok(Row {
            name: "x".to_owned(),
            count: u32::try_from(a).unwrap_or(0),
        })
    }

    #[horsies::blocking_task("end_encode_plain_blocking_attribute")]
    fn plain_blocking_attribute(a: i64) -> Result<Vec<i64>, TaskError<Infallible>> {
        Ok(vec![a])
    }

    #[horsies::blocking_task("end_encode_derived_blocking_attribute")]
    fn derived_blocking_attribute(a: i64) -> Result<Row, TaskError<Infallible>> {
        Ok(Row {
            name: "x".to_owned(),
            count: u32::try_from(a).unwrap_or(0),
        })
    }

    fn row_input() -> Vec<u8> {
        serde_json::to_vec(&rows(1)[0]).unwrap()
    }

    fn registered(
        name: &str,
        register: impl FnOnce(&mut crate::Horsies),
    ) -> horsies_core::RegisteredTask {
        let mut app = crate::Horsies::new(crate::AppConfig::from_database_url(
            "postgresql://localhost/horsies",
            crate::OutageTolerance::none(),
            crate::TEST_KEY_HORIZON,
        ))
        .expect("an app");
        register(&mut app);
        app.tasks().get(name).expect("the registered task").clone()
    }

    fn async_task(
        task: horsies_core::RegisteredTask,
    ) -> std::sync::Arc<dyn horsies_core::core::task::AsyncTaskFn> {
        match task {
            horsies_core::RegisteredTask::Async { task, .. } => task,
            horsies_core::RegisteredTask::Blocking { .. } => panic!("an async task was expected"),
        }
    }

    fn blocking_task(
        task: horsies_core::RegisteredTask,
    ) -> std::sync::Arc<dyn horsies_core::core::task::BlockingTaskFn> {
        match task {
            horsies_core::RegisteredTask::Blocking { task, .. } => task,
            horsies_core::RegisteredTask::Async { .. } => panic!("a blocking task was expected"),
        }
    }

    /// `async_task_fn!` and `blocking_task_fn!`: a plain output skips the
    /// decode, a derived output keeps it.
    #[tokio::test]
    async fn the_function_macros_select_by_the_output_type() {
        let input = row_input();
        let horsies_core::RegisteredTask::Async { task, .. } =
            crate::async_task_fn!(plain_async, Row)
        else {
            panic!("an async task was expected");
        };
        let (_result, decodes) = {
            let before = decode_passes_on_this_thread();
            let result = task.execute(&input).await;
            (result, decode_passes_on_this_thread() - before)
        };
        assert_eq!(decodes, 0);
        let horsies_core::RegisteredTask::Async { task, .. } =
            crate::async_task_fn!(derived_async, Row)
        else {
            panic!("an async task was expected");
        };
        let before = decode_passes_on_this_thread();
        let _result = task.execute(&input).await;
        assert_eq!(decode_passes_on_this_thread() - before, 1);

        let horsies_core::RegisteredTask::Blocking { task, .. } =
            crate::blocking_task_fn!(plain_blocking, Row)
        else {
            panic!("a blocking task was expected");
        };
        let (_result, decodes) = decodes_during(|| task.execute(&input));
        assert_eq!(decodes, 0);
        let horsies_core::RegisteredTask::Blocking { task, .. } =
            crate::blocking_task_fn!(derived_blocking, Row)
        else {
            panic!("a blocking task was expected");
        };
        let (_result, decodes) = decodes_during(|| task.execute(&input));
        assert_eq!(decodes, 1);
    }

    /// `#[horsies::task]` and `#[horsies::blocking_task]`: the same.
    #[tokio::test]
    async fn the_task_attributes_select_by_the_output_type() {
        let plain = async_task(registered("end_encode_plain_attribute", |app| {
            let _function = plain_attribute::register(app).expect("registers");
        }));
        let input = serde_json::to_vec(&plain_attribute::Input { a: 4 }).unwrap();
        let before = decode_passes_on_this_thread();
        match plain_result(plain.execute(&input).await) {
            TaskResult::Ok(bytes) => assert_eq!(bytes, b"[4]"),
            TaskResult::Err(error) => panic!("the task failed: {error}"),
        }
        assert_eq!(decode_passes_on_this_thread() - before, 0);

        let derived = async_task(registered("end_encode_derived_attribute", |app| {
            let _function = derived_attribute::register(app).expect("registers");
        }));
        let input = serde_json::to_vec(&derived_attribute::Input { a: 4 }).unwrap();
        let before = decode_passes_on_this_thread();
        let _result = derived.execute(&input).await;
        assert_eq!(decode_passes_on_this_thread() - before, 1);

        let plain = blocking_task(registered("end_encode_plain_blocking_attribute", |app| {
            let _function = plain_blocking_attribute::register(app).expect("registers");
        }));
        let input = serde_json::to_vec(&plain_blocking_attribute::Input { a: 4 }).unwrap();
        let (_result, decodes) = decodes_during(|| plain.execute(&input));
        assert_eq!(decodes, 0);

        let derived = blocking_task(registered("end_encode_derived_blocking_attribute", |app| {
            let _function = derived_blocking_attribute::register(app).expect("registers");
        }));
        let input = serde_json::to_vec(&derived_blocking_attribute::Input { a: 4 }).unwrap();
        let (_result, decodes) = decodes_during(|| derived.execute(&input));
        assert_eq!(decodes, 1);
    }

    /// A field that serde skips on write and does not default on read fails
    /// the read-back of a derived struct; a field that it reads and does not
    /// write fails it too. Neither type is plain, so the read-back decides.
    #[test]
    fn a_derived_struct_with_a_skipping_attribute_still_fails_the_read_back() {
        #[derive(Serialize, Deserialize)]
        #[allow(dead_code)]
        struct SkipsWriting {
            kept: u32,
            #[serde(skip_serializing)]
            hidden: u32,
        }

        #[derive(Serialize, Deserialize)]
        struct SkipsReading {
            kept: u32,
            #[serde(skip_deserializing)]
            dropped: u32,
        }

        for result in [
            encode_output(&SkipsWriting { kept: 1, hidden: 2 }),
            encode_output(&SkipsReading {
                kept: 1,
                dropped: 2,
            }),
        ] {
            match plain_result(result) {
                TaskResult::Ok(_) => panic!("a value that does not read back was encoded"),
                TaskResult::Err(error) => assert_eq!(error.error_code, serialization_code()),
            }
        }
    }
}

mod rules_while_writing {
    use super::*;

    fn plain_text<T: super::super::end_path::PlainOutput>(
        value: &T,
    ) -> Result<Vec<u8>, EndFailure> {
        bytes_of(encode_plain(
            value,
            &mut ScriptedSteps::counting(),
            ResultBlocks::new(),
        ))
    }

    #[test]
    fn an_engine_key_in_a_plain_map_is_refused() {
        let by_map = BTreeMap::from([("__h_task_result__".to_owned(), 1_i64)]);
        match plain_text(&by_map) {
            Err(EndFailure::Refused(text)) => assert!(text.contains("rule of a stored value")),
            other => panic!("an engine key was written: {other:?}"),
        }
        let nested = serde_json::json!([{ "a": { "__horsies_x": 1 } }]);
        assert!(matches!(plain_text(&nested), Err(EndFailure::Refused(_))));
    }

    #[test]
    fn a_value_nested_201_levels_is_refused_and_200_is_written() {
        let nested = |levels: usize| {
            let mut value = serde_json::json!([1]);
            for _ in 1..levels {
                value = serde_json::Value::Array(vec![value]);
            }
            value
        };
        let bound = horsies_core::core::codec::MAX_VALUE_JSON_DEPTH;
        assert!(plain_text(&nested(bound)).is_ok());
        match plain_text(&nested(bound + 1)) {
            Err(EndFailure::Refused(text)) => assert!(text.contains("nested deeper than 200")),
            other => panic!("a value past the depth bound was written: {other:?}"),
        }
    }

    /// The text of the plain encode is the text of the read-back encode.
    #[test]
    fn the_plain_text_is_the_read_back_text() {
        let value = vec![Some(1.5_f64), None, Some(1e16), Some(-0.0)];
        let plain = plain_text(&value).unwrap();
        let read_back =
            encode_read_back_in_blocks(&value, &mut ScriptedSteps::counting(), ResultBlocks::new())
                .unwrap()
                .into_vec();
        assert_eq!(plain, read_back);
        assert_eq!(plain, b"[1.5,null,1e+16,-0.0]");
    }
}

mod bound_and_work {
    use super::*;

    /// A `Serialize` that counts its elements, so that a test sees where the
    /// encode stopped.
    struct Counted<'a> {
        elements: u64,
        seen: &'a AtomicU64,
    }

    impl Serialize for Counted<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeSeq;
            let mut seq = serializer.serialize_seq(None)?;
            for _ in 0..self.elements {
                let _previous = self.seen.fetch_add(1, Ordering::Relaxed);
                seq.serialize_element(&1_u8)?;
            }
            seq.end()
        }
    }

    /// A result above the bound of its blocks ends the encode at the bound:
    /// the failure is `OverBound`, and the elements after the bound are
    /// never asked for.
    #[test]
    fn a_result_over_the_bound_stops_the_encode_early() {
        let seen = AtomicU64::new(0);
        let value = Counted {
            elements: 1_000_000,
            seen: &seen,
        };
        let mut steps = ScriptedSteps::counting();
        let outcome = encode_first(&value, &mut steps, ResultBlocks::with_bound(100));
        assert!(
            matches!(outcome, Err(EndFailure::OverBound(_))),
            "{outcome:?}"
        );
        // Each element is `1,`: two bytes.
        assert!(
            seen.load(Ordering::Relaxed) <= 100,
            "{}",
            seen.load(Ordering::Relaxed)
        );
        assert!(steps.work <= 100);
    }

    /// An encode of a value whose text passes the bound of its blocks (64
    /// items of `7,`, in blocks of 8 bytes) ends with the over-bound outcome
    /// of the result, with no error text and no task name: the core writes
    /// the error with its own bound.
    #[test]
    fn an_encode_ended_at_the_bound_is_the_over_bound_outcome() {
        let items = [7_u8; 64];
        let mut steps = ScriptedSteps::counting();
        let outcome = encode_first(&items[..], &mut steps, ResultBlocks::with_bound(8));
        let over: ResultOverBound = match outcome {
            Err(EndFailure::OverBound(over)) => over,
            other => panic!("expected the over-bound end of the encode, got {other:?}"),
        };
        let result = super::super::end_path::failure_result::<Vec<u8>>(EndFailure::OverBound(over));
        assert!(matches!(result, RawTaskResult::OverBound(ended) if ended == over));
    }

    /// A `Serialize` that computes and writes nothing adds no work: the
    /// parent sees a frozen end path.
    #[test]
    fn a_serialize_that_loops_without_writing_adds_no_work() {
        struct Spins;

        impl Serialize for Spins {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut accumulator = 0_u64;
                for index in 0..1_000_000_u64 {
                    accumulator = accumulator.wrapping_add(index);
                }
                serializer.serialize_u64(accumulator & 1)
            }
        }

        let mut steps = ScriptedSteps::counting();
        let text = encode_first(&Spins, &mut steps, ResultBlocks::new()).unwrap();
        // The work is the bytes written (one), not the million turns of the
        // loop before them.
        assert_eq!(steps.work, u64::try_from(text.len()).unwrap());
        assert_eq!(steps.calls, 1);
    }

    /// A `Serialize` that writes one byte per element: each write is a step,
    /// so the work grows by one per byte, and a stop at the 5th byte ends
    /// the encode at its next write.
    #[test]
    fn a_slow_serialize_adds_work_per_write_and_a_stop_ends_it_at_the_next_write() {
        let seen = AtomicU64::new(0);
        let value = Counted {
            elements: 1_000,
            seen: &seen,
        };
        let mut counting = ScriptedSteps::counting();
        let all = encode_first(&value, &mut counting, ResultBlocks::new()).unwrap();
        assert!(counting.calls >= u64::try_from(all.len()).unwrap() / 2);

        seen.store(0, Ordering::Relaxed);
        let mut stopping = ScriptedSteps::stopping_at(5);
        let outcome = bytes_of(encode_first(&value, &mut stopping, ResultBlocks::new()));
        assert_eq!(
            outcome,
            Err(EndFailure::Stopped {
                cause: CancelCause::Operator
            })
        );
        assert!(
            seen.load(Ordering::Relaxed) <= 5,
            "{}",
            seen.load(Ordering::Relaxed)
        );
    }

    /// The four passes of a derived struct each add the length of the text.
    #[test]
    fn each_pass_of_a_read_back_adds_the_length_of_the_text() {
        let value = rows(200_000);
        let mut steps = ScriptedSteps::counting();
        let text = encode_read_back_in_blocks(&value, &mut steps, ResultBlocks::new()).unwrap();
        let length = u64::try_from(text.len()).unwrap();
        // The encode, the rule check, the decode and the compare.
        assert_eq!(steps.work, 4 * length);
    }

    /// A stop in each of the four passes ends that pass at its next block,
    /// as `Stopped`, and the passes after it do not run.
    #[test]
    fn a_stop_in_each_pass_ends_the_pass_at_its_next_block() {
        // One string of 300 KiB: five blocks in a reader pass.
        let value = Row {
            name: "x".repeat(300 * 1024),
            count: 1,
        };
        let mut counting = ScriptedSteps::counting();
        let text = encode_read_back_in_blocks(&value, &mut counting, ResultBlocks::new()).unwrap();
        let length = u64::try_from(text.len()).unwrap();
        let block = u64::try_from(READ_BLOCK_BYTES).unwrap();
        for pass in 0..4_u64 {
            let stop_at = pass * length + 1;
            let mut steps = ScriptedSteps::stopping_at(stop_at);
            let before = decode_passes_on_this_thread();
            let outcome = bytes_of(encode_read_back_in_blocks(
                &value,
                &mut steps,
                ResultBlocks::new(),
            ));
            assert_eq!(
                outcome,
                Err(EndFailure::Stopped {
                    cause: CancelCause::Operator
                }),
                "pass {pass}"
            );
            // The pass that met the stop took at most one block more.
            assert!(
                steps.work <= stop_at + block,
                "pass {pass}: {} work",
                steps.work
            );
            let decodes = decode_passes_on_this_thread() - before;
            assert_eq!(decodes, u64::from(pass >= 2), "pass {pass}");
        }
    }
}

mod latch {
    use super::*;

    struct CountsEncodes<'a>(&'a AtomicU64);

    impl Serialize for CountsEncodes<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let _previous = self.0.fetch_add(1, Ordering::Relaxed);
            serializer.serialize_u8(1)
        }
    }

    impl<'de> Deserialize<'de> for CountsEncodes<'_> {
        fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
            Err(serde::de::Error::custom("never decoded in these tests"))
        }
    }

    static ENCODES: AtomicU64 = AtomicU64::new(0);

    fn facts(cancel: TestRunCancel) -> TestRunFacts {
        TestRunFacts::new(
            uuid::Uuid::from_u128(11),
            AttemptNumber::SMALLEST,
            MaxRetries::SMALLEST,
        )
        .with_cancel(cancel)
    }

    fn cancelled_code() -> horsies_core::TaskErrorCode {
        horsies_core::TaskErrorCode::from(OutcomeCode::TaskCancelled)
    }

    /// A stop that came before the return: no encode, in an async body and
    /// in a blocking body, for each cause.
    #[tokio::test]
    async fn a_run_that_was_stopped_first_encodes_nothing() {
        for cause in [CancelCause::Operator, CancelCause::ClaimLost] {
            let before = ENCODES.load(Ordering::Relaxed);
            let result = horsies_core::with_test_run_scope(
                facts(TestRunCancel::Requested { cause }),
                async {
                    async_end_path::<_, Infallible, _>(Ok(7_u8), |_value, path| {
                        let probe = CountsEncodes(&ENCODES);
                        (&OutputProbe::new(&probe)).encode_end(path)
                    })
                },
            )
            .await;
            match plain_result(result) {
                TaskResult::Err(error) => assert_eq!(error.error_code, cancelled_code()),
                TaskResult::Ok(_) => panic!("a stopped run encoded its result"),
            }
            assert_eq!(ENCODES.load(Ordering::Relaxed), before, "{cause:?}");

            let result = horsies_core::with_test_blocking_run_scope(
                facts(TestRunCancel::Requested { cause }),
                || {
                    blocking_end_path::<_, Infallible, _>(Ok(7_u8), |_value, path| {
                        let probe = CountsEncodes(&ENCODES);
                        (&OutputProbe::new(&probe)).encode_end(path)
                    })
                },
            );
            assert!(matches!(plain_result(result), TaskResult::Err(_)));
            assert_eq!(ENCODES.load(Ordering::Relaxed), before, "{cause:?}");
        }
    }

    /// A run that no stop reached keeps its result, in an async body and in a
    /// blocking body: the latch answers `Latched` and the encode runs.
    #[tokio::test]
    // The call has the form of the task macros, `(&OutputProbe::new(value))`,
    // so the encode is the one that the macros select.
    #[allow(clippy::needless_borrow)]
    async fn a_run_that_returned_first_keeps_its_result() {
        let result = horsies_core::with_test_run_scope(facts(TestRunCancel::NotRequested), async {
            async_end_path::<_, Infallible, _>(Ok(7_u8), |value, path| {
                (&OutputProbe::new(value)).encode_end(path)
            })
        })
        .await;
        assert!(matches!(plain_result(result), TaskResult::Ok(ref bytes) if bytes == b"7"));
        let result =
            horsies_core::with_test_blocking_run_scope(facts(TestRunCancel::NotRequested), || {
                blocking_end_path::<_, Infallible, _>(Ok(7_u8), |value, path| {
                    (&OutputProbe::new(value)).encode_end(path)
                })
            });
        assert!(matches!(plain_result(result), TaskResult::Ok(ref bytes) if bytes == b"7"));
    }

    /// A returned error is the stored error, whether the latch answered or
    /// not, and the latch is asked for it too.
    #[tokio::test]
    // The call has the form of the task macros, `(&OutputProbe::new(value))`,
    // so the encode is the one that the macros select.
    #[allow(clippy::needless_borrow)]
    async fn a_returned_error_is_stored_after_the_latch() {
        let result = horsies_core::with_test_run_scope(facts(TestRunCancel::NotRequested), async {
            async_end_path::<u8, Infallible, _>(
                Err(TaskError::built_in(
                    horsies_core::OperationalCode::TaskException,
                    "failed",
                )),
                |value, path| (&OutputProbe::new(value)).encode_end(path),
            )
        })
        .await;
        match plain_result(result) {
            TaskResult::Err(error) => assert_eq!(error.message.as_deref(), Some("failed")),
            TaskResult::Ok(_) => panic!("an error was encoded as a value"),
        }
    }
}

mod memory {
    use super::*;
    use crate::test_allocator::{
        held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
    };

    /// The slack of the bookkeeping that the encode keeps besides its text.
    const BOOKKEEPING_BYTES: isize = 64 * 1024;

    /// A plain 64 MiB string is written into result blocks: the peak and the
    /// bytes kept are the text and one block more than the value, not the
    /// doubling of one buffer. The value (`V`) is built before the reading.
    #[test]
    // The call has the form of the task macros, `(&OutputProbe::new(value))`,
    // so the encode is the one that the macros select.
    #[allow(clippy::needless_borrow)]
    fn a_64_mib_string_peaks_at_its_text_and_one_block() {
        const TEXT_BYTES: usize = 64 << 20;
        let value = "a".repeat(TEXT_BYTES);
        let text_bytes = isize::try_from(TEXT_BYTES + 2).unwrap();
        let before = held_bytes_of_this_thread();
        start_peak_of_this_thread();

        let result = (&OutputProbe::new(&value)).encode_end(EndPath::without_run());

        let peak = peak_bytes_of_this_thread() - before;
        let kept = held_bytes_of_this_thread() - before;
        let RawTaskResult::Ok(blocks) = result else {
            panic!("a 64 MiB string was not written: {result:?}");
        };
        assert_eq!(blocks.len(), TEXT_BYTES + 2);
        let block = isize::try_from(blocks.block(0).unwrap().len()).unwrap();
        assert!(blocks.block_count() > 1);
        assert!(
            peak <= text_bytes + block + BOOKKEEPING_BYTES,
            "the peak was {peak} bytes for a text of {text_bytes} bytes and blocks of {block} bytes"
        );
        assert!(
            kept <= text_bytes + block + BOOKKEEPING_BYTES,
            "{kept} bytes were kept for a text of {text_bytes} bytes and blocks of {block} bytes"
        );
    }
}
