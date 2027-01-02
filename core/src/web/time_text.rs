//! The serialized form of the times, the durations and the run ids of the web
//! views.
//!
//! - An instant is pydantic's JSON text of an aware UTC `datetime`, which
//!   the Python monitoring web app wrote (`2026-11-17T13:59:14.500000Z`).
//!   chrono's own serde form writes a whole millisecond with 3 digits
//!   (`.500Z`). The read is chrono's: any count of fraction digits.
//! - A duration is a JSON number of seconds, exact to the microsecond
//!   (`2.310417`, `30.0`, `-1.5`). chrono's own serde form of a `TimeDelta`
//!   is the pair `[seconds, nanoseconds]`.

use std::fmt::Write as _;

use chrono::{DateTime, Datelike, TimeDelta, Timelike, Utc};
use serde::{Serialize, Serializer};
use uuid::Uuid;

use perennial_core_model::core::id_texts::TextFormKind;
use perennial_core_model::core::id_texts::{write_run_id_text, RUN_ID_TEXT_LEN};

/// Fixed-capacity ASCII buffer on the stack for zero-allocation serde formatting.
struct StackAscii<const N: usize> {
    buf: [u8; N],
    len: usize,
}

impl<const N: usize> StackAscii<N> {
    fn new() -> Self {
        Self {
            buf: [0u8; N],
            len: 0,
        }
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.buf[..self.len]).expect("the buffer holds only whole texts")
    }
}

impl<const N: usize> std::fmt::Write for StackAscii<N> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let bytes = s.as_bytes();
        let end = self.len + bytes.len();
        if end > N {
            return Err(std::fmt::Error);
        }
        self.buf[self.len..end].copy_from_slice(bytes);
        self.len = end;
        Ok(())
    }
}

struct StackRunId {
    kind: TextFormKind,
    id: Uuid,
}

impl Serialize for StackRunId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut buf = [0u8; RUN_ID_TEXT_LEN];
        serializer.serialize_str(write_run_id_text(self.kind, self.id, &mut buf))
    }
}

/// The API text form of a task run id (`tr_...`), as a JSON string.
pub(crate) fn task_run<S: Serializer>(id: &Uuid, serializer: S) -> Result<S::Ok, S::Error> {
    let mut buf = [0u8; RUN_ID_TEXT_LEN];
    serializer.serialize_str(write_run_id_text(TextFormKind::TaskRunId, *id, &mut buf))
}

/// The API text form of an optional task run id: `null` or `tr_...`.
pub(crate) fn optional_task_run<S: Serializer>(
    id: &Option<Uuid>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match id {
        Some(id) => serializer.serialize_some(&StackRunId {
            kind: TextFormKind::TaskRunId,
            id: *id,
        }),
        None => serializer.serialize_none(),
    }
}

/// The API text form of a workflow run id (`wr_...`), as a JSON string.
pub(crate) fn workflow_run<S: Serializer>(id: &Uuid, serializer: S) -> Result<S::Ok, S::Error> {
    let mut buf = [0u8; RUN_ID_TEXT_LEN];
    serializer.serialize_str(write_run_id_text(
        TextFormKind::WorkflowRunId,
        *id,
        &mut buf,
    ))
}

/// The API text form of an optional workflow run id: `null` or `wr_...`.
pub(crate) fn optional_workflow_run<S: Serializer>(
    id: &Option<Uuid>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match id {
        Some(id) => serializer.serialize_some(&StackRunId {
            kind: TextFormKind::WorkflowRunId,
            id: *id,
        }),
        None => serializer.serialize_none(),
    }
}

/// A run id that serializes to its API text form, by the kind of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunIdView {
    Task(Uuid),
    Workflow(Uuid),
}

impl Serialize for RunIdView {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Task(id) => task_run(id, serializer),
            Self::Workflow(id) => workflow_run(id, serializer),
        }
    }
}

/// The API text form of a task run id. Reads no state. Pure.
pub(crate) fn task_run_text(
    id: Uuid,
) -> Result<String, perennial_core_model::core::id_texts::TextFormError> {
    perennial_core_model::core::id_texts::TaskRunIdText(id).to_text()
}

/// The API text form of a workflow run id. Reads no state. Pure.
pub(crate) fn workflow_run_text(
    id: Uuid,
) -> Result<String, perennial_core_model::core::id_texts::TextFormError> {
    perennial_core_model::core::id_texts::WorkflowRunIdText(id).to_text()
}

/// Microseconds in one second.
const MICROSECONDS_PER_SECOND: i32 = 1_000_000;

/// Serialize `time` as pydantic writes it without allocating a `String`.
pub(crate) fn utc<S: Serializer>(time: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error> {
    let mut buf = StackAscii::<32>::new();
    let micros = time.timestamp_subsec_micros();
    if micros == 0 {
        let _written = write!(
            buf,
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            time.year(),
            time.month(),
            time.day(),
            time.hour(),
            time.minute(),
            time.second(),
        );
    } else {
        let _written = write!(
            buf,
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
            time.year(),
            time.month(),
            time.day(),
            time.hour(),
            time.minute(),
            time.second(),
            micros,
        );
    }
    serializer.serialize_str(buf.as_str())
}

/// Serialize a time that may be absent: none, or the time as [`utc`]
/// writes it.
pub(crate) fn optional_utc<S: Serializer>(
    time: &Option<DateTime<Utc>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match time {
        Some(time) => serializer.serialize_some(&PydanticTime(*time)),
        None => serializer.serialize_none(),
    }
}

/// Serialize each time as [`utc`] writes it.
pub(crate) fn utc_list<S: Serializer>(
    times: &[DateTime<Utc>],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(times.iter().map(|time| PydanticTime(*time)))
}

/// A time that serializes as [`utc`] writes it.
struct PydanticTime(DateTime<Utc>);

impl Serialize for PydanticTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        utc(&self.0, serializer)
    }
}

#[cfg(test)]
/// Serialize `duration` as a JSON number of seconds, as [`seconds_number`]
/// gives it.
pub(crate) fn seconds<S: Serializer>(
    duration: &TimeDelta,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_f64(seconds_number(*duration))
}

/// The serde `with` module of a duration that may be absent: `null`, or a
/// JSON number of seconds.
pub(crate) mod optional_seconds {
    use chrono::TimeDelta;
    use serde::Serializer;

    use super::seconds_number;

    /// Serialize `duration`: none, or its seconds as [`seconds_number`]
    /// gives them.
    pub(in crate::web) fn serialize<S: Serializer>(
        duration: &Option<TimeDelta>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match duration {
            Some(duration) => serializer.serialize_some(&seconds_number(*duration)),
            None => serializer.serialize_none(),
        }
    }
}

/// The seconds of `duration` as a JSON number: the whole microseconds of
/// `duration` divided by 10^6, rounded once to the nearest `f64`. The value
/// is exact to the microsecond up to 2^53 microseconds (about 285 years),
/// so its JSON text has at most 6 fraction digits. A part finer than a
/// microsecond, which only a host clock read carries, is dropped toward
/// zero. The sign stays.
fn seconds_number(duration: TimeDelta) -> f64 {
    let microseconds = i128::from(duration.num_seconds()) * i128::from(MICROSECONDS_PER_SECOND)
        + i128::from(duration.subsec_micros());
    microseconds as f64 / f64::from(MICROSECONDS_PER_SECOND)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[derive(Serialize)]
    struct Times {
        #[serde(serialize_with = "utc")]
        at: DateTime<Utc>,
        #[serde(serialize_with = "optional_utc")]
        maybe: Option<DateTime<Utc>>,
    }

    fn half_second() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 17, 13, 59, 14)
            .single()
            .expect("a valid time")
            + chrono::Duration::milliseconds(500)
    }

    #[test]
    fn a_time_is_written_with_six_fraction_digits() {
        let times = Times {
            at: half_second(),
            maybe: Some(half_second()),
        };

        assert_eq!(
            serde_json::to_string(&times).expect("serialize"),
            r#"{"at":"2026-11-17T13:59:14.500000Z","maybe":"2026-11-17T13:59:14.500000Z"}"#
        );
    }

    #[test]
    fn an_absent_time_is_null() {
        let times = Times {
            at: half_second(),
            maybe: None,
        };

        assert_eq!(
            serde_json::to_string(&times).expect("serialize"),
            r#"{"at":"2026-11-17T13:59:14.500000Z","maybe":null}"#
        );
    }

    #[derive(Serialize)]
    struct Waited {
        #[serde(serialize_with = "seconds")]
        wait: TimeDelta,
    }

    #[derive(Debug, PartialEq, Serialize)]
    struct Measured {
        #[serde(with = "optional_seconds")]
        span: Option<TimeDelta>,
    }

    /// The JSON text of a [`Measured`] with `span`.
    fn written(span: Option<TimeDelta>) -> String {
        serde_json::to_string(&Measured { span }).expect("serialize")
    }

    /// 100 years and one microsecond.
    fn century_and_a_microsecond() -> TimeDelta {
        TimeDelta::days(36_525) + TimeDelta::microseconds(1)
    }

    #[test]
    fn a_duration_is_written_as_seconds_with_its_microseconds() {
        let duration = TimeDelta::microseconds(2_310_417);

        assert_eq!(
            serde_json::to_string(&Waited { wait: duration }).expect("serialize"),
            r#"{"wait":2.310417}"#
        );
        assert_eq!(written(Some(duration)), r#"{"span":2.310417}"#);
        assert_eq!(
            written(Some(century_and_a_microsecond())),
            r#"{"span":3155760000.000001}"#
        );
    }

    #[test]
    fn a_whole_duration_is_written_as_a_float() {
        assert_eq!(written(Some(TimeDelta::seconds(30))), r#"{"span":30.0}"#);
    }

    #[test]
    fn a_negative_duration_keeps_its_sign() {
        assert_eq!(
            written(Some(TimeDelta::milliseconds(-1_500))),
            r#"{"span":-1.5}"#
        );
    }

    /// Only a host clock read carries nanoseconds; the JSON keeps the whole
    /// microseconds, toward zero.
    #[test]
    fn a_part_finer_than_a_microsecond_is_dropped_toward_zero() {
        assert_eq!(
            written(Some(TimeDelta::nanoseconds(1_000_000_999))),
            r#"{"span":1.0}"#
        );
        assert_eq!(
            written(Some(TimeDelta::nanoseconds(-1_000_000_999))),
            r#"{"span":-1.0}"#
        );
    }

    #[test]
    fn an_absent_duration_is_null() {
        assert_eq!(written(None), r#"{"span":null}"#);
    }

    #[test]
    fn utc_and_run_id_serialize_with_zero_heap_allocs() {
        #[derive(Serialize)]
        struct Row {
            #[serde(serialize_with = "task_run")]
            task: Uuid,
            #[serde(serialize_with = "workflow_run")]
            workflow: Uuid,
            #[serde(serialize_with = "utc")]
            at: DateTime<Utc>,
            #[serde(serialize_with = "optional_utc")]
            whole: Option<DateTime<Utc>>,
        }
        let whole = Utc
            .with_ymd_and_hms(2026, 11, 17, 13, 59, 14)
            .single()
            .expect("valid time");
        let id_a = Uuid::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
        let id_b = Uuid::from_u128(0xfedc_ba98_7654_3210_0123_4567_89ab_cdef);

        // Verify exact byte-for-byte parity with canonical text_forms and pydantic_json_utc.
        let mut stack_buf = [0u8; RUN_ID_TEXT_LEN];
        assert_eq!(
            write_run_id_text(TextFormKind::TaskRunId, id_a, &mut stack_buf),
            task_run_text(id_a).expect("task id text"),
        );
        assert_eq!(
            write_run_id_text(TextFormKind::WorkflowRunId, id_b, &mut stack_buf),
            workflow_run_text(id_b).expect("workflow id text"),
        );

        let rows: Vec<Row> = (0..1000)
            .map(|_| Row {
                task: id_a,
                workflow: id_b,
                at: half_second(),
                whole: Some(whole),
            })
            .collect();
        let mut out = Vec::with_capacity(256 * 1024);
        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        serde_json::to_writer(&mut out, &rows).expect("serialize");
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(
            after - before,
            0,
            "serializing 1,000 rows of timestamps + run IDs allocated {} heap blocks (expected 0)",
            after - before
        );
        let text = std::str::from_utf8(&out).expect("utf8");
        assert!(text.contains(r#""whole":"2026-11-17T13:59:14Z""#));
        assert!(text.contains(r#""at":"2026-11-17T13:59:14.500000Z""#));
    }
}
