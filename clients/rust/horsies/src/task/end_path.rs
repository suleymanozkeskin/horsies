//! The end path of a task body in a Rust child: what horsies does with the
//! value that a body returned, before the child writes it to the parent.
//!
//! Three things belong to it.
//!
//! - The latch. The body returns, and one atomic step
//!   (`horsies_core::enter_end_path`) decides between the return and a stop
//!   that came first. After `AlreadyStopped` nothing is encoded: the run
//!   takes the path of that stop, and the value is dropped. After `Latched`
//!   the deadline no longer applies to the run; an operator cancel or a lost
//!   claim still ends the end path, at its next write or read.
//! - The encode of the value, in one of two forms, chosen at compile time by
//!   the type of the value ([`PlainOutput`], [`EncodePlainOutput`],
//!   [`EncodeReadBackOutput`]):
//!   - a plain type is written once, and the rules of a stored value are
//!     checked while it is written;
//!   - any other type is written, checked by a reader over the written
//!     bytes, decoded as its own type by a second reader, and written again
//!     into a writer that compares each byte with the first text.
//! - The work count and the stop check. Each write and each read of a pass
//!   adds its bytes to the work of the run and reads its stop
//!   ([`EndPathSteps`]). A pass that handles bytes is work: the parent keeps
//!   the run while the count grows. A pass that handles none (a `Serialize`
//!   implementation that computes without writing) is not.

use std::collections::BTreeMap;
use std::io::{self, BufReader, Read, Write};

use horsies_core::core::codec::{
    check_json_reader_with, to_json_writer_strict, to_json_writer_user_value, ReaderCheckError,
    TextRule, UserValueEncodeError,
};
use horsies_core::core::task::{RawTaskResult, ResultBlocks, ResultOverBound};
use horsies_core::{CancelCause, EndPathEntry, EndPathRefused, EndPathStep, OutcomeCode};
use serde::de::DeserializeOwned;
use serde::Serialize;

use super::body::{
    decode_with, serialization_error, value_free_encode_text, DecodeFailure, StoredTaskError,
};
use super::custom_code::CustomErrorCode;
use super::error::TaskError;

/// The most bytes that one read of a reader pass takes: one block. A pass
/// adds its work and reads its stop once per block.
pub(crate) const READ_BLOCK_BYTES: usize = 64 * 1024;

/// Whether the end path of a value runs in a run of a child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndPathRun {
    /// The body of a run in a child: the latch answered `Latched`.
    InRun,
    /// A direct call, in a test or in a program that is no child: no run to
    /// count the work in and no stop to read.
    NoRun,
}

/// The state of an end path that the macros hand to the encode of the value.
/// Not API.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct EndPath {
    run: EndPathRun,
}

impl EndPath {
    /// The end path of a direct call: no run, no stop.
    pub(crate) const fn without_run() -> Self {
        Self {
            run: EndPathRun::NoRun,
        }
    }
}

/// What the latch answered for the body that returned.
enum Latch {
    /// The end path runs.
    Latched(EndPath),
    /// A stop or the deadline came first, with this cause: the end path does
    /// not run.
    Stopped(CancelCause),
}

/// Ask the latch of the current run. A caller that is in no run (a direct
/// call) is not latched by anything: its end path runs with no count and no
/// stop.
fn latch() -> Latch {
    match horsies_core::enter_end_path() {
        Ok(EndPathEntry::Latched) => Latch::Latched(EndPath {
            run: EndPathRun::InRun,
        }),
        Ok(EndPathEntry::AlreadyStopped { cause }) => Latch::Stopped(cause),
        Err(EndPathRefused::NotInARun) => Latch::Latched(EndPath::without_run()),
    }
}

/// The stored value of what an async task body returned, as the end path of
/// the run: the latch, then `encode` of the returned value (the form that its
/// type selects, [`EncodePlainOutput`] or [`EncodeReadBackOutput`]) or the
/// stored form of the returned error. The end path runs off the runtime
/// worker and outside the poll watch (`horsies_core::in_end_path`): the other
/// runs, timers and deadlines of the child do not wait for it, and a large
/// result is no `loop_blocked`. On a current-thread runtime (a test) it runs
/// in place.
///
/// When the latch answers `AlreadyStopped`, nothing is encoded and the
/// result is an error that names the stop; the run takes the path of the stop
/// and drops it.
///
/// Effects: the work and the stop of the run, for the length of `encode`.
#[doc(hidden)]
pub fn async_end_path<T, E, F>(returned: Result<T, TaskError<E>>, encode: F) -> RawTaskResult
where
    E: CustomErrorCode,
    F: FnOnce(&T, EndPath) -> RawTaskResult,
{
    match latch() {
        Latch::Stopped(cause) => stopped_result(cause),
        Latch::Latched(path) => horsies_core::in_end_path(|| end_result(returned, path, encode)),
    }
}

/// The stored value of what a blocking task body returned, as the end path
/// of the run ([`async_end_path`]). A blocking body runs on a thread of its
/// own, which no other run waits for, so the encode runs there: no
/// `block_in_place`, and no poll to mark.
#[doc(hidden)]
pub fn blocking_end_path<T, E, F>(returned: Result<T, TaskError<E>>, encode: F) -> RawTaskResult
where
    E: CustomErrorCode,
    F: FnOnce(&T, EndPath) -> RawTaskResult,
{
    match latch() {
        Latch::Stopped(cause) => stopped_result(cause),
        Latch::Latched(path) => end_result(returned, path, encode),
    }
}

/// The result of a returned value: `encode` of an ok value, the stored form
/// of an error. Pure apart from `encode`.
pub(super) fn end_result<T, E, F>(
    returned: Result<T, TaskError<E>>,
    path: EndPath,
    encode: F,
) -> RawTaskResult
where
    E: CustomErrorCode,
    F: FnOnce(&T, EndPath) -> RawTaskResult,
{
    match returned {
        Ok(value) => encode(&value, path),
        Err(error) => RawTaskResult::Err(error.into_stored()),
    }
}

/// The result of an end path that did not run, or that a stop ended. The run
/// takes the path of the stop and drops it; its code and message only say
/// why the value was not encoded.
fn stopped_result(cause: CancelCause) -> RawTaskResult {
    let (code, message) = match cause {
        CancelCause::Deadline => (
            OutcomeCode::TaskTimeout,
            "the deadline of the run came before its body returned; the result was not encoded",
        ),
        CancelCause::Operator => (
            OutcomeCode::TaskCancelled,
            "an operator cancelled the run; the result was not encoded",
        ),
        CancelCause::ClaimLost => (
            OutcomeCode::TaskCancelled,
            "the claim of the run was lost; the result was not encoded",
        ),
    };
    RawTaskResult::Err(StoredTaskError::built_in(code, message))
}

/// Adds the work of the passes of one end path to its run and reads its
/// stop. A pass calls it once per write of the encode and once per block of
/// a read.
pub(crate) trait EndPathSteps {
    /// Add `work` bytes to the work of the run, then read its stop.
    fn step(&mut self, work: u64) -> EndPathStep;
}

/// The steps of the body of a run in a child: the work and the stop of the
/// run.
struct RunSteps;

impl EndPathSteps for RunSteps {
    fn step(&mut self, work: u64) -> EndPathStep {
        match horsies_core::end_path_step(work) {
            Ok(step) => step,
            // The latch of this run answered `Latched` on this thread or in
            // this task: the run is there for every step after it.
            Err(EndPathRefused::NotInARun) => {
                unreachable!("an end path that the latch of its run admitted lost its run")
            }
        }
    }
}

/// The steps of a direct call: no run, no stop.
pub(crate) struct NoRunSteps;

impl EndPathSteps for NoRunSteps {
    fn step(&mut self, _work: u64) -> EndPathStep {
        EndPathStep::Continue
    }
}

/// Run `encode` with the steps of `path`.
fn with_steps<R>(path: EndPath, encode: impl FnOnce(&mut dyn EndPathSteps) -> R) -> R {
    match path.run {
        EndPathRun::InRun => encode(&mut RunSteps),
        EndPathRun::NoRun => encode(&mut NoRunSteps),
    }
}

/// Why the encode of a returned value gave no bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EndFailure {
    /// The value does not encode, breaks a rule of a stored value, or does
    /// not read back as its type. The text names no value.
    Refused(String),
    /// The text of the value passed the bound of its blocks. The encode
    /// stopped there; the size of the whole value is not known. The core
    /// writes the error of the run from the outcome.
    OverBound(ResultOverBound),
    /// An operator cancel or a lost claim ended the end path.
    Stopped { cause: CancelCause },
}

/// The result of a failed encode of a value of type `T`.
pub(crate) fn failure_result<T>(failure: EndFailure) -> RawTaskResult {
    match failure {
        EndFailure::Refused(text) => RawTaskResult::Err(serialization_error::<T>(format!(
            "task returned a value of type {}: {text}",
            std::any::type_name::<T>()
        ))),
        EndFailure::OverBound(over) => RawTaskResult::OverBound(over),
        EndFailure::Stopped { cause } => stopped_result(cause),
    }
}

/// A type whose text reads back as the value that wrote it, by its type
/// alone: no serde attribute and no impl of a user can make its read-back
/// refuse. The encode of such a value does not decode it and does not write
/// it a second time.
///
/// The trait is sealed: user code cannot implement it. A struct or an enum
/// of a user is never plain (a derive can carry attributes that write more
/// than they read, or two fields of one name).
pub trait PlainOutput: Serialize + sealed::Sealed {}

mod sealed {
    pub trait Sealed {}
}

macro_rules! plain_scalars {
    ($($scalar:ty),* $(,)?) => {
        $(
            impl sealed::Sealed for $scalar {}
            impl PlainOutput for $scalar {}
        )*
    };
}

plain_scalars!(
    bool,
    i8,
    i16,
    i32,
    i64,
    u8,
    u16,
    u32,
    u64,
    f32,
    f64,
    String,
    (),
    serde_json::Value,
);

impl<T: PlainOutput> sealed::Sealed for Option<T> {}
impl<T: PlainOutput> PlainOutput for Option<T> {}
impl<T: PlainOutput> sealed::Sealed for Vec<T> {}
impl<T: PlainOutput> PlainOutput for Vec<T> {}
impl<T: PlainOutput> sealed::Sealed for Box<T> {}
impl<T: PlainOutput> PlainOutput for Box<T> {}
impl<T: PlainOutput> sealed::Sealed for BTreeMap<String, T> {}
impl<T: PlainOutput> PlainOutput for BTreeMap<String, T> {}

/// The returned value of a body, for the selection of its encode by the
/// autoref pattern: a macro calls `(&OutputProbe::new(value)).encode_end(path)`
/// with both traits in scope, and method resolution picks
/// [`EncodePlainOutput`] for a [`PlainOutput`] type and
/// [`EncodeReadBackOutput`] for any other type that reads back. Not API.
#[doc(hidden)]
pub struct OutputProbe<'a, T>(&'a T);

impl<'a, T> OutputProbe<'a, T> {
    pub fn new(value: &'a T) -> Self {
        Self(value)
    }
}

/// The encode of a [`PlainOutput`] value. Not API.
#[doc(hidden)]
pub trait EncodePlainOutput {
    fn encode_end(&self, path: EndPath) -> RawTaskResult;
}

impl<T: PlainOutput> EncodePlainOutput for OutputProbe<'_, T> {
    fn encode_end(&self, path: EndPath) -> RawTaskResult {
        match with_steps(path, |steps| {
            encode_plain(self.0, steps, ResultBlocks::new())
        }) {
            Ok(blocks) => RawTaskResult::Ok(blocks),
            Err(failure) => failure_result::<T>(failure),
        }
    }
}

/// The encode of any value that reads back as its type. Not API.
#[doc(hidden)]
pub trait EncodeReadBackOutput {
    fn encode_end(&self, path: EndPath) -> RawTaskResult;
}

impl<T: Serialize + DeserializeOwned> EncodeReadBackOutput for &OutputProbe<'_, T> {
    fn encode_end(&self, path: EndPath) -> RawTaskResult {
        match with_steps(path, |steps| {
            encode_read_back_in_blocks(self.0, steps, ResultBlocks::new())
        }) {
            Ok(blocks) => RawTaskResult::Ok(blocks),
            Err(failure) => failure_result::<T>(failure),
        }
    }
}

/// The result of a test body as the bytes or the error that it holds. An
/// over-bound outcome is a test failure: no test body writes that much.
#[cfg(test)]
pub(crate) fn plain_result(result: RawTaskResult) -> horsies_core::TaskResult<Vec<u8>> {
    match result {
        RawTaskResult::Ok(blocks) => horsies_core::TaskResult::Ok(blocks.into_vec()),
        RawTaskResult::OverBound(over) => panic!("the result was over the bound: {over}"),
        RawTaskResult::Err(error) => horsies_core::TaskResult::Err(error),
    }
}

/// Why a writer of the end path stopped taking bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteEnd {
    Stopped { cause: CancelCause },
    OverBound(ResultOverBound),
}

/// The first encode of a value: the bytes go into result blocks, up to the
/// bound of the blocks, and each write adds its bytes to the work of the run
/// and reads its stop. A write that passes the bound or meets a stop fails
/// and writes no more. No buffer doubles: a full block is never written
/// again.
pub(crate) struct OutputWriter<'s> {
    blocks: ResultBlocks,
    steps: &'s mut dyn EndPathSteps,
    end: Option<WriteEnd>,
}

impl<'s> OutputWriter<'s> {
    pub(crate) fn new(steps: &'s mut dyn EndPathSteps, blocks: ResultBlocks) -> Self {
        Self {
            blocks,
            steps,
            end: None,
        }
    }

    /// Why the writer stopped taking bytes, if it did.
    fn end(&self) -> Option<WriteEnd> {
        self.end
    }

    fn into_blocks(self) -> ResultBlocks {
        self.blocks
    }
}

impl Write for OutputWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.end.is_some() {
            return Err(io::Error::other("the output writer has ended"));
        }
        let added = u64::try_from(buffer.len()).unwrap_or(u64::MAX);
        if let Err(over) = self.blocks.append(buffer) {
            self.end = Some(WriteEnd::OverBound(over));
            return Err(io::Error::other("the result is above the bound"));
        }
        match self.steps.step(added) {
            EndPathStep::Continue => Ok(buffer.len()),
            EndPathStep::Stopped { cause } => {
                self.end = Some(WriteEnd::Stopped { cause });
                Err(io::Error::other("a stop ended the end path"))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Why the comparing writer stopped taking bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompareEnd {
    Stopped { cause: CancelCause },
    Differs,
}

/// A position in the bytes of result blocks, read in order.
struct BlockCursor<'a> {
    blocks: &'a ResultBlocks,
    block: usize,
    at: usize,
}

impl<'a> BlockCursor<'a> {
    fn new(blocks: &'a ResultBlocks) -> Self {
        Self {
            blocks,
            block: 0,
            at: 0,
        }
    }

    /// The next at most `most` bytes of the block at the position, and the
    /// position moves past them. Empty at the end of the last block.
    fn take(&mut self, most: usize) -> &'a [u8] {
        while let Some(block) = self.blocks.block(self.block) {
            let rest = &block[self.at..];
            if rest.is_empty() {
                self.block += 1;
                self.at = 0;
                continue;
            }
            let (taken, _later) = rest.split_at(rest.len().min(most));
            self.at += taken.len();
            return taken;
        }
        &[]
    }

    /// Whether every byte was taken.
    fn is_at_end(&mut self) -> bool {
        self.take(1).is_empty()
    }
}

/// The second encode of a value: each byte is compared with the text of the
/// first encode, and nothing is kept. A byte that differs, or a write past
/// the end of the first text, fails the write. Each write adds its bytes to
/// the work of the run and reads its stop.
pub(crate) struct ComparingWriter<'a, 's> {
    expected: BlockCursor<'a>,
    steps: &'s mut dyn EndPathSteps,
    end: Option<CompareEnd>,
}

impl<'a, 's> ComparingWriter<'a, 's> {
    pub(crate) fn new(expected: &'a ResultBlocks, steps: &'s mut dyn EndPathSteps) -> Self {
        Self {
            expected: BlockCursor::new(expected),
            steps,
            end: None,
        }
    }

    fn end(&self) -> Option<CompareEnd> {
        self.end
    }

    /// Whether every byte of the first text was written, and nothing else.
    fn matched_all(&mut self) -> bool {
        self.end.is_none() && self.expected.is_at_end()
    }
}

impl Write for ComparingWriter<'_, '_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.end.is_some() {
            return Err(io::Error::other("the comparing writer has ended"));
        }
        let mut rest = buffer;
        while !rest.is_empty() {
            let expected = self.expected.take(rest.len());
            let (now, later) = rest.split_at(expected.len());
            if expected.is_empty() || now != expected {
                self.end = Some(CompareEnd::Differs);
                return Err(io::Error::other("the second encode differs from the first"));
            }
            rest = later;
        }
        let added = u64::try_from(buffer.len()).unwrap_or(u64::MAX);
        match self.steps.step(added) {
            EndPathStep::Continue => Ok(buffer.len()),
            EndPathStep::Stopped { cause } => {
                self.end = Some(CompareEnd::Stopped { cause });
                Err(io::Error::other("a stop ended the end path"))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A reader over the text of the first encode, for a pass that reads it: the
/// rule check and the decode. It gives at most [`READ_BLOCK_BYTES`] per read,
/// and each read adds its bytes to the work of the run and reads its stop. A
/// read that meets a stop fails, and the reader reads no more.
pub(crate) struct EndPathReader<'a, 's> {
    bytes: BlockCursor<'a>,
    steps: &'s mut dyn EndPathSteps,
    stopped: Option<CancelCause>,
}

impl<'a, 's> EndPathReader<'a, 's> {
    pub(crate) fn new(bytes: &'a ResultBlocks, steps: &'s mut dyn EndPathSteps) -> Self {
        Self {
            bytes: BlockCursor::new(bytes),
            steps,
            stopped: None,
        }
    }

    /// The cause of the stop that ended a read, if one did.
    fn stopped(&self) -> Option<CancelCause> {
        self.stopped
    }
}

impl Read for EndPathReader<'_, '_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.stopped.is_some() {
            return Err(io::Error::other("the end path was stopped"));
        }
        let block = self.bytes.take(buffer.len().min(READ_BLOCK_BYTES));
        let count = block.len();
        if count == 0 {
            return Ok(0);
        }
        buffer[..count].copy_from_slice(block);
        let added = u64::try_from(count).unwrap_or(u64::MAX);
        match self.steps.step(added) {
            EndPathStep::Continue => Ok(count),
            EndPathStep::Stopped { cause } => {
                self.stopped = Some(cause);
                Err(io::Error::other("a stop ended the end path"))
            }
        }
    }
}

/// The text of a [`PlainOutput`] value: one encode that checks the rules of
/// a stored value while it writes (at most 200 levels, no engine key,
/// non-finite floats refused). No decode and no second encode: the type
/// cannot refuse them. The text is the same as the text of
/// [`encode_read_back_in_blocks`] for a value that passes both.
///
/// Errors: [`EndFailure`]. Effects: the work and the stop of the run, through
/// `steps`.
pub(crate) fn encode_plain<T: PlainOutput>(
    value: &T,
    steps: &mut dyn EndPathSteps,
    output: ResultBlocks,
) -> Result<ResultBlocks, EndFailure> {
    let mut writer = OutputWriter::new(steps, output);
    match to_json_writer_user_value(value, &mut writer) {
        Ok(()) => Ok(writer.into_blocks()),
        Err(UserValueEncodeError::Rule(rule)) => Err(EndFailure::Refused(format!(
            "it breaks a rule of a stored value: {rule}"
        ))),
        Err(UserValueEncodeError::Encode(error)) => Err(write_failure(
            writer.end(),
            "it does not encode as JSON",
            &error,
        )),
    }
}

/// The failure of an encode: the end of the writer when the writer ended it,
/// else the refusal with `what` and the value-free text of `error`.
fn write_failure(end: Option<WriteEnd>, what: &str, error: &serde_json::Error) -> EndFailure {
    match end {
        Some(WriteEnd::Stopped { cause }) => EndFailure::Stopped { cause },
        Some(WriteEnd::OverBound(over)) => EndFailure::OverBound(over),
        None => EndFailure::Refused(format!("{what}: {}", value_free_encode_text(error))),
    }
}

#[cfg(test)]
thread_local! {
    /// The decode passes that read-back encodes ran on this thread.
    static DECODE_PASSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The decode passes that read-back encodes ran on this thread, for the
/// test that a plain type skips them.
#[cfg(test)]
pub(crate) fn decode_passes_on_this_thread() -> u64 {
    DECODE_PASSES.with(std::cell::Cell::get)
}

/// The text of a value that reads back as its type: the first encode, the
/// rules of a stored value over its text, the decode with `T`, and the second
/// encode compared byte for byte with the first. The text goes into `output`
/// (result blocks), and the three passes after the first read or compare it
/// block by block: no second copy of the text exists.
///
/// Errors: [`EndFailure`]; `Refused` has the texts of the return check of a
/// body. Effects: the work and the stop of the run, through `steps`.
pub(crate) fn encode_read_back_in_blocks<T>(
    value: &T,
    steps: &mut dyn EndPathSteps,
    output: ResultBlocks,
) -> Result<ResultBlocks, EndFailure>
where
    T: Serialize + DeserializeOwned,
{
    let first = encode_first(value, steps, output)?;
    check_rules_in_blocks(&first, steps)?;
    #[cfg(test)]
    DECODE_PASSES.with(|passes| passes.set(passes.get() + 1));
    let decoded = decode_in_blocks::<T>(&first, steps)?;
    compare_encode_in_blocks(&decoded, &first, steps)?;
    Ok(first)
}

/// The first encode of a value: into `output`, up to its bound, with the
/// work and the stop of each write.
///
/// Errors: [`EndFailure`]. Effects: the work and the stop of the run, through
/// `steps`.
pub(crate) fn encode_first<T: Serialize + ?Sized>(
    value: &T,
    steps: &mut dyn EndPathSteps,
    output: ResultBlocks,
) -> Result<ResultBlocks, EndFailure> {
    let mut writer = OutputWriter::new(steps, output);
    match to_json_writer_strict(value, &mut writer) {
        Ok(()) => Ok(writer.into_blocks()),
        Err(error) => Err(write_failure(
            writer.end(),
            "it does not encode as JSON",
            &error,
        )),
    }
}

/// The rules of a stored value over `first`, read in blocks.
fn check_rules_in_blocks(
    first: &ResultBlocks,
    steps: &mut dyn EndPathSteps,
) -> Result<(), EndFailure> {
    let mut reader = EndPathReader::new(first, steps);
    let checked = check_json_reader_with(&mut reader, TextRule::UserValue);
    if let Some(cause) = reader.stopped() {
        return Err(EndFailure::Stopped { cause });
    }
    match checked {
        Ok(()) => Ok(()),
        Err(ReaderCheckError::Refused(refused)) => Err(EndFailure::Refused(format!(
            "it breaks a rule of a stored value: {refused}"
        ))),
        Err(ReaderCheckError::Read(failure)) => Err(EndFailure::Refused(format!(
            "it breaks no rule that could be read: the check failed: {failure}"
        ))),
    }
}

/// `first` decoded as `T`, read in blocks.
fn decode_in_blocks<T: DeserializeOwned>(
    first: &ResultBlocks,
    steps: &mut dyn EndPathSteps,
) -> Result<T, EndFailure> {
    let mut reader = EndPathReader::new(first, steps);
    let decoded: Result<T, DecodeFailure> = decode_with(serde_json::Deserializer::from_reader(
        BufReader::with_capacity(READ_BLOCK_BYTES, &mut reader),
    ));
    if let Some(cause) = reader.stopped() {
        return Err(EndFailure::Stopped { cause });
    }
    decoded.map_err(|failure| {
        EndFailure::Refused(format!("it does not read back as its type: {failure}"))
    })
}

/// The text that differs on the second encode.
const READ_BACK_DIFFERS: &str = "it does not read back as its type: the value read back encodes \
     to other JSON (a field that serde writes and does not read, or reads in another form)";

/// `decoded` written again, compared with `first` as it is written.
fn compare_encode_in_blocks<T: Serialize>(
    decoded: &T,
    first: &ResultBlocks,
    steps: &mut dyn EndPathSteps,
) -> Result<(), EndFailure> {
    let mut writer = ComparingWriter::new(first, steps);
    let written = to_json_writer_strict(decoded, &mut writer);
    match (writer.end(), written) {
        (Some(CompareEnd::Stopped { cause }), _) => Err(EndFailure::Stopped { cause }),
        (Some(CompareEnd::Differs), _) => Err(EndFailure::Refused(READ_BACK_DIFFERS.to_owned())),
        (None, Err(error)) => Err(EndFailure::Refused(format!(
            "the value read back does not encode as JSON: {}",
            value_free_encode_text(&error)
        ))),
        (None, Ok(())) => match writer.matched_all() {
            true => Ok(()),
            false => Err(EndFailure::Refused(READ_BACK_DIFFERS.to_owned())),
        },
    }
}
