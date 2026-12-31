//! How types of this layer stand on the wire.

use crate::catalog::ChildProcessExitKind;
use crate::core::defaults::TEXT_FORM_MAX_WORKER_ID;
use crate::core::id_texts::WorkerIdText;
use crate::core::lifecycle::attempt::ExitFacts;
use crate::wire::forms::feed_ops_kit::{raise_unwritable, SignedNumber};
use crate::wire::forms::sends_answers::int4_of;
use crate::wire::read::{ReadFailure, ReadWire, Reader};
use crate::wire::scalars::{Int, Text};
use crate::wire::shape::{WireShape, WireType};
use crate::wire::write::{WireOut, WriteWire};
use crate::{catalog_choice, wire_answer_rw};
use serde_json::Value;

impl WireShape for WorkerIdText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TEXT_FORM_MAX_WORKER_ID,
    };
}

impl ReadWire for WorkerIdText {
    /// The text form of a worker id. Errors: the code of the text form
    /// refusal.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<TEXT_FORM_MAX_WORKER_ID>::read(from)?;
        WorkerIdText::parse(&text.0)
            .map_err(|error| from.refuse(error.invalid_call_code(), error.to_string()))
    }
}

impl WriteWire for WorkerIdText {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self.to_text() {
            Ok(text) => Value::String(text),
            Err(_) => raise_unwritable(),
        }
    }
}

catalog_choice!(
    /// How a child process exited.
    ExitKindWire(ChildProcessExitKind)
);

wire_answer_rw!(ExitFacts {
    kind: ExitKindWire = |exit| ExitKindWire(exit.kind),
    value: Option<SignedNumber> = |exit| exit.value.map(|value| Int(i64::from(value))),
} reads ExitFacts { kind: kind.0, value: value.map(int4_of) });
