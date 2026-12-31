//! The parts of a run detail that the run row does not hold: the published
//! values of a run, and the signals, the open waits and the end hooks of a
//! workflow run.
//!
//! A published value is the one value of the app that a view shows: a run
//! publishes it for the readers of the run. Every other value of the app stays
//! a size (`view::ValueView`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde::de::IgnoredAny;
use serde::Serialize;

use perennial_core_model::core::value_codec::{
    decode_stored_bytes, ValueCodec, ValueCodecError, VALUE_CODEC_HEADER_LENGTH,
};
use perennial_core_store::broker::ops::workflow_view::{OpenWaitFacts, SignalFacts};
use perennial_core_store::broker::published_values::{NamedPublishedValue, StoredPublishedForm};
use perennial_core_store::workflow_engine::hooks::model::HookRun;
use perennial_core_store::workflow_engine::hooks::outcomes::{
    HookTargetName, RunHook, RunHookOutcome,
};
use perennial_core_store::workflow_engine::signals::SignalDelivery;

use super::ops_routes::RunKindView;
use super::time_text::{optional_utc, utc, RunIdView};
use super::view::step_kind_text;

/// Engine tuning: the largest published value that a view shows, in bytes of
/// its JSON text. A larger value shows its size. A higher number makes one
/// response larger; it changes no record.
const SHOWN_VALUE_MAXIMUM: usize = 64 * 1024;

/// The most stored bytes of a published value that a view asks the database
/// for: the largest shown text and the header of the stored form.
pub(crate) const SHOWN_VALUE_STORED_BYTES: usize = SHOWN_VALUE_MAXIMUM + VALUE_CODEC_HEADER_LENGTH;

// ---- published values ----

/// A published value as a view shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ShownValueView {
    /// The JSON text of the value. It is a string, so that a reader that has
    /// only double numbers loses no digit.
    Shown { json: String },
    /// The value is larger than a view shows. `bytes` counts the stored form.
    TooLargeToShow { bytes: usize },
    /// The key of the run tree was destroyed.
    Erased,
    /// The codec of this app does not read the stored form.
    Unreadable,
    /// The value was the result of a task run whose record is gone.
    Removed,
}

impl ShownValueView {
    fn of(form: &StoredPublishedForm, codec: &dyn ValueCodec) -> Self {
        let (stored, context) = match form {
            StoredPublishedForm::AboveAskedSize { stored_bytes } => {
                return Self::too_large(*stored_bytes)
            }
            StoredPublishedForm::WorkEndGone { .. } => return Self::Removed,
            StoredPublishedForm::Loaded { stored, context } => (stored, context),
        };
        match decode_stored_bytes(Some(codec), stored, context) {
            Ok(plain) if plain.len() > SHOWN_VALUE_MAXIMUM => Self::too_large(stored.len()),
            Ok(plain) => json_text(plain).map_or(Self::Unreadable, |json| Self::Shown { json }),
            Err(ValueCodecError::Erased(_)) => Self::Erased,
            Err(
                ValueCodecError::StoredSizeExceeded { .. }
                | ValueCodecError::KeyTextTooLong { .. }
                | ValueCodecError::RecordedValueTooLarge { .. }
                | ValueCodecError::CodecPanicked { .. }
                | ValueCodecError::CodecReturnedFailure { .. }
                | ValueCodecError::CodecMissingForEncodedValue { .. }
                | ValueCodecError::MalformedHeader { .. },
            ) => Self::Unreadable,
        }
    }

    const fn too_large(stored_bytes: usize) -> Self {
        Self::TooLargeToShow {
            bytes: stored_bytes.saturating_sub(VALUE_CODEC_HEADER_LENGTH),
        }
    }
}

/// The text of `plain` when it is one JSON text. A codec with a wrong key can
/// give other bytes: they are no value of the app.
fn json_text(plain: Vec<u8>) -> Option<String> {
    let text = String::from_utf8(plain).ok()?;
    match serde_json::from_str::<IgnoredAny>(&text) {
        Ok(IgnoredAny) => Some(text),
        Err(_) => None,
    }
}

/// The latest value that a run published under one name.
#[derive(Debug, Serialize)]
pub(crate) struct PublishedValueView {
    pub name: String,
    /// 1 at the first publish of the name, + 1 at each later publish.
    pub publish_count: i32,
    #[serde(serialize_with = "utc")]
    pub published_at: DateTime<Utc>,
    pub value: ShownValueView,
}

/// The views of `values`, each decoded with `codec`, the codec of the app.
pub(crate) fn published_value_views(
    values: &[NamedPublishedValue],
    codec: &dyn ValueCodec,
) -> Vec<PublishedValueView> {
    values
        .iter()
        .map(|value| PublishedValueView {
            name: value.name.clone(),
            publish_count: value.publish_count,
            published_at: value.published_at,
            value: ShownValueView::of(&value.form, codec),
        })
        .collect()
}

// ---- signals and open waits ----

/// The text of what an accepted signal met.
pub(super) const fn delivery_text(delivery: SignalDelivery) -> &'static str {
    match delivery {
        SignalDelivery::Delivered => "DELIVERED",
        SignalDelivery::Buffered => "BUFFERED",
    }
}

/// One accepted signal, with no payload.
#[derive(Debug, Serialize)]
pub(crate) struct SignalView {
    pub name: String,
    #[serde(serialize_with = "utc")]
    pub arrived_at: DateTime<Utc>,
    pub delivery: &'static str,
    /// The step whose wait took the signal. `None`: no wait took it, or the
    /// next turn of the run records which one did (`DELIVERED`).
    pub consumed_by_step_seq: Option<i32>,
}

impl From<&SignalFacts> for SignalView {
    fn from(signal: &SignalFacts) -> Self {
        Self {
            name: signal.name.clone(),
            arrived_at: signal.arrived_at,
            delivery: delivery_text(signal.delivery),
            consumed_by_step_seq: signal.consumed_by_step_seq,
        }
    }
}

/// One open wait of a run.
#[derive(Debug, Serialize)]
pub(crate) struct OpenWaitView {
    pub step_seq: i32,
    pub kind: &'static str,
    /// The signals that end the wait. Empty: no signal ends it.
    pub signal_names: Vec<String>,
    /// When the sleep ends or the wait gives up. `None`: it has no time.
    #[serde(serialize_with = "optional_utc")]
    pub due_at: Option<DateTime<Utc>>,
}

impl From<&OpenWaitFacts> for OpenWaitView {
    fn from(wait: &OpenWaitFacts) -> Self {
        Self {
            step_seq: wait.step_seq,
            kind: step_kind_text(wait.kind),
            signal_names: wait.signal_names.clone(),
            due_at: wait.due_at,
        }
    }
}

// ---- end hooks ----

/// What one end hook of a run did.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum EndHookOutcomeView {
    /// The run has not ended.
    StartsAtTheEnd,
    Started {
        run_id: RunIdView,
    },
    NotStarted {
        cause: &'static str,
    },
    /// The run ended, and no record says what the hook did.
    NotRecorded,
}

/// One end hook that the version of a run declares.
#[derive(Debug, Serialize)]
pub(crate) struct EndHookView {
    /// The place of the hook in the list of the version, from 1.
    pub hook_index: i16,
    /// What the hook starts.
    pub run_kind: RunKindView,
    pub target_name: String,
    /// The version that the hook starts; `None` for a task.
    pub workflow_version: Option<i16>,
    pub outcome: EndHookOutcomeView,
}

impl From<&RunHook> for EndHookView {
    fn from(hook: &RunHook) -> Self {
        let (run_kind, target_name, workflow_version) = match &hook.target {
            HookTargetName::Task { name } => (RunKindView::TaskRun, name, None),
            HookTargetName::WorkflowVersion { name, version } => {
                (RunKindView::WorkflowRun, name, Some(*version))
            }
        };
        let outcome = match hook.outcome {
            RunHookOutcome::StartsAtTheEnd => EndHookOutcomeView::StartsAtTheEnd,
            RunHookOutcome::Started(run) => EndHookOutcomeView::Started {
                run_id: match run {
                    HookRun::Task(id) => RunIdView::Task(id),
                    HookRun::Workflow(id) => RunIdView::Workflow(id),
                },
            },
            RunHookOutcome::NotStarted(cause) => EndHookOutcomeView::NotStarted {
                cause: cause.as_str(),
            },
            RunHookOutcome::NotRecorded => EndHookOutcomeView::NotRecorded,
        };
        Self {
            hook_index: hook.index.get(),
            run_kind,
            target_name: target_name.clone(),
            workflow_version,
            outcome,
        }
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use perennial_core_model::core::value_codec::{
        encode_stored_bytes, CodecContext, CodecRole, CodecRoot, NoValueCodec,
    };

    /// What a codec of the tests does at a decode.
    enum Decodes {
        To(&'static [u8]),
        ToManyBytes,
        Erased,
        Panics,
    }

    impl ValueCodec for Decodes {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.to_vec()
        }

        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            match self {
                Self::To(plain) => Some(plain.to_vec()),
                Self::ToManyBytes => Some(vec![b'1'; SHOWN_VALUE_MAXIMUM + 1]),
                Self::Erased => None,
                Self::Panics => panic!("the key service is down"),
            }
        }
    }

    fn loaded(codec: &dyn ValueCodec, plain: &[u8]) -> StoredPublishedForm {
        let context = CodecContext::new(
            CodecRole::PublishedValue,
            CodecRoot::workflow_run(Uuid::from_u128(1)),
        );
        StoredPublishedForm::Loaded {
            stored: encode_stored_bytes(Some(codec), plain, &context, None).expect("encodes"),
            context,
        }
    }

    fn shown(json: &str) -> ShownValueView {
        ShownValueView::Shown {
            json: json.to_owned(),
        }
    }

    #[test]
    fn a_value_shows_its_exact_json_text() {
        let exact = "{\"total\": 9007199254740993, \"parts\": [1.50]}";
        let form = loaded(&NoValueCodec, exact.as_bytes());
        assert_eq!(ShownValueView::of(&form, &NoValueCodec), shown(exact));
        let sealed = loaded(&Decodes::To(b"\"open\""), b"sealed");
        assert_eq!(
            ShownValueView::of(&sealed, &Decodes::To(b"\"open\"")),
            shown("\"open\"")
        );
    }

    #[test]
    fn a_value_above_the_limit_shows_the_bytes_of_its_stored_form() {
        let above = StoredPublishedForm::AboveAskedSize {
            stored_bytes: 70_001,
        };
        assert_eq!(
            ShownValueView::of(&above, &NoValueCodec),
            ShownValueView::TooLargeToShow { bytes: 70_000 }
        );
        let small_stored = loaded(&Decodes::ToManyBytes, b"packed");
        assert_eq!(
            ShownValueView::of(&small_stored, &Decodes::ToManyBytes),
            ShownValueView::TooLargeToShow { bytes: 6 },
            "a codec can give more bytes than it stored"
        );
        let largest = vec![b'1'; SHOWN_VALUE_MAXIMUM];
        assert!(matches!(
            ShownValueView::of(&loaded(&NoValueCodec, &largest), &NoValueCodec),
            ShownValueView::Shown { json } if json.len() == SHOWN_VALUE_MAXIMUM
        ));
    }

    #[test]
    fn a_value_whose_key_was_destroyed_is_erased() {
        let form = loaded(&Decodes::Erased, b"1");
        assert_eq!(
            ShownValueView::of(&form, &Decodes::Erased),
            ShownValueView::Erased
        );
    }

    #[test]
    fn a_value_that_the_codec_of_this_app_does_not_read_is_unreadable() {
        let sealed = loaded(&Decodes::To(b"1"), b"1");
        for codec in [
            &NoValueCodec as &dyn ValueCodec,
            &Decodes::Panics,
            &Decodes::To(b"no JSON"),
            &Decodes::To(b"\xff\xfe"),
        ] {
            assert_eq!(
                ShownValueView::of(&sealed, codec),
                ShownValueView::Unreadable
            );
        }
    }
}
