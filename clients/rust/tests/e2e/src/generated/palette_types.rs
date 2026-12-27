//! The wire types of the palette: inputs, values, the declared error, signals and the published value.

use std::convert::Infallible;

use perennial::{MatchKeyRequired, Patch, PerennialError, PublishedValue, Signal};
use serde::{Deserialize, Serialize};

use crate::generated::views::digest_of_bound;

pub const GEN_ERROR_CODE: &str = "GEN_ERROR";
pub const TIME_UNIT_HOURS: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenErrorData {
    pub error_code: String,
    pub path: String,
    pub trail: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, PerennialError)]
#[serde(untagged)]
pub enum GenError {
    #[perennial(code = "GEN_ERROR")]
    Gen(GenErrorData),
}

impl GenError {
    pub fn new(
        error_code: impl Into<String>,
        path: impl Into<String>,
        trail: Vec<String>,
    ) -> GenError {
        GenError::Gen(GenErrorData {
            error_code: error_code.into(),
            path: path.into(),
            trail,
        })
    }

    pub fn error_code(&self) -> &str {
        match self {
            GenError::Gen(data) => &data.error_code,
        }
    }

    pub fn path(&self) -> &str {
        match self {
            GenError::Gen(data) => &data.path,
        }
    }

    pub fn trail(&self) -> &[String] {
        match self {
            GenError::Gen(data) => &data.trail,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScriptStep {
    pub behaviour: String,
    pub error_code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundSpec {
    pub bound: String,
    pub node: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkOut {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenPublished {
    pub text: String,
}

pub const GEN_PUBLISHED: PublishedValue<GenPublished> = PublishedValue::new("gen_published");
pub const GEN_PATCH: Patch = Patch::new("gen_patch");

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary {
    pub path: String,
    pub entries: Vec<String>,
}

/// A value a graph node or a signal payload can hold, on the wire as a plain JSON object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PaletteNodeValue {
    RunSummary { path: String, entries: Vec<String> },
    WorkOut { path: String },
    GenNote { text: String },
    GenTight { word: String },
    GenAsk { question: String },
}

impl PaletteNodeValue {
    pub fn from_work_out(value: WorkOut) -> PaletteNodeValue {
        PaletteNodeValue::WorkOut { path: value.path }
    }

    pub fn from_summary(value: RunSummary) -> PaletteNodeValue {
        PaletteNodeValue::RunSummary {
            path: value.path,
            entries: value.entries,
        }
    }

    pub fn work_out(path: &str) -> PaletteNodeValue {
        PaletteNodeValue::WorkOut {
            path: path.to_owned(),
        }
    }

    pub fn payload_text(&self) -> &str {
        match self {
            PaletteNodeValue::GenNote { text } => text,
            PaletteNodeValue::GenTight { word } => word,
            PaletteNodeValue::GenAsk { question } => question,
            _ => panic!("a signal payload is not a note, tight or ask"),
        }
    }
}

pub type SignalPayload = PaletteNodeValue;

/// The three palette signals share one payload type, so a wait member has one type. No generated statement replies,
/// so every signal has no reply type (`Infallible`).
pub const GEN_NOTE: Signal<SignalPayload, Infallible> = Signal::new("gen_note", 4);
pub const GEN_TIGHT: Signal<SignalPayload, Infallible> = Signal::new("gen_tight", 1);
pub const GEN_ASK: Signal<SignalPayload, Infallible> = Signal::new("gen_ask", 4);

/// The signals of the palette, as another program declares them: with a match key. A generated case sends and waits
/// with a key and with none, and the engine keeps the two forms of one name apart.
pub const KEYED_GEN_NOTE: Signal<SignalPayload, Infallible, MatchKeyRequired> =
    GEN_NOTE.match_key_required();
pub const KEYED_GEN_TIGHT: Signal<SignalPayload, Infallible, MatchKeyRequired> =
    GEN_TIGHT.match_key_required();
pub const KEYED_GEN_ASK: Signal<SignalPayload, Infallible, MatchKeyRequired> =
    GEN_ASK.match_key_required();

pub type TaskOutput = PaletteNodeValue;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkIn {
    pub path: String,
    pub script: Vec<ScriptStep>,
    pub step_kind: String,
    pub bind: Vec<BoundSpec>,
    pub values: Vec<serde_json::Value>,
    pub outcomes: Vec<serde_json::Value>,
}

impl WorkIn {
    pub fn digest(&self) -> Option<String> {
        digest_of_bound(&self.bind, &self.values, &self.outcomes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunIn {
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookInput {
    pub input: WorkIn,
}
