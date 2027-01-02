//! Pure fuzz targets of the core parsers and stored-form readers.
//!
//! Each target is a pure function from bytes to an [`Outcome`]: it does no
//! I/O, opens no database and holds no global state. A target panics with a
//! subject and a cause when one of its oracle rules breaks. The files under
//! `fuzz_targets/` are the cargo-fuzz entry points.

pub mod targets;

/// What a target did with one input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The input decoded or parsed as a valid value.
    Accepted(u8),
    /// The input got a typed refusal.
    Refused(u8),
}

impl Outcome {
    pub fn tag(self) -> u16 {
        match self {
            Self::Accepted(tag) => u16::from(tag),
            Self::Refused(tag) => 256 + u16::from(tag),
        }
    }
}

/// One fuzz target: a name, a check function and text tokens that the seed
/// writer uses.
pub struct Target {
    pub name: &'static str,
    pub check: fn(&[u8]) -> Outcome,
    pub tokens: &'static [&'static [u8]],
}

/// Every target, in the order the runner runs them.
pub const TARGETS: &[Target] = &[
    targets::connection_url::TARGET,
    targets::password_file::TARGET,
    targets::child_frame::TARGET,
    targets::parent_frame::TARGET,
    targets::preload_frame::TARGET,
    targets::frame_stream::TARGET,
    targets::value_codec::TARGET,
    targets::cron::TARGET,
    targets::graph_blueprint::TARGET,
    targets::manifests::TARGET,
    targets::stored_form::TARGET,
    targets::type_plan::TARGET,
    targets::input_envelope::TARGET,
    targets::quarantine_detail::TARGET,
    targets::feed_packed::TARGET,
    targets::step_error_envelope::TARGET,
    targets::end_hook_reference::TARGET,
    targets::refused_step_end::TARGET,
    targets::graph_shape::TARGET,
    targets::cancel_notice::TARGET,
];

pub fn target_by_name(name: &str) -> Option<&'static Target> {
    TARGETS.iter().find(|target| target.name == name)
}
