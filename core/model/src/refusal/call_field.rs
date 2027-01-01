//! The names of the arguments that an `InvalidCall` refusal points at.
//!
//! A field is the name of an argument of a v9 call, or a dotted path into an
//! argument (`key.keep`). The set is closed: an argument that a call can refuse
//! is a member. The text of a member differs by client family: Python and Rust
//! write `max_wait`, TypeScript writes `maxWait`. The core renders the text
//! ([`CallField::text`]), so a binding holds no copy of it.
//!
//! The record of a refused durable call keeps the field by the name of its
//! variant (`StartBy`), so a variant that changes its name changes that stored
//! form.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::{Deserialize, Serialize};

use crate::core::client_family::ClientFamily;

/// The argument of a call that failed its boundary check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CallField {
    Key,
    KeyKeep,
    Task,
    Queue,
    Workflow,
    Input,
    Delay,
    Deadline,
    /// The start bound of a task run (`start_by`). A workflow run has a `deadline`.
    StartBy,
    Priority,
    Retention,
    Payload,
    MatchKey,
    DedupKey,
    Run,
    Source,
    Reason,
    Items,
    Name,
    Target,
    Pattern,
    Timezone,
    CatchUp,
    /// The start bound of a task run as a length after the fire of a schedule (`start_within`).
    StartWithin,
    FireTime,
    PageSize,
    After,
    FromAt,
    ToAt,
    MaxOpen,
    Role,
    Start,
    MaxLag,
    MaxWait,
    Filter,
    Worker,
    Version,
    MaxRuns,
    Handler,
    AllowCommands,
    Definitions,
    Database,
    Connection,
    Lost,
    Call,
    Published,
    Sent,
    Step,
    Scope,
    RunningSteps,
    Quarantine,
    Window,
    Chunk,
    Value,
    Until,
    EndHooks,
    WhenParentEnds,
    Received,
    Pending,
    OnSignal,
    Patch,
    Compute,
    Members,
    State,
    Before,
    End,
    Reasons,
    Id,
    Text,
    Url,
    Point,
    By,
    StandIn,
    MaxItems,
    WakeUpCrashLimit,
    ErrorCode,
}

impl CallField {
    /// Every member, in declaration order.
    pub const ALL: [Self; 76] = [
        Self::Key,
        Self::KeyKeep,
        Self::Task,
        Self::Queue,
        Self::Workflow,
        Self::Input,
        Self::Delay,
        Self::Deadline,
        Self::StartBy,
        Self::Priority,
        Self::Retention,
        Self::Payload,
        Self::MatchKey,
        Self::DedupKey,
        Self::Run,
        Self::Source,
        Self::Reason,
        Self::Items,
        Self::Name,
        Self::Target,
        Self::Pattern,
        Self::Timezone,
        Self::CatchUp,
        Self::StartWithin,
        Self::FireTime,
        Self::PageSize,
        Self::After,
        Self::FromAt,
        Self::ToAt,
        Self::MaxOpen,
        Self::Role,
        Self::Start,
        Self::MaxLag,
        Self::MaxWait,
        Self::Filter,
        Self::Worker,
        Self::Version,
        Self::MaxRuns,
        Self::Handler,
        Self::AllowCommands,
        Self::Definitions,
        Self::Database,
        Self::Connection,
        Self::Lost,
        Self::Call,
        Self::Published,
        Self::Sent,
        Self::Step,
        Self::Scope,
        Self::RunningSteps,
        Self::Quarantine,
        Self::Window,
        Self::Chunk,
        Self::Value,
        Self::Until,
        Self::EndHooks,
        Self::WhenParentEnds,
        Self::Received,
        Self::Pending,
        Self::OnSignal,
        Self::Patch,
        Self::Compute,
        Self::Members,
        Self::State,
        Self::Before,
        Self::End,
        Self::Reasons,
        Self::Id,
        Self::Text,
        Self::Url,
        Self::Point,
        Self::By,
        Self::StandIn,
        Self::MaxItems,
        Self::WakeUpCrashLimit,
        Self::ErrorCode,
    ];

    /// The text of the field in the snake case of Python and Rust (`max_wait`,
    /// `key.keep`). Pure.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each member: a data table, with no logic to split"
    )]
    pub const fn snake_text(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::KeyKeep => "key.keep",
            Self::Task => "task",
            Self::Queue => "queue",
            Self::Workflow => "workflow",
            Self::Input => "input",
            Self::Delay => "delay",
            Self::Deadline => "deadline",
            Self::StartBy => "start_by",
            Self::Priority => "priority",
            Self::Retention => "retention",
            Self::Payload => "payload",
            Self::MatchKey => "match_key",
            Self::DedupKey => "dedup_key",
            Self::Run => "run",
            Self::Source => "source",
            Self::Reason => "reason",
            Self::Items => "items",
            Self::Name => "name",
            Self::Target => "target",
            Self::Pattern => "pattern",
            Self::Timezone => "timezone",
            Self::CatchUp => "catch_up",
            Self::StartWithin => "start_within",
            Self::FireTime => "fire_time",
            Self::PageSize => "page_size",
            Self::After => "after",
            Self::FromAt => "from_at",
            Self::ToAt => "to_at",
            Self::MaxOpen => "max_open",
            Self::Role => "role",
            Self::Start => "start",
            Self::MaxLag => "max_lag",
            Self::MaxWait => "max_wait",
            Self::Filter => "filter",
            Self::Worker => "worker",
            Self::Version => "version",
            Self::MaxRuns => "max_runs",
            Self::Handler => "handler",
            Self::AllowCommands => "allow_commands",
            Self::Definitions => "definitions",
            Self::Database => "database",
            Self::Connection => "connection",
            Self::Lost => "lost",
            Self::Call => "call",
            Self::Published => "published",
            Self::Sent => "sent",
            Self::Step => "step",
            Self::Scope => "scope",
            Self::RunningSteps => "running_steps",
            Self::Quarantine => "quarantine",
            Self::Window => "window",
            Self::Chunk => "chunk",
            Self::Value => "value",
            Self::Until => "until",
            Self::EndHooks => "end_hooks",
            Self::WhenParentEnds => "when_parent_ends",
            Self::Received => "received",
            Self::Pending => "pending",
            Self::OnSignal => "on_signal",
            Self::Patch => "patch",
            Self::Compute => "compute",
            Self::Members => "members",
            Self::State => "state",
            Self::Before => "before",
            Self::End => "end",
            Self::Reasons => "reasons",
            Self::Id => "id",
            Self::Text => "text",
            Self::Url => "url",
            Self::Point => "point",
            Self::By => "by",
            Self::StandIn => "stand_in",
            Self::MaxItems => "max_items",
            Self::WakeUpCrashLimit => "wake_up_crash_limit",
            Self::ErrorCode => "error_code",
        }
    }

    /// The field that the text `text` names in the language of any family.
    /// The snake text of a field and its camel text are the same text for a
    /// field of one word, and the camel text of a field never equals the snake
    /// text of another, so one text names one field. Pure.
    pub fn of_text(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|field| {
            [
                ClientFamily::Python,
                ClientFamily::Rust,
                ClientFamily::TypeScript,
            ]
            .into_iter()
            .any(|family| field.text(family) == text)
        })
    }

    /// The text of the field in the language of `family`: the snake text for
    /// Python and Rust, the camel case of each dotted part for TypeScript
    /// (`maxWait`, `key.keep`). Pure.
    pub fn text(self, family: ClientFamily) -> String {
        match family {
            ClientFamily::Python | ClientFamily::Rust => self.snake_text().to_owned(),
            ClientFamily::TypeScript => self
                .snake_text()
                .split('.')
                .map(camel_case_of_snake)
                .collect::<Vec<String>>()
                .join("."),
        }
    }
}

/// `max_wait` as `maxWait`: the first word stays, each later word starts with
/// an uppercase letter. Pure.
fn camel_case_of_snake(snake: &str) -> String {
    let mut words = snake.split('_');
    let mut text = words.next().unwrap_or_default().to_owned();
    for word in words {
        let mut letters = word.chars();
        if let Some(first) = letters.next() {
            text.extend(first.to_uppercase());
            text.push_str(letters.as_str());
        }
    }
    text
}
