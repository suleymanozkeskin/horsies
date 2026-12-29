//! The case text of a generated program, as typed Rust values and canonical JSON.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Isolated,
    SharedAsync,
    SharedThread,
    Mixed,
}

impl Mode {
    pub fn text(self) -> &'static str {
        match self {
            Mode::Isolated => "isolated",
            Mode::SharedAsync => "shared_async",
            Mode::SharedThread => "shared_thread",
            Mode::Mixed => "mixed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Runtime {
    TestRuntime,
    Live,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Behaviour {
    ScriptOk {},
    ScriptDeclaredError { code: String },
    ScriptRaises {},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Work {
    pub path: String,
    pub palette_task: String,
    pub script: Vec<Behaviour>,
    #[serde(default)]
    pub hook: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum OnFail {
    OnFailContinue {},
    OnFailReturnErr { code: String },
    OnFailReturnOutcome {},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendKey {
    pub text: String,
    pub keep: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundSpecCase {
    pub node: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Bound {
    ValueOf { node: String },
    OutcomeOf { node: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Member {
    PendingMember {
        label: String,
    },
    ArrivalMember {
        label: String,
        signal: String,
        match_key: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Stmt {
    RunStep {
        kind: String,
        work: Work,
        on_fail: OnFail,
    },
    StartStep {
        label: String,
        work: Work,
    },
    StartStepList {
        label: String,
        works: Vec<Work>,
        limit: String,
    },
    RunChild {
        child: Box<Run>,
        on_fail: OnFail,
    },
    StartChild {
        label: String,
        child: Box<Run>,
        at_parent_end: String,
    },
    WaitFirst {
        members: Vec<Member>,
        until: i64,
    },
    WaitAll {
        labels: Vec<String>,
    },
    WaitAllList {
        label: String,
    },
    StopSteps {
        labels: Vec<String>,
    },
    Sleep {
        units: i64,
    },
    Publish {
        text: String,
    },
    Read {
        kind: String,
    },
    Record {
        text: String,
    },
    Send {
        work: Work,
        key: Option<SendKey>,
    },
    StartRun {
        child: Box<Run>,
        key: Option<SendKey>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum FinalEnding {
    ReturnOk {},
    ReturnErr { code: String },
    BodyRaises {},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Ending {
    ReturnOk {},
    ReturnErr {
        code: String,
    },
    BodyRaises {},
    NewSegment {
        version: u8,
        body: Vec<Stmt>,
        ending: Box<FinalEnding>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Run {
    Durable {
        path: String,
        version: u8,
        body: Vec<Stmt>,
        ending: Ending,
    },
    Graph {
        path: String,
        nodes: Vec<Node>,
        end: GraphEnd,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ref {
    pub node: String,
    pub ended: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Join {
    AllOf { refs: Vec<Ref> },
    AnyOf { refs: Vec<Ref> },
    QuorumOf { k: i64, refs: Vec<Ref> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum Node {
    TaskNode {
        id: String,
        work: Work,
        waits_for: Option<Join>,
        bind: Vec<Bound>,
    },
    ChildNode {
        id: String,
        child: Box<Run>,
        waits_for: Option<Join>,
    },
    SignalWaitNode {
        id: String,
        signal: String,
        match_key: Option<String>,
        until: i64,
        waits_for: Option<Join>,
    },
    SleepNode {
        id: String,
        units: i64,
        waits_for: Option<Join>,
    },
    JoinNode {
        id: String,
        join: Join,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphEnd {
    pub output: String,
    pub completes_when: Join,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum EventKind {
    SendSignal {
        path: String,
        signal: String,
        payload: String,
        match_key: Option<String>,
        dedup_key: Option<String>,
    },
    CancelRun {
        path: String,
        running_steps: String,
    },
    PauseRun {
        path: String,
    },
    ResumeRun {
        path: String,
    },
    MoveToVersion {
        path: String,
        version: u8,
    },
    RepeatStart {
        path: String,
        same_input: bool,
    },
}

impl EventKind {
    pub fn path(&self) -> &str {
        match self {
            EventKind::SendSignal { path, .. }
            | EventKind::CancelRun { path, .. }
            | EventKind::PauseRun { path }
            | EventKind::ResumeRun { path }
            | EventKind::MoveToVersion { path, .. }
            | EventKind::RepeatStart { path, .. } => path,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub window: i64,
    pub kind: EventKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fault {
    pub step_index: i64,
    pub point: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum RootStart {
    PlainStart {},
    KeyedStart { lose_first_reply: bool },
}

impl Default for RootStart {
    fn default() -> Self {
        RootStart::PlainStart {}
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyedSendRoot {
    pub work: Work,
    pub key: SendKey,
    pub lose_first_reply: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Case {
    pub gen_version: i64,
    pub seed: String,
    pub runtime: Runtime,
    pub mode: Mode,
    pub program: Run,
    pub events: Vec<Event>,
    pub faults: Vec<Fault>,
    #[serde(default)]
    pub root_start: RootStart,
    #[serde(default)]
    pub root_send: Option<KeyedSendRoot>,
}

impl Run {
    pub fn path(&self) -> &str {
        match self {
            Run::Durable { path, .. } | Run::Graph { path, .. } => path,
        }
    }

    pub fn version(&self) -> Option<u8> {
        match self {
            Run::Durable { version, .. } => Some(*version),
            Run::Graph { .. } => None,
        }
    }
}

impl Work {
    pub fn is_hook(&self) -> bool {
        self.hook
    }
}

/// Parse a case from its canonical JSON text.
pub fn parse_case(text: &str) -> Result<Case, String> {
    serde_json::from_str::<Case>(text).map_err(|cause| cause.to_string())
}

/// Parse a run from the JSON text of a `RunIn` input.
pub fn parse_run(text: &str) -> Result<Run, String> {
    serde_json::from_str::<Run>(text).map_err(|cause| cause.to_string())
}

/// Sorted, compact ASCII-style JSON of a value (keys sorted, no spaces).
pub fn canonical_json(value: &Value) -> String {
    let sorted = sorted_value(value);
    serde_json::to_string(&sorted).expect("a JSON value serializes")
}

fn sorted_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut out = serde_json::Map::new();
            for (key, item) in entries {
                out.insert(key.clone(), sorted_value(item));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(sorted_value).collect()),
        other => other.clone(),
    }
}

/// The canonical text of a run subtree (the `RunIn.text` of a child or root run).
pub fn canonical_run(run: &Run) -> String {
    let value = serde_json::to_value(run).expect("a run serializes");
    canonical_json(&value)
}

/// All durable bodies of a run: its first segment and the bodies of nested new segments.
pub fn durable_bodies(run: &Run) -> Vec<&Vec<Stmt>> {
    let mut bodies = Vec::new();
    if let Run::Durable { body, ending, .. } = run {
        bodies.push(body);
        if let Ending::NewSegment { body, .. } = ending {
            bodies.push(body);
        }
    }
    bodies
}

/// Every run in the tree, depth first, pre-order, with its depth (root depth 1).
pub fn iter_runs(root: &Run) -> Vec<(&Run, i64)> {
    let mut out = Vec::new();
    fn walk<'a>(run: &'a Run, depth: i64, out: &mut Vec<(&'a Run, i64)>) {
        out.push((run, depth));
        for child in child_runs(run) {
            walk(child, depth + 1, out);
        }
    }
    walk(root, 1, &mut out);
    out
}

pub fn child_runs(run: &Run) -> Vec<&Run> {
    let mut found = Vec::new();
    match run {
        Run::Durable { .. } => {
            for body in durable_bodies(run) {
                for stmt in body {
                    match stmt {
                        Stmt::RunChild { child, .. } | Stmt::StartChild { child, .. } => {
                            found.push(child.as_ref())
                        }
                        Stmt::StartRun { child, .. }
                            if !found
                                .iter()
                                .any(|existing: &&Run| *existing == child.as_ref()) =>
                        {
                            found.push(child.as_ref());
                        }
                        _ => {}
                    }
                }
            }
        }
        Run::Graph { nodes, .. } => {
            for node in nodes {
                if let Node::ChildNode { child, .. } = node {
                    found.push(child.as_ref());
                }
            }
        }
    }
    found
}
