//! The comparison of an outcome of this client with the recorded one: the walk goes over both values side by side.
//!
//! The record names each object by its `kind`, the Python class in capital letters. Here that is the name of the struct
//! or of the enum variant that holds it.
//!
//! The tables below and [`in_another_form`] are the only planned differences of form. A difference that none of them
//! explains is a defect of one of the clients.

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

use super::debug_tree::Tree;

/// Variants of an enum whose name does not repeat the name of the enum, with the kind of the record.
const SHORT_NAMES: [(&str, &str); 20] = [
    ("ATTEMPT_CANCELLED", "CANCELLED"),
    ("ATTEMPT_COMPLETED", "COMPLETED"),
    ("ATTEMPT_ENDED", "ENDED"),
    ("ATTEMPT_ENDED_BY_HORSIES", "ENDED_BY_HORSIES"),
    ("ATTEMPT_FAILED", "FAILED"),
    ("ATTEMPT_OPEN", "OPEN"),
    ("FIRED_RUN", "FIRED"),
    ("FIRST_OF_LIST", "FIRST"),
    ("HELD_CALL_DEFINITION_NOT_NAMED", "NOT_NAMED"),
    ("HELD_CALL_DEFINITION_NOT_REGISTERED", "NOT_REGISTERED"),
    ("HELD_CALL_NOT_READABLE", "CALL_NOT_READABLE"),
    ("HELD_CALL_RUNS_OF_BATCH", "RUNS_OF_BATCH"),
    ("HELD_CALL_TASK", "TASK"),
    ("HELD_CALL_WORKFLOW", "WORKFLOW"),
    (
        "HELD_CALL_WORKFLOW_OF_ANY_VERSION",
        "WORKFLOW_OF_ANY_VERSION",
    ),
    // The payload of a signal has a type of its own in Python.
    ("SAMPLE_QUESTION", "NUMBERED"),
    ("SAMPLE_SIGNAL", "NUMBERED"),
    ("SIGNAL_AWAITING_REPLY", "SIGNALED"),
    ("SIGNAL_SENT", "SIGNALED"),
    ("WORKER_WITHOUT_SNAPSHOT", "WITHOUT_SNAPSHOT"),
];

/// Reasons whose `detail` is a sentence of the client, not a text of the core, by their kind or their code.
const OWN_DETAILS: [&str; 8] = [
    "CANCELLED",
    "CHILD_STEP_KEPT_RUNNING",
    "DEADLINE_PASSED",
    "END_JOIN_NOT_MET",
    "NODE_SKIPPED",
    "RUN_ERROR_CODE_UNKNOWN",
    "RUN_VALUE_UNREADABLE",
    "VALUE_ERASED",
];

/// The kinds whose other members are not public in this client, with the members that it has.
const PUBLIC_MEMBERS: [(&str, &[&str]); 5] = [
    // The target of a subject is a method in Python.
    ("REASON_SUBJECT", &["call"]),
    ("PENDING", &[]),
    ("SIGNAL_AWAITING_REPLY", &["run_id", "delivery", "buffered"]),
    ("SIGNAL_RECEIVED", &["payload", "match_key", "sent_at"]),
    ("SIGNAL_SENT", &["run_id", "delivery", "buffered"]),
];

/// The outcomes of Python that hold a reason. A call with one other outcome answers a `Result` here, so its error is the
/// reason itself.
const HOLDERS_OF_A_REASON: [&str; 5] = [
    "NOT_APPLIED",
    "NOT_SENT",
    "NOT_SIGNALED",
    "NOT_SIGNALED_OR_STARTED",
    "NOT_STARTED",
];

/// Members that only name the variant of the object in Python. Here the variant itself says it.
const MEMBERS_OF_THE_VARIANT: [(&str, &str, &str); 3] = [
    ("STEP_KEPT_RUNNING", "state", "KeptRunning"),
    ("STEP_SKIPPED", "state", "Skipped"),
    ("TASK_RUN_SUMMARY", "form", "Task"),
];

/// `TaskRunRef` as the record writes it: `TASK_RUN_REF`.
fn kind_text(name: &str) -> String {
    let mut text = String::new();
    for (at, letter) in name.chars().enumerate() {
        if at > 0 && letter.is_ascii_uppercase() {
            text.push('_');
        }
        text.push(letter.to_ascii_uppercase());
    }
    text
}

fn name_of(tree: &Tree) -> Option<&str> {
    match tree {
        Tree::Token(name) | Tree::Record(name, _) | Tree::Tuple(name, _) => Some(name),
        Tree::Text(_) | Tree::List(_) | Tree::Map(_) => None,
    }
}

/// The value inside `Some(..)`, a variant or a newtype.
fn inner(tree: &Tree) -> Option<&Tree> {
    match tree {
        Tree::Tuple(_, parts) => match parts.as_slice() {
            [part] => Some(part),
            _ => None,
        },
        _ => None,
    }
}

/// `None`, `()`, a run with no key, or the mark of a type, which holds no fact.
fn is_absent(tree: &Tree) -> bool {
    if matches!(tree, Tree::Tuple(name, parts) if name.is_empty() && parts.is_empty()) {
        return true;
    }
    matches!(tree, Tree::Token(name) if ["None", "PhantomData", "NotKeyed"].contains(&name.as_str()))
}

/// Whether an object of the record with the kind `kind` has the name `name` here. The events of a run stand in the enum
/// of their kind of run: `WORKFLOW_RUN_STATE_CHANGED_EVENT` is `WorkflowRunEvent::StateChanged`.
fn is_name_of_kind(kind: &str, name: &str) -> bool {
    let name = kind_text(name);
    let name = name.as_str();
    let event = kind.strip_suffix("_EVENT");
    let run_event = event.and_then(|event| {
        event
            .strip_prefix("TASK_RUN_")
            .or_else(|| event.strip_prefix("WORKFLOW_RUN_"))
    });
    kind == name
        || event == Some(name)
        || run_event == Some(name)
        || SHORT_NAMES.contains(&(kind, name))
}

/// The value inside the wrappers `names`, from the outermost one.
fn inside<'a>(tree: &'a Tree, names: &[&str]) -> Option<&'a Tree> {
    let mut part = tree;
    for wrapper in names {
        if name_of(part) != Some(*wrapper) {
            return None;
        }
        part = inner(part)?;
    }
    Some(part)
}

fn is_same_text(recorded: &str, found: &str) -> bool {
    recorded == found || recorded == kind_text(found)
}

/// The microseconds of the `Debug` text of a `Duration` (`1.5s`, `20ms`, `3µs`).
fn micros_of_duration(found: &str) -> Option<f64> {
    let units = [("ms", 1e3), ("µs", 1.0), ("ns", 1e-3), ("s", 1e6)];
    units.iter().find_map(|(unit, micros)| {
        let count: f64 = found.strip_suffix(unit)?.parse().ok()?;
        Some(count * micros)
    })
}

/// Whether the token `found` is the recorded number. The record has a time as its count of milliseconds, and a length of
/// time as its count of microseconds.
fn is_same_number(recorded: &serde_json::Number, found: &str) -> bool {
    let millis = || Some(found.parse::<DateTime<Utc>>().ok()?.timestamp_millis());
    recorded.to_string() == found
        || recorded
            .as_f64()
            .is_some_and(|recorded| found.parse() == Ok(recorded))
        || recorded
            .as_i64()
            .is_some_and(|recorded| millis() == Some(recorded))
        || micros_of_duration(found).is_some_and(|found| recorded.as_f64() == Some(found))
}

/// Whether `found` is the list of the bytes that the record has as a base64 text.
fn is_same_bytes(recorded: &str, found: &[Tree]) -> bool {
    let bytes: Option<Vec<u8>> = found
        .iter()
        .map(|byte| name_of(byte).and_then(|byte| byte.parse().ok()))
        .collect();
    bytes.is_some_and(|bytes| bytes == super::bytes_of_base64(recorded))
}

/// Whether `found`, or a value inside its wrappers, is the recorded text, number or truth value.
fn is_same_leaf(recorded: &Value, found: &Tree) -> bool {
    let here = match (recorded, found) {
        (Value::String(recorded), Tree::Text(found) | Tree::Token(found)) => {
            is_same_text(recorded, found)
        }
        (Value::Number(recorded), Tree::Token(found)) => is_same_number(recorded, found),
        // An id, a token or a cursor is a type with its text.
        (Value::String(_), Tree::Record(_, members)) => {
            matches!(members.as_slice(), [(name, text)] if name == "text" && is_same_leaf(recorded, text))
        }
        (Value::String(recorded), Tree::List(found)) => is_same_bytes(recorded, found),
        (Value::Bool(recorded), Tree::Token(found)) => recorded.to_string() == *found,
        _ => false,
    };
    here || inner(found).is_some_and(|part| is_same_leaf(recorded, part))
}

/// The part of `found` that has the name `kind`, or the innermost part when none has it.
fn part_of_kind<'a>(kind: &str, found: &'a Tree) -> (&'a Tree, bool) {
    let mut part = found;
    loop {
        if name_of(part).is_some_and(|name| is_name_of_kind(kind, name)) {
            return (part, true);
        }
        let Some(next) = inner(part) else {
            return (part, false);
        };
        part = next;
    }
}

/// The named members of an object of the record in `part`. A variant holds its struct (`Sent(Sent { .. })`), or one
/// value with no name: then it is the only member that the record has.
fn members_of<'a>(recorded: &Map<String, Value>, part: &'a Tree) -> Vec<(String, &'a Tree)> {
    match part {
        Tree::Record(_, members) => members
            .iter()
            .map(|(name, member)| (name.clone(), member))
            .collect(),
        Tree::Map(entries) => entries
            .iter()
            .filter_map(|(key, member)| match key {
                Tree::Text(name) | Tree::Token(name) => Some((name.clone(), member)),
                _ => None,
            })
            .collect(),
        Tree::Tuple(_, parts) => match parts.as_slice() {
            [held @ Tree::Record(..)] => members_of(recorded, held),
            [held] => {
                let names: Vec<&String> = recorded.keys().filter(|name| *name != "kind").collect();
                match names.as_slice() {
                    [name] => vec![((*name).clone(), held)],
                    _ => Vec::new(),
                }
            }
            _ => Vec::new(),
        },
        Tree::Text(_) | Tree::Token(_) | Tree::List(_) => Vec::new(),
    }
}

/// The members of `part` with the names and the places that the record has for an object of the kind `kind`.
fn members_in_recorded_form(
    kind: &str,
    recorded: &Map<String, Value>,
    part: &Tree,
) -> Vec<(String, Tree)> {
    let mut members: Vec<(String, Tree)> = members_of(recorded, part)
        .into_iter()
        .map(|(name, member)| (name, member.clone()))
        .collect();
    // `HELD_CALL_REFUSED_EVENT` and the like are facts about a held call.
    let is_held_call = kind.starts_with("HELD_") && !kind.starts_with("HELD_CALL_");
    for (name, _) in &mut members {
        if is_held_call && name == "id" {
            "text".clone_into(name);
        }
        if name == "kind" && recorded.contains_key("step_kind") {
            "step_kind".clone_into(name);
        }
    }
    if let Some((_, public)) = PUBLIC_MEMBERS.iter().find(|(of, _)| *of == kind) {
        members.retain(|(name, _)| public.contains(&name.as_str()));
    }
    if is_held_call {
        members.retain(|(name, _)| name == "text");
    }
    for (_, name, variant) in MEMBERS_OF_THE_VARIANT.iter().filter(|(of, ..)| *of == kind) {
        members.push(((*name).to_owned(), Tree::Token((*variant).to_owned())));
    }
    members
}

/// Whether the member `name` of the recorded object has no counterpart among `members`, by plan.
fn is_not_compared(recorded: &Map<String, Value>, members: &[(String, Tree)], name: &str) -> bool {
    let text = |name: &str| recorded.get(name).and_then(Value::as_str).unwrap_or("");
    let is_missing = members.iter().all(|(found, _)| found != name);
    let is_reason = recorded.contains_key("code") && recorded.contains_key("retry");
    match name {
        "detail" => OWN_DETAILS.contains(&text("kind")) || OWN_DETAILS.contains(&text("code")),
        // `retry()` is a method of each reason here, and `code()` one of a reason with one code.
        "retry" => is_reason && is_missing,
        "code" => is_reason && is_missing && text("code") == text("kind"),
        // The words of a state are its `Display` here.
        "text" => is_missing,
        _ => false,
    }
}

/// The differences of an object that this client writes in another form than the record, or `None` for each other one.
fn in_another_form(
    kind: &str,
    recorded: &Map<String, Value>,
    found: &Tree,
    at: &str,
) -> Option<Vec<String>> {
    let member = |name: &str, value: Option<&Tree>| {
        let at = format!("{at}.{name}");
        Some(match value {
            Some(value) => differences_between(&recorded[name], value, &at),
            None => vec![format!("{at}: the {kind} is {found:?}")],
        })
    };
    match kind {
        _ if HOLDERS_OF_A_REASON.contains(&kind) && !part_of_kind(kind, found).1 => {
            member("reason", inside(found, &["Err"]))
        }
        // A read answers a `Result`.
        "FOUND" => member("value", inside(found, &["Ok"])),
        "NOT_READ" => member(
            "reason",
            inside(found, &["Err", "NotRead"]).or_else(|| inside(found, &["Err"])),
        ),
        "NOT_COMPLETED" => {
            let ended = inside(found, &["Some"])
                .or_else(|| inside(found, &["Ok", "Ended"]))
                .unwrap_or(found);
            let reason = match inside(ended, &["Err", "NotCompleted"]) {
                Some(Tree::Record(_, members)) => members.iter().find(|(name, _)| name == "reason"),
                _ => None,
            };
            member("reason", reason.map(|(_, reason)| reason))
        }
        // The outcome of a step in its state is an `Option` of a `Result`.
        "COMPLETED" if name_of(found) == Some("Some") => {
            member("value", inside(found, &["Some", "Ok"]))
        }
        // A step answers a `Result`. The end of a watched run stands inside the `Result` of the watch.
        "COMPLETED" | "OK" if name_of(found) == Some("Ok") => member(
            "value",
            inside(found, &["Ok", "Ended", "Ok"]).or_else(|| inside(found, &["Ok"])),
        ),
        // The `Debug` text of a started child has no run: the test gives the run itself.
        "CHILD_PENDING" => member("run", Some(found)),
        // The kind of a name is a member here.
        "TASK" | "WORKFLOW" if name_of(found) == Some("NamedTarget") => {
            let Tree::Record(_, members) = found else {
                return None;
            };
            let part = |name: &str| {
                members
                    .iter()
                    .find(|(of, _)| of == name)
                    .map(|(_, part)| part)
            };
            let mut differences = member("name", part("name"))?;
            differences.extend(member("kind", part("kind"))?);
            Some(differences)
        }
        "SUBJECT_NOT_ENDED" if is_absent(found) => Some(Vec::new()),
        "VALUE_ERASED" if name_of(found) == Some("Erased") => Some(Vec::new()),
        "NO_SOURCE_LOCATION" => member("cause", Some(found)),
        "END_HOOKS_STARTED" => member("runs", Some(found)),
        // The signal and its answer are one object.
        "SIGNALED" => member("sent", Some(found)),
        // The `Debug` text of a reference is its id. The names of the definition are methods.
        "TASK_RUN_REF" | "DURABLE_RUN_REF" | "GRAPH_RUN_REF" => {
            let (part, has_kind) = part_of_kind(kind, found);
            member("id", has_kind.then_some(part))
        }
        _ => None,
    }
}

fn differences_of_object(recorded: &Map<String, Value>, found: &Tree, at: &str) -> Vec<String> {
    let kind = recorded.get("kind").and_then(Value::as_str);
    if let Some(differences) = kind.and_then(|kind| in_another_form(kind, recorded, found, at)) {
        return differences;
    }
    let (part, has_kind) = match kind {
        Some(kind) => part_of_kind(kind, found),
        None => (found, true),
    };
    let kind = kind.unwrap_or("");
    let mut differences = Vec::new();
    if !has_kind {
        differences.push(format!("{at}: the kind {kind} is {part:?}"));
    }
    let members = members_in_recorded_form(kind, recorded, part);
    for (name, value) in recorded.iter().filter(|(name, _)| *name != "kind") {
        if is_not_compared(recorded, &members, name) {
            continue;
        }
        match members.iter().find(|(found, _)| found == name) {
            Some((_, member)) => {
                differences.extend(differences_between(value, member, &format!("{at}.{name}")));
            }
            None if value.is_null() => {}
            None => differences.push(format!("{at}.{name}: {value} is missing")),
        }
    }
    for (name, member) in &members {
        if !recorded.contains_key(name) && !is_absent(member) {
            differences.push(format!("{at}.{name}: {member:?} is not in the record"));
        }
    }
    differences
}

/// `recorded` with no `detail`: the core gives a durable body no text, and each client writes its own.
pub(super) fn without_details(recorded: &Value) -> Value {
    match recorded {
        Value::Object(members) => members
            .iter()
            .filter(|(name, _)| *name != "detail")
            .map(|(name, member)| (name.clone(), without_details(member)))
            .collect::<Map<_, _>>()
            .into(),
        Value::Array(items) => items.iter().map(without_details).collect(),
        leaf => leaf.clone(),
    }
}

/// `found` with no `detail`, as [`without_details`].
pub(super) fn tree_without_details(found: Tree) -> Tree {
    let each = |parts: Vec<Tree>| parts.into_iter().map(tree_without_details).collect();
    match found {
        Tree::Record(name, members) => Tree::Record(
            name,
            members
                .into_iter()
                .filter(|(name, _)| name != "detail")
                .map(|(name, member)| (name, tree_without_details(member)))
                .collect(),
        ),
        Tree::Tuple(name, parts) => Tree::Tuple(name, each(parts)),
        Tree::List(parts) => Tree::List(each(parts)),
        leaf @ (Tree::Map(_) | Tree::Text(_) | Tree::Token(_)) => leaf,
    }
}

/// The differences between the recorded outcome and `found`, each with the path of its member. Empty: the same outcome.
pub(super) fn differences_between(recorded: &Value, found: &Tree, at: &str) -> Vec<String> {
    match recorded {
        Value::Object(recorded) => differences_of_object(recorded, found, at),
        Value::Array(items) => {
            // An event of a history is a pair with its time in Python.
            if let (Tree::Record(name, members), [at_time, event]) = (found, items.as_slice())
                && name == "HistoryRow"
                && let [(_, time), (_, row)] = members.as_slice()
            {
                let mut differences = differences_between(at_time, time, &format!("{at}.at"));
                differences.extend(differences_between(event, row, &format!("{at}.event")));
                return differences;
            }
            let mut list = found;
            // A tuple with one part is a list with one item, and no wrapper.
            while let Some(part) = inner(list).filter(|_| name_of(list) != Some("")) {
                list = part;
            }
            match list {
                Tree::List(parts) | Tree::Tuple(_, parts) if parts.len() == items.len() => items
                    .iter()
                    .zip(parts)
                    .enumerate()
                    .flat_map(|(index, (item, part))| {
                        differences_between(item, part, &format!("{at}[{index}]"))
                    })
                    .collect(),
                _ => vec![format!("{at}: {} items are {list:?}", items.len())],
            }
        }
        Value::Null if is_absent(found) => Vec::new(),
        Value::Null => vec![format!("{at}: null is {found:?}")],
        leaf if is_same_leaf(leaf, found) => Vec::new(),
        leaf => vec![format!("{at}: {leaf} is {found:?}")],
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::super::debug_tree::tree_of;
    use super::*;

    fn differences(recorded: &Value, found: &str) -> Vec<String> {
        differences_between(recorded, &tree_of(found), "outcome")
    }

    #[test]
    fn a_variant_that_holds_its_struct_is_the_recorded_object() {
        let recorded = json!({"kind": "SENT", "already_sent": false, "run": {"kind": "TASK_RUN_REF", "id": "x"}, "end": null});
        let found = r#"Ok(Sent(Sent { already_sent: false, run: TaskRunRef(x), end: None }))"#;
        assert_eq!(differences(&recorded, found), Vec::<String>::new());
    }

    #[test]
    fn an_answer_of_a_durable_body_is_the_recorded_object_in_its_own_form() {
        let same = [
            (
                json!({"kind": "NOT_SENT", "reason": {"kind": "RUN_LIMIT_FULL", "limit": "x"}}),
                r#"Err(RunLimitFull(RunLimitFull { limit: "x" }))"#,
            ),
            (
                json!({"kind": "FIRST", "member": "waited", "answer": {"kind": "COMPLETED", "value": 1}}),
                r#"First { member: "waited", answer: Ok(Ended(Ok(1))) }"#,
            ),
            (
                json!([{"kind": "COMPLETED", "value": 1}]),
                "First((Ok(1),))",
            ),
            (
                json!({"kind": "WORKFLOW", "name": "x"}),
                r#"NamedTarget { kind: Workflow, name: "x" }"#,
            ),
            (json!(null), "()"),
        ];
        for (recorded, found) in same {
            assert_eq!(
                differences(&recorded, found),
                Vec::<String>::new(),
                "{found}"
            );
        }
        assert_eq!(
            differences(
                &json!({"kind": "WORKFLOW", "name": "x"}),
                r#"NamedTarget { kind: Task, name: "x" }"#
            ),
            [r#"outcome.kind: "WORKFLOW" is Token("Task")"#]
        );
        assert_eq!(
            differences(
                &json!({"kind": "FIRST", "member": "signal", "answer": 1}),
                r#"First { member: "waited", answer: 1 }"#
            ),
            [r#"outcome.member: "signal" is Text("waited")"#]
        );
    }

    #[test]
    fn a_detail_goes_away_at_every_depth() {
        let recorded = json!({"kind": "A", "detail": "x", "parts": [{"detail": "y", "n": 1}]});
        assert_eq!(
            without_details(&recorded),
            json!({"kind": "A", "parts": [{"n": 1}]})
        );
        let found = tree_without_details(tree_of(
            r#"Err(A { detail: "z", parts: [B { detail: "z", n: 1 }] })"#,
        ));
        assert_eq!(found, tree_of("Err(A { parts: [B { n: 1 }] })"));
    }

    #[test]
    fn a_time_a_number_and_a_code_are_equal_in_their_own_form() {
        let recorded = json!({"at": 1_767_323_045_678_i64, "bytes": "MQ==", "priority": 3, "code": "RUN_LIMIT_FULL", "share": 1.0});
        let found = "{\"at\": 2026-01-02T03:04:05.678901Z, \"bytes\": [49], \"priority\": Priority(3), \"code\": RunLimitFull, \"share\": 1}";
        assert_eq!(differences(&recorded, found), Vec::<String>::new());
    }

    #[test]
    fn each_difference_has_the_path_of_its_member() {
        let recorded = json!({"kind": "PAGE", "value": [{"kind": "OPEN", "text": "a"}, {"kind": "ENDED", "text": "b"}]});
        let found =
            r#"Page { value: [Open { text: "z" }, Paused { text: "b", why: "c" }], more: true }"#;
        assert_eq!(
            differences(&recorded, found),
            [
                r#"outcome.value[0].text: "a" is Text("z")"#,
                r#"outcome.value[1]: the kind ENDED is Record("Paused", [("text", Text("b")), ("why", Text("c"))])"#,
                r#"outcome.value[1].why: Text("c") is not in the record"#,
                r#"outcome.more: Token("true") is not in the record"#,
            ]
        );
        assert_eq!(
            differences(&json!([1, 2]), "[1]"),
            [r#"outcome: 2 items are List([Token("1")])"#]
        );
        assert_eq!(
            differences(&Value::Null, "Some(1)"),
            [r#"outcome: null is Tuple("Some", [Token("1")])"#]
        );
    }
}
