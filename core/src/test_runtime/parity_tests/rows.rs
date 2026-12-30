//! The rows that a program left, as the parity test compares them.
//!
//! An id, a time and a count of claims say nothing about a rule, so they are not
//! read: a run has the name of its definition. A row is one text line, and the
//! lines of one kind are in an order that no timing changes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_store::test_support::step_values::step_values;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use tokio_postgres::{Client, Row};
use uuid::Uuid;

use perennial_core_model::catalog::{QuarantineReason, RunEndKind, SeatEndCode, WorkflowRunState};
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::feed::packed::{decode_group, PackedEvent};

/// The kinds of rows that the test compares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Fact {
    /// How the run of the program ended.
    End,
    /// Each attempt of each task run.
    Attempts,
    /// Each workflow run of the tree.
    WorkflowRuns,
    /// Each step of each workflow run.
    Steps,
    /// How the wake-ups of each workflow run ended.
    WakeUps,
    /// The events of the feed about the runs.
    Events,
    /// The lines that the task bodies wrote.
    Bodies,
}

/// The rows of one program on one side.
pub(super) type Rows = BTreeMap<Fact, Vec<String>>;

/// The runs of a program: `$1` is the id of its task run or of its root workflow
/// run.
const TREE: &str = "\
    WITH runs AS ( \
        SELECT r.*, w.name FROM perennial.perennial_workflow_runs r \
        JOIN perennial.perennial_workflow_versions v USING (workflow_version_id) \
        JOIN perennial.perennial_workflows w USING (workflow_id) \
        WHERE r.root_workflow_run_id = $1 \
    ), tasks AS ( \
        SELECT t.*, n.name FROM perennial.perennial_task_runs t \
        JOIN perennial.perennial_task_names n USING (task_name_id) \
        WHERE t.id = $1 OR t.workflow_run_id IN (SELECT id FROM runs) \
    ) ";

/// Reads the rows of the program whose run is `run` and whose bodies wrote to
/// `log`.
pub(super) async fn read(client: &Client, run: Uuid, log: &Path) -> Rows {
    BTreeMap::from([
        (Fact::End, vec![end_of(client, run).await]),
        (Fact::Attempts, attempts(client, run).await),
        (Fact::WorkflowRuns, workflow_runs(client, run).await),
        (Fact::Steps, steps(client, run).await),
        (Fact::WakeUps, wake_ups(client, run).await),
        (Fact::Events, events(client, run).await),
        (Fact::Bodies, sorted(lines_of(log))),
    ])
}

/// The lines that the bodies wrote to `log`; none while it does not exist.
pub(super) fn lines_of(log: &Path) -> Vec<String> {
    match std::fs::read_to_string(log) {
        Ok(text) => text.lines().map(str::to_owned).collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("read {}: {error}", log.display()),
    }
}

/// Whether the run `run` ended, or its engine stopped it in a quarantine.
pub(super) async fn has_ended(client: &Client, run: Uuid) -> bool {
    client
        .query_one(
            "SELECT EXISTS ( \
                 SELECT FROM perennial.perennial_task_run_ends WHERE task_run_id = $1 \
             ) OR EXISTS ( \
                 SELECT FROM perennial.perennial_workflow_runs WHERE id = $1 \
                     AND (ended_at IS NOT NULL OR quarantine_reason IS NOT NULL) \
             )",
            &[&run],
        )
        .await
        .expect("read whether the run ended")
        .get(0)
}

fn sorted(mut lines: Vec<String>) -> Vec<String> {
    lines.sort_unstable();
    lines
}

/// The rows of `sql` over the runs of the program `run` ([`TREE`]), as lines.
async fn lines(
    client: &Client,
    run: Uuid,
    sql: &str,
    line: impl Fn(&Row) -> String,
) -> Vec<String> {
    client
        .query(&format!("{TREE}{sql}"), &[&run])
        .await
        .unwrap_or_else(|error| panic!("read the rows of a program: {error}: {sql}"))
        .iter()
        .map(line)
        .collect()
}

/// The text of an optional column.
fn or_none(text: Option<String>) -> String {
    text.unwrap_or_else(|| "none".to_owned())
}

/// How the run of the program ended: its end and its code, or its state and the
/// reason of its quarantine. A task run that did not end has no row.
async fn end_of(client: &Client, run: Uuid) -> String {
    let of_task = lines(
        client,
        run,
        "SELECT e.outcome, c.code FROM perennial.perennial_task_run_ends e \
         LEFT JOIN perennial.perennial_error_codes c USING (error_code_id) WHERE e.task_run_id = $1",
        |row| with_code(outcome_of(row.get(0)), row.get(1)),
    )
    .await;
    let of_workflow = lines(
        client,
        run,
        "SELECT state, quarantine_reason FROM runs WHERE id = $1",
        |row| {
            with_code(
                state_of(row.get(0)),
                row.get::<_, Option<i16>>(1).map(reason_of),
            )
        },
    )
    .await;
    or_none(of_task.into_iter().chain(of_workflow).next())
}

fn with_code(end: String, code: Option<String>) -> String {
    match code {
        Some(code) => format!("{end} {code}"),
        None => end,
    }
}

fn outcome_of(code: i16) -> String {
    let known = RunEndKind::from_db_code(code).expect("an outcome");
    known.as_str().to_owned()
}

fn state_of(code: i16) -> String {
    let known = WorkflowRunState::from_db_code(code).expect("a state");
    known.as_str().to_owned()
}

fn reason_of(code: i16) -> String {
    let known = QuarantineReason::from_db_code(code).expect("a reason");
    known.as_str().to_owned()
}

fn seat_end_of(code: i16) -> String {
    let known = SeatEndCode::from_db_code(code).expect("a seat end code");
    known.as_str().to_owned()
}

/// How the child process of a seat ended, when the seat end follows its exit.
fn exit_of(kind: Option<i16>, value: Option<i32>) -> String {
    match (kind, value) {
        (None, _) => "no exit of its child".to_owned(),
        (Some(kind), value) => format!("child exit {kind} with {value:?}"),
    }
}

/// The attempts of the task runs. The message of a body's own end is compared; a
/// message about a lost child names its process.
async fn attempts(client: &Client, run: Uuid) -> Vec<String> {
    let sql = "SELECT t.name, t.step_seq, a.attempt, a.ended_how, a.ended_by, a.exit_kind, \
                      a.exit_value, c.code, a.outcome, a.error_message, \
                      encode(a.result, 'escape') AS result \
               FROM ( \
                   SELECT task_run_id, attempt, ended_how, ended_by, exit_kind, exit_value, \
                          error_code_id, NULL::smallint AS outcome, error_message, \
                          NULL::bytea AS result \
                   FROM perennial.perennial_task_run_superseded_attempts \
                   UNION ALL \
                   SELECT task_run_id, final_attempt, ended_how, ended_by, exit_kind, exit_value, \
                          error_code_id, outcome, error_message, result \
                   FROM perennial.perennial_task_run_ends \
               ) a \
               JOIN tasks t ON t.id = a.task_run_id \
               LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = a.error_code_id \
               ORDER BY t.name, t.step_seq, a.attempt";
    lines(client, run, sql, |row| {
        let outcome: Option<i16> = row.get("outcome");
        let ended_how: Option<i16> = row.get("ended_how");
        let is_end_of_body = ended_how == Some(SeatEndCode::BodyEnded.to_db_code());
        let message: Option<String> = row.get("error_message");
        format!(
            "{} of step {:?}, attempt {:?}: {}, {}, ended by {}, {}, code {}, message {}, result {}",
            row.get::<_, String>("name"),
            row.get::<_, Option<i32>>("step_seq"),
            row.get::<_, Option<i16>>("attempt"),
            outcome.map_or_else(|| "retried".to_owned(), outcome_of),
            or_none(ended_how.map(seat_end_of)),
            row.get::<_, i16>("ended_by"),
            exit_of(row.get("exit_kind"), row.get("exit_value")),
            or_none(row.get("code")),
            or_none(message.filter(|_text| is_end_of_body)),
            or_none(row.get("result")),
        )
    })
    .await
}

async fn workflow_runs(client: &Client, run: Uuid) -> Vec<String> {
    let sql = "SELECT name, state, quarantine_reason, ending_cause, open_steps, failed_steps, \
                      wake_up_crash_count, wake_up_suspect_count, wake_up_placement, \
                      encode(result_or_error, 'escape') AS result \
               FROM runs ORDER BY depth, name";
    lines(client, run, sql, |row| {
        format!(
            "{}: {}, quarantine {}, ending cause {:?}, open steps {}, failed steps {}, crashes {}, \
             suspicions {}, placement {}, result {}",
            row.get::<_, String>("name"),
            state_of(row.get("state")),
            or_none(row.get::<_, Option<i16>>("quarantine_reason").map(reason_of)),
            row.get::<_, Option<i16>>("ending_cause"),
            row.get::<_, i32>("open_steps"),
            row.get::<_, i32>("failed_steps"),
            row.get::<_, i16>("wake_up_crash_count"),
            row.get::<_, i16>("wake_up_suspect_count"),
            row.get::<_, i16>("wake_up_placement"),
            or_none(row.get("result")),
        )
    })
    .await
}

async fn steps(client: &Client, run: Uuid) -> Vec<String> {
    let sql = concat!(
        "SELECT r.name, s.step_seq, s.kind, s.state, o.outcome_kind, c.code \
               FROM runs r \
               JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id \
               LEFT JOIN ",
        step_values!(),
        " o ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
               LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = o.error_code_id \
               ORDER BY r.depth, r.name, s.step_seq"
    );
    lines(client, run, sql, |row| {
        format!(
            "{} step {}: kind {}, state {}, outcome {:?}, code {}",
            row.get::<_, String>("name"),
            row.get::<_, i32>("step_seq"),
            row.get::<_, i16>("kind"),
            row.get::<_, i16>("state"),
            row.get::<_, Option<i16>>("outcome_kind"),
            or_none(row.get("code")),
        )
    })
    .await
}

/// Whether the run of a wake-up that ended with `end` goes on in its next one, for
/// no other cause than the work that was there.
fn goes_on(end: SeatEndCode) -> bool {
    [
        SeatEndCode::Suspended,
        SeatEndCode::ReArmed,
        SeatEndCode::Yielded,
    ]
    .contains(&end)
}

/// The ends of the wake-ups of each workflow run, in their order. How many
/// wake-ups went on in a row is timing: a wake-up takes the work that is there. So
/// such a row of wake-ups is one line.
async fn wake_ups(client: &Client, run: Uuid) -> Vec<String> {
    let sql = "SELECT r.name, w.ended_how, w.exit_kind, w.exit_value \
               FROM runs r \
               JOIN perennial.perennial_workflow_run_wake_ups w ON w.workflow_run_id = r.id \
               ORDER BY r.depth, r.name, w.wake_up_generation";
    let mut ends = lines(client, run, sql, |row| {
        let name: String = row.get("name");
        let end = SeatEndCode::from_db_code(row.get("ended_how")).expect("a seat end code");
        match goes_on(end) {
            true => format!("{name}: goes on"),
            false => format!(
                "{name}: {}, {}",
                end.as_str(),
                exit_of(row.get("exit_kind"), row.get("exit_value"))
            ),
        }
    })
    .await;
    ends.dedup_by(|next, end| next == end && next.ends_with("goes on"));
    ends
}

/// The kinds and the codes of the feed events about the runs of the program. Two
/// tasks that run at once end in any order, so the lines are sorted. The ends of
/// the wake-ups are not here ([`wake_ups`]).
async fn events(client: &Client, run: Uuid) -> Vec<String> {
    let names = names_of_the_runs(client, run).await;
    let groups = client
        .query(
            "SELECT event_count, events FROM perennial.perennial_feed_events \
             UNION ALL \
             SELECT event_count, events FROM perennial.perennial_feed_pending",
            &[],
        )
        .await
        .expect("read the feed");
    let of_the_runs = groups
        .iter()
        .flat_map(|group| {
            decode_group(group.get("events"), group.get("event_count")).expect("a feed group")
        })
        .filter(|event| event.kind != FeedEventKind::WakeUpEnded)
        .filter_map(|event| event_line(&event, &names))
        .collect();
    sorted(of_the_runs)
}

/// The line of `event` when it is about one of the runs `names`. Pure.
fn event_line(event: &PackedEvent, names: &HashMap<Uuid, String>) -> Option<String> {
    let name = names.get(&event.subject?)?;
    Some(format!(
        "{name}: {:?}, code {}, detail {}",
        event.kind, event.code, event.detail
    ))
}

/// The name of each task run and of each workflow run of the program.
async fn names_of_the_runs(client: &Client, run: Uuid) -> HashMap<Uuid, String> {
    let sql = format!("{TREE}SELECT id, name FROM tasks UNION ALL SELECT id, name FROM runs");
    client
        .query(&sql, &[&run])
        .await
        .expect("read the names of the runs")
        .iter()
        .map(|row| (row.get("id"), row.get("name")))
        .collect()
}
