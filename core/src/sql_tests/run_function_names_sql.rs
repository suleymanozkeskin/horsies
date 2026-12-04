//! The run names of migration 1036
//! (`core/migrations/1036_run_function_names.sql`).
//!
//! - After the whole chain, no function, row type, function call or notify
//!   channel keeps a workflow name. The one function whose name keeps the
//!   word is `horsies_monitoring_workflow_names`: "workflow" there names the
//!   registered workflow, not a run.
//! - The channels that the core listens on are the channels that the run
//!   status trigger owes (`horsies_owe_notice`, migration 1034; a drain of
//!   the owed notices sends them): the done channel of the wait for a run
//!   end, and, with the `web` feature, the channel of the run topic of the
//!   web events.
//! - The lineage kind of a send that is not a rerun is `ORIGINAL`: the
//!   enqueue refuses the old value `FIRST_RUN`.

use std::collections::HashSet;
use std::time::Duration;

use tokio_postgres::error::SqlState;
use uuid::Uuid;

use super::baseline_sql::ACTIVE_RUN_SQL;
use super::harness::{describe, BaselineDatabase};
use crate::broker::process_listener::RUN_DONE_CHANNEL;
#[cfg(feature = "web")]
use crate::web::CHANNEL_TOPICS;

/// A name that holds the word `workflow`, `workflows` or `subworkflow`
/// between underscores or at an end (a POSIX regular expression).
const WORKFLOW_WORD: &str = "(^|_)(sub)?workflows?(_|$)";

/// The function that keeps the word.
const KEPT_FUNCTION: &str = "horsies_monitoring_workflow_names";

/// The two old names whose "run" was a claim of a task: they hold no
/// workflow word.
const OLD_CLAIM_NAMES: [&str; 2] = ["horsies_cancelled_runs", "horsies_run_claim_states"];

/// The web topic of the run status channel.
#[cfg(feature = "web")]
const RUN_TOPIC: &str = "workflows";

/// The time the session waits for the notifications of the run writes.
const NOTIFY_WAIT: Duration = Duration::from_millis(500);

/// The public functions whose name is an old name.
const OLD_FUNCTION_NAMES_SQL: &str = "
    SELECT proname::text FROM pg_proc
    WHERE pronamespace = 'public'::regnamespace AND (proname ~ $1 OR proname = ANY($2))
";

/// The public types whose name holds the word.
const OLD_TYPE_NAMES_SQL: &str = "
    SELECT typname::text FROM pg_type
    WHERE typnamespace = 'public'::regnamespace AND typname ~ $1
";

/// The run row type of the advance.
const RUN_ROW_TYPE_SQL: &str = "
    SELECT typname::text FROM pg_type
    WHERE typnamespace = 'public'::regnamespace AND typname = 'horsies_run_advance_row'
";

/// Each call `<name>(` of an old name in the body of a public function, as
/// `<caller> calls <name>`.
const OLD_NAME_CALLS_SQL: &str = r"
    SELECT DISTINCT p.proname::text || ' calls ' || called[1]
    FROM pg_proc AS p, regexp_matches(p.prosrc, '(horsies_[a-z0-9_]+)\(', 'g') AS called
    WHERE p.pronamespace = 'public'::regnamespace
      AND (called[1] ~ $1 OR called[1] = ANY($2))
      AND called[1] <> $3
";

/// The channel of each `pg_notify('<channel>', ...)` and each
/// `horsies_owe_notice('<channel>', ...)` (migration 1034) in the body of a
/// public function.
const NOTIFY_CHANNELS_SQL: &str = r"
    SELECT DISTINCT channel[1]
    FROM pg_proc AS p,
        regexp_matches(p.prosrc, '(?:pg_notify|horsies_owe_notice)\(\s*''([a-z_]+)''', 'g') AS channel
    WHERE p.pronamespace = 'public'::regnamespace
";

/// An unkeyed first send of one new task (`$1`) with the lineage kind `$2`.
const SEND_WITH_LINEAGE_SQL: &str = "SELECT outcome FROM horsies_enqueue_task(
    $1::uuid, 'names.task', 'q_names', 100, '{}', NULL, 'ISOLATED', 'forever', TRUE, 3, NULL, now(), 'NOW', NULL,
    NULL, 1::smallint, sha256('names'::bytea), $2::text, NULL, NULL, 'UNKEYED', NULL, NULL, NULL,
    'FIRST', 'NO_CARRIER', NULL, NULL, build_release_line())";

/// The first column of each row of `query`, as a set.
async fn names(
    client: &tokio_postgres::Client,
    query: &str,
    parameters: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> HashSet<String> {
    client
        .query(query, parameters)
        .await
        .unwrap_or_else(|error| panic!("{query}: {}", describe(&error)))
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect()
}

/// After the whole chain, the only function whose name holds the word is
/// the kept one, no old claim name remains, no type holds the word, no
/// function body calls an old name, and no function sends on a channel that
/// holds the word. The run row type and the done channel are there.
#[tokio::test]
async fn no_function_type_call_or_channel_keeps_an_old_name() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let old_claim_names: Vec<&str> = OLD_CLAIM_NAMES.to_vec();
    assert_eq!(
        names(
            client,
            OLD_FUNCTION_NAMES_SQL,
            &[&WORKFLOW_WORD, &old_claim_names]
        )
        .await,
        HashSet::from([KEPT_FUNCTION.to_owned()])
    );
    assert_eq!(
        names(client, OLD_TYPE_NAMES_SQL, &[&WORKFLOW_WORD]).await,
        HashSet::new()
    );
    assert_eq!(
        names(client, RUN_ROW_TYPE_SQL, &[]).await,
        HashSet::from(["horsies_run_advance_row".to_owned()])
    );
    assert_eq!(
        names(
            client,
            OLD_NAME_CALLS_SQL,
            &[&WORKFLOW_WORD, &old_claim_names, &KEPT_FUNCTION],
        )
        .await,
        HashSet::new()
    );
    let channels = names(client, NOTIFY_CHANNELS_SQL, &[]).await;
    assert_eq!(channels_with_the_word(&channels), Vec::<String>::new());
    assert!(
        channels.contains(RUN_DONE_CHANNEL),
        "{RUN_DONE_CHANNEL}: {channels:?}"
    );
}

/// The channels of `channels` that hold the word `workflow`, `workflows` or
/// `subworkflow` between underscores or at an end, sorted.
fn channels_with_the_word(channels: &HashSet<String>) -> Vec<String> {
    let mut holding: Vec<String> = channels
        .iter()
        .filter(|channel| {
            channel
                .split('_')
                .any(|word| matches!(word, "workflow" | "workflows" | "subworkflow"))
        })
        .cloned()
        .collect();
    holding.sort();
    holding
}

/// The notifications of one run, inserted ACTIVE and then updated to
/// COMPLETED, in a session that listens on `channels`, with a drain of the
/// owed notices after each write; and the run id. The insert and the update
/// each owe the same status notice (channel and run id). One drain sends
/// equal notices of its transaction once (`horsies_send_owed_notices`,
/// migration 1034), so a drain after each write sends each of them.
async fn notifications_of_a_run(channels: &[&str]) -> (Vec<(String, String)>, String) {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    for channel in channels {
        client
            .batch_execute(&format!("LISTEN {channel}"))
            .await
            .unwrap_or_else(|error| panic!("LISTEN {channel}: {}", describe(&error)));
    }
    let run_id = Uuid::new_v4();
    let _inserted = client
        .execute(ACTIVE_RUN_SQL, &[&run_id])
        .await
        .unwrap_or_else(|error| panic!("insert the run: {}", describe(&error)));
    let _taken_after_the_insert = session.drain_owed_notices().await;
    let _updated = client
        .execute(
            "UPDATE horsies_runs SET status = 'COMPLETED', completed_at = now() WHERE id = $1",
            &[&run_id],
        )
        .await
        .unwrap_or_else(|error| panic!("complete the run: {}", describe(&error)));
    let _taken_after_the_update = session.drain_owed_notices().await;
    tokio::time::sleep(NOTIFY_WAIT).await;
    (session.take_notifications(), run_id.to_string())
}

/// A session that listens on the done channel of the core gets the done
/// notice of a run that ends, with the run id.
#[tokio::test]
async fn the_core_listens_on_the_run_done_channel() {
    let (notifications, id) = notifications_of_a_run(&[RUN_DONE_CHANNEL]).await;
    assert_eq!(notifications, vec![(RUN_DONE_CHANNEL.to_owned(), id)]);
}

/// A session that listens on every channel of the web events gets the
/// status notice of a run insert and of its update on the channel of the run
/// topic, each with the run id.
#[cfg(feature = "web")]
#[tokio::test]
async fn the_web_events_listen_on_the_run_status_channel() {
    let run_status_channel = CHANNEL_TOPICS
        .iter()
        .find_map(|(channel, topic)| (*topic == RUN_TOPIC).then_some(*channel))
        .expect("the web events have a run topic");
    let channels: Vec<&str> = CHANNEL_TOPICS.iter().map(|(channel, _)| *channel).collect();
    let (notifications, id) = notifications_of_a_run(&channels).await;
    assert_eq!(
        notifications,
        vec![
            (run_status_channel.to_owned(), id.clone()),
            (run_status_channel.to_owned(), id),
        ]
    );
}

/// The enqueue refuses the lineage kind `FIRST_RUN` as an unknown lineage
/// kind, and inserts the send of the lineage kind `ORIGINAL`.
#[tokio::test]
async fn the_enqueue_refuses_first_run_and_takes_original() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    let refused = client
        .query_one(SEND_WITH_LINEAGE_SQL, &[&Uuid::new_v4(), &"FIRST_RUN"])
        .await
        .expect_err("the enqueue refuses the lineage kind FIRST_RUN");
    assert_eq!(
        refused.code(),
        Some(&SqlState::INVALID_PARAMETER_VALUE),
        "{}",
        describe(&refused)
    );
    assert_eq!(
        refused.as_db_error().map(|error| error.message()),
        Some("horsies_enqueue_task: unknown lineage kind")
    );
    let sent = client
        .query_one(SEND_WITH_LINEAGE_SQL, &[&Uuid::new_v4(), &"ORIGINAL"])
        .await
        .unwrap_or_else(|error| {
            panic!("send with the lineage kind ORIGINAL: {}", describe(&error))
        });
    assert_eq!(sent.get::<_, String>(0), "INSERTED");
}
