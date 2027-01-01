//! Tests of the start of one workflow run whose retention class comes from what the
//! process remembers of the registry, when a deploy changes that class. The rule is the
//! one of the sends ([`crate::client::operation_tests::sends_remembered_options`]): every copy of one call writes
//! one class or nothing, and a repeat looks for the first copy where that copy is.
//!
//! The key of the workflow runs is the id with the retention class. So a repeat that looks
//! with another class than its first copy does not find it, and writes the run again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::FutureExt;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::operation_tests::sends_remembered_options::{
    answer_of, causes_of_no_write, lost_and_repeated, lost_before_any_write, refusal_of_the_repeat,
    repeated_by_its_text, text_of_the_lost_call, PAST_THE_WINDOW_OF_AN_ID,
};
use crate::client::operation_tests::wire_sends_test_support::{
    call, client_under, run_of, whole, workflow_item,
};
use crate::client::operation_tests::wire_support::answered;
use crate::client::ClientCore;
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::GRAPH;
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::caught_future::{caught, Panicked};
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind, WorkflowForm,
};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::refusal::{Failure, RefusalCode, RefusalKind, WhyUnknown};
use perennial_core_operations::operations::commands::test_kit::{seam_of, LostReplyHooks};
use perennial_core_operations::operations::sends::workflow_start::{
    StartWorkflow, StartWorkflowItemOutcome,
};
use perennial_core_operations::operations::wire::families::sends::resolve::workflow_default_retention_class_id;
use perennial_core_operations::operations::{dispatch, CallMode, CoreOperation};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};

/// The retention of the second workflow class of a harness: the class of each deploy.
const DEPLOYED: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Workflow,
    kind: RetentionKind::Period { days: 30 },
};

/// The wire name of the start of one workflow run.
const START: &str = "start_workflow";

/// The log line of a start whose one statement wrote nothing.
const START_WROTE_NOTHING: &str = "the one statement of a start wrote nothing";

/// A database with the workflow [`GRAPH`] in the class of the harness, and the id of the
/// class of [`DEPLOYED`], which no version has.
async fn harness() -> (GraphTestHarness, i16) {
    let config = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH))
        .with_workflow_class_below(DEPLOYED.kind);
    let h = GraphTestHarness::new(config).await;
    let deployed = *h
        .ids
        .retention_classes
        .get(&DEPLOYED)
        .expect("the class of the deploy");
    assert_ne!(deployed, h.workflow_class_id, "the deploy changes it");
    (h, deployed)
}

/// The arguments of a start of [`GRAPH`] that names no retention.
fn start_with_no_retention(input: &[u8]) -> Value {
    let mut item = workflow_item(whole(input));
    item["retention"] = Value::Null;
    json!({
        "workflow": { "name": GRAPH, "version": 1, "form": { "kind": "graph" } },
        "item": item,
    })
}

/// One start, so that the pool of `client` remembers the class of the version. Gives the
/// retention class of its run.
async fn class_that_the_client_remembers(h: &GraphTestHarness, client: &ClientCore) -> i16 {
    let input = b"{}";
    let args = start_with_no_retention(input);
    let (started, _) = answered(call(client, START, args, input).await);
    class_of(h, run_of(&started["answer"]["item"])).await
}

/// The retention class of the one workflow run with the id `run`.
async fn class_of(h: &GraphTestHarness, run: Uuid) -> i16 {
    h.db.client()
        .query_one(
            "SELECT retention_class_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the class of the run")
        .get(0)
}

/// How many workflow runs have the id `run`.
async fn runs_of(h: &GraphTestHarness, run: Uuid) -> i64 {
    h.db.client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("count the runs with an id")
        .get(0)
}

/// A deploy that gives the version of [`GRAPH`] the retention class `class`.
async fn deploy_the_class(h: &GraphTestHarness, class: i16) {
    let changed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_versions v SET retention_class_id = $1 \
                 FROM perennial.perennial_workflows w \
                 WHERE w.workflow_id = v.workflow_id AND w.name = $2",
                &[&class, &GRAPH],
            )
            .await
            .expect("the deploy of the class");
    assert_eq!(changed, 1, "the deploy changed the version");
}

/// The retention class that the registry has for the version of [`GRAPH`].
async fn class_of_the_registry(h: &GraphTestHarness) -> i16 {
    h.db.client()
        .query_one(
            "SELECT v.retention_class_id FROM perennial.perennial_workflow_versions v \
             JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
             WHERE w.name = $1",
            &[&GRAPH],
        )
        .await
        .expect("the class of the version")
        .get(0)
}

/// The run of the repaired start in the answer `answer` of a repeat.
fn repaired_run(answer: &Value) -> Uuid {
    run_of(&answer["repaired"]["answer"]["answer"]["item"])
}

/// A deploy changed the retention class of the version after the client remembered the
/// old one. The start writes its run in the new class, and its reply is lost until the
/// call gives up. The repeat of the lost call finds that run: one run with the id exists.
#[tokio::test]
async fn the_repeat_of_a_lost_start_finds_the_run_that_was_written_in_the_class_of_a_deploy() {
    let (h, deployed) = harness().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_under(h.db.url(), seam_of(&hooks));
    let remembered = class_that_the_client_remembers(&h, &client).await;
    assert_eq!(remembered, h.workflow_class_id);
    deploy_the_class(&h, deployed).await;
    let input = b"{\"n\":1}";
    let lost = (StartWorkflow::CALL, START);

    let args = start_with_no_retention(input);
    let answer = lost_and_repeated(&client, &hooks, lost, args, input).await;

    assert_eq!(answer["first_call_committed"], true, "{answer}");
    let run = repaired_run(&answer);
    assert_eq!(runs_of(&h, run).await, 1, "one run of the call");
    assert_eq!(class_of(&h, run).await, deployed);
    h.teardown().await;
}

/// Makes each new workflow run of the database a deploy: the transaction that writes the
/// run gives the version of [`GRAPH`] the retention class `class`. So the registry changes
/// after the statement of a start compared it, and before the next try of the same call.
async fn deploy_the_class_with_the_next_run(h: &GraphTestHarness, class: i16) {
    let deploy = format!(
        "CREATE FUNCTION public.deploy_with_the_run() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             UPDATE perennial.perennial_workflow_versions v SET retention_class_id = {class} \
             FROM perennial.perennial_workflows w \
             WHERE w.workflow_id = v.workflow_id AND w.name = '{GRAPH}'; \
             RETURN NULL; \
         END $$; \
         CREATE TRIGGER deploy_with_the_run AFTER INSERT ON perennial.perennial_workflow_runs \
         FOR EACH ROW EXECUTE FUNCTION public.deploy_with_the_run()"
    );
    h.db.client()
        .batch_execute(&deploy)
        .await
        .expect("the deploy with the next run");
}

/// The first try of a start commits its run, and its reply is lost. A deploy changes the
/// retention class of the version before the second try of the same call. The second try
/// finds the run of the first one: the call answers, and one run with the id exists.
#[tokio::test]
async fn the_second_try_of_a_start_finds_its_run_after_a_deploy_between_the_tries() {
    let (h, deployed) = harness().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_under(h.db.url(), seam_of(&hooks));
    let remembered = class_that_the_client_remembers(&h, &client).await;
    deploy_the_class_with_the_next_run(&h, deployed).await;
    let input = b"{\"n\":2}";
    let args = start_with_no_retention(input);
    hooks.arm(StartWorkflow::CALL);

    let reply = AssertUnwindSafe(call(&client, START, args, input))
        .catch_unwind()
        .await;

    let answer = answer_of(reply, "the start");
    assert!(
        hooks.still_armed().is_empty(),
        "the reply of the first try was lost"
    );
    assert_eq!(
        class_of_the_registry(&h).await,
        deployed,
        "the deploy took place"
    );
    let run = run_of(&answer["answer"]["item"]);
    assert_eq!(runs_of(&h, run).await, 1, "one run of the call");
    assert_eq!(
        class_of(&h, run).await,
        remembered,
        "the class that the first try wrote"
    );
    h.teardown().await;
}

/// The first copy of a start with a remembered class committed, and its reply was lost.
/// After that the class of the version does not read: the statement fails. The repeat
/// answers with the run of the first copy. So it looks for the first copy before it reads
/// the registry, and it reads the registry only when it must write.
#[tokio::test]
async fn the_repeat_of_a_lost_start_finds_its_first_copy_before_it_reads_the_registry() {
    let (h, _deployed) = harness().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_under(h.db.url(), seam_of(&hooks));
    let _remembered = class_that_the_client_remembers(&h, &client).await;
    let input = b"{\"n\":3}";
    let lost = (StartWorkflow::CALL, START);
    let args = start_with_no_retention(input);
    let text = text_of_the_lost_call(&client, &hooks, lost, args, input).await;
    let on = Connected::for_test_url(h.db.url()).await;
    h.db.client()
        .batch_execute(
            "ALTER TABLE perennial.perennial_workflow_versions \
             RENAME COLUMN retention_class_id TO gone",
        )
        .await
        .expect("the versions lose the column of their class");
    let read = workflow_default_retention_class_id(&on, StartWorkflow::CALL, GRAPH, 1).await;
    assert!(
        !matches!(
            &read,
            Ok(_)
                | Err(Failure::Refused {
                    kind: RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
                    ..
                })
        ),
        "the read of the class fails, and not because no version is registered: {read:?}"
    );

    let answer = repeated_by_its_text(&client, &text).await;

    assert_eq!(answer["first_call_committed"], true, "{answer}");
    let run = repaired_run(&answer);
    assert_eq!(runs_of(&h, run).await, 1, "one run of the call");
    h.teardown().await;
}

/// The present time of the clock of the database.
async fn db_now(h: &GraphTestHarness) -> DateTime<Utc> {
    h.db.client()
        .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
        .await
        .expect("the clock of the database")
        .get(0)
}

/// A start of [`GRAPH`] that names no retention, made with the class that the registry has
/// now: what a client makes from the class that its pool remembers. The id of its run is of
/// the present time of the database, and `key` is its key.
async fn start_made_with_the_class_of_now(
    h: &GraphTestHarness,
    on: &Connected,
    key: Option<&str>,
) -> StartWorkflow {
    let class = workflow_default_retention_class_id(on, StartWorkflow::CALL, GRAPH, 1)
        .await
        .expect("the class of the version");
    let made_at = db_now(h).await.timestamp_millis();
    let mut item = WorkflowStartItem::new(GRAPH, Some(1), class, b"{}".to_vec());
    item.workflow_run_id = Some(mint_task_id_at(made_at).expect("an id"));
    item.once = key.map(|key| SendOnce::new(key, 3600).expect("a key"));
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    StartWorkflow::of_remembered(prepared, WorkflowForm::Graph).expect("a start")
}

/// A start was made with the class that the client remembered. Its reply was lost and it
/// wrote nothing. A deploy changes the class of the version. The repeat of the lost call
/// writes no run in the old class: no statement compared it with the registry. While the
/// first copy can still arrive, the outcome stays unknown, and the reason names the
/// options. When no first copy can commit any more, the answer is that the first call did
/// not commit.
#[tokio::test]
async fn the_repeat_of_a_lost_start_writes_no_class_that_the_registry_has_no_more() {
    let (h, deployed) = harness().await;
    h.install_test_clock().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let start = start_made_with_the_class_of_now(&h, &on, None).await;
    let run = start.prepared().workflow_run_id;
    deploy_the_class(&h, deployed).await;
    let text = lost_before_any_write(&on, start).await;
    assert_eq!(runs_of(&h, run).await, 0, "no try wrote");

    let while_young = refusal_of_the_repeat(&on, &text).await;

    assert!(
        matches!(
            &while_young.kind,
            RefusalKind::OutcomeUnknown {
                why: WhyUnknown::RepeatRefusedFirstMayArrive {
                    refusal: RefusalCode::OptionsOfDefinitionDiffer,
                    ..
                },
                ..
            }
        ),
        "{while_young:?}"
    );
    assert_eq!(runs_of(&h, run).await, 0, "the repeat wrote");

    let seconds = i64::try_from(PAST_THE_WINDOW_OF_AN_ID.as_secs()).expect("some minutes");
    h.advance_clock(seconds).await;
    let when_old = refusal_of_the_repeat(&on, &text).await;

    assert_eq!(
        when_old.kind,
        RefusalKind::RepeatRefusedFirstCallNotCommitted,
        "{when_old:?}"
    );
    assert_eq!(runs_of(&h, run).await, 0, "the last repeat wrote");
    h.teardown().await;
}

/// A start that was made with a remembered class runs where no call builds it again, and a
/// deploy changed the class. The start takes no other class and writes nothing: that path
/// must never get such a start, so the call is a defect.
#[tokio::test]
async fn a_start_made_with_a_remembered_class_writes_nothing_where_no_call_builds_it_again() {
    let (h, deployed) = harness().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let start = start_made_with_the_class_of_now(&h, &on, None).await;
    let run = start.prepared().workflow_run_id;
    deploy_the_class(&h, deployed).await;

    let call = caught(dispatch(
        &on,
        start,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    ))
    .await;

    let text = match call {
        Err(Panicked(text)) => text,
        Ok(answered) => panic!("the call must be a defect, and it answered {answered:?}"),
    };
    assert!(text.contains("NewBuildAskedWhereNoneFollows"), "{text}");
    assert_eq!(runs_of(&h, run).await, 0, "nothing is written");
    h.teardown().await;
}

/// A start that was made with a remembered class, and its key exists. The statement writes
/// nothing for that cause. The registry still gives the class, so the transaction of the
/// same value answers with the run of the key. The call asks for no new build: on this path
/// a new build is a defect.
#[tokio::test]
async fn a_start_with_a_remembered_class_whose_key_exists_is_answered_by_its_transaction() {
    let (h, _deployed) = harness().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let no_faults = FaultSeam::Production;
    let warm = start_made_with_the_class_of_now(&h, &on, None).await;
    let _knows_the_class = dispatch(&on, warm, CallMode::FIRST_FROM_APP, &no_faults)
        .await
        .expect("the start that warms the pool");
    let first = start_made_with_the_class_of_now(&h, &on, Some("order-1")).await;
    let first_run = first.prepared().workflow_run_id;
    let started = dispatch(&on, first, CallMode::FIRST_FROM_APP, &no_faults)
        .await
        .expect("the first start of the key");
    assert!(
        matches!(
            started.answer.item,
            StartWorkflowItemOutcome::Started { .. }
        ),
        "{started:?}"
    );
    let again = start_made_with_the_class_of_now(&h, &on, Some("order-1")).await;
    let capture = LogCapture::new();
    let installed = capture.set_default();

    let replayed = dispatch(&on, again, CallMode::FIRST_FROM_APP, &no_faults).await;

    drop(installed);
    assert_eq!(
        causes_of_no_write(&capture, START_WROTE_NOTHING),
        ["AtTheServer"]
    );
    let replayed = replayed.expect("the start of a key that exists");
    assert!(
        matches!(
            replayed.answer.item,
            StartWorkflowItemOutcome::Replayed { workflow_run_id, .. }
                if workflow_run_id == first_run
        ),
        "{replayed:?}"
    );
    h.teardown().await;
}
