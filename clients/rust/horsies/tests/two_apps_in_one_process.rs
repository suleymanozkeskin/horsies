//! Two apps in one process, each on a database of its own. Each send, each
//! start of a registered graph workflow builder and each start of a builder
//! that the app's lookup finds by its name goes to the database of the app
//! that it names. A send, a node or a lookup of a task or a builder that the
//! app does not register is refused and writes nothing, also when another
//! app of the process registers it. No send, node or start reads a
//! process-wide registration.
//!
//! Each database is a copy of the core's test template
//! (`core/src/test_support/database.rs`), so the tests need the test
//! PostgreSQL server of that module. A worker broker of each test adds the
//! default retention class that a send and a start write on each task.

#![cfg(feature = "tokio-postgres")]

use std::convert::Infallible;

use horsies::{
    task, AppConfig, GraphWorkflowBuilder, GraphWorkflowBuilderNotFound, GraphWorkflowSpecBuilder,
    Horsies, HorsiesErrorCode, TaskError, TaskSendError, TaskSendOptions, WholeSeconds,
};
use horsies_core::{
    BrokerRefusalCause, CoverageOutcome, CoverageRequest, CoverageSerialization, PostgresBroker,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The test databases of the core. This binary creates copies of the
/// template only.
#[allow(dead_code)]
#[path = "../../../../core/src/test_support/database.rs"]
mod test_database;

use test_database::TestDatabase;

/// Installs the schema into a test template through the public API, with
/// the Rust client family.
async fn install_template(url: &str) {
    let broker = PostgresBroker::connect(url, horsies_core::ClientFamily::Rust)
        .await
        .expect("connect the template broker");
    broker
        .migrate()
        .await
        .expect("install the schema into the test template");
    broker.close().await;
}

/// The history leaves that the coverage pass creates ahead, in days and in
/// hours.
const COVERAGE_HISTORY_DAYS: u32 = 2;
const COVERAGE_HEARTBEAT_HOURS: u32 = 2;

/// The delay of the delayed send: longer than the test.
const DELAY_SECS: u32 = 3_600;

/// The node id of the one node of each workflow.
const ANSWER_NODE: &str = "answer";

/// The value that `answer` returns.
const ANSWER: u32 = 100;

#[task("two_apps_echo")]
async fn echo(value: u32) -> Result<u32, TaskError<Infallible>> {
    Ok(value)
}

#[task("two_apps_answer")]
async fn answer() -> Result<u32, TaskError<Infallible>> {
    Ok(ANSWER)
}

/// The registered names of the builders that `app_on` registers.
const NIGHTLY: &str = "two_apps_nightly";
const REGIONAL: &str = "two_apps_regional";

/// The input of the builder [`REGIONAL`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct RegionalInput {
    params: u32,
}

/// The input of each start of [`REGIONAL`]; the build does not read it.
const REGIONAL_INPUT: RegionalInput = RegionalInput { params: 1 };

/// The one node of each builder: `answer`, as the output.
fn answer_output(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<horsies::GraphWorkflowSpec<u32>, horsies::HorsiesError> {
    let output = g.task(answer::node().node_id(ANSWER_NODE))?;
    g.finish(output)
}

/// A test database, and a worker broker on it that ran one coverage pass.
async fn covered_database() -> (TestDatabase, PostgresBroker) {
    let database = TestDatabase::create().await;
    let worker = PostgresBroker::connect(database.url(), horsies_core::ClientFamily::Rust)
        .await
        .expect("connect the worker broker");
    let request = CoverageRequest::new(COVERAGE_HISTORY_DAYS, COVERAGE_HEARTBEAT_HOURS, &[])
        .expect("a coverage request in bounds");
    let coverage = worker
        .ensure_partition_coverage(&request, CoverageSerialization::Gated)
        .await
        .expect("cover the history partitions");
    assert!(
        matches!(coverage, CoverageOutcome::Ensured(_)),
        "partition coverage of the test database: {coverage:?}"
    );
    (database, worker)
}

/// An app on the database of `url` that registers `echo` and `answer`,
/// then the builders [`NIGHTLY`] and [`REGIONAL`]. No I/O.
fn app_on(url: &str) -> Horsies {
    let mut app = Horsies::new(AppConfig::from_database_url(
        url,
        horsies::OutageTolerance::none(),
        horsies::KeyHorizon::from_days(1).expect("one day is a key horizon"),
    ))
    .expect("the app");
    let _echo = echo::register(&mut app).expect("register echo");
    let _answer = answer::register(&mut app).expect("register answer");
    let _nightly = app
        .register_graph_workflow_builder(NIGHTLY, |g: GraphWorkflowSpecBuilder, (): ()| {
            answer_output(g)
        })
        .expect("register the builder without input");
    let _regional = app
        .register_graph_workflow_builder(
            REGIONAL,
            |g: GraphWorkflowSpecBuilder, _input: RegionalInput| answer_output(g),
        )
        .expect("register the builder with input");
    app
}

/// `found` is the refusal of a lookup of a builder that the app does not
/// register: `NotRegistered`.
fn assert_lookup_not_registered<I, T>(
    found: Result<GraphWorkflowBuilder<I, T>, GraphWorkflowBuilderNotFound>,
    name: &str,
) {
    match found {
        Err(GraphWorkflowBuilderNotFound::NotRegistered { builder_name }) => {
            assert_eq!(builder_name, name);
        }
        Err(other) => panic!("expected NotRegistered, got {other}"),
        Ok(builder) => panic!("the lookup found the builder {}", builder.name()),
    }
}

/// Registers the builder `name` on `app`, without input: one node, the task
/// `answer`, which is its output.
fn register_one_node_builder(app: &mut Horsies, name: &str) -> GraphWorkflowBuilder<(), u32> {
    app.register_graph_workflow_builder(name, |g: GraphWorkflowSpecBuilder, (): ()| {
        answer_output(g)
    })
    .expect("register the builder")
}

/// A table that holds the rows of the sends or of the starts.
#[derive(Debug, Clone, Copy)]
enum Table {
    Tasks,
    Workflows,
}

impl Table {
    /// The count of the rows of the table with one id.
    fn count_by_id(self) -> &'static str {
        match self {
            Self::Tasks => "SELECT count(*) FROM horsies_tasks WHERE id = $1",
            Self::Workflows => "SELECT count(*) FROM horsies_runs WHERE id = $1",
        }
    }
}

/// Whether a database holds a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Presence {
    Present,
    Absent,
}

impl Presence {
    /// The count of the rows with the id of the row.
    fn count(self) -> i64 {
        match self {
            Self::Present => 1,
            Self::Absent => 0,
        }
    }
}

/// The row of `table` with the id `id` is in `database`, or is not.
async fn assert_row(database: &TestDatabase, table: Table, id: Uuid, presence: Presence) {
    let count: i64 = database
        .client()
        .query_one(table.count_by_id(), &[&id])
        .await
        .expect("count the rows")
        .get(0);
    assert_eq!(
        count,
        presence.count(),
        "{table:?} row {id} in database {}",
        database.name()
    );
}

/// Whether the task `task_id` of `database` is due after now.
async fn due_after_now(database: &TestDatabase, task_id: Uuid) -> bool {
    database
        .client()
        .query_one(
            "SELECT enqueued_at > NOW() FROM horsies_tasks WHERE id = $1",
            &[&task_id],
        )
        .await
        .expect("read the due time of the task")
        .get(0)
}

/// Each app of one process sends and starts on its own database: the rows
/// of the first app are in the first database only, the rows of the
/// second app in the second database only. A start of a builder that the
/// test registers and a start of a builder that the app's lookup finds each
/// go through the app that they name. The
/// delayed send of the second app is due after its delay.
#[tokio::test]
async fn each_send_and_each_start_goes_to_the_database_of_its_app() {
    let (first_database, first_worker) = covered_database().await;
    let (second_database, second_worker) = covered_database().await;
    let mut first = app_on(first_database.url());
    let mut second = app_on(second_database.url());

    let first_task = echo::send(&first, 1)
        .await
        .expect("the send through the first app")
        .task_id();
    let delayed = TaskSendOptions::new().delay(WholeSeconds::from_secs(DELAY_SECS));
    let second_task = echo::with_options(delayed)
        .send(&second, 2)
        .await
        .expect("the delayed send through the second app")
        .task_id();
    let first_workflow = register_one_node_builder(&mut first, "first")
        .start(())
        .await
        .expect("the start through the first app")
        .run_id();
    let second_workflow = register_one_node_builder(&mut second, "second")
        .start(())
        .await
        .expect("the start through the second app")
        .run_id();
    let first_by_type = first
        .graph_workflow_builder::<(), u32>(NIGHTLY)
        .expect("the lookup through the first app")
        .start(())
        .await
        .expect("the start by lookup through the first app")
        .run_id();
    let second_by_type = second
        .graph_workflow_builder::<RegionalInput, u32>(REGIONAL)
        .expect("the lookup through the second app")
        .start(REGIONAL_INPUT)
        .await
        .expect("the start by lookup with input through the second app")
        .run_id();

    let first_rows = [
        (Table::Tasks, first_task),
        (Table::Workflows, first_workflow),
        (Table::Workflows, first_by_type),
    ];
    let second_rows = [
        (Table::Tasks, second_task),
        (Table::Workflows, second_workflow),
        (Table::Workflows, second_by_type),
    ];
    for (database, own, other) in [
        (&first_database, &first_rows, &second_rows),
        (&second_database, &second_rows, &first_rows),
    ] {
        for &(table, id) in own {
            assert_row(database, table, id, Presence::Present).await;
        }
        for &(table, id) in other {
            assert_row(database, table, id, Presence::Absent).await;
        }
    }
    assert!(!due_after_now(&first_database, first_task).await);
    assert!(due_after_now(&second_database, second_task).await);
    first_worker.close().await;
    second_worker.close().await;
    first_database.drop().await;
    second_database.drop().await;
}

/// An app that registers no task and no builder, on a database where
/// another app of the process registers them: its send is
/// `VALIDATION_FAILED`, its lookups of the builders find none
/// (`NotRegistered`), its registration of a builder refuses the node with
/// `HRS-302`, and the database holds no task and no workflow.
#[tokio::test]
async fn a_send_and_a_node_of_a_task_that_the_app_does_not_register_write_nothing() {
    let (database, worker) = covered_database().await;
    let _registered = app_on(database.url());
    let mut app = Horsies::new(AppConfig::from_database_url(
        database.url(),
        horsies::OutageTolerance::none(),
        horsies::KeyHorizon::from_days(1).expect("one day is a key horizon"),
    ))
    .expect("the app");

    let refused = match echo::send(&app, 1).await {
        Err(refused) => refused,
        Ok(handle) => panic!("the send wrote task {}", handle.task_id()),
    };
    match &refused {
        TaskSendError::ValidationFailed { cause, .. } => {
            assert_eq!(*cause, BrokerRefusalCause::Check, "{refused}");
        }
        other => panic!("expected VALIDATION_FAILED, got {other}"),
    }
    let refused = match app.register_graph_workflow_builder(
        "unregistered",
        |mut g: GraphWorkflowSpecBuilder, (): ()| {
            let output = g.task(answer::node())?;
            g.finish(output)
        },
    ) {
        Err(refused) => refused,
        Ok(builder) => panic!("the app registered the builder {}", builder.name()),
    };
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::WorkflowUnregisteredTask),
        "{refused}"
    );
    assert_lookup_not_registered(app.graph_workflow_builder::<(), u32>(NIGHTLY), NIGHTLY);
    assert_lookup_not_registered(
        app.graph_workflow_builder::<RegionalInput, u32>(REGIONAL),
        REGIONAL,
    );

    for table in ["horsies_tasks", "horsies_runs"] {
        let count_sql = format!("SELECT count(*) FROM {table}");
        let rows: i64 = database
            .client()
            .query_one(count_sql.as_str(), &[])
            .await
            .expect("count the rows")
            .get(0);
        assert_eq!(rows, 0, "{table}");
    }
    worker.close().await;
    database.drop().await;
}
