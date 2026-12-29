//! Scenario CMP-02: a survey whose parts are known only while it runs, and the lineage that each level of it reads.
//!
//! The task `open_survey` starts the graph `survey`, so the root of the tree is a run that another run started. `survey`
//! asks the task `list_sites` for the sites of the north and of the south; each body stands at the gate `sites` and then
//! returns the sites that the test wrote for its region, so no code can know them earlier. The child graph `visit_sites`
//! takes both values: it builds one task node `visit_<site>` for each site of the north, and the child durable function
//! `report_sites` for the sites of the south. The step `file_report` of that function, four levels below the start,
//! answers the report. The builder, the function and the step each put the origin and the root origin that they read
//! into it.

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, DurableRunRef,
    Execution, Graph, GraphBuilder, GraphEnd, GraphRunRef, GraphSpec, NoError, NodeValue, Origin,
    RunStop, StartOutcome, Task, TaskCall, TaskSpec, Worker, WorkflowContext, WorkflowRunId,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::ledger;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};
use crate::programs::surface_ops::origin_text;

pub const SITES_GATE: &str = "sites";
/// The smallest count of the worker profile: no work of the program is isolated.
pub const ISOLATED_PROCESSES: u32 = 1;
/// Room for the three `visit_site` bodies and for the wake-ups of the three runs of the tree.
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
const SITES_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS e2e_sites \
     (region text, position integer, site text, PRIMARY KEY (region, position))";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SurveyIn {
    pub survey_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Opened {
    pub survey_run: WorkflowRunId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Region {
    pub survey_id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sites {
    pub names: Vec<String>,
}

/// The input of the child graph: each list is the value of a node of its parent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VisitsIn {
    pub survey_id: String,
    pub visit: NodeValue<Sites>,
    pub report: NodeValue<Sites>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SiteRef {
    pub survey_id: String,
    pub site: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Visited {
    pub site: String,
}

/// The text of the origin and of the root origin that a body read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lineage {
    pub origin: String,
    pub root_origin: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportIn {
    pub survey_id: String,
    pub sites: Sites,
    pub read_by: Vec<Lineage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub sites: Vec<String>,
    /// What the builder of the child graph, the durable function and its step read, in this order.
    pub read_by: Vec<Lineage>,
}

fn lineage(origin: &Origin, root_origin: &Origin) -> Lineage {
    Lineage {
        origin: origin_text(origin),
        root_origin: origin_text(root_origin),
    }
}

fn with_reader(mut read_by: Vec<Lineage>, reader: Lineage) -> Vec<Lineage> {
    read_by.push(reader);
    read_by
}

/// Create the table of the sites in the scenario database (harness side).
pub async fn install_sites(url: &str) {
    let connection = ledger::connect(url)
        .await
        .expect("the scenario database connection");
    connection
        .batch_execute(SITES_SCHEMA)
        .await
        .expect("create the table of the sites");
}

/// Write the sites that `list_sites` returns for `region` (harness side).
pub async fn write_sites(url: &str, region: &str, names: &[&str]) {
    let connection = ledger::connect(url)
        .await
        .expect("the scenario database connection");
    for (position, name) in (0_i32..).zip(names) {
        let _rows = connection
            .execute(
                "INSERT INTO e2e_sites (region, position, site) VALUES ($1, $2, $3)",
                &[&region, &position, name],
            )
            .await
            .expect("write a site");
    }
}

async fn read_sites(region: &str) -> Vec<String> {
    let url = std::env::var(ledger::DATABASE_URL_VARIABLE)
        .unwrap_or_else(|_| panic!("{} is not set", ledger::DATABASE_URL_VARIABLE));
    let connection = ledger::connect(&url)
        .await
        .expect("the scenario database connection");
    connection
        .query(
            "SELECT site FROM e2e_sites WHERE region = $1 ORDER BY position",
            &[&region],
        )
        .await
        .expect("read the sites of a region")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

pub struct ListSites;
#[perennial::task]
impl Task for ListSites {
    const NAME: &'static str = "cmp02_list_sites";
    type Input = Region;
    type Output = Sites;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: Region) -> Result<Sites, AttemptStop<NoError>> {
        let key = format!("{}:{}", input.survey_id, input.name);
        start_only("list_sites", &key, &attempt).await;
        wait_at_gate("list_sites", &key, SITES_GATE).await;
        Ok(Sites {
            names: read_sites(&input.name).await,
        })
    }
}

pub struct VisitSite;
#[perennial::task]
impl Task for VisitSite {
    const NAME: &'static str = "cmp02_visit_site";
    type Input = SiteRef;
    type Output = Visited;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: SiteRef) -> Result<Visited, AttemptStop<NoError>> {
        let key = format!("{}:{}", input.survey_id, input.site);
        start_only("visit_site", &key, &attempt).await;
        apply("visit_site", &key, &attempt).await;
        Ok(Visited { site: input.site })
    }
}

pub struct FileReport;
#[perennial::task]
impl Task for FileReport {
    const NAME: &'static str = "cmp02_file_report";
    type Input = ReportIn;
    type Output = Report;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: ReportIn) -> Result<Report, AttemptStop<NoError>> {
        start_only("file_report", &input.survey_id, &attempt).await;
        apply("file_report", &input.survey_id, &attempt).await;
        let read_here = lineage(attempt.origin(), attempt.root_origin());
        Ok(Report {
            sites: input.sites.names,
            read_by: with_reader(input.read_by, read_here),
        })
    }
}

pub struct ReportSites;
#[perennial::workflow]
impl DurableFunction for ReportSites {
    const NAME: &'static str = "cmp02_report_sites";
    const VERSION: u16 = 1;
    type Input = ReportIn;
    type Output = Report;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, input: ReportIn) -> Result<Report, RunStop<NoError>> {
        let read_here = lineage(ctx.origin(), ctx.root_origin());
        let filed = ctx
            .run_step(FileReport::step_call(ReportIn {
                survey_id: input.survey_id,
                sites: input.sites,
                read_by: with_reader(input.read_by, read_here),
            }))
            .await?;
        Ok(filed)
    }
}

/// The input that the check builds `visit_sites` from: one site for each node value.
fn visits_check_input() -> VisitsIn {
    let one_site = |name: &str| {
        NodeValue::of(Sites {
            names: vec![name.to_owned()],
        })
    };
    VisitsIn {
        survey_id: "check".to_owned(),
        visit: one_site("a"),
        report: one_site("b"),
    }
}

pub struct VisitSites;
#[perennial::workflow]
impl Graph for VisitSites {
    const NAME: &'static str = "cmp02_visit_sites";
    const VERSION: u16 = 1;
    type Input = VisitsIn;
    type Output = Report;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, WORKFLOW_DEADLINE, visits_check_input())
    }

    fn build(g: &mut GraphBuilder, input: VisitsIn) -> GraphEnd<Report> {
        let survey_id = input.survey_id;
        let visits: Vec<_> = input
            .visit
            .into_inner()
            .names
            .into_iter()
            .map(|site| {
                g.task(
                    format!("visit_{site}"),
                    VisitSite::node_call(SiteRef {
                        survey_id: survey_id.clone(),
                        site,
                    }),
                )
            })
            .collect();
        let read_here = lineage(g.origin(), g.root_origin());
        let report = g.child_after(
            "report",
            ReportSites::child_call(ReportIn {
                survey_id,
                sites: input.report.into_inner(),
                read_by: vec![read_here],
            }),
            AllOf::new().all_completed(&visits),
        );
        g.end(&report, AllOf::new().completed(&report))
    }
}

pub struct Survey;
#[perennial::workflow]
impl Graph for Survey {
    const NAME: &'static str = "cmp02_survey";
    const VERSION: u16 = 1;
    type Input = SurveyIn;
    type Output = Report;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            SurveyIn {
                survey_id: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, input: SurveyIn) -> GraphEnd<Report> {
        let region = |name: &str| Region {
            survey_id: input.survey_id.clone(),
            name: name.to_owned(),
        };
        let north = g.task("north", ListSites::node_call(region("north")));
        let south = g.task("south", ListSites::node_call(region("south")));
        let visits = g.child_after(
            "visits",
            VisitSites::child_call(VisitsIn {
                survey_id: input.survey_id.clone(),
                visit: north.value(),
                report: south.value(),
            }),
            AllOf::new().completed(&north).completed(&south),
        );
        g.end(&visits, AllOf::new().completed(&visits))
    }
}

pub struct OpenSurvey;
#[perennial::task]
impl Task for OpenSurvey {
    const NAME: &'static str = "cmp02_open_survey";
    type Input = SurveyIn;
    type Output = Opened;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: SurveyIn) -> Result<Opened, AttemptStop<NoError>> {
        match attempt.app().start(Survey::call(input)).await {
            StartOutcome::Started(started) => Ok(Opened {
                survey_run: started.run.id().clone(),
            }),
            other @ (StartOutcome::NotStarted(_) | StartOutcome::MaybeStarted(_)) => {
                panic!("open_survey: the survey did not start: {other:?}")
            }
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<OpenSurvey>()
        .task::<ListSites>()
        .task::<VisitSite>()
        .task::<FileReport>()
        .graph::<Survey>()
        .graph::<VisitSites>()
        .durable_function::<ReportSites>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("cmp02-survey", ISOLATED_PROCESSES, SEATS_PER_SHARED_PROCESS)
}

pub fn open_survey_call(survey_id: &str) -> TaskCall<SurveyIn, Opened, NoError> {
    OpenSurvey::call(SurveyIn {
        survey_id: survey_id.to_owned(),
    })
}

pub fn survey_ref(id: WorkflowRunId) -> GraphRunRef<SurveyIn, Report> {
    Survey::ref_of(id)
}

pub fn visit_sites_ref(id: WorkflowRunId) -> GraphRunRef<VisitsIn, Report> {
    VisitSites::ref_of(id)
}

pub fn report_sites_ref(id: WorkflowRunId) -> DurableRunRef<ReportIn, Report, NoError> {
    ReportSites::ref_of(id)
}
