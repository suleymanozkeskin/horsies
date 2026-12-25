//! Scenario LIM-05: a graph node whose whole input is the value of an upstream node, with a run limit keyed by a field of
//! that input.
//!
//! One run limit `lim05_tenant` (`WhenFull::Wait`, one open run per key, key = the field `tenant`) names the task `work`.
//! `work` stands at the gate `work:<ref>` before its effect, so the harness frees one place at a time.
//!
//! The graph `account_flow(AccountIn)` has two nodes: `resolve` (the task `resolve`) turns an account name into the
//! input of `work`, whose `tenant` is the tenant of the account (two accounts of one tenant give one tenant text);
//! `work` takes the whole value of `resolve` as its input (`resolve.value()`), so its limit key exists only after
//! `resolve` has ended: the core reads it from the real value of the upstream node. The account name and the tenant
//! are different texts.

use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, NodeValue, RunLimit, Task, TaskCall, TaskRunRef, TaskSpec,
    WhenFull, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const LIMIT_NAME: &str = "lim05_tenant";
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const TENANT: RunLimit = RunLimit::new(LIMIT_NAME, 1, WhenFull::Wait);

/// The deadline of a run of the graph is the shared scenario deadline.
pub const GRAPH_DEADLINE: Duration = WORKFLOW_DEADLINE;

/// The tenant of an account of the scenario: the key text is a fact of the upstream value, never of the graph input.
pub fn tenant_of_account(account: &str) -> &'static str {
    match account {
        "acme-east" | "acme-west" => "acme",
        "globex-hq" => "globex",
        other => panic!("the account {other} has no tenant in LIM-05"),
    }
}

/// The gate that the run of `work` for `reference` waits at.
pub fn work_gate(reference: &str) -> String {
    format!("work:{reference}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountIn {
    pub account: String,
    pub reference: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkIn {
    pub tenant: String,
    pub reference: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Worked {
    pub reference: String,
}

pub struct Resolve;
#[horsies::task]
impl Task for Resolve {
    const NAME: &'static str = "lim05_resolve";
    type Input = AccountIn;
    type Output = WorkIn;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: AccountIn) -> Result<WorkIn, AttemptStop<NoError>> {
        start_only("resolve", &input.reference, &attempt).await;
        apply("resolve", &input.reference, &attempt).await;
        Ok(WorkIn {
            tenant: tenant_of_account(&input.account).to_owned(),
            reference: input.reference,
        })
    }
}

/// The input of `work` is the whole value of the node `resolve`: a stand-in at the build, the real `WorkIn` in the body.
pub struct Work;
#[horsies::task]
impl Task for Work {
    const NAME: &'static str = "lim05_work";
    type Input = NodeValue<WorkIn>;
    type Output = Worked;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).run_limit(
            TENANT
                .per_key::<NodeValue<WorkIn>>("tenant", |value| value.clone().into_inner().tenant),
        )
    }

    async fn run(
        attempt: Attempt,
        input: NodeValue<WorkIn>,
    ) -> Result<Worked, AttemptStop<NoError>> {
        let input = input.into_inner();
        start_only("work", &input.reference, &attempt).await;
        wait_at_gate("work", &input.reference, &work_gate(&input.reference)).await;
        apply("work", &input.reference, &attempt).await;
        Ok(Worked {
            reference: input.reference,
        })
    }
}

pub struct AccountFlow;
#[horsies::workflow]
impl Graph for AccountFlow {
    const NAME: &'static str = "lim05_account_flow";
    const VERSION: u16 = 1;
    type Input = AccountIn;
    type Output = Worked;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            GRAPH_DEADLINE,
            AccountIn {
                account: "acme-east".to_owned(),
                reference: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: AccountIn) -> GraphEnd<Worked> {
        let resolved = g.task(
            "resolve",
            Resolve::node_call(AccountIn {
                account: value.account,
                reference: value.reference,
            }),
        );
        let keyed = g.task_after(
            "work",
            Work::node_call(resolved.value()),
            AllOf::new().completed(&resolved),
        );
        g.end(&keyed, AllOf::new().completed(&keyed))
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => Definitions::new()
            .task::<Resolve>()
            .task::<Work>()
            .graph::<AccountFlow>(),
        Mode::Isolated | Mode::SharedThread => panic!("LIM-05 runs on shared_async"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker_seats(
            "lim05-shared-async",
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::Isolated | Mode::SharedThread => panic!("LIM-05 runs on shared_async"),
    }
}

pub fn account_flow_call(input: AccountIn) -> GraphCall<AccountIn, Worked> {
    AccountFlow::call(input)
}

pub type AccountFlowRef = GraphRunRef<AccountIn, Worked>;
pub type WorkRef = TaskRunRef<NodeValue<WorkIn>, Worked, NoError>;
pub type WorkCall = TaskCall<NodeValue<WorkIn>, Worked, NoError>;

pub fn work_definition() -> horsies::DefinitionRef<WorkRef> {
    Work::definition()
}
