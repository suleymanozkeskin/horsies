use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, InvalidConfig, SharedAsyncProcesses, SharedProcessSpec,
    Worker, WorkflowPolicy,
};

use crate::graphs::{GenomicsPipeline, SampleAnalysis};
use crate::tasks::{AlignReads, CallVariants, ComputeQualityControl, FinalizeCohort};

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<AlignReads>()
        .task::<ComputeQualityControl>()
        .task::<CallVariants>()
        .task::<FinalizeCohort>()
        .graph::<SampleAnalysis>()
        .graph::<GenomicsPipeline>()
}

pub fn create_operator_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let db = Database::new(database_url);
    let config = Config::new(db);
    Client::create(definitions(), config)
}

pub fn create_worker_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let spec = SharedProcessSpec {
        count: 4,
        seats_per_process: 64,
        max_drain_time: Duration::from_secs(60),
    };
    let shared = SharedAsyncProcesses::new(spec);
    let wf_policy = WorkflowPolicy::new(5);
    let worker = Worker::new("genomics-pipeline-worker")
        .shared_async(shared)
        .workflows(wf_policy)
        .shutdown_wait_limit(Duration::from_secs(180));
    let db = Database::new(database_url);
    let config = Config::new(db).worker(worker);
    Client::create(definitions(), config)
}
