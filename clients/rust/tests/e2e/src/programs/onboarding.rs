//! Scenario CMP-02: tenant onboarding three levels deep.
//!
//! Durable `onboard_tenant` validates the tenant (an inline step), creates the tenant row (a database step: the row is
//! written in the step transaction), runs the child graph `provision`, publishes the phase `provisioned`, sleeps 2 s
//! and notifies the owner. Graph `provision` allocates a DNS name (task `dns`) and runs one child durable function
//! `configure_service` for each service (node `svc_<name>`, started after `dns`), then runs the smoke test over the
//! service nodes. `configure_service` starts the steps `create_schema` and `seed_data` (both at the gate `svc`, retried
//! on the process-loss codes), waits for both, and runs the child graph `migrate` (`migrate_up`, then `verify`).

use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask,
    BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask, BlockingTaskSpec,
    CallerTransaction, DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask, DefinitionRef,
    Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef,
    Execution, Graph, GraphBuilder, GraphEnd, GraphRunRef, GraphSpec, NoError, NodeValue,
    PublishedValue, RunStop, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext, values_of,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, LedgerError};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, database_step_worker, loss_retry,
};
use crate::selection::Mode;

/// The gate that the bodies of `create_schema` and `seed_data` wait at.
pub const SERVICE_GATE: &str = "svc";
pub const MIGRATE_GATE: &str = "migrate";

/// The sleep of the root between the provision and the notification.
pub const NOTIFY_SLEEP: Duration = Duration::from_secs(2);

/// The timeout of an inline step: below the 60 s wake-up time limit (a configuration rule), far above its work.
pub const INLINE_TIMEOUT: Duration = Duration::from_secs(30);

pub const DB_STEP_TIMEOUT: Duration = Duration::from_secs(45);

/// Isolated child processes of the worker (two services run four step bodies at the gate at once, and the wake-ups of
/// the tree take seats too).
pub const ISOLATED_PROCESSES: u32 = 4;

pub const TENANT_ROWS_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS e2e_tenant_rows (tenant text PRIMARY KEY)";
pub const INSERT_TENANT_ROW: &str = "INSERT INTO e2e_tenant_rows (tenant) VALUES ($1)";
pub const PHASE_PROVISIONED: &str = "provisioned";

/// The phase that the root publishes.
pub const PHASE: PublishedValue<String> = PublishedValue::new("cmp02_phase");

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tenant {
    pub tenant_id: String,
    pub services: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Onboarded {
    pub tenant_id: String,
    pub services: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantRef {
    pub tenant_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Validated {
    pub tenant_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowCreated {
    pub tenant_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Notified {
    pub tenant_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DnsRecord {
    pub tenant_id: String,
    pub host: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvisionIn {
    pub tenant_id: String,
    pub services: Vec<String>,
}

/// The input of `configure_service`: the DNS record is the value of the node `dns`, which Perennial puts in before the
/// service runs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceIn {
    pub tenant_id: String,
    pub name: String,
    pub dns: NodeValue<DnsRecord>,
}

/// The input of `create_schema` and `seed_data`: the service and the host that its DNS record gave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceStep {
    pub tenant_id: String,
    pub name: String,
    pub host: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDone {
    pub tenant_id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceReady {
    pub tenant_id: String,
    pub name: String,
    pub host: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrateIn {
    pub tenant_id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrateDone {
    pub tenant_id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Migrated {
    pub tenant_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmokeIn {
    pub tenant_id: String,
    pub ready: Vec<NodeValue<ServiceReady>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Smoked {
    pub tenant_id: String,
    pub services: Vec<String>,
}

pub fn host_of(tenant_id: &str) -> String {
    format!("{tenant_id}.tenants.example")
}

/// The business key of a step of one service of one tenant.
pub fn service_key(tenant_id: &str, name: &str) -> String {
    format!("{tenant_id}:{name}")
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                ValidateTenant,
                name = "cmp02_validate_tenant",
                input = TenantRef,
                output = Validated,
                body = "validate",
                key = |input: &TenantRef| input.tenant_id.clone(),
                result = |input: TenantRef| Validated {
                    tenant_id: input.tenant_id
                },
                gate = None,
                // An inline step runs in the seat of the wake-up and is never isolated.
                spec = TaskSpec::new(Execution::Shared, INLINE_TIMEOUT),
            );
            async_effect_task!(
                AllocateDns,
                name = "cmp02_allocate_dns",
                input = TenantRef,
                output = DnsRecord,
                body = "dns",
                key = |input: &TenantRef| input.tenant_id.clone(),
                result = |input: TenantRef| DnsRecord {
                    host: host_of(&input.tenant_id),
                    tenant_id: input.tenant_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                CreateSchema,
                name = "cmp02_create_schema",
                input = ServiceStep,
                output = StepDone,
                body = "schema",
                key = |input: &ServiceStep| service_key(&input.tenant_id, &input.name),
                result = |input: ServiceStep| StepDone {
                    tenant_id: input.tenant_id,
                    name: input.name
                },
                gate = Some(SERVICE_GATE),
                spec = TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry()),
            );
            async_effect_task!(
                SeedData,
                name = "cmp02_seed_data",
                input = ServiceStep,
                output = StepDone,
                body = "seed",
                key = |input: &ServiceStep| service_key(&input.tenant_id, &input.name),
                result = |input: ServiceStep| StepDone {
                    tenant_id: input.tenant_id,
                    name: input.name
                },
                gate = Some(SERVICE_GATE),
                spec = TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry()),
            );
            async_effect_task!(
                MigrateUp,
                name = "cmp02_migrate_up",
                input = MigrateIn,
                output = MigrateDone,
                body = "migrate_up",
                key = |input: &MigrateIn| service_key(&input.tenant_id, &input.name),
                result = |input: MigrateIn| MigrateDone {
                    tenant_id: input.tenant_id,
                    name: input.name
                },
                gate = Some(MIGRATE_GATE),
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                Verify,
                name = "cmp02_verify",
                input = MigrateIn,
                output = Migrated,
                body = "verify",
                key = |input: &MigrateIn| service_key(&input.tenant_id, &input.name),
                result = |input: MigrateIn| Migrated {
                    tenant_id: input.tenant_id,
                    name: input.name
                },
                gate = Some(MIGRATE_GATE),
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                SmokeTest,
                name = "cmp02_smoke_test",
                input = SmokeIn,
                output = Smoked,
                body = "smoke",
                key = |input: &SmokeIn| input.tenant_id.clone(),
                result = |input: SmokeIn| Smoked {
                    tenant_id: input.tenant_id,
                    services: input
                        .ready
                        .into_iter()
                        .map(|ready| ready.into_inner().name)
                        .collect(),
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                NotifyOwner,
                name = "cmp02_notify_owner",
                input = TenantRef,
                output = Notified,
                body = "notify",
                key = |input: &TenantRef| input.tenant_id.clone(),
                result = |input: TenantRef| Notified {
                    tenant_id: input.tenant_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            /// The database step: the row is written in the step transaction, once.
            pub struct CreateTenantRow;

            impl DatabaseStepTask for CreateTenantRow {
                const NAME: &'static str = "cmp02_create_tenant_row";
                type Input = TenantRef;
                type Output = RowCreated;
                type Error = NoError;

                fn spec() -> DatabaseStepSpec<Self> {
                    DatabaseStepSpec::new(DB_STEP_TIMEOUT)
                }

                async fn run(
                    tx: &mut CallerTransaction<'_>,
                    input: TenantRef,
                ) -> Result<RowCreated, DatabaseStepStop<NoError>> {
                    match tx
                        .connection()
                        .execute(INSERT_TENANT_ROW, &[input.tenant_id.as_str().into()])
                        .await
                    {
                        Ok(_rows) => Ok(RowCreated {
                            tenant_id: input.tenant_id,
                        }),
                        Err(error) => panic!(
                            "cmp02_create_tenant_row {}: the insert failed: {error:?}",
                            input.tenant_id
                        ),
                    }
                }
            }

            pub struct Migrate;

            #[perennial::workflow]
            impl Graph for Migrate {
                const NAME: &'static str = "cmp02_migrate";
                const VERSION: u16 = 1;
                type Input = MigrateIn;
                type Output = Migrated;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        MigrateIn {
                            tenant_id: "check".to_owned(),
                            name: "db".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: MigrateIn) -> GraphEnd<Migrated> {
                    let up = g.task("migrate_up", MigrateUp::node_call(input.clone()));
                    let check = g.task_after(
                        "verify",
                        Verify::node_call(input),
                        AllOf::new().completed(&up),
                    );
                    g.end(&check, AllOf::new().completed(&check))
                }
            }

            pub struct ConfigureService;

            #[perennial::workflow]
            impl DurableFunction for ConfigureService {
                const NAME: &'static str = "cmp02_configure_service";
                const VERSION: u16 = 1;
                type Input = ServiceIn;
                type Output = ServiceReady;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: ServiceIn,
                ) -> Result<ServiceReady, RunStop<NoError>> {
                    let host = input.dns.into_inner().host;
                    let step = ServiceStep {
                        tenant_id: input.tenant_id.clone(),
                        name: input.name.clone(),
                        host: host.clone(),
                    };
                    let schema = ctx.start_step(CreateSchema::step_call(step.clone())).await;
                    let seed = ctx.start_step(SeedData::step_call(step)).await;
                    let (schema_end, seed_end) = ctx.wait_all((schema, seed)).await;
                    schema_end?;
                    seed_end?;
                    ctx.run_child(Migrate::child_call(MigrateIn {
                        tenant_id: input.tenant_id.clone(),
                        name: input.name.clone(),
                    }))
                    .await?;
                    Ok(ServiceReady {
                        tenant_id: input.tenant_id,
                        name: input.name,
                        host,
                    })
                }
            }

            pub struct Provision;

            #[perennial::workflow]
            impl Graph for Provision {
                const NAME: &'static str = "cmp02_provision";
                const VERSION: u16 = 1;
                type Input = ProvisionIn;
                type Output = Smoked;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ProvisionIn {
                            tenant_id: "check".to_owned(),
                            services: vec!["db".to_owned(), "cache".to_owned()],
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: ProvisionIn) -> GraphEnd<Smoked> {
                    let dns = g.task(
                        "dns",
                        AllocateDns::node_call(TenantRef {
                            tenant_id: input.tenant_id.clone(),
                        }),
                    );
                    let services: Vec<_> = input
                        .services
                        .iter()
                        .map(|name| {
                            let service = ServiceIn {
                                tenant_id: input.tenant_id.clone(),
                                name: name.clone(),
                                dns: dns.value(),
                            };
                            g.child_after(
                                format!("svc_{name}"),
                                ConfigureService::child_call(service),
                                AllOf::new().completed(&dns),
                            )
                        })
                        .collect();
                    let smoke_input = SmokeIn {
                        tenant_id: input.tenant_id.clone(),
                        ready: values_of(&services),
                    };
                    let smoke = g.task_after(
                        "smoke",
                        SmokeTest::node_call(smoke_input),
                        AllOf::new().all_completed(&services),
                    );
                    g.end(&smoke, AllOf::new().completed(&smoke))
                }
            }

            pub struct OnboardTenant;

            #[perennial::workflow]
            impl DurableFunction for OnboardTenant {
                const NAME: &'static str = "cmp02_onboard_tenant";
                const VERSION: u16 = 1;
                type Input = Tenant;
                type Output = Onboarded;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).publish(PHASE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: Tenant,
                ) -> Result<Onboarded, RunStop<NoError>> {
                    let tenant = TenantRef {
                        tenant_id: input.tenant_id.clone(),
                    };
                    ctx.run_inline_step(ValidateTenant::inline_call(tenant.clone()))
                        .await?;
                    ctx.run_database_step(CreateTenantRow::call(tenant.clone()))
                        .await?;
                    ctx.run_child(Provision::child_call(ProvisionIn {
                        tenant_id: input.tenant_id.clone(),
                        services: input.services.clone(),
                    }))
                    .await?;
                    ctx.publish(PHASE, PHASE_PROVISIONED.to_owned()).await;
                    ctx.sleep(NOTIFY_SLEEP).await;
                    ctx.run_step(NotifyOwner::step_call(tenant)).await?;
                    Ok(Onboarded {
                        tenant_id: input.tenant_id,
                        services: input.services,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<ValidateTenant>()
                    .database_step_task::<CreateTenantRow>()
                    .task::<AllocateDns>()
                    .task::<CreateSchema>()
                    .task::<SeedData>()
                    .task::<MigrateUp>()
                    .task::<Verify>()
                    .task::<SmokeTest>()
                    .task::<NotifyOwner>()
                    .durable_function::<OnboardTenant>()
                    .graph::<Provision>()
                    .durable_function::<ConfigureService>()
                    .graph::<Migrate>()
            }

            pub fn onboard_call(tenant: Tenant) -> DurableFunctionCall<Tenant, Onboarded, NoError> {
                OnboardTenant::call(tenant)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same tasks, graphs and durable functions on the thread seats.
pub mod shared_thread {
    use super::*;

    blocking_effect_task!(
        ValidateTenant,
        name = "cmp02_validate_tenant",
        input = TenantRef,
        output = Validated,
        body = "validate",
        key = |input: &TenantRef| input.tenant_id.clone(),
        result = |input: TenantRef| Validated {
            tenant_id: input.tenant_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, INLINE_TIMEOUT),
    );
    blocking_effect_task!(
        AllocateDns,
        name = "cmp02_allocate_dns",
        input = TenantRef,
        output = DnsRecord,
        body = "dns",
        key = |input: &TenantRef| input.tenant_id.clone(),
        result = |input: TenantRef| DnsRecord {
            host: host_of(&input.tenant_id),
            tenant_id: input.tenant_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );
    blocking_effect_task!(
        CreateSchema,
        name = "cmp02_create_schema",
        input = ServiceStep,
        output = StepDone,
        body = "schema",
        key = |input: &ServiceStep| service_key(&input.tenant_id, &input.name),
        result = |input: ServiceStep| StepDone {
            tenant_id: input.tenant_id,
            name: input.name
        },
        gate = Some(SERVICE_GATE),
        spec = BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry()),
    );
    blocking_effect_task!(
        SeedData,
        name = "cmp02_seed_data",
        input = ServiceStep,
        output = StepDone,
        body = "seed",
        key = |input: &ServiceStep| service_key(&input.tenant_id, &input.name),
        result = |input: ServiceStep| StepDone {
            tenant_id: input.tenant_id,
            name: input.name
        },
        gate = Some(SERVICE_GATE),
        spec = BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry()),
    );
    blocking_effect_task!(
        MigrateUp,
        name = "cmp02_migrate_up",
        input = MigrateIn,
        output = MigrateDone,
        body = "migrate_up",
        key = |input: &MigrateIn| service_key(&input.tenant_id, &input.name),
        result = |input: MigrateIn| MigrateDone {
            tenant_id: input.tenant_id,
            name: input.name
        },
        gate = Some(MIGRATE_GATE),
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );
    blocking_effect_task!(
        Verify,
        name = "cmp02_verify",
        input = MigrateIn,
        output = Migrated,
        body = "verify",
        key = |input: &MigrateIn| service_key(&input.tenant_id, &input.name),
        result = |input: MigrateIn| Migrated {
            tenant_id: input.tenant_id,
            name: input.name
        },
        gate = Some(MIGRATE_GATE),
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );
    blocking_effect_task!(
        SmokeTest,
        name = "cmp02_smoke_test",
        input = SmokeIn,
        output = Smoked,
        body = "smoke",
        key = |input: &SmokeIn| input.tenant_id.clone(),
        result = |input: SmokeIn| Smoked {
            tenant_id: input.tenant_id,
            services: input
                .ready
                .into_iter()
                .map(|ready| ready.into_inner().name)
                .collect(),
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );
    blocking_effect_task!(
        NotifyOwner,
        name = "cmp02_notify_owner",
        input = TenantRef,
        output = Notified,
        body = "notify",
        key = |input: &TenantRef| input.tenant_id.clone(),
        result = |input: TenantRef| Notified {
            tenant_id: input.tenant_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    /// The database step: the row is written in the step transaction, once.
    pub struct CreateTenantRow;

    impl BlockingDatabaseStepTask for CreateTenantRow {
        const NAME: &'static str = "cmp02_create_tenant_row";
        type Input = TenantRef;
        type Output = RowCreated;
        type Error = NoError;

        fn spec() -> BlockingDatabaseStepSpec<Self> {
            BlockingDatabaseStepSpec::new(DB_STEP_TIMEOUT)
        }

        fn run(
            tx: &mut blocking::CallerTransaction<'_>,
            input: TenantRef,
        ) -> Result<RowCreated, DatabaseStepStop<NoError>> {
            match tx
                .connection()
                .execute(INSERT_TENANT_ROW, &[input.tenant_id.as_str().into()])
            {
                Ok(_rows) => Ok(RowCreated {
                    tenant_id: input.tenant_id,
                }),
                Err(error) => panic!(
                    "cmp02_create_tenant_row {}: the insert failed: {error:?}",
                    input.tenant_id
                ),
            }
        }
    }

    pub struct Migrate;

    #[perennial::workflow]
    impl Graph for Migrate {
        const NAME: &'static str = "cmp02_migrate";
        const VERSION: u16 = 1;
        type Input = MigrateIn;
        type Output = Migrated;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                MigrateIn {
                    tenant_id: "check".to_owned(),
                    name: "db".to_owned(),
                },
            )
        }

        fn build(g: &mut GraphBuilder, input: MigrateIn) -> GraphEnd<Migrated> {
            let up = g.task("migrate_up", MigrateUp::node_call(input.clone()));
            let check = g.task_after(
                "verify",
                Verify::node_call(input),
                AllOf::new().completed(&up),
            );
            g.end(&check, AllOf::new().completed(&check))
        }
    }

    pub struct ConfigureService;

    #[perennial::workflow]
    impl BlockingDurableFunction for ConfigureService {
        const NAME: &'static str = "cmp02_configure_service";
        const VERSION: u16 = 1;
        type Input = ServiceIn;
        type Output = ServiceReady;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            input: ServiceIn,
        ) -> Result<ServiceReady, RunStop<NoError>> {
            let host = input.dns.into_inner().host;
            let step = ServiceStep {
                tenant_id: input.tenant_id.clone(),
                name: input.name.clone(),
                host: host.clone(),
            };
            let schema = ctx.start_step(CreateSchema::step_call(step.clone()));
            let seed = ctx.start_step(SeedData::step_call(step));
            let (schema_end, seed_end) = ctx.wait_all((schema, seed));
            schema_end?;
            seed_end?;
            ctx.run_child(Migrate::child_call(MigrateIn {
                tenant_id: input.tenant_id.clone(),
                name: input.name.clone(),
            }))?;
            Ok(ServiceReady {
                tenant_id: input.tenant_id,
                name: input.name,
                host,
            })
        }
    }

    pub struct Provision;

    #[perennial::workflow]
    impl Graph for Provision {
        const NAME: &'static str = "cmp02_provision";
        const VERSION: u16 = 1;
        type Input = ProvisionIn;
        type Output = Smoked;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                ProvisionIn {
                    tenant_id: "check".to_owned(),
                    services: vec!["db".to_owned(), "cache".to_owned()],
                },
            )
        }

        fn build(g: &mut GraphBuilder, input: ProvisionIn) -> GraphEnd<Smoked> {
            let dns = g.task(
                "dns",
                AllocateDns::node_call(TenantRef {
                    tenant_id: input.tenant_id.clone(),
                }),
            );
            let services: Vec<_> = input
                .services
                .iter()
                .map(|name| {
                    let service = ServiceIn {
                        tenant_id: input.tenant_id.clone(),
                        name: name.clone(),
                        dns: dns.value(),
                    };
                    g.child_after(
                        format!("svc_{name}"),
                        ConfigureService::child_call(service),
                        AllOf::new().completed(&dns),
                    )
                })
                .collect();
            let smoke_input = SmokeIn {
                tenant_id: input.tenant_id.clone(),
                ready: values_of(&services),
            };
            let smoke = g.task_after(
                "smoke",
                SmokeTest::node_call(smoke_input),
                AllOf::new().all_completed(&services),
            );
            g.end(&smoke, AllOf::new().completed(&smoke))
        }
    }

    pub struct OnboardTenant;

    #[perennial::workflow]
    impl BlockingDurableFunction for OnboardTenant {
        const NAME: &'static str = "cmp02_onboard_tenant";
        const VERSION: u16 = 1;
        type Input = Tenant;
        type Output = Onboarded;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).publish(PHASE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            input: Tenant,
        ) -> Result<Onboarded, RunStop<NoError>> {
            let tenant = TenantRef {
                tenant_id: input.tenant_id.clone(),
            };
            ctx.run_inline_step(ValidateTenant::inline_call(tenant.clone()))?;
            ctx.run_database_step(CreateTenantRow::call(tenant.clone()))?;
            ctx.run_child(Provision::child_call(ProvisionIn {
                tenant_id: input.tenant_id.clone(),
                services: input.services.clone(),
            }))?;
            ctx.publish(PHASE, PHASE_PROVISIONED.to_owned());
            ctx.sleep(NOTIFY_SLEEP);
            ctx.run_step(NotifyOwner::step_call(tenant))?;
            Ok(Onboarded {
                tenant_id: input.tenant_id,
                services: input.services,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<ValidateTenant>()
            .blocking_database_step_task::<CreateTenantRow>()
            .blocking_task::<AllocateDns>()
            .blocking_task::<CreateSchema>()
            .blocking_task::<SeedData>()
            .blocking_task::<MigrateUp>()
            .blocking_task::<Verify>()
            .blocking_task::<SmokeTest>()
            .blocking_task::<NotifyOwner>()
            .blocking_durable_function::<OnboardTenant>()
            .graph::<Provision>()
            .blocking_durable_function::<ConfigureService>()
            .graph::<Migrate>()
    }

    pub fn onboard_call(tenant: Tenant) -> DurableFunctionCall<Tenant, Onboarded, NoError> {
        OnboardTenant::call(tenant)
    }
}

/// The definitions of a worker and of the producer of the scenario, on the seats of `mode`.
pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

/// The worker profile of the scenario: four isolated child processes, and the shared groups with database-step
/// connections.
pub fn worker(mode: Mode) -> Worker {
    database_step_worker(&format!("cmp02-{}", mode.name()), ISOLATED_PROCESSES)
}

/// The call that starts the root of the scenario. The call is the same in every mode: it names the durable function by
/// name and version.
pub fn onboard_call(mode: Mode, tenant: Tenant) -> DurableFunctionCall<Tenant, Onboarded, NoError> {
    match mode {
        Mode::Isolated => isolated::onboard_call(tenant),
        Mode::SharedAsync => shared_async::onboard_call(tenant),
        Mode::SharedThread => shared_thread::onboard_call(tenant),
    }
}

// The refs of the runs of the scenario. A ref names a definition by name and version, so the ref of one mode reads the
// runs of every mode.

pub type OnboardRef = DurableRunRef<Tenant, Onboarded, NoError>;
pub type ProvisionRef = GraphRunRef<ProvisionIn, Smoked>;
pub type ServiceRef = DurableRunRef<ServiceIn, ServiceReady, NoError>;
pub type MigrateRef = GraphRunRef<MigrateIn, Migrated>;
pub type SchemaTaskRef = TaskRunRef<ServiceStep, StepDone, NoError>;
pub type MigrateUpTaskRef = TaskRunRef<MigrateIn, MigrateDone, NoError>;

/// The definitions of the child runs, for the reads of a step of a parent.
pub fn provision_definition() -> DefinitionRef<ProvisionRef> {
    isolated::Provision::definition()
}

pub fn service_definition() -> DefinitionRef<ServiceRef> {
    isolated::ConfigureService::definition()
}

pub fn migrate_definition() -> DefinitionRef<MigrateRef> {
    isolated::Migrate::definition()
}

pub fn onboard_ref(id: perennial::WorkflowRunId) -> OnboardRef {
    isolated::OnboardTenant::ref_of(id)
}

pub fn provision_ref(id: perennial::WorkflowRunId) -> ProvisionRef {
    isolated::Provision::ref_of(id)
}

pub fn service_ref(id: perennial::WorkflowRunId) -> ServiceRef {
    isolated::ConfigureService::ref_of(id)
}

pub fn migrate_ref(id: perennial::WorkflowRunId) -> MigrateRef {
    isolated::Migrate::ref_of(id)
}

pub fn schema_task_ref(id: perennial::TaskRunId) -> SchemaTaskRef {
    isolated::CreateSchema::ref_of(id)
}

pub fn seed_task_ref(id: perennial::TaskRunId) -> SchemaTaskRef {
    isolated::SeedData::ref_of(id)
}

pub fn migrate_up_task_ref(id: perennial::TaskRunId) -> MigrateUpTaskRef {
    isolated::MigrateUp::ref_of(id)
}

/// Create the table of the tenant rows in the scenario database (harness side).
pub async fn install_tenant_rows(url: &str) -> Result<(), LedgerError> {
    let client = ledger::connect(url).await?;
    client
        .batch_execute(TENANT_ROWS_SCHEMA)
        .await
        .map_err(|cause| LedgerError::Statement {
            subject: "create the tenant rows table".to_owned(),
            cause: cause.to_string(),
        })
}

/// The tenants whose row the database step committed.
pub async fn tenant_rows(url: &str) -> Result<Vec<String>, LedgerError> {
    let client = ledger::connect(url).await?;
    let rows = client
        .query("SELECT tenant FROM e2e_tenant_rows ORDER BY tenant", &[])
        .await
        .map_err(|cause| LedgerError::Statement {
            subject: "read the tenant rows".to_owned(),
            cause: cause.to_string(),
        })?;
    Ok(rows.iter().map(|row| row.get::<_, String>(0)).collect())
}
