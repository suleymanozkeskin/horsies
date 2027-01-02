//! SQL-level worker liveness and network-fault tests against live PostgreSQL.
//!
//! Uses an in-process TCP fault proxy (`TcpFaultProxy`) that supports normal
//! pass-through, silent blackhole (stalls traffic without FIN/RST), and peer
//! reset (drops open sockets and rejects reconnects) to exercise the worker
//! beat runtime, monotonic watchdog, claim gate, and peer reaper end-to-end.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{lookup_host, TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::worker::reconnect_flush::LastRegain;
use crate::worker::recovery::owner_gone::{
    declare_stalled_workers_dead, reap_unreaped_workers, OwnerDeathTracker, ReapWorkersOptions,
};
use crate::worker::runner_beats::{
    test_beat_pool, worker_beat_pool, worker_session_beat_pool, ChildKillOutcome, FnChildKillHook,
    FnLeaseSink, FnSelfStopHook, SelfStopReason, SelfStopTrigger, WorkerBeatRuntime,
    WorkerBeatRuntimeConfig,
};
use perennial_core_db::db::{
    parse_connection_url, CheckoutClass, ConnectPlan, ConnectPurpose, ConnectionAge,
    ConnectionEnvironment, CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve,
    StatementProtocol, TypedStatement, WorkDeadline,
};
use perennial_core_db::db_test_support::silent_server::LostHost;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement, WorkflowDeclaration,
    WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_store::test_support::registries::registration_on;
use perennial_core_store::test_support::TestDatabase;

/// The self-stop time of the workers of these tests. A machine that stands still
/// for this long stops the worker before the fault of the test. Engine tuning: a
/// longer time bears a longer stand-still and makes each test of a self-stop as much
/// longer; the assertions compare with the times of the worker.
const SELF_STOP_AFTER: Duration = Duration::from_secs(3);

/// The longest wait for a self-stop after the fault: [`SELF_STOP_AFTER`], and time for
/// a loaded machine.
const SELF_STOP_WAIT: Duration = Duration::from_secs(10);

/// The longest wait for a fact that one or two beats bring.
const BEAT_FACT_BOUND: Duration = Duration::from_secs(5);

/// Forwarding behavior of [`TcpFaultProxy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProxyMode {
    /// Forward bytes bidirectionally between client and PostgreSQL.
    PassThrough,
    /// Silently stall reads and writes without sending FIN or RST.
    Blackhole,
    /// Immediately drop active connections and close any new connections.
    ResetPeer,
}

/// Self-contained in-process TCP fault proxy sitting between a beat pool and
/// PostgreSQL.
struct TcpFaultProxy {
    addr: SocketAddr,
    mode_tx: watch::Sender<ProxyMode>,
    cancel: CancellationToken,
}

impl TcpFaultProxy {
    async fn start(upstream_addr: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind in-process TCP fault proxy");
        let addr = listener.local_addr().expect("proxy local addr");
        let (mode_tx, mode_rx) = watch::channel(ProxyMode::PassThrough);
        let cancel = CancellationToken::new();

        let accept_cancel = cancel.clone();
        drop(tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    biased;
                    () = accept_cancel.cancelled() => return,
                    res = listener.accept() => res,
                };
                let Ok((client, _peer)) = accepted else {
                    return;
                };
                let conn_mode = mode_rx.clone();
                let conn_cancel = accept_cancel.clone();
                drop(tokio::spawn(async move {
                    handle_proxy_connection(client, upstream_addr, conn_mode, conn_cancel).await;
                }));
            }
        }));

        Self {
            addr,
            mode_tx,
            cancel,
        }
    }

    fn set_mode(&self, mode: ProxyMode) {
        let _ = self.mode_tx.send(mode);
    }

    fn proxy_url_for(&self, db_url: &str) -> String {
        perennial_core_store::test_support::proxied_url(db_url, self.addr)
    }
}

impl Drop for TcpFaultProxy {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn write_chunk_or_interrupt(
    stream: &mut TcpStream,
    data: &[u8],
    mode_rx: &mut watch::Receiver<ProxyMode>,
    cancel: &CancellationToken,
) -> Result<(), ()> {
    let mut written = 0;
    while written < data.len() {
        let mode = *mode_rx.borrow_and_update();
        match mode {
            ProxyMode::ResetPeer => return Err(()),
            ProxyMode::Blackhole => {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(()),
                    changed = mode_rx.changed() => {
                        if changed.is_err() {
                            return Err(());
                        }
                    }
                }
            }
            ProxyMode::PassThrough => {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(()),
                    changed = mode_rx.changed() => {
                        if changed.is_err() {
                            return Err(());
                        }
                    }
                    res = stream.write(&data[written..]) => {
                        match res {
                            Ok(0) | Err(_) => return Err(()),
                            Ok(n) => written += n,
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

async fn handle_proxy_connection(
    mut client: TcpStream,
    upstream_addr: SocketAddr,
    mut mode_rx: watch::Receiver<ProxyMode>,
    cancel: CancellationToken,
) {
    loop {
        let mode = *mode_rx.borrow_and_update();
        match mode {
            ProxyMode::PassThrough => break,
            ProxyMode::ResetPeer => return,
            ProxyMode::Blackhole => {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    changed = mode_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    }

    let mut upstream = tokio::select! {
        biased;
        () = cancel.cancelled() => return,
        res = TcpStream::connect(upstream_addr) => match res {
            Ok(stream) => stream,
            Err(_) => return,
        },
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);

    let mut c2u = [0u8; 8192];
    let mut u2c = [0u8; 8192];

    loop {
        let mode = *mode_rx.borrow_and_update();
        match mode {
            ProxyMode::ResetPeer => return,
            ProxyMode::Blackhole => {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    changed = mode_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
            ProxyMode::PassThrough => {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    changed = mode_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                    read = client.read(&mut c2u) => {
                        match read {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                if write_chunk_or_interrupt(&mut upstream, &c2u[..n], &mut mode_rx, &cancel).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    read = upstream.read(&mut u2c) => {
                        match read {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                if write_chunk_or_interrupt(&mut client, &u2c[..n], &mut mode_rx, &cancel).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Extracts `(host, port)` from a PostgreSQL URL and resolves it to a socket
/// address.
async fn resolve_pg_addr(db_url: &str) -> SocketAddr {
    let (_scheme, rest) = db_url.split_once("://").expect("URL has scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host_port = match authority.rsplit_once('@') {
        Some((_, hp)) => hp,
        None => authority,
    };

    let (host, port) = if let Some(after_open) = host_port.strip_prefix('[') {
        let (ipv6, remainder) = after_open.split_once(']').expect("closing IPv6 bracket");
        let port = remainder
            .strip_prefix(':')
            .map(|p| p.parse::<u16>().expect("valid port"))
            .unwrap_or(5432);
        (ipv6, port)
    } else if let Some((h, p)) = host_port.rsplit_once(':') {
        (h, p.parse::<u16>().expect("valid port"))
    } else {
        (host_port, 5432)
    };

    lookup_host((host, port))
        .await
        .expect("resolve PostgreSQL host:port")
        .next()
        .expect("at least one PostgreSQL socket address")
}

/// Replaces only the `host[:port]` authority segment of `db_url` with
/// `proxy_addr`, preserving scheme, credentials, database name, and query.
fn direct_pool_for(url: &str) -> CorePool {
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env)
        .expect("valid test url")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let plan = PoolPlan {
        role: PoolRole::WorkerProfile,
        sizing: PoolSizing::new(4, Reserve::NoReserve).expect("valid sizing"),
        checkout_wait: Duration::from_secs(5),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

fn minimal_worker_request(name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: std::process::id() as i32,
            hostname: "liveness-fault-host".to_owned(),
            process_name: name.to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![],
        error_codes: vec![],
        queues: vec![],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 7,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// A worker with no definitions and the cluster settings of
/// [`reapable_worker_request`]: the newest registration sets them, and with
/// them the cluster cap.
fn peer_worker_request(name: &str) -> RegistrationRequest {
    RegistrationRequest {
        cluster_settings: reapable_worker_request(name).cluster_settings,
        ..minimal_worker_request(name)
    }
}

fn reapable_worker_request(name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: std::process::id() as i32,
            hostname: "liveness-fault-host".to_owned(),
            process_name: name.to_owned(),
            capabilities: vec![1, 2],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![
            RetentionClassDeclaration {
                family: RetentionFamily::Task,
                kind: RetentionKind::Period { days: 14 },
            },
            RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind: RetentionKind::Period { days: 14 },
            },
        ],
        error_codes: vec![],
        queues: vec![QueueDeclaration {
            name: "fault-q".to_owned(),
            priority: 50,
            permit_limit: Some(4),
            stripe_count: Some(2),
        }],
        run_limits: vec![],
        tasks: vec![TaskDeclaration {
            name: "task.fault".to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "fault-q".to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(b"opts".to_vec()),
            published_value_names: vec![],
        }],
        workflows: vec![WorkflowDeclaration {
            name: "wf.fault".to_owned(),
            form: WorkflowForm::DurableFunction,
            signals: vec![],
            published_value_names: vec![],
        }],
        workflow_versions: vec![WorkflowVersionDeclaration {
            workflow_name: "wf.fault".to_owned(),
            body: WorkflowVersionBody::DurableFunction {
                segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                observed_definitions: vec![],
                sent_definitions: vec![],
            },
            version: 1,
            wake_up_queue: "fault-q".to_owned(),
            wake_up_priority: 50,
            execution_mode: ExecutionMode::SharedAsync,
            run_limit: None,
            run_deadline: perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
            run_hooks: vec![],
            step_definitions: vec![],
            signals: vec![],
            retention: Some(RetentionKind::Period { days: 14 }),
        }],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: Some(
                perennial_core_model::core::declarations::ClusterCapDeclaration {
                    limit: 6,
                    stripes: Some(2),
                },
            ),
            worker_snapshot_days: 7,
            incident_record_days: 14,
            request_record_days: 10,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// Seeds one claimed attempt (`state = 2`) and one claimed wake-up (`state = 2`)
/// owned by the registered worker, decrementing their permit stripes.
async fn seed_claimed_entries_for_worker(
    client: &tokio_postgres::Client,
    ids: &perennial_core_store::broker::registries::RegisteredIds,
) -> (Uuid, Uuid) {
    let worker_id = ids.worker_id;
    let queue_id = ids.queues["fault-q"];
    let queue_pool_id = ids.queue_permit_pools["fault-q"];
    let cluster_pool_id = ids
        .cluster_permit_pool
        .expect("cluster permit pool created");
    let task_name_id = ids.task_names["task.fault"];
    let wf_version_id = ids.workflow_versions[&("wf.fault".to_owned(), 1)];
    let attempt_route_id = ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
    let wake_up_route_id =
        ids.wake_up_routes[&(queue_id, wf_version_id, ExecutionMode::SharedAsync)];
    let task_rc_id = ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    }];
    let wf_rc_id = ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 14 },
    }];

    client
        .execute(
            "UPDATE perennial.perennial_queue_permit_stripes SET free = free - 1 \
             WHERE (pool_id = $1 AND stripe IN (1, 2)) OR (pool_id = $2 AND stripe IN (1, 2))",
            &[&queue_pool_id, &cluster_pool_id],
        )
        .await
        .expect("decrement permit stripes for claimed entries");

    let task_run_id = Uuid::new_v4();
    let wf_run_id = Uuid::new_v4();

    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue ( \
                 task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
                 lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
                 begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, \
                 run_limit_id, priority, state, attempt, claims, origin, suspect_count, \
                 stop_cause, retention_class_id, queue_stripe, cluster_stripe \
             ) VALUES ( \
                 $1, NULL, NULL, perennial.perennial_now(), NULL, \
                 perennial.perennial_now() + interval '60 seconds', perennial.perennial_now(), NULL, \
                 nextval('perennial.perennial_claim_generation'), NULL, \
                 NULL, NULL, NULL, $2, $3, $4, \
                 NULL, 50, 2, 1, 1, 1, 0, \
                 NULL, $5, 1, 1 \
             )",
            &[
                &task_run_id,
                &attempt_route_id,
                &worker_id,
                &task_name_id,
                &task_rc_id,
            ],
        )
        .await
        .expect("seed claimed attempt");

    client
        .execute(
            "INSERT INTO perennial.perennial_wake_up_queue ( \
                 workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
                 parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
                 worker_id, run_limit_id, priority, state, retention_class_id, \
                 queue_stripe, cluster_stripe \
             ) VALUES ( \
                 $1, NULL, perennial.perennial_now(), NULL, perennial.perennial_now(), \
                 NULL, nextval('perennial.perennial_claim_generation'), NULL, NULL, $2, \
                 $3, NULL, 50, 2, $4, \
                 2, 2 \
             )",
            &[&wf_run_id, &wake_up_route_id, &worker_id, &wf_rc_id],
        )
        .await
        .expect("seed claimed wake-up");

    (task_run_id, wf_run_id)
}

/// Waits until no beat of the worker reached the database for two beat intervals: the
/// outage holds them back. Panics when beats still arrive after half the self-stop
/// time of `timing`.
async fn wait_for_held_beats(
    client: &tokio_postgres::Client,
    worker_id: i32,
    timing: WorkerLivenessTiming,
) {
    let deadline = Instant::now() + timing.self_stop_after / 2;
    let mut before = wait_for_db_beat_count(client, worker_id, 0, BEAT_FACT_BOUND).await;
    loop {
        tokio::time::sleep(timing.beat_interval * 2).await;
        let after = wait_for_db_beat_count(client, worker_id, 0, BEAT_FACT_BOUND).await;
        if after == before {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "beats reach the database in the outage: {before}, then {after}"
        );
        before = after;
    }
}

/// Waits until `reached`. Panics with `what` after [`BEAT_FACT_BOUND`].
async fn wait_for(what: &str, reached: impl Fn() -> bool) {
    let deadline = Instant::now() + BEAT_FACT_BOUND;
    while !reached() {
        assert!(
            Instant::now() < deadline,
            "not within {BEAT_FACT_BOUND:?}: {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_db_beat_count(
    client: &tokio_postgres::Client,
    worker_id: i32,
    min_beats: i64,
    timeout: Duration,
) -> i64 {
    let deadline = Instant::now() + timeout;
    loop {
        let count: i64 = client
            .query_one(
                "SELECT beat_count FROM perennial.perennial_workers WHERE worker_id = $1",
                &[&worker_id],
            )
            .await
            .expect("read beat_count")
            .get(0);
        if count >= min_beats {
            return count;
        }
        assert!(
            Instant::now() < deadline,
            "worker {worker_id} did not reach beat_count >= {min_beats} (stuck at {count})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Blackholing the beat TCP connection causes the worker to close its claim
/// gate, kill held child processes, and self-stop with exit code 5 inside
/// `[T_self, T_self + 350ms]` and strictly before any peer reaper can declare
/// it dead at `T_dead`, after which the peer reaps claimed entries, removes
/// `perennial_worker_workflow_versions`, and marks `reaped_at`.
#[tokio::test]
async fn fault_beat_blackhole_self_stops_before_reaper_death_span() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let direct_pool = direct_pool_for(db.url());

    let ids = register_worker(&mut client, &reapable_worker_request("fault-blackhole"))
        .await
        .expect("register target worker");
    let reaper_ids = register_worker(&mut client, &peer_worker_request("fault-reaper"))
        .await
        .expect("register peer reaper");
    let (task_run_id, wf_run_id) = seed_claimed_entries_for_worker(&client, &ids).await;

    let upstream = resolve_pg_addr(db.url()).await;
    let proxy = TcpFaultProxy::start(upstream).await;
    let proxy_url = proxy.proxy_url_for(db.url());
    let beat_pool = Arc::new(test_beat_pool(&proxy_url));

    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(120),
        SELF_STOP_AFTER,
        Duration::from_millis(300),
        Duration::from_millis(150),
    )
    .expect("valid timing");
    let death_span = timing.death_span();
    assert_eq!(death_span, Duration::from_millis(3_570));

    let liveness = LivenessState::new(CancellationToken::new());
    let leases: Arc<Mutex<Vec<Option<Duration>>>> = Arc::new(Mutex::new(Vec::new()));
    let leases_clone = Arc::clone(&leases);

    let kill_calls = Arc::new(AtomicUsize::new(0));
    let kill_calls_for_kill = Arc::clone(&kill_calls);
    let kill_calls_for_stop = Arc::clone(&kill_calls);
    let kill_at: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let kill_at_for_kill = Arc::clone(&kill_at);
    let kill_at_for_stop = Arc::clone(&kill_at);
    let (stop_tx, stop_rx) =
        mpsc::sync_channel::<(SelfStopTrigger, Instant, Option<Instant>, usize)>(1);

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(move |lease| {
                leases_clone.lock().expect("leases lock").push(lease);
            })),
            child_kill_hook: Arc::new(FnChildKillHook(
                move |_reason: &SelfStopReason, _wait: Duration| {
                    *kill_at_for_kill.lock().expect("kill_at lock") = Some(Instant::now());
                    kill_calls_for_kill.fetch_add(1, Ordering::AcqRel);
                    ChildKillOutcome::AllExited { killed: 1 }
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let stop_instant = Instant::now();
                let killed_instant = *kill_at_for_stop.lock().expect("kill_at lock");
                let kills_before_stop = kill_calls_for_stop.load(Ordering::Acquire);
                let _ =
                    stop_tx.try_send((trigger, stop_instant, killed_instant, kills_before_stop));
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let gate = runtime.gate();

    // Verify live beats commit and leases arrive before injecting blackhole.
    let beats_before_cut =
        wait_for_db_beat_count(&client, ids.worker_id, 2, Duration::from_secs(5)).await;
    assert!(beats_before_cut >= 2);
    let lease_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let count = {
            let recorded = leases.lock().expect("leases lock");
            if recorded.len() >= 2 {
                assert!(recorded.iter().all(|lease| lease.is_some()));
                break;
            }
            recorded.len()
        };
        assert!(
            Instant::now() < lease_deadline,
            "expected at least 2 lease updates before fault, got {count}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_for("the claim gate is open", || gate.is_claim_allowed()).await;

    // Cut beat channel via silent TCP blackhole and begin peer liveness tracking.
    proxy.set_mode(ProxyMode::Blackhole);
    perennial_core_store::test_support::set_death_spans(db.url(), death_span).await;
    let mut tracker = OwnerDeathTracker::new();
    let t_obs0 = Instant::now();
    let initial_declared = declare_stalled_workers_dead(
        &direct_pool,
        StatementLog::Off,
        &mut tracker,
        t_obs0,
        Some(reaper_ids.worker_id),
    )
    .await
    .expect("initial reaper observation");
    assert!(initial_declared.is_empty());

    // Wait for watchdog self-stop while blackhole remains active.
    let (trigger, self_stop_at, child_kill_at_opt, kills_before_stop) =
        tokio::task::spawn_blocking(move || {
            stop_rx
                .recv_timeout(SELF_STOP_WAIT)
                .expect("watchdog must fire BeatSilenceElapsed self-stop")
        })
        .await
        .expect("recv join");

    let child_kill_at = child_kill_at_opt.expect("child kill hook ran");
    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert_eq!(trigger.exit_code, 5);
    assert!(
        matches!(trigger.reason, SelfStopReason::BeatSilenceElapsed { .. }),
        "expected BeatSilenceElapsed, got {:?}",
        trigger.reason
    );
    assert!(
        trigger.elapsed_since_last_beat >= timing.self_stop_after,
        "self-stop fired before T_self: {:?}",
        trigger.elapsed_since_last_beat
    );
    assert!(
        trigger.elapsed_since_last_beat <= timing.self_stop_after + Duration::from_millis(350),
        "self-stop exceeded [T_self, T_self + 350ms]: {:?}",
        trigger.elapsed_since_last_beat
    );
    assert_eq!(
        kills_before_stop, 1,
        "ChildKillHook must run before SelfStopHook"
    );
    assert!(
        child_kill_at <= self_stop_at,
        "child kill must precede self-stop"
    );
    assert!(
        child_kill_at.saturating_duration_since(t_obs0) < death_span,
        "child kill must occur strictly before T_dead ({death_span:?})"
    );
    assert!(
        self_stop_at.saturating_duration_since(t_obs0) < death_span,
        "self-stop must occur strictly before T_dead ({death_span:?})"
    );
    assert!(
        !gate.is_claim_allowed(),
        "claim gate must be closed after self-stop"
    );

    // Peer reaper MUST NOT declare the worker dead before T_dead elapses,
    // and MUST declare it dead strictly after self-stop & child kill.
    let reap_deadline = Instant::now() + Duration::from_secs(5);
    let declared_at = loop {
        let now = Instant::now();
        let declared = declare_stalled_workers_dead(
            &direct_pool,
            StatementLog::Off,
            &mut tracker,
            now,
            Some(reaper_ids.worker_id),
        )
        .await
        .expect("reaper observation pass");
        if now.saturating_duration_since(t_obs0) < death_span {
            assert!(
                declared.is_empty(),
                "reaper declared worker dead before T_dead: elapsed={:?}, T_dead={death_span:?}",
                now.saturating_duration_since(t_obs0)
            );
        }
        if !declared.is_empty() {
            assert_eq!(declared.len(), 1);
            assert_eq!(declared[0].worker_id, ids.worker_id);
            break now;
        }
        assert!(
            Instant::now() < reap_deadline,
            "peer reaper never declared stalled worker dead"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    };

    assert!(
        declared_at.saturating_duration_since(t_obs0) >= death_span,
        "death declaration happened before T_dead"
    );
    assert!(
        declared_at > self_stop_at && declared_at > child_kill_at,
        "death declaration must occur strictly after self-stop and child kill"
    );

    // Reap dead worker: claimed entries released, workflow versions deleted, reaped_at set.
    let reap = reap_unreaped_workers(
        &direct_pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        None,
    )
    .await
    .expect("reap dead worker");
    assert_eq!(reap.workers.len(), 1);
    assert_eq!(reap.workers[0].worker_id, ids.worker_id);
    assert_eq!(reap.workers[0].claimed_attempts_released, 1);
    assert_eq!(reap.workers[0].claimed_wake_ups_released, 1);
    assert_eq!(reap.workers[0].permits_returned, 4);
    assert_eq!(reap.workers[0].workflow_versions_deleted, 1);
    assert!(reap.workers[0].reaped_at.is_some());

    let attempt_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("query attempt state")
        .get(0);
    assert_eq!(attempt_state, 1);

    let wake_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&wf_run_id],
        )
        .await
        .expect("query wake-up state")
        .get(0);
    assert_eq!(wake_state, 1);

    let wv_remaining: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("count workflow versions")
        .get(0);
    assert_eq!(wv_remaining, 0);

    let worker_row = client
        .query_one(
            "SELECT dead_at, reaped_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("query dead_at and reaped_at");
    let dead_at: DateTime<Utc> = worker_row.get(0);
    let reaped_at: DateTime<Utc> = worker_row.get(1);
    assert!(reaped_at >= dead_at);

    runtime.stop();
}

/// Holding `LOCK TABLE perennial_workers IN ACCESS EXCLUSIVE MODE` genuinely
/// blocks worker beat writes in `pg_locks` (`granted = false`), causing the
/// worker to self-stop, close its claim gate, and kill held children strictly
/// before `T_dead` while the lock is still held; once unlocked, the peer
/// reaper marks `dead_at`, reaps claimed rows & workflow versions, and sets
/// `reaped_at`.
#[tokio::test]
async fn fault_table_lock_on_workers_triggers_self_stop_before_reaper_death_span() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let direct_pool = direct_pool_for(db.url());

    let ids = register_worker(&mut client, &reapable_worker_request("fault-table-lock"))
        .await
        .expect("register target worker");
    let reaper_ids = register_worker(&mut client, &peer_worker_request("fault-lock-reaper"))
        .await
        .expect("register peer reaper");
    let (task_run_id, wf_run_id) = seed_claimed_entries_for_worker(&client, &ids).await;

    let beat_pool = Arc::new(test_beat_pool(db.url()));
    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(160),
        SELF_STOP_AFTER,
        Duration::from_millis(300),
        Duration::from_millis(150),
    )
    .expect("valid timing");
    let death_span = timing.death_span();
    assert_eq!(death_span, Duration::from_millis(3_610));

    let liveness = LivenessState::new(CancellationToken::new());
    let kill_calls = Arc::new(AtomicUsize::new(0));
    let kill_calls_for_kill = Arc::clone(&kill_calls);
    let kill_calls_for_stop = Arc::clone(&kill_calls);
    let kill_at: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let kill_at_for_kill = Arc::clone(&kill_at);
    let kill_at_for_stop = Arc::clone(&kill_at);
    let (stop_tx, stop_rx) =
        mpsc::sync_channel::<(SelfStopTrigger, Instant, Option<Instant>, usize)>(1);

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                move |_reason: &SelfStopReason, _wait: Duration| {
                    *kill_at_for_kill.lock().expect("kill_at lock") = Some(Instant::now());
                    kill_calls_for_kill.fetch_add(1, Ordering::AcqRel);
                    ChildKillOutcome::AllExited { killed: 1 }
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let stop_instant = Instant::now();
                let killed_instant = *kill_at_for_stop.lock().expect("kill_at lock");
                let kills_before_stop = kill_calls_for_stop.load(Ordering::Acquire);
                let _ =
                    stop_tx.try_send((trigger, stop_instant, killed_instant, kills_before_stop));
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let gate = runtime.gate();

    let _ = wait_for_db_beat_count(&client, ids.worker_id, 2, Duration::from_secs(5)).await;

    // Peer reaper records initial live observation before the table lock lands.
    perennial_core_store::test_support::set_death_spans(db.url(), death_span).await;
    let mut tracker = OwnerDeathTracker::new();
    let t_obs0 = Instant::now();
    let init = declare_stalled_workers_dead(
        &direct_pool,
        StatementLog::Off,
        &mut tracker,
        t_obs0,
        Some(reaper_ids.worker_id),
    )
    .await
    .expect("initial peer observation");
    assert!(init.is_empty());

    // Acquire ACCESS EXCLUSIVE lock on perennial_workers in a separate transaction.
    let mut blocker = db.connect().await;
    let blocker_tx = blocker.transaction().await.expect("start lock transaction");
    blocker_tx
        .execute(
            "LOCK TABLE perennial.perennial_workers IN ACCESS EXCLUSIVE MODE",
            &[],
        )
        .await
        .expect("acquire ACCESS EXCLUSIVE lock on perennial_workers");

    // Wake beat writer so its UPDATE blocks immediately on perennial_workers.
    runtime.trigger_beat_now();

    // Prove via pg_locks that the worker beat query is genuinely blocked waiting
    // on perennial_workers (granted = false).
    let observer = db.connect().await;
    let lock_wait_deadline = Instant::now() + Duration::from_secs(2);
    let mut saw_blocked_beat = false;
    while Instant::now() < lock_wait_deadline {
        let waiting_locks: i64 = observer
            .query_one(
                "SELECT count(*) \
                 FROM pg_locks l \
                 JOIN pg_class c ON c.oid = l.relation \
                 WHERE c.relname = 'perennial_workers' \
                   AND l.granted = false",
                &[],
            )
            .await
            .expect("query pg_locks")
            .get(0);
        if waiting_locks >= 1 {
            saw_blocked_beat = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        saw_blocked_beat,
        "expected worker beat query to appear waiting (granted = false) on perennial_workers in pg_locks"
    );

    // Hold the table lock until watchdog self-stop fires.
    let (trigger, self_stop_at, child_kill_at_opt, kills_before_stop) =
        tokio::task::spawn_blocking(move || {
            stop_rx
                .recv_timeout(SELF_STOP_WAIT)
                .expect("watchdog must self-stop while table lock is held")
        })
        .await
        .expect("recv join");

    let child_kill_at = child_kill_at_opt.expect("child kill hook ran");
    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert!(matches!(
        trigger.reason,
        SelfStopReason::BeatSilenceElapsed { .. }
    ));
    assert!(
        !gate.is_claim_allowed(),
        "claim gate must be closed while lock is held"
    );
    assert_eq!(
        kills_before_stop, 1,
        "ChildKillHook must run before SelfStopHook"
    );
    assert!(child_kill_at <= self_stop_at);
    assert!(
        trigger.elapsed_since_last_beat < death_span,
        "self-stop elapsed {:?} must be strictly below T_dead ({death_span:?})",
        trigger.elapsed_since_last_beat
    );
    assert!(
        child_kill_at.saturating_duration_since(t_obs0) < death_span,
        "child kill must finish strictly before T_dead while lock is still held"
    );

    // Release the table lock; peer reaper marks dead_at and reaps the worker.
    blocker_tx.rollback().await.expect("rollback table lock");

    let reap_deadline = Instant::now() + Duration::from_secs(5);
    let declared_at = loop {
        let now = Instant::now();
        let declared = declare_stalled_workers_dead(
            &direct_pool,
            StatementLog::Off,
            &mut tracker,
            now,
            Some(reaper_ids.worker_id),
        )
        .await
        .expect("reaper declaration pass");
        if !declared.is_empty() {
            assert_eq!(declared.len(), 1);
            assert_eq!(declared[0].worker_id, ids.worker_id);
            break now;
        }
        assert!(
            Instant::now() < reap_deadline,
            "peer reaper did not declare worker dead"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    };
    assert!(declared_at > self_stop_at);

    let reap = reap_unreaped_workers(
        &direct_pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        None,
    )
    .await
    .expect("reap locked-out worker");
    assert_eq!(reap.workers.len(), 1);
    assert_eq!(reap.workers[0].claimed_attempts_released, 1);
    assert_eq!(reap.workers[0].claimed_wake_ups_released, 1);
    assert_eq!(reap.workers[0].workflow_versions_deleted, 1);
    assert!(reap.workers[0].reaped_at.is_some());

    let attempt_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read released attempt")
        .get(0);
    assert_eq!(attempt_state, 1);

    let wake_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&wf_run_id],
        )
        .await
        .expect("read released wake-up")
        .get(0);
    assert_eq!(wake_state, 1);

    let wv_after: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("count workflow versions after reap")
        .get(0);
    assert_eq!(wv_after, 0);

    let worker_row = client
        .query_one(
            "SELECT dead_at, reaped_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("read dead_at and reaped_at");
    let dead_at: DateTime<Utc> = worker_row.get(0);
    let reaped_at: DateTime<Utc> = worker_row.get(1);
    assert!(reaped_at >= dead_at);

    runtime.stop();
}

/// When the main database pool remains completely healthy and fast (`SELECT 1`
/// < 50ms) while the dedicated beat pool's TCP channel is blackholed past
/// `T_self`, the lock-free `LivenessGate` closes to `false` and never reopens
/// after self-stop even if connectivity returns.
#[tokio::test]
async fn fault_claim_gate_stays_closed_when_main_pool_healthy_and_beats_blackholed() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &minimal_worker_request("fault-split-pool"))
        .await
        .expect("register worker");

    let main_pool = direct_pool_for(db.url());
    let ping_stmt = TypedStatement::new("fault_main_pool_ping", "SELECT 1::int4 AS ok", &[]);
    let ping_bound = ping_stmt.bind().finish();

    // Warm up the direct main pool connection before fault injection.
    let warmup = main_pool
        .query(
            CheckoutClass::Batch,
            &ping_bound,
            WorkDeadline::caller_work(Duration::from_secs(5)),
        )
        .await
        .expect("warm up direct main pool");
    assert_eq!(warmup.len(), 1);

    let upstream = resolve_pg_addr(db.url()).await;
    let proxy = TcpFaultProxy::start(upstream).await;
    let beat_pool = Arc::new(test_beat_pool(&proxy.proxy_url_for(db.url())));

    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(120),
        SELF_STOP_AFTER,
        Duration::from_millis(250),
        Duration::from_millis(100),
    )
    .expect("valid timing");

    let liveness = LivenessState::new(CancellationToken::new());
    let (stop_tx, stop_rx) = mpsc::sync_channel::<SelfStopTrigger>(1);

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::AllExited {
                    killed: 0,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let _ = stop_tx.try_send(trigger);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let gate = runtime.gate();

    let _ = wait_for_db_beat_count(&client, ids.worker_id, 2, Duration::from_secs(5)).await;
    wait_for("the claim gate is open", || gate.is_claim_allowed()).await;

    // Blackhole ONLY the beat pool proxy; main pool stays directly connected.
    proxy.set_mode(ProxyMode::Blackhole);

    // Main pool responds cleanly during the beat blackhole.
    let during_rows = main_pool
        .query(
            CheckoutClass::Batch,
            &ping_bound,
            WorkDeadline::caller_work(Duration::from_secs(5)),
        )
        .await
        .expect("main pool stays healthy during beat blackhole");
    assert_eq!(during_rows.len(), 1);

    // Wait for watchdog self-stop on the blackholed beat channel.
    let trigger = tokio::task::spawn_blocking(move || {
        stop_rx
            .recv_timeout(SELF_STOP_WAIT)
            .expect("watchdog fires self-stop")
    })
    .await
    .expect("recv join");
    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert!(matches!(
        trigger.reason,
        SelfStopReason::BeatSilenceElapsed { .. }
    ));
    assert!(
        !gate.is_claim_allowed(),
        "claim gate must close on self-stop"
    );

    // Restore beat proxy and prove claim gate NEVER reopens while main pool stays healthy.
    proxy.set_mode(ProxyMode::PassThrough);
    runtime.trigger_beat_now();
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert!(
        !gate.is_claim_allowed(),
        "claim gate must never reopen after self-stop"
    );

    let after_rows = main_pool
        .query(
            CheckoutClass::Batch,
            &ping_bound,
            WorkDeadline::caller_work(Duration::from_secs(5)),
        )
        .await
        .expect("main pool remains healthy after self-stop");
    assert_eq!(after_rows.len(), 1);

    runtime.stop();
}

/// Immediate TCP peer resets and rejected reconnects on the beat channel cause
/// strictly monotonic `beat_count` advancement across failed attempts without
/// repeating values, self-stop and child kill within `T_self` (before
/// `T_dead`), and clean peer reaping afterward.
#[tokio::test]
async fn fault_silent_peer_and_socket_reset_self_stops_and_reaps_cleanly() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let direct_pool = direct_pool_for(db.url());

    let ids = register_worker(&mut client, &reapable_worker_request("fault-reset-peer"))
        .await
        .expect("register worker");
    let reaper_ids = register_worker(&mut client, &peer_worker_request("fault-reset-reaper"))
        .await
        .expect("register reaper");
    let (task_run_id, wf_run_id) = seed_claimed_entries_for_worker(&client, &ids).await;

    let upstream = resolve_pg_addr(db.url()).await;
    let proxy = TcpFaultProxy::start(upstream).await;
    let beat_pool = Arc::new(test_beat_pool(&proxy.proxy_url_for(db.url())));

    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(120),
        SELF_STOP_AFTER,
        Duration::from_millis(300),
        Duration::from_millis(150),
    )
    .expect("valid timing");
    let death_span = timing.death_span();
    assert_eq!(death_span, Duration::from_millis(3_570));

    let liveness = LivenessState::new(CancellationToken::new());
    let kill_calls = Arc::new(AtomicUsize::new(0));
    let kill_calls_for_kill = Arc::clone(&kill_calls);
    let kill_calls_for_stop = Arc::clone(&kill_calls);
    let (stop_tx, stop_rx) = mpsc::sync_channel::<(SelfStopTrigger, Instant, usize)>(1);

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                move |_reason: &SelfStopReason, _wait: Duration| {
                    kill_calls_for_kill.fetch_add(1, Ordering::AcqRel);
                    ChildKillOutcome::AllExited { killed: 1 }
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let kills = kill_calls_for_stop.load(Ordering::Acquire);
                let _ = stop_tx.try_send((trigger, Instant::now(), kills));
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let gate = runtime.gate();

    let _ = wait_for_db_beat_count(&client, ids.worker_id, 2, Duration::from_secs(5)).await;

    // Flip proxy to ResetPeer: drops active sockets and closes reconnects immediately.
    proxy.set_mode(ProxyMode::ResetPeer);
    perennial_core_store::test_support::set_death_spans(db.url(), death_span).await;
    let mut tracker = OwnerDeathTracker::new();
    let t_obs0 = Instant::now();
    assert!(declare_stalled_workers_dead(
        &direct_pool,
        StatementLog::Off,
        &mut tracker,
        t_obs0,
        Some(reaper_ids.worker_id),
    )
    .await
    .expect("initial reaper pass")
    .is_empty());

    let (trigger, self_stop_at, kills_before_stop) = tokio::task::spawn_blocking(move || {
        stop_rx
            .recv_timeout(SELF_STOP_WAIT)
            .expect("watchdog must self-stop under ResetPeer")
    })
    .await
    .expect("recv join");

    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert!(matches!(
        trigger.reason,
        SelfStopReason::BeatSilenceElapsed { .. }
    ));
    assert!(trigger.elapsed_since_last_beat >= timing.self_stop_after);
    assert!(trigger.elapsed_since_last_beat < death_span);
    assert_eq!(kills_before_stop, 1);
    assert!(!gate.is_claim_allowed());

    // Monotonic beat_count in memory must have advanced strictly past the last
    // DB-committed value as retries attempted and failed without reusing counters.
    let db_beat_after_stop: i64 = client
        .query_one(
            "SELECT beat_count FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("read final DB beat_count")
        .get(0);
    let mem_beat_after_stop = liveness.current_beat_count();
    assert!(
        mem_beat_after_stop > db_beat_after_stop,
        "expected monotonic counter ({mem_beat_after_stop}) to advance past DB beat_count ({db_beat_after_stop}) across failed attempts"
    );

    // Peer reaper declares dead strictly after T_dead and after self-stop, then reaps.
    let reap_deadline = Instant::now() + Duration::from_secs(5);
    let declared_at = loop {
        let now = Instant::now();
        let declared = declare_stalled_workers_dead(
            &direct_pool,
            StatementLog::Off,
            &mut tracker,
            now,
            Some(reaper_ids.worker_id),
        )
        .await
        .expect("reaper pass");
        if !declared.is_empty() {
            assert_eq!(declared.len(), 1);
            assert_eq!(declared[0].worker_id, ids.worker_id);
            break now;
        }
        assert!(
            Instant::now() < reap_deadline,
            "reaper did not declare worker dead"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    };
    assert!(
        declared_at.saturating_duration_since(t_obs0) >= death_span,
        "death declaration happened before T_dead"
    );
    assert!(declared_at > self_stop_at);

    let reap = reap_unreaped_workers(
        &direct_pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        None,
    )
    .await
    .expect("reap reset worker");
    assert_eq!(reap.workers.len(), 1);
    assert_eq!(reap.workers[0].claimed_attempts_released, 1);
    assert_eq!(reap.workers[0].claimed_wake_ups_released, 1);
    assert_eq!(reap.workers[0].workflow_versions_deleted, 1);
    assert!(reap.workers[0].reaped_at.is_some());

    let attempt_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read attempt state")
        .get(0);
    assert_eq!(attempt_state, 1);

    let wake_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&wf_run_id],
        )
        .await
        .expect("read wake-up state")
        .get(0);
    assert_eq!(wake_state, 1);

    let wv_after: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("count workflow versions after reap")
        .get(0);
    assert_eq!(wv_after, 0);

    let worker_row = client
        .query_one(
            "SELECT dead_at, reaped_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("read dead_at and reaped_at");
    let dead_at: DateTime<Utc> = worker_row.get(0);
    let reaped_at: DateTime<Utc> = worker_row.get(1);
    assert!(reaped_at >= dead_at);

    runtime.stop();
}

/// Negative control: a short beat blackhole strictly below `self_stop_after / 2`
/// heals once connectivity returns without triggering self-stop, child kills,
/// or closing the claim gate.
#[tokio::test]
async fn fault_short_beat_outage_below_self_stop_recovers_without_false_stop() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &minimal_worker_request("fault-short-outage"))
        .await
        .expect("register worker");

    let upstream = resolve_pg_addr(db.url()).await;
    let proxy = TcpFaultProxy::start(upstream).await;
    let beat_pool = Arc::new(test_beat_pool(&proxy.proxy_url_for(db.url())));

    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(120),
        SELF_STOP_AFTER,
        Duration::from_millis(300),
        Duration::from_millis(150),
    )
    .expect("valid timing");

    let liveness = LivenessState::new(CancellationToken::new());
    let kill_calls = Arc::new(AtomicUsize::new(0));
    let kill_calls_clone = Arc::clone(&kill_calls);
    let stop_calls = Arc::new(AtomicUsize::new(0));
    let stop_calls_clone = Arc::clone(&stop_calls);

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                move |_reason: &SelfStopReason, _wait: Duration| {
                    kill_calls_clone.fetch_add(1, Ordering::AcqRel);
                    ChildKillOutcome::AllExited { killed: 0 }
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |_| {
                stop_calls_clone.fetch_add(1, Ordering::AcqRel);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let gate = runtime.gate();

    let count_before =
        wait_for_db_beat_count(&client, ids.worker_id, 2, Duration::from_secs(5)).await;
    wait_for("the claim gate is open", || gate.is_claim_allowed()).await;

    // Blackhole until it held the beats back, below self_stop_after / 2, then restore.
    proxy.set_mode(ProxyMode::Blackhole);
    wait_for_held_beats(&client, ids.worker_id, timing).await;
    proxy.set_mode(ProxyMode::PassThrough);

    // Beats must resume advancing cleanly past the pre-outage count.
    let count_after = wait_for_db_beat_count(
        &client,
        ids.worker_id,
        count_before + 3,
        Duration::from_secs(5),
    )
    .await;
    assert!(count_after >= count_before + 3);
    assert_eq!(
        stop_calls.load(Ordering::Acquire),
        0,
        "short outage must not self-stop"
    );
    assert_eq!(
        kill_calls.load(Ordering::Acquire),
        0,
        "short outage must not kill children"
    );
    wait_for("the claim gate is open", || gate.is_claim_allowed()).await;

    runtime.stop();
}

/// A beat that commits after a failed one notes a regain on the regains of
/// the end path: the held ends that wait between two sends wake, and the
/// end batcher ramps. A beat that commits after a committed one notes none.
#[tokio::test]
async fn fault_a_beat_that_commits_after_a_failed_one_notes_a_regain() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &minimal_worker_request("fault-regain"))
        .await
        .expect("register worker");
    let upstream = resolve_pg_addr(db.url()).await;
    let proxy = TcpFaultProxy::start(upstream).await;
    let beat_pool = Arc::new(test_beat_pool(&proxy.proxy_url_for(db.url())));
    // This test waits for no self-stop, so the machine may stand still for long.
    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(120),
        Duration::from_secs(60),
        Duration::from_millis(300),
        Duration::from_millis(150),
    )
    .expect("valid timing");
    let regains = crate::worker::reconnect_flush::LockRegains::new();
    let liveness = LivenessState::new(CancellationToken::new());
    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            watch_interval: Duration::from_millis(25),
            self_stop_hook: Arc::new(FnSelfStopHook(|_| {})),
            regains: regains.clone(),
            ..WorkerBeatRuntimeConfig::production(
                registration_on(&client, ids.worker_id).await,
                timing,
                StatementLog::Off,
                perennial_core_model::process_exit::ProcessExit::Standard,
            )
        },
    )
    .expect("start beat runtime");

    let _count = wait_for_db_beat_count(&client, ids.worker_id, 2, BEAT_FACT_BOUND).await;
    // A loaded machine can make a beat miss its deadline. The regain is read first: the
    // failure that it follows is then in the count.
    let noted = regains.last();
    let failed = liveness.failed_beats();
    assert!(
        noted == LastRegain::NotRegained || failed > 0,
        "committed beats after committed beats note no regain: {noted:?}"
    );

    proxy.set_mode(ProxyMode::ResetPeer);
    wait_for("a beat fails at the reset connection", || {
        liveness.failed_beats() > failed
    })
    .await;
    let before_the_return = regains.last();
    proxy.set_mode(ProxyMode::PassThrough);

    wait_for(
        "the first beat after the failed ones notes a regain",
        || regains.last() != before_the_return,
    )
    .await;
    runtime.stop();
}

/// Jumping `perennial_now()` forward by +2 hours while a live worker keeps
/// beating does not cause `OwnerDeathTracker` (which uses its local monotonic
/// clock on `beat_count`) to declare the live worker dead.
#[tokio::test]
async fn fault_db_clock_step_forward_does_not_kill_live_worker() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let direct_pool = direct_pool_for(db.url());

    let ids = register_worker(&mut client, &minimal_worker_request("fault-clock-live"))
        .await
        .expect("register live worker");
    let reaper_ids = register_worker(&mut client, &minimal_worker_request("fault-clock-reaper"))
        .await
        .expect("register reaper");

    // Install controllable test clock matching the schema's test clock helpers.
    client
        .batch_execute(
            "CREATE TABLE perennial.perennial_test_clock ( \
                 only_row boolean NOT NULL, \
                 offset_by interval NOT NULL, \
                 CONSTRAINT perennial_test_clock_pkey PRIMARY KEY (only_row), \
                 CONSTRAINT perennial_test_clock_one_row CHECK (only_row), \
                 CONSTRAINT perennial_test_clock_forward CHECK (offset_by >= interval '0') \
             ); \
             INSERT INTO perennial.perennial_test_clock (only_row, offset_by) VALUES (true, interval '0'); \
             CREATE OR REPLACE FUNCTION perennial.perennial_now() RETURNS timestamptz \
             LANGUAGE sql STABLE PARALLEL SAFE \
             AS 'SELECT now() + (SELECT offset_by FROM perennial.perennial_test_clock)'; \
             CREATE OR REPLACE FUNCTION perennial.perennial_clock_timestamp() RETURNS timestamptz \
             LANGUAGE sql VOLATILE PARALLEL SAFE \
             AS 'SELECT clock_timestamp() + (SELECT offset_by FROM perennial.perennial_test_clock)'; \
             CREATE FUNCTION perennial.perennial_test_clock_advance(p_by interval) RETURNS timestamptz \
             LANGUAGE sql AS $$ \
                 UPDATE perennial.perennial_test_clock \
                 SET offset_by = offset_by + p_by \
                 WHERE only_row \
                 RETURNING now() + offset_by \
             $$;",
        )
        .await
        .expect("install controllable perennial_now test clock");

    let beat_pool = Arc::new(test_beat_pool(db.url()));
    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(100),
        SELF_STOP_AFTER,
        Duration::from_millis(200),
        Duration::from_millis(150),
    )
    .expect("valid timing");

    let liveness = LivenessState::new(CancellationToken::new());
    let stop_calls = Arc::new(AtomicUsize::new(0));
    let stop_calls_clone = Arc::clone(&stop_calls);

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::AllExited {
                    killed: 0,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |_| {
                stop_calls_clone.fetch_add(1, Ordering::AcqRel);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start live beat runtime");
    let gate = runtime.gate();

    let count_before_jump =
        wait_for_db_beat_count(&client, ids.worker_id, 2, Duration::from_secs(5)).await;

    // The death span is longer than any stand-still of the machine, and shorter than the jump
    // of the database clock: a peer that judged by that clock would declare the death.
    const PEER_DEATH_SPAN: Duration = Duration::from_secs(60 * 60);
    perennial_core_store::test_support::set_death_spans(db.url(), PEER_DEATH_SPAN).await;
    let first_look = Instant::now();
    let mut tracker = OwnerDeathTracker::new();
    let init = declare_stalled_workers_dead(
        &direct_pool,
        StatementLog::Off,
        &mut tracker,
        first_look,
        Some(reaper_ids.worker_id),
    )
    .await
    .expect("initial reaper observation");
    assert!(init.is_empty());

    // Jump perennial_now() forward by +2 hours while the worker keeps beating.
    let jumped: bool = client
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '2 hours') > now() + interval '1 hour 55 minutes'",
            &[],
        )
        .await
        .expect("advance perennial_now() by +2 hours")
        .get(0);
    assert!(jumped, "perennial_now() must jump forward by +2 hours");

    // The peer looks three times, each time nearly one death span later on its own clock. The
    // worker gave a beat before each look, so it lives, although more than one death span passed.
    let mut seen = count_before_jump;
    for look in 1..=3 {
        seen = wait_for_db_beat_count(&client, ids.worker_id, seen + 1, BEAT_FACT_BOUND).await;
        let declared = declare_stalled_workers_dead(
            &direct_pool,
            StatementLog::Off,
            &mut tracker,
            first_look + PEER_DEATH_SPAN * 9 / 10 * look,
            Some(reaper_ids.worker_id),
        )
        .await
        .expect("peer reaper pass under jumped DB clock");
        assert!(
            declared.is_empty(),
            "live worker must not be declared dead across +2h DB clock step: {declared:?}"
        );
    }

    let row = client
        .query_one(
            "SELECT dead_at, alive_at > now() + interval '1 hour' \
             FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("read live worker row after DB clock jump");
    let dead_at: Option<DateTime<Utc>> = row.get(0);
    let alive_at_jumped: bool = row.get(1);

    assert!(
        dead_at.is_none(),
        "live worker must stay alive (dead_at IS NULL)"
    );
    assert!(
        alive_at_jumped,
        "beat writes should record the stepped perennial_now() timestamp"
    );
    assert_eq!(stop_calls.load(Ordering::Acquire), 0);
    wait_for("the claim gate is open", || gate.is_claim_allowed()).await;

    runtime.stop();
}

/// Both paths of a beat name a host first that is lost without a word. The beat
/// waits for it once, on both paths at the same time, and commits on the second host:
/// one path after the other needs two connect times, and a beat that gives the whole
/// connect the time of one host never commits.
#[tokio::test]
async fn fault_a_beat_reaches_the_second_host_of_both_paths_in_one_connect_time() {
    const CONNECT_TIMEOUT_SECONDS: u32 = 4;
    let connect_time = Duration::from_secs(u64::from(CONNECT_TIMEOUT_SECONDS));
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(
        &mut client,
        &minimal_worker_request("fault-lost-first-host"),
    )
    .await
    .expect("register worker");
    let (main_lost, session_lost) = (LostHost::start().await, LostHost::start().await);
    let mut config = perennial_core_model::core::PostgresConfig::from_database_url(
        main_lost.before_the_host_of(db.url(), CONNECT_TIMEOUT_SECONDS),
    );
    config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
        url: session_lost.before_the_host_of(db.url(), CONNECT_TIMEOUT_SECONDS),
    };
    let environment = ConnectionEnvironment::isolated();
    let main_pool = worker_beat_pool(&config, &environment).expect("the main beat pool builds");
    let session_pool =
        worker_session_beat_pool(&config, &environment).expect("the session beat pool builds");
    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(500),
        connect_time * 5,
        Duration::from_millis(300),
        Duration::from_millis(150),
    )
    .expect("valid timing");
    let (committed_tx, committed_rx) = mpsc::channel();

    let started = Instant::now();
    let runtime = WorkerBeatRuntime::start_with_session_path(
        Arc::new(main_pool),
        Some(Arc::new(session_pool)),
        LivenessState::new(CancellationToken::new()),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(move |_| {
                let _the_test_may_have_ended = committed_tx.send(Instant::now());
            })),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::AllExited {
                    killed: 0,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(|_| {})),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let committed =
        tokio::task::spawn_blocking(move || committed_rx.recv_timeout(connect_time * 4))
            .await
            .expect("the wait ends")
            .expect("a beat commits on the second hosts");

    let took = committed.duration_since(started);
    assert!(took >= connect_time, "the first hosts are lost: {took:?}");
    assert!(
        took < connect_time * 2,
        "one path after the other: {took:?}"
    );
    runtime.stop();
    db.drop().await;
}

/// A worker with a separate session URL commits a beat only when both paths
/// answer. After a full outage the claim gate closes; restoring only the
/// main path lets main beats reach the database, but the gate stays closed
/// until the session path answers too. The short outage does not self-stop.
#[tokio::test]
async fn fault_a_beat_commits_only_when_the_main_and_session_paths_answer() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &minimal_worker_request("fault-session-path"))
        .await
        .expect("register worker");
    let upstream = resolve_pg_addr(db.url()).await;
    let main_proxy = TcpFaultProxy::start(upstream).await;
    let session_proxy = TcpFaultProxy::start(upstream).await;
    let mut config = perennial_core_model::core::PostgresConfig::from_database_url(
        main_proxy.proxy_url_for(db.url()),
    );
    config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
        url: session_proxy.proxy_url_for(db.url()),
    };
    let environment = ConnectionEnvironment::isolated();
    let main_pool =
        Arc::new(worker_beat_pool(&config, &environment).expect("the main beat pool builds"));
    let session_pool = Arc::new(
        worker_session_beat_pool(&config, &environment).expect("the session beat pool builds"),
    );
    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(120),
        Duration::from_millis(2_500),
        Duration::from_millis(300),
        Duration::from_millis(150),
    )
    .expect("valid timing");
    let liveness = LivenessState::new(CancellationToken::new());
    let stops = Arc::new(AtomicUsize::new(0));
    let stops_clone = Arc::clone(&stops);
    let runtime = WorkerBeatRuntime::start_with_session_path(
        main_pool,
        Some(session_pool),
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::AllExited {
                    killed: 0,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |_| {
                stops_clone.fetch_add(1, Ordering::AcqRel);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let gate = runtime.gate();
    let count_before =
        wait_for_db_beat_count(&client, ids.worker_id, 2, Duration::from_secs(5)).await;

    // The session path goes down while the main path answers: the main beats
    // still commit, but the claim gate stays closed.
    session_proxy.set_mode(ProxyMode::ResetPeer);
    let closed_deadline = Instant::now() + Duration::from_secs(5);
    while gate.is_claim_allowed() {
        assert!(
            Instant::now() < closed_deadline,
            "a failed session path must close the claim gate"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let count_main_only = wait_for_db_beat_count(
        &client,
        ids.worker_id,
        count_before + 2,
        Duration::from_secs(5),
    )
    .await;
    assert!(count_main_only >= count_before + 2);
    assert!(
        !gate.is_claim_allowed(),
        "the claim gate must stay closed while the session path is down"
    );
    assert_eq!(
        stops.load(Ordering::Acquire),
        0,
        "the short outage must not self-stop"
    );

    // The session path answers again: one beat on both paths opens the gate.
    session_proxy.set_mode(ProxyMode::PassThrough);
    let open_deadline = Instant::now() + Duration::from_secs(5);
    while !gate.is_claim_allowed() {
        assert!(
            Instant::now() < open_deadline,
            "a beat that answers on both paths must open the claim gate"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // The main path goes down while the session path answers: the gate
    // closes and a restored main path opens it after both paths answer.
    main_proxy.set_mode(ProxyMode::ResetPeer);
    let closed_again = Instant::now() + Duration::from_secs(5);
    while gate.is_claim_allowed() {
        assert!(
            Instant::now() < closed_again,
            "a failed main path must close the claim gate"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    main_proxy.set_mode(ProxyMode::PassThrough);
    let open_again = Instant::now() + Duration::from_secs(5);
    while !gate.is_claim_allowed() {
        assert!(
            Instant::now() < open_again,
            "a restored main path must reopen the claim gate"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    runtime.stop();
}
