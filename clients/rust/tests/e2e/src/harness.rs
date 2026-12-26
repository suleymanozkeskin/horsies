//! Live workers and bounded waits for the end-to-end scenarios.
//!
//! A worker is a real `e2e-worker` process in a process group of its own. Its output goes to a log file, never to a
//! pipe: nothing reads a worker's pipe while a scenario runs, so a worker that logs enough would block on a full pipe
//! and wedge the scenario. Faults are signals to the worker's process tree.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::File;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use horsies::{
    BatchStartOutcome, BatchStartReason, BatchStartTransient, Client, Config, Database,
    Definitions, InvalidConfig, KeyedBatchSendOutcome, KeyedBatchSendReason,
    KeyedBatchSendTransient, KeyedBatchStartOutcome, KeyedBatchStartReason,
    KeyedBatchStartTransient, KeyedSendOutcome, KeyedSendReason, KeyedSendTransient,
    KeyedStartOutcome, KeyedStartReason, KeyedStartTransient, SendOutcome, SendReason,
    SendTransient, SignalOrStartOutcome, SignalOrStartReason, SignalOrStartTransient, StartOutcome,
    StartReason, StartTransient, WorkerEntry, WorkerId, WorkerStateCode,
};
use horsies_program_test_support::database::ScratchDatabase;
use horsies_program_test_support::error::SupportError;
use sysinfo::{Pid, ProcessRefreshKind, ProcessStatus, ProcessesToUpdate, System, UpdateKind};

use crate::ledger;
use crate::selection::Selection;

/// The variable that names the worker binary. A scenario passes the binary that cargo built for it; this variable
/// names another copy (a copy outside the shared build folder).
pub const WORKER_BINARY_VARIABLE: &str = "HORSIES_E2E_WORKER_BINARY";

/// How long a fresh worker may take to appear in `ops().health()`: the boot of its child processes on a loaded
/// machine (other agents build here). A worker that is not visible by then failed to start.
pub const WORKER_BOOT_BOUND: Duration = Duration::from_secs(60);

/// How long a SIGTERM drain may take before the harness kills the worker: above the `shutdown_wait_limit` of the
/// scenario profiles (10 s) and the child drain.
pub const WORKER_STOP_BOUND: Duration = Duration::from_secs(30);

/// How long the child processes of a killed or stopped worker may take to exit (the parent-death watch of a child
/// reacts within one beat; 10 s covers a loaded machine).
pub const CHILD_EXIT_BOUND: Duration = Duration::from_secs(10);

/// The environment variable that marks a worker process; its value is different for each worker. Every child process of
/// the worker inherits it. The process group does not name the children: each task child leads a session of its own (the
/// core calls `setsid` before the exec).
pub const WORKER_MARK_VARIABLE: &str = "HORSIES_E2E_WORKER_MARK";

/// How long a send may meet the transient `IdRangeNotOpen` on a fresh database: a worker opens the id range at its
/// boot, late on a loaded machine.
pub const ID_RANGE_OPEN_BOUND: Duration = Duration::from_secs(60);

/// Time between two reads of a waited state. Short against the step times of the scenarios (seconds).
pub const POLL: Duration = Duration::from_millis(200);

/// Bytes of a worker log printed when a scenario fails or a worker exits early.
pub const LOG_TAIL_BYTES: usize = 16_384;

/// Why the harness could not do what a scenario asked. Each variant names the subject and the cause.
#[derive(Debug)]
pub enum HarnessError {
    /// A scratch database could not be made. Nothing runs.
    Database(SupportError),
    /// The producer client of the scenario refused its config. Nothing runs.
    ProducerConfig(InvalidConfig),
    /// The ledger tables could not be made in the scenario database.
    Ledger(ledger::LedgerError),
    /// A file or a process call of the operating system failed. A process may be left running.
    System { subject: String, cause: String },
    /// A process that must be gone was still there after its bound.
    ProcessNotGone { subject: String, pid: u32 },
}

impl fmt::Display for HarnessError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HarnessError::Database(error) => write!(formatter, "scratch database: {error}"),
            HarnessError::ProducerConfig(invalid) => write!(
                formatter,
                "the producer client refused its config: {invalid}"
            ),
            HarnessError::Ledger(error) => write!(formatter, "ledger: {error}"),
            HarnessError::System { subject, cause } => write!(formatter, "{subject}: {cause}"),
            HarnessError::ProcessNotGone { subject, pid } => {
                write!(formatter, "{subject}: process {pid} is still there")
            }
        }
    }
}

impl std::error::Error for HarnessError {}

fn system_error(subject: &str, cause: impl fmt::Display) -> HarnessError {
    HarnessError::System {
        subject: subject.to_owned(),
        cause: cause.to_string(),
    }
}

/// A signal that the harness sends to a process or a process group. The set is closed: a fault is one of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Terminate,
    Kill,
    Stop,
    Continue,
}

impl Signal {
    fn number(self) -> libc::c_int {
        match self {
            Signal::Terminate => libc::SIGTERM,
            Signal::Kill => libc::SIGKILL,
            Signal::Stop => libc::SIGSTOP,
            Signal::Continue => libc::SIGCONT,
        }
    }
}

/// What `send_signal` found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Delivery {
    Delivered,
    /// No process or group has this id (it exited before the signal).
    NoSuchProcess,
    /// The system refuses the signal. macOS answers so for a process that has exited and awaits its parent (a zombie),
    /// and for a group that holds only zombies. A process that runs is never refused: it belongs to the harness.
    NotPermitted,
}

fn send_signal(target: libc::pid_t, signal: Signal) -> Result<Delivery, HarnessError> {
    // SAFETY: `kill` reads its two integer arguments only. A negative `target` names a process group.
    let result = unsafe { libc::kill(target, signal.number()) };
    if result == 0 {
        return Ok(Delivery::Delivered);
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ESRCH) => Ok(Delivery::NoSuchProcess),
        Some(libc::EPERM) => Ok(Delivery::NotPermitted),
        _ => Err(system_error(&format!("send {signal:?} to {target}"), error)),
    }
}

fn pid_as_target(pid: u32) -> Result<libc::pid_t, HarnessError> {
    libc::pid_t::try_from(pid).map_err(|cause| system_error(&format!("process id {pid}"), cause))
}

/// How a worker process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerExit {
    Code(i32),
    /// The process ended by the signal (a SIGKILL of the harness, or a crash).
    Signal(i32),
}

impl WorkerExit {
    fn of(status: ExitStatus) -> Result<WorkerExit, HarnessError> {
        match (status.code(), status.signal()) {
            (Some(code), None) => Ok(WorkerExit::Code(code)),
            (None, Some(signal)) => Ok(WorkerExit::Signal(signal)),
            (code, signal) => Err(system_error(
                "exit status of a worker",
                format!("code {code:?} and signal {signal:?}"),
            )),
        }
    }
}

/// One snapshot of the process table: the parent of each process, which processes are zombies, and the worker mark that
/// a process started with. A thread is no process of the table.
struct ProcessTable {
    parents: BTreeMap<u32, Option<u32>>,
    zombies: BTreeSet<u32>,
    marks: BTreeMap<u32, String>,
}

impl ProcessTable {
    /// The process table now. A table that cannot be read is an error: a harness that cannot see the children of a
    /// worker must not read that as "no children".
    fn read() -> Result<ProcessTable, HarnessError> {
        let mut system =
            System::new().map_err(|cause| system_error("read the process table", cause))?;
        let refresh = ProcessRefreshKind::nothing()
            .without_tasks()
            .with_environ(UpdateKind::Always);
        let _updated = system.refresh_processes_specifics(ProcessesToUpdate::All, true, refresh);
        let mut parents = BTreeMap::new();
        let mut zombies = BTreeSet::new();
        let mut marks = BTreeMap::new();
        for (pid, process) in system.processes() {
            parents.insert(Pid::as_u32(*pid), process.parent().map(Pid::as_u32));
            if process.status() == ProcessStatus::Zombie {
                zombies.insert(Pid::as_u32(*pid));
            }
            let mark = process.environ().iter().find_map(|entry| {
                let (name, value) = entry.to_str()?.split_once('=')?;
                (name == WORKER_MARK_VARIABLE).then(|| value.to_owned())
            });
            if let Some(mark) = mark {
                marks.insert(Pid::as_u32(*pid), mark);
            }
        }
        Ok(ProcessTable {
            parents,
            zombies,
            marks,
        })
    }

    /// Every process that started with the worker mark `mark` in its environment.
    fn marked(&self, mark: &str) -> BTreeSet<u32> {
        self.marks
            .iter()
            .filter(|(_, found)| *found == mark)
            .map(|(pid, _)| *pid)
            .collect()
    }

    /// Every process below `root`, at any depth, in the order of their ids.
    fn descendants(&self, root: u32) -> BTreeSet<u32> {
        let mut found = BTreeSet::new();
        let mut frontier = vec![root];
        while let Some(parent) = frontier.pop() {
            for (pid, its_parent) in &self.parents {
                if *its_parent == Some(parent) && found.insert(*pid) {
                    frontier.push(*pid);
                }
            }
        }
        found
    }

    /// The process runs: it is in the table and is no zombie (a zombie has exited and awaits its parent).
    fn runs(&self, pid: u32) -> bool {
        self.parents.contains_key(&pid) && !self.zombies.contains(&pid)
    }
}

/// The processes of `pids` that run now. A process that ended and still waits for its parent (a zombie) does not run.
pub fn running_of(pids: &BTreeSet<u32>) -> Result<Vec<u32>, HarnessError> {
    let mut system =
        System::new().map_err(|cause| system_error("read the process table", cause))?;
    let wanted: Vec<Pid> = pids.iter().copied().map(Pid::from_u32).collect();
    let refresh = ProcessRefreshKind::nothing().without_tasks();
    let _updated =
        system.refresh_processes_specifics(ProcessesToUpdate::Some(&wanted), true, refresh);
    Ok(pids
        .iter()
        .copied()
        .filter(|pid| match system.process(Pid::from_u32(*pid)) {
            Some(process) => process.status() != ProcessStatus::Zombie,
            None => false,
        })
        .collect())
}

/// One live worker process, started by [`Workers::start`].
#[derive(Debug)]
pub struct WorkerProcess {
    name: String,
    child: Child,
    log_path: PathBuf,
    /// The value of [`WORKER_MARK_VARIABLE`] in the environment of this worker and of its child processes.
    mark: String,
    children_seen: BTreeSet<u32>,
}

impl WorkerProcess {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn alive(&mut self) -> Result<bool, HarnessError> {
        let status = self
            .child
            .try_wait()
            .map_err(|cause| system_error(&format!("poll worker {}", self.name), cause))?;
        Ok(status.is_none())
    }

    /// Every process of the tree below the worker now. The ids are kept: the leak check after the end uses them.
    pub fn descendants(&mut self) -> Result<BTreeSet<u32>, HarnessError> {
        let found = ProcessTable::read()?.descendants(self.pid());
        self.children_seen.extend(found.iter().copied());
        Ok(found)
    }

    /// The processes that a read of the tree saw below the worker so far.
    pub fn children_seen(&self) -> &BTreeSet<u32> {
        &self.children_seen
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    pub fn log_tail(&self) -> String {
        match std::fs::read(&self.log_path) {
            Ok(data) => {
                let start = data.len().saturating_sub(LOG_TAIL_BYTES);
                String::from_utf8_lossy(&data[start..]).into_owned()
            }
            Err(cause) => format!(
                "(the log {} cannot be read: {cause})",
                self.log_path.display()
            ),
        }
    }

    fn wait_for_exit(&mut self, bound: Duration) -> Result<Option<WorkerExit>, HarnessError> {
        let deadline = Instant::now() + bound;
        loop {
            let status = self
                .child
                .try_wait()
                .map_err(|cause| system_error(&format!("poll worker {}", self.name), cause))?;
            if let Some(status) = status {
                return WorkerExit::of(status).map(Some);
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Send `signal` to the worker process alone. Its child processes get no signal and must act on their own.
    pub fn signal_parent(&mut self, signal: Signal) -> Result<(), HarnessError> {
        let _members = self.descendants()?;
        let _delivery = send_signal(pid_as_target(self.pid())?, signal)?;
        Ok(())
    }

    /// SIGKILL the worker process alone. Its child processes must stop on their own.
    pub fn kill_parent(&mut self) -> Result<WorkerExit, HarnessError> {
        self.signal_parent(Signal::Kill)?;
        match self.wait_for_exit(WORKER_STOP_BOUND)? {
            Some(exit) => Ok(exit),
            None => Err(HarnessError::ProcessNotGone {
                subject: format!("worker {} after SIGKILL", self.name),
                pid: self.pid(),
            }),
        }
    }

    /// SIGKILL the worker and every process of its tree at once: no drain, no release of any claim.
    pub fn kill_tree(&mut self) -> Result<WorkerExit, HarnessError> {
        self.signal_tree(Signal::Kill)?;
        match self.wait_for_exit(WORKER_STOP_BOUND)? {
            Some(exit) => Ok(exit),
            None => Err(HarnessError::ProcessNotGone {
                subject: format!("worker {} after SIGKILL", self.name),
                pid: self.pid(),
            }),
        }
    }

    /// Send `signal` to every process of the tree (SIGSTOP, SIGCONT).
    pub fn signal_tree(&mut self, signal: Signal) -> Result<(), HarnessError> {
        let members = self.descendants()?;
        let group = send_signal(-pid_as_target(self.pid())?, signal)?;
        if group == Delivery::NotPermitted && self.alive()? {
            return Err(system_error(
                &format!("send {signal:?} to the group of worker {}", self.name),
                "the system refuses the signal while the worker runs",
            ));
        }
        for member in members {
            let _delivery = send_signal(pid_as_target(member)?, signal)?;
        }
        Ok(())
    }

    /// SIGTERM the worker (a drain) and wait for its exit; SIGKILL of the tree after [`WORKER_STOP_BOUND`].
    pub fn terminate(&mut self) -> Result<WorkerExit, HarnessError> {
        let _members = self.descendants()?;
        if self.alive()? {
            let _delivery = send_signal(pid_as_target(self.pid())?, Signal::Terminate)?;
            if let Some(exit) = self.wait_for_exit(WORKER_STOP_BOUND)? {
                return Ok(exit);
            }
            return self.kill_tree();
        }
        let status = self
            .child
            .try_wait()
            .map_err(|cause| system_error(&format!("poll worker {}", self.name), cause))?;
        match status {
            Some(status) => WorkerExit::of(status),
            None => Err(system_error(
                &format!("worker {}", self.name),
                "is neither alive nor exited",
            )),
        }
    }

    /// The child processes of this worker that still run after the worker ended. Waits up to [`CHILD_EXIT_BOUND`] for
    /// them to exit.
    pub fn leaked_children(&self) -> Result<Vec<u32>, HarnessError> {
        self.leaked_children_after(CHILD_EXIT_BOUND)
    }

    /// The child processes of this worker that still run once `bound` passed for their exit: the processes seen in its
    /// tree, and each process that carries its mark. A child that no read of the tree saw carries it.
    pub fn leaked_children_after(&self, bound: Duration) -> Result<Vec<u32>, HarnessError> {
        let deadline = Instant::now() + bound;
        loop {
            let table = ProcessTable::read()?;
            let mut members = table.marked(&self.mark);
            members.extend(self.children_seen.iter().copied());
            let alive: Vec<u32> = members
                .into_iter()
                .filter(|pid| *pid != self.pid() && table.runs(*pid))
                .collect();
            if alive.is_empty() || Instant::now() >= deadline {
                return Ok(alive);
            }
            std::thread::sleep(POLL);
        }
    }
}

impl Drop for WorkerProcess {
    /// A worker that a failed scenario left running is killed with its group and with the processes below it now (a
    /// child process may have left the group).
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            if let Ok(table) = ProcessTable::read() {
                for member in table.descendants(self.pid()) {
                    if let Ok(target) = pid_as_target(member) {
                        let _delivery = send_signal(target, Signal::Kill);
                    }
                }
            }
            if let Ok(target) = pid_as_target(self.pid()) {
                let _group = send_signal(-target, Signal::Kill);
                let _worker = send_signal(target, Signal::Kill);
            }
            let _waited = self.child.wait();
        }
    }
}

/// The handle of a worker of [`Workers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerRef(usize);

static LOG_COUNT: AtomicU32 = AtomicU32::new(0);

/// The live workers of one scenario. `close` stops every worker and checks that no child process leaked.
#[derive(Debug)]
pub struct Workers {
    binary: PathBuf,
    database_url: String,
    log_folder: PathBuf,
    started: Vec<WorkerProcess>,
}

impl Workers {
    /// Workers that start `binary` for a selection, on the database at `database_url`, with their logs in `log_folder`.
    pub fn new(binary: PathBuf, database_url: String, log_folder: PathBuf) -> Workers {
        Workers {
            binary,
            database_url,
            log_folder,
            started: Vec::new(),
        }
    }

    /// Start one worker that serves `selection`, with the extra environment `env`.
    pub fn start(
        &mut self,
        selection: Selection,
        name: &str,
        env: &[(&str, &str)],
    ) -> Result<WorkerRef, HarnessError> {
        let binary = self.binary.clone();
        let mut environment: Vec<(&str, &str)> = selection.environment().to_vec();
        environment.extend_from_slice(env);
        self.start_program(name, &binary, &[], &environment)
    }

    /// Start the program `program` with `arguments` as a process in a process group of its own, its output in a log
    /// file, and `DATABASE_URL` of the scenario in its environment. [`Workers::start`] is this call for the worker binary.
    pub fn start_program(
        &mut self,
        name: &str,
        program: &Path,
        arguments: &[&str],
        env: &[(&str, &str)],
    ) -> Result<WorkerRef, HarnessError> {
        let count = LOG_COUNT.fetch_add(1, Ordering::SeqCst);
        let log_path = self.log_folder.join(format!("{name}-{count}.log"));
        let log = File::create(&log_path)
            .map_err(|cause| system_error(&format!("create the log of worker {name}"), cause))?;
        let log_again = log
            .try_clone()
            .map_err(|cause| system_error(&format!("clone the log of worker {name}"), cause))?;
        let mark = uuid::Uuid::new_v4().simple().to_string();
        let mut command = Command::new(program);
        let _configured = command
            .args(arguments)
            .env("DATABASE_URL", &self.database_url)
            .env("RUST_BACKTRACE", "1")
            .envs(env.iter().copied())
            .env(WORKER_MARK_VARIABLE, &mark)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(log_again))
            .process_group(0);
        let child = command
            .spawn()
            .map_err(|cause| system_error(&format!("start {}", program.display()), cause))?;
        self.started.push(WorkerProcess {
            name: name.to_owned(),
            child,
            log_path,
            mark,
            children_seen: BTreeSet::new(),
        });
        Ok(WorkerRef(self.started.len() - 1))
    }

    /// The worker of `worker`. A handle that this `Workers` did not give is a defect of the scenario.
    pub fn get(&mut self, worker: WorkerRef) -> &mut WorkerProcess {
        let count = self.started.len();
        match self.started.get_mut(worker.0) {
            Some(process) => process,
            None => panic!(
                "worker handle {} names none of the {count} started workers",
                worker.0
            ),
        }
    }

    pub fn pid(&mut self, worker: WorkerRef) -> u32 {
        self.get(worker).pid()
    }

    /// Stop every live worker; give the problems found (leaked child processes, by worker).
    pub fn close(&mut self) -> Result<Vec<String>, HarnessError> {
        let mut problems = Vec::new();
        for worker in &mut self.started {
            let _members = worker.descendants()?;
            if worker.alive()? {
                let _exit = worker.terminate()?;
            }
            let leaked = worker.leaked_children()?;
            if !leaked.is_empty() {
                for pid in &leaked {
                    let _delivery = send_signal(pid_as_target(*pid)?, Signal::Kill)?;
                }
                problems.push(format!(
                    "worker {} left child processes {leaked:?}",
                    worker.name
                ));
            }
        }
        Ok(problems)
    }

    pub fn tails(&self) -> String {
        self.started
            .iter()
            .map(|worker| {
                format!(
                    "--- {} (pid {}) ---\n{}",
                    worker.name,
                    worker.pid(),
                    worker.log_tail()
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// The scenarios of one test binary run one at a time: each starts workers and children that share the machine.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

static FOLDER_COUNT: AtomicU32 = AtomicU32::new(0);

/// The scenario fixture: a fresh database with the ledger, a folder for worker logs, and the live workers.
pub struct Scenario {
    pub url: String,
    pub workers: Workers,
    label: String,
    log_folder: PathBuf,
    // The database drops after the workers (field order): a worker never outlives its database.
    _database: ScratchDatabase,
    _serial: tokio::sync::MutexGuard<'static, ()>,
}

/// The problems that a finished scenario found: a leaked child process.
#[derive(Debug)]
pub struct ScenarioProblems(pub Vec<String>);

impl fmt::Display for ScenarioProblems {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0.join("; "))
    }
}

impl std::error::Error for ScenarioProblems {}

/// The path of the worker binary: [`WORKER_BINARY_VARIABLE`] when it is set, else `built`.
pub fn worker_binary(built: &str) -> PathBuf {
    match std::env::var_os(WORKER_BINARY_VARIABLE) {
        Some(path) if !path.is_empty() => PathBuf::from(path),
        Some(_) | None => PathBuf::from(built),
    }
}

impl Scenario {
    /// A database named after `label` (at most 20 bytes: lowercase letters, digits and `_`) with the ledger tables.
    pub async fn start(built_worker_binary: &str, label: &str) -> Result<Scenario, HarnessError> {
        let serial = SERIAL.lock().await;
        let database = ScratchDatabase::create(label)
            .await
            .map_err(HarnessError::Database)?;
        let url = database.url().to_owned();
        ledger::install(&url).await.map_err(HarnessError::Ledger)?;
        let count = FOLDER_COUNT.fetch_add(1, Ordering::SeqCst);
        let log_folder =
            std::env::temp_dir().join(format!("horsies-e2e-{}-{count}", std::process::id()));
        std::fs::create_dir_all(&log_folder)
            .map_err(|cause| system_error("create the log folder", cause))?;
        let workers = Workers::new(
            worker_binary(built_worker_binary),
            url.clone(),
            log_folder.clone(),
        );
        Ok(Scenario {
            url,
            workers,
            label: label.to_owned(),
            log_folder,
            _database: database,
            _serial: serial,
        })
    }

    /// Stop the workers, check that no child process leaked, and remove the log folder. A scenario that panics keeps
    /// its folder and prints the worker logs (see `Drop`).
    pub fn finish(mut self) -> Result<(), ScenarioProblems> {
        let problems = match self.workers.close() {
            Ok(problems) => problems,
            Err(error) => vec![error.to_string()],
        };
        if problems.is_empty() {
            crate::history_capture::capture_if_requested(&self.url, &self.label)
                .map_err(|error| ScenarioProblems(vec![error]))?;
            let _removed = std::fs::remove_dir_all(&self.log_folder);
            Ok(())
        } else {
            eprintln!("{}", self.workers.tails());
            Err(ScenarioProblems(problems))
        }
    }
}

impl Drop for Scenario {
    /// The logs of the workers of a scenario that failed: the test output shows them.
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "the worker logs are in {}\n{}",
                self.log_folder.display(),
                self.workers.tails()
            );
        }
    }
}

/// Read until `read` gives a value; `None` after `bound`. The bound counts on the monotonic clock.
pub async fn try_wait_until<T>(
    mut read: impl AsyncFnMut() -> Option<T>,
    bound: Duration,
) -> Option<T> {
    let deadline = Instant::now() + bound;
    loop {
        if let Some(value) = read().await {
            return Some(value);
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Read until `read` gives a value; fail after `bound` naming `what`.
pub async fn wait_until<T>(read: impl AsyncFnMut() -> Option<T>, bound: Duration, what: &str) -> T {
    match try_wait_until(read, bound).await {
        Some(value) => value,
        None => panic!("{what}: not reached within {} s", bound.as_secs_f64()),
    }
}

/// The workers of the health report that are live now.
fn live_count(workers: &[WorkerEntry]) -> usize {
    workers
        .iter()
        .filter(|entry| match entry {
            WorkerEntry::Reported(facts) => facts.state == WorkerStateCode::Live,
            WorkerEntry::WithoutSnapshot { state, .. } => *state == WorkerStateCode::Live,
        })
        .count()
}

/// Wait until `ops().health()` lists at least `count` live workers.
pub async fn wait_for_workers(app: &Client, count: usize) {
    let read = async || match app.ops().health().await {
        Ok(report) => (live_count(&report.workers) >= count).then_some(()),
        // The schema is not there yet (the first worker makes it) or the read failed once: poll again.
        Err(_) => None,
    };
    wait_until(
        read,
        WORKER_BOOT_BOUND,
        &format!("{count} live workers in ops().health()"),
    )
    .await;
}

/// The id that `ops().health()` gives the live worker process `pid`, once it is visible.
pub async fn live_worker_id(app: &Client, pid: u32) -> WorkerId {
    let read = async || {
        let report = app.ops().health().await.ok()?;
        report.workers.into_iter().find_map(|entry| match entry {
            WorkerEntry::Reported(facts)
                if facts.pid == pid && facts.state == WorkerStateCode::Live =>
            {
                Some(facts.id)
            }
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
        })
    };
    wait_until(
        read,
        WORKER_BOOT_BOUND,
        &format!("the worker of pid {pid} live in ops().health()"),
    )
    .await
}

/// The id of the live worker process `pid`, once its snapshot lists child processes: a snapshot with child processes
/// means that the worker has started its children and is claiming.
pub async fn serving_worker_id(app: &Client, pid: u32) -> WorkerId {
    let read = async || {
        let report = app.ops().health().await.ok()?;
        report.workers.into_iter().find_map(|entry| match entry {
            WorkerEntry::Reported(facts)
                if facts.pid == pid
                    && facts.state == WorkerStateCode::Live
                    && facts.child_process_count > 0 =>
            {
                Some(facts.id)
            }
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
        })
    };
    wait_until(
        read,
        WORKER_BOOT_BOUND,
        &format!("the worker of pid {pid} live with child processes in ops().health()"),
    )
    .await
}

/// Wait until the snapshot of the worker `worker_pid` lists every pid in `pids` with the seat kind `mode`.
pub async fn wait_child_modes(
    app: &Client,
    worker_pid: u32,
    pids: &BTreeSet<u32>,
    mode: horsies::ExecutionKind,
    what: &str,
) {
    let read = async || {
        let report = app.ops().health().await.ok()?;
        for entry in report.workers {
            if let WorkerEntry::Reported(facts) = entry
                && facts.pid == worker_pid
                && !facts.child_processes.is_empty()
            {
                let known: BTreeMap<u32, horsies::ExecutionKind> = facts
                    .child_processes
                    .iter()
                    .map(|child| (child.pid, child.execution))
                    .collect();
                let all_match = pids.iter().all(|pid| known.get(pid).copied() == Some(mode));
                return all_match.then_some(());
            }
        }
        None
    };
    wait_until(read, WORKER_BOOT_BOUND, what).await;
}

/// The caller app of a scenario: the same definitions, no worker.
pub fn producer(definitions: Definitions, database_url: &str) -> Result<Client, HarnessError> {
    Client::create(definitions, Config::new(Database::new(database_url)))
        .map_err(HarnessError::ProducerConfig)
}

/// An outcome of a send or a start that can be the transient `IdRangeNotOpen` of a fresh database.
pub trait RangeOutcome {
    fn is_id_range_not_open(&self) -> bool;
}

impl<R> RangeOutcome for StartOutcome<R> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            StartOutcome::NotStarted(StartReason::TransientError(reason)) => {
                reason.code == StartTransient::IdRangeNotOpen
            }
            StartOutcome::NotStarted(_)
            | StartOutcome::Started(_)
            | StartOutcome::MaybeStarted(_) => false,
        }
    }
}

impl<R> RangeOutcome for SendOutcome<R> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            SendOutcome::NotSent(SendReason::TransientError(reason)) => {
                reason.code == SendTransient::IdRangeNotOpen
            }
            SendOutcome::NotSent(_) | SendOutcome::Sent(_) | SendOutcome::MaybeSent(_) => false,
        }
    }
}

impl<R> RangeOutcome for KeyedSendOutcome<R> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            KeyedSendOutcome::NotSent(KeyedSendReason::TransientError(reason)) => {
                reason.code == KeyedSendTransient::IdRangeNotOpen
            }
            KeyedSendOutcome::NotSent(_)
            | KeyedSendOutcome::Sent(_)
            | KeyedSendOutcome::AlreadySent(_)
            | KeyedSendOutcome::KeyConflict(_)
            | KeyedSendOutcome::MaybeKeyedSent(_) => false,
        }
    }
}

impl<R> RangeOutcome for KeyedStartOutcome<R> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            KeyedStartOutcome::NotStarted(KeyedStartReason::TransientError(reason)) => {
                reason.code == KeyedStartTransient::IdRangeNotOpen
            }
            KeyedStartOutcome::NotStarted(_)
            | KeyedStartOutcome::Started(_)
            | KeyedStartOutcome::AlreadyStarted(_)
            | KeyedStartOutcome::KeyConflict(_)
            | KeyedStartOutcome::MaybeKeyedStarted(_) => false,
        }
    }
}

impl<W, R, M> RangeOutcome for SignalOrStartOutcome<W, R, SignalOrStartReason, M> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            SignalOrStartOutcome::NotSignaledOrStarted(SignalOrStartReason::TransientError(
                reason,
            )) => reason.code == SignalOrStartTransient::IdRangeNotOpen,
            SignalOrStartOutcome::NotSignaledOrStarted(_)
            | SignalOrStartOutcome::SignaledOpenRun(_)
            | SignalOrStartOutcome::StartedWithSignal(_)
            | SignalOrStartOutcome::KeyConflict(_)
            | SignalOrStartOutcome::MaybeSignaledOrStarted(_) => false,
        }
    }
}

impl<R> RangeOutcome for KeyedBatchSendOutcome<R> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            KeyedBatchSendOutcome::NotSent(KeyedBatchSendReason::TransientError(reason)) => {
                reason.code == KeyedBatchSendTransient::IdRangeNotOpen
            }
            KeyedBatchSendOutcome::NotSent(_)
            | KeyedBatchSendOutcome::KeyedBatchSent(_)
            | KeyedBatchSendOutcome::MaybeKeyedBatchSent(_) => false,
        }
    }
}

impl<R, M> RangeOutcome for BatchStartOutcome<R, BatchStartReason, M> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            BatchStartOutcome::NotStarted(BatchStartReason::TransientError(reason)) => {
                reason.code == BatchStartTransient::IdRangeNotOpen
            }
            BatchStartOutcome::NotStarted(_)
            | BatchStartOutcome::BatchStarted(_)
            | BatchStartOutcome::MaybeBatchStarted(_) => false,
        }
    }
}

impl<R> RangeOutcome for KeyedBatchStartOutcome<R> {
    fn is_id_range_not_open(&self) -> bool {
        match self {
            KeyedBatchStartOutcome::NotStarted(KeyedBatchStartReason::TransientError(reason)) => {
                reason.code == KeyedBatchStartTransient::IdRangeNotOpen
            }
            KeyedBatchStartOutcome::NotStarted(_)
            | KeyedBatchStartOutcome::KeyedBatchStarted(_)
            | KeyedBatchStartOutcome::MaybeKeyedBatchStarted(_) => false,
        }
    }
}

/// Make `call` again while it answers the transient `IdRangeNotOpen` of a fresh database, up to
/// [`ID_RANGE_OPEN_BOUND`]. Another answer, and the last answer after the bound, are given as they are.
pub async fn when_range_open<Outcome: RangeOutcome>(
    mut call: impl AsyncFnMut() -> Outcome,
) -> Outcome {
    let deadline = Instant::now() + ID_RANGE_OPEN_BOUND;
    loop {
        let outcome = call().await;
        if !outcome.is_id_range_not_open() || Instant::now() >= deadline {
            return outcome;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// How the start of a worker that must refuse was decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStart {
    /// The process ended by itself.
    Exited(WorkerExit),
    /// The process runs after [`WORKER_BOOT_BOUND`].
    StillRuns,
}

/// How the start of `worker`, which must refuse, was decided. `ops().health()` does not decide it: a worker is listed live
/// for a moment before it refuses.
pub async fn worker_start(worker: &mut WorkerProcess) -> WorkerStart {
    let exit = async || match worker.wait_for_exit(Duration::ZERO) {
        Ok(exit) => exit,
        Err(error) => panic!("{error}"),
    };
    match try_wait_until(exit, WORKER_BOOT_BOUND).await {
        Some(exit) => WorkerStart::Exited(exit),
        None => WorkerStart::StillRuns,
    }
}
