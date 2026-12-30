//! The statement sites of a worker under test: a hook before and after each
//! statement of a pooled connection, for the walk over the sites of a worker
//! run (`worker::from_manifest::site_walk`). Compiled for tests only.
//!
//! - A test watches the database of its worker ([`SiteWatch::install`]). Each
//!   statement that a pooled connection sends to that database is a site
//!   ([`SiteName`]): the statement, the statement that its connection ran
//!   before it, and its count among the equal pairs.
//! - The watch records the sites, and does at most one act at one site
//!   ([`SitePlan`]): it holds the task before the statement is sent or after
//!   its reply came, while every other task of the process goes on; or it
//!   loses the connection before the statement is sent; or it loses the reply
//!   of a statement that the server ran; or the server refuses the statement.
//! - A watch can also make the server refuse each run of one statement
//!   ([`WatchWork::RefuseEach`]).
//! - A child process of the worker watches its own statements by the plan file
//!   of its worker ([`watch_in_child`]). One act is done once, in the first
//!   process that reaches its site.
//! - The statements of the test itself are no sites: the test runs them in
//!   [`outside_the_worker`].
//! - With no watch in the process, a statement pays one atomic read.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// The statement before the first statement of a checkout.
pub(crate) const FIRST_OF_CHECKOUT: &str = "checkout";

/// The block that runs in the place of a refused statement. The server answers
/// it with the violation of a CHECK: a cause that stays.
pub(crate) const REFUSAL_SQL: &str = "DO $$ BEGIN \
     RAISE EXCEPTION 'the walk refuses this statement' USING ERRCODE = '23514'; \
     END $$";

/// The file of the plan of a child process, in the directory of its worker.
const CHILD_PLAN_FILE: &str = "statement-site-plan.json";
/// The file where the child processes record their sites, one JSON text on
/// each line.
const CHILD_SITES_FILE: &str = "statement-sites.log";
/// The file that the process makes that does the act of a child plan.
const CHILD_ACT_FILE: &str = "statement-site-act-done";

tokio::task_local! {
    static OUTSIDE: ();
}

/// One statement of a worker run, by the facts that name it in each run of
/// the same scenario. A commit is named by the statement that it follows.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct SiteName {
    pub(crate) statement: String,
    /// The statement that the connection ran before it, or
    /// [`FIRST_OF_CHECKOUT`].
    pub(crate) after: String,
    /// The count of the pair since the watch counts, from 1.
    pub(crate) nth: u32,
}

impl std::fmt::Display for SiteName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} after {} #{}",
            self.statement, self.after, self.nth
        )
    }
}

/// What the server has when the statement of a site was answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum SiteEffect {
    /// A commit, or a statement with no open transaction: its writes are
    /// there for every other session.
    Committed,
    /// A statement inside an open transaction: nothing of it is there when the
    /// connection is lost.
    Open,
    /// The begin or the rollback of a transaction: it writes nothing, and a
    /// server that runs refuses neither.
    Bracket,
}

/// A site that a watch saw.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SeenSite {
    pub(crate) name: SiteName,
    pub(crate) effect: SiteEffect,
}

/// What the watch does at the site of its plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) enum SiteAct {
    /// Holds the task before the statement is sent.
    HoldBefore,
    /// Holds the task after the reply came, before the caller reads it.
    HoldAfter,
    /// The connection is lost before the statement is sent: `NotSent`.
    LoseConnection,
    /// The server ran the statement and the reply is lost: `OutcomeUnknown`.
    LoseReply,
    /// The server refuses the statement for a cause that stays:
    /// `StatementRefused`.
    Refuse,
}

/// One act at one site.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SitePlan {
    pub(crate) site: SiteName,
    pub(crate) act: SiteAct,
    /// The length of a hold, in milliseconds.
    pub(crate) hold_millis: u64,
}

/// What a watch does over its life.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum WatchWork {
    /// It records the sites only.
    Record,
    /// It records the sites and does the act of the plan once.
    Act(SitePlan),
    /// It records the sites, and the server refuses each run of `statement`.
    RefuseEach { statement: String },
}

/// The plan of a child process as its worker's test wrote it.
#[derive(Serialize, Deserialize)]
struct ChildPlan {
    database: String,
    work: WatchWork,
}

/// What a connection does before it sends the statement of a site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BeforeSend {
    Send,
    HoldThenSend(Duration),
    LoseConnection,
    /// [`REFUSAL_SQL`] runs in the place of the statement.
    Refuse,
}

/// What a connection does with the answer of the statement of a site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AfterReply {
    Give,
    HoldThenGive(Duration),
    LoseReply,
}

/// The steps of a connection at one site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SiteSteps {
    pub(crate) before: BeforeSend,
    pub(crate) after: AfterReply,
}

impl SiteSteps {
    const PASS: Self = Self {
        before: BeforeSend::Send,
        after: AfterReply::Give,
    };
    const REFUSED: Self = Self {
        before: BeforeSend::Refuse,
        after: AfterReply::Give,
    };

    fn of(plan: &SitePlan) -> Self {
        let hold = Duration::from_millis(plan.hold_millis);
        match plan.act {
            SiteAct::HoldBefore => Self {
                before: BeforeSend::HoldThenSend(hold),
                ..Self::PASS
            },
            SiteAct::HoldAfter => Self {
                after: AfterReply::HoldThenGive(hold),
                ..Self::PASS
            },
            SiteAct::LoseConnection => Self {
                before: BeforeSend::LoseConnection,
                ..Self::PASS
            },
            SiteAct::LoseReply => Self {
                after: AfterReply::LoseReply,
                ..Self::PASS
            },
            SiteAct::Refuse => Self::REFUSED,
        }
    }
}

/// Where a watch keeps the sites that it saw.
enum Record {
    Memory(Vec<SeenSite>),
    /// The file of the children of one worker; each write appends one line.
    Children(File),
}

/// What a watch still does at a site.
enum ActState {
    NoAct,
    Waits(SitePlan),
    Done,
    /// The server refuses each run of `statement`; it refused `refused` runs of
    /// this process.
    RefusesEach {
        statement: String,
        refused: u32,
    },
}

impl ActState {
    fn of(work: WatchWork) -> Self {
        match work {
            WatchWork::Record => Self::NoAct,
            WatchWork::Act(plan) => Self::Waits(plan),
            WatchWork::RefuseEach { statement } => Self::RefusesEach {
                statement,
                refused: 0,
            },
        }
    }

    /// The steps of a connection at `site`. `claim` says whether this process
    /// does the act of the plan, and marks that it was done.
    fn steps_at(&mut self, site: &SiteName, claim: impl Fn() -> bool) -> SiteSteps {
        match self {
            Self::Waits(plan) if plan.site == *site && claim() => {
                let steps = SiteSteps::of(plan);
                *self = Self::Done;
                steps
            }
            Self::RefusesEach { statement, refused } if *statement == site.statement => {
                *refused += 1;
                let _first_of_the_processes = claim();
                SiteSteps::REFUSED
            }
            Self::Waits(_) | Self::RefusesEach { .. } | Self::NoAct | Self::Done => SiteSteps::PASS,
        }
    }
}

/// How a process takes the one act of a plan.
enum ActClaim {
    /// The watch is the only one of its plan.
    ThisWatch,
    /// Several processes hold the plan: the one that makes this file acts.
    FirstToMake(PathBuf),
}

struct WatchState {
    counting: bool,
    counts: HashMap<(String, String), u32>,
    record: Record,
    act: ActState,
}

struct Watch {
    database: String,
    claim: ActClaim,
    state: Mutex<WatchState>,
}

/// The watches of this process. Bounded by the tests that run at once.
static WATCHES: Mutex<Vec<Arc<Watch>>> = Mutex::new(Vec::new());
/// The count of [`WATCHES`]: the one read of a statement with no watch.
static WATCH_COUNT: AtomicUsize = AtomicUsize::new(0);

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock means a panic while it was held; the values stay valid.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One statement as its connection reaches the hook.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Reached<'a> {
    pub(crate) statement: &'a str,
    /// The statement that the checkout ran before it, or
    /// [`FIRST_OF_CHECKOUT`].
    pub(crate) after: &'a str,
    pub(crate) effect: SiteEffect,
}

impl Watch {
    fn reach(&self, reached: Reached<'_>) -> SiteSteps {
        let Reached {
            statement,
            after,
            effect,
        } = reached;
        let mut guard = locked(&self.state);
        let state = &mut *guard;
        if !state.counting {
            return SiteSteps::PASS;
        }
        let nth = {
            let count = state
                .counts
                .entry((statement.to_owned(), after.to_owned()))
                .or_insert(0);
            *count += 1;
            *count
        };
        let site = SiteName {
            statement: statement.to_owned(),
            after: after.to_owned(),
            nth,
        };
        let steps = state.act.steps_at(&site, || self.claims_the_act());
        let seen = SeenSite { name: site, effect };
        match &mut state.record {
            Record::Memory(sites) => sites.push(seen),
            Record::Children(file) => {
                let mut line = serde_json::to_string(&seen).expect("a site writes as JSON");
                line.push('\n');
                // Every child appends to this file. One write keeps a line whole: the
                // text and its line end in two writes let the line of another child
                // between them.
                file.write_all(line.as_bytes())
                    .expect("the child records its site");
            }
        }
        steps
    }

    fn claims_the_act(&self) -> bool {
        match &self.claim {
            ActClaim::ThisWatch => true,
            ActClaim::FirstToMake(path) => OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .is_ok(),
        }
    }
}

/// The steps of a connection to `database` at the statement `reached`.
pub(crate) fn reach(database: Option<&str>, reached: Reached<'_>) -> SiteSteps {
    if WATCH_COUNT.load(Ordering::Acquire) == 0 || OUTSIDE.try_with(|()| ()).is_ok() {
        return SiteSteps::PASS;
    }
    let Some(database) = database else {
        return SiteSteps::PASS;
    };
    let watch = locked(&WATCHES)
        .iter()
        .find(|watch| watch.database == database)
        .map(Arc::clone);
    match watch {
        Some(watch) => watch.reach(reached),
        None => SiteSteps::PASS,
    }
}

/// Whether a watch of this process sees the statements that this task sends
/// to `database`. Then each statement has a site of its own ([`reach`]).
pub(crate) fn is_watched(database: Option<&str>) -> bool {
    if WATCH_COUNT.load(Ordering::Acquire) == 0 || OUTSIDE.try_with(|()| ()).is_ok() {
        return false;
    }
    let Some(database) = database else {
        return false;
    };
    locked(&WATCHES)
        .iter()
        .any(|watch| watch.database == database)
}

/// Runs `future` with its statements outside every watch: the statements of
/// the test itself.
pub(crate) async fn outside_the_worker<F: Future>(future: F) -> F::Output {
    OUTSIDE.scope((), future).await
}

/// The watch of one database in this process. Its drop ends the watch.
pub(crate) struct SiteWatch {
    watch: Arc<Watch>,
}

impl SiteWatch {
    /// Watches the pooled connections of this process to `database`. The
    /// watch counts and records from [`SiteWatch::count_from_now`] on.
    pub(crate) fn install(database: &str, work: WatchWork) -> Self {
        Self::installed(
            database,
            work,
            Record::Memory(Vec::new()),
            ActClaim::ThisWatch,
            false,
        )
    }

    fn installed(
        database: &str,
        work: WatchWork,
        record: Record,
        claim: ActClaim,
        counting: bool,
    ) -> Self {
        let watch = Arc::new(Watch {
            database: database.to_owned(),
            claim,
            state: Mutex::new(WatchState {
                counting,
                counts: HashMap::new(),
                record,
                act: ActState::of(work),
            }),
        });
        let mut watches = locked(&WATCHES);
        assert!(
            !watches.iter().any(|other| other.database == watch.database),
            "database {database} is watched twice"
        );
        watches.push(Arc::clone(&watch));
        WATCH_COUNT.store(watches.len(), Ordering::Release);
        Self { watch }
    }

    /// Starts the count and the record of the sites.
    pub(crate) fn count_from_now(&self) {
        locked(&self.watch.state).counting = true;
    }

    /// The sites seen so far; the count and the record start again.
    pub(crate) fn restart(&self) -> Vec<SeenSite> {
        let mut state = locked(&self.watch.state);
        state.counts.clear();
        match &mut state.record {
            Record::Memory(sites) => std::mem::take(sites),
            Record::Children(_) => Vec::new(),
        }
    }

    /// Ends the count and the record: a later statement is no site.
    pub(crate) fn stop_counting(&self) {
        locked(&self.watch.state).counting = false;
    }

    /// The sites seen so far, in the order of their arrival.
    pub(crate) fn sites(&self) -> Vec<SeenSite> {
        match &locked(&self.watch.state).record {
            Record::Memory(sites) => sites.clone(),
            Record::Children(_) => Vec::new(),
        }
    }

    /// Whether this process did the act of the plan, or refused a statement.
    pub(crate) fn acted(&self) -> bool {
        match &locked(&self.watch.state).act {
            ActState::Done => true,
            ActState::RefusesEach { refused, .. } => *refused > 0,
            ActState::NoAct | ActState::Waits(_) => false,
        }
    }
}

impl Drop for SiteWatch {
    fn drop(&mut self) {
        let mut watches = locked(&WATCHES);
        watches.retain(|other| !Arc::ptr_eq(other, &self.watch));
        WATCH_COUNT.store(watches.len(), Ordering::Release);
    }
}

/// Writes the plan of the child processes that start with `directory`.
pub(crate) fn plan_for_children(directory: &Path, database: &str, work: WatchWork) {
    let plan = ChildPlan {
        database: database.to_owned(),
        work,
    };
    let text = serde_json::to_vec(&plan).expect("a plan writes as JSON");
    std::fs::write(directory.join(CHILD_PLAN_FILE), text).expect("write the child plan");
}

/// The watch of this child process by the plan in `directory`, or none when
/// the test of the worker wrote no plan. It counts from the start.
pub(crate) fn watch_in_child(directory: &Path) -> Option<SiteWatch> {
    let text = match std::fs::read(directory.join(CHILD_PLAN_FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => panic!("the child reads its site plan: {error}"),
    };
    let plan: ChildPlan = serde_json::from_slice(&text).expect("the site plan is read");
    let record = OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join(CHILD_SITES_FILE))
        .expect("the child opens its site record");
    Some(SiteWatch::installed(
        &plan.database,
        plan.work,
        Record::Children(record),
        ActClaim::FirstToMake(directory.join(CHILD_ACT_FILE)),
        true,
    ))
}

/// The sites that the child processes of `directory` recorded, in the order
/// of their arrival. A site of two processes is there twice. A site that a
/// child writes at this moment is not there yet ([`recorded_sites`]).
pub(crate) fn sites_of_children(directory: &Path) -> Vec<SeenSite> {
    let text = match std::fs::read_to_string(directory.join(CHILD_SITES_FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => panic!("the sites of the children are read: {error}"),
    };
    recorded_sites(&text)
}

/// The sites of the whole lines of `text`. A line is whole with its line end.
///
/// The children write while the test reads. The file grows page by page, so a
/// line that crosses a page can be there in part: it is the last one, with no
/// line end. It is no site yet. A cut line before another line is a fault of
/// the record, and panics with its number and its text.
fn recorded_sites(text: &str) -> Vec<SeenSite> {
    let whole = text.rfind('\n').map_or("", |end| &text[..end]);
    whole
        .lines()
        .enumerate()
        .map(|(index, line)| {
            serde_json::from_str(line).unwrap_or_else(|error| {
                panic!(
                    "line {} of the recorded sites is read: {error}: {line:?}",
                    index + 1
                )
            })
        })
        .collect()
}

/// Whether a child process of `directory` did the act of its plan.
pub(crate) fn a_child_acted(directory: &Path) -> bool {
    directory.join(CHILD_ACT_FILE).exists()
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::model_test_support::test_dir::TestDir;

    fn site(statement: &str, after: &str, nth: u32) -> SiteName {
        SiteName {
            statement: statement.to_owned(),
            after: after.to_owned(),
            nth,
        }
    }

    fn steps_at(database: &str, statement: &str, after: &str) -> SiteSteps {
        let effect = SiteEffect::Committed;
        reach(
            Some(database),
            Reached {
                statement,
                after,
                effect,
            },
        )
    }

    fn names(watch: &SiteWatch) -> Vec<SiteName> {
        watch.sites().into_iter().map(|seen| seen.name).collect()
    }

    /// The watch counts each pair of a statement and the one before it, does
    /// its act once at the site of its plan, and sees no other database.
    #[test]
    fn a_watch_counts_the_pairs_and_acts_once_at_its_site() {
        let database = "statement_sites_acts_once";
        let watch = SiteWatch::install(
            database,
            WatchWork::Act(SitePlan {
                site: site("commit", "write", 2),
                act: SiteAct::LoseReply,
                hold_millis: 0,
            }),
        );
        assert_eq!(steps_at(database, "commit", "write"), SiteSteps::PASS);
        watch.count_from_now();
        assert_eq!(steps_at(database, "commit", "write"), SiteSteps::PASS);
        assert_eq!(steps_at("another", "commit", "write"), SiteSteps::PASS);
        assert_eq!(steps_at(database, "commit", "read"), SiteSteps::PASS);
        assert!(!watch.acted());
        assert_eq!(
            steps_at(database, "commit", "write").after,
            AfterReply::LoseReply
        );
        assert!(watch.acted());
        assert_eq!(steps_at(database, "commit", "write"), SiteSteps::PASS);
        assert_eq!(
            names(&watch),
            [
                site("commit", "write", 1),
                site("commit", "read", 1),
                site("commit", "write", 2),
                site("commit", "write", 3),
            ]
        );
    }

    #[test]
    fn a_watch_refuses_each_run_of_its_statement_and_no_other() {
        let database = "statement_sites_refuses_each";
        let watch = SiteWatch::install(
            database,
            WatchWork::RefuseEach {
                statement: "write".to_owned(),
            },
        );
        watch.count_from_now();
        assert!(!watch.acted());
        for after in [FIRST_OF_CHECKOUT, "read"] {
            assert_eq!(steps_at(database, "read", after), SiteSteps::PASS);
            assert_eq!(steps_at(database, "write", after), SiteSteps::REFUSED);
        }
        assert!(watch.acted());
    }

    /// The statements of the test itself are no sites.
    #[tokio::test]
    async fn a_statement_outside_the_worker_is_no_site() {
        let database = "statement_sites_outside";
        let watch = SiteWatch::install(database, WatchWork::Record);
        watch.count_from_now();
        let steps =
            outside_the_worker(async { steps_at(database, "read", FIRST_OF_CHECKOUT) }).await;
        assert_eq!(steps, SiteSteps::PASS);
        assert_eq!(names(&watch), []);
        let _steps = steps_at(database, "read", FIRST_OF_CHECKOUT);
        assert_eq!(names(&watch), [site("read", FIRST_OF_CHECKOUT, 1)]);
    }

    /// The lines that children record for the statements `names`.
    fn record_of(names: &[&str]) -> String {
        names
            .iter()
            .map(|name| {
                let seen = SeenSite {
                    name: site(name, FIRST_OF_CHECKOUT, 1),
                    effect: SiteEffect::Committed,
                };
                serde_json::to_string(&seen).expect("a site writes as JSON") + "\n"
            })
            .collect()
    }

    /// A test reads the record while a child writes its last line: at each
    /// place of the cut, the sites before that line are read.
    #[test]
    fn a_line_that_a_child_still_writes_is_no_site_yet() {
        let directory = TestDir::new();
        let file = directory.path().join(CHILD_SITES_FILE);
        let first = record_of(&["read"]);
        let both = record_of(&["read", "write"]);
        let read_with = |text: &str| {
            std::fs::write(&file, text).expect("write the record");
            let sites = sites_of_children(directory.path());
            sites
                .into_iter()
                .map(|seen| seen.name.statement)
                .collect::<Vec<_>>()
        };
        for end in first.len()..both.len() {
            assert_eq!(read_with(&both[..end]), ["read"], "cut at byte {end}");
        }
        assert_eq!(read_with(&both), ["read", "write"]);
        assert!(read_with(&first[..first.len() - 1]).is_empty());
        assert!(read_with("").is_empty());
    }

    #[test]
    #[should_panic(expected = "line 2 of the recorded sites is read")]
    fn a_cut_line_before_another_line_fails_with_its_number() {
        let whole = record_of(&["read"]);
        let _sites = recorded_sites(&format!("{whole}{}\n{whole}", &whole[..22]));
    }
}
