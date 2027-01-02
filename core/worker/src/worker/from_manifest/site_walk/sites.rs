//! The orders of a walk: which act at which site each run does.

use std::collections::{HashMap, HashSet};
use std::fmt;

use super::run::RunReport;
use super::HOLD;
use perennial_core_db::db::statement_sites::{SeenSite, SiteAct, SiteEffect, SitePlan, WatchWork};

/// The most sites of one pair of statements that a walk visits. Engine
/// tuning: the later ones repeat the same step of another piece of the work.
const SITES_PER_PAIR: u32 = 3;

/// The process that sends the statement of a site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Side {
    Worker,
    Child,
}

/// What a run of the walk over the sites does beside the work of its scenario.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Order {
    /// It only records the sites.
    NoAct,
    /// It does one act at one site.
    Act { side: Side, plan: SitePlan },
}

impl fmt::Display for Order {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAct => formatter.write_str("no act"),
            Self::Act { side, plan } => {
                write!(formatter, "{:?} {side:?}: {}", plan.act, plan.site)
            }
        }
    }
}

impl Order {
    /// The work of the watch of the worker process, and of its children.
    pub(super) fn watches(&self) -> (WatchWork, WatchWork) {
        match self {
            Self::NoAct => (WatchWork::Record, WatchWork::Record),
            Self::Act {
                side: Side::Worker,
                plan,
            } => (WatchWork::Act(plan.clone()), WatchWork::Record),
            Self::Act {
                side: Side::Child,
                plan,
            } => (WatchWork::Record, WatchWork::Act(plan.clone())),
        }
    }
}

/// The acts at a site. A reply lost inside an open transaction is the loss of
/// the connection at the next statement, and a hold there holds the locks of
/// the transaction: the explorer of the statement orders walks those.
const fn acts_at(effect: SiteEffect) -> &'static [SiteAct] {
    match effect {
        SiteEffect::Committed => &[
            SiteAct::HoldAfter,
            SiteAct::LoseReply,
            SiteAct::LoseConnection,
            SiteAct::Refuse,
        ],
        SiteEffect::Open => &[SiteAct::LoseConnection, SiteAct::Refuse],
        SiteEffect::Bracket => &[SiteAct::LoseConnection],
    }
}

/// The orders of a walk, from the run with no act: each act at each site of
/// the work, the worker's sites first. A pair of statements that the idle
/// worker sends too belongs to a loop of the worker, not to the work.
pub(super) fn orders_of(baseline: &RunReport) -> Vec<Order> {
    let idle: HashSet<(&str, &str)> = baseline
        .idle_sites
        .iter()
        .map(|seen| (seen.name.statement.as_str(), seen.name.after.as_str()))
        .collect();
    let worker = baseline
        .worker_sites
        .iter()
        .filter(|seen| !idle.contains(&(seen.name.statement.as_str(), seen.name.after.as_str())));
    let mut orders = orders_at(Side::Worker, worker);
    orders.extend(orders_at(Side::Child, baseline.child_sites.iter()));
    orders
}

fn orders_at<'a>(side: Side, sites: impl Iterator<Item = &'a SeenSite>) -> Vec<Order> {
    let mut known: HashMap<&perennial_core_db::db::statement_sites::SiteName, ()> = HashMap::new();
    let mut orders = Vec::new();
    for seen in sites {
        if seen.name.nth > SITES_PER_PAIR || known.insert(&seen.name, ()).is_some() {
            continue;
        }
        for act in acts_at(seen.effect) {
            orders.push(Order::Act {
                side,
                plan: SitePlan {
                    site: seen.name.clone(),
                    act: *act,
                    hold_millis: u64::try_from(HOLD.as_millis())
                        .expect("the hold is below a second"),
                },
            });
        }
    }
    orders
}
