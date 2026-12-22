//! The walk over every pair of a state and an event of one machine.
//!
//! 1. [`reached`] follows the table from the states in which a subject starts. It
//!    gives each state that the table reaches, with a shortest way to it. Pure.
//! 2. [`walk`] takes a share of those states. For each pair it brings a new
//!    subject to the state on its way, sends the event, and compares the
//!    answer and the next state with the table.
//! 3. The subject then settles ([`Machine::settle`]).
//!
//! When no pair gives a finding, the engine reaches no state that the table
//! does not know: each start and each step of a way leads to a state of the
//! table, and the next state of each pair is one too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Debug;
use std::panic::AssertUnwindSafe;

use futures::future::BoxFuture;
use futures::FutureExt;

/// What the table says about one pair: the answer of the event and the state
/// of the subject after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Gives<S, A> {
    pub(super) answer: A,
    pub(super) next: S,
}

/// A kind of subject, the events that can reach it, and the table of what each
/// event does in each state.
pub(super) trait Machine: Send + Sync {
    /// A way in which a subject starts.
    type Start: Copy + Debug + Send + Sync;
    type State: Copy + Ord + Debug + Send + Sync;
    type Event: Copy + Debug + Send + Sync;
    type Answer: Copy + Eq + Debug + Send;
    /// One subject on the database of the walk, with the tokens that a worker
    /// holds for it.
    type Subject: Send;

    /// Each way in which a subject starts, with the state after the start.
    fn starts(&self) -> Vec<(Self::Start, Self::State)>;

    /// Every event of the machine.
    fn events(&self) -> Vec<Self::Event>;

    /// The table: what `event` gives in `state`. Pure.
    fn table(&self, state: Self::State, event: Self::Event) -> Gives<Self::State, Self::Answer>;

    /// Starts one subject. The database has no other open subject.
    fn start(&self, start: Self::Start) -> BoxFuture<'_, Self::Subject>;

    /// Sends `event` to `subject` with the production function of that event.
    fn send<'a>(
        &'a self,
        subject: &'a mut Self::Subject,
        event: Self::Event,
    ) -> BoxFuture<'a, Self::Answer>;

    /// Reads the state of `subject` from its rows. The error side says which
    /// combination of rows no state of the table has.
    fn state<'a>(
        &'a self,
        subject: &'a Self::Subject,
    ) -> BoxFuture<'a, Result<Self::State, String>>;

    /// Runs the due work of `subject` to its end, then looks for what an ended
    /// subject must not leave behind. Gives one text for each thing that is
    /// wrong.
    fn settle(&self, subject: Self::Subject) -> BoxFuture<'_, Vec<String>>;

    /// Removes every open subject from the database, after a pair that broke.
    fn clear(&self) -> BoxFuture<'_, ()>;
}

/// A shortest way from a start to a state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Way<Start, Event> {
    pub(super) start: Start,
    pub(super) events: Vec<Event>,
}

/// Each state that `next` reaches from `starts`, with a shortest way to it.
/// `next` gives the state after an event. Pure.
pub(super) fn reached<Start: Copy, State: Copy + Ord, Event: Copy>(
    starts: &[(Start, State)],
    events: &[Event],
    next: impl Fn(State, Event) -> State,
) -> BTreeMap<State, Way<Start, Event>> {
    let mut found = BTreeMap::new();
    let mut open = VecDeque::new();
    for &(start, state) in starts {
        if let Entry::Vacant(vacant) = found.entry(state) {
            let _way = vacant.insert(Way {
                start,
                events: Vec::new(),
            });
            open.push_back(state);
        }
    }
    while let Some(state) = open.pop_front() {
        for &event in events {
            let after = next(state, event);
            if found.contains_key(&after) {
                continue;
            }
            let Way { start, mut events } = found[&state].clone();
            events.push(event);
            let _replaced = found.insert(after, Way { start, events });
            open.push_back(after);
        }
    }
    found
}

/// Each state that the table of `machine` reaches, with a shortest way to it.
fn ways<M: Machine>(machine: &M) -> BTreeMap<M::State, Way<M::Start, M::Event>> {
    reached(&machine.starts(), &machine.events(), |state, event| {
        machine.table(state, event).next
    })
}

/// One of `of` equal shares of the states of a walk. Each share has a database
/// of its own, so the shares run at the same time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Share {
    pub(super) index: usize,
    pub(super) of: usize,
}

/// What a walk did and found.
#[derive(Debug, Default)]
pub(super) struct WalkReport {
    pub(super) pairs: usize,
    /// One text for each pair that broke.
    pub(super) findings: Vec<String>,
}

impl WalkReport {
    /// Panics with every finding when a pair broke.
    pub(super) fn expect_no_finding(self) {
        assert!(self.pairs > 0, "the share of this walk has no pair");
        assert!(
            self.findings.is_empty(),
            "{} of {} pairs broke:\n{}",
            self.findings.len(),
            self.pairs,
            self.findings.join("\n")
        );
    }
}

/// Runs every pair of the states of `share`.
pub(super) async fn walk<M: Machine>(machine: &M, share: Share) -> WalkReport {
    let mut report = WalkReport::default();
    for (index, (state, way)) in ways(machine).into_iter().enumerate() {
        if index % share.of != share.index {
            continue;
        }
        for event in machine.events() {
            report.pairs += 1;
            let ran = AssertUnwindSafe(walk_pair(machine, state, &way, event))
                .catch_unwind()
                .await;
            let wrong = match ran {
                Ok(wrong) => wrong,
                Err(panic) => vec![format!("panic: {}", text_of_panic(panic.as_ref()))],
            };
            if !wrong.is_empty() {
                report.findings.push(format!(
                    "{state:?} + {event:?}: {} (way: {:?} {:?})",
                    wrong.join("; "),
                    way.start,
                    way.events
                ));
                machine.clear().await;
            }
        }
    }
    report
}

/// Runs one pair on a new subject. Gives one text for each thing that is not
/// as the table says.
async fn walk_pair<M: Machine>(
    machine: &M,
    state: M::State,
    way: &Way<M::Start, M::Event>,
    event: M::Event,
) -> Vec<String> {
    let mut subject = machine.start(way.start).await;
    for &step in &way.events {
        let _answer = machine.send(&mut subject, step).await;
    }
    let before = machine.state(&subject).await;
    if before.as_ref() != Ok(&state) {
        return vec![format!("the way leads to {before:?}")];
    }
    let wanted = machine.table(state, event);
    let answer = machine.send(&mut subject, event).await;
    let after = machine.state(&subject).await;
    let mut wrong = Vec::new();
    if answer != wanted.answer {
        wrong.push(format!("answers {answer:?}, not {:?}", wanted.answer));
    }
    if after.as_ref() != Ok(&wanted.next) {
        wrong.push(format!("goes to {after:?}, not {:?}", wanted.next));
    }
    wrong.extend(machine.settle(subject).await);
    wrong
}

/// The text of a panic of a production function.
fn text_of_panic(panic: &(dyn std::any::Any + Send)) -> String {
    match (panic.downcast_ref::<String>(), panic.downcast_ref::<&str>()) {
        (Some(text), _) => text.clone(),
        (None, Some(text)) => (*text).to_owned(),
        (None, None) => "with no text".to_owned(),
    }
}
