//! The walk over every pair of a state and an event of one machine.
//!
//! 1. [`reached`] follows the table from the states in which a subject starts. It
//!    gives each state that the table reaches, with a shortest way to it. Pure.
//! 2. [`TableOf::chains`] plans chains of events that together have every pair. Pure.
//! 3. [`walk`] takes a share of the chains. One subject goes through one chain. After
//!    each event the walk compares the answer and the next state with the table.
//! 4. Behind the last event of its chain the subject settles ([`Machine::settle`]).
//!
//! A pair that breaks is a finding. The walk sends it again to a subject that takes a
//! shortest way to its state, and names that way when the pair breaks there too. Else
//! the finding needs the longer history, and names all of it. A new subject then goes
//! on with the rest of the chain.
//!
//! When no pair gives a finding, the engine reaches no state that the table
//! does not know: each start leads to a state of the table, and the next state of
//! each pair is one too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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

// ---------------------------------------------------------------------------
// The chains
// ---------------------------------------------------------------------------

/// A chain takes no further pair when it has this many events. Test tuning: a longer
/// chain needs fewer subjects, but its subject comes near to the limits that the
/// worlds of the walks set far away (the attempts of a step, the signals that a run
/// keeps, the time to a deadline). The result of a pair does not depend on it.
const CHAIN_EVENTS: usize = 40;

/// The longest way over pairs of other chains to the next open pair. Test tuning: a
/// new subject costs about as much.
const DETOUR_EVENTS: usize = 6;

/// The place of a state in [`TableOf::states`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct StateIndex(usize);

/// The place of an event in [`TableOf::events`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct EventIndex(usize);

/// A way from a start of a machine and the state after it.
type WayFromStart<M> = Way<(<M as Machine>::Start, <M as Machine>::State), EventIndex>;

/// The table of a machine, with an index for each state that it reaches and for each
/// event.
struct TableOf<M: Machine> {
    /// In their order.
    states: Vec<M::State>,
    events: Vec<M::Event>,
    /// A shortest way to each state, from a start and the state after it.
    ways: Vec<WayFromStart<M>>,
    /// The state after each event of each state.
    next_states: Vec<Vec<StateIndex>>,
}

/// The events that one subject goes through.
#[derive(Debug, Clone)]
struct Chain<Start> {
    start: Start,
    /// The state after the start.
    first: StateIndex,
    events: Vec<EventIndex>,
    /// How many of its pairs no chain before it has.
    new_pairs: usize,
}

/// The events of each state whose pair no chain has yet.
struct OpenPairs(Vec<Vec<EventIndex>>);

impl OpenPairs {
    fn of(&self, state: StateIndex) -> &[EventIndex] {
        &self.0[state.0]
    }

    /// Gives the pair to a chain. Answers how many open pairs that takes: one or none.
    fn take(&mut self, state: StateIndex, event: EventIndex) -> usize {
        let open = &mut self.0[state.0];
        let before = open.len();
        open.retain(|&other| other != event);
        before - open.len()
    }
}

impl<M: Machine> TableOf<M> {
    fn new(machine: &M) -> Self {
        let events = machine.events();
        let every_event: Vec<EventIndex> = (0..events.len()).map(EventIndex).collect();
        let starts: Vec<_> = machine
            .starts()
            .into_iter()
            .map(|(start, state)| ((start, state), state))
            .collect();
        let next = |state, event: EventIndex| machine.table(state, events[event.0]).next;
        let (states, ways): (Vec<M::State>, Vec<_>) =
            reached(&starts, &every_event, next).into_iter().unzip();
        let next_states = states
            .iter()
            .map(|&state| {
                every_event
                    .iter()
                    .map(|&event| index_in(&states, next(state, event)))
                    .collect()
            })
            .collect();
        Self {
            states,
            events,
            ways,
            next_states,
        }
    }

    fn after(&self, state: StateIndex, event: EventIndex) -> StateIndex {
        self.next_states[state.0][event.0]
    }

    /// The state after `events` of a subject that was in `first`.
    fn after_all(&self, first: StateIndex, events: &[EventIndex]) -> StateIndex {
        events
            .iter()
            .fold(first, |state, &event| self.after(state, event))
    }

    /// Plans chains that together have every pair, from the nearest states on. Pure.
    fn chains(&self) -> Vec<Chain<M::Start>> {
        let every_event: Vec<EventIndex> = (0..self.events.len()).map(EventIndex).collect();
        let mut open = OpenPairs(vec![every_event; self.states.len()]);
        let mut nearest: Vec<StateIndex> = (0..self.states.len()).map(StateIndex).collect();
        nearest.sort_by_key(|state| self.ways[state.0].events.len());
        let mut chains = Vec::new();
        for state in nearest {
            while !open.of(state).is_empty() {
                chains.push(self.chain_to(state, &mut open));
            }
        }
        chains
    }

    /// The way to `state`, then open pairs until the chain is long enough or no open
    /// pair is near. `state` has an open pair, so the chain takes at least one.
    fn chain_to(&self, state: StateIndex, open: &mut OpenPairs) -> Chain<M::Start> {
        let mut chain = self.shortest(state);
        let mut at = chain.first;
        for &event in &chain.events {
            chain.new_pairs += open.take(at, event);
            at = self.after(at, event);
        }
        while let Some(more) = self.to_an_open_pair(at, open) {
            for event in more {
                chain.new_pairs += open.take(at, event);
                chain.events.push(event);
                at = self.after(at, event);
            }
            if chain.events.len() >= CHAIN_EVENTS {
                break;
            }
        }
        chain
    }

    /// The chain that only leads to `state`.
    fn shortest(&self, state: StateIndex) -> Chain<M::Start> {
        let way = &self.ways[state.0];
        let (start, first) = way.start;
        Chain {
            start,
            first: index_in(&self.states, first),
            events: way.events.clone(),
            new_pairs: 0,
        }
    }

    /// The next events of a chain that is in `at`: every open one that leaves the state
    /// as it is, else one that changes it, else the way to a near state with an open
    /// pair. `None`: no open pair is near.
    fn to_an_open_pair(&self, at: StateIndex, open: &OpenPairs) -> Option<Vec<EventIndex>> {
        let (staying, changing): (Vec<EventIndex>, Vec<EventIndex>) = open
            .of(at)
            .iter()
            .partition(|&&event| self.after(at, event) == at);
        if !staying.is_empty() {
            return Some(staying);
        }
        let leads_to_most = |&event: &EventIndex| open.of(self.after(at, event)).len();
        match changing.into_iter().max_by_key(leads_to_most) {
            Some(event) => Some(vec![event]),
            None => self.detour(at, open),
        }
    }

    /// A shortest way from `at` to another state with an open pair, of at most
    /// [`DETOUR_EVENTS`] events.
    fn detour(&self, at: StateIndex, open: &OpenPairs) -> Option<Vec<EventIndex>> {
        let mut seen = BTreeSet::from([at]);
        let mut ways = VecDeque::from([(at, Vec::new())]);
        while let Some((state, way)) = ways.pop_front() {
            if state != at && !open.of(state).is_empty() {
                return Some(way);
            }
            if way.len() == DETOUR_EVENTS {
                continue;
            }
            for (event, &after) in self.next_states[state.0].iter().enumerate() {
                if seen.insert(after) {
                    let mut longer = way.clone();
                    longer.push(EventIndex(event));
                    ways.push_back((after, longer));
                }
            }
        }
        None
    }
}

fn index_in<State: Copy + Ord + Debug>(states: &[State], state: State) -> StateIndex {
    match states.binary_search(&state) {
        Ok(index) => StateIndex(index),
        Err(_) => unreachable!("the table reaches {state:?}"),
    }
}

// ---------------------------------------------------------------------------
// The walk
// ---------------------------------------------------------------------------

/// One of `of` equal shares of the chains of a walk. Each share has a database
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
    /// The events of the chains that have those pairs.
    pub(super) events: usize,
    /// One text for each pair that broke.
    pub(super) findings: Vec<String>,
    /// The events that were not sent, because the way to them breaks.
    pub(super) not_sent: usize,
}

impl WalkReport {
    pub(super) fn counts(&self) -> String {
        format!("{} pairs in {} events", self.pairs, self.events)
    }

    /// Panics with every finding when a pair broke.
    pub(super) fn expect_no_finding(self) {
        assert!(self.pairs > 0, "the share of this walk has no pair");
        assert!(
            self.findings.is_empty(),
            "{} of {} pairs broke, and {} events were not sent:\n{}",
            self.findings.len(),
            self.pairs,
            self.not_sent,
            self.findings.join("\n")
        );
    }
}

/// Runs the chains of `share`. Every pair of the table is in a chain of one share.
pub(super) async fn walk<M: Machine>(machine: &M, share: Share) -> WalkReport {
    let table = TableOf::new(machine);
    let chains = table.chains();
    let pairs: usize = chains.iter().map(|chain| chain.new_pairs).sum();
    assert_eq!(
        pairs,
        table.states.len() * table.events.len(),
        "the chains have every pair"
    );
    let mut walker = Walker {
        machine,
        table,
        broken: BTreeSet::new(),
        report: WalkReport::default(),
    };
    for (index, chain) in chains.into_iter().enumerate() {
        if index % share.of == share.index {
            walker.report.pairs += chain.new_pairs;
            walker.report.events += chain.events.len();
            walker.run(chain).await;
        }
    }
    walker.report
}

struct Walker<'a, M: Machine> {
    machine: &'a M,
    table: TableOf<M>,
    /// The pairs with a finding.
    broken: BTreeSet<(StateIndex, EventIndex)>,
    report: WalkReport,
}

/// How a subject went through its chain.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Went {
    AsTheTableSays,
    /// The start did not lead to its state, so no event was sent.
    TheStartBroke {
        wrong: String,
    },
    /// The event at `index` broke, or the settling behind it.
    AnEventBroke {
        index: usize,
        wrong: String,
    },
}

impl<M: Machine> Walker<'_, M> {
    /// Runs `chain` to its end. Behind an event that breaks, a new subject goes on. When
    /// the way of the new subject breaks too, the rest of the chain does not run.
    async fn run(&mut self, mut chain: Chain<M::Start>) {
        // How many events at the front of `chain` only bring its subject back.
        let mut way_back = 0;
        // Each turn has fewer events of the planned chain left.
        loop {
            let (index, wrong) = match self.send(&chain).await {
                Went::AsTheTableSays => return,
                Went::TheStartBroke { wrong } => {
                    self.report.not_sent += chain.events.len() - way_back;
                    let finding = format!("the start {:?}: {wrong}", chain.start);
                    if !self.report.findings.contains(&finding) {
                        self.report.findings.push(finding);
                    }
                    return;
                }
                Went::AnEventBroke { index, wrong } => (index, wrong),
            };
            self.add_finding(&chain, index, wrong).await;
            if index < way_back {
                self.report.not_sent += chain.events.len() - way_back;
                return;
            }
            let rest = &chain.events[index + 1..];
            if rest.is_empty() {
                return;
            }
            let behind = self.table.after_all(chain.first, &chain.events[..=index]);
            let mut on_again = self.table.shortest(behind);
            way_back = on_again.events.len();
            on_again.events.extend_from_slice(rest);
            chain = on_again;
        }
    }

    /// Adds the finding of the event at `index` of `chain`, when its pair has none yet.
    async fn add_finding(&mut self, chain: &Chain<M::Start>, index: usize, wrong: String) {
        let state = self.table.after_all(chain.first, &chain.events[..index]);
        let event = chain.events[index];
        if !self.broken.insert((state, event)) {
            return;
        }
        let mut alone = self.table.shortest(state);
        let behind_the_way = alone.events.len();
        alone.events.push(event);
        let (way, before, wrong) = match self.send(&alone).await {
            Went::AnEventBroke { index, wrong } if index == behind_the_way => {
                (&alone, &alone.events[..index], wrong)
            }
            Went::AnEventBroke { .. } | Went::TheStartBroke { .. } | Went::AsTheTableSays => {
                let wrong = format!("{wrong}, only after a longer way");
                (chain, &chain.events[..index], wrong)
            }
        };
        let before: Vec<M::Event> = before
            .iter()
            .map(|event| self.table.events[event.0])
            .collect();
        self.report.findings.push(format!(
            "{:?} + {:?}: {wrong} (way: {:?} {before:?})",
            self.table.states[state.0], self.table.events[event.0], way.start
        ));
    }

    /// Sends the events of `chain` to a new subject, up to the first one that breaks.
    /// Then no open subject is left.
    async fn send(&self, chain: &Chain<M::Start>) -> Went {
        let mut sent = 0;
        let ran = AssertUnwindSafe(self.send_in_turn(chain, &mut sent))
            .catch_unwind()
            .await;
        let wrong = match ran {
            Ok(wrong) if wrong.is_empty() => return Went::AsTheTableSays,
            Ok(wrong) => wrong.join("; "),
            Err(panic) => format!("panic: {}", text_of_panic(panic.as_ref())),
        };
        self.machine.clear().await;
        match sent {
            0 => Went::TheStartBroke { wrong },
            sent => Went::AnEventBroke {
                index: sent - 1,
                wrong,
            },
        }
    }

    /// Starts a subject, sends the events of `chain` to it and settles it. `sent` counts
    /// the events. Gives one text for each thing that is not as the table says.
    async fn send_in_turn(&self, chain: &Chain<M::Start>, sent: &mut usize) -> Vec<String> {
        let machine = self.machine;
        let mut subject = machine.start(chain.start).await;
        let after = machine.state(&subject).await;
        if after.as_ref() != Ok(&self.table.states[chain.first.0]) {
            return vec![format!("leads to {after:?}")];
        }
        let mut at = chain.first;
        for &event in &chain.events {
            *sent += 1;
            let event_itself = self.table.events[event.0];
            let wanted = machine.table(self.table.states[at.0], event_itself);
            let answer = machine.send(&mut subject, event_itself).await;
            let after = machine.state(&subject).await;
            let mut wrong = Vec::new();
            if answer != wanted.answer {
                wrong.push(format!("answers {answer:?}, not {:?}", wanted.answer));
            }
            if after.as_ref() != Ok(&wanted.next) {
                wrong.push(format!("goes to {after:?}, not {:?}", wanted.next));
            }
            if !wrong.is_empty() {
                return wrong;
            }
            at = self.table.after(at, event);
        }
        machine.settle(subject).await
    }
}

/// The text of a panic of a production function.
fn text_of_panic(panic: &(dyn std::any::Any + Send)) -> String {
    match (panic.downcast_ref::<String>(), panic.downcast_ref::<&str>()) {
        (Some(text), _) => text.clone(),
        (None, Some(text)) => (*text).to_owned(),
        (None, None) => "with no text".to_owned(),
    }
}
