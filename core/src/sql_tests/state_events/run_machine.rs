//! The walk over the durable function runs, as a machine.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;

use super::run_starts::{RunStart, RunWalk};
use super::run_table::{run_table, Row, RunAnswer, RunEvent, RunState};
use super::run_world::{LimitOfTheWalk, RunSubject, RunWorld, WalkWorkflow};
use super::walk::Machine;

pub(super) struct RunMachine {
    world: RunWorld,
    walk: RunWalk,
}

impl RunMachine {
    pub(super) async fn new(walk: RunWalk) -> Self {
        let world = RunWorld::new(LimitOfTheWalk::NoLimit).await;
        Self { world, walk }
    }

    pub(super) async fn teardown(self) {
        self.world.teardown().await;
    }

    async fn start_run(&self, start: RunStart) -> RunSubject {
        self.world.reset_the_clock().await;
        self.world.start_run(WalkWorkflow::Function, start).await
    }
}

impl Machine for RunMachine {
    type Start = RunStart;
    type State = RunState;
    type Event = RunEvent;
    type Answer = RunAnswer;
    type Subject = RunSubject;

    fn starts(&self) -> Vec<(RunStart, RunState)> {
        self.walk.starts()
    }

    fn events(&self) -> Vec<RunEvent> {
        self.walk.events()
    }

    fn table(&self, state: RunState, event: RunEvent) -> Row {
        run_table(state, event)
    }

    fn start(&self, start: RunStart) -> BoxFuture<'_, RunSubject> {
        Box::pin(self.start_run(start))
    }

    fn send<'a>(
        &'a self,
        subject: &'a mut RunSubject,
        event: RunEvent,
    ) -> BoxFuture<'a, RunAnswer> {
        Box::pin(self.world.send_event(subject, event))
    }

    fn state<'a>(&'a self, subject: &'a RunSubject) -> BoxFuture<'a, Result<RunState, String>> {
        Box::pin(self.world.read_state(subject.run))
    }

    fn settle(&self, subject: RunSubject) -> BoxFuture<'_, Vec<String>> {
        Box::pin(self.world.settle_run(subject))
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.world.delete_open_work())
    }
}
