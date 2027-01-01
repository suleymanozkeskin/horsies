//! The sends of one item that wait for a connection of the main pool, and the groups in which
//! they go.
//!
//! A send of one item goes alone at once when the pool has room for it
//! ([`CorePool::has_room`]). Else it waits, and all sends that wait stand in one line here. One
//! runner waits in the line of the pool for them. When it gets a connection, it takes the sends
//! that wait longest and sends them in one statement and one commit
//! ([`crate::broker::send_in_one_statement::group`]). Each call gets the answer of its own send.
//!
//! - **No send waits for others.** No timer collects sends: a group holds the sends that already
//!   waited when the connection came.
//! - **A send that waited with no other goes alone**, on the connection that the runner got, so it
//!   does not wait a second time. The statement for one item costs the server less than the one
//!   for a list.
//! - **One runner waits at a time.** It stays while sends wait. When every call has gone, it ends
//!   with the next connection, or with its wait for one; no close of the handle waits for it.
//!   Groups on several connections run beside each other: when sends are left after a group, the
//!   group runs in a task of its own and the runner waits for the next connection.
//! - **The runner is a task of its own.** A call that is dropped takes nobody with it. Its own
//!   send leaves the line with it, when no group took it yet.
//! - **A refused send stops no other send.** A group leaves it out and writes the others. Its
//!   call hears that nothing is written, as it hears alone. When a group writes no send, each one
//!   goes alone. When its reply is lost, each call hears that its send may be written.
//! - **A panic of a group reaches the calls of that group only.** It is logged, and each of these
//!   calls hears that its send may be written. The sends that still wait go on.
//! - **A call waits as long as alone:** up to the checkout wait of the pool, then it leaves the
//!   line. When a group has its send, it waits for the answer up to its own deadline, and then
//!   hears that its send may be written. A send that goes alone after a group has only the rest
//!   of that wait and of that deadline ([`TimeOfACall`]).
//!
//! Only a send of one item with no key and no run limit, that an app makes itself, goes in a
//! group. A pool for a transaction pooler makes no groups: the doorbells of a group need a second
//! statement on the same session.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    NoticeDrain, SendItemOutcome, SendMode, SendTaskBatchAnswer, SendTaskError, SendTaskLineage,
};
use crate::broker::error::BrokerError;
use crate::broker::pools::{OpenPools, WriteInFlight};
use crate::broker::send_in_one_statement::group::{
    no_answer_in_time, no_answer_of_the_group, no_connection, send_group, EndOfMember, GroupEnd,
    GroupMember, GROUP_BYTES_MAXIMUM, GROUP_SENDS_MAXIMUM,
};
use crate::broker::send_in_one_statement::{
    send_in_one_statement_on, ConnectionOfSend, NotWritten, OneStatementRequest, OneStatementSend,
    StatementForm,
};
use crate::history::enqueue::PreparedTaskSend;
use perennial_core_db::db::send_defaults_cache::TaskSendDefaults;
use perennial_core_db::db::{
    CheckoutClass, CheckoutFailure, CorePool, PooledConnection, StatementFailure,
    StatementProtocol, WorkDeadline,
};
use perennial_core_db::process_runtime::spawn_on_process_runtime;
use perennial_core_model::caught_future::{caught, Panicked};

/// The first copy of a send of one item, which may go with other sends.
#[derive(Clone, Copy)]
pub struct SendOfOneItem<'a> {
    pub item: &'a Arc<PreparedTaskSend>,
    /// The remembered defaults that the item was made with; `None` for an item whose maker
    /// gave every fact itself.
    pub made_with: Option<&'a TaskSendDefaults>,
    pub lineage: Option<SendTaskLineage>,
}

impl<'a> SendOfOneItem<'a> {
    /// This send as the request of its own statement. Pure.
    pub(crate) fn request(&self) -> OneStatementRequest<'a> {
        OneStatementRequest {
            items: std::slice::from_ref(self.item.as_ref()),
            made_with: self.made_with,
            lineage: self.lineage,
            mode: SendMode::Fresh,
            form: StatementForm::ByCount,
        }
    }
}

/// Why a send of one item has no answer.
#[derive(Debug, thiserror::Error)]
pub enum SendOfOneItemError {
    /// The failure of the send, as it has it alone.
    #[error(transparent)]
    Send(#[from] SendTaskError),
    /// The reply of the group of the send was lost: the send may be written. Every call of the
    /// group has this failure.
    #[error(transparent)]
    GroupReplyLost(Arc<StatementFailure>),
}

/// The time of a call, from its start.
#[derive(Debug, Clone, Copy)]
struct TimeOfACall {
    started: Instant,
    /// The longest wait for a connection: in the line, and alone after a group, together.
    longest_wait: Duration,
    /// The end of all its work, its waits included.
    deadline: WorkDeadline,
}

impl TimeOfACall {
    /// The time of a call on `pool` that starts now and whose work has `deadline`. Reads the
    /// monotonic clock.
    fn from_now(pool: &CorePool, deadline: WorkDeadline) -> Self {
        Self {
            started: Instant::now(),
            longest_wait: pool.checkout_wait_bound().min(deadline.bound()),
            deadline,
        }
    }

    /// The rest of its wait for a connection. Reads the monotonic clock.
    fn wait_left(&self) -> Duration {
        self.longest_wait.saturating_sub(self.started.elapsed())
    }
}

/// The answer that a call gets from the line.
enum GroupAnswer {
    Sent(SendItemOutcome),
    /// The group wrote the send, and its row does not decode.
    Unreadable(BrokerError),
    /// The group left the send out, because a rule refuses it. No copy of it can write later.
    LeftOut,
    /// No group wrote the send or refused it, and no copy of it can write later.
    GoesAlone,
    /// The send waited with no other: its call sends it alone on this connection.
    AloneOn(Box<PooledConnection>),
    ReplyLost(Arc<StatementFailure>),
    /// No connection came within the longest wait of the call. The send left the line.
    NoConnection,
}

/// The place of a send in the line. A send that joined later has a larger one, and no two sends
/// of a line have the same one, so a call that leaves late takes no other send out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Ticket(u64);

/// One send in the line.
struct WaitingSend {
    member: GroupMember,
    /// The call waits at the other end ([`PlaceInTheLine`]).
    call: oneshot::Sender<GroupAnswer>,
    log: StatementLog,
    /// The deadline of the call, its wait included.
    deadline: WorkDeadline,
}

/// Whether a runner waits for a connection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Runner {
    #[default]
    None,
    Waits,
}

/// The sends that wait, the longest wait first. One call has one send in it at most, and a call
/// that goes away takes its send out, so the calls in flight bound it.
#[derive(Default)]
struct Line {
    sends: BTreeMap<Ticket, WaitingSend>,
    runner: Runner,
    next_ticket: u64,
}

/// The sends that wait for a connection of the main pool of one handle.
#[derive(Default)]
pub struct WaitingSends {
    line: Mutex<Line>,
    /// A test makes the next group panic after its statement.
    #[cfg(any(test, feature = "test-support"))]
    panic_in_the_next_group: std::sync::atomic::AtomicBool,
}

/// Whether a send that joined the line must start a runner.
enum RunnerIs {
    Waiting,
    /// The caller starts it now: the line counts it as waiting.
    Wanted,
}

/// Where the send of a call was when the call left the line.
enum SendWas {
    /// In the line. It is out of it now, and no runner takes it.
    InTheLine,
    /// A runner had taken it: the answer comes from there.
    Taken,
}

/// The place of a call in the line. A call that goes away drops it, and then the line keeps
/// nothing of its send.
///
/// The send leaves the line before `answer` closes, so each send that a runner finds there has
/// a call that waits, and the runner does not ask. One race stays: a call can go away after a
/// runner took its send. Then a group can still write it, as a statement of its own can when its
/// call goes away.
struct PlaceInTheLine<'a> {
    waiting: &'a WaitingSends,
    ticket: Ticket,
    answer: oneshot::Receiver<GroupAnswer>,
}

impl PlaceInTheLine<'_> {
    /// Takes the send out of the line.
    fn leave(&self) -> SendWas {
        self.waiting.leave(self.ticket)
    }
}

impl Drop for PlaceInTheLine<'_> {
    fn drop(&mut self) {
        let _was = self.leave();
    }
}

/// Sends that go together, with the calls that wait for them in the same order.
struct Group {
    members: Vec<GroupMember>,
    calls: Vec<oneshot::Sender<GroupAnswer>>,
    log: StatementLog,
    /// The latest deadline of the sends. Each call stops at its own.
    deadline: WorkDeadline,
}

impl Group {
    /// A group of `first` and of `second`, which joined the line after it.
    fn of(first: WaitingSend, second: WaitingSend) -> Self {
        Self {
            members: vec![first.member, second.member],
            calls: vec![first.call, second.call],
            log: first.log,
            deadline: first.deadline.later_of(second.deadline),
        }
    }

    /// Adds `next`, which joined the line after the others.
    fn add(&mut self, next: WaitingSend) {
        self.members.push(next.member);
        self.calls.push(next.call);
        self.deadline = self.deadline.later_of(next.deadline);
    }
}

/// The sends that a runner takes for one connection.
enum NextSends {
    /// One send that waited with no other: its call sends it alone.
    One(oneshot::Sender<GroupAnswer>),
    /// Two sends or more.
    Together(Group),
}

/// What a runner with a connection takes from the line.
enum Taken {
    /// Every call has gone: the runner ends.
    Nothing,
    /// The last sends: the runner ends after them.
    Last(NextSends),
    /// More sends wait after these: the runner stays.
    MoreWait(NextSends),
}

impl WaitingSends {
    /// A poisoned lock means a panic while it was held, which already crashed its thread
    /// loudly; every critical section leaves the line whole, so it is used as it is.
    fn lock(&self) -> MutexGuard<'_, Line> {
        self.line.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts `member` at the end of the line.
    fn join(
        &self,
        member: GroupMember,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> (PlaceInTheLine<'_>, RunnerIs) {
        let (call, answer) = oneshot::channel();
        let send = WaitingSend {
            member,
            call,
            log,
            deadline,
        };
        let mut line = self.lock();
        let ticket = Ticket(line.next_ticket);
        line.next_ticket += 1;
        let _none_before = line.sends.insert(ticket, send);
        let runner = match std::mem::replace(&mut line.runner, Runner::Waits) {
            Runner::None => RunnerIs::Wanted,
            Runner::Waits => RunnerIs::Waiting,
        };
        let place = PlaceInTheLine {
            waiting: self,
            ticket,
            answer,
        };
        (place, runner)
    }

    /// Takes the send of `ticket` out of the line.
    fn leave(&self, ticket: Ticket) -> SendWas {
        let send = self.lock().sends.remove(&ticket);
        match send {
            Some(_out_of_the_line) => SendWas::InTheLine,
            None => SendWas::Taken,
        }
    }

    /// The sends that go next, for a runner that has a connection.
    fn take(&self) -> Taken {
        let mut line = self.lock();
        let next = line.next_sends();
        let more_wait = !line.sends.is_empty();
        match (next, more_wait) {
            (Some(next), true) => Taken::MoreWait(next),
            (Some(next), false) => {
                line.runner = Runner::None;
                Taken::Last(next)
            }
            (None, _) => {
                line.runner = Runner::None;
                Taken::Nothing
            }
        }
    }

    /// Whether a runner that got no connection goes on: it ends when no send waits.
    fn runner_goes_on(&self) -> bool {
        let mut line = self.lock();
        let goes_on = !line.sends.is_empty();
        if !goes_on {
            line.runner = Runner::None;
        }
        goes_on
    }

    /// Makes the next group panic after its statement.
    #[cfg(test)]
    fn make_the_next_group_panic(&self) {
        self.panic_in_the_next_group
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(any(test, feature = "test-support"))]
    fn panic_if_a_test_asks(&self) {
        let asked = self
            .panic_in_the_next_group
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        if asked {
            std::panic::resume_unwind(Box::new("the group was made to panic by a test"));
        }
    }

    /// Ends the runner and gives every send of the line back to its call, which sends it alone.
    fn send_everyone_alone(&self) {
        let sends = {
            let mut line = self.lock();
            line.runner = Runner::None;
            std::mem::take(&mut line.sends)
        };
        for send in sends.into_values() {
            tell(send.call, GroupAnswer::GoesAlone);
        }
    }
}

impl Line {
    /// Takes the send that waits longest, and those behind it up to the bounds of a group.
    /// `None` when no send waits.
    fn next_sends(&mut self) -> Option<NextSends> {
        let first = self.next_within(u64::MAX)?;
        let mut bytes_left = GROUP_BYTES_MAXIMUM.saturating_sub(first.member.stored_bytes());
        let Some(second) = self.next_within(bytes_left) else {
            return Some(NextSends::One(first.call));
        };
        bytes_left -= second.member.stored_bytes();
        let mut group = Group::of(first, second);
        while group.members.len() < GROUP_SENDS_MAXIMUM {
            let Some(next) = self.next_within(bytes_left) else {
                break;
            };
            bytes_left -= next.member.stored_bytes();
            group.add(next);
        }
        Some(NextSends::Together(group))
    }

    /// Takes the send that waits longest, when it has at most `bytes` stored bytes.
    fn next_within(&mut self, bytes: u64) -> Option<WaitingSend> {
        let longest = self.sends.first_entry()?;
        match longest.get().member.stored_bytes() <= bytes {
            true => Some(longest.remove()),
            false => None,
        }
    }
}

/// Gives `answer` to `call`. A call that has gone does not hear it: its send stays as it is, and
/// a connection in the answer goes back to its pool.
fn tell(call: oneshot::Sender<GroupAnswer>, answer: GroupAnswer) {
    let _gone = call.send(answer);
}

/// How a send of one item goes.
enum Way {
    Alone,
    /// It waits in the line and goes with others.
    InTheLine(GroupMember),
}

/// The way of `send` on `pool`: in the line only when it would wait for a connection anyway.
fn way_of(pool: &CorePool, send: &SendOfOneItem<'_>) -> Way {
    match pool.protocol() {
        StatementProtocol::UnnamedOnly => return Way::Alone,
        StatementProtocol::PreparedPerConnection => {}
    }
    if pool.has_room(CheckoutClass::Batch) {
        return Way::Alone;
    }
    match GroupMember::of(pool, send) {
        Ok(member) => Way::InTheLine(member),
        Err(why) => {
            tracing::debug!(?why, "a send waits for a connection alone");
            Way::Alone
        }
    }
}

/// Sends the item of `send` in one statement in autocommit, or writes no task run: alone, or
/// with other sends when it would wait for a connection (the module text).
///
/// Errors: [`SendOfOneItemError`]. A checkout that found no connection in time wrote nothing.
pub async fn send_one_item(
    pools: &Arc<OpenPools>,
    log: StatementLog,
    send: SendOfOneItem<'_>,
) -> Result<OneStatementSend, SendOfOneItemError> {
    let pool = pools.main();
    let time = TimeOfACall::from_now(pool, pool.caller_work_deadline());
    let connection = match way_of(pool, &send) {
        Way::Alone => ConnectionOfSend::FromPool(pool),
        Way::InTheLine(member) => match wait_in_the_line(pools, log, member, time).await {
            GroupAnswer::Sent(outcome) => {
                let items = vec![outcome];
                return Ok(OneStatementSend::Sent(SendTaskBatchAnswer { items }));
            }
            GroupAnswer::LeftOut => {
                return Ok(OneStatementSend::NotWritten(NotWritten::AtTheServer))
            }
            GroupAnswer::GoesAlone => {
                let connection = connection_after_a_group(pool, time).await?;
                ConnectionOfSend::Held(Box::new(connection))
            }
            GroupAnswer::AloneOn(connection) => ConnectionOfSend::Held(connection),
            GroupAnswer::Unreadable(error) => return Err(SendTaskError::Broker(error).into()),
            GroupAnswer::ReplyLost(failure) => {
                return Err(SendOfOneItemError::GroupReplyLost(failure))
            }
            GroupAnswer::NoConnection => return Err(not_in_time(pool, time).into()),
        },
    };
    let (drain, way) = (NoticeDrain::Pump(pools), (connection, time.deadline));
    Ok(send_in_one_statement_on(pool, log, drain, send.request(), way).await?)
}

/// The failure of a call that started at the start of `time` and got no connection in its time.
/// Nothing was sent. Reads the monotonic clock.
fn not_in_time(pool: &CorePool, time: TimeOfACall) -> SendTaskError {
    let failure = no_connection(CheckoutFailure::TimedOut {
        role: pool.role(),
        waited: time.started.elapsed(),
    });
    SendTaskError::Broker(BrokerError::Statement(failure))
}

/// Checks out a connection of `pool` for a send that goes alone after its group, within the rest
/// of the wait of its call.
///
/// Errors: the failed checkout. A wait that took too long is told with the whole time of the call,
/// not with its last part. Nothing was sent.
async fn connection_after_a_group(
    pool: &CorePool,
    time: TimeOfACall,
) -> Result<PooledConnection, SendTaskError> {
    let checkout = pool.checkout_within(CheckoutClass::Batch, time.wait_left());
    match checkout.await {
        Ok(connection) => Ok(connection),
        Err(CheckoutFailure::TimedOut { .. }) => Err(not_in_time(pool, time)),
        Err(failure) => Err(SendTaskError::Broker(BrokerError::Statement(
            no_connection(failure),
        ))),
    }
}

/// Waits in the line with `member` until a runner answers, or until no connection came within
/// the longest wait of `time`. Dropped before its end, it takes its send out of the line
/// ([`PlaceInTheLine`]).
async fn wait_in_the_line(
    pools: &Arc<OpenPools>,
    log: StatementLog,
    member: GroupMember,
    time: TimeOfACall,
) -> GroupAnswer {
    let deadline = time.deadline;
    let (mut place, runner) = pools.waiting_sends().join(member, log, deadline);
    match runner {
        RunnerIs::Wanted => start_runner(pools),
        RunnerIs::Waiting => {}
    }
    let answered = match tokio::time::timeout(time.wait_left(), &mut place.answer).await {
        Ok(answered) => answered,
        Err(_elapsed) => match place.leave() {
            SendWas::InTheLine => return GroupAnswer::NoConnection,
            SendWas::Taken => {
                let left = deadline.left().unwrap_or_default();
                match tokio::time::timeout(left, &mut place.answer).await {
                    Ok(answered) => answered,
                    Err(_elapsed) => {
                        let failure = no_answer_in_time(deadline.bound());
                        return GroupAnswer::ReplyLost(Arc::new(failure));
                    }
                }
            }
        },
    };
    answered.unwrap_or_else(|_the_group_panicked| {
        GroupAnswer::ReplyLost(Arc::new(no_answer_of_the_group()))
    })
}

/// Starts the runner of the line of `pools`. The line counts it as waiting already.
fn start_runner(pools: &Arc<OpenPools>) {
    match spawn_on_process_runtime(run_caught(Arc::clone(pools))) {
        Ok(_detached) => {}
        Err(refusal) => {
            tracing::warn!(
                error = %refusal,
                "the task that sends waiting sends together did not start: {refusal}; each of \
                 them goes alone",
            );
            pools.waiting_sends().send_everyone_alone();
        }
    }
}

/// [`run`] and the last group that it gives, with the panic of each caught. After a panic of the
/// runner the line goes on without it.
async fn run_caught(pools: Arc<OpenPools>) {
    match caught(run(Arc::clone(&pools))).await {
        Ok(None) => {}
        // The line has no runner from here on, so another one can have started. The sends that
        // wait are not of this group, and its panic must not touch them.
        Ok(Some(last)) => send_caught(pools, last).await,
        Err(Panicked(text)) => {
            tracing::error!(
                cause = %text,
                "the task that waits for a connection for waiting sends panicked ({text}); each \
                 send that waits goes alone",
            );
            pools.waiting_sends().send_everyone_alone();
        }
    }
}

/// A group with the connection on which it goes.
struct GroupOnConnection {
    group: Group,
    connection: PooledConnection,
    /// A close of the handle waits until this is dropped.
    write: WriteInFlight,
}

/// Waits for a connection for the sends of the line and gives it to the next ones, until no send
/// waits. Each wait ends with a connection, or with the checkout wait of the pool, and by then
/// every call that waited as long has left the line.
///
/// Gives the last group of the line, which the caller sends, when the last sends go together. The
/// line has no runner then.
async fn run(pools: Arc<OpenPools>) -> Option<GroupOnConnection> {
    loop {
        let pool = pools.main();
        let deadline = pool.caller_work_deadline();
        let connection = match pool.checkout_before(CheckoutClass::Batch, deadline).await {
            Ok(connection) => connection,
            Err(CheckoutFailure::TimedOut { .. }) => match pools.waiting_sends().runner_goes_on() {
                true => continue,
                false => return None,
            },
            Err(failure) => {
                tracing::debug!(error = %failure, "no connection for waiting sends: {failure}");
                pools.waiting_sends().send_everyone_alone();
                return None;
            }
        };
        // A close of the handle waits for each call, and from here on for the group too: its
        // calls can go away while its statement runs.
        let write = pools.write_for_a_call();
        match pools.waiting_sends().take() {
            Taken::Nothing => return None,
            Taken::Last(NextSends::One(call)) => {
                hand_over(connection, call);
                return None;
            }
            Taken::Last(NextSends::Together(group)) => {
                return Some(GroupOnConnection {
                    group,
                    connection,
                    write,
                })
            }
            Taken::MoreWait(NextSends::One(call)) => hand_over(connection, call),
            Taken::MoreWait(NextSends::Together(group)) => {
                let on = GroupOnConnection {
                    group,
                    connection,
                    write,
                };
                let _detached = tokio::spawn(send_caught(Arc::clone(&pools), on));
            }
        }
    }
}

/// Gives `connection` to `call`, whose send waited with no other. The call sends it at once, and
/// no other user of the pool comes between.
fn hand_over(connection: PooledConnection, call: oneshot::Sender<GroupAnswer>) {
    tell(call, GroupAnswer::AloneOn(Box::new(connection)));
}

/// [`send_and_tell`], with its panic caught and logged. The calls of the group, and no other
/// ones, get no answer then, and each hears that its send may be written ([`wait_in_the_line`]).
async fn send_caught(pools: Arc<OpenPools>, on: GroupOnConnection) {
    let sends = on.group.members.len();
    if let Err(Panicked(text)) = caught(send_and_tell(&pools, on)).await {
        tracing::error!(
            cause = %text,
            sends,
            "the task that sends a group of waiting sends panicked ({text}); each of its calls \
             hears that its send may be written",
        );
    }
}

/// Sends a group on its connection and tells each call of it. The connection is back in its pool
/// before the first call hears its answer, so the next send of that call finds it.
async fn send_and_tell(pools: &OpenPools, on: GroupOnConnection) {
    let GroupOnConnection {
        group,
        mut connection,
        write: _until_each_call_knows,
    } = on;
    let Group {
        members,
        calls,
        log,
        deadline,
    } = group;
    let end = send_group(&mut connection, log, &members, deadline).await;
    #[cfg(any(test, feature = "test-support"))]
    pools.waiting_sends().panic_if_a_test_asks();
    drop(connection);
    match end {
        GroupEnd::Written(ends) => {
            pools.notices().note_write_elsewhere();
            for (call, end) in calls.into_iter().zip(ends) {
                let answer = match end {
                    EndOfMember::Written(outcome) => GroupAnswer::Sent(outcome),
                    EndOfMember::Unreadable(error) => GroupAnswer::Unreadable(error),
                    EndOfMember::LeftOut => GroupAnswer::LeftOut,
                };
                tell(call, answer);
            }
        }
        GroupEnd::NotWritten => {
            for call in calls {
                tell(call, GroupAnswer::GoesAlone);
            }
        }
        GroupEnd::ReplyLost(failure) => {
            let failure = Arc::new(failure);
            for call in calls {
                tell(call, GroupAnswer::ReplyLost(Arc::clone(&failure)));
            }
        }
    }
}

#[cfg(test)]
mod tests;
