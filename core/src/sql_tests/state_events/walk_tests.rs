//! The walk itself, on a machine in memory: a door with a lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;

use super::walk::{walk, Gives, Machine, Share, WalkReport};

const THE_WHOLE_WALK: Share = Share { index: 0, of: 1 };

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DoorState {
    Open,
    Closed,
    Locked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DoorEvent {
    Opens,
    Closes,
    KeyTurns,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DoorAnswer {
    Moves,
    DoesNotMove,
}

/// The one start: the door is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Fitted;

/// What the doors of a test do wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Defect {
    Nothing,
    /// The key does not open the lock.
    StaysLocked,
    /// The key breaks when it turns for the third time.
    BreaksItsKey,
    /// A door that was locked leaves its key behind.
    LeavesItsKey,
}

struct Doors {
    defect: Defect,
}

struct Door {
    state: DoorState,
    key_turns: usize,
    was_locked: bool,
}

const fn door_table(state: DoorState, event: DoorEvent) -> Gives<DoorState, DoorAnswer> {
    let next = match (state, event) {
        (DoorState::Open, DoorEvent::Closes) | (DoorState::Locked, DoorEvent::KeyTurns) => {
            DoorState::Closed
        }
        (DoorState::Closed, DoorEvent::Opens) => DoorState::Open,
        (DoorState::Closed, DoorEvent::KeyTurns) => DoorState::Locked,
        (DoorState::Open, DoorEvent::Opens | DoorEvent::KeyTurns)
        | (DoorState::Closed, DoorEvent::Closes)
        | (DoorState::Locked, DoorEvent::Opens | DoorEvent::Closes) => {
            return Gives {
                answer: DoorAnswer::DoesNotMove,
                next: state,
            }
        }
    };
    Gives {
        answer: DoorAnswer::Moves,
        next,
    }
}

impl Doors {
    fn send_to(&self, door: &mut Door, event: DoorEvent) -> DoorAnswer {
        let sound = door_table(door.state, event);
        match (self.defect, door.state, event) {
            (Defect::StaysLocked, DoorState::Locked, DoorEvent::KeyTurns) => {
                return DoorAnswer::DoesNotMove
            }
            (Defect::BreaksItsKey, _, DoorEvent::KeyTurns) => {
                door.key_turns += 1;
                assert!(door.key_turns < 3, "the key breaks");
            }
            (
                Defect::Nothing | Defect::StaysLocked | Defect::BreaksItsKey | Defect::LeavesItsKey,
                _,
                _,
            ) => {}
        }
        door.state = sound.next;
        door.was_locked |= sound.next == DoorState::Locked;
        sound.answer
    }

    fn settle_door(&self, door: &Door) -> Vec<String> {
        match (self.defect, door.was_locked) {
            (Defect::LeavesItsKey, true) => vec!["the door leaves its key".to_owned()],
            (
                Defect::Nothing | Defect::StaysLocked | Defect::BreaksItsKey | Defect::LeavesItsKey,
                _,
            ) => Vec::new(),
        }
    }
}

impl Machine for Doors {
    type Start = Fitted;
    type State = DoorState;
    type Event = DoorEvent;
    type Answer = DoorAnswer;
    type Subject = Door;

    fn starts(&self) -> Vec<(Fitted, DoorState)> {
        vec![(Fitted, DoorState::Open)]
    }

    fn events(&self) -> Vec<DoorEvent> {
        vec![DoorEvent::Opens, DoorEvent::Closes, DoorEvent::KeyTurns]
    }

    fn table(&self, state: DoorState, event: DoorEvent) -> Gives<DoorState, DoorAnswer> {
        door_table(state, event)
    }

    fn start(&self, _start: Fitted) -> BoxFuture<'_, Door> {
        Box::pin(async {
            Door {
                state: DoorState::Open,
                key_turns: 0,
                was_locked: false,
            }
        })
    }

    fn send<'a>(&'a self, door: &'a mut Door, event: DoorEvent) -> BoxFuture<'a, DoorAnswer> {
        Box::pin(async move { self.send_to(door, event) })
    }

    fn state<'a>(&'a self, door: &'a Door) -> BoxFuture<'a, Result<DoorState, String>> {
        Box::pin(async move { Ok(door.state) })
    }

    fn settle(&self, door: Door) -> BoxFuture<'_, Vec<String>> {
        Box::pin(async move { self.settle_door(&door) })
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

async fn walk_over(defect: Defect) -> WalkReport {
    walk(&Doors { defect }, THE_WHOLE_WALK).await
}

#[tokio::test]
async fn a_walk_has_every_pair_of_a_sound_machine_and_no_finding() {
    let report = walk_over(Defect::Nothing).await;
    assert_eq!(report.pairs, 9);
    assert_eq!(report.findings, Vec::<String>::new());
    let mut pairs_of_shares = 0;
    for index in 0..3 {
        let share = Share { index, of: 3 };
        pairs_of_shares += walk(
            &Doors {
                defect: Defect::Nothing,
            },
            share,
        )
        .await
        .pairs;
    }
    assert_eq!(pairs_of_shares, 9);
}

#[tokio::test]
async fn a_pair_that_breaks_is_one_finding_with_a_shortest_way_to_it() {
    let report = walk_over(Defect::StaysLocked).await;
    assert_eq!(
        report.findings,
        [
            "Locked + KeyTurns: answers DoesNotMove, not Moves; goes to Ok(Locked), not Closed \
             (way: Fitted [Closes, KeyTurns])"
        ]
    );
    assert_eq!(report.not_sent, 0);
}

#[tokio::test]
async fn a_pair_that_breaks_only_after_a_longer_way_names_that_way() {
    let report = walk_over(Defect::BreaksItsKey).await;
    let [finding] = report.findings.as_slice() else {
        panic!("{:?}", report.findings);
    };
    let what = "Locked + KeyTurns: panic: the key breaks, only after a longer way (way: Fitted [";
    assert!(finding.starts_with(what), "{finding}");
    let turns_before = finding[what.len()..].matches("KeyTurns").count();
    assert_eq!(turns_before, 2, "{finding}");
}

#[tokio::test]
async fn what_a_subject_leaves_behind_is_a_finding_of_its_last_pair() {
    let report = walk_over(Defect::LeavesItsKey).await;
    assert!(!report.findings.is_empty());
    for finding in &report.findings {
        assert!(finding.contains(": the door leaves its key"), "{finding}");
    }
}
