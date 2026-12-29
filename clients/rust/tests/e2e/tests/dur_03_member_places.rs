//! Scenario DUR-03, the places of a per-creating-run limit: a free place goes to the member that has waited longest, and
//! an admission wakes nobody: only the end of a member wakes the creating run, once, whether it admits another member or
//! not.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{Client, LimitSetMaxOpenOutcome, RunEndKind, WorkflowRef};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::describe_run;
use perennial_e2e::invariants::{self, BodyKey, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{wait_completed, wake_up_ends};
use perennial_e2e::programs::member_places::{
    self as program, AllEnded, LIMIT_NAME, MEMBERS, PLACES, member_gate,
};
use perennial_e2e::sch_helpers::pass_database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

/// The raised bound: two members begin with no end of another member.
const MORE_PLACES: u32 = PLACES + 2;

/// The members that end while others wait: not in the order of their numbers, so the member that ends does not name the
/// member that begins.
const ENDS: [u32; 3] = [2, 1, 5];

/// The members that end when no other waits, before the last one.
const LAST_ENDS: [u32; 4] = [3, 4, 6, 7];

/// How long the count of wake-ups must stand. While a member waits for a place, a wake-up begins 0.03 to 0.06 s after
/// the end that starts it, and it is 0.06 s long (Python client, 16 cores, three test processes at once).
const ONE_MORE_WAKE_UP_WITHIN: chrono::Duration = chrono::Duration::seconds(2);

/// The numbers of the members whose bodies began, in the order of their starts, once `count` of them began.
async fn wait_begun(url: &str, count: u32) -> Vec<u32> {
    let read = async || {
        let begun: Vec<u32> = invariants::ledger_starts(url, Some("member"))
            .await
            .iter()
            .map(|start| {
                start
                    .key
                    .parse()
                    .expect("the key of a member is its number")
            })
            .collect();
        (begun.len() >= count as usize).then_some(begun)
    };
    wait_until(read, STEP_BOUND, &format!("{count} members begun")).await
}

/// The number of ended wake-ups of `run`: it reaches `count`, and then stands for `ONE_MORE_WAKE_UP_WITHIN`.
async fn wake_ups_after<W: WorkflowRef>(app: &Client, run: &W, count: usize, what: &str) -> usize {
    wait_until(
        async || (wake_up_ends(app, run).await.len() >= count).then_some(()),
        STEP_BOUND,
        &format!("{count} ended wake-ups after {what}"),
    )
    .await;
    let _passed = pass_database_time(app, ONE_MORE_WAKE_UP_WITHIN, what).await;
    wake_up_ends(app, run).await.len()
}

async fn end_member(url: &str, number: u32) {
    ledger::open_gate(url, &member_gate(number))
        .await
        .expect("the gate opens");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_03_a_free_place_goes_to_the_longest_waiting_member_and_an_admission_wakes_nobody() {
    let mut scenario = Scenario::start(WORKER, "dur03_member_places")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::MemberPlaces, Mode::Isolated),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let run = mix::start_run(&app, || program::start_members_call(MEMBERS)).await;
    let first: BTreeSet<u32> = wait_begun(&url, PLACES).await.into_iter().collect();
    assert_eq!(first, BTreeSet::from([1, 2, 3]));
    assert_eq!(
        wake_ups_after(&app, &run, 1, "the start of the members").await,
        1
    );

    // Two more places: the two members that have waited longest begin, and no member ended.
    let raised = app
        .limits()
        .set_max_open(LIMIT_NAME, MORE_PLACES, "scenario")
        .await;
    assert!(
        matches!(raised, LimitSetMaxOpenOutcome::MaxOpenChanged(_)),
        "{raised:?}"
    );
    let admitted: BTreeSet<u32> = wait_begun(&url, MORE_PLACES)
        .await
        .into_iter()
        .skip(PLACES as usize)
        .collect();
    // guarantee: D17p
    assert_eq!(
        admitted,
        BTreeSet::from([4, 5]),
        "the members {admitted:?} got the two new places, 4 and 5 had waited longest"
    );
    let wake_ups = wake_ups_after(&app, &run, 1, "the admission of two members").await;
    // guarantee: D17p
    assert_eq!(
        wake_ups,
        1,
        "the admission of two members made {} wake-ups of the creating run",
        wake_ups - 1
    );

    // Each end gives its place to the member that has waited longest, and wakes the run once.
    let mut wanted_wake_ups = 1;
    for (longest_waiting, ending) in (MORE_PLACES + 1..).zip(ENDS) {
        end_member(&url, ending).await;
        let begun = wait_begun(&url, longest_waiting).await;
        let after_the_ends: Vec<u32> = begun.into_iter().skip(MORE_PLACES as usize).collect();
        let in_order: Vec<u32> = (MORE_PLACES + 1..=longest_waiting).collect();
        // guarantee: D17p
        assert_eq!(
            after_the_ends, in_order,
            "the end of member {ending} admitted {after_the_ends:?}, member {longest_waiting} had waited longest"
        );
        wanted_wake_ups += 1;
        let what = format!("the end of member {ending}");
        let wake_ups = wake_ups_after(&app, &run, wanted_wake_ups, &what).await;
        // guarantee: D17p
        assert_eq!(
            wake_ups, wanted_wake_ups,
            "an end that admits a member made more than one wake-up"
        );
    }
    for ending in LAST_ENDS {
        end_member(&url, ending).await;
        wanted_wake_ups += 1;
        let what = format!("the end of member {ending}");
        let wake_ups = wake_ups_after(&app, &run, wanted_wake_ups, &what).await;
        assert_eq!(
            wake_ups, wanted_wake_ups,
            "an end that admits no member made more than one wake-up"
        );
    }

    end_member(&url, MEMBERS).await;
    let all_ended = AllEnded {
        numbers: (1..=MEMBERS).collect(),
    };
    let end = wait_completed(&app, &run, STEP_BOUND).await;
    assert_eq!(end, all_ended, "{}", describe_run(&app, &run).await);
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&all_ended),
    )
    .await;
    let keys: Vec<String> = (1..=MEMBERS).map(|number| number.to_string()).collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(&url, &effect_set(&[("member", &key_refs)])).await;
    let starts: BTreeMap<BodyKey, usize> = keys
        .iter()
        .map(|key| (body_key("member", key), 1))
        .collect();
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
