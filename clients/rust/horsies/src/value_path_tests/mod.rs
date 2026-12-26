//! The path of a value through this client: from the value that a body returns or a call takes to the bytes that the core
//! gets, and from the bytes of the core back to the value.
//!
//! `the_costs_of_the_value_path` is a measure, not a check: it prints the time, the allocations and the peak memory of
//! each step for values of four sizes.

use std::hint::black_box;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::json_values::{json_bytes_of, value_of_json};
use crate::reasons::CallName;

mod allocations;
mod corpus;

use allocations::{HeapUse, measured};

const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;

/// The rounds of a step stop after this time. Engine tuning of the measure: more rounds make the median steadier.
const TIME_OF_A_STEP: Duration = Duration::from_millis(700);
const LEAST_ROUNDS: usize = 3;
const MOST_ROUNDS: usize = 2_000;

/// The median time of `step`, and what one run of it does with the heap.
fn costs_of<T>(mut step: impl FnMut() -> T) -> (Duration, HeapUse) {
    let (first, heap) = measured(&mut step);
    drop(black_box(first));
    let started = Instant::now();
    let mut times = Vec::with_capacity(MOST_ROUNDS);
    while times.len() < LEAST_ROUNDS
        || (times.len() < MOST_ROUNDS && started.elapsed() < TIME_OF_A_STEP)
    {
        let round = Instant::now();
        let result = black_box(step());
        times.push(round.elapsed());
        drop(result);
    }
    times.sort_unstable();
    (times[times.len() / 2], heap)
}

fn print_costs(value: &str, stored: usize, step: &str, (time, heap): (Duration, HeapUse)) {
    let ratio = |bytes: f64| bytes / stored as f64;
    println!(
        "| {value} | {stored} | {step} | {:.3} | {:.0} | {} | {:.2} | {:.2} |",
        time.as_secs_f64() * 1e3,
        stored as f64 / MIB as f64 / time.as_secs_f64(),
        heap.allocations,
        ratio(heap.allocated_bytes as f64),
        ratio(heap.peak_bytes as f64),
    );
}

fn print_steps<T: Serialize + DeserializeOwned + PartialEq>(name: &str, value: &T) {
    let stored = json_bytes_of(value).expect("the value encodes");
    assert!(value_of_json::<T>(&stored).expect("the value reads back") == *value);
    let size = stored.len();
    let print = |step: &str, costs| print_costs(name, size, step, costs);
    print(
        "plain serde_json write",
        costs_of(|| serde_json::to_vec(value).expect("writes")),
    );
    print(
        "encode",
        costs_of(|| json_bytes_of(value).expect("encodes")),
    );
    print(
        "body end",
        costs_of(|| crate::bodies::result_of_output(value)),
    );
    print(
        "send input",
        costs_of(|| {
            let encoded = json_bytes_of(value).expect("encodes");
            // The call keeps its text for a repeat, and the request owns another one.
            crate::wire::user_json(CallName::Send, "input", encoded.clone())
                .map(|sent| (encoded, sent))
        }),
    );
    print(
        "plain serde_json read",
        costs_of(|| serde_json::from_slice::<T>(&stored).expect("reads")),
    );
    print(
        "decode",
        costs_of(|| value_of_json::<T>(&stored).expect("decodes")),
    );
}

/// Run it in release, with the largest size in MiB in `HORSIES_VALUE_PATH_MIB` (default 8):
/// `cargo test --release -p horsies --lib -- --ignored --nocapture the_costs_of_the_value_path`.
#[test]
#[ignore = "a measure, not a check"]
fn the_costs_of_the_value_path() {
    let largest = std::env::var("HORSIES_VALUE_PATH_MIB")
        .map_or(8, |mib| mib.parse::<usize>().expect("a number of MiB"));
    println!(
        "| value | stored bytes | step | ms | MiB/s | allocations | allocated / stored | peak / stored |"
    );
    println!("|---|---|---|---|---|---|---|---|");
    for bytes in [KIB, 100 * KIB, 8 * MIB, 256 * MIB] {
        if bytes <= largest * MIB {
            print_steps("orders", &corpus::orders(bytes));
            print_steps("documents", &corpus::documents(bytes));
            print_steps("events", &corpus::events(bytes));
        }
    }
}
