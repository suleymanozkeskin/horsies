//! The path of a value through this client: from the value that a body returns or a call takes to the bytes that the core
//! gets, and from the bytes of the core back to the value.
//!
//! `the_costs_of_the_value_path` is a measure, not a check: it prints the time, the allocations and the peak memory of
//! each step for the values of the shared corpus. The other tests count allocations.

use std::hint::black_box;
use std::path::Path;
use std::time::{Duration, Instant};

use perennial_core::operations::wire::scalars::UserJson;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::json_values::{json_bytes_of, json_text_of, value_of_json};

pub(crate) mod allocations;
mod corpus;

use allocations::{HeapUse, measured};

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
            let encoded = json_text_of(value).expect("encodes");
            // The call keeps its text for a repeat, and the request shares it.
            UserJson::of_text(&encoded).map(|sent| (encoded, sent))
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

/// Measures the file `name` of the corpus in the folder `folder`, when the folder has it.
fn print_file<T: Serialize + DeserializeOwned + PartialEq>(folder: &Path, name: &str) {
    match std::fs::read(folder.join(format!("{name}.json"))) {
        Ok(stored) => {
            let value = value_of_json::<T>(&stored).expect("the file of the corpus reads");
            print_steps(name, &value);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("{name}: {error}"),
    }
}

/// Run it in release, with the folder that `crossclient/bench_corpus/generate.py` wrote in `PERENNIAL_VALUE_CORPUS`:
/// `cargo test --release -p perennial-engine --lib -- --ignored --nocapture the_costs_of_the_value_path`.
#[test]
#[ignore = "a measure, not a check"]
fn the_costs_of_the_value_path() {
    let folder = std::env::var_os("PERENNIAL_VALUE_CORPUS").expect("the folder of the corpus");
    let folder = Path::new(&folder);
    println!(
        "| value | stored bytes | step | ms | MiB/s | allocations | allocated / stored | peak / stored |"
    );
    println!("|---|---|---|---|---|---|---|---|");
    for size in ["1kb", "100kb", "8mib", "256mib"] {
        print_file::<corpus::OrderBatch>(folder, &format!("order_batch_{size}"));
        print_file::<corpus::Document>(folder, &format!("document_{size}"));
        print_file::<corpus::EventBatch>(folder, &format!("event_batch_{size}"));
    }
}

/// The text of a value grows in one buffer: the number of allocations follows the doublings of the buffer, not the
/// number of the records.
#[test]
fn an_encode_allocates_for_its_buffer_only() {
    for orders in [1, 100, 1_000] {
        let value = corpus::order_batch(orders);
        let (stored, heap) = measured(|| json_bytes_of(&value).expect("encodes"));
        assert_eq!(value_of_json::<corpus::OrderBatch>(&stored), Ok(value));
        // One for each doubling, and a few for the owner of the text and the hashes of the open keys.
        let allowed = u64::from(stored.len().ilog2()) + 4;
        assert!(
            heap.allocations <= allowed,
            "{orders} orders: {heap:?}, allowed {allowed}"
        );
    }
}

/// The value that a body returns goes to the child host, and an input goes into its request, with no copy of the text.
#[test]
fn a_text_goes_on_without_a_copy() {
    let value = corpus::order_batch(100);
    let encoded = json_text_of(&value).expect("encodes");
    let (_encoded, of_encode) = measured(|| json_text_of(&value).expect("encodes"));

    let (_result, of_body_end) = measured(|| crate::bodies::result_of_output(&value));
    // Less than one more text: only small owners.
    let more = of_body_end.allocated_bytes - of_encode.allocated_bytes;
    assert!(more < 1_024, "{more} bytes more than the encode");

    let (_sent, of_request) = measured(|| UserJson::of_text(&encoded).expect("a user value"));
    assert!(of_request.allocated_bytes < 1_024, "{of_request:?}");
}
