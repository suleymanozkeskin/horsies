#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let outcome = (horsies_core_fuzz::targets::connection_url::TARGET.check)(data);
    std::hint::black_box(outcome);
});
