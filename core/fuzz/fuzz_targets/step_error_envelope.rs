#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let outcome = (perennial_core_fuzz::targets::step_error_envelope::TARGET.check)(data);
    std::hint::black_box(outcome);
});
