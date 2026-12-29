#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let outcome = (perennial_core_fuzz::targets::password_file::TARGET.check)(data);
    std::hint::black_box(outcome);
});
