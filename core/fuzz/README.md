# Core parser fuzz targets

Pure cargo-fuzz targets for the core parsers and stored-form readers. The
crate is outside the core workspace (`core/fuzz/Cargo.toml` has an empty
`[workspace]` table) and depends on `perennial-core` by path and
`libfuzzer-sys` from crates.io. It does no database call and no network call.
The files under `fuzz_targets/` are the `fuzz_target!` entry points; each
calls one function in `src/targets/`.

## Targets

Each target is a pure function from input bytes to `Outcome::Accepted` or
`Outcome::Refused`. A target panics with a subject and a cause when an oracle
rule breaks.

| Target | Parser | Oracle |
|---|---|---|
| `connection_url` | `db::parse_connection_url` | no panic; a masked URL masks the user-info and query password |
| `password_file` | `db::parse_password_file` | no panic; entries or a typed refusal |
| `child_frame` | `frame_protocol::decode_child_frame` | no panic; a typed refusal, or a frame that encodes and decodes to itself |
| `parent_frame` | `frame_protocol::decode_parent_frame` | same as `child_frame` |
| `preload_frame` | `frame_protocol::decode_preload_frame` | same as `child_frame` |
| `frame_stream` | `frame_protocol::parse_header`, `next_step`, `plan_read` | no panic; frame spans inside the buffer; the read-plan preconditions hold; a bounded number of steps |
| `value_codec` | `values::encode_stored_bytes`, `decode_stored_bytes` | no panic; plain and custom encodes round trip; an arbitrary row gets its typed header refusal; an erasing codec and a missing codec give their typed errors |
| `cron` | `definitions::parse_schedule_pattern`, `fire_times_between` | no panic; a serialized pattern parses back to the same pattern, or the canonical text is over the text bound and gets `LengthOutOfRange`; a two-day fire-time window computes |
| `graph_blueprint` | `host::parse_graph_blueprint_data` | no panic; a blueprint or a typed refusal |
| `manifests` | `manifest::parse_producer_manifest`, `worker_manifest::parse_worker_manifest`, `worker_manifest::parse_worker_profiles`, `scheduler_manifest::parse_scheduler_manifest` | no panic; a manifest or a typed refusal |
| `stored_form` | `values::JsonText::parse`, `host::TaskError::from_stored_text`, `host::SubWorkflowSummary::from_stored_text`, `text_forms` parsers, `events::decode_event` | no panic; a typed refusal, or a value that reads back to the same value; the selector byte picks the reader |
| `type_plan` | `codec::type_plan::CompiledTypePlan::from_json` | no panic; a typed refusal, or a compiled plan whose `root` is inside `nodes` |
| `input_envelope` | `input_envelope::decode_input_envelope`, `decode_framed_rerun_input` | no panic; rejects mismatched digests; typed refusal or accepted envelope |
| `quarantine_detail` | `quarantine::detail::QuarantineDetail::decode` | no panic; a decoded detail re-encodes within bounds and decodes back to itself |
| `feed_packed` | `feed::packed::decode_group` | no panic; a typed refusal, or exactly `event_count` events |
| `step_error_envelope` | `args_merge::decode_step_error_envelope`, `decode_end_join_not_met_detail` | no panic; a typed refusal, or a valid envelope and optional detail |
| `end_hook_reference` | `hooks::reference::EndHookReference::decode` | no panic; a decoded reference encodes and decodes back to itself |
| `refused_step_end` | `hooks::refused_step::RefusedStepEnd::decode` | no panic; a decoded end encodes and decodes back to itself |
| `graph_shape` | `graph_runtime::decode_graph_shape` | no panic; a typed refusal, or a decoded shape from split `nodes`, `edges`, and `policy` JSON slices |
| `cancel_notice` | `cancel_router::parse_cancel_notice` | no panic; a typed refusal, or a notice with positive `claim_generation` |

libFuzzer bounds generated inputs at its default `-max_len` of 4096 bytes;
the largest corpus seed is 4312 bytes. Allocations that a parser makes from a
field are checked against protocol bounds before use (frame header bounds,
JSON depth and integer digit bounds, manifest bounds), so that input size
bounds the memory that one execution takes.

## Corpora

`corpus/<target>/` holds the seed files. `seed_corpora.py` writes them from
the existing test vectors and fixtures:

- `tests/fixtures/schedule_pattern/pattern_texts.json` for `cron`;
- `tests/fixtures/stored_forms/*.json` and `tests/fixtures/event_wire/vectors.json` for `stored_form`;
- the frame metadata and body examples of
  `src/worker/executor/protocol/tests/` and
  `src/worker/executor/protocol/tests/python_vectors.rs` for the frame targets;
- the URL, password-file, value-codec, graph-blueprint and manifest examples
  of the unit tests for their targets.

Run `python3 core/fuzz/seed_corpora.py` from the core folder to write the
corpora again. The script is deterministic.

## Run

`R/tools/fuzz-run.sh <worktree> [seconds-per-target]` runs every target on
`perennial-build` through `hb-run`.

The runner first builds the fuzz crate in the build slot with codegen units
16 (`cargo +nightly fuzz build --codegen-units 16`). It then runs each target
as:

```sh
nice -n 19 taskset -c 15 cargo +nightly fuzz run --codegen-units 16 <target> \
    -- -max_total_time=<box> -print_final_stats=1
```

The default time box is 10 seconds per target, 11 targets. It bounds one run
of one target to about two minutes on one low-priority core beside the shared
test runs. Each target starts from its seed corpus. libFuzzer keeps inputs
that reach new coverage and prints `cov` and `ft` on its final `DONE` line
and the execution counts in its final stats. A target crash stops the loop
with exit 1.

## Tooling

`perennial-build` has the nightly toolchain, `cargo-fuzz 0.13.2`, `g++` and the
`libfuzzer-sys` crate. This crate uses the nightly toolchain for the fuzz
targets only. No product build or test uses nightly.
