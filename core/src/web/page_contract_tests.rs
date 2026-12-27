//! The contract between the JSON of the web routes and the page in `webui/`.
//!
//! The page has its own TypeScript types. These tests write two files of the
//! page from the Rust types, and fail when a committed file differs:
//!
//! - `webui/src/types/server-codes.ts`: each closed code list that a view
//!   serializes, with its TypeScript type. A new code is a type change of the
//!   page, so each exhaustive switch of the page needs an arm for it.
//! - `webui/src/test/server-views.ts`: examples of each view, with each
//!   variant. The type check of the page refuses an example that its types do
//!   not describe: a field or a variant that only the server has fails there.
//!
//! A new field of a view does not compile here until an example holds it.
//! `PERENNIAL_UPDATE_PAGE_CONTRACT=1` writes both files in place of the
//! comparison.

mod codes;
mod events;
mod views;

use std::path::PathBuf;

const UPDATE_VARIABLE: &str = "PERENNIAL_UPDATE_PAGE_CONTRACT";

fn page_file(relative: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../webui/src")
        .join(relative)
}

/// Compares the committed page file with `text`, or writes it when the
/// update variable is set.
fn check_page_file(relative: &str, text: &str) {
    let path = page_file(relative);
    if std::env::var_os(UPDATE_VARIABLE).is_some() {
        std::fs::write(&path, text)
            .unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
        return;
    }
    let committed = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    assert!(
        committed == text,
        "webui/src/{relative} differs from the web views of the core: run this test with \
         {UPDATE_VARIABLE}=1, then follow the type check of webui/ (`bun run typecheck`)"
    );
}

#[test]
fn the_page_holds_every_closed_code_list_of_the_web_views() {
    check_page_file("types/server-codes.ts", &codes::module_text());
}

#[test]
fn the_page_holds_the_type_of_every_event_of_a_run_history() {
    check_page_file("types/history-events.ts", &events::module_text());
}

#[test]
fn the_page_holds_an_example_of_every_web_view_with_every_variant() {
    check_page_file("test/server-views.ts", &views::module_text());
}
