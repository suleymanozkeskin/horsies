//! No public enum of the Rust client or of its spec crate is `#[non_exhaustive]`.
//!
//! A `match` on such an enum needs a `_` arm in the program of the user, and that arm hides a new code. An exhaustive
//! enum names a new variant at each `match` instead: the build of the program fails there. A new variant comes in a
//! minor release with a migration note.
//!
//! Both crates are read as tokens (`proc_macro2`), in every folder below `src`, with the enums inside item macros.

use std::fs;
use std::path::{Path, PathBuf};

use proc_macro2::{TokenStream, TokenTree};

/// Engine tuning: a crate had this many enums or more when the value was set. A check that reads nothing, or only a part
/// of a crate, fails.
const MINIMUM_ENUMS: usize = 200;

/// What the reader found in one crate.
#[derive(Debug, Default)]
struct Found {
    enums: usize,
    /// The name of each enum that has the attribute.
    marked: Vec<String>,
}

fn is_ident(token: &TokenTree, name: &str) -> bool {
    matches!(token, TokenTree::Ident(ident) if ident == name)
}

/// Whether `token` is the bracket group of the attribute `#[non_exhaustive]`.
fn is_non_exhaustive(token: &TokenTree) -> bool {
    matches!(token, TokenTree::Group(group)
        if group.stream().into_iter().next().is_some_and(|first| is_ident(&first, "non_exhaustive")))
}

/// Reads the enums in `tokens`, at any depth. An attribute belongs to the next item keyword after it. The groups to read
/// are held in a list, so the depth of the source is no bound.
fn read_tokens(tokens: TokenStream, found: &mut Found) {
    let mut pending = vec![tokens];
    while let Some(level) = pending.pop() {
        let mut marked = false;
        let mut tokens = level.into_iter().peekable();
        while let Some(token) = tokens.next() {
            if is_non_exhaustive(&token) {
                marked = true;
            } else if is_ident(&token, "enum") {
                found.enums += 1;
                if marked {
                    let name = tokens.peek().map(ToString::to_string).unwrap_or_default();
                    found.marked.push(name);
                }
                marked = false;
            } else if is_ident(&token, "struct") {
                marked = false;
            }
            if let TokenTree::Group(group) = token {
                pending.push(group.stream());
            }
        }
    }
}

/// Every `.rs` file in `source` and in each folder below it.
fn source_files(source: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut folders = vec![source.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(&folder)
            .unwrap_or_else(|error| panic!("read {}: {error}", folder.display()))
        {
            let path = entry.expect("a source entry").path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                files.push(path);
            }
        }
    }
    files
}

fn read_crate(relative: &str) -> Found {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join(relative);
    let mut found = Found::default();
    for path in source_files(&source) {
        let text = fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        let tokens: TokenStream = text
            .parse()
            .unwrap_or_else(|error| panic!("parse {}: {error}", path.display()));
        read_tokens(tokens, &mut found);
    }
    found
}

#[test]
fn no_enum_of_the_client_or_of_its_spec_is_non_exhaustive() {
    for relative in ["../../perennial/src", "../../../../spec/rust/perennial/src"] {
        let found = read_crate(relative);
        assert_eq!(found.marked, Vec::<String>::new(), "{relative}");
        assert!(
            found.enums >= MINIMUM_ENUMS,
            "{relative}: only {} enums were read",
            found.enums
        );
    }
}

#[test]
fn the_files_of_the_folders_below_the_source_are_read() {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../perennial/src");
    assert!(source_files(&source).contains(&source.join("runs/json_form.rs")));
}

#[test]
fn a_marked_enum_is_named_and_a_marked_struct_is_not() {
    let mut found = Found::default();
    read_tokens(
        "#[non_exhaustive] pub struct Open { a: u8 } codes! { #[derive(Debug)] #[non_exhaustive] pub enum Code { A } } enum Plain { B }"
            .parse()
            .expect("tokens"),
        &mut found,
    );
    assert_eq!(found.marked, ["Code".to_owned()]);
    assert_eq!(found.enums, 2);
}
