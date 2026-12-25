//! The number of names that the root of the crate exports, and the number of names in `horsies::sets`.
//!
//! The names come from the sources, parsed with `syn`: the public items of each module that `lib.rs` exports with a star,
//! the names of its other `pub use` lines, its own public items and modules, and the first name of each entry in the
//! macros of [`DECLARING_MACROS`]. A new public name changes one of the two counts here, on purpose: an exact set of a call
//! belongs in `horsies::sets`, and a name that a program matches or calls belongs in the root.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use proc_macro2::{TokenStream, TokenTree};

const ROOT_NAMES: usize = 538;
const SET_NAMES: usize = 400;

/// The item macros whose entries are public types, one name at the start of each entry.
const DECLARING_MACROS: [&str; 4] = [
    "domain_reasons",
    "end_reasons",
    "coded_end_reasons",
    "opaque_id",
];

fn source(file: &str) -> syn::File {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../horsies/src")
        .join(file);
    let text = fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    syn::parse_file(&text).unwrap_or_else(|error| panic!("parse {}: {error}", path.display()))
}

fn is_public(visibility: &syn::Visibility) -> bool {
    matches!(visibility, syn::Visibility::Public(_))
}

/// The names of a `use` tree. A star gives no name: the caller reads the module behind it.
fn names_of_use(tree: &syn::UseTree, names: &mut BTreeSet<String>) {
    match tree {
        syn::UseTree::Path(path) => names_of_use(&path.tree, names),
        syn::UseTree::Name(name) => {
            names.insert(name.ident.to_string());
        }
        syn::UseTree::Rename(rename) => {
            names.insert(rename.rename.to_string());
        }
        syn::UseTree::Group(group) => group
            .items
            .iter()
            .for_each(|item| names_of_use(item, names)),
        syn::UseTree::Glob(_) => {}
    }
}

/// The first name of each entry of an item macro. An entry ends with `;`; an attribute (`#[...]`) in front of it is no name.
fn names_of_entries(tokens: TokenStream, names: &mut BTreeSet<String>) {
    let mut at_start = true;
    for token in tokens {
        match token {
            TokenTree::Punct(punct) if punct.as_char() == ';' => at_start = true,
            TokenTree::Ident(ident) if at_start => {
                names.insert(ident.to_string());
                at_start = false;
            }
            TokenTree::Ident(_)
            | TokenTree::Punct(_)
            | TokenTree::Group(_)
            | TokenTree::Literal(_) => {}
        }
    }
}

fn names_of_items(items: &[syn::Item]) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for item in items {
        let declared = match item {
            syn::Item::Struct(item) if is_public(&item.vis) => &item.ident,
            syn::Item::Enum(item) if is_public(&item.vis) => &item.ident,
            syn::Item::Trait(item) if is_public(&item.vis) => &item.ident,
            syn::Item::Type(item) if is_public(&item.vis) => &item.ident,
            syn::Item::Const(item) if is_public(&item.vis) => &item.ident,
            syn::Item::Static(item) if is_public(&item.vis) => &item.ident,
            syn::Item::Fn(item) if is_public(&item.vis) => &item.sig.ident,
            syn::Item::Mod(item) if is_public(&item.vis) => &item.ident,
            syn::Item::Use(item) if is_public(&item.vis) => {
                names_of_use(&item.tree, &mut names);
                continue;
            }
            syn::Item::Macro(item)
                if DECLARING_MACROS
                    .iter()
                    .any(|name| item.mac.path.is_ident(name)) =>
            {
                names_of_entries(item.mac.tokens.clone(), &mut names);
                continue;
            }
            _ => continue,
        };
        names.insert(declared.to_string());
    }
    names
}

/// The modules that `lib.rs` exports with `pub use <module>::*;`.
fn star_modules(items: &[syn::Item]) -> Vec<String> {
    items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Use(item) if is_public(&item.vis) => match &item.tree {
                syn::UseTree::Path(path) if matches!(*path.tree, syn::UseTree::Glob(_)) => {
                    Some(path.ident.to_string())
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The names of `pub mod <module>` in `code_sets.rs`: `in_root` or `in_sets`.
fn code_set_exports(module: &str) -> BTreeSet<String> {
    source("code_sets.rs")
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Mod(item) if item.ident == module => item
                .content
                .as_ref()
                .map(|(_, items)| names_of_items(items)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("code_sets.rs has the module {module}"))
}

#[test]
fn the_root_and_the_module_of_the_sets_export_exactly_these_many_names() {
    let library = source("lib.rs");
    let mut root = names_of_items(&library.items);
    for module in star_modules(&library.items) {
        root.extend(names_of_items(&source(&format!("{module}.rs")).items));
    }
    root.extend(code_set_exports("in_root"));
    let sets = code_set_exports("in_sets");
    assert_eq!(
        root.intersection(&sets).count(),
        0,
        "a name is in the root or in the module, not in both"
    );
    assert_eq!((root.len(), sets.len()), (ROOT_NAMES, SET_NAMES));
}
