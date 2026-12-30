//! The public surface of the crate is the module plan, and the plan is
//! pinned: a new public module, a new top-level export of a public module, a
//! new item at the root, or a partial `*_code()` method fails here until the
//! plan names it.
//!
//! The scan lexes the source into token trees (`proc-macro2`), as
//! `web_public_api.rs` does. It reads:
//!
//! - `src/lib.rs`: each `pub mod`, each `pub use` and each other `pub` item;
//! - the file of each public module (`<name>.rs` or `<name>/mod.rs`): each
//!   `pub mod`, each `pub use` name and each other `pub` item at the top
//!   level of the file.
//!
//! An item with a restricted visibility (`pub(crate)`, `pub(super)`) is not
//! public. The modules below a public module are listed by name; their own
//! items are public through the `pub mod` that this test pins.
//!
//! A module of the plan can stand in another crate of the core (`tests/fixtures/crates.toml`). The
//! root then exports it with `pub use`, and the scan reads its file there. When the code of a public
//! path stands in a higher crate, the root has an inline module instead: `pub mod host { .. }` with
//! `pub use <crate>::host::*` and each further name. The list of the module holds the entries of the
//! file and each name of the inline module; a name of a module inside it has the form `use ops::name`.
//!
//! The pinned lists are `tests/fixtures/public_surface/<module>.txt`, one
//! entry for each line, sorted. `PERENNIAL_UPDATE_PUBLIC_SURFACE=1` writes them
//! from the source; a reviewer reads the diff of the files.
//!
//! The last test scans every source file for a partial code method: a
//! method named `invalid_call_code`, `deploy_code` or `transient_code` (or any
//! `*_code` method) that takes `&self` and answers an `Option` of a code.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{Delimiter, Spacing, TokenStream, TokenTree};

use crate::core_crates::{core_crates, CoreCrate};

/// The public modules of the crate: the module plan. A module that is
/// public only with a feature is listed with the others.
const PUBLIC_MODULES: &[&str] = &[
    "catalog",
    "check",
    "client",
    "db",
    "definitions",
    "events",
    "host",
    "manifest",
    "manifest_schema",
    "operations",
    "ops_cli",
    "process_exit",
    "process_runtime",
    "refusal",
    "scheduler_manifest",
    "telemetry",
    "testing",
    "text_forms",
    "values",
    "web",
    "worker_manifest",
];

/// The names that the root of the crate exports besides its modules: the
/// frame codec of the child programs (`frame_protocol`, a module by alias),
/// the baseline SQL texts that the schema guard suites read, and the texts of
/// the install chain that the contract check runs. A client
/// starts its worker with `client::ClientCore::serve`.
const ROOT_EXPORTS: &[&str] = &[
    "BASELINE_SQL_FILE_TEXTS",
    "InstallChainText",
    "frame_protocol",
    "install_chain_sql_texts",
];

/// The deepest nesting of a `use` tree that the scan enters.
const MAX_USE_DEPTH: usize = 16;

fn source_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn fixture_file(module: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("public_surface")
        .join(format!("{module}.txt"))
}

/// The token trees of the file `path`.
///
/// Panics: a file that does not read or does not lex (the test cannot run).
fn lex(path: &Path) -> Vec<TokenTree> {
    let text =
        fs::read_to_string(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    TokenStream::from_str(&text)
        .unwrap_or_else(|error| panic!("lex {}: {error:?}", path.display()))
        .into_iter()
        .collect()
}

fn is_ident(tree: &TokenTree, word: &str) -> bool {
    matches!(tree, TokenTree::Ident(ident) if ident == word)
}

fn is_punct(tree: &TokenTree, ch: char) -> bool {
    matches!(tree, TokenTree::Punct(punct) if punct.as_char() == ch)
}

fn is_group(tree: &TokenTree, delimiter: Delimiter) -> bool {
    matches!(tree, TokenTree::Group(group) if group.delimiter() == delimiter)
}

/// The index after the attributes that start at `index`.
fn skip_attributes(trees: &[TokenTree], mut index: usize) -> usize {
    loop {
        match (trees.get(index), trees.get(index + 1), trees.get(index + 2)) {
            (Some(hash), Some(group), _)
                if is_punct(hash, '#') && is_group(group, Delimiter::Bracket) =>
            {
                index += 2;
            }
            (Some(hash), Some(bang), Some(group))
                if is_punct(hash, '#')
                    && is_punct(bang, '!')
                    && is_group(group, Delimiter::Bracket) =>
            {
                index += 3;
            }
            _ => return index,
        }
    }
}

/// The index after the item that starts at `start`: after its first
/// top-level `;`, or after its first top-level `{ ... }` group.
fn item_end(trees: &[TokenTree], start: usize) -> usize {
    trees[start..]
        .iter()
        .position(|tree| is_punct(tree, ';') || is_group(tree, Delimiter::Brace))
        .map_or(trees.len(), |offset| start + offset + 1)
}

/// Whether the item at `start` is a `use` item: its visibility, if any, and
/// then `use`.
fn is_use_item(trees: &[TokenTree], start: usize) -> bool {
    let mut cursor = start;
    if matches!(trees.get(cursor), Some(tree) if is_ident(tree, "pub")) {
        cursor += 1;
        if matches!(trees.get(cursor), Some(tree) if is_group(tree, Delimiter::Parenthesis)) {
            cursor += 1;
        }
    }
    matches!(trees.get(cursor), Some(tree) if is_ident(tree, "use"))
}

/// The index after the first top-level `;` from `start`.
fn statement_end(trees: &[TokenTree], start: usize) -> usize {
    trees[start..]
        .iter()
        .position(|tree| is_punct(tree, ';'))
        .map_or(trees.len(), |offset| start + offset + 1)
}

/// Whether the tokens at `index` and `index + 1` are the path separator.
fn path_separator_at(trees: &[TokenTree], index: usize) -> bool {
    match (trees.get(index), trees.get(index + 1)) {
        (Some(TokenTree::Punct(first)), Some(TokenTree::Punct(second))) => {
            first.as_char() == ':' && first.spacing() == Spacing::Joint && second.as_char() == ':'
        }
        _ => false,
    }
}

/// The names that a `use` tree brings into scope: the last name of each
/// path, or its alias after `as`.
fn use_names(trees: &[TokenTree], depth: usize, names: &mut BTreeSet<String>) {
    assert!(depth <= MAX_USE_DEPTH, "a use tree is nested too deeply");
    let mut index = 0;
    while index < trees.len() {
        let mut last: Option<String> = None;
        let mut alias: Option<String> = None;
        while index < trees.len() && !is_punct(&trees[index], ',') {
            match &trees[index] {
                TokenTree::Ident(ident) if ident == "as" => {
                    if let Some(TokenTree::Ident(name)) = trees.get(index + 1) {
                        alias = Some(name.to_string());
                    }
                    index += 1;
                }
                TokenTree::Ident(ident) => {
                    if !path_separator_at(trees, index + 1) && alias.is_none() {
                        last = Some(ident.to_string());
                    }
                }
                TokenTree::Group(group) if group.delimiter() == Delimiter::Brace => {
                    let inner: Vec<TokenTree> = group.stream().into_iter().collect();
                    use_names(&inner, depth + 1, names);
                    last = None;
                }
                TokenTree::Punct(_) | TokenTree::Literal(_) | TokenTree::Group(_) => {}
            }
            index += 1;
        }
        if let Some(name) = alias.or(last) {
            if name != "self" && name != "super" && name != "crate" {
                names.insert(name);
            }
        }
        index += 1;
    }
}

/// The public entries of the top level of `trees`: `mod name`, the names of
/// each `pub use` and `kind name` of each other public item.
fn public_entries(trees: &[TokenTree]) -> BTreeSet<String> {
    let mut entries = BTreeSet::new();
    let mut index = 0;
    while index < trees.len() {
        let start = skip_attributes(trees, index);
        let end = match is_use_item(trees, start) {
            true => statement_end(trees, start),
            false => item_end(trees, start.max(index)),
        };
        let plain_pub = matches!(trees.get(start), Some(tree) if is_ident(tree, "pub"))
            && !matches!(trees.get(start + 1), Some(next) if is_group(next, Delimiter::Parenthesis));
        if plain_pub {
            let mut cursor = start + 1;
            while is_qualifier(trees.get(cursor)) && is_function_part(trees.get(cursor + 1)) {
                cursor += 1;
            }
            let keyword = match trees.get(cursor) {
                Some(TokenTree::Ident(ident)) => ident.to_string(),
                _ => String::new(),
            };
            match keyword.as_str() {
                "use" => {
                    let mut names = BTreeSet::new();
                    use_names(&trees[cursor + 1..end.saturating_sub(1)], 0, &mut names);
                    for name in names {
                        entries.insert(format!("use {name}"));
                    }
                }
                "mod" | "struct" | "enum" | "fn" | "trait" | "type" | "const" | "static"
                | "union" => {
                    if let Some(TokenTree::Ident(name)) = trees.get(cursor + 1) {
                        entries.insert(format!("{keyword} {name}"));
                    }
                }
                _ => {}
            }
        }
        index = end.max(index + 1);
    }
    entries
}

/// Whether `tree` is a qualifier of a function: `const`, `async` or `unsafe`.
fn is_qualifier(tree: Option<&TokenTree>) -> bool {
    matches!(tree, Some(tree) if is_ident(tree, "const") || is_ident(tree, "async") || is_ident(tree, "unsafe"))
}

/// Whether `tree` is `fn` or a qualifier of a function.
fn is_function_part(tree: Option<&TokenTree>) -> bool {
    matches!(tree, Some(tree) if is_ident(tree, "fn")) || is_qualifier(tree)
}

/// The file of the module `name` under `directory`.
fn module_file(directory: &Path, name: &str) -> PathBuf {
    let flat = directory.join(format!("{name}.rs"));
    match flat.exists() {
        true => flat,
        false => directory.join(name).join("mod.rs"),
    }
}

/// The content of the inline module `pub mod <name> { .. }` at the top level of `trees`.
fn inline_module(trees: &[TokenTree], name: &str) -> Option<Vec<TokenTree>> {
    trees.windows(4).find_map(|item| match item {
        [public, module, TokenTree::Ident(found), TokenTree::Group(body)]
            if is_ident(public, "pub")
                && is_ident(module, "mod")
                && found == name
                && body.delimiter() == Delimiter::Brace =>
        {
            Some(body.stream().into_iter().collect())
        }
        _ => None,
    })
}

/// The public entries of an inline module and of the inline modules in it. The name of an entry of an
/// inner module begins with the path of that module.
fn inline_entries(trees: &[TokenTree], path: &str, depth: usize, entries: &mut BTreeSet<String>) {
    assert!(
        depth <= MAX_USE_DEPTH,
        "an inline module is nested too deeply"
    );
    for entry in public_entries(trees) {
        let (kind, name) = entry
            .split_once(' ')
            .expect("an entry is a kind and a name");
        entries.insert(format!("{kind} {path}{name}"));
        if let Some(inner) = inline_module(trees, name).filter(|_| kind == "mod") {
            inline_entries(&inner, &format!("{path}{name}::"), depth + 1, entries);
        }
    }
}

/// The module whose names each `pub use <path>::*;` at the top level of `trees` gives. `None` stands
/// for a star in a group of names, which the scan does not follow.
fn star_imports(trees: &[TokenTree]) -> Vec<Option<String>> {
    let mut found = Vec::new();
    let mut index = 0;
    while index < trees.len() {
        let start = skip_attributes(trees, index);
        let end = match is_use_item(trees, start) {
            true => statement_end(trees, start),
            false => item_end(trees, start.max(index)),
        };
        let item = &trees[start.min(end)..end];
        let public_use =
            matches!(item, [public, word, ..] if is_ident(public, "pub") && is_ident(word, "use"));
        match item {
            [.., TokenTree::Ident(module), first, second, star, _]
                if public_use
                    && is_punct(first, ':')
                    && is_punct(second, ':')
                    && is_punct(star, '*') =>
            {
                found.push(Some(module.to_string()));
            }
            [.., TokenTree::Group(group), _]
                if public_use && group.stream().to_string().contains('*') =>
            {
                found.push(None);
            }
            _ => {}
        }
        index = end.max(index + 1);
    }
    found
}

/// The entries of the public module `module`: those of its file, and those of its inline module in the
/// root, when the root has one.
///
/// # Errors
///
/// The inline module takes all names of another module than `module`. The list would not show them.
fn module_entries(
    root: &[TokenTree],
    module: &str,
    of_the_file: BTreeSet<String>,
) -> Result<BTreeSet<String>, String> {
    let Some(inline) = inline_module(root, module) else {
        return Ok(of_the_file);
    };
    for star in star_imports(&inline) {
        if star.as_deref() != Some(module) {
            return Err(format!(
                "`pub mod {module}` of lib.rs has a star import of {}: write its names one by one",
                star.as_deref().unwrap_or("a group")
            ));
        }
    }
    let mut entries = of_the_file;
    inline_entries(&inline, "", 0, &mut entries);
    Ok(entries)
}

fn read_pinned(module: &str) -> BTreeSet<String> {
    let path = fixture_file(module);
    fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

fn write_pinned(module: &str, entries: &BTreeSet<String>) {
    let path = fixture_file(module);
    fs::create_dir_all(path.parent().expect("a fixture has a directory"))
        .unwrap_or_else(|error| panic!("create {}: {error}", path.display()));
    let text: String = entries.iter().map(|entry| format!("{entry}\n")).collect();
    fs::write(&path, text).unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
}

fn updating() -> bool {
    std::env::var_os("PERENNIAL_UPDATE_PUBLIC_SURFACE").is_some()
}

/// The public top-level modules of the crates of the core besides this one.
fn modules_of_the_other_crates() -> BTreeSet<String> {
    core_crates()
        .iter()
        .map(CoreCrate::source)
        .filter(|source| *source != source_root())
        .flat_map(|source| public_entries(&lex(&source.join("lib.rs"))))
        .filter_map(|entry| entry.strip_prefix("mod ").map(str::to_owned))
        .collect()
}

/// The public modules and the other exports of a root with the public `entries`. A `pub use` of
/// a module of `elsewhere` is a public module.
fn modules_and_exports(
    entries: &BTreeSet<String>,
    elsewhere: &BTreeSet<String>,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut modules = BTreeSet::new();
    let mut exports = BTreeSet::new();
    for entry in entries {
        let (kind, name) = entry
            .split_once(' ')
            .expect("an entry is a kind and a name");
        let is_module = kind == "mod" || (kind == "use" && elsewhere.contains(name));
        let _new = match is_module {
            true => modules.insert(name.to_owned()),
            false => exports.insert(name.to_owned()),
        };
    }
    (modules, exports)
}

#[test]
fn a_module_that_the_root_exports_from_another_crate_is_a_public_module() {
    let root = "pub mod client; pub use perennial_core_db::{db, Row}; pub const TEXTS: u8 = 1;";
    let trees: Vec<TokenTree> = TokenStream::from_str(root)
        .expect("lex")
        .into_iter()
        .collect();
    let names = |names: &[&str]| -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    };
    assert_eq!(
        modules_and_exports(&public_entries(&trees), &names(&["db", "store"])),
        (names(&["client", "db"]), names(&["Row", "TEXTS"])),
    );
}

#[test]
fn the_public_modules_of_the_root_are_the_module_plan() {
    let (modules, exports) = modules_and_exports(
        &public_entries(&lex(&source_root().join("lib.rs"))),
        &modules_of_the_other_crates(),
    );
    let expected: BTreeSet<String> = PUBLIC_MODULES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(modules, expected, "the public modules of lib.rs");
    let roots: BTreeSet<String> = ROOT_EXPORTS.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(exports, roots, "the root exports of lib.rs");
}

/// The entries of the module `host` with the root text `root` and a file that has only `Run`.
fn entries_of_host(root: &str) -> Result<Vec<String>, String> {
    let trees: Vec<TokenTree> = TokenStream::from_str(root)
        .expect("lex")
        .into_iter()
        .collect();
    let file = BTreeSet::from(["struct Run".to_owned()]);
    module_entries(&trees, "host", file).map(|entries| entries.into_iter().collect())
}

#[test]
fn a_name_that_the_root_adds_to_a_module_of_another_crate_is_in_its_list() {
    let root = "pub mod host { pub use perennial_core_durable::host::*; \
                pub use perennial_core_worker::worker::ChildApp; \
                pub use perennial_core_worker::worker::otlp as traces; \
                pub mod ops { pub use crate::live_check::call as check_live; } }";
    assert_eq!(
        entries_of_host(root).expect("the scan follows the root"),
        [
            "mod ops",
            "struct Run",
            "use ChildApp",
            "use ops::check_live",
            "use traces"
        ],
    );
    // Without the line of a name, the list is another one: the pinned file is red.
    let without = root.replace("pub use perennial_core_worker::worker::ChildApp;", "");
    assert_ne!(entries_of_host(&without), entries_of_host(root));
    assert_eq!(
        entries_of_host("pub use perennial_core_durable::host;").expect("no inline module"),
        ["struct Run"]
    );
}

#[test]
fn a_star_import_whose_names_the_list_would_not_show_is_refused() {
    for root in [
        "pub mod host { pub use perennial_core_worker::worker::child_host::*; }",
        "pub mod host { pub use perennial_core_worker::{worker::*, Other}; }",
    ] {
        let refused = entries_of_host(root).expect_err("the names would be hidden");
        assert!(refused.contains("star import"), "{refused}");
    }
}

#[test]
fn the_top_level_exports_of_each_public_module_are_pinned() {
    let root = lex(&source_root().join("lib.rs"));
    for module in PUBLIC_MODULES {
        let file = core_crates()
            .iter()
            .map(|one| module_file(&one.source(), module))
            .find(|file| file.is_file())
            .unwrap_or_else(|| panic!("no crate of the core has the module `{module}`"));
        let entries = module_entries(&root, module, public_entries(&lex(&file)))
            .unwrap_or_else(|refused| panic!("{refused}"));
        if updating() {
            write_pinned(module, &entries);
            continue;
        }
        assert_eq!(
            entries,
            read_pinned(module),
            "the public entries of module `{module}` ({}) differ from \
             tests/fixtures/public_surface/{module}.txt; the module plan names them",
            file.display()
        );
    }
}

/// The source files below `directory`, in name order.
fn source_files(directory: &Path, files: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = fs::read_dir(directory)
        .unwrap_or_else(|error| panic!("read {}: {error}", directory.display()))
        .map(|entry| entry.expect("a directory entry reads").path())
        .collect();
    entries.sort();
    for path in entries {
        match path.is_dir() {
            true => source_files(&path, files),
            false if path.extension().is_some_and(|extension| extension == "rs") => {
                files.push(path);
            }
            false => {}
        }
    }
}

/// The partial code methods in the token trees `trees`: `fn name(&self)`
/// whose name ends in `_code` and whose answer is `Option<...Code>`.
fn partial_code_methods(trees: &[TokenTree], found: &mut Vec<String>) {
    for (index, tree) in trees.iter().enumerate() {
        if let TokenTree::Group(group) = tree {
            let inner: Vec<TokenTree> = group.stream().into_iter().collect();
            partial_code_methods(&inner, found);
        }
        if !is_ident(tree, "fn") {
            continue;
        }
        let Some(TokenTree::Ident(name)) = trees.get(index + 1) else {
            continue;
        };
        if !name.to_string().ends_with("_code") {
            continue;
        }
        let Some(arguments) = trees.get(index + 2) else {
            continue;
        };
        if !is_group(arguments, Delimiter::Parenthesis) {
            continue;
        }
        let answer: String = trees[index + 3..]
            .iter()
            .take_while(|tree| !is_group(tree, Delimiter::Brace) && !is_punct(tree, ';'))
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" ");
        let takes_self = match arguments {
            TokenTree::Group(group) => group.stream().to_string().contains("self"),
            TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_) => false,
        };
        let answers_a_refusal_code = [
            "InvalidCallCode",
            "DeployCode",
            "TransientCode",
            "RefusalCode",
        ]
        .iter()
        .any(|code| answer.contains(code));
        if takes_self && answer.contains("Option") && answers_a_refusal_code {
            found.push(name.to_string());
        }
    }
}

#[test]
fn no_partial_code_method_remains() {
    let mut files = Vec::new();
    for one in core_crates() {
        source_files(&one.source(), &mut files);
    }
    let mut violations: Vec<String> = Vec::new();
    for file in files {
        let mut found = Vec::new();
        partial_code_methods(&lex(&file), &mut found);
        for name in found {
            violations.push(format!("{}: {name}", file.display()));
        }
    }
    assert!(
        violations.is_empty(),
        "a partial code method answers `Option` of a code; the conversion of the type \
         (`RefusalOf`) gives the code: {violations:#?}"
    );
}
