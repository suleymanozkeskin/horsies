//! The production source of the core, for the guards that read it.
//!
//! What is test code comes from the structure of the source, not from a list of
//! names: the walk starts at `lib.rs`, follows each `mod name;`, and leaves out
//! every item under `#[cfg(test)]` or `#[cfg(all(test, ..))]`. So a file that only
//! such an item brings in is not read at all.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{Delimiter, Group, TokenStream, TokenTree};

/// One production module file.
pub struct ProductionSource {
    /// The path under the source folder, with `/`.
    pub relative: String,
    /// The tokens of the file with no test item.
    pub tokens: TokenStream,
}

/// The tokens of one file with no test item, and the files of its modules.
pub struct WithoutTestItems {
    pub tokens: TokenStream,
    pub module_files: Vec<PathBuf>,
}

fn is_cfg_test(attribute: &str) -> bool {
    let compact: String = attribute.chars().filter(|ch| !ch.is_whitespace()).collect();
    compact == "cfg(test)"
        || compact == "cfg(any(test,feature=\"test-support\"))"
        || compact.starts_with("cfg(all(test,")
}

fn path_attribute(attribute: &str) -> Option<String> {
    let value = attribute
        .trim()
        .strip_prefix("path")?
        .trim()
        .strip_prefix('=')?
        .trim();
    Some(value.strip_prefix('"')?.strip_suffix('"')?.to_owned())
}

fn module_file(declaring: &Path, name: &str, path: Option<&str>) -> PathBuf {
    let parent = declaring.parent().expect("a source file has a directory");
    if let Some(relative) = path {
        return parent.join(relative);
    }
    let directory = match declaring.file_name().and_then(|n| n.to_str()) {
        Some("lib.rs" | "mod.rs" | "main.rs") => parent.to_path_buf(),
        _ => parent.join(declaring.file_stem().expect("a source file has a stem")),
    };
    let flat = directory.join(format!("{name}.rs"));
    if flat.is_file() {
        flat
    } else {
        directory.join(name).join("mod.rs")
    }
}

/// The index after the item that starts at `start` (up to its `;` or its braces).
pub fn item_end(tokens: &[TokenTree], start: usize) -> usize {
    let mut at = start;
    while at < tokens.len() {
        match &tokens[at] {
            TokenTree::Group(group) if group.delimiter() == Delimiter::Brace => return at + 1,
            TokenTree::Punct(punct) if punct.as_char() == ';' => return at + 1,
            _ => at += 1,
        }
    }
    tokens.len()
}

/// The text of the attribute `#[..]` at `at`.
pub fn attribute_at(tokens: &[TokenTree], at: usize) -> Option<String> {
    match (&tokens[at], tokens.get(at + 1)) {
        (TokenTree::Punct(hash), Some(TokenTree::Group(group)))
            if hash.as_char() == '#' && group.delimiter() == Delimiter::Bracket =>
        {
            Some(group.stream().to_string())
        }
        _ => None,
    }
}

/// The name of the module that `mod name;` at `at` declares.
fn declared_module(tokens: &[TokenTree], at: usize) -> Option<String> {
    match (&tokens[at], tokens.get(at + 1), tokens.get(at + 2)) {
        (
            TokenTree::Ident(word),
            Some(TokenTree::Ident(name)),
            Some(TokenTree::Punct(semicolon)),
        ) if word == "mod" && semicolon.as_char() == ';' => Some(name.to_string()),
        _ => None,
    }
}

/// The tokens of `stream`, the text of `file`, with no test item.
pub fn without_test_items(stream: TokenStream, file: &Path) -> WithoutTestItems {
    let tokens: Vec<TokenTree> = stream.into_iter().collect();
    let mut kept: Vec<TokenTree> = Vec::with_capacity(tokens.len());
    let mut module_files = Vec::new();
    let mut at = 0;
    while at < tokens.len() {
        let attributes = at;
        let mut gated = false;
        let mut path: Option<String> = None;
        while let Some(text) = tokens.get(at).and_then(|_| attribute_at(&tokens, at)) {
            gated |= is_cfg_test(&text);
            path = path_attribute(&text).or(path);
            at += 2;
        }
        if gated {
            at = item_end(&tokens, at);
            continue;
        }
        kept.extend_from_slice(&tokens[attributes..at]);
        let Some(token) = tokens.get(at) else {
            break;
        };
        if let Some(name) = declared_module(&tokens, at) {
            module_files.push(module_file(file, &name, path.as_deref()));
        }
        match token {
            TokenTree::Group(group) => {
                let inner = without_test_items(group.stream(), file);
                module_files.extend(inner.module_files);
                kept.push(TokenTree::Group(Group::new(
                    group.delimiter(),
                    inner.tokens,
                )));
            }
            TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_) => {
                kept.push(token.clone());
            }
        }
        at += 1;
    }
    WithoutTestItems {
        tokens: kept.into_iter().collect(),
        module_files,
    }
}

/// Every production module file under `src_dir`. The folders `sql_tests` and
/// the folders whose name ends with `test_support` hold no production code.
pub fn production_sources(src_dir: &Path) -> Vec<ProductionSource> {
    let mut queue = vec![src_dir.join("lib.rs")];
    let mut visited = BTreeSet::new();
    let mut found = Vec::new();
    while let Some(file) = queue.pop() {
        if !visited.insert(file.clone()) {
            continue;
        }
        let relative = file
            .strip_prefix(src_dir)
            .expect("a module file is under src/")
            .to_string_lossy()
            .replace('\\', "/");
        let folder = relative.split('/').next().unwrap_or_default();
        if folder == "sql_tests" || folder.ends_with("test_support") {
            continue;
        }
        let source = fs::read_to_string(&file)
            .unwrap_or_else(|err| panic!("read module {}: {err}", file.display()));
        let stream = TokenStream::from_str(&source)
            .unwrap_or_else(|err| panic!("lex module {}: {err}", file.display()));
        let production = without_test_items(stream, &file);
        queue.extend(production.module_files);
        found.push(ProductionSource {
            relative,
            tokens: production.tokens,
        });
    }
    found
}
