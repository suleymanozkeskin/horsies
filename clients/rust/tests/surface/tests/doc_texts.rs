//! The doc texts of the Rust client are the doc texts of the spec crate.
//!
//! Both crates are parsed with `syn`. A text belongs to a public item, to one of its public fields, variants, trait
//! items or inherent methods, or to a name inside an item macro. Items of `blocking_forms.rs` and `cli.rs` are keyed
//! below `blocking` and `cli`, as the crates export them; every other file exports at the crate root.
//!
//! What it does not check: a public name that only the client has (the spec parity checker compares the names), and
//! the text of a trait implementation.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use proc_macro2::{TokenStream, TokenTree};

/// Engine tuning: the check compared this many names or more when the value was set. A check that reads nothing, or
/// only a part of a crate, fails.
const MINIMUM_COMPARED_NAMES: usize = 1_200;

/// The texts of one name, each once, and the place of one of its definitions.
#[derive(Debug, Default, Clone)]
struct Texts {
    texts: BTreeSet<String>,
    place: String,
}

#[derive(Debug, Default)]
struct Crate {
    /// Key (`Item`, `Item::member`, `Enum::Variant.field`) -> its texts.
    items: BTreeMap<String, Texts>,
    /// Name inside an item macro -> the texts in front of it, for items that one crate writes through a macro.
    macro_names: BTreeMap<String, Texts>,
}

fn squeeze(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn text_of(attributes: &[syn::Attribute]) -> String {
    let lines: Vec<String> = attributes
        .iter()
        .filter(|attribute| attribute.path().is_ident("doc"))
        .filter_map(|attribute| match &attribute.meta {
            syn::Meta::NameValue(value) => match &value.value {
                syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(text),
                    ..
                }) => Some(text.value()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    squeeze(&lines.join(" "))
}

fn is_test_only(attributes: &[syn::Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        attribute.path().is_ident("cfg")
            && attribute
                .parse_args::<syn::Ident>()
                .is_ok_and(|name| name == "test")
    })
}

fn is_public(visibility: &syn::Visibility) -> bool {
    matches!(visibility, syn::Visibility::Public(_))
}

struct Reader<'a> {
    read: &'a mut Crate,
    file: String,
}

impl Reader<'_> {
    fn put(&mut self, key: String, attributes: &[syn::Attribute], line: usize) {
        let entry = self.read.items.entry(key).or_default();
        let text = text_of(attributes);
        if !text.is_empty() {
            entry.texts.insert(text);
        }
        if entry.place.is_empty() {
            entry.place = format!("{}:{line}", self.file);
        }
    }

    fn fields(&mut self, owner: &str, fields: &syn::Fields, all_public: bool) {
        for field in fields {
            if let Some(name) = &field.ident {
                if all_public || is_public(&field.vis) {
                    self.put(
                        format!("{owner}.{name}"),
                        &field.attrs,
                        name.span().start().line,
                    );
                }
            }
        }
    }

    /// The doc comments inside an item macro: each belongs to the next name that follows it.
    fn macro_tokens(&mut self, tokens: TokenStream, pending: &mut Vec<String>) {
        let mut tokens = tokens.into_iter().peekable();
        while let Some(token) = tokens.next() {
            match token {
                TokenTree::Punct(punct) if punct.as_char() == '#' => {
                    let Some(TokenTree::Group(group)) = tokens.peek().cloned() else {
                        continue;
                    };
                    let _attribute = tokens.next();
                    let mut inner = group.stream().into_iter();
                    let is_doc =
                        matches!(inner.next(), Some(TokenTree::Ident(name)) if name == "doc");
                    if let (true, Some(TokenTree::Punct(_)), Some(TokenTree::Literal(value))) =
                        (is_doc, inner.next(), inner.next())
                    {
                        if let Ok(text) = syn::parse_str::<syn::LitStr>(&value.to_string()) {
                            pending.push(text.value());
                        }
                    }
                }
                TokenTree::Ident(name) => {
                    let keyword = ["pub", "struct", "enum", "fn", "const", "type", "trait"]
                        .iter()
                        .any(|keyword| name == keyword);
                    if !keyword && !pending.is_empty() {
                        let entry = self.read.macro_names.entry(name.to_string()).or_default();
                        entry.texts.insert(squeeze(&pending.join(" ")));
                        entry.place = format!("{}:{}", self.file, name.span().start().line);
                        pending.clear();
                    }
                }
                TokenTree::Group(group) => self.macro_tokens(group.stream(), pending),
                TokenTree::Punct(_) | TokenTree::Literal(_) => {}
            }
        }
    }

    fn implementation(&mut self, prefix: &str, block: &syn::ItemImpl) {
        if block.trait_.is_some() {
            return;
        }
        let syn::Type::Path(owner) = block.self_ty.as_ref() else {
            return;
        };
        let Some(owner) = owner.path.segments.last() else {
            return;
        };
        let owner = format!("{prefix}{}", owner.ident);
        for item in &block.items {
            match item {
                syn::ImplItem::Fn(method) if is_public(&method.vis) => {
                    let name = &method.sig.ident;
                    self.put(
                        format!("{owner}::{name}"),
                        &method.attrs,
                        name.span().start().line,
                    );
                }
                syn::ImplItem::Const(constant) if is_public(&constant.vis) => {
                    let name = &constant.ident;
                    self.put(
                        format!("{owner}::{name}"),
                        &constant.attrs,
                        name.span().start().line,
                    );
                }
                _ => {}
            }
        }
    }

    fn enumeration(&mut self, prefix: &str, item: &syn::ItemEnum) {
        let owner = format!("{prefix}{}", item.ident);
        self.put(owner.clone(), &item.attrs, item.ident.span().start().line);
        for variant in &item.variants {
            let key = format!("{owner}::{}", variant.ident);
            self.put(
                key.clone(),
                &variant.attrs,
                variant.ident.span().start().line,
            );
            self.fields(&key, &variant.fields, true);
        }
    }

    fn trait_items(&mut self, prefix: &str, item: &syn::ItemTrait) {
        let owner = format!("{prefix}{}", item.ident);
        self.put(owner.clone(), &item.attrs, item.ident.span().start().line);
        for member in &item.items {
            let (name, attributes) = match member {
                syn::TraitItem::Fn(method) => (&method.sig.ident, &method.attrs),
                syn::TraitItem::Const(constant) => (&constant.ident, &constant.attrs),
                syn::TraitItem::Type(kind) => (&kind.ident, &kind.attrs),
                _ => continue,
            };
            self.put(
                format!("{owner}::{name}"),
                attributes,
                name.span().start().line,
            );
        }
    }

    fn item(&mut self, prefix: &str, item: &syn::Item) {
        match item {
            syn::Item::Struct(data) if is_public(&data.vis) && !is_test_only(&data.attrs) => {
                let key = format!("{prefix}{}", data.ident);
                self.put(key.clone(), &data.attrs, data.ident.span().start().line);
                self.fields(&key, &data.fields, false);
            }
            syn::Item::Enum(data) if is_public(&data.vis) => self.enumeration(prefix, data),
            syn::Item::Trait(data) if is_public(&data.vis) => self.trait_items(prefix, data),
            syn::Item::Type(data) if is_public(&data.vis) => {
                let name = &data.ident;
                self.put(
                    format!("{prefix}{name}"),
                    &data.attrs,
                    name.span().start().line,
                );
            }
            syn::Item::Const(data) if is_public(&data.vis) => {
                let name = &data.ident;
                self.put(
                    format!("{prefix}{name}"),
                    &data.attrs,
                    name.span().start().line,
                );
            }
            syn::Item::Fn(data) if is_public(&data.vis) && !is_test_only(&data.attrs) => {
                let name = &data.sig.ident;
                self.put(
                    format!("{prefix}{name}"),
                    &data.attrs,
                    name.span().start().line,
                );
            }
            syn::Item::Impl(block) => self.implementation(prefix, block),
            syn::Item::Mod(module) if !is_test_only(&module.attrs) => {
                if let Some((_, items)) = &module.content {
                    let prefix = format!("{prefix}{}::", module.ident);
                    for inner in items {
                        self.item(&prefix, inner);
                    }
                }
            }
            syn::Item::Macro(invocation) if invocation.ident.is_none() => {
                self.macro_tokens(invocation.mac.tokens.clone(), &mut Vec::new());
            }
            _ => {}
        }
    }
}

/// Reads every source file of one crate. `replaced`: (file name, text to find, its replacement) for a planted error.
fn read_crate(source: &Path, replaced: Option<(&str, &str, &str)>) -> Crate {
    let mut files: Vec<PathBuf> = fs::read_dir(source)
        .unwrap_or_else(|error| panic!("read {}: {error}", source.display()))
        .map(|entry| entry.expect("a source entry").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "rs"))
        .collect();
    files.sort();
    let mut read = Crate::default();
    for path in files {
        let file = path
            .file_name()
            .expect("a file name")
            .to_string_lossy()
            .into_owned();
        if file.ends_with("_tests.rs") {
            continue;
        }
        let mut text = fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        if let Some((name, find, replacement)) = replaced {
            if name == file {
                assert_eq!(
                    text.matches(find).count(),
                    1,
                    "the planted text stands one time: {find}"
                );
                text = text.replace(find, replacement);
            }
        }
        let tree = syn::parse_file(&text)
            .unwrap_or_else(|error| panic!("parse {}: {error}", path.display()));
        let prefix = match file.as_str() {
            "blocking_forms.rs" => "blocking::",
            "cli.rs" => "cli::",
            _ => "",
        };
        let mut reader = Reader {
            read: &mut read,
            file,
        };
        for item in &tree.items {
            reader.item(prefix, item);
        }
    }
    read
}

/// The name that an item macro would write for a key: the last part of the key.
fn leaf(key: &str) -> &str {
    key.rsplit([':', '.']).next().unwrap_or(key)
}

/// The number of compared names and one line for each name whose text differs.
fn compare(spec: &Crate, client: &Crate) -> (usize, Vec<String>) {
    let mut compared = 0;
    let mut differences = Vec::new();
    for (key, wanted) in &spec.items {
        // The macro table answers only for a key that the client has no item of: two items can share a last name.
        let Some(built) = client
            .items
            .get(key)
            .or_else(|| client.macro_names.get(leaf(key)))
        else {
            differences.push(format!("{key}: not in the client (spec {})", wanted.place));
            continue;
        };
        let texts = built.texts.clone();
        if wanted.texts.is_empty() && texts.is_empty() {
            continue;
        }
        compared += 1;
        if wanted.texts != texts {
            let what = if texts.is_empty() {
                "no text"
            } else if wanted.texts.is_empty() {
                "the spec has no text"
            } else {
                "another text"
            };
            differences.push(format!(
                "{key}: {what} (spec {}, client {})\n    SPEC: {:?}\n    CLIENT: {:?}",
                wanted.place, built.place, wanted.texts, texts
            ));
        }
    }
    for (name, wanted) in &spec.macro_names {
        compared += 1;
        // The client may write the name through a macro, or as items of that last name.
        let mut texts = client
            .macro_names
            .get(name)
            .map(|built| built.texts.clone())
            .unwrap_or_default();
        for (key, built) in &client.items {
            if leaf(key) == name {
                texts.extend(built.texts.iter().cloned());
            }
        }
        if !wanted.texts.is_subset(&texts) {
            differences.push(format!(
                "macro name {name}: another text or none (spec {})\n    SPEC: {:?}\n    CLIENT: {texts:?}",
                wanted.place, wanted.texts
            ));
        }
    }
    (compared, differences)
}

fn source(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative)
}

fn spec_crate() -> Crate {
    read_crate(&source("../../../../spec/rust/horsies/src"), None)
}

fn client_crate(replaced: Option<(&str, &str, &str)>) -> Crate {
    read_crate(&source("../../horsies/src"), replaced)
}

#[test]
fn every_public_name_carries_the_text_of_the_spec() {
    let (compared, differences) = compare(&spec_crate(), &client_crate(None));
    assert!(
        differences.is_empty(),
        "{} of {compared} names differ:\n{}",
        differences.len(),
        differences.join("\n")
    );
    println!("doc texts: {compared} names compared");
    assert!(
        compared >= MINIMUM_COMPARED_NAMES,
        "only {compared} names were compared"
    );
}

#[test]
fn a_removed_text_is_named() {
    let planted = client_crate(Some((
        "testing.rs",
        "    /// 1 to 1,000. A value outside the range is refused by `TestRuntime::run` (`CountOutOfRange`).\n",
        "",
    )));
    let (_, differences) = compare(&spec_crate(), &planted);
    assert!(
        differences
            .iter()
            .any(|line| line.starts_with("TestSettings::wake_up_crash_limit: no text")),
        "{differences:#?}"
    );
}

#[test]
fn a_changed_word_is_named() {
    let planted = client_crate(Some((
        "testing.rs",
        "A value outside the range is refused by",
        "A value outside the range is accepted by",
    )));
    let (_, differences) = compare(&spec_crate(), &planted);
    assert!(
        differences
            .iter()
            .any(|line| line.starts_with("TestSettings::wake_up_crash_limit: another text")),
        "{differences:#?}"
    );
}
