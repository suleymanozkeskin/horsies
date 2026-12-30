//! Source scan: a module of the core uses only its own layer and the layers below it.
//!
//! `fixtures/layers/modules.toml` gives each module its layer. A use is a path in the code (`crate::a::B`, `super::B`, a path that
//! starts with an imported module), a leaf of a `use` item, or a name that a glob import brings in. The scan follows each use to
//! the module that defines the item, through every re-export. So a re-export in a lower module does not hide an item of an
//! upper layer, and a re-export that a move left at the old place of an item does not count against its users.
//!
//! `fixtures/layers/known_upward_uses.txt` holds the uses that pointed up when the rule came. A use that is not in the list is
//! red, and so is a line of the list that the code does not need any more. The list only gets shorter.
//! `PERENNIAL_UPDATE_LAYERS=1` writes it from the source. It writes nothing when an item of an upper layer is new in the list:
//! such an item goes to a lower layer, or its user goes up.
//!
//! The scan reads the crate `perennial-core` only. Each module of another crate of the core has the layer of its crate, and the
//! compiler refuses a use of a crate above it.
//!
//! What the scan does not see: a method that is called on a value, and the names that a macro makes. Test code is not read.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{Delimiter, TokenStream, TokenTree};

use crate::production_sources::{production_sources, ProductionSource};

/// The most steps from a name to its definition: re-exports and glob imports together.
/// Tuning: a longer chain is reported by its last known place, and the rule judges that place.
const MAX_NAME_STEPS: usize = 32;

/// The layers of the core, from the lowest to the highest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Layer {
    Model,
    Telemetry,
    Db,
    Store,
    Operations,
    Durable,
    Worker,
    Core,
}

impl Layer {
    const ALL: [Self; 8] = [
        Self::Model,
        Self::Telemetry,
        Self::Db,
        Self::Store,
        Self::Operations,
        Self::Durable,
        Self::Worker,
        Self::Core,
    ];

    const fn text(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Telemetry => "telemetry",
            Self::Db => "db",
            Self::Store => "store",
            Self::Operations => "operations",
            Self::Durable => "durable",
            Self::Worker => "worker",
            Self::Core => "core",
        }
    }

    fn of_text(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|layer| layer.text() == text)
    }
}

/// The path of a module or of an item, from the root of the crate. The root is empty.
type ModulePath = Vec<String>;

fn path_of(text: &str) -> ModulePath {
    text.split("::").map(str::to_owned).collect()
}

/// The layer of each named module.
struct LayerMap(BTreeMap<ModulePath, Layer>);

impl LayerMap {
    /// Panics: a file that is not a table of module paths and layer names (the test cannot run).
    fn parse(text: &str) -> Self {
        let document: toml::Table = text.parse().expect("the layer file is TOML");
        let modules = document["modules"].as_table().expect("a table of modules");
        Self(
            modules
                .iter()
                .map(|(module, layer)| {
                    let layer = layer.as_str().and_then(Layer::of_text);
                    (
                        path_of(module),
                        layer.unwrap_or_else(|| panic!("`{module}` names no layer")),
                    )
                })
                .collect(),
        )
    }

    /// The layer of the nearest named module at or above `path`. The root of the crate is the highest layer.
    fn layer_of(&self, path: &[String]) -> Layer {
        (1..=path.len())
            .rev()
            .find_map(|length| self.0.get(&path[..length]).copied())
            .unwrap_or(Layer::Core)
    }
}

/// One token of a file, with the groups opened.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Word(String),
    /// `::`
    Separator,
    Open(Delimiter),
    Close(Delimiter),
    Mark(char),
    /// A literal, or the name of a lifetime.
    Other,
    /// `#[macro_export]`: the macro after it is named from the root of the crate.
    Exported,
}

/// The tokens of `stream` in one list. Every attribute but `macro_export` is left out: it uses no item.
fn flat(stream: TokenStream) -> Vec<Token> {
    let mut out = Vec::new();
    let mut open = vec![(stream.into_iter().peekable(), None)];
    while let Some((trees, delimiter)) = open.last_mut() {
        let Some(tree) = trees.next() else {
            if let Some(delimiter) = *delimiter {
                out.push(Token::Close(delimiter));
            }
            let _ended = open.pop();
            continue;
        };
        match tree {
            TokenTree::Group(group) => {
                out.push(Token::Open(group.delimiter()));
                open.push((
                    group.stream().into_iter().peekable(),
                    Some(group.delimiter()),
                ));
            }
            TokenTree::Ident(word) => out.push(Token::Word(word.to_string())),
            TokenTree::Literal(_) => out.push(Token::Other),
            TokenTree::Punct(mark) => match (mark.as_char(), trees.peek()) {
                (':', Some(TokenTree::Punct(next))) if next.as_char() == ':' => {
                    let _second = trees.next();
                    out.push(Token::Separator);
                }
                ('\'', Some(TokenTree::Ident(_))) => {
                    let _name = trees.next();
                    out.push(Token::Other);
                }
                ('#', Some(TokenTree::Group(group))) if group.delimiter() == Delimiter::Bracket => {
                    if group.stream().to_string() == "macro_export" {
                        out.push(Token::Exported);
                    }
                    let _attribute = trees.next();
                }
                (other, _) => out.push(Token::Mark(other)),
            },
        }
    }
    out
}

/// The index after the group that opens at `at`.
fn group_end(tokens: &[Token], at: usize) -> usize {
    let mut depth = 0_usize;
    for (index, token) in tokens.iter().enumerate().skip(at) {
        match token {
            Token::Open(_) => depth += 1,
            Token::Close(_) => {
                depth -= 1;
                if depth == 0 {
                    return index + 1;
                }
            }
            Token::Word(_) | Token::Separator | Token::Mark(_) | Token::Other | Token::Exported => {
            }
        }
    }
    tokens.len()
}

/// One leaf of a `use` item.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Import {
    /// `path` under the name `name`.
    Named { name: String, path: ModulePath },
    /// Every name of the module `path`.
    Glob { path: ModulePath },
}

/// The leaves of the `use` tree that starts at `at`, and the index after its `;`.
fn imports_at(tokens: &[Token], mut at: usize) -> (Vec<Import>, usize) {
    let mut found = Vec::new();
    let mut prefixes: Vec<ModulePath> = Vec::new();
    let mut path = ModulePath::new();
    let mut renamed = None;
    let mut leaf_open = false;
    while at < tokens.len() {
        let ends_leaf = matches!(&tokens[at], Token::Mark(',' | ';') | Token::Close(_));
        if ends_leaf && leaf_open {
            found.push(named_import(&path, renamed.take()));
            leaf_open = false;
        }
        match &tokens[at] {
            Token::Mark(';') => return (found, at + 1),
            Token::Mark('*') => found.push(Import::Glob { path: path.clone() }),
            Token::Mark(',') => path = prefixes.last().cloned().unwrap_or_default(),
            Token::Open(_) => {
                prefixes.push(path.clone());
                leaf_open = false;
            }
            Token::Close(_) => {
                let _group = prefixes.pop();
            }
            Token::Word(word) if word == "as" => {
                if let Some(Token::Word(name)) = tokens.get(at + 1) {
                    renamed = Some(name.clone());
                }
                at += 1;
            }
            Token::Word(word) => {
                path.push(word.clone());
                leaf_open = true;
            }
            Token::Separator => leaf_open = false,
            Token::Mark(_) | Token::Other | Token::Exported => {}
        }
        at += 1;
    }
    (found, at)
}

/// The import of `path`; `a::{self}` imports `a`.
fn named_import(path: &[String], renamed: Option<String>) -> Import {
    let path = match path {
        [module @ .., last] if last == "self" && !module.is_empty() => module.to_vec(),
        whole => whole.to_vec(),
    };
    let name = renamed.unwrap_or_else(|| path.last().cloned().unwrap_or_default());
    Import::Named { name, path }
}

/// What one module defines, imports and names.
#[derive(Debug, Default)]
struct Module {
    items: BTreeSet<String>,
    children: BTreeSet<String>,
    imports: HashMap<String, ModulePath>,
    globs: Vec<ModulePath>,
    /// Each path of the code and each leaf of an import, as it is written.
    paths: BTreeSet<ModulePath>,
    /// Each name of the code that is no part of a path.
    words: BTreeSet<String>,
}

impl Module {
    fn add_import(&mut self, import: Import) {
        match import {
            Import::Named { name, path } => {
                let _new = self.paths.insert(path.clone());
                let _first = self.imports.entry(name).or_insert(path);
            }
            Import::Glob { path } => self.globs.push(path),
        }
    }
}

/// The modules of the core, by path, and the macros that every module names from the root.
#[derive(Debug, Default)]
struct Tree {
    modules: BTreeMap<ModulePath, Module>,
    exported_macros: BTreeMap<String, ModulePath>,
}

/// The module path of the file `relative` under `src/`.
fn module_of_file(relative: &str) -> ModulePath {
    let stem = relative.strip_suffix(".rs").unwrap_or(relative);
    let stem = stem.strip_suffix("/mod").unwrap_or(stem);
    match stem {
        "lib" => ModulePath::new(),
        module => module.split('/').map(str::to_owned).collect(),
    }
}

/// A part of a file that waits for its read: the module and its tokens.
type Unread = (ModulePath, Vec<Token>);

impl Tree {
    fn read(sources: Vec<ProductionSource>) -> Self {
        let mut tree = Self::default();
        let mut unread: Vec<Unread> = sources
            .into_iter()
            .map(|source| (module_of_file(&source.relative), flat(source.tokens)))
            .collect();
        while let Some((path, tokens)) = unread.pop() {
            let inner = tree.read_module(&path, &tokens);
            unread.extend(inner);
        }
        tree
    }

    /// Reads the tokens of one module and gives its inline modules back.
    fn read_module(&mut self, path: &ModulePath, tokens: &[Token]) -> Vec<Unread> {
        let mut inner = Vec::new();
        let module = self.modules.entry(path.clone()).or_default();
        let mut depth = 0_usize;
        let mut at = 0;
        while at < tokens.len() {
            match &tokens[at] {
                Token::Open(_) => depth += 1,
                Token::Close(_) => depth -= 1,
                Token::Word(word) => {
                    let next = tokens.get(at + 1);
                    if word == "use" && matches!(next, Some(Token::Word(_) | Token::Separator)) {
                        let (imports, end) = imports_at(tokens, at + 1);
                        imports.into_iter().for_each(|one| module.add_import(one));
                        at = end;
                        continue;
                    }
                    if let (0, "mod", Some(Token::Word(name))) = (depth, word.as_str(), next) {
                        let _new = module.children.insert(name.clone());
                        if matches!(tokens.get(at + 2), Some(Token::Open(_))) {
                            let end = group_end(tokens, at + 2);
                            let mut child = path.clone();
                            child.push(name.clone());
                            inner.push((child, tokens[at + 3..end - 1].to_vec()));
                            at = end;
                        } else {
                            at += 3;
                        }
                        continue;
                    }
                    if let Some(name) = defined_name(tokens, at, depth) {
                        let _new = module.items.insert(name.to_owned());
                        at += 2;
                        continue;
                    }
                    at = name_path(module, tokens, at);
                    continue;
                }
                Token::Exported => {
                    if let Some(name) = defined_name(tokens, at + 1, depth) {
                        let _other = self.exported_macros.insert(name.to_owned(), path.clone());
                    }
                }
                Token::Separator | Token::Mark(_) | Token::Other => {}
            }
            at += 1;
        }
        inner
    }
}

/// The name of the item whose keyword is at `at`. An item inside a macro call counts for the module: the macro makes it there.
fn defined_name(tokens: &[Token], at: usize, depth: usize) -> Option<&str> {
    const KEYWORDS: [&str; 8] = [
        "fn", "struct", "enum", "trait", "type", "const", "static", "union",
    ];
    let (Token::Word(keyword), Some(Token::Word(name))) = (&tokens[at], tokens.get(at + 1)) else {
        return match tokens.get(at..at + 3)? {
            [Token::Word(word), Token::Mark('!'), Token::Word(name)] if word == "macro_rules" => {
                Some(name)
            }
            _ => None,
        };
    };
    let defines = depth <= 1 && KEYWORDS.contains(&keyword.as_str());
    let modifier = matches!(name.as_str(), "fn" | "async" | "unsafe" | "extern" | "mut");
    (defines && !modifier).then_some(name)
}

/// Adds the path or the name at `at` to `module`, and gives the index after it.
fn name_path(module: &mut Module, tokens: &[Token], at: usize) -> usize {
    let mut path = ModulePath::new();
    let mut end = at;
    while let Some(Token::Word(word)) = tokens.get(end) {
        path.push(word.clone());
        end += 1;
        match (tokens.get(end), tokens.get(end + 1)) {
            (Some(Token::Separator), Some(Token::Word(_))) => end += 1,
            _ => break,
        }
    }
    let before = at.checked_sub(1).map(|index| &tokens[index]);
    let is_member = matches!(before, Some(Token::Mark('.') | Token::Separator));
    match (is_member, path.as_slice()) {
        (true, _) => {}
        (false, [word]) => {
            let _new = module.words.insert(word.clone());
        }
        (false, _) => {
            let _new = module.paths.insert(path);
        }
    }
    end
}

/// Where a path of the code leads.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    Module(ModulePath),
    /// An item, by the path of the module that defines it and its name.
    Item(ModulePath),
}

impl Target {
    fn into_path(self) -> ModulePath {
        match self {
            Self::Module(path) | Self::Item(path) => path,
        }
    }
}

fn joined(module: &[String], name: &str) -> ModulePath {
    let mut path = module.to_vec();
    path.push(name.to_owned());
    path
}

impl Tree {
    /// The target of `name` in the scope of `module`; none for a name of another crate, of the prelude or of a function body.
    fn lookup(&self, module: &[String], name: &str, steps: usize) -> Option<Target> {
        let scope = self.modules.get(module)?;
        if scope.items.contains(name) {
            return Some(Target::Item(joined(module, name)));
        }
        if scope.children.contains(name) {
            return Some(Target::Module(joined(module, name)));
        }
        let steps = steps.checked_sub(1)?;
        if let Some(path) = scope.imports.get(name) {
            let own_name = matches!(path.as_slice(), [only] if only == name);
            return if own_name {
                None
            } else {
                self.resolve(module, path, steps)
            };
        }
        scope
            .globs
            .iter()
            .find_map(|glob| match self.resolve(module, glob, steps)? {
                Target::Module(from) if from != module => self.lookup(&from, name, steps),
                Target::Module(_) | Target::Item(_) => None,
            })
    }

    /// The target of `path` as `module` writes it.
    fn resolve(&self, module: &[String], path: &[String], steps: usize) -> Option<Target> {
        let (first, mut rest) = path.split_first()?;
        let mut target = match first.as_str() {
            "crate" | "perennial_core" => Target::Module(ModulePath::new()),
            "self" => Target::Module(module.to_vec()),
            "super" => {
                let ups = 1 + rest.iter().take_while(|word| *word == "super").count();
                rest = &rest[ups - 1..];
                Target::Module(module[..module.len().checked_sub(ups)?].to_vec())
            }
            name => self.lookup(module, name, steps)?,
        };
        for name in rest {
            let Target::Module(inside) = &target else {
                return Some(target);
            };
            target = match self.lookup(inside, name, steps) {
                Some(found) => found,
                None => match self.exported_macros.get(name) {
                    Some(owner) if inside.is_empty() => Target::Item(joined(owner, name)),
                    Some(_) | None => return Some(Target::Item(joined(inside, name))),
                },
            };
        }
        Some(target)
    }

    /// The targets of every use of `path`, the module `module`.
    fn uses_of<'a>(
        &'a self,
        path: &'a ModulePath,
        module: &'a Module,
    ) -> impl Iterator<Item = ModulePath> + 'a {
        let written = module
            .paths
            .iter()
            .filter_map(|used| self.resolve(path, used, MAX_NAME_STEPS));
        let by_glob = module
            .words
            .iter()
            .filter(|word| {
                !module.globs.is_empty()
                    && !module.items.contains(*word)
                    && !module.imports.contains_key(*word)
            })
            .filter_map(|word| self.lookup(path, word, MAX_NAME_STEPS));
        written.chain(by_glob).map(Target::into_path)
    }
}

/// One use of an item of an upper layer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct UpwardUse {
    user: String,
    user_layer: Layer,
    item: String,
    item_layer: Layer,
}

impl fmt::Display for UpwardUse {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            user,
            user_layer,
            item,
            item_layer,
        } = self;
        let (user_layer, item_layer) = (user_layer.text(), item_layer.text());
        write!(out, "{user_layer} {user} -> {item_layer} {item}")
    }
}

fn upward_uses(tree: &Tree, layers: &LayerMap) -> BTreeSet<UpwardUse> {
    let mut found = BTreeSet::new();
    for (path, module) in &tree.modules {
        let user_layer = layers.layer_of(path);
        for item in tree.uses_of(path, module) {
            let item_layer = layers.layer_of(&item);
            if item_layer > user_layer {
                let _new = found.insert(UpwardUse {
                    user: path.join("::"),
                    user_layer,
                    item: item.join("::"),
                    item_layer,
                });
            }
        }
    }
    found
}

/// The difference between the code and the list of the known uses.
#[derive(Debug, PartialEq, Eq)]
struct Judgement {
    /// Uses of the code that the list does not have.
    new: Vec<String>,
    /// Lines of the list that the code does not need.
    gone: Vec<String>,
}

fn judge(found: &BTreeSet<String>, known: &BTreeSet<String>) -> Judgement {
    Judgement {
        new: found.difference(known).cloned().collect(),
        gone: known.difference(found).cloned().collect(),
    }
}

/// The lines of `found` whose item no line of `known` has.
fn new_items(found: &BTreeSet<String>, known: &BTreeSet<String>) -> Vec<String> {
    let item_of = |line: &str| line.split(" -> ").nth(1).map(str::to_owned);
    let items: BTreeSet<_> = known.iter().map(|line| item_of(line)).collect();
    found
        .iter()
        .filter(|line| !items.contains(&item_of(line)))
        .cloned()
        .collect()
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/layers")
        .join(name)
}

fn read_fixture(name: &str) -> String {
    let path = fixture(name);
    fs::read_to_string(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

fn core_tree() -> Tree {
    Tree::read(production_sources(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
    ))
}

const KNOWN: &str = "known_upward_uses.txt";

#[test]
fn a_module_uses_only_its_own_layer_and_the_layers_below() {
    let layers = LayerMap::parse(&read_fixture("modules.toml"));
    let found: BTreeSet<String> = upward_uses(&core_tree(), &layers)
        .iter()
        .map(UpwardUse::to_string)
        .collect();
    let known: BTreeSet<String> = read_fixture(KNOWN).lines().map(str::to_owned).collect();
    if std::env::var_os("PERENNIAL_UPDATE_LAYERS").is_some() {
        let new = new_items(&found, &known);
        assert!(
            new.is_empty(),
            "these uses name an item of an upper layer that is new in the list:\n{}",
            new.join("\n")
        );
        let text: String = found.iter().map(|line| format!("{line}\n")).collect();
        fs::write(fixture(KNOWN), text).expect("write the list of the known uses");
        return;
    }
    let Judgement { new, gone } = judge(&found, &known);
    assert!(
        new.is_empty() && gone.is_empty(),
        "uses that point up and are not known:\n{}\nlines of {KNOWN} that the code does not need any more \
         (PERENNIAL_UPDATE_LAYERS=1 removes them):\n{}",
        new.join("\n"),
        gone.join("\n")
    );
}

#[test]
fn the_layer_file_names_each_top_level_module_and_no_other() {
    let layers = LayerMap::parse(&read_fixture("modules.toml"));
    let tree = core_tree();
    let without_a_layer: Vec<_> = tree
        .modules
        .keys()
        .filter(|path| path.len() == 1 && !layers.0.contains_key(*path))
        .collect();
    assert!(
        without_a_layer.is_empty(),
        "these modules have no line in modules.toml: {without_a_layer:?}"
    );
    let without_a_module: Vec<_> = layers
        .0
        .keys()
        .filter(|path| !tree.modules.contains_key(*path))
        .collect();
    assert!(
        without_a_module.is_empty(),
        "these lines of modules.toml name no module of the library: {without_a_module:?}"
    );
}

/// The upward uses of a core of three modules: `low` in the store, `high` in the worker, `middle` in the operations layer.
fn uses_in(low: &str, high: &str, middle: &str) -> Vec<String> {
    let file = |relative: &str, text: &str| ProductionSource {
        relative: relative.to_owned(),
        tokens: TokenStream::from_str(text).expect("Rust tokens"),
    };
    let tree = Tree::read(vec![
        file("lib.rs", "mod low; mod high; mod middle;"),
        file("low.rs", low),
        file("high/mod.rs", high),
        file("middle.rs", middle),
    ]);
    let layers =
        LayerMap::parse("[modules]\nlow = \"store\"\nhigh = \"worker\"\nmiddle = \"operations\"\n");
    upward_uses(&tree, &layers)
        .iter()
        .map(UpwardUse::to_string)
        .collect()
}

const HIGH: &str = "pub struct Pass; pub mod inner { pub fn run() {} }";

#[test]
fn a_use_that_points_up_is_found_in_each_form() {
    let pass = "store low -> worker high::Pass";
    let run = "store low -> worker high::inner::run";
    for (low, expected) in [
        ("use crate::high::Pass;", vec![pass]),
        (
            "use crate::high::{inner::run as start, Pass};",
            vec![pass, run],
        ),
        ("fn f() { let _pass = crate::high::Pass; }", vec![pass]),
        ("fn f() { use super::high::Pass; }", vec![pass]),
        (
            "mod part { fn f(_: super::super::high::Pass) {} }",
            vec!["store low::part -> worker high::Pass"],
        ),
        (
            "macro_rules! made { () => { $crate::high::Pass } }",
            vec![pass],
        ),
        (
            "use crate::high::inner; fn f() { inner::run() }",
            vec!["store low -> worker high::inner", run],
        ),
        ("use crate::high::*; fn f(_: Pass) {}", vec![pass]),
    ] {
        assert_eq!(uses_in(low, HIGH, ""), expected, "{low}");
    }
}

#[test]
fn a_re_export_in_a_lower_module_does_not_hide_the_item() {
    let found = uses_in(
        "pub use crate::middle::Pass as Hidden; fn f(_: Hidden) {}",
        HIGH,
        "pub(crate) use crate::high::*;",
    );
    assert_eq!(found, ["store low -> worker high::Pass"]);
}

#[test]
fn a_re_export_at_the_old_place_of_a_moved_item_is_no_use_that_points_up() {
    let found = uses_in(
        "pub struct Moved; fn f(_: crate::high::Moved) {}",
        "pub(crate) use crate::low::Moved;",
        "use crate::high::Moved;",
    );
    assert_eq!(found, [""; 0]);
}

#[test]
fn a_name_of_the_code_that_is_no_use_is_not_counted() {
    let found = uses_in(
        "/// See `crate::high::Pass`.\nstruct Own; fn f(own: Own) { own.high.Pass; std::high::Pass; \"crate::high::Pass\"; }",
        HIGH,
        "",
    );
    assert_eq!(found, [""; 0]);
}

#[test]
fn the_list_of_the_known_uses_only_gets_shorter() {
    let set = |lines: &[&str]| -> BTreeSet<String> {
        lines.iter().map(|line| (*line).to_owned()).collect()
    };
    let known = set(&["store a -> worker x::A", "store b -> worker x::B"]);
    let found = set(&[
        "store a -> worker x::A",
        "store c -> worker x::B",
        "store c -> worker x::C",
    ]);
    assert_eq!(
        judge(&found, &known),
        Judgement {
            new: vec![
                "store c -> worker x::B".to_owned(),
                "store c -> worker x::C".to_owned()
            ],
            gone: vec!["store b -> worker x::B".to_owned()],
        }
    );
    assert_eq!(new_items(&found, &known), ["store c -> worker x::C"]);
}
