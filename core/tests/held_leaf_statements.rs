//! Source scan: each statement that a connection holds prepared for a leaf has its entries in
//! the list that sets the bound of the held statements.
//!
//! A connection holds a statement that names a leaf prepared after its first use
//! (`PooledConnection::query_leaf`), and it holds at most `LEAF_STATEMENTS_OF_A_CONNECTION`
//! of them. That bound is a multiple of the length of `HELD_LEAF_STATEMENT_TEXTS` in
//! `src/db/leaf_statements.rs`. A held statement that the list does not hold makes the bound
//! too small: a connection at the bound then closes a statement that it still uses, and
//! prepares it again at its next use.
//!
//! The scan reads the name at each place of the production code that gives one to a held
//! statement:
//!
//! - the third argument of a call of `query_leaf_on`, `read_leaf_on`, `query_leaf_in` or
//!   `execute_leaf_in`;
//! - the first argument of a call of a method `query_leaf` with five arguments (a
//!   transaction) or six (a connection, which also takes what the commit shows). The method of a read connection of the
//!   durable context has three, and its name is the field of its `LeafRead`;
//! - the field `label` of a `LeafRead` of the durable context;
//! - the field `statement` of a `WritesWithTheEnd`.
//!
//! A name is a string literal, or a constant of the same file whose value is one. A function
//! of [`PASSES_A_NAME_ON`] takes the name from its caller. The names that the scan reads and
//! the names of the list must be the same set. A name outside the list is a held statement
//! that the bound does not count. A name of the list that no place gives is the entry of a
//! statement that is gone.
//!
//! What the scan does not see: how many forms the text of one statement has for one leaf. A
//! statement with two forms stands twice in the list.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::str::FromStr;

use proc_macro2::{Delimiter, Ident, Literal, TokenStream, TokenTree};

use crate::core_crates::production_sources_of_the_core;
use crate::production_sources::{without_test_items, ProductionSource};

/// The file of the list, below `src/`.
const LIST_FILE: &str = "db/leaf_statements.rs";

/// The list of the held statement texts in [`LIST_FILE`].
const LIST: &str = "HELD_LEAF_STATEMENT_TEXTS";

/// What a failed scan tells its reader.
const RULE: &str = "A statement that a connection holds prepared for a leaf has one entry for \
     each form of its text in HELD_LEAF_STATEMENT_TEXTS (core/db/src/db/leaf_statements.rs): the \
     bound of the held statements of a connection is a multiple of the length of that list. \
     Give a new held statement its entries there, and take away the entries of a statement \
     that is gone. The test beside the list and the docs page internals/performance.md state \
     the numbers.";

/// The functions that take the name of the statement as their third argument.
const NAME_IS_THE_THIRD_ARGUMENT: [&str; 4] = [
    "execute_leaf_in",
    "query_leaf_in",
    "query_leaf_on",
    "read_leaf_on",
];

/// The method that holds a statement.
const METHOD: &str = "query_leaf";

/// The pipelined begin-and-leaf method on [`PooledConnection`]. Its second
/// argument is the statement name.
const PIPELINE_METHOD: &str = "begin_and_query_leaf";

/// The arguments of [`PIPELINE_METHOD`]: isolation, name, query tuple, deadline.
const ARGUMENTS_OF_PIPELINE_METHOD: usize = 4;

/// The arguments of [`METHOD`] of a transaction. The first one is the name.
const ARGUMENTS_OF_A_TRANSACTION: usize = 5;

/// The arguments of [`METHOD`] of a connection. The first one is the name, and the second
/// one says what the commit of the run shows.
const ARGUMENTS_OF_A_CONNECTION: usize = 6;

/// The arguments of [`METHOD`] of a read connection of the durable context: a log, a
/// `LeafRead` and a deadline. The name is the field of the `LeafRead`.
const ARGUMENTS_WITH_A_LEAF_READ: usize = 3;

/// How deep the walk follows the groups of a file. The production sources nest 12 deep. The
/// value is the bound of this scan alone: a larger one lets the walk use more stack, and no
/// answer of the scan depends on it. A deeper file fails the scan; it is not left out.
const DEEPEST_NESTING: usize = 64;

/// The files below `src/` that can name a type.
#[derive(Debug, Clone, Copy)]
enum Reach {
    /// Every file: the type is public in the crate.
    EveryFile,
    /// The files whose path begins with this text: the type is private to that module.
    Below(&'static str),
}

impl Reach {
    fn holds(self, file: &str) -> bool {
        match self {
            Self::EveryFile => true,
            Self::Below(module) => file.starts_with(module),
        }
    }
}

/// A type whose value carries the name of a held statement in a field.
#[derive(Debug, Clone, Copy)]
struct NameField {
    of: &'static str,
    field: &'static str,
    reach: Reach,
}

/// `LeafRead` is the read of the durable context (`context_database.rs`). Another module has
/// a type of the same name whose statement is not held.
const NAME_FIELDS: [NameField; 2] = [
    NameField {
        of: "LeafRead",
        field: "label",
        reach: Reach::Below("durable/"),
    },
    NameField {
        of: "WritesWithTheEnd",
        field: "statement",
        reach: Reach::EveryFile,
    },
];

/// The functions that take the name from their caller, as `<file>::<function>`.
const PASSES_A_NAME_ON: [&str; 8] = [
    "broker/core_rows.rs::execute_leaf_in",
    "broker/core_rows.rs::query_leaf_in",
    "broker/core_rows.rs::query_leaf_on",
    "broker/core_rows.rs::read_leaf_on",
    "broker/terminalization.rs::end_direct_step_task_with_writes_in_tx",
    "db/transaction.rs::begin_and_query_leaf",
    "db/transaction.rs::query_leaf",
    "durable/context_database.rs::query_leaf",
];

/// The string constants of one block, by their names.
type Constants = BTreeMap<String, String>;

/// What the scan read in the production code.
#[derive(Debug, Default)]
struct Reading {
    /// The names that the code gives to a held statement, each with its places as
    /// `<file>:<line>`.
    names: BTreeMap<String, Vec<String>>,
    /// The functions of [`PASSES_A_NAME_ON`] that passed a name on.
    passed_on: BTreeSet<String>,
    /// The places whose name the scan cannot read, as `<file>:<line>`.
    unreadable: Vec<String>,
}

/// The entries of the list, when the scan met its file.
#[derive(Debug, Default)]
enum ListOfTheBound {
    #[default]
    NotMet,
    Entries(Vec<String>),
}

/// What the scan of some sources gives.
#[derive(Debug, Default)]
struct Scanned {
    reading: Reading,
    list: ListOfTheBound,
}

/// Where the walk is.
#[derive(Debug, Clone, Copy)]
struct Place<'a> {
    /// The file, below `src/`.
    file: &'a str,
    /// The function whose body holds the tokens.
    function: Option<&'a str>,
    /// The number of groups around the tokens.
    nesting: usize,
}

/// What a group gives to a held statement.
enum NamePlace<'a> {
    /// Nothing: the group is no place of a name.
    NoPlace,
    /// The tokens of the name.
    Gives(&'a [TokenTree]),
    /// The group is a place of a name, and it has no part where the name stands.
    NoName,
}

fn is_punct(token: &TokenTree, mark: char) -> bool {
    matches!(token, TokenTree::Punct(punct) if punct.as_char() == mark)
}

fn is_word(token: &TokenTree, word: &str) -> bool {
    matches!(token, TokenTree::Ident(ident) if ident == word)
}

/// The decoded text of `literal` when it is a string literal.
fn text_of(literal: &Literal) -> Option<String> {
    match syn::Lit::new(literal.clone()) {
        syn::Lit::Str(text) => Some(text.value()),
        _ => None,
    }
}

/// The string constants that `tokens` declare themselves: `const NAME: <type> = "text";`.
fn constants_of(tokens: &[TokenTree]) -> Constants {
    let mut found = Constants::new();
    for (at, token) in tokens.iter().enumerate() {
        let [_, TokenTree::Ident(name), colon, rest @ ..] = &tokens[at..] else {
            continue;
        };
        if !is_word(token, "const") || !is_punct(colon, ':') {
            continue;
        }
        let Some(value_at) = rest
            .iter()
            .position(|each| is_punct(each, '=') || is_punct(each, ';'))
        else {
            continue;
        };
        match &rest[value_at..] {
            [mark, TokenTree::Literal(literal), end, ..]
                if is_punct(mark, '=') && is_punct(end, ';') =>
            {
                if let Some(text) = text_of(literal) {
                    let _hidden = found.insert(name.to_string(), text);
                }
            }
            _ => {}
        }
    }
    found
}

/// The parts of `inner` between its commas. A comma at the end begins no part.
fn parts_of(inner: &[TokenTree]) -> Vec<&[TokenTree]> {
    let mut parts: Vec<&[TokenTree]> = inner.split(|token| is_punct(token, ',')).collect();
    if parts.last().is_some_and(|last| last.is_empty()) {
        let _after_the_last_comma = parts.pop();
    }
    parts
}

/// What the arguments `inner` of a call of `callee` give. `before_callee` is the token before
/// the name of the callee.
fn call_place<'a>(
    callee: &Ident,
    before_callee: Option<&TokenTree>,
    inner: &'a [TokenTree],
) -> NamePlace<'a> {
    if NAME_IS_THE_THIRD_ARGUMENT
        .iter()
        .any(|function| callee == function)
    {
        // The definition of the function is no call of it.
        if before_callee.is_some_and(|token| is_word(token, "fn")) {
            return NamePlace::NoPlace;
        }
        return parts_of(inner)
            .get(2)
            .copied()
            .map_or(NamePlace::NoName, NamePlace::Gives);
    }
    if callee == METHOD && before_callee.is_some_and(|token| is_punct(token, '.')) {
        let arguments = parts_of(inner);
        return match arguments.len() {
            ARGUMENTS_OF_A_TRANSACTION | ARGUMENTS_OF_A_CONNECTION => {
                NamePlace::Gives(arguments[0])
            }
            ARGUMENTS_WITH_A_LEAF_READ => NamePlace::NoPlace,
            _ => NamePlace::NoName,
        };
    }
    if callee == PIPELINE_METHOD && before_callee.is_some_and(|token| is_punct(token, '.')) {
        let arguments = parts_of(inner);
        return match arguments.len() {
            ARGUMENTS_OF_PIPELINE_METHOD => NamePlace::Gives(arguments[1]),
            _ => NamePlace::NoName,
        };
    }
    NamePlace::NoPlace
}

/// What the fields `inner` of a value of the type `of` give in `file`. `before_type` is the
/// token before the name of the type.
fn field_place<'a>(
    of: &Ident,
    before_type: Option<&TokenTree>,
    inner: &'a [TokenTree],
    file: &str,
) -> NamePlace<'a> {
    let Some(carrier) = NAME_FIELDS
        .iter()
        .find(|carrier| of == carrier.of && carrier.reach.holds(file))
    else {
        return NamePlace::NoPlace;
    };
    // The definition of the type and the block of an `impl` of it are no values.
    let is_no_value = before_type.is_some_and(|token| {
        ["struct", "impl", "for"]
            .iter()
            .any(|word| is_word(token, word))
    });
    if is_no_value {
        return NamePlace::NoPlace;
    }
    parts_of(inner)
        .into_iter()
        .find_map(|member| match member {
            [TokenTree::Ident(field), colon, value @ ..]
                if field == carrier.field && is_punct(colon, ':') =>
            {
                Some(value)
            }
            [TokenTree::Ident(field)] if field == carrier.field => Some(member),
            _ => None,
        })
        .map_or(NamePlace::NoName, NamePlace::Gives)
}

/// What the group `inner` with `delimiter` gives in `file`, after the word `word`.
fn name_place<'a>(
    word: &Ident,
    before_word: Option<&TokenTree>,
    (delimiter, inner): (Delimiter, &'a [TokenTree]),
    file: &str,
) -> NamePlace<'a> {
    match delimiter {
        Delimiter::Parenthesis => call_place(word, before_word, inner),
        Delimiter::Brace => field_place(word, before_word, inner, file),
        Delimiter::Bracket | Delimiter::None => NamePlace::NoPlace,
    }
}

/// The name that `tokens` are: a string literal, or a string constant of `scopes`, whose
/// innermost block is the last one.
fn name_of(tokens: &[TokenTree], scopes: &[Constants]) -> Option<String> {
    match tokens {
        [TokenTree::Literal(literal)] => text_of(literal),
        [TokenTree::Ident(constant)] => {
            let constant = constant.to_string();
            scopes
                .iter()
                .rev()
                .find_map(|scope| scope.get(&constant))
                .cloned()
        }
        _ => None,
    }
}

impl Reading {
    /// Takes the name that `tokens` are at `place`, on `line`.
    fn take(&mut self, tokens: &[TokenTree], scopes: &[Constants], place: Place<'_>, line: usize) {
        if let Some(name) = name_of(tokens, scopes) {
            self.names
                .entry(name)
                .or_default()
                .push(format!("{}:{line}", place.file));
            return;
        }
        let passing = place
            .function
            .map(|function| format!("{}::{function}", place.file));
        match passing {
            Some(function) if PASSES_A_NAME_ON.contains(&function.as_str()) => {
                let _new = self.passed_on.insert(function);
            }
            Some(_) | None => self.unreadable.push(format!("{}:{line}", place.file)),
        }
    }
}

/// Takes the name that the group at `at` of `tokens` gives, when the word before the group
/// makes it a place of a name.
fn read_name_of_group(
    tokens: &[TokenTree],
    at: usize,
    group: (Delimiter, &[TokenTree]),
    place: Place<'_>,
    scopes: &[Constants],
    reading: &mut Reading,
) {
    let Some(TokenTree::Ident(word)) = at.checked_sub(1).and_then(|before| tokens.get(before))
    else {
        return;
    };
    let before_word = at.checked_sub(2).and_then(|before| tokens.get(before));
    let line = word.span().start().line;
    match name_place(word, before_word, group, place.file) {
        NamePlace::NoPlace => {}
        NamePlace::Gives(name) => reading.take(name, scopes, place, line),
        NamePlace::NoName => reading.unreadable.push(format!("{}:{line}", place.file)),
    }
}

/// Reads the tokens `inner` of a group at `inside`. A block has string constants of its own.
fn read_inside(
    inner: &[TokenTree],
    delimiter: Delimiter,
    inside: Place<'_>,
    scopes: &mut Vec<Constants>,
    reading: &mut Reading,
) {
    match delimiter {
        Delimiter::Brace => {
            scopes.push(constants_of(inner));
            read(inner, inside, scopes, reading);
            let _left = scopes.pop();
        }
        Delimiter::Parenthesis | Delimiter::Bracket | Delimiter::None => {
            read(inner, inside, scopes, reading);
        }
    }
}

/// Reads the names that `tokens` give at `place`. `scopes` holds the string constants of the
/// blocks around the tokens, innermost last.
///
/// Panics: the groups nest deeper than [`DEEPEST_NESTING`].
fn read(
    tokens: &[TokenTree],
    place: Place<'_>,
    scopes: &mut Vec<Constants>,
    reading: &mut Reading,
) {
    assert!(
        place.nesting <= DEEPEST_NESTING,
        "{}: its groups nest deeper than the scan follows",
        place.file
    );
    // The function whose signature the walk has read, up to its body.
    let mut begun: Option<String> = None;
    for (at, token) in tokens.iter().enumerate() {
        match token {
            TokenTree::Ident(word) if word == "fn" => {
                if let Some(TokenTree::Ident(name)) = tokens.get(at + 1) {
                    begun = Some(name.to_string());
                }
            }
            TokenTree::Punct(punct) if punct.as_char() == ';' => begun = None,
            TokenTree::Group(group) => {
                let inner: Vec<TokenTree> = group.stream().into_iter().collect();
                read_name_of_group(
                    tokens,
                    at,
                    (group.delimiter(), inner.as_slice()),
                    place,
                    scopes,
                    reading,
                );
                let body_of = match group.delimiter() {
                    Delimiter::Brace => begun.take(),
                    Delimiter::Parenthesis | Delimiter::Bracket | Delimiter::None => None,
                };
                let inside = Place {
                    file: place.file,
                    function: body_of.as_deref().or(place.function),
                    nesting: place.nesting + 1,
                };
                read_inside(&inner, group.delimiter(), inside, scopes, reading);
            }
            TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_) => {}
        }
    }
}

/// The entries of the list [`LIST`] in the tokens of its file, in the order of the file.
///
/// Panics: the file has no such list, or an entry is no string literal.
fn entries_of_the_list(tokens: &[TokenTree]) -> Vec<String> {
    let start = tokens
        .windows(2)
        .position(
            |pair| matches!(pair, [word, name] if is_word(word, "const") && is_word(name, LIST)),
        )
        .unwrap_or_else(|| panic!("{LIST_FILE} has no list {LIST}"));
    let entries = tokens[start..]
        .iter()
        .skip_while(|token| !is_punct(token, '='))
        .take_while(|token| !is_punct(token, ';'))
        .find_map(|token| match token {
            TokenTree::Group(group) if group.delimiter() == Delimiter::Bracket => {
                Some(group.stream())
            }
            TokenTree::Group(_)
            | TokenTree::Ident(_)
            | TokenTree::Punct(_)
            | TokenTree::Literal(_) => None,
        })
        .unwrap_or_else(|| panic!("the list {LIST} of {LIST_FILE} has no entries in brackets"));
    entries
        .into_iter()
        .filter(|token| !is_punct(token, ','))
        .map(|token| match &token {
            TokenTree::Literal(literal) => text_of(literal).unwrap_or_else(|| {
                panic!("the entry {literal} of the list {LIST} is no string literal")
            }),
            TokenTree::Group(_) | TokenTree::Ident(_) | TokenTree::Punct(_) => {
                panic!("the entry {token} of the list {LIST} is no string literal")
            }
        })
        .collect()
}

/// Scans `sources`: the names that they give, and the entries of the list when its file is
/// one of them.
fn scan(sources: Vec<ProductionSource>) -> Scanned {
    let mut scanned = Scanned::default();
    for ProductionSource { relative, tokens } in sources {
        let tokens: Vec<TokenTree> = tokens.into_iter().collect();
        if relative == LIST_FILE {
            scanned.list = ListOfTheBound::Entries(entries_of_the_list(&tokens));
        }
        let mut scopes = vec![constants_of(&tokens)];
        let place = Place {
            file: &relative,
            function: None,
            nesting: 0,
        };
        read(&tokens, place, &mut scopes, &mut scanned.reading);
    }
    scanned
}

/// One line for each name that only one side holds: the names that the production code
/// gives, and the names of the list.
fn differences(given: &BTreeMap<String, Vec<String>>, listed: &BTreeSet<String>) -> Vec<String> {
    let outside = given
        .iter()
        .filter(|(name, _)| !listed.contains(*name))
        .map(|(name, places)| format!("held, and not in the list: {name} ({})", places.join(", ")));
    let gone = listed
        .iter()
        .filter(|name| !given.contains_key(*name))
        .map(|name| format!("in the list, and no place of the production code gives it: {name}"));
    outside.chain(gone).collect()
}

/// A production source with the text `text`, as the walk of the sources gives it.
fn source(relative: &str, text: &str) -> ProductionSource {
    let stream = TokenStream::from_str(text)
        .unwrap_or_else(|err| panic!("lex the example of {relative}: {err}"));
    ProductionSource {
        relative: relative.to_owned(),
        tokens: without_test_items(stream, Path::new(relative)).tokens,
    }
}

#[test]
fn each_held_leaf_statement_has_its_entries_in_the_list_of_the_bound() {
    let sources = production_sources_of_the_core();
    for NameField { of, reach, .. } in NAME_FIELDS {
        assert!(
            sources.iter().any(|source| reach.holds(&source.relative)),
            "no file is inside the reach of {of}: {reach:?}"
        );
    }
    let Scanned { reading, list } = scan(sources);
    let ListOfTheBound::Entries(entries) = list else {
        panic!("the scan met no file {LIST_FILE}");
    };
    let listed: BTreeSet<String> = entries.into_iter().collect();

    let mut faults = differences(&reading.names, &listed);
    faults.extend(
        reading
            .unreadable
            .iter()
            .map(|place| format!("the scan cannot read the name at {place}")),
    );
    faults.extend(
        PASSES_A_NAME_ON
            .iter()
            .filter(|function| !reading.passed_on.contains(**function))
            .map(|function| format!("in PASSES_A_NAME_ON, and it passes no name on: {function}")),
    );

    assert!(faults.is_empty(), "{RULE}\n{}", faults.join("\n"));
}

#[test]
fn the_scan_reads_the_name_at_each_kind_of_place() {
    let text = r#"
        const READ_STOP: &str = "from_a_constant_of_the_file";
        const STATEMENT: &str = "hidden_by_the_constant_of_a_function";
        async fn third_argument(tx: &mut Transaction<'_>) {
            query_leaf_in(tx, log, "from_a_literal", &sql, &[], &[], deadline).await;
            query_leaf_on(conn, log, READ_STOP, &sql, &[], &[], deadline).await;
        }
        async fn constant_of_the_function(tx: &mut Transaction<'_>) {
            const STATEMENT: &str = "from_a_constant_of_the_function";
            match execute_leaf_in(tx, log, STATEMENT, &sql, &[], &[], deadline).await {
                Ok(()) => {}
                Err(_failure) => {}
            }
        }
        async fn field_of_a_read(read: &mut ReadConnection) {
            let look = LeafRead {
                label: "from_the_label_of_a_read",
                sql: &sql,
            };
            read.query_leaf(log, look, deadline).await;
        }
        async fn field_of_the_writes(tx: &mut Transaction<'_>) {
            let writes = WritesWithTheEnd {
                statement: "from_the_writes_with_an_end",
                sql: &sql,
            };
        }
        async fn method(tx: &mut Transaction<'_>) {
            tx.query_leaf("from_the_method", &sql, &[], &[], deadline).await;
            conn.query_leaf("from_a_connection", shows, &sql, &[], &[], deadline).await;
            read_leaf_on(conn, log, "from_a_read", &sql, &[], &[], deadline).await;
        }
    "#;

    let scanned = scan(vec![source("durable/example.rs", text)]);

    let names: Vec<&str> = scanned.reading.names.keys().map(String::as_str).collect();
    assert_eq!(
        names,
        [
            "from_a_connection",
            "from_a_constant_of_the_file",
            "from_a_constant_of_the_function",
            "from_a_literal",
            "from_a_read",
            "from_the_label_of_a_read",
            "from_the_method",
            "from_the_writes_with_an_end",
        ]
    );
    assert!(scanned.reading.unreadable.is_empty());
    assert!(scanned.reading.passed_on.is_empty());
}

#[test]
fn a_held_statement_outside_the_list_and_an_entry_with_no_place_are_named() {
    let text = r#"fn held() {
    query_leaf_in(tx, log, "outside_the_list", &sql, &[], &[], deadline);
    query_leaf_in(tx, log, "in_both", &sql, &[], &[], deadline);
}
"#;
    let scanned = scan(vec![source("broker/example.rs", text)]);
    let listed: BTreeSet<String> = ["in_both", "of_a_statement_that_is_gone"]
        .into_iter()
        .map(str::to_owned)
        .collect();

    assert_eq!(
        differences(&scanned.reading.names, &listed),
        [
            "held, and not in the list: outside_the_list (broker/example.rs:2)",
            "in the list, and no place of the production code gives it: \
             of_a_statement_that_is_gone",
        ]
    );
}

#[test]
fn a_name_from_a_variable_is_read_only_in_a_function_that_passes_it_on() {
    let text = r"fn query_leaf_in(name: &'static str) {
    transaction.query_leaf(name, sql, types, values, deadline);
}
fn other(name: &'static str) {
    query_leaf_in(tx, log, name, sql, types, values, deadline);
    query_leaf_on(conn, log);
    conn.query_leaf(first, second);
}
";

    let scanned = scan(vec![source("broker/core_rows.rs", text)]);

    let passed_on: Vec<&str> = scanned
        .reading
        .passed_on
        .iter()
        .map(String::as_str)
        .collect();
    assert_eq!(passed_on, ["broker/core_rows.rs::query_leaf_in"]);
    assert_eq!(
        scanned.reading.unreadable,
        [
            "broker/core_rows.rs:5",
            "broker/core_rows.rs:6",
            "broker/core_rows.rs:7",
        ]
    );
    assert!(scanned.reading.names.is_empty());
}

#[test]
fn a_test_item_an_unnamed_statement_and_a_type_of_another_module_give_no_name() {
    let text = r#"
        async fn unnamed(tx: &mut Transaction<'_>) {
            query_unnamed_in(tx, log, "sent_unnamed", &sql, &[], &[], deadline).await;
            let page = LeafRead {
                statement: "of_another_type_with_this_name",
                sql: &sql,
            };
        }
        #[cfg(test)]
        mod tests {
            async fn held_in_a_test(tx: &mut Transaction<'_>) {
                query_leaf_in(tx, log, "of_a_test", &sql, &[], &[], deadline).await;
            }
        }
    "#;

    let scanned = scan(vec![source("broker/schedules/example.rs", text)]);

    assert!(scanned.reading.names.is_empty());
    assert!(scanned.reading.unreadable.is_empty());
}

#[test]
fn the_entries_of_the_list_are_its_string_literals_in_the_order_of_the_file() {
    let text = r#"
        const HELD_LEAF_STATEMENT_TEXTS: &[&str] = &[
            // Without a lock and with it: two texts.
            "with_two_texts",
            "with_two_texts",
            "with_one_text",
        ];
        const TEXTS_OF_ONE_LEAF: usize = HELD_LEAF_STATEMENT_TEXTS.len();
        const OTHER: [&str; 1] = ["of_another_list"];
    "#;

    let scanned = scan(vec![source(LIST_FILE, text)]);

    let ListOfTheBound::Entries(entries) = scanned.list else {
        panic!("the scan met no file {LIST_FILE}");
    };
    assert_eq!(
        entries,
        ["with_two_texts", "with_two_texts", "with_one_text"]
    );
}
