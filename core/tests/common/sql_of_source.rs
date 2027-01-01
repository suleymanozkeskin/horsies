//! Every SQL text of the production source of the core, as the server gets it.
//!
//! The reader works on the tokens of the source. It expands the macros that hold a part of a text (`macro_rules!` with
//! literal arguments), joins `concat!`, follows a constant, and gives each placeholder of a `format!` its text or its
//! sample. The name of a fact table or of its leaf stays open (`OPEN_TABLE`): the server knows which table fits.
//! A text that it cannot build is a failure of the test, so no statement is left out in silence.

use std::collections::BTreeMap;

use proc_macro2::{Delimiter, Group, TokenStream, TokenTree};

use crate::core_crates::core_crates;
use crate::production_sources::production_sources;

/// What stands at a placeholder whose value the source makes at run time: the file, the placeholder, and one text for
/// each form that the statement can have.
const SAMPLES: &[(&str, &str, &[&str])] = &[
    ("broker/claims.rs", "owner_column", &["NULL::uuid AS owner_root"]),
    ("broker/claims.rs", "owner_join", &[""]),
    ("broker/claims.rs", "lineage :: owner_origin_columns (owned)", &["NULL::text AS owner_schedule_name"]),
    ("broker/history_reads.rs", "limit", &["32768"]),
    ("broker/migrations.rs", "migration . sql", &["SELECT 1"]),
    ("broker/output_chunks.rs", "LAST_CHUNK_NUMBER", &["2147483646"]),
    ("broker/registries.rs", "column", &["queue_id"]),
    ("broker/registries/permit_pools.rs", "id", &["task_run_id", "workflow_run_id"]),
    ("broker/registries/permit_pools.rs", "is_claimed", &["q.claimed_at IS NOT NULL"]),
    ("broker/registries/permit_pools.rs", "of_owner", &[""]),
    ("broker/registries/permit_pools.rs", "stripe_column", &["queue_stripe", "cluster_stripe"]),
    (
        "broker/terminalization.rs",
        "end . statement () . sql ()",
        &["SELECT NULL::uuid AS task_run_id, NULL::smallint AS write_status, NULL::timestamptz AS ended_at, \
           NULL::smallint AS next_attempt, NULL::timestamptz AS retry_due_at"],
    ),
    ("broker/terminalization.rs", "writes . sql", &["writes AS (SELECT 1)"]),
    ("broker/terminalization.rs", "writes_sql", &["writes AS (SELECT 1)"]),
    ("broker/workflow_history.rs", "condition", &[" AND $4::timestamptz IS NOT NULL"]),
    ("db/idle_transaction.rs", "bound", &["30000ms"]),
    ("db/idle_transaction.rs", "limit", &["30000ms"]),
    ("db/idle_transaction.rs", "limit_ms", &["30000"]),
    ("db/session_settings.rs", "names . join (\",\")", &["TimeZone"]),
    ("durable/database_step.rs", "stop_accepted_expression (run_leaf)", &["$1::uuid IS NULL"]),
    ("durable/frontier.rs", "lock", &["", " FOR UPDATE"]),
    ("durable/frontier.rs", "stop_accepted_expression (run_leaf)", &["$1::uuid IS NULL"]),
    ("durable/frontier.rs", "value_column", &["input"]),
    ("durable/inline_step.rs", "stop_accepted", &["$1::uuid IS NULL"]),
    ("durable/inline_step.rs", "stop_accepted_expression (to_begin . run_leaf)", &["$1::uuid IS NULL"]),
    ("history/purge/leaf_sql.rs", "id_column", &["id", "task_run_id", "workflow_run_id"]),
    ("history/purge/seal.rs", "wake_ups", &["false"]),
    ("history/purge/seal.rs", "open_runs", &["false"]),
    ("workflow_engine/change_waiters.rs", "hold . sql ()", &["FOR KEY SHARE"]),
    ("workflow_engine/lifecycle/transitions.rs", "set", &["state = $4"]),
    ("workflow_engine/lifecycle/transitions.rs", "quarantine_guard", &["", " AND quarantine_event_seq = $5"]),
    (
        "workflow_engine/step_events.rs",
        "insert_events",
        &["INSERT INTO perennial.perennial_workflow_run_events SELECT * FROM perennial.perennial_workflow_run_events"],
    ),
    ("broker/outbox/app_outbox.rs", "table", &["\"public\".perennial_app_outbox"]),
    ("broker/outbox/app_outbox.rs", "owner", &["\"public\".perennial_app_outbox_owner"]),
];

/// The first words of a text that is SQL, whatever the source does with it.
const FIRST_WORDS_OF_SQL: [&str; 6] = [
    "SELECT ",
    "WITH ",
    "INSERT INTO ",
    "UPDATE ",
    "DELETE FROM ",
    "DO $",
];

/// The two signs around the name of an open table. No source text holds them.
pub const OPEN_TABLE: [char; 2] = ['\u{ab}', '\u{bb}'];

/// The types of the parameters of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParameterTypes {
    /// The names of `ParameterType`, in order.
    Declared(Vec<String>),
    /// The source gives the text with no types.
    NotDeclared,
}

/// One SQL text of the source.
#[derive(Clone, Debug)]
pub struct SqlOfSource {
    /// The file under the source folder, and the line.
    pub place: String,
    pub sql: String,
    pub parameters: ParameterTypes,
}

/// One arm of a macro: the names of its parameters, and its body.
struct MacroArm {
    parameters: Vec<String>,
    body: Vec<TokenTree>,
}

/// The named parts of the source: macros of all files, constants of all files, and the names of one file.
#[derive(Default)]
struct Names {
    macros: BTreeMap<String, Vec<MacroArm>>,
    constants: BTreeMap<String, Vec<TokenTree>>,
    functions: BTreeMap<String, TextFunction>,
    file: String,
    /// Each `const` and `let` of the file with its line: a name can have another value in each function.
    of_the_file: BTreeMap<String, Vec<(usize, Vec<TokenTree>)>>,
}

/// A function or a closure that returns the text of its last expression.
#[derive(Clone)]
struct TextFunction {
    parameters: Vec<String>,
    answer: Vec<TokenTree>,
}

/// Where a text stands, and what the parameters of the function around it are.
#[derive(Clone, Default)]
struct Reading {
    line: usize,
    given: BTreeMap<String, String>,
    /// Which text of a sample with several texts is taken.
    form: usize,
    depth: usize,
}

impl Reading {
    fn deeper(&self) -> Result<Reading, String> {
        match self.depth.checked_sub(1) {
            Some(depth) => Ok(Reading {
                depth,
                ..self.clone()
            }),
            None => Err("the text is nested too deep".to_owned()),
        }
    }
}

fn is_punct(token: Option<&TokenTree>, wanted: char) -> bool {
    matches!(token, Some(TokenTree::Punct(punct)) if punct.as_char() == wanted)
}

fn is_word(token: Option<&TokenTree>, wanted: &str) -> bool {
    matches!(token, Some(TokenTree::Ident(word)) if word == wanted)
}

fn group_at(token: Option<&TokenTree>) -> Option<&Group> {
    match token {
        Some(TokenTree::Group(group)) => Some(group),
        Some(TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_)) | None => None,
    }
}

fn inside(group: &Group) -> Vec<TokenTree> {
    group.stream().into_iter().collect()
}

/// The parts of `tokens` between the commas.
fn arguments(tokens: &[TokenTree]) -> Vec<Vec<TokenTree>> {
    tokens
        .split(|token| is_punct(Some(token), ','))
        .filter(|part| !part.is_empty())
        .map(<[TokenTree]>::to_vec)
        .collect()
}

/// The name of the parameter that one part of a macro pattern takes: `$name:literal`, or the list `[$($name:literal),+]`.
fn parameter_name(part: &[TokenTree]) -> Option<String> {
    match part {
        [TokenTree::Punct(_), TokenTree::Ident(name), ..] => Some(name.to_string()),
        [TokenTree::Group(group)] | [TokenTree::Punct(_), TokenTree::Group(group), ..] => {
            parameter_name(&inside(group))
        }
        _ => None,
    }
}

/// The arms `(..) => {..};` of a macro.
fn arms(body: &[TokenTree]) -> Vec<MacroArm> {
    let mut found = Vec::new();
    for (at, token) in body.iter().enumerate() {
        let (Some(pattern), true, Some(text)) = (
            group_at(Some(token)),
            is_punct(body.get(at + 1), '='),
            group_at(body.get(at + 3)),
        ) else {
            continue;
        };
        let parameters = arguments(&inside(pattern))
            .iter()
            .filter_map(|part| parameter_name(part))
            .collect();
        found.push(MacroArm {
            parameters,
            body: inside(text),
        });
    }
    found
}

/// The tokens up to the next `;`.
fn up_to_semicolon(tokens: &[TokenTree]) -> Vec<TokenTree> {
    tokens
        .iter()
        .take_while(|token| !is_punct(Some(token), ';'))
        .cloned()
        .collect()
}

fn is_block(token: &TokenTree) -> bool {
    group_at(Some(token)).is_some_and(|group| group.delimiter() == Delimiter::Brace)
}

/// The last expression of a function body: its last `match`, or what stands after its last `;` or block.
fn answer_of(body: &[TokenTree]) -> Vec<TokenTree> {
    let begin = match body.last() {
        Some(last) if is_block(last) => body
            .iter()
            .rposition(|token| is_word(Some(token), "match"))
            .unwrap_or(0),
        Some(_) | None => body
            .iter()
            .rposition(|token| is_punct(Some(token), ';') || is_block(token))
            .map_or(0, |at| at + 1),
    };
    body[begin..].to_vec()
}

/// The value of each arm of a `match`, or of the two sides of `if .. {..} else {..}`.
fn values_of_arms(expression: &[TokenTree]) -> Vec<Vec<TokenTree>> {
    let (Some(first), Some(TokenTree::Group(last))) = (expression.first(), expression.last())
    else {
        return Vec::new();
    };
    if is_word(Some(first), "if") {
        return expression
            .iter()
            .filter(|token| is_block(token))
            .filter_map(|token| group_at(Some(token)))
            .map(inside)
            .collect();
    }
    if !is_word(Some(first), "match") {
        return Vec::new();
    }
    let body = inside(last);
    let mut found = Vec::new();
    for (at, token) in body.iter().enumerate() {
        if is_punct(Some(token), '=') && is_punct(body.get(at + 1), '>') {
            let value = &body[at + 2..];
            found.push(match value.first() {
                Some(TokenTree::Group(block)) if block.delimiter() == Delimiter::Brace => {
                    inside(block)
                }
                Some(_) | None => value
                    .iter()
                    .take_while(|token| !is_punct(Some(token), ','))
                    .cloned()
                    .collect(),
            });
        }
    }
    found
}

/// The names of the parameters `name: type, ..`.
fn parameter_names(list: &[TokenTree]) -> Vec<String> {
    arguments(list)
        .iter()
        .filter_map(|one| one.first().map(ToString::to_string))
        .collect()
}

/// The closure `|name: type, ..| {..}` as a function.
fn closure(value: &[TokenTree]) -> Option<TextFunction> {
    let [TokenTree::Punct(open), rest @ ..] = value else {
        return None;
    };
    let close = rest.iter().position(|token| is_punct(Some(token), '|'))?;
    match (open.as_char(), &rest[close + 1..]) {
        ('|', [TokenTree::Group(body)]) => Some(TextFunction {
            parameters: parameter_names(&rest[..close]),
            answer: answer_of(&inside(body)),
        }),
        (_, _) => None,
    }
}

/// Adds the macros, the constants, the functions and the local names of `tokens`.
fn read_names(tokens: &[TokenTree], names: &mut Names) {
    for (at, token) in tokens.iter().enumerate() {
        if let Some(group) = group_at(Some(token)) {
            read_names(&inside(group), names);
        }
        if is_word(Some(token), "macro_rules") {
            if let (Some(name), Some(body)) = (tokens.get(at + 2), group_at(tokens.get(at + 3))) {
                names.macros.insert(name.to_string(), arms(&inside(body)));
            }
        }
        if let (true, Some(name), Some(list)) = (
            is_word(Some(token), "fn"),
            tokens.get(at + 1),
            group_at(tokens.get(at + 2)),
        ) {
            let body = tokens[at + 3..].iter().find_map(|token| {
                group_at(Some(token)).filter(|group| group.delimiter() == Delimiter::Brace)
            });
            if let Some(body) = body {
                let function = TextFunction {
                    parameters: parameter_names(&inside(list)),
                    answer: answer_of(&inside(body)),
                };
                names.functions.insert(name.to_string(), function);
            }
        }
        let is_constant = is_word(Some(token), "const") && is_punct(tokens.get(at + 2), ':');
        let is_local = is_word(Some(token), "let") && is_punct(tokens.get(at + 2), '=');
        if is_constant || is_local {
            let value = up_to_semicolon(&tokens[at..]);
            let Some(equals) = value.iter().position(|token| is_punct(Some(token), '=')) else {
                continue;
            };
            let value = value[equals + 1..].to_vec();
            let name = tokens[at + 1].to_string();
            if let Some(function) = closure(&value) {
                names.functions.insert(name.clone(), function);
            }
            let line = token.span().start().line;
            names
                .of_the_file
                .entry(name.clone())
                .or_default()
                .push((line, value.clone()));
            if is_constant {
                names.constants.insert(name, value);
            }
        }
    }
}

/// `body` with the arguments in the places of `$name`.
fn with_arguments(body: &[TokenTree], values: &BTreeMap<String, Vec<TokenTree>>) -> Vec<TokenTree> {
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(token) = body.get(at) {
        // `$($name,)+`: the whole list, and the comma after its last part.
        if let (true, Some(TokenTree::Group(repeated))) =
            (is_punct(Some(token), '$'), body.get(at + 1))
        {
            out.extend(with_arguments(&inside(repeated), values));
            at += 3;
            continue;
        }
        let value = match (is_punct(Some(token), '$'), body.get(at + 1)) {
            (true, Some(TokenTree::Ident(name))) => values.get(&name.to_string()),
            (true, _) | (false, _) => None,
        };
        match (value, token) {
            (Some(value), _) => {
                match value.as_slice() {
                    [TokenTree::Group(list)] if list.delimiter() == Delimiter::Bracket => {
                        out.extend(inside(list));
                    }
                    value => out.extend(value.iter().cloned()),
                }
                at += 1;
            }
            (None, TokenTree::Group(group)) => {
                let stream: TokenStream =
                    with_arguments(&inside(group), values).into_iter().collect();
                out.push(TokenTree::Group(Group::new(group.delimiter(), stream)));
            }
            (None, TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_)) => {
                out.push(token.clone());
            }
        }
        at += 1;
    }
    out
}

impl Names {
    /// The value of `name` that stands nearest before the line, or a constant of any place.
    fn value_of(&self, name: &str, line: usize) -> Option<&(usize, Vec<TokenTree>)> {
        self.of_the_file
            .get(name)?
            .iter()
            .rev()
            .find(|(at, _)| *at <= line)
    }

    fn sample(&self, shown: &str, reading: &Reading) -> Option<String> {
        let (_, _, forms) = SAMPLES
            .iter()
            .find(|(file, name, _)| *file == self.file && *name == shown)?;
        Some(forms[reading.form % forms.len()].to_owned())
    }

    /// The text that the expression `tokens` gives. The error says which part has no text here.
    fn text(&self, tokens: &[TokenTree], reading: &Reading) -> Result<String, String> {
        let reading = &reading.deeper()?;
        let shown = tokens.iter().cloned().collect::<TokenStream>().to_string();
        if let Some(sample) = self.sample(&shown, reading) {
            return Ok(sample);
        }
        // `"..".to_owned()` and `&TEXT` have the text of what they stand on.
        let end = match tokens {
            [.., TokenTree::Punct(dot), TokenTree::Ident(_), TokenTree::Group(call)]
                if dot.as_char() == '.' && call.stream().is_empty() =>
            {
                tokens.len() - 3
            }
            _ => tokens.len(),
        };
        let tokens = &tokens[usize::from(is_punct(tokens.first(), '&')).min(end)..end];
        let arms = values_of_arms(tokens);
        if !arms.is_empty() {
            return self.text(&arms[reading.form % arms.len()], reading);
        }
        match tokens {
            [TokenTree::Literal(literal)] => literal_text(literal),
            [.., TokenTree::Ident(name), TokenTree::Punct(mark), TokenTree::Group(group)]
                if mark.as_char() == '!' =>
            {
                self.text_of_macro(&name.to_string(), &inside(group), reading)
            }
            [.., TokenTree::Ident(name), TokenTree::Group(call)]
                if call.delimiter() == Delimiter::Parenthesis =>
            {
                self.text_of_call(&name.to_string(), &inside(call), reading)
            }
            [.., TokenTree::Ident(name)]
                if !tokens.iter().any(|token| is_punct(Some(token), '.')) =>
            {
                self.text_of_name(&name.to_string(), reading)
            }
            _ => Err(format!("no text: {shown}")),
        }
    }

    fn text_of_name(&self, name: &str, reading: &Reading) -> Result<String, String> {
        if let Some(text) = reading.given.get(name) {
            return Ok(text.clone());
        }
        match (self.value_of(name, reading.line), self.constants.get(name)) {
            // A name that hides an older one of the same name has its value from before.
            (Some((line, value)), _) => self.text(
                value,
                &Reading {
                    line: line.saturating_sub(1),
                    ..reading.clone()
                },
            ),
            (None, Some(value)) => self.text(value, reading),
            (None, None) => Err(format!("no name `{name}` of the source")),
        }
    }

    /// The text that the function `name` returns for the arguments. An argument with no text stays an open name.
    fn text_of_call(
        &self,
        name: &str,
        given: &[TokenTree],
        reading: &Reading,
    ) -> Result<String, String> {
        let function = self
            .functions
            .get(name)
            .ok_or_else(|| format!("no function `{name}`"))?;
        let given = function
            .parameters
            .iter()
            .cloned()
            .zip(arguments(given))
            .filter_map(|(name, value)| Some((name, self.text(&value, reading).ok()?)))
            .collect();
        let line = function
            .answer
            .first()
            .map_or(0, |token| token.span().start().line);
        self.text(
            &function.answer,
            &Reading {
                given,
                line,
                ..reading.clone()
            },
        )
    }

    fn text_of_macro(
        &self,
        name: &str,
        given: &[TokenTree],
        reading: &Reading,
    ) -> Result<String, String> {
        let given = arguments(given);
        match name {
            "concat" => given.iter().map(|part| self.text(part, reading)).collect(),
            "format" => {
                let form = self.text(given.first().ok_or("an empty format!")?, reading)?;
                self.filled(&form, &given[1..], reading)
            }
            // The first argument is the place that the text goes to.
            "write" => {
                let form = self.text(given.get(1).ok_or("a write! with no text")?, reading)?;
                self.filled(&form, &given[2..], reading)
            }
            name => {
                let arms = self
                    .macros
                    .get(name)
                    .ok_or_else(|| format!("no macro `{name}!`"))?;
                let arm = arms
                    .iter()
                    .find(|arm| arm.parameters.len() == given.len())
                    .ok_or_else(|| format!("no arm of `{name}!` with {} arguments", given.len()))?;
                let values = arm.parameters.iter().cloned().zip(given).collect();
                self.text(&with_arguments(&arm.body, &values), reading)
            }
        }
    }

    /// The form of a `format!` with a text at each placeholder. `given` holds the arguments after the form.
    fn filled(
        &self,
        form: &str,
        given: &[Vec<TokenTree>],
        reading: &Reading,
    ) -> Result<String, String> {
        let mut by_place = given.iter();
        let mut out = String::new();
        let mut rest = form;
        while let Some(open) = rest.find(['{', '}']) {
            out.push_str(&rest[..open]);
            let part = &rest[open..];
            if let Some(after) = part.strip_prefix("{{").or_else(|| part.strip_prefix("}}")) {
                out.push_str(&part[..1]);
                rest = after;
                continue;
            }
            let close = part.find('}').ok_or("a placeholder with no end")?;
            let name = part[1..close].split(':').next().unwrap_or_default();
            let argument = match name {
                "" => by_place.next().cloned(),
                name => given
                    .iter()
                    .find(|one| is_word(one.first(), name) && is_punct(one.get(1), '='))
                    .map(|one| one[2..].to_vec()),
            };
            let shown = match &argument {
                Some(tokens) => tokens.iter().cloned().collect::<TokenStream>().to_string(),
                None => name.to_owned(),
            };
            let text = match (&argument, self.sample(&shown, reading)) {
                (_, Some(sample)) => Ok(sample),
                (Some(tokens), None) => self.text(tokens, reading),
                (None, None) => self.text_of_name(name, reading),
            };
            match text {
                Ok(text) => out.push_str(&text),
                Err(_) if out.ends_with("perennial.") || out.ends_with("perennial.\"") => {
                    out.push(OPEN_TABLE[0]);
                    out.push_str(&shown);
                    out.push(OPEN_TABLE[1]);
                }
                Err(reason) => {
                    return Err(format!("no sample for the placeholder `{shown}`: {reason}"))
                }
            }
            rest = &part[close + 1..];
        }
        out.push_str(rest);
        Ok(out)
    }

    /// The names in `&[ParameterType::A, ..]`, in the constant that holds them, or in its first part
    /// `CONSTANT.split_at(count).0`.
    fn types(&self, tokens: &[TokenTree]) -> Result<Vec<String>, String> {
        match tokens {
            [_, TokenTree::Group(list)] if list.delimiter() == Delimiter::Bracket => {
                Ok(arguments(&inside(list))
                    .iter()
                    .filter_map(|one| one.last().map(ToString::to_string))
                    .collect())
            }
            [TokenTree::Ident(name)] => {
                let name = name.to_string();
                self.types(
                    self.constants
                        .get(&name)
                        .ok_or_else(|| format!("no constant `{name}`"))?,
                )
            }
            [TokenTree::Ident(_), _, TokenTree::Ident(method), TokenTree::Group(count), _, TokenTree::Literal(part)]
                if method == "split_at" && part.to_string() == "0" =>
            {
                let first = whole_number(&inside(count))
                    .ok_or_else(|| format!("no count in `split_at{count}`"))?;
                let all = self.types(&tokens[..1])?;
                all.get(..first)
                    .map(<[String]>::to_vec)
                    .ok_or_else(|| format!("`split_at({first})` of {} types", all.len()))
            }
            _ => Err("no list of parameter types".to_owned()),
        }
    }
}

/// The number that `tokens` are, or `None` when they are anything else.
fn whole_number(tokens: &[TokenTree]) -> Option<usize> {
    match tokens {
        [TokenTree::Literal(number)] => literal_text(number).ok()?.parse().ok(),
        _ => None,
    }
}

fn literal_text(literal: &proc_macro2::Literal) -> Result<String, String> {
    match syn::Lit::new(literal.clone()) {
        syn::Lit::Str(text) => Ok(text.value()),
        syn::Lit::Int(number) => Ok(number.base10_digits().to_owned()),
        _ => Err(format!("no text literal: {literal}")),
    }
}

/// How deep constants and macros of one text may stand in each other. The source has 4 levels; a macro that names
/// itself ends here with a failure.
const TEXT_DEPTH: usize = 32;

/// How many forms of one text are read. The `match` with the most arms that choose a part of a statement has 4 texts:
/// a part with fewer comes in turn.
const FORMS_OF_A_TEXT: usize = 4;

/// The texts and the failures of one file.
struct FileReader<'names> {
    names: &'names Names,
    file: String,
    found: Vec<SqlOfSource>,
    failed: Vec<String>,
}

impl FileReader<'_> {
    fn reading(&self, token: &TokenTree, form: usize) -> Reading {
        Reading {
            line: token.span().start().line,
            form,
            depth: TEXT_DEPTH,
            given: BTreeMap::new(),
        }
    }

    fn place(&self, token: &TokenTree) -> String {
        format!("{}:{}", self.file, token.span().start().line)
    }

    /// A text of a constructor: `TypedStatement::new(name, sql, types)`, `::with_text`, or `SqlScript::new(name, sql)`.
    fn read_constructor(&mut self, kind: &str, call: &Group, token: &TokenTree) {
        let given = arguments(&inside(call));
        let place = self.place(token);
        let read = || -> Result<SqlOfSource, String> {
            let sql = self.names.text(
                given.get(1).ok_or("no text argument")?,
                &self.reading(token, 0),
            )?;
            let parameters = match (kind, given.get(2)) {
                ("TypedStatement", Some(types)) => {
                    ParameterTypes::Declared(self.names.types(types)?)
                }
                ("TypedStatement", None) => return Err("no list of parameter types".to_owned()),
                (_, _) => ParameterTypes::NotDeclared,
            };
            Ok(SqlOfSource {
                place: place.clone(),
                sql,
                parameters,
            })
        };
        match read() {
            Ok(statement) => self.found.push(statement),
            Err(reason) => self.failed.push(format!("{place}: {reason}")),
        }
    }

    /// A text outside a constructor, when it begins as SQL does.
    fn read_free_text(&mut self, expression: &[TokenTree]) {
        for form in 0..FORMS_OF_A_TEXT {
            self.read_form_of_free_text(expression, form);
        }
    }

    fn read_form_of_free_text(&mut self, expression: &[TokenTree], form: usize) {
        let place = self.place(&expression[0]);
        let sql = match self
            .names
            .text(expression, &self.reading(&expression[0], form))
        {
            Ok(sql) => sql,
            Err(reason) => {
                let source = expression
                    .iter()
                    .cloned()
                    .collect::<TokenStream>()
                    .to_string();
                if FIRST_WORDS_OF_SQL
                    .iter()
                    .any(|word| source.contains(&format!("\"{word}")))
                {
                    self.failed.push(format!("{place}: {reason}"));
                }
                return;
            }
        };
        let is_new = self
            .found
            .iter()
            .rev()
            .take_while(|one| one.place == place)
            .all(|one| one.sql != sql);
        if is_new
            && FIRST_WORDS_OF_SQL
                .iter()
                .any(|word| sql.trim_start().starts_with(word))
        {
            self.found.push(SqlOfSource {
                place,
                sql,
                parameters: ParameterTypes::NotDeclared,
            });
        }
    }

    fn walk(&mut self, tokens: &[TokenTree]) {
        let mut at = 0;
        while let Some(token) = tokens.get(at) {
            let next = tokens.get(at + 1);
            // An attribute, a doc comment too: `#[..]` or `#![..]`.
            let inner = usize::from(is_punct(next, '!'));
            let attribute = group_at(tokens.get(at + 1 + inner));
            if is_punct(Some(token), '#')
                && attribute.is_some_and(|group| group.delimiter() == Delimiter::Bracket)
            {
                at += 2 + inner;
                continue;
            }
            // The body of a macro is no text by itself: the place that names the macro has the text.
            if is_word(Some(token), "macro_rules") {
                at += 4;
                continue;
            }
            let kind = token.to_string();
            let constructor = matches!(kind.as_str(), "TypedStatement" | "SqlScript")
                && is_punct(next, ':')
                && (is_word(tokens.get(at + 3), "new") || is_word(tokens.get(at + 3), "with_text"));
            if let (true, Some(call)) = (constructor, group_at(tokens.get(at + 4))) {
                self.read_constructor(&kind, call, token);
                at += 5;
                continue;
            }
            match token {
                TokenTree::Ident(_)
                    if is_punct(next, '!') && group_at(tokens.get(at + 2)).is_some() =>
                {
                    let known = matches!(kind.as_str(), "concat" | "format" | "write")
                        || self.names.macros.contains_key(&kind);
                    if known {
                        self.read_free_text(&tokens[at..at + 3]);
                        at += 3;
                        continue;
                    }
                }
                TokenTree::Literal(_) => self.read_free_text(&tokens[at..=at]),
                TokenTree::Group(group) => self.walk(&inside(group)),
                TokenTree::Ident(_) | TokenTree::Punct(_) => {}
            }
            at += 1;
        }
    }
}

/// Every SQL text of the production source, in the order of the files.
///
/// Panics: a text that cannot be built, with its place and the reason (the test cannot cover it).
pub fn sql_of_the_source() -> Vec<SqlOfSource> {
    let files: Vec<(String, Vec<TokenTree>)> = core_crates()
        .iter()
        .flat_map(|one| production_sources(&one.source()))
        .map(|file| (file.relative, file.tokens.into_iter().collect()))
        .collect();
    let mut names = Names::default();
    for (_, tokens) in &files {
        read_names(tokens, &mut names);
    }
    let mut found = Vec::new();
    let mut failed = Vec::new();
    for (file, tokens) in files {
        names.of_the_file.clear();
        names.file.clone_from(&file);
        read_names(&tokens, &mut names);
        let mut reader = FileReader {
            names: &names,
            file,
            found: Vec::new(),
            failed: Vec::new(),
        };
        reader.walk(&tokens);
        found.extend(reader.found);
        failed.extend(reader.failed);
    }
    assert!(
        failed.is_empty(),
        "SQL texts that the reader cannot build:\n{}",
        failed.join("\n")
    );
    found
}
