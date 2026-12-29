//! The macros of Perennial API v10, Rust.
//!
//! - `#[derive(PerennialError)]` declares the closed error enum of a task or a durable function. It writes
//!   `impl perennial::PerennialError` (the code of a value, and the list of codes) and one associated constant per variant,
//!   named by its code and typed `perennial::ErrorCode<Self>` (`ChargeError::GATEWAY_TIMEOUT`), so a retry policy names
//!   only codes of the task's own error type. It also lets `?` pass the error of a step up to a run with the same
//!   error type. A missing code, a repeated code or a code outside the grammar is a
//!   compile error.
//! - `#[perennial::task]` is required on `impl Task` and `impl BlockingTask`. It writes the hidden trait item
//!   `TASK_ATTRIBUTE`, so an impl without the attribute does not compile. In the client the attribute also puts
//!   `#[deny(unused_must_use)]` on the body function `run`, so a task body that drops an outcome does not compile.
//! - `#[perennial::workflow]` is required on `impl DurableFunction`, `impl BlockingDurableFunction` and `impl Graph`. It
//!   writes the hidden trait item `BODY_FACTS`, so an impl without the attribute does not compile. In the client the
//!   attribute also scans the `run` or `build` body at compile time (the floor lists of the body scan: clock,
//!   randomness, network, database, environment, files, concurrency, unordered iteration, swallowed suspend, record
//!   calls) and gives one `compile_error!` per finding at the span of the call. This design crate writes the item and
//!   does not scan.
//!
//! - `wait_first!` and `blocking::wait_first!` wait for the first of 2 to 8 named members. These are compile
//!   errors: a repeated name, the name `_`, a name that is no ASCII identifier, fewer than 2 members, more than 8
//!   members, and no `timeout` arm.
//!
//! Written with no `syn` or `quote` (no crates.io on this machine).

mod wait_first;

use proc_macro::{Delimiter, Group, TokenStream, TokenTree};

/// The most bytes of an error code.
const CODE_BYTES_MAXIMUM: usize = 64;

#[proc_macro_derive(PerennialError, attributes(perennial))]
pub fn derive_perennial_error(input: TokenStream) -> TokenStream {
    match parse_enum(input) {
        Ok(parsed) => render(&parsed),
        Err(message) => format!("::core::compile_error!({message:?});")
            .parse()
            .expect("a compile_error! call parses"),
    }
}

/// The form of a variant, for its match pattern.
enum VariantForm {
    Named,
    Tuple,
    Unit,
}

struct CodedVariant {
    name: String,
    form: VariantForm,
    code: String,
}

struct ParsedEnum {
    name: String,
    variants: Vec<CodedVariant>,
}

fn is_attribute_start(tokens: &[TokenTree], index: usize) -> bool {
    matches!(
        (tokens.get(index), tokens.get(index + 1)),
        (Some(TokenTree::Punct(punct)), Some(TokenTree::Group(group)))
            if punct.as_char() == '#' && group.delimiter() == Delimiter::Bracket
    )
}

fn parse_enum(input: TokenStream) -> Result<ParsedEnum, String> {
    let tokens: Vec<TokenTree> = input.into_iter().collect();
    let mut index = 0;
    while is_attribute_start(&tokens, index) {
        index += 2;
    }
    if matches!(tokens.get(index), Some(TokenTree::Ident(ident)) if ident.to_string() == "pub") {
        index += 1;
        if matches!(tokens.get(index), Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis)
        {
            index += 1;
        }
    }
    if !matches!(tokens.get(index), Some(TokenTree::Ident(ident)) if ident.to_string() == "enum") {
        return Err("PerennialError is derived only for an enum".to_string());
    }
    let name = match tokens.get(index + 1) {
        Some(TokenTree::Ident(ident)) => ident.to_string(),
        _ => return Err("PerennialError: expected the enum name".to_string()),
    };
    let body = match tokens.get(index + 2) {
        Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Brace => group.stream(),
        _ => return Err("PerennialError stub: generic enums are not handled".to_string()),
    };
    let variants = parse_variants(body)?;
    Ok(ParsedEnum { name, variants })
}

fn parse_variants(body: TokenStream) -> Result<Vec<CodedVariant>, String> {
    let mut variants: Vec<CodedVariant> = Vec::new();
    let mut segment: Vec<TokenTree> = Vec::new();
    let mut segments: Vec<Vec<TokenTree>> = Vec::new();
    for token in body {
        match &token {
            TokenTree::Punct(punct) if punct.as_char() == ',' => {
                segments.push(std::mem::take(&mut segment))
            }
            _ => segment.push(token),
        }
    }
    if !segment.is_empty() {
        segments.push(segment);
    }
    for tokens in segments {
        let mut index = 0;
        let mut code: Option<String> = None;
        while is_attribute_start(&tokens, index) {
            if let Some(TokenTree::Group(group)) = tokens.get(index + 1) {
                if let Some(found) = code_of_attribute(group.stream())? {
                    code = Some(found);
                }
            }
            index += 2;
        }
        let name = match tokens.get(index) {
            Some(TokenTree::Ident(ident)) => ident.to_string(),
            _ => return Err("PerennialError: expected a variant name".to_string()),
        };
        let form = match tokens.get(index + 1) {
            Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Brace => {
                VariantForm::Named
            }
            Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis => {
                VariantForm::Tuple
            }
            _ => VariantForm::Unit,
        };
        let Some(code) = code else {
            return Err(format!(
                "PerennialError: missing #[perennial(code = \"CODE\")] on {name}"
            ));
        };
        if !is_valid_code(&code) {
            return Err(format!(
                "PerennialError: {code:?}: an error code is A-Z first, then A-Z, 0-9 or _, 1 to 64 bytes"
            ));
        }
        if variants.iter().any(|seen| seen.code == code) {
            return Err(format!(
                "PerennialError: the error code {code} is named twice"
            ));
        }
        variants.push(CodedVariant { name, form, code });
    }
    Ok(variants)
}

/// The code that `perennial(code = "CODE")` names, or `None` for another attribute.
fn code_of_attribute(attribute: TokenStream) -> Result<Option<String>, String> {
    let tokens: Vec<TokenTree> = attribute.into_iter().collect();
    match (tokens.first(), tokens.get(1)) {
        (Some(TokenTree::Ident(path)), Some(TokenTree::Group(arguments)))
            if path.to_string() == "perennial"
                && arguments.delimiter() == Delimiter::Parenthesis =>
        {
            let inner: Vec<TokenTree> = arguments.stream().into_iter().collect();
            match (inner.first(), inner.get(1), inner.get(2), inner.len()) {
                (
                    Some(TokenTree::Ident(key)),
                    Some(TokenTree::Punct(equals)),
                    Some(TokenTree::Literal(value)),
                    3,
                ) if key.to_string() == "code" && equals.as_char() == '=' => {
                    let text = value.to_string();
                    match text
                        .strip_prefix('"')
                        .and_then(|rest| rest.strip_suffix('"'))
                    {
                        Some(code) => Ok(Some(code.to_string())),
                        None => Err("PerennialError: the code is a string literal".to_string()),
                    }
                }
                _ => Err("PerennialError: expected `code = \"CODE\"`".to_string()),
            }
        }
        _ => Ok(None),
    }
}

/// Error code grammar: one of A-Z, then A-Z, 0-9 or _, at most 64 bytes.
fn is_valid_code(text: &str) -> bool {
    let mut bytes = text.bytes();
    let first_is_letter = matches!(bytes.next(), Some(b'A'..=b'Z'));
    first_is_letter
        && text.len() <= CODE_BYTES_MAXIMUM
        && bytes.all(|b| matches!(b, b'A'..=b'Z' | b'0'..=b'9' | b'_'))
}

fn render(parsed: &ParsedEnum) -> TokenStream {
    let name = &parsed.name;
    let codes: Vec<String> = parsed
        .variants
        .iter()
        .map(|v| format!("{:?}", v.code))
        .collect();
    let arms: Vec<String> = parsed
        .variants
        .iter()
        .map(|v| {
            let pattern = match v.form {
                VariantForm::Named => format!("Self::{} {{ .. }}", v.name),
                VariantForm::Tuple => format!("Self::{}(..)", v.name),
                VariantForm::Unit => format!("Self::{}", v.name),
            };
            format!("{pattern} => {:?},", v.code)
        })
        .collect();
    let match_body = if parsed.variants.is_empty() {
        "match *self {}".to_string()
    } else {
        format!("match self {{ {} }}", arms.join(" "))
    };
    let constants: Vec<String> = parsed
        .variants
        .iter()
        .map(|v| {
            format!(
                "pub const {}: ::perennial::ErrorCode<Self> = ::perennial::ErrorCode::declared({:?});",
                v.code, v.code
            )
        })
        .collect();
    format!(
        "impl ::perennial::PerennialError for {name} {{ \
            const CODES: &'static [&'static str] = &[{codes}]; \
            fn code(&self) -> &'static str {{ {match_body} }} \
         }} \
         impl ::perennial::ErrorOfRun<{name}> for {name} {{ \
            fn into_error_of_run(self) -> {name} {{ self }} \
         }} \
         #[allow(dead_code)] impl {name} {{ {constants} }}",
        codes = codes.join(", "),
        constants = constants.join(" "),
    )
    .parse()
    .expect("generated code parses")
}

/// Waits for the first of 2 to 8 named members of an async durable body, or for the time bound:
///
/// ```text
/// wait_first!(ctx, until = Duration::from_secs(600), unfinished = Unfinished::LetRun, {
///     primary = primary_step => { .. },
///     stop = EndRequest::arrival() => { .. },
///     timeout(reached) => { .. },
/// })
/// ```
///
/// The name of a member is its answer in its arm. Each arm is code of the body around it: `return`, `?` and `.await` work
/// in it. `unfinished` says what happens to the members that have not finished when the answer comes; left out, they go
/// on. `timeout` is the last arm, with or without a name for the passed bound.
#[proc_macro]
pub fn wait_first(arguments: TokenStream) -> TokenStream {
    wait_first::expand(arguments, wait_first::WaitForm::Awaited)
}

/// `wait_first!` of a blocking durable body: the same call, with no `.await`.
#[proc_macro]
pub fn blocking_wait_first(arguments: TokenStream) -> TokenStream {
    wait_first::expand(arguments, wait_first::WaitForm::Blocking)
}

/// `#[perennial::task]`: required on `impl Task` and `impl BlockingTask`. It writes `TASK_ATTRIBUTE`.
#[proc_macro_attribute]
pub fn task(arguments: TokenStream, item: TokenStream) -> TokenStream {
    if !arguments.is_empty() {
        return compile_error("#[perennial::task] takes no arguments");
    }
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), head)) = tokens.split_last() else {
        return compile_error("#[perennial::task] goes on an impl block");
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error("#[perennial::task] goes on an impl block");
    }
    if !names_task_trait(head) {
        return compile_error("#[perennial::task] goes on `impl Task` or `impl BlockingTask`");
    }
    let mut inner = body.stream();
    inner.extend(
        "#[doc(hidden)] const TASK_ATTRIBUTE: () = ();"
            .parse::<TokenStream>()
            .expect("the task attribute item parses"),
    );
    let mut output: TokenStream = head.iter().cloned().collect();
    output.extend([TokenTree::Group(Group::new(Delimiter::Brace, inner))]);
    output
}

/// True when the impl head (`impl .. Trait for Type`) names `Task` or `BlockingTask` before `for`.
fn names_task_trait(head: &[TokenTree]) -> bool {
    let mut seen_impl = false;
    let mut trait_name: Option<String> = None;
    for token in head {
        match token {
            TokenTree::Ident(ident) if ident.to_string() == "impl" => seen_impl = true,
            TokenTree::Ident(ident) if ident.to_string() == "for" => {
                return matches!(trait_name.as_deref(), Some("Task") | Some("BlockingTask"));
            }
            TokenTree::Ident(ident) if seen_impl => trait_name = Some(ident.to_string()),
            _ => {}
        }
    }
    false
}

/// The traits whose impl takes `#[perennial::workflow]`.
const WORKFLOW_TRAITS: [&str; 3] = ["DurableFunction", "BlockingDurableFunction", "Graph"];

/// `#[perennial::workflow]`: required on `impl DurableFunction`, `impl BlockingDurableFunction` and `impl Graph`.
#[proc_macro_attribute]
pub fn workflow(arguments: TokenStream, item: TokenStream) -> TokenStream {
    if !arguments.is_empty() {
        return compile_error("#[perennial::workflow] takes no arguments");
    }
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), head)) = tokens.split_last() else {
        return compile_error("#[perennial::workflow] goes on an impl block");
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error("#[perennial::workflow] goes on an impl block");
    }
    if !names_workflow_trait(head) {
        return compile_error(
            "#[perennial::workflow] goes on `impl DurableFunction`, `impl BlockingDurableFunction` or `impl Graph`",
        );
    }
    let mut inner = body.stream();
    inner.extend(
        "#[doc(hidden)] const BODY_FACTS: ::perennial::BodyFacts = ::perennial::BodyFacts::written_by_workflow_attribute();"
            .parse::<TokenStream>()
            .expect("the body facts item parses"),
    );
    let mut output: TokenStream = head.iter().cloned().collect();
    output.extend([TokenTree::Group(Group::new(Delimiter::Brace, inner))]);
    output
}

/// True when the impl head (`impl .. Trait for Type`) names one of [`WORKFLOW_TRAITS`] before `for`.
fn names_workflow_trait(head: &[TokenTree]) -> bool {
    let mut seen_impl = false;
    for token in head {
        match token {
            TokenTree::Ident(ident) if ident.to_string() == "impl" => seen_impl = true,
            TokenTree::Ident(ident) if ident.to_string() == "for" => return false,
            TokenTree::Ident(ident)
                if seen_impl && WORKFLOW_TRAITS.contains(&ident.to_string().as_str()) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

fn compile_error(message: &str) -> TokenStream {
    format!("::core::compile_error!({message:?});")
        .parse()
        .expect("a compile_error! call parses")
}
