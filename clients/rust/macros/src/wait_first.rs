//! `wait_first!` and `blocking::wait_first!`: the wait for the first of 2 to 8 named members.
//!
//! ```text
//! wait_first!(ctx, until = <bound>, unfinished = <option>, {
//!     <name> = <member> => <body>,
//!     timeout(<name>) => <body>,
//! })
//! ```
//!
//! A name is the name of the member, and in its arm it is the answer of the member. The macro writes a `match` over the
//! answer of the wait, so each arm is code of the body around it: `return`, `?` and `.await` work in it. The body scan of
//! `#[perennial::workflow]` reads the call with the same parser.

use std::collections::HashSet;

use proc_macro2::{Delimiter, Group, Ident, Punct, Spacing, Span, TokenStream, TokenTree};

/// The fewest and the most members of a wait: the answer types of the crate `perennial` are `FirstOf2` to `FirstOf8`.
const MEMBERS_MINIMUM: usize = 2;
const MEMBERS_MAXIMUM: usize = 8;

/// The variants of `FirstOf2` to `FirstOf8`, in member order.
const POSITIONS: [&str; MEMBERS_MAXIMUM] = [
    "First", "Second", "Third", "Fourth", "Fifth", "Sixth", "Seventh", "Eighth",
];

/// The word that starts the arm of the passed time bound.
const TIMEOUT: &str = "timeout";

/// Whether the wait of the call is awaited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitForm {
    Awaited,
    Blocking,
}

/// One member: its name, the expression of the member, and the body of its arm.
#[derive(Debug, Clone)]
pub(crate) struct MemberArm {
    pub(crate) name: Ident,
    pub(crate) member: Vec<TokenTree>,
    pub(crate) body: Vec<TokenTree>,
}

/// The name that the arm of the passed time bound gives the answer.
#[derive(Debug, Clone)]
pub(crate) enum TimeoutBinding {
    Named(Vec<TokenTree>),
    NotNamed,
}

/// The arm of the passed time bound.
#[derive(Debug, Clone)]
pub(crate) struct TimeoutArm {
    pub(crate) binding: TimeoutBinding,
    pub(crate) body: Vec<TokenTree>,
}

/// What the call says of the members that have not finished when the answer comes.
#[derive(Debug, Clone)]
pub(crate) enum UnfinishedOption {
    Given(Vec<TokenTree>),
    LeftOut,
}

/// A whole call of `wait_first!`.
#[derive(Debug, Clone)]
pub(crate) struct WaitFirstCall {
    pub(crate) context: Vec<TokenTree>,
    pub(crate) until: Vec<TokenTree>,
    pub(crate) unfinished: UnfinishedOption,
    pub(crate) members: Vec<MemberArm>,
    pub(crate) timeout: TimeoutArm,
}

impl WaitFirstCall {
    /// Each part of the call that is code of the author: every expression and every arm body.
    pub(crate) fn author_code(&self) -> Vec<TokenStream> {
        let unfinished = match &self.unfinished {
            UnfinishedOption::Given(value) => value.as_slice(),
            UnfinishedOption::LeftOut => &[],
        };
        let arms = self
            .members
            .iter()
            .flat_map(|arm| [arm.member.as_slice(), arm.body.as_slice()]);
        [
            self.context.as_slice(),
            self.until.as_slice(),
            unfinished,
            self.timeout.body.as_slice(),
        ]
        .into_iter()
        .chain(arms)
        .map(|tokens| tokens.iter().cloned().collect())
        .collect()
    }
}

/// Why a call does not read, and where.
#[derive(Debug)]
pub(crate) struct CallRefused {
    pub(crate) span: Span,
    pub(crate) message: String,
}

fn refused<T>(span: Span, message: impl Into<String>) -> Result<T, CallRefused> {
    Err(CallRefused {
        span,
        message: format!("wait_first!: {}", message.into()),
    })
}

fn is_punct(token: Option<&TokenTree>, character: char) -> bool {
    matches!(token, Some(TokenTree::Punct(punct)) if punct.as_char() == character)
}

/// Whether the word `text` stands there.
fn is_word(token: Option<&TokenTree>, text: &str) -> bool {
    matches!(token, Some(TokenTree::Ident(word)) if word == text)
}

/// Whether `=>` stands at `at`.
fn is_arrow(tokens: &[TokenTree], at: usize) -> bool {
    is_punct(tokens.get(at), '=') && is_punct(tokens.get(at + 1), '>')
}

/// The index after the generic arguments that open at `open` with `<` (after `::`).
fn after_generic_arguments(tokens: &[TokenTree], open: usize) -> usize {
    let mut depth = 0_usize;
    let mut at = open;
    while at < tokens.len() {
        if is_punct(tokens.get(at), '<') {
            depth += 1;
        } else if is_punct(tokens.get(at), '>') && !is_punct(tokens.get(at - 1), '-') {
            depth -= 1;
            if depth == 0 {
                return at + 1;
            }
        }
        at += 1;
    }
    at
}

/// The index of the first token from `start` where `is_end` holds, or the end. The generic arguments of a path
/// (`f::<A, B>(..)`) are one part of an expression, so their commas end nothing.
fn end_of_expression(
    tokens: &[TokenTree],
    start: usize,
    is_end: impl Fn(&[TokenTree], usize) -> bool,
) -> usize {
    let mut at = start;
    while at < tokens.len() && !is_end(tokens, at) {
        let opens_arguments = is_punct(tokens.get(at), ':')
            && is_punct(tokens.get(at + 1), ':')
            && is_punct(tokens.get(at + 2), '<');
        at = if opens_arguments {
            after_generic_arguments(tokens, at + 2)
        } else {
            at + 1
        };
    }
    at
}

fn is_comma(tokens: &[TokenTree], at: usize) -> bool {
    is_punct(tokens.get(at), ',')
}

fn after_optional_comma(tokens: &[TokenTree], at: usize) -> usize {
    at + usize::from(is_comma(tokens, at))
}

fn span_at(tokens: &[TokenTree], at: usize) -> Span {
    tokens
        .get(at)
        .or(tokens.last())
        .map_or_else(Span::call_site, TokenTree::span)
}

/// The body of the arm whose `=>` stands at `arrow`, and the index after the arm. As in a `match`, a block ends its arm
/// with or without a comma.
fn read_arm_body(
    tokens: &[TokenTree],
    arrow: usize,
) -> Result<(Vec<TokenTree>, usize), CallRefused> {
    let start = arrow + 2;
    let end = match tokens.get(start) {
        Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Brace => start + 1,
        _ => end_of_expression(tokens, start, is_comma),
    };
    if end == start {
        return refused(span_at(tokens, arrow), "an arm has no body after `=>`");
    }
    Ok((
        tokens[start..end].to_vec(),
        after_optional_comma(tokens, end),
    ))
}

/// Reads `timeout => ..` or `timeout(name) => ..` at `at`; `None` when another arm stands there.
fn read_timeout_arm(
    tokens: &[TokenTree],
    at: usize,
) -> Result<Option<(TimeoutArm, usize)>, CallRefused> {
    if !is_word(tokens.get(at), TIMEOUT) {
        return Ok(None);
    }
    let (binding, arrow) = match tokens.get(at + 1) {
        Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis => {
            let pattern: Vec<TokenTree> = group.stream().into_iter().collect();
            if pattern.is_empty() {
                return refused(
                    group.span(),
                    "`timeout()` names nothing: write `timeout(name)` or `timeout`",
                );
            }
            (TimeoutBinding::Named(pattern), at + 2)
        }
        _ => (TimeoutBinding::NotNamed, at + 1),
    };
    if !is_arrow(tokens, arrow) {
        return refused(
            span_at(tokens, at),
            "`timeout` is the arm of the passed time bound, so no member has this name: write `timeout => ..` or `timeout(name) => ..`",
        );
    }
    let (body, next) = read_arm_body(tokens, arrow)?;
    Ok(Some((TimeoutArm { binding, body }, next)))
}

/// Whether each character of the identifier is an ASCII letter, a digit or `_`: the names of members have one rule in
/// every client. The compiler already refuses a digit in front. A raw identifier (`r#type`) has a `#`.
fn is_member_name(identifier: &str) -> bool {
    identifier
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// Reads `name = member => body` at `at`.
fn read_member_arm(tokens: &[TokenTree], at: usize) -> Result<(MemberArm, usize), CallRefused> {
    let Some(TokenTree::Ident(name)) = tokens.get(at) else {
        return refused(
            span_at(tokens, at),
            "an arm is `name = member => ..`; the last one is `timeout => ..`",
        );
    };
    if is_word(tokens.get(at), "_") {
        return refused(name.span(), "`_` names no member: give the member a name");
    }
    if !is_member_name(&name.to_string()) {
        return refused(
            name.span(),
            format!("the name `{name}` has a character outside `A-Z`, `a-z`, `0-9` and `_`"),
        );
    }
    if !is_punct(tokens.get(at + 1), '=') || is_arrow(tokens, at + 1) {
        return refused(
            name.span(),
            format!("the arm `{name}` has no member: write `{name} = member => ..`"),
        );
    }
    let start = at + 2;
    let arrow = end_of_expression(tokens, start, |tokens, at| {
        is_arrow(tokens, at) || is_comma(tokens, at)
    });
    if arrow == start || !is_arrow(tokens, arrow) {
        return refused(
            name.span(),
            format!("the arm `{name}` is `{name} = member => ..`"),
        );
    }
    let (body, next) = read_arm_body(tokens, arrow)?;
    let arm = MemberArm {
        name: name.clone(),
        member: tokens[start..arrow].to_vec(),
        body,
    };
    Ok((arm, next))
}

/// Refuses a count of members outside 2 to 8, and a name that two members have.
fn check_members(members: &[MemberArm], span: Span) -> Result<(), CallRefused> {
    if members.len() < MEMBERS_MINIMUM {
        return refused(
            span,
            format!(
                "a wait has {MEMBERS_MINIMUM} to {MEMBERS_MAXIMUM} members, and this one has {}: `ctx.wait` waits for one member",
                members.len()
            ),
        );
    }
    if let Some(above) = members.get(MEMBERS_MAXIMUM) {
        return refused(
            above.name.span(),
            format!(
                "a wait has {MEMBERS_MINIMUM} to {MEMBERS_MAXIMUM} members, and this one has {}: `ctx.wait_first_list` waits for a list",
                members.len()
            ),
        );
    }
    let mut names = HashSet::new();
    for arm in members {
        if !names.insert(arm.name.to_string()) {
            return refused(
                arm.name.span(),
                format!(
                    "two members have the name `{}`: give each member its own name",
                    arm.name
                ),
            );
        }
    }
    Ok(())
}

/// Reads the arms between the braces: the members, then the arm of the time bound.
fn read_arms(arms: &Group) -> Result<(Vec<MemberArm>, TimeoutArm), CallRefused> {
    let tokens: Vec<TokenTree> = arms.stream().into_iter().collect();
    let mut members = Vec::new();
    let mut at = 0;
    while at < tokens.len() {
        if let Some((timeout, next)) = read_timeout_arm(&tokens, at)? {
            if next < tokens.len() {
                return refused(span_at(&tokens, at), "the arm `timeout` is the last one");
            }
            check_members(&members, arms.span())?;
            return Ok((members, timeout));
        }
        let (arm, next) = read_member_arm(&tokens, at)?;
        members.push(arm);
        at = next;
    }
    refused(
        arms.span(),
        "the last arm is missing: `timeout => ..` says what happens when the time bound passes",
    )
}

/// The value of the option `name = value,` at `at` and the index after it; `None` when another word stands there.
fn read_option(
    tokens: &[TokenTree],
    at: usize,
    name: &str,
) -> Result<Option<(Vec<TokenTree>, usize)>, CallRefused> {
    if !is_word(tokens.get(at), name) {
        return Ok(None);
    }
    let start = at + 2;
    let end = end_of_expression(tokens, start.min(tokens.len()), is_comma);
    if !is_punct(tokens.get(at + 1), '=') || end <= start || end == tokens.len() {
        return refused(
            span_at(tokens, at),
            format!("the option is `{name} = value,`"),
        );
    }
    Ok(Some((tokens[start..end].to_vec(), end + 1)))
}

/// Reads the arguments of `wait_first!`.
pub(crate) fn read_call(arguments: TokenStream) -> Result<WaitFirstCall, CallRefused> {
    let tokens: Vec<TokenTree> = arguments.into_iter().collect();
    let context_end = end_of_expression(&tokens, 0, is_comma);
    if context_end == 0 || context_end == tokens.len() {
        return refused(
            span_at(&tokens, 0),
            "the call is `wait_first!(ctx, until = bound, { name = member => .., timeout => .. })`",
        );
    }
    let Some((until, at)) = read_option(&tokens, context_end + 1, "until")? else {
        return refused(
            span_at(&tokens, context_end + 1),
            "the option `until = bound,` comes after the context",
        );
    };
    let (unfinished, at) = match read_option(&tokens, at, "unfinished")? {
        Some((value, next)) => (UnfinishedOption::Given(value), next),
        None => (UnfinishedOption::LeftOut, at),
    };
    let Some(TokenTree::Group(arms)) = tokens.get(at) else {
        return refused(
            span_at(&tokens, at),
            "the arms stand in braces after the options `until` and `unfinished`",
        );
    };
    if arms.delimiter() != Delimiter::Brace || after_optional_comma(&tokens, at + 1) < tokens.len()
    {
        return refused(arms.span(), "the arms in braces are the last argument");
    }
    let (members, timeout) = read_arms(arms)?;
    Ok(WaitFirstCall {
        context: tokens[..context_end].to_vec(),
        until,
        unfinished,
        members,
        timeout,
    })
}

/// Code that the macro writes itself.
fn code(text: &str) -> TokenStream {
    text.parse().expect("the code of the macro parses")
}

fn group(delimiter: Delimiter, tokens: impl IntoIterator<Item = TokenTree>) -> TokenTree {
    TokenTree::Group(Group::new(delimiter, tokens.into_iter().collect()))
}

fn comma() -> TokenTree {
    TokenTree::Punct(Punct::new(',', Spacing::Alone))
}

/// `::perennial::FirstOfN::<variant>(<pattern>) => <body>,`
fn answer_arm(
    count: usize,
    variant: &str,
    pattern: Vec<TokenTree>,
    body: Vec<TokenTree>,
) -> Vec<TokenTree> {
    let mut arm: Vec<TokenTree> = code(&format!("::perennial::FirstOf{count}::{variant}"))
        .into_iter()
        .collect();
    arm.push(group(Delimiter::Parenthesis, pattern));
    arm.extend(code("=>"));
    arm.extend(body);
    arm.push(comma());
    arm
}

/// The `match` over the answer of the wait.
fn written_wait(call: WaitFirstCall, form: WaitForm) -> TokenStream {
    let count = call.members.len();
    let mut arguments: Vec<TokenTree> = Vec::new();
    let mut members: Vec<TokenTree> = Vec::new();
    let mut arms: Vec<TokenTree> = Vec::new();
    for (arm, variant) in call.members.into_iter().zip(POSITIONS) {
        members.extend(arm.member);
        members.push(comma());
        arms.extend(answer_arm(
            count,
            variant,
            vec![TokenTree::Ident(arm.name)],
            arm.body,
        ));
    }
    let time_reached = match call.timeout.binding {
        TimeoutBinding::Named(pattern) => pattern,
        TimeoutBinding::NotNamed => code("_").into_iter().collect(),
    };
    arms.extend(answer_arm(
        count,
        "TimeReached",
        time_reached,
        call.timeout.body,
    ));
    arguments.push(group(Delimiter::Parenthesis, members));
    arguments.push(comma());
    arguments.extend(call.until);
    arguments.push(comma());
    match call.unfinished {
        UnfinishedOption::Given(value) => arguments.extend(value),
        UnfinishedOption::LeftOut => arguments.extend(code("::perennial::Unfinished::LetRun")),
    }
    let mut written = code("match");
    written.extend([group(Delimiter::Parenthesis, call.context)]);
    written.extend(code(".first_of_named_members"));
    written.extend([group(Delimiter::Parenthesis, arguments)]);
    match form {
        WaitForm::Awaited => written.extend(code(".await")),
        WaitForm::Blocking => {}
    }
    written.extend([group(Delimiter::Brace, arms)]);
    // A block, so the call is one expression wherever it stands.
    [group(Delimiter::Brace, written)].into_iter().collect()
}

/// `::core::compile_error!("..")` at the place that the refusal names.
fn compile_error(refusal: &CallRefused) -> TokenStream {
    code(&format!("::core::compile_error!{{{:?}}}", refusal.message))
        .into_iter()
        .map(|mut token| {
            token.set_span(refusal.span);
            token
        })
        .collect()
}

/// The code of one call.
pub(crate) fn expand(arguments: TokenStream, form: WaitForm) -> TokenStream {
    match read_call(arguments) {
        Ok(call) => written_wait(call, form),
        Err(refusal) => compile_error(&refusal),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expanded(arguments: &str, form: WaitForm) -> String {
        expand(arguments.parse().expect("the arguments parse"), form).to_string()
    }

    /// The text with one form of its spaces, for a comparison of code.
    fn same_code(written: &str, wanted: &str) {
        let wanted: TokenStream = wanted.parse().expect("the wanted code parses");
        assert_eq!(written, wanted.to_string());
    }

    fn refusal(arguments: &str) -> String {
        match read_call(arguments.parse().expect("the arguments parse")) {
            Ok(call) => panic!("the call reads: {call:?}"),
            Err(refusal) => refusal.message,
        }
    }

    #[test]
    fn a_call_is_a_match_over_the_answer_by_member_position() {
        same_code(
            &expanded(
                "ctx, until = Duration::from_secs(60), { paid = payment => { use_it(paid) }, stop = EndRequest::arrival() => return Err(stop.end_run_cancelled()), timeout(reached) => reached.reached_at, }",
                WaitForm::Awaited,
            ),
            "{ match (ctx).first_of_named_members((payment, EndRequest::arrival(),), Duration::from_secs(60), ::perennial::Unfinished::LetRun).await { \
             ::perennial::FirstOf2::First(paid) => { use_it(paid) }, \
             ::perennial::FirstOf2::Second(stop) => return Err(stop.end_run_cancelled()), \
             ::perennial::FirstOf2::TimeReached(reached) => reached.reached_at, } }",
        );
    }

    #[test]
    fn the_blocking_form_awaits_nothing_and_takes_the_option_and_a_timeout_with_no_name() {
        same_code(
            &expanded(
                "&ctx, until = day, unfinished = Unfinished::Stop, { a = one => {} b = two => {} c = three => {} timeout => {} }",
                WaitForm::Blocking,
            ),
            "{ match (&ctx).first_of_named_members((one, two, three,), day, Unfinished::Stop) { \
             ::perennial::FirstOf3::First(a) => {}, ::perennial::FirstOf3::Second(b) => {}, \
             ::perennial::FirstOf3::Third(c) => {}, ::perennial::FirstOf3::TimeReached(_) => {}, } }",
        );
    }

    #[test]
    fn a_comma_in_generic_arguments_ends_no_expression() {
        let call = read_call(
            "ctx, until = bound::<A, B>(x), { a = member::<fn(u8) -> C, D>() => pick::<E, F>(a), b = two => {}, timeout => {} }"
                .parse()
                .expect("the arguments parse"),
        )
        .expect("the call reads");
        assert_eq!(call.members.len(), 2);
        let body: TokenStream = call.members[0].body.iter().cloned().collect();
        same_code(&body.to_string(), "pick::<E, F>(a)");
    }

    #[test]
    fn a_wait_has_2_to_8_members() {
        let of = |count: usize| {
            let arms: String = (0..count)
                .map(|n| format!("m{n} = s{n} => {{}}, "))
                .collect();
            format!("ctx, until = day, {{ {arms} timeout => {{}} }}")
        };
        assert!(refusal(&of(0)).contains("this one has 0"));
        assert!(refusal(&of(1)).contains("this one has 1: `ctx.wait` waits for one member"));
        assert!(read_call(of(8).parse().expect("parses")).is_ok());
        assert!(refusal(&of(9)).contains("this one has 9: `ctx.wait_first_list` waits for a list"));
    }

    #[test]
    fn a_repeated_name_and_a_name_that_names_nothing_are_refused() {
        assert!(
            refusal("ctx, until = day, { a = one => {}, a = two => {}, timeout => {} }")
                .contains("two members have the name `a`")
        );
        assert!(
            refusal("ctx, until = day, { _ = one => {}, b = two => {}, timeout => {} }")
                .contains("`_` names no member")
        );
        assert!(
            refusal("ctx, until = day, { timeout = one => {}, b = two => {}, timeout => {} }")
                .contains("no member has this name")
        );
    }

    #[test]
    fn a_name_has_ascii_letters_digits_and_underscores_only() {
        for name in ["größe", "r#type"] {
            let arguments = format!(
                "ctx, until = day, {{ {name} = one => {{}}, b = two => {{}}, timeout => {{}} }}"
            );
            assert!(
                refusal(&arguments).contains("has a character outside"),
                "{name}"
            );
        }
        let accepted = "ctx, until = day, { _first_2 = one => {}, B = two => {}, timeout => {} }";
        assert!(read_call(accepted.parse().expect("parses")).is_ok());
    }

    #[test]
    fn a_part_that_is_missing_or_stands_at_another_place_is_refused() {
        for (arguments, wanted) in [
            ("ctx", "the call is `wait_first!(ctx, until = bound"),
            (
                "ctx, { a = one => {} }",
                "`until = bound,` comes after the context",
            ),
            ("ctx, until = day", "the option is `until = value,`"),
            (
                "ctx, until = day, a = one => {}",
                "the arms stand in braces",
            ),
            (
                "ctx, until = day, { a = one => {} }, more",
                "are the last argument",
            ),
            (
                "ctx, until = day, { a = one => {}, b = two => {} }",
                "the last arm is missing",
            ),
            (
                "ctx, until = day, { timeout => {}, a = one => {} }",
                "`timeout` is the last one",
            ),
            (
                "ctx, until = day, { timeout() => {} }",
                "`timeout()` names nothing",
            ),
            (
                "ctx, until = day, { a => {}, timeout => {} }",
                "the arm `a` has no member",
            ),
            (
                "ctx, until = day, { a = one, timeout => {} }",
                "the arm `a` is `a = member => ..`",
            ),
            (
                "ctx, until = day, { a = one =>, timeout => {} }",
                "an arm has no body after `=>`",
            ),
        ] {
            let message = refusal(arguments);
            assert!(message.contains(wanted), "{arguments}: {message}");
        }
    }
}
