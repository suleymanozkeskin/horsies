//! The attribute `#[perennial::task]`: the required attribute of `impl Task` and `impl BlockingTask`.
//!
//! The attribute writes the hidden trait item `TASK_ATTRIBUTE`, so an impl without the attribute does not compile. The
//! item says whether the body asks for the stop request: `check` names a task that leaves a stop request to a body that
//! never asks for it. The attribute puts `#[deny(unused_must_use)]` on the body function `run`, so a task body that drops an outcome does not compile,
//! whatever lints the crate sets. The Rust client has no run-time check of dropped outcomes; this attribute is the
//! check.

use proc_macro2::{Delimiter, Span, TokenStream, TokenTree};

use crate::workflow::{
    compile_error, find_impl_for, ident_text, impl_trait_start, is_punct,
    items_with_denied_must_use, read_body_function,
};

/// The body function of a task impl.
const BODY_FUNCTION: &str = "run";

/// The methods of the attempt that give the stop request.
const STOP_REQUEST_METHODS: [&str; 2] = ["stop_request", "wait_stop_request"];

/// True when the impl head (`impl .. Trait for Type`) names `Task` or `BlockingTask`.
fn names_task_trait(head: &[TokenTree]) -> bool {
    let Some(impl_at) = head
        .iter()
        .position(|token| ident_text(Some(token)).is_some_and(|text| text == "impl"))
    else {
        return false;
    };
    let Some(trait_start) = impl_trait_start(head, impl_at) else {
        return false;
    };
    let Some(for_at) = find_impl_for(head, impl_at) else {
        return false;
    };
    let Some(trait_tokens) = head.get(trait_start..for_at) else {
        return false;
    };
    let trait_name = trait_tokens
        .iter()
        .take_while(|token| !is_punct(Some(token), '<'))
        .filter_map(|token| ident_text(Some(token)))
        .last();
    matches!(trait_name.as_deref(), Some("Task") | Some("BlockingTask"))
}

/// What the body does with the stop request, as the variant of `perennial::StopRequestUse`. The scan reads the tokens of the
/// body and follows no call into a function: a body that uses its attempt other than as `attempt.method(..)`, or clones it,
/// gives it to code that the scan does not read.
fn stop_request_use(items: &[TokenTree]) -> &'static str {
    let Some((attempt, body)) = read_body_function(items, BODY_FUNCTION) else {
        return "NotRead";
    };
    let mut is_passed_on = false;
    let mut pending = vec![body.stream()];
    while let Some(stream) = pending.pop() {
        let tokens: Vec<TokenTree> = stream.into_iter().collect();
        for (at, token) in tokens.iter().enumerate() {
            if let TokenTree::Group(group) = token {
                pending.push(group.stream());
            }
            let Some(name) = ident_text(Some(token)) else {
                continue;
            };
            let is_member = is_punct(at.checked_sub(1).and_then(|before| tokens.get(before)), '.');
            if is_member && STOP_REQUEST_METHODS.contains(&name.as_str()) {
                return "Read";
            }
            if !is_member && attempt.as_ref() == Some(&name) {
                let is_cloned =
                    ident_text(tokens.get(at + 2)).is_some_and(|method| method == "clone");
                is_passed_on |= !is_punct(tokens.get(at + 1), '.') || is_cloned;
            }
        }
    }
    match is_passed_on {
        true => "AttemptPassedOn",
        false => "NotRead",
    }
}

/// The expansion of `#[perennial::task]`: the impl with `#[deny(unused_must_use)]` on `run` and the hidden trait item
/// `TASK_ATTRIBUTE`.
pub(crate) fn expand(arguments: &TokenStream, item: TokenStream) -> TokenStream {
    if !arguments.is_empty() {
        return compile_error(Span::call_site(), "#[perennial::task] takes no arguments");
    }
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), head)) = tokens.split_last() else {
        return compile_error(
            Span::call_site(),
            "#[perennial::task] goes on an impl block",
        );
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error(
            Span::call_site(),
            "#[perennial::task] goes on an impl block",
        );
    }
    if !names_task_trait(head) {
        return compile_error(
            Span::call_site(),
            "#[perennial::task] goes on `impl Task` or `impl BlockingTask`",
        );
    }
    let items: Vec<TokenTree> = body.stream().into_iter().collect();
    let item_span = head.first().map_or(Span::call_site(), |token| token.span());
    let stop_request = proc_macro2::Ident::new(stop_request_use(&items), Span::call_site());
    let mut inner = items_with_denied_must_use(&items, BODY_FUNCTION);
    inner.extend(quote::quote_spanned!(item_span=>
        #[doc(hidden)]
        const SITE_FILE: &'static str = ::core::file!();
        #[doc(hidden)]
        const SITE_LINE: u32 = ::core::line!();
        #[doc(hidden)]
        const SITE_COLUMN: u32 = ::core::column!();
        #[doc(hidden)]
        const TASK_ATTRIBUTE: ::perennial::TaskBodyFacts =
            ::perennial::TaskBodyFacts::written_by_task_attribute(::perennial::StopRequestUse::#stop_request);
    ));
    let mut output: TokenStream = head.iter().cloned().collect();
    output.extend([TokenTree::Group(proc_macro2::Group::new(
        Delimiter::Brace,
        inner.into_iter().collect(),
    ))]);
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn expanded_with(arguments: &str, source: &str) -> String {
        let arguments = TokenStream::from_str(arguments).expect("the arguments parse");
        let tokens = TokenStream::from_str(source).expect("the impl parses");
        expand(&arguments, tokens).to_string()
    }

    fn expanded(source: &str) -> String {
        expanded_with("", source)
    }

    #[test]
    fn the_body_function_of_each_task_form_is_denied_unused_must_use() {
        let attribute = "# [deny (unused_must_use)]";
        let task = expanded(
            "impl Task for Pay { const NAME: &'static str = \"pay\"; async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            task.contains(&format!("{attribute} async fn run")),
            "{task}"
        );
        let blocking = expanded(
            "impl BlockingTask for Pay { const NAME: &'static str = \"pay\"; pub fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            blocking.contains(&format!("{attribute} pub fn run")),
            "{blocking}"
        );
    }

    #[test]
    fn the_attribute_writes_the_hidden_trait_item() {
        let text = expanded(
            "impl Task for Pay { const NAME: &'static str = \"pay\"; async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            text.contains(
                "# [doc (hidden)] const TASK_ATTRIBUTE : :: perennial :: TaskBodyFacts = "
            ),
            "{text}"
        );
    }

    #[test]
    fn the_hidden_item_says_what_the_body_does_with_the_stop_request() {
        let used = |body: &str| -> &'static str {
            let source = format!(
                "fn spec() -> S {{ S::new() }} async fn run(attempt: Attempt, value: In) -> Out {{ {body} }}"
            );
            let tokens = TokenStream::from_str(&source).expect("the items parse");
            let items: Vec<TokenTree> = tokens.into_iter().collect();
            stop_request_use(&items)
        };
        for body in [
            "loop { if let StopRequestAnswer::StopRequested(stop) = attempt.stop_request() { return stop; } }",
            "let current = attempt.clone(); spawn(move || matches!(current.stop_request(), Asked(_)))",
            "select! { stop = attempt.wait_stop_request() => Err(stop.into()), end = work(value) => end }",
        ] {
            assert_eq!(used(body), "Read", "{body}");
        }
        for body in [
            "work(&attempt, value).await",
            "let held = attempt.clone(); held.id()",
        ] {
            assert_eq!(used(body), "AttemptPassedOn", "{body}");
        }
        for body in ["Ok(value)", "Ok(attempt.number())", "Ok(value.attempt)"] {
            assert_eq!(used(body), "NotRead", "{body}");
        }
    }

    #[test]
    fn the_attribute_stands_before_the_body_function_and_after_the_item_before_it() {
        let text = expanded(
            "impl Task for Pay { fn spec() -> S { S::new() } #[doc = \"the body\"] async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            text.contains("} # [deny (unused_must_use)] # [doc = \"the body\"] async fn run"),
            "{text}"
        );
        assert_eq!(text.matches("deny (unused_must_use)").count(), 1, "{text}");
    }

    #[test]
    fn only_the_body_function_is_denied() {
        let text = expanded(
            "impl Task for Pay { const NAME: &'static str = \"pay\"; fn spec() -> S { S::new() } async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        let at_spec = text.find("fn spec").expect("spec is kept");
        let at_deny = text
            .find("deny (unused_must_use)")
            .expect("the attribute is written");
        assert!(at_spec < at_deny, "{text}");
    }

    #[test]
    fn arguments_are_refused() {
        let text = expanded_with(
            "queue",
            "impl Task for Pay { async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(text.contains("takes no arguments"), "{text}");
    }

    #[test]
    fn another_trait_is_refused() {
        let text = expanded(
            "impl DurableFunction for Pay { async fn run(ctx: WorkflowContext, value: In) -> Out { } }",
        );
        assert!(
            text.contains("goes on `impl Task` or `impl BlockingTask`"),
            "{text}"
        );
    }

    #[test]
    fn a_non_impl_item_is_refused() {
        let text = expanded("struct Pay;");
        assert!(text.contains("goes on an impl block"), "{text}");
    }

    #[test]
    fn a_higher_ranked_bound_in_impl_generics_does_not_shadow_the_impl_for() {
        let text = expanded(
            "impl<F: for<'a> Fn(&'a u8) -> u8> Task for T<F> { const NAME: &'static str = \"t\"; async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            text.contains("# [deny (unused_must_use)] async fn run"),
            "{text}"
        );
        assert!(
            text.contains(
                "# [doc (hidden)] const TASK_ATTRIBUTE : :: perennial :: TaskBodyFacts = "
            ),
            "{text}"
        );
        assert!(!text.contains("compile_error"), "{text}");

        let blocking = expanded(
            "impl<T: Trait<Item = Vec<u8>>> BlockingTask for W<T> { const NAME: &'static str = \"t\"; fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            blocking.contains("# [deny (unused_must_use)] fn run"),
            "{blocking}"
        );
        assert!(!blocking.contains("compile_error"), "{blocking}");

        let bound_only = expanded(
            "impl<T: Task> OtherTrait for W<T> { async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            bound_only.contains("goes on `impl Task` or `impl BlockingTask`"),
            "{bound_only}"
        );
    }

    #[test]
    fn a_for_before_impl_is_refused_without_panicking() {
        let text = expanded(
            "for impl Task { async fn run(attempt: Attempt, value: In) -> Out { } }",
        );
        assert!(
            text.contains("goes on `impl Task` or `impl BlockingTask`"),
            "{text}"
        );
    }
}
