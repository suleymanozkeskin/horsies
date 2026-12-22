//! The attribute `#[horsies::task]`: the required attribute of `impl Task` and `impl BlockingTask`.
//!
//! The attribute writes the hidden trait item `TASK_ATTRIBUTE`, so an impl without the attribute does not compile. It
//! puts `#[deny(unused_must_use)]` on the body function `run`, so a task body that drops an outcome does not compile,
//! whatever lints the crate sets. The Rust client has no run-time check of dropped outcomes; this attribute is the
//! check.

use proc_macro2::{Delimiter, Span, TokenStream, TokenTree};

use crate::workflow::{compile_error, ident_text, items_with_denied_must_use};

/// The body function of a task impl.
const BODY_FUNCTION: &str = "run";

/// True when the impl head (`impl .. Trait for Type`) names `Task` or `BlockingTask`.
fn names_task_trait(head: &[TokenTree]) -> bool {
    let Some(impl_at) = head
        .iter()
        .position(|token| ident_text(Some(token)).is_some_and(|text| text == "impl"))
    else {
        return false;
    };
    let Some(for_at) = (impl_at + 1..head.len())
        .find(|&at| ident_text(head.get(at)).is_some_and(|text| text == "for"))
    else {
        return false;
    };
    let trait_name = head[impl_at + 1..for_at]
        .iter()
        .rev()
        .find_map(|token| ident_text(Some(token)));
    matches!(trait_name.as_deref(), Some("Task") | Some("BlockingTask"))
}

/// The expansion of `#[horsies::task]`: the impl with `#[deny(unused_must_use)]` on `run` and the hidden trait item
/// `TASK_ATTRIBUTE`.
pub(crate) fn expand(arguments: &TokenStream, item: TokenStream) -> TokenStream {
    if !arguments.is_empty() {
        return compile_error(Span::call_site(), "#[horsies::task] takes no arguments");
    }
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), head)) = tokens.split_last() else {
        return compile_error(Span::call_site(), "#[horsies::task] goes on an impl block");
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error(Span::call_site(), "#[horsies::task] goes on an impl block");
    }
    if !names_task_trait(head) {
        return compile_error(
            Span::call_site(),
            "#[horsies::task] goes on `impl Task` or `impl BlockingTask`",
        );
    }
    let items: Vec<TokenTree> = body.stream().into_iter().collect();
    let item_span = head.first().map_or(Span::call_site(), |token| token.span());
    let mut inner = items_with_denied_must_use(&items, BODY_FUNCTION);
    inner.extend(quote::quote_spanned!(item_span=>
        #[doc(hidden)]
        const SITE_FILE: &'static str = ::core::file!();
        #[doc(hidden)]
        const SITE_LINE: u32 = ::core::line!();
        #[doc(hidden)]
        const SITE_COLUMN: u32 = ::core::column!();
        #[doc(hidden)]
        const TASK_ATTRIBUTE: () = ();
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
            text.contains("# [doc (hidden)] const TASK_ATTRIBUTE : () = () ; }"),
            "{text}"
        );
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
}
