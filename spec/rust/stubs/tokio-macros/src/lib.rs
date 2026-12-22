//! Stand-in for `tokio-macros` (no crates.io on this machine).
//!
//! `#[tokio::main]` and `#[tokio::test]` turn `async fn name() -> R { body }` into
//! `fn name() -> R { Builder::..().enable_all().build().expect(..).block_on(async move { body }) }`, as the real
//! macros do. The body keeps its spans, so a type error in it points at its own line.

use proc_macro::{Delimiter, Group, TokenStream, TokenTree};

#[proc_macro_attribute]
pub fn main(_arguments: TokenStream, item: TokenStream) -> TokenStream {
    wrap_in_runtime(item, "new_multi_thread", EntryKind::Main)
}

#[proc_macro_attribute]
pub fn test(_arguments: TokenStream, item: TokenStream) -> TokenStream {
    wrap_in_runtime(item, "new_current_thread", EntryKind::Test)
}

/// Whether the function is the program entry or a test.
#[derive(Clone, Copy, PartialEq, Eq)]
enum EntryKind {
    Main,
    Test,
}

fn parse_text(text: &str) -> TokenStream {
    text.parse().expect("generated code parses")
}

fn wrap_in_runtime(item: TokenStream, builder: &str, kind: EntryKind) -> TokenStream {
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), signature)) = tokens.split_last() else {
        return parse_text(
            "::core::compile_error!(\"tokio stub: expected an async fn with a body\");",
        );
    };
    if body.delimiter() != Delimiter::Brace {
        return parse_text(
            "::core::compile_error!(\"tokio stub: expected an async fn with a body\");",
        );
    }
    let mut output = TokenStream::new();
    if kind == EntryKind::Test {
        output.extend(parse_text("#[::core::prelude::v1::test]"));
    }
    output.extend(
        signature
            .iter()
            .filter(
                |token| !matches!(token, TokenTree::Ident(ident) if ident.to_string() == "async"),
            )
            .cloned(),
    );
    let mut arguments = parse_text("async move");
    arguments.extend([TokenTree::Group(body.clone())]);
    let mut block = parse_text(&format!(
        "::tokio::runtime::Builder::{builder}().enable_all().build().expect(\"the tokio runtime\").block_on"
    ));
    block.extend([TokenTree::Group(Group::new(
        Delimiter::Parenthesis,
        arguments,
    ))]);
    output.extend([TokenTree::Group(Group::new(Delimiter::Brace, block))]);
    output
}
