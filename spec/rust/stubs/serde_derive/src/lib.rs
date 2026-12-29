//! Stand-in for `serde_derive` (no crates.io on this machine).
//!
//! `#[derive(Serialize)]` and `#[derive(Deserialize)]` write the marker impl of the serde stub and a check that every
//! field type implements the same trait, as the real derive requires. Generic items are refused with a compile error
//! (the programs have none). Bodies never run: only `cargo check` runs.

use proc_macro::{Delimiter, Group, Spacing, TokenStream, TokenTree};

#[proc_macro_derive(Serialize, attributes(serde))]
pub fn derive_serialize(input: TokenStream) -> TokenStream {
    expand(input, Derived::Serialize)
}

#[proc_macro_derive(Deserialize, attributes(serde))]
pub fn derive_deserialize(input: TokenStream) -> TokenStream {
    expand(input, Derived::Deserialize)
}

/// Which marker trait the derive writes.
#[derive(Clone, Copy)]
enum Derived {
    Serialize,
    Deserialize,
}

/// The parts of a struct or an enum that the derive needs.
struct ParsedItem {
    name: String,
    field_types: Vec<TokenStream>,
}

fn expand(input: TokenStream, derived: Derived) -> TokenStream {
    match parse_item(input) {
        Ok(item) => render(&item, derived),
        Err(message) => compile_error(&message),
    }
}

fn compile_error(message: &str) -> TokenStream {
    format!("::core::compile_error!({message:?});")
        .parse()
        .expect("a compile_error! call parses")
}

fn parse_item(input: TokenStream) -> Result<ParsedItem, String> {
    let tokens: Vec<TokenTree> = input.into_iter().collect();
    let mut index = skip_attributes_and_visibility(&tokens, 0);
    let keyword = match tokens.get(index) {
        Some(TokenTree::Ident(ident)) => ident.to_string(),
        _ => return Err("serde stub derive: expected `struct` or `enum`".to_string()),
    };
    index += 1;
    let name = match tokens.get(index) {
        Some(TokenTree::Ident(ident)) => ident.to_string(),
        _ => return Err("serde stub derive: expected the item name".to_string()),
    };
    index += 1;
    match tokens.get(index) {
        Some(TokenTree::Punct(punct)) if punct.as_char() == '<' => {
            return Err(
                "serde stub derive: generic items are not handled by this stub".to_string(),
            );
        }
        Some(TokenTree::Ident(ident)) if ident.to_string() == "where" => {
            return Err(
                "serde stub derive: where clauses are not handled by this stub".to_string(),
            );
        }
        _ => {}
    }
    let body = tokens.get(index);
    let field_types = match (keyword.as_str(), body) {
        ("struct", Some(TokenTree::Group(group))) if group.delimiter() == Delimiter::Brace => {
            named_field_types(group.stream())?
        }
        ("struct", Some(TokenTree::Group(group)))
            if group.delimiter() == Delimiter::Parenthesis =>
        {
            tuple_field_types(group.stream())
        }
        ("struct", _) => Vec::new(),
        ("enum", Some(TokenTree::Group(group))) if group.delimiter() == Delimiter::Brace => {
            variant_field_types(group.stream())?
        }
        _ => {
            return Err(format!(
                "serde stub derive: `{keyword}` is not handled by this stub"
            ));
        }
    };
    Ok(ParsedItem { name, field_types })
}

/// The index of the first token after the outer attributes and the visibility.
fn skip_attributes_and_visibility(tokens: &[TokenTree], start: usize) -> usize {
    let mut index = start;
    loop {
        match (tokens.get(index), tokens.get(index + 1)) {
            (Some(TokenTree::Punct(punct)), Some(TokenTree::Group(group)))
                if punct.as_char() == '#' && group.delimiter() == Delimiter::Bracket =>
            {
                index += 2;
            }
            (Some(TokenTree::Ident(ident)), next) if ident.to_string() == "pub" => {
                index += 1;
                if let Some(TokenTree::Group(group)) = next {
                    if group.delimiter() == Delimiter::Parenthesis {
                        index += 1;
                    }
                }
            }
            _ => return index,
        }
    }
}

/// Splits a token stream at the commas outside angle brackets.
fn split_top_level_commas(stream: TokenStream) -> Vec<Vec<TokenTree>> {
    let mut segments: Vec<Vec<TokenTree>> = Vec::new();
    let mut current: Vec<TokenTree> = Vec::new();
    let mut angle_depth: u32 = 0;
    let mut previous_was_joint_minus = false;
    for token in stream {
        let mut joint_minus = false;
        if let TokenTree::Punct(punct) = &token {
            match punct.as_char() {
                ',' if angle_depth == 0 => {
                    segments.push(std::mem::take(&mut current));
                    previous_was_joint_minus = false;
                    continue;
                }
                '<' => angle_depth += 1,
                '>' if !previous_was_joint_minus => angle_depth = angle_depth.saturating_sub(1),
                '-' => joint_minus = punct.spacing() == Spacing::Joint,
                _ => {}
            }
        }
        previous_was_joint_minus = joint_minus;
        current.push(token);
    }
    if !current.is_empty() {
        segments.push(current);
    }
    segments
}

fn named_field_types(stream: TokenStream) -> Result<Vec<TokenStream>, String> {
    let mut types = Vec::new();
    for segment in split_top_level_commas(stream) {
        let start = skip_attributes_and_visibility(&segment, 0);
        match (segment.get(start), segment.get(start + 1)) {
            (Some(TokenTree::Ident(_)), Some(TokenTree::Punct(colon)))
                if colon.as_char() == ':' =>
            {
                types.push(segment[start + 2..].iter().cloned().collect());
            }
            _ => return Err("serde stub derive: expected `name: Type` in a field list".to_string()),
        }
    }
    Ok(types)
}

fn tuple_field_types(stream: TokenStream) -> Vec<TokenStream> {
    split_top_level_commas(stream)
        .into_iter()
        .map(|segment| {
            let start = skip_attributes_and_visibility(&segment, 0);
            segment[start..].iter().cloned().collect()
        })
        .collect()
}

fn variant_field_types(stream: TokenStream) -> Result<Vec<TokenStream>, String> {
    let mut types = Vec::new();
    for segment in split_top_level_commas(stream) {
        let start = skip_attributes_and_visibility(&segment, 0);
        match segment.get(start + 1) {
            Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Brace => {
                types.extend(named_field_types(group.stream())?);
            }
            Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis => {
                types.extend(tuple_field_types(group.stream()));
            }
            _ => {}
        }
    }
    Ok(types)
}

fn parse_text(text: &str) -> TokenStream {
    text.parse().expect("generated code parses")
}

fn render(item: &ParsedItem, derived: Derived) -> TokenStream {
    let name = &item.name;
    let (impl_text, bound) = match derived {
        Derived::Serialize => (
            format!("impl ::serde::Serialize for {name} {{}}"),
            "?::core::marker::Sized + ::serde::Serialize",
        ),
        Derived::Deserialize => (
            format!("impl<'de> ::serde::Deserialize<'de> for {name} {{}}"),
            "::serde::de::DeserializeOwned",
        ),
    };
    let mut checks = TokenStream::new();
    for field_type in &item.field_types {
        checks.extend(parse_text("assert_field_type::<"));
        checks.extend(field_type.clone());
        checks.extend(parse_text(">();"));
    }
    let mut block = parse_text(&format!(
        "fn assert_field_type<T: {bound}>() {{}} fn check_field_types()"
    ));
    block.extend([TokenTree::Group(Group::new(Delimiter::Brace, checks))]);
    let mut output = parse_text(&impl_text);
    output.extend(parse_text("#[allow(dead_code)] const _: () ="));
    output.extend([TokenTree::Group(Group::new(Delimiter::Brace, block))]);
    output.extend(parse_text(";"));
    output
}
