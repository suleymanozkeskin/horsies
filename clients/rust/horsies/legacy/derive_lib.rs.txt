//! `#[derive(HorsiesError)]`: declares the closed error enum of a task or a durable function.
//!
//! Each variant names its code with `#[horsies(code = "CODE")]`. The code and the variant's data are one fact.
//! The derive writes:
//! - `impl horsies::HorsiesError` (the code of a value, and the list of codes);
//! - one associated constant per variant, named by its code and typed `horsies::ErrorCode<Self>`
//!   (`MailError::PROVIDER_TIMEOUT`), so a retry policy names only codes of the task's own error type.
//!
//! A missing or repeated code is a compile error with its span.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{parse_macro_input, Data, DeriveInput, Fields, LitStr};

#[proc_macro_derive(HorsiesError, attributes(horsies))]
pub fn derive_horsies_error(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand(&input) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

/// One variant and the code that its attribute names.
struct CodedVariant {
    variant: syn::Ident,
    fields: Fields,
    code: LitStr,
}

fn expand(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let Data::Enum(data) = &input.data else {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "HorsiesError is derived only for an enum",
        ));
    };
    let mut coded: Vec<CodedVariant> = Vec::with_capacity(data.variants.len());
    for variant in &data.variants {
        let code = code_of(variant)?;
        if coded.iter().any(|seen| seen.code.value() == code.value()) {
            return Err(syn::Error::new_spanned(
                &code,
                "this error code is named twice",
            ));
        }
        coded.push(CodedVariant {
            variant: variant.ident.clone(),
            fields: variant.fields.clone(),
            code,
        });
    }
    let name = &input.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    let codes: Vec<&LitStr> = coded.iter().map(|c| &c.code).collect();
    let arms = coded.iter().map(|c| {
        let variant = &c.variant;
        let code = &c.code;
        match &c.fields {
            Fields::Named(_) => quote! { Self::#variant { .. } => #code },
            Fields::Unnamed(_) => quote! { Self::#variant(..) => #code },
            Fields::Unit => quote! { Self::#variant => #code },
        }
    });
    let constants = coded.iter().map(|c| {
        let constant = format_ident!("{}", c.code.value(), span = c.code.span());
        let code = &c.code;
        quote! { pub const #constant: ::horsies::ErrorCode<Self> = ::horsies::ErrorCode::declared(#code); }
    });
    Ok(quote! {
        impl #impl_generics ::horsies::HorsiesError for #name #type_generics #where_clause {
            const CODES: &'static [&'static str] = &[#(#codes),*];
            fn code(&self) -> &'static str {
                match self { #(#arms,)* }
            }
        }
        #[allow(dead_code)]
        impl #impl_generics #name #type_generics #where_clause {
            #(#constants)*
        }
    })
}

fn code_of(variant: &syn::Variant) -> syn::Result<LitStr> {
    let mut found: Option<LitStr> = None;
    for attribute in variant
        .attrs
        .iter()
        .filter(|a| a.path().is_ident("horsies"))
    {
        attribute.parse_nested_meta(|meta| {
            if meta.path.is_ident("code") {
                found = Some(meta.value()?.parse::<LitStr>()?);
                Ok(())
            } else {
                Err(meta.error("expected `code = \"CODE\"`"))
            }
        })?;
    }
    let code = found.ok_or_else(|| {
        syn::Error::new_spanned(&variant.ident, "missing #[horsies(code = \"CODE\")]")
    })?;
    if is_valid_code(&code.value()) {
        Ok(code)
    } else {
        Err(syn::Error::new_spanned(
            &code,
            "an error code is A-Z first, then A-Z, 0-9 or _, 1 to 64 bytes",
        ))
    }
}

/// Error code grammar: one of A-Z, then A-Z, 0-9 or _, at most 64 bytes.
fn is_valid_code(text: &str) -> bool {
    const CODE_BYTES_MAXIMUM: usize = 64;
    let mut bytes = text.bytes();
    let first_is_letter = matches!(bytes.next(), Some(b'A'..=b'Z'));
    first_is_letter
        && text.len() <= CODE_BYTES_MAXIMUM
        && bytes.all(|b| matches!(b, b'A'..=b'Z' | b'0'..=b'9' | b'_'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expand_str(source: &str) -> syn::Result<String> {
        let input: DeriveInput = syn::parse_str(source)?;
        expand(&input).map(|ts| ts.to_string())
    }

    #[test]
    fn expands_unit_tuple_and_struct_variants_with_constants() {
        let out = expand_str(
            r#"
            enum MailError {
                #[horsies(code = "BOUNCED")]
                Bounced,
                #[horsies(code = "RATE_LIMITED")]
                RateLimited(u64),
                #[horsies(code = "PROVIDER_TIMEOUT")]
                ProviderTimeout { host: String },
            }
            "#,
        )
        .expect("valid enum should expand");
        assert!(out.contains("impl :: horsies :: HorsiesError for MailError"));
        assert!(out.contains("\"BOUNCED\" , \"RATE_LIMITED\" , \"PROVIDER_TIMEOUT\""));
        assert!(out.contains("pub const BOUNCED : :: horsies :: ErrorCode < Self >"));
        assert!(out.contains("pub const RATE_LIMITED : :: horsies :: ErrorCode < Self >"));
        assert!(out.contains("pub const PROVIDER_TIMEOUT : :: horsies :: ErrorCode < Self >"));
        assert!(out.contains("Self :: Bounced => \"BOUNCED\""));
        assert!(out.contains("Self :: RateLimited (..) => \"RATE_LIMITED\""));
        assert!(out.contains("Self :: ProviderTimeout { .. } => \"PROVIDER_TIMEOUT\""));
    }

    #[test]
    fn expands_empty_enum() {
        let out = expand_str("enum EmptyErr {}").expect("empty enum should expand");
        assert!(out.contains("const CODES : & 'static [& 'static str] = & [] ;"));
    }

    #[test]
    fn expands_generic_enum() {
        let out = expand_str(
            r#"
            enum WrappedErr<T> {
                #[horsies(code = "INNER")]
                Inner(T),
            }
            "#,
        )
        .expect("generic enum should expand");
        assert!(out.contains("impl < T > :: horsies :: HorsiesError for WrappedErr < T >"));
    }

    #[test]
    fn refuses_struct_input() {
        let err = expand_str("struct NotAnEnum { a: i32 }").expect_err("struct must be refused");
        assert!(err.to_string().contains("only for an enum"));
    }

    #[test]
    fn refuses_missing_code_attribute() {
        let err = expand_str("enum MissingCode { A }").expect_err("missing attr must be refused");
        assert!(err
            .to_string()
            .contains("missing #[horsies(code = \"CODE\")]"));
    }

    #[test]
    fn refuses_unknown_meta_key() {
        let err = expand_str(
            r#"
            enum BadKey {
                #[horsies(name = "FOO")]
                Foo,
            }
            "#,
        )
        .expect_err("unknown meta key must be refused");
        assert!(err.to_string().contains("expected `code = \"CODE\"`"));
    }

    #[test]
    fn refuses_duplicate_code_across_variants() {
        let err = expand_str(
            r#"
            enum DupErr {
                #[horsies(code = "SAME")]
                A,
                #[horsies(code = "SAME")]
                B,
            }
            "#,
        )
        .expect_err("duplicate code must be refused");
        assert!(err.to_string().contains("named twice"));
    }

    #[test]
    fn refuses_lowercase_code() {
        let err = expand_str(
            r#"
            enum Lower {
                #[horsies(code = "lower_case")]
                A,
            }
            "#,
        )
        .expect_err("lowercase code must be refused");
        assert!(err.to_string().contains("A-Z"));
    }

    #[test]
    fn refuses_digit_first_and_empty_and_hyphen_codes() {
        assert!(!is_valid_code(""));
        assert!(!is_valid_code("1ABC"));
        assert!(!is_valid_code("_ABC"));
        assert!(!is_valid_code("FOO-BAR"));
        assert!(!is_valid_code("FOO.BAR"));
        assert!(is_valid_code("A"));
        assert!(is_valid_code("E_123_XYZ"));
    }

    #[test]
    fn enforces_64_byte_code_limit() {
        let max_valid = "A".repeat(64);
        let too_long = "A".repeat(65);
        assert!(is_valid_code(&max_valid));
        assert!(!is_valid_code(&too_long));
    }
}
