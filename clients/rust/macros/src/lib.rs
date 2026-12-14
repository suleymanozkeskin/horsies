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
        return Err(syn::Error::new_spanned(&input.ident, "HorsiesError is derived only for an enum"));
    };
    let mut coded: Vec<CodedVariant> = Vec::with_capacity(data.variants.len());
    for variant in &data.variants {
        let code = code_of(variant)?;
        if coded.iter().any(|seen| seen.code.value() == code.value()) {
            return Err(syn::Error::new_spanned(&code, "this error code is named twice"));
        }
        coded.push(CodedVariant { variant: variant.ident.clone(), fields: variant.fields.clone(), code });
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
            fn encode_error(&self) -> ::core::result::Result<::std::string::String, ::std::string::String> {
                ::horsies::__private::encode_error(self)
            }
            fn decode_error(text: &str) -> ::core::result::Result<Self, ::std::string::String> {
                ::horsies::__private::decode_error(text)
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
    for attribute in variant.attrs.iter().filter(|a| a.path().is_ident("horsies")) {
        attribute.parse_nested_meta(|meta| {
            if meta.path.is_ident("code") {
                found = Some(meta.value()?.parse::<LitStr>()?);
                Ok(())
            } else {
                Err(meta.error("expected `code = \"CODE\"`"))
            }
        })?;
    }
    let code = found.ok_or_else(|| syn::Error::new_spanned(&variant.ident, "missing #[horsies(code = \"CODE\")]"))?;
    if is_valid_code(&code.value()) {
        Ok(code)
    } else {
        Err(syn::Error::new_spanned(&code, "an error code is A-Z first, then A-Z, 0-9 or _, 1 to 64 bytes"))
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
