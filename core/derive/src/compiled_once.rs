//! The attribute `#[compiled_once]`: an async function whose body is compiled in its own crate only.

use proc_macro2::{Span, TokenStream, TokenTree};
use quote::{format_ident, quote};
use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::visit::Visit;
use syn::visit_mut::VisitMut;
use syn::{
    Attribute, Error, FnArg, GenericParam, ImplItemFn, Lifetime, LifetimeParam, Pat, ReturnType,
    Signature, Token, Type,
};

/// The function that `item` declares, in its new form with its body beside it.
///
/// `attribute` names the lifetimes of the `impl` block that the future holds: a method does not
/// see them.
///
/// Errors, each at its place: an argument of the attribute that is no lifetime; a function that is
/// not `async`; a type or const parameter, or an argument with `impl` (a generic function is
/// compiled in the crate that calls it, so the attribute could not hold its promise); a borrowed
/// answer whose lifetime needs a name.
pub(crate) fn compiled_once(attribute: TokenStream, item: ImplItemFn) -> syn::Result<TokenStream> {
    let of_the_block = Punctuated::<Lifetime, Token![,]>::parse_terminated.parse2(attribute)?;
    check(&item.sig)?;
    let mut outer = item.sig.clone();
    let mut lifetimes = name_the_lifetimes(&mut outer)?;
    lifetimes.extend(of_the_block);
    let answer = match &outer.output {
        ReturnType::Default => quote!(()),
        ReturnType::Type(_, answer) => quote!(#answer),
    };
    let model = quote!(::perennial_core_model::compiled_once::CompiledOnce);
    outer.asyncness = None;
    // `Send` is stated, so a crate above does not look into the body to prove it. Without it the
    // proof goes through every layer, and the crate of a user can reach its recursion limit.
    outer.output = syn::parse2(quote! {
        -> #model<impl ::std::future::Future<Output = #answer> + ::std::marker::Send + use<#(#lifetimes),*>>
    })?;
    let names: Vec<TokenStream> = outer
        .inputs
        .iter_mut()
        .enumerate()
        .map(|(place, input)| name_of(input, place))
        .collect();

    let (docs, others): (Vec<_>, Vec<_>) = item
        .attrs
        .iter()
        .partition(|attribute| attribute.path().is_ident("doc"));
    let both: Vec<_> = others
        .iter()
        .filter(|attribute| attribute.path().is_ident("cfg"))
        .collect();
    let many_arguments = others
        .iter()
        .any(|attribute| excepts_many_arguments(attribute))
        .then(|| {
            quote! {
                #[expect(clippy::too_many_arguments, reason = "the body beside it has the reason")]
            }
        });
    let (visibility, block) = (&item.vis, &item.block);
    let mut inner = item.sig.clone();
    inner.ident = format_ident!("{}_in_place", item.sig.ident);
    let inner_name = &inner.ident;
    let outer_head =
        quote! { #(#docs)* #(#both)* #many_arguments #[inline(never)] #visibility #outer };
    let inner_item = quote! { #(#others)* #inner #block };
    // A function of a module holds its body inside, so that it adds no second name there. A function
    // of a type needs its body beside it: an inner function does not know `Self`.
    Ok(match names_self(&item) {
        true => quote! {
            #outer_head { #model::new(Self::#inner_name(#(#names),*)) }
            #inner_item
        },
        false => quote! {
            #outer_head { #inner_item #model::new(#inner_name(#(#names),*)) }
        },
    })
}

fn check(signature: &Signature) -> syn::Result<()> {
    if signature.asyncness.is_none() {
        return Err(Error::new(
            signature.fn_token.span(),
            "compiled_once stands on an async fn",
        ));
    }
    for parameter in &signature.generics.params {
        match parameter {
            GenericParam::Lifetime(_) => {}
            GenericParam::Type(_) | GenericParam::Const(_) => {
                return Err(Error::new(parameter.span(), GENERIC));
            }
        }
    }
    let mut finds = FindsImpl(None);
    for input in &signature.inputs {
        finds.visit_fn_arg(input);
    }
    match finds.0 {
        Some(place) => Err(Error::new(place, GENERIC)),
        None => Ok(()),
    }
}

const GENERIC: &str = "compiled_once cannot stand on a generic function: the crate that calls it \
                       compiles it. Put it on the function that chooses the type";

/// The place of the first `impl Trait` in an argument.
struct FindsImpl(Option<Span>);

impl<'ast> Visit<'ast> for FindsImpl {
    fn visit_type_impl_trait(&mut self, found: &'ast syn::TypeImplTrait) {
        self.0 = self.0.or(Some(found.span()));
    }
}

/// Whether `attribute` is the exception of a function for its number of arguments. The entry has the
/// same arguments as the body, so it needs the same exception. Every other one is for the body.
fn excepts_many_arguments(attribute: &Attribute) -> bool {
    let lints = attribute.path().is_ident("expect") || attribute.path().is_ident("allow");
    lints
        && attribute
            .meta
            .require_list()
            .is_ok_and(|list| holds(list.tokens.clone(), &["too_many_arguments"]))
}

/// Whether `item` has a receiver or names the type of its `impl` block.
fn names_self(item: &ImplItemFn) -> bool {
    struct FindsSelf(bool);
    impl<'ast> Visit<'ast> for FindsSelf {
        fn visit_ident(&mut self, word: &'ast syn::Ident) {
            self.0 |= word == "Self" || word == "self";
        }
        // A macro call is tokens: `matches!(kind, Self::Open)`.
        fn visit_macro(&mut self, call: &'ast syn::Macro) {
            self.0 |= holds(call.tokens.clone(), &["Self", "self"]);
        }
    }
    let mut finds = FindsSelf(false);
    finds.visit_signature(&item.sig);
    finds.visit_block(&item.block);
    finds.0
}

/// Whether `tokens` hold one of `words`, at any depth.
fn holds(tokens: TokenStream, words: &[&str]) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(found) => words.iter().any(|word| found == word),
        TokenTree::Group(group) => holds(group.stream(), words),
        TokenTree::Punct(_) | TokenTree::Literal(_) => false,
    })
}

/// The name under which the entry passes the argument `input`, the one at `place`, to the body. The
/// entry takes it under that name only: a `mut` and a pattern belong to the body.
fn name_of(input: &mut FnArg, place: usize) -> TokenStream {
    match input {
        FnArg::Receiver(receiver) => {
            if receiver.reference.is_none() {
                receiver.mutability = None;
            }
            let word = receiver.self_token;
            quote!(#word)
        }
        FnArg::Typed(typed) => {
            let name = match typed.pat.as_ref() {
                Pat::Ident(plain) if plain.by_ref.is_none() && plain.subpat.is_none() => {
                    plain.ident.clone()
                }
                _ => format_ident!("argument{place}"),
            };
            *typed.pat = syn::parse_quote!(#name);
            quote!(#name)
        }
    }
}

/// Gives each lifetime of `signature` that has no name one, and gives back all names: the answer
/// states each lifetime that the future holds.
fn name_the_lifetimes(signature: &mut Signature) -> syn::Result<Vec<Lifetime>> {
    let mut names = NamesLifetimes { made: Vec::new() };
    let mut of_receiver = None;
    for input in &mut signature.inputs {
        let before = names.made.len();
        match input {
            FnArg::Receiver(receiver) => {
                if let Some((_, lifetime)) = &mut receiver.reference {
                    match lifetime {
                        Some(lifetime) if lifetime.ident != "_" => {
                            of_receiver = Some(lifetime.clone());
                        }
                        Some(_) | None => *lifetime = Some(names.next()),
                    }
                    // `&'a self` keeps its short form; its type would name `Self` a second time.
                    *receiver.ty = {
                        let (lifetime, mutability) = (lifetime.clone(), receiver.mutability);
                        syn::parse_quote!(&#lifetime #mutability Self)
                    };
                } else {
                    names.visit_type_mut(&mut receiver.ty);
                }
                of_receiver = of_receiver.or_else(|| names.made.get(before).cloned());
            }
            FnArg::Typed(typed) => names.visit_type_mut(&mut typed.ty),
        }
    }
    let mut all: Vec<Lifetime> = signature
        .generics
        .lifetimes()
        .map(|parameter| parameter.lifetime.clone())
        .collect();
    let of_answer = match (&of_receiver, names.made.as_slice(), all.as_slice()) {
        (Some(receiver), _, _) => Some(receiver.clone()),
        (None, [one], []) | (None, [], [one]) => Some(one.clone()),
        (None, _, _) => None,
    };
    if let ReturnType::Type(_, answer) = &mut signature.output {
        GivesLifetimes {
            lifetime: of_answer,
            fault: None,
        }
        .fill(answer)?;
    }
    for made in &names.made {
        signature
            .generics
            .params
            .push(GenericParam::Lifetime(LifetimeParam::new(made.clone())));
    }
    all.extend(names.made);
    Ok(all)
}

/// Gives a new name to each lifetime that has none.
struct NamesLifetimes {
    made: Vec<Lifetime>,
}

impl NamesLifetimes {
    fn next(&mut self) -> Lifetime {
        let made = Lifetime::new(&format!("'held{}", self.made.len()), Span::call_site());
        self.made.push(made.clone());
        made
    }
}

impl VisitMut for NamesLifetimes {
    fn visit_type_reference_mut(&mut self, reference: &mut syn::TypeReference) {
        if reference.lifetime.is_none() {
            reference.lifetime = Some(self.next());
        }
        syn::visit_mut::visit_type_reference_mut(self, reference);
    }

    fn visit_lifetime_mut(&mut self, lifetime: &mut Lifetime) {
        if lifetime.ident == "_" {
            *lifetime = self.next();
        }
    }

    // The lifetimes of `fn(&T)` and `Fn(&T)` are their own.
    fn visit_type_bare_fn_mut(&mut self, _own: &mut syn::TypeBareFn) {}
    fn visit_parenthesized_generic_arguments_mut(
        &mut self,
        _own: &mut syn::ParenthesizedGenericArguments,
    ) {
    }
}

/// Writes `lifetime` where a borrow of the answer has no name.
struct GivesLifetimes {
    lifetime: Option<Lifetime>,
    fault: Option<Span>,
}

impl GivesLifetimes {
    fn fill(mut self, answer: &mut Type) -> syn::Result<()> {
        self.visit_type_mut(answer);
        match self.fault {
            Some(place) => Err(Error::new(
                place,
                "compiled_once cannot tell which argument the answer borrows: name the lifetime",
            )),
            None => Ok(()),
        }
    }

    fn given(&mut self, place: Span) -> Option<Lifetime> {
        if self.lifetime.is_none() {
            self.fault = self.fault.or(Some(place));
        }
        self.lifetime.clone()
    }
}

impl VisitMut for GivesLifetimes {
    fn visit_type_reference_mut(&mut self, reference: &mut syn::TypeReference) {
        if reference.lifetime.is_none() {
            reference.lifetime = self.given(reference.and_token.span());
        }
        syn::visit_mut::visit_type_reference_mut(self, reference);
    }

    fn visit_lifetime_mut(&mut self, lifetime: &mut Lifetime) {
        if lifetime.ident == "_" {
            if let Some(given) = self.given(lifetime.span()) {
                *lifetime = given;
            }
        }
    }

    fn visit_type_bare_fn_mut(&mut self, _own: &mut syn::TypeBareFn) {}
    fn visit_parenthesized_generic_arguments_mut(
        &mut self,
        _own: &mut syn::ParenthesizedGenericArguments,
    ) {
    }
}

#[cfg(test)]
mod tests {
    use quote::ToTokens;

    use super::*;

    fn expand(source: &str) -> Result<String, String> {
        expand_with(TokenStream::new(), source)
    }

    fn expand_with(attribute: TokenStream, source: &str) -> Result<String, String> {
        let item: ImplItemFn = syn::parse_str(source).expect("the function parses");
        compiled_once(attribute, item)
            .map(|tokens| tokens.to_token_stream().to_string())
            .map_err(|error| error.to_string())
    }

    /// `text` with no space: `> >` and `>>` are the same code, and a token stream prints either.
    fn code_of(text: &str) -> String {
        text.split_whitespace().collect()
    }

    #[test]
    fn a_function_names_each_lifetime_that_its_future_holds() {
        let tokens = expand("pub async fn read(tx: &mut Tx<'_>, id: u32) -> Row { row(tx, id) }")
            .expect("it expands");
        let wanted = quote! {
            #[inline(never)]
            pub fn read<'held0, 'held1>(tx: &'held0 mut Tx<'held1>, id: u32)
                -> ::perennial_core_model::compiled_once::CompiledOnce<
                    impl ::std::future::Future<Output = Row> + ::std::marker::Send + use<'held0, 'held1>> {
                async fn read_in_place(tx: &mut Tx<'_>, id: u32) -> Row { row(tx, id) }
                ::perennial_core_model::compiled_once::CompiledOnce::new(read_in_place(tx, id))
            }
        };
        assert_eq!(code_of(&tokens), code_of(&wanted.to_string()));
    }

    #[test]
    fn a_method_has_its_body_beside_it_and_an_answer_that_borrows_from_self() {
        let tokens =
            expand("async fn first(&self, mut at: usize) -> &str { at += 1; self.word(at) }")
                .expect("it expands");
        let wanted = quote! {
            #[inline(never)]
            fn first<'held0>(&'held0 self, at: usize)
                -> ::perennial_core_model::compiled_once::CompiledOnce<
                    impl ::std::future::Future<Output = &'held0 str> + ::std::marker::Send + use<'held0>> {
                ::perennial_core_model::compiled_once::CompiledOnce::new(
                    Self::first_in_place(self, at))
            }
            async fn first_in_place(&self, mut at: usize) -> &str { at += 1; self.word(at) }
        };
        assert_eq!(code_of(&tokens), code_of(&wanted.to_string()));
    }

    #[test]
    fn a_pattern_belongs_to_the_body_and_the_entry_has_a_name() {
        let tokens = expand("async fn of(id: u32, (a, b): (u32, u32)) { sum(id, a, b) }")
            .expect("it expands");
        let wanted = quote! {
            #[inline(never)]
            fn of(id: u32, argument1: (u32, u32))
                -> ::perennial_core_model::compiled_once::CompiledOnce<
                    impl ::std::future::Future<Output = ()> + ::std::marker::Send + use<>> {
                async fn of_in_place(id: u32, (a, b): (u32, u32)) { sum(id, a, b) }
                ::perennial_core_model::compiled_once::CompiledOnce::new(of_in_place(id, argument1))
            }
        };
        assert_eq!(code_of(&tokens), code_of(&wanted.to_string()));
    }

    #[test]
    fn a_function_that_names_its_type_has_its_body_beside_it() {
        for source in [
            "async fn read(id: u32) -> Self { row(id) }",
            "async fn read(id: u32) -> u32 { Self::of(id) }",
            "async fn read(id: u32) -> bool { matches!(kind(id), Self::Open) }",
        ] {
            let tokens = expand(source).expect("it expands");
            assert!(tokens.contains("Self :: read_in_place (id)"), "{tokens}");
        }
    }

    #[test]
    fn the_entry_takes_the_exception_for_many_arguments_and_no_other() {
        let of = |lint: &str| {
            let source = format!("#[expect({lint}, reason = \"r\")] async fn of(id: u32) {{}}");
            let tokens = expand(&source).expect("it expands");
            tokens.matches("expect").count()
        };
        assert_eq!(of("clippy::too_many_arguments"), 2);
        assert_eq!(of("clippy::too_many_lines"), 1);
    }

    #[test]
    fn a_lifetime_of_the_impl_block_is_named_in_the_attribute() {
        let tokens = expand_with(quote!('conn), "async fn commit(self) {}").expect("it expands");
        assert!(tokens.contains(&quote!(use<'conn>).to_string()), "{tokens}");
        let refused = expand_with(quote!(conn), "async fn commit(self) {}");
        assert!(refused.is_err(), "{refused:?}");
    }

    #[test]
    fn a_wrong_use_fails_the_compile_with_its_reason() {
        for (source, reason) in [
            ("fn plain() {}", "async fn"),
            ("async fn of<T>(value: T) {}", "generic function"),
            (
                "async fn of<const N: usize>(value: [u8; N]) {}",
                "generic function",
            ),
            ("async fn of(value: &impl Read) {}", "generic function"),
            (
                "async fn of(a: &str, b: &str) -> &str { a }",
                "name the lifetime",
            ),
        ] {
            let refused = expand(source).expect_err(source);
            assert!(refused.contains(reason), "{source}: {refused}");
        }
    }
}
