//! The expansion of `#[horsies::graph_workflow_builder]`: the function as
//! written, and a module of the same name with `Input`, `fields`,
//! `registration`, `register`, `builder`, `build`, `start`, `node` and
//! `handle`.
//!
//! The module holds no state. Each helper that takes an app finds the
//! builder in that app by its name, with the builder's input and output
//! types; `node()` names the builder, and the start and the check of an app
//! find it in that app. So two apps of one process share no registration.
//!
//! Every path in the expansion starts at `::horsies`, so the user's crate
//! needs no other dependency for it.

use proc_macro2::TokenStream;
use quote::{quote, ToTokens};
use syn::ext::IdentExt;
use syn::spanned::Spanned;
use syn::{FnArg, GenericArgument, ItemFn, LitStr, Pat, PathArguments, ReturnType, Type};

/// The type name of the first parameter of a builder function.
const SPEC_BUILDER_TYPE: &str = "GraphWorkflowSpecBuilder";

/// The type name of the success type of a builder function's result.
const SPEC_TYPE: &str = "GraphWorkflowSpec";

/// One input parameter of the builder: a field of the generated `Input`.
struct InputParam {
    ident: syn::Ident,
    ty: Type,
}

/// The input of the builder: the parameters after the spec builder.
enum BuilderInput {
    /// No parameter after the spec builder: the input is `()`.
    Unit,
    /// One or more parameters: a generated `Input` struct with one field per
    /// parameter, keyed by the parameter's name.
    Fields(Vec<InputParam>),
}

/// Expand the builder attribute with the builder name `name` on `func`.
///
/// Errors: a function that is `async`, generic or a method; a first
/// parameter that is not a `GraphWorkflowSpecBuilder` taken by value; an
/// input parameter without a plain name; a return type that is not
/// `Result<GraphWorkflowSpec<T>, _>`; an empty builder name.
pub fn generate_graph_builder(name: LitStr, func: ItemFn) -> syn::Result<TokenStream> {
    if name.value().trim().is_empty() {
        return Err(syn::Error::new(
            name.span(),
            "a graph workflow builder needs a name that is not empty",
        ));
    }
    let input = builder_input(&func)?;
    let output = spec_output_type(&func)?;
    let module = builder_module(&name, &func, &input, &output);
    Ok(quote! {
        #func
        #module
    })
}

/// The module of the builder.
fn builder_module(
    name: &LitStr,
    func: &ItemFn,
    input: &BuilderInput,
    output: &Type,
) -> TokenStream {
    let fn_name = &func.sig.ident;
    let vis = &func.vis;
    let input_type = match input {
        BuilderInput::Unit => quote! { () },
        BuilderInput::Fields(_) => quote! { Input },
    };
    // The app parameter resolves at the definition site of the expansion,
    // so an input parameter named `app` binds apart from it.
    let app = syn::Ident::new("app", proc_macro2::Span::mixed_site());
    let input_items = input_struct(input);
    let fields_items = fields_module(input);
    let params = input_params(input);
    let build_input = build_input(input);
    let call = build_call(fn_name, input);
    let builder_type = quote! { ::horsies::GraphWorkflowBuilder<#input_type, #output> };
    quote! {
        /// The registration, the start and the child graph node of the
        /// graph workflow builder.
        #[doc(hidden)]
        // A private builder gets a private module, whose unused helpers are
        // no defect of the user's code.
        #[allow(non_camel_case_types, dead_code)]
        #vis mod #fn_name {
            use super::*;

            #input_items

            #fields_items

            /// The builder name: the identity of the graph.
            pub const NAME: &str = #name;

            /// The builder with no check case, to register with
            /// `register(&mut app)`; add check cases with
            /// `add_check_case`.
            pub fn registration(
            ) -> ::horsies::GraphWorkflowBuilderRegistration<#input_type, #output> {
                ::horsies::GraphWorkflowBuilderRegistration::new(
                    NAME,
                    |spec_builder: ::horsies::GraphWorkflowSpecBuilder, input: #input_type| {
                        #call
                    },
                )
            }

            /// Register the builder on `app` with no check case and return
            /// it. For a builder with input, `app.check()` then reports
            /// `HRS-027`: register it with `registration()` and a check case.
            ///
            /// Errors: the refusals of
            /// `GraphWorkflowBuilderRegistration::register`.
            pub fn register(
                #app: &mut ::horsies::Horsies,
            ) -> ::std::result::Result<#builder_type, ::horsies::HorsiesError> {
                registration().register(#app)
            }

            /// The builder in the app of `runtime`.
            ///
            /// Errors: `GraphWorkflowBuilderNotFound` when that app does not
            /// register the builder with these types.
            pub fn builder(
                runtime: &::horsies::TaskRuntime,
            ) -> ::std::result::Result<#builder_type, ::horsies::GraphWorkflowBuilderNotFound> {
                runtime.graph_workflow_builder::<#input_type, #output>(NAME)
            }

            /// The spec of the builder with these inputs, built on `app`. No
            /// start, no I/O.
            ///
            /// Errors: the refusals of the build; a refusal when `app` does
            /// not register the builder.
            pub fn build(
                #app: &::horsies::Horsies,
                #params
            ) -> ::std::result::Result<::horsies::GraphWorkflowSpec<#output>, ::horsies::HorsiesError> {
                let input: #input_type = #build_input;
                ::horsies::__private::graph_builder_for_build::<#input_type, #output>(#app, NAME)?
                    .build(input)
            }

            /// Build the spec with these inputs and start it through `app`,
            /// with a new run id.
            ///
            /// Errors: the start errors; `VALIDATION_FAILED` when `app` does
            /// not register the builder, and nothing is written.
            pub async fn start(
                #app: &::horsies::Horsies,
                #params
            ) -> ::std::result::Result<
                ::horsies::GraphWorkflowHandle<#output>,
                ::horsies::RunStartError,
            > {
                let input: #input_type = #build_input;
                ::horsies::__private::graph_builder_for_start::<#input_type, #output>(#app, NAME)?
                    .start(input)
                    .await
            }

            /// A child graph node of the builder, for
            /// `GraphWorkflowSpecBuilder::graph_workflow`. The start and the
            /// check of an app find the builder in that app.
            pub fn node() -> ::horsies::GraphWorkflowNode<#input_type, #output> {
                ::horsies::__private::graph_workflow_node::<#input_type, #output>(NAME)
            }

            /// The handle of the run `run_id` on `app`. No I/O.
            pub fn handle(
                #app: &::horsies::Horsies,
                run_id: ::horsies::__private::Uuid,
            ) -> ::horsies::GraphWorkflowHandle<#output> {
                ::horsies::__private::graph_workflow_handle::<#output>(#app, run_id)
            }
        }
    }
}

/// The call of the user's function from the registration's closure, with
/// the fields of the input as its arguments.
fn build_call(fn_name: &syn::Ident, input: &BuilderInput) -> TokenStream {
    match input {
        BuilderInput::Unit => quote! {
            let () = input;
            super::#fn_name(spec_builder)
        },
        BuilderInput::Fields(params) => {
            let names: Vec<&syn::Ident> = params.iter().map(|param| &param.ident).collect();
            quote! {
                let Input { #(#names),* } = input;
                super::#fn_name(spec_builder, #(#names),*)
            }
        }
    }
}

/// The generated `Input` struct of a builder with input parameters.
fn input_struct(input: &BuilderInput) -> TokenStream {
    let BuilderInput::Fields(params) = input else {
        return quote! {};
    };
    let fields = params.iter().map(|param| {
        let ident = &param.ident;
        let ty = &param.ty;
        quote! { pub #ident: #ty, }
    });
    quote! {
        /// The input of the builder: one field per parameter after the spec
        /// builder.
        #[derive(
            ::horsies::__private::serde::Serialize,
            ::horsies::__private::serde::Deserialize,
        )]
        #[serde(crate = "::horsies::__private::serde", deny_unknown_fields)]
        pub struct Input {
            #(#fields)*
        }
    }
}

/// `fields::<name>()`: the field token of each input parameter, for the
/// child graph nodes of the builder. The key is the name that serde reads:
/// a raw identifier without its `r#`.
fn fields_module(input: &BuilderInput) -> TokenStream {
    let BuilderInput::Fields(params) = input else {
        return quote! {};
    };
    let tokens = params.iter().map(|param| {
        let ident = &param.ident;
        let ty = &param.ty;
        let key = ident.unraw().to_string();
        quote! {
            pub fn #ident() -> ::horsies::InputField<Input, #ty> {
                ::horsies::__private::input_field(#key)
            }
        }
    });
    quote! {
        /// The field tokens of the builder's input, for child graph nodes.
        pub mod fields {
            use super::*;
            #(#tokens)*
        }
    }
}

/// The input parameters of `build` and `start`.
fn input_params(input: &BuilderInput) -> TokenStream {
    let BuilderInput::Fields(params) = input else {
        return quote! {};
    };
    let params = params.iter().map(|param| {
        let ident = &param.ident;
        let ty = &param.ty;
        quote! { #ident: #ty }
    });
    quote! { #(#params),* }
}

/// The input value from the parameters of `build` and `start`.
fn build_input(input: &BuilderInput) -> TokenStream {
    match input {
        BuilderInput::Unit => quote! { () },
        BuilderInput::Fields(params) => {
            let names = params.iter().map(|param| &param.ident);
            quote! { Input { #(#names),* } }
        }
    }
}

/// The input of `func`, after the checks of its signature: a plain `fn`, no
/// generics, a first parameter of type `GraphWorkflowSpecBuilder` by value,
/// and a plain name for each later parameter.
fn builder_input(func: &ItemFn) -> syn::Result<BuilderInput> {
    let signature = &func.sig;
    if let Some(asyncness) = &signature.asyncness {
        return Err(syn::Error::new(
            asyncness.span(),
            "a graph workflow builder is a `fn`, not an `async fn`: the build only adds nodes",
        ));
    }
    if !signature.generics.params.is_empty() || signature.generics.where_clause.is_some() {
        return Err(syn::Error::new(
            signature.generics.span(),
            "a graph workflow builder takes no generic parameters",
        ));
    }
    let mut inputs = signature.inputs.iter();
    let Some(first) = inputs.next() else {
        return Err(syn::Error::new(
            signature.ident.span(),
            "a graph workflow builder takes `g: GraphWorkflowSpecBuilder` as its first parameter",
        ));
    };
    check_spec_builder_param(first)?;
    let params = inputs
        .map(input_param)
        .collect::<syn::Result<Vec<InputParam>>>()?;
    Ok(match params.is_empty() {
        true => BuilderInput::Unit,
        false => BuilderInput::Fields(params),
    })
}

/// Refuse a first parameter that is not a `GraphWorkflowSpecBuilder` taken
/// by value.
fn check_spec_builder_param(param: &FnArg) -> syn::Result<()> {
    let refusal = |span: proc_macro2::Span| {
        syn::Error::new(
            span,
            "the first parameter of a graph workflow builder is `g: GraphWorkflowSpecBuilder`, \
             taken by value",
        )
    };
    match param {
        FnArg::Receiver(receiver) => Err(refusal(receiver.span())),
        FnArg::Typed(typed) => match last_segment_name(&typed.ty).as_deref() {
            Some(SPEC_BUILDER_TYPE) => Ok(()),
            Some(_) | None => Err(refusal(typed.ty.span())),
        },
    }
}

/// One input parameter, with a plain name.
fn input_param(param: &FnArg) -> syn::Result<InputParam> {
    match param {
        FnArg::Receiver(receiver) => Err(syn::Error::new(
            receiver.span(),
            "a graph workflow builder is a free function, not a method",
        )),
        FnArg::Typed(typed) => match &*typed.pat {
            Pat::Ident(pat) if pat.by_ref.is_none() && pat.subpat.is_none() => Ok(InputParam {
                ident: pat.ident.clone(),
                ty: (*typed.ty).clone(),
            }),
            other => Err(syn::Error::new(
                other.span(),
                "an input parameter of a graph workflow builder needs a plain name: the name is \
                 the key of its input member",
            )),
        },
    }
}

/// The output type `T` of a function that returns
/// `Result<GraphWorkflowSpec<T>, _>`.
fn spec_output_type(func: &ItemFn) -> syn::Result<Type> {
    let refusal = |span: proc_macro2::Span| {
        syn::Error::new(
            span,
            "a graph workflow builder returns `Result<GraphWorkflowSpec<T>, HorsiesError>`",
        )
    };
    let ReturnType::Type(_, returned) = &func.sig.output else {
        return Err(refusal(func.sig.ident.span()));
    };
    let success = first_generic_of(returned, "Result").ok_or_else(|| refusal(returned.span()))?;
    first_generic_of(success, SPEC_TYPE)
        .cloned()
        .ok_or_else(|| refusal(success.span()))
}

/// The first generic type argument of `ty` when the last segment of its
/// path is `name`.
fn first_generic_of<'a>(ty: &'a Type, name: &str) -> Option<&'a Type> {
    let Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    if segment.ident != name {
        return None;
    }
    let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
        return None;
    };
    arguments.args.iter().find_map(|argument| match argument {
        GenericArgument::Type(ty) => Some(ty),
        _ => None,
    })
}

/// The name of the last path segment of `ty`, or `None` for a type that is
/// not a path (a reference, for one).
fn last_segment_name(ty: &Type) -> Option<String> {
    match ty {
        Type::Path(path) => path
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_token_stream().to_string()),
        _ => None,
    }
}
