//! `#[derive(CodeCatalog)]`: the static data of a closed code enum, read by
//! the code generators.
//!
//! The enum is the one source: its unit variants are the members, their
//! `///` comments are the member docs, and the enum's `///` comment is the
//! class doc. The member name of a variant is its name in
//! SCREAMING_SNAKE_CASE (serde's `rename_all = "SCREAMING_SNAKE_CASE"` rule),
//! unless the variant sets `#[code_catalog(name = "...")]` (for a variant
//! whose word split is not the member name: `TypeScript` is `TYPESCRIPT`, not
//! `TYPE_SCRIPT`). Its wire value is the member name, unless the variant sets
//! `#[code_catalog(value = "...")]`.
//!
//! Container attribute: `#[code_catalog(module = "...", values = "...")]`,
//! with `values` one of `equal_text` (a member's value equals its text) and
//! `opaque` (a member's value is not its text), and an optional
//! `class = "..."` when the type name differs from the enum name.
//!
//! A lifecycle status names its terminal members: each terminal variant
//! sets `#[code_catalog(terminal)]`, and the enum sets
//! `terminal_states = "..."`, the name of the constant of those members. One
//! without the other is refused. The constant holds the member names of the
//! terminal variants.
//!
//! A member that only a blocking call form gives (a sync call of the Python
//! client, a blocking call of the Rust client) sets
//! `#[code_catalog(blocking_form_only)]`; its `forms` is
//! `CallForms::BlockingFormOnly`. Every other member is `CallForms::AnyForm`.
//! The key marks a variant; on the enum it is refused.
//!
//! A member of a catalog with entries sets `#[code_catalog(remedy = "...")]`,
//! the suggested fix of the problem. The enum sets
//! `#[code_catalog(remedies = "required")]`: the derive refuses a member
//! without a remedy and gives the enum `remedy(self) -> &'static str`. A
//! remedy on a variant of an enum without `remedies = "required"` is refused.

use proc_macro2::TokenStream;
use quote::quote;
use syn::meta::ParseNestedMeta;
use syn::{Attribute, Data, DataEnum, DeriveInput, Expr, ExprLit, Fields, Lit, LitStr, Meta};

/// The `values` key of the container: what a member's value is.
enum EnumValuesKey {
    /// `values = "equal_text"`.
    EqualText,
    /// `values = "opaque"`.
    Opaque,
}

/// The container settings of one catalog.
struct ContainerSettings {
    module: String,
    class: Option<String>,
    values: EnumValuesKey,
    terminal_states: TerminalConstant,
    remedies: Remedies,
}

/// Whether the members of a catalog carry remedy texts.
#[derive(Clone, Copy)]
enum Remedies {
    Absent,
    Required,
}

/// The `terminal_states` key of the container.
enum TerminalConstant {
    NotNamed,
    Named(String),
}

/// Whether a variant is a terminal state of its lifecycle.
#[derive(Clone, Copy)]
enum MemberRole {
    Terminal,
    NotTerminal,
}

/// The call forms that give a member's code.
#[derive(Clone, Copy)]
enum MemberForms {
    AnyForm,
    BlockingFormOnly,
}

/// The member name of a variant.
enum MemberName {
    /// The variant name in SCREAMING_SNAKE_CASE.
    FromVariant,
    /// `name = "..."`.
    Explicit(String),
}

/// The settings of one variant.
struct VariantSettings {
    name: MemberName,
    value: Option<String>,
    role: MemberRole,
    forms: MemberForms,
    remedy: Option<String>,
}

pub fn derive_code_catalog(input: DeriveInput) -> syn::Result<TokenStream> {
    let ident = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &input.generics,
            "CodeCatalog can only be derived for an enum without generic parameters",
        ));
    }
    let Data::Enum(data) = &input.data else {
        return Err(syn::Error::new_spanned(
            ident,
            "CodeCatalog can only be derived for an enum of unit variants",
        ));
    };
    let settings = container_settings(&input.attrs, ident)?;
    let class = settings.class.unwrap_or_else(|| ident.to_string());
    let module = settings.module;
    let enum_values = match settings.values {
        EnumValuesKey::EqualText => quote!(::perennial_core_model::catalog::EnumValues::EqualText),
        EnumValuesKey::Opaque => quote!(::perennial_core_model::catalog::EnumValues::Opaque),
    };
    let enum_doc = doc_text(&input.attrs);

    let Members {
        variants,
        names,
        values,
        docs,
        forms,
        remedies,
        terminal_names,
    } = read_members(data, settings.remedies)?;
    let terminal_states = terminal_states(settings.terminal_states, &terminal_names, ident)?;

    let remedy_impl = match settings.remedies {
        Remedies::Absent => TokenStream::new(),
        Remedies::Required => quote! {
            impl #ident {
                /// The suggested fix of this problem code. Pure.
                pub const fn remedy(self) -> &'static str {
                    match self {
                        #(Self::#variants => #remedies,)*
                    }
                }
            }
        },
    };

    Ok(quote! {
        impl #ident {
            /// The wire text of this member. The same text as
            /// [`CodeEnum::wire_value`](::perennial_core_model::catalog::CodeEnum::wire_value),
            /// callable in a `const` context.
            pub const fn as_text(&self) -> &'static str {
                match self {
                    #(Self::#variants => #values,)*
                }
            }
        }

        #remedy_impl

        impl ::perennial_core_model::catalog::CodeEnum for #ident {
            const CATALOG: ::perennial_core_model::catalog::CodeCatalog =
                ::perennial_core_model::catalog::CodeCatalog {
                    module: #module,
                    type_name: #class,
                    values: #enum_values,
                    doc: #enum_doc,
                    members: &[
                        #(::perennial_core_model::catalog::CatalogMember {
                            name: #names,
                            value: #values,
                            doc: #docs,
                            forms: #forms,
                            remedy: #remedies,
                        },)*
                    ],
                    terminal_states: #terminal_states,
                };

            const VARIANTS: &'static [Self] = &[#(Self::#variants,)*];

            fn wire_value(&self) -> &'static str {
                self.as_text()
            }
        }
    })
}

/// The members of an enum, in declaration order.
struct Members<'a> {
    variants: Vec<&'a syn::Ident>,
    /// The member names.
    names: Vec<String>,
    /// The wire values.
    values: Vec<String>,
    docs: Vec<String>,
    /// The `CallForms` value of each member.
    forms: Vec<TokenStream>,
    /// The remedy text of each member.
    remedies: Vec<String>,
    /// The member names of the `#[code_catalog(terminal)]` variants.
    terminal_names: Vec<String>,
}

fn read_members(data: &DataEnum, remedies: Remedies) -> syn::Result<Members<'_>> {
    let mut members = Members {
        variants: Vec::with_capacity(data.variants.len()),
        names: Vec::with_capacity(data.variants.len()),
        values: Vec::with_capacity(data.variants.len()),
        docs: Vec::with_capacity(data.variants.len()),
        forms: Vec::with_capacity(data.variants.len()),
        remedies: Vec::with_capacity(data.variants.len()),
        terminal_names: Vec::new(),
    };
    for variant in &data.variants {
        if !matches!(variant.fields, Fields::Unit) {
            return Err(syn::Error::new_spanned(
                variant,
                "CodeCatalog members must be unit variants",
            ));
        }
        let variant_settings = variant_settings(&variant.attrs)?;
        let name = match variant_settings.name {
            MemberName::FromVariant => screaming_snake_case(&variant.ident.to_string()),
            MemberName::Explicit(name) => name,
        };
        let value = match variant_settings.value {
            Some(value) => value,
            None => name.clone(),
        };
        let remedy = match (remedies, variant_settings.remedy) {
            (Remedies::Required, Some(remedy)) => remedy,
            (Remedies::Required, None) => {
                return Err(syn::Error::new_spanned(
                    variant,
                    format!(
                        "the variant {} has no #[code_catalog(remedy = \"...\")]",
                        variant.ident
                    ),
                ))
            }
            (Remedies::Absent, Some(_)) => return Err(syn::Error::new_spanned(
                variant,
                "a remedy on a variant needs #[code_catalog(remedies = \"required\")] on the enum",
            )),
            (Remedies::Absent, None) => String::new(),
        };
        match variant_settings.role {
            MemberRole::Terminal => members.terminal_names.push(name.clone()),
            MemberRole::NotTerminal => {}
        }
        members.variants.push(&variant.ident);
        members.names.push(name);
        members.values.push(value);
        members.docs.push(doc_text(&variant.attrs));
        members.remedies.push(remedy);
        members.forms.push(match variant_settings.forms {
            MemberForms::AnyForm => quote!(::perennial_core_model::catalog::CallForms::AnyForm),
            MemberForms::BlockingFormOnly => {
                quote!(::perennial_core_model::catalog::CallForms::BlockingFormOnly)
            }
        });
    }
    Ok(members)
}

/// The `terminal_states` field of the catalog. The constant and the terminal
/// variants come together or not at all.
fn terminal_states(
    constant: TerminalConstant,
    terminal_names: &[String],
    ident: &syn::Ident,
) -> syn::Result<TokenStream> {
    match (constant, terminal_names.is_empty()) {
        (TerminalConstant::NotNamed, true) => {
            Ok(quote!(::perennial_core_model::catalog::TerminalStates::NotALifecycle))
        }
        (TerminalConstant::Named(constant), false) => Ok(quote!(
            ::perennial_core_model::catalog::TerminalStates::Lifecycle {
                constant: #constant,
                members: &[#(#terminal_names,)*],
            }
        )),
        (TerminalConstant::Named(_), true) => Err(syn::Error::new_spanned(
            ident,
            "terminal_states names a constant, but no variant has #[code_catalog(terminal)]",
        )),
        (TerminalConstant::NotNamed, false) => Err(syn::Error::new_spanned(
            ident,
            "a variant has #[code_catalog(terminal)]; the enum needs #[code_catalog(terminal_states = \"...\")]",
        )),
    }
}

fn container_settings(attrs: &[Attribute], ident: &syn::Ident) -> syn::Result<ContainerSettings> {
    let mut module: Option<String> = None;
    let mut class: Option<String> = None;
    let mut enum_values: Option<EnumValuesKey> = None;
    let mut terminal_states = TerminalConstant::NotNamed;
    let mut remedies = Remedies::Absent;
    for attr in attrs
        .iter()
        .filter(|attr| attr.path().is_ident("code_catalog"))
    {
        attr.parse_nested_meta(|meta| {
            let key = meta
                .path
                .get_ident()
                .map(ToString::to_string)
                .unwrap_or_default();
            match key.as_str() {
                "module" => module = Some(text_value(&meta)?.value()),
                "class" => class = Some(text_value(&meta)?.value()),
                "terminal_states" => {
                    terminal_states = TerminalConstant::Named(text_value(&meta)?.value());
                }
                "remedies" => {
                    let value = text_value(&meta)?;
                    remedies = match value.value().as_str() {
                        "required" => Remedies::Required,
                        _ => {
                            return Err(syn::Error::new_spanned(
                                &value,
                                "remedies must be \"required\"",
                            ))
                        }
                    };
                }
                "values" => {
                    let value = text_value(&meta)?;
                    enum_values = Some(match value.value().as_str() {
                        "equal_text" => EnumValuesKey::EqualText,
                        "opaque" => EnumValuesKey::Opaque,
                        _ => {
                            return Err(syn::Error::new_spanned(
                                &value,
                                "values must be \"equal_text\" or \"opaque\"",
                            ))
                        }
                    });
                }
                "name" | "value" | "terminal" | "blocking_form_only" | "remedy" => {
                    return Err(meta.error(format!(
                        "{key} is a code_catalog key of a variant, not of the enum"
                    )))
                }
                _ => {
                    return Err(meta.error(
                        "unknown code_catalog key; the keys are module, class, values, terminal_states and remedies",
                    ))
                }
            }
            Ok(())
        })?;
    }
    match (module, enum_values) {
        (Some(module), Some(values)) => Ok(ContainerSettings {
            module,
            class,
            values,
            terminal_states,
            remedies,
        }),
        (None, _) | (_, None) => Err(syn::Error::new_spanned(
            ident,
            "CodeCatalog needs #[code_catalog(module = \"...\", values = \"...\")]",
        )),
    }
}

/// The text literal after `key =` of a `#[code_catalog(...)]` key.
fn text_value(meta: &ParseNestedMeta<'_>) -> syn::Result<LitStr> {
    meta.value()?.parse()
}

/// The settings of a variant's `#[code_catalog(...)]`: `name = "..."` and
/// `value = "..."`, when set, the `terminal` flag and the
/// `blocking_form_only` flag.
fn variant_settings(attrs: &[Attribute]) -> syn::Result<VariantSettings> {
    let mut name = MemberName::FromVariant;
    let mut value: Option<String> = None;
    let mut role = MemberRole::NotTerminal;
    let mut forms = MemberForms::AnyForm;
    let mut remedy: Option<String> = None;
    for attr in attrs
        .iter()
        .filter(|attr| attr.path().is_ident("code_catalog"))
    {
        attr.parse_nested_meta(|meta| {
            let key = meta
                .path
                .get_ident()
                .map(ToString::to_string)
                .unwrap_or_default();
            match key.as_str() {
                "name" => {
                    name = MemberName::Explicit(text_value(&meta)?.value());
                    Ok(())
                }
                "value" => {
                    value = Some(text_value(&meta)?.value());
                    Ok(())
                }
                "terminal" => {
                    role = MemberRole::Terminal;
                    Ok(())
                }
                "blocking_form_only" => {
                    forms = MemberForms::BlockingFormOnly;
                    Ok(())
                }
                "remedy" => {
                    remedy = Some(text_value(&meta)?.value());
                    Ok(())
                }
                _ => Err(meta.error(
                    "the code_catalog keys of a variant are name, value, terminal, \
                     blocking_form_only and remedy",
                )),
            }
        })?;
    }
    Ok(VariantSettings {
        name,
        value,
        role,
        forms,
        remedy,
    })
}

/// The `///` lines of an item, one leading space removed, joined by newlines.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "syn::Expr is a set of another library and can grow; only a string literal is a doc line"
)]
pub(crate) fn doc_text(attrs: &[Attribute]) -> String {
    let lines: Vec<String> = attrs
        .iter()
        .filter(|attr| attr.path().is_ident("doc"))
        .filter_map(|attr| match &attr.meta {
            Meta::NameValue(name_value) => match &name_value.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(text),
                    ..
                }) => {
                    let line = text.value();
                    Some(line.strip_prefix(' ').unwrap_or(&line).to_owned())
                }
                _ => None,
            },
            Meta::Path(_) | Meta::List(_) => None,
        })
        .collect();
    lines.join("\n")
}

/// serde's SCREAMING_SNAKE_CASE rule for a variant name: an underscore
/// before each uppercase letter but the first, then all uppercase.
pub(crate) fn screaming_snake_case(variant: &str) -> String {
    let mut out = String::with_capacity(variant.len() + 8);
    for (position, character) in variant.char_indices() {
        if position > 0 && character.is_uppercase() {
            out.push('_');
        }
        out.push(character.to_ascii_uppercase());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{derive_code_catalog, screaming_snake_case};

    /// The derive output as text without spaces, or the error message.
    fn derive_text(input: syn::DeriveInput) -> Result<String, String> {
        derive_code_catalog(input)
            .map(|tokens| tokens.to_string().replace(' ', ""))
            .map_err(|error| error.to_string())
    }

    #[test]
    fn terminal_variants_and_their_constant_give_a_lifecycle() {
        let text = derive_text(syn::parse_quote! {
            #[code_catalog(module = "status", values = "opaque", terminal_states = "RUN_TERMINAL_STATES")]
            enum RunStatus {
                Pending,
                #[code_catalog(terminal)]
                Completed,
                #[code_catalog(terminal, value = "GAVE_UP")]
                Failed,
            }
        })
        .expect("the derive accepts the enum");
        assert!(text.contains(
            "terminal_states:::perennial_core_model::catalog::TerminalStates::Lifecycle{constant:\"RUN_TERMINAL_STATES\",members:&[\"COMPLETED\",\"FAILED\",],}"
        ));
    }

    #[test]
    fn a_member_is_named_after_its_variant_and_a_value_key_sets_only_its_value() {
        let text = derive_text(syn::parse_quote! {
            #[code_catalog(module = "error_codes", values = "equal_text")]
            enum StartCode {
                /// The workflow has no name.
                #[code_catalog(value = "no-name")]
                WorkflowNoName,
                QueueFull,
            }
        })
        .expect("the derive accepts the enum");
        assert!(text.contains(
            "::perennial_core_model::catalog::CatalogMember{name:\"WORKFLOW_NO_NAME\",value:\"no-name\",doc:\"Theworkflowhasnoname.\",forms:::perennial_core_model::catalog::CallForms::AnyForm,remedy:\"\",}"
        ));
        assert!(text.contains(
            "::perennial_core_model::catalog::CatalogMember{name:\"QUEUE_FULL\",value:\"QUEUE_FULL\",doc:\"\",forms:::perennial_core_model::catalog::CallForms::AnyForm,remedy:\"\",}"
        ));
        assert!(text.contains("Self::WorkflowNoName=>\"no-name\""));
    }

    #[test]
    fn an_enum_without_terminal_variants_is_not_a_lifecycle() {
        let text = derive_text(syn::parse_quote! {
            #[code_catalog(module = "broker", values = "equal_text")]
            enum BrokerCode {
                EnqueueFailed,
            }
        })
        .expect("the derive accepts the enum");
        assert!(text.contains(
            "terminal_states:::perennial_core_model::catalog::TerminalStates::NotALifecycle"
        ));
    }

    #[test]
    fn a_terminal_variant_without_the_constant_is_refused() {
        let error = derive_text(syn::parse_quote! {
            #[code_catalog(module = "status", values = "opaque")]
            enum RunStatus {
                Pending,
                #[code_catalog(terminal)]
                Completed,
            }
        })
        .expect_err("the derive refuses the enum");
        assert!(error.contains("terminal_states"), "{error}");
    }

    #[test]
    fn a_constant_without_terminal_variants_is_refused() {
        let error = derive_text(syn::parse_quote! {
            #[code_catalog(module = "status", values = "opaque", terminal_states = "RUN_TERMINAL_STATES")]
            enum RunStatus {
                Pending,
            }
        })
        .expect_err("the derive refuses the enum");
        assert!(error.contains("no variant has"), "{error}");
    }

    #[test]
    fn an_unknown_variant_key_is_refused() {
        let error = derive_text(syn::parse_quote! {
            #[code_catalog(module = "status", values = "opaque")]
            enum RunStatus {
                #[code_catalog(closing)]
                Pending,
            }
        })
        .expect_err("the derive refuses the enum");
        assert!(
            error.contains("name, value, terminal, blocking_form_only and remedy"),
            "{error}"
        );
    }

    /// A `name` key sets the member name; the value follows the name unless
    /// a `value` key sets it.
    #[test]
    fn a_name_key_sets_the_member_name_and_the_value_follows_it() {
        let text = derive_text(syn::parse_quote! {
            #[code_catalog(module = "send_in", values = "equal_text")]
            enum ClientFamily {
                #[code_catalog(name = "TYPESCRIPT")]
                TypeScript,
                #[code_catalog(name = "PYTHON_CLIENT", value = "PYTHON")]
                Python,
            }
        })
        .expect("the derive accepts the enum");
        assert!(text.contains(
            "::perennial_core_model::catalog::CatalogMember{name:\"TYPESCRIPT\",value:\"TYPESCRIPT\",doc:\"\",forms:::perennial_core_model::catalog::CallForms::AnyForm,remedy:\"\",}"
        ));
        assert!(text.contains(
            "::perennial_core_model::catalog::CatalogMember{name:\"PYTHON_CLIENT\",value:\"PYTHON\",doc:\"\",forms:::perennial_core_model::catalog::CallForms::AnyForm,remedy:\"\",}"
        ));
    }

    #[test]
    fn a_blocking_form_only_variant_is_marked_and_every_other_member_is_any_form() {
        let text = derive_text(syn::parse_quote! {
            #[code_catalog(module = "task_send", values = "equal_text")]
            enum SendCode {
                #[code_catalog(blocking_form_only)]
                AsyncContext,
                EnqueueFailed,
            }
        })
        .expect("the derive accepts the enum");
        assert!(text.contains(
            "::perennial_core_model::catalog::CatalogMember{name:\"ASYNC_CONTEXT\",value:\"ASYNC_CONTEXT\",doc:\"\",forms:::perennial_core_model::catalog::CallForms::BlockingFormOnly,remedy:\"\",}"
        ));
        assert!(text.contains(
            "::perennial_core_model::catalog::CatalogMember{name:\"ENQUEUE_FAILED\",value:\"ENQUEUE_FAILED\",doc:\"\",forms:::perennial_core_model::catalog::CallForms::AnyForm,remedy:\"\",}"
        ));
    }

    #[test]
    fn a_required_remedy_gives_the_method_and_the_member_text() {
        let text = derive_text(syn::parse_quote! {
            #[code_catalog(module = "check", values = "equal_text", remedies = "required")]
            enum Problem {
                #[code_catalog(remedy = "Fix it.")]
                Broken,
            }
        })
        .expect("the derive accepts the enum");
        assert!(text.contains("pubconstfnremedy(self)->&'staticstr"));
        assert!(text.contains("Self::Broken=>\"Fixit.\""));
        assert!(text.contains(
            "::perennial_core_model::catalog::CatalogMember{name:\"BROKEN\",value:\"BROKEN\",doc:\"\",forms:::perennial_core_model::catalog::CallForms::AnyForm,remedy:\"Fixit.\",}"
        ));
    }

    #[test]
    fn a_missing_remedy_is_refused_when_the_enum_requires_them() {
        let error = derive_text(syn::parse_quote! {
            #[code_catalog(module = "check", values = "equal_text", remedies = "required")]
            enum Problem {
                Fixed,
                Broken,
            }
        })
        .expect_err("the derive refuses the enum");
        assert!(
            error.contains("has no #[code_catalog(remedy = \"...\")]"),
            "{error}"
        );
    }

    #[test]
    fn a_remedy_without_required_remedies_is_refused() {
        let error = derive_text(syn::parse_quote! {
            #[code_catalog(module = "check", values = "equal_text")]
            enum Problem {
                #[code_catalog(remedy = "Fix it.")]
                Broken,
            }
        })
        .expect_err("the derive refuses the enum");
        assert!(error.contains("remedies = \"required\""), "{error}");
    }

    #[test]
    fn blocking_form_only_on_the_enum_is_refused() {
        let error = derive_text(syn::parse_quote! {
            #[code_catalog(module = "task_send", values = "equal_text", blocking_form_only)]
            enum SendCode {
                AsyncContext,
            }
        })
        .expect_err("the derive refuses the enum");
        assert!(
            error
                .contains("blocking_form_only is a code_catalog key of a variant, not of the enum"),
            "{error}"
        );
    }

    #[test]
    fn variant_names_follow_the_serde_rule() {
        assert_eq!(
            screaming_snake_case("DatabasePingFailed"),
            "DATABASE_PING_FAILED"
        );
        assert_eq!(screaming_snake_case("Pending"), "PENDING");
        assert_eq!(
            screaming_snake_case("WorkflowSuccessCaseNotMet"),
            "WORKFLOW_SUCCESS_CASE_NOT_MET"
        );
        assert_eq!(screaming_snake_case("Phase2Failed"), "PHASE2_FAILED");
    }
}
