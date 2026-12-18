//! Derive macros for the mahler automated job orchestration library.
//!
//! This crate provides procedural macros to simplify working with mahler models and state management.
//!
//! # State Derive Macro
//!
//! The `#[derive(State)]` macro automatically implements the
//! [State](`State`) trait, generates a Target type, and provides
//! `serde::Serialize` and `serde::Deserialize` implementations for both types.
//!
//! ```rust
//! use mahler::state::State;
//!
//! #[derive(State, Debug, Clone)]
//! struct Service {
//!     name: String,
//!
//!     image: Option<String>,
//!
//!     // This field won't appear in ServiceTarget
//!     #[mahler(internal)]
//!     container_id: Option<String>,
//! }
//! ```
//!
//! This generates:
//! - Implementations of `Serialize` and `Deserialize` for `Service`
//! - A `ServiceTarget` struct with the same fields except those marked `#[mahler(internal)]`
//! - Implementations of `Serialize` and `Deserialize` for `ServiceTarget`
//! - An implementation of `State` for `Service`

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{
    parse::Parser, parse_macro_input, punctuated::Punctuated, Attribute, Data, DeriveInput, Error,
    Field, Fields, Ident, Meta, Result, Token,
};

// ============================================================================
// Parsing functions
// ============================================================================

/// Parsed mahler field attributes
struct MahlerFieldAttrs {
    internal: bool,
    default: bool,
}

/// Parse mahler field attributes, returning which flags are present
fn parse_mahler_field_attrs(attrs: &[Attribute]) -> Result<MahlerFieldAttrs> {
    let mut result = MahlerFieldAttrs {
        internal: false,
        default: false,
    };
    for attr in attrs {
        if attr.path().is_ident("mahler") {
            if let Meta::List(meta_list) = &attr.meta {
                let parser = Punctuated::<Ident, Token![,]>::parse_terminated;
                let idents = parser.parse2(meta_list.tokens.clone())?;
                for ident in &idents {
                    if ident == "internal" {
                        result.internal = true;
                    } else if ident == "default" {
                        result.default = true;
                    } else {
                        return Err(Error::new_spanned(
                            ident,
                            format!("unknown mahler field attribute: `{ident}`"),
                        ));
                    }
                }
            }
        }
    }
    Ok(result)
}

/// Extract additional derives from #[mahler(derive(...))] attribute
fn extract_mahler_derives(attrs: &[Attribute]) -> Result<Option<proc_macro2::TokenStream>> {
    for attr in attrs {
        if attr.path().is_ident("mahler") {
            if let Meta::List(meta_list) = &attr.meta {
                let inner_meta: Meta = syn::parse2(meta_list.tokens.clone())?;
                if let Meta::List(inner_list) = inner_meta {
                    if inner_list.path.is_ident("derive") {
                        let parser = Punctuated::<Ident, Token![,]>::parse_terminated;
                        let traits = parser.parse2(inner_list.tokens.clone())?;
                        if !traits.is_empty() {
                            return Ok(Some(quote! { #traits }));
                        }
                    }
                }
            }
        }
    }
    Ok(None)
}

/// Filter attributes, removing mahler and derive attributes
fn filter_attributes(attrs: &[Attribute]) -> Vec<&Attribute> {
    attrs
        .iter()
        .filter(|attr| !attr.path().is_ident("mahler") && !attr.path().is_ident("derive"))
        .collect()
}

/// Filter field attributes, removing mahler attributes
fn filter_field_attributes(attrs: &[Attribute]) -> Vec<&Attribute> {
    attrs
        .iter()
        .filter(|attr| !attr.path().is_ident("mahler"))
        .collect()
}

/// Validate that an enum has no internal values and return error if it does
fn validate_enum_variants(data_enum: &syn::DataEnum) -> Result<()> {
    for variant in &data_enum.variants {
        match &variant.fields {
            Fields::Unit => {}
            Fields::Named(_) | Fields::Unnamed(_) => {
                return Err(Error::new_spanned(
                    variant,
                    "State can only be derived for enums with unit variants (no fields). Enums with data are not supported.",
                ));
            }
        }
    }
    Ok(())
}

/// Process named fields to generate target field definitions
fn process_named_fields(
    fields: &Punctuated<Field, Token![,]>,
) -> Result<Vec<proc_macro2::TokenStream>> {
    let mut target_fields = Vec::new();

    for field in fields {
        let field_name = field.ident.as_ref().expect("named field has ident");
        let field_type = &field.ty;
        let field_vis = &field.vis;

        let attrs = parse_mahler_field_attrs(&field.attrs)?;

        if !attrs.internal {
            let target_attrs = filter_field_attributes(&field.attrs);

            target_fields.push(quote! {
                #(#target_attrs)*
                #field_vis #field_name: <#field_type as ::mahler::state::State>::Target
            });
        }
    }

    Ok(target_fields)
}

/// Process unnamed fields to generate target field definitions
fn process_unnamed_fields(
    fields: &Punctuated<Field, Token![,]>,
) -> Result<Vec<proc_macro2::TokenStream>> {
    let mut target_fields = Vec::new();

    for field in fields.iter() {
        let field_type = &field.ty;

        let attrs = parse_mahler_field_attrs(&field.attrs)?;

        if attrs.internal {
            return Err(Error::new_spanned(
                field,
                "#[mahler(internal)] is only supported on named struct fields, not tuple struct fields",
            ));
        }

        let target_attrs = filter_field_attributes(&field.attrs);

        target_fields.push(quote! {
            #(#target_attrs)*
            <#field_type as ::mahler::state::State>::Target
        });
    }

    Ok(target_fields)
}

/// Check if a type is Option<T>
fn is_option_type(ty: &syn::Type) -> bool {
    last_type_ident(ty).is_some_and(|ident| ident == "Option")
}

/// Check if a type is a collection type (List, Set, or Map)
fn is_collection_type(ty: &syn::Type) -> bool {
    last_type_ident(ty).is_some_and(|ident| ident == "List" || ident == "Set" || ident == "Map")
}

fn last_type_ident(ty: &syn::Type) -> Option<&Ident> {
    match ty {
        syn::Type::Path(type_path) => type_path.path.segments.last().map(|s| &s.ident),
        _ => None,
    }
}

/// Serde attributes for a named field
///
/// `Option` fields are skipped when `None` and default to `None` when missing. Collections
/// and fields marked `#[mahler(default)]` use their default value when missing.
fn serde_field_attrs(field: &Field) -> Result<proc_macro2::TokenStream> {
    let attrs = parse_mahler_field_attrs(&field.attrs)?;
    Ok(if is_option_type(&field.ty) {
        quote! { #[serde(default, skip_serializing_if = "::core::option::Option::is_none")] }
    } else if is_collection_type(&field.ty) || attrs.default {
        quote! { #[serde(default)] }
    } else {
        quote! {}
    })
}

/// Implement `Serialize` and `Deserialize` for the input type
///
/// A derive macro cannot add attributes to its input, so serde's derive is applied to a private
/// copy of the type using serde's [remote derive](https://serde.rs/remote-derive.html), which
/// reads and writes the fields of the original type.
fn serde_impls(
    input: &DeriveInput,
    body: proc_macro2::TokenStream,
    container_attrs: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let name = &input.ident;
    let generics = &input.generics;
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    let (de_impl_generics, de_where_clause) = de_generics(generics);
    let name_str = name.to_string();

    quote! {
        const _: () = {
            #[derive(::mahler::serde::Serialize, ::mahler::serde::Deserialize)]
            #[serde(crate = "::mahler::serde", remote = #name_str, rename = #name_str, bound = "")]
            #container_attrs
            #body

            impl #impl_generics ::mahler::serde::Serialize for #name #ty_generics #where_clause {
                fn serialize<__S>(&self, __serializer: __S) -> ::core::result::Result<__S::Ok, __S::Error>
                where
                    __S: ::mahler::serde::Serializer,
                {
                    __Remote::serialize(self, __serializer)
                }
            }

            impl #de_impl_generics ::mahler::serde::Deserialize<'de> for #name #ty_generics #de_where_clause {
                fn deserialize<__D>(__deserializer: __D) -> ::core::result::Result<Self, __D::Error>
                where
                    __D: ::mahler::serde::Deserializer<'de>,
                {
                    __Remote::deserialize(__deserializer)
                }
            }
        };
    }
}

/// Build `impl<'de, ...>` generics and where clause for Deserialize impls
fn de_generics(generics: &syn::Generics) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
    let (_, _, where_clause) = generics.split_for_impl();
    let params = &generics.params;
    (quote! { <'de, #params> }, quote! { #where_clause })
}

/// Generate derive attributes for the target type
fn generate_target_derives(
    extra_derives: Option<proc_macro2::TokenStream>,
) -> proc_macro2::TokenStream {
    let extra = extra_derives.map(|extra| quote! { , #extra });
    quote! {
        #[derive(Debug, Clone, ::mahler::serde::Serialize, ::mahler::serde::Deserialize #extra)]
        #[serde(crate = "::mahler::serde", bound = "")]
    }
}

// ============================================================================
// Main expansion function
// ============================================================================

fn expand_state_derive(input: DeriveInput) -> Result<TokenStream> {
    let struct_name = &input.ident;
    let target_name = format_ident!("{}Target", struct_name);
    let visibility = &input.vis;

    let generics = &input.generics;
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();

    let extra_derives = extract_mahler_derives(&input.attrs)?;
    let has_extra_derives = extra_derives.is_some();
    let derives = generate_target_derives(extra_derives);
    let struct_attrs = filter_attributes(&input.attrs);

    let state_impl = |target: proc_macro2::TokenStream| {
        quote! {
            impl #impl_generics ::mahler::state::State for #struct_name #ty_generics #where_clause {
                type Target = #target;
            }
        }
    };

    let expanded = match &input.data {
        Data::Struct(data_struct) => match &data_struct.fields {
            Fields::Named(fields) => {
                let target_fields = process_named_fields(&fields.named)?;
                let mut remote_fields = Vec::new();
                let mut target_attrs = Vec::new();
                for field in &fields.named {
                    let attrs = serde_field_attrs(field)?;
                    let (name, ty) = (&field.ident, &field.ty);
                    remote_fields.push(quote! { #attrs #name: #ty });
                    if !parse_mahler_field_attrs(&field.attrs)?.internal {
                        target_attrs.push(attrs);
                    }
                }
                let serde_impls = serde_impls(
                    &input,
                    quote! { struct __Remote #generics #where_clause { #(#remote_fields,)* } },
                    quote! {},
                );
                let target = state_impl(quote! { #target_name #ty_generics });

                quote! {
                    #serde_impls

                    #derives
                    #(#struct_attrs)*
                    #visibility struct #target_name #generics #where_clause {
                        #(#target_attrs #target_fields,)*
                    }

                    #target
                }
            }
            Fields::Unnamed(fields) => {
                // Only allow single-field tuple structs (newtypes)
                if fields.unnamed.len() != 1 {
                    return Err(Error::new_spanned(
                        struct_name,
                        "State can only be derived for tuple structs with exactly one field (newtypes). Multi-field tuple structs are not supported.",
                    ));
                }

                let target_fields = process_unnamed_fields(&fields.unnamed)?;
                let field_type = &fields.unnamed[0].ty;
                let serde_impls = serde_impls(
                    &input,
                    quote! { struct __Remote #generics (#field_type) #where_clause; },
                    quote! { #[serde(transparent)] },
                );
                let target = state_impl(quote! { #target_name #ty_generics });

                quote! {
                    #serde_impls

                    #derives
                    #[serde(transparent)]
                    #(#struct_attrs)*
                    #visibility struct #target_name #generics (#(#target_fields,)*) #where_clause;

                    #target
                }
            }
            Fields::Unit => {
                if has_extra_derives {
                    return Err(Error::new_spanned(
                        struct_name,
                        "#[mahler(derive(...))] cannot be used on unit structs. Add the derives directly to the parent type instead.",
                    ));
                }

                let serde_impls = serde_impls(&input, quote! { struct __Remote; }, quote! {});
                let target = state_impl(quote! { Self });

                quote! {
                    #serde_impls
                    #visibility type #target_name #generics = #struct_name #ty_generics #where_clause;
                    #target
                }
            }
        },
        Data::Enum(data_enum) => {
            validate_enum_variants(data_enum)?;

            if has_extra_derives {
                return Err(Error::new_spanned(
                    struct_name,
                    "#[mahler(derive(...))] cannot be used on enums. Add the derives directly to the parent type instead.",
                ));
            }

            let variants = data_enum.variants.iter().map(|v| &v.ident);
            let serde_impls = serde_impls(
                &input,
                quote! { enum __Remote { #(#variants,)* } },
                quote! {},
            );
            let target = state_impl(quote! { Self });

            quote! {
                #serde_impls
                #visibility type #target_name #generics = #struct_name #ty_generics #where_clause;
                #target
            }
        }
        Data::Union(_) => {
            return Err(Error::new_spanned(
                struct_name,
                "State can only be derived for structs, simple enums and newtypes",
            ))
        }
    };

    Ok(expanded.into())
}

/// Derives the `State` trait for a struct or enum, generating a compatible target type.
///
/// This macro automatically provides `serde::Serialize` and `serde::Deserialize` implementations for both
/// the source type and generated target type. The implementations are compatible, meaning
/// the target type can deserialize what the source type serializes (excluding internal fields).
///
/// For structs, this macro creates a `{StructName}Target` type that excludes fields marked
/// with `#[mahler(internal)]`. For enums (unit variants only), the target type is the same
/// as the original enum.
///
/// # Restrictions
///
/// - **Structs**: Named field structs are fully supported. Tuple structs must have exactly
///   one field (newtype pattern).
/// - **Enums**: Only enums with unit variants (no fields) are supported. Enums with data
///   in variants are not allowed.
///
/// # Attributes
///
/// - `#[mahler(internal)]` - Marks a struct field as internal-only, excluding it from the target type.
///   Only supported on named struct fields, not tuple struct, unit struct, or enum fields.
/// - `#[mahler(default)]` - Uses `Default::default()` when the field is missing during deserialization,
///   instead of returning an error. This attribute only affects deserialization; during serialization,
///   the field is always emitted. The field's type must implement `Default`. Can be combined
///   with `internal`: `#[mahler(internal, default)]`.
/// - `#[mahler(derive(Trait1, Trait2, ...))]` - Adds additional derives to the generated target struct.
///   Only applies when a new target struct is created (i.e. when the source structure is not an
///   enum or a unit type).
///   The derives are added in addition to the default `Debug` and `Clone` derives.
///
/// # Examples
///
/// ```rust
/// use mahler::state::State;
///
/// #[derive(State)]
/// struct DatabaseConfig {
///     host: String,
///     port: u16,
///
///     database: Option<String>,
///
///     // Internal field - not part of target
///     #[mahler(internal)]
///     connection_pool: Option<String>,
/// }
/// // This generates `DatabaseConfigTarget` with `Serialize`, `Deserialize`, `Debug`, and `Clone`,
/// // and implements `State` for `DatabaseConfig`.
/// // Both `DatabaseConfig` and `DatabaseConfigTarget` have compatible Serialize + Deserialize.
///
/// #[derive(State)]
/// enum Status {
///     Pending,
///     Running,
///     Failed,
/// }
/// // Generates: pub type StatusTarget = Status;
/// // And: impl State for Status { type Target = Self; }
///
/// // Struct with additional derives on target
/// #[derive(State)]
/// #[mahler(derive(PartialEq, Eq))]
/// struct Database {
///     host: String,
///     port: u16,
///     #[mahler(internal)]
///     connection_pool: Option<String>,
/// }
/// // Generates: #[derive(Debug, Clone, PartialEq, Eq)]
/// //            pub struct DatabaseTarget { host: String, port: u16 }
///
/// // Newtype pattern is allowed
/// #[derive(State)]
/// struct UserId(u64);
///
/// // Multi-field tuple structs are NOT allowed
/// // #[derive(State)]
/// // struct Point(f64, f64); // ERROR: only single-field tuple structs allowed
///
/// // Enums with data are NOT allowed
/// // #[derive(State)]
/// // enum Status {
/// //     Running { pid: u32 }, // ERROR: enum variants cannot have fields
/// // }
/// ```
#[proc_macro_derive(State, attributes(mahler))]
pub fn derive_state(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand_state_derive(input).unwrap_or_else(|err| err.to_compile_error().into())
}
