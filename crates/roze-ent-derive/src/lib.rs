use proc_macro::TokenStream;
use quote::quote;
use syn::{ext::IdentExt, parse_macro_input, Data, DeriveInput, Fields};

/// Decode a named struct by matching field identifiers to SQL column aliases.
#[proc_macro_derive(FromRow)]
pub fn derive_from_row(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let Data::Struct(syn::DataStruct {
        fields: Fields::Named(fields),
        ..
    }) = &input.data
    else {
        return syn::Error::new_spanned(&input.ident, "FromRow requires named fields")
            .into_compile_error()
            .into();
    };
    let name = &input.ident;
    let (params, args, bounds) = input.generics.split_for_impl();
    let assignments = fields.named.iter().map(|field| {
        let ident = field.ident.as_ref().unwrap();
        let column = ident.unraw().to_string();
        quote!(#ident: row.try_get(#column)?)
    });
    quote! {
        impl #params ::roze_ent::FromRow for #name #args #bounds {
            fn from_row(row: &::roze_ent::QueryResult) -> ::core::result::Result<Self, ::roze_ent::DbErr> {
                Ok(Self { #(#assignments),* })
            }
        }
    }.into()
}
