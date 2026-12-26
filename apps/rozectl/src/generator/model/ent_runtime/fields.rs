use super::{column, rust_identifier, ModelSpec};
use std::fmt::Write;

pub(super) fn render(out: &mut String, spec: &ModelSpec) -> anyhow::Result<()> {
    let name = &spec.name;
    for f in &spec.fields {
        let field = &f.name;
        let col = column(f);
        let ty = &f.ty;
        let optional = ty.strip_prefix("Option<").and_then(|t| t.strip_suffix('>'));
        let base = optional.unwrap_or(ty);
        for (suffix, op) in [
            ("eq", "Eq"),
            ("ne", "Ne"),
            ("gt", "Gt"),
            ("gte", "Ge"),
            ("lt", "Lt"),
            ("lte", "Le"),
        ] {
            writeln!(out,"pub fn {field}_{suffix}(v:{base})->Predicate{{Predicate::Compare({col:?},Comparison::{op},v.into())}}")?;
        }
        if base == "String" {
            for (suffix, op) in [
                ("contains", "Contains"),
                ("icontains", "IContains"),
                ("equal_fold", "EqualFold"),
                ("has_prefix", "StartsWith"),
                ("has_suffix", "EndsWith"),
            ] {
                writeln!(out,"pub fn {field}_{suffix}(v:impl Into<String>)->Predicate{{Predicate::Compare({col:?},Comparison::{op},Value::from(v.into()))}}
                pub fn {field}_not_{suffix}(v:impl Into<String>)->Predicate{{{field}_{suffix}(v).negate()}}")?;
            }
        }
        writeln!(out,"pub fn {field}_in(v:impl IntoIterator<Item={base}>)->Predicate{{Predicate::Keys(&[{col:?}],v.into_iter().map(|v|vec![v.into()]).collect())}}
        pub fn {field}_not_in(v:impl IntoIterator<Item={base}>)->Predicate{{{field}_in(v).negate()}}
        impl<'r,'a> {name}Query<'r,'a>{{
            pub fn order_by_{field}_asc(self)->Self{{self.order_by({col:?},false)}}
            pub fn order_by_{field}_desc(self)->Self{{self.order_by({col:?},true)}}
        }}")?;
        if optional.is_some() {
            writeln!(out,"pub fn {field}_is_null()->Predicate{{Predicate::Compare({col:?},Comparison::Eq,None::<{base}>.into())}}
            pub fn {field}_is_not_null()->Predicate{{{field}_is_null().negate()}}")?;
        }
        if spec.primary_fields.contains(field)
            || f.immutable
            || spec.tenant.as_ref() == Some(field)
            || spec.soft_delete.as_ref() == Some(field)
        {
            continue;
        }
        writeln!(
            out,
            "impl<'r,'a> {name}UpdateMany<'r,'a>{{
            pub fn set_{field}(self,v:{base})->Self{{self.set(Change::Set({col:?},v.into()))}}"
        )?;
        if optional.is_some() {
            writeln!(out,"pub fn clear_{field}(self)->Self{{self.set(Change::Set({col:?},None::<{base}>.into()))}}")?
        }
        out.push('}');
        if matches!(
            base,
            "i8" | "i16"
                | "i32"
                | "i64"
                | "u8"
                | "u16"
                | "u32"
                | "u64"
                | "f32"
                | "f64"
                | "rust_decimal::Decimal"
        ) {
            for (prefix, op) in [("add", "Add"), ("subtract", "Subtract")] {
                writeln!(out,"impl<'r,'a> {name}UpdateMany<'r,'a>{{pub async fn {prefix}_{field}(self,delta:{base})->anyhow::Result<u64>{{self.atomic(Change::{op}({col:?},delta.into())).await}}}}
                impl<'r,'a> {name}Query<'r,'a>{{pub async fn {prefix}_{field}(self,delta:{base})->anyhow::Result<u64>{{self.mutation()?.{prefix}_{field}(delta).await}}}}")?;
            }
        }
    }
    let primary = spec
        .primary_fields
        .iter()
        .map(|key| {
            spec.fields
                .iter()
                .find(|f| &f.name == key)
                .expect("validated key")
        })
        .collect::<Vec<_>>();
    let mut methods = String::new();
    let (suffix, plural, ty, values) = if let [field] = primary.as_slice() {
        (
            field.name.clone(),
            "ids",
            field.ty.clone(),
            "vec![key.into()]".to_owned(),
        )
    } else {
        let mut fields = vec![];
        let mut values = vec![];
        for field in primary {
            let id = rust_identifier(&field.name);
            fields.push(format!("pub {id}:{}", field.ty));
            values.push(format!("key.{id}.into()"));
        }
        let values = format!("vec![{}]", values.join(","));
        writeln!(
            out,
            "#[derive(Clone,PartialEq)] pub struct {name}Key{{{}}}",
            fields.join(",")
        )?;
        for (suffix, db) in [("", "read"), ("_primary", "write")] {
            writeln!(methods,"pub async fn find_by_key{suffix}(&self,key:{name}Key)->anyhow::Result<Option<Model>>{{
                Ok(self.select().where_(Predicate::Keys(Model::PRIMARY,vec![{values}])).one(self.{db}()?).await?)
            }}")?;
        }
        ("key".to_string(), "keys", format!("{name}Key"), values)
    };
    writeln!(out,"impl<'a> {name}Repository<'a>{{
        {methods}
        pub async fn delete_by_{suffix}(&self,key:{ty})->anyhow::Result<u64>{{self.delete_many_by_{plural}(vec![key]).await}}
        pub async fn delete_many_by_{plural}(&self,keys:Vec<{ty}>)->anyhow::Result<u64>{{
            if keys.is_empty(){{return Ok(0)}}
            self.delete_many().where_(Predicate::Keys(Model::PRIMARY,keys.into_iter().map(|key|{values}).collect())).exec().await
        }}")?;
    if spec.soft_delete.is_some() {
        writeln!(out,"pub async fn soft_delete_by_{suffix}(&self,key:{ty})->anyhow::Result<u64>{{self.delete_by_{suffix}(key).await}}
        pub async fn soft_delete_many_by_{plural}(&self,keys:Vec<{ty}>)->anyhow::Result<u64>{{self.delete_many_by_{plural}(keys).await}}")?;
    }
    out.push('}');
    Ok(())
}
