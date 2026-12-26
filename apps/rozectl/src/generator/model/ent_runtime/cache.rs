use super::{column, rust_identifier, ModelSpec};
use std::fmt::Write;

pub(super) fn render(out: &mut String, spec: &ModelSpec, with_ctx: bool) -> anyhow::Result<()> {
    let name = &spec.name;
    // A redacted serde representation must never be rehydrated as a complete row.
    let enabled =
        with_ctx && spec.cache && !spec.fields.iter().any(|f| f.sensitive || f.json_omit_empty);
    let ttl = spec.cache_ttl_secs.unwrap_or(300);
    let negative = spec
        .negative_cache_ttl_secs
        .unwrap_or((ttl / 6).clamp(5, 60));
    let prefix = spec.cache_prefix.as_ref().unwrap_or(&spec.table);
    let mut invalidate = String::new();
    writeln!(out, "impl<'a> {name}Repository<'a>{{")?;
    for f in &spec.fields {
        let primary = spec.primary_fields.len() == 1 && spec.primary_fields.contains(&f.name);
        if !primary
            && (!spec.cache_keys.contains(&f.name)
                || spec.primary_fields.contains(&f.name)
                || f.ty.starts_with("Option<"))
        {
            continue;
        }
        let field = &f.name;
        let col = column(f);
        let ty = &f.ty;
        let ident = rust_identifier(field);
        let method = format!("find_by_{field}");
        let cacheable = enabled
            && matches!(
                ty.as_str(),
                "String"
                    | "bool"
                    | "i8"
                    | "i16"
                    | "i32"
                    | "i64"
                    | "u8"
                    | "u16"
                    | "u32"
                    | "u64"
                    | "DateTime"
                    | "DateTimeUtc"
                    | "rust_decimal::Decimal"
            );
        writeln!(
            out,
            r#"
            pub async fn {method}_uncached(&self,value:{ty})->anyhow::Result<Option<Model>>{{
                Ok(self.select().eq({col:?},value).one(self.read()?).await?)
            }}
            pub async fn {method}_primary(&self,value:{ty})->anyhow::Result<Option<Model>>{{
                Ok(self.select().eq({col:?},value).one(self.write()?).await?)
            }}
            pub async fn {method}(&self,value:{ty})->anyhow::Result<Option<Model>>{{self.cached_{method}(value).await}}
            pub async fn cached_{method}(&self,value:{ty})->anyhow::Result<Option<Model>>{{
        "#
        )?;
        if cacheable {
            writeln!(
                invalidate,
                "keys.extend(roze_cache::model_invalidation_keys(self.cache_key({field:?},&row.{ident})));"
            )?;
            writeln!(
                out,
                r#"
                if let Source::Context(ctx)=self.source{{
                    if let Some(cache)=ctx.cache.as_ref(){{
                        anyhow::ensure!(Model::TENANT.is_none()||self.tenant.as_ref().is_some_and(|t|!t.is_null()),"tenant scope required");
                        if roze_cache::mixed_deployment() {{return self.{method}_primary(value).await;}}
                        let key=roze_cache::model_read_key(&self.cache_key({field:?},&value));
                        if cache.is_cluster(){{
                            return cache.cluster_model_read(&key,||async{{
                                let queue=roze_ent::CacheOutbox::new(&cache.key(""));
                                let db=ctx.write_db()?;
                                let revision=cache.leased_model_revision(||queue.cluster_revision(db),|version|{{let queue=&queue;async move{{queue.grant_cluster_revision(db,&version).await}}}}).await?;
                                let revision=roze_ent::CacheOutbox::key_revision(&revision,&key);
                                cache.get_or_set_model_option(&key,Some(std::time::Duration::from_secs({ttl})),Some(std::time::Duration::from_secs({negative})),&revision,||self.{method}_primary(value)).await
                            }}).await;
                        }}
                        if !cache.model_cache_ready(||async{{roze_ent::CacheOutbox::new(&cache.key("")).read_guard(ctx.write_db()?).await}}).await? {{
                            return cache.model_primary(&key,||self.{method}_primary(value)).await;
                        }}
                        return cache.get_or_set_model_option(&key,Some(std::time::Duration::from_secs({ttl})),Some(std::time::Duration::from_secs({negative})),"",||self.{method}_primary(value)).await;
                    }}
                }}
            "#
            )?;
        }
        writeln!(out, "self.{method}_uncached(value).await }}")?;
    }
    if invalidate.is_empty() {
        out.push_str(
            "fn caching(&self)->bool{false}
            async fn invalidate(&self,_:&[Model])->anyhow::Result<()>{Ok(())}
            async fn invalidate_sets(&self,_:&[Model],_:&[Model])->anyhow::Result<()>{Ok(())}
        }",
        );
    } else {
        writeln!(
            out,
            r#"
            fn cache_key(&self,field:&str,value:impl std::fmt::Display)->String{{
                if let Some(tenant)=&self.tenant{{
                    roze_cache::model_cache_key(&format!("{{}}:tenant:{{:?}}",{prefix:?},tenant),field,value)
                }}else{{roze_cache::model_cache_key({prefix:?},field,value)}}
            }}
            fn caching(&self)->bool{{
                match self.source{{Source::Connection(_)=>false,Source::Context(ctx)|Source::Transaction(ctx,_,_)=>ctx.cache.is_some()}}
            }}
            async fn invalidate(&self,rows:&[Model])->anyhow::Result<()>{{
                self.invalidate_sets(rows,&[]).await
            }}
            async fn invalidate_sets(&self,rows:&[Model],other:&[Model])->anyhow::Result<()>{{
                if !self.caching()||(rows.is_empty()&&other.is_empty()){{return Ok(())}}
                let mut keys=std::collections::BTreeSet::new();
                for row in rows.iter().chain(other){{{invalidate}}}
                match self.source{{
                    Source::Transaction(_,_,pending)=>pending.lock().map_err(|_|anyhow::anyhow!("model cache queue poisoned"))?.extend(keys),
                    Source::Context(ctx)=>if let Some(cache)=ctx.cache.as_ref(){{
                        let mut plan=roze_cache::InvalidationPlan::new();
                        for key in keys{{plan=plan.key(key)}}
                        if cache.is_cluster(){{
                            let queue=roze_ent::CacheOutbox::new(&cache.key(""));
                            let db=ctx.write_db()?;
                            cache.prepare_model_queue(||queue.prepare_cluster(db)).await?;
                            queue.advance_cluster_keys(db,plan.keys()).await?;
                        }}
                        cache.invalidate(&plan).await?;
                    }},
                    Source::Connection(_)=>{{}}
                }}
                Ok(())
            }}
        }}"#
        )?;
    }
    Ok(())
}
