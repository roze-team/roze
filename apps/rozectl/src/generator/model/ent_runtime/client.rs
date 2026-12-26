use super::{to_snake_case, ModelSpec, HEADER};
use std::fmt::Write;

pub(super) fn render(models: &[ModelSpec], sharded: bool) -> anyhow::Result<String> {
    let mut fields = String::new();
    let mut init = String::new();
    let mut copy = String::new();
    let mut methods = String::new();
    for spec in models {
        let name = &spec.name;
        let m = to_snake_case(name);
        writeln!(fields, "{m}_hooks:Vec<&'a dyn super::{name}MutationHooks>,")?;
        writeln!(init, "{m}_hooks:Vec::new(),")?;
        writeln!(copy, "{m}_hooks:self.{m}_hooks.clone(),")?;
        writeln!(
            methods,
            r#"
            pub fn use_{m}_mutation_hooks(mut self,h:&'a dyn super::{name}MutationHooks)->Self{{self.{m}_hooks.push(h);self}}
            pub fn {m}(&self)->super::{name}Repository<'a>{{
                let repo=match self.tx{{
                    Some((tx,pending))=>super::{name}Repository::in_transaction(self.ctx,tx,pending),
                    None=>super::{name}Repository::new(self.ctx),
                }};
                self.{m}_hooks.iter().fold(repo,|repo,h|repo.with_mutation_hooks(*h))
            }}"#
        )?;
    }
    let flush = if models.iter().any(|m| m.cache) {
        "if let Some(cache)=self.ctx.cache.as_ref(){
            let mut plan=roze_cache::InvalidationPlan::new();
            for key in pending.into_inner().map_err(|_|anyhow::anyhow!(\"model cache queue poisoned\"))? {plan=plan.key(key)}
            if !plan.is_empty(){cache.invalidate(&plan).await?;}
        }"
    } else {
        ""
    };
    let bound="F: for<'tx> FnOnce(TransactionModelClient<'tx>)->std::pin::Pin<Box<dyn std::future::Future<Output=anyhow::Result<T>>+Send+'tx>>+Send,T:Send";
    let shard = if sharded {
        format!("pub async fn transaction_for_key<K:roze_db::ShardKey+?Sized,F,T>(&self,key:&K,f:F)->anyhow::Result<T> where {bound}{{
            let route=self.ctx.sharded_db()?.route(key);
            self.transaction_on(route.write(),f).await
        }}")
    } else {
        String::new()
    };
    Ok(format!(
        r#"{HEADER}
        use crate::svc::ServiceContext;
        pub(super) type Pending=std::sync::Mutex<std::collections::BTreeSet<String>>;
        pub struct ModelClient<'a>{{
            ctx:&'a ServiceContext,
            tx:Option<(&'a roze_ent::DatabaseTransaction,&'a Pending)>,
            {fields}
        }}
        pub type TransactionModelClient<'a>=ModelClient<'a>;
        impl<'a> ModelClient<'a>{{
            pub fn new(ctx:&'a ServiceContext)->Self{{Self{{ctx,tx:None,{init}}}}}
            {methods}
            {shard}
            pub async fn transaction<F,T>(&self,f:F)->anyhow::Result<T> where {bound}{{
                self.transaction_on(self.ctx.write_db()?,f).await
            }}
            async fn transaction_on<F,T>(&self,db:&roze_ent::DatabaseConnection,f:F)->anyhow::Result<T> where {bound}{{
                anyhow::ensure!(self.tx.is_none(),"nested model transaction");
                let tx=db.begin().await?;
                let pending=Pending::default();
                let client=ModelClient{{ctx:self.ctx,tx:Some((&tx,&pending)),{copy}}};
                match f(client).await{{
                    Ok(value)=>{{
                        tx.commit().await?;
                        {flush}
                        Ok(value)
                    }}
                    Err(error)=>{{tx.rollback().await?;Err(error)}}
                }}
            }}
        }}
    "#
    ))
}
