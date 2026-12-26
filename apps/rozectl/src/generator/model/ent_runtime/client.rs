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
    let (prepare, commit, recovery) = if models.iter().any(|m| m.cache) {
        (
            r#"let outbox=if let Some(cache)=self.ctx.cache.as_ref(){
                let queue=roze_ent::CacheOutbox::new(&cache.key(""));
                cache.prepare_model_queue(||async{if cache.is_cluster(){queue.prepare_cluster(db).await}else{queue.prepare(db).await}}).await?;
                Some((cache,queue))
            }else{None};"#,
            r#"let mut plan=roze_cache::InvalidationPlan::new();
            for key in pending.into_inner().unwrap_or_else(|e|e.into_inner()) {plan=plan.key(key)}
            let delivery=match outbox {
                Some((cache,queue)) if !plan.is_empty()=>{
                    let receipt=if cache.is_cluster(){
                        queue.enqueue_cluster(&tx,plan.keys()).await?
                    }else{
                        queue.enqueue_for_commit(&tx,plan.keys(),cache.revoke_model_cache()).await?
                    };
                    Some((cache,queue,receipt))
                }
                _=>None,
            };
            tx.commit().await?;
            if let Some((cache,queue,receipt))=delivery {
                roze_cache::deliver_after_commit(&plan, || cache.invalidate(&plan), ||queue.acknowledge(db,&receipt)).await?;
            }"#,
            r#"pub async fn start_cache_recovery(db:&roze_ent::DatabaseConnection,cache:&roze_cache::RedisCache)->anyhow::Result<roze_ent::CacheRecovery>{
                let queue=roze_ent::CacheOutbox::new(&cache.key(""));
                let cache=cache.clone();
                queue.start(db.clone(), move |keys|{
                    let cache=cache.clone();
                    async move{
                        cache.invalidate(&keys.into_iter().collect()).await?;
                        Ok(())
                    }
                }).await
            }
            pub async fn recover_cache(&self)->anyhow::Result<usize>{
                anyhow::ensure!(self.tx.is_none(),"cannot recover cache inside a transaction");
                let Some(cache)=self.ctx.cache.as_ref() else{return Ok(0)};
                let db=self.ctx.write_db()?;
                let queue=roze_ent::CacheOutbox::new(&cache.key(""));
                if !queue.pending(db).await? {return Ok(0)}
                queue.replay(db,|keys|async move{
                    cache.invalidate(&keys.into_iter().collect()).await?;
                    Ok(())
                }).await
            }"#,
        )
    } else {
        ("", "tx.commit().await?;", "")
    };
    let prepare = if sharded {
        prepare.replace(
            "cache.prepare_model_queue(||async{if cache.is_cluster(){queue.prepare_cluster(db).await}else{queue.prepare(db).await}}).await?;",
            "async{if cache.is_cluster(){queue.prepare_cluster(db).await}else{queue.prepare(db).await}}.await?;",
        )
    } else {
        prepare.to_owned()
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
            {recovery}
            {shard}
            pub async fn transaction<F,T>(&self,f:F)->anyhow::Result<T> where {bound}{{
                self.transaction_on(self.ctx.write_db()?,f).await
            }}
            async fn transaction_on<F,T>(&self,db:&roze_ent::DatabaseConnection,f:F)->anyhow::Result<T> where {bound}{{
                anyhow::ensure!(self.tx.is_none(),"nested model transaction");
                {prepare}
                let tx=db.begin().await?;
                let pending=Pending::default();
                let client=ModelClient{{ctx:self.ctx,tx:Some((&tx,&pending)),{copy}}};
                match f(client).await{{
                    Ok(value)=>{{
                        {commit}
                        Ok(value)
                    }}
                    Err(error)=>{{tx.rollback().await?;Err(error)}}
                }}
            }}
        }}
    "#
    ))
}
