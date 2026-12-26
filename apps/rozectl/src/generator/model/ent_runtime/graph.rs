use super::{column, rust_identifier, to_pascal_case, to_snake_case, ModelSpec};
use crate::generator::model::ModelEdge;
use std::fmt::Write;

fn resolve<'m>(models: &'m [ModelSpec], name: &str) -> anyhow::Result<&'m ModelSpec> {
    models
        .iter()
        .find(|m| m.name == to_pascal_case(name))
        .ok_or_else(|| anyhow::anyhow!("unknown edge target {name}"))
}
fn columns(model: &ModelSpec, names: &[&str]) -> anyhow::Result<String> {
    let mut cols = Vec::new();
    for name in names {
        let f = model
            .fields
            .iter()
            .find(|f| f.name == *name)
            .ok_or_else(|| anyhow::anyhow!("missing {}.{name}", model.name))?;
        cols.push(column(f));
    }
    Ok(format!("&{cols:?}"))
}

struct Path {
    method: String,
    ty: String,
    target: String,
    one: bool,
    args: String,
    pass: String,
    reverse_args: String,
    reverse_pass: String,
    forward: String,
    reverse: String,
}
impl Path {
    fn wrap(&self, ty: &str) -> String {
        if self.one {
            format!("Option<{ty}>")
        } else {
            format!("Vec<{ty}>")
        }
    }
    fn take(&self, var: &str) -> String {
        if self.one {
            format!("{var}.into_iter().next()")
        } else {
            var.into()
        }
    }
    fn new(
        models: &[ModelSpec],
        spec: &ModelSpec,
        edge: &ModelEdge,
        slot: &str,
    ) -> anyhow::Result<Self> {
        let target = resolve(models, &edge.target)?;
        let t = &target.name;
        let repo = format!("{slot}_repo");
        let join = format!("{slot}_join");
        let arg = format!(",{repo}:&crate::model::{t}Repository<'_>");
        let mut path = Self {
            method: to_snake_case(&edge.name),
            ty: to_pascal_case(&edge.name),
            target: t.clone(),
            one: edge.unique || edge.inverse_ref.is_none() && edge.through.is_none(),
            args: arg.clone(),
            pass: format!(",{repo}"),
            reverse_args: arg.clone(),
            reverse_pass: format!(",{repo}"),
            forward: String::new(),
            reverse: String::new(),
        };
        if let Some(v) = &edge.through {
            let j = resolve(models, &v.model)?;
            let a = columns(spec, &[&v.source_ref_field])?;
            let b = columns(j, &[&v.source_field])?;
            let c = columns(j, &[&v.target_field])?;
            let d = columns(target, &[&v.target_ref_field])?;
            path.forward=format!("roze_ent::Relation::new(nodes,{a},{b})?.via({join}.graph_db(primary)?,{join}.select(),{c},{d}).await?");
            path.reverse=format!("roze_ent::Relation::new(&targets,{d},{c})?.via({join}.graph_db(primary)?,{join}.select(),{b},{a}).await?");
            let decl = format!(",{join}:&crate::model::{}Repository<'_>", j.name);
            path.args = format!("{decl}{arg}");
            path.pass = format!(",{join},{repo}");
            path.reverse_args.push_str(&decl);
            path.reverse_pass.push_str(&format!(",{join}"));
        } else {
            let local = if edge.storage_columns.len() > 1 {
                edge.storage_columns.iter().map(String::as_str).collect()
            } else {
                vec![edge.field.as_str()]
            };
            let remote = edge.ref_field.split(',').collect::<Vec<_>>();
            let (src, dst) = if edge.inverse_ref.is_some() {
                (remote, local)
            } else {
                (local, remote)
            };
            let a = columns(spec, &src)?;
            let b = columns(target, &dst)?;
            path.forward = format!("roze_ent::Relation::new(nodes,{a},{b})?");
            path.reverse = format!("roze_ent::Relation::new(&targets,{b},{a})?");
        }
        Ok(path)
    }
}

pub(super) fn render(
    out: &mut String,
    models: &[ModelSpec],
    spec: &ModelSpec,
) -> anyhow::Result<()> {
    let name = &spec.name;
    writeln!(
        out,
        "pub trait {name}LoadedNode{{fn loaded_node(&self)->&Model;}}
        impl {name}LoadedNode for Model{{fn loaded_node(&self)->&Model{{self}}}}"
    )?;
    for (idx, e) in spec.edges.iter().enumerate() {
        let p = Path::new(models, spec, e, "edge")?;
        let (m, t) = (&p.method, &p.target);
        render_writes(out, models, spec, e, m, t)?;
        let loaded = format!("{name}With{}", p.ty);
        let target_mod = to_snake_case(t);
        let tm = format!("crate::model::{t}Model");
        let result = p.wrap(&tm);
        let nested = p.wrap("T");
        let take = p.take("rows");
        let args = &p.args;
        let pass = &p.pass;
        let forward = &p.forward;
        let reverse = &p.reverse;
        let ra = &p.reverse_args;
        let rp = &p.reverse_pass;
        let typed = args.replace(
            &format!("edge_repo:&crate::model::{t}Repository<'_>"),
            &format!("edge_repo:&'b crate::model::{t}Repository<'c>"),
        );
        let query = format!("crate::model::{target_mod}::{t}Query<'b,'c>");
        let node_trait = format!("crate::model::{target_mod}::{t}LoadedNode");
        let check_join = if e.through.is_some() {
            "roze_ent::Relation::check_source(root,edge_join.graph_db(primary)?)?;"
        } else {
            ""
        };
        let traverse_join = if e.through.is_some() {
            "let primary=false; roze_ent::Relation::check_source(edge_repo.read()?,edge_join.read()?)?;"
        } else {
            ""
        };
        let terminal = if p.one { "first" } else { "all" };
        writeln!(
            out,
            r#"
            #[derive(Clone)]
            pub struct {loaded}Nested<T>{{pub node:Model,pub edge:{nested}}}
            pub type {loaded}={loaded}Nested<{tm}>;
            impl<T> {name}LoadedNode for {loaded}Nested<T>{{fn loaded_node(&self)->&Model{{&self.node}}}}
            impl Model{{
                pub async fn traverse_{m}<'b,'c>(&self{typed})->anyhow::Result<{query}>{{
                    {traverse_join}
                    let nodes=std::slice::from_ref(self);
                    let index={forward};
                    Ok(edge_repo.query().where_(index.predicate()))
                }}
                pub async fn query_{m}(&self{args})->anyhow::Result<{result}>{{
                    self.traverse_{m}({pass_no_comma}).await?.{terminal}().await
                }}
            }}
            impl<'r,'a> {name}Query<'r,'a>{{
                async fn load_{m}<'b,'c,T,F,Fut>(root:&dyn ConnectionTrait,primary:bool,nodes:&[Model]{typed},load:F)->anyhow::Result<Vec<Vec<T>>>
                where T:Clone+{node_trait},F:FnOnce({query})->Fut,Fut:std::future::Future<Output=anyhow::Result<Vec<T>>>{{
                    roze_ent::Relation::check_source(root,edge_repo.graph_db(primary)?)?;
                    {check_join}
                    if nodes.is_empty(){{return Ok(Vec::new())}}
                    let index={forward};
                    if index.is_empty(){{return Ok(vec![Vec::new();nodes.len()])}}
                    let query=edge_repo.query().where_(index.predicate());
                    let targets=load(if primary{{query.primary()}}else{{query}}).await?;
                    Ok(index.group(targets,|item|item.loaded_node())?)
                }}
                pub async fn all_with_{m}_nested<'b,'c,T,F,Fut>(self{typed},load:F)->anyhow::Result<Vec<{loaded}Nested<T>>>
                where T:Clone+{node_trait},F:FnOnce({query})->Fut,Fut:std::future::Future<Output=anyhow::Result<Vec<T>>>{{
                    let primary=self.primary; let root=self.repo.graph_db(primary)?;
                    let nodes=self.all().await?;
                    let groups=Self::load_{m}(root,primary,&nodes{pass},load).await?;
                    Ok(nodes.into_iter().zip(groups).map(|(node,rows)|{loaded}Nested{{node,edge:{take}}}).collect())
                }}
                pub async fn all_with_{m}(self{args})->anyhow::Result<Vec<{loaded}>>{{
                    self.all_with_{m}_nested({pass_no_comma},|q|q.all()).await
                }}
                pub async fn first_with_{m}(self{args})->anyhow::Result<Option<{loaded}>>{{
                    Ok(self.cap(1).all_with_{m}({pass_no_comma}).await?.into_iter().next())
                }}
                async fn filter_{m}(self{ra},predicates:impl IntoIterator<Item=Predicate>,negated:bool)->anyhow::Result<Self>{{
                    let primary=self.primary;
                    let root=self.repo.graph_db(primary)?;
                    roze_ent::Relation::check_source(root,edge_repo.graph_db(primary)?)?;
                    {check_join}
                    let query=edge_repo.query().where_all(predicates);
                    let targets=if primary{{query.primary()}}else{{query}}.all().await?;
                    let index={reverse};
                    let predicate=index.predicate();
                    Ok(self.where_(if negated{{predicate.negate()}}else{{predicate}}))
                }}
                pub async fn where_{m}_with(self{ra},p:impl IntoIterator<Item=Predicate>)->anyhow::Result<Self>{{self.filter_{m}({reverse_pass},p,false).await}}
                pub async fn where_{m}_without(self{ra},p:impl IntoIterator<Item=Predicate>)->anyhow::Result<Self>{{self.filter_{m}({reverse_pass},p,true).await}}
                pub async fn has_{m}(self{ra})->anyhow::Result<Self>{{self.filter_{m}({reverse_pass},[],false).await}}
                pub async fn not_has_{m}(self{ra})->anyhow::Result<Self>{{self.filter_{m}({reverse_pass},[],true).await}}
            }}
        "#,
            pass_no_comma = &pass[1..],
            reverse_pass = &rp[1..]
        )?;
        for next in &resolve(models, t)?.edges {
            let q = Path::new(models, resolve(models, t)?, next, "nested")?;
            let path = format!("{loaded}Then{}", q.ty);
            let method = format!("{m}_then_{}", q.method);
            let params = format!("{}{}", args, q.args);
            let call = format!("{}{}", pass, q.pass);
            writeln!(
                out,
                r#"
                pub type {path}={loaded}Nested<crate::model::{target_mod}::{t}With{suffix}>;
                impl<'r,'a> {name}Query<'r,'a>{{
                    pub async fn all_with_{method}(self{params})->anyhow::Result<Vec<{path}>>{{
                        self.all_with_{m}_nested({first},|q|q.all_with_{second}({last})).await
                    }}
                    pub async fn first_with_{method}(self{params})->anyhow::Result<Option<{path}>>{{
                        Ok(self.cap(1).all_with_{method}({call}).await?.into_iter().next())
                    }}
                }}
            "#,
                suffix = q.ty,
                first = &pass[1..],
                second = q.method,
                last = &q.pass[1..],
                call = &call[1..]
            )?;
        }
        for other in spec.edges.iter().skip(idx + 1) {
            let q = Path::new(models, spec, other, "other")?;
            let pair = format!("{loaded}And{}", q.ty);
            let method = format!("{m}_and_{}", q.method);
            let (a, b) = (rust_identifier(m), rust_identifier(&q.method));
            let params = format!("{}{}", args, q.args);
            let call = format!("{}{}", pass, q.pass);
            writeln!(
                out,
                r#"
                #[derive(Clone)] pub struct {pair}{{pub node:Model,pub {a}:{result},pub {b}:{other_ty}}}
                impl {name}LoadedNode for {pair}{{fn loaded_node(&self)->&Model{{&self.node}}}}
                impl<'r,'a> {name}Query<'r,'a>{{
                    pub async fn all_with_{method}(self{params})->anyhow::Result<Vec<{pair}>>{{
                        let primary=self.primary; let root=self.repo.graph_db(primary)?;
                    let nodes=self.all().await?;
                        let left=Self::load_{m}(root,primary,&nodes{pass},|q|q.all()).await?;
                        let right=Self::load_{other_method}(root,primary,&nodes{other_pass},|q|q.all()).await?;
                        Ok(nodes.into_iter().zip(left).zip(right).map(|((node,x),y)|{pair}{{node,{a}:{x},{b}:{y}}}).collect())
                    }}
                    pub async fn first_with_{method}(self{params})->anyhow::Result<Option<{pair}>>{{
                        Ok(self.cap(1).all_with_{method}({call}).await?.into_iter().next())
                    }}
                }}
            "#,
                other_ty = q.wrap(&format!("crate::model::{}Model", q.target)),
                other_method = q.method,
                other_pass = q.pass,
                x = p.take("x"),
                y = q.take("y"),
                call = &call[1..]
            )?;
        }
    }
    Ok(())
}

fn render_writes(
    out: &mut String,
    models: &[ModelSpec],
    spec: &ModelSpec,
    e: &ModelEdge,
    m: &str,
    t: &str,
) -> anyhow::Result<()> {
    if e.immutable {
        return Ok(());
    }
    if let Some(through) = &e.through {
        let j = resolve(models, &through.model)?;
        let join = &j.name;
        let src = rust_identifier(&through.source_ref_field);
        let dst = rust_identifier(&through.target_ref_field);
        let left = &through.source_field;
        let right = &through.target_field;
        let module = to_snake_case(join);
        let mut values = vec![];
        let mut complete = true;
        for f in &j.fields {
            let id = rust_identifier(&f.name);
            let expr = if &f.name == left {
                "self.".to_owned() + &src + ".clone()"
            } else if &f.name == right {
                format!("target.{dst}.clone()")
            } else if f.ty.starts_with("Option<") {
                "None".into()
            } else {
                complete = false;
                continue;
            };
            let expr = if f.ty.starts_with("Option<") && expr != "None" {
                format!("Some({expr})")
            } else {
                expr
            };
            values.push(format!("{id}:{expr}"));
        }
        let add = if complete {
            format!(
                "repo.insert(crate::model::{join}Model{{{}}}).await",
                values.join(",")
            )
        } else {
            let a = columns(j, &[left, right])?;
            format!(
                r#"repo.insert_edge({a}, vec![self.{src}.clone().into(),target.{dst}.clone().into()]).await"#
            )
        };
        writeln!(
            out,
            r#"
            impl Model{{
                pub async fn add_{m}(&self,target:&crate::model::{t}Model,repo:&crate::model::{join}Repository<'_>)->anyhow::Result<crate::model::{join}Model>{{{add}}}
                pub async fn remove_{m}(&self,target:&crate::model::{t}Model,repo:&crate::model::{join}Repository<'_>)->anyhow::Result<u64>{{
                    repo.delete_many().where_(super::{module}::{left}_eq(self.{src}.clone())).where_(super::{module}::{right}_eq(target.{dst}.clone())).exec().await
                }}
                pub async fn clear_{m}(&self,repo:&crate::model::{join}Repository<'_>)->anyhow::Result<u64>{{
                    repo.delete_many().where_(super::{module}::{left}_eq(self.{src}.clone())).exec().await
                }}
            }}
        "#
        )?;
        return Ok(());
    }
    if e.inverse_ref.is_some() {
        return Ok(());
    }
    let local = if e.storage_columns.len() > 1 {
        e.storage_columns.iter().collect::<Vec<_>>()
    } else {
        vec![&e.field]
    };
    let name = &spec.name;
    if local.iter().any(|key| {
        spec.primary_fields.contains(key)
            || spec.tenant.as_ref() == Some(*key)
            || spec.fields.iter().any(|f| &f.name == *key && f.immutable)
    }) {
        return Ok(());
    }
    let mut set = String::new();
    let mut clear = String::new();
    let mut nullable = true;
    for (key, remote) in local.iter().zip(e.ref_field.split(',')) {
        let id = rust_identifier(remote);
        write!(set, ".set_{key}(target.{id}.clone())")?;
        if spec
            .fields
            .iter()
            .any(|f| &f.name == *key && f.ty.starts_with("Option<"))
        {
            write!(clear, ".clear_{key}()")?;
        } else {
            nullable = false
        }
    }
    if nullable {
        let parts = local
            .iter()
            .map(|key| format!("{key}_is_not_null()"))
            .collect::<Vec<_>>()
            .join(",");
        writeln!(out,"pub fn has_{m}()->Predicate{{Predicate::All(vec![{parts}])}} pub fn not_has_{m}()->Predicate{{has_{m}().negate()}}")?;
    }
    if local.len() == 1 && local[0] == m {
        return Ok(());
    }
    writeln!(out,"impl<'r,'a> {name}UpdateMany<'r,'a>{{pub fn set_{m}(self,target:&crate::model::{t}Model)->Self{{self{set}}}")?;
    if nullable {
        writeln!(out, "pub fn clear_{m}(self)->Self{{self{clear}}}")?
    }
    out.push('}');
    Ok(())
}
