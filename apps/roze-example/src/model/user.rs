#![allow(dead_code, unused_imports)]

use roze_ent::{DatabaseConnection, Entity};
use serde::{Deserialize, Serialize};
use std::time::Duration;

use crate::svc::ServiceContext;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Model {
    pub id: i64,
    pub username: String,
    pub password: String,
    pub created_at: i64,
}

impl Entity for Model {
    const TABLE: &'static str = "users";
    const COLUMNS: &'static [&'static str] = &["id", "username", "password", "created_at"];
    const PRIMARY: &'static [&'static str] = &["id"];
    fn values(&self) -> Vec<roze_ent::Value> {
        vec![
            self.id.into(),
            self.username.clone().into(),
            self.password.clone().into(),
            self.created_at.into(),
        ]
    }
    fn decode(row: &roze_ent::QueryResult) -> Result<Self, roze_ent::DbErr> {
        Ok(Self {
            id: row.try_get("id")?,
            username: row.try_get("username")?,
            password: row.try_get("password")?,
            created_at: row.try_get("created_at")?,
        })
    }
}

pub struct UserRepository<'a> {
    ctx: &'a ServiceContext,
}

impl<'a> UserRepository<'a> {
    pub fn new(ctx: &'a ServiceContext) -> Self {
        Self { ctx }
    }

    fn read_db(&self) -> anyhow::Result<&DatabaseConnection> {
        self.ctx.read_db()
    }

    fn write_db(&self) -> anyhow::Result<&DatabaseConnection> {
        self.ctx.write_db()
    }

    pub fn table_name() -> &'static str {
        "users"
    }

    pub async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Model>> {
        let db = self.read_db()?;
        Ok(Model::select().eq("id", id).one(db).await?)
    }

    pub async fn find_by_id_primary(&self, id: i64) -> anyhow::Result<Option<Model>> {
        let db = self.write_db()?;
        Ok(Model::select().eq("id", id).one(db).await?)
    }

    pub async fn list(&self) -> anyhow::Result<Vec<Model>> {
        let db = self.read_db()?;
        Ok(Model::select().all(db).await?)
    }

    pub async fn insert(&self, model: Model) -> anyhow::Result<Model> {
        let db = self.write_db()?;
        roze_ent::insert(db, &model).await?;
        self.invalidate_cache(model.id).await?;
        Ok(model)
    }

    pub async fn update(&self, model: Model) -> anyhow::Result<Model> {
        let db = self.write_db()?;
        roze_ent::update(db, &model).await?;
        self.invalidate_cache(model.id).await?;
        Ok(model)
    }

    pub async fn delete_by_id(&self, id: i64) -> anyhow::Result<u64> {
        let db = self.write_db()?;
        let result = Model::select().eq("id", id).delete(db).await?;
        self.invalidate_cache(id).await?;
        Ok(result)
    }

    fn cache_key(&self, id: i64) -> String {
        format!("{}:{}", Self::table_name(), id)
    }

    async fn invalidate_cache(&self, id: i64) -> anyhow::Result<()> {
        if let Some(cache) = self.ctx.cache.as_ref() {
            let key = self.cache_key(id);
            cache.del(&key).await?;
        }
        Ok(())
    }

    pub async fn cached_find_by_id(&self, id: i64) -> anyhow::Result<Option<Model>> {
        if let Some(cache) = self.ctx.cache.as_ref() {
            let key = self.cache_key(id);
            let ttl = Duration::from_secs(300);
            let negative_ttl = Duration::from_secs((300 / 6).clamp(5, 60));
            return cache
                .get_or_set_json_option(&key, Some(ttl), Some(negative_ttl), || async {
                    self.find_by_id(id).await
                })
                .await;
        }

        self.find_by_id(id).await
    }
}
