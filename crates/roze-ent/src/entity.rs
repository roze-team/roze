use crate::{ConnectionTrait, DbBackend, DbErr, QueryResult, Statement, Value};
mod predicate;
pub use predicate::{Comparison, Predicate};
mod batch;
pub use batch::*;
use std::marker::PhantomData;

pub trait Entity: Sized + Send + Sync {
    const TABLE: &'static str;
    const SCHEMA: Option<&'static str> = None;
    const COLUMNS: &'static [&'static str];
    const PRIMARY: &'static [&'static str];
    const IMMUTABLE: &'static [&'static str] = &[];
    const TENANT: Option<&'static str> = None;
    /// Column, visible value and tombstone value.
    fn soft_delete() -> Option<(&'static str, Value, Value)> {
        None
    }
    fn values(&self) -> Vec<Value>;
    fn decode(row: &QueryResult) -> Result<Self, DbErr>;
    fn select() -> Select<Self> {
        Select::default()
    }
}

struct Sql {
    backend: DbBackend,
    values: Vec<Value>,
}
impl Sql {
    fn new(db: &dyn ConnectionTrait) -> Self {
        Self {
            backend: db.get_database_backend(),
            values: vec![],
        }
    }
    fn quote(&self, name: &str) -> String {
        let q = if self.backend == DbBackend::MySql {
            '`'
        } else {
            '"'
        };
        format!("{q}{}{q}", name.replace(q, &format!("{q}{q}")))
    }
    fn table<E: Entity>(&self) -> String {
        let table = self.quote(E::TABLE);
        match E::SCHEMA {
            Some(schema) => format!("{}.{table}", self.quote(schema)),
            None => table,
        }
    }
    fn bind(&mut self, value: Value) -> String {
        self.values.push(value);
        if self.backend == DbBackend::Postgres {
            format!("${}", self.values.len())
        } else {
            "?".into()
        }
    }
    fn finish(self, sql: String) -> Statement {
        Statement::from_sql_and_values(self.backend, sql, self.values)
    }
}

#[derive(Clone)]
pub struct Select<E> {
    predicates: Vec<Predicate>,
    order: Vec<(&'static str, bool)>,
    filters: Vec<(&'static str, Value)>,
    page: Option<(u64, u64)>,
    marker: PhantomData<E>,
}
impl<E> Default for Select<E> {
    fn default() -> Self {
        Self {
            filters: vec![],
            predicates: vec![],
            order: vec![],
            page: None,
            marker: PhantomData,
        }
    }
}
impl<E: Entity> Select<E> {
    pub fn eq(mut self, column: &'static str, value: impl Into<Value>) -> Self {
        self.filters.push((column, value.into()));
        self
    }
    pub fn where_(mut self, predicate: Predicate) -> Self {
        self.predicates.push(predicate);
        self
    }
    pub fn order_by(mut self, column: &'static str, descending: bool) -> Self {
        self.order.push((column, descending));
        self
    }
    pub fn limit(mut self, n: u64) -> Self {
        self.page = Some((self.page.unwrap_or_default().0, n));
        self
    }
    /// Bound terminal reads without widening an existing page or losing its offset.
    pub fn cap(mut self, max: u64) -> Self {
        let (offset, limit) = self.page.unwrap_or((0, max));
        self.page = Some((offset, limit.min(max)));
        self
    }
    pub fn offset(mut self, n: u64) -> Self {
        self.page = Some((n, self.page.map_or(i64::MAX as u64, |p| p.1)));
        self
    }
    pub fn page(mut self, offset: u64, limit: u64) -> Self {
        self.page = Some((offset, limit));
        self
    }
    fn scope(&self, sql: &mut Sql) -> Result<String, DbErr> {
        if let Some(tenant) = E::TENANT {
            if !self
                .filters
                .iter()
                .any(|(c, v)| *c == tenant && !v.is_null())
            {
                return Err(DbErr::Custom("tenant scope required".into()));
            }
        }
        let mut clauses = vec![];
        for (column, value) in self
            .filters
            .clone()
            .into_iter()
            .chain(E::soft_delete().map(|(c, v, _)| (c, v)))
        {
            if !E::COLUMNS.contains(&column) {
                return Err(DbErr::Custom(format!("unknown column {column}")));
            }
            let name = sql.quote(column);
            clauses.push(if value.is_null() {
                format!("{name} IS NULL")
            } else {
                format!("{name} = {}", sql.bind(value))
            });
        }
        for predicate in &self.predicates {
            clauses.push(predicate.render::<E>(sql)?)
        }
        Ok(if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        })
    }
    pub async fn all(&self, db: &dyn ConnectionTrait) -> Result<Vec<E>, DbErr> {
        let mut sql = Sql::new(db);
        let fields = E::COLUMNS
            .iter()
            .map(|c| sql.quote(c))
            .collect::<Vec<_>>()
            .join(", ");
        let mut query = format!(
            "SELECT {fields} FROM {}{}",
            sql.table::<E>(),
            self.scope(&mut sql)?
        );
        if !self.order.is_empty() {
            let order = self
                .order
                .iter()
                .map(|(name, desc)| {
                    Ok(format!(
                        "{} {}",
                        predicate::column::<E>(&sql, name)?,
                        if *desc { "DESC" } else { "ASC" }
                    ))
                })
                .collect::<Result<Vec<_>, DbErr>>()?;
            query.push_str(&format!(" ORDER BY {}", order.join(", ")));
        }
        if let Some((offset, limit)) = self.page {
            if self.order.is_empty() && !E::PRIMARY.is_empty() {
                query.push_str(&format!(
                    " ORDER BY {}",
                    E::PRIMARY
                        .iter()
                        .map(|c| sql.quote(c))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            query.push_str(&format!(" LIMIT {limit} OFFSET {offset}"));
        }
        db.query_all(sql.finish(query))
            .await?
            .iter()
            .map(E::decode)
            .collect()
    }
    pub async fn one(self, db: &dyn ConnectionTrait) -> Result<Option<E>, DbErr> {
        Ok(self.cap(1).all(db).await?.into_iter().next())
    }
    pub async fn count(&self, db: &dyn ConnectionTrait) -> Result<u64, DbErr> {
        let mut sql = Sql::new(db);
        let query = format!(
            "SELECT COUNT(*) AS n FROM {}{}",
            sql.table::<E>(),
            self.scope(&mut sql)?
        );
        let row = db
            .query_one(sql.finish(query))
            .await?
            .ok_or_else(|| DbErr::Custom("count returned no rows".into()))?;
        let n: i64 = row.try_get("n")?;
        u64::try_from(n).map_err(|_| DbErr::Custom("invalid row count".into()))
    }
    fn check_key(&self) -> Result<(), DbErr> {
        if E::PRIMARY.is_empty()
            || !E::PRIMARY
                .iter()
                .all(|key| self.filters.iter().any(|(c, v)| c == key && !v.is_null()))
        {
            return Err(DbErr::Custom("complete primary key required".into()));
        }
        Ok(())
    }
    pub async fn delete(&self, db: &dyn ConnectionTrait) -> Result<u64, DbErr> {
        self.check_key()?;
        self.delete_many(db).await
    }
    pub async fn delete_many(&self, db: &dyn ConnectionTrait) -> Result<u64, DbErr> {
        self.check_bulk_scope()?;
        let mut sql = Sql::new(db);
        let table = sql.table::<E>();
        let prefix = match E::soft_delete() {
            Some((c, _, v)) => format!("UPDATE {table} SET {} = {}", sql.quote(c), sql.bind(v)),
            None => format!("DELETE FROM {table}"),
        };
        let query = format!("{prefix}{}", self.scope(&mut sql)?);
        db.execute(sql.finish(query)).await
    }
}

pub async fn insert<E: Entity>(db: &dyn ConnectionTrait, row: &E) -> Result<u64, DbErr> {
    insert_many(db, std::slice::from_ref(row)).await
}

pub async fn update<E: Entity>(db: &dyn ConnectionTrait, row: &E) -> Result<u64, DbErr> {
    let mut sql = Sql::new(db);
    let mut scope = E::select();
    let mut assignments = vec![];
    let values = row.values();
    if values.len() != E::COLUMNS.len() {
        return Err(DbErr::Custom("invalid entity column count".into()));
    }
    for (&c, v) in E::COLUMNS.iter().zip(values) {
        if E::PRIMARY.contains(&c) || E::TENANT == Some(c) {
            scope = scope.eq(c, v)
        } else if !E::IMMUTABLE.contains(&c)
            && !E::soft_delete().is_some_and(|(name, _, _)| name == c)
        {
            assignments.push(format!("{} = {}", sql.quote(c), sql.bind(v)));
        }
    }
    scope.check_key()?;
    if assignments.is_empty() {
        return Err(DbErr::Custom("no mutable columns".into()));
    }
    let query = format!(
        "UPDATE {} SET {}{}",
        sql.table::<E>(),
        assignments.join(", "),
        scope.scope(&mut sql)?
    );
    db.execute(sql.finish(query)).await
}
