//! Batched relation traversal. The index stores root positions, not model copies.
use crate::{ConnectionTrait, DbErr, Entity, Predicate, Select, Value};
use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
};

#[derive(Clone, PartialEq)]
struct Key(Vec<Value>);
// Only non-null, finite, reflexive keys are admitted by key().
impl Eq for Key {}
impl Hash for Key {
    fn hash<H: Hasher>(&self, h: &mut H) {
        for v in &self.0 {
            std::mem::discriminant(v).hash(h);
            match v {
                Value::Text(x) => x.hash(h),
                Value::Int(x) => x.hash(h),
                Value::BigInt(x) => x.hash(h),
                Value::TinyInt(x) => x.hash(h),
                Value::SmallInt(x) => x.hash(h),
                Value::Unsigned(x) => x.hash(h),
                Value::BigIntArray(x) => x.hash(h),
                Value::TextArray(x) => x.hash(h),
                Value::Bytes(x) => x.hash(h),
                Value::Bool(x) => x.hash(h),
                Value::Decimal(x) => x.hash(h),
                Value::Date(x) => x.hash(h),
                Value::Time(x) => x.hash(h),
                Value::DateTime(x) => x.hash(h),
                Value::Timestamp(x) => x.hash(h),
                // Equality handles JSON structure and signed zero.
                Value::Float(_) | Value::Double(_) | Value::Json(_) => {}
            }
        }
    }
}
fn key<E: Entity>(row: &E, cols: &[&str]) -> Result<Option<Key>, DbErr> {
    let values = row.values();
    let mut parts = Vec::with_capacity(cols.len());
    for col in cols {
        let v = E::COLUMNS
            .iter()
            .position(|c| c == col)
            .and_then(|i| values.get(i))
            .ok_or_else(|| DbErr::Custom(format!("unknown edge column {col}")))?;
        if v.is_null() {
            return Ok(None);
        }
        if matches!(v, Value::Float(Some(n)) if !n.is_finite())
            || matches!(v,Value::Double(Some(n)) if !n.is_finite())
        {
            return Err(DbErr::Custom("non-finite edge key".into()));
        }
        parts.push(v.clone());
    }
    Ok(Some(Key(parts)))
}

pub struct Relation {
    positions: HashMap<Key, Vec<usize>>,
    columns: &'static [&'static str],
    roots: usize,
}
impl Relation {
    pub fn new<E: Entity>(
        rows: &[E],
        local: &[&str],
        remote: &'static [&'static str],
    ) -> Result<Self, DbErr> {
        if local.is_empty() || local.len() != remote.len() {
            return Err(DbErr::Custom("invalid relation key width".into()));
        }
        let mut positions = HashMap::<Key, Vec<usize>>::new();
        for (i, row) in rows.iter().enumerate() {
            if let Some(key) = key(row, local)? {
                positions.entry(key).or_default().push(i)
            }
        }
        Ok(Self {
            positions,
            columns: remote,
            roots: rows.len(),
        })
    }
    pub fn is_empty(&self) -> bool {
        self.positions.is_empty()
    }
    /// An edge read must see the same transaction snapshot as its root.
    pub fn check_source(
        root: &dyn ConnectionTrait,
        edge: &dyn ConnectionTrait,
    ) -> Result<(), DbErr> {
        match (root.transaction_ref(), edge.transaction_ref()) {
            (None, None) => Ok(()),
            (Some(a), Some(b)) if std::ptr::eq(a, b) => Ok(()),
            _ => Err(DbErr::Custom(
                "graph repositories must share one transaction".into(),
            )),
        }
    }
    pub fn predicate(&self) -> Predicate {
        Predicate::Keys(
            self.columns,
            self.positions.keys().map(|k| k.0.clone()).collect(),
        )
    }
    /// Follow the join table in either direction, retaining every originating root.
    pub async fn via<J: Entity>(
        self,
        db: &dyn ConnectionTrait,
        join: Select<J>,
        outgoing: &[&str],
        target: &'static [&'static str],
    ) -> Result<Self, DbErr> {
        if outgoing.len() != target.len() || target.is_empty() {
            return Err(DbErr::Custom("invalid join key width".into()));
        }
        let mut positions = HashMap::<Key, Vec<usize>>::new();
        if !self.positions.is_empty() {
            for row in join.where_(self.predicate()).all(db).await? {
                if let (Some(from), Some(to)) = (key(&row, self.columns)?, key(&row, outgoing)?) {
                    if let Some(indices) = self.positions.get(&from) {
                        positions.entry(to).or_default().extend(indices)
                    }
                }
            }
            for indices in positions.values_mut() {
                indices.sort_unstable();
                indices.dedup()
            }
        }
        Ok(Self {
            positions,
            columns: target,
            roots: self.roots,
        })
    }
    pub fn group<T: Clone, E: Entity>(
        &self,
        rows: Vec<T>,
        node: impl Fn(&T) -> &E,
    ) -> Result<Vec<Vec<T>>, DbErr> {
        let mut groups = vec![vec![]; self.roots];
        for row in rows {
            if let Some(key) = key(node(&row), self.columns)? {
                if let Some(indices) = self.positions.get(&key) {
                    for &i in indices {
                        groups[i].push(row.clone())
                    }
                }
            }
        }
        Ok(groups)
    }
}
