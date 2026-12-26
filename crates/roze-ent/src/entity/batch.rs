use super::{predicate, ConnectionTrait, DbBackend, DbErr, Entity, Select, Sql, Value};

#[derive(Clone, Debug)]
pub enum Change {
    Set(&'static str, Value),
    Add(&'static str, Value),
    Subtract(&'static str, Value),
}
impl Change {
    pub fn column(&self) -> &'static str {
        match self {
            Self::Set(c, _) | Self::Add(c, _) | Self::Subtract(c, _) => c,
        }
    }
}
impl<E: Entity> Select<E> {
    pub(super) fn check_bulk_scope(&self) -> Result<(), DbErr> {
        if self.page.is_some() || !self.order.is_empty() {
            return Err(DbErr::Custom(
                "bulk writes do not accept order or pagination".into(),
            ));
        }
        Ok(())
    }
    pub async fn update_many(
        &self,
        db: &dyn ConnectionTrait,
        changes: &[Change],
    ) -> Result<u64, DbErr> {
        self.check_bulk_scope()?;
        if changes.is_empty() {
            return Err(DbErr::Custom("empty update".into()));
        }
        let mut sql = Sql::new(db);
        let mut sets = vec![];
        for (index, change) in changes.iter().enumerate() {
            let c = change.column();
            if E::PRIMARY.contains(&c)
                || E::TENANT == Some(c)
                || E::IMMUTABLE.contains(&c)
                || E::soft_delete().is_some_and(|(n, _, _)| n == c)
            {
                return Err(DbErr::Custom(format!("protected column {c}")));
            }
            if changes[..index].iter().any(|v| v.column() == c) {
                return Err(DbErr::Custom(format!("duplicate assignment for {c}")));
            }
            let name = predicate::column::<E>(&sql, c)?;
            let rhs = match change {
                Change::Set(_, v) => sql.bind(v.clone()),
                Change::Add(_, v) => format!("{name} + {}", sql.bind(v.clone())),
                Change::Subtract(_, v) => format!("{name} - {}", sql.bind(v.clone())),
            };
            sets.push(format!("{name} = {rhs}"));
        }
        let text = format!(
            "UPDATE {} SET {}{}",
            sql.table::<E>(),
            sets.join(", "),
            self.scope(&mut sql)?
        );
        db.execute(sql.finish(text)).await
    }
}

/// One statement per batch: a constraint violation cannot commit an earlier chunk.
pub async fn insert_many<E: Entity>(db: &dyn ConnectionTrait, rows: &[E]) -> Result<u64, DbErr> {
    write_rows(db, rows, false).await
}
pub async fn upsert_many<E: Entity>(db: &dyn ConnectionTrait, rows: &[E]) -> Result<u64, DbErr> {
    write_rows(db, rows, true).await
}
async fn write_rows<E: Entity>(
    db: &dyn ConnectionTrait,
    rows: &[E],
    upsert: bool,
) -> Result<u64, DbErr> {
    if rows.is_empty() {
        return Ok(0);
    }
    let mut sql = Sql::new(db);
    let mut tuples = Vec::with_capacity(rows.len());
    for row in rows {
        let values = row.values();
        if values.is_empty() || values.len() != E::COLUMNS.len() {
            return Err(DbErr::Custom("invalid entity column count".into()));
        }
        if let Some(tenant) = E::TENANT {
            if !E::COLUMNS
                .iter()
                .zip(&values)
                .any(|(&c, v)| c == tenant && !v.is_null())
            {
                return Err(DbErr::Custom("tenant scope required".into()));
            }
        }
        if upsert
            && E::PRIMARY.iter().any(|pk| {
                !E::COLUMNS
                    .iter()
                    .zip(&values)
                    .any(|(c, v)| c == pk && !v.is_null())
            })
        {
            return Err(DbErr::Custom(
                "upsert requires complete primary keys".into(),
            ));
        }
        let args = values
            .into_iter()
            .map(|v| sql.bind(v))
            .collect::<Vec<_>>()
            .join(", ");
        tuples.push(format!("({args})"));
    }
    let fields = E::COLUMNS
        .iter()
        .map(|c| sql.quote(c))
        .collect::<Vec<_>>()
        .join(", ");
    let mut text = format!(
        "INSERT INTO {} ({fields}) VALUES {}",
        sql.table::<E>(),
        tuples.join(", ")
    );
    if upsert {
        if E::PRIMARY.is_empty() {
            return Err(DbErr::Custom("upsert requires a primary key".into()));
        }
        let mysql = sql.backend == DbBackend::MySql;
        let fields = E::COLUMNS
            .iter()
            .copied()
            .filter(|c| {
                !E::PRIMARY.contains(c)
                    && !E::IMMUTABLE.contains(c)
                    && E::TENANT != Some(*c)
                    && !E::soft_delete().is_some_and(|(n, _, _)| n == *c)
            })
            .map(|c| {
                let n = sql.quote(c);
                if !mysql {
                    return format!("{n} = excluded.{n}");
                }
                // ON DUPLICATE KEY also matches secondary unique indexes. A clash
                // on a different primary key or tenant cannot authorize a write.
                let mut guard = E::PRIMARY
                    .iter()
                    .copied()
                    .chain(E::TENANT)
                    .map(|key| {
                        let key = sql.quote(key);
                        format!("{key} = VALUES({key})")
                    })
                    .collect::<Vec<_>>();
                if let Some((col, visible, _)) = E::soft_delete() {
                    let col = sql.quote(col);
                    guard.push(if visible.is_null() {
                        format!("{col} IS NULL")
                    } else {
                        format!("{col} = {}", sql.bind(visible))
                    });
                }
                format!("{n} = IF({}, VALUES({n}), {n})", guard.join(" AND "))
            })
            .collect::<Vec<_>>();
        if fields.is_empty() {
            return Err(DbErr::Custom("upsert requires a mutable field".into()));
        }
        if mysql {
            text.push_str(" ON DUPLICATE KEY UPDATE ")
        } else {
            let key = E::PRIMARY
                .iter()
                .map(|c| sql.quote(c))
                .collect::<Vec<_>>()
                .join(", ");
            text.push_str(&format!(" ON CONFLICT ({key}) DO UPDATE SET "));
        }
        text.push_str(&fields.join(", "));
        if !mysql {
            let mut scope = vec![];
            let table = sql.quote(E::TABLE);
            if let Some(c) = E::TENANT {
                let c = sql.quote(c);
                scope.push(format!("{table}.{c} = excluded.{c}"))
            }
            if let Some((c, v, _)) = E::soft_delete() {
                let c = sql.quote(c);
                scope.push(if v.is_null() {
                    format!("{table}.{c} IS NULL")
                } else {
                    format!("{table}.{c} = {}", sql.bind(v))
                })
            }
            if !scope.is_empty() {
                text.push_str(&format!(" WHERE {}", scope.join(" AND ")))
            }
        }
    }
    db.execute(sql.finish(text)).await
}

/// Insert a join row with database defaults for additional fields.
pub async fn insert_columns<E: Entity>(
    db: &dyn ConnectionTrait,
    columns: &[&str],
    values: Vec<Value>,
) -> Result<u64, DbErr> {
    if columns
        .iter()
        .enumerate()
        .any(|(i, c)| columns[..i].contains(c))
    {
        return Err(DbErr::Custom("duplicate insert column".into()));
    }
    if columns.is_empty() || columns.len() != values.len() {
        return Err(DbErr::Custom("invalid insert width".into()));
    }
    if let Some(tenant) = E::TENANT {
        if !columns
            .iter()
            .zip(&values)
            .any(|(&c, v)| c == tenant && !v.is_null())
        {
            return Err(DbErr::Custom("tenant scope required".into()));
        }
    }
    let mut sql = Sql::new(db);
    let fields = columns
        .iter()
        .map(|c| predicate::column::<E>(&sql, c))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let args = values
        .into_iter()
        .map(|v| sql.bind(v))
        .collect::<Vec<_>>()
        .join(", ");
    let text = format!(
        "INSERT INTO {} ({fields}) VALUES ({args})",
        sql.table::<E>()
    );
    db.execute(sql.finish(text)).await
}
