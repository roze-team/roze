use super::{DbErr, Entity, Sql, Value};

#[derive(Clone, Copy, Debug)]
pub enum Comparison {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    Contains,
    StartsWith,
    EndsWith,
    IContains,
    EqualFold,
}

#[derive(Clone, Debug)]
pub enum Predicate {
    Compare(&'static str, Comparison, Value),
    Keys(&'static [&'static str], Vec<Vec<Value>>),
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
}

pub(super) fn column<E: Entity>(sql: &Sql, name: &str) -> Result<String, DbErr> {
    if !E::COLUMNS.contains(&name) {
        return Err(DbErr::Custom(format!("unknown column {name}")));
    }
    Ok(sql.quote(name))
}

impl Predicate {
    pub fn negate(self) -> Self {
        Self::Not(Box::new(self))
    }
    pub(super) fn render<E: Entity>(&self, sql: &mut Sql) -> Result<String, DbErr> {
        use Comparison::*;
        match self {
            Self::All(parts) | Self::Any(parts) => {
                let all = matches!(self, Self::All(_));
                if parts.is_empty() {
                    return Ok(if all { "1=1" } else { "1=0" }.into());
                }
                let terms = parts
                    .iter()
                    .map(|p| p.render::<E>(sql))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(format!(
                    "({})",
                    terms.join(if all { " AND " } else { " OR " })
                ))
            }
            Self::Not(p) => Ok(format!("NOT ({})", p.render::<E>(sql)?)),
            Self::Compare(c, op, v) => {
                let name = column::<E>(sql, c)?;
                if v.is_null() {
                    return match op {
                        Eq => Ok(format!("{name} IS NULL")),
                        Ne => Ok(format!("{name} IS NOT NULL")),
                        _ => Err(DbErr::Custom("invalid NULL comparison".into())),
                    };
                }
                let operator = match op {
                    Eq => "=",
                    Ne => "<>",
                    Gt => ">",
                    Ge => ">=",
                    Lt => "<",
                    Le => "<=",
                    EqualFold => {
                        return Ok(format!("LOWER({name}) = LOWER({})", sql.bind(v.clone())))
                    }
                    Contains | StartsWith | EndsWith | IContains => {
                        let Value::Text(Some(s)) = v else {
                            return Err(DbErr::Custom("LIKE requires text".into()));
                        };
                        let mut pattern =
                            s.replace('!', "!!").replace('%', "!%").replace('_', "!_");
                        if !matches!(op, StartsWith) {
                            pattern.insert(0, '%')
                        }
                        if !matches!(op, EndsWith) {
                            pattern.push('%')
                        }
                        let param = sql.bind(pattern.into());
                        return Ok(if matches!(op, IContains) {
                            format!("LOWER({name}) LIKE LOWER({param}) ESCAPE '!'")
                        } else {
                            format!("{name} LIKE {param} ESCAPE '!'")
                        });
                    }
                };
                Ok(format!("{name} {operator} {}", sql.bind(v.clone())))
            }
            Self::Keys(cols, keys) => {
                let names = cols
                    .iter()
                    .map(|c| column::<E>(sql, c))
                    .collect::<Result<Vec<_>, _>>()?;
                if cols.is_empty() || keys.iter().any(|k| k.len() != cols.len()) {
                    return Err(DbErr::Custom("invalid key width".into()));
                }
                let tuples = keys
                    .iter()
                    .filter(|k| !k.iter().any(Value::is_null))
                    .map(|k| {
                        let values = k
                            .iter()
                            .map(|v| sql.bind(v.clone()))
                            .collect::<Vec<_>>()
                            .join(", ");
                        if cols.len() == 1 {
                            values
                        } else {
                            format!("({values})")
                        }
                    })
                    .collect::<Vec<_>>();
                if tuples.is_empty() {
                    return Ok("1=0".into());
                }
                let lhs = if names.len() == 1 {
                    names[0].clone()
                } else {
                    format!("({})", names.join(", "))
                };
                // A missing FK is a non-match, including under NOT.
                let present = names
                    .iter()
                    .map(|n| format!("{n} IS NOT NULL"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                Ok(format!("({present} AND {lhs} IN ({}))", tuples.join(", ")))
            }
        }
    }
}
