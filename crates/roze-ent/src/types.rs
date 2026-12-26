#![cfg_attr(
    not(any(feature = "mysql", feature = "postgres", feature = "sqlite")),
    allow(unused_imports, unused_variables, unused_macros, unreachable_code)
)]
use crate::{DbErr, Decode, QueryResult, Value};
use rust_decimal::Decimal;
use sqlx::Row;

macro_rules! unsigned {
    ($($ty:ty),+) => {$(
        impl From<$ty> for Value {fn from(v:$ty)->Self {Self::Unsigned(Some(v.into()))}}
        impl From<Option<$ty>> for Value {fn from(v:Option<$ty>)->Self {Self::Unsigned(v.map(Into::into))}}
        impl Decode for Option<$ty> {
            fn decode(row:&QueryResult,name:&str)->Result<Self,DbErr>{
                let value:Option<i64>=match *row {
                    #[cfg(feature="mysql")] QueryResult::MySql(ref r)=>return Ok(r.try_get(name)?),
                    #[cfg(feature="postgres")] QueryResult::Postgres(ref r)=>match r.try_get::<Option<i64>,_>(name){
                        Ok(x)=>x,Err(_)=>r.try_get::<Option<i32>,_>(name)?.map(i64::from)
                    },
                    #[cfg(feature="sqlite")] QueryResult::Sqlite(ref r)=>r.try_get(name)?,
                };
                value.map(<$ty>::try_from).transpose().map_err(|_|DbErr::Custom(format!("out of range: {name}")))
            }
        }
        impl Decode for $ty {
            fn decode(row:&QueryResult,name:&str)->Result<Self,DbErr>{
                Option::<$ty>::decode(row,name)?.ok_or_else(||DbErr::Custom(format!("unexpected NULL: {name}")))
            }
        }
    )+}
}
unsigned!(u8, u16, u32, u64);
impl From<Decimal> for Value {
    fn from(v: Decimal) -> Self {
        Self::Decimal(Some(v))
    }
}
impl From<Option<Decimal>> for Value {
    fn from(v: Option<Decimal>) -> Self {
        Self::Decimal(v)
    }
}
impl Decode for Option<Decimal> {
    fn decode(row: &QueryResult, name: &str) -> Result<Self, DbErr> {
        Ok(match *row {
            #[cfg(feature = "mysql")]
            QueryResult::MySql(ref r) => r.try_get(name)?,
            #[cfg(feature = "postgres")]
            QueryResult::Postgres(ref r) => r.try_get(name)?,
            #[cfg(feature = "sqlite")]
            QueryResult::Sqlite(ref r) => r
                .try_get::<Option<String>, _>(name)?
                .map(|s| s.parse())
                .transpose()
                .map_err(|_| DbErr::Custom(format!("invalid decimal: {name}")))?,
        })
    }
}
impl Decode for Decimal {
    fn decode(row: &QueryResult, name: &str) -> Result<Self, DbErr> {
        Option::<Decimal>::decode(row, name)?
            .ok_or_else(|| DbErr::Custom(format!("unexpected NULL: {name}")))
    }
}
