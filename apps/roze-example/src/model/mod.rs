#![allow(dead_code, unused_imports)]

pub mod user;
pub use user::{Model as UserModel, UserRepository};

use crate::svc::ServiceContext;

pub async fn configure_context(ctx: ServiceContext) -> anyhow::Result<ServiceContext> {
    Ok(ctx)
}
