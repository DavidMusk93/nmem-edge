pub mod auth;
pub mod config;
pub mod contract;
pub mod mcp;
pub mod migration;
pub mod observability;
pub mod operator;
pub mod shadow;
pub mod store;
pub mod sync;
pub mod tools;

pub const BUILD_REVISION: &str = match option_env!("NMEM_EDGE_BUILD_REVISION") {
    Some(revision) => revision,
    None => "dev",
};
