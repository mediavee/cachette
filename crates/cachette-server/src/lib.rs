//! Multi-protocol HTTP cache server, GitHub OIDC exchange and cross-host action coordination.

mod auth;
mod config;
mod coord;
mod metrics;
mod oidc;
mod routes;
mod server;

pub use config::{ServerConfig, TlsConfig, TokenConfig};
pub use server::{RunningServer, ServerError, ServerHandle};
