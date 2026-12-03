use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use cachette_core::auth::{AuthorId, OidcPolicy, Role, TenantId};
use cachette_store::StoreConfig;
use serde::Deserialize;

/// A static credential. The tenant and author are assigned on the server.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    /// Unique operator-facing credential name.
    pub name: String,
    /// Tenant namespace assigned to requests using this credential.
    pub tenant: TenantId,
    /// Author assigned to newly stored swarm objects.
    pub author: AuthorId,
    /// Access level granted by this credential.
    pub role: Role,
    /// Bearer token or WebDAV/Gradle Basic password.
    pub secret: String,
}

impl fmt::Debug for TokenConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenConfig")
            .field("name", &self.name)
            .field("tenant", &self.tenant)
            .field("author", &self.author)
            .field("role", &self.role)
            .finish_non_exhaustive()
    }
}

/// Paths to a PEM certificate chain and its private key.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// PEM certificate chain, starting with the leaf certificate.
    pub cert_path: PathBuf,
    /// PEM private key matching the leaf certificate.
    pub key_path: PathBuf,
}

/// HTTP listener, authentication and cache limits.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    /// Bind address. Port zero requests an available port.
    pub listen_addr: SocketAddr,
    /// Disk store location and limits.
    pub store: StoreConfig,
    /// Static credentials accepted by HTTP endpoints.
    pub tokens: Vec<TokenConfig>,
    /// Optional GitHub OIDC exchange policy. Tenants are named `github-<repository_id>`.
    pub oidc: Option<OidcPolicy>,
    /// Optional TLS credentials. Without them the listener serves cleartext HTTP.
    pub tls: Option<TlsConfig>,
    /// Maximum accepted TCP connections, including handshakes.
    pub max_connections: usize,
    /// Maximum concurrent cache requests and streamed responses.
    pub max_concurrent_transfers: usize,
    /// Maximum Hyper HTTP/1 connection buffer size in bytes.
    pub http1_max_buf_size: usize,
    /// Deadline for request handlers and transfer body reads.
    pub request_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 8080)),
            store: StoreConfig::default(),
            tokens: Vec::new(),
            oidc: None,
            tls: None,
            max_connections: 256,
            max_concurrent_transfers: 64,
            http1_max_buf_size: 64 * 1024,
            request_timeout: Duration::from_secs(120),
        }
    }
}
