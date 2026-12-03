use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use cachette_core::auth::{
    AuthorId, OidcClaims, OidcPolicy, Role, TenantId, TrustTier, evaluate_oidc_claims,
};
use cachette_core::protocol::OidcExchangeResponse;
use http::Uri;
use ring::signature::{self, RsaPublicKeyComponents, UnparsedPublicKey};
use serde::Deserialize;
use tokio::sync::Mutex;
use tokio::task;
use tracing::warn;
use ureq::Agent;

use crate::auth::{Auth, Identity};
use crate::routes::HttpError;
use crate::server::ServerError;

const JWKS_TTL: Duration = Duration::from_secs(300);
const REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const JWKS_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_JWT_BYTES: usize = 16 * 1024;
const MAX_JWKS_BYTES: u64 = 256 * 1024;

#[derive(Debug)]
pub(crate) struct Oidc {
    policy: OidcPolicy,
    agent: Agent,
    cache: Mutex<KeyCache>,
}

#[derive(Debug, Default)]
struct KeyCache {
    keys: Option<(Instant, Arc<Jwks>)>,
    last_fetch: Option<Instant>,
}

#[derive(Debug, Deserialize)]
struct Jwks {
    keys: Vec<Jwk>,
}

#[derive(Debug, Deserialize)]
struct Jwk {
    kid: String,
    kty: String,
    alg: Option<String>,
    #[serde(rename = "use")]
    usage: Option<String>,
    key_ops: Option<Vec<String>>,
    n: Option<String>,
    e: Option<String>,
    crv: Option<String>,
    x: Option<String>,
    y: Option<String>,
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: String,
    crit: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct Claims {
    #[serde(flatten)]
    oidc: OidcClaims,
    exp: u64,
    nbf: Option<u64>,
}

impl Oidc {
    pub(crate) fn new(policy: OidcPolicy) -> Result<Self, ServerError> {
        if policy.audience.is_empty()
            || policy.issuer.is_empty()
            || policy.token_ttl_secs == 0
            || Instant::now()
                .checked_add(Duration::from_secs(policy.token_ttl_secs))
                .is_none()
        {
            return Err(ServerError::Config("invalid OIDC policy"));
        }
        let jwks: Uri = policy
            .jwks_url
            .parse()
            .map_err(|_| ServerError::Config("invalid JWKS URL"))?;
        let host = jwks
            .host()
            .ok_or(ServerError::Config("missing JWKS host"))?;
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|addr| addr.is_loopback());
        if jwks.scheme_str() != Some("https") && !(jwks.scheme_str() == Some("http") && loopback) {
            return Err(ServerError::Config("JWKS requires HTTPS outside loopback"));
        }
        let agent = Agent::config_builder()
            .timeout_global(Some(JWKS_TIMEOUT))
            .max_redirects(0)
            .build()
            .into();
        Ok(Self {
            policy,
            agent,
            cache: Mutex::default(),
        })
    }

    pub(crate) async fn exchange(
        &self,
        jwt: &str,
        auth: &Auth,
    ) -> Result<OidcExchangeResponse, HttpError> {
        if jwt.len() > MAX_JWT_BYTES {
            return Err(HttpError::Unauthorized);
        }
        let (signed, sig) = jwt.rsplit_once('.').ok_or(HttpError::Unauthorized)?;
        let (head, claims) = signed.split_once('.').ok_or(HttpError::Unauthorized)?;
        let header: Header =
            serde_json::from_slice(&decode(head)?).map_err(|_| HttpError::Unauthorized)?;
        if header.kid.is_empty()
            || header.crit.is_some()
            || !matches!(header.alg.as_str(), "RS256" | "RS384" | "RS512" | "ES256")
        {
            return Err(HttpError::Unauthorized);
        }
        let keys = self.keys(&header.kid).await?;
        let key = keys
            .keys
            .iter()
            .find(|key| key.kid == header.kid)
            .ok_or(HttpError::Unauthorized)?;
        key.verify(&header.alg, signed.as_bytes(), &decode(sig)?)?;

        let claims: Claims =
            serde_json::from_slice(&decode(claims)?).map_err(|_| HttpError::Unauthorized)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| HttpError::Internal)?
            .as_secs();
        if claims.exp <= now || claims.nbf.is_some_and(|nbf| nbf > now) {
            return Err(HttpError::Unauthorized);
        }
        let mut tier = evaluate_oidc_claims(&claims.oidc, &self.policy)
            .map_err(|_| HttpError::Unauthorized)?;
        if !claims.oidc.ref_protected {
            tier = TrustTier::Swarm;
        }
        let repository = &claims.oidc.repository_id;
        if repository.is_empty() || !repository.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(HttpError::Unauthorized);
        }
        let name = format!("github-{repository}");
        let tenant = TenantId::new(&name).map_err(|_| HttpError::Unauthorized)?;
        let author = AuthorId::new(name).map_err(|_| HttpError::Unauthorized)?;
        let role = if tier == TrustTier::Blessed {
            Role::Blessed
        } else {
            Role::Swarm
        };
        let ttl = self.policy.token_ttl_secs;
        let token = auth.issue(
            Identity {
                tenant,
                author,
                role,
            },
            Duration::from_secs(ttl),
        )?;
        Ok(OidcExchangeResponse {
            token,
            role,
            tier,
            expires_in_secs: ttl,
        })
    }

    async fn keys(&self, kid: &str) -> Result<Arc<Jwks>, HttpError> {
        let mut cache = self.cache.lock().await;
        let now = Instant::now();
        let fresh = cache.keys.as_ref().filter(|(until, _)| *until > now);
        let recent = cache
            .last_fetch
            .is_some_and(|at| now.duration_since(at) < REFRESH_INTERVAL);
        if let Some((_, keys)) = fresh
            && (recent || keys.keys.iter().any(|key| key.kid == kid))
        {
            return Ok(Arc::clone(keys));
        }
        if recent {
            return Err(HttpError::Unavailable);
        }
        cache.last_fetch = Some(now);
        let url = self.policy.jwks_url.clone();
        let agent = self.agent.clone();
        let result = task::spawn_blocking(move || {
            agent
                .get(&url)
                .call()?
                .body_mut()
                .with_config()
                .limit(MAX_JWKS_BYTES)
                .read_json::<Jwks>()
        })
        .await
        .map_err(|_| HttpError::Internal)?;
        let keys = Arc::new(result.map_err(|error| {
            warn!(%error, "OIDC signing keys unavailable");
            HttpError::Unavailable
        })?);
        cache.keys = Some((Instant::now() + JWKS_TTL, Arc::clone(&keys)));
        Ok(keys)
    }
}

impl Jwk {
    fn verify(&self, alg: &str, message: &[u8], sig: &[u8]) -> Result<(), HttpError> {
        if self.alg.as_deref().is_some_and(|expected| expected != alg)
            || self.usage.as_deref().is_some_and(|usage| usage != "sig")
            || self
                .key_ops
                .as_ref()
                .is_some_and(|ops| !ops.iter().any(|op| op == "verify"))
        {
            return Err(HttpError::Unauthorized);
        }
        let result = match (self.kty.as_str(), alg) {
            ("RSA", "RS256" | "RS384" | "RS512") => {
                let algorithm = match alg {
                    "RS256" => &signature::RSA_PKCS1_2048_8192_SHA256,
                    "RS384" => &signature::RSA_PKCS1_2048_8192_SHA384,
                    _ => &signature::RSA_PKCS1_2048_8192_SHA512,
                };
                let n = decode(self.n.as_deref().ok_or(HttpError::Unauthorized)?)?;
                let e = decode(self.e.as_deref().ok_or(HttpError::Unauthorized)?)?;
                RsaPublicKeyComponents { n, e }.verify(algorithm, message, sig)
            }
            ("EC", "ES256") if self.crv.as_deref() == Some("P-256") => {
                let x = decode(self.x.as_deref().ok_or(HttpError::Unauthorized)?)?;
                let y = decode(self.y.as_deref().ok_or(HttpError::Unauthorized)?)?;
                if x.len() != 32 || y.len() != 32 {
                    return Err(HttpError::Unauthorized);
                }
                let mut point = [4; 65];
                point[1..33].copy_from_slice(&x);
                point[33..].copy_from_slice(&y);
                UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, point)
                    .verify(message, sig)
            }
            _ => return Err(HttpError::Unauthorized),
        };
        result.map_err(|_| HttpError::Unauthorized)
    }
}

fn decode(encoded: &str) -> Result<Vec<u8>, HttpError> {
    URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| HttpError::Unauthorized)
}
