use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE, URL_SAFE_NO_PAD};
use blake3::{Hash, hash};
use cachette_core::auth::{AuthorId, Role, TenantId};
use ring::hmac::{self, HMAC_SHA256, Key, Tag};
use ring::rand::{SecureRandom, SystemRandom};

use crate::config::TokenConfig;
use crate::routes::HttpError;
use crate::server::ServerError;

const MAX_EPHEMERAL_TOKENS: usize = 65_536;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity {
    pub(crate) tenant: TenantId,
    pub(crate) author: AuthorId,
    pub(crate) role: Role,
}

struct StaticToken {
    identity: Identity,
    tag: Tag,
}

#[derive(Debug)]
struct Issued {
    identity: Identity,
    until: Instant,
}

pub(crate) struct Auth {
    key: Key,
    tokens: Vec<StaticToken>,
    ephemeral: RwLock<HashMap<Hash, Issued>>,
}

impl fmt::Debug for Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Auth")
            .field("static_token_count", &self.tokens.len())
            .finish_non_exhaustive()
    }
}

impl Auth {
    pub(crate) fn new(tokens: Vec<TokenConfig>) -> Result<Self, ServerError> {
        let key =
            Key::generate(HMAC_SHA256, &SystemRandom::new()).map_err(|_| ServerError::Random)?;
        let mut names = HashSet::new();
        let mut seen = HashSet::new();
        let mut credentials = Vec::with_capacity(tokens.len());
        for TokenConfig {
            name,
            tenant,
            author,
            role,
            secret,
        } in tokens
        {
            if name.is_empty()
                || secret.is_empty()
                || secret.bytes().any(|b| b.is_ascii_whitespace())
                || !names.insert(name)
                || !seen.insert(hash(secret.as_bytes()))
            {
                return Err(ServerError::Config("invalid or duplicate static token"));
            }
            credentials.push(StaticToken {
                identity: Identity {
                    tenant,
                    author,
                    role,
                },
                tag: hmac::sign(&key, secret.as_bytes()),
            });
        }
        Ok(Self {
            key,
            tokens: credentials,
            ephemeral: RwLock::new(HashMap::new()),
        })
    }

    pub(crate) fn authenticate(&self, headers: &HeaderMap) -> Result<Identity, HttpError> {
        let mut headers = headers.get_all(AUTHORIZATION).iter();
        let header = headers
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or(HttpError::Unauthorized)?;
        if headers.next().is_some() {
            return Err(HttpError::Unauthorized);
        }
        let (scheme, value) = header.split_once(' ').ok_or(HttpError::Unauthorized)?;
        let identity = if scheme.eq_ignore_ascii_case("bearer") {
            self.find(value.as_bytes())?
        } else if scheme.eq_ignore_ascii_case("basic") {
            let decoded = STANDARD
                .decode(value)
                .or_else(|_| decode_url(value.as_bytes()))
                .map_err(|_| HttpError::Unauthorized)?;
            let colon = decoded
                .iter()
                .position(|&byte| byte == b':')
                .ok_or(HttpError::Unauthorized)?;
            let password = &decoded[colon + 1..];
            match self.find(password)? {
                Some(identity) => Some(identity),
                None => match decode_url(password) {
                    Ok(raw) => self.find(&raw)?,
                    Err(_) => None,
                },
            }
        } else {
            None
        };
        identity.ok_or(HttpError::Unauthorized)
    }

    fn find(&self, secret: &[u8]) -> Result<Option<Identity>, HttpError> {
        let mut identity = None;
        for token in &self.tokens {
            if hmac::verify(&self.key, secret, token.tag.as_ref()).is_ok() {
                identity = Some(token.identity.clone());
            }
        }
        if identity.is_none() {
            let digest = hash(secret);
            let expired = {
                let issued = self.ephemeral.read().map_err(|_| HttpError::Internal)?;
                match issued.get(&digest) {
                    Some(token) if token.until > Instant::now() => {
                        return Ok(Some(token.identity.clone()));
                    }
                    Some(_) => true,
                    None => false,
                }
            };
            if expired {
                let mut issued = self.ephemeral.write().map_err(|_| HttpError::Internal)?;
                if issued
                    .get(&digest)
                    .is_some_and(|token| token.until <= Instant::now())
                {
                    issued.remove(&digest);
                }
            }
        }
        Ok(identity)
    }

    pub(crate) fn issue(&self, identity: Identity, ttl: Duration) -> Result<String, HttpError> {
        let now = Instant::now();
        let until = now.checked_add(ttl).ok_or(HttpError::Internal)?;
        let mut random = [0; 32];
        SystemRandom::new()
            .fill(&mut random)
            .map_err(|_| HttpError::Internal)?;
        let token = URL_SAFE_NO_PAD.encode(random);
        let mut issued = self.ephemeral.write().map_err(|_| HttpError::Internal)?;
        if issued.len() >= MAX_EPHEMERAL_TOKENS {
            issued.retain(|_, entry| entry.until > now);
            if issued.len() >= MAX_EPHEMERAL_TOKENS {
                return Err(HttpError::Unavailable);
            }
        }
        issued.insert(hash(token.as_bytes()), Issued { identity, until });
        Ok(token)
    }
}

fn decode_url(bytes: &[u8]) -> Result<Vec<u8>, base64::DecodeError> {
    URL_SAFE_NO_PAD
        .decode(bytes)
        .or_else(|_| URL_SAFE.decode(bytes))
}
