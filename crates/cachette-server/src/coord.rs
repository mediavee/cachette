use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use blake3::{Hash, hash};
use cachette_core::auth::{AuthorId, TenantId, TrustTier};
use cachette_core::key::ContentHash;
use cachette_core::protocol::{ClaimRequest, ClaimResponse};
use ring::rand::{SecureRandom, SystemRandom};
use serde::Serialize;

use crate::auth::Identity;
use crate::routes::HttpError;

const MAX_LEASE_SECS: u64 = 3_600;
const MAX_ACTIONS: usize = 65_536;
const RETAIN_ATTEMPT: Duration = Duration::from_secs(MAX_LEASE_SECS);

#[derive(Debug)]
pub(crate) struct Coordinator {
    state: Arc<Mutex<State>>,
    next_id: AtomicU64,
}

#[derive(Debug)]
struct State {
    actions: HashMap<Action, Slot>,
    sweep_at: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Action {
    tenant: TenantId,
    tier: TrustTier,
    key: ContentHash,
}

#[derive(Debug)]
struct Slot {
    lease: Option<Lease>,
    busy: Option<WriteKind>,
    retain_until: Instant,
}

#[derive(Debug)]
struct Lease {
    attempt_id: u64,
    token_hash: Hash,
    host: String,
    author: AuthorId,
    until: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteKind {
    Output,
    Verdict,
}

pub(crate) struct WriteLease<'a> {
    pub(crate) attempt_id: u64,
    pub(crate) token: &'a str,
}

#[derive(Debug)]
pub(crate) struct WriteGuard {
    state: Arc<Mutex<State>>,
    action: Action,
}

#[derive(Debug, Serialize)]
pub(crate) struct ClaimAnswer {
    #[serde(flatten)]
    pub(crate) response: ClaimResponse,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "attempt_id")]
    busy_attempt_id: Option<u64>,
}

impl Coordinator {
    pub(crate) fn new() -> Self {
        // An epoch-based starting point avoids recycling the first attempts after a restart.
        let seed = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        )
        .unwrap_or_default();
        Self {
            state: Arc::new(Mutex::new(State {
                actions: HashMap::new(),
                sweep_at: Instant::now(),
            })),
            next_id: AtomicU64::new(seed),
        }
    }

    pub(crate) fn claim_action(
        &self,
        identity: &Identity,
        request: ClaimRequest,
    ) -> Result<ClaimAnswer, HttpError> {
        let action = Action::new(identity, request.action_key)?;
        if request.host_id.is_empty()
            || request.host_id.len() > 256
            || request.task_name.len() > 256
        {
            return Err(HttpError::BadRequest("invalid host or task name"));
        }
        let seconds = request.lease_secs.clamp(1, MAX_LEASE_SECS);
        let mut random = [0; 32];
        SystemRandom::new()
            .fill(&mut random)
            .map_err(|_| HttpError::Internal)?;
        let mut state = self.state.lock().map_err(|_| HttpError::Internal)?;
        let now = Instant::now();
        state.sweep(now);
        if !state.actions.contains_key(&action) && state.actions.len() >= MAX_ACTIONS {
            return Err(HttpError::Unavailable);
        }
        let slot = state.actions.entry(action).or_insert(Slot {
            lease: None,
            busy: None,
            retain_until: now,
        });
        if let Some(lease) = slot.lease.as_ref()
            && (lease.until > now || slot.busy.is_some())
        {
            return Ok(ClaimAnswer {
                response: ClaimResponse::Busy {
                    holder_host_id: lease.host.clone(),
                    retry_after_ms: u64::try_from(
                        lease.until.saturating_duration_since(now).as_millis(),
                    )
                    .unwrap_or(u64::MAX)
                    .clamp(100, 1_000),
                },
                busy_attempt_id: Some(lease.attempt_id),
            });
        }
        if slot.busy.is_some() {
            return Err(HttpError::Conflict);
        }
        let attempt_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let lease_token = Hash::from_bytes(random).to_hex().to_string();
        let until = now + Duration::from_secs(seconds);
        slot.lease = Some(Lease {
            attempt_id,
            token_hash: hash(lease_token.as_bytes()),
            host: request.host_id,
            author: identity.author.clone(),
            until,
        });
        slot.retain_until = until + RETAIN_ATTEMPT;
        Ok(ClaimAnswer {
            response: ClaimResponse::Granted {
                attempt_id,
                lease_secs: seconds,
                lease_token,
            },
            busy_attempt_id: None,
        })
    }

    pub(crate) fn begin_write(
        &self,
        identity: &Identity,
        key: ContentHash,
        attempt: Option<WriteLease<'_>>,
        host: Option<&str>,
        kind: WriteKind,
    ) -> Result<WriteGuard, HttpError> {
        let action = Action::new(identity, key)?;
        let mut state = self.state.lock().map_err(|_| HttpError::Internal)?;
        let now = Instant::now();
        state.sweep(now);
        if !state.actions.contains_key(&action) && state.actions.len() >= MAX_ACTIONS {
            return Err(HttpError::Unavailable);
        }
        let slot = state.actions.entry(action.clone()).or_insert(Slot {
            lease: None,
            busy: None,
            retain_until: now,
        });
        let allowed = match attempt {
            Some(attempt) => slot.lease.as_ref().is_some_and(|lease| {
                lease.attempt_id == attempt.attempt_id
                    && lease.until > now
                    && lease.author == identity.author
                    && host.is_none_or(|host| lease.host == host)
                    && lease.token_hash == hash(attempt.token.as_bytes())
            }),
            None => kind == WriteKind::Verdict && slot.retain_until <= now,
        };
        if slot.busy.is_some() || !allowed {
            return Err(HttpError::Conflict);
        }
        slot.busy = Some(kind);
        Ok(WriteGuard {
            state: Arc::clone(&self.state),
            action,
        })
    }
}

impl State {
    fn sweep(&mut self, now: Instant) {
        if now >= self.sweep_at {
            self.actions
                .retain(|_, slot| slot.busy.is_some() || slot.retain_until > now);
            self.sweep_at = now + Duration::from_secs(30);
        }
    }
}

impl ClaimAnswer {
    pub(crate) fn cached(verdict: cachette_core::action::ActionVerdict) -> Self {
        Self {
            response: ClaimResponse::Cached { verdict },
            busy_attempt_id: None,
        }
    }
}

impl WriteGuard {
    pub(crate) fn completed(&self) -> Result<(), HttpError> {
        let mut state = self.state.lock().map_err(|_| HttpError::Internal)?;
        if let Some(slot) = state.actions.get_mut(&self.action) {
            slot.lease = None;
        }
        Ok(())
    }
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.lock()
            && let Some(slot) = state.actions.get_mut(&self.action)
        {
            if slot.retain_until <= Instant::now() && slot.lease.is_none() {
                state.actions.remove(&self.action);
            } else {
                slot.busy = None;
            }
        }
    }
}

impl Action {
    fn new(identity: &Identity, key: ContentHash) -> Result<Self, HttpError> {
        let tier = identity.role.write_tier().ok_or(HttpError::Forbidden)?;
        Ok(Self {
            tenant: identity.tenant.clone(),
            tier,
            key,
        })
    }
}
