use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cachette_core::auth::{AuthorId, TenantId, TrustTier};
use cachette_core::key::ContentHash;
use cachette_core::protocol::{ClaimRequest, ClaimResponse, LineageSpec, SupersedeApiRequest};
use serde::{Deserialize, Serialize};

use crate::auth::Identity;
use crate::routes::HttpError;

const MAX_LEASE_SECS: u64 = 3_600;
const MAX_ACTIONS: usize = 65_536;
const MAX_LINEAGES: usize = 65_536;
const MAX_SUBSCRIPTIONS: usize = 256;
const RETAIN_ATTEMPT: Duration = Duration::from_secs(MAX_LEASE_SECS);

#[derive(Debug)]
pub(crate) struct Coordinator {
    state: Arc<Mutex<State>>,
    next_id: AtomicU64,
}

#[derive(Debug)]
struct State {
    actions: HashMap<Action, Slot>,
    generations: HashMap<Scope, u64>,
    protected: HashSet<Scope>,
    sweep_at: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Action {
    tenant: TenantId,
    tier: TrustTier,
    key: ContentHash,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Scope {
    tenant: TenantId,
    tier: TrustTier,
    repo: String,
    lineage: String,
    task: Option<String>,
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
    host: String,
    author: AuthorId,
    until: Instant,
    subscribers: HashSet<Subscriber>,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Subscriber {
    author: AuthorId,
    host: String,
    lineage: Option<LineageSpec>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteKind {
    Output,
    Verdict,
}

#[derive(Debug)]
pub(crate) struct WriteGuard {
    state: Arc<Mutex<State>>,
    action: Action,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ClaimBody {
    #[serde(flatten)]
    pub(crate) request: ClaimRequest,
    pub(crate) lineage: Option<LineageSpec>,
}

#[derive(Debug, Serialize)]
pub(crate) struct ClaimAnswer {
    #[serde(flatten)]
    pub(crate) response: ClaimResponse,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "attempt_id")]
    busy_attempt_id: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SupersedeAnswer {
    removed_subscriptions: usize,
    invalidated_attempts: usize,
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
                generations: HashMap::new(),
                protected: HashSet::new(),
                sweep_at: Instant::now(),
            })),
            next_id: AtomicU64::new(seed),
        }
    }

    pub(crate) fn claim_action(
        &self,
        identity: &Identity,
        claim: ClaimBody,
    ) -> Result<ClaimAnswer, HttpError> {
        let ClaimBody { request, lineage } = claim;
        let action = Action::new(identity, request.action_key)?;
        let now = Instant::now();
        if request.host_id.is_empty()
            || request.host_id.len() > 256
            || request.task_name.len() > 256
        {
            return Err(HttpError::BadRequest("invalid host or task name"));
        }
        let seconds = request.lease_secs.clamp(1, MAX_LEASE_SECS);
        let mut state = self.state.lock().map_err(|_| HttpError::Internal)?;
        if now >= state.sweep_at {
            state
                .actions
                .retain(|_, slot| slot.busy.is_some() || slot.retain_until > now);
            state.sweep_at = now + Duration::from_secs(30);
        }
        if let Some(lineage) = &lineage {
            if !valid_lineage(&lineage.repo, &lineage.lineage, Some(&lineage.task))
                || lineage.task != request.task_name
            {
                return Err(HttpError::BadRequest("invalid claim lineage"));
            }
            let scope = Scope::lineage(&action, lineage);
            if state
                .generations
                .iter()
                .any(|(other, generation)| other.covers(&scope) && lineage.generation < *generation)
            {
                return Err(HttpError::Conflict);
            }
            if !state.generations.contains_key(&scope) && state.generations.len() >= MAX_LINEAGES {
                return Err(HttpError::Unavailable);
            }
            if lineage.protected_ref {
                state.protected.insert(scope.clone());
            }
            state
                .generations
                .entry(scope)
                .and_modify(|seen| *seen = (*seen).max(lineage.generation))
                .or_insert(lineage.generation);
        }
        if !state.actions.contains_key(&action) && state.actions.len() >= MAX_ACTIONS {
            return Err(HttpError::Unavailable);
        }
        let slot = state.actions.entry(action).or_insert(Slot {
            lease: None,
            busy: None,
            retain_until: now,
        });
        let subscriber = Subscriber {
            author: identity.author.clone(),
            host: request.host_id.clone(),
            lineage,
        };
        if let Some(lease) = slot.lease.as_mut()
            && (lease.until > now || slot.busy.is_some())
        {
            if lease.subscribers.len() < MAX_SUBSCRIPTIONS
                || lease.subscribers.contains(&subscriber)
            {
                lease.subscribers.insert(subscriber);
            } else {
                return Err(HttpError::Unavailable);
            }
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
        let until = now + Duration::from_secs(seconds);
        slot.lease = Some(Lease {
            attempt_id,
            host: request.host_id,
            author: identity.author.clone(),
            until,
            subscribers: HashSet::from([subscriber]),
        });
        slot.retain_until = until + RETAIN_ATTEMPT;
        Ok(ClaimAnswer {
            response: ClaimResponse::Granted {
                attempt_id,
                lease_secs: seconds,
            },
            busy_attempt_id: None,
        })
    }

    pub(crate) fn supersede(
        &self,
        identity: &Identity,
        request: &SupersedeApiRequest,
    ) -> Result<SupersedeAnswer, HttpError> {
        if !valid_lineage(&request.repo, &request.lineage, request.task.as_deref()) {
            return Err(HttpError::BadRequest("invalid supersede lineage"));
        }
        let tier = identity.role.write_tier().ok_or(HttpError::Forbidden)?;
        let scope = Scope {
            tenant: identity.tenant.clone(),
            tier,
            repo: request.repo.clone(),
            lineage: request.lineage.clone(),
            task: request.task.clone(),
        };
        let mut state = self.state.lock().map_err(|_| HttpError::Internal)?;
        if protected_ref(&scope.lineage)
            || state
                .protected
                .iter()
                .any(|other| other.tier == tier && other.overlaps(&scope))
            || (tier == TrustTier::Swarm
                && state
                    .generations
                    .keys()
                    .any(|other| other.tier == TrustTier::Blessed && other.overlaps(&scope)))
        {
            return Err(HttpError::Forbidden);
        }
        if state.generations.iter().any(|(other, seen)| {
            scope.tier == other.tier && scope.overlaps(other) && request.generation <= *seen
        }) {
            return Err(HttpError::Conflict);
        }
        if !state.generations.contains_key(&scope) && state.generations.len() >= MAX_LINEAGES {
            return Err(HttpError::Unavailable);
        }
        // A verdict or upload already being committed has won the race with supersede.
        state.generations.insert(scope.clone(), request.generation);
        let mut answer = SupersedeAnswer {
            removed_subscriptions: 0,
            invalidated_attempts: 0,
        };
        for (action, slot) in &mut state.actions {
            if action.tenant != identity.tenant
                || action.tier != tier
                || slot.busy == Some(WriteKind::Verdict)
            {
                continue;
            }
            if let Some(lease) = &mut slot.lease {
                let before = lease.subscribers.len();
                lease.subscribers.retain(|subscriber| {
                    subscriber.lineage.as_ref().is_none_or(|lineage| {
                        lineage.protected_ref
                            || lineage.generation >= request.generation
                            || !scope.covers(&Scope::lineage(action, lineage))
                    })
                });
                answer.removed_subscriptions += before - lease.subscribers.len();
                if before != 0 && lease.subscribers.is_empty() {
                    slot.lease = None;
                    answer.invalidated_attempts += 1;
                }
            }
        }
        Ok(answer)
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

impl Coordinator {
    pub(crate) fn begin_write(
        &self,
        identity: &Identity,
        key: ContentHash,
        attempt: Option<u64>,
        host: Option<&str>,
        kind: WriteKind,
    ) -> Result<WriteGuard, HttpError> {
        let action = Action::new(identity, key)?;
        let mut state = self.state.lock().map_err(|_| HttpError::Internal)?;
        let now = Instant::now();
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
                lease.attempt_id == attempt
                    && lease.until > now
                    && lease.author == identity.author
                    && host.is_none_or(|host| lease.host == host)
            }),
            None => slot.retain_until <= now,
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

impl Scope {
    fn lineage(action: &Action, lineage: &LineageSpec) -> Self {
        Self {
            tenant: action.tenant.clone(),
            tier: action.tier,
            repo: lineage.repo.clone(),
            lineage: lineage.lineage.clone(),
            task: Some(lineage.task.clone()),
        }
    }

    fn same_lineage(&self, other: &Self) -> bool {
        self.tenant == other.tenant && self.repo == other.repo && self.lineage == other.lineage
    }

    fn covers(&self, other: &Self) -> bool {
        self.tier == other.tier
            && self.same_lineage(other)
            && (self.task.is_none() || self.task == other.task)
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.same_lineage(other)
            && (self.task.is_none() || other.task.is_none() || self.task == other.task)
    }
}

fn protected_ref(lineage: &str) -> bool {
    let branch = lineage.strip_prefix("refs/heads/").unwrap_or(lineage);
    matches!(branch, "main" | "master")
        || branch.starts_with("release/")
        || lineage.starts_with("refs/tags/")
}

fn valid_lineage(repo: &str, lineage: &str, task: Option<&str>) -> bool {
    let valid = |value: &str| {
        !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
    };
    valid(repo) && valid(lineage) && task.is_none_or(valid)
}
