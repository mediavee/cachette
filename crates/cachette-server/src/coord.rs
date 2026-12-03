use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use blake3::{Hash, hash};
use cachette_core::auth::{AuthorId, TenantId, TrustTier};
use cachette_core::key::ContentHash;
use cachette_core::protocol::{ClaimRequest, ClaimResponse, LineageSpec, SupersedeApiRequest};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};

use crate::auth::Identity;
use crate::routes::HttpError;

const MAX_LEASE_SECS: u64 = 3_600;
const MAX_ACTIONS: usize = 65_536;
const MAX_LINEAGES_PER_TENANT: usize = 4_096;
const LINEAGE_TTL: Duration = Duration::from_secs(86_400);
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
    generations: HashMap<TenantId, HashMap<Scope, Generation>>,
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
struct Generation {
    number: u64,
    seen_at: Instant,
    protected: bool,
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

pub(crate) struct WriteLease<'a> {
    pub(crate) attempt_id: u64,
    pub(crate) token: &'a str,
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

#[derive(Debug, Default, Serialize)]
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
        if let Some(lineage) = &lineage {
            if !valid_lineage(&lineage.repo, &lineage.lineage, Some(&lineage.task))
                || lineage.task != request.task_name
            {
                return Err(HttpError::BadRequest("invalid claim lineage"));
            }
            let scope = Scope::lineage(&action, lineage);
            if state
                .generations_for(&scope.tenant, now)
                .iter()
                .any(|(other, seen)| other.covers(&scope) && lineage.generation < seen.number)
            {
                return Err(HttpError::Conflict);
            }
            state.advance(
                scope,
                Generation {
                    number: lineage.generation,
                    seen_at: now,
                    protected: lineage.protected_ref,
                },
            );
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
        let lease_token = Hash::from_bytes(random).to_hex().to_string();
        let until = now + Duration::from_secs(seconds);
        slot.lease = Some(Lease {
            attempt_id,
            token_hash: hash(lease_token.as_bytes()),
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
                lease_token,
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
        let now = Instant::now();
        state.sweep(now);
        let generations = state.generations_for(&scope.tenant, now);
        if protected_ref(&scope.lineage)
            || generations.iter().any(|(other, seen)| {
                other.overlaps(&scope)
                    && ((other.tier == tier && seen.protected)
                        || (tier == TrustTier::Swarm && other.tier == TrustTier::Blessed))
            })
        {
            return Err(HttpError::Forbidden);
        }
        if generations.iter().any(|(other, seen)| {
            scope.tier == other.tier && scope.overlaps(other) && request.generation <= seen.number
        }) {
            return Err(HttpError::Conflict);
        }
        Ok(state.advance(
            scope,
            Generation {
                number: request.generation,
                seen_at: now,
                protected: false,
            },
        ))
    }
}

impl State {
    fn sweep(&mut self, now: Instant) {
        if now >= self.sweep_at {
            self.actions
                .retain(|_, slot| slot.busy.is_some() || slot.retain_until > now);
            self.generations.retain(|_, records| {
                records.retain(|_, seen| now.duration_since(seen.seen_at) < LINEAGE_TTL);
                !records.is_empty()
            });
            self.sweep_at = now + Duration::from_secs(30);
        }
    }

    fn generations_for(
        &mut self,
        tenant: &TenantId,
        now: Instant,
    ) -> &mut HashMap<Scope, Generation> {
        let records = self.generations.entry(tenant.clone()).or_default();
        records.retain(|_, seen| now.duration_since(seen.seen_at) < LINEAGE_TTL);
        records
    }

    fn advance(&mut self, scope: Scope, mut generation: Generation) -> SupersedeAnswer {
        let generations = self.generations.entry(scope.tenant.clone()).or_default();
        if let Some(previous) = generations.get_mut(&scope) {
            generation.protected |= previous.protected;
            if previous.number == generation.number {
                *previous = generation;
                return SupersedeAnswer::default();
            }
        } else if generations.len() >= MAX_LINEAGES_PER_TENANT
            && let Some(oldest) = generations
                .iter()
                .min_by_key(|(_, seen)| seen.seen_at)
                .map(|(scope, _)| scope.clone())
        {
            generations.remove(&oldest);
        }
        let number = generation.number;

        let mut answer = SupersedeAnswer::default();
        // A verdict that already acquired its write guard won the race with supersession.
        for (action, slot) in &mut self.actions {
            if action.tenant != scope.tenant
                || action.tier != scope.tier
                || slot.busy == Some(WriteKind::Verdict)
            {
                continue;
            }
            if let Some(lease) = &mut slot.lease {
                let before = lease.subscribers.len();
                lease.subscribers.retain(|subscriber| {
                    subscriber.lineage.as_ref().is_none_or(|lineage| {
                        lineage.protected_ref
                            || lineage.generation >= number
                            || lineage.repo != scope.repo
                            || lineage.lineage != scope.lineage
                            || scope
                                .task
                                .as_ref()
                                .is_some_and(|task| *task != lineage.task)
                    })
                });
                answer.removed_subscriptions += before - lease.subscribers.len();
                if before != 0 && lease.subscribers.is_empty() {
                    slot.lease = None;
                    answer.invalidated_attempts += 1;
                }
            }
        }
        generations.insert(scope, generation);
        answer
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

#[cfg(test)]
mod tests {
    use cachette_core::auth::Role;
    use cachette_core::protocol::ClaimRequest;

    use super::*;

    #[test]
    fn tenant_at_lineage_capacity_cannot_block_another_tenant() {
        let coordinator = Coordinator::new();
        let identity = |tenant| Identity {
            tenant: TenantId::new(tenant).unwrap(),
            author: AuthorId::new("agent").unwrap(),
            role: Role::Swarm,
        };
        let first = identity("first");
        let second = identity("second");
        for index in 0..=MAX_LINEAGES_PER_TENANT {
            coordinator
                .supersede(
                    &first,
                    &SupersedeApiRequest {
                        repo: "repo".to_owned(),
                        lineage: format!("pr-{index}"),
                        generation: 2,
                        task: None,
                    },
                )
                .unwrap();
        }
        let claim = |index| ClaimBody {
            request: ClaimRequest {
                action_key: ContentHash::of(b"action"),
                host_id: "host".to_owned(),
                task_name: "build".to_owned(),
                lease_secs: 60,
            },
            lineage: Some(LineageSpec {
                repo: "repo".to_owned(),
                lineage: format!("pr-{index}"),
                generation: 1,
                task: "build".to_owned(),
                protected_ref: false,
            }),
        };
        assert!(matches!(
            coordinator.claim_action(&first, claim(1)),
            Err(HttpError::Conflict)
        ));
        assert!(matches!(
            coordinator
                .claim_action(&second, claim(1))
                .unwrap()
                .response,
            ClaimResponse::Granted { .. }
        ));
        assert!(matches!(
            coordinator.claim_action(&first, claim(0)).unwrap().response,
            ClaimResponse::Granted { .. }
        ));
        let mut state = coordinator.state.lock().unwrap();
        assert_eq!(
            state.generations[&first.tenant].len(),
            MAX_LINEAGES_PER_TENANT
        );
        assert_eq!(state.generations[&second.tenant].len(), 1);
        state.sweep(Instant::now() + LINEAGE_TTL);
        assert_eq!(state.generations.len(), 0);
    }
}
