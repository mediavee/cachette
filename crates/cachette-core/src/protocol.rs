//! Wire types shared by the CLI, the daemon and the server.
//!
//! Two surfaces live here: the local IPC between `cachette` and `cachette-daemon` (one JSON
//! document per line over a Unix socket) and the HTTP API under `/api/v1`. The tenant of an HTTP
//! request is always derived from the bearer token, so no request below carries one.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::action::ActionVerdict;
use crate::auth::{AuthorId, Role, TrustTier};
use crate::config::TaskConfig;
use crate::key::ContentHash;

/// Version of the IPC and HTTP contracts; bumped on any incompatible change.
pub const PROTOCOL_VERSION: u32 = 1;

/// Identity of a stream of related jobs, for cancellation by newer generations.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LineageSpec {
    /// Repository identifier.
    pub repo: String,
    /// Lineage id, for example a PR number or a branch.
    pub lineage: String,
    /// Task name.
    pub task: String,
    /// Strictly increasing per lineage; older generations are superseded, stale ones rejected.
    pub generation: u64,
    /// Whether the ref is protected, which makes the job non-cancellable by default.
    pub protected_ref: bool,
}

/// A job to run, as submitted by the CLI.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobSpec {
    /// Task name from `cachette.toml`.
    pub task_name: String,
    /// The validated task definition.
    pub task: TaskConfig,
    /// Absolute path of the worktree.
    pub repo_root: PathBuf,
    /// Values of the declared environment variables, resolved by the CLI.
    pub env: BTreeMap<String, String>,
    /// Subscription used for cancellation; `None` for an anonymous run.
    pub lineage: Option<LineageSpec>,
    /// Skip the cache lookup and re-execute.
    pub no_cache: bool,
    /// Drop the subscription when the worktree `HEAD` changes.
    pub watch_head: bool,
    /// Per-job cache server URL override; falls back to the host configuration when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_url: Option<String>,
    /// Per-job bearer token file override; falls back to the host configuration when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
}

/// A request from the CLI to the daemon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum DaemonRequest {
    /// Enqueue a job, or subscribe to an identical one already running.
    Submit {
        /// The job.
        spec: Box<JobSpec>,
    },
    /// Follow an existing job.
    Attach {
        /// Job to follow.
        job_id: Uuid,
    },
    /// Retire every subscription of a lineage older than `lineage.generation`.
    Supersede {
        /// The lineage and the new generation.
        lineage: LineageSpec,
    },
    /// Report one job, or all of them.
    Status {
        /// Job to report; `None` lists every known job.
        job_id: Option<Uuid>,
    },
    /// Liveness probe.
    Ping,
    /// Stop the daemon; detached jobs keep running.
    Shutdown,
}

/// The daemon's answer to a [`DaemonRequest`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum DaemonResponse {
    /// A job was accepted or joined.
    Submitted {
        /// Current state of the job.
        summary: JobSummary,
    },
    /// The state of the attached job.
    Attached {
        /// Current state of the job.
        summary: JobSummary,
    },
    /// Outcome of a supersede.
    Superseded {
        /// Jobs killed because their last subscriber left.
        cancelled_jobs: Vec<Uuid>,
        /// Subscriptions removed, including those of jobs kept alive by other subscribers.
        removed_subscriptions: u32,
        /// The generation was older than one already seen and nothing was changed.
        stale: bool,
    },
    /// Result of a status request.
    Status {
        /// Matching jobs, oldest first.
        jobs: Vec<JobSummary>,
    },
    /// Answer to `ping`.
    Pong {
        /// Daemon crate version.
        version: String,
        /// [`PROTOCOL_VERSION`] the daemon speaks.
        protocol_version: u32,
    },
    /// The daemon accepted `shutdown`.
    ShuttingDown,
    /// The request failed.
    Error {
        /// Human-readable cause.
        message: String,
    },
}

/// Lifecycle of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum JobState {
    /// Waiting for a slot.
    Queued,
    /// Executing.
    Running,
    /// Finished with exit code 0.
    Succeeded,
    /// Finished with a non-zero exit code or could not run.
    Failed,
    /// Killed or dropped because a newer generation replaced it.
    Superseded,
    /// Answered from the cache without running.
    Cached,
}

impl JobState {
    /// Whether the job will not change state again.
    pub const fn is_terminal(self) -> bool {
        match self {
            Self::Queued | Self::Running => false,
            Self::Succeeded | Self::Failed | Self::Superseded | Self::Cached => true,
        }
    }
}

/// The compact view of a job that agents and humans read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSummary {
    /// Job identifier.
    pub job_id: Uuid,
    /// Current state.
    pub state: JobState,
    /// Position in the queue, `None` unless queued.
    pub queue_pos: Option<u32>,
    /// Time since submission.
    pub elapsed_ms: u64,
    /// Estimated remaining time, from the median of past runs.
    pub eta_ms: Option<u64>,
    /// Exit code once finished.
    pub exit_code: Option<i32>,
    /// Whether the result came from the cache.
    pub cache_hit: bool,
    /// Action key, for cacheable tasks.
    pub action_key: Option<ContentHash>,
    /// Log file of standard output.
    pub stdout_path: Option<PathBuf>,
    /// Log file of standard error.
    pub stderr_path: Option<PathBuf>,
    /// Last lines of output.
    pub tail: String,
}

/// `POST /api/v1/exec/claim`: ask to execute an action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimRequest {
    /// Key of the action about to run.
    pub action_key: ContentHash,
    /// Host asking.
    pub host_id: String,
    /// Task name, for observability.
    pub task_name: String,
    /// Requested lease length.
    pub lease_secs: u64,
}

/// The server's answer to a [`ClaimRequest`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClaimResponse {
    /// The caller may execute. `attempt_id` fences the completion: a stale attempt is refused.
    Granted {
        /// Fencing token, increasing per action key.
        attempt_id: u64,
        /// Lease length granted.
        lease_secs: u64,
        /// Opaque credential required to publish under the lease.
        #[serde(default)]
        lease_token: String,
    },
    /// A verdict already exists; there is nothing to run.
    Cached {
        /// The recorded verdict.
        verdict: ActionVerdict,
    },
    /// Another host holds the claim.
    Busy {
        /// Host currently executing.
        holder_host_id: String,
        /// Suggested wait before asking again.
        retry_after_ms: u64,
    },
}

impl fmt::Debug for ClaimResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Granted {
                attempt_id,
                lease_secs,
                ..
            } => f
                .debug_struct("Granted")
                .field("attempt_id", attempt_id)
                .field("lease_secs", lease_secs)
                .finish_non_exhaustive(),
            Self::Cached { verdict } => f.debug_struct("Cached").field("verdict", verdict).finish(),
            Self::Busy {
                holder_host_id,
                retry_after_ms,
            } => f
                .debug_struct("Busy")
                .field("holder_host_id", holder_host_id)
                .field("retry_after_ms", retry_after_ms)
                .finish(),
        }
    }
}

/// `POST /api/v1/exec/complete`: publish the verdict of a claimed action.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompleteRequest {
    /// Key of the action that ran.
    pub action_key: ContentHash,
    /// The `attempt_id` of the granting [`ClaimResponse`].
    pub attempt_id: u64,
    /// Opaque credential returned with the grant.
    #[serde(default)]
    pub lease_token: String,
    /// What happened.
    pub verdict: ActionVerdict,
}

impl fmt::Debug for CompleteRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompleteRequest")
            .field("action_key", &self.action_key)
            .field("attempt_id", &self.attempt_id)
            .field("verdict", &self.verdict)
            .finish_non_exhaustive()
    }
}

/// `POST /api/v1/exec/supersede`: cancel older generations of a lineage across hosts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupersedeApiRequest {
    /// Repository identifier.
    pub repo: String,
    /// Lineage id.
    pub lineage: String,
    /// Generation that replaces the older ones.
    pub generation: u64,
    /// Restrict to one task; `None` covers every task of the lineage.
    pub task: Option<String>,
}

/// `POST /api/v1/auth/oidc`: trade a GitHub Actions token for a Cachette token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OidcExchangeRequest {
    /// The raw JWT issued by GitHub Actions.
    pub id_token: String,
}

/// The token granted by an OIDC exchange.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OidcExchangeResponse {
    /// Bearer token for the other endpoints.
    pub token: String,
    /// Role of the token.
    pub role: Role,
    /// Tier the token writes to, if any.
    pub tier: TrustTier,
    /// Remaining lifetime.
    pub expires_in_secs: u64,
}

/// `POST /api/v1/admin/purge`: delete `swarm` entries of one author within the caller's tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminPurgeRequest {
    /// Author whose entries are removed.
    pub author: AuthorId,
    /// Only remove entries older than this; `None` removes all.
    pub older_than_secs: Option<u64>,
}

/// The effect of an admin purge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminPurgeResponse {
    /// Entries deleted.
    pub removed_entries: u64,
    /// Bytes freed.
    pub freed_bytes: u64,
}

/// `POST /api/v1/flakes`: the same action key produced two different verdicts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakeEvent {
    /// Key of the flaky action.
    pub action_key: ContentHash,
    /// Task name.
    pub task_name: String,
    /// Host that observed the divergence.
    pub host_id: String,
    /// Exit code of the earlier verdict.
    pub first_exit_code: i32,
    /// Exit code of the new run.
    pub second_exit_code: i32,
    /// Unix time of the observation.
    pub observed_at_epoch_s: u64,
}

/// Keys of a set of environment variables, handy for IPC consumers.
pub type EnvKeys = BTreeSet<String>;

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use serde_json::json;

    use super::*;

    fn lineage() -> LineageSpec {
        LineageSpec {
            repo: "example/demo-repo".to_owned(),
            lineage: "pr-42".to_owned(),
            task: "test".to_owned(),
            generation: 3,
            protected_ref: false,
        }
    }

    fn summary() -> JobSummary {
        JobSummary {
            job_id: Uuid::now_v7(),
            state: JobState::Running,
            queue_pos: None,
            elapsed_ms: 1_500,
            eta_ms: Some(30_000),
            exit_code: None,
            cache_hit: false,
            action_key: Some(ContentHash::of(b"k")),
            stdout_path: Some(PathBuf::from("/state/jobs/1/stdout.log")),
            stderr_path: None,
            tail: "compiling".to_owned(),
        }
    }

    fn verdict() -> ActionVerdict {
        ActionVerdict {
            action_key: ContentHash::of(b"k"),
            exit_code: 1,
            duration_ms: 10,
            stdout_tail: String::new(),
            stderr_tail: "boom".to_owned(),
            outputs_hash: None,
            produced_by_host: "runner-1".to_owned(),
            created_at_epoch_s: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            is_flaky: false,
        }
    }

    fn roundtrip<T>(value: &T) -> T
    where
        T: Serialize + for<'de> Deserialize<'de>,
    {
        serde_json::from_str(&serde_json::to_string(value).unwrap()).unwrap()
    }

    #[test]
    fn daemon_requests_roundtrip_as_single_lines() {
        let spec = JobSpec {
            task_name: "test".to_owned(),
            task: TaskConfig {
                cmd: vec!["cargo".to_owned(), "test".to_owned()],
                ..TaskConfig::default()
            },
            repo_root: PathBuf::from("/work/demo-repo"),
            env: BTreeMap::from([("A".to_owned(), "multi\nline".to_owned())]),
            lineage: Some(lineage()),
            no_cache: false,
            watch_head: true,
            server_url: Some("https://cache.example.com".to_owned()),
            token_file: None,
        };
        let requests = [
            DaemonRequest::Submit {
                spec: Box::new(spec),
            },
            DaemonRequest::Attach {
                job_id: Uuid::now_v7(),
            },
            DaemonRequest::Supersede { lineage: lineage() },
            DaemonRequest::Status { job_id: None },
            DaemonRequest::Ping,
            DaemonRequest::Shutdown,
        ];
        for request in requests {
            let line = serde_json::to_string(&request).unwrap();
            assert!(!line.contains('\n'), "NDJSON needs one line: {line}");
            assert_eq!(roundtrip(&request), request);
        }
        assert_eq!(
            serde_json::to_string(&DaemonRequest::Ping).unwrap(),
            r#"{"type":"ping"}"#
        );
    }

    #[test]
    fn daemon_responses_roundtrip() {
        let responses = [
            DaemonResponse::Submitted { summary: summary() },
            DaemonResponse::Attached { summary: summary() },
            DaemonResponse::Superseded {
                cancelled_jobs: vec![Uuid::now_v7()],
                removed_subscriptions: 2,
                stale: false,
            },
            DaemonResponse::Status {
                jobs: vec![summary()],
            },
            DaemonResponse::Pong {
                version: "2.0.0".to_owned(),
                protocol_version: PROTOCOL_VERSION,
            },
            DaemonResponse::ShuttingDown,
            DaemonResponse::Error {
                message: "no such job".to_owned(),
            },
        ];
        for response in responses {
            assert_eq!(roundtrip(&response), response);
        }
    }

    #[test]
    fn job_states_know_when_they_are_final() {
        assert!(!JobState::Queued.is_terminal() && !JobState::Running.is_terminal());
        for done in [
            JobState::Succeeded,
            JobState::Failed,
            JobState::Superseded,
            JobState::Cached,
        ] {
            assert!(done.is_terminal());
        }
        assert_eq!(
            serde_json::to_string(&JobState::Superseded).unwrap(),
            "\"superseded\""
        );
    }

    #[test]
    fn api_types_roundtrip() {
        let key = ContentHash::of(b"action");
        let claim = ClaimRequest {
            action_key: key,
            host_id: "runner-1".to_owned(),
            task_name: "test".to_owned(),
            lease_secs: 600,
        };
        assert_eq!(roundtrip(&claim), claim);
        for response in [
            ClaimResponse::Granted {
                attempt_id: 7,
                lease_secs: 600,
                lease_token: "lease-secret".to_owned(),
            },
            ClaimResponse::Cached { verdict: verdict() },
            ClaimResponse::Busy {
                holder_host_id: "runner-2".to_owned(),
                retry_after_ms: 2_000,
            },
        ] {
            assert_eq!(roundtrip(&response), response);
        }
        let complete = CompleteRequest {
            action_key: key,
            attempt_id: 7,
            lease_token: "lease-secret".to_owned(),
            verdict: verdict(),
        };
        assert_eq!(roundtrip(&complete), complete);
        let supersede = SupersedeApiRequest {
            repo: "r".to_owned(),
            lineage: "pr-1".to_owned(),
            generation: 2,
            task: None,
        };
        assert_eq!(roundtrip(&supersede), supersede);
        let exchange = OidcExchangeResponse {
            token: "t".to_owned(),
            role: Role::Blessed,
            tier: TrustTier::Blessed,
            expires_in_secs: 3_600,
        };
        assert_eq!(roundtrip(&exchange), exchange);
        assert_eq!(
            roundtrip(&OidcExchangeRequest {
                id_token: "jwt".to_owned()
            })
            .id_token,
            "jwt"
        );
        let purge = AdminPurgeRequest {
            author: AuthorId::new("agent-7").unwrap(),
            older_than_secs: Some(86_400),
        };
        assert_eq!(roundtrip(&purge), purge);
        let purged = AdminPurgeResponse {
            removed_entries: 3,
            freed_bytes: 4_096,
        };
        assert_eq!(roundtrip(&purged), purged);
        let flake = FlakeEvent {
            action_key: key,
            task_name: "test".to_owned(),
            host_id: "runner-1".to_owned(),
            first_exit_code: 0,
            second_exit_code: 1,
            observed_at_epoch_s: 1_700_000_000,
        };
        assert_eq!(roundtrip(&flake), flake);
    }

    #[test]
    fn claim_responses_are_tagged_by_status() {
        let json = serde_json::to_string(&ClaimResponse::Granted {
            attempt_id: 7,
            lease_secs: 60,
            lease_token: "lease-secret".to_owned(),
        })
        .unwrap();
        assert_eq!(
            json,
            r#"{"status":"granted","attempt_id":7,"lease_secs":60,"lease_token":"lease-secret"}"#
        );
    }

    #[test]
    fn legacy_lease_messages_default_to_an_empty_token() {
        let reply = serde_json::from_str::<ClaimResponse>(
            r#"{"status":"granted","attempt_id":7,"lease_secs":60}"#,
        )
        .unwrap();
        assert!(
            matches!(reply, ClaimResponse::Granted { lease_token, .. } if lease_token.is_empty())
        );

        let verdict = verdict();
        let complete: CompleteRequest = serde_json::from_value(json!({
            "action_key": verdict.action_key,
            "attempt_id": 7,
            "verdict": verdict,
        }))
        .unwrap();
        assert_eq!(complete.lease_token, "");
    }

    #[test]
    fn invalid_author_in_purge_request_is_refused() {
        assert!(
            serde_json::from_str::<AdminPurgeRequest>(
                r#"{"author":"Bad Author","older_than_secs":null}"#
            )
            .is_err()
        );
    }
}
