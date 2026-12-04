//! Wire types for the HTTP Action and Control API (`/api/v1`).
//!
//! The tenant of every HTTP request is always derived from the authenticated credential, so no
//! request payload below carries one.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::action::ActionVerdict;
use crate::auth::{AuthorId, Role, TrustTier};
use crate::key::ContentHash;

/// Version of the HTTP API contract; bumped on any incompatible change.
pub const PROTOCOL_VERSION: u32 = 1;

/// `POST /api/v1/exec/claim`: ask to execute an action under a singleflight lease.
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
    /// The caller may execute. `attempt_id` and `lease_token` fence publication.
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

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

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
    fn debug_formats_redact_lease_tokens() {
        let granted = ClaimResponse::Granted {
            attempt_id: 7,
            lease_secs: 60,
            lease_token: "super-secret-lease-token".to_owned(),
        };
        assert!(!format!("{granted:?}").contains("super-secret"));
        let complete = CompleteRequest {
            action_key: ContentHash::of(b"action"),
            attempt_id: 7,
            lease_token: "super-secret-lease-token".to_owned(),
            verdict: verdict(),
        };
        assert!(!format!("{complete:?}").contains("super-secret"));
    }
}
