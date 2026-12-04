//! Trust tiers, roles, tenant and author identifiers, and GitHub Actions OIDC evaluation.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize};

use crate::error::CoreError;

/// Issuer of GitHub Actions OIDC tokens.
pub const DEFAULT_OIDC_ISSUER: &str = "https://token.actions.githubusercontent.com";
/// Where GitHub publishes the signing keys of its Actions OIDC tokens.
pub const DEFAULT_OIDC_JWKS_URL: &str =
    "https://token.actions.githubusercontent.com/.well-known/jwks";
/// Events that may earn the `blessed` tier by default.
pub const DEFAULT_ALLOWED_EVENTS: [&str; 4] = ["push", "schedule", "release", "workflow_dispatch"];
/// Runs untrusted PR code with a privileged token: never `blessed`, whatever the policy says.
const PULL_REQUEST_TARGET: &str = "pull_request_target";

/// Isolation domain of a cache entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TrustTier {
    /// Written by protected refs and releases only.
    Blessed,
    /// Written by pull requests and agents; never read by `blessed` consumers.
    Swarm,
}

impl TrustTier {
    /// Stable lowercase name, also used in storage paths.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Blessed => "blessed",
            Self::Swarm => "swarm",
        }
    }
}

impl fmt::Display for TrustTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a token may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Role {
    /// Reads both tiers, writes nothing.
    Read,
    /// Reads both tiers, writes `swarm`.
    Swarm,
    /// Reads and writes `blessed` only.
    Blessed,
    /// Reads both tiers, writes `blessed`, purges and administers.
    Admin,
}

impl Role {
    /// The tiers this role reads, in lookup order.
    ///
    /// A `blessed` consumer must never see `swarm` entries: that is the cache-poisoning barrier.
    pub const fn read_tiers(self) -> &'static [TrustTier] {
        match self {
            Self::Blessed => &[TrustTier::Blessed],
            Self::Read | Self::Swarm | Self::Admin => &[TrustTier::Blessed, TrustTier::Swarm],
        }
    }

    /// Whether this role may read entries of `tier`.
    pub fn can_read_tier(self, tier: TrustTier) -> bool {
        self.read_tiers().contains(&tier)
    }

    /// The tier this role writes to, or `None` when it cannot write.
    pub const fn write_tier(self) -> Option<TrustTier> {
        match self {
            Self::Read => None,
            Self::Swarm => Some(TrustTier::Swarm),
            Self::Blessed | Self::Admin => Some(TrustTier::Blessed),
        }
    }

    /// Whether this role may call admin endpoints (purge, ...).
    pub const fn can_admin(self) -> bool {
        matches!(self, Self::Admin)
    }

    /// Whether this role may claim and complete `exec` actions.
    pub const fn can_exec(self) -> bool {
        match self {
            Self::Read => false,
            Self::Swarm | Self::Blessed | Self::Admin => true,
        }
    }
}

const MAX_IDENTIFIER_LEN: usize = 64;

fn validate_identifier(kind: &'static str, value: &str) -> Result<(), CoreError> {
    let reject = |reason: &'static str| CoreError::InvalidIdentifier {
        kind,
        input: value.chars().take(MAX_IDENTIFIER_LEN + 1).collect(),
        reason,
    };
    if value.is_empty() {
        return Err(reject("empty"));
    }
    if value.len() > MAX_IDENTIFIER_LEN {
        return Err(reject("longer than 64 bytes"));
    }
    let starts_well = value
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    if !starts_well {
        return Err(reject("must start with a lowercase letter or digit"));
    }
    let rest_ok = value
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
    if !rest_ok {
        return Err(reject("only a-z, 0-9, '_' and '-' are allowed"));
    }
    Ok(())
}

macro_rules! identifier {
    ($(#[$meta:meta])* $name:ident, $kind:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            /// Validates and wraps `value` against `[a-z0-9][a-z0-9_-]{0,63}`.
            pub fn new(value: impl Into<String>) -> Result<Self, CoreError> {
                let value = value.into();
                validate_identifier($kind, &value)?;
                Ok(Self(value))
            }

            /// The validated identifier.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = CoreError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl FromStr for $name {
            type Err = CoreError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::new(s)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
    };
}

identifier!(
    /// Namespace owning cache entries. Always derived from the token, never sent by a client.
    TenantId,
    "tenant"
);
identifier!(
    /// Who wrote a `swarm` entry, for quotas, TTLs and purges.
    AuthorId,
    "author"
);

/// Server-side policy deciding which GitHub Actions runs earn the `blessed` tier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OidcPolicy {
    /// Numeric GitHub repository ids allowed to write `blessed`.
    #[serde(default)]
    pub repository_ids: Vec<String>,
    /// Expected `aud` claim, normally the Cachette server URL.
    pub audience: String,
    /// Workflow events allowed to write `blessed`.
    #[serde(default = "default_allowed_events")]
    pub allowed_events: Vec<String>,
    /// Require the ref to be protected by GitHub branch or tag protection.
    #[serde(default = "default_true")]
    pub require_protected_ref: bool,
    /// Lifetime of the Cachette token issued after a successful exchange.
    #[serde(default = "default_token_ttl_secs")]
    pub token_ttl_secs: u64,
    /// Where the signing keys of the tokens are fetched.
    #[serde(default = "default_jwks_url")]
    pub jwks_url: String,
    /// Expected `iss` claim.
    #[serde(default = "default_issuer")]
    pub issuer: String,
}

fn default_allowed_events() -> Vec<String> {
    DEFAULT_ALLOWED_EVENTS.map(str::to_owned).to_vec()
}

const fn default_true() -> bool {
    true
}

const fn default_token_ttl_secs() -> u64 {
    3_600
}

fn default_jwks_url() -> String {
    DEFAULT_OIDC_JWKS_URL.to_owned()
}

fn default_issuer() -> String {
    DEFAULT_OIDC_ISSUER.to_owned()
}

impl OidcPolicy {
    /// A policy with the defaults of GitHub Actions and the given allowlist and audience.
    pub fn new(repository_ids: Vec<String>, audience: impl Into<String>) -> Self {
        Self {
            repository_ids,
            audience: audience.into(),
            allowed_events: default_allowed_events(),
            require_protected_ref: true,
            token_ttl_secs: default_token_ttl_secs(),
            jwks_url: default_jwks_url(),
            issuer: default_issuer(),
        }
    }

    /// Checks the policy requirements shared by the server and claims evaluator.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.audience.is_empty() {
            return Err(CoreError::OidcRejected {
                reason: "policy has no audience",
            });
        }
        if !self.require_protected_ref {
            return Err(CoreError::OidcRejected {
                reason: "policy must require a protected ref",
            });
        }
        Ok(())
    }
}

/// The claims of a GitHub Actions OIDC token that matter for tier assignment.
///
/// The signature and the `exp`/`nbf` window are checked by the server before these claims are
/// evaluated; this crate only applies the policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OidcClaims {
    /// Token issuer.
    pub iss: String,
    /// Audience: a string or a list of strings in the JWT.
    #[serde(deserialize_with = "de_audience")]
    pub aud: Vec<String>,
    /// Numeric repository id. GitHub sends it as a string.
    #[serde(default, deserialize_with = "de_text_or_number")]
    pub repository_id: String,
    /// Whether the ref is protected. GitHub sends `"true"`/`"false"` strings; missing means false.
    #[serde(default, deserialize_with = "de_flag")]
    pub ref_protected: bool,
    /// Workflow trigger such as `push` or `pull_request_target`.
    #[serde(default)]
    pub event_name: String,
    /// Full git ref of the run.
    #[serde(default, rename = "ref")]
    pub git_ref: String,
}

fn de_audience<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(String),
        Many(Vec<String>),
    }
    Ok(match OneOrMany::deserialize(deserializer)? {
        OneOrMany::One(single) => vec![single],
        OneOrMany::Many(many) => many,
    })
}

fn de_text_or_number<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum TextOrNumber {
        Text(String),
        Number(u64),
    }
    Ok(match TextOrNumber::deserialize(deserializer)? {
        TextOrNumber::Text(text) => text,
        TextOrNumber::Number(number) => number.to_string(),
    })
}

fn de_flag<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Flag {
        Bool(bool),
        Text(String),
    }
    match Flag::deserialize(deserializer)? {
        Flag::Bool(flag) => Ok(flag),
        Flag::Text(text) => match text.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(serde::de::Error::custom("expected \"true\" or \"false\"")),
        },
    }
}

/// Decides the tier a verified OIDC token earns.
///
/// Errors when the policy is invalid or the token's `iss` or `aud` does not match. Past that
/// gate, `Blessed` requires an allowlisted repository id, a protected ref and an allowed event.
/// `pull_request_target` always gets `Swarm`.
pub fn evaluate_oidc_claims(
    claims: &OidcClaims,
    policy: &OidcPolicy,
) -> Result<TrustTier, CoreError> {
    policy.validate()?;
    if claims.iss != policy.issuer {
        return Err(CoreError::OidcRejected {
            reason: "issuer mismatch",
        });
    }
    if !claims.aud.contains(&policy.audience) {
        return Err(CoreError::OidcRejected {
            reason: "audience mismatch",
        });
    }
    let repository_allowed =
        !claims.repository_id.is_empty() && policy.repository_ids.contains(&claims.repository_id);
    let event_ok = claims.event_name != PULL_REQUEST_TARGET
        && policy.allowed_events.contains(&claims.event_name);
    if repository_allowed && claims.ref_protected && event_ok {
        Ok(TrustTier::Blessed)
    } else {
        Ok(TrustTier::Swarm)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const ROLES: [Role; 4] = [Role::Read, Role::Swarm, Role::Blessed, Role::Admin];
    const TIERS: [TrustTier; 2] = [TrustTier::Blessed, TrustTier::Swarm];

    #[test]
    fn blessed_role_never_reads_swarm() {
        assert!(Role::Blessed.can_read_tier(TrustTier::Blessed));
        assert!(!Role::Blessed.can_read_tier(TrustTier::Swarm));
        assert_eq!(Role::Blessed.read_tiers(), &[TrustTier::Blessed]);
    }

    #[test]
    fn other_roles_read_both_tiers_blessed_first() {
        for role in [Role::Read, Role::Swarm, Role::Admin] {
            assert_eq!(role.read_tiers(), &[TrustTier::Blessed, TrustTier::Swarm]);
            for tier in TIERS {
                assert!(role.can_read_tier(tier));
            }
        }
    }

    #[test]
    fn write_tiers_and_capabilities() {
        assert_eq!(Role::Read.write_tier(), None);
        assert_eq!(Role::Swarm.write_tier(), Some(TrustTier::Swarm));
        assert_eq!(Role::Blessed.write_tier(), Some(TrustTier::Blessed));
        assert_eq!(Role::Admin.write_tier(), Some(TrustTier::Blessed));
        assert!(ROLES.iter().all(|r| r.can_admin() == (*r == Role::Admin)));
        assert!(!Role::Read.can_exec());
        assert!(Role::Swarm.can_exec() && Role::Blessed.can_exec() && Role::Admin.can_exec());
    }

    #[test]
    fn no_role_writes_a_tier_it_cannot_read() {
        for role in ROLES {
            if let Some(tier) = role.write_tier() {
                assert!(role.can_read_tier(tier), "{role:?} writes {tier:?} blind");
            }
        }
    }

    #[test]
    fn identifiers_accept_and_reject() {
        for ok in ["a", "0", "team-1", "a_b", &"a".repeat(64)] {
            assert!(TenantId::new(ok).is_ok(), "{ok:?}");
            assert!(AuthorId::new(ok).is_ok(), "{ok:?}");
        }
        for bad in [
            "",
            "-a",
            "_a",
            "A",
            "a b",
            "a/b",
            "é",
            "a.b",
            &"a".repeat(65),
        ] {
            assert!(TenantId::new(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn identifiers_validate_on_deserialize() {
        let tenant: TenantId = serde_json::from_str("\"acme\"").unwrap();
        assert_eq!(tenant.as_str(), "acme");
        assert_eq!(serde_json::to_string(&tenant).unwrap(), "\"acme\"");
        assert!(serde_json::from_str::<TenantId>("\"Acme\"").is_err());
    }

    fn policy() -> OidcPolicy {
        OidcPolicy::new(vec!["42".to_owned()], "https://cache.example")
    }

    fn claims() -> OidcClaims {
        OidcClaims {
            iss: DEFAULT_OIDC_ISSUER.to_owned(),
            aud: vec!["https://cache.example".to_owned()],
            repository_id: "42".to_owned(),
            ref_protected: true,
            event_name: "push".to_owned(),
            git_ref: "refs/heads/main".to_owned(),
        }
    }

    #[test]
    fn policy_defaults_match_the_blueprint() {
        let policy: OidcPolicy = serde_json::from_str(r#"{"audience":"a"}"#).unwrap();
        assert_eq!(
            policy.allowed_events,
            ["push", "schedule", "release", "workflow_dispatch"]
        );
        assert!(policy.require_protected_ref);
        assert_eq!(policy.token_ttl_secs, 3_600);
        assert_eq!(policy.issuer, DEFAULT_OIDC_ISSUER);
        assert_eq!(policy.jwks_url, DEFAULT_OIDC_JWKS_URL);
        assert_eq!(policy, OidcPolicy::new(Vec::new(), "a"));
    }

    #[test]
    fn policy_cannot_disable_protected_refs() {
        let mut policy = policy();
        policy.require_protected_ref = false;
        assert!(policy.validate().is_err());
        assert!(evaluate_oidc_claims(&claims(), &policy).is_err());
    }

    #[test]
    fn push_on_protected_ref_of_allowlisted_repo_is_blessed() {
        assert_eq!(
            evaluate_oidc_claims(&claims(), &policy()).unwrap(),
            TrustTier::Blessed
        );
    }

    #[test]
    fn each_missing_condition_demotes_to_swarm() {
        let mut unlisted = claims();
        unlisted.repository_id = "7".to_owned();
        let mut unprotected = claims();
        unprotected.ref_protected = false;
        let mut pull_request = claims();
        pull_request.event_name = "pull_request".to_owned();
        for demoted in [unlisted, unprotected, pull_request] {
            assert_eq!(
                evaluate_oidc_claims(&demoted, &policy()).unwrap(),
                TrustTier::Swarm
            );
        }
    }

    #[test]
    fn pull_request_target_is_never_blessed_even_if_allowed() {
        let mut claims = claims();
        claims.event_name = "pull_request_target".to_owned();
        let mut policy = policy();
        policy.allowed_events.push("pull_request_target".to_owned());
        assert_eq!(
            evaluate_oidc_claims(&claims, &policy).unwrap(),
            TrustTier::Swarm
        );
    }

    #[test]
    fn wrong_audience_or_issuer_is_an_error() {
        let mut wrong_aud = claims();
        wrong_aud.aud = vec!["https://other".to_owned()];
        let mut wrong_iss = claims();
        wrong_iss.iss = "https://evil.example".to_owned();
        for bad in [wrong_aud, wrong_iss] {
            assert!(evaluate_oidc_claims(&bad, &policy()).is_err());
        }
        let mut empty_audience = policy();
        empty_audience.audience = String::new();
        let mut matching_empty = claims();
        matching_empty.aud = vec![String::new()];
        assert!(evaluate_oidc_claims(&matching_empty, &empty_audience).is_err());
    }

    #[test]
    fn empty_repository_id_never_matches_an_empty_allowlist_entry() {
        let mut policy = policy();
        policy.repository_ids = vec![String::new()];
        let mut claims = claims();
        claims.repository_id = String::new();
        assert_eq!(
            evaluate_oidc_claims(&claims, &policy).unwrap(),
            TrustTier::Swarm
        );
    }

    #[test]
    fn github_token_shapes_deserialize() {
        let json = r#"{
            "iss": "https://token.actions.githubusercontent.com",
            "aud": "https://cache.example",
            "repository_id": "42",
            "ref_protected": "true",
            "event_name": "push",
            "ref": "refs/heads/main",
            "sub": "ignored"
        }"#;
        let parsed: OidcClaims = serde_json::from_str(json).unwrap();
        assert_eq!(parsed, claims());
        let numeric: OidcClaims =
            serde_json::from_str(r#"{"iss":"i","aud":["a","b"],"repository_id":42}"#).unwrap();
        assert_eq!(numeric.repository_id, "42");
        assert_eq!(numeric.aud, ["a", "b"]);
        assert!(!numeric.ref_protected, "a missing flag fails closed");
        assert!(
            serde_json::from_str::<OidcClaims>(r#"{"iss":"i","aud":"a","ref_protected":"yes"}"#)
                .is_err()
        );
    }

    proptest! {
        #[test]
        fn pull_request_target_never_yields_blessed(
            repository_id in "[0-9]{1,6}",
            ref_protected in any::<bool>(),
            listed in any::<bool>(),
        ) {
            let mut policy = policy();
            policy.repository_ids = vec![repository_id.clone()];
            if listed {
                policy.allowed_events.push("pull_request_target".to_owned());
            }
            let mut claims = claims();
            claims.repository_id = repository_id;
            claims.ref_protected = ref_protected;
            claims.event_name = "pull_request_target".to_owned();
            prop_assert_eq!(evaluate_oidc_claims(&claims, &policy).unwrap(), TrustTier::Swarm);
        }

        #[test]
        fn blessed_requires_every_condition(
            repository_id in "[0-9]{1,3}",
            allowlisted in "[0-9]{1,3}",
            ref_protected in any::<bool>(),
            event in "[a-z_]{1,20}",
        ) {
            let mut policy = policy();
            policy.repository_ids = vec![allowlisted.clone()];
            let mut claims = claims();
            claims.repository_id = repository_id.clone();
            claims.ref_protected = ref_protected;
            claims.event_name = event.clone();
            let tier = evaluate_oidc_claims(&claims, &policy).unwrap();
            if tier == TrustTier::Blessed {
                prop_assert_eq!(repository_id, allowlisted);
                prop_assert!(ref_protected);
                prop_assert!(policy.allowed_events.contains(&event));
            }
        }

        #[test]
        fn identifier_matches_its_grammar(value in "\\PC{0,70}") {
            let grammar_ok = (1..=64).contains(&value.len())
                && value.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                && value.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
            prop_assert_eq!(TenantId::new(value).is_ok(), grammar_ok);
        }
    }
}
