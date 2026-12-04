//! The optional HTTP client for the remote Cachette server.
//!
//! Every call degrades gracefully: an unreachable, slow or misbehaving server yields `None` or
//! `false`, never an error, and local execution carries on alone.

use std::fmt;
use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::time::Duration;

use cachette_core::action::ActionVerdict;
use cachette_core::key::ContentHash;
use cachette_core::protocol::{ClaimRequest, ClaimResponse, CompleteRequest, FlakeEvent};
use serde::Serialize;
use serde::de::DeserializeOwned;
use ureq::Agent;
use ureq::SendBody;

use crate::outputs::hash_file;

/// `POST`: ask to execute an action under a singleflight lease.
pub const PATH_CLAIM: &str = "/api/v1/exec/claim";
/// `POST`: publish the verdict of a claimed action.
pub const PATH_COMPLETE: &str = "/api/v1/exec/complete";
/// `POST`: report a flake.
pub const PATH_FLAKES: &str = "/api/v1/flakes";

fn verdict_path(key: &ContentHash) -> String {
    format!("/api/v1/actions/{key}/verdict")
}

fn outputs_path(key: &ContentHash) -> String {
    format!("/api/v1/actions/{key}/outputs")
}

/// Header that fences an outputs upload with the attempt of a granted claim.
pub const HEADER_ATTEMPT_ID: &str = "x-cachette-attempt-id";
/// Header carrying the secret of the granted claim, next to [`HEADER_ATTEMPT_ID`].
pub const HEADER_LEASE_TOKEN: &str = "x-cachette-lease-token";

/// What a granted claim gives the right to publish under.
#[derive(Clone, PartialEq, Eq)]
pub struct Lease {
    /// Fencing token of the claim.
    pub attempt_id: u64,
    /// The credential that proves the holder is the one that was granted.
    pub lease_token: String,
}

impl fmt::Debug for Lease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("attempt_id", &self.attempt_id)
            .field("lease_token", &"<redacted>")
            .finish()
    }
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(600);

/// Client of a remote Cachette server.
#[derive(Clone)]
pub struct RemoteClient {
    agent: Agent,
    transfer_agent: Agent,
    base: String,
    token: Option<String>,
}

impl fmt::Debug for RemoteClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteClient")
            .field("base", &self.base)
            .field("has_token", &self.token.is_some())
            .finish_non_exhaustive()
    }
}

fn agent(timeout: Duration) -> Agent {
    Agent::config_builder()
        .timeout_connect(Some(CONNECT_TIMEOUT))
        .timeout_global(Some(timeout))
        .http_status_as_error(false)
        .build()
        .into()
}

impl RemoteClient {
    /// Builds a client for `server_url` with an optional bearer token.
    pub fn new(server_url: &str, token: Option<String>) -> Self {
        let token = token
            .map(|text| text.trim().to_owned())
            .filter(|text| !text.is_empty());
        Self {
            agent: agent(REQUEST_TIMEOUT),
            transfer_agent: agent(TRANSFER_TIMEOUT),
            base: server_url.trim_end_matches('/').to_owned(),
            token,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn auth(&self) -> String {
        self.token
            .as_ref()
            .map_or_else(String::new, |token| format!("Bearer {token}"))
    }

    fn post_json<B: Serialize, R: DeserializeOwned>(&self, path: &str, body: &B) -> Option<R> {
        let mut request = self.agent.post(self.url(path));
        if self.token.is_some() {
            request = request.header("Authorization", self.auth());
        }
        let mut response = request
            .send_json(body)
            .map_err(|e| tracing::debug!("{path}: {e}"))
            .ok()?;
        if !response.status().is_success() {
            tracing::debug!("{path}: HTTP {}", response.status());
            return None;
        }
        response.body_mut().read_json().ok()
    }

    /// Asks the server whether this host may execute `request.action_key`.
    pub fn claim(&self, request: &ClaimRequest) -> Option<ClaimResponse> {
        self.post_json(PATH_CLAIM, request)
    }

    /// Publishes a verdict under the fencing token of a granted claim.
    pub fn complete(&self, request: &CompleteRequest) -> bool {
        self.post_json::<_, serde_json::Value>(PATH_COMPLETE, request)
            .is_some()
    }

    /// Tells the server about a flake.
    pub fn report_flake(&self, event: &FlakeEvent) -> bool {
        self.post_json::<_, serde_json::Value>(PATH_FLAKES, event)
            .is_some()
    }

    fn get(&self, agent: &Agent, path: &str) -> Option<ureq::http::Response<ureq::Body>> {
        let mut request = agent.get(self.url(path));
        if self.token.is_some() {
            request = request.header("Authorization", self.auth());
        }
        let response = request
            .call()
            .map_err(|e| tracing::debug!("{path}: {e}"))
            .ok()?;
        response.status().is_success().then_some(response)
    }

    /// The verdict recorded for an action, if the server has one.
    pub fn fetch_verdict(&self, key: &ContentHash) -> Option<ActionVerdict> {
        let verdict: ActionVerdict = self
            .get(&self.agent, &verdict_path(key))?
            .body_mut()
            .read_json()
            .ok()?;
        (verdict.action_key == *key).then_some(verdict)
    }

    /// Downloads the outputs archive of an action to `dest`.
    ///
    /// The archive is kept only when its BLAKE3 digest equals `expected` (the `outputs_hash` of
    /// the verdict).
    pub fn download_outputs(&self, key: &ContentHash, expected: &ContentHash, dest: &Path) -> bool {
        let Some(mut response) = self.get(&self.transfer_agent, &outputs_path(key)) else {
            return false;
        };
        let copied = File::create(dest).and_then(|mut file| {
            io::copy(&mut response.body_mut().as_reader(), &mut file).map(drop)
        });
        let verified = copied.is_ok()
            && hash_file(dest)
                .map_err(|e| tracing::debug!("{}: {e}", dest.display()))
                .is_ok_and(|actual| actual == *expected);
        if !verified {
            let _ = fs::remove_file(dest);
        }
        verified
    }

    /// Uploads the outputs archive of an action fenced by `lease`.
    pub fn upload_outputs(&self, key: &ContentHash, archive: &Path, lease: Option<&Lease>) -> bool {
        let Ok(mut file) = File::open(archive) else {
            return false;
        };
        let Ok(len) = file.metadata().map(|m| m.len()) else {
            return false;
        };
        let path = outputs_path(key);
        let mut request = self.transfer_agent.put(self.url(&path));
        if self.token.is_some() {
            request = request.header("Authorization", self.auth());
        }
        if let Some(lease) = lease {
            request = request
                .header(HEADER_ATTEMPT_ID, lease.attempt_id.to_string())
                .header(HEADER_LEASE_TOKEN, &lease.lease_token);
        }
        // Without it `SendBody::from_reader` falls back to chunked encoding.
        request = request.header("Content-Length", len.to_string());
        request
            .send(SendBody::from_reader(&mut file))
            .map_err(|e| tracing::debug!("{path}: {e}"))
            .is_ok_and(|response| response.status().is_success())
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    #[test]
    fn an_offline_server_degrades_to_nothing() {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let client = RemoteClient::new(&format!("http://127.0.0.1:{port}/"), None);
        let key = ContentHash::of(b"k");
        assert!(client.fetch_verdict(&key).is_none());
        let claim = ClaimRequest {
            action_key: key,
            host_id: "h".to_owned(),
            task_name: "t".to_owned(),
            lease_secs: 60,
        };
        assert!(client.claim(&claim).is_none());
        let dir = tempfile::tempdir().unwrap();
        assert!(!client.download_outputs(&key, &key, &dir.path().join("o")));
        assert!(!dir.path().join("o").exists());
        let archive = dir.path().join("a");
        fs::write(&archive, "x").unwrap();
        let lease = Lease {
            attempt_id: 1,
            lease_token: "t".to_owned(),
        };
        assert!(!client.upload_outputs(&key, &archive, Some(&lease)));
    }
}
