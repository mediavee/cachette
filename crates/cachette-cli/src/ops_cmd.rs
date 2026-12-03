//! Day-to-day operations: `supersede`, `status`, `diagnose`, `purge-author`, `oidc-login`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytesize::ByteSize;
use cachette_core::action::ManifestDiff;
use cachette_core::auth::AuthorId;
use cachette_core::protocol::{
    AdminPurgeRequest, AdminPurgeResponse, FlakeEvent, JobState, JobSummary, LineageSpec,
    OidcExchangeRequest, OidcExchangeResponse, SupersedeApiRequest,
};
use cachette_exec::job::JobRecord;
use cachette_exec::remote::RemoteClient;
use cachette_exec::{Client, DaemonStatus, ExecError, LocalCache, StateLayout};
use serde::Serialize;
use serde_json::{Value, json};

use crate::cli::{DiagnoseArgs, OidcLoginArgs, PurgeAuthorArgs, StatusArgs, SupersedeArgs};
use crate::common::{http_agent, join_url, load_host, out, out_json};

const FLAKES_SHOWN: usize = 10;
const FINISHED_SHOWN: usize = 5;

pub(crate) fn supersede(args: &SupersedeArgs) -> Result<()> {
    let mut host = load_host(&args.state)?;
    host.apply_server(&args.server, None)?;
    let lineage = LineageSpec {
        repo: args.repo.clone(),
        lineage: args.lineage.clone(),
        task: args.task.clone().unwrap_or_default(),
        generation: args.generation,
        protected_ref: false,
    };

    // No daemon means nothing runs here: that is an answer, not an error.
    match Client::new(host.state_dir()).supersede(lineage) {
        Ok(outcome) => out(&format!(
            "local: {} job(s) cancelled, {} subscription(s) removed{}",
            outcome.cancelled_jobs.len(),
            outcome.removed_subscriptions,
            if outcome.stale {
                " (stale generation, nothing changed)"
            } else {
                ""
            }
        ))?,
        Err(ExecError::DaemonUnavailable(_)) => out("local: no daemon is running")?,
        Err(error) => return Err(error.into()),
    }

    match RemoteClient::from_host(&host.config) {
        Some(remote) => {
            let accepted = remote.supersede(&SupersedeApiRequest {
                repo: args.repo.clone(),
                lineage: args.lineage.clone(),
                generation: args.generation,
                task: args.task.clone(),
            });
            out(if accepted {
                "server: accepted"
            } else {
                "server: unreachable or refused (the local result stands)"
            })?;
        }
        None => out("server: none configured")?,
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct SlotUsage {
    capacity: u32,
    used: u32,
}

#[derive(Debug, Serialize)]
struct StatusReport {
    daemon: Option<DaemonInfo>,
    active: Vec<JobSummary>,
    finished: Vec<JobSummary>,
    slots: BTreeMap<String, SlotUsage>,
    flakes: Vec<FlakeEvent>,
}

#[derive(Debug, Serialize)]
struct DaemonInfo {
    version: String,
    protocol_version: u32,
}

/// The cores each pool hands to running jobs, read from the records the daemon wrote.
fn slot_usage(
    layout: &StateLayout,
    capacity: &BTreeMap<String, u32>,
    running: &[&JobSummary],
) -> BTreeMap<String, SlotUsage> {
    let mut slots: BTreeMap<String, SlotUsage> = capacity
        .iter()
        .map(|(pool, capacity)| {
            (
                pool.clone(),
                SlotUsage {
                    capacity: *capacity,
                    used: 0,
                },
            )
        })
        .collect();
    for job in running {
        let record = fs::read(layout.job(job.job_id).record)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<JobRecord>(&bytes).ok());
        if let Some(record) = record
            && let Some(slot) = slots.get_mut(&record.spec.task.slot)
        {
            slot.used = slot.used.saturating_add(record.spec.task.weight_cores);
        }
    }
    slots
}

pub(crate) fn status(args: &StatusArgs) -> Result<()> {
    let host = load_host(&args.state)?;
    let layout = StateLayout::new(host.state_dir());
    let daemon = match Client::new(host.state_dir()).daemon_status() {
        Ok(status) => Some(status),
        Err(ExecError::DaemonUnavailable(_)) => None,
        Err(error) => return Err(error.into()),
    };
    let (info, jobs) = daemon.map_or(
        (None, Vec::new()),
        |DaemonStatus {
             version,
             protocol_version,
             jobs,
         }| {
            (
                Some(DaemonInfo {
                    version,
                    protocol_version,
                }),
                jobs,
            )
        },
    );
    let (finished, active): (Vec<_>, Vec<_>) =
        jobs.into_iter().partition(|job| job.state.is_terminal());
    let running: Vec<&JobSummary> = active
        .iter()
        .filter(|job| job.state == JobState::Running)
        .collect();
    let slots = slot_usage(&layout, &host.config.slots, &running);
    let flakes = if host.state_dir().is_dir() {
        let cache = LocalCache::open(&layout, host.config.local_cache_max_bytes)?;
        let mut flakes = cache.flakes()?;
        flakes.drain(..flakes.len().saturating_sub(FLAKES_SHOWN));
        flakes
    } else {
        Vec::new()
    };
    let skip = finished.len().saturating_sub(FINISHED_SHOWN);
    let finished = finished.into_iter().skip(skip).collect();
    let report = StatusReport {
        daemon: info,
        active,
        finished,
        slots,
        flakes,
    };
    if args.json {
        return out_json(&report);
    }
    print_status(&report)
}

fn print_status(report: &StatusReport) -> Result<()> {
    match &report.daemon {
        Some(daemon) => out(&format!("daemon: running (cachette {})", daemon.version))?,
        None => out("daemon: not running (it starts on the next `cachette exec`)")?,
    }
    for (pool, usage) in &report.slots {
        out(&format!(
            "slot {pool}: {}/{} cores in use",
            usage.used, usage.capacity
        ))?;
    }
    if report.active.is_empty() {
        out("active jobs: none")?;
    }
    for job in &report.active {
        let position = job
            .queue_pos
            .map_or_else(String::new, |pos| format!(" (queue position {pos})"));
        out(&format!(
            "{:?} {} for {}ms{position}",
            job.state, job.job_id, job.elapsed_ms
        ))?;
    }
    for job in &report.finished {
        out(&format!(
            "{:?} {} exit {}{}",
            job.state,
            job.job_id,
            job.exit_code
                .map_or_else(|| "-".to_owned(), |code| code.to_string()),
            if job.cache_hit { " (cache hit)" } else { "" }
        ))?;
    }
    for flake in &report.flakes {
        out(&format!(
            "flake: task {} on {} (exit {} then {})",
            flake.task_name, flake.host_id, flake.first_exit_code, flake.second_exit_code
        ))?;
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct TaskDiagnosis {
    task: String,
    /// `None` when fewer than two runs are known.
    diffs: Option<Vec<ManifestDiff>>,
    flakes: Vec<FlakeEvent>,
}

/// One line per difference. Sensitive values arrive already redacted.
fn describe(diff: &ManifestDiff) -> String {
    let shown = |value: &Option<String>| {
        value
            .as_deref()
            .map_or("(absent)".to_owned(), str::to_owned)
    };
    match diff {
        ManifestDiff::FieldChanged { field, left, right } => {
            format!("{field}: {left} -> {right}")
        }
        ManifestDiff::EnvChanged { key, left, right } => {
            format!("env {key}: {} -> {}", shown(left), shown(right))
        }
        ManifestDiff::ProbeChanged { name, left, right } => {
            format!("probe {name}: {} -> {}", shown(left), shown(right))
        }
        ManifestDiff::InputAdded { input } => format!("input added: {}", input.path),
        ManifestDiff::InputRemoved { input } => format!("input removed: {}", input.path),
        ManifestDiff::InputModified { path, .. } => format!("input modified: {path}"),
        other => format!("{other:?}"),
    }
}

/// The tasks that have a history on this host.
fn known_tasks(layout: &StateLayout) -> Vec<String> {
    let mut tasks: Vec<String> = fs::read_dir(layout.root().join("recent"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            (path.extension()? == "json")
                .then(|| {
                    path.file_stem()
                        .map(|stem| stem.to_string_lossy().into_owned())
                })
                .flatten()
        })
        .collect();
    tasks.sort();
    tasks
}

pub(crate) fn diagnose(args: &DiagnoseArgs) -> Result<()> {
    let host = load_host(&args.state)?;
    let layout = StateLayout::new(host.state_dir());
    let tasks = match &args.task {
        Some(task) => vec![task.clone()],
        None => known_tasks(&layout),
    };
    if !host.state_dir().is_dir() {
        bail!(
            "no state at {}: nothing ran here yet",
            host.state_dir().display()
        );
    }
    let cache = LocalCache::open(&layout, host.config.local_cache_max_bytes)?;
    let flakes = cache.flakes()?;
    let mut report = Vec::new();
    for task in tasks {
        report.push(TaskDiagnosis {
            diffs: cache.diagnose_latest(&task)?,
            flakes: flakes
                .iter()
                .filter(|f| f.task_name == task)
                .cloned()
                .collect(),
            task,
        });
    }
    if args.json {
        return out_json(&report);
    }
    if report.is_empty() {
        return out("no task has run on this host yet");
    }
    for entry in &report {
        match &entry.diffs {
            None => out(&format!(
                "{}: fewer than two runs recorded, nothing to compare",
                entry.task
            ))?,
            Some(diffs) if diffs.is_empty() => out(&format!(
                "{}: the two latest runs have identical manifests",
                entry.task
            ))?,
            Some(diffs) => {
                out(&format!(
                    "{}: what changed between the two latest runs",
                    entry.task
                ))?;
                for diff in diffs {
                    out(&format!("  {}", describe(diff)))?;
                }
            }
        }
        for flake in &entry.flakes {
            out(&format!(
                "  flake on {}: exit {} then {} (action {})",
                flake.host_id, flake.first_exit_code, flake.second_exit_code, flake.action_key
            ))?;
        }
    }
    Ok(())
}

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

/// Reads the body of a failed call for the message, without ever echoing a request secret.
fn failure(what: &str, status: u16, body: &str) -> anyhow::Error {
    let body = body.trim();
    if body.is_empty() {
        anyhow::anyhow!("{what} failed: HTTP {status}")
    } else {
        anyhow::anyhow!("{what} failed: HTTP {status}: {body}")
    }
}

pub(crate) fn purge_author(args: &PurgeAuthorArgs) -> Result<()> {
    let author = AuthorId::new(&args.author)?;
    let body = AdminPurgeRequest {
        author,
        older_than_secs: args.older_than.map(|age| age.as_secs()),
    };
    let mut response = http_agent(Duration::from_secs(60))
        .post(join_url(&args.server, "/api/v1/admin/purge"))
        .header("Authorization", bearer(&args.token))
        .send_json(&body)
        .context("cannot reach the server")?;
    let status = response.status().as_u16();
    if !response.status().is_success() {
        let text = response.body_mut().read_to_string().unwrap_or_default();
        return Err(failure("purge", status, &text));
    }
    let purged: AdminPurgeResponse = response.body_mut().read_json()?;
    out(&format!(
        "purged {} entries of {}, {} freed",
        purged.removed_entries,
        args.author,
        ByteSize(purged.freed_bytes)
    ))
}

/// Percent-encodes everything but the unreserved characters of RFC 3986.
fn percent_encode(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

/// Asks the GitHub Actions runtime for an OIDC token whose audience is `audience`.
fn request_github_jwt(audience: &str) -> Result<String> {
    let url = std::env::var("ACTIONS_ID_TOKEN_REQUEST_URL")
        .context("no --jwt, and ACTIONS_ID_TOKEN_REQUEST_URL is not set (needs `permissions: id-token: write`)")?;
    let bearer_token = std::env::var("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
        .context("ACTIONS_ID_TOKEN_REQUEST_TOKEN is not set")?;
    let separator = if url.contains('?') { '&' } else { '?' };
    let mut response = http_agent(Duration::from_secs(30))
        .get(format!(
            "{url}{separator}audience={}",
            percent_encode(audience)
        ))
        .header("Authorization", bearer(&bearer_token))
        .call()
        .context("cannot reach the GitHub token service")?;
    let status = response.status().as_u16();
    if !response.status().is_success() {
        let text = response.body_mut().read_to_string().unwrap_or_default();
        return Err(failure("GitHub OIDC token request", status, &text));
    }
    let body: Value = response.body_mut().read_json()?;
    body.get("value")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .context("the GitHub token service answered without a `value`")
}

/// The tenant the server will assign: `github-<repository_id>`, from the unverified claims.
fn tenant_of_jwt(jwt: &str) -> Result<String> {
    let payload = jwt.split('.').nth(1).context("the JWT has no payload")?;
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .context("the JWT payload is not base64url")?;
    let claims: Value = serde_json::from_slice(&bytes).context("the JWT payload is not JSON")?;
    let repository_id = claims
        .get("repository_id")
        .and_then(Value::as_str)
        .context("the JWT has no `repository_id` claim")?;
    Ok(format!("github-{repository_id}"))
}

pub(crate) fn oidc_login(args: &OidcLoginArgs) -> Result<()> {
    let jwt = match &args.jwt {
        Some(jwt) => jwt.clone(),
        None => request_github_jwt(args.audience.as_deref().unwrap_or(&args.server))?,
    };
    if let Some(expected) = &args.tenant {
        let actual = tenant_of_jwt(&jwt)?;
        if &actual != expected {
            bail!("the token belongs to tenant {actual}, not {expected}");
        }
    }
    let mut response = http_agent(Duration::from_secs(30))
        .post(join_url(&args.server, "/api/v1/auth/oidc"))
        .send_json(&OidcExchangeRequest { id_token: jwt })
        .context("cannot reach the server")?;
    let status = response.status().as_u16();
    if !response.status().is_success() {
        let text = response.body_mut().read_to_string().unwrap_or_default();
        return Err(failure("OIDC exchange", status, &text));
    }
    let granted: OidcExchangeResponse = response.body_mut().read_json()?;
    let role = serde_json::to_value(granted.role)?;
    if args.json {
        return out_json(&json!({
            "token": granted.token,
            "role": role,
            "tier": granted.tier.as_str(),
            "expires_in_secs": granted.expires_in_secs,
        }));
    }
    // `key=value` lines append straight to `$GITHUB_OUTPUT` or `$GITHUB_ENV`.
    out(&format!("token={}", granted.token))?;
    out(&format!("role={}", role.as_str().unwrap_or_default()))?;
    out(&format!("tier={}", granted.tier))?;
    out(&format!("expires_in_secs={}", granted.expires_in_secs))
}

#[cfg(test)]
mod tests {
    use cachette_core::action::REDACTED;

    use super::*;

    #[test]
    fn percent_encoding_keeps_unreserved_characters_only() {
        assert_eq!(
            percent_encode("https://c.example/a b"),
            "https%3A%2F%2Fc.example%2Fa%20b"
        );
    }

    #[test]
    fn the_tenant_comes_from_the_repository_id_claim() {
        let payload = URL_SAFE_NO_PAD.encode(br#"{"repository_id":"42"}"#);
        assert_eq!(
            tenant_of_jwt(&format!("h.{payload}.s")).unwrap(),
            "github-42"
        );
        assert!(tenant_of_jwt("nonsense").is_err());
    }

    #[test]
    fn redacted_values_stay_redacted_in_descriptions() {
        let diff = ManifestDiff::EnvChanged {
            key: "TOKEN".to_owned(),
            left: Some(REDACTED.to_owned()),
            right: Some(REDACTED.to_owned()),
        };
        assert_eq!(describe(&diff), "env TOKEN: <redacted> -> <redacted>");
    }
}
