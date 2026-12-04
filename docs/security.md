# Security & Threat Model

Cachette is built to be shared across trusted release CI, untrusted feature branches, developer laptops, and autonomous coding agents without allowing untrusted workloads to poison trusted outputs or corrupt local worktrees.

---

## 1. Two-Tier Trust Isolation (`blessed` vs `swarm`)

* **Server-assigned tenancy:** Every static token and OIDC policy binds a `(tenant, author, role)` tuple on the server. Client headers (`TURBO_TEAM`, custom paths, etc.) can never switch tenants or elevate roles.
* **One-way visibility:**
  * `blessed` tokens **never read `swarm`** — only `blessed`.
  * `swarm` and `read` tokens read `blessed` first, then `swarm`.
* **First-writer-wins in `swarm`:** `swarm` uploads publish with `hard_link` and reject overwrites of existing unexpired `swarm` entries or existing `blessed` keys, preventing a malicious PR from replacing an existing `swarm` object.
* **Bounded blast radius:** Every `swarm` author has an explicit payload quota (`swarm_author_quota`, default 2 GiB), every `swarm` entry expires (`swarm_default_ttl`, default 24 h), and `admin` tokens can wipe one author's `swarm` entries via `cachette purge-author --author <id>`.

---

## 2. GitHub Actions OIDC Verification

When `[oidc]` is configured on `cachette serve`:

* **Cryptographic verification:** Fetches GitHub's JWKS over HTTPS and verifies `RS256` / `RS384` / `RS512` / `ES256` signatures directly via `ring` (`forbid(unsafe_code)`).
* **Strict claim checks:** Validates `iss == "https://token.actions.githubusercontent.com"`, exact `aud`, `exp`/`nbf` timestamps, and `repository_id` against the explicit allowlist.
* **Fail-closed `blessed` promotion:** A token is granted `blessed` **only** when all of the following hold:
  1. `repository_id` is in `repository_ids` (tenant becomes `github-<repository_id>`),
  2. `ref_protected == true` (cannot be disabled in config — `require_protected_ref = false` is rejected at startup),
  3. `event_name` is in `allowed_events` (default `["push", "schedule", "release", "workflow_dispatch"]`), and
  4. `event_name != "pull_request_target"` (hardcoded demotion to `swarm`, even if listed in `allowed_events`).
* Every other valid token from an allowlisted repository receives a short-lived `swarm` token (`token_ttl_secs`, default 3600 s).

---

## 3. Lease Fencing & Coordination

* Remote execution claims (`POST /api/v1/exec/claim`) return a strictly monotonic `attempt_id` **and** a 128-bit opaque `lease_token` (never revealed in `Busy` responses).
* Both `PUT /api/v1/actions/{key}/outputs` and `POST /api/v1/exec/complete` require the matching `(attempt_id, lease_token)`.
* If a newer generation supersedes the lineage or a lease expires, the old leader's lease is atomically invalidated and its late publish is rejected with `409 Conflict`.
* For `build` tasks, clients never call `complete` if the outputs archive upload fails, and downloads verify the BLAKE3 digest against `verdict.outputs_hash` before accepting an archive.

---

## 4. Local Execution & Worktree Integrity

* **Anti-ABA CoW snapshots:** Cacheable tasks (`check`, `build`) run on an independent copy-on-write snapshot (`reflink_or_copy`, never hardlinks), and the action key is hashed from the snapshot itself. Editing the worktree mid-run (`A → B → A`) cannot poison the cache or corrupt outputs.
* **Locked, hostile-archive output restoration:** Before writing `build` outputs into a worktree, the guardian acquires a per-worktree `flock` (`worktree.lock`), verifies the live worktree still matches the snapshot fingerprint (if not, skips restoration and exits `76` — never a false green), and validates every tar entry against:
  * absolute paths, `..` traversal, `.git` components (case-insensitive),
  * entries outside declared output roots or under symlinks,
  * symlink targets escaping their output root,
  * decompression bombs (`max_extract_bytes`, default 512 MiB).
  Extraction stages into a temporary directory and rolls back if any root fails.
* **Kernel-backed host slots:** Each running job is owned by a detached guardian (`setsid` + its own `PGID`) holding an `O_CLOEXEC` `flock` on `jobs/<id>/lock`. The lock is released only after the entire process group has exited and `exit.json` is written.

---

## 5. Secrets, Memory Safety & Process Sandboxing

* **Secret isolation:**
  * `job.json` (which stores resolved task env) and per-token credential files under `state_dir/tokens/` are created atomically with mode `0600`.
  * `sensitive_env` values are hashed into the action key but replaced with `<redacted>` in stored manifests and `cachette diagnose`.
  * `passthrough_env` values are never stored in `ActionManifest` or `diagnose`.
  * `mode = "run"` captures the caller's environment per job and never inherits the daemon's environment.
* **Memory safety:** `#![forbid(unsafe_code)]` is enforced workspace-wide, checked in CI with `cargo clippy -- -D warnings` and `cargo deny check`.
* **Transport security:** Use `[tls]` (`--tls-cert` / `--tls-key`) or terminate TLS at a reverse proxy / VPN (e.g., WireGuard / Tailscale) so bearer tokens never traverse untrusted networks in cleartext.
* **Hardened deployment:** [contrib/systemd/cachette.service](../contrib/systemd/cachette.service) runs with `DynamicUser=yes`, `LoadCredential`, `ProtectSystem=strict`, `MemoryDenyWriteExecute=yes`, and strict syscall filtering.
