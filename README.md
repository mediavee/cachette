# Cachette

**An agent-aware local execution supervisor and multi-protocol build/test cache with strict trust domains — in a single 8.1 MiB safe-Rust binary.**

[![Rust 2024](https://img.shields.io/badge/Rust-2024%20(MSRV%201.90)-e54d2e?style=flat-square&logo=rust&logoColor=white)](Cargo.toml)
[![forbid(unsafe_code)](https://img.shields.io/badge/workspace-forbid(unsafe__code)-10b981?style=flat-square)](Cargo.toml)
[![License](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-6366f1?style=flat-square)](LICENSE)

Running dozens of AI coding agents (Claude Code, Codex, Cursor, CI workers) in parallel breaks classic dev and CI infrastructure:
- **Zombie builds on dead SHAs:** a PR rebases mid-build and leaves a 30-minute build holding the host's only heavy slot.
- **Harness timeouts vs long builds:** killing the CLI wrapper orphans child builds or forces agents to wait past LLM prompt-cache TTLs.
- **Cache churn & poisoning:** letting untrusted PRs/agents write into the same LRU as `main` evicts or poisons trusted artifacts; keeping them read-only wastes CPU recompiling identical worktrees.
- **False greens:** naïve command caching publishes stale verdicts when files change mid-run or skips restoring build outputs.

Cachette solves both layers with **zero external service dependencies** (no Redis, no Postgres):

1. **Local execution supervisor (`cachette exec`)** — host-owned capacity backed by kernel locks (`flock` `O_CLOEXEC`) and detached job guardians (`__run-job` with `setsid` + `PGID`), bounded `--wait-max` + `attach`, generation-ordered `supersede` (plus optional `--watch-head`), CoW/independent input snapshots (anti-ABA), locked output materialisation, flake detection, and `diagnose`.
2. **Multi-protocol two-tier cache server (`cachette serve`)** — strict trust domains (`blessed` never reads `swarm`), direct-file storage + SQLite WAL accounting, per-author quotas/TTL/purge, `min_free_disk` guard, GitHub Actions OIDC (`ring` RS256/ES256 JWKS verification, rejecting `pull_request_target` from `blessed`), and native endpoints for **Gradle**, **sccache**, **Turborepo v8**, **Bazel HTTP**, and **Cachette Action API v1**.

---

## Quick Start

### Build

```sh
cargo build --release --bin cachette
```

### 1. Local execution supervision (`cachette exec`)

```sh
# Generate a minimal, validated cachette.toml for Cargo / Gradle / Turbo / Go / Pytest
cachette init

# Run an ad-hoc command under host slots with bounded wait (exits 75 if still running)
cachette exec --slot build-large --wait-max 240s -- cargo test --workspace

# Re-attach later and stream full stdout/stderr until the real exit code
cachette attach <job-id>

# Cancel obsolete runs on a rebased PR lineage (older generations are ignored)
cachette supersede --repo org/app --lineage pr-42 --gen 3

# Inspect active jobs, queue, slots, flakes, and key diffs (sensitive env vars redacted)
cachette status
cachette diagnose
cachette doctor
```

### 2. Multi-protocol two-tier cache server (`cachette serve`)

```sh
cachette serve \
  --listen 127.0.0.1:8080 \
  --data-dir /var/lib/cachette \
  --tokens contrib/cachette-server.example.toml \
  --blessed-max-size 20GiB \
  --swarm-max-size 20GiB \
  --min-free-disk 5GiB
```

| Endpoint | Protocol | Trust & behaviour |
| :--- | :--- | :--- |
| `/gradle/<key>` | Gradle `HttpBuildCache` | `GET`/`HEAD`/`PUT`, tested with real Gradle (`FROM-CACHE` across directories) |
| `/sccache/<key>` | `sccache` WebDAV | `GET`/`HEAD`/`PUT`/`PROPFIND`/`MKCOL`, tested with real `sccache` |
| `/v8/artifacts/*` | Turborepo Remote Cache v8 | `status`, `HEAD`/`GET`/`PUT` (`x-artifact-tag`, `x-artifact-duration`), batch `POST`, `events` |
| `/bazel/ac/<sha256>` & `/bazel/cas/<sha256>` | Bazel HTTP cache | Preserves external SHA-256 digest and verifies CAS integrity |
| `/api/v1/*` | Action & control API | `exec/claim` (monotonic `attempt_id` fencing), `exec/complete`, `exec/supersede`, `actions/{key}/{verdict,outputs}`, `auth/oidc`, `flakes`, `admin/purge` |
| `/healthz`, `/metrics` | Ops & Prometheus | JSON health probe + pre-registered Prometheus counters/histograms |

Run `cachette setup --server https://cachette.internal:8080 --gradle --sccache --turbo` to print (or `--apply` idempotently with backup) client snippets.

---

## Core Design Guarantees

### Three separated identities
* **Capacity belongs to the host:** each running job is owned by a detached guardian (`cachette __run-job <id>`) holding a kernel `flock` (`O_CLOEXEC`) on `jobs/<id>/lock`, writing directly to `O_APPEND` log files without daemon pipes, and waiting for the entire process group (`PGID`) to exit before writing `exit.json` and releasing the lock. If `cachette-daemon` crashes and restarts, it rescans `jobs/*/lock` (`LOCK_NB`) and preserves occupied slots.
* **Results belong to an action:** three explicit modes in `cachette.toml`:
  * `mode = "run"` (default) — slots, detached execution, `--wait-max`, `supersede`; never cached or singleflighted.
  * `mode = "check"` — pure verdict (`exit_code` + logs); runs on an independent CoW/copied snapshot (`reflink_or_copy`, never hardlinks) to eliminate A→B→A races.
  * `mode = "build"` — requires `outputs = [...]` strictly disjoint from `inputs` and outside `.git`; archives `outputs.tar.zst`, validates every entry against path traversal and symlink escapes, and materialises under a per-worktree write lock (`worktree.lock`) via staging + per-root rename.
* **Cancellation belongs to subscribers:** keyed by `(repo, lineage, task, generation)`. Delayed older generations are ignored; protected refs (`main`, `release/*`) cannot be cancelled by default; a shared job is only killed when its last subscriber retires.

### Strict trust domains (zero cache poisoning)
* **`blessed`** (CI on protected refs, or OIDC GitHub Actions with `repository_id` allowlist + `ref_protected == true` + exact `aud` + `event_name` in `{push, schedule, release, workflow_dispatch}` — **`pull_request_target` is always demoted to `swarm`**): reads **only `blessed`**, writes `blessed` under its own LRU budget.
* **`swarm`** (PRs, parallel agents): reads `blessed` then `swarm`, writes **only `swarm`** under first-writer-wins (`hard_link` + `unlink`), per-author quotas/TTL, and admin `purge-author`.
* **`read`**: reads `blessed` then `swarm`, cannot write.
* Tenants are always derived from the authenticated token, never from client headers or paths.

---

## Measured Numbers & Real-Client Verification

Measured locally on **macOS arm64 (Apple M4)** against the release binary (`8.12 MiB`, `cargo build --release --bin cachette`), loopback HTTP/1.1 keep-alive, `--durability fast`, hot OS page cache. Reproduce with `python3 scripts/bench.py target/release/cachette` and `bash scripts/test-clients.sh all target/release/cachette`.

### CLI & Daemon Footprint
* **Binary size:** `8.12 MiB`
* **`cachette --version`:** `3.66 ms` median (`4.45 ms` p95)
* **`cachette status`:** `5.37 ms` median (`6.22 ms` p95)
* **`cachette exec -- /usr/bin/true` (detached guardian + PGID + flock):** `50.39 ms` median (`59.30 ms` p95)
* **Server idle RSS:** `6.8 MiB`

### HTTP Store Throughput & Peak RSS

| Operation | Object Size | Concurrency | Reqs | RPS | MiB/s | p50 ms | p95 ms | Peak RSS | Errors |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| GET | 4 KiB | 16 | 1 600 | 22 063 | 86 | 0.54 | 1.49 | 8.4 MiB | 0 |
| PUT (`fast`) | 4 KiB | 16 | 400 | 7 256 | 28 | 1.89 | 3.47 | 9.4 MiB | 0 |
| GET | 64 KiB | 16 | 1 200 | 20 719 | 1 295 | 0.59 | 1.53 | 9.8 MiB | 0 |
| PUT (`fast`) | 64 KiB | 16 | 320 | 6 483 | 405 | 2.18 | 3.56 | 10.3 MiB | 0 |
| GET | 1 MiB | 16 | 400 | 4 341 | 4 341 | 3.37 | 5.65 | 13.4 MiB | 0 |
| PUT (`fast`) | 1 MiB | 16 | 128 | 1 626 | 1 626 | 8.40 | 14.74 | 16.5 MiB | 0 |
| GET | 32 MiB | 64 | 64 | 161 | 5 167 | 227.71 | 358.55 | **18.0 MiB** | 0 |
| PUT (`fast`) | 32 MiB | 16 | 16 | 120 | 3 843 | 128.61 | 132.14 | **18.8 MiB** | 0 |

> **Honest limits:** `scripts/bench.py` uses Python `http.client` (so small-object RPS is client-bound) on loopback with `--durability fast` and hot page cache. With `--durability durable` (`fsync` per write), PUT throughput is bounded by disk sync latency.

### Real-client checks (`scripts/test-clients.sh`)
* **`sccache 0.20.1`** (`/sccache/`): `blessed` fill → `swarm` read in a clean target dir → `100.00%` Rust remote cache hit.
* **Gradle** (`/gradle/`): `blessed` fill → `swarm` read in a separate directory with local cache off → `:compileJava FROM-CACHE`.
* **Turborepo v8** (`/v8/artifacts/*`) + **Bazel CAS** (`/bazel/cas/<sha256>`): metadata preservation, batch query, events, and `blessed` 404 isolation against `swarm` writes.

---

## Architecture & Workspace

```text
crates/
├── cachette-core/    # Pure domain types, trust roles, OIDC policy, config, BLAKE3 action hashing, protocols
├── cachette-exec/    # Local daemon, detached __run-job guardian, flock/PGID, CoW snapshots, outputs, local cache
├── cachette-store/   # Direct-file (tenant, tier) store, SQLite WAL accounting, striped PUT/evict locks, min_free_disk
├── cachette-server/  # Axum/Hyper server (Gradle, sccache, Turbo v8, Bazel HTTP, API v1), ring RS256/ES256 OIDC, metrics
└── cachette-cli/     # Single binary (synchronous ureq CLI; Tokio only in `serve`; mimalloc on musl)
integrations/
├── github-action/    # Reusable GitHub Action with OIDC exchange and `cachette exec`
└── gitlab-ci/        # Reusable GitLab CI template
contrib/              # Example server/host configs and hardened systemd unit
```

## Development Gate

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
```

## License

Dual-licensed under [MIT](LICENSE) or Apache-2.0.
