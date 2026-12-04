<div align="center">

# Cachette

**A fast, zero-dependency build & test cache server and local job supervisor — in a single 8.3 MiB safe-Rust binary.**

[![Rust 2024](https://img.shields.io/badge/Rust-2024%20(MSRV%201.90)-e54d2e?style=flat-square&logo=rust&logoColor=white)](Cargo.toml)
[![forbid(unsafe_code)](https://img.shields.io/badge/workspace-forbid(unsafe__code)-10b981?style=flat-square)](Cargo.toml)
[![License](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-6366f1?style=flat-square)](LICENSE)

*One binary for Gradle, sccache, Turborepo, Bazel, and any CLI task — with strict `blessed` / `swarm` trust domains, kernel-locked host slots, and detached job guardians.*

[Quick Start](#quick-start) · [Trust Model](#two-tier-trust-model) · [Benchmarks](#benchmarks--real-client-verification) · [Configuration](docs/configuration.md) · [Protocols](docs/protocols.md) · [Security](docs/security.md)

</div>

---

## Why Cachette?

Modern engineering workflows — high-concurrency CI runners, monorepos, and fleets of parallel AI coding agents (Claude Code, Codex, Cursor, Aider) — break classic build caches and shell wrappers in four predictable ways:

1. **Cache poisoning & LRU churn:** Letting untrusted pull requests or parallel agents write into the same cache as `main` either risks poisoning release builds or evicts hot `main` artifacts. Making PRs read-only wastes CPU recompiling identical branches over and over.
2. **Zombie builds on obsolete commits:** Pushing a new commit or rebasing a PR leaves old 20-minute builds burning CPU and holding the host's only heavy slot.
3. **Client timeouts vs long builds:** When an agent harness, SSH session, or CI step times out and kills the wrapper process, child compilers become orphans or lose all logs and progress.
4. **Silent false greens:** Naïve command caching hashes files before running, misses mid-run edits (`A → B → A`), or marks a build green without restoring its declared outputs.

Cachette solves both layers with **zero external services** (no Redis, no Postgres, no S3 required):

* **`cachette serve`** — A single-binary HTTP/HTTPS build cache supporting **Gradle**, **sccache**, **Turborepo v8**, **Bazel HTTP**, and **Cachette Action API v1**, with strict two-tier trust isolation (`blessed` vs `swarm`), GitHub Actions OIDC (`ring` RS256/ES256), direct-file storage, and SQLite WAL accounting.
* **`cachette exec`** — A local job supervisor and action cache with kernel-locked host slots (`flock` `O_CLOEXEC`), detached per-job guardians (`setsid` + `PGID`), live-streaming bounded waits (`--wait-max` + `attach`), generation-ordered `supersede` (plus `--watch-head`), CoW input snapshots, flake detection, and `diagnose`.

Both layers work together seamlessly or completely standalone: use `cachette serve` purely as a drop-in remote cache for Gradle/sccache/Turbo/Bazel, or use `cachette exec` purely locally with no server at all.

---

## Architecture at a Glance

```mermaid
flowchart LR
    subgraph Host["Developer Laptop / CI Runner / Agent Host"]
        CLI["cachette exec / attach / supersede"]
        Daemon["Local Daemon (disposable, Unix socket)"]
        Guardian["Detached Guardian (__run-job)\nsetsid + PGID + flock(O_CLOEXEC)"]
        Snap["CoW Snapshot + O_APPEND Logs\n+ Local Action Cache"]
        CLI -->|NDJSON| Daemon
        Daemon -->|spawns| Guardian
        CLI -.->|direct log tail & exit.json| Snap
        Guardian --> Snap
    end

    subgraph Server["cachette serve (Single Binary, ~7 MiB idle RSS)"]
        Auth["Static Tokens + GitHub OIDC\n(RS256/ES256 JWKS via ring)"]
        Proto["HTTP/1.1 + TLS Endpoints\n/gradle  /sccache  /v8/artifacts\n/bazel/{ac,cas}  /api/v1"]
        Blessed["blessed tier\n(protected refs only;\nnever reads swarm)"]
        Swarm["swarm tier\n(PRs & agents; first-writer-wins,\nper-author quota, TTL, purge)"]
        SQLite["Direct Files + SQLite WAL\n(per-tenant LRU & min_free_disk)"]
        Auth --> Proto
        Proto --> Blessed
        Proto --> Swarm
        Blessed --> SQLite
        Swarm --> SQLite
    end

    Guardian -->|optional Action API v1\nfenced leases & outputs| Proto
    Tools["Gradle / sccache /\nTurborepo / Bazel"] --> Proto
```

---

## Quick Start

### Install

**From source (Rust 1.90+):**

```sh
cargo build --release --bin cachette
install -m 0755 target/release/cachette /usr/local/bin/cachette
```

**Container image (scratch-based static musl binary with mimalloc):**

```sh
docker build -t cachette .
docker run --rm --stop-timeout 60 -p 8080:8080 -v cachette-data:/data \
  -v "$PWD/contrib/cachette-server.example.toml:/etc/cachette/server.toml:ro" \
  cachette serve --config /etc/cachette/server.toml --listen 0.0.0.0:8080 --data-dir /data
```

Prebuilt tarballs with `SHA256SUMS` for `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, and `aarch64-apple-darwin` are published on GitHub Releases.

---

### 1. Local Job Supervision & Action Caching (`cachette exec`)

Start immediately with zero config, or generate a validated `cachette.toml` for Cargo, Gradle, Go, Turborepo/Node, or Pytest:

```sh
# 1. Generate a starter cachette.toml for this repository
cachette init

# 2. Run an ad-hoc command under host slots, streaming live output up to --wait-max.
#    If still running after 240s, exits 75 while the job keeps running in its detached guardian.
cachette exec --slot heavy --wait-max 240s -- cargo test --workspace

# 3. Re-attach later from any shell or agent turn (replays full logs and real exit code)
cachette attach <job-id>

# 4. Cancel obsolete builds when a PR or branch moves to a newer generation
cachette supersede --repo acme/app --lineage pr-42 --gen 3

# 5. Inspect slots, active jobs, recent flakes, cache miss diffs, and host health
cachette status
cachette diagnose
cachette doctor
```

Example `cachette.toml` demonstrating the three explicit task modes (`run`, `check`, `build`) and `env` vs `passthrough_env`:

```toml
version = 1
server_url = "https://cache.example.com"
protected_refs = ["main", "release/*"]

# Pure verification: runs on an isolated CoW snapshot; exit 0 is cached & deduplicated.
[tasks.test]
mode = "check"
cmd = ["cargo", "test", "--workspace", "--locked"]
inputs = ["Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "src/**", "crates/**", "tests/**"]
env = ["RUSTFLAGS"]                    # hashed into the action key
passthrough_env = [                    # forwarded to the command, NOT hashed into the key
  "PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME", "CARGO_TARGET_DIR", "RUSTC_WRAPPER", "TMPDIR",
]
cross_host = true
slot = "heavy"
weight_cores = 4
verify_rate = 0.02                     # randomly re-runs 2% of hits to catch flaky/impure tests
[tasks.test.probes]
rustc = ["rustc", "--version", "--verbose"]

# Pure build: archives declared outputs (strictly disjoint from inputs) and restores atomically.
[tasks.dist]
mode = "build"
cmd = ["make", "dist"]
inputs = ["Makefile", "src/**"]
outputs = ["dist"]
passthrough_env = ["PATH", "TMPDIR"]
cross_host = true

# Uncached command: gets host slots, detached guardian, --wait-max and supersede only.
[tasks.dev-check]
mode = "run"
cmd = ["npm", "test"]
```

Per-invocation `--server`, `--token`, and `--token-file` flags (and per-repo `cachette.toml` `server_url`) apply per job even when a shared local daemon is already running.

---

### 2. Self-Hosted Multi-Protocol Cache Server (`cachette serve`)

```sh
cachette serve \
  --listen 127.0.0.1:8080 \
  --data-dir /var/lib/cachette \
  --tokens contrib/cachette-server.example.toml \
  --blessed-max-size 20GiB \
  --swarm-max-size 20GiB \
  --min-free-disk 5GiB
```

Configure all four native build-tool clients in one command (prints snippets by default; `--apply` writes them idempotently with `.cachette.bak` backups):

```sh
cachette setup --server https://cache.example.com --gradle --sccache --turbo --bazel
```

| Endpoint | Client Protocol | Key Capabilities |
| :--- | :--- | :--- |
| `/gradle/<key>` | Gradle `HttpBuildCache` | `GET`/`HEAD`/`PUT`, Basic & Bearer auth; verified with real Gradle (`FROM-CACHE`) |
| `/sccache/<key>` | `sccache` WebDAV | `GET`/`HEAD`/`PUT`/`PROPFIND`/`MKCOL`; verified with real `sccache` (100% hit) |
| `/v8/artifacts/*` | Turborepo Remote Cache v8 | `status`, `HEAD`/`GET`/`PUT` (`x-artifact-tag`, `x-artifact-duration`), batch `POST`, `events` |
| `/bazel/ac/<sha256>` & `/bazel/cas/<sha256>` | Bazel HTTP Remote Cache | Preserves external SHA-256 digest and verifies CAS payload integrity on write |
| `/api/v1/*` | Cachette Action & Control API | `exec/claim` (fenced `attempt_id` + opaque `lease_token`), `exec/complete`, `exec/supersede`, `actions/{key}/{verdict,outputs}`, `auth/oidc`, `flakes`, `admin/purge` |
| `/healthz`, `/metrics` | Operations | JSON health check + Prometheus counters, gauges, and latency histograms |

### CI Integrations

**GitHub Actions (keyless OIDC — no static secret to rotate):**

```yaml
permissions:
  contents: read
  id-token: write

steps:
  - uses: actions/checkout@v4
  - uses: mediavee/cachette/integrations/github-action@v2
    with:
      server-url: https://cache.example.com
      task: test
```

Runs on protected refs (`push`, `schedule`, `release`, `workflow_dispatch`) receive short-lived `blessed` tokens; all other runs — including `pull_request` and `pull_request_target` — receive `swarm` tokens. See [integrations/gitlab-ci/cachette.yml](integrations/gitlab-ci/cachette.yml) for GitLab CI and [contrib/systemd/cachette.service](contrib/systemd/cachette.service) for a hardened `systemd` unit.

---

## Two-Tier Trust Model

Every credential is bound server-side to a `(tenant, author, role)` identity — tenants are never trusted from headers or URLs.

| Role | Reads | Writes | Overwrite Policy | Typical Caller |
| :--- | :--- | :--- | :--- | :--- |
| `blessed` | `blessed` **only** | `blessed` | Last-writer-wins (separate LRU budget) | CI on protected branches (`main`, `release/*`) |
| `swarm` | `blessed`, then `swarm` | `swarm` | **First-writer-wins** (`hard_link`), per-author quota & TTL | Feature branches, PRs, laptops, coding agents |
| `read` | `blessed`, then `swarm` | None (`403`) | — | Read-only observers / untrusted forks |
| `admin` | `blessed`, then `swarm` | `blessed` + `/api/v1/admin/purge` | Full control within tenant | Ops / incident response (`cachette purge-author`) |

Why this matters:
* **Zero poisoning of release builds:** a `blessed` build can never read a `swarm` artifact, even if an agent or PR wrote an object under the same key first.
* **Fast PRs & parallel agents:** a `swarm` build reads warm `blessed` artifacts immediately and shares new intermediate builds with sibling runs in `swarm`, without evicting `blessed` entries.
* **Instant containment:** if a compromised branch or misbehaving agent pollutes `swarm`, `cachette purge-author --author <id>` removes all of its entries in one call.

---

## How Cachette Compares

| Capability | Cachette | `bazel-remote` | Turborepo Remote Cache | GitHub Actions Cache |
| :--- | :---: | :---: | :---: | :---: |
| Gradle + sccache + Turbo v8 + Bazel HTTP in one binary | Yes | Bazel / HTTP only | Turbo only | Via adapter / action |
| Strict `blessed` / `swarm` two-tier trust isolation | Built-in | Single pool | Single pool | Scope-based (no hard trust tier) |
| Native GitHub Actions OIDC (`pull_request_target` demoted) | Built-in | External proxy | External | Built-in |
| Local host-slot supervisor (`flock` + `PGID` + `--wait-max` + `supersede`) | Built-in | No | No | No |
| Generic CLI action cache with CoW anti-ABA snapshots & flake tracking | Built-in | No | JS/TS task graph | Path-based tarballs |
| External services required | **None** | None (optional S3/GCS) | Hosted or self-hosted + store | GitHub-hosted |

---

## Benchmarks & Real-Client Verification

Measured on **macOS arm64 (Apple M4)** against the stripped release binary (`8.28 MiB`, `cargo build --release --bin cachette`), loopback HTTP/1.1 keep-alive, hot OS page cache. Reproduce locally with:

```sh
python3 scripts/bench.py target/release/cachette
bash scripts/test-clients.sh all target/release/cachette
```

### CLI & Local Supervisor Latency

| Measurement | Median | p95 | Notes |
| :--- | ---: | ---: | :--- |
| Release binary size | `8.28 MiB` | — | Single binary (`serve` + `exec` + all subcommands), zero `unsafe` |
| `cachette --version` | `3.71 ms` | `5.32 ms` | Synchronous CLI (no Tokio runtime outside `serve`) |
| `cachette status` | `4.77 ms` | `5.20 ms` | Queries warm daemon over Unix socket |
| `cachette exec -- /usr/bin/true` | `10.68 ms` | `18.23 ms` | Full detached guardian (`setsid` + `PGID` + `flock` + `O_APPEND` logs + replay) |
| `cachette serve` idle RSS | `6.8 MiB` | — | Direct-file store + SQLite WAL index |

### HTTP Cache Server Throughput & Peak RSS

| Operation | Object Size | Concurrency | Reqs | RPS | MiB/s | p50 ms | p95 ms | Peak RSS | Errors |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| GET | 4 KiB | 16 | 1 600 | 21 617 | 84 | 0.56 | 1.55 | 8.4 MiB | 0 |
| PUT (`fast`) | 4 KiB | 16 | 400 | 9 008 | 35 | 1.49 | 2.89 | 8.5 MiB | 0 |
| GET | 64 KiB | 16 | 1 200 | 20 938 | 1 309 | 0.61 | 1.47 | 9.7 MiB | 0 |
| PUT (`fast`) | 64 KiB | 16 | 320 | 9 267 | 579 | 1.43 | 2.90 | 10.2 MiB | 0 |
| GET | 1 MiB | 16 | 400 | 3 823 | 3 823 | 3.81 | 6.99 | 14.1 MiB | 0 |
| PUT (`fast`) | 1 MiB | 16 | 128 | 2 934 | 2 934 | 4.76 | 7.47 | 14.3 MiB | 0 |
| GET | 32 MiB | 64 | 64 | 171 | **5 463** | 224.76 | 341.77 | **17.6 MiB** | 0 |
| PUT (`fast`) | 32 MiB | 16 | 16 | 108 | **3 446** | 116.58 | 145.05 | **18.5 MiB** | 0 |
| PUT (`durable`) | 4 KiB | 16 | 160 | 132 | 1 | 126.51 | 168.04 | 8.8 MiB | 0 |
| PUT (`durable`) | 1 MiB | 16 | 64 | 93 | 93 | 157.95 | 217.84 | 15.7 MiB | 0 |

> **Methodology & honest limits:**
> * `scripts/bench.py` drives loopback requests with Python `http.client`, so small-object GET RPS (~21k) is client-bound.
> * `--durability fast` relies on startup reconciliation after an OS crash and uses SQLite `synchronous=NORMAL` (recommended for ephemeral build caches).
> * `--durability durable` (the default) calls `fsync` on every uploaded file, its parent directories, and SQLite `synchronous=FULL` before returning `201`, so PUT throughput is directly bounded by disk sync latency (~132 RPS / ~93 MiB/s on APFS SSD).
> * Streaming 64 concurrent 32 MiB GETs (2 GiB in flight) stays flat at **17.6 MiB peak RSS** thanks to fixed 64 KiB `ReaderStream` chunks and bounded I/O permits.

### Real-Client Verification (`scripts/test-clients.sh`)

Every release is verified on both Linux and macOS against real build-tool binaries (not mocked HTTP only):
* **`sccache`** (`/sccache/`): `blessed` upload → clean target directory with `swarm` token → **100.00% Rust cache hit**.
* **Gradle** (`/gradle/`): `blessed` build → separate project copy with local cache disabled → **`:compileJava FROM-CACHE`**.
* **Turborepo v8** (`/v8/artifacts/*`) & **Bazel CAS** (`/bazel/cas/<sha256>`): artifact tags/durations, batch queries, SHA-256 integrity checks, and `blessed` `404` isolation against `swarm` objects.

---

## Documentation

* [**Configuration Reference**](docs/configuration.md) — `cachette.toml`, `host.toml`, `cachette-server.toml`, CLI flags, and environment variable precedence.
* [**HTTP Protocols & Client Setup**](docs/protocols.md) — Wire contracts for Gradle, sccache, Turborepo v8, Bazel HTTP, Action API v1, `/healthz`, and `/metrics`.
* [**Security & Threat Model**](docs/security.md) — Trust tiers, GitHub OIDC validation, CoW anti-ABA snapshots, archive extraction hardening, and secret handling.
* [**Operations Examples**](contrib/) — [cachette-server.example.toml](contrib/cachette-server.example.toml), [host.example.toml](contrib/host.example.toml), and [systemd unit](contrib/systemd/cachette.service).

---

## Workspace Layout & Development

```text
crates/
├── cachette-core/    # Pure domain types, trust roles, OIDC policy, config, BLAKE3 hashing, protocols
├── cachette-exec/    # Local daemon, detached __run-job guardian, flock/PGID, CoW snapshots, outputs, local cache
├── cachette-store/   # Direct-file (tenant, tier) store, SQLite WAL accounting, striped PUT/evict locks
├── cachette-server/  # Axum/Hyper server (Gradle, sccache, Turbo v8, Bazel, API v1), ring OIDC, Prometheus metrics
└── cachette-cli/     # Single binary (sync ureq CLI; Tokio only in `serve`; mimalloc on Linux musl)
integrations/
├── github-action/    # Composite GitHub Action with keyless OIDC login and `cachette exec`
└── gitlab-ci/        # Reusable GitLab CI template
contrib/              # Example server/host configs and hardened systemd service unit
docs/                 # Configuration, protocols, and security documentation
scripts/              # Reproducible benchmarks (`bench.py`) and real-client test harness (`test-clients.sh`)
```

Run the full development gate:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
```

## License

Dual-licensed under [MIT](LICENSE) or Apache-2.0.
