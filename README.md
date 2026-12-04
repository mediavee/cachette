<div align="center">

# Cachette

**A fast, zero-dependency build & test cache with strict CI trust domains — in a single 7.7 MiB safe-Rust binary.**

[![Rust 2024](https://img.shields.io/badge/Rust-2024%20(MSRV%201.90)-e54d2e?style=flat-square&logo=rust&logoColor=white)](Cargo.toml)
[![forbid(unsafe_code)](https://img.shields.io/badge/workspace-forbid(unsafe__code)-10b981?style=flat-square)](Cargo.toml)
[![License](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-6366f1?style=flat-square)](LICENSE)

*One binary for Gradle, sccache, Turborepo, Bazel, and any CLI check or build — with `blessed` / `swarm` trust isolation, native GitHub Actions OIDC, and copy-on-write snapshot caching.*

[Quick Start](#quick-start) · [Trust Model](#two-tier-trust-model) · [Benchmarks](#benchmarks--real-client-verification) · [Configuration](docs/configuration.md) · [Protocols](docs/protocols.md) · [Security](docs/security.md)

</div>

---

## Why Cachette?

Modern teams — polyglot monorepos, high-concurrency CI, and parallel AI coding agents (Claude Code, Codex, Cursor) — run into three persistent build-cache failures:

1. **Cache poisoning & LRU churn:** Letting untrusted pull requests or parallel coding agents write into the same cache pool as `main` risks poisoning release builds and evicts hot `main` artifacts. Making PRs read-only wastes CPU recompiling identical worktrees over and over.
2. **Protocol sprawl:** Teams running Rust (`sccache`), Java/Kotlin (`Gradle`), JS/TS (`Turborepo`), and `Bazel` either pay for multiple hosted caches or operate separate self-hosted services.
3. **Repeated test & lint runs without migrating to Bazel/Nix:** Agents and CI re-run `cargo test`, `clippy`, `go test`, and `pytest` on unchanged inputs across branches and worktrees — while naïve command caching is vulnerable to mid-run file edits (`A → B → A`) and silent false greens.

Cachette solves all three in **one binary with zero external services** (no Redis, no Postgres, no local background daemon):

* **`cachette serve`** — A multi-protocol HTTP/HTTPS cache server (**Gradle**, **sccache**, **Turborepo v8**, **Bazel HTTP**, and **Action API v1**) with strict two-tier trust isolation (`blessed` vs `swarm`), GitHub Actions OIDC (`ring` RS256/ES256, demoting `pull_request_target` automatically), direct-file storage, and SQLite WAL accounting.
* **`cachette run`** — A synchronous, zero-daemon CLI action cache (`cachette.toml`) that runs `check` and `build` tasks on independent copy-on-write snapshots (eliminating `A → B → A` races), restores build outputs under a worktree lock, explains misses with `cachette diagnose`, and detects flaky tasks.

Use `cachette serve` purely as a drop-in remote cache for Gradle/sccache/Turborepo/Bazel, use `cachette run` purely locally with no server, or combine both.

---

## Architecture at a Glance

```mermaid
flowchart LR
    subgraph Clients["CI Runners / Developer Laptops / Coding Agents"]
        Native["Gradle / sccache /\nTurborepo / Bazel"]
        CLI["cachette run <task>\n(sync, zero daemon)\nCoW Snapshot + Local LRU Cache"]
    end

    subgraph Server["cachette serve (Single 7.7 MiB Binary, ~6.8 MiB idle RSS)"]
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

    Native -->|HTTP/HTTPS| Proto
    CLI -->|optional Action API v1\nfenced leases & outputs| Proto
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

### 1. Start the Multi-Protocol Cache Server (`cachette serve`)

```sh
cachette serve \
  --listen 127.0.0.1:8080 \
  --data-dir /var/lib/cachette \
  --tokens contrib/cachette-server.example.toml \
  --blessed-max-size 20GiB \
  --swarm-max-size 20GiB \
  --min-free-disk 5GiB
```

Configure Gradle, `sccache`, Turborepo, and Bazel in one command (prints snippets by default; `--apply` writes them idempotently with `.cachette.bak` backups):

```sh
cachette setup --server https://cache.example.com --gradle --sccache --turbo --bazel
```

| Endpoint | Client Protocol | Key Capabilities |
| :--- | :--- | :--- |
| `/gradle/<key>` | Gradle `HttpBuildCache` | `GET`/`HEAD`/`PUT`, Basic & Bearer auth; verified with real Gradle (`FROM-CACHE`) |
| `/sccache/<key>` | `sccache` WebDAV | `GET`/`HEAD`/`PUT`/`PROPFIND`/`MKCOL`; verified with real `sccache` (100% hit) |
| `/v8/artifacts/*` | Turborepo Remote Cache v8 | `status`, `HEAD`/`GET`/`PUT` (`x-artifact-tag`, `x-artifact-duration`), batch `POST`, `events` |
| `/bazel/ac/<sha256>` & `/bazel/cas/<sha256>` | Bazel HTTP Remote Cache | Preserves external SHA-256 digest and verifies CAS payload integrity on write |
| `/api/v1/*` | Cachette Action & Control API | Fenced singleflight leases (`claim`/`complete`), `actions/{key}/{verdict,outputs}`, `auth/oidc`, `flakes`, `admin/purge` |
| `/healthz`, `/metrics` | Operations | JSON health check + Prometheus counters, gauges, and latency histograms |

---

### 2. Cache Any CLI Check or Build (`cachette run`)

Generate a starter `cachette.toml` for Cargo, Gradle, Go, or Python (or write one for any command):

```sh
# 1. Generate a validated cachette.toml
cachette init

# 2. Run a task with copy-on-write snapshot isolation + local/remote caching
cachette run test

# 3. Explain the last cache miss (sensitive env vars are always redacted)
cachette diagnose

# 4. Audit cachette.toml, disk space, server health, and build anti-patterns
cachette doctor
```

Example `cachette.toml`:

```toml
version = 1
server_url = "https://cache.example.com"

# Pure verification: runs on an isolated copy-on-write snapshot; exit 0 is cached.
[tasks.test]
mode = "check"
cmd = ["cargo", "test", "--workspace", "--locked"]
inputs = ["Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "src/**", "crates/**", "tests/**"]
env = ["RUSTFLAGS"]                    # hashed into the action key
passthrough_env = [                    # forwarded to the command, NOT hashed into the key
  "PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME", "CARGO_TARGET_DIR", "RUSTC_WRAPPER", "TMPDIR",
]
cross_host = true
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
```

> **Honest note on soundness:** Unlike Bazel or Nix, `cachette run` does not sandbox syscalls. Its cache soundness depends on complete `inputs` and `probes` declarations; copy-on-write snapshots prevent mid-run worktree edit races (`A → B → A`), while `--verify` / `verify_rate` and `cachette diagnose` help catch impure or flaky tasks.

---

### 3. CI Integrations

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

Every credential is bound server-side to a `(tenant, author, role)` identity — tenants are never trusted from client headers or URLs.

| Role | Reads | Writes | Overwrite Policy | Typical Caller |
| :--- | :--- | :--- | :--- | :--- |
| `blessed` | `blessed` **only** | `blessed` | Last-writer-wins (separate LRU budget) | CI on protected branches (`main`, `release/*`) |
| `swarm` | `blessed`, then `swarm` | `swarm` | **First-writer-wins** (`hard_link`), per-author quota & TTL | Feature branches, PRs, laptops, coding agents |
| `read` | `blessed`, then `swarm` | None (`403`) | — | Read-only observers / untrusted forks |
| `admin` | `blessed`, then `swarm` | `blessed` + `/api/v1/admin/purge` | Full control within tenant | Ops / incident response (`cachette purge-author`) |

Why this matters:
* **Zero poisoning of release builds:** a `blessed` build can never read a `swarm` artifact, even if a PR or coding agent wrote an object under the same key first.
* **Fast PRs & parallel agents:** `swarm` reads warm `blessed` artifacts immediately and shares intermediate builds with sibling runs in `swarm` without evicting `blessed` entries.
* **Instant containment:** `cachette purge-author --author <id>` removes all `swarm` entries from a single author in one call.

---

## How Cachette Compares

| Capability | Cachette | `bazel-remote` | Turborepo Remote Cache | GitHub Actions Cache |
| :--- | :---: | :---: | :---: | :---: |
| Gradle + sccache + Turbo v8 + Bazel HTTP in one binary | Yes | Bazel / HTTP only | Turbo only | Via adapter / action |
| Strict `blessed` / `swarm` two-tier trust isolation | Built-in | Single pool | Single pool | Scope-based (no hard trust tier) |
| Native GitHub Actions OIDC (`pull_request_target` demoted) | Built-in | External proxy | External | Built-in |
| Generic CLI action cache with CoW anti-ABA snapshots & `diagnose` | Built-in | No | JS/TS task graph | Path-based tarballs |
| External services required | **None** | None (optional S3/GCS) | Hosted or self-hosted + store | GitHub-hosted |

---

## Benchmarks & Real-Client Verification

Measured on **macOS arm64 (Apple M4)** against the stripped release binary (`7.67 MiB`, `cargo build --release --bin cachette`), loopback HTTP/1.1 keep-alive, hot OS page cache. Reproduce locally with:

```sh
python3 scripts/bench.py target/release/cachette
bash scripts/test-clients.sh all target/release/cachette
```

### CLI & Action Runner Latency

| Measurement | Median | p95 | Notes |
| :--- | ---: | ---: | :--- |
| Release binary size | `7.67 MiB` | — | Single binary (`serve` + `run` + all subcommands), zero `unsafe` |
| `cachette --version` | `4.09 ms` | `5.21 ms` | Synchronous CLI (no Tokio runtime outside `serve`) |
| `cachette run` (local cache hit) | `4.16 ms` | `4.69 ms` | Snapshot + BLAKE3 key + `flock` lookup + verdict replay |
| `cachette run --no-cache` (miss) | `14.11 ms` | `15.03 ms` | CoW snapshot + live pipe execution + durable local cache write |
| `cachette serve` idle RSS | `6.8 MiB` | — | Direct-file store + SQLite WAL index |

### HTTP Cache Server Throughput & Peak RSS

| Operation | Object Size | Concurrency | Reqs | RPS | MiB/s | p50 ms | p95 ms | Peak RSS | Errors |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| GET | 4 KiB | 16 | 1 600 | 21 880 | 85 | 0.53 | 1.42 | 8.2 MiB | 0 |
| PUT (`fast`) | 4 KiB | 16 | 400 | 9 261 | 36 | 1.46 | 2.74 | 8.3 MiB | 0 |
| GET | 64 KiB | 16 | 1 200 | 18 946 | 1 184 | 0.66 | 1.79 | 9.8 MiB | 0 |
| PUT (`fast`) | 64 KiB | 16 | 320 | 8 035 | 502 | 1.61 | 3.02 | 10.0 MiB | 0 |
| GET | 1 MiB | 16 | 400 | 4 346 | 4 346 | 3.35 | 5.50 | 13.9 MiB | 0 |
| PUT (`fast`) | 1 MiB | 16 | 128 | 2 113 | 2 113 | 5.35 | 18.04 | 16.1 MiB | 0 |
| GET | 32 MiB | 64 | 64 | 170 | **5 443** | 227.37 | 342.24 | **17.5 MiB** | 0 |
| PUT (`fast`) | 32 MiB | 16 | 16 | 80 | **2 557** | 196.92 | 199.25 | **18.3 MiB** | 0 |
| PUT (`durable`) | 4 KiB | 16 | 160 | 116 | 0 | 129.47 | 184.68 | 8.7 MiB | 0 |
| PUT (`durable`) | 1 MiB | 16 | 64 | 81 | 81 | 179.97 | 279.41 | 15.9 MiB | 0 |

> **Methodology & honest limits:**
> * `scripts/bench.py` drives loopback requests with Python `http.client`, so small-object GET RPS (~21k) is client-bound.
> * `--durability fast` relies on startup reconciliation after an OS crash and uses SQLite `synchronous=NORMAL` (recommended for ephemeral build caches).
> * `--durability durable` (the default) calls `fsync` on every uploaded file, its parent directories, and SQLite `synchronous=FULL` before returning `201`, so PUT throughput is bounded by disk sync latency (~116 RPS / ~81 MiB/s on APFS SSD).
> * Streaming 64 concurrent 32 MiB GETs (2 GiB in flight) stays flat at **17.5 MiB peak RSS** thanks to fixed 64 KiB `ReaderStream` chunks and bounded I/O permits.

### Real-Client Verification (`scripts/test-clients.sh`)

Verified in CI on both Linux and macOS against real build-tool binaries:
* **`sccache`** (`/sccache/`): `blessed` upload → wiped target directory with `swarm` `READ_ONLY` → **100.00% Rust cache hit**.
* **Gradle** (`/gradle/`): `blessed` build → separate project copy with local cache disabled → **`:compileJava FROM-CACHE`**.
* **Turborepo v8** (`/v8/artifacts/*`) & **Bazel CAS** (`/bazel/cas/<sha256>`): artifact tags/durations, batch queries, SHA-256 integrity checks, and `blessed` `404` isolation against `swarm` objects.

---

## Documentation

* [**Configuration Reference**](docs/configuration.md) — `cachette.toml`, `cachette-server.toml`, CLI flags, and environment variable precedence.
* [**HTTP Protocols & Client Setup**](docs/protocols.md) — Wire contracts for Gradle, sccache, Turborepo v8, Bazel HTTP, Action API v1, `/healthz`, and `/metrics`.
* [**Security & Threat Model**](docs/security.md) — Trust tiers, GitHub OIDC validation, CoW anti-ABA snapshots, archive extraction hardening, and secret handling.
* [**Operations Examples**](contrib/) — [cachette-server.example.toml](contrib/cachette-server.example.toml) and [systemd unit](contrib/systemd/cachette.service).

---

## Workspace Layout & Development

```text
crates/
├── cachette-core/    # Pure domain types, trust roles, OIDC policy, config, BLAKE3 hashing, protocols
├── cachette-action/  # Synchronous action runner, CoW snapshots, locked output restore, local LRU cache, remote client
├── cachette-store/   # Direct-file (tenant, tier) store, SQLite WAL accounting, striped PUT/evict locks
├── cachette-server/  # Axum/Hyper server (Gradle, sccache, Turbo v8, Bazel, API v1), ring OIDC, Prometheus metrics
└── cachette-cli/     # Single binary (sync ureq CLI; Tokio only in `serve`; mimalloc on Linux musl)
integrations/
├── github-action/    # Composite GitHub Action with keyless OIDC login and `cachette run`
└── gitlab-ci/        # Reusable GitLab CI template
contrib/              # Example server config and hardened systemd service unit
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
