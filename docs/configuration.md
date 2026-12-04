# Configuration Reference

Cachette uses two optional TOML configuration files, both strictly validated with `deny_unknown_fields` so typos fail fast at startup. No per-machine config file or local daemon is required.

---

## 1. Repository Configuration (`cachette.toml`)

Place `cachette.toml` at the root of a repository (or generate one with `cachette init`). `cachette run` walks upward from `--cwd` (or the current directory) to find it.

```toml
version = 1
server_url = "https://cache.example.com"

[tasks.check]
mode = "check"
cmd = ["cargo", "check", "--workspace", "--all-targets", "--locked"]
cwd = "."
inputs = ["Cargo.toml", "Cargo.lock", "src/**", "crates/**"]
env = ["RUSTFLAGS"]
sensitive_env = []
passthrough_env = ["PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME", "CARGO_TARGET_DIR", "TMPDIR"]
cross_host = true
verify_rate = 0.02

[tasks.check.probes]
rustc = ["rustc", "--version", "--verbose"]
```

### Top-level keys

| Key | Default | Description |
| :--- | :--- | :--- |
| `version` | `1` | Schema version (must be `1`). |
| `server_url` | `None` | Default cache server URL for tasks in this repository (overridden by `--server` / `CACHETTE_SERVER`). |
| `tasks.<name>` | `{}` | Map of named tasks (`[A-Za-z0-9_.-]`, up to 64 chars). |

### Task keys (`[tasks.<name>]`)

| Key | Default | Description |
| :--- | :--- | :--- |
| `mode` | `"check"` | `"check"` (caches `exit == 0` verdict) or `"build"` (like `check`, plus archives and restores declared `outputs`). |
| `cmd` | *(required)* | Argument vector (`argv`). Never passed through a shell. |
| `cwd` | `"."` | Relative working directory inside the repository (no `..`, no `.git`). |
| `inputs` | *(required)* | Non-empty list of relative paths or globs hashed into the action key. |
| `outputs` | `[]` | Required for `"build"`. Relative file or directory roots archived and restored atomically; strictly disjoint from `inputs` and outside `.git`. |
| `env` | `[]` | Environment variable names forwarded to the command **and** hashed into the action key. |
| `sensitive_env` | `[]` | Like `env`, but values are redacted (`<redacted>`) in `cachette diagnose` and stored manifests. |
| `passthrough_env` | `[]` | Environment variable names forwarded to the command **without** affecting the action key (e.g. `PATH`, `HOME`, `CARGO_HOME`, `CARGO_TARGET_DIR`, `GRADLE_USER_HOME`, `GOCACHE`, `TMPDIR`). Must not overlap `env` or `sensitive_env`. |
| `probes` | `{}` | Map of `<name> = [argv...]` commands run inside the snapshot whose trimmed output (`stdout`, plus `stderr` for tools like `java -version`) is hashed into the action key. |
| `cross_host` | `false` (`"disabled"`) | `false` hashes `host_id` into the action key; `true` hashes only `(os, arch, libc)`. |
| `verify_rate` | `0.0` | Probability (`0.0..=1.0`) of re-executing a cache hit to detect flaky or impure tasks (overridden to `1.0` by `--verify`). |

### Local CLI Flags & Environment Variables (`cachette run`, `diagnose`, `doctor`)

| Flag | Environment Variable | Default |
| :--- | :--- | :--- |
| `--cache-dir` | `CACHETTE_CACHE_DIR` | `$XDG_CACHE_HOME/cachette` or `~/.cache/cachette` |
| `--cache-max-size` | `CACHETTE_LOCAL_CACHE_MAX_SIZE` | `10GiB` |
| `--max-extract-bytes` | `CACHETTE_MAX_EXTRACT_BYTES` | `512MiB` |
| `--host-id` | `CACHETTE_HOST_ID` | OS hostname (`uname`) |
| `--server` | `CACHETTE_SERVER` | `server_url` from `cachette.toml` |
| `--token` / `--token-file` | `CACHETTE_TOKEN` / `CACHETTE_TOKEN_FILE` | `None` |

---

## 2. Server Configuration (`cachette serve`)

Precedence (lowest to highest): built-in defaults → `--config <file>` → `CACHETTE_*` environment variables → CLI flags.

See [contrib/cachette-server.example.toml](../contrib/cachette-server.example.toml) for every option with defaults.

| Key | CLI Flag | Environment Variable | Default |
| :--- | :--- | :--- | :--- |
| `listen` | `--listen` | `CACHETTE_LISTEN` | `127.0.0.1:8080` |
| `data_dir` | `--data-dir` | `CACHETTE_DATA_DIR` | `/var/lib/cachette` |
| `blessed_max_size` | `--blessed-max-size` | `CACHETTE_BLESSED_MAX_SIZE` | `20GiB` |
| `swarm_max_size` | `--swarm-max-size` | `CACHETTE_SWARM_MAX_SIZE` | `10GiB` |
| `min_free_disk` | `--min-free-disk` | `CACHETTE_MIN_FREE_DISK` | `1GiB` |
| `durability` | `--durability` | `CACHETTE_DURABILITY` | `durable` (`durable` or `fast`) |
| `tokens` | `--tokens` | `CACHETTE_TOKENS` | `[]` |
| `oidc` | `--oidc-config` | `CACHETTE_OIDC_CONFIG` | `None` |
| `tls.cert_path` / `tls.key_path` | `--tls-cert` / `--tls-key` | `CACHETTE_TLS_CERT` / `CACHETTE_TLS_KEY` | `None` (HTTP) |
| `max_object_size` | *(config file)* | — | `1GiB` |
| `max_inflight_bytes` | *(config file)* | — | `2GiB` |
| `swarm_author_quota` | *(config file)* | — | `2GiB` |
| `swarm_default_ttl` | *(config file)* | — | `24h` |
| `max_connections` | *(config file)* | — | `256` |
| `max_concurrent_transfers` | *(config file)* | — | `64` |
| `io_concurrency` | *(config file)* | — | `16` |
| `request_timeout` | *(config file)* | — | `120s` |

Logging is controlled by `CACHETTE_LOG` (standard `tracing` filter, default `info`) and `CACHETTE_LOG_FORMAT=json` for structured JSON logs on `stderr`.
