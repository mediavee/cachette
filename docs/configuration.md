# Configuration Reference

Cachette uses three optional TOML configuration files, all strictly validated with `deny_unknown_fields` so typos fail fast at startup.

---

## 1. Repository Configuration (`cachette.toml`)

Place `cachette.toml` at the root of a repository (or generate one with `cachette init`). `cachette exec` walks upward from `--cwd` (or the current directory) to find it.

```toml
version = 1
server_url = "https://cache.example.com"
protected_refs = ["main", "master", "release/*"]

[tasks.check]
mode = "check"
cmd = ["cargo", "check", "--workspace", "--all-targets", "--locked"]
cwd = "."
inputs = ["Cargo.toml", "Cargo.lock", "src/**", "crates/**"]
env = ["RUSTFLAGS"]
sensitive_env = []
passthrough_env = ["PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME", "CARGO_TARGET_DIR", "TMPDIR"]
slot = "heavy"
weight_cores = 4
weight_mem_mib = 4096
isolated = true
cross_host = true
interruptible = true
verify_rate = 0.02

[tasks.check.probes]
rustc = ["rustc", "--version", "--verbose"]
```

### Top-level keys

| Key | Default | Description |
| :--- | :--- | :--- |
| `version` | `1` | Schema version (must be `1`). |
| `server_url` | `None` | Default cache server URL for tasks in this repository (overridden by `--server` / `CACHETTE_SERVER`). |
| `protected_refs` | `["main", "master", "release/*"]` | Ref globs matched against `--ref` / `CACHETTE_REF`. Jobs on matching refs are protected from `supersede`. |
| `tasks.<name>` | `{}` | Map of named tasks (`[A-Za-z0-9_.-]`, up to 64 chars). |

### Task keys (`[tasks.<name>]`)

| Key | Default | Description |
| :--- | :--- | :--- |
| `mode` | `"run"` | `"run"` (slot + detached execution + supersede, never cached), `"check"` (caches `exit == 0` verdict), or `"build"` (like `check`, plus archives and restores `outputs`). |
| `cmd` | *(required)* | Argument vector (`argv`). Never passed through a shell. |
| `cwd` | `"."` | Relative working directory inside the repository (no `..`, no `.git`). |
| `inputs` | `[]` | Relative paths or globs hashed into the action key. Required for `check` and `build`. |
| `outputs` | `[]` | Relative output roots archived and restored by `build`. Must be strictly disjoint from `inputs` and outside `.git`. |
| `env` | `[]` | Environment variable names forwarded to the command **and** hashed into the action key. |
| `sensitive_env` | `[]` | Like `env`, but values are redacted (`<redacted>`) in `cachette diagnose` and stored manifests. |
| `passthrough_env` | `[]` | Environment variable names forwarded to the command **without** affecting the action key (e.g. `PATH`, `HOME`, `CARGO_HOME`, `CARGO_TARGET_DIR`, `GRADLE_USER_HOME`, `GOCACHE`, `TMPDIR`). Must not overlap `env` or `sensitive_env`. |
| `probes` | `{}` | Map of `<name> = [argv...]` commands run inside the snapshot whose trimmed output (`stdout`, plus `stderr` for tools like `java -version`) is hashed into the action key. |
| `slot` | `"default"` | Host slot pool name to take capacity from (overridden by `--slot`). |
| `weight_cores` | `1` | Capacity units consumed in `slot` (must be `>= 1`). |
| `weight_mem_mib` | `0` | Memory weight accounted against `host.max_mem_mib` (`0` = not accounted). |
| `isolated` | `true` (`"snapshot"`) | `true` / `"snapshot"` runs on an independent CoW snapshot; `false` / `"in_place"` runs directly in the worktree and disables caching and deduplication. |
| `cross_host` | `false` (`"disabled"`) | `false` hashes `host_id` into the action key; `true` hashes only `(os, arch, libc)`. |
| `interruptible` | `true` (`"allowed"`) | `false` / `"protected"` prevents `supersede` from killing the running job. |
| `verify_rate` | `0.0` | Probability (`0.0..=1.0`) of re-executing a cache hit to detect flaky or impure tasks (overridden to `1.0` by `--verify`). |

---

## 2. Host Configuration (`host.toml`)

Loaded from `--host-config` / `CACHETTE_HOST_CONFIG`, else `~/.config/cachette/host.toml` if present, else detected automatically from the machine (`uname`, `available_parallelism`, `/proc/meminfo` or `sysctl`).

See [contrib/host.example.toml](../contrib/host.example.toml) for a commented template.

| Key | Default | Description |
| :--- | :--- | :--- |
| `host_id` | OS hostname (`uname`) | Stable identifier hashed into non-`cross_host` action keys. |
| `max_cores` | CPU count | Total CPU weight the local supervisor may schedule concurrently. |
| `max_mem_mib` | Detected RAM (fallback `4096`) | Total memory budget in MiB. |
| `slots` | `{ default = max_cores }` | Map of named capacity pools (e.g. `default = 8`, `heavy = 2`). |
| `state_dir` | `$XDG_STATE_HOME/cachette` or `~/.local/state/cachette` | Directory for Unix socket, jobs, logs, kernel locks, and local cache. Keep the path short (< 100 bytes for `sun_path`). |
| `local_cache_max_bytes` | `10 GiB` | LRU size cap of the local action cache (`actions/`). |
| `grace_period_secs` | `10` | Seconds between `SIGTERM` and `SIGKILL` when cancelling a process group. |
| `job_retention_secs` | `604800` (7 days) | Finished `jobs/<id>/` directories older than this are automatically pruned. |
| `max_retained_jobs` | `512` | Maximum number of finished `jobs/<id>/` directories kept on disk. |
| `max_extract_bytes` | `536870912` (512 MiB) | Maximum uncompressed size accepted when extracting a `build` outputs archive. |
| `server_url` | `None` | Default cache server URL. Per-repo `cachette.toml` and CLI `--server` override this per job even while the daemon is already running. |
| `token_file` | `None` | Path to a file containing the default bearer token. Overridden per job by `--token` / `--token-file` / `CACHETTE_TOKEN`. |

---

## 3. Server Configuration (`cachette serve`)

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
