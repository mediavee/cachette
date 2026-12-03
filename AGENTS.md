# cachette

Distributed build cache for monorepos, and the local job supervisor that feeds it. A Cargo
workspace of five crates and one binary, `cachette`, Rust edition 2024.

- **`cachette serve`**: a multi-tenant HTTP cache (Gradle `HttpBuildCache`, sccache WebDAV,
  Turborepo, Bazel, and the action cache of `exec`), with two trust tiers (`blessed`, `swarm`) and
  GitHub OIDC login.
- **`cachette exec`**: runs tasks of `cachette.toml` through a per-host daemon with kernel-backed
  slots, detached job guardians and a local action cache that works with no server at all.

## Gate

CI runs exactly these. Run them before pushing:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
```

Linux also runs `cargo check --workspace --locked --all-targets` on the `rust-version` of the
workspace `Cargo.toml` (raise it only when the code needs it, never to follow a dependency bump),
`cargo test --workspace --target x86_64-unknown-linux-musl` (the binary that ships: static, with
mimalloc), and a `docker build` of the `Dockerfile`.

## Crates

| Crate | Role | Depends on |
|---|---|---|
| `cachette-core` | Pure domain: action keys and manifests, `cachette.toml` / `host.toml`, trust roles, OIDC rules, the IPC and HTTP wire types, durations. No network, no jobs. | |
| `cachette-store` | Direct-file multi-tenant cache with SQLite (WAL) accounting, tiers, quotas, eviction, flakes. | core |
| `cachette-server` | HTTP listener (TCP/TLS), routes per protocol, token and OIDC authentication, claim/complete coordination across hosts, metrics. | core, store |
| `cachette-exec` | The local supervisor, all synchronous: daemon, guardians, client, scheduler, snapshots, outputs archives, local cache, remote client. | core |
| `cachette-cli` | The `cachette` binary: argument parsing and wiring of the four crates above. No domain logic. | all |

`cachette-exec` and `cachette-server` never depend on each other: they meet over HTTP, in
`cachette-exec/src/remote.rs` and `cachette-server/src/routes/api.rs`. Change a path or a body on
one side together with the other, and with the end-to-end test of `cachette-cli`.

### `cachette-cli`

| Path | Role |
|---|---|
| `src/main.rs` | Dispatch, exit codes, the musl allocator. |
| `src/cli.rs` | Every subcommand and flag (clap). |
| `src/common.rs` | Terminal output, `host.toml` loading, server credentials, atomic file writes. |
| `src/exec_cmd.rs` | `exec`, `attach`, and the hidden `__spawn-daemon`, `__daemon` and `__run-job`. |
| `src/serve_cmd.rs` | `serve`: config layering, the only Tokio runtime, graceful shutdown. |
| `src/ops_cmd.rs` | `supersede`, `status`, `diagnose`, `purge-author`, `oidc-login`. |
| `src/init_cmd.rs` | `init` (starter `cachette.toml`) and `setup` (client configuration). |
| `src/doctor_cmd.rs` | `doctor`. |
| `tests/e2e.rs` | The real binary: server, daemons, worktrees. |

## Code rules

- The lint block in the root `Cargo.toml` and `clippy.toml` are BeautifulRust's. Never add
  `#![deny(...)]` or `#![allow(...)]` in source; suppress one lint with
  `#[expect(lint, reason = "...")]` on the narrowest item. A function never takes a `bool`
  parameter (`max-fn-params-bools = 0`): use a two-variant enum.
- `unsafe` is forbidden in the whole workspace. No `unwrap`, `expect` or `panic!` outside tests.
- Typed errors (`thiserror`) in library crates; `anyhow` only in `cachette-cli`.
- Print through `common::out` and `common::note`, never `println!`.
- **Only `serve` starts Tokio.** `exec` runs once per build step and must start in milliseconds:
  never add a runtime, a thread pool or an eager initialisation to the other subcommands.
- A new `cachette.toml` or `host.toml` key goes in `cachette-core/src/config.rs` with its
  validation; the CLI only reads it.
- Fail fast inside; fail gracefully at the client boundary. `cachette-exec/src/remote.rs` turns
  every server problem into `None` or `false`: a server that is down never fails a task.
- **Never `ReaderStream::new` (4 KiB blocks), and never any I/O under the index lock** (store and
  server): not across an `.await`, not in a destructor. Decide under the lock, execute outside it.
- On a request path, record metrics through the `Metrics` handles, never the `counter!` or
  `histogram!` macros.
- Every PUT the server does not store answers 413, or 200 to Gradle's `HttpBuildCache`, and reads
  the body to its end unless `Expect: 100-continue` lets it answer first.
- Never a fully qualified name inline: import it. Comments say why, not what.

## Tests

- Unit tests sit in `#[cfg(test)] mod tests` next to the code.
- `cachette-store/tests` and `cachette-server/tests` talk to the library and to HTTP.
  `cachette-exec/tests` re-executes the library through `cachette-exec-testbin`, a stand-in for the
  binary.
- `cachette-cli/tests/e2e.rs` drives the real binary (`CARGO_BIN_EXE_cachette`). Each test has its
  own temporary `HOME`, state directories and worktrees, starts `cachette serve` on port 0 and reads
  `listening <scheme>://<addr>` from its first stdout line. **Never a fixed port, never the real
  `HOME`.** Keep the sandbox path short: the daemon socket lives in the state directory and Unix
  socket paths are limited to 104 bytes on macOS.

## Integrations and operations

| Path | Role |
|---|---|
| `Dockerfile`, `.dockerignore` | Multi-stage static musl build into `FROM scratch`. |
| `contrib/cachette-server.example.toml` | Annotated server configuration; a unit test parses it. |
| `contrib/host.example.toml` | Annotated `host.toml`; a unit test parses it. |
| `contrib/systemd/cachette.service` | Hardened unit for `cachette serve`. |
| `integrations/github-action/action.yml` | Composite action: install, OIDC login, optional `exec`. |
| `integrations/gitlab-ci/cachette.yml` | GitLab CI template: install, static token. |

`.github/workflows/release.yml` and `clients.yml` predate the workspace and still build the v1
binary; update them with the release of v2.
