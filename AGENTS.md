# cachette

Multi-protocol build and action cache with strict trust domains. A Cargo workspace of five crates
and one binary, `cachette`, Rust edition 2024.

- **`cachette serve`**: a multi-tenant HTTP/HTTPS cache (Gradle `HttpBuildCache`, sccache WebDAV,
  Turborepo v8, Bazel HTTP, and Action API v1), with two trust tiers (`blessed`, `swarm`) and
  GitHub Actions OIDC login.
- **`cachette run`**: synchronous, zero-daemon CLI action runner with copy-on-write snapshot
  isolation, locked output restoration, local LRU cache, optional remote sharing, miss diagnostics,
  and flake detection.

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
mimalloc), `docker build`, and `scripts/test-clients.sh all`.

## Crates

| Crate | Role | Depends on |
|---|---|---|
| `cachette-core` | Pure domain: action keys and manifests, `cachette.toml`, trust roles, OIDC rules, HTTP API v1 wire types, durations. No network, no child processes. | |
| `cachette-store` | Direct-file multi-tenant cache with SQLite (WAL) accounting, tiers, quotas, eviction, flakes. | core |
| `cachette-server` | HTTP listener (TCP/TLS), routes per protocol, token and OIDC authentication, singleflight claim/complete coordination, metrics. | core, store |
| `cachette-action` | Synchronous action runner: copy-on-write snapshots, outputs archives/restore, local LRU cache, remote client. | core |
| `cachette-cli` | The `cachette` binary: argument parsing and wiring of the four crates above. No domain logic. | all |

`cachette-action` and `cachette-server` never depend on each other: they meet over HTTP, in
`cachette-action/src/remote.rs` and `cachette-server/src/routes/api.rs`. Change a path or a body on
one side together with the other, and with `cachette-cli/tests/e2e.rs`.

### `cachette-cli`

| Path | Role |
|---|---|
| `src/main.rs` | Dispatch, exit codes, the musl allocator. |
| `src/cli.rs` | Every subcommand and flag (clap). |
| `src/common.rs` | Terminal output, cache path & server credential resolution, atomic file writes. |
| `src/run_cmd.rs` | `run`: synchronous action cache execution. |
| `src/serve_cmd.rs` | `serve`: config layering, the only Tokio runtime, graceful shutdown. |
| `src/ops_cmd.rs` | `diagnose`, `purge-author`, `oidc-login`. |
| `src/init_cmd.rs` | `init` (starter `cachette.toml`) and `setup` (client configuration). |
| `src/doctor_cmd.rs` | `doctor`. |
| `tests/e2e.rs` | End-to-end tests driving the real `cachette` binary. |

## Code rules

- Never add `#![deny(...)]` or `#![allow(...)]` in source; suppress one lint with
  `#[expect(lint, reason = "...")]` on the narrowest item. A function never takes a `bool`
  parameter (`max-fn-params-bools = 0`): use a two-variant enum.
- `unsafe` is forbidden in the whole workspace. No `unwrap`, `expect` or `panic!` outside tests.
- Typed errors (`thiserror`) in library crates; `anyhow` only in `cachette-cli`.
- Print through `common::out` and `common::note`, never `println!`.
- **Only `serve` starts Tokio.** CLI subcommands must start in milliseconds: never add an async
  runtime to the other subcommands.
- A new `cachette.toml` key goes in `cachette-core/src/config.rs` with its validation; the CLI only
  reads it.
- Fail fast inside; fail gracefully at the client boundary. `cachette-action/src/remote.rs` turns
  every server problem into `None` or `false`: an unreachable server never fails a task.
- **Never `ReaderStream::new` (4 KiB blocks), and never any I/O under the index lock** (store and
  server): not across an `.await`, not in a destructor. Decide under the lock, execute outside it.
- On a request path, record metrics through the `Metrics` handles, never the `counter!` or
  `histogram!` macros.
- Every PUT the server does not store answers 413, or 200 to Gradle's `HttpBuildCache`, and reads
  the body to its end unless `Expect: 100-continue` lets it answer first.
- Never a fully qualified name inline: import it. Comments say why, not what.

## Tests

- Unit tests sit in `#[cfg(test)] mod tests` next to the code.
- `cachette-store/tests` and `cachette-server/tests` test the store and HTTP contracts directly.
- `cachette-cli/tests/e2e.rs` drives the real binary (`CARGO_BIN_EXE_cachette`). Each test uses
  temporary `HOME`, cache directories and worktrees, starts `cachette serve` on port 0 and reads
  `listening <scheme>://<addr>` from its first stdout line. **Never a fixed port, never the real
  `HOME`.**

## Integrations and operations

| Path | Role |
|---|---|
| `Dockerfile`, `.dockerignore` | Multi-stage static musl build into `FROM scratch` (plus `prebuilt` stage for CI releases). |
| `contrib/cachette-server.example.toml` | Annotated server configuration; a unit test parses it. |
| `contrib/systemd/cachette.service` | Hardened unit for `cachette serve`. |
| `integrations/github-action/action.yml` | Composite action: install, OIDC login, optional `cachette run`. |
| `integrations/gitlab-ci/cachette.yml` | GitLab CI template: install, static token. |
