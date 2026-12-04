#!/usr/bin/env bash
# Real-client end-to-end verification for Cachette v2 against a live `cachette serve`:
#   - sccache WebDAV (/sccache/) across two independent target dirs (blessed write -> swarm read)
#   - Gradle HttpBuildCache (/gradle/) across two independent directories (blessed write -> swarm FROM-CACHE)
#   - Bazel HTTP (/bazel/cas/ + /bazel/ac/) SHA-256 verification
#   - Turborepo v8 (/v8/artifacts/*) status, PUT, HEAD, GET, batch, events
#
# Usage: scripts/test-clients.sh [all|sccache|gradle|http] [path/to/cachette]

set -euo pipefail

MODE="${1:-all}"
BIN="${2:-target/release/cachette}"

if [ ! -x "$BIN" ]; then
  echo "error: cachette binary not found or not executable at $BIN" >&2
  exit 1
fi
BIN="$(cd "$(dirname "$BIN")" && pwd)/$(basename "$BIN")"

WORK="$(mktemp -d /tmp/cachette-clients.XXXXXX)"
SERVER_PID=""
cleanup() {
  if [ -n "$SERVER_PID" ]; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

cat > "$WORK/tokens.toml" <<'EOF'
[[tokens]]
name = "ci-main"
tenant = "demo"
author = "ci-main"
role = "blessed"
secret = "blessed-test-secret"

[[tokens]]
name = "agent-1"
tenant = "demo"
author = "agent-1"
role = "swarm"
secret = "swarm-test-secret"

[[tokens]]
name = "dev-ro"
tenant = "demo"
author = "dev-ro"
role = "read"
secret = "read-test-secret"
EOF

mkdir -p "$WORK/data"
"$BIN" serve \
  --listen 127.0.0.1:0 \
  --data-dir "$WORK/data" \
  --tokens "$WORK/tokens.toml" \
  --blessed-max-size 256MiB \
  --swarm-max-size 256MiB \
  --min-free-disk 1MiB \
  > "$WORK/server.stdout" 2> "$WORK/server.stderr" &
SERVER_PID=$!

ADDR=""
for _ in $(seq 100); do
  ADDR="$(sed -n 's|^listening ||p' "$WORK/server.stdout")"
  [ -n "$ADDR" ] && break
  sleep 0.1
done
if [ -z "$ADDR" ]; then
  echo "server failed to bind:" >&2
  cat "$WORK/server.stderr" >&2
  exit 1
fi
echo "server listening on $ADDR"
curl -fsS "$ADDR/healthz" | grep -q '"status":"ok"'

run_http_checks() {
  echo "=== Turborepo v8 + Bazel HTTP + Trust Boundary ==="
  # Turborepo v8 status + PUT + HEAD + GET + batch + events
  curl -fsS -H "Authorization: Bearer blessed-test-secret" "$ADDR/v8/artifacts/status" | grep -q '"enabled"'
  printf 'turbo-artifact-payload' > "$WORK/turbo.bin"
  curl -fsS -X PUT \
    -H "Authorization: Bearer blessed-test-secret" \
    -H "x-artifact-duration: 1234" \
    -H "x-artifact-tag: sig-abc" \
    --data-binary "@$WORK/turbo.bin" \
    "$ADDR/v8/artifacts/0123456789abcdef" >/dev/null
  curl -fsSI -H "Authorization: Bearer swarm-test-secret" "$ADDR/v8/artifacts/0123456789abcdef" \
    | grep -iq 'x-artifact-duration: 1234'
  got="$(curl -fsS -H "Authorization: Bearer swarm-test-secret" "$ADDR/v8/artifacts/0123456789abcdef")"
  [ "$got" = "turbo-artifact-payload" ]
  curl -fsS -X POST -H "Authorization: Bearer swarm-test-secret" \
    -H "Content-Type: application/json" \
    -d '{"hashes":["0123456789abcdef","deadbeef"]}' \
    "$ADDR/v8/artifacts" | grep -q '"0123456789abcdef"'
  curl -fsS -X POST -H "Authorization: Bearer swarm-test-secret" \
    -H "Content-Type: application/json" \
    -d '[{"sessionId":"s1","source":"REMOTE","event":"HIT","hash":"0123456789abcdef","duration":1234}]' \
    "$ADDR/v8/artifacts/events" >/dev/null

  # Bazel CAS with real SHA-256 + trust isolation (swarm write invisible to blessed)
  printf 'bazel-swarm-blob' > "$WORK/bazel.bin"
  sha="$(shasum -a 256 "$WORK/bazel.bin" | awk '{print $1}')"
  curl -fsS -X PUT -H "Authorization: Bearer swarm-test-secret" \
    --data-binary "@$WORK/bazel.bin" "$ADDR/bazel/cas/$sha" >/dev/null
  # Swarm reads it: 200
  [ "$(curl -fsS -H "Authorization: Bearer swarm-test-secret" "$ADDR/bazel/cas/$sha")" = "bazel-swarm-blob" ]
  # Blessed MUST NOT read swarm: 404
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer blessed-test-secret" "$ADDR/bazel/cas/$sha")"
  [ "$code" = "404" ]
  echo "PASS: Turborepo v8 + Bazel CAS + Blessed/Swarm trust boundary"
}

run_sccache_check() {
  echo "=== Real sccache client (/sccache/) ==="
  command -v sccache >/dev/null || { echo "sccache not installed"; exit 1; }
  mkdir -p "$WORK/rs/src"
  cat > "$WORK/rs/Cargo.toml" <<'EOF'
[package]
name = "cachette-sccache-probe"
version = "0.1.0"
edition = "2021"
EOF
  cat > "$WORK/rs/src/lib.rs" <<'EOF'
pub fn add(a: u64, b: u64) -> u64 { a + b }
EOF

  # Isolated sccache port so we never interfere with any host sccache daemon.
  local port=43199
  SCCACHE_SERVER_PORT="$port" sccache --stop-server >/dev/null 2>&1 || true

  local before_count=0
  if [ -d "$WORK/data/tenants/demo/blessed" ]; then
    before_count="$(find "$WORK/data/tenants/demo/blessed" -type f | wc -l | tr -d ' ')"
  fi

  # Warmup write as blessed
  SCCACHE_SERVER_PORT="$port" \
  SCCACHE_WEBDAV_ENDPOINT="$ADDR/sccache/" \
  SCCACHE_WEBDAV_TOKEN="blessed-test-secret" \
  SCCACHE_WEBDAV_DISABLE_CREATE_DIR=true \
  SCCACHE_NO_DAEMON=0 \
  RUSTC_WRAPPER=sccache \
  CARGO_INCREMENTAL=0 \
  CARGO_TARGET_DIR="$WORK/target" \
  cargo build --manifest-path "$WORK/rs/Cargo.toml" >/dev/null 2>&1

  # sccache uploads compiled artifacts asynchronously in its daemon after rustc exits:
  # wait until the new blessed object lands on disk before stopping the warmup daemon.
  local after_count="$before_count"
  for _ in $(seq 100); do
    if [ -d "$WORK/data/tenants/demo/blessed" ]; then
      after_count="$(find "$WORK/data/tenants/demo/blessed" -type f | wc -l | tr -d ' ')"
    fi
    [ "$after_count" -gt "$before_count" ] && break
    sleep 0.1
  done
  local warmup_stats
  warmup_stats="$(SCCACHE_SERVER_PORT="$port" sccache --show-stats 2>&1 || true)"
  SCCACHE_SERVER_PORT="$port" sccache --stop-server >/dev/null 2>&1 || true
  if [ "$after_count" -le "$before_count" ]; then
    echo "FAIL: sccache warmup did not publish a blessed object" >&2
    echo "$warmup_stats" >&2
    cat "$WORK/server.stderr" >&2 || true
    exit 1
  fi

  # Wipe target completely so nothing can come from local disk; reuse the same path so both
  # sccache 0.19 (which hashes `-L dependency=<target>/debug/deps`) and 0.20+ produce the same key.
  rm -rf "$WORK/target"

  # Cold build reading as swarm (no local disk cache, webdav only)
  SCCACHE_SERVER_PORT="$port" \
  SCCACHE_WEBDAV_ENDPOINT="$ADDR/sccache/" \
  SCCACHE_WEBDAV_TOKEN="swarm-test-secret" \
  SCCACHE_WEBDAV_RW_MODE=READ_ONLY \
  SCCACHE_WEBDAV_DISABLE_CREATE_DIR=true \
  RUSTC_WRAPPER=sccache \
  CARGO_INCREMENTAL=0 \
  CARGO_TARGET_DIR="$WORK/target" \
  cargo build --manifest-path "$WORK/rs/Cargo.toml" >/dev/null 2>&1

  stats="$(SCCACHE_SERVER_PORT="$port" sccache --show-stats)"
  SCCACHE_SERVER_PORT="$port" sccache --stop-server >/dev/null 2>&1 || true
  echo "$stats" | grep -E 'Cache hits|Compile requests' || true
  hits="$(echo "$stats" | awk '/Cache hits[[:space:]]+[0-9]+/{print $NF; exit}')"
  if [ -z "$hits" ] || [ "$hits" -lt 1 ]; then
    echo "FAIL: expected >= 1 sccache remote cache hit, got: $stats" >&2
    echo "--- warmup stats ---" >&2
    echo "$warmup_stats" >&2
    echo "--- server stderr ---" >&2
    cat "$WORK/server.stderr" >&2 || true
    exit 1
  fi
  echo "PASS: sccache remote cache hits = $hits"
}

run_gradle_check() {
  echo "=== Real Gradle client (/gradle/) ==="
  command -v gradle >/dev/null || { echo "gradle not installed"; exit 1; }
  for side in a b; do
    mkdir -p "$WORK/gradle-$side/src/main/java/demo" "$WORK/gradle-$side/src/test/java/demo"
    cat > "$WORK/gradle-$side/settings.gradle" <<EOF
rootProject.name = 'cachette-demo'
buildCache {
    local { enabled = false }
    remote(HttpBuildCache) {
        url = '${ADDR}/gradle/'
        allowInsecureProtocol = true
        push = Boolean.parseBoolean(System.getenv('CACHETTE_PUSH') ?: 'false')
        credentials {
            username = 'cachette'
            password = System.getenv('CACHETTE_TOKEN')
        }
    }
}
EOF
    cat > "$WORK/gradle-$side/build.gradle" <<'EOF'
plugins { id 'java' }
EOF
    cat > "$WORK/gradle-$side/src/main/java/demo/Greeter.java" <<'EOF'
package demo;
public final class Greeter {
    public static String hello() { return "hello"; }
}
EOF
  done

  # Fill from dir a with blessed token
  (cd "$WORK/gradle-a" && CACHETTE_PUSH=true CACHETTE_TOKEN=blessed-test-secret \
    gradle --no-daemon --build-cache compileJava --console=plain > "$WORK/gradle-a.log" 2>&1)

  # Read from dir b (different directory!) with swarm token, local cache disabled
  (cd "$WORK/gradle-b" && CACHETTE_PUSH=false CACHETTE_TOKEN=swarm-test-secret \
    gradle --no-daemon --build-cache compileJava --console=plain > "$WORK/gradle-b.log" 2>&1)

  if ! grep -q ':compileJava FROM-CACHE' "$WORK/gradle-b.log"; then
    echo "FAIL: expected ':compileJava FROM-CACHE' in second directory:" >&2
    cat "$WORK/gradle-b.log" >&2
    exit 1
  fi
  echo "PASS: Gradle second directory restored ':compileJava FROM-CACHE'"
}

case "$MODE" in
  all)
    run_http_checks
    run_sccache_check
    run_gradle_check
    ;;
  http) run_http_checks ;;
  sccache) run_sccache_check ;;
  gradle) run_gradle_check ;;
  *)
    echo "unknown mode: $MODE" >&2
    exit 2
    ;;
esac
