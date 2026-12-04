# HTTP Protocols & Client Setup

`cachette serve` exposes five cache protocols on one HTTP/1.1 (or HTTPS) listener. All blob protocols require exact `Content-Length` on `PUT` (streaming without buffering large objects in RAM) and authenticate via `Authorization: Bearer <token>` or HTTP Basic (`password` = token).

Run `cachette setup --server <URL> [--gradle] [--sccache] [--turbo] [--bazel] [--apply]` to generate or apply client configurations automatically.

---

## 1. Gradle (`HttpBuildCache`)

* **Routes:** `GET`, `HEAD`, `PUT` on `/gradle/<key>`
* **Auth:** HTTP Basic (`username = "cachette"`, `password = <token>`) or `Bearer <token>`
* **Status codes:** `200` on hit, `404` on miss, `201` on publish (`200` on existing `swarm` key), `403` on read-only token, `413` on size/quota/disk limit.

Generated `~/.gradle/init.d/cachette.init.gradle`:

```groovy
gradle.settingsEvaluated { settings ->
    settings.buildCache {
        remote(HttpBuildCache) {
            url = 'https://cache.example.com/gradle/'
            push = true
            def token = System.getenv('CACHETTE_TOKEN')
            if (token) {
                credentials {
                    username = 'cachette'
                    password = token
                }
            }
        }
    }
}
```

---

## 2. `sccache` (WebDAV)

* **Routes:** `GET`, `HEAD`, `PUT`, `PROPFIND`, `MKCOL` on `/sccache/` and `/sccache/<key>`
* **Auth:** `Bearer <token>` via `SCCACHE_WEBDAV_TOKEN`
* **Headers:** Returns `ETag` and `Last-Modified` on `GET`/`HEAD`, XML `207 Multi-Status` on `PROPFIND`, and `201`/`200` on `MKCOL`.

```sh
export RUSTC_WRAPPER=sccache
export CARGO_INCREMENTAL=0
export SCCACHE_WEBDAV_ENDPOINT="https://cache.example.com/sccache/"
export SCCACHE_WEBDAV_TOKEN="$CACHETTE_TOKEN"
```

---

## 3. Turborepo Remote Cache v8

* **Routes:**
  * `GET /v8/artifacts/status` → `{"status":"enabled"}`
  * `HEAD /v8/artifacts/<hash>` & `GET /v8/artifacts/<hash>` → preserves `x-artifact-tag` and `x-artifact-duration`
  * `PUT /v8/artifacts/<hash>` → returns `200 {"urls":[]}`
  * `POST /v8/artifacts` → batch existence check (`{"hashes":[...]}` → map of metadata or `null` for missing entries)
  * `POST /v8/artifacts/events` → `200` no-op telemetry sink

```sh
export TURBO_API="https://cache.example.com"
export TURBO_TEAM="cachette"
export TURBO_TOKEN="$CACHETTE_TOKEN"
```

Note: `TURBO_TEAM` is accepted by Turborepo's client, while Cachette always derives the real tenant from the authenticated token.

---

## 4. Bazel HTTP Remote Cache

* **Routes:**
  * `GET`, `HEAD`, `PUT` on `/bazel/ac/<sha256>` (Action Cache)
  * `GET`, `HEAD`, `PUT` on `/bazel/cas/<sha256>` (Content-Addressable Storage)
* **Integrity:** Both endpoints validate `<sha256>` as 64 hex characters; `/bazel/cas/<sha256>` computes SHA-256 while streaming `PUT` and rejects mismatched payloads with `400 Bad Request`.

```text
# ~/.bazelrc
build --remote_cache=https://cache.example.com/bazel
build --remote_upload_local_results=true
```

Pass the bearer token via `--remote_header="Authorization=Bearer $CACHETTE_TOKEN"` (or a CI-generated `user.bazelrc`).

---

## 5. Cachette Action & Control API (`/api/v1/*`)

Used by `cachette exec`, `cachette supersede`, `cachette purge-author`, and `cachette oidc-login`:

| Method & Path | Purpose |
| :--- | :--- |
| `POST /api/v1/exec/claim` | Acquire a cross-host execution lease (`Granted { attempt_id, lease_secs, lease_token }`, `Cached { verdict }`, or `Busy { holder_host_id, retry_after_ms }`). |
| `PUT /api/v1/actions/{key}/outputs` | Upload `outputs.tar.zst` fenced by `x-cachette-attempt-id` and `x-cachette-lease-token`. |
| `POST /api/v1/exec/complete` | Publish an `ActionVerdict` fenced by `attempt_id` and `lease_token`. |
| `GET /api/v1/actions/{key}/verdict` | Fetch a cached `ActionVerdict` (respects role tier visibility). |
| `GET /api/v1/actions/{key}/outputs` | Download `outputs.tar.zst` (client verifies BLAKE3 against `verdict.outputs_hash`). |
| `POST /api/v1/exec/supersede` | Advance lineage generation and invalidate leases of older generations. |
| `POST /api/v1/flakes` / `GET /api/v1/flakes` | Report or list paginated flake events (tier-isolated, bounded to 1 000 per tier). |
| `POST /api/v1/auth/oidc` | Exchange a GitHub Actions OIDC JWT for a short-lived Cachette bearer token. |
| `POST /api/v1/admin/purge` | (`admin` role only) Purge `swarm` entries of one author within the caller's tenant. |

---

## 6. Operations Endpoints

* `GET /healthz` — Unauthenticated JSON liveness probe: `{"status":"ok","version":"..."}`.
* `GET /metrics` — Prometheus text exposition format with pre-registered counters, gauges, and histograms (`cachette_http_requests_total`, `cachette_http_request_duration_seconds`, `cachette_bytes_read_total`, `cachette_bytes_written_total`, `cachette_active_connections`, `cachette_active_transfers`, `cachette_evictions_total`).
