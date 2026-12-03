#[cfg(test)]
mod integration {
    use std::fs;
    use std::io::ErrorKind;
    use std::net::{Ipv4Addr, SocketAddr};
    use std::process::Command;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use axum::routing::get;
    use axum::{Json, Router};
    use base64::Engine;
    use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
    use cachette_core::action::ActionVerdict;
    use cachette_core::auth::{AuthorId, OidcPolicy, Role, TenantId, TrustTier};
    use cachette_core::key::{CacheKey, CacheProtocol, ContentHash};
    use cachette_core::protocol::{ClaimResponse, CompleteRequest, OidcExchangeResponse};
    use cachette_server::{
        RunningServer, ServerConfig, ServerError, ServerHandle, TlsConfig, TokenConfig,
    };
    use cachette_store::{Durability, StoreConfig};
    use http::{HeaderMap, Method, Request, StatusCode};
    use ring::rand::SystemRandom;
    use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
    use rustls_pki_types::PrivateKeyDer;
    use rustls_pki_types::pem::PemObject;
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::{self, JoinHandle};
    use tokio::time;
    use ureq::Agent;
    use ureq::tls::{Certificate, RootCerts, TlsConfig as ClientTls};

    const BLESSED: &str = "blessed-token";
    const SWARM: &str = "swarm-token";
    const READER: &str = "reader-token";
    const OTHER: &str = "other-tenant-token";
    const ADMIN: &str = "admin-token";
    const LOOPBACK: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    struct Fixture {
        dir: TempDir,
        config: ServerConfig,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let token = |name: &str, tenant: &str, role, secret: &str| TokenConfig {
                name: name.to_owned(),
                tenant: TenantId::new(tenant).unwrap(),
                author: AuthorId::new(name).unwrap(),
                role,
                secret: secret.to_owned(),
            };
            let config = ServerConfig {
                listen_addr: LOOPBACK,
                store: StoreConfig {
                    data_dir: dir.path().join("store"),
                    min_free_disk: 0,
                    durability: Durability::Fast,
                    max_object_size: 4 * 1024,
                    ..StoreConfig::default()
                },
                tokens: vec![
                    token("ci", "a", Role::Blessed, BLESSED),
                    token("branch", "a", Role::Swarm, SWARM),
                    token("reader", "a", Role::Read, READER),
                    token("other", "b", Role::Blessed, OTHER),
                    token("admin", "a", Role::Admin, ADMIN),
                ],
                ..ServerConfig::default()
            };
            Self { dir, config }
        }

        async fn start(&self) -> (RunningServer, Client) {
            let server = ServerHandle::start(self.config.clone()).await.unwrap();
            assert_ne!(server.local_addr().port(), 0);
            let client = Client {
                base: format!("http://{}", server.local_addr()),
                agent: client_agent(ClientTls::default()),
            };
            (server, client)
        }
    }

    fn client_agent(tls: ClientTls) -> Agent {
        Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(8)))
            .http_status_as_error(false)
            .allow_non_standard_methods(true)
            .proxy(None)
            .tls_config(tls)
            .build()
            .into()
    }

    struct Client {
        base: String,
        agent: Agent,
    }

    struct Reply {
        status: StatusCode,
        headers: HeaderMap,
        body: Vec<u8>,
    }

    impl Reply {
        fn json(&self) -> Value {
            serde_json::from_slice(&self.body).unwrap()
        }
    }

    impl Client {
        async fn call(
            &self,
            method: &str,
            path: &str,
            token: Option<&str>,
            body: &[u8],
            headers: &[(&str, &str)],
        ) -> Reply {
            let mut request = Request::builder()
                .method(Method::from_bytes(method.as_bytes()).unwrap())
                .uri(format!("{}{path}", self.base));
            if let Some(token) = token {
                request = request.header("authorization", format!("Bearer {token}"));
            }
            for &(name, value) in headers {
                request = request.header(name, value);
            }
            let request = request.body(body.to_vec()).unwrap();
            let agent = self.agent.clone();
            task::spawn_blocking(move || {
                let response = agent.run(request).unwrap();
                let (parts, mut payload) = response.into_parts();
                Reply {
                    status: parts.status,
                    headers: parts.headers,
                    body: payload.read_to_vec().unwrap(),
                }
            })
            .await
            .unwrap()
        }

        async fn json(
            &self,
            method: &str,
            path: &str,
            token: Option<&str>,
            value: &Value,
        ) -> Reply {
            self.call(
                method,
                path,
                token,
                &serde_json::to_vec(value).unwrap(),
                &[("content-type", "application/json")],
            )
            .await
        }

        async fn get(&self, path: &str, token: Option<&str>) -> Reply {
            self.call("GET", path, token, &[], &[]).await
        }

        async fn put(&self, path: &str, token: &str, data: &[u8]) -> Reply {
            self.call("PUT", path, Some(token), data, &[]).await
        }
    }

    #[tokio::test]
    async fn gradle_status_head_get_limits_and_authentication() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        assert_eq!(client.get("/healthz", None).await.json()["status"], "ok");
        assert_eq!(client.get("/key", Some(BLESSED)).await.status, 404);
        assert_eq!(client.get("/gradle/key", None).await.status, 401);
        assert_eq!(
            client
                .put("/gradle/nested/key", BLESSED, b"gradle")
                .await
                .status,
            201
        );
        let head = client
            .call("HEAD", "/gradle/nested/key", Some(BLESSED), &[], &[])
            .await;
        assert_eq!(head.status, 200);
        assert_eq!(head.headers["content-length"], "6");
        assert_eq!(head.body, b"");
        assert_eq!(
            client.get("/gradle/nested/key", Some(BLESSED)).await.body,
            b"gradle"
        );
        for password in [BLESSED.to_owned(), URL_SAFE_NO_PAD.encode(BLESSED)] {
            let basic = format!("Basic {}", STANDARD.encode(format!("ignored:{password}")));
            let response = client
                .call(
                    "GET",
                    "/gradle/nested/key",
                    None,
                    &[],
                    &[("authorization", &basic)],
                )
                .await;
            assert_eq!(response.status, 200);
        }
        assert_eq!(
            client.put("/gradle/readonly", READER, b"no").await.status,
            403
        );
        assert_eq!(
            client.put("/gradle/huge", BLESSED, &[0; 4097]).await.status,
            413
        );
        assert_eq!(client.get("/gradle/huge", Some(BLESSED)).await.status, 404);
        let metrics = client.get("/metrics", None).await;
        assert_eq!(metrics.status, 200);
        let metrics = String::from_utf8(metrics.body).unwrap();
        assert!(
            metrics.lines().any(|line| {
                line.starts_with("cachette_requests_total{")
                    && line.contains("protocol=\"gradle\"")
                    && line.contains("status=\"201\"")
                    && line.contains("tier=\"blessed\"")
                    && line.ends_with("} 1")
            }),
            "Gradle write metric missing"
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn tenants_and_roles_cannot_cross_their_trust_boundaries() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        assert_eq!(
            client
                .put("/gradle/shared", BLESSED, b"tenant a")
                .await
                .status,
            201
        );
        assert_eq!(client.get("/gradle/shared", Some(OTHER)).await.status, 404);
        assert_eq!(
            client
                .put("/gradle/shared", OTHER, b"tenant b")
                .await
                .status,
            201
        );
        assert_eq!(
            client.put("/gradle/shared", SWARM, b"poison").await.status,
            200
        );
        let spoof = [("x-cachette-tenant", "b")];
        assert_eq!(
            client
                .call("GET", "/gradle/shared", Some(SWARM), &[], &spoof)
                .await
                .body,
            b"tenant a"
        );
        assert_eq!(
            client.get("/gradle/shared", Some(OTHER)).await.body,
            b"tenant b"
        );
        assert_eq!(
            client.put("/gradle/pr", SWARM, b"untrusted").await.status,
            201
        );
        assert_eq!(client.get("/gradle/pr", Some(BLESSED)).await.status, 404);
        assert_eq!(
            client.get("/gradle/pr", Some(READER)).await.body,
            b"untrusted"
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn disk_reserve_is_a_gradle_413() {
        let mut fx = Fixture::new();
        fx.config.store.min_free_disk = u64::MAX;
        let (server, client) = fx.start().await;
        assert_eq!(
            client.put("/gradle/key", BLESSED, b"cache").await.status,
            413
        );
        assert_eq!(client.get("/gradle/key", Some(BLESSED)).await.status, 404);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn sccache_webdav_multistatus_and_nested_blobs() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        assert_eq!(
            client
                .call("MKCOL", "/sccache/a/b", Some(SWARM), &[], &[])
                .await
                .status,
            201
        );
        for collection in ["/sccache/", "/sccache/a/b/"] {
            let response = client
                .call("PROPFIND", collection, Some(SWARM), &[], &[("depth", "0")])
                .await;
            assert_eq!(response.status, 207);
            let xml = String::from_utf8(response.body).unwrap();
            assert!(xml.contains("<D:collection/>"));
            assert!(xml.contains("<D:getlastmodified>"));
        }
        assert_eq!(
            client
                .put("/sccache/a/b/key", SWARM, b"sccache")
                .await
                .status,
            201
        );
        let stat = client
            .call(
                "PROPFIND",
                "/sccache/a/b/key",
                Some(SWARM),
                &[],
                &[("depth", "0")],
            )
            .await;
        assert_eq!(stat.status, 207);
        let xml = String::from_utf8(stat.body).unwrap();
        assert!(xml.contains("<D:getcontentlength>7"));
        assert!(xml.contains("<D:getlastmodified>"));
        assert!(xml.contains("<D:getetag>"));
        assert_eq!(
            client.get("/sccache/a/b/key", Some(SWARM)).await.body,
            b"sccache"
        );
        assert_eq!(
            client
                .call("HEAD", "/sccache/a/b/key", Some(SWARM), &[], &[])
                .await
                .status,
            200
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn turbo_v8_artifact_metadata_batch_and_events() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        assert_eq!(
            client.get("/v8/artifacts/status", Some(SWARM)).await.json(),
            json!({"status":"enabled"})
        );
        let path = "/v8/artifacts/turbo-key";
        let headers = [
            ("x-artifact-tag", "signed-tag"),
            ("x-artifact-duration", "23"),
        ];
        for _ in 0..2 {
            let uploaded = client
                .call("PUT", path, Some(SWARM), b"cache", &headers)
                .await;
            assert_eq!(uploaded.status, 200);
            assert_eq!(uploaded.json(), json!({"urls":[]}));
        }
        let no_metadata = client.put("/v8/artifacts/plain", SWARM, b"raw").await;
        assert_eq!(no_metadata.status, 200);
        assert_eq!(no_metadata.json(), json!({"urls":[]}));
        for method in ["HEAD", "GET"] {
            let reply = client.call(method, path, Some(SWARM), &[], &[]).await;
            assert_eq!(reply.status, 200);
            assert_eq!(reply.headers["x-artifact-tag"], "signed-tag");
            assert_eq!(reply.headers["x-artifact-duration"], "23");
            assert_eq!(reply.headers["content-length"], "5");
            assert_eq!(
                reply.body,
                if method == "HEAD" {
                    &b""[..]
                } else {
                    &b"cache"[..]
                }
            );
        }
        let batch = client
            .json(
                "POST",
                "/v8/artifacts",
                Some(SWARM),
                &json!({"hashes":["turbo-key", "plain", "unknown"]}),
            )
            .await;
        assert_eq!(
            batch.json(),
            json!({
                "turbo-key":{"size":5,"taskDurationMs":23,"tag":"signed-tag"},
                "plain":{"size":3,"taskDurationMs":0,"tag":null},
                "unknown":null
            })
        );
        assert_eq!(
            client
                .json(
                    "POST",
                    "/v8/artifacts/events",
                    Some(SWARM),
                    &json!([{"event":"HIT"},{"event":"MISS"},{"event":"HIT"}])
                )
                .await
                .status,
            200
        );
        let metrics = String::from_utf8(client.get("/metrics", None).await.body).unwrap();
        assert!(metrics.contains("cachette_turbo_hits_total 2"));
        assert!(metrics.contains("cachette_turbo_misses_total 1"));
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn bazel_remote_cache_separates_ac_and_cas_and_checks_sha256() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        let digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        let ac = format!("/bazel/ac/{digest}");
        let cas = format!("/bazel/cas/{digest}");
        assert_eq!(client.put(&ac, BLESSED, b"action result").await.status, 201);
        assert_eq!(client.get(&cas, Some(BLESSED)).await.status, 404);
        assert_eq!(client.put(&cas, BLESSED, b"incorrect").await.status, 400);
        assert_eq!(client.put(&cas, BLESSED, b"abc").await.status, 201);
        assert_eq!(client.get(&cas, Some(BLESSED)).await.body, b"abc");
        assert_eq!(client.get(&ac, Some(BLESSED)).await.body, b"action result");
        assert_eq!(
            client
                .call("HEAD", &cas, Some(BLESSED), &[], &[])
                .await
                .headers["content-length"],
            "3"
        );
        assert_eq!(
            client
                .call("HEAD", &ac, Some(BLESSED), &[], &[])
                .await
                .headers["content-length"],
            "13"
        );
        assert_eq!(
            client
                .get("/bazel/ac/no-digest", Some(BLESSED))
                .await
                .status,
            400
        );
        server.shutdown().await.unwrap();
    }

    fn verdict(
        action_key: ContentHash,
        host: &str,
        outputs_hash: Option<ContentHash>,
    ) -> ActionVerdict {
        ActionVerdict {
            action_key,
            exit_code: 0,
            duration_ms: 100,
            stdout_tail: "ok".to_owned(),
            stderr_tail: String::new(),
            outputs_hash,
            produced_by_host: host.to_owned(),
            created_at_epoch_s: 1_800_000_000,
            is_flaky: false,
        }
    }

    fn completion(key: ContentHash, claim: &Value, verdict: ActionVerdict) -> Value {
        serde_json::to_value(CompleteRequest {
            action_key: key,
            attempt_id: claim["attempt_id"].as_u64().unwrap(),
            lease_token: claim["lease_token"].as_str().unwrap().to_owned(),
            verdict,
        })
        .unwrap()
    }

    async fn put_claim_outputs(
        client: &Client,
        key: ContentHash,
        credential: &str,
        claim: &Value,
        data: &[u8],
    ) -> Reply {
        client
            .call(
                "PUT",
                &format!("/api/v1/actions/{key}/outputs"),
                Some(credential),
                data,
                &[
                    ("x-cachette-attempt-id", &claim["attempt_id"].to_string()),
                    (
                        "x-cachette-lease-token",
                        claim["lease_token"].as_str().unwrap(),
                    ),
                ],
            )
            .await
    }

    #[tokio::test]
    async fn claim_of_new_generation_fences_previous_leader() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        let key = ContentHash::of(b"same-action");
        let claim = |generation, host| {
            json!({
                "action_key": key, "host_id": host, "task_name": "test", "lease_secs": 60,
                "lineage": {"repo":"repo", "lineage":"pr-1", "task":"test", "generation":generation, "protected_ref":false}
            })
        };
        let path = "/api/v1/exec/claim";
        let first = client
            .json("POST", path, Some(SWARM), &claim(1, "first"))
            .await
            .json();
        assert_eq!(first["status"], "granted");
        let next = client
            .json("POST", path, Some(SWARM), &claim(2, "next"))
            .await
            .json();
        assert_eq!(next["status"], "granted");
        assert_ne!(first["attempt_id"], next["attempt_id"]);
        for (host, grant, status) in [("first", first, 409), ("next", next, 200)] {
            let done = completion(key, &grant, verdict(key, host, None));
            let reply = client
                .json("POST", "/api/v1/exec/complete", Some(SWARM), &done)
                .await;
            assert_eq!(reply.status, status);
        }
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn swarm_build_repairs_a_verdict_after_its_outputs_are_evicted() {
        let mut fx = Fixture::new();
        fx.config.store.swarm_max_size = 5_000;
        let (server, client) = fx.start().await;
        let key = ContentHash::of(b"orphan");
        let outputs = format!("/api/v1/actions/{key}/outputs");
        let verdict_path = format!("/api/v1/actions/{key}/verdict");
        let old_archive = vec![6; 3_500];
        let new_archive = b"new outputs";
        let claim =
            json!({"action_key": key, "host_id":"leader", "task_name":"build", "lease_secs":60});
        let claim_path = "/api/v1/exec/claim";
        let done_path = "/api/v1/exec/complete";
        let first = client
            .json("POST", claim_path, Some(SWARM), &claim)
            .await
            .json();
        assert_eq!(first["status"], "granted");
        assert_eq!(
            put_claim_outputs(&client, key, SWARM, &first, &old_archive)
                .await
                .status,
            201
        );
        let old = verdict(key, "leader", Some(ContentHash::of(&old_archive)));
        assert_eq!(
            client
                .json(
                    "POST",
                    done_path,
                    Some(SWARM),
                    &completion(key, &first, old)
                )
                .await
                .status,
            200
        );

        assert_eq!(
            client
                .put("/gradle/pressure", SWARM, &[2; 2_000])
                .await
                .status,
            201
        );
        let on_disk = |raw: &str| {
            let hash = CacheKey::new(raw)
                .unwrap()
                .storage_hash(CacheProtocol::Action);
            fx.config
                .store
                .data_dir
                .join("tenants/a/swarm")
                .join(hash.shard())
                .join(hash.to_hex())
        };
        let old_outputs = on_disk(&format!("outputs/{key}/{}", first["attempt_id"]));
        let stored_verdict = on_disk(&format!("verdict/{key}"));
        assert!(!old_outputs.exists());
        assert!(stored_verdict.exists());
        assert_eq!(client.get(&verdict_path, Some(SWARM)).await.status, 404);

        let next = client
            .json("POST", claim_path, Some(SWARM), &claim)
            .await
            .json();
        assert_eq!(next["status"], "granted");
        assert_eq!(
            put_claim_outputs(&client, key, SWARM, &next, new_archive)
                .await
                .status,
            201
        );
        assert!(
            stored_verdict.exists(),
            "repair must replace the old verdict"
        );
        let new = verdict(key, "leader", Some(ContentHash::of(new_archive)));
        assert_eq!(
            client
                .json(
                    "POST",
                    done_path,
                    Some(SWARM),
                    &completion(key, &next, new.clone())
                )
                .await
                .status,
            200
        );
        assert_eq!(
            client.get(&verdict_path, Some(SWARM)).await.json(),
            json!(new)
        );
        assert_eq!(client.get(&outputs, Some(SWARM)).await.body, new_archive);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn action_leases_fence_old_leaders_and_publish_matching_outputs() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        let key = ContentHash::of(b"build");
        let claim = |host, lease_secs| json!({"action_key": key, "host_id":host,"task_name":"build","lease_secs":lease_secs});
        let claim_path = "/api/v1/exec/claim";
        let complete_path = "/api/v1/exec/complete";
        let first = client
            .json("POST", claim_path, Some(BLESSED), &claim("first", 1))
            .await
            .json();
        assert_eq!(first["status"], "granted");
        let busy = client
            .json("POST", claim_path, Some(BLESSED), &claim("next", 10))
            .await
            .json();
        assert_eq!(busy["status"], "busy");
        assert_eq!(busy["attempt_id"], first["attempt_id"]);
        assert_eq!(busy["holder_host_id"], "first");
        assert_eq!(busy.get("lease_token"), None);
        time::sleep(Duration::from_millis(1_050)).await;
        let next = client
            .json("POST", claim_path, Some(BLESSED), &claim("next", 10))
            .await
            .json();
        let id = next["attempt_id"].as_u64().unwrap();
        assert!(id > first["attempt_id"].as_u64().unwrap());
        assert_ne!(first["lease_token"], next["lease_token"]);
        let stale = completion(key, &first, verdict(key, "first", None));
        assert_eq!(
            client
                .json("POST", complete_path, Some(BLESSED), &stale)
                .await
                .status,
            409
        );
        let outputs = format!("/api/v1/actions/{key}/outputs");
        let verdict_path = format!("/api/v1/actions/{key}/verdict");
        assert_eq!(client.put(&outputs, BLESSED, b"bypass").await.status, 409);
        let expected = verdict(key, "next", Some(ContentHash::of(b"archive")));
        let done = completion(key, &next, expected.clone());
        assert_eq!(
            client
                .json("POST", complete_path, Some(BLESSED), &done)
                .await
                .status,
            409
        );
        assert_eq!(
            client
                .json("POST", complete_path, Some(OTHER), &done)
                .await
                .status,
            409
        );
        assert_eq!(
            put_claim_outputs(&client, key, BLESSED, &next, b"archive")
                .await
                .status,
            201
        );
        assert_eq!(client.get(&outputs, Some(BLESSED)).await.status, 404);
        assert_eq!(
            client
                .json("POST", complete_path, Some(BLESSED), &done)
                .await
                .status,
            200
        );
        assert_eq!(client.get(&outputs, Some(BLESSED)).await.body, b"archive");
        assert_eq!(
            client.get(&verdict_path, Some(BLESSED)).await.json(),
            json!(expected)
        );
        let cached = client
            .json("POST", claim_path, Some(BLESSED), &claim("another", 20))
            .await;
        assert!(
            matches!(serde_json::from_slice::<ClaimResponse>(&cached.body).unwrap(),
        ClaimResponse::Cached { verdict } if verdict == expected)
        );
        assert_eq!(
            client
                .json("POST", complete_path, Some(BLESSED), &done)
                .await
                .status,
            409
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn supersede_protects_blessed_subscriptions_and_requires_newer_generation() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        let key = ContentHash::of(b"test");
        let claim_path = "/api/v1/exec/claim";
        let supersede_path = "/api/v1/exec/supersede";
        let subscribe = |lineage| {
            json!({"action_key":key,"host_id":"leader","task_name":"test","lease_secs":30,
        "lineage":{"repo":"repo","lineage":lineage,"task":"test","generation":1,"protected_ref":false}})
        };
        let replace = |lineage, generation| json!({"repo":"repo","lineage":lineage,"generation":generation,"task":"test"});
        assert_eq!(
            client
                .json("POST", claim_path, Some(BLESSED), &subscribe("trusted"))
                .await
                .status,
            200
        );
        assert_eq!(
            client
                .json("POST", supersede_path, Some(SWARM), &replace("trusted", 2))
                .await
                .status,
            403
        );
        assert_eq!(
            client
                .json(
                    "POST",
                    supersede_path,
                    Some(SWARM),
                    &replace("refs/heads/main", 2)
                )
                .await
                .status,
            403
        );
        let a = client
            .json("POST", claim_path, Some(SWARM), &subscribe("pr-1"))
            .await
            .json();
        let b = client
            .json("POST", claim_path, Some(SWARM), &subscribe("pr-2"))
            .await
            .json();
        assert_eq!(b["status"], "busy");
        let first = client
            .json("POST", supersede_path, Some(SWARM), &replace("pr-1", 2))
            .await;
        assert_eq!(
            first.json(),
            json!({"removed_subscriptions":1,"invalidated_attempts":0})
        );
        assert_eq!(
            client
                .json("POST", supersede_path, Some(SWARM), &replace("pr-1", 2))
                .await
                .status,
            409
        );
        assert_eq!(
            client
                .json("POST", supersede_path, Some(SWARM), &replace("pr-1", 1))
                .await
                .status,
            409
        );
        let last = client
            .json("POST", supersede_path, Some(SWARM), &replace("pr-2", 2))
            .await;
        assert_eq!(
            last.json(),
            json!({"removed_subscriptions":1,"invalidated_attempts":1})
        );
        let complete = completion(key, &a, verdict(key, "leader", None));
        assert_eq!(
            client
                .json("POST", "/api/v1/exec/complete", Some(SWARM), &complete)
                .await
                .status,
            409
        );
        assert_eq!(
            client
                .json("POST", claim_path, Some(SWARM), &subscribe("pr-1"))
                .await
                .status,
            409
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn direct_action_api_admin_purge_and_tenant_flakes() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        let key = ContentHash::of(b"direct");
        let path = format!("/api/v1/actions/{key}/verdict");
        let expected = json!(verdict(key, "local", None));
        assert_eq!(
            client
                .json("PUT", &path, Some(SWARM), &expected)
                .await
                .status,
            204
        );
        assert_eq!(client.get(&path, Some(SWARM)).await.json(), expected);
        assert_eq!(client.get(&path, Some(BLESSED)).await.status, 404);
        let flake = json!({"task_name":"test","action_key":key,"host_id":"local",
        "first_exit_code":0,"second_exit_code":1,"observed_at_epoch_s":1_800_000_000});
        for _ in 0..2 {
            assert_eq!(
                client
                    .json("POST", "/api/v1/flakes", Some(SWARM), &flake)
                    .await
                    .status,
                202
            );
        }
        assert_eq!(
            client.get("/api/v1/flakes", Some(READER)).await.json()[0]["count"],
            2
        );
        assert_eq!(
            client.get("/api/v1/flakes", Some(OTHER)).await.json(),
            json!([])
        );
        let purge = json!({"author":"branch"});
        assert_eq!(
            client
                .json("POST", "/api/v1/admin/purge", Some(SWARM), &purge)
                .await
                .status,
            403
        );
        assert_eq!(
            client
                .json("POST", "/api/v1/admin/purge", Some(ADMIN), &purge)
                .await
                .json()["removed_entries"],
            1
        );
        assert_eq!(client.get(&path, Some(SWARM)).await.status, 404);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn flakes_are_isolated_by_write_tier_and_paginated_after_filtering() {
        let fx = Fixture::new();
        let (server, client) = fx.start().await;
        let path = "/api/v1/flakes";
        let key = ContentHash::of(b"flake");
        let event = |task_name, host_id| {
            json!({
                "action_key": key, "task_name":task_name, "host_id":host_id, "observed_at_epoch_s":1,
                "first_exit_code":0, "second_exit_code":1
            })
        };
        for (token, task_name, host_id) in [
            (SWARM, "a", "branch"),
            (BLESSED, "a", "ci"),
            (SWARM, "b", "branch"),
            (BLESSED, "c", "ci"),
        ] {
            assert_eq!(
                client
                    .json("POST", path, Some(token), &event(task_name, host_id))
                    .await
                    .status,
                202
            );
        }
        assert_eq!(
            client
                .json("POST", path, Some(READER), &event("a", "reader"))
                .await
                .status,
            403
        );
        let trusted = client.get(path, Some(BLESSED)).await.json();
        let rows = trusted.as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["tier"], "blessed");
        assert_eq!(rows[0]["count"], 1);
        assert_eq!(rows[0]["last_detail"]["host_id"], "ci");
        assert_eq!(rows[1]["task_name"], "c");

        let page = client
            .get("/api/v1/flakes?limit=1&offset=1", Some(BLESSED))
            .await
            .json();
        assert_eq!(page, json!([rows[1]]));
        let page = client
            .get("/api/v1/flakes?limit=1&offset=1", Some(SWARM))
            .await
            .json();
        let rows = page.as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["task_name"], "a");
        assert_eq!(rows[0]["tier"], "swarm");
        assert_eq!(rows[0]["last_detail"]["host_id"], "branch");
        server.shutdown().await.unwrap();
    }

    fn signed_jwt(key: &RsaKeyPair, payload: &Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"test-key","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(serde_json::to_vec(payload).unwrap());
        let message = format!("{header}.{claims}");
        let mut sig = vec![0; key.public().modulus_len()];
        key.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            message.as_bytes(),
            &mut sig,
        )
        .unwrap();
        let sig = URL_SAFE_NO_PAD.encode(sig);
        format!("{message}.{sig}")
    }

    async fn oidc_fixture() -> (Fixture, RsaKeyPair, JoinHandle<()>, Value) {
        let mut fx = Fixture::new();
        let private = fx.dir.path().join("test-rsa.pem");
        let generated = Command::new("openssl")
            .args([
                "genpkey",
                "-algorithm",
                "RSA",
                "-pkeyopt",
                "rsa_keygen_bits:2048",
                "-out",
            ])
            .arg(&private)
            .output()
            .unwrap();
        assert!(
            generated.status.success(),
            "openssl genpkey failed: {}",
            String::from_utf8_lossy(&generated.stderr)
        );
        let modulus = Command::new("openssl")
            .args(["rsa", "-noout", "-modulus", "-in"])
            .arg(&private)
            .output()
            .unwrap();
        assert!(modulus.status.success(), "openssl rsa -modulus failed");
        let modulus = String::from_utf8(modulus.stdout).unwrap();
        let hex = modulus.trim().strip_prefix("Modulus=").unwrap();
        let modulus: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|pos| u8::from_str_radix(&hex[pos..pos + 2], 16).unwrap())
            .collect();
        assert_eq!(modulus.len(), 256);
        let private = PrivateKeyDer::from_pem_file(private).unwrap();
        let key = RsaKeyPair::from_pkcs8(private.secret_der()).unwrap();
        let jwks = json!({"keys":[{"kid":"test-key","kty":"RSA","alg":"RS256","use":"sig",
        "n":URL_SAFE_NO_PAD.encode(modulus),"e":URL_SAFE_NO_PAD.encode([1, 0, 1])}]});
        let listener = TcpListener::bind(LOOPBACK).await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let published = Router::new().route("/jwks", get(move || async { Json(jwks) }));
        let jwks_server =
            task::spawn(async move { axum::serve(listener, published).await.unwrap() });
        let mut policy = OidcPolicy::new(vec!["42".to_owned()], "cachette-test");
        policy.issuer.clone_from(&issuer);
        policy.jwks_url = format!("{issuer}/jwks");
        policy.allowed_events.push("pull_request_target".to_owned());
        fx.config.oidc = Some(policy);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let push = json!({"iss":issuer,"aud":"cachette-test","repository_id":"42","ref_protected":"true",
        "event_name":"push","ref":"refs/heads/main","exp":now+120,"nbf":now-1});
        (fx, key, jwks_server, push)
    }

    #[tokio::test]
    async fn oidc_rejects_optional_protection_at_startup() {
        let mut fx = Fixture::new();
        let mut policy = OidcPolicy::new(vec!["42".to_owned()], "cachette-test");
        policy.require_protected_ref = false;
        fx.config.oidc = Some(policy);
        assert!(matches!(
            ServerHandle::start(fx.config).await,
            Err(ServerError::Config("invalid OIDC policy"))
        ));
    }

    #[tokio::test]
    async fn oidc_fetches_real_rsa_jwks_and_checks_protected_ref_audience_signature_and_times() {
        let (fx, key, jwks_server, push) = oidc_fixture().await;
        let (server, client) = fx.start().await;
        let expiry = push["exp"].as_u64().unwrap();
        let exchange = |jwt| json!({"id_token":jwt});
        let path = "/api/v1/auth/oidc";
        let ok = client
            .json("POST", path, None, &exchange(signed_jwt(&key, &push)))
            .await;
        assert_eq!(ok.status, 200);
        let blessed: OidcExchangeResponse = serde_json::from_slice(&ok.body).unwrap();
        assert_eq!(blessed.tier, TrustTier::Blessed);
        let mut pr = push.clone();
        pr["event_name"] = json!("pull_request_target");
        let ok = client
            .json("POST", path, None, &exchange(signed_jwt(&key, &pr)))
            .await;
        assert_eq!(ok.status, 200);
        let swarm: OidcExchangeResponse = serde_json::from_slice(&ok.body).unwrap();
        assert_eq!(swarm.tier, TrustTier::Swarm);
        assert_eq!(
            client.put("/gradle/pr", &swarm.token, b"PR").await.status,
            201
        );
        assert_eq!(
            client.get("/gradle/pr", Some(&blessed.token)).await.status,
            404
        );
        assert_eq!(
            client.get("/gradle/pr", Some(&swarm.token)).await.body,
            b"PR"
        );
        assert_eq!(client.get("/gradle/pr", Some(SWARM)).await.status, 404);
        let mut unprotected = push.clone();
        unprotected["ref_protected"] = json!("false");
        assert_eq!(
            client
                .json(
                    "POST",
                    path,
                    None,
                    &exchange(signed_jwt(&key, &unprotected))
                )
                .await
                .json()["tier"],
            "swarm"
        );
        for (field, invalid) in [
            ("aud", json!("wrong")),
            ("iss", json!("wrong")),
            ("nbf", json!(expiry)),
            ("exp", json!(1)),
        ] {
            let mut claims = push.clone();
            claims[field] = invalid;
            assert_eq!(
                client
                    .json("POST", path, None, &exchange(signed_jwt(&key, &claims)))
                    .await
                    .status,
                401,
                "{field}"
            );
        }
        let token = signed_jwt(&key, &push);
        let (payload, signature) = token.rsplit_once('.').unwrap();
        let mut bad = URL_SAFE_NO_PAD.decode(signature).unwrap();
        bad[0] ^= 1;
        let bad = format!("{payload}.{}", URL_SAFE_NO_PAD.encode(bad));
        assert_eq!(
            client.json("POST", path, None, &exchange(bad)).await.status,
            401
        );
        server.shutdown().await.unwrap();
        jwks_server.abort();
    }

    #[tokio::test]
    async fn oidc_busy_client_cannot_write_with_the_leaders_public_attempt() {
        let (fx, key, jwks_server, push) = oidc_fixture().await;
        let (server, client) = fx.start().await;
        let login = json!({"id_token":signed_jwt(&key, &push)});
        let exchange = async || {
            let response = client.json("POST", "/api/v1/auth/oidc", None, &login).await;
            assert_eq!(response.status, 200);
            let session: OidcExchangeResponse = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(session.tier, TrustTier::Blessed);
            session.token
        };
        let leader = &exchange().await;
        let other = &exchange().await;
        assert_ne!(
            ContentHash::of(leader.as_bytes()),
            ContentHash::of(other.as_bytes())
        );

        let action = ContentHash::of(b"oidc-action");
        let claim =
            |host| json!({"action_key":action,"host_id":host,"task_name":"build","lease_secs":60});
        let granted = client
            .json("POST", "/api/v1/exec/claim", Some(leader), &claim("leader"))
            .await
            .json();
        let busy = client
            .json("POST", "/api/v1/exec/claim", Some(other), &claim("other"))
            .await
            .json();
        assert_eq!(granted["status"], "granted");
        assert_eq!(busy["status"], "busy");
        assert_eq!(busy["attempt_id"], granted["attempt_id"]);
        assert_eq!(busy["holder_host_id"], "leader");
        assert_eq!(busy.get("lease_token"), None);

        let attempt = busy["attempt_id"].to_string();
        let host = busy["holder_host_id"].as_str().unwrap();
        let outputs_path = format!("/api/v1/actions/{action}/outputs");
        let done_path = "/api/v1/exec/complete";
        let archive = b"oidc outputs";
        let valid = verdict(action, host, Some(ContentHash::of(archive)));
        let failure = ActionVerdict {
            exit_code: 1,
            outputs_hash: None,
            ..valid.clone()
        };
        let mut forged =
            json!({"action_key":action, "attempt_id":busy["attempt_id"], "verdict":failure});
        for supplied in [None, Some("bad-token")] {
            let mut headers = vec![("x-cachette-attempt-id", attempt.as_str())];
            if let Some(token) = supplied {
                headers.push(("x-cachette-lease-token", token));
                forged["lease_token"] = json!(token);
            }
            assert_eq!(
                client
                    .call("PUT", &outputs_path, Some(other), archive, &headers)
                    .await
                    .status,
                409
            );
            assert_eq!(
                client
                    .json("POST", done_path, Some(other), &forged)
                    .await
                    .status,
                409
            );
        }
        assert_eq!(
            put_claim_outputs(&client, action, leader, &granted, archive)
                .await
                .status,
            201
        );
        assert_eq!(
            client
                .json(
                    "POST",
                    done_path,
                    Some(leader),
                    &completion(action, &granted, valid)
                )
                .await
                .status,
            200
        );
        assert_eq!(client.get(&outputs_path, Some(leader)).await.body, archive);
        server.shutdown().await.unwrap();
        jwks_server.abort();
    }

    #[tokio::test]
    async fn http_streams_large_objects_at_the_exact_payload_length() {
        let mut fx = Fixture::new();
        fx.config.store.max_object_size = 512 * 1024;
        let (server, client) = fx.start().await;
        let expected = vec![243; 512 * 1024];
        assert_eq!(
            client.put("/gradle/large", BLESSED, &expected).await.status,
            201
        );
        let downloaded = client.get("/gradle/large", Some(BLESSED)).await;
        assert_eq!(downloaded.status, 200);
        assert_eq!(downloaded.headers["content-length"], "524288");
        assert_eq!(
            ContentHash::of(&downloaded.body),
            ContentHash::of(&expected)
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn blocked_download_releases_connection_http_and_disk_permits() {
        let mut fx = Fixture::new();
        let size = 16 * 1024 * 1024;
        fx.config.store.max_object_size = u64::try_from(size).unwrap();
        fx.config.max_connections = 1;
        fx.config.max_concurrent_transfers = 1;
        fx.config.store.io_concurrency = 1;
        let (server, client) = fx.start().await;
        let path = "/gradle/blocked";
        assert_eq!(
            client
                .call(
                    "PUT",
                    path,
                    Some(BLESSED),
                    &vec![7; size],
                    &[("connection", "close")]
                )
                .await
                .status,
            201
        );

        server.shutdown().await.unwrap();
        fx.config.request_timeout = Duration::from_secs(1);
        let (server, client) = fx.start().await;
        let mut conn = TcpStream::connect(server.local_addr()).await.unwrap();
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {BLESSED}\r\n\r\n"
        );
        conn.write_all(request.as_bytes()).await.unwrap();
        let mut headers = Vec::new();
        time::timeout(Duration::from_secs(3), async {
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(conn.read_u8().await.unwrap());
            }
        })
        .await
        .unwrap();
        assert!(headers.starts_with(b"HTTP/1.1 200"));
        let head = time::timeout(
            Duration::from_secs(4),
            client.call("HEAD", path, Some(BLESSED), &[], &[("connection", "close")]),
        )
        .await
        .expect("a new cache request must complete while the download client is still paused");
        assert_eq!(head.status, 200, "disk and HTTP permits must be available");

        let mut partial = Vec::new();
        let result = time::timeout(Duration::from_secs(3), conn.read_to_end(&mut partial))
            .await
            .expect("blocked download must reach EOF");
        assert!(
            result.is_ok() || result.is_err_and(|error| error.kind() == ErrorKind::ConnectionReset)
        );
        assert!(
            partial.len() < size,
            "server kept transmitting after the deadline"
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn timed_out_upload_never_publishes_a_partial_blob() {
        let mut fx = Fixture::new();
        fx.config.request_timeout = Duration::from_millis(500);
        fx.config.max_concurrent_transfers = 1;
        let (server, client) = fx.start().await;
        let mut conn = TcpStream::connect(server.local_addr()).await.unwrap();
        let request = format!(
            "PUT /gradle/partial HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {BLESSED}\r\nContent-Length: 15\r\nConnection: close\r\n\r\npartial"
        );
        conn.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        time::timeout(Duration::from_secs(3), conn.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(
            response.starts_with(b"HTTP/1.1 408"),
            "{}",
            String::from_utf8_lossy(&response)
        );
        assert_eq!(
            client.get("/gradle/partial", Some(BLESSED)).await.status,
            404
        );
        assert_eq!(
            client
                .put("/gradle/complete", BLESSED, b"success")
                .await
                .status,
            201
        );
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn tls_uses_the_configured_certificate_and_supports_graceful_shutdown() {
        let mut fx = Fixture::new();
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
        let pem = cert.cert.pem();
        let cert_path = fx.dir.path().join("server.pem");
        let key_path = fx.dir.path().join("key.pem");
        fs::write(&cert_path, &pem).unwrap();
        fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();
        fx.config.tls = Some(TlsConfig {
            cert_path,
            key_path,
        });
        let server = ServerHandle::start(fx.config.clone()).await.unwrap();
        let root = Certificate::from_pem(pem.as_bytes()).unwrap();
        let tls = ClientTls::builder()
            .root_certs(RootCerts::Specific(Arc::new(vec![root])))
            .build();
        let client = Client {
            base: format!("https://{}", server.local_addr()),
            agent: client_agent(tls),
        };
        assert_eq!(client.get("/healthz", None).await.status, 200);
        assert_eq!(
            client
                .put("/gradle/tls", BLESSED, b"encrypted")
                .await
                .status,
            201
        );
        server.shutdown().await.unwrap();
    }
}
