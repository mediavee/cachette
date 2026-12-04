#[cfg(test)]
mod integration {
    use std::fs;
    use std::io;
    use std::path::PathBuf;
    use std::time::Duration;

    use bytes::Bytes;
    use cachette_core::auth::{AuthorId, Role, TenantId, TrustTier};
    use cachette_core::key::{CacheKey, CacheProtocol, ContentHash};
    use cachette_store::{
        CacheStore, Durability, EntryMeta, GetStream, ObjectMeta, PutRequest, PutResult,
        READ_CHUNK, StoreConfig, StoreError,
    };
    use futures_util::{StreamExt, stream};
    use tempfile::TempDir;
    use tokio::task::JoinSet;
    use tokio::time::{sleep, timeout};

    const PROTOCOL: CacheProtocol = CacheProtocol::Gradle;

    struct Fixture {
        _dir: TempDir,
        config: StoreConfig,
        tenant: TenantId,
        author: AuthorId,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            Self {
                config: StoreConfig {
                    data_dir: dir.path().to_owned(),
                    min_free_disk: 0,
                    durability: Durability::Fast,
                    ..StoreConfig::default()
                },
                _dir: dir,
                tenant: TenantId::new("tenant").unwrap(),
                author: AuthorId::new("author").unwrap(),
            }
        }

        async fn open(&self) -> CacheStore {
            CacheStore::open(self.config.clone()).await.unwrap()
        }

        fn path(&self, tier: TrustTier, name: &str) -> PathBuf {
            let key = CacheKey::new(name).unwrap().storage_hash(PROTOCOL);
            self.config
                .data_dir
                .join("tenants")
                .join(self.tenant.as_str())
                .join(tier.as_str())
                .join(key.shard())
                .join(key.to_hex())
        }

        async fn put(
            &self,
            store: &CacheStore,
            role: Role,
            name: &str,
            data: Bytes,
        ) -> Result<PutResult, StoreError> {
            put(store, &self.tenant, &self.author, role, name, data).await
        }

        async fn get(
            &self,
            store: &CacheStore,
            role: Role,
            key: &str,
        ) -> Result<(GetStream, EntryMeta, TrustTier), StoreError> {
            store
                .open_get(&self.tenant, role, PROTOCOL, &CacheKey::new(key).unwrap())
                .await
        }
    }

    async fn put(
        store: &CacheStore,
        tenant: &TenantId,
        author: &AuthorId,
        role: Role,
        key: &str,
        data: Bytes,
    ) -> Result<PutResult, StoreError> {
        let key = CacheKey::new(key).unwrap();
        let request = PutRequest {
            tenant,
            role,
            author,
            protocol: PROTOCOL,
            key: &key,
            content_length: u64::try_from(data.len()).unwrap(),
        };
        store
            .put_stream(
                request,
                ObjectMeta::default(),
                stream::once(async move { Ok::<_, io::Error>(data) }),
            )
            .await
    }

    async fn collect(stream: GetStream) -> Bytes {
        match stream {
            GetStream::Bytes(bytes) => bytes,
            GetStream::Stream(mut stream, _permit) => {
                let mut out = Vec::new();
                while let Some(data) = stream.next().await {
                    let data = data.unwrap();
                    assert!(data.len() <= READ_CHUNK);
                    out.extend_from_slice(&data);
                }
                Bytes::from(out)
            }
            other => unreachable!("unexpected stream {other:?}"),
        }
    }

    #[tokio::test]
    async fn role_isolation_and_swarm_first_writer() {
        let mut fx = Fixture::new();
        fx.config.durability = Durability::Durable;
        let store = fx.open().await;
        fx.put(&store, Role::Swarm, "key", Bytes::from_static(b"first"))
            .await
            .unwrap();
        assert!(matches!(
            fx.get(&store, Role::Blessed, "key").await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            fx.put(&store, Role::Swarm, "key", Bytes::from_static(b"second"))
                .await,
            Err(StoreError::AlreadyExists)
        ));
        assert_eq!(
            collect(fx.get(&store, Role::Swarm, "key").await.unwrap().0).await,
            "first"
        );
        fx.put(&store, Role::Blessed, "key", Bytes::from_static(b"trusted"))
            .await
            .unwrap();
        assert!(matches!(
            fx.put(&store, Role::Swarm, "key", Bytes::from_static(b"third"))
                .await,
            Err(StoreError::AlreadyExists)
        ));
        assert!(matches!(
            fx.put(&store, Role::Read, "key", Bytes::new()).await,
            Err(StoreError::Forbidden)
        ));
        for role in [Role::Swarm, Role::Blessed] {
            let (body, meta, tier) = fx.get(&store, role, "key").await.unwrap();
            assert_eq!(tier, TrustTier::Blessed);
            assert_eq!(meta.content_blake3, ContentHash::of(b"trusted"));
            assert_eq!(collect(body).await, "trusted");
        }
        assert_eq!(
            fs::read_dir(fx.config.data_dir.join("tmp"))
                .unwrap()
                .count(),
            0
        );
    }

    #[tokio::test]
    async fn tier_lru_budgets_and_batched_recency() {
        let mut fx = Fixture::new();
        fx.config.blessed_max_size = 8;
        fx.config.swarm_max_size = 4;
        let store = fx.open().await;
        let data = Bytes::from_static(b"1234");
        fx.put(&store, Role::Blessed, "a", data.clone())
            .await
            .unwrap();
        fx.put(&store, Role::Blessed, "b", data.clone())
            .await
            .unwrap();
        fx.get(&store, Role::Blessed, "a").await.unwrap();
        sleep(Duration::from_millis(1_100)).await;
        fx.put(&store, Role::Swarm, "s1", data.clone())
            .await
            .unwrap();
        fx.put(&store, Role::Swarm, "s2", data.clone())
            .await
            .unwrap();
        assert_eq!(store.eviction_count(TrustTier::Blessed), 0);
        fx.put(&store, Role::Blessed, "c", data).await.unwrap();
        assert!(matches!(
            fx.get(&store, Role::Blessed, "b").await,
            Err(StoreError::NotFound)
        ));
        assert!(fx.get(&store, Role::Blessed, "a").await.is_ok());
        assert!(matches!(
            fx.get(&store, Role::Swarm, "s1").await,
            Err(StoreError::NotFound)
        ));
        assert!(fx.get(&store, Role::Swarm, "s2").await.is_ok());
        assert_eq!(store.eviction_count(TrustTier::Blessed), 1);
        assert_eq!(store.eviction_count(TrustTier::Swarm), 1);
        assert_eq!(
            store
                .tier_bytes(&fx.tenant, TrustTier::Blessed)
                .await
                .unwrap(),
            8
        );
        assert_eq!(
            store
                .tier_bytes(&fx.tenant, TrustTier::Swarm)
                .await
                .unwrap(),
            4
        );
    }

    #[tokio::test]
    async fn reserves_minimum_free_disk() {
        let mut fx = Fixture::new();
        fx.config.min_free_disk = u64::MAX;
        let store = fx.open().await;
        assert!(matches!(
            fx.put(&store, Role::Blessed, "a", Bytes::from_static(b"a"))
                .await,
            Err(StoreError::DiskFull)
        ));
        assert_eq!(
            fs::read_dir(fx.config.data_dir.join("tmp"))
                .unwrap()
                .count(),
            0
        );
    }

    #[tokio::test]
    async fn per_author_quota_and_purge_leave_other_authors_and_blessed_intact() {
        let mut fx = Fixture::new();
        fx.config.swarm_author_quota = 4;
        let store = fx.open().await;
        let data = Bytes::from_static(b"1234");
        fx.put(&store, Role::Swarm, "one", data.clone())
            .await
            .unwrap();
        assert!(matches!(
            fx.put(&store, Role::Swarm, "two", data.clone()).await,
            Err(StoreError::QuotaExceeded)
        ));
        let other = AuthorId::new("other").unwrap();
        put(
            &store,
            &fx.tenant,
            &other,
            Role::Swarm,
            "other",
            data.clone(),
        )
        .await
        .unwrap();
        fx.put(&store, Role::Blessed, "blessed", data.clone())
            .await
            .unwrap();
        let result = store.purge_author(&fx.tenant, &fx.author).await.unwrap();
        assert_eq!((result.removed_entries, result.freed_bytes), (1, 4));
        fx.put(&store, Role::Swarm, "two", data).await.unwrap();
        assert!(matches!(
            fx.get(&store, Role::Swarm, "one").await,
            Err(StoreError::NotFound)
        ));
        assert!(fx.get(&store, Role::Swarm, "other").await.is_ok());
        assert!(fx.get(&store, Role::Blessed, "blessed").await.is_ok());
    }

    #[tokio::test]
    async fn failed_unlink_preserves_eviction_and_purge_accounting() {
        let mut fx = Fixture::new();
        fx.config.swarm_max_size = 4;
        let store = fx.open().await;
        let data = Bytes::from_static(b"1234");
        fx.put(&store, Role::Swarm, "blocked", data.clone())
            .await
            .unwrap();
        let path = fx.path(TrustTier::Swarm, "blocked");
        let saved = path.with_extension("saved");
        fs::rename(&path, &saved).unwrap();
        fs::create_dir(&path).unwrap();

        assert!(matches!(
            store.purge_author(&fx.tenant, &fx.author).await,
            Err(StoreError::Io(_))
        ));
        assert_eq!(
            store
                .tier_bytes(&fx.tenant, TrustTier::Swarm)
                .await
                .unwrap(),
            4
        );
        assert!(matches!(
            fx.put(&store, Role::Swarm, "new", data).await,
            Err(StoreError::Io(_))
        ));
        assert_eq!(
            store
                .tier_bytes(&fx.tenant, TrustTier::Swarm)
                .await
                .unwrap(),
            8
        );
        assert_eq!(store.eviction_count(TrustTier::Swarm), 0);

        fs::remove_dir(&path).unwrap();
        fs::rename(saved, &path).unwrap();
        let result = store.purge_author(&fx.tenant, &fx.author).await.unwrap();
        assert_eq!((result.removed_entries, result.freed_bytes), (2, 8));
        assert_eq!(
            store
                .tier_bytes(&fx.tenant, TrustTier::Swarm)
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn crash_recovery_removes_temp_orphan_files_and_missing_rows() {
        let fx = Fixture::new();
        let store = fx.open().await;
        for key in ["live", "missing"] {
            fx.put(&store, Role::Blessed, key, Bytes::from_static(b"obj"))
                .await
                .unwrap();
        }
        drop(store);
        fs::remove_file(fx.path(TrustTier::Blessed, "missing")).unwrap();
        let orphan = fx.path(TrustTier::Blessed, "orphan");
        fs::create_dir_all(orphan.parent().unwrap()).unwrap();
        fs::copy(fx.path(TrustTier::Blessed, "live"), &orphan).unwrap();
        fs::write(fx.config.data_dir.join("tmp/crash"), "partial data").unwrap();
        let store = fx.open().await;
        assert!(!orphan.exists());
        assert_eq!(
            fs::read_dir(fx.config.data_dir.join("tmp"))
                .unwrap()
                .count(),
            0
        );
        assert!(matches!(
            fx.get(&store, Role::Blessed, "missing").await,
            Err(StoreError::NotFound)
        ));
        assert_eq!(
            store
                .tier_bytes(&fx.tenant, TrustTier::Blessed)
                .await
                .unwrap(),
            3
        );
        assert_eq!(
            collect(fx.get(&store, Role::Blessed, "live").await.unwrap().0).await,
            "obj"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writes_reads_evictions_and_open_file_replacements() {
        let mut fx = Fixture::new();
        let len = 5 * READ_CHUNK;
        fx.config.blessed_max_size = u64::try_from(2 * len).unwrap();
        let store = fx.open().await;
        let body = Bytes::from(vec![37; len]);
        fx.put(&store, Role::Blessed, "shared", body.clone())
            .await
            .unwrap();
        let (old, meta, _) = fx.get(&store, Role::Blessed, "shared").await.unwrap();
        assert!(matches!(old, GetStream::Stream(_, _)));
        let mut jobs = JoinSet::new();
        for index in 0..24 {
            let store = store.clone();
            let tenant = fx.tenant.clone();
            let author = fx.author.clone();
            jobs.spawn(async move {
                let value = Bytes::from(vec![index; len]);
                let name = if index % 2 == 0 {
                    "shared".to_owned()
                } else {
                    format!("key-{index}")
                };
                put(&store, &tenant, &author, Role::Blessed, &name, value)
                    .await
                    .unwrap();
                let shared = CacheKey::new("shared").unwrap();
                match store
                    .open_get(&tenant, Role::Blessed, PROTOCOL, &shared)
                    .await
                {
                    Ok((stream, meta, _)) => {
                        assert_eq!(ContentHash::of(&collect(stream).await), meta.content_blake3);
                    }
                    Err(StoreError::NotFound) => {}
                    Err(error) => unreachable!("unexpected read failure {error}"),
                }
            });
        }
        timeout(Duration::from_secs(10), async {
            while let Some(result) = jobs.join_next().await {
                result.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(meta.content_blake3, ContentHash::of(&body));
        assert_eq!(collect(old).await, body);
        assert!(store.eviction_count(TrustTier::Blessed) > 0);
        assert!(
            store
                .tier_bytes(&fx.tenant, TrustTier::Blessed)
                .await
                .unwrap()
                <= fx.config.blessed_max_size
        );
    }

    #[tokio::test]
    async fn cancelled_upload_releases_the_reservation_and_temp_file() {
        let mut fx = Fixture::new();
        fx.config.max_inflight_bytes = 2_500;
        let store = fx.open().await;
        let writer = store.clone();
        let tenant = fx.tenant.clone();
        let author = fx.author.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let writing = tokio::spawn(async move {
            let key = CacheKey::new("unfinished").unwrap();
            let req = PutRequest {
                tenant: &tenant,
                author: &author,
                role: Role::Swarm,
                protocol: PROTOCOL,
                key: &key,
                content_length: 2_000,
            };
            let body = stream::once(async move {
                started.send(()).unwrap();
                Ok::<_, io::Error>(Bytes::from_static(b"begin"))
            })
            .chain(stream::pending());
            writer.put_stream(req, ObjectMeta::default(), body).await
        });
        ready.await.unwrap();
        assert!(matches!(
            fx.put(&store, Role::Swarm, "second", Bytes::from(vec![0; 2_000]))
                .await,
            Err(StoreError::DiskFull)
        ));
        writing.abort();
        assert!(writing.await.unwrap_err().is_cancelled());
        assert_eq!(
            fs::read_dir(fx.config.data_dir.join("tmp"))
                .unwrap()
                .count(),
            0
        );
        fx.put(&store, Role::Swarm, "second", Bytes::from(vec![0; 2_000]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn expired_swarm_objects_do_not_block_reads_writes_or_quota() {
        let mut fx = Fixture::new();
        fx.config.swarm_default_ttl = Duration::ZERO;
        fx.config.swarm_author_quota = 1;
        let store = fx.open().await;
        for key in ["key", "other", "key"] {
            fx.put(&store, Role::Swarm, key, Bytes::from_static(b"x"))
                .await
                .unwrap();
            assert!(matches!(
                fx.get(&store, Role::Swarm, key).await,
                Err(StoreError::NotFound)
            ));
        }
    }
}
