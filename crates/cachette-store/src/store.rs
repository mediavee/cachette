use std::array;
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use blake3::Hasher;
use bytes::Bytes;
use cachette_core::auth::{AuthorId, Role, TenantId, TrustTier};
use cachette_core::key::{CacheKey, CacheProtocol, ContentHash};
use cachette_core::protocol::{AdminPurgeResponse, FlakeEvent};
use futures_util::{Stream, StreamExt};
use ring::digest::{Context, SHA256};
use rustix::fs::{FlockOperation, flock, statvfs};
use serde::{Deserialize, Serialize};
use tempfile::{Builder, TempPath};
use tokio::fs::File as AsyncFile;
use tokio::io::{AsyncReadExt, AsyncWriteExt, Take};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task;
use tokio_util::io::ReaderStream;
use tracing::warn;
use uuid::Uuid;

use crate::config::{Durability, StoreConfig};
use crate::db::{Db, EntryId, FlakeRecord, Hit, IndexedEntry, start_batcher};
use crate::error::StoreError;

/// Buffer size for streamed objects.
pub const READ_CHUNK: usize = 64 * 1024;
const SMALL_OBJECT: u64 = 256 * 1024;
const MAX_FOOTER: usize = 16 * 1024;
const TRAILER_LEN: u64 = 4;
const STRIPES: usize = 256;
const SQLITE_MAX: u64 = i64::MAX.unsigned_abs();

/// Protocol-specific headers stored with a blob.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMeta {
    /// Turborepo artifact signature tag, preserved as sent.
    pub artifact_tag: Option<String>,
    /// Duration reported by Turborepo, in milliseconds.
    pub artifact_duration_ms: Option<u64>,
}

/// Metadata for the exact object opened for a read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryMeta {
    /// Payload length in bytes.
    pub size: u64,
    /// BLAKE3 of the payload bytes.
    pub content_blake3: ContentHash,
    /// UNIX timestamp, in seconds, when the entry was created.
    pub created_at: u64,
    /// Expiration timestamp for a swarm entry.
    pub expires_at: Option<u64>,
    /// Headers carried by the object.
    pub object: ObjectMeta,
}

#[derive(Debug, Serialize, Deserialize)]
struct Footer {
    version: Uuid,
    meta: EntryMeta,
}

/// Blob opened for reading. A large object retains one I/O permit until dropped.
#[derive(Debug)]
#[non_exhaustive]
pub enum GetStream {
    /// Small payload read into a single buffer.
    Bytes(Bytes),
    /// Large payload streamed in chunks, holding one I/O permit.
    Stream(ReaderStream<Take<AsyncFile>>, OwnedSemaphorePermit),
}

/// Authenticated, length-delimited upload parameters.
#[derive(Debug, Clone, Copy)]
pub struct PutRequest<'a> {
    /// Tenant assigned by authentication.
    pub tenant: &'a TenantId,
    /// Role that determines the destination tier.
    pub role: Role,
    /// Author recorded for quota and purge.
    pub author: &'a AuthorId,
    /// Protocol namespace of the key.
    pub protocol: CacheProtocol,
    /// Validated client cache key.
    pub key: &'a CacheKey,
    /// Exact number of payload bytes expected from the stream.
    pub content_length: u64,
}

/// Metadata and destination tier of a stored object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutResult {
    /// Metadata of the published object.
    pub meta: EntryMeta,
    /// Tier that received the object.
    pub tier: TrustTier,
}

#[derive(Debug)]
struct Inner {
    config: StoreConfig,
    db: Arc<Db>,
    hits: mpsc::Sender<Hit>,
    stripes: [Mutex<()>; STRIPES],
    io: Arc<Semaphore>,
    inflight_bytes: AtomicU64,
    blessed_evictions: AtomicU64,
    swarm_evictions: AtomicU64,
    _directory_guard: File,
}

/// Shared handle to a single store. Only one store may open a data directory at a time.
#[derive(Debug, Clone)]
pub struct CacheStore(Arc<Inner>);

impl CacheStore {
    /// Opens and reconciles a store, rebuilding its SQLite disk accounting.
    pub async fn open(config: StoreConfig) -> Result<Self, StoreError> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&config.io_concurrency)
            || [
                config.max_object_size,
                config.blessed_max_size,
                config.swarm_max_size,
                config.swarm_author_quota,
                config.swarm_default_ttl.as_secs(),
            ]
            .into_iter()
            .any(|value| value > SQLITE_MAX / 2)
        {
            return Err(StoreError::InvalidInput("invalid storage limit"));
        }
        let dir = config.data_dir.clone();
        let durability = config.durability;
        let (db, guard) = task::spawn_blocking(move || {
            fs::create_dir_all(&dir)?;
            let guard = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(dir.join("store.lock"))?;
            flock(&guard, FlockOperation::NonBlockingLockExclusive)?;
            let db = Db::open(&dir.join("index.sqlite"), durability)?;
            reconcile(&dir, &db)?;
            Ok::<_, StoreError>((Arc::new(db), guard))
        })
        .await??;
        Ok(Self(Arc::new(Inner {
            hits: start_batcher(Arc::clone(&db)),
            db,
            stripes: array::from_fn(|_| Mutex::new(())),
            io: Arc::new(Semaphore::new(config.io_concurrency)),
            inflight_bytes: AtomicU64::new(0),
            blessed_evictions: AtomicU64::new(0),
            swarm_evictions: AtomicU64::new(0),
            _directory_guard: guard,
            config,
        })))
    }

    /// The configured limits in effect.
    pub fn config(&self) -> &StoreConfig {
        &self.0.config
    }

    /// Opens a visible, unexpired object and queues a best-effort recency update.
    pub async fn open_get(
        &self,
        tenant: &TenantId,
        role: Role,
        protocol: CacheProtocol,
        key: &CacheKey,
    ) -> Result<(GetStream, EntryMeta, TrustTier), StoreError> {
        let permit = self.permit().await?;
        let (file, footer, tier, bytes) = self
            .read_object(tenant, role, protocol, key, ReadMode::Body)
            .await?;
        let stream = match bytes {
            Some(data) => GetStream::Bytes(data),
            None => GetStream::Stream(
                ReaderStream::with_capacity(
                    AsyncFile::from_std(file).take(footer.meta.size),
                    READ_CHUNK,
                ),
                permit,
            ),
        };
        Ok((stream, footer.meta, tier))
    }

    /// Reads headers without reading the payload, in the same tier order as a GET.
    pub async fn head(
        &self,
        tenant: &TenantId,
        role: Role,
        protocol: CacheProtocol,
        key: &CacheKey,
    ) -> Result<(EntryMeta, TrustTier), StoreError> {
        let _permit = self.permit().await?;
        let (_, footer, tier, _) = self
            .read_object(tenant, role, protocol, key, ReadMode::Metadata)
            .await?;
        Ok((footer.meta, tier))
    }

    async fn read_object(
        &self,
        tenant: &TenantId,
        role: Role,
        protocol: CacheProtocol,
        key: &CacheKey,
        mode: ReadMode,
    ) -> Result<(File, Footer, TrustTier, Option<Bytes>), StoreError> {
        let hash = key.storage_hash(protocol).to_hex();
        let store = self.clone();
        let tenant = tenant.clone();
        task::spawn_blocking(move || {
            for &tier in role.read_tiers() {
                let path = entry_path_parts(
                    &store.0.config.data_dir,
                    tenant.as_str(),
                    tier.as_str(),
                    &hash,
                );
                let file = match File::open(&path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                let (footer, data) = read_footer(&file, mode)?;
                if expired(footer.meta.expires_at) {
                    continue;
                }
                let id = EntryId::new(&tenant, tier, hash);
                let _ = store
                    .0
                    .hits
                    .try_send(Hit::new(id, footer.version.to_string()));
                return Ok((file, footer, tier, data));
            }
            Err(StoreError::NotFound)
        })
        .await?
    }

    /// Streams an exact-length body, publishing it atomically in the role's write tier.
    pub async fn put_stream<S, E>(
        &self,
        req: PutRequest<'_>,
        object: ObjectMeta,
        body: S,
    ) -> Result<PutResult, StoreError>
    where
        S: Stream<Item = Result<Bytes, E>> + Send,
        E: Into<StoreError>,
    {
        let tier = req.role.write_tier().ok_or(StoreError::Forbidden)?;
        let limit = self.tier_limit(tier);
        if req.content_length > self.0.config.max_object_size || req.content_length > limit {
            return Err(StoreError::TooLarge);
        }
        let permit = self.permit().await?;
        let version = Uuid::now_v7();
        let mut footer = Footer {
            version,
            meta: EntryMeta {
                size: req.content_length,
                content_blake3: ContentHash::from_bytes([0; 32]),
                created_at: epoch_secs(),
                expires_at: (tier == TrustTier::Swarm).then(|| {
                    epoch_secs().saturating_add(self.0.config.swarm_default_ttl.as_secs())
                }),
                object,
            },
        };
        let expected = if req.protocol == CacheProtocol::BazelCas {
            Some(
                ContentHash::from_hex(req.key.as_str())
                    .map_err(|_| StoreError::InvalidInput("invalid SHA-256 digest"))?,
            )
        } else {
            None
        };
        let overhead = u64::from(footer_json(&footer)?.1) + TRAILER_LEN;
        let size = req.content_length.saturating_add(overhead);
        let reservation = Reservation::new(&self.0, size)?;
        let tenant = req.tenant.clone();
        let author = req.author.clone();
        let key = req.key.clone();
        let protocol = req.protocol;
        let role = req.role;
        let hash = key.storage_hash(protocol);
        let store = self.clone();

        if req.content_length <= SMALL_OBJECT {
            let payload = collect_small_body(body, &mut footer, expected).await?;
            let (encoded_footer, footer_len) = footer_json(&footer)?;
            // Once publication starts, it must finish even if the request times out.
            return task::spawn(async move {
                let lock = store.0.stripes[usize::from(hash.as_bytes()[0])]
                    .lock()
                    .await;
                let writer = store.clone();
                let id = EntryId::new(&tenant, tier, hash.to_hex());
                let owner = tenant.clone();
                let publish = task::spawn_blocking(move || {
                    let dir = &writer.0.config.data_dir;
                    let total_inflight = writer.0.inflight_bytes.load(Ordering::Acquire);
                    let stats = statvfs(dir)?;
                    if stats.f_bavail.saturating_mul(stats.f_frsize)
                        < writer.0.config.min_free_disk.saturating_add(total_inflight)
                    {
                        return Err(StoreError::DiskFull);
                    }
                    let (mut file, tmp) = Builder::new()
                        .prefix(&version.to_string())
                        .rand_bytes(0)
                        .tempfile_in(dir.join("tmp"))?
                        .into_parts();
                    file.write_all(&payload)?;
                    file.write_all(&encoded_footer)?;
                    file.write_all(&footer_len.to_le_bytes())?;
                    if writer.0.config.durability == Durability::Durable {
                        file.sync_all()?;
                    }
                    drop(file);
                    let req = PutRequest {
                        tenant: &tenant,
                        role,
                        author: &author,
                        protocol,
                        key: &key,
                        content_length: footer.meta.size,
                    };
                    writer.publish(req, &id, tier, &tmp, footer, limit)
                })
                .await;
                drop(lock);
                drop(reservation);
                let (meta, over_limit) = publish??;
                if over_limit {
                    store.evict_over_limit(&owner, tier, limit).await?;
                }
                drop(permit);
                Ok(PutResult { meta, tier })
            })
            .await?;
        }

        let dir = self.0.config.data_dir.clone();
        let total_inflight = self.0.inflight_bytes.load(Ordering::Acquire);
        let min_free = self.0.config.min_free_disk;
        let (file, tmp) = task::spawn_blocking(move || {
            let stats = statvfs(&dir)?;
            if stats.f_bavail.saturating_mul(stats.f_frsize)
                < min_free.saturating_add(total_inflight)
            {
                return Err(StoreError::DiskFull);
            }
            Ok(Builder::new()
                .prefix(&version.to_string())
                .rand_bytes(0)
                .tempfile_in(dir.join("tmp"))?
                .into_parts())
        })
        .await??;
        self.write_body(AsyncFile::from_std(file), &mut footer, expected, body)
            .await?;

        // Once publication starts, it must finish even if the request times out.
        task::spawn(async move {
            let lock = store.0.stripes[usize::from(hash.as_bytes()[0])]
                .lock()
                .await;
            let writer = store.clone();
            let id = EntryId::new(&tenant, tier, hash.to_hex());
            let owner = tenant.clone();
            let publish = task::spawn_blocking(move || {
                let req = PutRequest {
                    tenant: &tenant,
                    role,
                    author: &author,
                    protocol,
                    key: &key,
                    content_length: footer.meta.size,
                };
                writer.publish(req, &id, tier, &tmp, footer, limit)
            })
            .await;
            drop(lock);
            drop(reservation);
            let (meta, over_limit) = publish??;
            if over_limit {
                store.evict_over_limit(&owner, tier, limit).await?;
            }
            drop(permit);
            Ok(PutResult { meta, tier })
        })
        .await?
    }

    async fn write_body<S, E>(
        &self,
        file: AsyncFile,
        footer: &mut Footer,
        expected_sha256: Option<ContentHash>,
        body: S,
    ) -> Result<(), StoreError>
    where
        S: Stream<Item = Result<Bytes, E>>,
        E: Into<StoreError>,
    {
        let mut file = file;
        file.set_max_buf_size(READ_CHUNK);
        let mut hasher = Hasher::new();
        let mut sha256 = expected_sha256.map(|_| Context::new(&SHA256));
        let mut remaining = footer.meta.size;
        let mut body = pin!(body);
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(Into::into)?;
            let size = u64::try_from(chunk.len()).map_err(|_| StoreError::TooLarge)?;
            remaining = remaining.checked_sub(size).ok_or(StoreError::TooLarge)?;
            for slice in chunk.chunks(READ_CHUNK) {
                hasher.update(slice);
                if let Some(sha256) = &mut sha256 {
                    sha256.update(slice);
                }
                file.write_all(slice).await?;
            }
        }
        if remaining != 0 {
            return Err(StoreError::InvalidInput("body shorter than Content-Length"));
        }
        if let Some((context, expected)) = sha256.zip(expected_sha256)
            && context.finish().as_ref() != expected.as_bytes()
        {
            return Err(StoreError::InvalidInput(
                "Bazel CAS body does not match its SHA-256 digest",
            ));
        }
        footer.meta.content_blake3 = ContentHash::from_bytes(*hasher.finalize().as_bytes());
        let (encoded, len) = footer_json(footer)?;
        file.write_all(&encoded).await?;
        file.write_all(&len.to_le_bytes()).await?;
        file.flush().await?;
        if self.0.config.durability == Durability::Durable {
            file.sync_all().await?;
        }
        Ok(())
    }

    fn publish(
        &self,
        req: PutRequest<'_>,
        id: &EntryId,
        tier: TrustTier,
        tmp: &TempPath,
        footer: Footer,
        tier_limit: u64,
    ) -> Result<(EntryMeta, bool), StoreError> {
        let dir = &self.0.config.data_dir;
        let path = entry_path(dir, id);
        let previous = self.0.db.find(id)?;
        let mut quota = if tier == TrustTier::Swarm {
            let blessed = EntryId {
                tier: TrustTier::Blessed.to_string(),
                ..id.clone()
            };
            if entry_path(dir, &blessed).try_exists()? {
                return Err(StoreError::AlreadyExists);
            }
            if let Some(entry) = &previous {
                if !expired(entry.expires_at) {
                    return Err(StoreError::AlreadyExists);
                }
                self.delete(entry)?;
            }
            Some(
                self.0
                    .db
                    .reserve_quota(&req, self.0.config.swarm_author_quota)?,
            )
        } else {
            None
        };
        let parent = path
            .parent()
            .ok_or(StoreError::InvalidInput("missing blob directory"))?;
        fs::create_dir_all(parent)?;
        if tier == TrustTier::Swarm {
            fs::hard_link(tmp, &path).map_err(|error| {
                if error.kind() == ErrorKind::AlreadyExists {
                    StoreError::AlreadyExists
                } else {
                    error.into()
                }
            })?;
        } else {
            fs::rename(tmp, &path)?;
        }

        let mut finish = || {
            if self.0.config.durability == Durability::Durable {
                for ancestor in parent.ancestors().take_while(|ancestor| *ancestor != dir) {
                    File::open(ancestor)?.sync_all()?;
                }
                File::open(dir)?.sync_all()?;
            }
            self.0.db.insert(
                id,
                &req,
                &footer.meta,
                &footer.version.to_string(),
                quota.as_mut(),
                tier_limit,
            )
        };
        let over_limit = match finish() {
            Ok(over_limit) => over_limit,
            Err(error) => {
                if let Err(cleanup) = unlink(&path) {
                    warn!(%cleanup, "failed to roll back object publication");
                }
                if let Some(previous) = &previous
                    && let Err(cleanup) = self.0.db.delete(previous)
                {
                    warn!(%cleanup, "failed to remove stale index entry");
                }
                return Err(error);
            }
        };
        Ok((footer.meta, over_limit))
    }

    async fn evict_over_limit(
        &self,
        tenant: &TenantId,
        tier: TrustTier,
        max: u64,
    ) -> Result<(), StoreError> {
        loop {
            let db = Arc::clone(&self.0.db);
            let owner = tenant.clone();
            let Some(victim) = task::spawn_blocking(move || db.victim(&owner, tier, max)).await??
            else {
                return Ok(());
            };
            let stripe = stripe(&victim.id)?;
            let _guard = self.0.stripes[stripe].lock().await;
            let store = self.clone();
            task::spawn_blocking(move || {
                if store.0.db.can_evict(&victim, max)? && store.unlink_indexed(&victim)? {
                    store.eviction_counter(tier).fetch_add(1, Ordering::Relaxed);
                }
                Ok::<_, StoreError>(())
            })
            .await??;
        }
    }

    /// Removes all swarm entries by an author in a tenant.
    pub async fn purge_author(
        &self,
        tenant: &TenantId,
        author: &AuthorId,
    ) -> Result<AdminPurgeResponse, StoreError> {
        self.purge_author_older_than(tenant, author, Duration::ZERO)
            .await
    }

    /// Removes swarm entries at least this old, leaving replacements published after selection.
    pub async fn purge_author_older_than(
        &self,
        tenant: &TenantId,
        author: &AuthorId,
        age: Duration,
    ) -> Result<AdminPurgeResponse, StoreError> {
        let db = Arc::clone(&self.0.db);
        let tenant = tenant.clone();
        let author = author.clone();
        let cutoff = epoch_secs().saturating_sub(age.as_secs());
        let entries =
            task::spawn_blocking(move || db.candidates(&tenant, &author, cutoff)).await??;
        let mut result = AdminPurgeResponse {
            removed_entries: 0,
            freed_bytes: 0,
        };
        let _permit = self.permit().await?;
        for entry in entries {
            let stripe = stripe(&entry.id)?;
            let store = self.clone();
            let size = entry.size;
            // Keep the stripe guard with the deletion if the caller drops the request.
            let removed = task::spawn(async move {
                let _guard = store.0.stripes[stripe].lock().await;
                let worker = store.clone();
                task::spawn_blocking(move || worker.delete(&entry)).await?
            })
            .await??;
            if removed {
                result.removed_entries += 1;
                result.freed_bytes += size;
            }
        }
        Ok(result)
    }

    fn delete(&self, entry: &IndexedEntry) -> Result<bool, StoreError> {
        if self
            .0
            .db
            .find(&entry.id)?
            .is_some_and(|current| current.version == entry.version)
        {
            self.unlink_indexed(entry)
        } else {
            Ok(false)
        }
    }

    fn unlink_indexed(&self, entry: &IndexedEntry) -> Result<bool, StoreError> {
        unlink(&entry_path(&self.0.config.data_dir, &entry.id))?;
        self.0.db.delete(entry)
    }

    /// Removes an unchanged swarm verdict whose referenced output is gone or no longer matches.
    pub async fn remove_orphaned_verdict(
        &self,
        tenant: &TenantId,
        verdict_key: &CacheKey,
        verdict_hash: ContentHash,
        outputs_key: &CacheKey,
        outputs_hash: ContentHash,
    ) -> Result<(), StoreError> {
        let swarm_entry = |key: &CacheKey| {
            EntryId::new(
                tenant,
                TrustTier::Swarm,
                key.storage_hash(CacheProtocol::Action).to_hex(),
            )
        };
        let verdict = swarm_entry(verdict_key);
        let outputs = swarm_entry(outputs_key);
        let [first, second] = {
            let mut stripes = [stripe(&verdict)?, stripe(&outputs)?];
            stripes.sort_unstable();
            stripes
        };
        let permit = self.permit().await?;
        let store = self.clone();
        task::spawn(async move {
            let _permit = permit;
            let _first = store.0.stripes[first].lock().await;
            let _second = if first == second {
                None
            } else {
                Some(store.0.stripes[second].lock().await)
            };
            let worker = store.clone();
            task::spawn_blocking(move || {
                let Some(entry) = worker.0.db.find(&verdict)? else {
                    return Ok(());
                };
                let dir = &worker.0.config.data_dir;
                let Some(current) = file_footer(&entry_path(dir, &verdict))? else {
                    return Ok(());
                };
                if current.version.to_string() == entry.version
                    && current.meta.content_blake3 == verdict_hash
                    && file_footer(&entry_path(dir, &outputs))?.is_none_or(|output| {
                        expired(output.meta.expires_at)
                            || output.meta.content_blake3 != outputs_hash
                    })
                {
                    worker.unlink_indexed(&entry)?;
                }
                Ok(())
            })
            .await?
        })
        .await?
    }

    /// Bytes accounted for in a tenant's tier.
    pub async fn tier_bytes(&self, tenant: &TenantId, tier: TrustTier) -> Result<u64, StoreError> {
        let db = Arc::clone(&self.0.db);
        let tenant = tenant.clone();
        task::spawn_blocking(move || db.tier_bytes(&tenant, tier)).await?
    }

    /// Number of entries evicted in a tier since this store opened.
    pub fn eviction_count(&self, tier: TrustTier) -> u64 {
        self.eviction_counter(tier).load(Ordering::Relaxed)
    }

    fn eviction_counter(&self, tier: TrustTier) -> &AtomicU64 {
        if tier == TrustTier::Blessed {
            &self.0.blessed_evictions
        } else {
            &self.0.swarm_evictions
        }
    }

    /// Records a divergent verdict in the role's write tier.
    pub async fn record_flake(
        &self,
        tenant: &TenantId,
        role: Role,
        event: FlakeEvent,
    ) -> Result<(), StoreError> {
        let tier = role.write_tier().ok_or(StoreError::Forbidden)?;
        let db = Arc::clone(&self.0.db);
        let tenant = tenant.clone();
        task::spawn_blocking(move || db.record_flake(&tenant, tier, &event)).await?
    }

    /// Lists a page of flakes visible to the role.
    pub async fn flakes(
        &self,
        tenant: &TenantId,
        role: Role,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<FlakeRecord>, StoreError> {
        let db = Arc::clone(&self.0.db);
        let tenant = tenant.clone();
        task::spawn_blocking(move || db.flakes(&tenant, role, limit.min(500), offset)).await?
    }

    async fn permit(&self) -> Result<OwnedSemaphorePermit, StoreError> {
        Arc::clone(&self.0.io)
            .acquire_owned()
            .await
            .map_err(|_| StoreError::InvalidInput("store is closed"))
    }

    fn tier_limit(&self, tier: TrustTier) -> u64 {
        if tier == TrustTier::Blessed {
            self.0.config.blessed_max_size
        } else {
            self.0.config.swarm_max_size
        }
    }
}

struct Reservation {
    inner: Arc<Inner>,
    size: u64,
}

impl Reservation {
    fn new(inner: &Arc<Inner>, size: u64) -> Result<Self, StoreError> {
        let mut current = inner.inflight_bytes.load(Ordering::Acquire);
        loop {
            let next = current
                .checked_add(size)
                .filter(|next| *next <= inner.config.max_inflight_bytes)
                .ok_or(StoreError::DiskFull)?;
            match inner.inflight_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(Self {
                        inner: Arc::clone(inner),
                        size,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.inner
            .inflight_bytes
            .fetch_sub(self.size, Ordering::AcqRel);
    }
}

#[derive(Clone, Copy)]
enum ReadMode {
    Metadata,
    Body,
}

fn footer_json(footer: &Footer) -> Result<(Vec<u8>, u32), StoreError> {
    let json =
        serde_json::to_vec(footer).map_err(|_| StoreError::InvalidInput("invalid metadata"))?;
    let len =
        u32::try_from(json.len()).map_err(|_| StoreError::InvalidInput("metadata too large"))?;
    if json.len() > MAX_FOOTER {
        return Err(StoreError::InvalidInput("metadata too large"));
    }
    Ok((json, len))
}

// Keeping the metadata on the opened inode pairs it with the correct bytes across rename and unlink.
fn read_footer(file: &File, mode: ReadMode) -> Result<(Footer, Option<Bytes>), StoreError> {
    let len = file.metadata()?.len();
    let corrupted = || io::Error::new(ErrorKind::InvalidData, "invalid cache object footer");
    let trailer_offset = len.checked_sub(TRAILER_LEN).ok_or_else(corrupted)?;
    let mut small = (matches!(mode, ReadMode::Body) && len <= SMALL_OBJECT)
        .then(|| usize::try_from(len).map(|size| vec![0; size]))
        .transpose()
        .map_err(io::Error::other)?;
    let mut trailer = [0; 4];
    if let Some(bytes) = &mut small {
        file.read_exact_at(bytes, 0)?;
        trailer.copy_from_slice(bytes.last_chunk::<4>().ok_or_else(corrupted)?);
    } else {
        file.read_exact_at(&mut trailer, trailer_offset)?;
    }
    let footer_len = u32::from_le_bytes(trailer);
    let footer_size = usize::try_from(footer_len).map_err(io::Error::other)?;
    let start = trailer_offset
        .checked_sub(u64::from(footer_len))
        .ok_or_else(corrupted)?;
    if footer_size > MAX_FOOTER {
        return Err(corrupted().into());
    }
    let mut raw = Vec::new();
    let json = if let Some(bytes) = &small {
        &bytes[bytes.len() - 4 - footer_size..bytes.len() - 4]
    } else {
        raw.resize(footer_size, 0);
        file.read_exact_at(&mut raw, start)?;
        &raw
    };
    let footer: Footer = serde_json::from_slice(json).map_err(|_| corrupted())?;
    if footer.meta.size != start {
        return Err(corrupted().into());
    }
    if matches!(mode, ReadMode::Body) && start <= SMALL_OBJECT {
        let payload_size = usize::try_from(start).map_err(io::Error::other)?;
        let bytes = if let Some(mut bytes) = small {
            bytes.truncate(payload_size);
            bytes
        } else {
            let mut bytes = vec![0; payload_size];
            file.read_exact_at(&mut bytes, 0)?;
            bytes
        };
        Ok((footer, Some(Bytes::from(bytes))))
    } else {
        Ok((footer, None))
    }
}

pub(crate) fn epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) fn hit_time() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros(),
    )
    .unwrap_or(SQLITE_MAX)
    .min(SQLITE_MAX)
}

fn expired(expires_at: Option<u64>) -> bool {
    expires_at.is_some_and(|until| until <= epoch_secs())
}

async fn collect_small_body<S, E>(
    body: S,
    footer: &mut Footer,
    expected_sha256: Option<ContentHash>,
) -> Result<Vec<u8>, StoreError>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: Into<StoreError>,
{
    let capacity = usize::try_from(footer.meta.size).map_err(|_| StoreError::TooLarge)?;
    let mut payload = Vec::with_capacity(capacity);
    let mut hasher = Hasher::new();
    let mut sha256 = expected_sha256.map(|_| Context::new(&SHA256));
    let mut remaining = footer.meta.size;
    let mut body = pin!(body);
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(Into::into)?;
        let size = u64::try_from(chunk.len()).map_err(|_| StoreError::TooLarge)?;
        remaining = remaining.checked_sub(size).ok_or(StoreError::TooLarge)?;
        hasher.update(&chunk);
        if let Some(sha256) = &mut sha256 {
            sha256.update(&chunk);
        }
        payload.extend_from_slice(&chunk);
    }
    if remaining != 0 {
        return Err(StoreError::InvalidInput("body shorter than Content-Length"));
    }
    if let Some((context, expected)) = sha256.zip(expected_sha256)
        && context.finish().as_ref() != expected.as_bytes()
    {
        return Err(StoreError::InvalidInput(
            "Bazel CAS body does not match its SHA-256 digest",
        ));
    }
    footer.meta.content_blake3 = ContentHash::from_bytes(*hasher.finalize().as_bytes());
    Ok(payload)
}

fn entry_path(dir: &Path, id: &EntryId) -> PathBuf {
    entry_path_parts(dir, &id.tenant, &id.tier, &id.hash)
}

fn entry_path_parts(dir: &Path, tenant: &str, tier: &str, hash: &str) -> PathBuf {
    dir.join("tenants")
        .join(tenant)
        .join(tier)
        .join(hash.get(..2).unwrap_or_default())
        .join(hash)
}

fn stripe(id: &EntryId) -> Result<usize, StoreError> {
    ContentHash::from_hex(&id.hash)
        .map(|hash| usize::from(hash.as_bytes()[0]))
        .map_err(|_| StoreError::InvalidInput("invalid stored hash"))
}

fn file_footer(path: &Path) -> Result<Option<Footer>, StoreError> {
    match File::open(path) {
        Ok(file) => read_footer(&file, ReadMode::Metadata).map(|(footer, _)| Some(footer)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn unlink(path: &Path) -> Result<(), StoreError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn reconcile(dir: &Path, db: &Db) -> Result<(), StoreError> {
    let tmp = dir.join("tmp");
    if tmp.try_exists()? {
        fs::remove_dir_all(&tmp)?;
    }
    fs::create_dir(&tmp)?;
    let tenants = dir.join("tenants");
    fs::create_dir_all(&tenants)?;
    let mut keep = HashSet::new();
    for row in db.all()? {
        let valid = TenantId::new(row.id.tenant.as_str()).is_ok()
            && matches!(row.id.tier.as_str(), "blessed" | "swarm")
            && stripe(&row.id).is_ok();
        if valid {
            let path = entry_path(dir, &row.id);
            let matches_index = match File::open(&path) {
                Ok(file) => match read_footer(&file, ReadMode::Metadata) {
                    Ok((footer, _)) => {
                        footer.version.to_string() == row.version && footer.meta.size == row.size
                    }
                    Err(StoreError::Io(error))
                        if matches!(
                            error.kind(),
                            ErrorKind::InvalidData | ErrorKind::UnexpectedEof
                        ) =>
                    {
                        false
                    }
                    Err(error) => return Err(error),
                },
                Err(error) if error.kind() == ErrorKind::NotFound => false,
                Err(error) => return Err(error.into()),
            };
            if matches_index && !expired(row.expires_at) {
                keep.insert(path);
                continue;
            }
        }
        db.delete(&row)?;
    }
    remove_orphans(&tenants, &keep)?;
    db.rebuild_totals()
}

fn remove_orphans(dir: &Path, keep: &HashSet<PathBuf>) -> Result<(), StoreError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            remove_orphans(&path, keep)?;
        } else if !keep.contains(&path) {
            unlink(&path)?;
        }
    }
    Ok(())
}
