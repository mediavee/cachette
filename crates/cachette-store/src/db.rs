use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{io, mem};

use cachette_core::auth::{AuthorId, Role, TenantId, TrustTier};
use cachette_core::protocol::FlakeEvent;
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio::time::{self, MissedTickBehavior};
use tokio::{select, task};
use tracing::warn;

use crate::config::Durability;
use crate::error::StoreError;
use crate::store::{EntryMeta, PutRequest, epoch_secs, hit_time};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS entries (
  tenant TEXT NOT NULL, tier TEXT NOT NULL, protocol TEXT NOT NULL,
  key_hash TEXT NOT NULL, raw_key TEXT NOT NULL, author TEXT NOT NULL,
  size INTEGER NOT NULL, content_blake3 TEXT NOT NULL, meta_json TEXT NOT NULL,
  created_at INTEGER NOT NULL, expires_at INTEGER, last_hit INTEGER NOT NULL,
  version TEXT NOT NULL, PRIMARY KEY (tenant, tier, key_hash)
);
CREATE INDEX IF NOT EXISTS entries_lru ON entries (tenant, tier, last_hit);
CREATE INDEX IF NOT EXISTS entries_author ON entries (tenant, tier, author);
CREATE TABLE IF NOT EXISTS tier_bytes (
  tenant TEXT NOT NULL, tier TEXT NOT NULL, size INTEGER NOT NULL,
  PRIMARY KEY (tenant, tier)
);
CREATE TRIGGER IF NOT EXISTS account_insert AFTER INSERT ON entries BEGIN
  INSERT INTO tier_bytes (tenant, tier, size) VALUES (NEW.tenant, NEW.tier, NEW.size)
    ON CONFLICT (tenant, tier) DO UPDATE SET size = size + NEW.size;
END;
CREATE TRIGGER IF NOT EXISTS account_delete AFTER DELETE ON entries BEGIN
  UPDATE tier_bytes SET size = size - OLD.size WHERE tenant = OLD.tenant AND tier = OLD.tier;
END;
CREATE TRIGGER IF NOT EXISTS account_replace AFTER UPDATE OF size ON entries BEGIN
  UPDATE tier_bytes SET size = size - OLD.size + NEW.size
    WHERE tenant = OLD.tenant AND tier = OLD.tier;
END;";

const FLAKE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS flakes (
  tenant TEXT NOT NULL, tier TEXT NOT NULL, task_name TEXT NOT NULL, action_key TEXT NOT NULL,
  first_seen INTEGER NOT NULL, count INTEGER NOT NULL, last_detail TEXT NOT NULL,
  PRIMARY KEY (tenant, tier, task_name, action_key)
);";
const MAX_FLAKES_PER_TIER: i64 = 1_000;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct EntryId {
    pub(crate) tenant: String,
    pub(crate) tier: String,
    pub(crate) hash: String,
}

impl EntryId {
    pub(crate) fn new(tenant: &TenantId, tier: TrustTier, hash: String) -> Self {
        Self {
            tenant: tenant.to_string(),
            tier: tier.to_string(),
            hash,
        }
    }
}

#[derive(Debug)]
pub(crate) struct IndexedEntry {
    pub(crate) id: EntryId,
    pub(crate) version: String,
    pub(crate) size: u64,
    pub(crate) expires_at: Option<u64>,
    pub(crate) last_hit: i64,
}

fn entry(row: &Row<'_>) -> rusqlite::Result<IndexedEntry> {
    Ok(IndexedEntry {
        id: EntryId {
            tenant: row.get(0)?,
            tier: row.get(1)?,
            hash: row.get(2)?,
        },
        version: row.get(3)?,
        size: unsigned(row, 4)?,
        expires_at: row
            .get::<_, Option<i64>>(5)?
            .map(|value| unsigned_value(5, value))
            .transpose()?,
        last_hit: row.get(6)?,
    })
}

const FIND_SQL: &str = "SELECT tenant, tier, key_hash, version, size, expires_at, last_hit \
                        FROM entries WHERE tenant=?1 AND tier=?2 AND key_hash=?3";
const ALL_SQL: &str =
    "SELECT tenant, tier, key_hash, version, size, expires_at, last_hit FROM entries";
const CANDIDATES_SQL: &str = "SELECT tenant, tier, key_hash, version, size, expires_at, last_hit \
                              FROM entries WHERE tenant=?1 AND tier='swarm' AND author=?2 AND created_at<=?3";
const VICTIM_SQL: &str = "SELECT tenant, tier, key_hash, version, size, expires_at, last_hit \
                          FROM entries WHERE tenant=?1 AND tier=?2 \
                          AND (SELECT size FROM tier_bytes WHERE tenant=?1 AND tier=?2) > ?3 \
                          ORDER BY last_hit ASC, rowid ASC LIMIT 1";
const INSERT_SQL: &str = "INSERT INTO entries VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) \
                          ON CONFLICT (tenant, tier, key_hash) DO UPDATE SET \
                            author=excluded.author, size=excluded.size, content_blake3=excluded.content_blake3, \
                            meta_json=excluded.meta_json, created_at=excluded.created_at, \
                            expires_at=excluded.expires_at, last_hit=excluded.last_hit, version=excluded.version";
const DELETE_SQL: &str =
    "DELETE FROM entries WHERE tenant=?1 AND tier=?2 AND key_hash=?3 AND version=?4";
const TIER_BYTES_SQL: &str = "SELECT size FROM tier_bytes WHERE tenant=?1 AND tier=?2";
const QUOTA_USED_SQL: &str = "SELECT COALESCE(SUM(size), 0) FROM entries \
                              WHERE tenant=?1 AND tier='swarm' AND author=?2 AND expires_at>?3";
const CAN_EVICT_SQL: &str = "SELECT EXISTS(SELECT 1 FROM entries WHERE tenant=?1 AND tier=?2 AND key_hash=?3 AND version=?4 \
                             AND last_hit=?5 AND (SELECT size FROM tier_bytes WHERE tenant=?1 AND tier=?2) > ?6)";

type Author = (TenantId, AuthorId);

#[derive(Debug)]
pub(crate) struct Db {
    index: Mutex<Index>,
}

#[derive(Debug)]
struct Index {
    conn: Connection,
    reserved: HashMap<Author, u64>,
}

#[derive(Debug)]
pub(crate) struct Quota<'a> {
    db: &'a Db,
    author: Option<Author>,
    size: u64,
}

impl Quota<'_> {
    fn release(&mut self, index: &mut Index) {
        if let Some(author) = self.author.take()
            && let Some(reserved) = index.reserved.get_mut(&author)
        {
            *reserved -= self.size;
            if *reserved == 0 {
                index.reserved.remove(&author);
            }
        }
    }
}

impl Drop for Quota<'_> {
    fn drop(&mut self) {
        if self.author.is_some() {
            let mut index = self.db.index.lock().unwrap_or_else(PoisonError::into_inner);
            self.release(&mut index);
        }
    }
}

/// Aggregated reports of divergent outcomes for one task and action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FlakeRecord {
    /// Tier in which this event was reported.
    pub tier: TrustTier,
    /// Task that produced divergent results.
    pub task_name: String,
    /// BLAKE3 action key in lowercase hexadecimal.
    pub action_key: String,
    /// Earliest reported observation, in UNIX seconds.
    pub first_seen: u64,
    /// Number of reports aggregated for this action.
    pub count: u64,
    /// Most recently submitted event.
    pub last_detail: FlakeEvent,
}

impl Db {
    pub(crate) fn open(path: &Path, durability: Durability) -> Result<Self, StoreError> {
        let mut conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL; PRAGMA temp_store = MEMORY;",
        )?;
        let synchronous = match durability {
            Durability::Durable => "FULL",
            Durability::Fast => "NORMAL",
        };
        conn.pragma_update(None, "synchronous", synchronous)?;
        conn.execute_batch(SCHEMA)?;
        migrate_flakes(&mut conn)?;
        Ok(Self {
            index: Mutex::new(Index {
                conn,
                reserved: HashMap::new(),
            }),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Index>, StoreError> {
        self.index
            .lock()
            .map_err(|_| StoreError::Io(io::Error::other("index lock poisoned")))
    }

    pub(crate) fn all(&self) -> Result<Vec<IndexedEntry>, StoreError> {
        let index = self.lock()?;
        let mut stmt = index.conn.prepare_cached(ALL_SQL)?;
        Ok(stmt.query_map([], entry)?.collect::<Result<_, _>>()?)
    }

    pub(crate) fn find(&self, id: &EntryId) -> Result<Option<IndexedEntry>, StoreError> {
        let index = self.lock()?;
        let mut stmt = index.conn.prepare_cached(FIND_SQL)?;
        Ok(stmt
            .query_row(params![id.tenant, id.tier, id.hash], entry)
            .optional()?)
    }

    pub(crate) fn candidates(
        &self,
        tenant: &TenantId,
        author: &AuthorId,
        cutoff: u64,
    ) -> Result<Vec<IndexedEntry>, StoreError> {
        let index = self.lock()?;
        let mut stmt = index.conn.prepare_cached(CANDIDATES_SQL)?;
        Ok(stmt
            .query_map(
                params![tenant.as_str(), author.as_str(), integer(cutoff)?],
                entry,
            )?
            .collect::<Result<_, _>>()?)
    }

    pub(crate) fn reserve_quota(
        &self,
        req: &PutRequest<'_>,
        limit: u64,
    ) -> Result<Quota<'_>, StoreError> {
        let mut index = self.lock()?;
        let used: u64 = index.conn.prepare_cached(QUOTA_USED_SQL)?.query_row(
            params![
                req.tenant.as_str(),
                req.author.as_str(),
                integer(epoch_secs())?
            ],
            |row| unsigned(row, 0),
        )?;
        let author = (req.tenant.clone(), req.author.clone());
        let next = index
            .reserved
            .get(&author)
            .copied()
            .unwrap_or_default()
            .saturating_add(req.content_length);
        if used.saturating_add(next) > limit {
            return Err(StoreError::QuotaExceeded);
        }
        index.reserved.insert(author.clone(), next);
        Ok(Quota {
            db: self,
            author: Some(author),
            size: req.content_length,
        })
    }

    /// Inserts or replaces an entry and returns whether its tier now exceeds `tier_limit`.
    pub(crate) fn insert(
        &self,
        id: &EntryId,
        req: &PutRequest<'_>,
        meta: &EntryMeta,
        version: &str,
        quota: Option<&mut Quota<'_>>,
        tier_limit: u64,
    ) -> Result<bool, StoreError> {
        let json = serde_json::to_string(&meta.object)
            .map_err(|_| StoreError::InvalidInput("invalid metadata"))?;
        let mut index = self.lock()?;
        index.conn.prepare_cached(INSERT_SQL)?.execute(params![
            id.tenant,
            id.tier,
            req.protocol.as_str(),
            id.hash,
            req.key.as_str(),
            req.author.as_str(),
            integer(meta.size)?,
            meta.content_blake3.to_hex(),
            json,
            integer(meta.created_at)?,
            meta.expires_at.map(integer).transpose()?,
            integer(hit_time())?,
            version
        ])?;
        if let Some(quota) = quota {
            quota.release(&mut index);
        }
        let used: u64 = index
            .conn
            .prepare_cached(TIER_BYTES_SQL)?
            .query_row(params![id.tenant, id.tier], |row| unsigned(row, 0))
            .optional()?
            .unwrap_or_default();
        Ok(used > tier_limit)
    }

    pub(crate) fn delete(&self, candidate: &IndexedEntry) -> Result<bool, StoreError> {
        let EntryId { tenant, tier, hash } = &candidate.id;
        Ok(self
            .lock()?
            .conn
            .prepare_cached(DELETE_SQL)?
            .execute(params![tenant, tier, hash, candidate.version])?
            != 0)
    }

    pub(crate) fn victim(
        &self,
        tenant: &TenantId,
        tier: TrustTier,
        max: u64,
    ) -> Result<Option<IndexedEntry>, StoreError> {
        let index = self.lock()?;
        let mut stmt = index.conn.prepare_cached(VICTIM_SQL)?;
        Ok(stmt
            .query_row(
                params![tenant.as_str(), tier.as_str(), integer(max)?],
                entry,
            )
            .optional()?)
    }

    pub(crate) fn can_evict(&self, candidate: &IndexedEntry, max: u64) -> Result<bool, StoreError> {
        let EntryId { tenant, tier, hash } = &candidate.id;
        Ok(self.lock()?.conn.prepare_cached(CAN_EVICT_SQL)?.query_row(
            params![
                tenant,
                tier,
                hash,
                candidate.version,
                candidate.last_hit,
                integer(max)?
            ],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn tier_bytes(&self, tenant: &TenantId, tier: TrustTier) -> Result<u64, StoreError> {
        Ok(self
            .lock()?
            .conn
            .prepare_cached(TIER_BYTES_SQL)?
            .query_row(params![tenant.as_str(), tier.as_str()], |row| {
                unsigned(row, 0)
            })
            .optional()?
            .unwrap_or_default())
    }

    pub(crate) fn rebuild_totals(&self) -> Result<(), StoreError> {
        self.lock()?.conn.execute_batch(
            "BEGIN; DELETE FROM tier_bytes;
             INSERT INTO tier_bytes SELECT tenant, tier, SUM(size) FROM entries GROUP BY tenant, tier;
             COMMIT;",
        )?;
        Ok(())
    }

    pub(crate) fn record_flake(
        &self,
        tenant: &TenantId,
        tier: TrustTier,
        event: &FlakeEvent,
    ) -> Result<(), StoreError> {
        let detail =
            serde_json::to_string(event).map_err(|_| StoreError::InvalidInput("invalid flake"))?;
        let mut index = self.lock()?;
        let tx = index.conn.transaction()?;
        tx.execute(
            "INSERT INTO flakes VALUES (?1,?2,?3,?4,?5,1,?6)
             ON CONFLICT (tenant, tier, task_name, action_key) DO UPDATE SET
               first_seen=MIN(first_seen, excluded.first_seen), count=count+1, last_detail=excluded.last_detail",
            params![tenant.as_str(), tier.as_str(), event.task_name, event.action_key.to_hex(),
                integer(event.observed_at_epoch_s)?, detail],
        )?;
        tx.execute(
            "DELETE FROM flakes WHERE rowid IN (
               SELECT rowid FROM flakes WHERE tenant=?1 AND tier=?2
               ORDER BY first_seen DESC, rowid DESC LIMIT -1 OFFSET ?3
             )",
            params![tenant.as_str(), tier.as_str(), MAX_FLAKES_PER_TIER],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn flakes(
        &self,
        tenant: &TenantId,
        role: Role,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<FlakeRecord>, StoreError> {
        let index = self.lock()?;
        let mut stmt = index.conn.prepare(
            "SELECT tier, task_name, action_key, first_seen, count, last_detail FROM flakes
             WHERE tenant=?1 AND tier IN (?2, ?3)
             ORDER BY task_name, action_key, tier LIMIT ?4 OFFSET ?5",
        )?;
        let tiers = role.read_tiers();
        let rows = stmt.query_map(
            params![
                tenant.as_str(),
                tiers.first().map(|tier| tier.as_str()),
                tiers.get(1).map(|tier| tier.as_str()),
                limit,
                integer(offset)?,
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    unsigned(row, 3)?,
                    unsigned(row, 4)?,
                    row.get::<_, String>(5)?,
                ))
            },
        )?;
        rows.map(|row| {
            let (tier, task_name, action_key, first_seen, count, detail) = row?;
            let tier = match tier.as_str() {
                "blessed" => TrustTier::Blessed,
                "swarm" => TrustTier::Swarm,
                _ => return Err(StoreError::InvalidInput("invalid flake tier")),
            };
            let last_detail = serde_json::from_str(&detail)
                .map_err(|_| StoreError::InvalidInput("invalid stored flake"))?;
            Ok(FlakeRecord {
                tier,
                task_name,
                action_key,
                first_seen,
                count,
                last_detail,
            })
        })
        .collect()
    }

    fn flush_hits(&self, hits: Vec<Hit>) -> Result<(), StoreError> {
        let mut index = self.lock()?;
        let tx = index.conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached(
                "UPDATE entries SET last_hit=MAX(last_hit,?5) WHERE tenant=?1 AND tier=?2 AND key_hash=?3 AND version=?4",
            )?;
            for Hit { id, version, at } in hits {
                stmt.execute(params![id.tenant, id.tier, id.hash, version, integer(at)?])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}

fn migrate_flakes(conn: &mut Connection) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    tx.execute_batch(FLAKE_SCHEMA)?;
    let has_tier: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('flakes') WHERE name='tier')",
        [],
        |row| row.get(0),
    )?;
    if !has_tier {
        // Old reports did not record their origin tier and cannot be trusted as blessed.
        tx.execute_batch("ALTER TABLE flakes RENAME TO legacy_flakes;")?;
        tx.execute_batch(FLAKE_SCHEMA)?;
        tx.execute(
            "INSERT INTO flakes
             SELECT tenant, 'swarm', task_name, action_key, first_seen, count, last_detail
             FROM (
               SELECT *, ROW_NUMBER() OVER (PARTITION BY tenant ORDER BY first_seen DESC, rowid DESC) AS retention_rank
               FROM legacy_flakes
             ) WHERE retention_rank <= ?1",
            [MAX_FLAKES_PER_TIER],
        )?;
        tx.execute_batch("DROP TABLE legacy_flakes;")?;
    }
    tx.commit()?;
    Ok(())
}

const HIT_BATCH: usize = 256;

#[derive(Debug)]
pub(crate) struct Hit {
    id: EntryId,
    version: String,
    at: u64,
}

impl Hit {
    pub(crate) fn new(id: EntryId, version: String) -> Self {
        Self {
            id,
            version,
            at: hit_time(),
        }
    }
}

pub(crate) fn start_batcher(db: Arc<Db>) -> mpsc::Sender<Hit> {
    let (sender, mut receiver) = mpsc::channel(HIT_BATCH * 16);
    task::spawn(async move {
        let mut timer = time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut batch = Vec::with_capacity(HIT_BATCH);
        loop {
            let closed = select! {
                hit = receiver.recv() => match hit {
                    Some(hit) => { batch.push(hit); false },
                    None => true,
                },
                _ = timer.tick() => {
                    flush(&db, &mut batch).await;
                    false
                }
            };
            if batch.len() >= HIT_BATCH || closed {
                flush(&db, &mut batch).await;
            }
            if closed {
                break;
            }
        }
    });
    sender
}

async fn flush(db: &Arc<Db>, batch: &mut Vec<Hit>) {
    if !batch.is_empty() {
        let hits = mem::replace(batch, Vec::with_capacity(HIT_BATCH));
        let db = Arc::clone(db);
        match task::spawn_blocking(move || db.flush_hits(hits)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(%error, "failed to record cache hits"),
            Err(error) => warn!(%error, "cache hit batch task failed"),
        }
    }
}

fn integer(value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::InvalidInput("integer exceeds SQLite range"))
}

fn unsigned(row: &Row<'_>, column: usize) -> rusqlite::Result<u64> {
    unsigned_value(column, row.get(column)?)
}

fn unsigned_value(column: usize, value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

#[cfg(test)]
mod tests {
    use cachette_core::key::ContentHash;
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn sqlite_synchronous_matches_store_durability() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("index.sqlite");
        for (durability, expected) in [(Durability::Durable, 2), (Durability::Fast, 1)] {
            let db = Db::open(&path, durability).unwrap();
            let index = db.lock().unwrap();
            let synchronous: i64 = index
                .conn
                .pragma_query_value(None, "synchronous", |row| row.get(0))
                .unwrap();
            assert_eq!(synchronous, expected, "{durability:?}");
        }
    }

    #[test]
    fn flake_retention_evicts_the_oldest_only_in_the_writing_tier() {
        let dir = tempdir().unwrap();
        let db = Db::open(&dir.path().join("index.sqlite"), Durability::Fast).unwrap();
        let tenant = TenantId::new("tenant").unwrap();
        let mut event = FlakeEvent {
            task_name: "test".to_owned(),
            action_key: ContentHash::of(b"oldest"),
            host_id: "ci".to_owned(),
            observed_at_epoch_s: 0,
            first_exit_code: 0,
            second_exit_code: 1,
        };
        let oldest = event.action_key.to_hex();
        db.record_flake(&tenant, TrustTier::Blessed, &event)
            .unwrap();
        db.record_flake(&tenant, TrustTier::Swarm, &event).unwrap();
        for timestamp in 1..=MAX_FLAKES_PER_TIER {
            event.action_key = ContentHash::of(&timestamp.to_le_bytes());
            event.observed_at_epoch_s = u64::try_from(timestamp).unwrap();
            db.record_flake(&tenant, TrustTier::Swarm, &event).unwrap();
        }
        let visible = db.flakes(&tenant, Role::Read, 2_000, 0).unwrap();
        assert_eq!(
            visible.len(),
            usize::try_from(MAX_FLAKES_PER_TIER + 1).unwrap()
        );
        let oldest_rows: Vec<_> = visible
            .iter()
            .filter(|row| row.action_key == oldest)
            .collect();
        assert_eq!(oldest_rows.len(), 1);
        assert_eq!(oldest_rows[0].tier, TrustTier::Blessed);
    }

    #[test]
    fn legacy_flakes_migrate_to_swarm() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("index.sqlite");
        let tenant = TenantId::new("tenant").unwrap();
        let event = FlakeEvent {
            task_name: "test".to_owned(),
            action_key: ContentHash::of(b"action"),
            host_id: "legacy".to_owned(),
            observed_at_epoch_s: 1,
            first_exit_code: 0,
            second_exit_code: 1,
        };
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE flakes (
                tenant TEXT NOT NULL, task_name TEXT NOT NULL, action_key TEXT NOT NULL,
                first_seen INTEGER NOT NULL, count INTEGER NOT NULL, last_detail TEXT NOT NULL,
                PRIMARY KEY (tenant, task_name, action_key)
            );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO flakes VALUES (?1, ?2, ?3, 1, 1, ?4)",
            params![
                tenant.as_str(),
                event.task_name,
                event.action_key.to_hex(),
                serde_json::to_string(&event).unwrap()
            ],
        )
        .unwrap();
        drop(conn);

        let db = Db::open(&path, Durability::Fast).unwrap();
        assert_eq!(db.flakes(&tenant, Role::Blessed, 100, 0).unwrap(), []);
        let rows = db.flakes(&tenant, Role::Swarm, 100, 0).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tier, TrustTier::Swarm);
        assert_eq!(rows[0].last_detail, event);
    }
}
