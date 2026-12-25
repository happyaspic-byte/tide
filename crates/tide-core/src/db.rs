//! SQLite index (WAL): folders, file index, journal, versions, trash, invites,
//! peers/ACL, events, write-requests, manifests, partial downloads.
//!
//! The connection is not `Sync`; the node wraps `Db` in a mutex. All calls are
//! short and synchronous.

use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use crate::crypto::FolderKey;
use crate::error::{Result, TideError};
use crate::now_ms;

pub const SCHEMA: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS folders (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  path TEXT NOT NULL,
  folder_key BLOB NOT NULL,
  read_only INTEGER NOT NULL DEFAULT 0,
  role TEXT NOT NULL DEFAULT 'owner',
  selected_subpaths TEXT NOT NULL DEFAULT '[]',
  excludes TEXT NOT NULL DEFAULT '[]',
  created_at INTEGER NOT NULL,
  chunk_size INTEGER NOT NULL DEFAULT 262144
);

CREATE TABLE IF NOT EXISTS files (
  folder_id TEXT NOT NULL,
  path TEXT NOT NULL,
  file_hash TEXT NOT NULL,
  size INTEGER NOT NULL,
  mtime_ms INTEGER NOT NULL,
  version INTEGER NOT NULL,
  device_id TEXT NOT NULL,
  deleted INTEGER NOT NULL DEFAULT 0,
  synced_hash TEXT,
  ancestry TEXT,
  PRIMARY KEY (folder_id, path)
);

-- One monotonic revision per current path, including tombstones. Keep local
-- filesystem stamps out of Entry so v1 peers never see host-specific data.
CREATE TABLE IF NOT EXISTS file_state (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  folder_id TEXT NOT NULL,
  path TEXT NOT NULL,
  stamp TEXT,
  UNIQUE(folder_id, path)
);
CREATE INDEX IF NOT EXISTS state_page ON file_state(folder_id,seq);
CREATE INDEX IF NOT EXISTS file_counts ON files(folder_id,deleted);
CREATE TRIGGER IF NOT EXISTS file_insert AFTER INSERT ON files BEGIN
  INSERT INTO file_state(folder_id,path) VALUES(NEW.folder_id,NEW.path);
END;
CREATE TRIGGER IF NOT EXISTS file_change AFTER UPDATE ON files
WHEN OLD.file_hash != NEW.file_hash OR OLD.deleted != NEW.deleted
  OR OLD.version != NEW.version OR OLD.device_id != NEW.device_id
BEGIN
  DELETE FROM file_state WHERE folder_id=NEW.folder_id AND path=NEW.path;
  INSERT INTO file_state(folder_id,path) VALUES(NEW.folder_id,NEW.path);
END;
CREATE TRIGGER IF NOT EXISTS file_remove AFTER DELETE ON files BEGIN
  DELETE FROM file_state WHERE folder_id=OLD.folder_id AND path=OLD.path;
END;
-- Existing installations already have files. Never renumber a live cursor.
INSERT INTO file_state(folder_id,path)
  SELECT folder_id,path FROM files f
  WHERE NOT EXISTS (SELECT 1 FROM file_state s WHERE s.folder_id=f.folder_id AND s.path=f.path);

 -- A scan may commit additions before it approves deletions. When a file
 -- becomes a directory, advance its live descendants past the tombstone.
 -- The binary range [path+'/', path+'0') matches literal descendants only.
 CREATE TRIGGER IF NOT EXISTS order_descendants AFTER INSERT ON file_state
 WHEN EXISTS (SELECT 1 FROM files WHERE folder_id=NEW.folder_id AND path=NEW.path AND deleted=1)
 BEGIN
   INSERT INTO file_state(folder_id,path)
    SELECT s.folder_id,s.path FROM file_state s
    CROSS JOIN files f ON f.folder_id=s.folder_id AND f.path=s.path
    WHERE s.folder_id=NEW.folder_id AND s.path>=NEW.path||'/' AND s.path<NEW.path||'0'
      AND f.deleted=0
     ON CONFLICT(folder_id,path) DO UPDATE SET seq=excluded.seq;
 END;
 -- Repair pre-existing inversions too. Only move forward, keeping stamps and
 -- making the children visible even to cursors already partway through them.
INSERT INTO file_state(folder_id,path)
  SELECT DISTINCT s.folder_id,s.path FROM files p
  JOIN file_state t ON t.folder_id=p.folder_id AND t.path=p.path
  CROSS JOIN file_state s ON s.folder_id=p.folder_id AND s.path>=p.path||'/' AND s.path<p.path||'0'
  CROSS JOIN files f ON f.folder_id=s.folder_id AND f.path=s.path
  -- Filter sequence after the path range lookup, not via state_page.
  WHERE p.deleted=1 AND f.deleted=0 AND s.seq+0<t.seq
   ON CONFLICT(folder_id,path) DO UPDATE SET seq=excluded.seq;

CREATE TABLE IF NOT EXISTS versions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  folder_id TEXT NOT NULL,
  path TEXT NOT NULL,
  file_hash TEXT NOT NULL,
  size INTEGER NOT NULL,
  mtime_ms INTEGER NOT NULL,
  version INTEGER NOT NULL,
  device_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  reason TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS versions_path_idx ON versions(folder_id, path, id);

CREATE TABLE IF NOT EXISTS trash (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  folder_id TEXT NOT NULL,
  orig_path TEXT NOT NULL,
  blob_name TEXT NOT NULL,
  size INTEGER NOT NULL,
  file_hash TEXT NOT NULL,
  deleted_at INTEGER NOT NULL,
  deleted_by TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS invites (
  id TEXT PRIMARY KEY,
  folder_id TEXT NOT NULL,
  token_hash TEXT NOT NULL,
  read_only INTEGER NOT NULL,
  expires_at INTEGER,
  one_time INTEGER NOT NULL,
  used_at INTEGER,
  created_at INTEGER NOT NULL,
  issued_by TEXT NOT NULL,
  revoked INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS peers (
  device_id TEXT PRIMARY KEY,
  device_name TEXT NOT NULL,
  address TEXT,
  last_seen INTEGER NOT NULL DEFAULT 0,
  added_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS folder_peers (
  folder_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  device_name TEXT NOT NULL,
  read_only INTEGER NOT NULL DEFAULT 0,
  added_at INTEGER NOT NULL,
  PRIMARY KEY (folder_id, device_id)
);

-- Both replicas must retain the same page token to resume. Only the sender
-- stores a local sequence; zero denotes the incoming direction.
CREATE TABLE IF NOT EXISTS index_receipts (
  folder_id TEXT NOT NULL,
  peer TEXT NOT NULL,
  outgoing INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  token BLOB NOT NULL,
  PRIMARY KEY (folder_id, peer, outgoing)
);
CREATE TRIGGER IF NOT EXISTS forget_received_index AFTER DELETE ON files BEGIN
  DELETE FROM index_receipts WHERE folder_id=OLD.folder_id AND outgoing=0;
END;
CREATE TRIGGER IF NOT EXISTS forget_peer_index AFTER DELETE ON folder_peers BEGIN
  DELETE FROM index_receipts WHERE folder_id=OLD.folder_id AND peer=OLD.device_id;
END;
CREATE TRIGGER IF NOT EXISTS forget_folder_index AFTER DELETE ON folders BEGIN
  DELETE FROM index_receipts WHERE folder_id=OLD.id;
END;

CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  folder_id TEXT,
  kind TEXT NOT NULL,
  message TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS write_requests (
  id TEXT PRIMARY KEY,
  folder_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  device_name TEXT NOT NULL,
  path TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'pending',
  created_at INTEGER NOT NULL,
  decided_at INTEGER
);

CREATE TABLE IF NOT EXISTS manifests (
  file_hash TEXT PRIMARY KEY,
  json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS partials (
  folder_id TEXT NOT NULL,
  path TEXT NOT NULL,
  manifest_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (folder_id, path)
);

CREATE TABLE IF NOT EXISTS journal (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  folder_id TEXT NOT NULL,
  path TEXT NOT NULL,
  op TEXT NOT NULL,
  file_hash TEXT
);
"#;

#[derive(Clone, Debug)]
pub struct Folder {
    pub id: String,
    pub name: String,
    pub path: String,
    pub folder_key: FolderKey,
    pub read_only: bool,
    pub role: String,
    pub selected_subpaths: Vec<String>,
    pub excludes: Vec<String>,
    pub created_at: i64,
    pub chunk_size: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub path: String,
    pub file_hash: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub version: u64,
    pub device_id: String,
    pub deleted: bool,
    pub synced_hash: Option<String>,
    /// Highest parent revision seen per writer on this path, excluding this
    /// revision itself. ACKs describe replication, never parentage.
    #[serde(skip)]
    pub ancestry: Ancestry,
}

// Equal-content convergence may teach a new parent without changing the
// winning revision. Advance the delta cursor once, retaining the file stamp.
// Install after migration so OLD.ancestry exists on legacy databases.
const ANCESTRY_TRIGGER: &str = "
CREATE TRIGGER IF NOT EXISTS file_ancestry_change AFTER UPDATE ON files
WHEN OLD.ancestry IS NOT NEW.ancestry AND OLD.file_hash = NEW.file_hash
 AND OLD.deleted = NEW.deleted AND OLD.version = NEW.version AND OLD.device_id = NEW.device_id
BEGIN
 INSERT INTO file_state(folder_id,path,stamp)
 SELECT folder_id,path,stamp FROM file_state WHERE folder_id=NEW.folder_id AND path=NEW.path
 ON CONFLICT(folder_id,path) DO UPDATE SET seq=excluded.seq;
END;";

pub type Ancestry = std::collections::BTreeMap<String, u64>;
impl Entry {
    pub fn child_ancestry(&self) -> Ancestry {
        let mut clock = self.ancestry.clone();
        clock.insert(self.device_id.clone(), self.version);
        clock
    }

    /// Local index matches the last synced state (nothing changed locally).
    pub fn locally_unchanged(&self) -> bool {
        self.synced_hash.as_deref() == Some(self.file_hash.as_str())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VersionRecord {
    pub id: i64,
    pub folder_id: String,
    pub path: String,
    pub file_hash: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub version: u64,
    pub device_id: String,
    pub created_at: i64,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrashRecord {
    pub id: i64,
    pub folder_id: String,
    pub orig_path: String,
    pub blob_name: String,
    pub size: u64,
    pub file_hash: String,
    pub deleted_at: i64,
    pub deleted_by: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InviteRecord {
    pub id: String,
    pub folder_id: String,
    /// Never serialized to API responses (invite tokens are password-grade).
    #[serde(skip_serializing)]
    pub token_hash: String,
    pub read_only: bool,
    pub expires_at: Option<i64>,
    pub one_time: bool,
    pub used_at: Option<i64>,
    pub created_at: i64,
    pub issued_by: String,
    pub revoked: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PeerRecord {
    pub device_id: String,
    pub device_name: String,
    pub address: Option<String>,
    pub last_seen: i64,
    pub added_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FolderPeer {
    pub folder_id: String,
    pub device_id: String,
    pub device_name: String,
    pub read_only: bool,
    pub added_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EventRecord {
    pub id: i64,
    pub ts: i64,
    pub folder_id: Option<String>,
    pub kind: String,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WriteRequest {
    pub id: String,
    pub folder_id: String,
    pub device_id: String,
    pub device_name: String,
    pub path: String,
    pub state: String,
    pub created_at: i64,
    pub decided_at: Option<i64>,
}

/// (seq, ts, path, op, file_hash)
pub type JournalRow = (i64, i64, String, String, Option<String>);

pub struct Db {
    conn: Connection,
}

fn to_i64(v: u64) -> i64 {
    v as i64
}
fn to_u64(v: i64) -> u64 {
    v.max(0) as u64
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        let db = Self { conn };
        db.conn.execute_batch(SCHEMA)?;
        let migrated: bool = db.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('files') WHERE name='ancestry')",
            [],
            |r| r.get(0),
        )?;
        if !migrated {
            db.conn
                .execute_batch("ALTER TABLE files ADD COLUMN ancestry TEXT")?;
        }
        db.conn.execute_batch(ANCESTRY_TRIGGER)?;
        Ok(db)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let db = Self { conn };
        db.conn.execute_batch(SCHEMA)?;
        db.conn.execute_batch(ANCESTRY_TRIGGER)?;
        Ok(db)
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    // ---- meta ----
    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row("SELECT value FROM meta WHERE key = ?1", params![key], |r| {
                r.get(0)
            })
            .optional()?)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn delete_meta(&self, key: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM meta WHERE key = ?1", params![key])?;
        Ok(())
    }

    // ---- folders ----
    fn row_to_folder(r: &Row<'_>) -> rusqlite::Result<Folder> {
        let key_blob: Vec<u8> = r.get(3)?;
        let mut key = [0u8; 32];
        if key_blob.len() == 32 {
            key.copy_from_slice(&key_blob);
        }
        let subs: String = r.get(6)?;
        let excludes: String = r.get(7)?;
        Ok(Folder {
            id: r.get(0)?,
            name: r.get(1)?,
            path: r.get(2)?,
            folder_key: FolderKey(key),
            read_only: r.get::<_, i64>(4)? != 0,
            role: r.get(5)?,
            selected_subpaths: serde_json::from_str(&subs).unwrap_or_default(),
            excludes: serde_json::from_str(&excludes).unwrap_or_default(),
            created_at: r.get(8)?,
            chunk_size: r.get::<_, i64>(9)? as u32,
        })
    }

    pub fn add_folder(&self, f: &Folder) -> Result<()> {
        self.conn.execute(
            "INSERT INTO folders(id, name, path, folder_key, read_only, role, selected_subpaths, excludes, created_at, chunk_size)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                f.id,
                f.name,
                f.path,
                f.folder_key.0.to_vec(),
                f.read_only as i64,
                f.role,
                serde_json::to_string(&f.selected_subpaths)?,
                serde_json::to_string(&f.excludes)?,
                f.created_at,
                f.chunk_size as i64
            ],
        )?;
        Ok(())
    }

    pub fn get_folder(&self, id: &str) -> Result<Option<Folder>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id, name, path, folder_key, read_only, role, selected_subpaths, excludes, created_at, chunk_size FROM folders WHERE id = ?1",
                params![id],
                Self::row_to_folder,
            )
            .optional()?)
    }

    pub fn list_folders(&self) -> Result<Vec<Folder>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, name, path, folder_key, read_only, role, selected_subpaths, excludes, created_at, chunk_size FROM folders ORDER BY created_at, id",
        )?;
        let rows = stmt.query_map([], Self::row_to_folder)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn remove_folder(&self, id: &str) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM files WHERE folder_id = ?1", params![id])?;
        tx.execute("DELETE FROM versions WHERE folder_id = ?1", params![id])?;
        tx.execute("DELETE FROM trash WHERE folder_id = ?1", params![id])?;
        tx.execute("DELETE FROM invites WHERE folder_id = ?1", params![id])?;
        tx.execute("DELETE FROM folder_peers WHERE folder_id = ?1", params![id])?;
        tx.execute(
            "DELETE FROM write_requests WHERE folder_id = ?1",
            params![id],
        )?;
        tx.execute("DELETE FROM partials WHERE folder_id = ?1", params![id])?;
        self.delete_meta(&format!("pending_join:{id}"))?;
        self.delete_meta(&format!("mass_delete_hold:{id}"))?;
        tx.execute("DELETE FROM folders WHERE id = ?1", params![id])?;
        tx.commit()?;
        Ok(())
    }

    pub fn set_folder_read_only(&self, id: &str, read_only: bool) -> Result<()> {
        self.conn.execute(
            "UPDATE folders SET read_only = ?2 WHERE id = ?1",
            params![id, read_only as i64],
        )?;
        Ok(())
    }

    pub fn set_folder_options(
        &self,
        id: &str,
        selected_subpaths: &[String],
        excludes: &[String],
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE folders SET selected_subpaths = ?2, excludes = ?3 WHERE id = ?1",
            params![
                id,
                serde_json::to_string(selected_subpaths)?,
                serde_json::to_string(excludes)?
            ],
        )?;
        Ok(())
    }

    // ---- files ----
    fn row_to_entry(r: &Row<'_>) -> rusqlite::Result<Entry> {
        Ok(Entry {
            path: r.get(0)?,
            file_hash: r.get(1)?,
            size: to_u64(r.get::<_, i64>(2)?),
            mtime_ms: r.get(3)?,
            version: to_u64(r.get::<_, i64>(4)?),
            device_id: r.get(5)?,
            deleted: r.get::<_, i64>(6)? != 0,
            synced_hash: r.get(7)?,
            ancestry: match r.get::<_, Option<String>>(8)? {
                None => Ancestry::new(),
                Some(json) => serde_json::from_str(&json).map_err(|err| {
                    rusqlite::Error::FromSqlConversionFailure(
                        8,
                        rusqlite::types::Type::Text,
                        Box::new(err),
                    )
                })?,
            },
        })
    }

    pub fn get_entry(&self, folder_id: &str, path: &str) -> Result<Option<Entry>> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT path, file_hash, size, mtime_ms, version, device_id, deleted, synced_hash, ancestry FROM files WHERE folder_id = ?1 AND path = ?2")?.query_row(
                params![folder_id, path],
                Self::row_to_entry,
            )
            .optional()?)
    }

    pub fn upsert_entry(&self, folder_id: &str, e: &Entry) -> Result<()> {
        let ancestry = (!e.ancestry.is_empty())
            .then(|| serde_json::to_string(&e.ancestry))
            .transpose()?;
        self.conn.prepare_cached("INSERT INTO files(folder_id, path, file_hash, size, mtime_ms, version, device_id, deleted, synced_hash, ancestry)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(folder_id, path) DO UPDATE SET
               file_hash = excluded.file_hash,
               size = excluded.size,
               mtime_ms = excluded.mtime_ms,
               version = excluded.version,
               device_id = excluded.device_id,
               deleted = excluded.deleted,
               synced_hash = excluded.synced_hash,
               ancestry = excluded.ancestry")?.execute(params![
                folder_id,
                e.path,
                e.file_hash,
                to_i64(e.size),
                e.mtime_ms,
                to_i64(e.version),
                e.device_id,
                e.deleted as i64,
                e.synced_hash,
                ancestry
            ],
        )?;
        Ok(())
    }

    pub fn index_receipt(
        &self,
        folder: &str,
        peer: &str,
        outgoing: bool,
    ) -> Result<Option<(i64, [u8; 32])>> {
        let row: Option<(i64, Vec<u8>)> = self.conn.prepare_cached(
            "SELECT seq,token FROM index_receipts WHERE folder_id=?1 AND peer=?2 AND outgoing=?3
             AND ((?3=0 AND seq=0) OR (?3=1 AND seq>0 AND seq <=
               (SELECT max(seq) FROM file_state WHERE folder_id=?1)))",
        )?.query_row(params![folder, peer, outgoing], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
        Ok(row.and_then(|(seq, token)| Some((seq, token.try_into().ok()?))))
    }

    /// Store zero for a received prefix, or the local end sequence for a sent prefix.
    pub fn save_index_receipt(
        &self,
        folder: &str,
        peer: &str,
        seq: i64,
        token: &[u8; 32],
    ) -> Result<()> {
        self.conn.prepare_cached(
            "INSERT INTO index_receipts(folder_id,peer,outgoing,seq,token) VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(folder_id,peer,outgoing) DO UPDATE SET seq=excluded.seq,token=excluded.token",
        )?.execute(params![folder, peer, seq > 0, seq, token.as_slice()])?;
        Ok(())
    }

    /// The first page starts at zero. Moving an entry while paging advances
    /// its sequence, so it will be revisited even if its old page was sent.
    pub fn index_page(
        &self,
        folder_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<(i64, Vec<Entry>)> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT f.path,f.file_hash,f.size,f.mtime_ms,f.version,f.device_id,f.deleted,f.synced_hash,f.ancestry,s.seq
             FROM file_state s JOIN files f USING(folder_id,path)
             WHERE s.folder_id=?1 AND s.seq>?2 ORDER BY s.seq LIMIT ?3",
        )?;
        let mut rows = stmt.query(params![folder_id, after, limit])?;
        let mut entries = Vec::new();
        let mut cursor = after;
        while let Some(row) = rows.next()? {
            entries.push(Self::row_to_entry(row)?);
            cursor = row.get(9)?;
        }
        Ok((cursor, entries))
    }

    pub fn set_file_stamp(&self, folder_id: &str, path: &str, stamp: &str) -> Result<()> {
        self.conn
            .prepare_cached("UPDATE file_state SET stamp=?3 WHERE folder_id=?1 AND path=?2")?
            .execute(params![folder_id, path, stamp])?;
        Ok(())
    }

    pub fn file_stamp(&self, folder_id: &str, path: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .prepare_cached("SELECT stamp FROM file_state WHERE folder_id=?1 AND path=?2")?
            .query_row(params![folder_id, path], |r| r.get(0))
            .optional()?
            .flatten())
    }

    pub fn scan_entries(&self, folder_id: &str) -> Result<Vec<(Entry, Option<String>)>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT f.path,f.file_hash,f.size,f.mtime_ms,f.version,f.device_id,f.deleted,f.synced_hash,f.ancestry,s.stamp
             FROM files f LEFT JOIN file_state s USING(folder_id,path) WHERE f.folder_id=?1",
        )?;
        let rows = stmt.query_map([folder_id], |row| {
            Ok((Self::row_to_entry(row)?, row.get(9)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Keyset pagination on the existing (folder_id, path) primary key.
    /// Removing the last path from a previous page does not skip the next.
    pub fn entries_after(
        &self,
        folder_id: &str,
        after: &str,
        limit: Option<usize>,
        deleted: Option<bool>,
    ) -> Result<Vec<Entry>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT path,file_hash,size,mtime_ms,version,device_id,deleted,synced_hash,ancestry
             FROM files WHERE folder_id=?1 AND path>?2 AND (?3 IS NULL OR deleted=?3)
             ORDER BY path LIMIT ?4",
        )?;
        let rows = stmt.query_map(
            params![
                folder_id,
                after,
                deleted,
                limit.map_or(-1, |n| to_i64(n as u64))
            ],
            Self::row_to_entry,
        )?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn list_entries(&self, folder_id: &str) -> Result<Vec<Entry>> {
        self.entries_after(folder_id, "", None, None)
    }

    pub fn list_active_entries(&self, folder_id: &str) -> Result<Vec<Entry>> {
        self.entries_after(folder_id, "", None, Some(false))
    }

    pub fn count_entries(&self, folder_id: &str) -> Result<(usize, usize)> {
        let total: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM files WHERE folder_id = ?1 AND deleted = 0",
            params![folder_id],
            |r| r.get(0),
        )?;
        let tombstones: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM files WHERE folder_id = ?1 AND deleted = 1",
            params![folder_id],
            |r| r.get(0),
        )?;
        Ok((total as usize, tombstones as usize))
    }

    pub fn delete_entry_row(&self, folder_id: &str, path: &str) -> Result<()> {
        self.conn.execute(
            "DELETE FROM files WHERE folder_id = ?1 AND path = ?2",
            params![folder_id, path],
        )?;
        Ok(())
    }

    // ---- journal ----
    pub fn add_journal(
        &self,
        folder_id: &str,
        path: &str,
        op: &str,
        file_hash: Option<&str>,
    ) -> Result<i64> {
        self.conn.prepare_cached("INSERT INTO journal(ts, folder_id, path, op, file_hash) VALUES (?1, ?2, ?3, ?4, ?5)")?.execute(params![now_ms(), folder_id, path, op, file_hash],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    pub fn journal_count(&self, folder_id: &str) -> Result<usize> {
        let n: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM journal WHERE folder_id = ?1",
            params![folder_id],
            |r| r.get(0),
        )?;
        Ok(n as usize)
    }

    pub fn list_journal(&self, folder_id: &str, limit: usize) -> Result<Vec<JournalRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, ts, path, op, file_hash FROM journal WHERE folder_id = ?1 ORDER BY seq DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![folder_id, limit as i64], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // ---- versions (history) ----
    pub fn add_version(&self, folder_id: &str, e: &Entry, reason: &str, limit: u32) -> Result<i64> {
        if e.deleted || e.file_hash.is_empty() {
            return Ok(0);
        }
        self.conn.execute(
            "INSERT INTO versions(folder_id, path, file_hash, size, mtime_ms, version, device_id, created_at, reason)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                folder_id,
                e.path,
                e.file_hash,
                to_i64(e.size),
                e.mtime_ms,
                to_i64(e.version),
                e.device_id,
                now_ms(),
                reason
            ],
        )?;
        let id = self.conn.last_insert_rowid();
        // Prune old versions beyond the per-path limit.
        self.conn.execute(
            "DELETE FROM versions WHERE folder_id = ?1 AND path = ?2 AND id NOT IN (
                SELECT id FROM versions WHERE folder_id = ?1 AND path = ?2 ORDER BY id DESC LIMIT ?3
             )",
            params![folder_id, e.path, limit.max(1) as i64],
        )?;
        Ok(id)
    }

    pub fn list_versions(&self, folder_id: &str, path: &str) -> Result<Vec<VersionRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, folder_id, path, file_hash, size, mtime_ms, version, device_id, created_at, reason
             FROM versions WHERE folder_id = ?1 AND path = ?2 ORDER BY id DESC",
        )?;
        let rows = stmt.query_map(params![folder_id, path], |r| {
            Ok(VersionRecord {
                id: r.get(0)?,
                folder_id: r.get(1)?,
                path: r.get(2)?,
                file_hash: r.get(3)?,
                size: to_u64(r.get::<_, i64>(4)?),
                mtime_ms: r.get(5)?,
                version: to_u64(r.get::<_, i64>(6)?),
                device_id: r.get(7)?,
                created_at: r.get(8)?,
                reason: r.get(9)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn get_version(&self, id: i64) -> Result<Option<VersionRecord>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id, folder_id, path, file_hash, size, mtime_ms, version, device_id, created_at, reason FROM versions WHERE id = ?1",
                params![id],
                |r| {
                    Ok(VersionRecord {
                        id: r.get(0)?,
                        folder_id: r.get(1)?,
                        path: r.get(2)?,
                        file_hash: r.get(3)?,
                        size: to_u64(r.get::<_, i64>(4)?),
                        mtime_ms: r.get(5)?,
                        version: to_u64(r.get::<_, i64>(6)?),
                        device_id: r.get(7)?,
                        created_at: r.get(8)?,
                        reason: r.get(9)?,
                    })
                },
            )
            .optional()?)
    }

    // ---- trash ----
    pub fn add_trash(
        &self,
        folder_id: &str,
        orig_path: &str,
        blob_name: &str,
        size: u64,
        file_hash: &str,
        deleted_by: &str,
    ) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO trash(folder_id, orig_path, blob_name, size, file_hash, deleted_at, deleted_by)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                folder_id,
                orig_path,
                blob_name,
                to_i64(size),
                file_hash,
                now_ms(),
                deleted_by
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    pub fn list_trash(&self) -> Result<Vec<TrashRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, folder_id, orig_path, blob_name, size, file_hash, deleted_at, deleted_by FROM trash ORDER BY deleted_at DESC, id DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(TrashRecord {
                id: r.get(0)?,
                folder_id: r.get(1)?,
                orig_path: r.get(2)?,
                blob_name: r.get(3)?,
                size: to_u64(r.get::<_, i64>(4)?),
                file_hash: r.get(5)?,
                deleted_at: r.get(6)?,
                deleted_by: r.get(7)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn get_trash(&self, id: i64) -> Result<Option<TrashRecord>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id, folder_id, orig_path, blob_name, size, file_hash, deleted_at, deleted_by FROM trash WHERE id = ?1",
                params![id],
                |r| {
                    Ok(TrashRecord {
                        id: r.get(0)?,
                        folder_id: r.get(1)?,
                        orig_path: r.get(2)?,
                        blob_name: r.get(3)?,
                        size: to_u64(r.get::<_, i64>(4)?),
                        file_hash: r.get(5)?,
                        deleted_at: r.get(6)?,
                        deleted_by: r.get(7)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn remove_trash(&self, id: i64) -> Result<()> {
        self.conn
            .execute("DELETE FROM trash WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn purge_old_trash(&self, older_than_ms: i64) -> Result<Vec<TrashRecord>> {
        let old: Vec<TrashRecord> = self
            .list_trash()?
            .into_iter()
            .filter(|t| t.deleted_at < older_than_ms)
            .collect();
        for t in &old {
            self.remove_trash(t.id)?;
        }
        Ok(old)
    }

    // ---- invites ----
    pub fn insert_invite(&self, inv: &InviteRecord) -> Result<()> {
        self.conn.execute(
            "INSERT INTO invites(id, folder_id, token_hash, read_only, expires_at, one_time, used_at, created_at, issued_by, revoked)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                inv.id,
                inv.folder_id,
                inv.token_hash,
                inv.read_only as i64,
                inv.expires_at,
                inv.one_time as i64,
                inv.used_at,
                inv.created_at,
                inv.issued_by,
                inv.revoked as i64
            ],
        )?;
        Ok(())
    }

    fn row_to_invite(r: &Row<'_>) -> rusqlite::Result<InviteRecord> {
        Ok(InviteRecord {
            id: r.get(0)?,
            folder_id: r.get(1)?,
            token_hash: r.get(2)?,
            read_only: r.get::<_, i64>(3)? != 0,
            expires_at: r.get(4)?,
            one_time: r.get::<_, i64>(5)? != 0,
            used_at: r.get(6)?,
            created_at: r.get(7)?,
            issued_by: r.get(8)?,
            revoked: r.get::<_, i64>(9)? != 0,
        })
    }

    pub fn get_invite(&self, id: &str) -> Result<Option<InviteRecord>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id, folder_id, token_hash, read_only, expires_at, one_time, used_at, created_at, issued_by, revoked FROM invites WHERE id = ?1",
                params![id],
                Self::row_to_invite,
            )
            .optional()?)
    }

    pub fn list_invites(&self, folder_id: &str) -> Result<Vec<InviteRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, folder_id, token_hash, read_only, expires_at, one_time, used_at, created_at, issued_by, revoked FROM invites WHERE folder_id = ?1 ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map(params![folder_id], Self::row_to_invite)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_all_invites(&self) -> Result<Vec<InviteRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, folder_id, token_hash, read_only, expires_at, one_time, used_at, created_at, issued_by, revoked FROM invites ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map([], Self::row_to_invite)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn mark_invite_used(&self, id: &str, ts: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE invites SET used_at = ?2 WHERE id = ?1",
            params![id, ts],
        )?;
        Ok(())
    }

    pub fn revoke_invite(&self, id: &str) -> Result<bool> {
        let n = self
            .conn
            .execute("UPDATE invites SET revoked = 1 WHERE id = ?1", params![id])?;
        Ok(n > 0)
    }

    // ---- peers ----
    pub fn upsert_peer(
        &self,
        device_id: &str,
        device_name: &str,
        address: Option<&str>,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO peers(device_id, device_name, address, last_seen, added_at) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(device_id) DO UPDATE SET
               device_name = excluded.device_name,
               address = COALESCE(excluded.address, peers.address)",
            params![device_id, device_name, address, now_ms(), now_ms()],
        )?;
        Ok(())
    }

    pub fn touch_peer(&self, device_id: &str, ts: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE peers SET last_seen = ?2 WHERE device_id = ?1",
            params![device_id, ts],
        )?;
        Ok(())
    }

    pub fn update_peer_address(&self, device_id: &str, address: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE peers SET address = ?2 WHERE device_id = ?1",
            params![device_id, address],
        )?;
        Ok(())
    }

    pub fn remove_peer(&self, device_id: &str) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM peers WHERE device_id = ?1", params![device_id])?;
        tx.execute(
            "DELETE FROM folder_peers WHERE device_id = ?1",
            params![device_id],
        )?;
        tx.execute(
            "DELETE FROM write_requests WHERE device_id = ?1 AND state = 'pending'",
            params![device_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn list_peers(&self) -> Result<Vec<PeerRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT device_id, device_name, address, last_seen, added_at FROM peers ORDER BY added_at",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(PeerRecord {
                device_id: r.get(0)?,
                device_name: r.get(1)?,
                address: r.get(2)?,
                last_seen: r.get(3)?,
                added_at: r.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn get_peer(&self, device_id: &str) -> Result<Option<PeerRecord>> {
        Ok(self
            .conn
            .query_row(
                "SELECT device_id, device_name, address, last_seen, added_at FROM peers WHERE device_id = ?1",
                params![device_id],
                |r| {
                    Ok(PeerRecord {
                        device_id: r.get(0)?,
                        device_name: r.get(1)?,
                        address: r.get(2)?,
                        last_seen: r.get(3)?,
                        added_at: r.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    // ---- folder peers (ACL) ----
    pub fn upsert_folder_peer(
        &self,
        folder_id: &str,
        device_id: &str,
        device_name: &str,
        read_only: bool,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO folder_peers(folder_id, device_id, device_name, read_only, added_at) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(folder_id, device_id) DO UPDATE SET
               device_name = excluded.device_name",
            params![folder_id, device_id, device_name, read_only as i64, now_ms()],
        )?;
        Ok(())
    }

    pub fn set_folder_peer_read_only(
        &self,
        folder_id: &str,
        device_id: &str,
        read_only: bool,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE folder_peers SET read_only = ?3 WHERE folder_id = ?1 AND device_id = ?2",
            params![folder_id, device_id, read_only as i64],
        )?;
        Ok(())
    }

    /// Access of `device_id` to `folder_id`: `Some(read_only)` if granted.
    pub fn folder_peer_access(&self, folder_id: &str, device_id: &str) -> Result<Option<bool>> {
        Ok(self
            .conn
            .query_row(
                "SELECT read_only FROM folder_peers WHERE folder_id = ?1 AND device_id = ?2",
                params![folder_id, device_id],
                |r| Ok(r.get::<_, i64>(0)? != 0),
            )
            .optional()?)
    }

    pub fn list_folder_peers(&self, folder_id: &str) -> Result<Vec<FolderPeer>> {
        let mut stmt = self.conn.prepare(
            "SELECT folder_id, device_id, device_name, read_only, added_at FROM folder_peers WHERE folder_id = ?1 ORDER BY added_at",
        )?;
        let rows = stmt.query_map(params![folder_id], |r| {
            Ok(FolderPeer {
                folder_id: r.get(0)?,
                device_id: r.get(1)?,
                device_name: r.get(2)?,
                read_only: r.get::<_, i64>(3)? != 0,
                added_at: r.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn remove_folder_peer(&self, folder_id: &str, device_id: &str) -> Result<()> {
        self.conn.execute(
            "DELETE FROM folder_peers WHERE folder_id = ?1 AND device_id = ?2",
            params![folder_id, device_id],
        )?;
        Ok(())
    }

    /// An in-progress handshake can outlive a folder or peer removal.
    pub fn still_shares(&self, peer: &str, folders: &[String]) -> Result<bool> {
        if folders.is_empty() {
            return Ok(false);
        }
        for id in folders {
            if self.folder_peer_access(id, peer)?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Folders that `device_id` may access: list of (folder_id, read_only).
    pub fn folders_for_peer(&self, device_id: &str) -> Result<Vec<(String, bool)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT folder_id, read_only FROM folder_peers WHERE device_id = ?1")?;
        let rows = stmt.query_map(params![device_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? != 0))
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // ---- events ----
    pub fn add_event(&self, folder_id: Option<&str>, kind: &str, message: &str) -> Result<i64> {
        self.conn
            .prepare_cached(
                "INSERT INTO events(ts, folder_id, kind, message) VALUES (?1, ?2, ?3, ?4)",
            )?
            .execute(params![now_ms(), folder_id, kind, message])?;
        Ok(self.conn.last_insert_rowid())
    }

    pub fn list_events(&self, since_id: i64, limit: usize) -> Result<Vec<EventRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, ts, folder_id, kind, message FROM events WHERE id > ?1 ORDER BY id DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![since_id, limit as i64], |r| {
            Ok(EventRecord {
                id: r.get(0)?,
                ts: r.get(1)?,
                folder_id: r.get(2)?,
                kind: r.get(3)?,
                message: r.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        out.reverse();
        Ok(out)
    }

    pub fn recent_events(&self, limit: usize) -> Result<Vec<EventRecord>> {
        self.list_events(0, limit)
    }

    pub fn max_event_id(&self) -> Result<i64> {
        let n: Option<i64> = self
            .conn
            .query_row("SELECT MAX(id) FROM events", [], |r| r.get(0))
            .optional()?
            .flatten();
        Ok(n.unwrap_or(0))
    }

    // ---- write requests ----
    pub fn insert_write_request(&self, w: &WriteRequest) -> Result<()> {
        self.conn.execute(
            "INSERT INTO write_requests(id, folder_id, device_id, device_name, path, state, created_at, decided_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(id) DO NOTHING",
            params![
                w.id,
                w.folder_id,
                w.device_id,
                w.device_name,
                w.path,
                w.state,
                w.created_at,
                w.decided_at
            ],
        )?;
        Ok(())
    }

    fn row_to_wr(r: &Row<'_>) -> rusqlite::Result<WriteRequest> {
        Ok(WriteRequest {
            id: r.get(0)?,
            folder_id: r.get(1)?,
            device_id: r.get(2)?,
            device_name: r.get(3)?,
            path: r.get(4)?,
            state: r.get(5)?,
            created_at: r.get(6)?,
            decided_at: r.get(7)?,
        })
    }

    pub fn get_write_request(&self, id: &str) -> Result<Option<WriteRequest>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id, folder_id, device_id, device_name, path, state, created_at, decided_at FROM write_requests WHERE id = ?1",
                params![id],
                Self::row_to_wr,
            )
            .optional()?)
    }

    pub fn list_write_requests(
        &self,
        folder_id: Option<&str>,
        state: Option<&str>,
    ) -> Result<Vec<WriteRequest>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, folder_id, device_id, device_name, path, state, created_at, decided_at FROM write_requests
             WHERE (?1 IS NULL OR folder_id = ?1) AND (?2 IS NULL OR state = ?2)
             ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map(params![folder_id, state], Self::row_to_wr)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Page outgoing requests and decisions for one connection. The cursor
    /// is local to this session, so reconnects always replay from the start.
    pub fn write_page(
        &self,
        folder: &str,
        local: &str,
        peer: &str,
        after: i64,
        limit: usize,
    ) -> Result<(i64, Vec<WriteRequest>)> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, folder_id, device_id, device_name, path, state, created_at, decided_at, rowid
             FROM write_requests WHERE rowid > ?1 AND folder_id = ?2
             AND ((device_id = ?3 AND state = 'pending') OR
                  (device_id = ?4 AND state IN ('approved', 'rejected')))
             ORDER BY rowid LIMIT ?5",
        )?;
        let mut rows = stmt.query(params![after, folder, local, peer, limit as i64])?;
        let mut end = after;
        let mut entries = Vec::new();
        while let Some(row) = rows.next()? {
            entries.push(Self::row_to_wr(row)?);
            end = row.get(8)?;
        }
        Ok((end, entries))
    }

    pub fn set_write_request_state(&self, id: &str, state: &str) -> Result<()> {
        // An old request can be decided after a more recent one. Move the
        // decision past the live session's cursor without changing its id.
        self.conn.execute(
            "UPDATE write_requests SET state = ?2, decided_at = ?3,
             rowid = (SELECT COALESCE(MAX(rowid), 0) + 1 FROM write_requests)
             WHERE id = ?1 AND state = 'pending'",
            params![id, state, now_ms()],
        )?;
        Ok(())
    }

    /// A grant applies to the entire folder on this device.
    pub fn approve_pending_writes(&self, folder: &str, device: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE write_requests SET state = 'approved', decided_at = ?3
             WHERE folder_id = ?1 AND device_id = ?2 AND state = 'pending'",
            params![folder, device, now_ms()],
        )?;
        Ok(())
    }

    // ---- manifests ----
    pub fn put_manifest(&self, m: &crate::chunker::Manifest) -> Result<()> {
        self.conn
            .prepare_cached(
                "INSERT INTO manifests(file_hash, json) VALUES (?1, ?2)
             ON CONFLICT(file_hash) DO UPDATE SET json = excluded.json",
            )?
            .execute(params![m.file_hash, serde_json::to_string(m)?])?;
        Ok(())
    }

    pub fn get_manifest(&self, file_hash: &str) -> Result<Option<crate::chunker::Manifest>> {
        let json: Option<String> = self
            .conn
            .query_row(
                "SELECT json FROM manifests WHERE file_hash = ?1",
                params![file_hash],
                |r| r.get(0),
            )
            .optional()?;
        match json {
            Some(j) => Ok(Some(serde_json::from_str(&j)?)),
            None => Ok(None),
        }
    }

    // ---- partial downloads ----
    pub fn put_partial(&self, folder_id: &str, path: &str, manifest_json: &str) -> Result<()> {
        self.conn.prepare_cached("INSERT INTO partials(folder_id, path, manifest_json, updated_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(folder_id, path) DO UPDATE SET manifest_json = excluded.manifest_json, updated_at = excluded.updated_at")?.execute(params![folder_id, path, manifest_json, now_ms()],
        )?;
        Ok(())
    }

    pub fn get_partial(&self, folder_id: &str, path: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT manifest_json FROM partials WHERE folder_id = ?1 AND path = ?2",
                params![folder_id, path],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Fetch one partial in path order without retaining earlier manifests.
    pub fn next_partial(
        &self,
        folder_id: &str,
        after: Option<&str>,
    ) -> Result<Option<(String, String)>> {
        let row = |r: &rusqlite::Row<'_>| Ok((r.get(0)?, r.get(1)?));
        let result = match after {
            None => self
                .conn
                .prepare_cached(
                    "SELECT path, manifest_json FROM partials WHERE folder_id = ?1
                     ORDER BY path LIMIT 1",
                )?
                .query_row(params![folder_id], row),
            Some(path) => self
                .conn
                .prepare_cached(
                    "SELECT path, manifest_json FROM partials WHERE folder_id = ?1 AND path > ?2
                     ORDER BY path LIMIT 1",
                )?
                .query_row(params![folder_id, path], row),
        };
        Ok(result.optional()?)
    }

    pub fn list_partials(&self, folder_id: &str) -> Result<Vec<(String, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT path, manifest_json FROM partials WHERE folder_id = ?1 ORDER BY path",
        )?;
        let rows = stmt.query_map(params![folder_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn delete_partial(&self, folder_id: &str, path: &str) -> Result<()> {
        self.conn
            .prepare_cached("DELETE FROM partials WHERE folder_id = ?1 AND path = ?2")?
            .execute(params![folder_id, path])?;
        Ok(())
    }
}

/// Escape hatch for tests / code that needs to build errors uniformly.
pub fn not_found(what: &str) -> TideError {
    TideError::NotFound(what.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folder(id: &str) -> Folder {
        Folder {
            id: id.into(),
            name: "Docs".into(),
            path: "/tmp/docs".into(),
            folder_key: FolderKey::generate(),
            read_only: false,
            role: "owner".into(),
            selected_subpaths: vec![],
            excludes: vec![],
            created_at: 1,
            chunk_size: 4096,
        }
    }

    fn entry(path: &str, hash: &str) -> Entry {
        Entry {
            path: path.into(),
            file_hash: hash.into(),
            size: 10,
            mtime_ms: 100,
            version: 1,
            device_id: "dev".into(),
            deleted: false,
            synced_hash: None,
            ancestry: Ancestry::new(),
        }
    }

    #[test]
    fn folder_and_entry_crud() {
        let db = Db::open_in_memory().unwrap();
        let f = folder("f1");
        db.add_folder(&f).unwrap();
        assert_eq!(db.list_folders().unwrap().len(), 1);
        let got = db.get_folder("f1").unwrap().unwrap();
        assert_eq!(got.folder_key.0, f.folder_key.0);
        assert_eq!(got.chunk_size, 4096);

        let e = entry("a/b.txt", "h1");
        db.upsert_entry("f1", &e).unwrap();
        let got = db.get_entry("f1", "a/b.txt").unwrap().unwrap();
        assert_eq!(got, e);
        assert!(!got.locally_unchanged());
        let mut e2 = e.clone();
        e2.synced_hash = Some("h1".into());
        db.upsert_entry("f1", &e2).unwrap();
        assert!(db
            .get_entry("f1", "a/b.txt")
            .unwrap()
            .unwrap()
            .locally_unchanged());
        assert_eq!(db.count_entries("f1").unwrap(), (1, 0));

        db.remove_folder("f1").unwrap();
        assert!(db.list_folders().unwrap().is_empty());
    }

    #[test]
    fn index_receipts_survive_restart_but_not_lost_rows_or_unsharing() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("index.db");
        let db = Db::open(&path).unwrap();
        db.add_folder(&folder("f")).unwrap();
        db.upsert_folder_peer("f", "p", "peer", false).unwrap();
        db.upsert_entry("f", &entry("a", "h")).unwrap();
        let end = db.index_page("f", 0, 1).unwrap().0;
        db.save_index_receipt("f", "p", end, &[4; 32]).unwrap();
        db.save_index_receipt("f", "p", 0, &[7; 32]).unwrap();
        drop(db);
        let db = Db::open(&path).unwrap();
        assert_eq!(
            db.index_receipt("f", "p", true).unwrap(),
            Some((end, [4; 32]))
        );
        assert_eq!(
            db.index_receipt("f", "p", false).unwrap(),
            Some((0, [7; 32]))
        );
        assert_eq!(db.index_receipt("f", "other", false).unwrap(), None);
        db.delete_entry_row("f", "a").unwrap();
        assert_eq!(db.index_receipt("f", "p", false).unwrap(), None);
        db.remove_folder("f").unwrap();
        assert_eq!(db.index_receipt("f", "p", true).unwrap(), None);
    }

    #[test]
    fn index_pages_repair_children_before_tombstone_across_saved_cursor() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("index.db");
        let db = Db::open(&path).unwrap();
        db.conn()
            .execute_batch("DROP TRIGGER order_descendants")
            .unwrap();
        let child = entry("x/sub/file", "child");
        db.upsert_entry("f", &child).unwrap();
        db.set_file_stamp("f", &child.path, "stamp").unwrap();
        db.upsert_entry("f", &entry("xx/file", "other")).unwrap();
        let cursor = db.index_page("f", 0, 2).unwrap().0;
        db.save_index_receipt("f", "p", cursor, &[1; 32]).unwrap();
        let mut gone = entry("x", "");
        gone.deleted = true;
        db.upsert_entry("f", &gone).unwrap();
        drop(db);

        let db = Db::open(&path).unwrap();
        let (after, _) = db.index_receipt("f", "p", true).unwrap().unwrap();
        assert_eq!(after, cursor);
        let (next, page) = db.index_page("f", after, 1).unwrap();
        assert_eq!(page, [gone]);
        let (end, page) = db.index_page("f", next, 1).unwrap();
        assert_eq!(page, [child]);
        assert_eq!(
            db.file_stamp("f", "x/sub/file").unwrap().as_deref(),
            Some("stamp")
        );
        drop(db);
        let db = Db::open(&path).unwrap();
        assert!(db.index_page("f", end, 1).unwrap().1.is_empty());
    }

    #[test]
    fn ancestry_advances_index_once_without_invalidating_stamp() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("clock.db");
        let db = Db::open(&path).unwrap();
        let mut head = entry("shared", "common");
        db.upsert_entry("f", &head).unwrap();
        db.set_file_stamp("f", &head.path, "verified").unwrap();
        let (before, _) = db.index_page("f", 0, 1).unwrap();
        head.ancestry.insert("peer".into(), head.version);
        db.upsert_entry("f", &head).unwrap();
        drop(db);
        let db = Db::open(&path).unwrap();
        let (after, page) = db.index_page("f", before, 1).unwrap();
        assert_eq!(page, [head.clone()]);
        assert_eq!(
            db.scan_entries("f").unwrap(),
            [(head.clone(), Some("verified".into()))]
        );
        head.synced_hash = Some(head.file_hash.clone());
        db.upsert_entry("f", &head).unwrap();
        assert!(db.index_page("f", after, 1).unwrap().1.is_empty());
        assert_eq!(db.get_entry("f", "shared").unwrap(), Some(head));
    }

    #[test]
    fn index_pages_include_legacy_rows_and_only_latest_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("legacy.db");
        let legacy = Connection::open(&path).unwrap();
        legacy
            .execute_batch(
                "CREATE TABLE files (
            folder_id TEXT, path TEXT, file_hash TEXT, size INTEGER, mtime_ms INTEGER,
            version INTEGER, device_id TEXT, deleted INTEGER, synced_hash TEXT,
            PRIMARY KEY(folder_id, path));
            INSERT INTO files VALUES ('f','first','h',10,100,1,'a',0,NULL);",
            )
            .unwrap();
        drop(legacy);
        let db = Db::open(&path).unwrap();
        let (cursor, first) = db.index_page("f", 0, 1).unwrap();
        assert_eq!(first[0].path, "first");
        db.upsert_entry("f", &entry("new", "v1")).unwrap();
        db.upsert_entry("other", &entry("other", "v")).unwrap();
        db.upsert_entry("f", &entry("new", "v2")).unwrap();
        let mut gone = entry("first", "");
        gone.deleted = true;
        db.upsert_entry("f", &gone).unwrap();
        let (second, changed) = db.index_page("f", cursor, 1).unwrap();
        assert_eq!(changed, [entry("new", "v2")]);
        let (end, deleted) = db.index_page("f", second, 1).unwrap();
        assert_eq!(deleted, [gone]);
        assert!(db.index_page("f", end, 100).unwrap().1.is_empty());
        db.delete_entry_row("f", "first").unwrap();
        drop(db);
        let db = Db::open(&path).unwrap();
        assert!(db.index_page("f", end, 100).unwrap().1.is_empty());
        db.upsert_entry("f", &entry("last", "v3")).unwrap();
        assert_eq!(
            db.index_page("f", end, 100).unwrap().1,
            [entry("last", "v3")]
        );
    }

    #[test]
    fn versions_are_pruned() {
        let db = Db::open_in_memory().unwrap();
        db.add_folder(&folder("f1")).unwrap();
        for i in 0..5 {
            let mut e = entry("a.txt", &format!("h{i}"));
            e.version = i as u64;
            db.add_version("f1", &e, "test", 3).unwrap();
        }
        let v = db.list_versions("f1", "a.txt").unwrap();
        assert_eq!(v.len(), 3);
        assert_eq!(v[0].file_hash, "h4");
    }

    #[test]
    fn invite_and_acl() {
        let db = Db::open_in_memory().unwrap();
        db.add_folder(&folder("f1")).unwrap();
        db.insert_invite(&InviteRecord {
            id: "i1".into(),
            folder_id: "f1".into(),
            token_hash: "th".into(),
            read_only: true,
            expires_at: None,
            one_time: true,
            used_at: None,
            created_at: 1,
            issued_by: "me".into(),
            revoked: false,
        })
        .unwrap();
        let inv = db.get_invite("i1").unwrap().unwrap();
        assert!(inv.one_time && inv.read_only);
        db.mark_invite_used("i1", 5).unwrap();
        assert_eq!(db.get_invite("i1").unwrap().unwrap().used_at, Some(5));

        db.upsert_folder_peer("f1", "dev2", "B", true).unwrap();
        assert_eq!(db.folder_peer_access("f1", "dev2").unwrap(), Some(true));
        assert_eq!(db.folder_peer_access("f1", "dev3").unwrap(), None);
        db.set_folder_peer_read_only("f1", "dev2", false).unwrap();
        assert_eq!(db.folder_peer_access("f1", "dev2").unwrap(), Some(false));
        assert_eq!(
            db.folders_for_peer("dev2").unwrap(),
            vec![("f1".to_string(), false)]
        );
    }

    #[test]
    fn events_paging() {
        let db = Db::open_in_memory().unwrap();
        let a = db.add_event(Some("f1"), "test", "one").unwrap();
        let b = db.add_event(None, "test", "two").unwrap();
        assert!(b > a);
        let evs = db.list_events(a, 10).unwrap();
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].message, "two");
        assert_eq!(db.max_event_id().unwrap(), b);
    }
}
