//! The share index: every file under the shared folders, recursively, in SQLite with a full-text
//! index over their paths. Peers browse it folder by folder, a page at a time, and search it; a
//! download names a file by id and the index resolves the path, so peers never send paths.
//!
//! Scanning walks a share in parallel (jwalk) and writes in one transaction on a connection of
//! its own; WAL lets browsing and searching go on meanwhile, on the snapshot before the scan.
//! A rescan touches only what changed (size or mtime) and drops what is gone.

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use freeseek_types::wire::{Cid, Codec, DirInfo, DirPage, FileInfo, Hit, WalkEntry, PAGE};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use rusqlite_migration::{Migrations, M};
use tokio::sync::watch;

use crate::dag::Dag;

const MIGRATIONS: &[M<'_>] = &[
    M::up(
    "CREATE TABLE roots (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        path TEXT NOT NULL,
        public INTEGER NOT NULL,
        dir INTEGER
    );
    CREATE TABLE dirs (
        id INTEGER PRIMARY KEY,
        root INTEGER NOT NULL REFERENCES roots(id) ON DELETE CASCADE,
        parent INTEGER REFERENCES dirs(id) ON DELETE CASCADE,
        name TEXT NOT NULL,
        path TEXT NOT NULL,
        seen INTEGER NOT NULL
    );
    CREATE UNIQUE INDEX dirs_by_parent ON dirs(parent, name);
    CREATE INDEX dirs_by_root ON dirs(root, seen);
    CREATE TABLE files (
        id INTEGER PRIMARY KEY,
        dir INTEGER NOT NULL REFERENCES dirs(id) ON DELETE CASCADE,
        name TEXT NOT NULL,
        size INTEGER NOT NULL,
        mtime INTEGER NOT NULL,
        seen INTEGER NOT NULL
    );
    CREATE UNIQUE INDEX files_by_dir ON files(dir, name);
    CREATE VIRTUAL TABLE files_fts USING fts5(path, tokenize = 'unicode61 remove_diacritics 2');
    CREATE TRIGGER files_gone AFTER DELETE ON files BEGIN
        DELETE FROM files_fts WHERE rowid = old.id;
    END;",
    ),
    // Content ids (`crate::dag`): a codec byte and the root's hash. `dags` keeps the leaf hashes
    // of files of more than one block.
    M::up(
        "ALTER TABLE files ADD COLUMN cid BLOB;
    CREATE INDEX files_by_cid ON files(cid) WHERE cid IS NOT NULL;
    CREATE INDEX files_unhashed ON files(id) WHERE cid IS NULL;
    CREATE TABLE dags (cid BLOB PRIMARY KEY, leaves BLOB NOT NULL);",
    ),
    // Finished downloads we pass on.
    M::up(
        "CREATE TABLE provided (path TEXT PRIMARY KEY, cid BLOB NOT NULL, size INTEGER NOT NULL, mtime INTEGER NOT NULL);
    CREATE INDEX provided_by_cid ON provided(cid);",
    ),
    // Folder nodes behind links: of our shares (`root`; gone with it, and visible as it is), of
    // others' folders we linked (`mine`), and of links we opened.
    M::up(
        "CREATE TABLE nodes (
        cid BLOB NOT NULL,
        block BLOB NOT NULL,
        root INTEGER REFERENCES roots(id) ON DELETE CASCADE,
        mine INTEGER NOT NULL
    );
    CREATE INDEX nodes_by_cid ON nodes(cid);
    CREATE INDEX nodes_by_root ON nodes(root);",
    ),
];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("index database: {0}")]
    Db(#[from] rusqlite::Error),
    #[error("index migration: {0}")]
    Migrate(#[from] rusqlite_migration::Error),
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("no such share")]
    UnknownRoot,
    #[error("invalid share: {0}")]
    BadRoot(String),
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Root {
    pub id: i64,
    /// The name peers see the share under.
    pub name: String,
    pub path: PathBuf,
    /// Everyone may see it; otherwise only buddies.
    pub public: bool,
}

/// What the asking peer may see: public shares always, buddies-only shares if it's a buddy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Access {
    pub buddy: bool,
}

impl Access {
    pub const PUBLIC: Access = Access { buddy: false };
    pub const ALL: Access = Access { buddy: true };
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScanStats {
    pub dirs: u64,
    pub files: u64,
    /// Entries that couldn't be read, or whose names aren't UTF-8.
    pub skipped: u64,
}

pub struct Index {
    path: PathBuf,
    db: Mutex<Connection>,
    /// Ticks after every scan: there may be files to hash.
    pub(crate) scanned: watch::Sender<u64>,
    /// Files still to hash.
    unhashed: watch::Sender<u64>,
}

/// A file to hash, and the size and mtime (seconds) it was indexed with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unhashed {
    pub id: i64,
    pub path: PathBuf,
    pub size: u64,
    pub mtime: u64,
}

/// Who has a file we can serve by its content id, on our side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub path: PathBuf,
    pub size: u64,
    pub mtime: u64,
    /// Only in shares for buddies: whoever gets it mustn't pass it on.
    pub restricted: bool,
}

/// A [`Cid`] as the index stores it.
fn cid_blob(cid: &Cid) -> [u8; 33] {
    let mut blob = [0; 33];
    blob[0] = cid.codec as u8;
    blob[1..].copy_from_slice(&cid.hash);
    blob
}

fn blob_cid(blob: &[u8]) -> Option<Cid> {
    let (codec, hash) = blob.split_first()?;
    let codec = if *codec == Codec::Raw as u8 { Codec::Raw } else { Codec::DagPb };
    Some(Cid { codec, hash: hash.try_into().ok()? })
}
fn open(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", true)?;
    conn.busy_timeout(std::time::Duration::from_secs(30))?;
    Ok(conn)
}

/// `(path, size, mtime)` rows of finished downloads.
fn provided(db: &Connection, sql: &str, params: impl rusqlite::Params) -> Result<Vec<(String, u64, u64)>> {
    let mut stmt = db.prepare_cached(sql)?;
    let rows = stmt.query_map(params, |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64, r.get::<_, i64>(2)? as u64)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn store_dag(tx: &Connection, dag: &Dag) -> Result<()> {
    if dag.root.codec == Codec::DagPb {
        tx.prepare_cached("INSERT OR IGNORE INTO dags (cid, leaves) VALUES (?1, ?2)")?.execute(params![cid_blob(&dag.root), dag.leaves.as_flattened()])?;
    }
    Ok(())
}

/// Whether the file at `path` is a regular file with this size and mtime (seconds).
pub fn unchanged(path: &Path, size: u64, mtime: u64) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file() && m.len() == size && mtime_secs(&m) as u64 == mtime)
}

fn now_millis() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

pub(crate) fn mtime_secs(meta: &std::fs::Metadata) -> i64 {
    meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_secs() as i64)
}

/// A search query as an FTS5 expression: every word must match (as a prefix), `-word` must not.
/// `None` without a word to look for.
pub fn fts_query(query: &str) -> Option<String> {
    let quote = |w: &str| format!("\"{}\"*", w.replace('"', "\"\""));
    let words: Vec<&str> = query.split_whitespace().collect();
    let wanted: Vec<String> = words.iter().filter(|w| !w.starts_with('-')).map(|w| quote(w)).collect();
    if wanted.is_empty() {
        return None;
    }
    let unwanted = words.iter().filter_map(|w| w.strip_prefix('-')).filter(|w| !w.is_empty()).map(|w| format!(" NOT {}", quote(w)));
    Some(wanted.join(" ") + &unwanted.collect::<String>())
}

impl Index {
    pub fn open(path: &Path) -> Result<Index> {
        let mut conn = open(path)?;
        Migrations::from_slice(MIGRATIONS).to_latest(&mut conn)?;
        let index = Index { path: path.to_owned(), db: Mutex::new(conn), scanned: watch::channel(0).0, unhashed: watch::channel(0).0 };
        index.count_unhashed()?;
        Ok(index)
    }

    fn count_unhashed(&self) -> Result<()> {
        let n: i64 = self.db().query_row("SELECT count(*) FROM files WHERE cid IS NULL", [], |r| r.get(0))?;
        self.unhashed.send_replace(n as u64);
        Ok(())
    }

    /// How many files still wait to be hashed.
    pub fn unhashed(&self) -> watch::Receiver<u64> {
        self.unhashed.subscribe()
    }

    /// Up to `limit` files without a content id, by id from after `after`.
    pub fn to_hash(&self, after: i64, limit: u32) -> Result<Vec<Unhashed>> {
        let rows: Vec<(i64, i64, i64)> = {
            let db = self.db();
            let mut stmt = db.prepare_cached("SELECT id, size, mtime FROM files WHERE cid IS NULL AND id > ?1 ORDER BY id LIMIT ?2")?;
            stmt.query_map(params![after, limit], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?.collect::<rusqlite::Result<_>>()?
        };
        // A file that's gone keeps its id here (with no path), so the caller gets past it.
        rows.into_iter()
            .map(|(id, size, mtime)| {
                let path = self.resolve(id as u64, Access::ALL)?.map(|(path, _, _)| path).unwrap_or_default();
                Ok(Unhashed { id, path, size: size as u64, mtime: mtime as u64 })
            })
            .collect()
    }

    /// Stores what hashing found, for files still as they were when it started. On a connection of
    /// its own: a scan in progress makes this wait, not browsing.
    pub fn store_hashes(&self, hashed: &[(Unhashed, Dag)]) -> Result<()> {
        let mut conn = open(&self.path)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (file, dag) in hashed {
            let set = tx
                .prepare_cached("UPDATE files SET cid = ?2 WHERE id = ?1 AND size = ?3 AND mtime = ?4")?
                .execute(params![file.id, cid_blob(&dag.root), file.size as i64, file.mtime as i64])?;
            if set > 0 {
                store_dag(&tx, dag)?;
            }
        }
        tx.commit()?;
        self.count_unhashed()
    }

    /// Forgets a content id whose file turned out to hold something else; a share is hashed again.
    pub fn forget_hash(&self, cid: &Cid) -> Result<()> {
        let conn = open(&self.path)?;
        conn.execute("UPDATE files SET cid = NULL WHERE cid = ?1", [cid_blob(cid)])?;
        conn.execute("DELETE FROM provided WHERE cid = ?1", [cid_blob(cid)])?;
        self.count_unhashed()?;
        self.scanned.send_modify(|n| *n += 1);
        Ok(())
    }

    /// The file with content `cid` that `access` may have, if it's still there unchanged.
    pub fn held(&self, cid: &Cid, access: Access) -> Result<Option<Held>> {
        // Public copies first: they carry no restriction.
        let ids: Vec<(i64, bool)> = {
            let db = self.db();
            let mut stmt = db.prepare_cached(
                "SELECT f.id, r.public FROM files f JOIN dirs d ON d.id = f.dir JOIN roots r ON r.id = d.root
                 WHERE f.cid = ?1 AND (r.public OR ?2) ORDER BY r.public DESC",
            )?;
            stmt.query_map(params![cid_blob(cid), access.buddy], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?
        };
        for (id, public) in ids {
            if let Some((path, size, mtime)) = self.resolve(id as u64, access)?
                && unchanged(&path, size, mtime)
            {
                return Ok(Some(Held { path, size, mtime, restricted: !public }));
            }
        }
        Ok(None)
    }

    /// Remembers a finished download, to pass it on for as long as it stays as it is.
    pub fn provide(&self, dag: &Dag, path: &Path) -> Result<()> {
        let meta = std::fs::metadata(path)?;
        let text = path.to_str().ok_or_else(|| Error::BadRoot(format!("{} isn't UTF-8", path.display())))?;
        let mut conn = open(&self.path)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("INSERT OR REPLACE INTO provided (path, cid, size, mtime) VALUES (?1, ?2, ?3, ?4)", params![text, cid_blob(&dag.root), meta.len() as i64, mtime_secs(&meta)])?;
        store_dag(&tx, dag)?;
        Ok(tx.commit()?)
    }

    /// The finished download with content `cid`, if it's still there unchanged.
    pub fn provided(&self, cid: &Cid) -> Result<Option<Held>> {
        let rows = provided(&self.db(), "SELECT path, size, mtime FROM provided WHERE cid = ?1", [cid_blob(cid)])?;
        Ok(rows.into_iter().find(|(path, size, mtime)| unchanged(Path::new(path), *size, *mtime)).map(|(path, size, mtime)| Held { path: path.into(), size, mtime, restricted: false }))
    }

    /// The share folder `dir` is in.
    pub fn root_of(&self, dir: u64) -> Result<Option<i64>> {
        Ok(self.db().query_row("SELECT root FROM dirs WHERE id = ?1", [dir as i64], |r| r.get(0)).optional()?)
    }

    /// Keeps the folder nodes of a link, for whoever opens it: of a share of ours (`root`), or
    /// not; `mine` if we made the link.
    pub fn store_nodes(&self, nodes: &[(Cid, Vec<u8>)], root: Option<i64>, mine: bool) -> Result<()> {
        let mut conn = open(&self.path)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (cid, block) in nodes {
            tx.prepare_cached(
                "INSERT INTO nodes (cid, block, root, mine) SELECT ?1, ?2, ?3, ?4
                 WHERE NOT EXISTS (SELECT 1 FROM nodes WHERE cid = ?1 AND root IS ?3 AND mine >= ?4)",
            )?
            .execute(params![cid_blob(cid), block, root, mine])?;
        }
        Ok(tx.commit()?)
    }

    /// A linked folder's node, and whether only buddies may have it. `pass_on`: also from links
    /// we only opened.
    pub fn node(&self, cid: &Cid, access: Access, pass_on: bool) -> Result<Option<(Vec<u8>, bool)>> {
        Ok(self
            .db()
            .prepare_cached(
                "SELECT n.block, n.root IS NOT NULL AND NOT r.public AS restricted FROM nodes n LEFT JOIN roots r ON r.id = n.root
                 WHERE n.cid = ?1 AND (n.root IS NULL OR r.public OR ?2) AND (n.mine OR ?3) ORDER BY restricted LIMIT 1",
            )?
            .query_row(params![cid_blob(cid), access.buddy, pass_on], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?)
    }

    /// The leaf hashes of a file of ours, 32 bytes each.
    pub fn leaves(&self, cid: &Cid) -> Result<Option<Vec<u8>>> {
        if cid.codec == Codec::Raw {
            return Ok(Some(cid.hash.to_vec()));
        }
        Ok(self.db().query_row("SELECT leaves FROM dags WHERE cid = ?1", [cid_blob(cid)], |r| r.get(0)).optional()?)
    }

    fn db(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.db.lock().expect("index lock poisoned")
    }

    /// Shares `path` under `name` (which peers see). Scan it to fill it in.
    pub fn add_root(&self, name: &str, path: &Path, public: bool) -> Result<Root> {
        if name.is_empty() || name.contains(['/', '\\']) || name.chars().any(char::is_control) {
            return Err(Error::BadRoot(format!("{name:?} can't name a share")));
        }
        let path = std::fs::canonicalize(path)?;
        let text = path.to_str().ok_or_else(|| Error::BadRoot(format!("{} isn't UTF-8", path.display())))?;
        let db = self.db();
        db.execute("INSERT INTO roots (name, path, public) VALUES (?1, ?2, ?3)", params![name, text, public])
            .map_err(|e| match e {
                rusqlite::Error::SqliteFailure(f, _) if f.code == rusqlite::ErrorCode::ConstraintViolation => {
                    Error::BadRoot(format!("a share is already called {name}"))
                }
                e => e.into(),
            })?;
        let id = db.last_insert_rowid();
        db.execute("INSERT INTO dirs (root, parent, name, path, seen) VALUES (?1, NULL, ?2, ?2, 0)", params![id, name])?;
        db.execute("UPDATE roots SET dir = ?1 WHERE id = ?2", params![db.last_insert_rowid(), id])?;
        Ok(Root { id, name: name.into(), path, public })
    }

    pub fn remove_root(&self, id: i64) -> Result<()> {
        let db = self.db();
        // Files first: the trigger keeps the full-text index in step.
        db.execute("DELETE FROM files WHERE dir IN (SELECT id FROM dirs WHERE root = ?1)", [id])?;
        if db.execute("DELETE FROM roots WHERE id = ?1", [id])? == 0 {
            return Err(Error::UnknownRoot);
        }
        Ok(())
    }

    pub fn set_public(&self, id: i64, public: bool) -> Result<()> {
        match self.db().execute("UPDATE roots SET public = ?1 WHERE id = ?2", params![public, id])? {
            0 => Err(Error::UnknownRoot),
            _ => Ok(()),
        }
    }

    pub fn roots(&self) -> Result<Vec<Root>> {
        let db = self.db();
        let mut stmt = db.prepare("SELECT id, name, path, public FROM roots ORDER BY name")?;
        let rows = stmt.query_map([], |r| Ok(Root { id: r.get(0)?, name: r.get(1)?, path: PathBuf::from(r.get::<_, String>(2)?), public: r.get(3)? }))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Walks a share recursively and brings its part of the index up to date. `progress` hears
    /// the number of files seen so far, every 10 000.
    pub fn scan(&self, root: i64, mut progress: impl FnMut(u64)) -> Result<ScanStats> {
        let root = self.roots()?.into_iter().find(|r| r.id == root).ok_or(Error::UnknownRoot)?;
        let scan_id = now_millis();
        let mut conn = open(&self.path)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let root_dir: i64 = tx.query_row("SELECT dir FROM roots WHERE id = ?1", [root.id], |r| r.get(0))?;
        tx.execute("UPDATE dirs SET seen = ?1 WHERE id = ?2", params![scan_id, root_dir])?;
        let mut stats = ScanStats::default();
        let mut dirs: HashMap<PathBuf, (i64, String)> = HashMap::from([(root.path.clone(), (root_dir, root.name.clone()))]);
        {
            let mut upsert_dir = tx.prepare_cached(
                "INSERT INTO dirs (root, parent, name, path, seen) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (parent, name) DO UPDATE SET seen = excluded.seen RETURNING id",
            )?;
            let mut find_file = tx.prepare_cached("SELECT id FROM files WHERE dir = ?1 AND name = ?2")?;
            let mut touch_file = tx.prepare_cached(
                "UPDATE files SET cid = iif(size = ?2 AND mtime = ?3, cid, NULL), size = ?2, mtime = ?3, seen = ?4 WHERE id = ?1",
            )?;
            let mut add_file = tx.prepare_cached("INSERT INTO files (dir, name, size, mtime, seen) VALUES (?1, ?2, ?3, ?4, ?5)")?;
            let mut add_fts = tx.prepare_cached("INSERT INTO files_fts (rowid, path) VALUES (?1, ?2)")?;
            let walk = jwalk::WalkDir::new(&root.path).skip_hidden(false).follow_links(false).sort(false).min_depth(1);
            for entry in walk {
                let Ok(entry) = entry else {
                    stats.skipped += 1;
                    continue;
                };
                let kind = entry.file_type();
                // ponytail: names that aren't UTF-8 are skipped; store OS bytes if users miss them.
                let (Some(name), Some((parent, parent_path))) = (entry.file_name().to_str(), dirs.get(entry.parent_path()).cloned()) else {
                    stats.skipped += 1;
                    continue;
                };
                if kind.is_dir() {
                    let path = format!("{parent_path}/{name}");
                    let id: i64 = upsert_dir.query_row(params![root.id, parent, name, path, scan_id], |r| r.get(0))?;
                    dirs.insert(entry.path(), (id, path));
                    stats.dirs += 1;
                } else if kind.is_file() {
                    let Ok(meta) = entry.metadata() else {
                        stats.skipped += 1;
                        continue;
                    };
                    let (size, mtime) = (meta.len() as i64, mtime_secs(&meta));
                    let known: Option<i64> = find_file.query_row(params![parent, name], |r| r.get(0)).optional()?;
                    match known {
                        Some(id) => drop(touch_file.execute(params![id, size, mtime, scan_id])?),
                        None => {
                            add_file.execute(params![parent, name, size, mtime, scan_id])?;
                            add_fts.execute(params![tx.last_insert_rowid(), format!("{parent_path}/{name}")])?;
                        }
                    }
                    stats.files += 1;
                    if stats.files % 10_000 == 0 {
                        progress(stats.files);
                    }
                }
                // Symlinks, sockets and the like aren't shared.
            }
        }
        tx.execute("DELETE FROM files WHERE seen < ?1 AND dir IN (SELECT id FROM dirs WHERE root = ?2)", params![scan_id, root.id])?;
        tx.execute("DELETE FROM dirs WHERE root = ?1 AND seen < ?2", params![root.id, scan_id])?;
        for (path, size, mtime) in provided(&tx, "SELECT path, size, mtime FROM provided", [])? {
            if !unchanged(Path::new(&path), size, mtime) {
                tx.execute("DELETE FROM provided WHERE path = ?1", [path])?;
            }
        }
        tx.execute(
            "DELETE FROM dags WHERE NOT EXISTS (SELECT 1 FROM files WHERE files.cid = dags.cid)
             AND NOT EXISTS (SELECT 1 FROM provided WHERE provided.cid = dags.cid)",
            [],
        )?;
        tx.commit()?;
        self.count_unhashed()?;
        self.scanned.send_modify(|n| *n += 1);
        progress(stats.files);
        Ok(stats)
    }

    /// Files and bytes in shares `access` may see: what the directory entry advertises.
    pub fn totals(&self, access: Access) -> Result<(u64, u64)> {
        Ok(self.db().query_row(
            "SELECT count(*), coalesce(sum(f.size), 0) FROM files f JOIN dirs d ON d.id = f.dir JOIN roots r ON r.id = d.root WHERE r.public OR ?1",
            [access.buddy],
            |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64)),
        )?)
    }

    /// Whether folder `dir` is in a share for buddies.
    pub fn restricted(&self, dir: u64) -> Result<bool> {
        let public: Option<bool> = self.db().query_row("SELECT r.public FROM dirs d JOIN roots r ON r.id = d.root WHERE d.id = ?1", [dir as i64], |r| r.get(0)).optional()?;
        Ok(public == Some(false))
    }

    /// One page of a folder: subfolders, then files, by name, from `offset`. Folder 0 lists the
    /// shares. `None` for folders that don't exist or that `access` may not see.
    pub fn list_dir(&self, dir: u64, access: Access, offset: u32, limit: u32) -> Result<Option<DirPage>> {
        let limit = limit.clamp(1, PAGE) as i64;
        let db = self.db();
        if dir == 0 {
            let mut stmt = db.prepare("SELECT dir, name FROM roots WHERE public OR ?1 ORDER BY name LIMIT ?2 OFFSET ?3")?;
            let dirs = stmt
                .query_map(params![access.buddy, limit + 1, offset], |r| Ok(DirInfo { id: r.get::<_, i64>(0)? as u64, name: r.get(1)? }))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            return Ok(Some(page(0, String::new(), dirs, Vec::new(), offset, limit)));
        }
        let visible: Option<String> = db
            .query_row("SELECT d.path FROM dirs d JOIN roots r ON r.id = d.root WHERE d.id = ?1 AND (r.public OR ?2)", params![dir as i64, access.buddy], |r| r.get(0))
            .optional()?;
        let Some(path) = visible else { return Ok(None) };
        let subdirs: i64 = db.query_row("SELECT count(*) FROM dirs WHERE parent = ?1", [dir as i64], |r| r.get(0))?;
        let offset_i = offset as i64;
        let mut dirs = Vec::new();
        if offset_i < subdirs {
            let mut stmt = db.prepare_cached("SELECT id, name FROM dirs WHERE parent = ?1 ORDER BY name LIMIT ?2 OFFSET ?3")?;
            dirs = stmt.query_map(params![dir as i64, limit + 1, offset_i], |r| Ok(DirInfo { id: r.get::<_, i64>(0)? as u64, name: r.get(1)? }))?.collect::<rusqlite::Result<_>>()?;
        }
        let room = limit + 1 - dirs.len() as i64;
        let mut files = Vec::new();
        if room > 0 {
            let mut stmt = db.prepare_cached("SELECT id, name, size, mtime, cid FROM files WHERE dir = ?1 ORDER BY name LIMIT ?2 OFFSET ?3")?;
            files = stmt.query_map(params![dir as i64, room, (offset_i - subdirs).max(0)], file_info)?.collect::<rusqlite::Result<_>>()?;
        }
        Ok(Some(page(dir, path, dirs, files, offset, limit)))
    }

    /// Files whose paths match `query` (see [`fts_query`]), in shares `access` may see.
    pub fn search(&self, query: &str, access: Access, limit: u32) -> Result<Vec<Hit>> {
        let Some(expr) = fts_query(query) else { return Ok(Vec::new()) };
        let db = self.db();
        let mut stmt = db.prepare_cached(
            "SELECT f.id, f.name, f.size, f.mtime, f.cid, d.id, d.path FROM files_fts
             JOIN files f ON f.id = files_fts.rowid JOIN dirs d ON d.id = f.dir JOIN roots r ON r.id = d.root
             WHERE files_fts MATCH ?1 AND (r.public OR ?2) LIMIT ?3",
        )?;
        let hits = stmt.query_map(params![expr, access.buddy, limit.min(PAGE)], |r| {
            Ok(Hit { file: file_info(r)?, dir: r.get::<_, i64>(5)? as u64, path: r.get(6)? })
        })?;
        Ok(hits.collect::<rusqlite::Result<_>>()?)
    }

    /// Every file under folder `dir`, recursively, with paths relative to it: for downloading a
    /// folder whole. Paged by `offset` like [`Index::list_dir`]; the order is stable.
    pub fn walk(&self, dir: u64, access: Access, offset: u32, limit: u32) -> Result<Option<(Vec<WalkEntry>, Option<u32>)>> {
        let limit = limit.clamp(1, PAGE) as i64;
        let db = self.db();
        let base: Option<String> = db
            .query_row("SELECT d.path FROM dirs d JOIN roots r ON r.id = d.root WHERE d.id = ?1 AND (r.public OR ?2)", params![dir as i64, access.buddy], |r| r.get(0))
            .optional()?;
        let Some(base) = base else { return Ok(None) };
        let mut stmt = db.prepare_cached(
            "WITH RECURSIVE tree(id) AS (SELECT ?1 UNION ALL SELECT d.id FROM dirs d JOIN tree t ON d.parent = t.id)
             SELECT f.id, f.name, f.size, f.mtime, f.cid, d.path FROM tree JOIN dirs d ON d.id = tree.id JOIN files f ON f.dir = d.id
             ORDER BY f.id LIMIT ?2 OFFSET ?3",
        )?;
        let strip = base.len() + 1;
        let mut entries: Vec<WalkEntry> = stmt
            .query_map(params![dir as i64, limit + 1, offset], |r| {
                let file = file_info(r)?;
                let dir_path: String = r.get(5)?;
                let rel = dir_path.get(strip..).map_or(file.name.clone(), |sub| format!("{sub}/{}", file.name));
                Ok(WalkEntry { path: rel, file })
            })?
            .collect::<rusqlite::Result<_>>()?;
        let next = (entries.len() as i64 > limit).then(|| offset + limit as u32);
        entries.truncate(limit as usize);
        Ok(Some((entries, next)))
    }

    /// The file behind `id` on disk, if `access` may see it and it is still a regular file inside
    /// its share (not swapped for a symlink since the scan): `(path, size, mtime)` as indexed.
    pub fn resolve(&self, id: u64, access: Access) -> Result<Option<(PathBuf, u64, u64)>> {
        let found: Option<(String, i64, i64, String, String, String)> = self
            .db()
            .query_row(
                "SELECT f.name, f.size, f.mtime, d.path, r.name, r.path FROM files f JOIN dirs d ON d.id = f.dir JOIN roots r ON r.id = d.root
                 WHERE f.id = ?1 AND (r.public OR ?2)",
                params![id as i64, access.buddy],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()?;
        let Some((name, size, mtime, dir_path, root_name, root_path)) = found else { return Ok(None) };
        let root = PathBuf::from(root_path);
        let mut path = root.clone();
        for part in dir_path.strip_prefix(&root_name).unwrap_or_default().split('/').filter(|p| !p.is_empty()) {
            path.push(part);
        }
        path.push(&name);
        // Names came from the file system, but check anyway: one component each, no `..`.
        if !path.strip_prefix(&root).is_ok_and(|rel| rel.components().all(|c| matches!(c, Component::Normal(_)))) {
            return Ok(None);
        }
        let real = match (std::fs::symlink_metadata(&path), std::fs::canonicalize(&path)) {
            (Ok(meta), Ok(real)) if meta.is_file() => real,
            _ => return Ok(None),
        };
        Ok(real.starts_with(&root).then_some((real, size as u64, mtime as u64)))
    }
}

fn file_info(r: &rusqlite::Row<'_>) -> rusqlite::Result<FileInfo> {
    let cid = r.get_ref(4)?.as_blob_or_null()?.and_then(blob_cid);
    Ok(FileInfo { id: r.get::<_, i64>(0)? as u64, name: r.get(1)?, size: r.get::<_, i64>(2)? as u64, mtime: r.get::<_, i64>(3)? as u64, cid })
}

/// A page from rows fetched with one more than `limit`: that extra one says there is a next page.
fn page(dir: u64, path: String, mut dirs: Vec<DirInfo>, mut files: Vec<FileInfo>, offset: u32, limit: i64) -> DirPage {
    let more = (dirs.len() + files.len()) as i64 > limit;
    if more && files.pop().is_none() {
        dirs.pop();
    }
    let next = more.then(|| offset + (dirs.len() + files.len()) as u32);
    DirPage { dir, path, dirs, files, next }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, bytes: &[u8]) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }

    fn setup() -> (tempfile::TempDir, Index, Root, Root) {
        let tmp = tempfile::tempdir().unwrap();
        let music = tmp.path().join("music");
        write(&music.join("Pink Floyd/The Wall/01 In the Flesh.flac"), b"aaaa");
        write(&music.join("Pink Floyd/The Wall/02 Thin Ice.flac"), b"bb");
        write(&music.join("Pink Floyd/Live/01 Echoes.flac"), b"c");
        write(&music.join("Björk/Homogenic/Jóga.mp3"), b"dddd");
        write(&music.join(".hidden/x.txt"), b"h");
        let private = tmp.path().join("private");
        write(&private.join("diary/notes.txt"), b"secret");
        let index = Index::open(&tmp.path().join("index.db")).unwrap();
        let m = index.add_root("Music", &music, true).unwrap();
        let p = index.add_root("Private", &private, false).unwrap();
        index.scan(m.id, |_| {}).unwrap();
        index.scan(p.id, |_| {}).unwrap();
        (tmp, index, m, p)
    }

    #[test]
    fn queries_match_every_word_and_exclude_minus_words() {
        assert_eq!(fts_query("pink floyd -live").unwrap(), "\"pink\"* \"floyd\"* NOT \"live\"*");
        assert_eq!(fts_query("a\"b").unwrap(), "\"a\"\"b\"*");
        assert_eq!(fts_query("-only -minus"), None);
        assert_eq!(fts_query("   "), None);
    }

    #[test]
    fn shares_are_browsed_searched_and_resolved_within_their_visibility() {
        let (_tmp, index, music, _private) = setup();
        assert_eq!(index.totals(Access::PUBLIC).unwrap(), (5, 12));
        assert_eq!(index.totals(Access::ALL).unwrap(), (6, 18));

        let top = index.list_dir(0, Access::PUBLIC, 0, 100).unwrap().unwrap();
        assert_eq!(top.dirs.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["Music"]);
        let top_all = index.list_dir(0, Access::ALL, 0, 100).unwrap().unwrap();
        assert_eq!(top_all.dirs.len(), 2);

        let root = index.list_dir(top.dirs[0].id, Access::PUBLIC, 0, 100).unwrap().unwrap();
        assert_eq!(root.path, "Music");
        assert_eq!(root.dirs.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), [".hidden", "Björk", "Pink Floyd"]);

        let hits = index.search("pink floyd -live", Access::PUBLIC, 100).unwrap();
        let mut names: Vec<&str> = hits.iter().map(|h| h.file.name.as_str()).collect();
        names.sort();
        assert_eq!(names, ["01 In the Flesh.flac", "02 Thin Ice.flac"]);
        assert_eq!(hits[0].path, "Music/Pink Floyd/The Wall");
        assert_eq!(index.search("joga", Access::PUBLIC, 10).unwrap().len(), 1, "diacritics fold");
        assert!(index.search("notes", Access::PUBLIC, 10).unwrap().is_empty(), "buddies only");
        assert_eq!(index.search("notes", Access::ALL, 10).unwrap().len(), 1);

        let (path, size, _) = index.resolve(hits[0].file.id, Access::PUBLIC).unwrap().unwrap();
        assert!(path.starts_with(&music.path) && path.is_file());
        assert_eq!(size, std::fs::metadata(&path).unwrap().len());
        let secret = index.search("notes", Access::ALL, 10).unwrap()[0].file.id;
        assert!(index.resolve(secret, Access::PUBLIC).unwrap().is_none());
        assert!(index.resolve(999_999, Access::ALL).unwrap().is_none());

        // A whole folder, recursively, with relative paths.
        let floyd = root.dirs.iter().find(|d| d.name == "Pink Floyd").unwrap().id;
        let (all, next) = index.walk(floyd, Access::PUBLIC, 0, 100).unwrap().unwrap();
        let mut rel: Vec<&str> = all.iter().map(|w| w.path.as_str()).collect();
        rel.sort();
        assert_eq!(rel, ["Live/01 Echoes.flac", "The Wall/01 In the Flesh.flac", "The Wall/02 Thin Ice.flac"]);
        assert_eq!(next, None);
        let (first, next) = index.walk(floyd, Access::PUBLIC, 0, 2).unwrap().unwrap();
        let (rest, end) = index.walk(floyd, Access::PUBLIC, next.unwrap(), 2).unwrap().unwrap();
        assert_eq!((first.len(), rest.len(), end), (2, 1, None));
    }

    #[test]
    fn rescans_pick_up_changes_and_drop_what_is_gone() {
        let (tmp, index, music, _) = setup();
        let music_dir = tmp.path().join("music");
        std::fs::remove_dir_all(music_dir.join("Pink Floyd/Live")).unwrap();
        write(&music_dir.join("Björk/Homogenic/Jóga.mp3"), b"longer now");
        write(&music_dir.join("New/track.ogg"), b"n");
        let id_before = index.search("thin ice", Access::PUBLIC, 1).unwrap()[0].file.id;
        index.scan(music.id, |_| {}).unwrap();
        assert!(index.search("echoes", Access::PUBLIC, 10).unwrap().is_empty());
        assert_eq!(index.search("track", Access::PUBLIC, 10).unwrap().len(), 1);
        assert_eq!(index.search("joga", Access::PUBLIC, 10).unwrap()[0].file.size, 10);
        assert_eq!(index.search("thin ice", Access::PUBLIC, 1).unwrap()[0].file.id, id_before, "unchanged files keep their id");

        index.remove_root(music.id).unwrap();
        assert!(index.search("track", Access::ALL, 10).unwrap().is_empty());
        assert_eq!(index.totals(Access::ALL).unwrap(), (1, 6));
    }

    #[test]
    fn hashed_files_are_found_by_content_until_they_change() {
        let (tmp, index, music, private) = setup();
        assert_eq!(*index.unhashed().borrow(), 6);
        crate::hash::pass(&index, |_| true);
        assert_eq!(*index.unhashed().borrow(), 0);
        let hit = index.search("thin ice", Access::PUBLIC, 1).unwrap().remove(0);
        let cid = hit.file.cid.expect("hashed");
        let held = index.held(&cid, Access::PUBLIC).unwrap().unwrap();
        assert_eq!((std::fs::read(&held.path).unwrap(), held.restricted), (b"bb".to_vec(), false));

        // Buddies-only content is there for buddies, and marked so; a public copy lifts that.
        let secret = index.search("notes", Access::ALL, 1).unwrap()[0].file.cid.unwrap();
        assert!(index.held(&secret, Access::PUBLIC).unwrap().is_none());
        assert!(index.held(&secret, Access::ALL).unwrap().unwrap().restricted);
        write(&tmp.path().join("music/copy.txt"), b"secret");
        index.scan(music.id, |_| {}).unwrap();
        assert_eq!(index.search("thin ice", Access::PUBLIC, 1).unwrap()[0].file.cid, Some(cid), "a rescan keeps ids of unchanged files");
        crate::hash::pass(&index, |_| true);
        assert!(!index.held(&secret, Access::ALL).unwrap().unwrap().restricted);

        // A changed file isn't served, and the next scan drops its id.
        write(&held.path, b"changed");
        assert!(index.held(&cid, Access::PUBLIC).unwrap().is_none());
        index.scan(music.id, |_| {}).unwrap();
        assert_eq!(*index.unhashed().borrow(), 1);

        // Leaves go with the last file that has them.
        write(&tmp.path().join("private/big.bin"), &vec![1; crate::dag::BLOCK + 1]);
        index.scan(private.id, |_| {}).unwrap();
        crate::hash::pass(&index, |_| true);
        let big = index.search("big", Access::ALL, 1).unwrap()[0].file.cid.unwrap();
        assert_eq!(index.leaves(&big).unwrap().unwrap().len(), 64);
        std::fs::remove_file(tmp.path().join("private/big.bin")).unwrap();
        index.scan(private.id, |_| {}).unwrap();
        assert!(index.leaves(&big).unwrap().is_none());
    }

    #[test]
    fn pages_cover_folders_then_files() {
        let tmp = tempfile::tempdir().unwrap();
        for i in 0..5 {
            std::fs::create_dir_all(tmp.path().join(format!("s/d{i}"))).unwrap();
            write(&tmp.path().join(format!("s/f{i}")), b"x");
        }
        let index = Index::open(&tmp.path().join("i.db")).unwrap();
        let root = index.add_root("S", &tmp.path().join("s"), true).unwrap();
        index.scan(root.id, |_| {}).unwrap();
        let dir = index.list_dir(0, Access::PUBLIC, 0, 10).unwrap().unwrap().dirs[0].id;
        let mut seen = Vec::new();
        let mut offset = Some(0);
        while let Some(o) = offset {
            let page = index.list_dir(dir, Access::PUBLIC, o, 3).unwrap().unwrap();
            seen.extend(page.dirs.iter().map(|d| d.name.clone()));
            seen.extend(page.files.iter().map(|f| f.name.clone()));
            offset = page.next;
        }
        assert_eq!(seen, ["d0", "d1", "d2", "d3", "d4", "f0", "f1", "f2", "f3", "f4"]);
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_are_not_followed_or_served() {
        let tmp = tempfile::tempdir().unwrap();
        write(&tmp.path().join("outside/secret.txt"), b"s");
        write(&tmp.path().join("share/ok.txt"), b"o");
        std::os::unix::fs::symlink(tmp.path().join("outside"), tmp.path().join("share/link")).unwrap();
        let index = Index::open(&tmp.path().join("i.db")).unwrap();
        let root = index.add_root("S", &tmp.path().join("share"), true).unwrap();
        index.scan(root.id, |_| {}).unwrap();
        assert!(index.search("secret", Access::ALL, 10).unwrap().is_empty());
        // A file swapped for a symlink after the scan isn't served.
        let ok = index.search("ok", Access::ALL, 10).unwrap()[0].file.id;
        std::fs::remove_file(tmp.path().join("share/ok.txt")).unwrap();
        std::os::unix::fs::symlink(tmp.path().join("outside/secret.txt"), tmp.path().join("share/ok.txt")).unwrap();
        assert!(index.resolve(ok, Access::ALL).unwrap().is_none());
    }
}
