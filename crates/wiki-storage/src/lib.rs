mod files;
mod mutations;
mod recovery;
mod search;
mod sync;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Params, Row, params, params_from_iter};
use serde::Serialize;
use serde_json::{Value, json};

pub use files::{normalize_newlines, parse_tags, slugify, write_text_atomic};
pub use mutations::DocumentSourceMissing;
pub use recovery::{RebuildStats, rebuild_databases};
pub use sync::SyncStats;
pub use wiki_language::casefold;

use files::{DataPaths, acquire_data_lock, read_text_normalized};

const SELECT_DOCUMENTS: &str =
    "SELECT id, title, slug, file_path, meta_json, created_at, updated_at,
    content_mtime_ns, content_size FROM docs";
const DOCUMENT_ORDER: &str = "ORDER BY updated_at DESC, title COLLATE NOCASE";
const IN_CHUNK_SIZE: usize = 400;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct References {
    pub links: Vec<String>,
    pub templates: Vec<String>,
}

#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct Document {
    pub id: i64,
    pub title: String,
    pub slug: String,
    pub file_path: String,
    pub meta_json: String,
    pub created_at: String,
    pub updated_at: String,
    pub content_mtime_ns: i64,
    pub content_size: i64,
    pub tags: Vec<String>,
    pub meta: Value,
    pub references: References,
}

#[derive(Clone, Debug, Serialize)]
pub struct DocumentSummary {
    pub id: i64,
    pub title: String,
    pub slug: String,
    pub created_at: String,
    pub updated_at: String,
    pub tags: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TagDocument {
    pub id: i64,
    pub title: String,
    pub slug: String,
    pub created_at: Option<String>,
    pub updated_at: String,
    pub tags: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TagSummary {
    pub name: String,
    pub document_count: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct Backlink {
    pub id: i64,
    pub title: String,
    pub slug: String,
    pub updated_at: String,
    pub reasons: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SearchHit {
    pub title: String,
    pub slug: String,
    pub created_at: String,
    pub updated_at: String,
    pub tags: Vec<String>,
    pub excerpt: String,
    pub matched_tags: Vec<String>,
    #[serde(skip)]
    excerpt_html: Option<String>,
}

impl SearchHit {
    pub fn html_excerpt(&self) -> &str {
        self.excerpt_html.as_deref().unwrap_or(&self.excerpt)
    }
}

pub struct WikiStore {
    // Close the connections before dropping the directory lock.
    db: Mutex<WikiDb>,
    _lock: File,
}

pub struct WikiDb {
    pub data_dir: PathBuf,
    pub main: Connection,
    pub fts: Connection,
    pub token: Connection,
    paths: DataPaths,
    indexes_dirty: bool,
}

impl WikiStore {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self> {
        let paths = DataPaths::new(data_dir)?;
        let lock = acquire_data_lock(&paths.root)?;
        paths.init()?;
        let interrupted = recovery::recover_database_swap(&paths)?;
        if interrupted {
            recovery::rebuild_locked(&paths, true)?;
        }
        let open_and_sync = || -> Result<WikiDb> {
            let mut db = WikiDb::open(paths.clone())?;
            db.recover_document_mutation()?;
            db.sync()?;
            db.indexes_dirty = false;
            Ok(db)
        };
        let mut db = match open_and_sync() {
            Ok(db) => db,
            Err(error) if is_recoverable_startup_error(&error) => {
                if paths.document_journal().exists() {
                    return Err(
                        error.context("cannot rebuild while a document mutation needs recovery")
                    );
                }
                eprintln!("[SYNC] database recovery requested: {error:#}");
                recovery::rebuild_locked(&paths, true).with_context(|| {
                    format!("startup sync failed and DB fix did not complete: {error:#}")
                })?;
                open_and_sync()?
            }
            Err(error) => return Err(error),
        };
        db.ensure_default_home()?;
        Ok(Self {
            db: Mutex::new(db),
            _lock: lock,
        })
    }

    pub fn read<T>(&self, work: impl FnOnce(&WikiDb) -> Result<T>) -> Result<T> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("wiki database worker stopped"))?;
        work(&db)
    }

    pub fn write<T>(&self, work: impl FnOnce(&mut WikiDb) -> Result<T>) -> Result<T> {
        let mut db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("wiki database worker stopped"))?;
        db.recover_document_mutation()?;
        if db.indexes_dirty {
            db.recover_derived_indexes()?;
            db.indexes_dirty = false;
        }
        work(&mut db)
    }
}

fn is_recoverable_startup_error(error: &anyhow::Error) -> bool {
    if error.is::<sync::SevereDivergence>() {
        return true;
    }
    // Lock, disk, permissions, and transient I/O errors should never trigger
    // database replacement. Invalid on-disk SQLite objects can be rebuilt.
    matches!(
        error
            .downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code),
        Some(
            rusqlite::ErrorCode::DatabaseCorrupt
                | rusqlite::ErrorCode::NotADatabase
                | rusqlite::ErrorCode::Unknown
        )
    )
}

impl WikiDb {
    fn open(paths: DataPaths) -> Result<Self> {
        Self::open_at(paths.clone(), &paths.databases())
    }

    fn open_at(paths: DataPaths, databases: &[PathBuf; 3]) -> Result<Self> {
        let main = connect(&databases[0], true)?;
        let fts = connect(&databases[1], false)?;
        let token = connect(&databases[2], false)?;
        let db = Self {
            data_dir: paths.root.clone(),
            main,
            fts,
            token,
            paths,
            indexes_dirty: false,
        };
        for connection in [&db.main, &db.fts, &db.token] {
            connection
                .execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 1000;")?;
        }
        db.init_main()?;
        db.fts.execute_batch(
            "CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts USING fts5(title, content);
             CREATE TABLE IF NOT EXISTS fts_index_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
        )?;
        wiki_language::ensure_language_token_tables(&db.token)?;
        Ok(db)
    }

    fn init_main(&self) -> Result<()> {
        let tx = self.main.unchecked_transaction()?;
        let references_exist: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'doc_references')",
            [],
            |row| row.get(0),
        )?;
        tx.execute_batch(include_str!("schema.sql"))?;
        let columns = query_all(&tx, "PRAGMA table_info(docs)", [], |row| {
            row.get::<_, String>(1)
        })?;
        for (column, declaration) in [
            ("content_mtime_ns", "INTEGER NOT NULL DEFAULT 0"),
            ("content_size", "INTEGER NOT NULL DEFAULT -1"),
        ] {
            if !columns.iter().any(|name| name == column) {
                tx.execute_batch(&format!(
                    "ALTER TABLE docs ADD COLUMN {column} {declaration}"
                ))?;
            }
        }
        if get_meta(&tx, "file_state_v1")?.is_none() {
            let mut stmt = tx.prepare("SELECT id, slug FROM docs")?;
            let mut rows = stmt.query([])?;
            let mut update = tx.prepare_cached(
                "UPDATE docs SET content_mtime_ns = ?, content_size = ? WHERE id = ?",
            )?;
            while let Some(row) = rows.next()? {
                let slug: String = row.get(1)?;
                if let Ok(state) = self
                    .paths
                    .document(&slug)
                    .and_then(|path| files::file_state(&path))
                {
                    update.execute(params![state.mtime_ns, state.size, row.get::<_, i64>(0)?])?;
                }
            }
            set_meta(&tx, "file_state_v1", "1")?;
        }
        if !references_exist {
            let mut statement = tx.prepare("SELECT id, slug FROM docs")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let slug: String = row.get(1)?;
                let references = match self.read_document_if_exists(&slug)? {
                    Some(content) => files::extract_references(&content),
                    None => {
                        files::sidecar_references(&self.paths.load_sidecar(&slug)["references"])
                    }
                };
                self.set_doc_references(row.get(0)?, &references)?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn read_document(&self, slug: &str) -> Result<String> {
        Ok(self.read_document_if_exists(slug)?.unwrap_or_default())
    }

    pub fn read_document_if_exists(&self, slug: &str) -> Result<Option<String>> {
        let path = self.paths.document(slug)?;
        read_text_normalized(&path)
    }

    pub fn total_docs(&self) -> Result<i64> {
        Ok(self
            .main
            .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))?)
    }

    pub fn fetch_doc(&self, slug: &str) -> Result<Option<Document>> {
        let mut row = self
            .main
            .prepare_cached(&format!("{SELECT_DOCUMENTS} WHERE slug = ?"))?
            .query_row([slug], document_row)
            .optional()?;
        if let Some(doc) = &mut row {
            doc.tags = self.document_tags(doc.id)?;
            doc.references = self.document_references(doc.id)?;
        }
        Ok(row)
    }

    pub fn list_docs(&self, limit: Option<i64>, offset: i64) -> Result<Vec<DocumentSummary>> {
        let mut docs = query_all(
            &self.main,
            &format!(
                "SELECT id, title, slug, created_at, updated_at FROM docs {DOCUMENT_ORDER} LIMIT ? OFFSET ?"
            ),
            params![
                limit.map(|limit| limit.clamp(1, 1000)).unwrap_or(-1),
                offset.max(0)
            ],
            summary_row,
        )?;
        let ids = docs.iter().map(|doc| doc.id).collect::<Vec<_>>();
        let mut tags = self.document_tags_by_id(&ids)?;
        for doc in &mut docs {
            doc.tags = tags.remove(&doc.id).unwrap_or_default();
        }
        Ok(docs)
    }

    pub fn docs_by_tag(&self, tag: &str) -> Result<Vec<TagDocument>> {
        let mut docs = query_all(
            &self.main,
            "SELECT d.id, d.title, d.slug, d.updated_at FROM docs d
             JOIN doc_tags dt ON dt.doc_id = d.id JOIN tags t ON t.id = dt.tag_id
             WHERE t.name = ? COLLATE NOCASE ORDER BY d.updated_at DESC, d.title COLLATE NOCASE",
            [tag],
            |row| {
                Ok(TagDocument {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    slug: row.get(2)?,
                    updated_at: row.get(3)?,
                    created_at: None,
                    tags: Vec::new(),
                })
            },
        )?;
        let ids = docs.iter().map(|doc| doc.id).collect::<Vec<_>>();
        let mut tags = self.document_tags_by_id(&ids)?;
        for doc in &mut docs {
            doc.tags = tags.remove(&doc.id).unwrap_or_default();
        }
        Ok(docs)
    }

    pub fn list_tags(&self) -> Result<Vec<TagSummary>> {
        Ok(query_all(
            &self.main,
            "SELECT t.name, COUNT(dt.doc_id) FROM tags t LEFT JOIN doc_tags dt ON dt.tag_id = t.id
             GROUP BY t.id, t.name ORDER BY t.name COLLATE NOCASE",
            [],
            |row| {
                Ok(TagSummary {
                    name: row.get(0)?,
                    document_count: row.get(1)?,
                })
            },
        )?)
    }

    pub fn find_backlinks(&self, target_slug: &str) -> Result<Vec<Backlink>> {
        let title: Option<String> = self
            .main
            .prepare_cached("SELECT title FROM docs WHERE slug = ?")?
            .query_row([target_slug], |row| row.get(0))
            .optional()?;
        let Some(title) = title else {
            return Ok(Vec::new());
        };
        Ok(query_all(
            &self.main,
            "WITH matched_refs AS (
                 SELECT source_doc_id, ref_type FROM doc_references WHERE target_title_key = ?
                 UNION ALL
                 SELECT source_doc_id, ref_type FROM doc_references WHERE target_slug_key = ?
             )
             SELECT d.id, d.title, d.slug, d.updated_at,
               MAX(CASE WHEN r.ref_type = 'link' THEN 1 ELSE 0 END),
               MAX(CASE WHEN r.ref_type = 'template' THEN 1 ELSE 0 END)
             FROM matched_refs r JOIN docs d ON d.id = r.source_doc_id
             WHERE d.slug != ? GROUP BY d.id, d.title, d.slug, d.updated_at
             ORDER BY d.updated_at DESC, d.title COLLATE NOCASE",
            params![files::reference_key(&title), target_slug, target_slug],
            |row| {
                let mut reasons = Vec::with_capacity(2);
                if row.get::<_, bool>(4)? {
                    reasons.push("link".to_owned());
                }
                if row.get::<_, bool>(5)? {
                    reasons.push("template".to_owned());
                }
                Ok(Backlink {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    slug: row.get(2)?,
                    updated_at: row.get(3)?,
                    reasons,
                })
            },
        )?)
    }

    pub fn resolve_reference(&self, target: &str) -> Result<Option<String>> {
        let target = files::py_trim(target);
        if target.is_empty() {
            return Ok(None);
        }
        let title = self
            .main
            .prepare_cached("SELECT slug FROM docs WHERE title = ? COLLATE NOCASE")?
            .query_row([target], |row| row.get(0))
            .optional()?;
        if title.is_some() {
            return Ok(title);
        }
        Ok(self
            .main
            .prepare_cached("SELECT slug FROM docs WHERE slug = ? COLLATE NOCASE")?
            .query_row([slugify(target)], |row| row.get(0))
            .optional()?)
    }

    pub fn bulk_resolve_references<'a>(
        &self,
        targets: impl IntoIterator<Item = &'a str>,
    ) -> Result<HashMap<String, Option<String>>> {
        let mut lookups = Vec::new();
        let mut resolved = HashMap::new();
        for target in targets {
            let lookup = files::py_trim(target);
            if lookup.is_empty() {
                continue;
            }
            let key = casefold(lookup);
            if let Entry::Vacant(entry) = resolved.entry(key.clone()) {
                entry.insert(None);
                lookups.push((lookup, key));
            }
        }

        for chunk in lookups.chunks(IN_CHUNK_SIZE) {
            let placeholders = slots(chunk.len());
            let mut statement = self.main.prepare_cached(&format!(
                "SELECT title, slug FROM docs WHERE title COLLATE NOCASE IN ({placeholders})"
            ))?;
            let mut rows =
                statement.query(params_from_iter(chunk.iter().map(|(lookup, _)| lookup)))?;
            while let Some(row) = rows.next()? {
                let title = row.get_ref(0)?.as_str()?;
                resolved.insert(casefold(files::py_trim(title)), Some(row.get(1)?));
            }
        }

        let mut slug_lookups = Vec::new();
        let mut slug_to_keys: HashMap<String, Vec<&str>> = HashMap::new();
        for (lookup, key) in &lookups {
            if resolved.get(key).is_some_and(Option::is_some) {
                continue;
            }
            let slug = casefold(&slugify(lookup));
            slug_to_keys
                .entry(slug.clone())
                .or_insert_with(|| {
                    slug_lookups.push(slug);
                    Vec::new()
                })
                .push(key);
        }
        for chunk in slug_lookups.chunks(IN_CHUNK_SIZE) {
            let placeholders = slots(chunk.len());
            let mut statement = self.main.prepare_cached(&format!(
                "SELECT slug FROM docs WHERE slug COLLATE NOCASE IN ({placeholders})"
            ))?;
            let mut rows = statement.query(params_from_iter(chunk))?;
            while let Some(row) = rows.next()? {
                let slug = row.get_ref(0)?.as_str()?;
                if let Some(keys) = slug_to_keys.get(&casefold(slug)) {
                    for key in keys {
                        resolved.insert((*key).to_owned(), Some(slug.to_owned()));
                    }
                }
            }
        }
        Ok(resolved)
    }

    pub fn duplicate_title(&self, title: &str, exclude_id: Option<i64>) -> Result<bool> {
        let id = self
            .main
            .prepare_cached("SELECT id FROM docs WHERE title = ? COLLATE NOCASE")?
            .query_row([title], |row| row.get::<_, i64>(0))
            .optional()?;
        Ok(id.is_some() && id != exclude_id)
    }

    fn unique_title(&self, title: &str) -> Result<String> {
        let title = files::py_trim(title);
        let title = if title.is_empty() { "untitled" } else { title };
        let mut candidate = title.to_owned();
        for suffix in 2.. {
            if !self.duplicate_title(&candidate, None)? {
                return Ok(candidate);
            }
            candidate = format!("{title} ({suffix})");
        }
        unreachable!()
    }

    fn unique_slug(&self, title: &str, exclude_id: Option<i64>) -> Result<String> {
        let root = slugify(title);
        let mut candidate = root.clone();
        let mut lookup = self
            .main
            .prepare_cached("SELECT id FROM docs WHERE slug = ?")?;
        for suffix in 2.. {
            let id = lookup
                .query_row([&candidate], |row| row.get::<_, i64>(0))
                .optional()?;
            if id.is_some() && id == exclude_id {
                return Ok(candidate);
            }
            if id.is_none() {
                let [markdown, sidecar] = self.paths.assets(&candidate)?;
                if !markdown.try_exists()? && !sidecar.try_exists()? {
                    return Ok(candidate);
                }
            }
            candidate = format!("{root}-{suffix}");
        }
        unreachable!()
    }

    pub fn document_tags(&self, doc_id: i64) -> Result<Vec<String>> {
        Ok(query_all(
            &self.main,
            "SELECT t.name FROM doc_tags dt JOIN tags t ON t.id = dt.tag_id
             WHERE dt.doc_id = ? ORDER BY t.name COLLATE NOCASE",
            [doc_id],
            |row| row.get(0),
        )?)
    }

    pub fn document_references(&self, doc_id: i64) -> Result<References> {
        Ok(self
            .references_by_id(&[doc_id])?
            .remove(&doc_id)
            .unwrap_or_default())
    }

    fn document_tags_by_id(&self, ids: &[i64]) -> Result<HashMap<i64, Vec<String>>> {
        let mut result: HashMap<i64, Vec<String>> = HashMap::new();
        for chunk in ids.chunks(IN_CHUNK_SIZE) {
            let slots = slots(chunk.len());
            let mut statement = self.main.prepare_cached(&format!(
                "SELECT dt.doc_id, t.name FROM doc_tags dt JOIN tags t ON t.id = dt.tag_id
                 WHERE dt.doc_id IN ({slots}) ORDER BY dt.doc_id, t.name COLLATE NOCASE"
            ))?;
            let mut rows = statement.query(params_from_iter(chunk))?;
            while let Some(row) = rows.next()? {
                result.entry(row.get(0)?).or_default().push(row.get(1)?);
            }
        }
        Ok(result)
    }

    fn references_by_id(&self, ids: &[i64]) -> Result<HashMap<i64, References>> {
        let mut result: HashMap<i64, References> = HashMap::new();
        for chunk in ids.chunks(IN_CHUNK_SIZE) {
            let slots = slots(chunk.len());
            let mut statement = self.main.prepare_cached(&format!(
                "SELECT source_doc_id, ref_type, raw_target FROM doc_references
                 WHERE source_doc_id IN ({slots}) ORDER BY source_doc_id, ref_type, raw_target COLLATE NOCASE"
            ))?;
            let mut rows = statement.query(params_from_iter(chunk))?;
            while let Some(row) = rows.next()? {
                let reference = result.entry(row.get(0)?).or_default();
                let target = if row.get_ref(1)?.as_str()? == "template" {
                    &mut reference.templates
                } else {
                    &mut reference.links
                };
                target.push(row.get(2)?);
            }
        }
        Ok(result)
    }

    fn mark_fts_current(&self) -> Result<()> {
        let signature = wiki_language::build_language_index_source_signature(&self.main)?;
        self.fts
            .prepare_cached(
                "INSERT INTO fts_index_meta(key, value) VALUES ('source_signature', ?)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            )?
            .execute([signature])?;
        Ok(())
    }
}

fn connect(path: &Path, main: bool) -> Result<Connection> {
    let connection = Connection::open(path).with_context(|| format!("open {}", path.display()))?;
    connection.busy_timeout(std::time::Duration::from_secs(5))?;
    connection.set_prepared_statement_cache_capacity(48);
    connection.execute_batch(
        "PRAGMA temp_store = MEMORY; PRAGMA cache_size = -4000; PRAGMA mmap_size = 67108864;",
    )?;
    if main {
        connection.execute_batch("PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;")?;
    } else {
        connection.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = OFF;")?;
    }
    Ok(connection)
}

fn document_row(row: &Row<'_>) -> rusqlite::Result<Document> {
    let meta_json: String = row.get(4)?;
    let meta = serde_json::from_str::<Value>(&meta_json)
        .ok()
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    Ok(Document {
        id: row.get(0)?,
        title: row.get(1)?,
        slug: row.get(2)?,
        file_path: row.get(3)?,
        meta_json,
        meta,
        created_at: row.get(5)?,
        updated_at: row.get(6)?,
        content_mtime_ns: row.get::<_, Option<i64>>(7)?.unwrap_or(0),
        content_size: row.get::<_, Option<i64>>(8)?.unwrap_or(-1),
        tags: Vec::new(),
        references: References::default(),
    })
}

fn summary_row(row: &Row<'_>) -> rusqlite::Result<DocumentSummary> {
    Ok(DocumentSummary {
        id: row.get(0)?,
        title: row.get(1)?,
        slug: row.get(2)?,
        created_at: row.get(3)?,
        updated_at: row.get(4)?,
        tags: Vec::new(),
    })
}

fn query_all<T>(
    conn: &Connection,
    sql: &str,
    params: impl Params,
    f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    conn.prepare_cached(sql)?.query_map(params, f)?.collect()
}

fn slots(n: usize) -> String {
    std::iter::repeat_n("?", n).collect::<Vec<_>>().join(",")
}

fn get_meta(conn: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    conn.prepare_cached("SELECT value FROM wiki_meta WHERE key = ?")?
        .query_row([key], |row| row.get(0))
        .optional()
}

fn set_meta(conn: &Connection, key: &str, value: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO wiki_meta(key, value) VALUES (?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )?
    .execute([key, value])?;
    Ok(())
}

fn corpus_revision(conn: &Connection) -> Result<i64> {
    Ok(get_meta(conn, "corpus_revision")?
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0)
        .max(0))
}

fn bump_corpus_revision(conn: &Connection) -> Result<i64> {
    let next = corpus_revision(conn)?
        .checked_add(1)
        .context("the corpus revision overflowed")?;
    set_meta(conn, "corpus_revision", &next.to_string())?;
    Ok(next)
}

fn checkpoint(conn: &Connection) -> Result<()> {
    let (busy, _, _): (i64, i64, i64) =
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    ensure!(busy == 0, "SQLite WAL could not be checkpointed");
    Ok(())
}
