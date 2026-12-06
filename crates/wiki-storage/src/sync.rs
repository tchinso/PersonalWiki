use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;

use anyhow::{Context, Result};
use rusqlite::OptionalExtension;
use serde::Serialize;
use serde_json::{Value, json};

use crate::files::{
    FileState, canonical_references, extract_references, infer_title, modified_iso, py_trim,
    sidecar_references, sidecar_tags,
};
use crate::{
    Document, SELECT_DOCUMENTS, WikiDb, bump_corpus_revision, casefold, document_row, get_meta,
    query_all, set_meta,
};

const MISSING_PREFIX: &str = "missing_doc/";

#[derive(Clone, Copy)]
pub(crate) enum ImportMode {
    Incremental {
        fts: bool,
        refresh_tokens: Option<bool>,
    },
    Rebuild {
        sidecars_authoritative: bool,
    },
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct SyncStats {
    pub new: usize,
    pub deleted: usize,
    pub deleted_deferred: usize,
    pub modified: usize,
    pub fts_missing: usize,
    pub fts_orphan: usize,
    pub fts_rebuilt: usize,
    pub sidecar_repaired: usize,
    pub token_rebuilt: bool,
    pub token_docs: usize,
    pub token_terms: usize,
}

#[derive(Debug)]
pub(crate) struct SevereDivergence {
    markdown: usize,
    database: usize,
    changes: usize,
}

impl fmt::Display for SevereDivergence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "severe startup divergence detected (md={}, db={}, changes={})",
            self.markdown, self.database, self.changes
        )
    }
}

impl std::error::Error for SevereDivergence {}

impl WikiDb {
    pub(crate) fn recover_derived_indexes(&self) -> Result<()> {
        let fts = self.fts.unchecked_transaction()?;
        let token = self.token.unchecked_transaction()?;
        let fts_stale = !self.fts_index_current()?;
        if fts_stale {
            let (_, orphaned) = self.find_fts_mismatch()?;
            let mut remove = self
                .fts
                .prepare_cached("DELETE FROM docs_fts WHERE rowid = ?")?;
            for id in orphaned {
                remove.execute([id])?;
            }
            self.rebuild_fts()?;
            self.mark_fts_current()?;
        }
        if fts_stale || wiki_language::language_token_index_needs_rebuild(&self.token, &self.main)?
        {
            wiki_language::rebuild_language_token_index(&self.token, &self.main, &self.fts)?;
        }
        fts.commit()?;
        token.commit()?;
        Ok(())
    }

    pub fn sync(&self) -> Result<SyncStats> {
        let files = self.paths.snapshot()?;
        let docs = self.document_snapshot()?;
        let new: Vec<_> = files
            .keys()
            .filter(|slug| !docs.contains_key(*slug))
            .cloned()
            .collect();
        let missing: Vec<_> = docs
            .keys()
            .filter(|slug| !files.contains_key(*slug))
            .cloned()
            .collect();
        let modified: Vec<_> = files
            .iter()
            .filter_map(|(slug, file)| {
                let row = docs.get(slug)?;
                (file.mtime_ns != row.content_mtime_ns || file.size != row.content_size)
                    .then_some(slug)
            })
            .collect();
        let changes = new.len() + missing.len() + modified.len();
        let severe =
            changes >= 50 && changes as f64 / files.len().max(docs.len()).max(1) as f64 >= 0.9;
        if severe && missing.is_empty() && !docs.is_empty() {
            return Err(SevereDivergence {
                markdown: files.len(),
                database: docs.len(),
                changes,
            }
            .into());
        }
        let main = self.main.unchecked_transaction()?;
        let fts = self.fts.unchecked_transaction()?;
        let token = self.token.unchecked_transaction()?;
        let fts_stale = !self.fts_index_current()?;
        // With no prior rows, writing new FTS entries during the import
        // avoids opening every source file twice before tokenization.
        let rebuild_fts = fts_stale && !docs.is_empty();
        let token_stale = rebuild_fts
            || wiki_language::language_token_index_needs_rebuild(&self.token, &self.main)?;
        let renames = self.detect_renames(&docs, &new, &missing);
        let renamed_sources: HashSet<_> = renames.values().copied().collect();
        let (deleted, deferred) =
            self.confirm_missing(&files, &missing, &renamed_sources, severe)?;
        if severe && deferred > 0 {
            eprintln!(
                "[WARN] large external deletion divergence deferred to protect the existing document index"
            );
        }
        let count_changed = !deleted.is_empty() || new.len() != renames.len();
        let doc_changed = count_changed || !renames.is_empty() || !modified.is_empty();
        let incremental = ImportMode::Incremental {
            fts: !rebuild_fts,
            refresh_tokens: (!token_stale).then_some(!count_changed),
        };
        let mut stats = SyncStats {
            new: new.len(),
            deleted: deleted.len() + renames.len(),
            deleted_deferred: deferred,
            modified: modified.len(),
            ..SyncStats::default()
        };

        for slug in deleted {
            let id = docs[slug].id;
            self.main
                .prepare_cached("DELETE FROM docs WHERE id = ?")?
                .execute([id])?;
            self.main
                .prepare_cached("DELETE FROM wiki_meta WHERE key = ?")?
                .execute([format!("{MISSING_PREFIX}{slug}")])?;
            bump_corpus_revision(&self.main)?;
            if !rebuild_fts {
                self.fts
                    .prepare_cached("DELETE FROM docs_fts WHERE rowid = ?")?
                    .execute([id])?;
            }
            if !token_stale {
                wiki_language::delete_language_doc_tokens(&self.token, &self.main, id, false)?;
            }
        }

        for slug in &new {
            let content = self
                .read_document_if_exists(slug)?
                .with_context(|| format!("document {slug} vanished during sync"))?;
            if let Some(old_slug) = renames.get(slug.as_str()) {
                let mut old = docs[*old_slug].clone();
                let mut tags = sidecar_tags(&self.paths.load_sidecar(slug));
                if tags.is_empty() {
                    tags = self.document_tags(old.id)?;
                }
                old.tags = tags;
                self.sync_import(slug, &files[slug], &content, Some(&old), incremental)?;
                self.main
                    .prepare_cached("DELETE FROM wiki_meta WHERE key = ?")?
                    .execute([format!("{MISSING_PREFIX}{old_slug}")])?;
            } else {
                self.sync_import(slug, &files[slug], &content, None, incremental)?;
            }
        }
        for slug in modified {
            let content = self
                .read_document_if_exists(slug)?
                .with_context(|| format!("document {slug} vanished during sync"))?;
            let mut old = docs[slug].clone();
            old.tags = self.document_tags(old.id)?;
            self.sync_import(slug, &files[slug], &content, Some(&old), incremental)?;
        }

        let (missing_fts, orphaned_fts) = self.find_fts_mismatch()?;
        stats.fts_missing = if rebuild_fts { 0 } else { missing_fts.len() };
        stats.fts_orphan = if rebuild_fts { 0 } else { orphaned_fts.len() };
        for id in orphaned_fts {
            self.fts
                .prepare_cached("DELETE FROM docs_fts WHERE rowid = ?")?
                .execute([id])?;
        }
        if rebuild_fts {
            stats.fts_rebuilt = self.rebuild_fts()?;
        } else {
            let mut lookup = self
                .main
                .prepare_cached("SELECT title, slug FROM docs WHERE id = ?")?;
            for id in missing_fts {
                let (title, slug): (String, String) =
                    lookup.query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
                let content = self.read_document(&slug)?;
                self.update_fts(id, &title, &content)?;
                if !token_stale {
                    wiki_language::upsert_language_doc_tokens(
                        &self.token,
                        &self.main,
                        id,
                        &title,
                        &content,
                        false,
                    )?;
                }
            }
        }
        if fts_stale || doc_changed || stats.fts_missing != 0 || stats.fts_orphan != 0 {
            self.mark_fts_current()?;
        }
        if self.sidecars_stale()? {
            stats.sidecar_repaired = self.repair_sidecars()?;
            self.mark_sidecar_current()?;
        }

        let token_rebuilt = if token_stale {
            let (docs, terms) =
                wiki_language::rebuild_language_token_index(&self.token, &self.main, &self.fts)?;
            (true, docs, terms)
        } else {
            if count_changed || stats.fts_missing != 0 {
                wiki_language::finalize_language_token_batch(&self.token, &self.main)?;
            }
            wiki_language::ensure_language_token_index_current(&self.token, &self.main, &self.fts)?
        };
        (stats.token_rebuilt, stats.token_docs, stats.token_terms) = (
            token_rebuilt.0,
            token_rebuilt.1 as usize,
            token_rebuilt.2 as usize,
        );

        main.commit()?;
        fts.commit()?;
        token.commit()?;
        Ok(stats)
    }

    pub(crate) fn document_snapshot(&self) -> Result<BTreeMap<String, Document>> {
        let mut snapshot = BTreeMap::new();
        let mut statement = self.main.prepare_cached(SELECT_DOCUMENTS)?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let doc = document_row(row)?;
            snapshot.insert(doc.slug.clone(), doc);
        }
        Ok(snapshot)
    }

    pub(crate) fn detect_renames<'a>(
        &self,
        docs: &'a BTreeMap<String, Document>,
        new: &'a [String],
        missing: &'a [String],
    ) -> HashMap<&'a str, &'a str> {
        if new.is_empty() || missing.is_empty() {
            return HashMap::new();
        }
        let missing_set = missing.iter().map(String::as_str).collect::<HashSet<_>>();
        let mut titles: HashMap<String, Option<&str>> = HashMap::new();
        for slug in missing {
            let title = casefold(&docs[slug].title);
            titles
                .entry(title)
                .and_modify(|unique| *unique = None)
                .or_insert(Some(slug));
        }
        let mut claims = HashMap::new();
        for new_slug in new {
            let sidecar = self.paths.load_sidecar(new_slug);
            let source = py_trim(sidecar["slug"].as_str().unwrap_or_default());
            let old = missing_set.get(source).copied().or_else(|| {
                let title = casefold(py_trim(sidecar["title"].as_str().unwrap_or_default()));
                titles.get(&title).copied().flatten()
            });
            if let Some(old) = old {
                claims
                    .entry(old)
                    .and_modify(|unique| *unique = None)
                    .or_insert(Some(new_slug.as_str()));
            }
        }
        claims
            .into_iter()
            .filter_map(|(old, new)| new.map(|slug| (slug, old)))
            .collect()
    }

    fn confirm_missing<'a>(
        &self,
        present: &BTreeMap<String, FileState>,
        candidates: &'a [String],
        renames: &HashSet<&str>,
        protect_all: bool,
    ) -> Result<(Vec<&'a str>, usize)> {
        for key in query_all(
            &self.main,
            "SELECT key FROM wiki_meta WHERE key LIKE 'missing_doc/%'",
            [],
            |row| row.get::<_, String>(0),
        )? {
            if present.contains_key(key.trim_start_matches(MISSING_PREFIX)) {
                self.main
                    .prepare_cached("DELETE FROM wiki_meta WHERE key = ?")?
                    .execute([key])?;
            }
        }
        let mut deleted = Vec::new();
        let mut deferred = 0;
        for slug in candidates {
            if renames.contains(slug.as_str()) {
                continue;
            }
            let key = format!("{MISSING_PREFIX}{slug}");
            if get_meta(&self.main, &key)?.as_deref() != Some("1") {
                set_meta(&self.main, &key, "1")?;
                deferred += 1;
            } else if protect_all {
                deferred += 1;
            } else {
                deleted.push(slug.as_str());
            }
        }
        Ok((deleted, deferred))
    }

    pub(crate) fn sync_import(
        &self,
        slug: &str,
        state: &FileState,
        content: &str,
        previous: Option<&Document>,
        mode: ImportMode,
    ) -> Result<Document> {
        let update = matches!(mode, ImportMode::Incremental { .. }) && previous.is_some();
        let prefer_sidecar = matches!(
            mode,
            ImportMode::Rebuild {
                sidecars_authoritative: true
            }
        );
        let sidecar = if update {
            json!({})
        } else {
            self.paths.load_sidecar(slug)
        };
        let path = self.paths.document(slug)?;
        let references = extract_references(content);
        let updated_at = modified_iso(state.mtime_ns);
        let previous_title = previous
            .map(|doc| py_trim(&doc.title))
            .filter(|title| !title.is_empty());
        let sidecar_title = sidecar["title"]
            .as_str()
            .map(py_trim)
            .filter(|title| !title.is_empty());
        let title = if prefer_sidecar {
            sidecar_title.or(previous_title)
        } else {
            previous_title.or(sidecar_title)
        };
        let inferred;
        let title = if let Some(title) = title {
            title
        } else {
            inferred = infer_title(content, slug);
            &inferred
        };
        let title = if update && previous.is_some_and(|doc| doc.title == title) {
            title.to_owned()
        } else if previous.is_some_and(|doc| doc.title == title)
            && !self.duplicate_title(title, None)?
        {
            title.to_owned()
        } else {
            self.unique_title(title)?
        };
        let sidecar_created = sidecar["created_at"]
            .as_str()
            .map(py_trim)
            .filter(|created| !created.is_empty());
        let previous_created = previous.map(|doc| doc.created_at.as_str());
        let created_at = if prefer_sidecar {
            sidecar_created.or(previous_created)
        } else {
            previous_created.or(sidecar_created)
        };
        let created_at = created_at.unwrap_or(&updated_at).to_owned();
        let tags = if previous.is_some() && (!prefer_sidecar || sidecar.get("tags").is_none()) {
            previous.map_or_else(Vec::new, |previous| previous.tags.clone())
        } else {
            sidecar_tags(&sidecar)
        };
        let previous_meta = previous.map(|doc| &doc.meta);
        let sidecar_meta = sidecar.get("meta").filter(|m| m.is_object());
        let meta = if prefer_sidecar {
            sidecar_meta.or(previous_meta)
        } else {
            previous_meta.or(sidecar_meta)
        };
        let mut meta = meta.cloned().unwrap_or_else(|| json!({}));
        meta["sidecar"] = Value::String(format!("json/{slug}.json"));
        let updated_at = previous
            .filter(|doc| {
                !update && doc.content_mtime_ns == state.mtime_ns && doc.content_size == state.size
            })
            .map(|doc| doc.updated_at.clone())
            .unwrap_or(updated_at);
        let mut imported = Document {
            id: previous.map_or(0, |doc| doc.id),
            title,
            slug: slug.to_owned(),
            file_path: path.to_string_lossy().into_owned(),
            meta_json: serde_json::to_string(&meta)?,
            meta,
            created_at,
            updated_at,
            content_mtime_ns: state.mtime_ns,
            content_size: state.size,
            tags,
            references,
        };
        self.persist_document(&mut imported, update)?;
        self.set_doc_tags(imported.id, &imported.tags)?;
        self.set_doc_references(imported.id, &imported.references)?;
        bump_corpus_revision(&self.main)?;
        match mode {
            ImportMode::Incremental {
                fts,
                refresh_tokens,
            } => {
                if fts {
                    self.update_fts(imported.id, &imported.title, content)?;
                }
                if let Some(refresh_idf) = refresh_tokens {
                    wiki_language::upsert_language_doc_tokens(
                        &self.token,
                        &self.main,
                        imported.id,
                        &imported.title,
                        content,
                        refresh_idf,
                    )?;
                }
                self.paths.write_sidecar(&imported, &imported.references)?;
            }
            ImportMode::Rebuild { .. } => self.update_fts(imported.id, &imported.title, content)?,
        }
        Ok(imported)
    }

    pub(crate) fn fts_index_current(&self) -> Result<bool> {
        let signature = wiki_language::build_language_index_source_signature(&self.main)?;
        let existing: Option<String> = self
            .fts
            .prepare_cached("SELECT value FROM fts_index_meta WHERE key = 'source_signature'")?
            .query_row([], |row| row.get(0))
            .optional()?;
        Ok(existing.as_deref() == Some(&signature))
    }

    fn find_fts_mismatch(&self) -> Result<(Vec<i64>, Vec<i64>)> {
        let mut docs = self
            .main
            .prepare_cached("SELECT id FROM docs ORDER BY id")?;
        let mut fts = self
            .fts
            .prepare_cached("SELECT rowid FROM docs_fts ORDER BY rowid")?;
        let mut docs = docs.query_map([], |row| row.get::<_, i64>(0))?;
        let mut fts = fts.query_map([], |row| row.get::<_, i64>(0))?;
        let mut doc_id = docs.next().transpose()?;
        let mut fts_id = fts.next().transpose()?;
        let mut missing = Vec::new();
        let mut orphaned = Vec::new();
        loop {
            match (doc_id, fts_id) {
                (None, None) => break,
                (Some(doc), Some(fts_doc)) if doc == fts_doc => {
                    doc_id = docs.next().transpose()?;
                    fts_id = fts.next().transpose()?;
                }
                (Some(doc), known) if known.is_none_or(|fts_doc| doc < fts_doc) => {
                    missing.push(doc);
                    doc_id = docs.next().transpose()?;
                }
                (_, Some(fts_doc)) => {
                    orphaned.push(fts_doc);
                    fts_id = fts.next().transpose()?;
                }
                _ => unreachable!(),
            }
        }
        Ok((missing, orphaned))
    }

    fn rebuild_fts(&self) -> Result<usize> {
        let mut docs = self
            .main
            .prepare_cached("SELECT id, title, slug FROM docs ORDER BY id")?;
        let mut rows = docs.query([])?;
        let mut old_index = self
            .fts
            .prepare_cached("SELECT content FROM docs_fts WHERE rowid = ?")?;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            let title = row.get_ref(1)?.as_str()?;
            let slug = row.get_ref(2)?.as_str()?;
            let content = match self.read_document_if_exists(slug)? {
                Some(content) => content,
                None => old_index
                    .query_row([id], |r| r.get::<_, Option<String>>(0))
                    .optional()?
                    .flatten()
                    .unwrap_or_default(),
            };
            self.update_fts(id, title, &content)?;
            count += 1;
        }
        Ok(count)
    }

    fn sidecars_stale(&self) -> Result<bool> {
        let version = get_meta(&self.main, "sidecar_sync_version")?;
        let timestamp = get_meta(&self.main, "sidecar_dir_mtime_ns")?;
        Ok(version.as_deref() != Some("1")
            || timestamp.as_deref() != Some(&self.paths.sidecar_mtime()?.to_string()))
    }

    pub(crate) fn repair_sidecars(&self) -> Result<usize> {
        let mut count = 0;
        let mut after: i64 = i64::MIN;
        loop {
            let mut docs = query_all(
                &self.main,
                &format!("{SELECT_DOCUMENTS} WHERE id > ? ORDER BY id LIMIT 400"),
                [after],
                document_row,
            )?;
            let Some(last) = docs.last() else {
                break;
            };
            after = last.id;
            let ids: Vec<_> = docs.iter().map(|doc| doc.id).collect();
            let mut tags = self.document_tags_by_id(&ids)?;
            let mut references = self.references_by_id(&ids)?;
            for doc in &mut docs {
                let sidecar = self.paths.load_sidecar(&doc.slug);
                doc.tags = tags.remove(&doc.id).unwrap_or_default();
                doc.tags.sort_by_cached_key(|tag| casefold(tag));
                doc.references = references.remove(&doc.id).unwrap_or_default();
                doc.meta["sidecar"] = Value::String(format!("json/{}.json", doc.slug));
                let matches = sidecar["title"] == doc.title
                    && sidecar["slug"] == doc.slug
                    && sidecar["created_at"] == doc.created_at
                    && sidecar["updated_at"] == doc.updated_at
                    && sidecar["meta"] == doc.meta
                    && sidecar_tags(&sidecar) == doc.tags
                    && canonical_references(sidecar_references(&sidecar["references"]))
                        == canonical_references(doc.references.clone());
                if !matches {
                    self.paths.write_sidecar(doc, &doc.references)?;
                    count += 1;
                }
            }
        }
        Ok(count)
    }
}
