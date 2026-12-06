use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, params, params_from_iter};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::files::{
    extract_references, file_state, now_iso, read_text, remove_file, rename_file, safe_component,
};
use crate::{
    Document, References, WikiDb, bump_corpus_revision, corpus_revision, files, get_meta,
    parse_tags, query_all, set_meta, slots, write_text_atomic,
};

const DEFAULT_HOME: &str = "# Home

개인 위키에 오신 것을 환영합니다.

## 기본 문법

- 문서 링크: \x60[[문서명]]\x60 또는 \x60[[문서명|표시 텍스트]]\x60
- 이미지 삽입: \x60![[sample.png]]\x60
- 하이라이트: \x60==강조==\x60
- 스포일러: \x60||숨김 텍스트||\x60
- 유튜브 임베드: \x60![[youtube(HhnETSN6U_E)]]\x60
- 템플릿 포함: \x60{{공통문서}}\x60 (중첩 템플릿은 확장되지 않음)
- 콜아웃: \x60!!! note 내용\x60, \x60!!! info 내용\x60, \x60!!! warn 내용\x60, \x60!!! danger 내용\x60

## 검색
검색창에서 \x60AND\x60, \x60OR\x60, \x60NOT\x60 연산자를 지원합니다.
예: \x60flask AND sqlite\x60, \x60python NOT django\x60
";

#[derive(Serialize, Deserialize)]
struct MutationJournal {
    version: u32,
    revision_before: i64,
    old: Option<Document>,
    new_slug: Option<String>,
    staged: [Option<String>; 2],
}

#[derive(Debug)]
pub struct DocumentSourceMissing;

impl std::fmt::Display for DocumentSourceMissing {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("문서 원본 파일을 찾을 수 없습니다.")
    }
}

impl std::error::Error for DocumentSourceMissing {}

impl WikiDb {
    pub fn create(&mut self, title: &str, content: &str, tags: &[String]) -> Result<Document> {
        let slug = self.unique_slug(title, None)?;
        self.write_document_record(None, slug, title, content, tags)
    }

    pub fn update(
        &mut self,
        row: &Document,
        title: &str,
        content: &str,
        tags: &[String],
    ) -> Result<Document> {
        let slug = self.unique_slug(title, Some(row.id))?;
        self.write_document_record(Some(row), slug, title, content, tags)
    }

    pub fn delete(&mut self, row: &Document) -> Result<()> {
        let journal = self.begin_file_mutation(Some(row), None)?;
        let result = self.mutate_databases(&journal, || {
            self.fts
                .prepare_cached("DELETE FROM docs_fts WHERE rowid = ?")?
                .execute([row.id])?;
            self.main
                .prepare_cached("DELETE FROM docs WHERE id = ?")?
                .execute([row.id])?;
            bump_corpus_revision(&self.main)?;
            wiki_language::delete_language_doc_tokens(&self.token, &self.main, row.id, true)?;
            Ok(())
        });
        self.indexes_dirty |= result.is_err();
        result
    }

    pub(crate) fn ensure_default_home(&mut self) -> Result<()> {
        if self.total_docs()? == 0 {
            self.create(
                "Home",
                DEFAULT_HOME,
                &["guide".to_owned(), "start".to_owned()],
            )?;
        }
        Ok(())
    }

    fn write_document_record(
        &mut self,
        old: Option<&Document>,
        slug: String,
        title: &str,
        content: &str,
        tags: &[String],
    ) -> Result<Document> {
        let now = now_iso();
        let mut meta = old.map_or_else(|| json!({}), |doc| doc.meta.clone());
        meta["sidecar"] = Value::String(format!("json/{slug}.json"));
        let path = self.paths.document(&slug)?;
        let content = if content.contains('\r') {
            std::borrow::Cow::Owned(crate::normalize_newlines(content))
        } else {
            std::borrow::Cow::Borrowed(content)
        };
        let mut doc = Document {
            id: old.map_or(0, |doc| doc.id),
            title: title.to_owned(),
            slug: slug.clone(),
            file_path: path.to_string_lossy().into_owned(),
            meta_json: serde_json::to_string(&meta)?,
            meta,
            created_at: old.map_or_else(|| now.clone(), |doc| doc.created_at.clone()),
            updated_at: now,
            content_mtime_ns: 0,
            content_size: -1,
            tags: parse_tags(&tags.join(",")),
            references: extract_references(&content),
        };
        let journal = self.begin_file_mutation(old, Some(&slug))?;
        let result = self.mutate_databases(&journal, || {
            write_text_atomic(&path, &content)?;
            let state = file_state(&path)?;
            doc.content_mtime_ns = state.mtime_ns;
            doc.content_size = state.size;
            self.paths.write_sidecar(&doc, &doc.references)?;
            self.persist_document(&mut doc, old.is_some())?;
            self.set_doc_tags(doc.id, &doc.tags)?;
            self.set_doc_references(doc.id, &doc.references)?;
            bump_corpus_revision(&self.main)?;
            self.update_fts(doc.id, &doc.title, &content)?;
            wiki_language::upsert_language_doc_tokens(
                &self.token,
                &self.main,
                doc.id,
                &doc.title,
                &content,
                true,
            )?;
            Ok(())
        });
        self.indexes_dirty |= result.is_err();
        result?;
        self.fetch_doc(&slug)?
            .context("saved document could not be loaded")
    }

    fn begin_file_mutation(
        &self,
        old: Option<&Document>,
        new: Option<&str>,
    ) -> Result<MutationJournal> {
        let journal_path = self.paths.document_journal();
        ensure!(
            !journal_path.try_exists()?,
            "another document mutation needs recovery"
        );
        if let Some(slug) = new
            && old.map(|item| item.slug.as_str()) != new
        {
            for path in self.paths.assets(slug)? {
                ensure!(
                    !path.try_exists()?,
                    "target document asset already exists: {}",
                    path.display()
                );
            }
        }
        let mut journal = MutationJournal {
            version: 1,
            revision_before: corpus_revision(&self.main)?,
            old: old.cloned(),
            new_slug: new.map(str::to_owned),
            staged: [None, None],
        };
        if let Some(old) = old {
            ensure!(
                self.main
                    .query_row("SELECT slug FROM docs WHERE id = ?", [old.id], |r| r
                        .get::<_, String>(0))
                    .optional()?
                    .as_deref()
                    == Some(&old.slug),
                "document changed before the mutation"
            );
            let operation = if new.is_some() { "edit" } else { "delete" };
            for (index, path) in self.paths.assets(&old.slug)?.iter().enumerate() {
                if !path.try_exists()? {
                    if index == 0 && new.is_some() {
                        return Err(DocumentSourceMissing.into());
                    }
                    continue;
                }
                ensure!(
                    path.symlink_metadata()?.is_file(),
                    "expected a regular document asset: {}",
                    path.display()
                );
                let filename = path
                    .file_name()
                    .and_then(|p| p.to_str())
                    .context("invalid document asset name")?;
                for attempt in 0..100 {
                    let candidate = format!(
                        ".{filename}.{operation}-{}-{attempt}.stage",
                        std::process::id()
                    );
                    if !path.with_file_name(&candidate).try_exists()? {
                        journal.staged[index] = Some(candidate);
                        break;
                    }
                }
                ensure!(
                    journal.staged[index].is_some(),
                    "could not allocate staging path for {}",
                    path.display()
                );
            }
        }
        write_text_atomic(&journal_path, &serde_json::to_string(&journal)?)?;
        Ok(journal)
    }

    fn mutate_databases(
        &self,
        journal: &MutationJournal,
        work: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let result = (|| -> Result<()> {
            let main = self.main.unchecked_transaction()?;
            let fts = self.fts.unchecked_transaction()?;
            let token = self.token.unchecked_transaction()?;
            for (original, stage) in self.staged_paths(journal)?.into_iter().flatten() {
                rename_file(&original, &stage)?;
            }
            work()?;
            self.mark_fts_current()?;
            self.mark_sidecar_current()?;
            main.commit()?;
            fts.commit()?;
            token.commit()?;
            Ok(())
        })();
        if let Err(error) = result {
            self.recover_mutation(journal, true).with_context(|| {
                format!("document mutation failed ({error:#}) and needs recovery")
            })?;
            return Err(error);
        }
        self.finish_mutation(journal, true)
    }

    fn staged_paths(&self, journal: &MutationJournal) -> Result<[Option<(PathBuf, PathBuf)>; 2]> {
        let mut result = [None, None];
        if let Some(old) = &journal.old {
            let operation = if journal.new_slug.is_some() {
                "edit"
            } else {
                "delete"
            };
            for (i, path) in self.paths.assets(&old.slug)?.into_iter().enumerate() {
                let Some(name) = &journal.staged[i] else {
                    continue;
                };
                let file_name = path
                    .file_name()
                    .and_then(|p| p.to_str())
                    .context("invalid document name")?;
                let prefix = format!(".{file_name}.{operation}-");
                ensure!(
                    safe_component(name) && name.starts_with(&prefix) && name.ends_with(".stage"),
                    "document recovery has an invalid staged asset path"
                );
                let stage = path.with_file_name(name);
                result[i] = Some((path, stage));
            }
        }
        Ok(result)
    }

    pub(crate) fn recover_document_mutation(&mut self) -> Result<()> {
        if let Some(raw) = read_text(&self.paths.document_journal())? {
            let journal: MutationJournal =
                serde_json::from_str(&raw).context("document recovery journal is unreadable")?;
            self.recover_mutation(&journal, false)?;
            self.indexes_dirty = true;
        }
        Ok(())
    }

    fn recover_mutation(&self, journal: &MutationJournal, failed: bool) -> Result<()> {
        ensure!(
            journal.version == 1 && (journal.old.is_some() || journal.new_slug.is_some()),
            "document recovery has an unsupported format"
        );
        let revision = corpus_revision(&self.main)?;
        if revision == journal.revision_before {
            return self.finish_mutation(journal, false);
        }
        let committed_revision = journal
            .revision_before
            .checked_add(1)
            .context("invalid document recovery revision")?;
        if journal.new_slug.is_none() {
            let old = journal
                .old
                .as_ref()
                .context("delete recovery has no original document")?;
            if committed_revision.checked_add(1) == Some(revision) {
                let restored = self
                    .main
                    .query_row("SELECT id FROM docs WHERE slug = ?", [&old.slug], |row| {
                        row.get::<_, i64>(0)
                    })
                    .optional()?;
                ensure!(
                    restored == Some(old.id),
                    "document recovery does not correspond to this database revision"
                );
                return self.finish_mutation(journal, false);
            }
            ensure!(
                revision == committed_revision,
                "document recovery does not correspond to this database revision"
            );
            if failed
                || !self.fts_index_current()?
                || wiki_language::language_token_index_needs_rebuild(&self.token, &self.main)?
            {
                // Restore source files before making the old row visible again. If
                // recovery itself stops partway, the journal still names each stage.
                self.restore_files(journal)?;
                let tx = self.main.unchecked_transaction()?;
                let mut doc = old.clone();
                self.persist_document(&mut doc, false)?;
                self.set_doc_tags(doc.id, &doc.tags)?;
                self.set_doc_references(doc.id, &doc.references)?;
                bump_corpus_revision(&self.main)?;
                tx.commit()?;
                return remove_file(&self.paths.document_journal());
            }
        }
        ensure!(
            revision == committed_revision,
            "document recovery does not correspond to this database revision"
        );
        self.finish_mutation(journal, true)
    }

    fn finish_mutation(&self, journal: &MutationJournal, committed: bool) -> Result<()> {
        if committed {
            for (_, stage) in self.staged_paths(journal)?.into_iter().flatten() {
                remove_file(&stage)?;
            }
        } else {
            self.restore_files(journal)?;
        }
        remove_file(&self.paths.document_journal())
    }

    fn restore_files(&self, journal: &MutationJournal) -> Result<()> {
        let staged = self.staged_paths(journal)?;
        let old_slug = journal.old.as_ref().map(|doc| doc.slug.as_str());
        if let Some(new) = &journal.new_slug {
            for (i, path) in self.paths.assets(new)?.iter().enumerate() {
                let original_was_absent = staged[i].is_none();
                if Some(new.as_str()) != old_slug || original_was_absent {
                    remove_file(path)?;
                }
            }
        }
        for (original, stage) in staged.into_iter().flatten() {
            if stage.try_exists()? {
                rename_file(&stage, &original)?;
            } else {
                ensure!(
                    original.try_exists()?,
                    "document recovery is missing {}",
                    original.display()
                );
            }
        }
        Ok(())
    }

    pub(crate) fn mark_sidecar_current(&self) -> Result<()> {
        let timestamp = self.paths.sidecar_mtime()?.to_string();
        if get_meta(&self.main, "sidecar_sync_version")?.as_deref() != Some("1") {
            set_meta(&self.main, "sidecar_sync_version", "1")?;
        }
        if get_meta(&self.main, "sidecar_dir_mtime_ns")?.as_deref() != Some(&timestamp) {
            set_meta(&self.main, "sidecar_dir_mtime_ns", &timestamp)?;
        }
        Ok(())
    }

    pub(crate) fn persist_document(&self, doc: &mut Document, update: bool) -> Result<()> {
        let values = params![
            doc.title,
            doc.slug,
            doc.file_path,
            doc.meta_json,
            doc.created_at,
            doc.updated_at,
            doc.content_mtime_ns,
            doc.content_size,
            if doc.id == 0 { None } else { Some(doc.id) },
        ];
        let statement = if update {
            "UPDATE docs SET title=?, slug=?, file_path=?, meta_json=?, created_at=?, updated_at=?,
                content_mtime_ns=?, content_size=? WHERE id=?"
        } else {
            "INSERT INTO docs (title, slug, file_path, meta_json, created_at, updated_at, content_mtime_ns, content_size, id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        };
        self.main.prepare_cached(statement)?.execute(values)?;
        if !update && doc.id == 0 {
            doc.id = self.main.last_insert_rowid();
        }
        Ok(())
    }

    pub(crate) fn update_fts(&self, doc_id: i64, title: &str, content: &str) -> Result<()> {
        self.fts
            .prepare_cached("DELETE FROM docs_fts WHERE rowid = ?")?
            .execute([doc_id])?;
        self.fts
            .prepare_cached("INSERT INTO docs_fts(rowid, title, content) VALUES (?, ?, ?)")?
            .execute(params![doc_id, title, content])?;
        Ok(())
    }

    pub(crate) fn set_doc_references(&self, doc_id: i64, references: &References) -> Result<()> {
        self.main
            .prepare_cached("DELETE FROM doc_references WHERE source_doc_id = ?")?
            .execute([doc_id])?;
        let mut statement = self.main.prepare_cached(
            "INSERT OR IGNORE INTO doc_references(source_doc_id, ref_type, raw_target, target_title_key, target_slug_key)
             VALUES (?, ?, ?, ?, ?)"
        )?;
        for (kind, targets) in [
            ("link", &references.links),
            ("template", &references.templates),
        ] {
            for target in targets {
                statement.execute(params![
                    doc_id,
                    kind,
                    target,
                    files::reference_key(target),
                    crate::slugify(target)
                ])?;
            }
        }
        Ok(())
    }

    pub(crate) fn set_doc_tags(&self, doc_id: i64, tags: &[String]) -> Result<()> {
        let mut affected = query_all(
            &self.main,
            "SELECT tag_id FROM doc_tags WHERE doc_id = ?",
            [doc_id],
            |row| row.get::<_, i64>(0),
        )?;
        self.main
            .prepare_cached("DELETE FROM doc_tags WHERE doc_id = ?")?
            .execute([doc_id])?;
        if !tags.is_empty() {
            let mut insert = self
                .main
                .prepare_cached("INSERT INTO tags(name) VALUES (?) ON CONFLICT(name) DO NOTHING")?;
            let mut link = self
                .main
                .prepare_cached("INSERT OR IGNORE INTO doc_tags(doc_id, tag_id) VALUES (?, ?)")?;
            for tag in tags {
                insert.execute([tag])?;
            }
            for chunk in tags.chunks(crate::IN_CHUNK_SIZE) {
                let names = slots(chunk.len());
                let ids = query_all(
                    &self.main,
                    &format!("SELECT id FROM tags WHERE name COLLATE NOCASE IN ({names})"),
                    params_from_iter(chunk),
                    |row| row.get::<_, i64>(0),
                )?;
                for id in ids {
                    link.execute([doc_id, id])?;
                    affected.push(id);
                }
            }
        }
        affected.sort_unstable();
        affected.dedup();
        for chunk in affected.chunks(crate::IN_CHUNK_SIZE) {
            let ids = slots(chunk.len());
            self.main
                .prepare_cached(&format!(
                    "DELETE FROM tags WHERE id IN ({ids})
                 AND NOT EXISTS (SELECT 1 FROM doc_tags WHERE doc_tags.tag_id = tags.id)",
                ))?
                .execute(params_from_iter(chunk))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WikiStore;
    use std::fs;

    #[test]
    fn interrupted_edit_restores_markdown_and_sidecar_before_main_commit() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = WikiStore::open(&directory)?;
        let original =
            store.write(|db| db.create("Restore", "original body", &parse_tags("One, Two")))?;
        store.write(|db| {
            let journal = db.begin_file_mutation(Some(&original), Some(&original.slug))?;
            for (path, stage) in db.staged_paths(&journal)?.into_iter().flatten() {
                rename_file(&path, &stage)?;
            }
            write_text_atomic(&db.paths.document(&original.slug)?, "uncommitted body")?;
            Ok(())
        })?;
        drop(store);
        WikiStore::open(&directory)?.read(|db| {
            assert!(!db.paths.document_journal().exists());
            assert_eq!(db.read_document(&original.slug)?, "original body");
            assert_eq!(db.fetch_doc(&original.slug)?.unwrap().tags, original.tags);
            assert_eq!(
                db.paths.load_sidecar(&original.slug)["title"],
                original.title
            );
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn interrupted_create_removes_only_uncommitted_files() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = WikiStore::open(&directory)?;
        store.write(|db| {
            db.begin_file_mutation(None, Some("pending"))?;
            write_text_atomic(&db.paths.document("pending")?, "uncommitted")?;
            Ok(())
        })?;
        drop(store);
        WikiStore::open(&directory)?.read(|db| {
            assert!(!db.paths.document_journal().exists());
            assert!(!db.paths.document("pending")?.exists());
            assert!(db.fetch_doc("pending")?.is_none());
            assert!(db.fetch_doc("home")?.is_some());
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn interrupted_delete_recovers_document_id_after_main_commit() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = WikiStore::open(&directory)?;
        let original =
            store.write(|db| db.create("Keep", "original", &parse_tags("item, saved")))?;
        store.write(|db| {
            let journal = db.begin_file_mutation(Some(&original), None)?;
            for (path, stage) in db.staged_paths(&journal)?.into_iter().flatten() {
                rename_file(&path, &stage)?;
            }
            let main = db.main.unchecked_transaction()?;
            main.execute("DELETE FROM docs WHERE id = ?", [original.id])?;
            bump_corpus_revision(&main)?;
            main.commit()?;
            Ok(())
        })?;
        drop(store);
        WikiStore::open(&directory)?.read(|db| {
            assert!(!db.paths.document_journal().exists());
            assert_eq!(db.fetch_doc(&original.slug)?.unwrap().id, original.id);
            assert_eq!(db.read_document(&original.slug)?, "original");
            assert_eq!(db.search("original", 200)?.0[0].slug, original.slug);
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn derived_commit_failure_rolls_back_a_delete_without_data_loss() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = WikiStore::open(&directory)?;
        let original =
            store.write(|db| db.create("Rollback", "retain body", &parse_tags("item, saved")))?;
        store.write(|db| {
            db.token.execute_batch(
                "PRAGMA foreign_keys = ON;
                 CREATE TABLE test_parent(id INTEGER PRIMARY KEY);
                 CREATE TABLE test_child(parent_id REFERENCES test_parent(id) DEFERRABLE INITIALLY DEFERRED);",
            )?;
            let journal = db.begin_file_mutation(Some(&original), None)?;
            let failure = db.mutate_databases(&journal, || {
                db.fts.execute("DELETE FROM docs_fts WHERE rowid = ?", [original.id])?;
                db.main.execute("DELETE FROM docs WHERE id = ?", [original.id])?;
                bump_corpus_revision(&db.main)?;
                db.token.execute("INSERT INTO test_child(parent_id) VALUES (123)", [])?;
                Ok(())
            });
            assert!(failure.is_err());
            assert!(!db.paths.document_journal().exists());
            assert_eq!(db.fetch_doc(&original.slug)?.unwrap().id, original.id);
            assert_eq!(fs::read_to_string(db.paths.document(&original.slug)?)?, "retain body");
            db.recover_derived_indexes()?;
            assert_eq!(db.search("retain", 100)?.0[0].slug, original.slug);
            Ok(())
        })?;
        Ok(())
    }
}
